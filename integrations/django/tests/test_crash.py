"""Killed at any moment, the same `migrate` goes on, and nothing runs twice."""

from __future__ import annotations

import os
import re
import shutil
import signal
import subprocess
import sys
import textwrap
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from . import servers
from .project import Project

pytestmark = pytest.mark.docker

#: `manage.py` that dies at the given point: at each thing that the engine says, before and after the engine works, and
#: before and after Django writes its record. A point is what happens and which time it is, as "step-started|2". How often
#: the engine says that it waits is chance, so of those only the first of each step is a point.
CRASHING = """
import os, signal, subprocess, sys
os.environ["DJANGO_SETTINGS_MODULE"] = "settings"
wanted, how = os.environ["DIE_AT"], os.environ["DIE_HOW"]
points = []
from django_keephouse import engine

children = []
real_popen = subprocess.Popen
def popen(*args, **more):
    children.append(real_popen(*args, **more))
    return children[-1]
engine.subprocess.Popen = popen

def point(what, waits_for=None):
    label = f"{what}|{waits_for or sum(p.startswith(what + '|') for p in points) + 1}"
    if label in points:
        return
    points.append(label)
    if label == wanted:
        print(f"DIED at {label}", flush=True)
        if how == "power":
            for child in children:
                child.kill()
        os.kill(os.getpid(), signal.SIGKILL)

real_say = engine._Conversation._say
def say(self, line):
    # The engine has asked whether code may begin, and then, with its mark in the ledger, says that it can.
    if line in ('"go"', '"begun"') and "after the code|1" not in points:
        point("before the answer " + line.strip('"'))
    real_say(self, line)
engine._Conversation._say = say

real_call = engine.call
def call(verb, *args, on_event=lambda e: None, on_turn=lambda e: False, **more):
    if "migrate" not in verb:
        return real_call(verb, *args, on_event=on_event, on_turn=on_turn, **more)
    def event(e):
        point(e["event"], f"{e['migration']}.{e['step']}" if e["event"] == "step-waiting" else None)
        on_event(e)
    def turn(e):
        point("before the code")
        done = on_turn(e)
        point("after the code")
        return done
    point("before the engine")
    answer = real_call(verb, *args, on_event=event, on_turn=turn, **more)
    point("after the engine")
    return answer
engine.call = call

from django.db.migrations.recorder import MigrationRecorder
for name in ("record_applied", "record_unapplied"):
    def wrapped(self, app, migration, real=getattr(MigrationRecorder, name)):
        if app == "shop":
            point("before Django's record")
        real(self, app, migration)
        if app == "shop":
            point("after Django's record")
    setattr(MigrationRecorder, name, wrapped)

from django.core.management import execute_from_command_line
execute_from_command_line(sys.argv)
print("SURVIVED", ",".join(points), flush=True)
"""

MODELS = """
class Event(tables.Table):
    at = Column("DateTime")
    n = Column("UInt64")
    id = Column("UUID", default=SQL("generateUUIDv4()"))
    class Meta:
        engine = "MergeTree"
        order_by = ["n", "at"]

class Log(tables.Table):
    what = Column("String")
    class Meta:
        engine = "MergeTree"
        order_by = "what"
"""

OPERATIONS = """
def fill(apps, clickhouse):
    clickhouse.client.command("INSERT INTO shop_log VALUES ('python')")

def empty(apps, clickhouse):
    clickhouse.client.command("INSERT INTO shop_log VALUES ('python back')")

class Migration(migrations.Migration):
    dependencies = [("shop", "0001_initial")]
    operations = [
        migrations.AddColumn("Event", "id", Column("UUID", default=SQL("generateUUIDv4()"))),
        migrations.RunSQL(["INSERT INTO shop_log VALUES ('sql')"], ["INSERT INTO shop_log VALUES ('sql back')"]),
        migrations.RunPython(fill, empty),
        migrations.AlterTable("Event", {"order_by": ["n", "at"]}),
    ]
"""


def make(folder: Path, server, database: str) -> Project:
    project = Project(folder, server, database)
    project.settings["keephouse"]["LOCK_WAIT"] = 150
    project.save()
    project.write("crashing.py", CRASHING)
    project.models(MODELS)
    project.write_migration("0001_initial", """
        class Migration(migrations.Migration):
            initial = True
            operations = [
                migrations.CreateTable("Event", [("at", Column("DateTime")), ("n", Column("UInt64"))],
                                       {"engine": "MergeTree", "order_by": ["at"]}),
                migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]}),
            ]
    """)
    project.write_migration("0002_change", textwrap.dedent(OPERATIONS))
    return project


def crash(project: Project, at: str, how: str, *args: str) -> list[str]:
    """Go until this point. Returns all points if it came to its end, and nothing if it died."""
    env = project.environment(DIE_AT=at, DIE_HOW=how)
    done = subprocess.run([sys.executable, "crashing.py", *args], cwd=project.folder, env=env, capture_output=True, text=True,
                          timeout=300, check=False, stdin=subprocess.DEVNULL)
    if done.returncode == -signal.SIGKILL:
        assert f"DIED at {at}" in done.stdout, done.stdout + done.stderr
        return []
    assert "SURVIVED" in done.stdout, done.stdout + done.stderr
    return done.stdout.rsplit("SURVIVED ", 1)[1].strip().split(",")


def once(project: Project, at: str, how: str, back: bool) -> list[str]:
    """One death and what comes after it. Returns all points if there was no such point."""
    project.server.sql(f"CREATE DATABASE {project.database}")
    word = " back" if back else ""
    if back:
        project.ok("migrate")
        project.sql("INSERT INTO shop_event (at, n) SELECT now(), number FROM numbers(100)")
        args = ["migrate", "shop", "0001"]
    else:
        project.ok("migrate", "shop", "0001")
        project.sql("INSERT INTO shop_event (at, n) SELECT now(), number FROM numbers(100)")
        args = ["migrate"]
    if points := crash(project, at, how, *args):
        return points
    where = at.partition("|")[0]
    again = project.run(*args)
    is_in_code = where in ("before the code", "after the code")
    assert is_in_code <= (again.code == 65), (where, again)
    if again.code == 65:
        # Nobody but a person can know what the code has done, and nothing else may change until that person says it.
        assert is_in_code or how == "power", (where, again)
        assert "nobody saw its end" in again.text and "--not-run" in again.text, (where, again)
        has_run = project.sql(f"SELECT count() FROM shop_log WHERE what = 'python{word}'") == "1"
        assert has_run is (where == "after the code") or not is_in_code, where
        # What the message says, word for word. On the way back "done" still means that the code of the way up stands.
        stands = has_run is not back
        project.ok("clickhouse", "settle", "shop/0002_change#2", "--done" if stands else "--not-run")
        again = project.run(*args)
    assert again.code == 0, (where, again)
    log = project.sql("SELECT what, count() FROM shop_log GROUP BY what ORDER BY what")
    expected = {"python", "sql"} | ({"python back", "sql back"} if back else set())
    assert log == "\n".join(f"{what}\t1" for what in sorted(expected)), (where, log)
    assert project.sql("SELECT count(), sum(n) FROM shop_event") == "100\t4950", where
    assert ("id" in project.columns("shop_event")) is not back, where
    assert ("ORDER BY (n, at)" in project.shapes()["shop_event"]) is not back, where
    assert project.recorded() == ["0001_initial"] + ([] if back else ["0002_change"]), where
    assert project.applied() == ["shop/0001_initial"] + ([] if back else ["shop/0002_change"]), where
    assert not [name for name in project.tables() if "__rebuild" in name], where
    return []


@pytest.mark.parametrize("back", [False, True], ids=["forwards", "backwards"])
@pytest.mark.parametrize("how", ["process", "power"])
def test_killed_at_every_point(tmp_path, how, back):
    server = servers.clickhouse()

    wrong: list[str] = []

    def attempt(at: str) -> list[str]:
        folder = tmp_path / (re.sub(r"\W", "_", at) or "whole")
        folder.mkdir()
        project = make(folder, server, servers.unique("crash").replace("-", "_"))
        try:
            found = once(project, at, how, back)
        except AssertionError as error:
            wrong.append(f"{at}: {error}")
            return []
        server.sql(f"DROP DATABASE {project.database}")
        shutil.rmtree(folder)
        return found

    points = attempt("")
    # After a power cut the lock of the dead run has to run out, and most of the time goes by with waiting. But all of
    # them ask the same server, and it has two processors.
    with ThreadPoolExecutor(8 if how == "power" else 4) as pool:
        survived = [at for at, points_of_run in zip(points, pool.map(attempt, points), strict=True) if points_of_run]
    assert not wrong, "\n\n".join(wrong)
    # A step may be done before anybody had to wait for it.
    assert not [at for at in survived if not at.startswith("step-waiting")], survived
    died = {at.partition("|")[0] for at in points if at not in survived}
    for where in ("before the engine", "after the engine", "before Django's record", "after Django's record",
                  "before the answer go", "before the answer begun", "before the code", "after the code", "step-started", "step-finished", "step-waiting"):
        assert where in died, died


@pytest.mark.parametrize("back", [False, True], ids=["forwards", "backwards"])
def test_giving_up_a_copy(tmp_path, back):
    """The word is about the migration, and the tables have to fit it."""
    server = servers.clickhouse()
    project = make(tmp_path, server, servers.unique("copy").replace("-", "_"))
    server.sql(f"CREATE DATABASE {project.database}")
    project.ok("migrate", "shop", *([] if back else ["0001"]))
    # Enough that the copy takes some seconds.
    project.sql("INSERT INTO shop_event (at, n) SELECT now(), number FROM numbers(20000000)")

    def engine() -> str:
        return project.shapes()["shop_event"].partition(" ENGINE ")[2]

    before = engine()
    running = project.popen("migrate", "shop", *(["0001"] if back else []), start_new_session=True)
    servers.wait_for("the new table", lambda: any("__rebuild" in name for name in project.tables()))
    os.killpg(running.pid, signal.SIGKILL)
    running.communicate()
    assert "0002_change#3, step 1" in project.ok("clickhouse", "status")

    wrong, right = ("not-run", "done") if back else ("done", "not-run")
    refused = project.run("clickhouse", "settle", "shop/0002_change", f"--{wrong}")
    assert refused.code == 65 and "is still the old table" in refused.err, refused
    assert (f"--{right}" in refused.err) or not back, refused
    assert any("__rebuild" in name for name in project.tables())
    project.ok("clickhouse", "settle", "shop/0002_change", f"--{right}")
    # Neither the limits on its merges nor a copy are left.
    assert engine() == before
    assert not [name for name in project.tables() if "__rebuild" in name]
    assert project.applied() == ["shop/0001_initial"] + (["shop/0002_change"] if back else [])
    assert project.sql("SELECT count() FROM shop_event") == "20000000"
    assert "__rebuild" not in project.run("clickhouse", "check").text


def test_an_idempotent_function_runs_again(project):
    project.models("")
    marker = project.folder / "calls"
    project.write_migration("0001_initial", f"""
        import os, signal
        from pathlib import Path

        def fill(apps, clickhouse):
            calls = Path({str(marker)!r})
            with calls.open("a") as file:
                file.write("x")
            if len(calls.read_text()) == 1:
                os.kill(os.getpid(), signal.SIGKILL)

        class Migration(migrations.Migration):
            operations = [migrations.RunPython(fill, idempotent=True)]
    """)
    assert project.run("migrate").code == -signal.SIGKILL
    project.ok("migrate")
    assert marker.read_text() == "xx"
    assert project.applied() == ["shop/0001_initial"]


@pytest.fixture
def mortal(project):
    """A project that may stop the server. After this it runs again, at another address."""
    project.settings["keephouse"]["LOCK_WAIT"] = 150
    project.save()

    def again() -> None:
        project.server.start()
        project.settings["keephouse"]["URLS"] = [project.server.url]
        project.save()

    project.start_again = again
    yield project
    again()


def test_a_server_that_dies_during_a_step(mortal):
    """That is over some day, and then the same command goes on. No other run has the lock."""
    mortal.models("")
    mortal.write_migration("0001_initial", """
        class Migration(migrations.Migration):
            operations = [
                migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]}),
                migrations.RunSQL("-- idempotent\\nINSERT INTO shop_log SELECT 'x' FROM numbers(8) WHERE sleepEachRow(1) = 0 SETTINGS max_block_size = 1",
                                  migrations.RunSQL.noop),
            ]
    """)
    running = mortal.popen("migrate", "shop")
    slow = "SELECT count() FROM system.processes WHERE query LIKE 'INSERT%sleepEachRow%' AND elapsed > 0.5"
    servers.wait_for("the statement", lambda: mortal.sql(slow) == "1")
    mortal.server.kill()
    out, err = running.communicate(timeout=240)
    assert running.returncode == 75, (running.returncode, out, err)
    assert "shop/0001_initial, step 2: " in err and "Run the same command again" in err, err
    mortal.start_again()
    mortal.ok("migrate", "shop")
    assert mortal.recorded() == ["0001_initial"]


@pytest.mark.parametrize("idempotent", [True, False])
def test_a_server_that_dies_while_code_runs(mortal, idempotent):
    """The engine has only seen the step before it, and the end of the code cannot be written down any more."""
    begun, ended = mortal.folder / "begun", mortal.folder / "ended"
    mortal.models("")
    mortal.write_migration("0001_initial", f"""
        import os, signal, time
        from pathlib import Path

        def fill(apps, clickhouse):
            begun = Path({str(begun)!r})
            if os.environ.get("DIE"):
                os.kill(os.getpid(), signal.SIGKILL)
            if not begun.exists():
                begun.touch()
                while not Path({str(ended)!r}).exists():
                    time.sleep(0.1)

        class Migration(migrations.Migration):
            operations = [
                migrations.CreateTable("Log", [("what", Column("String"))], {{"engine": "MergeTree", "order_by": ["what"]}}),
                migrations.RunPython(fill, idempotent={idempotent}),
            ]
    """)
    if idempotent:
        # Then everything that the ledger says when the code begins is from the run before.
        assert mortal.run("migrate", "shop", env={"DIE": "1"}).code == -signal.SIGKILL
    running = mortal.popen("migrate", "shop")
    servers.wait_for("the code", begun.exists)
    [engine] = os.popen(f"pgrep -P {running.pid}").read().split()
    mortal.server.kill()
    # Nobody waits for it yet, so it stays as a zombie.
    servers.wait_for("the end of the engine", lambda: os.popen(f"ps -o stat= -p {engine}").read().strip()[:1] in ("Z", ""), 240)
    ended.touch()
    out, err = running.communicate(timeout=60)
    assert running.returncode == 75, (running.returncode, out, err)
    assert "shop/0001_initial#2: " in err and "shop/0001_initial#1" not in err, err
    assert ("Run the same command again" in err) is idempotent, err
    assert ("If it has done all of its work, say `manage.py clickhouse settle shop/0001_initial#2 --done`" in err) is not idempotent, err
    mortal.start_again()
    if not idempotent:
        mortal.ok("clickhouse", "settle", "shop/0001_initial#2", "--done")
    mortal.ok("migrate", "shop")
    assert mortal.applied() == ["shop/0001_initial"] and mortal.recorded() == ["0001_initial"]


def test_ctrl_c_stops_in_good_order(project):
    """The engine gets the same signal from the terminal, and has to live long enough to give the lock back."""
    project.models("")
    project.write_migration("0001_initial", """
        class Migration(migrations.Migration):
            operations = [migrations.RunSQL(["-- idempotent\\nINSERT INTO FUNCTION null('x UInt8') SELECT sleepEachRow(1) FROM numbers(8) SETTINGS max_block_size = 1",
                                             "CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x"])]
    """)
    # A shell that runs the tests in the background has told them to ignore this signal.
    running = project.popen("migrate", start_new_session=True, preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
    slow = "SELECT count() FROM system.processes WHERE query LIKE '%INSERT%sleepEachRow%' AND elapsed > 0.5"
    servers.wait_for("the statement", lambda: project.sql(slow) == "1")
    os.killpg(running.pid, signal.SIGINT)
    out, err = running.communicate(timeout=60)
    assert running.returncode not in (0, None), out + err
    assert project.ledger()["shop/0001_initial"]["state"] != "applied"
    start = time.monotonic()
    project.ok("migrate")
    # A run that did not give the lock back keeps the next one waiting for a minute, less what it has been silent already.
    assert time.monotonic() - start < 40
    assert project.tables() == ["t"]
