"""Python code between statements, an engine that is not there, and a server that somebody has changed by hand."""

from __future__ import annotations

import json
import os
import re
import signal
import sys

import pytest

from . import servers
from .project import Project
from .servers import wait_for

pytestmark = pytest.mark.docker

MODELS = """
class Log(tables.Table):
    what = Column("String")
    class Meta:
        engine = "MergeTree"
        order_by = "what"
"""

CODE = """
def make(apps, clickhouse):
    client = clickhouse.client
    client.command(f"CREATE TABLE made ENGINE = MergeTree ORDER BY n AS SELECT number AS n FROM numbers(3)")
    client.insert(clickhouse.table("Log").db_table, [["made"]], column_names=["what"])

def unmake(apps, clickhouse):
    clickhouse.client.command("DROP TABLE made")

class Migration(migrations.Migration):
    operations = [
        migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]}),
        migrations.RunPython(make, unmake),
        migrations.RunSQL("ALTER TABLE made ADD COLUMN y UInt8 DEFAULT 7", "ALTER TABLE made DROP COLUMN y"),
    ]
"""


def is_slow(project) -> bool:
    # Questions about a statement hold its text too, so it has to start with it.
    running = "query LIKE 'INSERT%sleepEachRow%' AND elapsed > 0.5"
    return project.server.sql(f"SELECT count() FROM system.processes WHERE {running} AND current_database = '{project.database}'") == "1"


def test_statements_after_code_can_use_what_it_made(project):
    """The plan cannot look at a table that only the code makes, and must not refuse because of it."""
    project.models(MODELS)
    project.write_migration("0001_initial", CODE)
    plan = project.ok("clickhouse", "plan")
    assert "1. create table shop_log\n  2. Python make\n  3. alter table made: add column y" in plan
    out = project.ok("migrate", "shop")
    assert "\n    1. create table shop_log\n    2. Python make\n    3. alter table made: add column y\n    OK" in out
    assert project.sql("SELECT sum(y) FROM made") == "21"
    assert project.sql("SELECT * FROM shop_log") == "made"
    project.ok("migrate", "shop", "zero")
    assert project.tables() == []
    project.ok("migrate", "shop")
    assert project.sql("SELECT sum(y) FROM made") == "21"


def test_code_that_fails(project):
    """Its own exception arrives with its traceback. What ran before it stays, and the same command goes on."""
    project.models(MODELS)
    broken = CODE.replace("    client = clickhouse.client\n", "    raise ValueError('no such luck')\n")
    project.write_migration("0001_initial", broken)
    done = project.run("migrate", "shop")
    assert done.code == 1, done
    assert "ValueError: no such luck" in done.err and "in make" in done.err, done
    assert project.recorded() == []
    assert project.ledger()["shop/0001_initial"]["state"] == "partly"
    assert project.tables() == ["shop_log"]

    again = project.run("migrate", "shop")
    assert again.code == 65 and "nobody saw its end" in again.text and "--not-run" in again.text, again
    # The code changes nothing in what the ledger knows, so it may be corrected.
    project.write_migration("0001_initial", CODE)
    project.ok("clickhouse", "settle", "shop/0001_initial#2", "--not-run")
    project.ok("migrate", "shop")
    assert project.recorded() == ["0001_initial"]
    assert project.sql("SELECT sum(y) FROM made") == "21"


def test_a_refusal_after_code_is_not_the_one_that_changed_nothing(project):
    """What comes after code can only be looked at when that has run. The same command goes on from there."""
    project.models(MODELS)
    project.write_migration("0001_initial", CODE.replace('    client.command(f"CREATE TABLE made', '    str(f"CREATE TABLE made'))
    done = project.run("migrate", "shop")
    assert done.code == 75 and "shop/0001_initial#3: " in done.err and "Nothing has changed" not in done.err, done
    assert project.tables() == ["shop_log"] and project.recorded() == []
    again = project.run("migrate", "shop")
    assert again.code == 65 and project.tables() == ["shop_log"], again
    project.sql("CREATE TABLE made ENGINE = MergeTree ORDER BY n AS SELECT number AS n FROM numbers(3)")
    project.ok("migrate", "shop")
    assert project.sql("SELECT sum(y) FROM made") == "21" and project.recorded() == ["0001_initial"]


def test_a_warning_during_the_work(project):
    """A copy of a table can end with one: these rows were lost, send them again. Nobody would see it anywhere else."""
    real = os.environ.get("DJANGO_KEEPHOUSE_ENGINE") or project.python("from django_keephouse import engine; print(engine.path())").strip()
    talking = project.write("talking.py", f"""
        #!{sys.executable}
        import subprocess, sys
        with subprocess.Popen([{real!r}], stdout=subprocess.PIPE, text=True) as engine:
            for line in engine.stdout:
                print(line, end="", flush=True)
                if '"step-finished"' in line:
                    print('{{"event":"warning","message":"2 asynchronous inserts failed"}}', flush=True)
        sys.exit(engine.returncode)
    """)
    talking.chmod(0o755)
    project.models(MODELS)
    project.ok("makemigrations")
    out = project.ok("migrate", "shop", env={"DJANGO_KEEPHOUSE_ENGINE": str(talking)})
    assert "\n    Warning: 2 asynchronous inserts failed\n" in out, out


def test_the_lock_comes_before_the_look(project):
    """Whoever had the lock may have taken back what this one needs. The engine would bring that again by itself, and
    Django would not know it."""
    project.write_migration("0001_log", """
        class Migration(migrations.Migration):
            operations = [migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]})]
    """)
    project.ok("migrate", "shop")
    project.write_migration("0002_sku", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_log")]
            operations = [migrations.AddColumn("Log", "sku", Column("String"))]
    """)
    project.record("locked", format=1, place="another", ttl_ms=60000)
    running = project.popen("migrate", "shop")
    lines = []
    while running.poll() is None and "waiting for another" not in "".join(lines):
        lines.append(running.stdout.read(1))
    project.sql("DROP TABLE shop_log SYNC")
    project.record("reverted", "shop/0001_log", "down")
    project.record("released")
    out, err = running.communicate(timeout=120)
    assert running.returncode == 65 and "shop/0002_sku needs shop/0001_log, which is not applied" in err, (lines, out, err)
    assert project.tables() == [] and project.recorded() == ["0001_log"]


MOVE = """
import os, signal

def move(apps, clickhouse):
    clickhouse.client.command("INSERT INTO moved VALUES ('there')")
    if os.environ.get("DIE"):
        os.kill(os.getpid(), signal.SIGKILL)

def move_back(apps, clickhouse):
    clickhouse.client.command("INSERT INTO moved VALUES ('back')")
    if os.environ.get("DIE"):
        os.kill(os.getpid(), signal.SIGKILL)

class Migration(migrations.Migration):
    dependencies = [("shop", "0001_table")]
    operations = [migrations.RunPython(move, move_back)]
"""


@pytest.mark.parametrize("has_run", [True, False], ids=["it-has-run", "it-has-not-run"])
@pytest.mark.parametrize("back", [False, True], ids=["forwards", "backwards"])
def test_what_to_say_about_code_that_died(project, back, has_run):
    """The message has the words for both answers, in both directions, and these do what it says."""
    project.write_migration("0001_table", """
        class Migration(migrations.Migration):
            operations = [migrations.CreateTable("Moved", [("way", Column("String"))],
                                                 {"db_table": "moved", "engine": "MergeTree", "order_by": ["way"]})]
    """)
    project.write_migration("0002_move", MOVE)
    project.ok("migrate", "shop", "0001" if not back else "0002")
    args = ("migrate", "shop", "0001" if back else "0002")
    assert project.run(*args, env={"DIE": "1"}).code == -signal.SIGKILL
    done = project.run(*args)
    assert done.code == 65 and "It is not known what it has done" in done.err, done
    assert ("move_back" in done.err) is back
    begin = {(False, True): "If it has done all of its work, say", (True, True): "If it has taken back everything, say",
             (False, False): "If it has done nothing, say", (True, False): "If it has done nothing, say"}[back, has_run]
    [command] = re.findall(begin + " `manage.py ([^`]*)`", " ".join(done.err.split()))
    # Settling belongs to the state of the migration, so on the way back the same words mean the opposite.
    assert command == f"clickhouse settle shop/0002_move#1 {'--done' if has_run is not back else '--not-run'}"
    project.ok(*command.split())
    project.ok(*args)
    word = "back" if back else "there"
    assert project.sql(f"SELECT count() FROM moved WHERE way = '{word}'") == ("1" if has_run else "2")
    assert project.recorded() == (["0001_table"] if back else ["0001_table", "0002_move"])


ORDERS = """
class Order(models.Model):
    sku = models.CharField(max_length=20)
"""


@pytest.fixture
def orders(project):
    """Relational rows whose migration comes after ones of ClickHouse, all of them applied."""
    project.models(ORDERS)
    project.write_migration("0001_table", """
        class Migration(migrations.Migration):
            operations = [migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]})]
    """)
    project.write_migration("0002_fill", """
        import os

        def fill(apps, clickhouse):
            if os.environ.get("FAIL"):
                raise ValueError("the source is away")
            clickhouse.client.command("INSERT INTO shop_log VALUES ('filled')")

        def empty(apps, clickhouse):
            if os.environ.get("FAIL"):
                raise ValueError("the source is away")
            clickhouse.client.command("TRUNCATE TABLE shop_log")

        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_table")]
            operations = [migrations.RunPython(fill, empty)]
    """)
    project.write("shop/migrations/0003_order.py", """
        from django.db import migrations, models

        class Migration(migrations.Migration):
            dependencies = [("shop", "0002_fill")]
            operations = [migrations.CreateModel("Order", [("id", models.BigAutoField(primary_key=True)),
                                                           ("sku", models.CharField(max_length=20))])]
    """)
    project.write_migration("0004_more", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0003_order")]
            operations = [migrations.CreateTable("More", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]})]
    """)
    project.ok("migrate", "shop", "0003")
    return project


def advice(project, *args: str) -> list[str]:
    done = project.run(*args)
    assert done.code == 65, done
    return re.findall(r"`manage.py ([^`]*)`", " ".join(done.err.split()))


def test_a_repair_that_stopped_is_continued_by_repair(orders):
    """Django has the migration as applied. `migrate` to it would take back all that came after, with its rows."""
    project = orders
    project.python("from shop.models import Order; Order.objects.create(sku='precious')")
    project.server.sql(f"DROP DATABASE {project.database} SYNC")
    project.server.sql(f"CREATE DATABASE {project.database}")
    for name in ("0002_fill", "0001_table"):
        project.ok("clickhouse", "settle", f"shop/{name}", "--not-run")
    done = project.run("clickhouse", "repair", "--yes", env={"FAIL": "1"})
    assert done.code == 1 and "ValueError: the source is away" in done.err, done
    # What each command names, until it goes on.
    assert advice(project, "migrate") == ["clickhouse repair"]
    assert "<- they do not agree" in project.ok("clickhouse", "status")
    said = advice(project, "clickhouse", "repair", "--yes")
    assert said[:2] == [f"clickhouse settle shop/0002_fill#1 --{word}" for word in ("done", "not-run")]
    project.ok(*said[1].split())
    project.ok(*advice(project, "migrate")[0].split(), "--yes")
    project.ok("migrate")
    assert project.recorded() == ["0001_table", "0002_fill", "0003_order", "0004_more"]
    assert project.sql("SELECT * FROM shop_log") == "filled"
    assert project.python("from shop.models import Order; print(Order.objects.get().sku)") == "precious\n"


def test_a_way_back_that_stopped_is_continued_on_the_way_back(orders):
    project = orders
    done = project.run("migrate", "shop", "0001", env={"FAIL": "1"})
    assert done.code == 1 and "ValueError" in done.err, done
    assert "only partly taken back" in project.run("migrate").err
    assert advice(project, "migrate") == ["migrate shop 0001_table"]
    assert advice(project, "clickhouse", "repair", "--yes")[0] == "migrate shop 0001_table"
    # As if the relational database came from a backup: Django does not go back over what it does not have.
    project.python("""
        from django.db.migrations.recorder import MigrationRecorder
        MigrationRecorder.Migration.objects.filter(app="shop", name="0002_fill").delete()
    """)
    assert advice(project, "migrate", "shop")[0] == "clickhouse settle shop/0002_fill --not-run"


def test_the_plan_looks_at_all_migrations(tmp_path, new_database):
    """Two apps that have nothing to do with each other, and what the server refuses is in the one that comes first."""
    project = Project(tmp_path, servers.clickhouse(), new_database, apps=("ashop", "blog"))
    project.server.sql(f"CREATE DATABASE {new_database}")
    for app in ("ashop", "blog"):
        project.write_migration("0001_initial", """
            class Migration(migrations.Migration):
                operations = [migrations.CreateTable("Log", [("x", Column("Int64")), ("v", Column("String"))],
                                                     {"engine": "MergeTree", "order_by": ["x"]})]
        """, app)
    project.ok("migrate")
    for app in ("ashop", "blog"):
        project.sql(f"INSERT INTO {app}_log SELECT number, 'abc' FROM numbers(1000)")
    change = {"ashop": 'AlterColumn("Log", "v", Column("UInt8"))', "blog": 'RemoveColumn("Log", "v")'}
    for app, operation in change.items():
        project.write_migration("0002_v", f"""
            class Migration(migrations.Migration):
                dependencies = [("{app}", "0001_initial")]
                operations = [migrations.{operation}]
        """, app)
    plan = project.run("clickhouse", "plan")
    assert plan.code == 65 and "1000 rows" in plan.err and "that UInt8 cannot hold" in plan.err, plan
    first, second = plan.out.split("blog/0002_v")
    for text in (first, second):
        assert "1000 rows" in text and "This cannot be undone" in text, plan
    done = project.run("migrate")
    assert done.code == 65 and "that UInt8 cannot hold" in done.err and "Applying" not in done.out, done
    assert project.recorded("ashop") == project.recorded("blog") == ["0001_initial"]
    # The one that can run does.
    project.ok("migrate", "blog")


def test_a_column_of_a_key_gets_another_type(project):
    """ClickHouse has no ALTER for most of these. The table is copied, and only then."""
    text = """
class Log(tables.Table):
    at = Column("DateTime")
    n = Column("UInt8")
    kind = Column("Enum8('a' = 1)")
    x = Column("String")
    class Meta:
        engine = "MergeTree"
        order_by = ["n", "kind", "toDate(at)"]
"""
    project.models(text)
    project.ok("makemigrations")
    project.ok("migrate", "shop")
    project.sql("INSERT INTO shop_log SELECT 1700000000 + number, number % 200, 'a', 'x' FROM numbers(1000)")
    rows = project.sql("SELECT n, kind, toUnixTimestamp(at), x FROM shop_log ORDER BY ALL")
    longer = text.replace("'a' = 1", "'a' = 1, 'b' = 2")
    other = longer.replace('"UInt8"', '"UInt32"').replace('"DateTime"', '"DateTime64(3)"')
    for models, is_copied in ((longer, False), (other, True)):
        project.models(models)
        project.ok("makemigrations")
        text = project.migration(project.migrations()[-1])
        assert ("# Writes every row of `shop_log` again" in text) is is_copied, text
        project.ok("migrate", "shop")
        assert project.sql("SELECT n, kind, toUnixTimestamp(at), x FROM shop_log ORDER BY ALL") == rows
        assert any("__before_" in name for name in project.tables()) is is_copied
    assert project.columns("shop_log")["n"] == "UInt32"
    assert "No problems found" in project.ok("clickhouse", "check")


def test_a_column_that_goes_and_comes_again_is_empty(project):
    """Somebody wipes a column. One statement that says how the table is to be would change nothing."""
    project.write_migration("0001_log", """
        class Migration(migrations.Migration):
            operations = [migrations.CreateTable("Log", [("x", Column("UInt8")), ("email", Column("String"))],
                                                 {"engine": "MergeTree", "order_by": ["x"]})]
    """)
    project.ok("migrate")
    project.sql("INSERT INTO shop_log VALUES (1, 'a@example.org'), (2, 'b@example.org')")
    project.write_migration("0002_wipe", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_log")]
            operations = [migrations.RemoveColumn("Log", "email"), migrations.AddColumn("Log", "email", Column("String"))]
    """)
    out = project.ok("migrate", "shop")
    assert "Deletes the values of `email`" in out
    assert project.sql("SELECT x, length(email) FROM shop_log ORDER BY x") == "1\t0\n2\t0"
    project.sql("ALTER TABLE shop_log UPDATE email = 'c' WHERE 1 SETTINGS mutations_sync = 2")
    out = project.ok("migrate", "shop", "0001")
    assert "Deletes the values of `email`" in out
    assert project.sql("SELECT DISTINCT length(email) FROM shop_log") == "0"


def test_no_control_characters_from_a_server(project):
    """Whoever can write into a table or its name must not write to the terminal of whoever migrates it."""
    project.write_migration("0001_log", """
        class Migration(migrations.Migration):
            operations = [
                migrations.RunSQL("CREATE TABLE `a\x1b[2Jb` (x UInt8) ENGINE = MergeTree ORDER BY x", migrations.RunSQL.noop),
                migrations.RunSQL("INSERT INTO `a\x1b[2Jb` SELECT throwIf(number = 0, 'no\x1b]0;such luck') FROM numbers(1)",
                                  migrations.RunSQL.noop),
            ]
    """)
    done = project.run("migrate", "shop")
    assert done.code != 0 and "such luck" in done.err and "create table a" in done.out, done
    status = project.run("clickhouse", "status")
    assert "such luck" in status.out, status
    for text in (done.text, status.text, project.run("clickhouse", "plan").text):
        assert "\x1b" not in text, repr(text)


@pytest.mark.parametrize("engine", ["/nowhere/django-keephouse", "/bin/cat", "/usr/bin/false"])
def test_an_engine_that_does_not_work(project, engine):
    project.models(MODELS)
    project.ok("makemigrations")
    done = project.run("migrate", "shop", env={"DJANGO_KEEPHOUSE_ENGINE": engine})
    assert done.code in (1, 75), done
    assert "Traceback" not in done.text and "engine" in done.err, done
    assert project.recorded() == [] and project.tables() == []


def test_an_engine_that_dies_on_the_way(project):
    """As after the kernel has killed it for its memory. Django's side is told, and says how to go on."""
    project.models(MODELS)
    project.write_migration("0001_initial", """
        class Migration(migrations.Migration):
            operations = [
                migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]}),
                migrations.RunSQL("-- idempotent\\nINSERT INTO shop_log SELECT 'x' FROM numbers(4) WHERE sleepEachRow(1) = 0 SETTINGS max_block_size = 1",
                                  migrations.RunSQL.noop),  # slow
            ]
    """)
    running = project.popen("migrate", "shop")
    wait_for("the slow step", lambda: is_slow(project))
    # Of this one process only.
    children = os.popen(f"pgrep -P {running.pid}").read().split()
    assert len(children) == 1, children
    os.kill(int(children[0]), signal.SIGKILL)
    out, err = running.communicate(timeout=60)
    assert running.returncode == 75, (running.returncode, out, err)
    assert "The engine ended without a word" in err and "Run the same command again" in err, err
    assert project.recorded() == []
    project.ok("migrate", "shop")
    assert project.recorded() == ["0001_initial"]


def test_what_only_a_person_can_repair(project):
    """There is no other host that has the table. That has to be said, and nothing may look repaired."""
    project.models(MODELS + MODELS.replace("Log", "Other"))
    project.ok("makemigrations")
    project.ok("migrate", "shop")
    assert "No problems found" in project.ok("clickhouse", "check")
    project.sql("DROP TABLE shop_log SYNC")
    check = project.run("clickhouse", "check")
    assert check.code == 2 and "shop_log" in check.out, check
    found = json.loads(project.run("clickhouse", "check", "--json").out)
    assert "shop_log" in json.dumps(found), found

    assert "No host has it, so there is nothing to copy" in project.ok("clickhouse", "repair", "--plan")
    for options in ([], ["--yes"]):
        done = project.run("clickhouse", "repair", *options)
        assert done.code == 1 and "No host has it, so there is nothing to copy" in done.out, done
    assert project.tables() == ["shop_other"]


@pytest.fixture
def busy(request, tmp_path, new_database):
    """A project with two apps, and a `migrate` of one of them that is in the middle of a slow step."""
    project = Project(tmp_path, servers.clickhouse(), new_database, apps=("shop", "blog"))
    project.server.sql(f"CREATE DATABASE {new_database}")
    seconds = getattr(request, "param", 6)
    slow = f"INSERT INTO shop_log SELECT 'x' FROM numbers({seconds}) WHERE sleepEachRow(1) = 0 SETTINGS max_block_size = 1"
    for app, more in (("shop", f"migrations.RunSQL({slow!r}, migrations.RunSQL.noop)"), ("blog", "")):
        project.write_migration("0001_initial", f"""
            class Migration(migrations.Migration):
                operations = [
                    migrations.CreateTable("Log", [("what", Column("String"))], {{"engine": "MergeTree", "order_by": ["what"]}}),
                    {more}
                ]
        """, app)
    running = project.popen("migrate", "shop")
    wait_for("the slow step", lambda: is_slow(project) or running.poll() is not None)
    assert running.poll() is None, running.communicate()
    yield project, running
    running.kill()
    running.communicate()


@pytest.mark.parametrize("busy", [20], indirect=True)
def test_two_runs_with_different_plans(busy):
    """While one is in the middle of a migration, the records differ. The other has to wait, and not to complain."""
    project, first = busy
    second = project.run("migrate", "blog")
    assert second.code == 0 and "Another run was at work" in second.out, second
    assert first.wait(timeout=60) == 0
    assert sorted(project.applied()) == ["blog/0001_initial", "shop/0001_initial"]
    assert project.recorded("shop") == project.recorded("blog") == ["0001_initial"]


def test_a_dead_run_is_not_waited_for_for_ever(busy):
    """Its name stays with the lock. When it has shown no sign of life for a while, the difference is a real one."""
    project, first = busy
    for child in os.popen(f"pgrep -P {first.pid}").read().split():
        os.kill(int(child), signal.SIGKILL)
    first.kill()
    second = project.run("migrate", "blog", timeout=150)
    assert second.code == 65 and "shop/0001_initial is only partly applied" in second.err, second
    assert "`manage.py migrate shop 0001_initial` goes on with it" in second.err, second
    assert project.recorded("blog") == []


def test_a_dead_run_is_not_at_work(busy):
    project, first = busy
    for child in os.popen(f"pgrep -P {first.pid}").read().split():
        os.kill(int(child), signal.SIGKILL)
    first.kill()

    def holder():
        return json.loads(project.ok("clickhouse", "status", "--json"))["holder"]

    assert holder()["direction"] == "up"
    wait_for("the end of the lock", lambda: holder()["is_alive"] is False)
    status = project.ok("clickhouse", "status")
    assert "At work" not in status and "stopped at step 2: the run was cut off" in status, status


@pytest.mark.parametrize("busy", [300], indirect=True)
def test_each_command_waits_as_long_as_it_is_told(busy):
    project, first = busy
    project.settings["keephouse"]["LOCK_WAIT"] = 600
    project.save()
    settled = ("clickhouse", "settle", "shop/0001_initial", "--not-run")
    waiting = [project.popen(*args) for args in (
        ("migrate", "blog", "--clickhouse-wait", "1"), ("migrate", "blog", "--fake", "--clickhouse-wait", "1"),
        (*settled, "--wait", "1"),
    )]
    for one in waiting:
        out, err = one.communicate(timeout=120)
        assert one.returncode == 69 and "is at work" in err, (one.args, one.returncode, out, err)
    project.settings["keephouse"]["LOCK_WAIT"] = 1
    project.save()
    assert project.run(*settled, timeout=120).code == 69
    # Nobody has written anything down, also not the one with --fake.
    assert project.recorded("blog") == [] and first.poll() is None
    status = project.ok("clickhouse", "status")
    assert "at work on step 2" in status and re.search(r"^At work: Django, process \d+$", status, re.M), status
    holder = json.loads(project.ok("clickhouse", "status", "--json"))["holder"]
    assert holder == {"place": re.search("Django, process.*", status)[0], "direction": "up", "is_alive": True}
    project.sql("KILL QUERY WHERE query LIKE 'INSERT%sleepEachRow%' AND current_database = currentDatabase() ASYNC")


def test_the_executor_alone_keeps_the_order(project):
    """Without the command nobody has compared the two records, and the engine is the last one that can."""
    project.write_migration("0001_initial", """
        class Migration(migrations.Migration):
            operations = [migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]})]
    """)
    project.write_migration("0002_more", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_initial")]
            operations = [migrations.CreateTable("Other", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]})]
    """)
    project.ok("migrate", "shop", "0001")
    project.ok("clickhouse", "settle", "shop/0001_initial", "--not-run")
    said = project.python("""
        from django.db import connection
        from django.db.migrations.executor import MigrationExecutor
        try:
            MigrationExecutor(connection).migrate([("shop", "0002_more")])
        except Exception as error:
            print(type(error).__name__, error)
    """)
    assert said.startswith("Refused shop/0002_more needs shop/0001_initial, which is not applied in ClickHouse"), said
    assert project.tables() == ["shop_log"] and project.recorded() == ["0001_initial"]


def test_a_plan_shows_the_steps_and_what_forbids_them(project):
    project.models(MODELS)
    project.ok("makemigrations")
    project.sql("CREATE TABLE shop_log (x UInt8) ENGINE = Memory")
    plan = project.run("clickhouse", "plan")
    assert plan.code == 65 and "1. create table shop_log" in plan.out, plan
    assert "shop_log exists already" in plan.err, plan
    plan = project.run("clickhouse", "plan", "--json")
    [line] = plan.out.splitlines()
    found = json.loads(line)
    assert plan.code == 65 and found["migrations"][0]["steps"] and found["refusals"], plan
    # And `migrate` says it before anything has changed.
    done = project.run("migrate", "shop")
    assert done.code == 65 and "shop_log exists already" in done.err and "Applying" not in done.out, done
    assert project.recorded() == []


def test_a_stranger_that_stopped_part_way(project):
    """Newer code has begun with it. Older code does not know how it goes on, and says that it is there only in part."""
    project.write_migration("0001_log", """
        class Migration(migrations.Migration):
            operations = [migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]})]
    """)
    statement, code = "migrations.RunSQL({!r})", "migrations.RunPython(fail)"
    bad = "INSERT INTO shop_log SELECT throwIf(number = 0, 'no luck') FROM numbers(1)"
    for name, operation in (("0002_sql", statement.format(bad)), ("0002_code", code)):
        file = project.write_migration(name, f"""
            def fail(apps, clickhouse):
                raise ValueError

            class Migration(migrations.Migration):
                dependencies = [("shop", "0001_log")]
                operations = [migrations.AddColumn("Log", "a", Column("UInt8")), {operation}]
        """)
        assert project.run("migrate", "shop").code == (75 if operation != code else 1)
        file.unlink()
        out = project.ok("migrate", "shop")
        assert f"Warning: ClickHouse has shop/{name}, and this project has no such migration" in out, out
        status = project.ok("clickhouse", "status")
        assert re.search(rf"^partly +in ClickHouse, unknown to this project +shop/{name}$", status, re.M), status
        if operation != code:
            assert "stopped at step 2: " in status and "luck" not in status, status
        check = project.run("clickhouse", "check")
        assert check.code == 2 and f"critical: shop/{name}: shop/{name} is there only in part" in check.out, check
        assert "[migrations/half-way]" in check.out and "no such file" not in check.out, check
        project.ok("clickhouse", "settle", f"shop/{name}", "--not-run")
        project.sql("ALTER TABLE shop_log DROP COLUMN a")


def test_a_number_that_another_run_has_passed_over_does_not_count(project):
    """A host that was away can bring back a record of somebody who did not have the lock any more."""
    project.write_migration("0001_initial", CODE)
    project.ok("migrate", "shop")
    where = f"scope = '{project.database}' AND migration = 'shop/0001_initial' AND event = 'applied'"
    number = int(project.server.sql(f"SELECT seq FROM keephouse.migrations WHERE {where}"))
    project.record("locked", format=1, place="another", ttl_ms=1000, skipped=[number])
    project.record("released")
    found = project.ledger()["shop/0001_initial"]
    # With that record it would have come to its end, and be on its way back.
    assert (found["state"], found["direction"]) == ("partly", "up"), found


def test_a_change_by_hand(project):
    project.models(MODELS)
    project.ok("makemigrations")
    project.models(MODELS.replace("    class Meta", '    note = Column("String")\n    class Meta'))
    project.ok("makemigrations")
    project.ok("migrate", "shop")
    assert "No problems found" in project.ok("clickhouse", "check")
    project.sql("ALTER TABLE shop_log DROP COLUMN note")
    check = project.run("clickhouse", "check")
    assert check.code == 2 and "[migrations/changed-by-hand]" in check.out and "lacks the column note that shop/0002_" in check.out, check


def test_a_table_that_was_left_closed(project):
    """As a copy leaves it that nobody ends."""
    project.models(MODELS)
    project.ok("makemigrations")
    project.ok("migrate", "shop")
    project.sql("ALTER TABLE shop_log MODIFY SETTING max_parts_in_total = 0")
    check = project.run("clickhouse", "check")
    assert check.code == 2 and "refuses every insert" in check.out and "[migrations/held-back]" in check.out, check
    [reset] = re.findall(r"on each of these hosts run: (.*?);", check.out)
    project.sql(reset)
    assert "No problems found" in project.ok("clickhouse", "check")


def test_a_step_that_does_not_exist(project):
    project.models(MODELS)
    project.ok("makemigrations")
    done = project.run("clickhouse", "settle", "shop/0001_initial", "--step", "9", "--done")
    assert done.code == 1 and "shop/0001_initial has no step 9: it has 1 on the way up" in done.err, done
    assert "Traceback" not in done.err, done


@pytest.mark.parametrize(("unsettled", "problem", "at_work", "words"), [
    (True, None, False, "stopped at step 2: the run was cut off"),
    (False, None, False, "stopped after step 2: the run was cut off"),
    (True, None, True, "at work on step 2"),
    (False, None, True, "at work after step 2"),
    (True, {"rule": "x", "message": "no table"}, True, "stopped at step 2: no table"),
    (False, {"rule": "x", "message": "no table"}, False, "stopped at step 2: no table"),
    (None, None, False, "stopped at step 2: the run was cut off"),
    (None, None, True, "at work on step 2"),
])
def test_a_step_that_is_done_is_told_from_one_that_was_cut_off(offline, unsettled, problem, at_work, words):
    # Of a copy, the ledger has the end of its parts.
    is_part = {"part": "copy"} if unsettled is None else {}
    stopped = {"migration": "shop/1", "step": 2, "unsettled": bool(unsettled), "problem": problem, **is_part}
    out = offline.python(f"""
        from django_keephouse.management.commands.clickhouse import _where
        print(_where({stopped!r}, "shop/1", {at_work}))
    """)
    assert out == words + "\n"
