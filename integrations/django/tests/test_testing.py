"""The tests of a project: Django's runner, --parallel, pytest-django and xdist make the tables from the migrations."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import urllib.error
import urllib.request

import pytest

from . import servers
from .project import Done, Project

pytestmark = pytest.mark.docker

MODELS = """
class Order(models.Model):
    sku = models.CharField(max_length=20)

class Event(tables.Table):
    n = Column("UInt32")
    class Meta:
        engine = "MergeTree"
        order_by = "n"

class Total(tables.Table):
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "tuple()"

class TotalView(tables.MaterializedView):
    class Meta:
        to = Total
        query = f"SELECT sum(n) AS n FROM {Event}"
"""

TESTS = """
from django_keephouse import client
from django_keephouse.testing import TestCase, TransactionTestCase
from django.test import TestCase as PlainTestCase
from shop.models import Event, Order, Total


def count():
    return client().query(f"SELECT count() FROM {Event}").result_rows[0][0]


class Writes:
    def look(self):
        self.assertEqual(count(), 0)
        self.assertEqual(client().query(f"SELECT count() FROM {Total}").result_rows[0][0], 0)
        self.assertEqual(Order.objects.count(), 0)
        Order.objects.create(sku="a")
        client().insert(Event.db_table, [[1], [2]], column_names=["n"])
        self.assertEqual(count(), 2)
        self.assertEqual(client().query(f"SELECT sum(n) FROM {Total}").result_rows[0][0], 3)
        self.assertTrue(client().query("SELECT currentDatabase()").result_rows[0][0].startswith("test_"))

    def test_one(self):
        self.look()

    def test_two(self):
        self.look()


class First(Writes, TestCase):
    pass


class Second(Writes, TestCase):
    pass


class Third(Writes, TransactionTestCase):
    pass


class Shared(TestCase):
    @classmethod
    def setUpTestData(cls):
        client().insert(Event.db_table, [[7]], column_names=["n"])

    def test_one(self):
        self.assertEqual(count(), 1)

    def test_two(self):
        self.assertEqual(count(), 1)


class Plain(PlainTestCase):
    def test_no_clickhouse(self):
        self.assertEqual(Order.objects.count(), 0)
"""

PYTEST = """
import pytest
from shop.models import Event, Order


@pytest.mark.parametrize("number", range(6))
@pytest.mark.django_db
def test_rows(clickhouse, number):
    assert clickhouse.query(f"SELECT count() FROM {Event}").result_rows[0][0] == 0
    assert Order.objects.count() == 0
    Order.objects.create(sku="a")
    clickhouse.insert(Event.db_table, [[1]], column_names=["n"])
    assert clickhouse.query(f"SELECT count() FROM {Event}").result_rows[0][0] == 1
"""


@pytest.fixture
def tested(project) -> Project:
    project.models(MODELS)
    project.ok("makemigrations")
    project.write("shop/tests.py", TESTS)
    project.write("test_rows.py", PYTEST)
    project.write("pytest.ini", "[pytest]\nDJANGO_SETTINGS_MODULE = settings\npython_files = test_*.py\n")
    # The real database, whose tables no test may touch.
    project.ok("migrate")
    project.sql("INSERT INTO shop_event VALUES (99)")
    return project


def databases(project: Project) -> list[str]:
    return project.server.sql(f"SELECT name FROM system.databases WHERE name LIKE 'test_{project.database}%' ORDER BY name").split()


def keep_on_disk(project: Project) -> None:
    """SQLite's database for tests is in memory otherwise, and nothing can be kept."""
    project.settings["databases"]["default"]["TEST"] = {"NAME": str(project.folder / "test.sqlite3")}
    project.save()


def run_pytest(project: Project, *args: str) -> Done:
    if "KEEPHOUSE_TEST_INSTALLED" not in os.environ:
        # pip installs the entry point that names it.
        args = ("-p", "django_keephouse.pytest_plugin", *args)
    done = subprocess.run([sys.executable, "-m", "pytest", "-q", *args], cwd=project.folder, env=project.environment(),
                          capture_output=True, text=True, timeout=300, check=False)
    return Done(done.returncode, done.stdout, done.stderr)


@pytest.fixture(autouse=True)
def nothing_else_is_touched(request, tested):
    yield
    assert tested.sql("SELECT n FROM shop_event") == "99"
    if not request.node.get_closest_marker("keeps"):
        assert databases(tested) == []


def test_djangos_runner(tested):
    done = tested.run("test", "shop")
    assert done.code == 0 and "Ran 9 tests" in done.err, done


@pytest.mark.parametrize("method", ["fork", "spawn", "forkserver"])
def test_parallel(tested, method):
    tested.write("run.py", f"""
        import multiprocessing, os, sys
        if __name__ == "__main__":
            multiprocessing.set_start_method({method!r})
            os.environ["DJANGO_SETTINGS_MODULE"] = "settings"
            from django.core.management import execute_from_command_line
            execute_from_command_line(sys.argv)
    """)
    done = subprocess.run([sys.executable, "run.py", "test", "shop", "--parallel", "3", "-v", "2"], cwd=tested.folder,
                          env=tested.environment(OBJC_DISABLE_INITIALIZE_FORK_SAFETY="YES"), capture_output=True, text=True,
                          timeout=300, check=False)
    if method == "forkserver" and "forkserver" in done.stderr and done.returncode:
        # It gives up when it has made its database already, and leaves that and ours. The next run takes them away.
        assert databases(tested) != []
        tested.ok("test", "shop")
        assert databases(tested) == []
        pytest.skip("Django has no way to run tests with forkserver")
    assert done.returncode == 0 and "Ran 9 tests" in done.stderr, done.stdout + done.stderr
    assert "in 3 processes" in done.stdout + done.stderr or "Found 9 test" in done.stdout, done.stdout


@pytest.mark.keeps
def test_keepdb(tested):
    keep_on_disk(tested)
    assert tested.run("test", "shop", "--keepdb").code == 0
    [kept] = databases(tested)
    made = tested.server.sql(f"SELECT metadata_modification_time FROM system.tables WHERE database = '{kept}' AND name = 'shop_event'")
    tested.ok("test", "shop", "--keepdb")
    assert databases(tested) == [kept]
    assert made == tested.server.sql(
        f"SELECT metadata_modification_time FROM system.tables WHERE database = '{kept}' AND name = 'shop_event'")
    # A new migration comes on top.
    tested.models(MODELS.replace('n = Column("UInt32")', 'n = Column("UInt32")\n    more = Column("UInt8")'))
    tested.ok("makemigrations")
    tested.ok("test", "shop", "--keepdb")
    assert "more" in tested.server.sql(f"SELECT name FROM system.columns WHERE database = '{kept}' AND table = 'shop_event'")
    tested.server.sql(f"DROP DATABASE {kept} SYNC")


def test_pytest(tested):
    done = run_pytest(tested, "test_rows.py")
    assert done.code == 0 and "6 passed" in done.out, done


def test_xdist(tested):
    done = run_pytest(tested, "test_rows.py", "-n", "3")
    assert done.code == 0 and "6 passed" in done.out, done


@pytest.mark.keeps
def test_reuse_db(tested):
    keep_on_disk(tested)
    for _ in range(2):
        done = run_pytest(tested, "test_rows.py", "--reuse-db")
        assert done.code == 0, done
    [kept] = databases(tested)
    done = run_pytest(tested, "test_rows.py", "--create-db")
    assert done.code == 0 and databases(tested) in ([], [kept]), done
    tested.server.sql(f"DROP DATABASE IF EXISTS {kept} SYNC")


def test_nomigrations_says_why(tested):
    done = run_pytest(tested, "test_rows.py", "--nomigrations")
    assert done.code == 1 and "With pytest's --nomigrations there are no ClickHouse tables" in done.out, done


def test_a_test_that_is_not_ours_is_told_so(tested):
    tested.write("shop/tests.py", """
        from django.test import SimpleTestCase
        from django_keephouse import client

        class Wrong(SimpleTestCase):
            def test_it(self):
                client()
    """)
    done = tested.run("test", "shop")
    assert done.code == 1 and "Derive the test from django_keephouse.testing.TestCase" in done.err, done


def test_tests_without_clickhouse(tested):
    tested.settings["keephouse"].update(URLS=["http://127.0.0.1:1"], TEST_DATABASE=None)
    tested.save()
    tested.write("shop/tests.py", """
        from django.test import TestCase
        from shop.models import Order

        class Plain(TestCase):
            def test_it(self):
                self.assertEqual(Order.objects.count(), 0)
    """)
    tested.ok("test", "shop")


def test_a_database_that_is_not_for_tests_is_never_dropped(tested):
    name = servers.unique("precious").replace("-", "_")
    tested.server.sql(f"CREATE DATABASE {name}")
    tested.server.sql(f"CREATE TABLE {name}.t (x UInt8) ENGINE = MergeTree ORDER BY x")
    tested.settings["keephouse"]["TEST_DATABASE"] = name
    tested.save()
    done = tested.run("test", "shop")
    assert done.code != 0 and "was not made by django-keephouse for tests" in done.err, done
    assert tested.server.sql(f"EXISTS TABLE {name}.t") == "1"


def test_a_run_that_was_killed_does_not_stand_in_the_way(tested):
    tested.write("shop/tests.py", """
        import os, signal
        from django_keephouse import client
        from django_keephouse.testing import TestCase

        class Dies(TestCase):
            def test_it(self):
                client()
                os.kill(os.getpid(), signal.SIGKILL)
    """)
    assert tested.run("test", "shop").code < 0
    assert len(databases(tested)) == 1
    tested.write("shop/tests.py", TESTS)
    done = tested.run("test", "shop", "--noinput")
    assert done.code == 0, done


@pytest.mark.keeps
def test_testserver_works_on_databases_for_tests(tested):
    """It migrates, like the tests, and serves pages. None of that may reach the real database."""
    # The code is ahead of the real database.
    tested.models(MODELS.replace('n = Column("UInt32")', 'n = Column("UInt32")\n    more = Column("UInt8")'))
    tested.ok("makemigrations")
    tested.write("urls.py", """
        from django.http import HttpResponse
        from django.urls import path
        from django_keephouse import client
        from shop.models import Event

        def page(request):
            client().insert(Event.db_table, [[5]], column_names=["n"])
            return HttpResponse(str(client().query(f"SELECT currentDatabase(), sum(n) FROM {Event}").result_rows[0]))

        urlpatterns = [path("", page)]
    """)
    with (tested.folder / "settings.py").open("a") as file:
        file.write('\nROOT_URLCONF = "urls"\nALLOWED_HOSTS = ["127.0.0.1"]\n')
    tested.write("nothing.json", '[{"model": "shop.order", "fields": {"sku": "a"}}]')
    # Django leaves its database there when it ends, and so do we. The next one starts anew.
    for _ in range(2):
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        running = tested.popen("testserver", "nothing.json", "--noinput", "--addrport", f"127.0.0.1:{port}")

        def page(address: str = f"http://127.0.0.1:{port}/", running=running) -> str | None:
            assert running.poll() is None, running.communicate()
            try:
                return urllib.request.urlopen(address, timeout=30).read().decode()
            except urllib.error.HTTPError as error:
                raise AssertionError(error.read().decode()) from None
            except OSError:
                return None

        try:
            assert servers.wait_for("the page", page) == f"('test_{tested.database}', 5)"
        finally:
            for child in os.popen(f"pgrep -P {running.pid}").read().split():
                os.kill(int(child), signal.SIGTERM)
            running.terminate()
            running.communicate()
    assert list(tested.columns("shop_event")) == ["n"]
    assert len(tested.applied()) == len(tested.recorded()) - 1 == 1
    tested.server.sql(f"DROP DATABASE test_{tested.database} SYNC")


def test_a_project_that_keeps_its_mail_in_memory(tested):
    """The first mail makes `mail.outbox`, which looks like a test. It is a common setting in development."""
    with (tested.folder / "settings.py").open("a") as file:
        file.write('\nEMAIL_BACKEND = "django.core.mail.backends.locmem.EmailBackend"\n')
    out = tested.python("""
        from django.core.mail import send_mail
        from django_keephouse import client
        from shop.models import Event
        for _ in range(2):
            print(client().query(f"SELECT currentDatabase(), n FROM {Event}").result_rows)
            send_mail("hello", "text", "a@example.org", ["b@example.org"])
    """)
    assert out == f"[('{tested.database}', 99)]\n" * 2
    tested.write("shop/migrations/0003_mail.py", """
        from django.db import migrations

        def tell(apps, schema_editor):
            from django.core.mail import send_mail
            send_mail("hello", "text", "a@example.org", ["b@example.org"])

        class Migration(migrations.Migration):
            dependencies = [("shop", "0002_event_total_totalview")]
            operations = [migrations.RunPython(tell, migrations.RunPython.noop)]
    """)
    tested.write_migration("0004_more", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0003_mail")]
            operations = [migrations.CreateTable("More", [("x", Column("UInt8"))], {"engine": "MergeTree", "order_by": ["x"]})]
    """)
    tested.ok("migrate")
    assert "shop_more" in tested.tables()


def test_a_failed_clickhouse_error_travels_between_processes(tested):
    out = tested.python("""
        import pickle
        from django_keephouse.errors import Refused
        error = pickle.loads(pickle.dumps(Refused("no", rule="r", fix="f")))
        print(type(error).__name__, error.message, error.rule, error.fix, error.returncode)
    """)
    assert out == "Refused no r f 65\n"
