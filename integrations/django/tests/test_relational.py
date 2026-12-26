"""The relational database while ClickHouse works, and what happens to its connection."""

from __future__ import annotations

import re
import threading
import time

import pytest

from . import servers
from .project import Project

pytestmark = pytest.mark.docker

SLOW = "INSERT INTO t SELECT sleepEachRow(1) FROM numbers({}) SETTINGS max_block_size = 1, max_insert_threads = 1"
#: The statement itself, and not a question of the engine that has its text in it.
IS_SLOW = "SELECT count() FROM system.processes WHERE query LIKE 'INSERT%sleepEachRow%' AND elapsed > 0.5"


@pytest.fixture(params=["postgres", "mysql"])
def shop(request, tmp_path, new_database):
    """A model, a slow migration of ClickHouse, and another change of the model."""
    relational = getattr(servers, request.param)()
    server = servers.clickhouse()
    server.sql(f"CREATE DATABASE {new_database}")
    project = Project(tmp_path, server, new_database, databases={"default": relational.database()})
    project.relational = relational
    project.name = project.settings["databases"]["default"]["NAME"]
    project.models("""
        class Order(models.Model):
            sku = models.CharField(max_length=20)
            n = models.IntegerField(default=0)
    """)
    project.write("shop/migrations/0001_order.py", """
        from django.db import migrations, models

        class Migration(migrations.Migration):
            operations = [migrations.CreateModel("Order", [("id", models.BigAutoField(primary_key=True)),
                                                           ("sku", models.CharField(max_length=20))])]
    """)
    project.write_migration("0002_slow", f"""
        def look(apps, clickhouse):
            assert apps.get_model("shop", "Order").objects.count() == 0
            clickhouse.client.query("SELECT 1")

        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_order")]
            operations = [
                migrations.RunSQL("CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x", "DROP TABLE t"),
                # In both directions, one of them comes after the slow statement and needs a connection that works.
                migrations.RunPython(look, look),
                migrations.RunSQL({SLOW.format(20)!r}, migrations.RunSQL.noop),
                migrations.RunPython(look, look),
            ]
    """)
    project.write("shop/migrations/0003_n.py", """
        from django.db import migrations, models

        class Migration(migrations.Migration):
            dependencies = [("shop", "0002_slow")]
            operations = [migrations.AddField("order", "n", models.IntegerField(default=0))]
    """)
    return project


def is_slow(project) -> bool:
    # Other tests may be at work on this server.
    return project.sql(IS_SLOW) != "0"


def mine(project) -> list[str]:
    """The sessions of our `migrate` in the relational server."""
    if isinstance(project.relational, servers.MySQL):
        query = f"SELECT id FROM information_schema.processlist WHERE db = '{project.name}'"
    else:
        query = f"SELECT pid FROM pg_stat_activity WHERE datname = '{project.name}'"
    return project.relational.sql(query).split()


def test_no_lock_and_no_transaction_while_clickhouse_works(shop):
    running = shop.popen("migrate")
    servers.wait_for("the slow statement", lambda: is_slow(shop))
    sessions = mine(shop)
    assert sessions, "the test looks at the wrong place"
    if isinstance(shop.relational, servers.MySQL):
        ids = ",".join(sessions)
        threads = f"SELECT thread_id FROM performance_schema.threads WHERE processlist_id IN ({ids})"
        locks = (f"SELECT object_type, object_name, lock_type FROM performance_schema.metadata_locks "
                 f"WHERE owner_thread_id IN ({threads})")
        transactions = f"SELECT trx_id FROM information_schema.innodb_trx WHERE trx_mysql_thread_id IN ({ids})"
    else:
        ids = ",".join(sessions)
        locks = f"SELECT locktype, relation::regclass, mode FROM pg_locks WHERE pid IN ({ids})"
        transactions = f"SELECT state FROM pg_stat_activity WHERE pid IN ({ids}) AND xact_start IS NOT NULL"
    assert shop.relational.sql(locks) == ""
    assert shop.relational.sql(transactions) == ""
    # Somebody else changes the same tables, also the one that Django writes its record into. The server itself says when
    # they are locked: a clock here would also measure how long the client takes to start.
    patience = "SET lock_wait_timeout = 1" if isinstance(shop.relational, servers.MySQL) else "SET lock_timeout = '1s'"
    shop.relational.sql(f"{patience}; ALTER TABLE shop_order ADD COLUMN other int; ALTER TABLE shop_order DROP COLUMN other;"
                        "ALTER TABLE django_migrations ADD COLUMN other int; ALTER TABLE django_migrations DROP COLUMN other", shop.name)
    assert is_slow(shop), "it was over before the test looked"
    out, err = running.communicate(timeout=120)
    assert running.returncode == 0, out + err
    assert shop.recorded() == ["0001_order", "0002_slow", "0003_n"]


@pytest.mark.parametrize("back", [False, True], ids=["forwards", "backwards"])
def test_the_connection_ends_in_the_middle(shop, back):
    if back:
        path = shop.folder / "shop/migrations/0002_slow.py"
        path.write_text(path.read_text().replace(SLOW.format(20), "SELECT_1").replace("migrations.RunSQL.noop", repr(SLOW.format(20)))
                        .replace("migrations.RunSQL('SELECT_1'", "migrations.RunSQL('INSERT INTO t VALUES (1)'"))
        shop.ok("migrate")
    args = ["migrate", "shop", "0001"] if back else ["migrate"]
    running = shop.popen(*args)
    servers.wait_for("the slow statement", lambda: is_slow(shop))
    assert mine(shop)
    for session in mine(shop):
        if isinstance(shop.relational, servers.MySQL):
            shop.relational.sql(f"KILL {session}")
        else:
            shop.relational.sql(f"SELECT pg_terminate_backend({session})")
    servers.wait_for("the end of the sessions", lambda: mine(shop) == [], 15)
    out, err = running.communicate(timeout=120)
    assert running.returncode == 0, out + err
    assert shop.recorded() == (["0001_order"] if back else ["0001_order", "0002_slow", "0003_n"])
    assert shop.applied() == ([] if back else ["shop/0002_slow"])


def test_all_connections_of_a_pool_end_in_the_middle(shop):
    """Whatever cuts a silent connection cuts the idle ones of the pool too."""
    if isinstance(shop.relational, servers.MySQL):
        pytest.skip("Django has pools for PostgreSQL only")
    shop.settings["databases"]["default"]["OPTIONS"] = {"pool": {"min_size": 3, "max_size": 3}}
    shop.save()
    running = shop.popen("migrate")
    servers.wait_for("the slow statement", lambda: is_slow(shop))
    assert len(mine(shop)) == 3
    for session in mine(shop):
        shop.relational.sql(f"SELECT pg_terminate_backend({session})")
    out, err = running.communicate(timeout=120)
    assert running.returncode == 0, out + err
    assert shop.recorded() == ["0001_order", "0002_slow", "0003_n"]


def test_a_session_that_still_works_is_kept(shop):
    """What a project has set in it, such as the role, holds for the migrations that follow."""
    code = """
        import re
        from django.core.management import call_command
        from django.db import connection
        who = "SELECT connection_id()" if connection.vendor == "mysql" else "SELECT pg_backend_pid()"
        def session():
            with connection.cursor() as cursor:
                cursor.execute(who)
                return cursor.fetchone()[0]
        before = session()
        call_command("migrate", verbosity=0)
        print(before == session())
    """
    assert shop.python(code) == "True\n"


def test_two_at_once_run_each_step_once(shop):
    results = {}

    def migrate(number: int) -> None:
        results[number] = shop.run("migrate")

    threads = [threading.Thread(target=migrate, args=(number,)) for number in range(2)]
    # Two that make the same relational table at once do not get along in Django either.
    shop.ok("migrate", "auth")
    shop.ok("migrate", "shop", "0001")
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert [done.code for done in results.values()] == [0, 0], results
    assert shop.sql("SELECT count() FROM t") == "20"
    assert shop.recorded() == ["0001_order", "0002_slow", "0003_n"]
    assert sum("Another migrate was at work" in done.out for done in results.values()) == 1, results


def test_inside_a_transaction_it_is_refused(shop):
    code = """
        from django.core.management import call_command
        from django.db import transaction
        try:
            with transaction.atomic():
                call_command("migrate", verbosity=0)
        except Exception as error:
            print(type(error).__name__, getattr(error, "rule", ""))
    """
    if isinstance(shop.relational, servers.MySQL):
        shop.ok("migrate", "shop", "0001")
    assert re.fullmatch(r"Refused in-transaction\n", shop.python(code))
    assert shop.sql("EXISTS TABLE t") == "0"


def test_the_whole_way_back(shop):
    shop.ok("migrate")
    shop.ok("migrate", "shop", "zero")
    assert shop.recorded() == [] and shop.tables() == []
