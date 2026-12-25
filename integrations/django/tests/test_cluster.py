"""Two replicas."""

from __future__ import annotations

import json

import pytest

from . import servers
from .chain import RELEASES
from .test_chain import live

pytestmark = pytest.mark.docker


def replicated(models: str) -> str:
    return models.replace('engine = "', 'engine = "Replicated')


def on(host: servers.ClickHouse, project, sql: str) -> str:
    return host.sql(sql, project.database)


def test_every_replica_gets_every_release(cluster_project):
    project = cluster_project
    hosts = servers.cluster().hosts
    after = []
    for release in RELEASES:
        project.models(replicated(release.models))
        project.ok("makemigrations", answers=release.answers)
        project.ok("migrate")
        if release.name == "create":
            project.sql("INSERT INTO shop_event (at, sku, n) SELECT now(), toString(number), number FROM numbers(50)")
        shapes = live(project)
        project.server = hosts[1]
        assert live(project) == shapes, release.name
        project.server = hosts[0]
        after.append((project.migrations()[-1], shapes))
    for host in hosts:
        assert on(host, project, "SELECT count(), sum(quantity) FROM sales FINAL") == "50\t1225"
    for name, shapes in reversed(after[:-1]):
        project.ok("migrate", "shop", name)
        assert live(project) == shapes, name
    for host in hosts:
        assert on(host, project, "SELECT count(), sum(n) FROM shop_event") == "50\t1225"
    assert "critical" not in project.ok("clickhouse", "check")


MODELS = """
class Event(tables.Table):
    n = Column("UInt32")
    class Meta:
        engine = "ReplicatedMergeTree"
        order_by = "n"
"""


def test_a_host_that_is_down(cluster_project):
    project = cluster_project
    first, second = servers.cluster().hosts
    project.models(MODELS)
    project.ok("makemigrations")
    project.ok("migrate")
    project.models(MODELS + MODELS.replace("Event", "Other"))
    project.ok("makemigrations")
    second.kill()
    done = project.run("migrate")
    assert done.code not in (0, 75) and "Applying shop" not in done.out, done
    assert "ch2" in done.err and "--clickhouse-leave-behind" in done.err, done
    # Nobody can say that there are no problems.
    check = project.run("clickhouse", "check")
    assert check.code == 1 and "not checked: ch2" in check.out and "No problems found" not in check.out, check
    out = project.ok("migrate", "--clickhouse-leave-behind", "ch2")
    assert "OK" in out and len(project.recorded()) == 2
    assert "done, but not checked on ch2" in out
    # The next run says it too, and so does whoever looks.
    status = project.run("clickhouse", "status")
    assert status.code == 1 and "ch2" in status.text, status
    second.start()
    # Docker gives it another port each time.
    project.settings["keephouse"]["URLS"] = [host.url for host in servers.cluster().hosts]
    project.save()
    # ClickHouse brings what waits in its queue. After a longer absence that is gone, so take away what it brought.
    servers.wait_for("the queue", lambda: on(second, project, "EXISTS TABLE shop_other") == "1")
    on(second, project, "DROP TABLE shop_other SYNC")
    check = project.run("clickhouse", "check")
    assert check.code == 2 and "shop_other is missing on ch2" in check.out, check
    assert "`manage.py clickhouse repair` compares and repairs it" in check.out, check
    plan = project.ok("clickhouse", "repair", "--plan")
    assert "ch2" in plan
    project.ok("clickhouse", "repair", "--yes")
    assert on(second, project, "EXISTS TABLE shop_other") == "1"
    assert "No problems found" in project.ok("clickhouse", "check")


def test_a_check_without_every_address(cluster_project):
    """It finds less then, and has to say so. The answer in JSON stays one line."""
    project = cluster_project
    project.models(MODELS)
    project.ok("makemigrations")
    project.ok("migrate")
    second = servers.cluster().hosts[1]
    on(second, project, "ALTER TABLE shop_event MODIFY COMMENT 'by hand'")
    on(second, project, "SYSTEM FLUSH LOGS")
    urls = project.settings["keephouse"]["URLS"]
    check = project.run("clickhouse", "check")
    assert check.code == 2 and "[migrations/host-differs]" in check.out and "address" not in check.err, check
    project.settings["keephouse"]["URLS"] = urls[:1]
    project.save()
    for options in ([], ["--json"]):
        check = project.run("clickhouse", "check", *options)
        assert "Warning: there is not an address for every host" in check.err, check
        assert "host-differs" not in check.out, check
    assert json.loads(check.out)["format"] == 1


def forget_queued_statements() -> None:
    """ClickHouse does that itself when a host is away for a week."""
    keeper = ("exec", servers.cluster_as_it_is().hosts[0].container, "clickhouse", "keeper-client", "-h", "127.0.0.1", "-p", "9181", "-q")
    folder = "/clickhouse/task_queue/ddl"
    for name in servers.docker(*keeper, f"ls '{folder}'").split():
        servers.docker(*keeper, f"rmr '{folder}/{name}'")


def test_repair_deletes_data_only_with_the_name_of_the_database(cluster_project):
    project = cluster_project
    _, second = servers.cluster().hosts
    project.models(MODELS + MODELS.replace("Event", "Other"))
    project.ok("makemigrations")
    project.ok("migrate")
    project.sql("INSERT INTO shop_other SELECT number FROM numbers(10) SETTINGS insert_quorum = 2")
    project.models(MODELS)
    project.ok("makemigrations")
    second.kill()
    project.ok("migrate", "--clickhouse-leave-behind", "ch2")
    forget_queued_statements()
    second.start()
    project.settings["keephouse"]["URLS"] = [host.url for host in servers.cluster().hosts]
    project.save()

    def rows() -> str:
        return on(second, project, "SELECT count() FROM shop_other")

    assert "This deletes data for good" in project.ok("clickhouse", "repair", "--plan")
    done = project.run("clickhouse", "repair", "--yes")
    assert done.code == 65 and f"Say --yes --confirm {project.database}" in done.err and rows() == "10", done
    done = project.run("clickhouse", "repair", "--yes", "--confirm", "other")
    assert done.code == 65 and rows() == "10", done
    done = project.run("clickhouse", "repair", "--confirm", project.database)
    assert done.code == 65 and rows() == "10", done
    out = project.ok("clickhouse", "repair", "--yes", "--confirm", project.database)
    assert "DROP TABLE" in out and on(second, project, "EXISTS TABLE shop_other") == "0"
    assert "No problems found" in project.ok("clickhouse", "check")


def test_the_databases_for_tests_are_on_every_host(cluster_project):
    project = cluster_project
    project.models(MODELS)
    project.ok("makemigrations")
    project.write("shop/tests.py", """
        from django_keephouse import client
        from django_keephouse.testing import TestCase
        from shop.models import Event

        class Rows(TestCase):
            def look(self):
                everywhere = f"clusterAllReplicas('main', currentDatabase(), '{Event.db_table}')"
                self.assertEqual(client().query(f"SELECT count() FROM {everywhere}").result_rows, [(0,)])
                client().insert(Event.db_table, [[1]], column_names=["n"], settings={"insert_quorum": 2})
                self.assertEqual(client().query(f"SELECT count() FROM {everywhere}").result_rows, [(2,)])

            def test_one(self):
                self.look()

            def test_two(self):
                self.look()
    """)
    project.ok("test", "shop")
    for host in servers.cluster().hosts:
        assert host.sql(f"SELECT count() FROM system.databases WHERE name LIKE 'test_{project.database}%'") == "0"


def test_status_as_json_names_the_unchecked(cluster_project):
    project = cluster_project
    project.models(MODELS)
    project.ok("makemigrations")
    project.ok("migrate")
    servers.cluster().hosts[1].kill()
    done = project.run("clickhouse", "status", "--json")
    assert done.code == 1 and "ch2" in json.dumps(json.loads(done.out)["unchecked"]), done
