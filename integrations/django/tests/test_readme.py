"""The five minutes of the README, word for word."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

import pytest

from . import servers

ROOT = Path(__file__).resolve().parent.parent

pytestmark = pytest.mark.docker


def blocks(language: str, start: str) -> list[str]:
    """What the README shows in this language after a text."""
    text = (ROOT / "README.md").read_text()
    assert text.count(start) == 1
    return re.findall(rf"```{language}\n(.*?)```", text.split(start)[1], re.DOTALL)


def test_the_example_of_a_function_runs(project):
    copy = blocks("python", "take over columns, and later changes of the model too:")[0]
    project.models("\nclass Order(models.Model):\n    sku = models.CharField(max_length=20)\n\n" + copy)
    project.ok("makemigrations")
    project.ok("migrate")
    project.python("from shop.models import Order; Order.objects.bulk_create(Order(sku=str(n)) for n in range(25_000))")
    project.sql("CREATE DICTIONARY prices (id UInt64, sku String) PRIMARY KEY id "
                f"SOURCE(CLICKHOUSE(TABLE 'shop_ordercopy' DB '{project.database}')) LAYOUT(FLAT()) LIFETIME(0)")
    example = blocks("python", "writes a file for your own:")[0]
    assert '("shop", "0004_ordercopy")' in example
    project.write("shop/migrations/0005_fill.py", example.replace("0004_ordercopy", project.migrations()[-1]))
    out = project.ok("migrate")
    assert "1. Python fill" in out and "2. system" in out
    assert project.sql("SELECT count(), uniqExact(sku) FROM shop_ordercopy") == "25000\t25000"


def test_the_rights_are_enough_and_repair_names_what_it_lacks(project):
    """One user without what only `repair` needs, then the same one with it."""
    for_all, for_a_copy, for_repair = blocks("sql", "\n### Rights\n")
    user = f"u_{project.database}"

    def grant(text: str) -> None:
        for statement in filter(None, map(str.strip, text.split(";"))):
            project.server.sql(statement.replace("shop.*", f"{project.database}.*").replace("migrator", user))

    project.server.sql(f"CREATE USER {user} IDENTIFIED BY 'right'")
    grant(for_all)
    project.settings["keephouse"].update(USER=user, PASSWORD="right")
    project.save()
    project.write_migration("0001_log", """
        def fill(apps, clickhouse):
            clickhouse.client.insert("shop_log", [["a"]], column_names=["what"])

        class Migration(migrations.Migration):
            operations = [
                migrations.CreateTable("Log", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]}),
                migrations.CreateTable("Copy", [("what", Column("String"))], {"engine": "MergeTree", "order_by": ["what"]}),
                migrations.CreateMaterializedView("View", {"to": "shop_copy", "query": "SELECT what FROM shop_log"}),
                migrations.RunPython(fill, migrations.RunPython.noop),
            ]
    """)
    project.write_migration("0002_key", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_log")]
            operations = [migrations.AlterTable("Copy", {"order_by": []}), migrations.AddColumn("Copy", "n", Column("UInt8"))]
    """)
    project.ok("migrate", "shop", "0001")
    for command in (("clickhouse", "plan"), ("migrate",)):
        refused = project.run(*command)
        assert refused.code == 65 and "DROP TABLE ON `keephouse`.*" in refused.err, refused
        assert "the grants for a copy of a table, under Rights in this package's README" in refused.err, refused
    grant(for_a_copy)
    project.ok("clickhouse", "plan")
    project.ok("migrate")
    project.ok("clickhouse", "status")
    check = project.run("clickhouse", "check")
    assert check.code == 1 and "not checked: " in check.out and "GRANT SHOW NAMED COLLECTIONS" in check.out, check
    assert "critical" not in check.out and "warning" not in check.out, check
    done = project.run("clickhouse", "repair", "--yes")
    assert done.code == 65 and "GRANT SHOW NAMED COLLECTIONS" in done.err and "Traceback" not in done.err, done

    # What Django has as applied runs without them, but then nobody has looked at the rest.
    project.sql("DROP VIEW shop_view SYNC")
    for name in ("shop_log", *(name for name in project.tables() if name.startswith("shop_copy"))):
        project.sql(f"DROP TABLE {name} SYNC")
    for name in ("0002_key", "0001_log"):
        project.ok("clickhouse", "settle", f"shop/{name}", "--not-run")
    done = project.run("clickhouse", "repair", "--yes")
    assert done.code == 1 and "not checked: whether anything else is missing" in done.out, done
    assert project.sql("SELECT what FROM shop_copy") == "a"

    grant(for_repair)
    [after_a_machine] = re.findall(r"`(GRANT SYSTEM DROP REPLICA.*?)`", (ROOT / "README.md").read_text())
    grant(after_a_machine)
    project.ok("clickhouse", "repair", "--yes")
    assert "No problems found" in project.ok("clickhouse", "check")
    [for_tests] = re.findall(r"`(GRANT ALL ON test_shop.*?)`", (ROOT / "README.md").read_text())
    grant(for_tests.replace("test_shop", f"test_{project.database}"))
    project.write("shop/tests.py", """
        from django_keephouse import client
        from django_keephouse.testing import TestCase

        class Rows(TestCase):
            def test_it(self):
                client().insert("shop_log", [["b"]], column_names=["what"])
                self.assertEqual(client().query("SELECT count() FROM shop_copy").result_rows, [(1,)])
    """)
    project.ok("test", "shop")
    project.ok("migrate", "shop", "zero")
    project.server.sql(f"DROP USER {user}")


def steps() -> list[tuple[str, str, str]]:
    """The blocks under "Five minutes": the language, the words above it, and the text."""
    text = (ROOT / "README.md").read_text().split("## Five minutes")[1].split("\n## ")[0]
    return [(language, above.strip().rpartition("\n\n")[2], block)
            for above, language, block in re.findall(r"(.*?)```(\w+)\n(.*?)```", text, re.DOTALL)]


@pytest.mark.skipif("KEEPHOUSE_TEST_README" not in os.environ, reason="compiles the engine for some minutes")
def test_five_minutes(tmp_path):
    name = servers.unique("readme")
    script = ["set -e"]
    for language, above, block in steps():
        if language == "sh":
            # A person clones, and this machine has other containers.
            block = block.replace("git clone https://github.com/bradleyy/keephouse", f"ln -s {ROOT.parent.parent} keephouse")
            block = block.replace("shop-clickhouse", name).replace("docker run -d", "docker run -d --memory=1500m --cpus=2")
            script.append(block)
            continue
        [file] = re.findall(r"`([\w/]+\.py)`", above)
        [redirect] = [arrow for words, arrow in (("Add this to the end of", ">>"), ("Put this into", ">")) if words in above]
        script.append(f"cat {redirect} {file} <<'END_OF_FILE'\n{block}END_OF_FILE")
    script.insert(-1, "python manage.py showmigrations shop; python manage.py clickhouse status")
    # The user that the image makes may not see everything.
    script.insert(-1, "python manage.py clickhouse check || [ $? = 1 ]")
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONPATH", "DJANGO_KEEPHOUSE_ENGINE", "VIRTUAL_ENV")}
    try:
        done = subprocess.run(["bash", "-c", "\n".join(script)], cwd=tmp_path, env=env, capture_output=True, text=True,
                              timeout=1200, check=False)
    finally:
        servers.docker("rm", "-f", "-v", name, check=False)
    out = done.stdout
    assert done.returncode == 0, out + done.stderr
    assert re.search(r"Create ClickHouse table PageView.*\[\(datetime.datetime\(.*?\), '/'\)\]", out, re.DOTALL), out
    assert "Writes every row of `shop_pageview` again, because the sorting key changes." in out.split("Planned operations")[1], out
    assert "[X] 0002_pageview\n [ ] 0003_" in out, out
    assert "they do not agree" not in out and "critical" not in out and "warning" not in out, out
    assert "not checked: what somebody changed by hand" in out and out.count("not checked") == 1, out
    for file in ("0001_initial.py", "0002_pageview.py"):
        assert (tmp_path / "mysite/shop/migrations" / file).exists()
    for number, (language, _, _) in enumerate(steps()):
        assert language in ("sh", "python"), number
