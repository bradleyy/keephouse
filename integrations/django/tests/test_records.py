"""Django's record and the engine's ledger do not agree."""

from __future__ import annotations

import json
import re

import django
import pytest

pytestmark = pytest.mark.docker


def table(name: str) -> str:
    return f'migrations.CreateTable("{name}", [("x", Column("UInt8"))], {{"engine": "MergeTree", "order_by": ["x"]}})'


@pytest.fixture
def three(project):
    """Three migrations of ClickHouse tables, and one of models between them."""
    project.models("""
        class Order(models.Model):
            sku = models.CharField(max_length=20)
    """)
    names = ["0001_a", "0002_b", "0003_order", "0004_c"]
    for number, name in enumerate(names):
        before = f'[("shop", "{names[number - 1]}")]' if number else "[]"
        if name == "0003_order":
            project.write(f"shop/migrations/{name}.py", f"""
                from django.db import migrations, models

                class Migration(migrations.Migration):
                    dependencies = {before}
                    operations = [migrations.CreateModel("Order", [("id", models.BigAutoField(primary_key=True)),
                                                                   ("sku", models.CharField(max_length=20))])]
            """)
        else:
            project.write_migration(name, f"""
                class Migration(migrations.Migration):
                    dependencies = {before}
                    operations = [{table(name[-1].upper())}]
            """)
    return project


ALL = ["0001_a", "0002_b", "0003_order", "0004_c"]


def refused(project, *args: str) -> str:
    """What migrate says when it refuses, and that nothing has changed."""
    before = project.recorded(), project.tables(), project.applied()
    done = project.run("migrate", *args)
    assert done.code == 65, done
    assert "Django and ClickHouse do not agree" in done.err and "Nothing has changed" in done.err, done
    assert "Applying shop" not in done.out, done
    assert (project.recorded(), project.tables(), project.applied()) == before
    return " ".join(done.err.split())


def forget(project, *names: str) -> None:
    """As if Django's database came from an older backup."""
    project.python(f"""
        from django.db.migrations.recorder import MigrationRecorder
        MigrationRecorder.Migration.objects.filter(app="shop", name__in={list(names)!r}).delete()
    """)


def test_fake_says_it_to_both(three):
    # Django needs the tables of its own apps after each migrate.
    three.ok("migrate", "auth")
    out = three.ok("migrate", "--fake")
    assert "ClickHouse's ledger has shop/0002_b as applied" in out
    assert three.recorded() == ALL and three.tables() == []
    assert three.applied() == ["shop/0001_a", "shop/0002_b", "shop/0004_c"]
    assert three.ledger()["shop/0002_b"]["by_word"] is True
    assert "No migrations to apply" in three.ok("migrate")
    # And back.
    three.ok("migrate", "--fake", "shop", "0001")
    assert three.recorded() == ["0001_a"] and three.applied() == ["shop/0001_a"]
    three.ok("migrate")
    assert three.tables() == ["shop_b", "shop_c"]


def test_a_new_clickhouse(three):
    three.ok("migrate", "shop", "0002")
    three.database += "_new"
    three.server.sql(f"CREATE DATABASE {three.database}")
    three.settings["keephouse"]["DATABASE"] = three.database
    three.save()
    assert three.applied() == []
    message = refused(three)
    assert "Django has shop/0001_a, shop/0002_b as applied, and ClickHouse does not" in message
    assert "manage.py clickhouse repair" in message
    status = three.run("clickhouse", "status")
    assert status.out.count("<- they do not agree") == 2
    check = three.run("clickhouse", "check")
    assert check.code == 2 and "migrations/out-of-step" in check.out
    # Word for word what the message says.
    plan = three.ok("clickhouse", "repair", "--plan")
    assert "shop/0001_a" in plan and three.tables() == []
    done = three.run("clickhouse", "repair")
    assert done.code == 65 and "Say --yes" in done.err and three.tables() == []
    three.ok("clickhouse", "repair", "--yes")
    assert three.tables() == ["shop_a", "shop_b"]
    three.ok("migrate")
    assert three.tables() == ["shop_a", "shop_b", "shop_c"] and three.recorded() == ALL


def test_a_restored_clickhouse_whose_tables_are_there(three):
    three.ok("migrate", "shop", "0002")
    three.ok("clickhouse", "settle", "shop/0002_b", "--not-run")
    message = refused(three)
    assert "Django has shop/0002_b as applied, and ClickHouse does not" in message
    three.ok("clickhouse", "settle", "shop.0002_b", "--done")
    three.ok("migrate")
    assert three.recorded() == ALL


def test_a_restored_relational_database(three):
    three.ok("migrate")
    forget(three, *ALL[1:])
    three.python("""
        from django.db import connection
        with connection.cursor() as cursor:
            cursor.execute("DROP TABLE shop_order")
    """)
    # What the message says, until there is nothing more to say.
    message = refused(three)
    assert "ClickHouse has shop/0002_b, shop/0004_c, and Django does not have them as applied" in message
    while (done := three.run("migrate")).code:
        [step] = re.findall(r"first `manage.py migrate (\w+ \w+)`", done.err)
        assert "ClickHouse has this already" in three.ok("migrate", *step.split())
    assert three.recorded() == ALL
    assert "shop_order" in three.python("from django.db import connection; print(connection.introspection.table_names())")


def test_one_step_ahead_is_a_crash_and_goes_on(three):
    three.ok("migrate", "shop", "0002")
    forget(three, "0002_b")
    out = three.ok("migrate")
    assert "ClickHouse has this already" in out
    assert three.recorded() == ALL and three.tables() == ["shop_a", "shop_b", "shop_c"]
    # And on the way back.
    three.ok("migrate", "shop", "0003")
    three.python("""
        from django.db.migrations.recorder import MigrationRecorder
        MigrationRecorder.Migration.objects.create(app="shop", name="0004_c")
    """)
    assert "ClickHouse has taken this back already" in three.ok("migrate", "shop", "0003")
    assert three.recorded() == ALL[:3]


def test_two_steps_ahead_go_one_at_a_time(three):
    three.ok("migrate", "shop", "0002")
    forget(three, "0001_a", "0002_b")
    message = refused(three)
    assert "ClickHouse has shop/0001_a, shop/0002_b, and Django does not have them as applied" in message
    assert "first `manage.py migrate shop 0001_a`" in message
    assert refused(three, "shop", "0002")
    for name in ("0001", "0002"):
        assert "ClickHouse has this already" in three.ok("migrate", "shop", name)
    three.ok("migrate")
    assert three.recorded() == ALL


def test_a_file_that_was_changed_after_it_ran(three):
    three.ok("migrate", "shop", "0002")
    path = three.folder / "shop/migrations/0002_b.py"
    text = path.read_text()
    three.write("shop/migrations/0002_b.py", text.replace("UInt8", "UInt16"))
    message = refused(three)
    assert "shop/0002_b was changed after it was applied" in message
    three.write("shop/migrations/0002_b.py", text)
    three.ok("migrate")


def test_code_that_is_older_than_the_ledger(three):
    three.ok("migrate")
    (three.folder / "shop/migrations/0004_c.py").unlink()
    out = three.ok("migrate")
    assert "Warning: ClickHouse has shop/0004_c, and this project has no such migration" in out


def test_no_way_back_is_said_before_anything_changes(three):
    three.write_migration("0005_one_way", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0004_c")]
            operations = [migrations.RunSQL("DROP TABLE shop_a")]
    """)
    three.write_migration("0006_two_ways", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0005_one_way")]
            operations = [{table("D")}]
    """)
    three.ok("migrate")
    tables = three.tables()
    done = three.run("migrate", "shop", "0004")
    assert done.code == 65, done
    assert "There is no way back: Raw ClickHouse SQL operation in shop.0005_one_way" in done.err
    # 0006 has a way back, and it did not go before the message came.
    assert three.tables() == tables == ["shop_b", "shop_c", "shop_d"]
    assert "0006_two_ways" in three.recorded()
    # Whoever catches Django's own exception gets this one.
    out = three.python("""
        from django.core.management import call_command
        from django.db.migrations.exceptions import IrreversibleError
        try:
            call_command("migrate", "shop", "0004", verbosity=0)
        except IrreversibleError as error:
            print("caught", error.returncode)
    """)
    assert out == "caught 65\n"
    assert three.run("sqlmigrate", "shop", "0005", "--backwards").code == 65


def test_clickhouse_is_away(three):
    three.ok("migrate", "shop", "0003")
    three.settings["keephouse"]["URLS"] = ["http://127.0.0.1:1"]
    three.save()
    # Relational migrations do not wait for it.
    three.write("shop/migrations/0004_c.py", """
        from django.db import migrations, models

        class Migration(migrations.Migration):
            dependencies = [("shop", "0003_order")]
            operations = [migrations.AddField("order", "n", models.IntegerField(default=0))]
    """)
    out = three.ok("migrate")
    assert "Warning: Nobody could ask ClickHouse whether it has its migrations" in out
    three.write_migration("0005_d", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0004_c")]
            operations = [{table("D")}]
    """)
    done = three.run("migrate")
    assert done.code not in (0, 65) and "Applying" not in done.out, done
    assert "0005_d" not in three.recorded()


def test_squashed_migrations_take_the_place_of_the_old_ones(project):
    project.models("")
    project.write_migration("0001_a", f"class Migration(migrations.Migration):\n    operations = [{table('A')}]\n")
    project.write_migration("0002_b", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_a")]
            operations = [{table('B')}]
    """)
    project.ok("migrate")
    project.ok("squashmigrations", "shop", "0002", "--noinput")
    out = project.ok("migrate")
    assert "ClickHouse has shop/0001_a, shop/0002_b already, which shop/0001_squashed_0002_b replaces" in out
    assert project.applied() == ["shop/0001_squashed_0002_b"]
    assert "Warning" not in project.ok("migrate")
    # The old files go, as Django says.
    for name in ("0001_a", "0002_b"):
        (project.folder / f"shop/migrations/{name}.py").unlink()
    text = project.migration("0001_squashed_0002_b")
    project.write("shop/migrations/0001_squashed_0002_b.py", re.sub(r"    replaces = .*\n", "", text))
    out = project.ok("migrate")
    assert "Warning" not in out and "No migrations to apply" in out
    assert project.recorded() == ["0001_squashed_0002_b"]
    project.ok("migrate", "shop", "zero")
    assert project.tables() == []


def test_a_squashed_migration_on_a_new_server(project):
    project.models("")
    project.write_migration("0001_a", f"class Migration(migrations.Migration):\n    operations = [{table('A')}]\n")
    project.write_migration("0002_b", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_a")]
            operations = [{table('B')}]
    """)
    project.ok("squashmigrations", "shop", "0002", "--noinput")
    project.ok("migrate")
    assert project.tables() == ["shop_a", "shop_b"]
    assert project.applied() == ["shop/0001_squashed_0002_b"]


def squashed(project, *, with_code: bool = False) -> None:
    """Two applied migrations that are one from now on."""
    project.models("")
    project.write_migration("0001_a", f"class Migration(migrations.Migration):\n    operations = [{table('A')}]\n")
    code = "migrations.RunPython(fill, migrations.RunPython.noop, elidable=True), " if with_code else ""
    project.write_migration("0002_b", f"""
        def fill(apps, clickhouse):
            clickhouse.client.command("INSERT INTO shop_a VALUES (1)")

        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_a")]
            operations = [{code}{table('B')}]
    """)
    project.ok("migrate")
    project.ok("squashmigrations", "shop", "0002", "--noinput")


def records(project) -> str:
    """The ledger itself."""
    return project.server.sql("SELECT seq, event, migration, direction, step FROM keephouse.migrations "
                              f"WHERE scope = '{project.database}' ORDER BY seq")


def names_in_ledger(project) -> set[str]:
    """What still counts as applied there."""
    query = f"""
        SELECT migration FROM keephouse.migrations WHERE scope = '{project.database}' AND event IN ('applied', 'reverted')
        GROUP BY migration HAVING argMax(event, seq) = 'applied' FORMAT TSVRaw
    """
    return set(project.server.sql(query).split())


def test_who_only_looks_writes_nothing(project):
    """Somebody looks at the plan of a branch that squashes migrations, while production has the old code."""
    squashed(project)
    project.write_migration("0003_c", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_squashed_0002_b")]
            operations = [{table('C')}]
    """)
    before = records(project)
    plan = json.loads(project.ok("clickhouse", "plan", "--json"))
    assert [m["id"] for m in plan["migrations"]] == ["shop/0003_c"], plan
    assert project.ledger()["shop/0001_squashed_0002_b"]["state"] == "applied"
    # Only what is ahead.
    assert re.findall(r"shop/\w+(?=:)", project.ok("clickhouse", "check")) == ["shop/0003_c"]
    project.ok("migrate", "--plan")
    assert records(project) == before
    # The old code goes on.
    for name in ("0001_squashed_0002_b", "0003_c"):
        (project.folder / f"shop/migrations/{name}.py").unlink()
    project.write_migration("0003_fix", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0002_b")]
            operations = [{table('D')}]
    """)
    out = project.ok("migrate")
    assert "Warning" not in out and project.tables() == ["shop_a", "shop_b", "shop_d"]


def test_old_code_works_after_new_code_has_squashed(project):
    """As when a release is rolled back."""
    squashed(project)
    project.ok("migrate")
    (project.folder / "shop/migrations/0001_squashed_0002_b.py").unlink()
    project.write_migration("0003_fix", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0002_b")]
            operations = [{table('D')}]
    """)
    project.ok("migrate")
    assert project.recorded() == ["0001_a", "0002_b", "0003_fix"]
    assert project.tables() == ["shop_a", "shop_b", "shop_d"]


def test_nothing_is_left_of_code_in_a_squashed_migration(project):
    """A migration with code has several names in the ledger."""
    squashed(project, with_code=True)
    assert "ClickHouse has shop/0001_a, shop/0002_b already" in project.ok("migrate")
    for name in ("0001_a", "0002_b"):
        (project.folder / f"shop/migrations/{name}.py").unlink()
    text = project.migration("0001_squashed_0002_b")
    project.write("shop/migrations/0001_squashed_0002_b.py", re.sub(r"    replaces = .*\n", "", text))
    out = project.ok("migrate")
    assert "Warning" not in out and "#" not in out, out
    assert "No problems found" in project.ok("clickhouse", "check")
    status = project.ok("clickhouse", "status")
    assert "#" not in status and re.search(r"file missing +in ClickHouse, unknown to this project +shop/0002_b", status), status
    assert "shop/0002_b#1" in names_in_ledger(project)
    out = project.ok("migrate", "shop", "--prune")
    assert "Pruned shop/0002_b in ClickHouse's ledger" in out, out
    assert names_in_ledger(project) == {"shop/0001_squashed_0002_b"}
    assert list(project.ledger()) == ["shop/0001_squashed_0002_b"]


def test_settle_clears_all_parts_of_a_migration_without_a_file(project):
    squashed(project, with_code=True)
    project.ok("migrate")
    for name in ("0002_b", "0001_a"):
        assert "Noted" in project.ok("clickhouse", "settle", f"shop/{name}", "--not-run")
    assert names_in_ledger(project) == {"shop/0001_squashed_0002_b"}


def test_a_squashed_migration_needs_all_that_it_replaces(project):
    squashed(project)
    project.write_migration("0003_c", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_squashed_0002_b")]
            operations = [{table('C')}]
    """)
    project.ok("clickhouse", "settle", "shop/0002_b", "--not-run")
    # Django has both, so it goes by the squashed one.
    message = refused(project)
    assert "Django has shop/0001_squashed_0002_b as applied, and ClickHouse does not" in message
    assert project.ledger()["shop/0001_squashed_0002_b"]["state"] == "pending"


@pytest.mark.skipif(django.VERSION < (6, 0), reason="Django cannot do that before 6.0")
def test_a_squashed_migration_of_squashed_ones_needs_all_of_them(project):
    project.models("")
    for name, requires in (("0001_a", None), ("0002_b", "0001_a"), ("0003_c", "0002_b")):
        project.write_migration(name, f"""
            class Migration(migrations.Migration):
                dependencies = {[("shop", requires)] if requires else []}
                operations = [{table(name[-1].upper())}]
        """)
    project.ok("migrate")
    for name, replaces, tables in (
        ("0001_squashed_0002_b", ["0001_a", "0002_b"], "AB"),
        ("0001_squashed_0003_c", ["0001_squashed_0002_b", "0003_c"], "ABC"),
    ):
        project.write_migration(name, f"""
            class Migration(migrations.Migration):
                replaces = {[("shop", one) for one in replaces]}
                operations = [{", ".join(map(table, tables))}]
        """)

    def states() -> dict[str, str]:
        return {name: row["state"] for name, row in project.ledger().items()}

    assert states() == {"shop/0001_squashed_0003_c": "applied"}
    project.ok("clickhouse", "settle", "shop/0002_b", "--not-run")
    assert states() == {"shop/0001_squashed_0003_c": "pending"}
    # Nothing is to run, so this is no more than a warning.
    out = " ".join(project.ok("migrate").split())
    assert "Django has shop/0001_squashed_0003_c as applied, and ClickHouse does not" in out, out


def test_a_squashed_migration_goes_back_with_what_it_replaces(project):
    squashed(project, with_code=True)
    project.ok("migrate", "shop", "zero")
    assert project.tables() == [] and project.recorded() == [] and names_in_ledger(project) == set()
    project.ok("migrate")
    assert project.tables() == ["shop_a", "shop_b"]


def test_a_database_that_was_made_again(three):
    """The ledger is in a database of its own, so it still says that everything is applied."""
    three.ok("migrate", "shop", "0003")
    three.server.sql(f"DROP DATABASE {three.database} SYNC")
    three.server.sql(f"CREATE DATABASE {three.database}")
    done = three.run("migrate")
    assert done.code == 65 and "Applying" not in done.out and three.tables() == [], done
    assert "2 migrations are applied" in done.err and "has no table" in done.err, done
    check = three.run("clickhouse", "check")
    assert check.code == 2 and "[migrations/database-emptied]" in check.out, check
    assert "has no table" in three.run("clickhouse", "status").err
    assert three.run("clickhouse", "repair", "--yes").code == 65
    # Word for word what the message says, in its order.
    commands = re.findall(r"`manage.py (clickhouse [^`]*)`", done.err)
    assert commands == ["clickhouse settle shop/0002_b --not-run", "clickhouse settle shop/0001_a --not-run", "clickhouse repair"]
    for command in commands:
        three.ok(*command.split(), *(["--yes"] if command.endswith("repair") else []))
    assert three.tables() == ["shop_a", "shop_b"]
    three.ok("migrate")
    assert three.tables() == ["shop_a", "shop_b", "shop_c"]


def test_a_database_that_was_made_again_and_nothing_to_run(three):
    """Then `migrate` changes nothing in ClickHouse anyway, and says it."""
    three.ok("migrate")
    three.server.sql(f"DROP DATABASE {three.database} SYNC")
    three.server.sql(f"CREATE DATABASE {three.database}")
    assert "it has no table" in three.ok("migrate")
    assert "it has no table" in three.ok("clickhouse", "plan")


def test_migrations_that_leave_no_table_are_no_question(project):
    project.write_migration("0001_a", f"class Migration(migrations.Migration):\n    operations = [{table('A')}]\n")
    project.write_migration("0002_gone", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_a")]
            operations = [migrations.DeleteTable("A")]
    """)
    project.ok("migrate")
    assert project.tables() == [] and "no table" not in project.ok("clickhouse", "status")
    project.write_migration("0003_b", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "0002_gone")]
            operations = [{table('B')}]
    """)
    project.ok("migrate")
    assert project.tables() == ["shop_b"]


def test_fake_initial(project):
    """Django asks its own database whether the tables are there. For ClickHouse the ledger knows it better."""
    project.models("""
        class Log(tables.Table):
            what = Column("String")
            class Meta:
                engine = "MergeTree"
                order_by = "what"
    """)
    project.ok("makemigrations")
    project.ok("migrate", "--fake-initial")
    assert project.tables() == ["shop_log"] and project.recorded() == ["0001_initial"]
    assert "No migrations to apply" in project.ok("migrate", "--fake-initial")


def test_settle_names_only_what_there_is(three):
    three.ok("migrate", "shop", "0002")
    before = records(three)
    for name in ("shop/0001_a#7", "shop/0001_a#7:begun"):
        done = three.run("clickhouse", "settle", name, "--done")
        assert done.code == 65 and "shop/0001_a#7 is no part of shop/0001_a" in done.err, done
    out = three.ok("clickhouse", "settle", "shop/0001_a", "--done")
    assert "Nothing to note: shop/0001_a is done already" in out
    answer = json.loads(three.ok("clickhouse", "settle", "shop/0004_c", "--not-run", "--json"))
    assert answer["changed"] is False
    assert records(three) == before


def test_status_in_words_and_as_json(three):
    three.ok("migrate", "shop", "0002")
    status = three.ok("clickhouse", "status")
    assert re.search(r"^applied +in ClickHouse, applied in Django +shop/0001_a +\d{4}-\d\d-\d\d \d\d:\d\d UTC$", status, re.M), status
    assert re.search(r"^pending +in ClickHouse, pending in Django +shop/0004_c$", status, re.M), status
    assert "agree" not in status
    found = json.loads(three.ok("clickhouse", "status", "--json"))
    assert (found["cluster"], found["database"]) == (None, three.database)
    three.write("shop/migrations/0002_b.py", (three.folder / "shop/migrations/0002_b.py").read_text().replace("UInt8", "UInt16"))
    assert re.search(r"^file changed +in ClickHouse, applied in Django +shop/0002_b", three.ok("clickhouse", "status"), re.M)
    assert three.ledger()["shop/0002_b"]["state"] == "file-changed"


@pytest.mark.parametrize("args", [
    ("plan", "nope"), ("plan", "shop", "0009"), ("settle", "shop/0009_x", "--done"),
])
def test_with_json_every_failure_is_json(three, args):
    done = three.run("clickhouse", *args, "--json")
    failed = json.loads(done.out)
    assert done.code == failed["exit_code"] == 1 and failed["event"] == "failed" and failed["message"], done
    assert done.err == "", done


def test_a_wrong_setting_is_no_traceback(three):
    three.settings["keephouse"]["URLS"] = "http://x"
    three.save()
    for args in ("status",), ("check",), ("plan",), ("status", "--json"):
        done = three.run("clickhouse", *args)
        assert done.code == 1 and "KEEPHOUSE['URLS'] has to be a list" in done.text and "Traceback" not in done.text, done
    assert json.loads(done.out)["event"] == "failed"


def test_another_alias_moves_the_state_and_runs_nothing(three):
    three.settings["databases"]["other"] = {"ENGINE": "django.db.backends.sqlite3", "NAME": str(three.folder / "other.sqlite3")}
    three.save()
    three.ok("migrate", "--database", "other")
    assert three.tables() == [] and three.applied() == []
    assert "[X] 0004_c" in three.ok("showmigrations", "shop", "--database", "other")
    three.ok("migrate", "--database", "other", "shop", "zero")
    # And when the setting names it, it is that one.
    three.settings["keephouse"]["DJANGO_DATABASE"] = "other"
    three.save()
    three.ok("migrate")
    assert three.tables() == []
    three.ok("migrate", "--database", "other")
    assert three.tables() == ["shop_a", "shop_b", "shop_c"]


def test_the_plan_and_the_output_say_what_is_deleted(three):
    three.ok("migrate")
    out = three.ok("migrate", "--plan", "shop", "0003")
    assert "Undo Create ClickHouse table C. Deletes every row of `shop_c`." in out
    out = three.ok("migrate", "shop", "0003")
    assert "Taking back shop.0004_c: Deletes every row of `shop_c`." in out.split("Running migrations")[0]


def test_settle_needs_a_name_that_exists(three):
    done = three.run("clickhouse", "settle", "shop/0009_x", "--done")
    assert done.code == 1 and "There is no migration shop/0009_x" in done.err


def test_verbs_with_json(three):
    plan = json.loads(three.ok("clickhouse", "plan", "--json"))
    assert plan["format"] == 1 and [m["id"] for m in plan["migrations"]] == ["shop/0001_a", "shop/0002_b", "shop/0004_c"]
    assert [m["id"] for m in json.loads(three.ok("clickhouse", "plan", "shop", "0002", "--json"))["migrations"]] == [
        "shop/0001_a", "shop/0002_b"]
    three.ok("migrate", "shop", "0002")
    back = json.loads(three.ok("clickhouse", "plan", "shop", "zero", "--json"))
    assert [m["id"] for m in back["migrations"]] == ["shop/0002_b", "shop/0001_a"]
    assert json.loads(three.ok("clickhouse", "settle", "shop/0004_c", "--done", "--json")) == {
        "format": 1, "migration": "shop/0004_c", "step": None, "ruling": "done", "changed": True}
    three.ok("clickhouse", "settle", "shop/0002_b", "--not-run")
    done = three.run("clickhouse", "plan", "--json")
    failed = json.loads(done.out)
    assert done.code == 65 and failed["event"] == "failed" and failed["rule"] == "out-of-step" and failed["exit_code"] == 65
    three.settings["keephouse"]["URLS"] = ["http://127.0.0.1:1"]
    three.save()
    done = three.run("clickhouse", "status", "--json")
    assert done.code == 1 and json.loads(done.out)["event"] == "failed", done
