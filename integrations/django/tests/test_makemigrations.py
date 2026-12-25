"""``makemigrations`` without any server."""

from __future__ import annotations

import re

import pytest

from .project import Project

EVENT = """
class Event(tables.Table):
    at = Column("DateTime")
    sku = Column("String")
    n = Column("UInt32", codec="Delta, ZSTD(1)", comment="how many", ttl="at + INTERVAL 1 DAY")
    class Meta:
        engine = "MergeTree"
        order_by = ["sku", "at"]
        partition_by = "toYYYYMM(at)"
        ttl = "at + INTERVAL 1 YEAR"
        settings = {"ttl_only_drop_parts": 1}
        indexes = [Index("by_n", "n", "minmax")]
        projections = [Projection("by_at", "SELECT * ORDER BY at")]
        comment = "all"
"""
VIEW = """
class Total(tables.Table):
    sku = Column("String")
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "sku"

class TotalView(tables.MaterializedView):
    class Meta:
        to = Total
        query = f"SELECT sku, sum(n) AS n FROM {Event} GROUP BY sku"
"""

#: What to replace, what comes in its place, and what makemigrations says about it.
CHANGES = {
    "add column": ('comment = "all"', 'comment = "all"\n    extra = Column("UInt8")', "+ Add column extra to ClickHouse table Event"),
    "column type": ('Column("UInt32"', 'Column("UInt64"', "~ Alter column n of ClickHouse table Event"),
    "column default": ('Column("String")', 'Column("String", default="x")', "~ Alter column sku of ClickHouse table Event"),
    "column codec": ('"Delta, ZSTD(1)"', '"ZSTD(3)"', "~ Alter column n of ClickHouse table Event"),
    "column comment": ('"how many"', '"number"', "~ Alter column n of ClickHouse table Event"),
    "column ttl": ("INTERVAL 1 DAY", "INTERVAL 2 DAY", "~ Alter column n of ClickHouse table Event"),
    "engine": ('engine = "MergeTree"', 'engine = "ReplacingMergeTree"', "~ Change engine of ClickHouse table Event"),
    "order_by": ('["sku", "at"]', '["at", "sku"]', "~ Change order_by of ClickHouse table Event"),
    "primary_key": ('order_by = ["sku", "at"]', 'order_by = ["sku", "at"]\n        primary_key = "sku"',
                    "~ Change primary_key of ClickHouse table Event"),
    "partition_by": ("toYYYYMM(at)", "toYear(at)", "~ Change partition_by of ClickHouse table Event"),
    "no partition_by": ('        partition_by = "toYYYYMM(at)"\n', "", "~ Change partition_by of ClickHouse table Event"),
    "ttl": ("INTERVAL 1 YEAR", "INTERVAL 2 YEAR", "~ Change ttl of ClickHouse table Event"),
    "no ttl": ('        ttl = "at + INTERVAL 1 YEAR"\n', "", "~ Change ttl of ClickHouse table Event"),
    "settings": ('"ttl_only_drop_parts": 1', '"ttl_only_drop_parts": 0', "~ Change settings of ClickHouse table Event"),
    "index": ('"minmax"', '"set(100)"', ["- Remove index by_n from ClickHouse table Event", "+ Add index by_n to ClickHouse table Event"]),
    "no index": ('Index("by_n", "n", "minmax")', "", "- Remove index by_n from ClickHouse table Event"),
    "projection": ('Projection("by_at", "SELECT * ORDER BY at")', 'Projection("by_n", "SELECT n ORDER BY n")',
                   ["- Remove projection by_at from ClickHouse table Event", "+ Add projection by_n to ClickHouse table Event"]),
    "comment": ('comment = "all"', 'comment = "some"', "~ Change comment of ClickHouse table Event"),
    "db_table": ('comment = "all"', 'comment = "all"\n        db_table = "events"', "~ Change db_table of ClickHouse table Event"),
    "view": ("sum(n) AS n", "sum(n + 1) AS n", "~ Change the query of materialized view TotalView"),
    "view target": ("to = Total", 'to = "other"', ["- Delete materialized view TotalView", "+ Create materialized view TotalView"]),
}


def found(out: str) -> list[str]:
    return [line.strip() for line in out.splitlines() if re.match(r"\s+[-+~] ", line)]


@pytest.mark.parametrize("name", CHANGES)
def test_finds_each_change_and_nothing_right_after(offline, name):
    old, new, expected = CHANGES[name]
    text = EVENT + VIEW
    offline.models(text)
    offline.ok("makemigrations")
    assert text.count(old) >= 1
    offline.models(text.replace(old, new, 1))
    assert offline.run("makemigrations", "--check", "--dry-run").code == 1
    expected = [expected] if isinstance(expected, str) else expected
    got = found(offline.ok("makemigrations", "--noinput"))
    if name == "db_table":
        # A view does not follow the table to its new name.
        expected = ["- Delete materialized view TotalView", *expected, "+ Create materialized view TotalView"]
    assert got == expected
    assert len(offline.migrations()) == 2
    assert "No changes detected" in offline.ok("makemigrations", "--check", "--dry-run")


def test_layout_and_the_order_of_columns_are_no_change(offline):
    offline.models(EVENT + VIEW)
    offline.ok("makemigrations")
    text = (EVENT + VIEW).replace("toYYYYMM(at)", " toYYYYMM( at )").replace("SELECT sku, sum(n) AS n", "SELECT sku,\\n  sum(n)  AS n")
    text = text.replace('    at = Column("DateTime")\n    sku = Column("String")\n', '    sku = Column("String")\n    at = Column("DateTime")\n', 1)
    offline.models(text)
    assert "No changes detected" in offline.ok("makemigrations", "--check")


def test_delete(offline):
    offline.models(EVENT + VIEW)
    offline.ok("makemigrations")
    offline.models("")
    assert found(offline.ok("makemigrations", "--noinput")) == [
        "- Delete materialized view TotalView",
        "- Delete ClickHouse table Event",
        "- Delete ClickHouse table Total",
    ]
    text = offline.migration("0002")
    assert "# Deletes every row of `shop_event`.\n        migrations.DeleteTable(" in text
    assert "# From then on `shop_totalview` writes no new rows into `shop_total`.\n" in text
    assert "No changes detected" in offline.ok("makemigrations", "--check")


@pytest.mark.parametrize(("answer", "expected"), [
    ("y\n", ["~ Rename column n of ClickHouse table Event to quantity"]),
    ("n\n", ["+ Add column quantity to ClickHouse table Event", "- Remove column n from ClickHouse table Event"]),
])
def test_asks_whether_a_column_has_a_new_name(offline, answer, expected):
    text = EVENT.replace('indexes = [Index("by_n", "n", "minmax")]', "indexes = []")
    offline.models(text)
    offline.ok("makemigrations")
    offline.models(text.replace("n = Column", "quantity = Column"))
    out = offline.ok("makemigrations", answers=answer)
    # The question is that of Django.
    assert "Was Event.n renamed to Event.quantity (a Column)?" in out
    assert found(out) == expected
    assert ("Deletes the values of `n`" in offline.migration("0002")) is (answer == "n\n")
    assert "No changes detected" in offline.ok("makemigrations", "--check")


def test_asks_whether_a_table_has_a_new_name(offline):
    offline.models(EVENT + VIEW)
    offline.ok("makemigrations")
    offline.models((EVENT + VIEW).replace("Event", "Sale"))
    out = offline.ok("makemigrations", answers="y\n")
    assert "Was the model shop.Event renamed to Sale?" in out
    assert found(out) == ["- Delete materialized view TotalView", "~ Rename ClickHouse table Event to Sale",
                          "+ Create materialized view TotalView"]
    assert "No changes detected" in offline.ok("makemigrations", "--check")


def test_a_column_of_a_key_cannot_get_a_new_name(offline):
    offline.models(EVENT)
    offline.ok("makemigrations")
    offline.models(EVENT.replace("sku = Column", "code = Column").replace('"sku"', '"code"'))
    done = offline.run("makemigrations", answers="y\n")
    assert done.code == 1 and "ClickHouse cannot rename Event.sku to code" in done.err
    assert len(offline.migrations()) == 1


def test_the_options_of_django_work(offline):
    offline.models(EVENT)
    assert "Create ClickHouse table Event" in offline.ok("makemigrations", "--dry-run", "-v", "3")
    assert offline.migrations() == []
    offline.ok("makemigrations", "--name", "first")
    assert offline.migrations() == ["0001_first"]
    assert "initial = True" in offline.migration("0001")
    offline.ok("makemigrations", "shop", "--empty", "--clickhouse", "--name", "by_hand")
    text = offline.migration("0002")
    assert "from django_keephouse import migrations\n" in text and "('shop', '0001_first')" in text
    offline.ok("makemigrations", "shop", "--empty", "--name", "relational")
    assert "from django.db import migrations\n" in offline.migration("0003")
    done = offline.run("makemigrations", "--clickhouse")
    assert done.code == 1 and "--clickhouse goes with --empty" in done.err


def test_merge(offline):
    offline.models(EVENT)
    offline.ok("makemigrations", "--name", "first")
    for number, column in enumerate(("a", "b"), 2):
        offline.write_migration(f"000{number}_{column}" if column == "a" else "0002_b", f"""
            class Migration(migrations.Migration):
                dependencies = [("shop", "0001_first")]
                operations = [migrations.AddColumn("Event", "{column}", Column("UInt8"))]
        """)
    offline.models(EVENT.replace("    class Meta", '    a = Column("UInt8")\n    b = Column("UInt8")\n    class Meta', 1))
    assert offline.run("makemigrations").code == 1
    offline.ok("makemigrations", "--merge", "--noinput")
    assert offline.migrations() == ["0001_first", "0002_a", "0002_b", "0003_merge_0002_a_0002_b"]
    assert "No changes detected" in offline.ok("makemigrations", "--check")


def test_a_statement_that_the_engine_does_not_run_is_found_at_once(offline):
    offline.models(EVENT + VIEW.replace("GROUP BY", "WHERE sku = {{sku:String}} GROUP BY"))
    done = offline.run("makemigrations")
    assert done.code == 65 and offline.migrations() == [], done
    assert "shop/0001_initial, forwards, line" in done.err and "nothing gives the parameter `sku` a value" in done.err


SHARED = """
class Event(tables.Table):
    at = Column("DateTime")
    sku = Column("String")
    n = Column("UInt32")
    class Meta:
        engine = "MergeTree"
        order_by = "at"
"""
READER = """
from shop.models import Event

class Total(tables.Table):
    day = Column("Date")
    n = Column("UInt64")
    class Meta:
        engine = "SummingMergeTree"
        order_by = "day"

class TotalView(tables.MaterializedView):
    class Meta:
        to = Total
        query = f"SELECT toDate(at) AS day, sum(n) AS n FROM {Event} GROUP BY day"
"""


@pytest.fixture
def two_apps(tmp_path):
    """The app `stats` has a view of a table of the app `shop`, and comes after it in the alphabet."""
    project = Project(tmp_path, None, "nowhere", apps=("shop", "stats"))
    project.models(SHARED)
    project.models(READER, app="stats")
    project.ok("makemigrations")
    return project


def test_a_view_of_another_app_stops_to_read_a_column_before_it_goes(two_apps):
    two_apps.models(READER.replace("sum(n)", "count()"), app="stats")
    two_apps.models(SHARED.replace('    n = Column("UInt32")\n', ""))
    two_apps.ok("makemigrations")
    assert two_apps.migrations() == ["0001_initial", "0002_remove_event_n"]
    assert two_apps.migrations("stats") == ["0001_initial", "0002_alter_totalview"]
    assert "('stats', '0002_alter_totalview')" in two_apps.migration("0002")
    assert "No changes detected" in two_apps.ok("makemigrations", "--check")


@pytest.mark.parametrize(("table", "view", "answers", "change"), [
    (("n = Column", "quantity = Column"), ("sum(n)", "sum(quantity)"), "y\n", "~ Rename column n of ClickHouse table Event to quantity"),
    (("class Event", "class Sale"), ("Event", "Sale"), "y\n", "~ Rename ClickHouse table Event to Sale"),
    (('order_by = "at"', 'order_by = "at"\n        db_table = "events"'), ("", ""), None, "~ Change db_table of ClickHouse table Event"),
], ids=["a column", "a table", "db_table"])
def test_a_view_of_another_app_goes_before_a_rename_and_comes_after_it(two_apps, table, view, answers, change):
    """That takes two migrations of the other app, with that of the table between them."""
    two_apps.models(SHARED.replace(*table))
    two_apps.models(READER.replace(*view), app="stats")
    out = two_apps.ok("makemigrations", answers=answers)
    assert change in found(out)
    [_, middle] = two_apps.migrations()
    assert two_apps.migrations("stats") == ["0001_initial", "0002_delete_totalview", "0003_totalview"]
    assert "('stats', '0002_delete_totalview')" in two_apps.migration(middle)
    assert f"('shop', '{middle}')" in two_apps.migration("0003", "stats")
    assert "No changes detected" in two_apps.ok("makemigrations", "--check")


def test_a_view_of_another_app_that_stays_is_named(two_apps):
    """Its app has declared a view of a column that is no longer there. ClickHouse would refuse to remove it."""
    two_apps.models(SHARED.replace('    n = Column("UInt32")\n', ""))
    two_apps.ok("makemigrations")
    assert "# ClickHouse refuses this as long as the view `stats_totalview` reads `n`.\n" in two_apps.migration("0002")


@pytest.mark.parametrize(("old", "new", "answers"), [
    ('    n = Column("UInt32")\n', "", None), ("    n = Column", "    quantity = Column", "y\n"),
], ids=["removed", "renamed"])
def test_a_view_of_all_columns(two_apps, old, new, answers):
    """ClickHouse has put their names there when it made the view, so it has to be made again."""
    copy = SHARED.replace("Event", "Copy")
    view = """
class CopyView(tables.MaterializedView):
    class Meta:
        to = Copy
        query = f"SELECT * FROM {Event}"
"""
    two_apps.models("", app="stats")
    two_apps.models(SHARED + copy + view)
    two_apps.ok("makemigrations", "--name", "copy")
    assert SHARED.count(old) == 1
    two_apps.models((SHARED + copy).replace(old, new) + view)
    out = two_apps.ok("makemigrations", "shop", answers=(answers or "") * 2)
    lines = found(out)
    assert lines[0] == "- Delete materialized view CopyView" and lines[-1] == "+ Create materialized view CopyView", out
    assert len(lines) == 4 and "ClickHouse refuses" not in two_apps.migration("0003")
    assert "No changes detected" in two_apps.ok("makemigrations", "--check")


def test_makemigrations_for_one_app_takes_those_it_needs(two_apps):
    two_apps.models(READER.replace("sum(n)", "count()"), app="stats")
    two_apps.models(SHARED.replace('    n = Column("UInt32")\n', ""))
    two_apps.ok("makemigrations", "shop")
    assert len(two_apps.migrations()) == len(two_apps.migrations("stats")) == 2


def test_optimizemigration(offline):
    offline.models(EVENT)
    offline.write_migration("0001_first", """
        class Migration(migrations.Migration):
            operations = [
                migrations.CreateTable("Log", [("x", Column("UInt8"))], {"engine": "MergeTree", "order_by": ["x"]}),
                migrations.AddColumn("Log", "y", Column("UInt8")),
            ]
    """)
    assert "Optimizing from 2 operations to 1" in offline.ok("optimizemigration", "shop", "0001")
    text = offline.migration("0001")
    assert "from django_keephouse import migrations, tables\n" in text and "\n    format = 1  # " in text
    assert "CREATE TABLE `shop_log`\n(\n    `x` UInt8,\n    `y` UInt8\n)" in offline.ok("sqlmigrate", "shop", "0001")
    offline.ok("check")
    # One of models is written as Django writes it.
    offline.write("shop/migrations/0002_order.py", """
        from django.db import migrations, models

        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_first")]
            operations = [
                migrations.CreateModel("Order", [("id", models.BigAutoField(primary_key=True))]),
                migrations.AddField("order", "n", models.IntegerField(default=0)),
            ]
    """)
    offline.ok("optimizemigration", "shop", "0002")
    assert "from django.db import migrations, models\n" in offline.migration("0002")
    assert "django_keephouse" not in offline.migration("0002")


def test_update(offline):
    """--update puts the changes into the last migration, whatever came before that."""
    offline.models(EVENT)
    offline.ok("makemigrations", "--name", "first")
    with_a = EVENT.replace("    class Meta", '    a = Column("UInt8")\n    class Meta', 1)
    offline.models(with_a)
    offline.ok("makemigrations")
    offline.models(with_a.replace("    class Meta", '    b = Column("UInt8")\n    class Meta', 1).replace('    sku = Column("String")\n', "")
                   .replace('["sku", "at"]', '["at"]'))
    offline.ok("makemigrations", "--update")
    assert len(offline.migrations()) == 2
    text = offline.migration("0002")
    assert [name for name in ("name='a'", "name='b'", "name='sku'") if name in text] == ["name='a'", "name='b'", "name='sku'"]
    # What stands above an operation is about the file as it is now.
    assert "# Deletes the values of `sku`.\n" in text and "# Writes every row of `shop_event` again" in text
    assert "No changes detected" in offline.ok("makemigrations", "--check")


def test_a_table_takes_over_the_options_of_an_abstract_one(offline):
    base = """
class Base(tables.Table):
    at = Column("DateTime")
    class Meta:
        abstract = True
        engine = "MergeTree"
        order_by = "at"
        ttl = "at + INTERVAL 1 DAY"
"""
    offline.models(base + """
class Plain(Base):
    x = Column("UInt8")

class More(Base):
    x = Column("UInt8")
    class Meta(Base.Meta):
        order_by = "x"

class Own(Base):
    class Meta:
        engine = "Log"

class Step(Base):
    y = Column("UInt8")
    class Meta(Base.Meta):
        abstract = True

class Last(Step):
    pass
""")
    offline.ok("makemigrations")
    out = offline.ok("sqlmigrate", "shop", "0001")
    created = dict(re.findall(r"CREATE TABLE `shop_(\w+)`(.*?);", out, re.S))
    assert sorted(created) == ["last", "more", "own", "plain"]
    for name, key in (("plain", "at"), ("more", "x"), ("last", "at")):
        assert f"ORDER BY {key}\n" in created[name] and "TTL at + INTERVAL 1 DAY" in created[name], created[name]
    assert "ENGINE = Log" in created["own"] and "TTL" not in created["own"]
    assert "`y` UInt8" in created["last"]


@pytest.mark.parametrize(("old", "new", "comment"), [
    ('engine = "MergeTree"', 'engine = "ReplacingMergeTree"', "Deletes rows: those with the same sorting key become one."),
    ("INTERVAL 1 YEAR", "INTERVAL 1 MONTH", "Deletes every row for which the new TTL has run out."),
    ('n = Column("UInt32"', 'n = Column("UInt8"', "Values of `n` that UInt8 cannot hold are lost, or stop the migration."),
    ('m = Column("Nullable(Int8)")', 'm = Column("Int8")', "NULL in `m` becomes the default."),
    ('    class Meta', '    id = Column("UUID", default=SQL("generateUUIDv4()"))\n    class Meta',
     "Writes a value of `id` into every row that is there."),
])
def test_the_file_and_the_plan_say_what_is_lost(offline, old, new, comment):
    text = EVENT.replace("    class Meta", '    m = Column("Nullable(Int8)")\n    class Meta').replace(
        '        projections = [Projection("by_at", "SELECT * ORDER BY at")]\n', "").replace(', ttl="at + INTERVAL 1 DAY"', "")
    offline.models(text)
    offline.ok("makemigrations")
    assert "#" not in offline.migration("0001").split("operations = ")[1]
    assert text.count(old) == 1
    offline.models(text.replace(old, new))
    offline.ok("makemigrations")
    assert f"        # {comment}\n" in offline.migration("0002")
    assert comment in offline.ok("migrate", "--plan")


def test_a_column_that_goes_and_comes_again(offline):
    """In one statement for both, that column would stay with its values."""
    offline.models(EVENT)
    offline.ok("makemigrations", "--name", "first")
    offline.write_migration("0002_wipe", """
        class Migration(migrations.Migration):
            dependencies = [("shop", "0001_first")]
            operations = [
                migrations.RemoveColumn("Event", "n"),
                migrations.AddColumn("Event", "n", Column("UInt32")),
            ]
    """)
    for args in ((), ("--backwards",)):
        drop, add = offline.ok("sqlmigrate", "shop", "0002", *args).split(";\n")[:2]
        assert "DROP COLUMN `n`" in drop and "ADD COLUMN `n`" in add, args


def test_runsql_says_that_it_takes_no_parameters(offline):
    offline.write_migration("0001_x", """
        class Migration(migrations.Migration):
            operations = [migrations.RunSQL([("INSERT INTO a VALUES (%s)", ["s3cret"])])]
    """)
    done = offline.run("migrate", "--plan")
    last = done.err.strip().splitlines()[-1]
    assert "RunSQL for ClickHouse takes statements as text, and no parameters" in last and "RunPython" in last, done


def test_a_password_in_an_engine_is_in_no_message(offline):
    text = """
class Remote(tables.Table):
    x = Column("UInt8")
    class Meta:
        engine = "PostgreSQL('db:5432', 'shop', 'orders', 'me', 's3cret')"
"""
    offline.models(text)
    first = offline.run("makemigrations")
    offline.models(text.replace("s3cret", "s3cret-new"))
    second = offline.run("makemigrations")
    assert second.code == 65 and "the arguments of PostgreSQL change" in second.err, second
    assert "s3cret" not in first.text + second.text


def test_an_app_without_migrations_stays_so(offline):
    (offline.folder / "shop/migrations/__init__.py").unlink()
    (offline.folder / "shop/migrations").rmdir()
    offline.models(EVENT)
    assert "No changes detected" in offline.ok("makemigrations")
    assert "keephouse.W001" in offline.run("check").text
    assert "Create ClickHouse table Event" in offline.ok("makemigrations", "shop")


def test_views_depend_on_the_apps_of_their_tables(tmp_path):
    project = Project(tmp_path, None, "nowhere", apps=("shop", "stats"))
    project.models(EVENT)
    project.models("""
        from shop.models import Event

        class Total(tables.Table):
            sku = Column("String")
            n = Column("UInt64")
            class Meta:
                engine = "SummingMergeTree"
                order_by = "sku"

        class TotalView(tables.MaterializedView):
            class Meta:
                to = Total
                query = f"SELECT sku, sum(n) AS n FROM {Event} GROUP BY sku"
    """, app="stats")
    project.ok("makemigrations")
    assert "('shop', '0001_initial')" in project.migration("0001", app="stats")
    assert "No changes detected" in project.ok("makemigrations", "--check")


def test_a_project_without_clickhouse_gets_what_django_writes(offline):
    models = """
class Order(models.Model):
    sku = models.CharField(max_length=20)
    class Meta:
        indexes = [models.Index(fields=["sku"], name="by_sku")]
"""
    offline.models(models)
    offline.settings["keephouse"] = None
    offline.save()
    with_us = offline.ok("makemigrations"), offline.migration("0001"), offline.ok("sqlmigrate", "shop", "0001"), offline.ok("migrate")
    for path in (offline.folder / "shop/migrations").glob("0*.py"):
        path.unlink()
    (offline.folder / "db.sqlite3").unlink()
    offline.settings["apps"].remove("django_keephouse")
    offline.save()
    offline.write("shop/models.py", "from django.db import models\n" + models)
    without = offline.ok("makemigrations"), offline.migration("0001"), offline.ok("sqlmigrate", "shop", "0001"), offline.ok("migrate")

    def undated(texts):
        return [re.sub(r"on \d{4}-\d\d-\d\d \d\d:\d\d", "on DATE", text) for text in texts]

    assert undated(with_us) == undated(without)


def test_squash(offline):
    offline.models(EVENT)
    offline.ok("makemigrations", "--name", "first")
    offline.models(EVENT.replace("    class Meta", '    extra = Column("UInt8")\n    class Meta', 1))
    offline.ok("makemigrations", "--name", "extra")
    offline.models(EVENT.replace("    class Meta", '    extra = Column("UInt16")\n    class Meta', 1))
    offline.ok("makemigrations", "--name", "wider")
    offline.ok("squashmigrations", "shop", "0003", "--noinput")
    text = offline.migration("0001_squashed")
    assert "replaces = [('shop', '0001_first'), ('shop', '0002_extra'), ('shop', '0003_wider')]" in text
    assert "from django_keephouse import migrations, tables" in text
    # All of it is one CREATE TABLE.
    assert text.count("migrations.") == 2 and "('extra', tables.Column('UInt16'))" in text
    assert "No changes detected" in offline.ok("makemigrations", "--check")


def test_squash_refuses_a_mixture_and_leaves_no_file(offline):
    offline.models("class Order(models.Model):\n    sku = models.CharField(max_length=20)\n" + EVENT)
    offline.ok("makemigrations")
    done = offline.run("squashmigrations", "shop", "0002", "--noinput")
    assert done.code == 1 and "operations on ClickHouse and on Django's models" in done.err, done
    assert offline.migrations() == ["0001_initial", "0002_event"]


def test_a_table_follows_the_model_that_its_columns_come_from(offline):
    models = """
class Shop(models.Model):
    name = models.CharField(max_length=20)

class Order(models.Model):
    sku = models.CharField(max_length=20)
    n = models.IntegerField(null=True)
    shop = models.ForeignKey(Shop, on_delete=models.CASCADE)
    secret = models.TextField()

class OrderCopy(tables.Table):
    copied = Column("DateTime", default=SQL("now()"))
    class Meta:
        model = Order
        exclude = ["secret"]
        engine = "ReplacingMergeTree(copied)"
        order_by = "id"
"""
    offline.models(models)
    offline.ok("makemigrations")
    text = offline.migration("0002")
    for line in ("('id', tables.Column('Int64'))", "('sku', tables.Column('String'))", "('n', tables.Column('Nullable(Int32)'))",
                 "('shop_id', tables.Column('Int64'))", "('copied', tables.Column('DateTime', default=tables.SQL('now()')))"):
        assert line in text
    assert "secret" not in text
    offline.models(models.replace("IntegerField(null=True)", "BigIntegerField(null=True)\n    paid = models.BooleanField(default=False)"))
    assert found(offline.ok("makemigrations")) == [
        "+ Add field paid to order",
        "~ Alter field n on order",
        "~ Alter column n of ClickHouse table OrderCopy",
        "+ Add column paid to ClickHouse table OrderCopy",
    ]
    assert "('shop', '0003_order_paid" in offline.migration("0004")


def test_an_index_says_that_it_covers_new_rows(offline):
    offline.models(EVENT)
    offline.ok("makemigrations")
    offline.models(EVENT.replace('Index("by_n", "n", "minmax")', 'Index("by_n", "n", "minmax"), Index("by_sku", "sku", "set(100)")'))
    offline.ok("makemigrations")
    text = offline.migration("0002")
    assert "# Covers new rows only." in text
    # The advice works as it stands there.
    [advice] = re.findall(r"add (migrations.RunSQL.*)\n", text)
    offline.write_migration("0003_cover", f"""
        class Migration(migrations.Migration):
            dependencies = [("shop", "{offline.migrations()[1]}")]
            operations = [{advice}]
    """)
    assert "ALTER TABLE `shop_event` MATERIALIZE INDEX `by_sku`;" in offline.ok("sqlmigrate", "shop", "0003")
