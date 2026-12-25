"""System checks. None of them needs a server."""

from __future__ import annotations

import pytest

GOOD = """
class Event(tables.Table):
    at = Column("DateTime")
    class Meta:
        engine = "MergeTree"
        order_by = ["at"]
"""


def problem(project, *args: str) -> str:
    done = project.run("check", *args)
    assert done.code == 1, done
    return " ".join(done.err.split())


@pytest.mark.parametrize(("change", "expected"), [
    ({"URL": "x"}, "KEEPHOUSE does not know URL"),
    ({"URLS": "http://localhost:8123"}, "KEEPHOUSE['URLS'] has to be a list"),
    ({"URLS": []}, "KEEPHOUSE['URLS'] has to be a list"),
    ({"URLS": ["localhost:8123"]}, "is not like http://localhost:8123"),
    ({"URLS": ["http://me:s3cret@localhost:8123"]}, "User, password and database have keys of their own"),
    ({"URLS": ["http://localhost:8123/?password=s3cret"]}, "User, password and database have keys of their own"),
    ({"USER": 3}, "KEEPHOUSE['USER'] has to be a text"),
    ({"DATABASE": ""}, "KEEPHOUSE['DATABASE'] is empty"),
    ({"LOCK_WAIT": "10"}, "KEEPHOUSE['LOCK_WAIT'] has to be a number of seconds"),
    ({"DJANGO_DATABASE": "other"}, "there is no such database"),
])
def test_settings(offline, change, expected):
    offline.models(GOOD)
    offline.settings["keephouse"].update(change)
    offline.save()
    found = problem(offline)
    assert expected in found
    assert "s3cret" not in found


def test_missing_settings(offline):
    offline.settings["keephouse"] = None
    offline.save()
    assert "no issues" in offline.ok("check")
    offline.models(GOOD)
    assert "Set KEEPHOUSE in the settings" in problem(offline)


@pytest.mark.parametrize(("old", "new", "expected"), [
    ('        order_by = ["at"]\n', "", "MergeTree needs order_by"),
    ('["at"]', '["when"]', "order_by names when, which is no column"),
    ('["at"]', '["at)"]', "order_by: its brackets do not fit together"),
    ('"DateTime"', '"DateTime, x UInt8"', "the type of at: it has a comma outside brackets"),
    ('"DateTime"', '"DateTime -- x"', "the type of at: it holds a comment"),
    ('"DateTime")', '"DateTime", default=SQL("now("))', "at: its brackets do not fit together"),
    ('"MergeTree"', '"MergeTree ORDER BY at"', "engine is only the engine"),
    ('        engine = "MergeTree"\n', "", "Event needs an engine"),
    ('["at"]', '["at"]\n        ttl = "at + 1; DROP TABLE x"', "ttl: it holds a `;`"),
    ('["at"]', '["at"]\n        settings = {"a = 1, b": 1}', "settings has 'a = 1, b': 1"),
    ('["at"]', '["at"]\n        indexes = [Index("i", "at", "minmax"), Index("i", "at", "set(1)")]', "indexes has i twice"),
    ('["at"]', '["at"]\nclass Other(Event):\n    class Meta:\n        engine = "MergeTree"\n        order_by = []\n'
               '        db_table = "shop_event"', "Other and Event have the same db_table shop_event"),
])
def test_declarations(offline, old, new, expected):
    assert old in GOOD
    offline.models(GOOD)
    offline.ok("check")
    offline.models(GOOD.replace(old, new))
    assert expected in problem(offline)


@pytest.mark.parametrize("engine", [
    "PostgreSQL('db:5432', 'shop', 'orders', 'me', 's3cret')",
    "MySQL('db:3306', 'shop', 'orders', 'me', 's3cret')",
    "MongoDB('db:27017', 'shop', 'orders', 'me', 's3cret')",
    "Redis('db:6379', 0, 's3cret')",
    "S3('https://bucket.example.org/a', 'AKIAIOSFODNN7EXAMPLE', 's3cret', 'CSV')",
    "PostgreSQL(orders_db, password = 's3cret')",
    "URL('https://me:s3cret@example.org/a', 'CSV')",
    "AzureBlobStorage('DefaultEndpointsProtocol=https;AccountName=a;AccountKey=s3cret', 'c', 'p', 'CSV')",
])
def test_a_password_in_an_engine_is_warned_of(offline, engine):
    offline.models(f"class Remote(tables.Table):\n    x = Column('UInt8')\n    class Meta:\n        engine = {engine!r}\n")
    done = offline.run("check")
    assert done.code == 0 and "keephouse.W002" in done.err and "named collection" in done.err, done
    assert "s3cret" not in done.text


@pytest.mark.parametrize("engine", [
    "PostgreSQL(orders_db, table = 'orders')", "S3('https://bucket.example.org/a', 'CSV', 'gzip')", "S3(events, format = 'CSV')",
    "S3('https://bucket.example.org/a', NOSIGN, 'CSV')", "Redis('db:6379', 0)", "Kafka('a:9092', 'topic', 'group', 'JSONEachRow')",
])
def test_an_engine_without_a_password_is_no_warning(offline, engine):
    offline.models(f"class Remote(tables.Table):\n    x = Column('UInt8')\n    class Meta:\n        engine = {engine!r}\n")
    assert "W002" not in offline.run("check").text


def test_a_password_in_the_settings_of_a_table_is_warned_of(offline):
    offline.models(GOOD.replace('"MergeTree"', '"Kafka"').replace('order_by = ["at"]', 'settings = {"kafka_sasl_password": "s3cret"}'))
    done = offline.run("check")
    assert "keephouse.W002" in done.err and "s3cret" not in done.text, done


@pytest.mark.parametrize(("change", "expected"), [
    (("operations = [", "operations = [django.RunSQL('SELECT 1'), "), "has RunSQL. ClickHouse operations need a migration of their own"),
    (("operations = [", "atomic = True\n    operations = ["), "has atomic = True, and ClickHouse has no transactions"),
    (("(migrations.Migration)", "(django.Migration)"), "has operations on ClickHouse. ClickHouse operations need a migration of their own"),
    (("operations = [", "format = 99\n    operations = ["), "has format = 99, which needs a newer django-keephouse"),
])
def test_mixed_migrations_are_refused_by_the_check_and_by_migrate(offline, change, expected):
    offline.models("")
    text = """from django.db import migrations as django

class Migration(migrations.Migration):
    operations = [migrations.RunSQL("DROP TABLE a")]
"""
    offline.write_migration("0001_x", text)
    offline.ok("check")
    offline.write_migration("0001_x", text.replace(*change))
    assert expected in problem(offline)
    # `--skip-checks` leaves the second look, which comes before anything has changed.
    done = offline.run("migrate", "--skip-checks")
    assert done.code == 65 and expected in done.err and "Nothing has changed" in done.err, done
    assert "[X]" not in offline.ok("showmigrations", "--skip-checks")


def test_an_app_that_hides_our_commands(offline):
    offline.models(GOOD)
    offline.write("late/__init__.py", "")
    offline.write("late/management/__init__.py", "")
    offline.write("late/management/commands/__init__.py", "")
    command = """
        from django.core.management.commands.migrate import Command as Django

        class Command(Django):
            def handle(self, *args, **options):
                print("this is late")
                return super().handle(*args, **options)
    """
    offline.write("late/management/commands/migrate.py", command)
    apps = offline.settings["apps"]
    offline.settings["apps"] = ["late", *apps]
    offline.save()
    assert "Put 'django_keephouse' above 'late' in INSTALLED_APPS" in problem(offline)
    # In the right order, both do their part.
    offline.settings["apps"] = [apps[0], "late", *apps[1:]]
    offline.save()
    offline.ok("check")
    out = offline.ok("migrate", "--plan")
    assert "this is late" in out
    assert "--clickhouse-wait" in offline.ok("migrate", "--help")
