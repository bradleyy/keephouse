"""ClickHouse in the tests of a project.

Django's test runner, pytest-django, ``--parallel`` and pytest-xdist make a database for the tests by running the
migrations. The ClickHouse tables come from the same run, in a database of their own whose name starts with ``test_``.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from dataclasses import replace
from typing import TYPE_CHECKING, Any, ClassVar

from django.db import connections
from django.db.migrations.recorder import MigrationRecorder

from django_keephouse import clients, conf, engine
from django_keephouse.errors import ClickHouseError
from django_keephouse.sql import ident, text

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client

    from django_keephouse.history import Session

#: The databases that have their tables, as far as this process knows.
_ready: set[conf.Settings] = set()


def prepare(session: Session) -> None:
    """Make an empty database before the first migration runs."""
    if session.settings in _ready:
        return
    applied = set(MigrationRecorder(session.connection).applied_migrations())
    # With --keepdb and --reuse-db Django keeps its database, and ours has the tables that belong to it.
    if not applied & set(session.links):
        engine.call("create-test-database", session.settings)
    _ready.add(session.settings)
    _drop_at_the_end(session)


def _drop_at_the_end(session: Session) -> None:
    """When Django drops its database for tests, drop ours."""
    creation = session.connection.creation
    original: Callable[..., None] = creation.destroy_test_db
    if getattr(original, "drops_clickhouse", False):
        return
    settings = session.settings

    def destroy_test_db(*args: Any, **kwargs: Any) -> None:
        original(*args, **kwargs)
        names = ["old_database_name", "verbosity", "keepdb", "suffix"]
        given = {**dict(zip(names, args, strict=False)), **kwargs}
        if not given.get("keepdb"):
            suffix = given.get("suffix")
            database = f"{settings.database}_{suffix}" if suffix else settings.database
            drop(replace(settings, database=database))

    destroy_test_db.drops_clickhouse = True  # type: ignore[attr-defined]
    creation.destroy_test_db = destroy_test_db


def drop(settings: conf.Settings) -> None:
    """Remove a database for tests, if it is there."""
    with clients.connect(_elsewhere(settings)) as client:
        there = client.query(f"SELECT count() FROM system.databases WHERE name = {text(settings.database)}")
    if there.result_rows[0][0]:
        engine.call("drop-test-database", settings)
    _ready.discard(settings)


def _elsewhere(settings: conf.Settings) -> conf.Settings:
    return replace(settings, database="default")


def make_sure_of_database(settings: conf.Settings) -> None:
    """Called before a test gets a client."""
    if settings in _ready:
        return
    worker = getattr(sys.modules.get("django.test.runner"), "_worker_id", 0)
    if not worker:
        raise ClickHouseError(
            "This test uses ClickHouse, and Django has made no database for tests, so no migration has made the tables",
            rule="no-test-database",
            fix="Derive the test from django_keephouse.testing.TestCase, or use the pytest fixture `clickhouse`. With "
            "pytest's --nomigrations there are no ClickHouse tables",
        )
    # A process of `manage.py test --parallel`. It has a copy of the relational database, with all rows in it.
    from django_keephouse.history import Session

    session = Session(connections[settings.alias], settings)
    engine.call("create-test-database", settings)
    recorded = session.recorded()
    for key, link in session.links.items():
        if key in recorded:
            session.run(link, session.executor.loader.project_state(key, at_end=False), backwards=False, again=True)
    _ready.add(settings)


def empty_tables() -> None:
    """Delete every row. ClickHouse has no transaction that could be rolled back after a test."""
    settings = conf.load()
    if settings not in _ready:
        return
    client = clients.client()
    cluster = f" ON CLUSTER {text(settings.cluster)}" if settings.cluster else ""
    for name in _tables_with_rows(client, everywhere=bool(cluster)):
        client.command(f"TRUNCATE TABLE {ident(name)}{cluster} SYNC")


def _tables_with_rows(client: Client, everywhere: bool) -> list[str]:
    # Another host may have rows that this one does not know of.
    which = "engine NOT IN ('Distributed', 'Merge', 'Null')" if everywhere else "total_rows > 0"
    query = (
        "SELECT name FROM system.tables WHERE database = currentDatabase() AND NOT is_temporary "
        f"AND engine NOT LIKE '%View' AND engine NOT LIKE '%Dictionary' AND {which} ORDER BY name"
    )
    return [str(row[0]) for row in client.query(query).result_rows]


class ClickHouseMixin:
    """For test cases whose code reads or writes ClickHouse. Empties the tables after each test.

    Rows that ``setUpTestData`` writes stay for all tests of the class. The tables are emptied after the class then.
    """

    databases: ClassVar[Any]
    _keeps_rows: ClassVar[bool] = False

    @classmethod
    def setUpClass(cls) -> None:
        empty_tables()
        super().setUpClass()  # type: ignore[misc]
        client = clients.client()
        cls._keeps_rows = bool(_tables_with_rows(client, everywhere=False))
        cls.addClassCleanup(empty_tables)  # type: ignore[attr-defined]

    def setUp(self) -> None:
        if not self._keeps_rows:
            self.addCleanup(empty_tables)  # type: ignore[attr-defined]
        super().setUp()  # type: ignore[misc]


def __getattr__(name: str) -> Any:
    # Django's test case needs settings, and this module is imported before there are any.
    if name in ("TestCase", "TransactionTestCase"):
        import django.test

        base = getattr(django.test, name)
        databases = {"default", conf.alias()}
        made = type(name, (ClickHouseMixin, base), {"databases": databases, "__module__": __name__})
        globals()[name] = made
        return made
    raise AttributeError(name)
