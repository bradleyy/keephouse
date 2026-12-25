"""Many releases of one project, forwards, back and forwards again."""

from __future__ import annotations

import re

import pytest

from . import judge, servers
from .chain import RELEASES
from .project import Project

pytestmark = pytest.mark.docker


def shapes_from_scratch(project: Project) -> dict[str, str]:
    """The declared tables, made in an empty database with one CREATE each."""
    creates = project.python("""
        from django_keephouse import render1, tables
        for state in sorted(tables.declared().values(), key=lambda state: hasattr(state, "query")):
            print("\\n".join(render1.change(None, state)) + "\\n---")
    """)
    database = servers.unique("scratch").replace("-", "_")
    project.server.sql(f"CREATE DATABASE {database}")
    for create in creates.split("\n---\n"):
        if create.strip():
            project.server.sql(create, database)
    other = Project.__new__(Project)
    other.server, other.database = project.server, database
    return other.shapes()


def live(project: Project) -> dict[str, str]:
    # A rebuild leaves the old table there, for the person to drop.
    return {name: text for name, text in project.shapes().items() if "__before_" not in name}


def rows(project: Project) -> str:
    """What is in the table of the events, whatever it is called now."""
    for name, count in (("shop_event", "n"), ("shop_event", "quantity"), ("shop_sale", "quantity"), ("sales", "quantity")):
        if count in project.columns(name):
            return project.sql(f"SELECT sku, at, {count} FROM {name} ORDER BY ALL")
    return ""


EVENT = """
class Event(tables.Table):
    at = Column("DateTime")
    n = Column("UInt32")
    old = Column("UInt32")
    class Meta:
        engine = "MergeTree"
        order_by = "at"
"""
VIEW = """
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
        query = f"SELECT toDate(at) AS day, sum(n + old) AS n FROM {Event} GROUP BY day"
"""
COPY = """
class Copy(tables.Table):
    at = Column("DateTime")
    n = Column("UInt32")
    old = Column("UInt32")
    class Meta:
        engine = "MergeTree"
        order_by = "at"

class CopyView(tables.MaterializedView):
    class Meta:
        to = Copy
        query = f"SELECT * FROM {Event}"
"""


@pytest.mark.parametrize("apps", [("shop", "stats"), ("shop", "a_stats")])
def test_a_view_of_another_app(tmp_path, new_database, apps):
    """The view works after each release, whichever app comes first in the alphabet."""
    project = Project(tmp_path, servers.clickhouse(), new_database, apps=apps)
    project.server.sql(f"CREATE DATABASE {new_database}")
    stats = apps[1]
    first = EVENT, VIEW + COPY
    without = EVENT.replace('    old = Column("UInt32")\n', ""), first[1].replace("sum(n + old)", "sum(n)").replace(
        '    old = Column("UInt32")\n', "")
    renamed = without[0].replace("    n = ", "    quantity = "), without[1].replace("sum(n)", "sum(quantity)").replace(
        "SELECT *", "SELECT at, quantity AS n")
    moved = renamed[0].replace("class Event", "class Sale"), renamed[1].replace("Event", "Sale")
    placed = moved[0].replace('order_by = "at"', 'order_by = "at"\n        db_table = "sales"'), moved[1]
    plain = placed[0], ""
    after = []
    for models, view in (first, without, renamed, moved, placed, plain):
        project.models(models)
        project.models(view, app=stats)
        project.ok("makemigrations", answers="y\n")
        assert "No changes detected" in project.ok("makemigrations", "--check")
        project.ok("migrate")
        after.append(({app: project.migrations(app)[-1] for app in apps}, project.shapes()))
        table = next(name for name in project.tables() if name in ("shop_event", "shop_sale", "sales"))
        names = [name for name in project.columns(table) if name != "at"]
        before = project.sql(f"SELECT sum(n) FROM {stats}_total") if view else "0"
        project.sql(f"INSERT INTO {table} (at, {', '.join(names)}) VALUES (now(), {', '.join('1' for _ in names)})")
        if view:
            assert int(project.sql(f"SELECT sum(n) FROM {stats}_total")) == int(before) + len(names), models
            assert project.sql(f"SELECT count() FROM {stats}_copy") == str(len(after)), models
    assert f"{stats}_total" not in project.tables()
    # And back. Django goes back in one app at a time, and takes what depends on it along.
    for names, shapes in reversed(after[:-1]):
        for app in reversed(apps):
            project.ok("migrate", app, names[app])
        for app in apps:
            project.ok("migrate", app, names[app])
        assert project.shapes() == shapes, names
    project.ok("migrate")
    assert "No problems found" in project.ok("clickhouse", "check")


def test_forwards_back_and_forwards_again(project):
    kept = ""
    after: list[tuple[str, dict[str, str]]] = []
    for release in RELEASES:
        project.models(release.models)
        out = project.ok("makemigrations", answers=release.answers)
        found = [line.strip() for line in out.splitlines() if re.match(r"\s+[-+~] ", line)]
        places = [next((i for i, line in enumerate(found) if line.startswith(words)), None) for words in release.finds]
        assert None not in places, (release.name, found, release.finds)
        assert places == sorted(places) and len(found) == len(release.finds), (release.name, found)
        assert "No changes detected" in project.ok("makemigrations", "--check"), release.name

        project.ok("migrate")
        assert live(project) == shapes_from_scratch(project), release.name
        assert rows(project) == kept, release.name
        if not kept:
            project.sql("INSERT INTO shop_event (at, sku, n) SELECT toDateTime('2026-05-01 00:00:00') + number * 86400, "
                        "concat('s', toString(number % 7)), number FROM numbers(90)")
            kept = rows(project)
            assert kept.count("\n") == 89
        name = project.migrations()[-1]
        after.append((name, live(project)))
    assert len(after) >= 11

    judge.assert_leads_to_declared_tables(project)

    for name, shapes in reversed(after[:-1]):
        project.ok("migrate", "shop", name)
        assert live(project) == shapes, name
        assert rows(project) == kept, name
    project.ok("migrate", "shop", "zero")
    assert live(project) == {}
    assert project.applied() == []
    # The engine keeps the old table of each copy until a person drops it. The next copy has another name.
    kept = set(project.tables())
    assert kept and all("__before_" in name for name in kept)
    for name, shapes in after:
        project.ok("migrate", "shop", name)
        assert live(project) == shapes, name
    twice = {name for name in kept if f"{name}_2" in project.tables()}
    assert twice and kept <= set(project.tables())
    assert "No problems found" in project.ok("clickhouse", "check")
