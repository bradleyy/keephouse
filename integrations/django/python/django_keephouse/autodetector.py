"""Finds what has changed in the declared tables, for ``makemigrations``."""

from __future__ import annotations

import functools
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

from django.core.management.base import CommandError

from django_keephouse import render1, sql, tables
from django_keephouse.migrations import (
    AddColumn,
    AddIndex,
    AddProjection,
    AlterColumn,
    AlterMaterializedView,
    AlterTable,
    ClickHouseOperation,
    CreateMaterializedView,
    CreateTable,
    DeleteMaterializedView,
    DeleteTable,
    Migration,
    RemoveColumn,
    RemoveIndex,
    RemoveProjection,
    RenameColumn,
    RenameTable,
)
from django_keephouse.state import OPTIONS, Moment, Tables, TableState, ViewState, tables_of


class Detector:
    """Adds migrations of ClickHouse tables to those that Django finds for its models.

    Stands before the autodetector that the command would use otherwise, which may be one of another package.
    """

    from_state: Any
    to_state: Any
    questioner: Any
    migrations: dict[str, list[Any]]

    def _detect_changes(self, convert_apps: Any = None, graph: Any = None) -> dict[str, list[Any]]:
        found: dict[str, list[Any]] = super()._detect_changes(convert_apps, graph)  # type: ignore[misc]
        old, new = tables_of(self.from_state), tables.declared()
        # As Django does for models: an app without migrations gets its first ones only when it is named.
        without = set(self.from_state.real_apps) - set(convert_apps or ())
        apps = sorted({app for app, _ in [*old, *new]} - without)
        comparison = Comparison(apps, old, new, self.questioner)
        comparison.run()
        made = _migrations(comparison.chunks, found, graph)
        for migration in made:
            found.setdefault(migration.app_label, []).append(migration)
        state = Moment(old)
        for migration in _in_order(made):
            migration.tables_before = tables_of(state)
            for operation in migration.operations:
                operation.state_forwards(migration.app_label, state)  # type: ignore[arg-type]
        return found


@functools.cache
def on_top_of(autodetector: type) -> Any:
    """One class for each other class, because Django checks that its commands have the same."""
    return type(autodetector.__name__, (Detector, autodetector), {})


#: The order in which changes run that have to do with each other, whichever app they are in. A view does not work, or
#: stands in the way, when a table changes under it.
DROP_VIEWS, CHANGE_TABLES, MAKE_VIEWS, REMOVE = range(4)


@dataclass
class Chunk:
    """The changes of one app that belong to one phase."""

    app: str
    phase: int
    operations: list[ClickHouseOperation] = field(default_factory=list)
    #: Apps and phases that come first.
    needs: set[tuple[str, int]] = field(default_factory=set)
    #: Other apps with views or tables that no change is about now. What they have done so far comes first.
    apps: set[str] = field(default_factory=set)


def _migrations(chunks: list[Chunk], found: dict[str, list[Any]], graph: Any) -> list[Migration]:
    """As few migrations as the needs allow. An app gets a second one only where one of another app comes between."""
    made: list[Migration] = []
    place: dict[tuple[str, int], Migration] = {}
    needs: dict[str, set[str]] = {}

    def reaches(start: str, goal: str) -> bool:
        return start == goal or any(reaches(one, goal) for one in needs[start])

    for chunk in sorted(chunks, key=lambda chunk: (chunk.phase, chunk.app)):
        app = chunk.app
        others = [place[need] for need in sorted(chunk.needs) if need in place and need[0] != app]
        mine = [migration for migration in made if migration.app_label == app]
        last = mine[-1] if mine else None
        if last is None or any(reaches(_id(other), _id(last)) for other in others):
            before = [*found.get(app, []), *mine]
            subclass = type("Migration", (Migration,), {"operations": [], "dependencies": []})
            migration: Migration = subclass(f"auto_{len(before) + 1}", app)
            migration.operations, migration.dependencies = [], []
            if before:
                # A leaf of its own would be a conflict. What it needs of the models of this app comes first, too.
                migration.dependencies = [(app, before[-1].name)]
            elif not (graph and graph.leaf_nodes(app)):
                subclass.initial = True  # type: ignore[attr-defined]
            made.append(migration)
            needs[_id(migration)] = {_id(last)} if last is not None else set()
            last = migration
        last.operations = [*last.operations, *chunk.operations]
        place[app, chunk.phase] = last
        dependencies = [(other.app_label, other.name) for other in others]
        for other_app in sorted(chunk.apps - {app}):
            if graph and graph.leaf_nodes(other_app):
                dependencies.append(graph.leaf_nodes(other_app)[0])
        last.dependencies = list(dict.fromkeys([*last.dependencies, *dependencies]))
        needs[_id(last)] |= {_id(other) for other in others}
    return made


def _id(migration: Migration) -> str:
    return f"{migration.app_label}.{migration.name}"


def _in_order(made: list[Migration]) -> list[Migration]:
    """Each after those that it needs."""
    by_key = {(migration.app_label, migration.name): migration for migration in made}
    found: dict[tuple[str, str], Migration] = {}

    def visit(key: tuple[str, str]) -> None:
        if key in found or key not in by_key:
            return
        for need in by_key[key].dependencies:
            visit((need[0], need[1]))
        found[key] = by_key[key]

    for key in by_key:
        visit(key)
    return list(found.values())


def _mentions(view: ViewState, table: str) -> bool:
    return table == view.to or table in sql.names(view.query)


class Comparison:
    """The operations that lead from the tables of these apps to the declared ones.

    Each operation is applied to a copy of the state at once, so the next one starts from what is really there.
    """

    def __init__(self, apps: Sequence[str], old: Tables, new: Tables, questioner: Any) -> None:
        self.apps = apps
        self.state = Moment(old)
        self.before = old
        self.declared = new
        self.questioner = questioner
        self._chunks: dict[tuple[str, int], Chunk] = {}
        self._focus(apps[0] if apps else "", DROP_VIEWS)

    @property
    def chunks(self) -> list[Chunk]:
        return [chunk for chunk in self._chunks.values() if chunk.operations]

    def _focus(self, app: str, phase: int) -> Chunk:
        self.app, self.phase = app, phase
        return self._chunks.setdefault((app, phase), Chunk(app, phase))

    @property
    def new(self) -> Tables:
        return {key: value for key, value in self.declared.items() if key[0] == self.app}

    def do(self, operation: ClickHouseOperation) -> None:
        operation.state_forwards(self.app, self.state)  # type: ignore[arg-type]
        self._chunks[self.app, self.phase].operations.append(operation)

    @property
    def old(self) -> Tables:
        return {key: value for key, value in tables_of(self.state).items() if key[0] == self.app}

    def run(self) -> None:
        tables_renamed: dict[str, dict[str, str]] = {}
        columns_renamed: dict[str, list[tuple[str, str, str]]] = {}
        #: Tables that get another name, or whose columns do, with the old names.
        moved: dict[str, set[str]] = {}
        #: Tables that lose a column which a view reads as `*`, with the names afterwards.
        shrinking: dict[str, str] = {}
        for app in self.apps:
            self._focus(app, CHANGE_TABLES)
            tables_renamed[app] = self._renamed_tables()
            columns_renamed[app] = self._renamed_columns(tables_renamed[app])
            moved |= self._moved(tables_renamed[app], columns_renamed[app])
            shrinking |= self._shrinking(tables_renamed[app], columns_renamed[app])
        for app in self.apps:
            self._focus(app, DROP_VIEWS)
            self._drop_views(moved, shrinking)
        for app in self.apps:
            chunk = self._focus(app, CHANGE_TABLES)
            for old_name, new_name in tables_renamed[app].items():
                self.do(RenameTable(old_name, new_name))
            for table_name, old_name, new_name in columns_renamed[app]:
                self.do(RenameColumn(table_name, old_name, new_name))
            for table in self._new_tables():
                if table.key not in self.old:
                    self.do(CreateTable(table.name, list(table.columns.items()), table.options()))
            for table in self._kept_tables():
                self._change(table)
                # Whoever makes a view of `*` after this gets the columns that stay.
                if table.db_table in shrinking.values() or not self._has_changed_views(table):
                    self._finish(table)
            names = [table.db_table for table in self._old_tables() if table.db_table in {**moved, **shrinking}]
            self._come_after_views(chunk, names)
        for app in self.apps:
            chunk = self._focus(app, MAKE_VIEWS)
            for view in self._changed_views():
                if view.key in self.old:
                    self.do(AlterMaterializedView(view.name, view.query))
                else:
                    name = {"db_table": view.given_name} if view.given_name else {}
                    self.do(CreateMaterializedView(view.name, {**name, "to": view.to, "query": view.query}))
                for key, other in self.declared.items():
                    if isinstance(other, TableState) and _mentions(view, other.db_table):
                        self._come_after(chunk, key[0], CHANGE_TABLES)
        for app in self.apps:
            chunk = self._focus(app, REMOVE)
            names = []
            # What the views have stopped to read can go now.
            for table in reversed(self._kept_tables()):
                there = len(chunk.operations)
                self._finish(table)
                if len(chunk.operations) > there:
                    names.append(table.db_table)
            gone = [t for t in self.old.values() if isinstance(t, TableState) and t.key not in self.new]
            gone.sort(key=_holds_rows)
            for table in gone:
                self.do(DeleteTable(table.name))
                names.append(table.db_table)
            old_names = [
                t.db_table for t in self._old_tables() if t.key in self.new and self.new[t.key].db_table in names
            ]
            self._come_after_views(chunk, [*names, *old_names])

    def _come_after(self, chunk: Chunk, app: str, phase: int) -> None:
        """If nothing of that app changes in this phase, after what the app has done so far."""
        there = self._chunks.get((app, phase))
        if there is not None and there.operations:
            chunk.needs.add((app, phase))
        elif app != chunk.app:
            chunk.apps.add(app)

    def _come_after_views(self, chunk: Chunk, tables_of_app: Sequence[str]) -> None:
        """Changes of these tables come after the views of other apps have let go of them."""
        for (app, _), view in self.before.items():
            if app == chunk.app or not isinstance(view, ViewState):
                continue
            if not any(_mentions(view, name) for name in tables_of_app):
                continue
            for phase in (MAKE_VIEWS, DROP_VIEWS):
                there = self._chunks.get((app, phase))
                if phase < chunk.phase and there is not None and any(_is_about(o, view) for o in there.operations):
                    chunk.needs.add((app, phase))
                    break
            else:
                chunk.apps.add(app)

    def _new_tables(self) -> list[TableState]:
        found = [t for t in self.new.values() if isinstance(t, TableState)]
        # What only shows the rows of others comes after them.
        found.sort(key=lambda table: not _holds_rows(table))
        return found

    def _old_tables(self) -> list[TableState]:
        return [t for (app, _), t in self.before.items() if app == self.app and isinstance(t, TableState)]

    def _kept_tables(self) -> list[TableState]:
        return [table for table in self._new_tables() if isinstance(self.old.get(table.key), TableState)]

    def _changed_views(self) -> list[ViewState]:
        return [v for v in self.new.values() if isinstance(v, ViewState) and v != self.old.get(v.key)]

    def _has_changed_views(self, table: TableState) -> bool:
        """Whether views come, go or change in this app, or in another one around this table."""
        now = tables_of(self.state)
        for key in {**self.before, **self.declared}:
            if key[0] not in self.apps:
                continue
            old, new = self.before.get(key), self.declared.get(key)
            if not isinstance(old or new, ViewState) or (new is not None and now.get(key) == new):
                continue
            views = [view for view in (old, new) if isinstance(view, ViewState)]
            if (key[0] == self.app and new is not None) or any(
                _mentions(view, name) for view in views for name in (table.db_table, self._name_before(table))
            ):
                return True
        return False

    def _name_before(self, table: TableState) -> str:
        there = self.before.get(table.key)
        return there.db_table if there is not None else table.db_table

    def _renamed_tables(self) -> dict[str, str]:
        """Ask Django's question for each table that is gone when a new one looks the same."""
        found: dict[str, str] = {}
        taken = set()
        added = [t for t in self.new.values() if isinstance(t, TableState) and t.key not in self.old]
        removed = [t for t in self.old.values() if isinstance(t, TableState) and t.key not in self.new]
        for table in added:
            for gone in removed:
                if gone.name in found or table.name in taken or not _looks_like(gone, table):
                    continue
                if self.questioner.ask_rename_model(gone, table):
                    found[gone.name] = table.name
                    taken.add(table.name)
        # The same name in another spelling is no question.
        for key, same in self.new.items():
            there = self.old.get(key)
            if isinstance(there, TableState) and isinstance(same, TableState) and there.name != same.name:
                found[there.name] = same.name
        return found

    def _renamed_columns(self, tables_renamed: dict[str, str]) -> list[tuple[str, str, str]]:
        found = []
        old_names = {new.lower(): old.lower() for old, new in tables_renamed.items()}
        for (app, name), table in self.new.items():
            old = self.old.get((app, old_names.get(name, name)))
            if not isinstance(table, TableState) or not isinstance(old, TableState):
                continue
            renamed: dict[str, str] = {}
            for new_name, column in table.columns.items():
                if new_name in old.columns:
                    continue
                for old_name, there in old.columns.items():
                    if old_name in table.columns or old_name in renamed or new_name in renamed.values():
                        continue
                    if there.renamed(old_name, new_name) != column:
                        continue
                    if self.questioner.ask_rename(table.name, old_name, new_name, column):
                        _refuse_rename_of_key(old, old_name, new_name)
                        renamed[old_name] = new_name
            found += [(table.name, a, b) for a, b in renamed.items()]
        return found

    def _moved(
        self, tables_renamed: dict[str, str], columns_renamed: list[tuple[str, str, str]]
    ) -> dict[str, set[str]]:
        """The names in ClickHouse, before the change, of tables that a view would lose: with those of the columns that
        get another name, or without any if it is the table."""
        found: dict[str, set[str]] = {}
        for table, after in self._pairs(tables_renamed):
            columns = _old_names(after, columns_renamed)
            if table.db_table != after.db_table:
                found[table.db_table] = set()
            elif columns:
                found[table.db_table] = columns
        return found

    def _shrinking(self, tables_renamed: dict[str, str], columns_renamed: list[tuple[str, str, str]]) -> dict[str, str]:
        found = {}
        for table, after in self._pairs(tables_renamed):
            gone = set(table.columns) - set(after.columns) - _old_names(after, columns_renamed)
            views = [view for view in self.before.values() if isinstance(view, ViewState)]
            if gone and any(_mentions(view, table.db_table) and sql.takes_all(view.query) for view in views):
                found[table.db_table] = after.db_table
        return found

    def _pairs(self, tables_renamed: dict[str, str]) -> list[tuple[TableState, TableState]]:
        """Each table that stays, as it is now and as it is to be."""
        new_names = {old.lower(): new.lower() for old, new in tables_renamed.items()}
        pairs = [(table, self.new.get((app, new_names.get(name, name)))) for (app, name), table in self.old.items()]
        return [(old, new) for old, new in pairs if isinstance(old, TableState) and isinstance(new, TableState)]

    def _drop_views(self, moved: dict[str, set[str]], shrinking: dict[str, str]) -> None:
        """A view does not follow a rename, and does not work with the old name. Nor does one of `*` let go of a column.

        So it goes before and comes again after it, in this order on the way back too.
        """
        for key, view in list(self.old.items()):
            if not isinstance(view, ViewState):
                continue
            wanted = self.new.get(key)
            stays = isinstance(wanted, ViewState) and (view.to, view.db_table) == (wanted.to, wanted.db_table)
            names = sql.names(view.query)
            loses = any(
                _mentions(view, table) and (not columns or columns & names or sql.takes_all(view.query))
                for table, columns in moved.items()
            ) or any(_mentions(view, table) for table in shrinking)
            if not stays or loses:
                self.do(DeleteMaterializedView(view.name))

    def _there(self, table: TableState) -> TableState:
        found = self.old[table.key]
        if not isinstance(found, TableState):
            raise LookupError(table.name)
        return found

    def _change(self, table: TableState) -> None:
        """Everything that no view has to know of first."""
        old = self._there(table)
        for index in old.indexes:
            if index not in table.indexes:
                self.do(RemoveIndex(table.name, index.name))
        for projection in old.projections:
            if projection not in table.projections:
                self.do(RemoveProjection(table.name, projection.name))
        before = ""
        for name, column in table.columns.items():
            there = list(self._there(table).columns)
            if name not in there:
                place = {} if there and there[-1] == before else {"after": before}
                self.do(AddColumn(table.name, name, column, **place))
            elif old.columns[name] != column:
                self.do(AlterColumn(table.name, name, column))
            before = name
        if not self._needs_copy(table):
            self._options(table)
        elif old.given_name != table.given_name:
            # The copy comes after the views, and they need the table under its new name.
            self.do(AlterTable(table.name, {"db_table": table.given_name}))
        for index in table.indexes:
            if index not in old.indexes:
                self.do(AddIndex(table.name, index))
        for projection in table.projections:
            if projection not in old.projections:
                self.do(AddProjection(table.name, projection))

    def _needs_copy(self, table: TableState) -> bool:
        return render1.needs_rebuild(self._there(table), table) is not None

    def _options(self, table: TableState) -> None:
        there = self._there(table)
        changed = [name for name in OPTIONS if name not in ("indexes", "projections")]
        options = {name: table.option(name) for name in changed if not there.same_option(name, table)}
        if there.given_name != table.given_name:
            options["db_table"] = table.given_name
        if options:
            # An option that is no more there is None, as if nobody had said it.
            empty = {name: None for name, value in options.items() if value in ("", {}, []) and name != "order_by"}
            self.do(AlterTable(table.name, {**options, **empty}))

    def _finish(self, table: TableState) -> None:
        self._options(table)
        for name in list(self._there(table).columns):
            if name not in table.columns:
                self.do(RemoveColumn(table.name, name))


def _old_names(table: TableState, columns_renamed: list[tuple[str, str, str]]) -> set[str]:
    return {old for name, old, _ in columns_renamed if name.lower() == table.name.lower()}


def _is_about(operation: ClickHouseOperation, view: ViewState) -> bool:
    return getattr(operation, "subject", None) == view.name.lower()


def _holds_rows(table: TableState | ViewState) -> bool:
    return isinstance(table, TableState) and table.engine.split("(")[0].strip() not in ("Distributed", "Merge", "Null")


def _looks_like(old: TableState, new: TableState) -> bool:
    return old.columns == new.columns and all(old.same_option(name, new) for name in OPTIONS)


def _refuse_rename_of_key(table: TableState, old_name: str, new_name: str) -> None:
    keys = [*(table.order_by or ()), *(table.primary_key or ()), table.partition_by or "", table.engine]
    if any(old_name in sql.names(key) for key in keys if key):
        raise CommandError(
            f"ClickHouse cannot rename {table.name}.{old_name} to {new_name}, because a key or the engine of the table "
            "uses it. Keep the old name, or answer no: then the new column starts empty and the values of the old one "
            "are deleted"
        )
