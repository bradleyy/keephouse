"""Migrations of ClickHouse tables.

They are Django migrations: files in the ``migrations`` folder of an app, with operations, dependencies and a state at
each point. ``makemigrations`` writes them. ClickHouse has no transactions, so its operations stand in migrations of
their own, and nothing of the relational database is locked or in a transaction while they run.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from types import MappingProxyType
from typing import Any, ClassVar, TypeGuard

from django.db import migrations as django_migrations
from django.db.migrations.operations.base import Operation, OperationCategory

from django_keephouse import dangers, render1, sql
from django_keephouse.errors import Irreversible, Refused
from django_keephouse.script import Script
from django_keephouse.state import Moment, Tables, TableState, ViewState, set_tables, settled, tables_of
from django_keephouse.tables import Column, Index, Projection

__all__ = [
    "AddColumn",
    "AddIndex",
    "AddProjection",
    "AlterColumn",
    "AlterMaterializedView",
    "AlterTable",
    "CreateMaterializedView",
    "CreateTable",
    "DeleteMaterializedView",
    "DeleteTable",
    "Migration",
    "RemoveColumn",
    "RemoveIndex",
    "RemoveProjection",
    "RenameColumn",
    "RenameTable",
    "RunPython",
    "RunSQL",
]

MIXED = (
    "ClickHouse operations need a migration of their own, `class Migration(migrations.Migration)` with "
    "`from django_keephouse import migrations`"
)


class ClickHouseOperation(Operation):
    """Base of all operations on ClickHouse."""

    category = OperationCategory.ALTERATION

    #: What ``makemigrations`` writes above it.
    comments: Sequence[str] = ()

    def database_forwards(self, app_label: str, schema_editor: Any, from_state: Any, to_state: Any) -> None:
        self._write(app_label, _script(schema_editor), tables_of(from_state), tables_of(to_state), False)

    def database_backwards(self, app_label: str, schema_editor: Any, from_state: Any, to_state: Any) -> None:
        self._write(app_label, _script(schema_editor), tables_of(from_state), tables_of(to_state), True)

    def _write(self, app_label: str, script: Script, before: Tables, after: Tables, backwards: bool) -> None:
        raise NotImplementedError

    def dangers(self, app_label: str, before: Tables, after: Tables, backwards: bool) -> list[str]:
        """What it does to data that is there."""
        return []

    def hints(self, table: str) -> list[str]:
        """What ``makemigrations`` says about it besides, for the table with this name in ClickHouse."""
        return []

    def comments_for(self, app_label: str, before: Tables, after: Tables) -> list[str]:
        """What stands above it in the file."""
        table = after.get((app_label, getattr(self, "subject", "")))
        return [*self.dangers(app_label, before, after, False), *(self.hints(table.db_table) if table else [])]

    def references_model(self, name: str, app_label: str) -> bool:
        # Lets Django optimize its own operations across these. They know nothing of models.
        return False


def _script(schema_editor: Any) -> Script:
    if not isinstance(schema_editor, Script):
        raise Refused(MIXED, rule="mixed-migration")
    return schema_editor


class _TableOperation(ClickHouseOperation):
    """Changes one table or view, whose name is the first argument."""

    name: str

    @property
    def subject(self) -> str:
        return self.name.lower()

    #: The name of the table after the operation.
    @property
    def new_subject(self) -> str:
        return self.subject

    def state_forwards(self, app_label: str, state: Any) -> None:
        tables = settled(tables_of(state), but=(app_label, self.subject))
        before = tables.get((app_label, self.subject))
        after = self._change(app_label, before)
        tables.pop((app_label, self.subject), None)
        if after is not None:
            tables[after.key] = after
        set_tables(state, tables)

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState | ViewState | None:
        raise NotImplementedError

    def _ends(
        self, app_label: str, before: Tables, after: Tables, backwards: bool
    ) -> tuple[TableState | ViewState | None, TableState | ViewState | None]:
        names = [self.subject, self.new_subject]
        if backwards:
            names.reverse()
        return before.get((app_label, names[0])), after.get((app_label, names[1]))

    def _write(self, app_label: str, script: Script, before: Tables, after: Tables, backwards: bool) -> None:
        script.change(*self._ends(app_label, before, after, backwards))

    def dangers(self, app_label: str, before: Tables, after: Tables, backwards: bool) -> list[str]:
        old, new = self._ends(app_label, before, after, backwards)
        # On the way back, everything has run long ago, and even a new table may have rows.
        return dangers.of(old.settled() if old and backwards else old, new)

    def reduce(self, operation: Operation, app_label: str) -> bool | list[Operation]:
        if isinstance(operation, _TableOperation):
            if not {self.subject, self.new_subject} & {operation.subject, operation.new_subject}:
                # Neither knows of the other's table. Only a view reads tables, and it says so in a text.
                is_view = isinstance(self, _ViewOperation) or isinstance(operation, _ViewOperation)
                return not is_view
            merged = self._merge(operation, app_label)
            if merged is not None:
                return merged
        return super().reduce(operation, app_label)

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        """One operation in place of two on the same table."""
        return None


def _table(state: TableState | ViewState | None, app_label: str, name: str) -> TableState:
    if not isinstance(state, TableState):
        raise LookupError(f"No migration before this one creates the ClickHouse table {name} of the app {app_label}")
    return state


def _view(state: TableState | ViewState | None, app_label: str, name: str) -> ViewState:
    if not isinstance(state, ViewState):
        raise LookupError(f"No migration before this one creates the materialized view {name} of the app {app_label}")
    return state


def _free(state: TableState | ViewState | None, app_label: str, name: str) -> None:
    if state is not None:
        raise ValueError(f"The app {app_label} already has a ClickHouse table {name} at this point")


class CreateTable(_TableOperation):
    """Create a table."""

    category = OperationCategory.ADDITION
    serialization_expand_args = ["columns", "options"]

    def __init__(
        self, name: str, columns: Sequence[tuple[str, Column]], options: Mapping[str, Any] = MappingProxyType({})
    ) -> None:
        self.name = name
        self.columns = columns
        self.options = options

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        _free(before, app_label, self.name)
        return replace(TableState.of(app_label, self.name, self.columns, self.options), is_new=True)

    def describe(self) -> str:
        return f"Create ClickHouse table {self.name}"

    @property
    def migration_name_fragment(self) -> str:
        return self.subject

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        if isinstance(operation, DeleteTable):
            return []
        created = self._change(app_label, None)
        try:
            after = operation._change(app_label, created)
        except LookupError:
            return None
        if not isinstance(after, TableState):
            return None
        return [CreateTable(after.name, list(after.columns.items()), after.options())]


class DeleteTable(_TableOperation):
    """Drop a table with all its rows."""

    category = OperationCategory.REMOVAL

    def __init__(self, name: str) -> None:
        self.name = name

    def _change(self, app_label: str, before: TableState | ViewState | None) -> None:
        _table(before, app_label, self.name)

    def describe(self) -> str:
        return f"Delete ClickHouse table {self.name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"delete_{self.subject}"


class RenameTable(_TableOperation):
    """Give a table another name and keep its rows."""

    def __init__(self, old_name: str, new_name: str) -> None:
        self.old_name = old_name
        self.new_name = new_name

    @property
    def subject(self) -> str:
        return self.old_name.lower()

    @property
    def new_subject(self) -> str:
        return self.new_name.lower()

    def state_forwards(self, app_label: str, state: Any) -> None:
        if self.subject != self.new_subject:
            _free(tables_of(state).get((app_label, self.new_subject)), app_label, self.new_name)
        super().state_forwards(app_label, state)

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        return replace(_table(before, app_label, self.old_name).settled(), name=self.new_name)

    def _write(self, app_label: str, script: Script, before: Tables, after: Tables, backwards: bool) -> None:
        old, new = self._ends(app_label, before, after, backwards)
        if old is not None and new is not None:
            script.rename(old.db_table, new.db_table)

    def describe(self) -> str:
        return f"Rename ClickHouse table {self.old_name} to {self.new_name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"rename_{self.subject}_{self.new_subject}"


class AlterTable(_TableOperation):
    """Change what stands in the table's ``Meta``: keys, engine, TTL, settings and so on.

    ``options`` has only what changes. ``None`` takes an option away.
    """

    serialization_expand_args = ["options"]

    def __init__(self, name: str, options: Mapping[str, Any]) -> None:
        self.name = name
        self.options = options

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        table = _table(before, app_label, self.name)
        after = table.with_options(self.options)
        return replace(after, kept_key=render1.primary_key_after(table, after))

    def describe(self) -> str:
        return f"Change {', '.join(self.options)} of ClickHouse table {self.name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"alter_{self.subject}_{'_'.join(sorted(self.options))}"

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        if isinstance(operation, AlterTable):
            return [AlterTable(self.name, {**self.options, **operation.options})]
        return [operation] if isinstance(operation, DeleteTable) else None


class _ColumnOperation(_TableOperation):
    def __init__(self, table_name: str, name: str) -> None:
        self.table_name = table_name
        self.name = name

    @property
    def subject(self) -> str:
        return self.table_name.lower()

    def _there(self, table: TableState) -> TableState:
        if self.name not in table.columns:
            raise LookupError(f"The ClickHouse table {self.table_name} has no column {self.name} at this point")
        return table


class AddColumn(_ColumnOperation):
    """Add a column. It comes last unless ``after`` names another one. ``after=""`` makes it the first."""

    category = OperationCategory.ADDITION

    def __init__(self, table_name: str, name: str, column: Column, after: str | None = None) -> None:
        super().__init__(table_name, name)
        self.column = column
        self.after = after

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        table = _table(before, app_label, self.table_name)
        if self.name in table.columns:
            raise ValueError(f"The ClickHouse table {self.table_name} already has a column {self.name}")
        names = list(table.columns)
        if self.after and self.after not in names:
            raise LookupError(f"The ClickHouse table {self.table_name} has no column {self.after} at this point")
        place = len(names) if self.after is None else names.index(self.after) + 1 if self.after else 0
        names.insert(place, self.name)
        columns = {name: table.columns.get(name, self.column) for name in names}
        return replace(table, columns=columns, fresh=table.fresh | {self.name})

    def describe(self) -> str:
        return f"Add column {self.name} to ClickHouse table {self.table_name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"{self.subject}_{self.name.lower()}"

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        if isinstance(operation, DeleteTable):
            return [operation]
        if not isinstance(operation, _ColumnOperation) or operation.name != self.name:
            return None
        if isinstance(operation, RemoveColumn):
            return []
        if isinstance(operation, AlterColumn):
            return [AddColumn(self.table_name, self.name, operation.column, **self._place())]
        return None

    def _place(self) -> dict[str, str]:
        return {} if self.after is None else {"after": self.after}


class RemoveColumn(_ColumnOperation):
    """Remove a column with all its values."""

    category = OperationCategory.REMOVAL

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        table = self._there(_table(before, app_label, self.table_name))
        return replace(table, columns={name: c for name, c in table.columns.items() if name != self.name})

    def describe(self) -> str:
        return f"Remove column {self.name} from ClickHouse table {self.table_name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"remove_{self.subject}_{self.name.lower()}"

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        return [operation] if isinstance(operation, DeleteTable) else None

    def dangers(self, app_label: str, before: Tables, after: Tables, backwards: bool) -> list[str]:
        found = super().dangers(app_label, before, after, backwards)
        table = after.get((app_label, self.subject))
        if backwards or table is None:
            return found
        for view in after.values():
            if not isinstance(view, ViewState):
                continue
            names = sql.names(view.query)
            if table.db_table in names and (self.name in names or sql.takes_all(view.query)):
                reader = sql.ident(view.db_table)
                found.append(f"ClickHouse refuses this as long as the view {reader} reads {sql.ident(self.name)}.")
        return found


class AlterColumn(_ColumnOperation):
    """Give a column another type, default, codec, TTL or comment."""

    def __init__(self, table_name: str, name: str, column: Column) -> None:
        super().__init__(table_name, name)
        self.column = column

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        table = self._there(_table(before, app_label, self.table_name))
        return replace(table, columns={**table.columns, self.name: self.column})

    def describe(self) -> str:
        return f"Alter column {self.name} of ClickHouse table {self.table_name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"alter_{self.subject}_{self.name.lower()}"

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        if isinstance(operation, DeleteTable):
            return [operation]
        if isinstance(operation, (AlterColumn, RemoveColumn)) and operation.name == self.name:
            return [operation]
        return None


class RenameColumn(_TableOperation):
    """Give a column another name and keep its values."""

    def __init__(self, table_name: str, old_name: str, new_name: str) -> None:
        self.table_name = table_name
        self.old_name = old_name
        self.new_name = new_name

    @property
    def subject(self) -> str:
        return self.table_name.lower()

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        table = _table(before, app_label, self.table_name)
        if self.old_name not in table.columns or self.new_name in table.columns:
            raise LookupError(f"{self.table_name} has no column {self.old_name}, or already has {self.new_name}")
        return table.settled().with_renamed_column(self.old_name, self.new_name)

    def _write(self, app_label: str, script: Script, before: Tables, after: Tables, backwards: bool) -> None:
        table = after.get((app_label, self.subject))
        old, new = (self.new_name, self.old_name) if backwards else (self.old_name, self.new_name)
        if table is not None:
            script.rename_column(table.db_table, old, new)

    def dangers(self, app_label: str, before: Tables, after: Tables, backwards: bool) -> list[str]:
        return []

    def describe(self) -> str:
        return f"Rename column {self.old_name} of ClickHouse table {self.table_name} to {self.new_name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"rename_{self.subject}_{self.old_name.lower()}_{self.new_name.lower()}"


class _PartOperation(_TableOperation):
    """Adds or removes an index or a projection."""

    option: ClassVar[str]
    word: ClassVar[str]
    part: Index | Projection | None = None

    def __init__(self, table_name: str, name: str) -> None:
        self.table_name = table_name
        self.name = name

    @property
    def subject(self) -> str:
        return self.table_name.lower()

    def _change(self, app_label: str, before: TableState | ViewState | None) -> TableState:
        table = _table(before, app_label, self.table_name)
        there = getattr(table, self.option)
        if (self.name in [part.name for part in there]) is (self.part is not None):
            state = "already has" if self.part else "does not have"
            raise LookupError(f"The ClickHouse table {self.table_name} {state} the {self.word} {self.name}")
        kept = [part for part in there if part.name != self.name]
        return table.with_options({self.option: [*kept, self.part] if self.part else kept})

    def describe(self) -> str:
        verb, side = ("Add", "to") if self.part else ("Remove", "from")
        return f"{verb} {self.word} {self.name} {side} ClickHouse table {self.table_name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"{'' if self.part else 'remove_'}{self.subject}_{self.name.lower()}"


def _covers_new_rows(table: str, word: str, name: str) -> str:
    statement = f"ALTER TABLE {sql.ident(table)} MATERIALIZE {word} {sql.ident(name)}"
    return f'Covers new rows only. For the others, add migrations.RunSQL("{statement}", migrations.RunSQL.noop)'


class AddIndex(_PartOperation):
    """Add a data skipping index. It covers new rows; ``RunSQL`` with MATERIALIZE INDEX covers the others."""

    category = OperationCategory.ADDITION
    option, word = "indexes", "index"

    def __init__(self, table_name: str, index: Index) -> None:
        super().__init__(table_name, index.name)
        self.part = self.index = index

    def hints(self, table: str) -> list[str]:
        return [_covers_new_rows(table, "INDEX", self.name)]


class RemoveIndex(_PartOperation):
    """Remove a data skipping index."""

    category = OperationCategory.REMOVAL
    option, word = "indexes", "index"


class AddProjection(_PartOperation):
    """Add a projection. It covers new rows; ``RunSQL`` with MATERIALIZE PROJECTION covers the others."""

    category = OperationCategory.ADDITION
    option, word = "projections", "projection"

    def __init__(self, table_name: str, projection: Projection) -> None:
        super().__init__(table_name, projection.name)
        self.part = self.projection = projection

    def hints(self, table: str) -> list[str]:
        return [_covers_new_rows(table, "PROJECTION", self.name)]


class RemoveProjection(_PartOperation):
    """Remove a projection."""

    category = OperationCategory.REMOVAL
    option, word = "projections", "projection"


class _ViewOperation(_TableOperation):
    pass


class CreateMaterializedView(_ViewOperation):
    """Create a materialized view, which writes into the table ``to``."""

    category = OperationCategory.ADDITION
    serialization_expand_args = ["options"]

    def __init__(self, name: str, options: Mapping[str, Any]) -> None:
        self.name = name
        self.options = options

    def _change(self, app_label: str, before: TableState | ViewState | None) -> ViewState:
        _free(before, app_label, self.name)
        return ViewState.of(app_label, self.name, self.options)

    def describe(self) -> str:
        return f"Create materialized view {self.name}"

    @property
    def migration_name_fragment(self) -> str:
        return self.subject

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        if isinstance(operation, DeleteMaterializedView):
            return []
        if isinstance(operation, AlterMaterializedView):
            return [CreateMaterializedView(self.name, {**self.options, "query": operation.query})]
        return None


class AlterMaterializedView(_ViewOperation):
    """Give a materialized view another query. Rows that it has written stay as they are."""

    def __init__(self, name: str, query: str) -> None:
        self.name = name
        self.query = query

    def _change(self, app_label: str, before: TableState | ViewState | None) -> ViewState:
        return replace(_view(before, app_label, self.name), query=self.query)

    def describe(self) -> str:
        return f"Change the query of materialized view {self.name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"alter_{self.subject}"

    def _merge(self, operation: _TableOperation, app_label: str) -> list[Operation] | None:
        return [operation] if isinstance(operation, (AlterMaterializedView, DeleteMaterializedView)) else None


class DeleteMaterializedView(_ViewOperation):
    """Drop a materialized view. The rows that it has written stay in their table."""

    category = OperationCategory.REMOVAL

    def __init__(self, name: str) -> None:
        self.name = name

    def _change(self, app_label: str, before: TableState | ViewState | None) -> None:
        _view(before, app_label, self.name)

    def describe(self) -> str:
        return f"Delete materialized view {self.name}"

    @property
    def migration_name_fragment(self) -> str:
        return f"delete_{self.subject}"


class RunSQL(ClickHouseOperation):
    """Run statements of your own on ClickHouse.

    ``sql`` is one text or a list, with a ``;`` between statements. Say ``-- idempotent`` or ``-- probe: SELECT ...``
    above an INSERT if it may run again after a crash. ``state_operations`` say what the statements do to declared
    tables, as in Django. ``RunSQL.noop`` as ``reverse_sql`` means that there is nothing to take back.
    """

    category = OperationCategory.SQL
    noop = ""

    def __init__(
        self,
        sql: str | Sequence[str],
        reverse_sql: str | Sequence[str] | None = None,
        state_operations: Sequence[ClickHouseOperation] = (),
        elidable: bool = False,
    ) -> None:
        for given in (sql, reverse_sql):
            if given is not None and not all(isinstance(text, str) for text in given):
                raise TypeError(
                    "RunSQL for ClickHouse takes statements as text, and no parameters. Write the values into the "
                    "statement, or use RunPython with clickhouse.client.command(statement, parameters={...})"
                )
        self.sql = sql
        self.reverse_sql = reverse_sql
        self.state_operations = state_operations
        self.elidable = elidable

    @property
    def reversible(self) -> bool:  # type: ignore[override]
        return self.reverse_sql is not None

    def state_forwards(self, app_label: str, state: Any) -> None:
        set_tables(state, settled(tables_of(state)))
        for operation in self.state_operations:
            operation.state_forwards(app_label, state)
        set_tables(state, settled(tables_of(state)))

    def _write(self, app_label: str, script: Script, before: Tables, after: Tables, backwards: bool) -> None:
        text = self.reverse_sql if backwards else self.sql
        script.sql([text] if isinstance(text, str) else list(text or ()))

    def describe(self) -> str:
        return "Raw ClickHouse SQL operation"


class RunPython(ClickHouseOperation):
    """Run a function of your own.

    It is called with ``apps``, which has the Django models as they were at this point, and ``clickhouse``, which has
    ``client``, a clickhouse-connect client, and ``table(name)``, the ClickHouse tables as they were at this point.

    When the process dies while the function runs, nobody knows how far it came, and the next ``migrate`` asks you to
    look. With ``idempotent=True`` you say that running it twice does no harm, and it runs again.
    """

    category = OperationCategory.PYTHON
    reduces_to_sql = False

    def __init__(
        self,
        code: Callable[[Any, Any], None],
        reverse_code: Callable[[Any, Any], None] | None = None,
        idempotent: bool = False,
        elidable: bool = False,
    ) -> None:
        for function in (code, reverse_code):
            if function is not None and not callable(function):
                raise ValueError("RunPython must be supplied with callable arguments")
        self.code = code
        self.reverse_code = reverse_code
        self.idempotent = idempotent
        self.elidable = elidable

    @property
    def reversible(self) -> bool:  # type: ignore[override]
        return self.reverse_code is not None

    def state_forwards(self, app_label: str, state: Any) -> None:
        set_tables(state, settled(tables_of(state)))

    def _write(self, app_label: str, script: Script, before: Tables, after: Tables, backwards: bool) -> None:
        code = self.reverse_code if backwards else self.code
        script.python(code, getattr(code, "__name__", type(code).__name__), self.idempotent, before)

    @staticmethod
    def noop(apps: Any, clickhouse: Any) -> None:
        """Does nothing. As ``reverse_code`` it means that there is nothing to take back."""

    def describe(self) -> str:
        return "Raw Python operation on ClickHouse"


class Migration(django_migrations.Migration):
    """Base of every migration of ClickHouse tables. All of its operations are on ClickHouse."""

    atomic = False

    #: Which statements the operations stand for. It never changes in a file, so an applied migration never does.
    format = 1

    #: The tables before it, while ``makemigrations`` works on it.
    tables_before: Tables

    def mutate_state(self, project_state: Any, preserve: bool = True) -> Any:
        before = tables_of(project_state)
        state = super().mutate_state(project_state, preserve)
        set_tables(state, settled(tables_of(state)), made_by=((self.app_label, self.name), before))
        return state

    def _tables_before(self, project_state: Any) -> Tables:
        """With --fake-initial, Django has a look at the state after the migration and gives that to ``apply``."""
        made_by = getattr(project_state.real_apps, "made_by", None)
        if made_by is not None and made_by[0] == (self.app_label, self.name):
            before: Tables = made_by[1]
            return before
        return tables_of(project_state)

    def scripts(self, tables: Tables, project_state: Any = None) -> tuple[Script, Script | None, Tables]:
        """What it does forwards and backwards from these tables, and the tables after it."""
        forwards = Script(self.format)
        steps = []
        operations: Sequence[Any] = self.operations
        for operation in operations:
            before = Moment(tables, project_state)
            after = Moment(tables, project_state)
            operation.state_forwards(self.app_label, after)
            operation.database_forwards(self.app_label, forwards, before, after)
            tables = tables_of(after)
            steps.append((operation, before, after))
        if not all(operation.reversible for operation in self.operations):
            return forwards.close(), None, settled(tables)
        backwards = Script(self.format)
        for operation, before, after in reversed(steps):
            operation.database_backwards(self.app_label, backwards, after, before)
        return forwards.close(), backwards.close(), settled(tables)

    def apply(self, project_state: Any, schema_editor: Any, collect_sql: bool = False) -> Any:
        from django_keephouse import history

        tables = self._tables_before(project_state)
        forwards, _, after = self.scripts(tables)
        if collect_sql:
            schema_editor.collected_sql.extend(forwards.lines())
        else:
            history.run(self, schema_editor.connection, project_state, forwards, backwards=False)
        set_tables(project_state, after)
        return project_state

    def unapply(self, project_state: Any, schema_editor: Any, collect_sql: bool = False) -> Any:
        from django_keephouse import history

        _, backwards, _ = self.scripts(tables_of(project_state))
        if backwards is None:
            raise irreversible([self])
        if collect_sql:
            schema_editor.collected_sql.extend(backwards.lines())
        else:
            history.run(self, schema_editor.connection, project_state, backwards, backwards=True)
        return project_state


def irreversible(migrations: Sequence[django_migrations.Migration]) -> Exception:
    """The error for migrations that cannot be taken back."""
    found = [f"{o.describe()} in {m}" for m in migrations for o in m.operations if not o.reversible]
    return Irreversible(
        f"There is no way back: {'; '.join(found)}. Nothing has changed",
        rule="irreversible",
        fix="Give the operation a reverse_sql or reverse_code, or write a new migration that undoes it",
    )


def problems(migration: django_migrations.Migration) -> list[str]:
    """Why a migration cannot run as it is written."""
    kinds = {isinstance(operation, ClickHouseOperation) for operation in migration.operations}
    if not isinstance(migration, Migration):
        return [f"{migration} has operations on ClickHouse. {MIXED}"] if True in kinds else []
    found = []
    if False in kinds:
        others = [type(o).__name__ for o in migration.operations if not isinstance(o, ClickHouseOperation)]
        found.append(f"{migration} is a migration of ClickHouse tables and has {', '.join(others)}. {MIXED}")
    if migration.atomic:
        found.append(f"{migration} has atomic = True, and ClickHouse has no transactions. Remove that line")
    if migration.format not in Script.formats:
        found.append(f"{migration} has format = {migration.format}, which needs a newer django-keephouse")
    return found


def is_ours(migration: Any) -> TypeGuard[Migration]:
    return isinstance(migration, Migration)
