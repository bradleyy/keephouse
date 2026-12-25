"""The ClickHouse tables of a project at one point of its migrations.

Django passes a ``ProjectState`` from one migration to the next. It holds models only, and everything that is in there
as a model gets content types, permissions and a table in the relational database. So the tables travel beside the
models: in the set of unmigrated apps, which every copy of a state shares and which Django only reads.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

from django_keephouse import sql

if TYPE_CHECKING:
    from django_keephouse.tables import Column, Index, Projection

#: What ``class Meta`` of a table may say about ClickHouse, with what counts when it says nothing.
OPTIONS: dict[str, Any] = {
    "engine": "",
    "order_by": None,
    "primary_key": None,
    "partition_by": None,
    "ttl": None,
    "settings": {},
    "indexes": (),
    "projections": (),
    "comment": "",
}


class _Named:
    """What has a place in an app and a name in ClickHouse."""

    app_label: str
    name: str
    #: The name that ``Meta`` gives it. Without one it follows from the app and the class.
    given_name: str | None

    @property
    def db_table(self) -> str:
        return self.given_name or f"{self.app_label}_{self.name.lower()}"

    @property
    def key(self) -> tuple[str, str]:
        return self.app_label, self.name.lower()


@dataclass(frozen=True)
class TableState(_Named):
    """A table at one point. Never changed; an operation puts another one in its place."""

    app_label: str
    name: str
    columns: dict[str, Column]
    engine: str
    order_by: tuple[str, ...] | None = None
    primary_key: tuple[str, ...] | None = None
    partition_by: str | None = None
    ttl: str | None = None
    settings: dict[str, Any] = field(default_factory=dict)
    indexes: tuple[Index, ...] = ()
    projections: tuple[Projection, ...] = ()
    comment: str = ""
    given_name: str | None = None
    #: The primary key that the server keeps when only the sorting key gets longer. ``None`` if it is the declared one.
    kept_key: tuple[str, ...] | None = field(default=None, compare=False)
    #: Columns that the operations right before this point have added. They come in the same statement as what follows,
    #: which is the only way for a column to get into the sorting key.
    fresh: frozenset[str] = field(default=frozenset(), compare=False)
    #: The operations right before this point have created it, so what follows is part of its CREATE TABLE.
    is_new: bool = field(default=False, compare=False)

    @classmethod
    def of(
        cls, app_label: str, name: str, columns: Iterable[tuple[str, Column]], options: Mapping[str, Any]
    ) -> TableState:
        return cls(app_label, name, dict(columns), engine="").with_options(options)

    def with_options(self, options: Mapping[str, Any]) -> TableState:
        """The same table with some options changed."""
        unknown = sorted(set(options) - set(OPTIONS) - {"db_table"})
        if unknown:
            raise TypeError(f"{self.name}: a ClickHouse table has no option {', '.join(unknown)}")
        changes: dict[str, Any] = {}
        for key, value in options.items():
            if key == "db_table":
                changes["given_name"] = value
            elif key in ("order_by", "primary_key"):
                changes[key] = (value,) if isinstance(value, str) else None if value is None else tuple(value)
            elif key in ("indexes", "projections"):
                changes[key] = tuple(value or ())
            else:
                changes[key] = OPTIONS[key] if value is None else value
        return replace(self, **changes)

    def settled(self) -> TableState:
        """The same table once its statements have run."""
        return replace(self, fresh=frozenset(), is_new=False) if self.fresh or self.is_new else self

    def options(self) -> dict[str, Any]:
        """What a migration has to say to create it."""
        found = {name: self.option(name) for name in OPTIONS if self.option(name) != _as_written(OPTIONS[name])}
        return {**({"db_table": self.given_name} if self.given_name else {}), **found}

    def option(self, name: str) -> Any:
        return _as_written(getattr(self, name))

    def same_option(self, name: str, other: TableState) -> bool:
        return bool(_comparable(getattr(self, name)) == _comparable(getattr(other, name)))

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, TableState):
            return NotImplemented
        # The order of columns says nothing about what is in them.
        return (
            (self.key, self.name, self.db_table, self.columns) == (other.key, other.name, other.db_table, other.columns)
        ) and all(self.same_option(name, other) for name in OPTIONS)

    __hash__ = None  # type: ignore[assignment]

    def with_renamed_column(self, old: str, new: str) -> TableState:
        """The server puts the new name into every expression of the table itself."""
        columns = {(new if name == old else name): column.renamed(old, new) for name, column in self.columns.items()}

        def text(value: str | None) -> str | None:
            return None if value is None else sql.renamed(value, old, new)

        def texts(values: tuple[str, ...] | None) -> tuple[str, ...] | None:
            return None if values is None else tuple(sql.renamed(value, old, new) for value in values)

        return replace(
            self,
            columns=columns,
            order_by=texts(self.order_by),
            primary_key=texts(self.primary_key),
            kept_key=texts(self.kept_key),
            partition_by=text(self.partition_by),
            ttl=text(self.ttl),
            indexes=tuple(index.renamed(old, new) for index in self.indexes),
            projections=tuple(projection.renamed(old, new) for projection in self.projections),
        )


@dataclass(frozen=True)
class ViewState(_Named):
    """A materialized view at one point."""

    app_label: str
    name: str
    to: str
    query: str
    given_name: str | None = None

    @classmethod
    def of(cls, app_label: str, name: str, options: Mapping[str, Any]) -> ViewState:
        unknown = sorted(set(options) - {"db_table", "to", "query"})
        if unknown:
            raise TypeError(f"{name}: a materialized view has no option {', '.join(unknown)}")
        return cls(app_label, name, options["to"], options["query"], options.get("db_table"))

    def settled(self) -> ViewState:
        return self

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ViewState):
            return NotImplemented
        mine, its = ((v.key, v.db_table, v.to, sql.canonical(v.query)) for v in (self, other))
        return mine == its

    __hash__ = None  # type: ignore[assignment]


def _as_written(value: Any) -> Any:
    return list(value) if isinstance(value, tuple) else dict(value) if isinstance(value, dict) else value


def _comparable(value: Any) -> Any:
    if isinstance(value, str):
        return sql.canonical(value)
    if isinstance(value, tuple):
        return tuple(_comparable(item) for item in value)
    if isinstance(value, dict):
        return {key: sql.literal(item) for key, item in value.items()}
    return value


Tables = dict[tuple[str, str], "TableState | ViewState"]


class _AppsAndTables(set):  # type: ignore[type-arg]
    """The set of unmigrated apps, and the ClickHouse tables beside it."""

    tables: Tables
    #: The last migration of ClickHouse tables that led here, and the tables before it.
    made_by: tuple[tuple[str, str], Tables] | None


def tables_of(state: Any) -> Tables:
    """The tables at this point. Not to be changed."""
    tables: Tables = getattr(state.real_apps, "tables", {})
    return tables


def set_tables(state: Any, tables: Tables, made_by: tuple[tuple[str, str], Tables] | None = None) -> None:
    carrier = _AppsAndTables(state.real_apps)
    carrier.tables = tables
    carrier.made_by = made_by
    state.real_apps = carrier


def settled(tables: Tables, but: tuple[str, str] | None = None) -> Tables:
    """The tables after everything so far has run, except for one that goes on changing."""
    return {key: table if key == but else table.settled() for key, table in tables.items()}


class Moment:
    """As much of a ``ProjectState`` as an operation on ClickHouse needs. Copying a whole one takes long."""

    def __init__(self, tables: Tables, project_state: Any = None) -> None:
        self.real_apps: set[str] = set()
        self.project_state = project_state
        set_tables(self, tables)
