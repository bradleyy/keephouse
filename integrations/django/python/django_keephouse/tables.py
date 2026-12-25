"""ClickHouse tables, declared in ``models.py`` like Django models.

::

    from django_keephouse import tables
    from django_keephouse.tables import SQL, Column


    class PageView(tables.Table):
        at = Column("DateTime64(3, 'UTC')", default=SQL("now64(3)"))
        path = Column("String")

        class Meta:
            engine = "MergeTree"
            order_by = ["path", "at"]

A table is no model: it has no manager and no queryset, and Django's relational databases never see it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, ClassVar

from django.apps import apps

from django_keephouse import sql
from django_keephouse.state import OPTIONS, TableState, ViewState

_NOT_GIVEN: Any = object()


class SQL:
    """An expression in ClickHouse's SQL, where a plain Python value would be taken for that value."""

    def __init__(self, expression: str) -> None:
        self.expression = expression

    def deconstruct(self) -> tuple[str, list[Any], dict[str, Any]]:
        return "django_keephouse.tables.SQL", [self.expression], {}

    def __eq__(self, other: object) -> bool:
        return isinstance(other, SQL) and sql.canonical(self.expression) == sql.canonical(other.expression)

    def __hash__(self) -> int:
        return hash(sql.canonical(self.expression))

    def __repr__(self) -> str:
        return f"SQL({self.expression!r})"


class _Part:
    """Something that a migration file writes down as it was made."""

    name: str

    def __new__(cls, *args: Any, **kwargs: Any) -> Any:
        self = super().__new__(cls)
        self._made_of = (args, kwargs)
        return self

    _made_of: tuple[tuple[Any, ...], dict[str, Any]]

    def deconstruct(self) -> tuple[str, list[Any], dict[str, Any]]:
        args, kwargs = self._made_of
        return f"django_keephouse.tables.{type(self).__name__}", list(args), dict(kwargs)

    def _key(self) -> tuple[Any, ...]:
        raise NotImplementedError

    def __eq__(self, other: object) -> bool:
        return type(other) is type(self) and self._key() == other._key()

    def __hash__(self) -> int:
        return hash(self._key())

    def __getnewargs_ex__(self) -> tuple[tuple[Any, ...], dict[str, Any]]:
        return self._made_of

    def __repr__(self) -> str:
        args, kwargs = self._made_of
        shown = [repr(arg) for arg in args] + [f"{name}={value!r}" for name, value in kwargs.items()]
        return f"{type(self).__name__}({', '.join(shown)})"


class Column(_Part):
    """A column.

    ``type`` is ClickHouse's own, such as ``"LowCardinality(String)"``. ``default`` is a Python value, or an
    expression as ``SQL("now()")``. ``materialized``, ``alias``, ``codec`` and ``ttl`` are always SQL.
    ``ephemeral`` is ``True``, or like ``default``.
    """

    def __init__(
        self,
        type: str,  # noqa: A002
        *,
        default: Any = _NOT_GIVEN,
        materialized: str | SQL | None = None,
        alias: str | SQL | None = None,
        ephemeral: Any = _NOT_GIVEN,
        codec: str | None = None,
        ttl: str | None = None,
        comment: str = "",
    ) -> None:
        self.type = type
        self.codec = codec
        self.ttl = ttl
        self.comment = comment
        given: list[tuple[str, str | None]] = []
        if default is not _NOT_GIVEN:
            given.append(("DEFAULT", _expression(default)))
        if materialized is not None:
            given.append(("MATERIALIZED", _sql(materialized)))
        if alias is not None:
            given.append(("ALIAS", _sql(alias)))
        if ephemeral is not _NOT_GIVEN and ephemeral is not False:
            given.append(("EPHEMERAL", None if ephemeral is True else _expression(ephemeral)))
        if len(given) > 1:
            raise TypeError("a column has only one of default, materialized, alias and ephemeral")
        #: ``("DEFAULT", "now()")``, or ``None``.
        self.value: tuple[str, str | None] | None = given[0] if given else None

    @property
    def is_stored(self) -> bool:
        return self.value is None or self.value[0] in ("DEFAULT", "MATERIALIZED")

    def expressions(self) -> list[str]:
        """The texts in which other columns can be."""
        value = self.value[1] if self.value else None
        return [text for text in (value, self.ttl) if text]

    def reads(self, name: str) -> bool:
        return any(name in sql.names(text) for text in self.expressions())

    def renamed(self, old: str, new: str) -> Column:
        """The same column after another one has a new name."""
        if not self.reads(old):
            return self
        args, kwargs = self._made_of
        changed = dict(kwargs)
        for key in ("default", "materialized", "alias", "ephemeral", "ttl"):
            value = changed.get(key)
            if isinstance(value, SQL):
                changed[key] = SQL(sql.renamed(value.expression, old, new))
            elif isinstance(value, str) and key not in ("default", "ephemeral"):
                changed[key] = sql.renamed(value, old, new)
        return Column(*args, **changed)

    def _key(self) -> tuple[Any, ...]:
        value = self.value and (self.value[0], sql.canonical(self.value[1] or ""))
        texts = [sql.canonical(text or "") for text in (self.type, self.codec, self.ttl)]
        return (*texts, value, self.comment)


class Index(_Part):
    """A data skipping index, such as ``Index("by_sku", "sku", "bloom_filter", granularity=4)``."""

    def __init__(self, name: str, expression: str, type: str, granularity: int | None = None) -> None:  # noqa: A002
        self.name = name
        self.expression = expression
        self.type = type
        self.granularity = granularity

    def renamed(self, old: str, new: str) -> Index:
        """The same index after a column has a new name."""
        return Index(self.name, sql.renamed(self.expression, old, new), self.type, self.granularity)

    def _key(self) -> tuple[Any, ...]:
        return self.name, sql.canonical(self.expression), sql.canonical(self.type), self.granularity


class Projection(_Part):
    """A projection, such as ``Projection("by_day", "SELECT toDate(at), count() GROUP BY toDate(at)")``."""

    def __init__(self, name: str, query: str) -> None:
        self.name = name
        self.query = query

    def renamed(self, old: str, new: str) -> Projection:
        """The same projection after a column has a new name."""
        return Projection(self.name, sql.renamed(self.query, old, new))

    def _key(self) -> tuple[Any, ...]:
        return self.name, sql.canonical(self.query)


def _expression(value: Any) -> str:
    return value.expression if isinstance(value, SQL) else sql.literal(value)


def _sql(value: str | SQL) -> str:
    return value.expression if isinstance(value, SQL) else value


#: What is declared, by app and lower-case name, in the order of the declarations.
registry: dict[tuple[str, str], type[Table] | type[MaterializedView]] = {}


class _Declared(type):
    """Reads the class body, as Django does for a model."""

    db_table: str
    app_label: str
    _columns: dict[str, Column]
    _meta: dict[str, Any]
    #: Only abstract classes have it.
    Meta: Any

    allowed: ClassVar[frozenset[str]]

    def __new__(mcs, name: str, bases: tuple[type, ...], body: dict[str, Any], **kwargs: Any) -> Any:
        parents = [base for base in bases if isinstance(base, _Declared)]
        if not parents:
            return super().__new__(mcs, name, bases, body, **kwargs)
        given = body.pop("Meta", None)
        # As with models: a class without a Meta has that of the abstract class that it comes from.
        meta = given or next((parent.Meta for parent in parents if "Meta" in parent.__dict__), None)
        columns: dict[str, Column] = {}
        for parent in reversed(parents):
            columns.update(getattr(parent, "_columns", {}))
        for key, value in list(body.items()):
            if isinstance(value, Column):
                columns[key] = body.pop(key)
        cls: Any = super().__new__(mcs, name, bases, body, **kwargs)
        options = {key: getattr(meta, key) for key in dir(meta) if not key.startswith("_")} if meta else {}
        if given is None or "abstract" not in given.__dict__:
            # Only the class that says it itself is abstract.
            options.pop("abstract", None)
        unknown = sorted(set(options) - cls._allowed)
        if unknown:
            raise TypeError(f"'class Meta' of {name} has what a ClickHouse table does not know: {', '.join(unknown)}")
        cls._columns = columns
        cls._meta = options
        if options.pop("abstract", False):
            # So that a class which comes from this one can say `class Meta(Base.Meta)`.
            cls.Meta = given
            return cls

        cls.app_label = options.pop("app_label", None) or _app_label(cls)
        table = options.pop("db_table", None)
        cls._given_name = table
        cls.db_table = table or f"{cls.app_label}_{name.lower()}"
        place = (cls.app_label, name.lower())
        there = registry.get(place)
        if there is not None and (there.__module__, there.__qualname__) != (cls.__module__, cls.__qualname__):
            raise RuntimeError(f"There are two ClickHouse tables {name} in the app {cls.app_label}: {there} and {cls}")
        registry[place] = cls
        return cls

    def __str__(cls) -> str:
        # So that a query can say f"SELECT ... FROM {PageView}".
        return sql.ident(cls.db_table) if "db_table" in cls.__dict__ else super().__str__()


def _app_label(cls: type) -> str:
    config = apps.get_containing_app_config(cls.__module__)
    if config is None:
        raise RuntimeError(f"{cls.__module__}.{cls.__name__} is in no installed app. Give it an app_label in its Meta")
    return config.label


class Table(metaclass=_Declared):
    """Base of all ClickHouse tables.

    ``class Meta`` takes ``engine``, ``order_by``, ``primary_key``, ``partition_by``, ``ttl``, ``settings``,
    ``indexes``, ``projections``, ``comment``, ``db_table``, ``app_label`` and ``abstract``. With ``model`` and
    ``fields`` (or ``exclude``), columns are taken over from a Django model.
    """

    _allowed = frozenset(OPTIONS) | {"db_table", "app_label", "abstract", "model", "fields", "exclude"}

    db_table: ClassVar[str]
    app_label: ClassVar[str]
    _columns: ClassVar[dict[str, Column]]
    _meta: ClassVar[dict[str, Any]]
    _given_name: ClassVar[str | None]

    @classmethod
    def state(cls) -> TableState:
        """The table as a migration sees it."""
        options = {key: value for key, value in cls._meta.items() if key in OPTIONS}
        if "engine" not in options:
            raise TypeError(f"{cls.__name__} needs an engine in its Meta, such as engine = 'MergeTree'")
        columns = {**_taken_over(cls.__name__, cls._meta, cls._columns), **cls._columns}
        return TableState.of(cls.app_label, cls.__name__, columns.items(), {"db_table": cls._given_name, **options})


class MaterializedView(metaclass=_Declared):
    """A materialized view, which writes into another table.

    ``class Meta`` takes ``to``, the table that gets the rows, and ``query``. Also ``db_table``, ``app_label`` and
    ``abstract``.
    """

    _allowed = frozenset({"to", "query", "db_table", "app_label", "abstract"})

    db_table: ClassVar[str]
    app_label: ClassVar[str]
    _meta: ClassVar[dict[str, Any]]
    _given_name: ClassVar[str | None]

    @classmethod
    def state(cls) -> ViewState:
        """The view as a migration sees it."""
        missing = [key for key in ("to", "query") if key not in cls._meta]
        if missing:
            raise TypeError(f"{cls.__name__} needs {' and '.join(missing)} in its Meta")
        to = cls._meta["to"]
        to = to if isinstance(to, str) else to.db_table
        options = {"db_table": cls._given_name, "to": to, "query": cls._meta["query"]}
        return ViewState.of(cls.app_label, cls.__name__, options)


def _taken_over(name: str, meta: Mapping[str, Any], own: Iterable[str]) -> dict[str, Column]:
    """The columns of the model in ``Meta``."""
    from django_keephouse import types

    model = meta.get("model")
    if model is None:
        if "fields" in meta or "exclude" in meta:
            raise TypeError(f"{name} has fields or exclude in its Meta, but no model")
        return {}
    if ("fields" in meta) == ("exclude" in meta):
        raise TypeError(f"{name} takes over columns of a model and needs either fields or exclude, or fields='__all__'")
    if isinstance(model, str):
        model = apps.get_model(model)
    # A column that the table declares itself keeps its place among the others.
    skip = set(meta.get("exclude", ()))
    fields = {field.attname: field for field in model._meta.concrete_fields}
    by_name = {field.name: field for field in model._meta.concrete_fields}
    wanted = meta.get("fields", "__all__")
    unknown = [n for n in [*skip, *([] if wanted == "__all__" else wanted)] if n not in fields and n not in by_name]
    if unknown:
        raise TypeError(f"{name}: {model.__name__} has no field {', '.join(sorted(unknown))}")
    if wanted == "__all__":
        chosen = [f for f in fields.values() if f.name not in skip and f.attname not in skip]
    else:
        chosen = [by_name.get(n) or fields[n] for n in wanted]
    declared = set(own)
    return {
        field.attname: Column("String") if field.attname in declared else Column(types.of(field)) for field in chosen
    }


def declared() -> dict[tuple[str, str], TableState | ViewState]:
    """Every table and view of the project, as migrations see them."""
    return {key: cls.state() for key, cls in registry.items()}
