"""System checks. None of them asks a server."""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from typing import Any

from django.core.checks import CheckMessage, Error, Warning  # noqa: A004
from django.core.exceptions import ImproperlyConfigured
from django.db import connections
from django.db.migrations.exceptions import BadMigrationError
from django.db.migrations.loader import MigrationLoader

from django_keephouse import conf, sql, tables
from django_keephouse.migrations import is_ours, problems
from django_keephouse.state import TableState, ViewState


def _migrations() -> list[Any]:
    loader = MigrationLoader(None, load=False)
    try:
        loader.load_disk()
    except (BadMigrationError, ImportError):
        # Django says that better itself.
        return []
    return list(loader.disk_migrations.values())


def check_settings(app_configs: Any, **kwargs: Any) -> Sequence[CheckMessage]:
    """The setting is there if the project uses it, and has the right form."""
    if not conf.is_configured() and not tables.registry and not any(map(is_ours, _migrations())):
        return []
    try:
        conf._read()
    except ImproperlyConfigured as error:
        return [Error(str(error), id="keephouse.E001")]
    if conf.alias() not in connections:
        hint = f"DATABASES has {', '.join(sorted(connections))}"
        message = f"KEEPHOUSE['DJANGO_DATABASE'] is {conf.alias()!r}, and there is no such database"
        return [Error(message, hint=hint, id="keephouse.E002")]
    return []


def check_migrations(app_configs: Any, **kwargs: Any) -> Sequence[CheckMessage]:
    """No migration mixes ClickHouse with the relational database, or runs it in a transaction."""
    found = [problem for migration in _migrations() for problem in problems(migration)]
    return [Error(problem, id="keephouse.E003") for problem in found]


def check_commands(app_configs: Any, **kwargs: Any) -> Sequence[CheckMessage]:
    """The commands of this app are the ones that run."""
    from django.core.management import get_commands, load_command_class

    from django_keephouse.management import COMMANDS, KeephouseCommand

    found: list[CheckMessage] = []
    for name in COMMANDS:
        app = get_commands()[name]
        command = load_command_class(app, name) if isinstance(app, str) else app
        if not isinstance(command, KeephouseCommand):
            message = f"`manage.py {name}` comes from {app} and knows nothing of ClickHouse tables"
            hint = f"Put 'django_keephouse' above {app!r} in INSTALLED_APPS. Its command goes on doing its part"
            found.append(Error(message, hint=hint, id="keephouse.E004"))
    return found


def check_tables(app_configs: Any, **kwargs: Any) -> Sequence[CheckMessage]:
    """The declared tables make sense, as far as that can be seen without a server."""
    found: list[CheckMessage] = []
    names: dict[str, Any] = {}
    for cls in tables.registry.values():
        try:
            state = cls.state()
        except (TypeError, LookupError) as error:
            found.append(Error(str(error), obj=cls, id="keephouse.E005"))
            continue
        if state.db_table in names:
            message = f"{cls.__name__} and {names[state.db_table].__name__} have the same db_table {state.db_table}"
            found.append(Error(message, obj=cls, id="keephouse.E006"))
        names[state.db_table] = cls
        wrong = _table(state) if isinstance(state, TableState) else _view(state)
        found += [Error(f"{cls.__name__}: {text}", obj=cls, id="keephouse.E005") for text in wrong]
    return found


def _view(view: ViewState) -> list[str]:
    problem = sql.problem(view.query, many=True)
    return [f"query: {problem}"] if problem else []


def _table(table: TableState) -> list[str]:
    found = []

    def look(what: str, text: str | None, many: bool = False) -> None:
        problem = None if text is None else sql.problem(text, many=many)
        if problem:
            found.append(f"{what}: {problem}")

    look("engine", table.engine)
    engine = table.engine.split("(")[0].strip()
    if not re.fullmatch(r"\w+", engine):
        found.append("engine is only the engine, such as ReplacingMergeTree(version). Keys have options of their own")
    if engine.endswith("MergeTree") and table.order_by is None:
        found.append(f"{engine} needs order_by. An empty list stands for no order")
    if not table.columns:
        found.append("it has no columns")
    for key in ("order_by", "primary_key"):
        for part in getattr(table, key) or ():
            look(key, part)
            if sql.plain(part) == part and re.fullmatch(r"[^\W\d]\w*", part) and part not in table.columns:
                found.append(f"{key} names {part}, which is no column")
    for name, value in table.settings.items():
        if not re.fullmatch(r"[^\W\d]\w*", name) or not isinstance(value, (str, int, float)):
            found.append(f"settings has {name!r}: {value!r}, which is not a name with a text, a number or a bool")
    look("partition_by", table.partition_by)
    look("ttl", table.ttl, many=True)
    for name, column in table.columns.items():
        look(f"the type of {name}", column.type)
        look(f"the codec of {name}", column.codec, many=True)
        for text in column.expressions():
            look(name, text)
    for part in (*table.indexes, *table.projections):
        look(part.name, getattr(part, "expression", None))
        look(part.name, getattr(part, "query", None), many=True)
    for option in ("indexes", "projections"):
        parts = [part.name for part in getattr(table, option)]
        found += [f"{option} has {name} twice" for name in sorted({n for n in parts if parts.count(n) > 1})]
    return found


#: How many arguments an engine has when a password or a secret key is one of them, instead of a named collection.
_WITH_SECRET = {"MongoDB": 5, "MySQL": 5, "PostgreSQL": 5, "Redis": 3, "AzureBlobStorage": 5, "AzureQueue": 5}
_BUCKETS = ("S3", "S3Queue", "GCS", "OSS", "COSN", "DeltaLake", "Hudi", "Iceberg", "IcebergS3")


def _shows_secret(table: TableState) -> bool:
    """Whether the engine or its settings have a password in them, as far as that can be seen."""
    name, _, rest = table.engine.partition("(")
    name = name.strip()
    arguments = [part.strip() for part in sql.parts(rest.rstrip().removesuffix(")"))] if rest else []
    if any(re.search(r"password|secret|token", key) and value for key, value in table.settings.items()):
        return True
    if any(re.match(r"\w*(password|secret|account_key)\w*\s*=", argument) for argument in arguments):
        return True
    if not arguments or not arguments[0].startswith("'"):
        # The name of a named collection comes first.
        return False
    if re.search(r"://[^/@']*:[^/@']+@|AccountKey=", arguments[0]):
        return True
    if name in _BUCKETS:
        # A key and its secret come as two texts after the address. The other form has the format there.
        return len(arguments) >= 3 and "NOSIGN" not in arguments and _is_key(arguments[1])
    return len(arguments) >= _WITH_SECRET.get(name, 1000)


def _is_key(argument: str) -> bool:
    text = argument.strip("'")
    return argument.startswith("'") and len(text) >= 16 and re.fullmatch(r"[A-Z0-9]+", text) is not None


def check_secrets(app_configs: Any, **kwargs: Any) -> Sequence[CheckMessage]:
    """No declared table has a password in it, because migrations write down what is declared."""
    found: list[CheckMessage] = []
    for cls in tables.registry.values():
        try:
            state = cls.state()
        except (TypeError, LookupError):
            continue
        if isinstance(state, TableState) and _shows_secret(state):
            message = f"{cls.__name__}: the engine has a password or a key in it, which makemigrations writes down"
            hint = (
                "Put it into a named collection on the servers, and name that: "
                "engine = \"PostgreSQL(shop_database, table = 'orders')\""
            )
            found.append(Warning(message, hint=hint, obj=cls, id="keephouse.W002"))
    return found


def check_unmigrated(app_configs: Any, **kwargs: Any) -> Sequence[CheckMessage]:
    """An app with tables has migrations, because nothing else creates them."""
    if not tables.registry:
        return []
    loader = MigrationLoader(None, load=False)
    try:
        loader.load_disk()
    except (BadMigrationError, ImportError):
        return []
    apps = sorted({app for app, _ in tables.registry} & loader.unmigrated_apps)
    return [
        Warning(
            f"The app {app} has ClickHouse tables and no migrations, so nothing creates the tables",
            hint=f"Run `manage.py makemigrations {app}`",
            id="keephouse.W001",
        )
        for app in apps
    ]


ALL: list[Callable[..., Sequence[CheckMessage]]] = [
    check_settings,
    check_migrations,
    check_commands,
    check_tables,
    check_secrets,
    check_unmigrated,
]
