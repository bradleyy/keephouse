"""Format 1 of the statements that a migration runs.

FROZEN. A migration that is applied somewhere must keep its statements, because the ledger knows them and because a new
server has to get the same tables as an old one. So nothing here may change what comes out. Something better goes into
``render2.py`` with a number of its own, and only new migrations say ``format = 2``. ``tests/golden`` holds what came
out of the first version, and a test compares.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

from django_keephouse import sql
from django_keephouse.errors import Refused
from django_keephouse.sql import ident, literal
from django_keephouse.state import TableState, ViewState
from django_keephouse.tables import SQL, Column, Index, Projection

#: Engines that hold no rows of their own.
_EMPTY = ("Distributed", "Merge", "Null")


#: Settings that a table keeps from its CREATE. An ALTER of one fails with READONLY_SETTING on some supported version.
_FIXED_SETTINGS = (
    "add_minmax_index_for_block_number_column",
    "add_minmax_index_for_block_offset_column",
    "add_minmax_index_for_numeric_columns",
    "add_minmax_index_for_string_columns",
    "add_minmax_index_for_temporal_columns",
    "allow_tuple_element_aggregation",
    "enable_mixed_granularity_parts",
    "escape_index_filenames",
    "index_granularity",
    "index_granularity_bytes",
    "share_nested_offsets",
    "table_disk",
)


def change(before: TableState | ViewState | None, after: TableState | ViewState | None) -> list[str]:
    """The statements that lead from one to the other. Names of columns are the same in both."""
    if isinstance(before, TableState) and isinstance(after, TableState):
        return rename(before.db_table, after.db_table) + _alter(before, after)
    if isinstance(before, ViewState) and isinstance(after, ViewState) and _is_same_view(before, after):
        return [f"ALTER TABLE {ident(after.db_table)} MODIFY QUERY\n{after.query.strip()}"]
    return _drop(before) + _create(after)


def rename(old: str, new: str) -> list[str]:
    return [] if old == new else [f"RENAME TABLE {ident(old)} TO {ident(new)}"]


def rename_column(table: str, old: str, new: str) -> list[str]:
    return [f"ALTER TABLE {ident(table)} RENAME COLUMN {ident(old)} TO {ident(new)}"]


def _is_same_view(before: ViewState, after: ViewState) -> bool:
    return (before.db_table, before.to) == (after.db_table, after.to)


def _drop(state: TableState | ViewState | None) -> list[str]:
    if state is None:
        return []
    return [f"DROP {'VIEW' if isinstance(state, ViewState) else 'TABLE'} {ident(state.db_table)}"]


def _create(state: TableState | ViewState | None) -> list[str]:
    if state is None:
        return []
    if isinstance(state, ViewState):
        name, to = ident(state.db_table), ident(state.to)
        return [f"CREATE MATERIALIZED VIEW {name} TO {to} AS\n{state.query.strip()}"]
    return [create_table(state)]


def create_table(state: TableState) -> str:
    parts = [_definition(name, column) for name, column in state.columns.items()]
    parts += [_index(index) for index in state.indexes]
    parts += [_projection(projection) for projection in state.projections]
    settings = ", ".join(f"{name} = {literal(value)}" for name, value in sorted(state.settings.items()))
    clauses = [
        ("PARTITION BY", state.partition_by),
        ("PRIMARY KEY", None if state.primary_key is None else _key(state.primary_key)),
        ("ORDER BY", None if state.order_by is None else _key(state.order_by)),
        ("TTL", state.ttl),
        ("SETTINGS", settings),
        ("COMMENT", literal(state.comment) if state.comment else None),
    ]
    body = ",\n    ".join(parts)
    text = f"CREATE TABLE {ident(state.db_table)}\n(\n    {body}\n)\nENGINE = {state.engine}"
    return text + "".join(f"\n{word} {value}" for word, value in clauses if value)


def _key(parts: tuple[str, ...]) -> str:
    return "tuple()" if not parts else parts[0] if len(parts) == 1 else f"({', '.join(parts)})"


def _value(column: Column) -> str:
    if column.value is None:
        return ""
    word, expression = column.value
    return f" {word} {expression}" if expression is not None else f" {word}"


def _definition(name: str, column: Column) -> str:
    text = f"{ident(name)} {column.type}{_value(column)}"
    if column.comment:
        text += f" COMMENT {literal(column.comment)}"
    if column.codec:
        text += f" CODEC({column.codec})"
    if column.ttl:
        text += f" TTL {column.ttl}"
    return text


def _index(index: Index) -> str:
    granularity = "" if index.granularity is None else f" GRANULARITY {index.granularity}"
    return f"INDEX {ident(index.name)} {index.expression} TYPE {index.type}{granularity}"


def _projection(projection: Projection) -> str:
    return f"PROJECTION {ident(projection.name)} ({projection.query})"


def _engine(state: TableState) -> str:
    return state.engine.split("(")[0].strip()


def _same(a: str | None, b: str | None) -> bool:
    return sql.canonical(a or "") == sql.canonical(b or "")


def _keys(state: TableState) -> tuple[list[str], list[str]]:
    order = [sql.canonical(part) for part in state.order_by or ()]
    primary = state.primary_key if state.primary_key is not None else state.kept_key
    return (order if primary is None else [sql.canonical(part) for part in primary]), order


def needs_rebuild(now: TableState, goal: TableState) -> str | None:
    """What no ALTER can change, in words."""
    if not _same(now.engine, goal.engine):
        # Without the arguments, which can hold a password. People read this, and it stands in files.
        old, new = _engine(now), _engine(goal)
        return f"the arguments of {new} change" if old == new else f"the engine changes from {old} to {new}"
    if not _same(now.partition_by, goal.partition_by):
        return "partition_by changes"
    for name in _FIXED_SETTINGS:
        if literal(now.settings.get(name)) != literal(goal.settings.get(name)):
            return f"the setting {name} changes"
    for name, column in goal.columns.items():
        if name in now.columns and _is_key_of_other_type(name, now.columns[name].type, column.type, now):
            return f"{name} is in a key and gets another type"
    (now_primary, now_order), (goal_primary, goal_order) = _keys(now), _keys(goal)
    if goal.primary_key is None:
        # Without a word about it, the primary key may stay shorter than the sorting key.
        fits = goal_order[: len(now_primary)] == now_primary
    else:
        fits = now_primary == goal_primary
    shorter, longer = sorted((now_order, goal_order), key=len)
    if not fits or longer[: len(shorter)] != shorter:
        return "the sorting key changes"
    # The server adds only columns to the key that come in the same statement. Others have rows already.
    added = {sql.plain(part) for part in goal_order[len(now_order) :]}
    if not added <= set(goal.columns):
        return "the sorting key gets an expression"
    if any(name in now.columns and name not in now.fresh for name in added):
        return "the sorting key gets a column that has rows"
    if any(goal.columns[name].value for name in added):
        return "the sorting key gets a column with a default"
    return None


def _is_key_of_other_type(name: str, old: str, new: str, table: TableState) -> bool:
    """The server changes the type of a column in a key only where the stored bytes and their order stay."""
    if _same(old, new) or not _engine(table).endswith("MergeTree"):
        return False
    parts = [*(table.order_by or ()), *sql.parts(table.partition_by or "")]
    if any(name in sql.names(part) and sql.plain(part) != name for part in parts):
        return True
    words = [[word for kind, word in sql.tokens(text) if kind != "space"] for text in (old, new)]
    is_longer_enum = words[0][0] == words[1][0] and words[0][0] in ("Enum", "Enum8", "Enum16")
    is_other_zone = words[0][0] == words[1][0] == "DateTime"
    return name in map(sql.plain, parts) and not is_longer_enum and not is_other_zone


def primary_key_after(now: TableState, goal: TableState) -> tuple[str, ...] | None:
    """What ``kept_key`` is after this change."""
    if goal.primary_key is not None or now.is_new or needs_rebuild(now, goal):
        return None
    before = now.primary_key if now.primary_key is not None else now.kept_key
    before = before if before is not None else now.order_by
    return None if before == goal.order_by else before


def _alter(now: TableState, goal: TableState) -> list[str]:
    if needs_rebuild(now, goal) is None:
        first, last = _reshape(now, goal)
        return first + last
    engines = (_engine(now), _engine(goal))
    if not all(engine.endswith("MergeTree") for engine in engines):
        if any(engine not in _EMPTY for engine in engines):
            raise Refused(
                f"{goal.name}: {needs_rebuild(now, goal)}, and there is no safe way to copy the rows of such a table",
                rule="by-hand",
                fix="Make a new table, or write the statements with RunSQL and state_operations",
            )
        return [create_table(goal).replace("CREATE TABLE", "CREATE OR REPLACE TABLE", 1)]
    # Both tables of a copy have to store the same columns. So new ones come before it, and old ones go after it.
    before = replace(now, columns=_before_copy(now, goal))
    copied = replace(goal, columns=_after_copy(now, goal))
    first, _ = _reshape(now, before)
    text = create_table(replace(copied, engine=_without_path(goal.engine)))
    then, last = _reshape(copied, goal)
    return [*first, f"-- rebuild\n{text}", *then, *last]


def _without_path(engine: str) -> str:
    """The old table stays for a while, so the new one cannot have the same path in Keeper."""
    name, bracket, rest = engine.partition("(")
    if not name.strip().startswith("Replicated") or not bracket:
        return engine
    arguments = sql.parts(rest.rstrip().removesuffix(")"))
    path = arguments[0]
    if not path.startswith("'") or "{uuid}" in path or "{table}" in path:
        return engine
    others = arguments[2:]
    return f"{name.strip()}({', '.join(others)})" if others else name.strip()


def _before_copy(now: TableState, goal: TableState) -> dict[str, Column]:
    columns = {}
    for name, column in goal.columns.items():
        there = now.columns.get(name)
        columns[name] = there if there is not None and (there.is_stored or not column.is_stored) else column
    return {**columns, **_stored_only_in(now, goal)}


def _after_copy(now: TableState, goal: TableState) -> dict[str, Column]:
    columns = {}
    for name, column in goal.columns.items():
        there = now.columns.get(name)
        if there is not None and there.is_stored and not column.is_stored:
            columns[name] = there
        elif there is not None and _loses_null(there, column):
            columns[name] = _with_default(column, _for_null(column, goal))
        else:
            columns[name] = column
    return {**columns, **_stored_only_in(now, goal)}


def _stored_only_in(now: TableState, goal: TableState) -> dict[str, Column]:
    return {name: column for name, column in now.columns.items() if column.is_stored and name not in goal.columns}


def _with_default(column: Column, expression: str) -> Column:
    default = SQL(expression)
    return Column(column.type, default=default, codec=column.codec, ttl=column.ttl, comment=column.comment)


def _takes_null(kind: str) -> bool:
    return kind.startswith(("Nullable(", "LowCardinality(Nullable("))


def _loses_null(now: Column, goal: Column) -> bool:
    return _takes_null(now.type) and not _takes_null(goal.type)


def _of_type(kind: str) -> str:
    return f"defaultValueOfTypeName({literal(kind)})"


def _for_null(column: Column, table: TableState) -> str:
    """What NULL becomes. Not a default that reads other columns or moves: replicas would differ."""
    if column.value is not None and column.value[1]:
        expression = column.value[1]
        if not sql.is_moving(expression) and not sql.names(expression) & set(table.columns):
            return expression
    return _of_type(column.type)


def _is_replaced(now: Column, goal: Column) -> bool:
    """Only a new column can take its place: there is no ALTER, or 26.3 fails on every later mutation."""

    def ephemeral(column: Column) -> bool:
        return column.value is not None and column.value[0] == "EPHEMERAL"

    return (now.is_stored and not goal.is_stored) or ephemeral(now) != ephemeral(goal)


def _statement(table: str, commands: list[str]) -> list[str]:
    if not commands:
        return []
    if len(commands) == 1:
        return [f"ALTER TABLE {table} {commands[0]}"]
    return [f"ALTER TABLE {table}\n    " + ",\n    ".join(commands)]


def _reshape(now: TableState, goal: TableState) -> tuple[list[str], list[str]]:
    """The ALTERs, and those of them that delete columns."""
    table = ident(goal.db_table)
    first: list[str] = []
    last: list[str] = []

    # Statements on their own: a definition that goes and one that comes may have the same name.
    again = projections_made_again(now, goal)
    commands = [f"DROP INDEX {ident(i.name)}" for i in now.indexes if i not in goal.indexes]
    leaving = [p for p in now.projections if p not in goal.projections or p in again]
    commands += [f"DROP PROJECTION {ident(p.name)}" for p in leaving]
    first += _statement(table, commands)

    pairs = {name: (now.columns[name], column) for name, column in goal.columns.items() if name in now.columns}
    replaced = {name: pair for name, pair in pairs.items() if _is_replaced(*pair)}
    pairs = {name: pair for name, pair in pairs.items() if name not in replaced and pair[0] != pair[1]}
    # ClickHouse 26.8 forgets a REMOVE when the same ALTER changes the column in another way.
    first += _statement(table, [command for name, pair in pairs.items() for command in _removals(name, *pair)])

    is_filled = _engine(now).endswith("MergeTree")
    moving = {
        name
        for name, column in goal.columns.items()
        if column.is_stored
        and column.value
        and sql.is_moving(column.value[1] or "")
        and (name not in now.columns or not now.columns[name].is_stored)
    }

    def new(name: str) -> str:
        column = goal.columns[name]
        if name in moving and not is_filled:
            # No statement stores such a default in old rows of this engine. So it comes later, for new rows only.
            column = Column(column.type, codec=column.codec, ttl=column.ttl, comment=column.comment)
        return _definition(name, column)

    order = list(now.columns)
    for name, (old, _) in replaced.items():
        place = order.index(name)
        after = f"AFTER {ident(order[place - 1])}" if place else "FIRST"
        statements = [f"ALTER TABLE {table} DROP COLUMN {ident(name)}"]
        statements.append(f"ALTER TABLE {table} ADD COLUMN {new(name)} {after}")
        # Views may still read what is stored. Nothing reads the others.
        (last if old.is_stored else first).extend(statements)

    commands = _added(now, goal, new)
    then: list[str] = []
    if not is_filled:
        then += [f"MODIFY COLUMN {ident(name)}{_value(goal.columns[name])}" for name in goal.columns if name in moving]
    for name, (old, column) in pairs.items():
        commands += _modified(name, old, column, goal)
        if _loses_null(old, column):
            if column.value is None:
                then.append(f"MODIFY COLUMN {ident(name)} REMOVE DEFAULT")
            elif column.value[1] != _for_null(column, goal):
                then.append(f"MODIFY COLUMN {ident(name)}{_value(column)}")
        if column.codec and _becomes_stored(old, column):
            # ClickHouse 26.3 takes no codec as long as the column is an alias.
            then.append(f"MODIFY COLUMN {ident(name)} CODEC({column.codec})")
    if not now.same_option("order_by", goal):
        commands.append(f"MODIFY ORDER BY {_key(goal.order_by or ())}")
    if now.ttl and not goal.ttl:
        commands.append("REMOVE TTL")
    elif goal.ttl and not _same(now.ttl, goal.ttl):
        commands.append(f"MODIFY TTL {goal.ttl}")
    main = _statement(table, commands)
    has_new_ttl = (goal.ttl and not _same(now.ttl, goal.ttl)) or any(
        column.ttl and not _same(old.ttl, column.ttl) for old, column in pairs.values()
    )
    if main and has_new_ttl and _hangs_on_a_ttl(goal):
        main = [f"{main[0]}\nSETTINGS materialize_ttl_after_modify = 0"]
    first += main
    first += _statement(table, then)
    if is_filled:
        # The default has another value each time. This stores one for each row that is there.
        first += [f"ALTER TABLE {table} MATERIALIZE COLUMN {ident(name)}" for name in goal.columns if name in moving]

    # Settings and comments go to each host by themselves, so they share no statement with the rest.
    changed = {k: v for k, v in sorted(goal.settings.items()) if literal(now.settings.get(k)) != literal(v)}
    if changed:
        text = ", ".join(f"{name} = {literal(value)}" for name, value in changed.items())
        first += _statement(table, [f"MODIFY SETTING {text}"])
    gone = [name for name in sorted(now.settings) if name not in goal.settings]
    if gone:
        first += _statement(table, [f"RESET SETTING {', '.join(gone)}"])
    if now.comment != goal.comment:
        first += _statement(table, [f"MODIFY COMMENT {literal(goal.comment)}"])

    commands = [f"ADD {_index(index)}" for index in goal.indexes if index not in now.indexes]
    commands += [f"ADD {_projection(p)}" for p in goal.projections if p not in now.projections or p in again]
    first += _statement(table, commands)

    gone_columns = _users_first({name: column for name, column in now.columns.items() if name not in goal.columns})
    last += _statement(table, [f"DROP COLUMN {ident(name)}" for name in gone_columns])
    return first, last


def projections_made_again(now: TableState, goal: TableState) -> list[Projection]:
    """Projections that read a column which gets another type. The server refuses that change as long as they exist."""
    changed = {
        name
        for name, column in goal.columns.items()
        if name in now.columns
        and (_is_replaced(now.columns[name], column) or not _same(now.columns[name].type, column.type))
    }

    def reads(projection: Projection) -> bool:
        return bool(changed) and (
            ("other", "*") in sql.tokens(projection.query) or bool(changed & sql.names(projection.query))
        )

    return [projection for projection in goal.projections if projection in now.projections and reads(projection)]


def _users_first(columns: dict[str, Column]) -> list[str]:
    """The server drops a column only after those whose expressions use it."""
    left, found = dict(columns), []
    while left:
        free = [n for n in left if not any(user != n and column.reads(n) for user, column in left.items())]
        found.append((free or list(left))[0])
        del left[found[-1]]
    return found


def _added(now: TableState, goal: TableState, definition: Callable[[str], str]) -> list[str]:
    there = list(now.columns)
    commands = []
    before: str | None = None
    for name in goal.columns:
        if name not in there:
            if before is None:
                index, place = 0, " FIRST"
            elif there and there[-1] == before:
                index, place = len(there), ""
            else:
                index, place = there.index(before) + 1, f" AFTER {ident(before)}"
            there.insert(index, name)
            commands.append(f"ADD COLUMN {definition(name)}{place}")
        before = name
    return commands


def _removals(name: str, now: Column, goal: Column) -> list[str]:
    """The properties that go. The default comes first, because a new type may not fit it."""
    gone = [
        now.value[0] if now.value and not goal.value else None,
        "COMMENT" if now.comment and not goal.comment else None,
        "CODEC" if now.codec and not goal.codec else None,
        "TTL" if now.ttl and not goal.ttl else None,
    ]
    return [f"MODIFY COLUMN {ident(name)} REMOVE {word}" for word in gone if word]


def _becomes_stored(now: Column, goal: Column) -> bool:
    return not now.is_stored and goal.is_stored and goal.value is not None


def _modified(name: str, now: Column, goal: Column, table: TableState) -> list[str]:
    text = ""
    has_new_type = not _same(now.type, goal.type)
    if has_new_type:
        text += f" {goal.type}"
    has_new_value = (now.value and now.value[0]) != (goal.value and goal.value[0]) or not _same(
        now.value and now.value[1], goal.value and goal.value[1]
    )
    if _loses_null(now, goal) and (goal.value is None or goal.value[1] != _for_null(goal, table)):
        # The next statement has the real default.
        text += f" DEFAULT {_for_null(goal, table)}"
    elif goal.value is not None and (has_new_type or has_new_value):
        text += _value(goal)
    if goal.comment and now.comment != goal.comment:
        text += f" COMMENT {literal(goal.comment)}"
    if goal.codec and not _same(now.codec, goal.codec) and not _becomes_stored(now, goal):
        text += f" CODEC({goal.codec})"
    if goal.ttl and not _same(now.ttl, goal.ttl):
        text += f" TTL {goal.ttl}"
    return [f"MODIFY COLUMN {ident(name)}{text}"] if text else []


def _hangs_on_a_ttl(table: TableState) -> bool:
    """A new TTL starts a mutation that computes the default of each column with a TTL.

    It reads the columns for that only if rows can go too. Without them it fails again and again.
    """
    if any(deletes(part) for part in sql.parts(table.ttl or "") if part):
        return False
    return any(
        column.ttl and column.value and sql.names(column.value[1] or "") & set(table.columns)
        for column in table.columns.values()
    )


def deletes(part: str) -> bool:
    """Whether one part of a TTL deletes, and does not only move or compress."""
    words = f" {sql.canonical(part).upper()} "
    return not any(f" {word} " in words for word in ("TO DISK", "TO VOLUME", "RECOMPRESS"))
