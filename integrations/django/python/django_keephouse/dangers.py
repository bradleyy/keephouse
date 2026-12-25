"""What a change does to data that is there, in words for people. No statement depends on it."""

from __future__ import annotations

import re

from django_keephouse import render1, sql
from django_keephouse.sql import ident
from django_keephouse.state import TableState, ViewState
from django_keephouse.tables import Column

_KEEPS_ALL = ("MergeTree", "ReplicatedMergeTree")


def of(before: TableState | ViewState | None, after: TableState | ViewState | None) -> list[str]:
    """What is deleted or written again on the way from one to the other."""
    if isinstance(before, ViewState):
        stays = isinstance(after, ViewState) and (before.db_table, before.to) == (after.db_table, after.to)
        return [] if stays else [f"From then on {ident(before.db_table)} writes no new rows into {ident(before.to)}."]
    if not isinstance(before, TableState) or before.is_new or not _holds_rows(before):
        return []
    table = ident(before.db_table)
    if not isinstance(after, TableState):
        return [f"Deletes every row of {table}."]
    found = []
    there = {name: column for name, column in before.columns.items() if name not in before.fresh}
    gone = [name for name, column in there.items() if column.is_stored and not _stays(after.columns.get(name))]
    if gone:
        found.append(f"Deletes the values of {_names(gone)}.")
    reason = render1.needs_rebuild(before, after)
    if reason:
        found.append(f"Writes every row of {table} again, because {reason}.")
    if _merges_more(before, after):
        found.append("Deletes rows: those with the same sorting key become one.")
    for name, column in after.columns.items():
        old = there.get(name)
        if old is not None and old.is_stored and column.is_stored:
            found += _of_column(name, old, column)
        elif column.is_stored and column.value and sql.is_moving(column.value[1] or ""):
            found.append(f"Writes a value of {ident(name)} into every row that is there.")
    again = [] if reason else render1.projections_made_again(before, after)
    if again:
        names = _names([projection.name for projection in again])
        found.append(f"Drops {names} and adds it again for new rows, because a column of it gets another type.")
    if _expires_more(before.ttl, after.ttl):
        found.append("Deletes every row for which the new TTL has run out.")
    return found


def _names(names: list[str]) -> str:
    return ", ".join(ident(name) for name in names)


def _holds_rows(table: TableState) -> bool:
    return table.engine.split("(")[0].strip() not in ("Distributed", "Merge", "Null")


def _stays(column: Column | None) -> bool:
    return column is not None and column.is_stored


def _merges_more(before: TableState, after: TableState) -> bool:
    old, new = (table.engine.split("(")[0].strip() for table in (before, after))
    if not new.endswith("MergeTree") or new in _KEEPS_ALL:
        return False
    keys = [{sql.canonical(part) for part in table.order_by or ()} for table in (before, after)]
    return old in _KEEPS_ALL or not keys[0] <= keys[1]


def _of_column(name: str, before: Column, after: Column) -> list[str]:
    found = []
    if sql.canonical(before.type) != sql.canonical(after.type):
        found.append(f"Writes {ident(name)} again in every row.")
        old, new = _bare(before.type), _bare(after.type)
        if "Nullable(" in before.type and "Nullable(" not in after.type:
            found.append(f"NULL in {ident(name)} becomes the default.")
        if not _keeps_values(old, new):
            found.append(f"Values of {ident(name)} that {after.type} cannot hold are lost, or stop the migration.")
    if _expires_more(before.ttl, after.ttl):
        found.append(f"Deletes the values of {ident(name)} for which the new TTL has run out.")
    return found


def _bare(kind: str) -> str:
    kind = sql.canonical(kind).replace(" ", "")
    while match := re.fullmatch(r"(?:Nullable|LowCardinality)\((.*)\)", kind):
        kind = match[1]
    return kind


def _keeps_values(old: str, new: str) -> bool:
    if old == new or new == "String":
        return True
    ints = re.compile(r"(U?)Int(\d+)")
    a, b = ints.fullmatch(old), ints.fullmatch(new)
    if a and b:
        return (int(b[2]) > int(a[2]) and (b[1] == a[1] or a[1] == "U")) or (b[1] == a[1] and b[2] == a[2])
    if (old, new) in (("Float32", "Float64"), ("Date", "Date32"), ("Bool", "UInt8")):
        return True
    decimals = re.compile(r"Decimal\((\d+),(\d+)\)")
    a, b = decimals.fullmatch(old), decimals.fullmatch(new)
    if a and b:
        scale = int(b[2]) - int(a[2])
        return scale >= 0 and int(b[1]) - int(a[1]) >= scale
    return False


def _expires_more(before: str | None, after: str | None) -> bool:
    """A new or another TTL may delete more. Only the same one, or none, surely does not."""

    def rules(ttl: str | None) -> set[str]:
        return {sql.canonical(part) for part in sql.parts(ttl or "") if part and render1.deletes(part)}

    return not rules(after) <= rules(before)
