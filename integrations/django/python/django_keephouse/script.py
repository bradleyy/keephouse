"""Collects what the operations of one migration do, in the parts in which the engine runs them."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, ClassVar

from django_keephouse import render1, sql
from django_keephouse.state import Tables, TableState, ViewState


@dataclass(frozen=True)
class Code:
    """A function of the user."""

    function: Callable[[Any, Any], None]
    title: str
    idempotent: bool
    tables: Tables


class Script:
    """Stands where Django has its schema editor.

    Changes of one table that follow each other become one change. So a new column can be part of the sorting key, and
    a table is copied once and not three times.
    """

    formats: ClassVar[dict[int, Any]] = {1: render1}

    def __init__(self, number: int) -> None:
        self._render = self.formats[number]
        self.parts: list[list[str] | Code] = []
        self._pending: tuple[TableState | ViewState | None, TableState | ViewState | None] | None = None

    def change(self, before: TableState | ViewState | None, after: TableState | ViewState | None) -> None:
        pending = self._pending
        if pending is not None and before is not None and pending[1] is before and not _comes_again(*pending, after):
            self._pending = (pending[0], after)
        else:
            self._flush()
            self._pending = (before, after)

    def rename(self, old: str, new: str) -> None:
        self.sql(self._render.rename(old, new))

    def rename_column(self, table: str, old: str, new: str) -> None:
        self.sql(self._render.rename_column(table, old, new))

    def sql(self, statements: Sequence[str]) -> None:
        self._flush()
        self._add(statements)

    def python(self, function: Any, title: str, idempotent: bool, tables: Tables) -> None:
        self._flush()
        self.parts.append(Code(function, title, idempotent, tables))

    def close(self) -> Script:
        self._flush()
        return self

    def _flush(self) -> None:
        pending, self._pending = self._pending, None
        if pending is not None:
            self._add(self._render.change(*pending))

    def _add(self, statements: Sequence[str]) -> None:
        texts = [text.strip().removesuffix(";").rstrip() for text in statements]
        texts = [text for text in texts if text]
        last = self.parts[-1] if self.parts else None
        if isinstance(last, list):
            last.extend(texts)
        elif texts:
            self.parts.append(texts)

    def lines(self) -> list[str]:
        """For ``sqlmigrate``."""
        found = []
        for part in self.parts:
            if isinstance(part, Code):
                found.append(f"-- Raw Python operation on ClickHouse: {part.title}")
            else:
                found += [_ended(text) for text in part]
        return found


def _comes_again(
    first: TableState | ViewState | None, now: TableState | ViewState | None, then: TableState | ViewState | None
) -> bool:
    """Whether a column that is gone by now has its name taken by a new one. As one change that would be no change of
    the column at all, and its old values would stay."""
    if not (isinstance(first, TableState) and isinstance(now, TableState) and isinstance(then, TableState)):
        return False
    return any(name not in now.columns and name in then.columns for name in first.columns)


def joined(statements: Sequence[str]) -> str:
    """The text of one part, as the engine reads it."""
    return "\n\n".join(_ended(text) for text in statements)


def _ended(text: str) -> str:
    # A comment at the end would swallow the `;`.
    kinds = [kind for kind, _ in sql.tokens(text)]
    return f"{text}\n;" if kinds[-1:] == ["comment"] else f"{text};"
