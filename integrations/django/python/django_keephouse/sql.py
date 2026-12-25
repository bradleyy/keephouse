"""ClickHouse SQL as text: how to quote it, and how to find names in it."""

from __future__ import annotations

import datetime
import decimal
import enum
import itertools
import math
import re
import uuid
from collections.abc import Iterator
from typing import Any

_TOKEN = re.compile(
    r"""
    (?P<space>\s+)
  | (?P<comment>--[^\n]*|/\*.*?\*/)
  | (?P<string>'(?:[^'\\]|\\.|'')*')
  | (?P<quoted>`(?:[^`\\]|\\.|``)*`|"(?:[^"\\]|\\.|"")*")
  | (?P<word>[^\W\d]\w*)
  | (?P<number>\d[\w.]*)
  | (?P<other>.)
    """,
    re.VERBOSE | re.DOTALL,
)

_CLOSES = {"(": ")", "[": "]", "{": "}"}


def ident(name: str) -> str:
    """A name in the form in which it can stand in a statement."""
    return "`" + name.replace("\\", "\\\\").replace("`", "\\`") + "`"


def text(value: str) -> str:
    """A string literal."""
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def literal(value: Any) -> str:
    """A Python value as ClickHouse writes it."""
    if isinstance(value, enum.Enum):
        value = value.value
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return text(str(value))
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float) and math.isfinite(value):
        return repr(value)
    if isinstance(value, datetime.datetime) and value.tzinfo is None:
        return text(value.isoformat(sep=" "))
    if isinstance(value, (decimal.Decimal, uuid.UUID)) or type(value) is datetime.date:
        return text(str(value))
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(literal(item) for item in value) + "]"
    if callable(value):
        raise TypeError(f'{value!r} would run in Python. ClickHouse computes defaults itself, as in SQL("now()")')
    raise TypeError(f'{value!r} has no plain form in ClickHouse. Write the expression, as in SQL("...")')


def tokens(sql: str) -> Iterator[tuple[str, str]]:
    """The kind and the text of everything in it."""
    for match in _TOKEN.finditer(sql):
        yield str(match.lastgroup), match.group()


def plain(name: str) -> str:
    """The name without its quotes."""
    if name[:1] not in ("`", '"'):
        return name
    quote = name[0]
    return re.sub(r"\\(.)", r"\1", name[1:-1].replace(quote * 2, quote))


def names(sql: str) -> set[str]:
    """Every word that may be the name of a column or a table."""
    return {plain(word) for word, _, _ in _names(list(tokens(sql)))}


def _names(found: list[tuple[str, str]]) -> Iterator[tuple[str, int, bool]]:
    """Names, where they are, and whether each stands alone, without another name and a dot before it."""
    solid = [i for i, (kind, _) in enumerate(found) if kind not in ("space", "comment")]
    for place, i in enumerate(solid):
        kind, word = found[i]
        after = found[solid[place + 1]][1] if place + 1 < len(solid) else ""
        if kind == "quoted" or (kind == "word" and after != "("):
            yield word, i, place == 0 or found[solid[place - 1]][1] != "."


def takes_all(sql: str) -> bool:
    """Whether it says `*` for all columns. ClickHouse puts their names there when it makes a view."""
    solid = [word for kind, word in tokens(sql) if kind not in ("space", "comment")]
    return any(
        word == "*" and (before in (",", ".") or before.upper() in ("SELECT", "DISTINCT"))
        for before, word in itertools.pairwise(solid)
    )


def renamed(sql: str, old: str, new: str) -> str:
    """The same expression after a column has another name."""
    found = list(tokens(sql))
    for word, i, alone in _names(list(found)):
        if alone and plain(word) == old:
            found[i] = ("quoted", new if re.fullmatch(r"[^\W\d]\w*", new) else ident(new))
    return "".join(word for _, word in found)


def canonical(sql: str) -> str:
    """The same text for everything that differs only in its layout."""
    return " ".join(word for kind, word in tokens(sql) if kind not in ("space", "comment"))


def problem(sql: str, *, many: bool = False) -> str | None:
    """Why this text cannot stand inside a statement and end where it ends. ``many`` allows commas."""
    opened: list[str] = []
    is_empty = True
    for kind, word in tokens(sql):
        if kind == "comment":
            return "it holds a comment"
        is_empty = is_empty and kind == "space"
        if kind != "other":
            continue
        if word in _CLOSES:
            opened.append(_CLOSES[word])
        elif word in _CLOSES.values():
            if not opened or opened.pop() != word:
                return "its brackets do not fit together"
        elif word == "," and not opened and not many:
            return "it has a comma outside brackets"
        elif word == ";":
            return "it holds a `;`"
        elif word in "'`\"":
            return "it has a quote that is never closed"
    if opened:
        return "its brackets do not fit together"
    return "it is empty" if is_empty else None


def parts(sql: str) -> list[str]:
    """What the commas outside brackets divide."""
    found = [""]
    depth = 0
    for kind, word in tokens(sql):
        if kind == "other":
            depth += (word in _CLOSES) - (word in _CLOSES.values())
        if word == "," and depth == 0:
            found.append("")
        else:
            found[-1] += word
    return [part.strip() for part in found]


# The start of every function whose value is another one for each row, each time or on each host. The engine has the
# same list, and a test compares the two.
_MOVING = (
    "currentuser",
    "fqdn",
    "fuzz",
    "generate",
    "getmacro",
    "hostname",
    "now",
    "rand",
    "serveruuid",
    "today",
    "utctimestamp",
    "yesterday",
)


def is_moving(sql: str) -> bool:
    """Whether the expression has another value for each row, each time or on each host."""
    found = [(kind, word) for kind, word in tokens(sql) if kind not in ("space", "comment")]
    for place, (kind, word) in enumerate(found):
        if kind != "word":
            continue
        word = word.lower()
        is_called = place + 1 < len(found) and found[place + 1][1] == "("
        if word == "current_timestamp" or (is_called and word.startswith(_MOVING)):
            return True
    return False
