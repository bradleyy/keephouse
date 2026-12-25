"""ClickHouse SQL as text."""

from __future__ import annotations

import datetime
import decimal
import json
import os
import subprocess
import uuid

import pytest

pytest.importorskip("django")


@pytest.fixture(autouse=True)
def package(monkeypatch):
    if "PYTHONPATH" in os.environ:
        monkeypatch.syspath_prepend(os.environ["PYTHONPATH"])


def test_literals():
    from django_keephouse.sql import literal

    for value, expected in [
        (None, "NULL"), (True, "true"), (3, "3"), (-1.5, "-1.5"), ("it's \\ `x`", r"'it\'s \\ `x`'"), ([1, "a"], "[1, 'a']"),
        (decimal.Decimal("1.50"), "'1.50'"), (datetime.date(2026, 1, 2), "'2026-01-02'"),
        (datetime.datetime(2026, 1, 2, 3, 4), "'2026-01-02 03:04:00'"), (uuid.UUID(int=1), f"'{uuid.UUID(int=1)}'"),
    ]:
        assert literal(value) == expected
    for wrong in (float("nan"), datetime.datetime.now, object(), datetime.datetime.now(datetime.UTC)):
        with pytest.raises(TypeError):
            literal(wrong)


def test_names():
    from django_keephouse.sql import ident, names, renamed

    assert ident("a`b\\c") == r"`a\`b\\c`"
    assert names("sum(`a b`) + t.x + 'no' /* no */") == {"a b", "t", "x"}
    assert renamed("n + `n` + t.n + 'n' + n(n)", "n", "m") == "m + m + t.n + 'n' + n(m)"
    assert renamed("n", "n", "a b") == "`a b`"


@pytest.mark.parametrize(("text", "many", "expected"), [
    ("a + (b)", False, None), ("a, b", False, "it has a comma outside brackets"), ("a, b", True, None), ("f(a, b)", False, None),
    ("a)", False, "its brackets do not fit together"), ("(a", False, "its brackets do not fit together"),
    ("a; b", True, "it holds a `;`"), ("a -- b", True, "it holds a comment"), ("'a", True, "it has a quote that is never closed"),
    ("'a;)--'", False, None), (" ", False, "it is empty"),
])
def test_what_can_stand_inside_a_statement(text, many, expected):
    from django_keephouse.sql import problem

    assert problem(text, many=many) == expected


#: Every kind of function that moves, and some that only look like it.
EXPRESSIONS = [
    "now()", "now64(3)", "NOW()", "today()", "yesterday()", "rand()", "rand64()", "randomString(3)", "randCanonical()",
    "generateUUIDv4()", "generateUUIDv7()", "generateULID()", "generateSnowflakeID()", "generateRandomStructure()", "hostName()",
    "fqdn()", "currentUser()", "serverUUID()", "getMacro('replica')", "utcTimestamp()", "current_timestamp", "fuzzBits('a', 0.1)",
    "toDate(now())", "1", "'now()'", "toDate(at)", "lower(sku)", "concat('today', 'x')", "length('rand()')", "cityHash64(sku)",
]


@pytest.mark.parametrize("expression", EXPRESSIONS)
def test_the_engine_has_the_same_opinion_of_what_moves(expression):
    """If the engine finds more of them, `makemigrations` writes files that do not run."""
    from django_keephouse.sql import is_moving

    sql = f"ALTER TABLE t ADD COLUMN x String DEFAULT {expression}"
    job = {"verb": "read", "chain": [{"id": "a/1", "file": "a", "requires": [], "parts": [{"sql": {"up": sql, "down": None}}]}]}
    from django_keephouse import engine

    done = subprocess.run([engine.path()], input=json.dumps(job), capture_output=True, text=True, check=False)
    last = json.loads(done.stdout.splitlines()[-1])
    assert ("another value at each look" in last.get("message", "")) is is_moving(expression), last
