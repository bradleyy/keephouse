"""The fixture ``clickhouse`` for pytest, on top of pytest-django."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import pytest


@pytest.fixture
def clickhouse(django_db_setup: None) -> Iterator[Any]:
    """The client of ``django_keephouse.client()``. The tables are emptied after the test."""
    from django_keephouse import client, testing

    yield client()
    testing.empty_tables()
