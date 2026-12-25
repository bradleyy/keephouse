"""ClickHouse tables and migrations for Django."""

from __future__ import annotations

from typing import TYPE_CHECKING

__version__ = "0.1.0"
__all__ = ["async_client", "client"]

if TYPE_CHECKING:
    from clickhouse_connect.driver.asyncclient import AsyncClient
    from clickhouse_connect.driver.client import Client


def client() -> Client:
    """The clickhouse-connect client of this process, for the database of the migrations. Threads may share it."""
    from django_keephouse import clients

    return clients.client()


async def async_client() -> AsyncClient:
    """The asynchronous clickhouse-connect client of the running event loop."""
    from django_keephouse import clients

    return await clients.async_client()
