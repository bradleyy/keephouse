"""Clients for the application, from the same setting as the migrations."""

from __future__ import annotations

import asyncio
import os
import threading
import time
import weakref
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Generic, TypeVar
from urllib.parse import urlsplit

from django.core.signals import setting_changed

from django_keephouse import conf
from django_keephouse.errors import ClickHouseError

if TYPE_CHECKING:
    from clickhouse_connect.driver.asyncclient import AsyncClient
    from clickhouse_connect.driver.client import Client

_Kind = TypeVar("_Kind")

#: Seconds in which a host has to give its first answer. One that hangs takes the connection and says nothing.
_FIRST_ANSWER = 10
#: Seconds for a query, as clickhouse-connect has it.
_QUERY = 300
#: Seconds after which :func:`client` asks again whether its host still answers, if there is another one to go to.
_ASK_AGAIN = 10

_clients: dict[tuple[int, conf.Settings], _Shared[Client]] = {}
_async_clients: weakref.WeakKeyDictionary[Any, _OfLoop] = weakref.WeakKeyDictionary()
_lock = threading.Lock()


class _Shared(Generic[_Kind]):
    """A client, and when its host has last shown that it is alive."""

    def __init__(self, client: _Kind) -> None:
        self.client = client
        self.asked = time.monotonic()

    def is_due(self, settings: conf.Settings) -> bool:
        """Whether whoever gets this answer has to ask the host now. The others go on with the client meanwhile."""
        now = time.monotonic()
        if len(settings.urls) == 1 or now - self.asked < _ASK_AGAIN:
            return False
        self.asked = now
        return True


class _OfLoop:
    """The clients of one event loop. One task makes them, and the others wait for it."""

    def __init__(self) -> None:
        self.clients: dict[conf.Settings, _Shared[AsyncClient]] = {}
        self.lock = asyncio.Lock()


def client() -> Client:
    """The clickhouse-connect client of this process. All threads share it.

    Ask for it each time: when its host is gone, the next call gives one for another host.
    """
    settings = _usable()
    key = (os.getpid(), settings)
    with _lock:
        shared = _clients.get(key)
        is_due = shared is not None and shared.is_due(settings)
    if shared is not None and (not is_due or shared.client.ping()):
        return shared.client
    # Without the lock, so that a host that hangs does not make each thread wait for all those before it.
    made = _Shared(_first_that_answers(settings))
    with _lock:
        there = _clients.get(key)
        if there is not None and there is not shared:
            made.client.close()
            return there.client
        _clients[key] = made
        return made.client


async def async_client() -> AsyncClient:
    """The asynchronous clickhouse-connect client of the running event loop."""
    try:
        import aiohttp  # noqa: F401
        from clickhouse_connect import get_async_client
    except ImportError as error:
        raise ClickHouseError(
            "The asynchronous client needs aiohttp", rule="no-aiohttp", fix="pip install 'django-keephouse[async]'"
        ) from error

    settings = await asyncio.to_thread(_usable)
    mine = _async_clients.setdefault(asyncio.get_running_loop(), _OfLoop())
    shared = mine.clients.get(settings)
    if shared is not None and (not shared.is_due(settings) or await shared.client.ping()):
        return shared.client
    async with mine.lock:
        there = mine.clients.get(settings)
        if there is not None and there is not shared:
            return there.client
        problems: list[Exception] = []
        for url in settings.urls:
            try:
                made = await asyncio.wait_for(get_async_client(**_arguments(settings, url)), _FIRST_ANSWER)
            except Exception as error:  # noqa: BLE001
                problems.append(error)
            else:
                mine.clients[settings] = _Shared(made)
                return made
        raise _nobody_answers(settings, problems)


@contextmanager
def connect(settings: conf.Settings) -> Iterator[Client]:
    """A client of its own, for as long as somebody needs it."""
    found = _first_that_answers(settings)
    try:
        yield found
    finally:
        found.close()


def _usable() -> conf.Settings:
    settings = conf.load()
    if settings.is_off:
        raise ClickHouseError(
            "The tests of this project run without ClickHouse, because KEEPHOUSE['TEST_DATABASE'] is None",
            rule="no-clickhouse",
        )
    if conf.is_testing():
        from django_keephouse import testing

        testing.make_sure_of_database(settings)
    return settings


def _first_that_answers(settings: conf.Settings) -> Client:
    from clickhouse_connect import get_client
    from urllib3 import Timeout

    problems = []
    for url in settings.urls:
        try:
            found = get_client(
                **_arguments(settings, url), connect_timeout=_FIRST_ANSWER, send_receive_timeout=_FIRST_ANSWER
            )
        except Exception as error:  # noqa: BLE001
            problems.append(error)
        else:
            found.timeout = Timeout(connect=_FIRST_ANSWER, read=_QUERY)  # type: ignore[attr-defined]
            return found
    raise _nobody_answers(settings, problems)


def _nobody_answers(settings: conf.Settings, problems: Sequence[Exception]) -> ClickHouseError:
    said = "; ".join(str(problem).splitlines()[0] if str(problem) else repr(problem) for problem in problems)
    return ClickHouseError(f"No ClickHouse server lets this in as {settings.user}: {said}", rule="no-connection")


def _arguments(settings: conf.Settings, url: str) -> dict[str, Any]:
    parts = urlsplit(url)
    secure = parts.scheme == "https"
    return {
        "host": parts.hostname,
        "port": parts.port or (8443 if secure else 8123),
        "secure": secure,
        "username": settings.user,
        "password": settings.password,
        "database": settings.database,
        "ca_cert": settings.ca_file if secure else None,
        # A session takes one query at a time, and threads share the client.
        "autogenerate_session_id": False,
    }


def forget_clients() -> None:
    """The next call of :func:`client` makes a new one."""
    with _lock:
        _clients.clear()
    _async_clients.clear()


def _on_setting_changed(*, setting: str, **kwargs: Any) -> None:
    if setting == "KEEPHOUSE":
        forget_clients()


setting_changed.connect(_on_setting_changed, dispatch_uid="django_keephouse.clients")
