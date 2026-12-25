"""The setting ``KEEPHOUSE``."""

from __future__ import annotations

import functools
import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from typing import Any
from urllib.parse import urlsplit

from django.conf import settings as django_settings
from django.core.exceptions import ImproperlyConfigured

_KEYS = {
    "URLS": "urls",
    "CLUSTER": "cluster",
    "USER": "user",
    "PASSWORD": "password",
    "DATABASE": "database",
    "CA_FILE": "ca_file",
    "DJANGO_DATABASE": "alias",
    "LOCK_WAIT": "lock_wait",
    "TEST_DATABASE": "test_database",
}


@dataclass(frozen=True)
class Settings:
    """Where ClickHouse is."""

    urls: tuple[str, ...]
    cluster: str | None = None
    user: str = "default"
    password: str = field(default="", repr=False)
    database: str = "default"
    ca_file: str | None = None
    #: The relational database whose ``django_migrations`` has the record of the ClickHouse migrations.
    alias: str = "default"
    #: Seconds to wait for another run.
    lock_wait: int = 600
    #: The database for tests. ``None`` if tests do without ClickHouse.
    test_database: str | None = ""

    @property
    def is_off(self) -> bool:
        """Tests run, and they do without ClickHouse."""
        return is_testing() and self.test_database is None

    def server(self) -> dict[str, Any]:
        """For the engine."""
        return {
            "urls": self.urls,
            "cluster": self.cluster,
            "user": self.user,
            "password": self.password or None,
            "database": self.database,
            "ca_file": self.ca_file,
        }


def is_configured() -> bool:
    return getattr(django_settings, "KEEPHOUSE", None) is not None


def alias() -> str:
    """The name of the relational database with the record, also when the rest of the setting is wrong."""
    given = getattr(django_settings, "KEEPHOUSE", None)
    name = given.get("DJANGO_DATABASE", "default") if isinstance(given, Mapping) else "default"
    return str(name)


#: Relational databases, by alias, in whose place Django has made one for tests in this process.
_made: set[str] = set()


def is_testing() -> bool:
    """Whether tests run, or a command such as ``testserver`` works on a database for tests."""
    state = getattr(sys.modules.get("django.test.utils"), "_TestState", None)
    return hasattr(state, "saved_data") or alias() in _made


def notice_test_databases() -> None:
    """``testserver`` makes a database for tests and sets up nothing else that would tell. Its migrations must not run
    in the real ClickHouse database, so what makes the relational one says so here."""
    from django.db.backends.base.creation import BaseDatabaseCreation

    create, destroy = BaseDatabaseCreation.create_test_db, BaseDatabaseCreation.destroy_test_db
    if hasattr(create, "__wrapped__"):
        return

    @functools.wraps(create)
    def create_test_db(self: Any, *args: Any, **kwargs: Any) -> Any:
        _made.add(self.connection.alias)
        return create(self, *args, **kwargs)

    @functools.wraps(destroy)
    def destroy_test_db(self: Any, *args: Any, **kwargs: Any) -> Any:
        result = destroy(self, *args, **kwargs)
        # A suffix is that of a copy for another process.
        if (args[3] if len(args) > 3 else kwargs.get("suffix")) is None:
            _made.discard(self.connection.alias)
        return result

    BaseDatabaseCreation.create_test_db = create_test_db  # type: ignore[method-assign]
    BaseDatabaseCreation.destroy_test_db = destroy_test_db  # type: ignore[method-assign]


def load() -> Settings:
    """The settings as they are now. While tests run, ``database`` is the one for tests."""
    settings = _read()
    if is_testing() and settings.test_database is not None:
        return replace(settings, database=(settings.test_database or f"test_{settings.database}") + _suffix())
    return settings


def _suffix() -> str:
    """Processes that run tests side by side each have a database."""
    found = ""
    worker = os.environ.get("PYTEST_XDIST_WORKER")
    if worker and worker != "master":
        found += f"_{worker}"
    runner = sys.modules.get("django.test.runner")
    number = getattr(runner, "_worker_id", 0)
    return f"{found}_{number}" if number else found


def _read() -> Settings:
    given = getattr(django_settings, "KEEPHOUSE", None)
    if given is None:
        raise ImproperlyConfigured("Set KEEPHOUSE in the settings, for example {'URLS': ['http://localhost:8123']}")
    if not isinstance(given, Mapping):
        raise ImproperlyConfigured("KEEPHOUSE has to be a dict, for example {'URLS': ['http://localhost:8123']}")
    unknown = sorted(set(given) - set(_KEYS))
    if unknown:
        raise ImproperlyConfigured(f"KEEPHOUSE does not know {', '.join(unknown)}. It knows {', '.join(_KEYS)}")
    values = {_KEYS[key]: value for key, value in given.items()}
    urls = values.get("urls")
    if not isinstance(urls, (list, tuple)) or not urls or not all(isinstance(url, str) for url in urls):
        raise ImproperlyConfigured("KEEPHOUSE['URLS'] has to be a list such as ['http://localhost:8123']")
    values["urls"] = tuple(_checked(url) for url in urls)
    for key, kind in Settings.__annotations__.items():
        value = values.get(key, "")
        if key in values and kind.startswith("str") and not (isinstance(value, str) or (value is None and "|" in kind)):
            name = next(name for name, attribute in _KEYS.items() if attribute == key)
            raise ImproperlyConfigured(f"KEEPHOUSE[{name!r}] has to be a text")
    wait = values.get("lock_wait", 0)
    if isinstance(wait, bool) or not isinstance(wait, int) or wait < 0:
        raise ImproperlyConfigured("KEEPHOUSE['LOCK_WAIT'] has to be a number of seconds")
    if values.get("database") == "":
        raise ImproperlyConfigured("KEEPHOUSE['DATABASE'] is empty")
    return Settings(**values)


def _checked(url: str) -> str:
    # The address is not repeated in messages: it may hold a password.
    parts = urlsplit(url)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ImproperlyConfigured("An address in KEEPHOUSE['URLS'] is not like http://localhost:8123")
    if parts.username is not None or parts.password is not None or parts.path not in ("", "/") or parts.query:
        raise ImproperlyConfigured(
            "An address in KEEPHOUSE['URLS'] has more than a host and a port. User, password and database have keys "
            "of their own: USER, PASSWORD and DATABASE"
        )
    return url
