"""What goes wrong with ClickHouse. ``manage.py`` shows each of these as one message and exits with its code."""

from __future__ import annotations

from typing import Any

from django.core.management.base import CommandError
from django.db.migrations.exceptions import IrreversibleError


class ClickHouseError(CommandError):
    """Something failed. The exit code is 1."""

    code = 1

    def __init__(self, message: str, *, rule: str = "error", fix: str | None = None) -> None:
        super().__init__(f"{message}\n{fix}" if fix else message, returncode=self.code)
        self.message = message
        self.rule = rule
        self.fix = fix

    def __reduce__(self) -> tuple[Any, ...]:
        # Test runners send errors from one process to another.
        return _again, (type(self), self.message, self.rule, self.fix)


def _again(kind: type[ClickHouseError], message: str, rule: str, fix: str | None) -> ClickHouseError:
    return kind(message, rule=rule, fix=fix)


class Refused(ClickHouseError):  # noqa: N818
    """Nothing has changed, because something is not as it should be. The exit code is 65."""

    code = 65


class Locked(ClickHouseError):  # noqa: N818
    """Another run is at work on this database. The exit code is 69."""

    code = 69


class Stopped(ClickHouseError):  # noqa: N818
    """The work stopped part way, and the same command goes on from there. The exit code is 75."""

    code = 75


class Irreversible(Refused, IrreversibleError):  # noqa: N818
    """There is no way back. Nothing has changed."""


BY_CODE: dict[int, type[ClickHouseError]] = {kind.code: kind for kind in (Refused, Locked, Stopped)}
