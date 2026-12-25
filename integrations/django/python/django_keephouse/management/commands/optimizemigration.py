"""``optimizemigration`` that writes migrations of ClickHouse tables in their own form."""

from __future__ import annotations

from typing import Any

from django.core.management.commands import optimizemigration as django_command

from django_keephouse import writer
from django_keephouse.management import KeephouseCommand, beneath

_Beneath: Any = beneath("optimizemigration")


class Command(KeephouseCommand, _Beneath):  # type: ignore[misc]
    """Django's command, or that of another app. Only the writer is another one."""

    def handle(self, *args: Any, **options: Any) -> Any:
        with writer.used_by(django_command):
            return super().handle(*args, **options)
