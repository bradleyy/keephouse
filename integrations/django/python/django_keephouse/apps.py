"""The Django app."""

from __future__ import annotations

from typing import Any

from django.apps import AppConfig
from django.core.checks import register
from django.db.models.signals import pre_migrate


class KeephouseConfig(AppConfig):
    """Connects the checks and the look at ClickHouse that comes before each ``migrate``."""

    name = "django_keephouse"
    label = "django_keephouse"
    verbose_name = "ClickHouse"

    def ready(self) -> None:
        from django_keephouse import checks, conf

        for check in checks.ALL:
            register(check, "clickhouse")
        pre_migrate.connect(before_migrate, sender=self, dispatch_uid="django_keephouse")
        conf.notice_test_databases()


def before_migrate(sender: Any, using: str, plan: Any = (), **kwargs: Any) -> None:
    """Django calls this when it has a plan and has not changed anything."""
    from django.db import connections

    from django_keephouse import conf, history
    from django_keephouse.management import running

    if using != conf.alias():
        return
    command = running.get()
    if command.get("fake"):
        return
    stdout, verbosity = kwargs.get("stdout"), kwargs.get("verbosity", 1)

    def write(text: str) -> None:
        if stdout is not None and verbosity >= 1:
            stdout.write(text, ending="")
            stdout.flush()

    options = {name: command[name] for name in ("leave_behind", "wait") if name in command}
    history.start(connections[using], plan or (), write, **options)
