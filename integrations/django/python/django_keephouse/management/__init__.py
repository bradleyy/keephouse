"""What the commands have in common."""

from __future__ import annotations

import os
from contextvars import ContextVar
from typing import Any

from django.apps import apps
from django.core.management import find_commands, load_command_class
from django.core.management.base import BaseCommand

#: Commands of Django that this app extends.
COMMANDS = ("makemigrations", "migrate", "optimizemigration", "squashmigrations")

#: The options of the ``migrate`` that is running, for the signal that Django sends in its middle.
running: ContextVar[dict[str, Any]] = ContextVar("django_keephouse_running", default={})  # noqa: B039


class KeephouseCommand:
    """Marks the commands of this app."""


def beneath(name: str) -> type[BaseCommand]:
    """The command that would run without this app: Django's, or that of another app which extends it."""
    for config in apps.get_app_configs():
        folder = os.path.join(config.path, "management")
        if config.name != "django_keephouse" and name in find_commands(folder):
            return type(load_command_class(config.name, name))
    return type(load_command_class("django.core", name))
