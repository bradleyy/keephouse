"""``makemigrations`` that finds changes of ClickHouse tables too."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from django.core.management.base import CommandError
from django.core.management.commands import makemigrations as django_command
from django.db.migrations.loader import MigrationLoader

from django_keephouse import engine, writer
from django_keephouse.autodetector import on_top_of
from django_keephouse.history import Link, id_of, steps
from django_keephouse.management import KeephouseCommand, beneath
from django_keephouse.migrations import is_ours
from django_keephouse.state import Tables, tables_of

_Beneath: Any = beneath("makemigrations")


class Command(KeephouseCommand, _Beneath):  # type: ignore[misc]
    """Django's command, or that of another app. This class adds only what ClickHouse tables need."""

    autodetector = on_top_of(_Beneath.autodetector)

    def add_arguments(self, parser: Any) -> None:
        super().add_arguments(parser)
        parser.add_argument(
            "--clickhouse",
            action="store_true",
            help="With --empty: write a migration of ClickHouse tables, for RunSQL and RunPython on ClickHouse.",
        )

    def handle(self, *app_labels: Any, **options: Any) -> Any:
        self.for_clickhouse = options.pop("clickhouse", False)
        if self.for_clickhouse and not options["empty"]:
            raise CommandError("--clickhouse goes with --empty. Changes of ClickHouse tables are found without it")
        with writer.used_by(django_command):
            return super().handle(*app_labels, **options)

    def write_migration_files(
        self, changes: dict[str, list[Any]], update_previous_migration_paths: dict[str, str] | None = None
    ) -> Any:
        for app, migrations in changes.items():
            if self.for_clickhouse:
                migrations[:] = [writer.as_ours(migration) for migration in migrations]
            for migration in migrations:
                if is_ours(migration):
                    old_file = (update_previous_migration_paths or {}).get(app)
                    if old_file:
                        # With --update, this is the last one on disk, which gets more operations and another name.
                        state = MigrationLoader(None).project_state((app, Path(old_file).stem), at_end=False)
                        migration.tables_before = tables_of(state)
                    look_through(migration)
        return super().write_migration_files(changes, update_previous_migration_paths)


def look_through(migration: Any) -> None:
    """Let the engine read the statements now, and not only when they run. It needs no server for that."""
    before: Tables = getattr(migration, "tables_before", {})
    for operation, tables_before, tables_after in steps(migration, before):
        operation.comments = operation.comments_for(migration.app_label, tables_before, tables_after)
    forwards, backwards, after = migration.scripts(before)
    link = Link(migration, [], before, after, forwards, backwards)
    engine.call("read", chain=[{**link.job(), "file": id_of(link.key)}])
