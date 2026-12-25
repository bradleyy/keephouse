"""``migrate`` that knows of ClickHouse."""

from __future__ import annotations

from typing import Any

from django.db import connections
from django.db.migrations.executor import MigrationExecutor
from django.db.migrations.recorder import MigrationRecorder

from django_keephouse import conf, history
from django_keephouse.autodetector import on_top_of
from django_keephouse.errors import ClickHouseError
from django_keephouse.management import KeephouseCommand, beneath, running
from django_keephouse.migrations import ClickHouseOperation, is_ours

_Beneath: Any = beneath("migrate")


class Command(KeephouseCommand, _Beneath):  # type: ignore[misc]
    """Django's command, or that of another app. This class adds only what ClickHouse tables need."""

    autodetector = on_top_of(_Beneath.autodetector)

    def add_arguments(self, parser: Any) -> None:
        super().add_arguments(parser)
        parser.add_argument(
            "--clickhouse-wait",
            type=int,
            metavar="SECONDS",
            help="How long to wait for another run that works on ClickHouse. Default: KEEPHOUSE['LOCK_WAIT'].",
        )
        parser.add_argument(
            "--clickhouse-leave-behind",
            action="append",
            default=[],
            metavar="HOST",
            help="A ClickHouse host that is down. It misses these migrations until `manage.py clickhouse repair`.",
        )

    def handle(self, *args: Any, **options: Any) -> Any:
        mine = {
            "wait": options.pop("clickhouse_wait", None),
            "leave_behind": options.pop("clickhouse_leave_behind", []),
            "fake": options.get("fake", False),
        }
        alias = options["database"]
        token = running.set(mine)
        try:
            if options.get("plan"):
                self._look_for_dangers(alias)
            if alias == conf.alias():
                if options.get("prune"):
                    return self._prune(alias, *args, **options)
                if mine["fake"]:
                    return self._fake(alias, *args, **options)
            return self._until_nothing_is_stale(*args, **options)
        finally:
            running.reset(token)
            history.end(alias)

    def _until_nothing_is_stale(self, *args: Any, **options: Any) -> Any:
        while True:
            try:
                return super().handle(*args, **options)
            except history.PlanIsStale as stale:
                # Django made its plan before this run waited for the other one. A new plan has only what is left.
                self.stdout.write(f"\n  {stale.message}. Looking again at what is left when it has finished.")
                history.wait_until_quiet(connections[options["database"]])

    def _fake(self, alias: str, *args: Any, **options: Any) -> Any:
        """Whoever says --fake says it about both records."""
        connection = connections[alias]
        if not any(map(is_ours, MigrationExecutor(connection).loader.disk_migrations.values())):
            return super().handle(*args, **options)
        settings = conf.load()
        if settings.is_off:
            return super().handle(*args, **options)
        session = history.Session(connection, settings)
        mine = running.get()
        session.wait, session.leave_behind = mine["wait"], mine["leave_behind"]
        session.write = lambda text: self.stdout.write(text, ending="") if options["verbosity"] >= 1 else None
        before = session.recorded()
        targets = history.targets(session.executor.loader, options["app_label"], options["migration_name"])
        only_looks = options.get("plan") or options.get("check_unapplied")
        if not only_looks and any(is_ours(m) for m, _ in session.executor.migration_plan(targets)):
            # Before Django writes: another run may be at work, or ClickHouse away.
            session.call("take-turn", on_event=session.report)
        result = super().handle(*args, **options)
        after = session.recorded()
        changed = [link for link in session.links.values() if (link.key in before) != (link.key in after)]
        # What needs another one goes first on the way back.
        order = changed if all(link.key in after for link in changed) else list(reversed(changed))
        for number, link in enumerate(order):
            is_done = link.key in after
            try:
                answer = session.call({"settle": {"id": link.id, "step": None, "done": is_done}})
            except ClickHouseError as error:
                word = "--done" if is_done else "--not-run"
                commands = ", ".join(f"`manage.py clickhouse settle {left.id} {word}`" for left in order[number:])
                raise type(error)(
                    f"{error.message}. Django's record has changed already",
                    rule=error.rule,
                    fix=f"{error.fix + '. ' if error.fix else ''}Then say {commands}",
                ) from error
            if answer["settled"] and options["verbosity"] >= 1:
                self.stdout.write(f"  ClickHouse's ledger has {link.id} as {'applied' if is_done else 'not applied'}.")
        return result

    def _prune(self, alias: str, *args: Any, **options: Any) -> Any:
        """What Django forgets because no file is left of it, the ledger forgets too."""
        connection = connections[alias]
        if not any(map(is_ours, MigrationExecutor(connection).loader.disk_migrations.values())):
            return super().handle(*args, **options)
        settings = conf.load()
        if settings.is_off:
            return super().handle(*args, **options)
        session = history.Session(connection, settings)
        # First, so that nothing has changed when ClickHouse is away.
        others = [other["id"] for other in session.ledger().others]
        before = set(MigrationRecorder(connection).applied_migrations())
        result = super().handle(*args, **options)
        pruned = {history.id_of(key) for key in before - set(MigrationRecorder(connection).applied_migrations())}
        for other in reversed(others):
            if other in pruned:
                session.call({"settle": {"id": other, "step": None, "done": False}})
                if options["verbosity"] >= 1:
                    self.stdout.write(f"  Pruned {other} in ClickHouse's ledger.")
        return result

    def _look_for_dangers(self, alias: str) -> None:
        """``--plan`` shows operations, and these know only themselves. So each gets a note beforehand."""
        executor = MigrationExecutor(connections[alias])
        for link in history.links(executor).values():
            for operation, before, after in link.steps():
                app = link.migration.app_label
                operation.plan_notes = {
                    False: operation.dangers(app, before, after, False),
                    True: operation.dangers(app, after, before, True),
                }

    @staticmethod
    def describe_operation(operation: Any, backwards: bool) -> tuple[str, bool]:
        message, is_error = _Beneath.describe_operation(operation, backwards)
        notes = getattr(operation, "plan_notes", {}).get(backwards, ())
        if isinstance(operation, ClickHouseOperation) and notes:
            message = f"{message}. {' '.join(notes)}"
        return message, is_error
