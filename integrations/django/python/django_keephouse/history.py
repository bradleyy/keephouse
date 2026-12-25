"""Runs the migrations of ClickHouse tables, and compares what Django and ClickHouse say about them.

There are two records. Django's table ``django_migrations`` says what ``migrate`` has done. The engine's ledger, in
ClickHouse, says what has happened to the tables there, step by step. After a crash between the two they differ by one
migration, and ``migrate`` goes on. When they differ in any other way, nobody can know from here which one is right, so
nothing runs until somebody says so.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

from django.core.management.base import CommandError
from django.db import Error, connections
from django.db.migrations.exceptions import AmbiguityError
from django.db.migrations.executor import MigrationExecutor
from django.db.migrations.recorder import MigrationRecorder

from django_keephouse import conf, engine
from django_keephouse.errors import Refused, Stopped
from django_keephouse.migrations import Migration, irreversible, is_ours, problems
from django_keephouse.script import Code, Script, joined
from django_keephouse.state import Moment, Tables, TableState, ViewState, tables_of

Key = tuple[str, str]
Plan = Sequence[tuple[Any, bool]]


class PlanIsStale(Stopped):
    """Another ``migrate`` has done something since this one made its plan."""


@dataclass
class Link:
    """One migration of ClickHouse tables, with the tables around it."""

    migration: Migration
    requires: list[str]
    before: Tables
    after: Tables
    forwards: Script
    backwards: Script | None
    #: What ``migrate`` calls the point before it.
    previous: str = "zero"
    #: What it was squashed from, as the engine reads it.
    replaces: list[dict[str, Any]] = field(default_factory=list)

    @property
    def key(self) -> Key:
        return self.migration.app_label, self.migration.name

    @property
    def id(self) -> str:
        return id_of(self.key)

    def replaced_ids(self) -> list[str]:
        """Everything that it was squashed from, at any time."""

        def ids(replaces: list[dict[str, Any]]) -> list[str]:
            return [id_ for one in replaces for id_ in (one["id"], *ids(one["replaces"]))]

        return ids(self.replaces)

    def parts(self) -> list[tuple[list[str], list[str] | None] | tuple[Code, Code | None]]:
        """What the engine runs one after the other. Code divides the statements, in both directions alike."""
        texts, codes = _divided(self.forwards)
        if self.backwards is None:
            back_texts: list[Any] = [None] * len(texts)
            back_codes: list[Any] = [None] * len(codes)
        else:
            back_texts, back_codes = (list(reversed(found)) for found in _divided(self.backwards))
        found: list[Any] = []
        for number, (up, down) in enumerate(zip(texts, back_texts, strict=True)):
            if up or down:
                found.append((up, down))
            if number < len(codes):
                found.append((codes[number], back_codes[number]))
        return found

    def job(self) -> dict[str, Any]:
        """The form that the engine reads."""
        parts: list[dict[str, Any]] = []
        for up, down in self.parts():
            if isinstance(up, Code):
                back_title = down.title if isinstance(down, Code) else None
                parts.append({"python": {"title": up.title, "back_title": back_title, "idempotent": up.idempotent}})
            else:
                back = joined(down) if isinstance(down, list) else None
                parts.append({"sql": {"up": joined(up), "down": back}})
        file = type(self.migration).__module__.replace(".", "/") + ".py"
        return {"id": self.id, "file": file, "requires": self.requires, "replaces": self.replaces, "parts": parts}

    def dangers(self, backwards: bool) -> list[str]:
        """What it does to data that is there."""
        found: list[str] = []
        for operation, before, after in self.steps():
            ends = (after, before) if backwards else (before, after)
            found += operation.dangers(self.migration.app_label, *ends, backwards)
        return list(dict.fromkeys(found))

    def steps(self) -> list[tuple[Any, Tables, Tables]]:
        """Each operation with the tables before and after it."""
        return steps(self.migration, self.before)


def steps(migration: Any, tables: Tables) -> list[tuple[Any, Tables, Tables]]:
    """Each operation of a migration with the tables before and after it."""
    found = []
    for operation in migration.operations:
        moment = Moment(tables)
        operation.state_forwards(migration.app_label, moment)
        found.append((operation, tables, tables_of(moment)))
        tables = tables_of(moment)
    return found


def id_of(key: Key) -> str:
    """The name of a migration in the ledger."""
    return f"{key[0]}/{key[1]}"


def _divided(script: Script) -> tuple[list[list[str]], list[Code]]:
    texts: list[list[str]] = [[]]
    codes = []
    for part in script.parts:
        if isinstance(part, Code):
            codes.append(part)
            texts.append([])
        else:
            texts[-1] += part
    return texts, codes


def _replaced(migration: Any, disk: dict[Key, Any]) -> list[dict[str, Any]]:
    """What a migration was squashed from, and what that was squashed from in its turn."""
    found = []
    for replaced in migration.replaces:
        key = tuple(replaced)
        found.append({"id": id_of(key), "replaces": _replaced(disk[key], disk) if key in disk else []})
    return found


def links(executor: MigrationExecutor) -> dict[Key, Link]:
    """Every migration of ClickHouse tables in the project, in the order in which they run."""
    graph = executor.loader.graph
    found: dict[Key, Link] = {}
    tables: Tables = {}
    nearest: dict[Any, set[Key]] = {}
    for migration, _ in executor.migration_plan(graph.leaf_nodes(), clean_start=True):
        key = (migration.app_label, migration.name)
        needs: set[Key] = set()
        for parent in graph.node_map[key].parents:
            needs |= {parent.key} if parent.key in found else nearest[parent.key]
        nearest[key] = needs
        if not is_ours(migration):
            continue
        wrong = problems(migration)
        if wrong:
            raise Refused(". ".join(wrong), rule="mixed-migration")
        forwards, backwards, after = migration.scripts(tables)
        requires = sorted(id_of(need) for need in needs)
        previous = max(
            (parent.key[1] for parent in graph.node_map[key].parents if parent.key[0] == key[0]), default="zero"
        )
        replaces = _replaced(migration, executor.loader.disk_migrations)
        found[key] = Link(migration, requires, tables, after, forwards, backwards, previous, replaces)
        tables = after
    return found


@dataclass
class Ledger:
    """What ClickHouse says about the migrations of the project."""

    #: By id, as the engine answers.
    migrations: dict[str, dict[str, Any]]
    #: Migrations that the project does not have. Those that a squashed one has replaced are left over from then.
    others: list[dict[str, Any]]
    unchecked: list[dict[str, str]]
    #: Who took the lock and has not given it back: ``place``, ``direction`` and ``is_alive``.
    holder: dict[str, Any] | None
    #: Why nobody should build on this ledger: the database was dropped and made again.
    emptied: dict[str, Any] | None

    @property
    def at_work(self) -> str | None:
        """Where the run is that has the lock. One that was killed never gives it back."""
        return self.holder["place"] if self.holder and self.holder["is_alive"] else None

    def is_applied(self, link: Link) -> bool:
        return self.migrations[link.id]["state"] in ("applied", "file-changed")

    def half(self, link: Link) -> str | None:
        """The direction in which a run has stopped part way."""
        direction: str | None = self.migrations[link.id]["direction"]
        return direction

    def strangers(self) -> list[str]:
        """Migrations that newer code has run here."""
        return [other["id"] for other in self.others if not other["is_left_over"]]


class Session:
    """One run of ``migrate``, or of another command."""

    def __init__(self, connection: Any, settings: conf.Settings | None = None) -> None:
        self.connection = connection
        self.settings = settings or conf.load()
        self.executor = MigrationExecutor(connection)
        self.links = links(self.executor)
        self.chain = [link.job() for link in self.links.values()]
        self.leave_behind: Sequence[str] = ()
        self.wait: int | None = None
        self.write: Callable[[str], None] = _say_nothing
        #: Migrations of the plan that have not run.
        self.pending: set[Key] = set()
        self._said: set[str] = set()
        self._number = 0

    def call(self, verb: Any, **more: Any) -> dict[str, Any]:
        """Ask the engine, with everything that it has to know about the project."""
        return engine.call(verb, self.settings, self.chain, leave_behind=self.leave_behind, wait=self.wait, **more)

    def ledger(self) -> Ledger:
        found = self.call("status")
        by_id = {m["id"]: m for m in found["migrations"]}
        return Ledger(by_id, found["others"], found["unchecked"], found["holder"], found["emptied"])

    def recorded(self) -> set[Key]:
        """What Django has as applied, now and not when its plan was made."""
        applied = set(MigrationRecorder(self.connection).applied_migrations())
        replacements = self.executor.loader.replacements

        def is_applied(key: Key) -> bool:
            # As Django has it: a squashed migration is there exactly when all are that it replaces.
            if key in replacements:
                return all(is_applied((replaced[0], replaced[1])) for replaced in replacements[key].replaces)
            return key in applied

        return {key for key in applied | set(replacements) if is_applied(key)}

    def warn(self, text: str) -> None:
        if text not in self._said:
            self._said.add(text)
            self.write(f"  Warning: {text}\n")

    def report(self, event: engine.Event) -> None:
        """Show what the engine does."""
        kind = event["event"]
        if kind == "step-started":
            self._number += 1
            self.write(f"\n    {self._number}. {engine.plain(event['title'])}")
        elif kind == "step-waiting":
            self.write(f"\n       {engine.plain(event['reason'])}")
        elif kind == "step-finished":
            if event["how"] == "already":
                self.write("\n       it was so before")
            if event["unchecked"]:
                self.write(f"\n       done, but not checked on {', '.join(event['unchecked'])}")
        elif kind == "waiting-for-lock":
            self.write(f"\n    waiting for {engine.plain(event['holder'])}, which is at work")
        elif kind == "migration-started" and event["resumes"]:
            self.write("\n    goes on from where it stopped")
        elif kind == "warning" and not event["message"].endswith("there is no such file"):
            # ``prepare`` has said that in better words.
            message = engine.plain(event["message"])
            if message not in self._said:
                self._said.add(message)
                self.write(f"\n    Warning: {message}")

    def run(self, link: Link, project_state: Any, backwards: bool, again: bool = False) -> None:
        """Let ClickHouse take one step, and wait until every replica has taken it.

        ``again`` is for a ClickHouse that lacks what Django has as applied.
        """
        from django_keephouse import clients

        parts = link.parts()
        wrote: list[str] = []
        self._number = 0
        client: Any = None

        def report(event: engine.Event) -> None:
            wrote.append(event["event"])
            self.report(event)

        def ready() -> None:
            # Whatever has gone away during a long step is found out now. Once the ledger says that the code has begun,
            # a person has to look what it has done.
            nonlocal client
            for connection in connections.all(initialized_only=True):
                revive(connection)
            self.connection.ensure_connection()
            client = at_hand.enter_context(clients.connect(self.settings))

        def turn(event: engine.Event) -> bool:
            code = parts[int(event["migration"].rpartition("#")[2]) - 1][1 if backwards else 0]
            if not isinstance(code, Code):
                raise LookupError(f"{event['migration']} is no code")
            wrote.append("python")
            self._number += 1
            self.write(f"\n    {self._number}. Python {code.title}")
            try:
                code.function(project_state.apps, Turn(client, link.migration.app_label, code.tables))
            except BaseException as error:
                if not code.idempotent:
                    error.add_note(
                        f"{event['migration']} has begun, and nobody but you can know what it has done. Before you "
                        f"migrate again: {engine.plain(event['fix'])}"
                    )
                raise
            return True

        verb = {"migrate": {"id": link.id, "direction": "down" if backwards else "up"}}
        with contextlib.ExitStack() as at_hand:
            try:
                answer = self.call(verb, on_event=report, on_ready=ready, on_turn=turn)
            finally:
                revive(self.connection)
        self.pending.discard(link.key)
        if not answer["ran"] and not again:
            # If this run had to wait for another one, that one is writing its record right now.
            patience = 10 if "waiting-for-lock" in wrote else 0
            if self._is_recorded(link, not backwards, patience):
                raise PlanIsStale(
                    f"Another migrate was at work and has {'taken back' if backwards else 'done'} {link.id}",
                    rule="plan-changed",
                    fix="Run the command again to see what is left",
                )
            self.write(f"\n    ClickHouse has {'taken this back' if backwards else 'this'} already")
        if wrote or not answer["ran"]:
            self.write("\n   ")

    def _is_recorded(self, link: Link, wanted: bool, seconds: float) -> bool:
        """Whether Django has the migration as applied, or gets it so within this time."""
        end = time.monotonic() + seconds
        while (link.key in self.recorded()) is not wanted:
            if time.monotonic() >= end:
                return False
            time.sleep(0.2)
        return True

    def prepare(self, plan: Plan) -> Ledger | None:
        """Make sure that the plan can run, before anything has changed. Returns the ledger, if ClickHouse answers."""
        ours = [(self.links[key], back) for key, back in _keys(plan) if key in self.links]
        self.pending = {link.key for link, _ in ours}
        # The ledger first: whatever Django records in between is no difference.
        try:
            ledger = self.ledger()
        except Exception as error:
            if ours or isinstance(error, Refused):
                raise
            self.warn(f"Nobody could ask ClickHouse whether it has its migrations. {error}")
            return None
        if ledger.emptied:
            message, fix = engine.plain(ledger.emptied["message"]), engine.plain(ledger.emptied["fix"])
            if ours:
                raise Refused(f"{message}. Nothing has changed", rule=ledger.emptied["rule"], fix=fix)
            self.warn(f"{message}. {fix}")
            return ledger
        recorded = self.recorded()
        for stranger in ledger.strangers():
            self.warn(f"ClickHouse has {stranger}, and this project has no such migration. Is the code older?")
        found = [f"{link.id} was changed after it was applied" for link in self._changed(ledger)]
        fix = (
            "Restore the file and put the change into a new migration. If ClickHouse is right as it is, "
            "`manage.py clickhouse settle` with that name and --done accepts the file"
        )
        if not found:
            found, fix = differences(self.links.values(), ledger, recorded, ours)
        if not found:
            return ledger
        if ours and ledger.at_work:
            # That run may be in the middle of its work, where the records differ, or it may be dead. Its lock tells.
            self.call("take-turn", on_event=self.report)
            raise PlanIsStale("Another run was at work on ClickHouse", rule="plan-changed", fix="Run the command again")
        if ours:
            message = f"Django and ClickHouse do not agree. {'. '.join(found)}. Nothing has changed"
            raise Refused(message, rule="out-of-step", fix=fix)
        self.warn(f"Django and ClickHouse do not agree. {'. '.join(found)}. {fix}")
        return ledger

    def plan(self, ours: Sequence[tuple[Link, bool]]) -> dict[str, Any]:
        """What the engine would do, and what forbids it."""
        direction = "down" if ours[0][1] else "up"
        return self.call({"plan": {"ids": [link.id for link, _ in ours], "direction": direction}})

    def look_ahead(self, ours: Sequence[tuple[Link, bool]]) -> None:
        """Refuse now what the servers would refuse in the middle: a host that is down, a missing right, a value that
        does not fit its new type."""
        found = self.plan(ours)
        refuse(found)
        for warning in found["warnings"]:
            self.warn(engine.plain(warning))

    def _changed(self, ledger: Ledger) -> list[Link]:
        return [link for link in self.links.values() if ledger.migrations[link.id]["state"] == "file-changed"]

    def adopt(self, ledger: Ledger) -> None:
        """Write into the ledger what it says about squashed migrations only between the lines: a new one is there where
        all are that it replaces. These stay, as in Django's record, because older code may still ask for them."""
        for link in self.links.values():
            ruling = ledger.migrations[link.id]["ruling"]
            if ruling is None:
                continue
            self.call({"settle": {"id": link.id, "step": None, "done": ruling == "done"}})
            names = ", ".join(id_of((key[0], key[1])) for key in link.migration.replaces)
            if ruling == "done":
                self.write(f"  ClickHouse has {names} already, which {link.id} replaces.\n")
            else:
                self.write(f"  Other code has taken back {names}, which {link.id} replaces.\n")


def targets(loader: Any, app: str | None, name: str | None) -> list[Any]:
    """What Django's ``migrate`` makes of its arguments."""
    if not app:
        return list(loader.graph.leaf_nodes())
    if app not in loader.migrated_apps:
        raise CommandError(f"App '{app}' does not have migrations.")
    if not name:
        return [key for key in loader.graph.leaf_nodes() if key[0] == app]
    if name == "zero":
        return [(app, None)]
    try:
        target = (app, loader.get_migration_by_prefix(app, name).name)
    except AmbiguityError:
        raise CommandError(
            f"More than one migration matches '{name}' in app '{app}'. Please be more specific."
        ) from None
    except KeyError:
        raise CommandError(f"Cannot find a migration matching '{name}' from app '{app}'.") from None
    if target not in loader.graph.nodes and target in loader.replacements:
        # Some of what it replaces is applied and some is not, so Django goes on without it.
        target = tuple(loader.replacements[target].replaces[-1])
    return [target]


def refuse(plan: dict[str, Any]) -> None:
    """Raise what forbids a plan of the engine."""
    if plan["refusals"]:
        first = plan["refusals"][0]
        reasons = "; ".join(engine.plain(refusal["reason"]) for refusal in plan["refusals"])
        fix = engine.plain(first["fix"]) if first.get("fix") else None
        raise Refused(f"{reasons}. Nothing has changed", rule=first["rule"], fix=fix)


def _say_nothing(text: str) -> None:
    pass


def wait_until_quiet(connection: Any, seconds: float = 5) -> None:
    """Let another ``migrate`` go on to its end. Two that change one relational table at once disturb each other."""
    recorder = MigrationRecorder(connection)
    before, since = set(recorder.applied_migrations()), time.monotonic()
    while time.monotonic() - since < seconds:
        time.sleep(0.2)
        now = set(recorder.applied_migrations())
        if now != before:
            before, since = now, time.monotonic()


def _keys(plan: Plan) -> list[tuple[Key, bool]]:
    return [((migration.app_label, migration.name), backwards) for migration, backwards in plan]


def differences(
    all_links: Iterable[Link], ledger: Ledger, recorded: set[Key], ours: Sequence[tuple[Link, bool]]
) -> tuple[list[str], str]:
    """Where the two records differ in a way that this plan cannot settle, and what to do about it.

    One difference is no question: the first migration of the plan has run, and the process died before Django wrote
    that down. And who runs a single migration that ClickHouse has already gets that one written down.
    """
    first = ours[0] if ours else None
    ahead, missing, half = [], [], []
    for link in all_links:
        is_first = first is not None and first[0] is link
        backwards = is_first and first is not None and first[1]
        direction = ledger.half(link)
        if direction is not None:
            if not (is_first and backwards is (direction == "down")):
                half.append((link, direction))
        elif ledger.is_applied(link) and link.key not in recorded:
            ahead.append(link)
        elif not ledger.is_applied(link) and link.key in recorded and not (is_first and backwards):
            missing.append(link)
    if half:
        link, direction = half[0]
        words = "only partly applied" if direction == "up" else "only partly taken back"
        return [f"{link.id} is {words}"], _way_on(link, direction, link.key in recorded)
    if missing:
        names = ", ".join(link.id for link in missing)
        return [f"Django has {names} as applied, and ClickHouse does not"], (
            "If this ClickHouse is new or was restored, `manage.py clickhouse repair` runs them there. If the tables "
            "are as they should be, say `manage.py clickhouse settle` with the name and --done"
        )
    is_next = bool(ahead) and first is not None and first[0] is ahead[0] and not first[1]
    if ahead and not (is_next and 1 in (len(ahead), len(ours))):
        names = ", ".join(link.id for link in ahead)
        app, name = ahead[0].key
        return [f"ClickHouse has {names}, and Django does not have them as applied"], (
            "If the relational database was restored, go forward by one ClickHouse migration at a time, first "
            f"`manage.py migrate {app} {name}`. It sees that ClickHouse has it, and Django writes it down. If "
            "ClickHouse does not have the tables, say `manage.py clickhouse settle` with the name and --not-run"
        )
    return [], ""


def _way_on(link: Link, direction: str, is_recorded: bool) -> str:
    """The command that brings a migration to its end which has stopped part way. Django runs only what its own record
    asks for, and going the wrong way deletes what is there."""
    app, name = link.key
    if direction == "up" and is_recorded:
        return "`manage.py clickhouse repair` goes on with it"
    if direction == "up":
        return f"`manage.py migrate {app} {name}` goes on with it"
    if is_recorded:
        return f"`manage.py migrate {app} {link.previous}` goes on with it"
    return (
        "Django does not have it as applied, so it does not go on with it. Look at the tables. When nothing of it is "
        f"left, say `manage.py clickhouse settle {link.id} --not-run`, and when all of it is there, --done"
    )


@dataclass
class Turn:
    """What a function of ``RunPython`` gets as ``clickhouse``."""

    #: A clickhouse-connect client for the database of the migrations.
    client: Any
    _app_label: str
    _tables: Tables = field(repr=False)

    def table(self, name: str, app_label: str | None = None) -> TableState | ViewState:
        """A table as it was at this point: its ``db_table``, ``columns``, ``order_by`` and so on."""
        app = app_label or self._app_label
        found = self._tables.get((app, name.lower()))
        if found is None:
            raise LookupError(f"The app {app} has no ClickHouse table {name} at this point")
        return found


def revive(connection: Any) -> None:
    """Give up a relational connection that has ended meanwhile, so that Django opens a new one.

    A step can take hours. A server, a proxy or a firewall may not keep a silent connection for so long. One that
    still works stays, with everything that the session has.
    """
    if connection.connection is None or connection.in_atomic_block:
        return
    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            cursor.fetchone()
    except Error:
        connection.close()
        if hasattr(connection, "close_pool"):
            # The idle ones of the pool have been silent for as long.
            connection.close_pool()


_sessions: dict[str, Session] = {}


def end(alias: str) -> None:
    """The command is over."""
    _sessions.pop(alias, None)


def start(connection: Any, plan: Plan, write: Callable[[str], None], **options: Any) -> None:
    """Before ``migrate`` changes anything."""
    end(connection.alias)
    refuse_what_cannot_run(connection, plan)
    has_ours = any(is_ours(migration) for migration, _ in plan)
    if not has_ours and not any(map(is_ours, MigrationExecutor(connection).loader.disk_migrations.values())):
        return
    settings = conf.load()
    if settings.is_off:
        return
    session = Session(connection, settings)
    session.write = write
    for name, value in options.items():
        setattr(session, name, value)
    if conf.is_testing():
        from django_keephouse import testing

        testing.prepare(session)
    ledger = session.prepare(plan)
    ours = [(session.links[key], back) for key, back in _keys(plan) if key in session.links]
    if ours:
        session.look_ahead(ours)
    if ledger is not None and not ledger.emptied:
        session.adopt(ledger)
    for link, backwards in ours:
        for danger in link.dangers(backwards):
            write(f"  {'Taking back ' if backwards else ''}{link.migration}: {danger}\n")
    _sessions[connection.alias] = session


def refuse_what_cannot_run(connection: Any, plan: Plan) -> None:
    """What the plan alone says against itself."""
    wrong = [problem for migration, _ in plan for problem in problems(migration)]
    if wrong:
        raise Refused(". ".join(wrong) + ". Nothing has changed", rule="mixed-migration")
    if not any(is_ours(migration) for migration, _ in plan):
        return
    if connection.in_atomic_block:
        raise in_transaction()
    no_way_back = [m for m, back in plan if back and not all(o.reversible for o in m.operations)]
    if no_way_back:
        raise irreversible(no_way_back)


def in_transaction() -> Refused:
    return Refused(
        "migrate runs in a transaction, which would keep its locks in the relational database for as long as "
        "ClickHouse works. Nothing has changed",
        rule="in-transaction",
        fix="Call migrate outside transaction.atomic()",
    )


def run(migration: Migration, connection: Any, project_state: Any, script: Script, backwards: bool) -> None:
    """Called by Django for each migration."""
    if connection.alias != conf.alias():
        return
    wrong = problems(migration)
    if wrong:
        raise Refused(". ".join(wrong), rule="mixed-migration")
    if connection.in_atomic_block:
        raise in_transaction()
    settings = conf.load()
    if settings.is_off:
        return
    key = (migration.app_label, migration.name)
    session = _sessions.get(connection.alias)
    if session is None or key not in session.pending or session.settings != settings:
        # Somebody uses Django's executor without the command.
        session = Session(connection, settings)
        if key not in session.links:
            raise Refused(f"{migration} is not in the graph of the project's migrations", rule="unknown-migration")
        if conf.is_testing():
            from django_keephouse import testing

            testing.prepare(session)
        session.look_ahead([(session.links[key], backwards)])
        session.adopt(session.ledger())
    session.run(session.links[key], project_state, backwards)
