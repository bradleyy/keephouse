"""``manage.py clickhouse``: looks at ClickHouse, and settles what ``migrate`` cannot decide."""

from __future__ import annotations

import json
import sys
from datetime import datetime
from typing import Any

from django.core.exceptions import ImproperlyConfigured
from django.core.management.base import BaseCommand, CommandError
from django.db import Error, connections
from django.db.migrations.exceptions import BadMigrationError, InconsistentMigrationHistory, NodeNotFoundError

from django_keephouse import conf, engine, history
from django_keephouse.errors import ClickHouseError, Refused

FORMAT = 1
#: What is wrong with the project, and not with this program.
_THEIRS = (
    CommandError,
    ImproperlyConfigured,
    Error,
    BadMigrationError,
    InconsistentMigrationHistory,
    NodeNotFoundError,
)
_WORK = {
    "little": "rewrites small parts",
    "columns": "rewrites columns",
    "table": "rewrites the table",
    "unknown": "nobody can say what it rewrites",
}


class Command(BaseCommand):
    """The verbs ``plan``, ``status``, ``check``, ``repair`` and ``settle``."""

    help = "Look at the migrations in ClickHouse, bring hosts up to date, and settle what only a person can know."
    requires_system_checks = ()

    def add_arguments(self, parser: Any) -> None:
        verbs = parser.add_subparsers(dest="verb", required=True, metavar="VERB")
        common = {"called_from_command_line": getattr(self, "_called_from_command_line", False)}

        def verb(name: str, text: str) -> Any:
            made = verbs.add_parser(name, help=text, description=text, **common)
            made.add_argument("--json", action="store_true", help="Print JSON, one object on each line.")
            made.add_argument(
                "--leave-behind",
                action="append",
                default=[],
                metavar="HOST",
                help="Do without this host, which is down.",
            )
            return made

        plan = verb("plan", "Say what `migrate` would do in ClickHouse and what it costs. Changes nothing.")
        plan.add_argument("app_label", nargs="?", help="As for `migrate`.")
        plan.add_argument(
            "migration_name", nargs="?", help="As for `migrate`, with `zero` for the way back to nothing."
        )
        verb("status", "Show each migration as Django and as ClickHouse has it.")
        verb("check", "Compare the hosts with the migrations and with each other. Exits with 2 if something is wrong.")
        repair = verb("repair", "Bring hosts up to date that missed a migration, or a ClickHouse that is new.")
        repair.add_argument("--plan", action="store_true", help="Show what it would do, and do nothing.")
        repair.add_argument("-y", "--yes", action="store_true", help="Do not ask.")
        repair.add_argument(
            "--confirm", metavar="DATABASE", help="With --yes, agree to deleting data in this database."
        )
        settle = verb(
            "settle",
            "Say what is true about a migration, or a step of it, when nobody else can tell. "
            "Cleans up after a copy of a table that you give up.",
        )
        settle.add_argument("migration", help="Such as shop/0002_sku, or shop/0005_totals#2 for one part of it.")
        settle.add_argument("--step", type=int, help="Only this step, counted from 1.")
        ruling = settle.add_mutually_exclusive_group(required=True)
        there = "Every host has it. For a migration that was being taken back: nothing of that has happened."
        gone = "No host has any of it. For a migration that was being taken back: all of it is gone."
        ruling.add_argument("--done", action="store_true", help=there)
        ruling.add_argument("--not-run", action="store_true", help=gone)
        for one in (plan, repair, settle):
            one.add_argument("--wait", type=int, metavar="SECONDS", help="How long to wait for another run.")

    def handle(self, *args: Any, **options: Any) -> None:
        self.json = options["json"]
        try:
            session = history.Session(connections[conf.alias()])
            session.leave_behind = options["leave_behind"]
            session.wait = options.get("wait")
            session.write = self._note
            getattr(self, f"_{options['verb']}")(session, options)
        except _THEIRS as error:
            if not isinstance(error, ClickHouseError):
                rule = "configuration" if isinstance(error, ImproperlyConfigured) else "error"
                error = ClickHouseError(str(error).strip() or type(error).__name__, rule=rule)
            if not self.json:
                raise error from error.__cause__
            self._object(
                {
                    "event": "failed",
                    "rule": error.rule,
                    "message": error.message,
                    "fix": error.fix,
                    "exit_code": error.returncode,
                }
            )
            sys.exit(error.returncode)

    # Output

    def _text(self, text: str) -> None:
        if not self.json:
            self.stdout.write(engine.plain(text))

    def _object(self, value: dict[str, Any]) -> None:
        if self.json:
            self.stdout.write(json.dumps({"format": FORMAT, **value}, default=str))

    def _note(self, text: str) -> None:
        # Progress is for people. With --json it goes where it disturbs no program.
        stream = self.stderr if self.json else self.stdout
        stream.write(engine.plain(text), ending="")
        stream.flush()

    def _unchecked(self, found: list[dict[str, str]]) -> None:
        for one in found:
            self._text(f"not checked: {one['subject']}: {one['reason']}")

    # Verbs

    def _plan(self, session: history.Session, options: dict[str, Any]) -> None:
        targets = history.targets(session.executor.loader, options["app_label"], options["migration_name"])
        plan = session.executor.migration_plan(targets)
        history.refuse_what_cannot_run(session.connection, plan)
        ours = [(session.links[key], back) for key, back in history._keys(plan) if key in session.links]
        session.prepare(plan)
        if not ours:
            self._text("Nothing to do in ClickHouse.")
            self._object({"migrations": [], "warnings": [], "refusals": []})
            return
        found = session.plan(ours)
        for warning in found["warnings"]:
            self._text(f"Warning: {warning}")
        for migration in found["migrations"]:
            self._text(f"{migration['id']}{', from where it stopped' if migration['resumes'] else ''}")
            for number, step in enumerate(migration["steps"], 1):
                self._step(step, number)
        self._object(found)
        if found["refusals"] and self.json:
            sys.exit(Refused.code)
        history.refuse(found)

    def _step(self, step: dict[str, Any], number: int) -> None:
        work = [_WORK[step["rewrites"]]] if step.get("rewrites") in _WORK else []
        cost = step.get("cost") or {}
        if work:
            work += [f"{cost['rows']} rows"] if cost.get("rows") is not None else []
            work += [_size(cost["bytes"])] if cost.get("bytes") is not None else []
            work += [f"about {cost['seconds']} s"] if cost.get("seconds") is not None else []
        details = f" ({', '.join(work)})" if work else ""
        self._text(f"  {number}. {step['title']}{details}")
        if step.get("destroys"):
            self._text("     This cannot be undone")
        if step.get("unsettled"):
            self._text("     An earlier run did not see how this ended, so that is looked up first")
        for note in step.get("notes", ()):
            self._text(f"     {note}")

    def _status(self, session: history.Session, options: dict[str, Any]) -> None:
        ledger = session.ledger()
        recorded = session.recorded()
        rows = []
        for link in session.links.values():
            row = {**ledger.migrations[link.id], "django": link.key in recorded}
            del row["ruling"]
            rows.append(row)
            is_at_work = row["state"] == "partly" and ledger.at_work is not None
            differs = ledger.is_applied(link) is not row["django"] and not is_at_work
            in_django = "applied" if row["django"] else "pending"
            self._row(row, f"{in_django} in Django", "  <- they do not agree" if differs else "")
            if row["stopped"]:
                self._text(f"              {_where(row['stopped'], link.id, is_at_work)}")
            elif row["state"] == "partly" and not is_at_work:
                doing = "taken back" if row["direction"] == "down" else "applied"
                self._text(f"              only partly {doing}: the run was cut off")
        for other in ledger.others:
            row = {**other, "django": tuple(other["id"].split("/", 1)) in recorded}
            del row["is_left_over"]
            rows.append(row)
            self._row(row, "unknown to this project", "")
            if row["stopped"]:
                self._text(f"              {_where(row['stopped'], other['id'], ledger.at_work is not None)}")
        if not rows:
            self._text("This project has no migrations of ClickHouse tables.")
        if ledger.at_work:
            self._text(f"At work: {ledger.at_work}")
        self._unchecked(ledger.unchecked)
        self._object(
            {
                "cluster": session.settings.cluster,
                "database": session.settings.database,
                "migrations": rows,
                "holder": ledger.holder,
                "unchecked": ledger.unchecked,
            }
        )
        if ledger.emptied:
            self.stderr.write(engine.plain(f"Warning: {ledger.emptied['message']}\n{ledger.emptied['fix']}"))
        if ledger.unchecked:
            sys.exit(1)

    def _row(self, row: dict[str, Any], other_record: str, end: str) -> None:
        at = f"  {datetime.fromisoformat(row['applied_at']):%Y-%m-%d %H:%M} UTC" if row["applied_at"] else ""
        word = ", by word" if row["by_word"] else ""
        state = row["state"].replace("-", " ")
        self._text(f"{state:<13} in ClickHouse, {other_record}  {row['id']}{at}{word}{end}")

    def _check(self, session: history.Session, options: dict[str, Any]) -> None:
        def warn(event: engine.Event) -> None:
            if event["event"] == "warning":
                self.stderr.write(engine.plain(f"Warning: {event['message']}"))

        found = session.call("check", on_event=warn)
        findings = found["findings"]
        ledger = session.ledger()
        words, fix = history.differences(session.links.values(), ledger, session.recorded(), ())
        wrong = [("out-of-step", "Django and ClickHouse", text, fix) for text in words]
        if ledger.emptied:
            emptied = ledger.emptied["message"], ledger.emptied["fix"]
            wrong.insert(0, ("database-emptied", session.settings.database, *emptied))
        for rule, subject, message, way_out in wrong:
            findings.append(
                {
                    "check": f"migrations/{rule}",
                    "severity": "critical",
                    "subject": subject,
                    "message": message,
                    "evidence": [],
                    "fix": way_out,
                }
            )
        for finding in findings:
            self._text(f"{finding['severity']}: {finding['subject']}: {finding['message']} [{finding['check']}]")
            for line in finding.get("evidence") or ():
                self._text(f"    {line}")
            if finding.get("fix"):
                self._text(f"    {finding['fix']}")
        self._unchecked(found["unchecked"])
        if not findings and not found["unchecked"]:
            self._text("No problems found.")
        self._object({"findings": findings, "unchecked": found["unchecked"]})
        if any(finding["severity"] != "info" for finding in findings):
            sys.exit(2)
        if found["unchecked"]:
            sys.exit(1)

    def _repair(self, session: history.Session, options: dict[str, Any]) -> None:
        ledger = session.ledger()
        if ledger.emptied:
            raise Refused(
                engine.plain(ledger.emptied["message"]),
                rule=ledger.emptied["rule"],
                fix=engine.plain(ledger.emptied["fix"]),
            )
        is_shown = False

        def agree(event: dict[str, Any]) -> bool:
            nonlocal is_shown
            is_shown = True
            self._text(event["text"])
            if options["plan"]:
                return False
            gaps = event["shown"]["gaps"]
            destroys = any(gap["remedy"].get("destroys") for gap in gaps)
            self._consent(session, options, destroys)
            return True

        found = session.call("repair", on_event=session.report, on_turn=agree)
        if found["outcome"]:
            for done in found["outcome"]["done"]:
                self._text(f"{done['host']}: {done['statement']}")
        if found["text"] and (found["outcome"] or not is_shown):
            # Without a question there may still be something that only a person can do.
            self._text(found["text"])
        ran = self._run_what_is_missing(session, options)
        refused = found.get("refused")
        if refused and not ran:
            message, fix = engine.plain(refused["message"]), refused.get("fix")
            raise Refused(message, rule=refused["rule"], fix=engine.plain(fix) if fix else None)
        unchecked = []
        if refused:
            reason = f"{refused['message']}. {refused.get('fix') or ''}".strip()
            unchecked.append({"subject": "whether anything else is missing", "reason": reason})
        self._unchecked(unchecked)
        self._object({"shown": found["shown"], "outcome": found["outcome"], "migrations": ran, "unchecked": unchecked})
        if not options["plan"] and (unchecked or found.get("is_left")):
            sys.exit(1)

    def _run_what_is_missing(self, session: history.Session, options: dict[str, Any]) -> list[str]:
        """What Django has as applied and ClickHouse does not, as when ClickHouse is new."""
        ledger, recorded = session.ledger(), session.recorded()
        missing = [link for link in session.links.values() if link.key in recorded and not ledger.is_applied(link)]
        if not missing:
            return []
        for link in missing:
            if ledger.half(link) == "down":
                words, fix = history.differences([link], ledger, recorded, ())
                raise Refused(". ".join(words), rule="half-way", fix=fix)
        self._text("Django has these as applied, and ClickHouse does not:")
        for link in missing:
            self._text(f"  {link.id}{', from where it stopped' if ledger.half(link) else ''}")
            for danger in link.dangers(backwards=False):
                self._text(f"     {danger}")
        if options["plan"]:
            return [link.id for link in missing]
        self._consent(session, options, destroys=False)
        session.adopt(ledger)
        for link in missing:
            self._note(f"  Applying {link.id}...")
            state = session.executor.loader.project_state(link.key, at_end=False)
            session.run(link, state, backwards=False, again=True)
            self._note(" OK\n")
        return [link.id for link in missing]

    def _consent(self, session: history.Session, options: dict[str, Any], destroys: bool) -> None:
        """Ask, unless the options have agreed. Data that cannot come back needs the name of its database."""
        database = session.settings.database
        confirm = options["confirm"]
        if confirm is not None and confirm != database:
            raise Refused(
                f"--confirm says `{confirm}`, and this is about the database `{database}`", rule="not-confirmed"
            )
        if options["yes"] and (not destroys or confirm):
            return
        if self.json or not sys.stdin.isatty() or not sys.stdout.isatty():
            needed = f"--yes --confirm {database}" if destroys else "--yes"
            raise Refused("Nobody can be asked here. Nothing has changed", rule="not-confirmed", fix=f"Say {needed}")
        if destroys:
            agreed = input(f"This deletes data. To go ahead, type {database}: ") == database
        else:
            agreed = input("Go ahead? Type yes: ") == "yes"
        if not agreed:
            raise Refused("Nobody agreed. Nothing has changed", rule="not-confirmed")

    def _settle(self, session: history.Session, options: dict[str, Any]) -> None:
        name = options["migration"]
        if "/" not in name and "." in name:
            name = name.replace(".", "/", 1)
        base = name.partition("#")[0]
        ledger = session.ledger()
        others = {other["id"] for other in ledger.others}
        # What a squashed migration replaces is still in the ledger, and nothing else shows it.
        others |= {id_ for link in session.links.values() for id_ in link.replaced_ids()}
        if base not in ledger.migrations and base not in others:
            known = ", ".join(ledger.migrations) or "none"
            raise CommandError(f"There is no migration {base} of ClickHouse tables. There are: {known}")
        done = options["done"]
        answer = session.call({"settle": {"id": name, "step": options["step"], "done": done}})
        what = f"step {options['step']} of {name}" if options["step"] is not None else name
        word = "done" if done else "not-run"
        is_new = bool(answer["settled"])
        self._text(f"Noted: {what} counts as {word}" if is_new else f"Nothing to note: {what} is {word} already")
        self._object({"migration": name, "step": options["step"], "ruling": word, "changed": is_new})


def _where(stopped: dict[str, Any], migration: str, is_at_work: bool) -> str:
    """Where in a migration its run is, or was when it ended."""
    part = stopped["migration"] if stopped["migration"] != migration else None
    step = f"step {stopped['step']}" if stopped.get("step") else None
    place = ", ".join(word for word in (part, step) if word)
    problem = stopped.get("problem")
    # A step that is done and has no problem is the last one that ended. A part belongs to one that has not.
    at = "at" if stopped["unsettled"] or problem or stopped.get("part") else "after"
    # Of code that has begun, the ledger never knows more until it has ended.
    if is_at_work and (problem is None or problem["rule"] == "half-way"):
        return f"at work {'on' if at == 'at' else at} {place}"
    return f"stopped {at} {place}: {problem['message'] if problem else 'the run was cut off'}"


def _size(count: int) -> str:
    value, unit = float(count), "bytes"
    for bigger in ("KiB", "MiB", "GiB", "TiB"):
        if value < 10 * 1024:
            break
        value, unit = value / 1024, bigger
    return f"{value:.0f} {unit}"
