"""Starts the engine, a program that comes with this package, and talks with it.

The engine is what changes ClickHouse. It holds the lock, writes the ledger and looks at every replica. Its input
stays open while it works. When this process dies, the input closes and the engine stops at a point from which the
next run goes on.
"""

from __future__ import annotations

import contextlib
import importlib.metadata
import json
import os
import shutil
import subprocess
import sysconfig
import threading
from collections import deque
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import IO, Any

from django_keephouse.conf import Settings
from django_keephouse.errors import BY_CODE, ClickHouseError, Stopped

NAME = "django-keephouse"
_INSTALL = "Install the wheel of django-keephouse for this platform, or let DJANGO_KEEPHOUSE_ENGINE name the program"

Event = dict[str, Any]


def path() -> str:
    """Where the engine is."""
    chosen = os.environ.get("DJANGO_KEEPHOUSE_ENGINE")
    if chosen:
        return chosen
    file = NAME + (".exe" if os.name == "nt" else "")
    places: list[Path] = []
    with contextlib.suppress(importlib.metadata.PackageNotFoundError):
        installed = importlib.metadata.distribution(NAME)
        places += [Path(str(entry.locate())) for entry in installed.files or () if entry.name == file]
    # After `pip install --target` the list of files names another place.
    places += [Path(sysconfig.get_path("scripts")) / file, Path(__file__).resolve().parent.parent / "bin" / file]
    for place in places:
        if place.is_file():
            # A folder on the path may be a relative one, and the project may change its working directory.
            return str(place.absolute())
    found = shutil.which(file)
    if found:
        return found
    raise ClickHouseError(
        "The engine of django-keephouse is not installed",
        rule="no-engine",
        fix=_INSTALL,
    )


def _ignore(event: Event) -> None:
    pass


def _do_nothing() -> None:
    pass


def _decline(event: Event) -> bool:
    return False


def call(
    verb: str | dict[str, Any],
    settings: Settings | None = None,
    chain: Sequence[dict[str, Any]] = (),
    *,
    leave_behind: Sequence[str] = (),
    wait: int | None = None,
    on_event: Callable[[Event], None] = _ignore,
    on_ready: Callable[[], None] = _do_nothing,
    on_turn: Callable[[Event], bool] = _decline,
) -> dict[str, Any]:
    """Let the engine do one thing and return its answer.

    ``on_event`` gets what it reports on the way. ``on_ready`` is called before the ledger says that code of the user
    has begun, and ``on_turn`` when it is this side's turn. It says whether it did its part.
    """
    job: dict[str, Any] = {"verb": verb, "chain": list(chain), "leave_behind": list(leave_behind)}
    if settings is not None:
        job["server"] = settings.server()
        job["wait"] = settings.lock_wait if wait is None else wait
    program = path()
    try:
        process = subprocess.Popen(  # noqa: S603
            [program], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE
        )
    except OSError as error:
        raise ClickHouseError(
            f"The engine {program} does not start: {error.strerror}", rule="no-engine", fix=_INSTALL
        ) from error
    return _Conversation(process).run(json.dumps(job), on_event, on_ready, on_turn)


class _Conversation:
    def __init__(self, process: subprocess.Popen[bytes]) -> None:
        self.process = process
        self.last_words: deque[bytes] = deque(maxlen=20)
        self.trouble: BaseException | None = None

    def run(
        self,
        job: str,
        on_event: Callable[[Event], None],
        on_ready: Callable[[], None],
        on_turn: Callable[[Event], bool],
    ) -> dict[str, Any]:
        errors = threading.Thread(target=self._listen, args=(self.process.stderr,), daemon=True)
        errors.start()
        self._say(job)
        end: Event | None = None
        try:
            while end is None:
                try:
                    line = self._stdout().readline()
                    if not line:
                        break
                    event = _parsed(line)
                    if event["event"] in ("end", "failed"):
                        end = event
                    elif self.trouble is None:
                        if event["event"] == "ready":
                            on_ready()
                            self._say('"go"')
                        elif event["event"] in ("python", "repair"):
                            if event["event"] == "python":
                                # First of all. An engine that has not read this knows that the code did not run.
                                self._say('"begun"')
                            self._say('"go"' if on_turn(event) else '"no"')
                        else:
                            on_event(event)
                except BaseException as error:
                    if self.trouble is not None and isinstance(error, KeyboardInterrupt):
                        # The second one means it.
                        self.process.kill()
                        raise
                    self.trouble = self.trouble or error
                    # The engine stops in good order: it looks at what is under way and gives the lock back.
                    self._hang_up()
        finally:
            self._hang_up()
            code = self.process.wait()
            errors.join(timeout=5)
            self._stdout().close()
        if self.trouble is not None:
            raise self.trouble
        if end is None:
            said = b"".join(self.last_words).decode(errors="replace").strip()
            raise Stopped(
                f"The engine ended without a word (exit code {code}){': ' + said if said else ''}",
                rule="engine-gone",
                fix="Run the same command again. It goes on from where this one stopped",
            )
        if end["event"] == "failed":
            raise failure(end)
        result: dict[str, Any] = end["result"]
        return result

    def _stdout(self) -> IO[bytes]:
        stream = self.process.stdout
        if stream is None:
            raise ValueError("the engine has no output")
        return stream

    def _listen(self, stream: IO[bytes] | None) -> None:
        for line in stream or ():
            self.last_words.append(line)

    def _say(self, line: str) -> None:
        # An engine that is gone says why in its output, or says nothing.
        with contextlib.suppress(OSError, ValueError):
            if self.process.stdin is not None:
                self.process.stdin.write(line.encode() + b"\n")
                self.process.stdin.flush()

    def _hang_up(self) -> None:
        with contextlib.suppress(OSError, ValueError):
            if self.process.stdin is not None:
                self.process.stdin.close()


def _parsed(line: bytes) -> Event:
    with contextlib.suppress(ValueError):
        event = json.loads(line)
        if isinstance(event, dict) and "event" in event:
            return event
    raise ClickHouseError(
        "The program that should be the engine of django-keephouse says something else",
        rule="no-engine",
        fix=_INSTALL,
    )


def plain(message: str) -> str:
    """The engine names the commands of ``kh``, and here they are those of ``manage.py``."""
    message = message.replace("kh migrate apply", "manage.py migrate").replace(
        "kh migrate make", "manage.py makemigrations"
    )
    message = (
        message.replace("kh migrate ", "manage.py clickhouse ")
        .replace(
            "name it as a host to leave behind and",
            "name it, `migrate --clickhouse-leave-behind HOST` or `clickhouse ... --leave-behind HOST`, and",
        )
        .replace("Give the address of every host", "KEEPHOUSE['URLS'] has to have the address of every host")
        .replace("the grants in docs/migrations.md", "the grants under Rights in this package's README")
        .replace("a rebuild in docs/migrations.md", "a copy of a table, under Rights in this package's README")
    )
    # Messages of a server can hold values that anybody has sent to the application.
    return "".join(c if c.isprintable() or c in "\n\t" else "\N{REPLACEMENT CHARACTER}" for c in message)


def failure(event: Event) -> ClickHouseError:
    """The exception for the engine's last words."""
    kind = BY_CODE.get(event["exit_code"], ClickHouseError)
    message = plain(event["message"])
    if event.get("migration") and event.get("step"):
        message = f"{event['migration']}, step {event['step']}: {message}"
    fix = event.get("fix")
    if kind is Stopped and not fix:
        fix = "Run the same command again. It goes on from where this one stopped"
    return kind(message, rule=event["rule"], fix=plain(fix) if fix else None)
