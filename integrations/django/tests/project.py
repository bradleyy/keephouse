"""A Django project in a folder of its own, driven the way a person drives it: with ``manage.py``."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent

_SETTINGS = """
import json, os
from pathlib import Path
BASE_DIR = Path(__file__).resolve().parent
_given = json.loads(BASE_DIR.joinpath("settings.json").read_text())
SECRET_KEY = "tests"
INSTALLED_APPS = _given["apps"]
DATABASES = _given["databases"]
KEEPHOUSE = _given["keephouse"]
if KEEPHOUSE is None:
    del KEEPHOUSE
USE_TZ = True
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
if any("mysql" in database["ENGINE"] for database in DATABASES.values()):
    import pymysql
    # Django asks for a version of mysqlclient, and PyMySQL says a lower one.
    pymysql.version_info = (2, 2, 7, "final", 0)
    pymysql.install_as_MySQLdb()
"""

_MANAGE = """
import os, sys
if __name__ == "__main__":
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "settings")
    from django.core.management import execute_from_command_line
    execute_from_command_line(sys.argv)
"""


class Done:
    """What a command has said, and how it ended."""

    def __init__(self, code: int, out: str, err: str) -> None:
        self.code, self.out, self.err = code, out, err
        self.text = out + err

    def __repr__(self) -> str:
        return f"exit code {self.code}\n--- out\n{self.out}\n--- err\n{self.err}"


class Project:
    def __init__(self, folder: Path, clickhouse: Any, database: str, *, cluster: str | None = None,
                 databases: dict[str, Any] | None = None, apps: tuple[str, ...] = ("shop",)) -> None:
        self.folder = folder
        self.server = clickhouse
        self.database = database
        self.cluster = cluster
        self.settings: dict[str, Any] = {
            "apps": ["django_keephouse", "django.contrib.contenttypes", "django.contrib.auth", *apps],
            "databases": databases or {"default": {"ENGINE": "django.db.backends.sqlite3", "NAME": str(folder / "db.sqlite3")}},
            "keephouse": {"URLS": [clickhouse.url] if clickhouse else ["http://127.0.0.1:1"], "DATABASE": database,
                          "CLUSTER": cluster, "LOCK_WAIT": 60},
        }
        self.write("settings.py", _SETTINGS)
        self.write("manage.py", _MANAGE)
        self.save()
        for app in apps:
            self.write(f"{app}/__init__.py", "")
            self.write(f"{app}/migrations/__init__.py", "")

    def save(self) -> None:
        self.write("settings.json", json.dumps(self.settings))

    def write(self, name: str, text: str) -> Path:
        path = self.folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(text).lstrip("\n"))
        # Two versions of a file in the same second have the same .pyc otherwise.
        for old in path.parent.glob(f"__pycache__/{path.stem}.*"):
            old.unlink()
        return path

    def models(self, text: str, app: str = "shop") -> None:
        head = "from django.db import models\nfrom django_keephouse import tables\nfrom django_keephouse.tables import SQL, Column, Index, Projection\n"
        self.write(f"{app}/models.py", head + textwrap.dedent(text))

    def environment(self, **more: str) -> dict[str, str]:
        found = {k: v for k, v in os.environ.items() if not k.startswith(("PYTEST_", "DJANGO_SETTINGS", "COV_"))}
        return {**found, "PYTHONDONTWRITEBYTECODE": "1", "PYTHONUNBUFFERED": "1", "TZ": "UTC", **more}

    def popen(self, *args: str, **more: Any) -> subprocess.Popen[str]:
        options = {"stdin": subprocess.DEVNULL, "stdout": subprocess.PIPE, "stderr": subprocess.PIPE, **more}
        return subprocess.Popen([sys.executable, "manage.py", *args], cwd=self.folder, env=self.environment(), text=True,
                                **options)

    def run(self, *args: str, answers: str | None = None, timeout: float = 300, env: dict[str, str] | None = None) -> Done:
        done = subprocess.run([sys.executable, "manage.py", *args], cwd=self.folder, env=self.environment(**(env or {})),
                              input=answers, stdin=subprocess.DEVNULL if answers is None else None, capture_output=True,
                              text=True, timeout=timeout, check=False)
        return Done(done.returncode, done.stdout, done.stderr)

    def ok(self, *args: str, **more: Any) -> str:
        done = self.run(*args, **more)
        assert done.code == 0, f"manage.py {' '.join(args)}: {done}"
        return done.out

    def python(self, code: str, **more: Any) -> str:
        """Run code with Django set up."""
        done = subprocess.run([sys.executable, "-c", "import os, django\nos.environ['DJANGO_SETTINGS_MODULE'] = 'settings'\n"
                               "django.setup()\n" + textwrap.dedent(code)], cwd=self.folder, env=self.environment(),
                              capture_output=True, text=True, timeout=300, check=False, **more)
        assert done.returncode == 0, done.stderr
        return done.stdout

    # What is there

    def sql(self, sql: str) -> str:
        return self.server.sql(sql, self.database)

    def tables(self) -> list[str]:
        return self.sql("SELECT name FROM system.tables WHERE database = currentDatabase() ORDER BY name").split()

    def columns(self, table: str) -> dict[str, str]:
        query = f"SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '{table}' ORDER BY position"
        return dict(line.split("\t") for line in self.sql(query).splitlines())

    def shapes(self) -> dict[str, str]:
        """Every table as the server writes it, without what is another one each time."""
        query = "SELECT name, create_table_query FROM system.tables WHERE database = currentDatabase() ORDER BY name FORMAT JSONEachRow"
        found = {}
        for line in self.sql(query).splitlines():
            row = json.loads(line)
            text = re.sub(r"UUID '[^']*'|ReplicatedMergeTree\('[^']*', '[^']*'\)", "", row["create_table_query"])
            found[row["name"]] = text.replace(self.database, "DB")
        return found

    def migrations(self, app: str = "shop") -> list[str]:
        return sorted(path.stem for path in (self.folder / app / "migrations").glob("0*.py"))

    def migration(self, name: str, app: str = "shop") -> str:
        [path] = (self.folder / app / "migrations").glob(f"{name}*.py")
        return path.read_text()

    def write_migration(self, name: str, body: str, app: str = "shop") -> Path:
        head = "from django_keephouse import migrations, tables\nfrom django_keephouse.tables import SQL, Column\n\n"
        return self.write(f"{app}/migrations/{name}.py", head + textwrap.dedent(body))

    def recorded(self, app: str = "shop") -> list[str]:
        """What Django has as applied."""
        shown = self.ok("showmigrations", app)
        return re.findall(r"\[X\] (\w+)", shown)

    def ledger(self) -> dict[str, dict[str, Any]]:
        """What ClickHouse has."""
        done = self.run("clickhouse", "status", "--json")
        return {row["id"]: row for row in json.loads(done.out)["migrations"]}

    def applied(self) -> list[str]:
        return [name for name, row in self.ledger().items() if row["state"] == "applied"]

    def record(self, event: str, migration: str = "", direction: str = "", **detail: Any) -> None:
        """Write into the ledger what another run would write now."""
        last, epoch = self.server.sql(
            f"SELECT max(seq), max(epoch) FROM keephouse.migrations WHERE scope = '{self.database}'").split()
        row = {"scope": self.database, "seq": int(last) + 1, "epoch": int(last) + 1 if event == "locked" else int(epoch),
               "run": "another", "event": event, "migration": migration, "direction": direction, "step": 0}
        more = {"migration": migration} if migration else {}
        row["detail"] = json.dumps({"event": event, **more, **detail})
        self.server.sql(f"INSERT INTO keephouse.migrations ({', '.join(row)}) FORMAT JSONEachRow {json.dumps(row)}")
