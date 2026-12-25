"""Whether migrations lead to the declared tables. The engine's own generator says it, and not this package."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

from . import servers
from .project import Project

_DUMP = """
import json
from django.db import connection
from django.db.migrations.executor import MigrationExecutor
from django_keephouse import history, tables
from django_keephouse.state import TableState

found = []
for link in history.links(MigrationExecutor(connection)).values():
    up = "\\n".join(link.forwards.lines())
    down = None if link.backwards is None else "\\n".join(link.backwards.lines())
    found.append([link.id, up, down])

def column(name, it):
    kind, text = it.value or (None, None)
    made = {"name": name, "type": it.type, "codec": it.codec, "ttl": it.ttl, "comment": it.comment}
    if kind:
        made[kind.lower()] = text or ""
    return made

declared = {"format": 1, "tables": [], "materialized_views": []}
for state in tables.declared().values():
    if isinstance(state, TableState):
        declared["tables"].append({
            "name": state.db_table, "engine": state.engine, "order_by": state.order_by,
            "primary_key": state.primary_key, "partition_by": state.partition_by, "ttl": state.ttl,
            "settings": state.settings, "comment": state.comment,
            "columns": [column(*item) for item in state.columns.items()],
            "indexes": [{"name": i.name, "expression": i.expression, "type": i.type, "granularity": i.granularity}
                        for i in state.indexes],
            "projections": [{"name": p.name, "query": p.query} for p in state.projections],
        })
    else:
        declared["materialized_views"].append({"name": state.db_table, "to": state.to, "query": state.query})
print(json.dumps({"migrations": found, "schema": declared}))
"""

EMPTY = {"format": 1, "tables": [], "materialized_views": []}


def dump(project: Project) -> dict[str, Any]:
    return json.loads(project.python(_DUMP))


def missing(files: list[str], schema: dict[str, Any], server: servers.ClickHouse | None = None) -> dict[str, Any]:
    """What the files lack: steps, questions and notes. All of them are empty when the files are right."""
    server = server or servers.clickhouse()
    program = Path(os.environ["DJANGO_KEEPHOUSE_ENGINE"]).with_name("judge")
    question = json.dumps({"url": server.url, "database": "default", "files": files, "schema": schema})
    done = subprocess.run([program], input=question, capture_output=True, text=True, timeout=300, check=False)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


NOTHING = {"steps": [], "questions": [], "notes": []}


def assert_leads_to_declared_tables(project: Project) -> None:
    """Forwards, all the way back, and forwards again."""
    found = dump(project)
    up = [migration[1] for migration in found["migrations"]]
    down = [migration[2] for migration in reversed(found["migrations"])]
    assert missing(up, found["schema"]) == NOTHING
    if None not in down:
        assert missing(up + down, EMPTY) == NOTHING
        assert missing(up + down + up, found["schema"]) == NOTHING
