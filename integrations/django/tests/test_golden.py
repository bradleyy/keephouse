"""An applied migration keeps its meaning with every later version of this package."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

from .chain import RELEASES
from .judge import dump
from .project import Project

GOLDEN = Path(__file__).parent / "golden"


def script(project: Project) -> str:
    found = []
    for name, up, down in dump(project)["migrations"]:
        found.append(f"-- {name}, forwards\n{up}\n\n-- {name}, backwards\n{down}\n")
    return "\n".join(found)


@pytest.mark.skipif("KEEPHOUSE_WRITE_GOLDEN" not in os.environ, reason="writes the files that must never change")
def test_write_golden(offline):
    if GOLDEN.exists():
        pytest.fail(f"{GOLDEN} is there. What it holds is applied somewhere, so nothing may change it")
    for release in RELEASES:
        offline.models(release.models)
        offline.ok("makemigrations", "--name", release.name, answers=release.answers)
    offline.write_migration(f"{len(offline.migrations()) + 1:04}_by_hand", f"""
        class Migration(migrations.Migration):
            format = 1
            dependencies = [("shop", "{offline.migrations()[-1]}")]
            operations = [
                migrations.RemoveColumn("Sale", "price"),
                migrations.AddColumn("Sale", "price", Column("Float64")),
                migrations.RunSQL("OPTIMIZE TABLE sales", migrations.RunSQL.noop),
            ]
    """)
    (GOLDEN / "format1").mkdir(parents=True)
    for path in sorted((offline.folder / "shop/migrations").glob("0*.py")):
        shutil.copy(path, GOLDEN / "format1" / path.name)
    (GOLDEN / "format1.sql").write_text(script(offline))


def test_old_files_stand_for_the_same_statements(offline):
    """Both the files and the statements are those of the first version. A difference here breaks projects that have
    applied them: their ledger would say that the files were changed."""
    files = sorted((GOLDEN / "format1").glob("0*.py"))
    assert len(files) >= 11
    for path in files:
        shutil.copy(path, offline.folder / "shop/migrations" / path.name)
    offline.models("")
    assert script(offline) == (GOLDEN / "format1.sql").read_text()


def test_new_files_say_which_statements_they_stand_for(offline):
    offline.models(RELEASES[0].models)
    offline.ok("makemigrations")
    assert "\n    format = 1  # " in offline.migration("0002")
