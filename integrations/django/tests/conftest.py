from __future__ import annotations

import os
from pathlib import Path

import pytest

from . import servers
from .project import Project

ROOT = Path(__file__).resolve().parent.parent

if os.environ.get("KEEPHOUSE_TEST_INSTALLED") is None:
    # The package as it is in this folder, with the engine that `cargo build` has made.
    os.environ["PYTHONPATH"] = str(ROOT / "python")
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT.parent.parent / "target"))
    os.environ.setdefault("DJANGO_KEEPHOUSE_ENGINE", str(target / "debug" / "django-keephouse"))


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "docker: needs Docker")
    config.addinivalue_line("markers", "keeps: looks itself after the databases that it leaves")


@pytest.fixture
def new_database():
    return servers.unique("db").replace("-", "_")


@pytest.fixture
def offline(tmp_path) -> Project:
    """A project whose ClickHouse nobody can reach."""
    return Project(tmp_path, None, "nowhere")


@pytest.fixture
def project(tmp_path, new_database) -> Project:
    """A project with SQLite and one ClickHouse server."""
    server = servers.clickhouse()
    server.sql(f"CREATE DATABASE {new_database}")
    return Project(tmp_path, server, new_database)


@pytest.fixture
def cluster_project(tmp_path, new_database) -> Project:
    """A project with SQLite and two replicas."""
    cluster = servers.cluster()
    cluster.hosts[0].sql(f"CREATE DATABASE {new_database} ON CLUSTER main")
    project = Project(tmp_path, cluster.hosts[0], new_database, cluster="main")
    project.settings["keephouse"]["URLS"] = [host.url for host in cluster.hosts]
    project.save()
    return project
