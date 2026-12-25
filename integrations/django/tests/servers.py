"""Servers in Docker for these tests. They are removed when the test process ends, however it ends.

``KH_CLICKHOUSE`` chooses the version of ClickHouse, ``KH_TEST_PREFIX`` the start of the containers' names.
"""

from __future__ import annotations

import errno
import functools
import itertools
import os
import shlex
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

VERSION = os.environ.get("KH_CLICKHOUSE", "26.8.74.6")
PREFIX = os.environ.get("KH_TEST_PREFIX", "kh-test-django")
LIMITS = ["--memory=1500m", "--cpus=2"]

_numbers = itertools.count()


def unique(what: str) -> str:
    """A name that nothing else on this machine has."""
    return f"{PREFIX}-{what}-{os.getpid()}-{next(_numbers)}"


def docker(*args: str, check: bool = True) -> str:
    done = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if check and done.returncode:
        raise AssertionError(f"docker {' '.join(args)}: {done.stderr}")
    return done.stdout.strip()


def _remove_at_the_end(containers: list[str], network: str | None = None) -> None:
    script = f"cat >/dev/null; docker rm -f -v {shlex.join(containers)}"
    if network:
        script += f"; docker network rm {shlex.quote(network)}"
    # The input of this shell closes when the test process is gone. It stays open until then.
    _watchers.append(
        subprocess.Popen(
            ["sh", "-c", script],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
    )


_watchers: list[subprocess.Popen[bytes]] = []


def _put(container: str, path: str, text: str) -> None:
    with tempfile.TemporaryDirectory() as folder:
        file = Path(folder, "file")
        file.write_text(text)
        file.chmod(0o644)
        docker("cp", "-q", str(file), f"{container}:{path}")


def _port(container: str, inside: int) -> int:
    return int(docker("port", container, f"{inside}/tcp").splitlines()[0].rsplit(":", 1)[1])


def wait_for(what: str, is_ready, seconds: float = 120, pause: float = 0.2):
    end = time.monotonic() + seconds
    while True:
        found = is_ready()
        if found:
            return found
        assert time.monotonic() < end, f"{what} does not come"
        time.sleep(pause)


_SERVER = """<clickhouse><listen_host>0.0.0.0</listen_host>
<max_server_memory_usage>1800000000</max_server_memory_usage><mark_cache_size>50000000</mark_cache_size>
<trace_log remove="1"/><text_log remove="1"/><metric_log remove="1"/><asynchronous_metric_log remove="1"/>
<processors_profile_log remove="1"/></clickhouse>"""
_USERS = "<clickhouse><users><default><access_management>1</access_management></default></users></clickhouse>"


class ClickHouse:
    """One server, whose user ``default`` may do everything and has no password."""

    def __init__(self, name: str, host: str, *more: str, files: dict[str, str] | None = None) -> None:
        self.container = name
        docker("create", "--name", name, "--hostname", host, "-p", "127.0.0.1::8123", *LIMITS, *more, "-e",
               "CLICKHOUSE_SKIP_USER_SETUP=1", f"clickhouse/clickhouse-server:{VERSION}")
        _put(name, "/etc/clickhouse-server/config.d/zz.xml", _SERVER)
        _put(name, "/etc/clickhouse-server/users.d/zz.xml", _USERS)
        for path, text in (files or {}).items():
            _put(name, path, text)

    def start(self) -> None:
        docker("start", self.container)
        wait_for(self.container, self.answers)

    def kill(self) -> None:
        docker("kill", self.container)

    def answers(self) -> bool:
        try:
            return self.sql("SELECT 1", timeout=5) == "1"
        except (OSError, AssertionError):
            return False

    @property
    def url(self) -> str:
        # Docker gives another port each time a container starts.
        return f"http://127.0.0.1:{_port(self.container, 8123)}"

    def sql(self, sql: str, database: str = "default", timeout: float = 120) -> str:
        """What a statement answers, as tab-separated text."""
        address = f"{self.url}/?database={urllib.parse.quote(database)}"
        for _ in range(60):
            try:
                with urllib.request.urlopen(address, data=sql.encode(), timeout=timeout) as answer:
                    return answer.read().decode().rstrip("\n")
            except urllib.error.HTTPError as error:
                raise AssertionError(f"{sql}: {error.read().decode()}") from None
            except urllib.error.URLError as error:
                # Every statement has a connection of its own, and macOS runs out of ports for a moment. Nothing was sent.
                if getattr(error.reason, "errno", None) != errno.EADDRNOTAVAIL:
                    raise
                time.sleep(1)
        raise AssertionError(f"{sql}: this computer has no free port")


@functools.cache
def clickhouse() -> ClickHouse:
    server = ClickHouse(unique("ch"), "ch")
    _remove_at_the_end([server.container])
    server.start()
    return server


class Cluster:
    """Two replicas of one shard, as the cluster ``main``. The first one has the Keeper in it."""

    name = "main"

    def __init__(self) -> None:
        network = unique("net")
        names = [f"{network}-ch{number}" for number in (1, 2)]
        _remove_at_the_end(names, network)
        docker("network", "create", network)
        keeper = """<keeper_server><tcp_port>9181</tcp_port><server_id>1</server_id>
<log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
<snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
<raft_configuration><server><id>1</id><hostname>ch1</hostname><port>9234</port></server></raft_configuration>
</keeper_server>"""
        self.hosts = []
        for number, name in enumerate(names, 1):
            config = f"""<clickhouse>{keeper if number == 1 else ""}
<interserver_http_host>ch{number}</interserver_http_host>
<zookeeper><node><host>ch1</host><port>9181</port></node></zookeeper>
<macros><shard>01</shard><replica>ch{number}</replica></macros>
<distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>
<remote_servers><main><shard><internal_replication>true</internal_replication>
<replica><host>ch1</host><port>9000</port></replica><replica><host>ch2</host><port>9000</port></replica>
</shard></main></remote_servers></clickhouse>"""
            files = {"/etc/clickhouse-server/config.d/zz-cluster.xml": config}
            self.hosts.append(ClickHouse(name, f"ch{number}", "--network", network, files=files))

    def start(self) -> None:
        """All of it is up afterwards, whatever a test has done to it."""
        for host in self.hosts:
            docker("start", host.container)
        for host in self.hosts:
            wait_for(host.container, host.answers)
            wait_for("Keeper", functools.partial(self._sees_keeper, host))

    @staticmethod
    def _sees_keeper(host: ClickHouse) -> bool:
        try:
            host.sql("SELECT count() FROM system.zookeeper WHERE path = '/'", timeout=10)
        except (OSError, AssertionError):
            return False
        return True


@functools.cache
def _cluster() -> Cluster:
    return Cluster()


def cluster_as_it_is() -> Cluster:
    """Without starting what a test has stopped."""
    return _cluster()


def cluster() -> Cluster:
    found = _cluster()
    found.start()
    return found


class Postgres:
    engine = "django.db.backends.postgresql"

    def __init__(self) -> None:
        self.container = unique("pg")
        docker("create", "--name", self.container, "-p", "127.0.0.1::5432", *LIMITS, "-e",
               "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:18-alpine")
        _remove_at_the_end([self.container])
        docker("start", self.container)
        # Over TCP: while the image sets itself up, the server answers on its socket only.
        wait_for("PostgreSQL", lambda: self.sql("SELECT 1", check=False) == "1")

    def sql(self, sql: str, database: str = "postgres", check: bool = True) -> str:
        return docker("exec", self.container, "psql", "-qAt", "-h", "127.0.0.1", "-U", "postgres", "-d", database, "-c",
                      sql, check=check)

    def database(self) -> dict[str, object]:
        """A new one, as Django's settings name it."""
        name = unique("sql").replace("-", "_")
        self.sql(f"CREATE DATABASE {name}")
        return {"ENGINE": self.engine, "NAME": name, "USER": "postgres", "HOST": "127.0.0.1",
                "PORT": _port(self.container, 5432)}


class MySQL:
    engine = "django.db.backends.mysql"

    def __init__(self) -> None:
        self.container = unique("my")
        docker("create", "--name", self.container, "-p", "127.0.0.1::3306", *LIMITS, "-e",
               "MYSQL_ROOT_PASSWORD=secret", "mysql:8.4", "--performance-schema=ON")
        _remove_at_the_end([self.container])
        docker("start", self.container)
        wait_for("MySQL", lambda: self.sql("SELECT 1", check=False) == "1", pause=0.5)

    def sql(self, sql: str, database: str = "mysql", check: bool = True) -> str:
        return docker("exec", "-e", "MYSQL_PWD=secret", self.container, "mysql", "-NB", "-h", "127.0.0.1", "-u", "root",
                      "-e", sql, database, check=check)

    def database(self) -> dict[str, object]:
        """A new one, as Django's settings name it."""
        name = unique("sql").replace("-", "_")
        self.sql(f"CREATE DATABASE {name}")
        return {"ENGINE": self.engine, "NAME": name, "USER": "root", "PASSWORD": "secret", "HOST": "127.0.0.1",
                "PORT": _port(self.container, 3306)}


@functools.cache
def postgres() -> Postgres:
    return Postgres()


@functools.cache
def mysql() -> MySQL:
    return MySQL()
