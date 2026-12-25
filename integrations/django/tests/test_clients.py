"""The clients for the application."""

from __future__ import annotations

import socket
import subprocess
import sys

import pytest

pytestmark = pytest.mark.docker


def test_all_threads_share_one_client(project):
    out = project.python("""
        from concurrent.futures import ThreadPoolExecutor
        from django_keephouse import client
        def ask(number):
            return client().query(f"SELECT {number}, sleep(0.2), currentDatabase()").result_rows[0]
        with ThreadPoolExecutor(8) as pool:
            rows = list(pool.map(ask, range(32)))
        print([row[0] for row in rows] == list(range(32)), {row[2] for row in rows}, client() is client())
    """)
    assert out == f"True {{'{project.database}'}} True\n"


def test_each_event_loop_has_a_client(project):
    out = project.python("""
        import asyncio
        from django_keephouse import async_client
        async def ask(number):
            client = await async_client()
            return (await client.query(f"SELECT {number}")).result_rows[0][0], id(client)
        async def many():
            found = await asyncio.gather(*(ask(n) for n in range(10)))
            return [n for n, _ in found], len({i for _, i in found})
        print(asyncio.run(many()), asyncio.run(many()))
    """)
    assert out == f"({list(range(10))}, 1) ({list(range(10))}, 1)\n"


def test_a_forked_process_gets_its_own(project):
    out = project.python("""
        import os
        from django_keephouse import client
        before = client()
        reader, writer = os.pipe()
        if os.fork() == 0:
            os.write(writer, str(client() is before).encode())
            os._exit(0)
        os.wait()
        print(os.read(reader, 100).decode(), client() is before)
    """)
    assert out == "False True\n"


def test_the_second_address_answers_when_the_first_does_not(project):
    project.settings["keephouse"]["URLS"].insert(0, "http://127.0.0.1:1")
    project.save()
    assert project.python("from django_keephouse import client; print(client().query('SELECT 1').result_rows)") == "[(1,)]\n"


@pytest.fixture
def silent():
    """An address that takes connections and never answers, as a host whose disk hangs."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(50)
        yield f"http://127.0.0.1:{listener.getsockname()[1]}"


def test_a_host_that_hangs_is_not_waited_for_long(project, silent):
    project.settings["keephouse"]["URLS"].insert(0, silent)
    project.save()
    out = project.python("""
        import asyncio, time
        from concurrent.futures import ThreadPoolExecutor
        from django_keephouse import async_client, client, clients

        def ask(number):
            start = time.monotonic()
            client().query("SELECT 1")
            return time.monotonic() - start

        async def ask_async():
            start = time.monotonic()
            await (await async_client()).query("SELECT 1")
            return time.monotonic() - start

        with ThreadPoolExecutor(4) as pool:
            waits = list(pool.map(ask, range(4)))
        # Not one after the other.
        print(max(waits) < 25, asyncio.run(ask_async()) < 25)
        # A query may take as long as it does with clickhouse-connect alone, also when the server says nothing meanwhile.
        silent = {"send_progress_in_http_headers": 0, "max_block_size": 1}
        print(client().query("SELECT count(sleepEachRow(1)) FROM numbers(12)", settings=silent).row_count)
    """)
    assert out == "True True\n1\n"


RELAY = """
import socket, sys, threading
listener = socket.socket()
listener.bind(("127.0.0.1", 0))
listener.listen(50)
print(listener.getsockname()[1], flush=True)

def pump(source, target):
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    target.close()

while True:
    here, _ = listener.accept()
    there = socket.create_connection(("127.0.0.1", int(sys.argv[1])))
    for pair in ((here, there), (there, here)):
        threading.Thread(target=pump, args=pair, daemon=True).start()
"""


def test_a_client_leaves_a_host_that_is_gone(project):
    """A web process lives for weeks. The host that it has chosen does not."""
    port = project.server.url.rsplit(":", 1)[1]
    with subprocess.Popen([sys.executable, "-c", RELAY, port], stdout=subprocess.PIPE, text=True) as relay:
        project.settings["keephouse"]["URLS"].insert(0, f"http://127.0.0.1:{relay.stdout.readline().strip()}")
        project.save()
        try:
            out = project.python(f"""
                import asyncio, os, signal, time
                from django_keephouse import async_client, client, clients
                clients._ASK_AGAIN = 1

                async def ask():
                    return (await (await async_client()).query("SELECT 1")).result_rows

                async def main():
                    first = client()
                    print(first.query("SELECT 1").result_rows, await ask())
                    time.sleep(1.1)
                    # While its host answers, it stays.
                    print(client() is first)
                    os.kill({relay.pid}, signal.SIGKILL)
                    time.sleep(1.1)
                    print(client().query("SELECT 1").result_rows, await ask(), client() is first)

                asyncio.run(main())
            """)
        finally:
            relay.kill()
    assert out == "[(1,)] [(1,)]\nTrue\n[(1,)] [(1,)] False\n"


def test_a_password_is_in_no_message(project):
    name = project.database
    project.server.sql(f"CREATE USER u_{name} IDENTIFIED BY 'right'")
    project.settings["keephouse"].update(USER=f"u_{name}", PASSWORD="s3cret-wrong")
    project.save()
    project.write_migration("0001_x", """
        class Migration(migrations.Migration):
            operations = [migrations.RunSQL("CREATE TABLE t (x UInt8) ENGINE = MergeTree ORDER BY x")]
    """)
    done = project.run("migrate")
    assert done.code == 1 and "s3cret" not in done.text and f"u_{name}" in done.err, done
    out = project.python("""
        from django_keephouse import client, conf, errors
        print(conf.load())
        try:
            client()
        except errors.ClickHouseError as error:
            print(error)
    """)
    assert "No ClickHouse server lets this in" in out and "s3cret" not in out
    project.server.sql(f"DROP USER u_{name}")
