"""The same behavior on SQLite, Postgres and MySQL: migrations, locks, handles of the caller, and lost answers."""

import os
import sqlite3
import stat
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from typing import Any

import pytest
from support import Clock, Memory, check_books, memory_config, need, query, server_databases, transfers, usage_rows
from test_put import error_of

from bucketweave import BucketWeaveError, Client
from bucketweave.catalog import repository as repo
from bucketweave.catalog.database import Database, Tx

Open = Callable[..., Client]
CORE_TABLES = {"cursors", "migrations", "routes", "transfers", "usage"}


@pytest.fixture
def config(store: Memory, database: dict[str, Any]) -> Any:
    return memory_config({"mem": store}, database=database)


def in_threads(*calls: Callable[[], Any]) -> list[Any]:
    """Run at the same moment; returns results and BucketWeaveErrors."""
    barrier = threading.Barrier(len(calls))

    def run(call: Callable[[], Any]) -> Any:
        barrier.wait(30)
        try:
            return call()
        except BucketWeaveError as error:
            return error

    with ThreadPoolExecutor(len(calls)) as pool:
        return list(pool.map(run, calls))


def codes(results: list[Any]) -> list[str]:
    return sorted(entry.code if isinstance(entry, BucketWeaveError) else "ok" for entry in results)


def test_all_operations(open_client: Open, config: Any, store: Memory) -> None:
    client = open_client(config)
    keys = ["b", "a", "A", "a/b", "é", "e\u0301", "\uff5e", "\U0001f600", "a b", "a%", "a_", "a?"]
    for key in keys:
        client.put(key, key.encode(), metadata={"k": key}, idempotency_token=key)
    assert [item.key for item in client.list().objects] == sorted(keys)
    assert client.head("\U0001f600").metadata == {"k": "\U0001f600"}
    assert client.put("é", "é".encode(), metadata={"k": "é"}, idempotency_token="é").replayed
    client.put("a", b"2")
    ticket = client.presign_put("direct", size=3, content_type="text/plain")
    store.objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (b"abc", "text/plain")
    client.complete_upload(ticket.upload_id)
    assert client.delete("b").physical == "deleted"
    assert error_of(lambda: client.head("b")).code == "NOT_FOUND"
    client.run_maintenance()
    assert client.usage().live_objects == len(keys)
    assert client.inspect().dialect in ("sqlite", "postgres", "mysql")
    check_books(client)


def test_numbers_stay_exact_beyond_2_to_the_53(open_client: Open, config: Any) -> None:
    client = open_client(config)
    big = 2**62 + 1
    client._engine.db.write(lambda tx: repo.add_usage(tx, {("mem", "bytes", ""): (0, big)}, 1))
    assert next(row for row in client.usage().groups if row.metric == "bytes").committed == big


def test_migrations_twice_and_at_the_same_time(open_client: Open, config: Any) -> None:
    results = in_threads(*[lambda: Client(config)] * 6)
    assert codes(results) == ["ok"] * 6
    for client in results:
        client.close()
    client = open_client(config)
    client.migrate()
    assert query(client, "SELECT id FROM bucketweave_migrations") == [("0001_core",)]


def test_other_tables_are_left_alone(open_client: Open, config: Any) -> None:
    client = open_client(config)
    client._engine.db.write(lambda tx: tx.run("CREATE TABLE orders (id INTEGER)"))
    client._engine.db.write(lambda tx: tx.run("INSERT INTO orders VALUES (7)"))
    open_client(config).run_maintenance()
    assert query(client, "SELECT id FROM orders") == [(7,)]


def test_validate_and_manual(open_client: Open, config: Any) -> None:
    assert error_of(lambda: open_client({**config, "migrations": "validate"})).code == "SCHEMA"
    client = open_client({**config, "migrations": "manual"})
    assert error_of(lambda: client.put("k", b"")).code == "SCHEMA"
    client.migrate()
    client.put("k", b"")
    open_client({**config, "migrations": "validate"}).put("k", b"")


def test_a_schema_of_another_version(open_client: Open, config: Any) -> None:
    client = open_client(config)
    client.put("k", b"x")

    def record(migration: str, reader: int, writer: int) -> None:
        client._engine.db.write(
            lambda tx: tx.run("INSERT INTO bucketweave_migrations VALUES (?, 'x', 0, ?, ?)", migration, reader, writer)
        )

    record("0100_later", 1, 2)
    newer = open_client(config)
    assert newer.get("k").read() == b"x"
    assert error_of(lambda: newer.put("k", b"y")).code == "SCHEMA"
    record("0101_later", 2, 2)
    assert error_of(lambda: open_client(config)).code == "SCHEMA"
    client._engine.db.write(lambda tx: tx.run("DELETE FROM bucketweave_migrations WHERE id <> '0001_core'"))
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_migrations SET checksum = 'x'"))
    error = error_of(lambda: open_client(config))
    assert (error.code, "checksum drift" in str(error)) == ("SCHEMA", True)


def test_targets_and_limits_are_remembered(open_client: Open, config: Any, store: Memory) -> None:
    open_client(config)
    moved = {**config, "providers": [{"id": "mem", "driver": "mem", "bucket": "other"}]}
    assert error_of(lambda: open_client(moved)).code == "CONFIG_CONFLICT"
    limits = [{"metric": "bytes", "window": "none", "max": 5}]
    stricter = {**config, "providers": [{**config["providers"][0], "limits": limits}]}
    assert error_of(lambda: open_client(stricter)).code == "POLICY_CONFLICT"
    open_client({**stricter, "adopt_policy": True})
    open_client(stricter)
    assert error_of(lambda: open_client(config)).code == "POLICY_CONFLICT"


# Races


def test_the_last_slot_is_given_once(open_client: Open, config: Any, store: Memory) -> None:
    config["providers"][0]["limits"] = [{"metric": "objects", "window": "none", "max": 3}]
    clients = [open_client(config) for _ in range(4)]
    calls = [lambda client=client, n=n: client.put(f"k{n}", b"x") for n, client in enumerate(clients * 2)]
    results = in_threads(*calls)
    assert codes(results) == ["NO_ELIGIBLE_PROVIDER"] * 5 + ["ok"] * 3
    check_books(clients[0])


def test_overwrites_at_the_same_time(open_client: Open, config: Any, store: Memory) -> None:
    clients = [open_client(config) for _ in range(4)]
    bodies = {f"body{n}".encode(): client for n, client in enumerate(clients)}
    results = in_threads(*[lambda client=client, body=body: client.put("k", body) for body, client in bodies.items()])
    assert set(codes(results)) <= {"ok", "CONFLICT"}
    won = [entry for entry in results if not isinstance(entry, BucketWeaveError)]
    assert sorted(entry.revision for entry in won) == list(range(1, len(won) + 1))
    last = max(won, key=lambda entry: entry.revision)
    assert clients[0].head("k").generation == last.generation
    clients[0].run_maintenance()
    assert list(store.objects) == [f"bw1/g/{last.generation}"]
    check_books(clients[0])


def test_one_token_at_the_same_time(open_client: Open, config: Any, store: Memory) -> None:
    clients = [open_client(config) for _ in range(4)]
    results = in_threads(*[lambda client=client: client.put("k", b"x", idempotency_token="t") for client in clients])
    assert set(codes(results)) <= {"ok", "IN_PROGRESS"}
    assert (store.calls["put"], len(transfers(clients[0], "put"))) == (1, 1)
    check_books(clients[0])


def test_a_delete_beats_a_stale_write(open_client: Open, config: Any, store: Memory) -> None:
    client, other = open_client(config), open_client(config)
    client.put("k", b"1")

    def delete(step: str) -> None:
        if step == "evidence":
            other.delete("k")

    client._engine.checkpoint = delete
    assert error_of(lambda: client.put("k", b"2")).code == "CONFLICT"
    assert not client.exists("k")
    other.run_maintenance()
    assert store.objects == {}
    check_books(other)


def test_abort_against_complete(open_client: Open, config: Any, store: Memory) -> None:
    client, other = open_client(config), open_client(config)
    for round_number in range(5):
        ticket = client.presign_put(f"k{round_number}", size=3, content_type="text/plain")
        store.objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (b"abc", "text/plain")
        results = in_threads(
            partial(client.complete_upload, ticket.upload_id), partial(other.abort_upload, ticket.upload_id)
        )
        state = transfers(client, "direct")[-1]["state"] if round_number == 0 else None
        published = client.exists(f"k{round_number}")
        assert published == (not isinstance(results[0], BucketWeaveError))
        assert published or not isinstance(results[1], BucketWeaveError)
        assert state in (None, "committed", "aborted")
    check_books(client)


def test_different_keys_do_not_disturb_each_other(open_client: Open, config: Any, store: Memory) -> None:
    config["providers"][0]["limits"] = [{"metric": "requests", "window": "month", "max": 10_000}]
    clients = [open_client(config) for _ in range(3)]

    def work(client: Client, name: str) -> None:
        for number in range(5):
            client.put(f"{name}/{number}", b"abc")
            assert client.get(f"{name}/{number}").read() == b"abc"
        for number in range(3):
            client.delete(f"{name}/{number}")

    results = in_threads(*[lambda c=c, n=n: work(c, f"t{n}") for n, c in enumerate(clients * 2)])
    assert codes(results) == ["ok"] * 6
    assert len(store.objects) == 12
    [requests] = [amounts for (_, metric, _), amounts in usage_rows(clients[0]).items() if metric == "requests"]
    assert requests == (0, sum(store.calls.values()))
    check_books(clients[0])


# Lost connections


class CutOff:
    """Passes everything on to a dialect, but the answer of one COMMIT is lost."""

    def __init__(self, dialect: Any, when: int, arrived: bool) -> None:
        self._dialect, self._when, self._arrived = dialect, when, arrived
        self.errors = (*dialect.errors, ConnectionError)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._dialect, name)

    def commit(self, conn: Any) -> None:
        self._when -= 1
        if self._when == 0 and not self._arrived:
            self._dialect.rollback(conn)
            raise ConnectionError
        self._dialect.commit(conn)
        if self._when == 0:
            raise ConnectionError

    def trouble(self, error: Exception) -> str:
        return "lost" if isinstance(error, ConnectionError) else self._dialect.trouble(error)


@pytest.mark.parametrize("arrived", [True, False])
@pytest.mark.parametrize("commit", [1, 2, 3, 4])
def test_a_commit_without_an_answer(open_client: Open, config: Any, store: Memory, arrived: bool, commit: int) -> None:
    client = open_client(config)
    client._engine.db.dialect = CutOff(client._engine.db.dialect, commit, arrived)  # type: ignore[assignment]
    result = client.put("k", b"body")  # commits: admission, transmitting, evidence, publication
    assert (result.revision, client.get("k").read(), store.calls["put"]) == (1, b"body", 1)
    assert len(transfers(client)) == 1
    check_books(client)


def test_the_database_goes_away_after_the_evidence(open_client: Open, config: Any, store: Memory) -> None:
    client = open_client(config)
    db = client._engine.db

    class Gone:
        def acquire(self) -> Any:
            raise OSError("CANARY dsn")

        def close(self) -> None:
            pass

    pool = db.pool

    def cut_at(wanted: str) -> Callable[[str], None]:
        def cut(step: str) -> None:
            if step == wanted:
                db.pool = Gone()  # type: ignore[assignment]

        return cut

    for step, code in (("evidence", "UNCERTAIN"), ("uploaded", "UNCERTAIN"), ("admitted", "CATALOG_UNAVAILABLE")):
        client._engine.checkpoint = cut_at(step)
        error = error_of(lambda: client.put("k", b"body"))
        assert (error.code, "CANARY" in repr(error)) == (code, False)
        db.pool = pool
    assert error.native_error() is not None


# Handles of the caller


def test_a_connection_of_the_caller(open_client: Open, store: Memory, tmp_path: Path) -> None:
    conn = sqlite3.connect(tmp_path / "app.sqlite3", check_same_thread=False)
    conn.execute("CREATE TABLE orders (id INTEGER)")
    conn.row_factory = sqlite3.Row
    client = open_client(memory_config({"mem": store}, database={"handle": conn}))
    client.put("k", b"body")
    assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"  # not ours to change
    conn.execute("INSERT INTO orders VALUES (1)")
    error = error_of(lambda: client.put("k", b"body"))
    assert (error.code, error.detail) == (
        "CATALOG_UNAVAILABLE",
        "the database handle is inside a transaction of its owner",
    )
    conn.commit()
    client.put("k", b"body")
    client.close()
    assert conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 1
    conn.close()


@pytest.mark.skipif(sys.version_info < (3, 12), reason="sqlite3 has no autocommit attribute before Python 3.12")
def test_autocommit_settings_of_a_connection(open_client: Open, store: Memory) -> None:
    for autocommit in (True, sqlite3.LEGACY_TRANSACTION_CONTROL):  # type: ignore[attr-defined,unused-ignore]
        conn = sqlite3.connect(":memory:", autocommit=autocommit)  # type: ignore[call-overload,unused-ignore]
        open_client(memory_config({"mem": store}, database={"handle": conn})).put("k", b"")
        conn.close()
    conn = sqlite3.connect(":memory:", autocommit=False)  # type: ignore[call-overload,unused-ignore]
    assert (
        error_of(lambda: open_client(memory_config({"mem": store}, database={"handle": conn}))).code == "INVALID_CONFIG"
    )
    conn.close()


def test_handles_for_postgres(open_client: Open, store: Memory) -> None:
    need("BW_PG_URL")
    import psycopg
    import psycopg.rows
    import psycopg_pool

    for url in server_databases("postgres"):
        with psycopg_pool.ConnectionPool(url, min_size=1, max_size=3, open=True) as pool:
            client = open_client(memory_config({"mem": store}, database={"handle": pool}))
            client.put("k", b"body")
            client.close()
            with pool.connection() as conn:
                assert conn.execute("SELECT COUNT(*) FROM bucketweave_routes").fetchone() == (1,)
        for autocommit in (True, False):
            with psycopg.connect(url, autocommit=autocommit, row_factory=psycopg.rows.dict_row) as mine:
                client = open_client(memory_config({"mem": store}, database={"handle": mine}))
                client.put("k", b"body")
                client.close()
                assert mine.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


def test_handles_for_mysql(open_client: Open, store: Memory) -> None:
    need("BW_MYSQL_URL")
    import pymysql.cursors

    from bucketweave.catalog.dialects import _mysql_options

    for url in server_databases("mysql"):
        options = {**_mysql_options(url), "autocommit": False, "cursorclass": pymysql.cursors.DictCursor}
        given = {"handle": partial(pymysql.connect, **options), "dialect": "mysql"}
        client = open_client(memory_config({"mem": store}, database=given))
        client.put("é", b"body")
        client.close()
        mine = pymysql.connect(**options)
        client = open_client(memory_config({"mem": store}, database={"handle": mine}))
        assert [item.key for item in client.list().objects] == ["é"]
        client.put("é", b"body")
        client.close()
        mine.close()


def test_a_handle_that_is_none(open_client: Open, store: Memory) -> None:
    assert error_of(lambda: open_client(memory_config({"mem": store}, database={"handle": 5}))).code == "INVALID_CONFIG"


# The SQLite file


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no file modes")
def test_the_default_file_is_private(open_client: Open, store: Memory, tmp_path: Path, monkeypatch: Any) -> None:
    monkeypatch.chdir(tmp_path)
    client = open_client(memory_config({"mem": store}, database={}))
    client.put("k", b"")
    file = tmp_path / ".bucketweave" / "routes.sqlite3"
    assert stat.S_IMODE(file.parent.stat().st_mode) == 0o700
    assert {stat.S_IMODE(entry.stat().st_mode) for entry in file.parent.iterdir()} == {0o600}
    assert query(client, "PRAGMA journal_mode") == [("wal",)]
    assert query(client, "PRAGMA synchronous") == [(2,)]


def test_a_second_client_keeps_the_lock_of_the_first(open_client: Open, store: Memory, tmp_path: Path) -> None:
    """Another process that sees no lock switches a new file to WAL under this one, which then waits for itself until
    the busy timeout is over."""
    file = tmp_path / "routes.sqlite3"
    config = memory_config({"mem": store}, database={"path": str(file)})

    def is_locked() -> bool:
        locks = Path("/proc/locks").read_text().splitlines() if os.path.exists("/proc/locks") else []
        return any(f":{file.stat().st_ino} " in line and f" {os.getpid()} " in line for line in locks)

    open_client(config)
    if not is_locked():
        pytest.skip("this system does not show its locks")
    open_client(config)
    assert is_locked()


def test_a_locked_database_is_retried_and_then_given_up(tmp_path: Path) -> None:
    from bucketweave.catalog.database import OwnPool
    from bucketweave.catalog.dialects import SQLite

    path = tmp_path / "a.sqlite3"
    holder = sqlite3.connect(path, isolation_level=None)
    holder.execute("CREATE TABLE t (x INTEGER)")
    holder.execute("BEGIN IMMEDIATE")
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        if len(slept) == release_after:
            holder.execute("COMMIT")

    def connect() -> Any:
        return sqlite3.connect(path, timeout=0, isolation_level=None, check_same_thread=False)

    db = Database(SQLite(), OwnPool(connect), lambda: 0.5, sleep)

    def work(tx: Tx) -> int:
        return tx.run("INSERT INTO t VALUES (1)")

    release_after = 99
    assert error_of(lambda: db.write(work)).code == "CATALOG_UNAVAILABLE"
    assert slept == [0.005, 0.01, 0.02, 0.04]
    slept.clear()
    release_after = 2
    assert db.write(work) == 1
    db.pool.close()
    holder.close()


def test_the_time_of_the_database_server(open_client: Open, config: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    del config["random"]
    client = open_client(config)
    offset = client.inspect().clock_offset_ms
    assert abs(offset) < 60_000
    # The time that connecting takes is no difference between the clocks.
    read, waits = client._engine.db.read, [0.5]

    def connecting(work: Any) -> Any:
        if waits:
            time.sleep(waits.pop())
        return read(work)

    monkeypatch.setattr(client._engine.db, "read", connecting)
    client._engine.measure_clock()
    assert abs(client._engine.clock_offset - offset) < 200
    client = open_client({**config, "clock": Clock()})
    assert client.inspect().clock_offset_ms == 0


def test_a_forked_child_opens_its_own_connections(open_client: Open, store: Memory, tmp_path: Path) -> None:
    client = open_client(memory_config({"mem": store}, database={"path": str(tmp_path / "c.sqlite3")}))
    client.put("k", b"1")
    pool: Any = client._engine.db.pool
    parents = list(pool._idle)
    pool.after_fork()  # as in a child
    client.put("k", b"2")
    assert pool._inherited == parents
    assert parents[0] not in pool._idle
    for conn in parents:
        conn.close()
