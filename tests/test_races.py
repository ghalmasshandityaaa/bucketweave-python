"""Two callers for one row, and several processes on one new database."""

import subprocess
import sys
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from typing import Any

import pytest
from support import (
    Clock,
    Memory,
    check_books,
    memory_config,
    need,
    query,
    s3_provider,
    send,
    server_databases,
    transfers,
    usage_rows,
)

from bucketweave import BucketWeaveError, Client
from bucketweave.catalog import repository as repo
from bucketweave.usecases import remove

Open = Callable[..., Client]
LIMITS = [{"metric": "requests", "window": "none", "max": 10_000}]


def together(calls: list[Callable[[], Any]]) -> list[Any]:
    """The results of calls that start at the same moment. A BucketWeaveError is a result."""
    barrier = Barrier(len(calls))

    def run(call: Callable[[], Any]) -> Any:
        barrier.wait(10)
        try:
            return call()
        except BucketWeaveError as error:
            return error

    with ThreadPoolExecutor(len(calls)) as threads:
        return [future.result() for future in [threads.submit(run, call) for call in calls]]


def test_eight_completions_make_one_copy(open_client: Open, database: dict[str, Any]) -> None:
    store = Memory()
    config = memory_config({"mem": store}, database=database, each={"mem": {"limits": LIMITS}})
    clients = [open_client(config), open_client(config)]
    for number in range(5):
        ticket = clients[0].presign_put(f"k{number}", size=4)
        upload_id = ticket.upload_id
        store.objects[ticket.url.removeprefix("mem:").split("?")[0]] = (b"body", "application/octet-stream")
        store.calls.clear()
        requests = usage_rows(clients[0])["mem", "requests", ""][1]
        results = together([lambda i=i, id=upload_id: clients[i % 2].complete_upload(id) for i in range(8)])  # type: ignore[misc]
        receipts = {str(result.stored()) for result in results if not isinstance(result, BucketWeaveError)}
        assert len(receipts) == 1
        assert {error.code for error in results if isinstance(error, BucketWeaveError)} <= {"IN_PROGRESS"}
        assert store.calls["copy"] == 1
        # The PUT of the browser counts too, although it did not go through this process.
        assert usage_rows(clients[0])["mem", "requests", ""][1] - requests == sum(store.calls.values()) + 1
        check_books(clients[0])


def test_eight_completions_on_a_real_store(open_client: Open, prefix: str, tmp_path: Path) -> None:
    config: Any = {
        "namespace": "app",
        "database": {"path": str(tmp_path / "routes.sqlite3")},
        "providers": [s3_provider("B", prefix, limits=LIMITS)],
    }
    clients = [open_client(config), open_client(config)]
    ticket = clients[0].presign_put("k", size=4)
    assert send(ticket.url, "PUT", b"body", ticket.headers)[0] == 200
    results = together([lambda i=i: clients[i % 2].complete_upload(ticket.upload_id) for i in range(8)])  # type: ignore[misc]
    assert len({result.generation for result in results if not isinstance(result, BucketWeaveError)}) == 1
    assert clients[1].get("k").read() == b"body"
    assert clients[1].delete("k").physical == "deleted"
    check_books(clients[0])


def test_two_maintenance_runs_delete_once(open_client: Open, database: dict[str, Any]) -> None:
    store = Memory()
    config = memory_config({"mem": store}, database=database, each={"mem": {"limits": LIMITS}})
    clients = [open_client(config), open_client(config)]
    for number in range(5):
        clients[0].put(f"k{number}", b"body")
        clients[0]._engine.checkpoint = lambda step: (_ for _ in ()).throw(SystemExit) if step == "deleted" else None
        with pytest.raises(SystemExit):
            clients[0].delete(f"k{number}")
        clients[0]._engine.checkpoint = lambda step: None
        [row] = [row for row in transfers(clients[0], "cleanup") if row["state"] == "pending"]
        found = clients[0]._engine.db.read(lambda tx, row=row: repo.get_transfer(tx, "app", row["id"]))  # type: ignore[misc]
        assert found is not None

        def sweep(client: Client, found: Any = found) -> Any:
            with client._engine.operation() as op:
                return remove.sweep(op, found)

        deletes = store.calls["delete"]
        swept = together([lambda client=client: sweep(client) for client in clients])  # type: ignore[misc]
        assert Counter(result.done for result in swept) == {True: 1, False: 1}
        assert store.calls["delete"] == deletes + 1
        assert usage_rows(clients[0])["mem", "bytes", ""] == (0, 0)
        assert usage_rows(clients[0])["mem", "requests", ""][1] == sum(store.calls.values())
        check_books(clients[0])


OPENER = """
import sys, bucketweave
config = {"namespace": "app", "database": %r, "providers": [{"id": "a", "preset": "r2-standard", "account_id": "x",
    "bucket": "b", "credentials": {"access_key_id": "a", "secret_access_key": "b"}}]}
sys.stdin.readline()
with bucketweave.Client(config) as client:
    print(client.inspect().migrations)
"""


def open_in_processes(database: dict[str, Any], count: int) -> None:
    started = [
        subprocess.Popen(
            [sys.executable, "-c", OPENER % database],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _ in range(count)
    ]
    for process in started:
        assert process.stdin is not None
        process.stdin.write("\n")
        process.stdin.flush()
    answers = [process.communicate(timeout=60) for process in started]
    assert answers == [("('0001_core',)\n", "")] * count


@pytest.mark.parametrize("kind", ["postgres", "mysql"])
def test_processes_open_an_empty_server_database(kind: str) -> None:
    need("BW_PG_URL" if kind == "postgres" else "BW_MYSQL_URL")
    for url in server_databases(kind):
        open_in_processes({"url": url}, 4)


def test_processes_open_a_new_sqlite_file(tmp_path: Path) -> None:
    open_in_processes({"path": str(tmp_path / "new" / "routes.sqlite3")}, 8)


def test_threads_open_a_new_sqlite_file(tmp_path: Path) -> None:
    for number in range(5):
        config = memory_config({"mem": Memory()}, database={"path": str(tmp_path / f"{number}.sqlite3")})
        opened = together([lambda config=config: Client(config)] * 8)  # type: ignore[misc]
        assert [client for client in opened if isinstance(client, BucketWeaveError)] == []
        for client in opened:
            client.close()


# What a target counts for


def test_a_target_keeps_its_billing_group_while_it_holds_something(open_client: Open, tmp_path: Path) -> None:
    store, other, clock = Memory(), Memory(), Clock()
    path = {"path": str(tmp_path / "routes.sqlite3")}

    def config(group: str, **fields: Any) -> Any:
        each = {"mem": {"billing_group": group, **fields}}
        return memory_config({"mem": store, "other": other}, database=path, each=each, clock=clock, adopt_policy=True)

    client = open_client(config("one"))
    client.put("k", b"body")
    client.close()
    with pytest.raises(BucketWeaveError) as caught:
        open_client(config("two"))
    assert caught.value.code == "CONFIG_CONFLICT"
    # Without the provider its bytes still count for the group that they were counted for.
    client = open_client(config("one", mode="disabled"))
    client.delete("k")
    assert [row["charges"] for row in transfers(client, "cleanup")] == [
        '[{"amount":"4","metric":"bytes","scope":"one","window":""},'
        '{"amount":"1","metric":"objects","scope":"one","window":""}]'
    ]
    client.close()
    client = open_client(config("one"))
    clock.advance(3_600_000)
    client.cleanup()
    assert usage_rows(client)["one", "bytes", ""] == (0, 0)
    client.close()
    client = open_client(config("two"))
    client.put("k", b"body")
    assert usage_rows(client)["two", "bytes", ""] == (0, 4)
    fps = query(client, "SELECT value FROM bucketweave_cursors WHERE name LIKE 'meta:scope:%' ORDER BY value")
    assert fps == [("other",), ("two",)]


def test_created_at_is_when_the_key_became_live(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.put("k", b"1")
    first = clock.now
    clock.advance(1000)
    client.put("k", b"2")
    info = client.head("k")
    assert (info.created_at, info.updated_at) == (first, first + 1000)
    client.delete("k")
    clock.advance(1000)
    client.put("k", b"3")
    assert client.head("k").created_at == first + 2000


def test_a_ticket_that_crashed_before_it_was_signed_leaves_nothing_to_delete(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    client._engine.checkpoint = lambda step: (_ for _ in ()).throw(SystemExit) if step == "admitted" else None
    with pytest.raises(SystemExit):
        client.presign_put("k", size=4)
    with pytest.raises(SystemExit):
        client.put("k", b"body")
    client._engine.checkpoint = lambda step: None
    clock.advance(600_000)
    client.run_maintenance(max_items=2)
    assert [(row["state"], row["last_error"]) for row in transfers(client, "direct")] == [("aborted", "TIMEOUT")]
    [left] = transfers(client, "cleanup")
    assert left["charges"] == "[]"
    assert left["generation"] == transfers(client, "put")[0]["generation"]
    check_books(client)


def test_an_open_read_breaker_does_not_stop_a_write_or_a_deletion(open_client: Open) -> None:
    store = Memory()
    client = open_client(memory_config({"mem": store}, capabilities={"etagMd5": False}, clock=Clock()))
    client.put("k", b"body")
    [provider] = client._engine.snapshot.enabled
    for _ in range(3):
        client._engine.health.record(provider.fp, "read", True, client._engine.now())
    assert client.health()[0].read == "open"
    client.put("k", b"other")
    assert client.delete("k").physical == "deleted"
    assert store.objects == {}


def test_a_copy_may_be_silent_for_longer_than_the_idle_limit(
    open_client: Open, fault_proxy: Callable[..., Any], prefix: str, tmp_path: Path
) -> None:
    proxy = fault_proxy("B", {"method": "PUT", "path": f"{prefix}/g/", "action": "delay", "delayMs": 1500})
    provider = s3_provider("B", prefix, endpoint=proxy.url)
    config: Any = {
        "namespace": "app",
        "database": {"path": str(tmp_path / "routes.sqlite3")},
        "providers": [provider],
        "timeouts": {"attempt_idle_ms": 500},
    }
    client = open_client(config)
    ticket = client.presign_put("k", size=4)
    assert send(ticket.url, "PUT", b"body", ticket.headers)[0] == 200
    client.complete_upload(ticket.upload_id)
    assert proxy.methods().count("PUT") == 2
    client.delete("k")
