"""All extensions at once, and several writers at once."""

import random
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest
from support import Memory, check_books, check_stores, crash_at, error_of, memory_config, rows_of, several

from bucketweave import BucketWeaveError, Client, LocalKeys
from bucketweave.domain.states import TERMINAL
from bucketweave.usecases import journal

Open = Callable[..., Client]


def everything(client: Client) -> None:
    client.versions.enable()
    client.outbox.enable()
    client.audit.enable()


def test_events_and_audit_are_written_with_the_change(open_client: Open, database: dict[str, Any]) -> None:
    stores = {name: Memory() for name in "abc"}
    client = open_client(memory_config(stores, copies=2, allow_deferred=True, database=database))
    everything(client)
    first = client.put("k", b"one")
    client.put("k", b"two")
    client.copies.copy("k", "copy")
    client.versions.restore("k", first.generation)
    client.retention.set_legal_hold("k", first.generation, True)
    session = client.multipart.begin("parts", size=5)
    client.multipart.upload_part(session.upload_id, 1, b"parts")
    client.multipart.complete(session.upload_id)
    client.run_maintenance()  # makes the second copy of `parts`
    client.replicas.replicate("copy", copies=3)
    client.replicas.trim("copy")
    client.copies.move("copy", "moved")
    client.delete("moved")
    client.versions.delete("copy", client.versions.list("copy")[-1].generation)
    seen = [(event.key, event.type) for event in client.outbox.claim(limit=100)]
    assert Counter(seen) == Counter(
        [
            ("k", "object.created"),
            ("copy", "object.created"),
            ("parts", "object.created"),
            ("moved", "object.created"),
        ]
    )  # only the first of each key, until it is acknowledged
    types = Counter(row[0] for row in _rows(client, "SELECT event_type FROM bucketweave_outbox"))
    assert types == {
        "object.created": 4,
        "object.replaced": 1,
        "object.restored": 1,
        "object.deleted": 2,
        "copy.repaired": 3,
    }
    actions = Counter(row[0] for row in _rows(client, "SELECT action FROM bucketweave_audit"))
    assert actions == {
        "write": 3,
        "copy-destination": 3,
        "complete": 1,
        "maintain": 3,
        "delete": 2,
        "permanent-delete": 1,
    }
    assert client.audit.verify_chain().valid
    check_books(client)
    check_stores(client, stores)


def _rows(client: Client, sql: str) -> list[tuple[Any, ...]]:
    return client._engine.db.read(lambda tx: tx.rows(sql))


def test_without_its_event_a_change_does_not_happen(client: Client, monkeypatch: pytest.MonkeyPatch) -> None:
    everything(client)
    client.put("k", b"one")

    def broken(*_: Any, **__: Any) -> None:
        raise BucketWeaveError("CATALOG_UNAVAILABLE")

    monkeypatch.setattr(journal, "record", broken)
    assert error_of(lambda: client.put("k", b"two")).code == "UNCERTAIN"
    assert error_of(lambda: client.delete("k")).code == "CATALOG_UNAVAILABLE"
    assert client.get("k").read() == b"one"
    assert len(client.versions.list("k")) == 1
    check_books(client)


def test_encrypted_copies_with_history_after_crashes(open_client: Open) -> None:
    keys = {"keys": LocalKeys({"k": b"1" * 32}, "k")}
    client, stores = several(open_client, "abc", copies=2, transforms=keys)
    everything(client)
    clock = client._engine.now() + 3_600_000 * 2
    for number, step in enumerate(("admitted", "uploaded", "evidence", "published", "deleted")):
        client.put("k", b"%d" % number)
        crash_at(client, step)
        change: Callable[[], Any] = (
            (lambda: client.delete("k")) if step == "deleted" else (lambda: client.put("k", b"x"))
        )
        with pytest.raises(SystemExit):
            change()
    client.reload(memory_config(stores, copies=2, transforms=keys, clock=lambda: clock))
    client.run_maintenance()
    assert client.audit.verify_chain().valid
    for version in client.versions.list("k"):
        if version.kind == "object":
            assert client.versions.get("k", version.generation).read()
    check_books(client)
    check_stores(client, stores)


def test_many_writers(open_client: Open, database: dict[str, Any]) -> None:
    """Whatever wins, the books are exact, every row has ended, and every version can be read."""
    stores = {name: Memory() for name in "abc"}
    config = memory_config(stores, copies=2, allow_deferred=True, database=database)
    clients = [open_client(config), open_client(config)]
    everything(clients[0])
    failures: Counter[str] = Counter()

    def work(seed: int) -> None:
        chance = random.Random(seed)
        for step in range(12):
            client, key = clients[chance.randrange(2)], f"k{chance.randrange(3)}"
            call: Callable[[], Any] = chance.choice(
                [
                    lambda: client.put(key, f"{seed} {step}".encode()),  # noqa: B023
                    lambda: client.put(key, iter([b"stream"]), size=6),  # noqa: B023
                    lambda: client.delete(key),  # noqa: B023
                    lambda: client.copies.copy(key, "copy", allow_transfer=True),  # noqa: B023
                    lambda: client.replicas.replicate(key, copies=3),  # noqa: B023
                    lambda: client.replicas.trim(key, copies=1),  # noqa: B023
                    lambda: client.versions.purge(older_than_ms=0, keep_last=2),  # noqa: B023
                    lambda: client.run_maintenance(max_items=5),  # noqa: B023
                ]
            )
            try:
                call()
            except BucketWeaveError as error:
                failures[error.code] += 1

    with ThreadPoolExecutor(6) as threads:
        list(threads.map(work, range(6)))
    assert set(failures) <= {"CONFLICT", "NOT_FOUND", "NO_ELIGIBLE_PROVIDER"}, failures
    client = clients[0]
    client.run_maintenance(max_items=1000)
    check_books(client)
    check_stores(client, stores)
    assert client.audit.verify_chain().valid
    open_rows = _rows(client, f"SELECT kind, state FROM bucketweave_transfers WHERE state NOT IN {TERMINAL}")
    assert not open_rows
    assert all(row["state"] == "healthy" for row in rows_of(client, "replicas"))
    for key in ("k0", "k1", "k2", "copy"):
        for version in client.versions.list(key):
            if version.kind == "object":
                assert client.versions.get(key, version.generation).read()
