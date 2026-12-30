"""Reading copies back: bad ones are set aside and repaired."""

from collections.abc import Callable
from typing import Any

import pytest
from support import Clock, Memory, check_books, check_stores, error_of, fail, memory_config, rows_of, several

from bucketweave import Client, LocalKeys

Open = Callable[..., Client]
KEYS = {"keys": LocalKeys({"k1": b"1" * 32}, "k1")}


def damage(store: Memory, data: bytes = b"bodx") -> None:
    [key] = store.objects
    store.objects[key] = (data, "x/y")


@pytest.mark.parametrize("data", [b"bodx", b"bo", b"body and more"])
def test_a_bad_copy_is_set_aside_and_replaced(open_client: Open, data: bytes) -> None:
    events: list[Any] = []
    clock = Clock()
    client, stores = several(open_client, "abc", copies=2, on_event=events.append, clock=clock)
    client.put("k", b"body")
    damage(stores["a"], data)
    checked = client.scrub.verify("k")
    assert [(check.provider_id, check.outcome) for check in checked] == [("a", "quarantined"), ("b", "ok")]
    assert "copy.quarantined" in [event.type for event in events]
    assert client.get("k").read() == b"body"
    [bad] = [copy for copy in client.replicas.list("k") if copy.state == "quarantined"]
    assert (bad.provider_id, bad.last_error) == ("a", "INTEGRITY")
    client.run_maintenance()
    assert [(copy.provider_id, copy.state) for copy in client.replicas.list("k")] == [
        ("b", "healthy"),
        ("a", "quarantined"),
        ("c", "healthy"),
    ]
    assert stores["a"].objects  # kept as evidence
    check_books(client)
    check_stores(client, stores)
    assert client.replicas.list("k")[0].verified_at == clock.now


def test_the_only_copy_is_bad(client: Client, store: Memory) -> None:
    client.put("k", b"body")
    damage(store)
    assert [check.outcome for check in client.scrub.verify("k")] == ["quarantined"]
    assert client.inspect().features == ("jobs", "replicas")
    error = error_of(lambda: client.get("k"))
    assert (error.code, error.detail) == ("INTEGRITY", "no healthy copy is left")
    assert client.jobs.list() == []  # nothing to repair it from
    client.put("k", b"new")
    assert client.get("k").read() == b"new"
    check_books(client)


def test_a_copy_that_does_not_answer_is_left_alone(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    stores["b"].before = fail(*["connect"] * 3, on="get")
    client._engine.sleep = lambda seconds: None
    assert [(check.provider_id, check.outcome) for check in client.scrub.verify("k")] == [
        ("b", "unreachable"),
        ("a", "ok"),
    ]
    assert all(copy.state == "healthy" for copy in client.replicas.list("k"))


def test_an_object_without_a_known_hash(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    client.versions.enable()

    def forget() -> None:
        client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_routes SET sha256 = NULL"))

    sha256 = client.head("k").sha256
    forget()
    client.scrub.verify("k")
    assert (client.head("k").sha256, client.head("k").revision) == (sha256, 1)
    forget()
    damage(stores["b"])
    stores["b"].describes = False
    assert {check.outcome for check in client.scrub.verify("k")} == {"unknown"}
    assert client.head("k").sha256 is None
    assert [copy.state for copy in client.replicas.list("k")] == ["healthy", "healthy"]


def test_a_scrub_covers_every_version_and_goes_on(open_client: Open, database: dict[str, Any]) -> None:
    clock = Clock()
    stores = {name: Memory() for name in "ab"}
    client = open_client(memory_config(stores, copies=2, database=database, clock=clock))
    client.versions.enable()
    for key in ("a", "b", "c", "x"):
        client.put(key, b"old")
        client.put(key, b"new")
    client.delete("b")
    report = client.scrub.run(prefix="", max_items=2)
    assert (report.examined, report.ok, report.bytes) == (8, 8, 24)
    report = client.scrub.run(cursor=report.cursor)
    assert (report.examined, report.cursor) == (8, None)
    old = next(row for row in rows_of(client, "versions") if row["logical_key"] == "b" and row["kind"] == "object")
    stores["a"].objects[old["physical_key"]] = (b"xxx", "x/y")
    job = client.scrub.start()
    client.run_maintenance(max_items=3)
    client.run_maintenance()
    done = client.jobs.get(job.id)
    assert (done.state, done.done, done.failed) == ("done", 15, 1)
    assert client.versions.get("b", old["generation"]).read() == b"old"
    assert client.scrub.sample(2).examined == 4
    check_books(client)


def test_encrypted_objects(open_client: Open) -> None:
    client, stores = several(open_client, copies=2, transforms=KEYS)
    client.put("k", b"body" * 1000)
    assert {check.outcome for check in client.scrub.verify("k")} == {"ok"}
    [key] = stores["b"].objects
    data = bytearray(stores["b"].objects[key][0])
    data[50] ^= 1
    stores["b"].objects[key] = (bytes(data), "x/y")
    assert [check.outcome for check in client.scrub.verify("k")] == ["quarantined", "ok"]
    client.reload(memory_config(stores, copies=2))
    assert [(check.outcome, check.code) for check in client.scrub.verify("k")] == [("skipped", "KEY_UNAVAILABLE")] * 2
    assert client.scrub.run().skipped == 2


@pytest.mark.parametrize("state", ["missing", "quarantined"])
def test_a_copy_that_is_right_after_all_is_healthy_again(open_client: Open, state: str) -> None:
    events: list[Any] = []
    client, stores = several(open_client, copies=2, on_event=events.append)
    client.put("k", b"body")
    good = {name: dict(store.objects) for name, store in stores.items()}
    for store in stores.values():
        damage(store) if state == "quarantined" else store.objects.clear()
    client.scrub.verify("k")
    assert [copy.state for copy in client.replicas.list("k")] == [state, state]
    assert error_of(lambda: client.get("k")).code in ("INTEGRITY", "ROUTE_UNAVAILABLE")
    # Nothing changes as long as they are not what was recorded.
    assert [check.outcome for check in client.scrub.verify("k")] == [state, state]
    for name, store in stores.items():
        store.objects = good[name]
    assert [check.outcome for check in client.scrub.verify("k")] == ["ok", "ok"]
    assert [copy.state for copy in client.replicas.list("k")] == ["healthy", "healthy"]
    assert client.get("k").read() == b"body"
    assert [event.type for event in events].count("copy.verified") == 2
    check_books(client)
