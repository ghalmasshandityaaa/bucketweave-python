"""Versions, retention and legal hold, against every path that deletes bytes."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from support import (
    Clock,
    Memory,
    check_books,
    check_stores,
    crash_at,
    error_of,
    memory_config,
    raw_s3,
    rows_of,
    s3_provider,
    several,
    transfers,
)

from bucketweave import Client
from bucketweave.domain.states import TERMINAL

Open = Callable[..., Client]
DAY = 86_400_000
LOCK = {"objectLock": True}


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(open_client: Open, store: Memory, clock: Clock) -> Client:
    return open_client(memory_config({"mem": store}, clock=clock))


def bytes_of(store: Memory) -> list[bytes]:
    return sorted(data for data, _ in store.objects.values())


def test_history_on_every_database(open_client: Open, database: dict[str, Any]) -> None:
    store, clock = Memory(), Clock()
    client = open_client(memory_config({"mem": store}, database=database, clock=clock))
    old = client.put("é/k", b"0")
    assert [version.current for version in client.versions.list("é/k")] == [True]
    client.versions.enable()
    first = client.put("é/k", b"1", metadata={"n": "1"})
    second = client.put("é/k", b"2")
    assert client.delete("é/k").physical == "retained"
    assert error_of(lambda: client.get("é/k")).code == "NOT_FOUND"
    clock.advance(1000)
    listed = client.versions.list("é/k")
    assert [(version.revision, version.kind, version.current) for version in listed] == [
        (4, "marker", False),
        (3, "object", False),
        (2, "object", False),
        (1, "object", False),
    ]
    assert [version.generation for version in listed[1:]] == [second.generation, first.generation, old.generation]
    assert listed[0].noncurrent_at is None
    assert client.versions.get("é/k", old.generation).read() == b"0"
    assert client.versions.get("é/k", first.generation, start=0, end=0).read() == b"1"
    assert client.versions.head("é/k", first.generation).metadata == {"n": "1"}
    check_books(client)
    restored = client.versions.restore("é/k", first.generation)
    assert (restored.revision, restored.generation != first.generation) == (5, True)
    assert client.head("é/k").metadata == {"n": "1"}
    assert client.get("é/k").read() == b"1"
    assert store.calls["copy"] == 1  # the provider copied it
    marker = client.versions.list("é/k")[1]
    assert (marker.kind, marker.noncurrent_at) == ("marker", clock.now)
    assert client.versions.delete("é/k", marker.generation).physical == "none"
    assert client.versions.delete("é/k", old.generation).physical == "deleted"
    assert error_of(lambda: client.versions.get("é/k", old.generation)).code == "NOT_FOUND"
    assert client.versions.list("é/k", limit=1, before_revision=3)[0].generation == first.generation
    check_books(client)
    check_stores(client, {"mem": store})


def test_what_cannot_be_removed_or_restored(client: Client) -> None:
    client.versions.enable()
    live = client.put("k", b"1")
    error = error_of(lambda: client.versions.delete("k", live.generation))
    assert (error.code, "delete the key first" in (error.detail or "")) == ("CONFLICT", True)
    assert error_of(lambda: client.versions.restore("k", live.generation)).code == "CONFLICT"
    client.delete("k")
    marker = client.versions.list("k")[0]
    assert error_of(lambda: client.versions.restore("k", marker.generation)).code == "NOT_FOUND"
    assert error_of(lambda: client.versions.delete("other", live.generation)).code == "NOT_FOUND"
    assert error_of(lambda: client.versions.get("k", "x")).code == "INVALID_ARGUMENT"
    # Without its marker the key stays deleted.
    client.versions.delete("k", marker.generation)
    assert not client.exists("k")
    assert client.put("k", b"2").revision == 3


def test_suspended_keeps_only_what_was_kept(client: Client, store: Memory) -> None:
    client.versions.enable()
    client.put("k", b"1")
    client.versions.suspend()
    client.put("k", b"2")
    client.put("k", b"3")
    assert bytes_of(store) == [b"1", b"3"]
    assert [version.size for version in client.versions.list("k")] == [1, 1]
    assert client.delete("k").physical == "deleted"
    assert bytes_of(store) == [b"1"]
    assert [version.kind for version in client.versions.list("k")] == ["object"]
    check_books(client)


def test_purge_by_age_and_number(client: Client, store: Memory, clock: Clock) -> None:
    client.versions.enable()
    for key in ("a", "b", "z/1"):
        for body in (b"1", b"22", b"333", b"4444"):
            client.put(key, body)
            clock.advance(DAY)
    held = client.versions.list("a")[2]
    client.retention.set_legal_hold("a", held.generation, True)
    report = client.versions.purge(older_than_ms=DAY, keep_last=1, prefix="", max_items=2)
    assert (report.removed, report.protected, report.bytes_released) == (2, 1, 1 + 2)
    assert report.cursor is not None
    report = client.versions.purge(older_than_ms=DAY, keep_last=1, cursor=report.cursor)
    assert (report.removed, report.cursor) == (3, None)
    assert [version.size for version in client.versions.list("a")] == [4, 3, 2]
    assert [version.size for version in client.versions.list("b")] == [4, 3]
    assert client.versions.purge(older_than_ms=10 * DAY).removed == 0
    client.delete("b")
    clock.advance(DAY)
    assert client.versions.purge(older_than_ms=DAY, prefix="b").removed == 3  # both objects and the lonely marker
    assert client.versions.list("b") == []
    check_books(client)
    check_stores(client, {"mem": store})


def test_a_tombstone_with_history_is_not_pruned(client: Client, clock: Clock) -> None:
    client.versions.enable()
    client.put("k", b"1")
    client.delete("k")
    client.put("plain", b"1")
    clock.advance(40 * DAY)
    client.run_maintenance()
    assert client.put("k", b"2").revision == 3  # not 1 again, which the old version has


@pytest.mark.parametrize("step", ["deleted", "published"])
def test_a_crash_after_the_commit_changes_nothing(client: Client, store: Memory, clock: Clock, step: str) -> None:
    client.versions.enable()
    client.put("k", b"1")
    crash_at(client, step)
    change: Callable[[], Any] = {"deleted": lambda: client.delete("k"), "published": lambda: client.put("k", b"2")}[
        step
    ]
    with pytest.raises(SystemExit):
        change()
    clock.advance(3_600_000)
    client.run_maintenance()
    assert b"1" in bytes_of(store)
    check_books(client)
    check_stores(client, {"mem": store})


# Retention


def hold(client: Client, key: str, generation: str, how: str, clock: Clock) -> None:
    if how == "legal hold":
        client.retention.set_legal_hold(key, generation, True)
    else:
        client.retention.set(
            key, generation, mode="governance" if how == "governance" else "compliance", until=clock.now + DAY
        )


@pytest.mark.parametrize("how", ["governance", "compliance", "legal hold"])
def test_every_path_that_deletes_bytes_respects_it(client: Client, store: Memory, clock: Clock, how: str) -> None:
    receipt = client.put("k", b"held")
    hold(client, "k", receipt.generation, how, clock)
    assert client.inspect().features == ("versions",)
    # Versions were never enabled, so a delete would lose the bytes.
    assert error_of(lambda: client.delete("k")).code == "RETENTION"
    assert client.get("k").read() == b"held"
    client.put("k", b"new")
    assert bytes_of(store) == [b"held", b"new"]
    assert error_of(lambda: client.versions.delete("k", receipt.generation)).code == "RETENTION"
    assert client.versions.purge(older_than_ms=0).protected == 1
    clock.advance(1000)
    client.run_maintenance()
    client.cleanup()
    assert bytes_of(store) == [b"held", b"new"]
    client.versions.enable()
    assert client.delete("k").physical == "retained"
    clock.advance(DAY)
    if how == "legal hold":
        assert error_of(lambda: client.versions.delete("k", receipt.generation)).code == "RETENTION"
        client.retention.set_legal_hold("k", receipt.generation, False)
    assert client.versions.delete("k", receipt.generation).physical == "deleted"
    assert bytes_of(store) == [b"new"]
    check_books(client)


def test_an_unfinished_deletion_finds_the_hold(client: Client, store: Memory, clock: Clock) -> None:
    """A cleanup row that another engine wrote, or an old one, never wins over a row that refers to the bytes."""
    receipt = client.put("k", b"held")
    client.retention.set_legal_hold("k", receipt.generation, True)
    client.put("k", b"new")
    key = rows_of(client, "versions")[0]["physical_key"]
    client.put("other", b"x")
    client.delete("other")
    client._engine.db.write(
        lambda tx: tx.run(
            "UPDATE bucketweave_transfers SET state = 'pending', next_at = 0, physical_key = ? WHERE kind = 'cleanup'",
            key,
        )
    )
    client.cleanup()
    assert b"held" in bytes_of(store)
    assert {row["last_error"] for row in transfers(client, "cleanup")} == {"CONFLICT"}


def test_who_may_shorten_a_retention(open_client: Open, store: Memory, clock: Clock) -> None:
    allowed = {"write", "maintain"}
    client = open_client(
        memory_config({"mem": store}, clock=clock, authorizer=lambda request: request.action in allowed)
    )
    me: dict[str, Any] = {"principal": "me"}
    generation = client.put("k", b"x", **me).generation

    def retain(mode: Any, days: int) -> Any:
        return client.retention.set("k", generation, mode=mode, until=clock.now + days * DAY, **me)

    retain("governance", 5)
    assert retain("governance", 9).retain_until == clock.now + 9 * DAY
    assert error_of(lambda: retain("governance", 1)).code == "ACCESS_DENIED"
    allowed.add("bypass-retention")
    assert retain("governance", 1).retention_mode == "governance"
    assert retain("compliance", 2).retention_mode == "compliance"
    error = error_of(lambda: retain("compliance", 1))
    assert (error.code, error.detail) == ("RETENTION", "compliance retention cannot be shortened")
    assert error_of(lambda: retain("governance", 9)).code == "RETENTION"
    allowed.remove("bypass-retention")
    client.retention.set_legal_hold("k", generation, True, **me)
    assert error_of(lambda: client.retention.set_legal_hold("k", generation, False, **me)).code == "ACCESS_DENIED"


def test_a_provider_that_enforces_it_needs_the_capability(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock))
    generation = client.put("k", b"x").generation

    def enforce(client: Client) -> Any:
        return client.retention.set("k", generation, mode="governance", until=clock.now + DAY, provider_enforced=True)

    error = error_of(lambda: enforce(client))
    assert (error.code, error.detail) == ("UNSUPPORTED", "capability objectLock")
    assert client.inspect().features == ()
    client = open_client(memory_config({"mem": store}, clock=clock, capabilities=LOCK))
    generation = client.put("k", b"x").generation
    enforce(client)
    assert list(store.locks.values()) == [("governance", clock.now + DAY)]
    assert rows_of(client, "versions")[0]["provider_enforced"] == 1


def test_object_lock_on_a_real_store(open_client: Open, prefix: str, tmp_path: Path) -> None:
    import time

    from botocore.exceptions import ClientError

    raw, bucket = raw_s3("B"), prefix
    raw.create_bucket(Bucket=bucket, ObjectLockEnabledForBucket=True)
    provider = s3_provider("B", prefix, bucket=bucket, capabilities={"versionedBucket": True})
    config: Any = {"namespace": "app", "database": {"path": str(tmp_path / "r.sqlite3")}, "providers": [provider]}
    client = open_client(config)
    receipt = client.put("k", b"x")
    until = int(time.time() * 1000) + DAY
    client.retention.set("k", receipt.generation, mode="governance", until=until, provider_enforced=True)
    key = f"{prefix}/g/{receipt.generation}"
    [version] = raw.list_object_versions(Bucket=bucket, Prefix=key)["Versions"]
    with pytest.raises(ClientError):
        raw.delete_object(Bucket=bucket, Key=key, VersionId=version["VersionId"])
    raw.delete_object(Bucket=bucket, Key=key, VersionId=version["VersionId"], BypassGovernanceRetention=True)
    raw.delete_bucket(Bucket=bucket)


# With other extensions


def test_versions_with_replicas(open_client: Open, clock: Clock) -> None:
    client, stores = several(open_client, copies=2, clock=clock)
    client.versions.enable()
    first = client.put("k", b"1")
    client.put("k", b"22")
    assert [bytes_of(store) for store in stores.values()] == [[b"1", b"22"], [b"1", b"22"]]
    assert client.versions.get("k", first.generation).read() == b"1"
    stores["a"].objects.clear()
    assert client.versions.get("k", first.generation).read() == b"1"  # from the other copy
    check_books(client)
    assert client.versions.delete("k", first.generation).physical == "deleted"
    assert bytes_of(stores["b"]) == [b"22"]
    client.delete("k")
    client.versions.purge(older_than_ms=0)
    assert bytes_of(stores["b"]) == []
    assert rows_of(client, "replicas") == []
    check_books(client)


def test_restore_with_several_copies_and_a_token_free_crash(open_client: Open, clock: Clock) -> None:
    client, stores = several(open_client, copies=2, clock=clock)
    client.versions.enable()
    first = client.put("k", b"1")
    client.put("k", b"22")
    crash_at(client, "evidence")
    with pytest.raises(SystemExit):
        client.versions.restore("k", first.generation)
    clock.advance(600_000)
    client.run_maintenance()  # the evidence was stored, so the restore is finished
    assert client.get("k").read() == b"1"
    assert client.head("k").revision == 3
    assert all(row["state"] in TERMINAL for row in transfers(client) if row["kind"] != "cleanup")
    check_books(client)
    check_stores(client, stores)


def test_a_version_is_as_young_as_its_last_write(client: Client, clock: Clock) -> None:
    client.put("k", b"1")
    clock.advance(DAY)
    client.put("k", b"2")  # the key is a day old, this object is not
    written = clock.now
    client.versions.enable()
    clock.advance(DAY)
    client.put("k", b"3")
    assert [version.created_at for version in client.versions.list("k")] == [written + DAY, written]


def test_a_restore_with_a_token(client: Client, store: Memory) -> None:
    client.versions.enable()
    old = client.put("k", b"1")
    client.put("k", b"2")
    first = client.versions.restore("k", old.generation, idempotency_token="t")
    client.put("k", b"3")
    client.versions.delete("k", old.generation)
    again = client.versions.restore("k", old.generation, idempotency_token="t")
    assert (again.generation, again.replayed, client.get("k").read()) == (first.generation, True, b"3")
    error = error_of(lambda: client.versions.restore("k", first.generation, idempotency_token="t"))
    assert error.code == "IDEMPOTENCY_MISMATCH"
    assert error_of(lambda: client.versions.restore("k", old.generation)).code == "NOT_FOUND"


def test_nothing_of_this_without_the_feature(client: Client) -> None:
    client.put("k", b"1")
    assert client.versions.purge(older_than_ms=0).examined == 0
    assert client.versions.list("nothing") == []
    assert client.inspect().features == ()
