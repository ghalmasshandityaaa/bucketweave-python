"""Several copies: writing, reading from them, and keeping their number."""

import io
import threading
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
    fail,
    memory_config,
    raw_s3,
    rows_of,
    s3_provider,
    several,
    transfers,
    usage_rows,
)

from bucketweave import Client
from bucketweave.domain.model import Receipt
from bucketweave.ports import ProviderFailure
from bucketweave.usecases import replicas

Open = Callable[..., Client]
DAY = 86_400_000
LIMITS = [{"metric": metric, "window": "none", "max": 10_000} for metric in ("requests", "ingress", "egress")]


def counted(names: str) -> dict[str, Any]:
    return {name: {"limits": LIMITS} for name in names}


LARGE = {name: {"limits": [{"metric": "requests", "window": "none", "max": 10_000}]} for name in "ab"}


def check_requests(client: Client, stores: dict[str, Memory]) -> None:
    """Every request that arrived at a store is counted for its group."""
    usage = usage_rows(client)
    seen = {name: sum(store.calls.values()) for name, store in stores.items()}
    assert {name: usage.get((name, "requests", ""), (0, 0))[1] for name in stores} == seen


def states(client: Client, key: str = "k") -> list[tuple[str, str]]:
    return [(copy.provider_id, copy.state) for copy in client.replicas.list(key)]


BODIES: dict[str, Callable[[], Any]] = {
    "bytes": lambda: b"body",
    "factory": lambda: lambda: io.BytesIO(b"body"),
    "stream": lambda: io.BytesIO(b"body"),
}


# Writing


@pytest.mark.parametrize("kind", BODIES)
def test_a_put_writes_every_copy(open_client: Open, database: dict[str, Any], kind: str) -> None:
    client, stores = several(open_client, "abc", copies=2, database=database, each=counted("abc"))
    assert client.inspect().features == ("replicas",)
    receipt = client.put("k", BODIES[kind](), size=4)
    assert (receipt.copies, receipt.deferred, receipt.provider_id) == (2, 0, "a")
    assert Receipt.from_stored(receipt.stored()).copies == 2
    assert [[data for data, _ in store.objects.values()] for store in stores.values()] == [[b"body"], [b"body"], []]
    assert states(client) == [("a", "healthy"), ("b", "healthy")]
    usage = usage_rows(client)
    assert (usage["b", "bytes", ""], usage["b", "ingress", ""]) == ((0, 4), (0, 4))
    check_books(client)
    check_requests(client, stores)
    client.put("k", BODIES[kind](), size=4)
    assert [len(store.objects) for store in stores.values()] == [1, 1, 0]
    assert client.delete("k").physical == "deleted"
    assert [len(store.objects) for store in stores.values()] == [0, 0, 0]
    check_books(client)
    check_requests(client, stores)


def test_a_failed_copy_moves_the_write_to_other_targets(open_client: Open) -> None:
    client, stores = several(open_client, "abc", copies=2, each=counted("abc"))
    stores["b"].before = fail("connect", "connect")
    receipt = client.put("k", b"body")
    assert (receipt.provider_id, states(client)) == ("a", [("a", "healthy"), ("c", "healthy")])
    assert (stores["a"].calls["put"], stores["b"].calls["put"], stores["c"].calls["put"]) == (2, 2, 1)
    client.cleanup()
    check_books(client)
    check_requests(client, stores)
    check_stores(client, stores)


def test_without_enough_targets_nothing_is_published(open_client: Open) -> None:
    client, stores = several(open_client, copies=2, each=counted("ab"))
    stores["b"].before = fail(*["connect"] * 9)
    assert error_of(lambda: client.put("k", b"body")).code == "PROVIDER_UNAVAILABLE"
    assert not client.exists("k")
    assert stores["a"].calls["put"] == 1
    client.cleanup()
    assert stores["a"].objects == {}
    assert usage_rows(client)["a", "bytes", ""] == (0, 0)
    check_books(client)
    check_requests(client, stores)


@pytest.mark.parametrize("kind", BODIES)
@pytest.mark.parametrize("bad", ["a", "b"])
def test_a_missing_copy_is_repaired_later(open_client: Open, kind: str, bad: str) -> None:
    clock = Clock()
    client, stores = several(open_client, copies=2, allow_deferred=True, each=counted("ab"), clock=clock)
    stores[bad].before = fail("connect", "connect")
    receipt = client.put("k", BODIES[kind](), size=4)
    good = "b" if bad == "a" else "a"
    assert (receipt.provider_id, receipt.copies, receipt.deferred) == (good, 1, 1)
    assert client.get("k").read() == b"body"
    assert states(client) == [(good, "healthy")]
    check_books(client)
    [job] = client.jobs.list()
    assert (job.kind, job.params, job.generation) == ("repair", {"copies": "2"}, receipt.generation)
    # The old key of the target waits for its deletion, and nothing is written there before that.
    stores[bad].before = fail("connect", on="delete")
    client.cleanup()
    clock.advance(60_000)
    client._engine.health.record(client._engine.snapshot.enabled["ab".index(bad)].fp, "write", False, clock.now)
    stores[bad].before = lambda operation, key: None
    client.run_maintenance()
    clock.advance(60_000)
    client.run_maintenance()
    assert sorted(states(client)) == [("a", "healthy"), ("b", "healthy")]
    assert client.head("k").revision == 2
    assert client.jobs.get(job.id).state == "done"
    check_books(client)
    check_requests(client, stores)
    check_stores(client, stores)


def test_fewer_than_min_writes_is_a_failure(open_client: Open) -> None:
    client, stores = several(open_client, "abc", copies=3, min_writes=2, allow_deferred=True)
    for name in "bc":
        stores[name].before = fail(*["connect"] * 9)
    assert error_of(lambda: client.put("k", b"body")).code == "PROVIDER_UNAVAILABLE"
    assert error_of(lambda: client.put("k", io.BytesIO(b"body"), size=4)).code == "REPLAY_REQUIRED"
    client.cleanup()
    assert stores["a"].objects == {}
    check_books(client)


def test_a_full_target_defers_a_copy(open_client: Open) -> None:
    full = [{"metric": "bytes", "window": "none", "max": 3}]
    client, _ = several(open_client, copies=2, allow_deferred=True, each={"b": {"limits": full}})
    receipt = client.put("k", b"body")
    assert (receipt.copies, receipt.deferred) == (1, 1)
    assert client.explain_write("x", size=4).deferred == 1
    client, _ = several(open_client, copies=2, each={"b": {"limits": full}})
    error = error_of(lambda: client.put("k", b"body"))
    assert error.reasons == {"a": "NO_INDEPENDENT_SET", "b": "INSUFFICIENT_STORAGE"}


def test_a_stream_that_breaks_stops_every_copy(open_client: Open) -> None:
    class Broken(io.BytesIO):
        def read(self, size: int | None = -1, /) -> bytes:
            raise OSError("disk")

    client, stores = several(open_client, copies=2)
    with pytest.raises(OSError, match="disk"):
        client.put("k", Broken(b"body"), size=4)
    assert error_of(lambda: client.put("k", io.BytesIO(b"long body"), size=4)).code == "INTEGRITY"
    client.cleanup()
    assert all(not store.objects for store in stores.values())
    check_books(client)


def test_a_large_stream_goes_to_all_at_the_pace_of_the_slowest(open_client: Open) -> None:
    client, stores = several(open_client, "abc", copies=3)
    size, largest, sent = 40 << 20, 0, 0

    class Source:
        def read(self, count: int = -1, /) -> bytes:
            nonlocal largest, sent
            count = min(count, size - sent)
            largest, sent = max(largest, count), sent + count
            return bytes(count)

    client.put("k", Source(), size=size)
    assert largest <= 1 << 20
    assert [len(data) for store in stores.values() for data, _ in store.objects.values()] == [size] * 3


@pytest.mark.parametrize("step", ["admitted", "uploaded", "evidence", "published"])
@pytest.mark.parametrize("deferred", [False, True])
def test_a_crash_while_writing_copies(open_client: Open, step: str, deferred: bool) -> None:
    clock = Clock()
    client, stores = several(open_client, copies=2, allow_deferred=deferred, clock=clock)
    if deferred:
        stores["b"].before = fail(*["connect"] * 2)
    client.put("old", b"x")
    crash_at(client, step)
    with pytest.raises(SystemExit):
        client.put("k", b"body", idempotency_token="t")
    check_books(client)
    clock.advance(600_000)
    for _ in range(6):
        client.run_maintenance()
        clock.advance(3_600_000)
    assert client.exists("k") == (step in ("evidence", "published"))
    if client.exists("k"):
        assert sorted(states(client)) == [("a", "healthy"), ("b", "healthy")]
    check_books(client)
    check_stores(client, stores)
    assert client.put("k", b"body", idempotency_token="t").copies >= 1
    assert client.get("k").read() == b"body"
    check_books(client)


def test_a_direct_upload_has_one_copy_first(open_client: Open) -> None:
    client, _ = several(open_client, copies=2)
    error = error_of(lambda: client.presign_put("k", size=4))
    assert (error.code, "allow_deferred" in (error.detail or "")) == ("UNSUPPORTED", True)
    clock = Clock()
    client, stores = several(open_client, copies=2, allow_deferred=True, clock=clock)
    ticket = client.presign_put("k", size=4)
    stores["a"].objects[ticket.url.removeprefix("mem:").split("?")[0]] = (b"body", "application/octet-stream")
    receipt = client.complete_upload(ticket.upload_id)
    assert (receipt.copies, receipt.deferred) == (1, 1)
    client.run_maintenance()
    assert states(client) == [("a", "healthy"), ("b", "healthy")]
    check_books(client)


# Reading


def test_reads_change_to_another_copy(open_client: Open) -> None:
    client, stores = several(open_client, copies=2, each=LARGE)
    body = bytes(range(256)) * 4096
    client.put("k", body)
    stores["a"].before = fail("connect", on="get")
    assert client.get("k").read() == body
    assert (stores["a"].calls["get"], stores["b"].calls["get"]) == (1, 1)

    class Breaks(io.BytesIO):
        def read(self, size: int | None = -1, /) -> bytes:
            if self.tell() >= 300_000:
                raise OSError
            return super().read(size)

    backend: Any = client._engine.snapshot.backends["a"]
    whole = backend.get
    backend.get = lambda *args: Breaks(whole(*args).getvalue())
    download = client.get("k", start=10)
    assert download.read() == body[10:]
    assert stores["b"].calls["get"] == 2
    check_requests(client, stores)


def test_a_copy_that_is_gone_is_replaced(open_client: Open) -> None:
    client, stores = several(open_client, copies=2, allow_deferred=True)
    client.put("k", b"body")
    stores["a"].objects.clear()
    assert client.get("k").read() == b"body"
    assert states(client) == [("b", "healthy"), ("a", "missing")]
    assert client.locate("k").provider_id == "b"
    assert client.head("k", verify=True).provider_id == "b"
    [job] = client.jobs.list()
    assert job.params == {"copies": "2"}
    # The same bytes are written again under the same key, which was counted all the time.
    stored = usage_rows(client)["a", "bytes", ""]
    assert [copy.state for copy in client.replicas.replicate("k")] == ["healthy", "healthy"]
    assert usage_rows(client)["a", "bytes", ""] == stored == (0, 4)
    assert transfers(client, "cleanup") == []
    check_books(client)
    check_stores(client, stores)


@pytest.mark.parametrize("step", ["copy-reserved", "uploaded", "copy-sent", None])
def test_writing_a_missing_copy_again_can_fail(open_client: Open, step: str | None) -> None:
    clock = Clock()
    client, stores = several(open_client, copies=2, clock=clock, each=counted("ab"))
    client.put("k", b"body")
    stores["a"].objects.clear()
    client.get("k").read()
    if step is None:
        stores["a"].before = fail(*["transient"] * 9)
        assert error_of(lambda: client.replicas.replicate("k")).code == "PROVIDER_UNAVAILABLE"
        stores["a"].before = lambda operation, key: None
        client._engine.health._targets.clear()
    else:
        crash_at(client, step)
        with pytest.raises(SystemExit):
            client.replicas.replicate("k")
    check_books(client)
    clock.advance(600_000)
    client.run_maintenance()
    assert states(client) == [("b", "healthy"), ("a", "missing")]
    assert transfers(client, "cleanup") == []  # it would delete the key of the copy
    check_books(client)
    client.replicas.replicate("k")
    assert sorted(states(client)) == [("a", "healthy"), ("b", "healthy")]
    check_books(client)
    check_stores(client, stores)


def refuses(store: Memory, *failures: Any, on: str = "get") -> None:
    store.before = fail(*failures, on=on)


def test_one_wrong_answer_does_not_hide_a_copy(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    refuses(stores["a"], ProviderFailure("missing", status=404))
    refuses(stores["b"], ProviderFailure("missing", status=404))
    assert error_of(lambda: client.get("k")).cause == "missing"
    assert states(client) == [("a", "healthy"), ("b", "healthy")]
    assert client.get("k").read() == b"body"


def test_no_bucket_says_nothing_about_a_copy(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    kept = dict(stores["a"].objects)
    stores["a"].objects.clear()
    refuses(stores["a"], *[ProviderFailure("missing", status=404, upstream_code="NoSuchBucket")] * 3)
    assert client.get("k").read() == b"body"
    assert [check.outcome for check in client.scrub.verify("k")] == ["unreachable", "ok"]
    assert states(client) == [("a", "healthy"), ("b", "healthy")]
    stores["a"].objects |= kept
    refuses(stores["a"], ProviderFailure("missing", status=404, upstream_code="NoSuchBucket"))
    refuses(stores["b"], ProviderFailure("missing", status=404, upstream_code="NoSuchBucket"))
    assert error_of(lambda: client.get("k")).code == "ROUTE_UNAVAILABLE"
    assert client.get("k").read() == b"body"


def test_a_key_that_another_namespace_uses_is_no_destination(open_client: Open, tmp_path: Path) -> None:
    client, stores = several(open_client, database={"path": str(tmp_path / "c.sqlite3")})
    generation = client.put("k", b"body").generation
    key = f"bw1/g/{generation}"
    stores["b"].objects[key] = (b"theirs", "x/y")
    other = open_client(memory_config(stores, namespace="other", database={"path": str(tmp_path / "c.sqlite3")}))
    assert other.imports.adopt("b", {key: "mine"})[0].outcome == "adopted"
    assert error_of(lambda: client.replicas.replicate("k", copies=2)).code == "CONFLICT"
    assert other.get("mine").read() == b"theirs"


def test_a_read_turns_no_feature_on(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    stores["a"].objects.clear()
    assert client.get("k").read() == b"body"
    assert (states(client), client.inspect().features) == ([("b", "healthy"), ("a", "missing")], ("replicas",))
    client.reload(memory_config(stores, copies=2, allow_deferred=True))
    client.put("other", b"body")
    stores["a"].objects.clear()
    client.get("other").read()
    assert [job.kind for job in client.jobs.list()] == ["repair"]
    # Also the only copy is marked, but by a read only.
    client.put("one", b"body")
    client.replicas.trim("one", copies=1)
    stores["a"].objects.clear()
    assert error_of(lambda: client.head("one", verify=True)).cause == "missing"
    assert states(client, "one") == [("a", "healthy")]
    assert error_of(lambda: client.get("one")).cause == "missing"
    assert states(client, "one") == [("a", "missing")]
    # Without the replicas table there is nothing to mark.
    single, only = several(open_client, "a")
    single.versions.enable()
    old = single.put("k", b"1")
    single.put("k", b"2")
    only["a"].objects.clear()
    assert error_of(lambda: single.versions.get("k", old.generation)).cause == "missing"
    assert single.inspect().features == ("versions",)


def test_the_last_copy_is_gone(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    for store in stores.values():
        store.objects.clear()
    error = error_of(lambda: client.get("k"))
    assert (error.code, error.cause) == ("ROUTE_UNAVAILABLE", "missing")
    assert error_of(lambda: client.get("k")).cause == "missing"
    assert client.delete("k").deleted
    check_books(client)


def test_a_copy_behind_an_open_breaker_is_asked_last(open_client: Open) -> None:
    client, stores = several(open_client, copies=2, clock=Clock())
    client.put("k", b"body")
    stores["a"].before = fail(*["connect"] * 3, on="get")
    for _ in range(4):
        assert client.get("k").read() == b"body"
    assert stores["a"].calls["get"] == 3
    assert client.explain_read("k").provider_id == "b"
    assert client.presign_get("k").url.startswith("mem:")


def test_a_hedged_read(open_client: Open) -> None:
    client, stores = several(open_client, copies=2, each=counted("ab"))
    client.put("k", b"body")
    release = threading.Event()
    stores["a"].before = lambda operation, key: None if operation != "get" else (release.wait(10), None)[1]
    assert client.get("k", hedge_after_ms=5).read() == b"body"
    assert (stores["a"].calls["get"], stores["b"].calls["get"]) == (1, 1)
    release.set()
    stores["a"].before = lambda operation, key: None
    check_requests(client, stores)
    # A quick answer costs no second request, and a failure is no reason to wait.
    assert client.get("k", hedge_after_ms=5000).read() == b"body"
    assert stores["b"].calls["get"] == 1
    stores["a"].before = fail("connect", on="get")
    assert client.get("k", hedge_after_ms=60_000).read() == b"body"
    assert error_of(lambda: client.get("k", hedge_after_ms=-1)).code == "INVALID_ARGUMENT"


# Changing the number


def test_backfill_and_trim(open_client: Open, database: dict[str, Any]) -> None:
    stores = {name: Memory() for name in "abc"}
    client = open_client(memory_config(stores, database=database))
    for number in range(4):
        client.put(f"logs/{number}", b"body")
    client.put("other", b"body")
    assert client.inspect().features == ()
    client.close()
    client = open_client(memory_config(stores, database=database, copies=2))
    assert client.get("logs/1").read() == b"body"
    job = client.replicas.backfill(prefix="logs/")
    job = client.jobs.run(job.id, max_items=3)
    assert (job.state, job.done, job.position) == ("pending", 3, "logs/2")
    client.run_maintenance()
    assert (client.jobs.get(job.id).state, client.jobs.get(job.id).done) == ("done", 4)
    assert states(client, "logs/3") == [("a", "healthy"), ("b", "healthy")]
    assert states(client, "other") == [("a", "healthy")]
    check_books(client)
    assert len(client.replicas.replicate("logs/3", copies=3)) == 3
    assert [copy.provider_id for copy in client.replicas.trim("logs/3")] == ["a", "b"]
    assert [copy.provider_id for copy in client.replicas.trim("logs/3", copies=1)] == ["a"]
    assert len(client.replicas.trim("logs/3", copies=1)) == 1
    check_books(client)
    check_stores(client, stores)


def test_trim_keeps_what_is_protected(open_client: Open) -> None:
    clock = Clock()
    client, _ = several(open_client, copies=2, clock=clock)
    generation = client.put("k", b"body").generation
    client.retention.set("k", generation, mode="governance", until=clock.now + DAY)
    assert error_of(lambda: client.replicas.trim("k", copies=1)).code == "RETENTION"
    clock.advance(DAY)
    client.retention.set_legal_hold("k", generation, True)
    assert error_of(lambda: client.replicas.trim("k", copies=1)).code == "RETENTION"
    assert len(client.replicas.list("k")) == 2
    client.retention.set_legal_hold("k", generation, False)
    assert len(client.replicas.trim("k", copies=1)) == 1


def relocate(client: Client, key: str, generation: str, source: str, grace: int = 0) -> Any:
    fp = client._engine.snapshot.config.provider(source).fp  # type: ignore[union-attr]
    with client._engine.operation() as op:
        return replicas.relocate(op, key, generation, fp, link_grace_ms=grace)


@pytest.mark.parametrize("copies", [1, 2])
@pytest.mark.parametrize("versions", [False, True])
def test_a_copy_moves_to_another_target(open_client: Open, copies: int, versions: bool) -> None:
    clock = Clock()
    client, stores = several(open_client, "abc", copies=copies, clock=clock, each=counted("abc"))
    if versions:
        client.versions.enable()
    old = client.put("k", b"old")
    new = client.put("k", b"body", metadata={"a": "b"})
    assert relocate(client, "k", new.generation, "a", 1000) is not None
    assert (client.head("k").revision, client.head("k").generation) == (3, new.generation)
    assert client.head("k").provider_id == "b"
    assert client.get("k").read() == b"body"
    assert f"bw1/g/{new.generation}" in stores["a"].objects  # signed links still work for a while
    assert relocate(client, "k", new.generation, "a") is None
    if versions:
        relocate(client, "k", old.generation, "a")
        assert client.versions.get("k", old.generation).read() == b"old"
        assert f"bw1/g/{old.generation}" not in stores["a"].objects or client.cleanup().completed
    clock.advance(1000)
    client.cleanup()
    assert stores["a"].objects == {}
    check_books(client)
    check_requests(client, stores)
    check_stores(client, stores)


@pytest.mark.parametrize("step", ["copy-reserved", "uploaded", "copy-sent"])
@pytest.mark.parametrize("feature", [False, True])
def test_a_crash_while_a_copy_is_made(open_client: Open, step: str, feature: bool) -> None:
    clock = Clock()
    client, stores = several(open_client, copies=2 if feature else 1, clock=clock)
    client.put("k", b"body")
    if feature:
        client.replicas.trim("k", copies=1)
    generation = client.head("k").generation
    crash_at(client, step)
    with pytest.raises(SystemExit):
        client.replicas.replicate("k") if feature else relocate(client, "k", generation, "a")
    check_books(client)
    clock.advance(600_000)
    client.run_maintenance()
    clock.advance(3_600_000)
    client.run_maintenance()
    assert client.get("k").read() == b"body"
    assert len([copy for copy in states(client) if copy[1] == "healthy"]) == 1
    if feature:
        client.replicas.replicate("k")
    else:
        relocate(client, "k", generation, "a")
        client.cleanup()
    check_books(client)
    check_stores(client, stores)


def test_an_object_that_is_replaced_while_it_is_copied(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    client.replicas.trim("k", copies=1)

    def replace(step: str) -> None:
        if step == "copy-sent":
            client._engine.checkpoint = lambda _: None
            client.put("k", b"new")

    client._engine.checkpoint = replace
    client.replicas.replicate("k")
    client.cleanup()
    assert client.get("k").read() == b"new"
    check_books(client)
    check_stores(client, stores)


def test_the_bytes_of_a_bad_source_are_not_passed_on(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    client.replicas.trim("k", copies=1)
    [key] = stores["a"].objects
    stores["a"].objects[key] = (b"bodx", "x/y")
    assert error_of(lambda: client.replicas.replicate("k")).code == "INTEGRITY"
    assert states(client) == [("a", "healthy")]
    client.cleanup()
    check_books(client)


def test_a_copy_without_an_answer_is_made_again_elsewhere(open_client: Open) -> None:
    client, stores = several(open_client, "abc", copies=2, clock=Clock())
    client.put("k", b"body")
    client.replicas.trim("k", copies=1)
    stores["b"].after = fail("transient", "transient")
    stores["b"].before = lambda operation, key: (
        (_ for _ in ()).throw(ProviderFailure("connect")) if operation == "head" else None
    )
    assert error_of(lambda: client.replicas.replicate("k")).code == "PROVIDER_UNAVAILABLE"
    assert transfers(client, "copy")[0]["state"] == "aborted"
    client.replicas.replicate("k")
    assert states(client) == [("a", "healthy"), ("c", "healthy")]
    check_books(client)


def test_two_clouds_for_real(open_client: Open, prefix: str, tmp_path: Path) -> None:
    config: Any = {
        "namespace": "app",
        "database": {"path": str(tmp_path / "r.sqlite3")},
        "copies": 2,
        "providers": [s3_provider("A", prefix), s3_provider("B", prefix), s3_provider("C", prefix)],
    }
    client = open_client(config)
    body = bytes(range(256)) * 20_000
    first = client.put("k", io.BytesIO(body), size=len(body))
    key = f"{prefix}/g/{first.generation}"
    raw_s3("A").delete_object(Bucket="bw-a", Key=key)
    assert client.get("k").read() == body
    assert states(client) == [("b", "healthy"), ("a", "missing")]
    assert len([copy for copy in client.replicas.replicate("k") if copy.state == "healthy"]) == 2
    assert raw_s3("A").get_object(Bucket="bw-a", Key=key)["Body"].read() == body
    assert client.scrub.verify("k")[0].outcome == "ok"
    assert client.delete("k").physical == "deleted"
    assert rows_of(client, "replicas") == []
    check_books(client)
