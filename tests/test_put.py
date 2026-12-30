"""Writes against a store in memory: retries, other targets, tokens, crashes and what the catalog says afterwards."""

import io
import time
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from support import Clock, Memory, check_books, memory_config, query, several, transfers, usage_rows

from bucketweave import BucketWeaveError, Client
from bucketweave.ports import ProviderFailure

Open = Callable[..., Client]


class Crash(BaseException):
    """Stops an operation like the end of its process."""


def crash_at(client: Client, name: str) -> None:
    def checkpoint(reached: str) -> None:
        if reached == name:
            raise Crash

    client._engine.checkpoint = checkpoint


def fail(*classes: Any, on: str = "put") -> Callable[[str, str], None]:
    """Raises the given failures, one for each request of the kind; None lets one through."""
    left = list(classes)

    def hook(operation: str, key: str) -> None:
        if operation == on and left:
            failure = left.pop(0)
            if failure is not None:
                raise failure if isinstance(failure, Exception) else ProviderFailure(failure)

    return hook


def error_of(call: Callable[[], Any]) -> BucketWeaveError:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    # A traceback must not lead to the exception of an SDK, which can hold signed URLs.
    assert (caught.value.__cause__, caught.value.__context__) == (None, None)
    return caught.value


class Broken(io.BytesIO):
    def read(self, size: int | None = -1, /) -> bytes:
        raise OSError("disk")


WRONG: dict[str, Callable[[], Any]] = {
    "short": lambda: io.BytesIO(b"a"),
    "long": lambda: io.BytesIO(b"x" * 10),
    "raises": Broken,
}


@pytest.mark.parametrize("copies", [1, 2])
@pytest.mark.parametrize("kind", WRONG)
def test_a_wrong_body_does_not_close_the_provider_for_others(open_client: Open, kind: str, copies: int) -> None:
    client, _ = several(open_client, copies=copies)
    for _ in range(3):
        with pytest.raises((BucketWeaveError, OSError)):
            client.put("k", WRONG[kind](), size=9)
    assert client.health()[0].write == "closed"


@pytest.mark.parametrize("kind", WRONG)
def test_a_wrong_part_does_not_close_the_provider_for_others(client: Client, kind: str) -> None:
    session = client.multipart.begin("m", size=(5 << 20) + 9, part_size=5 << 20)
    for _ in range(3):
        with pytest.raises((BucketWeaveError, OSError)):
            client.multipart.upload_part(session.upload_id, 2, WRONG[kind](), size=9)
    assert client.health()[0].write == "closed"


def test_a_caller_that_stops_does_not_close_the_provider_for_others(client: Client, store: Memory) -> None:
    def slow(operation: str, key: str) -> None:
        time.sleep(0.1)
        raise ProviderFailure("transient")

    store.before = slow
    for _ in range(3):
        assert error_of(lambda: client.put("k", b"x", timeout_ms=50)).code == "TIMEOUT"
    assert client.health()[0].write == "closed"


def test_a_wrong_body_does_not_use_up_the_probe(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock, retry={"write_attempts": 1}))
    store.before = fail(*["connect"] * 3)
    for _ in range(3):
        error_of(lambda: client.put("k", b"x"))
    assert client.health()[0].write == "open"
    clock.advance(30_000)
    assert error_of(lambda: client.put("k", io.BytesIO(b"a"), size=9)).code == "INTEGRITY"
    assert client.health()[0].write == "half-open"
    client.put("k", b"x")
    assert client.health()[0].write == "closed"


def test_put_get_and_replace(client: Client, store: Memory) -> None:
    first = client.put("a/é ../x", b"one", content_type="text/plain", metadata={"n": "1"}, tags={"t": "x"})
    assert (first.revision, first.size, first.provider_id, first.replayed) == (1, 3, "mem", False)
    info = client.head("a/é ../x")
    assert (info.metadata, info.tags, info.content_type, info.sha256) == (
        {"n": "1"},
        {"t": "x"},
        "text/plain",
        first.sha256,
    )
    second = client.put("a/é ../x", io.BytesIO(b"twoo"), size=4)
    assert second.revision == 2
    assert second.generation != first.generation
    assert client.get("a/é ../x").read() == b"twoo"
    assert list(store.objects) == [f"bw1/g/{second.generation}"]  # the replaced bytes are gone
    assert usage_rows(client) == {("mem", "bytes", ""): (0, 4), ("mem", "objects", ""): (0, 1)}
    check_books(client)


@pytest.mark.parametrize("body", [b"", bytearray(b"abc"), memoryview(b"abc"), [b"a", b"", b"bc"], io.BytesIO(b"abc")])
def test_kinds_of_bodies(client: Client, body: Any) -> None:
    size = 0 if body == b"" else 3
    client.put("k", body, size=size)
    assert client.get("k").read() == (b"" if size == 0 else b"abc")


def test_arguments_are_checked_before_anything_happens(client: Client, store: Memory) -> None:
    for call, code in (
        (lambda: client.put("", b""), "INVALID_ARGUMENT"),
        (lambda: client.put("a\0", b""), "INVALID_ARGUMENT"),
        (lambda: client.put("\ud800", b""), "INVALID_ARGUMENT"),
        (lambda: client.put("k", "text"), "INVALID_ARGUMENT"),  # type: ignore[arg-type]
        (lambda: client.put("k", 5), "INVALID_ARGUMENT"),  # type: ignore[arg-type]
        (lambda: client.put("k", b"abc", size=4), "INVALID_ARGUMENT"),
        (lambda: client.put("k", b"", content_type="a\nb"), "INVALID_ARGUMENT"),
        (lambda: client.put("k", b"", metadata={"a": "\ud800"}), "INVALID_ARGUMENT"),
        (lambda: client.put("k", b"", sha256="ABC"), "INVALID_ARGUMENT"),
        (lambda: client.put("k", b"", timeout_ms=0), "INVALID_ARGUMENT"),
        (lambda: client.put("k", io.BytesIO(b"abc")), "LENGTH_REQUIRED"),
        (lambda: client.put("k", b"abc", sha256="0" * 64), "INTEGRITY"),
    ):
        assert error_of(call).code == code
    with pytest.raises(TypeError):
        client.put("k", b"", colour="red")  # type: ignore[call-arg]
    assert (transfers(client), store.calls) == ([], {})


def test_preconditions(client: Client) -> None:
    assert error_of(lambda: client.put("k", b"1", if_revision=1)).code == "CONFLICT"
    client.put("k", b"1", if_absent=True)
    assert error_of(lambda: client.put("k", b"2", if_absent=True)).code == "CONFLICT"
    assert error_of(lambda: client.put("k", b"2", if_revision=2)).code == "CONFLICT"
    assert client.put("k", b"2", if_revision=1).revision == 2
    client.delete("k")
    assert client.put("k", b"3", if_absent=True).revision == 4
    check_books(client)


# Retries


def two(open_client: Open, **options: Any) -> tuple[Client, Memory, Memory]:
    a, b = Memory(), Memory()
    return open_client(memory_config({"a": a, "b": b}, **options)), a, b


@pytest.mark.parametrize("failure_class", ["connect", "throttled", "transient"])
def test_the_same_target_twice_then_the_next(open_client: Open, failure_class: Any) -> None:
    client, a, b = two(open_client)
    a.before = fail(failure_class, failure_class, failure_class)
    receipt = client.put("k", b"body")
    assert (receipt.provider_id, a.calls["put"], b.calls["put"]) == ("b", 2, 1)
    [row] = transfers(client, "put")
    assert (row["state"], row["attempt"], row["charges"], row["generation"]) == (
        "committed",
        2,
        "[]",
        receipt.generation,
    )
    [left] = transfers(client, "cleanup")
    assert left["provider_id"] == "a"
    assert (left["final_after"] is not None) == (failure_class == "transient")
    check_books(client)
    client.cleanup()
    check_books(client)
    assert (("a", "bytes", "") in usage_rows(client) and usage_rows(client)["a", "bytes", ""][1] == 4) == (
        failure_class == "transient"
    )


def test_three_attempts_are_the_budget(open_client: Open) -> None:
    client, a, b = two(open_client)
    a.before, b.before = fail(*["connect"] * 5), fail(*["connect"] * 5)
    error = error_of(lambda: client.put("k", b"body"))
    assert (error.code, error.cause, a.calls["put"], b.calls["put"]) == ("PROVIDER_UNAVAILABLE", "connect", 2, 1)
    assert client.transfer_status(error.operation_id or "").state == "cleanup-pending"
    check_books(client)


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (ProviderFailure("auth", status=403), "PROVIDER_AUTH"),
        (ProviderFailure("invalid", status=400), "PROVIDER_REJECTED"),
        (ProviderFailure("invalid", status=501), "UNSUPPORTED"),
    ],
)
def test_auth_and_invalid_stop(open_client: Open, failure: Any, code: str) -> None:
    client, a, b = two(open_client)
    a.before = fail(failure)
    assert error_of(lambda: client.put("k", b"body")).code == code
    assert (a.calls["put"], b.calls["put"]) == (1, 0)
    assert client.put("k", b"body").provider_id == "a"  # nothing is suspended
    check_books(client)


def test_quota_suspends_the_billing_group_for_every_client(open_client: Open) -> None:
    a, a2, b = Memory(), Memory(), Memory()
    each = {"a": {"billing_group": "acct"}, "a2": {"billing_group": "acct"}}
    client = open_client(memory_config({"a": a, "a2": a2, "b": b}, each=each))
    a.before = fail("quota")
    assert client.put("k", b"body").provider_id == "b"
    assert (a.calls["put"], a2.calls["put"], b.calls["put"]) == (1, 0, 1)
    reasons = {entry.id: entry.reason for entry in client.explain_write("x", size=1).candidates}
    assert reasons == {"a": "SUSPENDED", "a2": "SUSPENDED", "b": "FIRST_ELIGIBLE"}
    names = query(client, "SELECT namespace, name FROM bucketweave_cursors WHERE name LIKE 'breaker:%'")
    fps = [entry.fp for entry in client._engine.snapshot.enabled if entry.group == "acct"]
    assert sorted(names) == sorted(("", f"breaker:{fp}:write") for fp in fps)
    check_books(client)


def test_retry_after_goes_elsewhere_first_and_waits_only_without_another(open_client: Open) -> None:
    client, a, _b = two(open_client)
    a.before = fail(ProviderFailure("throttled", retry_after_ms=5000))
    assert client.put("k", b"body").provider_id == "b"
    assert a.calls["put"] == 1

    alone = Memory()
    waited: list[float] = []
    client = open_client(memory_config({"a": alone}))
    client._engine.sleep = waited.append
    alone.before = fail(ProviderFailure("throttled", retry_after_ms=5000))
    assert client.put("k", b"body").provider_id == "a"
    assert (waited, alone.calls["put"]) == ([5.0], 2)

    alone.before = fail(ProviderFailure("throttled", retry_after_ms=5000))
    client._engine.health._targets.clear()
    error = error_of(lambda: client.put("k2", b"body", timeout_ms=4000))
    assert (error.code, error.retry_after_ms) == ("THROTTLED", 5000)
    check_books(client)


def test_an_upload_that_arrived_without_an_answer_is_found(client: Client, store: Memory) -> None:
    store.after = fail("transient")
    receipt = client.put("k", b"body")
    assert (store.calls["put"], store.calls["head"], receipt.revision) == (1, 1, 1)
    check_books(client)


def test_nobody_can_say_what_happened(client: Client, store: Memory) -> None:
    store.after = fail("transient")
    store.before = fail("connect", "transient", "connect", on="head")
    error = error_of(lambda: client.put("k", b"body", idempotency_token="t"))
    assert store.calls["head"] == 3
    assert (error.code, error.uncertain, error.retryable) == ("UNCERTAIN", True, False)
    assert client.transfer_status(error.operation_id or "").state == "uncertain"
    assert not client.exists("k")
    check_books(client)
    again = client.put("k", b"body", idempotency_token="t")
    assert (again.operation_id, again.replayed) == (error.operation_id, False)
    [left] = transfers(client, "cleanup")
    assert left["final_after"] is not None
    check_books(client)


def test_other_bytes_under_the_key_are_abandoned(client: Client, store: Memory) -> None:
    def damage(operation: str, key: str) -> None:
        if operation == "put" and store.calls["put"] == 1:
            store.objects[key] = (b"xxxx", "text/plain")
            raise ProviderFailure("transient")

    store.after = damage
    receipt = client.put("k", b"body")
    assert store.calls["put"] == 2
    assert client.get("k").read() == b"body"
    [row] = transfers(client, "put")
    [left] = transfers(client, "cleanup")
    assert row["attempt"] == 2
    assert left["generation"] != receipt.generation
    check_books(client)


def test_a_wrong_etag_is_an_integrity_failure(open_client: Open) -> None:
    store = Memory()
    client = open_client(memory_config({"mem": store}))
    backend = client._engine.snapshot.backends["mem"]
    real = backend.put
    from bucketweave.ports import Stored

    backend.put = lambda *args: (real(*args), Stored('"0"'))[1]
    error = error_of(lambda: client.put("k", b"body"))
    assert (error.code, error.cause, store.calls["put"]) == ("INTEGRITY", "integrity", 2)
    assert not client.exists("k")
    check_books(client)


def test_without_etag_md5_the_size_is_looked_up(open_client: Open) -> None:
    store = Memory()
    client = open_client(memory_config({"mem": store}, capabilities={"etagMd5": False}))
    client.put("k", b"body")
    assert store.calls == {"put": 1, "head": 1}


# Bodies that fail


def test_a_stream_is_sent_only_once(client: Client, store: Memory) -> None:
    store.before = fail("transient")
    error = error_of(lambda: client.put("k", io.BytesIO(b"body"), size=4))
    assert (error.code, error.cause, store.calls["put"]) == ("REPLAY_REQUIRED", "transient", 1)
    store.before = fail("transient")
    assert client.put("k", lambda: io.BytesIO(b"body"), size=4).revision == 1
    check_books(client)


@pytest.mark.parametrize("data", [b"abc", b"abcde", b""])
def test_a_body_of_another_length_is_never_stored(client: Client, store: Memory, data: bytes) -> None:
    error = error_of(lambda: client.put("k", lambda: [data], size=4))
    assert error.code == "INTEGRITY"
    assert (store.objects, client.exists("k")) == ({}, False)
    [row] = transfers(client, "put")
    assert (row["state"], row["last_error"]) == ("aborted", "INTEGRITY")
    check_books(client)


def test_the_own_exception_of_a_body_reaches_the_caller(client: Client) -> None:
    def body() -> Iterator[bytes]:
        yield b"ab"
        raise LookupError("mine")

    with pytest.raises(LookupError, match="mine"):
        client.put("k", body, size=4, idempotency_token="t")
    [row] = transfers(client, "put")
    assert (row["state"], row["last_error"], row["charges"]) == ("retryable", "REPLAY_REQUIRED", "[]")
    check_books(client)
    assert client.put("k", b"body", idempotency_token="t").operation_id == row["id"]
    check_books(client)


def test_a_wrong_checksum_of_the_caller_is_final(client: Client, store: Memory) -> None:
    error = error_of(lambda: client.put("k", lambda: [b"body"], size=4, sha256="0" * 64))
    assert (error.code, store.calls["put"], client.exists("k")) == ("INTEGRITY", 1, False)
    check_books(client)


def test_the_deadline_ends_a_write(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))

    def body() -> Iterator[bytes]:
        yield b"ab"
        clock.advance(10_000)
        yield b"cd"

    error = error_of(lambda: client.put("k", body, size=4, timeout_ms=10_000))
    assert (error.code, error.retryable, store.objects) == ("TIMEOUT", True, {})
    check_books(client)


def test_an_answer_after_the_deadline_is_too_late(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    store.after = lambda operation, key: clock.advance(1000)
    assert error_of(lambda: client.put("k", b"body", timeout_ms=1000)).code == "TIMEOUT"
    assert not client.exists("k")
    check_books(client)


# Tokens


def test_a_token_gives_the_same_receipt(client: Client, store: Memory) -> None:
    first = client.put("k", b"body", idempotency_token="t")
    second = client.put("k", b"body", idempotency_token="t")
    assert (second.replayed, second.generation, second.operation_id) == (True, first.generation, first.operation_id)
    assert store.calls["put"] == 1
    assert error_of(lambda: client.put("k", b"other", idempotency_token="t")).code == "IDEMPOTENCY_MISMATCH"


def test_a_failed_write_can_be_repeated_with_its_token(client: Client, store: Memory) -> None:
    store.before = fail(*["connect"] * 2)
    error = error_of(lambda: client.put("k", b"body", idempotency_token="t"))
    [row] = transfers(client, "put")
    assert (row["state"], row["last_error"]) == ("retryable", "PROVIDER_UNAVAILABLE")
    receipt = client.put("k", b"body", idempotency_token="t")
    assert receipt.operation_id == error.operation_id
    [row] = transfers(client, "put")
    assert (row["state"], row["attempt"]) == ("committed", 2)
    check_books(client)


# Crashes: the process ends at a step, and another one goes on.


@pytest.mark.parametrize(
    ("step", "state", "stored"),
    [("admitted", "reserved", 0), ("uploaded", "transmitting", 1), ("evidence", "verifying", 1)],
)
@pytest.mark.parametrize("token", [None, "t"])
def test_recovery_after_a_crash(
    open_client: Open, store: Memory, tmp_path: Any, step: str, state: str, stored: int, token: str | None
) -> None:
    clock = Clock()
    config = memory_config({"mem": store}, clock=clock, database={"path": str(tmp_path / "c.sqlite3")})
    dead = open_client(config)
    crash_at(dead, step)
    options: Any = {"idempotency_token": token} if token else {}
    with pytest.raises(Crash):
        dead.put("k", b"body", **options)

    client = open_client(config)
    [row] = transfers(client, "put")
    assert (row["state"], len(store.objects)) == (state, stored)
    assert row["lease_until"] == row["next_at"] == clock.now + 300_000 + 30_000
    check_books(client)
    assert client.run_maintenance().examined == 0  # the lease is still alive
    if token:
        assert error_of(lambda: client.put("k", b"body", **options)).code == "IN_PROGRESS"
    clock.advance(330_000)

    if token and state != "verifying":
        receipt = client.put("k", b"body", **options)
        assert (receipt.operation_id, receipt.revision) == (row["id"], 1)
    else:
        client.run_maintenance()
        status = client.transfer_status(row["id"])
        expected = "committed" if state == "verifying" else "retryable" if token else "aborted"
        assert transfers(client, "put")[0]["state"] == expected
        assert (status.receipt is not None) == client.exists("k") == (state == "verifying")
    check_books(client)
    clock.advance(3_600_000)
    client.run_maintenance()
    assert len(store.objects) == client.exists("k")
    check_books(client)


def test_a_writer_that_lost_its_lease_cannot_publish(open_client: Open, store: Memory, tmp_path: Any) -> None:
    clock = Clock()
    config = memory_config({"mem": store}, clock=clock, database={"path": str(tmp_path / "c.sqlite3")})
    slow, other = open_client(config), open_client(config)

    def pause(step: str) -> None:
        if step == "evidence":
            slow._engine.checkpoint = lambda _: None
            clock.advance(330_000)
            assert other.run_maintenance().completed == 1

    slow._engine.checkpoint = pause
    assert error_of(lambda: slow.put("k", b"body")).code == "CONFLICT"
    assert other.head("k").revision == 1  # published once, by the one that took over
    check_books(other)


def test_a_crash_after_publication_leaves_only_cleanup(open_client: Open, store: Memory, tmp_path: Any) -> None:
    config = memory_config({"mem": store}, database={"path": str(tmp_path / "c.sqlite3")})
    dead = open_client(config)
    dead.put("k", b"old")
    crash_at(dead, "published")
    with pytest.raises(Crash):
        dead.put("k", b"new")
    client = open_client(config)
    assert client.get("k").read() == b"new"
    assert len(store.objects) == 2
    report = client.cleanup()
    assert (report.completed, report.bytes_freed, len(store.objects)) == (1, 3, 1)
    check_books(client)


# Publication guards


def test_the_target_is_checked_again_at_publication(open_client: Open, store: Memory) -> None:
    config = memory_config({"mem": store})
    client = open_client(config)

    def cordon(step: str) -> None:
        if step == "evidence":
            each = {"mem": {"mode": "cordoned"}}
            client.reload(memory_config({"mem": store}, each=each, drivers=config["drivers"], random=config["random"]))

    client._engine.checkpoint = cordon
    error = error_of(lambda: client.put("k", b"body"))
    assert (error.code, error.reasons) == ("NO_ELIGIBLE_PROVIDER", {"mem": "CORDONED"})
    assert transfers(client, "put")[0]["state"] == "aborted"
    check_books(client)


def test_a_lowered_limit_stops_a_publication(open_client: Open, store: Memory) -> None:
    def limited(maximum: int, **more: Any) -> Any:
        limits = [{"metric": "bytes", "window": "none", "max": maximum}]
        return memory_config({"mem": store}, each={"mem": {"limits": limits}}, **more)

    client = open_client(limited(100))
    client._engine.checkpoint = lambda step: (
        client.reload(limited(3, adopt_policy=True)) if step == "evidence" else None
    )
    error = error_of(lambda: client.put("k", b"body"))
    assert (error.code, error.reasons) == ("NO_ELIGIBLE_PROVIDER", {"mem": "INSUFFICIENT_STORAGE"})
    check_books(client)


def test_a_route_that_moved_on_supersedes_the_write(client: Client, store: Memory) -> None:
    def overtake(step: str) -> None:
        if step == "evidence":
            client._engine.checkpoint = lambda _: None
            client.put("k", b"fast")

    client._engine.checkpoint = overtake
    error = error_of(lambda: client.put("k", b"slow", idempotency_token="t"))
    assert error.code == "CONFLICT"
    assert client.get("k").read() == b"fast"
    assert client.transfer_status(error.operation_id or "").last_error == "CONFLICT"
    assert error_of(lambda: client.put("k", b"slow", idempotency_token="t")).code == "CONFLICT"
    client.cleanup()
    assert len(store.objects) == 1
    check_books(client)


# Policies and features


def test_the_content_policy_reads_the_candidate_and_decides(open_client: Open, store: Memory) -> None:
    seen: list[bytes] = []

    def policy(candidate: Any) -> bool:
        assert not client.exists(candidate.key)
        seen.append(candidate.open().read())
        if seen[-1] == b"boom":
            raise RuntimeError("CANARY")
        return seen[-1] != b"bad"

    client = open_client(memory_config({"mem": store}, content_policy=policy))
    client.put("good", b"good")
    rejected = error_of(lambda: client.put("k", b"bad", idempotency_token="t"))
    failed = error_of(lambda: client.put("k", b"boom"))
    assert (rejected.code, rejected.retryable) == ("CONTENT_REJECTED", False)
    assert (failed.code, failed.retryable, "CANARY" in repr(failed)) == ("CONTENT_CHECK_FAILED", True, False)
    assert [row["state"] for row in transfers(client, "put")].count("rejected") == 2
    assert error_of(lambda: client.put("k", b"bad", idempotency_token="t")).code == "CONTENT_REJECTED"
    assert seen == [b"good", b"bad", b"boom"]
    client.cleanup()
    assert len(store.objects) == 1
    check_books(client)


def test_a_content_check_that_takes_too_long(open_client: Open, store: Memory) -> None:
    clock = Clock()

    def slow(candidate: Any) -> bool:
        clock.advance(1000)
        return True

    client = open_client(memory_config({"mem": store}, clock=clock, content_policy=slow))
    assert error_of(lambda: client.put("k", b"body", timeout_ms=1000)).code == "CONTENT_CHECK_FAILED"
    check_books(client)


@pytest.mark.parametrize(
    ("namespace", "name", "value", "code"),
    [("app", "meta:features", "holograms", "UNSUPPORTED"), ("", "meta:fence", "x", "CATALOG_UNAVAILABLE")],
)
def test_writes_stop_where_this_build_may_not_write(
    client: Client, store: Memory, namespace: str, name: str, value: str, code: str
) -> None:
    from bucketweave.catalog import repository as repo

    client.put("k", b"old")
    client._engine.db.write(lambda tx: repo.set_cursor(tx, namespace, name, value, 0))
    calls = dict(store.calls)
    assert error_of(lambda: client.put("k", b"new")).code == code
    assert error_of(lambda: client.delete("k")).code == code
    assert error_of(lambda: client.presign_put("k", size=1)).code == code
    assert store.calls == calls
    assert client.get("k").read() == b"old"


def test_a_feature_that_appears_before_publication(client: Client) -> None:
    from bucketweave.catalog import repository as repo

    def enable(step: str) -> None:
        if step == "evidence":
            client._engine.db.write(lambda tx: repo.set_cursor(tx, "app", "meta:features", "holograms", 0))

    client._engine.checkpoint = enable
    error = error_of(lambda: client.put("k", b"body"))
    assert (error.code, error.detail) == ("UNCERTAIN", "feature holograms")
    assert transfers(client, "put")[0]["state"] == "verifying"  # for an engine that has them
    check_books(client)


# Placement


def test_strategies_keep_their_place_in_the_catalog(open_client: Open) -> None:
    client, _, _ = two(open_client, strategy="round-robin")
    assert [client.put(f"k{i}", b"x").provider_id for i in range(4)] == ["a", "b", "a", "b"]
    client.put("k1", b"y")  # a pinned overwrite does not move the cursor
    assert client.put("k9", b"x").provider_id == "a"
    client, _, _ = two(open_client, strategy="weighted", each={"a": {"weight": 3}})
    assert [client.put(f"k{i}", b"x").provider_id for i in range(4)] == ["a", "a", "b", "a"]


def test_a_custom_strategy_and_request_filters(open_client: Open) -> None:
    seen: list[Any] = []

    def newest(request: Any, candidates: Any) -> list[str]:
        seen.append((request.key, [entry.id for entry in candidates]))
        return ["b"]

    client, _, _ = two(open_client, strategy=newest, each={"a": {"labels": {"tier": "hot"}}})
    assert client.put("k", b"x").provider_id == "b"
    assert client.explain_write("k2", size=1, providers=["b"]).candidates[0].reason == "NOT_ALLOWED"
    # Only `a` has the label, and the function answers with a target that it was not offered.
    assert error_of(lambda: client.put("k3", b"x", labels={"tier": "hot"})).code == "INVALID_CONFIG"
    assert seen == [("k", ["a", "b"]), ("k2", ["b"]), ("k3", ["a"])]


def test_pinned_and_relocated_overwrites(open_client: Open) -> None:
    full = [{"metric": "bytes", "window": "none", "max": 6}]
    client, a, _ = two(open_client, each={"a": {"limits": full}})
    assert client.put("k", b"1234").provider_id == "a"
    error = error_of(lambda: client.put("k", b"1234"))  # old and new exist side by side until the old one is deleted
    assert (error.code, error.reasons) == ("NO_ELIGIBLE_PROVIDER", {"a": "INSUFFICIENT_STORAGE"})
    client, a, _ = two(open_client, each={"a": {"limits": full}}, overwrite="relocate")
    client.put("k", b"1234")
    assert client.put("k", b"1234").provider_id == "b"
    assert a.objects == {}
    check_books(client)


def test_operations_are_counted_as_sent(open_client: Open) -> None:
    limits = [
        {"metric": "requests", "window": "none", "max": 100, "warn_percent": 3},
        {"metric": "ingress", "window": "none", "max": 1000},
        {"metric": "egress", "window": "none", "max": 1000},
    ]
    events: list[Any] = []
    client, a, _ = two(open_client, each={"a": {"limits": limits}}, on_event=events.append)
    a.before = fail("transient")
    client.put("k", b"body")
    sent = sum(a.calls.values())
    usage = usage_rows(client)
    assert (sent, usage["a", "requests", ""], usage["a", "ingress", ""]) == (3, (0, 3), (0, 8))
    client.get("k", start=1, end=2).read()
    client.delete("k")
    usage = usage_rows(client)
    assert usage["a", "requests", ""] == (0, sum(a.calls.values()))
    assert usage["a", "egress", ""] == (0, 2)
    assert [(event.outcome, event.provider_id) for event in events if event.type == "quota.warning"] == [
        ("requests", "a")
    ]
    check_books(client)


def test_limits_hold_over_the_catalog(open_client: Open) -> None:
    limits = [{"metric": "class_a", "window": "day", "max": 5}, {"metric": "bytes", "window": "none", "max": 10}]
    store = Memory()
    clock = Clock()
    each = {"mem": {"limits": limits, "external_usage": {"bytes": 4}}}
    client = open_client(memory_config({"mem": store}, each=each, clock=clock))
    client.put("a", b"123")
    assert error_of(lambda: client.put("b", b"1234")).reasons == {"mem": "INSUFFICIENT_STORAGE"}
    [row] = [row for row in client.usage().groups if row.metric == "bytes"]
    assert (row.committed, row.external, row.max, row.available) == (3, 4, 10, 3)
    assert client.explain_write("b", size=3).selected == ("mem",)
