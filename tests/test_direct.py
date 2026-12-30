"""Direct upload against a store in memory: who may finish what, and that nothing changes after publication."""

import json
from collections.abc import Callable
from typing import Any

import pytest
from support import Clock, Memory, check_books, memory_config, transfers, usage_rows
from test_put import Crash, crash_at, error_of, fail

from bucketweave import Client, UploadTicket
from bucketweave.ports import ProviderFailure

Open = Callable[..., Client]
HOUR = 3_600_000


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(open_client: Open, store: Memory, clock: Clock) -> Client:
    return open_client(memory_config({"mem": store}, clock=clock))


def upload(store: Memory, ticket: UploadTicket, data: bytes, content_type: str = "text/plain") -> None:
    """What the holder of a ticket can do, any number of times until it expires."""
    store.objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (data, content_type)


def issue(client: Client, key: str = "k", size: int = 3, **options: Any) -> UploadTicket:
    return client.presign_put(key, size=size, content_type="text/plain", **options)


def test_the_whole_way(client: Client, store: Memory, clock: Clock) -> None:
    ticket = issue(client, metadata={"a": "1"})
    assert ticket.to_dict()["signedConstraints"] == {"contentLength": "3"}
    assert usage_rows(client)["mem", "bytes", ""] == (6, 0)
    assert not client.exists("k")
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "NOT_UPLOADED"
    check_books(client)
    upload(store, ticket, b"abc")
    receipt = client.complete_upload(ticket.upload_id)
    assert (receipt.key, receipt.size, client.get("k").read(), client.head("k").metadata) == (
        "k",
        3,
        b"abc",
        {"a": "1"},
    )
    check_books(client)

    upload(store, ticket, b"xyz")  # a replay of the ticket after publication
    again = client.complete_upload(ticket.upload_id)
    assert (again.replayed, again.generation, client.get("k").read()) == (True, receipt.generation, b"abc")
    [staging] = transfers(client, "cleanup")
    assert (staging["state"], staging["next_at"]) == ("pending", ticket.expires_at + 900_000)
    clock.advance(300_000 + 900_000)
    client.cleanup()
    assert list(store.objects.values()) == [(b"abc", "text/plain")]
    check_books(client)


@pytest.mark.parametrize(
    ("data", "content_type"), [(b"ab", "text/plain"), (b"abcd", "text/plain"), (b"abc", "image/png")]
)
def test_another_size_or_type_is_rejected(client: Client, store: Memory, data: bytes, content_type: str) -> None:
    ticket = issue(client)
    upload(store, ticket, data, content_type)
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "INTEGRITY"
    assert client.transfer_status(ticket.upload_id).last_error == "INTEGRITY"
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "CONFLICT"
    assert not client.exists("k")
    check_books(client)


def test_a_declared_checksum_is_compared(client: Client, store: Memory) -> None:
    from bucketweave.domain.ids import sha256_hex

    good, bad = issue(client, "good", sha256=sha256_hex(b"abc")), issue(client, "bad", sha256=sha256_hex(b"abc"))
    upload(store, good, b"abc")
    upload(store, bad, b"abd")
    assert client.complete_upload(good.upload_id).sha256 == sha256_hex(b"abc")
    assert error_of(lambda: client.complete_upload(bad.upload_id)).code == "INTEGRITY"
    assert len(transfers(client, "cleanup")) == 3  # staging of both, and the final copy of the bad one
    check_books(client)


def test_an_expired_ticket(client: Client, store: Memory, clock: Clock) -> None:
    ticket, unused = issue(client, expires_in=10), issue(client, "other", expires_in=10)
    upload(store, ticket, b"abc")
    clock.advance(10_000 + 60_000)
    assert client.transfer_status(ticket.upload_id).state == "issued"
    clock.advance(1)
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "EXPIRED"
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "EXPIRED"
    client.run_maintenance()
    assert {row["state"] for row in transfers(client, "direct")} == {"expired"}
    assert client.transfer_status(unused.upload_id).last_error == "EXPIRED"
    assert usage_rows(client)["mem", "bytes", ""] == (0, 6)
    check_books(client)
    clock.advance(HOUR)
    client.run_maintenance()
    assert store.objects == {}
    assert usage_rows(client)["mem", "bytes", ""] == (0, 0)


def test_abort(client: Client, store: Memory) -> None:
    ticket = issue(client)
    upload(store, ticket, b"abc")
    assert client.abort_upload(ticket.upload_id).state == "cleanup-pending"
    assert client.abort_upload(ticket.upload_id).state == "cleanup-pending"
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "CONFLICT"
    check_books(client)
    done = issue(client)
    upload(store, done, b"abc")
    client.complete_upload(done.upload_id)
    assert error_of(lambda: client.abort_upload(done.upload_id)).code == "CONFLICT"
    check_books(client)


def test_a_ticket_belongs_to_its_caller(client: Client, store: Memory) -> None:
    ticket = issue(client, caller_scope="user:7")
    upload(store, ticket, b"abc")
    for scope in ({}, {"caller_scope": "user:8"}):
        assert error_of(lambda scope=scope: client.complete_upload(ticket.upload_id, **scope)).code == "NOT_FOUND"  # type: ignore[misc]
        assert error_of(lambda scope=scope: client.abort_upload(ticket.upload_id, **scope)).code == "NOT_FOUND"  # type: ignore[misc]
    assert error_of(lambda: client.complete_upload("0" * 32)).code == "NOT_FOUND"
    assert error_of(lambda: client.complete_upload("nonsense")).code == "NOT_FOUND"
    assert client.complete_upload(ticket.upload_id, caller_scope="user:7").key == "k"


def test_the_token_of_a_ticket(client: Client, store: Memory, clock: Clock) -> None:
    ticket = issue(client, idempotency_token="t")
    clock.advance(100_000)
    again = issue(client, idempotency_token="t")
    assert (again.upload_id, again.expires_at) == (ticket.upload_id, ticket.expires_at)
    assert again.url.endswith("expires=200")
    assert error_of(lambda: issue(client, size=4, idempotency_token="t")).code == "IDEMPOTENCY_MISMATCH"
    upload(store, ticket, b"abc")
    client.complete_upload(ticket.upload_id)
    error = error_of(lambda: issue(client, idempotency_token="t"))
    assert (error.code, error.operation_id) == ("CONFLICT", ticket.upload_id)
    late = issue(client, idempotency_token="late")
    clock.advance(300_000)
    assert error_of(lambda: issue(client, idempotency_token="late")).code == "EXPIRED"
    client.abort_upload(late.upload_id)
    assert error_of(lambda: issue(client, idempotency_token="late")).code == "CONFLICT"
    check_books(client)


def test_the_staging_object_is_replaced_while_it_is_copied(client: Client, store: Memory) -> None:
    ticket = issue(client)
    upload(store, ticket, b"abc")
    bodies = [b"abd", b"abe", b"abf"]

    def replace(operation: str, key: str) -> None:
        if operation == "copy":
            upload(store, ticket, bodies.pop(0))

    store.before = replace
    error = error_of(lambda: client.complete_upload(ticket.upload_id))
    assert (error.code, store.calls["copy"]) == ("CONFLICT", 2)
    check_books(client)
    store.before = lambda operation, key: None
    client.complete_upload(ticket.upload_id)
    assert client.get("k").read() == b"abe"
    check_books(client)


@pytest.mark.parametrize("moment", ["before", "after"])
def test_a_failed_copy_never_writes_the_same_final_key_again(client: Client, store: Memory, moment: str) -> None:
    ticket = issue(client)
    upload(store, ticket, b"abc")
    copied: list[str] = []

    def hook(operation: str, key: str) -> None:
        if operation == "copy":
            copied.append(key)
            if len(copied) == 1:
                raise ProviderFailure("transient")

    setattr(store, moment, hook)
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "PROVIDER_UNAVAILABLE"
    assert client.transfer_status(ticket.upload_id).state == "issued"
    check_books(client)
    client.complete_upload(ticket.upload_id)
    assert len(set(copied)) == 2
    check_books(client)


def test_completing_survives_short_failures(client: Client, store: Memory) -> None:
    ticket = issue(client)
    upload(store, ticket, b"abc")
    left = {"head": ["transient", "connect"], "copy": ["throttled"]}

    def hook(operation: str, key: str) -> None:
        if left.get(operation):
            raise ProviderFailure(left[operation].pop(0))  # type: ignore[arg-type]

    store.before = hook
    assert client.complete_upload(ticket.upload_id).revision == 1
    assert (store.calls["head"], store.calls["copy"]) == (4 + 1, 2)  # the fifth confirms a deletion
    check_books(client)


def test_quota_while_completing(client: Client, store: Memory) -> None:
    ticket = issue(client)
    upload(store, ticket, b"abc")
    store.before = fail("quota", on="copy")
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "PROVIDER_QUOTA"
    assert client.explain_write("x", size=1).candidates[0].reason == "SUSPENDED"
    check_books(client)
    assert client.complete_upload(ticket.upload_id).revision == 1
    check_books(client)


def test_no_room_for_a_second_final_copy(open_client: Open, store: Memory, clock: Clock) -> None:
    limits = [{"metric": "bytes", "window": "none", "max": 8}]
    client = open_client(memory_config({"mem": store}, clock=clock, each={"mem": {"limits": limits}}))
    ticket = issue(client)
    upload(store, ticket, b"abc")
    store.after = fail("transient", on="copy")
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "NO_ELIGIBLE_PROVIDER"
    assert transfers(client, "direct")[0]["state"] == "rejected"
    check_books(client)


@pytest.mark.parametrize("step", ["uploaded", "evidence", "published"])
def test_a_crash_while_completing(open_client: Open, store: Memory, clock: Clock, tmp_path: Any, step: str) -> None:
    config = memory_config({"mem": store}, clock=clock, database={"path": str(tmp_path / "c.sqlite3")})
    dead = open_client(config)
    ticket = issue(dead, expires_in=3600)
    upload(store, ticket, b"abc")
    crash_at(dead, step)
    with pytest.raises(Crash):
        dead.complete_upload(ticket.upload_id)
    client = open_client(config)
    check_books(client)
    before = transfers(client, "direct")[0]
    if step != "published":
        assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "IN_PROGRESS"
        assert error_of(lambda: client.abort_upload(ticket.upload_id)).code == "IN_PROGRESS"
        clock.advance(330_000)
    receipt = client.complete_upload(ticket.upload_id)
    assert receipt.replayed == (step == "published")
    assert (receipt.generation == before["generation"]) == (step != "uploaded")
    assert client.get("k").read() == b"abc"
    check_books(client)
    clock.advance(2 * HOUR)
    client.run_maintenance()
    assert len(store.objects) == 1
    check_books(client)


@pytest.mark.parametrize("token", [None, "t"])
def test_a_crash_before_the_ticket_was_out(
    open_client: Open, store: Memory, clock: Clock, tmp_path: Any, token: str | None
) -> None:
    config = memory_config({"mem": store}, clock=clock, database={"path": str(tmp_path / "c.sqlite3")})
    dead = open_client(config)
    options: Any = {"idempotency_token": token} if token else {}
    crash_at(dead, "admitted")
    with pytest.raises(Crash):
        issue(dead, **options)
    client = open_client(config)
    check_books(client)
    clock.advance(330_000)
    client.run_maintenance()
    [row] = transfers(client, "direct")
    assert (row["state"], row["charges"]) == ("retryable" if token else "aborted", "[]")
    check_books(client)
    if token:
        ticket = issue(client, **options)
        upload(store, ticket, b"abc")
        assert client.complete_upload(ticket.upload_id).operation_id == row["id"]
        check_books(client)


def test_maintenance_frees_a_ticket_whose_completion_died(
    open_client: Open, store: Memory, clock: Clock, tmp_path: Any
) -> None:
    config = memory_config({"mem": store}, clock=clock, database={"path": str(tmp_path / "c.sqlite3")})
    dead = open_client(config)
    ticket = issue(dead, expires_in=3600)
    upload(store, ticket, b"abc")
    crash_at(dead, "uploaded")
    with pytest.raises(Crash):
        dead.complete_upload(ticket.upload_id)
    client = open_client(config)
    clock.advance(330_000)
    client.run_maintenance()
    assert client.run_maintenance().examined == 0
    [row] = transfers(client, "direct")
    assert (row["state"], row["lease_until"], row["fence"]) == ("issued", 0, 1)
    check_books(client)
    assert client.complete_upload(ticket.upload_id).revision == 1
    check_books(client)


def test_an_abort_takes_over_a_dead_completion(open_client: Open, store: Memory, clock: Clock, tmp_path: Any) -> None:
    config = memory_config({"mem": store}, clock=clock, database={"path": str(tmp_path / "c.sqlite3")})
    dead = open_client(config)
    ticket = issue(dead, expires_in=3600)
    upload(store, ticket, b"abc")
    crash_at(dead, "evidence")
    with pytest.raises(Crash):
        dead.complete_upload(ticket.upload_id)
    client = open_client(config)
    clock.advance(330_000)
    client.abort_upload(ticket.upload_id)
    assert (client.exists("k"), len(transfers(client, "cleanup"))) == (False, 2)
    check_books(client)


def test_the_content_check(open_client: Open, store: Memory, clock: Clock) -> None:
    answers: list[Any] = [RuntimeError("scanner down"), True, False]

    def policy(candidate: Any) -> bool:
        answer = answers.pop(0)
        assert candidate.open().read() == b"abc"
        if isinstance(answer, Exception):
            raise answer
        return bool(answer)

    client = open_client(memory_config({"mem": store}, clock=clock, content_policy=policy))
    ticket = issue(client)
    upload(store, ticket, b"abc")
    error = error_of(lambda: client.complete_upload(ticket.upload_id))
    assert (error.code, client.transfer_status(ticket.upload_id).state) == ("CONTENT_CHECK_FAILED", "issued")
    check_books(client)
    client.complete_upload(ticket.upload_id)
    refused = issue(client, "other")
    upload(store, refused, b"abc")
    assert error_of(lambda: client.complete_upload(refused.upload_id)).code == "CONTENT_REJECTED"
    check_books(client)


def test_a_target_without_conditional_copy_takes_no_tickets(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, capabilities={"copyIfMatch": False}))
    error = error_of(lambda: issue(client))
    assert (error.code, error.reasons) == ("NO_ELIGIBLE_PROVIDER", {"mem": "UNSUPPORTED_CAPABILITY"})
    assert "put" in (error.detail or "")


def test_the_ticket_guards_against_added_copy_headers(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, capabilities={"signedHeadersEnforced": False}))
    ticket = issue(client)
    assert ticket.headers == {"content-type": "text/plain", "x-amz-copy-source-if-match": '"bw-never"'}
    assert "bw-never" not in json.dumps(ticket.signed_constraints.to_dict())
    assert "mem:" not in repr(ticket)


def test_the_authorizer(open_client: Open, store: Memory) -> None:
    asked: list[tuple[str, Any]] = []

    def authorizer(request: Any) -> bool:
        asked.append((request.action, request.key))
        return bool(request.key.startswith("mine/")) and request.principal == "ann"

    client = open_client(memory_config({"mem": store}, authorizer=authorizer))
    ann: Any = {"principal": "ann"}
    assert error_of(lambda: client.head("mine/x")).code == "ACCESS_DENIED"
    assert asked == []
    assert error_of(lambda: client.head("mine/x", **ann)).code == "NOT_FOUND"
    assert error_of(lambda: client.head("other/x", **ann)).code == "ACCESS_DENIED"
    ticket = issue(client, "mine/x", **ann)
    upload(store, ticket, b"abc")
    # A denied id and an unknown one look the same.
    assert error_of(lambda: client.complete_upload(ticket.upload_id, principal="bob")).code == "ACCESS_DENIED"
    assert error_of(lambda: client.complete_upload("0" * 32, principal="bob")).code == "ACCESS_DENIED"
    assert client.complete_upload(ticket.upload_id, **ann).revision == 1
    assert ("complete", "mine/x") in asked
    client.put("mine/y", b"1", **ann)
    assert asked.count(("write", "mine/y")) == 2  # again before publication
