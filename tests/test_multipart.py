"""Uploads in parts."""

import hashlib
import io
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from support import (
    Clock,
    Memory,
    check_books,
    crash_at,
    error_of,
    fail,
    memory_config,
    raw_s3,
    s3_provider,
    send,
    several,
    transfers,
    usage_rows,
)

from bucketweave import Client, LocalKeys

Open = Callable[..., Client]
MIB = 1 << 20
PART = 5 * MIB
LIMITS = [{"metric": metric, "window": "none", "max": 1 << 50} for metric in ("requests", "ingress")]
FIRST, LAST = b"a" * PART, b"b" * 1000
SIZE = PART + 1000


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(open_client: Open, store: Memory, clock: Clock) -> Client:
    return open_client(memory_config({"mem": store}, clock=clock, each={"mem": {"limits": LIMITS}}))


def filled(client: Client, key: str = "k", **options: Any) -> str:
    session = client.multipart.begin(key, size=SIZE, part_size=PART, **options)
    client.multipart.upload_part(session.upload_id, 1, FIRST)
    client.multipart.upload_part(session.upload_id, 2, LAST)
    return session.upload_id


def check_requests(client: Client, store: Memory) -> None:
    assert usage_rows(client)["mem", "requests", ""] == (0, sum(store.calls.values()))


def test_from_begin_to_object(open_client: Open, database: dict[str, Any]) -> None:
    store = Memory()
    client = open_client(memory_config({"mem": store}, database=database, each={"mem": {"limits": LIMITS}}))
    client.put("k", b"old")
    session = client.multipart.begin("k", size=SIZE, part_size=PART, content_type="video/mp4", metadata={"a": "b"})
    assert (session.part_count, client.inspect().features) == (2, ("parts",))
    client.multipart.upload_part(session.upload_id, 2, io.BytesIO(LAST))
    client.multipart.upload_part(session.upload_id, 1, b"z" * PART)
    assert client.multipart.upload_part(session.upload_id, 1, iter([FIRST])).sha256 == hashlib.sha256(FIRST).hexdigest()
    assert client.get("k").read() == b"old"
    assert [(part.part_number, part.uploaded) for part in client.multipart.list_parts(session.upload_id)] == [
        (1, True),
        (2, True),
    ]
    receipt = client.multipart.complete(session.upload_id)
    assert (receipt.revision, receipt.size) == (2, SIZE)
    assert client.multipart.complete(session.upload_id).replayed
    info = client.head("k")
    assert (info.content_type, info.metadata) == ("video/mp4", {"a": "b"})
    assert client.get("k").read() == FIRST + LAST
    check_books(client)
    assert usage_rows(client)["mem", "ingress", ""][1] == 3 + SIZE + PART


def test_every_request_is_counted_once(client: Client, store: Memory) -> None:
    upload = filled(client)
    client.multipart.upload_part(upload, 1, FIRST)
    client.multipart.complete(upload)
    check_requests(client, store)
    upload = filled(client, "other")
    client.multipart.abort(upload)
    check_requests(client, store)
    store.before = fail("invalid", on="multipart_begin")
    assert error_of(lambda: client.multipart.begin("x", size=1)).code == "PROVIDER_REJECTED"
    check_requests(client, store)
    check_books(client)


def test_arguments(client: Client) -> None:
    def begin(**options: Any) -> str | None:
        return error_of(lambda: client.multipart.begin("k", **options)).detail

    assert "use put" in (begin(size=0) or "")
    assert "part_size" in (begin(size=SIZE, part_size=PART - 1) or "")
    assert "part_size" in (begin(size=PART * 10_001, part_size=PART) or "")
    assert client.multipart.begin("big", size=5 << 40).part_size == 525 * MIB
    upload = client.multipart.begin("k", size=SIZE, part_size=PART).upload_id
    wrong = ((0, LAST, "part_number"), (3, LAST, "part_number"), (1, b"", "size"), (1, FIRST[1:], "size"))
    for number, body, problem in (*wrong, (2, LAST[1:], "size"), (2, LAST + b"x", "size")):
        for call in (
            lambda number=number, body=body: client.multipart.upload_part(upload, number, body),
            lambda number=number, body=body: client.multipart.sign_part(upload, number, size=len(body)),
        ):
            error = error_of(call)
            assert (error.code, (error.detail or "").partition(":")[0]) == ("INVALID_ARGUMENT", problem)
    client.put("source", FIRST)
    assert error_of(lambda: client.multipart.copy_part(upload, 1, "source", end=9)).code == "INVALID_ARGUMENT"
    assert client.multipart.list_parts(upload) == []
    assert (
        error_of(lambda: client.multipart.upload_part(upload, 2, io.BytesIO(b"short"), size=1000)).code == "INTEGRITY"
    )
    assert error_of(lambda: client.multipart.list_parts("0" * 32)).code == "NOT_FOUND"


def test_what_complete_refuses(client: Client, store: Memory) -> None:
    upload = client.multipart.begin("k", size=SIZE, part_size=PART).upload_id

    def refused() -> tuple[str, str | None]:
        error = error_of(lambda: client.multipart.complete(upload))
        return error.code, error.detail

    assert refused() == ("NOT_UPLOADED", "part 1 is missing")
    client.multipart.sign_part(upload, 1)
    assert refused() == ("NOT_UPLOADED", "part 1 is missing")
    [row] = transfers(client, "multipart")
    assert (row["state"], row["last_error"]) == ("issued", None)
    [session] = store.sessions.values()
    session[2][1] = b"c" * 1000  # by somebody who does not keep to the signed length
    session[2][2] = LAST
    client.multipart.sign_part(upload, 2)
    assert refused() == ("INTEGRITY", "part 1 has another size: upload it again")
    client.multipart.upload_part(upload, 1, FIRST)
    client.multipart.upload_part(upload, 2, LAST)
    session[2][2] = b"c" * 1000
    assert "part 2 was replaced" in (refused()[1] or "")
    client.multipart.upload_part(upload, 2, LAST)
    client.multipart.complete(upload)
    assert client.get("k").read() == FIRST + LAST
    check_books(client)


def test_a_declared_hash(client: Client, store: Memory) -> None:
    good = hashlib.sha256(FIRST + LAST).hexdigest()
    client.multipart.complete(filled(client, sha256=good))
    assert client.head("k").sha256 == good
    upload = filled(client, "bad", sha256="0" * 64)
    assert error_of(lambda: client.multipart.complete(upload)).code == "INTEGRITY"
    client.multipart.abort(upload)
    client.cleanup()
    assert len(store.objects) == 1
    check_books(client)


def test_how_long_a_session_lives(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock, max_ttl=60))  # that is for signed links
    assert client.multipart.begin("k", size=5).expires_at == clock.now + 86_400_000
    assert client.multipart.begin("k", size=5, expires_in=10**9).expires_at == clock.now + 7 * 86_400_000


def test_the_token_returns_the_open_session(client: Client) -> None:
    options: dict[str, Any] = {"size": SIZE, "part_size": PART, "idempotency_token": "t"}
    session = client.multipart.begin("k", **options)
    assert client.multipart.begin("k", **options) == session
    assert error_of(lambda: client.multipart.begin("other", **options)).code == "IDEMPOTENCY_MISMATCH"
    client.multipart.upload_part(session.upload_id, 1, FIRST)
    again, parts = client.multipart.resume(session.upload_id)
    assert (again, [part.part_number for part in parts]) == (session, [1])
    client.multipart.upload_part(session.upload_id, 2, LAST)
    receipt = client.multipart.complete(session.upload_id)
    error = error_of(lambda: client.multipart.begin("k", **options))
    assert (error.code, error.operation_id) == ("CONFLICT", receipt.operation_id)


def test_a_session_belongs_to_its_caller(client: Client) -> None:
    upload = client.multipart.begin("k", size=5, caller_scope="me").upload_id
    for call in (client.multipart.list_parts, client.multipart.complete, client.multipart.abort):
        assert error_of(lambda call=call: call(upload, caller_scope="you")).code == "NOT_FOUND"  # type: ignore[misc]
    assert error_of(lambda: client.multipart.sign_part(upload, 1)).code == "NOT_FOUND"
    client.multipart.upload_part(upload, 1, b"12345", caller_scope="me")
    client.multipart.complete(upload, caller_scope="me")


def test_abort(client: Client, store: Memory) -> None:
    upload = filled(client)
    assert client.multipart.abort(upload).state == "aborted"
    assert client.multipart.abort(upload).state == "aborted"
    assert (store.sessions, store.objects) == ({}, {})
    assert usage_rows(client)["mem", "bytes", ""] == (0, 0)
    assert error_of(lambda: client.multipart.complete(upload)).code == "CONFLICT"
    assert error_of(lambda: client.multipart.upload_part(upload, 1, FIRST)).code == "CONFLICT"
    done = filled(client)
    client.multipart.complete(done)
    assert error_of(lambda: client.multipart.abort(done)).code == "CONFLICT"
    check_books(client)


def test_an_abort_that_the_provider_does_not_confirm(client: Client, store: Memory, clock: Clock) -> None:
    upload = filled(client)
    store.before = fail("connect", on="multipart_abort")
    assert client.multipart.abort(upload).state == "cleanup-pending"
    assert usage_rows(client)["mem", "bytes", ""] == (0, SIZE)
    assert error_of(lambda: client.multipart.complete(upload)).code == "CONFLICT"
    [session] = store.sessions
    [row] = transfers(client, "cleanup")
    assert (row["remote_upload_id"], row["state"]) == (session, "pending")
    check_books(client)
    # The provider still lists a part: nothing is released yet.
    clock.advance(30_000)
    kept = dict(store.sessions)
    store.after = lambda operation, key: store.sessions.update(kept) if operation == "multipart_abort" else None
    client.cleanup()
    assert transfers(client, "cleanup")[0]["last_error"] == "PROVIDER_REJECTED"
    assert usage_rows(client)["mem", "bytes", ""] == (0, SIZE)
    store.after = lambda operation, key: None
    clock.advance(3_600_000)
    client.cleanup()
    assert (store.sessions, client.transfer_status(upload).state) == ({}, "aborted")
    assert usage_rows(client)["mem", "bytes", ""] == (0, 0)
    check_requests(client, store)
    check_books(client)


def test_a_cleanup_row_of_another_engine_ends_the_session(client: Client, store: Memory) -> None:
    """`remote_upload_id` is honoured whoever wrote it, and the object under the key goes too."""
    client.put("k", b"body")
    client._engine.checkpoint = lambda step: (_ for _ in ()).throw(SystemExit) if step == "deleted" else None
    with pytest.raises(SystemExit):
        client.delete("k")
    client._engine.checkpoint = lambda step: None
    [key] = store.objects
    store.sessions["theirs"] = (key, "x/y", {1: b"part"})
    client._engine.db.write(
        lambda tx: tx.run("UPDATE bucketweave_transfers SET remote_upload_id = 'theirs' WHERE kind = 'cleanup'")
    )
    assert client.cleanup().completed == 1
    assert (store.sessions, store.objects) == ({}, {})
    check_books(client)


@pytest.mark.parametrize(
    ("step", "published"),
    [("admitted", False), ("created", False), ("listed", True), ("uploaded", True), ("evidence", True)],
)
def test_crashes(client: Client, store: Memory, clock: Clock, step: str, published: bool) -> None:
    early = step in ("admitted", "created")
    upload = "" if early else filled(client)
    crash_at(client, step)
    with pytest.raises(SystemExit):
        client.multipart.begin("k", size=SIZE) if early else client.multipart.complete(upload)
    check_books(client)
    clock.advance(600_000)
    client.run_maintenance()
    if early:
        assert store.sessions == {}
        assert transfers(client, "multipart")[0]["state"] == "aborted"
    else:
        assert client.multipart.complete(upload).size == SIZE
        assert client.get("k").read() == FIRST + LAST
    assert client.exists("k") == published
    client.cleanup()
    clock.advance(3_600_000)
    client.cleanup()
    assert len(store.objects) == published
    check_books(client)


@pytest.mark.parametrize("completed", [False, True])
def test_a_forgotten_session_ends(client: Client, store: Memory, clock: Clock, completed: bool) -> None:
    upload = filled(client)
    if completed:
        crash_at(client, "uploaded")
        with pytest.raises(SystemExit):
            client.multipart.complete(upload)
    clock.advance(86_400_000 + 60_000)
    client.run_maintenance()
    assert client.transfer_status(upload).state in ("expired", "cleanup-pending")
    assert error_of(lambda: client.multipart.complete(upload)).code == "EXPIRED"
    client.cleanup()
    assert (store.sessions, store.objects) == ({}, {})
    check_books(client)
    clock.advance(8 * 86_400_000)
    client.run_maintenance()
    assert client._engine.db.read(lambda tx: tx.rows("SELECT * FROM bucketweave_parts")) == []


def test_a_lost_answer_to_complete(client: Client, store: Memory) -> None:
    upload = filled(client)
    store.after = fail("transient", on="multipart_complete")
    assert client.multipart.complete(upload).size == SIZE
    upload = filled(client, "other")
    store.before = fail("transient", on="multipart_complete")
    assert error_of(lambda: client.multipart.complete(upload)).code == "PROVIDER_UNAVAILABLE"
    assert client.multipart.complete(upload).size == SIZE
    check_books(client)


def test_the_content_policy(open_client: Open, store: Memory, clock: Clock) -> None:
    answers: list[Any] = [RuntimeError(), True, False]

    def policy(candidate: Any) -> bool:
        assert candidate.open().read(1) == b"a"
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return bool(answer)

    client = open_client(memory_config({"mem": store}, content_policy=policy, clock=clock))
    upload = filled(client)
    assert error_of(lambda: client.multipart.complete(upload)).code == "CONTENT_CHECK_FAILED"
    assert client.multipart.complete(upload).size == SIZE
    upload = filled(client, "bad")
    assert error_of(lambda: client.multipart.complete(upload)).code == "CONTENT_REJECTED"
    client.cleanup()
    assert len(store.objects) == 1
    check_books(client)


def test_a_part_from_another_object(client: Client) -> None:
    client.put("source", FIRST + b"rest")
    upload = client.multipart.begin("k", size=SIZE, part_size=PART).upload_id
    client.multipart.copy_part(upload, 1, "source", start=0, end=PART - 1)
    client.multipart.upload_part(upload, 2, LAST)
    client.multipart.complete(upload)
    assert client.get("k").read() == FIRST + LAST
    assert error_of(lambda: client.multipart.copy_part(upload, 1, "source")).code == "CONFLICT"


def test_combinations(open_client: Open, clock: Clock) -> None:
    keys = LocalKeys({"k1": b"1" * 32}, "k1")
    client, _ = several(open_client, transforms={"keys": keys})
    error = error_of(lambda: client.multipart.begin("k", size=SIZE))
    assert (error.code, "use put" in (error.detail or "")) == ("UNSUPPORTED", True)
    assert error_of(lambda: client.presign_put("k", size=SIZE)).code == "UNSUPPORTED"
    client, _ = several(open_client, copies=2)
    assert "allow_deferred" in (error_of(lambda: client.multipart.begin("k", size=SIZE)).detail or "")
    client, _ = several(open_client, copies=2, allow_deferred=True, clock=clock)
    client.versions.enable()
    client.put("k", b"old")
    receipt = client.multipart.complete(filled(client))
    assert (receipt.copies, receipt.deferred, len(client.versions.list("k"))) == (1, 1, 2)
    client.run_maintenance()
    assert [copy.state for copy in client.replicas.list("k")] == ["healthy", "healthy"]
    check_books(client)


@pytest.mark.parametrize("letter", ["A", "B", "C"])
def test_on_real_stores(open_client: Open, prefix: str, tmp_path: Path, letter: str) -> None:
    config: Any = {
        "namespace": "app",
        "database": {"path": str(tmp_path / "r.sqlite3")},
        "providers": [s3_provider(letter, prefix)],
    }
    client = open_client(config)
    session = client.multipart.begin("k", size=2 * PART + 1000, part_size=PART, content_type="video/mp4")
    ticket = client.multipart.sign_part(session.upload_id, 1)
    assert send(ticket.url, "PUT", FIRST, ticket.headers)[0] == 200
    assert send(ticket.url, "PUT", b"x", ticket.headers)[0] == 403
    client.put("source", b"s" * PART)
    client.multipart.copy_part(session.upload_id, 2, "source")
    client.multipart.upload_part(session.upload_id, 3, b"o" * 1000)
    client.multipart.upload_part(session.upload_id, 3, io.BytesIO(LAST))
    assert [part.size for part in client.multipart.list_parts(session.upload_id)] == [PART, PART, 1000]
    client.multipart.complete(session.upload_id)
    assert client.get("k").read() == FIRST + b"s" * PART + LAST
    upload = client.multipart.begin("other", size=SIZE, part_size=PART).upload_id
    client.multipart.upload_part(upload, 1, FIRST, size=PART)
    client.multipart.abort(upload)
    assert "Uploads" not in raw_s3(letter).list_multipart_uploads(Bucket="bw-a", Prefix=f"{prefix}/")
    crash_at(client, "created")
    with pytest.raises(SystemExit):
        client.multipart.begin("crashed", size=SIZE)
    row = next(entry for entry in transfers(client, "multipart") if entry["logical_key"] == "crashed")
    with client._engine.operation() as op:
        from bucketweave.catalog import repository as repo
        from bucketweave.usecases import multipart

        found = op.db.read(lambda tx: repo.get_transfer(tx, "app", row["id"]))
        assert found is not None
        multipart.abort_unknown(op, found)
    assert "Uploads" not in raw_s3(letter).list_multipart_uploads(Bucket="bw-a", Prefix=f"{prefix}/")
    for key in ("k", "source"):
        assert client.delete(key).physical == "deleted"
