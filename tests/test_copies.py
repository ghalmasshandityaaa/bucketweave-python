"""Copy, move, and moving a prefix."""

import io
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
    s3_provider,
    several,
    transfers,
    usage_rows,
)

from bucketweave import Client
from bucketweave.domain import ids
from bucketweave.domain.health import HealthBoard

Open = Callable[..., Client]
LIMITS = [
    {"metric": "requests", "window": "none", "max": 10_000},
    {"metric": "egress", "window": "none", "max": 10_000},
]


def test_the_provider_copies_on_one_target(open_client: Open, database: dict[str, Any]) -> None:
    store = Memory()
    client = open_client(memory_config({"mem": store}, database=database, each={"mem": {"limits": LIMITS}}))
    source = client.put("a", b"body", content_type="text/plain", metadata={"n": "1"}, tags={"t": "x"})
    receipt = client.copies.copy("a", "b", idempotency_token="t")
    assert (receipt.generation != source.generation, receipt.sha256, receipt.size) == (True, source.sha256, 4)
    assert (store.calls["copy"], store.calls["put"], store.calls["get"]) == (1, 1, 0)
    info = client.head("b")
    assert (info.metadata, info.tags, info.content_type) == ({"n": "1"}, {"t": "x"}, "text/plain")
    assert client.copies.copy("a", "b", idempotency_token="t").replayed
    client.copies.copy("a", "b", metadata={}, content_type="x/y")
    info = client.head("b")
    assert (info.metadata, info.tags, info.content_type) == ({}, {"t": "x"}, "x/y")
    assert client.get("b").read() == b"body"
    assert client.inspect().features == ()
    assert usage_rows(client)["mem", "requests", ""] == (0, sum(store.calls.values()))
    check_books(client)


def test_conditions(client: Client) -> None:
    generation = client.put("a", b"1").generation
    client.put("a", b"2")
    client.put("b", b"x")
    assert error_of(lambda: client.copies.copy("a", "b", if_source_generation=generation)).code == "CONFLICT"
    assert error_of(lambda: client.copies.copy("a", "b", if_absent=True)).code == "CONFLICT"
    assert error_of(lambda: client.copies.copy("a", "b", if_revision=7)).code == "CONFLICT"
    assert error_of(lambda: client.copies.copy("nothing", "b")).code == "NOT_FOUND"
    assert error_of(lambda: client.copies.move("a", "a")).code == "INVALID_ARGUMENT"
    assert client.get("b").read() == b"x"


def test_bytes_pass_through_only_if_allowed(open_client: Open) -> None:
    client, stores = several(open_client, each={name: {"limits": LIMITS} for name in "ab"})
    client.put("k", b"body")
    error = error_of(lambda: client.copies.copy("k", "far", providers=["b"]))
    assert (error.code, "allow_transfer" in (error.detail or "")) == ("NO_ELIGIBLE_PROVIDER", True)
    receipt = client.copies.copy("k", "far", providers=["b"], allow_transfer=True)
    assert (receipt.provider_id, client.get("far").read()) == ("b", b"body")
    assert usage_rows(client)["a", "egress", ""] == (0, 4)
    check_books(client)
    # An existing destination stays on its target, which is not that of the source.
    client.put("k", b"next")
    assert error_of(lambda: client.copies.copy("k", "far")).code == "NO_ELIGIBLE_PROVIDER"
    assert client.copies.copy("k", "far", allow_transfer=True).provider_id == "b"
    assert usage_rows(client)["a", "requests", ""] == (0, sum(stores["a"].calls.values()))
    [key] = stores["a"].objects
    stores["a"].objects[key] = (b"nexx", "x/y")
    assert error_of(lambda: client.copies.copy("k", "new", providers=["b"], allow_transfer=True)).code == "INTEGRITY"
    assert not client.exists("new")
    client.cleanup()
    check_books(client)
    check_stores(client, stores)


def test_failures_of_the_native_copy(client: Client, store: Memory) -> None:
    client.put("a", b"body")
    store.after = fail("transient", on="copy")
    client.copies.copy("a", "b")
    assert store.calls["copy"] == 1  # it had been made
    store.before = fail("connect", "connect", on="copy")
    assert error_of(lambda: client.copies.copy("a", "c")).code == "PROVIDER_UNAVAILABLE"
    [key] = [key for key in store.objects if key.endswith(client.head("a").generation)]
    data = store.objects.pop(key)
    client._engine.health = HealthBoard()  # three failures in a row opened the breaker
    assert error_of(lambda: client.copies.copy("a", "c")).code == "CONFLICT"
    store.objects[key] = data
    client.cleanup()
    assert client.list().objects[-1].key == "b"
    check_books(client)


@pytest.mark.parametrize("step", ["admitted", "uploaded", "evidence", "published", "copied", "deleted"])
def test_a_move_that_crashes_is_finished_with_its_token(open_client: Open, step: str) -> None:
    store, clock = Memory(), Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.put("a", b"body")
    crash_at(client, step)
    with pytest.raises(SystemExit):
        client.copies.move("a", "b", idempotency_token="t")
    assert client.exists("a") or client.exists("b")
    clock.advance(600_000)
    client.run_maintenance()
    if client.exists("a"):
        client.copies.move("a", "b", idempotency_token="t")
    assert (client.exists("a"), client.get("b").read()) == (False, b"body")
    client.cleanup()
    clock.advance(3_600_000)
    client.cleanup()
    assert len(store.objects) == 1
    check_books(client)


def test_a_source_that_changes_during_a_move_stays(client: Client) -> None:
    client.put("a", b"old")

    def change(step: str) -> None:
        if step == "copied":
            client._engine.checkpoint = lambda _: None
            client.put("a", b"new")

    client._engine.checkpoint = change
    receipt = client.copies.move("a", "b")
    assert receipt.source.deleted is False
    assert receipt.to_dict()["source"] == {"key": "a", "deleted": False, "revision": "2", "physical": "none"}
    assert (client.get("a").read(), client.get("b").read()) == (b"new", b"old")


def test_the_token_covers_what_the_caller_passed(client: Client) -> None:
    generation = client.put("a", b"same").generation
    client.put("b", b"same")
    first = client.copies.copy("a", "to", idempotency_token="t")

    def mismatch(source: str = "a", destination: str = "to", **options: Any) -> bool:
        call = lambda: client.copies.copy(source, destination, idempotency_token="t", **options)  # noqa: E731
        return error_of(call).code == "IDEMPOTENCY_MISMATCH"

    assert mismatch("b")
    assert mismatch(destination="other")
    assert mismatch(metadata={})  # to replace with nothing is not to preserve
    assert mismatch(content_type="application/octet-stream")
    assert mismatch(tags={})
    assert mismatch(if_source_generation=generation)
    for change in (lambda: client.put("a", b"changed", metadata={"n": "2"}), lambda: client.delete("a")):
        change()
        again = client.copies.copy("a", "to", idempotency_token="t")
        assert (again.generation, again.replayed) == (first.generation, True)
    assert client.get("to").read() == b"same"
    assert error_of(lambda: client.copies.copy("a", "to", idempotency_token="new")).code == "NOT_FOUND"


def test_the_stored_fingerprint(client: Client) -> None:
    generation = client.put("é", b"x").generation
    options: dict[str, Any] = {"metadata": {"b": "1"}, "content_type": "x/y", "if_source_generation": generation}
    client.copies.copy("é", "to", idempotency_token="t", **options)
    [row] = transfers(client, "copy")
    text = (
        '{"contentType":"x/y","key":"to","metadata":{"b":"1"},"metadataDirective":"replace","op":"copy","source":"é",'
        f'"sourceGeneration":"{generation}"}}'
    )
    assert (row["idem_fp"], row["idem_key"]) == (ids.sha256_hex(text), ids.idempotency_key("copy", "t"))
    assert ids.copy_document("move", "b", source="a") == (
        '{"key":"b","metadataDirective":"preserve","op":"move","source":"a"}'
    )
    assert (
        ids.copy_document("restore", "b", source_generation="g") == '{"key":"b","op":"restore","sourceGeneration":"g"}'
    )


def test_tokens_of_copy_move_and_restore(client: Client) -> None:
    client.versions.enable()
    old = client.put("a", b"1").generation
    client.put("a", b"2")
    client.copies.copy("a", "b", idempotency_token="t")
    client.copies.move("b", "c", idempotency_token="t")  # an operation of its own
    assert {row["idem_key"] for row in transfers(client, "copy")} == {
        ids.sha256_hex("copy\nt"),
        ids.sha256_hex("move\nt"),
    }
    error = error_of(lambda: client.versions.restore("a", old, idempotency_token="t"))
    assert error.code == "IDEMPOTENCY_MISMATCH"


def test_a_finished_move_is_replayed(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.put("a", b"body")
    first = client.copies.move("a", "b", idempotency_token="t")
    assert (first.source.deleted, first.replayed) == (True, False)
    clock.advance(1000)
    again = client.copies.move("a", "b", idempotency_token="t")
    assert (again.generation, again.replayed) == (first.generation, True)
    assert again.source.to_dict() == {"key": "a", "deleted": False, "revision": "2", "physical": "none"}
    # What is stored under the source since then is not touched, not even when it is the same again.
    for body in (b"body", b"something new"):
        client.put("a", body)
        again = client.copies.move("a", "b", idempotency_token="t")
        assert (again.generation, again.source.deleted, client.get("a").read()) == (first.generation, False, body)
    check_books(client)


def stopped_move(open_client: Open, store: Memory, known: bool = True, **options: Any) -> Client:
    """A move that ended between the publication of the copy and the deletion of the source."""
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.put("a", b"body")
    if not known:
        client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_routes SET sha256 = NULL"))
    if options.pop("recorded", False):
        options["if_source_generation"] = client.head("a").generation
    crash_at(client, "copied")
    with pytest.raises(SystemExit):
        client.copies.move("a", "b", idempotency_token="t", **options)
    clock.advance(1000)
    return client


@pytest.mark.parametrize("body", [None, b"bodx", b"body"])
def test_a_repeated_move_deletes_only_what_was_copied(open_client: Open, store: Memory, body: bytes | None) -> None:
    client = stopped_move(open_client, store)
    if body is not None:
        client.put("a", body)
    receipt = client.copies.move("a", "b", idempotency_token="t")
    assert (receipt.replayed, receipt.source.deleted) == (True, body is None)
    assert client.exists("a") == (body is not None)
    assert client.get("b").read() == b"body"
    check_books(client)


@pytest.mark.parametrize("recorded", [False, True])
def test_a_source_without_a_hash_is_not_deleted_on_a_guess(open_client: Open, store: Memory, recorded: bool) -> None:
    client = stopped_move(open_client, store, known=False, recorded=recorded)
    options: dict[str, Any] = {"if_source_generation": client.head("a").generation} if recorded else {}
    receipt = client.copies.move("a", "b", idempotency_token="t", **options)
    assert (receipt.source.deleted, client.exists("a")) == (recorded, not recorded)


def test_a_source_that_must_stay(client: Client) -> None:
    generation = client.put("a", b"held").generation
    client.retention.set_legal_hold("a", generation, True)
    error = error_of(lambda: client.copies.move("a", "b"))
    assert (error.code, "still there" in (error.detail or "")) == ("RETENTION", True)
    assert (client.get("a").read(), client.get("b").read()) == (b"held", b"held")


def test_a_failed_copy_goes_on_with_the_source_as_it_is_now(client: Client, store: Memory) -> None:
    client.put("a", b"old", content_type="x/old")
    store.before = fail("connect", "connect", on="copy")
    assert error_of(lambda: client.copies.copy("a", "b", idempotency_token="t")).code == "PROVIDER_UNAVAILABLE"
    client._engine.health = HealthBoard()
    client.put("a", b"new and longer", content_type="x/new", metadata={"n": "1"})
    receipt = client.copies.copy("a", "b", idempotency_token="t")
    assert (receipt.size, receipt.content_type, receipt.replayed) == (14, "x/new", False)
    assert (client.get("b").read(), client.head("b").metadata) == (b"new and longer", {"n": "1"})
    client.cleanup()
    check_books(client)


def test_moving_a_prefix_goes_on_and_reports_each_key(client: Client) -> None:
    for number in range(5):
        client.put(f"in/{number}", b"x")
    client.put("out/3", b"mine")
    client.put("inside", b"x")
    job, results = client.copies.move_prefix("in/", "out/", max_items=2)
    assert (job.state, [result.key for result in results]) == ("pending", ["in/0", "in/1"])
    same, results = client.copies.move_prefix("in/", "out/", max_items=2)
    assert (same.id, [(result.target_key, result.outcome, result.code) for result in results]) == (
        job.id,
        [("out/2", "moved", None), ("out/3", "failed", "CONFLICT")],
    )
    client.run_maintenance()
    done = client.jobs.get(job.id)
    assert (done.state, done.done, done.failed) == ("done", 4, 1)
    assert [item.key for item in client.list().objects] == ["in/3", "inside", *(f"out/{n}" for n in range(5))]
    assert client.get("out/3").read() == b"mine"
    assert error_of(lambda: client.copies.move_prefix("a/", "a/b/")).code == "INVALID_ARGUMENT"
    check_books(client)


def test_a_prefix_move_that_crashes_between_copy_and_delete(client: Client) -> None:
    client.put("in/k", b"x")
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_routes SET sha256 = NULL"))
    crash_at(client, "copied")
    with pytest.raises(SystemExit):
        client.copies.move_prefix("in/", "out/")
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_jobs SET lease_until = 0"))
    client.run_maintenance()
    assert [item.key for item in client.list().objects] == ["out/k"]


def test_who_may_copy(open_client: Open, store: Memory) -> None:
    asked: list[Any] = []

    def record(request: Any) -> bool:
        asked.append((request.action, request.key, request.target_key))
        return bool(request.action != "copy-destination" or request.key != "secret")

    client = open_client(memory_config({"mem": store}, authorizer=record))
    me: dict[str, Any] = {"principal": "me"}
    client.put("a", b"x", **me)
    asked.clear()
    client.copies.move("a", "b", **me)
    assert asked == [
        ("copy-source", "a", "b"),
        ("copy-destination", "b", None),
        ("delete", "a", None),
        ("copy-destination", "b", None),  # again before publication
    ]
    assert error_of(lambda: client.copies.copy("b", "secret", **me)).code == "ACCESS_DENIED"
    job, _ = client.copies.move_prefix("b", "c", **me)
    assert (job.state, client.exists("c", **me)) == ("done", True)
    # Whoever may maintain the library may run a job, whatever it does.
    client.put("in/1", b"x", **me)
    client.put("in/2", b"x", **me)
    job, _ = client.copies.move_prefix("in/", "out/", max_items=1, **me)
    asked.clear()
    assert client.jobs.run(job.id, **me).state == "done"
    assert asked == [("maintain", None, None)]


def test_copies_with_replicas_and_versions(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.versions.enable()
    client.put("a", io.BytesIO(b"body"), size=4)
    client.copies.copy("a", "b")
    assert [store.calls["copy"] for store in stores.values()] == [1, 1]
    client.copies.move("a", "b")
    assert [version.kind for version in client.versions.list("a")] == ["marker", "object"]
    assert len(client.versions.list("b")) == 2
    check_books(client)
    check_stores(client, stores)
    assert {row["state"] for row in transfers(client, "copy")} == {"committed"}


@pytest.mark.parametrize("letter", ["A", "B", "C"])
def test_on_real_stores(open_client: Open, prefix: str, tmp_path: Path, letter: str) -> None:
    other = "B" if letter == "A" else "A"
    config: Any = {
        "namespace": "app",
        "database": {"path": str(tmp_path / "r.sqlite3")},
        "providers": [s3_provider(letter, prefix), s3_provider(other, prefix)],
    }
    client = open_client(config)
    client.put("a", b"body" * 1000, content_type="text/plain")
    client.copies.copy("a", "b")
    client.copies.move("b", "c", providers=[other.lower()], allow_transfer=True)
    assert client.get("c").read() == b"body" * 1000
    assert client.locate("c").provider_id == other.lower()
    for key in ("a", "c"):
        assert client.delete(key).physical == "deleted"
    check_books(client)
