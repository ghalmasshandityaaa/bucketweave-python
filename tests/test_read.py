"""Reading, listing, deleting, maintenance and reports against a store in memory."""

from collections.abc import Callable
from typing import Any

import pytest
from support import Clock, Memory, check_books, memory_config, query, transfers, usage_rows
from test_put import Crash, crash_at, error_of, fail

from bucketweave import Client

Open = Callable[..., Client]
DAY = 86_400_000


def test_ranges_and_conditions(client: Client) -> None:
    receipt = client.put("k", b"0123456789")
    for options, expected in (
        ({"start": 2, "end": 4}, b"234"),
        ({"start": 7}, b"789"),
        ({"end": 1}, b"01"),
        ({"suffix": 3}, b"789"),
        ({"start": 8, "end": 99}, b"89"),
    ):
        download = client.get("k", **options)  # type: ignore[arg-type]
        assert (download.read(), download.length) == (expected, len(expected))
    assert error_of(lambda: client.get("k", start=10)).code == "INVALID_RANGE"
    assert error_of(lambda: client.get("k", start=1, suffix=1)).code == "INVALID_ARGUMENT"
    assert error_of(lambda: client.head("k", if_revision=2)).code == "CONFLICT"
    assert error_of(lambda: client.get("k", if_generation="x")).code == "CONFLICT"
    same = receipt.generation
    assert error_of(lambda: client.get("k", if_none_match_generation=same)).code == "NOT_MODIFIED"
    assert b"".join(client.get("k", if_generation=same, if_revision=1)) == b"0123456789"


def test_reading_an_empty_object_and_small_pieces(client: Client) -> None:
    client.put("empty", b"")
    assert client.get("empty").read() == b""
    client.put("k", b"abcdef")
    with client.get("k") as download:
        assert [download.read(4), download.read(0), download.read(4), download.read(4)] == [b"abcd", b"", b"ef", b""]


def test_absent_objects(client: Client) -> None:
    for call in (client.get, client.head, client.presign_get, client.locate, client.explain_read):
        assert error_of(lambda call=call: call("nope")).code == "NOT_FOUND"  # type: ignore[misc]
    assert not client.exists("nope")
    receipt = client.delete("nope")
    assert (receipt.deleted, receipt.revision, receipt.physical, receipt.operation_id) == (False, 0, "none", None)


def test_three_attempts_for_a_read(client: Client, store: Memory) -> None:
    client.put("k", b"body")
    store.before = fail("transient", "connect", on="get")
    assert client.get("k").read() == b"body"
    store.before = fail(*["transient"] * 9, on="get")
    store.calls.clear()
    assert error_of(lambda: client.get("k")).code == "PROVIDER_UNAVAILABLE"
    assert store.calls["get"] == 3
    # The breaker is open now, so there is one attempt instead of three.
    assert error_of(lambda: client.get("k")).code == "PROVIDER_UNAVAILABLE"
    assert store.calls["get"] == 4
    assert client.health()[0].read == "open"


class Broken:
    """A stream that ends early or breaks."""

    def __init__(self, stream: Any, good: int, error: Exception | None) -> None:
        self.stream, self.left, self.error = stream, good, error

    def read(self, size: int = -1) -> bytes:
        if self.left <= 0:
            if self.error:
                raise self.error
            return b""
        chunk: bytes = self.stream.read(min(size, self.left))
        self.left -= len(chunk)
        return chunk

    def close(self) -> None:
        self.stream.close()


@pytest.mark.parametrize("error", [None, OSError("reset")])
def test_a_broken_stream_goes_on_with_a_range(client: Client, error: Exception | None) -> None:
    client.put("k", b"0123456789")
    backend = client._engine.snapshot.backends["mem"]
    real, asked = backend.get, []

    def get(key: str, first: int, last: int | None, version: str | None) -> Broken:
        asked.append((first, last))
        return Broken(real(key, first, last, version), 4, error)

    backend.get = get
    assert client.get("k").read() == b"0123456789"
    assert asked == [(0, None), (4, 9), (8, 9)]

    backend.get = lambda *args: Broken(real(*args), 2, error)
    download = client.get("k")
    caught = error_of(download.read)
    assert (caught.code, caught.bytes_delivered, caught.retryable) == ("PARTIAL_READ", 6, True)
    assert error_of(lambda: download.read(1)).code == "PARTIAL_READ"


def test_changed_bytes_are_noticed_at_the_end(client: Client, store: Memory) -> None:
    client.put("k", b"body")
    [key] = store.objects
    assert client.head("k", verify=True).size == 4
    store.objects[key] = (b"bode", "text/plain")
    store.describes = False  # else the ETag shows it before the first byte
    assert error_of(lambda: client.get("k").read()).code == "INTEGRITY"
    assert error_of(lambda: client.head("k", verify=True)).code == "INTEGRITY"
    store.objects[key] = (b"bo", "text/plain")
    assert error_of(lambda: client.head("k", verify=True)).code == "INTEGRITY"


def test_a_lost_copy_and_a_missing_provider(open_client: Open, store: Memory, tmp_path: Any) -> None:
    config = memory_config({"mem": store, "b": Memory()}, database={"path": str(tmp_path / "c.sqlite3")})
    client = open_client(config)
    client.put("k", b"body")
    store.objects.clear()
    for call in (lambda: client.get("k"), lambda: client.head("k", verify=True)):
        error = error_of(call)
        assert (error.code, error.cause) == ("ROUTE_UNAVAILABLE", "missing")
    assert client.exists("k")
    config["providers"][0] = {"id": "mem", "mode": "disabled"}
    client.reload(config)
    assert error_of(lambda: client.get("k")).code == "ROUTE_UNAVAILABLE"
    assert client.explain_read("k").reason == "ROUTE_UNAVAILABLE"
    assert client.delete("k").physical == "pending"


def test_a_read_that_loses_the_race_with_an_overwrite_starts_again(client: Client, store: Memory) -> None:
    client.put("k", b"old")

    def overwrite(operation: str, key: str) -> None:
        if operation == "get":
            store.before = lambda operation, key: None
            client.put("k", b"new")

    store.before = overwrite
    assert client.get("k").read() == b"new"


def test_listing(client: Client) -> None:
    for key in ("a/1", "a/b/1", "a/b/2", "a/c", "b", "é", "\U0001f600"):
        client.put(key, b"")
    client.delete("b")
    page = client.list(prefix="a/", delimiter="/", limit=2)
    assert ([item.key for item in page.objects], page.prefixes) == (["a/1"], ("a/b/",))
    page = client.list(prefix="a/", delimiter="/", limit=2, cursor=page.cursor or "")
    assert ([item.key for item in page.objects], page.prefixes, page.cursor) == (["a/c"], (), None)
    assert [item.key for item in client.list().objects] == ["a/1", "a/b/1", "a/b/2", "a/c", "é", "\U0001f600"]
    assert error_of(lambda: client.list(limit=0)).code == "INVALID_ARGUMENT"
    assert error_of(lambda: client.list(cursor="x")).code == "INVALID_CURSOR"


def test_links(client: Client) -> None:
    receipt = client.put("k", b"body")
    link = client.presign_get("k", expires_in=99999999)
    assert (link.method, link.headers, link.generation) == ("GET", {}, receipt.generation)
    assert "expires=604800" in link.url
    assert link.url not in repr(link)
    assert error_of(lambda: client.presign_get("k", response_content_disposition="a\r\nb")).code == "INVALID_ARGUMENT"
    assert error_of(lambda: client.presign_get("k", expires_in=0)).code == "INVALID_ARGUMENT"


# Deleting


def test_delete(client: Client, store: Memory) -> None:
    client.put("k", b"body")
    assert error_of(lambda: client.delete("k", if_revision=9)).code == "CONFLICT"
    receipt = client.delete("k", if_revision=1)
    assert (receipt.deleted, receipt.revision, receipt.physical, store.objects) == (True, 2, "deleted", {})
    assert client.locate("k").state == "deleted"
    assert usage_rows(client)["mem", "bytes", ""] == (0, 0)
    assert client.transfer_status(receipt.operation_id or "").state == "done"


def test_bytes_count_until_their_deletion_is_confirmed(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.put("k", b"body")
    store.before = fail("transient", on="delete")
    assert client.delete("k").physical == "pending"
    [row] = transfers(client, "cleanup")
    assert (row["attempt"], row["last_error"], row["next_at"] - clock.now) == (1, "PROVIDER_UNAVAILABLE", 30_000)
    assert usage_rows(client)["mem", "bytes", ""] == (0, 4)
    report = client.cleanup()
    assert (report.examined, report.due_later, report.next_due_at) == (0, 1, clock.now + 30_000)
    clock.advance(30_000)
    # The provider says yes but keeps the object.
    backend = client._engine.snapshot.backends["mem"]
    backend.delete = lambda key, version: None
    assert client.cleanup().failed == 1
    del backend.delete
    clock.advance(60_000)
    assert client.cleanup().bytes_freed == 4
    check_books(client)


def test_a_read_only_target_is_not_deleted_from(open_client: Open, store: Memory) -> None:
    clock = Clock()
    config = memory_config({"mem": store}, clock=clock)
    client = open_client(config)
    client.put("k", b"body")
    config["providers"][0]["mode"] = "read-only"
    client.reload(config)
    assert client.get("k").read() == b"body"
    assert error_of(lambda: client.put("x", b"")).reasons == {"mem": "READ_ONLY"}
    assert (client.delete("k").physical, len(store.objects)) == ("pending", 1)
    config["providers"][0]["mode"] = "cordoned"
    client.reload(config)
    clock.advance(3_600_000)
    assert client.cleanup().completed == 1
    assert store.objects == {}


def test_a_versioned_bucket_is_emptied_by_version(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, capabilities={"versionedBucket": True}))
    client.put("k", b"body")
    assert client.delete("k").physical == "deleted"
    assert (store.calls["list"], store.calls["delete"], store.calls["head"]) == (2, 1, 0)


def test_a_crash_after_the_tombstone(open_client: Open, store: Memory, tmp_path: Any) -> None:
    config = memory_config({"mem": store}, database={"path": str(tmp_path / "c.sqlite3")})
    dead = open_client(config)
    dead.put("k", b"body")
    crash_at(dead, "deleted")
    with pytest.raises(Crash):
        dead.delete("k")
    client = open_client(config)
    assert (client.exists("k"), len(store.objects)) == (False, 1)
    assert client.run_maintenance().bytes_freed == 4
    assert store.objects == {}
    check_books(client)


# Maintenance


def test_bounds_and_dry_run(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    for index in range(5):
        client.put(f"k{index}", b"1234")
    store.before = fail(*["throttled"] * 5, on="delete")
    for index in range(5):
        client.delete(f"k{index}")
    clock.advance(30_000)
    dry = client.run_maintenance(dry_run=True)
    assert (dry.examined, dry.completed, len(store.objects)) == (5, 0, 5)
    report = client.run_maintenance(max_items=2)
    assert (report.completed, report.remaining, report.truncated) == (2, 3, True)
    report = client.run_maintenance(max_bytes=7)
    assert (report.completed, report.remaining, report.truncated) == (1, 2, True)
    report = client.run_maintenance()
    assert (report.completed, report.remaining, report.truncated) == (2, 0, False)
    check_books(client)


def test_old_rows_are_pruned(open_client: Open, store: Memory) -> None:
    clock = Clock()
    limits = [{"metric": "class_a", "window": "day", "max": 100}]
    each = {"mem": {"limits": limits, "capabilities": {}}}
    client = open_client(memory_config({"mem": store}, clock=clock, each=each))
    client.put("gone", b"x")
    client.put("kept", b"x")
    client.delete("gone")
    client._engine.db.write(
        lambda tx: tx.run(
            "INSERT INTO bucketweave_usage (scope, metric, window_id, reserved, committed, updated_at)"
            " VALUES ('mem', 'class_a', 'd:2026-12-27', 0, 1, 0)"
        )
    )
    clock.advance(7 * DAY - 1)
    client.run_maintenance()
    assert len(transfers(client)) == 3
    clock.advance(1)
    client.run_maintenance()
    assert transfers(client) == []
    assert query(client, "SELECT COUNT(*) FROM bucketweave_routes") == [(2,)]
    clock.advance(23 * DAY)
    client.run_maintenance()
    assert query(client, "SELECT logical_key FROM bucketweave_routes") == [("kept",)]
    assert ("mem", "class_a", "d:2026-12-27") in usage_rows(client)
    clock.advance(371 * DAY)
    client.run_maintenance()
    assert ("mem", "class_a", "d:2026-12-27") not in usage_rows(client)


def test_a_retryable_row_is_given_up_after_a_day(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, clock=clock))
    store.before = fail(*["connect"] * 2)
    error = error_of(lambda: client.put("k", b"x", idempotency_token="t"))
    clock.advance(DAY - 1)
    client.run_maintenance()
    assert transfers(client, "put")[0]["state"] == "retryable"
    clock.advance(1)
    client.run_maintenance()
    assert client.transfer_status(error.operation_id or "").state == "aborted"
    assert error_of(lambda: client.put("k", b"x", idempotency_token="t")).code == "PROVIDER_UNAVAILABLE"


# Reports and life cycle


def test_usage_and_inspection(open_client: Open, store: Memory) -> None:
    limits = [
        {"metric": "bytes", "window": "none", "max": 100},
        {"metric": "requests", "window": "rolling:7", "max": 50},
    ]
    client = open_client(memory_config({"mem": store}, each={"mem": {"limits": limits}}))
    client.put("k", b"body")
    usage = client.usage()
    rows = {(row.metric, row.window): (row.committed, row.available) for row in usage.groups}
    assert rows == {("bytes", "none"): (4, 96), ("objects", "none"): (1, None), ("requests", "rolling:7"): (1, 49)}
    assert (usage.logical_bytes, usage.live_objects) == (4, 1)
    assert usage.to_dict()["groups"][0]["available"] == "96"
    found = client.inspect()
    assert (found.contract_version, found.dialect, found.migrations) == (1, "sqlite", ("0001_core",))


def test_events_come_after_the_outcome_and_cannot_change_it(open_client: Open, store: Memory) -> None:
    seen: list[Any] = []

    def on_event(event: Any) -> None:
        seen.append(event)
        raise RuntimeError("callback")

    client = open_client(memory_config({"mem": store}, on_event=on_event))
    client.put("secret-name", b"1")
    client.put("secret-name", b"2")
    client.delete("secret-name")
    kinds = [event.type for event in seen if event.type.startswith("object.")]
    assert kinds == ["object.created", "object.replaced", "object.deleted"]
    assert "secret-name" not in repr(seen)
    assert seen[0].to_dict()["v"] == 1
    client = open_client(memory_config({"mem": Memory()}, on_event=on_event, log_keys=True))
    client.put("shown", b"1")
    assert seen[-1].key == "shown"


def test_a_closed_client(open_client: Open, client: Client) -> None:
    client.close()
    client.close()
    for call in (
        lambda: client.put("k", b""),
        client.list,
        client.migrate,
        lambda: client.reload(memory_config({"mem": Memory()})),
    ):
        assert error_of(call).code == "CLOSED"


def test_reload_keeps_the_old_configuration_on_an_error(open_client: Open, store: Memory) -> None:
    config = memory_config({"mem": store})
    client = open_client(config)
    for change, code in (
        ({"namespace": "other"}, "CONFIG_CONFLICT"),
        ({"database": {"path": "elsewhere"}}, "CONFIG_CONFLICT"),
        ({"providers": [{"id": "mem", "driver": "mem", "bucket": "another"}]}, "CONFIG_CONFLICT"),
        ({"providers": []}, "INVALID_CONFIG"),
    ):
        assert error_of(lambda change=change: client.reload(config | change)).code == code  # type: ignore[misc]
    assert client.put("k", b"1").provider_id == "mem"
    more = Memory()
    config = memory_config({"mem": store, "b": more}, strategy=lambda request, candidates: ["b"])
    client.reload(config)
    assert client.put("k2", b"1").provider_id == "b"
    assert client.get("k").read() == b"1"
