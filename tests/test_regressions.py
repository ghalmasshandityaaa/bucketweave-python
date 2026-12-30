"""Defects that reviews found, each reproduced from the outside, and the rulings that came out of them."""

import asyncio
import io
import logging
import os
import pickle
import shutil
import sqlite3
import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from support import (
    Answer,
    Clock,
    Memory,
    azure_provider,
    check_books,
    check_stores,
    crash_at,
    error_of,
    etag,
    fail,
    memory_config,
    need,
    query,
    s3_provider,
    server_databases,
    several,
    transfers,
    usage_rows,
)
from test_adapters import backend_of, failure_of, posix, provider_of
from test_catalog import CutOff
from test_imports import listing

from bucketweave import AsyncClient, BucketWeaveError, Client, LifecycleRule, LocalKeys
from bucketweave.adapters.fs import _temporary
from bucketweave.catalog import repository as repo
from bucketweave.catalog.dialects import _enable_wal
from bucketweave.domain import snapshot
from bucketweave.domain.listing import collect_page
from bucketweave.ports import Head, ListedPage, ProviderFailure
from bucketweave.usecases import multipart, relocation

Open = Callable[..., Client]
DAY = 86_400_000
PART = 5 << 20
REQUESTS = [{"metric": "requests", "window": "none", "max": 10_000}]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture(params=["postgres", "mysql"])
def server(request: pytest.FixtureRequest) -> Iterator[dict[str, Any]]:
    for url in server_databases(request.param):
        yield {"url": url}


def importing(store: Memory, **options: Any) -> Any:
    return {**memory_config({"mem": store}, **options), "drivers": {"mem": listing(store)}}


def upload_to(store: Memory, url: str, data: bytes) -> None:
    store.objects[url.removeprefix("mem:").partition("?")[0]] = (data, "application/octet-stream")


# Other namespaces


def test_bytes_that_another_namespace_holds_are_safe(open_client: Open, store: Memory, database: Any) -> None:
    store.objects["legal/a"] = (b"evidence", "")
    mine = open_client(importing(store, namespace="mine", database=database))
    other = open_client(importing(store, namespace="other", database=database))
    mine.imports.adopt("mem", ["legal/a"])
    held = mine.head("legal/a").generation
    mine.versions.enable()
    mine.retention.set_legal_hold("legal/a", held, True)
    mine.put("legal/a", b"new")
    mine._engine.db.write(lambda tx: tx.run("DELETE FROM bucketweave_transfers WHERE state = 'done'"))
    assert other.inspect().features == ()
    assert {item.key: item.kind for item in other.imports.scan("mem", prefix="legal/").items} == {"legal/a": "managed"}
    [result] = other.imports.adopt("mem", ["legal/a"], ownership="managed")
    assert result.code == "CONFLICT"
    # Also a row that is there already does not delete them.
    other.put("k", b"x")
    move = "UPDATE bucketweave_routes SET physical_key = ? WHERE logical_key = ? AND namespace = ?"
    other._engine.db.write(lambda tx: tx.run(move, *(repo.as_key(tx, value) for value in ("legal/a", "k", "other"))))
    assert other.delete("k").physical == "pending"
    assert mine.versions.get("legal/a", held).read() == b"evidence"


def sharing(store: Memory, namespace: str, prefix: str, database: Any, **options: Any) -> Any:
    each = {"mem": {"managed_prefix": prefix}}
    return importing(store, namespace=namespace, each=each, database=database, **options)


@pytest.mark.parametrize("same_database", [True, False])
def test_a_bucket_shared_under_another_prefix(
    open_client: Open, store: Memory, database: Any, same_database: bool
) -> None:
    """The rows of a target do not show what another prefix keeps in the same bucket, perhaps by another database."""
    mine = open_client(sharing(store, "mine", "a", database))
    other = open_client(sharing(store, "other", "b", database if same_database else {"path": ":memory:"}))
    mine.versions.enable()
    mine.put("own", b"secret")
    generation = mine.head("own").generation
    mine.retention.set_legal_hold("own", generation, True)
    key = f"a/g/{generation}"
    store.objects["legal/a"] = (b"evidence", "")
    if same_database:
        mine.imports.adopt("mem", ["legal/a"])
    before = dict(store.objects)
    kinds = {item.key: item.kind for item in other.imports.scan("mem").items}
    assert kinds == {key: "managed", "legal/a": "managed"} if same_database else {key: "foreign", "legal/a": "external"}
    asked = dict(store.calls)
    for bring in (other.imports.adopt, other.imports.import_copy):
        assert [result.code for result in bring("mem", [key])] == ["CONFLICT"]
        if same_database:
            assert [result.code for result in bring("mem", ["legal/a"])] == ["CONFLICT"]
    assert dict(store.calls) == asked
    for mode in ("adopt", "copy"):
        for prefix in ("a/", "legal/") if same_database else ("a/",):
            job = other.jobs.run(other.imports.start("mem", prefix=prefix, mode=mode, ownership="external").id)
            assert (job.state, job.done, job.skipped) == ("done", 0, 1)
    assert other.list().objects == ()
    assert store.objects == before
    assert mine.get("own").read() == b"secret"


def test_two_adoptions_at_once_under_two_prefixes(
    open_client: Open, store: Memory, server: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    # Groups of their own, or the lock of the group would already keep the two apart.
    each = {name: {"mem": {"managed_prefix": name, "billing_group": name}} for name in "ab"}
    clients = [open_client(importing(store, namespace=name, database=server, each=each[name])) for name in "ab"]
    taken_in, together = repo.taken_in, threading.Barrier(2)

    def slowly(tx: Any, place: str, keys: Any) -> Any:
        """Without the lock both have looked before one of them writes."""
        found = taken_in(tx, place, keys)
        with suppress(threading.BrokenBarrierError):
            together.wait(0.3)
        return found

    monkeypatch.setattr(repo, "taken_in", slowly)
    for number in range(5):
        key = f"old/{number}"
        store.objects[key] = (b"x", "")
        together.reset()
        with ThreadPoolExecutor(2) as threads:
            results = list(threads.map(lambda client, key=key: client.imports.adopt("mem", [key])[0].code, clients))
        assert sorted(results, key=str) == ["CONFLICT", None]
    usage = usage_rows(clients[0])
    assert sum(usage.get((name, "bytes", ""), (0, 0))[1] for name in "ab") == 5


def test_a_place_stays_when_its_provider_goes(open_client: Open, store: Memory, database: Any) -> None:
    config = sharing(store, "app", "a", database)
    client = open_client(config)
    names = "SELECT name FROM bucketweave_cursors ORDER BY name"
    before = {name for (name,) in query(client, names)}
    config["providers"] = [{"id": "mem", "mode": "disabled"}]
    client.reload(config)
    client.drain.detach("mem")
    gone = before - {name for (name,) in query(client, names)}
    assert {name.split(":")[1] for name in gone} == {"scope", "target"}
    assert sum(name.startswith(repo.PLACE) for name in before) == 1


@posix
def test_a_file_that_is_being_written_is_not_imported(open_client: Open, prefix: str, tmp_path: Path) -> None:
    client = open_client(memory_config({}, providers=[provider_of("fs", prefix, tmp_path)]))
    client.put("k", b"x")
    name = _temporary("k")
    (tmp_path / "store" / name).write_bytes(b"half")
    assert name not in {item.key for item in client.imports.scan("fs").items}
    for bring in (client.imports.adopt, client.imports.import_copy):
        assert [result.code for result in bring("fs", [name])] == ["NOT_FOUND"]


def test_a_backup_of_the_whole_database_needs_admin(open_client: Open, store: Memory) -> None:
    allowed = {"export"}
    client = open_client(memory_config({"mem": store}, authorizer=lambda request: request.action in allowed))
    client.catalog.backup(io.BytesIO(), principal="ann")
    whole: Any = {"whole_database": True, "principal": "ann"}
    assert error_of(lambda: client.catalog.backup(io.BytesIO(), **whole)).code == "ACCESS_DENIED"
    allowed.add("admin")
    assert client.catalog.backup(io.BytesIO(), **whole).namespace is None


def crafted(client: Client, *rows: tuple[str, dict[str, str]], namespace: str | None = "app") -> bytes:
    pieces = snapshot.write(iter(rows), created_at=1, features=["parts"], namespace=namespace, encryption=None)
    return b"".join(pieces)


@pytest.mark.parametrize("namespace", ["app", None])
def test_a_snapshot_reaches_no_other_namespace(open_client: Open, store: Memory, namespace: str | None) -> None:
    client = open_client(memory_config({"mem": store}))
    client.migrate("parts")

    def cursor(where: str, name: str) -> tuple[str, dict[str, str]]:
        return "cursors", {"namespace": where, "name": name, "value": "x", "revision": "1", "updated_at": "1"}

    fence = cursor("", "meta:fence")
    usage = {"scope": "mem", "metric": "bytes", "window_id": "", "reserved": "0", "committed": "9", "updated_at": "1"}
    part = {"transfer_id": "0" * 32, "part_number": "1", "size": "1", "created_at": "1", "updated_at": "1"}
    bad = [fence, cursor("app", "meta:restored")]
    if namespace is not None:
        bad += [cursor("victim", "rr:default"), cursor("", "breaker:x:write"), ("usage", usage), ("parts", part)]
    for row in bad:
        file = crafted(client, row, namespace=namespace)
        assert error_of(lambda file=file: client.catalog.restore(file, accept_loss=True)).code == "INTEGRITY"  # type: ignore[misc]
    client.put("k", b"writes go on")


def test_a_restore_removes_no_feature(open_client: Open) -> None:
    plain, _ = several(open_client)
    plain.audit.enable()
    plain.put("old", b"x")
    file = io.BytesIO()
    plain.catalog.backup(file)
    client, stores = several(open_client, copies=2)
    client.catalog.restore(file.getvalue(), accept_loss=True)
    assert set(client.inspect().features) == {"audit", "replicas"}
    client.put("k", b"body")
    assert [len(store.objects) for store in stores.values()] == [1, 1]
    assert len(client.replicas.list("k")) == 2


# Sizes that are only declared


def test_huge_sizes_block_nobody(open_client: Open, database: Any) -> None:
    clock, store = Clock(), Memory()
    config: Any = memory_config({"mem": store}, clock=clock, database=database)
    greedy, other = open_client(config), open_client({**config, "namespace": "other"})
    for size in (2**50 + 1, 2**62, 2**63 - 1, 2**64):
        for call in (
            lambda size=size: greedy.presign_put("k", size=size),
            lambda size=size: greedy.put("k", iter([b""]), size=size),
            lambda size=size: greedy.multipart.begin("k", size=size),
            lambda size=size: greedy.explain_write("k", size=size),
            lambda size=size: greedy.get("k", start=0, end=size),
            lambda size=size: greedy.get("k", suffix=size),
        ):
            assert error_of(call).code == "INVALID_ARGUMENT"
    assert usage_rows(greedy) == {}
    # As if a tenant had already asked for very many of the largest tickets.
    first = greedy.presign_put("first", size=2**50, expires_in=60)
    change = "UPDATE bucketweave_usage SET reserved = reserved + ? WHERE metric = 'bytes'"
    greedy._engine.db.write(lambda tx: tx.run(change, 2**62 - 2**52))
    greedy.presign_put("last", size=2**50, expires_in=60)
    assert usage_rows(other)["mem", "bytes", ""] == (2**62, 0)
    # Nothing fits any more, but the counter is right, and nothing fails with an error of the database.
    for refused in (lambda: greedy.presign_put("more", size=2**50), lambda: other.put("k", b"x")):
        assert dict(error_of(refused).reasons or {}) == {"mem": "INSUFFICIENT_STORAGE"}
    assert other.explain_write("k", size=1).selected == ()
    greedy.abort_upload(first.upload_id)
    other.put("k", b"small")
    assert other.get("k").read() == b"small"
    reserved, committed = usage_rows(other)["mem", "bytes", ""]
    assert reserved + committed <= 2**62


def fill_counter(client: Client, left: int) -> None:
    """Only so many bytes fit into the counter of the group afterwards."""

    def work(tx: Any) -> None:
        used = sum(repo.read_usage(tx, ["mem"], [""]).get(("mem", "bytes", ""), (0, 0)))
        repo.add_usage(tx, {("mem", "bytes", ""): (0, 2**62 - left - used)}, 0)

    client._engine.db.write(work)


def test_every_way_to_add_bytes_looks_at_the_counter(open_client: Open, database: Any) -> None:
    clock, store = Clock(), Memory()
    client = open_client(importing(store, clock=clock, database=database))
    store.objects["old"] = (b"12345", "")
    client.put("source", b"12345")
    fill_counter(client, 4)
    full = {"mem": "INSUFFICIENT_STORAGE"}
    for call in (
        lambda: client.put("k", b"12345"),
        lambda: client.copies.copy("source", "k"),
        lambda: client.multipart.begin("k", size=5),
        lambda: client.presign_put("k", size=3),  # which needs its size twice
    ):
        assert dict(error_of(call).reasons or {}) == full
    [result] = client.imports.adopt("mem", ["old"])
    assert result.code == "NO_ELIGIBLE_PROVIDER"
    ticket = client.presign_put("k", size=2, expires_in=3600)
    upload_to(store, ticket.url, b"12")
    crash_at(client, "uploaded")
    with pytest.raises(SystemExit):
        client.complete_upload(ticket.upload_id)
    clock.advance(600_000)
    # A new final key needs room for the size once more.
    assert dict(error_of(lambda: client.complete_upload(ticket.upload_id)).reasons or {}) == full
    assert client.put("k", b"").size == 0


def test_two_copies_in_one_group_are_added_up(open_client: Open) -> None:
    client, _ = several(open_client, copies=2, each={name: {"billing_group": "mem"} for name in "ab"})
    fill_counter(client, 9)
    assert error_of(lambda: client.put("k", b"12345")).code == "NO_ELIGIBLE_PROVIDER"
    assert client.put("k", b"1234").copies == 2


@pytest.mark.parametrize("whole", [False, True])
def test_a_restore_that_could_not_be_counted(open_client: Open, database: Any, whole: bool) -> None:
    store = Memory()
    source = open_client(memory_config({"mem": store}))
    source.put("k", b"x")
    for change in (
        "UPDATE bucketweave_routes SET size = 1125899906842625",
        "UPDATE bucketweave_usage SET committed = 4611686018427387905 WHERE metric = 'bytes'"
        if whole
        else "UPDATE bucketweave_routes SET size = 1, stored_size = 4611686018427387905",
    ):
        source._engine.db.write(lambda tx, change=change: tx.run(change))  # type: ignore[misc]
        file = io.BytesIO()
        source.catalog.backup(file, whole_database=whole)
        source._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_routes SET size = 1"))
        target = open_client(memory_config({"mem": store}, database=database))
        assert error_of(lambda file=file, target=target: target.catalog.restore(file.getvalue())).code == "INTEGRITY"  # type: ignore[misc]
        assert not target.exists("k")


def test_huge_sizes_are_added_exactly(client: Client) -> None:
    uploads = [client.presign_put(f"k{number}", size=2**50).upload_id for number in range(3)]
    for upload in uploads:
        client.abort_upload(upload)
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_transfers SET stored_size = ?", 2**62 + 1))
    waiting = client._engine.db.read(lambda tx: repo.pending_cleanup(tx, "app", 0))
    assert (waiting.rows, waiting.bytes) == (3, 3 * (2**62 + 1))


def test_an_adopted_object_that_is_too_large(open_client: Open, store: Memory) -> None:
    client = open_client(importing(store))
    store.objects["old"] = (b"x", "")
    backend: Any = client._engine.snapshot.backends["mem"]
    backend.head = lambda key, version: Head(2**50 + 1)
    [result] = client.imports.adopt("mem", ["old"])
    assert result.code == "INVALID_ARGUMENT"


HUGE = 2**70


def test_huge_numbers_are_cut_or_refused(open_client: Open, database: Any) -> None:
    """None of them reaches the database, a timer or a driver as it is."""
    stores = {"a": Memory(), "b": Memory()}
    each: Any = {"a": {"mode": "cordoned"}}
    client = open_client(memory_config(stores, database=database))
    client.outbox.enable()
    client.versions.enable()
    generation = client.put("k", b"x", timeout_ms=HUGE).generation
    client.put("k", b"y")
    rules = [LifecycleRule("r", prefix="none", older_than_ms=1)]
    client.lifecycle.start("l", rules)
    bounds: Any = {"max_items": HUGE, "max_bytes": HUGE, "timeout_ms": HUGE}
    assert client.run_maintenance(max_ms=HUGE, max_items=HUGE, max_bytes=HUGE).failed == 0
    client.run_maintenance(max_ms=HUGE, concurrency=1, dry_run=True)
    client.cleanup(max_ms=HUGE, max_items=HUGE)
    [job, *_] = client.jobs.list()
    assert client.lifecycle.start("l", rules).id
    client.jobs.run(client.lifecycle.start("l", rules).id, **bounds)
    client.replicas.repair(max_items=HUGE)
    client.versions.purge(older_than_ms=HUGE, max_items=HUGE)
    client.catalog.verify_restore(max_items=HUGE)
    client.lifecycle.apply(client.lifecycle.plan(rules), max_items=HUGE, max_bytes=HUGE)
    client.reload(memory_config(stores, database=database, each=each))
    assert client.drain.step("a", link_grace_ms=HUGE, **bounds).state in ("done", "pending")
    refused: list[Callable[[], Any]] = [
        lambda: client.retention.set("k", generation, mode="governance", until=HUGE),
        lambda: client.list(limit=HUGE),
        lambda: client.jobs.list(limit=HUGE),
        lambda: client.audit.list(after=HUGE),
        lambda: client.versions.list("k", before_revision=HUGE),
        lambda: client.outbox.claim(lease_ms=HUGE),
        lambda: client.presign_get("k", expires_in=HUGE),
        lambda: client.put("k", b"x", if_revision=HUGE),
    ]
    for call in refused:
        try:
            call()
        except BucketWeaveError as error:
            assert error.code in ("INVALID_ARGUMENT", "CONFLICT", "NOT_FOUND"), error  # noqa: PT017
    assert job.id
    client.put("k", b"z")


# Moving to another database


def held_delete(client: Client) -> tuple[threading.Thread, threading.Event, threading.Event]:
    """A delete that has locked its row and seen no pause, and does not go on before it is let go."""
    guarded, go_on = threading.Event(), threading.Event()
    guard = client._engine.guard_writes

    def slow(tx: Any) -> Any:
        found = guard(tx)
        if threading.current_thread() is thread and not guarded.is_set():
            guarded.set()
            assert go_on.wait(30)
        return found

    client._engine.guard_writes = slow  # type: ignore[method-assign]
    thread = threading.Thread(target=lambda: client.delete("k"))
    thread.start()
    assert guarded.wait(30)
    return thread, guarded, go_on


def test_a_move_waits_for_a_delete_that_has_begun(
    open_client: Open, store: Memory, server: dict[str, Any], tmp_path: Path
) -> None:
    config = memory_config({"mem": store}, database=server)
    old, to = open_client(config), {"path": str(tmp_path / "new.sqlite3")}
    old.put("k", b"x")
    thread, _, go_on = held_delete(old)
    moved = threading.Event()

    def move() -> None:
        old.catalog.transfer_database(to)  # type: ignore[arg-type]
        moved.set()

    mover = threading.Thread(target=move)
    mover.start()
    early = moved.wait(2)
    go_on.set()
    thread.join()
    mover.join()
    assert (early, moved.is_set()) == (False, True)
    assert not open_client({**config, "database": to}).exists("k")


def test_a_move_waits_for_a_writer_that_has_only_looked(
    open_client: Open, store: Memory, server: dict[str, Any], tmp_path: Path
) -> None:
    """It has seen that nothing is paused, and has locked nothing yet."""
    config = memory_config({"mem": store}, database=server)
    old, to = open_client(config), {"path": str(tmp_path / "new.sqlite3")}
    looked, go_on, moved = threading.Event(), threading.Event(), threading.Event()

    def write() -> None:
        def work(tx: Any) -> None:
            old._engine.guard_writes(tx)
            looked.set()
            assert go_on.wait(30)
            repo.set_cursor(tx, "app", "late", "written", 1)

        try:
            old._engine.db.write(work)
        except BucketWeaveError as error:
            refused.append(error.code)

    def move() -> None:
        old.catalog.transfer_database(to)  # type: ignore[arg-type]
        moved.set()

    refused: list[str] = []
    threads = [threading.Thread(target=write), threading.Thread(target=move)]
    threads[0].start()
    assert looked.wait(30)
    threads[1].start()
    early = moved.wait(2)
    go_on.set()
    for thread in threads:
        thread.join()
    assert (early, moved.is_set()) == (False, True)
    new = open_client({**config, "database": to})
    there, here = [client._engine.db.read(lambda tx: repo.get_cursors(tx, [("app", "late")])) for client in (new, old)]
    # MySQL sees a deadlock between the two and lets the writer begin again, which then sees the pause.
    assert there == here == ({} if refused else {("app", "late"): "written"})
    assert refused in ([], ["CATALOG_UNAVAILABLE"])


def test_a_move_that_waited_too_long_lets_writes_go_on(
    open_client: Open, store: Memory, server: dict[str, Any], tmp_path: Path
) -> None:
    old = open_client(memory_config({"mem": store}, database=server))
    old.put("k", b"x")
    thread, _, go_on = held_delete(old)
    try:
        error = error_of(lambda: old.catalog.transfer_database({"path": str(tmp_path / "n.sqlite3")}, wait_ms=300))
    finally:
        go_on.set()
        thread.join()
    assert (error.code, old.exists("k")) == ("IN_PROGRESS", False)
    old.put("k", b"y")


def test_a_rollback_during_the_last_step_wins(
    open_client: Open, store: Memory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, clock: Clock
) -> None:
    config = memory_config({"mem": store}, clock=clock)
    old = open_client({**config, "database": {"path": str(tmp_path / "old.sqlite3")}})
    old.put("k", b"x")
    clock.advance(400_000)
    to: Any = {"path": str(tmp_path / "new.sqlite3")}
    finish = relocation._finish

    def interrupted(*args: Any) -> None:
        finish(*args)
        assert old.catalog.rollback_transfer(to) is None
        old.put("k", b"written after the rollback")

    monkeypatch.setattr(relocation, "_finish", interrupted)
    assert error_of(lambda: old.catalog.transfer_database(to)).code == "CONFLICT"
    monkeypatch.setattr(relocation, "_finish", finish)
    clock.advance(400_000)
    # The first target keeps its rows, and a move only goes to an empty database.
    assert error_of(lambda: old.catalog.transfer_database(to)).code == "CONFLICT"
    to = {"path": str(tmp_path / "newer.sqlite3")}
    old.catalog.transfer_database(to)
    assert open_client({**config, "database": to}).head("k").size == 26


def test_going_back_sees_a_change_of_cursors_only(open_client: Open, store: Memory, tmp_path: Path) -> None:
    clock = Clock()
    config = memory_config({"mem": store}, clock=clock)
    old = open_client({**config, "database": {"path": str(tmp_path / "old.sqlite3")}})
    first = old.put("k", b"1")
    clock.advance(400_000)
    to: Any = {"path": str(tmp_path / "new.sqlite3")}
    old.catalog.transfer_database(to)
    open_client({**config, "database": to}).versions.enable()
    assert old.catalog.rollback_transfer(to) is not None
    old.put("k", b"2")
    assert old.versions.get("k", first.generation).read() == b"1"


def test_a_row_left_for_later_is_not_changed_during_a_pause(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.put("k", b"x")
    store.before = fail("connect", on="delete")
    client.delete("k")
    clock.advance(DAY)
    client.reload(memory_config({"mem": store}, clock=clock, each={"mem": {"mode": "read-only"}}))
    client._engine.db.write(lambda tx: repo.set_cursor(tx, "", "meta:fence", "x", 0))
    before = transfers(client)
    assert error_of(client.cleanup).code == "CATALOG_UNAVAILABLE"
    assert transfers(client) == before


def test_the_clock_of_mysql_does_not_depend_on_the_time_zone() -> None:
    from bucketweave.catalog.dialects import make_dialect, server_connector

    dialect = make_dialect("mysql")
    connection = server_connector(dialect, need("BW_MYSQL_URL"))()
    try:
        with connection.cursor() as cursor:
            # The second 01:30 of the night in which the clocks of New York go back.
            cursor.execute("SET time_zone = 'America/New_York', timestamp = 1793514600")
            cursor.execute(dialect.now_sql)
            assert cursor.fetchone()[0] == 1_793_514_600_000
    finally:
        connection.close()


# An upload that has arrived


def finished_later(open_client: Open, store: Memory, clock: Clock) -> tuple[Client, list[Any]]:
    answers: list[Any] = [RuntimeError("scanner down")]

    def policy(candidate: Any) -> bool:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return bool(answer)

    return open_client(memory_config({"mem": store}, content_policy=policy, clock=clock)), answers


def test_begin_again_finishes_a_session_that_has_arrived(open_client: Open, store: Memory, clock: Clock) -> None:
    client, answers = finished_later(open_client, store, clock)
    session = client.multipart.begin("k", size=4, idempotency_token="t")
    client.multipart.upload_part(session.upload_id, 1, b"body")
    assert error_of(lambda: client.multipart.complete(session.upload_id)).code == "CONTENT_CHECK_FAILED"
    answers.append(True)
    error = error_of(lambda: client.multipart.begin("k", size=4, idempotency_token="t"))
    assert (error.code, error.operation_id) == ("CONFLICT", session.upload_id)
    assert client.get("k").read() == b"body"
    assert transfers(client, "cleanup") == []
    check_books(client)


def test_a_new_ticket_finishes_an_upload_that_has_arrived(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock))
    ticket = client.presign_put("k", size=4, idempotency_token="t", expires_in=3600)
    upload_to(store, ticket.url, b"body")
    crash_at(client, "evidence")
    with pytest.raises(SystemExit):
        client.complete_upload(ticket.upload_id)
    assert error_of(lambda: client.presign_put("k", size=4, idempotency_token="t")).code == "IN_PROGRESS"
    clock.advance(600_000)
    error = error_of(lambda: client.presign_put("k", size=4, idempotency_token="t"))
    assert (error.code, error.operation_id) == ("CONFLICT", ticket.upload_id)
    assert client.get("k").read() == b"body"
    check_books(client)


def test_a_token_is_not_shared_between_callers(client: Client) -> None:
    client.presign_put("k", size=4, idempotency_token="t", caller_scope="ann")
    for scope in ({"caller_scope": "bob"}, {}):
        error = error_of(lambda scope=scope: client.presign_put("k", size=4, idempotency_token="t", **scope))  # type: ignore[misc]
        assert error.code == "IDEMPOTENCY_MISMATCH"


@pytest.mark.parametrize("way", ["complete", "maintenance", "abort"])
def test_the_requests_of_a_dead_completion_count(open_client: Open, store: Memory, clock: Clock, way: str) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock, each={"mem": {"limits": REQUESTS}}))
    ticket = client.presign_put("k", size=4, expires_in=3600)
    session = client.multipart.begin("m", size=4)
    client.multipart.upload_part(session.upload_id, 1, b"body")
    upload_to(store, ticket.url, b"body")
    for complete, upload in (
        (client.complete_upload, ticket.upload_id),
        (client.multipart.complete, session.upload_id),
    ):
        crash_at(client, "uploaded")
        with pytest.raises(SystemExit):
            complete(upload)
    clock.advance(600_000)
    if way == "abort":
        client.abort_upload(ticket.upload_id)
        client.multipart.abort(session.upload_id)
    else:
        if way == "maintenance":
            client.run_maintenance()
        client.complete_upload(ticket.upload_id)
        client.multipart.complete(session.upload_id)
    # The PUT with the ticket was made by somebody else.
    assert usage_rows(client)["mem", "requests", ""][1] >= sum(store.calls.values()) + 1
    check_books(client)


def test_a_session_that_somebody_took_meanwhile(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock))
    session = client.multipart.begin("k", size=4)
    client.multipart.upload_part(session.upload_id, 1, b"body")
    crash_at(client, "listed")
    with pytest.raises(SystemExit):
        client.multipart.complete(session.upload_id)
    clock.advance(600_000)
    with client._engine.operation() as op:
        [seen] = op.db.read(lambda tx: repo.due_transfers(tx, "app", ["issued"], ["multipart"], clock.now, 1))
        client.multipart.complete(session.upload_id)
        multipart.expire(op, seen)
    assert client.get("k").read() == b"body"


# Interrupted at any statement


@pytest.mark.parametrize("how", ["cancelled", "interrupted"])
def test_a_call_that_ends_at_any_statement(open_client: Open, database: Any, clock: Clock, how: str) -> None:
    """As by a framework that cancels the task of a client that has gone, or by Ctrl-C. The next call on the same
    connections works, and nothing stays locked, open or uncounted."""
    from bucketweave.catalog.database import Tx
    from bucketweave.usecases.engine import CANCEL, CancelToken

    store = Memory()
    client = open_client(memory_config({"mem": store}, database=database, clock=clock))
    execute, left = Tx._execute, 0

    def stopping(self: Tx, sql: str, params: Any) -> Any:
        nonlocal left
        result = execute(self, sql, params)
        left -= 1
        if left == 0:
            if how == "interrupted":
                raise KeyboardInterrupt
            CANCEL.get().cancel()  # type: ignore[union-attr]
        return result

    def upload() -> None:
        ticket = client.presign_put("direct", size=4, expires_in=60)
        upload_to(store, ticket.url, b"body")
        client.complete_upload(ticket.upload_id)

    calls: list[Callable[[], Any]] = [
        lambda: client.put("k", b"body"),
        upload,
        lambda: client.copies.move("k", "moved"),
        lambda: client.delete("k"),
        client.run_maintenance,
    ]
    for call in calls:
        for step in range(1, 200):
            client.put("k", b"before")
            left = step
            with pytest.MonkeyPatch.context() as patched:
                patched.setattr(Tx, "_execute", stopping)
                reset = CANCEL.set(CancelToken())
                try:
                    call()
                except (KeyboardInterrupt, BucketWeaveError):
                    pass
                finally:
                    CANCEL.reset(reset)
            if left > 0:
                break
            clock.advance(400_000)
            assert client.put("next", b"x", timeout_ms=10_000).size == 1
        else:
            raise AssertionError("the call never came to its end")
    for _ in range(3):
        clock.advance(2 * DAY)
        client.run_maintenance(max_items=10_000)
    assert transfers(client, "cleanup") == [row for row in transfers(client, "cleanup") if row["state"] == "done"]
    check_books(client)
    check_stores(client, {"mem": store})


@pytest.mark.parametrize("commit", [1, 2, 3, 4])
def test_a_publication_whose_commit_was_not_answered(open_client: Open, database: Any, commit: int) -> None:
    store, events = Memory(), list[Any]()
    client = open_client(memory_config({"mem": store}, database=database, on_event=events.append))
    client.put("k", b"old")
    events.clear()
    db = client._engine.db
    db.dialect = CutOff(db.dialect, commit, True)  # type: ignore[assignment]
    assert client.put("k", b"new").revision == 2
    assert [event.type for event in events if event.type.startswith("object.")] == ["object.replaced"]
    assert [data for data, _ in store.objects.values()] == [b"new"]  # the old bytes are deleted at once, as always
    check_books(client)


def test_every_copy_of_a_write_that_failed_is_counted(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    for name, store in stores.items():
        store.before = fail("invalid", on="put") if name == "a" else fail(*["connect"] * 9, on="delete")
    assert error_of(lambda: client.put("k", iter([b"body"]), size=4)).code == "REPLAY_REQUIRED"
    assert [len(store.objects) for store in stores.values()] == [0, 1]
    assert usage_rows(client)["b", "bytes", ""] == (0, 4)
    check_books(client)


# Reading


def test_a_closed_download_is_not_at_its_end(client: Client) -> None:
    client.put("k", b"x" * 600_000)
    download = client.get("k")
    for _ in download:
        break
    error = error_of(download.read)
    assert (error.code, error.bytes_delivered) == ("PARTIAL_READ", 1 << 18)
    whole = client.get("k")
    whole.read()
    whole.close()
    assert whole.read() == b""


def test_a_cancelled_read_stops_at_once() -> None:
    store = Memory()
    size, reads, closed = 32 << 20, 0, threading.Event()

    class Slow(Answer):
        def read(self, count: int | None = -1, /) -> bytes:
            nonlocal reads
            reads += 1
            time.sleep(0.001)
            return b"" if closed.is_set() else super().read(min(count or 0, 1 << 15))

        def close(self) -> None:
            closed.set()

    async def main() -> None:
        body = bytes(size)
        async with AsyncClient(memory_config({"mem": store})) as client:
            await client.put("k", body)
            assert client._sync is not None
            backend: Any = client._sync._engine.snapshot.backends["mem"]
            asked = 0

            def get(*args: Any) -> Slow:
                nonlocal asked
                asked += 1
                return Slow(body, size, etag(body))

            backend.get = get
            download = await client.get("k")
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(download.read(), 0.02)
            await asyncio.to_thread(closed.wait, 30)
            assert reads < 500  # of 1024
            await download.aclose()
            await asyncio.sleep(0.05)
            assert asked == 1

    asyncio.run(asyncio.wait_for(main(), 60))


@pytest.mark.parametrize("now", [b"hello and more", b"HELLO", b"he"])
def test_an_adopted_object_that_changed_upstream(open_client: Open, store: Memory, now: bytes) -> None:
    client = open_client(importing(store))
    store.objects["old/a"] = (b"hello", "")
    client.imports.adopt("mem", ["old/a"])
    store.objects["old/a"] = (now, "")
    for options in ({}, {"start": 1, "end": 1}):
        assert error_of(lambda options=options: client.get("old/a", **options)).code == "INTEGRITY"  # type: ignore[misc]


def test_a_changed_copy_is_not_read_when_there_is_another(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    client.put("k", b"body")
    [key] = stores["a"].objects
    stores["a"].objects[key] = (b"longer", "")
    assert client.get("k").read() == b"body"


# Bodies that change


def changing(*bodies: bytes) -> tuple[Callable[[], io.BytesIO], list[bytes]]:
    left = list(bodies)
    return lambda: io.BytesIO(left.pop(0) if len(left) > 1 else left[0]), left


@pytest.mark.parametrize("copies", [1, 2])
def test_one_key_never_seals_two_bodies(open_client: Open, copies: int) -> None:
    keys = {"keys": LocalKeys({"k": b"1" * 32}, "k")}
    client, stores = several(open_client, copies=copies, transforms=keys)
    sealed: dict[str, set[bytes]] = {}

    for store in stores.values():

        def answer(operation: str, key: str, store: Memory = store) -> None:
            if operation == "put":
                sealed.setdefault(key, set()).add(store.objects[key][0])
                if len(sealed) == 1:
                    del store.objects[key]
                    raise ProviderFailure("transient")

        store.after = answer
    body, _ = changing(b"one!", b"two!", b"same")
    client.put("k", body, size=4)
    assert len(sealed) == 2
    assert {len(contents) for contents in sealed.values()} == {1}
    assert client.get("k").read() in (b"two!", b"same")
    client.cleanup()
    check_books(client)


def test_copies_of_one_write_are_the_same(open_client: Open) -> None:
    client, stores = several(open_client, copies=2)
    body, _ = changing(b"one!", b"two!", b"same")
    client.put("k", body, size=4)
    client.cleanup()
    assert [[data for data, _ in store.objects.values()] for store in stores.values()] == [[b"same"], [b"same"]]
    assert {check.outcome for check in client.scrub.verify("k")} == {"ok"}
    check_books(client)
    check_stores(client, stores)


def test_a_part_that_the_store_did_not_read_to_the_end(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, capabilities={"etagMd5": False}))
    session = client.multipart.begin("k", size=4)
    backend: Any = client._engine.snapshot.backends["mem"]
    backend.put_part = lambda key, upload, number, body, size: body.read(2) and '"early"'
    body = io.BytesIO(b"body!!")
    error = error_of(lambda: client.multipart.upload_part(session.upload_id, 1, body, size=4))
    assert error.code == "INTEGRITY"


def test_a_late_write_is_expected_after_any_put_without_an_answer(
    open_client: Open, store: Memory, clock: Clock
) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock, content_policy=lambda candidate: False))
    store.before = fail("transient")
    assert error_of(lambda: client.put("k", b"body")).code == "CONTENT_REJECTED"
    assert store.calls["put"] == 2  # the second one, to the same key, was answered
    [left] = transfers(client, "cleanup")
    assert left["final_after"] == clock.now + 3_600_000


# Content policy


def test_adopting_asks_the_content_policy(open_client: Open, store: Memory) -> None:
    seen = []

    def policy(candidate: Any) -> bool:
        seen.append((candidate.key, candidate.open().read()))
        if candidate.key == "old/c":
            raise RuntimeError
        return bool(candidate.key == "old/a")

    client = open_client({**importing(store), "content_policy": policy})
    store.objects |= {f"old/{name}": (name.encode(), "") for name in "abc"}
    results = client.imports.adopt("mem", ["old/a", "old/b", "old/c"], ownership="managed")
    assert [result.code for result in results] == [None, "CONTENT_REJECTED", "CONTENT_CHECK_FAILED"]
    assert seen == [(f"old/{name}", name.encode()) for name in "abc"]
    assert ([item.key for item in client.list().objects], len(store.objects)) == (["old/a"], 3)
    check_books(client)


def test_a_policy_that_hangs_ends_with_the_deadline(open_client: Open, store: Memory) -> None:
    release = threading.Event()
    problems: list[str] = []

    def policy(candidate: Any) -> bool:
        release.wait(30)
        problems.append(error_of(candidate.open).code)
        release.clear()
        return True

    client = open_client(memory_config({"mem": store}, content_policy=policy))
    began = time.monotonic()
    assert error_of(lambda: client.put("k", b"body", timeout_ms=200)).code == "CONTENT_CHECK_FAILED"
    assert time.monotonic() - began < 10
    assert not client.exists("k")
    release.set()
    while release.is_set():
        time.sleep(0.001)
    assert problems == ["TIMEOUT"]


@pytest.mark.parametrize("kind", ["direct", "multipart"])
def test_the_mark_of_a_content_check_is_not_lost(open_client: Open, store: Memory, clock: Clock, kind: str) -> None:
    config: Any = memory_config({"mem": store}, clock=clock)
    checked: Any = {**config, "content_policy": lambda candidate: candidate.open().read() == b"good"}
    client = open_client(checked)
    if kind == "direct":
        ticket = client.presign_put("k", size=4, expires_in=3600)
        upload, complete = ticket.upload_id, client.complete_upload
    else:
        upload, complete = client.multipart.begin("k", size=4).upload_id, client.multipart.complete
    assert error_of(lambda: complete(upload)).code == "NOT_UPLOADED"
    client.reload(config)
    calls = dict(store.calls)
    assert error_of(lambda: complete(upload)).code == "CONTENT_CHECK_FAILED"
    assert (dict(store.calls), client.transfer_status(upload).state) == (calls, "issued")
    client.reload(checked)
    if kind == "direct":
        upload_to(store, ticket.url, b"good")
    else:
        client.multipart.upload_part(upload, 1, b"good")
    # It crashes with its evidence stored, and a maintenance without the policy finds it.
    crash_at(client, "evidence")
    with pytest.raises(SystemExit):
        complete(upload)
    clock.advance(600_000)
    client.reload(config)
    report = client.run_maintenance()
    assert (report.completed, report.failed, report.remaining) == (0, 0, 1)
    assert (client.exists("k"), client.transfer_status(upload).state) == (False, "verifying")
    client.reload(checked)
    clock.advance(600_000)
    assert client.run_maintenance().completed >= 1
    assert client.get("k").read() == b"good"
    client.reload(config)
    assert complete(upload).replayed
    check_books(client)


# Imports


@posix
def test_an_import_passes_names_that_are_no_keys(open_client: Open, prefix: str, tmp_path: Path) -> None:
    folder = tmp_path / "store" / "in"
    folder.mkdir(parents=True)
    for number in range(150):
        (folder / f"a {number}").write_bytes(b"x")
    (folder / "z").write_bytes(b"last")
    client = open_client(memory_config({}, providers=[provider_of("fs", prefix, tmp_path)]))
    job = client.imports.start("fs", prefix="in/")
    assert client.jobs.run(job.id).state == "done"
    assert client.get("in/z").read() == b"last"


@pytest.mark.parametrize("cause", ["deadline", "cancelled"])
def test_an_import_does_not_pass_what_the_deadline_ended(
    open_client: Open, store: Memory, clock: Clock, cause: str
) -> None:
    from bucketweave.usecases.engine import CANCEL, CancelToken

    client = open_client({**importing(store), "clock": clock})
    store.objects |= {f"old/{number}": (b"body", "") for number in range(4)}
    job = client.imports.start("mem", prefix="old/", mode="copy")
    token = CancelToken()

    def late(operation: str, key: str) -> None:
        if operation == "get" and key == "old/1":
            store.before = lambda operation, key: None
            clock.advance(1000) if cause == "deadline" else token.cancel()

    store.before = late
    reset = CANCEL.set(token)
    try:
        found = client.jobs.run(job.id, timeout_ms=1000)
    finally:
        CANCEL.reset(reset)
    assert (found.position, found.done, found.failed) == ("old/0", 1, 0)
    clock.advance(60_000)
    client.run_maintenance()
    found = client.jobs.get(job.id)
    assert (found.state, found.done, found.failed) == ("done", 4, 0)
    check_books(client)


def test_a_moved_prefix_does_not_pass_what_the_deadline_ended(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock))
    for number in range(3):
        client.put(f"in/{number}", b"body")

    def late(operation: str, key: str) -> None:
        if operation == "copy" and store.calls["copy"] == 2:
            clock.advance(5000)
            raise ProviderFailure("connect")

    store.before = late
    job, results = client.copies.move_prefix("in/", "out/", timeout_ms=5000)
    assert (job.state, job.position, [result.outcome for result in results]) == ("pending", "in/0", ["moved"])
    clock.advance(60_000)
    job, _ = client.copies.move_prefix("in/", "out/")
    assert (job.state, job.done, job.failed) == ("done", 3, 0)


def test_copying_is_refused_before_anything_is_read(open_client: Open, store: Memory) -> None:
    config = {**importing(store), "authorizer": lambda request: request.action != "copy-destination"}
    client = open_client(config)
    store.objects["old/a"] = (b"a", "")
    [result] = client.imports.import_copy("mem", ["old/a"], principal="ann")
    assert (result.code, dict(store.calls)) == ("ACCESS_DENIED", {})


# Authorisation and audit


def test_a_new_process_audits_from_its_first_call(open_client: Open, store: Memory, tmp_path: Path) -> None:
    config = memory_config({"mem": store}, database={"path": str(tmp_path / "c.sqlite3")})
    open_client(config).audit.enable()
    client = open_client({**config, "authorizer": lambda request: request.principal == "root"})
    assert error_of(lambda: client.delete("k", principal="ann")).code == "ACCESS_DENIED"
    client = open_client(config)
    assert error_of(lambda: client.admin.create_bucket("mem")).code == "UNSUPPORTED"
    rows = client.audit.list()
    assert {(row.action, row.outcome) for row in rows} >= {("delete", "denied"), ("admin", "failed")}


def test_bulk_calls_ask_for_a_prefix(open_client: Open, store: Memory) -> None:
    asked: list[tuple[str, str | None, str | None]] = []

    def authorizer(request: Any) -> bool:
        asked.append((request.action, request.key, request.prefix))
        return bool(request.action != "write")

    client = open_client({**importing(store), "authorizer": authorizer})
    source = open_client(memory_config({"mem": Memory()}, namespace="source"))
    rules = [LifecycleRule(id="r", prefix="logs/", older_than_ms=1)]
    client.lifecycle.apply(client.lifecycle.plan(rules, principal="ann"), principal="ann")
    assert asked[-2:] == [("maintain", None, None), ("delete", None, "logs/")]
    assert error_of(lambda: client.imports.start("mem", prefix="old/", principal="ann")).code == "ACCESS_DENIED"
    assert asked[-1] == ("write", None, "old/")
    error = error_of(lambda: client.portability.sync_one_way(source, name="s", principal="ann"))
    assert (error.code, asked[-1]) == ("ACCESS_DENIED", ("write", None, ""))


def test_a_retention_that_changed_while_it_was_decided(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(
        memory_config(
            {"mem": store},
            clock=clock,
            authorizer=lambda request: request.principal == "root" or request.action != "bypass-retention",
        )
    )
    generation = client.put("k", b"x", principal="ann").generation
    year = clock.now + 365 * DAY
    activate = client._engine.activate

    def first(*features: str) -> None:
        client._engine.activate = activate  # type: ignore[method-assign]
        client.retention.set("k", generation, mode="governance", until=year, principal="root")

    client._engine.activate = first  # type: ignore[method-assign]
    short: Any = {"mode": "governance", "until": clock.now + 1000, "principal": "ann"}
    assert error_of(lambda: client.retention.set("k", generation, **short)).code == "CONFLICT"
    [version] = client.versions.list("k", principal="ann")
    assert version.retain_until == year


def test_a_first_hold_does_not_turn_versioning_off(open_client: Open, store: Memory, database: Any) -> None:
    client = open_client(memory_config({"mem": store}, database=database))
    generation = client.put("k", b"x").generation
    client.migrate("versions")
    guard = client._engine.guard_writes
    enabling = threading.Thread(target=lambda: client.versions.enable())

    def between(tx: Any) -> Any:
        found = guard(tx)
        if threading.current_thread() is threading.main_thread() and not enabling.ident:
            enabling.start()
            enabling.join(0.5)  # where it is not kept waiting, it is done now
        return found

    client._engine.guard_writes = between  # type: ignore[method-assign]
    client.retention.set_legal_hold("k", generation, True)
    enabling.join()
    client._engine.guard_writes = guard  # type: ignore[method-assign]
    assert query(client, "SELECT value FROM bucketweave_cursors WHERE name = 'meta:versions'") == [("enabled",)]


# Stores


def test_a_signature_of_azure_is_not_logged(prefix: str, caplog: pytest.LogCaptureFixture) -> None:
    backend = backend_of(azure_provider(prefix))
    with caplog.at_level(logging.DEBUG):
        stored = backend.put(f"{prefix}/a b", b"body", 4, "text/plain", None)
        backend.copy(f"{prefix}/a b", f"{prefix}/c", stored.etag, "text/plain")
        assert backend.get(f"{prefix}/c", 1, 2, None).read() == b"od"
        assert len(backend.list(f"{prefix}/", "", 10).items) == 2
        for key in ("a b", "c"):
            backend.delete(f"{prefix}/{key}", None)
    assert "a%20b" in caplog.text
    assert "sig=" not in caplog.text


@posix
def test_a_directory_that_is_not_mounted_says_nothing(open_client: Open, prefix: str, tmp_path: Path) -> None:
    client = open_client(memory_config({}, providers=[provider_of("fs", prefix, tmp_path)]))
    client.put("k", b"body")
    root = tmp_path / "store"
    root.rename(tmp_path / "away")
    backend: Any = client._engine.snapshot.backends["fs"]
    for call in (
        lambda: backend.head("a/k", None),
        lambda: backend.get("a/k", 0, None, None),
        lambda: backend.delete("a/k", None),
        lambda: backend.list("", "", 10),
    ):
        assert failure_of(call).failure_class == "connect"
    assert error_of(lambda: client.put("other", b"on the wrong disk")).code == "PROVIDER_UNAVAILABLE"
    assert not root.exists()
    assert client.delete("k").physical == "pending"
    # Of the write that failed nothing is given free either, before somebody could look.
    assert usage_rows(client)["fs", "bytes", ""] == (0, 4 + 17)
    (tmp_path / "away").rename(root)
    client.run_maintenance()
    client.cleanup()
    assert client.put("other", b"x").size == 1


@posix
@pytest.mark.parametrize("features", [(), ("versions",), ("replicas",)])
def test_a_directory_that_was_restored_from_a_backup(
    open_client: Open, prefix: str, tmp_path: Path, features: tuple[str, ...]
) -> None:
    client = open_client(memory_config({}, providers=[provider_of("fs", prefix, tmp_path)]))
    if features:
        client.migrate(features[0])
        client._engine.activate(*features)
    if "versions" in features:
        client.versions.enable()
        client.put("good", b"first")
    before = client.put("good", b"body")
    client.put("bad", b"body")
    root = tmp_path / "store"
    shutil.copytree(root, tmp_path / "backup")
    shutil.rmtree(root)
    (tmp_path / "backup").rename(root)
    bad = root / prefix / "g" / client.head("bad").generation
    bad.write_bytes(b"bodx")
    for key in ("good", "bad"):
        assert error_of(lambda key=key: client.get(key).read()).code == "INTEGRITY"  # type: ignore[misc]
    assert [check.outcome for check in client.scrub.verify("good")] == ["ok"]
    assert [check.outcome for check in client.scrub.verify("bad")] == ["quarantined"]
    assert client.get("good").read() == b"body"
    assert client.get("good", start=1, end=2).read() == b"od"
    after = client.head("good", verify=True)
    assert (after.revision, after.etag != before.etag) == (before.revision, True)
    assert error_of(lambda: client.get("bad").read()).code == "INTEGRITY"
    if "versions" in features:
        old = client.versions.list("good")[-1].generation
        assert error_of(lambda: client.versions.get("good", old).read()).code == "INTEGRITY"
        client.scrub.run()
        assert client.versions.get("good", old).read() == b"first"
    check_books(client)


def test_a_copied_bucket_has_other_versions(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, capabilities={"versionedBucket": True}))
    backend: Any = client._engine.snapshot.backends["mem"]
    client.put("k", b"body")
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_routes SET provider_version = 'old'"))
    head, get = backend.head, backend.get

    def answer(call: Any) -> Any:
        def asked(key: str, *rest: Any) -> Any:
            if rest[-1] not in (None, "new"):
                if call is head:
                    return None
                raise ProviderFailure("missing", status=404)
            found = call(key, *rest)
            return replace(found, version="new") if call is head else found

        return asked

    backend.head, backend.get = answer(head), answer(get)
    assert error_of(lambda: client.get("k").read()).code == "ROUTE_UNAVAILABLE"
    assert [check.outcome for check in client.scrub.verify("k")] == ["ok"]
    assert query(client, "SELECT provider_version, revision FROM bucketweave_routes") == [("new", 1)]
    assert client.get("k").read() == b"body"


@posix
def test_a_leftover_of_a_killed_write(prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of("fs", prefix, tmp_path))
    backend.put("other", b"x", 1, "", None)
    leftover = tmp_path / "store" / _temporary("k")
    leftover.write_bytes(b"half")
    assert failure_of(lambda: backend.put("k", b"body", 4, "", None)).failure_class == "connect"
    assert leftover.read_bytes() == b"half"
    os.utime(leftover, (time.time() - 3700,) * 2)
    backend.put("k", b"body", 4, "", None)
    assert (backend.head("k", None).size, leftover.exists()) == (4, False)


@pytest.mark.parametrize("kind", ["gcs", "A"])
def test_an_empty_page_is_not_the_end(kind: str, prefix: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    backend = backend_of(provider_of(kind, prefix, tmp_path))
    asked: list[Any] = []

    def google(method: str, path: str, query: Any) -> Any:
        asked.append(query.get("pageToken"))
        last = {"items": [{"name": "k", "size": "1", "generation": "7"}]}
        return SimpleNamespace(json=lambda: last if len(asked) == 3 else {"nextPageToken": f"t{len(asked)}"})

    def amazon(**query: Any) -> Any:
        asked.append(query.get("ContinuationToken"))
        if len(asked) == 3:
            return {"Contents": [{"Key": "k", "Size": 1}], "IsTruncated": False}
        return {"IsTruncated": True, "NextContinuationToken": f"t{len(asked)}"}

    if kind == "gcs":
        monkeypatch.setattr(backend, "_send", google)
    else:
        monkeypatch.setattr(backend, "_client", lambda: SimpleNamespace(list_objects_v2=amazon))
    page = backend.list("", "", 10)
    assert ([item.key for item in page.items], page.more, asked) == (["k"], False, [None, "t1", "t2"])


def test_a_backend_that_gives_an_empty_page(open_client: Open, store: Memory) -> None:
    client = open_client(importing(store))
    backend: Any = client._engine.snapshot.backends["mem"]
    backend.list = lambda prefix, after, limit: ListedPage((), True)
    assert error_of(lambda: client.imports.scan("mem")).code == "PROVIDER_UNAVAILABLE"


@posix
def test_deleting_a_key_removes_what_a_killed_write_left(prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of("fs", prefix, tmp_path))
    left: list[Path] = []

    class Killed:
        def read(self, size: int = -1, /) -> bytes:
            for file in (tmp_path / "store").rglob(".bw-tmp-*"):
                left.append(file)
                (tmp_path / "kept").hardlink_to(file)
            raise RuntimeError

    with pytest.raises(RuntimeError):
        backend.put(f"{prefix}/g/k", Killed(), 5, "a/b", None)
    [name] = left
    (tmp_path / "kept").rename(name)  # as if the process had died before it could tidy up
    assert name.parent == tmp_path / "store"
    backend.delete(f"{prefix}/g/k", None)
    assert not name.exists()


@pytest.mark.parametrize("kind", ["A", "B", "C"])
def test_without_the_bucket_nothing_is_deleted(kind: str, prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of(kind, prefix, tmp_path, bucket="bw-py-missing"))
    assert failure_of(lambda: backend.delete("k", None)).upstream_code == "NoSuchBucket"
    failure_of(lambda: backend.versions("k"))
    if kind != "C":  # MinIO looks for the upload first and says NoSuchUpload
        assert failure_of(lambda: backend.stored_parts("k", "x")).upstream_code == "NoSuchBucket"
        assert failure_of(lambda: backend.abort_upload("k", "x")).upstream_code == "NoSuchBucket"


def test_without_the_bucket_of_google_nothing_is_deleted(
    prefix: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The emulator does not tell a missing bucket from a missing object, so the answer is made here."""
    backend = backend_of(provider_of("gcs", prefix, tmp_path))
    text = b'{"error": {"code": 404, "message": "The specified bucket does not exist."}}'
    answer = SimpleNamespace(status=404, data=text, headers={}, close=lambda: None)
    monkeypatch.setattr(backend._http, "send", lambda *args: answer)
    assert failure_of(lambda: backend.delete("k", None)).upstream_code == "NoSuchBucket"
    assert failure_of(lambda: backend.head("k", None)).upstream_code == "NoSuchBucket"


def test_a_part_is_not_signed_where_no_upload_is(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, capabilities={"presignPut": False}))
    upload = client.multipart.begin("k", size=4).upload_id
    error = error_of(lambda: client.multipart.sign_part(upload, 1))
    assert (error.code, error.detail) == ("UNSUPPORTED", "the provider has no presignPut: use upload_part")
    client.multipart.upload_part(upload, 1, b"body")
    assert client.multipart.complete(upload).size == 4


def test_a_cleanup_without_the_bucket_stays_open(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}))
    client.put("k", b"body")
    store.before = fail(ProviderFailure("missing", status=404, upstream_code="NoSuchBucket"), on="delete")
    assert client.delete("k").physical == "pending"
    check_books(client)


@pytest.mark.parametrize("kind", ["azblob", "gcs", "A", "B", "C", pytest.param("fs", marks=posix)])
def test_a_download_says_what_it_is_part_of(kind: str, prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of(kind, prefix, tmp_path))
    backend.put(f"{prefix}/k", b"0123456789", 10, "text/plain", None)
    known = backend.head(f"{prefix}/k", None).etag
    try:
        for first, last in ((0, None), (2, 3), (9, None)):
            stream = backend.get(f"{prefix}/k", first, last, None)
            stream.read()
            stream.close()
            assert (stream.total, stream.etag) == (10, known)
    finally:
        backend.delete(f"{prefix}/k", None)


def test_an_adopted_object_that_grew_on_a_real_store(open_client: Open, prefix: str) -> None:
    client = open_client(memory_config({}, providers=[s3_provider("C", f"{prefix}m")]))
    backend: Any = client._engine.snapshot.backends["c"]
    backend.put(f"{prefix}/old", b"hello", 5, "text/plain", None)
    try:
        client.imports.adopt("c", {f"{prefix}/old": "k"})
        assert client.get("k").read() == b"hello"
        backend.put(f"{prefix}/old", b"hello, longer now", 17, "text/plain", None)
        assert error_of(lambda: client.get("k")).code == "INTEGRITY"
    finally:
        backend.delete(f"{prefix}/old", None)


# Limits, events and reports


@pytest.mark.parametrize("most", [3, 100])
def test_a_quota_refusal_lasts_until_the_window_of_a_limit_that_is_reached(
    open_client: Open, store: Memory, clock: Clock, most: int
) -> None:
    events: list[Any] = []
    limits = [{"metric": "requests", "window": "day", "max": most}]
    each = {"mem": {"limits": limits}}
    client = open_client(memory_config({"mem": store}, clock=clock, each=each, on_event=events.append))
    store.before = fail("quota")
    assert error_of(lambda: client.put("k", b"x")).code == "PROVIDER_QUOTA"
    until = client.health()[0].suspended_until
    midnight = (clock.now // DAY + 1) * DAY
    assert until == (midnight if most == 3 else clock.now + 3_600_000)
    [event] = [event for event in events if event.type == "quota.exhausted"]
    assert (event.outcome, event.code) == ("requests" if most == 3 else "unknown", "PROVIDER_QUOTA")


def test_the_outcome_of_every_event(open_client: Open, store: Memory) -> None:
    events: list[Any] = []
    limits = [{"metric": "bytes", "window": "none", "max": 10, "warn_percent": 50}]
    client = open_client(
        memory_config(
            {"mem": store},
            each={"mem": {"limits": limits}},
            on_event=events.append,
            content_policy=lambda candidate: candidate.key != "bad",
        )
    )
    client._engine.sleep = lambda seconds: None
    client.put("k", b"123456")
    assert error_of(lambda: client.put("large", b"1234567")).code == "NO_ELIGIBLE_PROVIDER"
    assert error_of(lambda: client.put("bad", b"1")).code == "CONTENT_REJECTED"
    store.before = fail(*["connect"] * 3, on="get")
    assert error_of(lambda: client.get("k")).code == "PROVIDER_UNAVAILABLE"
    outcomes = {(event.type, event.outcome) for event in events}
    assert outcomes == {
        ("object.created", "ok"),
        ("provider.attempt", "ok"),
        ("provider.attempt", "failed"),
        ("provider.opened", "read"),
        ("quota.warning", "bytes"),
        ("quota.exhausted", "bytes"),
        ("content.quarantined", "failed"),
    }


def test_a_probe_is_counted(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, each={"mem": {"limits": REQUESTS}}))
    client.health(probe=True)
    assert usage_rows(client)["mem", "requests", ""] == (0, 1)


@pytest.mark.skipif(not Path("/proc/self/mountinfo").exists(), reason="only Linux tells what is mounted")
def test_a_database_file_on_a_network_is_refused(
    open_client: Open, store: Memory, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from bucketweave.catalog import filesystems

    kinds = ["nfs4", "tmpfs", "ext4"]
    monkeypatch.setattr(filesystems, "file_system_of", lambda mounts, path: kinds[0])
    config = memory_config({"mem": store}, database={"path": str(tmp_path / "c.sqlite3")})
    error = error_of(lambda: open_client(config))
    assert (error.code, (error.detail or "").partition(":")[0]) == ("INVALID_CONFIG", "database.path")
    kinds.pop(0)
    client = open_client(config)
    assert client.inspect().warnings == ("EPHEMERAL_STORAGE",)
    kinds.pop(0)
    assert client.inspect().warnings == ()


def test_a_page_of_prefixes_reads_few_rows() -> None:
    keys = [f"{folder:03}/{number:03}" for folder in range(200) for number in range(20)]
    read = 0

    def fetch(low: str, inclusive: bool, count: int) -> list[str]:
        nonlocal read
        found = [key for key in keys if key >= low and (inclusive or key > low)][:count]
        read += len(found)
        return found

    page = collect_page(fetch, lambda key: key, "", "/", 200, "")
    assert (len(page.prefixes), page.after) == (200, None)
    assert read < 3000


@pytest.mark.parametrize("code", ["SQLITE_BUSY", "SQLITE_IOERR_RDLOCK", "SQLITE_IOERR_DELETE_NOENT"])
def test_another_process_closes_the_file_while_this_one_opens_it(code: str) -> None:
    answers: list[Any] = [getattr(sqlite3, code), None]

    def execute(sql: str) -> Any:
        number = answers.pop(0)
        if number is not None:
            error = sqlite3.OperationalError()
            error.sqlite_errorcode = number
            raise error
        return SimpleNamespace(fetchone=lambda: ("wal",))

    _enable_wal(SimpleNamespace(execute=execute))  # type: ignore[arg-type]
    assert answers == []


def test_a_chunk_size_that_nobody_writes(open_client: Open, store: Memory) -> None:
    keys = LocalKeys({"k": b"1" * 32}, "k")
    config: Any = memory_config({"mem": store}, transforms={"keys": keys})
    too_large = {**config, "transforms": {"keys": keys, "chunk_bytes": 2**24 + 1}}
    assert error_of(lambda: open_client(too_large)).code == "INVALID_CONFIG"
    client = open_client(config)
    client.put("k", b"body")
    change = "UPDATE bucketweave_routes SET transform = REPLACE(transform, '\"1048576\"', '\"1073741824\"')"
    client._engine.db.write(lambda tx: tx.run(change))
    assert error_of(lambda: client.get("k").read()).code == "INTEGRITY"


def test_what_a_delete_leaves(open_client: Open, database: Any) -> None:
    events: list[Any] = []
    client = open_client(memory_config({"mem": Memory()}, database=database, on_event=events.append))
    client.put("k", b"body", content_type="text/plain")
    client.delete("k")
    assert next(event.bytes for event in events if event.type == "object.deleted") == 4
    [cleanup] = transfers(client, "cleanup")
    assert (cleanup["content_type"], cleanup["policy_revision"] != "") == ("", True)
    assert query(client, "SELECT policy_revision, content_type FROM bucketweave_routes") == [("", "")]
    assert client.delete("never").to_dict() == {"key": "never", "deleted": False, "revision": "0", "physical": "none"}


def test_the_audit_of_an_old_version_has_the_revision_of_the_key(client: Client) -> None:
    client.audit.enable()
    client.versions.enable()
    old = client.put("k", b"1").generation
    client.put("k", b"2")
    client.put("k", b"3")
    client.retention.set_legal_hold("k", old, True)
    client.retention.set_legal_hold("k", old, False)
    client.versions.delete("k", old)
    rows = client.audit.list()[-3:]
    assert [(row.action, row.revision, row.details) for row in rows] == [
        ("write", 3, {"legalHold": True}),
        ("bypass-retention", 3, {"legalHold": False}),
        ("permanent-delete", 3, {}),
    ]


def test_keys_are_not_pickled() -> None:
    with pytest.raises(TypeError, match="secrets"):
        pickle.dumps(LocalKeys({"k": b"1" * 32}, "k"))


def test_a_tombstone_stays_while_its_bytes_wait(open_client: Open, store: Memory, clock: Clock) -> None:
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.put("k", b"x")
    store.before = fail(*["connect"] * 100, on="delete")
    client.delete("k")
    for _ in range(3):
        clock.advance(20 * DAY)
        client.run_maintenance()
    assert client.locate("k").state == "deleted"
    store.before = lambda operation, key: None
    clock.advance(DAY)
    client.run_maintenance()
    clock.advance(8 * DAY)
    client.run_maintenance()
    client.run_maintenance()
    assert error_of(lambda: client.locate("k")).code == "NOT_FOUND"
