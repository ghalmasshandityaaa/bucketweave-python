"""Backup, restore, recovery and moving the catalog to another database."""

import io
import json
import os
import stat
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from support import Clock, Memory, check_books, memory_config, query, server_databases, transfers, usage_rows

from bucketweave import BucketWeaveError, Client, open_recovery
from bucketweave.adapters.crypto import LocalKeys
from bucketweave.catalog import dump
from bucketweave.catalog.database import Tx
from bucketweave.domain.snapshot import row_line
from bucketweave.ports import ProviderFailure

Open = Callable[..., Client]
KINDS = ["sqlite", "postgres", "mysql"]


class Stop(BaseException):
    pass


def code_of(call: Callable[[], Any]) -> str:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    return caught.value.code


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def new_database(tmp_path: Path) -> Iterator[Callable[[str], dict[str, Any]]]:
    made = []

    def make(kind: str) -> dict[str, Any]:
        if kind == "sqlite":
            return {"path": str(tmp_path / f"db{len(list(tmp_path.iterdir()))}" / "routes.sqlite3")}
        source = server_databases(kind)
        made.append(source)
        return {"url": next(source)}

    yield make
    for source in made:
        next(source, None)


def dumped(client: Client, leave_out: tuple[str, ...] = ("usage", "cursors")) -> list[bytes]:
    applied = dict.fromkeys(client.inspect().migrations)

    def work(tx: Tx) -> list[bytes]:
        found = []
        for table in dump.present(applied):
            if table.name not in leave_out:
                found += [row_line(table.name, row) for row in dump.rows(tx, table, None)]
        return found

    return client._engine.db.read(work)


def assert_moved(source: Client, target: Client, change: str) -> None:
    """The same rows, and one more in the audit of the target."""
    rows = dumped(target)
    assert rows[:-1] == dumped(source)
    last = target.audit.list()[-1]
    assert (last.action, last.details) == ("admin", {"change": change})
    assert target.audit.verify_chain().valid


def fill(client: Client) -> None:
    client.outbox.enable()
    client.audit.enable()
    for number in range(4):
        client.put(f"ä/{number}", b"x" * number, metadata={"n": str(number)}, tags={"t": "é"})
    client.put("ä/1", b"again")
    client.delete("ä/2")
    [event, *_] = client.outbox.claim()
    client.outbox.ack(event.id, event.fence)


@pytest.mark.parametrize("encrypted", [False, True])
@pytest.mark.parametrize("whole", [False, True])
def test_a_backup_restores(
    open_client: Open, new_database: Any, database: Any, clock: Clock, whole: bool, encrypted: bool
) -> None:
    store = Memory()
    config = memory_config({"mem": store}, clock=clock)
    source = open_client({**config, "database": database})
    fill(source)
    ticket = source.presign_put("up", size=3)
    keys = LocalKeys({"k": bytes(32)}, "k") if encrypted else None
    out = io.BytesIO()
    report = source.catalog.backup(out, keys=keys, whole_database=whole)
    assert (report.size, report.namespace) == (len(out.getvalue()), None if whole else "app")
    assert (b"bw1/g/" in out.getvalue()) != encrypted
    assert "usage" in report.tables or not whole

    kind = "sqlite" if "url" in database else "postgres"
    target = open_client({**config, "database": new_database(kind)})
    if encrypted:
        assert code_of(lambda: target.catalog.restore(out.getvalue())) == "KEY_UNAVAILABLE"
    restored = target.catalog.restore(out.getvalue(), keys=keys)
    assert (restored.rows, restored.deletions_paused) == (report.rows, True)
    assert target.get("ä/1").read() == b"again"
    assert [item.key for item in target.list().objects] == ["ä/0", "ä/1", "ä/3"]
    assert target.head("ä/3") == source.head("ä/3")
    assert target.inspect().features == source.inspect().features
    # The chain goes on with the restore. That of the source has the backup, which is not in the file.
    [restored_row, saved] = [client.audit.list()[-1] for client in (target, source)]
    assert (restored_row.seq, restored_row.details) == (saved.seq, {"change": "restore"})
    assert (saved.action, saved.details) == (("admin", {"change": "backup"}) if whole else ("export", {}))
    assert target.audit.verify_chain().valid
    used = {key: value for key, value in usage_rows(source).items() if value != (0, 0)}
    assert {key: value for key, value in usage_rows(target).items() if value != (0, 0)} == used
    check_books(target)
    store.objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (b"abc", "application/octet-stream")
    target.complete_upload(ticket.upload_id)
    assert target.get("up").read() == b"abc"
    assert target.put("new", b"1").revision == 1


def test_nothing_is_deleted_before_the_restore_is_verified(open_client: Open, tmp_path: Path, clock: Clock) -> None:
    stores = {"a": Memory(), "b": Memory()}
    config = memory_config(stores, clock=clock)
    source = open_client(config)
    kept = source.put("kept", b"kept")
    source.put("lost", b"lost")
    source.put("changed", b"changed")
    path = tmp_path / "snapshot"
    source.catalog.backup(path)
    if os.name == "posix":
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert os.listdir(tmp_path) == ["snapshot"]

    target = open_client(config)
    target.catalog.restore(path)
    objects = stores["a"].objects
    del objects[f"bw1/g/{source.head('lost').generation}"]
    objects[f"bw1/g/{source.head('changed').generation}"] = (b"other", "")
    assert target.delete("kept").physical == "pending"
    clock.advance(3_600_000)
    target.run_maintenance()
    assert f"bw1/g/{kept.generation}" in objects

    def down(operation: str, key: str) -> None:
        raise ConnectionError

    stores["a"].before = down
    report = target.catalog.verify_restore()
    assert (report.unreachable, report.deletions_resumed) == (2, False)
    clock.advance(60_000)
    stores["a"].before = lambda operation, key: None
    report = target.catalog.verify_restore()
    assert (report.recoverable, report.missing, report.mismatched, report.deletions_resumed) == (0, 1, 1, True)
    assert {(entry.key, entry.problem) for entry in report.problems} == {("lost", "missing"), ("changed", "mismatched")}
    clock.advance(3_600_000)
    target.run_maintenance()
    assert f"bw1/g/{kept.generation}" not in objects


def test_a_verification_goes_on_where_it_stopped(open_client: Open, new_database: Any, database: Any) -> None:
    store, clock = Memory(), Clock()
    config = memory_config({"mem": store}, clock=clock)
    source = open_client({**config, "database": database})
    source.versions.enable()
    for number in range(5):
        for _ in range(3):
            source.put(f"k{number}", b"x")
    out = io.BytesIO()
    source.catalog.backup(out)
    target = open_client({**config, "database": new_database("sqlite")})
    target.catalog.restore(out.getvalue())

    def walk(**options: Any) -> list[Any]:
        reports = [target.catalog.verify_restore(max_items=4, **options)]
        while reports[-1].cursor is not None:
            assert not reports[-1].deletions_resumed
            assert target.delete("k0").physical in ("retained", "none")
            reports.append(target.catalog.verify_restore(max_items=4, cursor=reports[-1].cursor, **options))
        return reports

    def down_once(operation: str, key: str) -> None:
        store.before = lambda operation, key: None
        raise ProviderFailure("auth", status=403)

    store.before = down_once
    reports = walk()
    # What could not be asked at the beginning is not forgotten at the end.
    assert (sum(report.unreachable for report in reports), reports[-1].deletions_resumed) == (1, False)
    reports = walk()
    assert (sum(report.recoverable for report in reports), reports[-1].deletions_resumed) == (15, True)
    assert len(reports) > 4
    for cursor in (
        "",
        "{}",
        "[]",
        '{"after":["x"],"table":"routes","unreached":false}',
        '{"after":[],"table":"usage"}',
    ):
        assert code_of(lambda cursor=cursor: target.catalog.verify_restore(cursor=cursor)) == "INVALID_CURSOR"  # type: ignore[misc]


def test_a_verification_without_enough_time(open_client: Open, client: Client, store: Memory, clock: Clock) -> None:
    for number in range(6):
        client.put(f"k{number}", b"x")
    out = io.BytesIO()
    client.catalog.backup(out)
    target = open_client(memory_config({"mem": store}, clock=clock))
    target.catalog.restore(out.getvalue())
    store.before = lambda operation, key: clock.advance(100)
    assert code_of(lambda: target.catalog.verify_restore(timeout_ms=300)) == "TIMEOUT"
    report = target.catalog.verify_restore(timeout_ms=900, max_items=3)
    assert (report.recoverable, report.cursor is None) == (3, False)
    calls = store.calls["head"]
    report = target.catalog.verify_restore(accept_loss=True)
    assert (report.deletions_resumed, report.cursor, store.calls["head"]) == (True, None, calls)


def test_accepting_the_loss(open_client: Open, client: Client, store: Memory) -> None:
    client.put("k", b"x")
    out = io.BytesIO()
    client.catalog.backup(out)
    target = open_client(memory_config({"mem": store}))
    assert not target.catalog.restore(out.getvalue(), accept_loss=True).deletions_paused
    assert target.delete("k").physical == "deleted"


def test_what_a_restore_refuses(open_client: Open, client: Client, store: Memory) -> None:
    client.put("k", b"x")
    out = io.BytesIO()
    client.catalog.backup(out)
    data = out.getvalue()
    assert code_of(lambda: client.catalog.restore(data)) == "CONFLICT"
    fresh = open_client(memory_config({"mem": store}))
    before = dumped(fresh, ())
    assert code_of(lambda: fresh.catalog.restore(data[:-20])) == "INTEGRITY"
    assert code_of(lambda: fresh.catalog.restore(data.replace(b'"size":"1"', b'"size":"2"'))) == "INTEGRITY"
    assert code_of(lambda: fresh.catalog.restore(b"")) == "INTEGRITY"
    other = open_client(memory_config({"mem": store}, namespace="other"))
    assert code_of(lambda: other.catalog.restore(data)) == "CONFLICT"
    moved = open_client(memory_config({"mem": store}, each={"mem": {"bucket": "elsewhere"}}))
    assert code_of(lambda: moved.catalog.restore(data)) == "CONFIG_CONFLICT"
    assert query(moved, "SELECT COUNT(*) FROM bucketweave_routes") == [(0,)]
    assert dumped(fresh, ()) == before


def test_operations_that_were_under_way_become_recoverable(open_client: Open, client: Client, store: Memory) -> None:
    class Crash(BaseException):
        pass

    def crash(name: str) -> None:
        if name == "uploaded":
            raise Crash

    client._engine.checkpoint = crash
    with pytest.raises(Crash):
        client.put("k", b"x", idempotency_token="t")
    out = io.BytesIO()
    client.catalog.backup(out)
    target = open_client(memory_config({"mem": store}))
    target.catalog.restore(out.getvalue(), accept_loss=True)
    [row] = transfers(target, "put")
    assert (row["state"], row["lease_owner"], row["lease_until"], row["fence"]) == ("transmitting", None, 0, 1)
    assert target.run_maintenance().completed >= 1
    target.put("k", b"x", idempotency_token="t")
    assert target.get("k").read() == b"x"
    check_books(target)


@pytest.mark.parametrize("whole", [False, True])
def test_a_ticket_that_was_being_completed_gets_a_new_final_key(
    open_client: Open, store: Memory, clock: Clock, whole: bool
) -> None:
    config = memory_config({"mem": store}, clock=clock)
    client = open_client(config)
    ticket = client.presign_put("up", size=3)
    store.objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (b"abc", "application/octet-stream")

    def crash(name: str) -> None:
        if name == "uploaded":
            raise Stop

    client._engine.checkpoint = crash
    with pytest.raises(Stop):
        client.complete_upload(ticket.upload_id)
    [before] = transfers(client, "direct")
    assert before["lease_until"] > 0
    out = io.BytesIO()
    client.catalog.backup(out, whole_database=whole)

    target = open_client(config)
    target.catalog.restore(out.getvalue(), accept_loss=True)
    [row] = transfers(target, "direct")
    assert (row["state"], row["lease_owner"], row["lease_until"]) == ("issued", None, 0)
    assert row["physical_key"] == f"bw1/g/{row['generation']}" != before["physical_key"]
    [old] = transfers(target, "cleanup")
    assert (old["physical_key"], old["charges"], old["state"]) == (before["physical_key"], "[]", "pending")
    receipt = target.complete_upload(ticket.upload_id)
    assert receipt.generation == row["generation"]
    clock.advance(3_600_000)
    target.run_maintenance()
    assert before["physical_key"] not in store.objects
    assert target.get("up").read() == b"abc"
    check_books(target)


def test_reading_without_the_database(client: Client, store: Memory, clock: Clock, tmp_path: Path) -> None:
    client.put("a/1", b"one")
    out = io.BytesIO()
    client.catalog.backup(out)
    config = memory_config({"mem": store}, database={"path": str(tmp_path / "never" / "x")})
    with open_recovery(config, out.getvalue()) as reader:
        folder = Path(reader._folder.name)
        assert reader.get("a/1").read() == b"one"
        assert reader.head("a/1").size == 3
        assert [item.key for item in reader.list(prefix="a/").objects] == ["a/1"]
        assert not hasattr(reader, "put")
        assert folder.is_dir()
    assert not folder.exists()
    assert not (tmp_path / "never").exists()
    asked: list[Any] = []

    def authorizer(request: Any) -> bool:
        asked.append((request.principal, request.action, request.key))
        return bool(request.principal == "ann")

    with open_recovery({**config, "authorizer": authorizer}, out.getvalue()) as reader:
        assert asked == []
        assert reader.get("a/1", principal="ann").read() == b"one"
        assert code_of(lambda: reader.head("a/1", principal="bob")) == "ACCESS_DENIED"
        assert code_of(lambda: reader.head("a/1")) == "ACCESS_DENIED"
    assert asked == [("ann", "read", "a/1"), ("bob", "read", "a/1")]
    late = {**config, "clock": lambda: reader.created_at + 5001}
    assert code_of(lambda: open_recovery(late, out.getvalue(), max_age_ms=5000)) == "CONFLICT"
    open_recovery(late, out.getvalue(), max_age_ms=5001).close()


# Moving


@pytest.fixture(params=[("sqlite", "postgres"), ("postgres", "mysql"), ("mysql", "sqlite")], ids="-".join)
def pair(request: pytest.FixtureRequest, new_database: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    source, target = request.param
    return new_database(source), new_database(target)


def test_moving_to_another_database_and_back(open_client: Open, pair: Any, clock: Clock) -> None:
    store = Memory()
    config = memory_config({"mem": store}, clock=clock)
    old = open_client({**config, "database": pair[0]})
    other = open_client({**config, "namespace": "other", "database": pair[0]})
    fill(old)
    other.put("k", b"other")
    clock.advance(60_000)
    report = old.catalog.transfer_database(pair[1])
    assert (report.tables["routes"], report.resumed) == (5, False)
    for client in (old, other):
        assert code_of(lambda client=client: client.put("k", b"x")) == "CATALOG_UNAVAILABLE"  # type: ignore[misc]
        assert code_of(lambda client=client: client.delete("k")) == "CATALOG_UNAVAILABLE"  # type: ignore[misc]
    assert old.get("ä/1").read() == b"again"
    new = open_client({**config, "database": pair[1]})
    assert_moved(old, new, "transfer-database")
    assert usage_rows(new) == usage_rows(old)
    assert code_of(lambda: old.catalog.transfer_database(pair[1])) == "CONFLICT"

    # Nothing was written there: the old one goes on.
    assert old.catalog.rollback_transfer(pair[1]) is None
    old.put("after", b"1")
    assert code_of(lambda: new.put("x", b"x")) == "CATALOG_UNAVAILABLE"
    assert code_of(lambda: old.catalog.rollback_transfer(pair[1])) == "CONFLICT"


def test_going_back_brings_what_was_written_since(open_client: Open, pair: Any, clock: Clock) -> None:
    config = memory_config({"mem": Memory()}, clock=clock)
    old = open_client({**config, "database": pair[0]})
    fill(old)
    clock.advance(60_000)
    old.catalog.transfer_database(pair[1])
    new = open_client({**config, "database": pair[1]})
    new.put("since", b"since")
    new.delete("ä/0")
    report = old.catalog.rollback_transfer(pair[1])
    assert report is not None
    assert report.tables["routes"] == 5
    assert [item.key for item in old.list().objects] == ["since", "ä/1", "ä/3"]
    assert_moved(new, old, "rollback-transfer")
    old.put("more", b"1")
    assert old.audit.verify_chain().valid
    check_books(old)
    assert code_of(lambda: new.put("x", b"x")) == "CATALOG_UNAVAILABLE"


@pytest.mark.parametrize("where", ["copied routes", "copied transfers", "copied audit"])
def test_an_interrupted_move_goes_on(
    open_client: Open, new_database: Any, clock: Clock, where: str, monkeypatch: Any
) -> None:
    monkeypatch.setattr(dump, "PAGE", 2)
    config = memory_config({"mem": Memory()}, clock=clock)
    old = open_client({**config, "database": new_database("sqlite")})
    fill(old)
    clock.advance(60_000)
    to = new_database("sqlite")

    def stop(name: str) -> None:
        if name == where:
            raise Stop

    old._engine.checkpoint = stop
    with pytest.raises(Stop):
        old.catalog.transfer_database(to)
    old._engine.checkpoint = lambda name: None
    assert code_of(lambda: old.put("k", b"x")) == "CATALOG_UNAVAILABLE"
    assert old.catalog.transfer_database(to).resumed
    new = open_client({**config, "database": to})
    assert_moved(old, new, "transfer-database")
    new.put("k", b"x")
    check_books(new)


def test_giving_up_an_interrupted_move(open_client: Open, new_database: Any, clock: Clock) -> None:
    config = memory_config({"mem": Memory()}, clock=clock)
    old = open_client({**config, "database": new_database("sqlite")})
    fill(old)
    clock.advance(60_000)
    to = new_database("sqlite")

    def stop(name: str) -> None:
        raise Stop

    old._engine.checkpoint = stop
    with pytest.raises(Stop):
        old.catalog.transfer_database(to)
    old._engine.checkpoint = lambda name: None
    assert old.catalog.rollback_transfer(to) is None
    old.put("k", b"x")
    assert old.catalog.transfer_database(to).resumed is False
    assert_moved(old, open_client({**config, "database": to}), "transfer-database")


def test_a_move_waits_for_leases_and_gives_up(open_client: Open, new_database: Any, clock: Clock) -> None:
    config = memory_config({"mem": Memory()}, clock=clock)
    old = open_client({**config, "database": new_database("sqlite")})
    fill(old)
    old.outbox.claim(lease_ms=1000)
    old._engine.sleep = lambda seconds: clock.advance(int(seconds * 1000))
    to = new_database("sqlite")
    assert code_of(lambda: old.catalog.transfer_database(to, wait_ms=500)) == "IN_PROGRESS"
    old.put("k", b"x")  # writes go on
    clock.advance(60_000)
    old.outbox.claim(lease_ms=1000)
    assert old.catalog.transfer_database(to, wait_ms=60_000).rows > 0


def test_a_move_refuses_a_database_in_use(open_client: Open, new_database: Any, clock: Clock) -> None:
    config = memory_config({"mem": Memory()}, clock=clock)
    old, used = new_database("sqlite"), new_database("sqlite")
    source, target = open_client({**config, "database": old}), open_client({**config, "database": used})
    source.put("k", b"x")
    target.put("mine", b"x")
    clock.advance(400_000)
    assert code_of(lambda: source.catalog.transfer_database(used)) == "CONFLICT"
    source.put("k", b"y")
    assert target.exists("mine")


def test_the_rows_of_a_snapshot_are_those_of_the_tables(client: Client) -> None:
    """Every column of `tables.json` is in the file, and every table has its place in it."""
    contract = Path(__file__).parents[1] / "contract" / "v1" / "schema" / "tables.json"
    names = {entry["name"].removeprefix("bucketweave_") for entry in json.loads(contract.read_text())["tables"]}
    assert set(dump.tables()) == names
    client.put("k", b"x")
    [row] = client._engine.db.read(lambda tx: list(dump.rows(tx, dump.tables()["routes"], "app")))
    assert row["logical_key"] == "k"


def test_reads_do_not_change_a_paused_database(
    open_client: Open, database: Any, new_database: Any, clock: Clock
) -> None:
    limits = [{"metric": "requests", "window": "month", "max": 1000}]
    config = memory_config({"mem": Memory()}, clock=clock, each={"mem": {"limits": limits}})
    old = open_client({**config, "database": database})
    old.put("k", b"x")
    old.get("k").read()
    counted = usage_rows(old)
    old.get("k").read()
    assert usage_rows(old) != counted
    counted = usage_rows(old)
    clock.advance(400_000)
    old.catalog.transfer_database(new_database("sqlite"))
    assert old.get("k").read() == b"x"
    assert usage_rows(old) == counted
