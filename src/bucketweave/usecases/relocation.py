"""Moving the whole catalog to another database, and back (EXTENSIONS section 9)."""

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import replace
from typing import Any, TypeVar

from ..catalog import dump, migrate
from ..catalog import repository as repo
from ..catalog.database import Database, Tx
from ..catalog.dump import Table
from ..catalog.journal import audit_rows
from ..domain import snapshot
from ..domain.config import parse_config
from ..domain.errors import BucketWeaveError
from ..domain.ids import canonical_json
from ..domain.model import TransferReport
from . import journal
from .engine import Operation, new_id

FENCE, CUTOVER, POSITION = ((repo.SHARED, name) for name in ("meta:fence", "meta:cutover", "meta:copy"))
T = TypeVar("T")
ROUNDS = 3
POLL_MS = 250
MOVED = "transfer-database"
NO_ROWS: Mapping[str, Mapping[str, Any]] = {}


def _marks(db: Database) -> dict[tuple[str, str], str]:
    return db.read(lambda tx: repo.get_cursors(tx, [FENCE, CUTOVER, POSITION]) if migrate.applied(tx) else {})


def transfer(op: Operation, to: Mapping[str, Any], *, wait_ms: int) -> TransferReport:
    op.authorize("admin")
    return _with(op, to, lambda target: _transfer(op, op.db, target, wait_ms))


def rollback(op: Operation, to: Mapping[str, Any], *, wait_ms: int) -> TransferReport | None:
    """None: nothing was written to the new database, so the old one goes on as it is."""
    op.authorize("admin")
    return _with(op, to, lambda target: _rollback(op, op.db, target, wait_ms))


def _with(op: Operation, to: Mapping[str, Any], work: Callable[[Database], T]) -> T:
    # A configuration of nothing but this field, for the checks of the field.
    given = {"namespace": "x", "providers": [{"id": "x", "mode": "disabled"}], "database": to}
    where = parse_config(given).database
    if not where:
        raise BucketWeaveError("INVALID_ARGUMENT", "to: takes one of path, url and handle")
    target = op.engine._open_database(replace(op.config, database=where))
    try:
        return work(target)
    finally:
        target.pool.close()


# There


def _transfer(op: Operation, source: Database, target: Database, wait_ms: int) -> TransferReport:
    applied = source.read(migrate.applied)
    migrate.migrate(target, sorted(applied), op.now())
    tables = source.read(lambda tx: dump.present(applied))
    here, there = _marks(source), _marks(target)
    if CUTOVER in here:
        raise BucketWeaveError("CONFLICT", "this database was moved already")
    token = here.get(FENCE)
    if CUTOVER in there:
        if token is None or there[CUTOVER] != token:
            raise BucketWeaveError("CONFLICT", "the target was the target of another move")
        _cut_over(op, source, target, token)  # only this was missing
        return TransferReport(0, {}, True)
    if FENCE in there:
        raise BucketWeaveError("CONFLICT", "the target is itself being moved")
    resumed = token is not None and POSITION in there
    if not resumed:
        if POSITION in there:  # left by a move that was given up
            _wipe(target, tables)
        elif not all(target.read(lambda tx, table=table: _unused(tx, table)) for table in tables):  # type: ignore[misc]
            raise BucketWeaveError("CONFLICT", "the target is not empty")
    if token is None:
        token = new_id()
        _set(op, source, FENCE, token)
    try:
        _drain_writers(op, source, wait_ms)
        if not resumed:
            _wipe(target, tables)
        counts = _copy(op, source, target, tables)
        _settle_differences(op, source, target, tables)
    except BucketWeaveError as error:
        # A database that is away, or a deadline, leaves a move that goes on with the next call.
        if error.code not in ("CATALOG_UNAVAILABLE", "TIMEOUT"):
            _remove(source, FENCE)
        raise
    _finish(op, target, token)
    _cut_over(op, source, target, token)
    return TransferReport(sum(counts.values()), counts, resumed)


def _cut_over(op: Operation, source: Database, target: Database, token: str) -> None:
    """The last step, unless a rollback has given the move up meanwhile and lets the source write again."""

    def work(tx: Tx) -> bool:
        if repo.get_cursors(tx, [FENCE], lock=True).get(FENCE) != token:
            return False
        repo.set_cursor(tx, *CUTOVER, token, op.now())
        return True

    if not source.write(work):
        _remove(target, CUTOVER)
        raise BucketWeaveError("CONFLICT", "the move was given up meanwhile")


def _unused(tx: Tx, table: Table) -> bool:
    """Whether it has only what opening a client leaves behind."""
    if table.name == "cursors":
        return all(
            row["name"].startswith(("meta:target:", "meta:group:", "meta:scope:", repo.PLACE))
            for row in dump.rows(tx, table, None)
        )
    if table.name == "usage":
        return all(row["reserved"] == row["committed"] == 0 for row in dump.rows(tx, table, None))
    return dump.is_empty(tx, table, None)


def _set(op: Operation, db: Database, cursor: tuple[str, str], value: str) -> None:
    db.write(lambda tx: repo.set_cursor(tx, *cursor, value, op.now()))


def _remove(db: Database, *cursors: tuple[str, str]) -> None:
    def work(tx: Tx) -> None:
        for cursor in cursors:
            dump.remove_cursor(tx, *cursor)

    db.write(work)


def _wipe(target: Database, tables: list[Table]) -> None:
    def work(tx: Tx) -> None:
        for table in tables:
            dump.clear(tx, table)
        dump.remove_cursor(tx, *POSITION)

    target.write(work)


def _drain_writers(op: Operation, db: Database, wait_ms: int) -> None:
    """Wait for whoever began before the pause: first for open transactions, which may not have seen it, then for
    leases."""
    present = db.read(lambda tx: dump.present(migrate.applied(tx)))
    until = op.engine.tick() + wait_ms
    for barrier in db.dialect.writer_barriers([table.stored for table in present]):
        while (busy := _passed(db, barrier)) is not None:
            if op.stopped or op.engine.tick() >= until:
                raise BucketWeaveError(
                    "IN_PROGRESS", "a transaction is still open: writes go on, try again later", native=busy
                )
            op.pause(POLL_MS)
    tables = [table for table in present if "lease_until" in table.columns]

    def leased(tx: Tx) -> bool:
        return any(tx.rows(f"SELECT 1 FROM {table.stored} WHERE lease_until > ? LIMIT 1", op.now()) for table in tables)

    while db.read(leased):
        if op.stopped or op.engine.tick() >= until:
            raise BucketWeaveError("IN_PROGRESS", "an operation still holds a lease: writes go on, try again later")
        op.pause(POLL_MS)


def _passed(db: Database, barrier: Callable[[Tx], None]) -> BaseException | None:
    """None, or why it has to be tried again."""
    try:
        db.write(barrier)
    except BucketWeaveError as error:
        native = error.native_error()
        if not isinstance(native, db.dialect.errors) or db.dialect.trouble(native) != "busy":
            raise
        return native
    return None


def _copy(op: Operation, source: Database, target: Database, tables: list[Table]) -> dict[str, int]:
    mark = _marks(target).get(POSITION)
    begun = json.loads(mark) if mark else None
    names = [table.name for table in tables]
    counts = {}
    for table in tables[names.index(begun["table"]) if begun else 0 :]:
        after = dump.typed_position(table, begun["after"]) if begun and table.name == begun["table"] else None
        counts[table.name] = _copy_table(op, source, target, table, after)
    return counts


def _copy_table(op: Operation, source: Database, target: Database, table: Table, after: list[Any] | None) -> int:
    count = 0
    while True:
        if op.stopped:
            raise BucketWeaveError("TIMEOUT")
        rows = source.read(lambda tx, after=after: dump.page(tx, table, after, None))  # type: ignore[misc]
        if not rows and after is not None:
            return count
        after = dump.position(table, rows[-1]) if rows else []
        place = canonical_json({"after": [str(value) for value in after], "table": table.name})

        def work(tx: Tx, rows: list[dict[str, Any]] = rows, place: str = place) -> None:
            for row in rows:
                if not dump.add(tx, table, row):
                    raise BucketWeaveError("CONFLICT", f"a row of {table.name} exists in the target already")
            repo.set_cursor(tx, *POSITION, place, op.now())

        def landed(tx: Tx, _: object, place: str = place) -> bool:
            return repo.get_cursors(tx, [POSITION]).get(POSITION) == place

        target.write(work, landed=landed)
        count += len(rows)
        op.engine.checkpoint(f"copied {table.name}")
        if not rows:
            return count


def _digest(op: Operation, db: Database, table: Table, ignored: Mapping[str, Mapping[str, Any]]) -> tuple[int, str]:
    skipped = ignored.get(table.name)

    def work(tx: Tx) -> tuple[int, str]:
        digest, count = hashlib.sha256(), 0
        for row in dump.rows(tx, table, None):
            if skipped is not None and skipped.items() <= row.items():
                continue
            digest.update(snapshot.row_line(table.name, row))
            count += 1
        return count, digest.hexdigest()

    if op.stopped:
        raise BucketWeaveError("TIMEOUT")
    return db.read_all(work)


def _same(
    op: Operation, one: Database, other: Database, table: Table, ignored: Mapping[str, Mapping[str, Any]] = NO_ROWS
) -> bool:
    return _digest(op, one, table, ignored) == _digest(op, other, table, ignored)


def _own_rows(op: Operation, source: Database, target: Database) -> Mapping[str, Mapping[str, Any]]:
    """What the move itself has written to the audit of the target: its row, and the end of the chain."""
    end = (op.namespace, journal.AUDIT_CURSOR)

    def end_of(db: Database) -> str:
        return db.read(lambda tx: repo.get_cursors(tx, [end])).get(end) or "0:"

    last = int(end_of(target).partition(":")[0])
    rows = target.read(lambda tx: audit_rows(tx, op.namespace, last - 1, 1)) if last else []
    if not rows or f"{last - 1}:{rows[0].prev_hash}" != end_of(source) or rows[0].details != _details(MOVED):
        return NO_ROWS
    return {
        "audit": {"namespace": op.namespace, "seq": last},
        "cursors": {"namespace": op.namespace, "name": journal.AUDIT_CURSOR},
    }


def _settle_differences(op: Operation, source: Database, target: Database, tables: list[Table]) -> None:
    """Compare every table, and copy one again that a straggler has changed since."""
    for _ in range(ROUNDS):
        different = [table for table in tables if not _same(op, source, target, table)]
        if not different:
            return
        for table in different:
            target.write(lambda tx, table=table: dump.clear(tx, table))  # type: ignore[misc]
            _copy_table(op, source, target, table, None)
    raise BucketWeaveError("INTEGRITY", "the copy differs from the source: writes go on there")


def _details(what: str) -> str:
    return canonical_json({"change": what})


def _record(op: Operation, tx: Tx, what: str) -> None:
    """In the audit of the database that is used from now on."""
    journal.record(op, tx, op.now(), op.engine.look(tx), event=None, action="admin", details={"change": what})


def _finish(op: Operation, target: Database, token: str) -> None:
    def work(tx: Tx) -> None:
        dump.remove_cursor(tx, *POSITION)
        repo.set_cursor(tx, *CUTOVER, token, op.now())
        _record(op, tx, MOVED)

    target.write(work)


# And back


def _give_up(tx: Tx) -> bool:
    repo.get_cursors(tx, [FENCE], lock=True)
    if CUTOVER in repo.get_cursors(tx, [CUTOVER]):
        return False
    dump.remove_cursor(tx, *FENCE)
    return True


def _rollback(op: Operation, source: Database, target: Database, wait_ms: int) -> TransferReport | None:
    here, there = _marks(source), _marks(target)
    if FENCE in here and CUTOVER not in here:
        # The move never came to its end, so nobody can have used the target.
        if not source.write(_give_up):
            raise BucketWeaveError("CONFLICT", "the move came to its end just now: try again")
        if there.get(CUTOVER) == here[FENCE]:
            _remove(target, CUTOVER)
        return None
    if FENCE not in here or CUTOVER not in there:
        raise BucketWeaveError("CONFLICT", "nothing was moved from here to there")
    if there[CUTOVER] != here[FENCE]:
        raise BucketWeaveError("CONFLICT", "the target belongs to another move")
    token = here[FENCE]
    tables = target.read(lambda tx: dump.present(migrate.applied(tx)))
    if FENCE not in there:
        _set(op, target, FENCE, token)
    try:
        _drain_writers(op, target, wait_ms)
    except BucketWeaveError:
        _remove(target, FENCE)
        raise
    migrate.migrate(source, sorted(target.read(migrate.applied)), op.now())
    report = None
    # Every table, because turning versions on, for example, changes only cursors.
    ignored = _own_rows(op, source, target)
    if POSITION in here or not all(_same(op, source, target, table, ignored) for table in tables):
        if POSITION not in here:
            _wipe(source, tables)
        counts = _copy(op, target, source, tables)
        _settle_differences(op, target, source, tables)
        report = TransferReport(sum(counts.values()), counts, POSITION in here)

    def work(tx: Tx) -> None:
        for cursor in (FENCE, CUTOVER, POSITION):
            dump.remove_cursor(tx, *cursor)
        _record(op, tx, "rollback-transfer")

    source.write(work)
    return report
