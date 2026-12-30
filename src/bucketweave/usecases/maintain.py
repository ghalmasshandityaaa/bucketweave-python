"""Maintenance: what crashed or lost its answer, tickets nobody used, bytes to delete, old rows (SPEC section 15)."""

import threading
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor

from .. import _contract
from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.journal import prune_outbox
from ..catalog.repository import Transfer
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import MaintenanceReport
from ..domain.states import TERMINAL
from ..domain.windows import DAY_MS, window_at
from . import jobs, multipart
from .direct import end_ticket
from .engine import CANCEL, Operation, Sent, new_id
from .publish import CHECK_DUE, finish, take_evidence
from .remove import Swept, sweep
from .transfers import DEAD_COMPLETION, KEEP_TERMINAL_MS, TICKET_GRACE_MS, give_new_final_key
from .write import abandon_expired

UNFINISHED = ("reserved", "transmitting", "uncertain", "verifying", "issued", "retryable")
MOST_ITEMS = 2**31
KINDS = ("put", "direct", "multipart", "copy")
"""Transfers that this build can finish. Rows of other kinds are left to a build that knows them."""


class _Run:
    def __init__(self, op: Operation, max_ms: int, max_items: int, max_bytes: int | None, concurrency: int) -> None:
        self.op = op
        self.until = op.engine.tick() + max_ms
        self.items = min(max_items, MOST_ITEMS)
        self.bytes = max_bytes
        self.concurrency = concurrency
        self.examined = self.completed = self.failed = self.freed = self.taken_bytes = 0
        self.truncated = False
        self.left = 0
        """Rows that only a client with a content policy may finish."""
        self._lock = threading.Lock()

    def room(self) -> int:
        full = self.bytes is not None and self.taken_bytes >= self.bytes
        if self.op.stopped or self.op.engine.tick() >= self.until or full:
            return 0
        return max(0, self.items - self.examined)

    def count(self, outcome: Swept, freed: int) -> None:
        with self._lock:
            self.completed += outcome.done
            self.failed += outcome.failed
            self.freed += freed if outcome.done else 0


def run_maintenance(
    op: Operation,
    *,
    max_ms: int = 10_000,
    max_items: int = 100,
    max_bytes: int | None = None,
    concurrency: int = 4,
    dry_run: bool = False,
    only_cleanup: bool = False,
) -> MaintenanceReport:
    for name, value in (("max_ms", max_ms), ("max_items", max_items), ("concurrency", concurrency)):
        if type(value) is not int or value < 1:
            raise invalid_argument(name, "must be an integer from 1")
    if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 1):
        raise invalid_argument("max_bytes", "must be an integer from 1")
    op.authorize("maintain")
    op.engine.measure_clock()
    op.trusted, op.origin = True, "maintenance"
    run = _Run(op, max_ms, max_items, max_bytes, concurrency)
    if dry_run:
        return _look(run, only_cleanup)
    if not only_cleanup:
        op.db.read(op.engine.guard_writes)
        _in_turn(run, ("reserved", "transmitting", "uncertain", "verifying"), KINDS, lambda row: _recover(op, row))
        _in_turn(run, ("issued",), ("direct", "multipart"), lambda row: _expire(op, row))
        _in_turn(run, ("retryable",), KINDS, lambda row: _give_up(op, row))
    _sweep_due(run)
    if not only_cleanup:
        if "jobs" in op.engine.seen:
            _run_jobs(run, ["repair"])
            _run_jobs(run, [kind for kind in jobs.HANDLERS if kind != "repair"])
        if run.room():
            _prune(run)
    report = _report(run, only_cleanup)
    op.emit("maintenance.completed", outcome="ok", bytes=report.bytes_freed)
    return report


def _due(run: _Run, states: Sequence[str], kinds: Sequence[str], limit: int) -> list[Transfer]:
    op = run.op
    return op.db.read(lambda tx: repo.due_transfers(tx, op.namespace, states, kinds, op.now(), limit))


def _in_turn(run: _Run, states: Sequence[str], kinds: Sequence[str], handle: Callable[[Transfer], None]) -> None:
    seen: set[str] = set()
    while room := run.room():
        rows = [row for row in _due(run, states, kinds, min(room, 50)) if row.id not in seen]
        if not rows:
            return
        for row in rows:
            seen.add(row.id)
            if not run.room():
                run.truncated = True
                return
            run.examined += 1
            run.op.owner = new_id()  # every lease has an owner of its own
            try:
                handle(row)
            except BucketWeaveError as error:
                if error.code == "CATALOG_UNAVAILABLE":
                    raise
                if error.code == CHECK_DUE and run.op.config.content_policy is None:
                    run.left += 1
                else:
                    run.count(Swept(failed=error.code not in ("IN_PROGRESS", "CONFLICT")), 0)
            else:
                run.count(Swept(done=True), 0)
    run.truncated = True


def _recover(op: Operation, row: Transfer) -> None:
    """An expired lease. Stored evidence is published; without it the attempt is given up."""
    if row.state != "verifying":
        if row.kind == "multipart":
            multipart.abort_unknown(op, row)
        abandon_expired(op, row)
        return
    try:
        finish(op, take_evidence(op, row), None, recovery=True)
    finally:
        op.record_all_sent()


def _expire(op: Operation, row: Transfer) -> None:
    if row.kind == "multipart":
        multipart.expire(op, row)
        return

    def work(tx: Tx) -> None:
        now = op.now()
        repo.lock_gates(tx, {charge.scope for charge in row.charge_rows}, now)
        op.engine.guard_writes(tx)
        assert row.expires_at is not None
        ends = row.expires_at + TICKET_GRACE_MS
        if now >= ends:
            end_ticket(op, tx, row, now, "expired", "EXPIRED")
        else:
            # A `complete_upload` that crashed. The ticket is still good, but not the key it may have copied to.
            free = {"fence": row.fence + 1, "lease_owner": None, "lease_until": 0, "next_at": ends}
            give_new_final_key(op, tx, row, now, Sent(DEAD_COMPLETION.copy()), **free)

    _write(op, work)


def _give_up(op: Operation, row: Transfer) -> None:
    """A call with a token that nobody repeated for a day."""
    _write(
        op,
        lambda tx: repo.move(
            tx,
            row,
            op.now(),
            state="aborted",
            next_at=op.now() + KEEP_TERMINAL_MS,
            last_error=row.last_error or "TIMEOUT",
        ),
    )


def _write(op: Operation, work: Callable[[Tx], object]) -> None:
    def guarded(tx: Tx) -> None:
        op.engine.guard_writes(tx)
        work(tx)

    try:
        op.db.write(guarded)
    except repo.Moved:
        return  # someone else took it


def _sweep_due(run: _Run) -> None:
    seen: set[str] = set()
    with ThreadPoolExecutor(run.concurrency, thread_name_prefix="bucketweave-maintenance") as pool:
        while room := run.room():
            rows = [row for row in _due(run, ("pending",), ("cleanup",), min(room, 50)) if row.id not in seen]
            if not rows:
                return
            chosen = []
            for row in rows:
                if run.bytes is not None and run.taken_bytes + row.stored_size > run.bytes and run.taken_bytes:
                    run.truncated = True
                    break
                run.taken_bytes += row.stored_size
                chosen.append(row)
            seen.update(row.id for row in chosen)
            run.examined += len(chosen)
            list(pool.map(lambda row: _sweep_one(run, row), chosen))
            if len(chosen) < len(rows):
                return
    run.truncated = True


def _sweep_one(run: _Run, row: Transfer) -> None:
    if run.op.stopped or run.op.engine.tick() >= run.until:
        with run._lock:
            run.examined -= 1
            run.truncated = True
        return
    # Its own operation, because the counters of one are not for several threads.
    parent = run.op
    CANCEL.set(parent.cancel)
    with parent.engine.operation(timeout_ms=max(1, parent.remaining())) as op:
        _adopt(op, parent)
        run.count(sweep(op, row), row.stored_size if row.charges != repo.NO_CHARGES else 0)


def _adopt(op: Operation, parent: Operation) -> None:
    op.snapshot, op.config = parent.snapshot, parent.config
    op.trusted, op.origin = parent.trusted, parent.origin


def _run_jobs(run: _Run, kinds: Sequence[str]) -> None:
    parent, seen = run.op, set[str]()
    while room := run.room():
        found = parent.db.read(lambda tx: ext.due_jobs(tx, parent.namespace, kinds, parent.now(), 50))
        due = [job for job in found if job.id not in seen]
        if not due:
            return
        for job in due:
            seen.add(job.id)
            room = run.room()
            if not room:
                break
            left = run.until - parent.engine.tick()
            with parent.engine.operation(timeout_ms=max(1, parent.remaining())) as op:
                _adopt(op, parent)
                most = None if run.bytes is None else run.bytes - run.taken_bytes
                try:
                    turn = jobs.run(op, job, max_items=room, max_bytes=most, max_ms=left)
                except BucketWeaveError as error:
                    if error.code not in ("IN_PROGRESS", "CONFLICT", "NOT_FOUND"):
                        raise
                    continue
            before, after = job.counters, turn.job.counters
            did = {name: after[name] - before.get(name, 0) for name in after}
            run.examined += max(1, did["done"] + did["failed"] + did["skipped"])
            run.completed += did["done"]
            run.failed += did["failed"] + (turn.job.attempt > 0)
            run.taken_bytes += did["bytes"]
    run.truncated = True


def _prune(run: _Run) -> None:
    op = run.op
    now = op.now()
    keep = _contract.providers()["defaults"]
    before = now - int(keep["retention"]["tombstoneDays"]) * DAY_MS
    oldest = window_at("day", now - int(keep["usageRetentionDays"]) * DAY_MS).id.removeprefix("d:")
    _write(op, lambda tx: repo.prune_transfers(tx, op.namespace, now, run.items, TERMINAL))
    versioned = "versions" in op.engine.seen
    _write(op, lambda tx: repo.prune_tombstones(tx, op.namespace, before, run.items, TERMINAL, versioned))
    _write(op, lambda tx: repo.prune_usage(tx, oldest))
    if "parts" in op.engine.seen:
        _write(op, ext.prune_parts)
    if "jobs" in op.engine.seen:
        _write(op, lambda tx: ext.prune_jobs(tx, op.namespace, now))
    if "outbox" in op.engine.seen:
        _write(op, lambda tx: prune_outbox(tx, op.namespace, now))


def _look(run: _Run, only_cleanup: bool) -> MaintenanceReport:
    """`dry_run`: what a run would look at."""
    groups: list[tuple[Sequence[str], Sequence[str]]] = [(("pending",), ("cleanup",))]
    if not only_cleanup:
        groups.append((UNFINISHED, KINDS))
    for states, kinds in groups:
        run.examined += len(_due(run, states, kinds, max(1, run.room()))) if run.room() else 0
    return _report(run, only_cleanup)


def _report(run: _Run, only_cleanup: bool) -> MaintenanceReport:
    op = run.op
    states = () if only_cleanup else UNFINISHED

    def count(tx: Tx) -> tuple[repo.PendingWork, int]:
        now = op.now()
        others = repo.count_due(tx, op.namespace, states, KINDS, now) if states else 0
        if states and "jobs" in op.engine.seen:
            others += ext.count_due_jobs(tx, op.namespace, list(jobs.HANDLERS), now)
        return repo.pending_cleanup(tx, op.namespace, now), others

    pending, others = op.db.read(count)
    remaining = pending.due + others + run.left
    return MaintenanceReport(
        examined=run.examined,
        completed=run.completed,
        failed=run.failed,
        remaining=remaining,
        bytes_freed=run.freed,
        due_later=pending.rows - pending.due,
        truncated=run.truncated and remaining > 0,
        next_due_at=pending.next_due,
    )
