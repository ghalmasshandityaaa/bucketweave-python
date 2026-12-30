"""Work that is done in steps and survives a crash (EXTENSIONS section 6).

A job is a row with a position. Whoever takes its lease does the next steps, and writes the position after each.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from importlib import import_module
from typing import Any

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Job
from ..catalog.repository import Moved
from ..domain import ids
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.jobs import GIVE_UP_AFTER
from ..domain.model import JobInfo
from ..domain.states import cleanup_delay
from .engine import Operation, new_id
from .transfers import KEEP_TERMINAL_MS

LEASE_MS = 60_000
NO_PROGRESS = {"bytes": 0, "done": 0, "failed": 0, "skipped": 0}


@dataclass(frozen=True, slots=True)
class Step:
    """What one step did. The position goes with it, so nothing that was counted is done again."""

    position: str | None = None
    done: int = 0
    failed: int = 0
    skipped: int = 0
    bytes: int = 0
    finished: bool = False
    wait_ms: int = 0
    """Nothing more can be done before this time has passed."""


@dataclass(slots=True)
class Turn:
    """A leased job, and what its holder may still do."""

    op: Operation
    job: Job
    items: int
    bytes: int | None
    until: int
    results: list[Any] = field(default_factory=list)
    """Outcomes per item, for a caller that runs the job itself."""

    @property
    def over(self) -> bool:
        op = self.op
        return self.items <= 0 or (self.bytes is not None and self.bytes <= 0) or op.stopped or self._late

    @property
    def _late(self) -> bool:
        return self.op.engine.tick() >= self.until

    def beat(self) -> None:
        """Keep the lease while one item takes long. Raises Moved when it is lost."""
        op, job, now = self.op, self.job, self.op.now()
        if job.lease_until - now > LEASE_MS // 2:
            return
        self.job = op.db.write(lambda tx: ext.move_job(tx, job, op.now(), lease_until=op.now() + LEASE_MS))


Handler = Callable[[Turn], Step]
"""Does the next step from `turn.job.position`, at most `turn.items` items. It may be called again for the same
position after a crash. A BucketWeaveError is a failed step."""

HANDLERS: Mapping[str, str] = {
    "repair": "replicas:repair_step",
    "backfill": "replicas:backfill_step",
    "scrub": "scrub:scrub_step",
    "move-prefix": "copying:move_prefix_step",
    "drain": "drain:drain_step",
    "lifecycle": "lifecycle:lifecycle_step",
    "import": "imports:import_step",
}
"""Kinds that maintenance runs, and where their step is. `sync` is not here: its source comes with every call."""


def handler_of(kind: str) -> Handler:
    module, _, name = HANDLERS[kind].partition(":")
    handler: Handler = getattr(import_module(f".{module}", __package__), name)
    return handler


# Adding


def add(
    op: Operation,
    tx: Tx,
    kind: str,
    dedupe_key: str,
    params: Mapping[str, Any],
    *,
    logical_key: str | None = None,
    generation: str | None = None,
    provider: Provider | None = None,
    next_at: int | None = None,
) -> Job:
    """Store a job, in the transaction that makes it necessary. An open one with the same key is returned instead.

    The feature `jobs` has to be active.
    """
    now = op.now()
    job = Job(
        id=new_id(),
        namespace=op.namespace,
        kind=kind,
        state="pending",
        dedupe_key=dedupe_key,
        logical_key=logical_key,
        generation=generation,
        provider_id=provider.id if provider else None,
        target_fp=provider.fp if provider else None,
        params=ids.canonical_json(dict(params)),
        position=None,
        progress=_progress(NO_PROGRESS),
        attempt=0,
        lease_owner=None,
        lease_until=0,
        fence=0,
        next_at=now if next_at is None else next_at,
        last_error=None,
        created_at=now,
        updated_at=now,
    )
    if repo.insert(tx, job):
        return job
    found = ext.find_job(tx, op.namespace, dedupe_key, lock=True)
    if found is None:
        raise Moved  # it ended between the two statements
    if found.state == "failed":
        return ext.change(tx, found, now, state="pending", attempt=0, next_at=now, last_error=None)
    return found


def start(op: Operation, kind: str, dedupe_key: str, params: Mapping[str, Any], **about: Any) -> Job:
    """`add` in a transaction of its own."""
    op.engine.activate("jobs")

    def work(tx: Tx) -> Job:
        op.engine.guard_writes(tx)
        job = add(op, tx, kind, dedupe_key, params, **about)
        if job.parameters != dict(params):
            raise BucketWeaveError(
                "CONFLICT", "a job for this with other options is not finished: cancel it first", operation_id=job.id
            )
        return job

    try:
        return op.db.write(work)
    except Moved:
        pass
    raise BucketWeaveError("CONFLICT", "the job ended just now")


def interrupted(op: Operation, error: BucketWeaveError) -> bool:
    """The deadline, a cancellation or the database ended the item, not the item itself. The step raises this error,
    so that the position stays in front of the item."""
    return op.stopped or error.code in ("CATALOG_UNAVAILABLE", "CLOSED", "TIMEOUT")


def _progress(counters: Mapping[str, int]) -> str:
    return ids.canonical_json({name: str(counters.get(name, 0)) for name in NO_PROGRESS})


# Running


def run(
    op: Operation,
    job: Job,
    *,
    handler: Handler | None = None,
    max_items: int = 100,
    max_bytes: int | None = None,
    max_ms: int = 10_000,
    max_steps: int | None = None,
) -> Turn:
    """Take the lease and do steps until the job ends or a bound is reached. A failed step is in the job, not raised.

    Raises IN_PROGRESS when somebody else has the job, CONFLICT when it is not pending.
    """
    handler = handler or handler_of(job.kind)
    leased = _take(op, job)
    turn = Turn(op, leased, max_items, max_bytes, op.engine.tick() + max_ms)
    heartbeat, op.heartbeat = op.heartbeat, turn.beat
    steps = 0
    try:
        while not turn.over and turn.job.state == "pending" and turn.job.lease_owner is not None:
            _step(turn, handler)
            steps += 1
            if max_steps is not None and steps >= max_steps:
                break
        if turn.job.state == "pending" and turn.job.lease_owner is not None:
            _write(turn, lease_owner=None, lease_until=0)
    except Moved:
        found = op.db.read(lambda tx: ext.get_job(tx, op.namespace, job.id))
        turn.job = found or turn.job
    finally:
        op.heartbeat = heartbeat
    return turn


def _take(op: Operation, job: Job) -> Job:
    def work(tx: Tx) -> Job | None:
        now = op.now()
        op.engine.guard_writes(tx)
        return ext.take_job(tx, job, op.owner, now, now + LEASE_MS)

    leased = op.db.write(work)
    if leased is not None:
        return leased
    found = op.db.read(lambda tx: ext.get_job(tx, op.namespace, job.id))
    if found is None:
        raise BucketWeaveError("NOT_FOUND")
    if found.state != "pending":
        raise BucketWeaveError("CONFLICT", f"the job is {found.state}", operation_id=job.id)
    raise BucketWeaveError("IN_PROGRESS", operation_id=job.id)


def _write(turn: Turn, **changes: Any) -> None:
    op, job = turn.op, turn.job
    turn.job = op.db.write(lambda tx: ext.move_job(tx, job, op.now(), **changes))


def _step(turn: Turn, handler: Handler) -> None:
    op = turn.op
    error = None
    try:
        step = handler(turn)
    except BucketWeaveError as failed:
        error = failed
    if error is not None:
        if error.code in ("CLOSED", "CATALOG_UNAVAILABLE"):
            raise error  # not the fault of the job
        if op.cancelled:
            return  # nor is this, and `run` gives the lease back
        _failed(turn, error)
        return
    job, now = turn.job, op.now()
    turn.items -= max(1, step.done + step.failed + step.skipped)
    if turn.bytes is not None:
        turn.bytes -= step.bytes
    counters = job.counters
    for name in NO_PROGRESS:
        counters[name] = counters.get(name, 0) + getattr(step, name)
    changes: dict[str, Any] = {
        "position": job.position if step.position is None else step.position,
        "progress": _progress(counters),
        "attempt": 0,
        "last_error": None,
        "lease_until": now + LEASE_MS,
    }
    if step.finished:
        changes |= _ended("done", now)
    elif step.wait_ms:
        changes |= {"next_at": now + step.wait_ms, "lease_owner": None, "lease_until": 0}
    _write(turn, **changes)


def _ended(state: str, now: int) -> dict[str, Any]:
    return {
        "state": state,
        "dedupe_key": None,
        "lease_owner": None,
        "lease_until": 0,
        "next_at": now + KEEP_TERMINAL_MS,
    }


def _failed(turn: Turn, error: BucketWeaveError) -> None:
    op, job = turn.op, turn.job
    attempt = job.attempt + 1
    wait = max(cleanup_delay(job.attempt), error.retry_after_ms or 0)
    changes = {
        "attempt": attempt,
        "last_error": error.code,
        "next_at": op.now() + wait,
        "lease_owner": None,
        "lease_until": 0,
    }
    if attempt >= GIVE_UP_AFTER:
        changes["state"] = "failed"
    _write(turn, **changes)
    if attempt >= GIVE_UP_AFTER:
        op.emit("job.failed", outcome="failed", key=job.logical_key, operation_id=job.id, code=error.code)


# Steering


def info_of(job: Job, now: int) -> JobInfo:
    running = job.state == "pending" and job.lease_owner is not None and job.lease_until > now
    return JobInfo(
        id=job.id,
        kind=job.kind,
        state="running" if running else job.state,
        params=job.parameters,
        attempt=job.attempt,
        next_at=job.next_at,
        created_at=job.created_at,
        updated_at=job.updated_at,
        position=job.position,
        last_error=job.last_error,
        key=job.logical_key,
        generation=job.generation,
        provider_id=job.provider_id,
        **job.counters,
    )


def load(op: Operation, job_id: str) -> Job:
    def work(tx: Tx) -> Job | None:
        return ext.get_job(tx, op.namespace, job_id) if "jobs" in op.engine.look(tx) else None

    known = isinstance(job_id, str) and ids.OPERATION_ID.fullmatch(job_id)
    job = op.db.read(work) if known else None
    if job is None:
        raise BucketWeaveError("NOT_FOUND")
    return job


def list_jobs(op: Operation, *, kind: str | None, state: str | None, limit: int) -> list[Job]:
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise invalid_argument("limit", "must be an integer from 1 to 1000")
    filters = {name: value for name, value in (("kind", kind), ("state", state)) if value is not None}

    def work(tx: Tx) -> list[Job]:
        return ext.list_jobs(tx, op.namespace, filters, limit) if "jobs" in op.engine.look(tx) else []

    return op.db.read(work)


def steer(op: Operation, job_id: str, action: str) -> Job:
    """`pause`, `resume`, `retry` or `cancel`. A holder of the lease notices with its next write."""
    load(op, job_id)

    def work(tx: Tx) -> Job:
        now = op.now()
        job = ext.get_job(tx, op.namespace, job_id, lock=True)
        op.engine.guard_writes(tx)
        if job is None:
            raise BucketWeaveError("NOT_FOUND")
        free: dict[str, Any] = {"lease_owner": None, "lease_until": 0}
        if action == "cancel":
            if job.state == "cancelled":
                return job
            if job.kind == "repair":
                raise BucketWeaveError("CONFLICT", "a repair cannot be cancelled: an object has too few copies")
            if job.state != "done":
                return ext.change(tx, job, now, **_ended("cancelled", now))
        if action == "pause" and job.state in ("pending", "paused"):
            return ext.change(tx, job, now, state="paused", **free)
        if (action, job.state) in (("resume", "paused"), ("retry", "failed")):
            return ext.change(tx, job, now, state="pending", attempt=0, next_at=now, last_error=None, **free)
        if action in ("resume", "retry") and job.state == "pending":
            # Resuming twice is no mistake, and a retry need not wait for the next attempt.
            return ext.change(tx, job, now, next_at=min(job.next_at, now)) if action == "retry" else job
        raise BucketWeaveError("CONFLICT", f"the job is {job.state}", operation_id=job.id)

    return op.db.write(work)
