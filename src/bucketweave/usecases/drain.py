"""Emptying a provider: every copy on it is moved to another one, then the provider is let go (EXTENSIONS 7)."""

from collections.abc import Sequence
from typing import Any

from ..catalog import dump, migrate
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Job
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.jobs import dedupe_key
from ..domain.model import DrainState, KeyResult
from . import jobs, journal
from .engine import Operation
from .replicas import relocate

LINK_GRACE_MS = 7 * 86_400_000
"""The longest a signed link can live."""
AGAIN_MS = 60_000
BLOCKED_AGAIN_MS = 3_600_000
PAGE = 50
OPEN = "state NOT IN ('committed', 'superseded', 'rejected', 'expired', 'aborted', 'retryable', 'done')"
ENFORCED = "provider_enforced = 1 AND (legal_hold = 1 OR COALESCE(retain_until, 0) > ?)"


def _place(op: Operation, provider_id: str) -> tuple[Provider | None, str]:
    """The entry, and the recorded fingerprint: an entry may have left the configuration before its rows have."""
    provider = op.config.provider(provider_id) if isinstance(provider_id, str) else None
    if provider is not None and provider.mode != "disabled":
        return provider, provider.fp
    name = (op.namespace, f"meta:target:{provider_id}")
    fp = op.db.read(lambda tx: repo.get_cursors(tx, [name])).get(name)
    if fp is None:
        raise invalid_argument("provider_id", "is not known here")
    return None, fp


def _state(op: Operation, tx: Tx, provider_id: str, fp: str, namespace: str | None) -> DrainState:
    applied = migrate.applied(tx)
    own = "" if namespace is None else " AND namespace = ?"
    mine = () if namespace is None else (repo.as_key(tx, namespace),)

    def count(table: str, where: str, size: str = "stored_size", *more: Any) -> tuple[int, int]:
        text = f"SELECT COUNT(*), {repo.sum_of(size)} FROM bucketweave_{table} WHERE target_fp = ? AND {where}{own}"
        [(rows, high, low)] = tx.rows(text, fp, *more, *mine)
        return int(rows), repo.joined(high, low)

    routes, size = count("routes", "state = 'live'")
    versions = replicas = blocked = 0
    if dump.tables()["versions"].migration in applied:
        versions, old = count("versions", "noncurrent_at IS NOT NULL")
        blocked, _ = count("versions", ENFORCED, "stored_size", op.now())
        size += old
    if dump.tables()["replicas"].migration in applied:
        # The primary copies are counted by their routes and versions.
        replicas, further = count(
            "replicas",
            "NOT EXISTS (SELECT 1 FROM bucketweave_routes r WHERE r.namespace = bucketweave_replicas.namespace"
            " AND r.logical_key = bucketweave_replicas.logical_key AND r.generation = bucketweave_replicas.generation"
            " AND r.target_fp = bucketweave_replicas.target_fp)"
            + (
                " AND NOT EXISTS (SELECT 1 FROM bucketweave_versions v WHERE v.namespace ="
                " bucketweave_replicas.namespace AND v.generation = bucketweave_replicas.generation"
                " AND v.target_fp = bucketweave_replicas.target_fp AND v.noncurrent_at IS NOT NULL)"
                if dump.tables()["versions"].migration in applied
                else ""
            ),
        )
        size += further
    transfers, _ = count("transfers", f"kind <> 'cleanup' AND {OPEN}")
    cleanups, waiting = count("transfers", "state = 'pending'")
    return DrainState(provider_id, routes, versions, replicas, transfers, cleanups, size, waiting, blocked)


def look(op: Operation, provider_id: str, *, everywhere: bool) -> DrainState:
    op.authorize("maintain")
    _, fp = _place(op, provider_id)
    return op.db.read(lambda tx: _state(op, tx, provider_id, fp, None if everywhere else op.namespace))


def estimate(op: Operation, provider_id: str, state: DrainState, destinations: Sequence[str] | None) -> int | None:
    """Nano-USD for reading everything here and writing it to the cheapest destination. None: a price is missing."""
    source = op.config.provider(provider_id)
    if source is None or "egressGb" not in source.costs:
        return None
    each = [
        entry.costs["perPut"] + entry.costs["perHead"]
        for entry in op.config.providers
        if entry.mode == "active"
        and entry.id != provider_id
        and (destinations is None or entry.id in destinations)
        and {"perPut", "perHead"} <= entry.costs.keys()
    ]
    if not each:
        return None
    return state.bytes * source.costs["egressGb"] // 10**9 + state.objects * min(each)


def _source(op: Operation, provider_id: str) -> Provider:
    provider, _ = _place(op, provider_id)
    if provider is None or provider.mode not in ("cordoned", "read-only"):
        raise BucketWeaveError("CONFLICT", "set the mode of the provider to cordoned first", provider_id=provider_id)
    return provider


def start(op: Operation, provider_id: str, destinations: Sequence[str] | None) -> Job:
    op.authorize("maintain")
    provider = _source(op, provider_id)
    if destinations is not None:
        known = {entry.id for entry in op.snapshot.enabled} - {provider_id}
        if isinstance(destinations, str) or not destinations or set(destinations) - known:
            raise invalid_argument("destinations", "must be a list of ids of other enabled providers")
    params = {} if destinations is None else {"destinations": list(destinations)}
    return jobs.start(op, "drain", dedupe_key("drain", target_fp=provider.fp), params, provider=provider)


# Moving


def _next(op: Operation, tx: Tx, fp: str, table: str, after: str) -> list[tuple[str, str, str]]:
    where = {"routes": "state = 'live'", "versions": "noncurrent_at IS NOT NULL", "replicas": "state <> 'writing'"}
    rows = tx.rows(
        f"SELECT logical_key, generation, physical_key FROM bucketweave_{table}"
        f" WHERE target_fp = ? AND namespace = ? AND {where[table]} AND physical_key > ?"
        f" ORDER BY physical_key LIMIT {PAGE:d}",
        fp,
        repo.as_key(tx, op.namespace),
        repo.as_key(tx, after),
    )
    return [(repo.as_text(key), generation, repo.as_text(physical)) for key, generation, physical in rows]


def _tables(op: Operation) -> list[str]:
    active = op.db.read(op.engine.look)
    return ["routes", *(name for name in ("versions", "replicas") if name in active)]


def step_with(link_grace_ms: int) -> jobs.Handler:
    def step(turn: jobs.Turn) -> jobs.Step:
        return _step(turn, link_grace_ms)

    return step


def drain_step(turn: jobs.Turn) -> jobs.Step:
    return _step(turn, LINK_GRACE_MS)


def _step(turn: jobs.Turn, link_grace_ms: int) -> jobs.Step:
    """One copy. The position is the table and the physical key; at the end what is left decides."""
    op, job = turn.op, turn.job
    provider = _source(op, job.provider_id or "")
    if provider.fp != job.target_fp:
        raise BucketWeaveError("CONFLICT", "the provider is another target now", provider_id=provider.id)
    tables = _tables(op)
    table, _, after = (job.position or "routes:").partition(":")
    rows = op.db.read(lambda tx: _next(op, tx, provider.fp, table, after)) if table in tables else []
    if not rows:
        following = tables[tables.index(table) + 1 :] if table in tables else []
        if following:
            return jobs.Step(f"{following[0]}:")
        return _end_of_pass(op, provider)
    key, generation, physical = rows[0]
    position = f"{table}:{physical}"
    op.renew_deadline()
    problem = None
    try:
        after_move = relocate(
            op, key, generation, provider.fp, providers=job.parameters.get("destinations"), link_grace_ms=link_grace_ms
        )
    except BucketWeaveError as error:
        if error.code in ("CATALOG_UNAVAILABLE", "CLOSED"):
            raise
        if jobs.interrupted(op, error):
            # Not raised, because failures in a row would end the job, and a drain never fails.
            return jobs.Step(wait_ms=0 if op.cancelled else AGAIN_MS)
        problem = error.code
    if problem is not None:
        turn.results.append(KeyResult(key, key, "failed", problem))
        # What the provider holds back is met again in the next pass, as is everything that failed.
        blocked = problem == "RETENTION"
        return jobs.Step(position, failed=not blocked, skipped=blocked)
    if after_move is None:
        return jobs.Step(position, skipped=1)
    turn.results.append(KeyResult(key, key, "moved", None))
    return jobs.Step(position, done=1, bytes=after_move.holder.stored_size)


def _end_of_pass(op: Operation, provider: Provider) -> jobs.Step:
    left = op.db.read(lambda tx: _state(op, tx, provider.id, provider.fp, op.namespace))
    if left.objects == 0 and left.transfers == 0:
        return jobs.Step(finished=True)
    only_blocked = left.transfers == 0 and left.blocked >= left.objects
    return jobs.Step("routes:", wait_ms=BLOCKED_AGAIN_MS if only_blocked else AGAIN_MS)


# Letting go


def detach(op: Operation, provider_id: str) -> None:
    op.authorize("admin")
    provider, fp = _place(op, provider_id)
    if provider is not None and provider.mode != "cordoned":
        raise BucketWeaveError("CONFLICT", "set the mode of the provider to cordoned first", provider_id=provider_id)

    def work(tx: Tx) -> None:
        now = op.now()
        group = provider.group if provider else repo.group_of(tx, op.namespace, provider_id, fp)
        repo.lock_gates(tx, {group}, now)  # whoever admits a write to it has ended
        active = op.engine.guard_writes(tx)
        left = _state(op, tx, provider_id, fp, None)
        if not left.empty:
            raise BucketWeaveError(
                "CONFLICT",
                f"still there: {left.objects} objects, {left.transfers} transfers, {left.cleanups} deletions",
                provider_id=provider_id,
            )
        # In the order in which opening locks them.
        dump.remove_cursor(tx, op.namespace, f"meta:scope:{fp}")
        dump.remove_cursor(tx, op.namespace, f"meta:target:{provider_id}")
        details = {"change": "detach"}
        journal.record(op, tx, now, active, event=None, action="admin", provider_id=provider_id, details=details)

    op.db.write(work)
