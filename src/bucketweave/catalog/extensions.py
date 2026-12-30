"""Rows of the extension tables (versions, replicas, parts, jobs) and the statements on them.

Only for transactions that know the feature to be active: without it the table may not exist.
"""

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import Any, ClassVar, TypeVar

from ..domain.states import TERMINAL
from ..domain.windows import Charge
from .database import Tx
from .dialects import in_list
from .repository import (
    COLUMNS,
    TABLES,
    Moved,
    Route,
    Transfer,
    as_key,
    as_param,
    as_text,
    insert,
    locking,
    parse_charges,
    select,
    stored_in,
)


@stored_in("bucketweave_versions")
@dataclass(frozen=True, slots=True)
class Version:
    """One generation of a key, or the marker of a delete."""

    namespace: str
    logical_key: str
    revision: int
    generation: str
    kind: str
    provider_id: str
    target_fp: str
    physical_key: str
    provider_version: str | None
    ownership: str
    size: int
    stored_size: int
    sha256: str | None
    etag: str | None
    content_type: str
    metadata: str
    tags: str
    transform: str | None
    policy_revision: str
    noncurrent_at: int | None
    retention_mode: str | None
    retain_until: int | None
    legal_hold: int
    provider_enforced: int
    created_at: int
    updated_at: int

    identity: ClassVar[tuple[str, ...]] = ("namespace", "logical_key", "revision")

    @property
    def marker(self) -> bool:
        return self.kind == "marker"

    def protected(self, now: int) -> bool:
        """Under retention or legal hold: nothing may delete the bytes."""
        return bool(self.legal_hold) or (self.retain_until or 0) > now


@stored_in("bucketweave_replicas")
@dataclass(frozen=True, slots=True)
class Replica:
    """One physical copy of a generation."""

    namespace: str
    generation: str
    target_fp: str
    provider_id: str
    logical_key: str
    physical_key: str
    provider_version: str | None
    ownership: str
    state: str
    stored_size: int
    etag: str | None
    transfer_id: str | None
    charges: str
    verified_at: int | None
    last_error: str | None
    created_at: int
    updated_at: int

    identity: ClassVar[tuple[str, ...]] = ("namespace", "generation", "target_fp")
    kind: ClassVar[str] = "copy"

    @property
    def charge_rows(self) -> list[Charge]:
        return parse_charges(self.charges)

    @property
    def healthy(self) -> bool:
        return self.state == "healthy"


@stored_in("bucketweave_parts")
@dataclass(frozen=True, slots=True)
class Part:
    transfer_id: str
    part_number: int
    size: int
    etag: str | None
    sha256: str | None
    created_at: int
    updated_at: int

    identity: ClassVar[tuple[str, ...]] = ("transfer_id", "part_number")


@stored_in("bucketweave_jobs")
@dataclass(frozen=True, slots=True)
class Job:
    id: str
    namespace: str
    kind: str
    state: str
    dedupe_key: str | None
    logical_key: str | None
    generation: str | None
    provider_id: str | None
    target_fp: str | None
    params: str
    position: str | None
    progress: str
    attempt: int
    lease_owner: str | None
    lease_until: int
    fence: int
    next_at: int
    last_error: str | None
    created_at: int
    updated_at: int

    identity: ClassVar[tuple[str, ...]] = ("id",)

    @property
    def parameters(self) -> dict[str, Any]:
        found: dict[str, Any] = json.loads(self.params)
        return found

    @property
    def counters(self) -> dict[str, int]:
        return {name: int(value) for name, value in json.loads(self.progress).items()}


Extra = TypeVar("Extra", Version, Replica, Part, Job)


def _where(tx: Tx, row: Any) -> tuple[str, list[Any]]:
    names = type(row).identity
    return " AND ".join(f"{name} = ?" for name in names), [as_param(tx, name, getattr(row, name)) for name in names]


def change(tx: Tx, row: Extra, now: int, **changes: Any) -> Extra:
    """Set columns of a row that the caller has locked, directly or by its route."""
    changed = replace(row, updated_at=now, **changes)
    names = [*changes, "updated_at"]
    where, params = _where(tx, row)
    values = [as_param(tx, name, getattr(changed, name)) for name in names]
    tx.run(
        f"UPDATE {TABLES[type(row)]} SET {', '.join(f'{name} = ?' for name in names)} WHERE {where}", *values, *params
    )
    return changed


def remove(tx: Tx, row: Version | Replica | Part) -> None:
    where, params = _where(tx, row)
    tx.run(f"DELETE FROM {TABLES[type(row)]} WHERE {where}", *params)


def put_row(tx: Tx, row: Extra) -> None:
    """Insert, or replace what has the same key."""
    if insert(tx, row):
        return
    fixed = (*row.identity, "created_at", "updated_at")
    names = [name for name in COLUMNS[type(row)] if name not in fixed]
    change(tx, row, row.updated_at, **{name: getattr(row, name) for name in names})


# Versions


def version_of(source: Route, **changes: Any) -> Version:
    """The versions row that describes the generation of a route. It is as young as the last write of the key, not as
    old as the key."""
    shared = {name: getattr(source, name) for name in COLUMNS[Version] if hasattr(source, name)}
    shared["created_at"] = source.updated_at
    row = Version(
        **shared,
        kind="object",
        noncurrent_at=None,
        retention_mode=None,
        retain_until=None,
        legal_hold=0,
        provider_enforced=0,
    )
    return replace(row, **changes)


def get_version(tx: Tx, namespace: str, generation: str, lock: bool = False) -> Version | None:
    where = "namespace = ? AND generation = ?" + locking(tx, lock)
    found = select(tx, Version, where, as_key(tx, namespace), generation)
    return found[0] if found else None


def list_versions(
    tx: Tx, namespace: str, key: str, before: int | None = None, limit: int | None = None
) -> list[Version]:
    """Newest first."""
    where, params = "namespace = ? AND logical_key = ?", [as_key(tx, namespace), as_key(tx, key)]
    if before is not None:
        where += " AND revision < ?"
        params.append(before)  # type: ignore[arg-type]
    return select(tx, Version, f"{where} ORDER BY revision DESC" + (f" LIMIT {limit:d}" if limit else ""), *params)


def end_current(tx: Tx, namespace: str, key: str, now: int) -> int:
    """The current version of a key, or its marker, is not current any more. Returns how many rows that were."""
    return tx.run(
        "UPDATE bucketweave_versions SET noncurrent_at = ?, updated_at = ?"
        " WHERE namespace = ? AND logical_key = ? AND noncurrent_at IS NULL",
        now,
        now,
        as_key(tx, namespace),
        as_key(tx, key),
    )


def versioned_keys(tx: Tx, namespace: str, low: str, inclusive: bool, limit: int) -> list[str]:
    """Keys that have versions rows, in the order of their bytes."""
    rows = tx.rows(
        "SELECT DISTINCT logical_key FROM bucketweave_versions WHERE namespace = ?"
        f" AND logical_key {'>=' if inclusive else '>'} ? ORDER BY logical_key LIMIT {limit:d}",
        as_key(tx, namespace),
        as_key(tx, low),
    )
    return [as_text(row[0]) for row in rows]


# Replicas


def copies_of(tx: Tx, namespace: str, generations: Sequence[str], lock: bool = False) -> list[Replica]:
    if not generations:
        return []
    where = f"namespace = ? AND generation IN {in_list(generations)} ORDER BY target_fp" + locking(tx, lock)
    return select(tx, Replica, where, as_key(tx, namespace), *generations)


def copies_written_by(tx: Tx, row: Transfer) -> list[Replica]:
    where = "transfer_id = ? AND namespace = ? AND state = 'writing' ORDER BY target_fp"
    return select(tx, Replica, where, row.id, as_key(tx, row.namespace))


def pending_deletions(tx: Tx, namespace: str, key: str, generation: str) -> set[str]:
    """Targets on which this generation is being deleted, or written by somebody else."""
    rows = tx.rows(
        "SELECT target_fp FROM bucketweave_transfers WHERE namespace = ? AND logical_key = ? AND generation = ?"
        f" AND kind IN ('cleanup', 'copy') AND state NOT IN {in_list(TERMINAL)}",
        as_key(tx, namespace),
        as_key(tx, key),
        generation,
        *TERMINAL,
    )
    return {row[0] for row in rows}


# Parts


def list_parts(tx: Tx, transfer_id: str) -> list[Part]:
    return select(tx, Part, "transfer_id = ? ORDER BY part_number", transfer_id)


def prune_parts(tx: Tx) -> None:
    """Parts whose transfer is gone."""
    tx.run(
        "DELETE FROM bucketweave_parts WHERE NOT EXISTS"
        " (SELECT 1 FROM bucketweave_transfers t WHERE t.id = bucketweave_parts.transfer_id)"
    )


# Jobs


def get_job(tx: Tx, namespace: str, job_id: str, lock: bool = False) -> Job | None:
    where = "id = ? AND namespace = ?" + locking(tx, lock)
    found = select(tx, Job, where, job_id, as_key(tx, namespace))
    return found[0] if found else None


def find_job(tx: Tx, namespace: str, dedupe_key: str, lock: bool = False) -> Job | None:
    where = "namespace = ? AND dedupe_key = ?" + locking(tx, lock)
    found = select(tx, Job, where, as_key(tx, namespace), dedupe_key)
    return found[0] if found else None


def list_jobs(tx: Tx, namespace: str, filters: Mapping[str, str], limit: int) -> list[Job]:
    where = "".join(f" AND {name} = ?" for name in filters)
    return select(
        tx,
        Job,
        f"namespace = ?{where} ORDER BY created_at DESC, id LIMIT {limit:d}",
        as_key(tx, namespace),
        *filters.values(),
    )


DUE_JOBS = "state = 'pending' AND next_at <= ? AND namespace = ? AND lease_until <= ? AND kind IN "


def due_jobs(tx: Tx, namespace: str, kinds: Sequence[str], now: int, limit: int) -> list[Job]:
    where = f"{DUE_JOBS}{in_list(kinds)} ORDER BY next_at, id LIMIT {limit:d}"
    return select(tx, Job, where, now, as_key(tx, namespace), now, *kinds)


def count_due_jobs(tx: Tx, namespace: str, kinds: Sequence[str], now: int) -> int:
    where = f"{DUE_JOBS}{in_list(kinds)}"
    [(count,)] = tx.rows(
        f"SELECT COUNT(*) FROM bucketweave_jobs WHERE {where}", now, as_key(tx, namespace), now, *kinds
    )
    return int(count)


def take_job(tx: Tx, job: Job, owner: str, now: int, until: int) -> Job | None:
    """Lease a pending job. None: somebody else has it, or it is not pending."""
    # MySQL assigns from left to right, so `fence` has to come before `lease_owner`.
    taken = tx.run(
        "UPDATE bucketweave_jobs SET fence = fence + CASE WHEN lease_owner IS NULL THEN 0 ELSE 1 END, lease_owner = ?,"
        " lease_until = ?, updated_at = ? WHERE id = ? AND fence = ? AND COALESCE(lease_owner, '') = ?"
        " AND state = 'pending' AND lease_until <= ?",
        owner,
        until,
        now,
        job.id,
        job.fence,
        job.lease_owner or "",
        now,
    )
    return get_job(tx, job.namespace, job.id) if taken == 1 else None


def move_job(tx: Tx, job: Job, now: int, **changes: Any) -> Job:
    """A write by the holder of the lease. Raises Moved when the lease was lost, or the job paused or cancelled."""
    changed = replace(job, updated_at=now, **changes)
    names = [*changes, "updated_at"]
    count = tx.run(
        f"UPDATE bucketweave_jobs SET {', '.join(f'{name} = ?' for name in names)}"
        " WHERE id = ? AND fence = ? AND lease_owner = ? AND state = 'pending'",
        *(as_param(tx, name, getattr(changed, name)) for name in names),
        job.id,
        job.fence,
        job.lease_owner,
    )
    # MySQL does not count a row that had these values already.
    if count != 1 and get_job(tx, job.namespace, job.id) != changed:
        raise Moved
    return changed


def prune_jobs(tx: Tx, namespace: str, now: int) -> None:
    tx.run(
        "DELETE FROM bucketweave_jobs WHERE namespace = ? AND state IN ('done', 'cancelled') AND next_at <= ?",
        as_key(tx, namespace),
        now,
    )


def add_rows(tx: Tx, rows: Iterable[Any]) -> None:
    for row in rows:
        insert(tx, row)
