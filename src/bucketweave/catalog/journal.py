"""Rows of the outbox and the audit chain. Only for transactions that know the feature to be active."""

from collections.abc import Sequence
from dataclasses import dataclass, replace
from typing import Any

from .database import Tx
from .dialects import in_list
from .repository import as_key, select, stored_in


@stored_in("bucketweave_outbox")
@dataclass(frozen=True, slots=True)
class OutboxRow:
    id: str
    namespace: str
    logical_key: str
    sequence: int
    event_type: str
    payload: str
    state: str
    attempt: int
    lease_owner: str | None
    lease_until: int
    fence: int
    next_at: int
    last_error: str | None
    created_at: int
    updated_at: int


@stored_in("bucketweave_audit")
@dataclass(frozen=True, slots=True)
class AuditRow:
    namespace: str
    seq: int
    occurred_at: int
    actor: str | None
    action: str
    logical_key: str | None
    generation: str | None
    revision: int | None
    provider_id: str | None
    operation_id: str | None
    outcome: str
    code: str | None
    details: str
    prev_hash: str
    hash: str


# Outbox


def claim(tx: Tx, namespace: str, owner: str, now: int, until: int, limit: int) -> list[OutboxRow]:
    """Lease the oldest due events, of each key only the first that is not acked."""
    due = select(
        tx,
        OutboxRow,
        "namespace = ? AND state = 'pending' AND next_at <= ? AND lease_until <= ? AND NOT EXISTS ("
        "SELECT 1 FROM bucketweave_outbox earlier WHERE earlier.namespace = bucketweave_outbox.namespace"
        " AND earlier.logical_key = bucketweave_outbox.logical_key AND earlier.state = 'pending'"
        " AND (earlier.sequence < bucketweave_outbox.sequence OR (earlier.sequence = bucketweave_outbox.sequence"
        " AND (earlier.created_at < bucketweave_outbox.created_at OR (earlier.created_at ="
        " bucketweave_outbox.created_at AND earlier.id < bucketweave_outbox.id)))))"
        f" ORDER BY created_at, id LIMIT {limit:d}",
        as_key(tx, namespace),
        now,
        now,
    )
    taken = []
    for row in sorted(due, key=lambda row: row.id):  # one order for all, so that two claims cannot wait for each other
        # MySQL assigns from left to right, so `fence` has to come before `lease_owner`.
        count = tx.run(
            "UPDATE bucketweave_outbox SET fence = fence + CASE WHEN lease_owner IS NULL THEN 0 ELSE 1 END,"
            " lease_owner = ?, lease_until = ?, attempt = attempt + 1, updated_at = ?"
            " WHERE id = ? AND fence = ? AND attempt = ? AND COALESCE(lease_owner, '') = ? AND state = 'pending'"
            " AND lease_until <= ?",
            owner,
            until,
            now,
            row.id,
            row.fence,
            row.attempt,
            row.lease_owner or "",
            now,
        )
        if count == 1:
            fence = row.fence + (row.lease_owner is not None)
            taken.append(replace(row, fence=fence, attempt=row.attempt + 1, lease_owner=owner, lease_until=until))
    return sorted(taken, key=lambda row: (row.created_at, row.id))


def get_event(tx: Tx, namespace: str, event_id: str) -> OutboxRow | None:
    found = select(tx, OutboxRow, "id = ? AND namespace = ?", event_id, as_key(tx, namespace))
    return found[0] if found else None


def settle_event(tx: Tx, namespace: str, event_id: str, fence: int, now: int, **changes: Any) -> bool:
    """Give a lease back. False when the event was claimed again since, or is acked."""
    names = ["lease_owner", "lease_until", "updated_at", *changes]
    count = tx.run(
        f"UPDATE bucketweave_outbox SET {', '.join(f'{name} = ?' for name in names)}"
        " WHERE id = ? AND namespace = ? AND fence = ? AND state = 'pending' AND lease_owner IS NOT NULL",
        None,
        0,
        now,
        *changes.values(),
        event_id,
        as_key(tx, namespace),
        fence,
    )
    return count == 1


def dead_letters(tx: Tx, namespace: str, attempts: int, limit: int) -> list[OutboxRow]:
    where = f"namespace = ? AND state = 'pending' AND attempt >= ? ORDER BY created_at, id LIMIT {limit:d}"
    return select(tx, OutboxRow, where, as_key(tx, namespace), attempts)


def replay(tx: Tx, namespace: str, since: int, types: Sequence[str] | None, now: int) -> int:
    kinds = f" AND event_type IN {in_list(types)}" if types else ""
    return tx.run(
        "UPDATE bucketweave_outbox SET state = 'pending', attempt = 0, next_at = ?, last_error = NULL, updated_at = ?"
        f" WHERE namespace = ? AND state = 'acked' AND created_at >= ?{kinds}",
        now,
        now,
        as_key(tx, namespace),
        since,
        *(types or ()),
    )


def prune_outbox(tx: Tx, namespace: str, now: int) -> int:
    return tx.run(
        "DELETE FROM bucketweave_outbox WHERE namespace = ? AND state = 'acked' AND next_at <= ?",
        as_key(tx, namespace),
        now,
    )


# Audit


def audit_rows(tx: Tx, namespace: str, after: int, limit: int, key: str | None = None) -> list[AuditRow]:
    about = " AND logical_key = ?" if key is not None else ""
    params = () if key is None else (as_key(tx, key),)
    where = f"namespace = ? AND seq > ?{about} ORDER BY seq LIMIT {limit:d}"
    return select(tx, AuditRow, where, as_key(tx, namespace), after, *params)
