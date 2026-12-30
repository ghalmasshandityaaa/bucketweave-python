"""What a change leaves behind in its own transaction: an event for the outbox, and a link of the audit chain."""

from collections.abc import Container, Mapping
from contextlib import suppress
from dataclasses import asdict, replace
from typing import Any

from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.journal import AuditRow, OutboxRow
from ..domain import ids
from ..domain.audit import row_hash
from ..domain.errors import BucketWeaveError
from ..domain.model import Event
from .engine import Operation, new_id

AUDIT_CURSOR = "meta:audit"


def record(
    op: Operation,
    tx: Tx,
    now: int,
    features: Container[str],
    *,
    event: str | None,
    action: str | None,
    key: str | None = None,
    revision: int | None = None,
    generation: str | None = None,
    provider_id: str | None = None,
    operation_id: str | None = None,
    bytes: int | None = None,
    outcome: str = "ok",
    code: str | None = None,
    origin: str | None = None,
    details: Mapping[str, Any] | None = None,
) -> None:
    """The last statements of a transaction. Nothing happens for a feature that is not active.

    `event` None: nothing for the outbox. `action` None: nothing for the audit.
    """
    origin = origin or op.origin
    if event is not None and "outbox" in features:
        assert key is not None
        assert revision is not None
        made = Event(
            id=new_id(),
            type=event,
            at=now,
            namespace=op.namespace,
            outcome=outcome,
            operation_id=operation_id,
            key_hash=ids.key_hash(op.namespace, key),
            key=key if op.config.log_keys else None,
            generation=generation,
            revision=revision,
            provider_id=provider_id,
            bytes=bytes,
            code=code,
        )
        payload = made.to_dict() | ({"origin": origin} if origin else {})
        _insert(
            tx,
            OutboxRow(
                id=made.id,
                namespace=op.namespace,
                logical_key=key,
                sequence=revision,
                event_type=event,
                payload=ids.canonical_json(payload),
                state="pending",
                attempt=0,
                lease_owner=None,
                lease_until=0,
                fence=0,
                next_at=now,
                last_error=None,
                created_at=now,
                updated_at=now,
            ),
        )
    if action is not None and "audit" in features:
        # Everybody who writes waits for this row, so nothing is locked after it.
        head = repo.lock_cursor(tx, op.namespace, AUDIT_CURSOR, now) or "0:"
        seq, _, previous = head.partition(":")
        actor = op.attributes.get("actor")
        row = AuditRow(
            namespace=op.namespace,
            seq=int(seq) + 1,
            occurred_at=now,
            actor=actor if isinstance(actor, str) else None,
            action=action,
            logical_key=key,
            generation=generation,
            revision=revision,
            provider_id=provider_id,
            operation_id=operation_id,
            outcome=outcome,
            code=code,
            details=ids.canonical_json({**(details or {}), **({"origin": origin} if origin else {})}),
            prev_hash=previous,
            hash="",
        )
        row = replace(row, hash=row_hash(asdict(row)))
        _insert(tx, row)
        repo.set_cursor(tx, op.namespace, AUDIT_CURSOR, f"{row.seq}:{row.hash}", now)


def _insert(tx: Tx, row: OutboxRow | AuditRow) -> None:
    if not repo.insert(tx, row):
        raise repo.Moved


def note(op: Operation, **what: Any) -> None:
    """For what has happened outside of the database already, so that a database that is away does not make it fail."""
    if "audit" in op.engine.seen:
        with suppress(BucketWeaveError):
            record_alone(op, **what)


def record_alone(op: Operation, **what: Any) -> None:
    """For something that has no transaction of its own, such as a denied call or a change to a bucket."""

    def work(tx: Tx) -> None:
        active = op.engine.guard_writes(tx)
        record(op, tx, op.now(), active, event=None, **what)

    op.db.write(work)
