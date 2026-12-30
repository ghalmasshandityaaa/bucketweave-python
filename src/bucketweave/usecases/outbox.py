"""Delivering events: claimed with a lease, in order for each key, until they are acked (EXTENSIONS section 10)."""

import json
import re
from collections.abc import Sequence
from typing import Any

from ..catalog import journal as rows
from ..catalog.database import Tx
from ..catalog.journal import OutboxRow
from ..domain import ids
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import OutboxEvent
from .engine import Operation
from .transfers import KEEP_TERMINAL_MS

DEAD_AFTER = 20
CODE = re.compile(r"[A-Za-z0-9_.-]{1,64}")


def _whole(name: str, value: object, low: int, high: int) -> None:
    if type(value) is not int or not low <= value <= high:
        raise invalid_argument(name, f"must be an integer from {low} to {high}")


def _event(row: OutboxRow) -> OutboxEvent:
    return OutboxEvent(
        id=row.id,
        type=row.event_type,
        key=row.logical_key,
        sequence=row.sequence,
        payload=json.loads(row.payload),
        body=row.payload,
        attempt=row.attempt,
        fence=row.fence,
        lease_until=row.lease_until,
        created_at=row.created_at,
        last_error=row.last_error,
    )


def claim(op: Operation, *, limit: int, lease_ms: int) -> list[OutboxEvent]:
    _whole("limit", limit, 1, 1000)
    _whole("lease_ms", lease_ms, 1, 3_600_000)

    def work(tx: Tx) -> list[OutboxRow]:
        if "outbox" not in op.engine.guard_writes(tx):
            return []
        now = op.now()
        return rows.claim(tx, op.namespace, op.owner, now, now + lease_ms, limit)

    return [_event(row) for row in op.db.write(work)]


def _settle(op: Operation, event_id: str, fence: int, acked: bool, **changes: Any) -> None:
    _whole("fence", fence, 0, 2**63 - 1)
    if not isinstance(event_id, str) or ids.OPERATION_ID.fullmatch(event_id) is None:
        raise BucketWeaveError("NOT_FOUND")

    def work(tx: Tx) -> OutboxRow | None:
        if "outbox" not in op.engine.guard_writes(tx):
            raise BucketWeaveError("NOT_FOUND")
        if rows.settle_event(tx, op.namespace, event_id, fence, op.now(), **changes):
            return None
        found = rows.get_event(tx, op.namespace, event_id)
        if found is None:
            raise BucketWeaveError("NOT_FOUND")
        return found

    found = op.db.write(work)
    # An ack whose answer was lost is repeated.
    if found is not None and not (acked and found.state == "acked" and found.fence == fence):
        raise BucketWeaveError("CONFLICT", "the lease ended, and the event is with somebody else or acked")


def ack(op: Operation, event_id: str, fence: int) -> None:
    _settle(op, event_id, fence, True, state="acked", next_at=op.now() + KEEP_TERMINAL_MS, last_error=None)


def reschedule(op: Operation, event_id: str, fence: int, *, delay_ms: int, code: str) -> None:
    _whole("delay_ms", delay_ms, 0, 30 * 86_400_000)
    if not isinstance(code, str) or CODE.fullmatch(code) is None:
        raise invalid_argument("code", "must be 1 to 64 letters, digits and _ . -")
    _settle(op, event_id, fence, False, next_at=op.now() + delay_ms, last_error=code)


def dead_letters(op: Operation, *, limit: int) -> list[OutboxEvent]:
    _whole("limit", limit, 1, 1000)

    def work(tx: Tx) -> list[OutboxRow]:
        if "outbox" not in op.engine.look(tx):
            return []
        return rows.dead_letters(tx, op.namespace, DEAD_AFTER, limit)

    return [_event(row) for row in op.db.read(work)]


def replay(op: Operation, *, since_ms: int, types: Sequence[str] | None) -> int:
    _whole("since_ms", since_ms, 0, 2**63 - 1)
    if isinstance(types, str):
        raise invalid_argument("types", "must be a list of event types")

    def work(tx: Tx) -> int:
        if "outbox" not in op.engine.guard_writes(tx):
            return 0
        return rows.replay(tx, op.namespace, since_ms, types, op.now())

    return op.db.write(work)
