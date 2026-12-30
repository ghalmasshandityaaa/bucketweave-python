"""`client.outbox`: every change to an object as an event that is delivered at least once."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.model import OutboxEvent
from ..options import CallOptions
from ..usecases import outbox

if TYPE_CHECKING:
    from ..client import Client


class Outbox:
    """The event is stored in the transaction of the change, so there is none without the other.

    Deliver with `claim`, then `ack`; an event that is not acked comes back with the same id. Of one key, the next
    event is only given out when the one before it is acked.
    """

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def enable(self, **call: Unpack[CallOptions]) -> None:
        """Record events from now on, in every process and engine that uses the namespace. It cannot be undone."""
        with self._engine.operation(**call) as op:
            op.authorize("admin")
            self._engine.activate("outbox")

    def claim(self, *, limit: int = 100, lease_ms: int = 60_000, **call: Unpack[CallOptions]) -> list[OutboxEvent]:
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return outbox.claim(op, limit=limit, lease_ms=lease_ms)

    def ack(self, event_id: str, fence: int, **call: Unpack[CallOptions]) -> None:
        """CONFLICT when the lease ended and somebody else has the event."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            outbox.ack(op, event_id, fence)

    def reschedule(self, event_id: str, fence: int, *, delay_ms: int, code: str, **call: Unpack[CallOptions]) -> None:
        """Give the event back after a failure. `code` is kept with it: a short name, no message."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            outbox.reschedule(op, event_id, fence, delay_ms=delay_ms, code=code)

    def dead_letters(self, *, limit: int = 100, **call: Unpack[CallOptions]) -> list[OutboxEvent]:
        """Events that were claimed 20 times. They are still delivered, and hold back the later ones of their key."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return outbox.dead_letters(op, limit=limit)

    def replay(self, *, since_ms: int, types: Sequence[str] | None = None, **call: Unpack[CallOptions]) -> int:
        """Deliver acked events again that are not older than `since_ms`. They are kept for 7 days."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return outbox.replay(op, since_ms=since_ms, types=types)


class AsyncOutbox(AsyncNamespace):
    enable = lifted("outbox", Outbox.enable)
    claim = lifted("outbox", Outbox.claim)
    ack = lifted("outbox", Outbox.ack)
    reschedule = lifted("outbox", Outbox.reschedule)
    dead_letters = lifted("outbox", Outbox.dead_letters)
    replay = lifted("outbox", Outbox.replay)
