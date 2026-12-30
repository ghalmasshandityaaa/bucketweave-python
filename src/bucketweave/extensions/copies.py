"""`client.copies`: copy and move objects to other keys."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.model import JobInfo, KeyResult, MoveReceipt, Receipt
from ..options import CallOptions
from ..usecases import copying, jobs

if TYPE_CHECKING:
    from ..client import Client


class CopyOptions(CallOptions, total=False):
    if_source_generation: str
    metadata: Mapping[str, str]
    """Replaces that of the source. The same for `tags` and `content_type`."""
    tags: Mapping[str, str]
    content_type: str
    allow_transfer: bool
    """Without this only a copy that the provider makes itself is allowed: on one target, and not encrypted."""
    if_absent: bool
    if_revision: int
    """Of the destination."""
    idempotency_token: str
    providers: Sequence[str]
    labels: Mapping[str, str]


class Copies:
    """The copy is an object of its own, with its own generation."""

    def __init__(self, client: "Client") -> None:
        self._client = client
        self._engine = client._engine

    def copy(self, source: str, destination: str, **options: Unpack[CopyOptions]) -> Receipt:
        operation, rest = self._client._operation(options)
        with operation as op:
            return copying.copy(op, source, destination, **rest)

    def move(self, source: str, destination: str, **options: Unpack[CopyOptions]) -> MoveReceipt:
        """Copy, and delete the source unless it was replaced meanwhile: `source.deleted` in the receipt tells.

        After a crash both can be there. The same call with the same `idempotency_token` finishes it, if the source
        provably is still what was copied; `if_source_generation` makes that certain."""
        operation, rest = self._client._operation(options)
        with operation as op:
            return copying.move(op, source, destination, **rest)

    def move_prefix(
        self,
        source: str,
        destination: str,
        *,
        allow_transfer: bool = False,
        max_items: int = 100,
        **call: Unpack[CallOptions],
    ) -> tuple[JobInfo, list[KeyResult]]:
        """Move the next objects below a prefix, and say what became of each. Call it until the job is `done`, or
        leave the rest to maintenance. An object that exists at the destination is not replaced."""
        with self._engine.operation(**call) as op:
            op.authorize("copy-source", prefix=source)
            op.authorize("copy-destination", prefix=destination)
            op.authorize("delete", prefix=source)
            job = copying.start_move_prefix(op, source, destination, allow_transfer)
            turn = jobs.run(op, job, max_items=max_items, max_ms=op.remaining())
            return jobs.info_of(turn.job, op.now()), turn.results


class AsyncCopies(AsyncNamespace):
    copy = lifted("copies", Copies.copy)
    move = lifted("copies", Copies.move)
    move_prefix = lifted("copies", Copies.move_prefix)
