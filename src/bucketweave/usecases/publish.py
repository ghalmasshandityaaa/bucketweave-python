"""From evidence to a published object (SPEC section 7, steps 4 to 6). Shared by put, direct upload and recovery."""

import contextvars
import threading
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass
from typing import Any

from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.repository import Moved, Route, Transfer
from ..domain.errors import BucketWeaveError
from ..domain.model import Receipt
from ..ports import ContentCandidate, ProviderFailure, Stream
from . import generations, transfers
from .engine import Operation, Sent
from .fetching import Copy, copy_at, open_whole
from .generations import Published
from .remove import sweep_after_commit
from .transfers import Leftover, arrived, landed

CHECK_AGAIN_MS = 60_000
CHECK_ELSEWHERE_MS = 600_000
CHECK_DUE = "CONTENT_CHECK_FAILED"
"""In `last_error` of a ticket, a session or a row with evidence: whoever made it has a content policy, so it must not
be published before one has allowed it."""


def check_mark(op: Operation) -> str | None:
    """`last_error` of a new ticket or session, and of a row that gets its evidence."""
    return CHECK_DUE if op.config.content_policy is not None else None


def error_of_open(row: Transfer, code: str) -> str | None:
    """`last_error` of a ticket or session that stays open after a failure. The mark is not lost, and that nothing
    has arrived yet is no error of the row."""
    return row.last_error if row.last_error == CHECK_DUE or code == "NOT_UPLOADED" else code


def require_policy(op: Operation, row: Transfer) -> None:
    if row.last_error == CHECK_DUE and op.config.content_policy is None:
        raise BucketWeaveError(CHECK_DUE, "needs a client with the content_policy", operation_id=row.id)


@dataclass(frozen=True, slots=True)
class Evidence:
    etag: str | None
    version: str | None
    sha256: str | None


def store_evidence(
    op: Operation,
    row: Transfer,
    evidence: Evidence,
    before: Callable[[Tx], dict[str, Any]] | None = None,
    **changes: Any,
) -> Transfer:
    """From here on the operation can be finished by anyone. `before` runs in the same transaction and returns more
    columns to change."""

    def work(tx: Tx) -> Transfer:
        more = before(tx) if before is not None else changes
        return repo.move(
            tx,
            row,
            op.now(),
            state="verifying",
            etag=evidence.etag,
            provider_version=evidence.version,
            sha256=evidence.sha256,
            last_error=check_mark(op),
            **more,
        )

    error = None
    try:
        return op.db.write(work, landed=arrived)
    except Moved:
        pass
    except BucketWeaveError as caught:
        error = caught
    if error is not None:
        # The write may have arrived, and then recovery publishes the object.
        raise BucketWeaveError("UNCERTAIN", operation_id=row.id, native=error.native_error())
    raise BucketWeaveError("CONFLICT", "another process took the operation over", operation_id=row.id)


def take_evidence(op: Operation, row: Transfer) -> Transfer:
    """Take over a `verifying` row whose lease ended."""
    lease = op.lease_until()

    def work(tx: Tx) -> Transfer:
        op.engine.guard_writes(tx)
        return repo.take_lease(tx, row, op.owner, op.now(), lease, next_at=lease)

    try:
        return op.db.write(work, landed=arrived)
    except Moved:
        pass
    raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)


def candidate_of(
    op: Operation, row: Transfer | Route, copy: Copy, opened: list[Stream], over: threading.Event
) -> ContentCandidate:
    def open_candidate() -> Stream:
        if over.is_set():
            raise BucketWeaveError("TIMEOUT", "the content check is over")
        stream = open_whole(op, row, [copy])
        opened.append(stream)
        if over.is_set():
            stream.close()
        return stream

    return ContentCandidate(
        row.namespace, row.logical_key, row.generation, row.size, row.content_type, row.sha256, open_candidate
    )


def _ask_policy(op: Operation, candidate: ContentCandidate) -> tuple[bool, BaseException | None] | None:
    """What the content policy says or raises, None when it takes too long. It runs in a thread of its own, because one
    that hangs must not hold the operation beyond its deadline."""
    policy, answers, done = op.config.content_policy, list[tuple[bool, BaseException | None]](), threading.Event()
    assert policy is not None

    def ask() -> None:
        try:
            answers.append((policy(candidate) is True, None))
        except BaseException as error:
            answers.append((False, error))
        done.set()

    run = contextvars.copy_context().run
    threading.Thread(target=run, args=(ask,), name="bucketweave-content-check", daemon=True).start()
    if op.cancel is not None:
        op.cancel.on_cancel(done.set)
    done.wait(op.remaining() / 1000)
    if op.cancel is not None:
        op.cancel.forget(done.set)
    return answers[0] if answers else None


def check_content(op: Operation, row: Transfer | Route) -> BucketWeaveError | None:
    """Ask the content policy about bytes that nobody can read yet. It fails closed."""
    operation_id = row.id if isinstance(row, Transfer) else None
    copy = copy_at(op, row)
    if op.config.content_policy is None:
        return None
    if copy is None:
        return BucketWeaveError("CONTENT_CHECK_FAILED", "the provider is not configured", operation_id=operation_id)
    opened: list[Stream] = []
    over = threading.Event()
    answer = _ask_policy(op, candidate_of(op, row, copy, opened, over))
    over.set()
    for stream in opened:
        stream.close()
    allowed, problem = answer or (False, None)
    if problem is not None and not isinstance(problem, Exception):
        raise problem
    if answer is not None and problem is None:
        if not allowed:
            return BucketWeaveError("CONTENT_REJECTED", operation_id=operation_id)
        if op.remaining() > 0:
            return None
        # A yes that came too late is a check that timed out.
    native = problem.native() if isinstance(problem, ProviderFailure) else problem
    return BucketWeaveError("CONTENT_CHECK_FAILED", operation_id=operation_id, native=native)


def finish_arrived(op: Operation, row: Transfer) -> BucketWeaveError:
    """A new ticket or session was asked for with the token of an upload that has arrived. That is published, as
    maintenance would do it, and the answer is the one for a published upload."""
    finish(op, take_evidence(op, row), None, recovery=True)
    return BucketWeaveError("CONFLICT", "the upload is already published", operation_id=row.id)


def finish(op: Operation, row: Transfer, sent: Sent | None, recovery: bool = False) -> Receipt:
    """Publish a row in `verifying`: content policy, authorisation, then one transaction."""
    if row.last_error == CHECK_DUE and op.config.content_policy is None:
        _leave_to_others(op, row)
    require_policy(op, row)
    refusal = check_content(op, row)
    if refusal is None and not recovery:
        try:
            op.authorize(generations.ACTIONS[row.kind], key=row.logical_key)
        except BucketWeaveError as denied:
            refusal = denied
    if refusal is not None and refusal.code == "CONTENT_CHECK_FAILED":
        if row.kind == "direct":
            raise back_to_issued(op, row, refusal)
        if row.kind == "multipart":
            raise _ask_again(op, row, refusal)
    if refusal is not None:
        raise reject(op, row, refusal, sent)
    error = None
    try:
        published = op.db.write(
            lambda tx: generations.publish(op, tx, row, sent, op.now()),
            landed=landed(row, "committed", "superseded", "aborted"),
        )
    except Moved:
        error = BucketWeaveError("CONFLICT", "another process took the operation over", operation_id=row.id)
    except BucketWeaveError as caught:
        # Whatever kept us from it, the evidence is stored, and recovery may still publish the object.
        detail = caught.detail or caught.code
        error = BucketWeaveError("UNCERTAIN", detail, operation_id=row.id, native=caught.native_error())
    if error is not None:
        if error.code == "UNCERTAIN":
            op.emit("transfer.uncertain", outcome="failed", key=row.logical_key, operation_id=row.id, code="UNCERTAIN")
        raise error
    if sent is not None:
        op.all_settled()
    return announce(op, row, published)


def _leave_to_others(op: Operation, row: Transfer) -> None:
    """The row waits for a client that has a content policy."""
    free = {"lease_owner": None, "lease_until": 0, "next_at": op.now() + CHECK_ELSEWHERE_MS}
    with suppress(Moved, BucketWeaveError):
        op.db.write(lambda tx: repo.move(tx, row, op.now(), **free))


def _ask_again(op: Operation, row: Transfer, refusal: BucketWeaveError) -> BucketWeaveError:
    """The parts are gone and the object is complete, so only the check is repeated, by whoever comes next."""
    free = {"lease_owner": None, "lease_until": 0, "next_at": op.now() + CHECK_AGAIN_MS, "last_error": refusal.code}
    with suppress(Moved, BucketWeaveError):
        op.db.write(lambda tx: repo.move(tx, row, op.now(), **free))
    return refusal


def reject(
    op: Operation, row: Transfer, refusal: BucketWeaveError, sent: Sent | None, final: bool = True
) -> BucketWeaveError:
    """End a row as `rejected`, and give its bytes to cleanup. `final`: there may be some under the final key."""

    def work(tx: Tx) -> None:
        now = op.now()
        repo.lock_gates(tx, transfers.gates_of(op, row), now)
        op.engine.guard_writes(tx)
        left = Leftover(final=final, staging=row.kind == "direct")
        transfers.end(op, tx, row, now, state="rejected", last_error=refusal.code, left=left, sent=sent)

    try:
        op.db.write(work, landed=landed(row, "rejected"))
    except (Moved, BucketWeaveError):
        # The row stays `verifying` until its lease ends; then recovery asks the policy again.
        return refusal
    if sent is not None:
        op.all_settled()
    if refusal.code.startswith("CONTENT"):
        op.emit("content.quarantined", outcome="failed", key=row.logical_key, operation_id=row.id, code=refusal.code)
    _emit_rejection(op, row, refusal)
    return refusal


def _emit_rejection(op: Operation, row: Transfer, error: BucketWeaveError) -> None:
    if row.kind == "direct":
        op.emit("upload.rejected", outcome="failed", key=row.logical_key, operation_id=row.id, code=error.code)


def back_to_issued(op: Operation, row: Transfer, refusal: BucketWeaveError) -> BucketWeaveError:
    """After a failure that a repeated `complete_upload` may not have: the ticket stays valid, with a new final key."""

    def work(tx: Tx) -> BucketWeaveError | None:
        now = op.now()
        repo.lock_gates(tx, transfers.gates_of(op, row), now)
        op.engine.guard_writes(tx)
        assert row.expires_at is not None
        changes = {
            "state": "issued",
            "lease_owner": None,
            "lease_until": 0,
            "next_at": row.expires_at + transfers.TICKET_GRACE_MS,
            "last_error": error_of_open(row, refusal.code),
        }
        provider = op.snapshot.provider(row.provider_id, row.target_fp)
        sent = op.sent(provider) if provider is not None else Sent()
        return transfers.give_new_final_key(op, tx, row, now, sent, **changes)[1]

    try:
        no_room = op.db.write(work)
    except (Moved, BucketWeaveError):
        # The lease ends, and whoever takes the row over then gives it a new key.
        return refusal
    op.all_settled()
    return no_room or refusal


def announce(op: Operation, row: Transfer, published: Published) -> Receipt:
    """After the commit: one attempt to delete what was replaced, and the events."""
    if published.error is not None:
        _emit_rejection(op, row, published.error)
        raise published.error
    receipt = published.receipt
    assert receipt is not None
    op.engine.checkpoint("published")
    op.emit(
        "object.replaced" if published.replaced else "object.created",
        outcome="ok",
        key=row.logical_key,
        generation=receipt.generation,
        revision=receipt.revision,
        provider_id=receipt.provider_id,
        operation_id=row.id,
        bytes=receipt.size,
    )
    for cleanup in published.cleanups:
        sweep_after_commit(op, cleanup)
    return receipt
