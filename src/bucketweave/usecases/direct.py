"""Direct upload: a signed ticket for a staging key, then a verified copy that nobody but the engine can write
(SPEC section 11)."""

import hashlib
import time
from collections.abc import Mapping, Sequence

from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.repository import Moved, Transfer
from ..domain import ids
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import Receipt, SignedConstraints, TransferStatus, UploadTicket
from ..domain.states import TERMINAL, ticket_headers
from ..ports import Head, ProviderFailure, Stored
from . import transfers
from .engine import Operation, Sent, failure_error, read_chunk
from .publish import (
    Evidence,
    back_to_issued,
    check_mark,
    error_of_open,
    finish,
    finish_arrived,
    reject,
    require_policy,
    store_evidence,
    take_evidence,
)
from .transfers import TICKET_GRACE_MS, Leftover, landed
from .write import DEFAULT_TYPE, admit, find_repeated, hash_scope, make_intent, suspend_group

COPY_ROUNDS = 2
READ_CHUNK = 1 << 20


def signed_seconds(op: Operation, provider: Provider, wanted: int | None) -> int:
    """`expires_in` within the bounds of the configuration, the provider and the credentials."""
    if wanted is not None and (type(wanted) is not int or wanted < 1):
        raise invalid_argument("expires_in", "must be an integer from 1 (seconds)")
    bounds = [wanted or op.config.ticket_ttl, op.config.max_ttl]
    if provider.max_presign_seconds is not None:
        bounds.append(provider.max_presign_seconds)
    until = op.backend(provider).credentials_expire_at()
    if until is not None:
        bounds.append((until - time.time_ns() // 1_000_000) // 1000)
    if min(bounds) < 1:
        raise ProviderFailure("auth")
    return min(bounds)


def presign_put(
    op: Operation,
    key: str,
    *,
    size: int,
    content_type: str = DEFAULT_TYPE,
    sha256: str | None = None,
    expires_in: int | None = None,
    caller_scope: str | None = None,
    metadata: Mapping[str, str] | None = None,
    tags: Mapping[str, str] | None = None,
    if_absent: bool = False,
    if_revision: int | None = None,
    idempotency_token: str | None = None,
    providers: Sequence[str] | None = None,
    labels: Mapping[str, str] | None = None,
) -> UploadTicket:
    intent = make_intent(
        op,
        "direct",
        key,
        size,
        content_type=content_type,
        sha256=sha256,
        caller_scope=caller_scope,
        metadata=metadata,
        tags=tags,
        if_absent=if_absent,
        if_revision=if_revision,
        idempotency_token=idempotency_token,
        providers=providers,
        labels=labels,
    )
    if expires_in is not None and (type(expires_in) is not int or expires_in < 1):
        raise invalid_argument("expires_in", "must be an integer from 1 (seconds)")
    op.authorize("presign-write", key=key)
    transfers.check_one_copy(op.config, "put")
    if op.config.transforms is not None:
        raise BucketWeaveError("UNSUPPORTED", "a direct upload would not be encrypted: use put")
    found = find_repeated(op, intent)
    if found is not None and found[1] == "sign-again":
        return _sign_again(op, found[0])
    if found is not None and found[1] == "finish":
        raise finish_arrived(op, found[0])
    row = admit(op, intent, found[0] if found else None).row
    provider = op.config.provider(row.provider_id)
    assert provider is not None
    failure = None
    try:
        seconds = signed_seconds(op, provider, expires_in)
        expires_at = op.now() + seconds * 1000
        ticket = _sign(op, provider, row, seconds, expires_at)
    except ProviderFailure as error:
        failure = error
    if failure is not None:
        raise _never_issued(op, row, failure)
    issued = {
        "state": "issued",
        "expires_at": expires_at,
        "next_at": expires_at + TICKET_GRACE_MS,
        "last_error": check_mark(op),
    }
    try:
        op.db.write(
            lambda tx: repo.move(tx, row, op.now(), **issued, lease_owner=None, lease_until=0),
            landed=landed(row, "issued"),
        )
    except Moved:
        pass
    else:
        op.emit("upload.issued", outcome="ok", key=key, operation_id=row.id, provider_id=row.provider_id, bytes=size)
        return ticket
    raise BucketWeaveError("CONFLICT", "another process took the operation over", operation_id=row.id)


def _sign(op: Operation, provider: Provider, row: Transfer, seconds: int, expires_at: int) -> UploadTicket:
    headers = ticket_headers(
        row.size,
        row.content_type,
        row.sha256,
        checksum_supported=provider.can("checksumSha256"),
        headers_enforced=provider.can("signedHeadersEnforced"),
    )
    assert row.staging_key is not None
    backend = op.backend(provider)
    own = backend.ticket_headers(row.size) if hasattr(backend, "ticket_headers") else {}
    url = backend.presign_put(row.staging_key, {**headers.signed, **own}, seconds)
    return UploadTicket(row.id, url, {**headers.public, **own}, SignedConstraints(row.size), expires_at, row.size)


def _sign_again(op: Operation, row: Transfer) -> UploadTicket:
    provider = provider_of(op, row)
    assert row.expires_at is not None
    left = max(1, (row.expires_at - op.now()) // 1000)
    failure = None
    try:
        return _sign(op, provider, row, signed_seconds(op, provider, left), row.expires_at)
    except ProviderFailure as error:
        failure = error
    raise failure_error(failure, operation_id=row.id, provider_id=row.provider_id)


def _never_issued(op: Operation, row: Transfer, failure: ProviderFailure) -> BucketWeaveError:
    error = failure_error(failure, operation_id=row.id, provider_id=row.provider_id)

    def work(tx: Tx) -> None:
        repo.lock_gates(tx, {charge.scope for charge in row.charge_rows}, op.now())
        state = "retryable" if row.idem_key else "aborted"
        left = Leftover(final=False)
        transfers.end(op, tx, row, op.now(), state=state, last_error=error.code, left=left, sent=Sent())

    try:
        op.db.write(work)
    except (Moved, BucketWeaveError):
        return error  # the lease ends, and maintenance does the same
    return error


# Loading by id


def load(op: Operation, operation_id: str, caller_scope: str | None, action: str) -> Transfer:
    """The row of a call by id. An unknown id and a denied one look the same to who is not allowed."""
    op.require_principal()
    scope = hash_scope(caller_scope)
    row = None
    if isinstance(operation_id, str) and ids.OPERATION_ID.fullmatch(operation_id):
        row = op.db.read(lambda tx: repo.get_transfer(tx, op.namespace, operation_id))
    if row is None:
        op.authorize(action)
        raise BucketWeaveError("NOT_FOUND")
    op.authorize(action, key=row.logical_key, generation=row.generation)
    if row.caller_scope != scope:
        raise BucketWeaveError("NOT_FOUND")
    return row


def transfer_status(op: Operation, operation_id: str, *, caller_scope: str | None = None) -> TransferStatus:
    return status_of(op, load(op, operation_id, caller_scope, "read"))


def status_of(op: Operation, row: Transfer) -> TransferStatus:
    state = row.state
    if state in TERMINAL and op.db.read(lambda tx: repo.has_pending_cleanup(tx, row)):
        state = "cleanup-pending"
    return TransferStatus(
        operation_id=row.id,
        kind=row.kind,
        key=row.logical_key,
        state=state,
        attempt=row.attempt,
        generation=row.generation,
        provider_id=row.provider_id,
        created_at=row.created_at,
        updated_at=row.updated_at,
        expires_at=row.expires_at,
        last_error=row.last_error,
        receipt=Receipt.from_stored(row.result) if row.result else None,
    )


def provider_of(op: Operation, row: Transfer) -> Provider:
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    if provider is None:
        raise BucketWeaveError("ROUTE_UNAVAILABLE", operation_id=row.id, provider_id=row.provider_id)
    return provider


# Completing


def complete_upload(op: Operation, upload_id: str, *, caller_scope: str | None = None) -> Receipt:
    row = load(op, upload_id, caller_scope, "complete")
    if row.kind != "direct":
        raise BucketWeaveError("NOT_FOUND")
    if row.state == "issued":
        assert row.expires_at is not None
        if op.now() <= row.expires_at + TICKET_GRACE_MS:
            require_policy(op, row)
        row, error = _take_ticket(op, row)
        if error is not None:
            raise error
        return _Completion(op, row, provider_of(op, row)).run()
    if row.state == "committed":
        assert row.result is not None
        return Receipt.from_stored(row.result)
    if row.state in TERMINAL:
        raise BucketWeaveError("EXPIRED" if row.state == "expired" else "CONFLICT", operation_id=row.id)
    if row.lease_until > op.now():
        raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)
    if row.state != "verifying":
        raise BucketWeaveError("CONFLICT", "the ticket was never issued", operation_id=row.id)
    return finish(op, take_evidence(op, row), None)


def _take_ticket(op: Operation, row: Transfer) -> tuple[Transfer, BucketWeaveError | None]:
    """Lease an issued row, or end it when it is too late."""

    def work(tx: Tx) -> tuple[Transfer, BucketWeaveError | None]:
        now = op.now()
        repo.lock_gates(tx, {charge.scope for charge in row.charge_rows}, now)
        op.engine.guard_writes(tx)
        assert row.expires_at is not None
        if row.lease_until > now:
            raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)
        if now > row.expires_at + TICKET_GRACE_MS:
            return end_ticket(op, tx, row, now, "expired", "EXPIRED"), BucketWeaveError("EXPIRED", operation_id=row.id)
        lease = op.lease_until()
        changes = {"lease_owner": op.owner, "lease_until": lease, "next_at": lease}
        if row.lease_until:
            # Whoever held the lease may have sent a copy, which may still be on its way.
            dead = Sent(transfers.DEAD_COMPLETION.copy())
            return transfers.give_new_final_key(op, tx, row, now, dead, fence=row.fence + 1, **changes)
        return repo.take_lease(tx, row, op.owner, now, lease, next_at=lease), None

    try:
        return op.db.write(work, landed=lambda tx, result: transfers.arrived(tx, result[0]))
    except Moved:
        pass
    raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)


def end_ticket(op: Operation, tx: Tx, row: Transfer, now: int, state: str, code: str) -> Transfer:
    """`expired` or `aborted`. With a lease on it, somebody may have made the final copy. The gate is held."""
    copied = row.lease_until > 0 or row.state == "verifying"
    left = Leftover(final=copied, staging=True, late_write=copied and row.state != "verifying")
    fence = row.fence + 1 if row.lease_until else None
    # After a crash all that was reserved counts, because nobody can tell what was sent.
    sent = None if copied else transfers.sent_for(op, row)
    ended, _ = transfers.end(op, tx, row, now, state=state, last_error=code, left=left, sent=sent, fence=fence)
    return ended


class _Completion:
    def __init__(self, op: Operation, row: Transfer, provider: Provider) -> None:
        self.op = op
        self.row = row
        self.provider = provider
        self.backend = op.backend(provider)
        self.copied = False
        """A CopyObject was sent, so the final key cannot be used by another call."""

    def run(self) -> Receipt:
        op = self.op
        failure = None
        try:
            evidence = self._verify()
        except ProviderFailure as error:
            failure = error
        if failure is not None:
            if failure.failure_class == "quota":
                suspend_group(op, self.provider)
            raise self._leave(failure_error(failure, operation_id=self.row.id, provider_id=self.row.provider_id))
        row = store_evidence(op, self.row, evidence)
        op.engine.checkpoint("evidence")
        receipt = finish(op, row, op.sent(self.provider))
        op.emit("upload.completed", outcome="ok", key=row.logical_key, operation_id=row.id, bytes=row.size)
        return receipt

    def _verify(self) -> Evidence:
        stored = self._promote()
        final = self._head(self.row.physical_key)
        if final is None:
            raise ProviderFailure("transient")
        self._compare(final)
        sha256 = final.sha256
        if sha256 is None and self.row.sha256 is not None:
            sha256 = self._read_and_hash()
        if self.row.sha256 not in (None, sha256):
            raise self._refuse("sha256 differs from the declared one")
        return Evidence(final.etag or stored.etag, stored.version or final.version, sha256)

    def _promote(self) -> Stored:
        """Copy exactly the staging object that was looked at to the final key."""
        row = self.row
        staging = row.staging_key
        assert staging is not None
        for _ in range(COPY_ROUNDS):
            staged = self._head(staging)
            if staged is None:
                raise self._leave(BucketWeaveError("NOT_UPLOADED", operation_id=row.id))
            self._compare(staged)
            etag = staged.etag
            if etag is None:
                raise ProviderFailure("invalid")
            self._go_on()
            self.copied = True
            failure = None
            try:
                stored: Stored = self.op.call_again(
                    self.provider,
                    "write",
                    "copy",
                    lambda etag=etag: self.backend.copy(staging, row.physical_key, etag, row.content_type),  # type: ignore[misc]
                    self.op.config.retry.write_attempts_per_target,
                    # After any other failure the copy may have been made, and is not made to this key again.
                    ("connect", "throttled"),
                )
            except ProviderFailure as error:
                failure = error
            self.op.engine.checkpoint("uploaded")
            if failure is None:
                return stored
            if failure.status not in (404, 412):
                raise failure
        raise self._leave(BucketWeaveError("CONFLICT", "the upload was replaced meanwhile", operation_id=row.id))

    def _go_on(self) -> None:
        if self.op.stopped:
            raise self._leave(BucketWeaveError("TIMEOUT", operation_id=self.row.id))

    def _head(self, key: str) -> Head | None:
        self._go_on()
        attempts = self.op.config.retry.read_attempts
        head: Head | None = self.op.call_again(
            self.provider, "read", "head", lambda: self.backend.head(key, None), attempts
        )
        return head

    def _compare(self, head: Head) -> None:
        if head.size != self.row.stored_size:
            raise self._refuse("the size differs from the declared one")
        if head.content_type != self.row.content_type:
            raise self._refuse("the content type differs from the declared one")

    def _read_and_hash(self) -> str:
        op, key = self.op, self.row.physical_key
        op.sent(self.provider).egress += self.row.stored_size
        stream = op.call(self.provider, "read", "get", lambda: self.backend.get(key, 0, None, None))
        digest = hashlib.sha256()
        try:
            while chunk := read_chunk(stream, READ_CHUNK):
                self._go_on()
                digest.update(chunk)
        finally:
            stream.close()
        return digest.hexdigest()

    def _refuse(self, detail: str) -> BucketWeaveError:
        """The uploaded bytes are wrong for good."""
        error = BucketWeaveError("INTEGRITY", detail, operation_id=self.row.id, provider_id=self.row.provider_id)
        return reject(self.op, self.row, error, self.op.sent(self.provider), final=self.copied)

    def _leave(self, error: BucketWeaveError) -> BucketWeaveError:
        """The ticket stays valid."""
        if self.copied:
            return back_to_issued(self.op, self.row, error)
        op, row = self.op, self.row

        def work(tx: Tx) -> None:
            now = op.now()
            repo.lock_gates(tx, {charge.scope for charge in row.charge_rows}, now)
            assert row.expires_at is not None
            released = {"lease_owner": None, "lease_until": 0, "next_at": row.expires_at + TICKET_GRACE_MS}
            repo.move(tx, row, now, **released, last_error=error_of_open(row, error.code))
            # The reservation stays as it is for the next call; what this one sent comes on top.
            used = transfers.used_in(row, self.provider, op.sent(self.provider), transfers.NOTHING, now)
            repo.add_usage(tx, used, now)

        try:
            op.db.write(work)
        except (Moved, BucketWeaveError):
            return error  # the lease ends by itself
        op.all_settled()
        return error


# Aborting


def abort_upload(op: Operation, upload_id: str, *, caller_scope: str | None = None) -> TransferStatus:
    row = load(op, upload_id, caller_scope, "abort")
    if row.kind != "direct":
        raise BucketWeaveError("NOT_FOUND")
    if row.state == "committed":
        raise BucketWeaveError("CONFLICT", "the upload is already published", operation_id=row.id)
    if row.state in TERMINAL:
        return status_of(op, row)
    if row.state not in ("issued", "verifying"):
        raise BucketWeaveError("CONFLICT", "the ticket was never issued", operation_id=row.id)

    def work(tx: Tx) -> Transfer:
        now = op.now()
        repo.lock_gates(tx, {charge.scope for charge in row.charge_rows}, now)
        op.engine.guard_writes(tx)
        if row.lease_until > now:
            raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)
        return end_ticket(op, tx, row, now, "aborted", "CONFLICT")

    try:
        aborted = op.db.write(work, landed=transfers.arrived)
    except Moved:
        pass
    else:
        op.emit("upload.aborted", outcome="ok", key=row.logical_key, operation_id=row.id)
        return status_of(op, aborted)
    raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)
