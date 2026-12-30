"""Uploads in parts: a session that several processes can fill, also after a restart (EXTENSIONS section 5)."""

import hashlib
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from typing import Any, TypeVar

from .. import _contract
from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Part
from ..catalog.repository import Moved, Transfer
from ..domain import ids
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import MultipartSession, PartInfo, PartTicket, Receipt, SignedConstraints, TransferStatus
from ..domain.states import TERMINAL, retry_delay, ticket_headers
from ..domain.windows import missing_part, part_count, part_length
from ..ports import Head, ProviderFailure, StoredPart
from . import generations, transfers
from .body import Stopped, Upload, UploadBody, WrongLength
from .direct import load, provider_of, signed_seconds, status_of
from .engine import Operation, Sent, failure_error, read_chunk
from .publish import (
    Evidence,
    check_mark,
    error_of_open,
    finish,
    finish_arrived,
    require_policy,
    store_evidence,
    take_evidence,
)
from .read import check_range, find_route
from .remove import sweep_after_commit
from .transfers import TICKET_GRACE_MS, Leftover, arrived
from .write import DEFAULT_TYPE, admit, find_repeated, make_intent

T = TypeVar("T")
MIB = 1 << 20
SMALLEST_PART = 5 * MIB
LARGEST_PART = 5 << 30
MOST_PARTS = 10_000
USUAL_PART = 8 * MIB


def usual_part_size(size: int) -> int:
    """8 MiB, or as many whole MiB as the number of parts asks for."""
    return max(USUAL_PART, -(-size // (MOST_PARTS * MIB)) * MIB)


def session_of(row: Transfer) -> MultipartSession:
    assert row.part_size is not None
    assert row.expires_at is not None
    count = part_count(row.size, row.part_size)
    return MultipartSession(row.id, row.logical_key, row.size, row.part_size, count, row.expires_at)


def begin(
    op: Operation,
    key: str,
    *,
    size: int,
    part_size: int | None = None,
    content_type: str = DEFAULT_TYPE,
    sha256: str | None = None,
    metadata: Mapping[str, str] | None = None,
    tags: Mapping[str, str] | None = None,
    if_absent: bool = False,
    if_revision: int | None = None,
    idempotency_token: str | None = None,
    caller_scope: str | None = None,
    providers: Sequence[str] | None = None,
    labels: Mapping[str, str] | None = None,
    expires_in: int | None = None,
) -> MultipartSession:
    if type(size) is not int or size < 1:
        raise invalid_argument("size", "must be an integer from 1; use put for an empty object")
    chosen = usual_part_size(size) if part_size is None else part_size
    if type(chosen) is not int or not SMALLEST_PART <= chosen <= LARGEST_PART or part_count(size, chosen) > MOST_PARTS:
        raise invalid_argument("part_size", "must be 5 MiB to 5 GiB and give at most 10000 parts")
    bounds = _contract.providers()["defaults"]["multipart"]
    expires_in = bounds["sessionSeconds"] if expires_in is None else expires_in
    if type(expires_in) is not int or expires_in < 1:
        raise invalid_argument("expires_in", "must be an integer from 1 (seconds)")
    intent = make_intent(
        op,
        "multipart",
        key,
        size,
        content_type=content_type,
        sha256=sha256,
        metadata=metadata,
        tags=tags,
        if_absent=if_absent,
        if_revision=if_revision,
        idempotency_token=idempotency_token,
        caller_scope=caller_scope,
        providers=providers,
        labels=labels,
        part_size=chosen,
    )
    op.authorize("write", key=key)
    transfers.check_one_copy(op.config, "put")
    if op.config.transforms is not None:
        raise BucketWeaveError("UNSUPPORTED", "a multipart upload would not be encrypted: use put")
    op.engine.activate("parts")
    found = find_repeated(op, intent)
    earlier = None
    if found is not None:
        earlier, action = found
        if action == "sign-again":
            return session_of(earlier)
        if action == "replay":
            raise BucketWeaveError("CONFLICT", "the upload is already published", operation_id=earlier.id)
        if action == "finish":
            raise finish_arrived(op, earlier)
        if earlier.state != "retryable":
            abort_unknown(op, earlier)
    row = admit(op, intent, earlier).row
    provider = provider_of(op, row)
    expires_at = op.now() + min(expires_in, bounds["maxSessionSeconds"]) * 1000
    upload_id = _create(op, row, provider)
    changes = {
        "expires_at": expires_at,
        "next_at": expires_at + TICKET_GRACE_MS,
        "remote_upload_id": upload_id,
        "last_error": check_mark(op),
    }
    try:
        issued = op.db.write(
            lambda tx: repo.move(tx, row, op.now(), state="issued", lease_owner=None, lease_until=0, **changes),
            landed=arrived,
        )
    except Moved:
        pass
    else:
        op.emit("upload.issued", outcome="ok", key=key, operation_id=row.id, provider_id=provider.id, bytes=size)
        return session_of(issued)
    raise BucketWeaveError("CONFLICT", "another process took the operation over", operation_id=row.id)


def _create(op: Operation, row: Transfer, provider: Provider) -> str:
    backend = op.backend(provider)
    failure = None
    try:
        upload_id: str = op.call_again(
            provider,
            "write",
            "multipart_begin",
            lambda: backend.begin_upload(row.physical_key, row.content_type),
            op.config.retry.write_attempts_per_target,
            ("connect", "throttled"),
        )
        op.engine.checkpoint("created")
        return upload_id
    except ProviderFailure as error:
        failure = error
    refusal = failure_error(failure, operation_id=row.id, provider_id=row.provider_id)
    if failure.failure_class == "transient":
        # The session may exist, and nobody knows its id. The lease ends, and maintenance looks for it.
        raise refusal

    def work(tx: Tx) -> None:
        repo.lock_gates(tx, transfers.gates_of(op, row), op.now())
        op.engine.guard_writes(tx)
        state = "retryable" if row.idem_key else "aborted"
        left = Leftover(final=False)
        transfers.end(op, tx, row, op.now(), state=state, last_error=refusal.code, left=left, sent=op.sent(provider))

    with suppress(Moved, BucketWeaveError):  # else the lease ends, and maintenance does the same
        op.db.write(work)
        op.settled(provider)
    raise refusal


def abort_unknown(op: Operation, row: Transfer) -> None:
    """A crash between creating the session upstream and storing its id."""
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    if provider is None or not provider.can("multipart"):
        return
    backend = op.backend(provider)

    def work() -> None:
        for upload_id in _ask(op, provider, "list", lambda: backend.uploads(row.physical_key)):
            _ask(op, provider, "multipart_abort", lambda known=upload_id: backend.abort_upload(row.physical_key, known))  # type: ignore[misc]

    _translated(op, row, work)
    op.record_sent(provider)


def _ask(op: Operation, provider: Provider, operation: str, request: Callable[[], T]) -> T:
    kind = "read" if operation in ("list", "head") else "write"
    return op.call_again(provider, kind, operation, request, op.config.retry.read_attempts)


def _translated(op: Operation, row: Transfer, work: Callable[[], T]) -> T:
    failure = None
    try:
        return work()
    except ProviderFailure as error:
        failure = error
    op.record_all_sent()
    raise failure_error(failure, operation_id=row.id, provider_id=row.provider_id)


# Sessions


def _open_session(op: Operation, upload_id: str, caller_scope: str | None, action: str) -> tuple[Transfer, Provider]:
    row = load(op, upload_id, caller_scope, action)
    if row.kind != "multipart":
        raise BucketWeaveError("NOT_FOUND")
    if row.state != "issued":
        code = "EXPIRED" if row.state == "expired" else "CONFLICT"
        raise BucketWeaveError(code, "the upload is not open any more", operation_id=row.id)
    assert row.expires_at is not None
    if op.now() > row.expires_at:
        raise BucketWeaveError("EXPIRED", operation_id=row.id)
    return row, provider_of(op, row)


def _check_part(row: Transfer, number: int, size: int | None) -> int:
    assert row.part_size is not None
    expected = part_length(row.size, row.part_size, number) if type(number) is int else None
    if expected is None:
        raise invalid_argument("part_number", f"must be an integer from 1 to {part_count(row.size, row.part_size)}")
    if size is not None and (type(size) is not int or size != expected):
        raise invalid_argument("size", f"must be {expected} for part {number}")
    return expected


def _store_part(op: Operation, row: Transfer, number: int, size: int, etag: str | None, sha256: str | None) -> bool:
    """Write the row of a part, unless the session has ended meanwhile. True when it replaced another."""

    def work(tx: Tx) -> bool:
        now = op.now()
        locked = repo.get_transfer(tx, op.namespace, row.id, lock=True)
        op.engine.guard_writes(tx)
        if locked is None or locked.state != "issued":
            raise BucketWeaveError("CONFLICT", "the upload is not open any more", operation_id=row.id)
        if locked.lease_until > now:
            raise BucketWeaveError("IN_PROGRESS", "the upload is being completed", operation_id=row.id)
        known = any(part.part_number == number for part in ext.list_parts(tx, row.id))
        ext.put_row(tx, Part(row.id, number, size, etag, sha256, now, now))
        return known

    return op.db.write(work)


def sign_part(
    op: Operation,
    upload_id: str,
    number: int,
    *,
    size: int | None = None,
    sha256: str | None = None,
    expires_in: int | None = None,
    caller_scope: str | None = None,
) -> PartTicket:
    row, provider = _open_session(op, upload_id, caller_scope, "presign-write")
    if not provider.can("presignPut"):
        raise BucketWeaveError("UNSUPPORTED", "the provider has no presignPut: use upload_part")
    size = _check_part(row, number, size)
    if sha256 is not None and (not isinstance(sha256, str) or ids.SHA256.fullmatch(sha256) is None):
        raise invalid_argument("sha256", "must be 64 lowercase hex digits")
    headers = ticket_headers(
        size,
        "",
        sha256,
        checksum_supported=provider.can("checksumSha256"),
        headers_enforced=provider.can("signedHeadersEnforced"),
    )
    public = {name: value for name, value in headers.public.items() if name != "content-type"}
    backend = op.backend(provider)

    def sign() -> tuple[str, int]:
        assert row.expires_at is not None
        seconds = min(signed_seconds(op, provider, expires_in), max(1, (row.expires_at - op.now()) // 1000))
        signed = {"content-length": str(size), **public}
        url = backend.presign_part(row.physical_key, row.remote_upload_id, number, signed, seconds)
        return url, op.now() + seconds * 1000

    url, expires_at = _translated(op, row, sign)
    if _store_part(op, row, number, size, None, sha256):
        # The first upload of a part is counted with the session, a second one is not.
        op.sent(provider).operations["multipart_part"] += 1
        op.record_sent(provider)
    return PartTicket(number, url, public, SignedConstraints(size), expires_at)


def upload_part(
    op: Operation,
    upload_id: str,
    number: int,
    body: UploadBody,
    *,
    size: int | None = None,
    caller_scope: str | None = None,
) -> PartInfo:
    row, provider = _open_session(op, upload_id, caller_scope, "write")
    upload = Upload(body, _check_part(row, number, size) if size is None and not isinstance(body, bytes) else size)
    size = _check_part(row, number, upload.size)
    backend, with_md5 = op.backend(provider), provider.can("etagMd5")
    tries = 0
    while True:
        tries += 1
        sent = upload.open(op, with_md5)
        failure = None
        try:
            etag: str = op.call(
                provider,
                "write",
                "multipart_part",
                lambda sent=sent: backend.put_part(row.physical_key, row.remote_upload_id, number, sent.payload, size),  # type: ignore[misc]
                sent,
            )
        except ProviderFailure as error:
            failure = error
        finally:
            op.sent(provider).ingress += sent.count
            sent.close()
        if sent.error is not None:
            op.record_sent(provider)
            if isinstance(sent.error, Stopped):
                raise BucketWeaveError("TIMEOUT", operation_id=row.id)
            if isinstance(sent.error, WrongLength):
                raise BucketWeaveError("INTEGRITY", "the body is shorter or longer than declared", operation_id=row.id)
            raise sent.error
        # An answer before the end of the body says nothing about what comes after.
        if failure is None and (not sent.complete or (with_md5 and etag.strip('"').lower() != sent.md5)):
            failure = ProviderFailure("integrity")
        if failure is None:
            break
        again = failure.failure_class in ("connect", "transient", "throttled", "integrity") and upload.replayable
        if not again or tries >= op.config.retry.write_attempts or op.stopped:
            op.record_sent(provider)
            raise failure_error(failure, operation_id=row.id, provider_id=provider.id)
        op.pause(retry_delay(tries - 1, op.engine.random(), failure.retry_after_ms or 0))
    # A part that arrives after `complete` began is refused here, and is not in the object.
    new = not _store_part(op, row, number, size, etag, sent.sha256)
    if new:
        # Counted with the session: one request and its bytes for every part.
        op.sent(provider).operations["multipart_part"] -= 1
        op.sent(provider).ingress -= size
    op.record_sent(provider)
    return PartInfo(number, size, True, etag, sent.sha256)


def copy_part(
    op: Operation,
    upload_id: str,
    number: int,
    source: str,
    *,
    start: int | None = None,
    end: int | None = None,
    if_generation: str | None = None,
    caller_scope: str | None = None,
) -> PartInfo:
    """A part from an object that has a copy on the same target, without moving its bytes through this process."""
    ids.check_key(source, "source")
    row, provider = _open_session(op, upload_id, caller_scope, "write")
    op.authorize("copy-source", key=source)
    route = find_route(op, source, if_generation=if_generation)
    found = op.db.read(lambda tx: generations.find_generation(op, tx, source, route.generation, lock=False))
    copy = next((copy for copy in found.healthy if copy.target_fp == provider.fp), None) if found else None
    if copy is None or route.transform is not None or not provider.can("uploadPartCopy"):
        raise BucketWeaveError(
            "UNSUPPORTED", "needs an unencrypted copy on the target of the upload: read it and use upload_part"
        )
    check_range(start, end, None)
    span = range(route.size) if (start, end) == (None, None) else ids.resolve_range(route.size, start=start, end=end)
    size, backend = _check_part(row, number, len(span)), op.backend(provider)

    def ask() -> str:
        etag: str = _ask(
            op,
            provider,
            "multipart_part",
            lambda: backend.copy_part(
                row.physical_key, row.remote_upload_id, number, copy.physical_key, span.start, span.stop - 1, copy.etag
            ),
        )
        return etag

    etag = _translated(op, row, ask)
    if not _store_part(op, row, number, size, etag, None):
        op.sent(provider).operations["multipart_part"] -= 1
    op.record_sent(provider)
    return PartInfo(number, size, True, etag)


def _upstream(op: Operation, row: Transfer, provider: Provider) -> dict[int, StoredPart] | None:
    backend = op.backend(provider)
    found: list[StoredPart] | None = _ask(
        op, provider, "list", lambda: backend.stored_parts(row.physical_key, row.remote_upload_id)
    )
    return None if found is None else {part.number: part for part in found}


def list_parts(op: Operation, upload_id: str, *, caller_scope: str | None = None) -> list[PartInfo]:
    """What the provider has, which also covers parts that were uploaded with a signed URL."""
    row, provider = _open_session(op, upload_id, caller_scope, "read")
    stored = _translated(op, row, lambda: _upstream(op, row, provider)) or {}
    op.record_sent(provider)
    known = {part.part_number: part for part in op.db.read(lambda tx: ext.list_parts(tx, row.id))}
    listed = []
    for number in sorted(known.keys() | stored.keys()):
        there, here = stored.get(number), known.get(number)
        same = there is not None and here is not None and here.etag == there.etag
        size = there.size if there else here.size if here else 0
        sha256 = here.sha256 if same and here is not None else None
        listed.append(PartInfo(number, size, there is not None, there.etag if there else None, sha256))
    return listed


def resume(
    op: Operation, upload_id: str, *, caller_scope: str | None = None
) -> tuple[MultipartSession, list[PartInfo]]:
    """An open session with the parts that are there, to go on after a restart."""
    row, _ = _open_session(op, upload_id, caller_scope, "read")
    parts = list_parts(op, upload_id, caller_scope=caller_scope)
    return session_of(row), parts


# Completing


def complete(op: Operation, upload_id: str, *, caller_scope: str | None = None) -> Receipt:
    row = load(op, upload_id, caller_scope, "complete")
    if row.kind != "multipart":
        raise BucketWeaveError("NOT_FOUND")
    if row.state == "committed":
        assert row.result is not None
        return Receipt.from_stored(row.result)
    if row.state in TERMINAL:
        raise BucketWeaveError("EXPIRED" if row.state == "expired" else "CONFLICT", operation_id=row.id)
    if row.lease_until > op.now():
        raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)
    if row.state == "verifying":
        return finish(op, take_evidence(op, row), None)
    if row.state != "issued":
        raise BucketWeaveError("CONFLICT", "the upload was never open", operation_id=row.id)
    assert row.expires_at is not None
    if op.now() > row.expires_at + TICKET_GRACE_MS:
        raise BucketWeaveError("EXPIRED", operation_id=row.id)
    require_policy(op, row)
    provider = provider_of(op, row)
    leased = _lease(op, row)
    refusal = None
    try:
        evidence, sent = _complete(op, leased, provider)
    except ProviderFailure as failure:
        refusal = failure_error(failure, operation_id=row.id, provider_id=provider.id)
    except BucketWeaveError as error:
        refusal = error
    if refusal is not None:
        _give_back(op, leased, refusal.code)
        op.record_sent(provider)
        raise refusal
    verified = store_evidence(op, leased, evidence)
    op.engine.checkpoint("evidence")
    receipt = finish(op, verified, sent)
    op.emit("upload.completed", outcome="ok", key=row.logical_key, operation_id=row.id, bytes=row.size)
    return receipt


def _lease(op: Operation, row: Transfer) -> Transfer:
    lease = op.lease_until()

    def work(tx: Tx) -> Transfer:
        now = op.now()
        _count_dead(op, tx, row, now)
        op.engine.guard_writes(tx)
        return repo.take_lease(tx, row, op.owner, now, lease, next_at=lease)

    try:
        return op.db.write(work, landed=arrived)
    except Moved:
        pass
    raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)


def _count_dead(op: Operation, tx: Tx, row: Transfer, now: int) -> None:
    """The requests that are reserved for a `complete`, when one crashed. Nobody can tell which it has sent."""
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    if row.lease_owner is not None and provider is not None:
        repo.lock_gates(tx, transfers.gates_of(op, row), now)
        dead = Sent(Counter(multipart_complete=1, head=1))
        repo.add_usage(tx, transfers.used_in(row, provider, dead, transfers.NOTHING, now), now)


def _give_back(op: Operation, row: Transfer, code: str) -> None:
    """The session stays open."""
    assert row.expires_at is not None
    next_at = row.expires_at + TICKET_GRACE_MS
    free: dict[str, Any] = {"lease_owner": None, "lease_until": 0, "next_at": next_at}
    free["last_error"] = error_of_open(row, code)
    try:
        op.db.write(lambda tx: repo.move(tx, row, op.now(), **free))
    except (Moved, BucketWeaveError):
        return  # the lease ends by itself


def _complete(op: Operation, row: Transfer, provider: Provider) -> tuple[Evidence, Sent]:
    backend = op.backend(provider)
    known = op.db.read(lambda tx: ext.list_parts(tx, row.id))
    stored = _upstream(op, row, provider)
    if stored is not None:
        parts = _checked(row, known, stored)
        op.engine.checkpoint("listed")
        failure = None
        try:
            op.call(
                provider,
                "write",
                "multipart_complete",
                lambda: backend.complete_upload(row.physical_key, row.remote_upload_id, parts),
            )
        except ProviderFailure as error:
            failure = error
        op.engine.checkpoint("uploaded")
        if failure is not None and failure.failure_class not in ("transient", "missing"):
            raise failure
    # Without an upstream session it was completed before, and the answer or the process was lost.
    head: Head | None = _ask(op, provider, "head", lambda: backend.head(row.physical_key, None))
    if head is None:
        if stored is not None and failure is not None:
            raise failure
        raise BucketWeaveError("CONFLICT", "the provider does not have the upload any more", operation_id=row.id)
    if head.size != row.size:
        raise BucketWeaveError("INTEGRITY", "the size differs from the declared one", operation_id=row.id)
    sha256 = head.sha256
    if sha256 is None and row.sha256 is not None:
        sha256 = _hash(op, row, provider)
    if row.sha256 not in (None, sha256):
        raise BucketWeaveError("INTEGRITY", "sha256 differs from the declared one", operation_id=row.id)
    return Evidence(head.etag, head.version, sha256), session_sent(op, row, provider, known)


def _checked(row: Transfer, known: list[Part], stored: Mapping[int, StoredPart]) -> list[tuple[int, str]]:
    """Compare the parts of the catalog with those of the provider. The part numbers and ETags to complete with."""

    def wrong(code: str, what: str) -> BucketWeaveError:
        return BucketWeaveError(code, what, operation_id=row.id)

    assert row.part_size is not None
    present = {part.part_number for part in known if part.part_number in stored}
    if (missing := missing_part(row.size, row.part_size, present)) is not None:
        raise wrong("NOT_UPLOADED", f"part {missing} is missing")
    for part in known:
        found = stored[part.part_number]
        if part.etag is not None and part.etag.strip('"') != found.etag.strip('"'):
            raise wrong("INTEGRITY", f"part {part.part_number} was replaced behind the catalog: upload it again")
        if found.size != part.size:
            raise wrong("INTEGRITY", f"part {part.part_number} has another size: upload it again")
    return [(part.part_number, stored[part.part_number].etag) for part in known]


def _hash(op: Operation, row: Transfer, provider: Provider) -> str:
    backend = op.backend(provider)
    op.sent(provider).egress += row.stored_size
    stream = op.call(provider, "read", "get", lambda: backend.get(row.physical_key, 0, None, None))
    digest = hashlib.sha256()
    try:
        while chunk := read_chunk(stream, MIB):
            if op.stopped:
                raise BucketWeaveError("TIMEOUT", operation_id=row.id)
            digest.update(chunk)
    finally:
        stream.close()
    return digest.hexdigest()


def session_sent(op: Operation, row: Transfer, provider: Provider, parts: Sequence[Part]) -> Sent:
    """What the whole session sent. Replaced parts were counted when they were sent."""
    now = op.sent(provider)
    before = Counter(multipart_begin=1, multipart_part=len(parts))
    return Sent(now.operations + before, now.ingress + sum(part.size for part in parts), now.egress)


# Ending without an object


def abort(op: Operation, upload_id: str, *, caller_scope: str | None = None) -> TransferStatus:
    row = load(op, upload_id, caller_scope, "abort")
    if row.kind != "multipart":
        raise BucketWeaveError("NOT_FOUND")
    if row.state == "committed":
        raise BucketWeaveError("CONFLICT", "the upload is already published", operation_id=row.id)
    if row.state in TERMINAL:
        return status_of(op, row)
    if row.lease_until > op.now():
        raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)
    if row.state not in ("issued", "verifying"):
        raise BucketWeaveError("CONFLICT", "the upload was never open", operation_id=row.id)
    ended = _close(op, row, "aborted", "CONFLICT")
    op.emit("upload.aborted", outcome="ok", key=row.logical_key, operation_id=row.id)
    return status_of(op, ended)


def expire(op: Operation, row: Transfer) -> None:
    """Maintenance: a session that is over, or one whose `complete` crashed and that can still be completed."""
    assert row.expires_at is not None
    if op.now() >= row.expires_at + TICKET_GRACE_MS:
        _close(op, row, "expired", "EXPIRED")
        return
    ends = row.expires_at + TICKET_GRACE_MS
    free = {"fence": row.fence + 1, "lease_owner": None, "lease_until": 0, "next_at": ends}

    def work(tx: Tx) -> None:
        now = op.now()
        _count_dead(op, tx, row, now)
        op.engine.guard_writes(tx)
        repo.move(tx, row, now, **free)

    with suppress(Moved):  # somebody else took it
        op.db.write(work)


def _close(op: Operation, row: Transfer, state: str, code: str) -> Transfer:
    """End the session in the catalog, so that nothing of it can be published. Its parts go to a cleanup row, and count
    until the provider has confirmed that they are gone."""
    provider = op.snapshot.provider(row.provider_id, row.target_fp)

    def work(tx: Tx) -> tuple[Transfer, list[Transfer]]:
        now = op.now()
        repo.lock_gates(tx, transfers.gates_of(op, row), now)
        op.engine.guard_writes(tx)
        _count_dead(op, tx, row, now)
        sent = session_sent(op, row, provider, ext.list_parts(tx, row.id)) if provider is not None else None
        held = row.lease_owner is not None
        # Whoever had the lease may have sent a `complete` that is still on its way.
        left = Leftover(final=True, late_write=held and row.state == "issued")
        fence = row.fence + 1 if held else None
        return transfers.end(op, tx, row, now, state=state, last_error=code, left=left, sent=sent, fence=fence)

    try:
        ended, cleanups = op.db.write(work, landed=lambda tx, result: arrived(tx, result[0]))
    except Moved:
        pass
    else:
        op.all_settled()
        for cleanup in cleanups:
            sweep_after_commit(op, cleanup)
        return ended
    raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)
