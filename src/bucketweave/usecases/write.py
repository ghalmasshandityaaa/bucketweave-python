"""`put`: admission, upload with retries on other targets, evidence, publication (SPEC sections 7 and 9)."""

import re
from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import dataclass, replace
from functools import partial
from typing import Any, cast

from .. import _contract
from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Replica
from ..catalog.repository import Moved, Transfer
from ..domain import ids
from ..domain.config import Provider
from ..domain.errors import Action, BucketWeaveError, action_for, invalid_argument
from ..domain.model import Receipt
from ..domain.states import repeated, retry_delay
from ..domain.transform import upper_bound
from ..domain.windows import suspension
from ..ports import Head, ProviderFailure, Source, Stored
from . import transfers
from .body import MeteredBody, Stopped, Upload, UploadBody, WrongLength, tee
from .engine import Operation, Sent, failure_error
from .publish import Evidence, finish, store_evidence, take_evidence
from .sealing import Sealed, SealedBody
from .transfers import Admission, Intent, Leftover, arrived

DEFAULT_TYPE = "application/octet-stream"
CONTENT_TYPE = re.compile(r"[\x21-\x7e]([\x20-\x7e]{0,253}[\x21-\x7e])?")
MODES = {"put": "stream", "direct": "direct", "multipart": "multipart", "copy": "streamed-copy"}
CHUNK = 1 << 18


# Arguments


def check_texts(value: Mapping[str, str] | None, name: str) -> dict[str, str]:
    texts = dict(value or {})
    try:
        for key, text in texts.items():
            if not isinstance(key, str) or not isinstance(text, str):
                raise invalid_argument(name, "must be a mapping of strings")
            (key + text).encode()
    except UnicodeEncodeError:
        texts = {"": ""}
    if any(not key or "\0" in key + text for key, text in texts.items()):
        raise invalid_argument(name, "must have names that are not empty, and valid text without U+0000")
    return texts


def make_intent(
    op: Operation,
    kind: str,
    key: str,
    size: int,
    *,
    content_type: str = DEFAULT_TYPE,
    metadata: Mapping[str, str] | None = None,
    tags: Mapping[str, str] | None = None,
    sha256: str | None = None,
    if_absent: bool = False,
    if_revision: int | None = None,
    idempotency_token: str | None = None,
    caller_scope: str | None = None,
    providers: Sequence[str] | None = None,
    labels: Mapping[str, str] | None = None,
    part_size: int | None = None,
) -> Intent:
    ids.check_key(key)
    if not ids.is_size(size):
        raise invalid_argument("size", "must be an integer from 0 to 2**50")
    if not isinstance(content_type, str) or CONTENT_TYPE.fullmatch(content_type) is None:
        raise invalid_argument("content_type", "must be 1 to 255 printable ASCII characters")
    if sha256 is not None and (not isinstance(sha256, str) or ids.SHA256.fullmatch(sha256) is None):
        raise invalid_argument("sha256", "must be 64 lowercase hex digits")
    if idempotency_token is not None and (not isinstance(idempotency_token, str) or not idempotency_token):
        raise invalid_argument("idempotency_token", "must be a string and not empty")
    if isinstance(providers, str):
        raise invalid_argument("providers", "must be a list of ids")
    metadata, tags = check_texts(metadata, "metadata"), check_texts(tags, "tags")
    document = ids.request_document(kind, key, size, content_type, metadata, tags, sha256)
    return Intent(
        kind=kind,
        mode=MODES[kind],
        key=key,
        size=size,
        content_type=content_type,
        metadata=metadata,
        tags=tags,
        sha256=sha256,
        if_absent=if_absent,
        if_revision=if_revision,
        idem_key=ids.idempotency_key(kind, idempotency_token) if idempotency_token is not None else None,
        idem_fp=ids.sha256_hex(document) if idempotency_token is not None else None,
        caller_scope=hash_scope(caller_scope),
        providers=None if providers is None else tuple(providers),
        labels=check_texts(labels, "labels"),
        part_size=part_size,
    )


def hash_scope(caller_scope: str | None) -> str | None:
    if caller_scope is None:
        return None
    if not isinstance(caller_scope, str):
        raise invalid_argument("caller_scope", "must be a string")
    return ids.sha256_hex(caller_scope)


# Admission


def find_repeated(op: Operation, intent: Intent) -> tuple[Transfer, str] | None:
    """The row of an earlier call with the same token, and what to do with it."""
    if intent.idem_key is None:
        return None
    token = intent.idem_key
    row = op.db.read(lambda tx: repo.get_by_token(tx, op.namespace, token))
    if row is None:
        return None
    assert intent.idem_fp is not None
    try:
        action = repeated(
            intent.kind,
            intent.idem_fp,
            op.now(),
            row_fp=row.idem_fp,
            state=row.state,
            lease_until=row.lease_until,
            last_error=row.last_error,
            expires_at=row.expires_at,
            caller_scope=intent.caller_scope,
            row_scope=row.caller_scope,
        )
    except BucketWeaveError as error:
        code = error.code
    else:
        return row, action
    raise BucketWeaveError(code, operation_id=row.id)


def admit(op: Operation, intent: Intent, earlier: Transfer | None) -> Admission:
    """Reserve a target for a new operation, or for one that is taken over."""
    if earlier is not None and earlier.state != "retryable":
        earlier = abandon_expired(op, earlier)

    def work(tx: Tx) -> Admission:
        now = op.now()
        return transfers.place(op, tx, intent, now, transfers.enter(op, tx, now), earlier)

    try:
        admission = op.db.write(work, landed=lambda tx, made: arrived(tx, made.row))
    except Moved:
        pass
    except BucketWeaveError as error:
        if error.code == "NO_ELIGIBLE_PROVIDER":
            for provider_id, metric in op.exhausted.items():
                op.emit("quota.exhausted", outcome=metric, key=intent.key, provider_id=provider_id, code=error.code)
        raise
    else:
        warn(op, admission)
        op.engine.checkpoint("admitted")
        return admission
    raise BucketWeaveError("IN_PROGRESS")


def warn(op: Operation, admission: Admission) -> None:
    for provider_id, metric in admission.warnings:
        op.emit("quota.warning", outcome=metric, provider_id=provider_id, operation_id=admission.row.id)


def abandon_expired(op: Operation, row: Transfer) -> Transfer:
    """Take over a row without evidence whose lease ended: its bytes go to a cleanup row (SPEC section 9)."""

    def work(tx: Tx) -> Transfer:
        now = op.now()
        repo.lock_gates(tx, transfers.gates_of(op, row), now)
        op.engine.guard_writes(tx)
        reserved = row.state == "reserved"
        moved, _ = transfers.end(
            op,
            tx,
            row,
            now,
            state="retryable" if row.idem_key else "aborted",
            last_error=row.last_error or "TIMEOUT",
            # Without its ticket nobody could write to the target of a direct upload.
            left=Leftover(final=not (reserved and row.kind == "direct"), late_write=not reserved),
            sent=Sent() if reserved else None,
            fence=row.fence + 1,
        )
        return moved

    try:
        return op.db.write(work, landed=arrived)
    except Moved:
        pass
    raise BucketWeaveError("IN_PROGRESS", operation_id=row.id)


# Upload


@dataclass(frozen=True, slots=True)
class Failed:
    failure: ProviderFailure
    unknown: bool = False
    """The provider gave no answer; a late write may land."""
    other_bytes: bool = False
    """Something else is stored under the key, so the identity cannot be used again."""
    caller_wrong: bool = False
    """The body is not what the caller's SHA-256 says, so no other attempt can help."""


class Uncertain(Exception):
    def __init__(self, failure: ProviderFailure) -> None:
        super().__init__()
        self.failure = failure


def put(op: Operation, key: str, body: UploadBody, *, size: int | None = None, **options: Any) -> Receipt:
    upload = Upload(body, size)
    intent = make_intent(op, "put", key, upload.size, **options)
    op.authorize("write", key=key)
    if upload.data is not None and intent.sha256 is not None and ids.sha256_hex(upload.data) != intent.sha256:
        raise BucketWeaveError("INTEGRITY", "sha256: differs from the body")
    return write(op, intent, upload)


def answer_again(op: Operation, earlier: Transfer, action: str) -> Receipt | None:
    """The receipt of an earlier call with the same token, finished now if need be. None: it has to be written."""
    if action == "replay":
        assert earlier.result is not None
        return Receipt.from_stored(earlier.result)
    if earlier.state == "verifying":
        return replace(finish(op, take_evidence(op, earlier), None), replayed=True)
    return None


def write(op: Operation, intent: Intent, upload: Upload, attempts: "Callable[..., Put] | None" = None) -> Receipt:
    """Upload and publish, or go on with what an earlier call with the same token left. The caller authorised it."""
    attempts = attempts or Put
    found = find_repeated(op, intent)
    if found is not None and (receipt := answer_again(op, *found)) is not None:
        return receipt
    earlier = found[0] if found is not None else None
    if op.config.transforms is not None:
        intent = replace(intent, stored_size=upper_bound(intent.size, op.config.transforms.chunk))
    return attempts(op, intent, upload, admit(op, intent, earlier)).run()


@dataclass(slots=True)
class _Target:
    """One copy that is being written."""

    provider: Provider
    key: str
    tries: int = 0
    unknown: bool = False
    """An upload under the present identity got no answer, whatever a later one got: it may still land."""
    evidence: Evidence | None = None
    lost: bool = False
    """Given up; the write goes on without this copy."""


class Put:
    """The attempts of one write. The row changes its identity when it moves to other targets."""

    def __init__(self, op: Operation, intent: Intent, upload: Upload, admission: Admission) -> None:
        self.op = op
        self.intent = intent
        self.upload = upload
        self.body: Upload | Sealed = upload
        """What goes to the providers under the present identity."""
        self.tries = 0
        self.failures = 0
        self.failed_on: set[str] = set()
        self._take(admission)

    def _take(self, admission: Admission) -> None:
        self.row = admission.row
        copies: Sequence[Replica | Transfer] = admission.copies or (admission.row,)
        self.targets = []
        for copy in copies:
            provider = self.op.config.provider(copy.provider_id)
            assert provider is not None
            self.targets.append(_Target(provider, copy.physical_key))
        self.here = self.targets[0]

    @property
    def stored_size(self) -> int:
        return self.body.stored_size if isinstance(self.body, Sealed) else self.row.size

    def run(self) -> Receipt:
        op = self.op
        try:
            self._advance("transmitting")
            self._upload()
        except Uncertain as uncertain:
            failure = uncertain.failure
        else:
            if op.remaining() == 0:
                raise self._give_up("TIMEOUT")
            row = self._store_evidence()
            op.engine.checkpoint("evidence")
            return finish(op, row, op.sent(self._provider_of(row)))
        finally:
            if isinstance(self.body, Sealed):
                self.body.close()
        # Without a lease a call with the same token, or maintenance, can decide at once.
        with suppress(BucketWeaveError):
            self._advance(
                "uncertain",
                last_error="UNCERTAIN",
                lease_owner=None,
                lease_until=0,
                next_at=op.now(),
                final_after=op.now() + transfers.LATE_WRITE_MS,
            )
        op.emit("transfer.uncertain", outcome="failed", key=self.intent.key, operation_id=self.row.id, code="UNCERTAIN")
        raise failure_error(failure, code="UNCERTAIN", operation_id=self.row.id, provider_id=self.row.provider_id)

    def _provider_of(self, row: Transfer) -> Provider:
        return next(target.provider for target in self.targets if target.provider.id == row.provider_id)

    def _advance(self, state: str, **changes: Any) -> None:
        op, row = self.op, self.row
        try:
            self.row = op.db.write(lambda tx: repo.move(tx, row, op.now(), state=state, **changes), landed=arrived)
        except Moved:
            pass
        else:
            return
        raise BucketWeaveError("CONFLICT", "another process took the operation over", operation_id=row.id)

    def _upload(self) -> None:
        """Returns when enough copies are written, else the operation has ended by raising."""
        self._seal()
        if len(self.targets) > 1 and self._one_shot:
            while not self._fan_out():
                pass
            return
        while target := next((entry for entry in self.targets if not entry.evidence and not entry.lost), None):
            self.here = target
            result = self._attempt()
            first = next((entry.evidence for entry in self.targets if entry.evidence), None)
            if isinstance(result, Evidence) and first is not None and result.sha256 != first.sha256:
                # The body was read again for this copy, and is not the same any more.
                result = Failed(ProviderFailure("integrity"), other_bytes=True)
            if isinstance(result, Evidence):
                target.evidence = result
            elif not self._recover(result):
                target.lost = True

    @property
    def _one_shot(self) -> bool:
        """The body can be read once only, so all targets have to be served from the same reading."""
        if isinstance(self.body, Sealed):
            return self.body.once
        return not self.upload.factory

    def _seal(self) -> None:
        if self.op.config.transforms is None:
            return
        if isinstance(self.body, Sealed):
            self.body.close()
        error = None
        try:
            sealed = self.body = Sealed(self.op, self.upload, self.row.generation)
        except BucketWeaveError as problem:
            error = problem
        if error is not None:
            refusal = self._give_up(error.code, detail=error.detail)
            refusal.reasons, refusal.native_error = error.reasons, error.native_error
            raise refusal
        if sealed.error is not None:
            self._source_failed(sealed.error)

    # One attempt

    def _attempt(self) -> Evidence | Failed:
        op, target = self.op, self.here
        if op.stopped:
            raise self._give_up("TIMEOUT")
        self.tries += 1
        target.tries += 1
        body = self.body.open(op, target.provider.can("etagMd5"))
        try:
            answer = self._send(target, body, body.payload)
        finally:
            op.sent(target.provider).ingress += body.count
            body.close()
        op.engine.checkpoint("uploaded")
        if isinstance(answer, Stored):
            body.finish()
        if body.error is not None:
            self._source_failed(body.error)
        return self._judge(target, body, answer)

    def _send(self, target: _Target, body: MeteredBody | SealedBody, payload: Any) -> Stored | ProviderFailure:
        op, row = self.op, self.row
        writer = op.backend(target.provider)
        sha256 = None if isinstance(self.body, Sealed) else self.intent.sha256
        try:
            stored: Stored = op.call(
                target.provider,
                "write",
                "put",
                lambda: writer.put(target.key, payload, self.stored_size, row.content_type, sha256),
                body,
            )
        except ProviderFailure as failure:
            return failure
        return stored

    def _judge(
        self, target: _Target, body: MeteredBody | SealedBody, answer: Stored | ProviderFailure
    ) -> "Evidence | Failed":
        """Compare what was sent with what the provider says it has: Evidence, or Failed."""
        if isinstance(answer, ProviderFailure):
            return self._failed(target, answer, body)
        if not body.complete:
            return Failed(ProviderFailure("integrity"), other_bytes=True)
        evidence = Evidence(answer.etag, answer.version, body.sha256)
        if self.intent.sha256 not in (None, body.sha256):
            return Failed(ProviderFailure("integrity"), other_bytes=True, caller_wrong=True)
        if target.provider.can("etagMd5"):
            same = _is_md5(answer.etag, body.md5)
        else:
            head = self._head(target)
            same = head is not None and head.size == self.stored_size
        return evidence if same else Failed(ProviderFailure("integrity"), other_bytes=True)

    def _source_failed(self, error: BaseException) -> None:
        """The body itself is the problem, or the operation has to stop."""
        self.here.unknown = True
        if isinstance(error, Stopped):
            raise self._give_up("TIMEOUT")
        if isinstance(error, WrongLength):
            raise self._give_up("INTEGRITY", detail="the body is shorter or longer than declared")
        self._end("REPLAY_REQUIRED")
        raise error

    def _failed(self, target: _Target, failure: ProviderFailure, body: MeteredBody | SealedBody) -> Evidence | Failed:
        if failure.failure_class == "integrity":
            wrong = self.intent.sha256 is not None and body.complete and body.sha256 != self.intent.sha256
            return Failed(failure, other_bytes=True, caller_wrong=wrong)
        if failure.failure_class != "transient":
            return Failed(failure)
        target.unknown = True
        if self.op.stopped:
            return Failed(failure, unknown=True)
        head = self._head(target)
        if head is None:
            return Failed(failure, unknown=True)
        sent_whole = body.complete
        same = head.size == self.stored_size and (
            not sent_whole or not target.provider.can("etagMd5") or _is_md5(head.etag, body.md5)
        )
        if not same:
            return Failed(failure, unknown=True, other_bytes=True)
        return Evidence(head.etag, head.version, body.sha256 if sent_whole else self.intent.sha256)

    def _head(self, target: _Target) -> Head | None:
        """Look at what this attempt left under its own key. No answer: nobody knows."""
        op, provider = self.op, target.provider
        reader = op.backend(provider)
        attempts = op.config.retry.read_attempts
        failure = None
        try:
            head: Head | None = op.call_again(provider, "read", "head", lambda: reader.head(target.key, None), attempts)
            return head
        except ProviderFailure as error:
            failure = error
        raise Uncertain(failure)

    # Several targets, one stream

    def _fan_out(self) -> bool:
        """Send one reading of the body to all targets at the same time. False: it has to be done again, under the new
        identity that the row has now."""
        op = self.op
        if op.stopped:
            raise self._give_up("TIMEOUT")
        body = self.body.open(op, any(target.provider.can("etagMd5") for target in self.targets))
        for target in self.targets:
            target.tries += 1
        try:
            answers = tee(
                cast(Source, body.payload), [partial(self._send, target, body) for target in self.targets], CHUNK
            )
        finally:
            for target in self.targets:
                op.sent(target.provider).ingress += body.count
            body.close()
        op.engine.checkpoint("uploaded")
        body.finish()
        if body.error is not None:
            self._source_failed(body.error)
        for target, answer in zip(self.targets, answers, strict=True):
            if isinstance(answer, ProviderFailure) and answer.failure_class == "transient":
                target.unknown = True
        for target, answer in zip(self.targets, answers, strict=True):
            self.here = target
            try:
                result = self._judge(target, body, answer)
            except Uncertain as uncertain:
                if not self._can_lose_one:
                    raise
                result = Failed(uncertain.failure, unknown=True)
            if isinstance(result, Evidence):
                target.evidence = result
                continue
            target.unknown = target.unknown or result.unknown
            if self._can_lose_one:
                target.lost = True
            elif self.upload.factory:
                self._recover(replace(result, other_bytes=True))
                return False
            else:
                raise self._give_up("INTEGRITY" if result.caller_wrong else "REPLAY_REQUIRED", result.failure)
        return True

    @property
    def _can_lose_one(self) -> bool:
        """Whether the write still succeeds with one more copy missing."""
        config = self.op.config
        left = sum(not target.lost for target in self.targets) - 1
        return config.allow_deferred and left >= max(1, config.min_writes)

    # After a failed attempt

    def _recover(self, failed: Failed) -> bool:
        """Prepare the next attempt, or end the operation by raising. False: go on without this copy."""
        op, failure, target = self.op, failed.failure, self.here
        self.failures += 1
        target.unknown = target.unknown or failed.unknown
        failure_class = failure.failure_class
        action = action_for(
            failure_class,
            status=failure.status,
            upstream_code=failure.upstream_code,
            caller_checksum_wrong=failed.caller_wrong,
        )
        if failure_class == "quota":
            suspend_group(op, target.provider)
        spare = self._can_lose_one
        if action.same_target == "stop":
            if spare and not failed.caller_wrong:
                return False
            raise self._give_up(action.code, failure)
        if op.stopped:
            raise self._give_up("TIMEOUT", failure)
        if not self.body.replayable:
            raise self._give_up("REPLAY_REQUIRED", failure)
        if self.failures >= op.config.retry.write_attempts:
            if spare:
                return False
            raise self._give_up(action.code, failure)

        again_here = target.tries < op.config.retry.write_attempts_per_target
        if failure_class == "quota":
            if spare:
                return False
            same_group = {entry.id for entry in op.snapshot.enabled if entry.group == target.provider.group}
            self._move(self._avoid | same_group, action, failure)
            return True
        delay_first = failure_class == "throttled" and failure.retry_after_ms is not None
        if delay_first and not spare and self._move(self._avoid, action, failure, stay=again_here):
            return True
        if not again_here:
            if spare:
                return False
            self._move(self._avoid, action, failure)
            return True
        self._wait(failure)
        if op.stopped:
            raise self._give_up("TIMEOUT", failure)
        if failed.other_bytes or (isinstance(self.body, Sealed) and self.body.once):
            # The key holds other bytes, or must not be used for others: the same target gets the object under a new one
            avoid = self.failed_on - {target.provider.id}
            if len(self.targets) == 1:
                avoid = {entry.id for entry in op.config.providers} - {target.provider.id}
            self._move(avoid, action, failure)
            for moved in self.targets:
                if moved.provider.id == target.provider.id:
                    moved.tries = target.tries
        return True

    @property
    def _avoid(self) -> set[str]:
        return self.failed_on | {self.here.provider.id}

    def _wait(self, failure: ProviderFailure) -> None:
        op = self.op
        try:
            delay = retry_delay(self.failures - 1, op.engine.random(), failure.retry_after_ms, op.remaining())
        except BucketWeaveError:
            delay = None
        if delay is None:
            raise self._give_up("THROTTLED", failure)
        op.pause(delay)

    def _left(self) -> Leftover:
        untouched = frozenset(target.provider.fp for target in self.targets if not target.tries)
        sent = any(target.tries for target in self.targets)  # else there is nothing to delete
        return Leftover(final=sent, late_write=any(target.unknown for target in self.targets), untouched=untouched)

    def _move(self, avoid: set[str], action: Action, failure: ProviderFailure, stay: bool = False) -> bool:
        """Leave the present identity and reserve on targets outside of `avoid`.

        Without any the operation ends, or with `stay` everything is as before and the result is False.
        """
        op, row, intent = self.op, self.row, self.intent
        left = self._left()
        primary = op.config.provider(row.provider_id)
        assert primary is not None

        def work(tx: Tx) -> Admission:
            now = op.now()
            cursor = transfers.enter(op, tx, now, transfers.gates_of(op, row))
            free, _ = transfers.end(
                op,
                tx,
                row,
                now,
                state="retryable",
                last_error=action.code,
                left=left,
                sent=op.sent(primary),
            )
            placed = transfers.place(op, tx, intent, now, cursor, free, frozenset(avoid))
            # Both steps of the state machine, in one transaction.
            return replace(placed, row=repo.move(tx, placed.row, now, state="transmitting"))

        refusal = None
        try:
            admission = op.db.write(work, landed=lambda tx, made: arrived(tx, made.row))
        except Moved:
            refusal = BucketWeaveError("CONFLICT", "another process took the operation over", operation_id=row.id)
        except BucketWeaveError as error:
            refusal = error
        if refusal is not None:
            if refusal.code == "NO_ELIGIBLE_PROVIDER":
                if stay:
                    return False
                raise self._give_up(action.code, failure)
            if refusal.code == "CONFLICT" and refusal.operation_id is None:
                raise self._give_up("CONFLICT")  # the precondition does not hold any more
            raise refusal
        warn(op, admission)
        self.failed_on.add(self.here.provider.id)
        self._settled()
        self._take(admission)
        self._seal()
        return True

    def _end(self, code: str) -> None:
        """`aborted`, or `retryable` for a call with a token, and a cleanup row."""
        op, row = self.op, self.row
        primary = op.config.provider(row.provider_id)
        assert primary is not None

        def work(tx: Tx) -> None:
            now = op.now()
            repo.lock_gates(tx, transfers.gates_of(op, row), now)
            op.engine.guard_writes(tx)
            transfers.end(
                op,
                tx,
                row,
                now,
                state="retryable" if row.idem_key else "aborted",
                last_error=code,
                left=self._left(),
                sent=op.sent(primary),
            )

        try:
            op.db.write(work)
        except (Moved, BucketWeaveError):
            # The row keeps its lease end, and maintenance does the same later.
            return
        self._settled()

    def _settled(self) -> None:
        self.op.settled(*(target.provider for target in self.targets))

    def _give_up(
        self, code: str, failure: ProviderFailure | None = None, detail: str | None = None
    ) -> BucketWeaveError:
        self._end(code)
        provider_id = self.here.provider.id
        if failure is None:
            return BucketWeaveError(code, detail, operation_id=self.row.id, provider_id=provider_id)
        return failure_error(failure, code=code, detail=detail, operation_id=self.row.id, provider_id=provider_id)

    # Evidence

    def _store_evidence(self) -> Transfer:
        more: dict[str, Any] = {}
        if isinstance(self.body, Sealed):
            more = {"stored_size": self.stored_size, "transform": self.body.descriptor}
        healthy = [target for target in self.targets if target.evidence is not None]
        first = healthy[0]
        assert first.evidence is not None
        if any(target.unknown for target in healthy):
            # Should this not be published after all, a late write may land once its bytes are deleted.
            more["final_after"] = self.op.now() + transfers.LATE_WRITE_MS
        if len(self.targets) == 1:
            return store_evidence(self.op, self.row, first.evidence, **more)
        op, row = self.op, self.row
        lost = [target for target in self.targets if target.evidence is None]

        def change_copies(tx: Tx) -> dict[str, Any]:
            """Settle the copies that are missing. The first that was written is the primary."""
            now = op.now()
            repo.lock_gates(tx, transfers.gates_of(op, row), now)
            op.engine.guard_writes(tx)
            rows = {copy.target_fp: copy for copy in ext.copies_written_by(tx, row)}
            changes = dict(more)
            chosen = rows[first.provider.fp]
            if chosen.target_fp != row.target_fp:
                # Each keeps its own reservation, but that of the primary is in the transfer.
                where = ("provider_id", "target_fp", "physical_key", "charges")
                changes |= {name: getattr(chosen, name) for name in where}
                rows[row.target_fp] = replace(rows[row.target_fp], charges=row.charges)
                ext.change(tx, chosen, now, charges=repo.NO_CHARGES)
            deltas: transfers.Deltas = {}
            for target in lost:
                copy = rows[target.provider.fp]
                ext.remove(tx, copy)
                left = Leftover(final=True, late_write=target.unknown)
                given_up, cleanups = transfers.give_up_copy(op, row, copy, now, left, op.sent)
                deltas = transfers.merged(deltas, given_up)
                ext.add_rows(tx, cleanups)
            for target in healthy:
                assert target.evidence is not None
                ext.change(
                    tx,
                    rows[target.provider.fp],
                    now,
                    etag=target.evidence.etag,
                    provider_version=target.evidence.version,
                    stored_size=self.stored_size,
                )
            repo.add_usage(tx, deltas, now)
            return changes

        stored = store_evidence(op, row, first.evidence, change_copies)
        op.settled(*(target.provider for target in lost))
        return stored


def _is_md5(etag: str | None, md5: str | None) -> bool:
    return etag is not None and etag.strip('"').lower() == md5


def suspend_group(op: Operation, provider: Provider) -> None:
    """The provider says that the allowance is used up: no writes to the whole billing group for a while."""
    unknown = int(_contract.providers()["defaults"]["breaker"]["unknownQuotaSuspensionMs"])
    names = sorted(f"breaker:{entry.fp}:write" for entry in op.snapshot.enabled if entry.group == provider.group)

    def work(tx: Tx) -> str:
        now = op.now()
        op.engine.guard_writes(tx)
        used = {
            (metric, window): sum(amounts) + provider.external_usage.get(metric, 0)
            for (_, metric, window), amounts in transfers.used_by_limit(tx, [provider], now).items()
        }
        until, metric = suspension(now, provider.limits, used, unknown)
        for name in names:
            repo.set_cursor(tx, repo.SHARED, name, str(until), now)
        return metric

    metric = "unknown"
    # Only an optimisation: the next write would ask the provider again.
    with suppress(BucketWeaveError):
        metric = op.db.write(work)
    op.emit("quota.exhausted", outcome=metric, provider_id=provider.id, code="PROVIDER_QUOTA")
