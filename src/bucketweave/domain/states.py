"""Transfer states, leases, idempotency, retry delays and tickets (SPEC sections 6, 7, 9 and 11)."""

import base64
from collections.abc import Mapping
from dataclasses import dataclass

from .errors import BucketWeaveError

NEXT: Mapping[str, frozenset[str]] = {
    "reserved": frozenset({"transmitting", "issued", "aborted", "retryable"}),
    "transmitting": frozenset({"verifying", "uncertain", "retryable", "aborted"}),
    "issued": frozenset({"verifying", "expired", "aborted", "rejected"}),
    "verifying": frozenset({"committed", "superseded", "rejected", "uncertain", "aborted", "issued"}),
    "uncertain": frozenset({"verifying", "retryable", "aborted"}),
    "retryable": frozenset({"reserved", "aborted"}),
    "pending": frozenset({"done"}),
}
TERMINAL = ("committed", "superseded", "rejected", "expired", "aborted", "done")
GUARD_HEADER = "x-amz-copy-source-if-match"
GUARD_VALUE = '"bw-never"'


def may_change(old: str, new: str) -> bool:
    return new in NEXT.get(old, ())


def repeated(
    operation: str,
    idem_fp: str,
    now: int,
    *,
    row_fp: str | None,
    state: str,
    lease_until: int,
    last_error: str | None,
    expires_at: int | None,
    caller_scope: str | None = None,
    row_scope: str | None = None,
) -> str:
    """What a second call with the same token does: `replay`, `take-over` or `sign-again`; else it fails.

    `finish`: the upload has arrived, so it is published first, and then the call fails with CONFLICT.
    """
    if (row_fp, row_scope) != (idem_fp, caller_scope):
        raise BucketWeaveError("IDEMPOTENCY_MISMATCH")
    if state == "committed":
        if operation == "direct":
            raise BucketWeaveError("CONFLICT")
        return "replay"
    if state in TERMINAL:
        raise BucketWeaveError(last_error or "CONFLICT")
    if lease_until > now:
        raise BucketWeaveError("IN_PROGRESS")
    if state == "issued":
        if expires_at is None or expires_at <= now:
            raise BucketWeaveError("EXPIRED")
        return "sign-again"
    return "finish" if state == "verifying" and operation in ("direct", "multipart") else "take-over"


def backoff(attempt: int, u: float, base: int, cap: int) -> int:
    ceiling = min(cap, base * 2 ** min(attempt, 40))
    return int(u * (ceiling + 1))


def retry_delay(attempt: int, u: float, retry_after: int | None = None, remaining: int | None = None) -> int:
    if retry_after is not None and remaining is not None and retry_after > remaining:
        raise BucketWeaveError("THROTTLED", cause="throttled", retry_after_ms=retry_after)
    return max(backoff(attempt, u, 100, 2000), retry_after or 0)


def catalog_delay(attempt: int, u: float) -> int:
    return backoff(attempt, u, 10, 200)


def cleanup_delay(attempt: int) -> int:
    return min(3_600_000, 30_000 * 2 ** min(attempt, 20))


def is_what_was_copied(
    *,
    given_generation: str | None,
    generation: str,
    sha256: str | None,
    size: int,
    updated_at: int,
    copied_sha256: str | None,
    copied_size: int,
    copy_created_at: int,
) -> bool:
    """Whether the live source of a move that is repeated provably is what the move copied, so that it may be deleted.

    `given_generation` is in the fingerprint of the token, so it is the one that was copied.
    """
    if given_generation is not None:
        return generation == given_generation
    same = sha256 is not None and (sha256, size) == (copied_sha256, copied_size)
    return same and updated_at <= copy_created_at


@dataclass(frozen=True, slots=True)
class TicketHeaders:
    signed: Mapping[str, str]
    """Everything the signature covers besides `host`."""
    public: Mapping[str, str]
    """What the uploader has to send; the browser adds the length itself."""


def ticket_headers(
    size: int, content_type: str, sha256: str | None, *, checksum_supported: bool, headers_enforced: bool
) -> TicketHeaders:
    public = {"content-type": content_type}
    if sha256 is not None and checksum_supported:
        public["x-amz-checksum-sha256"] = base64.b64encode(bytes.fromhex(sha256)).decode()
    if not headers_enforced:
        public[GUARD_HEADER] = GUARD_VALUE
    return TicketHeaders({"content-length": str(size), **public}, public)
