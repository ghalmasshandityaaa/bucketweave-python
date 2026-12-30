"""Keyword arguments of the public operations, shared by `Client` and `AsyncClient`."""

from collections.abc import Mapping, Sequence
from typing import Any, TypedDict


class CallOptions(TypedDict, total=False):
    timeout_ms: int
    """Deadline of the whole operation, retries included. For `get`: until the first byte."""
    principal: Any
    """Who asks. Handed to the authorizer; required when there is one."""
    attributes: Mapping[str, Any]
    """More for the authorizer."""


class WriteOptions(CallOptions, total=False):
    content_type: str
    metadata: Mapping[str, str]
    tags: Mapping[str, str]
    sha256: str
    """Lowercase hex. The write fails with INTEGRITY when the stored bytes have another one."""
    if_absent: bool
    if_revision: int
    idempotency_token: str
    providers: Sequence[str]
    """Only these provider ids may take the object."""
    labels: Mapping[str, str]
    """Only providers with these labels may take the object."""


class PutOptions(WriteOptions, total=False):
    size: int
    """Required unless the body is bytes."""


class PresignPutOptions(WriteOptions, total=False):
    expires_in: int
    """Seconds."""
    caller_scope: str
    """Binds the ticket to a caller: only `complete_upload` and `abort_upload` with the same text find it."""


class ScopeOptions(CallOptions, total=False):
    caller_scope: str


class ReadConditions(CallOptions, total=False):
    if_generation: str
    if_revision: int


class GetOptions(ReadConditions, total=False):
    start: int
    end: int
    """Inclusive."""
    suffix: int
    """The last n bytes."""
    if_none_match_generation: str
    hedge_after_ms: int
    """Ask a second copy when the first has not answered after this time, and take whichever is faster."""


class HeadOptions(ReadConditions, total=False):
    if_none_match_generation: str
    verify: bool
    """Also ask the provider."""


class PresignGetOptions(ReadConditions, total=False):
    expires_in: int
    """Seconds."""
    response_content_disposition: str
    response_content_type: str


class DeleteOptions(CallOptions, total=False):
    if_revision: int


class ListOptions(CallOptions, total=False):
    prefix: str
    delimiter: str
    limit: int
    cursor: str


class ExplainWriteOptions(CallOptions, total=False):
    direct: bool
    content_type: str
    tags: Mapping[str, str]
    providers: Sequence[str]
    labels: Mapping[str, str]


class CleanupOptions(CallOptions, total=False):
    max_ms: int
    max_items: int
    max_bytes: int
    concurrency: int
    dry_run: bool


class HealthOptions(CallOptions, total=False):
    probe: bool
