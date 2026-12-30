"""What the public operations return. `to_dict()` gives the portable JSON form of SPEC section 2."""

import json
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from typing import Any, ClassVar

from .ids import canonical_json
from .lifecycle import LifecycleRule


def _camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(part.capitalize() for part in rest)


class Portable:
    """Counts become decimal strings, because JSON numbers are not 64-bit everywhere; `_numbers` stay numbers."""

    __slots__ = ()
    _numbers: ClassVar[frozenset[str]] = frozenset()

    def to_dict(self) -> dict[str, Any]:
        document = {}
        for entry in fields(self):  # type: ignore[arg-type]
            value = getattr(self, entry.name)
            if value is not None:
                document[_camel(entry.name)] = _portable(value, entry.name in self._numbers)
        return document


def _portable(value: Any, number: bool) -> Any:
    if isinstance(value, Portable):
        return value.to_dict()
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value if number else str(value)
    if isinstance(value, tuple | list):
        return [_portable(entry, number) for entry in value]
    if isinstance(value, Mapping):
        return {name: _portable(entry, number) for name, entry in value.items()}
    return value


@dataclass(frozen=True, slots=True)
class Candidate(Portable):
    id: str
    eligible: bool
    reason: str
    available_bytes: int | None = None


@dataclass(frozen=True, slots=True)
class WriteDecision(Portable):
    _numbers = frozenset({"required_copies", "deferred"})

    operation: str
    policy: str
    policy_revision: str
    scope: str
    required_copies: int
    selected: tuple[str, ...]
    candidates: tuple[Candidate, ...]
    deferred: int | None = None
    reservation_created: bool = False


@dataclass(frozen=True, slots=True)
class ReadDecision(Portable):
    key: str
    generation: str
    revision: int
    provider_id: str
    readable: bool
    reason: str


@dataclass(frozen=True, slots=True)
class Receipt(Portable):
    """A published write."""

    key: str
    generation: str
    revision: int
    provider_id: str
    size: int
    stored_size: int
    content_type: str
    operation_id: str
    sha256: str | None = None
    etag: str | None = None
    copies: int = 1
    deferred: int = 0
    replayed: bool = False

    def stored(self) -> str:
        """The text of `transfers.result`, which every engine reads."""
        document = self.to_dict()
        del document["replayed"]
        return canonical_json(document)

    @classmethod
    def from_stored(cls, text: str) -> "Receipt":
        document = json.loads(text)
        return cls(
            key=document["key"],
            generation=document["generation"],
            revision=int(document["revision"]),
            provider_id=document["providerId"],
            size=int(document["size"]),
            stored_size=int(document["storedSize"]),
            content_type=document["contentType"],
            operation_id=document["operationId"],
            sha256=document.get("sha256"),
            etag=document.get("etag"),
            copies=int(document["copies"]),
            deferred=int(document["deferred"]),
            replayed=True,
        )


@dataclass(frozen=True, slots=True)
class DeleteReceipt(Portable):
    key: str
    deleted: bool
    revision: int
    physical: str
    """`deleted`, `pending`, `retained` or `none`."""
    operation_id: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class MoveReceipt(Receipt):
    """The new object, and what became of the old one."""

    source: DeleteReceipt
    """`deleted` is False when this call deleted nothing: the source was gone already, or was replaced since it was
    copied, or that cannot be ruled out."""


@dataclass(frozen=True, slots=True)
class ObjectInfo(Portable):
    _numbers = frozenset({"created_at", "updated_at"})

    key: str
    generation: str
    revision: int
    provider_id: str
    size: int
    content_type: str
    metadata: Mapping[str, str]
    tags: Mapping[str, str]
    created_at: int
    updated_at: int
    sha256: str | None = None
    etag: str | None = None


@dataclass(frozen=True, slots=True)
class Page(Portable):
    objects: tuple[ObjectInfo, ...]
    prefixes: tuple[str, ...]
    cursor: str | None = None


@dataclass(frozen=True, slots=True)
class Location(Portable):
    provider_id: str
    generation: str
    revision: int
    state: str


@dataclass(frozen=True, slots=True)
class SignedConstraints(Portable):
    content_length: int


@dataclass(frozen=True, slots=True)
class UploadTicket(Portable):
    """Give `to_dict()` to the client that uploads. The URL is a credential until `expires_at`."""

    _numbers = frozenset({"expires_at"})

    upload_id: str
    url: str = field(repr=False)
    headers: Mapping[str, str] = field(repr=False)
    signed_constraints: SignedConstraints
    expires_at: int
    max_bytes: int
    method: str = "PUT"


@dataclass(frozen=True, slots=True)
class DownloadTicket(Portable):
    """The URL is a credential until `expires_at`."""

    _numbers = frozenset({"expires_at"})

    url: str = field(repr=False)
    expires_at: int
    generation: str
    method: str = "GET"
    headers: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class TransferStatus(Portable):
    _numbers = frozenset({"attempt", "created_at", "updated_at", "expires_at"})

    operation_id: str
    kind: str
    key: str
    state: str
    """A state of SPEC section 6, or `cleanup-pending`: finished, but bytes of it are still to be deleted."""
    attempt: int
    generation: str
    provider_id: str
    created_at: int
    updated_at: int
    expires_at: int | None = None
    last_error: str | None = None
    receipt: Receipt | None = None


@dataclass(frozen=True, slots=True)
class UsageGroup(Portable):
    billing_group: str
    metric: str
    window: str
    committed: int
    reserved: int
    external: int
    max: int | None = None
    available: int | None = None


@dataclass(frozen=True, slots=True)
class Usage(Portable):
    """Counted by the catalog, not by the providers: an estimate. The provider's invoice decides."""

    _numbers = frozenset({"measured_at", "oldest_pending_at"})

    groups: tuple[UsageGroup, ...]
    """One for every limit of a billing group, and for its bytes and objects also without a limit."""
    logical_bytes: int
    live_objects: int
    pending_cleanup_bytes: int
    policy_revision: str
    measured_at: int
    confidence: str = "estimated"
    scope: str = "catalog"
    oldest_pending_at: int | None = None


@dataclass(frozen=True, slots=True)
class ProviderHealth(Portable):
    _numbers = frozenset({"throttled_until", "suspended_until"})

    id: str
    mode: str
    read: str
    """`closed` (healthy), `open` or `half-open`; the same for `write` and `delete`."""
    write: str
    delete: str
    throttled_until: int | None = None
    suspended_until: int | None = None
    reachable: bool | None = None
    """Only after a probe."""


@dataclass(frozen=True, slots=True)
class Inspection(Portable):
    _numbers = frozenset({"contract_version", "schema_version", "clock_offset_ms", "pool"})

    contract_version: int
    schema_version: int
    catalog_version: str
    dialect: str
    migrations: tuple[str, ...]
    features: tuple[str, ...]
    policy_revision: str
    clock_offset_ms: int
    pool: Mapping[str, int]
    warnings: tuple[str, ...] = ()
    """`EPHEMERAL_STORAGE`: the SQLite file is on a file system that a restart or a new container empties."""


@dataclass(frozen=True, slots=True)
class MaintenanceReport(Portable):
    _numbers = frozenset({"examined", "completed", "failed", "remaining", "due_later", "next_due_at"})

    examined: int = 0
    completed: int = 0
    failed: int = 0
    remaining: int = 0
    bytes_freed: int = 0
    due_later: int = 0
    truncated: bool = False
    next_due_at: int | None = None


@dataclass(frozen=True, slots=True)
class CopyInfo(Portable):
    """One physical copy of an object."""

    _numbers = frozenset({"verified_at"})

    provider_id: str
    state: str
    """`healthy`, `writing`, `missing` or `quarantined`. Only healthy copies are read."""
    stored_size: int
    etag: str | None = None
    verified_at: int | None = None
    """When its bytes were last read back and matched."""
    last_error: str | None = None


@dataclass(frozen=True, slots=True)
class VersionInfo(Portable):
    """One version of a key: an object, or the marker of a delete."""

    _numbers = frozenset({"noncurrent_at", "retain_until", "created_at"})

    key: str
    generation: str
    revision: int
    kind: str
    """`object` or `marker`."""
    current: bool
    size: int
    content_type: str
    metadata: Mapping[str, str]
    tags: Mapping[str, str]
    created_at: int
    sha256: str | None = None
    noncurrent_at: int | None = None
    retention_mode: str | None = None
    retain_until: int | None = None
    legal_hold: bool = False


@dataclass(frozen=True, slots=True)
class PurgeReport(Portable):
    _numbers = frozenset({"removed", "protected", "examined"})

    examined: int
    """Keys."""
    removed: int
    protected: int
    """Versions that retention or a legal hold keeps."""
    bytes_released: int
    cursor: str | None = None
    """Give it to the next call. None: every key was looked at."""


@dataclass(frozen=True, slots=True)
class KeyResult(Portable):
    key: str
    target_key: str
    outcome: str
    """What was done: `moved`, `copied` or `adopted`; else `skipped` or `failed`, with a code."""
    code: str | None = None


@dataclass(frozen=True, slots=True)
class CopyCheck(Portable):
    """What a check found in one copy."""

    provider_id: str
    outcome: str
    """`ok`, `quarantined`, `missing`, `unreachable`, `skipped` (no key to decrypt it), or `unknown`: the copies
    differ, and no hash was recorded that could tell which one is right."""
    code: str | None = None


@dataclass(frozen=True, slots=True)
class ScrubReport(Portable):
    _numbers = frozenset({"examined", "ok", "quarantined", "missing", "failed", "skipped"})

    examined: int = 0
    """Copies."""
    ok: int = 0
    quarantined: int = 0
    missing: int = 0
    failed: int = 0
    skipped: int = 0
    bytes: int = 0
    cursor: str | None = None
    """Give it to the next call. None: everything was looked at."""


@dataclass(frozen=True, slots=True)
class RewrapReport(Portable):
    _numbers = frozenset({"examined", "rewrapped", "failed"})

    examined: int
    rewrapped: int
    failed: int
    cursor: str | None = None


@dataclass(frozen=True, slots=True)
class MultipartSession(Portable):
    _numbers = frozenset({"part_count", "expires_at"})

    upload_id: str
    key: str
    size: int
    part_size: int
    part_count: int
    expires_at: int


@dataclass(frozen=True, slots=True)
class PartTicket(Portable):
    """Give `to_dict()` to whoever uploads the part. The URL is a credential until `expires_at`."""

    _numbers = frozenset({"number", "expires_at"})

    number: int
    url: str = field(repr=False)
    headers: Mapping[str, str] = field(repr=False)
    signed_constraints: SignedConstraints
    expires_at: int
    method: str = "PUT"


@dataclass(frozen=True, slots=True)
class PartInfo(Portable):
    _numbers = frozenset({"part_number"})

    part_number: int
    size: int
    uploaded: bool
    """False for a part that was signed and is not there yet."""
    etag: str | None = None
    sha256: str | None = None


@dataclass(frozen=True, slots=True)
class JobInfo(Portable):
    """Work in steps. `done`, `failed` and `skipped` count its items."""

    _numbers = frozenset({"done", "failed", "skipped", "next_at", "created_at", "updated_at", "attempt"})

    id: str
    kind: str
    state: str
    """`pending`, `running` (pending, and somebody works on it), `paused`, `done`, `failed` or `cancelled`."""
    params: Mapping[str, Any]
    done: int
    failed: int
    skipped: int
    bytes: int
    attempt: int
    """Failures in a row since the last progress."""
    next_at: int
    created_at: int
    updated_at: int
    position: str | None = None
    last_error: str | None = None
    key: str | None = None
    generation: str | None = None
    provider_id: str | None = None


@dataclass(frozen=True, slots=True)
class Event(Portable):
    _numbers = frozenset({"v", "at", "duration_ms"})

    id: str
    type: str
    at: int
    namespace: str
    outcome: str
    operation_id: str | None = None
    key_hash: str | None = None
    key: str | None = None
    generation: str | None = None
    revision: int | None = None
    provider_id: str | None = None
    duration_ms: int | None = None
    bytes: int | None = None
    code: str | None = None
    v: int = 1


@dataclass(frozen=True, slots=True)
class OutboxEvent(Portable):
    _numbers = frozenset({"attempt", "lease_until", "created_at"})

    id: str
    """The same on every delivery: what was handled once can be recognised by it."""
    type: str
    key: str
    sequence: int
    """The revision of the object. Orders the events of one key."""
    payload: Mapping[str, Any]
    body: str
    """The payload as it is stored, for signing and sending."""
    attempt: int
    fence: int
    """Goes back with `ack` and `reschedule`."""
    lease_until: int
    created_at: int
    last_error: str | None = None


@dataclass(frozen=True, slots=True)
class AuditEntry(Portable):
    _numbers = frozenset({"occurred_at"})

    seq: int
    occurred_at: int
    action: str
    outcome: str
    """`ok`, `denied` or `failed`."""
    details: Mapping[str, Any]
    prev_hash: str
    hash: str
    actor: str | None = None
    key: str | None = None
    generation: str | None = None
    revision: int | None = None
    provider_id: str | None = None
    operation_id: str | None = None
    code: str | None = None


@dataclass(frozen=True, slots=True)
class AuditReport(Portable):
    valid: bool
    rows: int
    head: str | None = None
    """Number and hash of the last good row."""
    first_bad_seq: int | None = None


@dataclass(frozen=True, slots=True)
class RequestMetrics(Portable):
    _numbers = frozenset({"p50_ms", "p95_ms", "p99_ms", "bounds_ms"})

    provider_id: str
    operation: str
    count: int
    failed: int
    outcomes: Mapping[str, int]
    """`ok` and the failure classes."""
    p50_ms: int | None
    """At most this long: the upper end of a bucket. None: longer than the last one."""
    p95_ms: int | None
    p99_ms: int | None
    bounds_ms: tuple[int, ...]
    buckets: tuple[int, ...]
    """Requests per bucket; one more than there are bounds, for what took longer."""


@dataclass(frozen=True, slots=True)
class BackupReport(Portable):
    _numbers = frozenset({"created_at"})

    namespace: str | None
    """None: the whole database."""
    created_at: int
    rows: int
    tables: Mapping[str, int]
    size: int
    sha256: str
    """Of the file."""
    encrypted: bool


@dataclass(frozen=True, slots=True)
class RestoreReport(Portable):
    _numbers = frozenset({"created_at"})

    namespace: str | None
    created_at: int
    """When the snapshot was made. Later changes are lost."""
    rows: int
    tables: Mapping[str, int]
    deletions_paused: bool
    """No bytes are deleted before `verify_restore`."""


@dataclass(frozen=True, slots=True)
class RestoreProblem(Portable):
    namespace: str
    key: str
    generation: str
    provider_id: str
    problem: str
    """`missing`, `unreachable` or `mismatched`."""


@dataclass(frozen=True, slots=True)
class VerifyReport(Portable):
    """Counts of copies, not of objects."""

    recoverable: int
    missing: int
    unreachable: int
    mismatched: int
    problems: tuple[RestoreProblem, ...]
    """The first 1000."""
    deletions_resumed: bool
    cursor: str | None = None
    """Where the next call goes on, None after the last copy."""


@dataclass(frozen=True, slots=True)
class TransferReport(Portable):
    """What was copied to another database."""

    rows: int
    tables: Mapping[str, int]
    resumed: bool
    """It went on where an interrupted one had stopped."""


@dataclass(frozen=True, slots=True)
class UpstreamObject(Portable):
    key: str
    size: int
    etag: str | None
    kind: str
    """`managed`: a row of the catalog is about it. `foreign`: below the managed prefix, but without a row. `external`:
    not written by the library."""


@dataclass(frozen=True, slots=True)
class UpstreamPage(Portable):
    items: tuple[UpstreamObject, ...]
    cursor: str | None = None


@dataclass(frozen=True, slots=True)
class ExportedObject(Portable):
    """One line of the manifest of an export."""

    _numbers = frozenset({"created_at"})

    key: str
    generation: str
    revision: int
    size: int
    content_type: str
    metadata: Mapping[str, str]
    tags: Mapping[str, str]
    created_at: int
    sha256: str | None = None

    @property
    def line(self) -> str:
        return canonical_json(self.to_dict()) + "\n"

    @classmethod
    def parse(cls, line: str | bytes) -> "ExportedObject":
        """Raises ValueError, KeyError or TypeError when it is no such line."""
        found = json.loads(line)
        return cls(
            key=found["key"],
            generation=found["generation"],
            revision=int(found["revision"]),
            size=int(found["size"]),
            content_type=found["contentType"],
            metadata=dict(found["metadata"]),
            tags=dict(found["tags"]),
            created_at=int(found["createdAt"]),
            sha256=found.get("sha256"),
        )


@dataclass(frozen=True, slots=True)
class ExportReport(Portable):
    objects: int
    bytes: int
    last_key: str | None
    """Give it as `after` to go on."""
    finished: bool


@dataclass(frozen=True, slots=True)
class ImportReport(Portable):
    imported: int
    unchanged: int
    """The same content was there already."""
    failed: tuple["KeyResult", ...]
    """Also keys that exist with other content: they are never overwritten."""


@dataclass(frozen=True, slots=True)
class LifecycleAction(Portable):
    rule: str
    kind: str
    """`delete` the object, or `delete-version` for good."""
    key: str
    generation: str
    revision: int
    size: int
    protected: bool
    """Under retention or legal hold: it will stay."""


@dataclass(frozen=True, slots=True)
class LifecyclePlan:
    """What the rules would remove. Nothing was changed."""

    rules: tuple[LifecycleRule, ...]
    actions: tuple[LifecycleAction, ...]
    examined: int
    planned_at: int
    cursor: str | None = None
    """There is more: give it to the next `plan`."""


@dataclass(frozen=True, slots=True)
class LifecycleResult(Portable):
    action: LifecycleAction
    outcome: str
    """`deleted`, `retained`, `changed` (no longer what was planned) or `failed`."""
    code: str | None = None


@dataclass(frozen=True, slots=True)
class DrainState(Portable):
    """What is still on a provider."""

    provider_id: str
    routes: int
    """Objects whose first copy is there."""
    versions: int
    """Old versions."""
    replicas: int
    """Further copies."""
    transfers: int
    """Writes and tickets that are under way."""
    cleanups: int
    """Deletions that are due or wait."""
    bytes: int
    cleanup_bytes: int
    blocked: int
    """Versions that the provider keeps until their retention ends."""

    @property
    def objects(self) -> int:
        return self.routes + self.versions + self.replicas

    @property
    def empty(self) -> bool:
        return not (self.objects or self.transfers or self.cleanups)


@dataclass(frozen=True, slots=True)
class DrainPlan(Portable):
    state: DrainState
    estimated_cost: int | None = None
    """Nano-USD for reading here and writing there. None: a price is not configured."""
