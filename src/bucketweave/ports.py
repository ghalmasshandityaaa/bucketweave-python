"""What the engine needs from a storage backend. A backend has the interfaces it can serve; a missing one counts as a
missing capability. Methods raise `ProviderFailure`; anything else they raise is treated as an unknown outcome."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from .domain.config import Provider, Timeouts
from .domain.errors import FailureClass


class ProviderFailure(Exception):
    """A classified answer. The text holds no URL or header; `native()` returns the exception of the SDK."""

    def __init__(
        self,
        failure_class: FailureClass,
        *,
        status: int | None = None,
        upstream_code: str | None = None,
        retry_after_ms: int | None = None,
        native: BaseException | None = None,
    ) -> None:
        super().__init__(failure_class)
        self.failure_class = failure_class
        self.status = status
        self.upstream_code = upstream_code
        self.retry_after_ms = retry_after_ms
        self.native: Callable[[], BaseException | None] = lambda: native


@dataclass(frozen=True, slots=True)
class Stored:
    etag: str | None = None
    version: str | None = None


@dataclass(frozen=True, slots=True)
class Head:
    size: int
    content_type: str | None = None
    etag: str | None = None
    version: str | None = None
    sha256: str | None = None
    """Lowercase hex, when the provider keeps a checksum of the whole object."""


class Source(Protocol):
    def read(self, size: int = -1, /) -> bytes: ...


class Stream(Source, Protocol):
    def close(self) -> None: ...


@runtime_checkable
class Writer(Protocol):
    def put(self, key: str, body: bytes | Source, size: int, content_type: str, sha256: str | None) -> Stored: ...


@runtime_checkable
class Reader(Protocol):
    def get(self, key: str, first: int, last: int | None, version: str | None) -> Stream:
        """The bytes from `first` to `last` inclusive; all of them for 0 and None.

        The stream may have the attributes `total`, the size of the whole object, and `etag`, both as the store gave
        them with this answer. They are compared with the catalog before a byte is handed out.
        """

    def head(self, key: str, version: str | None) -> Head | None:
        """None when there is no such object."""


@runtime_checkable
class Deleter(Protocol):
    def delete(self, key: str, version: str | None) -> None: ...

    def versions(self, key: str) -> list[str]:
        """Ids of every version and delete marker of exactly this key. Used with the capability `versionedBucket`."""


@runtime_checkable
class Copier(Protocol):
    def copy(self, source: str, target: str, if_match: str, content_type: str) -> Stored:
        """Fails with status 412 when the source has another ETag, and 404 when it is absent."""


@runtime_checkable
class Signer(Protocol):
    def presign_put(self, key: str, headers: Mapping[str, str], expires_in: int) -> str: ...

    def presign_get(self, key: str, version: str | None, response: Mapping[str, str], expires_in: int) -> str: ...

    def credentials_expire_at(self) -> int | None: ...


@dataclass(frozen=True, slots=True)
class Listed:
    key: str
    size: int
    etag: str | None = None


@dataclass(frozen=True, slots=True)
class ListedPage:
    items: tuple[Listed, ...]
    more: bool


@runtime_checkable
class Inspector(Protocol):
    def list(self, prefix: str, after: str, limit: int) -> ListedPage:
        """Up to `limit` keys with the prefix that sort after `after`, in the order of their UTF-8 bytes."""


@dataclass(frozen=True, slots=True)
class CorsRule:
    origins: tuple[str, ...]
    methods: tuple[str, ...]
    headers: tuple[str, ...] = ()
    max_age_seconds: int = 0


@dataclass(frozen=True, slots=True)
class BucketState:
    exists: bool
    versioning: bool | None = None
    """None: the store does not tell."""
    cors: tuple[CorsRule, ...] | None = None
    staging_expiry_days: int | None = None
    """What `expire_staging` has set for this target. None: nothing, or the store does not tell."""


@runtime_checkable
class Admin(Protocol):
    """Changes to the bucket itself. A method for something the store does not have fails with status 501."""

    def inspect_bucket(self) -> BucketState: ...

    def create_bucket(self) -> None: ...

    def delete_bucket(self) -> None:
        """Fails unless the bucket is empty."""

    def set_cors(self, rules: tuple[CorsRule, ...]) -> None: ...

    def set_versioning(self, enabled: bool) -> None: ...

    def expire_staging(self, prefix: str, days: int) -> None:
        """Let the store delete what lies below `prefix` after `days`. Other lifecycle rules stay."""


@dataclass(frozen=True, slots=True)
class StoredPart:
    number: int
    size: int
    etag: str


@runtime_checkable
class Multipart(Protocol):
    def begin_upload(self, key: str, content_type: str) -> str:
        """Open a session and return its id."""

    def put_part(self, key: str, upload_id: str, number: int, body: bytes | Source, size: int) -> str:
        """Returns the ETag. The same number again replaces the part."""

    def copy_part(
        self, key: str, upload_id: str, number: int, source: str, first: int, last: int, if_match: str | None
    ) -> str: ...

    def stored_parts(self, key: str, upload_id: str) -> list[StoredPart] | None:
        """All parts by number. None when there is no such session."""

    def complete_upload(self, key: str, upload_id: str, parts: Sequence[tuple[int, str]]) -> None:
        """Join (number, ETag) in this order. An error inside of an answer with status 200 is a failure too."""

    def abort_upload(self, key: str, upload_id: str) -> None:
        """No failure when there is no such session."""

    def uploads(self, key: str) -> list[str]:
        """Ids of the open sessions for exactly this key."""

    def presign_part(
        self, key: str, upload_id: str, number: int, headers: Mapping[str, str], expires_in: int
    ) -> str: ...


@runtime_checkable
class Locker(Protocol):
    def lock_until(self, key: str, version: str | None, mode: str, until: int) -> None:
        """Keep the object until this time (ms). `mode` is `governance` or `compliance`."""


@dataclass(frozen=True, slots=True)
class Driver:
    """A backend of your own: `drivers={"mem": Driver(MemoryBackend, {"put": True, ...})}`.

    `open` is called once per target when the client opens and must not contact the store.
    """

    open: Callable[[Provider, Timeouts], Any]
    capabilities: Mapping[str, bool] = field(default_factory=dict)


INTERFACE_OF: Mapping[str, type] = {
    "multipart": Multipart,
    "uploadPartCopy": Multipart,
    "objectLock": Locker,
    "put": Writer,
    "get": Reader,
    "head": Reader,
    "delete": Deleter,
    "copy": Copier,
    "copyIfMatch": Copier,
    "presignGet": Signer,
    "presignPut": Signer,
    "list": Inspector,
    "versioning": Admin,
    "lifecycle": Admin,
    "cors": Admin,
}


@dataclass(frozen=True, slots=True)
class AuthRequest:
    """What the authorizer decides about. It returns True to allow; raising denies."""

    principal: Any
    action: str
    namespace: str
    key: str | None = None
    prefix: str | None = None
    generation: str | None = None
    target_key: str | None = None
    """The destination, when `key` is the source of a copy or move."""
    attributes: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ContentCandidate:
    """Uploaded bytes that nobody can read yet. The content policy returns True to publish them."""

    namespace: str
    key: str
    generation: str
    size: int
    content_type: str
    sha256: str | None
    open: Callable[[], Stream] = field(repr=False)
