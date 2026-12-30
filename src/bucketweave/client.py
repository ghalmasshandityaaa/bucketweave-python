"""The synchronous client: puts the parts together and offers the public operations."""

from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any, Unpack

from .domain.config import ClientConfig, ConfigChange, diff_documents, effective_document, parse_config
from .domain.model import (
    DeleteReceipt,
    DownloadTicket,
    Inspection,
    Location,
    MaintenanceReport,
    ObjectInfo,
    Page,
    ProviderHealth,
    ReadDecision,
    Receipt,
    TransferStatus,
    UploadTicket,
    Usage,
    WriteDecision,
)
from .options import (
    CallOptions,
    CleanupOptions,
    DeleteOptions,
    ExplainWriteOptions,
    GetOptions,
    HeadOptions,
    HealthOptions,
    ListOptions,
    PresignGetOptions,
    PresignPutOptions,
    PutOptions,
    ScopeOptions,
)
from .usecases import direct, maintain, read, remove, report, write
from .usecases.body import UploadBody
from .usecases.engine import Engine, Operation
from .usecases.read import Download

if TYPE_CHECKING:
    from .extensions.admin import Admin
    from .extensions.audit import Audit
    from .extensions.catalog import Catalog
    from .extensions.copies import Copies
    from .extensions.drain import Drain
    from .extensions.imports import Imports
    from .extensions.jobs import Jobs
    from .extensions.lifecycle import Lifecycle
    from .extensions.metrics import Metrics
    from .extensions.multipart import Multipart
    from .extensions.outbox import Outbox
    from .extensions.portability import Portability
    from .extensions.replicas import Replicas, Scrub
    from .extensions.transforms import Cache, Transforms
    from .extensions.versions import Retention, Versions

CALL_OPTIONS = CallOptions.__annotations__.keys()


def validate_config(config: ClientConfig) -> None:
    """Raise INVALID_CONFIG, naming the field but not its value, unless a client could be made from this. No I/O."""
    parse_config(config)


def effective_config(config: ClientConfig) -> dict[str, Any]:
    """The configuration with presets and defaults applied, without secrets."""
    return effective_document(parse_config(config))


def diff_config(before: ClientConfig, after: ClientConfig) -> list[ConfigChange]:
    """What differs between two configurations once they are applied. Secrets only show that they changed."""
    old, new = parse_config(before), parse_config(after)
    changes = diff_documents(effective_document(old), effective_document(new))
    for entry in new.providers:
        previous = old.provider(entry.id)
        if previous is not None and "disabled" not in (previous.mode, entry.mode):
            path = f"providers.{entry.id}.credentials"
            if previous.credentials != entry.credentials and all(change.path != path for change in changes):
                changes.append(ConfigChange(path, "changed", "changed"))
    return changes


class Client:
    """Stores objects under stable keys, on whichever provider has room. Make one and share it between threads.

    Opening reads and migrates the catalog database, but contacts no provider. Every failure is a `BucketWeaveError`.
    """

    def __init__(self, config: ClientConfig) -> None:
        self._engine = Engine(config)

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"Client(namespace={self._engine.namespace!r})"

    def _operation(self, options: Mapping[str, Any]) -> tuple[AbstractContextManager[Operation], dict[str, Any]]:
        call = {name: value for name, value in options.items() if name in CALL_OPTIONS}
        rest = {name: value for name, value in options.items() if name not in CALL_OPTIONS}
        return self._engine.operation(**call), rest

    # Objects

    def put(self, key: str, body: UploadBody, **options: Unpack[PutOptions]) -> Receipt:
        """Store an object. `body` is bytes, a binary stream, an iterable of bytes, or a function that returns one.

        Bytes and a function can be sent again after a failure, a stream cannot: then it fails with REPLAY_REQUIRED.
        """
        operation, rest = self._operation(options)
        with operation as op:
            return write.put(op, key, body, **rest)

    def get(self, key: str, **options: Unpack[GetOptions]) -> Download:
        """Open an object for reading. `INTEGRITY` is raised at the end if the bytes are not the stored ones."""
        operation, rest = self._operation(options)
        with operation as op:
            return read.get(op, key, **rest)

    def head(self, key: str, **options: Unpack[HeadOptions]) -> ObjectInfo:
        """What the catalog knows of the object."""
        operation, rest = self._operation(options)
        with operation as op:
            return read.head(op, key, **rest)

    def exists(self, key: str, **options: Unpack[CallOptions]) -> bool:
        operation, _ = self._operation(options)
        with operation as op:
            return read.exists(op, key)

    def delete(self, key: str, **options: Unpack[DeleteOptions]) -> DeleteReceipt:
        """Delete the object at once for readers, and its bytes at the provider now or with the next maintenance."""
        operation, rest = self._operation(options)
        with operation as op:
            return remove.delete(op, key, **rest)

    def list(self, **options: Unpack[ListOptions]) -> Page:
        """Live objects in the order of their UTF-8 bytes."""
        operation, rest = self._operation(options)
        with operation as op:
            return read.list_objects(op, **rest)

    def locate(self, key: str, **options: Unpack[CallOptions]) -> Location:
        operation, _ = self._operation(options)
        with operation as op:
            return read.locate(op, key)

    # Links and direct upload

    def presign_get(self, key: str, **options: Unpack[PresignGetOptions]) -> DownloadTicket:
        """A link to the bytes at the provider. Whoever has it can read them until it expires."""
        operation, rest = self._operation(options)
        with operation as op:
            return read.presign_get(op, key, **rest)

    def presign_put(self, key: str, *, size: int, **options: Unpack[PresignPutOptions]) -> UploadTicket:
        """A ticket with which one file of exactly this size and type can be uploaded without your credentials.

        The object exists only after `complete_upload`.
        """
        operation, rest = self._operation(options)
        with operation as op:
            return direct.presign_put(op, key, size=size, **rest)

    def complete_upload(self, upload_id: str, **options: Unpack[ScopeOptions]) -> Receipt:
        """Check what was uploaded and publish it. Can be repeated; the receipt stays the same."""
        operation, rest = self._operation(options)
        with operation as op:
            return direct.complete_upload(op, upload_id, **rest)

    def abort_upload(self, upload_id: str, **options: Unpack[ScopeOptions]) -> TransferStatus:
        operation, rest = self._operation(options)
        with operation as op:
            return direct.abort_upload(op, upload_id, **rest)

    def transfer_status(self, operation_id: str, **options: Unpack[ScopeOptions]) -> TransferStatus:
        """What became of an operation, for example after UNCERTAIN."""
        operation, rest = self._operation(options)
        with operation as op:
            return direct.transfer_status(op, operation_id, **rest)

    # Insight

    def usage(self, **options: Unpack[CallOptions]) -> Usage:
        """What the catalog counted for each billing group. An estimate: the provider's invoice decides."""
        operation, _ = self._operation(options)
        with operation as op:
            return report.usage(op)

    def health(self, **options: Unpack[HealthOptions]) -> Sequence[ProviderHealth]:
        """What this process saw of its providers. With `probe=True` each one is asked."""
        operation, rest = self._operation(options)
        with operation as op:
            return report.health(op, **rest)

    def explain_write(self, key: str, *, size: int, **options: Unpack[ExplainWriteOptions]) -> WriteDecision:
        """Which provider a write would go to now, and why not to the others. Reserves nothing."""
        operation, rest = self._operation(options)
        with operation as op:
            return report.explain_write(op, key, size=size, **rest)

    def explain_read(self, key: str, **options: Unpack[CallOptions]) -> ReadDecision:
        operation, _ = self._operation(options)
        with operation as op:
            return read.explain_read(op, key)

    def inspect(self, **options: Unpack[CallOptions]) -> Inspection:
        operation, _ = self._operation(options)
        with operation as op:
            return report.inspect(op)

    # Upkeep

    def run_maintenance(self, **options: Unpack[CleanupOptions]) -> MaintenanceReport:
        """Finish or give up what was interrupted, delete what is due, and prune. Call it now and then, for example
        from a scheduled job: the library never starts it."""
        operation, rest = self._operation(options)
        with operation as op:
            return maintain.run_maintenance(op, **rest)

    def cleanup(self, **options: Unpack[CleanupOptions]) -> MaintenanceReport:
        """`run_maintenance` for deleted and abandoned bytes only."""
        operation, rest = self._operation(options)
        with operation as op:
            return maintain.run_maintenance(op, only_cleanup=True, **rest)

    def migrate(self, *features: str, **options: Unpack[CallOptions]) -> None:
        """Create or update the tables. Needed with `migrations: "manual"` only.

        Name the extensions whose tables are wanted too, such as `"versions"` or `"jobs"`.
        """
        self._engine.require_open()
        Operation(self._engine, **options).authorize("maintain")
        self._engine.migrate(features)

    def effective_config(self) -> dict[str, Any]:
        return effective_document(self._engine.snapshot.config)

    def reload(self, config: ClientConfig, **options: Unpack[CallOptions]) -> None:
        """Replace the configuration. Running operations finish with the one they began with. On an error nothing
        changes."""
        self._engine.require_open()
        Operation(self._engine, **options).authorize("maintain")
        self._engine.reload(config)

    # Extensions

    @property
    def versions(self) -> "Versions":
        from .extensions.versions import Versions

        return Versions(self)

    @property
    def retention(self) -> "Retention":
        from .extensions.versions import Retention

        return Retention(self)

    @property
    def replicas(self) -> "Replicas":
        from .extensions.replicas import Replicas

        return Replicas(self)

    @property
    def scrub(self) -> "Scrub":
        from .extensions.replicas import Scrub

        return Scrub(self)

    @property
    def multipart(self) -> "Multipart":
        from .extensions.multipart import Multipart

        return Multipart(self)

    @property
    def copies(self) -> "Copies":
        from .extensions.copies import Copies

        return Copies(self)

    @property
    def transforms(self) -> "Transforms":
        from .extensions.transforms import Transforms

        return Transforms(self)

    @property
    def cache(self) -> "Cache":
        from .extensions.transforms import Cache

        return Cache(self)

    @property
    def jobs(self) -> "Jobs":
        from .extensions.jobs import Jobs

        return Jobs(self)

    @property
    def outbox(self) -> "Outbox":
        from .extensions.outbox import Outbox

        return Outbox(self)

    @property
    def audit(self) -> "Audit":
        from .extensions.audit import Audit

        return Audit(self)

    @property
    def metrics(self) -> "Metrics":
        from .extensions.metrics import Metrics

        return Metrics(self)

    @property
    def admin(self) -> "Admin":
        from .extensions.admin import Admin

        return Admin(self)

    @property
    def catalog(self) -> "Catalog":
        from .extensions.catalog import Catalog

        return Catalog(self)

    @property
    def imports(self) -> "Imports":
        from .extensions.imports import Imports

        return Imports(self)

    @property
    def portability(self) -> "Portability":
        from .extensions.portability import Portability

        return Portability(self)

    @property
    def lifecycle(self) -> "Lifecycle":
        from .extensions.lifecycle import Lifecycle

        return Lifecycle(self)

    @property
    def drain(self) -> "Drain":
        from .extensions.drain import Drain

        return Drain(self)

    def close(self) -> None:
        """Close what the client opened, and wait for nothing. Your own handles stay open.

        An operation that still runs fails at its next step and stays recoverable, as after a crash.
        """
        self._engine.close()
