"""`client.catalog`: backup and restore of the database that knows where every object is, and moving it."""

import tempfile
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.config import DatabaseConfig
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import BackupReport, ObjectInfo, Page, RestoreReport, TransferReport, VerifyReport
from ..options import CallOptions, GetOptions, HeadOptions, ListOptions
from ..usecases import relocation, snapshots
from ..usecases.read import Download

if TYPE_CHECKING:
    from ..client import Client


class Catalog:
    def __init__(self, client: "Client") -> None:
        self._client = client
        self._engine = client._engine

    def backup(
        self, sink: Any, *, keys: Any = None, whole_database: bool = False, **call: Unpack[CallOptions]
    ) -> BackupReport:
        """Write a consistent snapshot of the namespace to a path or a binary stream.

        It names every object, so give it `keys` (a `LocalKeys` or your own key provider) unless its place is safe.
        With `whole_database` it has all namespaces, and the usage counters; that needs the action `admin`.
        """
        with self._engine.operation(**call) as op:
            return snapshots.backup(op, sink, keys=keys, whole=whole_database)

    def restore(
        self, source: Any, *, keys: Any = None, accept_loss: bool = False, **call: Unpack[CallOptions]
    ) -> RestoreReport:
        """Read a snapshot (bytes, a path or a binary stream) into an empty namespace or database.

        What happened after the snapshot is not in it, so nothing is deleted at the providers until `verify_restore`
        has looked for every object, or with `accept_loss` at once.
        """
        with self._engine.operation(**call) as op:
            return snapshots.restore(op, source, keys=keys, accept_loss=accept_loss)

    def verify_restore(
        self,
        *,
        accept_loss: bool = False,
        max_items: int = 1000,
        cursor: str | None = None,
        **call: Unpack[CallOptions],
    ) -> VerifyReport:
        """Ask the providers for the recorded copies: one request each. Call it with the cursor of its report until
        that is None. The counts are those of one call.

        Deletions begin again with the last page, unless a provider could not be reached for any of them: then start
        from the beginning. With `accept_loss` they begin again at once, and nothing is asked.
        """
        with self._engine.operation(**call) as op:
            return snapshots.verify_restore(op, accept_loss=accept_loss, max_items=max_items, cursor=cursor)

    def transfer_database(
        self, to: DatabaseConfig, *, wait_ms: int = 360_000, **call: Unpack[CallOptions]
    ) -> TransferReport:
        """Copy all namespaces into another database, compare every table, and close this one for writes for good.

        Reads go on meanwhile; writes fail with CATALOG_UNAVAILABLE from the beginning. Afterwards open your clients on
        the new database. After an interruption call it again: it goes on. `wait_ms` is for operations that had begun.
        A user of MySQL needs the privilege LOCK TABLES.
        """
        with self._engine.operation(**_long(call)) as op:
            return relocation.transfer(op, _where(to), wait_ms=wait_ms)

    def rollback_transfer(
        self, to: DatabaseConfig, *, wait_ms: int = 360_000, **call: Unpack[CallOptions]
    ) -> TransferReport | None:
        """Make this database the one in use again. What was written to the other since is copied back first; None
        when there was nothing. Close the clients of the other one before."""
        with self._engine.operation(**_long(call)) as op:
            return relocation.rollback(op, _where(to), wait_ms=wait_ms)


def _where(to: DatabaseConfig) -> Mapping[str, Any]:
    if not isinstance(to, Mapping):
        raise invalid_argument("to", "must be a mapping like the field `database`")
    return to


def _long(call: CallOptions) -> CallOptions:
    return {"timeout_ms": 86_400_000, **call}


class RecoveryReader:
    """Reads objects by a snapshot while the catalog database is lost. Made by `open_recovery`; close it after use."""

    def __init__(self, client: "Client", folder: Any, created_at: int) -> None:
        self._client = client
        self._folder = folder
        self.created_at = created_at
        """When the snapshot was made. Objects that were replaced since are not found."""

    def __enter__(self) -> "RecoveryReader":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def get(self, key: str, **options: Unpack[GetOptions]) -> Download:
        return self._client.get(key, **options)

    def head(self, key: str, **options: Unpack[HeadOptions]) -> ObjectInfo:
        return self._client.head(key, **options)

    def list(self, **options: Unpack[ListOptions]) -> Page:
        return self._client.list(**options)

    def close(self) -> None:
        self._client.close()
        self._folder.cleanup()


def open_recovery(
    config: Any, source: Any, *, keys: Any = None, max_age_ms: int | None = None, **call: Unpack[CallOptions]
) -> RecoveryReader:
    """Read objects by a snapshot, without the database. `config` is the one of the client; its `database` is not
    touched. The rows are kept in a private temporary file until `close`."""
    from ..client import Client

    folder = tempfile.TemporaryDirectory(prefix="bucketweave-recovery-", ignore_cleanup_errors=True)
    client = None
    try:
        # Its limits and events are those of the lost database, not of this copy.
        mine = {name: value for name, value in config.items() if name not in ("migrations", "content_policy")}
        client = Client({**mine, "database": {"path": f"{folder.name}/routes.sqlite3"}})  # type: ignore[typeddict-item]
        with client._engine.operation(**call) as op:
            op.trusted = True  # into a private file; the authorizer is asked for everything that is read from it
            report = snapshots.restore(op, source, keys=keys, accept_loss=False)
        age = client._engine.now() - report.created_at
        if max_age_ms is not None and age > max_age_ms:
            raise BucketWeaveError("CONFLICT", "the snapshot is older than max_age_ms")
        return RecoveryReader(client, folder, report.created_at)
    except BaseException:
        if client is not None:
            client.close()
        folder.cleanup()
        raise


class AsyncCatalog(AsyncNamespace):
    backup = lifted("catalog", Catalog.backup)
    restore = lifted("catalog", Catalog.restore)
    verify_restore = lifted("catalog", Catalog.verify_restore)
    transfer_database = lifted("catalog", Catalog.transfer_database)
    rollback_transfer = lifted("catalog", Catalog.rollback_transfer)
