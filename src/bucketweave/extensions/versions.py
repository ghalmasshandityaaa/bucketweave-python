"""`client.versions` keeps old versions, `client.retention` protects versions from deletion."""

from typing import TYPE_CHECKING, Literal, Unpack

from ..aio import AsyncDownload, AsyncNamespace, lifted
from ..domain.model import DeleteReceipt, ObjectInfo, PurgeReport, Receipt, VersionInfo
from ..options import CallOptions
from ..usecases import versions
from ..usecases.read import Download

if TYPE_CHECKING:
    from ..client import Client


class Versions:
    """While enabled, replacing and deleting keep the old bytes. They count until the version is removed."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def enable(self, **call: Unpack[CallOptions]) -> None:
        """For the whole namespace, in every process and engine that uses it."""
        self._switch("enabled", call)

    def suspend(self, **call: Unpack[CallOptions]) -> None:
        """New versions are not kept any more. Those that exist stay."""
        self._switch("suspended", call)

    def _switch(self, state: str, call: CallOptions) -> None:
        with self._engine.operation(**call) as op:
            op.authorize("admin")
            versions.switch(op, state)

    def list(
        self, key: str, *, limit: int = 100, before_revision: int | None = None, **call: Unpack[CallOptions]
    ) -> list[VersionInfo]:
        """Newest first. For the next page give the last revision as `before_revision`."""
        with self._engine.operation(**call) as op:
            op.authorize("version-read", key=key)
            return versions.list_versions(op, key, limit=limit, before_revision=before_revision)

    def head(self, key: str, generation: str, **call: Unpack[CallOptions]) -> ObjectInfo:
        with self._engine.operation(**call) as op:
            op.authorize("version-read", key=key, generation=generation)
            return versions.head_version(op, key, generation)

    def get(
        self,
        key: str,
        generation: str,
        *,
        start: int | None = None,
        end: int | None = None,
        suffix: int | None = None,
        **call: Unpack[CallOptions],
    ) -> Download:
        """The bytes of one version, as `client.get`."""
        with self._engine.operation(**call) as op:
            op.authorize("version-read", key=key, generation=generation)
            return versions.get_version(op, key, generation, start, end, suffix)

    def restore(
        self, key: str, generation: str, *, idempotency_token: str | None = None, **call: Unpack[CallOptions]
    ) -> Receipt:
        """Make a copy of an old version the current object."""
        with self._engine.operation(**call) as op:
            op.authorize("version-read", key=key, generation=generation)
            op.authorize("copy-destination", key=key)
            return versions.restore(op, key, generation, idempotency_token)

    def delete(self, key: str, generation: str, **call: Unpack[CallOptions]) -> DeleteReceipt:
        """Remove one version that is not current, or the marker of a delete, for good."""
        with self._engine.operation(**call) as op:
            op.authorize("permanent-delete", key=key, generation=generation)
            return versions.remove_version(op, key, generation)

    def purge(
        self,
        *,
        older_than_ms: int,
        keep_last: int = 0,
        prefix: str = "",
        max_items: int = 100,
        cursor: str | None = None,
        **call: Unpack[CallOptions],
    ) -> PurgeReport:
        """Remove versions that stopped being current so long ago, but the newest `keep_last` of every key."""
        with self._engine.operation(**call) as op:
            op.authorize("permanent-delete", prefix=prefix)
            return versions.purge(
                op, older_than_ms=older_than_ms, keep_last=keep_last, prefix=prefix, max_items=max_items, cursor=cursor
            )


class Retention:
    """A local policy: everything in this library that deletes bytes obeys it, also maintenance. Whoever has the
    credentials of the bucket is only stopped by `provider_enforced`."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def set(
        self,
        key: str,
        generation: str,
        *,
        mode: Literal["governance", "compliance"],
        until: int,
        provider_enforced: bool = False,
        **call: Unpack[CallOptions],
    ) -> VersionInfo:
        """Keep this version until a time in milliseconds. Shorter is possible for governance only, with the action
        `bypass-retention`."""
        with self._engine.operation(**call) as op:
            return versions.set_retention(
                op, key, generation, mode=mode, until=until, provider_enforced=provider_enforced
            )

    def set_legal_hold(self, key: str, generation: str, on: bool, **call: Unpack[CallOptions]) -> VersionInfo:
        """Keep this version until the hold is taken off, which needs the action `bypass-retention`."""
        with self._engine.operation(**call) as op:
            return versions.set_legal_hold(op, key, generation, on)


class AsyncVersions(AsyncNamespace):
    enable = lifted("versions", Versions.enable)
    suspend = lifted("versions", Versions.suspend)
    list = lifted("versions", Versions.list)
    head = lifted("versions", Versions.head)
    restore = lifted("versions", Versions.restore)
    delete = lifted("versions", Versions.delete)
    purge = lifted("versions", Versions.purge)

    async def get(
        self,
        key: str,
        generation: str,
        *,
        start: int | None = None,
        end: int | None = None,
        suffix: int | None = None,
        **call: Unpack[CallOptions],
    ) -> AsyncDownload:
        client = self._client

        def opened() -> Download:
            return client._open().versions.get(key, generation, start=start, end=end, suffix=suffix, **call)

        return AsyncDownload(client, await client._run(lambda download: download.close(), opened))


class AsyncRetention(AsyncNamespace):
    set = lifted("retention", Retention.set)
    set_legal_hold = lifted("retention", Retention.set_legal_hold)
