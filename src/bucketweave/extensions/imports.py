"""`client.imports`: objects that are in a bucket already."""

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Literal, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.model import JobInfo, KeyResult, UpstreamPage
from ..options import CallOptions
from ..usecases import imports, jobs

if TYPE_CHECKING:
    from ..client import Client

Ownership = Literal["external", "managed"]


class Imports:
    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def scan(
        self,
        provider_id: str,
        *,
        prefix: str = "",
        cursor: str | None = None,
        limit: int = 1000,
        **call: Unpack[CallOptions],
    ) -> UpstreamPage:
        """What is in the bucket, and which of it the catalog knows. Changes nothing."""
        with self._engine.operation(**call) as op:
            return imports.scan(op, provider_id, prefix=prefix, cursor=cursor, limit=limit)

    def adopt(
        self,
        provider_id: str,
        keys: Iterable[str] | Mapping[str, str],
        *,
        ownership: Ownership = "external",
        **call: Unpack[CallOptions],
    ) -> list[KeyResult]:
        """Record upstream objects where they are, without copying. A mapping gives them other keys here.

        The bytes of an `external` object are never deleted by the library, those of a `managed` one like its own. A key
        that exists is not replaced: its result has the code CONFLICT, and so has an object that any namespace of this
        database refers to. A content policy is asked first; what it refuses is not adopted, and stays as it is.
        """
        with self._engine.operation(**call) as op:
            return imports.bring(op, provider_id, keys, "adopt", ownership)

    def import_copy(
        self, provider_id: str, keys: Iterable[str] | Mapping[str, str], **call: Unpack[CallOptions]
    ) -> list[KeyResult]:
        """Copy upstream objects into new managed ones. The originals stay as they are."""
        with self._engine.operation(**call) as op:
            return imports.bring(op, provider_id, keys, "copy")

    def start(
        self,
        provider_id: str,
        *,
        prefix: str = "",
        mode: Literal["adopt", "copy"] = "adopt",
        ownership: Ownership = "external",
        **call: Unpack[CallOptions],
    ) -> JobInfo:
        """Bring everything below a prefix, with `client.run_maintenance()` or `client.jobs.run()`."""
        with self._engine.operation(**call) as op:
            job = imports.start(op, provider_id, prefix=prefix, mode=mode, ownership=ownership)
            return jobs.info_of(job, op.now())


class AsyncImports(AsyncNamespace):
    scan = lifted("imports", Imports.scan)
    adopt = lifted("imports", Imports.adopt)
    import_copy = lifted("imports", Imports.import_copy)
    start = lifted("imports", Imports.start)
