"""`client.portability`: objects with their names and descriptions, out of a namespace and into another."""

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, Literal, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.errors import BucketWeaveError
from ..domain.model import ExportReport, ImportReport, JobInfo
from ..options import CallOptions
from ..usecases import jobs, portability
from ..usecases.body import UploadBody
from ..usecases.portability import ExportFolder, Sink

if TYPE_CHECKING:
    from ..client import Client

__all__ = ["AsyncPortability", "ExportFolder", "Portability"]


class Portability:
    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def export_objects(
        self,
        sink: Sink,
        *,
        prefix: str = "",
        after: str | None = None,
        max_objects: int | None = None,
        **call: Unpack[CallOptions],
    ) -> ExportReport:
        """Give every object to `sink(entry, stream)`, in the order of the keys. `ExportFolder` is such a sink.

        `entry.line` is its line for a manifest. The sink has to read the stream to its end, which checks the content.
        Not a view of one moment: an object that changes meanwhile is exported in one of its versions. `timeout_ms`
        counts for each object.
        """
        with self._engine.operation(**call) as op:
            return portability.export(op, sink, prefix=prefix, after=after, max_objects=max_objects)

    def import_objects(self, items: Iterable[tuple[Any, UploadBody]], **call: Unpack[CallOptions]) -> ImportReport:
        """Store pairs of a manifest entry (or its JSON line) and a body, as an `ExportFolder` gives them.

        A key that exists is never overwritten. So after an interruption the same call goes on.
        """
        with self._engine.operation(**call) as op:
            return portability.import_objects(op, items)

    def sync_one_way(
        self,
        source: "Client",
        *,
        name: str,
        conflict: Literal["skip", "fail"] = "skip",
        max_objects: int = 1000,
        max_bytes: int | None = None,
        source_call: CallOptions | None = None,
        **call: Unpack[CallOptions],
    ) -> JobInfo:
        """Copy new and changed objects of another client into this one. Call it until the state is `done`.

        A key that was changed here is a conflict and is never overwritten. Deletions are not carried over. Each copy
        has the metadata `bw-origin`, so that two such syncs in opposite directions do not go round in circles.
        """
        with self._engine.operation(**call) as op:
            op.origin = "import"
            turn = portability.sync(
                op,
                source._engine,
                source_call or {},
                name=name,
                conflict=conflict,
                max_objects=max_objects,
                max_bytes=max_bytes,
            )
            if conflict == "fail" and turn.job.last_error == "CONFLICT":
                raise BucketWeaveError(
                    "CONFLICT", "a key of the target has a change of its own", operation_id=turn.job.id
                )
            return jobs.info_of(turn.job, op.now())


class AsyncPortability(AsyncNamespace):
    """The sink, the items and `source` are used in a worker thread, so they are the synchronous ones."""

    export_objects = lifted("portability", Portability.export_objects)
    import_objects = lifted("portability", Portability.import_objects)
    sync_one_way = lifted("portability", Portability.sync_one_way)
