"""`client.replicas`: several copies of an object on independent providers. `client.scrub`: are they still right?"""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.model import CopyCheck, CopyInfo, JobInfo, ScrubReport
from ..options import CallOptions
from ..usecases import jobs, replicas, scrub

if TYPE_CHECKING:
    from ..client import Client


class Replicas:
    """New objects get the `copies` of the configuration. This is for objects that have fewer, or too many."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def list(self, key: str, **call: Unpack[CallOptions]) -> Sequence[CopyInfo]:
        """The copies of the current object, in the order in which they are read."""
        with self._engine.operation(**call) as op:
            op.authorize("read", key=key)
            return [replicas.info_of(copy) for copy in replicas.current(op, key).copies]

    def replicate(self, key: str, *, copies: int | None = None, **call: Unpack[CallOptions]) -> Sequence[CopyInfo]:
        """Make the missing copies of one object now. Without `copies` as many as the configuration says."""
        with self._engine.operation(**call) as op:
            op.authorize("write", key=key)
            return [replicas.info_of(copy) for copy in replicas.replicate(op, key, copies).copies]

    def repair(self, *, max_items: int = 100, **call: Unpack[CallOptions]) -> Sequence[JobInfo]:
        """Work on the stored repairs now. `run_maintenance` does the same when they are due."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            op.trusted = True
            return [jobs.info_of(job, op.now()) for job in replicas.repair(op, max_items)]

    def backfill(self, *, copies: int | None = None, prefix: str = "", **call: Unpack[CallOptions]) -> JobInfo:
        """Start a job that gives every object its copies. Maintenance runs it, or `client.jobs.run`."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return jobs.info_of(replicas.start_backfill(op, copies, prefix), op.now())

    def trim(
        self,
        key: str,
        *,
        copies: int | None = None,
        include_quarantined: bool = False,
        **call: Unpack[CallOptions],
    ) -> Sequence[CopyInfo]:
        """Delete the copies beyond `copies`, those that are read last first. The last healthy one always stays."""
        with self._engine.operation(**call) as op:
            op.authorize("permanent-delete", key=key)
            return [replicas.info_of(copy) for copy in replicas.trim(op, key, copies, include_quarantined).copies]


class Scrub:
    """Reads copies completely, which costs requests and traffic at the provider. A bad copy is set aside and
    repaired from a healthy one."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def verify(self, key: str, **call: Unpack[CallOptions]) -> Sequence[CopyCheck]:
        """Check every copy of one object."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain", key=key)
            return scrub.verify(op, key)

    def sample(self, count: int = 10, **call: Unpack[CallOptions]) -> ScrubReport:
        """Check so many objects, picked by chance."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return scrub.sample(op, count)

    def run(
        self,
        *,
        prefix: str = "",
        max_items: int = 100,
        max_bytes: int | None = None,
        cursor: str | None = None,
        **call: Unpack[CallOptions],
    ) -> ScrubReport:
        """Check the next `max_items` keys with all their versions. Goes on from `cursor`."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain", prefix=prefix)
            return scrub.scrub(op, prefix=prefix, max_items=max_items, max_bytes=max_bytes, cursor=cursor)

    def start(self, *, prefix: str = "", **call: Unpack[CallOptions]) -> JobInfo:
        """Start a job that checks everything once. Maintenance runs it, or `client.jobs.run`."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return jobs.info_of(scrub.start_scrub(op, prefix), op.now())


class AsyncReplicas(AsyncNamespace):
    list = lifted("replicas", Replicas.list)
    replicate = lifted("replicas", Replicas.replicate)
    repair = lifted("replicas", Replicas.repair)
    backfill = lifted("replicas", Replicas.backfill)
    trim = lifted("replicas", Replicas.trim)


class AsyncScrub(AsyncNamespace):
    verify = lifted("scrub", Scrub.verify)
    sample = lifted("scrub", Scrub.sample)
    run = lifted("scrub", Scrub.run)
    start = lifted("scrub", Scrub.start)
