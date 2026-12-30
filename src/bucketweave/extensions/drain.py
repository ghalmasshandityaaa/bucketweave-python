"""`client.drain`: leave a provider. Set its mode to `cordoned`, move everything away, then detach it."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import DrainPlan, DrainState, JobInfo
from ..options import CallOptions
from ..usecases import drain, jobs
from ..usecases.engine import LONGEST_MS, Operation

if TYPE_CHECKING:
    from ..catalog.extensions import Job
    from ..client import Client


class Drain:
    """Objects can be read, and signed links go on working, while they are moved."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def plan(
        self, provider_id: str, *, destinations: Sequence[str] | None = None, **call: Unpack[CallOptions]
    ) -> DrainPlan:
        """What has to be moved, and what that costs by the configured prices. Changes nothing."""
        with self._engine.operation(**call) as op:
            state = drain.look(op, provider_id, everywhere=False)
            return DrainPlan(state, drain.estimate(op, provider_id, state, destinations))

    def step(
        self,
        provider_id: str,
        *,
        destinations: Sequence[str] | None = None,
        max_items: int = 100,
        max_bytes: int | None = None,
        link_grace_ms: int = drain.LINK_GRACE_MS,
        **call: Unpack[CallOptions],
    ) -> JobInfo:
        """Move the next copies. Call it until the state is `done`, or leave it to `client.run_maintenance()`.

        The old bytes are deleted after `link_grace_ms`, because signed links may still lead to them: 7 days, or 0 when
        you gave none out.
        """
        if type(link_grace_ms) is not int or link_grace_ms < 0:
            raise invalid_argument("link_grace_ms", "must be an integer from 0")
        with self._engine.operation(**call) as op:
            job = drain.start(op, provider_id, destinations)
            turn = jobs.run(
                op,
                job,
                handler=drain.step_with(min(link_grace_ms, LONGEST_MS)),
                max_items=max_items,
                max_bytes=max_bytes,
                max_ms=max(1, op.remaining()),
            )
            return jobs.info_of(turn.job, op.now())

    def pause(self, provider_id: str, **call: Unpack[CallOptions]) -> JobInfo:
        return self._steer(provider_id, "pause", call)

    def resume(self, provider_id: str, **call: Unpack[CallOptions]) -> JobInfo:
        return self._steer(provider_id, "resume", call)

    def verify(self, provider_id: str, **call: Unpack[CallOptions]) -> DrainState:
        """What still refers to the provider, in all namespaces of the database. `empty` when nothing does."""
        with self._engine.operation(**call) as op:
            return drain.look(op, provider_id, everywhere=True)

    def detach(self, provider_id: str, **call: Unpack[CallOptions]) -> None:
        """Forget the provider, so that its id can be used for another target. CONFLICT while anything refers to it.

        Take it out of the configuration afterwards, or the next client records it again.
        """
        with self._engine.operation(**call) as op:
            drain.detach(op, provider_id)

    def _steer(self, provider_id: str, action: str, call: CallOptions) -> JobInfo:
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return jobs.info_of(jobs.steer(op, _job(op, provider_id).id, action), op.now())


def _job(op: Operation, provider_id: str) -> "Job":
    for state in ("pending", "paused", "failed"):
        for job in jobs.list_jobs(op, kind="drain", state=state, limit=1000):
            if job.provider_id == provider_id:
                return job
    raise BucketWeaveError("NOT_FOUND")


class AsyncDrain(AsyncNamespace):
    plan = lifted("drain", Drain.plan)
    step = lifted("drain", Drain.step)
    pause = lifted("drain", Drain.pause)
    resume = lifted("drain", Drain.resume)
    verify = lifted("drain", Drain.verify)
    detach = lifted("drain", Drain.detach)
