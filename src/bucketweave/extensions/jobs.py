"""`client.jobs`: look at long work and steer it."""

from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.errors import BucketWeaveError
from ..domain.model import JobInfo
from ..options import CallOptions
from ..usecases import jobs

if TYPE_CHECKING:
    from ..client import Client


class Jobs:
    """`client.run_maintenance()` runs due jobs too; `run` works on one of them now."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def list(
        self, *, kind: str | None = None, state: str | None = None, limit: int = 100, **call: Unpack[CallOptions]
    ) -> list[JobInfo]:
        """Newest first."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return [jobs.info_of(job, op.now()) for job in jobs.list_jobs(op, kind=kind, state=state, limit=limit)]

    def get(self, job_id: str, **call: Unpack[CallOptions]) -> JobInfo:
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return jobs.info_of(jobs.load(op, job_id), op.now())

    def run(
        self, job_id: str, *, max_items: int = 100, max_bytes: int | None = None, **call: Unpack[CallOptions]
    ) -> JobInfo:
        """Do the next steps now, within these bounds. What failed is in the job, not raised."""
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            op.trusted = True
            job = jobs.load(op, job_id)
            if job.kind not in jobs.HANDLERS:
                raise BucketWeaveError("UNSUPPORTED", f"{job.kind}: run it with the call that started it")
            turn = jobs.run(op, job, max_items=max_items, max_bytes=max_bytes, max_ms=op.remaining())
            return jobs.info_of(turn.job, op.now())

    def pause(self, job_id: str, **call: Unpack[CallOptions]) -> JobInfo:
        return self._steer(job_id, "pause", call)

    def resume(self, job_id: str, **call: Unpack[CallOptions]) -> JobInfo:
        return self._steer(job_id, "resume", call)

    def retry(self, job_id: str, **call: Unpack[CallOptions]) -> JobInfo:
        """A failed job begins again where it stopped."""
        return self._steer(job_id, "retry", call)

    def cancel(self, job_id: str, **call: Unpack[CallOptions]) -> JobInfo:
        """What was done stays done. A repair cannot be cancelled."""
        return self._steer(job_id, "cancel", call)

    def _steer(self, job_id: str, action: str, call: CallOptions) -> JobInfo:
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return jobs.info_of(jobs.steer(op, job_id, action), op.now())


class AsyncJobs(AsyncNamespace):
    list = lifted("jobs", Jobs.list)
    get = lifted("jobs", Jobs.get)
    run = lifted("jobs", Jobs.run)
    pause = lifted("jobs", Jobs.pause)
    resume = lifted("jobs", Jobs.resume)
    retry = lifted("jobs", Jobs.retry)
    cancel = lifted("jobs", Jobs.cancel)
