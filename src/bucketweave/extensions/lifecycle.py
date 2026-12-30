"""`client.lifecycle`: delete by age, size, tags and number of versions. It runs when you call it."""

from collections.abc import Sequence
from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.lifecycle import LifecycleRule, Noncurrent
from ..domain.model import JobInfo, LifecyclePlan, LifecycleResult
from ..options import CallOptions
from ..usecases import jobs, lifecycle

if TYPE_CHECKING:
    from ..client import Client

__all__ = ["AsyncLifecycle", "Lifecycle", "LifecycleRule", "Noncurrent"]


class Lifecycle:
    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def plan(
        self,
        rules: Sequence[LifecycleRule],
        *,
        cursor: str | None = None,
        max_actions: int = 1000,
        **call: Unpack[CallOptions],
    ) -> LifecyclePlan:
        """What the rules would delete now. Changes nothing."""
        with self._engine.operation(**call) as op:
            return lifecycle.plan(op, rules, cursor=cursor, max_actions=max_actions)

    def apply(
        self, plan: LifecyclePlan, *, max_items: int = 1000, max_bytes: int | None = None, **call: Unpack[CallOptions]
    ) -> list[LifecycleResult]:
        """Do what was planned, as far as the rules still say so. Retention and legal hold always win."""
        with self._engine.operation(**call) as op:
            return lifecycle.apply(op, plan, max_items=max_items, max_bytes=max_bytes)

    def start(self, name: str, rules: Sequence[LifecycleRule], **call: Unpack[CallOptions]) -> JobInfo:
        """Go once through the whole namespace, with `client.run_maintenance()` or `client.jobs.run()`."""
        with self._engine.operation(**call) as op:
            return jobs.info_of(lifecycle.start(op, name, rules), op.now())


class AsyncLifecycle(AsyncNamespace):
    plan = lifted("lifecycle", Lifecycle.plan)
    apply = lifted("lifecycle", Lifecycle.apply)
    start = lifted("lifecycle", Lifecycle.start)
