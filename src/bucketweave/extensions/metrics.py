"""`client.metrics`: counts and durations of provider requests in this process. No decision is made from them."""

from typing import TYPE_CHECKING

from ..aio import AsyncNamespace, lifted
from ..domain.meter import Meter
from ..domain.model import RequestMetrics

if TYPE_CHECKING:
    from ..client import Client


class Metrics:
    """Nothing is recorded before `start`. Memory stays the same however many requests there are."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def start(self) -> None:
        self._engine.require_open()
        if self._engine.meter is None:
            self._engine.meter = Meter()

    def stop(self) -> None:
        """Stop, and forget what was recorded."""
        self._engine.meter = None

    def snapshot(self, *, window_ms: int = 300_000) -> list[RequestMetrics]:
        """The requests of the last `window_ms`, up to an hour, per provider and operation, in whole minutes."""
        self._engine.require_open()
        meter = self._engine.meter
        return [] if meter is None else meter.snapshot(self._engine.now(), window_ms)


class AsyncMetrics(AsyncNamespace):
    start = lifted("metrics", Metrics.start)
    stop = lifted("metrics", Metrics.stop)
    snapshot = lifted("metrics", Metrics.snapshot)
