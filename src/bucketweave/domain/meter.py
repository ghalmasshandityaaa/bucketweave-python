"""Rolling counts of provider requests: one slot per minute, and fixed buckets for the durations."""

import threading
from bisect import bisect_left
from collections import Counter

from .errors import invalid_argument
from .model import RequestMetrics

SLOT_MS = 60_000
SLOTS = 60
BOUNDS_MS = (5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10_000, 30_000, 60_000)
"""Upper ends, inclusive. What takes longer is in one more bucket."""


class _Slot:
    def __init__(self, number: int) -> None:
        self.number = number
        self.buckets: dict[tuple[str, str], list[int]] = {}
        self.outcomes: dict[tuple[str, str], Counter[str]] = {}


class Meter:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._slots: list[_Slot | None] = [None] * SLOTS

    def record(self, provider_id: str, operation: str, outcome: str, duration_ms: int, now: int) -> None:
        number, series = now // SLOT_MS, (provider_id, operation)
        with self._lock:
            slot = self._slots[number % SLOTS]
            if slot is None or slot.number != number:
                slot = self._slots[number % SLOTS] = _Slot(number)
            buckets = slot.buckets.setdefault(series, [0] * (len(BOUNDS_MS) + 1))
            buckets[bisect_left(BOUNDS_MS, duration_ms)] += 1
            slot.outcomes.setdefault(series, Counter())[outcome] += 1

    def snapshot(self, now: int, window_ms: int) -> list[RequestMetrics]:
        if type(window_ms) is not int or not 1 <= window_ms <= SLOT_MS * SLOTS:
            raise invalid_argument("window_ms", f"must be an integer from 1 to {SLOT_MS * SLOTS}")
        last = now // SLOT_MS
        first = max(last - SLOTS + 1, (now - window_ms) // SLOT_MS)
        buckets: dict[tuple[str, str], list[int]] = {}
        outcomes: dict[tuple[str, str], Counter[str]] = {}
        with self._lock:
            for slot in self._slots:
                if slot is None or not first <= slot.number <= last:
                    continue
                for series, counts in slot.buckets.items():
                    buckets[series] = [
                        a + b for a, b in zip(buckets.get(series, [0] * len(counts)), counts, strict=True)
                    ]
                    outcomes.setdefault(series, Counter()).update(slot.outcomes[series])
        return [_metrics(series, counts, outcomes[series]) for series, counts in sorted(buckets.items())]


def _metrics(series: tuple[str, str], buckets: list[int], outcomes: Counter[str]) -> RequestMetrics:
    count = sum(buckets)
    return RequestMetrics(
        provider_id=series[0],
        operation=series[1],
        count=count,
        failed=count - outcomes["ok"],
        outcomes=dict(sorted(outcomes.items())),
        p50_ms=_quantile(buckets, count, 50),
        p95_ms=_quantile(buckets, count, 95),
        p99_ms=_quantile(buckets, count, 99),
        bounds_ms=BOUNDS_MS,
        buckets=tuple(buckets),
    )


def _quantile(buckets: list[int], count: int, percent: int) -> int | None:
    """The upper end of the bucket that holds it; None when it lies beyond the last end."""
    wanted, seen = -(-count * percent // 100), 0
    for bound, found in zip(BOUNDS_MS, buckets, strict=False):
        seen += found
        if seen >= wanted:
            return bound
    return None
