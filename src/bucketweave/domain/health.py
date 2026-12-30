"""What one process saw of its targets: breakers, throttling and timings (SPEC sections 8.2 and 9)."""

import threading
from collections import deque
from dataclasses import dataclass, field
from statistics import median_low

from .planner import WARM_COUNT, Sample

FAILURES = 3
OPEN_MS = 30_000
KEEP_SAMPLES = 100


@dataclass(slots=True)
class _Breaker:
    failures: int = 0
    open_until: int = 0
    probing_until: int = 0


@dataclass(slots=True)
class _Target:
    breakers: dict[str, _Breaker] = field(default_factory=dict)
    throttled_until: int = 0
    timings: deque[tuple[int, int, bool]] = field(default_factory=lambda: deque(maxlen=KEEP_SAMPLES))


class HealthBoard:
    """Shared by the threads of one client. Times are milliseconds given by the caller."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._targets: dict[str, _Target] = {}

    def _breaker(self, fp: str, kind: str) -> _Breaker:
        return self._targets.setdefault(fp, _Target()).breakers.setdefault(kind, _Breaker())

    def state(self, fp: str, kind: str, now: int) -> str:
        """`closed`, `open`, or `half-open` when the next call is the probe."""
        with self._lock:
            breaker = self._breaker(fp, kind)
            if not breaker.open_until:
                return "closed"
            return "open" if max(breaker.open_until, breaker.probing_until) > now else "half-open"

    def begin(self, fp: str, kind: str, now: int) -> None:
        with self._lock:
            breaker = self._breaker(fp, kind)
            if breaker.open_until and breaker.open_until <= now:
                # If the caller never reports back, the next probe is due after the same time.
                breaker.probing_until = now + OPEN_MS

    def record(self, fp: str, kind: str, failed: bool, now: int) -> str | None:
        """`failed` means connect or transient. Returns `opened` or `closed` when that changed."""
        with self._lock:
            breaker = self._breaker(fp, kind)
            was_open = breaker.open_until > 0
            if not failed:
                breaker.failures = breaker.open_until = breaker.probing_until = 0
                return "closed" if was_open else None
            breaker.failures += 1
            if not was_open and breaker.failures < FAILURES:
                return None
            breaker.open_until, breaker.probing_until = now + OPEN_MS, 0
            return None if was_open else "opened"

    def unsaid(self, fp: str, kind: str) -> None:
        """The request ended for a reason that says nothing about the target: another one can be the probe."""
        with self._lock:
            self._breaker(fp, kind).probing_until = 0

    def throttle(self, fp: str, until: int) -> None:
        with self._lock:
            self._targets.setdefault(fp, _Target()).throttled_until = until

    def throttled_until(self, fp: str) -> int:
        with self._lock:
            target = self._targets.get(fp)
            return target.throttled_until if target else 0

    def time_write(self, fp: str, now: int, duration_ms: int, ok: bool) -> None:
        with self._lock:
            self._targets.setdefault(fp, _Target()).timings.append((now, duration_ms, ok))

    def sample(self, fp: str, now: int) -> Sample | None:
        with self._lock:
            timings = list(self._targets[fp].timings) if fp in self._targets else []
        if not timings:
            return None
        good = [duration for _, duration, ok in timings if ok]
        return Sample(
            p50_ms=median_low(good) if good else 0,
            fail_ppm=(len(timings) - len(good)) * 1_000_000 // len(timings),
            count=len(timings),
            age_ms=max(0, now - timings[-min(WARM_COUNT, len(timings))][0]),
        )
