"""Metrics, usage windows and charges (SPEC section 4)."""

import re
from collections import Counter
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from .ids import canonical_json

OCCUPANCY = ("bytes", "objects")
METRICS = (*OCCUPANCY, "class_a", "class_b", "class_c", "class_d", "requests", "ingress", "egress")
_NUMBERED = re.compile(r"(cycle|rolling):([1-9][0-9]?)")
DAY_MS = 86_400_000


@dataclass(frozen=True, slots=True)
class Limit:
    metric: str
    window: str
    max: int
    warn_percent: int | None = None


@dataclass(frozen=True, slots=True, order=True)
class Charge:
    scope: str
    metric: str
    window: str
    amount: int


@dataclass(frozen=True, slots=True)
class Window:
    id: str
    sum: tuple[str, ...]
    ends_at: int | None


def is_window(window: str) -> bool:
    if window in ("none", "month", "day"):
        return True
    match = _NUMBERED.fullmatch(window)
    return match is not None and int(match[2]) <= (28 if match[1] == "cycle" else 90)


def _utc(ms: int) -> datetime:
    return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(milliseconds=ms)


def _ms(day: datetime) -> int:
    return (day - datetime(1970, 1, 1, tzinfo=UTC)) // timedelta(milliseconds=1)


def _next_month(day: datetime) -> datetime:
    return (day.replace(day=1) + timedelta(days=32)).replace(day=day.day)


def window_at(window: str, now: int) -> Window:
    """The stored id a charge goes to, the ids that are added up, and when the window ends."""
    if window == "none":
        return Window("", ("",), None)
    today = _utc(now).replace(hour=0, minute=0, second=0, microsecond=0)
    if window == "month":
        first = today.replace(day=1)
        return Window(f"m:{first:%Y-%m}", (f"m:{first:%Y-%m}",), _ms(_next_month(first)))
    kind, _, number = window.partition(":")
    if kind == "cycle":
        begin = today.replace(day=int(number))
        if begin > today:
            begin = (today.replace(day=1) - timedelta(days=1)).replace(day=int(number))
        return Window(f"c:{begin:%Y-%m-%d}", (f"c:{begin:%Y-%m-%d}",), _ms(_next_month(begin)))
    days = int(number or 1)
    ids = tuple(f"d:{today - timedelta(days=back):%Y-%m-%d}" for back in reversed(range(days)))
    return Window(ids[-1], ids, _ms(today + timedelta(days=1)))


def suspension(
    now: int, limits: Iterable[Limit], used: Mapping[tuple[str, str], int], unknown_ms: int
) -> tuple[int, str]:
    """How long writes stop after a quota refusal, and the metric that ran out. `used`: (metric, limit window) to all
    that counts.

    The refusal does not say which metric it was. Only a limit that our own counter has reached explains it; without
    one, or when that has no window, it is asked again after `unknown_ms`.
    """
    reached = sorted(
        (limit.metric, limit.window) for limit in limits if used.get((limit.metric, limit.window), 0) >= limit.max
    )
    ends = [(window_at(window, now).ends_at or 0, metric) for metric, window in reached]
    if not ends:
        return now + unknown_ms, "unknown"
    until, metric = max(ends, key=lambda entry: entry[0])  # the first among equal ones
    return until or now + unknown_ms, metric


@dataclass(frozen=True, slots=True)
class Work:
    """What one write needs from one target."""

    bytes: int
    objects: int
    operations: Mapping[str, int]
    ingress: int = 0
    egress: int = 0


def part_count(size: int, part_size: int | None) -> int:
    return max(1, -(-size // part_size)) if part_size else 1


def part_length(size: int, part_size: int, number: int) -> int | None:
    """All parts have the same size except the last, because R2 takes no others. None: there is no such part."""
    if not 1 <= number <= part_count(size, part_size):
        return None
    return min(part_size, size - (number - 1) * part_size)


def missing_part(size: int, part_size: int, present: Collection[int]) -> int | None:
    return next((number for number in range(1, part_count(size, part_size) + 1) if number not in present), None)


def work_for(mode: str, size: int, part_size: int | None = None) -> Work:
    """The reservation table of SPEC section 4. `size` is the physical size."""
    if mode in ("stream", "streamed-copy"):
        return Work(size, 1, {"put": 2, "head": 1}, ingress=size)
    if mode == "direct":
        return Work(2 * size, 2, {"put": 1, "head": 2, "copy": 1}, ingress=size)
    if mode == "multipart":
        parts = {"multipart_begin": 1, "multipart_part": part_count(size, part_size), "multipart_complete": 1}
        return Work(size, 1, {**parts, "head": 1}, ingress=size)
    if mode == "native-copy":
        return Work(size, 1, {"copy": 1, "head": 1})
    if mode == "copy-source":
        return Work(0, 0, {"get": 1}, egress=size)
    raise ValueError(mode)


def amounts(work: Work, operation_metrics: Mapping[str, str | None]) -> Counter[str]:
    """Metric to amount, zero amounts included as absent."""
    total: Counter[str] = Counter(bytes=work.bytes, objects=work.objects, ingress=work.ingress, egress=work.egress)
    for operation, count in work.operations.items():
        total["requests"] += count
        metric = operation_metrics.get(operation)
        if metric is not None and metric != "requests":
            total[metric] += count
    return +total


def charges(scope: str, used: Mapping[str, int], limits: Iterable[Limit], now: int) -> list[Charge]:
    """One charge per stored window id. Only `bytes` and `objects` are recorded without a limit on them."""
    rows = {(metric, ""): used[metric] for metric in OCCUPANCY if used.get(metric)}
    for limit in limits:
        amount = used.get(limit.metric, 0)
        if amount:
            rows[limit.metric, window_at(limit.window, now).id] = amount
    return sorted(Charge(scope, metric, window, amount) for (metric, window), amount in rows.items())


def merge(rows: Iterable[Charge]) -> list[Charge]:
    total: Counter[tuple[str, str, str]] = Counter()
    for row in rows:
        total[row.scope, row.metric, row.window] += row.amount
    return sorted(Charge(*key, amount) for key, amount in total.items() if amount)


def charges_json(rows: Iterable[Charge]) -> str:
    return canonical_json(
        [
            {"amount": str(row.amount), "metric": row.metric, "scope": row.scope, "window": row.window}
            for row in sorted(rows)
        ]
    )


def limits_document(limits: Iterable[Limit]) -> list[dict[str, str]]:
    ordered = sorted(limits, key=lambda limit: (limit.metric, limit.window))
    return [
        {"max": str(limit.max), "metric": limit.metric, "window": limit.window}
        | ({"warnPercent": str(limit.warn_percent)} if limit.warn_percent is not None else {})
        for limit in ordered
    ]
