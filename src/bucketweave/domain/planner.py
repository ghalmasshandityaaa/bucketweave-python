"""Which target takes a write (SPEC section 8). Pure: everything it looks at is in the snapshot."""

import hashlib
import json
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field

from .config import MAX_TOTAL, Provider, Rule
from .errors import BucketWeaveError
from .ids import canonical_json
from .model import Candidate, WriteDecision
from .windows import OCCUPANCY, Work, amounts, work_for

MILLION = 1_000_000
STICKY_MARGIN = 300
WARM_COUNT = 10
WARM_AGE_MS = 300_000
OPERATION_OF_MODE = {
    "stream": "put",
    "direct": "direct",
    "multipart": "multipart",
    "streamed-copy": "copy",
    "native-copy": "copy",
}
NEEDED = {
    "stream": ("put",),
    "streamed-copy": ("put",),
    "direct": ("presignPut", "copyIfMatch", "head"),
    "multipart": ("multipart",),
    "native-copy": ("copy",),
}
CURSOR_NAMES = {"round-robin": "rr", "weighted": "wrr", "adaptive": "adaptive"}
SELECTED_REASON = {
    "priority": "FIRST_ELIGIBLE",
    "round-robin": "ROUND_ROBIN",
    "weighted": "WEIGHTED",
    "spread": "LEAST_USED",
    "most-remaining": "MOST_REMAINING",
    "least-active": "LEAST_ACTIVE",
    "latency": "FASTEST",
    "cost": "CHEAPEST",
    "free-first": "FREE_FIRST",
    "rendezvous": "AFFINITY",
    "adaptive": "ADAPTIVE",
    "custom": "CUSTOM",
}


@dataclass(frozen=True, slots=True)
class Sample:
    p50_ms: int
    fail_ppm: int
    count: int
    age_ms: int

    @property
    def warm(self) -> bool:
        return self.count >= WARM_COUNT and self.age_ms <= WARM_AGE_MS


@dataclass(frozen=True, slots=True)
class Observed:
    """What this process saw of a target."""

    leased: int = 0
    breaker_open: bool = False
    throttled_until: int = 0
    suspended_until: int = 0
    sample: Sample | None = None


@dataclass(frozen=True, slots=True)
class WriteRequest:
    namespace: str
    key: str
    mode: str
    size: int
    stored_size: int | None = None
    part_size: int | None = None
    content_type: str = "application/octet-stream"
    tags: Mapping[str, str] = field(default_factory=dict)
    providers: tuple[str, ...] | None = None
    labels: Mapping[str, str] = field(default_factory=dict)

    @property
    def physical_size(self) -> int:
        return self.size if self.stored_size is None else self.stored_size


@dataclass(frozen=True, slots=True)
class Policy:
    strategy: str
    pool: str
    overwrite: str
    copies: int
    min_writes: int
    allow_deferred: bool
    quota_mode: str
    policy_revision: str
    rules: tuple[Rule, ...] = ()
    custom: Callable[[WriteRequest, Sequence[Candidate]], Sequence[str]] | None = None


@dataclass(frozen=True, slots=True)
class PlanInput:
    now: int
    policy: Policy
    request: WriteRequest
    providers: tuple[Provider, ...]
    observed: Mapping[str, Observed] = field(default_factory=dict)
    usage: Mapping[tuple[str, str, str], int] = field(default_factory=dict)
    """(billing group, metric, limit window) to committed + reserved, summed over the stored windows. The bytes of a
    group are in it without a limit too."""
    cursor: str | None = None
    current: tuple[str, ...] | None = None
    """Providers that hold the live object, None for a new object."""


@dataclass(frozen=True, slots=True)
class Plan:
    decision: WriteDecision
    ranking: tuple[str, ...]
    cursor: str | None
    exhausted: Mapping[str, str] = field(default_factory=dict)
    """Provider id to a metric that has no room for this write."""


def cursor_name(policy: Policy) -> str | None:
    short = CURSOR_NAMES.get(policy.strategy)
    return f"{short}:{policy.pool}" if short else None


def estimate_cost(mode: str, size: int, costs: Mapping[str, int], part_size: int | None = None) -> int | None:
    """Nano-USD, or None when a price that the mode needs is missing."""
    counts: Counter[str] = Counter()
    for operation, count in work_for(mode, size, part_size).operations.items():
        counts["perHead" if operation == "head" else "perCopy" if operation == "copy" else "perPut"] += count
    needed = ["storageGbMonth", *counts]
    if any(name not in costs for name in needed):
        return None
    storage = size * costs["storageGbMonth"] * costs.get("horizonMonths", 1)
    return (storage + 10**9 * sum(costs[name] * count for name, count in counts.items())) // 10**9


def rendezvous_score(namespace: str, key: str, provider_id: str, weight: int) -> int:
    return max(
        int.from_bytes(hashlib.sha256(f"bwrh1\n{namespace}\n{key}\n{provider_id}\n{i}".encode()).digest()[:8], "big")
        for i in range(weight)
    )


class _Target:
    """One provider with the numbers the planner needs."""

    def __init__(self, provider: Provider, given: PlanInput, work: Work) -> None:
        self.provider = provider
        self.id = provider.id
        self.seen = given.observed.get(provider.id, Observed())
        self.amounts = amounts(work, provider.operations)
        self.available: dict[str, int] = {}
        self.countable = MAX_TOTAL - given.usage.get((provider.group, "bytes", "none"), 0)
        """Bytes that fit into the counter of the group, which has an end even where no limit is set."""
        for limit in provider.limits:
            used = given.usage.get((provider.group, limit.metric, limit.window), 0)
            used += provider.external_usage.get(limit.metric, 0)
            room = max(0, limit.max - used)
            self.available[limit.metric] = min(room, self.available.get(limit.metric, room))
            if limit.metric == "bytes":
                self.bytes_used, self.bytes_max = used, limit.max

    @property
    def over(self) -> list[str]:
        """The metrics without room, storage first."""
        full = {metric for metric, room in self.available.items() if self.amounts[metric] > room}
        if self.amounts["bytes"] > self.countable:
            full.add("bytes")
        return sorted(full, key=lambda metric: (metric not in OCCUPANCY, metric))

    @property
    def available_bytes(self) -> int | None:
        return self.available.get("bytes")


def _allowed(target: Provider, given: PlanInput) -> bool:
    request = given.request

    def fits(providers: Iterable[str] | None, labels: Mapping[str, str] | None) -> bool:
        return (providers is None or target.id in providers) and all(
            target.labels.get(name) == value for name, value in (labels or {}).items()
        )

    if not fits(request.providers, request.labels):
        return False
    for rule in given.policy.rules:
        applies = (
            (rule.key_prefix is None or request.key.startswith(rule.key_prefix))
            and (rule.min_size is None or request.size >= rule.min_size)
            and (rule.max_size is None or request.size <= rule.max_size)
            and (rule.content_type is None or request.content_type == rule.content_type)
            and all(request.tags.get(name) == value for name, value in (rule.tags or {}).items())
            and (rule.operation is None or rule.operation == OPERATION_OF_MODE[request.mode])
        )
        if applies and not fits(rule.providers, rule.labels):
            return False
    return True


def missing_capabilities(provider: Provider, mode: str) -> list[str]:
    needed = [*NEEDED[mode]]
    if mode == "direct" and provider.driver == "gcs":
        needed.append("signedHeadersEnforced")  # no header is known that would guard a ticket there
    return [name for name in needed if not provider.can(name)]


def _exclusion(target: _Target, given: PlanInput) -> str | None:
    provider, request = target.provider, given.request
    by_mode = {"disabled": "DISABLED", "read-only": "READ_ONLY", "cordoned": "CORDONED"}.get(provider.mode)
    if by_mode:
        return by_mode
    if not _allowed(provider, given):
        return "NOT_ALLOWED"
    if missing_capabilities(provider, request.mode):
        return "UNSUPPORTED_CAPABILITY"
    size = request.physical_size
    largest = [provider.max_object_bytes] + ([] if request.mode == "multipart" else [provider.max_put_bytes])
    if any(limit is not None and size > limit for limit in largest):
        return "OBJECT_TOO_LARGE"
    if target.seen.breaker_open:
        return "UNHEALTHY"
    if target.seen.throttled_until > given.now:
        return "THROTTLED"
    if target.seen.suspended_until > given.now:
        return "SUSPENDED"
    if given.policy.quota_mode == "strict" and target.available_bytes is None:
        return "UNKNOWN_LIMIT"
    over = target.over
    if set(over) & set(OCCUPANCY):
        return "INSUFFICIENT_STORAGE"
    return "BUDGET_EXHAUSTED" if over else None


def _rank(targets: list[_Target], members: list[Provider], given: PlanInput) -> list[_Target]:
    """`targets` are the eligible ones in base order; sorting is stable, so base order breaks every tie."""
    strategy, request = given.policy.strategy, given.request

    def unknown_last(value: Callable[[_Target], int | None]) -> list[_Target]:
        scored = [(value(target), target) for target in targets]
        known = sorted(((score, i) for i, (score, _) in enumerate(scored) if score is not None))
        return [targets[i] for _, i in known] + [target for score, target in scored if score is None]

    def cost(target: _Target) -> int | None:
        return estimate_cost(request.mode, request.physical_size, target.provider.costs, request.part_size)

    if strategy == "round-robin":
        ring = [member.id for member in members]
        start = ring.index(given.cursor) + 1 if given.cursor in ring else 0
        place = {member: (index - start) % len(ring) for index, member in enumerate(ring)}
        return sorted(targets, key=lambda target: place[target.id])
    if strategy == "weighted":
        weights = _weights(targets, members, given)
        return sorted(targets, key=lambda target: -weights[target.id])
    if strategy == "spread":

        def share(target: _Target) -> int | None:
            if target.available_bytes is None:
                return None
            if target.bytes_max == 0:
                return MILLION
            return (target.bytes_used + target.amounts["bytes"]) * MILLION // target.bytes_max

        return unknown_last(share)
    if strategy == "most-remaining":
        return unknown_last(
            lambda target: None if (room := target.available_bytes) is None else target.amounts["bytes"] - room
        )
    if strategy == "least-active":
        return sorted(targets, key=lambda target: target.seen.leased)
    if strategy == "latency":
        scores = {
            target.id: target.seen.sample.p50_ms * (MILLION + 4 * target.seen.sample.fail_ppm) // MILLION
            for target in targets
            if target.seen.sample and target.seen.sample.warm
        }
        coldest = min(scores.values(), default=0)
        return sorted(targets, key=lambda target: scores.get(target.id, coldest))
    if strategy == "cost":
        return unknown_last(cost)
    if strategy == "free-first":
        return sorted(unknown_last(cost), key=lambda target: target.available_bytes is None)
    if strategy == "rendezvous":
        return sorted(
            targets,
            key=lambda target: -rendezvous_score(request.namespace, request.key, target.id, target.provider.weight),
        )
    if strategy == "adaptive":
        return _adaptive(targets, given.cursor)
    if strategy == "custom":
        assert given.policy.custom is not None
        by_id = {target.id: target for target in targets}
        views = tuple(Candidate(target.id, True, "CUSTOM", target.available_bytes) for target in targets)
        chosen = list(dict.fromkeys(given.policy.custom(request, views)))
        if any(entry not in by_id for entry in chosen):
            raise BucketWeaveError("INVALID_CONFIG", "strategy: returned an id that is not eligible")
        return [by_id[entry] for entry in chosen] + [target for target in targets if target.id not in chosen]
    return targets


def _weights(targets: list[_Target], members: list[Provider], given: PlanInput) -> dict[str, int]:
    stored = json.loads(given.cursor) if given.cursor else {}
    weights = {member.id: int(stored.get(member.id, 0)) for member in members}
    for target in targets:
        weights[target.id] += target.provider.weight
    return weights


def adaptive_totals(targets: list[_Target]) -> dict[str, int]:
    warm = {target.id: target.seen.sample for target in targets if target.seen.sample and target.seen.sample.warm}
    fastest = max(min((sample.p50_ms for sample in warm.values()), default=0), 1)
    totals = {}
    for index, target in enumerate(targets):
        capacity = 500
        if target.available_bytes is not None:
            room = target.available_bytes - target.amounts["bytes"]
            capacity = room * 1000 // target.bytes_max if target.bytes_max else 0
        sample = warm.get(target.id)
        latency = 1000 * fastest // max(sample.p50_ms, 1) if sample else 500
        health = (MILLION - sample.fail_ppm) // 1000 if sample else 900
        preference = 1000 * (len(targets) - index) // len(targets)
        totals[target.id] = 3 * capacity + 3 * latency + 3 * health + preference
    return totals


def _adaptive(targets: list[_Target], last: str | None) -> list[_Target]:
    totals = adaptive_totals(targets)
    ranked = sorted(targets, key=lambda target: -totals[target.id])
    if last in totals and totals[last] >= totals[ranked[0].id] - STICKY_MARGIN:
        ranked.sort(key=lambda target: target.id != last)
    return ranked


def _find_set(ranked: list[_Target], count: int, required: frozenset[str]) -> list[_Target] | None:
    """The first set by rank with distinct domains whose charges fit together into every shared group."""

    def search(start: int, chosen: list[_Target]) -> list[_Target] | None:
        if len(chosen) == count:
            return chosen if required <= {target.id for target in chosen} else None
        for index in range(start, len(ranked)):
            target = ranked[index]
            if any(target.provider.domain == other.provider.domain for other in chosen):
                continue
            shared = [other for other in chosen if other.provider.group == target.provider.group]
            if any(
                target.amounts[metric] + sum(other.amounts[metric] for other in shared) > room
                for metric, room in (*target.available.items(), ("bytes", target.countable))
            ):
                continue
            found = search(index + 1, [*chosen, target])
            if found is not None:
                return found
        return None

    return search(0, [])


def plan(given: PlanInput) -> Plan:
    policy, request = given.policy, given.request
    base = sorted(given.providers, key=lambda entry: (entry.priority, entry.ordinal, entry.id))
    members = [entry for entry in base if entry.mode != "disabled"]
    current = given.current
    pinned = current is not None and policy.overwrite == "pinned"
    considered, required = base, frozenset[str]()
    if pinned:
        assert current is not None
        if len(current) >= policy.copies:
            considered = [entry for entry in base if entry.id in current]
        else:
            required = frozenset(current)

    work = work_for(request.mode, request.physical_size, request.part_size)
    targets = [_Target(entry, given, work) for entry in considered]
    excluded = {target.id: _exclusion(target, given) for target in targets}
    eligible = [target for target in targets if excluded[target.id] is None]
    ranked = _rank(eligible, members, given) if eligible else []
    if required:
        ranked.sort(key=lambda target: target.id not in required)

    selected = _find_set(ranked, policy.copies, required)
    if selected is None and policy.allow_deferred:
        domains = {entry.domain for entry in given.providers if entry.mode == "active"}
        if len(domains) >= policy.copies:
            for count in range(policy.copies - 1, policy.min_writes - 1, -1):
                selected = _find_set(ranked, count, required)
                if selected is not None:
                    break
    chosen = [target.id for target in selected or []]
    reasons = {
        target.id: excluded[target.id]
        or (
            SELECTED_REASON[policy.strategy]
            if target.id in chosen
            else "RANKED_LOWER"
            if chosen
            else "NO_INDEPENDENT_SET"
        )
        for target in targets
    }

    cursor = None
    if chosen and not pinned:
        if policy.strategy in ("round-robin", "adaptive"):
            cursor = chosen[0]
        elif policy.strategy == "weighted":
            weights = _weights(eligible, members, given)
            weights[chosen[0]] -= sum(target.provider.weight for target in eligible)
            cursor = canonical_json({name: str(value) for name, value in weights.items()})
    decision = WriteDecision(
        operation=OPERATION_OF_MODE[request.mode],
        policy=policy.strategy,
        policy_revision=policy.policy_revision,
        scope="new-object" if current is None else "existing-object",
        required_copies=policy.copies,
        selected=tuple(chosen),
        deferred=policy.copies - len(chosen) if chosen and len(chosen) < policy.copies else None,
        candidates=tuple(
            Candidate(target.id, excluded[target.id] is None, reasons[target.id] or "", target.available_bytes)
            for target in targets
        ),
    )
    full = {
        target.id: target.over[0]
        for target in targets
        if excluded[target.id] in ("INSUFFICIENT_STORAGE", "BUDGET_EXHAUSTED")
    }
    return Plan(decision, tuple(target.id for target in ranked), cursor, full)
