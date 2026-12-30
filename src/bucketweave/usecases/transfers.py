"""The transactions that admit, move, settle and publish a transfer (SPEC sections 6 and 7)."""

from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from typing import Any

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Replica, Version
from ..catalog.repository import Moved, Route, Transfer
from ..domain import ids
from ..domain.config import MAX_TOTAL, Config, Provider
from ..domain.errors import BucketWeaveError
from ..domain.planner import Observed, Plan, PlanInput, Policy, WriteRequest, cursor_name, missing_capabilities, plan
from ..domain.windows import Charge, Limit, Work, amounts, charges, charges_json, merge, window_at, work_for
from .engine import Operation, Sent, new_id

DAY_MS = 86_400_000
KEEP_TERMINAL_MS = 7 * DAY_MS
KEEP_RETRYABLE_MS = DAY_MS
LATE_WRITE_MS = 3_600_000
STAGING_GRACE_MS = 900_000
TICKET_GRACE_MS = 60_000
COUNTABLE = Limit("bytes", "none", MAX_TOTAL)
"""Of every billing group, also without a limit: sizes are only declared, and more could overflow its counter."""
NOTHING = Work(0, 0, {})
DEAD_COMPLETION = Counter(head=2, copy=1)
"""What is reserved for one `complete_upload`. Nobody can tell which of it a crashed one has sent."""
ONE_TARGET = ("direct", "multipart")
Held = Transfer | Replica
"""What holds a reservation."""
Deltas = dict[tuple[str, str, str], tuple[int, int]]


@dataclass(frozen=True, slots=True)
class Intent:
    """A validated write request."""

    kind: str
    mode: str
    key: str
    size: int
    content_type: str
    metadata: Mapping[str, str]
    tags: Mapping[str, str]
    sha256: str | None = None
    if_absent: bool = False
    if_revision: int | None = None
    idem_key: str | None = None
    idem_fp: str | None = None
    caller_scope: str | None = None
    providers: tuple[str, ...] | None = None
    labels: Mapping[str, str] | None = None
    part_size: int | None = None
    stored_size: int | None = None
    """What a transformed object takes at most, when that is not `size`."""

    @property
    def held_size(self) -> int:
        return self.size if self.stored_size is None else self.stored_size

    def request(self, namespace: str, avoid: frozenset[str], config: Config) -> WriteRequest:
        allowed = self.providers
        if avoid:
            wanted = [entry.id for entry in config.providers] if allowed is None else allowed
            allowed = tuple(entry for entry in wanted if entry not in avoid)
        return WriteRequest(
            namespace=namespace,
            key=self.key,
            mode=self.mode,
            size=self.size,
            stored_size=self.stored_size,
            part_size=self.part_size,
            content_type=self.content_type,
            tags=self.tags,
            providers=allowed,
            labels=self.labels or {},
        )


@dataclass(frozen=True, slots=True)
class Admission:
    row: Transfer
    warnings: tuple[tuple[str, str], ...]
    """(provider id, metric) of limits whose warning level this reservation crossed."""
    copies: tuple[Replica, ...] = ()
    """With several targets, one row for each in the order of the plan; the first is the primary."""


def check_one_copy(config: Config, alternative: str) -> None:
    """A ticket or a multipart session has one target. Further copies can only follow after the publication."""
    if config.copies > 1 and not (config.allow_deferred and config.min_writes == 1):
        raise BucketWeaveError(
            "UNSUPPORTED", f"writes one copy: set allow_deferred with min_writes 1, or use {alternative}"
        )


def _policy(config: Config, one: bool = False) -> Policy:
    return Policy(
        strategy=config.strategy,
        pool=config.pool,
        overwrite=config.overwrite,
        copies=1 if one else config.copies,
        min_writes=1 if one else config.min_writes,
        allow_deferred=config.allow_deferred and not one,
        quota_mode=config.quota_mode,
        policy_revision=config.policy_revision,
        rules=config.rules,
        custom=config.custom_strategy,
    )


def strategy_cursor(config: Config) -> str | None:
    return cursor_name(_policy(config))


# Reading what the planner needs


def used_by_limit(
    tx: Tx, entries: Iterable[Provider], now: int, *more: Limit
) -> dict[tuple[str, str, str], tuple[int, int]]:
    """(group, metric, limit window) to (reserved, committed), summed over the stored windows. `more` are limits that
    every group has."""
    limits: dict[tuple[str, Limit], tuple[str, ...]] = {
        (entry.group, limit): window_at(limit.window, now).sum for entry in entries for limit in (*entry.limits, *more)
    }
    if not limits:
        return {}
    windows = sorted({window for stored in limits.values() for window in stored})
    rows = repo.read_usage(tx, sorted({group for group, _ in limits}), windows)
    totals = {}
    for (group, limit), stored in limits.items():
        parts = [rows.get((group, limit.metric, window), (0, 0)) for window in stored]
        totals[group, limit.metric, limit.window] = (sum(part[0] for part in parts), sum(part[1] for part in parts))
    return totals


def suspensions(tx: Tx, entries: Iterable[Provider]) -> dict[str, int]:
    """Provider id to the time until which its quota is known to be used up."""
    names = {entry.id: (repo.SHARED, f"breaker:{entry.fp}:write") for entry in entries}
    found = repo.get_cursors(tx, list(names.values()))
    return {provider: int(found[name]) for provider, name in names.items() if found.get(name)}


def make_plan(
    op: Operation,
    tx: Tx,
    intent: Intent,
    now: int,
    route: Route | None,
    cursor: str | None,
    avoid: frozenset[str],
    one: bool = False,
) -> tuple[Plan, dict[tuple[str, str, str], tuple[int, int]]]:
    config, health = op.config, op.engine.health
    enabled = op.snapshot.enabled
    usage = used_by_limit(tx, enabled, now, COUNTABLE)
    leased = {}
    if config.strategy == "least-active":
        leased = repo.count_leased(tx, [entry.fp for entry in enabled], now)
    suspended = suspensions(tx, enabled)
    given = PlanInput(
        now=now,
        policy=_policy(config, one or intent.mode in ONE_TARGET),
        request=intent.request(op.namespace, avoid, config),
        providers=config.providers,
        observed={
            entry.id: Observed(
                leased=leased.get(entry.fp, 0),
                breaker_open=health.state(entry.fp, "write", now) == "open",
                throttled_until=health.throttled_until(entry.fp),
                suspended_until=suspended.get(entry.id, 0),
                sample=health.sample(entry.fp, now),
            )
            for entry in enabled
        },
        usage={key: reserved + committed for key, (reserved, committed) in usage.items()},
        cursor=cursor,
        current=_holders(op, tx, route) if route is not None and route.live else None,
    )
    planned = plan(given)
    later = config.copies - 1
    if later and intent.mode in ONE_TARGET:
        full = replace(planned.decision, required_copies=config.copies)
        planned = replace(planned, decision=replace(full, deferred=later) if full.selected else full)
    return planned, usage


def _holders(op: Operation, tx: Tx, route: Route) -> tuple[str, ...]:
    """The providers that have a readable copy of the live object, the primary first."""
    found = [route.provider_id]
    if route.copies > 1 and "replicas" in op.engine.look(tx):
        rows = ext.copies_of(tx, route.namespace, [route.generation])
        found += [
            row.provider_id for row in rows if row.healthy and op.snapshot.provider(row.provider_id, row.target_fp)
        ]
    return tuple(dict.fromkeys(found))


# Admission


def enter(op: Operation, tx: Tx, now: int, scopes: Iterable[str] = ()) -> str | None:
    """Take the admission locks: strategy cursor, then the gates of all billing groups. Returns the cursor."""
    name = strategy_cursor(op.config)
    cursor = repo.lock_cursor(tx, op.namespace, name, now) if name else None
    repo.lock_gates(tx, {*op.snapshot.groups, *scopes}, now)
    op.engine.guard_writes(tx)
    return cursor


def check_preconditions(intent: Intent, route: Route | None) -> None:
    live = route is not None and route.live
    if intent.if_absent and live:
        raise BucketWeaveError("CONFLICT", "if_absent: the key exists")
    if intent.if_revision is not None and (route is None or not live or route.revision != intent.if_revision):
        raise BucketWeaveError("CONFLICT", "if_revision: the object has another revision")


def place(
    op: Operation,
    tx: Tx,
    intent: Intent,
    now: int,
    cursor: str | None,
    row: Transfer | None = None,
    avoid: frozenset[str] = frozenset(),
) -> Admission:
    """Choose a target and reserve on it. A `retryable` row becomes `reserved` again, with a new generation."""
    route = repo.get_route(tx, op.namespace, intent.key, lock=True)
    check_preconditions(intent, route)
    planned, usage = make_plan(op, tx, intent, now, route, cursor, avoid)
    if not planned.decision.selected:
        reasons = {entry.id: entry.reason for entry in planned.decision.candidates}
        lacking = {
            name
            for entry in op.snapshot.enabled
            if reasons.get(entry.id) == "UNSUPPORTED_CAPABILITY"
            for name in missing_capabilities(entry, intent.mode)
        }
        hints = [f"capability {', '.join(sorted(lacking))}"] if lacking else []
        if intent.mode == "direct":
            hints.append("use put with a stream")
        hint = ": ".join(hints) or None
        op.exhausted = planned.exhausted
        raise BucketWeaveError("NO_ELIGIBLE_PROVIDER", hint, reasons=reasons)
    chosen = [entry for entry in map(op.config.provider, planned.decision.selected) if entry is not None]
    provider = chosen[0]
    if planned.cursor is not None:
        name = strategy_cursor(op.config)
        assert name is not None
        repo.set_cursor(tx, op.namespace, name, planned.cursor, now)

    work = work_for(intent.mode, intent.held_size, intent.part_size)
    used = [amounts(work, entry.operations) for entry in chosen]
    held = [charges(entry.group, use, entry.limits, now) for entry, use in zip(chosen, used, strict=True)]
    generation = new_id()
    lease = op.lease_until()
    transfer_id = row.id if row else new_id()
    identity = {
        "state": "reserved",
        "generation": generation,
        "base_revision": route.revision if route else 0,
        "provider_id": provider.id,
        "target_fp": provider.fp,
        "physical_key": ids.published_key(provider.managed_prefix, generation),
        "staging_key": ids.staging_key(provider.managed_prefix, transfer_id) if intent.kind == "direct" else None,
        "stored_size": intent.held_size,
        "charges": charges_json(held[0]),
        "lease_owner": op.owner,
        "lease_until": lease,
        "next_at": lease,
        "policy_revision": op.config.policy_revision,
    }
    if row is not None:
        # The source of a copy may have changed since the first attempt; the token only covers what the caller passed.
        described = {
            "size": intent.size,
            "sha256": intent.sha256,
            "content_type": intent.content_type,
            "metadata": ids.canonical_json(dict(intent.metadata)),
            "tags": ids.canonical_json(dict(intent.tags)),
        }
        cleared = dict.fromkeys(("provider_version", "etag", "transform", "last_error", "final_after"))
        placed = repo.move(tx, row, now, attempt=row.attempt + 1, **identity, **described, **cleared)
    else:
        placed = Transfer(
            id=transfer_id,
            namespace=op.namespace,
            logical_key=intent.key,
            kind=intent.kind,
            provider_version=None,
            remote_upload_id=None,
            part_size=intent.part_size,
            size=intent.size,
            sha256=intent.sha256,
            etag=None,
            content_type=intent.content_type,
            metadata=ids.canonical_json(dict(intent.metadata)),
            tags=ids.canonical_json(dict(intent.tags)),
            transform=None,
            caller_scope=intent.caller_scope,
            idem_key=intent.idem_key,
            idem_fp=intent.idem_fp,
            attempt=1,
            fence=0,
            expires_at=None,
            final_after=None,
            last_error=None,
            result=None,
            created_at=now,
            updated_at=now,
            **identity,  # type: ignore[arg-type]
        )
        if not repo.add_transfer(tx, placed):
            raise Moved  # another call with the same token was faster
    copies: tuple[Replica, ...] = ()
    if len(chosen) > 1:
        # These rows make an interrupted copy recoverable. The transfer itself holds the charges of the primary.
        texts = [repo.NO_CHARGES, *map(charges_json, held[1:])]
        copies = tuple(writing_copy(placed, entry, text, now) for entry, text in zip(chosen, texts, strict=True))
        ext.add_rows(tx, copies)
    repo.add_usage(tx, repo.reserve(merge(charge for rows in held for charge in rows)), now)
    warnings = [
        crossed for entry, use in zip(chosen, used, strict=True) for crossed in _crossed_warnings(entry, usage, use)
    ]
    return Admission(placed, tuple(warnings), copies)


def is_countable(tx: Tx, scope: str, size: int) -> bool:
    """Whether so many more bytes fit into the counter of a billing group. The caller holds its gate."""
    return sum(repo.read_usage(tx, [scope], [""]).get((scope, "bytes", ""), (0, 0))) + size <= COUNTABLE.max


def writing_copy(row: Transfer, provider: Provider, held: str, now: int) -> Replica:
    return Replica(
        namespace=row.namespace,
        generation=row.generation,
        target_fp=provider.fp,
        provider_id=provider.id,
        logical_key=row.logical_key,
        physical_key=ids.published_key(provider.managed_prefix, row.generation),
        provider_version=None,
        ownership="managed",
        state="writing",
        stored_size=row.stored_size,
        etag=None,
        transfer_id=row.id,
        charges=held,
        verified_at=None,
        last_error=None,
        created_at=now,
        updated_at=now,
    )


def _crossed_warnings(
    provider: Provider, usage: Mapping[tuple[str, str, str], tuple[int, int]], used: Counter[str]
) -> tuple[tuple[str, str], ...]:
    crossed = []
    for limit in provider.limits:
        if limit.warn_percent is None:
            continue
        level = limit.max * limit.warn_percent
        before = sum(usage[provider.group, limit.metric, limit.window]) + provider.external_usage.get(limit.metric, 0)
        if before * 100 < level <= (before + used[limit.metric]) * 100:
            crossed.append((provider.id, limit.metric))
    return tuple(crossed)


# Settling


def used_in(row: Held, provider: Provider, sent: Sent, kept: Work, now: int) -> Deltas:
    """What was sent and is kept, as committed usage, in the windows that the row reserved in."""
    held = row.charge_rows
    scope = scope_of(row, provider)
    committed: Counter[tuple[str, str, str]] = Counter()
    committed[scope, "bytes", ""] = kept.bytes
    committed[scope, "objects", ""] = kept.objects
    used = amounts(Work(0, 0, sent.operations, sent.ingress, sent.egress), provider.operations)
    for metric, amount in used.items():
        windows = [charge.window for charge in held if (charge.scope, charge.metric) == (scope, metric)]
        for window in windows or [charge.window for charge in charges(scope, {metric: amount}, provider.limits, now)]:
            committed[scope, metric, window] = amount
    return {key: (0, amount) for key, amount in committed.items()}


def settlement(row: Held, provider: Provider | None, sent: Sent | None, kept: Work, now: int) -> Deltas:
    """Release what the row holds, and commit what was used. `sent` None: unknown, so all that was reserved counts."""
    released = {(charge.scope, charge.metric, charge.window): charge.amount for charge in row.charge_rows}
    if sent is None or provider is None:
        scope = scope_of(row, provider)
        committed = {key: amount for key, amount in released.items() if key[1] not in ("bytes", "objects")}
        committed |= {(scope, "bytes", ""): kept.bytes, (scope, "objects", ""): kept.objects}
    else:
        if row.kind == "direct" and row.state != "reserved":
            # Nobody can tell whether the holder of the ticket has sent its PUT.
            sent = Sent(sent.operations + Counter(put=1), sent.ingress + row.stored_size, sent.egress)
        committed = {key: amount for key, (_, amount) in used_in(row, provider, sent, kept, now).items()}
    return {key: (-released.get(key, 0), committed.get(key, 0)) for key in released.keys() | committed.keys()}


def scope_of(row: Held, provider: Provider | None) -> str:
    held = row.charge_rows
    return held[0].scope if held else provider.group if provider else row.provider_id


def sent_for(op: Operation, row: Held) -> Sent | None:
    """What this operation sent to the target of the row; None when nobody can say, because it is not configured."""
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    return op.sent(provider) if provider is not None else None


def gates_of(op: Operation, row: Held) -> set[str]:
    """The billing groups whose usage changes when this row ends."""
    scopes = {scope_of(row, op.snapshot.provider(row.provider_id, row.target_fp))}
    # Its further copies are known only once the row is locked, and that is after the gates.
    return scopes | op.snapshot.groups.keys() if "replicas" in op.engine.seen else scopes


def merged(*parts: Deltas) -> Deltas:
    total: Deltas = {}
    for part in parts:
        for key, (reserved, committed) in part.items():
            before = total.get(key, (0, 0))
            total[key] = (before[0] + reserved, before[1] + committed)
    return total


def occupancy(scope: str, size: int) -> str:
    """The charges of bytes that are stored: one object of this size."""
    return charges_json(merge([Charge(scope, "bytes", "", size), Charge(scope, "objects", "", 1)]))


def cleanup_row(
    source: Transfer | Route | Version,
    now: int,
    *,
    scope: str,
    policy_revision: str,
    physical_key: str | None = None,
    provider_version: str | None = None,
    final_after: int | None = None,
    remote_upload_id: str | None = None,
    occupied: bool = True,
) -> Transfer:
    """Bytes to delete. Its charges are the bytes and objects that are counted as committed for them."""
    return Transfer(
        id=new_id(),
        namespace=source.namespace,
        logical_key=source.logical_key,
        kind="cleanup",
        state="pending",
        generation=source.generation,
        base_revision=0,
        provider_id=source.provider_id,
        target_fp=source.target_fp,
        physical_key=physical_key or source.physical_key,
        staging_key=None,
        provider_version=provider_version,
        remote_upload_id=remote_upload_id,
        part_size=None,
        size=source.size,
        stored_size=source.stored_size,
        sha256=None,
        etag=None,
        content_type="",
        metadata="{}",
        tags="{}",
        transform=None,
        caller_scope=None,
        idem_key=None,
        idem_fp=None,
        charges=occupancy(scope, source.stored_size) if occupied else repo.NO_CHARGES,
        attempt=0,
        lease_owner=None,
        lease_until=0,
        fence=0,
        expires_at=None,
        next_at=now,
        final_after=final_after,
        last_error=None,
        result=None,
        policy_revision=policy_revision,
        created_at=now,
        updated_at=now,
    )


def ended(now: int, state: str, last_error: str | None, row: Transfer) -> dict[str, Any]:
    """The columns of a row that holds nothing any more."""
    keep = max(now, row.created_at + KEEP_RETRYABLE_MS) if state == "retryable" else now + KEEP_TERMINAL_MS
    return {
        "state": state,
        "charges": repo.NO_CHARGES,
        "lease_owner": None,
        "lease_until": 0,
        "next_at": keep,
        "last_error": last_error,
    }


@dataclass(frozen=True, slots=True)
class Leftover:
    """What an ended or abandoned identity may have left upstream."""

    final: bool
    staging: bool = False
    late_write: bool = False
    """The outcome of an upload is unknown: it may still land after the first deletion."""
    untouched: frozenset[str] = frozenset()
    """Targets of further copies to which nothing was sent."""


def end(
    op: Operation,
    tx: Tx,
    row: Transfer,
    now: int,
    *,
    state: str,
    last_error: str | None,
    left: Leftover,
    sent: Sent | None,
    fence: int | None = None,
) -> tuple[Transfer, list[Transfer]]:
    """Settle a row that will not be published as it is: commit what was sent, and hand its bytes to cleanup rows.

    The caller holds the gate of the row's billing group.
    """
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    scope = scope_of(row, provider)
    rows = []
    if left.final and row.kind == "copy" and "replicas" in op.engine.active(tx):
        # A copy that was found missing is written again at its own key: its row stays, and accounts for the key.
        copies = ext.copies_of(tx, row.namespace, [row.generation])
        if any(copy.target_fp == row.target_fp and copy.state != "writing" for copy in copies):
            left = replace(left, final=False)
    if left.final:
        rows.append(
            cleanup_row(
                row,
                now,
                scope=scope,
                policy_revision=row.policy_revision,
                provider_version=row.provider_version,
                final_after=now + LATE_WRITE_MS if left.late_write else row.final_after,
                # Its parts count until the session is gone. With evidence there is an object, and no session.
                remote_upload_id=row.remote_upload_id if row.state != "verifying" else None,
                # Nothing was sent for a row that is only reserved, so nothing of it is counted.
                occupied=row.state != "reserved",
            )
        )
    if left.staging:
        rows.append(staging_cleanup(row, now, scope))
    occupied = sum(1 for entry in rows if entry.charges != repo.NO_CHARGES)
    kept = Work(occupied * row.stored_size, occupied, {})
    deltas = settlement(row, provider, sent, kept, now)
    if "replicas" in op.engine.active(tx):
        for copy in ext.copies_written_by(tx, row):
            ext.remove(tx, copy)
            if copy.target_fp == row.target_fp:
                continue
            more, cleanup = give_up_copy(op, row, copy, now, left, None if sent is None else op.sent)
            deltas = merged(deltas, more)
            rows += cleanup
    changes = ended(now, state, last_error, row)
    if fence is not None:
        changes["fence"] = fence
    moved = repo.move(tx, row, now, **changes)
    for entry in rows:
        repo.add_transfer(tx, entry)
    repo.add_usage(tx, deltas, now)
    return moved, rows


def give_up_copy(
    op: Operation,
    row: Transfer,
    copy: Replica,
    now: int,
    left: Leftover,
    sent: Callable[[Provider], Sent] | None,
) -> tuple[Deltas, list[Transfer]]:
    """Settle one further copy of a write. Its row is removed by the caller."""
    provider = op.snapshot.provider(copy.provider_id, copy.target_fp)
    stored = replace(
        row, provider_id=copy.provider_id, target_fp=copy.target_fp, physical_key=copy.physical_key
    )  # fmt: skip
    occupied = left.final and row.state != "reserved" and copy.target_fp not in left.untouched
    rows = []
    if left.final and copy.target_fp not in left.untouched:
        rows.append(
            cleanup_row(
                stored,
                now,
                scope=scope_of(copy, provider),
                policy_revision=row.policy_revision,
                provider_version=copy.provider_version,
                final_after=now + LATE_WRITE_MS if left.late_write else row.final_after,
                occupied=occupied,
            )
        )
    kept = Work(row.stored_size, 1, {}) if occupied else NOTHING
    known = sent(provider) if sent is not None and provider is not None else None
    return settlement(copy, provider, known, kept, now), rows


def give_new_final_key(
    op: Operation, tx: Tx, row: Transfer, now: int, sent: Sent, **changes: Any
) -> tuple[Transfer, BucketWeaveError | None]:
    """A copy to the final key of a ticket may have been made, and no key is written twice (SPEC section 11).

    The old key goes to a cleanup row with its bytes committed, and the final copy is reserved again. Without room for
    it the row ends as `rejected` and the error is returned. The caller holds the gate.
    """
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    scope, size = scope_of(row, provider), row.stored_size
    if not is_countable(tx, scope, size) or (provider is not None and not _has_room(tx, provider, size, now)):
        reasons = {row.provider_id: "INSUFFICIENT_STORAGE"}
        error = BucketWeaveError("NO_ELIGIBLE_PROVIDER", reasons=reasons, operation_id=row.id)
        left = Leftover(final=True, staging=True, late_write=True)
        fence = changes.get("fence")
        ended_row, _ = end(op, tx, row, now, state="rejected", last_error=error.code, left=left, sent=sent, fence=fence)
        return ended_row, error
    generation = new_id()
    prefix = row.physical_key.removesuffix(f"/g/{row.generation}")
    renewed = {
        "generation": generation,
        "physical_key": ids.published_key(prefix, generation),
        "provider_version": None,
        "etag": None,
    }
    moved = repo.move(tx, row, now, **renewed, **changes)
    if "replicas" in op.engine.active(tx):
        for copy in ext.copies_written_by(tx, row):
            ext.remove(tx, copy)
    old = cleanup_row(
        row,
        now,
        scope=scope,
        policy_revision=row.policy_revision,
        provider_version=row.provider_version,
        final_after=now + LATE_WRITE_MS,
    )
    repo.add_transfer(tx, old)
    kept = Work(size, 1, {})
    if provider is not None:
        repo.add_usage(tx, used_in(row, provider, sent, kept, now), now)
    else:
        repo.add_usage(tx, {(scope, "bytes", ""): (0, kept.bytes), (scope, "objects", ""): (0, 1)}, now)
    return moved, None


def _has_room(tx: Tx, provider: Provider, size: int, now: int) -> bool:
    usage = used_by_limit(tx, [provider], now)
    more = {"bytes": size, "objects": 1}
    return all(
        sum(usage[provider.group, limit.metric, limit.window])
        + provider.external_usage.get(limit.metric, 0)
        + more[limit.metric]
        <= limit.max
        for limit in provider.limits
        if limit.metric in more
    )


def staging_cleanup(row: Transfer, now: int, scope: str) -> Transfer:
    """The ticket can be used until it expires, so the deletion is repeated once after that."""
    return cleanup_row(
        row,
        now,
        scope=scope,
        policy_revision=row.policy_revision,
        physical_key=row.staging_key,
        final_after=(row.expires_at or now) + STAGING_GRACE_MS,
    )


def landed(row: Transfer, *states: str) -> Callable[[Tx, object], bool]:
    """For a COMMIT without an answer: did the row reach one of these states?"""

    def ask(tx: Tx, _: object) -> bool:
        found = repo.get_transfer(tx, row.namespace, row.id)
        return found is not None and found.state in states and found.fence == row.fence

    return ask


def arrived(tx: Tx, row: Transfer) -> bool:
    """The same question for a transaction that returned the row as it wrote it."""
    found = repo.get_transfer(tx, row.namespace, row.id)
    return found is not None and (found.state, found.generation, found.fence, found.lease_owner) == (
        row.state,
        row.generation,
        row.fence,
        row.lease_owner,
    )
