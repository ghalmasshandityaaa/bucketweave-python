"""What becomes of a generation: published, replaced, kept as a version, copied, removed (EXTENSIONS section 2).

Every path that gives up published bytes goes through `discard` or `drop_copy`, and every path that makes a generation
current through `install`.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Any

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Replica, Version
from ..catalog.repository import Moved, Route, Transfer
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError
from ..domain.jobs import dedupe_key
from ..domain.model import Receipt
from ..domain.windows import Work
from . import jobs, journal, transfers
from .engine import Operation, Sent, Snapshot
from .transfers import (
    KEEP_TERMINAL_MS,
    Leftover,
    cleanup_row,
    end,
    ended,
    occupancy,
    scope_of,
    settlement,
    staging_cleanup,
)

ACTIONS = {"put": "write", "direct": "complete", "multipart": "complete", "copy": "copy-destination"}
Holder = Route | Version


def scope_at(op: Operation, tx: Tx, where: Holder | Replica) -> str:
    """The billing group that published bytes without charges of their own count for."""
    provider = op.snapshot.provider(where.provider_id, where.target_fp)
    return provider.group if provider else repo.group_of(tx, where.namespace, where.provider_id, where.target_fp)


# Finding


@dataclass(frozen=True, slots=True)
class Generation:
    """A stored generation of a key: current, or an older version, or both a route and its versions row."""

    route: Route | None
    version: Version | None
    copies: tuple[Replica, ...]
    """All copies in read order. Without rows of its own a generation has the one that its route describes."""

    @property
    def holder(self) -> Holder:
        found = self.route or self.version
        assert found is not None
        return found

    @property
    def healthy(self) -> tuple[Replica, ...]:
        return tuple(copy for copy in self.copies if copy.healthy)

    def protected(self, now: int) -> bool:
        return self.version is not None and self.version.protected(now)


def copy_of(op: Operation, tx: Tx, holder: Holder, now: int) -> Replica:
    """The replicas row for the copy that a route or version describes."""
    external = holder.ownership == "external"
    return Replica(
        namespace=holder.namespace,
        generation=holder.generation,
        target_fp=holder.target_fp,
        provider_id=holder.provider_id,
        logical_key=holder.logical_key,
        physical_key=holder.physical_key,
        provider_version=holder.provider_version,
        ownership="external" if external else "managed",
        state="healthy",
        stored_size=holder.stored_size,
        etag=holder.etag,
        transfer_id=None,
        charges=occupancy(scope_at(op, tx, holder), holder.stored_size),
        verified_at=None,
        last_error=None,
        created_at=now,
        updated_at=now,
    )


def read_order(op: Operation, primary: str, copies: Iterable[Replica]) -> list[Replica]:
    """The primary first, then the base order of the providers."""

    def place(copy: Replica) -> tuple[bool, bool, int, int, str]:
        provider = op.snapshot.provider(copy.provider_id, copy.target_fp)
        rank = (provider.priority, provider.ordinal) if provider else (0, 0)
        return copy.target_fp != primary, provider is None, *rank, copy.provider_id

    return sorted(copies, key=place)


def find_generation(
    op: Operation, tx: Tx, key: str, generation: str | None = None, lock: bool = True
) -> Generation | None:
    """A generation of a key, the current one for None. With `lock` the route is locked, which guards all of it."""
    route = repo.get_route(tx, op.namespace, key, lock=lock)
    active = op.engine.active(tx) if lock else op.engine.look(tx)
    current = route if route is not None and route.live and generation in (None, route.generation) else None
    if generation is None:
        if current is None:
            return None
        generation = current.generation
    version = ext.get_version(tx, op.namespace, generation) if "versions" in active else None
    if version is not None and (version.logical_key != key or version.marker):
        version = None
    if current is None and version is None:
        return None
    holder: Any = current or version
    copies = ext.copies_of(tx, op.namespace, [generation]) if "replicas" in active else []
    if all(copy.state == "writing" for copy in copies):
        copies.append(copy_of(op, tx, holder, op.now()))
    return Generation(current, version, tuple(read_order(op, holder.target_fp, copies)))


def route_revision(op: Operation, tx: Tx, found: Generation) -> int:
    """Of the key, which has moved on if the generation is an old one."""
    route = found.route or repo.get_route(tx, op.namespace, found.holder.logical_key)
    return route.revision if route is not None else found.holder.revision


# Removing


def check_removable(generation: Generation, now: int) -> None:
    if generation.protected(now):
        raise BucketWeaveError("RETENTION", "the generation is under retention or legal hold")


def discard(op: Operation, tx: Tx, holder: Holder, now: int) -> tuple[Transfer, ...]:
    """Hand every copy of a generation that nothing refers to any more to a cleanup row.

    The caller has checked retention and removes the row that referred to it.
    """
    copies: list[Replica] = []
    if "replicas" in op.engine.active(tx):
        # A copy that is being written belongs to its transfer, which will find the generation gone.
        copies = [copy for copy in ext.copies_of(tx, op.namespace, [holder.generation]) if copy.state != "writing"]
        for copy in copies:
            ext.remove(tx, copy)
    return tuple(drop_copy(op, tx, holder, copy, now) for copy in copies or [copy_of(op, tx, holder, now)])


def drop_copy(op: Operation, tx: Tx, holder: Holder, copy: Replica, now: int, next_at: int | None = None) -> Transfer:
    """The cleanup row for one published copy, stored. The replicas row is removed by the caller."""
    where = {name: getattr(copy, name) for name in ("provider_id", "target_fp", "physical_key")}
    managed = copy.ownership == "managed"
    scope = scope_of(copy, op.snapshot.provider(copy.provider_id, copy.target_fp))
    row = cleanup_row(
        replace(holder, **where),
        now,
        scope=scope,
        policy_revision=op.config.policy_revision,
        provider_version=copy.provider_version,
        occupied=managed,
    )
    if next_at is not None:
        row = replace(row, next_at=next_at)
    if not managed:
        # The bytes of an adopted object are not ours to delete, but they stop counting.
        row = replace(row, state="done", next_at=now + KEEP_TERMINAL_MS)
        freed = {(scope, "bytes", ""): (0, -copy.stored_size), (scope, "objects", ""): (0, -1)}
        repo.add_usage(tx, freed, now)
    repo.add_transfer(tx, row)
    return row


def retire(op: Operation, tx: Tx, route: Route, now: int) -> tuple[Transfer, ...]:
    """The live generation of `route` is replaced or deleted. No cleanup rows: it stays as a version."""
    active = op.engine.active(tx)
    if "versions" in active:
        kept = ext.end_current(tx, route.namespace, route.logical_key, now)
        if not kept and active.versions == "enabled":
            ext.add_rows(tx, [ext.version_of(route, noncurrent_at=now, updated_at=now)])
            kept = 1
        if kept:
            return ()
    return discard(op, tx, route, now)


# Publishing


def install(
    op: Operation, tx: Tx, route: Route, previous: Route | None, now: int, copies: Sequence[Replica] = ()
) -> tuple[Transfer, ...] | None:
    """Make `route` the current state of its key, and retire what `previous` held. The caller has locked the route.

    `copies` are the healthy ones, when there are several. None: the route was changed since `previous` was read.
    Returns the cleanup rows of the previous generation.
    """
    if not repo.save_route(tx, route, previous):
        return None
    active = op.engine.active(tx)
    cleanups: tuple[Transfer, ...] = ()
    if previous is not None and previous.live:
        cleanups = retire(op, tx, previous, now)
    elif previous is not None and "versions" in active:
        ext.end_current(tx, route.namespace, route.logical_key, now)  # the marker of the delete
    if active.versions == "enabled":
        ext.add_rows(tx, [ext.version_of(route, created_at=now)])
    if "replicas" in active:
        for copy in copies or [copy_of(op, tx, route, now)]:
            ext.put_row(tx, copy)
    return cleanups


def want_copies(op: Operation, tx: Tx, key: str, generation: str, copies: int) -> None:
    """Store a repair job in this transaction. Only where jobs were turned on, which deferred copies do."""
    if "jobs" in op.engine.active(tx):
        name, params = dedupe_key("repair", generation=generation), {"copies": str(copies)}
        jobs.add(op, tx, "repair", name, params, logical_key=key, generation=generation)


@dataclass(frozen=True, slots=True)
class Published:
    receipt: Receipt | None
    replaced: bool
    cleanups: tuple[Transfer, ...]
    error: BucketWeaveError | None = None


def _refused_now(newest: Snapshot, tx: Tx, where: Transfer | Replica, now: int) -> str | None:
    """The mode and limits of the newest configuration, which may be stricter than at admission."""
    entry = newest.config.provider(where.provider_id)
    if entry is None or entry.mode == "disabled" or entry.fp != where.target_fp:
        return "DISABLED"
    if entry.mode != "active":
        return "READ_ONLY" if entry.mode == "read-only" else "CORDONED"
    usage = transfers.used_by_limit(tx, [entry], now)
    for limit in entry.limits:
        used = sum(usage[entry.group, limit.metric, limit.window]) + entry.external_usage.get(limit.metric, 0)
        if limit.metric in ("bytes", "objects") and used > limit.max:
            return "INSUFFICIENT_STORAGE"
    return None


def publish(op: Operation, tx: Tx, row: Transfer, sent: Sent | None, now: int) -> Published:
    """Make a verified generation the current one, or settle the row as refused. SPEC section 7, step 5."""
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    scope = scope_of(row, provider)
    repo.lock_gates(tx, transfers.gates_of(op, row), now)
    previous = repo.get_route(tx, row.namespace, row.logical_key, lock=True)
    locked = repo.get_transfer(tx, row.namespace, row.id, lock=True)
    if locked is None or (locked.state, locked.fence, locked.lease_owner) != ("verifying", row.fence, row.lease_owner):
        raise Moved
    active = op.engine.guard_writes(tx)
    direct = row.kind == "direct"
    left = Leftover(final=True, staging=direct)

    def refuse(state: str, error: BucketWeaveError) -> Published:
        _, rows = end(op, tx, row, now, state=state, last_error=error.code, left=left, sent=sent)
        return Published(None, False, tuple(rows), error)

    if row.kind == "copy" and _exists(op, tx, previous, row.generation):
        # A further copy of a stored generation, made by a job that ended here. The job makes it again.
        return refuse("aborted", BucketWeaveError("CONFLICT", operation_id=row.id))
    if (previous.revision if previous else 0) != row.base_revision:
        return refuse("superseded", BucketWeaveError("CONFLICT", operation_id=row.id))
    written = ext.copies_written_by(tx, row) if "replicas" in active else []
    others = [copy for copy in written if copy.target_fp != row.target_fp]
    targets: list[Transfer | Replica] = [row, *others]
    for where in targets:
        reason = _refused_now(op.engine.snapshot, tx, where, now)
        if reason is not None:
            reasons = {where.provider_id: reason}
            error = BucketWeaveError("NO_ELIGIBLE_PROVIDER", reasons=reasons, operation_id=row.id)
            return refuse("aborted", error)

    replaced = previous is not None and previous.live
    route = Route(
        namespace=row.namespace,
        logical_key=row.logical_key,
        state="live",
        revision=row.base_revision + 1,
        generation=row.generation,
        provider_id=row.provider_id,
        target_fp=row.target_fp,
        physical_key=row.physical_key,
        provider_version=row.provider_version,
        ownership="managed",
        size=row.size,
        stored_size=row.stored_size,
        sha256=row.sha256,
        etag=row.etag,
        content_type=row.content_type,
        metadata=row.metadata,
        tags=row.tags,
        transform=row.transform,
        copies=1 + len(others),
        policy_revision=row.policy_revision,
        created_at=previous.created_at if previous is not None and previous.live else now,
        updated_at=now,
    )
    copies = [copy_of(op, tx, route, now)] if others else []
    deltas = []
    for copy in others:
        entry = op.snapshot.provider(copy.provider_id, copy.target_fp)
        known = op.sent(entry) if sent is not None and entry is not None else None
        deltas.append(settlement(copy, entry, known, Work(row.stored_size, 1, {}), now))
        stored = occupancy(scope_of(copy, entry), row.stored_size)
        copies.append(
            replace(
                copy, state="healthy", transfer_id=None, stored_size=row.stored_size, charges=stored, updated_at=now
            )
        )
    cleanups = install(op, tx, route, previous, now, copies)
    if cleanups is None:
        return refuse("superseded", BucketWeaveError("CONFLICT", operation_id=row.id))
    if direct:
        staged = staging_cleanup(row, now, scope)
        repo.add_transfer(tx, staged)
        cleanups = (*cleanups, staged)
    if route.copies < op.config.copies:
        want_copies(op, tx, route.logical_key, route.generation, op.config.copies)
    receipt = Receipt(
        key=row.logical_key,
        generation=row.generation,
        revision=route.revision,
        provider_id=row.provider_id,
        size=row.size,
        stored_size=row.stored_size,
        content_type=row.content_type,
        operation_id=row.id,
        sha256=row.sha256,
        etag=row.etag,
        copies=route.copies,
        deferred=max(0, op.config.copies - route.copies),
    )
    objects = 2 if direct else 1
    deltas.append(settlement(row, provider, sent, Work(objects * row.stored_size, objects, {}), now))
    repo.move(tx, row, now, **ended(now, "committed", None, row), result=receipt.stored())
    repo.add_usage(tx, transfers.merged(*deltas), now)
    journal.record(
        op,
        tx,
        now,
        active,
        event=event_of(op, replaced),
        action=ACTIONS[row.kind],
        key=row.logical_key,
        revision=route.revision,
        generation=row.generation,
        provider_id=row.provider_id,
        operation_id=row.id,
        bytes=row.size,
    )
    return Published(receipt, replaced, cleanups)


def event_of(op: Operation, replaced: bool) -> str:
    return op.publishes or ("object.replaced" if replaced else "object.created")


def _exists(op: Operation, tx: Tx, route: Route | None, generation: str) -> bool:
    if route is not None and route.generation == generation:
        return True
    return "versions" in op.engine.active(tx) and ext.get_version(tx, op.namespace, generation) is not None


# Moving


def repoint(op: Operation, tx: Tx, found: Generation, copies: Sequence[Replica], now: int) -> Generation:
    """After its copies changed: the route and the versions row name a healthy copy, and the route counts them.

    With no healthy copy left they stay as they are, and the route counts zero.
    """
    primary = found.holder.target_fp
    ordered = tuple(read_order(op, primary, copies))
    healthy = [copy for copy in ordered if copy.healthy]
    names = ("provider_id", "target_fp", "physical_key", "provider_version", "ownership", "etag")
    where = {name: getattr(healthy[0], name) for name in names} if healthy else {}
    route, version = found.route, found.version
    if route is not None:
        moved = replace(route, **where, copies=len(healthy), revision=route.revision + 1, updated_at=now)
        if not repo.save_route(tx, moved, route):
            raise Moved
        route = moved
    if version is not None and any(getattr(version, name) != value for name, value in where.items()):
        version = ext.change(tx, version, now, **where)
    return Generation(route, version, ordered)


def provider_at(op: Operation, copy: Replica) -> Provider | None:
    return op.snapshot.provider(copy.provider_id, copy.target_fp)
