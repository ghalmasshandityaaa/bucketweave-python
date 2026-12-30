"""Deleting: the tombstone first, then the bytes (SPEC section 10)."""

from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass, replace

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.repository import Moved, Route, Transfer
from ..domain import ids
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, action_for
from ..domain.model import DeleteReceipt
from ..domain.states import cleanup_delay
from ..ports import ProviderFailure
from . import generations, journal, transfers
from .engine import Operation, new_id

LEASE_MS = 60_000


def delete(op: Operation, key: str, *, if_revision: int | None = None) -> DeleteReceipt:
    ids.check_key(key)
    op.authorize("delete", key=key)
    return delete_route(op, key, if_revision)


@dataclass(frozen=True, slots=True)
class _Deleted:
    route: Route
    """The tombstone."""
    size: int
    generation: str
    provider_id: str
    marker: str | None
    cleanups: tuple[Transfer, ...]


def delete_route(op: Operation, key: str, if_revision: int | None = None) -> DeleteReceipt:
    """`delete` for callers inside of the library."""

    def work(tx: Tx) -> _Deleted | int:
        now = op.now()
        route = repo.get_route(tx, op.namespace, key, lock=True)
        active = op.engine.guard_writes(tx)
        live = route is not None and route.live
        if if_revision is not None and (route is None or not live or route.revision != if_revision):
            raise BucketWeaveError("CONFLICT", "if_revision: the object has another revision")
        if route is None or not live:
            return route.revision if route else 0
        if "versions" in active and active.versions != "enabled":
            version = ext.get_version(tx, op.namespace, route.generation)
            if version is not None and version.protected(now):
                raise BucketWeaveError("RETENTION", "the object is under retention or legal hold")
        tombstone = replace(
            route,
            state="deleted",
            revision=route.revision + 1,
            generation="",
            provider_id="",
            target_fp="",
            physical_key="",
            provider_version=None,
            ownership="",
            size=0,
            stored_size=0,
            sha256=None,
            etag=None,
            content_type="",
            metadata="{}",
            tags="{}",
            transform=None,
            policy_revision="",
            copies=0,
            updated_at=now,
        )
        repo.save_route(tx, tombstone, route)
        cleanups = generations.retire(op, tx, route, now)
        marker = None
        if active.versions == "enabled":
            marker = new_id()
            ext.add_rows(tx, [ext.version_of(tombstone, kind="marker", generation=marker, created_at=now)])
        journal.record(
            op,
            tx,
            now,
            active,
            event="object.deleted",
            action="delete",
            key=key,
            revision=tombstone.revision,
            generation=route.generation,
            provider_id=route.provider_id,
            operation_id=cleanups[0].id if cleanups else None,
            bytes=route.size,
        )
        return _Deleted(tombstone, route.size, route.generation, route.provider_id, marker, cleanups)

    def landed(tx: Tx, result: _Deleted | int) -> bool:
        if isinstance(result, int):
            return False
        if result.cleanups:
            return repo.get_transfer(tx, op.namespace, result.cleanups[0].id) is not None
        found = repo.get_route(tx, op.namespace, key)
        return found is not None and (found == result.route or found.revision > result.route.revision)

    deleted = op.db.write(work, landed=landed)
    if isinstance(deleted, int):
        return DeleteReceipt(key, False, deleted, "none")
    op.engine.checkpoint("deleted")
    operation_id = deleted.cleanups[0].id if deleted.cleanups else None
    op.emit(
        "object.deleted",
        outcome="ok",
        key=key,
        generation=deleted.generation,
        revision=deleted.route.revision,
        provider_id=deleted.provider_id,
        operation_id=operation_id,
        bytes=deleted.size,
    )
    physical = sweep_all(op, deleted.cleanups)
    return DeleteReceipt(key, True, deleted.route.revision, physical, operation_id)


def sweep_all(op: Operation, cleanups: Sequence[Transfer]) -> str:
    """One attempt at every copy. What became of the bytes: `deleted`, `pending` or `retained`."""
    ours = [row for row in cleanups if row.state != "done"]
    if not ours:
        return "retained"
    swept = [sweep_after_commit(op, row) for row in ours]
    return "deleted" if all(swept) else "pending"


def sweep_after_commit(op: Operation, row: Transfer) -> bool:
    """One attempt with what is left of the deadline. A failure only leaves the row for maintenance."""
    if row.state != "pending" or op.stopped:
        return False
    try:
        return sweep(op, row).done
    except BucketWeaveError:
        return False


@dataclass(frozen=True, slots=True)
class Swept:
    done: bool = False
    failed: bool = False


def sweep(op: Operation, row: Transfer) -> Swept:
    """Delete the bytes of a cleanup row, and confirm it, before they stop counting."""
    provider = op.snapshot.provider(row.provider_id, row.target_fp)
    if provider is None:
        return _postpone(op, row, None, "ROUTE_UNAVAILABLE")
    if provider.mode == "read-only":
        return _postpone(op, row, provider, None)
    if op.engine.health.state(provider.fp, "delete", op.now()) == "open":
        return _postpone(op, row, provider, "PROVIDER_UNAVAILABLE")

    def take(tx: Tx) -> Transfer | None:
        now = op.now()
        op.engine.guard_writes(tx)
        if repo.get_cursors(tx, [(op.namespace, "meta:restored"), (repo.SHARED, "meta:restored")]):
            return None  # an older catalog was restored, and may not know what a key holds now
        if repo.is_referenced(tx, row.target_fp, row.physical_key):
            return None
        return repo.take_lease(tx, row, op.owner, now, now + LEASE_MS)

    try:
        leased = op.db.write(take)
    except Moved:
        return Swept()
    if leased is None:
        return _postpone(op, row, provider, "CONFLICT")
    failure = None
    try:
        gone = _delete_bytes(op, provider, leased)
    except ProviderFailure as error:
        failure = error
    if failure is not None:
        action = action_for(failure.failure_class, status=failure.status, upstream_code=failure.upstream_code)
        return _postpone(op, leased, provider, action.code)
    if not gone:
        return _postpone(op, leased, provider, "PROVIDER_REJECTED")
    return _confirm(op, leased, provider)


def _delete_bytes(op: Operation, provider: Provider, row: Transfer) -> bool:
    backend = op.backend(provider)
    key, version = row.physical_key, row.provider_version
    if (upload_id := row.remote_upload_id) is not None:
        # The parts first: without the session no late part and no `complete` can bring bytes back.
        op.call(provider, "delete", "multipart_abort", lambda: backend.abort_upload(key, upload_id))
        if op.call(provider, "delete", "list", lambda: backend.stored_parts(key, upload_id)) is not None:
            return False
    if not provider.can("versionedBucket"):
        op.call(provider, "delete", "delete", lambda: backend.delete(key, version))
        return op.call(provider, "delete", "head", lambda: backend.head(key, version)) is None
    # A plain DELETE would only hide the bytes.
    for found in op.call(provider, "delete", "list", lambda: backend.versions(key)):
        op.call(provider, "delete", "delete", lambda found=found: backend.delete(key, found))  # type: ignore[misc]
    return not op.call(provider, "delete", "list", lambda: backend.versions(key))


def _settle(op: Operation, tx: Tx, row: Transfer, provider: Provider | None, release: bool, now: int) -> None:
    held = {(charge.scope, charge.metric, charge.window): charge.amount for charge in row.charge_rows}
    deltas: Counter[tuple[str, str, str]] = Counter()
    if provider is not None:
        for key, (_, amount) in transfers.used_in(row, provider, op.sent(provider), transfers.NOTHING, now).items():
            deltas[key] += amount
    if release:
        deltas.subtract(held)
    repo.add_usage(tx, {key: (0, amount) for key, amount in deltas.items()}, now)


def _confirm(op: Operation, row: Transfer, provider: Provider) -> Swept:
    def work(tx: Tx) -> bool:
        now = op.now()
        repo.lock_gates(tx, {charge.scope for charge in row.charge_rows}, now)
        done = row.final_after is None or now >= row.final_after
        if done:
            changes = transfers.ended(now, "done", None, row)
        else:
            # An upload or a ticket may still write this key, so the deletion is repeated once that is over.
            assert row.final_after is not None
            changes = {"lease_owner": None, "lease_until": 0, "next_at": row.final_after, "last_error": None}
        repo.move(tx, row, now, **changes)
        _settle(op, tx, row, provider, done, now)
        return done

    try:
        done = op.db.write(work, landed=transfers.landed(row, "done"))
    except Moved:
        return Swept()
    op.settled(provider)
    return Swept(done=done)


def _postpone(op: Operation, row: Transfer, provider: Provider | None, code: str | None) -> Swept:
    """`code` None: nothing failed, the target is only not to be written to now."""

    def work(tx: Tx) -> None:
        now = op.now()
        repo.lock_gates(tx, {charge.scope for charge in row.charge_rows}, now)
        if row.lease_owner is None:  # else the pause of a moving database waits for this
            op.engine.guard_writes(tx)
        changes = {
            "attempt": row.attempt + (1 if code else 0),
            "lease_owner": None,
            "lease_until": 0,
            "next_at": now + cleanup_delay(row.attempt),
            "last_error": code,
        }
        repo.move(tx, row, now, **changes)
        _settle(op, tx, row, provider, False, now)

    try:
        op.db.write(work)
    except Moved:
        return Swept()
    if provider is not None:
        op.settled(provider)
    return Swept(failed=code is not None)
