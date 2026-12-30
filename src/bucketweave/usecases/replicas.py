"""Further copies of a stored generation: made, moved, checked off and given up (EXTENSIONS section 3).

A copy keeps the generation, so on a target its physical key is always the same one. A target on which that key exists,
is being written or waits for its deletion is never chosen.
"""

from collections.abc import Callable, Mapping, Sequence
from contextlib import suppress
from dataclasses import replace
from typing import Any

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Replica
from ..catalog.repository import Moved, Transfer
from ..domain import ids
from ..domain.config import Provider
from ..domain.errors import Action, BucketWeaveError, invalid_argument
from ..domain.jobs import dedupe_key
from ..domain.model import CopyInfo
from ..domain.windows import Work, amounts, charges, charges_json, work_for
from ..ports import ProviderFailure
from . import jobs, journal, transfers
from .body import Upload
from .engine import Operation, new_id
from .fetching import Fetch, copy_at
from .generations import (
    Generation,
    check_removable,
    drop_copy,
    find_generation,
    provider_at,
    repoint,
    route_revision,
    want_copies,
)
from .publish import Evidence
from .remove import sweep_after_commit
from .transfers import Admission, Intent, Leftover, ended, occupancy, settlement, writing_copy
from .write import Put, Uncertain

WAIT_FOR_OTHERS_MS = 30_000
Finish = Callable[[Tx, Generation, Replica, int], Generation]
"""Stores what a finished copy means, in the transaction that commits it."""


def copies_wanted(op: Operation, copies: int | None) -> int:
    if copies is None:
        return op.config.copies
    if type(copies) is not int or not 1 <= copies <= 5:
        raise invalid_argument("copies", "must be an integer from 1 to 5")
    return copies


def save_copies(op: Operation, tx: Tx, copies: Sequence[Replica]) -> None:
    """Also the row of a generation that had none, because it is older than the feature."""
    if "replicas" in op.engine.active(tx):
        for copy in copies:
            ext.put_row(tx, copy)


# One more copy


class _CopyTo(Put):
    """The attempts on one target. The stored bytes are sent as they are, and there is no other identity to move to."""

    @property
    def stored_size(self) -> int:
        return self.row.stored_size

    def _seal(self) -> None:
        return

    def _move(self, avoid: set[str], action: Action, failure: ProviderFailure, stay: bool = False) -> bool:
        if stay:
            return False
        raise self._give_up(action.code, failure)

    def send(self) -> tuple[Transfer, Evidence]:
        self._advance("transmitting")
        try:
            self._upload()
        except Uncertain as uncertain:
            # Unlike a write of the application, this can simply be done again on another target.
            problem = self._give_up("PROVIDER_UNAVAILABLE", uncertain.failure)
        else:
            assert self.here.evidence is not None
            return self.row, self.here.evidence
        raise problem


def make_copy(
    op: Operation,
    key: str,
    generation: str,
    finish: Finish,
    *,
    most: int | None = None,
    leaving: str | None = None,
    providers: Sequence[str] | None = None,
) -> Generation | None:
    """Copy a generation to one more target, which the planner chooses.

    None: there is nothing to do, because the generation is gone or has `most` copies already, those that are being
    written included. `leaving` is the target that the copy will replace, so its failure domain is free.
    """
    reserved = op.db.write(lambda tx: _reserve(op, tx, key, generation, most, leaving, providers))
    if reserved is None:
        return None
    found, intent, admission = reserved
    sources = [copy for row in found.healthy if (copy := copy_at(op, row)) is not None]
    size = found.holder.stored_size
    op.engine.checkpoint("copy-reserved")

    def stored_bytes() -> "_Stored":
        return _Stored(Fetch(op, sources, size), size)

    copier = _CopyTo(op, intent, Upload(stored_bytes, size), admission)
    missing = None
    try:
        row, evidence = copier.send()
        op.engine.checkpoint("copy-sent")
        return _commit(op, row, evidence, copier.here.provider, finish, late=copier.here.unknown)
    except BucketWeaveError as error:
        if error.cause != "missing":
            raise
        missing = error
    finally:
        op.record_all_sent()
    if op.db.read(lambda tx: find_generation(op, tx, key, generation, lock=False)) is None:
        return None  # replaced or deleted meanwhile, and its bytes with it
    raise missing


class _Stored:
    def __init__(self, fetch: Fetch, size: int) -> None:
        self._fetch = fetch
        self._size = size
        self._read: Callable[[int], bytes] | None = None

    def read(self, size: int = -1, /) -> bytes:
        if self._read is None:
            self._read = self._fetch.open(range(self._size))
        return self._read(self._size if size < 0 else size)

    def close(self) -> None:
        self._fetch.close()


def _reserve(
    op: Operation,
    tx: Tx,
    key: str,
    generation: str,
    most: int | None,
    leaving: str | None,
    providers: Sequence[str] | None,
) -> tuple[Generation, Intent, Admission] | None:
    now = op.now()
    repo.lock_gates(tx, op.snapshot.groups, now)
    found = find_generation(op, tx, key, generation)
    if found is None or (leaving is not None and all(copy.target_fp != leaving for copy in found.copies)):
        return None
    present = [copy for copy in found.copies if copy.state in ("healthy", "writing")]
    if most is not None and len(present) >= most:
        return None
    if not any(provider_at(op, copy) for copy in found.healthy):
        raise BucketWeaveError("ROUTE_UNAVAILABLE", "there is no healthy copy to copy from")
    active, holder = op.engine.active(tx), found.holder
    # What was found missing may be written again: the same bytes under the same key.
    missing = {copy.target_fp for copy in found.copies if copy.state == "missing" and copy.target_fp != leaving}
    taken = {copy.target_fp for copy in found.copies} - missing
    taken |= ext.pending_deletions(tx, op.namespace, key, generation)
    domains = {entry.domain for copy in present if copy.target_fp != leaving and (entry := provider_at(op, copy))}
    free = [
        entry.id
        for entry in op.snapshot.enabled
        if entry.fp not in taken and entry.domain not in domains and (providers is None or entry.id in providers)
    ]
    intent = Intent(
        kind="copy",
        mode="streamed-copy",
        key=key,
        size=holder.size,
        stored_size=holder.stored_size,
        content_type=holder.content_type,
        metadata={},
        tags=repo.parse_texts(holder.tags),
        sha256=holder.sha256 if holder.transform is None else None,
        providers=tuple(free),
    )
    planned, _ = transfers.make_plan(op, tx, intent, now, None, None, frozenset(), one=True)
    if not planned.decision.selected:
        reasons = {entry.id: entry.reason for entry in planned.decision.candidates}
        raise BucketWeaveError("NO_ELIGIBLE_PROVIDER", "no target for one more copy", reasons=reasons)
    provider = op.config.provider(planned.decision.selected[0])
    assert provider is not None
    physical_key = ids.published_key(provider.managed_prefix, generation)
    again = provider.fp in missing
    if not again and (repo.is_referenced(tx, provider.fp, physical_key) or repo.in_work(tx, provider.fp, physical_key)):
        raise BucketWeaveError("CONFLICT", "another object is recorded under the key there", provider_id=provider.id)
    work = work_for(intent.mode, holder.stored_size)
    if again:
        work = replace(work, bytes=0, objects=0)  # the row of the missing copy still counts them
    used = amounts(work, provider.operations)
    held = charges(provider.group, used, provider.limits, now)
    lease = op.lease_until()
    row = Transfer(
        id=new_id(),
        namespace=op.namespace,
        logical_key=key,
        kind="copy",
        state="reserved",
        generation=generation,
        base_revision=found.route.revision if found.route else 0,
        provider_id=provider.id,
        target_fp=provider.fp,
        physical_key=physical_key,
        staging_key=None,
        provider_version=None,
        remote_upload_id=None,
        part_size=None,
        size=holder.size,
        stored_size=holder.stored_size,
        sha256=holder.sha256,
        etag=None,
        content_type=holder.content_type,
        metadata=holder.metadata,
        tags=holder.tags,
        transform=holder.transform,
        caller_scope=None,
        idem_key=None,
        idem_fp=None,
        charges=charges_json(held),
        attempt=1,
        lease_owner=new_id(),
        lease_until=lease,
        fence=0,
        expires_at=None,
        next_at=lease,
        final_after=None,
        last_error=None,
        result=None,
        policy_revision=op.config.policy_revision,
        created_at=now,
        updated_at=now,
    )
    repo.add_transfer(tx, row)
    if "replicas" in active and not again:
        ext.add_rows(tx, [writing_copy(row, provider, repo.NO_CHARGES, now)])
    repo.add_usage(tx, repo.reserve(held), now)
    return found, intent, Admission(row, ())


def _commit(
    op: Operation, row: Transfer, evidence: Evidence, provider: Provider, finish: Finish, *, late: bool
) -> Generation | None:
    sent, etag, version = op.sent(provider), evidence.etag, evidence.version

    def work(tx: Tx) -> tuple[Generation | None, list[Transfer]]:
        now = op.now()
        repo.lock_gates(tx, transfers.gates_of(op, row), now)
        found = find_generation(op, tx, row.logical_key, row.generation)
        op.engine.guard_writes(tx)
        if found is None:
            # Deleted or replaced while it was copied.
            left = Leftover(final=True, late_write=late)
            _, rows = transfers.end(op, tx, row, now, state="aborted", last_error="CONFLICT", left=left, sent=sent)
            return None, rows
        copy = replace(
            writing_copy(row, provider, occupancy(provider.group, row.stored_size), now),
            state="healthy",
            transfer_id=None,
            etag=etag,
            provider_version=version,
        )
        counted = any(entry.target_fp == copy.target_fp and entry.state == "missing" for entry in found.copies)
        kept = Work(0, 0, {}) if counted else Work(row.stored_size, 1, {})
        after = finish(tx, found, copy, now)
        # Both steps of the state machine, in one transaction: the evidence is of no use without the rows above.
        moved = repo.move(tx, row, now, state="verifying", etag=etag, provider_version=version)
        repo.move(tx, moved, now, **ended(now, "committed", None, moved))
        repo.add_usage(tx, settlement(row, provider, sent, kept, now), now)
        _journal(op, tx, after, copy.provider_id, "copy.repaired", now, operation_id=row.id)
        return after, []

    try:
        after, cleanups = op.db.write(
            work, landed=lambda tx, _: transfers.landed(row, "committed", "aborted")(tx, None)
        )
    except Moved:
        pass
    else:
        op.settled(provider)
        for cleanup in cleanups:
            sweep_after_commit(op, cleanup)
        if after is not None:
            op.emit(
                "copy.repaired",
                outcome="ok",
                key=row.logical_key,
                generation=row.generation,
                provider_id=provider.id,
                operation_id=row.id,
                bytes=row.stored_size,
            )
        return after
    raise BucketWeaveError("CONFLICT", "another process took the copy over", operation_id=row.id)


def _journal(
    op: Operation,
    tx: Tx,
    found: Generation,
    provider_id: str,
    event: str,
    now: int,
    operation_id: str | None = None,
    outcome: str = "ok",
) -> None:
    journal.record(
        op,
        tx,
        now,
        op.engine.active(tx),
        event=event,
        action="maintain",
        key=found.holder.logical_key,
        revision=route_revision(op, tx, found),
        generation=found.holder.generation,
        provider_id=provider_id,
        operation_id=operation_id,
        bytes=found.holder.stored_size,
        outcome=outcome,
    )


def add_copy(op: Operation, key: str, generation: str, copies: int) -> Generation | None:
    """One copy more, up to `copies`. None when there is nothing to do."""

    def finish(tx: Tx, found: Generation, copy: Replica, now: int) -> Generation:
        rows = [*(entry for entry in found.copies if entry.target_fp != copy.target_fp), copy]
        save_copies(op, tx, rows)
        return repoint(op, tx, found, rows, now)

    return make_copy(op, key, generation, finish, most=copies)


def relocate(
    op: Operation,
    key: str,
    generation: str,
    from_fp: str,
    *,
    providers: Sequence[str] | None = None,
    link_grace_ms: int = 0,
) -> Generation | None:
    """Move one copy of a generation to another target. The old bytes are deleted after `link_grace_ms`.

    None when the source has no copy of it any more.
    """
    before = op.db.read(lambda tx: find_generation(op, tx, key, generation, lock=False))
    if before is None:
        return None
    version = before.version
    if version is not None and version.provider_enforced and version.protected(op.now()):
        raise BucketWeaveError("RETENTION", "the provider keeps the bytes until the retention ends")

    def finish(tx: Tx, found: Generation, copy: Replica, now: int) -> Generation:
        old = next((entry for entry in found.copies if entry.target_fp == from_fp), None)
        if old is None:
            raise Moved
        if "replicas" in op.engine.active(tx):
            ext.remove(tx, old)
        rows = [*(entry for entry in found.copies if entry.target_fp not in (from_fp, copy.target_fp)), copy]
        save_copies(op, tx, rows)
        # Not under retention rules: the generation stays, and only its place changes.
        drop_copy(op, tx, found.holder, old, now, next_at=now + link_grace_ms)
        return repoint(op, tx, found, rows, now)

    return make_copy(op, key, generation, finish, leaving=from_fp, providers=providers)


# Copies that are found to be bad


def flag_copy(op: Operation, key: str, generation: str, fp: str, state: str, code: str) -> Generation | None:
    """A copy is `missing` or `quarantined`: it is not read any more, the route moves away, and a repair is stored.

    None when the generation or the copy has changed meanwhile.
    """

    def work(tx: Tx) -> tuple[Generation, Replica] | None:
        now = op.now()
        found = find_generation(op, tx, key, generation)
        if "replicas" not in op.engine.guard_writes(tx):
            return None  # there is no row to flag, and a read turns no feature on
        bad = next((copy for copy in found.healthy if copy.target_fp == fp), None) if found else None
        if found is None or bad is None:
            return None
        flagged = replace(bad, state=state, last_error=code, updated_at=now)
        rows = [flagged if copy is bad else copy for copy in found.copies]
        save_copies(op, tx, rows)
        after = repoint(op, tx, found, rows, now)
        wanted = max(op.config.copies, len(found.healthy))
        if after.healthy:
            want_copies(op, tx, key, generation, wanted)
        _journal(op, tx, after, bad.provider_id, "copy.quarantined", now, outcome="failed")
        return after, flagged

    try:
        result = op.db.write(work)
    except Moved:
        return None
    if result is None:
        return None
    after, flagged = result
    op.emit(
        "copy.quarantined",
        outcome="failed",
        key=key,
        generation=generation,
        provider_id=flagged.provider_id,
        code=code,
    )
    return after


def heal_copy(op: Operation, key: str, generation: str, fp: str, answer: Mapping[str, Any]) -> None:
    """A copy that was missing or quarantined was read completely, and is what was recorded: it is read again.
    `answer` is the etag and version that the store gives it now."""

    def work(tx: Tx) -> Replica | None:
        now = op.now()
        found = find_generation(op, tx, key, generation)
        op.engine.guard_writes(tx)
        bad = next((copy for copy in found.copies if copy.target_fp == fp), None) if found else None
        if found is None or bad is None or bad.state not in ("missing", "quarantined"):
            return None
        good = replace(bad, state="healthy", last_error=None, verified_at=now, updated_at=now, **answer)
        rows = [good if copy is bad else copy for copy in found.copies]
        save_copies(op, tx, rows)
        after = repoint(op, tx, found, rows, now)
        _journal(op, tx, after, good.provider_id, "copy.verified", now)
        return good

    healed = None
    with suppress(Moved):
        healed = op.db.write(work)
    if healed is not None:
        op.emit("copy.verified", outcome="ok", key=key, generation=generation, provider_id=healed.provider_id)


# Jobs


def repair_step(turn: jobs.Turn) -> jobs.Step:
    op, job = turn.op, turn.job
    assert job.logical_key is not None
    assert job.generation is not None
    key, generation, copies = job.logical_key, job.generation, int(job.parameters["copies"])
    op.engine.activate("replicas")
    after = add_copy(op, key, generation, copies)
    if after is not None:
        size = after.holder.stored_size
        return jobs.Step(done=1, bytes=size, finished=len(after.healthy) >= copies)
    found = op.db.read(lambda tx: find_generation(op, tx, key, generation, lock=False))
    if found is None or len(found.healthy) >= copies:
        return jobs.Step(finished=True)
    return jobs.Step(wait_ms=WAIT_FOR_OTHERS_MS)  # somebody else is writing the copy


def backfill_step(turn: jobs.Turn) -> jobs.Step:
    """The next objects, up to the first one that needs a copy."""
    op, job = turn.op, turn.job
    prefix, copies = job.parameters["prefix"], int(job.parameters["copies"])
    op.engine.activate("replicas")
    position, skipped = job.position or "", 0
    low, first = max(prefix, position), position < prefix
    routes = op.db.read(lambda tx: repo.list_live(tx, op.namespace, low, first, 50))
    for route in routes:
        if not route.logical_key.startswith(prefix):
            return jobs.Step(position=position, skipped=skipped, finished=True)
        position = route.logical_key
        size = made = 0
        problem = None
        try:
            _give_rows(op, position, route.generation)
            while (after := add_copy(op, position, route.generation, copies)) is not None:
                size += after.holder.stored_size
                made += 1
                turn.beat()
        except BucketWeaveError as error:
            problem = error
        if problem is not None:
            if jobs.interrupted(op, problem):
                raise problem
            op.db.write(lambda tx, key=position, of=route.generation: want_copies(op, tx, key, of, copies))  # type: ignore[misc]
            return jobs.Step(position=position, skipped=skipped, failed=1, bytes=size)
        if made:
            return jobs.Step(position=position, skipped=skipped, done=1, bytes=size)
        skipped += 1
        if skipped >= turn.items:
            return jobs.Step(position=position, skipped=skipped)
    return jobs.Step(position=position or None, skipped=skipped, finished=len(routes) < 50)


def _give_rows(op: Operation, key: str, generation: str) -> None:
    def work(tx: Tx) -> None:
        found = find_generation(op, tx, key, generation)
        if found is not None and not ext.copies_of(tx, op.namespace, [generation]):
            save_copies(op, tx, found.copies)

    op.db.write(work)


def start_backfill(op: Operation, copies: int | None, prefix: str) -> Any:
    if prefix:
        ids.check_key(prefix, "prefix")
    params = {"copies": str(copies_wanted(op, copies)), "prefix": prefix}
    op.engine.activate("replicas", "jobs")
    return jobs.start(op, "backfill", dedupe_key("backfill"), params)


# Calls


def current(op: Operation, key: str) -> Generation:
    ids.check_key(key)
    found = op.db.read(lambda tx: find_generation(op, tx, key, lock=False))
    if found is None:
        raise BucketWeaveError("NOT_FOUND")
    return found


def info_of(copy: Replica) -> CopyInfo:
    return CopyInfo(
        provider_id=copy.provider_id,
        state=copy.state,
        stored_size=copy.stored_size,
        etag=copy.etag,
        verified_at=copy.verified_at,
        last_error=copy.last_error,
    )


def replicate(op: Operation, key: str, copies: int | None) -> Generation:
    """Make the missing copies of the live object now."""
    wanted = copies_wanted(op, copies)
    found = current(op, key)
    op.engine.activate("replicas")
    while (after := add_copy(op, key, found.holder.generation, wanted)) is not None:
        found = after
    return current(op, key)


def trim(op: Operation, key: str, copies: int | None, include_quarantined: bool) -> Generation:
    """Give up the copies beyond `copies`, those that are read last first."""
    wanted = copies_wanted(op, copies)
    current(op, key)

    def work(tx: Tx) -> tuple[Generation, list[Transfer]]:
        now = op.now()
        found = find_generation(op, tx, key)
        op.engine.guard_writes(tx)
        if found is None:
            raise BucketWeaveError("NOT_FOUND")
        extra = list(found.healthy[wanted:])
        if include_quarantined and len(found.healthy) >= wanted:
            extra += [copy for copy in found.copies if copy.state in ("quarantined", "missing")]
        if not extra:
            return found, []
        check_removable(found, now)
        for copy in extra:
            ext.remove(tx, copy)
        rows = [drop_copy(op, tx, found.holder, copy, now) for copy in extra]
        after = repoint(op, tx, found, [copy for copy in found.copies if copy not in extra], now)
        _journal(op, tx, after, extra[0].provider_id, "copy.repaired", now)
        return after, rows

    after, cleanups = op.db.write(work)
    for cleanup in cleanups:
        sweep_after_commit(op, cleanup)
    return after


def repair(op: Operation, max_items: int) -> list[Any]:
    """Work on the stored repairs now, whether they are due or not."""
    if type(max_items) is not int or max_items < 1:
        raise invalid_argument("max_items", "must be an integer from 1")
    done = []
    for job in jobs.list_jobs(op, kind="repair", state="pending", limit=min(max_items, 1000)):
        if op.stopped:
            break
        try:
            done.append(jobs.run(op, job).job)
        except BucketWeaveError as error:
            if error.code not in ("IN_PROGRESS", "CONFLICT", "NOT_FOUND"):
                raise
    return done
