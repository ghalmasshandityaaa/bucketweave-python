"""Reading stored copies back to see whether they are still what was written (EXTENSIONS section 4)."""

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import replace
from typing import Any

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Replica
from ..domain import ids
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.jobs import dedupe_key
from ..domain.model import CopyCheck, ScrubReport
from . import jobs
from .engine import Operation
from .fetching import Copy, Fetch, Plain, copy_at, same_etag
from .generations import Generation, find_generation
from .read import head_copy
from .replicas import current, flag_copy, heal_copy, save_copies

CHUNK = 1 << 20
COUNTED = {"ok": "ok", "quarantined": "quarantined", "missing": "missing", "skipped": "skipped"}


def check_generation(op: Operation, found: Generation) -> tuple[list[CopyCheck], int]:
    """Read every copy completely. What differs is quarantined, what is gone is missing, and both are repaired from a
    healthy one. A copy that was set aside before and is what was recorded is healthy again. A known hash decides
    alone: etag and version may differ, as after a bucket or directory was copied or restored, and are recorded anew.
    Returns the outcomes and the number of bytes read."""
    holder = found.holder
    outcomes: list[CopyCheck] = []
    hashes: dict[str, str] = {}
    answers: dict[str, dict[str, Any]] = {}
    read = 0
    aside = [copy for copy in found.copies if copy.state in ("missing", "quarantined")]
    for copy in (*found.healthy, *aside):
        problem = None
        try:
            hashes[copy.target_fp], answers[copy.target_fp] = _hash(op, found, copy)
            read += copy.stored_size
        except BucketWeaveError as error:
            problem = error
        if problem is None:
            continue
        if problem.code == "KEY_UNAVAILABLE":
            outcomes.append(CopyCheck(copy.provider_id, "skipped", problem.code))
        elif jobs.interrupted(op, problem):
            raise problem
        elif copy in aside:
            outcomes.append(CopyCheck(copy.provider_id, copy.state, problem.code))
        elif problem.code == "INTEGRITY":
            outcomes.append(_flag(op, found, copy, "quarantined", "INTEGRITY"))
        elif problem.cause == "missing":
            outcomes.append(_flag(op, found, copy, "missing", problem.code))
        else:
            outcomes.append(CopyCheck(copy.provider_id, "unreachable", problem.code))
    for copy in aside:
        seen = hashes.pop(copy.target_fp, None)
        if seen is None:
            continue
        if seen == holder.sha256:
            heal_copy(op, holder.logical_key, holder.generation, copy.target_fp, answers[copy.target_fp])
            outcomes.append(CopyCheck(copy.provider_id, "ok"))
        else:
            outcomes.append(CopyCheck(copy.provider_id, copy.state, copy.last_error))
    expected = holder.sha256
    if expected is None:
        if len(set(hashes.values())) == 1 and len(hashes) == len(found.healthy):
            [expected] = set(hashes.values())
        elif len(set(hashes.values())) > 1:
            for copy in found.healthy:
                if copy.target_fp in hashes:
                    outcomes.append(CopyCheck(copy.provider_id, "unknown", "INTEGRITY"))
            return outcomes, read
    good = {}
    for copy in found.healthy:
        seen = hashes.get(copy.target_fp)
        if seen is None:
            continue
        if expected is not None and seen != expected:
            outcomes.append(_flag(op, found, copy, "quarantined", "INTEGRITY"))
        else:
            good[copy.target_fp] = answers[copy.target_fp]
            outcomes.append(CopyCheck(copy.provider_id, "ok"))
    if good:
        _note(op, found, good, expected if holder.sha256 is None else None)
    return outcomes, read


def _hash(op: Operation, found: Generation, copy: Replica) -> tuple[str, dict[str, Any]]:
    """SHA-256 of the object as this copy has it, and what of its etag and version has to be recorded anew."""
    where = copy_at(op, copy)
    if where is None:
        raise BucketWeaveError("ROUTE_UNAVAILABLE", provider_id=copy.provider_id)
    # A backend may not say the size with a GET, and an early end does not show that the object is longer.
    head = head_copy(op, where)
    answer: dict[str, Any] = {}
    if found.holder.sha256 is not None:
        if head is None and where.version is not None:
            where = replace(where, version=None)
            head = head_copy(op, where)
        if head is not None:
            where = replace(where, etag=head.etag, version=head.version or where.version)
        if not same_etag(copy.etag, where.etag):
            answer["etag"] = where.etag
        if where.version != copy.provider_version:
            answer["provider_version"] = where.version
    if head is not None and head.size != copy.stored_size:
        raise BucketWeaveError("INTEGRITY", "the size differs", provider_id=copy.provider_id)
    gone: list[Copy] = []
    fetch, digest = Fetch(op, [where], copy.stored_size, missing=gone.append), hashlib.sha256()
    problem = None
    try:
        plain = Plain(op, found.holder, fetch, range(found.holder.size))
        while chunk := plain.read(CHUNK):
            digest.update(chunk)
    except BucketWeaveError as error:
        problem = error
    finally:
        fetch.close()
        op.record_all_sent()
    if problem is None:
        return digest.hexdigest(), answer
    if problem.cause == "missing" and (head is not None or not gone):
        problem.cause = None  # two answers that differ, or no bucket: nothing says that the copy is gone
    raise problem


def _flag(op: Operation, found: Generation, copy: Replica, state: str, code: str) -> CopyCheck:
    op.engine.activate("replicas", "jobs")
    flag_copy(op, found.holder.logical_key, found.holder.generation, copy.target_fp, state, code)
    return CopyCheck(copy.provider_id, state, code)


def _note(op: Operation, found: Generation, good: Mapping[str, dict[str, Any]], sha256: str | None) -> None:
    """The time of the check, where a copy has a row, the hash of an object that had none, and an etag or version that
    the store has given to the same bytes since."""
    holder = found.holder

    def work(tx: Tx) -> None:
        now = op.now()
        latest = find_generation(op, tx, holder.logical_key, holder.generation)
        if latest is None:
            return
        if "replicas" in op.engine.active(tx):
            save_copies(op, tx, latest.copies)
            for copy in latest.healthy:
                if copy.target_fp in good:
                    ext.change(tx, copy, now, verified_at=now, **good[copy.target_fp])
        new = good.get(latest.holder.target_fp)
        if new:
            if latest.route is not None:
                changed = replace(latest.route, **new)
                repo.store_answer(tx, latest.route, changed.etag, changed.provider_version)
            if latest.version is not None and latest.version.target_fp == latest.holder.target_fp:
                ext.change(tx, latest.version, now, **new)
        if sha256 is not None and latest.holder.sha256 is None:
            repo.store_hash(tx, op.namespace, holder.logical_key, holder.generation, sha256)
            if latest.version is not None:
                ext.change(tx, latest.version, now, sha256=sha256)

    op.db.write(work)


# Calls


def verify(op: Operation, key: str) -> list[CopyCheck]:
    return check_generation(op, current(op, key))[0]


class _Tally:
    def __init__(self) -> None:
        self.counts = dict.fromkeys(("examined", "ok", "quarantined", "missing", "failed", "skipped", "bytes"), 0)

    def add(self, outcomes: Sequence[CopyCheck], size: int) -> None:
        self.counts["bytes"] += size
        for outcome in outcomes:
            self.counts["examined"] += 1
            self.counts[COUNTED.get(outcome.outcome, "failed")] += 1

    def report(self, cursor: str | None = None) -> ScrubReport:
        return ScrubReport(**self.counts, cursor=cursor)


def sample(op: Operation, count: int) -> ScrubReport:
    """Check some objects picked by chance."""
    if type(count) is not int or not 1 <= count <= 1000:
        raise invalid_argument("count", "must be an integer from 1 to 1000")
    # Generations are random, so whatever follows a random one is a random choice.
    begin = f"{int(op.engine.random() * 2**32):08x}"
    keys = op.db.read(lambda tx: repo.sample_live(tx, op.namespace, begin, count))
    tally = _Tally()
    for key in keys:
        if op.stopped:
            break
        found = op.db.read(lambda tx, key=key: find_generation(op, tx, key, lock=False))  # type: ignore[misc]
        if found is None:
            continue
        try:
            tally.add(*check_generation(op, found))
        except BucketWeaveError:
            if not op.stopped:
                raise
    return tally.report()


def _check_key(op: Operation, key: str) -> tuple[list[CopyCheck], int]:
    """Every copy of every generation of a key."""

    def work(tx: Tx) -> list[Generation]:
        generations = []
        if "versions" in op.engine.look(tx):
            rows = ext.list_versions(tx, op.namespace, key)
            generations = [row.generation for row in rows if not row.marker]
        route = repo.get_route(tx, op.namespace, key)
        if route is not None and route.live and route.generation not in generations:
            generations.insert(0, route.generation)
        found = [find_generation(op, tx, key, generation, lock=False) for generation in generations]
        return [entry for entry in found if entry is not None]

    outcomes: list[CopyCheck] = []
    read = 0
    for found in op.db.read(work):
        checked, size = check_generation(op, found)
        outcomes += checked
        read += size
        op.heartbeat()
    return outcomes, read


def next_keys(op: Operation, position: str | None, prefix: str) -> list[str]:
    """Live keys and keys that only have old versions, in order."""
    low, first = (prefix, True) if position is None else (position, False)

    def work(tx: Tx) -> list[str]:
        keys = {route.logical_key for route in repo.list_live(tx, op.namespace, low, first, 50)}
        if "versions" in op.engine.look(tx):
            old = ext.versioned_keys(tx, op.namespace, low, first, 50)
            # Beyond the end of a full page the other list may have keys that this one has not shown yet.
            ends = [max(part, key=str.encode) for part in (sorted(keys), old) if len(part) == 50]
            keys |= set(old)
            if ends:
                last = min(ends, key=str.encode)
                keys = {key for key in keys if key.encode() <= last.encode()}
        return sorted(keys, key=str.encode)

    return [key for key in op.db.read(work) if key.startswith(prefix)]


def scrub(op: Operation, *, prefix: str, max_items: int, max_bytes: int | None, cursor: str | None) -> ScrubReport:
    """Check key by key within bounds."""
    if type(max_items) is not int or max_items < 1:
        raise invalid_argument("max_items", "must be an integer from 1")
    if prefix:
        ids.check_key(prefix, "prefix")
    position = None if cursor is None else ids.decode_cursor(cursor, op.namespace, prefix, "")
    tally, keys = _Tally(), 0
    while page := next_keys(op, position, prefix):
        for key in page:
            full = max_bytes is not None and tally.counts["bytes"] >= max_bytes
            following = None if position is None else ids.encode_cursor(op.namespace, prefix, "", position)
            if keys >= max_items or full or op.stopped:
                return tally.report(following)
            try:
                tally.add(*_check_key(op, key))
            except BucketWeaveError:
                if following is None or not op.stopped:
                    raise
                return tally.report(following)  # the next call begins with this key
            keys += 1
            position = key
    return tally.report()


def start_scrub(op: Operation, prefix: str) -> ext.Job:
    if prefix:
        ids.check_key(prefix, "prefix")
    return jobs.start(op, "scrub", dedupe_key("scrub"), {"prefix": prefix})


def scrub_step(turn: jobs.Turn) -> jobs.Step:
    keys = next_keys(turn.op, turn.job.position, turn.job.parameters["prefix"])
    if not keys:
        return jobs.Step(finished=True)
    outcomes, read = _check_key(turn.op, keys[0])
    turn.results += outcomes
    tally = _Tally()
    tally.add(outcomes, read)
    counts = tally.counts
    bad = counts["quarantined"] + counts["missing"] + counts["failed"]
    return jobs.Step(position=keys[0], done=counts["ok"], failed=bad, skipped=counts["skipped"], bytes=read)
