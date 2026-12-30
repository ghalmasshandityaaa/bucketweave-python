"""Rules that delete objects and old versions: planned first, then applied to what is still as planned."""

from collections.abc import Iterator, Sequence
from typing import Any

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Job
from ..domain import ids
from ..domain import lifecycle as rules_
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.jobs import dedupe_key, is_name
from ..domain.lifecycle import LifecycleRule
from ..domain.model import LifecycleAction, LifecyclePlan, LifecycleResult
from . import jobs
from .engine import Operation
from .remove import delete_route
from .versions import remove_version

PAGE = 100
CHANGED = ("CONFLICT", "NOT_FOUND")


def _keys_after(op: Operation, prefix: str, after: str | None) -> list[str]:
    """Keys with an object or a version, in the order of their bytes."""
    low, inclusive = (prefix, True) if after is None or after < prefix else (after, False)

    def work(tx: Tx) -> list[str]:
        keys = {route.logical_key for route in repo.list_live(tx, op.namespace, low, inclusive, PAGE)}
        if "versions" in op.engine.look(tx):
            keys |= set(ext.versioned_keys(tx, op.namespace, low, inclusive, PAGE))
        return sorted(keys)[:PAGE]

    return [key for key in op.db.read(work) if key.startswith(prefix)]


def _plan_key(op: Operation, rules: Sequence[LifecycleRule], key: str) -> list[LifecycleAction]:
    """Each object and version once, by the first rule that removes it."""
    now = op.now()

    def work(tx: Tx) -> tuple[Any, list[ext.Version]]:
        route = repo.get_route(tx, op.namespace, key)
        known = "versions" in op.engine.look(tx)
        return route, ext.list_versions(tx, op.namespace, key) if known else []

    route, versions = op.db.read(work)
    actions = []
    if route is not None and route.live:
        tags = repo.parse_texts(route.tags)
        row = next((row for row in versions if row.generation == route.generation), None)
        # With versions the bytes stay, and so does what protects them.
        protected = row is not None and row.protected(now) and op.db.read(op.engine.look).versions != "enabled"
        for rule in rules:
            if rule.noncurrent is None and rules_.matches(rule, route, tags, route.updated_at, now):
                actions.append(
                    LifecycleAction(rule.id, "delete", key, route.generation, route.revision, route.size, protected)
                )
                break
    old = [row for row in versions if row.noncurrent_at is not None and not row.marker]
    for place, row in enumerate(old):
        tags, since = repo.parse_texts(row.tags), row.noncurrent_at or 0
        for rule in rules:
            if (
                rule.noncurrent is not None
                and rules_.is_old(rule.noncurrent, place, since, now)
                and rules_.matches(rule, row, tags, row.created_at, now)
            ):
                actions.append(
                    LifecycleAction(
                        rule.id, "delete-version", key, row.generation, row.revision, row.size, row.protected(now)
                    )
                )
                break
    return actions


def plan(op: Operation, rules: Sequence[LifecycleRule], *, cursor: str | None, max_actions: int) -> LifecyclePlan:
    rules_.check(rules)
    if type(max_actions) is not int or not 1 <= max_actions <= 100_000:
        raise invalid_argument("max_actions", "must be an integer from 1 to 100000")
    op.authorize("maintain")
    prefix = rules_.common_prefix(rules)
    actions: list[LifecycleAction] = []
    position = None if cursor is None else ids.decode_cursor(cursor, op.namespace, prefix, "")
    examined = 0

    def result(after: str | None) -> LifecyclePlan:
        following = None if after is None else ids.encode_cursor(op.namespace, prefix, "", after)
        return LifecyclePlan(tuple(rules), tuple(actions), examined, op.now(), following)

    while keys := _keys_after(op, prefix, position):
        for key in keys:
            if (len(actions) >= max_actions or op.stopped) and position is not None:
                return result(position)
            actions += _plan_key(op, rules, key)
            examined += 1
            position = key
    return result(None)


def _authorize(op: Operation, rules: Sequence[LifecycleRule]) -> None:
    """Once for everything below the prefix of the rules, not for every object."""
    op.authorize("maintain")
    prefix = rules_.common_prefix(rules)
    if any(rule.noncurrent is None for rule in rules):
        op.authorize("delete", prefix=prefix)
    if any(rule.noncurrent is not None for rule in rules):
        op.authorize("permanent-delete", prefix=prefix)


def apply_one(op: Operation, rules: Sequence[LifecycleRule], action: LifecycleAction) -> LifecycleResult:
    """Only if the rules still say so: the object may have been replaced, or newer versions be gone."""

    def outcome(what: str, code: str | None = None) -> LifecycleResult:
        return LifecycleResult(action, what, code)

    # `protected` may have changed either way, and is checked again below.
    planned = {(found.kind, found.generation, found.revision) for found in _plan_key(op, rules, action.key)}
    if (action.kind, action.generation, action.revision) not in planned:
        return outcome("changed")
    try:
        if action.kind == "delete":
            delete_route(op, action.key, action.revision)
        else:
            remove_version(op, action.key, action.generation)
    except BucketWeaveError as error:
        if error.code in ("CATALOG_UNAVAILABLE", "CLOSED"):
            raise
        if error.code == "RETENTION":
            return outcome("retained", error.code)
        return outcome("changed" if error.code in CHANGED else "failed", error.code)
    return outcome("deleted")


def apply(op: Operation, planned: LifecyclePlan, *, max_items: int, max_bytes: int | None) -> list[LifecycleResult]:
    if not isinstance(planned, LifecyclePlan):
        raise invalid_argument("plan", "must be the result of plan()")
    if type(max_items) is not int or max_items < 1:
        raise invalid_argument("max_items", "must be an integer from 1")
    rules_.check(planned.rules)
    _authorize(op, planned.rules)
    return list(_applied(op, planned, max_items, max_bytes))


def _applied(op: Operation, planned: LifecyclePlan, max_items: int, max_bytes: int | None) -> Iterator[LifecycleResult]:
    size = 0
    for action in planned.actions[:max_items]:
        if op.stopped or (max_bytes is not None and size + action.size > max_bytes):
            return
        done = apply_one(op, planned.rules, action)
        size += action.size if done.outcome == "deleted" else 0
        yield done


# As a job


def start(op: Operation, name: str, rules: Sequence[LifecycleRule]) -> Job:
    if not is_name(name):
        raise invalid_argument("name", "must match ^[a-z0-9][a-z0-9_-]{0,62}$")
    rules_.check(rules)
    _authorize(op, rules)
    return jobs.start(
        op, "lifecycle", dedupe_key("lifecycle", name=name), {"rules": [rule.document() for rule in rules]}
    )


def lifecycle_step(turn: jobs.Turn) -> jobs.Step:
    """The next keys, up to the first one with something to delete."""
    op, job = turn.op, turn.job
    rules = [LifecycleRule.parse(rule) for rule in job.parameters["rules"]]
    prefix, position = rules_.common_prefix(rules), job.position
    keys = _keys_after(op, prefix, position)
    for count, key in enumerate(keys, 1):
        found = [apply_one(op, rules, action) for action in _plan_key(op, rules, key)]
        position = key
        if found:
            turn.results += found
            done = [entry for entry in found if entry.outcome == "deleted"]
            return jobs.Step(
                position,
                done=len(done),
                failed=sum(entry.outcome == "failed" for entry in found),
                skipped=sum(entry.outcome == "retained" for entry in found),
                bytes=sum(entry.action.size for entry in done),
            )
        if count >= turn.items or turn.over:
            return jobs.Step(position)
    return jobs.Step(position, finished=not keys)
