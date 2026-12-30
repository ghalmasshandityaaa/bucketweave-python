"""Objects that are in a bucket already: looked at, recorded where they are, or copied (EXTENSIONS section 11)."""

from collections.abc import Container, Iterable, Mapping, Sequence
from dataclasses import replace
from typing import Any

from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Job
from ..catalog.repository import Route
from ..domain import ids
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.jobs import dedupe_key
from ..domain.model import KeyResult, Receipt, UpstreamObject, UpstreamPage
from ..ports import Head, Inspector, ProviderFailure, Stream
from . import jobs, journal
from .body import Upload
from .engine import Operation, failure_error, new_id, read_chunk
from .generations import install
from .publish import check_content
from .transfers import is_countable
from .write import DEFAULT_TYPE, make_intent, write

ORIGIN = "import"
OWNERSHIP = ("external", "managed")
PAGE = 100
TAKEN = "the upstream object belongs to another key, namespace or managed prefix"


def _provider(op: Operation, provider_id: str) -> Provider:
    provider = op.config.provider(provider_id)
    if provider is None or provider.mode == "disabled":
        raise invalid_argument("provider_id", "names no enabled provider")
    return provider


# Looking


def _place(provider: Provider) -> str:
    return ids.place(provider.driver, provider.endpoint, provider.bucket)


def _is_of_another(provider: Provider, key: str) -> bool:
    """It has the form of a key under another managed prefix. Even without a row it belongs to somebody: perhaps the
    catalog of another database has it."""
    return ids.prefix_in(key) not in (None, provider.managed_prefix)


def _taken(op: Operation, provider: Provider, keys: Sequence[str]) -> set[str]:
    """Those upstream keys that may not be adopted or copied, because somebody has them already."""
    taken = {key for key in keys if _is_of_another(provider, key)}
    rest = [key for key in keys if key not in taken]
    for start in range(0, len(rest), PAGE):
        some = rest[start : start + PAGE]
        taken |= op.db.read(lambda tx, some=some: repo.taken_in(tx, _place(provider), some))  # type: ignore[misc]
    return taken


def look(op: Operation, provider: Provider, prefix: str, after: str, limit: int) -> UpstreamPage:
    backend = op.backend(provider)
    if not isinstance(backend, Inspector) or not provider.can("list"):
        raise BucketWeaveError("UNSUPPORTED", "capability list", provider_id=provider.id)
    failure = None
    try:
        page = op.call_again(
            provider, "read", "list", lambda: backend.list(prefix, after, limit), op.config.retry.read_attempts
        )
    except ProviderFailure as error:
        failure = error
    finally:
        op.record_sent(provider)
    if failure is not None:
        raise failure_error(failure, provider_id=provider.id)
    if page.more and not page.items:
        raise BucketWeaveError("PROVIDER_UNAVAILABLE", "an empty page although more follows", provider_id=provider.id)
    keys = [item.key for item in page.items]
    known = op.db.read(lambda tx: repo.taken_in(tx, _place(provider), keys)) if keys else set()

    def kind(key: str) -> str:
        if key in known:
            return "managed"
        ours = key.startswith(f"{provider.managed_prefix}/") or ids.prefix_in(key) is not None
        return "foreign" if ours else "external"

    items = tuple(UpstreamObject(item.key, item.size, item.etag, kind(item.key)) for item in page.items)
    return UpstreamPage(items, keys[-1] if page.more and keys else None)


def scan(op: Operation, provider_id: str, *, prefix: str, cursor: str | None, limit: int) -> UpstreamPage:
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise invalid_argument("limit", "must be an integer from 1 to 1000")
    if cursor is not None and not isinstance(cursor, str):
        raise invalid_argument("cursor", "must be the cursor of the page before")
    op.authorize("maintain")
    return look(op, _provider(op, provider_id), prefix, cursor or "", limit)


def _head(op: Operation, provider: Provider, upstream: str) -> Head:
    backend = op.backend(provider)
    failure = None
    found: Head | None = None
    try:
        found = op.call_again(
            provider, "read", "head", lambda: backend.head(upstream, None), op.config.retry.read_attempts
        )
    except ProviderFailure as error:
        failure = error
    finally:
        op.record_sent(provider)
    if failure is not None:
        raise failure_error(failure, provider_id=provider.id)
    if found is None:
        raise BucketWeaveError("NOT_FOUND", "the store has no such key", provider_id=provider.id)
    return found


# Recording


def adopt_one(op: Operation, provider: Provider, upstream: str, key: str, ownership: str) -> None:
    ids.check_key(key)
    head = _head(op, provider, upstream)
    if not ids.is_size(head.size):
        raise invalid_argument("size", "of the upstream object is over 2**50")
    begun = op.now()
    found = Route(
        namespace=op.namespace,
        logical_key=key,
        state="live",
        revision=1,
        generation=new_id(),
        provider_id=provider.id,
        target_fp=provider.fp,
        physical_key=upstream,
        provider_version=head.version,
        ownership=ownership,
        size=head.size,
        stored_size=head.size,
        sha256=head.sha256,
        etag=head.etag,
        content_type=head.content_type or DEFAULT_TYPE,
        metadata="{}",
        tags="{}",
        transform=None,
        copies=1,
        policy_revision=op.config.policy_revision,
        created_at=begun,
        updated_at=begun,
    )
    refusal = check_content(op, found)
    op.record_all_sent()
    if refusal is not None:
        raise refusal

    def work(tx: Tx) -> Route:
        now = op.now()
        repo.lock_place(tx, _place(provider))
        repo.lock_gates(tx, {provider.group}, now)
        previous = repo.get_route(tx, op.namespace, key, lock=True)
        active = op.engine.guard_writes(tx)
        if previous is not None and previous.live:
            raise BucketWeaveError("CONFLICT", "the key exists")
        if repo.taken_in(tx, _place(provider), [upstream]):
            raise BucketWeaveError("CONFLICT", TAKEN)
        if not is_countable(tx, provider.group, head.size):
            raise BucketWeaveError("NO_ELIGIBLE_PROVIDER", reasons={provider.id: "INSUFFICIENT_STORAGE"})
        revision = previous.revision + 1 if previous else 1
        route = replace(found, revision=revision, created_at=now, updated_at=now)
        if install(op, tx, route, previous, now) is None:
            raise BucketWeaveError("CONFLICT", "the key exists")
        used = {(provider.group, "bytes", ""): (0, head.size), (provider.group, "objects", ""): (0, 1)}
        repo.add_usage(tx, used, now)
        journal.record(
            op,
            tx,
            now,
            active,
            event="object.created",
            action="write",
            key=key,
            revision=route.revision,
            generation=route.generation,
            provider_id=provider.id,
            bytes=head.size,
            origin=ORIGIN,
            details={"ownership": ownership},
        )
        return route

    def landed(tx: Tx, route: Route) -> bool:
        stored = repo.get_route(tx, op.namespace, key)
        return stored is not None and stored.generation == route.generation

    route = op.db.write(work, landed=landed)
    op.emit(
        "object.created",
        outcome="ok",
        key=key,
        generation=route.generation,
        revision=route.revision,
        provider_id=provider.id,
        bytes=route.size,
    )


# Copying


class _Foreign:
    """The upstream object as a body. It has to be the same one at the end as at the beginning."""

    def __init__(self, op: Operation, provider: Provider, upstream: str, head: Head) -> None:
        self._op = Operation(op.engine, max(1, op.remaining()))
        self._provider = provider
        self._upstream = upstream
        self._head = head
        self._stream: Stream | None = None

    def _ask(self, operation: str, request: Any) -> Any:
        failure = None
        try:
            return self._op.call(self._provider, "read", operation, request)
        except ProviderFailure as error:
            failure = error
        raise failure_error(failure, provider_id=self._provider.id)

    def read(self, size: int = -1, /) -> bytes:
        backend, head = self._op.backend(self._provider), self._head
        if self._stream is None:
            self._stream = self._ask("get", lambda: backend.get(self._upstream, 0, None, head.version))
            self._op.sent(self._provider).egress += head.size
        failure = None
        try:
            chunk = read_chunk(self._stream, size)
        except ProviderFailure as error:
            failure = error
        if failure is not None:
            raise failure_error(failure, provider_id=self._provider.id)
        if not chunk:
            now = self._ask("head", lambda: backend.head(self._upstream, head.version))
            if now is None or (now.size, now.etag) != (head.size, head.etag):
                raise BucketWeaveError("CONFLICT", "the upstream object was changed meanwhile")
        return chunk

    def close(self) -> None:
        if self._stream is not None:
            self._stream.close()
        self._op.record_sent(self._provider)


def copy_one(op: Operation, provider: Provider, upstream: str, key: str, token: str | None = None) -> Receipt:
    ids.check_key(key)
    head = _head(op, provider, upstream)
    intent = make_intent(
        op,
        "copy",
        key,
        head.size,
        content_type=head.content_type or DEFAULT_TYPE,
        sha256=head.sha256,
        if_absent=True,
        idempotency_token=None if token is None else f"{token}\n{upstream}\n{head.etag}",
    )
    return write(op, intent, Upload(lambda: _Foreign(op, provider, upstream, head), head.size))


# Calls


def _pairs(keys: Iterable[str] | Mapping[str, str]) -> list[tuple[str, str]]:
    """Upstream key and the key it gets here, the same one unless it is said."""
    if isinstance(keys, str):
        raise invalid_argument("keys", "must be a list of upstream keys, or a mapping of them to new keys")
    pairs = list(keys.items()) if isinstance(keys, Mapping) else [(key, key) for key in keys]
    for upstream, key in pairs:
        ids.check_key(upstream, "keys")
        ids.check_key(key, "keys")
    return pairs


def bring(
    op: Operation, provider_id: str, keys: Iterable[str] | Mapping[str, str], mode: str, ownership: str = "external"
) -> list[KeyResult]:
    """`adopt` or `copy` each of the keys. What fails is in the result, and the others go on."""
    pairs = _pairs(keys)
    _check_ownership(ownership)
    op.authorize("maintain")
    provider = _provider(op, provider_id)
    op.origin = ORIGIN
    taken = _taken(op, provider, [upstream for upstream, _ in pairs])
    return [_bring_one(op, provider, upstream, key, mode, ownership, taken) for upstream, key in pairs]


def _bring_one(
    op: Operation,
    provider: Provider,
    upstream: str,
    key: str,
    mode: str,
    ownership: str,
    taken: Container[str] = (),
    token: str | None = None,
) -> KeyResult:
    try:
        op.authorize("write", key=key)
        if mode == "copy":
            op.authorize("copy-destination", key=key)
        if upstream in taken:
            raise BucketWeaveError("CONFLICT", TAKEN)
        if mode == "adopt":
            adopt_one(op, provider, upstream, key, ownership)
        else:
            copy_one(op, provider, upstream, key, token)
    except BucketWeaveError as error:
        # In a job, `token` tells the item apart: one that was interrupted is met again.
        if error.code in ("CATALOG_UNAVAILABLE", "CLOSED") or (token is not None and jobs.interrupted(op, error)):
            raise
        return KeyResult(upstream, key, "failed", error.code)
    return KeyResult(upstream, key, "adopted" if mode == "adopt" else "copied", None)


def _check_ownership(ownership: str) -> None:
    if ownership not in OWNERSHIP:
        raise invalid_argument("ownership", "must be external or managed")


def start(op: Operation, provider_id: str, *, prefix: str, mode: str, ownership: str) -> Job:
    _check_ownership(ownership)
    if mode not in ("adopt", "copy"):
        raise invalid_argument("mode", "must be adopt or copy")
    if prefix:
        ids.check_key(prefix, "prefix")
    # Once for everything below the prefix: the job runs as maintenance, which is not asked for every object.
    op.authorize("maintain")
    op.authorize("write", prefix=prefix)
    if mode == "copy":
        op.authorize("copy-destination", prefix=prefix)
    provider = _provider(op, provider_id)
    params = {"mode": mode, "ownership": ownership, "prefix": prefix}
    return jobs.start(
        op, "import", dedupe_key("import", target_fp=provider.fp, prefix=prefix), params, provider=provider
    )


def import_step(turn: jobs.Turn) -> jobs.Step:
    """One page. After a crash it is done again, and what was brought before is then `managed`."""
    op, job = turn.op, turn.job
    provider = op.snapshot.provider(job.provider_id or "", job.target_fp or "")
    if provider is None:
        raise BucketWeaveError("ROUTE_UNAVAILABLE", provider_id=job.provider_id)
    params = job.parameters
    page = look(op, provider, params["prefix"], job.position or "", min(PAGE, max(1, turn.items)))
    done = failed = skipped = size = 0
    position = job.position
    origin, op.origin = op.origin, ORIGIN
    try:
        for item in page.items:
            if op.stopped:
                return jobs.Step(position, done, failed, skipped, size)
            turn.beat()
            if item.kind != "external" or not ids.is_key(item.key):
                position, skipped = item.key, skipped + 1
                continue
            try:
                result = _bring_one(op, provider, item.key, item.key, params["mode"], params["ownership"], token=job.id)
            except BucketWeaveError:
                if position == job.position:
                    raise
                break  # what was done before is kept, and the next step begins with this one
            position = item.key
            turn.results.append(result)
            if result.code is None:
                done, size = done + 1, size + item.size
            else:
                failed += 1
        else:
            return jobs.Step(position, done, failed, skipped, size, finished=page.cursor is None)
    finally:
        op.origin = origin
    return jobs.Step(position, done, failed, skipped, size)
