"""Reading and listing. The catalog decides where an object is; providers are never searched (SPEC section 10)."""

import hashlib
import io
import json
from collections.abc import Callable, Iterator
from contextlib import suppress
from functools import partial

from ..catalog import repository as repo
from ..catalog.extensions import Version
from ..catalog.repository import Route
from ..domain import ids
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.listing import collect_page
from ..domain.model import DownloadTicket, Location, ObjectInfo, Page, ReadDecision
from ..ports import Head, ProviderFailure
from .direct import signed_seconds
from .engine import Operation, failure_error
from .fetching import Copy, Fetch, Plain, readable_copies, same_etag

CHUNK = 1 << 18


def find_route(
    op: Operation,
    key: str,
    *,
    if_generation: str | None = None,
    if_revision: int | None = None,
    if_none_match_generation: str | None = None,
) -> Route:
    route = op.db.read(lambda tx: repo.get_route(tx, op.namespace, key))
    if route is None or not route.live:
        raise BucketWeaveError("NOT_FOUND")
    if if_generation not in (None, route.generation) or if_revision not in (None, route.revision):
        raise BucketWeaveError("CONFLICT", "the object has another generation or revision")
    if if_none_match_generation == route.generation:
        raise BucketWeaveError("NOT_MODIFIED")
    return route


def info_of(route: Route | Version) -> ObjectInfo:
    return ObjectInfo(
        key=route.logical_key,
        generation=route.generation,
        revision=route.revision,
        provider_id=route.provider_id,
        size=route.size,
        content_type=route.content_type,
        metadata=json.loads(route.metadata),
        tags=json.loads(route.tags),
        created_at=route.created_at,
        updated_at=route.updated_at,
        sha256=route.sha256,
        etag=route.etag,
    )


# get


class Download:
    """The bytes of one generation. Read it, iterate over it, or use it in a `with` block; close it if you stop early.

    A broken stream goes on with a range of the same generation, from another copy if there is one. After a complete
    read the length and SHA-256 were compared, else it raises `INTEGRITY`.
    """

    def __init__(
        self,
        op: Operation,
        holder: Route | Version,
        info: ObjectInfo,
        span: range,
        source: Plain | io.BytesIO,
        *,
        whole: bool = False,
        keep: Callable[[bytes], None] | None = None,
    ) -> None:
        self.info = info
        self.start = span.start
        self.length = len(span)
        self._op = op
        self._sha256 = holder.sha256
        self._source = source
        self._digest = hashlib.sha256() if whole and holder.sha256 is not None else None
        self._keep = keep
        self._kept: list[bytes] = []
        self._delivered = 0
        self._finished = False
        self._error: BucketWeaveError | None = None

    def __enter__(self) -> "Download":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def __iter__(self) -> Iterator[bytes]:
        try:
            while chunk := self.read(CHUNK):
                yield chunk
        finally:
            self.close()

    def read(self, size: int = -1) -> bytes:
        """Up to `size` bytes, everything that is left for -1, and `b""` at the end."""
        if size < 0:
            chunks = []
            while chunk := self.read(CHUNK):
                chunks.append(chunk)
            return b"".join(chunks)
        if self._error is not None:
            raise self._error
        left = self.length - self._delivered
        if left == 0 or size == 0:
            if left == 0:
                self._finish()
            return b""
        if self._finished:
            # An empty answer would look like the end of the object.
            raise BucketWeaveError("PARTIAL_READ", "the download was closed", bytes_delivered=self._delivered)
        error = None
        try:
            chunk = self._source.read(min(size, left))
        except BucketWeaveError as failed:
            error = failed
        if error is not None:
            raise self._fail(error)
        self._delivered += len(chunk)
        if isinstance(self._source, Plain):
            self._source.fetch.delivered = self._delivered
        if self._digest is not None:
            self._digest.update(chunk)
        if self._keep is not None:
            self._kept.append(chunk)
        if self._delivered == self.length:
            self._finish()
        return chunk

    def cancel(self) -> None:
        """Stop a `read` that runs in another thread, at the next chunk."""
        if self._op.cancel is not None:
            self._op.cancel.cancel()

    def close(self) -> None:
        self._finished = True
        self._source.close()
        self._op.record_all_sent()
        self._op.deliver_events()

    def _finish(self) -> None:
        if self._finished:
            return
        self.close()
        if self._digest is not None and self._digest.hexdigest() != self._sha256:
            assert isinstance(self._source, Plain)
            raise self._fail(
                BucketWeaveError("INTEGRITY", "SHA-256 differs", provider_id=self._source.fetch.provider.id)
            )
        if self._keep is not None:
            self._keep(b"".join(self._kept))

    def _fail(self, error: BucketWeaveError) -> BucketWeaveError:
        self._error = error
        self.close()
        return error


def get(
    op: Operation,
    key: str,
    *,
    start: int | None = None,
    end: int | None = None,
    suffix: int | None = None,
    if_generation: str | None = None,
    if_revision: int | None = None,
    if_none_match_generation: str | None = None,
    hedge_after_ms: int | None = None,
) -> Download:
    ids.check_key(key)
    asked = check_range(start, end, suffix)
    if hedge_after_ms is not None and (type(hedge_after_ms) is not int or hedge_after_ms < 0):
        raise invalid_argument("hedge_after_ms", "must be an integer from 0")
    op.authorize("read", key=key)
    conditions = {
        "if_generation": if_generation,
        "if_revision": if_revision,
        "if_none_match_generation": if_none_match_generation,
    }
    route = find_route(op, key, **conditions)  # type: ignore[arg-type]
    while True:
        failed = None
        try:
            return open_download(op, route, info_of(route), route.copies, asked, hedge_after_ms)
        except BucketWeaveError as error:
            failed = error
        if failed.cause != "missing":
            raise failed
        # The object may have been replaced, and its old bytes deleted, after the route was read.
        latest = find_route(op, key, **conditions)  # type: ignore[arg-type]
        if latest.generation == route.generation:
            raise failed
        route = latest


Range = tuple[int | None, int | None, int | None]


def check_range(start: int | None, end: int | None, suffix: int | None) -> Range | None:
    asked = (start, end, suffix)
    if any(value is not None and type(value) is not int for value in asked) or (
        suffix is not None and (start, end) != (None, None)
    ):
        raise invalid_argument("range", "takes integers, either start and end or suffix")
    if any(value is not None and value > ids.MAX_SIZE for value in asked):
        raise invalid_argument("range", "must not go beyond 2**50")
    return None if asked == (None, None, None) else asked


def note_missing(op: Operation, holder: Route | Version, copy: Copy) -> None:
    """The provider said that it does not have a recorded copy. It is asked once more, because one wrong answer would
    hide the copy, and the copy is marked where copies have rows; a read turns nothing on."""
    from .replicas import flag_copy

    with suppress(BucketWeaveError):
        if "replicas" in op.db.read(op.engine.look) and head_copy(op, copy) is None:
            flag_copy(op, holder.logical_key, holder.generation, copy.provider.fp, "missing", "ROUTE_UNAVAILABLE")


def open_download(
    op: Operation,
    holder: Route | Version,
    info: ObjectInfo,
    copies: int | None,
    asked: Range | None = None,
    hedge_after_ms: int | None = None,
) -> Download:
    """The bytes of a generation, from the cache or from the first copy that answers."""
    span = range(holder.size)
    if asked is not None:
        start, end, suffix = asked
        span = ids.resolve_range(holder.size, start=start, end=end, suffix=suffix)
    cache = op.engine.cache
    name = (op.namespace, holder.generation, holder.transform, span.start, span.stop)
    if cache is not None and (found := cache.get(name)) is not None:
        return Download(op, holder, info, span, io.BytesIO(found))

    places = readable_copies(op, holder, copies)
    fetch = Fetch(
        op,
        places,
        holder.stored_size,
        hedge_after_ms=hedge_after_ms,
        paced=True,
        missing=partial(note_missing, op, holder),
    )
    try:
        source = Plain(op, holder, fetch, span)
    except BaseException:
        fetch.close()
        op.record_all_sent()
        raise
    keep = cache.keeper(name, len(span)) if cache is not None else None
    return Download(op, holder, info, span, source, whole=len(span) == holder.size, keep=keep)


# head and exists


def head(
    op: Operation,
    key: str,
    *,
    verify: bool = False,
    if_generation: str | None = None,
    if_revision: int | None = None,
    if_none_match_generation: str | None = None,
) -> ObjectInfo:
    ids.check_key(key)
    op.authorize("read", key=key)
    route = find_route(
        op,
        key,
        if_generation=if_generation,
        if_revision=if_revision,
        if_none_match_generation=if_none_match_generation,
    )
    if verify:
        copy = readable_copies(op, route, route.copies)[0]
        provider = copy.provider
        found = head_copy(op, copy)
        if found is None:
            raise BucketWeaveError("ROUTE_UNAVAILABLE", cause="missing", provider_id=provider.id)
        if found.size != route.stored_size or not same_etag(copy.etag, found.etag):
            raise BucketWeaveError("INTEGRITY", "the size or the ETag differs", provider_id=provider.id)
    return info_of(route)


def head_copy(op: Operation, copy: Copy) -> Head | None:
    provider = copy.provider
    backend = op.backend(provider)
    failure = None
    try:
        found: Head | None = op.call_again(
            provider,
            "read",
            "head",
            lambda: backend.head(copy.key, copy.version),
            op.config.retry.read_attempts,
        )
    except ProviderFailure as error:
        failure = error
    op.record_sent(provider)
    if failure is not None:
        raise failure_error(failure, provider_id=provider.id)
    return found


def exists(op: Operation, key: str) -> bool:
    ids.check_key(key)
    op.authorize("read", key=key)
    route = op.db.read(lambda tx: repo.get_route(tx, op.namespace, key))
    return route is not None and route.live


# Links


def presign_get(
    op: Operation,
    key: str,
    *,
    expires_in: int | None = None,
    response_content_disposition: str | None = None,
    response_content_type: str | None = None,
    if_generation: str | None = None,
    if_revision: int | None = None,
) -> DownloadTicket:
    ids.check_key(key)
    response = {}
    for argument, name, value in (
        ("response_content_disposition", "content-disposition", response_content_disposition),
        ("response_content_type", "content-type", response_content_type),
    ):
        if value is None:
            continue
        if not isinstance(value, str) or any(ord(char) < 32 or 127 <= ord(char) < 160 for char in value):
            raise invalid_argument(argument, "must be a string without control characters")
        response[name] = value
    if expires_in is not None and (type(expires_in) is not int or expires_in < 1):
        raise invalid_argument("expires_in", "must be an integer from 1 (seconds)")
    op.authorize("presign-read", key=key)
    route = find_route(op, key, if_generation=if_generation, if_revision=if_revision)
    if route.transform is not None:
        raise BucketWeaveError("UNSUPPORTED", "the object is encrypted: stream it with get")
    places = readable_copies(op, route, route.copies)
    copy = next((entry for entry in places if entry.provider.can("presignGet")), None)
    if copy is None:
        raise BucketWeaveError("UNSUPPORTED", "capability presignGet", provider_id=places[0].provider.id)
    provider = copy.provider
    failure = None
    try:
        seconds = signed_seconds(op, provider, expires_in)
        expires_at = op.now() + seconds * 1000
        url = op.backend(provider).presign_get(copy.key, copy.version, response, seconds)
    except ProviderFailure as error:
        failure = error
    if failure is not None:
        raise failure_error(failure, provider_id=provider.id)
    return DownloadTicket(url, expires_at, route.generation)


# Catalog only


def list_objects(
    op: Operation, *, prefix: str = "", delimiter: str = "", limit: int = 100, cursor: str | None = None
) -> Page:
    for argument, value in (("prefix", prefix), ("delimiter", delimiter)):
        if value:
            ids.check_key(value, argument)
        elif not isinstance(value, str):
            raise invalid_argument(argument, "must be a string")
    if type(limit) is not int:
        raise invalid_argument("limit", "must be an integer")
    op.authorize("list", prefix=prefix)
    after = "" if cursor is None else ids.decode_cursor(cursor, op.namespace, prefix, delimiter)

    def fetch(low: str, inclusive: bool, count: int) -> list[Route]:
        return op.db.read(lambda tx: repo.list_live(tx, op.namespace, low, inclusive, count))

    page = collect_page(fetch, lambda route: route.logical_key, prefix, delimiter, limit, after)
    following = None if page.after is None else ids.encode_cursor(op.namespace, prefix, delimiter, page.after)
    return Page(tuple(info_of(route) for route in page.rows), tuple(page.prefixes), following)


def locate(op: Operation, key: str) -> Location:
    ids.check_key(key)
    op.authorize("read", key=key)
    route = op.db.read(lambda tx: repo.get_route(tx, op.namespace, key))
    if route is None:
        raise BucketWeaveError("NOT_FOUND")
    return Location(route.provider_id, route.generation, route.revision, route.state)


def explain_read(op: Operation, key: str) -> ReadDecision:
    """Which copy `get` would read now, and why it could not."""
    ids.check_key(key)
    op.authorize("read", key=key)
    route = find_route(op, key)
    provider_id, reason = route.provider_id, "CURRENT"
    try:
        provider = readable_copies(op, route, route.copies)[0].provider
    except BucketWeaveError as error:
        reason = error.code
    else:
        provider_id = provider.id
        if op.engine.health.state(provider.fp, "read", op.now()) == "open":
            reason = "UNHEALTHY"
    readable = reason in ("CURRENT", "UNHEALTHY")
    return ReadDecision(key, route.generation, route.revision, provider_id, readable, reason)
