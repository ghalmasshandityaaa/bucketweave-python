"""Reading the stored bytes of one generation, from whichever of its copies answers (SPEC section 10)."""

import threading
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from ..catalog import extensions as ext
from ..catalog.extensions import Replica
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, action_for
from ..domain.states import retry_delay
from ..ports import ProviderFailure, Stream
from .engine import CANCEL, Operation, failure_error, read_chunk
from .generations import read_order
from .sealing import opener


class Stored(Protocol):
    """What a route, a version and a transfer have in common."""

    @property
    def generation(self) -> str: ...
    @property
    def provider_id(self) -> str: ...
    @property
    def target_fp(self) -> str: ...
    @property
    def physical_key(self) -> str: ...
    @property
    def provider_version(self) -> str | None: ...
    @property
    def size(self) -> int: ...
    @property
    def stored_size(self) -> int: ...
    @property
    def transform(self) -> str | None: ...
    @property
    def etag(self) -> str | None: ...


@dataclass(frozen=True, slots=True)
class Copy:
    """Where the bytes are."""

    provider: Provider
    key: str
    version: str | None
    etag: str | None = None


def copy_at(op: Operation, where: Stored | Replica) -> Copy | None:
    """None when the provider is not configured, or disabled."""
    provider = op.snapshot.provider(where.provider_id, where.target_fp)
    return Copy(provider, where.physical_key, where.provider_version, where.etag) if provider else None


def same_etag(recorded: str | None, answered: str | None) -> bool:
    """Also when one of them is not known."""
    if recorded is None or answered is None:
        return True
    return recorded.removeprefix("W/").strip('"') == answered.removeprefix("W/").strip('"')


def readable_copies(op: Operation, holder: Stored, copies: int | None) -> list[Copy]:
    """The healthy copies in read order. `copies` is what the route counts, None when nobody counted.

    With one there is nothing to look up: it is the one the route describes.
    """
    if copies != 1:

        def work_out(tx: Any) -> list[Replica]:
            known = copies is not None or "replicas" in op.engine.look(tx)
            return ext.copies_of(tx, op.namespace, [holder.generation]) if known else []

        rows = read_order(op, holder.target_fp, op.db.read(work_out))
        found = [copy for row in rows if row.healthy and (copy := copy_at(op, row))]
        if found:
            now = op.now()
            return sorted(found, key=lambda copy: op.engine.health.state(copy.provider.fp, "read", now) == "open")
        primary = next((row for row in rows if row.target_fp == holder.target_fp), None)
        if primary is not None and primary.state == "quarantined":
            raise BucketWeaveError("INTEGRITY", "no healthy copy is left", provider_id=holder.provider_id)
        if primary is not None and primary.state == "missing":
            raise BucketWeaveError("ROUTE_UNAVAILABLE", cause="missing", provider_id=holder.provider_id)
    only = copy_at(op, holder)
    if only is None:
        raise BucketWeaveError("ROUTE_UNAVAILABLE", provider_id=holder.provider_id)
    return [only]


class Fetch:
    """A range of the stored bytes. A broken stream goes on at the same byte, on another copy if there is one."""

    def __init__(
        self,
        op: Operation,
        copies: Sequence[Copy],
        stored_size: int,
        *,
        hedge_after_ms: int | None = None,
        paced: bool = False,
        missing: Callable[[Copy], object] | None = None,
    ) -> None:
        self.copies = list(copies)
        self.delivered = 0
        """What the reader has got, for the error after a break."""
        self._op = op
        self._stored_size = stored_size
        self._hedge = hedge_after_ms
        self._paced = paced
        """The reader sets the pace, so the deadline counts again from every interruption."""
        self._missing = missing
        """Told of a copy that the store said it does not have."""
        self._over = False
        self._failures = 0
        self._span = range(0)
        self._stream: Stream | None = None

    @property
    def provider(self) -> Provider:
        return self.copies[0].provider

    def open(self, span: range) -> Callable[[int], bytes]:
        """Ask for these bytes. Returns `read`."""
        self._release()
        self._span = span
        self._request()
        return self.read

    def read(self, size: int) -> bytes:
        """Up to `size` bytes, nothing at the end of the range."""
        if not self._span:
            return b""
        while True:
            if self._op.cancelled:
                self._release()
                raise BucketWeaveError("TIMEOUT")
            stream, failure = self._stream, None
            if stream is None:
                raise self._closed()
            try:
                chunk = read_chunk(stream, min(size, len(self._span)))
                if not chunk:
                    failure = ProviderFailure("transient")
            except ProviderFailure as error:
                failure = error
            if failure is None:
                self._span = self._span[len(chunk) :]
                self._op.heartbeat()
                return chunk
            self._release()
            if self._over:
                raise self._closed()
            if self._paced:
                self._op.renew_deadline()
            self._change_copy(failure)
            self._request()

    def close(self) -> None:
        """For good, also while another thread reads: nothing is asked for again."""
        self._over = True
        self._release()

    def _release(self) -> None:
        stream, self._stream = self._stream, None
        if stream is not None:
            stream.close()

    def _closed(self) -> BucketWeaveError:
        return BucketWeaveError("PARTIAL_READ", "the download was closed", bytes_delivered=self.delivered)

    def _request(self) -> None:
        while True:
            if self._over:
                raise self._closed()
            hedge, self._hedge = self._hedge, None
            failure = None
            try:
                if hedge is not None and len(self.copies) > 1:
                    winner, self._stream = self._race(hedge)
                    self.copies.insert(0, self.copies.pop(winner))
                else:
                    self._stream = self._ask(self.copies[0])
            except ProviderFailure as error:
                failure = error
            if failure is None:
                self._op.sent(self.provider).egress += len(self._span)
                if self._over:  # closed while the answer was on its way
                    self._release()
                return
            self._change_copy(failure)

    def _ask(self, copy: Copy) -> Stream:
        first = self._span.start
        whole = first == 0 and self._span.stop == self._stored_size
        backend, last = self._op.backend(copy.provider), None if whole else self._span.stop - 1
        stream: Stream = self._op.call(
            copy.provider, "read", "get", lambda: backend.get(copy.key, first, last, copy.version)
        )
        if getattr(stream, "total", None) in (None, self._stored_size) and same_etag(
            copy.etag, getattr(stream, "etag", None)
        ):
            return stream
        stream.close()
        raise ProviderFailure("integrity")

    def _race(self, after_ms: int) -> tuple[int, Stream]:
        """Ask the first copy, and the second one too if there is no answer in time. The slower answer is closed."""
        ready = threading.Condition()
        answers: dict[int, Stream | ProviderFailure] = {}
        winner: list[int] = []

        def ask(index: int) -> None:
            CANCEL.set(self._op.cancel)
            answer: Stream | ProviderFailure
            try:
                answer = self._ask(self.copies[index])
            except ProviderFailure as error:
                answer = error
            with ready:
                late = bool(winner)
                answers[index] = answer
                ready.notify_all()
            if late and not isinstance(answer, ProviderFailure):
                answer.close()

        def good() -> list[int]:
            return [index for index, answer in answers.items() if not isinstance(answer, ProviderFailure)]

        def start(index: int) -> None:
            threading.Thread(target=ask, args=(index,), name="bucketweave-hedge", daemon=True).start()

        with ready:
            start(0)
            ready.wait_for(lambda: answers, after_ms / 1000)
            asked = 1
            if not answers:
                start(1)
                asked = 2
            ready.wait_for(lambda: good() or len(answers) == asked)
            if not good():
                failure = answers[0]
                assert isinstance(failure, ProviderFailure)
                raise failure
            winner.append(good()[0])
        for index in good()[1:]:
            loser = answers[index]
            if not isinstance(loser, ProviderFailure):
                loser.close()
        stream = answers[winner[0]]
        assert not isinstance(stream, ProviderFailure)
        return winner[0], stream

    def _change_copy(self, failure: ProviderFailure) -> None:
        """Get ready to ask again, or raise. Another copy is asked at once, the same one after a delay."""
        op, failed = self._op, self.copies[0]
        self._failures += 1
        changed = failure.failure_class == "integrity"
        stops = ("stop", "flag-drift", "suspend-writes")
        again = not changed and action_for(failure.failure_class).same_target not in stops
        # Without the bucket nobody knows what became of the copy.
        if failure.failure_class == "missing" and failure.upstream_code != "NoSuchBucket" and self._missing is not None:
            self._missing(failed)
        others = self.copies[1:]
        if others and self._failures < op.config.retry.read_attempts and not op.stopped:
            self.copies = [*others, failed] if again else others
            return
        breaker_open = op.engine.health.state(failed.provider.fp, "read", op.now()) == "open"
        delay = None
        if again and not others and not breaker_open and self._failures < op.config.retry.read_attempts:
            try:
                delay = retry_delay(self._failures - 1, op.engine.random(), failure.retry_after_ms, op.remaining())
            except BucketWeaveError:
                delay = None
        if delay is not None and not op.stopped:
            op.pause(delay)
            if not op.stopped:
                return
        code = "PARTIAL_READ" if self.delivered and not changed else "TIMEOUT" if op.stopped and again else None
        detail = "the store has another object under this key" if changed else None
        error = failure_error(failure, code=code, detail=detail, provider_id=failed.provider.id)
        if self.delivered:
            error.bytes_delivered = self.delivered
        raise error


class Plain:
    """A range of the object as the application stored it. What is encrypted is opened on the way."""

    def __init__(self, op: Operation, holder: Stored, fetch: Fetch, span: range) -> None:
        self.fetch = fetch
        self._pieces: Iterator[bytes] | None = None
        self._left = memoryview(b"")
        if holder.transform is None:
            fetch.open(span)
            return
        sealed = opener(op, holder.transform, holder.generation, holder.size, holder.stored_size)
        self._pieces = sealed.read(span, fetch.open)
        # The first record is read now, so that a missing object or a wrong key is known before the first byte.
        self._left = memoryview(next(self._pieces, b""))

    def read(self, size: int = -1, /) -> bytes:
        """Up to `size` bytes, nothing at the end."""
        if size < 0:
            return b"".join(iter(lambda: self.read(1 << 18), b""))
        if self._pieces is None:
            return self.fetch.read(size)
        while not self._left:
            piece = next(self._pieces, None)
            if piece is None:
                return b""
            self._left = memoryview(piece)
        taken, self._left = self._left[:size], self._left[size:]
        return bytes(taken)

    def close(self) -> None:
        self.fetch.close()


def open_whole(op: Operation, holder: Stored, copies: Sequence[Copy]) -> Plain:
    """The whole object, for the library's own use."""
    return Plain(op, holder, Fetch(op, copies, holder.stored_size), range(holder.size))
