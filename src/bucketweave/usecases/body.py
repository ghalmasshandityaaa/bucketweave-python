"""Upload bodies: counted, hashed and stopped while they are read."""

import contextvars
import hashlib
import io
import queue
import threading
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, TypeVar

from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.ids import is_size
from ..ports import Source
from .engine import Operation

BodySource = Source | Iterable[bytes]
UploadBody = bytes | bytearray | memoryview | BodySource | Callable[[], BodySource]
READ_AHEAD = 1
T = TypeVar("T")


class Stopped(Exception):
    """The deadline passed or the caller cancelled."""


class WrongLength(Exception):
    """The body is shorter or longer than declared."""


class _Chunks:
    """A `read` for an iterable of bytes."""

    def __init__(self, chunks: Iterable[bytes]) -> None:
        self._chunks: Iterator[bytes] = iter(chunks)
        self._left = memoryview(b"")

    def read(self, size: int = -1, /) -> bytes:
        while not self._left:
            chunk = next(self._chunks, None)
            if chunk is None:
                return b""
            self._left = memoryview(chunk)
        size = len(self._left) if size < 0 else size
        taken, self._left = self._left[:size], self._left[size:]
        return bytes(taken)


class Upload:
    """What the caller gave to `put`. Bytes and factories can be sent again, a stream only once."""

    def __init__(self, raw: UploadBody, size: int | None) -> None:
        self.data: bytes | None = None
        self._raw = raw
        if isinstance(raw, str):
            raise invalid_argument("body", "must be bytes, a binary stream, an iterable of bytes, or a function")
        if isinstance(raw, bytes | bytearray | memoryview):
            self.data = bytes(raw)
            if size is not None and size != len(self.data):
                raise invalid_argument("size", "differs from the length of the body")
            size = len(self.data)
        elif not (callable(raw) or hasattr(raw, "read") or hasattr(raw, "__iter__")):
            raise invalid_argument("body", "must be bytes, a binary stream, an iterable of bytes, or a function")
        if size is None:
            raise BucketWeaveError("LENGTH_REQUIRED")
        if not is_size(size):
            raise invalid_argument("size", "must be an integer from 0 to 2**50")
        self.size = size
        self.factory = self.data is not None or (callable(raw) and not hasattr(raw, "read"))
        self.touched = False

    @property
    def replayable(self) -> bool:
        return self.factory or not self.touched

    def open(self, op: Operation, with_md5: bool) -> "MeteredBody":
        return MeteredBody(op, self, with_md5)

    def source(self) -> tuple[Any, bool]:
        """A fresh source, and whether it is ours to close."""
        if self.data is not None:
            return io.BytesIO(self.data), False
        made = self._raw() if self.factory else self._raw  # type: ignore[operator]
        return (made if hasattr(made, "read") else _Chunks(made)), self.factory  # type: ignore[arg-type]


class MeteredBody:
    """The body of one attempt. An error of the source is kept in `error`, because the SDK would wrap it."""

    def __init__(self, op: Operation, upload: Upload, with_md5: bool, streamed: bool = False) -> None:
        self._op = op
        self._upload = upload
        self._source: Any = None
        self._owned = False
        self._sha256 = hashlib.sha256()
        self._md5 = hashlib.md5(usedforsecurity=False) if with_md5 else None
        self.count = 0
        self.error: BaseException | None = None
        self.logical_sha256: str | None = None
        """Of the object, when these are its sealed bytes."""
        self._streamed = streamed or upload.data is None
        """`read` is used. Otherwise the bytes are handed over as a whole."""
        if not self._streamed:
            assert upload.data is not None
            self._digest(upload.data)

    @property
    def payload(self) -> "bytes | MeteredBody":
        return self if self._streamed or self._upload.data is None else self._upload.data

    @property
    def complete(self) -> bool:
        return self.error is None and self.count == self._upload.size

    def _digest(self, chunk: bytes) -> None:
        self.count += len(chunk)
        self._sha256.update(chunk)
        if self._md5 is not None:
            self._md5.update(chunk)

    @property
    def sha256(self) -> str:
        return self.logical_sha256 or self._sha256.hexdigest()

    @property
    def md5(self) -> str | None:
        return self._md5.hexdigest() if self._md5 is not None else None

    def read(self, size: int = -1, /) -> bytes:
        try:
            return self._read(size)
        except BaseException as error:
            self.error = error
            raise

    def _read(self, size: int) -> bytes:
        if self._op.stopped:
            raise Stopped
        if self._source is None:
            self._upload.touched = True
            self._source, self._owned = self._upload.source()
        left = self._upload.size - self.count
        if left == 0:
            self._expect_end()
            return b""
        chunk = self._source.read(left if size < 0 else min(size, left))
        if not isinstance(chunk, bytes):
            chunk = bytes(chunk)
        if not chunk or len(chunk) > left:
            raise WrongLength
        if len(chunk) == left:
            # Look before the last bytes are sent: without them the provider cannot store an object that is too short.
            self._expect_end()
        self._digest(chunk)
        return chunk

    def _expect_end(self) -> None:
        if self._source.read(READ_AHEAD):
            raise WrongLength

    def finish(self) -> None:
        """After an accepted upload: an empty body may not have been read at all."""
        if self._streamed and self._source is None and self._upload.size == 0:
            try:
                self.read()
            except Exception:
                assert self.error is not None

    def close(self) -> None:
        if self._owned and hasattr(self._source, "close"):
            self._source.close()


# One stream for several writers


class _Branch:
    """What one writer reads. It gets the next chunk only after it took the last, so the slowest sets the pace."""

    def __init__(self) -> None:
        self._chunks: queue.Queue[bytes | None] = queue.Queue(maxsize=1)
        self._left = memoryview(b"")
        self._over = False
        self.done = threading.Event()

    def offer(self, chunk: bytes | None) -> None:
        while not self.done.is_set():
            try:
                self._chunks.put(chunk, timeout=0.05)
            except queue.Full:
                continue  # look again whether the writer has given up
            return

    def read(self, size: int = -1, /) -> bytes:
        while not self._left and not self._over:
            chunk = self._chunks.get()
            if chunk is None:
                self._over = True
                break
            self._left = memoryview(chunk)
        size = len(self._left) if size < 0 else size
        taken, self._left = self._left[:size], self._left[size:]
        return bytes(taken)


def tee(source: Source, writers: Sequence[Callable[[Source], T]], chunk: int) -> list[T]:
    """Give all writers the same stream at the same time, each in a thread, and return their results.

    If the source fails, the writers see a stream that is too short.
    """
    branches = [_Branch() for _ in writers]

    def run(writer: Callable[[Source], T], branch: _Branch) -> T:
        try:
            return writer(branch)
        finally:
            branch.done.set()

    with ThreadPoolExecutor(len(writers), thread_name_prefix="bucketweave-copies") as threads:
        futures = [
            threads.submit(contextvars.copy_context().run, run, writer, branch)
            for writer, branch in zip(writers, branches, strict=True)
        ]
        try:
            while data := source.read(chunk):
                for branch in branches:
                    branch.offer(data)
        except Exception:  # noqa: S110 - the metered source keeps its error
            pass
        finally:
            for branch in branches:
                branch.offer(None)
    return [future.result() for future in futures]
