"""The stored form `bwt1`: chunks that are compressed and encrypted one by one (SPEC section 12).

Only the framing. The cipher and the compressor are given.
"""

import json
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from typing import Protocol

from .errors import BucketWeaveError
from .ids import canonical_json

TAG = 16
END = b"BWT1END\n"
TRAILER = 4 + len(END)
FOOTER_INDEX = 2**64 - 1
STORED, ZSTD = b"\x00", b"\x01"


class Suite(Protocol):
    def seal(self, key: bytes, nonce: bytes, data: bytes, aad: bytes) -> bytes: ...

    def open(self, key: bytes, nonce: bytes, data: bytes, aad: bytes) -> bytes | None:
        """None when it does not authenticate."""

    def compress(self, data: bytes) -> bytes: ...

    def decompress(self, data: bytes, limit: int) -> bytes | None:
        """None for a bad frame, or one that gives more than `limit` bytes."""


MAX_CHUNK = 1 << 24
"""A reader holds one chunk in memory, and the descriptor says how large that is."""


def chunk_count(size: int, chunk: int) -> int:
    return max(1, -(-size // chunk))


def footer_size(chunks: int) -> int:
    return 4 * chunks + TAG


def upper_bound(size: int, chunk: int) -> int:
    """What the sealed object takes at most, and exactly with codec `none`."""
    chunks = chunk_count(size, chunk)
    return size + chunks * (1 + TAG) + footer_size(chunks) + TRAILER


def wrap_aad(namespace: str, generation: str) -> bytes:
    return f"bwk1\n{namespace}\n{generation}".encode()


@dataclass(frozen=True, slots=True)
class Descriptor:
    """What `routes.transform` says about a sealed object."""

    chunk: int
    chunks: int
    codec: str
    kid: str
    wdek: str

    def text(self) -> str:
        return canonical_json(
            {
                "chunk": str(self.chunk),
                "chunks": str(self.chunks),
                "codec": self.codec,
                "enc": "A256GCM",
                "footer": str(footer_size(self.chunks)),
                "kid": self.kid,
                "v": "1",
                "wdek": self.wdek,
            }
        )

    @classmethod
    def parse(cls, text: str) -> "Descriptor":
        found = json.loads(text)
        if (found["v"], found["enc"]) != ("1", "A256GCM") or found["codec"] not in ("none", "zstd"):
            raise BucketWeaveError("UNSUPPORTED", "the object has a transform that this version does not know")
        parsed = cls(int(found["chunk"]), int(found["chunks"]), found["codec"], found["kid"], found["wdek"])
        fits = 1 <= parsed.chunk <= MAX_CHUNK and parsed.chunks >= 1
        if not fits or int(found["footer"]) != footer_size(parsed.chunks):
            raise _broken("the transform descriptor contradicts itself")
        return parsed


def _broken(what: str) -> BucketWeaveError:
    return BucketWeaveError("INTEGRITY", what)


def _nonce(index: int) -> bytes:
    return bytes(4) + index.to_bytes(8, "big")


def _record_aad(generation: str, index: int, last: bool) -> bytes:
    return f"bwt1\n{generation}\n{index}\n{int(last)}".encode()


def _footer_aad(generation: str, chunks: int) -> bytes:
    return f"bwt1\n{generation}\nfooter\n{chunks}".encode()


def seal(
    suite: Suite, key: bytes, generation: str, chunk: int, codec: str, read: Callable[[int], bytes]
) -> Iterator[bytes]:
    """The sealed object in pieces. `read(n)` gives up to n bytes of the plaintext, nothing at its end."""

    def whole_chunk() -> bytes:
        parts, left = [], chunk
        while left and (part := read(left)):
            parts.append(part)
            left -= len(part)
        return parts[0] if len(parts) == 1 else b"".join(parts)

    lengths: list[int] = []
    plain = whole_chunk()
    while True:
        following = whole_chunk() if len(plain) == chunk else b""
        record = STORED + plain
        if codec == "zstd":
            packed = suite.compress(plain)
            if len(packed) < len(plain):
                record = ZSTD + packed
        index = len(lengths)
        sealed = suite.seal(key, _nonce(index), record, _record_aad(generation, index, not following))
        lengths.append(len(sealed))
        yield sealed
        if not following:
            break
        plain = following
    table = b"".join(length.to_bytes(4, "big") for length in lengths)
    footer = suite.seal(key, _nonce(FOOTER_INDEX), table, _footer_aad(generation, len(lengths)))
    yield footer + len(footer).to_bytes(4, "big") + END


class Opener:
    """Reads a sealed object: first the footer, then any records. Nothing comes out that was not authenticated.

    `size` is the plaintext size; None when nobody recorded it, as in a snapshot.
    """

    def __init__(
        self, suite: Suite, key: bytes, generation: str, found: Descriptor, size: int | None, stored_size: int
    ) -> None:
        self._suite = suite
        self._key = key
        self._generation = generation
        self.descriptor = found
        self._size = size
        self._stored_size = stored_size
        self._starts: list[int] = []
        if size is not None and chunk_count(size, found.chunk) != found.chunks:
            raise _broken("the number of chunks does not fit the size")
        if stored_size < footer_size(found.chunks) + TRAILER + found.chunks * (1 + TAG):
            raise _broken("the stored object is too short")

    @property
    def footer_span(self) -> range:
        """The stored bytes that `read_footer` needs."""
        return range(self._stored_size - TRAILER - footer_size(self.descriptor.chunks), self._stored_size)

    def read_footer(self, data: bytes) -> None:
        length, chunks = footer_size(self.descriptor.chunks), self.descriptor.chunks
        if len(data) != length + TRAILER or data[length:] != length.to_bytes(4, "big") + END:
            raise _broken("the end of the stored object is damaged")
        table = self._suite.open(self._key, _nonce(FOOTER_INDEX), data[:length], _footer_aad(self._generation, chunks))
        if table is None or len(table) != 4 * chunks:
            raise _broken("the footer does not authenticate")
        starts = [0]
        for index in range(chunks):
            starts.append(starts[-1] + int.from_bytes(table[4 * index : 4 * index + 4], "big"))
        if starts[-1] != self.footer_span.start:
            raise _broken("the record lengths do not add up to the stored size")
        self._starts = starts

    def records_for(self, span: range) -> range:
        """The records that cover these plaintext bytes."""
        chunk = self.descriptor.chunk
        return range(span.start // chunk, (max(span.start, span.stop - 1)) // chunk + 1)

    def stored_span(self, records: range) -> range:
        return range(self._starts[records.start], self._starts[records.stop])

    def open_record(self, index: int, data: bytes) -> bytes:
        found = self.descriptor
        last = index == found.chunks - 1
        aad = _record_aad(self._generation, index, last)
        record = self._suite.open(self._key, _nonce(index), data, aad)
        if not record:
            raise _broken("a record does not authenticate")
        plain: bytes | None = record[1:]
        if record[:1] == ZSTD and found.codec == "zstd":
            plain = self._suite.decompress(record[1:], found.chunk)
        elif record[:1] != STORED:
            plain = None
        if plain is None:
            raise _broken("a record cannot be decoded")
        expected = found.chunk if not last else None if self._size is None else self._size - index * found.chunk
        if len(plain) != expected if expected is not None else len(plain) > found.chunk:
            raise _broken("a record has the wrong length")
        return plain

    def read(self, span: range, fetch: Callable[[range], Callable[[int], bytes]]) -> Iterator[bytes]:
        """The plaintext of `span`. `fetch` opens a range of the stored bytes and returns a function that reads it."""
        if not self._starts:
            self.read_footer(_exactly(fetch(self.footer_span), len(self.footer_span)))
        records = self.records_for(span)
        read = fetch(self.stored_span(records))
        for index in records:
            plain = self.open_record(index, _exactly(read, self._starts[index + 1] - self._starts[index]))
            offset = index * self.descriptor.chunk
            yield plain[max(0, span.start - offset) : span.stop - offset]


def _exactly(read: Callable[[int], bytes], size: int) -> bytes:
    parts: list[bytes] = []
    while size and (part := read(size)):
        parts.append(part)
        size -= len(part)
    return _joined(parts)


def _joined(parts: Sequence[bytes]) -> bytes:
    return parts[0] if len(parts) == 1 else b"".join(parts)
