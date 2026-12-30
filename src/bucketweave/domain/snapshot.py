"""The snapshot file: NDJSON with a hash of itself, plain or as one `bwt1` object (EXTENSIONS section 8)."""

import hashlib
import json
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from . import transform
from .errors import BucketWeaveError
from .ids import canonical_json
from .transform import Descriptor, Opener, Suite

TABLES = ("routes", "versions", "replicas", "transfers", "parts", "jobs", "usage", "cursors", "outbox", "audit")
"""In the order of the file. Names without `bucketweave_`."""
LEFT_OUT = ("meta:fence", "meta:cutover", "meta:copy", "meta:restored")
"""Cursors about the database itself. They would be wrong in another one."""
CHUNK = 65536
LONGEST_LINE = 1 << 26

Row = Mapping[str, Any]


@dataclass(frozen=True, slots=True)
class Encryption:
    suite: Suite
    dek: bytes = field(repr=False)
    kid: str
    wdek: str
    generation: str
    chunk: int = CHUNK
    codec: str = "none"


def _line(document: Mapping[str, Any]) -> bytes:
    return canonical_json(document).encode() + b"\n"


def row_line(table: str, row: Row) -> bytes:
    return _line({"t": table, "r": {name: str(value) for name, value in row.items() if value is not None}})


def write(
    rows: Iterable[tuple[str, Row]],
    *,
    created_at: int,
    features: Sequence[str],
    namespace: str | None = None,
    encryption: Encryption | None = None,
) -> Iterator[bytes]:
    """The file in pieces."""
    header: dict[str, Any] = {
        "bwSnapshot": "1",
        "schemaVersion": "1",
        "createdAt": created_at,
        "features": list(features),
        "encrypted": encryption is not None,
    }
    if namespace is not None:
        header["namespace"] = namespace
    if encryption is not None:
        header["generation"] = encryption.generation
        header["transform"] = {
            "chunk": str(encryption.chunk),
            "codec": encryption.codec,
            "enc": "A256GCM",
            "kid": encryption.kid,
            "v": "1",
            "wdek": encryption.wdek,
        }
    first = _line(header)
    yield first
    lines = _lines(first, rows)
    if encryption is None:
        yield from lines
        return
    yield from transform.seal(
        encryption.suite, encryption.dek, encryption.generation, encryption.chunk, encryption.codec, _reader(lines)
    )


def _lines(first: bytes, rows: Iterable[tuple[str, Row]]) -> Iterator[bytes]:
    digest, count = hashlib.sha256(first), 0
    for table, row in rows:
        line = row_line(table, row)
        digest.update(line)
        count += 1
        yield line
    yield _line({"end": True, "rows": str(count), "sha256": digest.hexdigest()})


def _reader(pieces: Iterator[bytes]) -> Callable[[int], bytes]:
    left = b""

    def read(size: int) -> bytes:
        nonlocal left
        parts, wanted = [left], size - len(left)
        while wanted > 0 and (piece := next(pieces, b"")):
            parts.append(piece)
            wanted -= len(piece)
        data = b"".join(parts)
        taken, left = data[:size], data[size:]
        return taken

    return read


class File(Protocol):
    def read(self, size: int = -1, /) -> bytes: ...
    def readline(self, size: int = -1, /) -> bytes: ...
    def seek(self, offset: int, whence: int = 0, /) -> int: ...


Unwrap = Callable[[Descriptor, str, str], bytes]
"""(descriptor, namespace, generation) to the data key."""


class Snapshot:
    """A snapshot file. `rows()` gives them all, and raises INTEGRITY at the end if they are not what was written.

    So nothing may be done with a row before all of them came: go through them twice.
    """

    def __init__(self, file: File, suite: Suite, unwrap: Unwrap) -> None:
        self._file = file
        self._suite = suite
        self._unwrap = unwrap
        self._size = file.seek(0, 2)  # from the end
        file.seek(0)
        self._first = file.readline(LONGEST_LINE)
        header = _parse(self._first)
        if header.get("bwSnapshot") != "1":
            raise BucketWeaveError("UNSUPPORTED", "not a snapshot, or one of a newer version")
        if header.get("schemaVersion") != "1":
            raise BucketWeaveError("SCHEMA", "the snapshot has another schema version")
        try:
            self.created_at = int(header["createdAt"])
            self.features = tuple(str(name) for name in header["features"])
            self.namespace: str | None = header.get("namespace")
            self.encrypted = header["encrypted"] is True
        except (KeyError, TypeError, ValueError):
            header = {}
        if not header:
            raise _damaged("the header is incomplete")
        self._header = header

    def rows(self) -> Iterator[tuple[str, dict[str, Any]]]:
        digest, count = hashlib.sha256(self._first), 0
        end = None
        for line in self._plain_lines():
            if end is not None:
                raise _damaged("something follows the last line")
            document = _parse(line)
            if document.get("end") is True:
                end = document
                continue
            table, row = document.get("t"), document.get("r")
            if table not in TABLES or not isinstance(row, dict):
                raise _damaged("a line is not a row of a known table")
            digest.update(line)
            count += 1
            yield table, row
        if end is None:
            raise _damaged("the last line is missing")
        if (end.get("rows"), end.get("sha256")) != (str(count), digest.hexdigest()):
            raise _damaged("the hash differs")

    def _plain_lines(self) -> Iterator[bytes]:
        if not self.encrypted:
            self._file.seek(len(self._first))
            while line := self._file.readline(LONGEST_LINE):
                yield line
            return
        rest = b""
        for piece in self._opened():
            *lines, rest = (rest + piece).split(b"\n")
            for line in lines:
                yield line + b"\n"
            if len(rest) > LONGEST_LINE:
                raise _damaged("a line is too long")
        if rest:
            yield rest

    def _opened(self) -> Iterator[bytes]:
        stored = self._size - len(self._first)
        self._file.seek(max(0, self._size - transform.TRAILER))
        trailer = self._file.read(transform.TRAILER)
        footer = int.from_bytes(trailer[:4], "big")
        chunks, odd = divmod(footer - transform.TAG, 4)
        if trailer[4:] != transform.END or odd or not 0 < chunks <= stored // transform.TAG:
            raise _damaged("the end of the file is missing")
        generation, found = self._header.get("generation"), self._header.get("transform")
        if not isinstance(generation, str) or not isinstance(found, dict):
            raise _damaged("the header is incomplete")
        problem = None
        try:
            descriptor = Descriptor.parse(canonical_json({**found, "chunks": str(chunks), "footer": str(footer)}))
        except (KeyError, TypeError, ValueError):
            problem = _damaged("the header is incomplete")
        if problem is not None:
            raise problem
        key = self._unwrap(descriptor, self.namespace or "", generation)
        opener = Opener(self._suite, key, generation, descriptor, None, stored)
        opener.read_footer(self._bytes_at(opener.footer_span))
        for index in range(chunks):
            yield opener.open_record(index, self._bytes_at(opener.stored_span(range(index, index + 1))))

    def _bytes_at(self, span: range) -> bytes:
        self._file.seek(len(self._first) + span.start)
        return self._file.read(len(span))


def _damaged(what: str) -> BucketWeaveError:
    return BucketWeaveError("INTEGRITY", f"snapshot: {what}")


def _parse(line: bytes) -> dict[str, Any]:
    try:
        document = json.loads(line) if line.endswith(b"\n") else None
    except (ValueError, RecursionError):
        document = None
    if not isinstance(document, dict):
        raise _damaged("a line is cut off or not JSON")
    return document
