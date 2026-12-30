"""Encrypted objects: sealing what is uploaded, opening what is read (SPEC section 12)."""

import hashlib
import os
import tempfile
from collections.abc import Iterator
from typing import Any

from ..adapters.crypto import StandardSuite
from ..domain import transform
from ..domain.config import Transforms
from ..domain.errors import BucketWeaveError, invalid_config
from ..domain.transform import Descriptor, Opener
from ..ports import Source
from .body import MeteredBody, Upload
from .engine import Operation

SUITE = StandardSuite()
IN_MEMORY = 1 << 23


def _key_problem(error: Exception) -> BucketWeaveError:
    return BucketWeaveError("KEY_UNAVAILABLE", native=error)


def wrap_key(settings: Transforms, dek: bytes, namespace: str, generation: str) -> tuple[str, str]:
    problem = None
    try:
        kid, wdek = settings.keys.wrap(dek, transform.wrap_aad(namespace, generation))
        return str(kid), str(wdek)
    except Exception as error:
        problem = _key_problem(error)
    raise problem


def unwrap_key(settings: Transforms | None, found: Descriptor, namespace: str, generation: str) -> bytes:
    if settings is None:
        raise BucketWeaveError("KEY_UNAVAILABLE", "the object is encrypted: configure transforms.keys")
    problem = None
    try:
        dek = settings.keys.unwrap(found.kid, found.wdek, transform.wrap_aad(namespace, generation))
        if isinstance(dek, bytes) and len(dek) == 32:
            return dek
    except Exception as error:
        problem = _key_problem(error)
    raise problem or BucketWeaveError("KEY_UNAVAILABLE")


def opener(op: Operation, text: str, generation: str, size: int, stored_size: int) -> Opener:
    found = Descriptor.parse(text)
    key = unwrap_key(op.config.transforms, found, op.namespace, generation)
    return Opener(SUITE, key, generation, found, size, stored_size)


class SealedBody:
    """A `MeteredBody` that sends the sealed form of another one.

    Size and SHA-256 are those of the plaintext, `count` and MD5 those of what is sent.
    """

    def __init__(self, plain: MeteredBody, pieces: Iterator[bytes], with_md5: bool, size: int) -> None:
        self._plain = plain
        self._pieces = pieces
        self._left = memoryview(b"")
        self._md5 = hashlib.md5(usedforsecurity=False) if with_md5 else None
        self._size = size
        self.count = 0

    @property
    def payload(self) -> "SealedBody":
        return self

    @property
    def complete(self) -> bool:
        return self._plain.complete and self.count == self._size

    @property
    def error(self) -> BaseException | None:
        return self._plain.error

    @property
    def sha256(self) -> str:
        return self._plain.sha256

    @property
    def md5(self) -> str | None:
        return self._md5.hexdigest() if self._md5 is not None else None

    def read(self, size: int = -1, /) -> bytes:
        if not self._left:
            self._left = memoryview(next(self._pieces, b""))
        size = len(self._left) if size < 0 else size
        chunk, self._left = bytes(self._left[:size]), self._left[size:]
        self.count += len(chunk)
        if self._md5 is not None:
            self._md5.update(chunk)
        return chunk

    def finish(self) -> None:
        """The footer comes last, so a provider that took all of it has read the whole body."""

    def close(self) -> None:
        self._plain.close()


class Sealed:
    """One upload under the data key of one generation: how large it is, and a body for every attempt.

    With zstd nobody knows the size before all of it is compressed, and a PUT has to declare it. So the sealed bytes go
    to a temporary file first; nothing unencrypted is written there.
    """

    def __init__(self, op: Operation, upload: Upload, generation: str) -> None:
        settings = op.config.transforms
        assert settings is not None
        self._op = op
        self._upload = upload
        self._generation = generation
        self._settings = settings
        self._dek = os.urandom(32)
        kid, wdek = wrap_key(settings, self._dek, op.namespace, generation)
        chunks = transform.chunk_count(upload.size, settings.chunk)
        self.descriptor = Descriptor(settings.chunk, chunks, settings.codec, kid, wdek).text()
        self.stored_size = transform.upper_bound(upload.size, settings.chunk)
        self._file: Any = None
        self._sha256 = ""
        self.error: BaseException | None = None
        if settings.codec == "zstd":
            self._spool()

    def _pieces(self, plain: Source) -> Iterator[bytes]:
        return transform.seal(
            SUITE, self._dek, self._generation, self._settings.chunk, self._settings.codec, plain.read
        )

    def _spool(self) -> None:
        plain = MeteredBody(self._op, self._upload, False, streamed=True)
        # The file has mode 0600 and, but for Windows, no name: nobody else can open it, and a crash leaves nothing.
        file: Any = tempfile.SpooledTemporaryFile(IN_MEMORY, dir=self._settings.spool_dir)  # noqa: SIM115
        size, problem = 0, None
        try:
            for piece in self._pieces(plain):
                size += len(piece)
                if size > self._settings.max_spool_bytes:
                    problem = self._too_large()
                    break
                file.write(piece)
        except BaseException as error:
            if plain.error is None:
                file.close()
                if not isinstance(error, OSError):
                    raise
                problem = invalid_config("transforms.spool_dir", "cannot be written, or is full")
                native = error
                problem.native_error = lambda: native
        finally:
            plain.close()
        if problem is not None:
            file.close()
            raise problem
        self._file = file
        self.error = plain.error
        self.stored_size = size
        self._sha256 = plain.sha256

    def _too_large(self) -> BucketWeaveError:
        reasons = {entry.id: "OBJECT_TOO_LARGE" for entry in self._op.snapshot.enabled}
        detail = "over transforms.max_spool_bytes: raise it, or use the codec none, which needs no temporary file"
        return BucketWeaveError("NO_ELIGIBLE_PROVIDER", detail, reasons=reasons)

    @property
    def spooled(self) -> bool:
        return self._file is not None

    @property
    def once(self) -> bool:
        """The source has to be opened again for another sending, and may give other bytes then. One key and nonce must
        never seal two contents, so that needs a new generation."""
        return self._file is None and self._upload.data is None

    @property
    def replayable(self) -> bool:
        return self._file is not None or self._upload.replayable

    def open(self, op: Operation, with_md5: bool) -> "MeteredBody | SealedBody":
        if self._file is not None:
            file = self._file
            body = MeteredBody(op, Upload(lambda: _Rewound(file), self.stored_size), with_md5)
            body.logical_sha256 = self._sha256
            return body
        plain = MeteredBody(op, self._upload, False, streamed=True)
        return SealedBody(plain, self._pieces(plain), with_md5, self.stored_size)

    def close(self) -> None:
        if self._file is not None:
            self._file.close()


class _Rewound:
    """The spool file from its start. It has no `close`, so the file stays open for the next attempt."""

    def __init__(self, file: Any) -> None:
        file.seek(0)
        self._file = file

    def read(self, size: int = -1, /) -> bytes:
        chunk: bytes = self._file.read(size)
        return chunk
