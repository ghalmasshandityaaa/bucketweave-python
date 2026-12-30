"""AES-256-GCM, zstd and the built-in key provider. The packages are imported when they are first needed."""

import base64
import os
import sys
from collections.abc import Mapping
from typing import Any, cast

from ..domain.errors import BucketWeaveError, invalid_config

NONCE = 12
LEVEL = 3


def _aes(key: bytes) -> Any:
    try:
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    except ImportError:
        pass
    else:
        return AESGCM(key)
    raise invalid_config("transforms", "needs cryptography, install bucketweave[transforms]")


def _seal(key: bytes, nonce: bytes, data: bytes, aad: bytes) -> bytes:
    sealed: bytes = _aes(key).encrypt(nonce, data, aad)
    return sealed


def _open(key: bytes, nonce: bytes, data: bytes, aad: bytes) -> bytes | None:
    cipher = _aes(key)
    from cryptography.exceptions import InvalidTag

    try:
        return cast(bytes, cipher.decrypt(nonce, data, aad))
    except (InvalidTag, ValueError):
        return None


class StandardSuite:
    """AES-GCM of `cryptography`; zstd of Python 3.14, or of `zstandard` before it."""

    seal = staticmethod(_seal)
    open = staticmethod(_open)

    def compress(self, data: bytes) -> bytes:
        if sys.version_info >= (3, 14):
            from compression import zstd

            return zstd.compress(data, LEVEL)
        return cast(bytes, _zstandard().ZstdCompressor(level=LEVEL).compress(data))

    def decompress(self, data: bytes, limit: int) -> bytes | None:
        plain: bytes
        if sys.version_info >= (3, 14):
            from compression import zstd

            frame = zstd.ZstdDecompressor()
            try:
                plain = frame.decompress(data, limit + 1)
            except zstd.ZstdError:
                return None
            return plain if frame.eof and not frame.unused_data and len(plain) <= limit else None
        module = _zstandard()
        try:
            with module.ZstdDecompressor().stream_reader(data) as reader:
                plain = reader.read(limit + 1)
        except module.ZstdError:
            return None
        return plain if len(plain) <= limit else None

    def check(self, codec: str) -> None:
        """Whether the packages are there, before the first object needs them."""
        _aes(bytes(32))
        if codec == "zstd" and sys.version_info < (3, 14):
            _zstandard()


def _zstandard() -> Any:
    try:
        import zstandard
    except ImportError:
        pass
    else:
        return zstandard
    raise invalid_config("transforms.codec", "zstd needs Python 3.14 or bucketweave[transforms]")


class LocalKeys:
    """Key encryption keys that the application holds itself: 32 bytes each, by an id of your choice.

    New objects use `current`. The others stay as long as an object needs them; `client.transforms.rewrap` moves the
    objects of one key to the current one. A key service instead: any object with these two methods.
    """

    def __init__(self, keys: Mapping[str, bytes], current: str) -> None:
        if not keys or any(not isinstance(key, bytes) or len(key) != 32 for key in keys.values()):
            raise invalid_config("transforms.keys", "must be 32 bytes each")
        if current not in keys:
            raise invalid_config("transforms.keys", "does not have the current one")
        self._keys = dict(keys)
        self._current = current

    def __repr__(self) -> str:
        return f"LocalKeys(ids={sorted(self._keys)!r}, current={self._current!r})"

    def __reduce__(self) -> Any:
        raise TypeError("LocalKeys holds secrets and cannot be pickled or copied: make it again where it is needed")

    def wrap(self, dek: bytes, aad: bytes) -> tuple[str, str]:
        """(kid, wdek) for a data key. `aad` binds it to one object."""
        nonce = os.urandom(NONCE)
        sealed = _seal(self._keys[self._current], nonce, dek, aad)
        return self._current, base64.b64encode(nonce + sealed).decode()

    def unwrap(self, kid: str, wdek: str, aad: bytes) -> bytes:
        """The data key. Raises when the key is unknown or `wdek` does not authenticate."""
        key = self._keys.get(kid)
        try:
            data = base64.b64decode(wdek, validate=True)
        except ValueError:
            data = b""
        dek = _open(key, data[:NONCE], data[NONCE:], aad) if key is not None and len(data) > NONCE else None
        if dek is None:
            raise BucketWeaveError("KEY_UNAVAILABLE")
        return dek
