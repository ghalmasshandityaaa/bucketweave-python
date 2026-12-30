"""`client.transforms`: keys of encrypted objects. `client.cache`: bytes kept in memory."""

from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.cache import CacheStats
from ..domain.model import RewrapReport
from ..options import CallOptions
from ..usecases import rewrap

if TYPE_CHECKING:
    from ..client import Client


class Transforms:
    """Encryption itself is turned on with the field `transforms` of the configuration."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def rewrap(
        self,
        from_kid: str | None = None,
        *,
        prefix: str = "",
        max_items: int = 100,
        cursor: str | None = None,
        **call: Unpack[CallOptions],
    ) -> RewrapReport:
        """Protect the objects of the old key `from_kid` with the current one, without it those of every old key.
        Their bytes are not read or written.

        The old key can go once a run from the beginning ends without a cursor, and with nothing rewrapped or failed.
        """
        with self._engine.operation(**call) as op:
            op.authorize("maintain")
            return rewrap.rewrap(op, from_kid, prefix=prefix, max_items=max_items, cursor=cursor)


class Cache:
    """Turned on with the field `cache` of the configuration. It belongs to this client and this process."""

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def stats(self) -> CacheStats:
        cache = self._engine.cache
        return cache.stats if cache is not None else CacheStats()

    def clear(self) -> None:
        if self._engine.cache is not None:
            self._engine.cache.clear()


class AsyncTransforms(AsyncNamespace):
    rewrap = lifted("transforms", Transforms.rewrap)


class AsyncCache(AsyncNamespace):
    stats = lifted("cache", Cache.stats)
    clear = lifted("cache", Cache.clear)
