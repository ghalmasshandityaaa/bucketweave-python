"""A bounded cache of object bytes in the memory of one process.

A generation never changes, so an entry never gets old. Which generation is current is asked in the catalog every time,
after the authorizer.
"""

import threading
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass, replace

from .model import Portable

Name = tuple[str, str, str | None, int, int]
"""Namespace, generation, transform, and the range from start to stop."""


@dataclass(frozen=True, slots=True)
class CacheStats(Portable):
    _numbers = frozenset({"entries", "hits", "misses"})

    entries: int = 0
    bytes: int = 0
    max_bytes: int = 0
    hits: int = 0
    misses: int = 0


class ByteCache:
    """Forgets what was not used for the longest time."""

    def __init__(self, max_bytes: int, max_object_bytes: int) -> None:
        self._largest = max_object_bytes
        self._lock = threading.Lock()
        self._entries: OrderedDict[Name, bytes] = OrderedDict()
        self._stats = CacheStats(max_bytes=max_bytes)

    def get(self, name: Name) -> bytes | None:
        with self._lock:
            found = self._entries.get(name)
            stats = self._stats
            if found is None:
                self._stats = replace(stats, misses=stats.misses + 1)
            else:
                self._entries.move_to_end(name)
                self._stats = replace(stats, hits=stats.hits + 1)
            return found

    def keeper(self, name: Name, size: int) -> Callable[[bytes], None] | None:
        """What to call with the bytes once they are complete and verified. None when they are too large to keep."""
        return (lambda data: self.put(name, data)) if size <= self._largest else None

    def put(self, name: Name, data: bytes) -> None:
        with self._lock:
            total = self._stats.bytes + len(data) - len(self._entries.pop(name, b""))
            self._entries[name] = data
            while total > self._stats.max_bytes:
                total -= len(self._entries.popitem(last=False)[1])
            self._stats = replace(self._stats, entries=len(self._entries), bytes=total)

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._stats = replace(self._stats, entries=0, bytes=0)

    @property
    def stats(self) -> CacheStats:
        return self._stats
