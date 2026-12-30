"""Connections and transactions. No connection is held while a provider is contacted."""

import os
import threading
from collections.abc import Callable
from typing import Any, Protocol, TypeVar, cast
from weakref import WeakSet

from ..domain.errors import BucketWeaveError
from ..domain.states import catalog_delay
from .dialects import CONNECT_S, STATEMENT_S, Dialect

T = TypeVar("T")
ATTEMPTS = 5
POOL_SIZE = 8


class Pool(Protocol):
    def acquire(self) -> Any: ...
    def release(self, conn: Any, broken: bool) -> None: ...
    def close(self) -> None: ...
    def stats(self) -> dict[str, int]: ...


class _Slots:
    """At most `size` connections in use; waiting for one is bounded."""

    def __init__(self, size: int) -> None:
        self._size = size
        self._free = threading.BoundedSemaphore(size)
        self._lock = threading.Lock()
        self._used = 0

    def take(self) -> None:
        if not self._free.acquire(timeout=CONNECT_S + STATEMENT_S):
            raise BucketWeaveError("CATALOG_UNAVAILABLE", "no database connection became free in time")
        with self._lock:
            self._used += 1

    def give(self) -> None:
        with self._lock:
            self._used -= 1
        self._free.release()

    def stats(self) -> dict[str, int]:
        return {"size": self._size, "in_use": self._used}


class OwnPool:
    """Connections made by the library. Each is used by one thread at a time."""

    def __init__(self, connect: Callable[[], Any], size: int = POOL_SIZE) -> None:
        self._connect = connect
        self._size = size
        self._closed = False
        self._idle: list[Any] = []
        self._start()
        _OWN_POOLS.add(self)

    def _start(self) -> None:
        self._lock = threading.Lock()
        self._slots = _Slots(self._size)

    def after_fork(self) -> None:
        """In the child, before it has a second thread."""
        # The connections belong to the parent. They are kept, because closing one here would end the parent's session.
        self._inherited, self._idle = self._idle, []
        self._start()

    def acquire(self) -> Any:
        slots = self._slots
        slots.take()
        try:
            with self._lock:
                if self._closed:
                    raise BucketWeaveError("CLOSED")
                if self._idle:
                    return self._idle.pop()
            return self._connect()
        except BaseException:
            slots.give()
            raise

    def release(self, conn: Any, broken: bool) -> None:
        stale: list[Any] = []
        with self._lock:
            if broken:
                # What ended one connection has most likely ended the idle ones too.
                stale, self._idle = [conn, *self._idle], []
            elif self._closed:
                stale = [conn]
            else:
                self._idle.append(conn)
        self._slots.give()
        _close_all(stale)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            idle, self._idle = self._idle, []
        _close_all(idle)

    def stats(self) -> dict[str, int]:
        return {**self._slots.stats(), "idle": len(self._idle)}


_OWN_POOLS: WeakSet[OwnPool] = WeakSet()


def _restart_pools() -> None:
    for pool in list(_OWN_POOLS):
        pool.after_fork()


if hasattr(os, "register_at_fork"):  # not on Windows, which has no fork
    os.register_at_fork(after_in_child=_restart_pools)


def _close_all(connections: list[Any]) -> None:
    for conn in connections:
        try:
            conn.close()
        except Exception:  # noqa: S112 - a connection that cannot even be closed is gone
            continue


class LentConnection:
    """One connection of the caller, used by one thread at a time and never closed."""

    def __init__(self, conn: Any) -> None:
        self._conn = conn
        self._slots = _Slots(1)

    def acquire(self) -> Any:
        self._slots.take()
        return self._conn

    def release(self, conn: Any, broken: bool) -> None:
        self._slots.give()

    def close(self) -> None:
        pass

    def stats(self) -> dict[str, int]:
        return self._slots.stats()


class LentPool:
    """A pool of the caller: `getconn` and `putconn`, or a function whose connection goes back when it is closed."""

    def __init__(self, handle: Any) -> None:
        if hasattr(handle, "getconn") and hasattr(handle, "putconn"):
            self._get, self._put = handle.getconn, handle.putconn
        else:
            self._get, self._put = handle, lambda conn: conn.close()

    def acquire(self) -> Any:
        return self._get()

    def release(self, conn: Any, broken: bool) -> None:
        self._put(conn)

    def close(self) -> None:
        pass

    def stats(self) -> dict[str, int]:
        return {}  # the caller can ask the pool


class Tx:
    """Statements on one connection. SQL is written with `?`."""

    def __init__(self, dialect: Dialect, conn: Any) -> None:
        self.dialect = dialect
        self.conn = conn
        self.active: Any = None
        """What the engine read about the namespace in this transaction."""

    def _execute(self, sql: str, params: tuple[Any, ...]) -> Any:
        cursor = self.dialect.cursor(self.conn)
        cursor.execute(self.dialect.sql(sql), params)
        return cursor

    def run(self, sql: str, *params: Any) -> int:
        cursor = self._execute(sql, params)
        count: int = cursor.rowcount
        cursor.close()
        return count

    def rows(self, sql: str, *params: Any) -> list[tuple[Any, ...]]:
        cursor = self._execute(sql, params)
        found: list[tuple[Any, ...]] = cursor.fetchall()
        cursor.close()
        return found


class Database:
    def __init__(self, dialect: Dialect, pool: Pool, random: Callable[[], float], sleep: Callable[[float], None]):
        self.dialect = dialect
        self.pool = pool
        self._random = random
        self._sleep = sleep

    def read(self, work: Callable[[Tx], T]) -> T:
        return self._run(work, write=False, landed=None)

    def read_all(self, work: Callable[[Tx], T]) -> T:
        """`read` with one view of the whole database for all of its statements. `work` may run again from its start."""
        return self._run(work, write=False, landed=None, view=True)

    def write(self, work: Callable[[Tx], T], landed: Callable[[Tx, T], bool] | None = None) -> T:
        """Run `work` in one transaction, again if the database asks for it. `work` must not do anything but SQL.

        `landed` tells, on a new connection, whether a transaction took effect whose COMMIT got no answer. It is given
        what `work` returned.
        """
        return self._run(work, write=True, landed=landed)

    def _run(
        self, work: Callable[[Tx], T], *, write: bool, landed: Callable[[Tx, T], bool] | None, view: bool = False
    ) -> T:
        attempt = 0
        while True:
            result, trouble, committing, native = self._once(work, write, view)
            if native is None:
                return result  # type: ignore[return-value]
            if committing and trouble == "lost" and landed is not None and self._landed(landed, result):
                return result  # type: ignore[return-value]
            attempt += 1
            if trouble == "other" or attempt >= ATTEMPTS:
                raise BucketWeaveError("CATALOG_UNAVAILABLE", native=native)
            self._sleep(catalog_delay(attempt - 1, self._random()) / 1000)

    def _landed(self, landed: Callable[[Tx, T], bool], result: Any) -> bool:
        return self.read(lambda tx: landed(tx, result))

    def _once(self, work: Callable[[Tx], T], write: bool, view: bool) -> tuple[T | None, str, bool, Exception | None]:
        dialect = self.dialect
        result: T | None = None
        committing = False
        try:
            conn = self.pool.acquire()
        except BucketWeaveError:
            raise
        except Exception as error:  # a connect fails with the driver's own types, a lent pool with any
            return None, "lost", False, error
        broken = False
        try:
            if dialect.in_transaction(conn):
                raise BucketWeaveError(
                    "CATALOG_UNAVAILABLE", "the database handle is inside a transaction of its owner"
                )
            try:
                if write:
                    dialect.begin(conn)
                elif view:
                    dialect.begin_view(conn)
                result = work(Tx(dialect, conn))
                committing = write
                if write:
                    dialect.commit(conn)
                elif view:
                    dialect.rollback(conn)
                else:
                    dialect.end_read(conn)
            except BaseException as error:
                trouble = dialect.trouble(error) if isinstance(error, dialect.errors) else None
                broken = trouble == "lost"
                if not broken:
                    try:
                        dialect.rollback(conn)
                    except Exception:
                        broken = True
                if trouble is None:
                    raise
                return result, trouble, committing, cast(Exception, error)
        finally:
            self.pool.release(conn, broken)
        return result, "", False, None
