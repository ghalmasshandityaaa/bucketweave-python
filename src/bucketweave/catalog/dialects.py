"""What differs between the three databases. Drivers are imported when a dialect is first used."""

import os
import re
import sqlite3
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, Literal
from urllib.parse import parse_qsl, unquote, urlsplit

from ..domain.errors import BucketWeaveError, invalid_config

Trouble = Literal["busy", "lost", "other"]
_WAL_GONE = (sqlite3.SQLITE_IOERR_RDLOCK, sqlite3.SQLITE_IOERR_DELETE_NOENT)
"""Another process has closed the last connection just now, and with it the -wal file."""
FENCED = "bucketweave_cursors"
"""The table in which a writer looks whether writes are paused."""
LOCK_WAIT_S = 5
STATEMENT_S = 30
CONNECT_S = 10
PG_MIGRATION_LOCK = 4850183309572137


class Dialect:
    name: str
    for_update = " FOR UPDATE"
    insert_absent = ("INSERT INTO", " ON CONFLICT DO NOTHING")
    add_usage = (
        " ON CONFLICT (scope, metric, window_id) DO UPDATE SET"
        " reserved = bucketweave_usage.reserved + excluded.reserved,"
        " committed = bucketweave_usage.committed + excluded.committed,"
        " updated_at = excluded.updated_at"
    )
    from_nothing = ""
    """After the values of a SELECT that has only a WHERE."""
    now_sql: str | None = None
    keys_as_bytes = False
    errors: tuple[type[Exception], ...] = ()

    def sql(self, text: str) -> str:
        return text.replace("?", "%s")

    def cursor(self, conn: Any) -> Any:
        raise NotImplementedError

    def in_transaction(self, conn: Any) -> bool:
        raise NotImplementedError

    def begin(self, conn: Any) -> None:
        raise NotImplementedError

    def begin_view(self, conn: Any) -> None:
        """A transaction that only reads, and sees the database as it is at its beginning."""
        raise NotImplementedError

    def commit(self, conn: Any) -> None:
        conn.commit()

    def rollback(self, conn: Any) -> None:
        conn.rollback()

    def end_read(self, conn: Any) -> None:
        """A connection of the caller without autocommit has opened a transaction for the read."""
        if self.in_transaction(conn):
            conn.rollback()

    def trouble(self, error: Exception) -> Trouble:
        raise NotImplementedError

    def migration_lock(self, conn: Any) -> Callable[[], None]:
        """Take the lock that serialises initialisers inside the open transaction; returns its release."""
        return lambda: None

    def writer_barriers(self, tables: Sequence[str]) -> "list[Callable[[Any], None]]":
        """One function for each transaction that has to be made, so that every write transaction that is open now has
        ended after the last. Each gets the open `Tx`, and waits a second at most."""
        return [lambda tx: None]  # SQLite has one writer at a time


class SQLite(Dialect):
    name = "sqlite"
    for_update = ""  # BEGIN IMMEDIATE holds the write lock of the whole database
    errors = (sqlite3.Error,)

    def sql(self, text: str) -> str:
        return text

    def cursor(self, conn: Any) -> Any:
        cursor = conn.cursor()
        cursor.row_factory = None
        return cursor

    def in_transaction(self, conn: Any) -> bool:
        return bool(conn.in_transaction)

    # Plain statements work the same with every isolation_level and autocommit setting of Python 3.11 to 3.14.
    def begin(self, conn: Any) -> None:
        conn.execute("BEGIN IMMEDIATE")

    def begin_view(self, conn: Any) -> None:
        conn.execute("BEGIN")

    def commit(self, conn: Any) -> None:
        conn.execute("COMMIT")

    def rollback(self, conn: Any) -> None:
        if conn.in_transaction:
            conn.execute("ROLLBACK")

    def trouble(self, error: Exception) -> Trouble:
        code = getattr(error, "sqlite_errorcode", 0)
        locked = code & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
        return "busy" if locked or code in _WAL_GONE else "other"


class Postgres(Dialect):
    name = "postgres"
    now_sql = "SELECT CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)"

    def __init__(self) -> None:
        import psycopg

        self._driver = psycopg
        self.errors = (psycopg.Error,)

    def cursor(self, conn: Any) -> Any:
        return conn.cursor(row_factory=self._driver.rows.tuple_row)

    def in_transaction(self, conn: Any) -> bool:
        status = self._driver.pq.TransactionStatus
        return conn.info.transaction_status in (status.ACTIVE, status.INTRANS, status.INERROR)

    def begin(self, conn: Any) -> None:
        if conn.autocommit:
            conn.execute("BEGIN ISOLATION LEVEL READ COMMITTED")
        else:
            conn.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")

    def begin_view(self, conn: Any) -> None:
        if conn.autocommit:
            conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        else:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")

    def trouble(self, error: Exception) -> Trouble:
        state = getattr(error, "sqlstate", None)
        if state in ("40001", "40P01", "55P03"):
            return "busy"
        if state is None:
            return (
                "lost" if isinstance(error, (self._driver.OperationalError, self._driver.InterfaceError)) else "other"
            )
        return "lost" if state[:2] == "08" or state in ("57P01", "57P02", "57P03") else "other"

    def migration_lock(self, conn: Any) -> Callable[[], None]:
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (PG_MIGRATION_LOCK,))
        return lambda: None

    def writer_barriers(self, tables: Sequence[str]) -> "list[Callable[[Any], None]]":
        def lock(table: str) -> Callable[[Any], None]:
            def wait(tx: Any) -> None:
                tx.run("SET LOCAL lock_timeout = '1s'")
                # SHARE would not wait for a writer that has only selected its rows FOR UPDATE yet, and EXCLUSIVE not
                # for one that has read that nothing is paused, and has locked nothing.
                mode = "ACCESS EXCLUSIVE" if table == FENCED else "EXCLUSIVE"
                tx.run(f"LOCK TABLE {table} IN {mode} MODE")

            return wait

        # One at a time: with several, this and a writer could wait for each other.
        return [lock(table) for table in tables]


class MySQL(Dialect):
    name = "mysql"
    insert_absent = ("INSERT IGNORE INTO", "")
    add_usage = (
        " ON DUPLICATE KEY UPDATE reserved = reserved + VALUES(reserved),"
        " committed = committed + VALUES(committed), updated_at = VALUES(updated_at)"
    )
    from_nothing = " FROM DUAL"
    # Nothing that depends on the time zone of the session: an hour is there twice when the clocks go back.
    now_sql = "SELECT TIMESTAMPDIFF(MICROSECOND, '1970-01-01', UTC_TIMESTAMP(6)) DIV 1000"
    keys_as_bytes = True

    def __init__(self) -> None:
        import pymysql
        import pymysql.cursors

        self._driver = pymysql
        self.errors = (pymysql.MySQLError,)

    def cursor(self, conn: Any) -> Any:
        return conn.cursor(self._driver.cursors.Cursor)

    def in_transaction(self, conn: Any) -> bool:
        return bool(conn.server_status & self._driver.constants.SERVER_STATUS.SERVER_STATUS_IN_TRANS)

    def end_read(self, conn: Any) -> None:
        # PyMySQL does not notice the transaction that a SELECT opened.
        if not conn.get_autocommit():
            conn.rollback()

    def begin(self, conn: Any) -> None:
        with conn.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        conn.begin()

    def begin_view(self, conn: Any) -> None:
        with conn.cursor() as cursor:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            cursor.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT")

    def trouble(self, error: Exception) -> Trouble:
        code = error.args[0] if error.args else None
        if code in (1205, 1213):
            return "busy"
        if code in (0, 1053, 1927, 2003, 2006, 2013, 2055, 4031) or isinstance(error, self._driver.InterfaceError):
            return "lost"
        return "other"

    def migration_lock(self, conn: Any) -> Callable[[], None]:
        with conn.cursor(self._driver.cursors.Cursor) as cursor:
            cursor.execute("SELECT GET_LOCK('bucketweave_migrate', 30)")
            if cursor.fetchone() != (1,):
                raise BucketWeaveError("CATALOG_UNAVAILABLE", "another process holds the migration lock")

        def release() -> None:
            with conn.cursor() as cursor:
                cursor.execute("SELECT RELEASE_LOCK('bucketweave_migrate')")

        return release

    def writer_barriers(self, tables: Sequence[str]) -> "list[Callable[[Any], None]]":
        def wait(tx: Any) -> None:
            [(before,)] = tx.rows("SELECT @@SESSION.lock_wait_timeout")
            tx.run("SET SESSION lock_wait_timeout = 1")
            try:
                # READ also waits for SELECT ... FOR UPDATE, but not for a writer that has only read that nothing is
                # paused. It ends the transaction, which has done nothing.
                locks = (f"{table} {'WRITE' if table == FENCED else 'READ'}" for table in tables)
                tx.run("LOCK TABLES " + ", ".join(locks))
                tx.run("UNLOCK TABLES")
            finally:
                tx.run(f"SET SESSION lock_wait_timeout = {int(before)}")

        return [wait]


def make_dialect(name: str) -> Dialect:
    try:
        return {"sqlite": SQLite, "postgres": Postgres, "mysql": MySQL}[name]()
    except ImportError:
        pass
    raise BucketWeaveError("INVALID_CONFIG", f"database: needs the driver, install bucketweave[{name}]")


def dialect_of_handle(handle: Any) -> str | None:
    if isinstance(handle, sqlite3.Connection):
        return "sqlite"
    module = type(handle).__module__.partition(".")[0]
    return {"psycopg": "postgres", "psycopg_pool": "postgres", "pymysql": "mysql"}.get(module)


def sqlite_connector(path: str) -> Callable[[], Any]:
    if path == ":memory:":
        return lambda: sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)

    def connect() -> Any:
        file = Path(path)
        file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        _create_private(file)
        conn = sqlite3.connect(file, timeout=LOCK_WAIT_S, isolation_level=None, check_same_thread=False)
        try:
            conn.execute(f"PRAGMA busy_timeout = {LOCK_WAIT_S * 1000}")
            _enable_wal(conn)
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute("PRAGMA foreign_keys = ON")
        except BaseException:
            conn.close()
            raise
        return conn

    return connect


_CREATING = threading.Lock()


def _create_private(file: Path) -> None:
    """Make a missing file. SQLite gives its -wal and -shm files the mode of the database file.

    One that is there is never opened: closing any descriptor of a file ends all locks that this process holds on it,
    also those of other connections. So nobody here may connect to the new file before it is closed, either."""
    with _CREATING:
        if not os.path.exists(file):
            os.close(os.open(file, os.O_CREAT | os.O_RDWR, 0o600))


def _enable_wal(conn: sqlite3.Connection) -> None:
    # Two first openers can collide here, and SQLite does not apply the busy timeout to this change.
    ends = time.monotonic() + LOCK_WAIT_S
    while True:
        try:
            if conn.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
                conn.execute("PRAGMA journal_mode = WAL")
            return
        except sqlite3.OperationalError as error:
            if SQLite().trouble(error) != "busy" or time.monotonic() >= ends:
                raise
        time.sleep(0.02)


def server_connector(dialect: Dialect, url: str) -> Callable[[], Any]:
    if dialect.name == "postgres":
        import psycopg

        def connect_postgres() -> Any:
            conn = psycopg.connect(url, autocommit=True, connect_timeout=CONNECT_S, prepare_threshold=None)
            conn.execute(f"SET lock_timeout = '{LOCK_WAIT_S}s'")
            conn.execute(f"SET statement_timeout = '{STATEMENT_S}s'")
            return conn

        return connect_postgres

    import pymysql

    options = _mysql_options(url)

    def connect_mysql() -> Any:
        conn = pymysql.connect(**options)
        with conn.cursor() as cursor:
            cursor.execute(f"SET SESSION innodb_lock_wait_timeout = {LOCK_WAIT_S}, lock_wait_timeout = {STATEMENT_S}")
        return conn

    return connect_mysql


def _mysql_options(url: str) -> dict[str, Any]:
    parts = urlsplit(url)
    query = dict(parse_qsl(parts.query))
    mode, ca = query.pop("ssl-mode", None), query.pop("ssl-ca", None)
    if query or mode not in (None, "DISABLED", "REQUIRED", "VERIFY_CA", "VERIFY_IDENTITY"):
        raise invalid_config("database.url", "takes only ssl-mode and ssl-ca as parameters")
    options: dict[str, Any] = {
        "host": parts.hostname or "127.0.0.1",
        "port": parts.port or 3306,
        "user": unquote(parts.username or ""),
        "password": unquote(parts.password or ""),
        "database": unquote(parts.path.lstrip("/")),
        "charset": "utf8mb4",
        "autocommit": True,
        "connect_timeout": CONNECT_S,
        "read_timeout": STATEMENT_S + 5,  # GET_LOCK of a migration may take all of STATEMENT_S
        "write_timeout": STATEMENT_S,
    }
    if mode == "DISABLED":
        options["ssl_disabled"] = True
    elif mode is not None or ca is not None:
        verify = mode != "REQUIRED"
        options["ssl"] = {"ca": ca, "check_hostname": mode == "VERIFY_IDENTITY", "verify_mode": verify}
    return options


def in_list(values: Sequence[object]) -> str:
    return "(" + ", ".join("?" * len(values)) + ")"


STATEMENT_END = re.compile(r"^--;;\r?$", re.MULTILINE)
