"""Schema migrations (SPEC section 5.3)."""

import hashlib
from collections.abc import Callable, Sequence
from typing import Any

from .. import _contract
from ..domain.errors import BucketWeaveError
from .database import Database, Tx
from .dialects import STATEMENT_END

Applied = dict[str, tuple[str, int, int]]
TABLE_EXISTS = {
    "sqlite": "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'bucketweave_migrations'",
    # Not to_regclass: it can answer from before the migration lock was granted.
    "postgres": "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace"
    " WHERE c.relname = 'bucketweave_migrations' AND n.nspname = ANY (current_schemas(false)) LIMIT 1",
    "mysql": "SELECT 1 FROM information_schema.tables"
    " WHERE table_schema = DATABASE() AND table_name = 'bucketweave_migrations'",
}


def _known() -> dict[str, dict[str, Any]]:
    return {entry["id"]: entry for entry in _contract.manifest()["migrations"]}


def applied(tx: Tx) -> Applied:
    if not tx.rows(TABLE_EXISTS[tx.dialect.name]):
        return {}
    rows = tx.rows("SELECT id, checksum, min_reader, min_writer FROM bucketweave_migrations")
    return {row[0]: (row[1], row[2], row[3]) for row in rows}


def check(found: Applied, dialect: str, needed: Sequence[str]) -> bool:
    """Whether this engine may write. Raises SCHEMA when it may not even read."""
    known = _known()
    writable = True
    for migration, (checksum, min_reader, min_writer) in found.items():
        entry = known.get(migration)
        if entry is not None:
            if checksum != entry["files"][dialect]["sha256"]:
                raise BucketWeaveError("SCHEMA", f"checksum drift in {migration}")
            continue
        if min_reader > _contract.SCHEMA_VERSION:
            raise BucketWeaveError("SCHEMA", f"{migration} needs a newer version of the library")
        writable = writable and min_writer <= _contract.SCHEMA_VERSION
    missing = [migration for migration in needed if migration not in found]
    if missing:
        raise BucketWeaveError("SCHEMA", f"{missing[0]} is not applied")
    return writable


def migrate(db: Database, needed: Sequence[str], now: int, then: Callable[[Tx], None] | None = None) -> None:
    """Apply what is missing of `needed`, one initialiser at a time. Safe to repeat after an interruption.

    `then` runs under the same lock once the tables exist.
    """

    def work(tx: Tx) -> None:
        release = tx.dialect.migration_lock(tx.conn)
        try:
            found = applied(tx)
            check(found, tx.dialect.name, ())
            for migration in needed:
                if migration in found:
                    continue
                entry = _known()[migration]
                file = entry["files"][tx.dialect.name]
                text = _contract.sql(file["file"])
                if hashlib.sha256(text).hexdigest() != file["sha256"]:
                    raise BucketWeaveError("SCHEMA", f"the packaged {migration} is damaged")
                for statement in STATEMENT_END.split(text.decode()):
                    tx.run(statement.strip().rstrip(";"))
                head, tail = tx.dialect.insert_absent
                tx.run(
                    f"{head} bucketweave_migrations (id, checksum, applied_at, min_reader, min_writer)"
                    f" VALUES (?, ?, ?, ?, ?){tail}",
                    migration,
                    file["sha256"],
                    now,
                    entry["minReader"],
                    entry["minWriter"],
                )
            if then is not None:
                then(tx)
        finally:
            release()

    if then is not None or any(migration not in db.read(applied) for migration in needed):
        db.write(work)
