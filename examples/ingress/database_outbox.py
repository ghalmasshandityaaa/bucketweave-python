"""The application's own table of pending imports, polled with a lease.

`add` runs in the application's transaction, together with the change that causes the import. The application
replaces the table, or points these three statements at its own (SQLite 3.35 or newer for `RETURNING`).
"""

import sqlite3
from collections.abc import Callable

from ingress.handler import Ingress, Outcome

SCHEMA = """CREATE TABLE IF NOT EXISTS app_imports (
    id TEXT PRIMARY KEY, payload BLOB NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
    due INTEGER NOT NULL DEFAULT 0, fence INTEGER NOT NULL DEFAULT 0)"""
STATES = {Outcome.DONE: "done", Outcome.RETRY: "pending", Outcome.POISON: "dead"}


def add(db: sqlite3.Connection, message_id: str, payload: bytes) -> None:
    """Does not commit."""
    db.execute("INSERT INTO app_imports (id, payload) VALUES (?, ?)", (message_id, payload))


def poll(
    db: sqlite3.Connection,
    ingress: Ingress,
    *,
    now: Callable[[], int],
    source: str = "outbox",
    limit: int = 10,
    lease_ms: int = 60_000,
    retry_ms: int = 30_000,
) -> list[Outcome]:
    """Lease the due rows and import them. A row of a process that died is due again when its lease ends.

    `lease_ms` has to cover the whole batch; if it does not, a second poller repeats a row and the token stops the
    second write.
    """
    at = now()
    with db:
        rows = db.execute(
            "UPDATE app_imports SET due = ?, fence = fence + 1 WHERE id IN (SELECT id FROM app_imports"
            " WHERE state = 'pending' AND due <= ? ORDER BY rowid LIMIT ?) RETURNING rowid, id, payload, fence",
            (at + lease_ms, at, limit),
        ).fetchall()
    outcomes = []
    for _, message_id, payload, fence in sorted(rows):
        outcome = ingress.receive(source, payload, message_id)
        with db:
            # The fence keeps a poller whose lease ended from overwriting what the next one decided.
            db.execute(
                "UPDATE app_imports SET state = ?, due = ? WHERE id = ? AND fence = ?",
                (STATES[outcome], now() + retry_ms, message_id, fence),
            )
        outcomes.append(outcome)
    return outcomes
