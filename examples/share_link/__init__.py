"""Share links of the application's own: an opaque token that streams one generation of an object through the server.

Only the SHA-256 of a token is stored, in a table of this example (SQLite). The creator is authorised again at every
redemption, so the client must have an `authorizer`; its principal is the creator's id.

Your application replaces the table with one in its own database, and routes only `GET` here (a `HEAD` of a link
scanner must not redeem). The token is a credential: keep it out of access logs.
"""

import hashlib
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterable, Mapping
from contextlib import closing
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import quote

from bucketweave import BucketWeaveError, Client, Download

SCHEMA = """CREATE TABLE IF NOT EXISTS share_links (
  token_hash TEXT PRIMARY KEY, key TEXT NOT NULL, generation TEXT NOT NULL, creator TEXT NOT NULL,
  expires_at INTEGER NOT NULL, max_uses INTEGER NOT NULL,
  uses INTEGER NOT NULL DEFAULT 0, revoked INTEGER NOT NULL DEFAULT 0
)"""
# One statement, so of many at the same time only as many win as uses are left.
CLAIM = """UPDATE share_links SET uses = uses + 1
WHERE token_hash = ? AND revoked = 0 AND expires_at > ? AND uses < max_uses
RETURNING key, generation, creator"""


@dataclass(frozen=True)
class Link:
    id: str
    """Names the link, for `revoke`. It cannot be redeemed."""
    token: str = field(repr=False)


@dataclass(frozen=True)
class Response:
    status: int
    headers: Mapping[str, str]
    body: Iterable[bytes]
    """Close it if you do not read it to the end, when it has `close`."""


def _digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _now() -> int:
    return time.time_ns() // 1_000_000


class Links:
    def __init__(self, client: Client, database: Path, clock: Callable[[], int] = _now) -> None:
        self._client = client
        self._database = database
        self._clock = clock
        self._run(SCHEMA)

    def _run(self, sql: str, *params: object) -> list[Any]:
        with closing(sqlite3.connect(self._database, timeout=30)) as db, db:
            return db.execute(sql, params).fetchall()

    def create(self, key: str, creator: str, *, ttl_s: int, max_uses: int = 1) -> Link:
        """For the object as it is now. `creator` is your authenticated user and must be allowed to read it."""
        if ttl_s < 1 or max_uses < 1:
            raise ValueError("ttl_s and max_uses must be at least 1")
        generation = self._client.head(key, principal=creator).generation
        token = secrets.token_urlsafe(32)
        link = Link(_digest(token), token)
        self._run(
            "INSERT INTO share_links (token_hash, key, generation, creator, expires_at, max_uses)"
            " VALUES (?, ?, ?, ?, ?, ?)",
            link.id,
            key,
            generation,
            creator,
            self._clock() + ttl_s * 1000,
            max_uses,
        )
        return link

    def revoke(self, link_id: str, creator: str) -> bool:
        """False when this creator has no such link."""
        sql = "UPDATE share_links SET revoked = 1 WHERE token_hash = ? AND creator = ? RETURNING 1"
        return bool(self._run(sql, link_id, creator))

    def redeem(self, token: str) -> Download | None:
        """Use the link once. None: unknown, expired, revoked or used up.

        A `BucketWeaveError` means the creator may no longer read the object, or it was replaced or deleted, or the
        provider failed. Only a failure that may pass gives the use back.
        """
        token_hash = _digest(token)
        claimed = self._run(CLAIM, token_hash, self._clock())
        if not claimed:
            return None
        key, generation, creator = claimed[0]
        try:
            return self._client.get(key, principal=creator, if_generation=generation)
        except BucketWeaveError as error:
            if error.retryable:
                self._run("UPDATE share_links SET uses = uses - 1 WHERE token_hash = ?", token_hash)
            raise


def download(links: Links, token: str) -> Response:
    """The answer to a `GET` of a link. It does not say why a link does not work."""
    try:
        found = links.redeem(token)
    except BucketWeaveError as error:
        return Response(503 if error.retryable else 404, {"Cache-Control": "no-store"}, ())
    if found is None:
        return Response(404, {"Cache-Control": "no-store"}, ())
    name = quote(found.info.key.rsplit("/", 1)[-1], safe="")
    headers = {
        "Content-Type": found.info.content_type,
        "Content-Length": str(found.length),
        "Content-Disposition": f"attachment; filename*=UTF-8''{name}",
        "X-Content-Type-Options": "nosniff",
        "Cache-Control": "no-store",
        "Referrer-Policy": "no-referrer",
    }
    # An error while the body is read must break the connection, so that a short file is not taken for a whole one.
    return Response(200, headers, found)
