"""The audit chain: every row holds the hash of the one before it (SPEC section 16)."""

from collections.abc import Iterable, Mapping
from typing import Any

from .ids import canonical_json, sha256_hex


def row_hash(row: Mapping[str, Any]) -> str:
    """Of a row as column name to value, with or without its own `hash`."""
    document = {name: str(value) for name, value in row.items() if value is not None and name != "hash"}
    return sha256_hex(f"{row['prev_hash']}\n{canonical_json(document)}")


class Chain:
    """Checks rows in their order. `bad` is the first position that is not what it was, or missing."""

    def __init__(self) -> None:
        self.seq = 0
        self.hash = ""
        self.bad: int | None = None

    @property
    def head(self) -> str | None:
        return f"{self.seq}:{self.hash}" if self.seq else None

    def add(self, rows: Iterable[Mapping[str, Any]]) -> None:
        for row in rows:
            if self.bad is not None:
                return
            linked = row["seq"] == self.seq + 1 and row["prev_hash"] == self.hash
            if not linked or row_hash(row) != row["hash"]:
                self.bad = self.seq + 1
                return
            self.seq, self.hash = row["seq"], row["hash"]

    def end(self, head: str | None) -> None:
        """Compare with the recorded end, which shows that the last rows are gone."""
        if self.bad is None and (head or None) != self.head:
            self.bad = self.seq + 1
