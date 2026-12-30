"""Pages of keys with prefix and delimiter (SPEC section 10)."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Generic, TypeVar

from .errors import invalid_argument
from .ids import LAST

MAX_LIMIT = 1000
AFTER_PREFIX = 8
"""Rows to look at behind a common prefix. The next key often ends the batch with another prefix."""

Row = TypeVar("Row")


@dataclass(slots=True)
class RawPage(Generic[Row]):
    rows: list[Row]
    prefixes: list[str]
    after: str | None = None
    """Where the next page begins, None when nothing follows."""


def collect_page(
    fetch: Callable[[str, bool, int], Sequence[Row]],
    key_of: Callable[[Row], str],
    prefix: str,
    delimiter: str,
    limit: int,
    after: str,
) -> RawPage[Row]:
    """`fetch(low, inclusive, count)` returns live rows from `low` on, ordered by key bytes."""
    if not 1 <= limit <= MAX_LIMIT:
        raise invalid_argument("limit", f"must be 1 to {MAX_LIMIT}")
    page: RawPage[Row] = RawPage([], [])
    low, inclusive = (after, False) if after >= prefix and after else (prefix, True)
    last, most = "", limit + 1
    while True:
        wanted = min(most, limit - len(page.rows) - len(page.prefixes) + 1)
        batch = fetch(low, inclusive, wanted)
        skip_to = None
        for row in batch:
            key = key_of(row)
            if not key.startswith(prefix):
                return page
            if len(page.rows) + len(page.prefixes) == limit:
                page.after = last
                return page
            cut = key.find(delimiter, len(prefix)) if delimiter else -1
            if cut < 0:
                page.rows.append(row)
                last = key
                continue
            common = key[: cut + len(delimiter)]
            page.prefixes.append(common)
            last = skip_to = common + LAST
            break
        if skip_to is not None:
            low, inclusive, most = skip_to, False, AFTER_PREFIX
        elif len(batch) < wanted:
            return page
        else:
            low, inclusive, most = key_of(batch[-1]), False, most * 2
