"""Which objects and old versions a rule removes. No clock and no database (EXTENSIONS section 6)."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

from .errors import invalid_argument
from .ids import is_key
from .jobs import is_name

MAX_INT = 2**63 - 1


@dataclass(frozen=True, slots=True)
class Noncurrent:
    """Old versions, that is those which are not the object any more. Both conditions have to hold."""

    keep_last: int | None = None
    """This many of the newest stay."""
    older_than_ms: int | None = None
    """Since they were replaced or deleted."""


@dataclass(frozen=True, slots=True)
class LifecycleRule:
    """Deletes objects for which every given condition holds; with `noncurrent`, their old versions instead."""

    id: str
    prefix: str | None = None
    tags: Mapping[str, str] = field(default_factory=dict)
    older_than_ms: int | None = None
    """Since the last write or move of the object."""
    min_size: int | None = None
    max_size: int | None = None
    """Inclusive, like `min_size`."""
    noncurrent: Noncurrent | None = None

    def document(self) -> dict[str, Any]:
        """The stored form."""
        match: dict[str, Any] = {} if self.prefix is None else {"prefix": self.prefix}
        if self.tags:
            match["tags"] = dict(self.tags)
        match |= _texts(olderThanMs=self.older_than_ms, minSize=self.min_size, maxSize=self.max_size)
        found: dict[str, Any] = {"id": self.id, "match": match}
        if self.noncurrent is not None:
            old = self.noncurrent
            found["noncurrent"] = _texts(keepLast=old.keep_last, olderThanMs=old.older_than_ms)
        return found

    @classmethod
    def parse(cls, document: Mapping[str, Any]) -> "LifecycleRule":
        match, old = document["match"], document.get("noncurrent")
        return cls(
            id=document["id"],
            prefix=match.get("prefix"),
            tags=dict(match.get("tags", {})),
            older_than_ms=_number(match, "olderThanMs"),
            min_size=_number(match, "minSize"),
            max_size=_number(match, "maxSize"),
            noncurrent=None if old is None else Noncurrent(_number(old, "keepLast"), _number(old, "olderThanMs")),
        )


def _texts(**numbers: int | None) -> dict[str, str]:
    return {name: str(value) for name, value in numbers.items() if value is not None}


def _number(document: Mapping[str, Any], name: str) -> int | None:
    return int(document[name]) if name in document else None


def check(rules: Sequence[LifecycleRule]) -> None:
    if not rules or any(not isinstance(rule, LifecycleRule) for rule in rules):
        raise invalid_argument("rules", "must be a list of LifecycleRule and not empty")
    if len({rule.id for rule in rules}) != len(rules):
        raise invalid_argument("rules", "must have different ids")
    for index, rule in enumerate(rules):
        path = f"rules[{index}]"
        if not is_name(rule.id):
            raise invalid_argument(f"{path}.id", "must match ^[a-z0-9][a-z0-9_-]{0,62}$")
        if rule.prefix and not is_key(rule.prefix):
            raise invalid_argument(f"{path}.prefix", "is no beginning of a key")
        if not all(isinstance(text, str) for pair in rule.tags.items() for text in pair):
            raise invalid_argument(f"{path}.tags", "must be a mapping of strings")
        old = rule.noncurrent
        numbers = {"older_than_ms": rule.older_than_ms, "min_size": rule.min_size, "max_size": rule.max_size}
        if old is not None:
            numbers |= {"noncurrent.keep_last": old.keep_last, "noncurrent.older_than_ms": old.older_than_ms}
            if old.keep_last is None and old.older_than_ms is None:
                raise invalid_argument(f"{path}.noncurrent", "needs keep_last or older_than_ms")
        elif not rule.document()["match"]:
            # An empty rule is a mistake sooner than the wish to delete everything; prefix="" says that.
            raise invalid_argument(path, "has no condition")
        for name, value in numbers.items():
            if value is not None and (type(value) is not int or not 0 <= value <= MAX_INT):
                raise invalid_argument(f"{path}.{name}", "must be an integer from 0")


class Item(Protocol):
    @property
    def logical_key(self) -> str: ...
    @property
    def size(self) -> int: ...


def matches(rule: LifecycleRule, item: Item, tags: Mapping[str, str], since: int, now: int) -> bool:
    return (
        item.logical_key.startswith(rule.prefix or "")
        and all(tags.get(name) == value for name, value in rule.tags.items())
        and (rule.older_than_ms is None or now - since > rule.older_than_ms)
        and (rule.min_size is None or item.size >= rule.min_size)
        and (rule.max_size is None or item.size <= rule.max_size)
    )


def is_old(rule: Noncurrent, place: int, since: int, now: int) -> bool:
    """`place` 0 is the newest version that is not current."""
    return (rule.keep_last is None or place >= rule.keep_last) and (
        rule.older_than_ms is None or now - since > rule.older_than_ms
    )


def common_prefix(rules: Iterable[LifecycleRule]) -> str:
    """What every key begins with that any of the rules can match."""
    prefixes = [rule.prefix or "" for rule in rules]
    first, last = min(prefixes), max(prefixes)
    length = next((n for n, (a, b) in enumerate(zip(first, last, strict=False)) if a != b), min(len(first), len(last)))
    return first[:length]
