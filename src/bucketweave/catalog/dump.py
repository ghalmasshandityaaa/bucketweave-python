"""Whole tables as rows of plain values, for snapshots and for moving to another database. Driven by `tables.json`."""

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import cache
from typing import Any

from .. import _contract
from ..domain.snapshot import LEFT_OUT, TABLES
from .database import Tx
from .dialects import in_list
from .repository import as_key, as_text

PREFIX = "bucketweave_"
PAGE = 500


@dataclass(frozen=True, slots=True)
class Table:
    name: str
    migration: str
    columns: tuple[str, ...]
    integers: frozenset[str]
    raw: frozenset[str]
    """Columns that MySQL keeps as bytes."""
    key: tuple[str, ...]

    @property
    def stored(self) -> str:
        return PREFIX + self.name


@cache
def tables() -> dict[str, Table]:
    found = {}
    for entry in _contract.tables()["tables"]:
        columns = entry["columns"]
        found[entry["name"].removeprefix(PREFIX)] = Table(
            entry["name"].removeprefix(PREFIX),
            entry["migration"],
            tuple(column["name"] for column in columns),
            frozenset(column["name"] for column in columns if column["type"] == "int64"),
            frozenset(column["name"] for column in columns if column["type"] == "bytes-key"),
            tuple(entry["primaryKey"]),
        )
    return found


def present(applied: Mapping[str, object]) -> list[Table]:
    """The tables that exist, in the order of a snapshot."""
    return [table for table in (tables()[name] for name in TABLES) if table.migration in applied]


def _scope(tx: Tx, table: Table, namespace: str | None) -> tuple[str, list[Any]]:
    where, params = "1 = 1", []
    if table.name == "cursors":
        where, params = f"name NOT IN {in_list(LEFT_OUT)}", list(LEFT_OUT)
    if namespace is None:
        return where, params
    own = "namespace = ?"
    if table.name == "parts":
        own = "transfer_id IN (SELECT id FROM bucketweave_transfers WHERE namespace = ?)"
    return f"{where} AND {own}", [*params, as_key(tx, namespace)]


def _param(tx: Tx, table: Table, column: str, value: Any) -> Any:
    return as_key(tx, value) if column in table.raw else value


def page(
    tx: Tx, table: Table, after: Sequence[Any] | None, namespace: str | None, limit: int = PAGE
) -> list[dict[str, Any]]:
    """Rows in the order of the primary key, those after `after`."""
    where, params = _scope(tx, table, namespace)
    if after is not None:
        # Spelled out, because MySQL finds no index range for (a, b) > (x, y).
        given = [_param(tx, table, name, value) for name, value in zip(table.key, after, strict=True)]
        parts = []
        params.append(given[0])
        for index, name in enumerate(table.key):
            parts.append("(" + "".join(f"{before} = ? AND " for before in table.key[:index]) + f"{name} > ?)")
            params += given[: index + 1]
        where += f" AND {table.key[0]} >= ? AND ({' OR '.join(parts)})"
    columns = ", ".join(table.columns)
    text = f"SELECT {columns} FROM {table.stored} WHERE {where} ORDER BY {', '.join(table.key)} LIMIT {limit:d}"
    return [dict(zip(table.columns, map(as_text, row), strict=True)) for row in tx.rows(text, *params)]


def position(table: Table, row: Mapping[str, Any]) -> list[Any]:
    return [row[name] for name in table.key]


def typed_position(table: Table, after: Sequence[str]) -> list[Any] | None:
    typed = [int(value) if name in table.integers else value for name, value in zip(table.key, after, strict=False)]
    return typed or None


def rows(tx: Tx, table: Table, namespace: str | None) -> Iterator[dict[str, Any]]:
    after = None
    while found := page(tx, table, after, namespace):
        yield from found
        after = position(table, found[-1])


def typed(table: Table, row: Mapping[str, str]) -> dict[str, Any]:
    """A row of a snapshot with the types of the columns. Raises ValueError and KeyError when it does not fit."""
    if row.keys() - set(table.columns):
        raise KeyError(table.name)
    return {
        name: None if name not in row else int(row[name]) if name in table.integers else row[name]
        for name in table.columns
    }


def add(tx: Tx, table: Table, row: Mapping[str, Any]) -> bool:
    """False when a row with one of its unique keys exists."""
    head, tail = tx.dialect.insert_absent
    values = [_param(tx, table, name, row[name]) for name in table.columns]
    text = f"{head} {table.stored} ({', '.join(table.columns)}) VALUES {in_list(table.columns)}{tail}"
    return tx.run(text, *values) == 1


def is_empty(tx: Tx, table: Table, namespace: str | None) -> bool:
    return not page(tx, table, None, namespace, 1)


def clear(tx: Tx, table: Table) -> None:
    where, params = _scope(tx, table, None)
    tx.run(f"DELETE FROM {table.stored} WHERE {where}", *params)


def remove_cursor(tx: Tx, namespace: str, name: str) -> None:
    tx.run("DELETE FROM bucketweave_cursors WHERE namespace = ? AND name = ?", as_key(tx, namespace), name)
