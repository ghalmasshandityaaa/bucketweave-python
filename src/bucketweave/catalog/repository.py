"""Rows of the catalog and the statements on them. Every function runs inside a transaction of its caller."""

import json
from collections.abc import Callable, Container, Iterable, Mapping, Sequence
from dataclasses import dataclass, fields, replace
from typing import Any, TypeVar

from ..domain.states import TERMINAL, may_change
from ..domain.windows import Charge, charges_json
from .database import Tx
from .dialects import in_list

RowType = TypeVar("RowType")
KEY_COLUMNS = frozenset({"namespace", "logical_key", "physical_key", "staging_key"})
SHARED = ""  # the namespace of rows that concern the whole database
GATE = "gate"


TABLES: dict[type, str] = {}
COLUMNS: dict[type, tuple[str, ...]] = {}


def stored_in(table: str) -> Callable[[type[RowType]], type[RowType]]:
    """Says which table holds the rows of a dataclass. Its fields are the columns."""

    def register(kind: type[RowType]) -> type[RowType]:
        TABLES[kind] = table
        COLUMNS[kind] = tuple(entry.name for entry in fields(kind))  # type: ignore[arg-type]
        return kind

    return register


def parse_charges(text: str) -> list[Charge]:
    return [
        Charge(entry["scope"], entry["metric"], entry["window"], int(entry["amount"])) for entry in json.loads(text)
    ]


def parse_texts(text: str) -> dict[str, str]:
    """Metadata or tags."""
    found: dict[str, str] = json.loads(text)
    return found


@stored_in("bucketweave_routes")
@dataclass(frozen=True, slots=True)
class Route:
    namespace: str
    logical_key: str
    state: str
    revision: int
    generation: str
    provider_id: str
    target_fp: str
    physical_key: str
    provider_version: str | None
    ownership: str
    size: int
    stored_size: int
    sha256: str | None
    etag: str | None
    content_type: str
    metadata: str
    tags: str
    transform: str | None
    copies: int
    policy_revision: str
    created_at: int
    updated_at: int

    @property
    def live(self) -> bool:
        return self.state == "live"


@stored_in("bucketweave_transfers")
@dataclass(frozen=True, slots=True)
class Transfer:
    id: str
    namespace: str
    logical_key: str
    kind: str
    state: str
    generation: str
    base_revision: int
    provider_id: str
    target_fp: str
    physical_key: str
    staging_key: str | None
    provider_version: str | None
    remote_upload_id: str | None
    part_size: int | None
    size: int
    stored_size: int
    sha256: str | None
    etag: str | None
    content_type: str
    metadata: str
    tags: str
    transform: str | None
    caller_scope: str | None
    idem_key: str | None
    idem_fp: str | None
    charges: str
    attempt: int
    lease_owner: str | None
    lease_until: int
    fence: int
    expires_at: int | None
    next_at: int
    final_after: int | None
    last_error: str | None
    result: str | None
    policy_revision: str
    created_at: int
    updated_at: int

    @property
    def charge_rows(self) -> list[Charge]:
        return parse_charges(self.charges)


class Moved(Exception):
    """Someone else changed the row."""


def as_text(value: Any) -> Any:
    return value.decode() if isinstance(value, bytes) else value


def as_key(tx: Tx, value: str | None) -> str | bytes | None:
    return value.encode() if tx.dialect.keys_as_bytes and value is not None else value


def as_param(tx: Tx, column: str, value: Any) -> Any:
    return as_key(tx, value) if column in KEY_COLUMNS else value


def select(tx: Tx, kind: type[RowType], where: str, *params: Any) -> list[RowType]:
    rows = tx.rows(f"SELECT {', '.join(COLUMNS[kind])} FROM {TABLES[kind]} WHERE {where}", *params)
    return [kind(*map(as_text, row)) for row in rows]


def insert(tx: Tx, row: Any) -> bool:
    """False when a row with one of its unique keys exists."""
    columns = COLUMNS[type(row)]
    head, tail = tx.dialect.insert_absent
    values = [as_param(tx, column, getattr(row, column)) for column in columns]
    text = f"{head} {TABLES[type(row)]} ({', '.join(columns)}) VALUES {in_list(columns)}{tail}"
    return tx.run(text, *values) == 1


def locking(tx: Tx, lock: bool) -> str:
    return tx.dialect.for_update if lock else ""


# Routes


def get_route(tx: Tx, namespace: str, key: str, lock: bool = False) -> Route | None:
    where = "namespace = ? AND logical_key = ?" + locking(tx, lock)
    found = select(tx, Route, where, as_key(tx, namespace), as_key(tx, key))
    return found[0] if found else None


def save_route(tx: Tx, route: Route, previous: Route | None) -> bool:
    """Write the next revision. False when another one was written since `previous` was read."""
    if previous is None:
        return insert(tx, route)
    columns = [name for name in COLUMNS[Route] if name not in ("namespace", "logical_key")]
    return (
        tx.run(
            f"UPDATE bucketweave_routes SET {', '.join(f'{name} = ?' for name in columns)}"
            " WHERE namespace = ? AND logical_key = ? AND revision = ?",
            *(as_param(tx, name, getattr(route, name)) for name in columns),
            as_key(tx, route.namespace),
            as_key(tx, route.logical_key),
            previous.revision,
        )
        == 1
    )


def list_live(tx: Tx, namespace: str, low: str, inclusive: bool, count: int) -> list[Route]:
    compare = ">=" if inclusive else ">"
    where = f"namespace = ? AND logical_key {compare} ? AND state = 'live' ORDER BY logical_key LIMIT {count:d}"
    return select(tx, Route, where, as_key(tx, namespace), as_key(tx, low))


def sample_live(tx: Tx, namespace: str, begin: str, count: int) -> list[str]:
    """Keys of the live objects whose generations follow `begin`, and then from the start."""
    # shortcut: reads the whole namespace, an index on (namespace, generation) needs a change of the contract
    rows = tx.rows(
        "SELECT logical_key FROM bucketweave_routes WHERE namespace = ? AND state = 'live'"
        f" ORDER BY CASE WHEN generation >= ? THEN 0 ELSE 1 END, generation LIMIT {count:d}",
        as_key(tx, namespace),
        begin,
    )
    return [as_text(row[0]) for row in rows]


def store_hash(tx: Tx, namespace: str, key: str, generation: str, sha256: str) -> None:
    """The hash of an object that was stored without one. Nothing about the object changes, so the revision stays."""
    tx.run(
        "UPDATE bucketweave_routes SET sha256 = ? WHERE namespace = ? AND logical_key = ? AND generation = ?"
        " AND sha256 IS NULL",
        sha256,
        as_key(tx, namespace),
        as_key(tx, key),
        generation,
    )


def store_answer(tx: Tx, route: Route, etag: str | None, version: str | None) -> None:
    """What the store says of bytes that are still the same. The revision stays. The caller has locked the route."""
    tx.run(
        "UPDATE bucketweave_routes SET etag = ?, provider_version = ? WHERE namespace = ? AND logical_key = ?",
        etag,
        version,
        as_key(tx, route.namespace),
        as_key(tx, route.logical_key),
    )


PLACE = "meta:place:"
OPEN = ("reserved", "transmitting", "uncertain", "verifying", "issued", "retryable", "pending")
EACH_TARGET = (
    "WITH RECURSIVE found (fp) AS (SELECT MIN(target_fp) FROM {table} UNION ALL"
    " SELECT (SELECT MIN(target_fp) FROM {table} WHERE target_fp > found.fp) FROM found WHERE found.fp IS NOT NULL)"
    " SELECT fp FROM found WHERE fp IS NOT NULL"
)
"""Every target in a table. It goes from one to the next in the index; DISTINCT would read every row."""
HOLDERS = {"0002_versions": "versions", "0003_replicas": "replicas"}
"""Besides routes, the tables that refer to stored bytes, by the migration that makes them."""
FIND_HOLDERS = f"SELECT id FROM bucketweave_migrations WHERE id IN ({', '.join(map(repr, HOLDERS))})"


def holding_tables(tx: Tx) -> list[str]:
    """The tables that refer to stored bytes and exist here. Another namespace may use what this one does not."""
    return ["routes", *(HOLDERS[migration] for (migration,) in sorted(tx.rows(FIND_HOLDERS)))]


def is_referenced(tx: Tx, target_fp: str, physical_key: str) -> bool:
    """Whether any row of any namespace still points at these bytes. One statement where only routes can."""
    find = "SELECT 'routes' FROM bucketweave_{} WHERE target_fp = ? AND physical_key = ?"
    params = (target_fp, as_key(tx, physical_key))
    found = {as_text(row[0]) for row in tx.rows(f"{find.format('routes')} UNION ALL {FIND_HOLDERS}", *params)}
    if "routes" in found:
        return True
    tables = [HOLDERS[migration] for migration in found]
    return bool(tables and tx.rows(" UNION ALL ".join(map(find.format, tables)), *params * len(tables)))


def in_work(tx: Tx, target_fp: str, physical_key: str) -> bool:
    """Whether a write, a ticket or a deletion of these bytes is under way, in any namespace."""
    key = as_key(tx, physical_key)
    return bool(
        tx.rows(
            "SELECT 1 FROM bucketweave_transfers WHERE target_fp = ? AND (physical_key = ? OR staging_key = ?)"
            f" AND state NOT IN {in_list(TERMINAL)} LIMIT 1",
            target_fp,
            key,
            key,
            *TERMINAL,
        )
    )


def places(tx: Tx) -> dict[str, str]:
    """Target fingerprint to its place, in the order in which the rows are locked."""
    find = "SELECT name, value FROM bucketweave_cursors WHERE namespace = ? AND name LIKE ?"
    rows = tx.rows(find, as_key(tx, SHARED), f"{PLACE}%")
    return {as_text(name).removeprefix(PLACE): as_text(value) for name, value in sorted(rows)}


def lock_place(tx: Tx, place: str) -> None:
    """Whoever adopts from this bucket, under whatever managed prefix, waits for the one before."""
    for target_fp, value in places(tx).items():
        if value == place:
            get_cursors(tx, [(SHARED, PLACE + target_fp)], lock=True)


def taken_in(tx: Tx, place: str, keys: Sequence[str]) -> set[str]:
    """Those upstream keys of a bucket that a row of any namespace is about, under whatever managed prefix. A target
    whose place is not known may be in the same bucket."""
    known, holders = places(tx), holding_tables(tx)
    targets = {
        as_text(target_fp)
        for table in (*holders, "transfers")
        for (target_fp,) in tx.rows(EACH_TARGET.format(table=f"bucketweave_{table}"))
    }
    targets = {target_fp for target_fp in targets if target_fp and known.get(target_fp, place) == place}
    if not targets or not keys:
        return set()
    those, raw = sorted(targets), [as_key(tx, key) for key in keys]
    here, wanted = f"target_fp IN {in_list(those)}", in_list(raw)
    found: set[Any] = set()
    for table in holders:
        asked = f"SELECT physical_key FROM bucketweave_{table} WHERE {here} AND physical_key IN {wanted}"
        found.update(key for (key,) in tx.rows(asked, *those, *raw))
    asked = (
        f"SELECT physical_key, staging_key FROM bucketweave_transfers WHERE {here} AND state IN {in_list(OPEN)}"
        f" AND (physical_key IN {wanted} OR staging_key IN {wanted})"
    )
    found.update(key for row in tx.rows(asked, *those, *OPEN, *raw, *raw) for key in row if key is not None)
    return {as_text(key) for key in found} & set(keys)


def refers_to(tx: Tx, namespace: str, target_fp: str, features: Container[str]) -> bool:
    """Whether anything of a namespace is, or may be, stored on a target."""
    tables = ["routes", *(name for name in ("versions", "replicas") if name in features)]
    asked = [f"SELECT 1 FROM bucketweave_{table} WHERE target_fp = ? AND namespace = ?" for table in tables]
    asked.append(
        "SELECT 1 FROM bucketweave_transfers WHERE target_fp = ? AND namespace = ?"
        " AND state NOT IN ('committed', 'superseded', 'rejected', 'expired', 'aborted', 'retryable', 'done')"
    )
    params = (target_fp, as_key(tx, namespace)) * len(asked)
    return bool(tx.rows(" UNION ALL ".join(asked) + " LIMIT 1", *params))


def is_used(tx: Tx, target_fp: str) -> bool:
    """Whether bytes of any namespace were stored on a target. A copy that is being written may be the first."""
    asked = [
        f"SELECT 1 FROM bucketweave_{table} WHERE target_fp = ?" + (" AND state <> 'writing'" * (table == "replicas"))
        for table in holding_tables(tx)
    ]
    asked.append("SELECT 1 FROM bucketweave_transfers WHERE target_fp = ? AND state = 'pending'")
    return bool(tx.rows(" UNION ALL ".join(asked) + " LIMIT 1", *[target_fp] * len(asked)))


def group_of(tx: Tx, namespace: str, provider_id: str, target_fp: str) -> str:
    """The billing group of a target that is not configured any more."""
    name = (namespace, f"meta:scope:{target_fp}")
    return get_cursors(tx, [name]).get(name, provider_id)


# Transfers


def get_transfer(tx: Tx, namespace: str, transfer_id: str, lock: bool = False) -> Transfer | None:
    where = "id = ? AND namespace = ?" + locking(tx, lock)
    found = select(tx, Transfer, where, transfer_id, as_key(tx, namespace))
    return found[0] if found else None


def get_by_token(tx: Tx, namespace: str, idem_key: str) -> Transfer | None:
    found = select(tx, Transfer, "namespace = ? AND idem_key = ?", as_key(tx, namespace), idem_key)
    return found[0] if found else None


def add_transfer(tx: Tx, row: Transfer) -> bool:
    return insert(tx, row)


def move(tx: Tx, row: Transfer, now: int, **changes: Any) -> Transfer:
    """Change a row that is still as it was read: state, fence and lease. Raises Moved otherwise.

    The first lease on a row does not raise the fence, so without the owner two callers could both take it.
    """
    changed = replace(row, updated_at=now, **changes)
    assert changed.state == row.state or may_change(row.state, changed.state), (row.state, changed.state)
    names = [*changes, "updated_at"]
    count = tx.run(
        f"UPDATE bucketweave_transfers SET {', '.join(f'{name} = ?' for name in names)}"
        " WHERE id = ? AND state = ? AND fence = ? AND COALESCE(lease_owner, '') = ? AND lease_until = ?",
        *(as_param(tx, name, getattr(changed, name)) for name in names),
        row.id,
        row.state,
        row.fence,
        row.lease_owner or "",
        row.lease_until,
    )
    if count != 1:
        raise Moved
    return changed


def take_lease(tx: Tx, row: Transfer, owner: str, now: int, until: int, **changes: Any) -> Transfer:
    """Lease a row as it was read. Taking over a lease that ended raises the fence. Raises Moved when somebody else has
    the row, or had it in the meantime."""
    if row.lease_owner is not None:
        if row.lease_until > now:
            raise Moved
        changes["fence"] = row.fence + 1
    return move(tx, row, now, lease_owner=owner, lease_until=until, **changes)


def due_transfers(
    tx: Tx, namespace: str, states: Sequence[str], kinds: Sequence[str], now: int, limit: int
) -> list[Transfer]:
    where = (
        f"state IN {in_list(states)} AND next_at <= ? AND kind IN {in_list(kinds)} AND namespace = ?"
        f" AND lease_until <= ? ORDER BY next_at, id LIMIT {limit:d}"
    )
    return select(tx, Transfer, where, *states, now, *kinds, as_key(tx, namespace), now)


def count_due(tx: Tx, namespace: str, states: Sequence[str], kinds: Sequence[str], now: int) -> int:
    [(count,)] = tx.rows(
        f"SELECT COUNT(*) FROM bucketweave_transfers WHERE state IN {in_list(states)} AND next_at <= ?"
        f" AND kind IN {in_list(kinds)} AND namespace = ? AND lease_until <= ?",
        *states,
        now,
        *kinds,
        as_key(tx, namespace),
        now,
    )
    return int(count)


def has_pending_cleanup(tx: Tx, row: Transfer) -> bool:
    return bool(
        tx.rows(
            "SELECT 1 FROM bucketweave_transfers WHERE namespace = ? AND logical_key = ? AND kind = 'cleanup'"
            " AND state = 'pending' AND (generation = ? OR physical_key = ?) LIMIT 1",
            as_key(tx, row.namespace),
            as_key(tx, row.logical_key),
            row.generation,
            as_key(tx, row.staging_key or row.physical_key),
        )
    )


def count_leased(tx: Tx, fps: Sequence[str], now: int) -> dict[str, int]:
    rows = tx.rows(
        f"SELECT target_fp, COUNT(*) FROM bucketweave_transfers WHERE target_fp IN {in_list(fps)}"
        " AND state IN ('reserved', 'transmitting', 'issued', 'verifying', 'uncertain') AND lease_until > ?"
        " GROUP BY target_fp",
        *fps,
        now,
    )
    return {fp: int(count) for fp, count in rows}


@dataclass(frozen=True, slots=True)
class PendingWork:
    rows: int
    due: int
    bytes: int
    oldest: int | None
    next_due: int | None


def sum_of(column: str) -> str:
    """Two sums for `joined`. In one, sizes that were only declared can be more than SQLite can add."""
    return f"COALESCE(SUM({column} >> 20), 0), COALESCE(SUM({column} & 1048575), 0)"


def joined(high: Any, low: Any) -> int:
    return (int(high) << 20) + int(low)


def pending_cleanup(tx: Tx, namespace: str, now: int) -> PendingWork:
    [(rows, due, high, low, oldest)] = tx.rows(
        f"SELECT COUNT(*), COALESCE(SUM(CASE WHEN next_at <= ? THEN 1 ELSE 0 END), 0), {sum_of('stored_size')},"
        " MIN(created_at) FROM bucketweave_transfers WHERE state = 'pending' AND namespace = ?",
        now,
        as_key(tx, namespace),
    )
    [(next_due,)] = tx.rows(
        "SELECT MIN(next_at) FROM bucketweave_transfers WHERE state = 'pending' AND namespace = ? AND next_at > ?",
        as_key(tx, namespace),
        now,
    )
    return PendingWork(int(rows), int(due), joined(high, low), oldest, next_due)


def live_totals(tx: Tx, namespace: str) -> tuple[int, int]:
    [(count, high, low)] = tx.rows(
        f"SELECT COUNT(*), {sum_of('size')} FROM bucketweave_routes WHERE namespace = ? AND state = 'live'",
        as_key(tx, namespace),
    )
    return int(count), joined(high, low)


# Pruning


def prune_transfers(tx: Tx, namespace: str, now: int, limit: int, states: Sequence[str]) -> int:
    ids = [
        row[0]
        for row in tx.rows(
            f"SELECT id FROM bucketweave_transfers WHERE state IN {in_list(states)} AND next_at <= ? AND namespace = ?"
            f" ORDER BY next_at LIMIT {limit:d}",
            *states,
            now,
            as_key(tx, namespace),
        )
    ]
    if not ids:
        return 0
    return tx.run(f"DELETE FROM bucketweave_transfers WHERE id IN {in_list(ids)}", *ids)


def prune_tombstones(
    tx: Tx, namespace: str, before: int, limit: int, terminal: Sequence[str], versioned: bool = False
) -> int:
    # Without the tombstone a new object would begin at revision 1 again, which an old version may have.
    history = (
        " AND NOT EXISTS (SELECT 1 FROM bucketweave_versions v WHERE v.namespace = r.namespace"
        " AND v.logical_key = r.logical_key)"
        if versioned
        else ""
    )
    rows = tx.rows(
        "SELECT r.logical_key, r.revision FROM bucketweave_routes r WHERE r.state = 'deleted' AND r.updated_at <= ?"
        " AND r.namespace = ? AND NOT EXISTS (SELECT 1 FROM bucketweave_transfers t WHERE t.namespace = r.namespace"
        f" AND t.logical_key = r.logical_key AND t.state NOT IN {in_list(terminal)}){history} LIMIT {limit:d}",
        before,
        as_key(tx, namespace),
        *terminal,
    )
    return sum(
        tx.run(
            "DELETE FROM bucketweave_routes WHERE namespace = ? AND logical_key = ? AND revision = ?"
            " AND state = 'deleted'",
            as_key(tx, namespace),
            key,
            revision,
        )
        for key, revision in rows
    )


def prune_usage(tx: Tx, oldest_day: str) -> int:
    """Drop windows that began before `oldest_day` (YYYY-MM-DD)."""
    begins = {"d:": oldest_day, "c:": oldest_day, "m:": oldest_day[:7]}
    # Found first and deleted by key: MySQL would lock every row it looks at, the gates too.
    old = tx.rows(
        "SELECT scope, metric, window_id FROM bucketweave_usage WHERE "
        + " OR ".join(["(window_id >= ? AND window_id < ?)"] * len(begins)),
        *(bound for kind, day in begins.items() for bound in (kind, kind + day)),
    )
    where = "scope = ? AND metric = ? AND window_id = ?"
    return sum(tx.run(f"DELETE FROM bucketweave_usage WHERE {where}", *row) for row in sorted(old))


# Usage


def lock_gates(tx: Tx, scopes: Iterable[str], now: int) -> None:
    """The admission locks of the billing groups. Taken before the route and the transfers, always in this order."""
    wanted = sorted(set(scopes))
    if not wanted:
        return
    select = (
        f"SELECT scope FROM bucketweave_usage WHERE scope IN {in_list(wanted)} AND metric = 'gate' AND window_id = ''"
        f" ORDER BY scope{tx.dialect.for_update}"
    )
    if len(tx.rows(select, *wanted)) == len(wanted):
        return
    head, tail = tx.dialect.insert_absent
    for scope in wanted:
        tx.run(
            f"{head} bucketweave_usage (scope, metric, window_id, reserved, committed, updated_at)"
            f" VALUES (?, ?, '', 0, 0, ?){tail}",
            scope,
            GATE,
            now,
        )
    tx.rows(select, *wanted)


def read_usage(tx: Tx, scopes: Sequence[str], windows: Sequence[str]) -> dict[tuple[str, str, str], tuple[int, int]]:
    """(scope, metric, window id) to (reserved, committed)."""
    rows = tx.rows(
        "SELECT scope, metric, window_id, reserved, committed FROM bucketweave_usage"
        f" WHERE scope IN {in_list(scopes)} AND window_id IN {in_list(windows)}",
        *scopes,
        *windows,
    )
    return {(row[0], row[1], row[2]): (row[3], row[4]) for row in rows if row[1] != GATE}


def add_usage(tx: Tx, deltas: Mapping[tuple[str, str, str], tuple[int, int]], now: int) -> None:
    # Sorted, and last in every transaction, so that two of them cannot wait for each other.
    for (scope, metric, window), (reserved, committed) in sorted(deltas.items()):
        if reserved or committed:
            _add_usage_row(tx, scope, metric, window, reserved, committed, now)


def _add_usage_row(tx: Tx, scope: str, metric: str, window: str, reserved: int, committed: int, now: int) -> None:
    tx.run(
        "INSERT INTO bucketweave_usage (scope, metric, window_id, reserved, committed, updated_at)"
        f" VALUES (?, ?, ?, ?, ?, ?){tx.dialect.add_usage}",
        scope,
        metric,
        window,
        reserved,
        committed,
        now,
    )


def count_requests(tx: Tx, deltas: Mapping[tuple[str, str, str], int], now: int) -> None:
    """Commit what reads have used, unless writes are paused. In one statement, because a read costs only that."""
    for (scope, metric, window), amount in sorted(deltas.items()):
        tx.run(
            "INSERT INTO bucketweave_usage (scope, metric, window_id, reserved, committed, updated_at)"
            f" SELECT ?, ?, ?, 0, ?, ?{tx.dialect.from_nothing} WHERE NOT EXISTS"
            f" (SELECT 1 FROM bucketweave_cursors WHERE namespace = ? AND name = 'meta:fence'){tx.dialect.add_usage}",
            scope,
            metric,
            window,
            amount,
            now,
            as_key(tx, SHARED),
        )


def reserve(rows: Iterable[Charge]) -> dict[tuple[str, str, str], tuple[int, int]]:
    return {(row.scope, row.metric, row.window): (row.amount, 0) for row in rows}


# Cursors


def get_cursors(tx: Tx, wanted: Sequence[tuple[str, str]], lock: bool = False) -> dict[tuple[str, str], str]:
    if not wanted:
        return {}
    where = " OR ".join(["(namespace = ? AND name = ?)"] * len(wanted))
    params = [value for namespace, name in wanted for value in (as_key(tx, namespace), name)]
    rows = tx.rows(f"SELECT namespace, name, value FROM bucketweave_cursors WHERE {where}{locking(tx, lock)}", *params)
    return {(as_text(namespace), name): value for namespace, name, value in rows}


def lock_cursor(tx: Tx, namespace: str, name: str, now: int) -> str | None:
    """The value, None while nothing was stored."""
    found = get_cursors(tx, [(namespace, name)], lock=True)
    if not found:
        add_cursor(tx, namespace, name, "", now)
        found = get_cursors(tx, [(namespace, name)], lock=True)
    return found[namespace, name] or None


def add_cursor(tx: Tx, namespace: str, name: str, value: str, now: int) -> bool:
    head, tail = tx.dialect.insert_absent
    return (
        tx.run(
            f"{head} bucketweave_cursors (namespace, name, value, revision, updated_at) VALUES (?, ?, ?, 1, ?){tail}",
            as_key(tx, namespace),
            name,
            value,
            now,
        )
        == 1
    )


def set_cursor(tx: Tx, namespace: str, name: str, value: str, now: int) -> None:
    if not add_cursor(tx, namespace, name, value, now):
        tx.run(
            "UPDATE bucketweave_cursors SET value = ?, revision = revision + 1, updated_at = ?"
            " WHERE namespace = ? AND name = ?",
            value,
            now,
            as_key(tx, namespace),
            name,
        )


NO_CHARGES = charges_json([])
