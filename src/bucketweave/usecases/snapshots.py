"""Backup and restore of the catalog (EXTENSIONS section 8)."""

import contextlib
import hashlib
import io
import json
import os
import secrets
import shutil
import tempfile
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from typing import IO, Any

from ..adapters.crypto import StandardSuite
from ..catalog import dump, migrate
from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.dump import Table
from ..catalog.repository import Transfer
from ..domain import ids, snapshot
from ..domain.config import Transforms
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import BackupReport, RestoreProblem, RestoreReport, VerifyReport
from ..domain.snapshot import Encryption, Snapshot
from ..domain.transform import Descriptor
from ..ports import ProviderFailure
from . import journal
from .engine import CANCEL, MIGRATION_OF, Active, Operation, new_id
from .transfers import COUNTABLE, LATE_WRITE_MS, cleanup_row, is_countable

IN_MEMORY = 1 << 23
BINARY = getattr(os, "O_BINARY", 0)
"""Without it Windows changes the line ends of what is written."""
MARK = "meta:restored"
FEATURES = "meta:features"
WITH_LEASE = ("transfers", "jobs", "outbox")
INTERRUPTED = ("reserved", "transmitting", "uncertain", "verifying")
PROBLEMS_LISTED = 1000
WORKERS = 8


# Files


@contextmanager
def _output(sink: Any) -> Iterator[Any]:
    """A file to write to that reaches the sink only when all of it is there."""
    if isinstance(sink, str | os.PathLike):
        path = Path(sink)
        temporary = path.with_name(f".{path.name}.{secrets.token_hex(8)}")
        file = os.open(temporary, os.O_RDWR | os.O_CREAT | os.O_EXCL | BINARY, 0o600)
        try:
            with open(file, "w+b") as out:
                yield out
                out.flush()
                os.fsync(out.fileno())
            temporary.replace(path)
        finally:
            with contextlib.suppress(FileNotFoundError):
                temporary.unlink()
        return
    if not hasattr(sink, "write"):
        raise invalid_argument("sink", "must be a path or a binary stream")
    # The database is not kept waiting for a slow sink.
    with tempfile.SpooledTemporaryFile(IN_MEMORY) as out:
        yield out
        out.seek(0)
        shutil.copyfileobj(out, sink)


@contextmanager
def _input(source: Any) -> Iterator[IO[bytes]]:
    if isinstance(source, bytes):
        yield io.BytesIO(source)
    elif isinstance(source, str | os.PathLike):
        with open(source, "rb") as file:
            yield file
    elif hasattr(source, "read"):
        with tempfile.SpooledTemporaryFile(IN_MEMORY) as file:
            shutil.copyfileobj(source, file)
            yield file
    else:
        raise invalid_argument("source", "must be bytes, a path or a binary stream")


def _encryption(keys: Any, namespace: str | None) -> Encryption | None:
    if keys is None:
        return None
    from .sealing import wrap_key

    generation, dek = new_id(), secrets.token_bytes(32)
    kid, wdek = wrap_key(Transforms(keys, "none", snapshot.CHUNK), dek, namespace or "", generation)
    return Encryption(StandardSuite(), dek, kid, wdek, generation)


def open_snapshot(file: Any, keys: Any) -> Snapshot:
    def unwrap(found: Descriptor, namespace: str, generation: str) -> bytes:
        from .sealing import unwrap_key

        settings = None if keys is None else Transforms(keys, "none", snapshot.CHUNK)
        return unwrap_key(settings, found, namespace, generation)

    return Snapshot(file, StandardSuite(), unwrap)


# Backup


def features_of(tx: Tx, namespace: str | None) -> list[str]:
    where = "name = ?" if namespace is None else "name = ? AND namespace = ?"
    params = [FEATURES] if namespace is None else [FEATURES, repo.as_key(tx, namespace)]
    found = tx.rows(f"SELECT value FROM bucketweave_cursors WHERE {where}", *params)
    return sorted({name for (value,) in found for name in value.split(",") if name})


def backup(op: Operation, sink: Any, *, keys: Any, whole: bool) -> BackupReport:
    op.authorize("admin" if whole else "export")
    namespace = None if whole else op.namespace
    encryption = _encryption(keys, namespace)
    counts: Counter[str] = Counter()
    now = op.now()

    def rows(tx: Tx) -> Iterator[tuple[str, Mapping[str, Any]]]:
        for table in dump.present(migrate.applied(tx)):
            if namespace is not None and table.name == "usage":
                continue
            for row in dump.rows(tx, table, namespace):
                counts[table.name] += 1
                yield table.name, row

    with _output(sink) as out:

        def work(tx: Tx) -> tuple[int, str]:
            out.seek(0)
            out.truncate()
            counts.clear()
            digest, size = hashlib.sha256(), 0
            features = features_of(tx, namespace)
            pieces = snapshot.write(
                rows(tx), created_at=now, features=features, namespace=namespace, encryption=encryption
            )
            for piece in pieces:
                if op.stopped:
                    raise BucketWeaveError("TIMEOUT")
                out.write(piece)
                digest.update(piece)
                size += len(piece)
            return size, digest.hexdigest()

        size, digest = op.db.read_all(work)
    if whole:
        journal.note(op, action="admin", details={"change": "backup"})
    else:
        journal.note(op, action="export")
    return BackupReport(namespace, now, sum(counts.values()), dict(counts), size, digest, encryption is not None)


# Restore


def restore(op: Operation, source: Any, *, keys: Any, accept_loss: bool) -> RestoreReport:
    op.authorize("admin")
    with _input(source) as file:
        found = open_snapshot(file, keys)
        for _ in found.rows():  # nothing is written before all of it was checked
            if op.stopped:
                raise BucketWeaveError("TIMEOUT")
        unknown = sorted(set(found.features) - MIGRATION_OF.keys())
        if unknown:
            raise BucketWeaveError("UNSUPPORTED", f"the snapshot has the feature {unknown[0]}")
        if found.namespace not in (None, op.namespace):
            raise BucketWeaveError("CONFLICT", "the snapshot is of another namespace")
        op.engine.migrate(found.features)
        counts: Counter[str] = Counter()
        op.db.write(lambda tx: _restore_rows(op, tx, found, counts, accept_loss))
    return RestoreReport(found.namespace, found.created_at, sum(counts.values()), dict(counts), not accept_loss)


def _restore_rows(op: Operation, tx: Tx, found: Snapshot, counts: Counter[str], accept_loss: bool) -> None:
    counts.clear()
    now = op.now()
    repo.lock_gates(tx, op.snapshot.groups, now)
    op.engine.guard_writes(tx)
    applied = migrate.applied(tx)
    tables = {table.name: table for table in dump.present(applied)}
    for table in tables.values():
        if table.name == "cursors" or (table.name == "usage" and found.namespace is not None):
            continue
        if table.name == "usage":
            tx.run("DELETE FROM bucketweave_usage WHERE reserved = 0 AND committed = 0")
        if not dump.is_empty(tx, table, found.namespace):
            what = "catalog" if found.namespace is None else "namespace"
            raise BucketWeaveError("CONFLICT", f"the {what} is not empty")
    usage: Counter[tuple[str, str, str]] = Counter()
    reserved: Counter[tuple[str, str, str]] = Counter()
    replaced_keys = []
    for name, raw in found.rows():
        problem = name not in tables
        try:
            row = {} if problem else dump.typed(tables[name], raw)
        except (KeyError, ValueError):
            problem = True
        if problem:
            raise BucketWeaveError("SCHEMA", f"the snapshot has a row that does not fit {name}")
        if not _belongs(tx, found, name, row):
            raise BucketWeaveError("INTEGRITY", f"the snapshot has a row of {name} that no backup writes")
        if not ids.is_size(row.get("size", 0)) or (
            name == "usage" and row["metric"] == "bytes" and row["reserved"] + row["committed"] > COUNTABLE.max
        ):
            raise BucketWeaveError("INTEGRITY", f"the snapshot has a row of {name} with a size that is too large")
        if name == "cursors":
            _restore_cursor(tx, tables[name], row)
        else:
            if name in WITH_LEASE:
                if name == "transfers" and row["kind"] == "direct" and row["state"] == "issued" and row["lease_until"]:
                    # Somebody was completing it and may have made the final copy. No key is written twice.
                    replaced_keys.append(Transfer(**row))
                    row = _with_new_final_key(row)
                row = _without_lease(name, row, now)
            if not dump.add(tx, tables[name], row):
                raise BucketWeaveError("CONFLICT", f"a row of {name} exists already")
            if found.namespace is not None and name in ("transfers", "replicas"):
                writing = row["state"] == "writing" or (name == "transfers" and row["kind"] != "cleanup")
                for charge in repo.parse_charges(row["charges"]):
                    (reserved if writing else usage)[charge.scope, charge.metric, charge.window] += charge.amount
        counts[name] += 1
    for old in replaced_keys:
        # Nobody counted a final copy, so nothing is released with it.
        later = now + LATE_WRITE_MS
        policy = old.policy_revision
        repo.add_transfer(
            tx, cleanup_row(old, now, scope="", policy_revision=policy, final_after=later, occupied=False)
        )
    if found.namespace is not None:
        _count_objects(op, tx, usage, "replicas" in found.features, "versions" in found.features)
        deltas = {key: (reserved[key], usage[key]) for key in reserved.keys() | usage.keys()}
        for (scope, metric, _), amounts in deltas.items():
            if metric == "bytes" and not is_countable(tx, scope, sum(amounts)):
                raise BucketWeaveError("INTEGRITY", f"more bytes of {scope} than can be counted")
        repo.add_usage(tx, deltas, now)
    if not accept_loss:
        repo.set_cursor(tx, found.namespace or repo.SHARED, MARK, str(now), now)
    active = Active(frozenset(found.features))
    journal.record(op, tx, now, active, event=None, action="admin", details={"change": "restore"})


def _belongs(tx: Tx, found: Snapshot, name: str, row: Mapping[str, Any]) -> bool:
    """Whether a backup of this kind can have the row. Whoever made the file must not reach other namespaces with it."""
    if name == "cursors" and row["name"] in snapshot.LEFT_OUT:
        return False
    if found.namespace is None:
        return True
    if name == "parts":  # they come after the transfers
        return repo.get_transfer(tx, found.namespace, row["transfer_id"]) is not None
    return name != "usage" and row["namespace"] == found.namespace


def _without_lease(name: str, row: dict[str, Any], now: int) -> dict[str, Any]:
    row |= {"lease_owner": None, "lease_until": 0, "fence": row["fence"] + 1}
    if name == "transfers" and row["state"] in INTERRUPTED:
        row["next_at"] = min(row["next_at"], now)
    return row


def _with_new_final_key(row: dict[str, Any]) -> dict[str, Any]:
    generation = new_id()
    prefix = row["physical_key"].removesuffix(f"/g/{row['generation']}")
    return {**row, "generation": generation, "physical_key": ids.published_key(prefix, generation)}


def _restore_cursor(tx: Tx, table: Table, row: dict[str, Any]) -> None:
    namespace, name = row["namespace"], row["name"]
    existing = repo.get_cursors(tx, [(namespace, name)]).get((namespace, name))
    if existing is not None and name.startswith("meta:target:") and existing != row["value"]:
        raise BucketWeaveError("CONFIG_CONFLICT", f"{name.removeprefix('meta:target:')}: another target")
    if existing is not None and name.startswith("meta:scope:") and existing != row["value"]:
        raise BucketWeaveError("CONFIG_CONFLICT", "billing_group: the snapshot counts a target for another one")
    if existing is not None and name.startswith("meta:group:"):
        return  # what the running configuration says
    if existing and name == FEATURES:
        # A client that runs here relies on what it has turned on.
        row = {**row, "value": ",".join(sorted({*existing.split(","), *filter(None, row["value"].split(","))}))}
    dump.remove_cursor(tx, namespace, name)
    dump.add(tx, table, row)


def _count_objects(op: Operation, tx: Tx, usage: Counter[tuple[str, str, str]], replicas: bool, versions: bool) -> None:
    """Charge the generations that have no replicas rows, whose charges are counted already."""

    def add(source: str, where: str) -> None:
        if replicas:
            where += (
                " AND NOT EXISTS (SELECT 1 FROM bucketweave_replicas c WHERE c.namespace = o.namespace"
                " AND c.generation = o.generation AND c.state <> 'writing')"
            )
        rows = tx.rows(
            f"SELECT o.provider_id, o.target_fp, {repo.sum_of('o.stored_size')}, COUNT(*) FROM {source} o"
            f" WHERE o.namespace = ? AND {where} GROUP BY o.provider_id, o.target_fp",
            repo.as_key(tx, op.namespace),
        )
        for provider_id, target_fp, high, low, count in rows:
            provider = op.snapshot.provider(provider_id, target_fp)
            scope = provider.group if provider else repo.group_of(tx, op.namespace, provider_id, target_fp)
            usage[scope, "bytes", ""] += repo.joined(high, low)
            usage[scope, "objects", ""] += int(count)

    add("bucketweave_routes", "o.state = 'live'")
    if versions:
        add(
            "bucketweave_versions",
            "o.kind = 'object' AND NOT EXISTS (SELECT 1 FROM bucketweave_routes r WHERE r.namespace = o.namespace"
            " AND r.logical_key = o.logical_key AND r.state = 'live' AND r.generation = o.generation)",
        )


# Verification


def verify_restore(op: Operation, *, accept_loss: bool, max_items: int, cursor: str | None) -> VerifyReport:
    """Ask the providers for recorded copies. Deletions begin again when all of them could be asked."""
    if type(max_items) is not int or max_items < 1:
        raise invalid_argument("max_items", "must be an integer from 1")
    op.authorize("admin")
    tables = _tables_of_copies(op)
    table, after, unreached = ("", None, False) if cursor is None else _parse_cursor(cursor, tables)
    if op.db.read(lambda tx: repo.get_cursors(tx, [(repo.SHARED, MARK)])):
        namespace, mark = None, repo.SHARED
    else:
        namespace, mark = op.namespace, op.namespace
    counts: Counter[str] = Counter()
    problems: list[RestoreProblem] = []

    def note(row: Mapping[str, Any], outcome: str) -> None:
        counts[outcome] += 1
        if outcome != "recoverable" and len(problems) < PROBLEMS_LISTED:
            problems.append(
                RestoreProblem(row["namespace"], row["logical_key"], row["generation"], row["provider_id"], outcome)
            )

    following = None
    if not accept_loss:
        examined = 0
        names = [entry.name for entry in tables]
        todo = tables[names.index(table) if table else 0 :]
        with ThreadPoolExecutor(WORKERS, thread_name_prefix="bucketweave-verify") as pool:
            while todo:
                following = (todo[0].name, after)
                if examined >= max_items:
                    break
                found, page = op.db.read(partial(_recorded_copies, op, todo[0], after, namespace, max_items - examined))
                outcomes = list(pool.map(lambda row: _look_at(op, row), page))
                if op.stopped:  # what was asked last may only have lacked the time
                    if not examined:
                        raise BucketWeaveError("TIMEOUT")
                    break
                for row, outcome in zip(page, outcomes, strict=True):
                    note(row, outcome)
                examined += len(found)
                after = dump.position(todo[0], found[-1]) if found else None
                if not found:
                    todo, following = todo[1:], None
    unreached = unreached or counts["unreachable"] > 0
    cleared = accept_loss or (following is None and not unreached)
    if cleared:

        def clear(tx: Tx) -> None:
            active = op.engine.guard_writes(tx)
            dump.remove_cursor(tx, mark, MARK)
            details = {"change": "verify-restore"}
            journal.record(op, tx, op.now(), active, event=None, action="admin", details=details)

        op.db.write(clear)
    return VerifyReport(
        recoverable=counts["recoverable"],
        missing=counts["missing"],
        unreachable=counts["unreachable"],
        mismatched=counts["mismatched"],
        problems=tuple(problems),
        deletions_resumed=cleared,
        cursor=None if following is None else _make_cursor(*following, unreached),
    )


def _make_cursor(table: str, after: list[Any] | None, unreached: bool) -> str:
    return ids.canonical_json({"after": [str(value) for value in after or ()], "table": table, "unreached": unreached})


def _parse_cursor(cursor: str, tables: Sequence[Table]) -> tuple[str, list[Any] | None, bool]:
    try:
        found = json.loads(cursor)
        table = next(entry for entry in tables if entry.name == found["table"])
        after = found["after"]
        if len(after) in (0, len(table.key)) and all(isinstance(value, str) for value in after):
            return table.name, dump.typed_position(table, after), bool(found["unreached"])
    except (ValueError, LookupError, TypeError, StopIteration):
        pass
    raise BucketWeaveError("INVALID_CURSOR")


def _tables_of_copies(op: Operation) -> list[Table]:
    present = dump.present(op.db.read(migrate.applied))
    return [table for table in present if table.name in ("routes", "versions", "replicas")]


def _recorded_copies(
    op: Operation, table: Table, after: list[Any] | None, namespace: str | None, limit: int, tx: Tx
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """The next rows, and those of them that are about a copy which no other table has."""
    found = dump.page(tx, table, after, namespace, min(limit, dump.PAGE))
    known: set[Any] = set()
    if table.name != "replicas" and "0003_replicas" in migrate.applied(tx):
        for owner in {row["namespace"] for row in found}:
            own = [row["generation"] for row in found if row["namespace"] == owner]
            copies = ext.copies_of(tx, owner, own)
            known |= {(owner, copy.generation) for copy in copies if copy.state != "writing"}
    if table.name == "versions":
        # The current one is in its route.
        known |= {(row["namespace"], row["generation"]) for row in found if row["noncurrent_at"] is None}
    return found, [
        row
        for row in found
        if row["physical_key"]
        and row.get("state") not in ("deleted", "writing")
        and (row["namespace"], row["generation"]) not in known
    ]


def _look_at(parent: Operation, row: Mapping[str, Any]) -> str:
    # Its own operation, because the counters of one are not for several threads.
    CANCEL.set(parent.cancel)
    with parent.engine.operation(timeout_ms=max(1, parent.remaining())) as op:
        provider = op.snapshot.provider(row["provider_id"], row["target_fp"])
        if provider is None:
            return "unreachable"
        backend = op.backend(provider)
        try:
            head = op.call_again(
                provider,
                "read",
                "head",
                lambda: backend.head(row["physical_key"], row["provider_version"]),
                op.config.retry.read_attempts,
            )
        except ProviderFailure:
            return "unreachable"
        finally:
            op.record_sent(provider)
    if head is None:
        return "missing"
    same = head.size == row["stored_size"] and (row["etag"] is None or head.etag in (None, row["etag"]))
    return "recoverable" if same else "mismatched"
