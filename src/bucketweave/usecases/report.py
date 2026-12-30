"""Explain, usage, health and inspection."""

from collections.abc import Mapping, Sequence

from ..catalog import migrate
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.filesystems import look_at
from ..domain.model import Inspection, ProviderHealth, Usage, UsageGroup, WriteDecision
from ..ports import ProviderFailure
from . import transfers
from .engine import DEFAULT_PATH, Operation, contract_versions
from .write import DEFAULT_TYPE, make_intent

PROBE_GENERATION = "0" * 32


def explain_write(
    op: Operation,
    key: str,
    *,
    size: int,
    direct: bool = False,
    content_type: str = DEFAULT_TYPE,
    tags: Mapping[str, str] | None = None,
    providers: Sequence[str] | None = None,
    labels: Mapping[str, str] | None = None,
) -> WriteDecision:
    """What a write would do now. Reserves nothing."""
    kind = "direct" if direct else "put"
    intent = make_intent(op, kind, key, size, content_type=content_type, tags=tags, providers=providers, labels=labels)
    op.authorize("write", key=key)

    def work(tx: Tx) -> WriteDecision:
        name = transfers.strategy_cursor(op.config)
        stored = repo.get_cursors(tx, [(op.namespace, name)]) if name else {}
        route = repo.get_route(tx, op.namespace, key)
        cursor = stored.get((op.namespace, name or ""))
        return transfers.make_plan(op, tx, intent, op.now(), route, cursor, frozenset())[0].decision

    return op.db.read(work)


def usage(op: Operation) -> Usage:
    op.authorize("maintain")
    now = op.now()

    def work(tx: Tx) -> Usage:
        rows = []
        for group, entry in sorted(op.snapshot.groups.items()):
            limited = transfers.used_by_limit(tx, [entry], now)
            maxima = {(limit.metric, limit.window): limit.max for limit in entry.limits}
            stored = repo.read_usage(tx, [group], [""])
            totals = {(metric, "none"): amounts for (_, metric, _), amounts in stored.items()}
            totals |= {(metric, window): amounts for (_, metric, window), amounts in limited.items()}
            for metric in ("bytes", "objects"):
                totals.setdefault((metric, "none"), (0, 0))
            for (metric, window), (reserved, committed) in sorted(totals.items()):
                external = entry.external_usage.get(metric, 0)
                maximum = maxima.get((metric, window))
                available = None if maximum is None else max(0, maximum - reserved - committed - external)
                rows.append(UsageGroup(group, metric, window, committed, reserved, external, maximum, available))
        objects, size = repo.live_totals(tx, op.namespace)
        pending = repo.pending_cleanup(tx, op.namespace, now)
        return Usage(
            groups=tuple(rows),
            logical_bytes=size,
            live_objects=objects,
            pending_cleanup_bytes=pending.bytes,
            policy_revision=op.config.policy_revision,
            measured_at=now,
            oldest_pending_at=pending.oldest,
        )

    return op.db.read(work)


def health(op: Operation, *, probe: bool = False) -> list[ProviderHealth]:
    """What this process saw. With `probe`, one HEAD for an object that does not exist is sent to every target."""
    op.authorize("maintain")
    now = op.now()
    suspended = op.db.read(lambda tx: transfers.suspensions(tx, op.snapshot.enabled)) if op.snapshot.enabled else {}
    board = op.engine.health
    report = []
    for entry in op.config.providers:
        if entry.mode == "disabled":
            report.append(ProviderHealth(entry.id, entry.mode, "closed", "closed", "closed"))
            continue
        reachable = None
        if probe:
            backend = op.backend(entry)
            key = f"{entry.managed_prefix}/g/{PROBE_GENERATION}"
            try:
                op.call(entry, "read", "head", lambda backend=backend, key=key: backend.head(key, None))  # type: ignore[misc]
                reachable = True
            except ProviderFailure:
                reachable = False
            op.record_sent(entry)
        throttled, until = board.throttled_until(entry.fp), suspended.get(entry.id, 0)
        read, write, delete = (board.state(entry.fp, kind, now) for kind in ("read", "write", "delete"))
        report.append(
            ProviderHealth(
                entry.id,
                entry.mode,
                read,
                write,
                delete,
                throttled_until=throttled if throttled > now else None,
                suspended_until=until if until > now else None,
                reachable=reachable,
            )
        )
    return report


def inspect(op: Operation) -> Inspection:
    op.authorize("maintain")
    contract, schema, catalog = contract_versions()
    applied = op.db.read(migrate.applied)
    name = (op.namespace, "meta:features")
    features = op.db.read(lambda tx: repo.get_cursors(tx, [name])).get(name, "")
    where = op.config.database
    path = None if where.keys() & {"url", "handle"} else where.get("path", DEFAULT_PATH)
    ephemeral = path not in (None, ":memory:") and look_at(path) == "ephemeral"
    return Inspection(
        contract_version=contract,
        schema_version=schema,
        catalog_version=catalog,
        dialect=op.db.dialect.name,
        migrations=tuple(sorted(applied)),
        features=tuple(filter(None, features.split(","))),
        policy_revision=op.config.policy_revision,
        clock_offset_ms=op.engine.clock_offset,
        pool=op.db.pool.stats(),
        warnings=("EPHEMERAL_STORAGE",) if ephemeral else (),
    )
