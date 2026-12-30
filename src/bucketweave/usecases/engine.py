"""The running client: snapshot of the configuration, catalog, clock, and the context of one operation."""

import os
import random
import secrets
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Any, Protocol, TypeVar

from .. import _contract
from ..catalog import migrate
from ..catalog import repository as repo
from ..catalog.database import Database, LentConnection, LentPool, OwnPool, Pool, Tx
from ..catalog.dialects import dialect_of_handle, make_dialect, server_connector, sqlite_connector
from ..catalog.filesystems import look_at
from ..domain import ids
from ..domain.cache import ByteCache
from ..domain.config import Config, Provider, parse_config
from ..domain.errors import BucketWeaveError, action_for, invalid_config
from ..domain.health import HealthBoard
from ..domain.meter import Meter
from ..domain.model import Event
from ..domain.states import retry_delay
from ..domain.windows import Work, amounts, charges, limits_document
from ..ports import INTERFACE_OF, AuthRequest, Driver, ProviderFailure, Stream

T = TypeVar("T")
CORE = ("0001_core",)
MIGRATION_OF: Mapping[str, str | None] = {
    "versions": "0002_versions",
    "replicas": "0003_replicas",
    "parts": "0004_parts",
    "jobs": "0005_jobs",
    "outbox": "0006_outbox",
    "audit": "0007_audit",
    "transforms": None,
}
"""The names of `meta:features` that this build applies, and the tables that each needs."""
DEFAULT_PATH = ".bucketweave/routes.sqlite3"
LEASE_MARGIN_MS = 30_000
LONGEST_MS = 2**42
"""139 years. A longer time given by a caller is cut to this, so that a column and a timer can hold what comes of it."""


@dataclass(frozen=True, slots=True)
class Active:
    """The features of a namespace, as one transaction found them: `"versions" in active`."""

    features: frozenset[str] = frozenset()
    versions: str = ""
    """`enabled` or `suspended` once versions were used."""

    def __contains__(self, feature: object) -> bool:
        return feature in self.features


def needed_features(config: Config) -> list[str]:
    """What the configuration itself turns on."""
    needed = []
    if config.copies > 1:
        needed += ["replicas", "jobs"] if config.allow_deferred else ["replicas"]
    if config.transforms is not None:
        needed.append("transforms")
    return needed


def new_id() -> str:
    return secrets.token_hex(16)


class CancelToken:
    """Tells a running operation to stop at its next step. Set from another thread."""

    def __init__(self) -> None:
        self._event = threading.Event()
        self._callbacks: list[Callable[[], object]] = []
        self._lock = threading.Lock()

    def cancel(self) -> None:
        with self._lock:
            self._event.set()
            callbacks, self._callbacks = self._callbacks, []
        for callback in callbacks:
            callback()

    def on_cancel(self, callback: Callable[[], object]) -> None:
        """Also called at once if it is cancelled already."""
        with self._lock:
            if not self._event.is_set():
                self._callbacks.append(callback)
                return
        callback()

    def forget(self, callback: Callable[[], object]) -> None:
        with self._lock:
            if callback in self._callbacks:
                self._callbacks.remove(callback)

    @property
    def cancelled(self) -> bool:
        return self._event.is_set()

    def wait(self, seconds: float) -> None:
        self._event.wait(seconds)


CANCEL: ContextVar[CancelToken | None] = ContextVar("bucketweave_cancel", default=None)


@dataclass(frozen=True)
class Snapshot:
    """One configuration. Every operation keeps the one it began with."""

    config: Config
    backends: Mapping[str, Any]

    def provider(self, provider_id: str, fp: str) -> Provider | None:
        """The enabled provider entry of a recorded target."""
        found = self.config.provider(provider_id)
        return found if found is not None and found.mode != "disabled" and found.fp == fp else None

    @property
    def enabled(self) -> list[Provider]:
        return [entry for entry in self.config.providers if entry.mode != "disabled"]

    @property
    def groups(self) -> dict[str, Provider]:
        return {entry.group: entry for entry in self.enabled}


def _drivers(config: Config) -> dict[str, Driver]:
    from .. import adapters

    return {**adapters.built_in(), **config.drivers}


def build_snapshot(config: Config, running: Snapshot | None = None) -> Snapshot:
    if config.transforms is not None:
        from ..adapters.crypto import StandardSuite

        StandardSuite().check(config.transforms.codec)
        folder = config.transforms.spool_dir
        if folder is not None and not os.path.isdir(folder):
            raise invalid_config("transforms.spool_dir", "is not a folder")
    drivers = _drivers(config)
    backends: dict[str, Any] = {}
    providers = []
    for entry in config.providers:
        if entry.mode == "disabled":
            providers.append(entry)
            continue
        old = running.config.provider(entry.id) if running else None
        same = old is not None and _reach(old) == _reach(entry)
        if running is not None and same and running.config.timeouts == config.timeouts and entry.id in running.backends:
            backend = running.backends[entry.id]
        else:
            backend = drivers[entry.driver].open(entry, config.timeouts)
        backends[entry.id] = backend
        missing = {name: False for name, interface in INTERFACE_OF.items() if not isinstance(backend, interface)}
        providers.append(replace(entry, capabilities={**entry.capabilities, **missing}) if missing else entry)
    return Snapshot(replace(config, providers=tuple(providers)), backends)


def _reach(entry: Provider) -> tuple[Any, ...]:
    """What a connected backend depends on."""
    capabilities = tuple(sorted((name, str(value)) for name, value in entry.capabilities.items()))
    return entry.fp, entry.path_style, entry.credentials, entry.ca_file, capabilities


class Engine:
    def __init__(self, raw_config: object) -> None:
        config = parse_config(raw_config)
        self.snapshot = build_snapshot(config)
        self.namespace = config.namespace
        self.health = HealthBoard()
        self.meter: Meter | None = None
        self.sleep: Callable[[float], None] = time.sleep
        self.checkpoint: Callable[[str], None] = lambda name: None
        """Called between the steps of a write or delete. Tests stop an operation here."""
        self._reload_lock = threading.Lock()
        self._retired: list[Any] = []
        self._closed = False
        self._offset = 0
        self._ready = False
        self._writable = True
        self.seen: frozenset[str] = frozenset()
        """Features known to be active. Another process may have added one; none is ever removed."""
        self.cache = ByteCache(config.cache.max_bytes, config.cache.max_object_bytes) if config.cache else None
        self.db = self._open_database(config)
        try:
            self._open()
        except BaseException:
            self.db.pool.close()
            raise

    # Opening

    def _open_database(self, config: Config) -> Database:
        where = config.database
        pool: Pool
        if "handle" in where:
            handle = where["handle"]
            name = where.get("dialect") or dialect_of_handle(handle)
            if name is None:
                raise invalid_config("database.dialect", "is required for this handle")
            if getattr(handle, "autocommit", None) is False and name == "sqlite":
                raise invalid_config("database.handle", "is a connection with autocommit=False, which is not supported")
            if not (callable(handle) or hasattr(handle, "cursor") or hasattr(handle, "getconn")):
                raise invalid_config("database.handle", "must be a connection, a pool or a function that returns one")
            dialect = make_dialect(name)
            pool = LentConnection(handle) if hasattr(handle, "cursor") else LentPool(handle)
        elif "url" in where:
            dialect = make_dialect("mysql" if where["url"].startswith("mysql:") else "postgres")
            pool = OwnPool(server_connector(dialect, where["url"]))
        else:
            dialect = make_dialect("sqlite")
            path = where.get("path", DEFAULT_PATH)
            if path != ":memory:" and look_at(path) == "refused":
                raise invalid_config("database.path", "is on a network file system, where locks do not hold")
            # Every connection to :memory: is a database of its own.
            pool = OwnPool(sqlite_connector(path), 1) if path == ":memory:" else OwnPool(sqlite_connector(path))
        return Database(dialect, pool, self.random, lambda seconds: self.sleep(seconds))

    def _open(self) -> None:
        self.measure_clock()
        mode = self.snapshot.config.migrations
        if mode == "auto":
            self.migrate()
            return
        try:
            self._validate()
        except BucketWeaveError as error:
            # With `manual` the client opens, so that the application can call migrate().
            if mode != "manual" or error.code != "SCHEMA":
                raise

    def _validate(self) -> None:
        self._writable = self.db.read(lambda tx: migrate.check(migrate.applied(tx), tx.dialect.name, CORE))
        self._register(self.snapshot)
        self._inform(self.snapshot)
        self._activate(needed_features(self.snapshot.config), create=self.snapshot.config.migrations == "auto")
        self.db.read(self.look)  # so that a denial is audited from the first call on
        self._ready = True

    def migrate(self, features: Sequence[str] = ()) -> None:
        unknown = set(features) - MIGRATION_OF.keys()
        if unknown:
            raise BucketWeaveError("INVALID_ARGUMENT", "features: must be " + ", ".join(MIGRATION_OF))
        wanted = [MIGRATION_OF[name] for name in (*needed_features(self.snapshot.config), *features)]
        migrate.migrate(self.db, (*CORE, *sorted({name for name in wanted if name})), self.now())
        self._validate()

    # Features

    def activate(self, *features: str) -> None:
        """Turn features on for this namespace, for good. For a call that needs them; never for a read."""
        self._activate(features, create=self.snapshot.config.migrations == "auto")

    def _activate(self, features: Sequence[str], create: bool) -> None:
        if self.seen.issuperset(features):
            return
        needed = sorted({name for name in map(MIGRATION_OF.__getitem__, features) if name})

        def add(tx: Tx) -> None:
            if (repo.SHARED, "meta:fence") in repo.get_cursors(tx, [(repo.SHARED, "meta:fence")]):
                raise BucketWeaveError("CATALOG_UNAVAILABLE", "writes are paused")
            listed = repo.lock_cursor(tx, self.namespace, "meta:features", self.now()) or ""
            names = sorted({*filter(None, listed.split(",")), *features})
            if ",".join(names) != listed:
                repo.set_cursor(tx, self.namespace, "meta:features", ",".join(names), self.now())

        def listed(tx: Tx) -> set[str]:
            return set(repo.get_cursors(tx, [self._features]).get(self._features, "").split(","))

        if not self.db.read(listed).issuperset(features):
            if not self._writable:
                raise BucketWeaveError("SCHEMA", "a newer version of the library must write to this database")
            if not create:
                self.db.read(lambda tx: migrate.check(migrate.applied(tx), tx.dialect.name, needed))
            migrate.migrate(self.db, needed, self.now(), add)
        self.seen |= set(features)

    @property
    def _features(self) -> tuple[str, str]:
        return self.namespace, "meta:features"

    def active(self, tx: Tx) -> Active:
        """The features that this transaction has to apply."""
        found: Active = tx.active or self.guard_writes(tx)
        return found

    def look(self, tx: Tx) -> Active:
        """The features, for a transaction that only reads."""
        if tx.active is None:
            names = [self._features, (self.namespace, "meta:versions")]
            tx.active = self._active_of(repo.get_cursors(tx, names))
        found: Active = tx.active
        return found

    def _active_of(self, found: Mapping[tuple[str, str], str]) -> Active:
        features = frozenset(filter(None, found.get(self._features, "").split(",")))
        self.seen |= features & MIGRATION_OF.keys()
        return Active(features, found.get((self.namespace, "meta:versions"), ""))

    def _register(self, snapshot: Snapshot) -> None:
        """Compare targets and limits with the recorded ones (SPEC section 5.4)."""
        config = snapshot.config
        targets = {(config.namespace, f"meta:target:{entry.id}"): entry.fp for entry in snapshot.enabled}
        groups = {
            (repo.SHARED, f"meta:group:{name}"): ids.sha256_hex(ids.canonical_json(limits_document(entry.limits)))
            for name, entry in snapshot.groups.items()
        }
        scopes = {(config.namespace, f"meta:scope:{entry.fp}"): entry.group for entry in snapshot.enabled}
        places = {
            (repo.SHARED, repo.PLACE + entry.fp): ids.place(entry.driver, entry.endpoint, entry.bucket)
            for entry in snapshot.enabled
        }
        wanted = targets | groups | scopes | places

        def compare(found: Mapping[tuple[str, str], str]) -> list[tuple[str, str]]:
            for key, value in targets.items():
                if found.get(key, value) != value:
                    raise BucketWeaveError("CONFIG_CONFLICT", f"{key[1].removeprefix('meta:target:')}: another target")
            for key, value in groups.items():
                if found.get(key, value) != value and not config.adopt_policy:
                    raise BucketWeaveError("POLICY_CONFLICT", f"billing group {key[1].removeprefix('meta:group:')}")
            return sorted(key for key, value in wanted.items() if found.get(key) != value)

        def record(tx: Tx) -> None:
            # One row at a time and in this order, as every engine does, or two that open at once wait for each other.
            found: dict[tuple[str, str], str] = {}
            for key in sorted(wanted):
                row = repo.get_cursors(tx, [key], lock=True)
                if not row and not repo.add_cursor(tx, *key, wanted[key], self.now()):
                    row = repo.get_cursors(tx, [key], lock=True)
                found |= row or {key: wanted[key]}
            self.guard_writes(tx)
            for namespace, name in compare(found):
                if (namespace, name) in scopes and (namespace, name) in found:
                    # What is stored there counts for the old group, and would be released from the new one.
                    fp = name.removeprefix("meta:scope:")
                    if repo.refers_to(tx, config.namespace, fp, self.look(tx).features):
                        raise BucketWeaveError("CONFIG_CONFLICT", "billing_group: the target holds objects of another")
                repo.set_cursor(tx, namespace, name, wanted[namespace, name], self.now())
            compare(repo.get_cursors(tx, sorted(wanted)))

        if compare(self.db.read(lambda tx: repo.get_cursors(tx, sorted(wanted)))):
            self.db.write(record)

    def _inform(self, snapshot: Snapshot) -> None:
        """A directory that is missing may only be created while nothing was stored in it."""
        for entry in snapshot.enabled:
            backend = snapshot.backends[entry.id]
            if hasattr(backend, "is_used"):
                backend.is_used = partial(self.db.read, partial(repo.is_used, target_fp=entry.fp))

    def reload(self, raw_config: object) -> None:
        config = parse_config(raw_config)
        with self._reload_lock:
            running = self.snapshot
            if config.namespace != running.config.namespace or config.database != running.config.database:
                raise BucketWeaveError("CONFIG_CONFLICT", "namespace and database cannot change while running")
            for entry in config.providers:
                old = running.config.provider(entry.id)
                if old is not None and "disabled" not in (old.mode, entry.mode) and old.fp != entry.fp:
                    raise BucketWeaveError("CONFIG_CONFLICT", f"{entry.id}: another target")
            snapshot = build_snapshot(config, running)
            if self._ready:
                self._register(snapshot)
                self._inform(snapshot)
                self._activate(needed_features(config), create=config.migrations == "auto")
            kept = {id(backend) for backend in snapshot.backends.values()}
            # Operations that are under way still use them.
            self._retired += [backend for backend in running.backends.values() if id(backend) not in kept]
            self.snapshot = snapshot
            if running.config.cache != config.cache:
                self.cache = ByteCache(config.cache.max_bytes, config.cache.max_object_bytes) if config.cache else None

    def close(self) -> None:
        """Waits for nothing. A connection in use is closed when its transaction is done."""
        self._closed = True
        self.db.pool.close()
        for backend in [*self._retired, *self.snapshot.backends.values()]:
            close = getattr(backend, "close", None)
            if close is not None:
                close()

    # Time and chance

    def now(self) -> int:
        """Milliseconds since the epoch, by the clock of the database server if there is one."""
        clock = self.snapshot.config.clock
        return clock() if clock else time.time_ns() // 1_000_000 + self._offset

    def tick(self) -> int:
        """Milliseconds for measuring durations."""
        clock = self.snapshot.config.clock
        return clock() if clock else time.monotonic_ns() // 1_000_000

    def random(self) -> float:
        return (self.snapshot.config.random or random.random)()

    @property
    def clock_offset(self) -> int:
        return self._offset

    def measure_clock(self) -> None:
        question = self.db.dialect.now_sql
        if question is None or self.snapshot.config.clock:
            return
        for _ in range(2):  # the first answer can include the time that connecting takes
            before = time.time_ns()
            there = int(self.db.read(lambda tx: tx.rows(question))[0][0])
            self._offset = there - (before + time.time_ns()) // 2_000_000

    # Operations

    def require_open(self) -> None:
        if self._closed:
            raise BucketWeaveError("CLOSED")

    @contextmanager
    def operation(
        self, *, timeout_ms: int | None = None, principal: Any = None, attributes: Mapping[str, Any] | None = None
    ) -> Iterator["Operation"]:
        self.require_open()
        if not self._ready:
            self._validate()
        op = Operation(self, timeout_ms, principal, attributes)
        try:
            yield op
        finally:
            op.deliver_events()

    def guard_writes(self, tx: Tx) -> Active:
        """Refuse to write where writes are paused, or where a feature applies that this build does not have.

        Asked after the locks of the transaction were taken, so that a feature or a pause that somebody waited for
        with the same locks is seen.
        """
        if not self._writable:
            raise BucketWeaveError("SCHEMA", "a newer version of the library must write to this database")
        names = [self._features, (self.namespace, "meta:versions"), (repo.SHARED, "meta:fence")]
        found = repo.get_cursors(tx, names)
        if (repo.SHARED, "meta:fence") in found:
            raise BucketWeaveError("CATALOG_UNAVAILABLE", "writes are paused")
        active = self._active_of(found)
        unknown = sorted(active.features - MIGRATION_OF.keys())
        if unknown:
            raise BucketWeaveError("UNSUPPORTED", f"feature {unknown[0]}")
        tx.active = active
        return active


@dataclass(slots=True)
class Sent:
    """Requests and bytes that went to a provider and are not yet settled in the catalog."""

    operations: Counter[str] = field(default_factory=Counter)
    ingress: int = 0
    egress: int = 0


class SentBody(Protocol):
    """The body of a request, which keeps the error of its source."""

    @property
    def error(self) -> BaseException | None: ...


class Operation:
    """One call of the public API: its deadline, cancellation, sent requests and events."""

    def __init__(
        self,
        engine: Engine,
        timeout_ms: int | None = None,
        principal: Any = None,
        attributes: Mapping[str, Any] | None = None,
    ) -> None:
        self.engine = engine
        self.snapshot = engine.snapshot
        self.config = engine.snapshot.config
        self.namespace = engine.namespace
        self.db = engine.db
        self.principal = principal
        self.attributes = attributes or {}
        self.owner = new_id()
        self.cancel = CANCEL.get()
        if timeout_ms is not None and (type(timeout_ms) is not int or timeout_ms < 1):
            raise BucketWeaveError("INVALID_ARGUMENT", "timeout_ms: must be an integer from 1")
        self.timeout_ms = min(timeout_ms or self.config.timeouts.operation_ms, LONGEST_MS)
        self.renew_deadline()
        self.trusted = False
        """Work that maintenance or a job does: whoever started it was asked, and nobody is there to ask now."""
        self.origin: str | None = None
        """`maintenance` or `import` for what nobody asked for at this moment; consumers of the outbox see it."""
        self.publishes: str | None = None
        """The type of the event of a publication, when it is not `object.created` or `object.replaced`."""
        self.heartbeat: Callable[[], None] = lambda: None
        """Called while a long copy is under way."""
        self.exhausted: Mapping[str, str] = {}
        """Provider id to the metric that had no room, from the last plan that found no target."""
        self._sent: dict[str, Sent] = {}
        self._events: list[Event] = []

    def renew_deadline(self) -> None:
        self.deadline = self.engine.tick() + self.timeout_ms

    def now(self) -> int:
        return self.engine.now()

    @property
    def cancelled(self) -> bool:
        return self.cancel is not None and self.cancel.cancelled

    def remaining(self) -> int:
        return max(0, self.deadline - self.engine.tick())

    @property
    def stopped(self) -> bool:
        return self.remaining() == 0 or self.cancelled

    def lease_until(self) -> int:
        return self.now() + self.remaining() + LEASE_MARGIN_MS

    def pause(self, ms: int) -> None:
        ms = min(ms, self.remaining())
        if ms <= 0:
            return
        if self.cancel is not None:
            self.cancel.wait(ms / 1000)
        else:
            self.engine.sleep(ms / 1000)

    def authorize(self, action: str, **what: Any) -> None:
        """Raises ACCESS_DENIED unless the authorizer says True."""
        authorizer = self.config.authorizer
        if authorizer is None or self.trusted:
            return
        self.require_principal()
        request = AuthRequest(self.principal, action, self.namespace, attributes=self.attributes, **what)
        native = None
        try:
            allowed = authorizer(request) is True
        except Exception as error:
            allowed, native = False, error
        if not allowed:
            self._record_denial(action, what.get("key"))
            raise BucketWeaveError("ACCESS_DENIED", native=native)

    def _record_denial(self, action: str, key: str | None) -> None:
        if "audit" in self.engine.seen:
            from .journal import record_alone

            with suppress(BucketWeaveError):
                record_alone(self, action=action, key=key, outcome="denied", code="ACCESS_DENIED")

    def require_principal(self) -> None:
        if self.config.authorizer is not None and self.principal is None:
            raise BucketWeaveError("ACCESS_DENIED")

    def backend(self, provider: Provider) -> Any:
        return self.snapshot.backends[provider.id]

    def call(
        self, provider: Provider, kind: str, operation: str, request: Callable[[], T], body: SentBody | None = None
    ) -> T:
        """Send one request. `kind` is the breaker: read, write or delete. Raises ProviderFailure.

        A failure of `body`, and one after the caller stopped, says nothing about the provider."""
        health = self.engine.health
        health.begin(provider.fp, kind, self.now())
        self.sent(provider).operations[operation] += 1
        started = self.engine.tick()
        failure: ProviderFailure | None = None
        try:
            result = request()
        except ProviderFailure as error:
            failure = error
        except Exception as error:
            failure = ProviderFailure("transient", native=error)
        duration = self.engine.tick() - started
        now = self.now()
        meter = self.engine.meter
        if meter is not None:
            meter.record(provider.id, operation, failure.failure_class if failure else "ok", duration, now)
        failed = failure is not None and failure.failure_class in ("connect", "transient")
        changed = None
        if (failed and self.stopped) or (failure is not None and body is not None and body.error is not None):
            health.unsaid(provider.fp, kind)
        else:
            changed = health.record(provider.fp, kind, failed, now)
            if operation == "put":
                health.time_write(provider.fp, now, duration, failure is None)
        if failure is not None and failure.failure_class == "throttled" and failure.retry_after_ms:
            health.throttle(provider.fp, now + failure.retry_after_ms)
        self.emit(
            "provider.attempt",
            outcome="failed" if failure else "ok",
            provider_id=provider.id,
            duration_ms=duration,
            code=action_for(failure.failure_class, status=failure.status, upstream_code=failure.upstream_code).code
            if failure
            else None,
        )
        if changed:
            self.emit(f"provider.{changed}", outcome=kind, provider_id=provider.id)
        if failure is not None:
            raise failure
        return result

    def sent(self, provider: Provider) -> Sent:
        """What went to this provider and is not yet settled."""
        return self._sent.setdefault(provider.fp, Sent())

    def settled(self, *providers: Provider) -> None:
        """The catalog has what went to these."""
        for provider in providers:
            self._sent.pop(provider.fp, None)

    def all_settled(self) -> None:
        self._sent.clear()

    def call_again(
        self,
        provider: Provider,
        kind: str,
        operation: str,
        request: Callable[[], T],
        attempts: int,
        classes: tuple[str, ...] = ("connect", "transient", "throttled"),
    ) -> T:
        """`call`, repeated after failures of these classes while attempts and time are left."""
        tries = 0
        while True:
            tries += 1
            try:
                return self.call(provider, kind, operation, request)
            except ProviderFailure as error:
                failure = error
            wait = failure.retry_after_ms or 0
            if failure.failure_class not in classes or tries >= attempts or self.stopped or wait > self.remaining():
                raise failure
            self.pause(retry_delay(tries - 1, self.engine.random(), wait))

    def record_sent(self, provider: Provider) -> None:
        """Count requests outside of a transfer. Costs one statement per limited metric, and nothing without limits."""
        sent = self.sent(provider)
        self.settled(provider)
        used = amounts(Work(0, 0, sent.operations, sent.ingress, sent.egress), provider.operations)
        now = self.now()
        rows = charges(provider.group, used, provider.limits, now)
        if not rows:
            return
        used_up = {(row.scope, row.metric, row.window): row.amount for row in rows}
        try:
            self.db.write(lambda tx: repo.count_requests(tx, used_up, now))
        except BucketWeaveError:
            # The answer of the provider is worth more to the caller than the estimate.
            return

    def record_all_sent(self) -> None:
        for fp in list(self._sent):
            provider = next((entry for entry in self.snapshot.enabled if entry.fp == fp), None)
            if provider is not None and self._sent[fp] != Sent():
                self.record_sent(provider)

    # Events

    def emit(self, event_type: str, *, outcome: str, key: str | None = None, **fields: Any) -> None:
        if self.config.on_event is None:
            return
        self._events.append(
            Event(
                id=new_id(),
                type=event_type,
                at=self.now(),
                namespace=self.namespace,
                outcome=outcome,
                key_hash=ids.key_hash(self.namespace, key) if key is not None else None,
                key=key if self.config.log_keys else None,
                **fields,
            )
        )

    def deliver_events(self) -> None:
        """After the outcome is decided, so that a slow or failing callback cannot change it."""
        callback = self.config.on_event
        events, self._events = self._events, []
        for event in events:
            try:
                assert callback is not None
                callback(event)
            except Exception:  # noqa: S112 - the callback's own problem
                continue


def read_chunk(stream: Stream, size: int) -> bytes:
    """Whatever a backend's stream raises is a broken connection to us."""
    try:
        return stream.read(size)
    except ProviderFailure:
        raise
    except Exception as error:
        failure = ProviderFailure("transient", native=error)
    raise failure


def failure_error(
    failure: ProviderFailure,
    *,
    provider_id: str | None = None,
    operation_id: str | None = None,
    code: str | None = None,
    detail: str | None = None,
) -> BucketWeaveError:
    """The public error for a provider's answer."""
    action = action_for(failure.failure_class, status=failure.status, upstream_code=failure.upstream_code)
    return BucketWeaveError(
        code or action.code,
        detail,
        cause=failure.failure_class,
        retry_after_ms=failure.retry_after_ms,
        operation_id=operation_id,
        provider_id=provider_id,
        native=failure.native(),
    )


def contract_versions() -> tuple[int, int, str]:
    return _contract.CONTRACT_VERSION, _contract.SCHEMA_VERSION, _contract.providers()["catalogVersion"]
