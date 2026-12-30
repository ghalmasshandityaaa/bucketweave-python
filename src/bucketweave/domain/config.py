"""Configuration: what the caller writes (the TypedDicts) and the validated form (the dataclasses). SPEC section 3."""

import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any, Literal, NotRequired, TypedDict

from .. import _contract
from . import ids
from .errors import BucketWeaveError, invalid_config
from .ids import canonical_json, sha256_hex
from .windows import METRICS, OCCUPANCY, Limit, is_window, limits_document

Mode = Literal["active", "read-only", "cordoned", "disabled"]
STRATEGIES = (
    "priority",
    "round-robin",
    "weighted",
    "spread",
    "most-remaining",
    "least-active",
    "latency",
    "cost",
    "free-first",
    "rendezvous",
    "adaptive",
)
MAX_INT = 2**63 - 1
MAX_TOTAL = 2**62
"""Of a limit and of what is counted for it: two of them still fit into a column."""


class CredentialsConfig(TypedDict):
    access_key_id: str
    secret_access_key: str
    session_token: NotRequired[str]
    expires_at: NotRequired[int]
    """Milliseconds since the Unix epoch."""


class LimitConfig(TypedDict):
    metric: str
    window: str
    max: int
    warn_percent: NotRequired[int]


class CostsConfig(TypedDict, total=False):
    """Nano-USD."""

    storage_gb_month: int
    per_put: int
    per_copy: int
    per_head: int
    egress_gb: int
    horizon_months: int


class TlsConfig(TypedDict):
    ca_file: str


class RuleMatch(TypedDict, total=False):
    key_prefix: str
    min_size: int
    max_size: int
    content_type: str
    tags: Mapping[str, str]
    operation: str


class RuleRequire(TypedDict, total=False):
    providers: Sequence[str]
    labels: Mapping[str, str]


class RuleConfig(TypedDict):
    match: NotRequired[RuleMatch]
    require: RuleRequire


class ProviderConfig(TypedDict):
    id: str
    preset: NotRequired[str]
    driver: NotRequired[str]
    endpoint: NotRequired[str]
    region: NotRequired[str]
    account_id: NotRequired[str]
    bucket: NotRequired[str]
    credentials: NotRequired[CredentialsConfig | Callable[[], CredentialsConfig]]
    managed_prefix: NotRequired[str]
    path_style: NotRequired[bool]
    mode: NotRequired[Mode]
    priority: NotRequired[int]
    weight: NotRequired[int]
    billing_group: NotRequired[str]
    domain: NotRequired[str]
    limits: NotRequired[Sequence[LimitConfig]]
    external_usage: NotRequired[Mapping[str, int]]
    max_object_bytes: NotRequired[int]
    max_put_bytes: NotRequired[int]
    capabilities: NotRequired[Mapping[str, bool]]
    labels: NotRequired[Mapping[str, str]]
    costs: NotRequired[CostsConfig]
    allow_insecure: NotRequired[bool]
    tls: NotRequired[TlsConfig]


class DatabaseConfig(TypedDict, total=False):
    """One of `path` (SQLite), `url` (Postgres or MySQL) and `handle` (yours; never closed by the library)."""

    path: str
    url: str
    handle: Any
    dialect: Literal["sqlite", "postgres", "mysql"]


class RetryConfig(TypedDict, total=False):
    write_attempts: int
    write_attempts_per_target: int
    read_attempts: int


class TimeoutsConfig(TypedDict, total=False):
    operation_ms: int
    attempt_idle_ms: int
    connect_ms: int


class TransformsConfig(TypedDict):
    """Encryption of every new object, and what is needed to read the encrypted ones."""

    keys: Any
    """A `LocalKeys`, or your own object with `wrap` and `unwrap`, for example in front of a KMS."""
    codec: NotRequired[Literal["none", "zstd"]]
    chunk_bytes: NotRequired[int]
    spool_dir: NotRequired[str]
    """Where zstd keeps the encrypted object until its size is known. The temporary folder of the system by default."""
    max_spool_bytes: NotRequired[int]
    """Larger encrypted objects are refused. 1 GiB by default."""


class CacheConfig(TypedDict):
    max_bytes: int
    max_object_bytes: NotRequired[int]
    """Larger objects and ranges are not kept. An eighth of `max_bytes` by default."""


class ClientConfig(TypedDict):
    namespace: str
    providers: Sequence[ProviderConfig]
    strategy: NotRequired[str | Callable[..., Sequence[str]]]
    pool: NotRequired[str]
    overwrite: NotRequired[Literal["pinned", "relocate"]]
    copies: NotRequired[int]
    min_writes: NotRequired[int]
    allow_deferred: NotRequired[bool]
    rules: NotRequired[Sequence[RuleConfig]]
    quota_mode: NotRequired[Literal["conservative", "strict"]]
    policy_revision: NotRequired[str]
    database: NotRequired[DatabaseConfig]
    migrations: NotRequired[Literal["auto", "validate", "manual"]]
    retry: NotRequired[RetryConfig]
    timeouts: NotRequired[TimeoutsConfig]
    ticket_ttl: NotRequired[int]
    """Seconds."""
    max_ttl: NotRequired[int]
    """Seconds."""
    authorizer: NotRequired[Callable[..., bool]]
    content_policy: NotRequired[Callable[..., bool]]
    on_event: NotRequired[Callable[..., object]]
    log_keys: NotRequired[bool]
    clock: NotRequired[Callable[[], int]]
    random: NotRequired[Callable[[], float]]
    adopt_policy: NotRequired[bool]
    allow_ephemeral: NotRequired[bool]
    transforms: NotRequired[TransformsConfig]
    cache: NotRequired[CacheConfig]
    drivers: NotRequired[Mapping[str, Any]]


@dataclass(frozen=True, slots=True)
class Credentials:
    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)
    session_token: str | None = field(default=None, repr=False)
    expires_at: int | None = None


CredentialsSource = Credentials | Callable[[], Mapping[str, Any]]


@dataclass(frozen=True, slots=True)
class Rule:
    key_prefix: str | None = None
    min_size: int | None = None
    max_size: int | None = None
    content_type: str | None = None
    tags: Mapping[str, str] | None = None
    operation: str | None = None
    providers: tuple[str, ...] | None = None
    labels: Mapping[str, str] | None = None


@dataclass(frozen=True, slots=True)
class Provider:
    """One entry after its preset is applied. A disabled entry has only `id`, `mode` and its place in the order."""

    id: str
    mode: Mode
    priority: int
    ordinal: int
    preset: str | None = None
    driver: str = ""
    endpoint: str = ""
    region: str = ""
    bucket: str = ""
    managed_prefix: str = "bw1"
    fp: str = ""
    path_style: bool = True
    weight: int = 1
    group: str = ""
    domain: str = ""
    limits: tuple[Limit, ...] = ()
    external_usage: Mapping[str, int] = field(default_factory=dict)
    max_object_bytes: int | None = None
    max_put_bytes: int | None = None
    max_presign_seconds: int | None = None
    capabilities: Mapping[str, bool | str] = field(default_factory=dict)
    operations: Mapping[str, str | None] = field(default_factory=dict)
    labels: Mapping[str, str] = field(default_factory=dict)
    costs: Mapping[str, int] = field(default_factory=dict)
    credentials: CredentialsSource | None = field(default=None, repr=False)
    ca_file: str | None = None

    def can(self, capability: str) -> bool:
        return self.capabilities.get(capability) is True


@dataclass(frozen=True, slots=True)
class Timeouts:
    operation_ms: int
    attempt_idle_ms: int
    connect_ms: int


@dataclass(frozen=True, slots=True)
class Retry:
    write_attempts: int
    write_attempts_per_target: int
    read_attempts: int


@dataclass(frozen=True, slots=True)
class Transforms:
    keys: Any = field(repr=False)
    codec: str
    chunk: int
    spool_dir: str | None = None
    max_spool_bytes: int = 1 << 30


@dataclass(frozen=True, slots=True)
class Cache:
    max_bytes: int
    max_object_bytes: int


@dataclass(frozen=True, slots=True)
class Config:
    namespace: str
    providers: tuple[Provider, ...]
    strategy: str
    custom_strategy: Callable[..., Sequence[str]] | None
    pool: str
    overwrite: str
    copies: int
    min_writes: int
    allow_deferred: bool
    rules: tuple[Rule, ...]
    quota_mode: str
    policy_revision: str
    database: Mapping[str, Any] = field(repr=False)
    migrations: str
    retry: Retry
    timeouts: Timeouts
    ticket_ttl: int
    max_ttl: int
    authorizer: Callable[..., bool] | None
    content_policy: Callable[..., bool] | None
    on_event: Callable[..., object] | None
    log_keys: bool
    clock: Callable[[], int] | None
    random: Callable[[], float] | None
    adopt_policy: bool
    drivers: Mapping[str, Any]
    transforms: Transforms | None
    cache: Cache | None

    def provider(self, provider_id: str) -> Provider | None:
        return next((entry for entry in self.providers if entry.id == provider_id), None)


class _Fields:
    """Takes the fields of one mapping, and refuses what is left over."""

    def __init__(self, raw: object, path: str) -> None:
        if not isinstance(raw, Mapping):
            raise invalid_config(path or "config", "must be a mapping")
        self.raw = dict(raw)
        self.path = path

    def at(self, name: str) -> str:
        return f"{self.path}.{name}" if self.path else name

    def fail(self, name: str, problem: str) -> BucketWeaveError:
        return invalid_config(self.at(name), problem)

    def take(self, name: str, kind: type | tuple[type, ...], what: str, default: Any = ...) -> Any:
        if name not in self.raw:
            if default is ...:
                raise self.fail(name, "is required")
            return default
        value = self.raw.pop(name)
        if not isinstance(value, kind) or (isinstance(value, bool) and kind is int):
            raise self.fail(name, f"must be {what}")
        return value

    def text(self, name: str, default: Any = ...) -> Any:
        given = name in self.raw
        value = self.take(name, str, "a string", default)
        if given and value == "" and name in _NEVER_EMPTY:
            raise self.fail(name, "must not be empty")
        return value

    def identifier(self, name: str, default: Any = ...) -> str:
        value: str = self.take(name, str, "a string", default)
        if ids.IDENTIFIER.fullmatch(value) is None:
            raise self.fail(name, "must match ^[a-z0-9][a-z0-9_-]{0,62}$")
        return value

    def integer(self, name: str, default: Any = ..., low: int = 0, high: int = MAX_INT) -> Any:
        value = self.take(name, int, "an integer", default)
        if value is not default and not low <= value <= high:
            raise self.fail(name, f"must be {low} to {high}" if high < MAX_INT else f"must be at least {low}")
        return value

    def flag(self, name: str, default: bool = False) -> bool:
        value: bool = self.take(name, bool, "true or false", default)
        return value

    def choice(self, name: str, options: Sequence[str], default: str) -> str:
        value: str = self.take(name, str, "a string", default)
        if value not in options:
            raise self.fail(name, "must be one of " + ", ".join(options))
        return value

    def function(self, name: str) -> Any:
        value = self.raw.pop(name, None)
        if value is not None and not callable(value):
            raise self.fail(name, "must be callable")
        return value

    def texts(self, name: str) -> dict[str, str]:
        value = self.take(name, Mapping, "a mapping of strings", {})
        if not all(isinstance(key, str) and isinstance(item, str) for key, item in value.items()):
            raise self.fail(name, "must be a mapping of strings")
        return dict(value)

    def items(self, name: str, default: Any = ...) -> Any:
        return self.take(name, (list, tuple), "a list", default)

    def done(self) -> None:
        if self.raw:
            raise self.fail(str(min(self.raw, key=str)), "is unknown")


BUILT_IN: Mapping[str, Mapping[str, bool]] = {
    "fs": dict.fromkeys(("put", "get", "head", "delete", "list", "copy", "copyIfMatch"), True),
    # `presignPut` is missing: a shared access signature cannot bind the length of an upload.
    "azblob": dict.fromkeys(("put", "get", "head", "delete", "list", "copy", "copyIfMatch", "presignGet"), True),
    "gcs": dict.fromkeys(
        (
            *("put", "get", "head", "delete", "list", "copy", "copyIfMatch", "presignGet", "presignPut"),
            *("versioning", "lifecycle", "cors"),
        ),
        # `signedHeadersEnforced` is missing. Nothing says that Google refuses an x-goog-* header that was not signed,
        # and with x-goog-copy-source the holder of a ticket could copy any object that the key can read.
        True,
    ),
}
"""Capabilities of the drivers that have no preset in the contract. What is not named here counts as missing."""
_LARGEST_PUT = {"azblob": 5000 * 2**20, "gcs": 5 * 2**40}
_NEVER_EMPTY = ("bucket", "endpoint", "region", "account_id", "ca_file", "path", "url", "spool_dir")
_COSTS = {
    "storage_gb_month": "storageGbMonth",
    "per_put": "perPut",
    "per_copy": "perCopy",
    "per_head": "perHead",
    "egress_gb": "egressGb",
    "horizon_months": "horizonMonths",
}


def parse_credentials(raw: object, path: str) -> Credentials:
    fields = _Fields(raw, path)
    parsed = Credentials(
        fields.take("access_key_id", str, "a string"),
        fields.take("secret_access_key", str, "a string"),
        fields.take("session_token", str, "a string", None),
        fields.integer("expires_at", None),
    )
    fields.done()
    if not parsed.access_key_id or not parsed.secret_access_key or parsed.session_token == "":
        raise invalid_config(path, "must not have empty fields")
    return parsed


def parse_limits(raw: Sequence[object], path: str) -> tuple[Limit, ...]:
    limits: dict[tuple[str, str], Limit] = {}
    for index, entry in enumerate(raw):
        fields = _Fields(entry, f"{path}[{index}]")
        metric = fields.choice("metric", METRICS, "")
        window = fields.take("window", str, "a string")
        if not is_window(window):
            raise fields.fail("window", "must be none, month, day, cycle:1 to 28 or rolling:1 to 90")
        if metric in OCCUPANCY and window != "none":
            raise fields.fail("window", "must be none for bytes and objects")
        limit = Limit(
            metric, window, fields.integer("max", high=MAX_TOTAL), fields.integer("warn_percent", None, 1, 100)
        )
        fields.done()
        if (metric, window) in limits:
            raise invalid_config(f"{path}[{index}]", "repeats a metric and window")
        limits[metric, window] = limit
    return tuple(limits.values())


def _parse_rule(raw: object, path: str) -> Rule:
    fields = _Fields(raw, path)
    match = _Fields(fields.raw.pop("match", {}), f"{path}.match")
    require = _Fields(fields.raw.pop("require", None), f"{path}.require")
    fields.done()
    providers = require.items("providers", None)
    if providers is not None and not all(isinstance(entry, str) for entry in providers):
        raise require.fail("providers", "must be a list of ids")
    rule = Rule(
        key_prefix=match.text("key_prefix", None),
        min_size=match.integer("min_size", None),
        max_size=match.integer("max_size", None),
        content_type=match.text("content_type", None),
        tags=match.texts("tags") or None,
        operation=match.text("operation", None),
        providers=None if providers is None else tuple(providers),
        labels=require.texts("labels") or None,
    )
    match.done()
    require.done()
    return rule


def _parse_provider(raw: object, ordinal: int, drivers: Mapping[str, Any]) -> Provider:
    fields = _Fields(raw, f"providers[{ordinal}]")
    provider_id = fields.identifier("id")
    mode: Mode = fields.choice("mode", ("active", "read-only", "cordoned", "disabled"), "active")  # type: ignore[assignment]
    if mode == "disabled":
        priority = fields.raw.get("priority")
        return Provider(provider_id, mode, priority if type(priority) is int else ordinal, ordinal)

    preset_id = fields.take("preset", str, "a string", None)
    driver = fields.identifier("driver", "s3")
    if preset_id is None and "driver" not in raw:  # type: ignore[operator]
        raise fields.fail("preset", "is required unless driver is given")
    if preset_id is not None and preset_id not in _contract.presets():
        raise fields.fail("preset", "is unknown")
    preset = _contract.presets()[preset_id or "s3-compatible"] if driver == "s3" or preset_id else None
    if preset is not None and preset_id is not None:
        if "driver" in raw and driver != preset["driver"]:  # type: ignore[operator]
            raise fields.fail("driver", "does not fit the preset")
        driver = preset["driver"]
    built_in = driver in BUILT_IN and driver not in drivers
    if driver != "s3" and driver not in drivers and not built_in:
        raise fields.fail("driver", "is unknown")
    web = driver == "s3" or (built_in and driver != "fs")

    region_rule = preset["region"] if preset else {"rule": "default", "default": ""}
    region = fields.text("region", region_rule["default"])
    if region is None:
        raise fields.fail("region", "is required")
    if region_rule["rule"] == "fixed" and region != region_rule["default"]:
        raise fields.fail("region", "is fixed for this preset")
    if preset and preset["allowedRegions"] and region not in preset["allowedRegions"]:
        raise fields.fail("region", "must be one of " + ", ".join(preset["allowedRegions"]))
    account = fields.text("account_id", None)
    endpoint = fields.text("endpoint", None)
    if endpoint is None:
        template = preset["endpoint"] if preset else None
        if template is None:
            if driver == "s3" or built_in:
                raise fields.fail("endpoint", "is required")
            template = f"{driver}://local"
        for name, value in (("account_id", account), ("region", region)):
            placeholder = "{accountId}" if name == "account_id" else "{region}"
            if placeholder in template and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]*", value or "") is None:
                raise fields.fail(name, "is required and must be letters, digits and hyphens")
            template = template.replace(placeholder, value or "")
        endpoint = template
    endpoint = ids.normalize_endpoint(endpoint, fields.at("endpoint"))
    insecure = fields.flag("allow_insecure")
    if web and not endpoint.startswith(("https://", "http://")):
        raise fields.fail("endpoint", "must be an https URL")
    if built_in and driver == "fs" and re.fullmatch(r"file://(/(?!\.{1,2}(/|$))[^/]+)+", endpoint) is None:
        raise fields.fail("endpoint", "must be file:// and an absolute directory")
    if endpoint.startswith("http://") and not insecure:
        raise fields.fail("endpoint", "uses http, which needs allow_insecure")

    bucket = fields.text("bucket", ... if web else "")
    if built_in and driver == "fs" and bucket:
        raise fields.fail("bucket", "is not used by this driver")
    if bucket and not ids.is_bucket(bucket):
        raise fields.fail("bucket", "must be 1 to 255 bytes without spaces, control characters and /, and not . or ..")
    prefix = fields.take("managed_prefix", str, "a string", "bw1")
    if not ids.is_managed_prefix(prefix):
        raise fields.fail("managed_prefix", "must be a plain relative path of letters, digits and . _ - /")

    credentials: CredentialsSource | None = fields.raw.pop("credentials", None)
    if credentials is None:
        if web:
            raise fields.fail("credentials", "is required")
    elif built_in and driver == "fs":
        raise fields.fail("credentials", "is not used by this driver")
    elif not callable(credentials):
        credentials = parse_credentials(credentials, fields.at("credentials"))

    names: list[str] = _contract.providers()["capabilityNames"]
    declared = {name: entry["value"] for name, entry in preset["capabilities"].items()} if preset else {}
    if driver in drivers:
        declared = dict(drivers[driver].capabilities)
    elif built_in:
        declared = dict(BUILT_IN[driver])
    overrides = fields.take("capabilities", Mapping, "a mapping of capability to true or false", {})
    for name, value in overrides.items():
        if name not in names or value not in (True, False, "unverified"):
            raise fields.fail(f"capabilities.{name}", "must be a known capability with true, false or 'unverified'")
    capabilities = {name: overrides.get(name, declared.get(name, "unverified")) for name in names}

    external = dict(fields.take("external_usage", Mapping, "a mapping of metric to integer", {}))
    for metric, amount in external.items():
        if metric not in METRICS or type(amount) is not int or not 0 <= amount <= MAX_TOTAL:
            raise fields.fail(f"external_usage.{metric}", "must be a known metric with an integer from 0 to 2**62")
    costs = _Fields(fields.raw.pop("costs", {}), fields.at("costs"))
    prices = {
        _COSTS[name]: costs.integer(name, low=int(name == "horizon_months")) for name in _COSTS if name in costs.raw
    }
    costs.done()
    tls = fields.raw.pop("tls", None)
    ca_file = None
    if tls is not None:
        tls_fields = _Fields(tls, fields.at("tls"))
        ca_file = tls_fields.text("ca_file")
        tls_fields.done()

    def preset_number(name: str) -> int | None:
        value = preset[name] if preset else None
        return None if value is None else int(value)

    raw_limits = fields.items("limits", None)
    if raw_limits is None:
        raw_limits = [
            {"metric": entry["metric"], "window": entry["window"], "max": int(entry["max"])}
            for entry in (preset["limits"] if preset else [])
        ]
    parsed = Provider(
        id=provider_id,
        mode=mode,
        priority=fields.integer("priority", ordinal, -MAX_INT),
        ordinal=ordinal,
        preset=preset_id,
        driver=driver,
        endpoint=endpoint,
        region=region,
        bucket=bucket,
        managed_prefix=prefix,
        fp=ids.fingerprint(driver, endpoint, region, bucket, prefix),
        path_style=fields.flag("path_style", preset["pathStyle"] if preset else True),
        weight=fields.integer("weight", 1, 1, 100),
        group=fields.identifier("billing_group", provider_id),
        domain=fields.identifier("domain", provider_id),
        limits=parse_limits(raw_limits, fields.at("limits")),
        external_usage=external,
        max_object_bytes=fields.integer("max_object_bytes", preset_number("maxObjectBytes"), high=MAX_TOTAL),
        max_put_bytes=fields.integer(
            "max_put_bytes", _LARGEST_PUT.get(driver) if built_in else preset_number("maxPutBytes"), high=MAX_TOTAL
        ),
        max_presign_seconds=604_800 if built_in else preset_number("maxPresignSeconds"),
        capabilities=capabilities,
        operations=dict(preset["operations"]) if preset else {},
        labels=fields.texts("labels"),
        costs=prices,
        credentials=credentials,
        ca_file=ca_file,
    )
    fields.done()
    return parsed


def _check_together(providers: Sequence[Provider]) -> None:
    seen: set[str] = set()
    groups: dict[str, Provider] = {}
    enabled: list[Provider] = []
    for entry in providers:
        path = f"providers[{entry.ordinal}]"
        if entry.id in seen:
            raise invalid_config(f"{path}.id", "is used twice")
        seen.add(entry.id)
        if entry.mode == "disabled":
            continue
        for other in enabled:
            if (entry.driver, entry.endpoint, entry.bucket) == (other.driver, other.endpoint, other.bucket) and (
                entry.fp == other.fp or ids.prefixes_overlap(entry.managed_prefix, other.managed_prefix)
            ):
                raise invalid_config(f"{path}.managed_prefix", f"overlaps with providers[{other.ordinal}]")
        enabled.append(entry)
        first = groups.setdefault(entry.group, entry)
        if limits_document(first.limits) != limits_document(entry.limits):
            raise invalid_config(f"{path}.limits", f"differs from providers[{first.ordinal}] of the same billing group")
        if first.external_usage != entry.external_usage:
            raise invalid_config(
                f"{path}.external_usage", f"differs from providers[{first.ordinal}] of the same billing group"
            )


def _parse_transforms(raw: object) -> Transforms:
    fields = _Fields(raw, "transforms")
    bounds = _contract.providers()["defaults"]["transform"]
    keys = fields.raw.pop("keys", None)
    if not callable(getattr(keys, "wrap", None)) or not callable(getattr(keys, "unwrap", None)):
        raise fields.fail("keys", "is required and must have wrap and unwrap")
    codec = fields.choice("codec", ("none", "zstd"), bounds["codec"])
    chunk = fields.integer("chunk_bytes", bounds["chunkBytes"], bounds["minChunkBytes"], bounds["maxChunkBytes"])
    folder = fields.text("spool_dir", None)
    most = fields.integer("max_spool_bytes", bounds["maxSpoolBytes"], 1)
    fields.done()
    return Transforms(keys, codec, chunk, folder, most)


def _parse_cache(raw: object) -> Cache:
    fields = _Fields(raw, "cache")
    most = fields.integer("max_bytes", low=1)
    parsed = Cache(most, fields.integer("max_object_bytes", most // 8, 0, most))
    fields.done()
    return parsed


def parse_config(raw: object) -> Config:
    fields = _Fields(raw, "")
    defaults = _contract.providers()["defaults"]
    namespace = fields.take("namespace", str, "a string")
    if ids.NAMESPACE.fullmatch(namespace) is None:
        raise fields.fail("namespace", "must match ^[a-z0-9][a-z0-9._-]{0,62}$")
    drivers = dict(fields.take("drivers", Mapping, "a mapping of name to Driver", {}))
    entries = fields.items("providers")
    if not entries:
        raise fields.fail("providers", "must not be empty")
    providers = tuple(_parse_provider(entry, ordinal, drivers) for ordinal, entry in enumerate(entries))
    _check_together(providers)

    strategy = fields.raw.pop("strategy", "priority")
    custom = strategy if callable(strategy) else None
    if custom is None and strategy not in STRATEGIES:
        raise fields.fail("strategy", "must be callable or one of " + ", ".join(STRATEGIES))
    copies = fields.integer("copies", 1, 1, 5)
    min_writes = fields.integer("min_writes", 1, 1, copies)
    if len({entry.domain for entry in providers if entry.mode == "active"}) < copies and copies > 1:
        raise fields.fail("copies", "needs as many domains among the active providers")

    database = _Fields(fields.raw.pop("database", {}), "database")
    where = {name: database.raw.pop(name) for name in ("path", "url", "handle") if name in database.raw}
    dialect = (
        database.choice("dialect", ("sqlite", "postgres", "mysql"), "sqlite") if "dialect" in database.raw else None
    )
    database.done()
    if len(where) > 1:
        raise invalid_config("database", "takes one of path, url and handle")
    for name in ("path", "url"):
        if name in where and (not isinstance(where[name], str) or not where[name]):
            raise invalid_config(f"database.{name}", "must be a string and not empty")
    if where.get("path") == ":memory:" and not fields.flag("allow_ephemeral"):
        raise invalid_config("database.path", "is kept in memory only, which needs allow_ephemeral")
    fields.raw.pop("allow_ephemeral", None)
    if "url" in where and not re.match(r"(postgres|postgresql|mysql)://", where["url"]):
        raise invalid_config("database.url", "must begin with postgres:// or mysql://")

    timeouts = _Fields(fields.raw.pop("timeouts", {}), "timeouts")
    times = defaults["timeouts"]
    retry = _Fields(fields.raw.pop("retry", {}), "retry")
    tries = defaults["retry"]
    revision = fields.take("policy_revision", str, "a string", None)
    if revision is not None and re.fullmatch(r"[\x20-\x7e]{1,128}", revision) is None:
        raise fields.fail("policy_revision", "must be 1 to 128 printable ASCII characters")
    rules = tuple(_parse_rule(entry, f"rules[{index}]") for index, entry in enumerate(fields.items("rules", ())))
    parsed = Config(
        namespace=namespace,
        providers=providers,
        strategy="custom" if custom else str(strategy),
        custom_strategy=custom,
        pool=fields.identifier("pool", "default"),
        overwrite=fields.choice("overwrite", ("pinned", "relocate"), "pinned"),
        copies=copies,
        min_writes=min_writes,
        allow_deferred=fields.flag("allow_deferred"),
        rules=rules,
        quota_mode=fields.choice("quota_mode", ("conservative", "strict"), "conservative"),
        policy_revision=revision or "",
        database={**where, **({"dialect": dialect} if dialect else {})},
        migrations=fields.choice("migrations", ("auto", "validate", "manual"), "auto"),
        retry=Retry(
            retry.integer("write_attempts", tries["writeAttempts"], 1, 10),
            retry.integer("write_attempts_per_target", tries["writeAttemptsPerTarget"], 1, 10),
            retry.integer("read_attempts", tries["readAttempts"], 1, 10),
        ),
        timeouts=Timeouts(
            timeouts.integer("operation_ms", times["operationMs"], 1),
            timeouts.integer("attempt_idle_ms", times["attemptIdleMs"], 1),
            timeouts.integer("connect_ms", times["connectMs"], 1),
        ),
        ticket_ttl=fields.integer("ticket_ttl", defaults["ttl"]["ticketSeconds"], 1),
        max_ttl=fields.integer("max_ttl", defaults["ttl"]["maxSeconds"], 1, defaults["ttl"]["maxSeconds"]),
        authorizer=fields.function("authorizer"),
        content_policy=fields.function("content_policy"),
        on_event=fields.function("on_event"),
        log_keys=fields.flag("log_keys"),
        clock=fields.function("clock"),
        random=fields.function("random"),
        adopt_policy=fields.flag("adopt_policy"),
        drivers=drivers,
        transforms=_parse_transforms(fields.raw.pop("transforms")) if "transforms" in fields.raw else None,
        cache=_parse_cache(fields.raw.pop("cache")) if "cache" in fields.raw else None,
    )
    timeouts.done()
    retry.done()
    fields.done()
    return parsed if revision else replace(parsed, policy_revision=derived_revision(parsed))


def _texts(numbers: Mapping[str, int | None]) -> dict[str, str]:
    return {name: str(value) for name, value in numbers.items() if value is not None}


def rule_document(rule: Rule) -> dict[str, Any]:
    match: dict[str, Any] = _texts({"minSize": rule.min_size, "maxSize": rule.max_size})
    match |= {
        name: value
        for name, value in (
            ("keyPrefix", rule.key_prefix),
            ("contentType", rule.content_type),
            ("tags", rule.tags),
            ("operation", rule.operation),
        )
        if value is not None
    }
    require: dict[str, Any] = {}
    if rule.providers is not None:
        require["providers"] = list(rule.providers)
    if rule.labels is not None:
        require["labels"] = rule.labels
    return {"match": match, "require": require}


def derived_revision(config: Config) -> str:
    return "p" + sha256_hex(canonical_json(policy_document(config)))[:12]


def policy_document(config: Config) -> dict[str, Any]:
    providers: list[dict[str, Any]] = []
    for entry in config.providers:
        if entry.mode == "disabled":
            providers.append({"id": entry.id, "mode": entry.mode})
            continue
        document: dict[str, Any] = {
            "id": entry.id,
            "fp": entry.fp,
            "mode": entry.mode,
            "priority": str(entry.priority),
            "weight": str(entry.weight),
            "group": entry.group,
            "domain": entry.domain,
            "limits": limits_document(entry.limits),
        }
        if entry.labels:
            document["labels"] = dict(entry.labels)
        if entry.costs:
            document["costs"] = _texts(entry.costs)
        providers.append(document)
    policy: dict[str, Any] = {
        "strategy": config.strategy,
        "pool": config.pool,
        "overwrite": config.overwrite,
        "copies": str(config.copies),
        "minWrites": str(config.min_writes),
        "quotaMode": config.quota_mode,
        "providers": providers,
    }
    if config.rules:
        policy["rules"] = [rule_document(rule) for rule in config.rules]
    return policy


def effective_document(config: Config) -> dict[str, Any]:
    """The whole configuration as it is applied, as plain values. Secrets are only named by kind."""
    providers = []
    for entry in config.providers:
        document: dict[str, Any] = {"id": entry.id, "mode": entry.mode, "priority": entry.priority}
        if entry.mode != "disabled":
            document |= {
                "preset": entry.preset,
                "driver": entry.driver,
                "endpoint": entry.endpoint,
                "region": entry.region,
                "bucket": entry.bucket,
                "managed_prefix": entry.managed_prefix,
                "fingerprint": entry.fp,
                "path_style": entry.path_style,
                "weight": entry.weight,
                "billing_group": entry.group,
                "domain": entry.domain,
                "limits": [
                    {
                        "metric": limit.metric,
                        "window": limit.window,
                        "max": limit.max,
                        "warn_percent": limit.warn_percent,
                    }
                    for limit in entry.limits
                ],
                "external_usage": dict(entry.external_usage),
                "max_object_bytes": entry.max_object_bytes,
                "max_put_bytes": entry.max_put_bytes,
                "capabilities": dict(entry.capabilities),
                "labels": dict(entry.labels),
                "costs": {name: entry.costs[camel] for name, camel in _COSTS.items() if camel in entry.costs},
                "credentials": "none"
                if entry.credentials is None
                else "static"
                if isinstance(entry.credentials, Credentials)
                else "callback",
                "ca_file": entry.ca_file,
            }
        providers.append(document)
    return {
        "namespace": config.namespace,
        "strategy": config.strategy,
        "pool": config.pool,
        "overwrite": config.overwrite,
        "copies": config.copies,
        "min_writes": config.min_writes,
        "allow_deferred": config.allow_deferred,
        "rules": [rule_document(rule) for rule in config.rules],
        "quota_mode": config.quota_mode,
        "policy_revision": config.policy_revision,
        "database": next((name for name in ("path", "url", "handle") if name in config.database), "default"),
        "migrations": config.migrations,
        "retry": {name: getattr(config.retry, name) for name in Retry.__slots__},
        "timeouts": {name: getattr(config.timeouts, name) for name in Timeouts.__slots__},
        "ticket_ttl": config.ticket_ttl,
        "max_ttl": config.max_ttl,
        "log_keys": config.log_keys,
        "transforms": config.transforms
        and {
            "codec": config.transforms.codec,
            "chunk_bytes": config.transforms.chunk,
            "spool_dir": config.transforms.spool_dir,
            "max_spool_bytes": config.transforms.max_spool_bytes,
        },
        "cache": config.cache and {name: getattr(config.cache, name) for name in Cache.__slots__},
        "providers": providers,
    }


@dataclass(frozen=True, slots=True)
class ConfigChange:
    path: str
    before: Any
    after: Any


def diff_documents(before: Any, after: Any, path: str = "") -> list[ConfigChange]:
    """Changed fields; provider entries are matched by id."""
    if isinstance(before, dict) and isinstance(after, dict):
        changes: list[ConfigChange] = []
        for name in sorted(before.keys() | after.keys()):
            changes += diff_documents(before.get(name), after.get(name), f"{path}.{name}" if path else name)
        return changes
    if path == "providers":
        return diff_documents({entry["id"]: entry for entry in before}, {entry["id"]: entry for entry in after}, path)
    return [] if before == after else [ConfigChange(path, before, after)]
