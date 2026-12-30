"""Shared pieces of the tests: the environment, the fault proxy, a backend in memory, and looks into the catalog."""

import hashlib
import io
import json
import os
import secrets
import threading
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from functools import cache
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from bucketweave import BucketWeaveError, Client, Driver
from bucketweave.catalog.database import Tx
from bucketweave.domain.config import Provider, Timeouts
from bucketweave.ports import Head, ProviderFailure, Source, Stored, StoredPart

NOW = 1_798_372_800_000


def need(name: str) -> str:
    value = os.environ.get(name)
    if value:
        return value
    if os.environ.get("BW_REQUIRE_INTEGRATION") == "1":
        pytest.fail(f"{name} is not set, and BW_REQUIRE_INTEGRATION=1")
    pytest.skip(f"{name} is not set")


def unique(prefix: str = "py") -> str:
    return f"{prefix}{secrets.token_hex(6)}"


class Clock:
    """Milliseconds that pass only when a test says so."""

    def __init__(self, now: int = NOW) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now

    def advance(self, ms: int) -> None:
        self.now += ms


# Stores


@dataclass
class Memory:
    """A store in memory with switches for faults. Used through `drivers`, like a backend of an application."""

    objects: dict[str, tuple[bytes, str]] = field(default_factory=dict)
    sessions: dict[str, tuple[str, str, dict[int, bytes]]] = field(default_factory=dict)
    """Upload id to key, content type and parts."""
    calls: Counter[str] = field(default_factory=Counter)
    locks: dict[str, tuple[str, int]] = field(default_factory=dict)
    before: Callable[[str, str], None] = lambda operation, key: None
    """Called before a request takes effect; may raise."""
    after: Callable[[str, str], None] = lambda operation, key: None
    """Called after a request took effect; may raise, and then the answer is lost."""
    arriving: Callable[[str], None] = lambda key: None
    """Called before the body of a PUT is read; may raise, as when nobody answers the call."""
    lock: threading.RLock = field(default_factory=threading.RLock)
    describes: bool = True
    """Whether an answer to GET tells the size of the object and its ETag."""

    def driver(self, **capabilities: bool) -> Driver:
        allowed = {
            "put": True,
            "get": True,
            "head": True,
            "delete": True,
            "list": True,
            "copy": True,
            "copyIfMatch": True,
            "presignGet": True,
            "presignPut": True,
            "etagMd5": True,
            "signedHeadersEnforced": True,
            "multipart": True,
            "uploadPartCopy": True,
        }
        return Driver(lambda provider, timeouts: MemoryBackend(self, provider, timeouts), {**allowed, **capabilities})


def etag(data: bytes) -> str:
    return f'"{hashlib.md5(data).hexdigest()}"'


class Answer(io.BytesIO):
    """The body of a GET, with what the store says about the object."""

    def __init__(self, part: bytes, total: int | None, etag: str | None) -> None:
        super().__init__(part)
        self.total, self.etag = total, etag


class MemoryBackend:
    def __init__(self, store: Memory, provider: Provider, timeouts: Timeouts) -> None:
        self.store = store

    def _request(self, operation: str, key: str, effect: Callable[[], Any]) -> Any:
        self.store.calls[operation] += 1
        self.store.before(operation, key)
        with self.store.lock:
            result = effect()
        self.store.after(operation, key)
        return result

    def put(self, key: str, body: bytes | Source, size: int, content_type: str, sha256: str | None) -> Stored:
        self.store.arriving(key)
        if isinstance(body, bytes):
            data = body
        else:
            chunks = []
            while chunk := body.read(65536):
                chunks.append(chunk)
            data = b"".join(chunks)
        if len(data) != size:
            raise ProviderFailure("transient")
        self._request("put", key, lambda: self.store.objects.__setitem__(key, (data, content_type)))
        return Stored(etag(data))

    def get(self, key: str, first: int, last: int | None, version: str | None) -> io.BytesIO:
        def effect() -> io.BytesIO:
            if key not in self.store.objects:
                raise ProviderFailure("missing", status=404)
            data = self.store.objects[key][0]
            part = data[first : len(data) if last is None else last + 1]
            return Answer(part, len(data), etag(data)) if self.store.describes else Answer(part, None, None)

        result: io.BytesIO = self._request("get", key, effect)
        return result

    def head(self, key: str, version: str | None) -> Head | None:
        def effect() -> Head | None:
            found = self.store.objects.get(key)
            return Head(len(found[0]), found[1], etag(found[0])) if found else None

        head: Head | None = self._request("head", key, effect)
        return head

    def delete(self, key: str, version: str | None) -> None:
        self._request("delete", key, lambda: self.store.objects.pop(key, None))

    def versions(self, key: str) -> list[str]:
        found: list[str] = self._request("list", key, lambda: ["null"] if key in self.store.objects else [])
        return found

    def copy(self, source: str, target: str, if_match: str, content_type: str) -> Stored:
        def effect() -> Stored:
            if source not in self.store.objects:
                raise ProviderFailure("invalid", status=404)
            data = self.store.objects[source][0]
            if etag(data) != if_match:
                raise ProviderFailure("invalid", status=412)
            self.store.objects[target] = (data, content_type)
            return Stored(etag(data))

        stored: Stored = self._request("copy", target, effect)
        return stored

    def presign_put(self, key: str, headers: Mapping[str, str], expires_in: int) -> str:
        return f"mem:{key}?expires={expires_in}"

    def presign_get(self, key: str, version: str | None, response: Mapping[str, str], expires_in: int) -> str:
        return f"mem:{key}?expires={expires_in}"

    def credentials_expire_at(self) -> int | None:
        return None

    # Multipart

    def begin_upload(self, key: str, content_type: str) -> str:
        upload_id = unique("up")
        self._request("multipart_begin", key, lambda: self.store.sessions.update({upload_id: (key, content_type, {})}))
        return upload_id

    def _parts(self, upload_id: str) -> dict[int, bytes]:
        if upload_id not in self.store.sessions:
            raise ProviderFailure("missing", status=404)
        return self.store.sessions[upload_id][2]

    def put_part(self, key: str, upload_id: str, number: int, body: bytes | Source, size: int) -> str:
        data = body if isinstance(body, bytes) else b"".join(iter(lambda: body.read(65536), b""))
        self._request("multipart_part", key, lambda: self._parts(upload_id).update({number: data}))
        return etag(data)

    def copy_part(
        self, key: str, upload_id: str, number: int, source: str, first: int, last: int, if_match: str | None
    ) -> str:
        data = self.store.objects[source][0][first : last + 1]
        self._request("multipart_part", key, lambda: self._parts(upload_id).update({number: data}))
        return etag(data)

    def stored_parts(self, key: str, upload_id: str) -> list[StoredPart] | None:
        def effect() -> list[StoredPart] | None:
            if upload_id not in self.store.sessions:
                return None
            return [
                StoredPart(number, len(data), etag(data)) for number, data in sorted(self._parts(upload_id).items())
            ]

        found: list[StoredPart] | None = self._request("list", key, effect)
        return found

    def complete_upload(self, key: str, upload_id: str, parts: Sequence[tuple[int, str]]) -> None:
        def effect() -> None:
            stored = self._parts(upload_id)
            if any(etag(stored[number]) != tag for number, tag in parts):
                raise ProviderFailure("invalid", status=400)
            data = b"".join(stored[number] for number, _ in parts)
            self.store.objects[key] = (data, self.store.sessions.pop(upload_id)[1])

        self._request("multipart_complete", key, effect)

    def abort_upload(self, key: str, upload_id: str) -> None:
        self._request("multipart_abort", key, lambda: self.store.sessions.pop(upload_id, None))

    def uploads(self, key: str) -> list[str]:
        found: list[str] = self._request(
            "list", key, lambda: [upload for upload, session in self.store.sessions.items() if session[0] == key]
        )
        return found

    def presign_part(self, key: str, upload_id: str, number: int, headers: Mapping[str, str], expires_in: int) -> str:
        return f"mem:{key}?part={number}&upload={upload_id}"

    # Locker

    def lock_until(self, key: str, version: str | None, mode: str, until: int) -> None:
        self._request("lock", key, lambda: self.store.locks.update({key: (mode, until)}))


def memory_config(stores: Mapping[str, Memory], **options: Any) -> Any:
    """A client configuration with one provider per store. `options["each"]` maps an id to provider fields."""
    each = options.pop("each", {})
    capabilities = options.pop("capabilities", {})
    return {
        "namespace": "app",
        "database": {"path": ":memory:"},
        "allow_ephemeral": True,
        "random": lambda: 0.0,
        "drivers": {name: store.driver(**capabilities) for name, store in stores.items()},
        "providers": [
            {"id": name, "driver": name, "bucket": name, "capabilities": {}, **each.get(name, {})} for name in stores
        ],
        **options,
    }


STORE_PRESETS = {"A": "seaweedfs", "B": "rustfs", "C": "minio"}


def s3_provider(letter: str, prefix: str, **fields: Any) -> dict[str, Any]:
    def value(name: str) -> str:
        return need(f"BW_S3_{letter}_{name}")

    return {
        "id": letter.lower(),
        "preset": STORE_PRESETS[letter],
        "endpoint": value("ENDPOINT"),
        "region": value("REGION"),
        "bucket": value("BUCKET"),
        "allow_insecure": True,
        "managed_prefix": prefix,
        "credentials": {"access_key_id": value("ACCESS_KEY"), "secret_access_key": value("SECRET_KEY")},
        **fields,
    }


def azure_provider(prefix: str, **fields: Any) -> dict[str, Any]:
    return {
        "id": "azure",
        "driver": "azblob",
        "endpoint": need("BW_AZURE_ENDPOINT"),
        "bucket": need("BW_AZURE_CONTAINER"),
        "allow_insecure": True,
        "managed_prefix": prefix,
        "credentials": {"access_key_id": need("BW_AZURE_ACCOUNT"), "secret_access_key": need("BW_AZURE_KEY")},
        **fields,
    }


@cache
def service_account_key() -> str:
    """A key of nobody. The emulator checks no signature."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(65537, 2048)
    plain = serialization.NoEncryption()
    return key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, plain).decode()


def gcs_provider(prefix: str, **fields: Any) -> dict[str, Any]:
    return {
        "id": "gcs",
        "driver": "gcs",
        "endpoint": need("BW_GCS_URL"),
        "bucket": need("BW_GCS_BUCKET"),
        "allow_insecure": True,
        "managed_prefix": prefix,
        "credentials": {
            "access_key_id": "tester@bw.iam.gserviceaccount.com",
            "secret_access_key": service_account_key(),
        },
        **fields,
    }


def raw_s3(letter: str) -> Any:
    """A plain boto3 client, to look at a store without the library."""
    import boto3

    return boto3.client(
        "s3",
        endpoint_url=need(f"BW_S3_{letter}_ENDPOINT"),
        region_name=need(f"BW_S3_{letter}_REGION"),
        aws_access_key_id=need(f"BW_S3_{letter}_ACCESS_KEY"),
        aws_secret_access_key=need(f"BW_S3_{letter}_SECRET_KEY"),
    )


def send(url: str, method: str = "GET", data: bytes | None = None, headers: Mapping[str, str] | None = None) -> Any:
    """(status, body) of a plain HTTP request, as a browser would send it."""
    request = urllib.request.Request(url, data, dict(headers or {}), method=method)
    try:
        with urllib.request.urlopen(request, timeout=30) as answer:
            return answer.status, answer.read()
    except urllib.error.HTTPError as error:
        with error:
            return error.code, error.read()


class FaultProxy:
    """One instance of the shared fault proxy in front of a store."""

    def __init__(self, target: str, rules: list[dict[str, Any]]) -> None:
        self._control = need("BW_FAULT_URL")
        body = json.dumps({"target": target, "rules": rules}).encode()
        status, answer = send(f"{self._control}/_ctl/proxies", "POST", body)
        assert status == 201, answer
        made = json.loads(answer)
        self.url: str = made["url"]
        self._id = made["id"]

    def log(self) -> list[dict[str, Any]]:
        entries: list[dict[str, Any]] = json.loads(send(f"{self._control}/_ctl/proxies/{self._id}/log")[1])
        return entries

    def methods(self) -> list[str]:
        return [entry["method"] for entry in self.log()]

    def close(self) -> None:
        send(f"{self._control}/_ctl/proxies/{self._id}", "DELETE")


# Databases


def server_databases(kind: str) -> Iterator[str]:
    """Yields the URL of a new, empty database, and drops it."""
    admin = need("BW_PG_URL" if kind == "postgres" else "BW_MYSQL_URL")
    name = unique("bw_py_")
    parts = urlsplit(admin)
    _administer(kind, admin, f"CREATE DATABASE {name}")
    try:
        yield urlunsplit(parts._replace(path=f"/{name}"))
    finally:
        _administer(kind, admin, f"DROP DATABASE {name}" + (" WITH (FORCE)" if kind == "postgres" else ""))


def _administer(kind: str, url: str, statement: str) -> None:
    from bucketweave.catalog.dialects import make_dialect, server_connector

    conn = server_connector(make_dialect(kind), url)()
    with conn.cursor() as cursor:
        cursor.execute(statement)
    conn.close()


# Looking into the catalog


def query(client: Client, sql: str, *params: Any) -> list[tuple[Any, ...]]:
    def text(value: Any) -> Any:
        return value.decode() if isinstance(value, bytes) else value

    def work(tx: Tx) -> list[tuple[Any, ...]]:
        return [tuple(text(value) for value in row) for row in tx.rows(sql, *params)]

    return client._engine.db.read(work)


def transfers(client: Client, kind: str | None = None) -> list[dict[str, Any]]:
    from bucketweave.catalog.repository import COLUMNS, Transfer

    columns = COLUMNS[Transfer]
    rows = query(client, f"SELECT {', '.join(columns)} FROM bucketweave_transfers ORDER BY created_at, id")
    found = [dict(zip(columns, row, strict=True)) for row in rows]
    return [row for row in found if kind is None or row["kind"] == kind]


def usage_rows(client: Client) -> dict[tuple[str, str, str], tuple[int, int]]:
    rows = query(client, "SELECT scope, metric, window_id, reserved, committed FROM bucketweave_usage")
    return {(row[0], row[1], row[2]): (row[3], row[4]) for row in rows if row[1] != "gate"}


def rows_of(client: Client, table: str) -> list[dict[str, Any]]:
    """All rows of an extension table; none when it does not exist."""
    from bucketweave.catalog import extensions
    from bucketweave.catalog.repository import COLUMNS

    kinds = {"versions": extensions.Version, "replicas": extensions.Replica, "jobs": extensions.Job}
    columns = COLUMNS[kinds[table]]
    if table not in client.inspect().features:
        return []
    rows = query(client, f"SELECT {', '.join(columns)} FROM bucketweave_{table} ORDER BY created_at")
    return [dict(zip(columns, row, strict=True)) for row in rows]


def check_books(client: Client) -> None:
    """Reservations are exactly what open transfers hold; committed bytes and objects are what the generations, their
    copies and the cleanup rows account for."""
    reserved: Counter[tuple[str, str, str]] = Counter()
    committed: Counter[tuple[str, str]] = Counter()
    for row in transfers(client):
        for charge in json.loads(row["charges"]):
            if row["kind"] == "cleanup":
                committed[charge["scope"], charge["metric"]] += int(charge["amount"])
            else:
                reserved[charge["scope"], charge["metric"], charge["window"]] += int(charge["amount"])
    described = set()
    for row in rows_of(client, "replicas"):
        if row["state"] != "writing":
            described.add(row["generation"])
        for charge in json.loads(row["charges"]):
            if row["state"] == "writing":
                reserved[charge["scope"], charge["metric"], charge["window"]] += int(charge["amount"])
            else:
                committed[charge["scope"], charge["metric"]] += int(charge["amount"])
    groups = {entry.id: entry.group for entry in client._engine.snapshot.config.providers}
    live = query(client, "SELECT generation, provider_id, stored_size FROM bucketweave_routes WHERE state = 'live'")
    held = {generation: (provider, size) for generation, provider, size in live}
    for row in rows_of(client, "versions"):
        if row["kind"] == "object":
            held[row["generation"]] = (row["provider_id"], row["stored_size"])
    for generation, (provider, size) in held.items():
        if generation not in described:
            committed[groups[provider], "bytes"] += size
            committed[groups[provider], "objects"] += 1
    usage = usage_rows(client)
    assert {key: amount for key, (amount, _) in usage.items() if amount} == dict(+reserved)
    assert {
        (scope, metric): total
        for (scope, metric, _), (_, total) in usage.items()
        if metric in ("bytes", "objects") and total
    } == dict(+committed)


def check_stores(client: Client, stores: Mapping[str, Memory]) -> None:
    """Every stored object belongs to a healthy or set aside copy, or to a cleanup row, and every healthy copy is
    there."""
    known: set[tuple[str, str]] = set()
    healthy: set[tuple[str, str]] = set()
    copied = set()
    for row in rows_of(client, "replicas"):
        copied.add(row["generation"])
        known.add((row["provider_id"], row["physical_key"]))
        if row["state"] == "healthy":
            healthy.add((row["provider_id"], row["physical_key"]))
    routes = query(client, "SELECT generation, provider_id, physical_key FROM bucketweave_routes WHERE state = 'live'")
    versions = [
        (row["generation"], row["provider_id"], row["physical_key"])
        for row in rows_of(client, "versions")
        if row["kind"] == "object"
    ]
    healthy |= {(provider, key) for generation, provider, key in [*routes, *versions] if generation not in copied}
    open_rows = [row for row in transfers(client) if row["charges"] != "[]" or row["state"] == "pending"]
    known |= healthy | {
        (row["provider_id"], row[name]) for row in open_rows for name in ("physical_key", "staging_key")
    }
    stored = {(name, key) for name, store in stores.items() for key in store.objects}
    assert healthy <= stored
    assert stored <= known


def error_of(call: Callable[[], Any]) -> BucketWeaveError:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    # A traceback must not lead to the exception of an SDK, which can hold signed URLs.
    assert (caught.value.__cause__, caught.value.__context__) == (None, None)
    return caught.value


def crash_at(client: Client, step: str) -> None:
    """The next operation stops there as if the process had died; the ones after it run."""

    def stop(name: str) -> None:
        if name == step:
            client._engine.checkpoint = lambda _: None
            raise SystemExit(step)

    client._engine.checkpoint = stop


def fail(*classes: Any, on: str = "put", key: str = "") -> Callable[[str, str], None]:
    """Raises the given failures, one for each request of the kind; None lets one through."""
    left = list(classes)

    def hook(operation: str, where: str) -> None:
        if operation == on and key in where and left:
            failure = left.pop(0)
            if failure is not None:
                raise failure if isinstance(failure, Exception) else ProviderFailure(failure)

    return hook


def several(open_client: Callable[..., Client], names: str = "ab", **options: Any) -> tuple[Client, dict[str, Memory]]:
    """A client with one store in memory for every letter, and the stores."""
    stores = {name: Memory() for name in names}
    return open_client(memory_config(stores, **options)), stores
