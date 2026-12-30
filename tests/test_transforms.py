"""Encrypted objects: the format, and their way through the rest of the library."""

import base64
import errno
import hashlib
import io
import json
import os
import stat
import tempfile
import tracemalloc
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from support import (
    Clock,
    Memory,
    check_books,
    check_stores,
    crash_at,
    error_of,
    fail,
    memory_config,
    s3_provider,
    several,
    transfers,
)
from test_vectors import cases

from bucketweave import Client, LocalKeys
from bucketweave.adapters import crypto
from bucketweave.domain import transform
from bucketweave.domain.ids import resolve_range
from bucketweave.domain.transform import Descriptor, Opener
from bucketweave.usecases.engine import CANCEL, CancelToken

Open = Callable[..., Client]
SUITE = crypto.StandardSuite()
CHUNK = 65536
OLD, NEW = b"1" * 32, b"2" * 32


def sealing(codec: str = "none", **keys: bytes) -> dict[str, Any]:
    found = keys or {"k1": OLD}
    return {"keys": LocalKeys(found, sorted(found)[-1]), "codec": codec, "chunk_bytes": CHUNK}


# The format


def pattern(length: int, repeat: int) -> bytes:
    return bytes((i * 7 + i // repeat) % 256 for i in range(length))


@cases("transform")
def test_vectors(case: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    kind, given_, expected = case["input"]["kind"], case["input"], case["expected"]
    if kind == "upper-bound":
        assert str(transform.upper_bound(int(given_["size"]), int(given_["chunk"]))) == expected["storedSize"]
        return
    if kind == "seal":
        seal_vector(given_, expected, monkeypatch)
        return
    if "error" in expected:
        assert error_of(lambda: open_vector(given_)).code == expected["error"]
        return
    plain, fetched = open_vector(given_)
    assert (str(len(plain)), hashlib.sha256(plain).hexdigest()) == (expected["length"], expected["sha256"])
    if "hex" in expected:
        assert plain.hex() == expected["hex"]
    if "fetch" in expected:
        assert fetched == expected["fetch"]


def seal_vector(given_: Any, expected: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    plain = pattern(given_["plaintext"]["length"], given_["plaintext"]["repeat"])
    dek, generation, chunk = bytes.fromhex(given_["dek"]), given_["generation"], int(given_["chunk"])
    monkeypatch.setattr("os.urandom", lambda size: bytes.fromhex(given_["wrapNonce"]))
    keys = LocalKeys({given_["kid"]: bytes.fromhex(given_["kek"])}, given_["kid"])
    kid, wdek = keys.wrap(dek, transform.wrap_aad(given_["namespace"], generation))
    found = Descriptor(chunk, transform.chunk_count(len(plain), chunk), given_["codec"], kid, wdek)
    assert found.text() == expected["transformText"]
    sealed = b"".join(transform.seal(SUITE, dek, generation, chunk, given_["codec"], io.BytesIO(plain).read))
    text = json.dumps(expected)
    assert (hashlib.sha256(sealed).hexdigest() in text) or (base64.b64encode(sealed).decode() in text)


def open_vector(given_: Any) -> tuple[bytes, list[dict[str, str]]]:
    data, size = base64.b64decode(given_["objectBase64"]), int(given_["size"])
    found = Descriptor.parse(json.dumps(given_["transform"]))
    keys = LocalKeys({kid: bytes.fromhex(key) for kid, key in given_["keys"].items()}, "k1")
    dek = keys.unwrap(found.kid, found.wdek, transform.wrap_aad(given_["namespace"], given_["generation"]))
    opener = Opener(SUITE, dek, given_["generation"], found, size, len(data))
    fetched = []

    def fetch(span: range) -> Callable[[int], bytes]:
        fetched.append({"start": str(span.start), "end": str(span.stop - 1)})
        return io.BytesIO(data[span.start : span.stop]).read

    asked = given_.get("range")
    span = range(size) if asked is None else resolve_range(size, **asked)
    return b"".join(opener.read(span, fetch)), fetched


@given(
    size=st.integers(0, 3000),
    chunk=st.integers(1, 700),
    codec=st.sampled_from(["none", "zstd"]),
    cut=st.tuples(st.integers(0, 3000), st.integers(0, 3000)),
    pieces=st.integers(1, 900),
)
def test_round_trip(size: int, chunk: int, codec: str, cut: tuple[int, int], pieces: int) -> None:
    plain, dek = pattern(size, 5), b"d" * 32
    source = io.BytesIO(plain)
    sealed = b"".join(transform.seal(SUITE, dek, "g", chunk, codec, lambda n: source.read(min(n, pieces))))
    bound = transform.upper_bound(size, chunk)
    assert len(sealed) == bound if codec == "none" else len(sealed) <= bound
    found = Descriptor(chunk, transform.chunk_count(size, chunk), codec, "k", "")
    first, last = sorted(min(size, value) for value in cut)
    for span in (range(size), range(first, last) or range(size)):
        opener = Opener(SUITE, dek, "g", found, size, len(sealed))
        got = b"".join(opener.read(span, lambda part: io.BytesIO(sealed[part.start : part.stop]).read))
        assert got == plain[span.start : span.stop]


def test_zstandard_before_python_3_14(monkeypatch: pytest.MonkeyPatch) -> None:
    import zstandard

    packed = SUITE.compress(b"text " * 1000)
    monkeypatch.setattr("sys.version_info", (3, 11))
    assert SUITE.decompress(packed, 5000) == b"text " * 1000
    assert SUITE.decompress(packed, 4999) is None
    assert SUITE.decompress(b"nonsense", 100) is None
    assert zstandard.ZstdDecompressor().decompress(SUITE.compress(b"x" * 100), 100) == b"x" * 100


# Through the library

BODIES: dict[str, Callable[[bytes], Any]] = {
    "bytes": lambda data: data,
    "factory": lambda data: lambda: io.BytesIO(data),
    "stream": lambda data: iter([data[:70_000], data[70_000:]]),
}


@pytest.mark.parametrize("codec", ["none", "zstd"])
@pytest.mark.parametrize("kind", BODIES)
def test_put_and_get(open_client: Open, store: Memory, codec: str, kind: str) -> None:
    client = open_client(memory_config({"mem": store}, transforms=sealing(codec)))
    assert client.inspect().features == ("transforms",)
    data = b"secret text " * 20_000
    receipt = client.put("k", BODIES[kind](data), size=len(data), sha256=hashlib.sha256(data).hexdigest())
    [(stored, _)] = store.objects.values()
    assert (receipt.size, receipt.stored_size) == (len(data), len(stored))
    assert b"secret" not in stored
    assert (len(stored) < len(data)) == (codec == "zstd")
    assert client.get("k").read() == data
    assert client.get("k", start=65_000, end=66_000).read() == data[65_000:66_001]
    assert client.get("k", suffix=5).read() == data[-5:]
    assert client.head("k").sha256 == hashlib.sha256(data).hexdigest()
    client.put("empty", b"")
    assert client.get("empty").read() == b""
    assert error_of(lambda: client.presign_get("k")).code == "UNSUPPORTED"
    assert error_of(lambda: client.put("k", io.BytesIO(data), size=len(data) + 1)).code == "INTEGRITY"
    client.cleanup()
    check_books(client)
    check_stores(client, {"mem": store})


@pytest.mark.parametrize("codec", ["none", "zstd"])
def test_a_retry_elsewhere_has_a_new_key(open_client: Open, codec: str) -> None:
    client, stores = several(open_client, transforms=sealing(codec))
    data = b"text " * 30_000
    stores["a"].before = fail("transient", "transient")
    client.put("k", lambda: io.BytesIO(data), size=len(data))
    assert client.get("k").read() == data
    assert client.locate("k").provider_id == "b"
    stores["a"].before = lambda operation, key: None
    stores["b"].after = fail("transient")  # stored, but the answer is lost
    client.put("k", lambda: io.BytesIO(data[1:]), size=len(data) - 1)
    assert client.get("k").read() == data[1:]
    assert stores["b"].calls["put"] == 2
    client.cleanup()
    check_books(client)


@pytest.mark.parametrize("codec", ["none", "zstd"])
@pytest.mark.parametrize("kind", BODIES)
def test_with_replicas(open_client: Open, codec: str, kind: str) -> None:
    clock = Clock()
    client, stores = several(open_client, "abc", copies=2, transforms=sealing(codec), clock=clock)
    data = b"text " * 30_000
    client.put("k", BODIES[kind](data), size=len(data))
    [a], [b] = stores["a"].objects.values(), stores["b"].objects.values()
    assert a == b
    client.replicas.replicate("k", copies=3)
    assert [*stores["c"].objects.values()] == [a]
    for name in "ab":
        stores[name].before = fail(*["connect"] * 9, on="get")
    assert client.get("k").read() == data
    check_books(client)


def test_versions_copies_and_moves_get_keys_of_their_own(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, transforms=sealing()))
    client.versions.enable()
    first = client.put("k", b"one")
    client.put("k", b"two")
    client.versions.restore("k", first.generation)
    assert client.get("k").read() == b"one"
    error = error_of(lambda: client.copies.copy("k", "copy"))
    assert (error.code, "allow_transfer" in (error.detail or "")) == ("UNSUPPORTED", True)
    client.copies.copy("k", "copy", allow_transfer=True)
    assert client.get("copy").read() == b"one"
    assert store.calls["copy"] == 0
    assert len({data for data, _ in store.objects.values()}) == len(store.objects)
    check_books(client)


def test_rewrap(open_client: Open, database: dict[str, Any]) -> None:
    store = Memory()
    client = open_client(memory_config({"mem": store}, database=database, transforms=sealing(k1=OLD)))
    client.versions.enable()
    old = client.put("a", b"old")
    for key in ("a", "b", "c"):
        client.put(key, b"new")
    client.delete("c")
    stored = dict(store.objects)
    client.reload(memory_config({"mem": store}, database=database, transforms=sealing(k1=OLD, k2=NEW)))
    report = client.transforms.rewrap("k1", max_items=1)
    assert (report.examined, report.rewrapped, report.failed) == (1, 2, 0)
    assert client.head("a").revision == 3
    report = client.transforms.rewrap("k1", cursor=report.cursor)
    assert (report.rewrapped, report.cursor) == (2, None)
    client.reload(memory_config({"mem": store}, database=database, transforms=sealing(k2=NEW)))
    assert client.transforms.rewrap("k1").rewrapped == client.transforms.rewrap().rewrapped == 0
    assert "current" in (error_of(lambda: client.transforms.rewrap("k2")).detail or "")
    assert client.versions.get("a", old.generation).read() == b"old"
    assert client.get("b").read() == b"new"
    assert store.objects == stored
    client.reload(memory_config({"mem": store}, database=database, transforms=sealing(k3=OLD)))
    assert error_of(lambda: client.get("b")).code == "KEY_UNAVAILABLE"
    assert client.transforms.rewrap("k2").failed == 4
    client.reload(memory_config({"mem": store}, database=database, transforms=sealing(k2=NEW, k3=OLD)))
    assert client.transforms.rewrap().rewrapped == 4  # from every old key
    assert client.get("b").read() == b"new"


def test_without_the_key(open_client: Open, tmp_path: Path) -> None:
    store, path = Memory(), {"path": str(tmp_path / "r.sqlite3")}
    open_client(memory_config({"mem": store}, database=path, transforms=sealing())).put("k", b"secret")
    client = open_client(memory_config({"mem": store}, database=path))
    error = error_of(lambda: client.get("k"))
    assert (error.code, store.calls["get"]) == ("KEY_UNAVAILABLE", 0)
    assert client.head("k").size == 6
    client.put("plain", b"x")  # and new objects are stored as they are
    assert client.get("plain").read() == b"x"
    assert client.delete("k").physical == "deleted"


def test_a_key_service(open_client: Open, store: Memory) -> None:
    class Service:
        broken = False

        def wrap(self, dek: bytes, aad: bytes) -> tuple[str, str]:
            if self.broken:
                raise RuntimeError("CANARY")
            return "remote", base64.b64encode(dek[::-1]).decode()

        def unwrap(self, kid: str, wdek: str, aad: bytes) -> bytes:
            return base64.b64decode(wdek)[::-1]

    service = Service()
    client = open_client(memory_config({"mem": store}, transforms={"keys": service}))
    client.put("k", b"secret")
    assert client.get("k").read() == b"secret"
    service.broken = True
    error = error_of(lambda: client.put("k", b"x"))
    assert (error.code, "CANARY" in repr(error)) == ("KEY_UNAVAILABLE", False)
    assert store.calls["put"] == 1
    client.cleanup()
    check_books(client)


def test_damage_is_found_before_anything_comes_out(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, transforms=sealing()))
    client.put("k", b"x" * 200_000)
    [(key, (data, kind))] = store.objects.items()
    for position in (10, 100_000, len(data) - 40, len(data) - 1):
        bad = bytearray(data)
        bad[position] ^= 1
        store.objects[key] = (bytes(bad), kind)
        assert error_of(lambda: client.get("k").read()).code == "INTEGRITY"


def test_the_content_policy_sees_the_plaintext(open_client: Open, store: Memory) -> None:
    seen: list[bytes] = []

    def policy(candidate: Any) -> bool:
        seen.append(candidate.open().read())
        return True

    client = open_client(memory_config({"mem": store}, transforms=sealing(), content_policy=policy))
    client.put("k", b"plain")
    assert seen == [b"plain"]


def test_a_crash_after_the_evidence(open_client: Open, store: Memory) -> None:
    clock = Clock()
    client = open_client(memory_config({"mem": store}, transforms=sealing("zstd"), clock=clock))
    crash_at(client, "evidence")
    with pytest.raises(SystemExit):
        client.put("k", b"text " * 1000)
    clock.advance(600_000)
    client.run_maintenance()
    assert client.get("k").read() == b"text " * 1000
    check_books(client)
    assert transfers(client, "put")[0]["transform"]


# The temporary file of zstd

NOISE = b"".join(hashlib.sha256(b"%d" % number).digest() for number in range(20_000))


@pytest.fixture
def spools(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Every temporary file, which is on the disk from its first byte on."""
    made: list[Any] = []
    original = tempfile.SpooledTemporaryFile

    def make(size: int, dir: str | None) -> Any:
        file = original(1, dir=dir)
        made.append(file)
        return file

    monkeypatch.setattr(tempfile, "SpooledTemporaryFile", make)
    return made


def spooling(folder: Path, **more: Any) -> dict[str, Any]:
    return {**sealing("zstd"), "spool_dir": str(folder), **more}


def test_the_spool_is_private_and_goes_away(
    open_client: Open, store: Memory, tmp_path: Path, spools: list[Any]
) -> None:
    looked: list[Any] = []

    def look(key: str) -> None:
        [file] = [file for file in spools if not file.closed]
        status = os.fstat(file.fileno())
        data = os.pread(file.fileno(), 1 << 20, 0)
        looked.append((stat.S_IMODE(status.st_mode), status.st_dev == tmp_path.stat().st_dev, NOISE[:64] in data))
        assert list(tmp_path.iterdir()) == []  # no name that anybody else could open

    store.arriving = look
    client = open_client(memory_config({"mem": store}, transforms=spooling(tmp_path)))
    client.put("k", NOISE)
    assert looked == [(0o600, True, False)]
    assert all(file.closed for file in spools)
    assert client.get("k").read() == NOISE


def test_the_spool_goes_away_after_failures(
    open_client: Open, store: Memory, tmp_path: Path, spools: list[Any]
) -> None:
    client = open_client(memory_config({"mem": store}, transforms=spooling(tmp_path)))
    store.before = fail(*["connect"] * 2)
    assert error_of(lambda: client.put("k", NOISE)).code == "PROVIDER_UNAVAILABLE"

    def broken() -> Any:
        yield NOISE[:100_000]
        raise OSError("disk of the caller")

    with pytest.raises(OSError, match="disk of the caller"):
        client.put("k", broken(), size=len(NOISE))
    assert error_of(lambda: client.put("k", iter([b"short"]), size=len(NOISE))).code == "INTEGRITY"
    for step in ("uploaded", "evidence"):
        crash_at(client, step)
        with pytest.raises(SystemExit):
            client.put("k", NOISE)

    def interrupted() -> Any:
        yield NOISE[:100_000]
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        client.put("k", interrupted(), size=len(NOISE))
    assert len(spools) == 6
    assert all(file.closed for file in spools)
    assert list(tmp_path.iterdir()) == []


def test_the_spool_goes_away_after_a_cancellation(
    open_client: Open, store: Memory, tmp_path: Path, spools: list[Any]
) -> None:
    client = open_client(memory_config({"mem": store}, transforms=spooling(tmp_path)))
    token = CancelToken()

    def body() -> Any:
        yield NOISE[:100_000]
        token.cancel()
        yield NOISE[100_000:]

    before = CANCEL.set(token)
    try:
        assert error_of(lambda: client.put("k", body(), size=len(NOISE))).code == "TIMEOUT"
    finally:
        CANCEL.reset(before)
    assert [file.closed for file in spools] == [True]
    assert store.calls["put"] == 0
    assert [row["state"] for row in transfers(client)] == ["aborted"]  # and nothing to delete
    check_books(client)


def test_the_spool_has_a_limit(open_client: Open, store: Memory, tmp_path: Path, spools: list[Any]) -> None:
    client = open_client(memory_config({"mem": store}, transforms=spooling(tmp_path, max_spool_bytes=200_000)))
    error = error_of(lambda: client.put("k", NOISE))
    assert (error.code, error.reasons) == ("NO_ELIGIBLE_PROVIDER", {"mem": "OBJECT_TOO_LARGE"})
    assert "max_spool_bytes" in (error.detail or "")
    assert store.calls["put"] == 0
    assert [file.closed for file in spools] == [True]
    assert [row["state"] for row in transfers(client)] == ["aborted"]
    client.put("k", b"text " * 200_000)  # what counts is the size on the disk
    check_books(client)


def test_a_disk_that_is_full(
    open_client: Open, store: Memory, tmp_path: Path, spools: list[Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    client = open_client(memory_config({"mem": store}, transforms=spooling(tmp_path)))
    make: Any = tempfile.SpooledTemporaryFile

    def full(*args: Any, **options: Any) -> Any:
        file = make(*args, **options)
        file.write = lambda data: (_ for _ in ()).throw(OSError(errno.ENOSPC, "no space"))
        return file

    monkeypatch.setattr(tempfile, "SpooledTemporaryFile", full)
    error = error_of(lambda: client.put("k", NOISE))
    assert (error.code, "spool_dir" in (error.detail or "")) == ("INVALID_CONFIG", True)
    assert isinstance(error.native_error(), OSError)
    assert [file.closed for file in spools] == [True]
    assert [row["state"] for row in transfers(client)] == ["aborted"]
    check_books(client)


def test_without_zstd_there_is_no_file(open_client: Open, store: Memory, spools: list[Any]) -> None:
    client = open_client(memory_config({"mem": store}, transforms=sealing("none")))
    client.put("k", NOISE)
    assert spools == []


def test_configuration(open_client: Open) -> None:
    def refused(**transforms: Any) -> str | None:
        return error_of(lambda: open_client(memory_config({"mem": Memory()}, transforms=transforms))).detail

    keys = LocalKeys({"k": OLD}, "k")
    assert refused() == "transforms.keys: is required and must have wrap and unwrap"
    assert refused(keys="abc") == "transforms.keys: is required and must have wrap and unwrap"
    assert "chunk_bytes" in (refused(keys=keys, chunk_bytes=1) or "")
    assert "codec" in (refused(keys=keys, codec="gzip") or "")
    assert refused(keys=keys, spool_dir="/no/such/folder") == "transforms.spool_dir: is not a folder"
    assert "max_spool_bytes" in (refused(keys=keys, max_spool_bytes=0) or "")
    assert "31" not in repr(keys)
    assert error_of(lambda: LocalKeys({"k": b"short"}, "k")).code == "INVALID_CONFIG"
    assert error_of(lambda: LocalKeys({"k": OLD}, "other")).code == "INVALID_CONFIG"


@pytest.mark.parametrize("codec", ["none", "zstd"])
def test_memory_stays_small(open_client: Open, tmp_path: Path, prefix: str, codec: str) -> None:
    config: Any = {
        "namespace": "app",
        "database": {"path": str(tmp_path / "r.sqlite3")},
        "providers": [s3_provider("B", prefix)],
        "transforms": {**sealing(codec), "chunk_bytes": 1 << 20},
    }
    client = open_client(config)
    size = 64 << 20
    block = hashlib.sha256(b"x").digest() * 32768
    client.put("warm", b"x")
    tracemalloc.start()
    client.put("k", (block for _ in range(size // len(block))), size=size)
    with client.get("k") as download:
        assert sum(len(chunk) for chunk in download) == size
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert peak < 24 << 20
    assert client.delete("k").physical == "deleted"
    client.delete("warm")
