"""Every built-in backend against a real store or emulator: the same behaviour behind the same ports."""

import io
import os
import sys
import threading
import tracemalloc
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from support import (
    FaultProxy,
    azure_provider,
    check_books,
    gcs_provider,
    memory_config,
    need,
    s3_provider,
    send,
    unique,
)

from bucketweave import BucketWeaveError, Client
from bucketweave.adapters.gcs import signed_path
from bucketweave.domain.config import parse_config
from bucketweave.ports import CorsRule, ProviderFailure
from bucketweave.usecases.engine import build_snapshot

posix = pytest.mark.skipif(sys.platform == "win32", reason="the fs driver needs a POSIX system")
KINDS = [pytest.param("fs", marks=posix), "azblob", "gcs", "A", "B", "C"]


def provider_of(kind: str, prefix: str, tmp_path: Path, **fields: Any) -> dict[str, Any]:
    if kind == "fs":
        return {"id": "fs", "driver": "fs", "endpoint": f"file://{tmp_path}/store", "managed_prefix": prefix, **fields}
    if kind == "azblob":
        return azure_provider(prefix, **fields)
    return gcs_provider(prefix, **fields) if kind == "gcs" else s3_provider(kind, prefix, **fields)


def backend_of(provider: dict[str, Any], **options: Any) -> Any:
    [backend] = build_snapshot(parse_config(memory_config({}, providers=[provider], **options))).backends.values()
    return backend


def failure_of(call: Any) -> ProviderFailure:
    with pytest.raises(ProviderFailure) as caught:
        call()
    return caught.value


def content(backend: Any, key: str, version: str | None = None) -> bytes:
    stream = backend.get(key, 0, None, version)
    try:
        data: bytes = stream.read()
    finally:
        stream.close()
    return data


@pytest.fixture(params=KINDS)
def kind(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
def backend(kind: str, prefix: str, tmp_path: Path) -> Iterator[Any]:
    made = backend_of(provider_of(kind, prefix, tmp_path))
    yield made
    for item in made.list(f"{prefix}/", "", 1000).items:
        made.delete(item.key, None)


def test_write_read_copy_delete(backend: Any, kind: str, prefix: str) -> None:
    data = bytes(range(256)) * 1200
    key = f"{prefix}/g/one"
    stored = backend.put(key, io.BytesIO(data), len(data), "text/x-test", None)
    head = backend.head(key, stored.version)
    assert (head.size, head.etag) == (len(data), stored.etag)
    assert head.content_type == (None if kind == "fs" else "text/x-test")
    assert content(backend, key, stored.version) == data
    part = backend.get(key, 3, 300, stored.version)
    assert (part.read(5), part.read(), part.read()) == (data[3:8], data[8:301], b"")
    part.close()
    assert backend.put(f"{prefix}/g/empty", b"", 0, "text/x-test", None).etag
    assert backend.head(f"{prefix}/g/empty", None).size == 0

    copied = backend.copy(key, f"{prefix}/g/two", stored.etag, "image/x-test")
    head = backend.head(f"{prefix}/g/two", copied.version)
    assert (head.size, head.etag, content(backend, f"{prefix}/g/two")) == (
        len(data),
        copied.etag,
        data,
    )
    assert head.content_type == (None if kind == "fs" else "image/x-test")
    if kind != "gcs":  # the emulator ignores ifSourceGenerationMatch
        assert failure_of(lambda: backend.copy(key, f"{prefix}/g/no", '"0"', "a/b")).status == 412
    assert failure_of(lambda: backend.copy(f"{prefix}/g/none", f"{prefix}/g/no", stored.etag, "a/b")).status == 404

    backend.delete(key, stored.version)
    backend.delete(key, stored.version)
    assert backend.head(key, stored.version) is None
    assert failure_of(lambda: backend.get(key, 0, None, None)).failure_class == "missing"


def test_listing_goes_on_after_a_key(backend: Any, prefix: str) -> None:
    keys = sorted(f"{prefix}/l/{name}" for name in ("a/a", "a-b", "a/b", "a.b", "b", "Z", "c/d/e"))
    for key in [*keys, f"{prefix}/other"]:
        backend.put(key, b"xy", 2, "a/b", None)
    for size in (1, 2, 100):
        found: list[str] = []
        more = True
        while more:
            page = backend.list(f"{prefix}/l/", found[-1] if found else "", size)
            assert len(page.items) <= size
            assert {item.size for item in page.items} == {2}
            found += [item.key for item in page.items]
            more = page.more
        assert found == keys
    assert [item.key for item in backend.list(f"{prefix}/l/", keys[2], 100).items] == keys[3:]
    assert backend.list(f"{prefix}/nothing", "", 10).items == ()


def test_a_body_is_not_held_in_memory(backend: Any, prefix: str) -> None:
    size = 48 << 20

    class Zeros:
        left = size

        def read(self, wanted: int = -1, /) -> bytes:
            taken = min(self.left, 1 << 16 if wanted < 0 else wanted)
            self.left -= taken
            return bytes(taken)

    backend.put(f"{prefix}/warm", b"x", 1, "a/b", None)
    tracemalloc.start()
    backend.put(f"{prefix}/big", Zeros(), size, "a/b", None)
    stream = backend.get(f"{prefix}/big", 0, None, None)
    total = 0
    while chunk := stream.read(1 << 18):
        total += len(chunk)
    stream.close()
    peak = tracemalloc.get_traced_memory()[1]
    tracemalloc.stop()
    assert total == size
    assert peak < 12 << 20


def test_through_the_client(open_client: Any, kind: str, prefix: str, tmp_path: Path) -> None:
    client: Client = open_client(memory_config({}, providers=[provider_of(kind, prefix, tmp_path)]))
    client.put("ä/ b", [b"one ", b"two"], size=7, content_type="text/plain")
    client.put("ä/ b", b"other", content_type="text/plain")
    assert client.get("ä/ b").read() == b"other"
    assert client.get("ä/ b", start=1, end=2).read() == b"th"
    assert client.head("ä/ b", verify=True).content_type == "text/plain"
    if kind != "fs":
        link = client.presign_get("ä/ b", response_content_disposition='attachment; filename="a b"')
        assert send(link.url) == (200, b"other")
    assert client.delete("ä/ b").physical == "deleted"
    assert backend_of(provider_of(kind, prefix, tmp_path)).list(f"{prefix}/", "", 10).items == ()
    check_books(client)


@pytest.mark.parametrize("kind", [pytest.param("fs", marks=posix), "azblob"])
def test_no_ticket_where_the_store_cannot_bind_its_size(
    open_client: Any, kind: str, prefix: str, tmp_path: Path
) -> None:
    client: Client = open_client(memory_config({}, providers=[provider_of(kind, prefix, tmp_path)]))
    with pytest.raises(BucketWeaveError, match="use put with a stream") as caught:
        client.presign_put("k", size=3)
    assert caught.value.code == "NO_ELIGIBLE_PROVIDER"
    assert set((caught.value.reasons or {}).values()) == {"UNSUPPORTED_CAPABILITY"}


def test_a_google_ticket(open_client: Any, prefix: str) -> None:
    client: Client = open_client(memory_config({}, providers=[gcs_provider(prefix)]))
    with pytest.raises(BucketWeaveError, match="capability signedHeadersEnforced: use put with a stream") as caught:
        client.presign_put("k", size=5)
    assert (caught.value.code, set((caught.value.reasons or {}).values())) == (
        "NO_ELIGIBLE_PROVIDER",
        {"UNSUPPORTED_CAPABILITY"},
    )
    assert client.explain_write("k", size=5).selected
    assert not client.explain_write("k", size=5, direct=True).selected
    # Whoever knows better says so.
    trusted = gcs_provider(prefix, capabilities={"signedHeadersEnforced": True})
    client = open_client(memory_config({}, providers=[trusted]))
    ticket = client.presign_put("k", size=5, content_type="text/plain")
    assert ticket.headers == {"content-type": "text/plain", "x-goog-content-length-range": "5,5"}
    signed = ticket.url.partition("X-Goog-SignedHeaders=")[2].partition("&")[0]
    assert signed == "content-type%3Bhost%3Bx-goog-content-length-range"
    assert send(ticket.url, "PUT", b"hello", ticket.headers)[0] == 200
    client.complete_upload(ticket.upload_id)
    assert client.get("k").read() == b"hello"
    client.delete("k")
    check_books(client)


class StubSigner:
    signer_email = "tester@bw.iam.gserviceaccount.com"

    def sign_bytes(self, message: bytes) -> bytes:
        self.message = message
        return b"\x01\x02"


def test_a_google_signature_covers_the_canonical_request() -> None:
    signer = StubSigner()
    now = datetime(2026, 12, 27, 9, 8, 7, tzinfo=UTC)
    headers = {"content-type": "text/plain", "x-goog-content-length-range": "5,5"}
    path = signed_path(signer, "PUT", "storage.googleapis.com", "/b/a%20b", headers, {}, 60, now)
    assert path == GOLDEN_URL
    assert signer.message == GOLDEN_MESSAGE


# What google-cloud-storage 3.18.2 makes of the same request with the same signer.
GOLDEN_URL = (
    "/b/a%20b?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=tester%40bw.iam.gserviceaccount.com%2F2"
    "0261227%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20261227T090807Z&X-Goog-Expires=60&X-Goog-Signe"
    "dHeaders=content-type%3Bhost%3Bx-goog-content-length-range&X-Goog-Signature=0102"
)
GOLDEN_MESSAGE = (
    b"GOOG4-RSA-SHA256\n20261227T090807Z\n20261227/auto/storage/goog4_request\n"
    b"2b057e8e2a262ac2431dbd4fba70c22fa16f33a59505197e8af1a388ad81e505"
)


@pytest.mark.parametrize("kind", ["azblob", "gcs"])
def test_failures_have_the_class_of_the_answer(kind: str, prefix: str, tmp_path: Path) -> None:
    target = need("BW_AZURE_ENDPOINT").removesuffix("/devstoreaccount1") if kind == "azblob" else need("BW_GCS_URL")
    code = {"azblob": {"x-ms-error-code": "ServerBusy"}, "gcs": {}}[kind]
    google = '{"error":{"errors":[{"reason":"%s"}]}}'
    answers: list[tuple[int, dict[str, str], str, str]] = [
        (503, {**code, "Retry-After": "2"}, "", "throttled" if kind == "azblob" else "transient"),
        (500, {}, "", "transient"),
        (401, {}, "", "auth"),
        (403, {}, google % "quotaExceeded", "quota" if kind == "gcs" else "auth"),
        (403, {}, google % "rateLimitExceeded", "throttled" if kind == "gcs" else "auth"),
        (400, {}, "", "invalid"),
        (302, {"Location": "http://127.0.0.1:1/"}, "", "invalid"),
    ]
    rules = [
        {"nth": index + 1, "action": "respond", "status": status, "headers": headers, "body": body}
        for index, (status, headers, body, _) in enumerate(answers)
    ]
    proxy = FaultProxy(target, [*rules, {"nth": len(rules) + 1, "action": "drop-response"}])
    try:
        path = "/devstoreaccount1" if kind == "azblob" else ""
        backend = backend_of(provider_of(kind, prefix, tmp_path, endpoint=proxy.url + path))
        for _, _, _, expected in answers:
            failure = failure_of(lambda: backend.put(f"{prefix}/k", b"x", 1, "a/b", None))
            assert failure.failure_class == expected
            assert failure.retry_after_ms == (2000 if failure.status == 503 else None)
        assert failure_of(lambda: backend.put(f"{prefix}/k", b"x", 1, "a/b", None)).failure_class == "transient"
        # One request each: nothing was repeated or redirected behind the engine's back.
        assert len(proxy.log()) == len(answers) + 1
    finally:
        proxy.close()
    unreachable = "http://127.0.0.1:1/devstoreaccount1"
    backend = backend_of(provider_of(kind, prefix, tmp_path, endpoint=unreachable))
    assert failure_of(lambda: backend.put("k", b"x", 1, "a/b", None)).failure_class == "connect"


def test_a_missing_container_is_not_a_missing_blob(prefix: str) -> None:
    backend = backend_of(azure_provider(prefix, bucket="bw-py-missing"))
    assert failure_of(lambda: backend.head("k", None)).failure_class == "invalid"
    assert not backend.inspect_bucket().exists


@pytest.mark.parametrize("kind", ["azblob", "gcs", "A", "B", "C"])
def test_a_bucket_from_creation_to_deletion(kind: str, prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of(kind, prefix, tmp_path, bucket=unique("bw-py-")))
    assert not backend.inspect_bucket().exists
    backend.create_bucket()
    try:
        assert backend.inspect_bucket().exists
        rule = CorsRule(("https://app.example",), ("GET", "PUT"), ("content-type",), 60)
        if kind == "azblob":
            for call in (lambda: backend.set_cors((rule,)), lambda: backend.expire_staging("s/", 1)):
                assert failure_of(call).status == 501
        elif kind == "C":
            assert failure_of(lambda: backend.set_cors((rule,))).status == 501
        elif kind != "gcs":  # the emulator does not keep CORS and lifecycle rules
            backend.set_cors((rule,))
            assert backend.inspect_bucket().cors == (rule,)
            backend.set_cors(())
            assert backend.inspect_bucket().cors == ()
        if kind in ("A", "B", "C"):
            assert backend.inspect_bucket().staging_expiry_days is None
            backend.expire_staging(f"{prefix}/s/", 2)
            backend.expire_staging(f"{prefix}/s/", 3)
            rules = backend._client().get_bucket_lifecycle_configuration(Bucket=backend._bucket)["Rules"]
            assert [found["Expiration"]["Days"] for found in rules] == [3]
            assert backend.inspect_bucket().staging_expiry_days == 3
        backend.put("k", b"x", 1, "a/b", None)
        assert failure_of(backend.delete_bucket).status in (409, 412)
        assert backend.head("k", None).size == 1
        backend.delete("k", None)
        if kind != "azblob":
            backend.set_versioning(True)
            assert backend.inspect_bucket().versioning is True
    finally:
        backend.delete("k", None)
        for version in backend.versions("k"):
            backend.delete("k", version)
        backend.delete_bucket()
    assert not backend.inspect_bucket().exists


# The directory


@posix
def test_a_directory_never_replaces_a_file_and_leaves_nothing_half_written(prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of("fs", prefix, tmp_path))
    backend.put(f"{prefix}/g/k", b"first", 5, "a/b", None)
    assert failure_of(lambda: backend.put(f"{prefix}/g/k", b"other", 5, "a/b", None)).status == 412
    assert content(backend, f"{prefix}/g/k") == b"first"

    class Breaks:
        def read(self, size: int = -1, /) -> bytes:
            raise RuntimeError("source")

    with pytest.raises(RuntimeError, match="source"):
        backend.put(f"{prefix}/g/broken", Breaks(), 5, "a/b", None)
    assert os.listdir(tmp_path / "store" / prefix / "g") == ["k"]
    assert (tmp_path / "store").stat().st_mode & 0o777 == 0o700
    assert (tmp_path / "store" / prefix / "g" / "k").stat().st_mode & 0o777 == 0o600


@posix
@pytest.mark.parametrize("key", ["../out", "a/../../out", "/etc/passwd", "a//b", "a/./b", "a b", "a\nb", "ä", ""])
def test_a_directory_refuses_keys_that_leave_it(key: str, prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of("fs", prefix, tmp_path))
    for call in (
        lambda: backend.put(key, b"x", 1, "a/b", None),
        lambda: backend.get(key, 0, None, None),
        lambda: backend.delete(key, None),
    ):
        assert failure_of(call).failure_class == "invalid"
    assert not (tmp_path / "out").exists()


@posix
def test_a_directory_follows_no_links(prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of("fs", prefix, tmp_path))
    backend.put("a/k", b"x", 1, "a/b", None)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"secret")
    (tmp_path / "store" / "link").symlink_to(outside)
    (tmp_path / "store" / "a" / "file").symlink_to(outside / "secret")
    for key in ("link/secret", "a/file"):
        with pytest.raises(ProviderFailure):
            backend.get(key, 0, None, None)
    assert backend.head("a/file", None) is None
    with pytest.raises(ProviderFailure):
        backend.put("link/new", b"x", 1, "a/b", None)
    backend.delete("link/secret", None)
    assert [item.key for item in backend.list("", "", 10).items] == ["a/k"]
    assert os.listdir(outside) == ["secret"]


@posix
def test_only_one_of_many_writers_of_a_name_wins(prefix: str, tmp_path: Path) -> None:
    backend = backend_of(provider_of("fs", prefix, tmp_path))
    won: list[int] = []

    def write(number: int) -> None:
        try:
            backend.put(f"{prefix}/g/k", b"%d" % number, 1, "a/b", None)
        except ProviderFailure as failure:
            # The name is taken, or somebody is writing it.
            assert failure.status == 412 or failure.failure_class == "connect"  # noqa: PT017 - in a thread
        else:
            won.append(number)

    threads = [threading.Thread(target=write, args=(number,)) for number in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert content(backend, f"{prefix}/g/k") == b"%d" % won[0]
    assert len(won) == 1


@pytest.mark.parametrize(
    ("fields", "path"),
    [
        ({"driver": "fs"}, "endpoint"),
        ({"driver": "fs", "endpoint": "file://relative/x"}, "endpoint"),
        ({"driver": "fs", "endpoint": "file:///a/../b"}, "endpoint"),
        ({"driver": "fs", "endpoint": "https://x"}, "endpoint"),
        ({"driver": "fs", "endpoint": "file:///a", "bucket": "b"}, "bucket"),
        ({"driver": "azblob", "bucket": "b"}, "endpoint"),
        ({"driver": "azblob", "endpoint": "https://a.example"}, "bucket"),
        ({"driver": "gcs", "endpoint": "https://a.example", "bucket": "b"}, "credentials"),
        ({"driver": "gcs", "endpoint": "http://a.example", "bucket": "b"}, "endpoint"),
        ({"driver": "gcs", "endpoint": "file:///a", "bucket": "b"}, "endpoint"),
    ],
)
def test_fields_of_the_built_in_drivers(fields: dict[str, Any], path: str) -> None:
    with pytest.raises(BucketWeaveError, match=rf"providers\[0\]\.{path}: "):
        parse_config(memory_config({}, providers=[{"id": "x", **fields}]))
