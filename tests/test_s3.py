"""Against real S3 servers: the row in the catalog, the object in the store, and what a browser may do with a ticket."""

import base64
import datetime
import hashlib
import http.server
import io
import ssl
import threading
import time
import tracemalloc
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from support import check_books, memory_config, raw_s3, s3_provider, send, transfers
from test_put import error_of

from bucketweave import Client
from bucketweave.adapters import s3
from bucketweave.domain.config import parse_config

Open = Callable[..., Client]
STORES = ["A", "B", "C"]


def keys_below(letter: str, prefix: str, bucket: str | None = None) -> list[str]:
    config = s3_provider(letter, prefix)
    rows = raw_s3(letter).list_objects_v2(Bucket=bucket or config["bucket"], Prefix=f"{prefix}/").get("Contents", [])
    return [row["Key"] for row in rows]


@pytest.fixture(params=STORES)
def letter(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
def client(open_client: Open, letter: str, prefix: str) -> Client:
    return open_client(memory_config({}, providers=[s3_provider(letter, prefix)]))


def test_an_object_from_put_to_delete(client: Client, letter: str, prefix: str) -> None:
    data = bytes(range(256)) * 2000
    for body in (data, lambda: io.BytesIO(data), [data[:7], data[7:]]):
        receipt = client.put("ordner/ü.bin", body, size=len(data), content_type="application/x-test")
        [key] = keys_below(letter, prefix)
        assert key == f"{prefix}/g/{receipt.generation}"
        found = raw_s3(letter).get_object(Bucket=s3_provider(letter, prefix)["bucket"], Key=key)
        assert (found["Body"].read(), found["ContentType"], found["Metadata"]) == (data, "application/x-test", {})
        [row] = client._engine.db.read(
            lambda tx: tx.rows("SELECT physical_key, size, sha256, etag, revision FROM bucketweave_routes")
        )
        assert row == (key, len(data), hashlib.sha256(data).hexdigest(), receipt.etag, receipt.revision)
    assert client.get("ordner/ü.bin").read() == data
    assert client.get("ordner/ü.bin", start=5, end=300_000).read() == data[5:300_001]
    assert client.get("ordner/ü.bin", suffix=3).read() == data[-3:]
    assert client.head("ordner/ü.bin", verify=True).size == len(data)
    link = client.presign_get("ordner/ü.bin", response_content_disposition='attachment; filename="a b.bin"')
    assert send(link.url) == (200, data)
    assert client.delete("ordner/ü.bin").physical == "deleted"
    assert keys_below(letter, prefix) == []
    assert send(link.url)[0] == 404
    check_books(client)


def test_an_empty_object(client: Client) -> None:
    client.put("empty", io.BytesIO(b""), size=0)
    assert client.get("empty").read() == b""
    client.delete("empty")


def test_a_ticket_as_a_browser_uses_it(client: Client, letter: str, prefix: str) -> None:
    digest = hashlib.sha256(b"hello").hexdigest()
    ticket = client.presign_put("k", size=5, content_type="text/plain", sha256=digest, metadata={"by": "ann"})
    signed = ticket.url.partition("X-Amz-SignedHeaders=")[2].partition("&")[0].split("%3B")
    assert {"content-length", "content-type", "host", "x-amz-checksum-sha256"} <= set(signed)
    assert ("x-amz-copy-source-if-match" in signed) == (letter == "C")
    headers = dict(ticket.headers)
    assert send(ticket.url, "PUT", b"hello!", headers)[0] >= 400  # another length
    assert send(ticket.url, "PUT", b"hellO", headers)[0] >= 400  # another content
    assert send(ticket.url, "PUT", b"hello", {**headers, "content-type": "text/html"})[0] >= 400
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "NOT_UPLOADED"
    assert send(ticket.url, "PUT", b"hello", headers)[0] == 200
    receipt = client.complete_upload(ticket.upload_id)
    assert (receipt.sha256, client.get("k").read()) == (digest, b"hello")
    raw = raw_s3(letter).head_object(
        Bucket=s3_provider(letter, prefix)["bucket"], Key=f"{prefix}/g/{receipt.generation}"
    )
    assert (raw["ContentType"], raw["Metadata"]) == ("text/plain", {})
    check_books(client)
    client.delete("k")
    for key in keys_below(letter, prefix):
        raw_s3(letter).delete_object(Bucket=s3_provider(letter, prefix)["bucket"], Key=key)


def test_nothing_changes_published_bytes(client: Client, letter: str, prefix: str) -> None:
    """The ticket has no checksum, so its holder can upload other bytes of the same length as long as it is valid."""
    ticket = client.presign_put("k", size=5, content_type="text/plain")
    headers = dict(ticket.headers)
    assert send(ticket.url, "PUT", b"first", headers)[0] == 200
    client.complete_upload(ticket.upload_id)
    assert send(ticket.url, "PUT", b"other", headers)[0] == 200
    assert client.complete_upload(ticket.upload_id).replayed
    assert client.get("k").read() == b"first"
    # Nor can the ticket copy an object that its holder must not see.
    victim = client.put("victim", b"vvvvv", content_type="text/plain")
    bucket = s3_provider(letter, prefix)["bucket"]
    stolen = client.presign_put("stolen", size=5, content_type="text/plain")
    source = {"x-amz-copy-source": f"/{bucket}/{prefix}/g/{victim.generation}"}
    assert send(stolen.url, "PUT", b"mine!", {**stolen.headers, **source})[0] >= 400
    assert error_of(lambda: client.complete_upload(stolen.upload_id)).code == "NOT_UPLOADED"
    client.abort_upload(stolen.upload_id)
    check_books(client)
    for key in keys_below(letter, prefix):
        raw_s3(letter).delete_object(Bucket=bucket, Key=key)


def test_a_versioned_bucket(open_client: Open, letter: str, prefix: str) -> None:
    fields = {"bucket": "bw-versioned", "capabilities": {"versionedBucket": True}}
    client = open_client(memory_config({}, providers=[s3_provider(letter, prefix, **fields)]))
    client.put("k", b"one")
    client.put("k", b"two")
    assert client.get("k").read() == b"two"
    assert client.head("k", verify=True).size == 3
    assert client.delete("k").physical == "deleted"
    left = raw_s3(letter).list_object_versions(Bucket="bw-versioned", Prefix=f"{prefix}/")
    assert (left.get("Versions", []), left.get("DeleteMarkers", [])) == ([], [])
    check_books(client)


def test_wrong_credentials_and_a_missing_bucket(open_client: Open, letter: str, prefix: str) -> None:
    provider = s3_provider(letter, prefix)
    provider["credentials"] = {**provider["credentials"], "secret_access_key": "SECRETCANARY"}
    client = open_client(memory_config({}, providers=[provider]))
    error = error_of(lambda: client.put("k", b"x"))
    assert (error.code, error.cause, error.retryable) == ("PROVIDER_AUTH", "auth", False)
    if letter != "A":  # SeaweedFS creates a missing bucket
        client = open_client(memory_config({}, providers=[s3_provider(letter, prefix, bucket="bw-py-missing")]))
        assert error_of(lambda: client.put("k", b"x")).code == "PROVIDER_REJECTED"


def test_credentials_from_a_function(open_client: Open, prefix: str, monkeypatch: pytest.MonkeyPatch) -> None:
    provider = s3_provider("A", prefix)
    real, asked = provider["credentials"], []

    def credentials() -> Any:
        asked.append(1)
        return {**real, "expires_at": int(datetime.datetime.now().timestamp() * 1000) + 90_000}

    provider["credentials"] = credentials
    client = open_client(memory_config({}, providers=[provider]))
    client.put("k", b"x")
    client.delete("k")
    client.put("k", b"x")
    assert asked == [1]
    link = client.presign_get("k", expires_in=3600)
    assert "X-Amz-Expires=3600" not in link.url  # not longer than the credentials live
    client.delete("k")

    # Without an expiry the answer is kept for 5 minutes, and only one thread asks.
    now, asked = [1000.0], []

    def forever() -> Any:
        asked.append(1)
        time.sleep(0.05)
        return real

    monkeypatch.setattr(time, "time", lambda: now[0])
    source = s3.CredentialsSource(
        parse_config(memory_config({}, providers=[{**provider, "credentials": forever}])).providers[0]
    )
    with ThreadPoolExecutor(8) as threads:
        list(threads.map(lambda _: source.current(), range(20)))
    assert asked == [1]
    for later, times in ((299, 1), (301, 2)):
        now[0] = 1000.0 + later
        source.current()
        assert len(asked) == times
    monkeypatch.undo()

    def broken() -> Any:
        raise RuntimeError("SECRETCANARY")

    provider["credentials"] = broken
    client = open_client(memory_config({}, providers=[provider]))
    error = error_of(lambda: client.put("k", b"x"))
    assert (error.code, "CANARY" in repr(error)) == ("PROVIDER_AUTH", False)
    assert error_of(lambda: client.presign_put("k", size=1)).code == "PROVIDER_AUTH"
    check_books(client)


def test_a_large_body_needs_little_memory(open_client: Open, prefix: str) -> None:
    client = open_client(memory_config({}, providers=[s3_provider("A", prefix)]))
    piece, count = b"0123456789abcdef" * 65536, 200

    def body() -> Iterator[bytes]:
        for _ in range(count):
            yield piece

    client.put("warm", b"up")  # boto3 loads its model of S3
    tracemalloc.start()
    try:
        receipt = client.put("large", body, size=count * len(piece))
        read = sum(len(chunk) for chunk in client.get("large"))
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
    assert read == receipt.size == 200 * 1024 * 1024
    assert peak < 16 * 1024 * 1024
    client.delete("warm")
    client.delete("large")


def test_the_environment_of_the_machine_has_no_effect(open_client: Open, prefix: str, monkeypatch: Any) -> None:
    for name, value in {
        "AWS_PROFILE": "missing",
        "AWS_ACCESS_KEY_ID": "other",
        "AWS_SECRET_ACCESS_KEY": "other",
        "AWS_ENDPOINT_URL_S3": "http://127.0.0.1:1",
        "AWS_REQUEST_CHECKSUM_CALCULATION": "when_supported",
        "HTTP_PROXY": "http://127.0.0.1:1",
        "http_proxy": "http://127.0.0.1:1",
    }.items():
        monkeypatch.setenv(name, value)
    client = open_client(memory_config({}, providers=[s3_provider("A", prefix)]))
    client.put("k", b"x")
    assert client.get("k").read() == b"x"
    client.delete("k")


# HTTPS


def certificate(directory: Path) -> tuple[Path, Path]:
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.datetime.now(datetime.UTC)
    made = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(1)
        .not_valid_before(now - datetime.timedelta(days=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    cert_file, key_file = directory / "cert.pem", directory / "key.pem"
    cert_file.write_bytes(made.public_bytes(serialization.Encoding.PEM))
    key_file.write_bytes(
        key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption())
    )
    return cert_file, key_file


@pytest.fixture
def https(tmp_path: Path) -> Iterator[tuple[str, Path, list[Any]]]:
    """A server that takes one kind of request and notes its headers."""
    cert_file, key_file = certificate(tmp_path)
    seen: list[Any] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_PUT(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            seen.append((dict(self.headers.items()), body))
            self.send_response(200)
            self.send_header("ETag", f'"{hashlib.md5(body).hexdigest()}"')
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *_: Any) -> None:
            pass

    class Quiet(http.server.ThreadingHTTPServer):
        def handle_error(self, *_: Any) -> None:  # a client that does not trust the certificate hangs up
            pass

    server = Quiet(("127.0.0.1", 0), Handler)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert_file, key_file)
    server.socket = context.wrap_socket(server.socket, server_side=True, do_handshake_on_connect=False)
    thread = threading.Thread(target=server.serve_forever, args=(0.01,))
    thread.start()
    yield f"https://localhost:{server.server_port}", cert_file, seen
    server.shutdown()
    thread.join()
    server.server_close()


def tls_provider(endpoint: str, **fields: Any) -> dict[str, Any]:
    return {
        "id": "tls",
        "preset": "s3-compatible",
        "endpoint": endpoint,
        "bucket": "b",
        "capabilities": {"etagMd5": True, "checksumSha256": True},
        "credentials": {"access_key_id": "AKIDCANARY", "secret_access_key": "SECRETCANARY"},
        **fields,
    }


def test_streams_over_https_are_sent_once_and_unsigned(open_client: Open, https: Any) -> None:
    endpoint, ca_file, seen = https
    client = open_client(memory_config({}, providers=[tls_provider(endpoint, tls={"ca_file": str(ca_file)})]))
    client.put("k", iter([b"he", b"llo"]), size=5)
    client.put("k2", lambda: [b"hello"], size=5, sha256=hashlib.sha256(b"hello").hexdigest())
    for headers, body in seen:
        lower = {name.lower(): value for name, value in headers.items()}
        assert (body, lower["content-length"], lower["x-amz-content-sha256"]) == (b"hello", "5", "UNSIGNED-PAYLOAD")
        assert "transfer-encoding" not in lower
        assert "x-amz-trailer" not in lower
    checksum = {name.lower(): value for name, value in seen[1][0].items()}["x-amz-checksum-sha256"]
    assert base64.b64decode(checksum) == hashlib.sha256(b"hello").digest()


def test_a_certificate_that_is_not_trusted(open_client: Open, https: Any) -> None:
    endpoint, _, seen = https
    client = open_client(memory_config({}, providers=[tls_provider(endpoint)]))
    error = error_of(lambda: client.put("k", b"hello"))
    assert (error.code, error.cause, seen) == ("PROVIDER_AUTH", "auth", [])
    assert transfers(client, "put")[0]["attempt"] == 1
