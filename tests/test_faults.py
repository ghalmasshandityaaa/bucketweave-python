"""Every row of the failure table of SPEC section 9, with a proxy between the library and a real store. The proxy's log
shows every request that arrived, so the counts are exact."""

import json
import socket
from collections.abc import Callable
from typing import Any

import pytest
from support import FaultProxy, check_books, memory_config, raw_s3, s3_provider, transfers
from test_put import error_of

from bucketweave import Client

Open = Callable[..., Client]
Proxy = Callable[..., FaultProxy]


@pytest.fixture(params=["A", "B"])
def letter(request: pytest.FixtureRequest) -> str:
    return str(request.param)


@pytest.fixture
def setup(open_client: Open, fault_proxy: Proxy, prefix: str, letter: str) -> Any:
    """Makes a client whose first provider is behind a proxy with the given rules."""
    letters: set[str] = set()

    def make(*rules: dict[str, Any], second: bool = False, **options: Any) -> tuple[Client, FaultProxy]:
        proxy = fault_proxy(letter, *rules)
        other = "B" if letter == "A" else "A"
        providers = [s3_provider(letter, prefix, endpoint=proxy.url, id="first")]
        if second:
            providers.append(s3_provider(other, prefix, id="second"))
        letters.update({letter, other})
        client = open_client(memory_config({}, providers=providers, **options))
        client._engine.sleep = lambda seconds: None
        return client, proxy

    yield make
    for used in letters:
        store, bucket = raw_s3(used), s3_provider(used, prefix)["bucket"]
        for row in store.list_objects_v2(Bucket=bucket, Prefix=f"{prefix}/").get("Contents", []):
            store.delete_object(Bucket=bucket, Key=row["Key"])


def answer(
    status: int, code: str | None = None, message: str = "", nth: int = 1, method: str = "PUT", **headers: str
) -> Any:
    body = f"<Error><Code>{code}</Code><Message>{message}</Message></Error>" if code else ""
    return {
        "method": method,
        "nth": nth,
        "action": "respond",
        "status": status,
        "headers": {
            "Content-Type": "application/xml",
            **{name.replace("_", "-"): value for name, value in headers.items()},
        },
        "body": body,
    }


@pytest.mark.parametrize(
    ("rules", "methods"),
    [
        ([answer(503, "SlowDown")], ["PUT", "PUT"]),
        ([answer(429, Retry_After="7")], ["PUT", "PUT"]),
        ([answer(200, "SlowDown")], ["PUT", "PUT"]),
        ([answer(500, "InternalError")], ["PUT", "HEAD", "PUT"]),
        ([answer(503)], ["PUT", "HEAD", "PUT"]),
        ([answer(400, "RequestTimeout")], ["PUT", "HEAD", "PUT"]),
        ([answer(408)], ["PUT", "HEAD", "PUT"]),
        ([{"method": "PUT", "nth": 1, "action": "drop"}], ["PUT", "HEAD", "PUT"]),
        ([{"method": "PUT", "nth": 1, "action": "drop-response"}], ["PUT", "HEAD"]),
        ([answer(400, "BadDigest")], ["PUT", "PUT"]),
    ],
)
def test_a_write_survives(setup: Any, rules: Any, methods: list[str]) -> None:
    client, proxy = setup(*rules)
    receipt = client.put("k", lambda: [b"bo", b"dy"], size=4)
    assert proxy.methods() == methods
    assert client.get("k").read() == b"body"
    # One key for retries in place; another one after the bytes were found to be wrong.
    keys = {entry["path"] for entry in proxy.log() if entry["method"] == "PUT"}
    assert len(keys) == (2 if rules[0].get("body", "").startswith("<Error><Code>BadDigest") else 1)
    assert receipt.revision == 1
    check_books(client)


@pytest.mark.parametrize(
    ("rule", "methods", "code", "cause"),
    [
        (answer(403, "AccessDenied"), ["PUT"], "PROVIDER_AUTH", "auth"),
        (answer(401), ["PUT"], "PROVIDER_AUTH", "auth"),
        (answer(403, "RequestTimeTooSkewed"), ["PUT"], "PROVIDER_AUTH", "auth"),
        (answer(400, "AuthorizationHeaderMalformed", "<Region>eu</Region>"), ["PUT"], "PROVIDER_AUTH", "auth"),
        (answer(301, "PermanentRedirect"), ["PUT"], "PROVIDER_REJECTED", "invalid"),
        (answer(307, "TemporaryRedirect", Location="http://127.0.0.1:1/"), ["PUT"], "PROVIDER_REJECTED", "invalid"),
        (answer(400, "InvalidArgument"), ["PUT"], "PROVIDER_REJECTED", "invalid"),
        (answer(501, "NotImplemented"), ["PUT"], "UNSUPPORTED", "invalid"),
        (answer(507), ["PUT"], "PROVIDER_QUOTA", "quota"),
        (answer(403, "AccessDenied", "Cannot upload files, storage cap exceeded."), ["PUT"], "PROVIDER_QUOTA", "quota"),
        (answer(503, "SlowDown", nth=0), ["PUT", "PUT"], "THROTTLED", "throttled"),
        (answer(500, nth=0), ["PUT", "HEAD", "PUT", "HEAD"], "PROVIDER_UNAVAILABLE", "transient"),
        ({"action": "drop"}, ["PUT", "HEAD", "HEAD", "HEAD"], "UNCERTAIN", "connect-or-transient"),
    ],
)
def test_a_write_fails(setup: Any, rule: Any, methods: list[str], code: str, cause: str) -> None:
    client, proxy = setup(rule)
    error = error_of(lambda: client.put("k", b"body"))
    assert (error.code, proxy.methods()) == (code, methods)
    assert error.cause
    assert error.cause in cause
    assert not client.exists("k")
    check_books(client)


def test_two_attempts_here_and_one_there(setup: Any) -> None:
    client, proxy = setup(answer(500, nth=0), second=True)
    assert client.put("k", b"body").provider_id == "second"
    assert proxy.methods() == ["PUT", "HEAD", "PUT", "HEAD"]
    assert transfers(client, "cleanup")[0]["final_after"] is not None
    assert client.get("k").read() == b"body"
    check_books(client)


def test_retry_after_moves_on_at_once(setup: Any) -> None:
    client, proxy = setup(answer(429, Retry_After="7"), second=True)
    assert client.put("k", b"body").provider_id == "second"
    assert proxy.methods() == ["PUT"]
    check_books(client)


def test_a_refused_connection(open_client: Open, prefix: str) -> None:
    with socket.socket() as unused:
        unused.bind(("127.0.0.1", 0))
        closed = f"http://127.0.0.1:{unused.getsockname()[1]}"
    providers = [s3_provider("A", prefix, endpoint=closed, id="first"), s3_provider("B", prefix, id="second")]
    client = open_client(memory_config({}, providers=providers))
    assert client.put("k", b"body").provider_id == "second"
    assert transfers(client, "cleanup")[0]["final_after"] is None
    error = error_of(lambda: client.put("k", b"body", providers=["first"], if_absent=True))
    assert error.code == "CONFLICT"
    client.delete("k")
    error = error_of(lambda: client.put("k", b"body", providers=["first"]))
    assert (error.code, error.cause) == ("PROVIDER_UNAVAILABLE", "connect")
    check_books(client)


def test_reading_goes_on_after_a_cut(setup: Any) -> None:
    client, proxy = setup(
        {"method": "GET", "nth": 1, "action": "truncate", "bytes": 100_000},
        {"method": "GET", "nth": 2, "action": "respond", "status": 500},
    )
    data = bytes(range(251)) * 2000
    client.put("k", data)
    assert client.get("k").read() == data
    assert proxy.methods() == ["PUT", "GET", "GET", "GET"]


@pytest.mark.parametrize(
    ("rule", "gets", "code"),
    [
        (answer(500, nth=0, method="GET"), 3, "PROVIDER_UNAVAILABLE"),
        (answer(503, "SlowDown", nth=0, method="GET"), 3, "THROTTLED"),
        (answer(404, "NoSuchKey", nth=0, method="GET"), 1, "ROUTE_UNAVAILABLE"),
        (answer(403, "AccessDenied", nth=0, method="GET"), 1, "PROVIDER_AUTH"),
        ({"method": "GET", "action": "truncate", "bytes": 2}, 3, "PARTIAL_READ"),
        ({"method": "GET", "nth": 1, "action": "corrupt", "offset": 1}, 1, "INTEGRITY"),
    ],
)
def test_a_read_fails(setup: Any, rule: Any, gets: int, code: str) -> None:
    client, proxy = setup(rule)
    client.put("k", b"0123456789")
    assert error_of(lambda: client.get("k").read()).code == code
    assert proxy.methods() == ["PUT"] + ["GET"] * gets


def test_a_delete_without_an_answer(setup: Any) -> None:
    client, proxy = setup({"method": "DELETE", "nth": 1, "action": "drop-response"})
    client.put("k", b"body")
    assert client.delete("k").physical == "pending"
    assert proxy.methods() == ["PUT", "DELETE"]
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_transfers SET next_at = 0 WHERE state = 'pending'"))
    assert client.cleanup().completed == 1
    check_books(client)


def test_an_error_document_in_the_answer_to_a_copy(setup: Any, prefix: str) -> None:
    client, proxy = setup(answer(200, "InternalError", nth=2))
    ticket = client.presign_put("k", size=5, content_type="text/plain")
    from support import send

    assert send(ticket.url, "PUT", b"hello", ticket.headers)[0] == 200
    assert error_of(lambda: client.complete_upload(ticket.upload_id)).code == "PROVIDER_UNAVAILABLE"
    check_books(client)
    client.complete_upload(ticket.upload_id)
    copies = [entry["path"] for entry in proxy.log() if entry["method"] == "PUT"][1:]
    assert len(copies) == len(set(copies)) == 2
    assert client.get("k").read() == b"hello"
    check_books(client)


def test_a_hanging_store_ends_with_the_idle_timeout(setup: Any) -> None:
    client, proxy = setup(
        {"method": "PUT", "nth": 1, "action": "delay", "delayMs": 3000}, timeouts={"attempt_idle_ms": 200}
    )
    receipt = client.put("k", b"body")
    assert receipt.revision == 1
    assert [entry["method"] for entry in proxy.log()][:2] in (["PUT", "HEAD"], ["HEAD", "PUT"])


# Secrets


def test_no_secret_leaves_through_errors_events_logs_or_rows(
    open_client: Open, fault_proxy: Proxy, prefix: str, caplog: Any, tmp_path: Any
) -> None:
    import traceback

    proxy = fault_proxy(
        "C", {"method": "GET", "action": "drop"}, answer(403, "SignatureDoesNotMatch", "SECRETCANARY", nth=0)
    )
    provider = s3_provider("C", prefix, endpoint=proxy.url)
    provider["credentials"] = {
        "access_key_id": "AKIDCANARY",
        "secret_access_key": "SECRETCANARY",
        "session_token": "TOKENCANARY",
    }
    events: list[Any] = []
    path = tmp_path / "c.sqlite3"
    config = memory_config({}, providers=[provider], on_event=events.append, database={"path": str(path)})
    client = open_client(config)
    caplog.set_level("INFO")
    shown: list[str] = [repr(client), repr(client._engine.snapshot.config), json.dumps(client.effective_config())]
    content = b"CONTENT" + b"CANARY"
    error = error_of(lambda: client.put("private-name", content))
    assert (error.code, error.__cause__, error.__context__) == ("PROVIDER_AUTH", None, None)
    shown += [repr(error), json.dumps(error.to_dict()), repr(vars(error)), "".join(traceback.format_exception(error))]
    ticket = client.presign_put("private-name", size=1)
    shown += [repr(ticket), repr(events), repr([event.to_dict() for event in events]), caplog.text]
    client._engine.db.pool.close()
    shown.append("".join(file.read_bytes().decode("latin-1") for file in tmp_path.iterdir()))
    for text in shown:
        assert "CANARY" not in text
        assert "X-Amz-Signature" not in text
    assert "private-name" not in repr(events)
