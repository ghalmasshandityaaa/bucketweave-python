"""The direct upload example: its handlers against a store in memory, and its page in a browser against a real S3."""

import json
import os
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from http_upload import App, Request, Response, Session, cors_rule, server
from support import Memory, memory_config, raw_s3, s3_provider, unique

from bucketweave import BucketWeaveError, Client

SESSIONS = {"cookie-alice": Session("alice", "csrf-alice"), "cookie-bob": Session("bob", "csrf-bob")}


@pytest.fixture
def app(client: Client) -> App:
    return App(client, SESSIONS.get)


def call(app: App, path: str, body: object = None, *, user: str = "alice", token: str | None = None) -> Response:
    headers = {"cookie": f"session=cookie-{user}", "x-csrf-token": f"csrf-{user}" if token is None else token}
    text = b"" if body is None else json.dumps(body).encode()
    return app.handle(Request("POST", path, headers, text))


def ticket(app: App, size: int = 4) -> dict[str, Any]:
    response = call(app, "/uploads", {"size": size, "contentType": "image/png"})
    assert response.status == 201, response.body
    made: dict[str, Any] = json.loads(response.body)
    return made


def put_at_provider(store: Memory, url: str, data: bytes) -> None:
    store.objects[url.removeprefix("mem:").partition("?")[0]] = (data, "image/png")


def test_the_key_is_below_the_users_prefix_and_the_answer_comes_from_the_receipt(
    app: App, client: Client, store: Memory
) -> None:
    made = ticket(app)
    complete = f"/uploads/{made['uploadId']}/complete"
    assert call(app, complete).status == 409  # nothing uploaded yet
    put_at_provider(store, made["url"], b"abcd")

    response = call(app, complete, {"key": "users/bob/evil", "size": 999})
    assert response.status == 200
    stored = json.loads(response.body)
    assert stored["key"].startswith("users/alice/")
    assert (stored["size"], stored["contentType"]) == (4, "image/png")
    assert client.get(stored["key"]).read() == b"abcd"
    assert call(app, complete).body == response.body  # repeated


def test_another_user_cannot_complete_an_upload(app: App, client: Client, store: Memory) -> None:
    made = ticket(app)
    put_at_provider(store, made["url"], b"abcd")
    response = call(app, f"/uploads/{made['uploadId']}/complete", user="bob")
    assert (response.status, json.loads(response.body)) == (404, {"error": "NOT_FOUND"})
    assert client.list().objects == ()


def test_a_file_of_another_size_is_not_published(app: App, client: Client, store: Memory) -> None:
    made = ticket(app, size=4)
    put_at_provider(store, made["url"], b"abcdefgh")
    response = call(app, f"/uploads/{made['uploadId']}/complete")
    assert (response.status, json.loads(response.body)) == (422, {"error": "INTEGRITY"})
    assert client.list().objects == ()


@pytest.mark.parametrize(
    ("body", "status"),
    [
        ({"size": 4, "contentType": "text/html"}, 415),
        ({"size": 6 * 2**20, "contentType": "image/png"}, 400),
        ({"size": True, "contentType": "image/png"}, 400),
        ([1], 400),
        ({"size": 4, "contentType": "image/png", "padding": "x" * 2000}, 413),
    ],
)
def test_requests_outside_the_allow_list_get_no_ticket(app: App, body: object, status: int) -> None:
    assert call(app, "/uploads", body).status == status


@pytest.mark.parametrize("token", ["", "csrf-bob", "csrf-alicé"])
def test_a_post_without_the_token_of_the_session_is_refused(app: App, store: Memory, token: str) -> None:
    made = ticket(app)
    put_at_provider(store, made["url"], b"abcd")
    assert call(app, "/uploads", {"size": 4, "contentType": "image/png"}, token=token).status == 403
    assert call(app, f"/uploads/{made['uploadId']}/complete", token=token).status == 403


def test_without_a_session_there_is_nothing(app: App) -> None:
    for request in (Request("GET", "/session", {}), Request("POST", "/uploads", {"cookie": "session=other"}, b"{}")):
        assert app.handle(request).status == 401


def test_the_ticket_is_refused_when_the_authorizer_says_no(open_client: Callable[..., Client], store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, authorizer=lambda request: request.principal == "bob"))
    response = call(App(client, SESSIONS.get), "/uploads", {"size": 4, "contentType": "image/png"})
    assert (response.status, json.loads(response.body)) == (403, {"error": "ACCESS_DENIED"})


@pytest.fixture
def cors_bucket(prefix: str, tmp_path: Path) -> Iterator[Client]:
    """A client with a bucket of its own on store A, removed afterwards."""
    bucket = unique("bw-cors-")
    config: Any = {
        "namespace": "app",
        "database": {"path": str(tmp_path / "routes.sqlite3")},
        "providers": [s3_provider("A", prefix, bucket=bucket)],
    }
    with Client(config) as client:
        client.admin.create_bucket("a")
        try:
            yield client
        finally:
            plain = raw_s3("A")
            for found in plain.list_objects_v2(Bucket=bucket).get("Contents", []):
                plain.delete_object(Bucket=bucket, Key=found["Key"])
            client.admin.delete_empty_bucket("a")


def test_the_page_uploads_a_file_from_a_browser(cors_bucket: Client) -> None:
    from playwright.sync_api import Error, expect, sync_playwright

    web = server(App(cors_bucket, SESSIONS.get), ("127.0.0.1", 0))
    thread = threading.Thread(target=web.serve_forever)
    thread.start()
    try:
        origin = f"http://127.0.0.1:{web.server_address[1]}"
        cors_bucket.admin.set_cors("a", [cors_rule(origin)])
        with sync_playwright() as playwright:
            try:
                browser = playwright.chromium.launch()
            except Error as error:
                reason = f"no browser: run `uv run playwright install chromium` ({error.message.splitlines()[0]})"
                if os.environ.get("BW_REQUIRE_INTEGRATION") == "1":
                    pytest.fail(reason)
                pytest.skip(reason)
            context = browser.new_context()
            context.add_cookies([{"name": "session", "value": "cookie-alice", "url": origin}])
            page = context.new_page()
            page.goto(origin)
            data = b"\x89PNG\r\n\x1a\n" + os.urandom(2000)
            page.set_input_files("#file", files={"name": "a.png", "mimeType": "image/png", "buffer": data})
            page.click("button")
            expect(page.locator("#status")).to_contain_text(f"({len(data)} bytes)")
            browser.close()
        (stored,) = cors_bucket.list(prefix="users/alice/").objects
        assert cors_bucket.get(stored.key).read() == data
        with pytest.raises(BucketWeaveError, match="NOT_FOUND"):
            cors_bucket.head("a.png")
        cors_bucket.delete(stored.key)
    finally:
        web.shutdown()
        web.server_close()
        thread.join()
