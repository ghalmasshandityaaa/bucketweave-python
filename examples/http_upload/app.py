"""Direct upload over HTTP: a session cookie says who asks, and a token header stops cross-site requests.

The routes are `GET /` (the page), `GET /session` (the CSRF token), `POST /uploads` and
`POST /uploads/<id>/complete`. The browser itself sends the file to the provider, so the bucket needs `cors_rule`.

Your application replaces `session_of` with its own sessions and login, and serves this behind HTTPS with a session
cookie that is `HttpOnly`, `Secure` and `SameSite=Lax`.
"""

import hmac
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from bucketweave import Client
from bucketweave.ports import CorsRule

from .uploads import MAX_REQUEST_BYTES, answer, complete_upload, create_upload

PAGE = Path(__file__).with_name("index.html")
COMPLETE = re.compile(r"/uploads/([0-9a-f]{32})/complete")


@dataclass(frozen=True)
class Session:
    user: str
    csrf_token: str = field(repr=False)
    """Random and made with the session."""


@dataclass(frozen=True)
class Request:
    method: str
    path: str
    headers: Mapping[str, str]
    """Names in lower case."""
    body: bytes = b""


@dataclass(frozen=True)
class Response:
    status: int
    headers: Mapping[str, str]
    body: bytes


def cors_rule(origin: str) -> CorsRule:
    """What the bucket has to allow. Set it once, with an administrative client: `client.admin.set_cors(id, [rule])`."""
    return CorsRule((origin,), ("PUT",), ("content-type", "x-amz-copy-source-if-match"), 3600)


def _json(status: int, document: Mapping[str, Any]) -> Response:
    headers = {"Content-Type": "application/json", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff"}
    return Response(status, headers, json.dumps(document).encode())


class App:
    def __init__(self, client: Client, session_of: Callable[[str], Session | None]) -> None:
        self._client = client
        self._session_of = session_of

    def handle(self, request: Request) -> Response:
        if (request.method, request.path) == ("GET", "/"):
            headers = {"Content-Type": "text/html; charset=utf-8", "Content-Security-Policy": "frame-ancestors 'none'"}
            return Response(200, headers, PAGE.read_bytes())
        session = self._session(request)
        if session is None:
            return _json(401, {"error": "UNAUTHENTICATED"})
        if (request.method, request.path) == ("GET", "/session"):
            return _json(200, {"csrfToken": session.csrf_token})
        if request.method == "POST":
            token = request.headers.get("x-csrf-token", "")
            if not hmac.compare_digest(token.encode(), session.csrf_token.encode()):
                return _json(403, {"error": "CSRF"})
            if request.path == "/uploads":
                return _json(*answer(lambda: create_upload(self._client, session.user, request.body), 201))
            if match := COMPLETE.fullmatch(request.path):
                return _json(*answer(lambda: complete_upload(self._client, session.user, match[1])))
        return _json(404, {"error": "NOT_FOUND"})

    def _session(self, request: Request) -> Session | None:
        try:
            cookie = SimpleCookie(request.headers.get("cookie", "")).get("session")
        except CookieError:
            return None
        return self._session_of(cookie.value) if cookie else None


def server(app: App, address: tuple[str, int] = ("127.0.0.1", 8000)) -> ThreadingHTTPServer:
    """`server(app).serve_forever()` for local use."""

    class Handler(BaseHTTPRequestHandler):
        timeout = 30

        def do_GET(self) -> None:
            length = self.headers.get("content-length", "0")
            if not (length.isascii() and length.isdigit()) or int(length) > MAX_REQUEST_BYTES:
                self.send_error(413)
                return
            headers = {name.lower(): value for name, value in self.headers.items()}
            body = self.rfile.read(int(length))
            response = app.handle(Request(self.command, urlsplit(self.path).path, headers, body))
            self.send_response(response.status)
            for name, value in response.headers.items():
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(response.body)))
            self.end_headers()
            self.wfile.write(response.body)

        do_POST = do_GET

    return ThreadingHTTPServer(address, Handler)
