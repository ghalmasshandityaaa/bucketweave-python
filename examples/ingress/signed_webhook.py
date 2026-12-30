"""A signed webhook: the signature is checked over the exact body, and 2xx is answered only once it is persisted.

The application replaces the secret (one per sender, with its own `source`), the clock and the server: `receive` is a
plain function for any framework. The sender puts a unique `id` in the signed body, sends again after anything but
2xx and 422, and signs each attempt anew.
"""

from collections.abc import Callable
from http.server import BaseHTTPRequestHandler

from bucketweave import webhook
from ingress.handler import Ingress, Outcome

MAX_BODY = 10 * 1024 * 1024
STATUS = {Outcome.DONE: 200, Outcome.RETRY: 503, Outcome.POISON: 422}


def receive(ingress: Ingress, secret: str, header: str | None, body: bytes, *, source: str, now: int) -> int:
    """The status to answer. `header` is `bw-signature`, `body` exactly the bytes that arrived, `now` milliseconds."""
    if not webhook.verify(secret, body, header, now):
        return 401
    return STATUS[ingress.receive(source, body)]


def handler(
    ingress: Ingress, secret: str, *, source: str, now: Callable[[], int], max_body: int = MAX_BODY
) -> type[BaseHTTPRequestHandler]:
    """For `http.server.ThreadingHTTPServer(address, handler(...))`."""

    class Handler(BaseHTTPRequestHandler):
        timeout = 30

        def do_POST(self) -> None:
            length = self.headers.get("content-length", "")
            if not length.isdecimal():
                status = 411
            elif int(length) > max_body:
                status = 413
            else:
                body = self.rfile.read(int(length))
                header = self.headers.get(webhook.HEADER)
                status = receive(ingress, secret, header, body, source=source, now=now())
            self.send_response(status)
            self.send_header("content-length", "0")
            self.end_headers()

    return Handler
