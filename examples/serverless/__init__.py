"""Direct upload and maintenance as serverless functions, with the catalog in Postgres.

    function = Function(load_config)  # at module level, so that a warm instance keeps the client
    handler = function.handler        # behind an HTTP gateway that verifies the user's JWT
    scheduled = function.scheduled    # from a timer

Your application replaces `load_config`, for example
`{"namespace": "app", "providers": [...], "database": {"url": os.environ["DATABASE_URL"]}}`; it returns a new mapping
when something changes. The tables are made by a deploy step, a function only validates them. The events are those of
AWS Lambda behind an HTTP API with a JWT authorizer; replace the reading of them for another platform. The requests
and answers are those of the `http_upload` example, whose `uploads` module this uses.
"""

import base64
import json
import re
import threading
from collections.abc import Callable, Mapping
from typing import Any, Protocol

from http_upload.uploads import answer, complete_upload, create_upload

from bucketweave import Client, ClientConfig

COMPLETE = re.compile(r"/uploads/([0-9a-f]{32})/complete")
RESERVE_MS = 5_000
"""Left of an invocation for opening, reporting and returning."""


class Context(Protocol):
    def get_remaining_time_in_millis(self) -> int: ...


def _response(status: int, document: Mapping[str, Any]) -> dict[str, Any]:
    headers = {"content-type": "application/json", "cache-control": "no-store"}
    return {"statusCode": status, "headers": headers, "body": json.dumps(document)}


class Function:
    def __init__(self, load_config: Callable[[], ClientConfig]) -> None:
        self._load = load_config
        self._lock = threading.Lock()
        self._open: tuple[ClientConfig, Client] | None = None

    def client(self) -> Client:
        """One client while the configuration stays the same. Connections are opened only when they are used."""
        config = self._load()
        with self._lock:
            if self._open is not None and self._open[0] == config:
                return self._open[1]
            # Opened before the old one is closed, so that a bad configuration changes nothing.
            client = Client({**config, "migrations": "validate"})
            self.close()
            self._open = (config, client)
            return client

    def close(self) -> None:
        if self._open is not None:
            self._open[1].close()
            self._open = None

    def handler(self, event: Mapping[str, Any], context: object = None) -> dict[str, Any]:
        request = event["requestContext"]
        user = request.get("authorizer", {}).get("jwt", {}).get("claims", {}).get("sub")
        if not isinstance(user, str) or not user:
            return _response(401, {"error": "UNAUTHENTICATED"})
        if request["http"]["method"] == "POST":
            path = event["rawPath"]
            if path == "/uploads":
                text = event.get("body") or ""
                body = base64.b64decode(text) if event.get("isBase64Encoded") else text.encode()
                return _response(*answer(lambda: create_upload(self.client(), user, body), 201))
            if match := COMPLETE.fullmatch(path):
                return _response(*answer(lambda: complete_upload(self.client(), user, match[1])))
        return _response(404, {"error": "NOT_FOUND"})

    def scheduled(self, event: object, context: Context) -> dict[str, Any]:
        client = self.client()
        budget = context.get_remaining_time_in_millis() - RESERVE_MS
        if budget < 1:
            return {"skipped": "not enough time left"}
        # Nothing new starts after `max_ms`; what runs then has until `timeout_ms`. One at a time: one connection.
        report = client.run_maintenance(max_ms=budget, timeout_ms=budget + RESERVE_MS // 2, concurrency=1)
        return report.to_dict()
