"""The two server steps of a direct upload for one authenticated user, without any web framework.

Replace ALLOWED with the types and sizes your application accepts. The user id must come from your authentication,
never from the request.
"""

import json
import uuid
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import quote

from bucketweave import BucketWeaveError, Client

ALLOWED: Mapping[str, int] = {"image/png": 5 * 2**20, "image/jpeg": 5 * 2**20, "application/pdf": 20 * 2**20}
"""Content type to the largest size in bytes."""
MAX_REQUEST_BYTES = 1024
STATUS: Mapping[str, int] = {
    "ACCESS_DENIED": 403,
    "NOT_FOUND": 404,
    "NOT_UPLOADED": 409,
    "CONFLICT": 409,
    "IN_PROGRESS": 409,
    "EXPIRED": 410,
    "INTEGRITY": 422,
    "CONTENT_REJECTED": 422,
}


class Refused(Exception):
    def __init__(self, status: int, code: str) -> None:
        super().__init__(code)
        self.status = status
        self.code = code


def answer(work: Callable[[], dict[str, Any]], status: int = 200) -> tuple[int, dict[str, Any]]:
    """The status and JSON document of a request. An error answer holds the stable code and nothing else."""
    try:
        return status, work()
    except Refused as refused:
        return refused.status, {"error": refused.code}
    except BucketWeaveError as error:
        return STATUS.get(error.code, 503 if error.retryable else 500), {"error": error.code}


def create_upload(client: Client, user: str, body: bytes) -> dict[str, Any]:
    """A ticket for `{"size": ..., "contentType": ...}`. The server chooses the key, below the user's own prefix."""
    if len(body) > MAX_REQUEST_BYTES:
        raise Refused(413, "INVALID_ARGUMENT")
    try:
        asked = json.loads(body)
    except (ValueError, RecursionError):
        raise Refused(400, "INVALID_ARGUMENT") from None
    if not isinstance(asked, dict):
        raise Refused(400, "INVALID_ARGUMENT")
    size, content_type = asked.get("size"), asked.get("contentType")
    if not isinstance(content_type, str) or content_type not in ALLOWED:
        raise Refused(415, "INVALID_ARGUMENT")
    if type(size) is not int or not 0 < size <= ALLOWED[content_type]:
        raise Refused(400, "INVALID_ARGUMENT")
    key = f"users/{quote(user, safe='')}/{uuid.uuid4().hex}"
    ticket = client.presign_put(key, size=size, content_type=content_type, caller_scope=f"user:{user}", principal=user)
    return ticket.to_dict()


def complete_upload(client: Client, user: str, upload_id: str) -> dict[str, Any]:
    """Publish what arrived. The answer comes from the receipt; nothing the browser says about its upload is used."""
    receipt = client.complete_upload(upload_id, caller_scope=f"user:{user}", principal=user)
    return {
        "key": receipt.key,
        "size": receipt.size,
        "contentType": receipt.content_type,
        "generation": receipt.generation,
    }
