"""Identifiers, canonical JSON and hashes (SPEC section 2)."""

import base64
import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

from .errors import BucketWeaveError, invalid_argument, invalid_config

NAMESPACE = re.compile(r"[a-z0-9][a-z0-9._-]{0,62}")
IDENTIFIER = re.compile(r"[a-z0-9][a-z0-9_-]{0,62}")
MANAGED_PREFIX = re.compile(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,127}")
MANAGED_KEY = re.compile(r"(.+)/[gs]/[0-9a-f]{32}", re.DOTALL)
SHA256 = re.compile(r"[0-9a-f]{64}")
OPERATION_ID = re.compile(r"[0-9a-f]{32}")
ENDPOINT = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*)://([^/?#]*)([^?#]*)")
MAX_KEY_BYTES = 1024
MAX_SIZE = 2**50
"""Of an object or a bound of a range. Far more than any store takes, and so little that sums of it can be counted."""
LAST = "\U0010ffff"  # never part of a key, so it sorts after every key with the same beginning


def canonical_json(value: Any) -> str:
    # Python orders strings by code point, which is the order of their UTF-8 bytes.
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def sha256_hex(data: str | bytes) -> str:
    return hashlib.sha256(data.encode() if isinstance(data, str) else data).hexdigest()


def is_key(key: object) -> bool:
    if not isinstance(key, str) or not key or "\0" in key or LAST in key:
        return False
    try:
        return len(key.encode()) <= MAX_KEY_BYTES
    except UnicodeEncodeError:
        return False


def check_key(key: object, argument: str = "key") -> str:
    if not is_key(key):
        raise invalid_argument(argument, "must be 1 to 1024 bytes of UTF-8 without U+0000 and U+10FFFF")
    assert isinstance(key, str)
    return key


def is_size(size: object) -> bool:
    return type(size) is int and 0 <= size <= MAX_SIZE


def is_bucket(name: str) -> bool:
    """Everything else is for the provider to decide."""
    try:
        size = len(name.encode())
    except UnicodeEncodeError:
        return False
    return 1 <= size <= 255 and name not in (".", "..") and re.search(r"[/\x00-\x20\x7f]", name) is None


def is_managed_prefix(prefix: str) -> bool:
    segments = prefix.split("/")
    return MANAGED_PREFIX.fullmatch(prefix) is not None and not {"", ".", ".."} & set(segments)


def prefixes_overlap(a: str, b: str) -> bool:
    return f"{a}/".startswith(f"{b}/") or f"{b}/".startswith(f"{a}/")


def published_key(managed_prefix: str, generation: str) -> str:
    return f"{managed_prefix}/g/{generation}"


def staging_key(managed_prefix: str, transfer_id: str) -> str:
    return f"{managed_prefix}/s/{transfer_id}"


def normalize_endpoint(endpoint: str, path: str = "endpoint") -> str:
    match = ENDPOINT.fullmatch(endpoint)
    if match is None:
        raise invalid_config(path, "must be a URL with a scheme and without query or fragment")
    scheme, authority, rest = match[1].lower(), match[2].lower(), match[3].rstrip("/")
    if "@" in authority:
        raise invalid_config(path, "must not hold user info")
    default_port = {"http": ":80", "https": ":443"}.get(scheme)
    if default_port:
        authority = authority.removesuffix(default_port)
        if authority.endswith(default_port):
            raise invalid_config(path, "must not have two ports")
    if scheme != "file" and (not authority or authority.startswith(":")):
        raise invalid_config(path, "must name a host")
    return f"{scheme}://{authority}{rest}"


def fingerprint(driver: str, endpoint: str, region: str, bucket: str, managed_prefix: str) -> str:
    return sha256_hex("\n".join(("bwfp1", driver, endpoint, region, bucket, managed_prefix)))


def place(driver: str, endpoint: str, bucket: str) -> str:
    """The bucket of a target, which is the same for targets with different managed prefixes. Without the region,
    because many stores ignore it, and two spellings must not make two places."""
    return sha256_hex("\n".join(("bwpl1", driver, endpoint, bucket)))


def prefix_in(key: str) -> str | None:
    """The managed prefix of a key that has the form of those which the library makes."""
    match = MANAGED_KEY.fullmatch(key)
    return match[1] if match else None


def key_hash(namespace: str, key: str) -> str:
    return sha256_hex(f"bwkh1\n{namespace}\n{key}")[:16]


def idempotency_key(operation: str, token: str) -> str:
    return sha256_hex(f"{operation}\n{token}")


def request_document(
    operation: str,
    key: str,
    size: int,
    content_type: str,
    metadata: Mapping[str, str],
    tags: Mapping[str, str],
    sha256: str | None,
) -> str:
    document: dict[str, Any] = {
        "contentType": content_type,
        "key": key,
        "metadata": dict(metadata),
        "op": operation,
        "size": str(size),
        "tags": dict(tags),
    }
    if sha256 is not None:
        document["sha256"] = sha256
    return canonical_json(document)


def copy_document(
    operation: str,
    key: str,
    *,
    source: str | None = None,
    source_generation: str | None = None,
    content_type: str | None = None,
    metadata: Mapping[str, str] | None = None,
    tags: Mapping[str, str] | None = None,
) -> str:
    """What the fingerprint of a copy, move or restore covers: what the caller passed, and nothing of the source."""
    document: dict[str, Any] = {"key": key, "op": operation}
    if operation != "restore":
        document |= {"metadataDirective": "preserve" if metadata is None else "replace", "source": source}
    passed = {"contentType": content_type, "metadata": metadata, "sourceGeneration": source_generation, "tags": tags}
    return canonical_json(document | {name: value for name, value in passed.items() if value is not None})


def encode_cursor(namespace: str, prefix: str, delimiter: str, after: str) -> str:
    text = canonical_json({"a": after, "d": delimiter, "n": namespace, "p": prefix, "v": 1})
    return base64.urlsafe_b64encode(text.encode()).rstrip(b"=").decode()


def decode_cursor(cursor: str, namespace: str, prefix: str, delimiter: str) -> str:
    """The position in the cursor. Valid only if the same position encodes to the same text for this request."""
    after = None
    try:
        document = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        after = document.get("a") if isinstance(document, dict) else None
        valid = isinstance(after, str) and encode_cursor(namespace, prefix, delimiter, after) == cursor
    except (ValueError, RecursionError):  # also bad base64, bad UTF-8 and lone surrogates
        valid = False
    if not valid:
        raise BucketWeaveError("INVALID_CURSOR")
    assert isinstance(after, str)
    return after


def resolve_range(size: int, *, start: int | None = None, end: int | None = None, suffix: int | None = None) -> range:
    """The bytes of an object of `size` that a request covers. `end` is inclusive."""
    first, last = 0, size - 1
    if suffix is not None:
        first = max(0, size - suffix) if suffix > 0 else size
    else:
        first = start or 0
        if end is not None:
            last = min(end, last)
            if end < first:
                raise BucketWeaveError("INVALID_RANGE")
    if first < 0 or first >= size:
        raise BucketWeaveError("INVALID_RANGE")
    return range(first, last + 1)
