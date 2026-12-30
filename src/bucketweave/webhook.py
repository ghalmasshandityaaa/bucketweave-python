"""Signed webhooks: `bw-signature: t=<ms>,v1=<hex>`, an HMAC-SHA256 over the time and the exact body."""

import hashlib
import hmac
import re

HEADER = "bw-signature"
TOLERANCE_MS = 300_000
_FORM = re.compile(r"t=([0-9]{1,15}),v1=([0-9a-f]{64})")


def sign(secret: str, body: bytes, now: int) -> str:
    """The value of the header. `now` in milliseconds."""
    mac = hmac.new(secret.encode(), f"{now}.".encode() + body, hashlib.sha256)
    return f"t={now},v1={mac.hexdigest()}"


def verify(secret: str, body: bytes, header: str | None, now: int, tolerance_ms: int = TOLERANCE_MS) -> bool:
    """Whether the holder of the secret sent exactly this body, not long ago.

    Within the tolerance a request can be sent again, so also remember the id of the event.
    """
    match = _FORM.fullmatch(header or "")
    if match is None or abs(now - int(match[1])) > tolerance_ms:
        return False
    return hmac.compare_digest(sign(secret, body, int(match[1])), header or "")
