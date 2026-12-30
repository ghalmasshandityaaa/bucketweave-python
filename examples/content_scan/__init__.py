"""A `content_policy` that asks ClamAV before an upload becomes visible (clamd `INSTREAM` over TCP).

    Client({..., "content_policy": ClamAV("clamd.internal")})

Only the answer `stream: OK` publishes. A found signature rejects (`CONTENT_REJECTED`). Everything else raises, so the
library publishes nothing (`CONTENT_CHECK_FAILED`). Your application supplies the address of its clamd, on a private
network because the protocol has no authentication, and sets clamd's `StreamMaxLength` to its largest upload.
"""

import socket
import struct
from dataclasses import dataclass

from bucketweave import ContentCandidate

CHUNK = 1 << 16
MAX_REPLY = 4096


class ScanError(Exception):
    """clamd did not give a verdict."""


@dataclass(frozen=True)
class ClamAV:
    host: str
    port: int = 3310
    timeout: float = 30.0
    """Seconds for each step on the connection. The deadline of the whole operation is the client's `timeout_ms`."""

    def __call__(self, candidate: ContentCandidate) -> bool:
        stream = candidate.open()
        with socket.create_connection((self.host, self.port), self.timeout) as connection:
            connection.sendall(b"zINSTREAM\0")
            while chunk := stream.read(CHUNK):
                connection.sendall(struct.pack(">I", len(chunk)) + chunk)
            connection.sendall(struct.pack(">I", 0))
            reply = b""
            # clamd closes after its one answer, so everything up to the end is read and compared.
            while len(reply) <= MAX_REPLY and (part := connection.recv(MAX_REPLY)):
                reply += part
        if reply == b"stream: OK\0":
            return True
        found = reply.startswith(b"stream: ") and reply.endswith(b" FOUND\0") and reply.count(b"\0") == 1
        if found and len(reply) <= MAX_REPLY:
            return False
        raise ScanError("no verdict from clamd")
