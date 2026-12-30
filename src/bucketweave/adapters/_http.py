"""One HTTP request at a time for the stores whose SDK would buffer a body or split it into several requests."""

import os
import ssl
import threading
from collections.abc import Mapping
from typing import Any

from ..domain.config import Credentials, Provider, Timeouts
from ..domain.errors import classify
from ..ports import ProviderFailure, Source
from .s3 import CredentialsSource, retry_after, total_size

CONNECTIONS = 32


class Http:
    """Connections to one target. Nothing is retried and no redirect is followed: the engine counts every request."""

    def __init__(self, provider: Provider, timeouts: Timeouts) -> None:
        self._provider = provider
        self._timeouts = timeouts
        self._source = CredentialsSource(provider)
        self._lock = threading.Lock()
        self._made: tuple[int, Any] | None = None

    def credentials(self) -> Credentials:
        return self._source.current()

    def _pool(self) -> Any:
        with self._lock:
            # A forked child must not share the parent's sockets.
            if self._made is None or self._made[0] != os.getpid():
                self._made = (os.getpid(), self._connect())
            return self._made[1]

    def _connect(self) -> Any:
        import urllib3

        return urllib3.PoolManager(
            maxsize=CONNECTIONS,
            retries=False,
            timeout=urllib3.Timeout(
                connect=self._timeouts.connect_ms / 1000, read=self._timeouts.attempt_idle_ms / 1000
            ),
            ssl_context=ssl.create_default_context(cafile=self._provider.ca_file),
        )

    def close(self) -> None:
        made, self._made = self._made, None
        if made is not None and made[0] == os.getpid():
            made[1].clear()

    def send(
        self,
        method: str,
        url: str,
        headers: Mapping[str, str],
        body: bytes | Source | None = None,
        stream: bool = False,
    ) -> Any:
        """The answer, whatever its status. With `stream` its body is left unread, and it has to be closed."""
        try:
            return self._pool().request(
                method,
                url,
                headers=dict(headers),
                body=body,
                preload_content=not stream,
                decode_content=False,
                redirect=False,
            )
        except Exception as error:
            failure = network_failure(error)
        # Outside of the handler, so that the native error is not even in __context__.
        raise failure


def network_failure(error: Exception) -> ProviderFailure:
    from urllib3 import exceptions

    untrusted = isinstance(error, exceptions.SSLError) and any(
        isinstance(arg, ssl.SSLCertVerificationError) for arg in error.args
    )
    unsent = isinstance(error, exceptions.NewConnectionError | exceptions.ConnectTimeoutError)
    kind = "tls-verify" if untrusted else type(error).__name__
    return ProviderFailure(classify(network=kind, bytes_sent=not unsent), native=error)


def refused(answer: Any, code: str | None, recorded_copy: bool = False) -> ProviderFailure:
    """The failure for an answer that is not a success. `code` is one that `errors.json` knows, or the store's own."""
    status = answer.status
    return ProviderFailure(
        classify(status=status, code=code, recorded_copy=recorded_copy),
        status=status,
        upstream_code=code,
        retry_after_ms=retry_after(answer.headers.get("Retry-After")),
    )


class Body:
    """The stream of a download. A body that ends early is a broken connection."""

    def __init__(self, answer: Any, etag: str | None) -> None:
        self._answer = answer
        self.etag = etag
        self.total = total_size(answer.headers.get("Content-Range"), answer.headers.get("Content-Length"))

    def read(self, size: int = -1, /) -> bytes:
        try:
            chunk: bytes = self._answer.read(None if size < 0 else size)
            return chunk
        except Exception as error:
            failure = network_failure(error)
        raise failure

    def close(self) -> None:
        # Not `drain_conn`: the rest of a large object would be downloaded for nothing.
        self._answer.close()
