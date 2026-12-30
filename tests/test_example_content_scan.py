"""The ClamAV client of the content scan example, against a small clamd in a thread."""

import io
import socket
import struct
import threading
from collections.abc import Callable, Iterator

import pytest
from content_scan import MAX_REPLY, ClamAV, ScanError
from support import Memory, memory_config

from bucketweave import BucketWeaveError, Client, ContentCandidate

EICAR = b"pretend-virus"


class Clamd:
    """Reads one INSTREAM per connection and answers it. `reply` None: never answers."""

    def __init__(self) -> None:
        self.reply: Callable[[bytes], bytes | None] = lambda data: (
            b"stream: Eicar-Test-Signature FOUND\0" if EICAR in data else b"stream: OK\0"
        )
        self.seen: list[bytes] = []
        self._done = threading.Event()
        self._listener = socket.create_server(("127.0.0.1", 0))
        self._listener.settimeout(0.05)
        self.port: int = self._listener.getsockname()[1]
        self._thread = threading.Thread(target=self._serve)
        self._thread.start()

    def _serve(self) -> None:
        while not self._done.is_set():
            try:
                connection, _ = self._listener.accept()
            except TimeoutError:
                continue
            with connection, connection.makefile("rb") as stream:
                assert stream.read(10) == b"zINSTREAM\0"
                data = b""
                while length := struct.unpack(">I", stream.read(4))[0]:
                    data += stream.read(length)
                self.seen.append(data)
                reply = self.reply(data)
                if reply is None:
                    self._done.wait()
                else:
                    connection.sendall(reply)

    def close(self) -> None:
        self._done.set()
        self._thread.join()
        self._listener.close()


@pytest.fixture
def clamd() -> Iterator[Clamd]:
    fake = Clamd()
    yield fake
    fake.close()


def candidate(data: bytes) -> ContentCandidate:
    return ContentCandidate("app", "a", "g", len(data), "text/plain", None, lambda: io.BytesIO(data))


def test_the_whole_body_is_sent_in_chunks(clamd: Clamd) -> None:
    data = bytes(range(256)) * 1000
    assert ClamAV("127.0.0.1", clamd.port)(candidate(data)) is True
    assert clamd.seen == [data]


def test_a_found_signature_is_a_no(clamd: Clamd) -> None:
    assert ClamAV("127.0.0.1", clamd.port)(candidate(EICAR)) is False


@pytest.mark.parametrize(
    "reply",
    [
        b"INSTREAM size limit exceeded. ERROR\0",
        b"stream: Can't allocate memory ERROR\0",
        b"stream: OK",  # cut off before the end
        b"stream: OK\0stream: x FOUND\0",
        b"HTTP/1.1 200 OK\r\n\r\n",
        b"stream: " + b"x" * (MAX_REPLY * 3) + b" FOUND\0",
        b"",
    ],
)
def test_no_verdict_raises(clamd: Clamd, reply: bytes) -> None:
    clamd.reply = lambda data: reply
    with pytest.raises((ScanError, OSError)):
        ClamAV("127.0.0.1", clamd.port)(candidate(b"hello"))


def test_a_silent_clamd_times_out(clamd: Clamd) -> None:
    clamd.reply = lambda data: None
    with pytest.raises(TimeoutError):
        ClamAV("127.0.0.1", clamd.port, timeout=0.2)(candidate(b"hello"))


def closed_port() -> int:
    with socket.create_server(("127.0.0.1", 0)) as listener:
        port: int = listener.getsockname()[1]
    return port


def test_a_refused_connection_raises() -> None:
    with pytest.raises(ConnectionRefusedError):
        ClamAV("127.0.0.1", closed_port())(candidate(b"hello"))


@pytest.mark.parametrize(
    ("data", "port", "code"),
    [(EICAR, None, "CONTENT_REJECTED"), (b"hello", closed_port(), "CONTENT_CHECK_FAILED")],
)
def test_the_library_publishes_nothing_without_a_yes(
    clamd: Clamd, open_client: Callable[..., Client], store: Memory, data: bytes, port: int | None, code: str
) -> None:
    policy = ClamAV("127.0.0.1", port or clamd.port)
    client = open_client(memory_config({"mem": store}, content_policy=policy))
    with pytest.raises(BucketWeaveError, match=code):
        client.put("a", data)
    with pytest.raises(BucketWeaveError, match="NOT_FOUND"):
        client.head("a")


def test_the_library_publishes_a_clean_upload(clamd: Clamd, open_client: Callable[..., Client], store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, content_policy=ClamAV("127.0.0.1", clamd.port)))
    client.put("a", b"hello")
    assert client.get("a").read() == b"hello"
    assert clamd.seen == [b"hello"]
