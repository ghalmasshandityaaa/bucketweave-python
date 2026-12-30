"""The shared handler through the library, the database outbox, the webhook, and each broker's ack decisions."""

import asyncio
import base64
import hashlib
import io
import json
import sqlite3
import threading
from collections.abc import Callable
from http.server import HTTPServer
from typing import Any
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from ingress import (
    ImportCommand,
    Ingress,
    Outcome,
    Rejected,
    database_outbox,
    decode,
    jetstream,
    kafka,
    mqtt,
    nats_core,
    rabbitmq,
    redis_streams,
    signed_webhook,
    sqs,
)
from support import Clock, Memory, memory_config, s3_provider, send, unique

from bucketweave import Client, webhook
from bucketweave.ports import ProviderFailure

Open = Callable[..., Client]


class Sink(list[tuple[str, bytes, str | None]]):
    down = False

    def __call__(self, source: str, payload: bytes, message_id: str | None) -> None:
        if self.down:
            raise ConnectionError("sink")
        self.append((source, payload, message_id))


def message(key: str = "k", data: bytes = b"body", **fields: Any) -> bytes:
    return json.dumps({"key": key, "size": len(data), "data": base64.b64encode(data).decode(), **fields}).encode()


def down(operation: str, key: str) -> None:
    raise ProviderFailure("transient")


@pytest.fixture
def sink() -> Sink:
    return Sink()


@pytest.fixture
def ingress(client: Client, sink: Sink) -> Ingress:
    return Ingress(client, sink)


@pytest.fixture(params=["memory", "s3"])
def stored(request: pytest.FixtureRequest, open_client: Open) -> Any:
    """A client on the memory store and on a real S3 store."""
    if request.param == "memory":
        yield open_client(memory_config({"mem": Memory()}))
        return
    prefix = unique()
    client = open_client(
        {
            "namespace": unique(),
            "database": {"path": ":memory:"},
            "allow_ephemeral": True,
            "providers": [s3_provider("A", prefix)],
        }
    )
    yield client
    for item in client.list().objects:
        client.delete(item.key)


def test_a_redelivery_stores_once(stored: Client, sink: Sink) -> None:
    ingress = Ingress(stored, sink)
    payload = message("a", b"one", contentType="text/plain", sha256=hashlib.sha256(b"one").hexdigest())
    assert ingress.receive("s", payload, "1") is Outcome.DONE
    revision = stored.head("a").revision
    # The crash between persisting and acknowledging is the same thing: the message just comes again.
    assert ingress.receive("s", payload, "1") is Outcome.DONE
    assert (stored.head("a").revision, stored.get("a").read(), sink) == (revision, b"one", [])


def test_a_reference_is_fetched_and_a_failing_fetch_is_retried(stored: Client, sink: Sink) -> None:
    broken = [True]

    def fetch(reference: str) -> io.BytesIO:
        if broken.pop() if broken else False:
            raise ConnectionError("https://example.invalid/?signature=secret")
        return io.BytesIO(b"fetched")

    ingress = Ingress(stored, sink, fetch)
    command = ImportCommand("s", "1", "r", 7, reference="object-1")
    assert ingress.handle(command) is Outcome.RETRY
    assert not stored.exists("r")
    assert ingress.handle(command) is Outcome.DONE
    assert stored.get("r").read() == b"fetched"


@pytest.mark.parametrize(
    "payload",
    [
        b"not json",
        b"[]",
        b"[" * 100_000,
        json.dumps({"size": 1, "data": "YQ=="}).encode(),
        message(data=b"a", size=2),
        message(data=b"a", sha256="0" * 64),
        message(key=""),
        message(contentType=7),
        json.dumps({"key": "k", "size": 1}).encode(),
        json.dumps({"key": "k", "size": 1, "data": "YQ==", "reference": "r"}).encode(),
        json.dumps({"key": "k", "size": 1, "reference": "r"}).encode(),
    ],
)
def test_poison_goes_to_the_sink(ingress: Ingress, sink: Sink, client: Client, payload: bytes) -> None:
    assert ingress.receive("s", payload, "1") is Outcome.POISON
    assert sink == [("s", payload, "1")]
    assert not client.list().objects


def test_a_message_without_an_id_is_poison(ingress: Ingress, sink: Sink) -> None:
    assert ingress.receive("s", message()) is Outcome.POISON
    assert ingress.receive("s", message(id="from-the-body")) is Outcome.DONE


def test_the_same_token_for_another_object_is_poison(ingress: Ingress) -> None:
    assert ingress.receive("s", message("a"), "1") is Outcome.DONE
    assert ingress.receive("s", message("b"), "1") is Outcome.POISON


def test_poison_is_not_acknowledged_before_the_sink_has_it(ingress: Ingress, sink: Sink) -> None:
    sink.down = True
    assert ingress.receive("s", b"x", "1") is Outcome.RETRY
    sink.down = False
    assert ingress.receive("s", b"x", "1") is Outcome.POISON


def test_a_failing_provider_is_retried(ingress: Ingress, store: Memory, sink: Sink) -> None:
    store.before = down
    # The first failure is the provider's, after three the breaker is open and nothing is eligible.
    assert [ingress.receive("s", message(), "1") for _ in range(2)] == [Outcome.RETRY] * 2
    assert not sink


def test_ids_of_different_sources_do_not_meet(ingress: Ingress, store: Memory) -> None:
    for source, message_id in [("a", "1"), ("b", "1"), ("a:b", "c"), ("a", "b:c")]:
        assert ingress.receive(source, message(), message_id) is Outcome.DONE
    assert store.calls["put"] == 4


def test_a_command_hides_its_bytes_and_reference() -> None:
    command = decode("s", json.dumps({"id": "1", "key": "k", "size": 1, "reference": "https://x/?sig=secret"}).encode())
    assert "secret" not in repr(command)


def test_a_fetcher_can_reject_a_reference(client: Client, sink: Sink) -> None:
    def fetch(reference: str) -> io.BytesIO:
        raise Rejected("not one of ours")

    assert Ingress(client, sink, fetch).handle(ImportCommand("s", "1", "k", 1, reference="x")) is Outcome.POISON


# The database outbox


def rows(db: sqlite3.Connection) -> list[tuple[str, str]]:
    return db.execute("SELECT id, state FROM app_imports ORDER BY rowid").fetchall()


@pytest.fixture
def db() -> Any:
    connection = sqlite3.connect(":memory:")
    connection.execute(database_outbox.SCHEMA)
    yield connection
    connection.close()


def test_the_outbox_imports_retries_and_buries(
    db: sqlite3.Connection, open_client: Open, store: Memory, sink: Sink
) -> None:
    clock = Clock()
    ingress = Ingress(open_client(memory_config({"mem": store}, clock=clock)), sink)
    with db:
        database_outbox.add(db, "1", message("a"))
        database_outbox.add(db, "2", b"poison")

    assert database_outbox.poll(db, ingress, now=clock) == [Outcome.DONE, Outcome.POISON]
    assert rows(db) == [("1", "done"), ("2", "dead")]
    assert sink == [("outbox", b"poison", "2")]

    store.before = down
    with db:
        database_outbox.add(db, "3", message("c"))
    assert database_outbox.poll(db, ingress, now=clock) == [Outcome.RETRY]
    store.before = lambda operation, key: None
    assert database_outbox.poll(db, ingress, now=clock) == []  # not due yet
    clock.advance(30_000)
    assert database_outbox.poll(db, ingress, now=clock) == [Outcome.DONE]


def test_the_outbox_survives_a_crash_before_the_mark(db: sqlite3.Connection, ingress: Ingress, store: Memory) -> None:
    clock = Clock()
    with db:
        database_outbox.add(db, "1", message("a"))

    class Crash(BaseException):
        pass

    class Dies(Ingress):
        def receive(self, source: str, payload: bytes, message_id: str | None = None) -> Outcome:
            assert ingress.receive(source, payload, message_id) is Outcome.DONE
            raise Crash

    with pytest.raises(Crash):
        database_outbox.poll(db, Dies(MagicMock(), Sink()), now=clock, lease_ms=1000)
    assert database_outbox.poll(db, ingress, now=clock) == []  # still leased
    clock.advance(1000)
    assert database_outbox.poll(db, ingress, now=clock) == [Outcome.DONE]
    assert (rows(db), store.calls["put"]) == ([("1", "done")], 1)


def test_a_poller_that_lost_its_lease_changes_nothing(db: sqlite3.Connection, ingress: Ingress) -> None:
    clock = Clock()
    with db:
        database_outbox.add(db, "1", message("a"))

    class Slow(Ingress):
        def receive(self, source: str, payload: bytes, message_id: str | None = None) -> Outcome:
            clock.advance(60_000)
            assert database_outbox.poll(db, ingress, now=clock) == [Outcome.DONE]
            return Outcome.RETRY

    database_outbox.poll(db, Slow(MagicMock(), Sink()), now=clock)
    assert rows(db) == [("1", "done")]


# The signed webhook

SECRET = "whsec-test"


def test_the_webhook_checks_the_exact_body(ingress: Ingress, store: Memory) -> None:
    body = message(id="1")
    signed = webhook.sign(SECRET, body, 1000)

    def status(header: str | None, data: bytes, now: int = 1000) -> int:
        return signed_webhook.receive(ingress, SECRET, header, data, source="hook", now=now)

    assert status(None, body) == 401
    assert status(signed, body + b" ") == 401
    assert status(signed, body, now=1000 + webhook.TOLERANCE_MS + 1) == 401
    assert not store.calls
    assert status(signed, body) == 200
    assert status(signed, body) == 200
    assert store.calls["put"] == 1


def test_the_webhook_answers_over_http(ingress: Ingress, store: Memory, sink: Sink) -> None:
    clock = Clock()
    handler = signed_webhook.handler(ingress, SECRET, source="hook", now=clock, max_body=1000)
    server = HTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    url = f"http://127.0.0.1:{server.server_port}/"

    def post(body: bytes) -> int:
        headers = {webhook.HEADER: webhook.sign(SECRET, body, clock())}
        return int(send(url, "POST", body, headers)[0])

    try:
        store.before = down
        assert post(message(id="1")) == 503
        store.before = lambda operation, key: None
        sink.down = True
        assert post(b"poison") == 503
        sink.down = False
        assert post(b"poison") == 422
        assert post(b"x" * 1001) == 413
        assert post(message("other", id="2")) == 200
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
    assert sink == [("hook", b"poison", None)]


# Ack decisions of the brokers, with stubs for their clients

RETRY = json.dumps({"id": "r", "key": "k", "size": 1, "reference": "x"}).encode()
PAYLOADS = {Outcome.DONE: message(id="1"), Outcome.POISON: b"poison", Outcome.RETRY: RETRY}


@pytest.fixture
def deciding(client: Client, sink: Sink) -> Ingress:
    """The fetcher is down, so `RETRY` is retried."""

    def fail(reference: str) -> io.BytesIO:
        raise ConnectionError

    return Ingress(client, sink, fail)


@pytest.mark.parametrize("outcome", list(Outcome))
def test_rabbitmq(deciding: Ingress, sink: Sink, outcome: Outcome) -> None:
    channel, method, properties = MagicMock(), MagicMock(delivery_tag=7), MagicMock(message_id=None)
    body = PAYLOADS[outcome]
    assert rabbitmq.settle(deciding, channel, method, properties, body, source="q", retry_seconds=0) is outcome
    expected = {
        Outcome.DONE: [call.basic_ack(7)],
        Outcome.POISON: [call.basic_reject(7, requeue=False)],
        Outcome.RETRY: [call.basic_nack(7, requeue=True)],
    }
    assert channel.mock_calls == expected[outcome]
    assert not sink  # the dead-letter queue of the broker is the sink


@pytest.mark.parametrize("outcome", list(Outcome))
def test_kafka(deciding: Ingress, sink: Sink, outcome: Outcome) -> None:
    consumer, record = MagicMock(), MagicMock()
    record.configure_mock(**{"headers.return_value": None, "value.return_value": PAYLOADS[outcome]})
    assert kafka.settle(deciding, consumer, record, source="t") is (outcome is not Outcome.RETRY)
    assert consumer.commit.call_count == (0 if outcome is Outcome.RETRY else 1)
    assert len(sink) == (outcome is Outcome.POISON)


def test_kafka_pauses_and_seeks_instead_of_skipping(deciding: Ingress) -> None:
    from confluent_kafka import TopicPartition

    consumer, record = MagicMock(), MagicMock()
    record.configure_mock(
        **{
            "headers.return_value": [],
            "value.return_value": RETRY,
            "topic.return_value": "t",
            "partition.return_value": 2,
            "offset.return_value": 9,
            "error.return_value": None,
        }
    )
    consumer.poll.side_effect = [record, None]
    seconds = iter([0.0, 10.0])
    kafka.consume(
        consumer,
        deciding,
        source="t",
        stop=iter([False, False, True]).__next__,
        clock=seconds.__next__,
        retry_seconds=5,
    )
    partition = TopicPartition("t", 2)
    assert consumer.seek.call_args == call(TopicPartition("t", 2, 9))
    assert consumer.seek.call_args.args[0].offset == 9
    assert (consumer.pause.call_args, consumer.resume.call_args) == (call([partition]), call([partition]))
    consumer.commit.assert_not_called()


@pytest.mark.parametrize("outcome", list(Outcome))
def test_jetstream(deciding: Ingress, sink: Sink, outcome: Outcome) -> None:
    record = AsyncMock(data=PAYLOADS[outcome], headers=None)
    asyncio.run(jetstream.settle(deciding, record, source="js", retry_seconds=2))
    expected = {Outcome.DONE: call.ack(), Outcome.POISON: call.term(), Outcome.RETRY: call.nak(delay=2)}
    assert record.method_calls == [expected[outcome]]
    assert len(sink) == (outcome is Outcome.POISON)


@pytest.mark.parametrize("outcome", list(Outcome))
def test_nats_core_replies_the_outcome(deciding: Ingress, outcome: Outcome) -> None:
    connection, request = AsyncMock(), AsyncMock(data=PAYLOADS[outcome], headers=None, reply="inbox")

    async def run() -> None:
        await nats_core.serve(connection, "imports", deciding, source="n")
        await connection.subscribe.call_args.kwargs["cb"](request)

    asyncio.run(run())
    request.respond.assert_awaited_once_with(outcome.value.encode())


@pytest.mark.parametrize("outcome", list(Outcome))
def test_redis_streams(deciding: Ingress, sink: Sink, outcome: Outcome) -> None:
    redis = MagicMock()
    redis.xautoclaim.side_effect = [[b"5-0", [], []], [b"0-0", [(b"1-0", {b"payload": PAYLOADS[outcome]})], []]]
    redis.xreadgroup.return_value = []
    redis_streams.poll(redis, deciding, stream="s", group="g", consumer="c", source="r")
    assert redis.xautoclaim.call_args.kwargs["start_id"] == b"5-0"
    assert redis.xack.call_args_list == ([] if outcome is Outcome.RETRY else [call("s", "g", b"1-0")])
    assert len(sink) == (outcome is Outcome.POISON)


@pytest.mark.parametrize("outcome", list(Outcome))
def test_sqs(deciding: Ingress, sink: Sink, outcome: Outcome) -> None:
    client = MagicMock()
    client.receive_message.return_value = {
        "Messages": [{"MessageId": "m", "ReceiptHandle": "h", "Body": PAYLOADS[outcome].decode()}]
    }
    assert sqs.poll(client, "url", deciding, source="q") is outcome
    deleted = client.delete_message.call_args_list
    hidden = client.change_message_visibility.call_args_list
    if outcome is Outcome.RETRY:
        assert (deleted, hidden) == ([], [call(QueueUrl="url", ReceiptHandle="h", VisibilityTimeout=30)])
    else:
        assert (deleted, hidden) == ([call(QueueUrl="url", ReceiptHandle="h")], [])
    assert len(sink) == (outcome is Outcome.POISON)


@pytest.mark.parametrize("outcome", list(Outcome))
def test_mqtt(deciding: Ingress, sink: Sink, outcome: Outcome) -> None:
    client, received = MagicMock(), MagicMock(payload=PAYLOADS[outcome], mid=3, qos=1)
    assert mqtt.settle(deciding, client, received, source="m") is (outcome is not Outcome.RETRY)
    assert client.ack.call_args_list == ([] if outcome is Outcome.RETRY else [call(3, 1)])
    assert len(sink) == (outcome is Outcome.POISON)


def test_an_acknowledgement_that_is_lost_does_not_store_twice(ingress: Ingress, store: Memory) -> None:
    consumer, record = MagicMock(), MagicMock()
    record.configure_mock(
        **{
            "headers.return_value": [("message-id", b"1")],
            "value.return_value": message("a"),
        }
    )
    consumer.commit.side_effect = [ConnectionError, None]
    with pytest.raises(ConnectionError):
        kafka.settle(ingress, consumer, record, source="t")
    assert kafka.settle(ingress, consumer, record, source="t")
    assert store.calls["put"] == 1
