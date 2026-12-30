"""The broker sources of the ingress example against real brokers. Always optional: each is skipped without its URL.

`BW_EX_REDIS_URL`, `BW_EX_NATS_URL`, `BW_EX_AMQP_URL`, `BW_EX_MQTT_URL`, `BW_EX_KAFKA_URL` (host:port),
`BW_EX_SQS_URL`. Every source gets a redelivered message, a poison one, and one that fails once.
"""

import asyncio
import base64
import gc
import io
import json
import os
import queue
import threading
import time
import warnings
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit

import pytest
from ingress import Ingress, Outcome, jetstream, kafka, mqtt, nats_core, rabbitmq, redis_streams, sqs
from support import Memory, unique

from bucketweave import Client


def url_of(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        pytest.skip(f"{name} is not set: no broker to test against")
    return value


def message(key: str, message_id: str) -> bytes:
    data = base64.b64encode(b"body").decode()
    return json.dumps({"id": message_id, "key": key, "size": 4, "data": data}).encode()


FLAKY = json.dumps({"id": "f", "key": "flaky", "size": 4, "reference": "r"}).encode()
POISON = b"poison"
# The first delivery of `a`, the same again, poison, and one whose fetch fails the first time.
SENT = [message("a", "1"), message("a", "1"), POISON, FLAKY]


class Recorded(Ingress):
    """Keeps what was decided, and what reached the dead-letter sink."""

    def __init__(self, client: Client) -> None:
        self.outcomes: list[Outcome] = []
        self.dead: list[bytes] = []
        self.changed = threading.Condition()
        fetches: list[str] = []

        def fetch(reference: str) -> io.BytesIO:
            fetches.append(reference)
            if len(fetches) == 1:
                raise ConnectionError
            return io.BytesIO(b"body")

        super().__init__(client, lambda source, payload, message_id: self.dead.append(payload), fetch)

    def judge(self, source: str, payload: bytes, message_id: str | None = None) -> Outcome:
        outcome = super().judge(source, payload, message_id)
        with self.changed:
            self.outcomes.append(outcome)
            self.changed.notify_all()
        return outcome

    def until(self, count: int, seconds: float = 30) -> Callable[[], bool]:
        deadline = time.monotonic() + seconds
        return lambda: len(self.outcomes) >= count or time.monotonic() > deadline


@pytest.fixture
def ingress(client: Client) -> Recorded:
    return Recorded(client)


def check(ingress: Recorded, store: Memory, puts: int = 2) -> None:
    """One retry, one poison, everything else stored, and `a` only once."""
    expected = {Outcome.RETRY: 1, Outcome.POISON: 1, Outcome.DONE: len(ingress.outcomes) - 2}
    assert {outcome: ingress.outcomes.count(outcome) for outcome in Outcome} == expected
    assert store.calls["put"] == puts


def test_redis_streams(ingress: Recorded, store: Memory) -> None:
    url = url_of("BW_EX_REDIS_URL")
    import redis

    connection = redis.Redis.from_url(url)
    stream = unique("bw-ex-")
    redis_streams.ensure_group(connection, stream, "g")
    redis_streams.ensure_group(connection, stream, "g")
    try:
        for payload in SENT:
            connection.xadd(stream, {"payload": payload})
        redis_streams.poll(connection, ingress, stream=stream, group="g", consumer="one", source="redis", block_ms=None)
        assert connection.xpending(stream, "g")["pending"] == 1
        # Another consumer takes over what the first one left.
        redis_streams.poll(
            connection, ingress, stream=stream, group="g", consumer="two", source="redis", idle_ms=0, block_ms=None
        )
        assert connection.xpending(stream, "g")["pending"] == 0
        assert ingress.dead == [POISON]
        check(ingress, store)
    finally:
        connection.delete(stream)
        connection.close()


def test_nats_core(ingress: Recorded, store: Memory) -> None:
    url = url_of("BW_EX_NATS_URL")
    import nats

    async def run() -> list[bytes]:
        connection = await nats.connect(url)
        subject = unique("bw-ex-")
        await nats_core.serve(connection, subject, ingress, source="nats")
        replies = [(await connection.request(subject, payload, timeout=10)).data for payload in [*SENT, FLAKY]]
        await connection.drain()
        return replies

    assert asyncio.run(run()) == [b"done", b"done", b"poison", b"retry", b"done"]
    assert ingress.dead == [POISON]
    check(ingress, store)


def test_jetstream(ingress: Recorded, store: Memory) -> None:
    url = url_of("BW_EX_NATS_URL")
    import nats

    async def run() -> Any:
        connection = await nats.connect(url)
        context = connection.jetstream()
        name = unique("bwex")
        await context.add_stream(name=name, subjects=[name])
        subscription = await context.pull_subscribe(name, durable="d")
        for payload in SENT:
            await context.publish(name, payload)
        await jetstream.consume(subscription, ingress, source="js", retry_seconds=0.1, stop=ingress.until(5))
        await connection.flush()
        info = await subscription.consumer_info()
        await context.delete_stream(name)
        await connection.close()
        return info

    info = asyncio.run(run())
    assert (info.num_pending, info.num_ack_pending) == (0, 0)
    assert ingress.dead == [POISON]
    check(ingress, store)


def test_rabbitmq(ingress: Recorded, store: Memory) -> None:
    url = url_of("BW_EX_AMQP_URL")
    import pika

    name = unique("bw-ex-")
    dead: queue.Queue[bytes] = queue.Queue()
    with pika.Connection(pika.URLParameters(url)) as connection:
        channel = connection.channel()
        rabbitmq.declare(channel, name)
        try:
            for payload in SENT:
                channel.basic_publish("", name, payload, pika.BasicProperties(delivery_mode=2))
            consuming = connection.channel()
            rabbitmq.consume(consuming, name, ingress, source="amqp", retry_seconds=0)
            with ingress.changed:
                assert ingress.changed.wait_for(lambda: len(ingress.outcomes) >= 5, 30)
            consuming.close()
            # What was not acknowledged is back in the queue once its channel is closed.
            assert channel.queue_declare(name, passive=True).method.message_count == 0
            channel.basic_consume(f"{name}.dead", lambda *delivery: dead.put(delivery[3]), auto_ack=True)
            assert dead.get(timeout=10) == POISON
            assert not ingress.dead
            check(ingress, store)
        finally:
            channel.queue_delete(name)
            channel.queue_delete(f"{name}.dead")
    # pika 1.5.2 leaves the socket pair of its I/O loop to the garbage collector. Collect it here, or whichever
    # test runs next fails for it.
    del connection, channel, consuming
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", ResourceWarning)
        gc.collect()


def test_kafka(ingress: Recorded, store: Memory) -> None:
    servers = url_of("BW_EX_KAFKA_URL")
    from confluent_kafka import Consumer, Producer, TopicPartition

    topic = unique("bw-ex-")
    producer = Producer({"bootstrap.servers": servers})
    for payload in [*SENT, message("last", "2")]:
        producer.produce(topic, payload, partition=0)
    assert producer.flush(30) == 0
    consumer = Consumer(kafka.consumer_config(servers, topic))
    try:
        consumer.subscribe([topic])
        kafka.consume(consumer, ingress, source="kafka", retry_seconds=0.2, stop=ingress.until(6))
        [committed] = consumer.committed([TopicPartition(topic, 0)], timeout=10)
    finally:
        consumer.close()
    # In order: the failed message comes again before the one after it.
    done, retry, poison = Outcome.DONE, Outcome.RETRY, Outcome.POISON
    assert ingress.outcomes == [done, done, poison, retry, done, done]
    assert committed.offset == 5
    assert ingress.dead == [POISON]
    check(ingress, store, puts=3)


def test_mqtt(ingress: Recorded, store: Memory) -> None:
    url = urlsplit(url_of("BW_EX_MQTT_URL"))
    from paho.mqtt import client as paho
    from paho.mqtt.enums import CallbackAPIVersion

    assert url.hostname
    assert url.port
    topic, stop, subscribed = unique("bw-ex-"), threading.Event(), threading.Event()
    client = mqtt.make_client(ingress, source="mqtt", topic=topic, client_id=topic)
    client.on_subscribe = lambda *_: subscribed.set()
    thread = threading.Thread(
        target=mqtt.consume, args=(client, url.hostname, url.port), kwargs={"stop": stop, "retry_seconds": 0.1}
    )
    thread.start()
    publisher = paho.Client(CallbackAPIVersion.VERSION2)
    try:
        assert subscribed.wait(10)
        publisher.connect(url.hostname, url.port)
        publisher.loop_start()
        # More than the 20 messages that may be in flight: a missing acknowledgement would stop the delivery.
        more = [message(f"m{number}", f"m{number}") for number in range(25)]
        for payload in [*SENT, *more]:
            publisher.publish(topic, payload, qos=1).wait_for_publish(10)
        # Not a number of outcomes: with the retry, everything else that was in flight comes again, too.
        with ingress.changed:
            assert ingress.changed.wait_for(lambda: store.calls["put"] >= 27, 30)
    finally:
        stop.set()
        client.disconnect()
        thread.join(10)
        publisher.disconnect()
        publisher.loop_stop()
    assert ingress.dead[0] == POISON
    assert store.calls["put"] == 27


def test_sqs(ingress: Recorded, store: Memory) -> None:
    url = url_of("BW_EX_SQS_URL")
    import boto3

    client = boto3.client(
        "sqs", endpoint_url=url, region_name="elasticmq", aws_access_key_id="x", aws_secret_access_key="x"
    )
    queue = client.create_queue(QueueName=unique("bw-ex-"))["QueueUrl"]
    try:
        for payload in SENT:
            client.send_message(QueueUrl=queue, MessageBody=payload.decode())
        stop = ingress.until(5)
        while not stop():
            sqs.poll(client, queue, ingress, source="sqs", wait_seconds=1, retry_seconds=0)
        attributes = client.get_queue_attributes(QueueUrl=queue, AttributeNames=["All"])["Attributes"]
        assert attributes["ApproximateNumberOfMessages"] == attributes["ApproximateNumberOfMessagesNotVisible"] == "0"
        assert ingress.dead == [POISON]
        check(ingress, store)
    finally:
        client.delete_queue(QueueUrl=queue)
