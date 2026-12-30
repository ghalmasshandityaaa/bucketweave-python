"""RabbitMQ with pika: manual acknowledgement, poison rejected to a dead-letter queue.

The application replaces the URL, the queue name and the reconnect loop. Publishers send persistent messages with a
`message_id` (or an `id` in the body) and use publisher confirms. The dead-letter sink is the broker's own
`<queue>.dead`, so the sink of `Ingress` is not used. It uses `pika.Connection` (pika 1.5), which handles deliveries
on a thread of their own, so heartbeats go on while an object is written.
"""

import threading
import time
from typing import Any

from ingress.handler import Ingress, Outcome


def declare(channel: Any, queue: str) -> None:
    """Quorum queues with at-least-once dead-lettering: a rejected message is kept until `<queue>.dead` has it.

    After 20 deliveries (the broker's `delivery-limit`) a message that only fails is moved there too.
    """
    channel.queue_declare(f"{queue}.dead", durable=True, arguments={"x-queue-type": "quorum"})
    channel.queue_declare(
        queue,
        durable=True,
        arguments={
            "x-queue-type": "quorum",
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": f"{queue}.dead",
            "x-dead-letter-strategy": "at-least-once",
            "x-overflow": "reject-publish",
        },
    )


def settle(
    ingress: Ingress,
    channel: Any,
    method: Any,
    properties: Any,
    body: bytes,
    *,
    source: str,
    retry_seconds: float = 5.0,
) -> Outcome:
    outcome = ingress.judge(source, body, properties.message_id)
    if outcome is Outcome.DONE:
        channel.basic_ack(method.delivery_tag)
    elif outcome is Outcome.POISON:
        channel.basic_reject(method.delivery_tag, requeue=False)
    else:
        # On the delivery thread: with a prefetch of 1 nothing else is waiting for it.
        time.sleep(retry_seconds)
        channel.basic_nack(method.delivery_tag, requeue=True)
    return outcome


def consume(channel: Any, queue: str, ingress: Ingress, *, source: str, retry_seconds: float = 5.0) -> str:
    """Start consuming and return the consumer tag. Closing the channel ends it, after the message in hand."""

    def on_message(delivered_on: Any, method: Any, properties: Any, body: bytes) -> None:
        settle(ingress, delivered_on, method, properties, body, source=source, retry_seconds=retry_seconds)

    channel.basic_qos(prefetch_count=1)
    tag: str = channel.basic_consume(queue, on_message)
    return tag


def run(url: str, queue: str, ingress: Ingress, *, source: str, stop: threading.Event) -> None:
    """Consume until `stop` is set or the connection is lost."""
    import pika

    with pika.Connection(pika.URLParameters(url)) as connection:
        channel = connection.channel()
        declare(channel, queue)
        consume(channel, queue, ingress, source=source)
        while channel.is_open and not stop.wait(1):
            pass
