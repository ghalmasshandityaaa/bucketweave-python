"""Kafka with confluent-kafka: commit after persisting, in order per partition.

The application replaces the addresses, the group, the topics (it calls `subscribe`) and the dead-letter sink, for
example a producer to a dead-letter topic that flushes before it returns. A retry seeks back and pauses that
partition only, so nothing is skipped. `max.poll.interval.ms` has to cover the longest write.
"""

import logging
import time
from collections.abc import Callable
from typing import Any

from ingress.handler import Ingress, Outcome

log = logging.getLogger(__name__)


def consumer_config(servers: str, group: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": servers,
        "group.id": group,
        "enable.auto.commit": False,
        # A new group must not skip what was published before it.
        "auto.offset.reset": "earliest",
    }


def settle(ingress: Ingress, consumer: Any, message: Any, *, source: str) -> bool:
    """Commit the message, or say False: then it has to be read again before anything after it."""
    header = dict(message.headers() or []).get("message-id")
    message_id = (
        header.decode(errors="backslashreplace")
        if header
        else f"{message.topic()}/{message.partition()}/{message.offset()}"
    )
    if ingress.receive(source, message.value() or b"", message_id) is Outcome.RETRY:
        return False
    consumer.commit(message=message, asynchronous=False)
    return True


def consume(
    consumer: Any,
    ingress: Ingress,
    *,
    source: str,
    retry_seconds: float = 5.0,
    stop: Callable[[], bool] = lambda: False,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """`consumer` is a subscribed `confluent_kafka.Consumer(consumer_config(...))`. The caller closes it."""
    from confluent_kafka import TopicPartition

    waiting: dict[tuple[str, int], float] = {}
    while not stop():
        for partition, due in list(waiting.items()):
            if clock() >= due:
                del waiting[partition]
                consumer.resume([TopicPartition(*partition)])
        message = consumer.poll(0.5)
        if message is None:
            continue
        if message.error():
            log.warning("kafka: %s", message.error())
            continue
        if not settle(ingress, consumer, message, source=source):
            partition = (message.topic(), message.partition())
            consumer.seek(TopicPartition(*partition, message.offset()))
            consumer.pause([TopicPartition(*partition)])
            waiting[partition] = clock() + retry_seconds
