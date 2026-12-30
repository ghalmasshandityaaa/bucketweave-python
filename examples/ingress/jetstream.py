"""NATS JetStream with nats-py: explicit ack, nak with a delay, term for poison.

The application replaces the connection, the stream, the durable consumer and the dead-letter sink, for example a
publish to another stream that waits for its ack. The consumer's `ack_wait` has to cover the longest write, or the
message is delivered a second time while the first write still runs.
"""

import asyncio
from collections.abc import Callable
from typing import Any

from ingress.handler import Ingress, Outcome


async def settle(ingress: Ingress, message: Any, *, source: str, retry_seconds: float = 5.0) -> Outcome:
    metadata = message.metadata
    message_id = (message.headers or {}).get("Nats-Msg-Id") or f"{metadata.stream}/{metadata.sequence.stream}"
    outcome = await asyncio.to_thread(ingress.receive, source, message.data, message_id)
    if outcome is Outcome.DONE:
        await message.ack()
    elif outcome is Outcome.POISON:
        await message.term()
    else:
        await message.nak(delay=retry_seconds)
    return outcome


async def consume(
    subscription: Any,
    ingress: Ingress,
    *,
    source: str,
    retry_seconds: float = 5.0,
    stop: Callable[[], bool] = lambda: False,
) -> None:
    """`subscription` is `await jetstream.pull_subscribe(subject, durable=...)`."""
    while not stop():
        try:
            messages = await subscription.fetch(1, timeout=1)
        except TimeoutError:
            continue
        for message in messages:
            await settle(ingress, message, source=source, retry_seconds=retry_seconds)
