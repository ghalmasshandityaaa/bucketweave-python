"""Core NATS with nats-py, as request and reply.

Core NATS keeps nothing and delivers nothing twice. So the sender has to use `request`, and send the same message
with the same `Nats-Msg-Id` header again until the reply is `done` or `poison`; a publish without a reply subject can
be lost. Use JetStream where the broker is to do this. The application replaces the connection, the subject, the
queue group and the dead-letter sink.
"""

import asyncio
from typing import Any

from ingress.handler import Ingress


async def serve(connection: Any, subject: str, ingress: Ingress, *, source: str, queue: str = "imports") -> Any:
    """Subscribe and return the subscription. The reply is the outcome: `done`, `retry` or `poison`."""

    async def on_request(message: Any) -> None:
        message_id = (message.headers or {}).get("Nats-Msg-Id")
        outcome = await asyncio.to_thread(ingress.receive, source, message.data, message_id)
        if message.reply:
            await message.respond(outcome.value.encode())

    return await connection.subscribe(subject, queue=queue, cb=on_request)
