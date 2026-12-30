"""Redis Streams with redis-py: a consumer group, XACK after persisting, XAUTOCLAIM for what was abandoned.

An entry has a field `payload`, and `id` unless the payload has one; without either, the entry id is used. The
application replaces the connection (leave `decode_responses` off), the names and the dead-letter sink, and calls
`poll` in a loop. An entry that is retried or whose consumer died is claimed again after `idle_ms`, which has to
cover the longest write. Redis keeps entries only as safe as its persistence settings make them.
"""

from typing import Any

from ingress.handler import Ingress, Outcome


def ensure_group(redis: Any, stream: str, group: str) -> None:
    from redis.exceptions import ResponseError

    try:
        redis.xgroup_create(stream, group, id="0", mkstream=True)
    except ResponseError as error:
        if "BUSYGROUP" not in str(error):
            raise


def poll(
    redis: Any,
    ingress: Ingress,
    *,
    stream: str,
    group: str,
    consumer: str,
    source: str,
    idle_ms: int = 60_000,
    block_ms: int | None = 1000,
    count: int = 10,
) -> None:
    """Claim what was left alone for `idle_ms`, then read what is new."""

    def settle(entry_id: bytes, fields: dict[bytes, bytes]) -> None:
        message_id = (fields.get(b"id") or entry_id).decode(errors="backslashreplace")
        if ingress.receive(source, fields.get(b"payload", b""), message_id) is not Outcome.RETRY:
            redis.xack(stream, group, entry_id)

    cursor: Any = "0-0"
    while True:
        cursor, claimed = redis.xautoclaim(stream, group, consumer, idle_ms, start_id=cursor, count=count)[:2]
        for entry in claimed:
            settle(*entry)
        if cursor in (b"0-0", "0-0"):
            break
    for _, entries in redis.xreadgroup(group, consumer, {stream: ">"}, count=count, block=block_ms) or []:
        for entry in entries:
            settle(*entry)
