"""Threshold, incident and recovery messages to Slack, Discord, Telegram, email and a signed webhook.

The application replaces the channels and the two transports: `send(HttpRequest)` and `send_mail(EmailMessage)`, for
example `smtplib.SMTP.send_message`. Both raise when the message was not accepted (`send` also for a status other
than 2xx) and have a timeout. Set it up like this:

    notifier = Notifier(Incidents(now=clock), [Slack(url)], send=send)
    client = Client({..., "on_event": notifier.on_event})
    # From a scheduled job:
    notifier.check_usage(client.usage())
    notifier.flush()

`on_event` only queues, so it never blocks an operation. Nothing is sent until `flush`. The queue and what was
announced are in memory and per process: a restart forgets them, and every process has its own breakers.
"""

import logging
import threading
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from email.message import EmailMessage

from bucketweave import Event, Usage
from notifications.channels import Channel, Discord, Email, HttpRequest, Slack, Telegram, Webhook
from notifications.core import Incidents, Message

__all__ = [
    "Channel",
    "Discord",
    "Email",
    "HttpRequest",
    "Incidents",
    "Message",
    "Notifier",
    "Slack",
    "Telegram",
    "Webhook",
]

log = logging.getLogger(__name__)


@dataclass(slots=True)
class _Pending:
    channel: Channel
    message: Message
    attempts: int = 0


class Notifier:
    def __init__(
        self,
        incidents: Incidents,
        channels: Sequence[Channel],
        *,
        send: Callable[[HttpRequest], object],
        send_mail: Callable[[EmailMessage], object] | None = None,
        max_pending: int = 100,
        max_attempts: int = 5,
    ) -> None:
        if send_mail is None and any(isinstance(channel, Email) for channel in channels):
            raise ValueError("an Email channel needs send_mail")
        self._incidents = incidents
        self._channels = tuple(channels)
        self._send = send
        self._send_mail = send_mail
        self._max_pending = max_pending
        self._max_attempts = max_attempts
        self._pending: deque[_Pending] = deque(maxlen=max_pending)
        """One entry per message and channel. When it is full the oldest goes."""
        self._lock = threading.Lock()
        self._flushing = threading.Lock()

    @property
    def pending(self) -> int:
        with self._lock:
            return len(self._pending)

    def on_event(self, event: Event) -> None:
        with self._lock:
            self._queue(self._incidents.observe(event))

    def check_usage(self, usage: Usage) -> None:
        with self._lock:
            self._queue(self._incidents.usage(usage))

    def flush(self) -> None:
        """Send what is queued. After a failure a channel gets nothing more until the next call, to keep the order."""
        if not self._flushing.acquire(blocking=False):
            return
        try:
            with self._lock:
                self._queue(self._incidents.due())
                batch = list(self._pending)
                self._pending.clear()
            failed: set[Channel] = set()
            keep: list[_Pending] = []
            for entry in batch:
                if entry.channel in failed:
                    keep.append(entry)
                    continue
                try:
                    self._deliver(entry)
                except Exception as error:
                    # Only the type: the text of a transport's exception can hold the URL and its token.
                    name = type(entry.channel).__name__
                    log.warning("%s: not delivered: %s", name, type(error).__name__)
                    failed.add(entry.channel)
                    entry.attempts += 1
                    if entry.attempts < self._max_attempts:
                        keep.append(entry)
                    else:
                        log.error("%s: gave up on %s", name, entry.message.key)
            with self._lock:
                self._pending = deque([*keep, *self._pending], maxlen=self._max_pending)
        finally:
            self._flushing.release()

    def _queue(self, messages: list[Message]) -> None:
        self._pending.extend(_Pending(channel, message) for message in messages for channel in self._channels)

    def _deliver(self, entry: _Pending) -> None:
        channel = entry.channel
        if isinstance(channel, Email):
            assert self._send_mail is not None
            self._send_mail(channel.mail(entry.message))
        else:
            self._send(channel.request(entry.message, self._incidents.now()))
