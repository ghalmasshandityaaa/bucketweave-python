"""The request each channel gets. URLs, tokens and secrets are not in any `repr`.

Escaping is per channel, for ids and names that come from a configuration or an event.
"""

import json
import re
from dataclasses import dataclass, field
from email.message import EmailMessage

from bucketweave import webhook
from notifications.core import Message

_DISCORD_MARKUP = re.compile(r"([\\`*_~|<>\[\]()])")


@dataclass(frozen=True, slots=True)
class HttpRequest:
    """A POST."""

    url: str = field(repr=False)
    headers: dict[str, str] = field(repr=False)
    body: bytes


def _post(url: str, payload: object, **headers: str) -> HttpRequest:
    return HttpRequest(url, {"content-type": "application/json", **headers}, json.dumps(payload).encode())


@dataclass(frozen=True, slots=True)
class Slack:
    """An incoming webhook."""

    url: str = field(repr=False)

    def request(self, message: Message, now: int) -> HttpRequest:
        text = f"{message.title}\n{message.text}"
        # `<...>` makes links and mentions such as `<!channel>`, also with mrkdwn off.
        text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        return _post(self.url, {"text": text, "mrkdwn": False})


@dataclass(frozen=True, slots=True)
class Discord:
    """A channel webhook."""

    url: str = field(repr=False)

    def request(self, message: Message, now: int) -> HttpRequest:
        content = _DISCORD_MARKUP.sub(r"\\\1", f"{message.title}\n{message.text}")[:2000]
        return _post(self.url, {"content": content, "allowed_mentions": {"parse": []}})


@dataclass(frozen=True, slots=True)
class Telegram:
    """The Bot API. Without a `parse_mode` the text is shown as it is."""

    token: str = field(repr=False)
    chat_id: str

    def request(self, message: Message, now: int) -> HttpRequest:
        payload = {
            "chat_id": self.chat_id,
            "text": f"{message.title}\n{message.text}"[:4096],
            "link_preview_options": {"is_disabled": True},
        }
        return _post(f"https://api.telegram.org/bot{self.token}/sendMessage", payload)


@dataclass(frozen=True, slots=True)
class Webhook:
    """Your own receiver: it checks `bucketweave.webhook.verify` and remembers `id`."""

    url: str = field(repr=False)
    secret: str = field(repr=False)

    def request(self, message: Message, now: int) -> HttpRequest:
        payload = {
            "id": f"{message.kind}:{message.key}:{message.at}",
            "kind": message.kind,
            "key": message.key,
            "title": message.title,
            "text": message.text,
            "at": message.at,
        }
        request = _post(self.url, payload)
        # Signed when it is sent, so that a message that waited is not refused as old.
        request.headers[webhook.HEADER] = webhook.sign(self.secret, request.body, now)
        return request


@dataclass(frozen=True, slots=True)
class Email:
    sender: str
    recipient: str

    def mail(self, message: Message) -> EmailMessage:
        mail = EmailMessage()
        mail["From"], mail["To"] = self.sender, self.recipient
        mail["Subject"] = f"[{message.kind}] {message.title}"
        mail.set_content(message.text)
        return mail


Channel = Slack | Discord | Telegram | Webhook | Email
