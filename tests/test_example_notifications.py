"""The decision core with its own clock, the exact request of each channel, the queue, and a real client."""

import json
from collections.abc import Callable
from email.message import EmailMessage
from typing import Any

import pytest
from notifications import Discord, Email, HttpRequest, Incidents, Message, Notifier, Slack, Telegram, Webhook
from support import NOW, Clock, Memory, memory_config

from bucketweave import BucketWeaveError, Client, Event, Usage, UsageGroup, webhook
from bucketweave.ports import ProviderFailure

HOUR = 3_600_000


def event(event_type: str, **fields: Any) -> Event:
    fields.setdefault("outcome", "write")
    fields.setdefault("provider_id", "r2")
    return Event(id="e", type=event_type, at=NOW, namespace="app", **fields)


def used(percent: int) -> Usage:
    rows = (
        UsageGroup("g", "bytes", "month", percent - 2, 1, 1, max=100),
        UsageGroup("g", "objects", "none", 10**9, 0, 0),
    )
    return Usage(rows, 0, 0, 0, "1", NOW)


def kinds(messages: list[Message]) -> list[str]:
    return [message.kind for message in messages]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def core(clock: Clock) -> Incidents:
    return Incidents(now=clock, cooldown_ms=HOUR)


def test_an_incident_is_told_once_and_again_only_after_the_cooldown(core: Incidents, clock: Clock) -> None:
    [first] = core.observe(event("provider.opened"))
    assert (first.kind, first.key, first.at) == ("incident", "provider/r2/write", NOW)
    assert core.observe(event("provider.opened")) == []
    assert kinds(core.observe(event("provider.opened", outcome="read"))) == ["incident"]
    assert kinds(core.observe(event("provider.opened", provider_id="b2"))) == ["incident"]
    clock.advance(HOUR - 1)
    assert core.due() == []
    clock.advance(1)
    # It was seen again within the cooldown, so it is repeated now; the others were not.
    assert [message.key for message in core.due()] == ["provider/r2/write"]
    assert core.due() == []


def test_a_recovery_is_told_only_after_an_announcement(core: Incidents, clock: Clock) -> None:
    assert core.observe(event("provider.closed")) == []
    core.observe(event("provider.opened"))
    assert kinds(core.observe(event("provider.closed"))) == ["recovery"]
    assert core.observe(event("provider.closed")) == []
    # It flaps: within the cooldown it is not announced, so its end is not either.
    assert core.observe(event("provider.opened")) == []
    assert core.observe(event("provider.closed")) == []
    core.observe(event("provider.opened"))
    clock.advance(HOUR)
    assert kinds(core.due()) == ["incident"]
    assert kinds(core.observe(event("provider.closed"))) == ["recovery"]


def test_maintenance_holds_back_and_then_tells_what_is_still_open(clock: Clock) -> None:
    core = Incidents(now=clock, maintenance=lambda at: NOW + 10 <= at < NOW + 100)
    core.observe(event("provider.opened", provider_id="before"))
    clock.advance(10)
    assert core.observe(event("provider.closed", provider_id="before")) == []
    assert core.observe(event("provider.opened", provider_id="stays")) == []
    assert core.observe(event("provider.opened", provider_id="passes")) == []
    assert core.observe(event("provider.closed", provider_id="passes")) == []
    assert core.due() == []
    clock.advance(90)
    assert [(message.kind, message.key) for message in core.due()] == [
        ("recovery", "provider/before/write"),
        ("incident", "provider/stays/write"),
    ]


def test_usage_levels(core: Incidents, clock: Clock) -> None:
    assert core.usage(used(79)) == []
    [warned] = core.usage(used(80))
    assert (warned.kind, warned.key) == ("threshold", "usage/g/bytes/month")
    assert warned.text == "bytes (window month) of billing group g is at 80% of its limit."
    assert core.usage(used(90)) == []
    assert kinds(core.usage(used(96))) == ["threshold"]  # a higher level does not wait
    assert core.usage(used(85)) == []
    assert kinds(core.usage(used(10))) == ["recovery"]
    assert core.usage(used(10)) == []


@pytest.mark.parametrize(
    ("event_type", "kind"),
    [
        ("quota.warning", "threshold"),
        ("quota.exhausted", "incident"),
        ("job.failed", "incident"),
        ("transfer.uncertain", "incident"),
        ("content.quarantined", "incident"),
        ("copy.quarantined", "incident"),
    ],
)
def test_the_events_that_are_told(core: Incidents, event_type: str, kind: str) -> None:
    assert kinds(core.observe(event(event_type, operation_id="op", code="X"))) == [kind]
    assert core.observe(event("object.created")) == []


def test_control_characters_leave_the_ids(core: Incidents) -> None:
    [message] = core.observe(event("provider.opened", provider_id="a\r\nBcc: x\x00"))
    assert message.text == "app: provider aBcc: x fails write requests and is skipped."


# The request of each channel

MESSAGE = Message("incident", "provider/x/write", "Provider failing", "<!channel> & *a_b* [c](d) @everyone", NOW)


def sent_body(request: HttpRequest) -> Any:
    assert request.headers["content-type"] == "application/json"
    return json.loads(request.body)


def test_slack() -> None:
    request = Slack("https://hooks.example/T/secret").request(MESSAGE, NOW)
    assert request.url == "https://hooks.example/T/secret"
    assert sent_body(request) == {
        "text": "Provider failing\n&lt;!channel&gt; &amp; *a_b* [c](d) @everyone",
        "mrkdwn": False,
    }


def test_discord() -> None:
    assert sent_body(Discord("https://discord.example/secret").request(MESSAGE, NOW)) == {
        "content": "Provider failing\n\\<!channel\\> & \\*a\\_b\\* \\[c\\]\\(d\\) @everyone",
        "allowed_mentions": {"parse": []},
    }


def test_telegram() -> None:
    request = Telegram("123:secret", "-100").request(MESSAGE, NOW)
    assert request.url == "https://api.telegram.org/bot123:secret/sendMessage"
    assert sent_body(request) == {
        "chat_id": "-100",
        "text": f"Provider failing\n{MESSAGE.text}",
        "link_preview_options": {"is_disabled": True},
    }


def test_webhook() -> None:
    request = Webhook("https://app.example/hook", "secret").request(MESSAGE, NOW + 5)
    assert webhook.verify("secret", request.body, request.headers[webhook.HEADER], NOW + 5)
    assert sent_body(request) == {
        "id": f"incident:provider/x/write:{NOW}",
        "kind": "incident",
        "key": "provider/x/write",
        "title": "Provider failing",
        "text": MESSAGE.text,
        "at": NOW,
    }


def test_email() -> None:
    mail = Email("from@example.com", "to@example.com").mail(MESSAGE)
    assert (mail["From"], mail["To"], mail["Subject"]) == (
        "from@example.com",
        "to@example.com",
        "[incident] Provider failing",
    )
    assert mail.get_content() == MESSAGE.text + "\n"


def test_secrets_are_not_in_repr() -> None:
    channels: list[Slack | Discord | Telegram | Webhook] = [
        Slack("u-secret"),
        Discord("u-secret"),
        Telegram("t-secret", "1"),
        Webhook("u-secret", "k-secret"),
    ]
    for channel in channels:
        assert "secret" not in repr(channel)
        assert "secret" not in repr(channel.request(MESSAGE, NOW))


# The queue


class Transport:
    def __init__(self) -> None:
        self.requests: list[HttpRequest] = []
        self.mails: list[EmailMessage] = []
        self.down: set[str] = set()

    def send(self, request: HttpRequest) -> None:
        if request.url in self.down:
            raise ConnectionError(f"cannot reach {request.url}")
        self.requests.append(request)

    def told(self, url: str) -> list[str]:
        return [json.loads(request.body)["text"].splitlines()[1] for request in self.requests if request.url == url]


def test_a_failed_channel_keeps_its_messages_in_order(core: Incidents, caplog: pytest.LogCaptureFixture) -> None:
    transport = Transport()
    notifier = Notifier(
        core,
        [Slack("a-secret"), Slack("b"), Email("f@x", "t@x")],
        send=transport.send,
        send_mail=transport.mails.append,
    )
    transport.down = {"a-secret"}
    notifier.on_event(event("provider.opened"))
    assert not transport.requests  # nothing is sent before `flush`
    notifier.on_event(event("provider.closed"))
    notifier.flush()
    assert (len(transport.told("b")), len(transport.mails), notifier.pending) == (2, 2, 2)
    assert "secret" not in caplog.text
    transport.down = set()
    notifier.flush()
    assert transport.told("a-secret") == transport.told("b")
    assert notifier.pending == 0


def test_the_queue_and_the_attempts_are_bounded(clock: Clock) -> None:
    transport = Transport()
    notifier = Notifier(Incidents(now=clock), [Slack("a")], send=transport.send, max_pending=2, max_attempts=2)
    for provider in ("one", "two", "three"):
        notifier.on_event(event("provider.opened", provider_id=provider))
    assert notifier.pending == 2  # the oldest went
    transport.down = {"a"}
    notifier.flush()
    notifier.flush()
    assert notifier.pending == 1  # "two" was tried twice
    transport.down = set()
    notifier.flush()
    assert ["three" in text for text in transport.told("a")] == [True]


def test_an_email_channel_needs_a_mailer(core: Incidents) -> None:
    with pytest.raises(ValueError, match="send_mail"):
        Notifier(core, [Email("f@x", "t@x")], send=Transport().send)


def test_a_breaker_of_a_real_client(open_client: Callable[..., Client], store: Memory, clock: Clock) -> None:
    transport = Transport()
    notifier = Notifier(Incidents(now=clock), [Slack("s")], send=transport.send)
    client = open_client(memory_config({"mem": store}, clock=clock, on_event=notifier.on_event))

    def down(operation: str, key: str) -> None:
        if operation == "put":
            raise ProviderFailure("transient")

    store.before = down
    for _ in range(2):
        with pytest.raises(BucketWeaveError):
            client.put("k", b"body")
    notifier.flush()
    assert transport.told("s") == ["app: provider mem fails write requests and is skipped."]

    store.before = lambda operation, key: None
    clock.advance(30_000)
    client.put("k", b"body")
    notifier.flush()
    assert transport.told("s")[1:] == ["app: provider mem answers write requests again."]
