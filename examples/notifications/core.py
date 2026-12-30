"""What to say and when: no I/O, and the clock is given.

An incident has a key. It is announced once, again only after the cooldown and while it is still being seen (a
higher usage level at once), and its recovery is told only if it was announced. During maintenance nothing is said;
what is still open afterwards is said then. Events of one kind (type, provider, code) share a key, so a burst is one
message and the latest of the rest follows after the cooldown.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal

from bucketweave import Event, Usage

Kind = Literal["threshold", "incident", "recovery"]


@dataclass(frozen=True, slots=True)
class Message:
    kind: Kind
    key: str
    title: str
    text: str
    """Plain text. Every channel escapes it for itself."""
    at: int


@dataclass(slots=True)
class _State:
    kind: Kind = "incident"
    title: str = ""
    text: str = ""
    open: bool = False
    due: bool = False
    told: bool = False
    """The channels heard of it and not yet of its end."""
    level: int = 0
    sent_level: int = 0
    sent_at: int | None = None


def _plain(value: object) -> str:
    return "".join(character for character in str(value) if character.isprintable())[:100]


class Incidents:
    """Not thread-safe: `Notifier` holds a lock around it."""

    def __init__(
        self,
        *,
        now: Callable[[], int],
        cooldown_ms: int = 3_600_000,
        levels: Sequence[int] = (80, 95, 100),
        maintenance: Callable[[int], bool] = lambda at: False,
    ) -> None:
        """`now` and the argument of `maintenance` are milliseconds. `levels` are percent of a limit."""
        self.now = now
        self._cooldown = cooldown_ms
        self._levels = sorted(levels)
        self._maintenance = maintenance
        self._states: dict[str, _State] = {}

    def observe(self, event: Event) -> list[Message]:
        provider, code, outcome = _plain(event.provider_id), _plain(event.code), _plain(event.outcome)
        where, operation = f"{_plain(event.namespace)}: ", _plain(event.operation_id)
        match event.type:
            case "quota.warning":
                text = f"{where}provider {provider} passed the warning level of {outcome}."
                return self._open(f"quota.warning/{provider}/{outcome}", "threshold", "Quota warning", text)
            case "quota.exhausted":
                text = f"{where}provider {provider} has no room left ({outcome})."
                return self._open(f"quota.exhausted/{provider}", "incident", "Quota exhausted", text)
            case "provider.opened":
                text = f"{where}provider {provider} fails {outcome} requests and is skipped."
                return self._open(f"provider/{provider}/{outcome}", "incident", "Provider failing", text)
            case "provider.closed":
                text = f"{where}provider {provider} answers {outcome} requests again."
                return self._close(f"provider/{provider}/{outcome}", "Provider recovered", text)
            case "job.failed":
                text = f"{where}a job failed with {code}, operation {operation}."
                return self._open(f"job.failed/{code}", "incident", "Job failed", text)
            case "transfer.uncertain":
                text = f"{where}the outcome of operation {operation} is unknown."
                return self._open("transfer.uncertain", "incident", "Outcome unknown", text)
            case "content.quarantined":
                text = f"{where}content was rejected with {code}, operation {operation}."
                return self._open(f"content.quarantined/{code}", "incident", "Content quarantined", text)
            case "copy.quarantined":
                text = f"{where}a copy on provider {provider} was set aside, operation {operation}."
                return self._open(f"copy.quarantined/{provider}", "incident", "Copy quarantined", text)
        return []

    def usage(self, usage: Usage) -> list[Message]:
        """Compare `client.usage()` with the levels. Entries without a limit say nothing."""
        messages: list[Message] = []
        for row in usage.groups:
            if not row.max:
                continue
            percent = (row.committed + row.reserved + row.external) * 100 // row.max
            level = max((level for level in self._levels if percent >= level), default=0)
            group, metric, window = _plain(row.billing_group), _plain(row.metric), _plain(row.window)
            key = f"usage/{group}/{metric}/{window}"
            what = f"{metric} (window {window}) of billing group {group} is at {percent}% of its limit."
            if level:
                messages += self._open(key, "threshold", "Usage threshold", what, level)
            else:
                messages += self._close(key, "Usage back to normal", what)
        return messages

    def due(self) -> list[Message]:
        """What waited for the end of a maintenance window or of a cooldown."""
        return [message for key in self._states for message in self._say(key)]

    def _open(self, key: str, kind: Kind, title: str, text: str, level: int = 0) -> list[Message]:
        state = self._states.setdefault(key, _State())
        state.kind, state.title, state.text, state.level = kind, title, text, level
        state.open = state.due = True
        return self._say(key)

    def _close(self, key: str, title: str, text: str) -> list[Message]:
        state = self._states.get(key)
        if state is None or not state.open:
            return []
        state.title, state.text = title, text
        state.open = state.due = False
        return self._say(key)

    def _say(self, key: str) -> list[Message]:
        state, at = self._states[key], self.now()
        if self._maintenance(at):
            return []
        if state.open and state.due:
            cooled = state.sent_at is None or at - state.sent_at >= self._cooldown
            if not (cooled or (state.told and state.level > state.sent_level)):
                return []
            state.due, state.told, state.sent_at, state.sent_level = False, True, at, state.level
            return [Message(state.kind, key, state.title, state.text, at)]
        if not state.open and state.told:
            state.told = False
            return [Message("recovery", key, state.title, state.text, at)]
        return []
