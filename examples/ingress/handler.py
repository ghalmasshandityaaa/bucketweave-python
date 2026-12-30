"""The typed import command and the handler that every source shares.

The application replaces the dead-letter sink, and the fetcher when messages carry references instead of bytes. The
fetcher decides which references it opens: a reference comes from outside, so never open any URL it names.
"""

import base64
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, BinaryIO

from bucketweave import BucketWeaveError, Client

log = logging.getLogger(__name__)

# These say something about the message itself, and the same message gets the same answer again. CONFLICT and
# CONTENT_CHECK_FAILED end the operation of the token, so a redelivery could only fail the same way.
NEVER = frozenset(
    {
        "CONFLICT",
        "CONTENT_CHECK_FAILED",
        "CONTENT_REJECTED",
        "IDEMPOTENCY_MISMATCH",
        "INTEGRITY",
        "INVALID_ARGUMENT",
    }
)


class Outcome(Enum):
    DONE = "done"
    """Persisted, now or by an earlier delivery: acknowledge."""
    RETRY = "retry"
    """Not known to be persisted: do not acknowledge, let it be delivered again."""
    POISON = "poison"
    """Can never be stored: hand it to the dead-letter sink, then acknowledge."""


class Rejected(Exception):
    """The message can never be imported. A fetcher raises it for a reference the application will not open."""


@dataclass(frozen=True, slots=True)
class ImportCommand:
    """One object to store. Exactly one of `data` and `reference` is set."""

    source: str
    message_id: str
    key: str
    size: int
    content_type: str = "application/octet-stream"
    data: bytes | None = field(default=None, repr=False)
    reference: str | None = field(default=None, repr=False)
    """What the fetcher opens. It may be a signed URL, so it is not in `repr`."""
    sha256: str | None = None


DeadLetters = Callable[[str, bytes, str | None], None]
"""Keeps (source, payload, message id of the transport) for a person to look at. Raise when it could not."""
Fetch = Callable[[str], BinaryIO]


def _no_fetch(reference: str) -> BinaryIO:
    raise Rejected("references are not accepted")


def decode(source: str, payload: bytes, message_id: str | None = None) -> ImportCommand:
    """The JSON form the sources share: `key`, `size`, `data` (base64) or `reference`, and optionally `id`,
    `contentType` and `sha256`. The producer's `id` wins over the transport's, so it survives a second publish."""
    try:
        fields = json.loads(payload)
        data = fields.get("data")
        command = ImportCommand(
            source=source,
            message_id=fields.get("id", message_id),
            key=fields["key"],
            size=fields["size"],
            content_type=fields.get("contentType", "application/octet-stream"),
            data=None if data is None else base64.b64decode(data, validate=True),
            reference=fields.get("reference"),
            sha256=fields.get("sha256"),
        )
    except (AttributeError, KeyError, RecursionError, TypeError, ValueError) as error:
        raise Rejected("not an import message") from error
    texts = (command.message_id, command.key, command.content_type, command.reference or "", command.sha256 or "")
    if not all(isinstance(text, str) for text in texts):
        raise Rejected("a field has the wrong type")
    return command


class Ingress:
    """Share one between the sources and threads of a process."""

    def __init__(self, client: Client, dead_letters: DeadLetters, fetch: Fetch = _no_fetch) -> None:
        self._client = client
        self._dead_letters = dead_letters
        self._fetch = fetch

    def handle(self, command: ImportCommand) -> Outcome:
        """Store the object of a command. Never raises for a failure of the store or the fetcher."""
        data, reference = command.data, command.reference
        if not command.source or not command.message_id or (data is None) == (reference is None):
            return Outcome.POISON
        # A JSON array cannot be read two ways, unlike two texts joined by a separator.
        token = json.dumps([command.source, command.message_id])
        more: dict[str, Any] = {} if command.sha256 is None else {"sha256": command.sha256}
        try:
            self._client.put(
                command.key,
                # A function can be called again, so a failed attempt can be repeated.
                data if data is not None else lambda: self._fetch(reference or ""),
                size=command.size,
                content_type=command.content_type,
                idempotency_token=token,
                **more,
            )
        except Rejected:
            return Outcome.POISON
        except BucketWeaveError as error:
            too_large = set((error.reasons or {}).values()) == {"OBJECT_TOO_LARGE"}
            log.warning("import from %s failed: %s", command.source, error.code)
            return Outcome.POISON if error.code in NEVER or too_large else Outcome.RETRY
        except Exception as error:
            # The text of a fetcher's exception can hold a signed URL, so only its type is logged.
            log.warning("import from %s failed: %s", command.source, type(error).__name__)
            return Outcome.RETRY
        return Outcome.DONE

    def judge(self, source: str, payload: bytes, message_id: str | None = None) -> Outcome:
        """Decode and handle. For a source whose broker keeps poison itself; others call `receive`."""
        try:
            command = decode(source, payload, message_id)
        except Rejected:
            return Outcome.POISON
        return self.handle(command)

    def receive(self, source: str, payload: bytes, message_id: str | None = None) -> Outcome:
        """`judge`, and give poison to the sink: `POISON` is returned only once the sink has it."""
        outcome = self.judge(source, payload, message_id)
        if outcome is Outcome.POISON:
            try:
                self._dead_letters(source, payload, message_id)
            except Exception as error:
                log.error("dead-letter sink failed for %s: %s", source, type(error).__name__)
                return Outcome.RETRY
        return outcome
