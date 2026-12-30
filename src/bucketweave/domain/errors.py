"""The one exception type of the public API, and the classification of provider failures."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from .. import _contract

FailureClass = Literal["connect", "throttled", "transient", "quota", "auth", "invalid", "missing", "integrity"]


class BucketWeaveError(Exception):
    """Every failure of the library. `code` is stable; the text never holds a secret, a URL or a value you passed in.

    `native_error()` returns the exception of the SDK or database driver, if there was one. It can hold signed URLs and
    connection strings, so it is not in `str`, `repr`, `cause`, `__context__` or a pickle.
    """

    def __init__(
        self,
        code: str,
        detail: str | None = None,
        *,
        cause: str | None = None,
        retry_after_ms: int | None = None,
        operation_id: str | None = None,
        provider_id: str | None = None,
        reasons: Mapping[str, str] | None = None,
        bytes_delivered: int | None = None,
        native: BaseException | None = None,
    ) -> None:
        entry = _contract.error_texts()[code]
        self.code = code
        self.message: str = entry["message"]
        self.detail = detail
        self.retryable: bool = entry["retryable"]
        self.uncertain: bool = entry["uncertain"]
        self.cause = cause
        self.retry_after_ms = retry_after_ms
        self.operation_id = operation_id
        self.provider_id = provider_id
        self.reasons = dict(reasons) if reasons is not None else None
        self.bytes_delivered = bytes_delivered
        # A closure, so that tools which dump the attributes of an exception show nothing of it.
        self.native_error: Callable[[], BaseException | None] = lambda: native
        super().__init__(f"{code}: {self.message}" + (f" ({detail})" if detail else ""))

    def to_dict(self) -> dict[str, Any]:
        """The portable JSON form."""
        fields: dict[str, Any] = {
            "code": self.code,
            "message": self.message,
            "detail": self.detail,
            "retryable": self.retryable,
            "uncertain": self.uncertain,
            "cause": self.cause,
            "retryAfterMs": self.retry_after_ms,
            "operationId": self.operation_id,
            "providerId": self.provider_id,
            "reasons": self.reasons,
            "bytesDelivered": None if self.bytes_delivered is None else str(self.bytes_delivered),
        }
        return {name: value for name, value in fields.items() if value is not None}

    def __reduce__(self) -> tuple[Any, ...]:
        return _rebuild, (
            self.code,
            {
                "detail": self.detail,
                "cause": self.cause,
                "retry_after_ms": self.retry_after_ms,
                "operation_id": self.operation_id,
                "provider_id": self.provider_id,
                "reasons": self.reasons,
                "bytes_delivered": self.bytes_delivered,
            },
        )


def _rebuild(code: str, fields: dict[str, Any]) -> BucketWeaveError:
    return BucketWeaveError(code, **fields)


def invalid_config(path: str, problem: str) -> BucketWeaveError:
    return BucketWeaveError("INVALID_CONFIG", f"{path}: {problem}")


def invalid_argument(name: str, problem: str) -> BucketWeaveError:
    return BucketWeaveError("INVALID_ARGUMENT", f"{name}: {problem}")


@dataclass(frozen=True, slots=True)
class Action:
    """What may be tried next after a failure (SPEC section 9)."""

    failure_class: FailureClass
    same_target: str
    other_target: str
    code: str


def classify(
    *,
    status: int | None = None,
    code: str | None = None,
    message: str | None = None,
    network: str | None = None,
    bytes_sent: bool = True,
    recorded_copy: bool = False,
) -> FailureClass:
    """Sort what came back from a provider. A code decides before the status, also inside a 200 answer.

    `network`: there was no answer, and why.
    """
    if network is not None:
        if network == "tls-verify":
            return "auth"
        return "transient" if bytes_sent else "connect"
    data = _contract.errors()
    if code is not None:
        for rule in data["upstreamQuotaMessages"]:
            if code == rule["code"] and rule["contains"] in (message or "").lower():
                return "quota"
        for name, codes in data["upstreamCodes"].items():
            if code in codes:
                return name  # type: ignore[no-any-return]
        if any(code == rule["upstreamCode"] for rule in data["failureCodeOverrides"]):
            return "invalid"
    if status == 429:
        return "throttled"
    if status == 507:
        return "quota"
    if status in (401, 403):
        return "auth"
    if status == 404 and recorded_copy:
        return "missing"
    if status == 408 or (status is not None and status >= 500 and status != 501):
        return "transient"
    return "invalid"


def action_for(
    failure_class: FailureClass,
    *,
    status: int | None = None,
    upstream_code: str | None = None,
    caller_checksum_wrong: bool = False,
) -> Action:
    data = _contract.errors()
    row = next(entry for entry in data["failureClasses"] if entry["class"] == failure_class)
    code = row["code"]
    for rule in data["failureCodeOverrides"]:
        if rule["class"] == failure_class and (status == rule["status"] or upstream_code == rule["upstreamCode"]):
            code = rule["code"]
    if caller_checksum_wrong:
        return Action(failure_class, "stop", "no", code)
    return Action(failure_class, row["sameTarget"], row["otherTarget"], code)
