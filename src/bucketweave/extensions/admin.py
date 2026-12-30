"""`client.admin`: the few changes to a bucket that the library's own work needs."""

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, TypeVar, Unpack

from ..aio import AsyncNamespace, lifted
from ..domain.config import Provider
from ..domain.errors import BucketWeaveError, invalid_argument
from ..options import CallOptions
from ..ports import Admin as AdminPort
from ..ports import BucketState, CorsRule, ProviderFailure
from ..usecases.engine import Operation, failure_error
from ..usecases.journal import note

if TYPE_CHECKING:
    from ..client import Client

T = TypeVar("T")
DAY_S = 86_400
METHODS = ("GET", "HEAD", "PUT", "POST", "DELETE")


class Admin:
    """Each call needs the action `admin`, and credentials that may administrate the bucket.

    Keep such credentials out of the process that serves users: a client for this can be opened, used and closed.
    """

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def inspect_bucket(self, provider_id: str, **call: Unpack[CallOptions]) -> BucketState:
        with self._engine.operation(**call) as op:
            return _send(op, provider_id, None, lambda bucket: bucket.inspect_bucket())

    def create_bucket(self, provider_id: str, **call: Unpack[CallOptions]) -> None:
        self._change(call, provider_id, "create-bucket", None, lambda bucket: bucket.create_bucket())

    def delete_empty_bucket(self, provider_id: str, **call: Unpack[CallOptions]) -> None:
        """Fails with PROVIDER_REJECTED while anything is in the bucket."""
        self._change(call, provider_id, "delete-bucket", None, lambda bucket: bucket.delete_bucket())

    def set_cors(self, provider_id: str, rules: Sequence[CorsRule], **call: Unpack[CallOptions]) -> None:
        """Replace all CORS rules of the bucket. For direct upload allow `PUT` and the headers of the ticket."""
        for index, rule in enumerate(rules):
            if not isinstance(rule, CorsRule) or not rule.origins or not rule.methods or set(rule.methods) - {*METHODS}:
                raise invalid_argument(f"rules[{index}]", "must be a CorsRule with origins and known methods")
        self._change(call, provider_id, "set-cors", "cors", lambda bucket: bucket.set_cors(tuple(rules)))

    def set_versioning(self, provider_id: str, enabled: bool, **call: Unpack[CallOptions]) -> None:
        """Versions kept by the provider, which `client.versions` does not need.

        Set the capability `versionedBucket` of this provider before you turn it on: without it deleted bytes would
        stay in the bucket.
        """
        with self._engine.operation(**call) as op:
            provider = _provider(op, provider_id)
            if enabled and not provider.can("versionedBucket"):
                raise BucketWeaveError("CONFLICT", "set the capability versionedBucket first", provider_id=provider_id)
        self._change(call, provider_id, "set-versioning", "versioning", lambda bucket: bucket.set_versioning(enabled))

    def expire_staging(self, provider_id: str, days: int, **call: Unpack[CallOptions]) -> None:
        """Let the provider delete abandoned direct uploads by itself. Published objects are never below this prefix."""
        with self._engine.operation(**call) as op:
            provider = _provider(op, provider_id)
            least = op.config.max_ttl // DAY_S + 1
            if type(days) is not int or not least <= days <= 3650:
                raise invalid_argument("days", f"must be an integer from {least}, longer than a ticket can last")
        prefix = f"{provider.managed_prefix}/s/"
        self._change(
            call, provider_id, "expire-staging", "lifecycle", lambda bucket: bucket.expire_staging(prefix, days)
        )

    def _change(
        self,
        call: CallOptions,
        provider_id: str,
        what: str,
        capability: str | None,
        request: Callable[[AdminPort], None],
    ) -> None:
        with self._engine.operation(**call) as op:
            error = None
            try:
                _send(op, provider_id, capability, request, change=True)
            except BucketWeaveError as failed:
                error = failed
            if error is None or error.code != "ACCESS_DENIED":
                outcome: Mapping[str, Any] = {"outcome": "failed", "code": error.code} if error else {}
                note(op, action="admin", provider_id=provider_id, details={"change": what}, **outcome)
            if error is not None:
                raise error


def _provider(op: Operation, provider_id: str) -> Provider:
    op.authorize("admin")
    provider = op.config.provider(provider_id)
    if provider is None or provider.mode == "disabled":
        raise invalid_argument("provider_id", "names no enabled provider")
    return provider


def _send(
    op: Operation, provider_id: str, capability: str | None, request: Callable[[AdminPort], T], change: bool = False
) -> T:
    provider = _provider(op, provider_id)
    bucket = op.backend(provider)
    if not isinstance(bucket, AdminPort):
        raise BucketWeaveError("UNSUPPORTED", "the driver has no administration", provider_id=provider_id)
    if capability is not None and not provider.can(capability):
        raise BucketWeaveError("UNSUPPORTED", f"capability {capability}", provider_id=provider_id)
    if change and provider.mode == "read-only":
        raise BucketWeaveError("CONFLICT", "the provider is read-only", provider_id=provider_id)
    failure = None
    try:
        # Providers bill these like listings.
        return op.call(provider, "read", "list", lambda: request(bucket))
    except ProviderFailure as error:
        failure = error
    finally:
        op.record_sent(provider)
    raise failure_error(failure, provider_id=provider_id)


class AsyncAdmin(AsyncNamespace):
    inspect_bucket = lifted("admin", Admin.inspect_bucket)
    create_bucket = lifted("admin", Admin.create_bucket)
    delete_empty_bucket = lifted("admin", Admin.delete_empty_bucket)
    set_cors = lifted("admin", Admin.set_cors)
    set_versioning = lifted("admin", Admin.set_versioning)
    expire_staging = lifted("admin", Admin.expire_staging)
