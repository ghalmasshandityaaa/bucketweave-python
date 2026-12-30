"""An `authorizer` with role presets, tenant key prefixes and step-up authentication for irreversible actions.

    Client({..., "authorizer": authorizer(members.get)})
    client.delete(key, principal=user_id)

Your application replaces `member_of` with a lookup in its own user directory. It is asked at every decision, so a
role that was taken away counts at once, also between `presign_put` and `complete_upload`. For an irreversible action
pass `attributes={"strong_auth_at": ms}` from your session: the time the user last proved a second factor. Never take
it from the request.
"""

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from bucketweave import AuthRequest

_VIEW = frozenset({"read", "list", "presign-read"})
_CHANGE = frozenset({"write", "delete", "presign-write", "complete", "abort", "copy-source", "copy-destination"})
_OPERATE = frozenset({"version-read", "maintain", "export", "audit"})
IRREVERSIBLE = frozenset({"permanent-delete", "bypass-retention", "admin"})
ACTIONS = _VIEW | _CHANGE | _OPERATE | IRREVERSIBLE | {"version-delete"}
"""The actions of the contract (SPEC section 13)."""
ROLES: Mapping[str, frozenset[str]] = {
    "viewer": _VIEW,
    "developer": _VIEW | _CHANGE | {"version-read"},
    "operator": _VIEW | _OPERATE,
    "administrator": ACTIONS,
}
STEP_UP_MS = 300_000


@dataclass(frozen=True)
class Member:
    role: str
    tenant: str | None
    """Keys below `<tenant>/` only. None: platform staff, every key and the calls that have no key."""


def _now() -> int:
    return time.time_ns() // 1_000_000


def authorizer(
    member_of: Callable[[Any], Member | None], clock: Callable[[], int] = _now
) -> Callable[[AuthRequest], bool]:
    def decide(request: AuthRequest) -> bool:
        member = member_of(request.principal)
        if member is None or request.action not in ROLES.get(member.role, frozenset()):
            return False
        if member.tenant is not None:
            scope = request.key if request.key is not None else request.prefix
            if scope is None or not scope.startswith(f"{member.tenant}/"):
                return False
        if request.action in IRREVERSIBLE:
            proved = request.attributes.get("strong_auth_at")
            return type(proved) is int and 0 <= clock() - proved <= STEP_UP_MS
        return True

    return decide
