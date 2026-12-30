"""The role presets of the authorization example, as a table and through the client."""

from collections.abc import Callable

import pytest
from authorization import ACTIONS, IRREVERSIBLE, STEP_UP_MS, Member, authorizer
from support import NOW, Memory, memory_config

from bucketweave import AuthRequest, BucketWeaveError, Client

VIEW = {"read", "list", "presign-read"}
DEVELOP = VIEW | {
    "write",
    "delete",
    "presign-write",
    "complete",
    "abort",
    "copy-source",
    "copy-destination",
    "version-read",
}
OPERATE = VIEW | {"version-read", "maintain", "export", "audit"}


def decides(member: Member | None, action: str, *, strong_auth_at: object = None, **what: str) -> bool:
    attributes = {} if strong_auth_at is None else {"strong_auth_at": strong_auth_at}
    request = AuthRequest("u", action, "app", attributes=attributes, **what)
    return authorizer(lambda principal: member, lambda: NOW)(request)


@pytest.mark.parametrize(
    ("role", "allowed"),
    [
        ("viewer", VIEW),
        ("developer", DEVELOP),
        ("operator", OPERATE),
        ("administrator", set(ACTIONS)),
        ("root", set()),
    ],
)
def test_each_role_has_exactly_its_actions(role: str, allowed: set[str]) -> None:
    member = Member(role, None)
    assert {action for action in ACTIONS if decides(member, action, strong_auth_at=NOW)} == allowed
    assert not decides(member, "something-new", strong_auth_at=NOW)


def test_the_actions_are_those_of_the_contract() -> None:
    assert len(ACTIONS) == 18
    assert ACTIONS >= IRREVERSIBLE


def test_somebody_unknown_may_do_nothing() -> None:
    assert not decides(None, "read", key="acme/a")


@pytest.mark.parametrize("action", sorted(IRREVERSIBLE))
def test_irreversible_actions_need_a_recent_strong_authentication(action: str) -> None:
    admin = Member("administrator", None)
    assert decides(admin, action, strong_auth_at=NOW - STEP_UP_MS)
    for proved in (None, NOW - STEP_UP_MS - 1, NOW + 1, str(NOW)):
        assert not decides(admin, action, strong_auth_at=proved)


@pytest.mark.parametrize(
    ("what", "allowed"),
    [
        ({"key": "acme/report"}, True),
        ({"prefix": "acme/"}, True),
        ({"key": "acme-evil/report"}, False),
        ({"key": "other/report"}, False),
        ({"prefix": ""}, False),
        ({"prefix": "acme"}, False),
        ({}, False),
    ],
)
def test_a_tenant_member_stays_below_the_tenant_prefix(what: dict[str, str], allowed: bool) -> None:
    assert decides(Member("administrator", "acme"), "list", **what) is allowed


def test_a_role_taken_away_before_completion_publishes_nothing(
    open_client: Callable[..., Client], store: Memory
) -> None:
    members = {"dev": Member("developer", "acme"), "boss": Member("administrator", None)}
    client = open_client(memory_config({"mem": store}, authorizer=authorizer(members.get)))
    ticket = client.presign_put("acme/a", size=3, content_type="text/plain", principal="dev")
    store.objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (b"abc", "text/plain")

    members["dev"] = Member("viewer", "acme")
    with pytest.raises(BucketWeaveError, match="ACCESS_DENIED"):
        client.complete_upload(ticket.upload_id, principal="dev")
    with pytest.raises(BucketWeaveError, match="NOT_FOUND"):
        client.head("acme/a", principal="boss")

    members["dev"] = Member("developer", "acme")
    assert client.complete_upload(ticket.upload_id, principal="dev").size == 3
