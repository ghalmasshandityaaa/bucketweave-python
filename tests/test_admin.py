"""Changes to buckets through the client: who may, what is refused before a request, and what is recorded."""

from collections.abc import Callable
from typing import Any

import pytest
from support import Memory, memory_config, s3_provider, unique

from bucketweave import BucketWeaveError, Client
from bucketweave.ports import CorsRule

Open = Callable[..., Client]
RULE = CorsRule(("https://app.example",), ("PUT",), ("content-type",), 60)


def code_of(call: Callable[[], Any]) -> str:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    return caught.value.code


def test_a_bucket_through_the_client(open_client: Open, prefix: str) -> None:
    allowed = {"admin", "audit"}
    provider = s3_provider("B", prefix, bucket=unique("bw-py-"), capabilities={"versionedBucket": True})
    client = open_client(memory_config({}, providers=[provider], authorizer=lambda request: request.action in allowed))
    who: Any = {"principal": "ops", "attributes": {"actor": "ops"}}
    client.audit.enable(**who)
    assert not client.admin.inspect_bucket("b", **who).exists
    client.admin.create_bucket("b", **who)
    try:
        client.admin.set_cors("b", [RULE], **who)
        client.admin.expire_staging("b", 8, **who)
        client.admin.set_versioning("b", True, **who)
        state = client.admin.inspect_bucket("b", **who)
        assert (state.versioning, state.cors, state.staging_expiry_days) == (True, (RULE,), 8)
        allowed.remove("admin")
        assert code_of(lambda: client.admin.set_cors("b", [], **who)) == "ACCESS_DENIED"
        allowed.add("admin")
    finally:
        client.admin.delete_empty_bucket("b", **who)
    assert code_of(lambda: client.admin.set_cors("b", [RULE], **who)) == "PROVIDER_REJECTED"
    rows = client.audit.list(**who)
    assert [(row.details.get("change"), row.outcome) for row in rows] == [
        ("create-bucket", "ok"),
        ("set-cors", "ok"),
        ("expire-staging", "ok"),
        ("set-versioning", "ok"),
        (None, "denied"),
        ("delete-bucket", "ok"),
        ("set-cors", "failed"),
    ]
    assert {row.actor for row in rows} == {"ops"}


def test_what_is_refused_without_a_request(open_client: Open, prefix: str) -> None:
    unreachable = {"endpoint": "http://127.0.0.1:1"}
    client = open_client(memory_config({}, providers=[s3_provider("B", prefix, **unreachable)]))
    assert code_of(lambda: client.admin.set_versioning("b", True)) == "CONFLICT"  # without versionedBucket
    assert code_of(lambda: client.admin.expire_staging("b", 7)) == "INVALID_ARGUMENT"  # a ticket can last as long
    assert code_of(lambda: client.admin.set_cors("b", [CorsRule((), ("PUT",))])) == "INVALID_ARGUMENT"
    assert code_of(lambda: client.admin.set_cors("b", [CorsRule(("*",), ("TRACE",))])) == "INVALID_ARGUMENT"
    assert code_of(lambda: client.admin.inspect_bucket("nobody")) == "INVALID_ARGUMENT"
    readonly = open_client(memory_config({}, providers=[s3_provider("B", prefix, mode="read-only", **unreachable)]))
    assert code_of(lambda: readonly.admin.create_bucket("b")) == "CONFLICT"
    minio = open_client(memory_config({}, providers=[s3_provider("C", prefix, **unreachable)]))
    assert code_of(lambda: minio.admin.set_cors("c", [RULE])) == "UNSUPPORTED"
    own = open_client(memory_config({"mem": Memory()}))
    assert code_of(lambda: own.admin.inspect_bucket("mem")) == "UNSUPPORTED"
