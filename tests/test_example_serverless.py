"""The serverless example with its catalog in a real Postgres."""

import base64
import json
from collections.abc import Iterator
from functools import partial
from typing import Any

import pytest
from serverless import RESERVE_MS, Function
from support import Clock, Memory, memory_config, server_databases

from bucketweave import BucketWeaveError, Client, ClientConfig


@pytest.fixture
def url() -> Iterator[str]:
    yield from server_databases("postgres")


@pytest.fixture
def store() -> Memory:
    return Memory()


@pytest.fixture
def current(url: str, store: Memory) -> list[ClientConfig]:
    """The configuration that the function loads. The tables are made here, as a deploy step would."""
    config: ClientConfig = memory_config({"mem": store}, database={"url": url})
    Client(config).close()
    return [config]


@pytest.fixture
def function(current: list[ClientConfig]) -> Iterator[Function]:
    made = Function(lambda: current[-1])
    yield made
    made.close()


def event(path: str, body: object = None, *, user: str | None = "alice", encoded: bool = False) -> dict[str, Any]:
    text = json.dumps(body)
    claims = {} if user is None else {"jwt": {"claims": {"sub": user}}}
    return {
        "rawPath": path,
        "requestContext": {"http": {"method": "POST"}, "authorizer": claims},
        "body": base64.b64encode(text.encode()).decode() if encoded else text,
        "isBase64Encoded": encoded,
    }


class Context:
    def __init__(self, remaining: int) -> None:
        self.remaining = remaining

    def get_remaining_time_in_millis(self) -> int:
        return self.remaining


@pytest.mark.parametrize("encoded", [False, True])
def test_a_ticket_and_its_completion(function: Function, store: Memory, encoded: bool) -> None:
    asked = event("/uploads", {"size": 3, "contentType": "image/png"}, encoded=encoded)
    answer = function.handler(asked)
    assert answer["statusCode"] == 201, answer
    ticket = json.loads(answer["body"])
    store.objects[ticket["url"].removeprefix("mem:").partition("?")[0]] = (b"abc", "image/png")
    complete = f"/uploads/{ticket['uploadId']}/complete"
    assert function.handler(event(complete, user="bob"))["statusCode"] == 404
    done = function.handler(event(complete))
    assert done["statusCode"] == 200
    assert json.loads(done["body"])["key"].startswith("users/alice/")


def test_without_a_verified_user_nothing_is_opened() -> None:
    def load() -> ClientConfig:
        raise AssertionError("not to be called")

    answer = Function(load).handler(event("/uploads", user=None))
    assert answer["statusCode"] == 401


def test_a_warm_instance_keeps_the_client_until_the_configuration_changes(
    function: Function, current: list[ClientConfig]
) -> None:
    first = function.client()
    assert function.client() is first
    current.append({**current[0], "ticket_ttl": 60})
    second = function.client()
    assert second is not first
    assert second.effective_config()["ticket_ttl"] == 60
    with pytest.raises(BucketWeaveError, match="CLOSED"):
        first.exists("a")


def test_a_bad_new_configuration_keeps_the_old_client_open(function: Function, current: list[ClientConfig]) -> None:
    first = function.client()
    current.append({**current[0], "namespace": "Not Valid"})
    with pytest.raises(BucketWeaveError, match="INVALID_CONFIG"):
        function.client()
    assert not first.exists("a")


def test_a_database_without_tables_is_refused_and_not_migrated(store: Memory) -> None:
    for empty in server_databases("postgres"):
        function = Function(partial(memory_config, {"mem": store}, database={"url": empty}))
        answer = function.handler(event("/uploads", {"size": 3, "contentType": "image/png"}))
        assert (answer["statusCode"], json.loads(answer["body"])) == (500, {"error": "SCHEMA"})


def test_scheduled_maintenance_is_bounded_by_the_time_left(
    function: Function, current: list[ClientConfig], store: Memory
) -> None:
    clock = Clock()
    current.append({**current[0], "clock": clock})
    client = function.client()
    client.put("a", b"old")

    def refuse(operation: str, key: str) -> None:
        if operation == "delete":
            raise RuntimeError("the store is away")

    store.before = refuse
    client.delete("a")  # the bytes are left to maintenance
    store.before = lambda operation, key: None

    clock.advance(3_600_000)  # past the pause before another attempt

    assert function.scheduled({}, Context(RESERVE_MS)) == {"skipped": "not enough time left"}
    assert store.objects
    report = function.scheduled({}, Context(60_000))
    assert (int(report["completed"]), int(report["failed"])) == (1, 0)
    assert not store.objects
