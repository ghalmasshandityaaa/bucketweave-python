"""Events and audit rows: in the transaction of the change, delivered in order, and a chain that shows tampering."""

import json
from collections.abc import Callable
from typing import Any

import pytest
from support import Clock, Memory, memory_config, query
from test_vectors import cases

from bucketweave import AsyncClient, BucketWeaveError, Client, webhook
from bucketweave.domain.audit import Chain
from bucketweave.ports import ProviderFailure

Open = Callable[..., Client]
MINUTE = 60_000


@cases("audit-chain")
def test_audit_chain(case: Any) -> None:
    chain = Chain()
    chain.add(case["input"]["rows"])
    chain.end(case["input"].get("head"))
    expected = case["expected"]
    assert (chain.bad is None, chain.bad) == (expected["valid"], expected.get("firstBadSeq"))


@cases("webhook")
def test_webhook(case: Any) -> None:
    given, body = case["input"], bytes.fromhex(case["input"]["bodyHex"])
    if given["kind"] == "sign":
        assert webhook.sign(given["secret"], body, given["t"]) == case["expected"]["header"]
    else:
        assert webhook.verify(given["secret"], body, given["header"], given["now"]) == case["expected"]["valid"]


def code_of(call: Callable[[], Any]) -> str:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    return caught.value.code


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(open_client: Open, store: Memory, clock: Clock, database: Any) -> Client:
    client = open_client(memory_config({"mem": store}, database=database, clock=clock))
    client.outbox.enable()
    client.audit.enable()
    return client


def test_every_change_has_its_event_and_its_audit_row(client: Client) -> None:
    who: Any = {"attributes": {"actor": "user:7"}}
    first = client.put("ä", b"one", **who)
    second = client.put("ä", b"two", **who)
    ticket = client.presign_put("up", size=2)
    gone = client.delete("ä", **who)
    assert not client.delete("ä").deleted
    assert code_of(lambda: client.put("ä", b"x", if_revision=99)) == "CONFLICT"
    rows = client.audit.list()
    assert [(row.seq, row.action, row.key, row.revision, row.outcome, row.actor) for row in rows] == [
        (1, "write", "ä", 1, "ok", "user:7"),
        (2, "write", "ä", 2, "ok", "user:7"),
        (3, "delete", "ä", 3, "ok", "user:7"),
    ]
    assert [row.generation for row in rows[:2]] == [first.generation, second.generation]
    assert client.audit.list(key="up") == []
    assert client.audit.list(after=1, limit=1) == rows[1:2]
    report = client.audit.verify_chain()
    assert (report.valid, report.rows, report.first_bad_seq) == (True, 3, None)
    assert report.head == f"3:{rows[2].hash}"

    seen = []
    while events := client.outbox.claim():
        for event in events:
            seen.append((event.type, event.key, event.sequence, event.payload.get("bytes")))
            assert json.loads(event.body) == event.payload
            assert (event.payload["id"], event.payload["type"]) == (event.id, event.type)
            assert "key" not in event.payload
            client.outbox.ack(event.id, event.fence)
    assert seen == [("object.created", "ä", 1, "3"), ("object.replaced", "ä", 2, "3"), ("object.deleted", "ä", 3, "3")]
    assert gone.revision == 3
    client.abort_upload(ticket.upload_id)


def test_nothing_is_recorded_for_what_was_not_published(client: Client, store: Memory) -> None:
    def refuse(operation: str, key: str) -> None:
        raise ProviderFailure("invalid", status=400)

    store.before = refuse
    assert code_of(lambda: client.put("k", b"x")) == "PROVIDER_REJECTED"
    assert (client.outbox.claim(), client.audit.list()) == ([], [])


def test_events_of_one_key_are_delivered_in_order(client: Client, clock: Clock) -> None:
    for key in ("a", "a", "b"):
        client.put(key, b"x")
        clock.advance(1)
    first, other = client.outbox.claim(lease_ms=MINUTE)
    assert [(event.key, event.sequence) for event in (first, other)] == [("a", 1), ("b", 1)]
    assert client.outbox.claim() == []
    client.outbox.ack(other.id, other.fence)
    client.outbox.reschedule(first.id, first.fence, delay_ms=5000, code="HTTP_500")
    assert client.outbox.claim() == []  # the later event of `a` waits for the earlier one
    clock.advance(5000)
    [again] = client.outbox.claim(lease_ms=MINUTE)
    assert (again.id, again.attempt, again.last_error) == (first.id, 2, "HTTP_500")
    clock.advance(MINUTE)
    [taken] = client.outbox.claim()  # nobody acked within the lease
    assert (taken.id, taken.fence, taken.attempt) == (first.id, again.fence + 1, 3)
    assert code_of(lambda: client.outbox.ack(again.id, again.fence)) == "CONFLICT"
    client.outbox.ack(taken.id, taken.fence)
    client.outbox.ack(taken.id, taken.fence)  # its answer was lost
    [last] = client.outbox.claim()
    assert (last.key, last.sequence) == ("a", 2)
    assert code_of(lambda: client.outbox.ack("0" * 32, 0)) == "NOT_FOUND"
    assert code_of(lambda: client.outbox.reschedule(last.id, 0, delay_ms=1, code="a message")) == "INVALID_ARGUMENT"


def test_dead_letters_replay_and_pruning(client: Client, clock: Clock) -> None:
    client.put("k", b"x")
    for attempt in range(20):
        assert client.outbox.dead_letters() == []
        [event] = client.outbox.claim()
        assert event.attempt == attempt + 1
        client.outbox.reschedule(event.id, event.fence, delay_ms=0, code="down")
    assert [event.id for event in client.outbox.dead_letters()] == [event.id]
    [event] = client.outbox.claim()
    client.outbox.ack(event.id, event.fence)
    assert client.outbox.replay(since_ms=clock.now + 1) == 0
    assert client.outbox.replay(since_ms=0, types=["object.deleted"]) == 0
    assert client.outbox.replay(since_ms=0, types=["object.created"]) == 1
    [again] = client.outbox.claim()
    assert (again.id, again.attempt) == (event.id, 1)
    client.outbox.ack(again.id, again.fence)
    clock.advance(7 * 24 * 60 * MINUTE - 1)
    client.run_maintenance()
    assert query(client, "SELECT COUNT(*) FROM bucketweave_outbox") == [(1,)]
    clock.advance(1)
    client.run_maintenance()
    assert query(client, "SELECT COUNT(*) FROM bucketweave_outbox") == [(0,)]


def test_two_consumers_never_hold_the_same_event(
    open_client: Open, client: Client, clock: Clock, database: Any
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    for number in range(30):
        client.put(f"k{number}", b"x")
    second = open_client(memory_config({"mem": Memory()}, database=database, clock=clock))
    with ThreadPoolExecutor(6) as pool:
        claims = list(pool.map(lambda number: (client, second)[number % 2].outbox.claim(limit=7), range(12)))
    claimed = [event.id for claim in claims for event in claim]
    rest = [event.id for event in client.outbox.claim(limit=100)]
    assert len(claimed + rest) == len(set(claimed + rest)) == 30


def test_a_changed_or_missing_row_is_found(client: Client) -> None:
    for number in range(4):
        client.put("k", b"%d" % number)
    write = client._engine.db.write
    [(details,)] = query(client, "SELECT details FROM bucketweave_audit WHERE seq = 3")
    write(lambda tx: tx.run("UPDATE bucketweave_audit SET details = '{\"a\":1}' WHERE seq = 3"))
    report = client.audit.verify_chain()
    assert (report.valid, report.first_bad_seq, report.rows) == (False, 3, 2)
    write(lambda tx: tx.run("UPDATE bucketweave_audit SET details = ? WHERE seq = 3", details))
    assert client.audit.verify_chain().valid
    write(lambda tx: tx.run("DELETE FROM bucketweave_audit WHERE seq = 4"))
    assert client.audit.verify_chain().first_bad_seq == 4


def test_concurrent_writers_make_one_chain(client: Client) -> None:
    from concurrent.futures import ThreadPoolExecutor

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(lambda number: client.put(f"k{number}", b"x"), range(24)))
    report = client.audit.verify_chain()
    assert (report.valid, report.rows) == (True, 24)


def test_a_denied_call_is_recorded_without_the_principal(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, authorizer=lambda request: request.action != "delete"))
    who: Any = {"principal": "TOKENCANARY", "attributes": {"actor": "user:8"}}
    client.audit.enable(**who)
    client.put("k", b"x", **who)
    assert code_of(lambda: client.delete("k", **who)) == "ACCESS_DENIED"
    rows = client.audit.list(**who)
    assert [(row.action, row.outcome, row.code, row.actor, row.key) for row in rows] == [
        ("write", "ok", None, "user:8", "k"),
        ("delete", "denied", "ACCESS_DENIED", "user:8", "k"),
    ]
    assert "TOKENCANARY" not in repr(query(client, "SELECT * FROM bucketweave_audit"))
    assert client.audit.verify_chain(**who).valid


def test_an_engine_that_did_not_enable_them_records_too(
    open_client: Open, client: Client, database: Any, clock: Clock
) -> None:
    other = open_client(memory_config({"mem": Memory()}, database=database, clock=clock))
    other.put("k", b"x")
    assert [event.key for event in client.outbox.claim()] == ["k"]
    assert client.audit.verify_chain().rows == 1


def test_without_them_nothing_is_there(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}))
    client.put("k", b"x")
    assert (client.outbox.claim(), client.outbox.dead_letters(), client.outbox.replay(since_ms=0)) == ([], [], 0)
    assert client.audit.list() == []
    assert client.audit.verify_chain().valid
    assert client.inspect().features == ()


async def _asynchronous(config: Any) -> None:
    async with AsyncClient(config) as client:
        await client.outbox.enable()
        await client.audit.enable()
        await client.put("k", b"x")
        [event] = await client.outbox.claim(limit=1)
        await client.outbox.ack(event.id, event.fence)
        assert (await client.audit.verify_chain()).rows == 1
        assert [row.action for row in await client.audit.list()] == ["write"]
        await client.metrics.start()
        await client.get("k")
        assert [row.operation for row in await client.metrics.snapshot()] == ["get"]


def test_from_asyncio(store: Memory) -> None:
    import asyncio

    asyncio.run(_asynchronous(memory_config({"mem": store})))


# Metrics


def test_metrics_count_in_fixed_buckets(client: Client, store: Memory, clock: Clock) -> None:
    client.put("before", b"x")
    client.metrics.start()
    assert client.metrics.snapshot() == []
    store.before = lambda operation, key: clock.advance(40 if operation == "put" else 0)
    for number in range(9):
        client.put(f"k{number}", b"x")
    store.before = lambda operation, key: clock.advance(70_000)
    client.get("k0").read()
    found = {row.operation: row for row in client.metrics.snapshot()}
    assert (found["put"].count, found["put"].failed, found["put"].p50_ms, found["put"].p99_ms) == (9, 0, 50, 50)
    assert (found["get"].p50_ms, sum(found["get"].buckets), found["get"].buckets[-1]) == (None, 1, 1)
    assert found["put"].to_dict()["p50Ms"] == 50
    clock.advance(6 * MINUTE)
    assert client.metrics.snapshot() == []
    assert {row.operation for row in client.metrics.snapshot(window_ms=60 * MINUTE)} == {"get", "put"}
    clock.advance(60 * MINUTE)
    assert client.metrics.snapshot(window_ms=60 * MINUTE) == []
    client.metrics.stop()
    client.get("k0").read()
    assert client.metrics.snapshot() == []
