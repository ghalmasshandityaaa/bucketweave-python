"""Deleting by rules, and leaving a provider: with versions, retention and further copies."""

import json
from collections.abc import Callable
from typing import Any

import pytest
from support import Clock, Memory, check_books, memory_config, query, transfers

from bucketweave import BucketWeaveError, Client
from bucketweave.domain.lifecycle import common_prefix
from bucketweave.extensions.lifecycle import LifecycleRule, Noncurrent
from bucketweave.ports import ProviderFailure

Open = Callable[..., Client]
DAY = 86_400_000


def code_of(call: Callable[[], Any]) -> str:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    return caught.value.code


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def stores() -> dict[str, Memory]:
    return {"a": Memory(), "b": Memory(), "c": Memory()}


@pytest.fixture
def config(stores: dict[str, Memory], database: Any, clock: Clock) -> Any:
    return memory_config(stores, database=database, clock=clock)


@pytest.fixture
def client(open_client: Open, config: Any) -> Client:
    return open_client(config)


def with_mode(config: dict[str, Any], provider: str, mode: str) -> Any:
    entries = [{**entry, "mode": mode} if entry["id"] == provider else entry for entry in config["providers"]]
    return {**config, "providers": entries}


def planned(client: Client, *rules: LifecycleRule) -> list[tuple[str, str, int]]:
    return [(action.rule, action.key, action.revision) for action in client.lifecycle.plan(rules).actions]


# Rules


def test_every_condition_has_to_hold(client: Client, clock: Clock) -> None:
    client.put("log/old", b"x" * 10, tags={"keep": "no", "team": "a"})
    client.put("log/tagged", b"x" * 10, tags={"keep": "yes"})
    client.put("log/small", b"x", tags={"keep": "no"})
    client.put("doc/old", b"x" * 10, tags={"keep": "no"})
    clock.advance(DAY)
    client.put("log/new", b"x" * 10, tags={"keep": "no"})
    clock.advance(1)
    rule = LifecycleRule("r", prefix="log/", tags={"keep": "no"}, older_than_ms=DAY, min_size=10, max_size=10)
    assert planned(client, rule) == [("r", "log/old", 1)]
    assert planned(client, LifecycleRule("s", max_size=1)) == [("s", "log/small", 1)]
    assert len(planned(client, LifecycleRule("all", prefix=""))) == 5
    # Overwriting makes an object young again, however long its key exists.
    client.put("log/old", b"y" * 10, tags={"keep": "no"})
    assert planned(client, rule) == []


@pytest.mark.parametrize(
    "rules",
    [
        [],
        [LifecycleRule("empty")],
        [LifecycleRule("Bad id", prefix="x")],
        [LifecycleRule("r", prefix="x"), LifecycleRule("r", prefix="y")],
        [LifecycleRule("r", older_than_ms=-1)],
        [LifecycleRule("r", noncurrent=Noncurrent())],
    ],
)
def test_rules_that_are_mistakes(client: Client, rules: Any) -> None:
    assert code_of(lambda: client.lifecycle.plan(rules)) == "INVALID_ARGUMENT"
    assert code_of(lambda: client.lifecycle.start("name", rules)) == "INVALID_ARGUMENT"


def test_a_rule_keeps_its_stored_form() -> None:
    rule = LifecycleRule("r", "log/", {"a": "b"}, 5, 1, 2, Noncurrent(3, 4))
    assert rule.document() == {
        "id": "r",
        "match": {"prefix": "log/", "tags": {"a": "b"}, "olderThanMs": "5", "minSize": "1", "maxSize": "2"},
        "noncurrent": {"keepLast": "3", "olderThanMs": "4"},
    }
    for entry in (rule, LifecycleRule("r", prefix=""), LifecycleRule("r", noncurrent=Noncurrent(keep_last=0))):
        assert LifecycleRule.parse(entry.document()) == entry
    assert (
        common_prefix([LifecycleRule("a", "log/a"), LifecycleRule("b", "log/b"), LifecycleRule("c", "log/ab")])
        == "log/"
    )
    assert common_prefix([LifecycleRule("a", "log/"), LifecycleRule("b", max_size=1)]) == ""


def test_a_plan_changes_nothing_and_applying_checks_again(client: Client, clock: Clock) -> None:
    for number in range(4):
        client.put(f"k{number}", b"xy")
    clock.advance(DAY)
    plan = client.lifecycle.plan([LifecycleRule("r", older_than_ms=1)], max_actions=3)
    assert (len(plan.actions), len(client.list().objects)) == (3, 4)
    rest = client.lifecycle.plan(plan.rules, cursor=plan.cursor)
    assert ([action.key for action in rest.actions], rest.cursor) == (["k3"], None)
    client.put("k1", b"new")
    results = client.lifecycle.apply(plan)
    assert [(entry.action.key, entry.outcome) for entry in results] == [
        ("k0", "deleted"),
        ("k1", "changed"),
        ("k2", "deleted"),
    ]
    assert [item.key for item in client.list().objects] == ["k1", "k3"]
    assert len(client.lifecycle.apply(rest, max_bytes=1)) == 0
    check_books(client)


def test_old_versions(client: Client, clock: Clock) -> None:
    client.versions.enable()
    for number in range(6):
        client.put("k", b"%d" % number)
        clock.advance(DAY)
    client.delete("k")
    rule = LifecycleRule("old", prefix="k", noncurrent=Noncurrent(keep_last=2, older_than_ms=2 * DAY))
    # 1 to 6 are old. 5 and 6 are the last two, and 4 was replaced two days ago, not longer.
    assert planned(client, rule) == [("old", "k", 3), ("old", "k", 2), ("old", "k", 1)]
    plan = client.lifecycle.plan([rule])
    [newest] = [entry for entry in client.versions.list("k") if entry.revision == 6]
    client.versions.delete("k", newest.generation)
    # Now 5 and 4 are the last two.
    assert [entry.outcome for entry in client.lifecycle.apply(plan)] == ["deleted"] * 3
    left = [entry.revision for entry in client.versions.list("k") if entry.kind == "object"]
    assert left == [5, 4]
    client.run_maintenance()
    check_books(client)


def test_a_plan_does_not_remove_what_became_one_of_the_last(client: Client, clock: Clock) -> None:
    client.versions.enable()
    for number in range(4):
        client.put("k", b"%d" % number)
    plan = client.lifecycle.plan([LifecycleRule("r", prefix="", noncurrent=Noncurrent(keep_last=2))])
    assert [action.revision for action in plan.actions] == [1]
    client.versions.delete("k", next(entry.generation for entry in client.versions.list("k") if entry.revision == 3))
    assert [entry.outcome for entry in client.lifecycle.apply(plan)] == ["changed"]


def test_retention_and_legal_hold_win(client: Client, clock: Clock) -> None:
    held = client.put("held", b"x")
    client.put("free", b"x")
    client.retention.set_legal_hold("held", held.generation, True)
    clock.advance(DAY)
    plan = client.lifecycle.plan([LifecycleRule("r", older_than_ms=1)])
    assert {action.key: action.protected for action in plan.actions} == {"held": True, "free": False}
    assert {entry.action.key: entry.outcome for entry in client.lifecycle.apply(plan)} == {
        "held": "retained",
        "free": "deleted",
    }
    assert client.get("held").read() == b"x"

    client.versions.enable()
    kept = client.put("v", b"1")
    client.retention.set("v", kept.generation, mode="compliance", until=clock.now + 10 * DAY)
    client.put("v", b"2")
    clock.advance(DAY)
    rules = [LifecycleRule("old", prefix="v", noncurrent=Noncurrent(keep_last=0))]
    [result] = client.lifecycle.apply(client.lifecycle.plan(rules))
    assert (result.outcome, result.code) == ("retained", "RETENTION")
    assert client.versions.get("v", kept.generation).read() == b"1"
    clock.advance(10 * DAY)
    [result] = client.lifecycle.apply(client.lifecycle.plan(rules))
    assert result.outcome == "deleted"
    check_books(client)


def test_a_lifecycle_as_a_job(open_client: Open, config: Any, client: Client, clock: Clock) -> None:
    client.outbox.enable()
    for number in range(9):
        client.put(f"k{number}", b"x", tags={"old": str(number % 2)})
    clock.advance(DAY)
    rules = [LifecycleRule("r", tags={"old": "0"}, older_than_ms=1)]
    job = client.lifecycle.start("nightly", rules)
    assert client.lifecycle.start("nightly", rules).id == job.id
    assert code_of(lambda: client.lifecycle.start("nightly", [LifecycleRule("r", max_size=9)])) == "CONFLICT"
    client.jobs.run(job.id, max_items=3)
    other = open_client(config)
    while other.jobs.get(job.id).state != "done":
        other.run_maintenance()
    assert [item.key for item in client.list().objects] == ["k1", "k3", "k5", "k7"]
    assert other.jobs.get(job.id).done == 5
    # Only what maintenance did, not the steps that the caller made.
    rows = query(client, "SELECT payload FROM bucketweave_outbox WHERE event_type = 'object.deleted' ORDER BY id")
    origins = [json.loads(payload).get("origin") for (payload,) in rows]
    assert (len(origins), origins.count("maintenance"), origins.count(None)) == (5, 3, 2)


# Drain


def drain(client: Client, clock: Clock, provider: str = "a", **options: Any) -> Any:
    for _ in range(50):
        job = client.drain.step(provider, **options)
        if job.state == "done":
            return job
        clock.advance(3_600_000)
    raise AssertionError(job)


def test_a_provider_is_emptied_and_let_go(open_client: Open, config: Any, stores: Any, clock: Clock) -> None:
    client = open_client(config)
    client.audit.enable()
    for number in range(5):
        client.put(f"k{number}", b"%d" % number)
    assert code_of(lambda: client.drain.step("a")) == "CONFLICT"  # it still takes writes
    client.reload(with_mode(config, "a", "cordoned"))
    plan = client.drain.plan("a")
    assert (plan.state.routes, plan.state.bytes, plan.estimated_cost) == (5, 5, None)
    link = client.presign_get("k0")
    job = drain(client, clock, destinations=["b"])
    assert (job.done, job.failed, job.bytes) == (5, 0, 5)
    assert {client.locate(f"k{number}").provider_id for number in range(5)} == {"b"}
    assert [client.get(f"k{number}").read() for number in range(5)] == [b"0", b"1", b"2", b"3", b"4"]
    assert client.head("k0").revision == 2
    # Signed links lead to the old place for a while.
    assert link.url.removeprefix("mem:").partition("?")[0] in stores["a"].objects
    client.run_maintenance()
    assert len(stores["a"].objects) == 5
    state = client.drain.verify("a")
    assert (state.objects, state.cleanups, state.empty) == (0, 5, False)
    assert code_of(lambda: client.drain.detach("a")) == "CONFLICT"
    check_books(client)
    clock.advance(7 * DAY)
    client.run_maintenance()
    assert stores["a"].objects == {}
    client.drain.detach("a")
    assert client.audit.verify_chain().valid
    without: Any = {**config, "providers": [entry for entry in config["providers"] if entry["id"] != "a"]}
    client.reload(without)
    reused = {"id": "a", "driver": "a", "bucket": "another"}
    open_client({**without, "providers": [*without["providers"], reused]})
    check_books(client)


def test_a_read_only_provider_is_emptied_but_not_deleted_from(
    open_client: Open, config: Any, stores: Any, clock: Clock
) -> None:
    client = open_client(config)
    client.put("k", b"x")
    client.reload(with_mode(config, "a", "read-only"))
    drain(client, clock, link_grace_ms=0)
    client.run_maintenance()
    assert (client.locate("k").provider_id, len(stores["a"].objects)) == ("b", 1)
    assert code_of(lambda: client.drain.detach("a")) == "CONFLICT"
    client.reload(with_mode(config, "a", "cordoned"))
    clock.advance(DAY)
    client.run_maintenance()
    assert stores["a"].objects == {}
    client.drain.detach("a")


def test_old_versions_move_too_and_stay_protected(open_client: Open, config: Any, stores: Any, clock: Clock) -> None:
    client = open_client(config)
    client.versions.enable()
    first = client.put("k", b"1")
    client.retention.set_legal_hold("k", first.generation, True)
    client.put("k", b"2")
    gone = client.put("deleted", b"3")
    client.delete("deleted")
    client.reload(with_mode(config, "a", "cordoned"))
    state = client.drain.plan("a").state
    assert (state.routes, state.versions, state.blocked) == (1, 2, 0)
    drain(client, clock, link_grace_ms=0)
    client.run_maintenance()
    assert stores["a"].objects == {}
    assert client.versions.get("k", first.generation).read() == b"1"
    assert client.versions.get("deleted", gone.generation).read() == b"3"
    assert code_of(lambda: client.versions.delete("k", first.generation)) == "RETENTION"
    client.drain.detach("a")
    check_books(client)


def test_further_copies_move_to_another_domain(open_client: Open, config: Any, stores: Any, clock: Clock) -> None:
    config = {**config, "copies": 2, "min_writes": 2}
    client = open_client(config)
    for number in range(3):
        client.put(f"k{number}", b"x")
    assert {copy.provider_id for copy in client.replicas.list("k0")} == {"a", "b"}
    client.reload(with_mode(config, "b", "cordoned"))
    assert client.drain.plan("b").state.replicas == 3
    drain(client, clock, "b", link_grace_ms=0)
    client.run_maintenance()
    assert stores["b"].objects == {}
    for number in range(3):
        assert {copy.provider_id for copy in client.replicas.list(f"k{number}")} == {"a", "c"}
        assert client.get(f"k{number}").read() == b"x"
    client.drain.detach("b")
    check_books(client)


def test_a_drain_waits_for_open_tickets(open_client: Open, config: Any, stores: Any, clock: Clock) -> None:
    client = open_client(config)
    ticket = client.presign_put("late", size=1)
    client.reload(with_mode(config, "a", "cordoned"))
    job = client.drain.step("a", link_grace_ms=0)
    assert job.state == "pending"
    assert client.drain.verify("a").transfers == 1
    client.abort_upload(ticket.upload_id)
    assert drain(client, clock, link_grace_ms=0).state == "done"


def test_what_cannot_be_moved_is_tried_again(open_client: Open, config: Any, stores: Any, clock: Clock) -> None:
    client = open_client(config)
    client.put("bad", b"x")
    client.put("good", b"x")
    client.reload(with_mode(config, "a", "cordoned"))
    bad = f"bw1/g/{client.head('bad').generation}"

    def refuse(operation: str, key: str) -> None:
        if operation == "get" and key == bad:
            raise ProviderFailure("invalid", status=400)

    stores["a"].before = refuse
    job = client.drain.step("a", link_grace_ms=0)
    assert (job.state, job.done, job.failed) == ("pending", 1, 1)
    assert client.get("good").read() == b"x"
    stores["a"].before = lambda operation, key: None
    assert drain(client, clock, link_grace_ms=0).state == "done"
    assert client.get("bad").read() == b"x"
    check_books(client)


def test_a_drain_can_pause_and_is_not_disturbed_by_writes(
    open_client: Open, config: Any, stores: Any, clock: Clock
) -> None:
    client = open_client(config)
    for number in range(4):
        client.put(f"k{number}", b"old")
    client.reload(with_mode(config, "a", "cordoned"))
    client.drain.step("a", max_items=1, link_grace_ms=0)
    assert client.drain.pause("a").state == "paused"
    assert code_of(lambda: client.drain.step("a")) == "CONFLICT"
    assert client.drain.resume("a").state == "pending"
    # The object is replaced after its bytes were read, so the copy must not win.
    done: list[str] = []

    def replace(operation: str, key: str) -> None:
        if operation == "put" and not done:
            done.append(key)
            other.put("k1", b"new")

    other = open_client(with_mode({**config, "overwrite": "relocate"}, "a", "cordoned"))
    stores["b"].before = replace
    drain(client, clock, link_grace_ms=0)
    contents = {item.key: client.get(item.key).read() for item in client.list().objects}
    assert contents == {"k0": b"old", "k1": b"new", "k2": b"old", "k3": b"old"}
    clock.advance(DAY)
    client.run_maintenance()
    assert stores["a"].objects == {}
    check_books(client)


class Crash(BaseException):
    pass


@pytest.mark.parametrize("where", ["copy-reserved", "copy-sent"])
def test_a_drain_that_crashed_goes_on(open_client: Open, config: Any, stores: Any, clock: Clock, where: str) -> None:
    client = open_client(config)
    client.put("k", b"x")
    cordoned = with_mode(config, "a", "cordoned")
    client.reload(cordoned)

    def crash(name: str) -> None:
        if name == where:
            raise Crash

    client._engine.checkpoint = crash
    with pytest.raises(Crash):
        client.drain.step("a", link_grace_ms=0)
    after = open_client(cordoned)
    assert after.get("k").read() == b"x"
    clock.advance(400_000)
    for _ in range(4):
        after.run_maintenance()
        clock.advance(7_200_000)
    drain(after, clock, link_grace_ms=0)
    assert after.locate("k").provider_id != "a"
    clock.advance(8 * DAY)
    after.run_maintenance()
    assert stores["a"].objects == {}
    assert sum(len(store.objects) for store in stores.values()) == 1
    assert all(row["state"] != "transmitting" for row in transfers(after))
    check_books(after)
