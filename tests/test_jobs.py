"""The framework for long work: leases, fences, retries, steering, and maintenance."""

from collections.abc import Callable
from typing import Any

import pytest
from support import Clock, Memory, error_of, memory_config, rows_of

from bucketweave import BucketWeaveError, Client
from bucketweave.catalog import extensions as ext
from bucketweave.catalog.repository import Moved
from bucketweave.domain.jobs import dedupe_key
from bucketweave.usecases import jobs
from bucketweave.usecases.jobs import Step, Turn

Open = Callable[..., Client]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(open_client: Open, clock: Clock) -> Client:
    return open_client(memory_config({"mem": Memory()}, clock=clock))


def start(client: Client, name: str = "x", **params: Any) -> str:
    with client._engine.operation() as op:
        return jobs.start(op, "sync", dedupe_key("sync", name=name), params).id


def work(client: Client, job_id: str, handler: Any, **bounds: Any) -> Turn:
    with client._engine.operation() as op:
        return jobs.run(op, jobs.load(op, job_id), handler=handler, **bounds)


def count_to(last: int) -> Callable[[Turn], Step]:
    def step(turn: Turn) -> Step:
        at = int(turn.job.position or 0) + 1
        return Step(position=str(at), done=1, bytes=10, finished=at == last)

    return step


def test_a_job_goes_on_where_it_stopped(client: Client) -> None:
    job_id = start(client)
    turn = work(client, job_id, count_to(5), max_items=2)
    assert (turn.job.state, turn.job.position, turn.job.lease_owner, turn.job.fence) == ("pending", "2", None, 0)
    turn = work(client, job_id, count_to(5), max_bytes=10)
    assert turn.job.position == "3"
    info = client.jobs.get(job_id)
    assert (info.state, info.done, info.bytes) == ("pending", 3, 30)
    work(client, job_id, count_to(5))
    info = client.jobs.get(job_id)
    assert (info.state, info.done, rows_of(client, "jobs")[0]["dedupe_key"]) == ("done", 5, None)
    assert info.to_dict()["bytes"] == "50"
    assert info.to_dict()["done"] == 5


def test_one_open_job_for_the_same_work(client: Client) -> None:
    first = start(client, "a", n="1")
    assert start(client, "a", n="1") == first
    assert error_of(lambda: start(client, "a", n="2")).code == "CONFLICT"
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_jobs SET state = 'failed'"))
    assert error_of(lambda: start(client, "a", n="2")).code == "CONFLICT"
    assert client.jobs.get(first).state == "failed"
    assert start(client, "b") != first
    client.jobs.cancel(first)
    assert start(client, "a") != first
    assert [job.state for job in client.jobs.list(state="cancelled")] == ["cancelled"]
    assert len(client.jobs.list(kind="sync")) == 3


def test_a_lease_is_for_one(client: Client, clock: Clock) -> None:
    job_id = start(client)
    held: list[Any] = []

    def slow(turn: Turn) -> Step:
        with client._engine.operation() as op:
            held.append(error_of(lambda: jobs.run(op, jobs.load(op, job_id), handler=count_to(9))).code)
        clock.advance(60_000)
        # The lease has ended: somebody else goes on, and this worker's result does not count any more.
        work(client, job_id, count_to(9), max_items=1)
        return Step(position="77", done=1)

    turn = work(client, job_id, slow)
    assert held == ["IN_PROGRESS"]
    assert (turn.job.position, turn.job.fence, turn.job.lease_owner) == ("1", 1, None)


def test_a_beat_keeps_the_lease(client: Client, clock: Clock) -> None:
    job_id = start(client)

    def long(turn: Turn) -> Step:
        for _ in range(5):
            clock.advance(50_000)
            turn.beat()
        return Step(position="1", done=1, finished=True)

    assert work(client, job_id, long).job.state == "done"


def test_failures_wait_longer_each_time_and_then_give_up(open_client: Open, clock: Clock) -> None:
    events: list[Any] = []
    client = open_client(memory_config({"mem": Memory()}, clock=clock, on_event=events.append))
    job_id = start(client)

    def bad(turn: Turn) -> Step:
        raise BucketWeaveError("PROVIDER_UNAVAILABLE")

    waits = []
    for _ in range(10):
        job = work(client, job_id, bad).job
        waits.append(job.next_at - clock.now)
        clock.advance(waits[-1])
    assert waits == [min(3_600_000, 30_000 * 2**n) for n in range(10)]
    info = client.jobs.get(job_id)
    assert (info.state, info.attempt, info.last_error) == ("failed", 10, "PROVIDER_UNAVAILABLE")
    assert [event.type for event in events] == ["job.failed"]
    assert error_of(lambda: work(client, job_id, bad)).code == "CONFLICT"
    assert client.jobs.retry(job_id).state == "pending"
    work(client, job_id, count_to(3), max_items=1)
    assert client.jobs.get(job_id).attempt == 0  # progress forgives the failures


def test_adding_a_failed_job_again_revives_it(client: Client) -> None:
    job_id = start(client)
    client._engine.db.write(lambda tx: tx.run("UPDATE bucketweave_jobs SET state = 'failed', attempt = 10"))
    assert start(client) == job_id
    assert (client.jobs.get(job_id).state, client.jobs.get(job_id).attempt) == ("pending", 0)


def test_pause_and_cancel_reach_a_running_job(client: Client) -> None:
    job_id = start(client)

    def paused(turn: Turn) -> Step:
        assert client.jobs.get(job_id).state == "running"
        client.jobs.pause(job_id)
        return Step(position="5", done=1)

    turn = work(client, job_id, paused)
    assert (turn.job.state, turn.job.position) == ("paused", None)
    assert error_of(lambda: work(client, job_id, count_to(2))).code == "CONFLICT"
    # A worker that slept through pause and resume cannot write either.
    client.jobs.resume(job_id)
    stale = turn.job
    with pytest.raises(Moved):
        client._engine.db.write(lambda tx: ext.move_job(tx, stale, 0, position="9"))
    client.jobs.cancel(job_id)
    assert client.jobs.cancel(job_id).state == "cancelled"
    assert error_of(lambda: client.jobs.resume(job_id)).code == "CONFLICT"
    assert error_of(lambda: client.jobs.pause(job_id)).code == "CONFLICT"
    assert error_of(lambda: client.jobs.run(job_id)).code == "UNSUPPORTED"
    assert error_of(lambda: client.jobs.get("0" * 32)).code == "NOT_FOUND"


def test_a_step_that_has_to_wait(client: Client, clock: Clock) -> None:
    job_id = start(client)
    turn = work(client, job_id, lambda turn: Step(wait_ms=5000))
    assert (turn.job.next_at, turn.job.lease_owner, turn.job.attempt) == (clock.now + 5000, None, 0)


@pytest.fixture
def scripted(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    ran: list[str] = []

    def handler(turn: Turn) -> Step:
        ran.append(turn.job.kind)
        return Step(done=1, finished=True)

    monkeypatch.setattr(jobs, "handler_of", lambda kind: handler)
    return ran


def test_maintenance_runs_due_jobs_repairs_first(client: Client, clock: Clock, scripted: list[str]) -> None:
    with client._engine.operation() as op:
        jobs.start(op, "scrub", "scrub", {"prefix": ""})
        jobs.start(op, "repair", "repair:1", {"copies": "2"})
        jobs.start(op, "drain", "drain:1", {}, next_at=clock.now + 1000)
    sync = start(client)
    assert client.run_maintenance(dry_run=True).remaining == 3 - 1
    report = client.run_maintenance()
    assert scripted == ["repair", "scrub"]
    assert (report.completed, report.remaining) == (2, 0)
    clock.advance(1000)
    client.run_maintenance()
    assert scripted[2:] == ["drain"]
    assert client.jobs.get(sync).state == "pending"  # its source comes with the caller
    clock.advance(8 * 86_400_000)
    client.run_maintenance()
    assert [job.kind for job in client.jobs.list()] == ["sync"]


def test_jobs_on_every_database(open_client: Open, database: dict[str, Any], clock: Clock) -> None:
    client = open_client(memory_config({"mem": Memory()}, database=database, clock=clock))
    job_id = start(client, "a")
    assert start(client, "a") == job_id
    work(client, job_id, count_to(4), max_items=2)
    assert client.jobs.get(job_id).position == "2"
    other = open_client(memory_config({"mem": Memory()}, database=database, clock=clock))
    work(other, job_id, count_to(4))
    assert other.jobs.get(job_id).state == "done"


def test_a_read_turns_nothing_on(client: Client) -> None:
    assert client.jobs.list() == []
    assert error_of(lambda: client.jobs.get("0" * 32)).code == "NOT_FOUND"
    assert client.inspect().features == ()


def test_manual_migrations_name_the_missing_table(open_client: Open, tmp_path: Any) -> None:
    path = {"path": str(tmp_path / "routes.sqlite3")}
    client = open_client(memory_config({"mem": Memory()}, database=path, migrations="manual"))
    client.migrate()
    error = error_of(lambda: start(client))
    assert (error.code, error.detail) == ("SCHEMA", "0005_jobs is not applied")
    client.migrate("jobs")
    assert client.inspect().features == ()
    start(client)
    assert client.inspect().features == ("jobs",)
    assert error_of(lambda: client.migrate("nonsense")).code == "INVALID_ARGUMENT"
