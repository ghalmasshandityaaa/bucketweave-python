"""The share link example, against a store in memory and a real SQLite table."""

import sqlite3
import threading
from collections.abc import Callable
from contextlib import closing
from pathlib import Path

import pytest
from share_link import Links, download
from support import Clock, Memory, memory_config

from bucketweave import BucketWeaveError, Client
from bucketweave.ports import ProviderFailure

KEY = 'docs/q1 "report".txt'


@pytest.fixture
def allowed() -> set[str]:
    return {"alice", "mallory"}


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def files(open_client: Callable[..., Client], store: Memory, allowed: set[str]) -> Client:
    client = open_client(memory_config({"mem": store}, authorizer=lambda request: request.principal in allowed))
    client.put(KEY, b"first", content_type="text/plain", principal="alice")
    return client


@pytest.fixture
def links(files: Client, clock: Clock, tmp_path: Path) -> Links:
    return Links(files, tmp_path / "app.sqlite3", clock)


def test_a_download_is_an_attachment_that_is_not_sniffed(links: Links) -> None:
    response = download(links, links.create(KEY, "alice", ttl_s=60).token)
    assert response.status == 200
    assert response.headers["Content-Disposition"] == "attachment; filename*=UTF-8''q1%20%22report%22.txt"
    assert response.headers["X-Content-Type-Options"] == "nosniff"
    assert response.headers["Content-Length"] == "5"
    assert b"".join(response.body) == b"first"


def test_the_token_is_not_stored(links: Links, tmp_path: Path) -> None:
    link = links.create(KEY, "alice", ttl_s=60)
    with closing(sqlite3.connect(tmp_path / "app.sqlite3")) as db:
        row = db.execute("SELECT * FROM share_links").fetchone()
    assert link.token not in map(str, row)
    assert link.token not in repr(link)


def test_of_many_redeemers_at_once_one_gets_a_single_use_link(links: Links) -> None:
    token = links.create(KEY, "alice", ttl_s=60).token
    together = threading.Barrier(12)
    statuses: list[int] = []

    def redeem() -> None:
        together.wait()
        response = download(links, token)
        b"".join(response.body)
        statuses.append(response.status)

    threads = [threading.Thread(target=redeem) for _ in range(together.parties)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(statuses) == [200] + [404] * 11


def test_uses_are_counted(links: Links) -> None:
    token = links.create(KEY, "alice", ttl_s=60, max_uses=2).token
    assert [download(links, token).status for _ in range(3)] == [200, 200, 404]


def test_a_link_ends_at_its_expiry(links: Links, clock: Clock) -> None:
    token = links.create(KEY, "alice", ttl_s=60, max_uses=9).token
    clock.advance(59_999)
    assert download(links, token).status == 200
    clock.advance(1)
    assert download(links, token).status == 404


def test_only_the_creator_revokes(links: Links) -> None:
    link = links.create(KEY, "alice", ttl_s=60, max_uses=9)
    assert not links.revoke(link.id, "mallory")
    assert download(links, link.token).status == 200
    assert links.revoke(link.id, "alice")
    assert download(links, link.token).status == 404


def test_a_creator_who_lost_access_shares_nothing(links: Links, allowed: set[str]) -> None:
    token = links.create(KEY, "alice", ttl_s=60).token
    allowed.remove("alice")
    assert download(links, token).status == 404


def test_who_may_not_read_cannot_create(links: Links) -> None:
    with pytest.raises(BucketWeaveError, match="ACCESS_DENIED"):
        links.create(KEY, "eve", ttl_s=60)


def test_a_replaced_object_is_not_given_out(links: Links, files: Client) -> None:
    token = links.create(KEY, "alice", ttl_s=60).token
    files.put(KEY, b"second, with secrets", principal="alice")
    response = download(links, token)
    assert (response.status, b"".join(response.body)) == (404, b"")


def test_a_failure_that_may_pass_does_not_use_up_the_link(links: Links, store: Memory) -> None:
    token = links.create(KEY, "alice", ttl_s=60).token

    def fail(operation: str, key: str) -> None:
        if operation == "get":
            raise ProviderFailure("transient", status=503)

    store.before = fail
    assert download(links, token).status == 503
    store.before = lambda operation, key: None
    assert download(links, token).status == 200
