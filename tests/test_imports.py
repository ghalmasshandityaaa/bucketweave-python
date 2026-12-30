"""What is in a bucket already: scanned, adopted, copied. And objects going from one namespace to another."""

import io
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from support import Clock, Memory, MemoryBackend, check_books, etag, memory_config, query, usage_rows

from bucketweave import BucketWeaveError, Client, Driver
from bucketweave.extensions.portability import ExportFolder
from bucketweave.ports import Listed, ListedPage, ProviderFailure

Open = Callable[..., Client]


def code_of(call: Callable[[], Any]) -> str:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    return caught.value.code


class Listing(MemoryBackend):
    def list(self, prefix: str, after: str, limit: int) -> ListedPage:
        def effect() -> ListedPage:
            keys = sorted(key for key in self.store.objects if key.startswith(prefix) and key > after)
            found = tuple(
                Listed(key, len(self.store.objects[key][0]), etag(self.store.objects[key][0])) for key in keys
            )
            return ListedPage(found[:limit], len(found) > limit)

        page: ListedPage = self._request("list", prefix, effect)
        return page


def listing(store: Memory) -> Driver:
    return Driver(lambda provider, timeouts: Listing(store, provider, timeouts), store.driver().capabilities)


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def client(open_client: Open, store: Memory, clock: Clock, database: Any) -> Client:
    config = memory_config({"mem": store}, database=database, clock=clock)
    return open_client({**config, "drivers": {"mem": listing(store)}})


def test_a_scan_tells_what_the_catalog_knows(client: Client, store: Memory) -> None:
    own = client.put("k", b"x")
    store.objects |= {"old/a": (b"1", "text/plain"), "old/b": (b"22", "text/plain"), "bw1/g/lost": (b"333", "")}
    page = client.imports.scan("mem", limit=2)
    rest = client.imports.scan("mem", limit=2, cursor=page.cursor)
    assert page.cursor is not None
    assert rest.cursor is None
    assert {item.key: (item.kind, item.size) for item in (*page.items, *rest.items)} == {
        f"bw1/g/{own.generation}": ("managed", 1),
        "bw1/g/lost": ("foreign", 3),
        "old/a": ("external", 1),
        "old/b": ("external", 2),
    }
    assert store.calls["put"] == 1
    assert code_of(lambda: client.imports.scan("nobody")) == "INVALID_ARGUMENT"


@pytest.mark.parametrize("ownership", ["external", "managed"])
def test_adopting(client: Client, store: Memory, ownership: Any) -> None:
    client.outbox.enable()
    store.objects["old/a"] = (b"hello", "text/plain")
    client.put("taken", b"mine")
    results = client.imports.adopt(
        "mem", {"old/a": "docs/a", "old/none": "docs/none", "old/b": "taken"}, ownership=ownership
    )
    assert [(entry.target_key, entry.outcome, entry.code) for entry in results] == [
        ("docs/a", "adopted", None),
        ("docs/none", "failed", "NOT_FOUND"),
        ("taken", "failed", "NOT_FOUND"),
    ]
    assert client.get("docs/a").read() == b"hello"
    assert client.head("docs/a", verify=True).content_type == "text/plain"
    assert store.calls["put"] == 1
    check_books(client)
    [result] = client.imports.adopt("mem", {"old/a": "again"})
    assert result.code == "CONFLICT"  # two keys never share the same bytes
    store.objects["old/b"] = (b"b", "")
    [result] = client.imports.adopt("mem", {"old/b": "taken"})
    assert (result.code, client.get("taken").read()) == ("CONFLICT", b"mine")
    origins = {event.key: event.payload.get("origin") for event in client.outbox.claim()}
    assert origins == {"docs/a": "import", "taken": None}

    receipt = client.delete("docs/a")
    assert receipt.physical == ("retained" if ownership == "external" else "deleted")
    assert ("old/a" in store.objects) == (ownership == "external")
    client.delete("taken")
    assert [value for key, value in usage_rows(client).items() if key[1] in ("bytes", "objects")] == [(0, 0), (0, 0)]
    check_books(client)


def test_replacing_an_adopted_object_leaves_the_original(client: Client, store: Memory) -> None:
    store.objects["old/a"] = (b"hello", "text/plain")
    client.imports.adopt("mem", ["old/a"])
    client.put("old/a", b"new")
    assert client.get("old/a").read() == b"new"
    assert store.objects["old/a"][0] == b"hello"
    check_books(client)


def test_bytes_that_wait_for_their_deletion_are_not_adopted(client: Client, store: Memory) -> None:
    receipt = client.put("k", b"x")

    def down(operation: str, key: str) -> None:
        if operation == "delete":
            raise ProviderFailure("transient", status=500)

    store.before = down
    assert client.delete("k").physical == "pending"
    store.before = lambda operation, key: None
    [result] = client.imports.adopt("mem", {f"bw1/g/{receipt.generation}": "k"}, ownership="managed")
    assert result.code == "CONFLICT"


def test_importing_copies(client: Client, store: Memory) -> None:
    store.objects |= {"old/a": (b"hello", "text/plain"), "old/b": (b"", "")}
    results = client.imports.import_copy("mem", ["old/a", "old/b"])
    assert [entry.outcome for entry in results] == ["copied", "copied"]
    assert client.head("old/a").content_type == "text/plain"
    client.delete("old/a")
    assert store.objects["old/a"] == (b"hello", "text/plain")
    [again] = client.imports.import_copy("mem", ["old/b"])
    assert again.code == "CONFLICT"
    check_books(client)


def test_an_original_that_changes_while_it_is_copied(client: Client, store: Memory) -> None:
    store.objects["old/a"] = (b"hello", "")

    def change(operation: str, key: str) -> None:
        if operation == "get":
            store.objects["old/a"] = (b"HELLO", "")

    store.after = change
    [result] = client.imports.import_copy("mem", ["old/a"])
    assert result.code == "CONFLICT"
    assert not client.exists("old/a")
    check_books(client)


@pytest.mark.parametrize("mode", ["adopt", "copy"])
def test_a_whole_prefix_as_a_job(client: Client, store: Memory, mode: Any) -> None:
    store.objects |= {f"old/{number}": (b"%d" % number, "") for number in range(7)}
    client.put("old/3", b"mine")
    job = client.imports.start("mem", prefix="old/", mode=mode)
    assert client.imports.start("mem", prefix="old/", mode=mode).id == job.id
    assert code_of(lambda: client.imports.start("mem", prefix="old/", mode=mode, ownership="managed")) == "CONFLICT"
    client.jobs.run(job.id, max_items=3)
    while client.jobs.get(job.id).state != "done":
        client.run_maintenance()
    job = client.jobs.get(job.id)
    assert (job.done, job.failed) == (6, 1)
    assert client.get("old/3").read() == b"mine"
    assert client.get("old/6").read() == b"6"
    assert query(client, "SELECT COUNT(*) FROM bucketweave_routes WHERE state = 'live'") == [(7,)]
    check_books(client)


# Export and import


def test_export_to_a_folder_and_back(open_client: Open, client: Client, tmp_path: Path) -> None:
    client.put("a/ä", b"one", content_type="text/plain", metadata={"x": "1"}, tags={"t": "é"})
    client.put("a/empty", b"")
    client.put("b", b"no")
    folder = ExportFolder(tmp_path / "export")
    first = client.portability.export_objects(folder, prefix="a/", max_objects=1)
    assert (first.objects, first.finished, first.last_key) == (1, False, "a/empty")
    second = client.portability.export_objects(folder, prefix="a/", after=first.last_key)
    assert (second.objects, second.bytes, second.finished) == (1, 3, True)
    lines = [json.loads(line) for line in (tmp_path / "export" / "manifest.ndjson").read_text("utf-8").splitlines()]
    info = client.head("a/ä")
    assert lines[1] == {
        "key": "a/ä",
        "generation": info.generation,
        "revision": "1",
        "size": "3",
        "sha256": info.sha256,
        "contentType": "text/plain",
        "metadata": {"x": "1"},
        "tags": {"t": "é"},
        "createdAt": info.created_at,
    }
    target = open_client(memory_config({"mem": Memory()}, namespace="other"))
    target.put("a/empty", b"mine")
    report = target.portability.import_objects(folder)
    assert (report.imported, report.unchanged) == (1, 0)
    assert [(entry.key, entry.code) for entry in report.failed] == [("a/empty", "CONFLICT")]
    found = target.head("a/ä")
    assert (found.metadata, found.tags, found.sha256) == (info.metadata, info.tags, info.sha256)
    assert target.get("a/empty").read() == b"mine"
    assert target.portability.import_objects(folder).unchanged == 1


def test_an_import_asks_for_every_key(open_client: Open, client: Client, tmp_path: Path) -> None:
    for key in ("a", "private/b", "z"):
        client.put(key, key.encode())
    folder = ExportFolder(tmp_path / "export")
    client.portability.export_objects(folder)

    def authorizer(request: Any) -> bool:
        return request.key is None or not request.key.startswith("private/")

    store = Memory()
    target = open_client(memory_config({"mem": store}, namespace="other", authorizer=authorizer))
    report = target.portability.import_objects(folder, principal="ann")
    assert (report.imported, [(entry.key, entry.code) for entry in report.failed]) == (
        2,
        [("private/b", "ACCESS_DENIED")],
    )
    assert [item.key for item in target.list(principal="ann").objects] == ["a", "z"]
    assert len(store.objects) == 2


def test_an_import_checks_what_the_manifest_says(client: Client) -> None:
    line = {
        "key": "k",
        "generation": "0" * 32,
        "revision": "1",
        "size": "3",
        "sha256": "0" * 64,
        "contentType": "text/plain",
        "metadata": {},
        "tags": {},
        "createdAt": 1,
    }
    report = client.portability.import_objects([(line, lambda: io.BytesIO(b"abc"))])
    assert [entry.code for entry in report.failed] == ["INTEGRITY"]
    assert not client.exists("k")
    assert code_of(lambda: client.portability.import_objects([({"key": "k"}, b"")])) == "INVALID_ARGUMENT"


def test_a_sink_that_does_not_read_is_a_mistake(client: Client) -> None:
    client.put("k", b"abc")
    assert code_of(lambda: client.portability.export_objects(lambda entry, stream: None)) == "INVALID_ARGUMENT"


# Sync


@pytest.fixture
def source(open_client: Open, clock: Clock) -> Client:
    return open_client(memory_config({"mem": Memory()}, namespace="source", clock=clock))


def contents(client: Client) -> dict[str, bytes]:
    return {item.key: client.get(item.key).read() for item in client.list().objects}


def test_a_sync_copies_what_is_new_or_changed(client: Client, source: Client) -> None:
    for number in range(5):
        source.put(f"k{number}", b"%d" % number, metadata={"m": "1"}, content_type="text/plain")
    client.put("k3", b"mine")
    job = client.portability.sync_one_way(source, name="nightly", max_objects=2)
    assert job.state == "pending"
    while job.state != "done":
        job = client.portability.sync_one_way(source, name="nightly", max_objects=2)
    assert (job.done, job.failed) == (4, 0)
    assert contents(client) == {"k0": b"0", "k1": b"1", "k2": b"2", "k3": b"mine", "k4": b"4"}
    generation = source.head("k1").generation
    info = client.head("k1")
    assert info.metadata == {"m": "1", "bw-origin": f"source:{generation}"}
    assert info.content_type == "text/plain"

    source.put("k1", b"changed")
    source.delete("k2")
    job = client.portability.sync_one_way(source, name="nightly")
    assert (job.state, job.done) == ("done", 1)
    assert (client.get("k1").read(), client.get("k2").read()) == (b"changed", b"2")
    client.put("k1", b"here")  # without the origin it is a change of our own
    source.put("k1", b"there")
    client.portability.sync_one_way(source, name="nightly")
    assert client.get("k1").read() == b"here"
    assert code_of(lambda: client.portability.sync_one_way(source, name="nightly", conflict="fail")) == "CONFLICT"
    check_books(client)


def test_two_syncs_in_opposite_directions_do_not_go_round(client: Client, source: Client) -> None:
    source.put("a", b"from source")
    client.put("b", b"from client")
    for _ in range(3):
        client.portability.sync_one_way(source, name="there")
        source.portability.sync_one_way(client, name="back")
    assert contents(client) == contents(source) == {"a": b"from source", "b": b"from client"}
    assert (source.head("a").revision, source.head("b").revision) == (1, 1)
    assert (client.head("a").revision, client.head("b").revision) == (1, 1)


def test_a_sync_back_does_not_revive_what_its_origin_deleted(client: Client, source: Client) -> None:
    source.put("a", b"x")
    client.portability.sync_one_way(source, name="there")
    source.delete("a")
    job = source.portability.sync_one_way(client, name="back")
    assert (job.done, source.exists("a")) == (0, False)


def test_a_sync_with_itself_is_refused(client: Client) -> None:
    assert code_of(lambda: client.portability.sync_one_way(client, name="x")) == "INVALID_ARGUMENT"
