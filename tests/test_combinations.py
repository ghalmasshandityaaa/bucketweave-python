"""Operations on encrypted, versioned, held and copied objects."""

import io
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from support import Clock, Memory, check_books, memory_config

from bucketweave import BucketWeaveError, Client, ExportFolder, LifecycleRule, LocalKeys, Noncurrent, open_recovery

Open = Callable[..., Client]
KEYS = LocalKeys({"k1": b"1" * 32}, "k1")
SECRET = b"plain text that must not be stored " * 50


def code_of(call: Callable[[], Any]) -> str:
    with pytest.raises(BucketWeaveError) as caught:
        call()
    return caught.value.code


@pytest.fixture
def clock() -> Clock:
    return Clock()


def stored(*stores: Memory) -> list[bytes]:
    return [data for store in stores for data, _ in store.objects.values()]


def test_encrypted_objects_leave_and_enter_as_plain_ones(open_client: Open, tmp_path: Path) -> None:
    one, two, three = Memory(), Memory(), Memory()
    config = memory_config({"mem": one}, transforms={"keys": KEYS, "codec": "zstd"})
    source = open_client(config)
    source.put("k", SECRET, metadata={"a": "1"})
    folder = ExportFolder(tmp_path / "out")
    assert source.portability.export_objects(folder).bytes == len(SECRET)
    [(entry, body)] = list(folder)
    with body() as file:
        assert file.read() == SECRET
    assert entry.sha256 == source.head("k").sha256

    other = open_client(memory_config({"mem": two}, namespace="other"))
    assert other.portability.import_objects(folder).imported == 1
    third = open_client(memory_config({"mem": three}, namespace="third", transforms={"keys": KEYS, "codec": "none"}))
    assert third.portability.sync_one_way(source, name="s").done == 1
    assert other.get("k").read() == third.get("k").read() == SECRET
    assert not any(SECRET[:40] in data for data in stored(one, three))

    out = io.BytesIO()
    source.catalog.backup(out)
    with open_recovery(config, out.getvalue()) as reader:
        assert reader.get("k").read() == SECRET
    without = {name: value for name, value in config.items() if name != "transforms"}
    with open_recovery(without, out.getvalue()) as reader:
        assert code_of(lambda: reader.get("k").read()) == "KEY_UNAVAILABLE"


def test_encrypted_versions_with_copies_are_drained(open_client: Open, clock: Clock) -> None:
    stores = {"a": Memory(), "b": Memory(), "c": Memory()}
    config = memory_config(stores, clock=clock, copies=2, min_writes=2, transforms={"keys": KEYS, "codec": "none"})
    client = open_client(config)
    client.versions.enable()
    first = client.put("k", SECRET)
    client.put("k", b"second")
    client.retention.set_legal_hold("k", first.generation, True)
    entries = [{**entry, "mode": "cordoned"} if entry["id"] == "a" else entry for entry in config["providers"]]
    cordoned: Any = {**config, "providers": entries}
    client.reload(cordoned)
    assert client.drain.step("a", link_grace_ms=0).state == "done"
    client.run_maintenance()
    assert stores["a"].objects == {}
    assert client.versions.get("k", first.generation).read() == SECRET
    assert client.get("k").read() == b"second"
    assert {copy.provider_id for copy in client.replicas.list("k")} == {"b", "c"}
    client.drain.detach("a")
    check_books(client)


def test_protection_survives_a_restore(open_client: Open, clock: Clock, tmp_path: Path) -> None:
    store = Memory()
    config = memory_config({"mem": store}, clock=clock)
    client = open_client(config)
    client.versions.enable()
    held, kept = client.put("held", b"1"), client.put("kept", b"1")
    client.put("held", b"2")
    client.put("kept", b"2")
    client.retention.set_legal_hold("held", held.generation, True)
    client.retention.set("kept", kept.generation, mode="compliance", until=clock.now + 1000)
    client.catalog.backup(tmp_path / "snapshot")

    after = open_client(config)
    after.catalog.restore(tmp_path / "snapshot")
    assert after.catalog.verify_restore().recoverable == 4
    old = LifecycleRule("old", prefix="", noncurrent=Noncurrent(keep_last=0))
    results = after.lifecycle.apply(after.lifecycle.plan([old]))
    assert [entry.outcome for entry in results] == ["retained", "retained"]
    assert after.versions.purge(older_than_ms=0).protected == 2
    for key, generation in (("held", held.generation), ("kept", kept.generation)):
        assert code_of(lambda key=key, of=generation: after.versions.delete(key, of)) == "RETENTION"  # type: ignore[misc]
        after.delete(key)
        assert after.versions.get(key, generation).read() == b"1"
    check_books(after)
    clock.advance(1001)
    results = after.lifecycle.apply(after.lifecycle.plan([old]))
    assert {(entry.action.key, entry.outcome) for entry in results} >= {("kept", "deleted"), ("held", "retained")}
    assert after.versions.get("held", held.generation).read() == b"1"
    check_books(after)


def test_an_adopted_object_with_versions(open_client: Open, clock: Clock) -> None:
    store = Memory(objects={"old/a": (b"theirs", "text/plain")})
    client = open_client(memory_config({"mem": store}, clock=clock))
    client.versions.enable()
    client.imports.adopt("mem", ["old/a"])
    adopted = client.head("old/a").generation
    client.put("old/a", b"ours")
    assert client.versions.get("old/a", adopted).read() == b"theirs"
    client.versions.delete("old/a", adopted)
    client.run_maintenance()
    assert store.objects["old/a"][0] == b"theirs"
    check_books(client)
