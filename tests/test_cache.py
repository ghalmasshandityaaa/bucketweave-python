"""Object bytes kept in memory."""

from collections.abc import Callable
from typing import Any

from support import Memory, error_of, memory_config

from bucketweave import Client, LocalKeys

Open = Callable[..., Client]


def test_what_is_kept(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, cache={"max_bytes": 100, "max_object_bytes": 40}))
    client.put("k", b"0123456789")
    for _ in range(3):
        assert client.get("k").read() == b"0123456789"
        assert client.get("k", start=2, end=4).read() == b"234"
    assert store.calls["get"] == 2
    stats = client.cache.stats()
    assert (stats.entries, stats.bytes, stats.hits, stats.misses) == (2, 13, 4, 2)
    client.put("k", b"new")
    assert client.get("k").read() == b"new"
    client.delete("k")
    assert error_of(lambda: client.get("k")).code == "NOT_FOUND"
    client.put("large", b"x" * 41)
    client.get("large").read()
    client.get("large").read()
    assert store.calls["get"] == 5
    client.cache.clear()
    assert client.cache.stats().bytes == 0


def test_it_stays_within_its_size(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, cache={"max_bytes": 100, "max_object_bytes": 40}))
    for number in range(5):
        client.put(str(number), b"x" * 40)
        client.get(str(number)).read()
        client.get("0").read()
    assert client.cache.stats().bytes == 80
    calls = store.calls["get"]
    client.get("0").read()
    assert store.calls["get"] == calls
    client.get("1").read()
    assert store.calls["get"] == calls + 1


def test_only_complete_and_verified_bytes(open_client: Open, store: Memory) -> None:
    client = open_client(memory_config({"mem": store}, cache={"max_bytes": 1000}))
    client.put("k", b"body")
    with client.get("k") as download:
        download.read(2)
    [key] = store.objects
    good = store.objects[key]
    store.objects[key] = (b"bodx", "x/y")
    store.describes = False
    # A range that covers the whole object is kept as the whole, so it is checked like it.
    for whole in ({}, {"start": 0}, {"start": 0, "end": 99}, {"suffix": 4}):
        assert error_of(lambda whole=whole: client.get("k", **whole).read()).code == "INTEGRITY"  # type: ignore[misc]
    assert client.cache.stats().entries == 0
    store.objects[key] = good
    assert client.get("k").read() == b"body"


def test_the_authorizer_is_asked_first(open_client: Open, store: Memory) -> None:
    config = memory_config(
        {"mem": store}, cache={"max_bytes": 1000}, authorizer=lambda request: request.principal == "me"
    )
    client = open_client(config)
    client.put("k", b"body", principal="me")
    client.get("k", principal="me").read()
    assert error_of(lambda: client.get("k", principal="you")).code == "ACCESS_DENIED"


def test_encrypted_objects_and_reload(open_client: Open, store: Memory) -> None:
    keys: Any = {"keys": LocalKeys({"k1": b"1" * 32}, "k1")}
    client = open_client(memory_config({"mem": store}, cache={"max_bytes": 1000}, transforms=keys))
    client.put("k", b"body")
    client.get("k").read()
    calls = store.calls["get"]
    assert client.get("k").read() == b"body"
    assert store.calls["get"] == calls
    client.reload(memory_config({"mem": store}))
    assert client.cache.stats().max_bytes == 0
    assert error_of(lambda: client.get("k")).code == "KEY_UNAVAILABLE"
