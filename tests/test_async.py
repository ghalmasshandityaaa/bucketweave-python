"""AsyncClient: the event loop stays free, and a cancelled call leaves a state that can be found and finished."""

import asyncio
import contextvars
import threading
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

import pytest
from support import Memory, check_books, memory_config, transfers

from bucketweave import AsyncClient, BucketWeaveError, Client


def run(main: Callable[[], Awaitable[Any]]) -> Any:
    async def bounded() -> Any:
        return await asyncio.wait_for(main(), 60)

    return asyncio.run(bounded())


async def until(condition: Callable[[], Any]) -> None:
    """Wait for something that a thread does. The outer time limit makes a failure of it."""
    while not condition():
        await asyncio.sleep(0.001)


def sync_client(client: AsyncClient) -> Client:
    assert client._sync is not None
    return client._sync


def test_the_operations() -> None:
    store = Memory()

    async def chunks() -> AsyncIterator[bytes]:
        for chunk in (b"ab", b"c", b"def"):
            await asyncio.sleep(0)
            yield chunk

    def sync_chunks() -> list[bytes]:
        return [b"abc"]

    async def main() -> None:
        async with AsyncClient(memory_config({"mem": store})) as client:
            assert (await client.put("bytes", b"abc", content_type="text/plain")).revision == 1
            assert (await client.put("one-shot", chunks(), size=6)).size == 6
            assert (await client.put("factory", chunks, size=6)).size == 6
            assert (await client.put("sync-factory", sync_chunks, size=3)).size == 3
            download = await client.get("factory")
            assert [chunk async for chunk in download] == [b"abcdef"]
            async with await client.get("factory", start=1, end=2) as download:
                assert (await download.read(), download.length) == (b"bc", 2)
            assert (await client.head("bytes")).content_type == "text/plain"
            assert await client.exists("bytes")
            assert len((await client.list(limit=2)).objects) == 2
            assert (await client.locate("bytes")).state == "live"
            assert (await client.explain_write("x", size=1)).selected == ("mem",)
            assert (await client.explain_read("bytes")).readable
            assert (await client.presign_get("bytes")).url.startswith("mem:")
            ticket = await client.presign_put("direct", size=3, content_type="text/plain")
            store.objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (b"abc", "text/plain")
            assert (await client.complete_upload(ticket.upload_id)).key == "direct"
            assert (await client.transfer_status(ticket.upload_id)).receipt is not None
            ticket = await client.presign_put("aborted", size=3)
            await client.abort_upload(ticket.upload_id)
            assert (await client.delete("bytes")).deleted
            assert (await client.usage()).live_objects == 4
            assert (await client.health())[0].write == "closed"
            assert (await client.inspect()).dialect == "sqlite"
            await client.run_maintenance()
            await client.cleanup()
            check_books(sync_client(client))
        with pytest.raises(BucketWeaveError) as caught:
            await client.head("factory")
        assert caught.value.code == "CLOSED"
        await client.aclose()

    run(main)


def test_the_configuration_is_checked_at_once() -> None:
    with pytest.raises(BucketWeaveError):
        AsyncClient({"namespace": "app"})  # type: ignore[typeddict-item]


def test_one_shot_streams_and_failing_sources() -> None:
    store = Memory()
    from test_put import fail

    async def chunks() -> AsyncIterator[bytes]:
        yield b"ab"

    async def broken() -> AsyncIterator[bytes]:
        yield b"ab"
        raise LookupError("mine")

    async def main() -> None:
        async with AsyncClient(memory_config({"mem": store})) as client:
            store.before = fail("transient", "transient")
            with pytest.raises(BucketWeaveError) as caught:
                await client.put("k", chunks(), size=2)
            assert caught.value.code == "REPLAY_REQUIRED"
            assert (await client.put("k", chunks, size=2)).revision == 1
            with pytest.raises(LookupError, match="mine"):
                await client.put("k", broken(), size=4)
            check_books(sync_client(client))

    run(main)


def test_context_variables_reach_the_callbacks() -> None:
    user: contextvars.ContextVar[str] = contextvars.ContextVar("user")
    seen: list[str] = []

    async def main() -> None:
        config = memory_config({"mem": Memory()}, on_event=lambda event: seen.append(user.get()))
        async with AsyncClient(config) as client:
            user.set("ann")
            await client.put("k", b"")

    run(main)
    assert set(seen) == {"ann"}


@pytest.mark.parametrize("token", [None, "t"])
def test_cancelled_in_the_middle_of_the_body(token: str | None) -> None:
    store = Memory()
    options: Any = {"idempotency_token": token} if token else {}

    async def main() -> None:
        waiting = asyncio.Event()

        async def stuck() -> AsyncIterator[bytes]:
            yield b"ab"
            waiting.set()
            await asyncio.Event().wait()

        async with AsyncClient(memory_config({"mem": store})) as client:
            task = asyncio.create_task(client.put("k", stuck(), size=4, **options))
            await waiting.wait()
            started = time.monotonic()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert time.monotonic() - started < 5
            sync = sync_client(client)
            await until(lambda: transfers(sync, "put")[0]["state"] != "transmitting")
            [row] = transfers(sync, "put")
            assert (row["state"], row["last_error"]) == ("retryable" if token else "aborted", "TIMEOUT")
            assert not await client.exists("k")
            check_books(sync)
            if token:
                assert (await client.put("k", b"abcd", **options)).operation_id == row["id"]
            assert (await client.put("other", b"abcd")).revision == 1  # no lock was left behind
            check_books(sync)

    run(main)


def test_cancelled_after_the_upload_was_accepted() -> None:
    store = Memory()
    reached, go_on = threading.Event(), threading.Event()

    async def main() -> None:
        async with AsyncClient(memory_config({"mem": store})) as client:

            def hold(step: str) -> None:
                if step == "evidence":
                    reached.set()
                    assert go_on.wait(30)

            sync_client(client)._engine.checkpoint = hold
            task = asyncio.create_task(client.put("k", b"body"))
            await until(reached.is_set)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert not await client.exists("k")  # the event loop and the catalog are free
            go_on.set()
            await until(lambda: transfers(sync_client(client), "put")[0]["state"] == "committed")
            assert await client.exists("k")
            check_books(sync_client(client))

    run(main)


def test_cancelled_before_a_thread_was_free() -> None:
    store = Memory()
    reached, go_on = threading.Event(), threading.Event()

    async def main() -> None:
        async with AsyncClient(memory_config({"mem": store}), max_threads=1) as client:

            def hold(operation: str, key: str) -> None:
                reached.set()
                assert go_on.wait(30)

            store.before = hold
            first = asyncio.create_task(client.put("a", b"1"))
            await until(reached.is_set)
            second = asyncio.create_task(client.put("b", b"2"))
            await asyncio.sleep(0)
            second.cancel()
            with pytest.raises(asyncio.CancelledError):
                await second
            go_on.set()
            await first
            assert [row["logical_key"] for row in transfers(sync_client(client))] == ["a"]

    run(main)


def test_cancelled_in_a_retry_pause() -> None:
    from test_put import fail

    from bucketweave.ports import ProviderFailure

    store = Memory()

    async def main() -> None:
        async with AsyncClient(memory_config({"mem": store})) as client:
            store.before = fail(ProviderFailure("throttled", retry_after_ms=200_000))
            task = asyncio.create_task(client.put("k", b"body"))
            await until(lambda: store.calls["put"])
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await until(lambda: transfers(sync_client(client), "put")[0]["state"] == "aborted")
            check_books(sync_client(client))

    run(main)


def test_a_cancelled_download_is_closed() -> None:
    store = Memory()
    reached, go_on, closed = threading.Event(), threading.Event(), threading.Event()

    class Slow:
        def read(self, size: int = -1) -> bytes:
            reached.set()
            assert go_on.wait(30)
            return b"b"

        def close(self) -> None:
            closed.set()

    async def main() -> None:
        async with AsyncClient(memory_config({"mem": store})) as client:
            await client.put("k", b"body")
            sync_client(client)._engine.snapshot.backends["mem"].get = lambda *args: Slow()
            download = await client.get("k")
            task = asyncio.create_task(download.read(1))
            await until(reached.is_set)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            go_on.set()
            await until(closed.is_set)

    run(main)


def test_many_calls_share_few_threads() -> None:
    async def main() -> None:
        async with AsyncClient(memory_config({"mem": Memory()}), max_threads=3) as client:
            await asyncio.gather(*(client.put(f"k{n}", b"x") for n in range(40)))
            assert len((await client.list()).objects) == 40
            names = [thread.name for thread in threading.enumerate() if thread.name.startswith("bucketweave")]
            assert len(names) <= 3

    run(main)


# Extensions

NAMESPACES = ("versions", "retention", "replicas", "scrub", "multipart", "copies", "transforms", "cache", "jobs")


def test_every_extension_has_the_same_methods(store: Memory) -> None:
    def public(namespace: Any) -> set[str]:
        return {name for name in dir(namespace) if not name.startswith("_")}

    asynchronous = AsyncClient(memory_config({"mem": store}))
    with Client(memory_config({"mem": store})) as client:
        for name in NAMESPACES:
            assert public(getattr(asynchronous, name)) == public(getattr(client, name)), name


def test_extensions_with_asyncio(store: Memory) -> None:
    async def body() -> AsyncIterator[bytes]:
        yield b"par"
        yield b"ts"

    async def run() -> None:
        async with AsyncClient(memory_config({"mem": store})) as client:
            await client.versions.enable()
            first = await client.put("k", b"one")
            await client.put("k", b"two")
            assert len(await client.versions.list("k")) == 2
            async with await client.versions.get("k", first.generation) as download:
                assert await download.read() == b"one"
            session = await client.multipart.begin("parts", size=5)
            await client.multipart.upload_part(session.upload_id, 1, body, size=5)
            await client.multipart.complete(session.upload_id)
            await client.copies.move("parts", "moved")
            assert await (await client.get("moved")).read() == b"parts"
            assert [check.outcome for check in await client.scrub.verify("moved")] == ["ok"]
            job = await client.scrub.start()
            assert (await client.jobs.run(job.id)).state == "done"
            assert (await client.cache.stats()).entries == 0
            assert client.versions.enable.__doc__ is not None

    asyncio.run(run())
