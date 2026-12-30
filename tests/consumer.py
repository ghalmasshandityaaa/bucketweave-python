"""What an application does with the installed package: no test tools, only BW_S3_A_* and the standard library."""

import asyncio
import os
import tempfile
import urllib.request
import uuid
from importlib.util import find_spec
from pathlib import Path
from typing import Any

from bucketweave import AsyncClient, BucketWeaveError, Client, open_recovery


def send(url: str, data: bytes | None = None, headers: Any = None) -> bytes:
    method = "GET" if data is None else "PUT"
    with urllib.request.urlopen(urllib.request.Request(url, data, headers or {}, method=method)) as answer:
        body: bytes = answer.read()
    return body


def settings(directory: str) -> Any:
    def value(name: str) -> str:
        return os.environ[f"BW_S3_A_{name}"]

    return {
        "namespace": "consumer",
        "database": {"path": str(Path(directory) / "routes.sqlite3")},
        "providers": [
            {
                "id": "store",
                "preset": "seaweedfs",
                "endpoint": value("ENDPOINT"),
                "region": value("REGION"),
                "bucket": value("BUCKET"),
                "allow_insecure": True,
                "managed_prefix": f"consumer-{uuid.uuid4().hex}",
                "credentials": {"access_key_id": value("ACCESS_KEY"), "secret_access_key": value("SECRET_KEY")},
            }
        ],
    }


def synchronous(config: Any) -> None:
    with Client(config) as client:
        client.put("a/b.txt", b"hello", content_type="text/plain")
        assert client.head("a/b.txt").size == 5
        assert send(client.presign_get("a/b.txt").url) == b"hello"
        ticket = client.presign_put("up.bin", size=3)
        send(ticket.url, b"abc", ticket.headers)
        client.complete_upload(ticket.upload_id)
        assert client.get("up.bin").read() == b"abc"
        assert client.delete("a/b.txt").physical == client.delete("up.bin").physical == "deleted"


async def asynchronous(config: Any) -> None:
    async def chunks() -> Any:
        yield b"hel"
        yield b"lo"

    async with AsyncClient(config) as client:
        await client.put("a/b.txt", chunks, size=5, content_type="text/plain")
        assert (await client.head("a/b.txt")).size == 5
        link = await client.presign_get("a/b.txt")
        assert await asyncio.to_thread(send, link.url) == b"hello"
        ticket = await client.presign_put("up.bin", size=3)
        await asyncio.to_thread(send, ticket.url, b"abc", ticket.headers)
        await client.complete_upload(ticket.upload_id)
        assert b"".join([chunk async for chunk in await client.get("up.bin")]) == b"abc"
        assert (await client.delete("a/b.txt")).deleted
        assert (await client.delete("up.bin")).deleted


def extensions(config: Any) -> None:
    """Every extension can be used from the package, and those with a dependency say so when it is missing."""
    folder = Path(config["database"]["path"]).parent
    with Client(config) as client:
        client.versions.enable()
        client.outbox.enable()
        client.audit.enable()
        old = client.put("k", b"one").generation
        client.put("k", b"two")
        assert client.versions.get("k", old).read() == b"one"
        assert [event.sequence for event in client.outbox.claim()] == [1]
        assert client.audit.verify_chain().rows == 2
        client.catalog.backup(folder / "snapshot")
        with open_recovery(config, folder / "snapshot") as reader:
            assert reader.get("k").read() == b"two"
        client.delete("k")
        assert client.versions.purge(older_than_ms=0).removed >= 2
    needs = {"azblob": "azure.storage.blob", "gcs": "google.auth"}
    for driver, module in needs.items():
        entry: Any = {"id": "x", "driver": driver, "endpoint": "https://store.example", "bucket": "b"}
        entry["credentials"] = {"access_key_id": "a", "secret_access_key": "Yg=="}
        given: Any = {**config, "database": {"path": str(folder / driver)}, "providers": [entry]}
        try:
            installed = find_spec(module) is not None
        except ModuleNotFoundError:
            installed = False
        refusal = ""
        try:
            Client(given).close()
        except BucketWeaveError as error:
            refusal = str(error)
        assert ("needs bucketweave[" in refusal) != installed, refusal
        assert installed != bool(refusal), refusal


for run in (synchronous, extensions, lambda config: asyncio.run(asynchronous(config))):
    with tempfile.TemporaryDirectory() as directory:
        run(settings(directory))
print("ok")
