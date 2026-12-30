"""An extension that nobody uses costs nothing: no statement, no import, no table."""

import subprocess
import sys
from collections.abc import Callable
from typing import Any

import pytest
from support import Memory, memory_config, query

from bucketweave import Client
from bucketweave.catalog.database import Tx

# As counted before there was any extension. Every reservation reads the counter of its billing group, also without a
# limit (SPEC section 4, Bounds).
BEFORE = {"put": 20, "overwrite": 27, "get": 1, "head": 1, "delete": 12, "presign": 9, "complete": 20, "list": 1}


def test_the_number_of_statements(client: Client, store: Memory, monkeypatch: pytest.MonkeyPatch) -> None:
    count = 0
    execute = Tx._execute

    def counting(self: Tx, sql: str, params: Any) -> Any:
        nonlocal count
        count += 1
        return execute(self, sql, params)

    monkeypatch.setattr(Tx, "_execute", counting)
    counts = {}

    def measure(name: str, call: Callable[[], Any]) -> Any:
        nonlocal count
        count = 0
        result = call()
        counts[name] = count
        return result

    measure("put", lambda: client.put("a", b"x"))
    measure("overwrite", lambda: client.put("a", b"y"))
    measure("get", lambda: client.get("a").read())
    measure("head", lambda: client.head("a"))
    measure("delete", lambda: client.delete("a"))
    ticket = measure("presign", lambda: client.presign_put("b", size=1))
    store.objects[ticket.url.removeprefix("mem:").split("?")[0]] = (b"x", "application/octet-stream")
    measure("complete", lambda: client.complete_upload(ticket.upload_id))
    measure("list", client.list)
    assert counts == BEFORE
    assert client.inspect().migrations == ("0001_core",)
    assert query(client, "SELECT COUNT(*) FROM bucketweave_cursors WHERE name = 'meta:features'") == [(0,)]


def test_nothing_is_loaded() -> None:
    code = (
        "import sys; sys.path.insert(0, 'tests')\n"
        "from support import Memory, memory_config\n"
        "from bucketweave import Client\n"
        "c = Client(memory_config({'mem': Memory()})); c.put('k', b'x'); c.get('k').read(); c.delete('k')\n"
        "c.run_maintenance()\n"
        "print(sorted({'cryptography', 'zstandard', 'boto3', 'google', 'azure'} & set(sys.modules)))\n"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


def test_the_activated_features_are_named(open_client: Callable[..., Client]) -> None:
    client = open_client(memory_config({"mem": Memory()}))
    client.put("k", b"x")
    client.versions.enable()
    client.scrub.start()
    assert client.inspect().features == ("jobs", "versions")
    assert client.inspect().migrations == ("0001_core", "0002_versions", "0005_jobs")
