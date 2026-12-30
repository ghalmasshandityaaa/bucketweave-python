from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from support import FaultProxy, Memory, memory_config, need, server_databases, unique

from bucketweave import Client


@pytest.fixture
def open_client() -> Iterator[Callable[..., Client]]:
    """Opens clients and closes them after the test."""
    opened: list[Client] = []

    def make(config: Any) -> Client:
        client = Client(config)
        opened.append(client)
        return client

    yield make
    for client in opened:
        client.close()


@pytest.fixture
def store() -> Memory:
    return Memory()


@pytest.fixture
def client(open_client: Callable[..., Client], store: Memory) -> Client:
    return open_client(memory_config({"mem": store}))


@pytest.fixture
def prefix() -> str:
    return unique()


@pytest.fixture(params=["sqlite", "postgres", "mysql"])
def database(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[dict[str, Any]]:
    """The `database` field for a new, empty database of each kind."""
    if request.param == "sqlite":
        yield {"path": str(tmp_path / "catalog" / "routes.sqlite3")}
        return
    for url in server_databases(request.param):
        yield {"url": url}


@pytest.fixture
def fault_proxy() -> Iterator[Callable[..., FaultProxy]]:
    made: list[FaultProxy] = []

    def make(letter: str, *rules: dict[str, Any]) -> FaultProxy:
        proxy = FaultProxy(need(f"BW_S3_{letter}_ENDPOINT"), list(rules))
        made.append(proxy)
        return proxy

    yield make
    for proxy in made:
        proxy.close()
