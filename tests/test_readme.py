"""The Python examples of the README run."""

import asyncio
import re
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from support import Memory, MemoryBackend, error_of, memory_config

from bucketweave import Client


def test_the_examples(open_client: Callable[..., Client], store: Memory, tmp_path: Path, monkeypatch: Any) -> None:
    monkeypatch.chdir(tmp_path)
    text = (Path(__file__).parents[1] / "README.md").read_text("utf-8")
    first, objects, direct, aio, errors, upkeep, decide, extensions, backup, own = re.findall(
        r"```python\n(.*?)```", text, re.DOTALL
    )
    names = ("cloudflare_account", "r2_bucket", "r2_key", "r2_secret", "b2_bucket", "b2_key", "b2_secret")
    scope: dict[str, Any] = {"settings": SimpleNamespace(**{name: name.replace("_", "-") for name in names})}
    exec(first, scope)
    scope["client"].close()

    client = open_client(memory_config({"mem": store}))
    scope |= {"client": client, "pdf": b"%PDF", "data": b"1", "file_size": 3}
    exec(objects, scope)
    assert store.objects == {}
    ask, _, finish = direct.partition("# 2.")
    exec(ask, scope)
    store.objects[scope["ticket"].url.removeprefix("mem:").partition("?")[0]] = (b"png", "image/png")
    exec("# 2." + finish, scope)
    assert client.exists("avatars/7")
    exec(errors, scope)
    exec(upkeep, scope)
    assert client.get("report").read() == b"1"

    handled: list[Any] = []
    scope["handle"] = lambda *event: handled.append(event)
    exec(extensions, scope)
    assert client.get("contract").read() == b"first"
    assert [event[1:] for event in handled] == [("object.replaced", "report")]
    scope |= {"config": memory_config({"mem": store}), "may": lambda who, *request: who == "ann"}
    exec(decide, scope)
    guarded = open_client(scope["config"])
    assert not guarded.exists("k", principal="ann")
    assert error_of(lambda: guarded.exists("k", principal="bob")).code == "ACCESS_DENIED"
    scope |= {"backup_key": bytes(32), "config": memory_config({"mem": store})}
    exec(backup, scope)

    exec(aio, scope)
    asyncio.run(scope["main"](memory_config({"mem": Memory()})))

    scope["MyBackend"] = lambda provider, timeouts: MemoryBackend(store, provider, timeouts)
    exec(own, scope)
    own_client = open_client({**scope["config"], "database": {"path": ":memory:"}, "allow_ephemeral": True})
    own_client.put("k", b"x")
    assert own_client.get("k").read() == b"x"
