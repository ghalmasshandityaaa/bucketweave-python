"""The measurements of docs/benchmarks.md. Run from the root of the repository, on Linux:

    uv run python bench/run.py                 # everything
    uv run python bench/run.py cold sql        # or some of: cold, sql, speed, memory, requests, restore, size

`speed` and `memory` need an S3 store in BW_S3_A_*; `sql` counts on Postgres too when BW_PG_URL is set.
Databases are files below .scratch, not in a temporary folder that may be memory.
"""

import json
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))
SCRATCH = ROOT / ".scratch" / "bench"
KIB, MIB = 1024, 1024 * 1024


@contextmanager
def scratch() -> Iterator[Path]:
    SCRATCH.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=SCRATCH) as folder:
        yield Path(folder)


def s3_config(database: dict[str, Any]) -> Any:
    def value(name: str) -> str:
        return os.environ[f"BW_S3_A_{name}"]

    return {
        "namespace": "bench",
        "database": database,
        "allow_ephemeral": True,
        "providers": [
            {
                "id": "store",
                "preset": "seaweedfs",
                "endpoint": value("ENDPOINT"),
                "region": value("REGION"),
                "bucket": value("BUCKET"),
                "allow_insecure": True,
                "managed_prefix": f"bench-{uuid.uuid4().hex}",
                "credentials": {"access_key_id": value("ACCESS_KEY"), "secret_access_key": value("SECRET_KEY")},
            }
        ],
    }


def percentile(values: list[float], part: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(part * len(ordered)))]


def table(title: str, head: list[str], rows: list[list[object]]) -> None:
    print(f"\n### {title}\n")
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for row in rows:
        print("| " + " | ".join(str(cell) for cell in row) + " |")


def child(code: str, *args: str) -> dict[str, Any]:
    """Run code in a new interpreter; it prints one JSON object."""
    done = subprocess.run([sys.executable, "-c", code, *args], capture_output=True, text=True, check=True, cwd=ROOT)
    data: dict[str, Any] = json.loads(done.stdout.splitlines()[-1])
    return data


# Cold start

COLD = """
import json, resource, sys, time
start = time.perf_counter()
import bucketweave
imported = time.perf_counter()
lazy = "boto3" not in sys.modules
config = json.loads(sys.argv[1])
client = bucketweave.Client(config)
opened = time.perf_counter()
rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
client.put("cold", b"x")
put = time.perf_counter()
assert lazy
print(json.dumps({"import": imported - start, "open": opened - imported, "put": put - opened, "rss": rss}))
"""

OTHER = """
import json, resource, time
start = time.perf_counter()
{statement}
took = time.perf_counter() - start
print(json.dumps({{"took": took, "rss": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss}}))
"""


def cold() -> None:
    runs: list[dict[str, Any]] = []
    again: list[dict[str, Any]] = []
    for _ in range(15):
        with scratch() as folder:
            config = json.dumps(s3_config({"path": str(folder / "routes.sqlite3")}))
            runs.append(child(COLD, config))
            again.append(child(COLD, config))
    boto = [child(OTHER.format(statement="import boto3")) for _ in range(15)]
    empty = [child(OTHER.format(statement="pass")) for _ in range(15)]

    def row(name: str, values: list[float], scale: float = 1000) -> list[object]:
        return [name, f"{statistics.median(values) * scale:.1f}", f"{percentile(values, 0.95) * scale:.1f}"]

    table(
        "Cold start",
        ["", "median", "p95"],
        [
            row("import, ms", [r["import"] for r in runs]),
            row("open, new SQLite file, ms", [r["open"] for r in runs]),
            row("open, existing file, ms", [r["open"] for r in again]),
            row("first put of 1 byte, which loads boto3, ms", [r["put"] for r in runs]),
            row("for comparison: import of boto3 alone, ms", [r["took"] for r in boto]),
            row("RSS after open, MiB", [r["rss"] for r in runs], 1 / KIB),
            row("RSS of an empty Python process, MiB", [r["rss"] for r in empty], 1 / KIB),
        ],
    )


# SQL statements


def sql() -> None:
    from support import Memory, memory_config, server_databases

    from bucketweave import Client
    from bucketweave.catalog.database import Tx

    execute = Tx._execute
    count = 0

    def counting(self: Tx, sql: str, params: Any) -> Any:
        nonlocal count
        count += 1
        return execute(self, sql, params)

    Tx._execute = counting  # type: ignore[method-assign]

    def measure(database: dict[str, Any], limits: bool) -> list[int]:
        nonlocal count
        config = memory_config({"mem": Memory()}, database=database)
        if limits:
            config["providers"][0]["limits"] = [
                {"metric": "bytes", "window": "none", "max": 10**12},
                {"metric": "requests", "window": "month", "max": 10**9},
            ]
        counts = []
        with Client(config) as client:
            client.put("warm", b"x")
            for call in (
                lambda: client.put("a", b"x"),
                lambda: client.put("a", b"y"),
                lambda: client.get("a").read(),
                lambda: client.head("a"),
                lambda: client.presign_get("a"),
                lambda: client.delete("a"),
            ):
                count = 0
                call()
                counts.append(count)
        return counts

    rows: list[list[object]] = []
    for limits in (False, True):
        name = "limits on bytes and requests" if limits else "no limits"
        with scratch() as folder:
            rows.append([f"SQLite, {name}", *measure({"path": str(folder / "routes.sqlite3")}, limits)])
        if os.environ.get("BW_PG_URL"):
            for url in server_databases("postgres"):
                rows.append([f"Postgres, {name}", *measure({"url": url}, limits)])
    Tx._execute = execute  # type: ignore[method-assign]
    table("SQL per call", ["", "put, new key", "put, overwrite", "get", "head", "presign_get", "delete"], rows)


# Times against the plain S3 client


def speed() -> None:
    from bucketweave import Client
    from bucketweave.adapters.s3 import S3Backend
    from bucketweave.domain.config import parse_config

    rows: list[list[object]] = []
    with scratch() as folder:
        config = s3_config({"path": str(folder / "routes.sqlite3")})
        parsed = parse_config(config)
        # The library's own boto3 client: the same options by construction.
        plain = S3Backend(parsed.providers[0], parsed.timeouts)._client()
        bucket, prefix = os.environ["BW_S3_A_BUCKET"], f"bench-plain-{uuid.uuid4().hex}"
        file_client = Client(config)
        in_memory: Any = {**s3_config({"path": ":memory:"}), "namespace": "memory"}
        memory_client = Client(in_memory)
        for size, rounds, objects in ((4 * KIB, 10, 40), (16 * MIB, 8, 3)):
            body = os.urandom(size)

            def put_plain(key: str, body: bytes = body) -> None:
                plain.put_object(Bucket=bucket, Key=f"{prefix}/{key}", Body=body, ContentType="application/x-bench")

            def get_plain(key: str, size: int = size) -> None:
                assert len(plain.get_object(Bucket=bucket, Key=f"{prefix}/{key}")["Body"].read()) == size

            def ways_of(client: Client, body: bytes, size: int) -> tuple[Callable[[str], None], Callable[[str], None]]:
                def store(name: str) -> None:
                    client.put(name, body, content_type="application/x-bench")

                def fetch(name: str) -> None:
                    assert len(client.get(name).read()) == size

                return store, fetch

            ways = {
                "plain client": (put_plain, get_plain),
                "library, SQLite file": ways_of(file_client, body, size),
                "library, SQLite in memory": ways_of(memory_client, body, size),
            }
            times: dict[tuple[str, str], list[float]] = {}
            cpu: dict[tuple[str, str], float] = {}
            for turn in range(rounds + 1):
                for way, (put, get) in ways.items():
                    keys = [f"{size}/{turn}/{number}" for number in range(objects)]
                    for operation, call in (("put", put), ("get", get)):
                        used = time.process_time()
                        for key in keys:
                            start = time.perf_counter()
                            call(key)
                            if turn:  # the first round warms up
                                times.setdefault((operation, way), []).append(time.perf_counter() - start)
                        if turn:
                            cpu[operation, way] = cpu.get((operation, way), 0) + time.process_time() - used
                    for key in keys:
                        if way == "plain client":
                            plain.delete_object(Bucket=bucket, Key=f"{prefix}/{key}")
                        else:
                            (file_client if way.endswith("file") else memory_client).delete(key)
            label = "4 KiB" if size < MIB else "16 MiB"
            for operation in ("put", "get"):
                for way in ways:
                    taken = times[operation, way]
                    each = statistics.median(taken)
                    through = f"{1 / each:.0f} objects/s" if size < MIB else f"{size / MIB / each:.0f} MiB/s"
                    rows.append(
                        [
                            f"{operation} {label}",
                            way,
                            f"{each * 1000:.1f}",
                            f"{percentile(taken, 0.95) * 1000:.1f}",
                            through,
                            f"{cpu[operation, way] / len(taken) * 1000:.1f}",
                        ]
                    )
        file_client.close()
        memory_client.close()
    table("Times", ["", "Way", "p50, ms", "p95, ms", "Throughput at p50", "CPU per object, ms"], rows)


# Memory

STREAM = """
import json, resource, sys, tracemalloc
import bucketweave
config, size = json.loads(sys.argv[1]), int(sys.argv[2])
piece = bytes(65536)
def body():
    for _ in range(size // len(piece)):
        yield piece
with bucketweave.Client(config) as client:
    client.put("warm", b"x")
    tracemalloc.start()
    client.put("large", body, size=size)
    assert sum(len(chunk) for chunk in client.get("large")) == size
    live = tracemalloc.get_traced_memory()[1]
    client.delete("large")
    client.delete("warm")
print(json.dumps({"rss": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, "live": live}))
"""


def memory() -> None:
    rows: list[list[object]] = []
    for size in (MIB, 256 * MIB):
        runs = []
        for _ in range(5):
            with scratch() as folder:
                config = s3_config({"path": str(folder / "routes.sqlite3")})
                runs.append(child(STREAM, json.dumps(config), str(size)))
        rows.append(
            [
                f"{size // MIB} MiB",
                f"{statistics.median(r['rss'] for r in runs) / KIB:.0f}",
                f"{statistics.median(r['live'] for r in runs) / MIB:.1f}",
            ]
        )
    table("Memory", ["Object", "peak RSS, MiB", "Python allocations at most, MiB"], rows)


# Requests and room


def requests() -> None:
    from support import Memory, memory_config

    from bucketweave import Client
    from bucketweave.ports import ProviderFailure

    size = 64 * KIB
    body = bytes(size)

    def measure(name: str, ids: str, before: int, call: Callable[[Client, dict[str, Memory]], None]) -> list[object]:
        stores = {one: Memory() for one in ids}
        extra: dict[str, Any] = {"copies": len(ids)} if len(ids) > 1 else {}
        config = memory_config(stores, **extra)
        for provider in config["providers"]:
            provider["limits"] = [{"metric": "bytes", "window": "none", "max": 10**12}]
        with Client(config) as client:
            for _ in range(before):
                client.put("k", body)
            for store in stores.values():
                store.calls.clear()
            held: list[int] = []

            def counted() -> int:
                return sum(g.committed + g.reserved for g in client.usage().groups if g.metric == "bytes")

            def look(operation: str, key: str) -> None:
                held.append(counted())

            for store in stores.values():
                store.after = look
            call(client, stores)
            for store in stores.values():
                store.after = lambda operation, key: None
            after = counted()
        calls: dict[str, int] = {}
        for store in stores.values():
            for operation, count in store.calls.items():
                calls[operation.upper()] = calls.get(operation.upper(), 0) + count
        sent = ", ".join(f"{count} {operation}" for operation, count in sorted(calls.items()))
        return [name, sent, f"{max([after, *held]) / size:g} x", f"{after / size:g} x"]

    def put(client: Client, stores: dict[str, Memory]) -> None:
        client.put("k", body)

    def direct(client: Client, stores: dict[str, Memory]) -> None:
        ticket = client.presign_put("k", size=size)
        # What a browser does with the ticket.
        stores["a"].objects[ticket.url.removeprefix("mem:").partition("?")[0]] = (body, "application/octet-stream")
        stores["a"].calls["put"] += 1
        client.complete_upload(ticket.upload_id)

    def failing(once: str) -> Callable[[Client, dict[str, Memory]], None]:
        def call(client: Client, stores: dict[str, Memory]) -> None:
            left = [1]
            store = stores["a"]
            look = store.after

            def throttle(operation: str, key: str) -> None:
                if operation == "put" and left:
                    left.pop()
                    raise ProviderFailure("throttled", status=503, upstream_code="SlowDown")

            def lose(operation: str, key: str) -> None:
                look(operation, key)
                if operation == "put" and left:
                    left.pop()
                    raise ProviderFailure("transient")

            if once == "throttle":
                store.before = throttle
            else:
                store.after = lose
            client.put("k", body)

        return call

    table(
        "Requests and room",
        ["Operation", "Calls to the store", "Room held at most", "Room held afterwards"],
        [
            measure("put", "a", 0, put),
            measure("put of a key that exists", "a", 1, put),
            measure("direct upload", "a", 0, direct),
            measure("put with two copies", "ab", 0, put),
            measure("put, first request answered 503 SlowDown", "a", 0, failing("throttle")),
            measure("put, first answer lost", "a", 0, failing("lose")),
        ],
    )


# Backup and restore


def restore() -> None:
    from support import Memory, memory_config

    from bucketweave import Client

    count = 2000
    with scratch() as folder:
        store = Memory()
        with Client(memory_config({"mem": store}, database={"path": str(folder / "a.sqlite3")})) as client:
            for number in range(count):
                client.put(f"k{number}", b"x")
            start = time.perf_counter()
            report = client.catalog.backup(folder / "snapshot")
            backup = time.perf_counter() - start
        with Client(memory_config({"mem": store}, database={"path": str(folder / "b.sqlite3")})) as client:
            start = time.perf_counter()
            client.catalog.restore(folder / "snapshot")
            restored = time.perf_counter() - start
            start = time.perf_counter()
            cursor = client.catalog.verify_restore().cursor
            while cursor is not None:
                cursor = client.catalog.verify_restore(cursor=cursor).cursor
            verified = time.perf_counter() - start
    table(
        "Backup and restore",
        ["Objects", "Rows", "Snapshot, MiB", "backup, s", "restore, s", "verify_restore without a network, s"],
        [
            [
                count,
                report.rows,
                f"{report.size / MIB:.1f}",
                f"{backup:.2f}",
                f"{restored:.2f}",
                f"{verified:.2f}",
            ]
        ],
    )


# Size


def size() -> None:
    rows: list[list[object]] = []
    with scratch() as folder:
        subprocess.run(["uv", "build", "--wheel", "-q", "-o", str(folder)], cwd=ROOT, check=True)
        (wheel,) = folder.glob("*.whl")
        for name, extras in (("minimal", ""), ("with all extras", "[postgres,mysql,transforms,azure,gcs]")):
            environment = folder / "venv"
            subprocess.run(["uv", "venv", "-q", "--python", sys.executable, str(environment)], check=True)
            python = environment / "bin" / "python"
            subprocess.run(["uv", "pip", "install", "-q", "--python", str(python), f"{wheel}{extras}"], check=True)
            (site,) = environment.glob("lib/*/site-packages")
            files = [path for path in site.rglob("*") if path.is_file() and path.suffix != ".pyc"]
            own = sum(path.stat().st_size for path in files if path.relative_to(site).parts[0] == "bucketweave")
            rows.append(
                [
                    name,
                    len(list(site.glob("*.dist-info"))),
                    f"{sum(path.stat().st_size for path in files) / MIB:.1f}",
                    f"{own / MIB:.2f}",
                ]
            )
            shutil.rmtree(environment)
        print(f"\nwheel: {wheel.stat().st_size / KIB:.0f} KiB")
    table("Size", ["Installation", "Packages", "All files, MiB", "`bucketweave` alone, MiB"], rows)


ALL = {
    "cold": cold,
    "sql": sql,
    "speed": speed,
    "memory": memory,
    "requests": requests,
    "restore": restore,
    "size": size,
}

if __name__ == "__main__":
    print(f"Python {platform.python_version()}, {platform.system()} {platform.release()}, load {os.getloadavg()}")
    for name in sys.argv[1:] or ALL:
        ALL[name]()
    print(f"\nload at the end {os.getloadavg()}")
