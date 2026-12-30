# Benchmarks

What was measured, how, and which growth counts as a regression. The numbers describe one machine and a store next to it. They say nothing about a hosted provider, where the network decides the times, and they compare the library with nothing but the plain S3 client.

## Method

```sh
uv run python bench/run.py            # everything, about two minutes
uv run python bench/run.py cold sql   # or some of: cold, sql, speed, memory, requests, restore, size
```

[bench/run.py](../bench/run.py) is the whole method. It runs on Linux, needs a local S3 store in the `BW_S3_A_*` variables for `speed` and `memory`, and counts SQL on Postgres too when `BW_PG_URL` is set. SQLite files are on disk, not in a temporary folder in memory. The plain client is the boto3 client that the library makes for the same provider, so both have the same options.

| | |
|---|---|
| Date | 2026-12-30 (UTC) |
| Machine | Intel Core Ultra 5 225H, 14 threads, 11 GiB, Linux 6.18 under WSL 2 |
| Versions | Python 3.14.7 with SQLite 3.53.1, boto3 1.45.8, SeaweedFS 4.59, Postgres 18 |

The machine ran other work at the same time, with a load average of about 1. Everything was run once; times are medians over several processes or rounds, in which the library and the plain client take turns. Expect them to move by a good part from run to run. SQL statements, calls and sizes do not.

## Cold start

15 processes each, one operation in each.

| | median | p95 |
|---|---|---|
| import, ms | 104.2 | 114.9 |
| open, new SQLite file, ms | 15.8 | 19.3 |
| open, existing file, ms | 3.5 | 4.7 |
| first put of 1 byte, which loads boto3, ms | 132.4 | 205.7 |
| for comparison: import of boto3 alone, ms | 96.3 | 106.9 |
| RSS after open, MiB | 30.6 | 30.8 |
| RSS of an empty Python process, MiB | 17.6 | 17.6 |

boto3 is not loaded by `import` or by opening a client.

## SQL per call

Statements without transaction commands, without extensions, on a namespace that was used before. On Postgres each is one round trip.

| | put, new key | put, overwrite | get | head | presign_get | delete |
|---|---|---|---|---|---|---|
| SQLite, no limits | 18 | 27 | 1 | 1 | 1 | 12 |
| Postgres, no limits | 18 | 27 | 1 | 1 | 1 | 12 |
| SQLite, limits on bytes and requests | 21 | 31 | 2 | 1 | 1 | 13 |
| Postgres, limits on bytes and requests | 21 | 31 | 2 | 1 | 1 | 13 |

With a database across a network, count about 25 round trips to the database for each write.

## Times

One request at a time, against SeaweedFS. The first round does not count. 10 rounds of 40 objects of 4 KiB, 8 rounds of 3 objects of 16 MiB.

| | Way | p50, ms | p95, ms | Throughput at p50 | CPU per object, ms |
|---|---|---|---|---|---|
| put 4 KiB | plain client | 2.7 | 5.1 | 366 objects/s | 1.1 |
| put 4 KiB | library, SQLite file | 8.3 | 12.7 | 121 objects/s | 2.7 |
| put 4 KiB | library, SQLite in memory | 3.8 | 5.9 | 261 objects/s | 2.1 |
| get 4 KiB | plain client | 1.8 | 3.8 | 557 objects/s | 1.2 |
| get 4 KiB | library, SQLite file | 2.0 | 3.7 | 499 objects/s | 1.2 |
| get 4 KiB | library, SQLite in memory | 2.0 | 3.0 | 507 objects/s | 1.1 |
| put 16 MiB | plain client | 51.0 | 283.7 | 314 MiB/s | 6.4 |
| put 16 MiB | library, SQLite file | 88.8 | 298.0 | 180 MiB/s | 32.3 |
| put 16 MiB | library, SQLite in memory | 70.2 | 85.0 | 228 MiB/s | 31.6 |
| get 16 MiB | plain client | 23.7 | 33.3 | 676 MiB/s | 21.5 |
| get 16 MiB | library, SQLite file | 33.7 | 45.4 | 474 MiB/s | 32.1 |
| get 16 MiB | library, SQLite in memory | 33.3 | 41.2 | 480 MiB/s | 30.8 |

- A write of a small object costs mostly the catalog: the difference between the file and memory is the disk.
- A large object costs more CPU than with the plain client. The library computes a SHA-256 of what it writes and checks it on reading, and the plain client here does not.
- The p95 of a 16 MiB put comes from few samples and one slow stretch of the store.

## Memory

A body of 64 KiB pieces is streamed up and down again. Median of 5 processes.

| Object | peak RSS, MiB | Python allocations at most, MiB |
|---|---|---|
| 1 MiB | 63 | 0.7 |
| 256 MiB | 63 | 0.7 |

## Requests and room

Calls to the store (in memory, one S3 request each) for one object of 64 KiB, and the bytes that count against a limit, as a multiple of the object.

| Operation | Calls | Room held at most | Room held afterwards |
|---|---|---|---|
| put | 1 PUT | 1 x | 1 x |
| put of a key that exists | 1 PUT, 1 HEAD, 1 DELETE | 2 x | 1 x |
| direct upload | 1 PUT by the browser, 1 COPY, 3 HEAD, 1 DELETE | 2 x | 2 x |
| put with two copies | 2 PUT | 2 x | 2 x |
| put, first request answered 503 SlowDown | 2 PUT | 1 x | 1 x |
| put, first answer lost | 1 PUT, 1 HEAD | 1 x | 1 x |

A direct upload still holds twice the room right after its completion: the ticket can write to the staging place until it expires, so that place is counted until it is finally deleted, at least 15 minutes after the expiry.

## Backup and restore

2000 objects in a store in memory, so only the catalog is measured: 4002 rows, a snapshot of 3.5 MiB. Backup 0.06 s, restore 0.09 s, `verify_restore` without a network 0.07 s.

## Size

The wheel is 289 KiB. Installed into an empty environment:

| Installation | Packages | All files, MiB | `bucketweave` alone, MiB |
|---|---|---|---|
| minimal | 8 | 24.9 | 0.87 |
| with all extras | 24 | 48.8 | 0.87 |

Most of the minimal installation is botocore.

## Regression budget

| What | Budget | Held by | Reason |
|---|---|---|---|
| SQL without extensions | exactly the counts in `tests/test_costs.py` | that test | An extension that is off must cost nothing, and counts are the same on every machine |
| Python allocations while 200 MiB are written and read | at most 16 MiB | a test in `tests/test_s3.py` | A body that is collected in memory would grow by its size |
| Packages of the minimal installation | 8 | by hand, with `bench/run.py size` | A new dependency is a decision |
| p50 of a call, minus that of the plain client | look into it when it grows by more than half on the same machine | by hand, with `bench/run.py speed` | Shared machines are too noisy for times to fail a build |
