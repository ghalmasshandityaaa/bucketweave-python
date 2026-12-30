# Reference

Every public name of the package `bucketweave`. The package is typed, and most names also have a docstring. The names of the calls in the other languages are in [portability](portability.md). `python scripts/docs.py` checks in CI that no public name is missing here. It parses the examples of this page and does not run them.

In the examples `client` is an open client.

- [Configuration](#configuration): [client](#client-options), [providers](#providers), [database](#database), [strategies and rules](#strategies-and-rules), [limits](#limits)
- [Every call](#every-call)
- [Objects](#objects), [links and direct upload](#links-and-direct-upload), [insight](#insight), [maintenance and life of a client](#maintenance-and-life-of-a-client), [asyncio](#asyncio)
- Extensions: [versions](#versions), [retention](#retention), [replicas](#replicas), [scrub](#scrub), [multipart](#multipart), [copy and move](#copy-and-move), [transforms](#transforms), [cache](#cache), [lifecycle](#lifecycle), [drain](#drain), [imports](#imports), [portability](#portability), [outbox](#outbox), [audit](#audit), [catalog](#catalog), [jobs](#jobs), [metrics](#metrics), [admin](#admin)
- [Functions without a client](#functions-without-a-client)
- [Callbacks](#callbacks): [authorizer](#authorizer), [content policy](#content-policy), [events](#events)
- [Errors](#errors)
- [Your own store](#your-own-store), [webhooks](#webhooks)

## Configuration

`Client(config)` takes a `ClientConfig`, a plain mapping. It checks everything, opens the database and prepares its tables. It contacts no provider. A missing, empty, unknown or malformed field is `INVALID_CONFIG`, and the error names the field and never its value. Environment variables and files are never read for it.

```python
from bucketweave import Client

client = Client(
    {
        "namespace": "app",
        "providers": [
            {
                "id": "local",
                "preset": "seaweedfs",
                "endpoint": "http://127.0.0.1:8333",
                "bucket": "files",
                "allow_insecure": True,
                "credentials": {"access_key_id": "...", "secret_access_key": "..."},
            },
        ],
    }
)
```

### Client options

| Field | Default | |
|---|---|---|
| `namespace` | required | Scope of all keys. Small letters, digits, `.`, `_` and `-`, at most 63 characters |
| `providers` | required | A list of [providers](#providers) |
| `database` | SQLite in `./.bucketweave/routes.sqlite3` | See [database](#database) |
| `strategy` | `priority` | See [strategies](#strategies-and-rules) |
| `pool` | `default` | Name of the place that `round-robin`, `weighted` and `adaptive` remember |
| `overwrite` | `pinned` | New content of an existing key stays at its provider. `relocate`: the strategy chooses again |
| `rules` | none | See [rules](#strategies-and-rules) |
| `copies`, `min_writes`, `allow_deferred` | 1, 1, `False` | See [replicas](#replicas) |
| `quota_mode` | `conservative` | `strict` uses only providers with a limit on bytes |
| `adopt_policy` | `False` | Accept other limits for a billing group than the recorded ones |
| `policy_revision` | a hash of the policy | Your own name for the policy, stored with every object |
| `migrations` | `auto` | `validate` only checks the tables. `manual` waits for `migrate()` |
| `retry` | `write_attempts` 3, `write_attempts_per_target` 2, `read_attempts` 3 | Of one operation, over all providers. 1 to 10 each |
| `timeouts` | `operation_ms` 300000, `attempt_idle_ms` 60000, `connect_ms` 10000 | A request without progress ends after `attempt_idle_ms` |
| `ticket_ttl`, `max_ttl` | 300, 604800 | Seconds that a signed URL is valid: by default, and at most |
| `transforms` | none | Encryption and compression, see [transforms](#transforms) |
| `cache` | off | See [cache](#cache) |
| `authorizer`, `content_policy`, `on_event` | none | See [callbacks](#callbacks) |
| `log_keys` | `False` | Put the raw key into events |
| `drivers` | none | See [your own store](#your-own-store) |
| `allow_ephemeral` | `False` | Needed for `{"path": ":memory:"}`, which forgets where the objects are |
| `clock`, `random` | those of the system | For tests: milliseconds since the epoch, and a number from 0 up to 1 |

### Providers

| `ProviderConfig` | Default | |
|---|---|---|
| `id` | required | Your stable name for this bucket. It is stored with every object: never give it to another bucket |
| `preset` | | Endpoint, limits and abilities of a known provider. See [the list](providers.md) |
| `driver` | `s3` through the preset | `azblob`, `gcs`, `fs`, or one of yours. Instead of `preset` |
| `endpoint`, `region`, `account_id`, `bucket` | from the preset, where it can know them | |
| `credentials` | | A `CredentialsConfig`, or a function that returns one. It is asked by one caller at a time, and its answer is used until 60 seconds before `expires_at`, or for 5 minutes |
| `managed_prefix` | `bw1` | Below it lies everything that the library writes |
| `path_style` | from the preset | Bucket in the path or in the host name |
| `mode` | `active` | `read-only` takes no writes and no deletions, `cordoned` no new objects, `disabled` is never contacted |
| `priority`, `weight` | position in the list, 1 | For the strategies. A lower `priority` comes first. `weight` is 1 to 100 |
| `billing_group` | the id | Providers that share an allowance have the same one |
| `domain` | the id | Providers that can fail together have the same one |
| `limits`, `external_usage` | from the preset, none | See [limits](#limits) |
| `max_object_bytes`, `max_put_bytes` | from the preset | Largest object, and largest single request |
| `capabilities` | from the preset | Overrides by name. See [what to test first](providers.md#what-to-test-before-you-override) |
| `labels` | none | For `rules` and for the option `labels` of a write |
| `costs` | none | `CostsConfig` in nano-USD: `storage_gb_month`, `per_put`, `per_copy`, `per_head`, `egress_gb`, and `horizon_months` |
| `allow_insecure` | `False` | Needed for `http:` endpoints |
| `tls` | the authorities of Python | `TlsConfig`: `ca_file` |

`CredentialsConfig`: `access_key_id`, `secret_access_key`, `session_token`, `expires_at`.

The drivers without a preset need an `endpoint` and `limits` of your own:

| `driver` | `endpoint` | `bucket` | `credentials` |
|---|---|---|---|
| `azblob` | `https://<account>.blob.core.windows.net` | container | account and account key, as `access_key_id` and `secret_access_key` |
| `gcs` | `https://storage.googleapis.com` | bucket | e-mail address and private key (PEM) of a service account, in the same fields |
| `fs` | `file:///srv/objects` | | none. A directory, on POSIX systems |

### Database

`DatabaseConfig` has one of `path`, `url` and `handle`.

| Value | |
|---|---|
| left out | SQLite in `./.bucketweave/routes.sqlite3` |
| `{"path": "/var/lib/app/routes.sqlite3"}` | SQLite. All processes must be on one machine |
| `{"url": "postgres://..."}` | also `postgresql://` and `mysql://`. Needs the extra `postgres` or `mysql` |
| `{"handle": pool}` | Your own connection, a `psycopg_pool.ConnectionPool`, or a function that returns a connection. It is never closed. `dialect` says which: `sqlite`, `postgres` or `mysql` |

The tables begin with `bucketweave_`. See [schema](schema.md).

### Strategies and rules

`strategy` is `priority`, `round-robin`, `weighted`, `spread`, `most-remaining`, `least-active`, `latency`, `cost`, `free-first`, `rendezvous`, `adaptive`, or a function `(request, candidates) -> ids` that returns provider ids in the order to try them.

A rule (`RuleConfig`) limits who may take an object: every rule whose `match` fits must be satisfied by its `require`.

| | Fields |
|---|---|
| `match` (`RuleMatch`) | `key_prefix`, `min_size`, `max_size`, `content_type`, `tags`, `operation` |
| `require` (`RuleRequire`) | `providers`, `labels` |

### Limits

A limit (`LimitConfig`) is `{"metric", "window", "max", "warn_percent"}`. Metrics: `bytes`, `objects`, `class_a` to `class_d`, `requests`, `ingress`, `egress`. Windows: `none`, `month`, `day`, `cycle:1` to `cycle:28`, `rolling:1` to `rolling:90`; `bytes` and `objects` only `none`. `external_usage` is what somebody else uses of the same allowance, by metric. What the library counts is an estimate: see [why the counters are not the invoice](providers.md#why-the-counters-are-not-the-invoice).

## Every call

Every call of a client and of its extensions takes these keyword arguments (`CallOptions`):

| | |
|---|---|
| `timeout_ms` | Deadline of the whole operation, retries included. For `get`: until the first byte |
| `principal` | Who asks. Handed to the authorizer; required when there is one |
| `attributes` | More for the authorizer |

Times are integers in milliseconds since the Unix epoch. Results are frozen dataclasses. Tickets, links, receipts, decisions, usage and events have `to_dict()`, the JSON form that all engines share ([schemas](schema)).

## Objects

`Client(config)` is thread-safe; make one and share it. It is a context manager.

| Call | Result | Options besides `CallOptions` |
|---|---|---|
| `put(key, body)` | `Receipt` | `size` (needed unless the body is `bytes`), and the write options |
| `get(key)` | `Download` | `start`, `end` (inclusive), `suffix`, `if_generation`, `if_revision`, `if_none_match_generation`, `hedge_after_ms` |
| `head(key)` | `ObjectInfo` | `if_generation`, `if_revision`, `if_none_match_generation`, `verify` (also ask the provider) |
| `exists(key)` | `bool` | |
| `list()` | `Page` | `prefix`, `delimiter`, `limit`, `cursor` |
| `delete(key)` | `DeleteReceipt` | `if_revision` |

The write options (`WriteOptions`) are `content_type`, `metadata`, `tags`, `sha256` (lowercase hex; the write fails with `INTEGRITY` when the stored bytes have another one), `if_absent`, `if_revision`, `idempotency_token`, `providers` (only these may take the object) and `labels`.

A body is `bytes`, `bytearray` or `memoryview`, a binary file, an iterable of `bytes`, or a function that returns one of the last two. Only `bytes` and a function can be sent again after a failure; else it is `REPLAY_REQUIRED`.

```python
receipt = client.put("invoices/7.pdf", pdf, content_type="application/pdf", tags={"kind": "invoice"})

with client.get("invoices/7.pdf", start=0, end=99) as download:
    first = download.read()

page = client.list(prefix="invoices/", limit=100)
client.delete("invoices/7.pdf", if_revision=receipt.revision)
```

| Result | Fields |
|---|---|
| `Receipt` | `key`, `generation`, `revision`, `provider_id`, `size`, `stored_size`, `content_type`, `operation_id`, `sha256`, `etag`, `copies`, `deferred`, `replayed`. `stored()` is its stored form |
| `ObjectInfo` | `key`, `generation`, `revision`, `provider_id`, `size`, `content_type`, `metadata`, `tags`, `created_at`, `updated_at`, `sha256`, `etag` |
| `Page` | `objects`, `prefixes`, `cursor` |
| `DeleteReceipt` | `key`, `deleted`, `revision`, `physical`, `operation_id` |

`Download` has `info` (`ObjectInfo`), `start`, `length`, and:

| | |
|---|---|
| `read(size=-1)` | Up to `size` bytes, all that is left for -1, `b""` at the end. After a whole read the length and SHA-256 were compared, else `INTEGRITY` |
| `close()` | Give the connection back |
| `cancel()` | From another thread: stop at the next chunk |

It can also be iterated and used in a `with` block.

## Links and direct upload

| Call | Result | Options besides `CallOptions` |
|---|---|---|
| `presign_get(key)` | `DownloadTicket` | `expires_in` (seconds), `response_content_disposition`, `response_content_type`, `if_generation`, `if_revision` |
| `presign_put(key, size=n)` | `UploadTicket` | the write options, `expires_in`, `caller_scope` |
| `complete_upload(upload_id)` | `Receipt` | `caller_scope` |
| `abort_upload(upload_id)` | `TransferStatus` | `caller_scope` |
| `transfer_status(operation_id)` | `TransferStatus` | `caller_scope` |

`caller_scope` (`ScopeOptions`) binds a ticket to a caller: only calls with the same text find it. A ticket is a credential until it expires. There is no POST policy form: the upload is one signed `PUT` ([why](adr/0003-direct-upload.md)).

```python
ticket = client.presign_put("avatars/7", size=size, content_type="image/png", caller_scope="user:7")
response = ticket.to_dict()  # the browser sends the file to response["url"] with response["headers"]
client.complete_upload(ticket.upload_id, caller_scope="user:7")
url = client.presign_get("avatars/7", expires_in=300).url
```

| Result | Fields |
|---|---|
| `DownloadTicket` | `url`, `expires_at`, `generation`, `method`, `headers` |
| `UploadTicket` | `upload_id`, `url`, `headers`, `signed_constraints` (`content_length`), `expires_at`, `max_bytes`, `method` |
| `TransferStatus` | `operation_id`, `kind`, `key`, `state`, `attempt`, `generation`, `provider_id`, `created_at`, `updated_at`, `expires_at`, `last_error`, `receipt` |

## Insight

| Call | Result | Options besides `CallOptions` |
|---|---|---|
| `explain_write(key, size=n)` | `WriteDecision` | `direct`, `content_type`, `tags`, `providers`, `labels` |
| `explain_read(key)` | `ReadDecision` | |
| `locate(key)` | `Location` | |
| `usage()` | `Usage` | |
| `health()` | a sequence of `ProviderHealth` | `probe` (ask every provider) |
| `inspect()` | `Inspection` | |

| Result | Fields |
|---|---|
| `WriteDecision` | `operation`, `policy`, `policy_revision`, `scope`, `required_copies`, `selected`, `candidates`, `deferred`, `reservation_created`. Nothing is reserved by it |
| `Candidate` | `id`, `eligible`, `reason`, `available_bytes` |
| `ReadDecision` | `key`, `generation`, `revision`, `provider_id`, `readable`, `reason` |
| `Location` | `provider_id`, `generation`, `revision`, `state` |
| `Usage` | `groups`, `logical_bytes`, `live_objects`, `pending_cleanup_bytes`, `policy_revision`, `measured_at`, `confidence`, `scope`, `oldest_pending_at` |
| `UsageGroup` | `billing_group`, `metric`, `window`, `committed`, `reserved`, `external`, `max`, `available` |
| `ProviderHealth` | `id`, `mode`, `read`, `write`, `delete`, `throttled_until`, `suspended_until`, `reachable` |
| `Inspection` | `contract_version`, `schema_version`, `catalog_version`, `dialect`, `migrations`, `features`, `policy_revision`, `clock_offset_ms`, `pool`, `warnings` |

## Maintenance and life of a client

| Call | Result | |
|---|---|---|
| `run_maintenance()` | `MaintenanceReport` | Finishes what a crash left, deletes bytes that are due, ends old tickets, runs due jobs. Call it from a scheduler: nothing runs by itself |
| `cleanup()` | `MaintenanceReport` | Only the deletions that are due |
| `reload(config)` | | Replaces the configuration. On an error the old one stays |
| `migrate(*features)` | | Creates the tables of the core and of the named extensions |
| `effective_config()` | `dict` | The configuration with defaults, without secrets |
| `close()` | | After it every call is `CLOSED`. A connection of yours stays open |

`run_maintenance` and `cleanup` take `CleanupOptions`: `max_ms`, `max_items`, `max_bytes`, `concurrency`, `dry_run`. `MaintenanceReport`: `examined`, `completed`, `failed`, `remaining`, `bytes_freed`, `due_later`, `truncated`, `next_due_at`.

```python
report = client.run_maintenance(max_ms=10_000)
```

## asyncio

`AsyncClient(config, max_threads=32)` has the same calls and the same extensions, to be awaited. It opens with the first call or with `async with`, and `aclose()` closes it. It has no `effective_config`: use the function. A body may also be an async iterable.

`get` gives an `AsyncDownload` with `info`, `start`, `length`, `read(size=-1)` and `aclose()`; it can be iterated with `async for`. A cancelled read closes the download.

```python
from bucketweave import AsyncClient


async def main(config):
    async with AsyncClient(config) as files:
        await files.put("a.txt", b"hello")
        async for chunk in await files.get("a.txt"):
            print(chunk)
```

## Versions

`client.versions`: old generations of an object stay when it is replaced or deleted.

| Call | Result |
|---|---|
| `versions.enable()`, `versions.suspend()` | |
| `versions.list(key, limit=100, before_revision=None)` | list of `VersionInfo`, newest first |
| `versions.head(key, generation)` | `ObjectInfo` |
| `versions.get(key, generation, start=None, end=None, suffix=None)` | `Download` |
| `versions.restore(key, generation, idempotency_token=None)` | `Receipt`: a new generation with the old content |
| `versions.delete(key, generation)` | `DeleteReceipt`. Permanent; action `permanent-delete` |
| `versions.purge(older_than_ms=n, keep_last=0, prefix="", max_items=100, cursor=None)` | `PurgeReport` |

`VersionInfo`: `key`, `generation`, `revision`, `kind`, `current`, `size`, `content_type`, `metadata`, `tags`, `created_at`, `sha256`, `noncurrent_at`, `retention_mode`, `retain_until`, `legal_hold`. `PurgeReport`: `examined`, `removed`, `protected`, `bytes_released`, `cursor`.

```python
client.versions.enable()
client.put("contract", b"first")
client.put("contract", b"second")
oldest = client.versions.list("contract")[-1]
client.versions.restore("contract", oldest.generation)
```

## Retention

`client.retention`: what is retained cannot be deleted by any path. Needs `versions`.

| Call | Result |
|---|---|
| `retention.set(key, generation, mode=m, until=ms, provider_enforced=False)` | `VersionInfo`. `mode` is `governance` or `compliance` |
| `retention.set_legal_hold(key, generation, on)` | `VersionInfo` |

Compliance cannot be shortened. Shortening governance needs the action `bypass-retention`. Retention is kept by the library unless `provider_enforced=True`, which needs the capability `objectLock`.

```python
version = client.versions.list("contract")[0]
client.retention.set_legal_hold("contract", version.generation, True)
```

## Replicas

`client.replicas`: with `copies` above 1 a write goes to that many providers of different `domain`. `min_writes` copies must succeed; the others may be made later only with `allow_deferred`.

| Call | Result |
|---|---|
| `replicas.list(key)` | sequence of `CopyInfo`, in read order |
| `replicas.replicate(key, copies=None)` | sequence of `CopyInfo` |
| `replicas.trim(key, copies=None, include_quarantined=False)` | sequence of `CopyInfo`. Never the last healthy copy |
| `replicas.repair(max_items=100)` | sequence of `JobInfo`: works on the stored repair jobs |
| `replicas.backfill(copies=None, prefix="")` | `JobInfo`: further copies for objects written before |

`CopyInfo`: `provider_id`, `state`, `stored_size`, `etag`, `verified_at`, `last_error`.

```python
for copy in client.replicas.replicate("report", copies=2):
    print(copy.provider_id, copy.state)
```

## Scrub

`client.scrub`: reads stored bytes and compares their SHA-256.

| Call | Result |
|---|---|
| `scrub.verify(key)` | sequence of `CopyCheck`: `provider_id`, `outcome`, `code` |
| `scrub.run(prefix="", max_items=100, max_bytes=None, cursor=None)` | `ScrubReport` |
| `scrub.sample(count=10)` | `ScrubReport` |
| `scrub.start(prefix="")` | `JobInfo` |

`ScrubReport`: `examined`, `ok`, `quarantined`, `missing`, `failed`, `skipped`, `bytes`, `cursor`.

```python
report = client.scrub.run(max_items=100)
```

## Multipart

`client.multipart`: large objects in parts, also from a browser and across restarts. S3 stores only.

| Call | Result |
|---|---|
| `multipart.begin(key, size=n)` | `MultipartSession` |
| `multipart.upload_part(upload_id, part_number, body)` | `PartInfo` |
| `multipart.sign_part(upload_id, part_number, size=None, sha256=None, expires_in=None)` | `PartTicket` |
| `multipart.copy_part(upload_id, part_number, source, start=None, end=None, if_generation=None)` | `PartInfo` |
| `multipart.list_parts(upload_id)` | list of `PartInfo` |
| `multipart.resume(upload_id)` | `(MultipartSession, parts)` |
| `multipart.complete(upload_id)` | `Receipt` |
| `multipart.abort(upload_id)` | `TransferStatus` |

The options of `begin` (`MultipartOptions`) are `part_size` (5 MiB to 5 GiB), `content_type`, `sha256` (of the whole object), `metadata`, `tags`, `if_absent`, `if_revision`, `idempotency_token`, `providers`, `labels`, `expires_in` and `caller_scope`. All take `caller_scope`.

`MultipartSession`: `upload_id`, `key`, `size`, `part_size`, `part_count`, `expires_at`. `PartInfo`: `part_number`, `size`, `uploaded`, `etag`, `sha256`. `PartTicket`: `number`, `url`, `headers`, `signed_constraints`, `expires_at`, `method`.

```python
session = client.multipart.begin("video.mp4", size=len(video), part_size=8 * 1024 * 1024)
for number in range(1, session.part_count + 1):
    start = (number - 1) * session.part_size
    client.multipart.upload_part(session.upload_id, number, video[start : start + session.part_size])
client.multipart.complete(session.upload_id)
```

## Copy and move

`client.copies`. A move is a copy, a check and a delete; a prefix move is not atomic.

| Call | Result |
|---|---|
| `copies.copy(source, destination)` | `Receipt` |
| `copies.move(source, destination)` | `MoveReceipt` |
| `copies.move_prefix(source, destination, allow_transfer=False, max_items=100)` | `(JobInfo, list of KeyResult)` |

Options of `copy` and `move` (`CopyOptions`): `if_source_generation`, `metadata`, `tags`, `content_type` (they replace those of the source), `allow_transfer` (else only a copy that the provider makes itself), `if_absent`, `if_revision` (of the destination), `idempotency_token`, `providers`, `labels`.

`MoveReceipt`: the fields of a `Receipt` and `source`, the `DeleteReceipt` of the source. `KeyResult`: `key`, `target_key`, `outcome`, `code`.

```python
client.copies.copy("report", "report-2027")
client.copies.move("draft", "final", allow_transfer=True)
```

## Transforms

Set `transforms` in the configuration (`TransformsConfig`): `keys`, `codec` (`none` or `zstd`), `chunk_bytes`, `spool_dir`, `max_spool_bytes`. Every new object is then encrypted. The extra `transforms` installs what is needed.

The extension is `client.transforms`. `LocalKeys(keys, current=kid)` holds 32-byte keys; `wrap(dek, aad)` and `unwrap(kid, wdek, aad)` are its interface, and your own object with these two methods, for example in front of a KMS, serves as well. Encrypted objects have no signed links and no direct or multipart upload.

| Call | Result |
|---|---|
| `transforms.rewrap(from_kid=None, prefix="", max_items=100, cursor=None)` | `RewrapReport`: `examined`, `rewrapped`, `failed`, `cursor`. No object is rewritten |

```python
from bucketweave import LocalKeys

config["transforms"] = {"keys": LocalKeys({"2027": key}, current="2027")}
```

## Cache

`cache` in the configuration (`CacheConfig`): `max_bytes` and `max_object_bytes` (an eighth by default). Content is kept in the memory of one process, and every read is authorized again.

| Call | |
|---|---|
| `cache.stats()` | entries, bytes, maximum, hits and misses |
| `cache.clear()` | |

```python
print(client.cache.stats().to_dict())
```

## Lifecycle

`client.lifecycle`: delete by age, size, tags, prefix and number of versions. `plan` changes nothing. There is no rule by last access, because reads are not recorded, and no transition to an archive class.

| Call | Result |
|---|---|
| `lifecycle.plan(rules, cursor=None, max_actions=1000)` | `LifecyclePlan` |
| `lifecycle.apply(plan, max_items=1000, max_bytes=None)` | list of `LifecycleResult` |
| `lifecycle.start(name, rules)` | `JobInfo` |

`LifecycleRule(id, prefix=None, tags={}, older_than_ms=None, min_size=None, max_size=None, noncurrent=None)`; `document()` is its stored form. `Noncurrent(keep_last=None, older_than_ms=None)` makes the rule about old versions. `LifecyclePlan`: `rules`, `actions`, `examined`, `planned_at`, `cursor`. `LifecycleAction`: `rule`, `kind`, `key`, `generation`, `revision`, `size`, `protected`. `LifecycleResult`: `action`, `outcome`, `code`.

```python
from bucketweave import LifecycleRule

rules = [LifecycleRule("old-logs", prefix="logs/", older_than_ms=30 * 86_400_000)]
client.lifecycle.apply(client.lifecycle.plan(rules))
```

## Drain

`client.drain`: move everything away from a provider, then detach it. Set it to `read-only` or `cordoned` first.

| Call | Result |
|---|---|
| `drain.plan(provider_id, destinations=None)` | `DrainPlan`: `state`, `estimated_cost` |
| `drain.step(provider_id, destinations=None, max_items=100, max_bytes=None, link_grace_ms=604800000)` | `JobInfo` |
| `drain.pause(provider_id)`, `drain.resume(provider_id)` | `JobInfo` |
| `drain.verify(provider_id)` | `DrainState` |
| `drain.detach(provider_id)` | Only when nothing is left |

`DrainState`: `provider_id`, `routes`, `versions`, `replicas`, `transfers`, `cleanups`, `bytes`, `cleanup_bytes`, `blocked`, and the properties `objects` and `empty`.

```python
while client.drain.step("old").state != "done":
    client.run_maintenance()
```

## Imports

`client.imports`: objects that are in a bucket already.

| Call | Result |
|---|---|
| `imports.scan(provider_id, prefix="", cursor=None, limit=1000)` | `UpstreamPage`: `items` (`UpstreamObject`: `key`, `size`, `etag`, `kind`) and `cursor` |
| `imports.adopt(provider_id, keys, ownership="external")` | list of `KeyResult`. Records them without a copy; external ones are never erased |
| `imports.import_copy(provider_id, keys)` | list of `KeyResult`. Copies them into managed keys |
| `imports.start(provider_id, prefix="", mode="adopt", ownership="external")` | `JobInfo` |

`keys` is a list of physical keys, or a mapping from physical key to logical key.

```python
page = client.imports.scan("legacy", prefix="uploads/")
client.imports.adopt("legacy", [item.key for item in page.items])
```

## Portability

`client.portability`.

| Call | Result |
|---|---|
| `portability.export_objects(sink, prefix="", after=None, max_objects=None)` | `ExportReport`: `objects`, `bytes`, `last_key`, `finished` |
| `portability.import_objects(items)` | `ImportReport`: `imported`, `unchanged`, `failed`. A key that exists is never overwritten |
| `portability.sync_one_way(source, name=n, conflict="skip", max_objects=1000, max_bytes=None, source_call=None)` | `JobInfo`. Call it until `done`. Deletions are not carried over |

A sink is a function `(entry, stream)`. `ExportedObject`: `key`, `generation`, `revision`, `size`, `content_type`, `metadata`, `tags`, `created_at`, `sha256`, and `line`, its manifest line. `ExportFolder(path)` is a sink and, iterated, the items of an import.

```python
from bucketweave import ExportFolder

folder = ExportFolder("export")
client.portability.export_objects(folder, prefix="invoices/")
other.portability.import_objects(folder)
```

## Outbox

`client.outbox`: every change as an event, delivered at least once and in order for each key. Turn it on before the changes that matter.

| Call | Result |
|---|---|
| `outbox.enable()` | |
| `outbox.claim(limit=100, lease_ms=60000)` | list of `OutboxEvent` |
| `outbox.ack(event_id, fence)` | |
| `outbox.reschedule(event_id, fence, delay_ms=ms, code=c)` | |
| `outbox.dead_letters(limit=100)` | list of `OutboxEvent` |
| `outbox.replay(since_ms=ms, types=None)` | how many are pending again |

`OutboxEvent`: `id`, `type`, `key`, `sequence`, `payload`, `body` (the JSON to send), `attempt`, `fence`, `lease_until`, `created_at`, `last_error`.

```python
client.outbox.enable()
for event in client.outbox.claim():
    publish(event.id, event.body)
    client.outbox.ack(event.id, event.fence)
```

## Audit

`client.audit`: who changed what, in a chain of hashes. The actor is `attributes["actor"]`; the principal is never stored.

| Call | Result |
|---|---|
| `audit.enable()` | |
| `audit.list(key=None, after=0, limit=100)` | list of `AuditEntry` |
| `audit.verify_chain()` | `AuditReport`: `valid`, `rows`, `head`, `first_bad_seq` |

`AuditEntry`: `seq`, `occurred_at`, `action`, `outcome`, `details`, `prev_hash`, `hash`, `actor`, `key`, `generation`, `revision`, `provider_id`, `operation_id`, `code`.

```python
client.audit.enable()
assert client.audit.verify_chain().valid
```

## Catalog

`client.catalog`: backup, restore, reading without the database, moving to another one. All need the action `admin`. See [recovery](recovery.md).

| Call | Result |
|---|---|
| `catalog.backup(sink, keys=None, whole_database=False)` | `BackupReport`: `namespace`, `created_at`, `rows`, `tables`, `size`, `sha256`, `encrypted` |
| `catalog.restore(source, keys=None, accept_loss=False)` | `RestoreReport`: `namespace`, `created_at`, `rows`, `tables`, `deletions_paused` |
| `catalog.verify_restore(accept_loss=False, max_items=1000, cursor=None)` | `VerifyReport`: `recoverable`, `missing`, `unreachable`, `mismatched`, `problems`, `deletions_resumed`, `cursor` |
| `catalog.transfer_database(to, wait_ms=360000)` | `TransferReport`: `rows`, `tables`, `resumed`. Writes pause meanwhile |
| `catalog.rollback_transfer(to, wait_ms=360000)` | `TransferReport`, or `None` |

`RestoreProblem`: `namespace`, `key`, `generation`, `provider_id`, `problem`. `to` is a `database` value of the configuration.

```python
from bucketweave import LocalKeys, open_recovery

keys = LocalKeys({"2027": backup_key}, current="2027")
client.catalog.backup("catalog.snapshot", keys=keys)
with open_recovery(config, "catalog.snapshot", keys=keys) as reader:
    reader.get("report").read()
```

`open_recovery(config, source, keys=None, max_age_ms=None)` gives a `RecoveryReader` with `get(key)`, `head(key)`, `list()`, `close()` and `created_at`. What was written after the snapshot is not found.

## Jobs

`client.jobs`: long work in steps, with leases, pauses and retries. `run_maintenance` runs due ones.

| Call | Result |
|---|---|
| `jobs.list(kind=None, state=None, limit=100)` | list of `JobInfo`, newest first |
| `jobs.get(job_id)`, `jobs.cancel(job_id)`, `jobs.pause(job_id)`, `jobs.resume(job_id)`, `jobs.retry(job_id)` | `JobInfo` |
| `jobs.run(job_id, max_items=100, max_bytes=None)` | `JobInfo` |

`JobInfo`: `id`, `kind`, `state`, `params`, `done`, `failed`, `skipped`, `bytes`, `attempt`, `next_at`, `created_at`, `updated_at`, `position`, `last_error`, `key`, `generation`, `provider_id`.

```python
for job in client.jobs.list(state="failed"):
    client.jobs.retry(job.id)
```

## Metrics

`client.metrics`: request counts and durations of one process, in fixed buckets.

| Call | Result |
|---|---|
| `metrics.start()`, `metrics.stop()` | |
| `metrics.snapshot(window_ms=300000)` | list of `RequestMetrics` |

`RequestMetrics`: `provider_id`, `operation`, `count`, `failed`, `outcomes`, `p50_ms`, `p95_ms`, `p99_ms` (upper ends of buckets), `bounds_ms`, `buckets`.

```python
client.metrics.start()
for row in client.metrics.snapshot():
    print(row.provider_id, row.operation, row.p95_ms)
```

## Admin

`client.admin`: changes to a bucket itself. Every call needs the action `admin`. The library never creates a bucket unless you call `create_bucket`.

| Call | Result |
|---|---|
| `admin.inspect_bucket(provider_id)` | `BucketState`: `exists`, `versioning`, `cors`, `staging_expiry_days` |
| `admin.create_bucket(provider_id)`, `admin.delete_empty_bucket(provider_id)` | |
| `admin.set_cors(provider_id, rules)` | `rules` are `CorsRule`: `origins`, `methods`, `headers`, `max_age_seconds` |
| `admin.set_versioning(provider_id, enabled)` | |
| `admin.expire_staging(provider_id, days)` | Let the store delete old staging objects |

```python
from bucketweave import CorsRule

client.admin.set_cors("r2", [CorsRule(("https://app.example",), ("PUT",), ("content-type",), 600)])
```

## Functions without a client

| Function | Result |
|---|---|
| `validate_config(config)` | Raises `INVALID_CONFIG`, else nothing. It opens nothing |
| `effective_config(config)` | `dict` with defaults, without secrets |
| `diff_config(before, after)` | list of `ConfigChange`: `path`, `before`, `after`; a new secret without its value |

```python
from bucketweave import diff_config, validate_config

validate_config(config)
for change in diff_config(old, config):
    print(change.path)
```

## Callbacks

### Authorizer

`authorizer(request) -> bool` is asked before anything happens. Only `True` allows; raising denies. `AuthRequest`: `principal`, `action`, `namespace`, `key`, `prefix`, `generation`, `target_key`, `attributes`.

Actions: `read`, `write`, `delete`, `list`, `presign-read`, `presign-write`, `complete`, `abort`, `maintain`, `admin`, `audit`, `export`, `permanent-delete`, `bypass-retention`. Calls about many keys ask once with a `prefix`, and a yes covers everything below it ([security](security.md#calls-about-many-keys)).

```python
config["authorizer"] = lambda request: may(request.principal, request.action, request.key, request.prefix)
```

### Content policy

`content_policy(candidate) -> bool` sees uploaded bytes before anybody can read them. `ContentCandidate`: `namespace`, `key`, `generation`, `size`, `content_type`, `sha256`, `open()` for the bytes. `False` is `CONTENT_REJECTED`; an error, or no answer within the deadline, is `CONTENT_CHECK_FAILED`. Set the same one in every process: see [content checks](security.md#content-checks-in-every-process).

```python
config["content_policy"] = lambda candidate: candidate.content_type == "image/png"
```

### Events

`on_event(event)` is called after the outcome of an operation is decided. What it raises is ignored. `Event`: `id`, `type`, `at`, `namespace`, `outcome`, `operation_id`, `key_hash`, `key` (only with `log_keys`), `generation`, `revision`, `provider_id`, `duration_ms`, `bytes`, `code`, `v`. The types are in the [event schema](schema/event.schema.json). There are no levels and no queue: the call is made at once.

```python
config["on_event"] = lambda event: log.info("%s %s", event.type, event.outcome)
```

## Errors

Every failure is a `BucketWeaveError`. It has `code`, `message`, `detail`, `retryable`, `uncertain`, `cause`, `retry_after_ms`, `operation_id`, `provider_id`, `reasons` (why each provider cannot take a write), `bytes_delivered` (with `PARTIAL_READ`), `to_dict()`, and `native_error()`, the exception of the SDK or driver, which can hold signed URLs and connection strings.

| Code | |
|---|---|
| `ACCESS_DENIED` | The authorizer said no |
| `CATALOG_UNAVAILABLE`, `SCHEMA` | The database cannot be used, or its tables are of another version |
| `CLOSED` | The client is closed |
| `CONFIG_CONFLICT`, `INVALID_CONFIG`, `POLICY_CONFLICT` | The configuration is wrong, or contradicts what the database records |
| `CONFLICT`, `IDEMPOTENCY_MISMATCH`, `IN_PROGRESS` | A condition did not hold, the token belongs to other arguments, or the work runs elsewhere |
| `CONTENT_CHECK_FAILED`, `CONTENT_REJECTED` | The content policy |
| `EXPIRED`, `NOT_UPLOADED` | The ticket or session is over, or nothing arrived |
| `INTEGRITY` | The bytes are not the recorded ones |
| `INVALID_ARGUMENT`, `INVALID_CURSOR`, `INVALID_RANGE`, `LENGTH_REQUIRED` | The call is wrong |
| `KEY_UNAVAILABLE` | A key of `transforms` is missing |
| `NOT_FOUND`, `NOT_MODIFIED` | |
| `NO_ELIGIBLE_PROVIDER` | No provider may take the write; see `reasons` |
| `PARTIAL_READ` | A download broke and could not go on |
| `PROVIDER_AUTH`, `PROVIDER_QUOTA`, `PROVIDER_REJECTED`, `PROVIDER_UNAVAILABLE`, `THROTTLED`, `ROUTE_UNAVAILABLE` | What the provider of the object answered |
| `REPLAY_REQUIRED` | The body was read once and cannot be sent again |
| `RETENTION` | The object is retained |
| `TIMEOUT`, `UNCERTAIN` | The deadline passed, or nobody can tell whether it happened |
| `UNSUPPORTED` | This provider or configuration cannot do it |

```python
from bucketweave import BucketWeaveError

try:
    client.put("report", data, idempotency_token="report-2027-01")
except BucketWeaveError as error:
    if error.uncertain or error.retryable:
        client.put("report", data, idempotency_token="report-2027-01")
    else:
        raise
```

## Your own store

`Driver(open, capabilities)` in `drivers` adds a backend. `open(provider, timeouts)` returns an object with the methods of the protocols in `bucketweave.ports`: `Writer`, `Reader`, `Deleter`, `Copier`, `Signer`, `Inspector`, `Admin`, `Multipart` and `Locker`. A method that is missing is a missing capability. A backend reads bodies as a `Source` (`read(size)`) and returns a `Stream` (`read(size)` and `close()`).

```python
from bucketweave import Driver

config["drivers"] = {"mine": Driver(MyBackend, {"put": True, "get": True, "head": True, "delete": True})}
```

## Webhooks

`bucketweave.webhook` has `sign(secret, body, now)`, which gives the header, and `verify(secret, body, header, now, tolerance_ms=300000)`, which is `True` for a fresh, unchanged body. `now` is in milliseconds. See [webhooks](security.md#webhooks).

```python
from bucketweave import webhook

header = webhook.sign(secret, body, now_ms)
assert webhook.verify(secret, body, header, now_ms)
```
