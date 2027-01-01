# bucketweave

[Website](https://ghalmasshandityaaa.github.io/bucketweave/) · [Python guide](https://ghalmasshandityaaa.github.io/bucketweave/docs/languages/python/) · [API reference](https://ghalmasshandityaaa.github.io/bucketweave/docs/reference/python/)

Store objects in several clouds and read them back by one stable key. The library picks a provider that has room, remembers in SQL where every object is, and never makes a half-written object visible.

- **It is a library.** No server, no background thread, no Redis. SQLite is the default catalog; Postgres and MySQL work too.
- **Limits hold** across threads, processes, restarts and crashes. Room is reserved before the first byte is sent.
- **Nothing is lost silently.** When an answer is lost, the library looks at what arrived. If it cannot find out, it says so, and the call can be repeated with the same token.

> Tested against SeaweedFS, RustFS, MinIO, Azurite and fake-gcs-server on a local machine, not yet against the live service of any provider. The limits in the presets come from published free allowances, and what the library counts is an estimate: the provider's invoice decides.

## Install

Needs Python 3.11 or newer. It is not on PyPI yet. From GitHub:

```sh
pip install "bucketweave @ git+https://github.com/ghalmasshandityaaa/bucketweave-python"
```

For more than SQLite and S3, put the extras behind the name: `"bucketweave[postgres] @ git+..."`. They are `postgres`, `mysql`, `azure`, `gcs` and `transforms` (encryption). Or build a wheel and install that: see [release](docs/release.md#install). `pip install bucketweave` works only after a first release.

## Use

Your application has its own names for its settings. Map them once:

```python
from bucketweave import Client

client = Client(
    {
        "namespace": "app",
        "providers": [
            {
                "id": "r2",
                "preset": "r2-standard",
                "account_id": settings.cloudflare_account,
                "bucket": settings.r2_bucket,
                "credentials": {"access_key_id": settings.r2_key, "secret_access_key": settings.r2_secret},
            },
            {
                "id": "b2",
                "preset": "b2-payg",
                "region": "eu-central-003",
                "bucket": settings.b2_bucket,
                "credentials": {"access_key_id": settings.b2_key, "secret_access_key": settings.b2_secret},
            },
        ],
    }
)
```

```python
client.put("invoices/42.pdf", pdf, content_type="application/pdf")
client.head("invoices/42.pdf").size
client.get("invoices/42.pdf").read()
client.presign_get("invoices/42.pdf", expires_in=300).url
client.delete("invoices/42.pdf")
```

Make one `Client` and share it between threads. The library never reads environment variables or AWS profiles. A wrong field is an error at once and names the field, never its value.

### Direct upload

A browser can upload to the provider without your credentials and without its bytes passing through your server. There are three steps, and each trusts only what it can check:

```python
# 1. Your server decides who may upload what. The ticket is good for one key, one size and one type.
ticket = client.presign_put("avatars/7", size=file_size, content_type="image/png", caller_scope="user:7")
response = ticket.to_dict()

# 2. The browser sends the file to response["url"] with response["headers"]:
#      fetch(ticket.url, {method: "PUT", headers: ticket.headers, body: file})
#    It can do that again until the ticket expires, so nothing it uploaded is visible yet.

# 3. Your server asks for the result. The library compares the size and type, copies exactly those bytes to a key
#    that no ticket can write, and publishes them. Whatever the browser says about its upload is not used.
client.complete_upload(ticket.upload_id, caller_scope="user:7")
```

Check the size that the browser sends before you give it a ticket, or set `max_object_bytes` or a limit on `bytes`. An open ticket reserves its size twice until it expires, so where nothing bounds it, a few huge ones can use up what a billing group can count, and nobody can write to that group meanwhile.

The type is what the browser declared, not what is in the file. To look into the bytes before anyone can read them, set a `content_policy`. Set the same one in every process that completes uploads or runs maintenance: a client without it leaves such an upload for one that has it, and fails with `CONTENT_CHECK_FAILED`. The policy runs in a thread of its own, and when the deadline of the operation passes, the upload counts as not checked. The bucket's CORS rules have to allow `PUT` from your site and the headers of the ticket.

### asyncio

```python
from bucketweave import AsyncClient


async def main(config):
    async with AsyncClient(config) as client:
        await client.put("a.txt", b"hello")
        async for chunk in await client.get("a.txt"):
            print(chunk)
```

The calls run in threads of the client, 32 at most. Bodies may be async iterables.

**Cancelling** frees the task at once and does not block the event loop. The thread stops before its next request or at the next chunk of the body; what it cannot stop, it finishes. So a write that is cancelled before the provider accepted it is not published, and one that is cancelled after that is. `head`, or the same call with its `idempotency_token`, tells which one it was. No lock and no reservation is left behind.

## What a body can be

| `body` | Can be sent again after a failure |
|---|---|
| `bytes` | yes |
| a function that returns a stream or an iterable of `bytes` | yes, it is called again |
| a binary file or an iterable of `bytes` | no: a failure after the first byte is `REPLAY_REQUIRED` |

Everything but `bytes` needs `size`, which is at most 2^50 bytes. A body is never held in memory as a whole. If it is shorter or longer than `size`, nothing is stored. A function has to give the same bytes every time it is called.

## Errors

Every failure is a `BucketWeaveError` with a `code`, and `retryable` and `uncertain` say what to do:

```python
from bucketweave import BucketWeaveError

try:
    client.put("report", data, idempotency_token="report-2027-01")
except BucketWeaveError as error:
    if error.uncertain or error.retryable:
        client.put("report", data, idempotency_token="report-2027-01")  # stored once, however often it is sent
    else:
        raise
```

`NO_ELIGIBLE_PROVIDER` has the reason for each provider in `error.reasons`, and `client.explain_write(key, size=...)` tells it beforehand. The exception of the SDK or the database driver can hold signed URLs and connection strings. It is therefore not in the message or the traceback, only behind `error.native_error()`. The debug log of `botocore` is not covered by this: do not turn it on in production.

## Choosing a provider

`strategy` is one of `priority` (the order of the list, default), `round-robin`, `weighted`, `spread`, `most-remaining`, `least-active`, `latency`, `cost`, `free-first`, `rendezvous` and `adaptive`, or a function. A replaced object stays with its provider unless `overwrite` is `"relocate"`.

| Field of a provider | Default | |
|---|---|---|
| `preset` | | `r2-standard`, `b2-payg`, `oci-always-free`, `oci-free-allowance`, `gcs-us-free`, `supabase-free`, `aws-s3`, `wasabi`, `do-spaces`, `hetzner`, `scaleway`, `idrive-e2`, `ceph-rgw`, `s3-compatible`, or `seaweedfs`, `rustfs`, `minio` for local tests |
| `limits` | of the preset | A list of `{"metric", "window", "max", "warn_percent"}`. Metrics: `bytes`, `objects`, `class_a` to `class_d`, `requests`, `ingress`, `egress`. Windows: `none`, `day`, `month`, `cycle:15`, `rolling:30` |
| `billing_group` | the id | Providers that share one allowance |
| `mode` | `active` | `read-only`: is read and nothing else. `cordoned`: is read and deleted from. `disabled` |
| `capabilities` | of the preset | What nobody has verified counts as missing. Say `{"copyIfMatch": True}` if you know better. `gcs-us-free` has no `presignPut`, so it gives no tickets for uploads or for parts |
| `credentials` | | A mapping, or a function that returns one, with `expires_at` in milliseconds if they expire |

`validate_config`, `effective_config` and `diff_config` check, show and compare configurations without a client. `client.reload(config)` replaces the configuration while it runs.

## The catalog

| `database` | |
|---|---|
| left out | SQLite in `./.bucketweave/routes.sqlite3` |
| `{"path": "/var/lib/app/routes.sqlite3"}` | SQLite. All processes must be on one machine. A network file system is refused, where Linux tells it; elsewhere it is not checked. On `tmpfs` or in a container layer `client.inspect().warnings` has `EPHEMERAL_STORAGE` |
| `{"url": "postgres://..."}` | also `mysql://` |
| `{"handle": pool}` | Your own connection, `psycopg_pool.ConnectionPool`, or a function that returns a connection, with `"dialect"` if it is a function. It is never closed. A `sqlite3` connection that several threads use needs `check_same_thread=False` |

The tables begin with `bucketweave_` and are created on first use; `"migrations": "validate"` or `"manual"` changes that. **Back this database up.** Without it the objects are still there, but nobody knows their names.

## Upkeep

A crash can leave a reservation or bytes that nobody needs. Nothing is wrong then, but they count until they are cleaned up. The library starts nothing by itself, so call this now and then, for example every few minutes from a scheduled job:

```python
report = client.run_maintenance(max_ms=10_000)
```

`client.usage()` shows what is counted for each billing group, `client.health()` what this process saw of its providers.

## Who may do what

With an `authorizer` every call takes a `principal`, and the function decides:

```python
config["authorizer"] = lambda request: may(request.principal, request.action, request.key, request.prefix)
```

Calls on one object ask with its `key`. Calls on many objects, such as a lifecycle rule, an import or a sync, ask once with a `prefix`, and a yes covers everything below it. A backup of the whole database, a restore and a move to another database need `admin`.

## Extensions

Each is off until you use it, and costs nothing until then. `AsyncClient` has the same ones.

| | |
|---|---|
| `client.versions`, `client.retention` | Old versions of an object; retention and legal hold, which every deletion obeys |
| `client.replicas`, `client.scrub` | Several copies on independent providers (`copies` in the configuration), repaired by jobs; checking the stored bytes |
| `client.multipart` | Large objects in parts, also from a browser and across restarts |
| `client.copies` | Copy and move objects, or a whole prefix |
| `client.transforms`, `client.cache` | Encryption and compression (`transforms` in the configuration); a cache in memory |
| `client.lifecycle` | Delete by age, size, tags and number of versions |
| `client.drain` | Move everything away from a provider, then detach it |
| `client.imports` | Record or copy what is in a bucket already |
| `client.portability` | Export, import, and a one-way sync from another client |
| `client.outbox` | Every change as an event that is delivered at least once, in order for each key |
| `client.audit` | Who changed what, in a chain of hashes |
| `client.catalog` | Backup, restore, reading without the database, moving to another database |
| `client.jobs`, `client.metrics`, `client.admin` | Steer long work; request counts and durations; CORS, versioning and expiry of a bucket |

```python
from bucketweave import LifecycleRule, Noncurrent

client.versions.enable()
client.put("contract", b"first")
client.put("contract", b"second")
oldest = client.versions.list("contract")[-1]
client.versions.restore("contract", oldest.generation)

client.outbox.enable()
client.put("report", b"new")
for event in client.outbox.claim():
    handle(event.id, event.type, event.key)  # the id is the same if it is delivered again
    client.outbox.ack(event.id, event.fence)

rules = [LifecycleRule("old-versions", prefix="", noncurrent=Noncurrent(keep_last=5, older_than_ms=30 * 86_400_000))]
print(client.lifecycle.plan(rules).actions)  # changes nothing; `apply` does
```

### Backup and recovery

Objects without the catalog are bytes without names. Back it up regularly, and keep the key somewhere else than the file:

```python
from bucketweave import LocalKeys, open_recovery

keys = LocalKeys({"2027": backup_key}, current="2027")  # 32 bytes, or your own object in front of a KMS
client.catalog.backup("catalog.snapshot", keys=keys)

with open_recovery(config, "catalog.snapshot", keys=keys) as reader:  # while the database is lost
    reader.get("report").read()
```

`client.catalog.restore` reads a snapshot into an empty database. What was written after the snapshot is not in it, so nothing is deleted at any provider until `client.catalog.verify_restore()` has looked for every object. It checks 1000 copies in one call; pass the `cursor` of its report to the next one until there is none.

After a bucket or a directory was itself restored or copied with other tools, its objects have other ETags, and reading them is `INTEGRITY`. Run `client.scrub.run()`: it reads every object, compares its SHA-256, and accepts what is still the same.

`client.catalog.transfer_database(to)` moves the catalog, for example from SQLite to Postgres. Writes stop meanwhile, reads go on, and `rollback_transfer` goes back. It waits for transactions that are open; with MySQL the user needs the privilege `LOCK TABLES` for that.

### Examples for your side

[examples/](https://github.com/ghalmasshandityaaa/bucketweave-python/tree/main/examples) has small, tested programs for what belongs into the application: direct upload with sessions and CSRF protection, share links, roles, a ClamAV check, notifications, import from RabbitMQ, Kafka, NATS, Redis Streams, SQS, MQTT and signed webhooks, serverless functions, and a dry-run of bucket settings for CI.

## Other stores

| `driver` | `endpoint` | `bucket` | `credentials` |
|---|---|---|---|
| `azblob` | `https://<account>.blob.core.windows.net` | container | account and account key, as `access_key_id` and `secret_access_key` |
| `gcs` | `https://storage.googleapis.com` | bucket | e-mail address and private key (PEM) of a service account, in the same fields |
| `fs` | `file:///srv/objects` | | none. A directory, on POSIX systems. The first write creates it; if it is missing later, every request fails, because its disk may not be mounted |

These have no preset, so give them `limits` yourself. `azblob` and `fs` cannot be used for direct upload: a signed Azure link cannot bind the size of the file, so whoever has it could upload any amount. `gcs` can only if you set its capability `signedHeadersEnforced`: Google's documentation does not say whether a header that was not signed is refused, and with `x-goog-copy-source` whoever has a ticket could then copy any object that your key can read. Use `put` instead. For Google, two safeguards are taken from its documentation and were not tested, because the emulator enforces neither: that a ticket fits only its size, and that a copy fails when its source was replaced.

Azure and Google keep deleted objects for some days if soft delete is on in the bucket, and bill them; the library does not see that.

### Sharing a bucket

- **One bucket and one `managed_prefix` belong to one database.** The default prefix is `bw1`. Two databases with the same bucket and the same prefix do not see each other, so `scan` shows the objects of the other as leftovers, and nothing stops you from adopting and then deleting them. Give each database its own prefix or its own bucket.
- Several namespaces of one database may share a bucket, with the same prefix or with different ones. Importing refuses every object that one of them has, and every key that looks like one of another prefix, `<prefix>/g/<32 hex digits>`, whoever wrote it. To take over the objects of a lost catalog, configure its prefix.
- Two names of one bucket, such as another host name or a directory inside another, cannot be recognised as the same. Tenants that do not trust each other need buckets or credentials of their own.

## Your own store

A class with the methods of `Writer`, `Reader`, `Deleter`, `Copier` or `Signer` from `bucketweave.ports` can be a provider. What it does not have is a missing capability.

```python
from bucketweave import Driver

config = {
    "namespace": "app",
    "drivers": {"mine": Driver(MyBackend, {"put": True, "get": True, "head": True, "delete": True})},
    "providers": [{"id": "own", "driver": "mine", "bucket": "x"}],
}
```

## Limits of this version

- With the codec `zstd` an encrypted object is written to a private temporary file before it is sent, because its size has to be declared. `transforms` takes `spool_dir` and `max_spool_bytes` (1 GiB); a larger one is refused. The codec `none`, the default, needs no file.
- One `put` is one request, so an object cannot be larger than the provider takes in a single PUT (about 5 GB at most of them). Use `client.multipart` for larger ones.
- Encrypted objects cannot be uploaded directly or in parts, and have no signed links: their bytes pass through your server.
- With `copies` above 1, direct and multipart upload need `allow_deferred` and `min_writes: 1`: the further copies are made afterwards by a repair job.
- Copying or moving an encrypted object, or one between two providers, needs `allow_transfer=True`, because the bytes then pass through your server.
- Retention and legal hold are kept by the library, not by the provider, unless you set `provider_enforced=True`, which needs the capability `objectLock`.
- Stop the old processes before you change the `billing_group` of a provider. One that still runs would go on counting for the old group.
- `client.portability.sync_one_way` does not carry deletions over.
- While a new connection sends its first upload, a stall of `connect_ms` (10 seconds) already counts as a broken connection, because boto3 has no separate limit for sending.

The Rust, Go and Node engines share the same tables and rules, defined in [contract/v1](https://github.com/ghalmasshandityaaa/bucketweave-python/blob/main/contract/v1/SPEC.md).

[Evidence](docs/evidence.md) lists what is missing or was not tested, requirement by requirement.

## Documents

| | |
|---|---|
| [Reference](docs/reference.md) | Every call with its options, results and errors |
| [Providers](docs/providers.md) | Limits and abilities of each preset, and what to test before you rely on them |
| [Security](docs/security.md) | Threats, permissions, CORS and uploads; how to report: [SECURITY.md](SECURITY.md) |
| [Recovery](docs/recovery.md) | Incidents, lost database, backup and restore |
| [Schema](docs/schema.md), [portability](docs/portability.md) | The tables, and the same calls in the other languages |
| [Release](docs/release.md), [benchmarks](docs/benchmarks.md) | What was run where, how to install, what a call costs |
| [Decisions](docs/adr) | Why it works as it does |

## License

MIT
