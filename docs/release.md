# Release

Version 0.1.0 is not published anywhere. This page says what the version numbers promise, what the package needs, what was run where, how to install it today, and what a release still needs.

## Versions

The package follows [SemVer](https://semver.org).

- **Public** is what `import bucketweave` gives, `bucketweave.ports` and `bucketweave.webhook`, as in the [reference](reference.md): names, options, results, error codes, and the JSON form of tickets, receipts, decisions, usage and events. Other modules can change at any time.
- **Before 1.0.0** a change that breaks callers raises the minor version, and everything else the patch version. The [changelog](../CHANGELOG.md) names what breaks.
- **From 1.0.0 on** it raises the major version. A Python version that has reached its end of life is dropped in a minor version.
- **New error codes, event types and fields** can come in a minor version. Handle what you do not know.
- **Preset data** (limits, abilities) can change in a patch version when a provider changes its published terms. `inspect().catalog_version` has the date. Give your own `limits` if yours must not change.

**Stored data** has versions of its own. SQL files, test cases and error codes of a published contract version never change, and a new migration is a new file that says which older versions may still read and write. Update all applications that share a namespace before one of them turns on a new extension: see [compatibility](schema.md#compatibility).

There is no migration back. Take a backup before an update.

## Runtimes

| | Supported | |
|---|---|---|
| CPython | 3.11 and newer | The codec `zstd` needs 3.14 or the package `zstandard`, which the extra `transforms` installs |
| Systems | Linux | macOS and Windows are meant to work and were never tried. The driver `fs` needs a POSIX system |
| Postgres, MySQL | 18, 8.4 | Older versions may work and were not tested |
| PyPy | no | not tried |

There is no native code in the package.

### What was run where

On 2026-12-30 (UTC), all on one machine: Linux under WSL 2, x64. The tests with stores and databases ran with `BW_REQUIRE_INTEGRATION=1`.

| What | Result |
|---|---|
| `ruff format --check`, `ruff check`, `mypy` (library, tests, examples, benchmarks, scripts), `scripts/docs.py` | passed |
| `pytest`, Python 3.14.7 | passed; the seven broker examples are skipped without a broker |
| The broker examples, apart from the suite | 7 of 7 passed: Redis 8.12.2, NATS 2.15.4 (core and JetStream), RabbitMQ 4.3.9, Kafka 4.3.1, ElasticMQ 1.7.1, Mosquitto 2.1.4 |
| `tests/consumer.py` on the wheel, Python 3.11 and 3.14 | passed |

**The test suite ran on Python 3.14 only.** The CI file runs it on 3.11 to 3.14, and the tests without real services on macOS, Windows and Linux on ARM. **It has not run yet.**

Versions of the services: SeaweedFS 4.59, RustFS 1.1.0, MinIO 2025.7.23, Azurite 3.38.0, fake-gcs-server 1.56.1, Postgres 18, MySQL 8.4. **No live provider.**

## What needs what

| Feature | Package | Version |
|---|---|---|
| S3 stores | `boto3` | 1.36 and newer. Installed with it |
| SQLite, the driver `fs`, extensions without a line below | none, part of Python | |
| Catalog in Postgres (`postgres`) | `psycopg` | 3.2 and newer. It needs `libpq` on the system, or install `psycopg[binary]` |
| Catalog in MySQL (`mysql`) | `pymysql[rsa]` | 1.1 and newer |
| Encryption (`transforms`) | `cryptography`, and `zstandard` before 3.14 | 43, 0.23 and newer |
| Driver `azblob` (`azure`) | `azure-storage-blob`, `urllib3` | 12.20, 2 and newer |
| Driver `gcs` (`gcs`) | `google-auth`, `urllib3` | 2.30, 2 and newer |

The extras are optional. Their packages are loaded when they are used, and a missing one is an error that names it. Tested were the versions in `uv.lock`, and not the oldest ones in this table. [Benchmarks](benchmarks.md#size) has the size of each installation.

## Install

These were tried on 2026-12-30 (UTC) from a copy of the files of the repository: the directory, the wheel, the wheel with all extras, and the source archive, each in an empty environment with `tests/consumer.py`.

**From GitHub**, which builds it on your machine:

```sh
pip install "bucketweave @ git+https://github.com/ghalmasshandityaaa/bucketweave-python"
pip install "bucketweave[postgres] @ git+https://github.com/ghalmasshandityaaa/bucketweave-python"
```

This was not tried against GitHub itself.

**From a file**:

```sh
git clone https://github.com/ghalmasshandityaaa/bucketweave-python
cd bucketweave-python
uv build                      # makes dist/bucketweave-0.1.0-py3-none-any.whl and the source archive

cd ../your-application
pip install ../bucketweave-python/dist/bucketweave-0.1.0-py3-none-any.whl
```

`tests/consumer.py` uses the installed package with SQLite and an S3 store in the `BW_S3_A_*` variables.

**From the CI of this repository**, once it has run: the artifact `package` has the wheel, the source archive, `SHA256SUMS` and the bill of materials.

```sh
sha256sum --check SHA256SUMS
```

Two builds of the same files gave the same wheel and source archive, byte for byte.

**Not possible yet**, because nothing is published:

```sh
pip install bucketweave
uv add bucketweave
```

## Supply chain

| | How | Result on 2026-12-30 (UTC) |
|---|---|---|
| Bill of materials | syft on an environment made from `uv.lock` with all extras: CycloneDX 1.7 | 23 packages, all with a licence |
| Known vulnerabilities | `pip-audit` on the locked packages | None, development packages included |
| Licences | `pip-licenses`, compared with a list in CI | Minimal installation: Apache-2.0, MIT, BSD-3-Clause. Extras add MPL-2.0 (`certifi`), PSF-2.0, MIT-0, BSD-2-Clause and LGPL-3.0-only (`psycopg`) |
| Secrets | gitleaks over all commits | None in the files. `.gitleaks.toml` names the made-up keys of the tests |
| Actions and images in CI | Pinned by SHA and digest. The token may only read | |

`psycopg` is under the LGPL: check that this suits you before you ship the extra `postgres`.

The bill of materials is an artifact of CI and not a file in the repository, because it would be out of date with the next change.

## Publishing

Registry publication is off: no workflow has a token for it. `uv publish --dry-run` runs in CI. The name `bucketweave` was free on PyPI on 2026-12-30.

A first release still needs:

1. A green run of CI, on all systems.
2. A test with a live account of at least one provider that you care about: the [list of what to test](providers.md#what-to-test-before-you-override), a direct upload from a browser, and a look at the numbers in the console of the provider.
3. A decision about the gaps in the [evidence](evidence.md).
4. An account on PyPI with a second factor, and [trusted publishing](https://docs.pypi.org/trusted-publishers/) for this repository. The workflow then needs `id-token: write` for the publishing job only.
5. The date in the changelog, a tag `v0.1.0`, and the wheel, the source archive, their checksums and the bill of materials at the release on GitHub.

If a published version is broken: publish a new patch version and yank the broken one. Do not delete it.
