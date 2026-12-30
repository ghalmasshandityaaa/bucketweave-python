# Changelog

## 0.1.0 (not released)

Stores objects in several clouds under stable logical keys, and remembers in SQL where each one is. On contract version 1:

- `Client` and `AsyncClient`: `put`, `get`, `head`, `exists`, `list`, `delete`, `presign_get`, `presign_put`, `complete_upload`, `abort_upload`, `transfer_status`, `locate`, `usage`, `health`, `explain_write`, `explain_read`, `inspect`, `reload`, `migrate`, `run_maintenance` and `cleanup`
- S3 and compatible stores through boto3, Azure Blob Storage, Google Cloud Storage, a directory, or a backend of your own
- Extensions, each off until it is used: `versions`, `retention`, `replicas`, `scrub`, `multipart`, `copies`, `transforms`, `cache`, `lifecycle`, `drain`, `imports`, `portability`, `outbox`, `audit`, `catalog`, `jobs`, `metrics` and `admin`
- `open_recovery` reads objects by a backup while the database is lost
- `bucketweave.webhook` signs and checks webhooks
- SQLite, Postgres and MySQL as the catalog
- [Documentation](docs/reference.md), with what is verified and what is not in [evidence](docs/evidence.md)
