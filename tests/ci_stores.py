"""Creates the buckets that the tests expect in the stores of the BW_* variables. CI runs it once before the tests."""

import time

from botocore.exceptions import BotoCoreError, ClientError
from support import STORE_PRESETS, azure_provider, gcs_provider, memory_config, raw_s3

from bucketweave import BucketWeaveError, Client

for letter in STORE_PRESETS:
    store = raw_s3(letter)
    for attempt in range(60):
        try:
            store.list_buckets()
            break
        except (BotoCoreError, ClientError):
            if attempt == 59:
                raise
            time.sleep(1)
    for bucket in ("bw-a", "bw-versioned"):
        store.create_bucket(Bucket=bucket)
    store.put_bucket_versioning(Bucket="bw-versioned", VersioningConfiguration={"Status": "Enabled"})

with Client(memory_config({}, providers=[azure_provider("ci"), gcs_provider("ci")])) as client:
    for provider in ("azure", "gcs"):
        for attempt in range(60):
            try:
                if not client.admin.inspect_bucket(provider).exists:
                    client.admin.create_bucket(provider)
                break
            except BucketWeaveError:
                if attempt == 59:
                    raise
                time.sleep(1)
