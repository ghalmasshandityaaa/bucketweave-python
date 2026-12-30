"""Storage backends. Each loads its SDK when a request is made, not when this is imported."""

from importlib.util import find_spec
from typing import Any

from ..domain.config import Provider, Timeouts
from ..domain.errors import BucketWeaveError, invalid_config
from ..ports import Driver


def built_in() -> dict[str, Driver]:
    return {"s3": Driver(_s3), "fs": Driver(_fs), "azblob": Driver(_azblob), "gcs": Driver(_gcs)}


def _s3(provider: Provider, timeouts: Timeouts) -> Any:
    from .s3 import S3Backend

    return S3Backend(provider, timeouts)


def _fs(provider: Provider, timeouts: Timeouts) -> Any:
    from .fs import FsBackend, supported

    if not supported():
        raise BucketWeaveError("UNSUPPORTED", "driver fs: needs a POSIX system")
    return FsBackend(provider, timeouts)


def _azblob(provider: Provider, timeouts: Timeouts) -> Any:
    _need(provider, "azure.storage.blob", "azure")
    from .azblob import AzureBackend

    return AzureBackend(provider, timeouts)


def _gcs(provider: Provider, timeouts: Timeouts) -> Any:
    _need(provider, "google.auth", "gcs")
    from .gcs import GcsBackend

    return GcsBackend(provider, timeouts)


def _need(provider: Provider, module: str, extra: str) -> None:
    """Say at once that the SDK is missing, without loading it."""
    try:
        found = find_spec(module) is not None
    except ModuleNotFoundError:  # its parent package is missing
        found = False
    if not found:
        raise invalid_config(f"providers[{provider.ordinal}].driver", f"needs bucketweave[{extra}]")
