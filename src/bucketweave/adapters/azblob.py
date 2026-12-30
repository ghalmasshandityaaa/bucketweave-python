"""Azure Blob Storage over its REST interface.

`credentials`: `access_key_id` is the storage account and `secret_access_key` its key. Requests are signed in a header
and not in the URL, which HTTP libraries write to their logs. The SDK's transfer functions are not used: they hold a
body in memory, or cut it into requests that nobody counts.
"""

import base64
import hashlib
import hmac
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from typing import Any
from urllib.parse import quote, urlencode, urlsplit
from xml.etree import ElementTree

from ..domain.config import Provider, Timeouts
from ..ports import BucketState, CorsRule, Head, Listed, ListedPage, ProviderFailure, Source, Stored, Stream
from ._http import Body, Http, refused

API_VERSION = "2025-01-05"
SIGNED_FOR = timedelta(minutes=15)
"""For the source of a copy. Checked when a request arrives, not while its body is sent."""
SIGNED_HEADERS = (
    *("content-encoding", "content-language", "content-length", "content-md5", "content-type", "date"),
    *("if-modified-since", "if-match", "if-none-match", "if-unmodified-since", "range"),
)
"""In the order of the text that is signed."""
THROTTLED = "SlowDown"


class AzureBackend:
    """Writer, Reader, Deleter, Copier, Signer, Inspector and Admin of one target."""

    def __init__(self, provider: Provider, timeouts: Timeouts) -> None:
        self._http = Http(provider, timeouts)
        self._endpoint = provider.endpoint
        self._container = provider.bucket
        self._listed: tuple[str, str, str] | None = None

    def close(self) -> None:
        self._http.close()

    # Requests

    def _blob_signature(self, key: str, permission: str, expiry: datetime, **extra: Any) -> str:
        from azure.storage.blob import generate_blob_sas

        account = self._http.credentials()
        signature: str = generate_blob_sas(
            account.access_key_id,
            self._container,
            key,
            account_key=account.secret_access_key,
            permission=permission,
            expiry=expiry,
            **extra,
        )
        return signature

    def _url(self, key: str | None, query: str = "") -> str:
        path = f"{self._endpoint}/{quote(self._container, safe='')}" + (
            "" if key is None else f"/{quote(key, safe='/-_.~')}"
        )
        return f"{path}?{query}" if query else path

    def _send(
        self,
        method: str,
        key: str | None,
        *,
        query: Mapping[str, str] | None = None,
        headers: Mapping[str, str] | None = None,
        body: bytes | Source | None = None,
        stream: bool = False,
        recorded_copy: bool = False,
    ) -> Any:
        url = self._url(key, urlencode(query or {}, quote_via=quote))
        date = format_datetime(datetime.now(UTC), usegmt=True)
        sent = {"x-ms-version": API_VERSION, "x-ms-date": date, **(headers or {})}
        account = self._http.credentials()
        sent["Authorization"] = shared_key(
            account.access_key_id, account.secret_access_key, method, urlsplit(url).path, query or {}, sent
        )
        answer = self._http.send(method, url, sent, body, stream)
        if answer.status < 300:
            return answer
        code = answer.headers.get("x-ms-error-code")
        answer.close()
        if code == "ServerBusy":
            code = THROTTLED
        raise refused(answer, code, recorded_copy and code != "ContainerNotFound")

    # Writer

    def put(self, key: str, body: bytes | Source, size: int, content_type: str, sha256: str | None) -> Stored:
        headers = {"x-ms-blob-type": "BlockBlob", "Content-Type": content_type, "Content-Length": str(size)}
        return _stored(self._send("PUT", key, headers=headers, body=body))

    # Reader

    def get(self, key: str, first: int, last: int | None, version: str | None) -> Stream:
        ranged = first > 0 or last is not None
        headers = {"Range": f"bytes={first}-{'' if last is None else last}"} if ranged else {}
        query = _version(version)
        answer = self._send("GET", key, query=query, headers=headers, stream=True, recorded_copy=True)
        if ranged and answer.status != 206:
            answer.close()
            raise ProviderFailure("invalid", status=answer.status)
        return Body(answer, answer.headers.get("ETag"))

    def head(self, key: str, version: str | None) -> Head | None:
        try:
            answer = self._send("HEAD", key, query=_version(version), recorded_copy=True)
        except ProviderFailure as failure:
            if failure.failure_class == "missing":
                return None
            raise
        stored = _stored(answer)
        return Head(
            int(answer.headers["Content-Length"]), answer.headers.get("Content-Type"), stored.etag, stored.version
        )

    # Deleter

    def delete(self, key: str, version: str | None) -> None:
        try:
            self._send("DELETE", key, query=_version(version), recorded_copy=True)
        except ProviderFailure as failure:
            if failure.upstream_code == "OperationNotAllowedOnRootBlob":
                # The current version cannot be deleted by its id. Without the id it becomes a previous one.
                self._send("DELETE", key)
                self._send("DELETE", key, query=_version(version))
            elif failure.failure_class != "missing":
                raise

    def versions(self, key: str) -> list[str]:
        found: list[str] = []
        marker = ""
        while True:
            root, marker = self._list(key, marker, 5000, include="versions")
            names = [blob.findtext("Name") for blob in root.iter("Blob")]
            found += [blob.findtext("VersionId") or "" for blob in root.iter("Blob") if blob.findtext("Name") == key]
            if not marker or any(name != key for name in names):
                return found

    # Copier

    def copy(self, source: str, target: str, if_match: str, content_type: str) -> Stored:
        signature = self._blob_signature(source, "r", datetime.now(UTC) + SIGNED_FOR)
        headers = {
            "x-ms-blob-type": "BlockBlob",
            "x-ms-copy-source": self._url(source, signature),
            "x-ms-source-if-match": if_match,
            "x-ms-copy-source-blob-properties": "false",
            "x-ms-blob-content-type": content_type,
            "Content-Length": "0",
        }
        return _stored(self._send("PUT", target, headers=headers))

    # Signer

    def presign_put(self, key: str, headers: Mapping[str, str], expires_in: int) -> str:
        # A shared access signature binds neither length nor type, so a ticket would be good for any amount of bytes.
        raise ProviderFailure("invalid", status=501, upstream_code="NotImplemented")

    def presign_get(self, key: str, version: str | None, response: Mapping[str, str], expires_in: int) -> str:
        # No key is written twice, so the current version is the recorded one.
        names = {"content-disposition": "content_disposition", "content-type": "content_type"}
        extra = {names[name]: value for name, value in response.items()}
        expiry = datetime.now(UTC) + timedelta(seconds=expires_in)
        return self._url(key, self._blob_signature(key, "r", expiry, **extra))

    def credentials_expire_at(self) -> int | None:
        return self._http.credentials().expires_at

    # Inspector

    def _list(self, prefix: str, marker: str, limit: int, **query: str) -> tuple[Any, str]:
        given = {"restype": "container", "comp": "list", "prefix": prefix, "maxresults": str(limit), **query}
        answer = self._send("GET", None, query={**given, "marker": marker} if marker else given)
        root = ElementTree.fromstring(answer.data)  # noqa: S314 - an authenticated answer of the store, no entities
        return root, root.findtext("NextMarker") or ""

    def list(self, prefix: str, after: str, limit: int) -> ListedPage:
        # The service has no "start after this key", only markers of its own, so the last one is remembered. A scan that
        # goes on in another process skips what it has seen.
        known = self._listed
        marker = known[2] if known is not None and known[:2] == (prefix, after) else ""
        items: list[Listed] = []
        while True:
            root, marker = self._list(prefix, marker, limit)
            for blob in root.iter("Blob"):
                name, size = blob.findtext("Name") or "", blob.findtext("Properties/Content-Length")
                if name > after:
                    items.append(Listed(name, int(size or 0), f'"{blob.findtext("Properties/Etag")}"'))
            if items or not marker:
                break
        if marker:
            self._listed = (prefix, items[-1].key, marker)
        return ListedPage(tuple(items), bool(marker))

    # Admin

    def inspect_bucket(self) -> BucketState:
        try:
            self._send("GET", None, query={"restype": "container"}, recorded_copy=True)
        except ProviderFailure as failure:
            if failure.status == 404:
                return BucketState(False)
            raise
        return BucketState(True)

    def create_bucket(self) -> None:
        self._send("PUT", None, query={"restype": "container"})

    def delete_bucket(self) -> None:
        # Azure deletes a container with everything in it, so an empty one has to be proved first.
        if self.list("", "", 1).items:
            raise ProviderFailure("invalid", status=409, upstream_code="BucketNotEmpty")
        self._send("DELETE", None, query={"restype": "container"})

    # CORS, versioning and lifecycle rules belong to the whole storage account in Azure, not to a container.

    def set_cors(self, rules: "tuple[CorsRule, ...]") -> None:
        raise ProviderFailure("invalid", status=501, upstream_code="NotImplemented")

    def set_versioning(self, enabled: bool) -> None:
        raise ProviderFailure("invalid", status=501, upstream_code="NotImplemented")

    def expire_staging(self, prefix: str, days: int) -> None:
        raise ProviderFailure("invalid", status=501, upstream_code="NotImplemented")


def shared_key(
    account: str, key: str, method: str, path: str, query: Mapping[str, str], headers: Mapping[str, str]
) -> str:
    """The header `Authorization`. `path` is the one of the URL, escaped, and `query` is not."""
    given = {name.lower(): value for name, value in headers.items()}
    if given.get("content-length") == "0":
        del given["content-length"]
    lines = [method, *(given.get(name, "") for name in SIGNED_HEADERS)]
    lines += [f"{name}:{given[name]}" for name in sorted(given) if name.startswith("x-ms-")]
    lines.append(f"/{account}{path}")
    lines += [f"{name}:{query[name]}" for name in sorted(query)]
    digest = hmac.new(base64.b64decode(key), "\n".join(lines).encode(), hashlib.sha256).digest()
    return f"SharedKey {account}:{base64.b64encode(digest).decode()}"


def _version(version: str | None) -> dict[str, str]:
    return {"versionid": version} if version else {}


def _stored(answer: Any) -> Stored:
    return Stored(answer.headers.get("ETag"), answer.headers.get("x-ms-version-id"))
