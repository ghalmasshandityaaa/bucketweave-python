"""Google Cloud Storage over its JSON interface.

`credentials`: `access_key_id` is the e-mail address of a service account and `secret_access_key` its private key (PEM).
The generation of an object takes the place of its ETag, because copies can only be made conditional on that.
"""

import hashlib
import json
import threading
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote, urlencode, urlsplit

from ..domain.config import Provider, Timeouts
from ..ports import BucketState, CorsRule, Head, Listed, ListedPage, ProviderFailure, Source, Stored, Stream
from ._http import Body, Http, refused
from .s3 import NO_BUCKET

SCOPE = "https://www.googleapis.com/auth/devstorage.full_control"
TOKEN_URI = "https://oauth2.googleapis.com/token"  # noqa: S105 - an address, and never called
REASONS = {
    "rateLimitExceeded": "SlowDown",
    "userRateLimitExceeded": "SlowDown",
    "quotaExceeded": "QuotaExceeded",
}
"""Reasons in an answer 403 or 429, as the code that `errors.json` has for them."""


class GcsBackend:
    """Writer, Reader, Deleter, Copier, Signer, Inspector and Admin of one target."""

    def __init__(self, provider: Provider, timeouts: Timeouts) -> None:
        self._http = Http(provider, timeouts)
        self._endpoint = provider.endpoint
        self._name = provider.bucket
        self._bucket = quote(provider.bucket, safe="")
        self._region = provider.region
        self._staging = f"{provider.managed_prefix}/s/"
        self._lock = threading.Lock()
        self._account: tuple[tuple[str, str], Any] | None = None

    def close(self) -> None:
        self._http.close()

    # Requests

    def _signer(self) -> Any:
        """Tokens are signed here with the key of the account, so that no token service is asked."""
        given = self._http.credentials()
        identity = (given.access_key_id, given.secret_access_key)
        with self._lock:
            if self._account is None or self._account[0] != identity:
                self._account = (identity, _account(*identity))
            account = self._account[1]
            if not account.valid:
                account.refresh(None)
            return account

    def _send(
        self,
        method: str,
        path: str,
        query: Mapping[str, str] | None = None,
        *,
        headers: Mapping[str, str] | None = None,
        body: bytes | Source | None = None,
        document: Any = None,
        stream: bool = False,
        recorded_copy: bool = False,
    ) -> Any:
        sent = {"Authorization": f"Bearer {self._signer().token}", **(headers or {})}
        if document is not None:
            body = json.dumps(document).encode()
            sent["Content-Type"] = "application/json"
        url = f"{self._endpoint}{path}" + (f"?{urlencode(query, quote_via=quote)}" if query else "")
        answer = self._http.send(method, url, sent, body, stream)
        if answer.status < 300:
            return answer
        code = NO_BUCKET if _no_bucket(answer) else _reason(answer.data)
        answer.close()
        raise refused(answer, code, recorded_copy)

    def _object(self, key: str) -> str:
        return f"/storage/v1/b/{self._bucket}/o/{quote(key, safe='')}"

    # Writer

    def put(self, key: str, body: bytes | Source, size: int, content_type: str, sha256: str | None) -> Stored:
        answer = self._send(
            "POST",
            f"/upload/storage/v1/b/{self._bucket}/o",
            {"uploadType": "media", "name": key},
            headers={"Content-Type": content_type, "Content-Length": str(size)},
            body=body,
        )
        return _stored(answer.json())

    # Reader

    def get(self, key: str, first: int, last: int | None, version: str | None) -> Stream:
        ranged = first > 0 or last is not None
        headers = {"Range": f"bytes={first}-{'' if last is None else last}"} if ranged else {}
        query = {"alt": "media", **_generation(version)}
        answer = self._send("GET", self._object(key), query, headers=headers, stream=True, recorded_copy=True)
        if ranged and answer.status != 206:
            answer.close()
            raise ProviderFailure("invalid", status=answer.status)
        return Body(answer, answer.headers.get("x-goog-generation"))

    def head(self, key: str, version: str | None) -> Head | None:
        try:
            answer = self._send("GET", self._object(key), _generation(version), recorded_copy=True)
        except ProviderFailure as failure:
            if failure.failure_class == "missing" and failure.upstream_code != NO_BUCKET:
                return None
            raise
        found = answer.json()
        stored = _stored(found)
        return Head(int(found["size"]), found.get("contentType"), stored.etag, stored.version)

    # Deleter

    def delete(self, key: str, version: str | None) -> None:
        """With a generation the bytes are gone also from a bucket that keeps versions."""
        try:
            self._send("DELETE", self._object(key), _generation(version), recorded_copy=True)
        except ProviderFailure as failure:
            if failure.failure_class != "missing" or failure.upstream_code == NO_BUCKET:
                raise

    def versions(self, key: str) -> list[str]:
        found: list[str] = []
        page = ""
        while True:
            query = {"prefix": key, "versions": "true", **({"pageToken": page} if page else {})}
            answer = self._send("GET", f"/storage/v1/b/{self._bucket}/o", query).json()
            rows = answer.get("items", [])
            found += [row["generation"] for row in rows if row["name"] == key]
            page = answer.get("nextPageToken", "")
            if not page or any(row["name"] != key for row in rows):
                return found

    # Copier

    def copy(self, source: str, target: str, if_match: str, content_type: str) -> Stored:
        path = f"{self._object(source)}/rewriteTo/b/{self._bucket}/o/{quote(target, safe='')}"
        query = {"ifSourceGenerationMatch": if_match}
        while True:
            answer = self._send("POST", path, query, document={"contentType": content_type}).json()
            if answer["done"]:
                return _stored(answer["resource"])
            # shortcut: rounds after the first are not counted. Within one bucket the first is documented to finish.
            query["rewriteToken"] = answer["rewriteToken"]

    # Signer

    def ticket_headers(self, size: int) -> Mapping[str, str]:
        """What the holder of a ticket has to send besides the usual: here the store checks the length itself."""
        return {"x-goog-content-length-range": f"{size},{size}"}

    def presign_put(self, key: str, headers: Mapping[str, str], expires_in: int) -> str:
        signed = {name: value for name, value in headers.items() if name != "content-length"}
        return self._presign("PUT", key, signed, {}, expires_in)

    def presign_get(self, key: str, version: str | None, response: Mapping[str, str], expires_in: int) -> str:
        query = {f"response-{name}": value for name, value in response.items()} | _generation(version)
        return self._presign("GET", key, {}, query, expires_in)

    def credentials_expire_at(self) -> int | None:
        return self._http.credentials().expires_at

    def _presign(
        self, method: str, key: str, headers: Mapping[str, str], query: Mapping[str, str], expires_in: int
    ) -> str:
        path = f"/{self._bucket}/{quote(key, safe='/-_.~')}"
        return self._endpoint + signed_path(
            self._signer(), method, urlsplit(self._endpoint).netloc, path, headers, query, expires_in, datetime.now(UTC)
        )

    # Inspector

    def list(self, prefix: str, after: str, limit: int) -> ListedPage:
        # `startOffset` is inclusive, so one more is asked for.
        query = {"prefix": prefix, "maxResults": str(limit + 1), **({"startOffset": after} if after else {})}
        while True:
            answer = self._send("GET", f"/storage/v1/b/{self._bucket}/o", query).json()
            rows = [row for row in answer.get("items", []) if row["name"] > after]
            token = answer.get("nextPageToken")
            if rows or not token:
                break
            query["pageToken"] = token  # a page may be empty although more follows
        items = tuple(Listed(row["name"], int(row["size"]), row["generation"]) for row in rows[:limit])
        return ListedPage(items, len(rows) > limit or bool(token))

    # Admin

    def inspect_bucket(self) -> BucketState:
        try:
            found = self._send("GET", f"/storage/v1/b/{self._bucket}", recorded_copy=True).json()
        except ProviderFailure as failure:
            if failure.status == 404:
                return BucketState(False)
            raise
        rules = tuple(
            CorsRule(
                tuple(rule.get("origin", ())),
                tuple(rule.get("method", ())),
                tuple(rule.get("responseHeader", ())),
                rule.get("maxAgeSeconds", 0),
            )
            for rule in found.get("cors", ())
        )
        days = next(
            (
                rule["condition"].get("age")
                for rule in found.get("lifecycle", {}).get("rule", [])
                if rule.get("condition", {}).get("matchesPrefix") == [self._staging]
            ),
            None,
        )
        return BucketState(True, bool(found.get("versioning", {}).get("enabled")), rules, days)

    def create_bucket(self) -> None:
        project = self._http.credentials().access_key_id.partition("@")[2].partition(".")[0]
        document = {"name": self._name, **({"location": self._region} if self._region else {})}
        self._send("POST", "/storage/v1/b", {"project": project}, document=document)

    def delete_bucket(self) -> None:
        self._send("DELETE", f"/storage/v1/b/{self._bucket}")

    def set_cors(self, rules: "tuple[CorsRule, ...]") -> None:
        # One list for the headers that may be sent and the ones that may be read.
        document = [
            {
                "origin": list(rule.origins),
                "method": list(rule.methods),
                "responseHeader": list(rule.headers),
                "maxAgeSeconds": rule.max_age_seconds,
            }
            for rule in rules
        ]
        self._send("PATCH", f"/storage/v1/b/{self._bucket}", document={"cors": document})

    def set_versioning(self, enabled: bool) -> None:
        self._send("PATCH", f"/storage/v1/b/{self._bucket}", document={"versioning": {"enabled": enabled}})

    def expire_staging(self, prefix: str, days: int) -> None:
        found = self._send("GET", f"/storage/v1/b/{self._bucket}").json()
        rules = [
            rule
            for rule in found.get("lifecycle", {}).get("rule", [])
            if rule.get("condition", {}).get("matchesPrefix") != [prefix]
        ]
        rules.append({"action": {"type": "Delete"}, "condition": {"age": days, "matchesPrefix": [prefix]}})
        self._send("PATCH", f"/storage/v1/b/{self._bucket}", document={"lifecycle": {"rule": rules}})


def signed_path(
    signer: Any,
    method: str,
    host: str,
    path: str,
    headers: Mapping[str, str],
    query: Mapping[str, str],
    expires_in: int,
    now: datetime,
) -> str:
    """Path and query of a V4 signed URL."""
    given = {"host": host, **{name.lower(): " ".join(value.split()) for name, value in headers.items()}}
    names = ";".join(sorted(given))
    scope = f"{now:%Y%m%d}/auto/storage/goog4_request"
    asked = {
        "X-Goog-Algorithm": "GOOG4-RSA-SHA256",
        "X-Goog-Credential": f"{signer.signer_email}/{scope}",
        "X-Goog-Date": f"{now:%Y%m%dT%H%M%SZ}",
        "X-Goog-Expires": str(expires_in),
        "X-Goog-SignedHeaders": names,
        **query,
    }
    # Slashes of a value are escaped as well.
    text = "&".join(f"{quote(name, safe='')}={quote(asked[name], safe='')}" for name in sorted(asked))
    lines = "".join(f"{name}:{given[name]}\n" for name in sorted(given))
    request = "\n".join((method, path, text, lines, names, "UNSIGNED-PAYLOAD"))
    digest = hashlib.sha256(request.encode()).hexdigest()
    signature = signer.sign_bytes(f"GOOG4-RSA-SHA256\n{now:%Y%m%dT%H%M%SZ}\n{scope}\n{digest}".encode())
    return f"{path}?{text}&X-Goog-Signature={signature.hex()}"


def _account(email: str, private_key: str) -> Any:
    from google.oauth2 import service_account

    try:
        return service_account.Credentials.from_service_account_info(  # type: ignore[no-untyped-call]
            {"client_email": email, "private_key": private_key, "token_uri": TOKEN_URI},
            scopes=[SCOPE],
            always_use_jwt_access=True,
        )
    except ValueError as error:
        failure = ProviderFailure("auth", native=error)
    raise failure


def _no_bucket(answer: Any) -> bool:
    """Only the text tells it from an object that is not there."""
    return answer.status == 404 and b"bucket does not exist" in answer.data


def _reason(data: bytes) -> str | None:
    try:
        reason = json.loads(data)["error"]["errors"][0]["reason"]
    except (ValueError, LookupError, TypeError):
        return None
    return REASONS.get(reason)


def _generation(version: str | None) -> dict[str, str]:
    return {"generation": version} if version else {}


def _stored(found: Mapping[str, Any]) -> Stored:
    return Stored(found["generation"], found["generation"])
