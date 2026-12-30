"""S3 and everything that speaks its protocol, through boto3."""

import base64
import os
import ssl
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from functools import partial
from typing import Any, TypeVar
from urllib.parse import quote, urlencode, urlsplit

from ..domain.config import Credentials, Provider, Timeouts, parse_credentials
from ..domain.errors import classify
from ..ports import BucketState, CorsRule, Head, Listed, ListedPage, ProviderFailure, Source, Stored, StoredPart, Stream

T = TypeVar("T")
REFRESH_BEFORE_MS = 60_000
KEEP_MS = 300_000
MAX_SIGNED_SECONDS = 604_800
CONNECTIONS = 32
NO_BUCKET = "NoSuchBucket"


class CredentialsSource:
    """Asks the caller's function when the last answer is about to expire, or every 5 minutes if it has no expiry.
    One thread asks, and the others wait for its answer."""

    def __init__(self, provider: Provider) -> None:
        source = provider.credentials
        self._static = source if isinstance(source, Credentials) else None
        self._ask = None if isinstance(source, Credentials) else source
        self._path = f"providers[{provider.ordinal}].credentials"
        self._last: Credentials | None = None
        self._until = 0.0
        self._lock = threading.Lock()

    def current(self) -> Credentials:
        if self._static is not None:
            return self._static
        with self._lock:
            last, now = self._last, time.time() * 1000
            if last is None or now >= self._until:
                last = self._last = self._asked()
                expires_at = last.expires_at
                self._until = now + KEEP_MS if expires_at is None else expires_at - REFRESH_BEFORE_MS
            return last

    def _asked(self) -> Credentials:
        assert self._ask is not None
        try:
            return parse_credentials(self._ask(), self._path)
        except Exception as error:
            failure = ProviderFailure("auth", native=error)
        raise failure

    def frozen(self) -> Any:
        from botocore.credentials import ReadOnlyCredentials

        found = self.current()
        return ReadOnlyCredentials(found.access_key_id, found.secret_access_key, found.session_token)

    def for_botocore(self) -> Any:
        from botocore.credentials import Credentials as BotocoreCredentials

        credentials = BotocoreCredentials("unused", "unused")
        # botocore asks this once for every signature.
        credentials.get_frozen_credentials = self.frozen
        return credentials


class S3Backend:
    """Writer, Reader, Deleter, Copier, Signer, Inspector and Admin of one target."""

    def __init__(self, provider: Provider, timeouts: Timeouts) -> None:
        self._provider = provider
        self._timeouts = timeouts
        self._credentials = CredentialsSource(provider)
        self._bucket = provider.bucket
        self._lock = threading.Lock()
        self._made: dict[bool, tuple[int, Any]] = {}

    def _client(self, silent: bool = False) -> Any:
        """`silent`: for requests that the provider answers only when all of the work is done."""
        made = self._made.get(silent)
        if made is not None and made[0] == os.getpid():
            return made[1]
        with self._lock:
            # A forked child must not share the parent's sockets.
            made = self._made.get(silent)
            if made is None or made[0] != os.getpid():
                made = self._made[silent] = (os.getpid(), self._connect(silent))
            return made[1]

    def _connect(self, silent: bool) -> Any:
        import boto3
        import botocore.config
        import botocore.session

        # Nothing of the machine's AWS setup may reach a target: no profile, no files, no proxy variables.
        nowhere = (None, None, os.devnull, None)
        session = botocore.session.Session(
            session_vars={
                "profile": (None, None, None, None),
                "config_file": nowhere,
                "credentials_file": nowhere,
                "ca_bundle": (None, None, None, None),
            }
        )
        session._credentials = self._credentials.for_botocore()
        client = boto3.session.Session(botocore_session=session).client(
            "s3",
            region_name=self._provider.region or "us-east-1",
            endpoint_url=self._provider.endpoint,
            verify=self._provider.ca_file or True,
            config=botocore.config.Config(
                signature_version="s3v4",
                connect_timeout=self._timeouts.connect_ms / 1000,
                read_timeout=(self._timeouts.operation_ms if silent else self._timeouts.attempt_idle_ms) / 1000,
                retries={"total_max_attempts": 1, "mode": "standard"},
                max_pool_connections=CONNECTIONS,
                proxies={},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
                # UNSIGNED-PAYLOAD: signing would read a stream twice. Size and MD5 are compared afterwards.
                s3={
                    "addressing_style": "path" if self._provider.path_style else "virtual",
                    "payload_signing_enabled": False,
                },
                user_agent_extra="bucketweave",
            ),
        )
        # botocore would follow a redirect to another region with requests that nobody counts.
        client.meta.events.register_last("before-parameter-build.s3", _no_redirect)
        return client

    def close(self) -> None:
        made, self._made = self._made, {}
        for pid, client in made.values():
            if pid == os.getpid():
                client.close()

    # Writer

    def put(self, key: str, body: bytes | Source, size: int, content_type: str, sha256: str | None) -> Stored:
        extra = {}
        if sha256 is not None and self._provider.can("checksumSha256"):
            extra["ChecksumSHA256"] = base64.b64encode(bytes.fromhex(sha256)).decode()
        answer = _call(
            lambda: self._client().put_object(
                Bucket=self._bucket, Key=key, Body=body, ContentLength=size, ContentType=content_type, **extra
            )
        )
        return Stored(answer.get("ETag"), answer.get("VersionId"))

    # Reader

    def get(self, key: str, first: int, last: int | None, version: str | None) -> Stream:
        extra = {} if first == 0 and last is None else {"Range": f"bytes={first}-{'' if last is None else last}"}
        answer = _call(
            lambda: self._client().get_object(Bucket=self._bucket, Key=key, **extra, **_version(version)),
            recorded_copy=True,
        )
        body = answer["Body"]
        if extra and answer["ResponseMetadata"]["HTTPStatusCode"] != 206:
            body.close()
            raise ProviderFailure("invalid", status=answer["ResponseMetadata"]["HTTPStatusCode"])
        return _Download(body, total_size(answer.get("ContentRange"), answer.get("ContentLength")), answer.get("ETag"))

    def head(self, key: str, version: str | None) -> Head | None:
        extra = {"ChecksumMode": "ENABLED"} if self._provider.can("checksumSha256") else {}
        try:
            answer = _call(
                lambda: self._client().head_object(Bucket=self._bucket, Key=key, **extra, **_version(version)),
                recorded_copy=True,
            )
        except ProviderFailure as failure:
            if failure.failure_class == "missing":
                return None
            raise
        checksum = answer.get("ChecksumSHA256")
        # A checksum of a multipart object is one of its parts' checksums, marked with "-N".
        whole = checksum and answer.get("ChecksumType", "FULL_OBJECT") == "FULL_OBJECT" and "-" not in checksum
        return Head(
            size=answer["ContentLength"],
            content_type=answer.get("ContentType"),
            etag=answer.get("ETag"),
            version=answer.get("VersionId"),
            sha256=base64.b64decode(checksum).hex() if whole else None,
        )

    # Deleter

    def delete(self, key: str, version: str | None) -> None:
        try:
            _call(
                lambda: self._client().delete_object(Bucket=self._bucket, Key=key, **_version(version)),
                recorded_copy=True,
            )
        except ProviderFailure as failure:
            # Most stores answer 204 for a key that is gone, some 404. Without the bucket nothing is known.
            if failure.failure_class != "missing" or failure.upstream_code == NO_BUCKET:
                raise

    def versions(self, key: str) -> list[str]:
        found: list[str] = []
        position: dict[str, str] = {}
        while True:
            request = {"Bucket": self._bucket, "Prefix": key, **position}
            answer = _call(partial(self._client().list_object_versions, **request))
            rows = [*answer.get("Versions", ()), *answer.get("DeleteMarkers", ())]
            found += [row["VersionId"] for row in rows if row["Key"] == key]
            # Rows are ordered by key, so anything else means that the versions of this key are complete.
            if not answer.get("IsTruncated") or any(row["Key"] != key for row in rows):
                return found
            position = {"KeyMarker": answer["NextKeyMarker"], "VersionIdMarker": answer["NextVersionIdMarker"]}

    # Multipart

    def begin_upload(self, key: str, content_type: str) -> str:
        answer = _call(
            lambda: self._client().create_multipart_upload(Bucket=self._bucket, Key=key, ContentType=content_type)
        )
        upload_id: str = answer["UploadId"]
        return upload_id

    def put_part(self, key: str, upload_id: str, number: int, body: bytes | Source, size: int) -> str:
        answer = _call(
            lambda: self._client().upload_part(
                Bucket=self._bucket, Key=key, UploadId=upload_id, PartNumber=number, Body=body, ContentLength=size
            )
        )
        etag: str = answer["ETag"]
        return etag

    def copy_part(
        self, key: str, upload_id: str, number: int, source: str, first: int, last: int, if_match: str | None
    ) -> str:
        extra = {} if if_match is None else {"CopySourceIfMatch": if_match}
        answer = _call(
            lambda: self._client(silent=True).upload_part_copy(
                Bucket=self._bucket,
                Key=key,
                UploadId=upload_id,
                PartNumber=number,
                CopySource={"Bucket": self._bucket, "Key": source},
                CopySourceRange=f"bytes={first}-{last}",
                **extra,
            )
        )
        etag: str = answer["CopyPartResult"]["ETag"]
        return etag

    def stored_parts(self, key: str, upload_id: str) -> list[StoredPart] | None:
        found: list[StoredPart] = []
        marker: dict[str, int] = {}
        while True:
            request = {"Bucket": self._bucket, "Key": key, "UploadId": upload_id, **marker}
            try:
                answer = _call(partial(self._client().list_parts, **request), recorded_copy=True)
            except ProviderFailure as failure:
                if failure.upstream_code != NO_BUCKET and failure.failure_class == "missing":
                    return None
                if failure.upstream_code == "NoSuchUpload":
                    return None
                raise
            found += [StoredPart(part["PartNumber"], part["Size"], part["ETag"]) for part in answer.get("Parts", ())]
            if not answer.get("IsTruncated"):
                return found
            marker = {"PartNumberMarker": answer["NextPartNumberMarker"]}

    def complete_upload(self, key: str, upload_id: str, parts: Sequence[tuple[int, str]]) -> None:
        # botocore turns an error document in a 200 into an exception.
        _call(
            lambda: self._client(silent=True).complete_multipart_upload(
                Bucket=self._bucket,
                Key=key,
                UploadId=upload_id,
                MultipartUpload={"Parts": [{"PartNumber": number, "ETag": etag} for number, etag in parts]},
            ),
            recorded_copy=True,
        )

    def abort_upload(self, key: str, upload_id: str) -> None:
        try:
            _call(
                lambda: self._client().abort_multipart_upload(Bucket=self._bucket, Key=key, UploadId=upload_id),
                recorded_copy=True,
            )
        except ProviderFailure as failure:
            gone = failure.failure_class == "missing" and failure.upstream_code != NO_BUCKET
            if not gone and failure.upstream_code != "NoSuchUpload":
                raise

    def uploads(self, key: str) -> list[str]:
        found: list[str] = []
        position: dict[str, str] = {}
        while True:
            request = {"Bucket": self._bucket, "Prefix": key, **position}
            answer = _call(partial(self._client().list_multipart_uploads, **request))
            found += [row["UploadId"] for row in answer.get("Uploads", ()) if row["Key"] == key]
            if not answer.get("IsTruncated"):
                return found
            position = {"KeyMarker": answer["NextKeyMarker"], "UploadIdMarker": answer["NextUploadIdMarker"]}

    def presign_part(self, key: str, upload_id: str, number: int, headers: Mapping[str, str], expires_in: int) -> str:
        query = {"partNumber": str(number), "uploadId": upload_id}
        return self._presign("PUT", key, headers, query, expires_in)

    # Locker

    def lock_until(self, key: str, version: str | None, mode: str, until: int) -> None:
        retention = {"Mode": mode.upper(), "RetainUntilDate": datetime.fromtimestamp(until / 1000, UTC)}
        _call(
            lambda: self._client().put_object_retention(
                Bucket=self._bucket, Key=key, Retention=retention, **_version(version)
            )
        )

    # Copier

    def copy(self, source: str, target: str, if_match: str, content_type: str) -> Stored:
        extra = {"TaggingDirective": "REPLACE", "Tagging": ""} if self._provider.can("tagging") else {}
        answer = _call(
            lambda: self._client(silent=True).copy_object(
                Bucket=self._bucket,
                Key=target,
                CopySource={"Bucket": self._bucket, "Key": source},
                CopySourceIfMatch=if_match,
                MetadataDirective="REPLACE",
                ContentType=content_type,
                **extra,
            )
        )
        return Stored(answer.get("CopyObjectResult", {}).get("ETag"), answer.get("VersionId"))

    # Signer

    def presign_put(self, key: str, headers: Mapping[str, str], expires_in: int) -> str:
        return self._presign("PUT", key, headers, {}, expires_in)

    def presign_get(self, key: str, version: str | None, response: Mapping[str, str], expires_in: int) -> str:
        query = {f"response-{name}": value for name, value in response.items()}
        if version is not None:
            query["versionId"] = version
        return self._presign("GET", key, {}, query, expires_in)

    def credentials_expire_at(self) -> int | None:
        return self._credentials.current().expires_at

    def _presign(
        self, method: str, key: str, headers: Mapping[str, str], query: Mapping[str, str], expires_in: int
    ) -> str:
        # Not generate_presigned_url: this signs exactly the given headers, as headers, on every botocore version.
        from botocore.auth import S3SigV4QueryAuth
        from botocore.awsrequest import AWSRequest

        def sign() -> str:
            url = self._object_url(key) + (f"?{urlencode(query, quote_via=quote)}" if query else "")
            request = AWSRequest(method=method, url=url, headers=dict(headers))
            region = self._provider.region or "us-east-1"
            seconds = min(expires_in, MAX_SIGNED_SECONDS)
            S3SigV4QueryAuth(self._credentials.frozen(), "s3", region, seconds).add_auth(request)
            signed: str = request.url
            return signed

        return _call(sign)

    # Inspector

    def list(self, prefix: str, after: str, limit: int) -> ListedPage:
        query = {"Bucket": self._bucket, "Prefix": prefix, "MaxKeys": limit, **({"StartAfter": after} if after else {})}
        while True:
            answer = _call(lambda: self._client().list_objects_v2(**query))
            rows, token = answer.get("Contents", ()), answer.get("NextContinuationToken")
            if rows or not token:
                break
            query["ContinuationToken"] = token  # a page may be empty although more follows
        items = tuple(Listed(row["Key"], row["Size"], row.get("ETag")) for row in rows)
        return ListedPage(items, bool(answer.get("IsTruncated")))

    # Admin

    def inspect_bucket(self) -> BucketState:
        client = self._client()
        try:
            _call(lambda: client.head_bucket(Bucket=self._bucket))
        except ProviderFailure as failure:
            if failure.status == 404:
                return BucketState(False)
            raise
        try:
            versioning = _call(lambda: client.get_bucket_versioning(Bucket=self._bucket)).get("Status") == "Enabled"
        except ProviderFailure as failure:
            if failure.failure_class != "invalid":
                raise
            versioning = None
        try:
            found = _call(lambda: client.get_bucket_cors(Bucket=self._bucket)).get("CORSRules", ())
        except ProviderFailure as failure:
            if failure.failure_class != "invalid":
                raise
            # 404: the store has CORS rules, and none are set.
            return BucketState(True, versioning, () if failure.status == 404 else None, self._staging_expiry())
        rules = tuple(
            CorsRule(
                tuple(rule.get("AllowedOrigins", ())),
                tuple(rule.get("AllowedMethods", ())),
                tuple(rule.get("AllowedHeaders", ())),
                rule.get("MaxAgeSeconds", 0),
            )
            for rule in found
        )
        return BucketState(True, versioning, rules, self._staging_expiry())

    def _lifecycle(self) -> Any:
        client = self._client()
        try:
            return _call(lambda: client.get_bucket_lifecycle_configuration(Bucket=self._bucket))["Rules"]
        except ProviderFailure as failure:
            if failure.upstream_code != "NoSuchLifecycleConfiguration":
                raise
            return []

    def _staging_expiry(self) -> int | None:
        name = _staging_rule(f"{self._provider.managed_prefix}/s/")
        try:
            rules = self._lifecycle()
        except ProviderFailure as failure:
            if failure.failure_class != "invalid":
                raise
            return None
        return next((rule.get("Expiration", {}).get("Days") for rule in rules if rule.get("ID") == name), None)

    def create_bucket(self) -> None:
        region = self._provider.region
        extra = {}
        if region not in ("", "us-east-1") and self._provider.preset == "aws-s3":
            extra["CreateBucketConfiguration"] = {"LocationConstraint": region}
        _call(lambda: self._client().create_bucket(Bucket=self._bucket, **extra))

    def delete_bucket(self) -> None:
        # Not every compatible store refuses to delete a bucket that holds something.
        if self.list("", "", 1).items:
            raise ProviderFailure("invalid", status=409, upstream_code="BucketNotEmpty")
        _call(lambda: self._client().delete_bucket(Bucket=self._bucket))

    def set_cors(self, rules: tuple[CorsRule, ...]) -> None:
        if not rules:
            _call(lambda: self._client().delete_bucket_cors(Bucket=self._bucket))
            return
        document = [
            {
                "AllowedOrigins": list(rule.origins),
                "AllowedMethods": list(rule.methods),
                "AllowedHeaders": list(rule.headers),
                "ExposeHeaders": ["ETag"],
                "MaxAgeSeconds": rule.max_age_seconds,
            }
            for rule in rules
        ]
        _call(lambda: self._client().put_bucket_cors(Bucket=self._bucket, CORSConfiguration={"CORSRules": document}))

    def set_versioning(self, enabled: bool) -> None:
        status = {"Status": "Enabled" if enabled else "Suspended"}
        _call(lambda: self._client().put_bucket_versioning(Bucket=self._bucket, VersioningConfiguration=status))

    def expire_staging(self, prefix: str, days: int) -> None:
        client, name = self._client(), _staging_rule(prefix)
        rules = [rule for rule in self._lifecycle() if rule.get("ID") != name]
        rules.append({"ID": name, "Status": "Enabled", "Filter": {"Prefix": prefix}, "Expiration": {"Days": days}})
        _call(
            lambda: client.put_bucket_lifecycle_configuration(
                Bucket=self._bucket, LifecycleConfiguration={"Rules": rules}
            )
        )

    def _object_url(self, key: str) -> str:
        path = quote(key, safe="/-_.~")
        # A bucket name with a dot does not fit the wildcard certificate of the host.
        if self._provider.path_style or "." in self._bucket:
            return f"{self._provider.endpoint}/{self._bucket}/{path}"
        parts = urlsplit(self._provider.endpoint)
        return f"{parts.scheme}://{self._bucket}.{parts.netloc}{parts.path}/{path}"


class _Download:
    def __init__(self, body: Any, total: int | None, etag: str | None) -> None:
        self._body = body
        self.total = total
        self.etag = etag

    def read(self, size: int = -1, /) -> bytes:
        chunk: bytes = _call(lambda: self._body.read(None if size < 0 else size))
        return chunk

    def close(self) -> None:
        self._body.close()


def _staging_rule(prefix: str) -> str:
    return f"bucketweave {prefix}"


def _no_redirect(context: dict[str, Any], **_: Any) -> None:
    context.setdefault("s3_redirect", {})["redirected"] = True


def _version(version: str | None) -> dict[str, str]:
    return {} if version is None else {"VersionId": version}


def _call(request: Callable[[], T], recorded_copy: bool = False) -> T:
    try:
        return request()
    except ProviderFailure:
        raise
    except Exception as error:
        failure = _classified(error, recorded_copy)
    # Outside of the handler, so that the native error is not even in __context__.
    raise failure


def _classified(error: Exception, recorded_copy: bool) -> ProviderFailure:
    from botocore import exceptions

    if isinstance(error, exceptions.ClientError):
        meta = error.response.get("ResponseMetadata", {})
        status = meta.get("HTTPStatusCode")
        answer = error.response.get("Error", {})
        # Without a body botocore puts the status in the place of the code.
        code = answer.get("Code")
        code = None if not code or code.isdigit() else code
        return ProviderFailure(
            classify(status=status, code=code, message=answer.get("Message"), recorded_copy=recorded_copy),
            status=status,
            upstream_code=code,
            retry_after_ms=retry_after(meta.get("HTTPHeaders", {}).get("retry-after")),
            native=error,
        )
    network = (exceptions.HTTPClientError, exceptions.ConnectionError, exceptions.IncompleteReadError)
    if isinstance(error, exceptions.BotoCoreError) and not isinstance(error, network):
        return ProviderFailure("invalid", native=error)
    unsent = (exceptions.EndpointConnectionError, exceptions.ConnectTimeoutError, exceptions.ProxyConnectionError)
    untrusted = isinstance(error, exceptions.SSLError) and _caused_by(error, ssl.SSLCertVerificationError)
    # For what is not a type of the SDK nothing says how far the request came, so it counts as sent.
    kind = "tls-verify" if untrusted else type(error).__name__
    return ProviderFailure(classify(network=kind, bytes_sent=not isinstance(error, unsent)), native=error)


def _caused_by(error: BaseException, kind: type[BaseException]) -> bool:
    seen: set[int] = set()
    todo: list[object] = [error]
    while todo:
        entry = todo.pop()
        if isinstance(entry, kind):
            return True
        if isinstance(entry, BaseException) and id(entry) not in seen:
            seen.add(id(entry))
            # botocore and urllib3 keep the original in an argument, not always in the chain.
            todo += [entry.__cause__, entry.__context__, getattr(entry, "reason", None), *entry.args]
            todo += list(getattr(entry, "kwargs", {}).values())
    return False


def total_size(content_range: str | None, content_length: str | int | None) -> int | None:
    """The size of the whole object, by the headers of an answer with all of it or a part."""
    text = str(content_length) if content_range is None else content_range.rpartition("/")[2]
    return int(text) if text.isdigit() else None


def retry_after(value: str | None) -> int | None:
    if not value:
        return None
    if value.isdigit():
        return int(value) * 1000
    try:
        return max(0, int((parsedate_to_datetime(value).timestamp() - time.time()) * 1000))
    except ValueError:
        return None
