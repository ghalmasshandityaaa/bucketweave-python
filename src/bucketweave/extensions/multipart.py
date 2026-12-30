"""`client.multipart`: large objects in parts, from several workers or browsers, across restarts."""

import asyncio
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, AsyncUploadBody, adapt, lifted
from ..domain.model import MultipartSession, PartInfo, PartTicket, Receipt, TransferStatus
from ..options import CallOptions, ScopeOptions
from ..usecases import multipart
from ..usecases.body import UploadBody

if TYPE_CHECKING:
    from ..client import Client


class MultipartOptions(ScopeOptions, total=False):
    part_size: int
    """5 MiB to 5 GiB. 8 MiB by default, or as much as 10000 parts need."""
    content_type: str
    sha256: str
    """Of the whole object. The finished object is then read once to compare it."""
    metadata: Mapping[str, str]
    tags: Mapping[str, str]
    if_absent: bool
    if_revision: int
    idempotency_token: str
    """The same token returns the session that is still open."""
    providers: Sequence[str]
    labels: Mapping[str, str]
    expires_in: int
    """Seconds. A day by default, seven at most."""


class Multipart:
    """Nothing is visible before `complete`. A session that nobody completes is ended by maintenance."""

    def __init__(self, client: "Client") -> None:
        self._client = client
        self._engine = client._engine

    def begin(self, key: str, *, size: int, **options: Unpack[MultipartOptions]) -> MultipartSession:
        """Reserve room for the whole object, and open a session at one provider."""
        operation, rest = self._client._operation(options)
        with operation as op:
            return multipart.begin(op, key, size=size, **rest)

    def sign_part(
        self,
        upload_id: str,
        part_number: int,
        *,
        size: int | None = None,
        sha256: str | None = None,
        expires_in: int | None = None,
        caller_scope: str | None = None,
        **call: Unpack[CallOptions],
    ) -> PartTicket:
        """A link with which one part of exactly this size can be uploaded without your credentials."""
        with self._engine.operation(**call) as op:
            return multipart.sign_part(
                op, upload_id, part_number, size=size, sha256=sha256, expires_in=expires_in, caller_scope=caller_scope
            )

    def upload_part(
        self,
        upload_id: str,
        part_number: int,
        body: UploadBody,
        *,
        size: int | None = None,
        caller_scope: str | None = None,
        **call: Unpack[CallOptions],
    ) -> PartInfo:
        """Send a part from here. The same number again replaces it. Parts can be sent at the same time.

        Every part has the `part_size` of the session, the last one what is left.
        """
        with self._engine.operation(**call) as op:
            return multipart.upload_part(op, upload_id, part_number, body, size=size, caller_scope=caller_scope)

    def copy_part(
        self,
        upload_id: str,
        part_number: int,
        source: str,
        *,
        start: int | None = None,
        end: int | None = None,
        if_generation: str | None = None,
        caller_scope: str | None = None,
        **call: Unpack[CallOptions],
    ) -> PartInfo:
        """A part from another object on the same target, copied by the provider. It has the size of `upload_part`."""
        with self._engine.operation(**call) as op:
            return multipart.copy_part(
                op,
                upload_id,
                part_number,
                source,
                start=start,
                end=end,
                if_generation=if_generation,
                caller_scope=caller_scope,
            )

    def list_parts(self, upload_id: str, **options: Unpack[ScopeOptions]) -> list[PartInfo]:
        """The parts that were announced, and whether the provider has them."""
        operation, rest = self._client._operation(options)
        with operation as op:
            return multipart.list_parts(op, upload_id, **rest)

    def resume(self, upload_id: str, **options: Unpack[ScopeOptions]) -> tuple[MultipartSession, list[PartInfo]]:
        """The open session and its parts, to go on after a restart."""
        operation, rest = self._client._operation(options)
        with operation as op:
            return multipart.resume(op, upload_id, **rest)

    def complete(self, upload_id: str, **options: Unpack[ScopeOptions]) -> Receipt:
        """Check all parts, join them and publish the object. Can be repeated; the receipt stays the same."""
        operation, rest = self._client._operation(options)
        with operation as op:
            return multipart.complete(op, upload_id, **rest)

    def abort(self, upload_id: str, **options: Unpack[ScopeOptions]) -> TransferStatus:
        """End the session and delete its parts. After this nothing of it can be published."""
        operation, rest = self._client._operation(options)
        with operation as op:
            return multipart.abort(op, upload_id, **rest)


class AsyncMultipart(AsyncNamespace):
    begin = lifted("multipart", Multipart.begin)
    sign_part = lifted("multipart", Multipart.sign_part)
    copy_part = lifted("multipart", Multipart.copy_part)
    list_parts = lifted("multipart", Multipart.list_parts)
    resume = lifted("multipart", Multipart.resume)
    complete = lifted("multipart", Multipart.complete)
    abort = lifted("multipart", Multipart.abort)
    _upload_part = lifted("multipart", Multipart.upload_part)

    async def upload_part(
        self,
        upload_id: str,
        part_number: int,
        body: AsyncUploadBody,
        *,
        size: int | None = None,
        caller_scope: str | None = None,
        **call: Unpack[CallOptions],
    ) -> PartInfo:
        """As `Multipart.upload_part`. The body may also be an async iterable, or a function that returns one."""
        adapted = adapt(body, asyncio.get_running_loop())
        return await self._upload_part(upload_id, part_number, adapted, size=size, caller_scope=caller_scope, **call)
