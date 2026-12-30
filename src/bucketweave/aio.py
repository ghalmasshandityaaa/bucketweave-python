"""The client for asyncio: the same engine, in worker threads of its own.

Cancelling a call never blocks the event loop and never kills a thread. The awaiting task gets `CancelledError` at
once, and the thread is told to stop. It does so before the next request, at the next chunk of a body, or in a retry
pause; a transaction or an answer that is under way is finished first. What is left behind is always recoverable:

- not started yet: nothing happened;
- before the upload was accepted: the transfer ends as `aborted`, or `retryable` with an idempotency token, and its
  bytes are left to maintenance;
- after the upload was accepted: the write is published as if nobody had cancelled.

Which one it was is found with the idempotency token, or with `head`, or by `transfer_status`.
"""

import asyncio
import contextvars
import threading
from collections.abc import AsyncIterable, AsyncIterator, Callable, Coroutine, Iterator, Sequence
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from functools import partial
from typing import TYPE_CHECKING, Any, Concatenate, ParamSpec, TypeVar, Unpack, cast

from .client import Client
from .domain.config import ClientConfig, parse_config
from .domain.errors import BucketWeaveError
from .domain.model import (
    DeleteReceipt,
    DownloadTicket,
    Inspection,
    Location,
    MaintenanceReport,
    ObjectInfo,
    Page,
    ProviderHealth,
    ReadDecision,
    Receipt,
    TransferStatus,
    UploadTicket,
    Usage,
    WriteDecision,
)
from .options import (
    CallOptions,
    CleanupOptions,
    DeleteOptions,
    ExplainWriteOptions,
    GetOptions,
    HeadOptions,
    HealthOptions,
    ListOptions,
    PresignGetOptions,
    PresignPutOptions,
    PutOptions,
    ScopeOptions,
)
from .usecases.body import Stopped, UploadBody
from .usecases.engine import CANCEL, CancelToken
from .usecases.read import CHUNK, Download

if TYPE_CHECKING:
    from .extensions.admin import AsyncAdmin
    from .extensions.audit import AsyncAudit
    from .extensions.catalog import AsyncCatalog
    from .extensions.copies import AsyncCopies
    from .extensions.drain import AsyncDrain
    from .extensions.imports import AsyncImports
    from .extensions.jobs import AsyncJobs
    from .extensions.lifecycle import AsyncLifecycle
    from .extensions.metrics import AsyncMetrics
    from .extensions.multipart import AsyncMultipart
    from .extensions.outbox import AsyncOutbox
    from .extensions.portability import AsyncPortability
    from .extensions.replicas import AsyncReplicas, AsyncScrub
    from .extensions.transforms import AsyncCache, AsyncTransforms
    from .extensions.versions import AsyncRetention, AsyncVersions

P = ParamSpec("P")
T = TypeVar("T")
MAX_THREADS = 32
AsyncUploadBody = UploadBody | AsyncIterable[bytes] | Callable[[], AsyncIterable[bytes]]


class AsyncDownload:
    """The bytes of one generation: iterate over it with `async for`, `await read()`, or use it with `async with`."""

    def __init__(self, client: "AsyncClient", download: Download) -> None:
        self._client = client
        self._download = download
        self.info = download.info
        self.start = download.start
        self.length = download.length

    async def __aenter__(self) -> "AsyncDownload":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        try:
            while chunk := await self.read(CHUNK):
                yield chunk
        finally:
            await self.aclose()

    async def read(self, size: int = -1) -> bytes:
        """Up to `size` bytes, everything that is left for -1, and `b""` at the end.

        A cancelled read stops at the next chunk and closes the download, because nobody knows which bytes were lost.
        """
        try:
            return await self._client._run(lambda _: self._download.close(), self._download.read, size)
        except asyncio.CancelledError:
            self._download.cancel()
            raise

    async def aclose(self) -> None:
        await self._client._run(None, self._download.close)


class AsyncNamespace:
    """The base of `client.versions` and the others on `AsyncClient`."""

    def __init__(self, client: "AsyncClient") -> None:
        self._client = client


def lifted(
    namespace: str, method: Callable[Concatenate[Any, P], T]
) -> Callable[Concatenate[Any, P], Coroutine[Any, Any, T]]:
    """The method of a namespace of `Client`, for the same namespace of `AsyncClient`."""

    async def call(self: Any, /, *args: P.args, **kwargs: P.kwargs) -> T:
        client: AsyncClient = self._client

        def run() -> T:
            return method(getattr(client._open(), namespace), *args, **kwargs)

        return await client._run(None, run)

    call.__name__, call.__doc__ = method.__name__, method.__doc__
    return call


class AsyncClient:
    """`Client` for asyncio. It opens with the first call, or with `async with`.

    At most `max_threads` calls run at a time; others wait for a free thread without blocking the event loop.
    """

    def __init__(self, config: ClientConfig, *, max_threads: int = MAX_THREADS) -> None:
        parse_config(config)
        self._config = config
        self._threads = ThreadPoolExecutor(max_threads, thread_name_prefix="bucketweave")
        self._lock = threading.Lock()
        self._sync: Client | None = None
        self._closed = False

    async def __aenter__(self) -> "AsyncClient":
        await self._run(None, self._open)
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def _open(self) -> Client:
        with self._lock:
            if self._closed:
                raise BucketWeaveError("CLOSED")
            if self._sync is None:
                self._sync = Client(self._config)
            return self._sync

    async def _run(
        self, abandon: Callable[[T], object] | None, function: Callable[P, T], *args: P.args, **kwargs: P.kwargs
    ) -> T:
        """Run in a worker thread. `abandon` gets a result that nobody waits for any more."""
        if self._closed and function != self._shut:
            raise BucketWeaveError("CLOSED")
        token = CancelToken()
        context = contextvars.copy_context()
        context.run(CANCEL.set, token)
        future: Future[T] = self._threads.submit(context.run, partial(function, *args, **kwargs))
        try:
            return await asyncio.wrap_future(future)
        except asyncio.CancelledError:
            token.cancel()
            if abandon is not None:

                def give_back(done: Future[T]) -> None:
                    if not done.cancelled() and done.exception() is None:
                        abandon(done.result())

                future.add_done_callback(give_back)
            raise

    async def _call(self, name: str, *args: Any, abandon: Callable[[Any], object] | None = None, **options: Any) -> Any:
        def call() -> Any:
            return getattr(self._open(), name)(*args, **options)

        return await self._run(abandon, call)

    # Objects

    async def put(self, key: str, body: AsyncUploadBody, **options: Unpack[PutOptions]) -> Receipt:
        """As `Client.put`. The body may also be an async iterable, or a function that returns one."""
        loop = asyncio.get_running_loop()
        receipt: Receipt = await self._call("put", key, adapt(body, loop), **options)
        return receipt

    async def get(self, key: str, **options: Unpack[GetOptions]) -> AsyncDownload:
        download: Download = await self._call("get", key, abandon=lambda opened: opened.close(), **options)
        return AsyncDownload(self, download)

    async def head(self, key: str, **options: Unpack[HeadOptions]) -> ObjectInfo:
        info: ObjectInfo = await self._call("head", key, **options)
        return info

    async def exists(self, key: str, **options: Unpack[CallOptions]) -> bool:
        found: bool = await self._call("exists", key, **options)
        return found

    async def delete(self, key: str, **options: Unpack[DeleteOptions]) -> DeleteReceipt:
        receipt: DeleteReceipt = await self._call("delete", key, **options)
        return receipt

    async def list(self, **options: Unpack[ListOptions]) -> Page:
        page: Page = await self._call("list", **options)
        return page

    async def locate(self, key: str, **options: Unpack[CallOptions]) -> Location:
        location: Location = await self._call("locate", key, **options)
        return location

    # Links and direct upload

    async def presign_get(self, key: str, **options: Unpack[PresignGetOptions]) -> DownloadTicket:
        ticket: DownloadTicket = await self._call("presign_get", key, **options)
        return ticket

    async def presign_put(self, key: str, *, size: int, **options: Unpack[PresignPutOptions]) -> UploadTicket:
        ticket: UploadTicket = await self._call("presign_put", key, size=size, **options)
        return ticket

    async def complete_upload(self, upload_id: str, **options: Unpack[ScopeOptions]) -> Receipt:
        receipt: Receipt = await self._call("complete_upload", upload_id, **options)
        return receipt

    async def abort_upload(self, upload_id: str, **options: Unpack[ScopeOptions]) -> TransferStatus:
        status: TransferStatus = await self._call("abort_upload", upload_id, **options)
        return status

    async def transfer_status(self, operation_id: str, **options: Unpack[ScopeOptions]) -> TransferStatus:
        status: TransferStatus = await self._call("transfer_status", operation_id, **options)
        return status

    # Insight

    async def usage(self, **options: Unpack[CallOptions]) -> Usage:
        usage: Usage = await self._call("usage", **options)
        return usage

    async def health(self, **options: Unpack[HealthOptions]) -> Sequence[ProviderHealth]:
        health: Sequence[ProviderHealth] = await self._call("health", **options)
        return health

    async def explain_write(self, key: str, *, size: int, **options: Unpack[ExplainWriteOptions]) -> WriteDecision:
        decision: WriteDecision = await self._call("explain_write", key, size=size, **options)
        return decision

    async def explain_read(self, key: str, **options: Unpack[CallOptions]) -> ReadDecision:
        decision: ReadDecision = await self._call("explain_read", key, **options)
        return decision

    async def inspect(self, **options: Unpack[CallOptions]) -> Inspection:
        inspection: Inspection = await self._call("inspect", **options)
        return inspection

    # Upkeep

    async def run_maintenance(self, **options: Unpack[CleanupOptions]) -> MaintenanceReport:
        report: MaintenanceReport = await self._call("run_maintenance", **options)
        return report

    async def cleanup(self, **options: Unpack[CleanupOptions]) -> MaintenanceReport:
        report: MaintenanceReport = await self._call("cleanup", **options)
        return report

    async def migrate(self, *features: str, **options: Unpack[CallOptions]) -> None:
        await self._call("migrate", *features, **options)

    async def reload(self, config: ClientConfig, **options: Unpack[CallOptions]) -> None:
        await self._call("reload", config, **options)

    # Extensions

    @property
    def versions(self) -> "AsyncVersions":
        from .extensions.versions import AsyncVersions

        return AsyncVersions(self)

    @property
    def retention(self) -> "AsyncRetention":
        from .extensions.versions import AsyncRetention

        return AsyncRetention(self)

    @property
    def replicas(self) -> "AsyncReplicas":
        from .extensions.replicas import AsyncReplicas

        return AsyncReplicas(self)

    @property
    def scrub(self) -> "AsyncScrub":
        from .extensions.replicas import AsyncScrub

        return AsyncScrub(self)

    @property
    def multipart(self) -> "AsyncMultipart":
        from .extensions.multipart import AsyncMultipart

        return AsyncMultipart(self)

    @property
    def copies(self) -> "AsyncCopies":
        from .extensions.copies import AsyncCopies

        return AsyncCopies(self)

    @property
    def transforms(self) -> "AsyncTransforms":
        from .extensions.transforms import AsyncTransforms

        return AsyncTransforms(self)

    @property
    def cache(self) -> "AsyncCache":
        from .extensions.transforms import AsyncCache

        return AsyncCache(self)

    @property
    def jobs(self) -> "AsyncJobs":
        from .extensions.jobs import AsyncJobs

        return AsyncJobs(self)

    @property
    def outbox(self) -> "AsyncOutbox":
        from .extensions.outbox import AsyncOutbox

        return AsyncOutbox(self)

    @property
    def audit(self) -> "AsyncAudit":
        from .extensions.audit import AsyncAudit

        return AsyncAudit(self)

    @property
    def metrics(self) -> "AsyncMetrics":
        from .extensions.metrics import AsyncMetrics

        return AsyncMetrics(self)

    @property
    def admin(self) -> "AsyncAdmin":
        from .extensions.admin import AsyncAdmin

        return AsyncAdmin(self)

    @property
    def catalog(self) -> "AsyncCatalog":
        from .extensions.catalog import AsyncCatalog

        return AsyncCatalog(self)

    @property
    def imports(self) -> "AsyncImports":
        from .extensions.imports import AsyncImports

        return AsyncImports(self)

    @property
    def portability(self) -> "AsyncPortability":
        from .extensions.portability import AsyncPortability

        return AsyncPortability(self)

    @property
    def lifecycle(self) -> "AsyncLifecycle":
        from .extensions.lifecycle import AsyncLifecycle

        return AsyncLifecycle(self)

    @property
    def drain(self) -> "AsyncDrain":
        from .extensions.drain import AsyncDrain

        return AsyncDrain(self)

    async def aclose(self) -> None:
        """Close what the client opened. Threads that still finish a cancelled call are not waited for."""
        if self._closed:
            return
        self._closed = True
        await self._run(None, self._shut)
        self._threads.shutdown(wait=False)

    def _shut(self) -> None:
        with self._lock:
            if self._sync is not None:
                self._sync.close()


def adapt(body: AsyncUploadBody, loop: asyncio.AbstractEventLoop) -> UploadBody:
    """Give the worker thread a body it can read, whatever kind it is."""
    if isinstance(body, AsyncIterable):
        return _Bridge(body, loop)
    if callable(body) and not hasattr(body, "read"):
        factory = body

        def reopen() -> Any:
            made = factory()
            return _Bridge(made, loop) if isinstance(made, AsyncIterable) else made

        return reopen
    return cast(UploadBody, body)


class _Bridge:
    """Pulls the chunks of an async iterable from another thread. Each waits for the event loop, never the reverse."""

    def __init__(self, source: AsyncIterable[bytes], loop: asyncio.AbstractEventLoop) -> None:
        self._source = source
        self._loop = loop

    def __iter__(self) -> Iterator[bytes]:
        iterator = aiter(self._source)
        token = CANCEL.get()
        assert token is not None
        while True:
            pull = _next(iterator)
            try:
                future = asyncio.run_coroutine_threadsafe(pull, self._loop)
            except RuntimeError:  # the loop is closed
                pull.close()
                raise Stopped from None
            # Without this a loop that has stopped would leave the thread waiting for good.
            token.on_cancel(future.cancel)
            try:
                chunk = future.result()
            except CancelledError:
                raise Stopped from None
            finally:
                token.forget(future.cancel)
            if chunk is None:
                return
            yield chunk


async def _next(iterator: AsyncIterator[bytes]) -> bytes | None:
    try:
        return await anext(iterator)
    except StopAsyncIteration:
        return None
