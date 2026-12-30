"""A directory as a store, for tests, small installations and mounted disks. POSIX only."""

import contextlib
import errno
import hashlib
import os
import re
import stat
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path

from ..domain.config import Provider, Timeouts
from ..ports import Head, Listed, ListedPage, ProviderFailure, Source, Stored, Stream

KEY = re.compile(r"[A-Za-z0-9._/-]+")
CHUNK = 1 << 20
LEFTOVER_S = 3600
TEMPORARY = ".bw-tmp-"
FULL = (errno.ENOSPC, errno.EDQUOT)
GONE = (errno.ENOENT, errno.ENOTDIR)


class FsBackend:
    """Writer, Reader, Deleter, Copier and Inspector of one directory. Files appear complete or not at all.

    Every step into a directory is made from the open one above it without following symbolic links, so a link that
    somebody puts below the root cannot lead outside. Without the root, as when a disk is not mounted, nothing is
    said about any file: that is a failure to connect. Only the first write of all creates it.
    """

    def __init__(self, provider: Provider, timeouts: Timeouts) -> None:
        self._root = provider.endpoint.removeprefix("file://")
        self.is_used: Callable[[], bool] = lambda: False
        """Whether the catalog knows of files here. The engine sets it."""

    @contextmanager
    def _folder(self, key: str, make: bool = False) -> Iterator[tuple[int, str, int]]:
        """The open directory of a key, the name in it, and the open root."""
        *folders, name = _segments(key)
        failure = None
        opened: list[int] = []
        try:
            opened.append(self._open_root(make))
            for folder in folders:
                if make:
                    with contextlib.suppress(FileExistsError):
                        os.mkdir(folder, 0o700, dir_fd=opened[-1])
                        os.fsync(opened[-1])
                opened.append(os.open(folder, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=opened[-1]))
            yield opened[-1], name, opened[0]
        except OSError as error:
            failure = _failure(error)
        finally:
            for descriptor in opened:
                os.close(descriptor)
        if failure is not None:
            raise failure

    def _open_root(self, make: bool = False) -> int:
        try:
            return os.open(self._root, os.O_RDONLY | os.O_DIRECTORY)
        except OSError as error:
            if error.errno not in GONE:
                raise
            failure = ProviderFailure("connect", native=error)
        if make and self._is_new():
            Path(self._root).mkdir(mode=0o700, parents=True, exist_ok=True)
            return os.open(self._root, os.O_RDONLY | os.O_DIRECTORY)
        raise failure

    def _is_new(self) -> bool:
        try:
            return not self.is_used()
        except Exception:
            return False  # nobody knows

    # Writer

    def put(self, key: str, body: bytes | Source, size: int, content_type: str, sha256: str | None) -> Stored:
        with self._folder(key, make=True) as (folder, name, root):
            # The same name every time, so that deleting the key finds what a killed process left.
            temporary = _temporary(key)
            _remove_leftover(root, temporary)
            flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
            try:
                file = os.open(temporary, flags, 0o600, dir_fd=root)
            except FileExistsError as error:
                raise ProviderFailure("connect", native=error) from None  # somebody began just now
            try:
                with open(file, "wb") as out:
                    if isinstance(body, bytes):
                        out.write(body)
                    else:
                        while chunk := body.read(CHUNK):
                            out.write(chunk)
                    out.flush()
                    os.fsync(out.fileno())
                    etag = _etag(os.fstat(out.fileno()))
                # Unlike a rename, a link fails when the name is taken.
                os.link(temporary, name, src_dir_fd=root, dst_dir_fd=folder, follow_symlinks=False)
            finally:
                with contextlib.suppress(FileNotFoundError):  # the key was deleted meanwhile
                    os.unlink(temporary, dir_fd=root)
            os.fsync(folder)
        return Stored(etag)

    # Reader

    def get(self, key: str, first: int, last: int | None, version: str | None) -> Stream:
        with self._folder(key) as (folder, name, _):
            file = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=folder)
            os.lseek(file, first, os.SEEK_SET)
            return _File(file, None if last is None else last - first + 1)
        raise AssertionError  # the context manager has raised

    def head(self, key: str, version: str | None) -> Head | None:
        if key.rpartition("/")[2].startswith(TEMPORARY):
            return None  # it is no object, and may be one in a moment
        try:
            with self._folder(key) as (folder, name, _):
                found = os.stat(name, dir_fd=folder, follow_symlinks=False)
        except ProviderFailure as failure:
            if failure.failure_class == "missing":
                return None
            raise
        return Head(found.st_size, etag=_etag(found)) if stat.S_ISREG(found.st_mode) else None

    # Deleter

    def delete(self, key: str, version: str | None) -> None:
        _segments(key)
        root, failed = self._open_root(), None
        try:
            os.unlink(_temporary(key), dir_fd=root)
        except FileNotFoundError:
            pass
        except OSError as error:
            failed = _failure(error)
        finally:
            os.close(root)
        if failed is not None:
            raise failed
        try:
            with self._folder(key) as (folder, name, _):
                os.unlink(name, dir_fd=folder)
                os.fsync(folder)
        except ProviderFailure as failure:
            if failure.failure_class != "missing":
                raise

    def versions(self, key: str) -> list[str]:
        return []

    # Copier

    def copy(self, source: str, target: str, if_match: str, content_type: str) -> Stored:
        try:
            stream = self.get(source, 0, None, None)
        except ProviderFailure as failure:
            missing = failure
        else:
            try:
                assert isinstance(stream, _File)
                if stream.etag != if_match:
                    raise ProviderFailure("invalid", status=412)
                return self.put(target, stream, -1, content_type, None)
            finally:
                stream.close()
        raise ProviderFailure("invalid", status=404) if missing.failure_class == "missing" else missing

    # Inspector

    def list(self, prefix: str, after: str, limit: int) -> ListedPage:
        """Files whose names cannot be keys of this store are left out."""
        os.close(self._open_root())
        found = []
        for folder, folders, names in os.walk(self._root):
            here = os.path.relpath(folder, self._root)
            below = "" if here == "." else f"{here}/"
            folders[:] = [name for name in folders if _may_hold(f"{below}{name}/", prefix)]
            found += [
                key
                for name in names
                if (key := f"{below}{name}").startswith(prefix)
                and key > after
                and not name.startswith(TEMPORARY)
                and KEY.fullmatch(key)
            ]
        # shortcut: every page walks the tree below the prefix again, fine up to some 100000 files.
        items: list[Listed] = []
        for key in sorted(found):
            if len(items) == limit:
                return ListedPage(tuple(items), True)
            head = self.head(key, None)
            if head is not None:
                items.append(Listed(key, head.size, head.etag))
        return ListedPage(tuple(items), False)


class _File:
    def __init__(self, file: int, left: int | None) -> None:
        self._file = open(file, "rb")  # noqa: SIM115 - closed by the reader
        self._left = left
        found = os.fstat(file)
        self.etag, self.total = _etag(found), found.st_size

    def read(self, size: int = -1, /) -> bytes:
        if self._left is not None:
            size = self._left if size < 0 else min(size, self._left)
        chunk = self._file.read(size)
        if self._left is not None:
            self._left -= len(chunk)
        return chunk

    def close(self) -> None:
        self._file.close()


def supported() -> bool:
    return os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW")


def _segments(key: str) -> list[str]:
    segments = key.split("/")
    if KEY.fullmatch(key) is None or {"", ".", ".."} & set(segments):
        raise ProviderFailure("invalid", status=400)
    return segments


def _temporary(key: str) -> str:
    return TEMPORARY + hashlib.sha256(key.encode()).hexdigest()


def _remove_leftover(root: int, temporary: str) -> None:
    """Of a killed process, when it is so old that nobody can still be writing it."""
    try:
        age = time.time() - os.stat(temporary, dir_fd=root, follow_symlinks=False).st_mtime
        if age > LEFTOVER_S:
            os.unlink(temporary, dir_fd=root)
            return
    except FileNotFoundError:
        return
    raise ProviderFailure("connect")  # nothing was sent, and it can be tried again


def _may_hold(folder: str, prefix: str) -> bool:
    return folder.startswith(prefix) or prefix.startswith(folder)


def _etag(found: os.stat_result) -> str:
    """Files are never written again, so what the file system says of one identifies its content."""
    return f'"{found.st_ino:x}-{found.st_mtime_ns:x}-{found.st_size:x}"'


def _failure(error: OSError) -> ProviderFailure:
    if error.errno in GONE:
        return ProviderFailure("missing", status=404, native=error)
    if error.errno == errno.EEXIST:
        return ProviderFailure("invalid", status=412, native=error)
    if error.errno == errno.ELOOP:
        return ProviderFailure("invalid", status=400, native=error)
    if error.errno in FULL:
        return ProviderFailure("quota", status=507, native=error)
    if error.errno in (errno.EACCES, errno.EPERM, errno.EROFS):
        return ProviderFailure("auth", status=403, native=error)
    return ProviderFailure("transient", native=error)
