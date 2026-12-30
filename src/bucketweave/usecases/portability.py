"""Objects in and out of a namespace: export, import, and a one-way sync between two clients (EXTENSIONS 11)."""

import os
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import suppress
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..catalog import repository as repo
from ..catalog.repository import Route
from ..domain import ids
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.jobs import dedupe_key, is_name
from ..domain.model import ExportedObject, ExportReport, ImportReport, KeyResult
from . import jobs, journal
from .body import Upload, UploadBody
from .engine import Engine, Operation
from .read import CHUNK, Download, info_of, open_download
from .write import make_intent, write

if TYPE_CHECKING:
    from _typeshed import StrPath

ORIGIN_KEY = "bw-origin"
BINARY = getattr(os, "O_BINARY", 0)
PAGE = 100
Sink = Callable[[ExportedObject, Download], object]


def _manifest(route: Route) -> ExportedObject:
    return ExportedObject(
        key=route.logical_key,
        generation=route.generation,
        revision=route.revision,
        size=route.size,
        content_type=route.content_type,
        metadata=repo.parse_texts(route.metadata),
        tags=repo.parse_texts(route.tags),
        created_at=route.created_at,
        sha256=route.sha256,
    )


def _reading(op: Operation) -> Operation:
    """An operation of its own for one download, which is paced by its reader."""
    made = Operation(op.engine, op.timeout_ms, op.principal, op.attributes)
    made.trusted = op.trusted
    return made


def _open(op: Operation, route: Route) -> tuple[Route, Download] | None:
    """The object as it is now. None when it was deleted since `route` was read."""
    while True:
        try:
            return route, open_download(_reading(op), route, info_of(route), route.copies)
        except BucketWeaveError as error:
            if error.cause != "missing":
                raise
            failed = error
        latest = op.db.read(lambda tx, key=route.logical_key: repo.get_route(tx, op.namespace, key))  # type: ignore[misc]
        if latest is None or not latest.live:
            return None
        if latest.generation == route.generation:
            raise failed
        route = latest


# Export


def export(op: Operation, sink: Sink, *, prefix: str, after: str | None, max_objects: int | None) -> ExportReport:
    if prefix:
        ids.check_key(prefix, "prefix")
    if not callable(sink):
        raise invalid_argument("sink", "must be a function of the manifest entry and the stream")
    op.authorize("export", prefix=prefix)
    outcome = "failed"
    try:
        report = _export(op, sink, prefix, after, max_objects)
        outcome = "ok"
        return report
    finally:  # objects may have left before it failed
        journal.note(op, action="export", outcome=outcome)


def _export(op: Operation, sink: Sink, prefix: str, after: str | None, max_objects: int | None) -> ExportReport:
    count = size = 0
    position = after
    while True:
        routes = _live_after(op, prefix, position)
        if not routes:
            return ExportReport(count, size, position, True)
        for route in routes:
            if op.cancelled or (max_objects is not None and count >= max_objects):
                return ExportReport(count, size, position, False)
            found = _open(op, route)
            if found is not None:
                current, download = found
                with download:
                    sink(_manifest(current), download)
                    if download.read(1):
                        raise invalid_argument("sink", "must read every object to its end")
                count, size = count + 1, size + current.size
            position = route.logical_key


def _live_after(op: Operation, prefix: str, after: str | None) -> list[Route]:
    low, inclusive = (prefix, True) if after is None or after < prefix else (after, False)
    routes = op.db.read(lambda tx: repo.list_live(tx, op.namespace, low, inclusive, PAGE))
    return [route for route in routes if route.logical_key.startswith(prefix)]


class ExportFolder:
    """A directory as the sink of an export and the source of an import: `manifest.ndjson` and one file per object."""

    def __init__(self, path: "StrPath") -> None:
        self._path = Path(path)

    def __call__(self, entry: ExportedObject, stream: Any) -> None:
        folder = self._path / "objects"
        folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        name = folder / entry.generation
        temporary = name.with_suffix(".part")
        try:
            with open(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | BINARY, 0o600), "wb") as file:
                while chunk := stream.read(CHUNK):
                    file.write(chunk)
                file.flush()
                os.fsync(file.fileno())
            temporary.replace(name)
        finally:
            with suppress(FileNotFoundError):
                temporary.unlink()
        # The line comes after the bytes, so what the manifest names is there.
        with open(self._path / "manifest.ndjson", "a", encoding="utf-8", newline="\n") as manifest:
            manifest.write(entry.line)

    def __iter__(self) -> Iterator[tuple[ExportedObject, Callable[[], Any]]]:
        latest = {}
        with open(self._path / "manifest.ndjson", encoding="utf-8") as manifest:
            for line in manifest:
                entry = ExportedObject.parse(line)
                latest[entry.key] = entry  # an export that went on twice names a key again
        for entry in latest.values():
            if ids.OPERATION_ID.fullmatch(entry.generation) is None:
                raise ValueError("manifest: a generation is not one")  # it becomes a file name
            yield entry, partial((self._path / "objects" / entry.generation).open, "rb")


# Import


def import_objects(op: Operation, items: Iterable[tuple[Any, UploadBody]]) -> ImportReport:
    imported = unchanged = 0
    failed = []
    op.origin = "import"
    for given, body in items:
        entry = _entry(given)
        op.renew_deadline()
        try:
            op.authorize("write", key=entry.key)
            if _is_there(op, entry):
                unchanged += 1
                continue
            intent = make_intent(
                op,
                "put",
                entry.key,
                entry.size,
                content_type=entry.content_type,
                metadata=entry.metadata,
                tags=entry.tags,
                sha256=entry.sha256,
                if_absent=True,
            )
            write(op, intent, Upload(body, entry.size))
            imported += 1
        except BucketWeaveError as error:
            if error.code in ("CATALOG_UNAVAILABLE", "CLOSED"):
                raise
            failed.append(KeyResult(entry.key, entry.key, "failed", error.code))
        if op.cancelled:
            break
    return ImportReport(imported, unchanged, tuple(failed))


def _entry(given: Any) -> ExportedObject:
    if isinstance(given, ExportedObject):
        return given
    try:
        return ExportedObject.parse(given if isinstance(given, str | bytes) else ids.canonical_json(given))
    except (KeyError, TypeError, ValueError):
        pass
    raise invalid_argument("items", "must be pairs of a manifest line and a body")


def _is_there(op: Operation, entry: ExportedObject) -> bool:
    route = op.db.read(lambda tx: repo.get_route(tx, op.namespace, entry.key))
    return (
        route is not None
        and route.live
        and entry.sha256 is not None
        and (route.sha256, route.size, route.content_type) == (entry.sha256, entry.size, entry.content_type)
        and repo.parse_texts(route.metadata) == entry.metadata
        and repo.parse_texts(route.tags) == entry.tags
    )


# Sync


def sync(
    op: Operation,
    source: Engine,
    source_call: Mapping[str, Any],
    *,
    name: str,
    conflict: str,
    max_objects: int,
    max_bytes: int | None,
) -> jobs.Turn:
    if not is_name(name):
        raise invalid_argument("name", "must match ^[a-z0-9][a-z0-9_-]{0,62}$")
    if conflict not in ("skip", "fail"):
        raise invalid_argument("conflict", "must be skip or fail")
    same = source.namespace == op.namespace and source.snapshot.config.database == op.config.database
    if source is op.engine or (same and "handle" not in op.config.database):
        raise invalid_argument("source", "is the same namespace")
    op.authorize("maintain")
    for action in ("write", "copy-destination"):
        op.authorize(action, prefix="")
    params = {"conflict": conflict, "name": name, "source": source.namespace}
    job = jobs.start(op, "sync", dedupe_key("sync", name=name), params)

    def step(turn: jobs.Turn) -> jobs.Step:
        with source.operation(**source_call) as reading:
            reading.authorize("export", prefix="")
            return _sync_step(turn, reading, conflict)

    return jobs.run(op, job, handler=step, max_items=max_objects, max_bytes=max_bytes, max_ms=max(1, op.remaining()))


def _sync_step(turn: jobs.Turn, reading: Operation, conflict: str) -> jobs.Step:
    """The next objects, up to the first one that is copied."""
    op, position, skipped = turn.op, turn.job.position, 0
    routes = _live_after(reading, "", position)
    for route in routes:
        key = route.logical_key
        what, revision = _compare(op, reading.namespace, route)
        problem = None
        if what == "conflict":
            if conflict == "fail":
                if skipped:  # keep what was passed, and meet this key again in the next step
                    return jobs.Step(position, skipped=skipped)
                raise BucketWeaveError("CONFLICT", "the target has a change of its own")
            problem = "CONFLICT"
        elif what == "copy":
            try:
                size = _sync_one(turn, reading, route, revision)
            except BucketWeaveError as error:
                if jobs.interrupted(op, error):
                    if skipped:  # keep what was passed, and meet this key again in the next step
                        return jobs.Step(position, skipped=skipped)
                    raise
                problem = error.code
            else:
                turn.results.append(KeyResult(key, key, "copied", None))
                return jobs.Step(key, done=1, skipped=skipped, bytes=size)
        position = key
        if problem is not None:
            turn.results.append(KeyResult(key, key, "skipped" if what == "conflict" else "failed", problem))
            if what == "copy":
                return jobs.Step(position, failed=1, skipped=skipped)
        skipped += 1
        if skipped >= turn.items:
            return jobs.Step(position, skipped=skipped)
    return jobs.Step(position, skipped=skipped, finished=len(routes) < PAGE)


def _compare(op: Operation, source: str, route: Route) -> tuple[str, int | None]:
    """`copy`, `same`, `own` (it came from here) or `conflict`, and the revision that may be replaced."""
    if repo.parse_texts(route.metadata).get(ORIGIN_KEY, "").partition(":")[0] == op.namespace:
        return "own", None
    there = op.db.read(lambda tx: repo.get_route(tx, op.namespace, route.logical_key))
    if there is None or not there.live:
        return "copy", None
    origin, _, generation = repo.parse_texts(there.metadata).get(ORIGIN_KEY, "").partition(":")
    if origin != source:
        return "conflict", None
    return ("same", None) if generation == route.generation else ("copy", there.revision)


def _sync_one(turn: jobs.Turn, reading: Operation, route: Route, revision: int | None) -> int:
    op = turn.op
    op.renew_deadline()
    intent = make_intent(
        op,
        "copy",
        route.logical_key,
        route.size,
        content_type=route.content_type,
        metadata={**repo.parse_texts(route.metadata), ORIGIN_KEY: f"{reading.namespace}:{route.generation}"},
        tags=repo.parse_texts(route.tags),
        sha256=route.sha256,
        if_absent=revision is None,
        if_revision=revision,
    )

    def body() -> Download:
        return open_download(_reading(reading), route, info_of(route), route.copies)

    write(op, intent, Upload(body, route.size))
    return route.size
