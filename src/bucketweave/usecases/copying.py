"""Copying an object to another key, or a stored version to its own: always a new generation."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from dataclasses import fields as dataclass_fields
from functools import partial
from typing import Any

from ..catalog import repository as repo
from ..catalog.extensions import Replica
from ..catalog.repository import Transfer
from ..domain import ids
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.jobs import dedupe_key
from ..domain.model import DeleteReceipt, KeyResult, MoveReceipt, Receipt
from ..domain.states import is_what_was_copied
from ..ports import ProviderFailure, Stored
from . import jobs
from .body import Upload
from .engine import Operation
from .generations import Generation, Holder, find_generation, provider_at
from .publish import Evidence
from .read import Download, info_of, open_download
from .remove import delete_route
from .transfers import Admission, Intent
from .write import Failed, Put, answer_again, find_repeated, make_intent, write


class _NoBody:
    """Nothing passes through this process, so only the provider can say what it stored."""

    complete = False
    count = 0
    sha256 = ""
    md5 = None


class _Native(Put):
    """Attempts that ask the provider to copy from an object on the same target."""

    def __init__(
        self, sources: Mapping[str, Replica], op: Operation, intent: Intent, upload: Upload, admission: Admission
    ) -> None:
        super().__init__(op, intent, upload, admission)
        self._sources = sources

    def _attempt(self) -> Evidence | Failed:
        op, target, source = self.op, self.here, self._sources[self.here.provider.fp]
        if op.stopped:
            raise self._give_up("TIMEOUT")
        self.tries += 1
        target.tries += 1
        backend, etag = op.backend(target.provider), source.etag or ""
        answer: Stored | ProviderFailure
        try:
            answer = op.call(
                target.provider,
                "write",
                "copy",
                lambda: backend.copy(source.physical_key, target.key, etag, self.row.content_type),
            )
        except ProviderFailure as failure:
            answer = failure
        op.engine.checkpoint("uploaded")
        if isinstance(answer, ProviderFailure):
            if answer.status in (404, 412):
                raise self._give_up("CONFLICT", answer, "the source was changed or deleted meanwhile")
            return self._failed(target, answer, _NoBody())  # type: ignore[arg-type]
        head = self._head(target)
        if head is None or head.size != self.stored_size:
            return Failed(ProviderFailure("integrity"), other_bytes=True)
        return Evidence(head.etag or answer.etag, answer.version or head.version, self.intent.sha256)


@dataclass(frozen=True, slots=True)
class Request:
    """A copy, move or restore as the caller asked for it, before the source is read."""

    intent: Intent
    given: frozenset[str]
    """What the caller passed instead of taking it from the source."""

    def of(self, holder: Holder) -> Intent:
        taken: dict[str, Any] = {
            "content_type": holder.content_type,
            "metadata": repo.parse_texts(holder.metadata),
            "tags": repo.parse_texts(holder.tags),
        }
        kept = {name: value for name, value in taken.items() if name not in self.given}
        return replace(self.intent, size=holder.size, sha256=holder.sha256, **kept)


def request(
    op: Operation, name: str, key: str, *, source: str | None = None, generation: str | None = None, **fields: Any
) -> Request:
    """`name` is `copy`, `move` or `restore`, and part of the fingerprint."""
    token = fields.get("idempotency_token")
    given = {field: value for field, value in fields.items() if value is not None}
    intent = make_intent(op, "copy", key, 0, **given)
    if token is not None:
        described = {field: given.get(field) for field in ("content_type", "metadata", "tags")}
        document = ids.copy_document(name, key, source=source, source_generation=generation, **described)
        kind = "move" if name == "move" else "copy"
        intent = replace(intent, idem_key=ids.idempotency_key(kind, token), idem_fp=ids.sha256_hex(document))
    return Request(intent, frozenset(given))


def find_earlier(op: Operation, wanted: Request) -> tuple[Receipt, Transfer] | None:
    """What an earlier call with the same token made. Asked before the source is read, which may be gone."""
    found = find_repeated(op, wanted.intent)
    receipt = answer_again(op, *found) if found is not None else None
    return (receipt, found[0]) if found is not None and receipt is not None else None


def copy_generation(op: Operation, found: Generation, wanted: Request, *, allow_transfer: bool) -> Receipt:
    """Write a stored generation under the wanted key. The provider copies it where the source and the new object can
    be on the same target; otherwise its bytes pass through this process, if that is allowed."""
    holder = found.holder
    intent = wanted.of(holder)
    upload = Upload(partial(_reopen, op, found), holder.size)
    sources = {
        copy.target_fp: copy
        for copy in found.healthy
        if copy.etag is not None and (entry := provider_at(op, copy)) and entry.can("copyIfMatch")
    }
    # An encrypted object is bound to its generation, and a new one gets a new data key.
    refusal = None
    if sources and holder.transform is None and op.config.transforms is None:
        near = [copy.provider_id for copy in sources.values()]
        allowed = [entry for entry in near if intent.providers is None or entry in intent.providers]
        native = replace(intent, mode="native-copy", providers=tuple(allowed))
        try:
            return write(op, native, upload, partial(_Native, sources))
        except BucketWeaveError as error:
            if error.code != "NO_ELIGIBLE_PROVIDER" or error.operation_id is not None:
                raise
            refusal = error
    if not allow_transfer:
        hint = "the provider cannot copy it on one target: allow_transfer lets the bytes pass through this process"
        if refusal is not None:
            raise BucketWeaveError("NO_ELIGIBLE_PROVIDER", hint, reasons=refusal.reasons)
        raise BucketWeaveError("UNSUPPORTED", hint)
    missing = None
    try:
        return write(op, intent, upload)
    except BucketWeaveError as error:
        if error.cause != "missing":
            raise
        missing = error
    of = holder.generation
    if op.db.read(lambda tx: find_generation(op, tx, holder.logical_key, of, lock=False)) is None:
        raise BucketWeaveError("CONFLICT", "the source was changed or deleted meanwhile")
    raise missing


def _reopen(op: Operation, found: Generation) -> Download:
    """The object as the application stored it. In an operation of its own, because it is counted separately."""
    reading = Operation(op.engine, max(1, op.remaining()))
    reading.snapshot, reading.config, reading.trusted = op.snapshot, op.config, True
    copies = found.route.copies if found.route is not None else None
    return open_download(reading, found.holder, info_of(found.holder), copies)


def find_source(op: Operation, key: str, generation: str | None = None) -> Generation:
    ids.check_key(key, "source")
    found = op.db.read(lambda tx: find_generation(op, tx, key, lock=False))
    if found is None:
        raise BucketWeaveError("NOT_FOUND")
    if generation not in (None, found.holder.generation):
        raise BucketWeaveError("CONFLICT", "if_source_generation: the source has another generation")
    return found


def copy(
    op: Operation,
    source: str,
    destination: str,
    *,
    if_source_generation: str | None = None,
    metadata: Mapping[str, str] | None = None,
    tags: Mapping[str, str] | None = None,
    content_type: str | None = None,
    allow_transfer: bool = False,
    if_absent: bool = False,
    if_revision: int | None = None,
    idempotency_token: str | None = None,
    providers: Sequence[str] | None = None,
    labels: Mapping[str, str] | None = None,
) -> Receipt:
    ids.check_key(source, "source")
    ids.check_key(destination, "destination")
    op.authorize("copy-source", key=source, target_key=destination)
    op.authorize("copy-destination", key=destination)
    wanted = request(
        op,
        "copy",
        destination,
        source=source,
        generation=if_source_generation,
        metadata=metadata,
        tags=tags,
        content_type=content_type,
        if_absent=if_absent,
        if_revision=if_revision,
        idempotency_token=idempotency_token,
        providers=providers,
        labels=labels,
    )
    earlier = find_earlier(op, wanted)
    if earlier is not None:
        return earlier[0]
    found = find_source(op, source, if_source_generation)
    return copy_generation(op, found, wanted, allow_transfer=allow_transfer)


def move(op: Operation, source: str, destination: str, **options: Any) -> MoveReceipt:
    """Copy, publish, then delete the source if it is still the object that was copied."""
    if source == destination:
        raise invalid_argument("destination", "is the source")
    ids.check_key(source, "source")
    ids.check_key(destination, "destination")
    op.authorize("copy-source", key=source, target_key=destination)
    op.authorize("copy-destination", key=destination)
    op.authorize("delete", key=source)
    generation = options.pop("if_source_generation", None)
    allow_transfer = options.pop("allow_transfer", False)
    wanted = request(op, "move", destination, source=source, generation=generation, **options)
    earlier = find_earlier(op, wanted)
    if earlier is not None:
        receipt, row = earlier
        latest = op.db.read(lambda tx: find_generation(op, tx, source, lock=False))
        if latest is None:
            return _moved(receipt, _untouched(op, source))
        live = latest.route
        assert live is not None
        if not is_what_was_copied(
            given_generation=generation,
            generation=live.generation,
            sha256=live.sha256,
            size=live.size,
            updated_at=live.updated_at,
            copied_sha256=row.sha256,
            copied_size=row.size,
            copy_created_at=row.created_at,
        ):
            return _moved(receipt, _untouched(op, source))
        found = latest
    else:
        found = find_source(op, source, generation)
        receipt = copy_generation(op, found, wanted, allow_transfer=allow_transfer)
    assert found.route is not None
    op.engine.checkpoint("copied")
    refusal = None
    try:
        return _moved(receipt, delete_route(op, source, found.route.revision))
    except BucketWeaveError as error:
        refusal = error
    if refusal.code == "CONFLICT":
        return _moved(receipt, _untouched(op, source))  # replaced since it was read
    raise BucketWeaveError(
        refusal.code, "the copy was made, the source is still there", operation_id=receipt.operation_id
    )


def _untouched(op: Operation, key: str) -> DeleteReceipt:
    """This call deleted nothing: the source was gone already, or is another object now."""
    route = op.db.read(lambda tx: repo.get_route(tx, op.namespace, key))
    return DeleteReceipt(key, False, route.revision if route else 0, "none")


def _moved(receipt: Receipt, source: DeleteReceipt) -> MoveReceipt:
    values = {entry.name: getattr(receipt, entry.name) for entry in dataclass_fields(Receipt)}
    return MoveReceipt(**values, source=source)


# A whole prefix


def start_move_prefix(op: Operation, source: str, destination: str, allow_transfer: bool) -> Any:
    ids.check_key(source, "source")
    ids.check_key(destination, "destination")
    if source.startswith(destination) or destination.startswith(source):
        raise invalid_argument("destination", "must not begin with the source, nor the other way round")
    params = {"allowTransfer": allow_transfer, "from": source, "to": destination}
    return jobs.start(op, "move-prefix", dedupe_key("move-prefix", source=source, destination=destination), params)


def move_prefix_step(turn: jobs.Turn) -> jobs.Step:
    """One object. After a crash the token of the same source generation finds the copy that was made."""
    op, job = turn.op, turn.job
    prefix, target = job.parameters["from"], job.parameters["to"]
    position = job.position
    low, first = (prefix, True) if position is None else (position, False)
    routes = op.db.read(lambda tx: repo.list_live(tx, op.namespace, low, first, 1))
    if not routes or not routes[0].logical_key.startswith(prefix):
        return jobs.Step(finished=True)
    route = routes[0]
    key, moved = route.logical_key, target + route.logical_key.removeprefix(prefix)
    problem = None
    try:
        receipt = move(
            op,
            key,
            moved,
            if_source_generation=route.generation,
            allow_transfer=job.parameters["allowTransfer"],
            if_absent=True,
            idempotency_token=f"{job.id}\n{route.generation}",
        )
    except BucketWeaveError as error:
        if jobs.interrupted(op, error):
            raise
        problem = error.code
    else:
        problem = None if receipt.source.deleted else "CONFLICT"
    turn.results.append(KeyResult(key, moved, "failed" if problem else "moved", problem))
    if problem:
        return jobs.Step(position=key, failed=1)
    return jobs.Step(position=key, done=1, bytes=route.size)
