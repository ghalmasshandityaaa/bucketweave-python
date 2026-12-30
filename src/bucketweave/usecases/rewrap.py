"""Moving encrypted objects from an old key to the current one. The stored bytes stay as they are (SPEC section 12)."""

from dataclasses import replace

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..domain import ids
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import RewrapReport
from ..domain.transform import Descriptor
from . import journal
from .engine import Operation
from .generations import Holder, find_generation, route_revision
from .scrub import next_keys
from .sealing import unwrap_key, wrap_key


def rewrap(op: Operation, from_kid: str | None, *, prefix: str, max_items: int, cursor: str | None) -> RewrapReport:
    """Wrap the data keys with the current key, of all versions too: those of `from_kid`, or all that have another."""
    if from_kid is not None and (not isinstance(from_kid, str) or not from_kid):
        raise invalid_argument("from_kid", "must be a string and not empty")
    if type(max_items) is not int or max_items < 1:
        raise invalid_argument("max_items", "must be an integer from 1")
    if prefix:
        ids.check_key(prefix, "prefix")
    if op.config.transforms is None:
        raise BucketWeaveError("KEY_UNAVAILABLE", "configure transforms.keys")
    position = None if cursor is None else ids.decode_cursor(cursor, op.namespace, prefix, "")
    examined = rewrapped = failed = 0
    while page := next_keys(op, position, prefix):
        for key in page:
            if examined >= max_items or op.stopped:
                following = None if position is None else ids.encode_cursor(op.namespace, prefix, "", position)
                return RewrapReport(examined, rewrapped, failed, following)
            for holder in _sealed_with(op, key, from_kid):
                try:
                    rewrapped += _rewrap_one(op, holder, from_kid)
                except BucketWeaveError as error:
                    if error.code not in ("KEY_UNAVAILABLE", "INTEGRITY", "UNSUPPORTED"):
                        raise
                    failed += 1
            examined += 1
            position = key
    return RewrapReport(examined, rewrapped, failed)


def _sealed_with(op: Operation, key: str, kid: str | None) -> list[Holder]:
    def work(tx: Tx) -> list[Holder]:
        found: dict[str, Holder] = {}
        if "versions" in op.engine.look(tx):
            found = {row.generation: row for row in ext.list_versions(tx, op.namespace, key) if not row.marker}
        route = repo.get_route(tx, op.namespace, key)
        if route is not None and route.live:
            found[route.generation] = route
        return list(found.values())

    holders = op.db.read(work)
    sealed = [holder for holder in holders if holder.transform]
    return [holder for holder in sealed if kid in (None, Descriptor.parse(holder.transform or "").kid)]


def _rewrap_one(op: Operation, holder: Holder, from_kid: str | None) -> bool:
    settings = op.config.transforms
    assert settings is not None
    assert holder.transform is not None
    old = Descriptor.parse(holder.transform)
    dek = unwrap_key(settings, old, op.namespace, holder.generation)
    kid, wdek = wrap_key(settings, dek, op.namespace, holder.generation)
    if kid == old.kid:
        if from_kid is not None:
            raise invalid_argument("from_kid", "is the current key, so there is nothing to move to")
        return False
    text = replace(old, kid=kid, wdek=wdek).text()

    def work(tx: Tx) -> bool:
        now = op.now()
        found = find_generation(op, tx, holder.logical_key, holder.generation)
        active = op.engine.guard_writes(tx)
        if found is None or found.holder.transform != holder.transform:
            return False
        revision = route_revision(op, tx, found)
        if found.route is not None:
            revision += 1
            changed = replace(found.route, transform=text, revision=revision, updated_at=now)
            repo.save_route(tx, changed, found.route)
        if found.version is not None:
            ext.change(tx, found.version, now, transform=text)
        journal.record(
            op,
            tx,
            now,
            active,
            event=None,
            action="maintain",
            key=holder.logical_key,
            revision=revision,
            generation=holder.generation,
            provider_id=holder.provider_id,
            operation_id=None,
            bytes=None,
            details={"kid": kid},
        )
        return True

    return op.db.write(work)
