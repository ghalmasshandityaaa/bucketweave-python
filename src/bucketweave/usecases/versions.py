"""History of a key, and what protects it: versions, retention and legal hold (EXTENSIONS sections 1 and 2)."""

from collections.abc import Mapping
from typing import Any

from ..catalog import extensions as ext
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.extensions import Version
from ..catalog.repository import Transfer
from ..domain import ids
from ..domain.errors import BucketWeaveError, invalid_argument
from ..domain.model import DeleteReceipt, ObjectInfo, PurgeReport, Receipt, VersionInfo
from ..ports import ProviderFailure
from . import journal
from .copying import copy_generation, find_earlier, request
from .engine import Operation, failure_error
from .generations import Generation, check_removable, discard, find_generation, provider_at, route_revision
from .read import Download, Range, check_range, info_of, open_download
from .remove import sweep_all

STATE = "meta:versions"
MODES = ("governance", "compliance")


def switch(op: Operation, state: str) -> None:
    """`enabled` or `suspended`, for the whole namespace."""
    op.engine.activate("versions")

    def work(tx: Tx) -> None:
        now = op.now()
        before = repo.lock_cursor(tx, op.namespace, STATE, now)
        active = op.engine.guard_writes(tx)
        if before == state:
            return
        repo.set_cursor(tx, op.namespace, STATE, state, now)
        what = "enable-versions" if state == "enabled" else "suspend-versions"
        journal.record(op, tx, now, active, event=None, action="admin", details={"change": what})

    op.db.write(work)


def described(version: Version, current: bool) -> VersionInfo:
    return VersionInfo(
        key=version.logical_key,
        generation=version.generation,
        revision=version.revision,
        kind=version.kind,
        current=current,
        size=version.size,
        content_type=version.content_type,
        metadata=repo.parse_texts(version.metadata),
        tags=repo.parse_texts(version.tags),
        created_at=version.created_at,
        sha256=version.sha256,
        noncurrent_at=version.noncurrent_at,
        retention_mode=version.retention_mode,
        retain_until=version.retain_until,
        legal_hold=bool(version.legal_hold),
    )


def list_versions(op: Operation, key: str, *, limit: int, before_revision: int | None) -> list[VersionInfo]:
    """Newest first. An object that is older than the feature is listed as it is."""
    ids.check_key(key)
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise invalid_argument("limit", "must be an integer from 1 to 1000")
    if before_revision is not None and (type(before_revision) is not int or not 0 <= before_revision < 2**63):
        raise invalid_argument("before_revision", "must be the revision of a version")

    def work(tx: Tx) -> list[VersionInfo]:
        route = repo.get_route(tx, op.namespace, key)
        rows = []
        if "versions" in op.engine.look(tx):
            rows = ext.list_versions(tx, op.namespace, key, before_revision, limit)
        live = route is not None and route.live
        listed = [described(row, live and route is not None and row.generation == route.generation) for row in rows]
        if route is not None and live and (before_revision is None or route.revision < before_revision):
            known = ext.get_version(tx, op.namespace, route.generation) if "versions" in op.engine.look(tx) else None
            if known is None:
                listed.insert(0, described(ext.version_of(route), True))
        return listed[:limit]

    return op.db.read(work)


def check_generation(key: str, generation: str) -> None:
    ids.check_key(key)
    if not isinstance(generation, str) or ids.OPERATION_ID.fullmatch(generation) is None:
        raise invalid_argument("generation", "must be 32 lowercase hex digits")


def find(op: Operation, key: str, generation: str) -> Generation:
    check_generation(key, generation)
    found = op.db.read(lambda tx: find_generation(op, tx, key, generation, lock=False))
    if found is None:
        raise BucketWeaveError("NOT_FOUND")
    return found


def head_version(op: Operation, key: str, generation: str) -> ObjectInfo:
    return info_of(find(op, key, generation).holder)


def get_version(
    op: Operation, key: str, generation: str, start: int | None, end: int | None, suffix: int | None
) -> Download:
    asked: Range | None = check_range(start, end, suffix)
    found = find(op, key, generation)
    copies = found.route.copies if found.route is not None else None
    return open_download(op, found.holder, info_of(found.holder), copies, asked)


def restore(op: Operation, key: str, generation: str, idempotency_token: str | None) -> Receipt:
    """Make an old version current again, as a new generation. The old row stays."""
    check_generation(key, generation)
    wanted = request(op, "restore", key, generation=generation, idempotency_token=idempotency_token)
    earlier = find_earlier(op, wanted)
    if earlier is not None:
        return earlier[0]
    found = find(op, key, generation)
    if found.route is not None:
        raise BucketWeaveError("CONFLICT", "the version is the current one")
    op.publishes = "object.restored"
    return copy_generation(op, found, wanted, allow_transfer=True)


# Removing


def remove_version(op: Operation, key: str, generation: str) -> DeleteReceipt:
    """Delete one version for good. The caller has authorised it."""

    def work(tx: Tx) -> tuple[Version, tuple[Transfer, ...], int]:
        now = op.now()
        route = repo.get_route(tx, op.namespace, key, lock=True)
        active = op.engine.guard_writes(tx)
        row = ext.get_version(tx, op.namespace, generation) if "versions" in active else None
        current = route is not None and route.live and route.generation == generation
        if current:
            raise BucketWeaveError("CONFLICT", "the version is the current one: delete the key first")
        if row is None or row.logical_key != key:
            raise BucketWeaveError("NOT_FOUND")
        cleanups: tuple[Transfer, ...] = ()
        if not row.marker:
            check_removable(Generation(None, row, ()), now)
            cleanups = discard(op, tx, row, now)
        ext.remove(tx, row)
        revision = route.revision if route is not None else row.revision
        journal.record(
            op,
            tx,
            now,
            active,
            event=None,
            action="permanent-delete",
            key=key,
            revision=revision,
            generation=generation,
            provider_id=row.provider_id or None,
            operation_id=cleanups[0].id if cleanups else None,
            bytes=row.size,
        )
        return row, cleanups, revision

    def landed(tx: Tx, result: tuple[Version, tuple[Transfer, ...], int]) -> bool:
        return ext.get_version(tx, op.namespace, generation) is None

    row, cleanups, revision = op.db.write(work, landed=landed)
    physical = "none" if row.marker else sweep_all(op, cleanups)
    return DeleteReceipt(key, True, revision, physical, cleanups[0].id if cleanups else None)


def purge(
    op: Operation, *, older_than_ms: int, keep_last: int, prefix: str, max_items: int, cursor: str | None
) -> PurgeReport:
    """Remove old versions that are not current, key by key. The newest `keep_last` of a key stay."""
    for name, value, low in (
        ("older_than_ms", older_than_ms, 0),
        ("keep_last", keep_last, 0),
        ("max_items", max_items, 1),
    ):
        if type(value) is not int or value < low:
            raise invalid_argument(name, f"must be an integer from {low}")
    if prefix:
        ids.check_key(prefix, "prefix")
    after = "" if cursor is None else ids.decode_cursor(cursor, op.namespace, prefix, "")
    limit = op.now() - older_than_ms
    examined = removed = protected = released = 0

    def report(position: str | None) -> PurgeReport:
        following = None if position is None else ids.encode_cursor(op.namespace, prefix, "", position)
        return PurgeReport(examined, removed, protected, released, following)

    if "versions" not in op.db.read(op.engine.look):
        return report(None)
    while True:
        begin, first = (prefix, True) if after < prefix or not after else (after, False)
        keys = op.db.read(lambda tx, low=begin, first=first: ext.versioned_keys(tx, op.namespace, low, first, 50))  # type: ignore[misc]
        for key in keys:
            if not key.startswith(prefix):
                return report(None)
            for row in _outdated(op, key, limit, keep_last):
                if removed >= max_items or op.stopped:
                    # The next call looks at this key again.
                    return report(after)
                try:
                    remove_version(op, key, row.generation)
                except BucketWeaveError as error:
                    if error.code != "RETENTION" and error.code not in ("NOT_FOUND", "CONFLICT"):
                        raise
                    protected += error.code == "RETENTION"
                    continue
                removed += 1
                released += row.stored_size
            examined += 1
            after = key
        if len(keys) < 50:
            return report(None)


def _outdated(op: Operation, key: str, limit: int, keep_last: int) -> list[Version]:
    rows = op.db.read(lambda tx: ext.list_versions(tx, op.namespace, key))
    old = [row for row in rows if row.noncurrent_at is not None]
    objects = [row for row in old if not row.marker][keep_last:]
    markers = [row for row in old if row.marker]
    gone = [row for row in (*objects, *markers) if (row.noncurrent_at or 0) <= limit]
    # A marker that hides nothing any more is only a row.
    alone = len(rows) - len(gone) == 1 and rows[0].marker and rows[0].noncurrent_at is None
    return [*gone, rows[0]] if alone and rows[0].created_at <= limit else gone


# Protection


def _protect(
    op: Operation, key: str, generation: str, change: Any, action: str, details: Mapping[str, Any]
) -> VersionInfo:
    """Change the protection of a generation. Its versions row is made if it has none. The audit gets `action`, which
    was authorised, and `details`."""

    def work(tx: Tx) -> VersionInfo:
        now = op.now()
        # Locked before it is read, so that `enable` cannot come in between and be overwritten.
        state = repo.lock_cursor(tx, op.namespace, STATE, now)
        found = find_generation(op, tx, key, generation)
        active = op.engine.guard_writes(tx)
        if found is None:
            raise BucketWeaveError("NOT_FOUND")
        if state is None:
            repo.set_cursor(tx, op.namespace, STATE, "suspended", now)
        version = found.version
        if version is None:
            assert found.route is not None
            version = ext.version_of(found.route)
            ext.add_rows(tx, [version])
        version = ext.change(tx, version, now, **change(version, now))
        journal.record(
            op,
            tx,
            now,
            active,
            event=None,
            action=action,
            key=key,
            revision=route_revision(op, tx, found),
            generation=generation,
            provider_id=version.provider_id,
            operation_id=None,
            bytes=None,
            details=details,
        )
        return described(version, found.route is not None)

    return op.db.write(work)


def set_retention(
    op: Operation, key: str, generation: str, *, mode: str, until: int, provider_enforced: bool
) -> VersionInfo:
    if mode not in MODES:
        raise invalid_argument("mode", "must be governance or compliance")
    if type(until) is not int or not 0 <= until < 2**63:
        raise invalid_argument("until", "must be a time in milliseconds")
    op.authorize("write", key=key, generation=generation)
    found = find(op, key, generation)

    def check(version: Version | None, now: int) -> str:
        """May this replace what is there? Longer always; shorter only for governance and with the right to."""
        if version is None or not (version.retain_until or 0) > now:
            return "write"
        weaker = until < (version.retain_until or 0) or (version.retention_mode, mode) == ("compliance", "governance")
        if not weaker:
            return "write"
        if version.retention_mode == "compliance":
            raise BucketWeaveError("RETENTION", "compliance retention cannot be shortened")
        if version.provider_enforced:
            raise BucketWeaveError("RETENTION", "the provider keeps the bytes until the retention ends")
        op.authorize("bypass-retention", key=key, generation=generation)
        return "bypass-retention"

    action = check(found.version, op.now())
    seen = _retention_of(found.version)
    if provider_enforced:
        _lock_copies(op, found, mode, until)
    op.engine.activate("versions")

    def change(version: Version, now: int) -> dict[str, Any]:
        if _retention_of(version) != seen:
            # The authorizer was asked about what was there before.
            raise BucketWeaveError("CONFLICT", "the retention was changed meanwhile")
        enforced = int(provider_enforced or bool(version.provider_enforced))
        return {"retention_mode": mode, "retain_until": until, "provider_enforced": enforced}

    return _protect(op, key, generation, change, action, {"mode": mode, "until": str(until)})


def _retention_of(version: Version | None) -> tuple[str | None, int | None, int]:
    return (version.retention_mode, version.retain_until, version.provider_enforced) if version else (None, None, 0)


def _lock_copies(op: Operation, found: Generation, mode: str, until: int) -> None:
    """Object lock at the provider, before the catalog relies on it."""
    if until <= op.now():
        raise invalid_argument("until", "must be in the future for a provider to enforce it")
    failure = None
    for copy in found.healthy:
        provider = provider_at(op, copy)
        if provider is None or not provider.can("objectLock"):
            raise BucketWeaveError("UNSUPPORTED", "capability objectLock", provider_id=copy.provider_id)
        backend = op.backend(provider)
        try:
            op.call(
                provider,
                "write",
                "put",
                lambda backend=backend, copy=copy: backend.lock_until(  # type: ignore[misc]
                    copy.physical_key, copy.provider_version, mode, until
                ),
            )
        except ProviderFailure as error:
            failure = failure_error(error, provider_id=provider.id)
        op.record_sent(provider)
        if failure is not None:
            raise failure


def set_legal_hold(op: Operation, key: str, generation: str, on: bool) -> VersionInfo:
    if type(on) is not bool:
        raise invalid_argument("on", "must be true or false")
    action = "write" if on else "bypass-retention"
    op.authorize(action, key=key, generation=generation)
    find(op, key, generation)
    op.engine.activate("versions")
    return _protect(op, key, generation, lambda version, now: {"legal_hold": int(on)}, action, {"legalHold": on})
