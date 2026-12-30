"""`client.audit`: who changed what, in a chain of hashes."""

import json
from dataclasses import asdict
from typing import TYPE_CHECKING, Unpack

from ..aio import AsyncNamespace, lifted
from ..catalog import repository as repo
from ..catalog.database import Tx
from ..catalog.journal import AuditRow, audit_rows
from ..domain import ids
from ..domain.audit import Chain
from ..domain.errors import invalid_argument
from ..domain.model import AuditEntry, AuditReport
from ..options import CallOptions
from ..usecases.journal import AUDIT_CURSOR

if TYPE_CHECKING:
    from ..client import Client

PAGE = 500


class Audit:
    """A row is written in the transaction of each change, and for each call that the authorizer denied.

    The actor is `attributes["actor"]` of the call, if it is a string. The principal itself is never stored, because it
    may be a credential.
    """

    def __init__(self, client: "Client") -> None:
        self._engine = client._engine

    def enable(self, **call: Unpack[CallOptions]) -> None:
        """Record from now on, in every process and engine that uses the namespace. It cannot be undone.

        All writers of the namespace then wait for each other for a moment at the end of their transaction.
        """
        with self._engine.operation(**call) as op:
            op.authorize("audit")
            self._engine.activate("audit")

    def list(
        self, *, key: str | None = None, after: int = 0, limit: int = 100, **call: Unpack[CallOptions]
    ) -> list[AuditEntry]:
        """In the order of the chain, from the row after number `after`."""
        if key is not None:
            ids.check_key(key)
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise invalid_argument("limit", "must be an integer from 1 to 1000")
        if type(after) is not int or not 0 <= after < 2**63:
            raise invalid_argument("after", "must be an integer from 0")
        with self._engine.operation(**call) as op:
            op.authorize("audit", key=key)

            def work(tx: Tx) -> list[AuditRow]:
                return audit_rows(tx, op.namespace, after, limit, key) if "audit" in op.engine.look(tx) else []

            return [_entry(row) for row in op.db.read(work)]

    def verify_chain(self, **call: Unpack[CallOptions]) -> AuditReport:
        """Find the first row that was changed or is missing.

        Whoever can write to the database can also write a whole new chain. Keep `head` somewhere else and compare it.
        """
        with self._engine.operation(**call) as op:
            op.authorize("audit")
            chain = Chain()

            def page(tx: Tx) -> list[AuditRow]:
                return audit_rows(tx, op.namespace, chain.seq, PAGE) if "audit" in op.engine.look(tx) else []

            name = (op.namespace, AUDIT_CURSOR)
            while chain.bad is None:
                rows = op.db.read(page)
                if rows:
                    chain.add(asdict(row) for row in rows)
                    continue
                # Read after the rows, so it can only be further on, if somebody has written meanwhile.
                head = op.db.read(lambda tx: repo.get_cursors(tx, [name])).get(name)
                if head and int(head.partition(":")[0]) > chain.seq and op.db.read(page):
                    continue
                chain.end(head)
                break
            return AuditReport(chain.bad is None, chain.seq, chain.head, chain.bad)


def _entry(row: AuditRow) -> AuditEntry:
    fields = asdict(row)
    del fields["namespace"]
    return AuditEntry(key=fields.pop("logical_key"), details=json.loads(fields.pop("details")), **fields)


class AsyncAudit(AsyncNamespace):
    enable = lifted("audit", Audit.enable)
    list = lifted("audit", Audit.list)
    verify_chain = lifted("audit", Audit.verify_chain)
