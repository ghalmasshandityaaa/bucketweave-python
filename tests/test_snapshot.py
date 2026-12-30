"""The snapshot file: every vector, and damage anywhere."""

import base64
import hashlib
import io
import json
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from test_vectors import cases, code_of

from bucketweave.adapters.crypto import LocalKeys, StandardSuite
from bucketweave.domain import transform
from bucketweave.domain.snapshot import Encryption, Snapshot, write
from bucketweave.domain.transform import Descriptor

SUITE = StandardSuite()


def opened(data: bytes, keys: dict[str, str]) -> Snapshot:
    local = LocalKeys({kid: bytes.fromhex(key) for kid, key in keys.items()}, next(iter(keys)))

    def unwrap(found: Descriptor, namespace: str, generation: str) -> bytes:
        return local.unwrap(found.kid, found.wdek, transform.wrap_aad(namespace, generation))

    return Snapshot(io.BytesIO(data), SUITE, unwrap)


@cases("snapshot")
def test_snapshot(case: Any) -> None:
    given_, expected = case["input"], case["expected"]
    if given_["kind"] == "read":
        data = base64.b64decode(given_["fileBase64"])
        if "error" in expected:
            assert code_of(lambda: list(opened(data, given_["keys"]).rows())) == expected["error"]
        else:
            rows = list(opened(data, given_["keys"]).rows())
            assert ([table for table, _ in rows], str(len(rows))) == (expected["tables"], expected["rows"])
        return
    header, found = given_["header"], given_.get("encryption")
    encryption = None
    if found:
        aad = transform.wrap_aad(header.get("namespace", ""), found["generation"])
        nonce, dek = bytes.fromhex(found["wrapNonce"]), bytes.fromhex(found["dek"])
        wdek = base64.b64encode(nonce + SUITE.seal(bytes.fromhex(found["kek"]), nonce, dek, aad)).decode()
        encryption = Encryption(
            SUITE, dek, found["kid"], wdek, found["generation"], int(found["chunk"]), found["codec"]
        )
    made = b"".join(
        write(
            [(row["t"], row["r"]) for row in given_["rows"]],
            created_at=header["createdAt"],
            features=header["features"],
            namespace=header.get("namespace"),
            encryption=encryption,
        )
    )
    assert made == base64.b64decode(expected["fileBase64"])
    assert hashlib.sha256(made).hexdigest() == expected["sha256"]


def some_file(encrypted: bool, count: int = 40) -> tuple[bytes, list[Any]]:
    keys = LocalKeys({"k": bytes(32)}, "k")
    kid, wdek = keys.wrap(b"d" * 32, transform.wrap_aad("app", "0" * 32))
    rows = [
        ("routes", {"namespace": "app", "logical_key": f"k{n}" * 200, "size": n, "sha256": None}) for n in range(count)
    ]
    encryption = Encryption(SUITE, b"d" * 32, kid, wdek, "0" * 32, 1024) if encrypted else None
    pieces = write(rows, created_at=5, features=["jobs"], namespace="app", encryption=encryption)
    expected = [
        (table, {"namespace": "app", "logical_key": row["logical_key"], "size": str(row["size"])})
        for table, row in rows
    ]
    return b"".join(pieces), expected


KEYS = {"k": "00" * 32}


@pytest.mark.parametrize("encrypted", [False, True])
def test_a_file_comes_back(encrypted: bool) -> None:
    data, rows = some_file(encrypted)
    snapshot = opened(data, KEYS)
    assert (snapshot.created_at, snapshot.features, snapshot.namespace) == (5, ("jobs",), "app")
    assert list(snapshot.rows()) == list(snapshot.rows()) == rows
    assert (b"k7k7" in data) != encrypted


@settings(max_examples=150, deadline=None)
@given(st.booleans(), st.integers(0, 10**6), st.integers(1, 255), st.booleans())
def test_no_damage_goes_unnoticed(encrypted: bool, place: int, flip: int, cut: bool) -> None:
    data, _ = some_file(encrypted, 6)
    place %= len(data)
    damaged = data[:place] if cut else data[:place] + bytes([data[place] ^ flip]) + data[place + 1 :]
    assert code_of(lambda: list(opened(damaged, KEYS).rows())) in (
        "INTEGRITY",
        "KEY_UNAVAILABLE",
        "UNSUPPORTED",
        "SCHEMA",
    )


def test_more_after_the_last_line() -> None:
    data, _ = some_file(False)
    last = data.splitlines(keepends=True)[-1]
    assert json.loads(last)["end"] is True
    assert code_of(lambda: list(opened(data + last, KEYS).rows())) == "INTEGRITY"
