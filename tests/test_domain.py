"""Rules without I/O: layering, configuration, and properties of keys, pages and the planner."""

import ast
import pickle
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

import bucketweave
from bucketweave import BucketWeaveError, diff_config, effective_config, validate_config
from bucketweave.domain import ids, planner
from bucketweave.domain.config import Provider
from bucketweave.domain.health import HealthBoard
from bucketweave.domain.listing import collect_page
from bucketweave.domain.windows import Limit

SOURCE = Path(bucketweave.__file__).parent
KEYS = st.text(st.characters(exclude_characters="\0\U0010ffff", exclude_categories=["Cs"]), min_size=1, max_size=12)


def test_domain_imports_nothing_that_does_io() -> None:
    allowed = {
        "base64", "bisect", "collections", "dataclasses", "datetime", "hashlib", "json", "re", "statistics",
        "threading", "typing",
    }  # fmt: skip
    for file in (SOURCE / "domain").glob("*.py"):
        for node in ast.walk(ast.parse(file.read_text())):
            if isinstance(node, ast.Import):
                assert {name.name.partition(".")[0] for name in node.names} <= allowed, file.name
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                assert (node.module or "").partition(".")[0] in allowed, file.name
            elif isinstance(node, ast.ImportFrom) and node.level == 2:
                assert (node.module, [name.name for name in node.names]) == (None, ["_contract"]), file.name


def test_import_loads_no_sdk_and_no_driver() -> None:
    import subprocess
    import sys

    code = (
        "import sys, bucketweave; c = bucketweave.Client({'namespace': 'a', 'database': {'path': ':memory:'},"
        "'allow_ephemeral': True, 'providers': [{'id': 'a', 'preset': 'r2-standard', 'account_id': 'x', 'bucket': 'b',"
        "'credentials': {'access_key_id': 'a', 'secret_access_key': 'b'}}]}); c.usage();"
        "print(sorted({'boto3', 'botocore', 'psycopg', 'pymysql'} & set(sys.modules)))"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert done.stdout.strip() == "[]"


# Configuration


def r2(**fields: Any) -> dict[str, Any]:
    return {
        "id": "r2",
        "preset": "r2-standard",
        "account_id": "abc",
        "bucket": "media",
        "credentials": {"access_key_id": "AKIDCANARY", "secret_access_key": "SECRETCANARY"},
        **fields,
    }


def config(*providers: dict[str, Any], **fields: Any) -> Any:
    return {"namespace": "app", "providers": list(providers) or [r2()], **fields}


@pytest.mark.parametrize(
    ("raw", "path"),
    [
        ({}, "namespace"),
        (config(namespace="A"), "namespace"),
        (config(namespace=5), "namespace"),
        (config(unknown=1), "unknown"),
        ({"namespace": "app"}, "providers"),
        ({"namespace": "app", "providers": []}, "providers"),
        (config({"id": "a"}), "providers[0].preset"),
        (config(r2(preset="nope")), "providers[0].preset"),
        (config(r2(bucket="")), "providers[0].bucket"),
        (config({**r2(), "secret": "SECRETCANARY"}), "providers[0].secret"),
        (config(r2(account_id="a/b")), "providers[0].account_id"),
        (config(r2(region="eu")), "providers[0].region"),
        (config(r2(credentials={"access_key_id": "AKIDCANARY"})), "providers[0].credentials.secret_access_key"),
        (config(r2(credentials={"access_key_id": "", "secret_access_key": "x"})), "providers[0].credentials"),
        (config(r2(endpoint="http://x")), "providers[0].endpoint"),
        (config(r2(endpoint="https://u:SECRETCANARY@x")), "providers[0].endpoint"),
        (config(r2(endpoint="https:///x")), "providers[0].endpoint"),
        (config(r2(endpoint="https://:443")), "providers[0].endpoint"),
        (config(r2(endpoint="https://:8443")), "providers[0].endpoint"),
        (config(r2(endpoint="https://a:443:443")), "providers[0].endpoint"),
        (config(r2(weight=0)), "providers[0].weight"),
        (config(r2(weight=True)), "providers[0].weight"),
        (config(r2(limits=[{"metric": "bytes", "window": "month", "max": 1}])), "providers[0].limits[0].window"),
        (config(r2(limits=[{"metric": "class_a", "window": "cycle:29", "max": 1}])), "providers[0].limits[0].window"),
        (config(r2(limits=[{"metric": "bytes", "window": "none", "max": 1}] * 2)), "providers[0].limits[1]"),
        (config(r2(capabilities={"fly": True})), "providers[0].capabilities.fly"),
        (config(r2(managed_prefix="a//b")), "providers[0].managed_prefix"),
        (config(r2(), r2()), "providers[1].id"),
        (config(r2(), r2(id="b")), "providers[1].managed_prefix"),
        (config(r2(), r2(id="b", managed_prefix="bw1/x")), "providers[1].managed_prefix"),
        (config(r2(billing_group="g"), r2(id="b", bucket="c", billing_group="g", limits=[])), "providers[1].limits"),
        (config(copies=2), "copies"),
        (config(copies=2, min_writes=3), "min_writes"),
        (config(strategy="fastest"), "strategy"),
        (config(policy_revision="é"), "policy_revision"),
        (config(database={"path": "a", "url": "b"}), "database"),
        (config(database={"path": ":memory:"}), "database.path"),
        (config(database={"url": "redis://SECRETCANARY"}), "database.url"),
        (config(rules=[{"match": {"size": 1}, "require": {}}]), "rules[0].match.size"),
        (config(timeouts={"operation_ms": 0}), "timeouts.operation_ms"),
        (config({**r2(preset="gcs-us-free", region="eu-west1")}), "providers[0].region"),
    ],
)
def test_a_wrong_field_is_named_without_its_value(raw: Any, path: str) -> None:
    with pytest.raises(BucketWeaveError) as caught:
        validate_config(raw)
    assert caught.value.code == "INVALID_CONFIG"
    assert (caught.value.detail or "").partition(": ")[0] == path
    assert "CANARY" not in str(caught.value) + repr(caught.value)


def test_a_disabled_entry_needs_only_an_id() -> None:
    validate_config(config(r2(), {"id": "old", "mode": "disabled", "preset": "gone", "whatever": 1}))


def test_effective_config_and_diff_hold_no_secret() -> None:
    before, after = (
        config(),
        config(r2(weight=3, credentials={"access_key_id": "B", "secret_access_key": "OTHERCANARY"})),
    )
    shown = effective_config(before)
    assert shown["providers"][0]["endpoint"] == "https://abc.r2.cloudflarestorage.com"
    assert shown["providers"][0]["credentials"] == "static"
    changes = {change.path: (change.before, change.after) for change in diff_config(before, after)}
    assert changes.pop("policy_revision")
    assert changes == {"providers.r2.weight": (1, 3), "providers.r2.credentials": ("changed", "changed")}
    assert "CANARY" not in repr(shown) + repr(changes)


def test_an_error_survives_a_pickle_without_its_native_error() -> None:
    error = BucketWeaveError("THROTTLED", "x", retry_after_ms=5, reasons={"a": "B"}, native=ValueError("CANARY"))
    assert str(error.native_error()) == "CANARY"
    copy = pickle.loads(pickle.dumps(error))
    assert copy.to_dict() == error.to_dict()
    assert copy.native_error() is None
    assert "CANARY" not in repr(vars(error)) + repr(error)


# Properties


@given(KEYS, KEYS)
def test_canonical_text_order_is_the_order_of_utf8_bytes(a: str, b: str) -> None:
    assert (a < b) == (a.encode() < b.encode())


@given(st.text(max_size=20) | st.binary(max_size=20).map(lambda raw: raw.decode("latin-1")))
def test_a_cursor_is_accepted_only_if_it_is_what_we_would_write(cursor: str) -> None:
    try:
        after = ids.decode_cursor(cursor, "app", "", "")
    except BucketWeaveError as error:
        code = error.code
    else:
        code = "INVALID_CURSOR"
        assert ids.encode_cursor("app", "", "", after) == cursor
    assert code == "INVALID_CURSOR"


@given(
    st.sets(st.text(st.sampled_from("ab/é"), min_size=1, max_size=6), max_size=25),
    st.text(st.sampled_from("ab/"), max_size=3),
    st.sampled_from(["", "/", "a", "/a"]),
    st.integers(1, 7),
)
def test_pages_together_are_the_whole_listing(names: set[str], prefix: str, delimiter: str, limit: int) -> None:
    keys = sorted(names)
    expected: list[str] = []
    for key in keys:
        if key.startswith(prefix):
            cut = key.find(delimiter, len(prefix)) if delimiter else -1
            entry = key if cut < 0 else key[: cut + len(delimiter)] + "*"
            if entry not in expected[-1:]:
                expected.append(entry)

    def fetch(low: str, inclusive: bool, count: int) -> list[str]:
        return [key for key in keys if key > low or (inclusive and key == low)][:count]

    seen: list[str] = []
    after: str | None = ""
    while after is not None:
        page = collect_page(fetch, lambda key: key, prefix, delimiter, limit, after)
        entries = sorted([*page.rows, *(common + "*" for common in page.prefixes)], key=lambda e: e.rstrip("*"))
        assert len(entries) == limit or page.after is None
        seen += entries
        after = page.after
    assert sorted(seen) == sorted(expected)
    assert len(seen) == len(set(seen))


PROVIDERS = st.lists(
    st.tuples(st.integers(0, 3), st.integers(1, 4), st.none() | st.integers(0, 3000), st.sampled_from("xyz")),
    min_size=1,
    max_size=5,
)


@given(PROVIDERS, st.sampled_from([*planner.SELECTED_REASON]), st.integers(0, 2000), st.integers(1, 3))
def test_a_plan_never_goes_over_a_limit(rows: Any, strategy: str, size: int, copies: int) -> None:
    providers = tuple(
        Provider(
            id=f"p{index}",
            mode="active",
            priority=priority,
            ordinal=index,
            weight=weight,
            group=f"g{index % 2}" if room is None else f"g{index}",
            domain=domain,
            capabilities={"put": True},
            limits=() if room is None else (Limit("bytes", "none", room),),
        )
        for index, (priority, weight, room, domain) in enumerate(rows)
    )

    def custom(request: Any, candidates: Any) -> list[str]:
        return [entry.id for entry in reversed(candidates)]

    policy = planner.Policy(strategy, "default", "pinned", copies, 1, False, "conservative", "p", custom=custom)
    given_input = planner.PlanInput(0, policy, planner.WriteRequest("app", "k", "stream", size), providers)
    result = planner.plan(given_input)
    assert result == planner.plan(given_input)
    chosen = [entry for entry in providers if entry.id in result.decision.selected]
    assert len(chosen) in (0, copies)
    assert len({entry.domain for entry in chosen}) == len(chosen)
    assert all(limit.max >= size for entry in chosen for limit in entry.limits)
    fitting = {entry.domain for entry in providers if all(limit.max >= size for limit in entry.limits)}
    assert bool(chosen) == (len(fitting) >= copies)


def test_a_breaker_opens_lets_one_probe_through_and_closes() -> None:
    board = HealthBoard()
    assert [board.record("t", "write", True, 0) for _ in range(3)] == [None, None, "opened"]
    assert (board.state("t", "write", 29_999), board.state("t", "read", 0)) == ("open", "closed")
    assert board.state("t", "write", 30_000) == "half-open"
    board.begin("t", "write", 30_000)
    assert board.state("t", "write", 30_000) == "open"  # the probe is under way
    assert board.record("t", "write", True, 30_000) is None
    assert board.state("t", "write", 59_999) == "open"
    board.begin("t", "write", 60_000)
    assert board.record("t", "write", False, 60_000) == "closed"
    assert board.state("t", "write", 60_000) == "closed"
