"""Every case of every file in contract/v1/vectors that concerns the engine core."""

import io
import json
import re
from dataclasses import fields, replace
from functools import partial
from pathlib import Path
from typing import Any

import pytest
from support import Clock, Memory, check_books, crash_at, memory_config, transfers
from test_imports import listing

from bucketweave import Client, LifecycleRule, LocalKeys
from bucketweave.catalog import extensions as ext
from bucketweave.catalog import filesystems
from bucketweave.catalog import repository as repo
from bucketweave.domain import errors, ids, planner, states, windows
from bucketweave.domain.config import MAX_INT, Provider, Rule, derived_revision, parse_config, policy_document
from bucketweave.domain.errors import BucketWeaveError
from bucketweave.domain.ids import canonical_json
from bucketweave.domain.jobs import dedupe_key
from bucketweave.domain.listing import collect_page
from bucketweave.domain.model import (
    Candidate,
    DownloadTicket,
    Event,
    PartTicket,
    Receipt,
    SignedConstraints,
    UploadTicket,
    Usage,
    UsageGroup,
    WriteDecision,
)
from bucketweave.domain.windows import Charge, Limit
from bucketweave.ports import ProviderFailure
from bucketweave.usecases import copying
from bucketweave.usecases import transfers as admission
from bucketweave.usecases.publish import finish, take_evidence

VECTORS = Path(__file__).parents[1] / "contract" / "v1" / "vectors"
NOW = 1_798_372_800_000


def cases(name: str) -> pytest.MarkDecorator:
    data = json.loads((VECTORS / f"{name}.json").read_text("utf-8"))
    marked: pytest.MarkDecorator = pytest.mark.parametrize(
        "case", [pytest.param(case, id=case["name"]) for case in data["cases"]]
    )
    return marked


def test_every_vector_file_has_a_test() -> None:
    """Formats of extensions are tested in their own files, so all files are searched for `@cases`."""
    decorated = re.compile(r'^@cases\("([a-z-]+)"\)\ndef test_', re.MULTILINE)
    tested = {
        name for file in Path(__file__).parent.glob("test_*.py") for name in decorated.findall(file.read_text("utf-8"))
    }
    assert {path.stem for path in VECTORS.glob("*.json")} == tested


def code_of(function: Any, *args: Any, **kwargs: Any) -> str:
    with pytest.raises(BucketWeaveError) as caught:
        function(*args, **kwargs)
    return caught.value.code


def limits(raw: list[dict[str, Any]]) -> tuple[Limit, ...]:
    return tuple(Limit(row["metric"], row["window"], int(row["max"]), row.get("warnPercent")) for row in raw)


@cases("canonical-json")
def test_canonical_json(case: Any) -> None:
    text = ids.canonical_json(case["input"]["value"])
    assert text == case["expected"]["text"]
    assert ids.sha256_hex(text) == case["expected"]["sha256"]


@cases("keys")
def test_keys(case: Any) -> None:
    given = case["input"]
    if given["kind"] == "sort":
        assert sorted(given["keys"]) == case["expected"]["sorted"]
        return
    raw = bytes.fromhex(given["hex"])
    try:
        text = raw.decode()
    except UnicodeDecodeError:
        text = raw.decode(errors="surrogateescape")
    checks: dict[str, Any] = {
        "key": ids.is_key,
        "namespace": ids.NAMESPACE.fullmatch,
        "identifier": ids.IDENTIFIER.fullmatch,
        "bucket": ids.is_bucket,
    }
    assert bool(checks[given["kind"]](text)) == case["expected"]["valid"]


@cases("physical-keys")
def test_physical_keys(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if given["kind"] == "published":
        assert ids.published_key(given["managedPrefix"], given["generation"]) == expected["key"]
    elif given["kind"] == "staging":
        assert ids.staging_key(given["managedPrefix"], given["transferId"]) == expected["key"]
    elif given["kind"] == "prefix":
        assert ids.is_managed_prefix(given["managedPrefix"]) == expected["valid"]
    else:
        assert ids.prefixes_overlap(given["a"], given["b"]) == expected["overlap"]


@cases("fingerprints")
def test_fingerprints(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if "error" in expected:
        assert code_of(ids.normalize_endpoint, given["endpoint"]) == expected["error"]
        return
    endpoint = ids.normalize_endpoint(given["endpoint"])
    assert endpoint == expected["endpoint"]
    assert (
        ids.fingerprint(given["driver"], endpoint, given["region"], given["bucket"], given["managedPrefix"])
        == expected["fingerprint"]
    )
    assert ids.place(given["driver"], endpoint, given["bucket"]) == expected["place"]


SNAKE = {
    "minWrites": "min_writes",
    "quotaMode": "quota_mode",
    "policyRevision": "policy_revision",
    "billingGroup": "billing_group",
    "managedPrefix": "managed_prefix",
    "warnPercent": "warn_percent",
    "keyPrefix": "key_prefix",
    "minSize": "min_size",
    "maxSize": "max_size",
    "contentType": "content_type",
    "storageGbMonth": "storage_gb_month",
    "perPut": "per_put",
    "perCopy": "per_copy",
    "perHead": "per_head",
    "egressGb": "egress_gb",
    "horizonMonths": "horizon_months",
}
NUMBERS = {"max", "min_size", "max_size", "storage_gb_month", "per_put", "per_copy", "per_head", "egress_gb"}


def snake(value: Any) -> Any:
    if isinstance(value, dict):
        named = {SNAKE.get(name, name): snake(entry) for name, entry in value.items()}
        return {name: int(entry) if name in NUMBERS else entry for name, entry in named.items()}
    return [snake(entry) for entry in value] if isinstance(value, list) else value


@cases("policy-revision")
def test_policy_revision(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if given["kind"] == "limits":
        document = windows.limits_document(limits(given["limits"]))
        assert ids.sha256_hex(ids.canonical_json(document)) == expected["sha256"]
        return
    config = snake(given["config"])
    for entry in config["providers"]:
        if entry.get("mode") != "disabled":
            entry["credentials"] = {"access_key_id": "a", "secret_access_key": "b"}
    # One document asks for more copies than its active providers could take, which a client would refuse.
    copies = config.pop("copies", 1)
    parsed = replace(parse_config({"namespace": "app", **config}), copies=copies)
    assert config.get("policy_revision", derived_revision(parsed)) == expected["policyRevision"]
    if "canonical" in expected:
        assert ids.canonical_json(policy_document(parsed)) == expected["canonical"]


@cases("windows")
def test_windows(case: Any) -> None:
    window = windows.window_at(case["input"]["window"], case["input"]["now"])
    expected = case["expected"]
    assert (window.id, list(window.sum), window.ends_at) == (expected["id"], expected["sum"], expected.get("endsAt"))


@cases("charges")
def test_charges(case: Any) -> None:
    rows: list[Charge] = []
    for target in case["input"]["targets"]:
        part_size = int(target["partSize"]) if "partSize" in target else None
        work = windows.work_for(target["mode"], int(target["size"]), part_size)
        used = windows.amounts(work, target["operations"])
        rows += windows.charges(target["group"], used, limits(target["limits"]), case["input"]["now"])
    merged = windows.merge(rows)
    assert [
        {"scope": row.scope, "metric": row.metric, "window": row.window, "amount": str(row.amount)} for row in merged
    ] == case["expected"]["charges"]
    assert windows.charges_json(merged) == case["expected"]["text"]


@cases("costs")
def test_costs(case: Any) -> None:
    given = case["input"]
    costs = {name: int(value) for name, value in given["costs"].items()}
    part_size = int(given["partSize"]) if "partSize" in given else None
    estimate = planner.estimate_cost(given["mode"], int(given["size"]), costs, part_size)
    assert (None if estimate is None else str(estimate)) == case["expected"].get("estimate")


@cases("rendezvous")
def test_rendezvous(case: Any) -> None:
    given = case["input"]
    score = planner.rendezvous_score(given["namespace"], given["key"], given["id"], given["weight"])
    assert str(score) == case["expected"]["score"]


def plan_input(given: Any) -> planner.PlanInput:
    policy, request = given["policy"], given["request"]
    order = given.get("customOrder")
    providers = tuple(
        Provider(
            id=entry["id"],
            mode=entry["mode"],
            priority=entry["priority"],
            ordinal=ordinal,
            weight=entry["weight"],
            group=entry["billingGroup"],
            domain=entry["domain"],
            labels=entry["labels"],
            max_object_bytes=int(entry["maxObjectBytes"]) if "maxObjectBytes" in entry else None,
            max_put_bytes=int(entry["maxPutBytes"]) if "maxPutBytes" in entry else None,
            capabilities=entry["capabilities"],
            operations=entry["operations"],
            limits=limits(entry["limits"]),
            external_usage={name: int(value) for name, value in entry.get("externalUsage", {}).items()},
            costs={name: int(value) for name, value in entry.get("costs", {}).items()},
        )
        for ordinal, entry in enumerate(given["providers"])
    )

    def sample(raw: Any) -> planner.Sample | None:
        return planner.Sample(raw["p50Ms"], raw["failPpm"], raw["count"], raw["ageMs"]) if raw else None

    rules = tuple(
        Rule(
            key_prefix=rule["match"].get("keyPrefix"),
            min_size=int(rule["match"].get("minSize", 0)),
            max_size=int(rule["match"].get("maxSize", MAX_INT)),
            content_type=rule["match"].get("contentType"),
            tags=rule["match"].get("tags"),
            operation=rule["match"].get("operation"),
            providers=rule["require"].get("providers"),
            labels=rule["require"].get("labels"),
        )
        for rule in policy["rules"]
    )
    return planner.PlanInput(
        now=given["now"],
        policy=planner.Policy(
            strategy=policy["strategy"],
            pool=policy["pool"],
            overwrite=policy["overwrite"],
            copies=policy["copies"],
            min_writes=policy["minWrites"],
            allow_deferred=policy["allowDeferred"],
            quota_mode=policy["quotaMode"],
            policy_revision=policy["policyRevision"],
            rules=rules,
            custom=None if order is None else lambda *_: order,
        ),
        request=planner.WriteRequest(
            namespace=request["namespace"],
            key=request["key"],
            mode=request["mode"],
            size=int(request["size"]),
            stored_size=int(request["storedSize"]) if "storedSize" in request else None,
            part_size=int(request["partSize"]) if "partSize" in request else None,
            content_type=request["contentType"],
            tags=request["tags"],
            providers=tuple(request["providers"]) if "providers" in request else None,
            labels=request.get("labels", {}),
        ),
        providers=providers,
        observed={
            entry["id"]: planner.Observed(
                leased=entry.get("leased", 0),
                breaker_open=entry.get("breakerOpen", False),
                throttled_until=entry.get("throttledUntil", 0),
                suspended_until=entry.get("suspendedUntil", 0),
                sample=sample(entry.get("sample")),
            )
            for entry in given["providers"]
        },
        usage={
            (row["scope"], row["metric"], row["window"]): int(row["committed"]) + int(row["reserved"])
            for row in given.get("usage", [])
        },
        cursor=given.get("cursor"),
        current=tuple(given["current"]) if "current" in given else None,
    )


@cases("placement")
def test_placement(case: Any) -> None:
    given, expected = plan_input(case["input"]), case["expected"]
    if "error" in expected:
        assert code_of(planner.plan, given) == expected["error"]
        return
    result = planner.plan(given)
    assert result.decision.to_dict() == expected["decision"]
    assert list(result.ranking) == expected["ranking"]
    assert result.cursor == expected.get("cursor")


@cases("adaptive")
def test_adaptive(case: Any) -> None:
    given = plan_input(case["input"])
    work = windows.work_for(given.request.mode, given.request.physical_size)
    targets = [planner._Target(entry, given, work) for entry in given.providers]
    eligible = [target for target in targets if planner._exclusion(target, given) is None]
    assert planner.adaptive_totals(eligible) == case["expected"]["totals"]


@cases("event-keyhash")
def test_event_keyhash(case: Any) -> None:
    assert ids.key_hash(case["input"]["namespace"], case["input"]["key"]) == case["expected"]["keyHash"]


@cases("failure-classes")
def test_failure_classes(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if "mismatch" in given:
        failure_class: errors.FailureClass = "integrity"
    else:
        failure_class = errors.classify(
            status=given.get("status"),
            code=given.get("code"),
            message=given.get("message"),
            network=given.get("network"),
            bytes_sent=given.get("bytesSent", True),
            recorded_copy=given.get("recordedCopy", False),
        )
    action = errors.action_for(
        failure_class,
        status=given.get("status"),
        upstream_code=given.get("code"),
        caller_checksum_wrong=given.get("callerChecksumWrong", False),
    )
    assert {
        "class": action.failure_class,
        "sameTarget": action.same_target,
        "otherTarget": action.other_target,
        "code": action.code,
    } == expected


@cases("idempotency")
def test_idempotency(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if given["kind"] == "hash":
        request = given["request"]
        assert ids.idempotency_key(given["op"], given["token"]) == expected["idemKey"]
        text = ids.request_document(
            given["op"],
            request["key"],
            int(request["size"]),
            request.get("contentType", "application/octet-stream"),
            request.get("metadata", {}),
            request.get("tags", {}),
            request.get("sha256"),
        )
        assert text == expected["canonical"]
        assert ids.sha256_hex(text) == expected["idemFp"]
        return
    if given["kind"] == "scope":
        assert ids.sha256_hex(given["callerScope"]) == expected["callerScope"]
        return
    if given["kind"] == "copy-hash":
        asked = given["request"]
        with Client(memory_config({"mem": Memory()})) as client, client._engine.operation() as op:
            wanted = copying.request(
                op,
                given["op"],
                asked["key"],
                source=asked.get("source"),
                generation=asked.get("sourceGeneration"),
                content_type=asked.get("contentType"),
                metadata=asked.get("metadata"),
                tags=asked.get("tags"),
                idempotency_token=given["token"],
            )
        assert (wanted.intent.idem_key, wanted.intent.idem_fp) == (expected["idemKey"], expected["idemFp"])
        assert ids.sha256_hex(expected["canonical"]) == expected["idemFp"]
        return
    if given["kind"] == "move-source":
        source, copied = given["source"], given["copied"]
        deleted = states.is_what_was_copied(
            given_generation=given.get("ifSourceGeneration"),
            generation=source["generation"],
            sha256=source.get("sha256"),
            size=int(source["size"]),
            updated_at=source["updatedAt"],
            copied_sha256=copied.get("sha256"),
            copied_size=int(copied["size"]),
            copy_created_at=copied["createdAt"],
        )
        assert {"deleted": deleted} == expected
        return
    row = given.get("row")
    if row is None:
        assert expected == {"action": "admit"}
        return
    call = partial(
        states.repeated,
        given["op"],
        given["idemFp"],
        given["now"],
        row_fp=row["idemFp"],
        state=row["state"],
        lease_until=row["leaseUntil"],
        last_error=row.get("lastError"),
        expires_at=row.get("expiresAt"),
        caller_scope=given.get("callerScope"),
        row_scope=row.get("callerScope"),
    )
    if expected["action"] == "fail":
        assert code_of(call) == expected["code"]
    else:
        assert call() == expected["action"]


@cases("receipt")
def test_receipt(case: Any) -> None:
    given = case["input"]
    receipt = Receipt(
        key=given["key"],
        generation=given["generation"],
        revision=int(given["revision"]),
        provider_id=given["providerId"],
        size=int(given["size"]),
        stored_size=int(given["storedSize"]),
        content_type=given["contentType"],
        operation_id=given["operationId"],
        sha256=given.get("sha256"),
        etag=given.get("etag"),
        copies=given.get("copies", 1),
        deferred=given.get("deferred", 0),
    )
    text = receipt.stored()
    assert text == case["expected"]["text"]
    assert Receipt.from_stored(text) == replace(receipt, replayed=True)


@cases("list-cursors")
def test_list_cursors(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if given["kind"] == "encode":
        cursor = ids.encode_cursor(given["namespace"], given["prefix"], given["delimiter"], given["after"])
        assert cursor == expected["cursor"]
        return
    call = (given["cursor"], given["namespace"], given["prefix"], given["delimiter"])
    if "error" in expected:
        assert code_of(ids.decode_cursor, *call) == expected["error"]
    else:
        assert ids.decode_cursor(*call) == expected["after"]


@cases("list-pages")
def test_list_pages(case: Any) -> None:
    given = case["input"]
    keys = sorted(given["keys"])
    options = given["options"]
    prefix, delimiter = options.get("prefix", ""), options.get("delimiter", "")

    def fetch(low: str, inclusive: bool, count: int) -> list[str]:
        return [key for key in keys if key > low or (inclusive and key == low)][:count]

    if "error" in case["expected"]:
        call = (fetch, lambda key: key, prefix, delimiter, options["limit"], "")
        assert code_of(collect_page, *call) == case["expected"]["error"]
        return
    pages: list[dict[str, Any]] = []
    after = ""
    while True:
        page = collect_page(fetch, lambda key: key, prefix, delimiter, options.get("limit", 100), after)
        pages.append({"keys": page.rows, "prefixes": page.prefixes})
        if page.after is None:
            break
        pages[-1]["cursor"] = ids.encode_cursor(given["namespace"], prefix, delimiter, page.after)
        after = page.after
    assert pages == case["expected"]["pages"]


@cases("ranges")
def test_ranges(case: Any) -> None:
    size, asked, expected = int(case["input"]["size"]), case["input"]["range"], case["expected"]
    if "error" in expected:
        assert code_of(ids.resolve_range, size, **asked) == expected["error"]
    else:
        covered = ids.resolve_range(size, **asked)
        assert {"start": str(covered.start), "end": str(covered.stop - 1)} == expected


@cases("retry-delays")
def test_retry_delays(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if given["kind"] == "cleanup":
        assert states.cleanup_delay(given["attempt"]) == expected["delayMs"]
    elif given["kind"] == "catalog":
        assert states.catalog_delay(given["attempt"], given["u"]) == expected["delayMs"]
    elif "error" in expected:
        with pytest.raises(BucketWeaveError) as caught:
            states.retry_delay(given["attempt"], given["u"], given["retryAfterMs"], given["remainingMs"])
        assert (caught.value.code, caught.value.retry_after_ms) == (expected["error"], expected["retryAfterMs"])
    else:
        delay = states.retry_delay(given["attempt"], given["u"], given.get("retryAfterMs"), given.get("remainingMs"))
        assert delay == expected["delayMs"]


@cases("tickets")
def test_tickets(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    headers = states.ticket_headers(
        int(given["size"]),
        given["contentType"],
        given.get("sha256"),
        checksum_supported=given["capabilities"]["checksumSha256"] is True,
        headers_enforced=given["capabilities"]["signedHeadersEnforced"] is True,
    )
    assert sorted([*headers.signed, "host"]) == expected["signedHeaders"]
    assert dict(headers.public) == expected["headers"]


def take(read: Any, current: Any, now: int, change: Any) -> int | None:
    """The fence after `change(tx, row as it was read)` in a catalog that has the current row; None when refused."""

    def row_of(given: Any) -> Any:
        names = {"state": "state", "leaseOwner": "lease_owner", "leaseUntil": "lease_until", "fence": "fence"}
        return replace(blank, **{names[name]: value for name, value in given.items()})

    with Client(memory_config({"mem": Memory()})) as client:
        client.put("k", b"x")
        database = client._engine.db
        blank = replace(database.read(lambda tx: repo.select(tx, repo.Transfer, "kind = 'put'"))[0], id="f" * 32)
        database.write(lambda tx: repo.insert(tx, row_of(current)))
        try:
            taken: repo.Transfer = database.write(lambda tx: change(tx, row_of(read)))
        except (repo.Moved, AssertionError):  # somebody else has it, or no engine may make this change
            return None
        [stored] = database.read(lambda tx: repo.select(tx, repo.Transfer, "id = ?", blank.id))
        assert stored == taken
        return taken.fence


@cases("attempts")
def test_attempts(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    body = b"some bytes"
    names = [target["id"] for target in given["targets"]]
    puts, heads = iter(given["puts"]), iter(given["heads"])
    requests: list[dict[str, Any]] = []
    identities: list[tuple[str, str]] = []
    waits: list[int] = []

    def note(operation: str, target: str, key: str) -> None:
        if (target, key) not in identities:
            identities.append((target, key))
        request = {"op": operation, "target": target, "identity": identities.index((target, key)) + 1, "wait": "none"}
        if waits:
            after = [result.get("retryAfterMs") for result in given["puts"]]
            request["wait"] = "retry-after" if waits[-1] in after else "backoff"
            if request["wait"] == "backoff":
                request["capMs"] = waits[-1]
            waits.clear()
        requests.append(request)

    def answer(result: Any) -> None:
        if result["result"] not in ("ok", "absent", "different"):
            raise ProviderFailure(result["result"], retry_after_ms=result.get("retryAfterMs"))

    stores = {}
    for name in names:
        store = stores[name] = Memory()
        failures: dict[str, Any] = {}

        def arriving(key: str, name: str = name, failures: dict[str, Any] = failures) -> None:
            note("put", name, key)
            failures["put"] = next(puts)
            if failures["put"]["result"] == "connect":
                answer(failures["put"])

        def before(
            operation: str, key: str, name: str = name, store: Memory = store, failures: dict[str, Any] = failures
        ) -> None:
            if operation == "put":
                answer(failures["put"])
            if operation == "head" and body_sent[0]:
                note("head", name, key)
                result = next(heads)
                answer(result)
                store.objects.pop(key, None)
                if result["result"] != "absent":
                    store.objects[key] = (body if result["result"] == "ok" else b"other", "x/y")

        store.arriving, store.before = arriving, before
    body_sent = [True]
    # Deleting is not part of the case.
    each = {target["id"]: {"billing_group": target["billingGroup"], "mode": "active"} for target in given["targets"]}
    client = Client(memory_config(stores, each=each, random=lambda: 0.999999))
    client._engine.sleep = lambda seconds: waits.append(round(seconds * 1000))
    source: Any = body if given["replayable"] else iter([body])
    code = None
    try:
        client.put("k", source, size=len(body))
    except BucketWeaveError as error:
        code = error.code
    assert requests == expected["requests"]
    assert code == expected.get("error")
    left = [
        {"identity": identities.index((row["provider_id"], row["physical_key"])) + 1, "late": bool(row["final_after"])}
        for row in transfers(client, "cleanup")
    ]
    assert sorted(left, key=lambda row: row["identity"]) == expected["cleanup"]
    if code != "UNCERTAIN":
        check_books(client)
    client.close()


CALLS: dict[str, Any] = {
    "get": lambda client, who: client.get("k", **who).close(),
    "head": lambda client, who: client.head("k", **who),
    "exists": lambda client, who: client.exists("k", **who),
    "transferStatus": lambda client, who: client.transfer_status("0" * 32, **who),
    "locate": lambda client, who: client.locate("k", **who),
    "explainRead": lambda client, who: client.explain_read("k", **who),
    "put": lambda client, who: client.put("k", b"x", **who),
    "explainWrite": lambda client, who: client.explain_write("k", size=1, **who),
    "delete": lambda client, who: client.delete("k", **who),
    "list": lambda client, who: client.list(**who),
    "presignGet": lambda client, who: client.presign_get("k", **who),
    "presignPut": lambda client, who: client.presign_put("k", size=1, **who),
    "completeUpload": lambda client, who: client.complete_upload("0" * 32, **who),
    "abortUpload": lambda client, who: client.abort_upload("0" * 32, **who),
    "usage": lambda client, who: client.usage(**who),
    "health": lambda client, who: client.health(**who),
    "inspect": lambda client, who: client.inspect(**who),
    "runMaintenance": lambda client, who: client.run_maintenance(**who),
    "cleanup": lambda client, who: client.cleanup(**who),
    "reload": lambda client, who: client.reload(client.config, **who),
    "migrate": lambda client, who: client.migrate(**who),
}


@cases("actions")
def test_actions(case: Any) -> None:
    asked: list[Any] = []

    def deny(request: Any) -> bool:
        asked.append(request.action)
        return False

    config = memory_config({"mem": Memory()}, authorizer=deny)
    call = CALLS[case["input"]["call"]]
    with Client(config) as client:
        client.config = config  # type: ignore[attr-defined]
        assert code_of(call, client, {"principal": "me"}) == "ACCESS_DENIED"
        assert asked == [case["expected"]["action"]]
        assert code_of(call, client, {}) == "ACCESS_DENIED"
        assert len(asked) == 1


@cases("job-keys")
def test_job_keys(case: Any) -> None:
    given = case["input"]
    names = {"targetFp": "target_fp", "from": "source", "to": "destination"}
    about = {names.get(name, name): value for name, value in given.items() if name != "kind"}
    key = dedupe_key(given["kind"], **about)
    assert key == case["expected"]["dedupeKey"]
    assert len(key.encode()) <= 128


@cases("content-checks")
def test_content_checks(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    kind, clock, store = given["kind"], Clock(), Memory()
    config = memory_config({"mem": store}, clock=clock)

    def with_policy(answer: str) -> Any:
        def policy(candidate: Any) -> bool:
            if answer == "fail":
                raise RuntimeError
            return answer == "allow"

        return config if answer == "none" else {**config, "content_policy": policy}

    with Client(with_policy("allow" if given["marked"] else "none")) as client:
        operation_id = ""
        if kind == "copy":
            client.put("source", b"body")
        elif kind == "direct":
            ticket = client.presign_put("k", size=4, expires_in=3600)
            operation_id = ticket.upload_id
            store.objects[ticket.url[4:].partition("?")[0]] = (b"body", "application/octet-stream")
        elif kind == "multipart":
            operation_id = client.multipart.begin("k", size=4).upload_id
            client.multipart.upload_part(operation_id, 1, b"body")
        make: Any = {
            "put": lambda: client.put("k", b"body"),
            "copy": lambda: client.copies.copy("source", "k"),
            "direct": lambda: client.complete_upload(operation_id),
            "multipart": lambda: client.multipart.complete(operation_id),
        }[kind]
        if given["state"] == "issued":
            client.reload(with_policy(given["policy"]))
            before = dict(store.calls)
            if expected["action"] == "complete":
                assert make().key == "k"
                return
            assert code_of(make) == expected["code"]
            assert (dict(store.calls), client.transfer_status(operation_id).state) == (before, expected["state"])
            return
        crash_at(client, "evidence")
        with pytest.raises(SystemExit):
            make()
        clock.advance(600_000)
        client.reload(with_policy(given["policy"]))
        [row] = [row for row in transfers(client, kind) if row["logical_key"] == "k"]
        code = None
        with client._engine.operation() as op:
            try:
                finish(op, take_evidence(op, repo.Transfer(**row)), None, recovery=True)
            except BucketWeaveError as error:
                code = error.code
        [row] = [row for row in transfers(client, kind) if row["logical_key"] == "k"]
        assert (row["state"], code) == (expected["state"], expected.get("code"))
        if "nextInMs" in expected:
            assert (row["next_at"] - clock.now, row["lease_until"]) == (expected["nextInMs"], 0)
        check_books(client)


@cases("bounds")
def test_bounds(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    kind, store = given["kind"], Memory()
    with Client(memory_config({"mem": store})) as client:
        if kind == "counter":
            assert counter_verdict(client, given) == expected
            return
        client.put("k", b"0123456789")

        def wanted() -> Any:
            if kind == "size":
                return client.presign_put("k", size=int(given["size"]))
            if kind == "range":
                return client.get("k", **given["range"])
            return parse_config(config_with(given["field"], int(given["value"])))

        if "error" in expected:
            assert code_of(wanted) == expected["error"]
        elif kind == "range":
            download = wanted()
            assert (str(download.start), str(download.start + download.length - 1)) == (
                expected["start"],
                expected["end"],
            )
        else:
            wanted()


def config_with(field: str, value: int) -> Any:
    if field == "transforms.chunk":
        keys = LocalKeys({"k": b"1" * 32}, "k")
        return memory_config({"mem": Memory()}, transforms={"keys": keys, "chunk_bytes": value})
    each: Any = {
        "limits.max": {"limits": [{"metric": "bytes", "window": "none", "max": value}]},
        "externalUsage": {"external_usage": {"bytes": value}},
        "maxObjectBytes": {"max_object_bytes": value},
        "maxPutBytes": {"max_put_bytes": value},
    }
    return memory_config({"mem": Memory()}, each={"mem": each[field]})


def counter_verdict(client: Client, given: Any) -> Any:
    """With the rows in the table, as admission reads them."""
    metric, rows, charge = given["metric"], given["rows"], int(given["charge"])
    window = "none" if len(rows) == 1 else f"rolling:{len(rows)}"
    limits = (Limit(metric, window, int(given["max"])),) if "max" in given else ()
    external = {metric: int(given["externalUsage"])} if "externalUsage" in given else {}
    entry = replace(client._engine.snapshot.enabled[0], limits=limits, external_usage=external)
    entry = replace(entry, operations={"put": metric} if metric != "bytes" else {})

    def work(tx: Any) -> Any:
        for name, row in zip(windows.window_at(window, NOW).sum, rows, strict=True):
            repo.add_usage(tx, {(entry.group, metric, name): (int(row["reserved"]), int(row["committed"]))}, NOW)
        return admission.used_by_limit(tx, [entry], NOW, admission.COUNTABLE)

    usage = {key: sum(amounts) for key, amounts in client._engine.db.write(work).items()}
    request = planner.WriteRequest(namespace="app", key="k", mode="stream", size=0)
    policy = admission._policy(client._engine.snapshot.config, True)
    asked = windows.Work(charge, 0, {}) if metric == "bytes" else windows.Work(0, 0, {"put": charge})
    plan_input = planner.PlanInput(NOW, policy, request, (entry,), usage=usage)
    target = planner._Target(entry, plan_input, asked)
    reason = planner._exclusion(target, plan_input)
    verdict: dict[str, Any] = {"fits": reason is None}
    if reason is not None:
        verdict["reason"] = reason
    if limits:
        verdict["available"] = str(target.available[metric])
    return verdict


@cases("import-keys")
def test_import_keys(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    store = Memory()
    store.objects[given["key"]] = (b"x", "")
    each = {"mem": {"managed_prefix": given["managedPrefix"]}}
    config: Any = memory_config({"mem": store}, each=each, drivers={"mem": listing(store)})
    with Client(config) as client:
        client.migrate("versions", "replicas")
        db, own = client._engine.db, client._engine.snapshot.enabled[0]
        names = {name: name for name in given["places"]} | {given["targetFp"]: own.fp}
        mine = ids.place(own.driver, own.endpoint, own.bucket)
        same = given["places"][given["targetFp"]]

        def fill(tx: Any) -> None:
            for name, place in given["places"].items():
                repo.set_cursor(tx, "", f"meta:place:{names[name]}", mine if place == same else place, NOW)
            for row in given["rows"]:
                target, key = names.get(row["targetFp"], row["targetFp"]), row["physicalKey"]
                values: dict[str, Any] = {field.name: "" for field in fields(repo.Route)}
                values |= {
                    "revision": 1,
                    "size": 0,
                    "stored_size": 0,
                    "copies": 1,
                    "created_at": NOW,
                    "updated_at": NOW,
                }
                values |= {"namespace": "other", "logical_key": "k", "state": "live", "generation": "0" * 32}
                values |= {"target_fp": target, "physical_key": key, "metadata": "{}", "tags": "{}"}
                route = repo.Route(**values)
                if row["table"] == "routes":
                    assert repo.insert(tx, route)
                elif row["table"] == "versions":
                    ext.add_rows(tx, [ext.version_of(route)])
                else:
                    made = admission.cleanup_row(route, NOW, scope="mem", policy_revision="")
                    if row["table"] == "transfers":
                        assert repo.add_transfer(
                            tx, replace(made, state=row["state"], staging_key=row.get("stagingKey"))
                        )
                    else:
                        ext.add_rows(tx, [admission.writing_copy(made, replace(own, fp=target), "[]", NOW)])
                        change = "UPDATE bucketweave_replicas SET physical_key = ?, state = 'healthy'"
                        tx.run(change, key)

        db.write(fill)
        [found] = client.imports.scan("mem").items
        assert found.kind == expected["scan"]
        asked = dict(store.calls)
        for bring in (client.imports.import_copy, client.imports.adopt):
            [result] = bring("mem", {given["key"]: "new"})
            assert result.code == expected.get("error")
            if "error" in expected:
                assert dict(store.calls) == asked
            else:
                client.delete("new")


@cases("multipart-parts")
def test_multipart_parts(case: Any) -> None:
    given, valid = case["input"], case["expected"].get("valid", False)
    size, part_size = int(given["size"]), int(given["partSize"])
    if given["kind"] == "part":
        assert (windows.part_length(size, part_size, given["number"]) == int(given["partSizeGiven"])) == valid
    else:
        assert (windows.missing_part(size, part_size, given["present"]) is None) == valid


@cases("open-locks")
def test_open_locks(case: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    given = case["input"]
    locked: list[tuple[Any, list[Any]]] = []
    get_cursors = repo.get_cursors

    def watched(tx: Any, wanted: Any, lock: bool = False) -> Any:
        if lock:
            assert len(wanted) == 1
            transaction = next((rows for known, rows in locked if known is tx), None)
            if transaction is None:
                locked.append((tx, transaction := []))
            transaction += [list(key) for key in wanted if list(key) not in transaction]
        return get_cursors(tx, wanted, lock)

    monkeypatch.setattr(repo, "get_cursors", watched)
    keys = {"access_key_id": "x", "secret_access_key": "y"}
    providers = [
        {SNAKE.get(name, name): value for name, value in entry.items()}
        | ({} if entry.get("mode") == "disabled" else {"credentials": keys})
        for entry in given["providers"]
    ]
    feature: Any = {"transforms": {"keys": LocalKeys({"k": b"1" * 32}, "k")}} if given["addsFeature"] else {}
    config: Any = {"namespace": given["namespace"], "providers": providers, "database": {"path": ":memory:"}}
    config |= {"allow_ephemeral": True, **feature}
    with Client(config) as client:
        client.exists("k")
    # The feature is added in a transaction of its own, after the others. Each one keeps to the order.
    expected = case["expected"]["locks"]
    assert all(rows == [row for row in expected if row in rows] for _, rows in locked)
    assert sorted(row for _, rows in locked for row in rows) == sorted(expected)


AUDITED = {
    "delete-bucket": "delete_empty_bucket",
    "create-bucket": "create_bucket",
    "set-cors": "set_cors",
    "set-versioning": "set_versioning",
    "expire-staging": "expire_staging",
}


@cases("audit-details")
def test_audit_details(case: Any, tmp_path: Path) -> None:
    """What the calls write, with the values of the case."""
    given, expected = case["input"], case["expected"]
    kind, clock, store = given["kind"], Clock(), Memory()
    keys = LocalKeys({"k1": b"1" * 32}, "k1")
    config: Any = memory_config({"mem": store}, clock=clock)
    if kind == "adopt":
        config["drivers"] = {"mem": listing(store)}
        store.objects["old"] = (b"body", "")
    if kind == "rewrap":
        config["transforms"] = {"keys": keys}
    config["database"] = {"path": str(tmp_path / "c.sqlite3")}
    with Client(config) as client:
        client.audit.enable()
        generation = client.put("k", b"body").generation if kind != "adopt" else ""
        change = given.get("change", "")
        if kind == "other" and given.get("origin") == "maintenance":
            clock.advance(10)
            client.lifecycle.start("l", [LifecycleRule("r", older_than_ms=1)])
            client.run_maintenance()
        elif kind == "other" and given.get("origin") == "import":
            with Client(memory_config({"mem": Memory()}, namespace="source", clock=clock)) as source:
                source.put("other", b"x")
                client.portability.sync_one_way(source, name="s")
        elif kind == "retention":
            options: Any = {"mode": given["mode"], "until": given["until"]}
            clock.now = given["until"] - 1000
            if given["shorter"]:
                client.retention.set("k", generation, **{**options, "until": given["until"] + 1})
            client.retention.set("k", generation, **options)
        elif kind == "legal-hold":
            client.retention.set_legal_hold("k", generation, given["on"])
        elif kind == "adopt":
            client.imports.adopt("mem", ["old"], ownership=given["ownership"])
        elif kind == "rewrap":
            config["transforms"] = {"keys": LocalKeys({"k1": b"1" * 32, "k2": b"2" * 32}, "k2")}
            client.reload(config)
            client.transforms.rewrap()
        elif kind == "export":
            client.portability.export_objects(lambda entry, stream: stream.read())
        elif change in AUDITED:
            # The driver has no buckets to change, which is recorded too.
            arguments: Any = {"set-cors": ([],), "expire-staging": (30,), "set-versioning": (False,)}.get(change, ())
            code_of(lambda: getattr(client.admin, AUDITED[change])("mem", *arguments))
        elif change in ("enable-versions", "suspend-versions"):
            client.versions.enable()
            if change == "suspend-versions":
                client.versions.suspend()
        elif change == "backup":
            client.catalog.backup(io.BytesIO(), whole_database=True)
        elif change in ("restore", "verify-restore"):
            file = io.BytesIO()
            client.catalog.backup(file)
            with Client(memory_config({"mem": store}, clock=clock)) as empty:
                empty.catalog.restore(file.getvalue())
                if change == "verify-restore":
                    empty.catalog.verify_restore()
                row = empty.audit.list()[-1]
        elif change == "detach":
            client.delete("k")
            config["providers"] = [{"id": "mem", "mode": "disabled"}]
            client.reload(config)
            client.drain.detach("mem")
        elif change in ("transfer-database", "rollback-transfer"):
            clock.advance(400_000)
            there: Any = {"path": str(tmp_path / "new.sqlite3")}
            client.catalog.transfer_database(there)
            if change == "rollback-transfer":
                assert client.catalog.rollback_transfer(there) is None
            else:
                config["database"] = there
                with Client(config) as moved:
                    row = moved.audit.list()[-1]
        if change not in ("restore", "verify-restore", "transfer-database"):
            row = client.audit.list()[-1]
            assert client.audit.verify_chain().valid
        assert canonical_json(row.details) == expected["text"]
        assert row.action == expected.get("action", row.action)


@cases("quota-suspensions")
def test_quota_suspensions(case: Any) -> None:
    given = case["input"]
    used = {(limit.metric, limit.window): 0 for limit in limits(given["limits"])}
    used |= {(row["metric"], row["window"]): int(row["committed"]) + int(row["reserved"]) for row in given["usage"]}
    used = {key: amount + int(given["externalUsage"].get(key[0], 0)) for key, amount in used.items()}
    until, metric = windows.suspension(given["now"], limits(given["limits"]), used, 3_600_000)
    assert {"until": until, "metric": metric} == case["expected"]


@cases("sqlite-filesystems")
def test_sqlite_filesystems(case: Any) -> None:
    kind = filesystems.file_system_of(case["input"]["mountinfo"], case["input"]["path"])
    assert (filesystems.verdict_of(kind), kind) == (case["expected"]["verdict"], case["expected"].get("type"))


@cases("portable-forms")
def test_portable_forms(case: Any) -> None:
    kinds = {"event": Event, "ticket": UploadTicket, "part-ticket": PartTicket, "download": DownloadTicket}
    kinds |= {"receipt": Receipt, "decision": WriteDecision, "usage": Usage}

    def native(kind: Any, value: Any) -> Any:
        """The object as the engine makes it: whole numbers, and the types of its fields."""
        inner = {"signed_constraints": SignedConstraints, "groups": UsageGroup, "candidates": Candidate}
        made = {}
        for field in fields(kind):
            head, *rest = field.name.split("_")
            name = head + "".join(part.capitalize() for part in rest)
            if name not in value:
                continue
            found = value[name]
            if field.name in inner:
                many = isinstance(found, list)
                parts = [native(inner[field.name], part) for part in (found if many else [found])]
                made[field.name] = tuple(parts) if many else parts[0]
            else:
                made[field.name] = int(found) if "int" in str(field.type) and isinstance(found, str) else found
        return kind(**made)

    made = native(kinds[case["input"]["kind"]], case["input"]["value"])
    assert ids.canonical_json(made.to_dict()) == case["expected"]["text"]


@cases("transitions")
def test_transitions(case: Any) -> None:
    given, expected = case["input"], case["expected"]
    if given["kind"] == "state":
        assert states.may_change(given["from"], given["to"]) == expected["allowed"]
        return
    now = given["now"]
    if given["kind"] == "take":
        fence = take(given["read"], given["current"], now, lambda tx, row: repo.take_lease(tx, row, "me", now, now + 1))
        assert ((fence is not None), fence) == (expected["taken"], expected.get("fence"))
        return
    row, actor = given["row"], given["actor"]
    mine = row.get("leaseOwner") in (None, actor["owner"])

    def change(tx: Any, read: Any) -> repo.Transfer:
        if mine:
            return repo.move(tx, read, now, state=actor["to"])
        return repo.take_lease(tx, read, actor["owner"], now, now + 1, state=actor["to"])

    fence = take({**row, "fence": actor["fence"]}, row, now, change)
    assert ((fence is not None), fence) == (expected["allowed"], expected.get("fence"))
