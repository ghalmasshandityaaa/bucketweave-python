"""Bring the CORS rules, versioning and staging expiry of the buckets to what a file says, for CI or Terraform.

    python -m infrastructure --config buckets.json           # print the changes: exit 2 if there are any
    python -m infrastructure --config buckets.json --apply   # perform them: exit 0

Exit 1 is an error. One JSON document is printed in every case. The file is
`{"namespace": ..., "providers": [...]}` with the provider entries of the client, except that `credentials_env` names
the environment variables that hold the credentials, and `want` what the bucket should have:

    {"id": "r2", "preset": "r2-standard", "account_id": "...", "bucket": "app",
     "credentials_env": {"access_key_id": "R2_KEY_ID", "secret_access_key": "R2_SECRET"},
     "want": {"cors": [{"origins": ["https://app.example"], "methods": ["PUT"], "headers": ["content-type"],
                        "max_age_seconds": 3600}],
              "versioning": false, "staging_expiry_days": 8}}

What `want` does not name is left alone. Buckets are not created: that stays with your infrastructure tool. Your
application replaces the file and gives the job credentials that may administrate the buckets, which the serving
process should not have. The catalog of this script is in memory, so nothing is written to yours.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from functools import partial
from typing import Any

from bucketweave import BucketWeaveError, Client
from bucketweave.ports import BucketState, CorsRule

SETTINGS = frozenset({"cors", "versioning", "staging_expiry_days"})


class Problem(Exception):
    """The file or the environment is wrong. The text names a field, never a value."""


def reconcile(document: Mapping[str, Any], environ: Mapping[str, str], *, apply: bool) -> tuple[dict[str, Any], int]:
    """The report and the exit code."""
    changes: list[dict[str, Any]] = []
    report: dict[str, Any] = {"dryRun": not apply, "changes": changes}
    try:
        providers, wanted = _read(document, environ)
        config: Any = {
            "namespace": document.get("namespace"),
            "providers": providers,
            "database": {"path": ":memory:"},
            "allow_ephemeral": True,
        }
        with Client(config) as client:
            # Everything is looked at before anything is changed.
            pending = [step for provider_id, want in wanted.items() for step in _plan(client, provider_id, want)]
            changes.extend(change for change, _ in pending)
            if apply:
                for change, perform in pending:
                    perform()
                    change["applied"] = True
    except BucketWeaveError as error:
        report["error"] = error.to_dict()
    except Problem as problem:
        report["error"] = {"code": "INVALID_CONFIG", "detail": str(problem)}
    if "error" in report:
        return report, 1
    return report, 2 if changes and not apply else 0


def _read(
    document: Mapping[str, Any], environ: Mapping[str, str]
) -> tuple[list[dict[str, Any]], dict[str, Mapping[str, Any]]]:
    """The provider entries for the client, and the wanted settings by provider id."""
    providers, wanted = [], {}
    for index, raw in enumerate(document["providers"]):
        entry, at = dict(raw), f"providers[{index}]"
        want = entry.pop("want", {})
        if set(want) - SETTINGS or not isinstance(want.get("versioning", False), bool):
            raise Problem(f"{at}.want: takes cors, versioning (true or false) and staging_expiry_days")
        if "credentials" in entry:
            raise Problem(f"{at}.credentials: name environment variables in credentials_env instead")
        credentials = {}
        for name, variable in entry.pop("credentials_env", {}).items():
            # The variable is not named: somebody may have put the secret itself there.
            if not environ.get(variable):
                raise Problem(f"{at}.credentials_env.{name}: names a variable that is not set")
            credentials[name] = environ[variable]
        providers.append({**entry, "credentials": credentials})
        if want:
            wanted[entry.get("id", "")] = want
    return providers, wanted


def _plan(
    client: Client, provider_id: str, want: Mapping[str, Any]
) -> Iterator[tuple[dict[str, Any], Callable[[], None]]]:
    state: BucketState = client.admin.inspect_bucket(provider_id)
    if not state.exists:
        raise Problem(f"{provider_id}: the bucket does not exist")

    def change(setting: str, current: object, wanted: object) -> dict[str, Any]:
        return {"provider": provider_id, "setting": setting, "current": current, "wanted": wanted, "applied": False}

    if "cors" in want:
        rules = [_rule(rule, provider_id) for rule in want["cors"]]
        if state.cors is None:
            raise Problem(f"{provider_id}: the store does not report CORS rules, so they cannot be managed here")
        if _document(state.cors) != _document(rules):
            perform = partial(client.admin.set_cors, provider_id, rules)
            yield change("cors", _document(state.cors), _document(rules)), perform
    if "versioning" in want:
        if state.versioning is None:
            raise Problem(f"{provider_id}: the store does not report versioning, so it cannot be managed here")
        if state.versioning != want["versioning"]:
            perform = partial(client.admin.set_versioning, provider_id, want["versioning"])
            yield change("versioning", state.versioning, want["versioning"]), perform
    days = want.get("staging_expiry_days")
    # shortcut: None is also a store that cannot tell, which then shows this change every time.
    if days is not None and state.staging_expiry_days != days:
        perform = partial(client.admin.expire_staging, provider_id, days)
        yield change("staging_expiry_days", state.staging_expiry_days, days), perform


def _rule(rule: Mapping[str, Any], provider_id: str) -> CorsRule:
    lists = [rule.get(name, []) for name in ("origins", "methods", "headers")]
    if set(rule) - {"origins", "methods", "headers", "max_age_seconds"} or not all(isinstance(v, list) for v in lists):
        raise Problem(f"{provider_id}: a CORS rule takes the lists origins, methods, headers, and max_age_seconds")
    origins, methods, headers = (tuple(values) for values in lists)
    return CorsRule(origins, methods, headers, rule.get("max_age_seconds", 0))


def _document(rules: Sequence[CorsRule]) -> list[dict[str, Any]]:
    """A form in which order and the case of header names do not count."""
    documents = [
        {
            "origins": sorted(rule.origins),
            "methods": sorted(rule.methods),
            "headers": sorted(header.lower() for header in rule.headers),
            "max_age_seconds": rule.max_age_seconds,
        }
        for rule in rules
    ]
    return sorted(documents, key=repr)
