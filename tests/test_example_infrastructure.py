"""The infrastructure example against real stores, each test with a bucket of its own."""

import json
import os
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from infrastructure.__main__ import main
from support import need, raw_s3, s3_provider, unique

EXAMPLES = Path(__file__).parent.parent / "examples"
CANARY = "canary-secret-7f3a9c"
RULE = {
    "origins": ["https://app.example.test"],
    "methods": ["PUT", "GET"],
    "headers": ["Content-Type"],
    "max_age_seconds": 600,
}
WANT = {"cors": [RULE], "versioning": True, "staging_expiry_days": 8}


def entry(letter: str, bucket: str) -> dict[str, Any]:
    provider = s3_provider(letter, unique(), bucket=bucket, capabilities={"versionedBucket": True})
    del provider["credentials"]
    names = {"access_key_id": f"BW_S3_{letter}_ACCESS_KEY", "secret_access_key": f"BW_S3_{letter}_SECRET_KEY"}
    return {**provider, "credentials_env": names, "want": WANT}


def write(path: Path, *providers: dict[str, Any]) -> list[str]:
    path.write_text(json.dumps({"namespace": "app", "providers": providers}))
    return ["--config", str(path)]


@pytest.fixture(params=["A", "B"])
def target(request: pytest.FixtureRequest) -> Iterator[tuple[str, str]]:
    letter, bucket = request.param, unique("bw-infra-")
    store = raw_s3(letter)
    store.create_bucket(Bucket=bucket)
    yield letter, bucket
    store.delete_bucket(Bucket=bucket)


def test_dry_run_then_apply_then_nothing_to_do(
    target: tuple[str, str], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    letter, bucket = target
    argv = write(tmp_path / "buckets.json", entry(letter, bucket))
    secret = need(f"BW_S3_{letter}_SECRET_KEY")

    def run(*more: str) -> tuple[int, dict[str, Any]]:
        code = main([*argv, *more])
        out, err = capsys.readouterr()
        assert secret not in out + err
        return code, json.loads(out)

    code, planned = run()
    assert code == 2
    assert [change["setting"] for change in planned["changes"]] == ["cors", "versioning", "staging_expiry_days"]
    assert not any(change["applied"] for change in planned["changes"])
    assert run() == (code, planned)  # a dry run changes nothing

    code, applied = run("--apply")
    assert code == 0, applied
    assert [change["applied"] for change in applied["changes"]] == [True, True, True]
    assert run("--apply") == (0, {"dryRun": False, "changes": []})
    assert run() == (0, {"dryRun": True, "changes": []})


def test_the_module_runs_from_the_command_line(target: tuple[str, str], tmp_path: Path) -> None:
    argv = write(tmp_path / "buckets.json", entry(*target))
    environment = {**os.environ, "PYTHONPATH": str(EXAMPLES)}
    done = subprocess.run(
        [sys.executable, "-m", "infrastructure", *argv], env=environment, capture_output=True, timeout=60, check=False
    )
    assert done.returncode == 2, done.stderr
    assert len(json.loads(done.stdout)["changes"]) == 3
    typo = [sys.executable, "-m", "infrastructure", "--aply"]
    bad = subprocess.run(typo, env=environment, capture_output=True, timeout=60, check=False)
    assert bad.returncode == 1  # not 2, which means pending changes


def test_wrong_credentials_are_an_error_that_does_not_show_them(
    target: tuple[str, str], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    letter, bucket = target
    argv = write(tmp_path / "buckets.json", entry(letter, bucket))
    environ = {f"BW_S3_{letter}_ACCESS_KEY": need(f"BW_S3_{letter}_ACCESS_KEY"), f"BW_S3_{letter}_SECRET_KEY": CANARY}
    assert main(argv, environ) == 1
    out, err = capsys.readouterr()
    assert json.loads(out)["error"]["code"] == "PROVIDER_AUTH"
    assert CANARY not in out + err


OFFLINE: dict[str, Any] = {
    "id": "a",
    "preset": "seaweedfs",
    "endpoint": "http://127.0.0.1:9",
    "region": "us-east-1",
    "bucket": "b",
    "allow_insecure": True,
    "credentials_env": {"access_key_id": "KEY", "secret_access_key": "SECRET"},
}


@pytest.mark.parametrize(
    "broken",
    [
        {**OFFLINE, "credentials_env": {"access_key_id": "KEY", "secret_access_key": CANARY}},
        {**OFFLINE, "credentials": {"access_key_id": "k", "secret_access_key": CANARY}},
        {**OFFLINE, "want": {"versionning": True}},
        {**OFFLINE, "bucket": f"{CANARY}/x"},
        {**OFFLINE, "want": {"cors": [{"origins": CANARY}]}},
        {**OFFLINE, "want": CANARY},
    ],
)
def test_a_bad_file_is_an_error_that_quotes_nothing(
    broken: dict[str, Any], tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = write(tmp_path / "buckets.json", broken)
    assert main(argv, {"KEY": "k", "SECRET": CANARY}) == 1
    out, err = capsys.readouterr()
    assert "error" in json.loads(out)
    assert CANARY not in out + err


def test_a_missing_file_is_an_error(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["--config", str(tmp_path / "none.json")]) == 1
    assert json.loads(capsys.readouterr().out)["error"]["detail"] == "FileNotFoundError"
