"""The contract data shipped with the package: error texts, provider presets, SQL files."""

import json
from functools import cache
from pathlib import Path
from typing import Any

CONTRACT_VERSION = 1
SCHEMA_VERSION = 1


@cache
def root() -> Path:
    packaged = Path(__file__).parent / "_contract"
    # A source checkout has the files only once, in contract/v1; the wheel gets them from there.
    return packaged if packaged.is_dir() else Path(__file__).parents[2] / "contract" / "v1"


@cache
def _load(name: str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads((root() / name).read_text("utf-8"))
    return data


def errors() -> dict[str, Any]:
    return _load("errors.json")


def providers() -> dict[str, Any]:
    return _load("providers.json")


def manifest() -> dict[str, Any]:
    return _load("schema/manifest.json")


def tables() -> dict[str, Any]:
    return _load("schema/tables.json")


def presets() -> dict[str, dict[str, Any]]:
    entries: dict[str, dict[str, Any]] = providers()["providers"]
    return entries


@cache
def error_texts() -> dict[str, dict[str, Any]]:
    return {entry["code"]: entry for entry in errors()["errors"]}


def sql(file: str) -> bytes:
    return (root() / "schema" / file).read_bytes()
