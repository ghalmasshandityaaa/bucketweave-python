"""Names and rules of jobs (EXTENSIONS section 6)."""

from .ids import IDENTIFIER, sha256_hex

GIVE_UP_AFTER = 10
"""Failures in a row without progress."""


def is_name(name: object) -> bool:
    return isinstance(name, str) and IDENTIFIER.fullmatch(name) is not None


def dedupe_key(
    kind: str,
    *,
    generation: str = "",
    target_fp: str = "",
    name: str = "",
    source: str = "",
    destination: str = "",
    prefix: str = "",
) -> str:
    """Two open jobs of a namespace never have the same one."""
    if kind == "move-prefix":
        return "move:" + sha256_hex(f"{source}\n{destination}")
    if kind == "import":
        return "import:" + sha256_hex(f"{target_fp}\n{prefix}")
    subject = {"repair": generation, "drain": target_fp, "sync": name, "lifecycle": name}.get(kind)
    return kind if subject is None else f"{kind}:{subject}"
