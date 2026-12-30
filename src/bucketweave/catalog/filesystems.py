"""On what a SQLite file lies. Its locks do not hold between hosts, and some file systems forget it (SPEC 5.1)."""

import os
import re
from pathlib import Path

NETWORK = frozenset(
    (
        *("nfs", "nfs4", "cifs", "smb3", "smbfs", "ceph", "lustre", "gpfs", "beegfs", "afs", "glusterfs"),
        *("fuse.glusterfs", "fuse.sshfs", "fuse.s3fs", "fuse.rclone", "fuse.gcsfuse"),
    )
)
EPHEMERAL = frozenset(("tmpfs", "ramfs", "overlay"))
ESCAPED = re.compile(r"\\([0-7]{3})")


def file_system_of(mountinfo: str, path: str) -> str | None:
    """The type at the longest mount point that holds `path`, the last one when several are mounted there."""
    longest, found = -1, None
    for line in mountinfo.splitlines():
        before, separator, after = line.partition(" - ")
        fields = before.split(" ")
        if not separator or len(fields) < 5:
            continue
        point = ESCAPED.sub(lambda match: chr(int(match[1], 8)), fields[4]).rstrip("/")
        if (path == point or path.startswith(f"{point}/")) and len(point) >= longest:
            longest, found = len(point), after.split(" ")[0]
    return found


def verdict_of(kind: str | None) -> str:
    return "refused" if kind in NETWORK else "ephemeral" if kind in EPHEMERAL else "ok"


def look_at(path: str) -> str:
    """`refused`, `ephemeral` or `ok`. Where the mounts are not known, as outside of Linux, everything is ok."""
    try:
        mounts = Path("/proc/self/mountinfo").read_text("utf-8", "surrogateescape")
    except OSError:
        return "ok"
    return verdict_of(file_system_of(mounts, os.path.realpath(path)))
