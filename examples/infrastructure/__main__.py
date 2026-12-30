"""The command line of the example."""

import argparse
import json
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import NoReturn

from . import reconcile


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        # argparse exits with 2, which here means that changes are pending.
        self.print_usage(sys.stderr)
        self.exit(1, f"{self.prog}: {message}\n")


def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] = os.environ) -> int:
    parser = _Parser(prog="python -m infrastructure", description="Plan or apply bucket settings.")
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--apply", action="store_true", help="perform the changes; without it they are only printed")
    args = parser.parse_args(argv)
    try:
        report, code = reconcile(json.loads(args.config.read_bytes()), environ, apply=args.apply)
    except Exception as error:
        # The message of an unexpected exception may quote a value, so only its type is shown.
        report, code = {"error": {"code": "ERROR", "detail": type(error).__name__}}, 1
    print(json.dumps(report, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
