"""Checks the documents against the code: no public name is missing in docs/reference.md and its examples parse,
every path and every test that docs/evidence.md names exists, and every link in the Markdown files leads somewhere."""

import ast
import dataclasses
import inspect
import re
import sys
import tempfile
from pathlib import Path
from typing import Any, is_typeddict

import bucketweave
from bucketweave import options, ports, webhook
from bucketweave.extensions.copies import CopyOptions
from bucketweave.extensions.multipart import MultipartOptions

ROOT = Path(__file__).resolve().parents[1]
KINDS = ("Core", "Extension", "Host")
STATUS = ("verified locally", "implemented, partly verified", "not supported")
WANTED = [f"{number:02}" for number in range(1, 64)] + [f"S{number}" for number in range(1, 22)]

problems: list[str] = []


def expect(ok: object, what: str) -> None:
    if not ok:
        problems.append(what)


def text(path: str) -> str:
    return (ROOT / path).read_text("utf-8")


def methods(thing: object) -> list[str]:
    return [name for name in dir(thing) if not name.startswith("_") and callable(getattr(thing, name))]


def check_reference() -> tuple[int, int, int]:
    reference = text("docs/reference.md")
    # Whatever stands in backticks or in an example.
    code = " ".join(re.findall(r"```.*?```|`[^`\n]+`", reference, re.DOTALL))

    def named(name: str) -> bool:
        return re.search(rf"(?<![\w.]){re.escape(name)}(?!\w)", code) is not None

    exports = bucketweave.__all__
    for name in [*exports, *(n for n in vars(ports) if inspect.isclass(vars(ports)[n]) and _protocol(vars(ports)[n]))]:
        expect(named(name), f"reference lacks the name {name}")
    for name in ("sign", "verify"):
        expect(f"webhook.{name}(" in code, f"reference lacks webhook.{name}")
        expect(callable(getattr(webhook, name)), f"webhook.{name} is gone")

    with tempfile.TemporaryDirectory() as folder:
        provider: Any = {"id": "a", "driver": "fs", "endpoint": Path(folder, "objects").as_uri()}
        client = bucketweave.Client(
            {"namespace": "docs", "providers": [provider], "database": {"path": str(Path(folder, "db"))}}
        )
        calls: list[str] = []
        for name in (n for n in dir(client) if not n.startswith("_")):
            thing = getattr(client, name)
            if callable(thing):
                calls.append(name)
            else:
                expect(named(f"client.{name}"), f"reference lacks client.{name}")
                calls += [f"{name}.{method}" for method in methods(thing)]
        client.close()
    for cls in (bucketweave.Download, bucketweave.AsyncDownload, bucketweave.RecoveryReader, bucketweave.LocalKeys):
        calls += methods(cls)
    calls += [name for name in methods(bucketweave.AsyncClient) if name == "aclose"]
    for call in calls:
        expect(f"{call}(" in code, f"reference lacks the call {call}(")

    fields: set[str] = set()
    typed = [getattr(bucketweave, name) for name in exports]
    typed += [value for value in vars(options).values() if is_typeddict(value)]
    typed += [CopyOptions, MultipartOptions, bucketweave.BucketWeaveError("CLOSED")]
    config = sys.modules["bucketweave.domain.config"]
    typed += [value for value in vars(config).values() if is_typeddict(value)]
    for one in typed:
        if is_typeddict(one):
            fields |= set(one.__annotations__)
        elif dataclasses.is_dataclass(one):
            fields |= {field.name for field in dataclasses.fields(one) if not field.name.startswith("_")}
        elif isinstance(one, BaseException):
            fields |= {name for name in vars(one) if not name.startswith("_")}
    for name in sorted(fields):
        expect(re.search(rf"(?<!\w){name}(?!\w)", code), f"reference lacks the field {name}")

    examples = re.findall(r"```python\n(.*?)```", reference, re.DOTALL)
    for number, example in enumerate(examples, 1):
        try:
            compile(example, f"reference example {number}", "exec", flags=ast.PyCF_ALLOW_TOP_LEVEL_AWAIT)
        except SyntaxError as error:
            problems.append(f"reference example {number}: {error}")
    return len(exports), len(calls), len(fields)


def _protocol(cls: object) -> bool:
    return bool(getattr(cls, "_is_protocol", False)) and getattr(cls, "__module__", "") == ports.__name__


def names_of(path: str) -> set[str]:
    """The test functions of a file, also those inside of a class."""
    return {
        node.name
        for node in ast.walk(ast.parse(text(path)))
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name.startswith("test_")
    }


def check_evidence() -> tuple[int, int]:
    seen: list[str] = []
    tests = 0
    for line in text("docs/evidence.md").splitlines():
        if not re.match(r"\| (S?\d+) \|", line):
            continue
        cells = [cell.strip() for cell in line.strip("|").split(" | ")]
        if len(cells) != 7:
            problems.append(f"evidence: row {cells[0]} has {len(cells)} cells, not 7")
            continue
        number, _, kind, status, source, named_tests, limits = cells
        seen.append(number)
        expect(kind in KINDS, f"evidence {number}: kind {kind!r}")
        expect(status in STATUS, f"evidence {number}: status {status!r}")
        expect(status == STATUS[0] or limits != "-", f"evidence {number}: {status} without saying what is missing")
        paths = re.findall(r"`([^`]+)`", source)
        expect(paths or status == STATUS[2], f"evidence {number}: no source")
        for path in paths:
            expect((ROOT / path).exists(), f"evidence {number}: {path} does not exist")
        found = 0
        for group in named_tests.split("<br>"):
            listed = re.findall(r"`([^`]+)`", group)
            if not listed:
                continue
            file, wanted = listed[0], listed[1:]
            if not (ROOT / file).is_file():
                problems.append(f"evidence {number}: {file} does not exist")
                continue
            expect(wanted, f"evidence {number}: no test named for {file}")
            there = names_of(file)
            for name in wanted:
                expect(name in there, f"evidence {number}: {file} has no {name}")
            found += len(wanted)
        expect(found or status == STATUS[2], f"evidence {number}: no test")
        tests += found
    expect(seen == WANTED, f"evidence: the rows are {', '.join(seen)}")
    return len(seen), tests


def plain(path: Path) -> str:
    return re.sub(r"^```.*?^```", "", path.read_text("utf-8"), flags=re.MULTILINE | re.DOTALL)


def anchors(path: Path) -> set[str]:
    titles = re.findall(r"^#+ (.+)$", plain(path), re.MULTILINE)
    return {
        re.sub(r"[^\w\- ]", "", re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", title).lower()).replace(" ", "-")
        for title in titles
    }


def check_links() -> int:
    links = 0
    for page in [*ROOT.glob("*.md"), *ROOT.glob("docs/**/*.md")]:
        for target in re.findall(r"\]\(([^)\s]+)\)", re.sub(r"`[^`\n]*`", "", plain(page))):
            # A link into this repository on GitHub is one to a file here.
            here = re.sub(r"^https://github\.com/ghalmasshandityaaa/bucketweave-python/(blob|tree)/main/", "/", target)
            if here.startswith(("http:", "https:", "mailto:")):
                continue
            links += 1
            path, _, anchor = here.partition("#")
            file = ROOT / path[1:] if path.startswith("/") else page.parent / path if path else page
            where = page.relative_to(ROOT)
            if not file.exists():
                problems.append(f"{where}: {target} leads nowhere")
            elif anchor and file.suffix == ".md":
                expect(anchor in anchors(file), f"{where}: {target} has no such heading")
    return links


exports, calls, fields = check_reference()
rows, tests = check_evidence()
links = check_links()
if problems:
    sys.exit("\n".join(problems))
print(f"ok: {exports} exports, {calls} calls, {fields} fields, {rows} rows with {tests} tests, {links} links")
