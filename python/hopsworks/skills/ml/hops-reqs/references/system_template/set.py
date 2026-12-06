# ruff: noqa: INP001
"""Set fields of this system's system.yaml, validated, in one atomic write.

The requirements interview records each answer the moment it is given:

    python <slug>/set.py requirements.problem.description="predict churn next month" \
        requirements.system_type=batch 'requirements.sla.batch={"cadence": "daily"}'

A value is parsed as YAML, so `3`, `true`, `[a, b]` and `{k: v}` keep their types; anything
else is a string. `key+=value` appends to a list, and `runs[0].state=finished` sets a field
of an existing list item. The result is checked by
tests/unit/test_system_yaml.py (draft rules while `requirements.status` is `pending`) and
renamed into place only when it passes, so an invalid write never replaces a valid file. A write
may not add a key the schema lacks under `requirements` or `training.model`, and a write to
`requirements` that leaves it `met` must hold the targets and budget the build reads. Free text
with a comma goes in one dotted key (`training.model.note="fast, cheap"`): inside a `{...}` value
YAML splits it into keys. With
the hops CLI installed the write also takes the system's write lock and is redone on the newer
file when another writer changed it meanwhile (hopsworks.cli.system_doc).
"""

from __future__ import annotations

import copy
import os
import re
import sys
import tempfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent
PART = re.compile(r"^([^\[\]]+)(?:\[(-?\d+)\])?$")


def _validator():
    import importlib.util

    path = ROOT / "tests" / "unit" / "test_system_yaml.py"
    spec = importlib.util.spec_from_file_location("test_system_yaml", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _step(node: dict, part: str, key: str, want: type = dict):
    """The child `part` (`name` or `name[i]`) of `node`, a new mapping when a name is absent."""
    found = PART.match(part)
    if not found:
        raise SystemExit(f"{key}: {part!r} is not a name or name[index]")
    name, index = found.group(1), found.group(2)
    child = node.setdefault(name, {} if index is None and want is dict else [])
    if index is not None:
        if not isinstance(child, list) or not -len(child) <= int(index) < len(child):
            raise SystemExit(f"{key}: {name} has no item {index}")
        child = child[int(index)]
    if not isinstance(child, want):
        raise SystemExit(f"{key}: {part} is not a {'list' if want is list else 'mapping'}")
    return child


def apply(doc: dict, assignment: str) -> None:
    """Apply one `dotted.key=value` or `dotted.key+=value` to the document."""
    key, sep, raw = assignment.partition("=")
    if not key or not sep:
        raise SystemExit(f"not an assignment: {assignment!r}")
    append = key.endswith("+")
    key = key.removesuffix("+")
    value = yaml.safe_load(raw) if raw.strip() else ""
    parts = key.split(".")
    node = doc
    for part in parts[:-1]:
        node = _step(node, part, key)
    last = parts[-1]
    found = PART.match(last)
    if found and found.group(2) is not None:
        node = _step(node, found.group(1), key, want=list)
        last = int(found.group(2))
        if not -len(node) <= last < len(node):
            raise SystemExit(f"{key}: no item {last}")
    if append:
        node.setdefault(last, [])
        if not isinstance(node[last], list):
            raise SystemExit(f"{key} is not a list")
        node[last].append(value)
    else:
        node[last] = value


def main(argv: list[str]) -> int:
    """Apply every assignment and validate, then write the file the way every writer of it does."""
    if not argv:
        sys.exit(__doc__)
    checks = _validator()
    # Pipeline and phase writes never touch requirements, so a complete-requirements check
    # cannot stop a running system; only the interview's writes can make the status met.
    touches_requirements = any(
        a.partition("=")[0].split(".")[0].split("[")[0].removesuffix("+") == "requirements"
        for a in argv
    )
    before: dict = {}

    def validate(doc: dict) -> list[str]:
        problems = checks.validate(doc) + checks.new_unknown_keys(before, doc)
        if touches_requirements:
            problems += checks.incomplete(doc)
        return problems

    try:
        from hopsworks.cli import system_doc
    except ImportError:
        # Without the hops CLI: no lock or conflict check, but still never a partial file.
        return _write_alone(argv, validate, before)

    def change(doc: dict) -> None:
        before.clear()
        before.update(copy.deepcopy(doc))
        for assignment in argv:
            apply(doc, assignment)

    try:
        system_doc.update(ROOT, change, validate)
    except system_doc.Invalid as exc:
        print(exc.message, file=sys.stderr)
        return 1
    return 0


def _write_alone(argv: list[str], validate, before: dict) -> int:
    path = ROOT / "system.yaml"
    doc = (yaml.safe_load(path.read_text(encoding="utf-8")) if path.exists() else {}) or {}
    before.update(copy.deepcopy(doc))
    for assignment in argv:
        apply(doc, assignment)
    problems = validate(doc)
    if problems:
        for line in problems:
            print(line, file=sys.stderr)
        return 1
    fd, tmp = tempfile.mkstemp(dir=ROOT, prefix=".system.yaml.")
    with os.fdopen(fd, "w", encoding="utf-8") as out:
        out.write(yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=100))
        out.flush()
        os.fsync(out.fileno())
    os.replace(tmp, path)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
