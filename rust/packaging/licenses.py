"""Write the license and notice texts of every crate the extension links in, and of the C libraries they build.

    python rust/packaging/licenses.py <target triple> <out file>

Runs where `cargo` can resolve rust/Cargo.lock offline, after a build of the target.
Takes the crates of the `python` feature's normal dependencies, and of its build dependencies only the -src crates, whose vendored C sources are compiled in; build tools such as cc and cmake ship nothing.
Within each crate it takes every LICENSE, COPYING and NOTICE file up to three folders deep, which finds librdkafka, zlib and zstd in the -sys crates that vendor them.
OpenSSL is built outside cargo, and build.sh appends its license.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path


MANIFEST = Path(__file__).resolve().parents[1] / "Cargo.toml"
FEATURES = "python,pyo3/extension-module"
PREFIXES = ("license", "licence", "copying", "notice")
SKIP_DIRS = {"tests", "test", "testdata", "examples", "benches", "fuzz", ".git"}


def _cargo(*args: str) -> str:
    return subprocess.run(
        ["cargo", *args, "--manifest-path", str(MANIFEST), "--offline"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def _license_files(crate_dir: Path) -> list[Path]:
    found = []
    stack = [(crate_dir, 0)]
    while stack:
        folder, depth = stack.pop()
        for entry in sorted(folder.iterdir()):
            if entry.is_dir():
                if depth < 3 and entry.name.lower() not in SKIP_DIRS:
                    stack.append((entry, depth + 1))
            elif entry.name.lower().startswith(PREFIXES):
                found.append(entry)
    return sorted(found)


def _crates(target: str, edges: str) -> set[tuple[str, str]]:
    tree = _cargo(
        "tree",
        "--target",
        target,
        "--features",
        FEATURES,
        "--edges",
        edges,
        "--prefix",
        "none",
        "--format",
        "{p}",
    )
    # "name v1.2.3" or "name v1.2.3 (path)".
    return {tuple(line.split()[:2]) for line in tree.splitlines() if line.strip()}


def main(target: str, out: Path) -> None:
    linked = _crates(target, "normal") | {
        crate for crate in _crates(target, "normal,build") if crate[0].endswith("-src")
    }
    metadata = json.loads(
        _cargo("metadata", "--format-version", "1", "--features", FEATURES)
    )
    root = metadata["resolve"]["root"]
    sections = []
    missing = []
    for package in sorted(
        metadata["packages"], key=lambda p: (p["name"], p["version"])
    ):
        if (package["name"], f"v{package['version']}") not in linked or package[
            "id"
        ] == root:
            continue
        crate_dir = Path(package["manifest_path"]).parent
        texts = _license_files(crate_dir)
        if not texts:
            missing.append(f"{package['name']} {package['version']}")
            continue
        header = f"{package['name']} {package['version']} ({package.get('license') or 'see below'})"
        body = "\n\n".join(
            f"--- {path.relative_to(crate_dir)}\n\n{path.read_text(errors='replace').strip()}"
            for path in texts
        )
        sections.append(f"{'=' * 79}\n{header}\n{'=' * 79}\n\n{body}\n")
    if missing:
        sys.exit("No license text found for: " + ", ".join(missing))
    out.write_text(
        "hopsworks-native (hopsworks_common._native) links in the following crates and libraries.\n"
        "Their license and notice texts follow.\n\n" + "\n".join(sections)
    )


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(sys.argv[1], Path(sys.argv[2]))
