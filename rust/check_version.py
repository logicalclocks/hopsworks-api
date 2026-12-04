"""Fail when hopsworks-native and hopsworks disagree on the version, or the python extra pins it wrongly.

    python rust/check_version.py           # in CI
    python rust/check_version.py 5.3.0     # on a release tag, which must match as well

hopsworks-native has the version of hopsworks and is released with it.
A release pins it in the python extra, so that `pip install "hopsworks[python]"` installs it.
A .dev version must not: no index carries a .dev hopsworks-native, so pip could not install hopsworks[python] from git, and uv would build the extension from rust/, which needs a Rust toolchain.
"""

from __future__ import annotations

import re
import sys
import tomllib
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

# The platforms native-wheels.yml builds wheels for.
WHEEL_PLATFORMS = (
    "platform_python_implementation == 'CPython' and ("
    "(sys_platform == 'linux' and (platform_machine == 'x86_64' or platform_machine == 'aarch64'))"
    " or sys_platform == 'darwin'"
    " or (sys_platform == 'win32' and platform_machine == 'AMD64'))"
)


def python_version(cargo_version: str) -> str:
    """A Cargo version written the way maturin writes it for Python: 5.3.0-dev.1 is 5.3.0.dev1."""
    return re.sub(
        r"-(dev|alpha|beta|rc)\.?(\d+)$",
        lambda m: {"dev": ".dev", "alpha": "a", "beta": "b", "rc": "rc"}[m[1]] + m[2],
        cargo_version,
    )


def main() -> int:
    crate = python_version(
        tomllib.loads((ROOT / "rust" / "Cargo.toml").read_text())["package"]["version"]
    )
    hopsworks = re.search(
        r'__version__ = "([^"]+)"',
        (ROOT / "python" / "hopsworks_common" / "version.py").read_text(),
    )[1]
    project = tomllib.loads((ROOT / "python" / "pyproject.toml").read_text())["project"]
    groups = {"dependencies": project.get("dependencies", [])} | {
        f"the {name} extra": requirements
        for name, requirements in project.get("optional-dependencies", {}).items()
    }
    # Requirement strings naming hopsworks-native, by where they are.
    native = {
        where: [
            r for r in requirements if re.match(r"\s*hopsworks[-_.]native\b", r, re.I)
        ]
        for where, requirements in groups.items()
    }
    pin = f"hopsworks-native=={hopsworks}; {WHEEL_PLATFORMS}"

    errors = []
    if crate != hopsworks:
        errors.append(
            f"rust/Cargo.toml is {crate} and python/hopsworks_common/version.py {hopsworks}:"
            " hopsworks-native is released with the version of hopsworks."
        )
    if len(sys.argv) > 1 and sys.argv[1] != hopsworks:
        errors.append(
            f"The release tag {sys.argv[1]} is not the hopsworks version {hopsworks}."
        )
    elsewhere = [
        where
        for where, found in native.items()
        if found and where != "the python extra"
    ]
    if elsewhere:
        errors.append(
            f"Only the python extra of python/pyproject.toml names hopsworks-native, not {', '.join(elsewhere)}."
        )
    if re.search(r"\.dev\d*$", hopsworks):
        if native.get("the python extra"):
            errors.append(
                f"{hopsworks} is a .dev version, so the python extra in python/pyproject.toml"
                " must not pin hopsworks-native: no index carries it."
            )
    elif native.get("the python extra") != [pin]:
        errors.append(
            f"The release {hopsworks} pins hopsworks-native to its own version in the python"
            " extra of python/pyproject.toml, with the line\n"
            f'    "{pin}",'
        )

    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        return 1
    print(f"hopsworks and hopsworks-native are both {hopsworks}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
