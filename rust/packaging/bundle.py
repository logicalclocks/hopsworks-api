"""Make a platform wheel of hopsworks that carries hopsworks-native, from the pure-Python wheel and the extension's wheel.

    python rust/packaging/bundle.py <hopsworks pure wheel> <hopsworks-native wheel> <third-party licenses> <out dir>

The result is the pure wheel with the extension added as hopsworks_common._native, tagged for the extension's platform, so that pip prefers it there and installs the pure wheel elsewhere.
The extension wheel's SBOM and the licenses of what it links in go into the dist-info.
"""

from __future__ import annotations

import base64
import hashlib
import sys
import zipfile
from pathlib import Path


# maturin writes a pure Rust crate's extension as a top-level package, which the hopsworks wheel carries
# inside hopsworks_common instead; its __init__.py re-export and py.typed are left out.
_EXTENSION = {
    "_native/_native.abi3.so": "hopsworks_common/_native.abi3.so",
    "_native/__init__.pyi": "hopsworks_common/_native.pyi",
}


def _record_line(path: str, data: bytes) -> str:
    digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=")
    return f"{path},sha256={digest.decode()},{len(data)}"


def _dist_info(names: list[str]) -> str:
    (found,) = {
        n.split("/")[0] for n in names if n.split("/")[0].endswith(".dist-info")
    }
    return found


def bundle(pure: Path, native: Path, licenses: Path, out_dir: Path) -> Path:
    """Write the bundled wheel into `out_dir` and return its path."""
    name, version, python_tag, abi_tag, platform_tag = pure.stem.split("-")
    if (python_tag, abi_tag, platform_tag) != ("py3", "none", "any"):
        raise ValueError(f"{pure.name} is not a pure-Python wheel")
    native_tags = native.stem.split("-")[-3:]
    if native_tags[2] == "any" or native_tags[2].startswith("linux_"):
        raise ValueError(
            f"{native.name} is not a manylinux, macOS or Windows wheel: pip would refuse it on PyPI"
        )

    with zipfile.ZipFile(pure) as zp, zipfile.ZipFile(native) as zn:
        pure_info = _dist_info(zp.namelist())
        native_info = _dist_info(zn.namelist())
        files: dict[str, bytes] = {}
        for entry in zp.namelist():
            if entry not in (f"{pure_info}/RECORD", f"{pure_info}/WHEEL"):
                files[entry] = zp.read(entry)
        for entry in zn.namelist():
            top, _, rest = entry.partition("/")
            if top == native_info:
                if rest.startswith("sboms/"):
                    files[f"{pure_info}/{rest}"] = zn.read(entry)
            elif entry in _EXTENSION:
                if _EXTENSION[entry] in files:
                    raise ValueError(f"{_EXTENSION[entry]} is in both wheels")
                files[_EXTENSION[entry]] = zn.read(entry)
        missing = sorted(set(_EXTENSION.values()) - files.keys())
        if missing:
            raise ValueError(f"{native.name} has nothing for {', '.join(missing)}")
        native_wheel = zn.read(f"{native_info}/WHEEL").decode()

    tags = [line for line in native_wheel.splitlines() if line.startswith("Tag: ")]
    files[f"{pure_info}/WHEEL"] = (
        "Wheel-Version: 1.0\n"
        "Generator: hopsworks rust/packaging/bundle.py\n"
        "Root-Is-Purelib: false\n" + "".join(f"{tag}\n" for tag in tags)
    ).encode()

    license_path = f"{pure_info}/licenses/THIRD_PARTY_LICENSES"
    files[license_path] = licenses.read_bytes()
    metadata = files[f"{pure_info}/METADATA"].decode()
    head, separator, body = metadata.partition("\n\n")
    files[f"{pure_info}/METADATA"] = (
        f"{head}\nLicense-File: THIRD_PARTY_LICENSES{separator}{body}".encode()
    )

    record = f"{pure_info}/RECORD"
    lines = [_record_line(path, data) for path, data in files.items()]
    files[record] = ("\n".join([*lines, f"{record},,"]) + "\n").encode()

    out = out_dir / f"{name}-{version}-{'-'.join(native_tags)}.whl"
    # The dist-info last, RECORD at the very end, as the wheel spec recommends.
    order = sorted(files, key=lambda p: (p.startswith(pure_info), p == record, p))
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as zout:
        for path in order:
            info = zipfile.ZipInfo(path, date_time=(1980, 1, 1, 0, 0, 0))
            info.external_attr = 0o644 << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            zout.writestr(info, files[path])
    return out


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    print(bundle(*(Path(a) for a in sys.argv[1:])))
