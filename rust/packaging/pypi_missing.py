"""Print the files of a hopsworks release that PyPI lacks, one per line; fail when PyPI has others.

    python rust/packaging/pypi_missing.py <version> <file>...

A file PyPI already has must have the local file's sha256, and PyPI must have no file the list leaves out: either means another build of the same version published there.
"""

import hashlib
import json
import sys
import urllib.error
import urllib.request


def main(version: str, files: list[str]) -> None:
    try:
        with urllib.request.urlopen(
            f"https://pypi.org/pypi/hopsworks/{version}/json"
        ) as response:
            published = {
                f["filename"]: f["digests"]["sha256"]
                for f in json.load(response)["urls"]
            }
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise
        published = {}
    others = [f for f in published if f not in files]
    differ = [
        f
        for f in files
        if f in published
        and hashlib.sha256(open(f, "rb").read()).hexdigest() != published[f]
    ]
    if others or differ:
        sys.exit(
            f"PyPI has files of hopsworks {version} from another build: {sorted(others + differ)}. "
            "Release a new version rather than add the files of this commit."
        )
    print("\n".join(f for f in files if f not in published))


if __name__ == "__main__":
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2:])
