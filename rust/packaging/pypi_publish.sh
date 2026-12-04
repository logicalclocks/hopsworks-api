#!/bin/bash
# Upload the files rust/packaging/build.sh built for a release to PyPI, all of them or none.
#
# Every push to a release branch builds the version in python/hopsworks_common/version.py again. When
# PyPI has all of this version's files, there is nothing to do. When it has some, another commit of
# the same version may have built them, and adding this commit's would publish two commits under one
# version, so it refuses instead.
#
# usage: PYPI_USR=... PYPI_PSW=... rust/packaging/pypi_publish.sh <dist dir>
set -euo pipefail

DIST=${1:?usage: rust/packaging/pypi_publish.sh <dist dir>}
cd "$DIST"
sdist=$(ls -- hopsworks-*.tar.gz)
version=${sdist#hopsworks-}
version=${version%.tar.gz}
files=(hopsworks-*.tar.gz hopsworks-*.whl)

published=$(python3 - "$version" <<'PY'
import json
import sys
import urllib.error
import urllib.request

try:
    with urllib.request.urlopen(f"https://pypi.org/pypi/hopsworks/{sys.argv[1]}/json") as response:
        print("\n".join(f["filename"] for f in json.load(response)["urls"]))
except urllib.error.HTTPError as e:
    if e.code != 404:
        raise
PY
)

missing=()
for file in "${files[@]}"; do
    grep -qxF "$file" <<< "$published" || missing+=("$file")
done
if [ ${#missing[@]} -eq 0 ]; then
    echo "PyPI has every file of hopsworks $version already"
    exit 0
fi
if [ -n "$published" ]; then
    echo "PyPI has some files of hopsworks $version, from another build:" >&2
    echo "$published" >&2
    echo "and not ${missing[*]}. Release a new version rather than add this commit's files." >&2
    exit 1
fi
twine upload -u "$PYPI_USR" -p "$PYPI_PSW" "${files[@]}"
