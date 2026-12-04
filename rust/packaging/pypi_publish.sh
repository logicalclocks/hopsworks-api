#!/bin/bash
# Upload a release's files to PyPI so that its version ends up with exactly them.
#
# The files are the ones publish.sh kept under the commit, so that a retry of the same commit uploads the
# same bytes. Every file PyPI already has must have the sha256 of the local one; then the missing ones
# are uploaded, which finishes an upload that failed half-way. A file with another digest was built by
# another commit of the same version, and adding this commit's would publish two commits under one
# version, so it refuses instead.
#
# usage: PYPI_USR=... PYPI_PSW=... rust/packaging/pypi_publish.sh <dir with the release files>
set -euo pipefail

DIST=${1:?usage: rust/packaging/pypi_publish.sh <dir with the release files>}
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$DIST"
sdist=$(ls -- hopsworks-*.tar.gz)
version=${sdist#hopsworks-}
version=${version%.tar.gz}

missing=$(python3 "$HERE/pypi_missing.py" "$version" hopsworks-*.tar.gz hopsworks-*.whl)
if [ -z "$missing" ]; then
    echo "PyPI has every file of hopsworks $version already"
    exit 0
fi
# shellcheck disable=SC2086 # one file name per line, none with spaces
twine upload -u "$PYPI_USR" -p "$PYPI_PSW" $missing
