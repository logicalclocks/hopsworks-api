#!/bin/bash
# Publish what rust/packaging/build.sh built from one commit into /opt/repository/master/hopsworks/<commit>/,
# which repo.hops.works serves as https://repo.hops.works/master/hopsworks/<commit>/. A commit's folder is
# written once and never changed, so an image or a loadtest that recorded a wheel's URL installs the same
# file later. With a branch, <branch>.commit then names the commit, the newest of the branch published.
# Prints the URL of the Linux x86_64 wheel.
#
# usage: rust/packaging/publish.sh <dist dir> <commit> [<branch>]
set -euo pipefail

DIST=${1:?usage: rust/packaging/publish.sh <dist dir> <commit> [<branch>]}
COMMIT=${2:?usage: rust/packaging/publish.sh <dist dir> <commit> [<branch>]}
BRANCH=${3:-}
DEST=/opt/repository/master/hopsworks
URL=https://repo.hops.works/master/hopsworks

if ! [[ "$COMMIT" =~ ^[0-9a-f]{40}$ ]]; then
    echo "not a full commit SHA: $COMMIT" >&2
    exit 1
fi
(cd "$DIST" && sha256sum --check --quiet SHA256SUMS)
mkdir -p "$DEST"
if [ -e "$DEST/$COMMIT" ]; then
    echo "$DEST/$COMMIT exists; kept as it is" >&2
else
    # Renamed into place whole, so no reader sees a folder without all its files.
    tmp=$(mktemp -d "$DEST/.$COMMIT.XXXXXX")
    cp "$DIST"/* "$tmp"/
    chmod 755 "$tmp"
    chmod 644 "$tmp"/*
    if ! mv -T "$tmp" "$DEST/$COMMIT"; then
        rm -rf "$tmp"
        # Another build of the same commit renamed its folder first.
        test -f "$DEST/$COMMIT/SHA256SUMS"
    fi
fi
if [ -n "$BRANCH" ]; then
    printf '%s\n' "$COMMIT" > "$DEST/.$BRANCH.commit.tmp"
    mv -f "$DEST/.$BRANCH.commit.tmp" "$DEST/$BRANCH.commit"
fi
wheel=$(cd "$DEST/$COMMIT" && ls -- *-manylinux*_x86_64.whl)
echo "$URL/$COMMIT/$wheel"
