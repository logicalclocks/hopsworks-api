#!/bin/bash
# Build the hopsworks distributions Jenkins publishes, into <out dir>:
#   hopsworks-<version>.tar.gz                  sdist
#   hopsworks-<version>-py3-none-any.whl        pure Python, for every platform without a native wheel
#   hopsworks-<version>-cp310-abi3-manylinux_2_28_x86_64.whl
#                                               the same with hopsworks_native, for CPython 3.10+ on Linux x86_64
#   SHA256SUMS
# Every step runs in a container pinned by digest, so the agent needs only bash and docker. The build
# fails unless pip picks the native wheel for Linux x86_64 and hopsworks_native imports from it on the
# oldest and newest Python the SDK supports.
#
# usage: [CACHE_SCOPE=<name>] rust/packaging/build.sh <out dir>
#
# CACHE_SCOPE names the Docker volume that keeps the Rust toolchain and the downloaded crates between
# builds: Jenkins keeps one for releases and one for the main and release branch builds. Compiled
# output is never kept, so a checkout can never take another's.
set -euo pipefail

OUT=${1:?usage: rust/packaging/build.sh <out dir>}
ROOT=$(cd "$(dirname "$0")/../.." && pwd)
RUST_VERSION=1.100.1
MATURIN_VERSION=1.16.0
CMAKE_VERSION=3.31.10
# OpenSSL 3.5, the LTS line, linked in statically. To update it, change both pins.
OPENSSL_VERSION=3.5.10
OPENSSL_SHA256=809c73022dfbda5dc7c6c6908cb838d59cbbace61c02f4e6b5cbf0b3c456ca03
# glibc 2.28, the same as hops-deltalake, which the python extra installs.
MANYLINUX=quay.io/pypa/manylinux_2_28_x86_64@sha256:d9d8d09287b28dfe379b4398704f96753344924da416bbabacbdbf953993a05a
PYTHON_BUILD=python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7
PYTHON_OLDEST=python:3.10-slim@sha256:6ff506466f8b1e981719b468cc0023b8ef000b983cdec0eafe119d01f379e31d
PYTHON_NEWEST=python:3.14-slim@sha256:f57c4c23b985d95deea5bc5249e2f9c8a512b4cc9d5d3fd31900cbd2f5f0a604
CACHE_VOLUME=hopsworks-native-wheels-${CACHE_SCOPE:-local}

if [ "$(uname -m)" != x86_64 ]; then
    echo "builds the Linux x86_64 wheel natively, so it runs on an x86_64 agent" >&2
    exit 1
fi
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
if [ -n "$(ls -A "$OUT")" ]; then
    echo "$OUT is not empty" >&2
    exit 1
fi
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
# The containers run as root; hand what they write back to the caller.
OWNER="$(id -u):$(id -g)"

echo "=== hopsworks sdist and pure-Python wheel"
docker run --rm -v "$ROOT:/src:ro" -v "$OUT:/out" -e OWNER="$OWNER" "$PYTHON_BUILD" bash -euc '
    cp -r /src/python /tmp/sdk
    rm -f /tmp/sdk/LICENSE /tmp/sdk/README.md
    cp /src/LICENSE /src/README.md /tmp/sdk/
    pip install --quiet --root-user-action=ignore build
    python -m build --outdir /out /tmp/sdk
    chown "$OWNER" /out/*'

echo "=== hopsworks_native for Linux x86_64, and the licenses of what it links in"
mkdir "$WORK/native"
docker run --rm -v "$ROOT:/src:ro" -v "$WORK/native:/out" -v "$CACHE_VOLUME:/cache" \
    -e OWNER="$OWNER" -e RUST_VERSION="$RUST_VERSION" -e MATURIN_VERSION="$MATURIN_VERSION" \
    -e CMAKE_VERSION="$CMAKE_VERSION" -e OPENSSL_VERSION="$OPENSSL_VERSION" -e OPENSSL_SHA256="$OPENSSL_SHA256" \
    "$MANYLINUX" bash -euc '
    export CARGO_HOME=/cache/cargo RUSTUP_HOME=/cache/rustup CARGO_TARGET_DIR=/tmp/target
    export PATH=/cache/cargo/bin:/tmp/tools/bin:$PATH
    # OpenSSL needs perl.
    yum install -q -y perl-core perl-IPC-Cmd > /dev/null
    curl -sSfL -o /tmp/openssl.tar.gz \
        "https://github.com/openssl/openssl/releases/download/openssl-$OPENSSL_VERSION/openssl-$OPENSSL_VERSION.tar.gz"
    echo "$OPENSSL_SHA256  /tmp/openssl.tar.gz" | sha256sum -c -
    mkdir /tmp/openssl-src
    tar -xzf /tmp/openssl.tar.gz -C /tmp/openssl-src --strip-components=1
    # Built before install_sw, whose three builds are separate makes that compile the same files at once under -j.
    (cd /tmp/openssl-src && ./Configure no-shared --prefix=/tmp/openssl --libdir=lib > /dev/null \
        && make -j"$(nproc)" build_sw > /dev/null && make install_sw > /dev/null)
    # openssl-sys reads OPENSSL_DIR and OPENSSL_STATIC, librdkafka CMake reads OPENSSL_ROOT_DIR: both link this OpenSSL.
    export OPENSSL_DIR=/tmp/openssl OPENSSL_STATIC=1 OPENSSL_ROOT_DIR=/tmp/openssl
    if [ ! -x /cache/cargo/bin/rustup ]; then
        curl -sSf https://sh.rustup.rs | sh -s -- -y -q --no-modify-path --profile minimal --default-toolchain none
    fi
    rustup toolchain install "$RUST_VERSION" --profile minimal
    rustup default "$RUST_VERSION"
    /opt/python/cp312-cp312/bin/python -m venv /tmp/tools
    /tmp/tools/bin/pip install --quiet "maturin==$MATURIN_VERSION" "cmake==$CMAKE_VERSION"
    maturin build --release --locked --compatibility manylinux_2_28 --manifest-path /src/rust/Cargo.toml --out /out
    /tmp/tools/bin/python /src/rust/packaging/licenses.py x86_64-unknown-linux-gnu /out/THIRD_PARTY_LICENSES
    printf "\nOpenSSL %s (Apache-2.0)\n\n" "$OPENSSL_VERSION" >> /out/THIRD_PARTY_LICENSES
    cat /tmp/openssl-src/LICENSE.txt >> /out/THIRD_PARTY_LICENSES
    chown -R "$OWNER" /out'

echo "=== bundle"
docker run --rm -v "$ROOT:/src:ro" -v "$OUT:/out" -v "$WORK/native:/native:ro" -e OWNER="$OWNER" "$PYTHON_BUILD" bash -euc '
    python /src/rust/packaging/bundle.py /out/hopsworks-*-py3-none-any.whl /native/hopsworks_native-*.whl \
        /native/THIRD_PARTY_LICENSES /out
    chown "$OWNER" /out/*'

for image in "$PYTHON_OLDEST" "$PYTHON_NEWEST"; do
    echo "=== pip picks the native wheel and hopsworks_native imports, ${image%%@*}"
    # --no-deps: the check is the extension, which imports without pyarrow or any other dependency.
    docker run --rm -v "$OUT:/dist:ro" "$image" bash -euc '
        pip install --quiet --root-user-action=ignore --no-deps --no-index --find-links /dist hopsworks
        python - <<"PY"
import importlib.metadata

import hopsworks_native

files = [str(f) for f in importlib.metadata.distribution("hopsworks").files]
assert any(f.startswith("hopsworks_native/") and f.endswith(".so") for f in files), "pip installed the pure wheel"
for name in ("encode_rows", "KafkaProducer", "RestClient"):
    assert hasattr(hopsworks_native, name), name
print(importlib.metadata.version("hopsworks"), hopsworks_native.__file__)
PY'
done

(cd "$OUT" && sha256sum -- * > SHA256SUMS)
ls -l "$OUT"
