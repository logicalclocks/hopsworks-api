# Dependencies

All Python dependency declarations live in `python/pyproject.toml`.

## Core (always installed)

- `requests` — HTTP client for all REST calls
- `furl` — URL construction and manipulation
- `boto3` — AWS SDK (S3, STS credential chaining)
- `pandas` — DataFrame operations, offline feature data
- `numpy` — numerical utilities
- `pyhumps 1.6.1` — camelCase ↔ snake_case conversion for JSON serialization
- `avro 1.12.0` — Avro serialization for Kafka
- `grpcio`, `protobuf` — gRPC for Arrow Flight and the online store
- `opensearch-py` — OpenSearch integration
- `hopsworks-apigen` — `@public`, `@deprecated`, `@also_available_as` decorators
- `fsspec` — filesystem abstraction
- `retrying` — retry decorator for flaky operations

## Optional Extras

Installed with `uv sync --extra <name> ...`.

- `python` — `pyarrow`, `confluent-kafka`, `polars`; needed for the Python engine with Arrow Flight and Kafka reading
- `great-expectations` — feature validation with Expectation Suites
- `polars` — Polars DataFrame support
- `sqlalchemy-1` — legacy SQLAlchemy 1.x compatibility
- `mcp` — Model Context Protocol server (`hopsworks-mcp` script)
- `dev` — all of the above plus `pytest`, `ruff`, `docsig`, `pyspark`, `moto`, `delta-spark`, `pre-commit`

## hopsworks-native

`rust/` builds `hopsworks-native`, a Rust extension (PyO3, maturin) that the `hopsworks` wheel for Linux x86_64 carries as `hopsworks_common._native`, a private module of the package; every other platform gets the pure-Python wheel, and an install from git or the sdist comes without it.
A development build copies the library into the source tree, where an editable install finds it:

```bash
cargo build --release --manifest-path rust/Cargo.toml --features python,pyo3/extension-module
cp rust/target/release/libhopsworks_native.so python/hopsworks_common/_native.abi3.so   # .dylib on macOS
```

When it is installed, `kafka_engine._native_rows` encodes the rows of a Kafka insert or online delete with it instead of with fastavro, and `OnlineStoreRestClientEngine._native_read` sends and decodes the feature vector reads `VectorServer` would read by position.
Outside Windows its `KafkaProducer` produces them too, through the librdkafka it links (`kafka_engine._init_kafka_producer`), configured as confluent-kafka's producer would be; a configuration it cannot apply, such as a Python callback in `kafka_producer_config`, leaves the write to confluent-kafka.
Building it needs cmake besides a Rust toolchain and a C compiler, for librdkafka, and OpenSSL's development files with pkg-config, or `OPENSSL_DIR` naming an OpenSSL installation; the published wheel links in OpenSSL 3.5 LTS, which `rust/packaging/build.sh` builds from source, pinned by version and sha256.
`hopsworks_common.core.native._module(part)` gives the module, or `None` when it is not installed (`HAS_HOPSWORKS_NATIVE`) or `HOPSWORKS_DISABLE_NATIVE` turns `part` off: `1` turns off every part, a comma-separated list of `encode`, `produce` and `read` only those.
Every call into it runs inside `native._bug_report(part)`, which raises a panic, pyo3's `PanicException` (a `BaseException`), as a `FeatureStoreException` naming the setting that turns the part off.
Jenkins builds and publishes the wheels with `rust/packaging/build.sh`, which imports the extension from the native wheel before anything is published: releases to PyPI, and every build of `main` and the release branches to `https://repo.hops.works/master/hopsworks/<Maven version>/`, overwritten like the hsfs jars, where SNAPSHOT images and loadtests install them by URL (`rust/README.md`).
No dependency names it, so its crate version is never released and a release changes nothing in `rust/`.
Its crates are locked in `rust/Cargo.lock` at the newest versions that build together; `cargo update --manifest-path rust/Cargo.toml --verbose` lists any newer release left out.
`pyo3` stays on the minor version that the `arrow` release's `pyarrow` feature depends on, since a second `pyo3` cannot be linked into the same extension.

## Guarding Optional Imports

All optional-package code paths must be guarded.
Never import optional packages at module level.

```python
if TYPE_CHECKING:
    import polars

@uses_polars # from hopsworks_common.decorators
def to_polars_dataframe(self) -> polars.DataFrame:
    import polars
    ...
```

The `@uses_polars`, `@uses_great_expectations`, `@uses_confluent_kafka` decorators raise a clear `ImportError` with install instructions when the package is missing.

## Adding a New Dependency

- Core dep: add to `[project].dependencies` in `python/pyproject.toml`
- Optional dep: add to `[project.optional-dependencies]` and guard all imports
- Significant optional dep: add a corresponding test job in `.github/workflows/python.yml`

### Version Policy

- Strict pins for stability-critical packages: `pyhumps==1.6.1`, `avro==1.12.0`
- Range bounds for flexibility: `pandas<2.4.0`, `numpy>=1.26.3,<2.5.0`, `grpcio>=1.49.1,<2.0.0`
- A separate CI job tests with `pandas 1.x` to maintain backwards compatibility

## Documentation Links

- `requests` — https://docs.python-requests.org/en/latest/
- `furl` — https://raw.githubusercontent.com/gruns/furl/refs/heads/master/README.md
- `boto3` — https://docs.aws.amazon.com/boto3/latest/index.html
- `pandas` — https://pandas.pydata.org/docs/
- `numpy` — https://numpy.org/doc/stable/
- `pyhumps` — https://github.com/nficano/humps
- `avro` — https://avro.apache.org/docs/
- `grpcio` — https://grpc.io/docs/languages/python/
- `protobuf` — https://protobuf.dev/getting-started/pythontutorial/
- `opensearch-py` — https://opensearch-project.github.io/opensearch-py/
- `hopsworks-apigen` — https://raw.githubusercontent.com/logicalclocks/hopsworks-apigen/refs/heads/main/README.md
- `fsspec` — https://filesystem-spec.readthedocs.io/en/latest/
- `retrying` — https://raw.githubusercontent.com/rholder/retrying/refs/heads/master/README.rst
- `pyarrow` — https://arrow.apache.org/docs/python/
- `confluent-kafka` — https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html
- `polars` — https://docs.pola.rs/
- `great-expectations` — https://docs.greatexpectations.io/
