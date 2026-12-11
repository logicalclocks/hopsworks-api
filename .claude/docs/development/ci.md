# CI

Defined in `.github/workflows/python.yml`.
All jobs must pass before a PR can be merged.

## Jobs

### Lint and Style Check

Runs first; test jobs depend on it.

```bash
uv run --project python ruff check python/
uv run --project python ruff format --check python/
uv run --project python docsig python/hopsworks python/hsfs python/hsml python/hopsworks_common
```

Fails if any linting error is present, if formatting differs from what `ruff format` would produce, or if any docstring `Parameters:` section mismatches its signature.

### Importability Check

Imports every module in the four packages and validates every `__all__` entry resolves, catching stale `from X import Y` / broken re-export shims that the test suite never exercises.

```bash
uv run --project python python python/scripts/check_importable.py
```

### PEP-8 / Public-API Check

Enforces that every function/method is either `@public`/`@deprecated` or PEP-8 private (`_`-prefixed), modulo the documented carve-outs — see @docs/conventions/public-api.md.
Flags any public-named symbol that lacks `@public` (internal code masquerading as API) and any other visibility-rule violation.

```bash
uv run --project python python python/scripts/check_pep8_public.py
```

### Unit Tests — Main Matrix

Python versions: 3.10, 3.11, 3.12, 3.13, 3.14.
Full dev install.
`PYSPARK_SUBMIT_ARGS` set to include the Avro package.
Timezone set to `UTC`.
Every unit-test job and the coverage job run `pytest -n logical --dist worksteal`: one pytest-xdist worker per vCPU of the runner (4 on Linux and Windows, 3 on macOS), and an idle worker takes half of the unstarted tests of the busiest one.
`-n auto` would count physical cores, 2 on a 4-vCPU runner, in the jobs that install psutil.
Local runs stay serial unless you pass `-n` yourself.

### Native Kafka Encoder

Python 3.13.
Builds with the latest stable Rust, fails on any crate in `rust/Cargo.lock` with a RustSec advisory (`cargo audit`), checks the formatting, lints and tests the Rust crate in `rust/` (hopsworks-native), builds it into the source tree as `hopsworks_common/_native`, and runs the Kafka insert tests with it.
`tests/core/test_kafka_engine_native.py` compares the native encoding with the fastavro row loop of the same commit, so a change to `kafka_engine._encode_row` that the crate does not follow fails here.
It also writes the same frames through hopsworks-native's producer and through confluent-kafka to librdkafka's mock cluster (`hopsworks_common._native._MockCluster`) and compares the records each partition holds.
`tests/core/test_vector_server_native.py` compares native feature vector reads with the Python REST engine's, every return type, against a stand-in server answering with rows the RonDB REST server returned for a feature of every type it serves (`tests/fixtures/rdrs_feature_vector_fixtures.json`).
Every other job runs without hopsworks-native, and `tests/conftest.py` sets `HOPSWORKS_DISABLE_NATIVE` for every test but the native ones.

```bash
cargo test --manifest-path rust/Cargo.toml
cargo build --release --manifest-path rust/Cargo.toml --features python,pyo3/extension-module
cp rust/target/release/libhopsworks_native.so python/hopsworks_common/_native.abi3.so
uv run --project python pytest python/tests/core/test_kafka_engine_native.py python/tests/core/test_vector_server_native.py
```

### Unit Tests — No Optional Dependencies

Python 3.10.
Core install only, no extras.
Ensures optional-dep code paths do not accidentally import optional packages at module load time.

### Unit Tests — Pandas 1.x

Python 3.9–3.11.
Installs `pandas<2.0`.
Verifies backwards compatibility.

### Spark Ivy Cache

The test jobs load spark-avro through `PYSPARK_SUBMIT_ARGS=--packages org.apache.spark:spark-avro_2.13:4.1.1`, which Spark resolves with Ivy into `~/.ivy2.5.2` when it starts.
Each job restores that directory from the `ivy-spark-avro-4.1.1` cache, which `.github/workflows/spark-ivy-cache.yml` saves on `main` for Linux and for Windows.
Without it the job downloads spark-avro from Maven Central, which rate-limits the runners.
A spark-avro bump changes the version in every cache key, in every `PYSPARK_SUBMIT_ARGS`, and in `spark-ivy-cache.yml`.

## What Makes Each Job Fail

- Formatting differs → run `ruff format`
- Lint rule violation → run `ruff check --fix`, fix remaining manually
- Docstring/signature mismatch → align `Parameters:` with signature
- Test assertion fails → fix the logic or update the test
- A test fails in CI but passes on its own → another test on the same xdist worker left global state behind (an engine, a client, an environment variable); find the tests that ran before it on that worker with `pytest -n logical --dist worksteal -v`, replay them in one process, and make the leaking test restore what it changes
- `Install uv` fails with `Error: fetch failed` → setup-uv could not fetch the uv version manifest from the Astral mirror or from GitHub after its retries; re-run the job.
  setup-uv publishes no major tags since v8, so a bump changes the exact release (`@v10.4.0`) in every workflow.
- Every Spark test fails with `JAVA_GATEWAY_EXITED` after `unresolved dependency: org.apache.spark#spark-avro_2.13;4.1.1: not found` → the spark-avro download failed (see Spark Ivy Cache); re-run the job
- Import error at test collection → check for missing guards on optional imports
- Module fails to import / `__all__` entry unresolved → fix the stale import or re-export (often a rename left a dangling `from X import Y`)
- Public-named symbol without `@public` → either add `@public` (if user-facing — confirm first) or rename it `_`-private (if internal); see the visibility decision rule

