# hopsworks-native

`pip install "hopsworks[python]"` of a hopsworks release installs it, at the same version, on CPython for Linux (x86_64, aarch64), macOS and Windows (x86_64).

Native code for the `hopsworks` Python client: the encoding of feature group rows for Kafka, and feature vector reads through the RonDB REST server.

When `hopsworks-native` is installed, a Python engine insert into an online feature group (`FeatureGroup.insert`, `FeatureGroup.multi_part_insert`) and an online delete encode the rows in Rust instead of with fastavro row by row.
The payloads and keys are byte for byte those of the fastavro loop in `hsfs.core.kafka_engine`.
Data the encoder cannot reproduce exactly goes through the fastavro loop as before.
Outside Windows the rows are also produced from Rust, through the librdkafka this extension links, with the producer configuration, headers and progress reporting of the confluent-kafka producer it replaces; a configuration it cannot apply, such as a Python callback, is left to confluent-kafka.

A feature vector read through the RonDB REST server (`FeatureView.get_feature_vector(s)` with the REST client) is sent and decoded in Rust, and handed back as the Python values the Python engine builds, or for a batch returned as pandas or polars as a DataFrame built from Arrow columns.
It covers the reads the Python engine reads by position: no passed features, vector database features, logging or transformations to apply.
Any other read, a response whose rows cannot be read by position, and a key value of a type other than int, float, str or bool go through the Python engine as before.

## Turning it off

Set the environment variable `HOPSWORKS_DISABLE_NATIVE` to go back to the Python code, for example when a bug in hopsworks-native is hit:

```bash
export HOPSWORKS_DISABLE_NATIVE=1                # every part
export HOPSWORKS_DISABLE_NATIVE=produce,read     # only these parts
```

```python
import os

os.environ["HOPSWORKS_DISABLE_NATIVE"] = "read"  # from the next call on
```

| Part | Turned off, the work goes to |
| --- | --- |
| `encode` | fastavro, for the Avro rows of an insert or an online delete |
| `produce` | confluent-kafka's producer |
| `read` | urllib3 and the Python engine, for feature vector reads through the RonDB REST server |

Any other value turns every part off, with a warning.
The variable is read on every call; a multi-part insert keeps the producer it started with until it is finalized.
A panic in hopsworks-native is raised as a `FeatureStoreException` that names the setting turning its part off.

## Build

```bash
uv pip install --python python/.venv/bin/python ./rust   # build and install into the hopsworks dev environment
cargo test --manifest-path rust/Cargo.toml               # Rust unit tests
uv run --project python pytest python/tests/core/test_kafka_engine_native.py   # parity with the fastavro loop
uv run --project python pytest python/tests/core/test_vector_server_native.py  # parity with the Python REST engine
```

`cargo test` builds without the `python` feature, so it needs no Python installation to link against.
Building needs cmake and perl as well, for the librdkafka and OpenSSL it builds from source; the producer tests run against librdkafka's mock cluster, so neither needs a broker.

## Versions and releases

Its version is the hopsworks version.
A release bumps `Cargo.toml` with `python/hopsworks_common/version.py` and pins hopsworks-native in the `python` extra of `python/pyproject.toml`; the release tag publishes the wheels (`.github/workflows/native-wheels.yml`).
A `.dev` version does not pin it, so an install of hopsworks from git comes without it; `uv sync` builds it from this directory wherever it is a dependency (`[tool.uv.sources]`).
`check_version.py` checks all of this and prints the pin line a release needs.
