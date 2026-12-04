# hopsworks-native

The `hopsworks` wheel for CPython 3.10 and later on Linux x86_64 carries it as the `hopsworks_native` module; every other platform installs the pure-Python wheel, which works without it.

Native code for the `hopsworks` Python client: the encoding of feature group rows for Kafka, and feature vector reads through the RonDB REST server.

When `hopsworks_native` is installed, a Python engine insert into an online feature group (`FeatureGroup.insert`, `FeatureGroup.multi_part_insert`) and an online delete encode the rows in Rust instead of with fastavro row by row.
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

## Packaging and publishing

`packaging/build.sh <out dir>` builds what Jenkins publishes, each step in a container pinned by digest:

- `hopsworks-<version>.tar.gz` and `hopsworks-<version>-py3-none-any.whl`, as `python -m build` writes them.
- `hopsworks-<version>-cp310-abi3-manylinux2014_x86_64.manylinux_2_17_x86_64.whl`: the pure wheel with `hopsworks_native` added by `packaging/bundle.py`, built in the manylinux2014 image so that glibc 2.17 and later can load it, with the license texts of the crates and C libraries it links in (`packaging/licenses.py`) and its SBOM.
- `SHA256SUMS`.

pip installs the native wheel where its tags match and the pure wheel elsewhere.
The script fails unless pip picks the native wheel on Linux x86_64 and `hopsworks_native` imports from it on Python 3.10 and 3.14.
The extension is built for Linux x86_64 only, the one platform the Jenkins agents run and can import it on.

| Jenkins job | Branches | Publishes |
| --- | --- | --- |
| `hopsworks-pypi` (`Jenkinsfile`) | `branch-*` | every file to PyPI, after all of them are built and checked: `packaging/publish.sh` keeps them under the commit first, and `packaging/pypi_publish.sh` uploads the kept files PyPI lacks, refusing a version whose files on PyPI another build made |
| `hopsworks-spark-4.1` (`.github/java.Jenkinsfile`) | `main`, release branches | every file to `https://repo.hops.works/master/hopsworks/<commit>/`, then `<branch>.commit` names the commit |
| `hopsworks-api-workflows` (`.github/ci.Jenkinsfile`) | pull requests | every file to `https://repo.hops.works/master/hopsworks/<commit>/`, and the Linux x86_64 wheel's URL to the loadtests, when the loadtest branch's e2e_small takes it |

`packaging/publish.sh` writes a commit's folder once and never changes it, so a SNAPSHOT image or a loadtest that installed a wheel by its URL gets the same file again from an exported environment.
The crate's own version, `0.0.0`, is never released: the wheels carry the hopsworks version.
