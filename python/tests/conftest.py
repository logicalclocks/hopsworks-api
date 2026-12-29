#
#   Copyright 2024 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

import atexit
import os
import shlex
import shutil
import sys
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

import hopsworks
import py4j.clientserver
import pytest
from hopsworks_common import client, connection
from hopsworks_common.client import online_store_rest_client
from hsfs import engine
from hsfs.core import arrow_flight_client


pytest_plugins = [
    "tests.fixtures.backend_fixtures",
    "tests.fixtures.model_fixtures",
    "tests.fixtures.dataframe_fixtures",
    "tests.fixtures.tracing_fixtures",
]

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Once a test has started Spark, a py4j thread calls time.sleep(1) in a loop for the rest of the process.
# With a sleep of its own it does not call the one a later test puts in its place, which would move that test's fake clock.
py4j.clientserver.time = SimpleNamespace(sleep=time.sleep)

# The engine of a test that names none. Test files also build feature groups when they are imported.
connection._hsfs_engine_type = "python"

# set hadoop home if on windows
if os.name == "nt":
    current_path = os.path.dirname(os.path.realpath(__file__))
    os.environ["HADOOP_HOME"] = current_path + "/data/hadoop/"

# Spark's Hive support keeps its catalog in an embedded Derby database, `metastore_db` in the working directory, which only one JVM may open.
# Under pytest-xdist every worker starts its own JVM, so each worker gets its own Derby home and warehouse.
if os.environ.get("PYTEST_XDIST_WORKER"):
    _spark_dir = Path(
        tempfile.mkdtemp(prefix=f"hopsworks-spark-{os.environ['PYTEST_XDIST_WORKER']}-")
    )
    atexit.register(shutil.rmtree, _spark_dir, ignore_errors=True)
    # A session built without a master, as spark.Engine() builds one, runs local[*]: every worker's JVM would schedule on every CPU.
    os.environ["PYSPARK_SUBMIT_ARGS"] = " ".join(
        [
            "--master",
            "local[1]",
            "--conf",
            shlex.quote(
                f"spark.sql.warehouse.dir={(_spark_dir / 'warehouse').as_uri()}"
            ),
            "--driver-java-options",
            shlex.quote(f"-Dderby.system.home={_spark_dir.as_posix()}"),
            os.environ.get("PYSPARK_SUBMIT_ARGS", "pyspark-shell"),
        ]
    )


# PySpark sets these in the test that starts Spark, which every later test of the process shares.
_SET_BY_SPARK = {"SPARK_AUTH_SOCKET_TIMEOUT", "SPARK_BUFFER_SIZE"}


@pytest.fixture(autouse=True)
def _environment_is_restored():
    """Undo what a test, or the code it runs, leaves changed in the environment and the working directory."""
    environ, directory = os.environ.copy(), os.getcwd()
    yield
    for name in os.environ.keys() - environ.keys() - _SET_BY_SPARK:
        del os.environ[name]
    os.environ.update(environ)
    os.chdir(directory)


# What a connection, or a test that stands in for one, sets for the whole process.
_CONNECTION_STATE = [
    (hopsworks, "_hw_connection"),
    (client, "_client"),
    (client, "_connection"),
    (client, "_kserve_installed"),
    (client, "_knative_domain"),
    (client, "_serving_num_instances_limits"),
    (connection, "_hsfs_engine_type"),
    (engine, "_engine"),
    (engine, "_engine_type"),
    (arrow_flight_client, "_arrow_flight_instance"),
    (online_store_rest_client, "_online_store_rest_client"),
]


@pytest.fixture(autouse=True)
def _connection_is_restored():
    """Every test starts without a connection and on the Python engine, whatever the tests before it set."""
    before = [getattr(module, name) for module, name in _CONNECTION_STATE]
    yield
    for (module, name), value in zip(_CONNECTION_STATE, before, strict=True):
        setattr(module, name, value)


# These two do not use monkeypatch: it would be set up before every test's mocker and undone after it.
# A test that patches with monkeypatch what a fixture mocks with mocker would then leave the mock in place.
@pytest.fixture(autouse=True)
def _spark_workers_run_this_interpreter(_environment_is_restored):
    # PySpark reads PYSPARK_PYTHON when a test builds the SparkContext that every later test of the xdist worker shares.
    # Without it the workers run the first python3 on PATH, the runner's system Python (PYTHON_VERSION_MISMATCH), so it is set again before each test in case an earlier test dropped it.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


@pytest.fixture(autouse=True)
def _fastavro_kafka_encoding(_environment_is_restored):
    # Tests of the Kafka insert mock the fastavro row loop, which hopsworks-native would bypass when installed.
    # tests/core/test_kafka_engine_native.py turns it back on.
    os.environ["HOPSWORKS_DISABLE_NATIVE"] = "1"
