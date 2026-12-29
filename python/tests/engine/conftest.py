#
#   Copyright 2026 Hopsworks AB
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
from __future__ import annotations

import os

import pytest

from tests import util


@pytest.fixture(scope="module")
def golden_spark(tmp_path_factory):
    """The shared Spark session, with the database of the generated SQL in a temporary directory."""
    pytest.importorskip("pyspark")
    if os.name == "nt":
        pytest.skip("Spark cannot save a table on Windows")
    spark = util.get_or_create_local_spark_session()
    location = tmp_path_factory.mktemp("fs1").as_uri()
    spark.sql("DROP DATABASE IF EXISTS fs1 CASCADE")
    spark.sql(f"CREATE DATABASE fs1 LOCATION '{location}'")
    # the default of 200 partitions makes every window of these small tables slow
    partitions = spark.conf.get("spark.sql.shuffle.partitions")
    spark.conf.set("spark.sql.shuffle.partitions", "2")
    yield spark
    spark.conf.set("spark.sql.shuffle.partitions", partitions)
    spark.sql("DROP DATABASE IF EXISTS fs1 CASCADE")
