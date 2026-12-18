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

import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import engine


@pytest.fixture
def no_engine(monkeypatch):
    monkeypatch.setattr(engine, "_engine", None)
    monkeypatch.setattr(engine, "_engine_type", None)


@pytest.mark.parametrize("engine_type", ["spark", "spark-no-metastore", "spark-delta"])
def test_a_spark_engine_without_pyspark_says_to_install_it(
    mocker, no_engine, engine_type
):
    mocker.patch("hsfs.engine.importlib.util.find_spec", return_value=None)
    spark_engine = mocker.patch("hsfs.engine.spark.Engine")
    spark_no_metastore_engine = mocker.patch("hsfs.engine.spark_no_metastore.Engine")

    with pytest.raises(FeatureStoreException, match="needs PySpark"):
        engine._init(engine_type)

    spark_engine.assert_not_called()
    spark_no_metastore_engine.assert_not_called()
    assert engine._engine is None
