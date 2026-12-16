#
#   Copyright 2025 Hopsworks AB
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

import math
import sys

import pandas as pd
import pytest
from hsfs import engine as hopsworks_engine
from hsfs import transformation_function
from hsfs.builtin_transformations import winsorize
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python as python_engine
from hsfs.transformation_function import TransformationType


def test_winsorize_default_thresholds():
    # Arrange
    df = pd.DataFrame(
        {
            "col_0": [0.0, 1.0, 50.0, 99.0, 120.0, math.nan],
            "other": ["a", "b", "c", "d", "e", "f"],
        }
    )

    tf = transformation_function.TransformationFunction(
        hopsworks_udf=winsorize("col_0"),
        featurestore_id=1,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )

    # Percentiles from 0th to 100th (101 values)
    percentiles = [float(i) for i in range(101)]
    tf.transformation_statistics = [
        FeatureDescriptiveStatistics(feature_name="col_0", percentiles=percentiles)
    ]

    engine = python_engine.Engine()
    hopsworks_engine._set_instance(engine=engine, engine_type="python")

    # Act
    result = TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG([tf]), data=df
    )

    # Assert - defaults clip at 1st and 99th percentiles (values 1 and 99)
    assert list(result.columns) == ["other", "winsorize_col_0_"]
    expected = pd.Series([1.0, 1.0, 50.0, 99.0, 99.0, math.nan])
    expected.name = "winsorize_col_0_"

    for got, want in zip(
        result["winsorize_col_0_"].tolist(), expected.tolist(), strict=False
    ):
        assert math.isnan(got) and math.isnan(want) or got == want


def test_winsorize_context_override():
    # Arrange
    df = pd.DataFrame(
        {
            "col_0": [2.0, 5.0, 95.0, 96.0, math.nan],
            "other": ["a", "b", "c", "d", "e"],
        }
    )

    tf = transformation_function.TransformationFunction(
        hopsworks_udf=winsorize("col_0"),
        featurestore_id=1,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )

    # Percentiles from 0th to 100th (101 values)
    percentiles = [float(i) for i in range(101)]
    tf.transformation_statistics = [
        FeatureDescriptiveStatistics(feature_name="col_0", percentiles=percentiles)
    ]

    engine = python_engine.Engine()
    hopsworks_engine._set_instance(engine=engine, engine_type="python")

    # Act - Override percentile thresholds via context parameter
    result = TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG([tf]),
        data=df,
        transformation_context={"p_low": 5, "p_high": 95},
    )

    # Assert - clips at 5th and 95th percentiles (values 5 and 95)
    assert list(result.columns) == ["other", "winsorize_col_0_"]
    expected = pd.Series([5.0, 5.0, 95.0, 95.0, math.nan])
    expected.name = "winsorize_col_0_"

    for got, want in zip(
        result["winsorize_col_0_"].tolist(), expected.tolist(), strict=False
    ):
        assert math.isnan(got) and math.isnan(want) or got == want


def test_winsorize_runs_when_main_binds_pyspark_functions(monkeypatch):
    # Arrange
    spark_functions = pytest.importorskip("pyspark.sql.functions")
    # What `from pyspark.sql.functions import *` binds in a job's or notebook's __main__.
    main = sys.modules["__main__"]
    monkeypatch.setattr(main, "max", spark_functions.max, raising=False)
    monkeypatch.setattr(main, "min", spark_functions.min, raising=False)

    df = pd.DataFrame({"col_0": [0.0, 1.0, 50.0, 99.0, 120.0]})
    tf = transformation_function.TransformationFunction(
        hopsworks_udf=winsorize("col_0"),
        featurestore_id=1,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    tf.transformation_statistics = [
        FeatureDescriptiveStatistics(
            feature_name="col_0", percentiles=[float(i) for i in range(101)]
        )
    ]
    hopsworks_engine._set_instance(engine=python_engine.Engine(), engine_type="python")

    # Act
    result = TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG([tf]), data=df
    )

    # Assert
    assert result["winsorize_col_0_"].tolist() == [1.0, 1.0, 50.0, 99.0, 99.0]
