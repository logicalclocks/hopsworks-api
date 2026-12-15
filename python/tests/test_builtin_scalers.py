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

import math

import pandas as pd
import pytest
from hsfs import engine as hopsworks_engine
from hsfs import transformation_function
from hsfs.builtin_transformations import min_max_scaler, standard_scaler
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python as python_engine
from hsfs.transformation_function import TransformationType


def _transformation(scaler) -> transformation_function.TransformationFunction:
    tf = transformation_function.TransformationFunction(
        hopsworks_udf=scaler("col"),
        featurestore_id=1,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    tf.transformation_statistics = [
        FeatureDescriptiveStatistics(
            feature_name="col", min=0.0, max=4.0, mean=2.0, std_dev=2.0
        )
    ]
    return tf


def _apply_online(scaler, value) -> float:
    """Apply the scaler as a feature vector lookup does: on a single value."""
    hopsworks_udf = _transformation(scaler).hopsworks_udf
    result = TransformationFunctionEngine._apply_udf_on_dict(
        hopsworks_udf, {"col": value}, online=True, engine_type="python"
    )
    return result[hopsworks_udf.output_column_names[0]]


def _apply_offline(scaler, values: list) -> pd.Series:
    """Apply the scaler as training data does: on a column."""
    hopsworks_engine._set_instance(engine=python_engine.Engine(), engine_type="python")
    result = TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG([_transformation(scaler)]),
        data=pd.DataFrame({"col": values}),
    )
    return result.iloc[:, 0]


# Each scaler with what it makes of 1.0 under the statistics of _transformation.
_SCALERS_AND_SCALED_ONE = pytest.mark.parametrize(
    "scaler, scaled",
    [(min_max_scaler, 0.25), (standard_scaler, -0.5)],
    ids=["min_max_scaler", "standard_scaler"],
)


@_SCALERS_AND_SCALED_ONE
def test_scaler_online_keeps_a_missing_value_missing(scaler, scaled):
    assert _apply_online(scaler, 1.0) == scaled
    assert math.isnan(_apply_online(scaler, None))


@_SCALERS_AND_SCALED_ONE
def test_scaler_offline_keeps_a_missing_value_missing(scaler, scaled):
    result = _apply_offline(scaler, [1.0, None])

    assert result[0] == scaled
    assert pd.isna(result[1])
