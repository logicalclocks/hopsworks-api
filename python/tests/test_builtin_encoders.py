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
from hsfs.builtin_transformations import label_encoder, one_hot_encoder
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python as python_engine
from hsfs.transformation_function import TransformationType


def _apply(encoder, data: list, unique_values: list) -> pd.DataFrame:
    tf = transformation_function.TransformationFunction(
        hopsworks_udf=encoder("col"),
        featurestore_id=1,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    tf.transformation_statistics = [
        FeatureDescriptiveStatistics(
            feature_name="col",
            extended_statistics={"unique_values": unique_values},
        )
    ]
    hopsworks_engine._set_instance(engine=python_engine.Engine(), engine_type="python")
    return TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG([tf]),
        data=pd.DataFrame({"col": data}),
    )


def test_label_encoder_codes_follow_sorted_categories():
    result = _apply(label_encoder, ["b", "a", "c", "z"], ["c", "a", "b"])

    assert result["label_encoder_col_"].tolist() == [1, 0, 2, -1]


@pytest.mark.parametrize("missing", [None, math.nan])
def test_label_encoder_gives_missing_value_no_code(missing):
    """Statistics of a nullable feature list its missing value among the unique values.

    The missing value cannot be sorted with the categories, and missing data stays missing instead of taking a code.
    """
    result = _apply(label_encoder, ["SE", None, "DE", "FR"], ["SE", missing, "DE"])

    encoded = result["label_encoder_col_"]
    assert encoded[[0, 2, 3]].tolist() == [1, 0, -1]
    assert pd.isna(encoded[1])


def test_label_encoder_numeric_feature_with_missing_value():
    """Spark reports the nulls of a numeric column as None, which cannot be sorted with numbers either."""
    result = _apply(label_encoder, [3.0, None, 1.0], [3.0, None, 1.0])

    encoded = result["label_encoder_col_"]
    assert encoded[[0, 2]].tolist() == [1, 0]
    assert pd.isna(encoded[1])


def test_one_hot_encoder_columns_follow_sorted_categories():
    result = _apply(one_hot_encoder, ["b", "z"], ["c", "a", "b"])

    assert result.to_dict("list") == {
        "one_hot_encoder_col_0": [False, False],
        "one_hot_encoder_col_1": [True, False],
        "one_hot_encoder_col_2": [False, False],
    }


@pytest.mark.parametrize(
    "missing", [[None], [math.nan], [None, math.nan]], ids=["none", "nan", "both"]
)
def test_one_hot_encoder_keeps_missing_value_column_last(missing):
    """The missing value of a nullable feature keeps an all-False column after the categories.

    The client declares one output column per unique value in the statistics, so the missing value must keep its column.
    """
    result = _apply(one_hot_encoder, ["SE", None, "DE", "FR"], ["SE", *missing, "DE"])

    expected = {
        "one_hot_encoder_col_0": [False, False, True, False],
        "one_hot_encoder_col_1": [True, False, False, False],
    }
    for index in range(len(missing)):
        expected[f"one_hot_encoder_col_{2 + index}"] = [False, False, False, False]
    assert result.to_dict("list") == expected
