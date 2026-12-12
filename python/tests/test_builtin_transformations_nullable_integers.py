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

from __future__ import annotations

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from hopsworks_common import constants
from hsfs import builtin_transformations, feature, transformation_function
from hsfs import engine as hopsworks_engine
from hsfs.constructor.fs_query import FsQuery
from hsfs.core import arrow_flight_client
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import _pandas_integers
from hsfs.engine import python as python_engine
from hsfs.transformation_function import TransformationType


# Above 2^53 a float64 no longer holds every integer: 2^53 + 3 reads back as 2^53 + 4.
BIG = 2**53 + 3
BIGGER = 2**53 + 5

SMALL_VALUES = [1, 2, None, 4, 2, 7]
BIG_VALUES = [BIG, None, BIGGER, BIG]

# The context each built-in runs with; a built-in without an entry takes none.
BUILTINS = {
    "min_max_scaler": None,
    "standard_scaler": None,
    "robust_scaler": None,
    "label_encoder": None,
    "one_hot_encoder": None,
    "log_transform": None,
    "equal_width_binner": {"n_bins": 3},
    "equal_frequency_binner": None,
    "quantile_binner": None,
    "quantile_transformer": None,
    "rank_normalizer": None,
    "winsorize": {"p_low": 10, "p_high": 90},
    "top_k_categorical_binner": {"top_n": 2},
    "impute_mean": None,
    "impute_median": None,
    "impute_constant": {"value": -1.0},
    "impute_mode": None,
    "impute_category": {"value": "none"},
}


def _statistics(values: list) -> FeatureDescriptiveStatistics:
    present = [value for value in values if value is not None]
    numbers = np.array(present, dtype="float64")
    counts = pd.Series(present, dtype=object).value_counts()
    return FeatureDescriptiveStatistics(
        feature_name="col",
        min=min(present),
        max=max(present),
        mean=float(numbers.mean()),
        stddev=float(numbers.std()),
        percentiles=[float(p) for p in np.percentile(numbers, np.arange(1, 101))],
        extended_statistics={
            "unique_values": sorted(set(present)),
            "histogram": [
                {"value": value, "count": int(count)} for value, count in counts.items()
            ],
        },
    )


def _apply(
    name: str,
    column,
    statistics: FeatureDescriptiveStatistics,
    context: dict | None = None,
) -> pd.DataFrame:
    tf = transformation_function.TransformationFunction(
        hopsworks_udf=getattr(builtin_transformations, name)("col"),
        featurestore_id=1,
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    tf.transformation_statistics = [statistics]
    hopsworks_engine._set_instance(engine=python_engine.Engine(), engine_type="python")
    return TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG([tf]),
        data=pd.DataFrame({"col": column, "row": range(len(column))}),
        transformation_context=context,
    )


def _values(column: pd.Series) -> list:
    return [None if pd.isna(value) else value for value in column]


def _types(column: pd.Series) -> list:
    return [type(value) for value in column]


@pytest.mark.parametrize("name", BUILTINS)
def test_int64_gives_what_float64_gives(name):
    statistics = _statistics(SMALL_VALUES)

    as_float = _apply(
        name, pd.Series(SMALL_VALUES, dtype="float64"), statistics, BUILTINS[name]
    )
    as_integer = _apply(
        name, pd.array(SMALL_VALUES, dtype="Int64"), statistics, BUILTINS[name]
    )

    assert list(as_integer.columns) == list(as_float.columns)
    assert len(as_float.columns) > 1
    # Lists and not frames: the dtype may differ (Float64 for float64 from an Int64 input, and an
    # integer for the same float in an object column), and a null is NaN in one and NA in the other.
    for column in as_float.columns:
        assert _values(as_integer[column]) == _values(as_float[column]), column


@pytest.mark.parametrize("name", BUILTINS)
def test_int64_above_2_53_runs(name):
    result = _apply(
        name,
        pd.array(BIG_VALUES, dtype="Int64"),
        _statistics(BIG_VALUES),
        BUILTINS[name],
    )

    assert len(result) == len(BIG_VALUES)
    assert result["row"].tolist() == [0, 1, 2, 3]
    assert len(result.columns) > 1


class TestImputeMode:
    def test_int64_null_becomes_the_mode_and_no_value_is_rounded(self):
        result = _apply(
            "impute_mode", pd.array(BIG_VALUES, dtype="Int64"), _statistics(BIG_VALUES)
        )["impute_mode_col_"]

        # The mode is the string of the histogram value; a value that was not null keeps its own type.
        assert result.tolist() == [BIG, "9007199254740995", BIGGER, BIG]
        assert _types(result) == [int, str, int, int]

    def test_float64_is_unchanged(self):
        values = [1.0, None, 4.0, 4.0]

        result = _apply(
            "impute_mode", pd.Series(values, dtype="float64"), _statistics(values)
        )["impute_mode_col_"]

        assert result.tolist() == [1.0, "4.0", 4.0, 4.0]
        assert _types(result) == [float, str, float, float]

    def test_string_is_unchanged(self):
        values = ["dog", None, "cat", "cat"]
        statistics = FeatureDescriptiveStatistics(
            feature_name="col",
            extended_statistics={
                "histogram": [
                    {"value": "cat", "count": 2},
                    {"value": "dog", "count": 1},
                ]
            },
        )

        result = _apply("impute_mode", values, statistics)["impute_mode_col_"]

        assert result.tolist() == ["dog", "cat", "cat", "cat"]


class TestImputeCategory:
    STATISTICS = FeatureDescriptiveStatistics(feature_name="col")
    MISSING = constants.TRANSFORMATIONS.MISSING

    def test_int64_null_becomes_the_sentinel_and_no_value_is_rounded(self):
        result = _apply(
            "impute_category", pd.array(BIG_VALUES, dtype="Int64"), self.STATISTICS
        )["impute_category_col_"]

        assert result.tolist() == [BIG, self.MISSING, BIGGER, BIG]
        assert _types(result) == [int, str, int, int]

    def test_float64_is_unchanged(self):
        result = _apply(
            "impute_category",
            pd.Series([1.0, None, 4.0], dtype="float64"),
            self.STATISTICS,
        )["impute_category_col_"]

        assert result.tolist() == [1.0, self.MISSING, 4.0]
        assert _types(result) == [float, str, float]

    def test_string_is_unchanged(self):
        result = _apply("impute_category", ["dog", None, "cat"], self.STATISTICS)[
            "impute_category_col_"
        ]

        assert result.tolist() == ["dog", self.MISSING, "cat"]

    def test_the_sentinel_comes_from_the_context(self):
        result = _apply(
            "impute_category",
            pd.array(BIG_VALUES, dtype="Int64"),
            self.STATISTICS,
            {"value": "none"},
        )["impute_category_col_"]

        assert result.tolist() == [BIG, "none", BIGGER, BIG]


class TestPandasTypesRead:
    SCHEMA = [feature.Feature("big", "bigint"), feature.Feature("small", "bigint")]

    def _table(self):
        return pa.table(
            {
                "big": pa.array([BIG, None, BIGGER], pa.int64()),
                "small": pa.array([1, None, 3], pa.int64()),
            }
        )

    def test_a_bigint_with_a_null_is_exact_after_the_cast(self, mocker):
        client = arrow_flight_client.ArrowFlightClient.__new__(
            arrow_flight_client.ArrowFlightClient
        )
        client._timeout = 1
        client._health_check_timeout = 1
        client._server_version = None
        client._connection = mocker.MagicMock()
        client._connection.do_get.return_value.read_all.return_value = self._table()
        mocker.patch.object(arrow_flight_client, "_arrow_flight_instance", client)
        query = FsQuery(
            query="",
            on_demand_feature_groups=None,
            hudi_cached_feature_groups=None,
            hqs_payload="{}",
        )

        frame = python_engine.Engine()._sql_offline(query, "default", self.SCHEMA)

        assert str(frame["big"].dtype) == "Int64"
        assert _values(frame["big"]) == [BIG, None, BIGGER]
        assert _types(frame["big"].dropna().astype(object)) == [int, int]
        # A column float64 holds exactly is still converted by Arrow and then cast, as before.
        before = python_engine.Engine._cast_columns(
            self._table().to_pandas(), self.SCHEMA
        )
        assert str(before["small"].dtype) == "Int64"
        assert _values(before["small"]) == [1, None, 3]
        pd.testing.assert_series_equal(frame["small"], before["small"])
        # The same cast on the plain conversion rounds the large column.
        assert _values(before["big"]) != [BIG, None, BIGGER]

    def test_the_cast_keeps_the_exact_column(self):
        frame = python_engine.Engine._cast_columns(
            _pandas_integers._table_to_pandas(self._table()), self.SCHEMA
        )

        assert str(frame["big"].dtype) == "Int64"
        assert _values(frame["big"]) == [BIG, None, BIGGER]
        assert _values(frame["small"]) == [1, None, 3]


def _histogram(*counts: tuple) -> FeatureDescriptiveStatistics:
    return FeatureDescriptiveStatistics(
        feature_name="col",
        extended_statistics={
            "histogram": [{"value": value, "count": count} for value, count in counts]
        },
    )


class TestMatchingAbove2To53:
    """The built-ins that look a value up in the statistics, on integers float64 rounds."""

    def _apply(self, name, context=None):
        return _apply(
            name,
            pd.array(BIG_VALUES, dtype="Int64"),
            _statistics(BIG_VALUES),
            context,
        )

    def test_top_k_categorical_binner_keeps_both_categories(self):
        result = self._apply("top_k_categorical_binner")[
            "top_k_categorical_binner_col_"
        ]

        assert _values(result) == [BIG, None, BIGGER, BIG]
        assert _types(result.dropna()) == [int, int, int]

    def test_top_k_categorical_binner_labels_the_rarer_category(self):
        result = self._apply("top_k_categorical_binner", {"top_n": 1})[
            "top_k_categorical_binner_col_"
        ]

        assert _values(result) == [BIG, None, "Other", BIG]
        assert _types(result.dropna()) == [int, str, int]

    def test_label_encoder_codes_both_values(self):
        result = self._apply("label_encoder")["label_encoder_col_"]

        assert str(result.dtype) == "Int64"
        assert _values(result) == [0, None, 1, 0]

    def test_one_hot_encoder_has_a_column_per_value(self):
        result = self._apply("one_hot_encoder")

        assert list(result.columns) == [
            "row",
            "one_hot_encoder_col_0",
            "one_hot_encoder_col_1",
        ]
        # column 0 is 2^53 + 3 and column 1 is 2^53 + 5; the null row is in neither
        assert result["one_hot_encoder_col_0"].tolist() == [True, False, False, True]
        assert result["one_hot_encoder_col_1"].tolist() == [False, False, True, False]


class TestTopKCategoricalBinnerOtherTypes:
    """What `feature.map(map_category)` returned before the column was mapped as objects."""

    FLOATS = _histogram((1.0, 5), (2.0, 3), (4.0, 1))
    STRINGS = _histogram(("cat", 5), ("dog", 3), ("bird", 1))

    def _apply(self, column, statistics, context=None):
        return _apply("top_k_categorical_binner", column, statistics, context)[
            "top_k_categorical_binner_col_"
        ]

    def test_float64_with_a_label(self):
        result = self._apply(
            pd.Series([1.0, None, 4.0, 2.0], dtype="float64"),
            self.FLOATS,
            {"top_n": 2},
        )

        assert str(result.dtype) == "object"
        assert _values(result) == [1.0, None, "Other", 2.0]
        assert _types(result.dropna()) == [float, str, float]
        assert result[1] is pd.NA

    def test_float64_all_frequent_with_a_null(self):
        result = self._apply(
            pd.Series([1.0, None, 4.0, 2.0], dtype="float64"), self.FLOATS
        )

        assert str(result.dtype) == "object"
        assert _values(result) == [1.0, None, 4.0, 2.0]
        assert _types(result.dropna()) == [float, float, float]
        assert result[1] is pd.NA

    def test_float64_all_frequent_without_a_null(self):
        result = self._apply(pd.Series([1.0, 4.0, 2.0], dtype="float64"), self.FLOATS)

        assert str(result.dtype) == "float64"
        assert result.tolist() == [1.0, 4.0, 2.0]

    def test_string_with_a_label(self):
        result = self._apply(
            pd.Series(["dog", None, "cat", "bird"]), self.STRINGS, {"top_n": 2}
        )

        assert str(result.dtype) == "object"
        assert _values(result) == ["dog", None, "cat", "Other"]
        assert result[1] is pd.NA

    def test_string_all_frequent(self):
        result = self._apply(pd.Series(["dog", None, "cat", "bird"]), self.STRINGS)

        assert str(result.dtype) == "object"
        assert _values(result) == ["dog", None, "cat", "bird"]
        assert result[1] is pd.NA
