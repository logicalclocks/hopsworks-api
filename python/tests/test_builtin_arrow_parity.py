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
"""The built-in functions give what their Pandas versions gave, in every runtime.

A feature view that was created with the Pandas version of a function and one that is created now have to transform alike.
"""

from __future__ import annotations

import datetime
import decimal
import math
import os

import numpy as np
import pandas as pd
import pytest
from hopsworks_common.core.constants import HAS_POLARS, HAS_PYARROW


if not HAS_PYARROW:
    pytest.skip("The built-in functions need pyarrow", allow_module_level=True)

from hsfs import builtin_transformations as arrow
from hsfs import engine
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python
from hsfs.hopsworks_udf import HopsworksUdf, UDFExecutionMode
from hsfs.transformation_function import TransformationFunction, TransformationType

from tests import pandas_builtin_transformations as reference


if HAS_POLARS:
    import polars as pl

NUMERIC = [
    "min_max_scaler",
    "standard_scaler",
    "robust_scaler",
    "log_transform",
    "equal_width_binner",
    "equal_frequency_binner",
    "quantile_binner",
    "quantile_transformer",
    "rank_normalizer",
    "winsorize",
    "impute_mean",
    "impute_median",
    "impute_constant",
]
CATEGORICAL = [
    "label_encoder",
    "one_hot_encoder",
    "top_k_categorical_binner",
    "impute_mode",
    "impute_category",
]
CONTEXTS = {
    "equal_width_binner": [None, {"n_bins": 3}, {"n_bins": "bad"}],
    "winsorize": [None, {"p_low": 10, "p_high": 90}, {"p_low": 90, "p_high": 10}],
    "impute_constant": [None, {"value": -1}, {"value": "bad"}],
    "impute_category": [None, {"value": "gone"}],
    "top_k_categorical_binner": [None, {"top_n": 1, "other_label": "Rare"}],
}

TRAINING = np.linspace(-5.0, 20.0, 400)
PERCENTILES = np.percentile(TRAINING, range(1, 101)).tolist()
NUMERIC_STATISTICS = {
    "training": {
        "min": -5.0,
        "max": 20.0,
        "mean": 7.5,
        "stddev": 7.2,
        "percentiles": PERCENTILES,
    },
    "constant": {
        "min": 3.0,
        "max": 3.0,
        "mean": 3.0,
        "stddev": 0.0,
        "percentiles": [3.0] * 100,
    },
    # Half of the training values are the same, so two quartiles are equal.
    "duplicates": {
        "min": 0.0,
        "max": 9.0,
        "mean": 2.0,
        "stddev": 1.0,
        "percentiles": [0.0] * 60 + [float(i) for i in range(40)],
    },
    "no values": {
        "min": math.nan,
        "max": math.nan,
        "mean": math.nan,
        "stddev": math.nan,
        "percentiles": [],
    },
}
NUMBERS = {
    # The edges of the bins and the bounds are among the values.
    "float": pd.Series(
        [-9.0, -5.0, 0.0, 1.25, PERCENTILES[24], PERCENTILES[49], 3.0, 20.0, 1e9, None]
    ),
    "infinite": pd.Series([math.inf, -math.inf, 1.0, math.nan]),
    "int": pd.Series([-7, 0, 3, 8, 100]),
    "nullable int": pd.Series([-7, None, 3], dtype="Int64"),
    "float32": pd.Series([0.5, 3.25, None], dtype="float32"),
    "all missing": pd.Series([None, None], dtype="float64"),
}
CATEGORIES = {
    "string": (["b", "a", "zz", None, "c"], ["c", "a", "b"]),
    "string, missing in training": (["b", None, "a"], ["b", None, "a", math.nan]),
    "one category": (["b", "x", None], ["b"]),
}


def statistics_of(**kwargs):
    unique = kwargs.pop("unique_values", None)
    if unique is not None:
        counts = [{"value": v, "count": 10 - i} for i, v in enumerate(unique)]
        kwargs["extended_statistics"] = {
            "unique_values": unique,
            "histogram": [c for c in counts if not pd.isna(c["value"])],
        }
    return FeatureDescriptiveStatistics(feature_name="x", **kwargs)


def graph_of(module, name, statistics, context):
    tf = TransformationFunction(
        1,
        hopsworks_udf=getattr(module, name)("x"),
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    if isinstance(statistics, dict):
        # Without the JSON of FeatureDescriptiveStatistics, which has no dates.
        tf.transformation_statistics = statistics
    elif tf.hopsworks_udf.statistics_required:
        tf.transformation_statistics = [statistics]
    if context is not None:
        tf.transformation_context = context
    return TransformationExecutionDAG([tf], feature_types=None)


def plain(value):
    if not isinstance(value, (list, dict)) and pd.isna(value):
        return None
    return value.item() if isinstance(value, np.generic) else value


def assert_same(actual, expected, tolerance=1e-12):
    assert len(actual) == len(expected)
    for row, (got, want) in enumerate(zip(actual, expected, strict=True)):
        assert list(got) == list(want)
        for name in want:
            a, b = plain(got[name]), plain(want[name])
            if isinstance(a, float) and isinstance(b, (int, float)):
                same = a == b or math.isclose(
                    a, b, rel_tol=tolerance, abs_tol=tolerance
                )
            else:
                same = a == b and (a is None) == (b is None)
            assert same, f"row {row}, {name}: {a!r} is not {b!r}"


def transform(graph, data, context, **kwargs):
    return TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=graph, data=data, transformation_context=context, **kwargs
    )


@pytest.fixture
def python_engine():
    engine._set_instance(engine=python.Engine(), engine_type="python")


def cases():
    for name in NUMERIC:
        for statistics_name, values in NUMERIC_STATISTICS.items():
            for series_name, series in NUMBERS.items():
                for context in CONTEXTS.get(name, [None]):
                    yield pytest.param(
                        name,
                        statistics_of(**values),
                        series,
                        context,
                        id=f"{name}-{statistics_name}-{series_name}-{context}",
                    )
    for name in CATEGORICAL:
        for series_name, (data, unique) in CATEGORIES.items():
            for context in CONTEXTS.get(name, [None]):
                yield pytest.param(
                    name,
                    statistics_of(unique_values=unique),
                    pd.Series(data, dtype="object"),
                    context,
                    id=f"{name}-{series_name}-{context}",
                )


def test_every_builtin_is_covered_and_is_an_arrow_udf():
    builtins = {
        name: value
        for name, value in vars(arrow).items()
        if isinstance(value, HopsworksUdf)
    }

    assert set(builtins) == {*NUMERIC, *CATEGORICAL}
    for name, function in builtins.items():
        assert function.execution_mode == UDFExecutionMode.ARROW, name
        before = getattr(reference, name)
        assert function.return_types == before.return_types, name
        assert function.dropped_features == before.dropped_features, name


@pytest.mark.parametrize(("name", "statistics", "series", "context"), cases())
def test_python_engine_and_online(python_engine, name, statistics, series, context):
    frame = pd.DataFrame({"x": series.set_axis(range(5, 5 + len(series)))})
    rows = [{"x": plain(value)} for value in series]
    # The Pandas scalers computed a float32 column in single precision, unlike the same feature online.
    tolerance = 1e-6 if series.dtype == "float32" else 1e-12
    before = graph_of(reference, name, statistics, context)
    now = graph_of(arrow, name, statistics, context)

    expected = transform(before, frame, context)
    result = transform(now, frame, context)

    assert result.index.tolist() == frame.index.tolist()
    expected = expected.to_dict("records")
    assert_same(result.to_dict("records"), expected, tolerance)
    if HAS_POLARS:
        assert_same(
            transform(now, pl.from_pandas(frame), context).to_dicts(),
            expected,
            tolerance,
        )
    assert_same(transform(now, rows, context, online=True), expected, tolerance)
    assert_same(
        [transform(now, row, context, online=True) for row in rows], expected, tolerance
    )


OTHER_TYPES = [
    ([3, 1, 2, 9], [1, 2, 3]),
    ([3.0, 1.5, None, 9.0], [1.5, 3.0, None]),
    ([True, False, True], [True, False]),
    ([-0.0, 0.0, 1.0], [0.0, 1.0]),
    ([0.0, 1.0], [-0.0, 1.0]),
    ([1, 2], [1.0, 2.0]),
    # Text matches text only.
    ([1, 2], ["1", "a"]),
    ([1, 2], ["1", "2"]),
    ([True, False], ["true", "false"]),
    (["1", "b"], [1.5, 2.5]),
    (["1", "2"], [1, 2]),
    # Booleans and numbers: label_encoder and the binner match by Python equality, one_hot_encoder as pd.get_dummies of one value.
    ([False, True], [2, 3]),
    ([False, True], [0, 1]),
    ([False, True], [1, 2]),
    ([False, True, None], [0, 1]),
    ([0, 1], [False, True]),
    ([0, 1, 2], [True, False]),
    ([1, 0], [True]),
    ([1, 2], [False, True, None]),
    ([False, True], [0]),
]
# A date never equals a time stamp, at noon or at midnight.
TEMPORAL_TYPES = [
    (
        [datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)],
        [datetime.datetime(2026, 1, 1, 12)],
    ),
    ([datetime.date(2026, 1, 1)], [datetime.datetime(2026, 1, 1)]),
    ([datetime.datetime(2026, 1, 1), None], [datetime.date(2026, 1, 1)]),
    (
        [datetime.date(2026, 1, 1), datetime.date(2026, 1, 3)],
        [datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)],
    ),
]


@pytest.mark.parametrize("name", ["label_encoder", "one_hot_encoder"])
@pytest.mark.parametrize(("data", "unique"), OTHER_TYPES)
def test_encoders_of_other_types(python_engine, name, data, unique):
    """Each row as the former Pandas version encoded it alone, as it did online: pd.get_dummies of a batch matches numbers to booleans depending on the other rows."""
    frame = pd.DataFrame({"x": data})
    statistics = statistics_of(unique_values=unique)
    reference_graph = graph_of(reference, name, statistics, None)

    assert_same(
        transform(graph_of(arrow, name, statistics, None), frame, None).to_dict(
            "records"
        ),
        [
            transform(reference_graph, frame.iloc[[row]], None).to_dict("records")[0]
            for row in range(len(frame))
        ],
    )


@pytest.mark.parametrize("name", ["label_encoder", "one_hot_encoder"])
@pytest.mark.parametrize(("data", "unique"), TEMPORAL_TYPES)
def test_encoders_of_dates_and_time_stamps(python_engine, name, data, unique):
    """Statistics computed in memory can hold dates and time stamps, where those read from the backend hold text."""
    frame = pd.DataFrame({"x": data})
    statistics = {"feature": {"extended_statistics": {"unique_values": unique}}}

    assert_same(
        transform(graph_of(arrow, name, statistics, None), frame, None).to_dict(
            "records"
        ),
        transform(graph_of(reference, name, statistics, None), frame, None).to_dict(
            "records"
        ),
    )


@pytest.mark.parametrize(("data", "unique"), OTHER_TYPES)
def test_binner_of_other_types(python_engine, data, unique):
    """The same values are kept, though as text."""
    frame = pd.DataFrame({"x": data})
    statistics = statistics_of(unique_values=unique)

    binned, expected = (
        [
            isinstance(value, str) and value == "Other"
            for value in transform(
                graph_of(module, "top_k_categorical_binner", statistics, None),
                frame,
                None,
            ).iloc[:, 0]
        ]
        for module in (arrow, reference)
    )

    assert binned == expected


def test_categorical_dtype_and_decimals(python_engine):
    frame = pd.DataFrame({"x": pd.Categorical(["b", "a", None])})
    statistics = statistics_of(unique_values=["a", "b"])
    encoded = transform(graph_of(arrow, "label_encoder", statistics, None), frame, None)
    assert [plain(v) for v in encoded.iloc[:, 0]] == [1, 0, None]

    frame = pd.DataFrame({"x": [decimal.Decimal("1.5"), None]})
    statistics = statistics_of(**NUMERIC_STATISTICS["training"])
    for name in NUMERIC:
        result = transform(graph_of(arrow, name, statistics, None), frame, None)
        same = transform(
            graph_of(arrow, name, statistics, None),
            pd.DataFrame({"x": [1.5, None]}),
            None,
        )
        assert_same(result.to_dict("records"), same.to_dict("records"))


@pytest.mark.parametrize(
    ("name", "data", "unique", "expected"),
    [
        ("impute_mode", [5, None, 7], [7, 5], ["5", "7", "7"]),
        ("impute_mode", [True, None], [True, False], ["true", "true"]),
        ("impute_category", [5, None], [5], ["5", "__MISSING__"]),
        ("top_k_categorical_binner", [5, 6, None], [5], ["5", "Other", None]),
        (
            "impute_category",
            [datetime.date(2026, 1, 2), None],
            [],
            ["2026-01-02", "__MISSING__"],
        ),
    ],
)
def test_string_functions_return_strings(python_engine, name, data, unique, expected):
    """The Pandas versions declared a string and returned the values of the feature as they were."""
    frame = pd.DataFrame(
        {"x": pd.Series(data, dtype="Int64" if 5 in data else "object")}
    )
    graph = graph_of(arrow, name, statistics_of(unique_values=unique), None)

    result = transform(graph, frame, None)

    assert [plain(value) for value in result.iloc[:, 0]] == expected


@pytest.mark.skipif(
    os.name == "nt"
    or tuple(int(part) for part in pd.__version__.split(".")[:2]) < (2, 2),
    reason="Skip on unsupported Spark runtime: Windows, or pandas < 2.2 for PySpark 4.1.",
)
def test_spark(mocker):
    from hsfs.engine import spark as spark_engine

    mocker.patch("hopsworks_common.client._get_instance")
    instance = spark_engine.Engine()
    engine._set_instance(engine=instance, engine_type="spark")
    try:
        numbers = instance._spark_session.createDataFrame(
            [(v,) for v in [-9.0, 0.0, 1.25, 20.0, math.nan, None, math.inf]],
            "x double",
        )
        strings = instance._spark_session.createDataFrame(
            [("b",), ("zz",), (None,), ("a",)], "x string"
        )
        for name in [*NUMERIC, *CATEGORICAL]:
            if name in NUMERIC:
                frame = numbers
                statistics = statistics_of(**NUMERIC_STATISTICS["training"])
            else:
                frame = strings
                statistics = statistics_of(unique_values=["b", "a"])
            before, now = (
                transform(graph_of(module, name, statistics, None), frame, None)
                for module in (reference, arrow)
            )
            assert now.schema == before.schema, name
            rows = [row.asDict() for row in now.collect()]
            assert_same(rows, [row.asDict() for row in before.collect()])
            # Spark distinguishes NaN from null, and stores null.
            assert not any(
                isinstance(v, float) and math.isnan(v)
                for row in rows
                for v in row.values()
            ), name
    finally:
        engine._set_instance(engine=python.Engine(), engine_type="python")
