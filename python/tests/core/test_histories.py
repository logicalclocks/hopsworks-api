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
"""Python and pandas UDFs get a collected feature in one form, whichever engine or store it came from."""

from __future__ import annotations

import datetime
import os

import pandas as pd
import pytest
from hopsworks_common.core.constants import HAS_POLARS, HAS_PYARROW


if not HAS_PYARROW:
    pytest.skip("Arrow data needs pyarrow", allow_module_level=True)

import numpy as np
import pyarrow as pa
from hsfs import engine
from hsfs.core import _histories
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python
from hsfs.hopsworks_udf import udf
from hsfs.transformation_function import TransformationFunction, TransformationType


BIG = 2**53 + 1
TYPE = "array<struct<ts:timestamp,cnt:bigint,flag:boolean>>"
HISTORY = [
    {"ts": datetime.datetime(2026, 12, 2), "cnt": BIG, "flag": True},
    {"ts": datetime.datetime(2026, 12, 1), "cnt": None, "flag": None},
]
TABLE = pa.table(
    {"c": [HISTORY, []]},
    schema=pa.schema(
        [
            (
                "c",
                pa.list_(
                    pa.struct(
                        [
                            ("ts", pa.timestamp("us")),
                            ("cnt", pa.int64()),
                            ("flag", pa.bool_()),
                        ]
                    )
                ),
            )
        ]
    ),
)
EXPECTED = [f"list {BIG} True", "empty"]


@udf(str, mode="python")
def describe(c):
    return f"{type(c).__name__} {c[0]['cnt']} {c[0]['flag']}" if c else "empty"


@udf(str, mode="pandas")
def describe_pandas(c):
    return c.apply(
        lambda v: f"{type(v).__name__} {v[0]['cnt']} {v[0]['flag']}" if v else "empty"
    )


def _run(function, data, online=False, types=None, column="c"):
    graph = TransformationExecutionDAG(
        [
            TransformationFunction(
                1,
                hopsworks_udf=function(column).alias("out"),
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ],
        feature_types=types or {"c": TYPE},
    )
    return TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=graph, data=data, online=online
    )


@pytest.fixture(autouse=True)
def python_engine():
    engine._set_instance(engine=python.Engine(), engine_type="python")


@pytest.mark.parametrize("function", [describe, describe_pandas])
class TestCollectedFeature:
    def test_pandas(self, function):
        result = _run(function, _histories._to_pandas(TABLE))

        assert result["out"].tolist() == EXPECTED

    @pytest.mark.parametrize("row", [0, 1])
    def test_pandas_with_a_list_among_the_arrays(self, function, row):
        data = pd.concat([_histories._to_pandas(TABLE)] * 2, ignore_index=True)
        data.at[row, "c"] = HISTORY
        result = _run(function, data)

        assert result["out"].tolist() == [
            EXPECTED[0] if i == row else EXPECTED[i % 2] for i in range(4)
        ]

    @pytest.mark.parametrize(
        "missing", [None, float("nan"), np.float32("nan"), pd.NaT, pd.NA]
    )
    def test_a_missing_cell_does_not_stop_the_conversion(self, function, missing):
        column = _histories._to_pandas(TABLE)["c"]
        column = pd.concat([pd.Series([missing], dtype=object), column])

        cells = _histories._hopsworks_list_histories(column).tolist()

        assert [type(cell) for cell in cells[1:]] == [list, list]

    @pytest.mark.skipif(not HAS_POLARS, reason="polars is not installed")
    def test_polars(self, function):
        import polars as pl

        result = _run(function, pl.from_arrow(TABLE))

        assert result["out"].to_list() == EXPECTED

    def test_online(self, function):
        result = _run(function, [{"c": HISTORY}, {"c": []}], online=True)

        assert [row["out"] for row in result] == EXPECTED


class TestToPandas:
    def test_keeps_the_order_and_the_index(self):
        frame = pd.DataFrame({"a": [1, 2], "z": ["x", "y"]}, index=[7, 9])
        table = pa.Table.from_pandas(frame)
        table = table.add_column(1, TABLE.schema.field("c"), TABLE["c"])

        result = _histories._to_pandas(table)

        assert list(result.columns) == ["a", "c", "z"]
        assert result.index.tolist() == [7, 9]
        pd.testing.assert_frame_equal(result[["a", "z"]], frame)
        assert [row["cnt"] for row in result["c"].iloc[0]] == [BIG, None]
        assert len(result["c"].iloc[1]) == 0

    def test_a_mapped_type_is_kept(self):
        result = _histories._to_pandas(TABLE, types_mapper=pd.ArrowDtype)

        assert result.dtypes.equals(TABLE.to_pandas(types_mapper=pd.ArrowDtype).dtypes)

    def test_without_rows(self):
        assert _histories._to_pandas(TABLE.slice(0, 0)).columns.tolist() == ["c"]


class TestHelpers:
    def test_numeric_arrays_are_left_alone(self):
        column = pd.Series([np.array([1.0, 2.0]), np.array([])])

        assert _histories._hopsworks_list_histories(column) is column

    def test_rows_become_dictionaries(self):
        Row = pytest.importorskip("pyspark.sql").Row
        rows = [Row(a=1, b=None), Row(a=2, b=[Row(c=3)]), Row(a=4, b=Row(c=5))]

        assert _histories._hopsworks_row_dicts(rows) == [
            {"a": 1, "b": None},
            {"a": 2, "b": [{"c": 3}]},
            {"a": 4, "b": {"c": 5}},
        ]
        assert _histories._hopsworks_row_dicts([1.0]) == [1.0]


@pytest.fixture(scope="module")
def spark():
    sql = pytest.importorskip("pyspark.sql")
    if os.name == "nt" or tuple(int(part) for part in pd.__version__.split(".")[:2]) < (
        2,
        2,
    ):
        pytest.skip("PySpark 4.1 needs pandas 2.2, and Spark tests skip Windows")
    session = sql.SparkSession.builder.master("local[2]").getOrCreate()
    session.conf.set("spark.sql.shuffle.partitions", "2")
    return session


@pytest.mark.parametrize("function", [describe, describe_pandas])
@pytest.mark.parametrize("partitions", [1, 2])
def test_spark(spark, function, partitions):
    # with two partitions, one batch has only the empty history
    from hsfs.engine import spark as spark_engine

    data = spark.createDataFrame(
        [(0, [(BIG, True)]), (1, [])],
        "id int, c array<struct<cnt:bigint,flag:boolean>>",
    ).repartitionByRange(partitions, "id")
    engine._set_instance(engine=spark_engine.Engine(), engine_type="spark")

    result = _run(function, data)

    rows = sorted(result.select("out").collect())
    assert sorted(row["out"] for row in rows) == sorted(EXPECTED)


def test_empty_arrays_of_numbers_on_spark(spark):
    from hsfs.engine import spark as spark_engine

    @udf(str, mode="pandas")
    def kind(c):
        return c.apply(lambda v: type(v).__name__)

    data = spark.createDataFrame([([],)], "c array<double>")
    engine._set_instance(engine=spark_engine.Engine(), engine_type="spark")

    assert _run(kind, data).first()["out"] == "ndarray"


def test_a_boolean_input_is_a_boolean_online():
    @udf(str, mode="python")
    def text(f):
        return str(f)

    data = [{"f": 1}, {"f": 0}, {"f": None}]
    result = _run(text, data, online=True, types={"f": "boolean"}, column="f")

    assert [row["out"] for row in result] == ["True", "False", "None"]
    assert [row["f"] for row in result if "f" in row] in ([], [1, 0, None])


def test_parameters_replace_a_column_where_they_are_passed():
    data = pd.DataFrame({"a": [1, 2], "b": [3, 4]})

    result = TransformationFunctionEngine._update_request_parameter_data(
        data, [{"a": 9}, {}]
    )

    assert sorted(result.columns) == ["a", "b"]
    assert result["a"].tolist() == [9, 2]
