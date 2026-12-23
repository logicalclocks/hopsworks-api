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

import copy
import copyreg
import datetime
import decimal
import errno
import math
import os
import pickle
import time
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
import tzlocal
from hopsworks_common.core.constants import HAS_POLARS, HAS_PYARROW


if not HAS_PYARROW:
    pytest.skip("Arrow UDFs need pyarrow", allow_module_level=True)

import pyarrow as pa
import pyarrow.compute as pc
from hopsworks_common.client.exceptions import (
    FeatureStoreException,
    TransformationFunctionException,
)
from hsfs import engine, hopsworks_udf
from hsfs.core import arrow_udf
from hsfs.core.feature_view_engine import FeatureViewEngine
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python
from hsfs.hopsworks_udf import HopsworksUdf, UDFExecutionMode, udf
from hsfs.transformation_function import TransformationFunction, TransformationType
from hsfs.transformation_statistics import TransformationStatistics


if HAS_POLARS:
    import polars as pl

needs_polars = pytest.mark.skipif(not HAS_POLARS, reason="Polars is not installed.")


@pytest.fixture(autouse=True)
def calls(monkeypatch):
    """`CALLS` in a function below: its globals are those of `__main__`, not of this module."""
    import __main__

    recorded = []
    monkeypatch.setattr(__main__, "CALLS", recorded, raising=False)
    return recorded


# region The same functions in each mode


@udf(float, mode="pandas")
def ratio_pd(amount, balance):
    return amount / (balance + 1.0)


@udf(float, mode="arrow")
def ratio_pa(amount, balance):
    return pc.divide(amount, pc.add(balance, 1.0))


@udf([float, str, int], drop=["amount"], mode="pandas")
def many_pd(amount, balance):
    return pd.DataFrame(
        {
            "a": amount / (balance + 1.0),
            "b": (amount > 100.0).map({True: "high", False: "low"}),
            "c": balance.astype("int64") * 2,
        }
    )


@udf([float, str, int], drop=["amount"], mode="arrow")
def many_pa(amount, balance):
    return (
        pc.divide(amount, pc.add(balance, 1.0)),
        pc.if_else(pc.fill_null(pc.greater(amount, 100.0), False), "high", "low"),
        pc.multiply(pc.cast(balance, pa.int64()), 2),
    )


scaler_statistics = TransformationStatistics("amount")


@udf(float, mode="pandas")
def scale_pd(amount, statistics=scaler_statistics, context=None):
    return (amount - statistics.amount.mean) * context["factor"]


@udf(float, mode="arrow")
def scale_pa(amount, statistics=scaler_statistics, context=None):
    return pc.multiply(pc.subtract(amount, statistics.amount.mean), context["factor"])


# endregion


def model_dependent(*udfs):
    return [
        TransformationFunction(
            1, hopsworks_udf=u, transformation_type=TransformationType.MODEL_DEPENDENT
        )
        for u in udfs
    ]


def apply(udfs, data, feature_types=None, **kwargs):
    return TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG(
            model_dependent(*udfs), feature_types=feature_types
        ),
        data=data,
        **kwargs,
    )


@pytest.fixture
def python_engine():
    instance = python.Engine()
    engine._set_instance(engine=instance, engine_type="python")
    return instance


def reload_time_zone():
    # Windows has no tzset; tzlocal, which the wrappers use, reads TZ there too.
    if hasattr(time, "tzset"):
        time.tzset()
    # tzlocal caches the zone, and would keep it for the tests that follow.
    tzlocal.reload_localzone()


@pytest.fixture
def new_york(monkeypatch):
    with monkeypatch.context() as patch:
        patch.setenv("TZ", "America/New_York")
        reload_time_zone()
        yield "America/New_York"
    reload_time_zone()


@pytest.mark.usefixtures("python_engine")
class TestResult:
    """What an Arrow UDF may return, called as a unit test of the function would."""

    def test_single_output(self):
        result = ratio_pa.executor().execute(
            pa.array([10.0, None]), pa.array([1.0, 2.0])
        )

        assert result.equals(pa.array([5.0, None]))

    def test_several_outputs_are_named(self):
        result = (
            many_pa("amount", "balance")
            .alias("r", "b", "c")
            .executor()
            .execute(pa.array([10.0]), pa.array([1.0]))
        )

        assert {k: v.to_pylist() for k, v in result.items()} == {
            "r": [5.0],
            "b": ["low"],
            "c": [2],
        }

    def test_list_and_struct_outputs(self):
        @udf([int, str], mode="arrow")
        def as_list(x):
            return [x, pc.cast(x, pa.string())]

        @udf([int, str], mode="arrow")
        def as_struct(x):
            return pa.StructArray.from_arrays(
                [x, pa.array(["a", "b"])], names=["p", "q"], mask=pc.equal(x, 2)
            )

        values = pa.array([1, 2])

        assert list(as_list.executor().execute(values).values()) == [
            pa.array([1, 2]),
            pa.array(["1", "2"]),
        ]
        # The fields of a null struct are null.
        assert list(as_struct.executor().execute(values).values()) == [
            pa.array([1, None]),
            pa.array(["a", None]),
        ]

    def test_chunked_and_dictionary_results(self):
        @udf(str, mode="arrow")
        def chunked(x):
            return pa.chunked_array([x.dictionary_encode()])

        result = chunked.executor().execute(pa.array(["a", "b", "a"]))

        assert result.equals(pa.array(["a", "b", "a"]))

    def test_nan_and_null_are_both_missing(self, calls):
        @udf(float, mode="arrow")
        def log_of(x):
            CALLS.append(x.null_count)  # noqa: F821
            return pc.ln(x)

        result = log_of.executor().execute(pa.array([1.0, float("nan"), None, -1.0]))

        assert calls == [2]
        # ln(-1) is NaN, which is stored as missing.
        assert result.to_pylist() == [0.0, None, None, None]

    def test_result_is_cast_to_the_declared_type(self):
        @udf(float, mode="arrow")
        def count(x):
            return pa.array(range(len(x)), type=pa.int32())

        assert count.executor().execute(pa.array([5, 6])).type == pa.float64()

    @pytest.mark.parametrize(
        ("return_type", "body", "message"),
        [
            (int, lambda x: pa.array([1.5] * len(x)), "does not fit the declared type"),
            (int, lambda x: pa.array(["a"] * len(x)), "does not fit the declared type"),
            (int, lambda x: pa.array([1]), "returned 1 values"),
            (int, lambda x: 3, "must return a pyarrow.Array for output"),
            (int, lambda x: pd.Series([1, 2]), "not Series"),
            ([int, int], lambda x: x, "declares 2 outputs and must return a tuple"),
            ([int, int], lambda x: (x,), "declares 2 outputs but returned 1"),
        ],
    )
    def test_wrong_results_name_the_function(
        self, monkeypatch, return_type, body, message
    ):
        import __main__

        monkeypatch.setattr(__main__, "BODY", body, raising=False)

        @udf(return_type, mode="arrow")
        def broken(x):
            return BODY(x)  # noqa: F821

        with pytest.raises(TransformationFunctionException, match=message) as e:
            broken.executor().execute(pa.array([1, 2]))
        assert "'broken'" in str(e.value)
        assert e.value.transformation_function_name == "broken"

    def test_result_is_of_the_kind_of_the_inputs(self):
        many = many_pa("amount", "balance").alias("a", "b", "c")
        index = [4, 2]

        series = ratio_pa.executor().execute(
            pd.Series([10.0, None], index=index), pd.Series([1.0, 2.0], index=index)
        )
        frame = many.executor().execute(
            pd.Series([10.0, 200.0], index=index), pd.Series([1.0, 1.0], index=index)
        )

        assert series.index.tolist() == frame.index.tolist() == index
        assert series[4] == 5.0
        assert pd.isna(series[2])
        assert frame.to_dict("list") == {
            "a": [5.0, 100.0],
            "b": ["low", "high"],
            "c": [2, 2],
        }
        assert ratio_pa.executor(online=True).execute(10.0, 1.0) == 5.0
        assert math.isnan(ratio_pa.executor(online=True).execute(None, 1.0))
        assert many.executor(online=True).execute(10.0, 1.0) == (5.0, "low", 2)

    @needs_polars
    def test_polars_series(self):
        many = many_pa("amount", "balance").alias("a", "b", "c")
        amount, balance = pl.Series([10.0]), pl.Series([1.0])

        assert ratio_pa.executor().execute(amount, balance).to_list() == [5.0]
        assert many.executor().execute(amount, balance).to_dicts() == [
            {"a": 5.0, "b": "low", "c": 2}
        ]

    def test_time_is_rejected(self):
        with pytest.raises(FeatureStoreException, match="datetime.time"):

            @udf([int, datetime.time], mode="arrow")
            def at(x):
                return x, x

    def test_missing_pyarrow_fails_when_run_and_not_when_defined(self, monkeypatch):
        monkeypatch.setattr(hopsworks_udf, "HAS_PYARROW", False)

        @udf(int, mode="arrow")
        def same(x):
            return x

        with pytest.raises(ModuleNotFoundError, match="[Pp]y[Aa]rrow"):
            same.executor()

    @pytest.mark.parametrize("mode", ["python", "pandas", "arrow"])
    def test_function_named_like_the_arguments_of_the_wrapper(self, mode):
        def args(x):
            return x

        def _udf_args(x):
            return x

        value, as_list = {
            "python": (1, lambda result: [result]),
            "pandas": (pd.Series([1]), lambda result: result.tolist()),
            "arrow": (pa.array([1]), lambda result: result.to_pylist()),
        }[mode]
        for function in (args, _udf_args):
            result = udf(int, mode=mode)(function).executor().execute(value)
            assert as_list(result) == [1]

    def test_statistics_and_context(self):
        result = scale_pa.executor(
            statistics={"amount": {"mean": 10.0}}, context={"factor": 2}
        ).execute(pa.array([10.0, 11.0]))

        assert result.to_pylist() == [0.0, 2.0]


class TestTimestamps:
    """An Arrow UDF gives the instants that the Pandas UDF of the same logic gives."""

    NAIVE = datetime.datetime(2026, 7, 1, 12, 0)
    AWARE = NAIVE.replace(tzinfo=datetime.timezone(datetime.timedelta(hours=5)))

    @staticmethod
    def udfs(value):
        import __main__

        __main__.TS_VALUE = value

        @udf(datetime.datetime, mode="pandas")
        def ts_pd(x):
            return pd.Series([TS_VALUE] * len(x))  # noqa: F821

        @udf(datetime.datetime, mode="arrow")
        def ts_pa(x):
            return pa.array([TS_VALUE] * len(x))  # noqa: F821

        @udf(datetime.datetime, mode="python")
        def ts_py(x):
            return TS_VALUE  # noqa: F821

        return ts_pd, ts_pa, ts_py

    @pytest.mark.parametrize("value", [NAIVE, AWARE])
    def test_dataframe_and_online(self, python_engine, new_york, value):
        ts_pd, ts_pa, ts_py = self.udfs(value)
        frame = pd.DataFrame({"x": [1, 2]})

        pandas_result = apply([ts_pd("x")], frame)["ts_pd_x_"]
        arrow_result = apply([ts_pa("x")], frame)["ts_pa_x_"]
        online_python = apply([ts_py("x")], {"x": 1}, online=True)["ts_py_x_"]
        online_arrow = apply([ts_pa("x")], {"x": 1}, online=True)["ts_pa_x_"]

        assert str(arrow_result.dtype) == str(pandas_result.dtype)
        pd.testing.assert_series_equal(arrow_result, pandas_result, check_names=False)
        assert online_arrow == online_python
        assert online_arrow.timestamp() == pandas_result[0].timestamp()

    @pytest.mark.parametrize("unit", ["us", "ns"])
    @pytest.mark.parametrize("zone", [None, "UTC", "Asia/Kolkata"])
    def test_inputs_are_utc_microseconds_without_a_zone(
        self, python_engine, calls, unit, zone
    ):
        # Online inputs have no zone, PySpark passes UTC and pandas can pass nanoseconds.
        @udf(int, mode="arrow")
        def hour(x):
            CALLS.append(str(x.type))  # noqa: F821
            return pc.hour(x)

        array = pa.array([self.NAIVE], pa.timestamp(unit))
        if zone is not None:
            array = array.cast(pa.timestamp(unit, tz="UTC")).cast(
                pa.timestamp(unit, tz=zone)
            )

        assert hour.executor().execute(array).to_pylist() == [12]
        assert calls == ["timestamp[us]"]

    def test_nested_inputs_are_utc_microseconds_without_a_zone(
        self, python_engine, calls
    ):
        @udf(int, mode="arrow")
        def kind(x):
            CALLS.append(str(x.type))  # noqa: F821
            return pa.array([1] * len(x))

        zoned = pa.timestamp("ns", tz="UTC")
        kind.executor().execute(
            pa.array(
                [{"At": [self.NAIVE], "On": {"k": self.NAIVE}}],
                pa.struct(
                    [("At", pa.list_(zoned)), ("On", pa.map_(pa.string(), zoned))]
                ),
            )
        )

        assert calls == [
            "struct<At: list<item: timestamp[us]>, On: map<string, timestamp[us]>>"
        ]

    def test_missing_and_sub_microsecond(self, new_york):
        @udf(datetime.datetime, mode="arrow")
        def same(x):
            return x

        result = same.executor().execute(
            pa.array([1_500, None], type=pa.timestamp("ns"))
        )

        assert result.type == pa.timestamp("us", tz="America/New_York")
        assert result.is_null().to_pylist() == [False, True]


class TestPythonEngine:
    FRAME = {"amount": [10.0, None, 250.0], "balance": [1.0, 2.0, 4.0]}

    def test_pandas_frame_matches_pandas_mode(self, python_engine):
        frame = pd.DataFrame(self.FRAME, index=[7, 3, 5])

        pandas_result = apply(
            [
                ratio_pd("amount", "balance"),
                many_pd("amount", "balance").alias("a", "b", "c"),
            ],
            frame,
        ).rename(columns={"ratio_pd_amount_balance_": "r"})
        arrow_result = apply(
            [
                ratio_pa("amount", "balance"),
                many_pa("amount", "balance").alias("a", "b", "c"),
            ],
            frame,
        ).rename(columns={"ratio_pa_amount_balance_": "r"})

        pd.testing.assert_frame_equal(arrow_result, pandas_result)

    @needs_polars
    def test_polars_frame_never_becomes_pandas(self, python_engine, monkeypatch):
        frame = pl.DataFrame(self.FRAME)
        monkeypatch.setattr(
            pl.DataFrame, "to_pandas", lambda *a, **k: pytest.fail("went to pandas")
        )

        result = apply([many_pa("amount", "balance").alias("a", "b", "c")], frame)

        assert isinstance(result, pl.DataFrame)
        assert result.to_dicts() == [
            {"balance": 1.0, "a": 5.0, "b": "low", "c": 2},
            {"balance": 2.0, "a": None, "b": "low", "c": 4},
            {"balance": 4.0, "a": 50.0, "b": "high", "c": 8},
        ]

    def test_large_integers_survive_missing_values(self, python_engine):
        @udf(int, mode="arrow")
        def same(x):
            return x

        @udf(int, mode="arrow")
        def same_again(y):
            return y

        frame = pd.DataFrame({"x": pd.array([2**53 + 1, None], dtype="Int64")})

        result = apply([same("x").alias("y"), same_again("y").alias("z")], frame)

        assert str(result["z"].dtype) == "Int64"
        assert result["z"][0] == 2**53 + 1
        assert result["z"].isna().tolist() == [False, True]

    def test_integers_without_missing_values_stay_int64(self, python_engine):
        @udf(int, mode="arrow")
        def same(x):
            return x

        result = apply([same("x").alias("y")], pd.DataFrame({"x": [1, 2]}))

        assert str(result["y"].dtype) == "int64"

    @pytest.mark.parametrize("n_processes", [1, 2])
    def test_missing_integer_is_an_integer_as_online(self, python_engine, n_processes):
        """A pandas read of a BIGINT with a missing value is float64."""

        @udf(float, mode="arrow")
        def half(x):
            return pc.divide(x, 2)

        types = {"x": "bigint"}

        offline = apply(
            [half("x").alias("h")],
            pd.DataFrame({"x": [3.0, np.nan]}),
            types,
            n_processes=n_processes,
        )
        online = apply(
            [half("x").alias("h")], [{"x": 3}, {"x": None}], types, online=True
        )

        assert offline["h"][0] == online[0]["h"] == 1.0
        assert pd.isna(offline["h"][1])
        assert math.isnan(online[1]["h"])

    def test_fraction_in_an_integer_column_is_not_truncated(self, python_engine):
        @udf(int, mode="arrow")
        def same(x):
            return x

        with pytest.raises(
            TransformationFunctionException, match="feature 'x' of type int64"
        ):
            apply([same("x")], pd.DataFrame({"x": [1.5]}), {"x": "bigint"})

    @needs_polars
    def test_polars_column_has_the_declared_type(self, python_engine, calls):
        @udf(int, mode="arrow")
        def record(x):
            CALLS.append(x.type)  # noqa: F821
            return x

        apply(
            [record("x").alias("y")],
            pl.DataFrame({"x": [1, None]}, schema={"x": pl.Int32}),
            {"x": "bigint"},
        )

        assert calls == [pa.int64()]

    def test_categorical_feature(self, python_engine):
        @udf(str, mode="arrow")
        def upper(x):
            return pc.utf8_upper(x)

        frame = pd.DataFrame({"x": pd.Categorical(["a", "b", "a"])})

        assert apply([upper("x").alias("y")], frame)["y"].tolist() == ["A", "B", "A"]

    def test_mixed_object_column_names_the_feature(self, python_engine):
        @udf(str, mode="arrow")
        def same(x):
            return x

        with pytest.raises(TransformationFunctionException, match="feature 'x'"):
            apply([same("x")], pd.DataFrame({"x": [1, "a"]}))

    def test_chain_of_the_three_modes(self, python_engine):
        @udf(float, mode="python")
        def half(r):
            return r / 2

        @udf(float, mode="pandas")
        def plus_one(h):
            return h + 1

        chain = [
            ratio_pa("amount", "balance").alias("r"),
            half("r").alias("h"),
            plus_one("h").alias("p"),
            ratio_pa("p", "balance").alias("last"),
        ]
        rows = [{"amount": 10.0, "balance": 1.0}, {"amount": 30.0, "balance": 4.0}]

        frame_result = apply(chain, pd.DataFrame(rows))
        online_result = apply(chain, rows, online=True)

        assert frame_result["last"].tolist() == [1.75, 0.8]
        assert [row["last"] for row in online_result] == [1.75, 0.8]


class TestOnline:
    def test_matches_pandas_mode(self, python_engine):
        rows = [
            {"amount": 10.0, "balance": 1.0},
            {"amount": None, "balance": 2.0},
            {"amount": 250.0, "balance": 4.0},
        ]
        names = ["a", "b", "c"]

        for row in rows:
            row = {
                **row,
                "amount": float("nan") if row["amount"] is None else row["amount"],
            }
            pandas_result = apply(
                [many_pd("amount", "balance").alias(*names)], row, online=True
            )
            arrow_result = apply(
                [many_pa("amount", "balance").alias(*names)], row, online=True
            )
            assert arrow_result["b"] == pandas_result["b"]
            assert arrow_result["c"] == pandas_result["c"]
            assert math.isclose(arrow_result["a"], pandas_result["a"]) or (
                math.isnan(arrow_result["a"]) and math.isnan(pandas_result["a"])
            )

    def test_one_call_for_a_list_of_rows(self, python_engine, calls):
        @udf(int, mode="arrow")
        def same(x):
            CALLS.append(len(x))  # noqa: F821
            return x

        result = apply(
            [same("x").alias("y")], [{"x": i} for i in range(5)], online=True
        )

        assert calls == [5]
        assert [row["y"] for row in result] == [0, 1, 2, 3, 4]

    def test_no_rows(self, python_engine):
        @udf(int, mode="arrow")
        def same(x):
            return x

        (tf,) = model_dependent(same("x"))
        assert (
            TransformationFunctionEngine._execute_udf(
                tf.hopsworks_udf, [], online=True, engine_type="python"
            )
            == []
        )

    def test_missing_values(self, python_engine):
        @udf([float, str, int], mode="arrow")
        def same(x, s, n):
            return x, s, n

        types = {"x": "double", "s": "string", "n": "bigint"}
        result = apply(
            [same("x", "s", "n").alias("a", "b", "c")],
            {"x": None, "s": None, "n": None},
            types,
            online=True,
        )

        assert math.isnan(result["a"])
        assert result["b"] is None
        assert result["c"] is None

    @pytest.mark.parametrize(
        ("offline_type", "value", "arrow_type"),
        [
            ("bigint", 7, pa.int64()),
            ("int", 7, pa.int32()),
            ("double", 7, pa.float64()),
            ("float", 0.5, pa.float32()),
            # The SQL client returns booleans as integers.
            ("boolean", 1, pa.bool_()),
            ("boolean", True, pa.bool_()),
            ("string", "a", pa.string()),
            ("timestamp", datetime.datetime(2026, 1, 2, 3), pa.timestamp("us")),
            ("date", datetime.date(2026, 1, 2), pa.date32()),
            # The REST client returns dates and decimals as strings.
            ("date", "2026-01-02", pa.date32()),
            ("decimal(10,2)", "1.25", pa.decimal128(10, 2)),
            ("decimal(10,2)", decimal.Decimal("1.25"), pa.decimal128(10, 2)),
            ("binary", b"ab", pa.binary()),
            ("array<double>", [1.0, 2.0], pa.list_(pa.float64())),
            ("array<double>", [1, 2], pa.list_(pa.float64())),
            (
                "struct<a:bigint,b:string>",
                {"a": 1, "b": "x"},
                pa.struct({"a": pa.int64(), "b": pa.string()}),
            ),
        ],
    )
    @pytest.mark.parametrize("missing", [False, True])
    def test_input_has_the_type_of_the_feature(
        self, python_engine, calls, offline_type, value, arrow_type, missing
    ):
        @udf(bool, mode="arrow")
        def record(x):
            CALLS.append(x)  # noqa: F821
            return pc.is_valid(x)

        row = {"x": None if missing else value}

        result = apply([record("x").alias("y")], row, {"x": offline_type}, online=True)

        assert calls[0].type == arrow_type
        assert result["y"] is not missing

    def test_value_that_does_not_fit_is_not_truncated(self, python_engine):
        @udf(int, mode="arrow")
        def same(x):
            return x

        with pytest.raises(
            TransformationFunctionException, match="feature 'x' of type int64"
        ):
            apply([same("x")], {"x": 1.5}, {"x": "bigint"}, online=True)

    @pytest.mark.parametrize(
        ("values", "feature_type"),
        [
            # A request parameter: an integer is divided as one whatever the other rows have.
            ([3, 5.0, None, 7], None),
            ([decimal.Decimal("3"), decimal.Decimal("2.50"), 4], None),
            # A feature: the online clients and the caller give different Python types.
            ([3, 2.5, None], "double"),
            ([3, 2.0, None], "bigint"),
            ([decimal.Decimal("1.5"), 2.5, 3], "decimal(10,2)"),
            # A missing request parameter: NaN is a float wherever it is.
            ([math.nan, 3, 3.0], None),
            ([math.nan, 3.0, 3], None),
            ([None, 3, 3.0], None),
            ([np.float64("nan"), pd.NA, 3.0], None),
        ],
    )
    def test_a_row_does_not_change_another(self, python_engine, values, feature_type):
        @udf(float, mode="arrow")
        def half(x):
            return pc.divide(x, pa.scalar(2))

        feature_types = {"x": feature_type} if feature_type else None
        rows = [{"x": value} for value in values]

        together = apply([half("x")], rows, feature_types, online=True)
        alone = [apply([half("x")], row, feature_types, online=True) for row in rows]

        assert str(together) == str(alone)

    def test_feature_passed_to_two_arguments(self, python_engine):
        @udf(float, mode="arrow")
        def total(a, b):
            return pc.add(a, b)

        result = apply([total("x", "x").alias("t")], [{"x": 1}, {"x": 2}], online=True)

        assert [row["t"] for row in result] == [2.0, 4.0]

    @pytest.mark.parametrize(
        "values",
        [
            [np.datetime64("2020-01-02", "us"), datetime.datetime(2020, 1, 1, 12)],
            [datetime.datetime(2020, 1, 1, 12), np.datetime64("2020-01-02", "us")],
        ],
    )
    def test_request_parameter_of_two_kinds_of_time_stamp(self, python_engine, values):
        @udf(str, mode="arrow")
        def text(x):
            return pc.cast(x, pa.string())

        rows = [{"x": value} for value in values]

        together = apply([text("x").alias("t")], rows, online=True)
        alone = [apply([text("x").alias("t")], row, online=True) for row in rows]

        assert together == alone

    def test_missing_float_request_parameter_alone(self, python_engine):
        @udf(float, mode="arrow")
        def zero_if_missing(x):
            return pc.fill_null(x, 0.0)

        result = apply([zero_if_missing("x").alias("z")], {"x": math.nan}, online=True)

        assert result["z"] == 0.0

    @pytest.mark.parametrize(
        ("values", "feature_type"),
        [
            ([["1.5"], [2]], "array<double>"),
            (
                [[datetime.datetime(2020, 1, 1, 12)], [datetime.date(2020, 1, 2)]],
                "array<timestamp>",
            ),
            ([np.array([1]), np.array([True])], "array<bigint>"),
            (
                [
                    np.array([datetime.datetime(2020, 1, 1, 12)], dtype=object),
                    np.array([datetime.date(2020, 1, 2)], dtype=object),
                ],
                "array<timestamp>",
            ),
        ],
    )
    def test_nested_values_of_two_clients(self, python_engine, values, feature_type):
        @udf(str, mode="arrow")
        def first(x):
            return pc.cast(pc.list_element(x, 0), pa.string())

        rows = [{"x": value} for value in values]
        types = {"x": feature_type}

        together = apply([first("x").alias("f")], rows, types, online=True)
        alone = [
            apply([first("x").alias("f")], row, types, online=True) for row in rows
        ]

        assert together == alone

    @pytest.mark.parametrize(
        ("feature_type", "value"),
        [
            ("struct<CustomerID:bigint>", {"CustomerID": 7}),
            ("struct<Outer:struct<InnerID:bigint>>", {"Outer": {"InnerID": 7}}),
        ],
    )
    def test_struct_field_names_keep_their_case(
        self, python_engine, feature_type, value
    ):
        @udf(int, mode="arrow")
        def leaf(x):
            while pa.types.is_struct(x.type):
                x = pc.struct_field(x, [0])
            return x

        types = {"x": feature_type}

        online = apply(
            [leaf("x").alias("y")], [{"x": value}, {"x": None}], types, online=True
        )
        offline = apply(
            [leaf("x").alias("y")], pd.DataFrame({"x": [value, None]}), types
        )

        assert [row["y"] for row in online] == [7, None]
        assert offline["y"][0] == 7
        assert pd.isna(offline["y"][1])

    def test_struct_field_the_type_lacks(self, python_engine):
        @udf(int, mode="arrow")
        def first(x):
            return pc.struct_field(x, [0])

        with pytest.raises(TransformationFunctionException, match="are not in"):
            apply(
                [first("x")],
                {"x": {"CustomerID": 7, "Other": 1}},
                {"x": "struct<CustomerID:bigint>"},
                online=True,
            )

    @pytest.mark.parametrize(
        ("feature_type", "values"),
        [
            ("map<string,bigint>", [{"a": 1, "b": 2}, {}, None]),
            ("map<string,map<string,bigint>>", [{"a": {"b": 2}}, {"a": {}}, None]),
            ("array<map<string,bigint>>", [[{"a": 1}, None], [], None]),
            (
                "struct<Counts:map<string,bigint>>",
                [{"Counts": {"a": 1}}, {"Counts": None}, None],
            ),
        ],
    )
    def test_maps(self, python_engine, calls, feature_type, values):
        @udf(bool, mode="arrow")
        def record(x):
            CALLS.append(x)  # noqa: F821
            return pc.is_valid(x)

        types = {"x": feature_type}

        apply([record("x").alias("v")], [{"x": v} for v in values], types, online=True)
        apply([record("x").alias("v")], pd.DataFrame({"x": values}), types)

        expected = pa.array(values, type=calls[0].type)
        assert [array.to_pylist() for array in calls] == [expected.to_pylist()] * 2

    def test_map_of_pairs_as_pandas_holds_it(self, python_engine, calls):
        @udf(bool, mode="arrow")
        def record(x):
            CALLS.append(x)  # noqa: F821
            return pc.is_valid(x)

        apply(
            [record("x").alias("v")],
            pd.DataFrame({"x": [[("a", 1)], [], None]}),
            {"x": "map<string,bigint>"},
        )

        assert calls[0].to_pylist() == [[("a", 1)], [], None]

    def test_map_value_that_does_not_fit_is_not_truncated(self, python_engine):
        @udf(bool, mode="arrow")
        def valid(x):
            return pc.is_valid(x)

        with pytest.raises(
            TransformationFunctionException, match="of type map<string, int64>"
        ):
            apply(
                [valid("x")],
                {"x": {"a": 1.5}},
                {"x": "map<string,bigint>"},
                online=True,
            )

    def test_error_of_the_function_is_kept(self, python_engine, mocker):
        mocker.patch("hopsworks_common.client._get_instance")

        @udf(int, mode="arrow")
        def half_of(x):
            return pc.add(x, 0.5)

        graph = TransformationExecutionDAG(
            model_dependent(half_of("x")), feature_types={"x": "bigint"}
        )

        with pytest.raises(TransformationFunctionException, match="does not fit"):
            FeatureViewEngine(1)._apply_transformations(graph, {"x": 1}, online=True)

    def test_request_parameters_follow_the_rows_of_a_frame(self, python_engine):
        @udf(float, mode="arrow")
        def total(a, b):
            return pc.add(a, b)

        frame = pd.DataFrame({"a": [10.0, 20.0]}, index=[1, 0])

        result = apply(
            [total("a", "b").alias("t")],
            frame,
            request_parameters=[{"b": 1.0}, {"b": 2.0}],
        )

        assert result["t"].tolist() == [11.0, 22.0]

    def test_booleans_of_two_clients(self, python_engine):
        @udf(bool, mode="arrow")
        def negated(x):
            return pc.invert(x)

        rows = [{"x": True}, {"x": 0}, {"x": None}]

        result = apply([negated("x")], rows, {"x": "boolean"}, online=True)

        assert [list(row.values())[-1] for row in result] == [False, True, None]

    def test_nan_never_reaches_the_function(self, python_engine):
        @udf(bool, mode="arrow")
        def missing(x):
            return pc.is_null(x)

        values = [math.nan, None, "NaN", 1.0]
        result = apply(
            [missing("x")], [{"x": v} for v in values], {"x": "double"}, online=True
        )
        direct = missing.executor(online=True).execute(pa.array([math.nan, None, 1.0]))

        assert [list(row.values())[-1] for row in result] == [True, True, True, False]
        assert direct.to_pylist() == [True, True, False]

    def test_request_parameter_is_inferred(self, python_engine):
        result = apply(
            [ratio_pa("amount", "budget").alias("r")],
            [{"amount": 10.0}, {"amount": 30.0}],
            {"amount": "double"},
            online=True,
            request_parameters=[{"budget": 4}, {"budget": 9}],
        )

        assert [row["r"] for row in result] == [2.0, 3.0]

    def test_prefixed_feature(self, python_engine):
        results = []
        for ratio in (ratio_pd, ratio_pa):
            prefixed = ratio("amount", "balance").alias("r")
            prefixed.feature_name_prefix = "fg_"
            results.append(
                apply(
                    [prefixed],
                    {"fg_amount": 10.0, "fg_balance": 4},
                    {"fg_amount": "double", "fg_balance": "double"},
                    online=True,
                )
            )

        assert results[0] == results[1]
        assert 2.0 in results[1].values()

    def test_context_belongs_to_the_request(self, python_engine):
        scaler = scale_pa("amount")
        scaler.transformation_statistics = {"amount": {"mean": 0.0}}

        results = [
            apply(
                [scaler.alias("y")],
                {"amount": 1.0},
                online=True,
                transformation_context={"factor": f},
            )["y"]
            for f in (2, 3)
        ]

        assert results == [2.0, 3.0]

    @pytest.mark.parametrize("engine_type", ["python", "spark"])
    @pytest.mark.parametrize("mode", ["python", "pandas", "arrow"])
    def test_context_is_read_when_the_function_runs(self, mode, engine_type):
        """A second request between the lookup of the cached wrapper and its call must not change the context."""

        @udf(int, mode=mode)
        def who(x, context):
            CALLS.append(context["who"])  # noqa: F821
            return x

        values = {"python": 1, "pandas": pd.Series([1]), "arrow": pa.array([1])}[mode]
        function = who("x").alias("y")
        function._get_udf(online=True, engine_type=engine_type)

        with hopsworks_udf._serving_transformation_context({"who": "first"}):
            first = function._get_udf(online=True, engine_type=engine_type)
            with hopsworks_udf._serving_transformation_context({"who": "second"}):
                function._get_udf(online=True, engine_type=engine_type)
            first(values)

        import __main__

        assert __main__.CALLS == ["first"]

    def test_process_pool(self, python_engine):
        @udf(int, mode="arrow")
        def plus(x):
            return pc.add(x, 1)

        chain = [plus("x").alias("y"), plus("z").alias("w"), plus("y").alias("v")]
        rows = [{"x": i, "z": -i} for i in range(3)]
        types = {"x": "bigint", "z": "bigint"}
        try:
            online = apply(chain, rows, types, online=True, n_processes=2)
            frame = apply(chain, pd.DataFrame(rows), n_processes=2)
        finally:
            TransformationFunctionEngine._shutdown_process_pool()

        expected = [
            {**row, "y": row["x"] + 1, "w": row["z"] + 1, "v": row["x"] + 2}
            for row in rows
        ]
        assert online == expected
        assert frame[list(expected[0])].to_dict("records") == expected

    def test_process_pool_without_shared_memory(self, python_engine, mocker):
        @udf(int, mode="arrow")
        def plus(x):
            return pc.add(x, 1)

        mocker.patch.object(
            TransformationFunctionEngine,
            "_write_to_shared_memory",
            side_effect=OSError(errno.ENOSPC, "No space left on device"),
        )
        # The frame holds a column named like the first output, which the second function must not read.
        frame = pd.DataFrame({"x": [1, 2], "y": [30, 40], "w": [0, 1]})
        chain = [plus("x").alias("y"), plus("y").alias("z"), plus("w").alias("t")]
        try:
            result = apply(chain, frame, n_processes=2)
        finally:
            TransformationFunctionEngine._shutdown_process_pool()

        assert result["z"].tolist() == [3, 4]


class TestInputTypes:
    def test_types_follow_the_order_of_execution(self):
        @udf(str, mode="arrow")
        def to_text(x):
            return pc.cast(x, pa.string())

        @udf(int, mode="arrow")
        def length(x, other, unknown):
            return pc.utf8_length(x)

        overwrite, consumer = model_dependent(
            to_text("x").alias("x"), length("x", "other", "unknown").alias("n")
        )

        graph = TransformationExecutionDAG(
            [consumer, overwrite], feature_types={"x": "bigint", "other": "date"}
        )

        assert graph._input_types(overwrite) == {"x": pa.int64()}
        assert graph._input_types(consumer) == {
            "x": pa.string(),
            "other": pa.date32(),
            "unknown": None,
        }

    def test_copies_keep_the_types(self):
        (tf,) = model_dependent(ratio_pa("amount", "balance"))
        feature_types = {"amount": "double"}
        graph = TransformationExecutionDAG([tf], feature_types=feature_types)
        feature_types["amount"] = "bigint"

        for copied in (copy.deepcopy(graph), pickle.loads(pickle.dumps(graph))):
            (node,) = copied.nodes
            assert node is not tf
            assert copied._input_types(node) == {
                "amount": pa.float64(),
                "balance": None,
            }

    def test_metadata_needs_no_pyarrow_until_the_function_runs(self, monkeypatch):
        (tf,) = model_dependent(ratio_pa("amount", "balance"))
        monkeypatch.setattr("hopsworks_common.decorators.HAS_PYARROW", False)

        graph = TransformationExecutionDAG([tf], feature_types={"amount": "double"})

        assert graph.nodes == [tf]
        with pytest.raises(ModuleNotFoundError):
            graph._input_types(tf)

    def test_other_modes_have_none(self):
        (tf,) = model_dependent(ratio_pd("amount", "balance"))

        graph = TransformationExecutionDAG([tf], feature_types={"amount": "double"})

        assert graph._input_types(tf) is None

    @pytest.mark.parametrize("arrow_type", [pa.float64(), pa.float32()])
    def test_integers_and_floats_convert_together(self, mocker, arrow_type):
        # JSON gives a whole number of a double feature as an integer.
        convert = mocker.spy(arrow_udf, "_convert")

        result = arrow_udf._from_values([1, 2.5, None, 4], arrow_type, "x", "f")

        assert result.equals(pa.array([1.0, 2.5, None, 4.0], arrow_type))
        assert convert.call_count == 1

    @pytest.mark.parametrize(
        ("arrow_type", "integer"),
        [(pa.float32(), 2**24 + 1), (pa.float64(), 2**53 + 1)],
    )
    def test_an_integer_the_float_cannot_hold_raises_as_alone(
        self, arrow_type, integer
    ):
        with pytest.raises(TransformationFunctionException, match="feature 'x'"):
            arrow_udf._from_values([integer, 0.5], arrow_type, "x", "f")

    def test_an_integer_feature_keeps_large_integers_next_to_floats(self):
        result = arrow_udf._from_values([2**60 + 1, 2.0], pa.int64(), "x", "f")

        assert result.to_pylist() == [2**60 + 1, 2]

    def test_errors_do_not_quote_the_value(self):
        with pytest.raises(TransformationFunctionException) as e:
            arrow_udf._from_values(["jane@example.com"], pa.int64(), "x", "f")

        assert "feature 'x' of type int64" in str(e.value)
        assert "jane@example.com" not in str(e.value)
        assert "jane@example.com" in str(e.value.__cause__)


@pytest.mark.usefixtures("python_engine")
class TestMetadata:
    def test_round_trip(self, mocker):
        mocker.patch("hopsworks_common.client._get_connection", return_value=None)
        sent = ratio_pa.to_dict()
        assert sent["executionMode"] == "ARROW"

        received = HopsworksUdf.from_response_json(
            {
                **sent,
                "transformationFeatures": ["amount", "balance"],
                "outputColumnNames": ["r"],
            }
        )

        assert received.execution_mode == UDFExecutionMode.ARROW
        result = received.executor().execute(pa.array([10.0]), pa.array([1.0]))
        assert result.to_pylist() == [5.0]

    def test_stored_function_needs_no_import_of_pyarrow(self, mocker):
        """The imports of a function defined in a notebook are not stored with it."""
        received = HopsworksUdf.from_response_json(
            {
                "sourceCode": "\n@udf(float, mode='arrow')\ndef f(x: pa.Array) -> pa.Array:\n    return pc.add(x, pa.scalar(1.0))\n",
                "name": "f",
                "outputTypes": ["double"],
                "transformationFeatures": ["x"],
                "executionMode": "ARROW",
                "outputColumnNames": ["y"],
            }
        )

        assert received.executor().execute(pa.array([1.0])).to_pylist() == [2.0]

    @pytest.mark.parametrize(
        ("version", "accepted"),
        [("5.3.1", False), ("5.4.0", True), ("5.4.0.dev1", True), ("6.0.0", True)],
    )
    def test_backend_version(self, mocker, version, accepted):
        mocker.patch(
            "hopsworks_common.client._get_connection",
            return_value=SimpleNamespace(backend_version=version),
        )

        assert ratio_pd.to_dict()["executionMode"] == "PANDAS"
        if accepted:
            assert ratio_pa.to_dict()["executionMode"] == "ARROW"
        else:
            with pytest.raises(FeatureStoreException, match="needs Hopsworks 5.4"):
                ratio_pa.to_dict()

    def test_a_udf_pickled_by_an_older_library(self, mocker, monkeypatch):
        mocker.patch("hopsworks_common.client._get_connection", return_value=None)
        scaler = scale_pd("amount").alias("s")
        scaler.transformation_statistics = {"amount": {"mean": 10.0}}
        current_state = HopsworksUdf.__getstate__

        def older_state(udf):
            # 5.3 kept the context in a dictionary and had no stored mode.
            state = current_state(udf)
            del state["_stored_execution_mode"], state["_static_context"]
            return {**state, "_transformation_context": {"factor": 3}}

        with monkeypatch.context() as patched:
            patched.setattr(HopsworksUdf, "__getstate__", older_state)
            pickled = pickle.dumps(scaler)
        restored = pickle.loads(pickled)

        assert restored.to_dict()["executionMode"] == "PANDAS"
        assert restored.transformation_context == {"factor": 3}
        assert apply([restored], pd.DataFrame({"amount": [12.0]}))["s"][0] == 6.0

    def test_a_graph_pickled_by_an_older_library(self, monkeypatch):
        graph = TransformationExecutionDAG(
            model_dependent(ratio_pd("amount", "balance"), ratio_pa("amount", "x"))
        )
        # 5.3 pickled the attributes of the graph, not the functions to build it from.
        older_state = {
            key: graph.__dict__[key]
            for key in ("_nodes", "_dependencies", "_id_dependencies")
        }

        with monkeypatch.context() as patched:
            patched.setattr(
                TransformationExecutionDAG,
                "__reduce__",
                lambda graph: (
                    copyreg.__newobj__,
                    (TransformationExecutionDAG,),
                    older_state,
                ),
            )
            pickled = pickle.dumps(graph)
        restored = pickle.loads(pickled)

        assert len(restored.nodes) == 2
        assert restored._has_pandas_udf
        arrow_node = next(
            node
            for node in restored.nodes
            if node.hopsworks_udf.execution_mode == UDFExecutionMode.ARROW
        )
        assert restored._input_types(arrow_node) == {"amount": None, "x": None}

    @pytest.mark.parametrize("online", [True, False])
    def test_mode_of_a_newer_client(self, mocker, python_engine, online):
        mocker.patch("hopsworks_common.client._get_connection", return_value=None)
        stored = ratio_pa.to_dict()
        stored["executionMode"] = "FUTURE"

        loaded = HopsworksUdf.from_response_json(stored)

        assert loaded.execution_mode == UDFExecutionMode.UNSUPPORTED
        assert loaded.to_dict()["executionMode"] == "FUTURE"
        data = {"amount": 1.0, "balance": 1.0}
        with pytest.raises(
            TransformationFunctionException, match="'FUTURE'.*Upgrade the hopsworks"
        ):
            apply(
                [loaded("amount", "balance")],
                data if online else pd.DataFrame([data]),
                online=online,
            )

    @pytest.mark.parametrize("mode", ["PYTHON", "PANDAS", "ARROW"])
    @pytest.mark.parametrize("indentation", ["\t", " ", "  ", "    ", "        "])
    def test_indentation_of_the_source(self, mocker, mode, indentation):
        """The editor of the UI indents with two spaces."""
        mocker.patch("hopsworks_common.client._get_connection", return_value=None)
        stored = {**ratio_pa.to_dict(), "executionMode": mode}
        stored["sourceCode"] = (
            "from hopsworks import udf\nimport pyarrow.compute as pc\n@udf(float)\n"
            f"def ratio_pa(amount, balance):\n\n{indentation}if True:\n{indentation * 2}return "
            + ("pc.add(amount, balance)" if mode == "ARROW" else "amount + balance")
        )
        values = (
            [pd.Series([1.0]), pd.Series([2.0])] if mode == "PANDAS" else [1.0, 2.0]
        )

        result = HopsworksUdf.from_response_json(stored).executor().execute(*values)

        assert (result[0] if mode == "PANDAS" else result) == 3.0

    @pytest.mark.parametrize("mode", ["future", "unsupported", "", None])
    def test_mode_that_does_not_exist(self, mode):
        def identity(x):
            return x

        with pytest.raises(FeatureStoreException, match="Invalid execution mode"):
            udf(float, mode=mode)(identity)

    def test_serializes_without_a_connection(self, mocker):
        mocker.patch("hopsworks_common.client._get_connection", return_value=None)

        assert ratio_pa.to_dict()["executionMode"] == "ARROW"

    def test_function_stored_without_a_mode_is_default(self):
        received = HopsworksUdf.from_response_json(
            {
                "sourceCode": "\n@udf(int)\ndef f(x):\n    return x + 1\n",
                "name": "f",
                "outputTypes": ["bigint"],
                "transformationFeatures": ["x"],
            }
        )

        assert received.execution_mode == UDFExecutionMode.DEFAULT


@pytest.mark.skipif(
    os.name == "nt"
    or tuple(int(part) for part in pd.__version__.split(".")[:2]) < (2, 2),
    reason="Skip on unsupported Spark runtime: Windows, or pandas < 2.2 for PySpark 4.1.",
)
class TestSpark:
    @pytest.fixture
    def spark(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        from hsfs.engine import spark as spark_engine

        instance = spark_engine.Engine()
        engine._set_instance(engine=instance, engine_type="spark")
        yield instance._spark_session
        engine._set_instance(engine=python.Engine(), engine_type="python")

    def test_matches_pandas_mode(self, spark):
        frame = spark.createDataFrame(
            [(10.0, 1.0), (None, 2.0), (float("nan"), 3.0), (250.0, 4.0)],
            "amount double, balance double",
        )
        stats = {"amount": {"mean": 10.0}}
        results = []
        for ratio, many, scale in (
            (ratio_pd, many_pd, scale_pd),
            (ratio_pa, many_pa, scale_pa),
        ):
            scaler = scale("amount").alias("s")
            scaler.transformation_statistics = stats
            results.append(
                apply(
                    [
                        ratio("amount", "balance").alias("r"),
                        many("amount", "balance").alias("a", "b", "c"),
                        scaler,
                    ],
                    frame,
                    transformation_context={"factor": 3},
                )
            )

        pandas_result, arrow_result = results
        assert arrow_result.schema == pandas_result.schema
        assert arrow_result.collect() == pandas_result.collect()
        # A missing result is null, not NaN.
        assert [row["r"] is None for row in arrow_result.collect()] == [
            False,
            True,
            True,
            False,
        ]

    def test_stored_function_runs_on_executors(self, spark, mocker):
        mocker.patch("hopsworks_common.client._get_connection", return_value=None)
        stored = HopsworksUdf.from_response_json(
            {
                **ratio_pa("amount", "balance").to_dict(),
                "transformationFeatures": ["amount", "balance"],
                "outputColumnNames": ["r"],
            }
        )
        frame = spark.createDataFrame([(10.0, 1.0)], "amount double, balance double")

        assert [row["r"] for row in apply([stored], frame).collect()] == [5.0]

    @pytest.mark.parametrize("value", [TestTimestamps.NAIVE, TestTimestamps.AWARE])
    def test_timestamps(self, spark, value):
        ts_pd, ts_pa, _ = TestTimestamps.udfs(value)
        frame = spark.createDataFrame([(1,)], "x bigint")

        row = (
            apply([ts_pd("x").alias("p"), ts_pa("x").alias("a")], frame)
            .selectExpr("unix_timestamp(p) p", "unix_timestamp(a) a")
            .collect()[0]
        )

        assert row["a"] == row["p"]

    def test_time_stamp_inputs_are_those_of_online_serving(self, spark):
        # Spark passes a time stamp with the zone UTC, which a time stamp without one cannot be compared with.
        @udf(int, mode="arrow")
        def days_since(ts):
            new_year = pa.scalar(1_767_225_600_000_000, pa.timestamp("us"))
            return pc.days_between(new_year, ts)

        frame = spark.sql("SELECT TIMESTAMP '2026-03-01 12:00:00' AS ts")
        online = apply(
            [days_since("ts").alias("d")],
            {"ts": datetime.datetime(2026, 3, 1, 12)},
            online=True,
        )

        assert online["d"] == 59
        assert [
            row["d"] for row in apply([days_since("ts").alias("d")], frame).collect()
        ] == [59]

    def test_wrong_result_names_the_function(self, spark):
        @udf(int, mode="arrow")
        def fraction(x):
            return pc.divide(pc.cast(x, pa.float64()), 2.0)

        frame = spark.createDataFrame([(1,)], "x bigint")

        with pytest.raises(Exception, match="'fraction' returned double"):
            apply([fraction("x")], frame).collect()

    def test_old_spark_is_named(self, spark, monkeypatch):
        import pyspark.sql.functions

        monkeypatch.delattr(pyspark.sql.functions, "arrow_udf")

        with pytest.raises(FeatureStoreException, match="needs Spark 4.1"):
            ratio_pa("amount", "balance")._get_udf()
