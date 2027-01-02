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
"""Arrow UDFs over the feature of a `collect` query: an array of structs that starts with the order column."""

from __future__ import annotations

import datetime

import pandas as pd
import pytest
from hopsworks_common.core.constants import HAS_PYARROW


if not HAS_PYARROW:
    pytest.skip("Arrow UDFs need pyarrow", allow_module_level=True)

import pyarrow as pa
import pyarrow.compute as pc
from hsfs import engine
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python
from hsfs.hopsworks_udf import udf
from hsfs.transformation_function import TransformationFunction, TransformationType


FEATURE_TYPES = {
    "tx_collect": "array<struct<event_time:timestamp,amount:double,category:string>>"
}
ARROW_TYPE = pa.list_(
    pa.struct(
        [
            ("event_time", pa.timestamp("us")),
            ("amount", pa.float64()),
            ("category", pa.string()),
        ]
    )
)
NEWEST = datetime.datetime(2026, 12, 22, 15, 7, 57)
HISTORY = [
    {"event_time": NEWEST, "amount": 101.08, "category": "travel"},
    {
        "event_time": NEWEST - datetime.timedelta(minutes=5),
        "amount": 16.79,
        "category": None,
    },
]
# An entity with events, and one without: its collected list is empty offline and online.
COLLECTED = [HISTORY, []]
EXPECTED = [(2, 101.08, NEWEST), (0, None, None)]


@udf([int, float, datetime.datetime], mode="arrow")
def summary(tx_collect):
    CALLS.append(tx_collect.type)  # noqa: F821
    newest = [events[0] if events else None for events in tx_collect.to_pylist()]
    return (
        pc.list_value_length(tx_collect),
        pa.array([event and event["amount"] for event in newest], pa.float64()),
        pa.array(
            [event and event["event_time"] for event in newest], pa.timestamp("us")
        ),
    )


@pytest.fixture
def python_engine():
    instance = python.Engine()
    engine._set_instance(engine=instance, engine_type="python")
    return instance


@pytest.fixture
def calls(monkeypatch):
    """`CALLS` in the function above: its globals are those of `__main__`, not of this module."""
    import __main__

    seen = []
    monkeypatch.setattr(__main__, "CALLS", seen, raising=False)
    return seen


def apply(data, **kwargs):
    function = TransformationFunction(
        1,
        hopsworks_udf=summary("tx_collect").alias("n", "amount", "at"),
        transformation_type=TransformationType.MODEL_DEPENDENT,
    )
    return TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=TransformationExecutionDAG(
            [function], feature_types=FEATURE_TYPES
        ),
        data=data,
        **kwargs,
    )


def _values(row):
    at = row["at"]
    if at is not None and not pd.isna(at):
        at = pd.Timestamp(at).tz_localize(None).to_pydatetime()
    return (
        int(row["n"]),
        None if pd.isna(row["amount"]) else row["amount"],
        None if at is None or pd.isna(at) else at,
    )


class TestCollectedFeature:
    def test_online_rows(self, python_engine, calls):
        result = apply([{"tx_collect": events} for events in COLLECTED], online=True)

        assert calls == [ARROW_TYPE]
        assert [_values(row) for row in result] == EXPECTED

    def test_a_single_online_row(self, python_engine, calls):
        result = apply({"tx_collect": []}, online=True)

        assert calls == [ARROW_TYPE]
        assert _values(result) == EXPECTED[1]

    @pytest.mark.parametrize("zone", [None, "UTC"])
    def test_a_dataframe_read_through_arrow(self, python_engine, calls, zone):
        read = pa.list_(
            pa.struct(
                [
                    ("event_time", pa.timestamp("us", tz=zone)),
                    ("amount", pa.float64()),
                    ("category", pa.string()),
                ]
            )
        )
        frame = pa.table({"tx_collect": pa.array(COLLECTED, read)}).to_pandas()

        result = apply(frame)

        assert calls == [ARROW_TYPE]
        assert [_values(row) for _, row in result.iterrows()] == EXPECTED

    def test_a_dataframe_of_entities_without_events(self, python_engine, calls):
        frame = pa.table({"tx_collect": pa.array([[], []], ARROW_TYPE)}).to_pandas()

        result = apply(frame)

        assert calls == [ARROW_TYPE]
        assert [_values(row) for _, row in result.iterrows()] == [EXPECTED[1]] * 2
