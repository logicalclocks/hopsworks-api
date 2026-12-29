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
"""hopsworks-native's encoding and producing of the Kafka insert against the fastavro row loop and confluent-kafka producer it replaces."""

from __future__ import annotations

import _thread
import datetime
import decimal
import enum
import json
import threading
import time
import uuid

import hopsworks_common
import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from confluent_kafka import Consumer, KafkaError, KafkaException
from hopsworks_common.core.constants import HAS_HOPSWORKS_NATIVE, HAS_POLARS
from hsfs import feature, feature_group
from hsfs.core import kafka_engine
from hsfs.engine import python


if HAS_HOPSWORKS_NATIVE:
    from hopsworks_common import _native as hopsworks_native
if HAS_POLARS:
    import polars as pl


pytestmark = pytest.mark.skipif(
    not HAS_HOPSWORKS_NATIVE, reason="hopsworks-native is not installed"
)


@pytest.fixture(autouse=True)
def _python_engine(monkeypatch):
    monkeypatch.setattr(hopsworks_common.connection, "_hsfs_engine_type", "python")
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE", raising=False)


class _Region(str, enum.Enum):
    EAST = "east"


TIMESTAMP = {"type": "long", "logicalType": "timestamp-micros"}
DATE = {"type": "int", "logicalType": "date"}


def _nullable(avro_type):
    return ["null", avro_type]


def _array(item):
    return {"type": "array", "items": _nullable(item)}


def _struct(name, fields):
    return {
        "type": "record",
        "name": f"S_{name}",
        "namespace": "test_featurestore.db",
        "fields": [{"name": n, "type": _nullable(t)} for n, t in fields.items()],
    }


def _feature_group(fields, primary_key, complex_types=None):
    """An online feature group whose subject schema has `fields`, nullable as the backend builds them."""
    complex_types = complex_types or {}
    fg = feature_group.FeatureGroup(
        name="test",
        version=1,
        featurestore_id=99,
        primary_key=primary_key,
        partition_key=[],
        features=[
            feature.Feature(name, complex_types.get(name, "string")) for name in fields
        ],
        online_enabled=True,
    )
    fg._subject = {
        "id": 7,
        "schema": json.dumps(
            {
                "type": "record",
                "name": "test_1",
                "namespace": "test_featurestore.db",
                "fields": [
                    {"name": n, "type": _nullable(t)} for n, t in fields.items()
                ],
            }
        ),
    }
    fg._online_topic_name = "test_topic"
    return fg


class _RecordingProducer:
    def __init__(self):
        self.records = []

    def produce(self, topic, key, value, callback, headers):
        self.records.append((key, bytes(value), headers))

    def poll(self, timeout):
        return 0

    def flush(self):
        return 0


def _fastavro_rows(fg, df):
    """What `_write_dataframe_kafka` produces without hopsworks-native: payload and key per row."""
    feature_writers, writer = kafka_engine._get_writer_function(fg)
    producer = _RecordingProducer()
    for row in python.Engine._iter_dataframe_rows(df):
        python.Engine._produce_row_kafka(
            fg, producer, row, {}, feature_writers, writer, None, {}
        )
    return [(value, key) for key, value, _ in producer.records]


def _native_rows(fg, df, **kwargs):
    rows = kafka_engine._native_rows(fg, df, **kwargs)
    assert rows is not None, "hopsworks-native fell back to fastavro"
    return list(rows)


# region cases encoded natively


def _pandas_primitives():
    stockholm = pd.DatetimeIndex(
        ["2024-01-02 04:04:05", "1969-12-31 23:59:59", "2024-07-01 12:00:00"],
        tz="Europe/Stockholm",
    )
    df = pd.DataFrame(
        {
            "id": np.array([1, -2, 3_000_000_000], dtype="int64"),
            "name": ["alice", None, "örjan ☃"],
            "i32": np.array([7, -7, 2**31 - 1], dtype="int32"),
            "maybe": pd.array([5, None, -9], dtype="Int64"),
            "f32": np.array([0.1, np.nan, -1.5], dtype="float32"),
            "f64": np.array([1e16, np.nan, -np.inf], dtype="float64"),
            "flag": pd.array([True, None, False], dtype="boolean"),
            "ts": pd.to_datetime(
                ["2024-01-02 03:04:05.000006789", None, "1969-12-31 23:59:59.999999001"]
            ),
            "ts_tz": stockholm,
            "day": [datetime.date(2024, 1, 2), None, datetime.date(1960, 2, 29)],
            "amount": [decimal.Decimal("12.34"), None, decimal.Decimal("-1.28")],
            "blob": [b"\x00\xff", None, b""],
            "category": pd.Categorical(["a", "b", "a"]),
            "text": pd.array(["x", None, "z"], dtype="string"),
            "nullable_double": pd.array([0.5, None, 2.0], dtype="Float64"),
            "object_double": pd.Series([1.5, np.nan, None], dtype=object),
            "nothing": [None, None, None],
        }
    )
    fields = {
        "id": "long",
        "name": "string",
        "i32": "int",
        "maybe": "long",
        "f32": "float",
        "f64": "double",
        "flag": "boolean",
        "ts": TIMESTAMP,
        "ts_tz": TIMESTAMP,
        "day": DATE,
        "amount": {
            "type": "bytes",
            "logicalType": "decimal",
            "precision": 10,
            "scale": 2,
        },
        "blob": "bytes",
        "category": "string",
        "text": "string",
        "nullable_double": "double",
        "object_double": "double",
        "nothing": "string",
        # A feature the dataframe does not carry is written as null.
        "missing": "long",
    }
    return df, _feature_group(fields, ["name", "id"])


def _pandas_timestamp_keys():
    df = pd.DataFrame(
        {
            "ts": pd.to_datetime(
                ["2024-01-02 03:04:05.000006789", None, "1969-12-31 23:59:59.999999001"]
            ),
            "ts_tz": pd.DatetimeIndex(
                ["2024-01-02 04:04:05", "1969-12-31 23:59:59", "2024-07-01 12:00:00"],
                tz="Europe/Stockholm",
            ),
            "f32": np.array([0.1, np.nan, 1e20], dtype="float32"),
        }
    )
    fields = {"ts": TIMESTAMP, "ts_tz": TIMESTAMP, "f32": "float"}
    # A floating-point or a timezone-aware key goes through fastavro (see the fallback cases).
    return df, _feature_group(fields, ["ts"])


def _pandas_complex():
    df = pd.DataFrame(
        {
            "id": [1, 2, 3, 4],
            "scores": [np.array([1.0, np.nan]), None, [], [3.0, None]],
            "tags": [["a", None], ["b"], None, []],
            "person": [
                {"first": "a", "age": 3},
                None,
                {"first": None, "age": 5},
                {"first": "d", "age": None},
            ],
            "events": [
                [{"k": "e1", "v": 1}],
                [],
                None,
                [{"k": None, "v": 2}, {"k": "e3", "v": None}],
            ],
        }
    )
    fields = {
        "id": "long",
        "scores": _array("double"),
        "tags": _array("string"),
        "person": _struct("person", {"first": "string", "age": "int"}),
        "events": _array(_struct("events", {"k": "string", "v": "long"})),
    }
    complex_types = {
        "scores": "array<double>",
        "tags": "array<string>",
        "person": "struct<first:string,age:int>",
        "events": "array<struct<k:string,v:bigint>>",
    }
    return df, _feature_group(fields, ["id"], complex_types)


def _pandas_embedding():
    rng = np.random.default_rng(3)
    vectors = list(rng.random((50, 8)))
    vectors[7][2] = np.nan
    df = pd.DataFrame({"id": np.arange(50), "embedding": vectors})
    fields = {"id": "long", "embedding": _array("double")}
    return df, _feature_group(fields, ["id"], {"embedding": "array<double>"})


def _pandas_arrow_dtypes():
    """A frame backed by pyarrow, without nulls, which the row loop encodes too."""
    df = pa.table(
        {
            "id": pa.array([1, 2], pa.int64()),
            "name": pa.array(["a", "é"], pa.string()),
            "score": pa.array([0.5, -1.0], pa.float64()),
            "ts": pa.array(
                [
                    datetime.datetime(2024, 1, 2, 3, 4, 5, 6),
                    datetime.datetime(1970, 1, 1),
                ],
                pa.timestamp("us"),
            ),
            "values": pa.array([[1.0, 2.0], []], pa.list_(pa.float64())),
            "inner": pa.array(
                [{"a": 1, "b": "q"}, {"a": 2, "b": "r"}],
                pa.struct([("a", pa.int64()), ("b", pa.string())]),
            ),
        }
    ).to_pandas(types_mapper=pd.ArrowDtype)
    fields = {
        "id": "long",
        "name": "string",
        "score": "double",
        "ts": TIMESTAMP,
        "values": _array("double"),
        "inner": _struct("inner", {"a": "long", "b": "string"}),
    }
    complex_types = {"values": "array<double>", "inner": "struct<a:bigint,b:string>"}
    return df, _feature_group(fields, ["id"], complex_types)


def _pandas_python_keywords():
    df = pd.DataFrame({"class": [1, 2], "from": [0.5, None], "_id": ["a", "b"]})
    return df, _feature_group(
        {"class": "long", "from": "double", "_id": "string"}, ["class"]
    )


def _pandas_empty():
    df = pd.DataFrame({"id": pd.Series([], dtype="int64")})
    return df, _feature_group({"id": "long", "name": "string"}, ["id"])


def _polars_frame():
    df = pl.DataFrame(
        {
            "id": [10, 20, None],
            "name": ["x", None, "z"],
            "score": [0.5, float("nan"), None],
            "ts": [
                datetime.datetime(2024, 1, 2, 3, 4, 5, 6),
                None,
                datetime.datetime(1969, 12, 31, 23, 59, 59, 1),
            ],
            "ts_ns": [
                datetime.datetime(2024, 1, 2, 3, 4, 5, 6),
                None,
                datetime.datetime(1969, 12, 31, 23, 59, 59, 1),
            ],
            "day": [datetime.date(2024, 1, 2), None, datetime.date(1970, 1, 1)],
            "values": [[1, 2], [], None],
            "inner": [{"a": 1, "b": "q"}, None, {"a": None, "b": None}],
        },
        schema_overrides={
            "ts": pl.Datetime("us"),
            "ts_ns": pl.Datetime("ns", "Europe/Stockholm"),
            "values": pl.List(pl.Int64),
        },
    )
    fields = {
        "id": "long",
        "name": "string",
        "score": "double",
        "ts": TIMESTAMP,
        "ts_ns": TIMESTAMP,
        "day": DATE,
        "values": _array("long"),
        "inner": _struct("inner", {"a": "long", "b": "string"}),
    }
    complex_types = {"values": "array<bigint>", "inner": "struct<a:bigint,b:string>"}
    return df, _feature_group(fields, ["id", "name", "ts"], complex_types)


NATIVE_CASES = {
    "pandas_primitives": _pandas_primitives,
    "pandas_timestamp_keys": _pandas_timestamp_keys,
    "pandas_complex": _pandas_complex,
    "pandas_embedding": _pandas_embedding,
    "pandas_arrow_dtypes": _pandas_arrow_dtypes,
    "pandas_python_keywords": _pandas_python_keywords,
    "pandas_empty": _pandas_empty,
}
if HAS_POLARS:
    NATIVE_CASES["polars_frame"] = _polars_frame

# endregion


@pytest.mark.parametrize("case", NATIVE_CASES)
def test_native_rows_match_fastavro_loop(case):
    df, fg = NATIVE_CASES[case]()

    assert _native_rows(fg, df) == _fastavro_rows(fg, df)


@pytest.mark.parametrize(
    ("df", "fields", "primary_key"),
    [
        # str() of a Decimal is not reproduced.
        (
            pd.DataFrame({"id": [decimal.Decimal("1.5")]}),
            {
                "id": {
                    "type": "bytes",
                    "logicalType": "decimal",
                    "precision": 4,
                    "scale": 1,
                }
            },
            ["id"],
        ),
        # A logical type the backend does not write.
        (
            pd.DataFrame({"id": [1], "ts": pd.to_datetime(["2024-01-01"])}),
            {"id": "long", "ts": {"type": "long", "logicalType": "timestamp-millis"}},
            ["id"],
        ),
        # pyarrow cannot convert a string column holding a float NaN, which fastavro rejects.
        (
            pd.DataFrame({"id": [1, 2], "s": ["a", np.nan]}),
            {"id": "long", "s": "string"},
            ["id"],
        ),
        # pandas missing values inside an object column.
        (
            pd.DataFrame({"id": [1, 2], "n": pd.Series([1, pd.NA], dtype=object)}),
            {"id": "long", "n": "long"},
            ["id"],
        ),
        # A map of arrays, which pyarrow would read as a struct of lists.
        (
            pd.DataFrame({"id": [1], "m": [{"a": [1.0]}]}),
            {"id": "long", "m": {"type": "map", "values": _nullable(_array("double"))}},
            ["id"],
        ),
        # A missing category reaches fastavro as NaN, which it rejects for a string.
        (
            pd.DataFrame({"id": [1, 2], "c": pd.Categorical(["a", None])}),
            {"id": "long", "c": "string"},
            ["id"],
        ),
        # Rust and Python print some floats differently, and the key decides the partition.
        (
            pd.DataFrame({"x": [2.0**50 + 0.25], "s": ["a"]}),
            {"x": "double", "s": "string"},
            ["x"],
        ),
        # str() of the datetimes of a pandas object column keys the row, which pyarrow's timestamps do not spell back.
        (
            pd.DataFrame(
                {
                    "t": pd.Series(
                        [
                            datetime.datetime(
                                2026,
                                1,
                                1,
                                0,
                                30,
                                tzinfo=datetime.timezone(datetime.timedelta(hours=2)),
                            )
                        ],
                        dtype=object,
                    ),
                    "s": ["a"],
                }
            ),
            {"t": TIMESTAMP, "s": "string"},
            ["t"],
        ),
        # str() of a str enum is its name, which keys the row, while pyarrow reads its value.
        (
            pd.DataFrame({"r": pd.Series([_Region.EAST], dtype=object), "s": ["a"]}),
            {"r": "string", "s": "string"},
            ["r"],
        ),
        # fastavro refuses a value of an int feature outside 32 bits.
        (
            pd.DataFrame({"id": [1], "n": np.array([2**40], dtype="int64")}),
            {"id": "long", "n": "int"},
            ["id"],
        ),
        # pyarrow reads a pandas object column of ints and floats as floats.
        (
            pd.DataFrame({"x": pd.Series([1, 2.5], dtype=object), "s": ["a", "b"]}),
            {"x": "double", "s": "string"},
            ["x"],
        ),
        # The row loop raises KeyError for a missing key column.
        (
            pd.DataFrame({"s": ["a", "b"]}),
            {"id": "long", "s": "string"},
            ["id"],
        ),
        # A categorical key of str enums: str() of each is its name, while pyarrow reads its value.
        (
            pd.DataFrame({"r": pd.Categorical([_Region.EAST]), "s": ["a"]}),
            {"r": "string", "s": "string"},
            ["r"],
        ),
        # fastavro refuses a str for bytes, where pyarrow would encode it.
        (
            pd.DataFrame({"id": [1, 2], "b": pd.Series(["abc", b"def"], dtype=object)}),
            {"id": "long", "b": "bytes"},
            ["id"],
        ),
        # A timezone-aware key after 2037, where pytz knows no daylight saving time and zoneinfo does.
        (
            pd.DataFrame(
                {
                    "t": pd.Series(
                        pd.to_datetime(["2045-06-01T00:00:00Z"])
                    ).dt.tz_convert("Europe/Stockholm"),
                    "s": ["a"],
                }
            ),
            {"t": TIMESTAMP, "s": "string"},
            ["t"],
        ),
        # The same through a dictionary encoding of Arrow-backed timestamps.
        (
            pd.DataFrame(
                {
                    "t": pd.Series(
                        pd.arrays.ArrowExtensionArray(
                            pa.array(
                                [
                                    datetime.datetime(
                                        2045, 6, 1, tzinfo=datetime.timezone.utc
                                    )
                                ],
                                pa.timestamp("ns", "America/New_York"),
                            ).dictionary_encode()
                        )
                    ),
                    "s": ["a"],
                }
            ),
            {"t": TIMESTAMP, "s": "string"},
            ["t"],
        ),
        # A key at a historical offset of -00:44:30, which str() writes as the timezone implementation has it.
        (
            pd.DataFrame(
                {
                    "t": pd.Series(
                        pd.to_datetime(["1971-06-01T00:00:00Z"])
                    ).dt.tz_convert("Africa/Monrovia"),
                    "s": ["a"],
                }
            ),
            {"t": TIMESTAMP, "s": "string"},
            ["t"],
        ),
    ],
)
def test_native_rows_fall_back_outside_what_they_reproduce(df, fields, primary_key):
    assert kafka_engine._native_rows(_feature_group(fields, primary_key), df) is None


def test_native_rows_leave_a_delete_without_its_key_columns_to_the_row_loop():
    fg = _feature_group({"id": "long", "s": "string"}, ["id"])
    df = pd.DataFrame({"s": ["a", "b"]})
    assert kafka_engine._native_rows(fg, df, primary_key_only=True) is None


@pytest.mark.parametrize(
    ("value", "avro_type", "complex_type"),
    [
        # fastavro refuses the str in a bytes field, which pyarrow would encode.
        (
            [{"b": b"abc"}, {"b": "def"}],
            _struct("s", {"b": _nullable("bytes")}),
            "struct<b:binary>",
        ),
        # fastavro refuses 1.9 for a long, which pyarrow would truncate.
        (
            [{"a": 1}, {"a": 1.9}],
            {"type": "map", "values": _nullable("long")},
            "map<string,bigint>",
        ),
        # A pandas object map column goes to fastavro whatever it holds: the typed map conversion
        # takes bytes for a string, True for a double, and a list of pairs for a map, all of which
        # fastavro refuses.
        (
            [{"a": "x"}, {"a": b"hello"}],
            {"type": "map", "values": _nullable("string")},
            "map<string,string>",
        ),
        (
            [{"a": 1.0}, {"a": True}],
            {"type": "map", "values": _nullable("double")},
            "map<string,double>",
        ),
        (
            [[("a", 1), ("a", 2)], {"a": 3}],
            {"type": "map", "values": _nullable("long")},
            "map<string,bigint>",
        ),
    ],
)
def test_native_rows_leave_values_pyarrow_coerces_to_fastavro(
    value, avro_type, complex_type
):
    fg = _feature_group(
        {"id": "long", "c": avro_type}, ["id"], complex_types={"c": complex_type}
    )
    df = pd.DataFrame({"id": [1, 2], "c": value})
    assert kafka_engine._native_rows(fg, df) is None


def test_native_rows_leave_naive_timestamps_in_an_array_to_fastavro():
    # fastavro writes them in the client's local time.
    fg = _feature_group(
        {"id": "long", "ts": _nullable(_array(TIMESTAMP))},
        ["id"],
        complex_types={"ts": "array<timestamp>"},
    )
    df = pd.DataFrame({"id": [1], "ts": [[datetime.datetime(2026, 1, 1, 19, 32)]]})
    assert kafka_engine._native_rows(fg, df) is None


@pytest.mark.parametrize(
    ("data", "item", "complex_type"),
    [
        ([1.0, 0.0, 1.0], "double", "array<double>"),
        ([True, False, True], "boolean", "array<boolean>"),
    ],
)
def test_native_rows_leave_masked_arrays_to_the_row_loop(data, item, complex_type):
    # pyarrow would encode the masked element's data, the row loop writes it as null.
    fg = _feature_group(
        {"id": "long", "a": _array(item)},
        ["id"],
        complex_types={"a": complex_type},
    )
    df = pd.DataFrame({"id": [1], "a": [np.ma.array(data, mask=[False, True, False])]})
    assert kafka_engine._native_rows(fg, df) is None
    unmasked = pd.DataFrame({"id": [1], "a": [np.array(data)]})
    assert _native_rows(fg, unmasked) == _fastavro_rows(fg, unmasked)


def test_native_rows_work_on_pandas_without_arrow_dtypes(monkeypatch):
    # pandas 1.5 added ArrowDtype.
    monkeypatch.delattr(pd, "ArrowDtype")
    fg = _feature_group({"id": "long"}, ["id"])
    assert len(_native_rows(fg, pd.DataFrame({"id": [1]}))) == 1


def test_a_multi_part_insert_keeps_a_producer_with_an_empty_queue(mocker):
    fg = _feature_group({"id": "long"}, ["id"])
    fg._multi_part_insert = True
    producer = mocker.MagicMock()
    producer.__len__.return_value = 0
    fg._kafka_producer = producer
    init = mocker.patch("hsfs.core.kafka_engine._init_kafka_resources")

    assert kafka_engine._get_kafka_resources(fg, {})[0] is producer
    init.assert_not_called()


def test_native_rows_write_the_date_of_each_datetime_in_its_own_timezone():
    # pyarrow would convert the second datetime to UTC first, which is December 31.
    df = pd.DataFrame(
        {
            "id": [1, 2],
            "day": pd.Series(
                [
                    datetime.datetime(2026, 1, 1, 0, 30, tzinfo=datetime.timezone.utc),
                    datetime.datetime(
                        2026,
                        1,
                        1,
                        0,
                        30,
                        tzinfo=datetime.timezone(datetime.timedelta(hours=2)),
                    ),
                ],
                dtype=object,
            ),
        }
    )
    fg = _feature_group({"id": "long", "day": DATE}, ["id"])

    assert _native_rows(fg, df) == _fastavro_rows(fg, df)


def test_native_rows_take_arrow_backed_nulls_and_maps():
    """The row loop cannot encode this frame: its nulls reach fastavro as pd.NA, and a map as a list of pairs.

    The native encoding of it is the row loop's encoding of the same values as Python objects.
    """
    n = [5, None, 7]
    tags = [["a", None], None, []]
    attrs = [{"k": 1}, None, {}]
    arrow_df = pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int64()),
            "n": pa.array(n, pa.int64()),
            "tags": pa.array(tags, pa.list_(pa.string())),
            "attrs": pa.array(
                [None if m is None else list(m.items()) for m in attrs],
                pa.map_(pa.string(), pa.int64()),
            ),
        }
    ).to_pandas(types_mapper=pd.ArrowDtype)
    python_df = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "n": pd.Series(n, dtype=object),
            "tags": tags,
            "attrs": attrs,
        }
    )
    fields = {
        "id": "long",
        "n": "long",
        "tags": _array("string"),
        "attrs": {"type": "map", "values": _nullable("long")},
    }
    fg = _feature_group(
        fields, ["id"], {"tags": "array<string>", "attrs": "map<string,bigint>"}
    )

    assert _native_rows(fg, arrow_df) == _fastavro_rows(fg, python_df)


def test_native_rows_disabled_by_environment(monkeypatch):
    df, fg = _pandas_empty()
    monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")

    assert kafka_engine._native_rows(fg, df) is None


def _produced(mocker, monkeypatch, fg, df, native, delete=False):
    """The records `_write_dataframe_kafka` (or `_delete_dataframe_kafka`) hands to the producer."""
    if not native:
        monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    producer = _RecordingProducer()
    mocker.patch("hsfs.core.kafka_engine._init_kafka_producer", return_value=producer)
    mocker.patch(
        "hsfs.core.kafka_engine._get_headers",
        return_value={"projectId": b"1", "onlineIngestionId": b"9"},
    )
    mocker.patch(
        "hsfs.core.kafka_engine._build_ack_callback_and_optional_progress_bar",
        return_value=(None, mocker.Mock()),
    )
    mocker.patch("hsfs.core.kafka_engine._wait_for_online_ingestion")
    engine = python.Engine()
    if delete:
        engine._delete_dataframe_kafka(fg, df, {})
    else:
        engine._write_dataframe_kafka(fg, df, {}, None)
    monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE", raising=False)
    return producer.records


def test_write_dataframe_kafka_produces_the_same_records(mocker, monkeypatch):
    df, fg = _pandas_primitives()
    # The first `alice` row is superseded by the second, so it goes to the offline table alone.
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    mocker.patch.object(
        python.Engine, "_mark_online_rows", return_value=[False, True, True, True]
    )

    native = _produced(mocker, monkeypatch, fg, df, native=True)
    fastavro = _produced(mocker, monkeypatch, fg, df, native=False)

    assert native == fastavro
    assert [headers.get("storage") for _, _, headers in native] == [
        b"0",
        None,
        None,
        None,
    ]


def test_delete_dataframe_kafka_produces_the_same_records(mocker, monkeypatch):
    df, fg = _pandas_complex()

    # Columns other than the primary key are ignored, as OnlineFS deletes by primary key.
    delete_df = df[["id", "tags"]]

    native = _produced(mocker, monkeypatch, fg, delete_df, native=True, delete=True)
    fastavro = _produced(mocker, monkeypatch, fg, delete_df, native=False, delete=True)

    assert native == fastavro
    assert len(native) == len(df)


# region producer

needs_producer = pytest.mark.skipif(
    not HAS_HOPSWORKS_NATIVE or not hasattr(hopsworks_native, "KafkaProducer"),
    reason="hopsworks-native has no Kafka producer on this platform",
)


@pytest.fixture
def kafka(mocker):
    """The mock cluster of librdkafka, which both producers are pointed at."""
    cluster = hopsworks_native._MockCluster(brokers=3)
    mocker.patch(
        "hsfs.core.kafka_engine._get_kafka_config",
        side_effect=lambda feature_store_id, write_options=None, engine="confluent": {
            "bootstrap.servers": cluster.bootstrap_servers,
            **(write_options or {}).get("kafka_producer_config", {}),
        },
    )
    mocker.patch(
        "hsfs.core.kafka_engine._get_headers",
        return_value={"projectId": b"1", "onlineIngestionId": b"9"},
    )
    mocker.patch("hsfs.core.kafka_engine._wait_for_online_ingestion")
    return cluster


def _written(cluster, monkeypatch, fg, write, native, expected):
    """The records `write(fg)` produces to a new topic, by partition in offset order, as (partition, key, value, headers)."""
    topic = f"topic_{uuid.uuid4().hex}"
    cluster.create_topic(topic, partitions=3)
    fg._online_topic_name = topic
    if not native:
        monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")
    try:
        write(fg)
    finally:
        monkeypatch.delenv("HOPSWORKS_DISABLE_NATIVE", raising=False)

    consumer = Consumer(
        {
            "bootstrap.servers": cluster.bootstrap_servers,
            "group.id": topic,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    records = []
    deadline = time.monotonic() + 30
    try:
        while len(records) < expected and time.monotonic() < deadline:
            message = consumer.poll(0.1)
            if message is not None and message.error() is None:
                records.append(
                    (
                        message.partition(),
                        message.offset(),
                        message.key(),
                        message.value(),
                        message.headers(),
                    )
                )
    finally:
        consumer.close()
    assert len(records) == expected
    return [(p, k, v, h) for p, _, k, v, h in sorted(records)]


@needs_producer
def test_native_producer_writes_the_records_confluent_kafka_writes(
    kafka, mocker, monkeypatch
):
    df, fg = _pandas_primitives()
    # The first `alice` row is superseded by the second, so it goes to the offline table alone.
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    mocker.patch.object(
        python.Engine, "_mark_online_rows", return_value=[False, True, True, True]
    )
    produce_native_rows = mocker.spy(kafka_engine, "_produce_native_rows")
    bars = []
    build_bar = kafka_engine._build_ack_callback_and_optional_progress_bar
    mocker.patch.object(
        kafka_engine,
        "_build_ack_callback_and_optional_progress_bar",
        side_effect=lambda **kwargs: bars.append(build_bar(**kwargs)) or bars[-1],
    )

    def write(fg):
        python.Engine()._write_dataframe_kafka(fg, df, {}, None)

    native = _written(kafka, monkeypatch, fg, write, native=True, expected=4)
    assert produce_native_rows.call_count == 1
    assert bars[0][1].n == 4
    confluent = _written(kafka, monkeypatch, fg, write, native=False, expected=4)

    assert native == confluent
    assert sorted(dict(headers).get("storage", b"") for _, _, _, headers in native) == [
        b"",
        b"",
        b"",
        b"0",
    ]


@needs_producer
def test_native_producer_leaves_out_rows_of_an_online_only_write(
    kafka, mocker, monkeypatch
):
    df, fg = _pandas_primitives()
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    mocker.patch.object(
        python.Engine, "_mark_online_rows", return_value=[False, True, True, True]
    )

    def write(fg):
        python.Engine()._write_dataframe_kafka(fg, df, {}, "online")

    native = _written(kafka, monkeypatch, fg, write, native=True, expected=3)
    confluent = _written(kafka, monkeypatch, fg, write, native=False, expected=3)

    assert native == confluent


@needs_producer
def test_native_producer_writes_the_delete_tombstones(kafka, mocker, monkeypatch):
    df, fg = _pandas_complex()
    delete_df = df[["id", "tags"]]
    produce_native_rows = mocker.spy(kafka_engine, "_produce_native_rows")

    def delete(fg):
        python.Engine()._delete_dataframe_kafka(fg, delete_df, {})

    native = _written(kafka, monkeypatch, fg, delete, native=True, expected=len(df))
    assert produce_native_rows.call_count == 1
    confluent = _written(kafka, monkeypatch, fg, delete, native=False, expected=len(df))

    assert native == confluent
    assert all(dict(headers)["operation"] == b"delete" for *_, headers in native)


@needs_producer
def test_native_producer_takes_the_fastavro_rows_of_a_multi_part_insert(
    kafka, mocker, monkeypatch
):
    df, fg = _pandas_primitives()
    first, second = df.iloc[:2], df.iloc[2:]
    prepare = kafka_engine._prepare_native_rows
    # The second part goes through the fastavro row loop, and the producer of the first part.
    mocker.patch.object(
        kafka_engine,
        "_prepare_native_rows",
        side_effect=lambda fg, df, primary_key_only=False: (
            None if df is second else prepare(fg, df, primary_key_only)
        ),
    )
    producers = mocker.spy(kafka_engine, "_init_kafka_producer")

    def write(fg):
        fg._multi_part_insert = True
        engine = python.Engine()
        engine._write_dataframe_kafka(fg, first, {}, None)
        engine._write_dataframe_kafka(fg, second, {}, None)
        fg.finalize_multi_part_insert()

    native = _written(kafka, monkeypatch, fg, write, native=True, expected=3)
    assert producers.call_count == 1
    assert kafka_engine._is_native_producer(producers.spy_return)
    confluent = _written(kafka, monkeypatch, fg, write, native=False, expected=3)

    assert native == confluent


@needs_producer
@pytest.mark.parametrize("native", [True, False])
def test_a_row_over_the_message_size_raises_what_confluent_kafka_produce_raises(
    kafka, monkeypatch, native
):
    fg = _feature_group({"id": "long", "text": "string"}, ["id"])
    fg._online_topic_name = f"too_large_{native}"
    kafka.create_topic(fg._online_topic_name)
    df = pd.DataFrame({"id": [1, 2], "text": ["x", "x" * 2000]})
    if not native:
        monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", "1")

    with pytest.raises(KafkaException) as raised:
        python.Engine()._write_dataframe_kafka(
            fg, df, {"kafka_producer_config": {"message.max.bytes": 1000}}, None
        )
    assert raised.value.args[0].code() == KafkaError.MSG_SIZE_TOO_LARGE
    if native:
        assert "maximum message size accepted by the broker" in str(raised.value)


@needs_producer
def test_ctrl_c_stops_the_wait_for_the_topic_metadata():
    interrupt = threading.Timer(0.3, _thread.interrupt_main)
    started = time.monotonic()
    interrupt.start()
    try:
        with pytest.raises(KeyboardInterrupt):
            hopsworks_native.KafkaProducer(
                {"bootstrap.servers": "127.0.0.1:1"}, "fg", metadata_timeout=10.0
            )
    finally:
        interrupt.cancel()
    assert time.monotonic() - started < 2


# Built in the test: pandas 1 cannot hold these columns, and parameters are made at collection.
@pytest.mark.parametrize(
    "make_column",
    [
        lambda: pd.Series(np.array(["10000-01-01"], dtype="datetime64[s]")),
        lambda: pd.Series(np.array(["0000-12-31"], dtype="datetime64[s]")),
        lambda: pd.Series(
            pd.arrays.ArrowExtensionArray(pa.array([2_932_897], pa.date32()))
        ),
    ],
    ids=["after 9999", "before 0001", "arrow date after 9999"],
)
@pytest.mark.parametrize("key", [False, True], ids=["feature", "primary key"])
def test_native_rows_leave_datetimes_python_cannot_hold_to_the_row_loop(
    make_column, key
):
    column = make_column()
    avro_type = DATE if isinstance(column.dtype, pd.ArrowDtype) else TIMESTAMP
    fg = _feature_group({"id": "long", "t": avro_type}, ["t"] if key else ["id"])
    df = pd.DataFrame({"id": [1], "t": column})

    assert kafka_engine._native_rows(fg, df) is None
    with pytest.raises((ValueError, OverflowError)):
        _fastavro_rows(fg, df)


@pytest.mark.skipif(not HAS_POLARS, reason="polars is not installed")
@pytest.mark.parametrize(
    ("dtype", "avro_type", "value"),
    [
        ("date", DATE, datetime.date(9999, 12, 31)),
        ("datetime", TIMESTAMP, datetime.datetime(9999, 12, 31)),
    ],
)
def test_native_rows_leave_polars_datetimes_python_cannot_hold_to_the_row_loop(
    dtype, avro_type, value
):
    fg = _feature_group({"id": "long", "t": avro_type}, ["id"])
    column = pl.Series("t", [value]) + datetime.timedelta(days=1)
    df = pl.DataFrame({"id": [1], "t": column})

    assert kafka_engine._native_rows(fg, df) is None
    # Some polars versions raise it inside their own PanicException, a BaseException.
    with pytest.raises(BaseException, match="year 10000 is out of range"):
        _fastavro_rows(fg, df)
    in_range = pl.DataFrame({"id": [1], "t": [value]})
    assert _native_rows(fg, in_range) == _fastavro_rows(fg, in_range)


@needs_producer
def test_confluent_kafka_produces_for_a_configuration_with_a_callback(
    kafka, mocker, monkeypatch
):
    df, fg = _pandas_primitives()
    produce_native_rows = mocker.spy(kafka_engine, "_produce_native_rows")
    options = {"kafka_producer_config": {"error_cb": lambda error: None}}

    def write(fg):
        python.Engine()._write_dataframe_kafka(fg, df, options, None)

    native = _written(kafka, monkeypatch, fg, write, native=True, expected=3)
    assert produce_native_rows.call_count == 0
    confluent = _written(kafka, monkeypatch, fg, write, native=False, expected=3)

    assert native == confluent


@needs_producer
@pytest.mark.parametrize(
    ("switch", "encoded", "native_producer"),
    [("produce", True, False), ("encode", False, True)],
)
def test_a_part_turned_off_leaves_the_other_on(
    kafka, mocker, monkeypatch, switch, encoded, native_producer
):
    df, fg = _pandas_primitives()
    prepare = mocker.spy(kafka_engine, "_prepare_native_rows")
    producers = mocker.spy(kafka_engine, "_init_kafka_producer")

    def write_with_switch(fg):
        monkeypatch.setenv("HOPSWORKS_DISABLE_NATIVE", switch)
        python.Engine()._write_dataframe_kafka(fg, df, {}, None)

    def write(fg):
        python.Engine()._write_dataframe_kafka(fg, df, {}, None)

    native = _written(kafka, monkeypatch, fg, write_with_switch, True, expected=3)
    assert (prepare.spy_return is not None) == encoded
    assert kafka_engine._is_native_producer(producers.spy_return) == native_producer
    python_only = _written(kafka, monkeypatch, fg, write, native=False, expected=3)

    assert native == python_only
