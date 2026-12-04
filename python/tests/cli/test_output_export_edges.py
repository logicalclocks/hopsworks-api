"""Output helpers: exact JSON encoding of mixed cells, export destinations, and parquet schemas from declared types."""

from __future__ import annotations

import json
import os
import stat
from decimal import Decimal

import click
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hopsworks.cli import output
from hsfs.training_dataset_feature import TrainingDatasetFeature


def test_tags_of_an_entity_without_tags_are_empty():
    assert output.read_tags(object()) == {}


def test_json_mode_silences_warnings(capsys, monkeypatch):
    monkeypatch.setattr(output, "JSON_MODE", True)
    output.warn("careful %s", "now")
    assert capsys.readouterr().err == ""


def test_printed_json_records_convert_nested_mapping_values(capsys, monkeypatch):
    monkeypatch.setattr(output, "JSON_MODE", True)
    frame = pd.DataFrame({"attrs": [{"n": np.int64(3), "x": np.float64("nan")}]})
    output.print_frame(frame)
    assert json.loads(capsys.readouterr().out) == [{"attrs": {"n": 3, "x": None}}]


def test_exported_json_encodes_mixed_object_cells_exactly(tmp_path):
    seconds = pd.Series(pd.to_datetime(["1970-01-01 00:00:02"] * 5)).astype(
        "datetime64[s]"
    )
    frame = pd.DataFrame(
        {
            "v": [Decimal("1.50"), np.int64(2), float("inf"), b"hi", {"k": [1, None]}],
            "t": seconds,
        }
    )
    path = tmp_path / "out.jsonl"
    output.write_dataframe(frame, str(path))
    assert path.read_text().splitlines() == [
        '{"v":1.50,"t":2000}',
        '{"v":2,"t":2000}',
        '{"v":null,"t":2000}',
        '{"v":"hi","t":2000}',
        '{"v":{"k":[1,null]},"t":2000}',
    ]


def test_an_empty_json_lines_export_is_an_empty_file(tmp_path):
    path = tmp_path / "out.jsonl"
    output.write_dataframe(
        pd.DataFrame({"id": pd.Series([], dtype="int64")}), str(path)
    )
    assert path.read_text() == ""


def test_a_file_url_replaces_the_destination_and_keeps_its_mode(tmp_path):
    path = tmp_path / "out.csv"
    path.write_text("old\n")
    path.chmod(0o640)
    output.write_dataframe(pd.DataFrame({"id": [7]}), f"file://{path}")
    assert path.read_text() == "id\n7\n"
    if os.name != "nt":  # Windows has no POSIX file modes.
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o640
    assert [p.name for p in tmp_path.iterdir()] == ["out.csv"]


def test_an_unsupported_extension_is_refused(tmp_path):
    with pytest.raises(click.BadParameter, match="Unsupported output format: .txt"):
        output.write_dataframe(pd.DataFrame({"id": [1]}), str(tmp_path / "out.txt"))


def test_an_empty_parquet_export_keeps_the_frame_schema_without_declarations(tmp_path):
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        pd.DataFrame({"id": [1], "name": ["a"]}), str(path), empty=True
    )
    table = pq.read_table(path)
    assert table.num_rows == 0
    assert table.schema.field("id").type == pa.int64()
    assert table.schema.field("name").type == pa.string()


def test_declared_types_fill_an_empty_parquet_schema_where_the_sdk_can_convert_them(
    tmp_path,
):
    """An unconvertible declared type keeps the inferred type, and a declared timestamp keeps the frame's unit and zone."""
    frame = pd.DataFrame(
        {
            "ts": pd.to_datetime(["2026-01-01"], utc=True),
            "shape": [None],
            "n": [1.0],
        }
    )
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        frame,
        str(path),
        empty=True,
        parquet_features=lambda: [
            TrainingDatasetFeature("ts", "timestamp"),
            TrainingDatasetFeature("shape", "geometry"),
            TrainingDatasetFeature("n", "bigint"),
        ],
    )
    schema = pq.read_schema(path)
    assert schema.field("ts").type == pa.timestamp("ns", tz="UTC")
    assert schema.field("shape").type == pa.null()
    assert schema.field("n").type == pa.int64()


def test_a_populated_struct_keeps_its_field_names_and_values(tmp_path):
    """The SDK declares struct fields in lower case, which the data need not use."""
    frame = pd.DataFrame({"details": [{"CustomerID": 7}, {"CustomerID": 8}]})
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        frame,
        str(path),
        parquet_features=lambda: [
            TrainingDatasetFeature("details", "struct<CustomerID:bigint>")
        ],
    )
    assert pq.read_table(path).column("details").to_pylist() == [
        {"CustomerID": 7},
        {"CustomerID": 8},
    ]


def test_only_the_null_fields_of_a_struct_take_their_declared_type(tmp_path):
    frame = pd.DataFrame({"details": [{"CustomerID": 7, "Note": None}]})
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        frame,
        str(path),
        parquet_features=lambda: [
            TrainingDatasetFeature("details", "struct<CustomerID:bigint,Note:string>")
        ],
    )
    table = pq.read_table(path)
    assert table.schema.field("details").type == pa.struct(
        [("CustomerID", pa.int64()), ("Note", pa.string())]
    )
    assert table.column("details").to_pylist() == [{"CustomerID": 7, "Note": None}]


def test_a_map_read_as_key_value_pairs_takes_its_declared_type(tmp_path):
    """Arrow Flight reads a map into pandas as a list of pairs, which Arrow cannot infer."""
    frame = pd.DataFrame({"id": [1], "colors": [[("red", 7), ("blue", 9)]]})
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        frame,
        str(path),
        parquet_features=lambda: [
            TrainingDatasetFeature("id", "bigint"),
            TrainingDatasetFeature("colors", "map<string,int>"),
        ],
    )
    table = pq.read_table(path)
    assert table.schema.field("colors").type == pa.map_(pa.string(), pa.int32())
    assert table.column("colors").to_pylist() == [[("red", 7), ("blue", 9)]]
