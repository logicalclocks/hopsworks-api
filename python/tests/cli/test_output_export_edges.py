"""Output helpers: exact JSON encoding of mixed cells, export destinations, and parquet schemas from declared types."""

from __future__ import annotations

import csv
import io
import json
import os
import stat
from decimal import Decimal
from types import SimpleNamespace

import click
import fsspec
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


def test_a_file_url_writes_over_the_destination_and_keeps_its_mode(tmp_path):
    path = tmp_path / "out.csv"
    path.write_text("old\n")
    path.chmod(0o640)
    inode = os.stat(path).st_ino
    output.write_dataframe(pd.DataFrame({"id": [7]}), f"file://{path}")
    assert path.read_text() == "id\n7\n"
    # The same file, so its ACL and owner stay too.
    assert os.stat(path).st_ino == inode
    if os.name != "nt":  # Windows has no POSIX file modes.
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o640
    assert [p.name for p in tmp_path.iterdir()] == ["out.csv"]


@pytest.mark.parametrize("ext", ["parquet", "csv", "json", "jsonl"])
def test_overwriting_a_small_export_needs_only_one_disk_write(
    tmp_path, monkeypatch, ext
):
    frame = pd.DataFrame({"n": [2, 1]})
    expected = tmp_path / f"reference.{ext}"
    output.write_dataframe(frame, str(expected))
    path = tmp_path / f"actual.{ext}"
    path.write_bytes(b"previous contents" * 1000)
    inode = path.stat().st_ino

    def unexpected_disk_copy(*args, **kwargs):
        pytest.fail("the encoded file was written to disk and copied a second time")

    monkeypatch.setattr(output.shutil, "copyfile", unexpected_disk_copy)
    output.write_dataframe(frame, str(path))
    assert path.read_bytes() == expected.read_bytes()
    assert path.stat().st_ino == inode


def test_failed_parquet_overwrite_preserves_original_after_staging_spills_to_disk(
    tmp_path, monkeypatch
):
    path = tmp_path / "existing.parquet"
    path.write_bytes(b"previous contents")
    monkeypatch.setattr(output, "_LOCAL_EXPORT_BUFFER_BYTES", 64, raising=False)

    def fail(frame, staged, **kwargs):
        if hasattr(staged, "write"):
            staged.write(b"x" * 1024)
        else:
            staged.write_bytes(b"x" * 1024)
        assert path.read_bytes() == b"previous contents"
        raise ValueError("encoding failed")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail)
    with pytest.raises(click.ClickException, match="encoding failed"):
        output.write_dataframe(pd.DataFrame({"n": [1]}), str(path))
    assert path.read_bytes() == b"previous contents"
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("partial_copy", [False, True])
def test_spilled_parquet_preserves_bytes_and_links_on_short_filesystem_copies(
    tmp_path, monkeypatch, partial_copy
):
    frame = pd.DataFrame({"n": range(1000)})
    expected = tmp_path / "reference.parquet"
    output.write_dataframe(frame, str(expected))
    path = tmp_path / "current.parquet"
    path.write_bytes(b"old" * 10000)
    alias = tmp_path / "linked.parquet"
    os.link(path, alias)
    monkeypatch.setattr(output, "_LOCAL_EXPORT_BUFFER_BYTES", 64)

    def short_copy(src, dst, size):
        if os.lseek(src, 0, os.SEEK_CUR) >= 1024:
            raise OSError("filesystem stopped supporting the optimized copy")
        return os.write(dst, os.read(src, min(256, size)))

    if partial_copy:
        monkeypatch.setattr(os, "copy_file_range", short_copy, raising=False)
    output.write_dataframe(frame, str(path))
    assert alias.read_bytes() == expected.read_bytes()
    assert path.samefile(alias)


def test_large_overwrite_stages_only_bytes_beyond_the_memory_limit(
    tmp_path, monkeypatch
):
    destination = tmp_path / "existing.parquet"
    destination.write_bytes(b"old")
    disk_writes = []
    open_temporary = output.tempfile.TemporaryFile

    def tracked_file(*args, **kwargs):
        stream = open_temporary(*args, **kwargs)
        write = stream.write

        def count(data):
            disk_writes.append(len(data))
            return write(data)

        stream.write = count
        return stream

    monkeypatch.setattr(output.tempfile, "TemporaryFile", tracked_file)
    monkeypatch.setattr(output, "_LOCAL_EXPORT_BUFFER_BYTES", 64)
    with output._export_destination(str(destination), ".parquet") as staged:
        staged.write(b"x" * 50)
        staged.write(b"y" * 50)
        assert destination.read_bytes() == b"old"
    assert destination.read_bytes() == b"x" * 50 + b"y" * 50
    assert sum(disk_writes) == 36


def test_overwrite_supports_seeks_across_the_memory_limit(tmp_path, monkeypatch):
    dest = tmp_path / "seek.parquet"
    dest.touch()
    monkeypatch.setattr(output, "_LOCAL_EXPORT_BUFFER_BYTES", 8)
    with output._export_destination(str(dest), ".parquet") as staged:
        staged.seek(10)
        staged.write(b"abc")
        assert staged.seek(-8, os.SEEK_CUR) == 5
        staged.write(b"12345")
        assert staged.seek(-1, os.SEEK_END) == 12
        staged.write(b"z")
        staged.seek(0)
    assert dest.read_bytes() == b"\x00" * 5 + b"12345abz"


def _disk(free: int, total: int = 10**12):
    usage = SimpleNamespace(total=total, used=total - free, free=free)
    return lambda path: usage


@pytest.mark.parametrize("suffix", [".csv", ".json", ".parquet"])
def test_an_overwrite_the_disk_cannot_hold_keeps_the_previous_file(
    tmp_path, monkeypatch, suffix
):
    """A file written over in place is truncated first, so the room is checked while it is intact."""
    path = tmp_path / f"existing{suffix}"
    path.write_bytes(b"previous")
    monkeypatch.setattr(output.shutil, "disk_usage", _disk(free=16))
    frame = pd.DataFrame({"n": range(1000)})
    with pytest.raises(click.ClickException, match="is unchanged"):
        output.write_dataframe(frame, str(path))
    assert path.read_bytes() == b"previous"
    assert list(tmp_path.iterdir()) == [path]


def test_an_overwrite_over_the_file_size_limit_keeps_the_previous_file(
    tmp_path, monkeypatch
):
    resource = pytest.importorskip("resource")
    path = tmp_path / "existing.csv"
    path.write_bytes(b"previous")
    monkeypatch.setattr(
        resource, "getrlimit", lambda kind: (64, resource.RLIM_INFINITY)
    )
    with pytest.raises(click.ClickException, match="file size limit of 64 bytes"):
        output.write_dataframe(pd.DataFrame({"n": range(1000)}), str(path))
    assert path.read_bytes() == b"previous"


@pytest.mark.parametrize(
    ("previous", "disk"),
    [
        # The new export takes no more room than the file it replaces.
        (b"x" * 10_000, _disk(free=0)),
        # A filesystem that reports no capacity, as some FUSE mounts do.
        (b"previous", _disk(free=0, total=0)),
    ],
    ids=["no-larger", "unknown-capacity"],
)
def test_an_overwrite_is_written_where_the_room_is_known_or_not_needed(
    tmp_path, monkeypatch, previous, disk
):
    path = tmp_path / "existing.csv"
    path.write_bytes(previous)
    monkeypatch.setattr(output.shutil, "disk_usage", disk)
    output.write_dataframe(pd.DataFrame({"n": [1, 2]}), str(path))
    assert path.read_text().splitlines() == ["n", "1", "2"]


@pytest.mark.parametrize("rows", [2, 3])
def test_a_csv_export_writes_the_nested_cells_of_columns_of_one_name(tmp_path, rows):
    frame = pd.DataFrame(
        [[n, [n, n + 1], n * 10] for n in range(rows)], columns=["v", "v", "w"]
    )
    path = tmp_path / "out.csv"
    output.write_dataframe(frame, str(path))
    with path.open(newline="") as stream:
        assert list(csv.reader(stream)) == [
            ["v", "v", "w"],
            *([str(n), f"[{n},{n + 1}]", str(n * 10)] for n in range(rows)),
        ]


@pytest.mark.skipif(not hasattr(os, "setxattr"), reason="needs extended attributes")
def test_an_export_keeps_the_extended_attributes_of_the_file_it_writes_over(tmp_path):
    # A POSIX ACL is one of them, as `system.posix_acl_access`.
    path = tmp_path / "out.csv"
    path.write_text("old\n")
    try:
        os.setxattr(path, "user.hops", b"kept")
    except OSError:
        pytest.skip("the file system has no user extended attributes")
    output.write_dataframe(pd.DataFrame({"id": [7]}), str(path))
    assert os.getxattr(path, "user.hops") == b"kept"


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


@pytest.mark.parametrize(
    ("declared", "pairs", "arrow_type"),
    [
        (
            "map<string,int>",
            [("red", 7), ("blue", 9)],
            pa.map_(pa.string(), pa.int32()),
        ),
        ("map<string,string>", [("red", "a")], pa.map_(pa.string(), pa.string())),
        ("map<int,int>", [(1, 2)], pa.map_(pa.int32(), pa.int32())),
    ],
)
def test_a_map_read_as_key_value_pairs_takes_its_declared_type(
    tmp_path, declared, pairs, arrow_type
):
    """Arrow Flight reads a map into pandas as a list of pairs, which Arrow infers as no map."""
    frame = pd.DataFrame({"id": [1], "colors": [pairs]})
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        frame,
        str(path),
        parquet_features=lambda: [
            TrainingDatasetFeature("id", "bigint"),
            TrainingDatasetFeature("colors", declared),
        ],
    )
    table = pq.read_table(path)
    assert table.schema.field("colors").type == arrow_type
    assert table.column("colors").to_pylist() == [pairs]


def test_a_list_of_timestamps_keeps_the_unit_of_its_values(tmp_path):
    moment = np.datetime64("2026-03-17T07:00:00.000", "ms")
    frame = pd.DataFrame({"times": [np.array([moment])], "note": [None]})
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        frame,
        str(path),
        parquet_features=lambda: [
            TrainingDatasetFeature("times", "array<timestamp>"),
            TrainingDatasetFeature("note", "string"),
        ],
    )
    assert pq.read_table(path).column("times").to_pylist() == [
        [pd.Timestamp(moment).to_pydatetime()]
    ]


@pytest.mark.parametrize("dtype", ["float32", "Float32"])
@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
def test_an_exported_float32_keeps_its_shortest_digits(tmp_path, dtype, suffix):
    frame = pd.DataFrame(
        {"x": pd.array([0.1, None], dtype=dtype), "y": [0.1, 0.30000000000000004]}
    )
    path = tmp_path / f"out{suffix}"
    output.write_dataframe(frame, str(path))
    written = path.read_text()
    assert '"x":0.1,' in written and '"x":null' in written
    assert "0.30000000000000004" in written


# A vector longer than NumPy prints in full.
LONG = np.arange(1100, dtype=np.float32) / 10


def _vectors() -> pd.DataFrame:
    """Float32 embeddings as the SDK reads them offline: NumPy arrays in an object column."""
    return pd.DataFrame(
        {"id": [1, 2], "emb": [np.array([0.1, 0.2], dtype=np.float32), LONG]}
    )


def _json_records(path, **kwargs):
    text = path.read_text()
    if path.suffix == ".jsonl":
        return [json.loads(line, **kwargs) for line in text.splitlines()]
    return json.loads(text, **kwargs)


@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
def test_an_exported_float32_vector_keeps_its_shortest_digits(tmp_path, suffix):
    path = tmp_path / f"out{suffix}"
    frame = _vectors()
    edges = [0.1, -0.0, np.finfo(np.float32).max, np.inf, -np.inf, np.nan]
    frame.loc[len(frame)] = [3, np.array(edges, dtype=np.float32)]
    output.write_dataframe(frame, str(path))

    rows = _json_records(path, parse_float=Decimal, parse_constant=pytest.fail)
    assert rows[0]["emb"] == [Decimal("0.1"), Decimal("0.2")]
    assert rows[1]["emb"] == [Decimal(str(value)) for value in LONG]
    assert rows[2]["emb"] == [
        Decimal("0.1"),
        Decimal("-0.0"),
        Decimal("3.4028235e38"),
        None,
        None,
        None,
    ]
    assert rows[2]["emb"][1].is_signed()


@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
def test_integer_vectors_preserve_unsigned_range_empty_and_missing(tmp_path, suffix):
    dtype = pa.list_(pa.uint64())
    vectors = pa.array([[2**64 - 1, 0], [], None, [2**53 + 1]], type=dtype)
    frame = pa.table({"ids": vectors}).to_pandas()
    path = tmp_path / f"rows{suffix}"
    output.write_dataframe(frame, str(path))

    rows = _json_records(path)
    assert [row["ids"] for row in rows] == [[2**64 - 1, 0], [], None, [2**53 + 1]]
    assert type(rows[0]["ids"][0]) is int


@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
def test_categorical_json_preserves_labels_nulls_and_exact_numbers(tmp_path, suffix):
    city = 'Göteborg, "centrum"\n'
    frame = pd.DataFrame(
        {
            "city": pd.Categorical.from_codes([1, -1, 0], ["null", city, "unused"]),
            "id": pd.array([2**53 + 1, None, 2**64 - 1], dtype="UInt64"),
            "ratio": [-0.0, float("inf"), np.nextafter(1.0, 2.0)],
        }
    )
    path = tmp_path / f"rows{suffix}"
    output.write_dataframe(frame, str(path))

    rows = _json_records(path, parse_float=Decimal, parse_constant=pytest.fail)
    assert rows == [
        {"city": city, "id": 2**53 + 1, "ratio": Decimal("-0.0")},
        {"city": None, "id": None, "ratio": None},
        {"city": "null", "id": 2**64 - 1, "ratio": Decimal("1.0000000000000002")},
    ]
    assert rows[0]["ratio"].is_signed()


def test_a_printed_float32_vector_keeps_its_shortest_digits(capsys, monkeypatch):
    monkeypatch.setattr(output, "JSON_MODE", True)
    output.print_frame(_vectors())
    assert json.loads(capsys.readouterr().out)[0]["emb"] == [0.1, 0.2]


def test_a_csv_export_writes_each_vector_whole_as_json(tmp_path):
    path = tmp_path / "out.csv"
    output.write_dataframe(_vectors(), str(path))
    cells = pd.read_csv(path)["emb"]
    assert json.loads(cells[0]) == [0.1, 0.2]
    assert json.loads(cells[1]) == [float(str(value)) for value in LONG]


def test_csv_keeps_rows_and_quotes_when_nested_values_start_mid_file(tmp_path):
    count = 8200
    values = [None] * count
    values[8191:8194] = [[], {"label": 'a,"quoted"\nvalue'}, [2**53 + 1]]
    notes = [""] * count
    notes[8192] = 'two lines\nand a "quote"'
    frame = pd.DataFrame({"id": range(count), "nested": values, "note": notes})
    path = tmp_path / "rows.csv"
    output.write_dataframe(frame, str(path))

    with path.open(encoding="utf-8", newline="") as stream:
        reader = csv.DictReader(stream)
        assert reader.fieldnames == ["id", "nested", "note"]
        rows = list(reader)
    assert [int(row["id"]) for row in rows] == list(range(count))
    assert [row["nested"] for row in rows[:8191]] == [""] * 8191
    assert [json.loads(row["nested"]) for row in rows[8191:8194]] == values[8191:8194]
    assert [row["note"] for row in rows] == notes


@pytest.mark.parametrize("arrow_backed", [False, True], ids=["pandas", "arrow"])
def test_csv_preserves_nested_binary_values(tmp_path, arrow_backed):
    binary = bytes.fromhex("ff 8a")
    values = [[binary, b"hello", b"", None], None]
    details = [{"payload": binary, "label": "ff8a"}, None]
    frame = pd.DataFrame({"values": values, "details": details})
    if arrow_backed:
        frame = pa.Table.from_pandas(frame).to_pandas(types_mapper=pd.ArrowDtype)

    path = tmp_path / "rows.csv"
    output.write_dataframe(frame, str(path))
    cells = pd.read_csv(path)
    encoded, *rest = json.loads(cells.loc[0, "values"])
    assert bytes(encoded) == binary
    assert rest == [list(b"hello"), [], None]
    assert json.loads(cells.loc[0, "details"]) == {
        "payload": [255, 138],
        "label": "ff8a",
    }
    assert cells.iloc[1].isna().all()


def test_a_csv_export_writes_arrow_backed_nested_values_as_json(tmp_path):
    """A Parquet file read with the pyarrow backend keeps lists and structs as Arrow types."""
    vectors = pa.array([[0.5, 0.25], None], pa.list_(pa.float32()))
    details = pa.array([{"x": 1}, None], pa.struct([("x", pa.int64())]))
    frame = pd.DataFrame(
        {
            "emb": pd.Series(vectors, dtype=pd.ArrowDtype(vectors.type)),
            "details": pd.Series(details, dtype=pd.ArrowDtype(details.type)),
        }
    )
    path = tmp_path / "out.csv"
    output.write_dataframe(frame, str(path))
    cells = pd.read_csv(path)
    assert json.loads(cells["emb"][0]) == [0.5, 0.25]
    assert json.loads(cells["details"][0]) == {"x": 1}
    assert cells[["emb", "details"]].iloc[1].isna().all()


def test_integers_past_what_floats_hold_stay_floats(tmp_path, capsys):
    frame = pd.DataFrame({"id": [2.0**53, np.nan]})
    path = tmp_path / "out.parquet"
    output.write_dataframe(
        frame,
        str(path),
        parquet_features=lambda: [TrainingDatasetFeature("id", "bigint")],
    )
    assert pq.read_table(path).schema.field("id").type == pa.float64()
    assert "id holds integers past 2**53" in capsys.readouterr().err


def test_parquet_preserves_text_columns_and_omits_the_dataframe_index(tmp_path):
    frame = pd.DataFrame(
        {
            "tag": ["", None, 'Göteborg, "centrum"'],
            "status": pd.array(["ready", None, "ready"], dtype="string"),
        },
        index=pd.Index([5, 0, 3], name="offset"),
    )
    path = tmp_path / "strings.parquet"
    output.write_dataframe(
        frame,
        str(path),
        parquet_features=lambda: [
            TrainingDatasetFeature(name, "string") for name in frame.columns
        ],
    )
    pd.testing.assert_frame_equal(pd.read_parquet(path), frame.reset_index(drop=True))


def test_an_export_keeps_the_inferred_types_when_the_declared_ones_cannot_be_read(
    tmp_path, capsys
):
    def unreadable():
        raise RuntimeError("no training dataset")

    path = tmp_path / "out.parquet"
    output.write_dataframe(
        pd.DataFrame({"id": [1]}), str(path), empty=True, parquet_features=unreadable
    )
    assert pq.read_schema(path).field("id").type == pa.int64()
    assert "no training dataset" in capsys.readouterr().err


def test_a_csv_export_to_a_storage_url_keeps_its_line_ends(tmp_path):
    """On Windows a text stream would turn the CRLF that pandas writes into CR CR LF."""
    frame = pd.DataFrame({"id": [1, 2], "note": ["one\nline", "two"]})
    url = f"memory://{tmp_path.name}/notes.csv"
    output.write_dataframe(frame, url)
    written = fsspec.filesystem("memory").cat(url)
    assert b"\r\r" not in written
    assert pd.read_csv(io.BytesIO(written)).equals(frame)


def test_an_export_over_a_hard_linked_file_updates_every_name(tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("old\n")
    other = tmp_path / "current.csv"
    os.link(path, other)
    output.write_dataframe(pd.DataFrame({"a": [1]}), str(path))
    assert path.read_text() == other.read_text() == "a\n1\n"
    assert path.samefile(other)


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="needs a FIFO")
def test_an_export_to_a_fifo_writes_into_it(tmp_path):
    import threading

    path = tmp_path / "events.csv"
    os.mkfifo(path)
    read = []
    reader = threading.Thread(target=lambda: read.append(path.read_bytes()))
    reader.start()
    output.write_dataframe(pd.DataFrame({"a": [1]}), str(path))
    reader.join(30)
    assert read == [b"a\n1\n"]
    assert stat.S_ISFIFO(os.stat(path).st_mode)


@pytest.mark.skipif(
    os.name == "nt" or os.geteuid() == 0, reason="needs POSIX modes and a non-root user"
)
def test_a_read_only_destination_is_refused(tmp_path):
    path = tmp_path / "out.csv"
    path.write_text("old\n")
    path.chmod(0o444)
    with pytest.raises(click.ClickException, match="is read-only"):
        output.write_dataframe(pd.DataFrame({"a": [1]}), str(path))
    assert path.read_text() == "old\n"


@pytest.mark.skipif(
    os.name == "nt" or os.geteuid() == 0, reason="needs POSIX modes and a non-root user"
)
def test_a_writable_file_in_a_read_only_directory_is_written(tmp_path):
    directory = tmp_path / "shared"
    directory.mkdir()
    path = directory / "out.csv"
    path.write_text("old\n")
    directory.chmod(0o555)
    try:
        output.write_dataframe(pd.DataFrame({"a": [1]}), str(path))
    finally:
        directory.chmod(0o755)
    assert path.read_text() == "a\n1\n"


def test_whole_millisecond_times_take_the_fast_json_encoder(tmp_path):
    frame = pd.DataFrame(
        {
            "x": [0.1, 2.5],
            "at": pd.to_datetime(["2026-03-17 07:00:00.123", None], utc=True),
            "took": pd.to_timedelta(["1500ms", "2s"]),
            "fine": pd.to_datetime(["2026-03-17 07:00:00.123456", None]),
        }
    )
    whole = output._with_whole_millis(frame)
    assert output._column_kinds(whole.drop(columns="fine")) == {"f", "i"}
    path = tmp_path / "out.json"
    output.write_dataframe(frame, str(path))
    assert path.read_text() == (
        '[{"x":0.1,"at":1773730800123,"took":1500,"fine":1773730800123.456000},'
        '{"x":2.5,"at":null,"took":2000,"fine":null}]'
    )


@pytest.mark.parametrize(
    ("suffix", "written"),
    [
        (".json", "[{0},{1}]"),
        (".jsonl", "{0}\n{1}\n"),
    ],
)
def test_arrow_backed_times_are_written_as_epoch_milliseconds(
    tmp_path, suffix, written
):
    def arrow(values, arrow_type):
        return pd.Series(pa.array(values, arrow_type), dtype=pd.ArrowDtype(arrow_type))

    frame = pd.DataFrame(
        {
            "at": arrow([1000, None], pa.timestamp("ms", tz="UTC")),
            "took": arrow([1_500_000, None], pa.duration("us")),
            "fine": arrow([1_000_000_001, None], pa.timestamp("ns")),
            "day": arrow([19723, None], pa.date32()),
            "day64": arrow([1704067200000, None], pa.date64()),
        }
    )
    path = tmp_path / f"out{suffix}"
    output.write_dataframe(frame, str(path))
    assert path.read_text() == written.format(
        '{"at":1000,"took":1500,"fine":1000.000001,'
        '"day":1704067200000,"day64":1704067200000}',
        '{"at":null,"took":null,"fine":null,"day":null,"day64":null}',
    )


@pytest.mark.skipif(
    int(pd.__version__.split(".")[0]) < 2, reason="pandas 1 reads no Arrow-backed frame"
)
def test_arrow_backed_dates_read_from_parquet_are_written_as_epoch_milliseconds(
    tmp_path,
):
    pq.write_table(
        pa.table({"day": pa.array([19723, None], pa.date32())}), tmp_path / "in.parquet"
    )
    frame = pd.read_parquet(tmp_path / "in.parquet", dtype_backend="pyarrow")
    path = tmp_path / "out.jsonl"
    output.write_dataframe(frame, str(path))
    assert path.read_text() == '{"day":1704067200000}\n{"day":null}\n'


@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
def test_an_export_converts_one_chunk_at_a_time_and_writes_what_a_whole_conversion_does(
    tmp_path, monkeypatch, suffix
):
    """Chunks that differ in which conversion applies still write each value as the whole frame does."""
    frame = pd.DataFrame(
        {
            "x": pd.array([0.1, 0.2, None, 0.3, 0.4], dtype="float32"),
            "at": pd.to_datetime(
                [
                    "2026-03-17 07:00:00.000000",
                    "2026-03-17 07:00:00.001000",
                    "2026-03-17 07:00:00.000001",
                    None,
                    "2026-03-17 07:00:00.002000",
                ]
            ),
            "maybe": [None, None, 0.1 + 0.2, None, 2.5],
        }
    )
    whole = tmp_path / f"whole{suffix}"
    output.write_dataframe(frame, str(whole))
    converted = []
    monkeypatch.setattr(output, "_CHUNK_ROWS", 2)
    millis = output._with_whole_millis
    monkeypatch.setattr(
        output,
        "_with_whole_millis",
        lambda chunk: converted.append(len(chunk)) or millis(chunk),
    )
    chunked = tmp_path / f"chunked{suffix}"
    output.write_dataframe(frame, str(chunked))
    assert converted == [2, 2, 1]
    assert chunked.read_text() == whole.read_text()


def test_only_the_columns_that_need_it_are_encoded_value_by_value(
    tmp_path, monkeypatch
):
    frame = pd.DataFrame(
        {
            "id": [1, 2],
            "name": ["a", None],
            "x": [0.1 + 0.2, float("nan")],
            "price": [Decimal("1.10"), None],
            "fine": pd.to_datetime(["2026-03-17 07:00:00.123456", None]),
        }
    )
    encoded = []
    exact = output._exact_json
    monkeypatch.setattr(
        output, "_exact_json", lambda value: encoded.append(value) or exact(value)
    )
    path = tmp_path / "out.json"
    output.write_dataframe(frame, str(path))
    assert encoded == [Decimal("1.10"), None]
    assert path.read_text() == (
        '[{"id":1,"name":"a","x":0.30000000000000004,"price":1.10,'
        '"fine":1773730800123.456000},'
        '{"id":2,"name":null,"x":null,"price":null,"fine":null}]'
    )


def test_python_dates_of_any_year_are_written_as_epoch_milliseconds(tmp_path):
    """An end-of-time day such as 9999-12-31 is outside the times pandas 1 holds."""
    from datetime import date, datetime, timedelta, timezone

    frame = pd.DataFrame(
        {
            "at": pd.Series(
                [
                    date(9999, 12, 31),
                    date(1, 1, 1),
                    datetime(9999, 12, 31, 1, 2, 3, 456789),
                    datetime(2024, 1, 2, 12, tzinfo=timezone(timedelta(hours=2))),
                ],
                dtype=object,
            )
        }
    )
    path = tmp_path / "out.jsonl"
    output.write_dataframe(frame, str(path))
    assert path.read_text().splitlines() == [
        '{"at":253402214400000}',
        '{"at":-62135596800000}',
        '{"at":253402218123456.789}',
        '{"at":1704189600000}',
    ]


def test_s3_parquet_export_uploads_complete_files_and_aborts_failed_uploads(
    monkeypatch,
):
    import boto3
    import pyarrow.parquet as pq
    from moto import mock_aws

    # Moto 5.0 cannot decode the optional SDK checksum trailer on an uploaded part.
    monkeypatch.setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="exports")
        monkeypatch.setattr(boto3, "client", lambda *args, **kwargs: client)
        # Stage a large export on disk rather than in memory.
        monkeypatch.setattr(output, "_S3_BUFFER_BYTES", 1024**2)
        url = "s3://exports/a%20b.parquet"
        frame = pd.DataFrame({"n": [1]})
        output.write_dataframe(frame, url)
        key = {"Bucket": "exports", "Key": "a b.parquet"}
        original = client.get_object(**key)["Body"].read()
        assert pq.read_table(io.BytesIO(original)).to_pylist() == [{"n": 1}]

        # Larger than boto3's multipart threshold, so it goes up in parts.
        blob = np.random.default_rng(42).bytes(9 * 1024**2)
        large = pd.DataFrame({"blob": [blob]})
        output.write_dataframe(large, url)
        completed = client.get_object(**key)["Body"].read()
        assert pq.read_table(io.BytesIO(completed))["blob"][0].as_py() == blob
        assert not client.list_multipart_uploads(Bucket="exports").get("Uploads")

        with monkeypatch.context() as failed:

            def refuse(**kwargs):
                raise ValueError("multipart completion failed")

            failed.setattr(client, "complete_multipart_upload", refuse)
            with pytest.raises(
                click.ClickException, match="multipart completion failed"
            ):
                output.write_dataframe(large, url)
        assert not client.list_multipart_uploads(Bucket="exports").get("Uploads")
        assert client.get_object(**key)["Body"].read() == completed

        def fail(frame, destination, **kwargs):
            destination.write(b"x" * (2 * 1024**2))
            raise ValueError("encoding failed")

        monkeypatch.setattr(pd.DataFrame, "to_parquet", fail)
        for existing in (True, False):
            if not existing:
                client.delete_object(**key)
            with pytest.raises(click.ClickException, match="encoding failed"):
                output.write_dataframe(frame, url)
            # Nothing is uploaded before the export is complete.
            assert not client.list_multipart_uploads(Bucket="exports").get("Uploads")
            if existing:
                assert client.get_object(**key)["Body"].read() == completed
            else:
                assert not client.list_objects_v2(Bucket="exports").get("Contents")


def test_native_s3_uri_options_preserve_existing_object_on_encoding_failure(
    tmp_path, monkeypatch
):
    import fsspec.core
    import pyarrow.fs as fs

    bucket = fs.SubTreeFileSystem(str(tmp_path), fs.LocalFileSystem())
    url = "s3://test-id:test-key@example/results.parquet"

    def resolve(path):
        assert path == url
        return bucket, "results.parquet"

    monkeypatch.setattr(output, "_arrow_s3_destination", resolve)
    monkeypatch.setattr(
        fsspec.core,
        "url_to_fs",
        lambda *a, **k: pytest.fail("native S3 export used fsspec"),
    )
    output.write_dataframe(pd.DataFrame({"n": [1]}), url)
    target = tmp_path / "results.parquet"
    assert pd.read_parquet(target)["n"].tolist() == [1]
    original = target.read_bytes()

    def fail(frame, destination, **kwargs):
        if hasattr(destination, "write"):
            destination.write(b"unfinished serialization")
        else:
            destination.write_bytes(b"unfinished serialization")
        raise ValueError("encoding failed")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail)
    with pytest.raises(click.ClickException, match="encoding failed"):
        output.write_dataframe(pd.DataFrame({"n": [2]}), url)
    assert target.read_bytes() == original
    target.unlink()
    with pytest.raises(click.ClickException, match="encoding failed"):
        output.write_dataframe(pd.DataFrame({"n": [2]}), url)
    assert list(tmp_path.iterdir()) == []


def test_unitless_timestamp_in_map_leaves_destination_untouched(tmp_path):
    target = tmp_path / "previous.parquet"
    target.write_bytes(b"previous")
    frame = pd.DataFrame({"clocks": [[("visited", 1773730800123456789)]]})
    with pytest.raises(click.ClickException, match="cannot recover the unit"):
        output.write_dataframe(
            frame,
            str(target),
            parquet_features=lambda: [
                TrainingDatasetFeature("clocks", "map<string,timestamp>"),
            ],
        )
    assert target.read_bytes() == b"previous"


@pytest.mark.parametrize("suffix", [".json", ".jsonl"])
def test_numeric_array_exports_preserve_narrow_non_native_and_strided_values(
    tmp_path, suffix
):
    vectors = [
        np.array([0.1, -0.0, np.inf, np.nan], dtype=np.float16),
        np.arange(10, dtype=">i8")[::3],
        np.array([0.1, np.nextafter(1.0, 2.0)], dtype=">f8"),
        np.array(2**64 - 1, dtype="uint64"),
    ]
    frame = pd.DataFrame({"value%s": vectors, "remaining%": [1.0] * len(vectors)})
    path = tmp_path / f"vectors{suffix}"
    output.write_dataframe(frame, str(path))

    rows = _json_records(path, parse_float=Decimal, parse_constant=pytest.fail)
    assert [row["value%s"] for row in rows] == [
        [Decimal("0.1"), Decimal("-0.0"), None, None],
        [0, 3, 6, 9],
        [Decimal("0.1"), Decimal("1.0000000000000002")],
        2**64 - 1,
    ]
    assert rows[0]["value%s"][1].is_signed()
    assert all(row["remaining%"] == Decimal("1.0") for row in rows)


@pytest.mark.skipif(
    int(pd.__version__.split(".")[0]) < 2,
    reason="pandas 1 does not support a float32 categorical index",
)
def test_numeric_categories_keep_uint64_labels_and_native_float32_precision(tmp_path):
    frame = pd.DataFrame(
        {
            "id": pd.Categorical.from_codes(
                [0, -1, 0], pd.Index([2**64 - 1, 0], dtype="uint64")
            ),
            "ratio": pd.Categorical.from_codes(
                [1, 0, -1], pd.Index([0.1, -0.0, 0.9], dtype="float32")
            ),
        }
    )
    path = tmp_path / "categories.json"
    output.write_dataframe(frame, str(path))

    rows = json.loads(path.read_text(), parse_float=Decimal)
    assert rows == [
        {"id": 2**64 - 1, "ratio": Decimal("-0.0")},
        {"id": None, "ratio": Decimal("0.1")},
        {"id": 2**64 - 1, "ratio": None},
    ]
    assert rows[0]["ratio"].is_signed()


def test_mixed_json_preserves_sparse_and_nullable_arrow_columns(tmp_path):
    frame = pd.DataFrame(
        {
            "sparse": pd.arrays.SparseArray([0, 3, 0], dtype="int64"),
            "flag": pd.Series([None, True, False], dtype=pd.ArrowDtype(pa.bool_())),
            "count": pd.Series([2**62 + 1, None, 3], dtype=pd.ArrowDtype(pa.int64())),
            "ratio": [0.1, None, -0.0],
        }
    )
    path = tmp_path / "extensions.json"
    output.write_dataframe(frame, str(path))

    assert json.loads(path.read_text()) == [
        {"sparse": 0, "flag": None, "count": 2**62 + 1, "ratio": 0.1},
        {"sparse": 3, "flag": True, "count": None, "ratio": None},
        {"sparse": 0, "flag": False, "count": 3, "ratio": -0.0},
    ]


def test_categorical_json_escapes_lone_surrogates(tmp_path):
    frame = pd.DataFrame({"value": pd.Categorical(["x\ud800", None])})
    path = tmp_path / "categories.json"
    output.write_dataframe(frame, str(path))
    assert json.loads(path.read_text()) == [{"value": "x\ud800"}, {"value": None}]


@pytest.mark.parametrize("suffix", [".csv", ".json"])
def test_nested_enums_use_the_scalar_export_representation(tmp_path, suffix):
    from enum import Enum

    class State(Enum):
        READY = 17

    class Key(str, Enum):
        READY = "ready"

    frame = pd.DataFrame({"payload": [[{"state": State.READY}, {Key.READY: 17}]]})
    path = tmp_path / f"enums{suffix}"
    output.write_dataframe(frame, str(path))
    if suffix == ".csv":
        with path.open(newline="") as stream:
            value = json.loads(next(csv.DictReader(stream))["payload"])
    else:
        value = json.loads(path.read_text())[0]["payload"]
    assert value == [{"state": "State.READY"}, {"Key.READY": 17}]


@pytest.mark.skipif(
    os.name == "nt", reason="creating symlinks requires a Windows privilege"
)
def test_nested_csv_uses_the_compression_of_the_resolved_destination(tmp_path):
    import gzip

    actual = tmp_path / "values.csv.gz"
    link = tmp_path / "values.csv"
    link.symlink_to(actual)
    frame = pd.DataFrame({"values": [[1, 2], []]})
    output.write_dataframe(frame, str(link))
    with gzip.open(actual, "rt", newline="") as stream:
        assert [json.loads(row["values"]) for row in csv.DictReader(stream)] == [
            [1, 2],
            [],
        ]
