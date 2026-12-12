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

import decimal
import io

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hopsworks_common import semantic_layer
from hsfs import feature
from hsfs.core import arrow_flight_client
from hsfs.core.vector_server import VectorServer
from hsfs.engine import _pandas_export, _pandas_integers
from hsfs.engine.python import Engine


# Above 2^53 a float64 no longer holds every integer: 2^53 + 3 reads back as 2^53 + 4.
BIG = [2**53 + 3, None, 2**53 + 5]


def _values(column):
    return [None if pd.isna(value) else int(value) for value in column]


def _table():
    return pa.table(
        {
            "id": pa.array([1, 2, 3], pa.int64()),
            "big": pa.array(BIG, pa.int64()),
            "small": pa.array([1, None, 3], pa.int32()),
            "x": pa.array([0.5, None, 1.5], pa.float64()),
            "name": pa.array(["a", None, "c"], pa.string()),
        }
    )


class TestTableToPandas:
    def test_an_integer_column_with_a_null_is_exact(self):
        frame = _pandas_integers._table_to_pandas(_table())

        assert _values(frame["big"]) == BIG
        assert str(frame["big"].dtype) == "Int64"

    def test_a_small_integer_column_with_a_null_stays_float64(self):
        table = _table()

        frame = _pandas_integers._table_to_pandas(table)

        pd.testing.assert_series_equal(frame["small"], table.to_pandas()["small"])
        assert str(frame["small"].dtype) == "float64"

    def test_a_bigint_within_2_to_the_53_with_a_null_stays_float64(self):
        table = pa.table({"n": pa.array([2**53, None, -(2**53)], pa.int64())})

        frame = _pandas_integers._table_to_pandas(table)

        assert str(frame["n"].dtype) == "float64"
        assert _values(frame["n"]) == [2**53, None, -(2**53)]

    def test_the_warning_names_the_column(self):
        with pytest.warns(UserWarning, match=r"\['big'\]"):
            _pandas_integers._table_to_pandas(_table())

    def test_no_warning_without_such_a_column(self, recwarn):
        _pandas_integers._table_to_pandas(_table().select(["id", "small", "x"]))

        assert len(recwarn) == 0

    def test_values_stay_on_their_rows_under_a_stored_index(self):
        source = pd.DataFrame(
            {"big": pd.array([BIG[0], BIG[2], 7, None], dtype="Int64")},
            index=[0, 2, 3, 5],
        )

        frame = _pandas_integers._table_to_pandas(pa.Table.from_pandas(source))

        assert list(frame.index) == [0, 2, 3, 5]
        assert _values(frame["big"]) == [BIG[0], BIG[2], 7, None]

    def test_columns_of_one_name_are_left_as_converted(self):
        table = pa.Table.from_arrays(
            [pa.array(BIG, pa.int64()), pa.array([1, 2, 3], pa.int64())],
            names=["n", "n"],
        )

        frame = _pandas_integers._table_to_pandas(table)

        pd.testing.assert_frame_equal(frame, table.to_pandas())

    def test_the_other_columns_are_what_the_plain_conversion_gives(self):
        table = _table()

        frame = _pandas_integers._table_to_pandas(table)

        plain = table.to_pandas()
        for name in ("id", "x", "name"):
            pd.testing.assert_series_equal(frame[name], plain[name])
        assert str(frame["id"].dtype) == "int64"

    def test_a_table_without_such_a_column_is_the_plain_conversion(self):
        table = _table().select(["id", "x", "name"])

        pd.testing.assert_frame_equal(
            _pandas_integers._table_to_pandas(table), table.to_pandas()
        )

    @pytest.mark.parametrize(
        "arrow_type",
        [pa.int8(), pa.int16(), pa.int32(), pa.uint8(), pa.uint16(), pa.uint32()],
    )
    def test_an_integer_under_64_bits_is_the_plain_conversion(self, arrow_type):
        table = pa.table({"n": pa.array([1, None, 3], arrow_type)})

        pd.testing.assert_frame_equal(
            _pandas_integers._table_to_pandas(table), table.to_pandas()
        )

    def test_the_largest_unsigned_value_is_exact(self):
        table = pa.table({"n": pa.array([2**64 - 1, None], pa.uint64())})

        frame = _pandas_integers._table_to_pandas(table)

        assert str(frame["n"].dtype) == "UInt64"
        assert _values(frame["n"]) == [2**64 - 1, None]

    def test_a_column_moved_into_the_index_keeps_the_frame_whole(self):
        source = pd.DataFrame(
            {"key": pd.array(BIG, dtype="Int64"), "x": [1.0, 2.0, 3.0]}
        )
        table = pa.Table.from_pandas(source.set_index("key"))

        frame = _pandas_integers._table_to_pandas(table)

        assert list(frame.columns) == ["x"]
        assert frame.index.name == "key"

    def test_the_export_mapper_still_applies(self):
        table = _table().append_column(
            "tags", pa.array([[("a", 1)], None, []], pa.map_(pa.string(), pa.int64()))
        )

        frame = _pandas_integers._table_to_pandas(table, _pandas_export._map_dtype)

        assert isinstance(frame["tags"].dtype, pd.ArrowDtype)
        assert _values(frame["big"]) == BIG


class TestFrameFromRows:
    COLUMNS = ["id", "big", "x", "name"]
    ROWS = [[1, BIG[0], 0.5, "a"], [2, None, None, None], [3, BIG[2], 1.5, "c"]]

    def test_an_integer_column_with_a_null_is_exact(self):
        frame = _pandas_integers._frame_from_rows(self.ROWS, self.COLUMNS)

        assert _values(frame["big"]) == BIG
        assert str(frame["big"].dtype) == "Int64"

    def test_the_other_columns_are_what_pandas_builds(self):
        frame = _pandas_integers._frame_from_rows(self.ROWS, self.COLUMNS)

        plain = pd.DataFrame(self.ROWS, columns=self.COLUMNS)
        for name in ("id", "x", "name"):
            pd.testing.assert_series_equal(frame[name], plain[name])

    def test_rows_as_dictionaries(self):
        rows = [dict(zip(self.COLUMNS, row, strict=True)) for row in self.ROWS]

        frame = _pandas_integers._frame_from_rows(rows)

        assert list(frame.columns) == self.COLUMNS
        assert _values(frame["big"]) == BIG

    def test_a_small_integer_column_with_a_null_is_what_pandas_builds(self):
        rows = [[1], [None], [3]]

        frame = _pandas_integers._frame_from_rows(rows, ["n"])

        pd.testing.assert_frame_equal(frame, pd.DataFrame(rows, columns=["n"]))
        assert str(frame["n"].dtype) == "float64"

    def test_the_warning_names_the_column(self):
        with pytest.warns(UserWarning, match=r"\['big'\]"):
            _pandas_integers._frame_from_rows(self.ROWS, self.COLUMNS)

    def test_a_float_column_with_a_null_stays_float(self):
        frame = _pandas_integers._frame_from_rows([[1.5], [None], [2]], ["x"])

        assert str(frame["x"].dtype) == "float64"

    def test_an_integer_wider_than_64_bits_is_left_as_pandas_builds_it(self):
        rows = [[2**70], [None], [1]]

        frame = _pandas_integers._frame_from_rows(rows, ["n"])

        pd.testing.assert_frame_equal(frame, pd.DataFrame(rows, columns=["n"]))

    def test_no_rows(self):
        frame = _pandas_integers._frame_from_rows([], self.COLUMNS)

        assert list(frame.columns) == self.COLUMNS
        assert len(frame) == 0


class _sqlalchemy_connection:
    """A stubbed cursor; `_jdbc` takes the exact path for a connection whose type names sqlalchemy."""

    def __init__(self, names, rows):
        self._names, self._rows = names, rows

    def connect(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, _statement):
        return self

    def keys(self):
        return self._names

    def fetchall(self):
        return self._rows


class TestOnlineSqlRead:
    def _read(self, names, rows):
        engine = Engine.__new__(Engine)
        engine._mysql_online_fs_engine = _sqlalchemy_connection(names, rows)
        return engine._jdbc("SELECT 1", None, "default", {})

    def test_a_bigint_with_a_null_is_exact(self):
        frame = self._read(["id", "big"], [(1, BIG[0]), (2, None), (3, BIG[2])])

        assert _values(frame["big"]) == BIG
        assert str(frame["big"].dtype) == "Int64"
        assert str(frame["id"].dtype) == "int64"

    def test_a_decimal_is_a_float_as_before(self):
        frame = self._read(["d"], [(decimal.Decimal("1.5"),), (None,)])

        assert str(frame["d"].dtype) == "float64"
        assert frame["d"][0] == 1.5


class TestQueryServiceRead:
    def _read(self, mocker, table):
        client = arrow_flight_client.ArrowFlightClient.__new__(
            arrow_flight_client.ArrowFlightClient
        )
        client.timeout = 1
        client._connection = mocker.MagicMock()
        client._connection.do_get.return_value.read_all.return_value = table
        mocker.patch.object(client, "_get_flight_info")
        mocker.patch.object(client, "_certificates_headers", return_value=[])
        return client._get_dataset(None)

    def test_a_bigint_with_a_null_is_exact(self, mocker):
        frame = self._read(mocker, _table())

        assert _values(frame["big"]) == BIG
        assert str(frame["id"].dtype) == "int64"


class TestTrainingDatasetFileRead:
    def test_a_bigint_with_a_null_is_exact(self):
        file = io.BytesIO()
        pq.write_table(_table(), file)
        file.seek(0)

        frame = Engine.__new__(Engine)._read_pandas("parquet", file)

        assert _values(frame["big"]) == BIG
        assert str(frame["id"].dtype) == "int64"

    def test_the_index_a_pandas_writer_stored_is_restored(self):
        source = pd.DataFrame({"x": [1.0, 2.0]}, index=pd.Index([10, 20], name="key"))
        file = io.BytesIO()
        source.to_parquet(file)
        file.seek(0)
        expected = pd.read_parquet(io.BytesIO(file.getvalue()))

        pd.testing.assert_frame_equal(
            Engine.__new__(Engine)._read_pandas("parquet", file), expected
        )


class TestFeatureVectorFrames:
    COLUMNS = ["id", "big"]
    VECTORS = [[1, BIG[0]], [2, None], [3, BIG[2]]]

    def _server(self):
        server = VectorServer.__new__(VectorServer)
        server._untransformed_feature_vector_col_name = self.COLUMNS
        return server

    def test_feature_vectors_as_a_frame_are_exact(self):
        frame = self._server()._handle_feature_vector_return_type(
            self.VECTORS, batch=True, inference_helper=False, return_type="pandas"
        )

        assert _values(frame["big"]) == BIG
        assert str(frame["id"].dtype) == "int64"

    def test_inference_helpers_as_a_frame_are_exact(self):
        helpers = [dict(zip(self.COLUMNS, row, strict=True)) for row in self.VECTORS]

        frame = self._server()._handle_feature_vector_return_type(
            helpers, batch=True, inference_helper=True, return_type="pandas"
        )

        assert _values(frame["big"]) == BIG

    def test_feature_vectors_from_arrow_are_exact(self):
        batch = pa.RecordBatch.from_pydict(
            {"id": pa.array([1, 2, 3], pa.int64()), "big": pa.array(BIG, pa.int64())}
        )

        frame = VectorServer._frame_from_arrow(batch, "pandas")

        assert _values(frame["big"]) == BIG
        assert str(frame["id"].dtype) == "int64"


class TestEmbeddingGroupRead:
    def test_a_bigint_with_a_null_is_exact(self, mocker):
        mocker.patch(
            "hsfs.engine.python.VectorDbClient._read_feature_group",
            return_value=[[1, BIG[0]], [2, None], [3, BIG[2]]],
        )
        group = mocker.Mock()
        group.columns = [feature.Feature("id"), feature.Feature("big")]

        frame = Engine.__new__(Engine)._read_vector_db(group)

        assert _values(frame["big"]) == BIG
        assert str(frame["id"].dtype) == "int64"


class TestSemanticLayerFrame:
    def test_an_arrow_result_is_exact(self):
        frame = semantic_layer._to_dataframe(_table(), "pandas")

        assert _values(frame["big"]) == BIG

    def test_a_json_result_is_exact(self, mocker):
        mocker.patch.object(
            semantic_layer,
            "_columns_and_rows",
            return_value=(["id", "big"], [[1, BIG[0]], [2, None], [3, BIG[2]]]),
        )

        frame = semantic_layer._to_dataframe({}, "pandas")

        assert _values(frame["big"]) == BIG


EXACT = 2**53


def _file(table):
    file = io.BytesIO()
    pq.write_table(table, file)
    return file.getvalue()


def _ids(values):
    return pa.table({"id": pa.array(values, pa.int64())})


def _read_hopsfs_content(mocker, files, data_format="parquet"):
    """The HopsFS reader over the REST content of each file."""
    engine = Engine.__new__(Engine)
    engine._dataset_api = mocker.MagicMock()
    engine._dataset_api._get.return_value = {"attributes": {"dir": True}}
    inodes = [mocker.MagicMock(path=f"/td/part-{i}") for i in range(len(files))]
    engine._dataset_api._list_dataset_path.return_value = (len(files), inodes)
    content = {inode.path: file for inode, file in zip(inodes, files, strict=True)}
    engine._dataset_api.read_content.side_effect = lambda path: mocker.MagicMock(
        content=content[path]
    )
    mocker.patch(
        "hsfs.core.arrow_flight_client._is_data_format_supported", return_value=False
    )
    connector = mocker.MagicMock()
    connector.type = connector.HOPSFS
    return engine._read(connector, data_format, None, "/td", "default")


def _read_hopsfs_query_service(mocker, files, data_format="parquet"):
    """The HopsFS reader over the Query Service, one Arrow table per file."""
    engine = Engine.__new__(Engine)
    engine._dataset_api = mocker.MagicMock()
    engine._dataset_api._get.return_value = {"attributes": {"dir": True}}
    inodes = [mocker.MagicMock(path=f"/td/part-{i}") for i in range(len(files))]
    engine._dataset_api._list_dataset_path.return_value = (len(files), inodes)
    client = arrow_flight_client.ArrowFlightClient.__new__(
        arrow_flight_client.ArrowFlightClient
    )
    client.timeout = 1
    client._connection = mocker.MagicMock()
    client._connection.do_get.return_value.read_all.side_effect = [
        pq.read_table(io.BytesIO(file)) for file in files
    ]
    mocker.patch.object(client, "_get_flight_info")
    mocker.patch.object(client, "_certificates_headers", return_value=[])
    mocker.patch(
        "hsfs.core.arrow_flight_client._is_data_format_supported", return_value=True
    )
    mocker.patch("hsfs.core.arrow_flight_client._get_instance", return_value=client)
    connector = mocker.MagicMock()
    connector.type = connector.HOPSFS
    return engine._read(connector, data_format, None, "/td", "default")


def _read_s3(mocker, files, data_format="parquet"):
    """The S3 reader, one object per file."""
    from botocore.response import StreamingBody
    from hsfs import storage_connector

    s3 = mocker.patch("boto3.client").return_value
    s3.list_objects_v2.return_value = {
        "Contents": [
            {"Key": f"td/part-{i}", "Size": len(file)} for i, file in enumerate(files)
        ]
    }
    bodies = {f"td/part-{i}": file for i, file in enumerate(files)}
    s3.get_object.side_effect = lambda Bucket, Key: {
        "Body": StreamingBody(io.BytesIO(bodies[Key]), len(bodies[Key]))
    }
    connector = storage_connector.S3Connector(
        id=1,
        name="connector",
        featurestore_id=1,
        access_key="access",
        secret_key="secret",
        region="eu-north-1",
    )
    return Engine.__new__(Engine)._read(
        connector, data_format, None, "s3://bucket/td", "default"
    )


@pytest.mark.parametrize(
    "read", [_read_hopsfs_content, _read_hopsfs_query_service, _read_s3]
)
class TestDatasetOfSeveralFiles:
    @pytest.mark.parametrize(
        "first, second",
        [
            ([EXACT + 1, None], [5, None]),
            ([EXACT + 1, None], [None, None]),
            ([EXACT + 1, EXACT + 3], [5, None]),
            ([EXACT + 1, EXACT + 3], [None]),
            ([EXACT + 1, None], [EXACT + 3, EXACT + 5]),
            ([5, None], [EXACT + 1, EXACT + 3]),
        ],
    )
    def test_a_column_is_exact_over_all_the_files(self, mocker, read, first, second):
        with pytest.warns(UserWarning, match=r"\['id'\]") as warned:
            frame = read(mocker, [_file(_ids(first)), _file(_ids(second))])

        assert str(frame["id"].dtype) == "Int64"
        assert _values(frame["id"]) == first + second
        assert list(frame.index) == list(range(len(first + second)))
        # one warning for the read, not one per file
        assert len([w for w in warned if "2^53" in str(w.message)]) == 1

    @pytest.mark.parametrize(
        "first, second",
        [
            ([EXACT + 1, EXACT + 3], [5, 7]),
            ([EXACT, None], [5, None]),
            ([1, None], [None]),
        ],
    )
    def test_a_column_float64_holds_is_what_pandas_joins(
        self, mocker, read, first, second, recwarn
    ):
        files = [_file(_ids(first)), _file(_ids(second))]

        frame = read(mocker, files)

        pd.testing.assert_frame_equal(
            frame,
            pd.concat(
                [pd.read_parquet(io.BytesIO(file)) for file in files], ignore_index=True
            ),
        )
        assert not [w for w in recwarn if "2^53" in str(w.message)]

    def test_a_file_without_the_column_counts_as_nulls(self, mocker, read):
        files = [
            _file(
                pa.table(
                    {
                        "id": pa.array([EXACT + 1, EXACT + 3], pa.int64()),
                        "x": [0.5, 1.5],
                    }
                )
            ),
            _file(pa.table({"x": [2.5]})),
        ]

        with pytest.warns(UserWarning, match=r"\['id'\]"):
            frame = read(mocker, files)

        assert _values(frame["id"]) == [EXACT + 1, EXACT + 3, None]
        assert list(frame["x"]) == [0.5, 1.5, 2.5]

    def test_a_file_with_the_column_as_another_type_is_what_pandas_joins(
        self, mocker, read, recwarn
    ):
        files = [
            _file(_ids([EXACT + 1, None])),
            _file(pa.table({"id": pa.array([0.5], pa.float64())})),
        ]

        frame = read(mocker, files)

        assert str(frame["id"].dtype) == "float64"
        assert not [w for w in recwarn if "2^53" in str(w.message)]

    def test_the_other_columns_are_what_pandas_joins(self, mocker, read):
        files = [_file(_table()), _file(_table())]
        expected = pd.concat(
            [pd.read_parquet(io.BytesIO(file)) for file in files], ignore_index=True
        )

        with pytest.warns(UserWarning, match=r"\['big'\]"):
            frame = read(mocker, files)

        assert _values(frame["big"]) == BIG + BIG
        pd.testing.assert_frame_equal(
            frame.drop(columns="big"), expected.drop(columns="big")
        )

    def test_one_file_reads_as_before(self, mocker, read):
        with pytest.warns(UserWarning, match=r"\['big'\]"):
            frame = read(mocker, [_file(_table())])

        assert _values(frame["big"]) == BIG
        assert str(frame["small"].dtype) == "float64"


class TestDatasetOfSeveralFilesKeepsTodaysWay:
    def test_the_index_a_pandas_writer_stored_is_joined_as_before(self, mocker):
        files = []
        for start in (10, 30):
            file = io.BytesIO()
            pd.DataFrame(
                {"x": [1.0, 2.0]}, index=pd.Index([start, start + 1], name="key")
            ).to_parquet(file)
            files.append(file.getvalue())

        frame = _read_hopsfs_content(mocker, files)

        pd.testing.assert_frame_equal(
            frame,
            pd.concat(
                [pd.read_parquet(io.BytesIO(file)) for file in files], ignore_index=True
            ),
        )

    @pytest.mark.parametrize("data_format, separator", [("csv", ","), ("tsv", "\t")])
    def test_csv_and_tsv_files_are_joined_as_before(
        self, mocker, data_format, separator, recwarn
    ):
        files = [
            f"id{separator}x\n{EXACT + 1}{separator}0.5\n".encode(),
            f"id{separator}x\n{separator}1.5\n".encode(),
        ]

        frame = _read_hopsfs_content(mocker, files, data_format)

        pd.testing.assert_frame_equal(
            frame,
            pd.concat(
                [pd.read_csv(io.BytesIO(file), sep=separator) for file in files],
                ignore_index=True,
            ),
        )
        assert not [w for w in recwarn if "2^53" in str(w.message)]

    def test_a_read_outside_a_dataset_read_decides_for_itself(self):
        # the decision over several files does not outlive its read
        frame = Engine.__new__(Engine)._read_pandas(
            "parquet", io.BytesIO(_file(_table()))
        )

        assert _values(frame["big"]) == BIG
