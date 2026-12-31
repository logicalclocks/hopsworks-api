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

"""A staged replace on a real Delta table on disk; only the backend's commit call is recorded."""

import datetime
import decimal
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import textwrap
import unicodedata

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import engine, feature_group
from hsfs.core import feature_group_engine, kafka_engine
from hsfs.core.delta_engine import DeltaEngine
from hsfs.core.vector_db_client import VectorDbClient
from hsfs.embedding import EmbeddingFeature, EmbeddingIndex
from hsfs.engine import python as python_engine
from hsfs.feature import Feature


deltalake = pytest.importorskip("deltalake")
fastavro = pytest.importorskip("fastavro")
RUN = {"app_id": "load-7", "version": 1}


@pytest.fixture
def group():
    return feature_group.FeatureGroup(
        name="t",
        version=1,
        featurestore_id=1,
        primary_key=["id"],
        partition_key=[],
        time_travel_format="DELTA",
        online_enabled=False,
        features=[Feature("id", "bigint", primary=True), Feature("v", "string")],
        id=1,
    )


@pytest.fixture
def delta(group, tmp_path, mocker):
    engine = DeltaEngine.__new__(DeltaEngine)
    engine._feature_group = group
    engine._feature_group_api = mocker.Mock()
    engine._get_delta_rs_location = lambda: str(tmp_path / "table")
    engine._get_delta_rs_storage_options = dict
    return engine


@pytest.fixture
def stage(tmp_path):
    folder = tmp_path / "stage"
    folder.mkdir()
    return str(folder)


def _rows(ids, v="new"):
    return pa.table({"id": list(ids), "v": pa.array([v] * len(ids), pa.string())})


def _table(delta):
    return deltalake.DeltaTable(delta._get_delta_rs_location())


def _read(delta):
    data = _table(delta).to_pyarrow_table().sort_by("id")
    return dict(zip(data["id"].to_pylist(), data["v"].to_pylist(), strict=True))


def test_batches_become_one_commit_and_the_version_before_stays(delta, stage):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows(range(5), "old"))
    delta._stage_batch(_rows([0, 1]), stage)
    delta._stage_batch(_rows([2, 9]), stage)
    assert _read(delta) == dict.fromkeys(range(5), "old")

    delta._publish_replace(stage, 4, RUN)

    assert _read(delta) == dict.fromkeys([0, 1, 2, 9], "new")
    assert _table(delta).version() == 1
    delta._feature_group_api._commit.assert_called_once()


def test_the_first_write_makes_the_table(delta, stage):
    delta._stage_batch(_rows([1]), stage)
    delta._publish_replace(stage, 1, RUN)
    assert _read(delta) == {1: "new"}
    assert _table(delta).version() == 0


def test_a_publish_holds_few_bytes_at_once(delta, stage):
    """A document is a row like any other, so rows alone bound no memory."""
    delta.STAGE_ROW_GROUP = (1000, 100_000)
    delta.PUBLISH_BATCH = (1000, 20_000)
    delta.PUBLISH_ROW_GROUP = (1000, 250_000)
    documents = pa.table(
        {"id": range(100), "v": [f"{i:05d}" * 2000 for i in range(100)]}
    )
    delta._stage_batch(documents, stage)
    (staged,) = delta._staged_files(stage)
    groups = pq.read_metadata(staged)
    assert {groups.row_group(i).num_rows for i in range(groups.num_row_groups)} <= {
        9,
        1,
    }
    batches = list(delta._staged_rows([staged], documents.schema))
    assert max(batch.num_rows for batch in batches) == 1

    delta._publish_replace(stage, 100, RUN)

    (file,) = _table(delta).file_uris()
    written = pq.read_metadata(file)
    rows = [written.row_group(i).num_rows for i in range(written.num_row_groups)]
    assert max(rows) <= 25 and sum(rows) == 100
    assert written.row_group(0).column(0).compression == "SNAPPY"
    assert _read(delta) == dict(
        zip(range(100), documents["v"].to_pylist(), strict=True)
    )


def test_documents_after_many_short_rows_are_bounded_too(delta, stage):
    delta.STAGE_ROW_GROUP = (1000, 100_000)
    delta.PUBLISH_ROW_GROUP = (100_000, 250_000)
    documents = pa.table(
        {"id": range(20000, 20100), "v": [f"{i:05d}" * 2000 for i in range(100)]}
    )
    delta._stage_batch(_rows(range(20000)), stage)
    delta._stage_batch(documents, stage)
    delta._publish_replace(stage, 20100, RUN)
    (file,) = _table(delta).file_uris()
    written = pq.read_metadata(file)
    rows = [written.row_group(i).num_rows for i in range(written.num_row_groups)]
    assert max(rows) <= 25 and sum(rows) == 20100


def test_a_last_batch_of_one_row_keeps_the_row_groups(delta, stage):
    """Each column of a row group has headers of its own, so one row alone looks ten times as wide as it is."""
    names = [f"c{i}" for i in range(100)]
    delta._feature_group.features.extend(Feature(name, "bigint") for name in names)

    def numbers(ids):
        columns = {name: [i * 7919 for i in ids] for name in names}
        return pa.table({"id": list(ids), "v": ["x"] * len(ids), **columns})

    delta.PUBLISH_ROW_GROUP = (128 * 1024, 4 * 1024 * 1024)
    delta._stage_batch(numbers(range(20000)), stage)
    delta._stage_batch(numbers([20000]), stage)
    delta._publish_replace(stage, 20001, RUN)
    (file,) = _table(delta).file_uris()
    written = pq.read_metadata(file)
    assert written.row_group(0).num_rows > 3000
    assert written.num_rows == 20001


def test_narrow_rows_are_bounded_by_their_number(delta, stage):
    delta.PUBLISH_ROW_GROUP = (2000, 64 * 1024 * 1024)
    delta._stage_batch(_rows(range(5000)), stage)
    delta._publish_replace(stage, 5000, RUN)
    (file,) = _table(delta).file_uris()
    written = pq.read_metadata(file)
    assert [written.row_group(i).num_rows for i in range(3)] == [2000, 2000, 1000]


def test_a_column_without_a_value_is_refused_unless_allowed(delta, stage, caplog):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows([1], "old"))
    delta._stage_batch(pa.table({"id": [1, 2]}), stage)
    # A source that may be empty is no source whose columns may go.
    for allow_empty in (False, True):
        with pytest.raises(
            FeatureStoreException, match="has a value in v, .* empty columns"
        ):
            delta._publish_replace(stage, 2, RUN, allow_empty=allow_empty)
    assert _read(delta) == {1: "old"} and "so they go" not in caplog.text

    delta._publish_replace(stage, 2, RUN, allow_empty_columns=True)
    assert _read(delta) == {1: None, 2: None}
    assert "has a value in v, " in caplog.text and "so they go" in caplog.text


def test_no_rows_are_refused_unless_allowed(delta, stage):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows([1], "old"))
    for allow_empty_columns in (False, True):
        with pytest.raises(FeatureStoreException, match="no rows, .* an empty source"):
            delta._publish_replace(
                stage, 0, RUN, allow_empty_columns=allow_empty_columns
            )
    assert _read(delta) == {1: "old"}
    delta._publish_replace(stage, 0, RUN, allow_empty=True)
    assert _read(delta) == {}
    # An empty table loses nothing.
    delta._publish_replace(stage, 0, {**RUN, "version": 2})
    assert _read(delta) == {}


@pytest.mark.parametrize("vector_index", [False, True])
def test_an_allowed_empty_load_empties_the_online_table_too(
    delta, stage, group, online, mocker, vector_index
):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows(range(30), "old"))
    table = online(_rows(range(30), "old").to_pylist())
    if vector_index:
        group._embedding_index = mocker.Mock()
        mocker.patch.object(
            VectorDbClient, "_key_pages", return_value=[_rows(range(30)).select(["id"])]
        )
    with pytest.raises(FeatureStoreException, match="an empty source"):
        _publish(group, stage, 0)
    assert len(table.rows) == 30 and not table.steps
    _publish(group, stage, 0, allow_empty=True)
    assert not table.rows and _read(delta) == {}


def test_a_field_that_may_not_be_null_takes_a_staged_batch(delta, stage):
    schema = pa.schema(
        [pa.field("id", pa.int64(), nullable=False), pa.field("v", pa.string())]
    )
    deltalake.write_deltalake(
        delta._get_delta_rs_location(), _rows([1], "old").cast(schema)
    )
    delta._stage_batch(_rows([1, 2]), stage)
    delta._publish_replace(stage, 2, RUN)
    assert _read(delta) == {1: "new", 2: "new"}


def test_an_upsert_of_batches_keeps_the_last_row_of_a_key(delta, stage):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows([1], "old"))
    delta._stage_batch(_rows([1, 2], "first"), stage)
    delta._stage_batch(_rows([2, 3], "second"), stage)
    delta._publish_replace(stage, 4, RUN, merge=True)
    assert _read(delta) == {1: "first", 2: "second", 3: "second"}


_LONG = ["null", "long"]
_AVRO = {
    "boolean": "boolean",
    "int": "int",
    "bigint": "long",
    "double": "double",
    "float": "float",
    "string": "string",
    "binary": "bytes",
    "decimal(20,2)": {
        "type": "bytes",
        "logicalType": "decimal",
        "precision": 20,
        "scale": 2,
    },
    "date": {"type": "int", "logicalType": "date"},
    "timestamp": {"type": "long", "logicalType": "timestamp-micros"},
    "array<bigint>": {"type": "array", "items": _LONG},
    "map<string,bigint>": {"type": "map", "values": _LONG},
    "array<map<string,bigint>>": {
        "type": "array",
        "items": ["null", {"type": "map", "values": _LONG}],
    },
    "struct<a:bigint>": {
        "type": "record",
        "name": "S_c",
        "fields": [{"name": "a", "type": _LONG}],
    },
}


def _through_kafka(group, frame):
    """The rows as OnlineFS reads them: each encoded by the client's own encoder with the schema of the group, and decoded again."""
    types = {f.name: ["null", _AVRO[f.type]] for f in group.columns}
    fields = [{"name": name, "type": kind} for name, kind in types.items()]
    schema = {"type": "record", "name": "row", "fields": fields}
    group._subject = {"id": 1, "schema": json.dumps(schema)}
    writers, writer = kafka_engine._get_writer_function(group)
    sent = json.loads(group._get_encoded_avro_schema())
    for row in python_engine.Engine._iter_dataframe_rows(frame):
        data = kafka_engine._encode_row(writers, writer, row)
        row = fastavro.schemaless_reader(io.BytesIO(data), sent)
        for name in writers:
            row[name] = fastavro.schemaless_reader(io.BytesIO(row[name]), types[name])
        yield row


class _Online:
    """An online table behind the engine's own calls: the key read, what its column compares of a text, and the writes and deletes in the order they are sent.

    `arrives` are rows of the last run, which OnlineFS writes right after the key read.
    """

    def __init__(
        self,
        group,
        rows,
        stored=lambda key: key,
        compares=lambda text: text,
        keeps_spelling=False,
        arrives=(),
        collation="of_this_table",
    ):
        self.collation = collation
        self.names, self.stored, self.compares = group.primary_key, stored, compares
        self.keeps_spelling, self.arrives = keeps_spelling, arrives
        self.rows = {self._key(row): row for row in rows}
        self.seen, self.steps, self.options = [set(self.rows)], [], []

    _mark_online_rows = python_engine.Engine._mark_online_rows

    def _key(self, row):
        key = self.stored(tuple(row[name] for name in self.names))
        return tuple(self.compares(k) if isinstance(k, str) else k for k in key)

    def _stream_batches(self, statement, *_, **__):
        if not isinstance(statement, str):
            keys = statement._bindparams.get("keys")
            if keys is None:
                texts = range(statement.text.count(" AS charset_"))
                answer = {f"charset_{n}": ["utf8mb4"] for n in texts}
                answer |= {f"collation_{n}": [self.collation] for n in texts}
            else:
                assert f"COLLATE `{self.collation}`" in statement.text
                answer = {"digest": [self.compares(k) for k in json.loads(keys.value)]}
            yield pa.RecordBatch.from_pydict(answer)
            return
        keys = [{name: row[name] for name in self.names} for row in self.rows.values()]
        for start in range(0, len(keys), 3):
            yield pa.RecordBatch.from_pylist(keys[start : start + 3])
        self.rows.update((self._key(row), row) for row in self.arrives)

    def _write_dataframe_kafka(self, _group, rows, options, *_):
        self.options.append(options)
        for row in _through_kafka(_group, rows):
            key = self._key(row)
            if self.keeps_spelling and key in self.rows:
                row |= {name: self.rows[key][name] for name in self.names}
            self.rows[key] = row
        self.steps.append(("write", len(rows)))
        self.seen.append(set(self.rows))
        return {"step": len(self.steps)}

    def _delete_dataframe_kafka(self, _group, rows, options=None, *_):
        self.options.append(options)
        for row in rows.to_dict("records"):
            self.rows.pop(self._key(row), None)
        self.steps.append(("delete", len(rows)))
        self.seen.append(set(self.rows))
        return {"step": len(self.steps)}


@pytest.fixture
def online(group, delta, mocker):
    """Makes the group an online one, whose publish goes to `delta` on disk and to an `_Online`."""

    def make(rows, **kw):
        group._online_enabled = True
        table = _Online(group, rows, **kw)
        mocker.patch("hsfs.engine._get_instance", return_value=table)
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mocker.patch(
            "hsfs.constructor.query.Query._prep_read",
            return_value=("SELECT 1", mocker.Mock()),
        )
        mocker.patch.object(
            feature_group_engine.delta_engine, "DeltaEngine", return_value=delta
        )
        return table

    return make


def _publish(group, stage, rows, **kw):
    publisher = feature_group_engine.FeatureGroupEngine.__new__(
        feature_group_engine.FeatureGroupEngine
    )
    return publisher._publish_replace(group, stage, rows, RUN, **kw)


@pytest.fixture
def in_steps(mocker):
    """The way of a large load, for a load that a test can hold."""
    mocker.patch.object(feature_group_engine.FeatureGroupEngine, "_ONLINE_SMALL", 0)


def _ids(table):
    return sorted(key[0] for key in table.rows)


def test_the_online_keys_that_are_gone_are_deleted(delta, stage, group, online):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows([1, 2], "old"))
    delta._stage_batch(_rows([2, 3]), stage)
    # 7 was left online by a run that ended before its deletes. OnlineFS has not written 1 yet.
    table = online(_rows([2, 7], "old").to_pylist())
    deleted = []
    delete = table._delete_dataframe_kafka
    table._delete_dataframe_kafka = lambda g, rows, *a: (
        deleted.extend(rows["id"]),
        delete(g, rows),
    )

    _publish(group, stage, 2)

    assert sorted(deleted) == [1, 7]
    assert {key[0]: row["v"] for key, row in table.rows.items()} == {2: "new", 3: "new"}


@pytest.mark.parametrize(
    ("kept", "rows"), [(0, 100), (40, 100), (10, 30), (0, 1000), (0, 5)]
)
def test_the_online_table_never_holds_the_old_rows_and_the_new_ones(
    delta, stage, group, online, in_steps, kept, rows
):
    old = range(100)
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows(old, "old"))
    new = [*range(kept), *range(1000, 1000 + rows - kept)]
    for start in range(0, rows, 20):
        delta._stage_batch(_rows(new[start : start + 20]), stage)
    table = online(_rows(old, "old").to_pylist())

    _publish(group, stage, rows)

    assert _ids(table) == sorted(new)
    assert max(map(len, table.seen)) <= max(rows, 100)
    # Each step takes its share of the old keys, so that a table whose keys all change is never empty.
    assert min(map(len, table.seen)) > 0
    assert all({(key,) for key in range(kept)} <= keys for keys in table.seen)


def test_a_small_load_goes_online_in_one_step_and_never_empties_the_table(
    delta, stage, group, online
):
    old = _rows(range(100), "old")
    deltalake.write_deltalake(delta._get_delta_rs_location(), old)
    delta._stage_batch(_rows(range(200, 230)), stage)
    table = online(old.to_pylist())
    _publish(group, stage, 30)
    assert table.steps == [("write", 30), ("delete", 100)]
    assert _ids(table) == list(range(200, 230))
    assert min(map(len, table.seen)) == 30


def test_small_batches_go_online_together(delta, stage, group, online):
    for key in range(30):
        delta._stage_batch(_rows([key]), stage)
    table = online([])
    _publish(group, stage, 30)
    assert table.steps == [("write", 30)]


def test_an_online_step_is_bounded_in_rows_and_bytes(
    delta, stage, group, online, mocker
):
    delta._stage_batch(_rows(range(50)), stage)
    table = online([])
    mocker.patch.object(
        feature_group_engine.FeatureGroupEngine, "_ONLINE_STEP", (20, 10**9)
    )
    _publish(group, stage, 50)
    assert table.steps == [("write", 20), ("write", 20), ("write", 10)]

    delta.PUBLISH_BATCH = (10, 10**9)
    mocker.patch.object(
        feature_group_engine.FeatureGroupEngine, "_ONLINE_STEP", (10**9, 1)
    )
    table.steps.clear()
    _publish(group, stage, 50)
    assert table.steps == [("write", 10)] * 5


def test_a_key_with_a_fraction_of_a_second_keeps_its_online_row(
    delta, stage, group, online
):
    """The online column holds whole seconds, so the key comes back without its fraction."""
    group._features.append(Feature("at", "timestamp", primary=True))
    group._primary_key = ["id", "at"]
    noon = datetime.datetime(2026, 12, 20, 12, tzinfo=datetime.timezone.utc)

    def rows(ids, micros, v):
        at = [noon + datetime.timedelta(seconds=i, microseconds=micros) for i in ids]
        return _rows(ids, v).append_column(
            "at", pa.array(at, pa.timestamp("us", tz="UTC"))
        )

    def cut(key):
        return key[0], key[1].replace(microsecond=0, tzinfo=None)

    deltalake.write_deltalake(
        delta._get_delta_rs_location(), rows(range(20), 250000, "old")
    )
    delta._stage_batch(rows(range(5, 25), 750000, "new"), stage)
    table = online(rows(range(20), 0, "old").to_pylist(), stored=cut)

    _publish(group, stage, 20)

    assert _ids(table) == list(range(5, 25))
    assert {row["v"] for row in table.rows.values()} == {"new"}


def _collated(text):
    """As utf8mb4_unicode_ci compares letters: without their case and accents, and without the spaces at the end."""
    plain = unicodedata.normalize("NFD", text).encode("ascii", "ignore").decode()
    return plain.lower().rstrip()


def _named(name, numbers, load):
    return pa.table({"id": [load] * len(numbers), "v": [f"{name}{i}" for i in numbers]})


@pytest.mark.parametrize("keeps_spelling", [False, True])
@pytest.mark.parametrize(
    ("before", "held", "arrives", "staged"),
    [
        ("Rene", "Rene", None, "ren\u00e9"),
        # The run before made its offline commit and died, so the online table has the old spelling.
        ("rene", "Rene", None, "rene"),
        ("rene", "Rene", None, "ren\u00e9"),
        # The online row has reached its time to live, or was never written.
        ("Rene", None, None, "rene"),
        # OnlineFS writes the rows of the last run while the keys are compared.
        ("rene", "Rene", "rene", "ren\u00e9"),
        ("rene", None, "rene", "ren\u00e9"),
    ],
)
def test_a_new_spelling_of_an_online_key_keeps_its_row(
    delta, stage, group, online, before, held, arrives, staged, keeps_spelling
):
    """The usual collation takes all of them for one key, so the delete of one meets the row of another."""
    group._primary_key = ["v"]
    count = 30
    # The first of the old keys are gone, and the others stand in the opposite order to the load's.
    old = list(range(count + 5))[::-1]
    deltalake.write_deltalake(delta._get_delta_rs_location(), _named(before, old, 1))
    delta._stage_batch(_named(staged, range(count), 2), stage)
    table = online(
        _named(held, old, 1).to_pylist() if held else [],
        compares=_collated,
        keeps_spelling=keeps_spelling,
        arrives=_named(arrives, old, 1).to_pylist() if arrives else [],
    )

    _publish(group, stage, count)

    assert set(table.rows) == {(f"rene{i}",) for i in range(count)}
    assert {row["id"] for row in table.rows.values()} == {2}


def test_a_key_of_two_texts_is_compared_as_a_whole(delta, stage, group, online):
    group._features[1:] = [Feature("place", "string"), Feature("letters", "string")]
    group._primary_key = ["place", "letters"]

    def rows(load, *keys):
        places, letters = zip(*keys, strict=True)
        ids = [load] * len(keys)
        return pa.table({"id": ids, "place": places, "letters": letters})

    old = rows(1, ("Oslo", "a"), ("Oslo", "b"), ("Bergen", "a"))
    deltalake.write_deltalake(delta._get_delta_rs_location(), old)
    delta._stage_batch(rows(2, ("Bergen", "c"), ("OSLO", "A")), stage)
    table = online(old.to_pylist(), compares=_collated)
    _publish(group, stage, 2)
    assert set(table.rows) == {("oslo", "a"), ("bergen", "c")}


def test_a_statement_holds_ten_thousand_of_the_longest_keys(online, group):
    """max_allowed_packet is 64 MiB on MySQL 8 by default, and an online key has at most 768 letters."""
    group._primary_key = ["v"]
    group._features[1:] = [Feature("v", "string")]
    table = online([])
    sent = []
    answer = table._stream_batches

    def listen(statement, *args, **kw):
        if not isinstance(statement, str) and "keys" in statement._bindparams:
            sent.append(statement._bindparams["keys"].value)
        return answer(statement, *args, **kw)

    table._stream_batches = listen
    keys = pa.table({"v": ["\U0001f363" * 768] * 10_001})
    compared = feature_group_engine.FeatureGroupEngine._keys_as_compared_online(
        group, keys, ["v"]
    )
    assert compared.num_rows == 10_001
    assert [len(json.loads(keys)) for keys in sent] == [10_000, 1]
    assert len(sent[0].encode()) < 32 * 1024 * 1024


def test_a_key_of_an_unknown_type_is_refused_before_anything_is_read(
    delta, stage, group, online, mocker
):
    group._primary_key = ["v"]
    deltalake.write_deltalake(
        delta._get_delta_rs_location(), _named("Rene", range(3), 1)
    )
    delta._stage_batch(_named("rene", range(3), 2), stage)
    table = online(_named("Rene", range(3), 1).to_pylist())
    before = pa.table({"v": pa.array(["Rene0"], pa.string_view())})
    mocker.patch.object(delta, "_keys_before_replace", return_value=before)
    with pytest.raises(FeatureStoreException, match="v has the type string_view"):
        _publish(group, stage, 3)
    assert not table.steps and _table(delta).version() == 0


def test_a_column_that_tells_spellings_apart_loses_the_old_one(
    delta, stage, group, online
):
    group._primary_key = ["v"]
    old = _named("Rene", range(30), 1)
    deltalake.write_deltalake(delta._get_delta_rs_location(), old)
    delta._stage_batch(_named("rene", range(30), 2), stage)
    table = online(old.to_pylist())
    _publish(group, stage, 30)
    assert set(table.rows) == {(f"rene{i}",) for i in range(30)}


@pytest.mark.parametrize("arrives", [True, False])
def test_a_key_that_is_not_online_yet_is_still_deleted(
    delta, stage, group, online, arrives
):
    """OnlineFS has not written the rows of the last run at the key read, so the version before alone knows their keys."""
    group._primary_key = ["v"]
    old = pa.table({"id": [1, 1], "v": ["late", "stays"]})
    deltalake.write_deltalake(delta._get_delta_rs_location(), old)
    delta._stage_batch(pa.table({"id": [2, 2], "v": ["stays", "comes"]}), stage)
    table = online([], compares=_collated, arrives=old.to_pylist() if arrives else [])
    _publish(group, stage, 2)
    assert ("delete", 1) in table.steps
    assert set(table.rows) == {("stays",), ("comes",)}


def test_a_timestamp_with_digits_is_cut_to_them(group):
    """What the user set as the online type says how many digits of a second the online column holds."""
    group._features.append(
        Feature("at", "timestamp", primary=True, online_type="timestamp(3)")
    )
    at = pa.array([1_797_768_001_123_987], pa.timestamp("us", tz="UTC"))
    keys = pa.table({"id": [1], "at": at})
    cut = feature_group_engine.FeatureGroupEngine._keys_as_stored_online(group, keys)
    assert cut["at"].cast(pa.int64()).to_pylist() == [1_797_768_001_123_000]
    group._embedding_index = EmbeddingIndex("vectors", [EmbeddingFeature("vec", 2)])
    group._features[-1]._online_type = None
    cut = feature_group_engine.FeatureGroupEngine._keys_as_stored_online(group, keys)
    assert cut["at"].cast(pa.int64()).to_pylist() == [1_797_768_001_123_000]


def test_a_time_in_the_key_of_a_vector_index_is_deleted_as_it_was_written(
    delta, stage, group, online, mocker
):
    """The id of a document has the microseconds of its key, and its field, which the pages give, the milliseconds."""
    group._features.append(Feature("at", "timestamp", primary=True))
    group._primary_key = ["id", "at"]
    group._embedding_index = EmbeddingIndex("vectors", [EmbeddingFeature("vec", 2)])

    def rows(ids, micros=123_987):
        at = pa.array([i * 1_000_000 + micros for i in ids], pa.int64())
        at = at.cast(pa.timestamp("us", tz="UTC"))
        return _rows(ids).append_column("at", at)

    deltalake.write_deltalake(delta._get_delta_rs_location(), rows(range(10)))
    delta._stage_batch(rows(range(3, 12)), stage)
    # Of a run that died there are 20 and 21 in the index, and the version before does not know them.
    documents = pa.concat_tables([rows(range(10)), rows([20, 21], 123_000)])
    table = online(documents.to_pylist())
    pages = [
        documents.select(["id", "at"]).cast(
            pa.schema([("id", pa.int64()), ("at", pa.timestamp("ms", tz="UTC"))]),
            safe=False,
        )
    ]
    mocker.patch.object(VectorDbClient, "_key_pages", return_value=pages)

    _publish(group, stage, 9)

    assert _ids(table) == list(range(3, 12))
    # 0, 1, 2, 20 and 21, and no mark for a key that lives.
    assert sum(n for step, n in table.steps if step == "delete") == 5


def test_the_pages_of_a_vector_index_hold_strings_and_times(group, mocker):
    group._features += [Feature("who", "string"), Feature("at", "timestamp")]
    group._primary_key = ["who", "at"]
    group._embedding_index = EmbeddingIndex(
        "vectors", [EmbeddingFeature("vec", 2)], col_prefix="7_"
    )
    key = {"who": "Ada", "at": 1_797_768_001_123}
    full = {"keys": {"buckets": [{"key": key}], "after_key": key}}
    client = mocker.patch("hsfs.core.vector_db_client.OpenSearchClientSingleton")
    search = client.return_value._search
    search.side_effect = [
        {"aggregations": full},
        {"aggregations": {"keys": {"buckets": []}}},
    ]

    (page,) = VectorDbClient._key_pages(group)

    sources = search.call_args.kwargs["body"]["aggs"]["keys"]["composite"]["sources"]
    assert sources == [
        {"who": {"terms": {"field": "7_who.keyword"}}},
        {"at": {"terms": {"field": "7_at"}}},
    ]
    assert page["who"].to_pylist() == ["Ada"]
    assert page["at"].cast(pa.int64()).to_pylist() == [1_797_768_001_123]

    # Keys that a missing shard holds would stay for good.
    shards = {"total": 2, "successful": 1, "failed": 1}
    search.side_effect = [{"_shards": shards, "aggregations": full}]
    with pytest.raises(
        FeatureStoreException, match="1 of 2 shards, so it cannot tell which keys"
    ):
        list(VectorDbClient._key_pages(group))


def test_an_online_read_that_fails_leaves_both_stores(delta, stage, group, online):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows([1, 2], "old"))
    delta._stage_batch(_rows([2, 3]), stage)
    table = online(_rows([1, 2], "old").to_pylist())
    read = table._stream_batches

    def fails(*_, **__):
        yield pa.RecordBatch.from_pylist([{"id": 1}])
        raise ConnectionError("the online store went away")

    table._stream_batches = fails
    with pytest.raises(ConnectionError):
        _publish(group, stage, 2)
    assert _read(delta) == {1: "old", 2: "old"}
    assert table.steps == []

    table._stream_batches = read
    _publish(group, stage, 2)
    assert _ids(table) == [2, 3]


def test_a_second_try_still_deletes_what_the_first_left_online(
    delta, stage, group, online
):
    """The offline commit is made by then, and the keys before it are those of the version before."""
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows([1, 2], "old"))
    delta._stage_batch(_rows([2, 3]), stage)
    table = online(_rows([2], "old").to_pylist())
    delete, asked = table._delete_dataframe_kafka, []

    def fails(*_):
        raise ConnectionError("Kafka went away")

    table._delete_dataframe_kafka = fails
    with pytest.raises(ConnectionError):
        _publish(group, stage, 2)
    assert _read(delta) == {2: "new", 3: "new"}

    table._delete_dataframe_kafka = lambda g, rows, *a: (
        asked.extend(rows["id"]),
        delete(g, rows),
    )
    _publish(group, stage, 2)
    assert asked == [1]
    assert _table(delta).version() == 1


def test_a_null_key_of_the_version_before_is_no_online_key(delta, stage, group, online):
    before = pa.table({"id": pa.array([1, None], pa.int64()), "v": ["old", "old"]})
    deltalake.write_deltalake(delta._get_delta_rs_location(), before)
    delta._stage_batch(_rows([1]), stage)
    table = online(_rows([1], "old").to_pylist())
    _publish(group, stage, 1)
    assert table.steps == [("write", 1)]


def test_the_keys_of_a_vector_index_are_read_past_one_page(
    delta, stage, group, online, mocker
):
    """After a run that ended behind its offline commit, only the index knows the keys that are gone."""
    group._embedding_index = EmbeddingIndex(
        "vectors", [EmbeddingFeature("vec", 2)], col_prefix="7_"
    )
    mocker.patch.object(VectorDbClient, "_KEYS_A_PAGE", 10)
    documents = list(range(35))

    def search(body, index):
        """OpenSearch's composite aggregation: the groups after a key, in order, one page of them."""
        assert (index, body["size"]) == ("vectors", 0)
        pages = body["aggs"]["keys"]["composite"]
        assert pages["sources"] == [{"id": {"terms": {"field": "7_id"}}}]
        after = pages.get("after", {"id": -1})["id"]
        page = [d for d in documents if d > after][: pages["size"]]
        answer = {"buckets": [{"key": {"id": d}, "doc_count": 1} for d in page]}
        if page:
            answer["after_key"] = {"id": page[-1]}
        return {"aggregations": {"keys": answer}}

    client = mocker.patch("hsfs.core.vector_db_client.OpenSearchClientSingleton")
    client.return_value._search.side_effect = search
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows(range(20)))
    delta._stage_batch(_rows(range(20)), stage)
    table = online(_rows(documents, "old").to_pylist())

    _publish(group, stage, 20)

    assert _ids(table) == list(range(20))


def test_a_batch_whose_writer_dies_in_the_middle_is_no_batch(stage):
    """The kernel ends the writer at 4 KB of a larger file, which leaves a part of it on disk."""
    pytest.importorskip("resource")
    writer = textwrap.dedent(
        """
        import resource, signal, sys
        import pyarrow as pa, pyarrow.parquet
        from hsfs.core.delta_engine import DeltaEngine

        batch = pa.table({"id": range(20000), "v": [str(i * 7919) for i in range(20000)]})
        delta = DeltaEngine.__new__(DeltaEngine)
        delta._replace_target = lambda: (None, batch.schema)
        signal.signal(signal.SIGXFSZ, signal.SIG_DFL)
        resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
        resource.setrlimit(resource.RLIMIT_FSIZE, (4096, 4096))
        delta._stage_batch(batch, sys.argv[1])
        """
    )
    ended = subprocess.run(
        [sys.executable, "-B", "-c", writer, stage], capture_output=True, timeout=120
    )
    assert ended.returncode == -signal.SIGXFSZ, ended.stderr
    (part,) = os.listdir(stage)
    assert os.path.getsize(os.path.join(stage, part)) == 4096
    assert DeltaEngine._staged_files(stage) == []


def test_insert_with_a_stage_leaves_both_stores_as_they_are(
    group, tmp_path, stage, monkeypatch, mocker
):
    """The whole way of `fg.insert` down to the staged file; only the calls to the backend and to Kafka are recorded."""
    group._online_enabled = True
    location = str(tmp_path / "table")
    deltalake.write_deltalake(location, _rows([1], "old"))
    executor = python_engine.Engine()
    monkeypatch.setattr(engine, "_get_instance", lambda: executor)
    monkeypatch.setattr(engine, "_get_type", lambda: "python")
    monkeypatch.setattr(DeltaEngine, "_setup_delta_rs", lambda self: None)
    monkeypatch.setattr(DeltaEngine, "_get_delta_rs_location", lambda self: location)
    monkeypatch.setattr(DeltaEngine, "_get_delta_rs_storage_options", lambda self: {})
    mocker.patch.object(group._great_expectation_engine, "_validate", return_value=None)
    kafka = mocker.patch.object(executor, "_write_dataframe_kafka")
    commit = mocker.patch("hsfs.core.feature_group_api.FeatureGroupApi._commit")
    group.statistics_config = False

    group.insert(
        _rows([1, 2]).to_pandas(), write_options={"replace": True, "stage": stage}
    )

    (file,) = DeltaEngine._staged_files(stage)
    assert pq.read_table(file).to_pydict() == {"id": [1, 2], "v": ["new", "new"]}
    table = deltalake.DeltaTable(location)
    assert table.version() == 0
    assert table.to_pyarrow_table().to_pydict() == {"id": [1], "v": ["old"]}
    kafka.assert_not_called()
    commit.assert_not_called()


def test_an_upsert_keeps_the_last_of_two_rows_in_one_batch(delta, stage):
    deltalake.write_deltalake(delta._get_delta_rs_location(), _rows([1], "old"))
    batch = pa.table({"id": [1, 1, 2, None], "v": ["a", "b", "c", "d"]})
    delta._stage_batch(batch, stage)
    delta._stage_batch(pa.table({"id": [2, None], "v": ["e", "f"]}), stage)

    delta._publish_replace(stage, 6, RUN, merge=True)

    assert _read(delta) == {1: "b", 2: "e", None: "f"}
    assert _table(delta).version() == 1


def test_an_upsert_holds_more_rows_than_the_reader_takes_at_once(delta, stage):
    ids = [i % 3000 for i in range(5000)]
    delta._stage_batch(pa.table({"id": ids, "v": [str(i) for i in range(5000)]}), stage)
    delta._stage_batch(_rows(range(2500, 3500), "second"), stage)
    delta._publish_replace(stage, 6000, RUN, merge=True)
    assert _read(delta) == {
        **{i: str(i + 3000 if i < 2000 else i) for i in range(2500)},
        **dict.fromkeys(range(2500, 3500), "second"),
    }


@pytest.mark.parametrize("setting", ["clustered", "old layout"])
def test_a_group_that_delta_rs_may_not_write_is_refused(delta, stage, setting, mocker):
    delta._stage_batch(_rows([1]), stage)
    if setting == "clustered":
        mocker.patch.object(delta, "_cluster_columns", return_value=["v"])
    else:
        delta._feature_group._partitioned_by = ["day"]
    for write in (
        lambda: delta._stage_batch(_rows([2]), stage),
        lambda: delta._publish_replace(stage, 1, RUN),
    ):
        with pytest.raises(FeatureStoreException, match="clustered|removed"):
            write()
    assert len(delta._staged_files(stage)) == 1
    assert not os.path.exists(delta._get_delta_rs_location())


def test_a_column_of_empty_lists_has_values(delta, stage):
    delta._feature_group.features.append(Feature("tags", "array<string>"))
    lists = pa.list_(pa.string())
    deltalake.write_deltalake(
        delta._get_delta_rs_location(),
        _rows([1], "old").append_column("tags", pa.array([["a"]], lists)),
    )
    delta._stage_batch(
        _rows([1, 2]).append_column("tags", pa.array([[], []], lists)), stage
    )
    delta._publish_replace(stage, 2, RUN)
    # The file itself: delta-rs logs a null count for empty lists that to_pyarrow_table then takes for null lists.
    (file,) = _table(delta).file_uris()
    assert pq.read_table(file)["tags"].to_pylist() == [[], []]


def test_our_own_commit_is_registered_after_another_writers(delta, stage, mocker):
    location = delta._get_delta_rs_location()
    deltalake.write_deltalake(location, _rows([1], "old"))
    delta._stage_batch(_rows([1, 2, 3]), stage)
    write = deltalake.write_deltalake

    def and_another_writer(*args, **kwargs):
        write(*args, **kwargs)
        write(location, _rows([7], "theirs"), mode="append")

    mocker.patch.object(deltalake, "write_deltalake", and_another_writer)
    delta._publish_replace(stage, 3, RUN)

    commit = delta._feature_group_api._commit.call_args.args[1]
    assert commit.rows_inserted == 3
    assert _table(delta).version() == 2


def _timed(ids, days, v="new"):
    """Rows with an event time, `days` before now."""
    now = datetime.datetime.now(datetime.timezone.utc)
    at = [now - datetime.timedelta(days=d) for d in days]
    return _rows(ids, v).append_column("at", pa.array(at, pa.timestamp("us", tz="UTC")))


def _with_event_time(group):
    group._features.append(Feature("at", "timestamp"))
    group._event_time = "at"


def test_the_newest_row_of_a_key_stands_online_in_whichever_step_it_comes(
    delta, stage, group, online, in_steps
):
    """The rows for the online table are chosen once: a later step has an older row of key 1."""
    _with_event_time(group)
    old = _timed([1, 99], [30, 30], "old")
    deltalake.write_deltalake(delta._get_delta_rs_location(), old)
    ids = [*range(1, 11), *range(1, 11)]
    load = _timed(ids, range(20))
    load = load.set_column(1, "v", pa.array(["newest"] * 10 + ["older"] * 10))
    delta._stage_batch(load, stage)
    table = online(old.to_pylist())

    _publish(group, stage, 20)

    assert len([step for step in table.steps if step[0] == "write"]) > 1
    assert _ids(table) == list(range(1, 11))
    assert {row["v"] for row in table.rows.values()} == {"newest"}


def test_the_later_of_two_rows_with_one_event_time_stands_online(
    delta, stage, group, online
):
    _with_event_time(group)
    first = _timed([1], [1], "first")
    delta._stage_batch(first, stage)
    delta._stage_batch(first.set_column(1, "v", pa.array(["second"])), stage)
    table = online([])
    _publish(group, stage, 2)
    assert [row["v"] for row in table.rows.values()] == ["second"]


_NEWEST = {"online_ingestion_options": {"upsert_if_newer": True}}
_UNMARKED = {
    "online_ingestion_options": {"upsert_if_newer": True, "mark_online_rows": False}
}


@pytest.mark.parametrize("ttl, options", [(5, _NEWEST), (None, _UNMARKED)])
def test_the_newest_new_row_stands_online_for_a_caller_who_asks_for_it(
    delta, stage, group, online, ttl, options
):
    """OnlineFS is told to replace the old rows whatever their event time, so it cannot choose among the new ones."""
    _with_event_time(group)
    if ttl:
        group._ttl, group._ttl_enabled = ttl * 86400, True
    load = _timed([1, 1, 2], [0, 2, 1]).set_column(1, "v", pa.array(["a", "b", "c"]))
    delta._stage_batch(load, stage)
    table = online([])
    _publish(group, stage, 3, write_options=options)
    assert {key[0]: row["v"] for key, row in table.rows.items()} == {1: "a", 2: "c"}


def test_a_row_without_an_event_time_is_older_than_one_with_it(
    delta, stage, group, online
):
    """A key that has no other row still goes online, and a row without a key does not."""
    _with_event_time(group)
    now = datetime.datetime.now(datetime.timezone.utc)
    load = pa.table(
        {
            "id": pa.array([1, 1, 2, 2, None], pa.int64()),
            "v": ["timed", "not", "first", "last", "no key"],
            "at": pa.array([now, None, None, None, now], pa.timestamp("us", tz="UTC")),
        }
    )
    delta._stage_batch(load, stage)
    table = online([])
    _publish(group, stage, 5)
    assert {key[0]: row["v"] for key, row in table.rows.items()} == {
        1: "timed",
        2: "last",
    }


_BIG = 9_007_199_254_740_993  # The first whole number that a float cannot hold.
_NOON = datetime.datetime(2026, 12, 31, 12, 0, 0, 123456, tzinfo=datetime.timezone.utc)


@pytest.mark.parametrize(
    "kind, arrow, values",
    [
        ("bigint", pa.int64(), [_BIG, None]),
        ("bigint", pa.int64(), [None, None]),
        ("int", pa.int32(), [1, None]),
        ("double", pa.float64(), [1.5, None]),
        ("boolean", pa.bool_(), [True, None]),
        ("string", pa.string(), ["a", None]),
        ("date", pa.date32(), [datetime.date(2026, 12, 31), None]),
        ("timestamp", pa.timestamp("us", tz="UTC"), [_NOON, None]),
        ("float", pa.float32(), [1.5, None]),
        ("binary", pa.binary(), [b"\x00\xff", None]),
        (
            "decimal(20,2)",
            pa.decimal128(20, 2),
            [decimal.Decimal("90071992547409.93"), None],
        ),
        (
            "array<map<string,bigint>>",
            pa.list_(pa.map_(pa.string(), pa.int64())),
            [[{"k": _BIG}, None], None],
        ),
        ("array<bigint>", pa.list_(pa.int64()), [[_BIG, None], None]),
        ("struct<a:bigint>", pa.struct([("a", pa.int64())]), [{"a": None}, {"a": 2}]),
        ("map<string,bigint>", pa.map_(pa.string(), pa.int64()), [{"k": None}, None]),
        ("map<string,bigint>", pa.map_(pa.string(), pa.int64()), [{"k": _BIG}, {}]),
    ],
)
def test_a_value_goes_online_as_it_is_also_beside_a_null(
    delta, stage, group, online, kind, arrow, values
):
    group._features.append(Feature("c", kind))

    def pairs_of(value):
        """A map as a list of pairs, which is how pyarrow takes it."""
        if isinstance(value, dict) and "map" in kind:
            return list(value.items())
        return [pairs_of(v) for v in value] if isinstance(value, list) else value

    pairs = [pairs_of(value) for value in values]
    delta._stage_batch(_rows([1, 2]).append_column("c", pa.array(pairs, arrow)), stage)
    table = online([])
    _publish(group, stage, 2, allow_empty_columns=True)
    assert [table.rows[(key,)]["c"] for key in (1, 2)] == values


def test_a_new_row_that_has_expired_takes_its_old_online_row_along(
    delta, stage, group, online
):
    _with_event_time(group)
    group._ttl, group._ttl_enabled = 5 * 86400, True
    old = _timed([1, 2], [1, 1], "old")
    deltalake.write_deltalake(delta._get_delta_rs_location(), old)
    delta._stage_batch(_timed([1, 2], [9, 0]), stage)
    table = online(old.to_pylist())

    _publish(group, stage, 2)

    assert {key[0]: row["v"] for key, row in table.rows.items()} == {2: "new"}


class _Insert:
    """`fg.insert` as a program calls it, onto a Delta table on disk and an `_Online`. The backend's clear removes the table, as the real one does."""

    def __init__(self, group, location, monkeypatch, mocker):
        self.group, self.location, self.online = group, location, None
        self.executor = python_engine.Engine()
        self.monkeypatch = monkeypatch
        monkeypatch.setattr(engine, "_get_instance", lambda: self.executor)
        monkeypatch.setattr(engine, "_get_type", lambda: "python")
        monkeypatch.setattr(DeltaEngine, "_setup_delta_rs", lambda _: None)
        monkeypatch.setattr(DeltaEngine, "_get_delta_rs_location", lambda _: location)
        monkeypatch.setattr(DeltaEngine, "_get_delta_rs_storage_options", lambda _: {})
        mocker.patch.object(
            group._great_expectation_engine, "_validate", return_value=None
        )
        mocker.patch(
            "hsfs.constructor.query.Query._prep_read",
            return_value=("SELECT 1", mocker.Mock()),
        )
        api = "hsfs.core.feature_group_api.FeatureGroupApi."
        self.commit = mocker.patch(api + "_commit")
        self.clear = mocker.patch(api + "_delete_content", side_effect=self._clear)
        group.statistics_config = False

    def _clear(self, _group):
        shutil.rmtree(self.location)
        if self.online:
            self.online.rows.clear()

    def goes_online(self, rows):
        self.group._online_enabled = True
        self.online = _Online(self.group, rows)
        for name in (
            "_write_dataframe_kafka",
            "_delete_dataframe_kafka",
            "_stream_batches",
        ):
            self.monkeypatch.setattr(self.executor, name, getattr(self.online, name))

    def __call__(self, rows, **kw):
        frame = rows.to_pandas() if isinstance(rows, pa.Table) else rows
        self.group.insert(frame, overwrite=True, **kw)

    def offline(self):
        return (
            deltalake.DeltaTable(self.location)
            .to_pyarrow_table()
            .sort_by("id")
            .to_pylist()
        )

    def ids(self):
        return [row["id"] for row in self.offline()]


@pytest.fixture
def overwrite(group, tmp_path, monkeypatch, mocker):
    return _Insert(group, str(tmp_path / "table"), monkeypatch, mocker)


@pytest.mark.parametrize("is_online", [False, True])
def test_an_overwrite_whose_write_fails_leaves_the_old_rows(
    overwrite, is_online, monkeypatch
):
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    if is_online:
        overwrite.goes_online(old.to_pylist())

    def breaks(*_, **__):
        raise OSError("the connection is lost")

    monkeypatch.setattr(deltalake, "write_deltalake", breaks)
    with pytest.raises(OSError, match="lost"):
        overwrite(_rows([2, 3]))

    assert overwrite.offline() == old.to_pylist()
    assert deltalake.DeltaTable(overwrite.location).version() == 0
    if is_online:
        assert _ids(overwrite.online) == [1, 2]


def test_an_overwrite_replaces_the_rows_in_one_commit_and_keeps_the_versions(overwrite):
    deltalake.write_deltalake(overwrite.location, _rows([1, 2], "old"))
    overwrite(_rows([2, 3, 3]))
    assert overwrite.ids() == [2, 3, 3]
    assert {row["v"] for row in overwrite.offline()} == {"new"}
    before = deltalake.DeltaTable(overwrite.location)
    before.load_as_version(0)
    assert before.to_pyarrow_table()["v"].to_pylist() == ["old", "old"]
    overwrite.clear.assert_not_called()
    overwrite.commit.assert_called_once()


def test_an_overwrite_of_an_online_group_replaces_both_stores(overwrite, in_steps):
    old = _rows(range(30), "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    overwrite(_rows(range(10, 50)))
    assert overwrite.ids() == _ids(overwrite.online) == list(range(10, 50))
    assert {row["v"] for row in overwrite.online.rows.values()} == {"new"}
    assert min(map(len, overwrite.online.seen)) > 0
    overwrite.clear.assert_not_called()


@pytest.mark.parametrize("is_online", [False, True])
def test_an_overwrite_with_no_rows_empties_the_group(overwrite, is_online):
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    if is_online:
        overwrite.goes_online(old.to_pylist())
    overwrite(old.to_pandas().head(0))
    assert overwrite.offline() == []
    if is_online:
        assert not overwrite.online.rows


@pytest.mark.parametrize("is_online", [False, True])
def test_an_overwrite_may_leave_a_column_without_values(overwrite, is_online):
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    if is_online:
        overwrite.goes_online(old.to_pylist())
    overwrite(old.to_pandas().assign(v=None))
    assert overwrite.offline() == [{"id": 1, "v": None}, {"id": 2, "v": None}]


@pytest.mark.parametrize("newest_is_last", [False, True])
def test_an_overwrite_with_a_time_to_live_leaves_the_newest_row_of_a_key_online(
    overwrite, group, newest_is_last
):
    """OnlineFS is told to replace the old rows whatever their event time, so it would keep the row that is sent last."""
    _with_event_time(group)
    group._ttl, group._ttl_enabled = 5 * 86400, True
    old = _timed([1, 2], [1, 1], "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    ages = [2, 0] if newest_is_last else [0, 2]
    names = ["older", "newest"] if newest_is_last else ["newest", "older"]
    # Of key 2 both rows have expired.
    load = _timed([1, 1, 2, 2], [*ages, 9, 8])
    load = load.set_column(1, "v", pa.array([*names, "expired", "expired"]))
    overwrite(load)
    assert {k[0]: r["v"] for k, r in overwrite.online.rows.items()} == {1: "newest"}
    assert overwrite.ids() == [1, 1, 2, 2]


def test_an_overwrite_that_does_not_fit_the_table_changes_nothing(overwrite):
    """A frame without a column of the group, and a table on disk without one: both are refused, and the rows stay."""
    ids = pa.table({"id": [1, 2]})
    deltalake.write_deltalake(overwrite.location, ids)
    with pytest.raises(FeatureStoreException, match="missing from input dataframe"):
        overwrite(ids)
    with pytest.raises(Exception, match="(?i)schema|column|field"):
        overwrite(_rows([3]))
    assert overwrite.offline() == ids.to_pylist()


def test_an_overwrite_keeps_the_partitions(overwrite, group):
    group._partition_key = ["v"]
    deltalake.write_deltalake(overwrite.location, _rows([1], "old"), partition_by=["v"])
    overwrite(_rows([2, 3]))
    table = deltalake.DeltaTable(overwrite.location)
    assert overwrite.ids() == [2, 3]
    assert table.metadata().partition_columns == ["v"]


def test_an_overwrite_offline_alone_deletes_the_online_rows(overwrite):
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    overwrite(_rows([2, 3]), storage="offline")
    assert overwrite.ids() == [2, 3]
    assert not overwrite.online.rows


def test_an_overwrite_online_alone_leaves_the_offline_rows(overwrite):
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    overwrite(_rows([2, 3]), storage="online")
    assert overwrite.offline() == old.to_pylist()
    assert {key[0]: row["v"] for key, row in overwrite.online.rows.items()} == {
        2: "new",
        3: "new",
    }


def test_an_overwrite_online_alone_is_refused_where_it_would_clear_the_offline_rows(
    overwrite, group
):
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    group._stream = True
    with pytest.raises(FeatureStoreException, match="Nothing was changed"):
        overwrite(_rows([2, 3]), storage="online")
    overwrite.clear.assert_not_called()


def test_an_overwrite_of_a_stream_still_clears(overwrite, group, monkeypatch):
    deltalake.write_deltalake(overwrite.location, _rows([1], "old"))
    group._stream = True
    sent = []
    monkeypatch.setattr(
        overwrite.executor, "_run_materialization_job", lambda *a: sent.append(a)
    )
    overwrite(_rows([2]))
    overwrite.clear.assert_called_once()
    assert len(sent) == 1


@pytest.mark.parametrize("is_online", [False, True])
def test_a_second_overwrite_with_the_same_transaction_stands(overwrite, is_online):
    deltalake.write_deltalake(overwrite.location, _rows([1], "old"))
    if is_online:
        overwrite.goes_online(_rows([1], "old").to_pylist())
    overwrite(_rows([2]), write_options={"commit_properties": RUN})
    overwrite(_rows([3, 4]), write_options={"commit_properties": RUN})
    assert overwrite.ids() == [3, 4]
    assert deltalake.DeltaTable(overwrite.location).transaction_version("load-7") == 1


def test_an_overwrite_replaces_an_online_row_with_a_newer_event_time(overwrite, group):
    _with_event_time(group)
    old = _timed([1], [0], "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    given = {"online_ingestion_options": {"upsert_if_newer": True, "timeout": 5}}
    overwrite(_timed([1], [3]), write_options=given)
    sent = overwrite.online.options[-1]
    assert not sent["online_ingestion_options"]["upsert_if_newer"]
    assert sent["online_ingestion_options"]["timeout"] == 5
    assert given["online_ingestion_options"]["upsert_if_newer"]


def test_two_threads_write_two_delta_tables(tmp_path):
    """In a process of its own with a time limit, since two writes at once in one process hung in a trial."""
    program = textwrap.dedent(
        """
        import os, sys, threading
        import deltalake, pyarrow as pa
        rows = lambda n: pa.table({"id": range(n)})
        places = [f"{sys.argv[1]}/{name}" for name in "ab"]
        for place in places:
            deltalake.write_deltalake(place, rows(5))
        def run(place):
            for n in range(1, 6):
                deltalake.write_deltalake(place, rows(n), mode="overwrite")
        threads = [threading.Thread(target=run, args=(place,)) for place in places]
        [t.start() for t in threads]
        [t.join() for t in threads]
        print([deltalake.DeltaTable(place).to_pyarrow_table().num_rows for place in places], flush=True)
        # Arrow's exit handler can wait for a thread of the read for good (apache/arrow#50482).
        os._exit(0)
        """
    )
    done = subprocess.run(
        [sys.executable, "-c", program, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.stdout.strip() == "[5, 5]", done.stderr


def test_an_overwrite_waits_once_for_every_online_step(overwrite, in_steps, mocker):
    """A wait in each step made an overwrite of 20,000 rows take 39 seconds and more, where the clear and a plain insert took 11."""
    old = _rows(range(30), "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    wait = mocker.patch("hsfs.core.kafka_engine._wait_for_online_ingestion")
    wait.side_effect = lambda *_: waited.append(len(overwrite.online.steps))
    waited = []

    overwrite(_rows(range(20, 50)), wait=True)

    steps = len(overwrite.online.steps)
    assert steps > 2 and waited == [steps] * steps
    assert not any(o["wait_for_online_ingestion"] for o in overwrite.online.options)
    assert all(call.args[2]["wait_for_online_ingestion"] for call in wait.mock_calls)
    assert [call.args[1]["step"] for call in wait.mock_calls] == [*range(1, steps + 1)]


def test_the_timeout_is_for_all_online_steps_together(overwrite, in_steps, mocker):
    old = _rows(range(30), "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    clock = mocker.patch("hsfs.core.feature_group_engine.time")
    clock.monotonic.return_value = 0
    left = []

    def wait(_group, _headers, options):
        left.append(options["online_ingestion_options"]["timeout"])
        clock.monotonic.return_value += 4

    mocker.patch("hsfs.core.kafka_engine._wait_for_online_ingestion", side_effect=wait)
    options = {"online_ingestion_options": {"timeout": 10}}
    with pytest.warns(UserWarning, match="timeout of 10 seconds was exceeded"):
        overwrite(_rows(range(20, 50)), wait=True, write_options=options)
    assert left == [10, 6, 2]

    left.clear()
    options = {"online_ingestion_options": {"timeout": 0}}
    overwrite(_rows(range(40, 70)), wait=True, write_options=options)
    assert len(left) > 2 and set(left) == {0}

    left.clear()
    options = {"online_ingestion_options": {"timeout": None}}
    overwrite(_rows(range(50, 80)), write_options=options)
    assert not left and _ids(overwrite.online) == list(range(50, 80))


def test_a_pandas_without_arrow_columns_is_refused_before_anything_changes(
    overwrite, monkeypatch
):
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    monkeypatch.delattr("pandas.ArrowDtype")
    with pytest.raises(FeatureStoreException, match="pandas 1.5 or newer"):
        overwrite(_rows([2, 3]))
    assert overwrite.offline() == old.to_pylist() and _ids(overwrite.online) == [1, 2]


@pytest.mark.parametrize(
    "key",
    [
        pa.array([7]),
        pa.array(["Ren\u00e9 "]),
        pa.array([_NOON], pa.timestamp("us", tz="UTC")),
        pa.array([_NOON.replace(tzinfo=None)], pa.timestamp("us")),
        pa.array([datetime.date(2026, 12, 31)]),
        pa.array([decimal.Decimal("1.50")], pa.decimal128(10, 2)),
    ],
    ids=lambda key: str(key.type),
)
def test_a_write_and_a_delete_of_one_key_go_to_one_partition(key):
    """A record's partition follows the text of its key, and in one partition the delete stays behind the write before it."""
    batch = pa.RecordBatch.from_arrays([key], ["id"])
    written = feature_group_engine.FeatureGroupEngine._online_frame([batch])
    texts = [
        str(row["id"])
        for frame in (written, batch.to_pandas())
        for row in python_engine.Engine._iter_dataframe_rows(frame)
    ]
    assert texts[0] == texts[1]


def test_a_polars_overwrite_goes_online(overwrite, group):
    """A whole number beside a null, and a key without an event time."""
    pl = pytest.importorskip("polars")
    _with_event_time(group)
    group._features.append(Feature("n", "bigint"))
    n = pa.array([_BIG, None], pa.int64())
    old = _timed([1, 2], [1, 1], "old").append_column("n", n)
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    at = pa.array([None, old["at"][1].as_py()], old["at"].type)
    new = _rows([2, 3]).append_column("at", at).append_column("n", n)
    overwrite(pl.from_arrow(new))
    assert overwrite.ids() == [2, 3]
    rows = {key[0]: (row["v"], row["n"]) for key, row in overwrite.online.rows.items()}
    assert rows == {2: ("new", _BIG), 3: ("new", None)}


def test_the_next_overwrite_sets_both_stores_right_behind_one_that_broke(
    overwrite, in_steps, monkeypatch
):
    old = _rows(range(30), "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    write, written = overwrite.online._write_dataframe_kafka, []

    def breaks(*args):
        if len(written) == 3:
            raise OSError("the broker is gone")
        written.append(1)
        return write(*args)

    monkeypatch.setattr(overwrite.executor, "_write_dataframe_kafka", breaks)
    with pytest.raises(OSError, match="broker"):
        overwrite(_rows(range(20, 50)))
    assert overwrite.ids() == list(range(20, 50))
    assert {row["v"] for row in overwrite.online.rows.values()} == {"old", "new"}

    monkeypatch.setattr(overwrite.executor, "_write_dataframe_kafka", write)
    overwrite(_rows(range(25, 60), "newest"))
    assert overwrite.ids() == _ids(overwrite.online) == list(range(25, 60))
    assert {row["v"] for row in overwrite.online.rows.values()} == {"newest"}


@pytest.mark.parametrize("overwrites_first", [True, False])
def test_an_overwrite_in_a_multi_part_insert_has_headers_of_its_own(
    overwrite, group, monkeypatch, mocker, overwrites_first
):
    """A multi-part insert keeps the headers of its first batch: an overwrite would hand on its own ones, or take those of an insert."""
    old = _rows([1, 2], "old")
    deltalake.write_deltalake(overwrite.location, old)
    overwrite.goes_online(old.to_pylist())
    producers, calls = [], []

    def resources(_group, options, *_, **__):
        newer = (options.get("online_ingestion_options") or {}).get("upsert_if_newer")
        producers.append(mocker.Mock(name=f"producer {len(producers)}"))
        producers[-1].flush.side_effect = lambda: calls.append("flush")
        return producers[-1], {"newer": bool(newer)}, {}, None

    monkeypatch.setattr(kafka_engine, "_init_kafka_resources", resources)
    write = overwrite.online._write_dataframe_kafka

    def record(group, rows, options, *args):
        headers = kafka_engine._get_kafka_resources(group, options)[1]
        calls.append((sorted(rows["id"]), headers["newer"]))
        return write(group, rows, options, *args)

    monkeypatch.setattr(overwrite.executor, "_write_dataframe_kafka", record)
    batches = [([5, 6], overwrites_first), ([7, 8], not overwrites_first), ([9], False)]
    with group.multi_part_insert() as part:
        for ids, whole in batches:
            part.insert(
                _rows(ids).to_pandas(),
                overwrite=whole,
                write_options={**_NEWEST, "mode": "append"} if not whole else _NEWEST,
            )

    if overwrites_first:
        assert calls == [([5, 6], False), ([7, 8], True), ([9], True), "flush"]
        assert overwrite.ids() == _ids(overwrite.online) == [5, 6, 7, 8, 9]
    else:
        # The rows of the batch before are delivered first, so that the overwrite's own changes come behind them.
        assert calls == [([5, 6], True), "flush", ([7, 8], False), ([9], True), "flush"]
        assert overwrite.ids() == _ids(overwrite.online) == [7, 8, 9]
    assert not group._multi_part_insert
