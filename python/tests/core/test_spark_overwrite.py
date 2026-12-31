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

"""An overwrite from Spark on a real Delta table on disk. What Spark sends to the online store is decoded from its own Avro records; only the backend and Kafka are away."""

import datetime
import decimal
import io
import json
import os
import pathlib
import shutil
import time
import uuid

import pyarrow as pa
import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import engine, feature_group
from hsfs.core import feature_group_engine, kafka_engine, spark_overwrite
from hsfs.core.delta_engine import DeltaEngine
from hsfs.core.vector_db_client import VectorDbClient
from hsfs.engine import spark as spark_engine
from hsfs.feature import Feature
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from tests.core.test_delta_publish_replace import _AVRO, _Online


fastavro = pytest.importorskip("fastavro")
KINDS = {**_AVRO, "string": "string"}
_CATALOG = "spark.sql.catalog.spark_catalog"


@pytest.fixture(scope="module")
def session():
    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()
    session = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        # Not Class.forName, which does not see the jars that Spark itself was given.
        loader = session._jvm.java.lang.Thread.currentThread().getContextClassLoader()
        loader.loadClass("io.delta.sql.DeltaSparkSessionExtension")
    except Exception:
        session.stop()
        missing = "Spark has no Delta jar: name io.delta:delta-spark_4.1_2.13 in PYSPARK_SUBMIT_ARGS"
        if os.environ.get("HOPSWORKS_REQUIRE_DELTA_SPARK"):
            pytest.fail(missing)
        pytest.skip(missing)
    yield session
    session.stop()


class _Table:
    """`fg.insert(df, overwrite=True)` as a PySpark program calls it. The backend's clear removes the rows of both stores, as the real one does."""

    def __init__(self, session, tmp_path, monkeypatch, mocker):
        self.session, self.location = session, str(tmp_path / "table")
        self.sent, self.online, self.records = [], None, tmp_path / "kafka"
        # The keys of the deletes as they are sent. Kafka may bring one behind the new row, so the rows alone do not show a wrong one.
        self.deleted = []
        engine_class = type(
            "Engine",
            (spark_engine.Engine,),
            {"_create_spark_session": lambda _: session},
        )
        self.engine = engine_class()
        self.engine.KAFKA_FORMAT = "parquet"
        monkeypatch.setattr(engine, "_get_instance", lambda: self.engine)
        monkeypatch.setattr(engine, "_get_type", lambda: "spark")
        self.group = feature_group.FeatureGroup(
            name="t",
            version=1,
            featurestore_id=1,
            primary_key=["id"],
            partition_key=[],
            time_travel_format="DELTA",
            online_enabled=False,
            features=[Feature("id", "bigint", primary=True), Feature("v", "string")],
            id=1,
            statistics_config=False,
        )
        self.group.feature_store = mocker.Mock(project_id=1)
        monkeypatch.setattr(
            feature_group.FeatureGroup,
            "prepare_spark_location",
            lambda _: self.location,
        )
        mocker.patch.object(
            self.group._great_expectation_engine, "_validate", return_value=None
        )
        mocker.patch(
            "hsfs.constructor.query.Query._prep_read",
            return_value=("SELECT 1", mocker.Mock()),
        )
        mocker.patch.object(
            kafka_engine, "_get_kafka_config", side_effect=self._records_of_a_write
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            side_effect=lambda _, ingestion: (
                self.sent.append(ingestion.num_entries)
                or mocker.Mock(id=len(self.sent))
            ),
        )
        self.wait = mocker.patch.object(kafka_engine, "_wait_for_online_ingestion")
        self.wait.side_effect = self._arrive
        api = "hsfs.core.feature_group_api.FeatureGroupApi."
        self.commit = mocker.patch(api + "_commit")
        self.clear = mocker.patch(api + "_delete_content", side_effect=self._clear)

    def _clear(self, _group):
        shutil.rmtree(self.location)
        if self.online:
            self.online.rows.clear()

    def features(self, **kinds):
        self.group._features = [
            Feature(n, k, primary=n in self.group.primary_key) for n, k in kinds.items()
        ]

    def frame(self, rows, schema="id bigint, v string"):
        return self.session.createDataFrame(rows, schema)

    def holds(self, frame, online=None, **kw):
        """The table on disk before the overwrite, and with `online` rows a group that is online."""
        self.session.conf.set(_CATALOG, DeltaEngine.DELTA_GLUE_CATALOG_IMPL)
        frame.write.format("delta").mode("append").partitionBy(
            self.group.partition_key
        ).save(self.location)
        if online is None:
            return
        self.group._online_enabled = True
        self.online = _Online(self.group, online, **kw)
        self.engine._online_reader = self.online
        fields = [
            {"name": f.name, "type": ["null", KINDS[f.type]]}
            for f in self.group.columns
        ]
        self.group._subject = {
            "id": 1,
            "schema": json.dumps({"type": "record", "name": "row", "fields": fields}),
        }

    def _records_of_a_write(self, _store, options, engine):
        return {**options, "path": str(self.records / str(len(self.sent)))}

    def _arrive(self, _group, headers, options):
        """OnlineFS takes the records of one write."""
        schema = json.loads(self.group._get_encoded_avro_schema())
        types = {f.name: ["null", KINDS[f.type]] for f in self.group.columns}
        deletes = headers.get("operation") == b"delete"
        records = self.session.read.parquet(options["path"]).collect()
        assert len(records) == self.sent[-1], "a wait would never end"
        for record in records:
            row = fastavro.schemaless_reader(io.BytesIO(record["value"]), schema)
            for name in self.group.get_complex_features():
                if row[name] is not None:
                    row[name] = fastavro.schemaless_reader(
                        io.BytesIO(row[name]), types[name]
                    )
            key = self.online._key(row)
            if deletes:
                self.deleted.append(tuple(row[n] for n in self.group.primary_key))
                self.online.rows.pop(key, None)
            else:
                self.online.rows[key] = row
        self.online.steps.append(("delete" if deletes else "write", len(records)))
        self.online.seen.append(set(self.online.rows))
        self.online.options.append(options)
        assert "upsertIfNewer" not in headers

    def __call__(self, frame, **kw):
        # The session of a new job has no log of Delta's open and names no catalog of it. The client sets that one, and Delta's own calls fail before it.
        self.session.conf.unset(_CATALOG)
        self.session._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()
        try:
            self.group.insert(frame, overwrite=True, **kw)
        finally:
            # For the reads of the test itself.
            self.session.conf.set(_CATALOG, DeltaEngine.DELTA_GLUE_CATALOG_IMPL)

    def offline(self, version=None):
        read = self.session.read.format("delta")
        read = read if version is None else read.option("versionAsOf", version)
        return sorted(tuple(r) for r in read.load(self.location).collect())

    def online_rows(self, name="v"):
        return {key[0]: row[name] for key, row in self.online.rows.items()}

    def version(self):
        history = self.session.sql(f"DESCRIBE HISTORY delta.`{self.location}`")
        return history.agg(F.max("version")).collect()[0][0]

    def left_over(self):
        return [p.name for p in pathlib.Path(self.location).glob("_overwrite_*")]


@pytest.fixture
def table(session, tmp_path, monkeypatch, mocker):
    return _Table(session, tmp_path, monkeypatch, mocker)


def _dicts(rows):
    return [{"id": i, "v": v} for i, v in rows]


OLD = [(1, "old"), (2, "old")]
NEW = [(2, "new"), (3, "new")]


@pytest.mark.parametrize("is_online", [False, True])
def test_a_write_that_breaks_leaves_the_old_rows(table, is_online):
    table.holds(table.frame(OLD), _dicts(OLD) if is_online else None)
    broken = table.session.range(4).select(
        "id", F.expr("CASE WHEN id = 3 THEN raise_error('broke') ELSE 'new' END AS v")
    )
    # The checks of the client read the frame too, in front of the write.
    unchecked = {"schema_validation": False}
    with pytest.raises(Exception, match="broke"):
        table(broken, validation_options=unchecked)
    assert table.offline() == OLD and table.version() == 0
    table.clear.assert_not_called()
    if is_online:
        assert table.online_rows() == dict(OLD) and not table.left_over()


@pytest.mark.parametrize(
    "is_online, kind",
    [(False, "spark"), (True, "spark"), (True, "spark-no-metastore")],
)
def test_an_overwrite_replaces_both_stores_in_one_commit(
    table, monkeypatch, is_online, kind
):
    monkeypatch.setattr(engine, "_get_type", lambda: kind)
    table.holds(table.frame(OLD), _dicts(OLD) if is_online else None)
    table(table.frame(NEW))
    assert table.offline() == NEW and table.offline(version=0) == OLD
    assert table.version() == 1
    table.commit.assert_called_once()
    table.clear.assert_not_called()
    if is_online:
        assert table.online_rows() == dict(NEW) and not table.left_over()


@pytest.mark.parametrize("is_online", [False, True])
def test_no_rows_empty_the_group(table, is_online):
    table.holds(table.frame(OLD), _dicts(OLD) if is_online else None)
    table(table.frame([]))
    assert table.offline() == []
    assert not is_online or not table.online.rows


@pytest.mark.parametrize("mode", ["session", "option"])
def test_dynamic_partition_mode_leaves_no_old_partition(table, mode):
    table.group._partition_key = ["v"]
    table.holds(table.frame([(1, "a"), (2, "b")]))
    setting = "spark.sql.sources.partitionOverwriteMode"
    options = {"PartitionOverwriteMode": "dynamic"} if mode == "option" else None
    if mode == "session":
        table.session.conf.set(setting, "dynamic")
    try:
        table(table.frame([(3, "a")]), write_options=options)
    finally:
        table.session.conf.unset(setting)
    assert table.offline() == [(3, "a")]
    detail = table.session.sql(f"DESCRIBE DETAIL delta.`{table.location}`")
    assert detail.select("partitionColumns").collect()[0][0] == ["v"]


@pytest.mark.parametrize("is_online", [False, True])
def test_a_frame_made_from_the_table_itself(table, is_online):
    table.holds(table.frame(OLD), _dicts(OLD) if is_online else None)
    own = table.session.read.format("delta").load(table.location)
    table(own.filter("id = 2").withColumn("v", F.concat("v", F.lit(" kept"))))
    assert table.offline() == [(2, "old kept")]
    assert not is_online or table.online_rows() == {2: "old kept"}


@pytest.mark.parametrize("is_online", [False, True])
@pytest.mark.parametrize(
    "options, says",
    [
        ({"replaceWhere": "id = 2"}, "replaceWhere"),
        ({"overwriteschema": "true"}, "overwriteSchema"),
        ({"replace": True}, "Python engine only"),
    ],
)
def test_an_option_that_is_refused_changes_nothing(table, is_online, options, says):
    table.holds(table.frame(OLD), _dicts(OLD) if is_online else None)
    with pytest.raises(FeatureStoreException, match=says):
        table(table.frame(NEW), write_options=options)
    assert table.offline() == OLD and table.version() == 0
    table.clear.assert_not_called()
    assert not is_online or table.online_rows() == dict(OLD)


def test_a_failed_read_of_the_online_keys_leaves_both_stores(table, monkeypatch):
    table.holds(table.frame(OLD), _dicts(OLD))

    def away(*_, **__):
        raise ConnectionError("the online store is away")

    monkeypatch.setattr(table.online, "_stream_batches", away)
    with pytest.raises(ConnectionError, match="away"):
        table(table.frame(NEW))
    assert table.offline() == OLD and table.version() == 0
    assert table.online_rows() == dict(OLD) and not table.left_over()


@pytest.mark.parametrize("storage", ["offline", "online"])
def test_one_store_alone(table, storage):
    table.holds(table.frame(OLD), _dicts(OLD))
    table(table.frame(NEW), storage=storage)
    if storage == "offline":
        assert table.offline() == NEW and not table.online.rows
    else:
        assert table.offline() == OLD and table.version() == 0
        assert table.online_rows() == dict(NEW)


def test_a_source_that_changes_between_two_uses(table):
    """Spark works a plan out anew at each use. Both stores get the rows of one use."""
    table.holds(table.frame(OLD), _dicts(OLD))
    another = F.udf(lambda: uuid.uuid4().hex).asNondeterministic()
    table(table.frame(NEW).withColumn("v", another()))
    assert table.online_rows() == dict(table.offline())


def test_the_last_row_of_a_key_stands_without_an_event_time(table):
    """The first of the two stands in a far larger file, which Spark reads first."""
    table.holds(table.frame(OLD), _dicts(OLD))
    large = table.session.range(1, 20_000).select(
        "id", F.when(F.col("id") == 1, "first").otherwise(F.expr("uuid()")).alias("v")
    )
    table(large.coalesce(1).union(table.frame([(1, "last")]).coalesce(1)))
    assert table.online_rows()[1] == "last" and len(table.online.rows) == 19_999


def _timed(table, rows):
    now = datetime.datetime.now().replace(microsecond=0)
    table.features(id="bigint", v="string", at="timestamp")
    table.group._event_time = "at"
    rows = [(i, v, now - datetime.timedelta(days=days)) for i, v, days in rows]
    return table.frame(rows, "id bigint, v string, at timestamp")


def test_the_newest_row_of_a_key_stands_and_an_expired_one_takes_its_old_row(table):
    old = _timed(table, [(1, "old", 0), (2, "old", 0), (3, "old", 0)])
    table.group._ttl, table.group._ttl_enabled = 5 * 86400, True
    table.holds(old, [r.asDict() for r in old.collect()])
    table(_timed(table, [(1, "newest", 1), (1, "older", 3), (2, "expired", 9)]))
    assert table.online_rows() == {1: "newest"}
    assert len(table.offline()) == 3


def test_a_delete_does_not_meet_a_new_row_of_another_spelling(table):
    """The new keys have capitals and an accent, where the online table compares without case, accents and spaces at the end."""

    def compares(text):
        return text.rstrip().lower().replace("\u00eb", "e").replace("\u00e9", "e")

    table.features(id="string", v="string")
    old = [("rene ", "old"), ("zoe", "old"), ("gone", "old")]
    table.holds(table.frame(old, "id string, v string"), _dicts(old), compares=compares)
    new = [("Rene", "new"), ("Zo\u00eb", "new"), ("other", "new")]
    table(table.frame(new, "id string, v string"))
    assert table.online_rows() == {"rene": "new", "zoe": "new", "other": "new"}
    assert table.deleted == [("gone",)]


def test_a_key_that_is_gone_and_not_plain_meets_every_new_key(table):
    def compares(text):
        return text.replace("\u00e9", "e")

    table.features(id="string", v="string")
    old = [("ren\u00e9", "old")]
    table.holds(table.frame(old, "id string, v string"), _dicts(old), compares=compares)
    table(table.frame([("rene", "new")], "id string, v string"))
    assert table.online_rows() == {"rene": "new"} and not table.deleted


@pytest.mark.parametrize(
    "collation, few", [("utf8mb4_0900_ai_ci", True), ("utf8mb4_lithuanian_ci", False)]
)
def test_plain_new_keys_are_asked_of_only_when_one_could_match(
    table, monkeypatch, collation, few
):
    asked = []
    compare = feature_group_engine.FeatureGroupEngine._keys_as_compared_online

    def note(group, keys, *more):
        asked.extend(keys["id"].to_pylist())
        return compare(group, keys, *more)

    monkeypatch.setattr(
        feature_group_engine.FeatureGroupEngine,
        "_keys_as_compared_online",
        staticmethod(note),
    )
    table.features(id="string", v="string")
    old = [(f"k{n}", "old") for n in range(20)]
    held = table.frame(old, "id string, v string")
    table.holds(held, _dicts(old), collation=collation)
    new = [(f"k{n}", "new") for n in range(1, 20)] + [("K0 ", "new")]
    table(table.frame(new, "id string, v string"))
    assert sorted(asked) == ["K0 ", "k0"] if few else len(asked) == 21
    assert len(table.online.rows) == 20


def test_a_timestamp_key_is_compared_as_the_online_store_cuts_it(table):
    table.features(id="timestamp", v="string")
    at = datetime.datetime(2026, 1, 1, 12, 0, 1, 250_000, datetime.timezone.utc)
    cut = lambda key: tuple(k.replace(microsecond=0, tzinfo=None) for k in key)  # noqa: E731
    schema = "id timestamp, v string"
    table.holds(
        table.frame([(at, "old")], schema),
        [{"id": at.replace(microsecond=0, tzinfo=None), "v": "old"}],
        stored=cut,
    )
    table(table.frame([(at.replace(microsecond=750_000), "new")], schema))
    assert list(table.online_rows().values()) == ["new"] and not table.deleted


def test_a_key_without_a_comparison_is_refused_before_anything_changes(table):
    table.features(id="array<bigint>", v="string")
    old = table.frame([([1], "old")], "id array<bigint>, v string")
    table.holds(old, [])
    with pytest.raises(FeatureStoreException, match="cannot be compared"):
        table(table.frame([([2], "new")], "id array<bigint>, v string"))
    assert table.version() == 0


def test_the_keys_of_a_vector_index_come_from_the_index(table, monkeypatch, mocker):
    table.holds(table.frame(OLD), _dicts([*OLD, (9, "left by a killed program")]))
    table.group._embedding_index = mocker.Mock(col_prefix="")
    pages = [pa.table({"id": [1, 2]}), pa.table({"id": [9]})]
    monkeypatch.setattr(VectorDbClient, "_key_pages", staticmethod(lambda _: pages))
    monkeypatch.setattr(table.online, "_stream_batches", None)
    spark_overwrite._overwrite(table.group, table.frame(NEW), None, {})
    assert table.online_rows() == dict(NEW) and table.offline() == NEW


def test_many_keys_that_are_gone_go_in_parts_with_the_deletes_first(table):
    old = [(n, "old") for n in range(100)]
    table.holds(table.frame(old), _dicts(old))
    table(table.frame([(n, "new") for n in range(80, 180)]))
    assert table.online_rows() == dict.fromkeys(range(80, 180), "new")
    steps = [kind for kind, _ in table.online.steps]
    assert len(steps) > 10 and steps[0] == "delete"
    assert max(map(len, table.online.seen)) < 130
    assert min(map(len, table.online.seen)) > 70


@pytest.mark.parametrize("is_online", [False, True])
@pytest.mark.parametrize("own", [{}, {"userMetadata": "the caller's"}])
def test_the_same_transaction_twice_leaves_the_rows_of_the_first(table, own, is_online):
    table.holds(table.frame(OLD), _dicts(OLD) if is_online else None)
    run = {"txnAppId": "job", "txnVersion": "1", **own}
    table(table.frame(NEW), write_options=run)
    table(table.frame([(7, "again")]), write_options=run)
    assert table.offline() == NEW
    assert not is_online or table.online_rows() == dict(NEW)


def _break_online_once(monkeypatch):
    replace = spark_overwrite._replace_online

    def breaks(*_):
        monkeypatch.setattr(spark_overwrite, "_replace_online", replace)
        raise ConnectionError("the program ends behind its commit")

    monkeypatch.setattr(spark_overwrite, "_replace_online", breaks)


def test_a_transaction_that_runs_again_brings_its_rows_online(table, monkeypatch):
    """Delta leaves the second write out, and the online store follows the table and not the second frame."""
    table.holds(table.frame(OLD), _dicts([*OLD, (9, "gone")]))
    run = {"write_options": {"txnAppId": "job", "txnVersion": "1"}}
    _break_online_once(monkeypatch)
    with pytest.raises(ConnectionError, match="behind its commit"):
        table(table.frame([*NEW, (4, "a"), (4, "b")]), **run)
    assert table.online_rows() == {**dict(OLD), 9: "gone"} and not table.left_over()
    table(table.frame([(7, "another frame")]), **run)
    assert table.version() == 1
    # Of the two rows of key 4 any one stands.
    assert table.online_rows().pop(4) in ("a", "b")
    assert {k: v for k, v in table.online_rows().items() if k != 4} == dict(NEW)


def test_a_transaction_that_runs_again_keeps_the_types_of_the_rows(table, monkeypatch):
    """Delta holds a timestamp without a time zone, and the online store takes one with it."""
    old = _timed(table, [(1, "old", 1), (2, "old", 1)])
    table.holds(old, [r.asDict() for r in old.collect()])
    new = _timed(table, [(2, "newest", 0), (2, "older", 1), (3, "new", 0)])
    run = {"write_options": {"txnAppId": "job", "txnVersion": "1"}}
    _break_online_once(monkeypatch)
    with pytest.raises(ConnectionError, match="behind its commit"):
        table(new, **run)
    table(new, **run)
    assert table.online_rows() == {2: "newest", 3: "new"}
    at = {row["id"]: row["at"] for row in new.collect() if row["v"] != "older"}
    assert {k: v.timestamp() for k, v in table.online_rows("at").items()} == {
        k: v.timestamp() for k, v in at.items()
    }


@pytest.mark.parametrize("from_index", [False, True])
def test_a_key_of_a_date_and_a_decimal(table, monkeypatch, mocker, from_index):
    """The pages of the online keys come in types of their own: the index gives a date as a timestamp."""
    day, amount = datetime.date(2026, 12, 31), decimal.Decimal("1.50")
    names = ["id"] if from_index else ["id", "n"]
    table.group._primary_key = names
    table.features(id="date", n="decimal(20,2)", v="string")
    schema = "id date, n decimal(20,2), v string"
    later = day + datetime.timedelta(days=1)
    old = [(day, amount, "old"), (later, amount, "old")]
    rows = [dict(zip(("id", "n", "v"), r, strict=True)) for r in old]
    table.holds(table.frame(old, schema), rows)
    new = table.frame([(day, amount, "new")], schema)
    if from_index:
        table.group._embedding_index = mocker.Mock(col_prefix="")
        page = pa.table({"id": pa.array([day, later]).cast(pa.timestamp("ms"))})
        monkeypatch.setattr(
            VectorDbClient, "_key_pages", staticmethod(lambda _: [page])
        )
        spark_overwrite._overwrite(table.group, new, None, {})
    else:
        table(new)
    assert table.online_rows() == {day: "new"}
    assert table.deleted == [(later,) if from_index else (later, amount)]


def test_spark_connect_is_refused_before_anything_changes(table, monkeypatch):
    table.holds(table.frame(OLD), _dicts(OLD))
    monkeypatch.setattr(table.engine, "_is_connect", True)
    with pytest.raises(FeatureStoreException, match="Spark Connect"):
        spark_overwrite._overwrite(table.group, table.frame(NEW), None, {})
    assert table.version() == 0 and table.online_rows() == dict(OLD)


def test_a_folder_that_cannot_be_removed_ends_nothing(mocker, caplog):
    files = mocker.Mock()
    files.delete.side_effect = PermissionError("the folder of another user")
    spark_overwrite._remove(files, "/table/_overwrite_1")
    assert "could not be removed" in caplog.text


def test_the_next_overwrite_mends_what_a_killed_one_left(table):
    table.holds(table.frame(NEW), _dicts([(1, "old"), (2, "old"), (5, "older")]))
    table(table.frame(NEW))
    assert table.online_rows() == dict(NEW)


def test_the_folder_of_a_killed_program_goes_after_a_week(table):
    table.holds(table.frame(OLD), _dicts(OLD))
    for name, days in (("_overwrite_old", 8), ("_overwrite_running", 1)):
        os.mkdir(f"{table.location}/{name}")
        at = time.time() - days * 86400
        os.utime(f"{table.location}/{name}", (at, at))
    table(table.frame(NEW))
    assert table.left_over() == ["_overwrite_running"]
    assert table.offline() == NEW


@pytest.mark.parametrize("clustered", [False, True])
def test_a_first_write_makes_the_table(table, clustered):
    table.holds(table.frame(OLD), [])
    shutil.rmtree(table.location)
    if clustered:
        table.group._clustered_by = ["id"]
    table(table.frame(NEW))
    assert table.offline() == NEW and table.online_rows() == dict(NEW)
    beside = os.listdir(os.path.dirname(table.location))
    assert not [name for name in beside if "_overwrite_" in name]


def test_the_timeout_is_for_all_parts_together(table):
    old = [(n, "old") for n in range(40)]
    table.holds(table.frame(old), _dicts(old))
    options = {"online_ingestion_options": {"timeout": 0.001}}
    with pytest.warns(UserWarning, match="was exceeded in part"):
        table(table.frame([(99, "new")]), write_options=options, wait=True)
    waits = [o["wait_for_online_ingestion"] for o in table.online.options]
    assert not any(waits[1:]) and table.online_rows() == {99: "new"}


def test_a_table_with_a_stream_is_still_cleared(table, monkeypatch):
    table.holds(table.frame(OLD))
    table.group._stream = True
    monkeypatch.setattr(table.engine, "_save_dataframe", lambda *a: None)
    table(table.frame(NEW))
    table.clear.assert_called_once()
