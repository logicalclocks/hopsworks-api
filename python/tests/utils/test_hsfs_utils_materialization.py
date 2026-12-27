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
"""The offline materialization job: its write options, empty ranges, and records that cannot be deserialized."""

from __future__ import annotations

import io
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import fastavro
import pytest

from tests import util


@pytest.fixture
def entity(hsfs_utils, monkeypatch):
    entity = MagicMock()
    entity.id = 7
    entity._id = 7
    entity._online_topic_name = "topic"
    entity.primary_key = []
    entity.time_travel_format = "DELTA"
    entity.prepare_spark_location.return_value = "hdfs:///fg"
    fs = MagicMock()
    fs.get_feature_group.return_value = entity
    monkeypatch.setattr(hsfs_utils, "get_feature_store_handle", lambda _: fs)
    monkeypatch.setattr(hsfs_utils.kafka_engine, "_get_kafka_config", MagicMock())
    monkeypatch.setattr(
        hsfs_utils.kafka_engine, "_kafka_get_offsets", lambda **_: "topic,0:0"
    )
    monkeypatch.setattr(hsfs_utils, "_pending_offsets", lambda *_: None)
    monkeypatch.setattr(hsfs_utils.engine, "_get_instance", MagicMock())
    return entity


@pytest.fixture
def column_mocks(hsfs_utils, monkeypatch):
    # Column expressions need a live SparkContext.
    for name in (
        "col",
        "count",
        "expr",
        "lit",
        "row_number",
        "spark_max",
        "spark_min",
        "when",
    ):
        monkeypatch.setattr(hsfs_utils, name, MagicMock())


def _spark(hsfs_utils, empty):
    spark = MagicMock()
    spark.read.json.return_value.toJSON.return_value.first.return_value = None
    frame = MagicMock()
    frame.filter.return_value = frame
    frame.limit.return_value = frame
    frame.groupBy.return_value.agg.return_value.collect.return_value = []
    reader = spark.read.format.return_value.options.return_value
    reader.option.return_value = reader
    reader.load.return_value = frame
    deserialized = hsfs_utils.engine._get_instance.return_value._deserialize_from_avro
    deserialized.return_value.groupBy.return_value.agg.return_value.collect.return_value = (
        []
        if empty
        else [
            SimpleNamespace(
                partition=0,
                records=1,
                offset=0,
                skipped=0,
                first_skipped=None,
                last_skipped=None,
            )
        ]
    )
    return spark


@pytest.mark.usefixtures("column_mocks")
@pytest.mark.parametrize("job_conf", [{}, {"write_options": None}])
def test_a_job_without_write_options_upserts(hsfs_utils, entity, job_conf):
    spark = _spark(hsfs_utils, empty=False)

    hsfs_utils.offline_fg_materialization(
        spark, {"feature_store": "fs", "name": "fg", "version": 1, **job_conf}, None
    )

    assert entity.insert.call_args.kwargs["operation"] == "upsert"
    assert entity.insert.call_args.kwargs["write_options"] == {}


@pytest.mark.usefixtures("column_mocks")
@pytest.mark.parametrize("operation", ["upsert", "insert"])
def test_a_range_with_nothing_for_the_offline_table_commits_nothing(
    hsfs_utils, entity, operation, monkeypatch
):
    spark = _spark(hsfs_utils, empty=True)
    checked = []
    monkeypatch.setattr(
        hsfs_utils, "_path_exists", lambda _, path: checked.append(path) or True
    )

    hsfs_utils.offline_fg_materialization(
        spark,
        {
            "feature_store": "fs",
            "name": "fg",
            "version": 1,
            "write_options": {"operation": operation},
        },
        None,
    )

    assert checked == ["hdfs:///fg/_delta_log"]
    entity.insert.assert_not_called()
    spark.createDataFrame.return_value.coalesce.return_value.write.mode.return_value.json.assert_any_call(
        "hdfs:///fg/kafka_offsets"
    )


@pytest.mark.usefixtures("column_mocks")
@pytest.mark.parametrize("time_travel_format", ["DELTA", "HUDI"])
def test_an_empty_range_still_inserts_while_the_table_does_not_exist(
    hsfs_utils, entity, time_travel_format, monkeypatch
):
    entity.time_travel_format = time_travel_format
    spark = _spark(hsfs_utils, empty=True)
    monkeypatch.setattr(hsfs_utils, "_path_exists", lambda *_: False)

    hsfs_utils.offline_fg_materialization(
        spark,
        {
            "feature_store": "fs",
            "name": "fg",
            "version": 1,
            "write_options": {"operation": "insert"},
        },
        None,
    )

    entity.insert.assert_called_once()


_SCHEMA = '{"type":"record","name":"fg_1","namespace":"test_featurestore.db","fields":[{"name":"id","type":["null","long"]},{"name":"name","type":["null","string"]}]}'

# Not a value of the schema
_UNDECODABLE = b"\x0a"


def _encode(record_id, name):
    out = io.BytesIO()
    fastavro.schemaless_writer(
        out, fastavro.parse_schema(json.loads(_SCHEMA)), {"id": record_id, "name": name}
    )
    return out.getvalue()


@pytest.fixture
def topic(hsfs_utils, entity, monkeypatch):
    """Serve the job's Kafka read from a local DataFrame of (partition, offset, value) records, deserialized by the Spark engine."""
    from hsfs.engine import spark as spark_engine

    session = util.get_or_create_local_spark_session()
    entity.subject = {"id": 1025}
    entity.primary_key = ["id"]
    entity.event_time = None
    entity.partition_key = []
    entity.avro_schema = _SCHEMA
    entity.get_complex_features.return_value = []
    entity._get_encoded_avro_schema.return_value = _SCHEMA
    engine = spark_engine.Engine()
    monkeypatch.setattr(hsfs_utils.engine, "_get_instance", lambda: engine)
    monkeypatch.setattr(
        hsfs_utils.kafka_engine, "_kafka_get_offsets", lambda **_: "topic,0:0,1:0"
    )

    def serve(records):
        frame = session.createDataFrame(
            [
                (
                    b"key",
                    value,
                    "topic",
                    partition,
                    offset,
                    [("featureGroupId", b"7"), ("subjectId", b"1025")],
                )
                for partition, offset, value in records
            ],
            "key binary, value binary, topic string, partition int, offset long, "
            "headers array<struct<key:string,value:binary>>",
        )
        spark = MagicMock()
        reader = spark.read.format.return_value.options.return_value
        reader.option.return_value = reader
        reader.load.return_value = frame
        return spark

    # As the Hopsworks Spark configuration sets it; the job's header filters index arrays that can be empty.
    ansi = session.conf.get("spark.sql.ansi.enabled")
    session.conf.set("spark.sql.ansi.enabled", "false")
    yield serve
    session.conf.set("spark.sql.ansi.enabled", ansi)


def _run(hsfs_utils, spark, write_options=None):
    hsfs_utils.offline_fg_materialization(
        spark,
        {
            "feature_store": "fs",
            "name": "fg",
            "version": 1,
            "write_options": write_options or {},
        },
        "topic,0:0,1:0",
    )
    return spark.createDataFrame.call_args.args[0][0]["topic"]


def test_records_that_cannot_be_deserialized_are_skipped_reported_and_consumed(
    hsfs_utils, entity, topic, capsys
):
    spark = topic(
        [
            (0, 0, _encode(1, "a")),
            (0, 1, _UNDECODABLE),
            (0, 2, _encode(2, "b")),
            (1, 0, _encode(3, "c")),
            (1, 1, _UNDECODABLE),
        ]
    )

    saved_offsets = _run(hsfs_utils, spark)

    inserted = entity.insert.call_args.args[0].collect()
    assert sorted((row.id, row.name) for row in inserted) == [
        (1, "a"),
        (2, "b"),
        (3, "c"),
    ]
    assert saved_offsets == {"0": 3, "1": 2}
    out = capsys.readouterr().out
    assert (
        "Skipped 1 records that cannot be deserialized in partition 0, offsets 1 to 1"
        in out
    )
    assert (
        "Skipped 1 records that cannot be deserialized in partition 1, offsets 1 to 1"
        in out
    )


def test_a_skipped_record_counts_toward_the_job_limit(hsfs_utils, entity, topic):
    spark = topic(
        [(0, 0, _encode(1, "a")), (0, 1, _UNDECODABLE), (0, 2, _encode(2, "b"))]
    )

    saved_offsets = _run(hsfs_utils, spark, {"job_limit": 2})

    inserted = entity.insert.call_args.args[0].collect()
    assert [(row.id, row.name) for row in inserted] == [(1, "a")]
    assert saved_offsets == {"0": 2, "1": 0}


def test_a_range_of_records_that_cannot_be_deserialized_commits_only_its_offsets(
    hsfs_utils, entity, topic, monkeypatch
):
    monkeypatch.setattr(hsfs_utils, "_path_exists", lambda *_: True)
    spark = topic([(0, 0, _UNDECODABLE), (0, 1, _UNDECODABLE)])

    saved_offsets = _run(hsfs_utils, spark)

    entity.insert.assert_not_called()
    assert saved_offsets == {"0": 2, "1": 0}
