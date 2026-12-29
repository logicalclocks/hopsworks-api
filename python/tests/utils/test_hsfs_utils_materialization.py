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
"""The offline materialization job reads its write options from the job configuration."""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest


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
    # Column expressions need a live SparkContext.
    for name in ("col", "expr", "spark_max", "row_number"):
        monkeypatch.setattr(hsfs_utils, name, MagicMock())
    return entity


def _spark(empty):
    spark = MagicMock()
    spark.read.json.return_value.toJSON.return_value.first.return_value = None
    frame = MagicMock()
    frame.filter.return_value = frame
    frame.limit.return_value = frame
    frame.count.return_value = 0 if empty else 1
    frame.groupBy.return_value.agg.return_value.collect.return_value = []
    reader = spark.read.format.return_value.options.return_value
    reader.option.return_value = reader
    reader.load.return_value = frame
    return spark


@pytest.mark.parametrize("job_conf", [{}, {"write_options": None}])
def test_a_job_without_write_options_upserts(hsfs_utils, entity, job_conf):
    spark = _spark(empty=False)

    hsfs_utils.offline_fg_materialization(
        spark, {"feature_store": "fs", "name": "fg", "version": 1, **job_conf}, None
    )

    assert entity.insert.call_args.kwargs["operation"] == "upsert"
    assert entity.insert.call_args.kwargs["write_options"] == {}


def _table(hsfs_utils, monkeypatch, exists):
    checked = []
    monkeypatch.setattr(
        hsfs_utils, "_path_exists", lambda _, path: checked.append(path) or exists
    )
    iceberg = MagicMock()
    iceberg.return_value._table_exists.side_effect = lambda write_options: (
        checked.append(("iceberg", write_options)) or exists
    )
    monkeypatch.setattr(hsfs_utils.iceberg_engine, "IcebergEngine", iceberg)
    return checked


def _run(hsfs_utils, spark, operation):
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


@pytest.mark.parametrize(
    "time_travel_format, check",
    [("DELTA", "hdfs:///fg/_delta_log"), ("ICEBERG", "iceberg")],
)
@pytest.mark.parametrize("operation", ["upsert", "insert"])
def test_a_range_with_nothing_for_the_offline_table_commits_nothing(
    hsfs_utils, entity, operation, time_travel_format, check, monkeypatch
):
    entity.time_travel_format = time_travel_format
    spark = _spark(empty=True)
    checked = _table(hsfs_utils, monkeypatch, exists=True)

    _run(hsfs_utils, spark, operation)

    assert [c if isinstance(c, str) else c[0] for c in checked] == [check]
    entity.insert.assert_not_called()
    spark.createDataFrame.return_value.coalesce.return_value.write.mode.return_value.json.assert_any_call(
        "hdfs:///fg/kafka_offsets"
    )


@pytest.mark.parametrize("time_travel_format", ["DELTA", "ICEBERG"])
def test_an_empty_range_still_inserts_while_the_table_does_not_exist(
    hsfs_utils, entity, time_travel_format, monkeypatch
):
    entity.time_travel_format = time_travel_format
    spark = _spark(empty=True)
    _table(hsfs_utils, monkeypatch, exists=False)

    _run(hsfs_utils, spark, "insert")

    entity.insert.assert_called_once()


def test_the_iceberg_check_sees_the_write_options_of_the_insert(
    hsfs_utils, entity, monkeypatch
):
    entity.time_travel_format = "ICEBERG"
    spark = _spark(empty=True)
    checked = _table(hsfs_utils, monkeypatch, exists=True)

    _run(hsfs_utils, spark, "upsert")

    assert checked == [("iceberg", {"operation": "upsert"})]


def test_an_empty_range_of_another_format_always_inserts(
    hsfs_utils, entity, monkeypatch
):
    entity.time_travel_format = "HUDI"
    spark = _spark(empty=True)
    checked = _table(hsfs_utils, monkeypatch, exists=True)

    _run(hsfs_utils, spark, "upsert")

    assert checked == []
    entity.insert.assert_called_once()
