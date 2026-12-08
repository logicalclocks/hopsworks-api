"""`hops factory system status` pipeline facts: unreadable references, missing tables and files, column limits and layout."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from hopsworks.cli import pipeline_data


NOW = datetime.now(timezone.utc)

# The row count, then the non-null count of order_id, amount, coupon and ts.
COUNTS = (100, 90, 98, 0, 100)


def _table(mount, name, log_lines):
    log = mount / "featurestore" / "shop_featurestore.db" / name / "_delta_log"
    log.mkdir(parents=True)
    (log / f"{0:020d}.json").write_text("\n".join(log_lines) + "\n")
    return log.parent


def _commit(hours_ago, rows):
    when = int((NOW - timedelta(hours=hours_ago)).timestamp() * 1000)
    return json.dumps(
        {"commitInfo": {"timestamp": when, "operationMetrics": {"numOutputRows": rows}}}
    )


class _Trino:
    """Reads `orders_1` with nulls in a key, above the limit, and everywhere; `broken_1` fails."""

    def __init__(self):
        self.description = None
        self.result = None
        self.closed = False

    def cursor(self):
        return self

    def execute(self, sql):
        if '"broken_1"' in sql:
            raise RuntimeError("table is corrupt\nstack trace")
        if "limit 0" in sql:
            self.description = [("order_id",), ("amount",), ("coupon",), ("ts",)]
        elif "date_trunc" in sql:
            start = NOW.replace(minute=0, second=0, microsecond=0)
            self.result = [(start - timedelta(hours=h),) for h in range(26)] + [(None,)]
        else:
            self.result = [COUNTS]

    def fetchone(self):
        return self.result[0]

    def fetchall(self):
        return self.result

    def close(self):
        self.closed = True


@pytest.fixture
def collected(tmp_path, monkeypatch):
    """The facts of a scheduled pipeline and an unscheduled one, and the Trino connection they used."""
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    monkeypatch.setattr(
        pipeline_data.silver_status,
        "_layout",
        lambda table: {"active_files": 60, "small_file_ratio": 0.75},
    )
    _table(tmp_path, "orders_1", [_commit(2, "100")])
    _table(tmp_path, "broken_1", [_commit(2, "5")])
    _table(tmp_path, "quiet_1", [_commit(2, "5")])
    (tmp_path / "Resources" / "in").mkdir(parents=True)
    (tmp_path / "Resources" / "in" / "a.csv").write_bytes(b"a\n1\n")
    doc = {
        "features": {
            "pipelines": [
                "not a pipeline",
                {"name": "reads only", "reads": ["orders"]},
                {
                    "name": "orders",
                    "reads": ["not a ref!", "Resources/in/", 42, {"nothing": 1}],
                    "writes": [
                        {
                            "feature_group": "orders",
                            "version": 1,
                            "primary_key": "order_id",
                            "event_time": "ts",
                        },
                        {"feature_group": "absent"},
                        {"path": "Resources/nowhere"},
                    ],
                    "quality": {"max_null_pct": 1},
                    "job": {"schedule": {"cron": "0 0 * * * ?"}},
                },
                {
                    "job": {"name": "unscheduled"},
                    "writes": [
                        {"feature_group": "broken", "version": 1},
                        {"feature_group": "quiet", "version": 1, "event_time": "ts"},
                    ],
                },
            ]
        },
        "ingestion": {"sources": ["crm"]},
    }
    trino = _Trino()
    project = SimpleNamespace(
        name="shop", get_trino_api=lambda: SimpleNamespace(connect=lambda **kw: trino)
    )
    scheduled, unscheduled = pipeline_data.collect(project, doc, hours=24)
    return scheduled, unscheduled, trino


def test_problems_of_a_scheduled_pipeline(collected):
    scheduled, _, trino = collected
    assert scheduled["inputs"] == [
        {
            "name": "Resources/in/",
            "kind": "files",
            "files": 1,
            "bytes": 4,
            "last_write": scheduled["inputs"][0]["last_write"],
        }
    ]
    orders, absent, nowhere = scheduled["outputs"]
    assert orders["problems"] == [
        "missing data: key column order_id is null in 10.0% of rows",
        "missing data: amount is null in 2.0% of rows, limit 1%",
        "missing data: coupon is null in every row",
        "small files: 75% of 60 files; compact with hops-table-maintenance",
    ]
    assert orders["missing"] == []
    assert absent["problems"] == ["missing: no table in the feature store"]
    assert nowhere["problems"] == [
        "missing: no files at this path",
        "nothing written in the last 24 h, though the pipeline is scheduled",
    ]
    assert trino.closed


def test_problems_of_an_unscheduled_pipeline(collected):
    _, unscheduled, _ = collected
    assert unscheduled["name"] == "unscheduled"
    broken, quiet = unscheduled["outputs"]
    assert broken["columns_error"] == "table is corrupt"
    assert "nulls" not in broken
    assert quiet["checked"] == "window"
    assert "missing" not in quiet


def test_blank_lines_and_commits_without_time_are_skipped(tmp_path):
    table = _table(
        tmp_path,
        "orders_1",
        ["", json.dumps({"commitInfo": {"operation": "OPTIMIZE"}}), "  "],
    )
    assert pipeline_data.delta_written(table, NOW - timedelta(hours=24)) == {
        "commits": 0,
        "rows": 0,
        "bytes": 0,
        "last_write": None,
    }


def test_a_directory_without_a_delta_log_is_not_a_delta_table(tmp_path):
    assert pipeline_data.delta_written(tmp_path, NOW) is None


def test_a_table_without_event_time_is_checked_whole(tmp_path):
    trino = _Trino()
    checks = pipeline_data.column_checks(trino, "orders_1", None, NOW, "hour", 24)
    assert checks["checked"] == "table"
    assert "missing" not in checks


def test_a_system_whose_pipelines_write_nothing_has_no_facts():
    doc = {"features": {"pipelines": [{"name": "reads only", "reads": ["orders"]}]}}
    assert pipeline_data.collect(SimpleNamespace(name="shop"), doc) == []
