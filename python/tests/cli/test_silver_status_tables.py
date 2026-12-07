"""Edge cases of the analytics layer status: missing tables, unreadable rows, small files and the rejects gate."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import TYPE_CHECKING
from unittest import mock

import pytest
from hopsworks.cli import silver_status


if TYPE_CHECKING:
    from pathlib import Path


GOLD = {
    "layer": {"name": "Sales gold", "kind": "gold"},
    "marts": [
        {
            "slug": "sales",
            "freshness_hours": 24,
            "jobs": [{"name": "sales-gold"}],
            "tables": [{"name": "fct_orders"}, {"name": "dim_store", "version": 2}],
        }
    ],
}


def _write_delta_table(path, timestamp_ms):
    """A Delta table at `path` with one commit at `timestamp_ms`, its log padded with blank lines."""
    log = path / "_delta_log"
    log.mkdir(parents=True)
    lines = [
        "",
        json.dumps({"commitInfo": {"timestamp": timestamp_ms}}),
        "",
        json.dumps({"add": {"path": "part-0.parquet"}}),
    ]
    (log / "00000000000000000000.json").write_text("\n".join(lines) + "\n")


def _commit(log: Path, number: int, actions: list[dict]) -> Path:
    """Write the Delta commit `number` into `log`, one JSON action per line."""
    path = log / f"{number:020d}.json"
    path.write_text("".join(json.dumps(action) + "\n" for action in actions))
    return path


def _at(seconds: float) -> datetime:
    return datetime.fromtimestamp(seconds, timezone.utc)


@pytest.fixture
def project(tmp_path, monkeypatch):
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    project = mock.Mock(name="Project")
    project.name = "Demo"
    project.get_job_api.return_value.get_job.side_effect = RuntimeError("no jobs api")
    project.get_trino_api.return_value.connect.return_value.cursor.side_effect = (
        RuntimeError("table not readable")
    )
    return project


def test_gold_status_reports_missing_tables_unreadable_rows_and_small_files(
    project, tmp_path, monkeypatch
):
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    _write_delta_table(
        tmp_path / "featurestore" / "demo_featurestore.db" / "fct_orders_1", now_ms
    )
    monkeypatch.setattr(
        silver_status,
        "_layout",
        lambda table: {"format": "delta", "active_files": 80, "small_file_ratio": 0.9},
    )
    facts = silver_status.collect(project, GOLD, "sales")
    orders, store = facts["tables"]
    assert orders["mart"] == "sales"
    assert orders["rows"] is None
    assert orders["max_age_hours"] == 24
    assert orders["age_hours"] < 1
    assert orders["problems"] == [
        "small files: 90% of 80 files; compact with hops-table-maintenance"
    ]
    assert store["problems"] == ["missing: no table in the feature store"]
    assert facts["jobs"] == [{"name": "sales-gold", "error": "no jobs api", "runs": []}]
    assert facts["system"]["type"] == "gold layer"
    assert facts["overall"] == "failing"
    project.get_trino_api.return_value.connect.return_value.close.assert_called_once()


def test_a_table_not_on_the_mount_has_no_layout(tmp_path):
    assert silver_status._layout(tmp_path / "absent") is None


@pytest.mark.parametrize(
    ("table", "expected"),
    [({"mart": "churn"}, None), ({"mart": "sales"}, 24)],
)
def test_freshness_of_a_gold_table_comes_from_its_own_mart(table, expected):
    doc = {"marts": [{"slug": "other", "freshness_hours": 1}, *GOLD["marts"]]}
    assert silver_status._freshness(doc, table) == expected


@pytest.mark.parametrize(
    ("good", "bad", "limit", "share", "flagged"),
    [
        (None, 5, 5, None, False),
        (0, 0, 5, None, False),
        (99, 1, 5, 1.0, False),
        (50, 50, None, 50.0, False),
        (50, 50, 5, 50.0, True),
    ],
)
def test_rejects_are_flagged_only_over_the_quality_gate(
    good, bad, limit, share, flagged
):
    tables = [
        {"name": "orders", "kind": "silver", "rows": good, "problems": []},
        {"name": "orders_rejects", "kind": "rejects", "rows": bad, "problems": []},
        {"name": "lonely", "kind": "silver", "rows": 1, "problems": []},
    ]
    silver_status._reject_shares(tables, {"quality": {"max_reject_pct": limit}})
    assert tables[0].get("reject_pct") == share
    assert bool(tables[0]["problems"]) is flagged
    assert "reject_pct" not in tables[2]


def test_silver_freshness_uses_the_last_data_changing_commit(tmp_path):
    log = tmp_path / "_delta_log"
    log.mkdir()
    _commit(
        log, 0, [{"add": {"dataChange": True}}, {"commitInfo": {"timestamp": 1000}}]
    )
    _commit(
        log, 1, [{"commitInfo": {"timestamp": 2000}}, {"add": {"dataChange": False}}]
    )
    for version in range(2, 8):
        metadata_only = [
            {"commitInfo": {"timestamp": version * 1000}},
            {"metaData": {}},
        ]
        _commit(log, version, metadata_only)
    assert silver_status._last_delta_commit(tmp_path) == _at(1)
    _commit(
        log, 8, [{"commitInfo": {"timestamp": 8000}}, {"remove": {"dataChange": True}}]
    )
    assert silver_status._last_delta_commit(tmp_path) == _at(8)


def test_data_commit_without_writer_timestamp_uses_the_log_time(tmp_path):
    log = tmp_path / "_delta_log"
    log.mkdir()
    path = _commit(log, 2, [{"add": {"dataChange": True}}])
    os.utime(path, (100, 100))
    assert silver_status._last_delta_commit(tmp_path) == _at(100)
    stamped = {"commitInfo": {"timestamp": 100000, "inCommitTimestamp": 101000}}
    _commit(log, 2, [stamped, {"remove": {"dataChange": True}}])
    assert silver_status._last_delta_commit(tmp_path) == _at(101)


def _semantic_fact(tmp_path, monkeypatch, data_changed: bool) -> dict:
    """The status, two days in, of a daily semantic table whose one commit may have changed data."""
    table = tmp_path / "featurestore" / "demo_featurestore.db" / "orders_1"
    log = table / "_delta_log"
    log.mkdir(parents=True)
    commit_info = {"commitInfo": {"timestamp": 1000}}
    _commit(log, 2, [commit_info, {"add": {"dataChange": data_changed}}])
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    monkeypatch.setattr(silver_status, "_layout", lambda table: None)
    return silver_status._table(
        SimpleNamespace(name="demo"),
        None,
        {"name": "orders", "version": 1, "kind": "semantic", "cadence": "daily"},
        {"freshness": {"max_age_hours": {"daily": 26}}},
        _at(48 * 3600),
    )


def test_a_semantic_table_with_an_old_data_commit_is_stale(tmp_path, monkeypatch):
    fact = _semantic_fact(tmp_path, monkeypatch, data_changed=True)
    assert fact["max_age_hours"] == 26
    assert fact["problems"][0].startswith("stale:")
    assert fact["last_write"] is not None


def test_a_semantic_table_without_a_data_commit_has_unknown_freshness(
    tmp_path, monkeypatch
):
    fact = _semantic_fact(tmp_path, monkeypatch, data_changed=False)
    assert fact["max_age_hours"] == 26
    assert fact["problems"][0].startswith("freshness unknown:")
    assert fact["last_write"] is None
