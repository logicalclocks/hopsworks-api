"""Edge cases of the analytics layer status: missing tables, unreadable rows, small files and the rejects gate."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest import mock

import pytest
from hopsworks.cli import silver_status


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
    log = path / "_delta_log"
    log.mkdir(parents=True)
    (log / "00000000000000000000.json").write_text(
        "\n"
        + json.dumps({"commitInfo": {"timestamp": timestamp_ms}})
        + "\n\n"
        + json.dumps({"add": {"path": "part-0.parquet"}})
        + "\n"
    )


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
    assert orders["mart"] == "sales" and orders["rows"] is None
    assert orders["max_age_hours"] == 24 and orders["age_hours"] < 1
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
