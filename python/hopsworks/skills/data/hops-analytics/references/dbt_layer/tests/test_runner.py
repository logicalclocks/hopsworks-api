"""run_layer.py without a cluster: the window, the settings, the tables of a job, the schema check, the limit and the types."""

from __future__ import annotations

import sys
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pandas as pd
import pytest
import run_layer as rs
import yaml


WINDOW = {
    "HOPS_START_TIME": "2026-12-12T09:00:00Z",
    "HOPS_END_TIME": "2026-12-12T10:00:00Z",
}


def test_a_scheduled_run_has_more_arguments_and_an_unknown_one_fails():
    fired = ["-start_time", "2026-12-12T10:00:00Z", "-end_time", "x"]
    assert rs.parse_args(["--cadence", "hourly", *fired]).cadence == "hourly"
    with pytest.raises(SystemExit):
        rs.parse_args(["--cadence", "hourly", "--bogus"])


def test_the_read_starts_a_lookback_before_the_window():
    window, read = rs.read_window(WINDOW, timedelta(hours=1))
    assert window == (datetime(2026, 12, 12, 9), datetime(2026, 12, 12, 10))
    assert read == (datetime(2026, 12, 12, 8), datetime(2026, 12, 12, 10))
    assert rs.read_window({}, timedelta(hours=1)) == (None, None)


@pytest.mark.parametrize(
    ("lookback", "hourly", "daily"),
    [
        ("interval", timedelta(hours=1), timedelta(days=1)),
        ("0", timedelta(0), timedelta(0)),
        (0, timedelta(0), timedelta(0)),
        ("7d", timedelta(days=7), timedelta(days=7)),
        ({"hourly": "2h"}, timedelta(hours=2), timedelta(0)),
    ],
)
def test_lookback_for_the_layer_or_per_cadence(lookback, hourly, daily):
    spec = {"late_data": {"lookback": lookback}}
    assert rs.lookback_for(spec, "hourly") == hourly
    assert rs.lookback_for(spec, "daily") == daily


def test_a_job_writes_the_tables_of_its_cadence_in_the_order_listed():
    outputs = {
        "jobs": [{"cadence": "daily", "tables": ["b", "a"]}],
        "tables": [{"name": "a"}, {"name": "b"}],
    }
    assert [t["name"] for t in rs.cadence_tables(outputs, "daily")] == ["b", "a"]
    with pytest.raises(SystemExit):
        rs.cadence_tables(outputs, "hourly")


def test_a_jobs_own_lookback_comes_first_and_a_mart_reads_an_interval_by_default():
    silver = {"layer": {"kind": "silver"}, "late_data": {"lookback": "7d"}}
    assert rs.lookback_for(silver, "daily", {"lookback": "1h"}) == timedelta(hours=1)
    assert rs.lookback_for(silver, "daily", {}) == timedelta(days=7)
    assert rs.lookback_for({"layer": {"kind": "silver"}}, "daily") == timedelta(0)
    assert rs.lookback_for({"layer": {"kind": "gold"}}, "daily") == timedelta(days=1)


@pytest.mark.parametrize(
    ("job", "expected"),
    [
        ({"lookback": 0}, timedelta(0)),
        ({"lookback": "0"}, timedelta(0)),
        ({}, timedelta(days=7)),
    ],
    ids=["number", "text", "missing"],
)
def test_a_jobs_lookback_of_zero_is_its_own_and_not_the_layers(job, expected):
    silver = {"layer": {"kind": "silver"}, "late_data": {"lookback": "7d"}}
    assert rs.lookback_for(silver, "daily", job) == expected
    gold = {"layer": {"kind": "gold"}, "late_data": {"lookback": "7d"}}
    assert rs.lookback_for(gold, "daily", job) == expected


GOLD = {
    "layer": {"kind": "gold", "slug": "shop-gold"},
    "sources": [{"name": "orders", "version": 2}],
    "marts": [
        {
            "slug": "sales",
            "requirements": {"on_check_failure": "quarantine"},
            "jobs": [
                {
                    "name": "shop-gold-sales-daily",
                    "cadence": "daily",
                    "lookback": "2d",
                    "tables": ["dim_date", "fct_sales", "fct_sales_quarantine"],
                }
            ],
            "tables": [
                {"name": "dim_date", "kind": "dimension", "sources": []},
                {"name": "fct_sales", "kind": "fact", "sources": ["orders"]},
                {
                    "name": "fct_sales_quarantine",
                    "kind": "quarantine",
                    "table": "fct_sales",
                    "sources": ["orders"],
                },
            ],
        }
    ],
}


def test_a_mart_runs_its_jobs_tables_with_its_quarantine_and_check_failure(tmp_path, monkeypatch):
    (tmp_path / "system.yaml").write_text(yaml.safe_dump(GOLD))
    monkeypatch.setenv("HOPS_START_TIME", "2026-12-12T00:00:00Z")
    monkeypatch.setenv("HOPS_END_TIME", "2026-12-13T00:00:00Z")
    layer = rs.Layer(tmp_path, "daily", "sales")
    assert [t["name"] for t in layer.tables] == ["dim_date", "fct_sales"]
    assert layer.rejects["fct_sales"]["name"] == "fct_sales_quarantine"
    assert layer.on_check_failure == "quarantine" and layer.used == ["orders"]
    assert layer.dbt_dir == tmp_path / "marts" / "sales"
    assert layer.read[0] == datetime(2026, 12, 10)
    assert layer.title == "shop-gold-sales-daily"
    with pytest.raises(SystemExit):
        rs.Layer(tmp_path, "daily", "returns")


def test_a_tables_metrics_are_in_its_description():
    table = {
        "description": "One row per sale.",
        "metrics": [
            {"name": "revenue", "formula": "sum(amount)", "unit": "EUR"},
            {"name": "orders", "formula": "count(distinct order_id)"},
        ],
    }
    assert rs.describe(table) == (
        "One row per sale. Metrics: revenue = sum(amount) (EUR); orders = count(distinct order_id)."
    )
    assert rs.describe({"description": "Plain."}) == "Plain."


def test_a_description_never_passes_the_limit_hopsworks_sets():
    metrics = [{"name": f"m{i}", "formula": "sum(x) " * 10} for i in range(9)]
    described = rs.describe({"description": "One row per sale.", "metrics": metrics})
    assert len(described) <= rs.DESCRIPTION_LIMIT
    assert described.startswith("One row per sale. Metrics: m0 = ")
    long = rs.describe({"description": "x" * 400})
    assert len(long) == rs.DESCRIPTION_LIMIT and long.endswith("…")


def test_schema_changes_that_break_the_models_and_that_do_not():
    recorded = {"a": "bigint", "b": "varchar"}
    assert rs.schema_diff(recorded, dict(recorded)) == ([], [])
    assert rs.schema_diff(recorded, {"a": "integer", "c": "varchar"}) == (
        ["column b removed", "column a changed from bigint to integer"],
        ["column c added (varchar)"],
    )


def test_the_rejected_share_is_of_written_and_rejected_rows():
    assert rs.over_limit({"t": (95, 5), "empty": (0, 0)}, 5) == []
    assert rs.over_limit({"t": (94, 6)}, 5) == [
        "t: 6 of 100 rows rejected (6.00% > 5%)"
    ]


class _Cursor:
    """A Trino cursor over rows, as many at a time as it is asked for."""

    def __init__(self, names, rows):
        self.description, self.rows = [(n,) for n in names], rows

    def execute(self, sql):
        self.sql = sql

    def fetchmany(self, size):
        batch, self.rows = self.rows[:size], self.rows[size:]
        return batch


COLUMNS = [
    ("id", "bigint"),
    ("price", "decimal(12,2)"),
    ("at", "timestamp"),
    ("flag", "boolean"),
    ("name", "string"),
]


@pytest.mark.parametrize("batch", [1, 2, 100])
def test_rows_are_typed_whatever_the_batch(monkeypatch, batch):
    monkeypatch.setattr(rs, "BATCH", batch)
    at = datetime(2026, 12, 1, 10, 0, 0, 123456)
    rows = [(1, Decimal("1.50"), at, True, "x"), (None,) * 5, (3, None, at, False, "")]
    got = rs.fetch(_Cursor([n for n, _ in COLUMNS], rows), "select", COLUMNS, "m")
    assert len(got) == 3 and list(got.columns) == [n for n, _ in COLUMNS]
    assert str(got["id"].dtype) == "Int64" and got["id"][0] == 1
    assert "decimal128(12, 2)" in str(got["price"].dtype)
    assert got["price"][0] == Decimal("1.50") and pd.isna(got["price"][2])
    assert str(got["at"].dtype) == "datetime64[us]" and got["at"][0] == at
    assert str(got["flag"].dtype) == "boolean" and not got["flag"][2]
    assert pd.isna(got["flag"][1])
    assert got["name"][2] == "" and pd.isna(got["name"][1])


def test_no_rows_keep_their_types():
    got = rs.fetch(_Cursor([n for n, _ in COLUMNS], []), "select", COLUMNS, "m")
    assert len(got) == 0 and str(got["id"].dtype) == "Int64"


@pytest.mark.parametrize("batch", [1, 2, 100])
def test_a_bigint_past_float_precision_keeps_its_value_next_to_a_null(monkeypatch, batch):
    monkeypatch.setattr(rs, "BATCH", batch)
    big = 2**53 + 1
    rows = [(big,), (None,), (None,), (big,)]
    got = rs.fetch(_Cursor(["id"], rows), "select", [("id", "bigint")], "m")
    assert got["id"].isna().tolist() == [False, True, True, False]
    assert got["id"][0] == big and got["id"][3] == big


def test_dbt_gets_the_window_or_none():
    window = ("2026-12-01 10:00:00", "2026-12-01 11:00:00")
    args = rs.dbt_args("build", Path("p"), Path("t"), window, "tag:hourly")
    given = yaml.safe_load(args[args.index("--vars") + 1])
    assert given == {"start_time": window[0], "end_time": window[1]}
    assert "--vars" not in rs.dbt_args("build", Path("p"), Path("t"), None, "tag:daily")


def _result(kind: str, status: str) -> SimpleNamespace:
    return SimpleNamespace(status=status, node=SimpleNamespace(resource_type=kind))


def _built(*results, success=False, exception=None) -> SimpleNamespace:
    """What dbtRunner.invoke returns of a build with these node results."""
    return SimpleNamespace(
        success=success,
        exception=exception,
        result=SimpleNamespace(results=list(results)) if results else None,
    )


class _Dbt:
    """dbt's runner: `compile` succeeds, `build` answers `built`, and each sees the project it is given."""

    def __init__(self, built):
        self.built, self.singular_tests = built, {}

    def invoke(self, args):
        project = Path(args[args.index("--project-dir") + 1])
        self.singular_tests[args[0]] = sorted(
            p.name for p in (project / "tests").glob("*.sql")
        )
        return self.built if args[0] == "build" else _built(success=True)


@pytest.fixture
def mart_run(tmp_path, monkeypatch):
    """Run the sales mart's daily job against a dbt whose build answers `built`; returns the dbt and whether the run wrote."""

    def run(built, on_check_failure="warn"):
        spec = yaml.safe_load(yaml.safe_dump(GOLD))
        spec["marts"][0]["requirements"]["on_check_failure"] = on_check_failure
        (tmp_path / "system.yaml").write_text(yaml.safe_dump(spec))
        mart = tmp_path / "marts" / "sales"
        (mart / "models" / "gold").mkdir(parents=True, exist_ok=True)
        (mart / "tests").mkdir(exist_ok=True)
        (mart / "tests" / "reconcile_revenue.sql").write_text("select 1 where false")
        (mart / "dbt_project.yml").write_text("name: analytics\n")
        dbt, landed = _Dbt(built), []
        main = ModuleType("dbt.cli.main")
        main.dbtRunner = lambda: dbt
        for name in ("dbt", "dbt.cli"):
            monkeypatch.setitem(sys.modules, name, ModuleType(name))
        monkeypatch.setitem(sys.modules, "dbt.cli.main", main)
        monkeypatch.delenv("HOPSWORKS_JOB_NAME", raising=False)
        monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(tmp_path))
        layer = rs.Layer(tmp_path, "daily", "sales")
        layer.conn = SimpleNamespace(close=lambda: None)
        monkeypatch.setattr(layer, "connect", lambda: None)
        monkeypatch.setattr(layer, "check_sources", lambda: None)
        monkeypatch.setattr(layer, "land", landed.append)
        layer.run()
        return dbt, bool(landed)

    return run


def test_dbt_builds_with_the_singular_tests_of_the_project(mart_run):
    dbt, wrote = mart_run(_built(success=True))
    assert dbt.singular_tests["build"] == ["reconcile_revenue.sql"] and wrote


@pytest.mark.parametrize(
    "results",
    [
        [_result("test", "fail")],
        [_result("test", "pass"), _result("test", "fail"), _result("test", "skipped")],
    ],
    ids=["failed", "failed-and-skipped-after-it"],
)
def test_warn_writes_past_data_tests_that_failed(mart_run, results):
    assert mart_run(_built(*results))[1]


@pytest.mark.parametrize(
    "built",
    [
        _built(_result("test", "fail"), _result("test", "error")),
        _built(_result("model", "error")),
        _built(_result("test", "fail"), _result("seed", "skipped")),
        _built(_result("unit_test", "fail")),
        _built(_result("test", "fail"), exception=RuntimeError("no connection")),
        _built(_result("test", "skipped")),
        _built(),
    ],
    ids=[
        "test-error",
        "model-error",
        "node-skipped",
        "unit-test",
        "exception",
        "nothing-failed",
        "no-results",
    ],
)
def test_warn_does_not_write_past_a_build_that_did_not_run(mart_run, built):
    with pytest.raises(SystemExit, match="dbt build failed, nothing written"):
        mart_run(built)


def test_a_failed_data_test_stops_a_mart_that_does_not_warn(mart_run):
    with pytest.raises(SystemExit, match="dbt build failed, nothing written"):
        mart_run(_built(_result("test", "fail")), on_check_failure="fail")


SILVER = {
    "layer": {"kind": "silver", "slug": "shop-silver"},
    "deletes": "propagate",
    "sources": [{"name": "raw_orders"}],
    "outputs": {
        "jobs": [{"cadence": "daily", "tables": ["orders", "customers"]}],
        "tables": [
            {"name": "orders", "sources": ["raw_orders"]},
            {"name": "customers", "sources": ["raw_orders"]},
        ],
    },
}


def test_propagated_deletes_need_a_deletes_model_for_every_table(tmp_path, monkeypatch):
    (tmp_path / "system.yaml").write_text(yaml.safe_dump(SILVER))
    models = tmp_path / "compiled"
    models.mkdir()
    for model in ("orders", "customers", "orders_deletes"):
        (models / f"{model}.sql").write_text("select 1")
    layer = rs.Layer(tmp_path, "daily")
    read = []
    monkeypatch.setattr(rs, "fetch", lambda *args: read.append(args))
    monkeypatch.setattr(layer, "write", lambda *args: read.append(args))
    layer.cur = None

    with pytest.raises(SystemExit) as stopped:
        layer.land(models)

    assert "customers needs model customers_deletes" in str(stopped.value)
    assert "orders needs" not in str(stopped.value) and not read


CLICKS = {
    "layer": {"kind": "silver", "slug": "clicks-silver"},
    "deletes": "propagate",
    "sources": [{"name": "raw_clicks"}],
    "outputs": {
        "jobs": [{"cadence": "daily", "tables": ["clicks"]}],
        "tables": [
            {
                "name": "clicks",
                "sources": ["raw_clicks"],
                "primary_key": ["click_id"],
                "partition_key": ["event_date"],
                "columns": [
                    {"name": "click_id", "type": "bigint", "description": "The click."},
                    {"name": "event_date", "type": "date", "description": "The partition."},
                    {"name": "url", "type": "string", "description": "The page."},
                ],
            }
        ],
    },
}


class _Models(_Cursor):
    """A Trino cursor that answers each compiled model, whose SQL is its name, with that model's columns and rows."""

    def __init__(self, results):
        self.results = results

    def execute(self, sql):
        names, self.rows = self.results[sql]
        self.description = [(n,) for n in names]


def _clicks(tmp_path, monkeypatch, deletes_columns):
    """The clicks layer, its compiled models, and the list its writes go to; clicks_deletes returns `deletes_columns`."""
    (tmp_path / "system.yaml").write_text(yaml.safe_dump(CLICKS))
    models = tmp_path / "compiled"
    models.mkdir()
    for model in ("clicks", "clicks_deletes"):
        (models / f"{model}.sql").write_text(model)
    row = {"click_id": 7, "event_date": date(2026, 12, 1), "url": "/cart"}
    layer = rs.Layer(tmp_path, "daily")
    layer.cur = _Models(
        {
            "clicks": (list(row), [tuple(row.values())]),
            "clicks_deletes": (deletes_columns, [tuple(row[c] for c in deletes_columns)]),
        }
    )
    written = []
    monkeypatch.setattr(layer, "write", lambda *args: written.append(args))
    return layer, models, written


def test_propagated_deletes_carry_the_primary_key_and_the_partition_columns(tmp_path, monkeypatch):
    layer, models, written = _clicks(
        tmp_path, monkeypatch, ["click_id", "event_date", "url"]
    )
    layer.land(models)
    deletes = written[0][4]
    assert list(deletes.columns) == ["click_id", "event_date"]
    assert deletes["click_id"][0] == 7 and deletes["event_date"][0] == date(2026, 12, 1)


@pytest.mark.parametrize(
    ("returned", "missing"),
    [(["click_id"], "event_date"), (["event_date"], "click_id")],
    ids=["no-partition-column", "no-primary-key"],
)
def test_a_deletes_model_without_a_key_column_stops_the_run_before_any_write(
    tmp_path, monkeypatch, returned, missing
):
    layer, models, written = _clicks(tmp_path, monkeypatch, returned)
    with pytest.raises(SystemExit, match=f"model clicks_deletes does not return {missing}"):
        layer.land(models)
    assert not written
