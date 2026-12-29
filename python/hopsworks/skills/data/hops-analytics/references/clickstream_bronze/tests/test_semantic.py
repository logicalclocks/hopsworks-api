"""The fact tables the metrics read, the metric definitions, and the dashboard's charts, without a cluster."""

from __future__ import annotations

import importlib.util
import json
import re
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest
import yaml


LAYER = Path(__file__).resolve().parents[1]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, LAYER / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


cs = _load("clickstream")
dash = _load("clickstream_dashboard")
END = datetime(2026, 10, 7)
MODELS = LAYER / "semantic" / "models"
KNOWLEDGE = yaml.safe_load((MODELS / "clickstream.yml").read_text())["knowledge"]
DATASETS = {d["name"]: d for d in KNOWLEDGE["datasets"]}
CONSTELLATIONS = {c["name"]: c for c in KNOWLEDGE.get("constellations") or []}
SAVED = sorted((MODELS / "saved").glob("*.sql"))
# The reference keeps its tables and reconcile checks in bronze.yaml, a layer built from it in system.yaml.
SPEC = next(p for p in (LAYER / "bronze.yaml", LAYER / "system.yaml") if p.exists())
# In these definitions SQL words are upper case, so the lower case words of an expression are names.
_NAMES = re.compile(r"\b[a-z_][a-z0-9_]*\b")
_AGGREGATE = re.compile(r"\b(SUM|COUNT|AVG|MIN|MAX|AGG)\(")


def _names(expr: str) -> set[str]:
    return set(_NAMES.findall(re.sub(r"'[^']*'", "", expr)))


def _features(dataset: dict) -> set[str]:
    table = re.fullmatch(r"ref\('clickstream_(\w+)'\)", dataset["source"]).group(1)
    return set(cs.TABLES[table]["features"])


def _metrics(table: str) -> set[str]:
    if table in DATASETS:
        calculations = DATASETS[table].get("calculations") or []
        return {c["name"] for c in calculations if _AGGREGATE.search(c["expr"])}
    return {m["name"] for m in CONSTELLATIONS[table]["metrics"]}


def _fields(table: str) -> set[str]:
    """What a query groups and filters a table by: a dataset's columns and scalar calculations, a constellation's roles."""
    if table in DATASETS:
        dataset = DATASETS[table]
        scalar = {
            c["name"]
            for c in dataset.get("calculations") or []
            if not _AGGREGATE.search(c["expr"])
        }
        return _features(dataset) | scalar
    return {r["name"] for r in CONSTELLATIONS[table]["roles"]}


@pytest.fixture(scope="module")
def shop():
    start = END - timedelta(days=30)
    rng = cs._rng(start, 1)
    customers = cs.make_customers(
        rng, 1, 500, cs._times(rng, END - timedelta(days=900), start, 500)
    )
    products = cs.make_products(
        rng, 1, 100, cs._times(rng, END - timedelta(days=700), start, 100)
    )
    orders = cs.make_orders(
        rng, 1, cs._times(rng, start, END, 400), customers, products, END
    )
    clicks = cs.make_clicks(rng, start, END, 200_000, customers, products)
    return customers, products, orders, clicks


def test_a_session_is_one_row_and_a_click_delivered_twice_counts_once(shop):
    *_, clicks = shop
    assert clicks["click_id"].duplicated().sum() == 2
    sessions = cs.session_facts(clicks)
    assert sessions["session_id"].is_unique
    assert len(sessions) == clicks["session_id"].nunique()
    assert sessions["clicks"].sum() == clicks["click_id"].nunique()
    purchases = clicks[clicks["event_type"] == "purchase"]["session_id"].nunique()
    assert (sessions["purchases"] > 0).sum() == purchases
    assert set(sessions["visitor"]) == {"customer", "anonymous"}
    assert (sessions["duration_s"] >= 0).all()
    assert list(sessions.columns) == list(cs.TABLES["fct_sessions"]["features"])


def test_product_activity_is_one_row_per_product_and_hour(shop):
    _, products, _, clicks = shop
    activity = cs.product_facts(clicks, products)
    assert not activity.duplicated(["product_id", "hour"]).any()
    views = clicks.drop_duplicates("click_id")["event_type"].eq("product_view").sum()
    assert activity["views"].sum() == views
    assert list(activity.columns) == list(cs.TABLES["fct_product_activity"]["features"])


def test_order_lines_add_up_to_the_orders_and_carry_their_status(shop):
    customers, products, orders, _ = shop
    lines = cs.order_line_facts(orders, customers, products)
    assert not lines.duplicated(["order_id", "line_number"]).any()
    assert lines["amount"].sum() == pytest.approx(orders["total_amount"].sum(), abs=0.05)
    status = orders.set_index("order_id")["status"]
    assert (lines["status"].to_numpy() == status.loc[lines["order_id"]].to_numpy()).all()
    assert list(lines.columns) == list(cs.TABLES["fct_order_lines"]["features"])


def test_a_day_restates_the_lines_of_the_orders_it_changed(shop):
    customers, products, orders, _ = shop
    changes = cs.daily_changes(
        cs._rng(END, 3), END, END + timedelta(days=1), customers, products, orders
    )
    current = {"customers": customers, "products": products, "orders": orders}
    lines = cs.changed_order_lines(current, changes, END + timedelta(days=1))
    assert set(lines["order_id"]) == set(changes["orders"]["order_id"])
    status = changes["orders"].set_index("order_id")["status"]
    assert (lines["status"].to_numpy() == status.loc[lines["order_id"]].to_numpy()).all()


def test_a_later_version_is_not_read_as_of_an_earlier_time():
    rows = pd.DataFrame(
        {
            "order_id": [1, 1, 2],
            "status": ["paid", "delivered", "paid"],
            "updated_at": pd.to_datetime(["2026-10-01", "2026-10-03", "2026-10-02"]),
        }
    )
    assert cs.as_of(rows, "order_id", datetime(2026, 10, 2, 12))["status"].tolist() == [
        "paid",
        "paid",
    ]
    assert cs.as_of(rows, "order_id", datetime(2026, 10, 4))["status"].tolist() == [
        "delivered",
        "paid",
    ]


def _blueprint_tables():
    return [t["name"] for t in yaml.safe_load(SPEC.read_text())["tables"]]


def test_every_dataset_reads_a_fact_table_with_the_columns_it_names():
    facts = [t for t in yaml.safe_load(SPEC.read_text())["tables"] if t.get("layer") == "gold"]
    assert sorted(d["source"] for d in DATASETS.values()) == sorted(
        f"ref('{t['name']}')" for t in facts
    )
    for name, dataset in DATASETS.items():
        columns = _features(dataset)
        assert set(dataset["primary_key"]) <= columns, name
        calculations = {c["name"] for c in dataset.get("calculations") or []}
        for calculation in dataset.get("calculations") or []:
            unknown = _names(calculation["expr"]) - columns - calculations
            assert not unknown, (name, calculation["name"], unknown)


def test_every_constellation_reads_the_datasets_and_metrics_it_names():
    for name, constellation in CONSTELLATIONS.items():
        roles = {r["name"] for r in constellation["roles"]}
        for fact in constellation["facts"]:
            dataset = DATASETS[fact["dataset"]]
            assert {r["name"] for r in fact["roles"]} == roles, (name, fact["dataset"])
            for role in fact["roles"]:
                assert _names(role["expr"]) <= _features(dataset), (name, role)
        for metric in constellation["metrics"]:
            for table, field in re.findall(r"AGG\((\w+)\.(\w+)\)", metric["expr"]):
                assert field in _metrics(table), (name, metric["name"])


def test_every_saved_query_reads_metrics_and_fields_its_table_defines():
    assert {p.stem for p in SAVED} == {
        "daily_overview",
        "funnel_by_device_and_referrer",
        "category_sales_weekly",
    }
    for path in SAVED:
        text = path.read_text()
        assert re.match(r"\{\{ config\(\s*metricflow=true,", text), path.name
        query = text.split("}}", 1)[1]
        table = re.search(r"\bFROM (\w+)", query).group(1)
        assert set(re.findall(r"AGG\((\w+)\)", query)) <= _metrics(table), path.name
        grouped = re.findall(r"^\s+(?:DATE_TRUNC\('\w+', )?(\w+)\)?(?: AS \w+)?,$", query, re.M)
        assert set(grouped) <= _fields(table), (path.name, set(grouped) - _fields(table))


def test_the_dashboard_charts_metrics_and_fields_the_semantic_layer_defines():
    for chart in dash.CHARTS:
        table = chart["table"]
        assert set(chart["metrics"]) <= _metrics(table), chart["name"]
        assert set(dash.group_by(chart)) <= _fields(table), chart["name"]


def test_a_charts_statement_names_each_column_as_its_chart_reads_it():
    line = next(c for c in dash.CHARTS if c["name"] == "traffic_daily")
    assert dash.statement(line) == (
        "SELECT DATE_TRUNC('day', occurred_at) AS occurred_at, AGG(sessions) AS sessions, "
        "AGG(purchase_sessions) AS purchase_sessions, AGG(orders) AS orders "
        "FROM traffic_and_sales GROUP BY 1"
    )
    number = next(c for c in dash.CHARTS if c["name"] == "revenue")
    assert dash.statement(number) == "SELECT AGG(revenue) AS revenue FROM order_lines"


def test_the_reconciled_metrics_exist():
    reconcile = yaml.safe_load(SPEC.read_text())["reconcile"]
    for metric in reconcile:
        table, field = metric.split(".")
        assert field in _metrics(table), metric


@pytest.mark.parametrize("semantic", [True, False])
def test_charts_read_saved_metrics_or_their_statements_columns(semantic):
    for chart in dash.CHARTS:
        form = dash.params(chart, semantic)
        metrics = form.get("metrics") or [form["metric"]]
        if semantic:
            assert metrics == chart["metrics"]
        else:
            assert [m["sqlExpression"] for m in metrics] == [
                f'MAX("{m}")' for m in chart["metrics"]
            ]
        if chart["kind"] == "bar":
            assert form["x_axis"] == chart["by"][0] and form["x_axis_sort"] == chart["metrics"][0]


def test_the_layout_fills_rows_of_twelve_columns():
    layout = json.loads(dash.position_json("t", list(range(len(dash.CHARTS)))))
    rows = [v for k, v in layout.items() if k.startswith("ROW-")]
    widths = [sum(layout[c]["meta"]["width"] for c in row["children"]) for row in rows]
    assert widths == [12] * len(rows)


class _Superset:
    """Superset's REST API as the program calls it, keeping what it is asked to create."""

    def __init__(self):
        self.charts, self.dashboards, self.datasets = {}, {}, {}
        self.queried, self.made = [], 0

    def _request(self, method, path, json_data=None):
        if path == "/api/v1/chart/data":
            self.queried.append(json_data)
            grouped = json_data["queries"][0]["columns"]
            return {"result": [{"rowcount": 0 if "referrer" in grouped else 3}]}
        kind = path.split("/")[3]
        store = {"chart": self.charts, "dashboard": self.dashboards, "dataset": self.datasets}
        return {"result": list(store[kind].values())} if method == "GET" else {}

    def list_databases(self):
        return {"result": [{"id": 3, "database_name": "Semantic__p__u"}, {"id": 1, "database_name": "Trino__p__u"}]}

    def create_dataset(self, **given):
        ident = 100 + len(self.datasets)
        self.datasets[ident] = {"id": ident, **given}
        return {"id": ident}

    def update_dataset(self, ident, **given):
        self.datasets[ident].update(given)

    def create_chart(self, **given):
        self.made += 1
        ident = self.made
        self.charts[ident] = {"id": ident, "dashboards": [], **given}
        return {"id": ident}

    def get_chart(self, ident):
        chart = self.charts[ident]
        return {"result": {**chart, "dashboards": [{"id": d} for d in chart["dashboards"]]}}

    def update_chart(self, ident, **given):
        self.charts[ident].update(given)

    def delete_chart(self, ident):
        del self.charts[ident]

    def create_dashboard(self, **given):
        self.dashboards[7] = {"id": 7, **given}
        return {"id": 7}

    def update_dashboard(self, ident, **given):
        self.dashboards[ident].update(given)

    def delete_dashboard(self, ident):
        del self.dashboards[ident]
        for chart in self.charts.values():
            chart["dashboards"] = [d for d in chart["dashboards"] if d != ident]

    def delete_dataset(self, ident):
        del self.datasets[ident]


# The caller's dataset of each table on the semantic connection.
_TABLE_DATASETS = {"sessions": 41, "order_lines": 42, "product_activity": 43, "traffic_and_sales": 44}


class _Semantic:
    def __init__(self, connected):
        self.connected = connected
        self.explored = []

    def explore_url(self, metric):
        self.explored.append(metric)
        if not self.connected:
            error = RuntimeError("no semantic connection")
            error.error_code = dash.NO_SEMANTIC_CONNECTION
            raise error
        table, field = metric.split(".")
        form = json.dumps({"datasource": f"{_TABLE_DATASETS[table]}__table", "metrics": [field]})
        return f"https://h/superset/explore/?form_data={form}"

    def sql(self, statement):
        return f"-- compiled\n{statement}"


class _Project:
    name = "Shop"


@pytest.mark.parametrize("connected", [True, False])
def test_a_rerun_updates_the_dashboard_in_place(connected):
    api = _Superset()
    for _ in range(2):
        ident, empty = dash.build(api, _Project(), _Semantic(connected), "Shop: traffic")
    assert ident == 7 and len(api.dashboards) == 1
    assert empty == ["Conversion rate by referrer (chart 20): no rows"]
    assert len(api.queried) == 2 * len(dash.CHARTS)
    assert all(json.loads(c["query_context"]) in api.queried for c in api.charts.values())
    assert len(api.charts) == len(dash.CHARTS)
    assert all(c["dashboards"] == [7] for c in api.charts.values())
    used = {c["datasource_id"] for c in api.charts.values()}
    if connected:
        # Each chart reads the dataset of its own table.
        assert all(
            c["datasource_id"] == _TABLE_DATASETS[chart["table"]]
            for c, chart in zip(sorted(api.charts.values(), key=lambda c: c["id"]), dash.CHARTS)
        )
        assert used == set(_TABLE_DATASETS.values()) and not api.datasets
    else:
        assert len(api.datasets) == len(dash.CHARTS) == len(used)
        assert all(d["database_id"] == 1 for d in api.datasets.values())
        assert {d["sql"] for d in api.datasets.values()} == {
            f"-- compiled\n{dash.statement(chart)}" for chart in dash.CHARTS
        }


def test_a_chart_on_no_dashboard_is_the_programs_by_its_mark_and_not_by_its_title():
    api, title = _Superset(), "Shop: traffic"
    # A member's chart, a neighbouring layer's, and one a failed run of this program left.
    theirs = api.create_chart(slice_name="Sessions", description="Visits per day")["id"]
    other = dash.chart_mark("Outlet: traffic")
    neighbours = api.create_chart(slice_name="Sessions", description=other)["id"]
    left = api.create_chart(slice_name="Sessions", description=dash.chart_mark(title))["id"]

    dash.build(api, _Project(), _Semantic(True), title)

    assert {theirs, neighbours} <= set(api.charts) and left not in api.charts
    built = set(api.charts) - {theirs, neighbours}
    assert len(built) == len(dash.CHARTS)
    assert all(api.charts[c]["description"] == dash.chart_mark(title) for c in built)

    # A dashboard deleted in Superset leaves its charts on none.
    api.delete_dashboard(7)
    removed = dash.delete(api, _Project(), title)

    assert set(api.charts) == {theirs, neighbours}
    assert sorted(removed["charts"]) == sorted(built) and removed["dashboards"] == []


def test_delete_removes_the_statement_datasets_and_no_other():
    api, title = _Superset(), "Shop: traffic"
    dash.build(api, _Project(), _Semantic(False), title)
    members = api.create_dataset(table_name="shop_metrics", schema="shop_featurestore")["id"]

    removed = dash.delete(api, _Project(), title)

    assert set(api.datasets) == {members} and not api.charts and not api.dashboards
    assert len(removed["datasets"]) == len(dash.CHARTS)
