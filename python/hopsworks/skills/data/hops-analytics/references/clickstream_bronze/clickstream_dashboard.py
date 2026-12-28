# ruff: noqa: INP001
"""Clickstream: traffic, conversion and sales.

Semantic project: the layer's, system.yaml's semantic_project.name.
Charts: sessions, conversion rate, revenue and average order value (big numbers); sessions and
purchases per day, revenue per day (lines); the funnel by device, the conversion rate by
referrer, revenue by category and by customer country (bars); the top products by revenue and
the most viewed products (tables).

The program behind the clickstream layer's Superset dashboard, which /hops-bronze runs once the
semantic project is registered. It follows hops-superset's dashboard program, and every chart
reads metrics of one table of the semantic project, so the dashboard shows the numbers the
metrics define. Each chart reads the caller's dataset of its table on the semantic connection in
Superset; where Superset has none, it reads a dataset on the Trino connection over the SQL the
chart's MetricFlow SQL statement compiles to.

    python clickstream_dashboard.py            # create, or update in place; prints its id, title, URL and empty charts as JSON
    python clickstream_dashboard.py --delete   # remove what this program created

Superset is reachable only inside the cluster, so the program runs in a Hopsworks terminal, in
the layer's directory, where it reads system.yaml. A rerun updates the charts and the layout in
place, keeping the dashboard's id and URL.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse


# The code of SEMANTIC_LAYER_DASHBOARDS_DISABLED: Superset has no semantic connections in this project.
NO_SEMANTIC_CONNECTION = 600014

# One entry per chart: the table of the semantic project it reads, its metrics, for a line the
# date or timestamp field it runs over, by day, and for a bar or a table the fields it groups by.
CHARTS = [
    {
        "name": "sessions",
        "title": "Sessions",
        "kind": "number",
        "table": "sessions",
        "metrics": ["sessions"],
    },
    {
        "name": "conversion",
        "title": "Conversion rate",
        "kind": "number",
        "table": "sessions",
        "metrics": ["conversion_rate"],
        "format": ".2%",
    },
    {
        "name": "revenue",
        "title": "Revenue (EUR)",
        "kind": "number",
        "table": "order_lines",
        "metrics": ["revenue"],
        "format": ",.0f",
    },
    {
        "name": "aov",
        "title": "Average order value (EUR)",
        "kind": "number",
        "table": "order_lines",
        "metrics": ["average_order_value"],
        "format": ",.2f",
    },
    {
        "name": "traffic_daily",
        "title": "Sessions, sessions with a purchase and orders, per day",
        "kind": "line",
        "table": "traffic_and_sales",
        "metrics": ["sessions", "purchase_sessions", "orders"],
        "time": "occurred_at",
        "width": 6,
    },
    {
        "name": "revenue_daily",
        "title": "Revenue per day (EUR)",
        "kind": "line",
        "table": "order_lines",
        "metrics": ["revenue"],
        "time": "order_ts",
        "width": 6,
    },
    {
        "name": "funnel_device",
        "title": "Sessions reaching each step, by device",
        "kind": "bar",
        "table": "sessions",
        "metrics": [
            "sessions",
            "product_view_sessions",
            "cart_sessions",
            "checkout_sessions",
            "purchase_sessions",
        ],
        "by": ["device"],
        "width": 6,
    },
    {
        "name": "conversion_referrer",
        "title": "Conversion rate by referrer",
        "kind": "bar",
        "table": "sessions",
        "metrics": ["conversion_rate"],
        "by": ["referrer"],
        "format": ".1%",
        "width": 6,
    },
    {
        "name": "revenue_category",
        "title": "Revenue by category (EUR)",
        "kind": "bar",
        "table": "order_lines",
        "metrics": ["revenue"],
        "by": ["category"],
        "width": 6,
    },
    {
        "name": "revenue_country",
        "title": "Revenue by customer country (EUR)",
        "kind": "bar",
        "table": "order_lines",
        "metrics": ["revenue"],
        "by": ["customer_country"],
        "width": 6,
    },
    {
        "name": "top_products",
        "title": "Top products by revenue",
        "kind": "table",
        "table": "order_lines",
        "metrics": ["revenue", "units_sold", "orders"],
        "by": ["brand", "product_name"],
        "width": 6,
    },
    {
        "name": "viewed_products",
        "title": "Most viewed products",
        "kind": "table",
        "table": "product_activity",
        "metrics": ["product_view_count", "add_to_cart_count", "view_to_cart_rate"],
        "by": ["brand", "product_name"],
        "formats": {"view_to_cart_rate": ".1%"},
        "width": 6,
    },
]


def group_by(chart: dict) -> list[str]:
    """The fields a chart's query groups by."""
    return [chart["time"]] if chart["kind"] == "line" else list(chart.get("by") or [])


def statement(chart: dict) -> str:
    """A chart's query in MetricFlow SQL: its metrics by its group-bys, a line's by day under the field's own name."""
    columns = [
        f"DATE_TRUNC('day', {name}) AS {name}" if chart["kind"] == "line" else name
        for name in group_by(chart)
    ]
    columns += [f"AGG({metric}) AS {metric}" for metric in chart["metrics"]]
    sql = f"SELECT {', '.join(columns)} FROM {chart['table']}"
    if group_by(chart):
        sql += " GROUP BY " + ", ".join(str(i + 1) for i in range(len(group_by(chart))))
    return sql


def params(chart: dict, semantic: bool) -> dict:
    """A chart's form data, over the semantic connection's dataset of its table or over a dataset of its own statement.

    On the semantic connection's dataset a metric is a saved metric of its name, which the semantic
    layer computes at the chart's group-bys. A dataset of a chart's statement already holds one row
    per group, so a chart reads each value as it is, with MAX.
    """

    def metric(name: str):
        if semantic:
            return name
        return {
            "expressionType": "SQL",
            "sqlExpression": f'MAX("{name}")',
            "label": name,
            "optionName": f"metric_{name}",
            "hasCustomLabel": True,
        }

    metrics = [metric(m) for m in chart["metrics"]]
    fmt = chart.get("format", "SMART_NUMBER")
    kind = chart["kind"]
    if kind == "number":
        return {
            "viz_type": "big_number_total",
            "metric": metrics[0],
            "adhoc_filters": [],
            "y_axis_format": fmt,
        }
    if kind == "line":
        return {
            "viz_type": "echarts_timeseries_line",
            "x_axis": chart["time"],
            "time_grain_sqla": "P1D",
            "metrics": metrics,
            "groupby": [],
            "adhoc_filters": [],
            "row_limit": 10000,
            "show_legend": True,
            "rich_tooltip": True,
            "y_axis_format": fmt,
        }
    if kind == "bar":
        return {
            "viz_type": "echarts_timeseries_bar",
            "x_axis": chart["by"][0],
            "x_axis_force_categorical": True,
            "metrics": metrics,
            "groupby": [],
            "adhoc_filters": [],
            "row_limit": 100,
            "orientation": "vertical",
            "timeseries_limit_metric": metrics[0],
            "x_axis_sort": chart["metrics"][0],
            "x_axis_sort_asc": False,
            "show_legend": len(metrics) > 1,
            "y_axis_format": fmt,
        }
    return {
        "viz_type": "table",
        "query_mode": "aggregate",
        "groupby": list(chart["by"]),
        "metrics": metrics,
        "adhoc_filters": [],
        # Every row, ten to a page: a row limit of ten would warn that the data is partial.
        "row_limit": 1000,
        "server_page_length": 10,
        "page_length": 10,
        "timeseries_limit_metric": metrics[0],
        "order_desc": True,
        "show_cell_bars": True,
        "column_config": {
            name: {"d3NumberFormat": fmt} for name, fmt in chart.get("formats", {}).items()
        },
    }


def query_context(chart: dict, dataset_id: int, semantic: bool) -> dict:
    """The query Superset runs for a chart, saved with it so its data can be read without opening the dashboard."""
    form = {**params(chart, semantic), "datasource": f"{dataset_id}__table"}
    metrics = form.get("metrics") or [form["metric"]]
    kind = chart["kind"]
    query = {"metrics": metrics, "filters": [], "row_limit": form.get("row_limit", 1)}
    if kind == "line":
        # isColumnReference makes Superset truncate the column to the grain rather than send an expression.
        query["columns"] = [
            {
                "columnType": "BASE_AXIS",
                "sqlExpression": chart["time"],
                "label": chart["time"],
                "isColumnReference": True,
                "expressionType": "SQL",
                "timeGrain": "P1D",
            }
        ]
        query["extras"] = {"time_grain_sqla": "P1D"}
    else:
        query["columns"] = list(chart.get("by") or [])
    query["orderby"] = [[metrics[0], False]] if kind in ("bar", "table") else []
    return {
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [query],
        "form_data": form,
        "result_format": "json",
        "result_type": "full",
    }


def empty_charts(api, chart_ids: list[int], contexts: list[dict]) -> list[str]:
    """The charts whose query returns no rows, or fails, each with why."""
    found = []
    for chart, chart_id, context in zip(CHARTS, chart_ids, contexts, strict=True):
        try:
            result = api._request("POST", "/api/v1/chart/data", json_data=context)
            rows = result["result"][0].get("rowcount") or 0
            if not rows:
                found.append(f"{chart['title']} (chart {chart_id}): no rows")
        except Exception as err:
            found.append(f"{chart['title']} (chart {chart_id}): {err}")
    return found


def list_all(api, resource: str) -> list[dict]:
    """Every object of a kind; the public list_* methods return only the first page."""
    items, page = [], 0
    while True:
        batch = api._request(
            "GET", f"/api/v1/{resource}/?q=(page:{page},page_size:100)"
        ).get("result", [])
        items.extend(batch)
        if len(batch) < 100:
            return items
        page += 1


def find_trino_db_id(api) -> int:
    """The Superset database backed by Trino; its id differs per installation."""
    for db in api.list_databases()["result"]:
        name = db.get("database_name", "").lower()
        if "trino" in name and not name.startswith("semantic"):
            return db["id"]
    raise RuntimeError("No Trino database connection found in Superset")


def semantic_dataset(semantic_project, table: str, metric: str) -> int | None:
    """The caller's dataset of a table of the semantic project, None when Superset has no semantic connection.

    Hopsworks creates it, or refreshes its columns, when it makes an Explore link of one of the
    table's metrics: each metric becomes a saved metric of the dataset and the time columns are
    marked temporal.
    """
    try:
        link = semantic_project.explore_url(f"{table}.{metric}")
    except Exception as err:
        if getattr(err, "error_code", None) == NO_SEMANTIC_CONNECTION:
            return None
        raise
    form_data = json.loads(parse_qs(urlparse(link).query)["form_data"][0])
    # Superset names a chart's dataset "<dataset id>__table".
    return int(form_data["datasource"].split("__")[0])


def metric_dataset_name(title: str, chart: dict) -> str:
    """The dataset of a chart's statement, named after the dashboard, so two programs never share one."""
    slug = re.sub(r"[^a-z0-9]+", "_", title.lower()).strip("_")
    digest = hashlib.sha256(title.encode()).hexdigest()[:8]
    return f"{slug}_{digest}__{chart['name']}"


def ensure_metric_dataset(
    api, database_id: int, schema: str, semantic_project, title: str, chart: dict
) -> int:
    """Write the SQL the chart's statement compiles to now into the chart's dataset, creating it if needed."""
    sql = semantic_project.sql(statement(chart))
    name = metric_dataset_name(title, chart)
    for ds in list_all(api, "dataset"):
        if ds.get("table_name") == name and ds.get("schema") == schema:
            api.update_dataset(ds["id"], sql=sql)
            # A changed group-by changes the columns, which Superset reads only on a refresh.
            api._request("PUT", f"/api/v1/dataset/{ds['id']}/refresh")
            return ds["id"]
    return api.create_dataset(
        database_id=database_id, table_name=name, schema=schema, sql=sql
    )["id"]


def find_dashboard(api, title: str) -> int | None:
    return next(
        (
            d["id"]
            for d in list_all(api, "dashboard")
            if d.get("dashboard_title") == title
        ),
        None,
    )


def chart_mark(title: str) -> str:
    """The description this program gives each chart it creates for the dashboard `title`.

    A chart on no dashboard is this program's only when it carries it: a run that failed before
    it linked its charts leaves them so, and so does a dashboard deleted before its charts.
    """
    return f"Built by clickstream_dashboard.py for the dashboard {title}."


def owned_charts(api, dashboard_id: int | None, title: str) -> list[int]:
    """Charts this program made: linked only to its dashboard, or unlinked and described with its mark.

    A chart linked to another dashboard as well is detached from this one and kept. An unlinked
    chart without the mark is someone else's, whatever its name: "Sessions" is a common one.
    """
    mark = chart_mark(title)
    owned = []
    for chart in list_all(api, "chart"):
        found = api.get_chart(chart["id"])["result"]
        linked = {d.get("id") for d in found.get("dashboards") or []}
        if dashboard_id is not None and dashboard_id in linked:
            others = sorted(linked - {dashboard_id})
            if others:
                api.update_chart(chart["id"], dashboards=others)
            else:
                owned.append(chart["id"])
        elif not linked and found.get("description") == mark:
            owned.append(chart["id"])
    return owned


def position_json(title: str, chart_ids: list[int]) -> str:
    """A grid of rows whose widths sum to 12, one chart cell per chart, in CHARTS order."""
    layout = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": [],
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}},
    }
    row, used = [], 0

    def close_row() -> None:
        row_id = f"ROW-{len(layout['GRID_ID']['children']) + 1}"
        layout[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": list(row),
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
        for child in row:
            layout[child]["parents"] = ["ROOT_ID", "GRID_ID", row_id]
        layout["GRID_ID"]["children"].append(row_id)
        row.clear()

    for chart, chart_id in zip(CHARTS, chart_ids, strict=True):
        width = chart.get("width", 3)
        if used + width > 12:
            close_row()
            used = 0
        node = f"CHART-{chart_id}"
        layout[node] = {
            "type": "CHART",
            "id": node,
            "children": [],
            "parents": [],
            "meta": {
                "width": width,
                "height": 25 if chart["kind"] == "number" else 50,
                "chartId": chart_id,
                "sliceName": chart["title"],
            },
        }
        row.append(node)
        used += width
    if row:
        close_row()
    return json.dumps(layout)


def build(api, project, semantic_project, title: str) -> tuple[int, list[str]]:
    """Create or update the datasets, charts and dashboard; return the dashboard id and the charts with no data."""
    # Looked up before the old charts go, so a failure leaves the dashboard as it was.
    first = {}
    for chart in CHARTS:
        first.setdefault(chart["table"], chart["metrics"][0])
    on_table = {}
    for table, metric in first.items():
        found = semantic_dataset(semantic_project, table, metric)
        if found is None:
            on_table = None
            break
        on_table[table] = found
    if on_table is not None:
        datasets = {chart["name"]: on_table[chart["table"]] for chart in CHARTS}
    else:
        schema = f"{project.name.lower()}_featurestore"
        database_id = find_trino_db_id(api)
        datasets = {
            chart["name"]: ensure_metric_dataset(
                api, database_id, schema, semantic_project, title, chart
            )
            for chart in CHARTS
        }
    existing = find_dashboard(api, title)
    # Replace every chart this dashboard had, so a chart dropped from CHARTS goes too.
    for chart_id in owned_charts(api, existing, title):
        api.delete_chart(chart_id)
    chart_ids, contexts = [], []
    for chart in CHARTS:
        semantic = on_table is not None
        form = params(chart, semantic)
        chart_id = api.create_chart(
            slice_name=chart["title"],
            viz_type=form["viz_type"],
            params=json.dumps(form),
            datasource_id=datasets[chart["name"]],
            datasource_type="table",
            description=chart_mark(title),
        )["id"]
        contexts.append(query_context(chart, datasets[chart["name"]], semantic))
        api.update_chart(chart_id, query_context=json.dumps(contexts[-1]))
        chart_ids.append(chart_id)
    layout = position_json(title, chart_ids)
    if existing is None:
        dashboard_id = api.create_dashboard(
            dashboard_title=title, published=True, position_json=layout
        )["id"]
    else:
        dashboard_id = existing
        api.update_dashboard(
            dashboard_id, dashboard_title=title, published=True, position_json=layout
        )
    for chart_id in chart_ids:
        api.update_chart(chart_id, dashboards=[dashboard_id])
    return dashboard_id, empty_charts(api, chart_ids, contexts)


def delete(api, project, title: str) -> dict[str, list]:
    """Remove this program's dashboard and charts, and the datasets of its charts' statements no other chart uses."""
    removed: dict[str, list] = {"dashboards": [], "charts": [], "datasets": []}
    dashboard_id = find_dashboard(api, title)
    charts = owned_charts(api, dashboard_id, title)
    if dashboard_id is not None:
        api.delete_dashboard(dashboard_id)
        removed["dashboards"].append(dashboard_id)
    for chart_id in charts:
        api.delete_chart(chart_id)
        removed["charts"].append(chart_id)
    # The semantic connection's datasets of the tables are the member's, shared by their dashboards: they stay.
    schema = f"{project.name.lower()}_featurestore"
    ours = {metric_dataset_name(title, chart) for chart in CHARTS}
    in_use = {c.get("datasource_id") for c in list_all(api, "chart")}
    for ds in list_all(api, "dataset"):
        if (
            ds.get("table_name") in ours
            and ds.get("schema") == schema
            and ds["id"] not in in_use
        ):
            api.delete_dataset(ds["id"])
            removed["datasets"].append(ds["id"])
    return removed


def dashboard_url(api, project_url: str, dashboard_id: int) -> str:
    """The dashboard's URL through Hopsworks, on the path Superset reports for it."""
    host = urlparse(project_url)
    path = api.get_dashboard(dashboard_id)["result"]["url"]
    return f"{host.scheme}://{host.netloc}/hopsworks-api/superset{path}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--delete", action="store_true", help="remove what this program created"
    )
    parser.add_argument(
        "--layer",
        type=Path,
        default=Path.cwd(),
        help="the layer's directory, with its system.yaml (the current one by default)",
    )
    args = parser.parse_args(argv)

    import hopsworks
    import yaml

    spec = yaml.safe_load((args.layer / "system.yaml").read_text(encoding="utf-8"))
    title = f"{spec['layer'].get('name') or spec['layer']['slug']}: traffic, conversion and sales"
    project = hopsworks.login()
    api = project.get_superset_api()
    if args.delete:
        print(json.dumps(delete(api, project, title)))
        return 0
    name = spec["semantic_project"]["name"]
    semantic_project = project.get_semantic_layer_api().get_project(name)
    if semantic_project is None:
        raise SystemExit(f"No semantic project {name}: register it first")
    dashboard_id, empty = build(api, project, semantic_project, title)
    url = dashboard_url(api, project.get_url(), dashboard_id)
    shown = {"id": dashboard_id, "title": title, "url": url, "charts": len(CHARTS)}
    print(json.dumps({**shown, "empty": empty}))
    return 1 if empty else 0


if __name__ == "__main__":
    sys.exit(main())
