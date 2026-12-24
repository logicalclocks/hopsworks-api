# Metrics from the semantic layer in Superset

How a chart reads a metric that a semantic project ([hops-semantic](../../../data/hops-semantic/SKILL.md)) defines: through the caller's own semantic connection in Superset, or, where Superset has none, through a dataset over the compiled SQL on the Trino connection.
The parent skill's "Metrics from the semantic layer" section says when; this file is the detail.

```bash
hops semantic metrics sales                     # the metrics, as <table>.<field>, and the tag schemas each sets
hops semantic catalog sales --table orders      # what that table's metrics can be grouped and filtered by
```

## Which path

Each Data owner and Data scientist of a project with Superset has one semantic connection in Superset for the whole Hopsworks project.
A query on it runs on Trino as the member's own Trino user, so it reads only what the member can read.
The connection shows each semantic project of the Hopsworks project as a schema over Arrow Flight SQL, named by the semantic project's name, with one table per dataset, entity, constellation and saved query.
Creating, renaming or deleting a semantic project adds, renames or removes its schema; the connection stays as it is.
A statement is MetricFlow SQL, names its tables with their schema, `sales.orders`, and reads one schema.

Ask Hopsworks whether the connection is there; do not look a database up by name:

```python
sales = project.get_semantic_layer_api().get_project("sales")
sales.explore_url("orders.revenue")   # works from a terminal, a job and an external client
```

Only code 600014, `SEMANTIC_LAYER_DASHBOARDS_DISABLED` (HTTP 503), from `explore_url`, `create_dashboard` or `hops semantic dashboard` selects datasets over compiled SQL: Superset without the Hopsworks image's driver, `superset_semantic_enabled` off, or the project without the Superset service.
An authentication failure, any other 4xx or 5xx, and 600015, `SEMANTIC_LAYER_SUPERSET_ERROR` (Superset did not answer), are errors to report: retry or fix them, and never fall back on them.

## Your connection: datasets of the semantic project's tables

### A dashboard of metrics

Let Hopsworks build it.
It needs no Superset client, so it also works from an external client:

```bash
hops semantic dashboard sales --table orders --metric revenue --metric order_count --group-by status --time-column ordered_at --title "Sales overview"
# Created dashboard 12 "Sales overview": https://<host>/hopsworks-api/superset/superset/dashboard/12/?projectId=119
```

```python
sales = project.get_semantic_layer_api().get_project("sales")
sales.create_dashboard("orders", ["revenue", "order_count"], group_by=["status", "channel"], time_column="ordered_at", title="Sales overview")
# {"id": 12, "title": "Sales overview", "url": "https://<host>/hopsworks-api/superset/superset/dashboard/12/?projectId=119"}
sales.create_dashboard(saved_query="revenue_by_country")   # on the saved query's table; also hops semantic dashboard sales --saved-query revenue_by_country
sales.explore_url("orders.revenue")                        # Explore on the metric's table, nothing saved
```

- It reads a dataset of `table` (or the saved query's table) in the semantic project's schema on the caller's connection, which it creates the first time and reuses.
- It holds a line chart per metric over `time_column`, a big number with a trendline for the first metric, a table broken down by `group_by`, and native filters on up to three of those columns; a table without a date or timestamp column gets a big number per metric in place of the charts over time.
- `metrics` are one to eight metrics of `table`, by their field names.
- `time_column` is a column of `table`, by default its first date or timestamp column. `group_by` names columns of `table`, by default its first text column, or a related dataset's by path, such as `customer.country`, which becomes a calculated column of the Superset dataset.
- A dashboard of a saved query is a table of its rows.
- An unknown table or saved query is a 404 with `error_code` 600001; a metric, a column or a path the table does not have is a 400.
- A 409 with 600017 means the caller's connection already has a dataset of that table which the semantic layer did not generate: rename or delete it in Superset.
- The caller owns it, and a rerun with the same title updates it in place, keeping its id and URL.
- A 503 with 600014 means semantic dashboards are not available, as above.

### Other charts

They go in a dashboard program (SKILL.md §7): list the table in `SEMANTIC_DATASETS`, and a chart names the entry as its `dataset`.

```python
SEMANTIC_DATASETS = [{"name": "sales_orders", "semantic_project": "sales", "metric": "orders.revenue"}]
```

The program gets the dataset of the metric's table from Hopsworks, which creates it on the caller's connection, in the semantic project's schema, or refreshes its columns and metrics, when it makes an Explore link of the entry's `metric`; the link names the dataset.
Without a semantic connection the program stops with `use METRIC_DATASETS instead`, before it changes anything.
A saved query's table gets its dataset with the saved query's dashboard, `create_dashboard(saved_query=...)`.
A chart on a dataset's or constellation's table:

- reads a metric as the saved metric of its name, `"metrics": ["revenue"]`, or as the SQL expression `AGG("revenue")`;
- reads `SUM`, `AVG`, `MIN`, `MAX`, `COUNT` and `ANY_VALUE` around a metric column as `AGG` too, so `AVG(revenue)` is revenue, never an average of it;
- groups and filters by the table's columns, calculations and roles by name, `"groupby": ["status"]`;
- puts time on a date or timestamp column, `"x_axis": "ordered_at"`, at the grain of `"time_grain_sqla"`.

Superset sends each chart as one statement over the table, which the semantic layer compiles at the chart's group-bys and grain, so a ratio or a distinct count is right at every grain.
A field across a relationship is not a column of the table. In a chart you build yourself, add it to the Superset dataset as a calculated column with the expression `"customer"."country"`, or define it as a calculation of the semantic dataset, such as `customer_country` with `expr: customer.country`.
A saved query's columns are plain columns: a chart that groups coarser than the saved query may sum an additive column such as revenue, never a ratio or a distinct count.

## No connection: datasets over compiled SQL on Trino

A chart reads a virtual dataset over the Trino SQL that a MetricFlow SQL statement or a saved query compiles to:

```bash
hops semantic sql sales "SELECT DATE_TRUNC('month', ordered_at) AS month, customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1, 2"
hops semantic sql sales --saved-query revenue_by_country
```

In a dashboard program (SKILL.md §7), list the statement or the saved query in `METRIC_DATASETS`; the program compiles it with `SemanticProject.sql` on every run, writes the SQL into the dataset (creating it the first time, refreshing its columns after), and a chart names the entry as its `dataset`.
The dataset in Superset is named after the dashboard and the entry (`<title slug>_<title digest>__<name>`), so two programs never write the same one:

```python
METRIC_DATASETS = [
    {
        "name": "sales_revenue_by_month",
        "semantic_project": "sales",
        "sql": "SELECT DATE_TRUNC('month', ordered_at) AS month, customer.country AS country, "
        "AGG(revenue) AS revenue, AGG(avg_order_value) AS avg_order_value FROM orders GROUP BY 1, 2",
    },
    {"name": "sales_by_country", "semantic_project": "sales", "saved_query": "revenue_by_country"},
]
```

- One dataset per statement: its columns are what the statement selects, one row per group.
  Group in the statement by what the charts group by.
  A chart then reads a metric column without aggregating it again (`MAX(revenue)` at the dataset's grain); only an additive metric, a sum or a count, may be summed when a chart groups coarser.
  A ratio or a distinct count summed again is wrong.
- Leave out `LIMIT` and `ORDER BY`; Superset applies its own.
- The SQL is fixed when the dataset is written.
  A dashboard program writes it again on every run, so rerun the program after the definitions change.
- The compiled SQL names its tables in full (`"delta"."<project>_featurestore"."<fg>_<version>"`), so the Trino connection's default catalog does not matter.
