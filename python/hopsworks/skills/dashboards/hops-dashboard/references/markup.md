# The dashboard's files

Everything the runtime (`dashboard_app/`) reads, and what it checks.
`python -m dashboard_runtime.check` (from `app/`) lists every problem at once; the app shows the same list instead of the dashboard while any remains.

## pages/

One Markdown file per page, named in lowercase letters, digits and hyphens (`sales-overview.md`).
A front matter names it; `order` sorts pages (default 100), and a dashboard with more than one page shows them as tabs.

```markdown
---
title: Sales overview
description: Net revenue, orders and accounts, by month, region, segment and product.
---
{@partial "header.md"}
{@partial "shop-filter-bar.md"}
{@partial "shop-kpis.md"}

<LineChart id=revenue_by_month title="Net revenue by month" metric=net_revenue x=month />

<Grid cols=2>
<Waterfall id=change_by_region metric=net_revenue by=region months=12 filters=segment,region />
<Custom id=trade_vs_rest component=tornado_chart filters=period,region />
</Grid>
```

`{@partial "file.md"}` is replaced by that file of `partials/` (nested at most five deep; a file name only, no path).
Tags start with a capital letter; attributes are `key=value`, `key="value with spaces"` or a bare `key` (true).
Text between tags is Markdown (headings, paragraphs, lists, tables, bold, italics, links), shown as text: HTML in it is not rendered.

### Layout

| Tag | Shows |
|---|---|
| `<Header title subtitle />` | The title card. |
| `<Ask />` | The Ask box: a text box with the Ask button on the same line. Put it right after the header. |
| `<FilterBar> ... </FilterBar>` | A card holding the page's filters. |
| `<Grid cols=N> ... </Grid>` | Its panels side by side, N columns (1 to 6). |

### Filters

| Tag | Attributes |
|---|---|
| `<DateRange name label default presets />` | Filters on the time column of each panel's source. `presets` (comma list) from `all, last_30_days, last_90_days, last_12_months, year_to_date, previous_year`; `default` one of them (`all`). |
| `<Dropdown name dimension label source />` | Filters on `dimension`; its values are the dimension's distinct values (at most 200), read from `source`, the first metrics file that has the dimension unless named. |

`name` is an identifier unique on the page.
A panel follows every filter of the page unless its `filters=` names the ones it follows; a filter a panel cannot follow (its source lacks the column) or does not follow shows on the panel as "Not filtered by ...".

### Panels

Every panel takes `id` (an identifier unique on the page), `title`, `subtitle`, `filters` and `ask=false` (kept out of the Ask box).
`metric` names metrics of one metrics file.

| Tag | Attributes | Shows |
|---|---|---|
| `<KPI metric sparkline />` | `sparkline`: a grain | The metric's value, and its trend by the grain |
| `<LineChart metric x by />` | `x`: a grain (month); `by`: a dimension, one line per value | The metrics over time |
| `<BarChart metric by horizontal limit />` | `by`: a dimension | The metric per value, largest first |
| `<Waterfall metric by months />` | `by`: a dimension; `months` (12) | The change per value over the last `months` whole months of data against the `months` before, and the net change of the two periods' totals. The changes add up to it, as steps, only for a `sum` or a `count` (not `DISTINCT`) of a saved query, with the values cut by `max_rows` as one more step; for any other metric (an average, a distinct count, a semantic project's metric) each change is drawn from zero beside the overall change |
| `<PivotTable metric rows columns />` | `rows`: dimensions; `columns`: a grain or a dimension | The metric per row and column, periods grouped under their year, and each row's total (its own query) |
| `<DataTable metric by limit />` | `by`: dimensions | The metrics per combination |
| `<DataTable query time filters limit />` | `query`: a file of `queries/`; `time`: its time column | The query's rows as they are; it follows only the filters it names, on its own columns |
| `<Custom component ... />` | `component`: a file of `components/`; any attribute overrides the component's | A custom chart |

Grains: `day, week, month, quarter, year`.
`limit` is 1 to 500 (100).

## metrics/

One YAML file per source; metric names are unique across files.

```yaml
# Over a saved query: one row per event or entity, aggregated by the runtime at each panel's grain.
source: shop_orders          # queries/shop_orders.sql
time: order_date             # what DateRange, sparklines and x=month use
dimensions:                  # the columns filters and breakdowns may use
  segment: {label: Segment}
  region: {label: Region}
metrics:
  net_revenue:
    label: Net revenue
    expr: sum(net_amount)    # a SQL aggregate over the query's columns
    format: usd              # usd, usd2, number, decimal, percent (a 0-1 share), text
    description: Revenue after discounts, in USD.
  average_order_value:
    label: Average order value
    expr: sum(net_amount) / nullif(count(DISTINCT order_id), 0)
    format: usd2
```

```yaml
# Over a semantic project: its metrics by name, read with SemanticProject.query(), never aggregated again.
semantic_project: shop
table: orders                # the dataset or constellation the metrics are fields of
time: ordered_at             # its date or timestamp field, what DateRange, sparklines and x=month use
dimensions:                  # fields of the table, or paths to a related dataset's
  status: {label: Status}
  customer.region: {label: Region}
metrics:
  revenue: {label: Revenue, format: usd}
```

`hops semantic catalog <project>` lists the tables with their fields and relationships.
A filter or a breakdown names a dimension as the file does: `<Dropdown name=region dimension=customer.region />`.
Never write a pre-aggregated query as a SQL source: an average of averages or a sum of distinct counts is wrong at every grain but one.

## queries/

One SELECT (or WITH ... SELECT) per `.sql` file, named by the file (an identifier).
Tables are named as Trino sees them in `connection.yaml`'s catalog and schema: a feature group is `<name>_<version>` (`pipeworks_order_lines_1`); another catalog or schema is written in full (`iceberg.myproject_featurestore.orders_1`).

## components/

A custom chart, declarative: a front matter naming one of the runtime's renderers and its data, and Markdown shown under the title.
No JavaScript.

```markdown
---
renderer: DivergingBar       # KPI, LineChart, BarChart, Waterfall, PivotTable or DivergingBar
title: Trade vs. everyone else, by region
metric: net_revenue
by: region
split:                       # DivergingBar only: the left side's values; the right side is every other value
  dimension: segment
  values: [Trade]
  label: Trade
  rest_label: Retail + Institutional
---
Net revenue of Trade accounts, left, against every other segment, right.
```

Each side of a DivergingBar is its own query, so a metric that does not add up (an average, a distinct count) is right on both.

## connection.yaml

```yaml
type: trino
catalog: delta               # the catalog of unqualified tables: delta, hudi or iceberg, by the feature groups' format
schema: ""                   # empty: <project>_featurestore
cache_seconds: 300           # how long a panel's rows are reused for the same filters
max_rows: 5000               # the most rows a panel reads
query_timeout_seconds: 120   # how long a panel's query may queue and run before it fails
```

## theme.yaml

The dashboard has the Hopsworks UI's look by default: its colors, font, buttons and fields (hopsworks-front's design tokens), light or dark.
An empty `theme.yaml` or `mode: auto` keeps it and follows the light or dark mode the user picked in Hopsworks, live.
Override only what a brand needs:

```yaml
mode: auto                   # auto (as Hopsworks), light or dark
font: "Inter, system-ui, sans-serif"
colors: {accent: "#1eb182"}  # any of background, panel, border, text, muted, accent, positive, negative, total, grid
series: ["#21b182", "#41b7dc", "#9b51e0", "#f2994a", "#186781", "#eb5757"]
```

Colors are `#rgb` or `#rrggbb`, and an override holds in both light and dark.
