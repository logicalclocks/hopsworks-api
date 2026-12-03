# Semantic models and their feature groups

`model: ref('x')` resolves to a feature group, in this order: `config.meta.hopsworks.feature_group` and `version` on the semantic model, then the feature group named `x` at its latest version.

Use the `meta` override whenever the dbt model and the feature group have different names, or to pin a version so a new FG version does not silently change the metric.
A feature group in another project's feature store, shared with this one, also needs `feature_store: <project>_featurestore` in that `meta`.
In MetricFlow's native format, `node_relation` names the FG table as `<project>_featurestore.<fg>_<version>`.
Cached and stream feature groups of the project, or shared with it, resolve through their offline table.
An external feature group over a table of a data source resolves through a catalog Trino has loaded from that data source: one of the project's own (`sc.create_trino_catalog()` on the data source, by a Data Owner, then a Trino restart), or one another project shares with this one while the share is active.
A private catalog never resolves, and a data source whose members provide their own credentials (`credentials_mode="PROVIDED"`) yields only private catalogs, so its external feature groups do not resolve.
An external feature group over a SQL query or a path, a spine group, and any other table do not resolve; `hops semantic init --from-fg` refuses the first two before it creates anything.
A feature of an external feature group whose `column_name` differs from its name, such as `Feature("order_amount", type="double", column_name="amount")`, is read from that column, matched in lower case as Trino names columns; an `expr` names the feature, and a share narrowed to columns grants it by its column.
Two external feature groups may mount one table: each model is checked against its own feature group's features, and a column the definitions over both read must have one type in both, else `RELATION` on both models.
A `node_relation` alone over a table that more than one feature group mounts is `RELATION`, listing them; name the feature group with `config.meta.hopsworks.feature_group` or `ref`.
Every `expr` is checked against the feature group's columns at compile time.
The compiler links the FG `event_time` to the model's time dimension on that column, adding one at `day` grain named after the column when none is declared, and a measure with no `agg_time_dimension`, its own or in `defaults`, aggregates over it.
Declare the time dimension for a finer grain, and set `agg_time_dimension` only to aggregate over another time.
An `EVENT_TIME` warning means the link clashed with another element's name or the column is not a date or timestamp; each measure then needs an `agg_time_dimension`, else `AGG_TIME_DIMENSION`: declare a time dimension on the column under another name for a clash, or one whose `expr` converts it to a date or timestamp for another type.

## A feature group without a time of its own

A model whose FG has no `event_time` and that declares no time dimension has measures without a time.
Two cases, both valid:

- **The date is the parent's** (order lines and orders, invoice lines and invoices).
  Name it through the entity that joins the two, on the measure or in `defaults`: `agg_time_dimension: order__order_date`.
  The entity must be one of the model's own and `primary` or `unique` in exactly one other model, which has that time dimension: one join, never two (`order__customer__signup_date` is refused), never into a model with a validity window, and never on a measure with a `non_additive_dimension`.
  `metric_time`, time ranges, cumulative metrics, offsets and `join_to_timespine` then read the parent's date; the parent is joined only when the query asks for time.
  A row whose parent is missing has a NULL `metric_time`: it is grouped under NULL and dropped by a time range.
- **There is no date** (products, cities).
  Leave `agg_time_dimension` out.
  The metrics answer totals, group-bys and filters, list no `queryable_granularities` and no `metric_time` among their group-bys, and refuse `metric_time`, a filter on it and a time range with a message that names the metric; a ratio or derived metric that reads one such measure has no time either.
  A cumulative or conversion metric, `join_to_timespine`, an offset input and a metric `time_granularity` over such a measure are `AGG_TIME_DIMENSION` errors.

A model that has time dimensions but no default still needs each measure to name one: `AGG_TIME_DIMENSION`.
dbt and MetricFlow accept neither case, so a project that uses them validates only in Hopsworks.

```yaml
semantic_models:
  - name: order_lines
    model: ref('order_lines')
    defaults:
      agg_time_dimension: order__order_date   # the order's date, through the order entity
    entities:
      - {name: order_line, type: primary, expr: line_id}
      - {name: order, type: foreign, expr: order_id}
    measures:
      - {name: revenue, agg: sum, expr: quantity * unit_price}
  - name: products                            # no time dimension: its measures have no time
    model: ref('products')
    entities:
      - {name: product, type: primary, expr: product_id}
    measures:
      - {name: product_count, agg: count, expr: product_id}
```

Nothing checks that a primary entity is the FG primary key, so match it yourself: joins trust a primary entity to be unique.
