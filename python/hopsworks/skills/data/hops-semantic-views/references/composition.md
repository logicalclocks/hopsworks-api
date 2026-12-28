# Composition in a semantic view

A view composes at three levels: tables connect through relationships, constellations and entities; calculations build on metrics with `AGG()`; and queries combine metrics, relationship paths and saved queries.
The examples build on the `orders` dataset and its `revenue`, `order_count` and `avg_order_value` metrics in [hops-semantic](../../hops-semantic/SKILL.md): `customers` gains relationships, and `regions` and `sessions` are new.
The full syntax of each construct: [relationships.md](../../hops-semantic/references/relationships.md) and [calculations.md](../../hops-semantic/references/calculations.md).

## Table composition

```yaml
knowledge:
  datasets:
    - name: customers
      source: ref('customers')
      primary_key: [customer_id]
      relationships:
        - name: region                    # many-to-one
          target: regions
          key: [{name: region_id, expr: region_id}]
        - name: sessions                  # one-to-many: a customer's sessions
          target: sessions
          key: [{name: customer_id, expr: customer_id}]
    - name: regions
      source: ref('regions')
      primary_key: [region_id]
    - name: sessions
      source: ref('web_sessions')
      primary_key: [session_id]
      relationships:
        - name: customer
          target: customers
          key: [{name: customer_id, expr: customer_id}]
      calculations:
        - name: session_count
          expr: COUNT(*)
```

- **Joins are automatic.** `SELECT customer.country, AGG(revenue) FROM orders GROUP BY 1` joins `orders` to `customers` through the `customer` relationship; nobody writes the join.
- **Paths chain.** `customer.region.manager` reaches `regions` from `orders` through `customers`, to any depth; the path spells the route.
- **No double counting.** A many-to-one field is read anywhere; a one-to-many one only inside `AGG`, as `AGG(sessions.session_count)` from `customers`, which MetricFlow computes per customer before it combines them.
- **Constellations for datasets that do not reach each other.** `orders` and `sessions` both point at `customers`, but neither reaches the other; a constellation compares them on shared roles (below).
- **Entities for one object spread over several datasets.** An entity's attributes come from each source, and another team can add a source or attributes in a file of its own.
- **One graph per view.** A semantic project reads only the files under its root path: it cannot import another project's datasets or build on another view.
  To share a table between views, declare a dataset over its feature group in each.
- **Shared datasets keep views small.** One `customers` dataset reached through each fact's `customer` relationship serves every fact; a copy of `country` on each fact adds a column per fact to the catalog.

## Calculation composition

| Form | Composes | Reads |
| --- | --- | --- |
| Aggregate calculation | one aggregate over a dataset's rows | columns, scalar calculations, fields across relationships |
| Ratio or difference | metrics of the same table | `AGG(<metric>)` |
| Window | a metric at the query's grain, over neighbouring groups | `AGG()` inside `OVER (PARTITION BY EXCLUDING ...)` |
| Two-step aggregate | a metric per key, aggregated again | `AGG() PER (<key>)` |
| Constellation metric | metrics of several datasets, on shared roles | `AGG(<fact>.<calculation>)`, `AGG(<metric>)` |

```yaml
knowledge:
  constellations:
    - name: engagement
      roles:
        - {name: datetime, datatype: TIMESTAMP}
        - {name: customer, datatype: REF(customers)}
      facts:
        - dataset: orders
          roles:
            - {name: datetime, expr: ordered_at}
            - {name: customer, expr: customer}
        - dataset: sessions
          roles:
            - {name: datetime, expr: started_at}
            - {name: customer, expr: customer}
      metrics:
        - name: order_count
          expr: AGG(orders.order_count)
        - name: revenue
          expr: AGG(orders.revenue)
        - name: session_count
          expr: AGG(sessions.session_count)
        - name: orders_per_session        # a ratio across datasets
          expr: CAST(AGG(order_count) AS DOUBLE) / NULLIF(AGG(session_count), 0)
        - name: revenue_per_session       # built on a metric of the constellation
          expr: AGG(revenue) / NULLIF(AGG(session_count), 0)
```

- **Each fact is aggregated on its own and joined on the roles the query groups by**, so facts combine without a join in the YAML, and a group with rows for one fact only still appears, with NULL for the other's metrics.
  A query of `orders_per_session` by `customer.country` needs `customer` to be a role both facts provide.
- **Metrics nest.** A metric reads any metric of its table with `AGG()`, derived ones included.
- **Divide sums, never average ratios.** A trailing average order value divides a trailing sum of revenue by a trailing sum of orders, each `SUM(AGG(...)) OVER (...)`; a window over the daily ratio weighs a quiet day like a busy one.
- **Windows need their grain.** A window ordered by a column compiles only in a query grouped by that column; the description says which.
- **One definition, many slices.** Prefer `revenue` grouped or filtered by `customer.country` over `revenue_se` and `revenue_no`: the view stays small and the slices stay consistent.

## Query composition

```bash
# several metrics of one table, at the statement's grain
hops semantic query sales "SELECT customer.country AS country, AGG(revenue), AGG(order_count), AGG(avg_order_value) FROM orders GROUP BY 1"

# metrics of two datasets side by side, through the constellation
hops semantic query sales "SELECT DATE_TRUNC('month', datetime) AS month, AGG(order_count), AGG(session_count), AGG(orders_per_session) FROM engagement GROUP BY 1 ORDER BY 1"

# a filter on another metric's value per customer
hops semantic query sales "SELECT customer_id, country, AGG(sessions.session_count) AS sessions FROM customers GROUP BY 1, 2 HAVING AGG(sessions.session_count) >= 10"

# a saved query, refined at query time
hops semantic query sales "SELECT * FROM revenue_by_country WHERE country IN ('SE', 'NO')"
```

- **Saved queries name a composition once.** A statement reads one as a table and filters, sorts or regroups its columns; a saved query cannot read another saved query.
- **A saved query's columns are plain columns.** `AGG` reads only the metrics of the table a statement selects from directly, so regrouping a saved query aggregates its columns: summing an additive column such as revenue is right, summing a ratio or a distinct count is not.
- Agents run a saved query with `run_saved_query`, and Superset shows each as its own table in the semantic project's schema.

## Reusing results as input

To build on a query's result, materialize it and model it again:

1. Export a saved query into a feature group with `meta.hopsworks.export` ([exports.md](../../hops-semantic/references/exports.md)), or put the SQL `hops semantic sql` prints into a dbt model that writes a feature group ([hops-dbt](../../hops-dbt/SKILL.md)).
2. Declare a dataset over that feature group, `source: ref('revenue_daily')`, in the same view or another one.

An export follows the definitions on every run; SQL copied into a dbt model does not, so regenerate it when the definitions change, and prefer a calculation whenever it can express the same thing.
