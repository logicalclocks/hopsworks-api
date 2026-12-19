# Calculations and metrics

What a calculation can compute, from a plain sum to running totals and averages of per-customer totals.
Each block goes under a dataset of `knowledge:` YAML, as in the parent skill's `orders` example; expressions are Trino SQL plus MetricFlow's extensions (`AGG`, `PER`, `WITH FILL`, `PARTITION BY EXCLUDING`).

## Scalar and aggregate calculations

A calculation is a named expression over the dataset's columns, its other calculations and its relationships.
Without an aggregate it is a derived column, selected, grouped and filtered by its name; with one it is a metric, read with `AGG(<name>)`.

```yaml
calculations:
  - name: is_large_order                  # a derived column
    description: Orders of 20 EUR or more.
    expr: amount >= 20
  - name: order_size
    expr: CASE WHEN is_large_order THEN 'large' ELSE 'small' END
  - name: order_count                     # metrics
    expr: COUNT(*)
  - name: revenue
    expr: SUM(amount)
  - name: buyers
    expr: COUNT(DISTINCT customer_id)
  - name: large_order_count
    expr: COUNT(*) FILTER (WHERE is_large_order)
  - name: large_order_share               # a ratio of two metrics
    expr: CAST(AGG(large_order_count) AS DOUBLE) / NULLIF(AGG(order_count), 0)
  - name: avg_order_value
    expr: AGG(revenue) / AGG(order_count)
```

```sql
SELECT DATE_TRUNC('month', ordered_at) AS month, order_size, AGG(order_count), AGG(large_order_share)
FROM orders
GROUP BY 1, 2
ORDER BY 1
```

- A ratio is computed from its inputs at the query's grain, so it is right whatever the query groups by.
- Trino divides two integers as an integer: a ratio of counts needs `CAST(AGG(a) AS DOUBLE)`, or it is 0 below 1. `NULLIF(AGG(b), 0)` gives NULL where the denominator is 0, which is an error for integers.
- A metric built on metrics reads them with `AGG(...)`, and can be read in turn by another one.
- A query narrows any metric with `AGG(revenue) FILTER (WHERE status = 'returned')`, so one `revenue` serves every filter.
- Because a calculation is SQL, try it in a query before defining it: `SELECT AGG(order_count), COUNT(*) FILTER (WHERE amount > 100) AS large FROM orders`.

## Windows over metrics

A window function runs over `AGG` after the query groups.
`PARTITION BY EXCLUDING <column>` partitions by every column the query groups by except that one, so one calculation gives a running total overall, per country, or per anything else the query adds.

```yaml
calculations:
  - name: ordered_day
    expr: CAST(ordered_at AS DATE)
  - name: running_revenue
    description: Running total of revenue. Group by `ordered_day`.
    expr: >-
      SUM(AGG(revenue)) OVER (
        PARTITION BY EXCLUDING ordered_day
        ORDER BY ordered_day
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
  - name: revenue_growth
    description: Change in revenue from the previous day with orders. Group by `ordered_day`.
    expr: >-
      AGG(revenue) / LAG(AGG(revenue)) OVER (
        PARTITION BY EXCLUDING ordered_day
        ORDER BY ordered_day
      ) - 1
```

```sql
SELECT ordered_day, customer.country AS country, AGG(revenue), AGG(running_revenue)
FROM orders
GROUP BY 1, 2
ORDER BY 1
```

- A window ordered by a column compiles only in a query grouped by that column; the catalog lists it as the metric's `groupBy` (`group_by` in `list_metrics()`).
- An `EXCLUDING` column the query does not group by is ignored, unless the window orders by it.
- A window counts rows, not days: a day without orders has no row, so `LAG` reads the last day that had one. Fill the missing days with a calendar (below).

## Two-step aggregates: `PER`

`PER` aggregates twice: first the inner aggregate, grouped by the query's group-bys plus the `PER` columns, then the outer one over those results.

```yaml
calculations:
  - name: avg_revenue_per_customer
    description: Revenue summed per customer, then averaged.
    expr: AVG(AGG(revenue) PER (customer_id))
```

```sql
SELECT DATE_TRUNC('quarter', ordered_at) AS quarter,
       AGG(avg_revenue_per_customer),
       MAX(AGG(revenue) PER (customer_id)) AS top_customer_revenue
FROM orders
GROUP BY 1
```

A balance or a stock level adds up across accounts but not across days; take each period's last snapshot with `MAX_BY` over a `PER`:

```yaml
calculations:
  - name: closing_balance
    description: The balance on the last day of each period, summed across accounts.
    expr: MAX_BY(SUM(balance) PER (balance_date), balance_date)
```

- The outer aggregate reads only the `PER` columns and the inner result.
- `PER` takes a relationship too, such as `AVG(AGG(revenue) PER (order.customer))` on order lines.

## Days without rows: a calendar and `WITH FILL`

`WITH FILL` adds the values that have no rows, such as days without orders, taken from a related dataset.
Model a calendar once: a feature group with one row per day, `date_day` a date, and a dataset over it.

```yaml
knowledge:
  datasets:
    - name: calendar
      description: One row per calendar day.
      source: ref('calendar')
      primary_key: [date_day]
      calculations:
        - name: week
          expr: DATE_TRUNC('week', date_day)
        - name: month
          expr: DATE_TRUNC('month', date_day)
    - name: orders
      # ...
      relationships:
        - name: ordered_on
          target: calendar
          key: [{name: date_day, expr: CAST(ordered_at AS DATE)}]
          always_matches: true             # every order's day is in the calendar
      calculations:
        - name: avg_daily_revenue
          description: Average revenue per day, counting days without orders as 0.
          expr: AVG(COALESCE(AGG(revenue), 0) PER (ordered_on.date_day WITH FILL))
        - name: avg_weekly_revenue
          description: Average of trailing 7-day revenue, counting days without orders as 0.
          expr: >-
            AVG(
              SUM(COALESCE(AGG(revenue), 0)) OVER (
                PARTITION BY EXCLUDING ordered_on.date_day
                ORDER BY ordered_on.date_day
                ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
              )
              PER (ordered_on.date_day WITH FILL)
            )
        - name: revenue_last_year
          description: Revenue twelve months earlier. Group by `ordered_on.month`.
          expr: >-
            SUM(LAG(AGG(revenue), 12) OVER (
                  PARTITION BY EXCLUDING ordered_on.month
                  ORDER BY ordered_on.month)
                PER (ordered_on.month WITH FILL))
```

A query fills its own rows by putting `WITH FILL` on an `ORDER BY` key it groups by:

```sql
SELECT ordered_on.date_day, AGG(revenue)
FROM orders
WHERE ordered_on.date_day BETWEEN DATE '2026-09-01' AND DATE '2026-09-30'
GROUP BY 1
ORDER BY ordered_on.date_day WITH FILL
```

- Without `FROM`, the filled key is a field read through a relationship, and its values are that field's values in the related dataset; `WITH FILL FROM (SELECT day FROM calendar WHERE is_weekday)` takes them from a query instead.
- Values are filled between the first and last ones that have rows.
- Filled rows hold NULL; `COALESCE` gives them a value.

## Metrics across datasets

A metric over datasets that share no relationship, such as orders and web sessions by customer and month, is a metric of a constellation: [relationships.md](relationships.md).

## Which form

| Need | Write |
| --- | --- |
| A total, a count, a distinct count | `SUM(x)`, `COUNT(*)`, `COUNT(DISTINCT x)` |
| A filtered total | `SUM(x) FILTER (WHERE ...)`, or `AGG(m) FILTER (WHERE ...)` in the query |
| A ratio or difference of metrics | `AGG(a) / AGG(b)`, with `CAST(AGG(a) AS DOUBLE)` for counts, `AGG(a) - AGG(b)` |
| A running total, a growth rate, a moving window | `SUM(AGG(m)) OVER (PARTITION BY EXCLUDING t ORDER BY t ...)`, `LAG(AGG(m)) OVER (...)` |
| An average of per-entity totals | `AVG(AGG(m) PER (key))` |
| A snapshot that does not add up over time | `MAX_BY(SUM(x) PER (d), d)` |
| Periods without rows counted | `PER (rel.day WITH FILL)` with a calendar dataset, or `ORDER BY ... WITH FILL` |
| Metrics of datasets with no relationship between them | A constellation |
