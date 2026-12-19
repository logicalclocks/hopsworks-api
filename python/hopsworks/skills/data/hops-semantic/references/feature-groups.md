# Datasets and their feature groups

`source: ref('x')` resolves to a feature group: the one `meta.hopsworks.feature_group` names, else `x`; at `meta.hopsworks.version`, else its latest version; in the feature store `meta.hopsworks.feature_store` names, else the project's own.

```yaml
knowledge:
  datasets:
    - name: orders
      source: ref('orders')                          # feature group orders, latest version
    - name: customers
      source: ref('customers')
      meta: {hopsworks: {feature_group: customer_profile, version: 2}}   # another name than the dataset's
    - name: regions
      source: ref('regions')
      meta: {hopsworks: {feature_store: geo_featurestore}}   # shared from the project geo
```

- Pin `version` so a new version of the feature group does not silently change the numbers; `hops semantic init` pins it.
- A feature group in another project's feature store, shared with this one, needs `feature_store: <project>_featurestore`.
- A dataset whose `ref()` names no feature group the project can read is a `RELATION` error at its file and line, and so is a dataset that no file gives a source.
- Any other source, a table `location` or a `sql` source, is `UNSUPPORTED_SOURCE`.
- A file may declare a dataset without `source` to add calculations and relationships to one whose source another file declares.

## Which feature groups resolve

- Cached and stream feature groups of the project, or shared with it, resolve through their offline table.
- An external feature group over a table of a data source resolves through a catalog Trino has loaded from that data source: one of the project's own (`sc.create_trino_catalog()` on the data source, by a Data Owner, then a Trino restart), or one another project shares with this one while the share is active.
  A private catalog never resolves, and a data source whose members provide their own credentials (`credentials_mode="PROVIDED"`) yields only private catalogs, so its external feature groups do not resolve.
- An external feature group over a SQL query or a path, a spine group, and any other table do not resolve.
- A feature of an external feature group whose `column_name` differs from its name, such as `Feature("order_amount", type="double", column_name="amount")`, is a column named after the feature: an expression names `order_amount`.

## Columns

- A dataset's columns are the features of its feature group that the project may read, with their types; a share narrowed to some features gives only those.
- Every expression is checked against them at compile time: a name that is neither a feature nor a calculation or relationship of the dataset is an `EXPR` error.
- A feature whose type the compiler cannot read is a column without a type, and a calculation over it needs a declared `datatype`.
- A feature named like an SQL keyword is quoted in an expression: `expr: '"from"'`.

## Keys and time

- Declare `primary_key` as the feature group's primary key.
  A relationship that binds all of it is many-to-one, and MetricFlow trusts it to identify a row; nothing checks that it matches the feature group.
- The feature group's event time is an ordinary column: group by `DATE_TRUNC('month', ordered_at)`, or define a calculation such as `ordered_day: CAST(ordered_at AS DATE)` for a grain every query reads the same way.
- A feature group without a date of its own, such as order lines, reads its parent's across a relationship: `DATE_TRUNC('month', order.ordered_at)`.
- A feature group without any date, such as products, answers totals and breakdowns; no query needs a time.
