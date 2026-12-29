# Semantic layer tags

Semantic projects, metrics and saved queries carry schematised tags, as feature groups and jobs do; an administrator defines the tag schemas, and Hopsworks Enterprise is needed.

```bash
hops semantic tag set sales ownership '{"owner": "finance", "certified": true}'
hops semantic tag list sales
hops semantic tag get sales ownership
hops semantic tag delete sales ownership
hops search --type metric --tag ownership:owner=finance        # tag filters work on metrics and semantic projects
hops semantic metrics sales --tag ownership                    # the metrics whose definitions set it
```

```python
sales.add_tag("ownership", {"owner": "finance"})
sales.get_tags()                                   # {"ownership": {"owner": "finance"}}
sl.create_project("sales", "Resources/semantic/sales", tags={"ownership": {"owner": "finance"}})
sales.list_metrics(tags=["ownership"])             # each metric's "tags": schema name to value
```

A metric's tags live in its definition, under `meta.hopsworks.tags`, tag schema name to value, so they change with the YAML and its git history:

```yaml
knowledge:
  datasets:
    - name: orders
      # ...
      calculations:
        - name: revenue
          expr: SUM(amount)
          meta:
            hopsworks:
              tags:
                ownership: {"owner": "finance", "certified": true}
                domain: "sales"
  constellations:
    - name: engagement
      # ...
      metrics:
        - name: orders_per_session
          expr: CAST(AGG(order_count) AS DOUBLE) / NULLIF(AGG(session_count), 0)
          meta: {hopsworks: {tags: {domain: "marketing"}}}
```

A saved query's tags go in its header:

```sql
{{ config(metricflow=true, meta={'hopsworks': {'tags': {'ownership': {'owner': 'finance', 'certified': true}}}}) }}
SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1
```

- A compile checks every metric's tags against the tag schemas; an unknown schema (`METRIC_TAG_UNKNOWN_SCHEMA`), a value that does not match it (`METRIC_TAG_INVALID_VALUE`) or a missing mandatory metric tag (`METRIC_TAG_MANDATORY_MISSING`) is an error at the metric's file, so the build is `INVALID` and the last valid build keeps serving.
  Saved queries are checked the same way, with `SAVED_QUERY_TAG_*` rules.
- Mandatory tags for semantic projects are checked on create: pass them with `--tag` or `tags=`.
- In the definitions, tags are read on metrics (aggregate calculations and constellation metrics) and saved queries; datasets, relationships and entities do not take them.
