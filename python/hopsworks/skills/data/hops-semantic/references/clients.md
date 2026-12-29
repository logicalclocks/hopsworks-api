# Clients: Arrow Flight SQL, REST and apps

Every client sends MetricFlow SQL, the same statements as `SemanticProject.query`, and every query runs on Trino as the member the credential belongs to.

## Arrow Flight SQL

The Arrow Flight SQL JDBC and ADBC drivers, DBeaver, DataGrip and Superset reach a semantic project with the Hopsworks host and an API key with the `FEATURESTORE` and `TRINO` scopes:

```bash
hops semantic connect sales                  # catalog, schema, Flight host and port, JDBC URL, ADBC URI, REST URL, CA path
hops semantic connect sales --ca-path ca.pem # write the cluster's CA there, for a client that must trust it
```

```python
info = sales.connection_info()   # semantic_project_id, catalog, schema, rest_url, flight_host, flight_port, jdbc_url, adbc_uri, ca_path
```

```sql
SELECT customer.country AS country, AGG(revenue) AS revenue
FROM orders
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10
```

- The catalog is `semantic_layer`, and each semantic project is a schema of it, `schema` in the connection info; a statement names its tables as `<table>` or `<schema>.<table>`, and reads one schema.
  A client that sends the semantic project's id as the `environmentid` header resolves unqualified table names to it.
- A table is a dataset, an entity, a constellation or a saved query, of type `VIEW`; its columns are its fields, except relationships and roles that point to another table, each with the field metadata `semantic.kind`.
  Fields across a relationship are still read as `customer.country` in a statement.
- `SUM`, `AVG`, `MIN`, `MAX`, `COUNT` and `ANY_VALUE` around a metric column all mean the metric itself, as `AGG(<metric>)`, for tools that write their own aggregates: `AVG(revenue)` is revenue, not an average of it. Never tell a user it is an average.
- Saved queries are read-only tables with their output columns.
- Result types are the types Trino reports for the compiled statement.
- Queries are recorded in the history with surface `FLIGHT`.

## REST

`rest_url` is the gateway's REST address of the semantic project; it takes `Authorization: ApiKey <key>`:

```bash
curl -s -H "Authorization: ApiKey $HOPSWORKS_API_KEY" -H "Content-Type: application/json" \
  -d '{"sql": "SELECT status, AGG(revenue) AS revenue FROM orders GROUP BY 1"}' "$REST_URL/query"
curl -s -H "Authorization: ApiKey $HOPSWORKS_API_KEY" -H "Accept: text/csv" \
  -H "Content-Type: application/json" -d '{"savedQuery": "revenue_by_country"}' "$REST_URL/query"
```

| Route | Request | Answer |
|---|---|---|
| `GET catalog` | `?table=<name>` optional | The tables and their fields, as `SemanticProject.catalog` |
| `GET saved-queries` | | The saved queries, with their SQL, columns and export |
| `GET search` | `q`, `limit` (1 to 100), `offset`, `type` (repeat) | `{results, total, next_offset}` |
| `GET objects` | `id` (repeat, 1 to 100) | `{objects: {<id>: {...} or null}}` |
| `POST sql` | `{sql}` or `{savedQuery}` | `{sql, columns, featureGroupIds}`: the compiled statement |
| `POST query` | `{sql}` or `{savedQuery}`, `cache` (default true), `maxRows` (optional, 1 or more: the most rows answered, below the gateway's own cap) | JSON `{columns, rows, rowCount, truncated, sql}`; Arrow IPC with `Accept: application/vnd.apache.arrow.stream`; CSV with `Accept: text/csv` |

JSON answers carry `buildId` and `stale`; a query answer's headers say `X-Semantic-Cache`, `X-Semantic-Truncated`, `X-Semantic-Build` and `X-Semantic-Stale`.

## Apps that query as the member

An app normally queries as the member who started it, so every visitor sees what that member can read.
An app created with `semantic_access=True` queries as the member who sends each request instead; only a Data owner of the project can turn it on:

```python
apps = project.get_app_api()
app = apps.create_app("sales-board", app_path="Resources/apps/board.py", app_kind="FLASK", semantic_access=True)
app.run()
```

The CLI has the same option: `hops app create sales-board --app-kind FLASK --path Resources/apps/board.py --semantic-access --start`.

```python
# Resources/apps/board.py
import hopsworks
from flask import Flask, abort, request

sales = hopsworks.login().get_semantic_layer_api().get_project("sales")
server = Flask(__name__)


@server.get("/revenue")
def revenue():
    token = request.headers.get("X-Hopsworks-User-Token")
    if not token:
        abort(403)                         # a public-link visitor: no member to query as
    return sales.for_member(token).query(
        "SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1",
        dataframe_type="python",
    )
```

- The Hopsworks proxy adds `X-Hopsworks-User-Token` to every member's request and drops a value a client sent under that name; a public-link visitor's request carries none.
- The token is the member's, valid for 5 minutes and only for the semantic layer of the app's project: read it on every request, never keep it.
- `for_member(token)` returns the semantic project bound to the member: its `catalog`, `list_metrics`, `list_saved_queries`, `search`, `get_objects`, `sql`, `query` and `execute` are sent with the token instead of the app's own login, and it raises `ValueError` for an empty token.
- The same calls on the project itself take the token as `as_member`; `as_member=None` sends the call as the app's own login, so an app that serves several members binds each request with `for_member`.
- A refused token raises with status 401, and is never retried with the app's own login.
- Compiling, exports, files and tags take no member token: the app does those with its own login.
