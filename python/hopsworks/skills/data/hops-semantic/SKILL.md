---
name: hops-semantic
description: Use whenever metrics, a semantic layer or MetricFlow are involved on Hopsworks. Scaffold a semantic project from feature groups (`hops semantic init`, in HopsFS or a new GitHub repository), write `knowledge:` YAML (datasets over feature groups, calculations, relationships, constellations, entities) and saved queries as `.sql` files, compile, validate and test them, tag semantic projects and metrics, read the catalog and search the definitions, query with MetricFlow SQL (`AGG(<metric>)`, `<relationship>.<field>`), export saved queries into feature groups, read the query history, connect Arrow Flight SQL clients and apps that query as the requesting member, edit the definitions in the UI editor, and build Superset dashboards of metrics, from the CLI, the SDK or the MCP agent tools. Auto-invoke when the user wants to define a metric once and query it by any column and time grain, or asks for `hops semantic` or `project.get_semantic_layer_api()`. Input feature groups; output a compiled semantic project and query results.
---

# Semantic Layer on Hopsworks

Define metrics once in YAML over feature groups, and query them with MetricFlow SQL without writing joins.
Hopsworks compiles the definitions with MetricFlow into a build, and a gateway compiles each statement into Trino SQL that runs as the caller.

## Contract
- **Input:** a directory in the project (HopsFS or a Hopsworks git repository) with `knowledge:` YAML whose datasets read feature groups, and saved queries as `.sql` files.
- **Output:** a semantic project with a valid build; compiled SQL (`hops semantic sql`) and rows (`hops semantic query`, `SemanticProject.query`).
- **Pre-condition:** the feature groups exist offline with data; an API key used for queries has the `FEATURESTORE` and `TRINO` scopes.

## Smoke-test (cheap pre/post-flight)
```bash
hops semantic list                                   # semantic projects, current and newest build
hops semantic init <name> --from-fg <fg>             # a new project: one dataset per feature group
hops semantic compile <name> --wait                  # status plus every error and warning, with file:line; exit 1 unless VALID
hops semantic metrics <name>                         # what the current build serves, as <table>.<field>
hops semantic sql <name> "SELECT AGG(row_count) FROM <fg>"   # SQL only, nothing runs
```

## Where the definitions go

A compile reads three kinds of file under the root path:
- `.yml` / `.yaml` files with a top-level `knowledge:` key, holding `datasets`, `entities`, `constellations` and `pages`;
- `.sql` files whose first statement is a `{{ config(metricflow=true, ...) }}` header: the saved queries;
- the `.md` files a `pages:` entry names.

Every other file is ignored, so the definitions can share a repository with other code, and no `dbt_project.yml` is needed.
Beside a dbt project, give them a directory of their own, such as `semantic/`, as the root path: dbt builds every `.sql` file in its `models/` as a model, a saved query included.
The convention is `models/<name>.yml` for definitions and `models/saved/<name>.sql` for saved queries.
Factory analytics layers keep their definitions in the layer's directory, and the layer's build registers them as the semantic project `<slug>_silver` for a silver layer or `<slug>_<mart>` for a gold data mart (hyphens become underscores) and tests it; see [hops-analytics](../hops-analytics/SKILL.md).

## Start a project

`hops semantic init` writes `models/<name>.yml` with one dataset per feature group, registers it and compiles it:

```bash
hops semantic init sales --from-fg orders --from-fg customers:2    # Resources/semantic/sales in HopsFS
hops semantic init sales --from-fg orders --repo new               # a new private GitHub repository, cloned through Hopsworks git
hops semantic init sales --repo https://github.com/acme/metrics.git   # an existing repository, cloned and registered as it is
```

- Each dataset has a `row_count` calculation and a commented-out `SUM(<feature>)` per numeric feature: uncomment the ones to serve, give them labels and descriptions, add relationships, then `hops semantic compile <name> --wait`.
- What init writes and the flags it takes: [references/init.md](references/init.md).

## Datasets are feature groups

A dataset's `source: ref('x')` is the feature group `x` of the project's feature store, at its latest version unless `meta.hopsworks.version` pins one.
Its columns and their types are the feature group's features; the YAML adds the primary key, calculations and relationships.
Any other source is a compile error at that file and line.
Pinning, shared feature stores, the feature group types that resolve, and time columns: [references/feature-groups.md](references/feature-groups.md).

```yaml
knowledge:
  datasets:
    - name: orders
      label: Orders
      description: One row per order.
      source: ref('orders')                     # feature group `orders`
      meta: {hopsworks: {version: 1}}           # pinned, so a new version does not change the numbers
      primary_key: [order_id]
      relationships:
        - name: customer                        # read as customer.<field>, here many-to-one
          target: customers
          key: [{name: customer_id, expr: customer_id}]
      calculations:
        - name: revenue                         # an aggregate calculation: a metric
          label: Revenue
          description: What customers were charged, in EUR.
          expr: SUM(amount)
          meta: {hopsworks: {tags: {ownership: {owner: finance}}}}
        - name: order_count
          expr: COUNT(*)
        - name: paid_revenue
          expr: SUM(amount) FILTER (WHERE status = 'paid')
        - name: avg_order_value                 # a ratio of two metrics
          expr: AGG(revenue) / AGG(order_count)
        - name: is_large                        # a scalar calculation: a derived column
          expr: amount > 20

    - name: customers
      source: ref('customers')
      meta: {hopsworks: {version: 2}}
      primary_key: [customer_id]
```

Rules that keep a compile valid:
- **Names** of datasets, entities, constellations, saved queries and their fields match `[a-z][a-z0-9_]*`, at most 100 characters; table names are unique across datasets, entities, constellations and saved queries ([references/naming.md](references/naming.md)).
- **A metric** is an aggregate calculation of a dataset (`SUM(amount)`, `COUNT(*)`, `AGG(revenue) / AGG(order_count)`) or a `metrics:` entry of a constellation; a calculation without an aggregate is a derived column.
- **Relationships** name the target's key: one that binds the target's whole primary key is many-to-one, any other one-to-many, and a query reads across either without a join.
  Constellations put metrics of datasets that share no relationship side by side, and entities compose one business object from several datasets: [references/relationships.md](references/relationships.md).
- **Ratios, filters, windows and two-step aggregates** are SQL in a calculation: `AGG(a) / AGG(b)` (with `CAST(AGG(a) AS DOUBLE)` for two counts, since Trino divides integers as integers), `COUNT(*) FILTER (WHERE ...)`, `SUM(AGG(revenue)) OVER (PARTITION BY EXCLUDING day ORDER BY day)`, `AVG(AGG(revenue) PER (customer_id))`: [references/calculations.md](references/calculations.md).
- **Time** is a column: group by `DATE_TRUNC('month', ordered_at)` or a calculation such as `CAST(ordered_at AS DATE)`; a table without a date of its own reads its parent's across a relationship (`order.ordered_at`).
- **Refused by a build:** `permissions`, `policy`, `policies`, `indexes`, dataset `parameters`, any source that is not `ref()`, YAML anchors, and dbt's `semantic_models:`, `metrics:` or `saved_queries:` at the top level of a file.

## Saved queries

A saved query is a named MetricFlow SQL query in its own `.sql` file, named by the file: `models/saved/revenue_by_country.sql` is `revenue_by_country`.

```sql
{{ config(
    metricflow=true,
    label='Revenue by country',
    description='Revenue of each country.',
    meta={'hopsworks': {'tags': {'ownership': {'owner': 'finance'}}}},
) }}
SELECT customer.country AS country, AGG(revenue) AS revenue
FROM orders
GROUP BY 1
```

- The header is read as literals and never rendered; a `.sql` file without `metricflow=true` in it is not a saved query.
- Its output column names are unique, and it cannot read another saved query.
- It is a table: a statement reads it as `SELECT * FROM revenue_by_country WHERE country = 'SE'`, and Superset and Flight SQL clients see it in the semantic project's schema.
- `meta.hopsworks.export` writes its rows into a feature group (Exports below).

## Compile and deploy

```bash
hops semantic create sales --path Resources/semantic/sales       # register; the first compile starts in the background
hops semantic create sales --path Resources/semantic/sales --tag ownership='{"owner": "finance"}'   # with the mandatory tags
hops semantic compile sales --wait                               # see errors and warnings now; exit 1 on an INVALID or FAILED build
hops semantic test sales                                         # CI: compile, then run every metric once on Trino and compile every saved query; exit 1 on any failure
hops semantic test sales --metric orders.revenue --no-compile    # one metric, on the build that answers queries now
hops semantic builds sales                                       # * marks the build answering queries
hops semantic build sales 13                                     # one build's errors and warnings at file:line
hops semantic show sales                                         # settings, the build queries use, and whether it is stale
hops semantic update sales --path Resources/semantic/sales_prod  # another root path compiles again
```

- **When builds happen.** A clone, pull, checkout or reset through Hopsworks git (UI or REST) recompiles automatically.
  Edits made in Jupyter, a terminal or the file browser are noticed by a staleness check that later queries run, at most every 30 seconds, and compile in the background; run `hops semantic compile` to see the result at once.
- **What a compile checks.** Every dataset's feature group resolves, every relationship target, fact and entity source exists, and every calculation, relationship key, attribute, role, metric and saved query compiles and reads only features its feature group has.
- **Invalid builds never serve.** Queries keep the last valid build and log that the answer is stale. Fix the issues listed by `compile --wait` and compile again.
- **Deployment modes.** `FOLLOW` (default) serves every new valid build, for a developer's own clone. `PINNED` (`--mode PINNED`) serves one build until `hops semantic promote <name> <build id>`, for a production project; `hops semantic test` exits 1 there until the build is promoted.
- `--path` is relative to the project root; `/hopsfs/...` paths from a terminal and absolute `/Projects/<project>/...` paths also work.
- **Edit from code.** `sales.validate({"models/draft.yml": text})` checks unsaved files laid over the stored ones as a compile would, storing nothing; `list_files()`, `read_file(path)`, `save_file(path, text, etag=...)` and `delete_file(path, etag)` change the stored `.yml`, `.yaml`, `.sql` and `.md` files, a save creating only when the file is absent (no `etag`) or replacing only the version read (its `etag`), and raising with status 412 otherwise; then `compile()`. Keep an unconfirmed draft out of the root path, since the staleness check compiles whatever is stored there.
- **UI editor.** **Edit definitions** on the semantic project's page edits the YAML, the saved queries and the pages in the browser and validates the unsaved buffers as a compile would; Save does not compile. A save is refused (412) when the file changed since it was opened, so an agent editing the same files never silently loses a human's edit, or the other way round. The editor is read only for a git-backed project (edit in git and pull), and for members who cannot write the root path or are not Data Owner or Data Scientist.

## Discover

```bash
hops search revenue --type metric                    # metrics in every semantic project; DETAIL names the semantic project
hops search sales --type semantic_project            # semantic projects, with their root path
hops search revenue --type saved_query               # saved queries; DETAIL names the semantic project
hops semantic metrics sales                          # TABLE, METRIC (<table>.<field>), LABEL, DATATYPE, TAGS
hops semantic metrics sales --tag certified          # only metrics whose definitions set every --tag
hops semantic catalog sales --table orders           # every field a query can name, with its kind, datatype and target
hops semantic search sales "revenue" --type Metric   # the definitions that match, best first
hops semantic objects sales metric:orders:revenue    # the definitions behind ids, as JSON
hops semantic saved-queries sales                    # NAME, LABEL, COLUMNS, export target
```

```python
sales = project.get_semantic_layer_api().get_project("sales")
[m["name"] for m in sales.list_metrics()]                     # ["orders.revenue", "orders.order_count", ...]
sales.list_metrics(tags=["certified"])                        # only metrics whose definitions set every tag
orders = sales.catalog(table="orders")["tables"][0]
[(f["name"], f["kind"], f.get("datatype"), f.get("target")) for f in orders["fields"]]
found = sales.search("revenue", types=["Metric", "Calculation"])
sales.get_objects([hit["id"] for hit in found["results"]])
[q["name"] for q in sales.list_saved_queries()]
```

A field's `kind` says how a statement reads it: a `column`, `calculation`, `attribute`, `key` or `role` by its name, a `metric` with `AGG(<name>)`, and a `relationship` (or a role with a `target`) as `<name>.<field of the target>`.

## Query

A query is one MetricFlow SQL statement: SQL over the semantic project's datasets, entities, constellations and saved queries.

```bash
hops semantic sql sales "SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
hops semantic query sales "SELECT DATE_TRUNC('month', ordered_at) AS month, AGG(revenue) AS revenue, AGG(avg_order_value) AS aov FROM orders WHERE status <> 'cancelled' GROUP BY 1 ORDER BY 1"
hops semantic query sales --saved-query revenue_by_country
hops semantic query sales "SELECT * FROM revenue_by_country WHERE country IN ('SE', 'NO')" --no-cache
```

```python
df = sales.query(
    "SELECT DATE_TRUNC('month', ordered_at) AS month, customer.country AS country, AGG(revenue) AS revenue "
    "FROM orders WHERE status = 'paid' GROUP BY 1, 2 HAVING AGG(revenue) > 1000 ORDER BY 1",
    dataframe_type="pandas",                                  # or polars, pyarrow, python
)
df = sales.query(saved_query="revenue_by_country")
df = sales.query(saved_query="revenue_by_country", max_rows=500)   # at most 500 rows come back
sql = sales.sql("SELECT AGG(revenue) FROM orders")            # the compiled Trino SQL, nothing runs

result = sales.execute("SELECT status, AGG(revenue) FROM orders GROUP BY 1")   # the same query, with how it was answered
result.rows, result.sql, result.build_id, result.stale, result.truncated, result.cache

artifact = sales.get_artifact()   # the build's definitions, and the feature group and columns behind each dataset
```

- **Tables** are named `<table>`, `<semantic project>.<table>` or `semantic_layer.<semantic project>.<table>`; a statement reads one semantic project.
- **Metrics** are read only with `AGG(<metric>)`, from the table that defines it, directly: not through a subquery or a saved query. `AGG(revenue) FILTER (WHERE status = 'returned')` narrows one; `AGG` goes in `SELECT`, `HAVING`, `ORDER BY` and window functions.
- **Fields across a relationship** are `<relationship>.<field>`, chained as far as needed (`order.customer.country`), with no JOIN; across a one-to-many relationship only inside `AGG`, as `AGG(orders.revenue)` from `customers`, which MetricFlow computes without double counting.
- **Time grains** are `DATE_TRUNC('month', ordered_at)`; any column groups and filters.
- Plain SQL over columns works too (`COUNT(*)`, `SUM(amount)`), but the governed number is the metric.
  Windows over `AGG`, `PER` and `WITH FILL`: [references/calculations.md](references/calculations.md).
- Queries run on Trino as the caller's own `<project>__<user>` principal, so they see exactly what that member can read.
- The gateway caps a result at 1,000,000 rows by default; add a `LIMIT` or narrow the query.
- A repeated query may come from the gateway's result cache, which drops a result once a feature group it reads has a new commit; access changes reach it within a minute. `--no-cache` (`cache=False`) runs it on Trino, and a statement that calls a time or random function is never cached.
- It works from outside the cluster with an API key, through the same host as `hopsworks.login()`.

## Apps that query as the member

An app created with `semantic_access=True`, which only a Data owner of the project can turn on, gets each member's token in the `X-Hopsworks-User-Token` header of their requests; bind the semantic project to it with `for_member` and the query runs as that member, not as whoever started the app:

```python
app = project.get_app_api().create_app("sales-board", app_path="Resources/apps/board.py", app_kind="FLASK", semantic_access=True)

# in the app, per request
from flask import abort, request
token = request.headers.get("X-Hopsworks-User-Token")
if not token:
    abort(401)                     # a public-link visitor: no member to query as
rows = sales.for_member(token).query(sql, dataframe_type="python")
```

The bound project has `catalog`, `list_metrics`, `list_saved_queries`, `search`, `get_objects`, `sql`, `query` and `execute`, each sent with the token; `for_member` refuses an empty token. The same calls on the project itself take the token as `as_member`, where `None` means the app's own login. The token lives 5 minutes and opens only the semantic layer of the app's project, so read it on every request: [references/clients.md](references/clients.md).

## Exports

A saved query whose header sets `meta.hopsworks.export` writes its rows into a Delta feature group that a job refreshes on a schedule or on demand, keeping the feature group's id; the export names the output columns that are the feature group's `primary_key` and `event_time`.
A query of the saved query always computes it from its sources.
The definition, the lookback window, and the statuses (`TRUNCATED`, `TARGET_EXISTS`, `OWNER_NOT_DATA_OWNER`): [references/exports.md](references/exports.md).

```bash
hops semantic export list sales                                   # last status, run, rows and message of each export
hops semantic export run sales revenue_by_country --wait          # run now, by the saved query's name; needs the Data Owner role
hops semantic transfer-ownership sales carol@example.com --yes    # the export jobs run as the owner: hand it to another Data Owner
```

## Query history

Every query over REST or Arrow Flight SQL is recorded for 30 days; members see their own, Data Owners everyone's.
`hops semantic history <name> --status FAILED --limit 20` shows why a dashboard or client query failed: [references/history.md](references/history.md).

## Arrow Flight SQL clients

The Arrow Flight SQL JDBC and ADBC drivers, DBeaver, DataGrip and Superset send MetricFlow SQL as plain statements, with the Hopsworks host and an API key.
`hops semantic connect <name>` prints the catalog, schema, Flight host and port, JDBC URL, ADBC URI, REST URL and CA path; `sales.connection_info()` returns them.
On Flight SQL a plain aggregate around a metric column, `SUM(revenue)` or `AVG(revenue)`, is read as `AGG(revenue)`: [references/clients.md](references/clients.md).

## Tags

Semantic projects, metrics and saved queries carry schematised tags (`hops semantic tag set|list|get|delete`, `add_tag`); a metric's tags live in its definition under `meta.hopsworks.tags`, and a saved query's in its header, checked on every compile: [references/tags.md](references/tags.md).

## Dashboards

Hopsworks builds a dashboard of a table's metrics on the caller's own semantic connection in Superset (one per Hopsworks project, with each semantic project as a schema), owned by the caller, from an external client too; a rerun with the same title updates it:

```bash
hops semantic dashboard sales --table orders --metric revenue --metric order_count --group-by status --time-column ordered_at --title "Sales overview"   # prints its URL
hops semantic dashboard sales --saved-query revenue_by_country   # over the saved query's table in the semantic project's schema
```

The SDK's `create_dashboard` and `explore_url`, the charts, the errors that mean no semantic connection, and other charts of metrics: [hops-superset/references/semantic_layer.md](../../dashboards/hops-superset/references/semantic_layer.md).

## Agent tools

The Hopsworks MCP server (`hopsworks-mcp`) serves the semantic layer to agents: [references/agent-tools.md](references/agent-tools.md).
Answer metric questions with these tools rather than SQL over feature groups: the definitions hold the joins, filters and aggregations the metric owners agreed on.
Find the table and fields with `list_metrics`, `get_semantic_catalog` or `search_semantic_layer`, prefer a saved query that answers the question (`run_saved_query`), and otherwise write one statement for `query_semantic_layer`.
An agent deployment gets the read-only ones in its own tool list with `semantic_tools(framework, "<semantic project>")` from `hopsworks_agents.protocol`; its queries run as the user who last started or updated the deployment.

## Errors

| Error | Meaning | Fix |
|---|---|---|
| `SEMANTIC_LAYER_NO_VALID_BUILD` (409) | No build has compiled valid yet | `hops semantic compile <name> --wait`, fix the issues |
| 409 `compile the semantic project again` | The serving build is in a format the gateway does not read | `hops semantic compile <name> --wait` |
| `SEMANTIC_LAYER_INVALID_QUERY` (400) | Not one query statement, an unknown table or field, a metric read without `AGG`, `AGG` over a subquery, or a table of another semantic project | `hops semantic catalog <name> --table <table>`; `hops semantic sql` shows the compile error |
| `SEMANTIC_LAYER_NOT_FOUND` (404) | Unknown saved query | `hops semantic saved-queries <name>` |
| `SEMANTIC_LAYER_EXECUTION_FAILED` (502) | Trino rejected the compiled SQL; its message follows | Check the FG data and column types; `hops semantic sql` shows the SQL |
| `SEMANTIC_LAYER_FORBIDDEN` (403) | Not a project member, or the API key lacks `FEATURESTORE` or `TRINO` | Add the scope or the member |
| `SemanticBuildException` | `compile(wait=True)` ended `INVALID` or `FAILED` | Read `err.issues` (file, line, rule, message, element) |
| `RELATION` build issue | A dataset's `ref()` names no feature group the project can read, or has no source anywhere | Fix the name, `version` or `feature_store` ([references/feature-groups.md](references/feature-groups.md)) |
| `REFERENCE` build issue | A relationship target, constellation fact or entity source is not declared | Declare it, or fix the name |
| `EXPR` build issue | An expression does not compile, or reads a column its feature group lacks | `hops semantic catalog <name> --table <table>` lists the columns |
| `UNSUPPORTED`, `UNSUPPORTED_SOURCE`, `UNSUPPORTED_FORMAT` build issues | Permissions, policies, indexes, dataset parameters, a source that is not `ref()`, or dbt's `semantic_models:`/`metrics:`/`saved_queries:` YAML | Remove it; declare datasets and calculations under `knowledge:` |
| `NAMING`, `UNIQUE_NAMES` build issues | A name outside `[a-z][a-z0-9_]*`, or two tables of one name | [references/naming.md](references/naming.md) |
| `SAVED_QUERY` build issue | A header that cannot be read, a query that does not compile, duplicate output columns, or a saved query reading another | Fix the `.sql` file |
| `EXPORT_*` build issue | An export setting that is invalid, or names a column the query does not return | [references/exports.md](references/exports.md) |
| `METRIC_TAG_*`, `SAVED_QUERY_TAG_*` build issue | A tag names no schema, does not match it, or a mandatory tag is missing | Fix `meta.hopsworks.tags` ([references/tags.md](references/tags.md)) |
| `CHECK_BUDGET` build warning | The compile stopped checking definitions after its time budget | A mistake in an unchecked one shows when a query reads it |

## Related skills
- [hops-semantic-views](../hops-semantic-views/SKILL.md): what goes in one semantic project, and keeping it under 100k tokens for agents.
- [hops-dbt](../hops-dbt/SKILL.md): the dbt models that write the feature groups the datasets read.
- [hops-superset](../../dashboards/hops-superset/SKILL.md): charts and dashboards of the metrics.
- [hops-analytics](../hops-analytics/SKILL.md): the Factory's silver and gold layers, which register their definitions as semantic projects.
- [hops-trino-sql](../hops-trino-sql/SKILL.md): table naming and ad-hoc SQL over the same feature groups.
- [hops-fg](../../ml/hops-fg/SKILL.md): primary keys and event time, which the datasets' `primary_key` and time columns should match.
