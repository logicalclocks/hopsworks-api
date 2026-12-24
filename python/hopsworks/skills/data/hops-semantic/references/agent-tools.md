# Semantic layer agent tools

The tools the Hopsworks MCP server (`hopsworks-mcp`) serves for the semantic layer, and what each returns.
They act on the logged-in project and take the semantic project's name; the parent skill's "Agent tools" section says when to use them.

| Tool | Does |
|---|---|
| `list_semantic_projects` | name, root path, mode, serving build, stale |
| `list_metrics` | CSV of table, metric, label, description, datatype, expr, group_by, tags; `tag` filters |
| `get_semantic_catalog` | CSV of table, type, field, kind, datatype, target, description: everything a statement can name; `table` narrows it |
| `search_semantic_layer` | CSV of id, type, label, description, parent, score for some words; `types` (`Dataset`, `Calculation`, `Metric`, `Relationship`, `Page`, ...), `limit`, `offset` |
| `get_semantic_objects` | JSON of the definitions behind ids, such as `dataset:orders` or `metric:engagement:orders_per_session` |
| `list_saved_queries` | CSV of name, label, description, columns, sql |
| `query_semantic_layer` | CSV rows of one MetricFlow SQL statement, at most `limit` (100 by default, 1 or more) as the gateway returns them, cut at 50,000 characters |
| `run_saved_query` | CSV rows of a saved query by name, at most `limit` (100 by default, 1 or more) |
| `get_compiled_sql` | the Trino SQL a statement compiles to, without running it: to check a statement or explain an answer |
| `list_exports` | CSV of each export's feature group, keys, schedule, lookback and last run (status, rows, message) |
| `list_query_history` | CSV of the newest queries run on the semantic project over any API: surface, status, duration, rows, cache, error, request |
| `get_semantic_project_tags` | the project's tags |
| `validate_semantic_project` | check the definitions as a compile would, storing nothing: status and issues |
| `compile_semantic_project` | compile, and the build's id, status and issues (tagged `write`) |
| `create_dashboard_from_metrics` | a Superset dashboard of a table's metrics (`table`, `metrics`, `group_by`, `time_column`, `title`): its id, title and URL (tagged `write`) |

A question about a metric goes: `list_metrics` or `search_semantic_layer` for the table and metric, `get_semantic_catalog` for what that table can be grouped and filtered by, `run_saved_query` when a saved query answers it, else one statement for `query_semantic_layer`, such as `SELECT customer.country, AGG(revenue) FROM orders WHERE status = 'paid' GROUP BY 1 ORDER BY 2 DESC LIMIT 20`.

## In an agent deployment

`semantic_tools` from `hopsworks_agents.protocol` gives a deployed agent the tools that list and query, in its framework's tool type, bound to one semantic project so the model never names it:

```python
from hopsworks_agents.protocol import semantic_tools

tools = [*my_tools, *semantic_tools("langgraph", "sales")]   # or llamaindex, openai_agents, claude_agents, plain
```

- It serves `list_metrics`, `get_semantic_catalog`, `search_semantic_layer`, `get_semantic_objects`, `list_saved_queries`, `query_semantic_layer`, `run_saved_query` and `get_compiled_sql`; without a semantic project name, also `list_semantic_projects`.
- `include=(...)` registers a subset by name, such as `include=("list_saved_queries", "run_saved_query")` for an agent that may run only the saved queries.
- A failure is a sentence in the tool result, not an exception.
- Queries run on Trino as the user who last started or updated the deployment, whoever is in the conversation. An update by another member moves them to that member.
