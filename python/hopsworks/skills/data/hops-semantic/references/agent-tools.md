# Semantic layer agent tools

The tools the Hopsworks MCP server (`hopsworks-mcp`) serves for the semantic layer, with dbt-mcp's names, and what each returns.
They act on the logged-in project; the parent skill's "Agent tools" section says when to use them.

| Tool | Does |
|---|---|
| `list_semantic_projects` | name, root path, mode, serving build, stale |
| `list_metrics` | CSV of name, type, label, description, tags; `tag` filters |
| `list_saved_queries` | CSV of name, label, description, metrics, group_by |
| `list_exports` | CSV of each export's feature group, schedule, lookback and last run (status, rows, message) |
| `list_query_history` | CSV of the newest queries run on the semantic project over any API: surface, status, duration, rows, cache, error, request |
| `get_dimensions`, `get_entities` | CSV of what the metrics can be grouped by |
| `get_dimension_values` | CSV of one dimension's values |
| `query_metrics` | CSV rows, `limit` 100 by default, cut at 50,000 characters |
| `query_saved_query` | CSV rows of a saved query by name; `group_by` and `limit` replace its own (`group_by=[]` for its totals), `where` adds to its filters |
| `get_metrics_compiled_sql` | the SQL, for a dashboard dataset or an explanation |
| `get_semantic_project_tags` | the project's tags |
| `validate_semantic_project` | check the definitions as a compile would, storing nothing: status and issues |
| `compile_semantic_project` | compile, and the build's id, status and issues (tagged `write`) |
| `create_dashboard_from_metrics` | a Superset dashboard of the metrics: its id, title and URL (tagged `write`) |

## In an agent deployment

`semantic_tools` from `hopsworks_agents.protocol` gives a deployed agent the tools that list and query, in its framework's tool type, bound to one semantic project so the model never names it:

```python
from hopsworks_agents.protocol import semantic_tools

tools = [*my_tools, *semantic_tools("langgraph", "sales")]   # or llamaindex, openai_agents, claude_agents, plain
```

- It serves `list_metrics`, `get_dimensions`, `get_entities`, `get_dimension_values`, `list_saved_queries`, `query_metrics`, `query_saved_query` and `get_metrics_compiled_sql`; without a semantic project name, also `list_semantic_projects`.
- `include=(...)` registers a subset by name.
- A failure is a sentence in the tool result, not an exception.
- Queries run on Trino as the user who last started or updated the deployment, whoever is in the conversation. An update by another member moves them to that member.
