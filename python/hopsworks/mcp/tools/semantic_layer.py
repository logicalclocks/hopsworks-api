#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
"""Semantic layer tools: discover and query the metrics a project defines over its feature groups.

A query is MetricFlow SQL, which the semantic gateway compiles to Trino SQL and runs as the logged-in user.
Tabular answers are CSV, cut at `MAX_RESPONSE_CHARS` characters.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import hopsworks
from fastmcp import (
    Context,  # noqa: TC002
)
from hopsworks.mcp.models.semantic_layer import (
    Dashboard,
    SemanticBuild,
    SemanticIssue,
    SemanticProject,
    Tag,
)
from hopsworks.mcp.utils.sdk import run_sdk
from hopsworks.mcp.utils.tags import TAGS
from hopsworks_common.client.exceptions import (
    SemanticBuildException,
    SemanticLayerException,
)
from hopsworks_common.core.semantic_layer_text import (
    _catalog_csv,
    _csv,
    _frame_csv,
    _metrics_csv,
    _objects_json,
    _saved_queries_csv,
    _search_csv,
)


if TYPE_CHECKING:
    from fastmcp import FastMCP
    from hopsworks_common import semantic_layer


def _semantic_project(name: str) -> semantic_layer.SemanticProject:
    try:
        project = hopsworks.get_current_project()
    except hopsworks.ProjectException:
        raise RuntimeError(
            "No active Hopsworks project found, use login tool."
        ) from None
    sp = project.get_semantic_layer_api().get_project(name)
    if sp is None:
        raise ValueError(
            f"No semantic project named '{name}'; list_semantic_projects lists them."
        )
    return sp


def _build(sp: semantic_layer.SemanticProject) -> SemanticBuild:
    try:
        build = sp.compile(wait=True)
    except SemanticBuildException as exc:
        build = exc.build
    if build.warning_count and build.issues is None:
        build = sp.get_build(build.id)
    return _build_model(build)


def _build_model(build: semantic_layer.SemanticBuild) -> SemanticBuild:
    return SemanticBuild(
        build_id=build.id,
        status=build.status,
        error_count=build.error_count,
        warning_count=build.warning_count,
        issues=[SemanticIssue(**issue.to_dict()) for issue in build.issues or []],
    )


def _semantic_projects() -> list[SemanticProject]:
    result = []
    for sp in hopsworks.get_current_project().get_semantic_layer_api().get_projects():
        entry = SemanticProject(
            name=sp.name, root_path=sp.root_path, deployment_mode=sp.deployment_mode
        )
        try:
            serving = sp.serving()
            entry.serving_build_id = serving.build_id
            entry.stale = serving.stale
        except SemanticLayerException as exc:
            entry.not_serving = exc.error_msg or str(exc)
        result.append(entry)
    return result


def _query(
    semantic_project: str,
    limit: int,
    sql: str | None = None,
    saved_query: str | None = None,
) -> str:
    """The first `limit` rows of a query as CSV, which the gateway cuts there, then a line when the answer may be incomplete: rows past `limit`, or a result the gateway's row cap cut.

    Raises:
        ValueError: For a `limit` below 1, before the query.
    """
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise ValueError(f"limit must be a whole number of 1 or more, not {limit!r}.")
    result = _semantic_project(semantic_project).execute(
        sql, saved_query=saved_query, dataframe_type="pandas", max_rows=limit
    )
    df = result.rows
    text = _frame_csv(df)
    # An Arrow result that exactly fills the limit is flagged too, so the flag is not proof of more.
    if result.truncated and len(df) >= limit:
        text += (
            f"... the first {limit} rows, and there may be more: "
            "add a LIMIT, a WHERE clause or group by less to see the rest.\n"
        )
    elif result.truncated:
        text += (
            f"... the semantic layer cut the result at its row limit, {len(df)} rows, so there may be more: "
            "narrow the query before drawing a conclusion from it.\n"
        )
    return text


def _search(
    semantic_project: str,
    query: str,
    types: list[str] | None,
    limit: int,
    offset: int,
) -> str:
    found = _semantic_project(semantic_project).search(
        query, limit=limit, offset=offset, types=types
    )
    text = _search_csv(found)
    if found.get("next_offset") is not None:
        text += (
            f"... {found.get('total')} results match: "
            f"ask again with offset {found['next_offset']} for the next ones.\n"
        )
    return text


class SemanticLayerTools:
    """Tools for the semantic layer: governed metrics over feature groups, found by search and queried with MetricFlow SQL."""

    def __init__(self, mcp: FastMCP):
        """Register the semantic layer tools.

        Parameters:
            mcp: The MCP server instance.
        """
        self.mcp = mcp
        for tool in (
            self.list_semantic_projects,
            self.list_metrics,
            self.list_saved_queries,
            self.list_exports,
            self.list_query_history,
            self.get_semantic_catalog,
            self.search_semantic_layer,
            self.get_semantic_objects,
            self.query_semantic_layer,
            self.run_saved_query,
            self.get_compiled_sql,
            self.get_semantic_project_tags,
            self.validate_semantic_project,
        ):
            self.mcp.tool(tags=[TAGS.SEMANTIC_LAYER, TAGS.READ, TAGS.STATEFUL])(tool)
        for tool in (
            self.compile_semantic_project,
            self.create_dashboard_from_metrics,
        ):
            self.mcp.tool(tags=[TAGS.SEMANTIC_LAYER, TAGS.WRITE, TAGS.STATEFUL])(tool)

    async def list_semantic_projects(
        self, ctx: Context | None = None
    ) -> list[SemanticProject]:
        """List the current project's semantic projects, each with the build that answers its queries.

        A semantic project is a set of MetricFlow definitions over feature groups; every other semantic layer tool takes its name.
        `stale` is set while the newest compile is invalid or still running, so answers come from an older build.

        Parameters:
            ctx: The MCP context, provided automatically.

        Returns:
            The semantic projects; `not_serving` says why one answers no queries yet.
        """
        if ctx:
            await ctx.info("Listing the semantic projects...")
        return await run_sdk(_semantic_projects)

    async def list_metrics(
        self,
        semantic_project: str,
        tag: list[str] | None = None,
        ctx: Context | None = None,
    ) -> str:
        """List the metrics a semantic project serves, as CSV with the columns table, metric, label, description, datatype, expr, group_by and tags.

        A metric is read from its table with `SELECT AGG(<metric>) FROM <table>`; get_semantic_catalog lists what that table can be grouped and filtered by.
        A metric with a `group_by`, such as a running total, answers only a query that selects and groups by those columns.

        Parameters:
            semantic_project: Name of the semantic project.
            tag: Tag schema names; only metrics whose definitions set all of them are listed.
            ctx: The MCP context, provided automatically.

        Returns:
            The metrics as CSV; `tags` is a JSON object of tag schema name to value.
        """
        if ctx:
            await ctx.info(f"Listing the metrics of {semantic_project}...")
        return await run_sdk(
            lambda: _metrics_csv(_semantic_project(semantic_project), tags=tag)
        )

    async def list_saved_queries(
        self, semantic_project: str, ctx: Context | None = None
    ) -> str:
        """List the saved queries a semantic project defines, as CSV: named queries its owners agreed on, run with run_saved_query or read as a table, `SELECT ... FROM <name>`.

        Parameters:
            semantic_project: Name of the semantic project.
            ctx: The MCP context, provided automatically.

        Returns:
            CSV with the columns name, label, description, columns (space-separated) and sql (its MetricFlow SQL).
        """
        if ctx:
            await ctx.info(f"Listing the saved queries of {semantic_project}...")
        return await run_sdk(
            lambda: _saved_queries_csv(_semantic_project(semantic_project))
        )

    async def list_exports(
        self, semantic_project: str, ctx: Context | None = None
    ) -> str:
        """List a semantic project's exports, as CSV: feature groups that jobs keep filled with a saved query's rows, which other pipelines and models can read like any feature group.

        Parameters:
            semantic_project: Name of the semantic project.
            ctx: The MCP context, provided automatically.

        Returns:
            CSV with the columns name, saved_query, feature_group, version, primary_key (space-separated), event_time, schedule (Quartz cron, empty when the export runs on demand only), lookback, enabled, last_status, last_run, last_rows and last_message; last_status TRUNCATED or TARGET_EXISTS means the last run wrote nothing.
        """
        if ctx:
            await ctx.info(f"Listing the exports of {semantic_project}...")
        exports = await run_sdk(lambda: _semantic_project(semantic_project).exports())
        columns = [
            "name",
            "saved_query",
            "feature_group",
            "version",
            "primary_key",
            "event_time",
            "schedule",
            "lookback",
            "enabled",
            "last_status",
            "last_run",
            "last_rows",
            "last_message",
        ]
        return _csv(
            columns,
            [[getattr(export, column) for column in columns] for export in exports],
        )

    async def list_query_history(
        self,
        semantic_project: str,
        limit: int = 20,
        status: list[str] | None = None,
        user: str | None = None,
        ctx: Context | None = None,
    ) -> str:
        """List the most recent queries run on a semantic project over any API, newest first, as CSV.

        Members see their own queries and Data Owners everyone's; use it to find what failed, what was slow, and which metrics are queried.

        Parameters:
            semantic_project: Name of the semantic project.
            limit: Maximum number of queries.
            status: SUCCEEDED, FAILED or CANCELLED, to keep only those.
            user: User name whose queries to list; Data Owners only.
            ctx: The MCP context, provided automatically.

        Returns:
            CSV with the columns started_at, user, surface (REST or FLIGHT), status, duration_ms, rows, cache (hit, miss or bypass), error, request (what was asked, the statement or the saved query, as JSON, empty once the history has dropped it) and execution_id.
        """
        if ctx:
            await ctx.info(f"Listing the query history of {semantic_project}...")
        frame = await run_sdk(
            lambda: _semantic_project(semantic_project).query_history(
                limit=limit, status=status, user=user
            )
        )
        columns = [
            "started_at",
            "user",
            "surface",
            "status",
            "duration_ms",
            "rows",
            "cache",
            "error",
            "request",
            "execution_id",
        ]
        rows = frame[columns].astype(object).where(frame[columns].notna(), None)
        return _csv(columns, rows.itertuples(index=False, name=None))

    async def get_semantic_catalog(
        self,
        semantic_project: str,
        table: str | None = None,
        ctx: Context | None = None,
    ) -> str:
        """List the fields of a semantic project's tables, as CSV: everything a MetricFlow SQL query can name.

        `kind` says how a statement reads a field: a column, calculation, attribute, key or role by its name, a metric with `AGG(<field>)`, and a relationship, or a role with a target, as `<field>.<a field of the target table>`.

        Parameters:
            semantic_project: Name of the semantic project.
            table: Name of one table, from list_metrics; without it every table is listed.
            ctx: The MCP context, provided automatically.

        Returns:
            CSV with the columns table, type (dataset, entity, constellation or saved_query), field, kind, datatype, target and description.
        """
        if ctx:
            await ctx.info(f"Reading the catalog of {semantic_project}...")
        return await run_sdk(
            lambda: _catalog_csv(_semantic_project(semantic_project).catalog(table))
        )

    async def search_semantic_layer(
        self,
        semantic_project: str,
        query: str,
        types: list[str] | None = None,
        limit: int = 10,
        offset: int = 0,
        ctx: Context | None = None,
    ) -> str:
        """Search a semantic project's definitions by name, label and description, best match first.

        Use it to find the tables and fields a question is about; get_semantic_objects gives the definition behind an id.

        Parameters:
            semantic_project: Name of the semantic project.
            query: Words to search for, such as `revenue` or `customer country`.
            types: Object types to keep, such as `Dataset`, `Calculation`, `Metric`, `Relationship` or `Page`; every type by default.
            limit: Maximum number of results, from 1 to 100.
            offset: Number of results to skip, to read the next page.
            ctx: The MCP context, provided automatically.

        Returns:
            CSV with the columns id, type, label, description, parent (the id of a field's table) and score, then a line with the next offset when more results match.
        """
        if ctx:
            await ctx.info(f"Searching {semantic_project} for {query}...")
        return await run_sdk(_search, semantic_project, query, types, limit, offset)

    async def get_semantic_objects(
        self,
        semantic_project: str,
        ids: list[str],
        ctx: Context | None = None,
    ) -> str:
        """Return the definitions of objects of a semantic project, by id.

        Parameters:
            semantic_project: Name of the semantic project.
            ids: One to 100 ids, from search_semantic_layer or written by kind and name, such as `dataset:orders`, `metric:orders:revenue` or `entity:customer`.
            ctx: The MCP context, provided automatically.

        Returns:
            JSON, each id to its definition (`id`, `type`, `label`, `description`, `meta` and the type's `spec`, such as a metric's expression or a relationship's target and key), or to null when there is no such object.
        """
        if ctx:
            await ctx.info(f"Reading {len(ids)} definitions of {semantic_project}...")
        return await run_sdk(
            lambda: _objects_json(_semantic_project(semantic_project).get_objects(ids))
        )

    async def query_semantic_layer(
        self,
        semantic_project: str,
        sql: str,
        limit: int = 100,
        ctx: Context | None = None,
    ) -> str:
        """Run one MetricFlow SQL query on Trino as the logged-in user and return its rows as CSV.

        Prefer this to writing SQL over feature groups: the definitions hold the joins and aggregations the owners agreed on.
        MetricFlow SQL is SQL over the semantic project's tables: read a metric with `AGG(<metric>)`, and a field of a related table as `<relationship>.<field>`, with no JOIN.
        For example: `SELECT customer.country, DATE_TRUNC('month', ordered_at) AS month, AGG(revenue) FROM orders WHERE status = 'paid' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 20`.

        Parameters:
            semantic_project: Name of the semantic project.
            sql: One SELECT statement over the tables and fields of get_semantic_catalog.
            limit: Maximum number of rows returned, 1 or more; the statement's own LIMIT bounds what is computed.
            ctx: The MCP context, provided automatically.

        Returns:
            The rows as CSV, one column per selected expression: the first `limit` rows within MAX_RESPONSE_CHARS characters, then a line saying so when some were left out or the semantic layer's own row limit cut the result.
        """
        if ctx:
            await ctx.info(f"Querying {semantic_project}...")
        return await run_sdk(_query, semantic_project, limit, sql=sql)

    async def run_saved_query(
        self,
        semantic_project: str,
        name: str,
        limit: int = 100,
        ctx: Context | None = None,
    ) -> str:
        """Run a saved query on Trino as the logged-in user and return its rows as CSV.

        Prefer a saved query that answers the question to writing a statement with query_semantic_layer: it is the query its owners agreed on.

        Parameters:
            semantic_project: Name of the semantic project.
            name: Name of the saved query, from list_saved_queries.
            limit: Maximum number of rows returned, 1 or more.
            ctx: The MCP context, provided automatically.

        Returns:
            The rows as CSV, one column per column of the saved query: the first `limit` rows within MAX_RESPONSE_CHARS characters, then a line saying so when some were left out or the semantic layer's own row limit cut the result.
        """
        if ctx:
            await ctx.info(f"Running the saved query {name} on {semantic_project}...")
        return await run_sdk(_query, semantic_project, limit, saved_query=name)

    async def get_compiled_sql(
        self,
        semantic_project: str,
        sql: str,
        ctx: Context | None = None,
    ) -> str:
        """Return the Trino SQL a MetricFlow SQL query compiles to, without running it.

        Use it to check a statement, to explain an answer, or as the governed SQL behind a dashboard dataset.

        Parameters:
            semantic_project: Name of the semantic project.
            sql: One MetricFlow SQL query, as for query_semantic_layer.
            ctx: The MCP context, provided automatically.

        Returns:
            The compiled statement.
        """
        if ctx:
            await ctx.info(f"Compiling a query on {semantic_project}...")
        return await run_sdk(lambda: _semantic_project(semantic_project).sql(sql))

    async def get_semantic_project_tags(
        self, semantic_project: str, ctx: Context | None = None
    ) -> list[Tag]:
        """List the schematised tags attached to a semantic project, such as its owner or certification.

        A metric's own tags are in its definition and come with list_metrics.

        Parameters:
            semantic_project: Name of the semantic project.
            ctx: The MCP context, provided automatically.

        Returns:
            The tags, each a schema name and its value.
        """
        if ctx:
            await ctx.info(f"Reading the tags of {semantic_project}...")
        tags = await run_sdk(lambda: _semantic_project(semantic_project).get_tags())
        return [Tag(name=name, value=value) for name, value in tags.items()]

    async def validate_semantic_project(
        self, semantic_project: str, ctx: Context | None = None
    ) -> SemanticBuild:
        """Check a semantic project's definitions, as they are in HopsFS now, and report every error and warning at its file and line.

        It checks them as a compile would and stores nothing: no build is made, and the build that answers queries stays the one it was. Use compile_semantic_project to make the definitions a build.

        Parameters:
            semantic_project: Name of the semantic project.
            ctx: The MCP context, provided automatically.

        Returns:
            The status the definitions would compile to, VALID or INVALID, and their issues; there is no build id.
        """
        if ctx:
            await ctx.info(f"Validating {semantic_project}...")

        def validate() -> SemanticBuild:
            sp = _semantic_project(semantic_project)
            return _build_model(sp._semantic_layer_api._validate(sp))

        return await run_sdk(validate)

    async def compile_semantic_project(
        self, semantic_project: str, ctx: Context | None = None
    ) -> SemanticBuild:
        """Compile a semantic project's definitions into a build and wait for the result.

        A VALID build answers queries at once in FOLLOW mode, and after a promote in PINNED mode; an INVALID one never does, and the last valid build keeps serving.

        Parameters:
            semantic_project: Name of the semantic project.
            ctx: The MCP context, provided automatically.

        Returns:
            The build's id, status and issues, each at its file and line.
        """
        if ctx:
            await ctx.info(f"Compiling {semantic_project}...")
        return await run_sdk(lambda: _build(_semantic_project(semantic_project)))

    async def create_dashboard_from_metrics(
        self,
        semantic_project: str,
        table: str,
        metrics: list[str],
        group_by: list[str] | None = None,
        time_column: str | None = None,
        title: str | None = None,
        ctx: Context | None = None,
    ) -> Dashboard:
        """Build a Superset dashboard of a table's metrics, owned by the logged-in user, and return its URL.

        It needs semantic dashboards on. The charts read the table in the semantic project's schema on the user's own semantic connection in Superset, which runs them as queries with the user's access: a line chart per metric over the time column, a big number for the first metric, a breakdown table and native filters. A dashboard of the same title the user owns is updated in place, keeping its id and URL.
        Only a failure with code 600014 (SEMANTIC_LAYER_DASHBOARDS_DISABLED) means semantic dashboards are not available here; report any other failure, 600015 (Superset did not answer) included, as an error.

        Parameters:
            semantic_project: Name of the semantic project.
            table: The dataset or constellation whose metrics to chart, from list_metrics.
            metrics: One to eight metrics of the table, by their field names.
            group_by: Columns for the breakdown table and the native filters: the table's own, such as `status`, or a related dataset's by its path, such as `customer.country`; by default the table's first text column.
            time_column: The date or timestamp column of the table the charts over time read; by default its first one.
            title: Title of the dashboard; by default Hopsworks names it after the semantic project and the metrics.
            ctx: The MCP context, provided automatically.

        Returns:
            The dashboard's id, title and URL, such as `https://<host>/hopsworks-api/superset/superset/dashboard/12/?projectId=119`.
        """
        if ctx:
            await ctx.info(
                f"Building a dashboard of {', '.join(metrics)} on {semantic_project}..."
            )
        dashboard = await run_sdk(
            lambda: _semantic_project(semantic_project).create_dashboard(
                table, metrics, group_by=group_by, time_column=time_column, title=title
            )
        )
        return Dashboard(**dashboard)
