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
"""The semantic layer tools of the MCP server, called directly on a mocked project."""

from __future__ import annotations

import asyncio
import csv
import io
import json
import threading
from unittest import mock

import pandas as pd
import pytest
from hopsworks_common.client.exceptions import (
    SemanticBuildException,
    SemanticLayerException,
)
from hopsworks_common.core import semantic_layer_text
from hopsworks_common.semantic_layer import (
    SemanticBuild,
    SemanticExport,
    SemanticIssue,
    SemanticQueryResult,
    SemanticServing,
)


pytest.importorskip("fastmcp")

from hopsworks.mcp.tools.semantic_layer import SemanticLayerTools  # noqa: E402


STATEMENT = (
    "SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1"
)


def _rows(text):
    return list(csv.reader(io.StringIO(text)))


def _ran(columns, **answered):
    return SemanticQueryResult(rows=pd.DataFrame(columns), **answered)


@pytest.fixture
def sales():
    sp = mock.MagicMock(name="SemanticProject")
    sp.name = "sales"
    sp.root_path = "/Projects/demo/Resources/semantic/sales"
    sp.deployment_mode = "FOLLOW"
    return sp


@pytest.fixture
def sl(mocker, sales):
    project = mock.MagicMock(name="Project")
    project.name = "demo"
    api = project.get_semantic_layer_api.return_value
    api.get_project.side_effect = lambda name: sales if name == "sales" else None
    mocker.patch("hopsworks.get_current_project", return_value=project)
    return api


@pytest.fixture
def tools():
    return SemanticLayerTools(mock.MagicMock(name="FastMCP"))


def _call(coroutine):
    return asyncio.run(coroutine)


def test_every_tool_registers_with_the_semantic_layer_tag():
    mcp = mock.MagicMock(name="FastMCP")

    SemanticLayerTools(mcp)

    tags = [call.kwargs["tags"] for call in mcp.tool.call_args_list]
    tools = [call.args[0].__name__ for call in mcp.tool.return_value.call_args_list]
    registered = dict(zip(tools, tags, strict=True))
    assert set(registered) == {
        "list_semantic_projects",
        "list_metrics",
        "list_saved_queries",
        "list_exports",
        "list_query_history",
        "get_semantic_catalog",
        "search_semantic_layer",
        "get_semantic_objects",
        "query_semantic_layer",
        "run_saved_query",
        "get_compiled_sql",
        "get_semantic_project_tags",
        "validate_semantic_project",
        "compile_semantic_project",
        "create_dashboard_from_metrics",
    }
    assert all("semantic_layer" in t for t in tags)
    writes = {name for name, t in registered.items() if "write" in t}
    assert writes == {"compile_semantic_project", "create_dashboard_from_metrics"}
    for tool in set(registered) - writes:
        assert set(registered[tool]) == {"semantic_layer", "read", "stateful"}


def test_list_query_history_is_csv_of_the_newest_queries(tools, sl, sales):
    frame = pd.DataFrame(
        [
            {
                "execution_id": "3f8c2a52-0000-4000-8000-000000000001",
                "user": "meb10000",
                "surface": "FLIGHT",
                "status": "SUCCEEDED",
                "duration_ms": 12,
                "rows": 3,
                "cache": "hit",
                "error": None,
                "request": {"sql": "SELECT AGG(revenue) FROM orders"},
                "started_at": pd.Timestamp("2026-11-08T10:00:00Z"),
                "sql": "SELECT 1",
            }
        ]
    )
    sales.query_history.return_value = frame

    rows = _rows(_call(tools.list_query_history("sales", limit=5, status=["FAILED"])))

    sales.query_history.assert_called_once_with(limit=5, status=["FAILED"], user=None)
    assert rows[0] == [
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
    assert rows[1] == [
        "2026-11-08 10:00:00+00:00",
        "meb10000",
        "FLIGHT",
        "SUCCEEDED",
        "12",
        "3",
        "hit",
        "",
        '{"sql": "SELECT AGG(revenue) FROM orders"}',
        "3f8c2a52-0000-4000-8000-000000000001",
    ]


def test_list_exports_is_csv_of_each_export_and_its_last_run(tools, sl, sales):
    sales.exports.return_value = [
        SemanticExport(
            name="revenue_by_country",
            saved_query="revenue_by_country",
            feature_group="revenue_by_country",
            version=1,
            primary_key=["country", "day"],
            event_time="day",
            schedule="0 0 2 * * ?",
            lookback="7 days",
            enabled=True,
            last_status="TRUNCATED",
            last_run="2026-11-07T02:00:05Z",
            last_message="Saved query 'revenue_by_country' reached the gateway's cap",
        ),
        SemanticExport(
            name="on_demand", saved_query="on_demand", last_status="NEVER_RUN"
        ),
    ]

    rows = _rows(_call(tools.list_exports("sales")))

    assert rows == [
        [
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
        ],
        [
            "revenue_by_country",
            "revenue_by_country",
            "revenue_by_country",
            "1",
            "country day",
            "day",
            "0 0 2 * * ?",
            "7 days",
            "True",
            "TRUNCATED",
            "2026-11-07T02:00:05Z",
            "",
            "Saved query 'revenue_by_country' reached the gateway's cap",
        ],
        ["on_demand", "on_demand", "", "", "", "", "", "", "", "NEVER_RUN", "", "", ""],
    ]


def test_list_semantic_projects_reports_what_each_serves(tools, sl, sales):
    sales.serving.return_value = SemanticServing(build_id=12, stale=True)
    empty = mock.MagicMock(name="empty")
    empty.name = "empty"
    empty.root_path = "/Projects/demo/Resources/semantic/empty"
    empty.deployment_mode = "PINNED"
    empty.serving.side_effect = SemanticLayerException(
        "x", error_msg="no valid build", error_code="SEMANTIC_LAYER_NO_VALID_BUILD"
    )
    sl.get_projects.return_value = [sales, empty]

    projects = _call(tools.list_semantic_projects())

    assert projects[0].model_dump() == {
        "name": "sales",
        "root_path": "/Projects/demo/Resources/semantic/sales",
        "deployment_mode": "FOLLOW",
        "serving_build_id": 12,
        "stale": True,
        "not_serving": None,
    }
    assert projects[1].serving_build_id is None
    assert projects[1].not_serving == "no valid build"


def test_list_metrics_is_csv_with_tags_as_json(tools, sl, sales):
    sales.list_metrics.return_value = [
        {
            "name": "orders.revenue",
            "table": "orders",
            "field": "revenue",
            "label": "Revenue",
            "description": "Gross, in EUR",
            "datatype": "double",
            "expr": "SUM(amount)",
            "tags": {"ownership": {"owner": "finance"}},
            "group_by": ["ordered_day", "region"],
        },
        {
            "name": "sales.unpaid",
            "table": "sales",
            "field": "unpaid",
            "label": None,
            "description": None,
            "datatype": None,
            "expr": "AGG(revenue) - AGG(paid)",
            "tags": {},
            "group_by": [],
        },
    ]
    ctx = mock.AsyncMock()

    rows = _rows(_call(tools.list_metrics("sales", tag=["ownership"], ctx=ctx)))

    sales.list_metrics.assert_called_once_with(tags=["ownership"], as_member=None)
    assert rows == [
        [
            "table",
            "metric",
            "label",
            "description",
            "datatype",
            "expr",
            "group_by",
            "tags",
        ],
        [
            "orders",
            "revenue",
            "Revenue",
            "Gross, in EUR",
            "double",
            "SUM(amount)",
            "ordered_day, region",
            '{"ownership": {"owner": "finance"}}',
        ],
        ["sales", "unpaid", "", "", "", "AGG(revenue) - AGG(paid)", "", ""],
    ]
    ctx.info.assert_awaited()


def test_get_semantic_catalog_is_one_row_per_field(tools, sl, sales):
    sales.catalog.return_value = {
        "buildId": 12,
        "stale": False,
        "tables": [
            {
                "name": "orders",
                "type": "dataset",
                "fields": [
                    {"name": "status", "kind": "column", "datatype": "varchar"},
                    {
                        "name": "revenue",
                        "kind": "metric",
                        "datatype": "double",
                        "label": "Revenue",
                    },
                    {
                        "name": "customer",
                        "kind": "relationship",
                        "target": "customers",
                        "description": "Who ordered.",
                    },
                ],
            },
            {"name": "revenue_by_country", "type": "saved_query"},
        ],
    }

    rows = _rows(_call(tools.get_semantic_catalog("sales", table="orders")))

    sales.catalog.assert_called_once_with("orders")
    assert rows == [
        ["table", "type", "field", "kind", "datatype", "target", "description"],
        ["orders", "dataset", "status", "column", "varchar", "", ""],
        ["orders", "dataset", "revenue", "metric", "double", "", "Revenue"],
        [
            "orders",
            "dataset",
            "customer",
            "relationship",
            "",
            "customers",
            "Who ordered.",
        ],
    ]


def test_search_is_csv_and_names_the_next_page(tools, sl, sales):
    sales.search.return_value = {
        "results": [
            {
                "id": "f:orders:revenue",
                "type": "Metric",
                "label": "Revenue",
                "description": None,
                "parent": "t:orders",
                "score": 3.5,
            }
        ],
        "total": 7,
        "next_offset": 1,
    }

    text = _call(
        tools.search_semantic_layer("sales", "revenue", types=["Metric"], limit=1)
    )

    sales.search.assert_called_once_with("revenue", limit=1, offset=0, types=["Metric"])
    assert _rows(text)[:2] == [
        ["id", "type", "label", "description", "parent", "score"],
        ["f:orders:revenue", "Metric", "Revenue", "", "t:orders", "3.5"],
    ]
    assert text.splitlines()[-1] == (
        "... 7 results match: ask again with offset 1 for the next ones."
    )


def test_the_last_page_of_a_search_has_no_note(tools, sl, sales):
    sales.search.return_value = {"results": [], "total": 0, "next_offset": None}

    text = _call(tools.search_semantic_layer("sales", "nothing"))

    assert text == "id,type,label,description,parent,score\n"


def test_get_semantic_objects_is_json_of_each_id(tools, sl, sales):
    objects = {
        "dataset:orders": {"id": "dataset:orders", "type": "Dataset"},
        "metric:orders:nope": None,
    }
    sales.get_objects.return_value = objects

    text = _call(
        tools.get_semantic_objects("sales", ["dataset:orders", "metric:orders:nope"])
    )

    sales.get_objects.assert_called_once_with(["dataset:orders", "metric:orders:nope"])
    assert json.loads(text) == objects


def test_query_semantic_layer_runs_the_statement_and_returns_csv(tools, sl, sales):
    sales.execute.return_value = _ran({"country": ["SE"], "revenue": [100.5]})

    text = _call(tools.query_semantic_layer("sales", STATEMENT))

    assert _rows(text) == [["country", "revenue"], ["SE", "100.5"]]
    sales.execute.assert_called_once_with(
        STATEMENT, saved_query=None, dataframe_type="pandas", max_rows=100
    )


def test_the_limit_bounds_the_rows_the_gateway_returns_and_a_cut_says_so(
    tools, sl, sales
):
    sales.execute.return_value = _ran({"n": range(2)}, truncated=True)

    text = _call(tools.query_semantic_layer("sales", STATEMENT, limit=2))

    assert sales.execute.call_args.kwargs["max_rows"] == 2
    assert text.splitlines() == [
        "n",
        "0",
        "1",
        "... the first 2 rows, and there may be more: add a LIMIT, a WHERE clause "
        "or group by less to see the rest.",
    ]


@pytest.mark.parametrize("limit", [0, -1])
def test_a_limit_below_one_is_refused_before_the_query(tools, sl, sales, limit):
    with pytest.raises(ValueError, match="limit must be a whole number of 1 or more"):
        _call(tools.query_semantic_layer("sales", STATEMENT, limit=limit))

    sales.execute.assert_not_called()


@pytest.mark.parametrize("call", ["statement", "saved_query"])
def test_a_result_the_gateway_cut_says_so_below_the_tools_limit(tools, sl, sales, call):
    sales.execute.return_value = _ran({"n": range(3)}, truncated=True)

    text = _call(
        tools.query_semantic_layer("sales", STATEMENT, limit=100)
        if call == "statement"
        else tools.run_saved_query("sales", "revenue_by_country", limit=100)
    )

    assert text.splitlines()[:4] == ["n", "0", "1", "2"]
    assert "cut the result at its row limit, 3 rows" in text.splitlines()[-1]


def test_a_complete_result_has_no_notice(tools, sl, sales):
    sales.execute.return_value = _ran({"n": range(3)}, truncated=False)

    assert _call(tools.query_semantic_layer("sales", STATEMENT)) == "n\n0\n1\n2\n"


def test_run_saved_query_runs_it_off_the_event_loop_and_returns_csv(tools, sl, sales):
    callers = []

    def query(*args, **kwargs):
        callers.append(threading.current_thread())
        return _ran({"country": ["SE"], "revenue": [10.0]})

    sales.execute.side_effect = query

    text = _call(tools.run_saved_query("sales", "revenue_by_country"))

    assert _rows(text) == [["country", "revenue"], ["SE", "10.0"]]
    sales.execute.assert_called_once_with(
        None, saved_query="revenue_by_country", dataframe_type="pandas", max_rows=100
    )
    assert callers[0] is not threading.main_thread()


def test_an_unknown_saved_query_raises_the_gateway_error(tools, sl, sales):
    sales.execute.side_effect = SemanticLayerException(
        "not found",
        status_code=404,
        error_code="SEMANTIC_LAYER_NOT_FOUND",
        error_msg="no saved query named 'nope'",
    )

    with pytest.raises(SemanticLayerException, match="not found"):
        _call(tools.run_saved_query("sales", "nope"))


def test_list_saved_queries_is_csv_with_space_separated_columns(tools, sl, sales):
    sales.list_saved_queries.return_value = [
        {
            "name": "revenue_by_country",
            "label": "Revenue by country",
            "description": "Per country",
            "columns": ["country", "revenue"],
            "sql": STATEMENT,
            "file": "models/saved/revenue_by_country.sql",
        },
        {"name": "all_revenue", "columns": ["revenue"], "sql": "SELECT 1"},
    ]
    ctx = mock.AsyncMock()

    rows = _rows(_call(tools.list_saved_queries("sales", ctx=ctx)))

    assert rows == [
        ["name", "label", "description", "columns", "sql"],
        [
            "revenue_by_country",
            "Revenue by country",
            "Per country",
            "country revenue",
            STATEMENT,
        ],
        ["all_revenue", "", "", "revenue", "SELECT 1"],
    ]
    ctx.info.assert_awaited()


def test_a_long_answer_is_cut_at_a_line_and_says_so(tools, sl, sales, monkeypatch):
    monkeypatch.setattr(semantic_layer_text, "MAX_RESPONSE_CHARS", 30)
    sales.execute.return_value = _ran({"country": [f"c{i:03}" for i in range(50)]})

    text = _call(tools.query_semantic_layer("sales", STATEMENT, limit=1000))

    kept, note = text.rsplit("\n", 2)[0], text.splitlines()[-1]
    assert len(kept) <= 30
    assert kept.splitlines()[0] == "country"
    assert "cut at 30 characters" in note


def test_a_cut_answer_with_multiline_cells_is_still_csv(tools, sl, sales, monkeypatch):
    monkeypatch.setattr(semantic_layer_text, "MAX_RESPONSE_CHARS", 60)
    sales.execute.return_value = _ran(
        {"note": [f"line one {i}\nline two" for i in range(20)], "n": range(20)}
    )

    text = _call(tools.query_semantic_layer("sales", STATEMENT, limit=1000))

    data, note = text[: text.rindex("... cut")], text[text.rindex("... cut") :]
    rows = list(csv.reader(io.StringIO(data), strict=True))
    assert rows[0] == ["note", "n"]
    assert all(len(row) == 2 for row in rows)
    assert len(data) <= 60
    assert note.startswith("... cut at 60 characters")


def test_missing_values_are_empty_cells(tools, sl, sales):
    sales.execute.return_value = _ran({"country": ["SE", None], "n": [1.0, None]})

    text = _call(tools.query_semantic_layer("sales", STATEMENT))

    assert text.splitlines() == ["country,n", "SE,1.0", ","]


def test_get_compiled_sql_compiles_the_statement(tools, sl, sales):
    sales.sql.return_value = "SELECT 1"

    sql = _call(tools.get_compiled_sql("sales", STATEMENT))

    assert sql == "SELECT 1"
    sales.sql.assert_called_once_with(STATEMENT)


def test_get_semantic_project_tags(tools, sl, sales):
    sales.get_tags.return_value = {"ownership": {"owner": "finance"}, "tier": 1}

    tags = _call(tools.get_semantic_project_tags("sales"))

    assert [t.model_dump() for t in tags] == [
        {"name": "ownership", "value": {"owner": "finance"}},
        {"name": "tier", "value": 1},
    ]


def test_validate_reports_the_issues_without_compiling(tools, sl, sales):
    sales._semantic_layer_api._validate.return_value = SemanticBuild(
        status="INVALID",
        error_count=1,
        warning_count=0,
        issues=[
            SemanticIssue(
                level="ERROR",
                rule="METRIC_TAG_UNKNOWN_SCHEMA",
                message="no tag schema 'owner'",
                file="models/orders.yml",
                line=40,
                element="calculation:orders.revenue",
            )
        ],
    )

    result = _call(tools.validate_semantic_project("sales"))

    sales._semantic_layer_api._validate.assert_called_once_with(sales)
    sales.compile.assert_not_called()
    assert result.build_id is None
    assert result.status == "INVALID"
    assert result.issues[0].rule == "METRIC_TAG_UNKNOWN_SCHEMA"
    assert result.issues[0].line == 40


def test_compile_reports_the_issues_of_an_invalid_build(tools, sl, sales):
    build = SemanticBuild(
        id=13,
        status="INVALID",
        error_count=1,
        issues=[SemanticIssue(level="ERROR", rule="METRIC", message="m", line=40)],
    )
    sales.compile.side_effect = SemanticBuildException("sales", build)

    result = _call(tools.compile_semantic_project("sales"))

    sales.compile.assert_called_once_with(wait=True)
    assert (result.build_id, result.status) == (13, "INVALID")
    assert result.issues[0].line == 40


def test_compile_fetches_the_warnings_of_a_valid_build(tools, sl, sales):
    sales.compile.return_value = SemanticBuild(id=14, status="VALID", warning_count=1)
    sales.get_build.return_value = SemanticBuild(
        id=14,
        status="VALID",
        warning_count=1,
        issues=[SemanticIssue(level="WARNING", rule="PRIMARY_KEY", message="m")],
    )

    result = _call(tools.compile_semantic_project("sales"))

    sales.get_build.assert_called_once_with(14)
    assert result.status == "VALID"
    assert [i.level for i in result.issues] == ["WARNING"]


def test_create_dashboard_from_metrics_returns_id_title_and_url_off_the_event_loop(
    tools, sl, sales
):
    callers = []

    def create_dashboard(*args, **kwargs):
        callers.append(threading.current_thread())
        return {"id": 12, "title": "Sales overview", "url": "https://h/d/12/"}

    sales.create_dashboard.side_effect = create_dashboard

    dashboard = _call(
        tools.create_dashboard_from_metrics(
            "sales",
            "orders",
            ["revenue", "order_count"],
            group_by=["status"],
            time_column="ordered_at",
        )
    )

    sales.create_dashboard.assert_called_once_with(
        "orders",
        ["revenue", "order_count"],
        group_by=["status"],
        time_column="ordered_at",
        title=None,
    )
    assert dashboard.model_dump() == {
        "id": 12,
        "title": "Sales overview",
        "url": "https://h/d/12/",
    }
    assert callers[0] is not threading.main_thread()


def test_an_unknown_semantic_project_names_the_list_tool(tools, sl):
    with pytest.raises(ValueError, match="list_semantic_projects"):
        _call(tools.list_metrics("nope"))


def test_without_a_login_the_tools_ask_for_one(tools, mocker):
    import hopsworks

    mocker.patch(
        "hopsworks.get_current_project",
        side_effect=hopsworks.ProjectException("No project is set for this session"),
    )

    with pytest.raises(RuntimeError, match="use login tool"):
        _call(tools.list_metrics("sales"))
