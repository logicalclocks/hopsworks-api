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
from __future__ import annotations

import inspect
import json
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest
from hopsworks_agents.protocol import conventions, semantic, semantic_tools
from hopsworks_common.client.exceptions import SemanticLayerException
from hopsworks_common.core import semantic_layer_text
from hopsworks_common.semantic_layer import SemanticQueryResult


STATEMENT = (
    "SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1"
)
REVENUE = {
    "name": "orders.revenue",
    "table": "orders",
    "field": "revenue",
    "label": "Revenue",
    "description": None,
    "datatype": "double",
    "expr": "SUM(amount)",
    "tags": {},
    "group_by": [],
}


@pytest.fixture
def sales():
    sp = mock.MagicMock(name="SemanticProject")
    sp.name = "sales"
    return sp


@pytest.fixture
def project(mocker, sales):
    project = mock.MagicMock(name="Project")
    api = project.get_semantic_layer_api.return_value
    api.get_project.side_effect = lambda name: sales if name == "sales" else None
    api.get_projects.return_value = [sales]
    mocker.patch("hopsworks.get_current_project", return_value=project)
    return project


def _by_name(tools):
    return {tool.__name__: tool for tool in tools}


def _refusal(code, status=400, error_msg="nope"):
    return SemanticLayerException(
        f"failed: {error_msg}", status_code=status, error_code=code, error_msg=error_msg
    )


def test_unbound_tools_take_the_semantic_project_and_can_list_them():
    tools = _by_name(semantic_tools())

    assert list(tools) == [
        "list_semantic_projects",
        "list_metrics",
        "get_semantic_catalog",
        "search_semantic_layer",
        "get_semantic_objects",
        "list_saved_queries",
        "query_semantic_layer",
        "run_saved_query",
        "get_compiled_sql",
    ]
    assert (
        "semantic_project"
        in inspect.signature(tools["query_semantic_layer"]).parameters
    )


def test_bound_tools_do_not_show_the_model_the_semantic_project():
    tools = _by_name(semantic_tools("plain", "sales"))

    assert "list_semantic_projects" not in tools
    for tool in tools.values():
        assert "semantic_project" not in inspect.signature(tool).parameters
        assert "semantic_project" not in tool.__annotations__
        assert "semantic_project:" not in tool.__doc__
    query = inspect.signature(tools["query_semantic_layer"])
    assert list(query.parameters) == ["sql", "limit"]
    # resolved types, not the strings of a module with postponed annotations
    assert query.parameters["sql"].annotation is str
    assert "sql: one SELECT statement" in tools["query_semantic_layer"].__doc__
    assert list(inspect.signature(tools["search_semantic_layer"]).parameters) == [
        "query",
        "types",
        "limit",
        "offset",
    ]


def test_include_registers_a_subset_and_refuses_an_unknown_name():
    tools = semantic_tools(
        "plain", "sales", include=("run_saved_query", "list_saved_queries")
    )

    assert [t.__name__ for t in tools] == ["list_saved_queries", "run_saved_query"]
    with pytest.raises(ValueError, match="compile_semantic_project"):
        semantic_tools(include=("compile_semantic_project",))
    with pytest.raises(ValueError, match="query_metrics"):
        semantic_tools(include=("query_metrics",))


def test_a_bound_query_runs_the_statement_and_returns_csv(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"country": ["SE", None], "revenue": [10.5, 2.0]}),
        sql="SELECT 1",
        build_id=13,
        stale=False,
    )
    query = _by_name(semantic_tools("plain", "sales"))["query_semantic_layer"]

    text = query(STATEMENT)

    assert text == "country,revenue\nSE,10.5\n,2.0\n"
    sales.execute.assert_called_once_with(
        STATEMENT, saved_query=None, dataframe_type="pandas", max_rows=100
    )


def test_a_saved_query_runs_by_name(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": [1.0]})
    )

    text = semantic.run_saved_query("sales", "revenue_by_country")

    assert text == "revenue\n1.0\n"
    sales.execute.assert_called_once_with(
        None, saved_query="revenue_by_country", dataframe_type="pandas", max_rows=100
    )


def test_the_limit_bounds_the_rows_the_gateway_returns_and_a_cut_says_so(
    project, sales
):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"n": range(2)}), truncated=True
    )

    rows, notes = semantic.split_notes(
        semantic.query_semantic_layer("sales", STATEMENT, limit=2)
    )

    assert sales.execute.call_args.kwargs["max_rows"] == 2
    assert rows == "n\n0\n1\n"
    assert len(notes) == 1 and "first 2 rows" in notes[0]


@pytest.mark.parametrize("limit", [0, -5, 1.5, True])
def test_a_limit_below_one_is_refused_before_the_query(project, sales, limit):
    text = semantic.query_semantic_layer("sales", STATEMENT, limit=limit)

    assert "limit must be a whole number of 1 or more" in text
    sales.execute.assert_not_called()


def test_an_answer_from_an_older_build_says_so(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": [1.0]}), stale=True
    )

    text = semantic.query_semantic_layer("sales", STATEMENT)

    assert text.startswith("revenue\n1.0\n\n" + semantic.NOTE_PREFIX)
    assert "older build answered" in text


def test_the_lists_are_the_csv_the_mcp_tools_serve(project, sales):
    sales.list_metrics.return_value = [REVENUE]
    sales.list_saved_queries.return_value = [
        {"name": "by_country", "columns": ["country", "revenue"], "sql": STATEMENT}
    ]
    sales.catalog.return_value = {
        "tables": [
            {
                "name": "orders",
                "type": "dataset",
                "fields": [
                    {"name": "customer", "kind": "relationship", "target": "customers"}
                ],
            }
        ]
    }

    assert semantic.list_metrics("sales").splitlines() == [
        "table,metric,label,description,datatype,expr,group_by,tags",
        "orders,revenue,Revenue,,double,SUM(amount),,",
    ]
    assert semantic.list_saved_queries("sales").splitlines()[1] == (
        f'by_country,,,country revenue,"{STATEMENT}"'
    )
    assert semantic.get_semantic_catalog("sales", table="orders").splitlines() == [
        "table,type,field,kind,datatype,target,description",
        "orders,dataset,customer,relationship,,customers,",
    ]
    sales.catalog.assert_called_once_with(table="orders")


def test_search_notes_the_next_page(project, sales):
    sales.search.return_value = {
        "results": [
            {
                "id": "f:orders:revenue",
                "type": "Metric",
                "label": "Revenue",
                "description": "",
                "parent": "t:orders",
                "score": 2.0,
            }
        ],
        "total": 4,
        "next_offset": 1,
    }

    rows, notes = semantic.split_notes(
        semantic.search_semantic_layer("sales", "revenue", types=["Metric"], limit=1)
    )

    sales.search.assert_called_once_with("revenue", limit=1, offset=0, types=["Metric"])
    assert rows.splitlines()[1] == "f:orders:revenue,Metric,Revenue,,t:orders,2.0"
    assert notes == ["4 results match; ask again with offset 1 for the next ones."]


def test_get_semantic_objects_is_json(project, sales):
    objects = {"dataset:orders": {"id": "dataset:orders"}, "metric:x:y": None}
    sales.get_objects.return_value = objects

    text = semantic.get_semantic_objects("sales", ["dataset:orders", "metric:x:y"])

    assert json.loads(text) == objects
    sales.get_objects.assert_called_once_with(["dataset:orders", "metric:x:y"])


def test_the_compiled_sql_is_returned_without_running_the_query(project, sales):
    sales.sql.return_value = "SELECT sum(amount) FROM orders"

    sql = semantic.get_compiled_sql("sales", STATEMENT)

    assert sql == "SELECT sum(amount) FROM orders"
    sales.sql.assert_called_once_with(STATEMENT)
    sales.execute.assert_not_called()


def test_list_semantic_projects_says_which_answer_queries(project, sales):
    broken = mock.MagicMock()
    broken.name = "draft"
    broken.serving.side_effect = _refusal(
        "SEMANTIC_LAYER_NO_VALID_BUILD", 409, "no valid build"
    )
    project.get_semantic_layer_api.return_value.get_projects.return_value = [
        sales,
        broken,
    ]

    lines = semantic.list_semantic_projects().splitlines()

    assert lines == ["name,serving", "sales,yes", "draft,no valid build"]


def test_an_invalid_query_tells_the_model_how_to_fix_it(project, sales):
    sales.execute.side_effect = _refusal(
        "SEMANTIC_LAYER_INVALID_QUERY", error_msg="Unknown column 'country'."
    )

    text = semantic.query_semantic_layer(
        "sales", "SELECT country, AGG(revenue) FROM orders GROUP BY 1"
    )

    assert "Unknown column 'country'." in text
    assert "get_semantic_catalog" in text


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (_refusal("SEMANTIC_LAYER_NO_VALID_BUILD", 409), "no valid build"),
        (_refusal(None, 403, "needs the TRINO scope"), "not allowed"),
        (
            _refusal("SEMANTIC_LAYER_EXECUTION_FAILED", 502, "Trino said no"),
            "Trino said no",
        ),
        (
            _refusal("SEMANTIC_LAYER_NOT_FOUND", 404, "no saved query named 'x'"),
            "list_saved_queries",
        ),
        (RuntimeError("connection reset"), "connection reset"),
    ],
)
def test_a_failure_is_a_sentence_not_an_exception(project, sales, error, expected):
    sales.execute.side_effect = error

    text = semantic.query_semantic_layer("sales", STATEMENT)

    assert expected in text


def test_an_unknown_semantic_project_is_not_retried(project):
    text = semantic.list_metrics("marketing")

    assert "no semantic project named 'marketing'" in text
    assert "do not retry" in text


def test_the_project_is_logged_in_as_the_deployment_when_nothing_is_connected(
    mocker, sales
):
    project = mock.MagicMock()
    project.get_semantic_layer_api.return_value.get_project.return_value = sales
    sales.list_metrics.return_value = []
    mocker.patch("hopsworks.get_current_project", side_effect=RuntimeError("no login"))
    login = mocker.patch("hopsworks.login", return_value=project)

    assert semantic.list_metrics("sales") == (
        "table,metric,label,description,datatype,expr,group_by,tags\n"
    )
    login.assert_called_once_with()


@pytest.fixture
def spans(monkeypatch):
    """Finished spans of a tracer provider that is the global one for the test."""
    pytest.importorskip("opentelemetry.sdk")
    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
        InMemorySpanExporter,
    )

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(trace, "get_tracer", lambda name: provider.get_tracer(name))
    return SimpleNamespace(provider=provider, finished=exporter.get_finished_spans)


def test_each_query_is_recorded_on_a_span_of_its_own(project, sales, spans):
    """Two queries in one turn: neither's SQL or cache outcome ends up on the other, or on the turn."""
    sales.execute.side_effect = [
        SemanticQueryResult(
            rows=pd.DataFrame({"revenue": [1.0]}),
            sql="SELECT 1",
            build_id=13,
            stale=False,
            cache="bypass",
        ),
        SemanticQueryResult(
            rows=pd.DataFrame({"orders": [2]}),
            sql="SELECT 2",
            build_id=None,
            stale=False,
            cache="hit",
        ),
    ]

    with spans.provider.get_tracer("test").start_as_current_span("turn"):
        semantic.query_semantic_layer("sales", "SELECT AGG(revenue) FROM orders")
        semantic.run_saved_query("sales", "order_count")

    first, second, turn = spans.finished()
    assert first.name == second.name == conventions.SEMANTIC_QUERY_SPAN
    assert first.parent.span_id == second.parent.span_id == turn.context.span_id
    assert first.attributes[conventions.SEMANTIC_PROJECT] == "sales"
    assert first.attributes[conventions.SEMANTIC_SQL] == "SELECT 1"
    assert first.attributes[conventions.SEMANTIC_CACHE] == "bypass"
    assert first.attributes[conventions.SEMANTIC_BUILD_ID] == 13
    assert second.attributes[conventions.SEMANTIC_SQL] == "SELECT 2"
    assert second.attributes[conventions.SEMANTIC_CACHE] == "hit"
    assert conventions.SEMANTIC_BUILD_ID not in second.attributes
    assert not [key for key in turn.attributes if key.startswith("hopsworks.semantic")]


def test_queries_through_the_langgraph_wrapper_get_their_own_spans(
    project, sales, spans
):
    pytest.importorskip("langchain_core")
    sales.execute.side_effect = [
        SemanticQueryResult(rows=pd.DataFrame({"revenue": [1.0]}), sql="SELECT 1"),
        SemanticQueryResult(rows=pd.DataFrame({"orders": [2]}), sql="SELECT 2"),
    ]
    query = {t.name: t for t in semantic_tools("langgraph", "sales")}[
        "query_semantic_layer"
    ]

    with spans.provider.get_tracer("test").start_as_current_span("turn"):
        query.invoke({"sql": "SELECT AGG(revenue) FROM orders"})
        query.invoke({"sql": "SELECT AGG(order_count) FROM orders"})

    recorded = [
        span.attributes[conventions.SEMANTIC_SQL]
        for span in spans.finished()
        if span.name == conventions.SEMANTIC_QUERY_SPAN
    ]
    assert recorded == ["SELECT 1", "SELECT 2"]


def test_a_refused_query_ends_its_span_as_an_error(project, sales, spans):
    sales.execute.side_effect = _refusal("SEMANTIC_LAYER_INVALID_QUERY")

    text = semantic.query_semantic_layer("sales", STATEMENT)

    (span,) = spans.finished()
    assert "refused" in text
    assert span.status.status_code.name == "ERROR"


def test_a_result_at_the_row_limit_says_there_may_be_more(project, sales):
    """The gateway flags a result that exactly fills its limit too, so the note claims no missing rows."""
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": [1.0]}), truncated=True
    )

    text = semantic.query_semantic_layer("sales", STATEMENT)

    rows, notes = semantic.split_notes(text)
    assert rows == "revenue\n1.0\n"
    assert len(notes) == 1
    assert "there may be more rows" in notes[0]
    assert "missing" not in notes[0]


def test_a_cell_that_starts_like_a_note_stays_a_row(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"country": ["SE", "Note: unknown"], "revenue": [2.0, 1.0]}),
        stale=True,
    )

    rows, notes = semantic.split_notes(
        semantic.query_semantic_layer("sales", STATEMENT)
    )

    assert rows == "country,revenue\nSE,2.0\nNote: unknown,1.0\n"
    assert len(notes) == 1 and "older build" in notes[0]


def test_an_answer_without_notes_is_returned_whole(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"country": ["Note: unknown"], "revenue": [1.0]})
    )

    text = semantic.query_semantic_layer("sales", STATEMENT)

    assert semantic.split_notes(text) == (text, [])
    # a blank line inside a quoted cell is part of a row, not the end of the rows
    quoted = 'name,description\nrevenue,"first\n\nNote: second"\n'
    assert semantic.split_notes(quoted) == (quoted, [])
    # and so is a row of one empty cell
    assert semantic.split_notes('revenue\n""\n1.0\n') == ('revenue\n""\n1.0\n', [])


def test_an_answer_cut_before_its_first_row_says_it_was_cut(
    project, sales, monkeypatch
):
    monkeypatch.setattr(semantic_layer_text, "MAX_RESPONSE_CHARS", 40)
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"country": ["x" * 100], "revenue": [1.0]})
    )

    rows, notes = semantic.split_notes(
        semantic.query_semantic_layer("sales", STATEMENT)
    )

    assert rows == "country,revenue\n"
    assert len(notes) == 1 and notes[0].startswith("the answer was cut at 40")


def test_a_list_that_was_cut_says_so_in_a_note(project, sales, monkeypatch):
    monkeypatch.setattr(semantic_layer_text, "MAX_RESPONSE_CHARS", 120)
    sales.list_metrics.return_value = [
        {**REVENUE, "name": f"orders.metric_{i}", "field": f"metric_{i}"}
        for i in range(10)
    ]

    rows, notes = semantic.split_notes(semantic.list_metrics("sales"))

    assert rows.startswith(
        "table,metric,label,description,datatype,expr,group_by,tags\norders,metric_0,"
    )
    assert "... cut at" not in rows
    assert len(notes) == 1 and "was cut" in notes[0]


def _rest_error(status, body):
    from hopsworks_common.client.exceptions import RestAPIError

    response = mock.Mock(status_code=status, reason="refused", content=b"raw body")
    response.json.return_value = body
    return RestAPIError("https://hopsworks.example/api/project/1/semantic", response)


@pytest.mark.parametrize(
    ("status", "body", "expected"),
    [
        (
            404,
            {"errorCode": 120001, "errorMsg": "The semantic layer is disabled"},
            "not available",
        ),
        (403, {"errorCode": 200003, "usrMsg": "No TRINO scope"}, "not allowed"),
        (401, "not json", "not allowed"),
    ],
)
def test_a_refused_project_lookup_is_a_sentence_not_a_diagnostic(
    project, status, body, expected
):
    """The lookup goes through the REST client, whose error keeps its status on the response."""
    api = project.get_semantic_layer_api.return_value
    api.get_project.side_effect = _rest_error(status, body)

    text = semantic.list_metrics("sales")

    assert expected in text
    assert "do not retry" in text
    assert "https://" not in text and "raw body" not in text and "HTTP code" not in text


def test_include_may_be_an_iterator(project):
    tools = semantic_tools("plain", "sales", include=iter(["query_semantic_layer"]))

    assert [t.__name__ for t in tools] == ["query_semantic_layer"]


def test_list_metrics_filters_by_tag(project, sales):
    sales.list_metrics.return_value = []

    semantic.list_metrics("sales", tag=["certified"])
    bound = {t.__name__: t for t in semantic_tools("plain", "sales")}["list_metrics"]
    bound(tag=["certified"])

    assert sales.list_metrics.call_args_list == [
        mock.call(tags=["certified"], as_member=None),
        mock.call(tags=["certified"], as_member=None),
    ]


def test_langgraph_tools_have_the_bound_schema():
    pytest.importorskip("langchain_core")

    tools = {t.name: t for t in semantic_tools("langgraph", "sales")}

    properties = tools["query_semantic_layer"].args
    assert "semantic_project" not in properties
    assert set(properties) == {"sql", "limit"}


def test_claude_tools_describe_lists_and_leave_optional_arguments_optional():
    pytest.importorskip("claude_agent_sdk")

    tools = {t.name: t for t in semantic_tools("claude_agents", "sales")}

    query = tools["query_semantic_layer"].input_schema
    assert query["required"] == ["sql"]
    assert set(query["properties"]) == {"sql", "limit"}
    objects = tools["get_semantic_objects"].input_schema
    assert objects["properties"]["ids"] == {
        "type": "array",
        "items": {"type": "string"},
    }
    assert objects["required"] == ["ids"]


def test_a_claude_tool_runs_off_the_event_loop_with_its_defaults(project, sales):
    pytest.importorskip("claude_agent_sdk")
    import asyncio

    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": range(100)}), truncated=True
    )
    tools = {t.name: t for t in semantic_tools("claude_agents", "sales")}

    result = asyncio.run(tools["query_semantic_layer"].handler({"sql": STATEMENT}))

    assert sales.execute.call_args.kwargs["max_rows"] == 100
    text = result["content"][0]["text"]
    rows, notes = semantic.split_notes(text)
    assert len(rows.splitlines()) == 101
    assert "these are the first 100" in notes[0]


def test_the_memory_tools_keep_their_scope_optional_for_claude():
    pytest.importorskip("claude_agent_sdk")
    from hopsworks_agents.protocol import memory_tools

    tools = {t.name: t for t in memory_tools("claude_agents")}

    assert tools["remember"].input_schema == {
        "type": "object",
        "properties": {
            "key": {"type": "string"},
            "value": {"type": "string"},
            "scope": {"type": "string"},
        },
        "required": ["key", "value"],
    }
