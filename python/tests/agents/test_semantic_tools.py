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
from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest
from hopsworks_agents.protocol import conventions, semantic, semantic_tools
from hopsworks_common.client.exceptions import SemanticLayerException
from hopsworks_common.core import semantic_layer_text
from hopsworks_common.semantic_layer import (
    SemanticGroupBy,
    SemanticMetric,
    SemanticQueryResult,
    SemanticSavedQuery,
)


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
        "get_dimensions",
        "get_entities",
        "get_dimension_values",
        "list_saved_queries",
        "query_metrics",
        "query_saved_query",
        "get_metrics_compiled_sql",
    ]
    assert "semantic_project" in inspect.signature(tools["query_metrics"]).parameters


def test_bound_tools_do_not_show_the_model_the_semantic_project():
    tools = _by_name(semantic_tools("plain", "sales"))

    assert "list_semantic_projects" not in tools
    for tool in tools.values():
        assert "semantic_project" not in inspect.signature(tool).parameters
        assert "semantic_project" not in tool.__annotations__
        assert "semantic_project:" not in tool.__doc__
    query = inspect.signature(tools["query_metrics"])
    assert list(query.parameters) == [
        "metrics",
        "group_by",
        "where",
        "order_by",
        "limit",
    ]
    # resolved types, not the strings of a module with postponed annotations
    assert query.parameters["metrics"].annotation == list[str]
    assert "metrics: metric names" in tools["query_metrics"].__doc__


def test_include_registers_a_subset_and_refuses_an_unknown_name():
    tools = semantic_tools(
        "plain", "sales", include=("query_saved_query", "list_saved_queries")
    )

    assert [t.__name__ for t in tools] == ["list_saved_queries", "query_saved_query"]
    with pytest.raises(ValueError, match="compile_semantic_project"):
        semantic_tools(include=("compile_semantic_project",))


def test_a_bound_query_runs_on_its_semantic_project_and_returns_csv(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"customer__country": ["SE", None], "revenue": [10.5, 2.0]}),
        sql="SELECT 1",
        build_id=13,
        stale=False,
    )
    query_metrics = _by_name(semantic_tools("plain", "sales"))["query_metrics"]

    text = query_metrics(["revenue"], group_by=["customer__country"])

    assert text == "customer__country,revenue\nSE,10.5\n,2.0\n"
    sales.execute.assert_called_once_with(
        dataframe_type="pandas",
        metrics=["revenue"],
        group_by=["customer__country"],
        where=None,
        order_by=None,
        limit=100,
    )


def test_a_saved_query_keeps_its_own_group_bys_unless_given_others(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": [1.0]})
    )

    semantic.query_saved_query("sales", "revenue_by_country", group_by=[])

    assert sales.execute.call_args.kwargs == {
        "dataframe_type": "pandas",
        "saved_query": "revenue_by_country",
        "group_by": [],
        "where": None,
        "limit": 100,
    }


def test_an_answer_from_an_older_build_says_so(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": [1.0]}), stale=True
    )

    text = semantic.query_metrics("sales", ["revenue"])

    assert text.startswith("revenue\n1.0\n\n" + semantic.NOTE_PREFIX)
    assert "older build answered" in text


def test_the_lists_are_the_csv_the_mcp_tools_serve(project, sales):
    sales.list_metrics.return_value = [
        SemanticMetric(name="revenue", type="simple", label="Revenue")
    ]
    sales.list_saved_queries.return_value = [
        SemanticSavedQuery(
            name="by_country", metrics=["revenue"], group_by=["customer__country"]
        )
    ]
    sales.dimensions.return_value = [
        SemanticGroupBy(
            name="customer__country", type="categorical", entity_path=["customer"]
        )
    ]
    sales.dimension_values.return_value = ["SE", "NO"]

    assert semantic.list_metrics("sales").splitlines() == [
        "name,type,label,description,tags",
        "revenue,simple,Revenue,,",
    ]
    assert semantic.list_saved_queries("sales").splitlines()[1] == (
        "by_country,,,revenue,customer__country"
    )
    assert (
        semantic.get_dimensions("sales", ["revenue"])
        .splitlines()[1]
        .startswith("customer__country,categorical,")
    )
    assert semantic.get_dimension_values("sales", "customer__country") == (
        "customer__country\nSE\nNO\n"
    )
    sales.dimension_values.assert_called_once_with(
        "customer__country", metrics=None, limit=100
    )


def test_the_compiled_sql_is_returned_without_running_the_query(project, sales):
    sales.sql.return_value = "SELECT sum(amount) FROM orders"

    sql = semantic.get_metrics_compiled_sql("sales", ["revenue"], limit=5)

    assert sql == "SELECT sum(amount) FROM orders"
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
        "SEMANTIC_LAYER_INVALID_QUERY", error_msg="Unknown group-by 'country'."
    )

    text = semantic.query_metrics("sales", ["revenue"], group_by=["country"])

    assert "Unknown group-by 'country'." in text
    assert "get_dimensions" in text


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (_refusal("SEMANTIC_LAYER_NO_VALID_BUILD", 409), "no valid build"),
        (_refusal(None, 403, "needs the TRINO scope"), "not allowed"),
        (
            _refusal("SEMANTIC_LAYER_EXECUTION_FAILED", 502, "Trino said no"),
            "Trino said no",
        ),
        (RuntimeError("connection reset"), "connection reset"),
    ],
)
def test_a_failure_is_a_sentence_not_an_exception(project, sales, error, expected):
    sales.execute.side_effect = error

    text = semantic.query_metrics("sales", ["revenue"])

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

    assert semantic.list_metrics("sales") == "name,type,label,description,tags\n"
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
    """Two queries in one turn: neither's SQL or export source ends up on the other, or on the turn."""
    sales.execute.side_effect = [
        SemanticQueryResult(
            rows=pd.DataFrame({"revenue": [1.0]}),
            sql="SELECT 1",
            build_id=13,
            stale=False,
            cache="bypass",
            served_from="export:daily_revenue",
        ),
        SemanticQueryResult(
            rows=pd.DataFrame({"orders": [2]}),
            sql="SELECT 2",
            build_id=13,
            stale=False,
            cache="hit",
            served_from=None,
        ),
    ]

    with spans.provider.get_tracer("test").start_as_current_span("turn"):
        semantic.query_metrics("sales", ["revenue"])
        semantic.query_metrics("sales", ["orders"])

    first, second, turn = spans.finished()
    assert first.name == second.name == conventions.SEMANTIC_QUERY_SPAN
    assert first.parent.span_id == second.parent.span_id == turn.context.span_id
    assert first.attributes[conventions.SEMANTIC_PROJECT] == "sales"
    assert first.attributes[conventions.SEMANTIC_SQL] == "SELECT 1"
    assert first.attributes[conventions.SEMANTIC_SERVED_FROM] == "export:daily_revenue"
    assert first.attributes[conventions.SEMANTIC_BUILD_ID] == 13
    assert second.attributes[conventions.SEMANTIC_SQL] == "SELECT 2"
    assert second.attributes[conventions.SEMANTIC_CACHE] == "hit"
    assert conventions.SEMANTIC_SERVED_FROM not in second.attributes
    assert not [key for key in turn.attributes if key.startswith("hopsworks.semantic")]


def test_queries_through_the_langgraph_wrapper_get_their_own_spans(
    project, sales, spans
):
    pytest.importorskip("langchain_core")
    sales.execute.side_effect = [
        SemanticQueryResult(rows=pd.DataFrame({"revenue": [1.0]}), sql="SELECT 1"),
        SemanticQueryResult(rows=pd.DataFrame({"orders": [2]}), sql="SELECT 2"),
    ]
    query = {t.name: t for t in semantic_tools("langgraph", "sales")}["query_metrics"]

    with spans.provider.get_tracer("test").start_as_current_span("turn"):
        query.invoke({"metrics": ["revenue"]})
        query.invoke({"metrics": ["orders"]})

    recorded = [
        span.attributes[conventions.SEMANTIC_SQL]
        for span in spans.finished()
        if span.name == conventions.SEMANTIC_QUERY_SPAN
    ]
    assert recorded == ["SELECT 1", "SELECT 2"]


def test_a_refused_query_ends_its_span_as_an_error(project, sales, spans):
    sales.execute.side_effect = _refusal("SEMANTIC_LAYER_INVALID_QUERY")

    text = semantic.query_metrics("sales", ["revenue"])

    (span,) = spans.finished()
    assert "refused" in text
    assert span.status.status_code.name == "ERROR"


def test_a_result_at_the_row_limit_says_there_may_be_more(project, sales):
    """The gateway flags a result that exactly fills its limit too, so the note claims no missing rows."""
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": [1.0]}), truncated=True
    )

    text = semantic.query_metrics("sales", ["revenue"])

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

    rows, notes = semantic.split_notes(semantic.query_metrics("sales", ["revenue"]))

    assert rows == "country,revenue\nSE,2.0\nNote: unknown,1.0\n"
    assert len(notes) == 1 and "older build" in notes[0]


def test_an_answer_without_notes_is_returned_whole(project, sales):
    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"country": ["Note: unknown"], "revenue": [1.0]})
    )

    text = semantic.query_metrics("sales", ["revenue"])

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

    rows, notes = semantic.split_notes(semantic.query_metrics("sales", ["revenue"]))

    assert rows == "country,revenue\n"
    assert len(notes) == 1 and notes[0].startswith("the answer was cut at 40")


def test_a_list_that_was_cut_says_so_in_a_note(project, sales, monkeypatch):
    monkeypatch.setattr(semantic_layer_text, "MAX_RESPONSE_CHARS", 60)
    sales.list_metrics.return_value = [
        SimpleNamespace(
            name=f"metric_{i}", type="simple", label="", description="", tags=[]
        )
        for i in range(10)
    ]

    rows, notes = semantic.split_notes(semantic.list_metrics("sales"))

    assert rows.startswith("name,type,label,description,tags\nmetric_0,")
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
    tools = semantic_tools("plain", "sales", include=iter(["query_metrics"]))

    assert [t.__name__ for t in tools] == ["query_metrics"]


def test_list_metrics_filters_by_tag(project, sales):
    sales.list_metrics.return_value = []

    semantic.list_metrics("sales", tag=["certified"])
    bound = {t.__name__: t for t in semantic_tools("plain", "sales")}["list_metrics"]
    bound(tag=["certified"])

    assert sales.list_metrics.call_args_list == [
        mock.call(tag=["certified"]),
        mock.call(tag=["certified"]),
    ]


def test_langgraph_tools_have_the_bound_schema():
    pytest.importorskip("langchain_core")

    tools = {t.name: t for t in semantic_tools("langgraph", "sales")}

    properties = tools["query_metrics"].args
    assert "semantic_project" not in properties
    assert set(properties) == {"metrics", "group_by", "where", "order_by", "limit"}


def test_claude_tools_describe_lists_and_leave_optional_arguments_optional():
    pytest.importorskip("claude_agent_sdk")

    tools = {t.name: t for t in semantic_tools("claude_agents", "sales")}

    schema = tools["query_metrics"].input_schema
    assert schema["required"] == ["metrics"]
    assert schema["properties"]["metrics"] == {
        "type": "array",
        "items": {"type": "string"},
    }
    assert set(schema["properties"]) == {
        "metrics",
        "group_by",
        "where",
        "order_by",
        "limit",
    }


def test_a_claude_tool_runs_off_the_event_loop_with_its_defaults(project, sales):
    pytest.importorskip("claude_agent_sdk")
    import asyncio

    sales.execute.return_value = SemanticQueryResult(
        rows=pd.DataFrame({"revenue": [1.0]})
    )
    tools = {t.name: t for t in semantic_tools("claude_agents", "sales")}

    result = asyncio.run(tools["query_metrics"].handler({"metrics": ["revenue"]}))

    assert result == {"content": [{"type": "text", "text": "revenue\n1.0\n"}]}
    assert sales.execute.call_args.kwargs["limit"] == 100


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
