"""CliRunner tests for ``hops semantic`` output paths beyond test_semantic, with real SDK value objects."""

from __future__ import annotations

import json
import time
from unittest import mock

import pandas as pd
import pytest
from hopsworks.cli.commands import semantic
from hopsworks_common.client.exceptions import SemanticLayerException
from hopsworks_common.core.semantic_layer_api import SemanticLayerApi
from hopsworks_common.semantic_layer import (
    SemanticBuild,
    SemanticExport,
    SemanticProject,
    SemanticServing,
)

from tests.cli.helpers import invoke, set_outcome


def _project(**kwargs):
    fields = {
        "id": 5,
        "name": "sales",
        "root_path": "/Projects/demo/Resources/semantic/sales",
        "deployment_mode": "FOLLOW",
        "current_build_id": 12,
    }
    return SemanticProject(**{**fields, **kwargs})


def _metric(table, field):
    return {
        "name": f"{table}.{field}",
        "table": table,
        "field": field,
        "label": None,
        "description": None,
        "datatype": None,
        "expr": None,
        "tags": {},
    }


@pytest.fixture
def sl(mock_project):
    api = mock.Mock(spec=SemanticLayerApi)
    mock_project.get_semantic_layer_api.return_value = api
    return api


@pytest.fixture
def sales(sl):
    """The semantic project ``sales``, its SDK calls stubbed one by one with ``stub``."""
    sp = _project()
    sl.get_project.return_value = sp
    return sp


def stub(monkeypatch, sp, **methods):
    """Replace the named methods of `sp`, each by a Mock returning the given value."""
    mocks = {}
    for name, value in methods.items():
        mocks[name] = mock.Mock(return_value=value)
        monkeypatch.setattr(sp, name, mocks[name])
    return mocks


# region Projects


def test_list_json_prints_each_project(sl):
    sl.get_projects.return_value = [_project(), _project(id=6, name="ops")]
    result = invoke("--json", "semantic", "list")
    assert result.exit_code == 0, result.output
    assert [p["name"] for p in json.loads(result.stdout)] == ["sales", "ops"]


def test_list_table_has_no_format_column(sl):
    sl.get_projects.return_value = [_project()]
    result = invoke("semantic", "list")
    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines()[0].split() == [
        "NAME",
        "ID",
        "MODE",
        "CURRENT",
        "BUILD",
        "LATEST",
        "BUILD",
        "ROOT",
        "PATH",
    ]


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [([], "Created semantic project sales (id=5)"), (["--json"], '"id": 5')],
)
def test_create_reports_the_project(sl, json_args, expected):
    sl.create_project.return_value = _project()
    result = invoke(*json_args, "semantic", "create", "sales", "--path", "x")
    assert result.exit_code == 0, result.output
    sl.create_project.assert_called_once_with(
        "sales", "x", git_repository_id=None, deployment_mode="FOLLOW"
    )
    assert expected in result.output


@pytest.mark.parametrize(
    ("args", "stdin", "expected"),
    [
        ([], "y\n", "Deleted semantic project sales."),
        (["--json"], None, '"deleted": "sales"'),
    ],
)
def test_delete_asks_unless_json(sl, args, stdin, expected):
    result = invoke(*args, "semantic", "delete", "sales", input=stdin)
    assert result.exit_code == 0, result.output
    sl.delete_project.assert_called_once_with("sales")
    assert expected in result.output


def test_delete_declined_keeps_the_project(sl):
    result = invoke("semantic", "delete", "sales", input="n\n")
    assert result.exit_code == 1
    sl.delete_project.assert_not_called()


@pytest.mark.parametrize(
    ("serving", "expected"),
    [
        (
            SemanticServing(build_id=12, session_seconds=60),
            {"build_id": 12, "stale": False, "session_seconds": 60},
        ),
        (SemanticLayerException("no build"), None),
    ],
)
def test_show_json_has_tags_and_serving(sales, monkeypatch, serving, expected):
    stub(monkeypatch, sales, get_tags={"owner_team": "growth"}, serving=None)
    set_outcome(sales.serving, serving)
    result = invoke("--json", "semantic", "show", "sales")
    assert result.exit_code == 0, result.output
    shown = json.loads(result.stdout)
    assert shown["name"] == "sales"
    assert shown["tags"] == {"owner_team": "growth"}
    assert shown["serving"] == expected


def test_show_marks_a_stale_serving_build(sales, monkeypatch):
    stub(
        monkeypatch,
        sales,
        get_tags={},
        serving=SemanticServing(build_id=12, stale=True),
    )
    result = invoke("semantic", "show", "sales")
    assert result.exit_code == 0, result.output
    assert "build 12 (stale: the newest compile is invalid or running)" in result.output


@pytest.mark.parametrize(
    ("args", "recompiles"),
    [(["--mode", "pinned"], False), (["--path", "Resources/semantic/v2"], True)],
)
def test_update_says_whether_it_compiles_again(sales, monkeypatch, args, recompiles):
    updated = _project(deployment_mode="PINNED")
    mocks = stub(monkeypatch, sales, update=updated)
    result = invoke("semantic", "update", "sales", *args)
    assert result.exit_code == 0, result.output
    assert "Updated semantic project sales" in result.output
    assert ("It compiles again" in result.output) is recompiles
    assert set(mocks["update"].call_args.kwargs) == {"root_path", "deployment_mode"}


def test_update_json_prints_the_project(sales, monkeypatch):
    stub(monkeypatch, sales, update=_project(deployment_mode="PINNED"))
    result = invoke("--json", "semantic", "update", "sales", "--mode", "PINNED")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["deployment_mode"] == "PINNED"


# region Tags


def test_tag_set_json_prints_the_parsed_value(sales, monkeypatch):
    mocks = stub(monkeypatch, sales, add_tag=None)
    result = invoke("--json", "semantic", "tag", "set", "sales", "team", '{"a": 1}')
    assert result.exit_code == 0, result.output
    mocks["add_tag"].assert_called_once_with("team", {"a": 1})
    assert json.loads(result.stdout) == {"name": "team", "value": {"a": 1}}


def test_tag_delete_json_names_the_tag(sales, monkeypatch):
    mocks = stub(monkeypatch, sales, delete_tag=None)
    result = invoke("--json", "semantic", "tag", "delete", "sales", "team")
    assert result.exit_code == 0, result.output
    mocks["delete_tag"].assert_called_once_with("team")
    assert json.loads(result.stdout) == {"deleted": "team"}


# region Builds


def test_builds_json_marks_the_current_build(sales, monkeypatch):
    stub(
        monkeypatch,
        sales,
        get_builds=[
            SemanticBuild(id=13, status="INVALID"),
            SemanticBuild(id=12, status="VALID"),
        ],
    )
    result = invoke("--json", "semantic", "builds", "sales")
    assert result.exit_code == 0, result.output
    assert [(b["id"], b["current"]) for b in json.loads(result.stdout)] == [
        (13, False),
        (12, True),
    ]


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [
        ([], "Build 14 now answers queries on sales."),
        (["--json"], '"current_build_id": 14'),
    ],
)
def test_promote_reports_the_served_build(sales, monkeypatch, json_args, expected):
    mocks = stub(monkeypatch, sales, promote=_project(current_build_id=14))
    result = invoke(*json_args, "semantic", "promote", "sales", "14")
    assert result.exit_code == 0, result.output
    mocks["promote"].assert_called_once_with(14)
    assert expected in result.output


def test_builds_table_marks_the_current_build(sales, monkeypatch):
    stub(
        monkeypatch,
        sales,
        get_builds=[
            SemanticBuild(id=13, status="INVALID", error_count=2),
            SemanticBuild(id=12, status="VALID", git_commit="abc123"),
        ],
    )
    result = invoke("semantic", "builds", "sales")
    assert result.exit_code == 0, result.output
    rows = [line.split() for line in result.output.splitlines()[2:]]
    assert rows[0][:3] == ["13", "INVALID", "-"]
    assert rows[1][:4] == ["12", "VALID", "*", "abc123"]


# region Discovery and queries


@pytest.mark.parametrize(
    "command", ["dimensions", "entities", "dimension-values", "time-spine"]
)
def test_there_is_no_dimension_entity_or_time_spine_command(sl, command):
    result = invoke("semantic", command, "sales")
    assert result.exit_code == 2
    assert "No such command" in result.output


def test_sql_json_wraps_the_statement(sales, monkeypatch):
    mocks = stub(monkeypatch, sales, sql="SELECT 1")
    result = invoke(
        "--json", "semantic", "sql", "sales", "SELECT AGG(revenue) FROM orders"
    )
    assert result.exit_code == 0, result.output
    mocks["sql"].assert_called_once_with(sql="SELECT AGG(revenue) FROM orders")
    assert json.loads(result.stdout) == {"sql": "SELECT 1"}


def test_search_without_a_next_page_says_nothing_more(sales, monkeypatch):
    stub(
        monkeypatch,
        sales,
        search={"results": [], "total": 0, "next_offset": None},
    )
    result = invoke("semantic", "search", "sales", "nothing")
    assert result.exit_code == 0, result.output
    assert "--offset" not in result.stderr


def test_objects_in_json_mode_print_the_same_definitions(sales, monkeypatch):
    objects = {"dataset:orders": {"name": "orders", "primary_key": ["order_id"]}}
    stub(monkeypatch, sales, get_objects=objects)
    result = invoke("--json", "semantic", "objects", "sales", "dataset:orders")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == objects


# region History


@pytest.mark.parametrize(
    ("request_", "shown"),
    [
        ("not a dict", "not a dict"),
        ({"savedQuery": "revenue_by_country"}, "saved query revenue_by_country"),
        (
            {"sql": "SELECT AGG(revenue)\n\tFROM orders"},
            "SELECT AGG(revenue) FROM orders",
        ),
        ({"sql": "  "}, "-"),
        ({}, "-"),
        (None, "-"),
    ],
)
def test_history_summarizes_each_request(sales, monkeypatch, request_, shown):
    frame = pd.DataFrame(
        [
            {
                "started_at": None,
                "finished_at": None,
                "user": None,
                "surface": "REST",
                "status": "SUCCEEDED",
                "duration_ms": 5,
                "rows": 1,
                "cache": "miss",
                "request": request_,
                "error": None,
            }
        ]
    )
    stub(monkeypatch, sales, query_history=frame)
    result = invoke("semantic", "history", "sales")
    assert result.exit_code == 0, result.output
    assert shown in result.output.splitlines()[2]


# region Exports


@pytest.mark.parametrize(
    ("outcome", "shown"),
    [
        (
            {"last_status": "SUCCEEDED", "last_rows": 123},
            "Export daily SUCCEEDED: 123 rows.",
        ),
        (
            {"last_status": "FAILED", "last_message": "boom"},
            "Export daily FAILED: - rows. boom",
        ),
    ],
    ids=["succeeded", "failed"],
)
def test_export_run_with_wait_prints_the_outcome(sales, monkeypatch, outcome, shown):
    export = SemanticExport(name="daily", **outcome)
    other = SemanticExport(name="weekly")
    execution = mock.Mock(id=77, state="FINISHED")
    stub(monkeypatch, sales, run_export=execution, exports=[other, export])
    result = invoke("semantic", "export", "run", "sales", "daily", "--wait")
    assert result.exit_code == 0, result.output
    assert shown in result.output


# region Test


def test_test_polls_until_the_gateway_serves_the_new_build(sales, monkeypatch):
    sleep = mock.Mock()
    # Only the command's clock: patching time.sleep would also count the sleeps of other threads.
    monkeypatch.setattr(semantic, "time", mock.Mock(wraps=time, sleep=sleep))
    stub(
        monkeypatch,
        sales,
        compile=SemanticBuild(id=12, status="VALID"),
        serving=None,
        list_metrics=[_metric("orders", "revenue")],
        list_saved_queries=[],
        query=[{"revenue": 1}],
    )
    sales.serving.side_effect = [
        SemanticServing(build_id=11),
        SemanticServing(build_id=12),
    ]
    result = invoke("semantic", "test", "sales")
    assert result.exit_code == 0, result.output
    sleep.assert_called_once_with(semantic._SERVING_POLL_SECONDS)
    assert "1 of 1 metrics ran" in result.output


def test_test_table_names_failed_metrics_and_exits_one(sales, monkeypatch):
    stub(
        monkeypatch,
        sales,
        list_metrics=[_metric("orders", "revenue"), _metric("orders", "bad")],
        list_saved_queries=[{"name": "by_country"}],
        query=None,
        sql="SELECT 1",
    )

    def answer(statement, **_):
        # The statement of both fails on the bad one, and so does its own.
        if "bad" in statement:
            raise SemanticLayerException("failed", error_msg="cannot aggregate varchar")
        return [{"revenue": 1}]

    sales.query.side_effect = answer
    result = invoke("semantic", "test", "sales", "--no-compile")
    assert result.exit_code == 1
    rows = [line.split() for line in result.stdout.splitlines()[2:]]
    assert rows == [
        ["orders.revenue", "metric", "PASS"],
        ["orders.bad", "metric", "FAIL", "cannot", "aggregate", "varchar"],
        ["by_country", "saved", "query", "PASS"],
    ]
    assert "1 of 2 metrics ran, 1 of 1 saved queries compiled" in result.stderr


def test_test_of_saved_queries_alone(sales, monkeypatch):
    mocks = stub(
        monkeypatch,
        sales,
        list_metrics=[],
        list_saved_queries=[{"name": "by_country"}],
        sql="SELECT 1",
        query=None,
    )
    result = invoke("semantic", "test", "sales", "--no-compile")
    assert result.exit_code == 0, result.output
    mocks["query"].assert_not_called()
    assert "1 of 1 saved queries compiled" in result.stderr
    assert "metrics ran" not in result.stderr
