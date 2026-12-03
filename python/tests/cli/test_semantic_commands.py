"""CliRunner tests for ``hops semantic`` output paths beyond test_semantic, with real SDK value objects."""

from __future__ import annotations

import json
from unittest import mock

import pandas as pd
import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import semantic
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import SemanticLayerException
from hopsworks_common.core.semantic_layer_api import SemanticLayerApi
from hopsworks_common.semantic_layer import (
    SemanticBuild,
    SemanticExport,
    SemanticGroupBy,
    SemanticMetric,
    SemanticProject,
    SemanticServing,
)


def _project(**kwargs):
    fields = {
        "id": 5,
        "name": "sales",
        "root_path": "/Projects/demo/Resources/semantic/sales",
        "format": "DBT",
        "deployment_mode": "FOLLOW",
        "current_build_id": 12,
    }
    return SemanticProject(**{**fields, **kwargs})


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


def _run(*args, stdin=None):
    return CliRunner().invoke(cli, list(args), input=stdin)


# region Projects


def test_list_json_prints_each_project(sl):
    sl.get_projects.return_value = [_project(), _project(id=6, name="ops")]
    result = _run("--json", "semantic", "list")
    assert result.exit_code == 0, result.output
    assert [p["name"] for p in json.loads(result.stdout)] == ["sales", "ops"]


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [([], "Created semantic project sales (id=5)"), (["--json"], '"id": 5')],
)
def test_create_reports_the_project(sl, json_args, expected):
    sl.create_project.return_value = _project()
    result = _run(*json_args, "semantic", "create", "sales", "--path", "x")
    assert result.exit_code == 0, result.output
    assert expected in result.output


@pytest.mark.parametrize(
    ("args", "stdin", "expected"),
    [
        ([], "y\n", "Deleted semantic project sales."),
        (["--json"], None, '"deleted": "sales"'),
    ],
)
def test_delete_asks_unless_json(sl, args, stdin, expected):
    result = _run(*args, "semantic", "delete", "sales", stdin=stdin)
    assert result.exit_code == 0, result.output
    sl.delete_project.assert_called_once_with("sales")
    assert expected in result.output


def test_delete_declined_keeps_the_project(sl):
    result = _run("semantic", "delete", "sales", stdin="n\n")
    assert result.exit_code == 1
    sl.delete_project.assert_not_called()


@pytest.mark.parametrize(
    ("serving", "expected"),
    [
        (SemanticServing(build_id=12), {"build_id": 12, "stale": False}),
        (SemanticLayerException("no build"), None),
    ],
)
def test_show_json_has_tags_and_serving(sales, monkeypatch, serving, expected):
    stub(monkeypatch, sales, get_tags={"owner_team": "growth"}, serving=None)
    if isinstance(serving, Exception):
        sales.serving.side_effect = serving
    else:
        sales.serving.return_value = serving
    result = _run("--json", "semantic", "show", "sales")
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
    result = _run("semantic", "show", "sales")
    assert result.exit_code == 0, result.output
    assert "build 12 (stale: the newest compile is invalid or running)" in result.output


@pytest.mark.parametrize(
    ("args", "recompiles"),
    [(["--mode", "pinned"], False), (["--format", "native"], True)],
)
def test_update_says_whether_it_compiles_again(sales, monkeypatch, args, recompiles):
    updated = _project(deployment_mode="PINNED")
    mocks = stub(monkeypatch, sales, update=updated)
    result = _run("semantic", "update", "sales", *args)
    assert result.exit_code == 0, result.output
    assert "Updated semantic project sales" in result.output
    assert ("It compiles again" in result.output) is recompiles
    assert mocks["update"].call_args.kwargs["root_path"] is None


def test_update_json_prints_the_project(sales, monkeypatch):
    stub(monkeypatch, sales, update=_project(deployment_mode="PINNED"))
    result = _run("--json", "semantic", "update", "sales", "--mode", "PINNED")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["deployment_mode"] == "PINNED"


# region Tags


def test_tag_set_json_prints_the_parsed_value(sales, monkeypatch):
    mocks = stub(monkeypatch, sales, add_tag=None)
    result = _run("--json", "semantic", "tag", "set", "sales", "team", '{"a": 1}')
    assert result.exit_code == 0, result.output
    mocks["add_tag"].assert_called_once_with("team", {"a": 1})
    assert json.loads(result.stdout) == {"name": "team", "value": {"a": 1}}


def test_tag_delete_json_names_the_tag(sales, monkeypatch):
    mocks = stub(monkeypatch, sales, delete_tag=None)
    result = _run("--json", "semantic", "tag", "delete", "sales", "team")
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
    result = _run("--json", "semantic", "builds", "sales")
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
    result = _run(*json_args, "semantic", "promote", "sales", "14")
    assert result.exit_code == 0, result.output
    mocks["promote"].assert_called_once_with(14)
    assert expected in result.output


# region Discovery


def test_dimensions_json(sales, monkeypatch):
    country = SemanticGroupBy(name="customer__country", type="CATEGORICAL")
    stub(monkeypatch, sales, dimensions=[country])
    result = _run("--json", "semantic", "dimensions", "sales")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)[0]["name"] == "customer__country"


@pytest.mark.parametrize(
    ("json_args", "check"),
    [
        ([], lambda out: "customer" in out and "The buyer" in out),
        (["--json"], lambda out: json.loads(out)[0]["type"] == "ENTITY"),
    ],
)
def test_entities_lists_the_join_keys(sales, monkeypatch, json_args, check):
    customer = SemanticGroupBy(
        name="customer", type="ENTITY", description="The buyer\nmore"
    )
    mocks = stub(monkeypatch, sales, entities=[customer])
    result = _run(*json_args, "semantic", "entities", "sales", "--metrics", "a,b")
    assert result.exit_code == 0, result.output
    mocks["entities"].assert_called_once_with(metrics=["a", "b"])
    assert check(result.stdout)


@pytest.mark.parametrize(
    ("json_args", "expected"),
    [([], "SE\n\nNO\n"), (["--json"], '[\n  "SE",\n  null,\n  "NO"\n]\n')],
)
def test_dimension_values_print_one_per_line_or_json(
    sales, monkeypatch, json_args, expected
):
    stub(monkeypatch, sales, dimension_values=["SE", None, "NO"])
    result = _run(*json_args, "semantic", "dimension-values", "sales", "c__country")
    assert result.exit_code == 0, result.output
    assert result.stdout == expected


def test_sql_json_wraps_the_statement(sales, monkeypatch):
    stub(monkeypatch, sales, sql="SELECT 1")
    result = _run("--json", "semantic", "sql", "sales", "--metrics", "revenue")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"sql": "SELECT 1"}


# region History


@pytest.mark.parametrize(
    ("request_", "shown"),
    [
        ("not a dict", "-"),
        (
            {"call": "dimensionValues", "args": {"group_by": "c__country"}},
            "values of c__country",
        ),
        (
            {"call": "dimensionValues", "args": {"groupBy": "c__city"}},
            "values of c__city",
        ),
        ({"savedQuery": "revenue_by_country"}, "saved query revenue_by_country"),
        (
            {"metrics": ["revenue"], "groupBy": ["order__status"]},
            "revenue by order__status",
        ),
        ({}, "-"),
    ],
)
def test_history_summarizes_each_request(sales, monkeypatch, request_, shown):
    frame = pd.DataFrame(
        [
            {
                "started_at": None,
                "finished_at": None,
                "user": None,
                "surface": "GRAPHQL",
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
    result = _run("semantic", "history", "sales")
    assert result.exit_code == 0, result.output
    assert shown in result.output.splitlines()[2]


# region Exports and connect


@pytest.mark.parametrize(
    ("rows", "shown"),
    [
        (123, "Export daily SUCCEEDED: 123 rows."),
        (None, "Export daily FAILED: - rows. boom"),
    ],
)
def test_export_run_with_wait_prints_the_outcome(sales, monkeypatch, rows, shown):
    export = SemanticExport(
        name="daily",
        last_status="SUCCEEDED" if rows else "FAILED",
        last_rows=rows,
        last_message=None if rows else "boom",
    )
    other = SemanticExport(name="weekly")
    execution = mock.Mock(id=77, state="FINISHED")
    stub(monkeypatch, sales, run_export=execution, exports=[other, export])
    result = _run("semantic", "export", "run", "sales", "daily", "--wait")
    assert result.exit_code == 0, result.output
    assert shown in result.output


def test_connect_without_a_ca_path_omits_the_certificate_line(sales, monkeypatch):
    info = {
        "environment_id": 7,
        "graphql_url": "https://g",
        "adbc_url": "grpc+tls://f:1",
        "jdbc_url": "jdbc:x",
        "env": {"DBT_SL_HOST": "h"},
        "ca_path": None,
    }
    stub(monkeypatch, sales, connection_info=info)
    result = _run("semantic", "connect", "sales")
    assert result.exit_code == 0, result.output
    assert result.stdout == "export DBT_SL_HOST=h\n"
    assert "CA certificate" not in result.stderr


# region Test


def test_test_polls_until_the_gateway_serves_the_new_build(sales, monkeypatch):
    sleep = mock.Mock()
    monkeypatch.setattr(semantic.time, "sleep", sleep)
    stub(
        monkeypatch,
        sales,
        compile=SemanticBuild(id=12, status="VALID"),
        serving=None,
        list_metrics=[SemanticMetric(name="revenue")],
        query=[{"revenue": 1}],
    )
    sales.serving.side_effect = [
        SemanticServing(build_id=11),
        SemanticServing(build_id=12),
    ]
    result = _run("semantic", "test", "sales")
    assert result.exit_code == 0, result.output
    sleep.assert_called_once_with(semantic._SERVING_POLL_SECONDS)
    assert "1 of 1 metrics ran" in result.output


def test_test_table_names_failed_metrics_and_exits_one(sales, monkeypatch):
    stub(
        monkeypatch,
        sales,
        list_metrics=[SemanticMetric(name="revenue"), SemanticMetric(name="bad")],
        query=None,
    )
    sales.query.side_effect = [
        [{"revenue": 1}],
        SemanticLayerException("failed", error_msg="cannot aggregate varchar"),
    ]
    result = _run("semantic", "test", "sales", "--no-compile")
    assert result.exit_code == 1
    assert "cannot aggregate varchar" in result.output
    assert "1 of 2 metrics ran" in result.output


def test_builds_table_marks_the_current_build(sales, monkeypatch):
    stub(
        monkeypatch,
        sales,
        get_builds=[
            SemanticBuild(id=13, status="INVALID", error_count=2),
            SemanticBuild(id=12, status="VALID", git_commit="abc123"),
        ],
    )
    result = _run("semantic", "builds", "sales")
    assert result.exit_code == 0, result.output
    rows = [line.split() for line in result.output.splitlines()[2:]]
    assert rows[0][:3] == ["13", "INVALID", "-"]
    assert rows[1][:4] == ["12", "VALID", "*", "abc123"]
