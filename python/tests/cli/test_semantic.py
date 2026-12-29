"""Tests for ``hops semantic``: argument parsing into SDK calls, output, and exit codes."""

from __future__ import annotations

import json
from unittest import mock

import pandas as pd
import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import (
    JobExecutionException,
    SemanticBuildException,
    SemanticLayerException,
)
from hopsworks_common.semantic_layer import (
    SemanticBuild,
    SemanticExport,
    SemanticIssue,
    SemanticProject,
    SemanticServing,
)


STATEMENT = (
    "SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1"
)


@pytest.fixture
def sl(mock_project):
    api = mock.MagicMock(name="SemanticLayerApi")
    mock_project.get_semantic_layer_api.return_value = api
    return api


@pytest.fixture
def sales(sl):
    sp = mock.MagicMock(name="SemanticProject")
    sp.name = "sales"
    sp.current_build_id = 12
    sl.get_project.return_value = sp
    return sp


def _run(*args):
    return CliRunner().invoke(cli, ["semantic", *args])


def _invalid_build():
    return SemanticBuild(
        id=13,
        status="INVALID",
        error_count=1,
        warning_count=0,
        issues=[
            SemanticIssue(
                level="ERROR",
                rule="UNIQUE_NAMES",
                message="calculation revenue is defined twice",
                file="models/sales.yml",
                line=12,
                column=5,
            )
        ],
    )


def _metric(table, field, **extra):
    return {
        "name": f"{table}.{field}",
        "table": table,
        "field": field,
        "label": None,
        "description": None,
        "datatype": None,
        "expr": None,
        "tags": {},
        **extra,
    }


class TestStatements:
    @pytest.mark.parametrize(
        ("args", "request_"),
        [
            ([STATEMENT], {"sql": STATEMENT}),
            ([f"-- by country\n{STATEMENT}"], {"sql": f" -- by country\n{STATEMENT}"}),
            (
                ["--saved-query", "revenue_by_country"],
                {"saved_query": "revenue_by_country"},
            ),
        ],
        ids=["statement", "leading-comment", "saved-query"],
    )
    def test_sql_prints_the_compiled_statement(self, sales, args, request_):
        sales.sql.return_value = "SELECT 1"

        result = _run("sql", "sales", *args)

        assert result.exit_code == 0, result.output
        assert result.output.strip() == "SELECT 1"
        sales.sql.assert_called_once_with(**request_)

    @pytest.mark.parametrize("command", ["sql", "query"])
    @pytest.mark.parametrize(
        ("args", "message"),
        [
            ([], "Give a MetricFlow SQL statement"),
            (["  "], "Give a MetricFlow SQL statement"),
            ([STATEMENT, "--saved-query", "q"], "not both"),
        ],
        ids=["neither", "blank", "both"],
    )
    def test_exactly_one_of_a_statement_and_a_saved_query(
        self, sales, command, args, message
    ):
        result = _run(command, "sales", *args)

        assert result.exit_code == 2
        assert message in result.output
        sales.sql.assert_not_called()
        sales.query.assert_not_called()

    @pytest.mark.parametrize(
        "flag", ["--metrics", "--group-by", "--where", "--explain", "--limit"]
    )
    def test_request_flags_are_not_options(self, sales, flag):
        result = _run("query", "sales", STATEMENT, flag, "x")

        assert result.exit_code == 2
        assert "No such option" in result.output

    def test_unknown_project_names_the_list_command(self, sl):
        sl.get_project.return_value = None

        result = _run("sql", "nope", STATEMENT)

        assert result.exit_code == 1
        assert "hops semantic list" in result.output


class TestQueryOutput:
    @pytest.fixture
    def frame(self, sales):
        sales.query.return_value = pd.DataFrame(
            {"country": ["SE", "US"], "revenue": [10.5, None]}
        )
        return sales

    def test_table(self, frame):
        result = _run("query", "sales", STATEMENT)

        assert result.exit_code == 0, result.output
        frame.query.assert_called_once_with(
            sql=STATEMENT, cache=True, dataframe_type="pandas"
        )
        lines = result.output.splitlines()
        assert lines[0].split() == ["country", "revenue"]
        assert lines[2].split() == ["SE", "10.5"]

    def test_a_saved_query_runs_by_name(self, frame):
        result = _run("query", "sales", "--saved-query", "revenue_by_country")

        assert result.exit_code == 0, result.output
        frame.query.assert_called_once_with(
            saved_query="revenue_by_country", cache=True, dataframe_type="pandas"
        )

    def test_csv(self, frame):
        result = _run("query", "sales", STATEMENT, "--output", "csv")

        assert result.output.splitlines() == ["country,revenue", "SE,10.5", "US,"]

    @pytest.mark.parametrize(
        "flags", [["--output", "json"], ["--json"], ["-o", "json"]]
    )
    def test_json_prints_missing_values_as_null(self, frame, flags):
        result = _run("query", "sales", STATEMENT, *flags)

        assert json.loads(result.output) == [
            {"country": "SE", "revenue": 10.5},
            {"country": "US", "revenue": None},
        ]

    def test_no_cache_skips_the_result_cache(self, frame):
        result = _run("query", "sales", STATEMENT, "--no-cache")

        assert result.exit_code == 0, result.output
        assert frame.query.call_args.kwargs["cache"] is False

    def test_gateway_errors_print_as_one_line(self, sales):
        sales.query.side_effect = SemanticLayerException(
            "Semantic layer request on 'sales' failed (HTTP 400, "
            "SEMANTIC_LAYER_INVALID_QUERY): unknown field 'revnue'",
            status_code=400,
            error_code="SEMANTIC_LAYER_INVALID_QUERY",
        )

        result = _run("query", "sales", "SELECT AGG(revnue) FROM orders")

        assert result.exit_code == 1
        assert "unknown field 'revnue'" in result.output
        assert "Traceback" not in result.output


class TestDashboard:
    DASHBOARD = {
        "id": 12,
        "title": "Sales overview",
        "url": "https://h/hopsworks-api/superset/superset/dashboard/12/?projectId=119",
    }

    def test_dashboard_of_a_tables_metrics_prints_the_url(self, sales):
        sales.create_dashboard.return_value = self.DASHBOARD

        result = _run(
            "dashboard",
            "sales",
            "--table",
            "orders",
            "--metric",
            "revenue,order_count",
            "--metric",
            "avg_order_value",
            "--group-by",
            "status",
            "--time-column",
            "ordered_at",
            "--title",
            "Sales overview",
        )

        assert result.exit_code == 0, result.output
        sales.create_dashboard.assert_called_once_with(
            table="orders",
            metrics=["revenue", "order_count", "avg_order_value"],
            group_by=["status"],
            time_column="ordered_at",
            title="Sales overview",
        )
        assert result.output.strip() == (
            'Created dashboard 12 "Sales overview": '
            "https://h/hopsworks-api/superset/superset/dashboard/12/?projectId=119"
        )

    def test_dashboard_in_json_is_id_title_and_url(self, sales):
        sales.create_dashboard.return_value = self.DASHBOARD

        result = _run(
            "dashboard", "sales", "--table", "orders", "--metric", "revenue", "--json"
        )

        assert result.exit_code == 0, result.output
        sales.create_dashboard.assert_called_once_with(
            table="orders",
            metrics=["revenue"],
            group_by=None,
            time_column=None,
            title=None,
        )
        assert json.loads(result.output) == self.DASHBOARD

    def test_dashboard_of_a_saved_query(self, sales):
        sales.create_dashboard.return_value = self.DASHBOARD

        result = _run(
            "dashboard", "sales", "--saved-query", "revenue_by_country", "--title", "R"
        )

        assert result.exit_code == 0, result.output
        sales.create_dashboard.assert_called_once_with(
            saved_query="revenue_by_country", title="R"
        )

    @pytest.mark.parametrize(
        ("args", "message"),
        [
            ([], "Give --table and --metric, or --saved-query"),
            (["--table", "orders"], "Give --table and --metric, or --saved-query"),
            (["--metric", "revenue"], "Give --table and --metric, or --saved-query"),
            (["--saved-query", "q", "--table", "orders"], "leave out --table"),
            (["--saved-query", "q", "--group-by", "status"], "leave out --table"),
            (["--saved-query", "q", "--time-column", "ordered_at"], "leave out"),
        ],
    )
    def test_a_table_and_its_metrics_or_a_saved_query(self, sales, args, message):
        result = _run("dashboard", "sales", *args)

        assert result.exit_code == 2
        assert message in result.output
        sales.create_dashboard.assert_not_called()

    def test_a_refused_dashboard_prints_one_line(self, sales):
        sales.create_dashboard.side_effect = SemanticLayerException(
            "Semantic layer request on 'sales' failed (HTTP 503, 600014): "
            "Superset dashboards from the semantic layer are not enabled",
            status_code=503,
            error_code=600014,
        )

        result = _run("dashboard", "sales", "--table", "orders", "--metric", "revenue")

        assert result.exit_code == 1
        assert (
            "Superset dashboards from the semantic layer are not enabled"
            in result.output
        )
        assert "Traceback" not in result.output


class TestCompile:
    def test_without_wait_does_not_block(self, sales):
        sales.compile.return_value = SemanticBuild(id=13, status="COMPILING")

        result = _run("compile", "sales")

        assert result.exit_code == 0, result.output
        sales.compile.assert_called_once_with(wait=False)
        assert "Build 13: COMPILING" in result.output

    @pytest.mark.parametrize("flag", ["--wait", "--fail-on-error"])
    def test_a_waited_compile_exits_one_on_an_invalid_build(self, sales, flag):
        sales.compile.side_effect = SemanticBuildException("sales", _invalid_build())

        result = _run("compile", "sales", flag)

        assert result.exit_code == 1
        sales.compile.assert_called_once_with(wait=True)
        assert "Build 13: INVALID (1 errors, 0 warnings)" in result.output
        assert "UNIQUE_NAMES" in result.output
        assert "models/sales.yml:12:5" in result.output

    def test_a_waited_compile_exits_one_on_a_failed_build(self, sales):
        sales.compile.side_effect = SemanticBuildException(
            "sales", SemanticBuild(id=13, status="FAILED")
        )

        result = _run("compile", "sales", "--wait")

        assert result.exit_code == 1
        assert "Build 13: FAILED" in result.output

    def test_an_invalid_build_in_json_mode_prints_the_build_and_exits_one(self, sales):
        sales.compile.side_effect = SemanticBuildException("sales", _invalid_build())

        result = _run("--json", "compile", "sales", "--wait")

        assert result.exit_code == 1
        assert json.loads(result.output)["status"] == "INVALID"

    def test_a_waited_compile_passes_on_a_valid_build_and_shows_warnings(self, sales):
        sales.compile.return_value = SemanticBuild(
            id=14, status="VALID", warning_count=1
        )
        sales.get_build.return_value = SemanticBuild(
            id=14,
            status="VALID",
            warning_count=1,
            issues=[SemanticIssue(level="WARNING", rule="DESCRIPTIONS", message="m")],
        )

        result = _run("compile", "sales", "--wait", "--json")

        assert result.exit_code == 0, result.output
        sales.get_build.assert_called_once_with(14)
        assert json.loads(result.output)["issues"][0]["rule"] == "DESCRIPTIONS"

    def test_build_shows_its_issues(self, sales):
        sales.get_build.return_value = _invalid_build()

        result = _run("build", "sales", "13")

        assert result.exit_code == 0, result.output
        sales.get_build.assert_called_once_with(13)
        assert "models/sales.yml:12:5" in result.output


class TestProjects:
    def test_create_passes_path_repository_and_mode(self, sl):
        sl.create_project.return_value = mock.MagicMock(name="sp", id=7)

        result = _run(
            "create",
            "sales",
            "--path",
            "Jupyter/repo/semantic",
            "--git-repository-id",
            "31",
            "--mode",
            "pinned",
        )

        assert result.exit_code == 0, result.output
        sl.create_project.assert_called_once_with(
            "sales",
            "Jupyter/repo/semantic",
            git_repository_id=31,
            deployment_mode="PINNED",
        )

    def test_create_needs_a_path(self, sl):
        result = _run("create", "sales")

        assert result.exit_code == 2
        assert "--path" in result.output

    @pytest.mark.parametrize("command", ["create", "update"])
    def test_format_is_not_an_option(self, sales, command):
        result = _run(command, "sales", "--path", "x", "--format", "DBT")

        assert result.exit_code == 2
        assert "No such option" in result.output
        assert "--format" in result.output

    def test_delete_with_yes(self, sl):
        result = _run("delete", "sales", "--yes")

        assert result.exit_code == 0, result.output
        sl.delete_project.assert_called_once_with("sales")

    def test_transfer_ownership_with_yes_names_the_new_owner(self, sales):
        sales.owner = "meb10000"
        sales.transfer_ownership.return_value = mock.MagicMock(
            name="sp", owner="meb10001"
        )
        sales.transfer_ownership.return_value.name = "sales"

        result = _run("transfer-ownership", "sales", "carol@example.com", "--yes")

        assert result.exit_code == 0, result.output
        sales.transfer_ownership.assert_called_once_with("carol@example.com")
        assert "sales is now owned by meb10001" in result.output

    def test_transfer_ownership_asks_first_and_a_no_changes_nothing(self, sales):
        sales.owner = "meb10000"

        result = CliRunner().invoke(
            cli,
            ["semantic", "transfer-ownership", "sales", "carol@example.com"],
            input="n\n",
        )

        assert result.exit_code == 1
        assert "from meb10000 to carol@example.com" in result.output
        sales.transfer_ownership.assert_not_called()

    def test_transfer_ownership_in_json_mode_prints_the_project(self, sales):
        sales.transfer_ownership.return_value.to_dict.return_value = {
            "name": "sales",
            "owner": "meb10001",
        }

        result = _run("--json", "transfer-ownership", "sales", "carol@example.com")

        assert result.exit_code == 0, result.output
        assert json.loads(result.output)["owner"] == "meb10001"

    def test_show_names_the_owner(self, sales):
        sales.owner = "meb10001"

        result = _run("show", "sales")

        assert result.exit_code == 0, result.output
        assert ["owner", "meb10001"] in [
            line.split() for line in result.output.splitlines()
        ]

    def test_promote_takes_an_integer_build(self, sales):
        sales.promote.return_value = sales

        result = _run("promote", "sales", "12")

        assert result.exit_code == 0, result.output
        sales.promote.assert_called_once_with(12)
        assert _run("promote", "sales", "latest").exit_code == 2

    def test_builds_marks_the_current_one(self, sales):
        sales.get_builds.return_value = [
            SemanticBuild(id=13, status="INVALID"),
            SemanticBuild(id=12, status="VALID"),
        ]

        result = _run("builds", "sales", "--json")

        assert [(b["id"], b["current"]) for b in json.loads(result.output)] == [
            (13, False),
            (12, True),
        ]

    def test_create_passes_tags_parsed_as_json(self, sl):
        sl.create_project.return_value = mock.MagicMock(name="sp", id=7)

        result = _run(
            "create",
            "sales",
            "--path",
            "semantic",
            "--tag",
            'ownership={"owner": "finance"}',
            "--tag",
            "domain=sales",
        )

        assert result.exit_code == 0, result.output
        assert sl.create_project.call_args.kwargs["tags"] == {
            "ownership": {"owner": "finance"},
            "domain": "sales",
        }

    def test_create_refuses_a_tag_without_a_value(self, sl):
        result = _run("create", "sales", "--path", "semantic", "--tag", "ownership")

        assert result.exit_code == 2
        assert "NAME=VALUE" in result.output
        sl.create_project.assert_not_called()


class TestTags:
    def test_list_prints_each_value_as_json(self, sales):
        sales.get_tags.return_value = {"ownership": {"owner": "finance"}, "tier": 1}

        result = _run("tag", "list", "sales")

        assert result.exit_code == 0, result.output
        lines = result.output.splitlines()
        assert lines[0].split() == ["NAME", "VALUE"]
        assert lines[2].split(maxsplit=1) == ["ownership", '{"owner": "finance"}']
        assert lines[3].split() == ["tier", "1"]

    def test_list_in_json_is_the_mapping(self, sales):
        sales.get_tags.return_value = {"tier": 1}

        result = _run("--json", "tag", "list", "sales")

        assert json.loads(result.output) == {"tier": 1}

    def test_get_prints_the_value(self, sales):
        sales.get_tag.return_value = {"owner": "finance"}

        result = _run("tag", "get", "sales", "ownership")

        assert result.exit_code == 0, result.output
        assert json.loads(result.output) == {"owner": "finance"}
        sales.get_tag.assert_called_once_with("ownership")

    def test_get_of_a_missing_tag_exits_one(self, sales):
        sales.get_tag.return_value = None

        result = _run("tag", "get", "sales", "ownership")

        assert result.exit_code == 1
        assert "has no tag 'ownership'" in result.output

    @pytest.mark.parametrize(
        ("raw", "value"),
        [('{"owner": "finance"}', {"owner": "finance"}), ("sales", "sales"), ("3", 3)],
    )
    def test_set_parses_json_and_falls_back_to_a_string(self, sales, raw, value):
        result = _run("tag", "set", "sales", "domain", raw)

        assert result.exit_code == 0, result.output
        sales.add_tag.assert_called_once_with("domain", value)

    def test_delete(self, sales):
        result = _run("tag", "delete", "sales", "domain")

        assert result.exit_code == 0, result.output
        sales.delete_tag.assert_called_once_with("domain")

    def test_an_unknown_project_names_the_list_command(self, sl):
        sl.get_project.return_value = None

        result = _run("tag", "list", "nope")

        assert result.exit_code == 1
        assert "hops semantic list" in result.output


class TestCatalog:
    CATALOG = {
        "tables": [
            {
                "name": "orders",
                "type": "dataset",
                "label": "Orders",
                "fields": [
                    {"name": "order_id", "kind": "column", "datatype": "bigint"},
                    {"name": "revenue", "kind": "metric", "datatype": "double"},
                    {"name": "avg_order_value", "kind": "metric"},
                    {"name": "customer", "kind": "relationship", "target": "customers"},
                ],
            },
            {"name": "revenue_by_country", "type": "saved_query", "fields": []},
        ],
        "buildId": 12,
        "stale": False,
    }

    def test_one_row_per_field(self, sales):
        sales.catalog.return_value = self.CATALOG

        result = _run("catalog", "sales")

        assert result.exit_code == 0, result.output
        sales.catalog.assert_called_once_with(table=None)
        lines = [line.split() for line in result.output.splitlines()]
        assert lines[0] == ["TABLE", "TYPE", "FIELD", "KIND", "DATATYPE", "TARGET"]
        assert lines[2:] == [
            ["orders", "dataset", "order_id", "column", "bigint", "-"],
            ["orders", "dataset", "revenue", "metric", "double", "-"],
            ["orders", "dataset", "avg_order_value", "metric", "-", "-"],
            ["orders", "dataset", "customer", "relationship", "-", "customers"],
        ]

    def test_one_table_in_json_is_the_catalog(self, sales):
        sales.catalog.return_value = self.CATALOG

        result = _run("--json", "catalog", "sales", "--table", "orders")

        assert result.exit_code == 0, result.output
        sales.catalog.assert_called_once_with(table="orders")
        assert json.loads(result.output) == self.CATALOG


class TestMetrics:
    def test_table(self, sales):
        sales.list_metrics.return_value = [
            _metric("orders", "revenue", label="Revenue", datatype="double"),
            _metric("sales", "unpaid"),
        ]

        result = _run("metrics", "sales")

        assert result.exit_code == 0, result.output
        lines = [line.split() for line in result.output.splitlines()]
        assert lines[0] == ["TABLE", "METRIC", "LABEL", "DATATYPE", "TAGS"]
        assert lines[2] == ["orders", "orders.revenue", "Revenue", "double", "-"]
        assert lines[3] == ["sales", "sales.unpaid", "-", "-", "-"]
        sales.list_metrics.assert_called_once_with(tags=None)

    def test_tag_filter_repeats_and_the_table_names_each_schema(self, sales):
        sales.list_metrics.return_value = [
            _metric(
                "orders",
                "revenue",
                tags={"ownership": {"owner": "finance"}, "domain": "sales"},
            )
        ]

        result = _run("metrics", "sales", "--tag", "ownership", "--tag", "domain")

        assert result.exit_code == 0, result.output
        sales.list_metrics.assert_called_once_with(tags=["ownership", "domain"])
        assert result.output.splitlines()[2].split()[4] == "domain,ownership"

    def test_json_is_the_list(self, sales):
        metrics = [_metric("orders", "revenue")]
        sales.list_metrics.return_value = metrics

        result = _run("--json", "metrics", "sales")

        assert json.loads(result.output) == metrics


class TestSavedQueries:
    SAVED = [
        {
            "name": "revenue_by_country",
            "label": "Revenue by country",
            "sql": "SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1",
            "file": "models/saved/revenue_by_country.sql",
            "columns": ["country", "revenue"],
            "definition": {},
            "export": {
                "name": "revenue_by_country",
                "exportAs": "TABLE",
                "featureGroup": "revenue_by_country",
                "version": 1,
                "enabled": True,
                "primaryKey": ["country"],
            },
        },
        {
            "name": "all_revenue",
            "sql": "SELECT AGG(revenue) AS revenue FROM orders",
            "file": "models/saved/all_revenue.sql",
            "columns": ["revenue"],
            "definition": {},
            "export": {
                "name": "all_revenue",
                "featureGroup": "all_revenue",
                "version": 2,
                "enabled": False,
                "primaryKey": [],
            },
        },
        {
            "name": "orders_by_day",
            "sql": "SELECT 1",
            "file": "models/saved/orders_by_day.sql",
            "columns": [],
            "definition": {},
        },
    ]

    def test_table_names_the_columns_and_the_export_target(self, sales):
        sales.list_saved_queries.return_value = self.SAVED

        result = _run("saved-queries", "sales")

        assert result.exit_code == 0, result.output
        lines = [line.split() for line in result.output.splitlines()]
        assert lines[0] == ["NAME", "LABEL", "COLUMNS", "EXPORT"]
        assert lines[2] == [
            "revenue_by_country",
            "Revenue",
            "by",
            "country",
            "country,revenue",
            "revenue_by_country",
            "v1",
        ]
        assert lines[3] == [
            "all_revenue",
            "-",
            "revenue",
            "all_revenue",
            "v2",
            "(disabled)",
        ]
        assert lines[4] == ["orders_by_day", "-", "-", "-"]

    def test_json_is_the_list(self, sales):
        sales.list_saved_queries.return_value = self.SAVED

        result = _run("saved-queries", "sales", "--json")

        assert result.exit_code == 0, result.output
        assert json.loads(result.output) == self.SAVED


class TestSearch:
    FOUND = {
        "results": [
            {
                "id": "f:orders:revenue",
                "type": "Calculation",
                "label": "Revenue",
                "description": "What customers were charged.\nmore",
                "parent": "d:orders",
                "score": 2.5,
            }
        ],
        "total": 3,
        "next_offset": 1,
    }

    def test_passes_the_paging_and_types_and_names_the_next_page(self, sales):
        sales.search.return_value = self.FOUND

        result = _run(
            "search",
            "sales",
            "revenue",
            "--type",
            "Calculation",
            "--type",
            "Metric",
            "--limit",
            "1",
        )

        assert result.exit_code == 0, result.output
        sales.search.assert_called_once_with(
            "revenue", limit=1, offset=0, types=["Calculation", "Metric"]
        )
        lines = result.stdout.splitlines()
        assert lines[0].split() == [
            "ID",
            "TYPE",
            "LABEL",
            "PARENT",
            "SCORE",
            "DESCRIPTION",
        ]
        assert lines[2].split() == [
            "f:orders:revenue",
            "Calculation",
            "Revenue",
            "d:orders",
            "2.500",
            "What",
            "customers",
            "were",
            "charged.",
        ]
        assert "3 matches; the next page is --offset 1." in result.stderr

    def test_json_is_the_answer(self, sales):
        sales.search.return_value = self.FOUND

        result = _run("--json", "search", "sales", "revenue")

        assert result.exit_code == 0, result.output
        sales.search.assert_called_once_with("revenue", limit=10, offset=0, types=None)
        assert json.loads(result.output) == self.FOUND

    @pytest.mark.parametrize(
        "flags", [["--limit", "0"], ["--limit", "101"], ["--offset", "-1"]]
    )
    def test_paging_out_of_range_is_a_usage_error(self, sales, flags):
        result = _run("search", "sales", "revenue", *flags)

        assert result.exit_code == 2
        sales.search.assert_not_called()


class TestObjects:
    def test_prints_the_definitions_and_warns_about_unknown_ids(self, sales):
        objects = {"dataset:orders": {"name": "orders"}, "dataset:nope": None}
        sales.get_objects.return_value = objects

        result = _run("objects", "sales", "dataset:orders", "dataset:nope")

        assert result.exit_code == 0, result.output
        sales.get_objects.assert_called_once_with(["dataset:orders", "dataset:nope"])
        assert json.loads(result.stdout) == objects
        assert "no object dataset:nope" in result.stderr

    def test_needs_an_id(self, sales):
        result = _run("objects", "sales")

        assert result.exit_code == 2
        sales.get_objects.assert_not_called()


class TestProjectSettings:
    def test_update_needs_a_setting(self, sales):
        result = _run("update", "sales")

        assert result.exit_code == 2
        sales.update.assert_not_called()

    def test_update_passes_only_the_given_settings(self, sales):
        result = _run("update", "sales", "--mode", "pinned")

        assert result.exit_code == 0, result.output
        sales.update.assert_called_once_with(root_path=None, deployment_mode="PINNED")

    def test_show_reports_why_nothing_is_served(self, sales):
        sales.serving.side_effect = SemanticLayerException(
            "no valid build", error_msg="semantic project 7 has no valid build"
        )

        result = _run("show", "sales")

        assert result.exit_code == 0, result.output
        assert "has no valid build" in result.output

    def test_show_lists_tags_and_missing_mandatory_tags(self, sales):
        sales.get_tags.return_value = {"owner": "finance", "domain": "sales"}
        sales.missing_mandatory_tags = ["certified"]

        result = _run("show", "sales")

        assert result.exit_code == 0, result.output
        assert "domain, owner" in result.output
        assert "certified" in result.output

    def test_list_warns_about_missing_mandatory_tags(self, sl):
        sl.get_projects.return_value = [
            SemanticProject(name="sales", missing_mandatory_tags=[{"name": "owner"}]),
            SemanticProject(name="tagged"),
        ]

        result = _run("list")

        assert result.exit_code == 0, result.output
        assert "sales lacks mandatory tags: owner" in result.output
        assert "tagged lacks" not in result.output


class TestTest:
    @pytest.fixture
    def defined(self, sales):
        sales.list_metrics.return_value = [
            _metric("orders", "revenue"),
            _metric("sales", "unpaid"),
            _metric("orders", "order_count"),
        ]
        sales.list_saved_queries.return_value = [{"name": "revenue_by_country"}]
        sales.query.return_value = [{"x": 1}]
        sales.sql.return_value = "SELECT 1"
        return sales

    def test_compiles_waits_runs_each_tables_metrics_together_and_compiles_saved_queries(
        self, defined, mocker
    ):
        mocker.patch("hopsworks.cli.commands.semantic.time.sleep")
        defined.compile.return_value = SemanticBuild(id=12, status="VALID")
        defined.serving.return_value = mock.MagicMock(build_id=12)

        result = _run("test", "sales")

        assert result.exit_code == 0, result.output
        defined.compile.assert_called_once_with(wait=True)
        assert [c.args[0] for c in defined.query.call_args_list] == [
            "SELECT AGG(revenue), AGG(order_count) FROM orders",
            "SELECT AGG(unpaid) FROM sales",
        ]
        assert all(
            c.kwargs == {"cache": False, "dataframe_type": "python"}
            for c in defined.query.call_args_list
        )
        defined.sql.assert_called_once_with(saved_query="revenue_by_country")
        assert "3 of 3 metrics ran, 1 of 1 saved queries compiled" in result.output

    def test_results_follow_the_definition_order(self, defined):
        result = _run("--json", "test", "sales", "--no-compile")

        assert result.exit_code == 0, result.output
        defined.compile.assert_not_called()
        assert json.loads(result.output) == [
            {"name": "orders.revenue", "kind": "metric", "status": "PASS"},
            {"name": "sales.unpaid", "kind": "metric", "status": "PASS"},
            {"name": "orders.order_count", "kind": "metric", "status": "PASS"},
            {"name": "revenue_by_country", "kind": "saved_query", "status": "PASS"},
        ]

    def test_a_failed_statement_runs_its_metrics_one_by_one(self, defined):
        def answer(statement, **_):
            if "order_count" in statement:
                raise SemanticLayerException(
                    "failed", error_msg="the query failed on Trino"
                )
            return [{"x": 1}]

        defined.query.side_effect = answer
        defined.sql.side_effect = SemanticLayerException(
            "failed", error_msg="unknown saved query"
        )

        result = _run("--json", "test", "sales", "--no-compile")

        assert result.exit_code == 1
        assert [c.args[0] for c in defined.query.call_args_list] == [
            "SELECT AGG(revenue), AGG(order_count) FROM orders",
            "SELECT AGG(revenue) FROM orders",
            "SELECT AGG(order_count) FROM orders",
            "SELECT AGG(unpaid) FROM sales",
        ]
        outcome = {
            r["name"]: (r["status"], r.get("error")) for r in json.loads(result.output)
        }
        assert outcome == {
            "orders.revenue": ("PASS", None),
            "orders.order_count": ("FAIL", "the query failed on Trino"),
            "sales.unpaid": ("PASS", None),
            "revenue_by_country": ("FAIL", "unknown saved query"),
        }

    def test_named_metrics_run_alone_without_the_saved_queries(self, defined):
        result = _run(
            "test",
            "sales",
            "--no-compile",
            "--metric",
            "orders.revenue,order.total",
            "--metric",
            "orders.revenue",
        )

        assert result.exit_code == 0, result.output
        defined.list_saved_queries.assert_not_called()
        defined.sql.assert_not_called()
        # A keyword is quoted, so the statement still reads the table.
        assert [c.args[0] for c in defined.query.call_args_list] == [
            "SELECT AGG(revenue) FROM orders",
            'SELECT AGG(total) FROM "order"',
        ]
        assert "2 of 2 metrics ran" in result.output
        assert "saved queries" not in result.output

    def test_a_window_metric_runs_in_the_grouping_it_needs(self, defined):
        metrics = defined.list_metrics.return_value
        window = {"table": "orders", "field": "running_revenue"}
        defined.list_metrics.return_value = [
            *metrics,
            {
                **window,
                "name": "orders.running_revenue",
                "group_by": ['"ordered_day"', '"region"'],
            },
        ]

        result = _run("test", "sales", "--no-compile")

        assert result.exit_code == 0, result.output
        assert [c.args[0] for c in defined.query.call_args_list] == [
            "SELECT AGG(revenue), AGG(order_count) FROM orders",
            'SELECT "ordered_day", "region", AGG(running_revenue) FROM orders GROUP BY 1, 2 LIMIT 1',
            "SELECT AGG(unpaid) FROM sales",
        ]
        assert "4 of 4 metrics ran" in result.output

    def test_a_metric_that_is_not_table_dot_field_is_a_usage_error(self, defined):
        result = _run("test", "sales", "--metric", "revenue")

        assert result.exit_code == 2
        assert "expected <table>.<field>" in result.output
        defined.compile.assert_not_called()

    def test_exits_one_when_there_is_nothing_to_test(self, sales):
        sales.list_metrics.return_value = []
        sales.list_saved_queries.return_value = []

        result = _run("test", "sales", "--no-compile")

        assert result.exit_code == 1
        assert "nothing to test" in result.output
        sales.query.assert_not_called()

    def test_refuses_a_compiled_build_that_is_not_promoted(self, sales):
        sales.compile.return_value = SemanticBuild(id=13, status="VALID")

        result = _run("--json", "test", "sales")

        assert result.exit_code == 1
        sales.query.assert_not_called()
        assert "hops semantic promote sales 13" in result.output

    @pytest.mark.parametrize(
        ("session_seconds", "waited"),
        [(None, 90), (300, 330)],
        ids=["default", "advertised"],
    )
    def test_refuses_while_the_gateway_serves_another_build(
        self, sales, mocker, session_seconds, waited
    ):
        clock = [0.0]

        def sleep(seconds):
            clock[0] += seconds

        # Only the command's clock: patching time.sleep would also count the sleeps of other threads.
        mocker.patch(
            "hopsworks.cli.commands.semantic.time",
            mock.Mock(monotonic=lambda: clock[0], sleep=sleep),
        )
        sales.compile.return_value = SemanticBuild(id=12, status="VALID")
        sales.serving.return_value = SemanticServing(
            build_id=11, session_seconds=session_seconds
        )

        result = _run("test", "sales")

        assert result.exit_code == 1
        sales.query.assert_not_called()
        assert f"still serves build 11, not build 12, after {waited} s" in result.output
        assert waited <= clock[0] < waited + 5

    def test_stops_at_an_invalid_build(self, sales):
        sales.compile.side_effect = SemanticBuildException("sales", _invalid_build())

        result = _run("test", "sales")

        assert result.exit_code == 1
        sales.query.assert_not_called()
        assert "UNIQUE_NAMES" in result.output


class TestHistory:
    @staticmethod
    def _frame(request):
        frame = pd.DataFrame(
            [
                {
                    "execution_id": "3f8c2a52-0000-4000-8000-000000000001",
                    "user": "meb10000",
                    "surface": "FLIGHT",
                    "build_id": 12,
                    "status": "FAILED",
                    "error": "unknown field 'nope'\nmore",
                    "rows": None,
                    "started_at": "2026-11-08T10:00:00.123Z",
                    "finished_at": "2026-11-08T10:00:00.200Z",
                    "duration_ms": 77,
                    "cache": "bypass",
                    "trino_query_id": None,
                    "request": request,
                    "sql": None,
                }
            ]
        )
        for column in ("started_at", "finished_at"):
            frame[column] = pd.to_datetime(frame[column], utc=True)
        for column in ("build_id", "rows", "duration_ms"):
            frame[column] = frame[column].astype("Int64")
        return frame

    def test_history_passes_its_filters_and_prints_a_line_per_query(self, sales):
        sales.query_history.return_value = self._frame(
            {"sql": "SELECT AGG(nope)\n  FROM orders"}
        )

        result = _run(
            "history",
            "sales",
            "--status",
            "failed",
            "--user",
            "meb10000",
            "--limit",
            "5",
        )

        assert result.exit_code == 0, result.output
        sales.query_history.assert_called_once_with(
            limit=5, status=["FAILED"], user="meb10000"
        )
        lines = result.output.splitlines()
        assert lines[0].split()[:4] == ["STARTED", "USER", "SURFACE", "STATUS"]
        assert lines[2].split() == [
            "2026-11-08T10:00:00.123000+00:00",
            "meb10000",
            "FLIGHT",
            "FAILED",
            "77",
            "-",
            "bypass",
            "SELECT",
            "AGG(nope)",
            "FROM",
            "orders",
            "unknown",
            "field",
            "'nope'",
        ]

    def test_history_in_json(self, sales):
        sales.query_history.return_value = self._frame({"savedQuery": "q"})

        result = _run("--json", "history", "sales")

        assert result.exit_code == 0, result.output
        sales.query_history.assert_called_once_with(limit=50, status=None, user=None)
        record = json.loads(result.output)[0]
        assert record["started_at"] == "2026-11-08T10:00:00.123000+00:00"
        assert record["rows"] is None
        assert record["build_id"] == 12
        assert record["request"] == {"savedQuery": "q"}


class TestExports:
    EXPORT = SemanticExport(
        name="revenue_by_country",
        saved_query="revenue_by_country",
        feature_group="revenue_by_country",
        feature_group_id=501,
        version=1,
        primary_key=["country"],
        schedule=None,
        lookback="7 days",
        event_time="day",
        enabled=True,
        job_name="semantic_export_sales_revenue_by_country",
        last_status="SUCCEEDED",
        last_run="2026-11-07T02:00:05Z",
        last_rows=123,
        last_message="Replaced the rows from 2026-10-31T00:00:00Z on.\nmore",
    )

    def test_list_is_a_table_of_each_export_and_its_last_run(self, sales):
        sales.exports.return_value = [self.EXPORT]

        result = _run("export", "list", "sales")

        assert result.exit_code == 0, result.output
        lines = result.output.splitlines()
        assert lines[0].split()[:3] == ["NAME", "SAVED", "QUERY"]
        assert lines[2].split() == [
            "revenue_by_country",
            "revenue_by_country",
            "revenue_by_country",
            "v1",
            "on",
            "demand",
            "7",
            "days",
            "SUCCEEDED",
            "2026-11-07T02:00:05Z",
            "123",
            "Replaced",
            "the",
            "rows",
            "from",
            "2026-10-31T00:00:00Z",
            "on.",
        ]

    def test_list_in_json(self, sales):
        sales.exports.return_value = [self.EXPORT]

        result = _run("--json", "export", "list", "sales")

        assert json.loads(result.output) == [self.EXPORT.to_dict()]

    def test_run_starts_the_job_without_waiting(self, sales):
        sales.run_export.return_value = mock.Mock(id=77, state="INITIALIZING")

        result = _run("export", "run", "sales", "revenue_by_country")

        assert result.exit_code == 0, result.output
        sales.run_export.assert_called_once_with("revenue_by_country", wait=False)
        sales.exports.assert_not_called()
        assert "Started export revenue_by_country (execution #77)" in result.output

    def test_run_with_wait_prints_the_outcome(self, sales):
        sales.run_export.return_value = mock.Mock(id=77, state="FINISHED")
        sales.exports.return_value = [self.EXPORT]

        result = _run(
            "--json", "export", "run", "sales", "revenue_by_country", "--wait"
        )

        assert result.exit_code == 0, result.output
        sales.run_export.assert_called_once_with("revenue_by_country", wait=True)
        assert json.loads(result.output) == {
            "execution_id": 77,
            "state": "FINISHED",
            "export": self.EXPORT.to_dict(),
        }

    def test_a_failed_run_names_the_list_command(self, sales):
        sales.run_export.side_effect = JobExecutionException("The Hopsworks Job failed")

        result = _run("export", "run", "sales", "revenue_by_country", "--wait")

        assert result.exit_code == 1
        assert "hops semantic export list sales" in result.output
        assert "Traceback" not in result.output


class TestConnect:
    INFO = {
        "semantic_project_id": 7,
        "catalog": "semantic_layer",
        "schema": "sales",
        "rest_url": "https://hopsworks.example.com/semantic-layer/v2/projects/7",
        "flight_host": "flight.example.com",
        "flight_port": 18446,
        "jdbc_url": "jdbc:arrow-flight-sql://flight.example.com:18446?environmentid=7",
        "adbc_uri": "grpc+tls://flight.example.com:18446",
        "ca_path": "/tmp/ca dir/ca.pem",
    }

    def test_prints_each_field(self, sales):
        sales.connection_info.return_value = self.INFO

        result = _run("connect", "sales", "--ca-path", "/tmp/ca dir/ca.pem")

        assert result.exit_code == 0, result.output
        sales.connection_info.assert_called_once_with(ca_path="/tmp/ca dir/ca.pem")
        rows = [
            line.rstrip().split(maxsplit=2) for line in result.stdout.splitlines()[2:]
        ]
        assert rows == [
            ["catalog", "semantic_layer"],
            ["schema", "sales"],
            ["flight", "host", "flight.example.com"],
            ["flight", "port", "18446"],
            ["jdbc", "url", self.INFO["jdbc_url"]],
            ["adbc", "uri", "grpc+tls://flight.example.com:18446"],
            ["rest", "url", self.INFO["rest_url"]],
            ["ca", "path", "/tmp/ca dir/ca.pem"],
        ]

    def test_without_a_private_ca_the_path_is_a_dash(self, sales):
        sales.connection_info.return_value = {**self.INFO, "ca_path": None}

        result = _run("connect", "sales")

        assert result.exit_code == 0, result.output
        sales.connection_info.assert_called_once_with(ca_path=None)
        assert result.stdout.splitlines()[-1].split() == ["ca", "path", "-"]

    def test_json_is_the_connection_info(self, sales):
        sales.connection_info.return_value = self.INFO

        result = _run("--json", "connect", "sales")

        assert json.loads(result.output) == self.INFO

    def test_shell_is_not_an_option(self, sales):
        result = _run("connect", "sales", "--shell", "posix")

        assert result.exit_code == 2
