"""CliRunner tests for the Superset dataset, chart, and dashboard CRUD commands."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common.core.superset_api import SupersetApi


@pytest.fixture
def api(mock_project):
    api = mock.Mock(spec=SupersetApi)
    mock_project.get_superset_api.return_value = api
    with mock.patch(
        "hopsworks.cli.commands.superset.util._get_hostname_replaced_url",
        side_effect=lambda path: f"https://hops.example/{path}",
    ):
        yield api


_LISTS = [
    ("dataset", "list_datasets", {"id": 1, "table_name": "sales_1"}, "sales_1"),
    ("chart", "list_charts", {"id": 2, "slice_name": "Spend"}, "Spend"),
    ("dashboard", "list_dashboards", {"id": 3, "dashboard_title": "KPIs"}, "KPIs"),
]


@pytest.mark.parametrize(("group", "method", "item", "shown"), _LISTS)
@pytest.mark.parametrize("envelope", ["result", "items", None])
def test_list_renders_items_from_any_envelope(
    api, group, method, item, shown, envelope
):
    getattr(api, method).return_value = {envelope: [item]} if envelope else [item]
    result = CliRunner().invoke(cli, ["superset", group, "list"])
    assert result.exit_code == 0, result.output
    assert shown in result.output


@pytest.mark.parametrize(("group", "method", "item", "shown"), _LISTS)
def test_list_json_prints_the_items(api, group, method, item, shown):
    getattr(api, method).return_value = {"result": [item], "count": 1}
    result = CliRunner().invoke(cli, ["--json", "superset", group, "list"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [item]


@pytest.mark.parametrize("payload", [None, {"result": "oops"}, "text"])
def test_list_of_an_unexpected_payload_is_empty(api, payload):
    api.list_datasets.return_value = payload
    result = CliRunner().invoke(cli, ["--json", "superset", "dataset", "list"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []


@pytest.mark.parametrize(
    ("group", "method"),
    [
        ("dataset", "get_dataset"),
        ("chart", "get_chart"),
        ("dashboard", "get_dashboard"),
    ],
)
def test_info_prints_the_object(api, group, method):
    getattr(api, method).return_value = {"id": 7, "name": "x"}
    result = CliRunner().invoke(cli, ["superset", group, "info", "7"])
    assert result.exit_code == 0, result.output
    getattr(api, method).assert_called_once_with(7)
    assert json.loads(result.stdout) == {"id": 7, "name": "x"}


@pytest.mark.parametrize(
    ("returned", "shown"),
    [
        ({"id": 5}, "id=5"),
        ({"result": {"id": 6}}, "id=6"),
        ({}, "id=?"),
        (None, "id=?"),
    ],
)
def test_dataset_create_reports_the_new_id(api, returned, shown):
    api.create_dataset.return_value = returned
    result = CliRunner().invoke(
        cli,
        ["superset", "dataset", "create", "--database-id", "1"]
        + ["--table-name", "v", "--schema", "s", "--sql", "select 1"],
    )
    assert result.exit_code == 0, result.output
    api.create_dataset.assert_called_once_with(
        database_id=1, table_name="v", schema="s", sql="select 1"
    )
    api.update_dataset.assert_not_called()
    assert shown in result.output


def test_dataset_create_sets_the_description_on_the_new_dataset(api):
    """Superset refuses a description on create."""
    api.create_dataset.return_value = {"id": 5}
    result = CliRunner().invoke(
        cli,
        ["superset", "dataset", "create", "--database-id", "1", "--table-name", "v"]
        + ["--description", "Daily sales"],
    )
    assert result.exit_code == 0, result.output
    assert "description" not in api.create_dataset.call_args.kwargs
    api.update_dataset.assert_called_once_with(5, description="Daily sales")


def test_dataset_create_json_shows_the_description_it_set(api):
    api.create_dataset.return_value = {"id": 5, "result": {"table_name": "v"}}
    api.update_dataset.return_value = {"id": 5, "result": {"description": "Daily"}}
    result = CliRunner().invoke(
        cli,
        ["--json", "superset", "dataset", "create", "--database-id", "1"]
        + ["--table-name", "v", "--description", "Daily"],
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "id": 5,
        "result": {"table_name": "v", "description": "Daily"},
    }


def test_dataset_create_reports_a_description_it_could_not_set(api):
    api.create_dataset.return_value = {"id": 5}
    api.update_dataset.side_effect = RuntimeError("denied")
    result = CliRunner().invoke(
        cli,
        ["superset", "dataset", "create", "--database-id", "1", "--table-name", "v"]
        + ["--description", "Daily sales"],
    )
    assert result.exit_code == 1
    assert (
        "Created dataset 5, but could not set its description: denied" in result.output
    )


@pytest.mark.parametrize(
    ("args", "method"),
    [
        (
            ["dataset", "create", "--database-id", "1", "--table-name", "t"],
            "create_dataset",
        ),
        (
            ["chart", "create", "--name", "c", "--viz-type", "bar"]
            + ["--datasource-id", "3", "--params", "{}"],
            "create_chart",
        ),
        (["dashboard", "create", "KPIs"], "create_dashboard"),
    ],
)
def test_create_json_prints_what_superset_created(api, args, method):
    created = {"id": 11, "result": {"name": "x"}}
    getattr(api, method).return_value = created
    result = CliRunner().invoke(cli, ["--json", "superset", *args])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == created


def test_chart_create_sends_the_slice(api):
    api.create_chart.return_value = {"id": 9}
    result = CliRunner().invoke(
        cli,
        ["superset", "chart", "create", "--name", "c", "--viz-type", "bar"]
        + ["--datasource-id", "3", "--params", "{}", "--description", "d"],
    )
    assert result.exit_code == 0, result.output
    api.create_chart.assert_called_once_with(
        slice_name="c", viz_type="bar", datasource_id=3, params="{}", description="d"
    )
    assert "Created Superset chart (id=9)" in result.output


def test_dashboard_create_sends_title_slug_and_published(api):
    api.create_dashboard.return_value = {"id": 4}
    result = CliRunner().invoke(
        cli, ["superset", "dashboard", "create", "KPIs", "--published", "--slug", "k"]
    )
    assert result.exit_code == 0, result.output
    api.create_dashboard.assert_called_once_with(
        dashboard_title="KPIs", published=True, slug="k"
    )
    assert "Created Superset dashboard KPIs (id=4)" in result.output


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (
            ["dataset", "create", "--database-id", "1", "--table-name", "t"],
            "create_dataset",
            "Create dataset failed: denied",
        ),
        (
            ["chart", "create", "--name", "c", "--viz-type", "bar"]
            + ["--datasource-id", "3", "--params", "{}"],
            "create_chart",
            "Create chart failed: denied",
        ),
        (
            ["dashboard", "create", "KPIs"],
            "create_dashboard",
            "Create dashboard failed: denied",
        ),
        (
            ["dataset", "delete", "1", "--yes"],
            "delete_dataset",
            "Delete failed: denied",
        ),
        (["chart", "delete", "1", "--yes"], "delete_chart", "Delete failed: denied"),
        (
            ["dashboard", "delete", "1", "--yes"],
            "delete_dashboard",
            "Delete failed: denied",
        ),
    ],
)
def test_write_failures_are_reported(api, args, method, message):
    getattr(api, method).side_effect = RuntimeError("denied")
    result = CliRunner().invoke(cli, ["superset", *args])
    assert result.exit_code == 1
    assert message in result.output


@pytest.mark.parametrize(
    ("group", "method"),
    [
        ("dataset", "delete_dataset"),
        ("chart", "delete_chart"),
        ("dashboard", "delete_dashboard"),
    ],
)
@pytest.mark.parametrize(
    ("args", "stdin", "deleted"),
    [
        (["--yes"], None, True),
        (["--json"], None, True),
        ([], "y\n", True),
        ([], "n\n", False),
    ],
)
def test_delete_asks_unless_yes_or_json(api, group, method, args, stdin, deleted):
    result = CliRunner().invoke(
        cli, ["superset", group, "delete", "8", *args], input=stdin
    )
    assert (result.exit_code == 0) is deleted, result.output
    assert getattr(api, method).called is deleted
    if deleted:
        getattr(api, method).assert_called_once_with(8)


def test_commands_refuse_to_run_outside_the_cluster(api):
    with mock.patch("hopsworks_common.client._is_external", return_value=True):
        result = CliRunner().invoke(cli, ["superset", "dataset", "list"])
    assert result.exit_code == 1
    assert "reachable only inside the cluster" in result.output
    api.list_datasets.assert_not_called()


def test_generate_json_prints_the_result_with_the_link(api):
    api.generate_chart.return_value = {"chart": {"id": 41}, "warnings": ["w"]}
    result = CliRunner().invoke(
        cli,
        ["--json", "superset", "chart", "generate", "--dataset", "uuid-1"]
        + ["--type", "big_number", "--metric", "COUNT(*)"],
    )
    assert result.exit_code == 0, result.output
    assert api.generate_chart.call_args.args[0] == "uuid-1"
    assert json.loads(result.stdout) == {
        "chart": {"id": 41},
        "warnings": ["w"],
        "hopsworks_url": "https://hops.example/hopsworks-api/superset/explore/?slice_id=41",
    }


def test_generate_prints_supersets_warnings_to_stderr(api):
    api.generate_chart.return_value = {
        "chart": {"id": 41, "slice_name": "n"},
        "warnings": ["column dropped"],
    }
    result = CliRunner().invoke(
        cli,
        ["superset", "chart", "generate", "--dataset", "1"]
        + ["--type", "table", "--columns", "a,SUM(b)"],
    )
    assert result.exit_code == 0, result.output
    assert "warning: column dropped" in result.stderr
    assert api.generate_chart.call_args.args[1]["columns"] == [
        {"name": "a"},
        {"name": "b", "aggregate": "SUM"},
    ]


def test_generate_without_a_known_address_omits_the_link(mock_project):
    api = mock.Mock(spec=SupersetApi)
    mock_project.get_superset_api.return_value = api
    api.generate_chart.return_value = {"chart": {"id": 1}}
    with mock.patch(
        "hopsworks.cli.commands.superset.util._get_hostname_replaced_url",
        side_effect=RuntimeError("no client"),
    ):
        result = CliRunner().invoke(
            cli,
            ["--json", "superset", "chart", "generate", "--dataset", "1"]
            + ["--type", "pie", "--dimension", "SUM(x)", "--metric", "cnt"],
        )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["hopsworks_url"] is None
    config = api.generate_chart.call_args.args[1]
    assert config["dimension"] == {"name": "x", "aggregate": "SUM"}
    assert config["metric"] == {"name": "cnt", "saved_metric": True}


def test_generate_rejects_an_invalid_config(api):
    result = CliRunner().invoke(
        cli,
        ["superset", "chart", "generate", "--dataset", "1", "--config", "{nope"],
    )
    assert result.exit_code == 2
    assert "not valid JSON" in result.output
    api.generate_chart.assert_not_called()


def test_generate_reads_a_config_file_as_utf8(api, tmp_path):
    api.generate_chart.return_value = {"chart": {"id": 41}}
    path = tmp_path / "chart.json"
    config = {"chart_type": "table", "columns": [{"name": "städer"}]}
    # Windows editors start UTF-8 files with a byte order mark.
    path.write_bytes(b"\xef\xbb\xbf" + json.dumps(config, ensure_ascii=False).encode())
    result = CliRunner().invoke(
        cli,
        ["--json", "superset", "chart", "generate", "--dataset", "1"]
        + ["--config", f"@{path}"],
    )
    assert result.exit_code == 0, result.output
    assert api.generate_chart.call_args.args[1]["columns"] == [{"name": "städer"}]


@pytest.mark.parametrize("text", ["amount", "x NOT IN ", "x IN a(b"])
def test_generate_rejects_a_malformed_filter(api, text):
    result = CliRunner().invoke(
        cli,
        ["superset", "chart", "generate", "--dataset", "1", "--type", "table"]
        + ["--columns", "a", "--filter", text],
    )
    assert result.exit_code == 2
    assert "--filter" in result.output
    api.generate_chart.assert_not_called()


def test_filter_values_parse_as_numbers_when_they_read_as_one(api):
    api.generate_chart.return_value = {"chart": {"id": 1}}
    result = CliRunner().invoke(
        cli,
        ["superset", "chart", "generate", "--dataset", "1", "--type", "table"]
        + ["--columns", "a", "--filter", "a >= 1.5", "--filter", "b != x"],
    )
    assert result.exit_code == 0, result.output
    assert api.generate_chart.call_args.args[1]["filters"] == [
        {"column": "a", "op": ">=", "value": 1.5},
        {"column": "b", "op": "!=", "value": "x"},
    ]


def test_types_json_lists_the_type_names(api):
    result = CliRunner().invoke(cli, ["--json", "superset", "chart", "types"])
    assert result.exit_code == 0, result.output
    assert "xy" in json.loads(result.stdout)
    api.chart_type_schema.assert_not_called()


def test_types_reports_an_unknown_type(api):
    api.chart_type_schema.side_effect = RuntimeError("unknown chart type")
    result = CliRunner().invoke(cli, ["superset", "chart", "types", "nope"])
    assert result.exit_code == 1
    assert "Chart type nope: unknown chart type" in result.output
