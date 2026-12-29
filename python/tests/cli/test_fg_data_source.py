"""CliRunner tests for a managed feature group stored on a data source (HABLE-358)."""

from __future__ import annotations

import json
import re
from unittest import mock

from click.testing import CliRunner
from hopsworks.cli import output
from hopsworks.cli.main import cli
from hsfs.core.data_source import DataSource
from hsfs.feature_group import FeatureGroup


def _source(kind):
    connector = mock.MagicMock()
    connector.name = "lake"
    connector.type = kind
    return DataSource(storage_connector=connector)


def _create(mock_project, kind="S3", *args):
    fs = mock_project.get_feature_store.return_value
    fs.get_data_source.return_value = _source(kind)
    return CliRunner().invoke(
        cli,
        [
            "fg",
            "create",
            "sales",
            "--primary-key",
            "id",
            "--data-source",
            "lake",
            *args,
        ],
    ), fs.create_feature_group


def test_create_draws_a_fresh_folder_of_the_source(mock_project):
    result, create = _create(mock_project)
    assert result.exit_code == 0, result.output
    first = create.call_args.kwargs["data_source"]
    assert first.storage_connector.name == "lake"
    assert re.fullmatch(r"hopsable/sales_[0-9a-f]{8}/", first.path)
    result, create = _create(mock_project)
    assert result.exit_code == 0, result.output
    assert create.call_args.kwargs["data_source"].path != first.path


def test_create_without_a_source_passes_none(mock_project):
    fs = mock_project.get_feature_store.return_value
    result = CliRunner().invoke(cli, ["fg", "create", "sales", "--primary-key", "id"])
    assert result.exit_code == 0, result.output
    assert "data_source" not in fs.create_feature_group.call_args.kwargs
    fs.get_data_source.assert_not_called()


def test_create_has_no_path_option(mock_project):
    result, create = _create(mock_project, "S3", "--path", "sales/")
    assert result.exit_code == 2
    assert "No such option '--path'" in result.output
    create.assert_not_called()


def test_create_refuses_a_source_that_cannot_store(mock_project):
    result, create = _create(mock_project, "JDBC")
    assert result.exit_code == 1
    assert "lake is a JDBC data source" in result.output
    create.assert_not_called()


def _stored_fg(location):
    fg = mock.MagicMock(spec=FeatureGroup)
    fg.id = 9
    fg.name = "sales"
    fg.version = 1
    fg.online_enabled = False
    fg.primary_key = ["id"]
    fg.event_time = None
    fg.description = ""
    fg.features = []
    fg.time_travel_format = "DELTA"
    fg.location = location
    fg.data_source = _source("S3")
    return fg


def _delete(mock_project, fg, *args, input=None):
    with mock.patch("hopsworks.cli.commands.fg._get_fg", return_value=fg):
        return CliRunner().invoke(cli, ["fg", "delete", "sales", *args], input=input)


def test_delete_question_names_the_location(mock_project):
    fg = _stored_fg("s3://bucket/data/hopsable/sales_1a2b3c4d")
    result = _delete(mock_project, fg, input="n\n")
    assert result.exit_code == 1
    assert (
        "Every object under s3://bucket/data/hopsable/sales_1a2b3c4d is deleted."
        in result.output
    )
    fg.delete.assert_not_called()
    result = _delete(mock_project, fg, "--yes")
    assert result.exit_code == 0, result.output
    fg.delete.assert_called_once()


def test_delete_keeping_the_data_or_on_hopsfs_names_no_location(mock_project):
    fg = _stored_fg("s3://bucket/data/hopsable/sales_1a2b3c4d")
    result = _delete(mock_project, fg, "--keep-data", input="n\n")
    assert "Every object under" not in result.output
    fg = _stored_fg(
        "hopsfs://namenode:8020/apps/hive/warehouse/demo_featurestore.db/sales_1"
    )
    result = _delete(mock_project, fg, input="n\n")
    assert "Every object under" not in result.output


def test_info_shows_the_location(mock_project, monkeypatch):
    # --json sets a module flag; monkeypatch puts it back for the tests after this one.
    monkeypatch.setattr(output, "JSON_MODE", False)
    fg = _stored_fg("s3://bucket/data/hopsable/sales_1a2b3c4d")
    with mock.patch("hopsworks.cli.commands.fg._get_fg", return_value=fg):
        table = CliRunner().invoke(cli, ["fg", "info", "sales"])
        listed = CliRunner().invoke(cli, ["fg", "info", "sales", "--json"])
    assert table.exit_code == 0, table.output
    assert re.search(r"Data source\s+lake", table.output)
    assert re.search(
        r"Location\s+s3://bucket/data/hopsable/sales_1a2b3c4d", table.output
    )
    assert listed.exit_code == 0, listed.output
    assert (
        json.loads(listed.output)["location"]
        == "s3://bucket/data/hopsable/sales_1a2b3c4d"
    )
