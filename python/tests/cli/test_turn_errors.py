"""Failures seen in prod agent turns: a string event time, `files cat`, `app status`, a missing HopsFS path.

The suite's convention holds: the project is the `mock_project` fake and the CLI's own code runs for real.
"""

from __future__ import annotations

import os
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hsfs.core.data_source import DataSource


def _feature(name, kind):
    feature = mock.MagicMock()
    feature.name, feature.type = name, kind
    return feature


def _insert(mock_project, tmp_path, csv, features):
    fs = mock_project.get_feature_store.return_value
    fg = mock.MagicMock()
    fg.name, fg.version = "docs", 1
    fg.features = features
    fg.insert.return_value = (None, None)
    fs.get_feature_group.return_value = fg
    path = tmp_path / "rows.csv"
    path.write_text(csv)
    result = CliRunner().invoke(cli, ["fg", "insert", "docs", "--file", str(path)])
    return result, fg


def test_insert_parses_a_string_event_time_into_a_timestamp(mock_project, tmp_path):
    result, fg = _insert(
        mock_project,
        tmp_path,
        "id,modified\n1,2026-11-30T09:26:26Z\n2,2026-11-29 10:00:00\n",
        [_feature("id", "bigint"), _feature("modified", "timestamp")],
    )
    assert result.exit_code == 0, result.output
    df = fg.insert.call_args[0][0]
    assert str(df["modified"].dtype) == "datetime64[ns, UTC]"
    assert df["modified"][0].isoformat() == "2026-11-30T09:26:26+00:00"


def test_insert_refuses_an_unparseable_timestamp_before_inserting(
    mock_project, tmp_path
):
    result, fg = _insert(
        mock_project,
        tmp_path,
        "id,modified\n1,2026-11-30\n2,last tuesday\n",
        [_feature("id", "bigint"), _feature("modified", "timestamp")],
    )
    assert result.exit_code == 1
    assert "'modified'" in result.output
    assert "'last tuesday'" in result.output
    assert not fg.insert.called


@pytest.mark.parametrize(
    "value", ["05/11/2026 10:00", "13/11/2026 10:00", "11/05/2026"]
)
def test_insert_refuses_a_day_month_value_instead_of_guessing(
    mock_project, tmp_path, value
):
    result, fg = _insert(
        mock_project,
        tmp_path,
        f"id,modified\n1,{value}\n",
        [_feature("id", "bigint"), _feature("modified", "timestamp")],
    )
    assert result.exit_code == 1
    assert "not ISO 8601" in result.output
    assert "2026-11-05T10:00:00Z" in result.output
    assert "taken as UTC" in result.output
    assert not fg.insert.called


def test_insert_takes_an_iso_value_with_an_offset_as_that_instant(
    mock_project, tmp_path
):
    result, fg = _insert(
        mock_project,
        tmp_path,
        "id,modified\n1,2026-11-05T10:00:00+01:00\n",
        [_feature("id", "bigint"), _feature("modified", "timestamp")],
    )
    assert result.exit_code == 0, result.output
    assert (
        fg.insert.call_args[0][0]["modified"][0].isoformat()
        == "2026-11-05T09:00:00+00:00"
    )


def test_insert_parses_a_date_column_into_dates(mock_project, tmp_path):
    result, fg = _insert(
        mock_project,
        tmp_path,
        "id,day\n1,2026-11-30\n",
        [_feature("id", "bigint"), _feature("day", "date")],
    )
    assert result.exit_code == 0, result.output
    assert str(fg.insert.call_args[0][0]["day"][0]) == "2026-11-30"


def test_create_passes_a_string_event_time_to_the_sdk_as_today(mock_project):
    fs = mock_project.get_feature_store.return_value
    result = CliRunner().invoke(
        cli,
        ["fg", "create", "docs", "--features", "id:bigint,modified:string"]
        + ["--event-time", "modified"],
    )
    assert result.exit_code == 0, result.output
    assert fs.create_feature_group.call_args.kwargs["event_time"] == "modified"


# --- files cat -----------------------------------------------------------


def _hopsfs(mock_project, content: bytes):
    api = mock_project.get_dataset_api.return_value
    api.get.return_value = {"attributes": {"size": len(content)}}

    def download(path, local_path=None, overwrite=False):
        target = os.path.join(local_path, os.path.basename(path))
        with open(target, "wb") as fd:
            fd.write(content)
        return target

    api.download.side_effect = download
    return api


def test_files_cat_prints_the_head_of_a_text_file(mock_project):
    _hopsfs(mock_project, b"".join(b"line %d\n" % i for i in range(500)))
    result = CliRunner().invoke(cli, ["files", "cat", "Resources/a.txt", "--head", "3"])
    assert result.exit_code == 0, result.output
    assert result.stdout == "line 0\nline 1\nline 2\n"
    assert "first 3 lines" in result.stderr


def test_files_cat_defaults_to_200_lines(mock_project):
    _hopsfs(mock_project, b"".join(b"line %d\n" % i for i in range(500)))
    result = CliRunner().invoke(cli, ["files", "cat", "Resources/a.txt"])
    assert result.exit_code == 0, result.output
    assert result.stdout.count("\n") == 200


def test_files_cat_caps_the_characters(mock_project):
    _hopsfs(mock_project, b"x" * 100_000)
    result = CliRunner().invoke(
        cli, ["files", "cat", "Resources/a.txt", "--head", "1000"]
    )
    assert result.exit_code == 0, result.output
    assert len(result.stdout.strip()) == 30_000


def test_files_cat_prints_a_short_file_whole_and_quiet(mock_project):
    _hopsfs(mock_project, "héllo\nbye".encode())
    result = CliRunner().invoke(cli, ["files", "cat", "Resources/a.txt"])
    assert result.exit_code == 0, result.output
    assert result.stdout == "héllo\nbye\n"
    assert "Showing" not in result.stderr


@pytest.mark.parametrize("content", [b"PK\x03\x04\x00\x00abc", b"\xff\xfe\xfa text"])
def test_files_cat_refuses_a_binary_file(mock_project, content):
    _hopsfs(mock_project, content)
    result = CliRunner().invoke(cli, ["files", "cat", "Resources/a.bin"])
    assert result.exit_code == 1
    assert "not a text file" in result.output
    assert "files download" in result.output


def test_files_cat_refuses_a_nul_byte_past_the_head(mock_project):
    _hopsfs(mock_project, b"text\n" * 100_000 + b"\0tail")
    result = CliRunner().invoke(cli, ["files", "cat", "Resources/a.dat"])
    assert result.exit_code == 1
    assert "not a text file" in result.output


def test_files_cat_refuses_a_huge_file_before_downloading(mock_project):
    api = _hopsfs(mock_project, b"x")
    api.get.return_value = {"attributes": {"size": 10**9}}
    result = CliRunner().invoke(cli, ["files", "cat", "Resources/big.csv"])
    assert result.exit_code == 1
    assert "files download" in result.output
    assert not api.download.called


# --- app status ----------------------------------------------------------


def test_app_status_answers_as_info(mock_project):
    from tests.cli.test_app import _fake_app

    apps = mock_project.get_app_api.return_value
    apps.get_app.return_value = _fake_app(name="dash", state="RUNNING", serving=True)
    status = CliRunner().invoke(cli, ["app", "status", "dash"])
    info = CliRunner().invoke(cli, ["app", "info", "dash"])
    assert status.exit_code == 0, status.output
    assert status.output == info.output
    assert "RUNNING" in status.output


# --- create-external on a HopsFS source ------------------------------------


def _hopsfs_source(mock_project, names, exists):
    mock_project.backing_name = "demo"
    fs = mock_project.get_feature_store.return_value
    connector = mock.MagicMock()
    connector.type = "HOPSFS"
    connector._hopsfs_path = "/Projects/demo/ga_files"
    connector._dataset_name = "ga_files"
    fs.get_data_source.return_value = DataSource(storage_connector=connector)
    api = mock_project.get_dataset_api.return_value
    api.exists.side_effect = lambda p: exists(p)
    api.list.return_value = [f"/ga_files/{n}" for n in names]
    return fs, api


def _external(path="traffic"):
    return CliRunner().invoke(
        cli,
        ["fg", "create-external", "ga", "--connector", "src", "--path", path]
        + ["--data-format", "csv"],
    )


def test_create_external_names_a_missing_path_and_lists_the_dataset(mock_project):
    fs, api = _hopsfs_source(mock_project, ["pages", "events"], lambda p: False)
    result = _external()
    assert result.exit_code == 1
    assert (
        "traffic does not exist in dataset ga_files; it has 2 entries: events, pages"
        in result.output
    )
    api.exists.assert_called_with("ga_files/traffic")
    assert not fs.create_external_feature_group.called


def test_create_external_says_an_empty_dataset_is_empty(mock_project):
    fs, _ = _hopsfs_source(mock_project, [], lambda p: False)
    result = _external()
    assert result.exit_code == 1
    assert (
        "traffic does not exist in dataset ga_files: the dataset is empty"
        in result.output
    )
    assert not fs.create_external_feature_group.called


def test_create_external_goes_on_when_the_path_exists(mock_project):
    fs, _ = _hopsfs_source(mock_project, ["traffic"], lambda p: True)
    result = _external()
    assert result.exit_code == 0, result.output
    assert fs.create_external_feature_group.called


def test_files_ls_answers_as_list(mock_project):
    api = mock_project.get_dataset_api.return_value
    api.list.return_value = ["Resources/a.txt"]
    listed = CliRunner().invoke(cli, ["files", "list", "Resources"])
    short = CliRunner().invoke(cli, ["files", "ls", "Resources"])
    assert short.exit_code == 0, short.output
    assert short.output == listed.output
    assert "a.txt" in short.output
