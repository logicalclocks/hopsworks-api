"""CliRunner tests for ``hops files`` beyond the listings in test_reads."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import files
from hopsworks.cli.main import cli
from hopsworks_common.core.dataset import Dataset
from hopsworks_common.core.dataset_api import DatasetApi
from hopsworks_common.core.inode import Inode


@pytest.fixture
def dataset_api(mock_project):
    api = mock.Mock(spec=DatasetApi)
    mock_project.get_dataset_api.return_value = api
    return api


def _inodes(*entries) -> list[Inode]:
    """Inodes as the SDK builds them from the backend's listing of a directory."""
    return Inode.from_response_json(
        {
            "items": [
                {"type": "inodeDTO", "attributes": attributes} for attributes in entries
            ]
        }
    )


def _file(name, size=1, directory="/Projects/demo/Resources"):
    return {"name": name, "path": f"{directory}/{name}", "dir": False, "size": size}


PAGE = files._PAGE_SIZE


@pytest.mark.parametrize(
    ("count", "offsets"),
    [(0, [0]), (PAGE, [0, PAGE]), (PAGE + 1, [0, PAGE])],
    ids=["empty", "one-full-page", "two-pages"],
)
def test_list_pages_until_a_short_page(dataset_api, count, offsets):
    entries = _inodes(*(_file(f"f{i}") for i in range(count)))

    def list_entries(path, offset, limit):
        return entries[offset : offset + limit]

    dataset_api._list_entries.side_effect = list_entries
    result = CliRunner().invoke(cli, ["--json", "files", "list", "Resources"])
    assert result.exit_code == 0, result.output
    rows = json.loads(result.output)
    assert [row["NAME"] for row in rows] == [f"/Resources/f{i}" for i in range(count)]
    calls = dataset_api._list_entries.call_args_list
    assert [call.kwargs["offset"] for call in calls] == offsets


def test_list_reports_a_failure(dataset_api):
    dataset_api._list_entries.side_effect = RuntimeError("boom")
    result = CliRunner().invoke(cli, ["files", "list", "nowhere"])
    assert result.exit_code == 1
    assert "Could not list 'nowhere': boom" in result.output


def test_list_shows_kind_and_size_of_each_entry(dataset_api):
    dataset_api._list_entries.return_value = _inodes(
        {"name": "sub", "path": "/Projects/demo/Resources/sub", "dir": True, "size": 0},
        _file("train.parquet", size=1024),
        _file("empty.txt", size=0),
    )
    result = CliRunner().invoke(cli, ["--json", "files", "list", "Resources"])
    assert result.exit_code == 0, result.output
    assert [(r["NAME"], r["KIND"], r["SIZE"]) for r in json.loads(result.output)] == [
        ("/Resources/sub", "dir", "-"),
        ("/Resources/train.parquet", "file", 1024),
        ("/Resources/empty.txt", "file", 0),
    ]


def _dataset(dataset_id: int, path: str) -> dict:
    name = path.rsplit("/", 1)[-1]
    return {
        "id": dataset_id,
        "name": name,
        "datasetType": "DATASET",
        "attributes": {"path": path},
    }


def test_list_of_the_project_root_shows_its_datasets(dataset_api):
    """A dataset shared from demo_archive keeps its full path: it is not in demo."""
    dataset_api._list_entries.return_value = Dataset.from_response_json(
        {
            "items": [
                _dataset(7, "/Projects/demo/Resources"),
                _dataset(8, "/Projects/demo_archive/shared"),
            ]
        }
    )
    result = CliRunner().invoke(cli, ["--json", "files", "list"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == [
        {"NAME": "/Resources", "KIND": "dir", "SIZE": "-"},
        {"NAME": "/Projects/demo_archive/shared", "KIND": "dir", "SIZE": "-"},
    ]
    dataset_api._list_entries.assert_called_once_with("/", offset=0, limit=PAGE)


@pytest.mark.parametrize(
    ("os_name", "path", "sent"),
    [
        ("nt", "Resources\\sub\\", "Resources/sub/"),
        ("nt", "Resources/sub", "Resources/sub"),
        ("posix", "Resources/a\\b", "Resources/a\\b"),
    ],
    ids=["windows-backslashes", "windows-slashes", "posix-backslash-in-a-name"],
)
def test_list_takes_a_windows_path_with_backslashes(
    dataset_api, monkeypatch, os_name, path, sent
):
    dataset_api._list_entries.return_value = []
    monkeypatch.setattr(files.os, "name", os_name)
    result = CliRunner().invoke(cli, ["files", "list", path])
    assert result.exit_code == 0, result.output
    dataset_api._list_entries.assert_called_once_with(sent, offset=0, limit=PAGE)


@pytest.mark.parametrize(
    ("path", "relative"),
    [
        ("/Projects/demo", ""),
        ("/Projects/demo/Resources", "/Resources"),
        ("/Projects/demo/Resources/Projects/demo/x", "/Resources/Projects/demo/x"),
        ("/Projects/demo_archive/shared", "/Projects/demo_archive/shared"),
    ],
)
def test_only_the_project_itself_is_made_relative(path, relative):
    assert files._project_relative(path, "demo") == relative


@pytest.mark.parametrize(
    ("created", "shown"), [("Resources/new", "Resources/new"), (None, "Resources/x")]
)
def test_mkdir_reports_the_created_path(dataset_api, created, shown):
    dataset_api.mkdir.return_value = created
    result = CliRunner().invoke(cli, ["files", "mkdir", "Resources/x"])
    assert result.exit_code == 0, result.output
    assert f"Created {shown}" in result.output


def test_mkdir_reports_a_failure(dataset_api):
    dataset_api.mkdir.side_effect = RuntimeError("exists")
    result = CliRunner().invoke(cli, ["files", "mkdir", "x"])
    assert result.exit_code == 1
    assert "mkdir failed: exists" in result.output


@pytest.mark.parametrize(
    ("remote", "upload_path"),
    [
        ("Resources/data.csv", "Resources"),
        ("data.csv", "."),
        ("Resources/dir", "Resources/dir"),
    ],
)
def test_upload_uses_the_parent_when_the_remote_names_the_file(
    dataset_api, tmp_path, remote, upload_path
):
    local = tmp_path / "data.csv"
    local.write_text("a\n")
    dataset_api.upload.return_value = None
    result = CliRunner().invoke(
        cli, ["files", "upload", str(local), remote, "--overwrite"]
    )
    assert result.exit_code == 0, result.output
    dataset_api.upload.assert_called_once_with(
        local_path=str(local), upload_path=upload_path, overwrite=True
    )
    assert f"Uploaded to {remote}" in result.output


def test_upload_of_a_folder_with_a_trailing_slash_is_named_as_without_it(
    dataset_api, tmp_path
):
    (tmp_path / "my_dir").mkdir()
    CliRunner().invoke(
        cli, ["files", "upload", f"{tmp_path}/my_dir/", "Resources/my_dir"]
    )
    assert dataset_api.upload.call_args.kwargs["upload_path"] == "Resources"


def test_upload_reports_a_failure(dataset_api, tmp_path):
    local = tmp_path / "data.csv"
    local.write_text("a\n")
    dataset_api.upload.side_effect = RuntimeError("quota")
    result = CliRunner().invoke(cli, ["files", "upload", str(local), "Resources"])
    assert result.exit_code == 1
    assert "Upload failed: quota" in result.output


def test_download_passes_destination_and_overwrite(dataset_api, tmp_path):
    dataset_api.download.return_value = str(tmp_path / "a.csv")
    result = CliRunner().invoke(
        cli,
        ["files", "download", "Resources/a.csv", "--output", str(tmp_path)]
        + ["--overwrite"],
    )
    assert result.exit_code == 0, result.output
    dataset_api.download.assert_called_once_with(
        path="Resources/a.csv", local_path=str(tmp_path), overwrite=True
    )
    assert "Downloaded to" in result.output


def test_download_reports_a_failure(dataset_api):
    dataset_api.download.side_effect = RuntimeError("missing")
    result = CliRunner().invoke(cli, ["files", "download", "x"])
    assert result.exit_code == 1
    assert "Download of 'x' failed: missing" in result.output


def test_share_sends_target_and_permission(dataset_api):
    result = CliRunner().invoke(
        cli,
        ["files", "share", "Resources/d", "--target", "other"]
        + ["--permission", "EDITABLE"],
    )
    assert result.exit_code == 0, result.output
    dataset_api.share.assert_called_once_with(
        "Resources/d", target_project="other", permission="EDITABLE"
    )
    assert "Shared Resources/d with project 'other' (EDITABLE)" in result.output


def test_unshare_revokes_the_share(dataset_api):
    result = CliRunner().invoke(
        cli, ["files", "unshare", "Resources/d", "--target", "other"]
    )
    assert result.exit_code == 0, result.output
    dataset_api.unshare.assert_called_once_with("Resources/d", target_project="other")
    assert "Unshared Resources/d from project 'other'" in result.output


@pytest.mark.parametrize(
    ("command", "error", "message"),
    [
        ("share", PermissionError("not a data owner"), "Error: not a data owner"),
        ("share", RuntimeError("down"), "Share failed: down"),
        ("unshare", PermissionError("not a data owner"), "Error: not a data owner"),
        ("unshare", RuntimeError("down"), "Unshare failed: down"),
    ],
)
def test_share_and_unshare_report_failures(dataset_api, command, error, message):
    getattr(dataset_api, command).side_effect = error
    result = CliRunner().invoke(cli, ["files", command, "d", "--target", "other"])
    assert result.exit_code == 1
    assert message in result.output


@pytest.mark.parametrize(
    ("args", "stdin"), [(["--yes"], None), ([], "y\n"), (["--json"], None)]
)
def test_remove_deletes_after_confirmation_or_yes(dataset_api, args, stdin):
    result = CliRunner().invoke(cli, ["files", "remove", "d", *args], input=stdin)
    assert result.exit_code == 0, result.output
    dataset_api.remove.assert_called_once_with("d")


def test_remove_aborts_when_not_confirmed(dataset_api):
    result = CliRunner().invoke(cli, ["files", "remove", "d"], input="n\n")
    assert result.exit_code == 1
    assert "Aborted" in result.output
    dataset_api.remove.assert_not_called()


def test_remove_reports_a_failure(dataset_api):
    dataset_api.remove.side_effect = RuntimeError("busy")
    result = CliRunner().invoke(cli, ["files", "remove", "d", "--yes"])
    assert result.exit_code == 1
    assert "Remove failed: busy" in result.output
