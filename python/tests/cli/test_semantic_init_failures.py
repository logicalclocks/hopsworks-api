"""CliRunner tests for ``hops semantic init`` paths beyond test_semantic_init: failing gh calls and a compile with warnings."""

from __future__ import annotations

import subprocess
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import git as git_cmd
from hopsworks.cli.commands import semantic
from hopsworks.cli.main import cli
from hopsworks_common.core.dataset_api import DatasetApi
from hopsworks_common.core.git_api import GitApi
from hopsworks_common.core.semantic_layer_api import SemanticLayerApi
from hopsworks_common.git_repo import GitRepo
from hopsworks_common.semantic_layer import (
    SemanticBuild,
    SemanticIssue,
    SemanticProject,
)


@pytest.fixture
def sl(mock_project):
    api = mock.Mock(spec=SemanticLayerApi)
    api.get_project.return_value = None
    api._mandatory_tags.return_value = set()
    api._absolute_path.side_effect = lambda path: f"/Projects/demo/{path}"
    mock_project.get_semantic_layer_api.return_value = api
    return api


@pytest.fixture
def datasets(mock_project):
    api = mock.Mock(spec=DatasetApi)
    api.exists.return_value = False
    mock_project.get_dataset_api.return_value = api
    return api


@pytest.fixture
def git_api(mock_project):
    api = mock.Mock(spec=GitApi)
    api._clone.return_value = mock.Mock(
        spec=GitRepo, path="/Projects/demo/Resources/semantic/metrics", id=31
    )
    mock_project.get_git_api.return_value = api
    return api


# How init asks whether the GitHub CLI has a login of its own.
_OWN_LOGIN = ["gh", "auth", "token"]


def _shell(monkeypatch, answers):
    """Answer each gh or git command by its first three words; anything else succeeds, and the GitHub CLI is logged in."""
    calls = []
    remote = []

    def run(args, cwd=None, timeout=120, env=None):
        calls.append(list(args))
        default = (0, "gho_secret\n", "") if args[:3] == _OWN_LOGIN else (0, "", "")
        if args[:3] == ["git", "remote", "add"]:
            remote.append(args[4])
        if args[:3] == ["git", "remote", "get-url"]:
            # git pushes where the remote says.
            default = (0, f"{remote[-1]}\n", "")
        code, out, err = answers.get(tuple(args[:3]), default)
        return subprocess.CompletedProcess(args, code, out, err)

    monkeypatch.setattr(semantic, "_sh", run)
    return calls


@pytest.fixture(autouse=True)
def github(monkeypatch):
    """GitHub says the GitHub CLI's token is octo's, and git sends no header of its own."""
    answer = {"check": ("ok", "octo", {"repo"})}
    monkeypatch.setattr(
        semantic.github_host, "token_check", lambda host, token: answer["check"]
    )
    monkeypatch.setattr(
        semantic.github_host, "sends_authorization", lambda url, **where: False
    )
    return answer


def _init_new(*extra):
    return CliRunner().invoke(
        cli, ["semantic", "init", "sales", "--repo", "new", "--yes", *extra]
    )


@pytest.fixture
def no_provider(monkeypatch):
    find = mock.Mock(return_value=None)
    monkeypatch.setattr(git_cmd, "find_provider", find)

    def saved(username, token, host):
        # What was registered is the account's provider from then on.
        find.return_value = mock.Mock(username=username)
        return True

    register = mock.Mock(side_effect=saved)
    monkeypatch.setattr(git_cmd, "register_provider_if_absent", register)
    return register


def test_a_failed_gh_command_names_it_with_its_error(
    sl, datasets, no_provider, monkeypatch
):
    _shell(
        monkeypatch,
        {
            ("gh", "repo", "view"): (1, "", ""),
            ("gh", "repo", "create"): (1, "", "HTTP 401: Bad credentials\n"),
        },
    )
    result = _init_new()
    assert result.exit_code == 1
    assert "`gh repo create` failed: HTTP 401: Bad credentials" in result.output
    sl.create_project.assert_not_called()


def test_a_failed_gh_command_without_stderr_shows_its_stdout(sl, datasets, monkeypatch):
    monkeypatch.setattr(
        git_cmd, "find_provider", mock.Mock(return_value=mock.Mock(username="octo"))
    )
    _shell(
        monkeypatch,
        {
            ("gh", "repo", "view"): (1, "", ""),
            ("gh", "repo", "create"): (1, "name already exists\n", ""),
        },
    )
    result = _init_new()
    assert result.exit_code == 1
    assert "`gh repo create` failed: name already exists" in result.output


def test_without_a_free_repository_name_nothing_is_created(
    sl, datasets, no_provider, monkeypatch
):
    calls = _shell(monkeypatch, {})
    result = _init_new()
    assert result.exit_code == 1
    assert "No free repository name after hops-semantic-sales-99." in result.output
    assert not [c for c in calls if c[:3] == ["gh", "repo", "create"]]
    no_provider.assert_not_called()


@pytest.mark.parametrize(
    "answer", [(1, "", "no oauth token\n"), (0, "  \n", "")], ids=["fails", "empty"]
)
def test_without_a_gh_token_or_a_provider_nothing_is_registered_or_created(
    sl, datasets, no_provider, monkeypatch, answer
):
    calls = _shell(monkeypatch, {("gh", "auth", "token"): answer})
    result = _init_new()
    assert result.exit_code == 1
    assert "--repo new needs a GitHub login" in result.output
    no_provider.assert_not_called()
    assert calls == [["gh", "auth", "token", "--hostname", "github.com"]]


def test_a_valid_build_with_warnings_is_fetched_again_for_its_issues(
    sl, datasets, git_api
):
    sp = mock.Mock(spec=SemanticProject)
    sp.name, sp.root_path = "sales", "/Projects/demo/Resources/semantic/metrics"
    sp.compile.return_value = SemanticBuild(id=3, status="VALID", warning_count=1)
    sp.get_build.return_value = SemanticBuild(
        id=3,
        status="VALID",
        warning_count=1,
        issues=[SemanticIssue(level="WARNING", rule="DESCRIPTIONS", message="add one")],
    )
    sl.create_project.return_value = sp
    result = CliRunner().invoke(
        cli, ["semantic", "init", "sales", "--repo", "https://github.com/acme/m.git"]
    )
    assert result.exit_code == 0, result.output
    sp.get_build.assert_called_once_with(3)
    assert "DESCRIPTIONS" in result.output


@pytest.mark.parametrize(
    ("error", "found", "code", "message"),
    [
        (FileNotFoundError("gh"), None, 127, "gh: not found"),
        # A PATH entry the user may not read fails a missing program's lookup this way.
        (PermissionError("gh"), None, 127, "gh: not found"),
        (PermissionError("gh"), "/usr/bin/gh", 126, "gh: permission denied"),
    ],
    ids=["missing", "missing-behind-unreadable-path", "not-runnable"],
)
def test_a_program_that_cannot_start_exits_as_in_a_shell(
    monkeypatch, error, found, code, message
):
    monkeypatch.setattr(semantic.subprocess, "run", mock.Mock(side_effect=error))
    monkeypatch.setattr(semantic.shutil, "which", lambda _program, mode: found)
    result = semantic._sh(["gh", "auth", "status"])
    assert result.returncode == code
    assert result.stderr == message
