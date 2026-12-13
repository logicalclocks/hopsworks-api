"""``hops git provider`` against a GitProviderApi whose HTTP methods are faked."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.main import cli
from hopsworks_common.core.git_provider_api import GitProviderApi
from hopsworks_common.git_provider import GitProvider


@pytest.fixture
def registry(authed_config, monkeypatch):
    """Serve registered providers from a list and record writes and deletes."""
    providers: list[GitProvider] = []
    writes: list[tuple] = []
    deletes: list[tuple] = []
    monkeypatch.setattr(session, "get_project", lambda ctx: mock.sentinel.project)
    monkeypatch.setattr(GitProviderApi, "_get_providers", lambda self: providers)
    monkeypatch.setattr(
        GitProviderApi,
        "_set_provider",
        lambda self, *args: writes.append(args),
    )
    monkeypatch.setattr(
        GitProviderApi,
        "_delete_provider",
        lambda self, *args: deletes.append(args),
    )
    return providers, writes, deletes


def _provider(name, username, host=None) -> GitProvider:
    return GitProvider(username=username, git_provider=name, host=host)


def test_list_says_how_to_add_one_when_none_is_registered(registry):
    result = CliRunner().invoke(cli, ["git", "provider", "list"])
    assert result.exit_code == 0, result.output
    assert "No Git providers registered" in result.output


def test_list_tolerates_a_backend_that_answers_none(registry, monkeypatch):
    monkeypatch.setattr(GitProviderApi, "_get_providers", lambda self: None)
    result = CliRunner().invoke(cli, ["--json", "git", "provider", "list"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {"providers": []}


def test_list_json_shows_a_missing_host_as_empty(registry):
    providers, _, _ = registry
    providers.append(_provider("GitHub", "jim"))
    result = CliRunner().invoke(cli, ["--json", "git", "provider", "list"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == {
        "providers": [{"provider": "GitHub", "host": "", "username": "jim"}]
    }


def test_set_skips_entries_of_other_providers_and_hosts(registry):
    providers, writes, _ = registry
    providers += [
        _provider("GitLab", "jim", "gitlab.com"),
        _provider("GitHub", "jim", "github.example.com"),
    ]
    result = CliRunner().invoke(
        cli, ["git", "provider", "set", "--username", "jim", "--token", "t"]
    )
    assert result.exit_code == 0, result.output
    assert writes == [("GitHub", "jim", "t", "github.com")]
    assert "Registered GitHub token for github.com" in result.output


def test_set_treats_an_entry_without_host_as_the_default_host(registry):
    providers, writes, _ = registry
    providers.append(_provider("GitHub", "jim"))
    result = CliRunner().invoke(
        cli, ["--json", "git", "provider", "set", "--username", "jim", "--token", "t"]
    )
    assert result.exit_code == 0, result.output
    assert writes == []
    assert json.loads(result.output) == {
        "provider": "GitHub",
        "host": "github.com",
        "username": "jim",
        "registered": False,
        "reason": "already registered",
    }


def test_set_json_reports_the_registration_on_a_custom_host(registry):
    _, writes, _ = registry
    result = CliRunner().invoke(
        cli,
        [
            "--json",
            "git",
            "provider",
            "set",
            "--provider",
            "GitLab",
            "--host",
            " git.corp.example ",
            "--username",
            "jim",
            "--token",
            "t",
        ],
    )
    assert result.exit_code == 0, result.output
    assert writes == [("GitLab", "jim", "t", "git.corp.example")]
    assert json.loads(result.output)["registered"] is True


def test_set_rejects_an_unknown_provider_before_logging_in(registry):
    result = CliRunner().invoke(
        cli,
        ["git", "provider", "set", "--provider", "svn", "--username", "j"],
    )
    assert result.exit_code != 0
    assert "unknown provider 'svn'" in result.output


def test_delete_json_reports_the_removal(registry):
    providers, _, deletes = registry
    providers.append(_provider("BitBucket", "jim", "bitbucket.org"))
    result = CliRunner().invoke(
        cli, ["--json", "git", "provider", "delete", "--provider", "bitbucket"]
    )
    assert result.exit_code == 0, result.output
    assert deletes == [("BitBucket", "bitbucket.org")]
    assert json.loads(result.output) == {
        "provider": "BitBucket",
        "host": "bitbucket.org",
        "deleted": True,
    }


def test_delete_says_what_is_missing(registry):
    result = CliRunner().invoke(cli, ["git", "provider", "delete"])
    assert result.exit_code == 1
    assert "No GitHub token registered for github.com." in result.output


@pytest.fixture
def gh(monkeypatch):
    """The GitHub CLI: its own login, what its token may do, and the logins it is asked to make."""
    from hopsworks.cli import github_host

    state = mock.Mock(credential=None, after_login=("octo", "gho_new"), runs=[], code=0)
    state.scopes = {"repo", "read:org", "gist", "workflow"}

    def run(cmd, env=None, check=False):
        state.runs.append((cmd, env))
        if cmd[:3] == ["gh", "auth", "login"] and state.code == 0:
            state.credential = state.after_login
        return mock.Mock(returncode=state.code)

    monkeypatch.setattr("subprocess.run", run)
    monkeypatch.setattr(github_host, "gh_credential", lambda host: state.credential)
    monkeypatch.setattr(github_host, "token_scopes", lambda host, token: state.scopes)
    return state


def _login(*extra):
    return CliRunner().invoke(cli, ["git", "provider", "login", *extra])


def test_login_logs_gh_in_without_delete_repo_and_saves_it_for_the_account(
    registry, gh, monkeypatch
):
    _, writes, _ = registry
    monkeypatch.setenv("GH_TOKEN", "exported")
    result = _login()
    assert result.exit_code == 0, result.output
    cmd, env = gh.runs[0]
    assert cmd == [
        "gh",
        "auth",
        "login",
        "--hostname",
        "github.com",
        "--git-protocol",
        "https",
        "--web",
        "--scopes",
        "workflow",
    ]
    assert env["GH_PROMPT_DISABLED"] == "1"
    assert "GH_TOKEN" not in env
    assert gh.runs[1][0] == ["gh", "auth", "setup-git", "--hostname", "github.com"]
    assert writes == [("GitHub", "octo", "gho_new", "github.com")]
    assert "gho_new" not in result.output
    # Said before the login starts: the credential is the whole account's.
    assert "every project, job and terminal of yours uses it" in result.output


def test_login_leaves_a_registered_provider_alone(registry, gh):
    providers, writes, _ = registry
    providers.append(_provider("GitHub", "jim", "github.com"))
    result = _login()
    assert result.exit_code == 0, result.output
    assert "already registered (username jim)" in result.output
    assert gh.runs == []
    assert writes == []


def test_login_saves_an_existing_gh_login_that_cannot_delete_repositories(registry, gh):
    _, writes, _ = registry
    gh.credential = ("octo", "gho_have")
    result = _login()
    assert result.exit_code == 0, result.output
    assert gh.runs == []
    assert writes == [("GitHub", "octo", "gho_have", "github.com")]


def test_login_does_not_save_a_gh_login_that_can_delete_repositories(registry, gh):
    _, writes, _ = registry
    gh.credential = ("octo", "gho_have")
    gh.scopes = {"repo", "delete_repo"}
    result = _login()
    assert result.exit_code == 1
    assert "delete_repo" in result.output
    assert "Account settings > Git providers" in result.output
    assert writes == []


def test_login_saves_nothing_when_the_scopes_are_not_known(registry, gh):
    _, writes, _ = registry
    gh.credential = ("octo", "gho_have")
    gh.scopes = None
    result = _login()
    assert result.exit_code == 1
    assert writes == []


def test_login_that_does_not_complete_saves_nothing(registry, gh):
    _, writes, _ = registry
    gh.code = 1
    result = _login()
    assert result.exit_code == 1
    assert "did not complete" in result.output
    assert writes == []


def test_login_keeps_a_provider_saved_while_it_ran(registry, gh, monkeypatch):
    providers, writes, _ = registry
    saved_meanwhile = gh.after_login

    def run(cmd, env=None, check=False):
        if cmd[:3] == ["gh", "auth", "login"]:
            gh.credential = saved_meanwhile
            providers.append(_provider("GitHub", "jim", "github.com"))
        return mock.Mock(returncode=0)

    monkeypatch.setattr("subprocess.run", run)
    result = _login()
    assert result.exit_code == 0, result.output
    assert "registered meanwhile (username jim)" in result.output
    assert writes == []
