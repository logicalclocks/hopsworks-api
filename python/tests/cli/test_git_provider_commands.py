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


def test_set_from_gh_registers_the_github_clis_login(registry, monkeypatch):
    from hopsworks.cli import github_host

    _, writes, _ = registry
    monkeypatch.setattr(
        github_host, "gh_credential", lambda host: ("octo", "gho_secret")
    )
    result = CliRunner().invoke(cli, ["git", "provider", "set", "--from-gh"])
    assert result.exit_code == 0, result.output
    assert writes == [("GitHub", "octo", "gho_secret", "github.com")]
    assert "gho_secret" not in result.output
    assert "username octo" in result.output


def test_set_from_gh_leaves_a_registered_provider_alone(registry, monkeypatch):
    from hopsworks.cli import github_host

    providers, writes, _ = registry
    providers.append(_provider("GitHub", "jim", "github.com"))
    asked = mock.Mock(return_value=("octo", "gho_secret"))
    monkeypatch.setattr(github_host, "gh_credential", asked)
    result = CliRunner().invoke(cli, ["git", "provider", "set", "--from-gh"])
    assert result.exit_code == 0, result.output
    assert writes == []
    asked.assert_not_called()


def test_set_from_gh_without_a_gh_login_registers_nothing(registry, monkeypatch):
    from hopsworks.cli import github_host

    _, writes, _ = registry
    monkeypatch.setattr(github_host, "gh_credential", lambda host: None)
    result = CliRunner().invoke(cli, ["git", "provider", "set", "--from-gh"])
    assert result.exit_code == 1
    assert "github-login" in result.output
    assert writes == []


@pytest.mark.parametrize(
    "extra",
    [["--username", "jim"], ["--token", "t"], ["--provider", "gitlab"]],
)
def test_set_from_gh_takes_no_username_token_or_other_provider(registry, extra):
    _, writes, _ = registry
    result = CliRunner().invoke(cli, ["git", "provider", "set", "--from-gh", *extra])
    assert result.exit_code == 2
    assert writes == []
