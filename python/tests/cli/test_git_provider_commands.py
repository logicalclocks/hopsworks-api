"""``hops git provider`` against a GitProviderApi whose HTTP methods are faked."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.commands import git as git_cmd
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import RestAPIError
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
        GitProviderApi, "_get_github_login_scopes", lambda self: {"state": "NONE"}
    )
    monkeypatch.setattr(
        GitProviderApi,
        "_set_provider",
        # A save that must not replace a provider is recorded with a trailing True.
        lambda self, *args, create_only=False: writes.append(
            (*args, True) if create_only else args
        ),
    )
    monkeypatch.setattr(
        GitProviderApi,
        "_delete_provider",
        lambda self, *args: (
            deletes.append(args),
            providers.__setitem__(
                slice(None),
                [p for p in providers if (p.git_provider, p.host) != args],
            ),
        ),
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


@pytest.mark.parametrize(
    ("answer", "shown"),
    [
        ({"state": "OK", "scopes": ["read:org", "read:user"]}, "read:org read:user"),
        ({"state": "OK", "scopes": []}, "public information only"),
        ({"state": "REFUSED"}, "refused by GitHub: log in again"),
    ],
)
def test_list_shows_what_the_github_com_login_may_do(
    registry, monkeypatch, answer, shown
):
    providers, _, _ = registry
    providers.append(_provider("GitHub", "octo", "github.com"))
    providers.append(_provider("GitHub", "octo", "git.corp.example"))
    monkeypatch.setattr(GitProviderApi, "_get_github_login_scopes", lambda self: answer)
    result = CliRunner().invoke(cli, ["--json", "git", "provider", "list"])
    assert result.exit_code == 0, result.output
    rows = json.loads(result.output)["providers"]
    assert rows[0]["scopes"] == shown
    # Another host's token is not the backend's login.
    assert "scopes" not in rows[1]


def test_list_shows_no_scopes_a_backend_cannot_tell(registry, monkeypatch):
    providers, _, _ = registry
    providers.append(_provider("GitHub", "octo", "github.com"))

    def gone(self):
        raise RestAPIError("url", mock.Mock(status_code=404, json=dict))

    monkeypatch.setattr(GitProviderApi, "_get_github_login_scopes", gone)
    result = CliRunner().invoke(cli, ["--json", "git", "provider", "list"])
    assert result.exit_code == 0, result.output
    assert "scopes" not in json.loads(result.output)["providers"][0]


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


def test_delete_of_a_host_that_is_not_listed_is_still_sent(registry):
    _, _, deletes = registry
    result = CliRunner().invoke(cli, ["--json", "git", "provider", "delete"])
    assert result.exit_code == 0, result.output
    assert deletes == [("GitHub", "github.com")]
    assert json.loads(result.output) == {
        "provider": "GitHub",
        "host": "github.com",
        "deleted": True,
        "listed": False,
    }


def test_delete_says_what_is_missing_on_a_backend_that_does(registry, monkeypatch):
    def gone(self, *args):
        raise RestAPIError("url", mock.Mock(status_code=404, json=dict))

    monkeypatch.setattr(GitProviderApi, "_delete_provider", gone)
    result = CliRunner().invoke(cli, ["git", "provider", "delete"])
    assert result.exit_code == 1
    assert "No GitHub token registered for github.com." in result.output


@pytest.fixture
def gh(monkeypatch, registry, tmp_path):
    """The browser login `gh` makes for the account, and what GitHub says of its token."""
    from hopsworks.cli import github_host

    state = SimpleNamespace(
        runs=[],
        code=0,
        check=("ok", "octo", {"repo", "read:org", "gist", "workflow"}),
        # The token of the login gh has of its own, and its configuration directory.
        own="",
        config=tmp_path / "gh",
    )
    state.config.mkdir()

    def run(cmd, env=None, check=False, **kwargs):
        state.runs.append((cmd, env))
        if cmd[:3] == ["gh", "auth", "token"]:
            if "GH_CONFIG_DIR" not in env:
                # Asked of gh's own configuration, before any login is made.
                return SimpleNamespace(
                    returncode=0 if state.own else 1, stdout=state.own, stderr=""
                )
            return SimpleNamespace(returncode=0, stdout="gho_new\n", stderr="")
        return SimpleNamespace(returncode=state.code)

    def not_offered(self, scopes):
        # A cluster whose admin turned the backend's device login off: the login falls back to gh.
        raise RestAPIError(
            "url",
            mock.Mock(
                status_code=400,
                reason="Bad Request",
                content=b"",
                json=lambda: {"errorCode": 500042},
            ),
        )

    monkeypatch.setattr(GitProviderApi, "_start_github_device_login", not_offered)
    monkeypatch.delenv("GH_CONFIG_DIR", raising=False)
    monkeypatch.setattr(git_cmd, "_gh_config_dir", lambda: state.config)
    monkeypatch.setattr("subprocess.run", run)
    monkeypatch.setattr(github_host, "token_check", lambda host, token: state.check)
    return state


def _login(*extra):
    return CliRunner().invoke(cli, ["git", "provider", "login", *extra])


def test_login_makes_a_login_of_its_own_and_saves_it_only_if_absent(
    registry, gh, monkeypatch
):
    _, writes, _ = registry
    monkeypatch.setenv("GH_TOKEN", "exported")
    result = _login()
    assert result.exit_code == 0, result.output
    cmd, env = gh.runs[1]
    assert cmd == [
        "gh",
        "auth",
        "login",
        "--hostname",
        "github.com",
        "--web",
        "--insecure-storage",
        "--scopes",
        "workflow",
    ]
    assert env["GH_PROMPT_DISABLED"] == "1"
    assert "GH_TOKEN" not in env
    # A configuration directory of its own: the login gh has is neither read nor changed.
    assert env["GH_CONFIG_DIR"]
    assert gh.runs[2][1]["GH_CONFIG_DIR"] == env["GH_CONFIG_DIR"]
    assert len(gh.runs) == 3
    # createOnly: the backend refuses to replace a provider saved meanwhile.
    assert writes == [("GitHub", "octo", "gho_new", "github.com", True)]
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


@pytest.mark.parametrize(
    ("scopes", "why"),
    [
        ({"repo", "delete_repo"}, "can delete repositories"),
        (None, "does not list what the token may do"),
    ],
    ids=["delete_repo", "unverifiable"],
)
def test_login_saves_no_token_it_cannot_show_to_be_unable_to_delete(
    registry, gh, scopes, why
):
    _, writes, _ = registry
    gh.check = ("ok", "octo", scopes)
    result = _login()
    assert result.exit_code == 1
    assert why in result.output
    assert writes == []


def test_login_saves_nothing_when_github_does_not_say_whose_it_is(registry, gh):
    _, writes, _ = registry
    gh.check = ("unreachable", None, None)
    result = _login()
    assert result.exit_code == 1
    assert writes == []


def test_login_that_does_not_complete_saves_nothing(registry, gh):
    _, writes, _ = registry
    gh.code = 1
    result = _login()
    assert result.exit_code == 1
    assert "did not complete" in result.output
    assert len(gh.runs) == 2
    assert writes == []


def test_login_is_not_made_when_it_would_cost_gh_a_login_only_the_keyring_holds(
    registry, gh
):
    # gh clears the host's keyring entry when it logs in, whatever its configuration directory.
    _, writes, _ = registry
    gh.own = "gho_keyring\n"
    (gh.config / "hosts.yml").write_text("github.com:\n    user: mona\n")
    result = _login()
    assert result.exit_code == 1
    assert "system keyring" in result.output
    assert "hops git provider set" in result.output
    assert [cmd[:3] for cmd, _ in gh.runs] == [["gh", "auth", "token"]]
    assert writes == []


def test_login_is_not_made_when_where_gh_keeps_its_login_cannot_be_read(registry, gh):
    gh.own = "gho_keyring\n"
    result = _login()
    assert result.exit_code == 1
    assert "system keyring" in result.output


def test_login_is_made_beside_a_gh_login_kept_in_its_own_file(registry, gh):
    _, writes, _ = registry
    gh.own = "gho_file\n"
    (gh.config / "hosts.yml").write_text(
        "github.com:\n    user: mona\n    oauth_token: gho_file\n"
    )
    result = _login()
    assert result.exit_code == 0, result.output
    assert writes == [("GitHub", "octo", "gho_new", "github.com", True)]


def test_login_keeps_a_provider_the_backend_says_was_saved_meanwhile(
    registry, gh, monkeypatch
):
    from hopsworks_common.client.exceptions import RestAPIError

    def refused(self, *args, **kwargs):
        error = RestAPIError.__new__(RestAPIError)
        error.response = SimpleNamespace(status_code=409)
        raise error

    monkeypatch.setattr(GitProviderApi, "_set_provider", refused)
    result = _login()
    assert result.exit_code == 0, result.output
    assert "registered meanwhile" in result.output


@pytest.fixture
def backend(monkeypatch, registry):
    """The backend's device login: the scopes it was started with, and the answers of its polls."""
    state = SimpleNamespace(
        started=[],
        polls=[{"status": "COMPLETE", "username": "octo", "scopes": None}],
        sleeps=[],
        create_only=[],
    )

    def start(self, scopes):
        state.started.append(scopes)
        return {
            "deviceCode": "handle",
            "userCode": "BC59-FBEC",
            "verificationUri": "https://github.com/login/device",
            "expiresIn": 900,
            "interval": 5,
        }

    def poll(self, device_code, create_only=True):
        assert device_code == "handle"
        state.create_only.append(create_only)
        return state.polls.pop(0)

    monkeypatch.setattr(GitProviderApi, "_start_github_device_login", start)
    monkeypatch.setattr(GitProviderApi, "_poll_github_device_login", poll)
    monkeypatch.setattr(git_cmd.time, "sleep", state.sleeps.append)
    monkeypatch.setattr(
        "subprocess.run",
        lambda *a, **k: pytest.fail("gh must not be run for the backend's login"),
    )
    return state


@pytest.mark.parametrize(
    ("options", "scopes"),
    [
        ((), ["repo", "workflow", "read:org"]),
        (("--minimal",), ["read:org", "read:user"]),
        (("--public-only", "--no-workflow"), ["public_repo", "read:org"]),
        (("--no-org",), ["repo", "workflow"]),
    ],
)
def test_login_on_github_com_is_the_clusters_with_the_chosen_scopes(
    registry, backend, options, scopes
):
    _, writes, _ = registry
    backend.polls = [
        {"status": "PENDING"},
        {"status": "PENDING", "interval": 10},
        {"status": "COMPLETE", "username": "octo", "scopes": scopes},
    ]
    result = _login(*options)
    assert result.exit_code == 0, result.output
    assert backend.started == [scopes]
    assert "BC59-FBEC" in result.output
    assert "https://github.com/login/device" in result.output
    # The backend saves the login: the CLI never holds the token.
    assert writes == []
    assert "Saved the GitHub login for github.com (username octo)" in result.output
    # At the pace GitHub sets, a second over it.
    assert backend.sleeps == [6, 6, 11]


def test_login_names_the_scopes_github_did_not_grant(registry, backend):
    backend.polls = [{"status": "COMPLETE", "username": "octo", "scopes": ["repo"]}]
    result = _login()
    assert result.exit_code == 0, result.output
    assert "GitHub did not grant workflow, read:org." in result.output


def test_login_keeps_a_provider_saved_while_the_user_approved(registry, backend):
    backend.polls = [{"status": "EXISTS"}]
    result = _login()
    assert result.exit_code == 0, result.output
    assert "registered meanwhile" in result.output
    assert "Saved" not in result.output


@pytest.mark.parametrize(
    ("answer", "says"),
    [
        ({"status": "DENIED"}, "cancelled on GitHub"),
        ({"status": "EXPIRED"}, "code expired"),
    ],
)
def test_login_that_ends_without_a_login_saves_nothing(registry, backend, answer, says):
    backend.polls = [answer]
    result = _login()
    assert result.exit_code != 0
    assert says in result.output


@pytest.mark.parametrize(
    ("options", "says"),
    [
        (("--minimal", "--no-org"), "--minimal asks for metadata only"),
        (("--host", "acme.ghe.com", "--minimal"), "for a github.com login only"),
    ],
)
def test_login_refuses_options_it_cannot_honour(registry, backend, options, says):
    result = _login(*options)
    assert result.exit_code != 0
    assert says in result.output
    assert backend.started == []


def test_login_with_options_on_a_cluster_without_the_login_saves_nothing(registry, gh):
    _, writes, _ = registry
    result = _login("--minimal")
    assert result.exit_code != 0
    assert "does not offer the GitHub login with a choice" in result.output
    assert gh.runs == []
    assert writes == []


def _scopes_route_missing(self):
    raise RestAPIError("url", mock.Mock(status_code=404, json=dict))


@pytest.mark.parametrize(
    "options", [("--minimal",), ("--public-only",), ("--no-workflow",), ("--no-org",)]
)
def test_login_with_options_asks_for_no_code_from_a_backend_without_the_choice(
    registry, backend, monkeypatch, options
):
    # A backend from before the choice has the device login, and asks GitHub for its own permissions.
    monkeypatch.setattr(
        GitProviderApi, "_get_github_login_scopes", _scopes_route_missing
    )
    result = _login(*options)
    assert result.exit_code != 0
    assert "does not offer the GitHub login with a choice" in result.output
    assert backend.started == []


def test_login_without_options_works_with_a_backend_without_the_choice(
    registry, backend, monkeypatch
):
    monkeypatch.setattr(
        GitProviderApi, "_get_github_login_scopes", _scopes_route_missing
    )
    result = _login()
    assert result.exit_code == 0, result.output
    assert backend.started == [["repo", "workflow", "read:org"]]


def test_login_replaces_a_github_com_login_github_refuses(
    registry, backend, monkeypatch
):
    providers, writes, _ = registry
    providers.append(_provider("GitHub", "jim", "github.com"))
    monkeypatch.setattr(
        GitProviderApi, "_get_github_login_scopes", lambda self: {"state": "REFUSED"}
    )
    result = _login("--minimal")
    assert result.exit_code == 0, result.output
    assert "GitHub refuses the login saved for github.com" in result.output
    assert backend.started == [["read:org", "read:user"]]
    assert backend.create_only == [False]
    assert writes == []
    assert "Saved the GitHub login for github.com (username octo)" in result.output


@pytest.mark.parametrize("state", ["OK", "UNAVAILABLE", "NONE"])
def test_login_leaves_a_github_com_login_github_does_not_refuse(
    registry, backend, monkeypatch, state
):
    providers, _, _ = registry
    providers.append(_provider("GitHub", "jim", "github.com"))
    monkeypatch.setattr(
        GitProviderApi, "_get_github_login_scopes", lambda self: {"state": state}
    )
    result = _login()
    assert result.exit_code == 0, result.output
    assert "already registered (username jim)" in result.output
    assert backend.started == []


def test_login_does_not_replace_a_refused_login_where_the_cluster_cannot(
    registry, gh, monkeypatch
):
    providers, writes, _ = registry
    providers.append(_provider("GitHub", "jim", "github.com"))
    monkeypatch.setattr(
        GitProviderApi, "_get_github_login_scopes", lambda self: {"state": "REFUSED"}
    )
    result = _login()
    assert result.exit_code != 0
    assert "hops git provider delete" in result.output
    assert gh.runs == []
    assert writes == []
