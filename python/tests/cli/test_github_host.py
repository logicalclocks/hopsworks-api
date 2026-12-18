"""Tests for the cluster's GitHub host and the token saved for it."""

from __future__ import annotations

import os
import subprocess
from types import SimpleNamespace

import pytest
from hopsworks.cli import github_host


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "github.com"),
        ("", "github.com"),
        ("Octo.GHE.com", "octo.ghe.com"),
        ("octo.ghe.com/api", "github.com"),
        ("https://octo.ghe.com", "github.com"),
        ("localhost", "github.com"),
    ],
)
def test_host(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("GH_HOST", raising=False)
    else:
        monkeypatch.setenv("GH_HOST", value)
    assert github_host.host() == expected


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("github.com", True),
        ("GitHub.com", True),
        ("octo.ghe.com", True),
        ("corp.example", True),
        ("github.com.evil.io", False),
        ("evilghe.com", False),
        ("ghe.com", False),
        ("gitlab.com", False),
    ],
)
def test_is_github(monkeypatch, name, expected):
    monkeypatch.setenv("GH_HOST", "corp.example")
    assert github_host.is_github(name) is expected


def test_api_base():
    assert github_host.api_base("github.com") == "https://api.github.com"
    assert github_host.api_base("octo.ghe.com") == "https://api.octo.ghe.com"
    assert github_host.api_base("git.corp.example") == "https://git.corp.example/api/v3"


def test_credential_for_takes_only_the_exact_host(tmp_path):
    credentials = tmp_path / ".git-credentials"
    credentials.write_text(
        "https://me:public-token@github.com\n"
        "https://me:tenant%2Ftoken@octo.ghe.com\n"
        "https://me:lookalike@octo.ghe.com.evil.io\n"
        "http://me:plain@corp.example\n",
        encoding="utf-8",
        newline="\n",
    )
    assert github_host.credential_for("github.com", credentials) == "public-token"
    assert github_host.credential_for("OCTO.ghe.com", credentials) == "tenant/token"
    assert github_host.credential_for("corp.example", credentials) is None
    assert github_host.credential_for("other.ghe.com", credentials) is None
    assert github_host.credential_for("github.com", tmp_path / "missing") is None


def test_account_credential_reads_a_jupyter_servers_combined_mount(tmp_path):
    (tmp_path / "data").write_text(
        "https://gl:lab@gitlab.com https://me:jupyter-token@github.com",
        encoding="utf-8",
    )
    assert github_host.account_credential("github.com", tmp_path) == (
        True,
        ("me", "jupyter-token"),
    )


def test_account_credential_prefers_a_terminals_github_file_even_when_empty(tmp_path):
    # A Terminal keeps an empty `github` file once the GitHub credential is removed.
    (tmp_path / "github").write_text("", encoding="utf-8")
    (tmp_path / "data").write_text("https://me:old@github.com", encoding="utf-8")
    assert github_host.account_credential("github.com", tmp_path) == (True, None)


def test_account_credential_reads_the_mount_for_the_exact_host(tmp_path):
    assert github_host.account_credential("github.com", tmp_path / "absent") == (
        False,
        None,
    )
    # Mounted without a GitHub file: the account has no GitHub credential.
    assert github_host.account_credential("github.com", tmp_path) == (True, None)
    (tmp_path / "github").write_text(
        "https://me%40corp:to%2Fken@github.com https://t:tenant@octo.ghe.com",
        encoding="utf-8",
    )
    assert github_host.account_credential("GitHub.com", tmp_path) == (
        True,
        ("me@corp", "to/ken"),
    )
    assert github_host.account_credential("octo.ghe.com", tmp_path) == (
        True,
        ("t", "tenant"),
    )
    # Mounted, and the account has none for the host: not the same as no mount.
    assert github_host.account_credential("other.ghe.com", tmp_path) == (True, None)
    (tmp_path / "github").write_text("", encoding="utf-8")
    assert github_host.account_credential("github.com", tmp_path) == (True, None)


def _no_global_helper(monkeypatch, tmp_path):
    """Git with an empty global config of its own, so a test never touches the developer's."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    (tmp_path / "gitconfig").write_text("", encoding="utf-8")
    # No gh login of its own, whatever the developer's machine has.
    monkeypatch.setattr(github_host, "gh_login", lambda name: False)
    # git is asked from a directory with no repository configuration of its own.
    monkeypatch.chdir(tmp_path)


def _helper(tmp_path):
    return subprocess.run(
        ["git", "config", "--global", "--get", "credential.helper"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()


def test_sync_replaces_the_credential_of_the_host_and_keeps_the_others(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    credentials = tmp_path / ".git-credentials"
    credentials.write_text(
        "https://old:old-token@github.com\nhttps://me:lab@gitlab.com\n",
        encoding="utf-8",
        newline="\n",
    )
    assert github_host.sync("github.com", ("me@corp", "to/ken"), credentials)
    text = credentials.read_text(encoding="utf-8")
    # The previous user of the host is gone: git would have pushed as it.
    assert "old-token" not in text
    assert "https://me:lab@gitlab.com" in text
    assert github_host.credential_for("github.com", credentials) == "to/ken"
    if os.name == "posix":
        assert credentials.stat().st_mode & 0o777 == 0o600
    # git had no credential helper, so the store becomes it.
    assert _helper(tmp_path) == "store"


def test_sync_removes_a_credential_the_account_no_longer_holds(tmp_path, monkeypatch):
    _no_global_helper(monkeypatch, tmp_path)
    credentials = tmp_path / ".git-credentials"
    credentials.write_text(
        "https://old:old-token@github.com\nhttps://me:lab@gitlab.com\n",
        encoding="utf-8",
        newline="\n",
    )
    github_host.sync("github.com", None, credentials)
    assert github_host.credential_for("github.com", credentials) is None
    assert github_host.credential_for("gitlab.com", credentials) == "lab"
    assert _helper(tmp_path) == ""


def test_sync_writes_nothing_when_in_step_and_keeps_a_chosen_helper(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    subprocess.run(
        ["git", "config", "--global", "credential.helper", "cache"], check=True
    )
    credentials = tmp_path / ".git-credentials"
    credentials.write_text(
        "https://me:token@github.com\n", encoding="utf-8", newline="\n"
    )
    before = credentials.stat().st_mtime_ns
    github_host.sync("github.com", ("me", "token"), credentials)
    assert credentials.stat().st_mtime_ns == before
    github_host.sync("github.com", ("me", "next"), credentials)
    assert github_host.credential_for("github.com", credentials) == "next"
    assert _helper(tmp_path) == "cache"


def test_sync_keeps_every_entry_when_hosts_are_saved_at_once(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    _no_global_helper(monkeypatch, tmp_path)
    credentials = tmp_path / ".git-credentials"
    hosts = [f"t{i}.ghe.com" for i in range(8)]
    with ThreadPoolExecutor(len(hosts)) as pool:
        list(pool.map(lambda h: github_host.sync(h, ("me", h), credentials), hosts))
    for h in hosts:
        assert github_host.credential_for(h, credentials) == h


def _other_helper(tmp_path, entry):
    """Make another credential store, holding `entry`, git's global helper."""
    other = tmp_path / "other-credentials"
    other.write_text(entry + "\n", encoding="utf-8", newline="\n")
    subprocess.run(
        [
            "git",
            "config",
            "--global",
            "credential.helper",
            f"store --file {other.as_posix()}",
        ],
        check=True,
    )
    return other


def test_sync_makes_git_send_the_account_when_another_helper_answers(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    other = _other_helper(
        tmp_path, "https://a:token-a@github.com\nhttps://me:lab@gitlab.com"
    )
    credentials = tmp_path / ".git-credentials"
    # In step with the account already: the file alone does not say what git sends.
    credentials.write_text(
        "https://b:token-b@github.com\n", encoding="utf-8", newline="\n"
    )
    assert github_host.git_credential("github.com") == ("a", "token-a")

    assert github_host.sync("github.com", ("b", "token-b"), credentials)

    assert github_host.git_credential("github.com") == ("b", "token-b")
    # Only this host: the user's helper still answers for every other, and keeps what it held.
    assert github_host.git_credential("gitlab.com") == ("me", "lab")
    assert "token-a" in other.read_text(encoding="utf-8")
    assert _helper(tmp_path) == f"store --file {other.as_posix()}"
    # Again, and nothing more is configured.
    config = (tmp_path / "gitconfig").read_text(encoding="utf-8")
    assert github_host.sync("github.com", ("b", "token-b"), credentials)
    assert (tmp_path / "gitconfig").read_text(encoding="utf-8") == config


def test_sync_leaves_git_to_a_gh_login_and_says_git_sends_another(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    _other_helper(tmp_path, "https://a:token-a@github.com")
    monkeypatch.setattr(github_host, "gh_login", lambda name: True)
    config = (tmp_path / "gitconfig").read_text(encoding="utf-8")
    credentials = tmp_path / ".git-credentials"

    assert not github_host.sync("github.com", ("b", "token-b"), credentials)

    assert (tmp_path / "gitconfig").read_text(encoding="utf-8") == config
    assert github_host.git_credential("github.com") == ("a", "token-a")


def test_sync_says_so_when_the_credentials_file_cannot_be_written(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    # A directory where the file should be: git credential-store cannot write it.
    credentials = tmp_path / "missing" / ".git-credentials"
    credentials.mkdir(parents=True)

    assert not github_host.sync("github.com", ("b", "token-b"), credentials)


def test_sync_makes_no_copy_when_the_mounted_helper_sends_the_account(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    # A helper that reads the mounted credentials, as the Terminal's `hops` does.
    _other_helper(tmp_path, "https://me:token@github.com")
    config = (tmp_path / "gitconfig").read_text(encoding="utf-8")
    credentials = tmp_path / ".git-credentials"

    assert github_host.sync("github.com", ("me", "token"), credentials)

    assert not credentials.exists()
    assert (tmp_path / "gitconfig").read_text(encoding="utf-8") == config


def test_sync_is_true_without_a_credential_whatever_git_holds(tmp_path, monkeypatch):
    _no_global_helper(monkeypatch, tmp_path)
    _other_helper(tmp_path, "https://a:token-a@github.com")
    config = (tmp_path / "gitconfig").read_text(encoding="utf-8")

    assert github_host.sync("github.com", None, tmp_path / ".git-credentials")

    # A credential the user keeps in a helper of their own is theirs.
    assert (tmp_path / "gitconfig").read_text(encoding="utf-8") == config


def test_git_credential_is_none_when_no_helper_answers(tmp_path, monkeypatch):
    _no_global_helper(monkeypatch, tmp_path)
    assert github_host.git_credential("github.com") is None


def test_gh_login_ignores_a_token_from_the_environment(monkeypatch):
    seen = {}

    def run(cmd, stdin=None, env=None):
        seen["cmd"], seen["env"] = cmd, env
        return subprocess.CompletedProcess(cmd, 1, "", "no oauth token")

    monkeypatch.setenv("GH_TOKEN", "from-the-build")
    monkeypatch.setenv("GITHUB_TOKEN", "from-the-build")
    monkeypatch.setattr(github_host, "_run", run)
    assert not github_host.gh_login("Octo.GHE.com")
    assert seen["cmd"] == ["gh", "auth", "token", "--hostname", "octo.ghe.com"]
    assert "GH_TOKEN" not in seen["env"]
    assert "GITHUB_TOKEN" not in seen["env"]
    monkeypatch.setattr(
        github_host,
        "_run",
        lambda cmd, stdin=None, env=None: subprocess.CompletedProcess(
            cmd, 0, "gho_x\n", ""
        ),
    )
    assert github_host.gh_login("github.com")


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        ("https://github.com/octo/hops-x.git", True),
        ("https://someone@GitHub.com/octo/hops-x", True),
        ("git@github.com:octo/hops-x.git", False),
        ("ssh://git@github.com/octo/hops-x.git", False),
        ("http://github.com/octo/hops-x.git", False),
        ("https://gitlab.com/octo/hops-x.git", False),
        ("https://github.com.evil.example/octo/hops-x.git", False),
        ("https://github.com", False),
        ("https://[github.com/octo/hops-x.git", False),
    ],
)
def test_on_host(url, expected):
    assert github_host.on_host(url, "github.com") is expected


@pytest.mark.parametrize(
    ("url", "shown"),
    [
        ("https://github.com/octo/hops-x.git", "https://github.com/octo/hops-x.git"),
        (
            "https://me:s3cret@github.com/octo/hops-x.git",
            "https://github.com/octo/hops-x.git",
        ),
        ("https://me@github.com/octo/hops-x.git", "https://github.com/octo/hops-x.git"),
        ("ssh://me:s3cret@host/octo/x.git", "ssh://host/octo/x.git"),
        ("https://me:s3/cr@et@github.com/octo/x.git", "https://github.com/octo/x.git"),
        ("git@github.com:octo/hops-x.git", "git@github.com:octo/hops-x.git"),
    ],
)
def test_redacted_shows_no_user_or_password(url, shown):
    assert github_host.redacted(url) == shown


def test_sends_authorization_finds_a_header_git_adds_itself(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.chdir(tmp_path)
    subprocess.run(["git", "init", "-q"], check=True)
    url = "https://github.com/octo/hops-x.git"

    def header(key, value, where="--local"):
        subprocess.run(["git", "config", where, "--add", key, value], check=True)

    assert not github_host.sends_authorization(url)
    # Another header, and an authorization for another host, do not authenticate this push.
    header("http.extraheader", "X-Trace: 1")
    header("http.https://gitlab.com/.extraheader", "AUTHORIZATION: basic eA==")
    assert not github_host.sends_authorization(url)
    # As actions/checkout sets it, in the repository.
    header("http.https://github.com/.extraheader", "AUTHORIZATION: basic eA==")
    assert github_host.sends_authorization(url)
    subprocess.run(
        ["git", "config", "--unset-all", "http.https://github.com/.extraheader"],
        check=True,
    )
    assert not github_host.sends_authorization(url)
    # For every URL, in the user's configuration.
    header("http.extraHeader", "Authorization: Bearer x", "--global")
    assert github_host.sends_authorization(url)
    # Unreadable configuration is not a clean one.
    monkeypatch.setattr(github_host, "_run", lambda *a, **k: None)
    assert github_host.sends_authorization(url)


def test_sends_authorization_reads_the_configuration_of_the_push(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    here, scaffold = tmp_path / "here", tmp_path / "scaffold"
    for repo in (here, scaffold):
        repo.mkdir()
        subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    url = "https://github.com/octo/hops-x.git"
    key = "http.https://github.com/.extraheader"
    # As actions/checkout leaves the repository the command is run from.
    subprocess.run(
        ["git", "config", "--local", key, "AUTHORIZATION: basic eA=="],
        cwd=here,
        check=True,
    )
    monkeypatch.chdir(here)

    assert github_host.sends_authorization(url)
    # The push runs in the scaffold, which has no such header.
    assert not github_host.sends_authorization(url, cwd=scaffold)
    # And a header the push's environment adds counts, wherever it runs.
    env = {
        **os.environ,
        "GIT_CONFIG_COUNT": "1",
        "GIT_CONFIG_KEY_0": "http.extraheader",
        "GIT_CONFIG_VALUE_0": "Authorization: Bearer x",
    }
    assert github_host.sends_authorization(url, cwd=scaffold, env=env)


def test_push_urls_are_the_ones_git_pushes_to(tmp_path, monkeypatch):
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.chdir(tmp_path)
    assert github_host.push_urls("origin") is None
    fetch = "https://github.com/octo/hops-x.git"
    for args in (
        ["init", "-q"],
        ["remote", "add", "origin", fetch],
    ):
        subprocess.run(["git", *args], check=True)
    assert github_host.push_urls("origin") == [fetch]
    assert github_host.push_urls("upstream") is None
    # A push URL replaces the fetch URL, and there can be several.
    first, second = "https://github.com/acme/a.git", "git@github.com:acme/b.git"
    subprocess.run(["git", "remote", "set-url", "--push", "origin", first], check=True)
    subprocess.run(
        ["git", "remote", "set-url", "--push", "--add", "origin", second], check=True
    )
    assert github_host.push_urls("origin") == [first, second]


def test_token_login_asks_the_host_whose_the_token_is(tmp_path, monkeypatch):
    import requests

    seen = {}
    answer = {"status": 200}

    def send(self, request, **kwargs):
        seen["url"], seen["auth"] = request.url, request.headers["Authorization"]
        response = requests.Response()
        response.status_code = answer["status"]
        response._content = b'{"login": "Octo-B"}'
        response.request = request
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    # A ~/.netrc entry for the host must not replace the token whose account is asked for.
    netrc = tmp_path / "netrc"
    netrc.write_text(
        "machine api.octo.ghe.com login other password other-token\n"
        "machine api.github.com login other password other-token\n",
        "utf-8",
    )
    netrc.chmod(0o600)
    monkeypatch.setenv("NETRC", str(netrc))
    assert github_host.token_login("octo.ghe.com", "tok") == "Octo-B"
    assert seen == {"url": "https://api.octo.ghe.com/user", "auth": "Bearer tok"}
    # A redirect is not followed: its answer would be for whatever Requests sent there.
    answer["status"] = 302
    assert github_host.token_login("github.com", "tok") is None
    answer["status"] = 401
    assert github_host.token_login("github.com", "tok") is None

    def down(self, request, **kwargs):
        raise requests.ConnectionError("no route")

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", down)
    assert github_host.token_login("github.com", "tok") is None


def _answer(monkeypatch, status, headers=None, body=None):
    import requests

    seen = {}

    def get(url, **kwargs):
        seen["url"], seen["kwargs"] = url, kwargs
        return SimpleNamespace(
            status_code=status, headers=headers or {}, json=lambda: body or {}
        )

    monkeypatch.setattr(requests, "get", get)
    return seen


def test_token_check_says_whose_the_token_is_and_what_it_may_do(monkeypatch):
    seen = _answer(
        monkeypatch,
        200,
        {"X-OAuth-Scopes": "repo, workflow, delete_repo"},
        {"login": "octo"},
    )
    assert github_host.token_check("github.com", "gho_secret") == (
        "ok",
        "octo",
        {"repo", "workflow", "delete_repo"},
    )
    assert seen["url"] == "https://api.github.com/user"
    assert seen["kwargs"]["allow_redirects"] is False


def test_token_check_tells_no_scopes_from_scopes_that_are_not_listed(monkeypatch):
    _answer(monkeypatch, 200, {"X-OAuth-Scopes": ""}, {"login": "octo"})
    assert github_host.token_check("github.com", "t") == ("ok", "octo", set())
    # A fine-grained token: the host lists nothing, so what it may do is not known.
    _answer(monkeypatch, 200, {}, {"login": "octo"})
    assert github_host.token_check("github.com", "t") == ("ok", "octo", None)


@pytest.mark.parametrize(
    ("status", "state"),
    [(401, "rejected"), (403, "unreachable"), (502, "unreachable")],
)
def test_token_check_tells_a_refused_token_from_a_host_that_did_not_answer(
    monkeypatch, status, state
):
    _answer(monkeypatch, status)
    assert github_host.token_check("github.com", "t") == (state, None, None)


def test_token_check_is_unreachable_when_the_host_cannot_be_reached(monkeypatch):
    import requests

    def get(url, **kwargs):
        raise requests.ConnectionError("no route")

    monkeypatch.setattr(requests, "get", get)
    assert github_host.token_check("github.com", "t") == ("unreachable", None, None)
