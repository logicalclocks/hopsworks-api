"""`hops setup`: the browser, TLS, fallback, polling and scaffold paths the main flow tests leave out."""

from __future__ import annotations

import json
from unittest import mock

import pytest
import requests
from click.testing import CliRunner
from hopsworks.cli import config, scaffold
from hopsworks.cli.commands import setup as setup_mod
from hopsworks.cli.commands import skills
from hopsworks.cli.main import cli


HOST = "https://c.app.hopsworks.ai"


@pytest.fixture(autouse=True)
def isolated(tmp_home, monkeypatch):
    """A hermetic home and working directory, with no browser."""
    workdir = tmp_home / "cwd"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    monkeypatch.setattr(setup_mod.webbrowser, "open", lambda *a, **k: True)
    return workdir


def _response(status=200, body=None):
    response = mock.Mock(spec=requests.Response)
    response.status_code = status
    response.json.return_value = body or {}
    return response


CREATED = {
    "flowId": "tf-1",
    "waitSecret": "sekret",
    "webUrl": f"{HOST}/token-flow/tf-1",
}
KEY = {"apiKey": "NEW.KEY", "workspaceUsername": "demo", "apiKeyName": "k"}


def _poster(*waits):
    """A requests.post that creates the flow, then answers each wait in turn."""
    answers = iter(waits)
    calls = []

    def post(url, **kwargs):
        calls.append((url, kwargs))
        if "/wait/" not in url:
            return _response(body=CREATED)
        answer = next(answers)
        if isinstance(answer, Exception):
            raise answer
        return _response(body=answer)

    post.calls = calls
    return post


def _setup(monkeypatch, post, *args, verify=None, input=None):
    monkeypatch.setattr(setup_mod.requests, "post", post)
    project = mock.Mock()
    project.name = "demo"
    monkeypatch.setattr(
        setup_mod.auth, "verify", verify or mock.Mock(return_value=project)
    )
    return CliRunner().invoke(
        cli,
        ["setup", "--host", HOST, "--key-name", "k", "--force", *args],
        input=input,
    )


@pytest.mark.parametrize(
    ("headless", "env", "opener", "opened"),
    [
        (True, {}, lambda *a, **k: True, False),
        (False, {"SSH_CONNECTION": "1.2.3.4 22"}, lambda *a, **k: True, False),
        (False, {}, mock.Mock(side_effect=setup_mod.webbrowser.Error), False),
        (False, {}, lambda *a, **k: True, True),
    ],
    ids=["headless", "ssh-without-display", "browser-error", "opened"],
)
def test_the_browser_opens_only_where_it_can(
    monkeypatch, headless, env, opener, opened
):
    monkeypatch.delenv("SSH_CONNECTION", raising=False)
    monkeypatch.delenv("DISPLAY", raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(setup_mod.webbrowser, "open", opener)
    assert setup_mod._open_browser("https://x", headless) is opened


def test_a_ca_bundle_verifies_every_token_flow_request(monkeypatch, tmp_path):
    bundle = tmp_path / "ca.pem"
    bundle.write_text("pem")
    post = _poster(KEY)
    result = _setup(monkeypatch, post, "--ca-bundle", str(bundle))
    assert result.exit_code == 0, result.output
    assert [kw["verify"] for _, kw in post.calls] == [str(bundle)] * 2


@pytest.mark.parametrize("root", [[], ["--verify"]], ids=["ca-bundle", "verify"])
@pytest.mark.parametrize("cached", [False, True], ids=["new-key", "cached-key"])
def test_a_ca_bundle_verifies_the_key_check_too(monkeypatch, tmp_path, cached, root):
    bundle = tmp_path / "ca.pem"
    bundle.write_text("pem")
    if cached:
        config.save(config.HopsConfig(host=HOST, api_key="CACHED.KEY", project="demo"))
    monkeypatch.setattr(setup_mod.requests, "post", _poster(KEY))
    project = mock.Mock()
    project.name = "demo"
    verify = mock.Mock(return_value=project)
    monkeypatch.setattr(setup_mod.auth, "verify", verify)
    args = [*root, "setup", "--host", HOST, "--key-name", "k"]
    args += ["--ca-bundle", str(bundle), "--no-scaffold"]

    result = CliRunner().invoke(cli, args)

    assert result.exit_code == 0, result.output
    verify.assert_called_once()
    assert verify.call_args.kwargs["hostname_verification"] is True
    assert verify.call_args.kwargs["ca_bundle"] == str(bundle)
    assert config.load().api_key == ("CACHED.KEY" if cached else "NEW.KEY")


def test_insecure_still_works_when_urllib3_warnings_cannot_be_silenced(monkeypatch):
    import urllib3

    def refuse(*args):
        raise RuntimeError("no warnings module")

    monkeypatch.setattr(urllib3, "disable_warnings", refuse)
    post = _poster(KEY)
    result = _setup(monkeypatch, post, "--insecure")
    assert result.exit_code == 0, result.output
    assert "TLS verification disabled" in result.output
    assert all(kw["verify"] is False for _, kw in post.calls)


@pytest.mark.parametrize(
    ("opened", "step"),
    [(True, "A browser tab has opened at"), (False, "Open this URL in a browser:")],
)
def test_a_cluster_without_the_token_flow_takes_a_pasted_key(monkeypatch, opened, step):
    monkeypatch.setattr(setup_mod.webbrowser, "open", lambda *a, **k: opened)
    result = _setup(
        monkeypatch, lambda url, **kw: _response(404), "--no-scaffold", input="PASTED\n"
    )
    assert result.exit_code == 0, result.output
    assert f"{step} {HOST}/account/audit/api-keys" in result.output
    assert "Suggested name: k" in result.output
    saved = config.load()
    assert (saved.api_key, saved.project) == ("PASTED", None)
    assert "as (no project)" in result.output


def test_an_empty_pasted_key_saves_nothing(monkeypatch):
    result = _setup(monkeypatch, lambda url, **kw: _response(404), input=" \n")
    assert result.exit_code != 0
    assert "No API key entered" in result.output
    assert not config.CONFIG_PATH.exists()


def test_the_wait_is_reissued_after_a_server_timeout(monkeypatch):
    post = _poster({"timeout": True}, KEY)
    result = _setup(monkeypatch, post, "--no-scaffold")
    assert result.exit_code == 0, result.output
    assert len(post.calls) == 3
    assert config.load().api_key == "NEW.KEY"


def test_the_wait_gives_up_at_the_timeout(monkeypatch):
    result = _setup(monkeypatch, _poster(), "--timeout", "0")
    assert result.exit_code != 0
    assert "Timed out waiting for authentication" in result.output


def test_without_a_browser_the_url_is_printed(monkeypatch):
    result = _setup(monkeypatch, _poster(KEY), "--no-browser", "--no-scaffold")
    assert result.exit_code == 0, result.output
    assert f"Visit this URL in a browser to continue: {HOST}/token-flow/tf-1" in (
        result.output
    )


@pytest.mark.parametrize(
    ("wait", "message"),
    [
        (requests.ConnectionError("reset by peer"), "reset by peer"),
        ({"workspaceUsername": "demo"}, "the server did not return an API key"),
    ],
)
def test_a_failed_wait_names_the_host_and_saves_nothing(monkeypatch, wait, message):
    result = _setup(monkeypatch, _poster(wait))
    assert result.exit_code != 0
    assert f"Failed to connect to {HOST}: {message}" in result.output
    assert not config.CONFIG_PATH.exists()


def test_a_key_that_does_not_verify_is_not_saved(monkeypatch):
    result = _setup(
        monkeypatch,
        _poster(KEY),
        verify=mock.Mock(side_effect=RuntimeError("401 unauthorized")),
    )
    assert result.exit_code != 0
    assert "401 unauthorized" in result.output
    assert not config.CONFIG_PATH.exists()


def test_the_same_host_keeps_the_cached_key(monkeypatch):
    config.save(config.HopsConfig(host=HOST, api_key="CACHED.KEY", project="demo"))
    monkeypatch.setattr(setup_mod, "_cached_key_works", lambda *args: True)
    result = CliRunner().invoke(cli, ["setup", "--host", f"{HOST}/", "--no-scaffold"])
    assert result.exit_code == 0, result.output
    assert "differs from the cached" not in result.output
    assert config.load().api_key == "CACHED.KEY"


def test_a_failed_internal_login_is_reported(monkeypatch, tmp_path):
    secrets = tmp_path / "secrets"
    secrets.mkdir()
    (secrets / "token.jwt").write_text("jwt")
    monkeypatch.setenv("REST_ENDPOINT", "https://cluster.internal")
    monkeypatch.setenv("SECRETS_DIR", str(secrets))
    monkeypatch.setenv("PROJECT_NAME", "inside")
    monkeypatch.setattr(
        setup_mod.auth, "login", mock.Mock(side_effect=RuntimeError("no token"))
    )
    result = CliRunner().invoke(cli, ["setup", "--no-scaffold"])
    assert result.exit_code != 0
    assert "Internal login failed: no token" in result.output


def _cached_setup(monkeypatch):
    config.save(config.HopsConfig(host=HOST, api_key="CACHED.KEY", project="demo"))
    monkeypatch.setattr(setup_mod, "_cached_key_works", lambda *args: True)
    return CliRunner().invoke(cli, ["setup"])


def test_a_directory_that_cannot_take_the_files_does_not_fail_setup(
    monkeypatch, isolated
):
    (isolated / ".claude").write_text("a file where a directory goes")
    result = _cached_setup(monkeypatch)
    assert result.exit_code == 0, result.output
    assert "Could not write agent instruction files" in result.output


def test_a_rerun_reports_each_file_it_refreshed_removed_or_kept(monkeypatch, isolated):
    assert _cached_setup(monkeypatch).exit_code == 0
    manifest_path = isolated / scaffold.MANIFEST_PATH
    manifest = json.loads(manifest_path.read_text())
    stale = isolated / ".claude/commands/hops.md"
    stale.write_text("an older release\n")
    manifest["files"][".claude/commands/hops.md"] = scaffold._digest(
        "an older release\n"
    )
    withdrawn = isolated / ".claude/commands/hops-old.md"
    withdrawn.write_text("withdrawn\n")
    manifest["files"][".claude/commands/hops-old.md"] = scaffold._digest("withdrawn\n")
    manifest_path.write_text(json.dumps(manifest))
    (isolated / "AGENTS.md").write_text("my own notes\n")

    result = _cached_setup(monkeypatch)
    assert result.exit_code == 0, result.output
    assert "Updated .claude/commands/hops.md" in result.output
    assert "Removed .claude/commands/hops-old.md (no longer shipped)" in result.output
    assert "Kept your AGENTS.md" in result.output
    assert not withdrawn.exists()


@pytest.mark.parametrize("ships", [None, "empty"])
def test_no_skills_hint_when_the_package_ships_none(monkeypatch, tmp_path, ships):
    source = None
    if ships:
        source = tmp_path / "skills"
        source.mkdir()
    monkeypatch.setattr(skills, "_packaged_skills_dir", lambda: source)
    result = _cached_setup(monkeypatch)
    assert result.exit_code == 0, result.output
    assert "hops skills install" not in result.output
