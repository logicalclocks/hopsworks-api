"""Tests for the CLI's ``hopsworks.login`` wrapper and its logging posture."""

from __future__ import annotations

import logging
import os
from unittest import mock

import hopsworks
import pytest
from click.testing import CliRunner
from hopsworks.cli import auth
from hopsworks.cli.main import cli

from tests.cli.helpers import enter_pod


def test_login_defaults_to_python_engine(monkeypatch):
    """Pyspark on the laptop must not flip the CLI onto the Spark engine."""
    seen = {}
    monkeypatch.setattr(hopsworks, "login", lambda **kw: seen.update(kw) or "proj")
    assert auth.login(host="https://h.example", api_key_value="k") == "proj"
    assert seen["engine"] == "python"
    assert (seen["host"], seen["port"]) == ("h.example", 443)

    seen.clear()
    auth.login(host="http://h.example:8080", engine="spark", internal=False)
    assert (seen["engine"], seen["port"]) == ("spark", 8080)

    seen.clear()
    auth.login(host="", internal=True)
    assert seen == {"hostname_verification": False, "engine": "python"}


def test_a_ca_bundle_reaches_the_sdk_as_its_trust_store(monkeypatch):
    seen = {}
    monkeypatch.setattr(hopsworks, "login", lambda **kw: seen.update(kw) or "proj")
    auth.login(
        host="https://h.example",
        api_key_value="k",
        hostname_verification=True,
        ca_bundle="/etc/ca.pem",
    )
    assert (seen["hostname_verification"], seen["trust_store_path"]) == (
        True,
        "/etc/ca.pem",
    )


def test_cli_quiets_sdk_info_logging(tmp_home):
    """Every command runs with the root logger at WARNING, hiding SDK chatter.

    Uses ``tmp_home`` rather than only setting ``$HOME``: ``config.CONFIG_PATH`` is
    resolved at import time, so overriding the variable alone left this reading the
    developer's own config and calling their cluster.
    """
    logging.getLogger().setLevel(logging.INFO)
    CliRunner().invoke(cli, ["project", "list"])
    assert logging.getLogger().level == logging.WARNING


def test_headless_login_uses_root_options_and_stdin(tmp_home, monkeypatch):
    verify = mock.Mock(return_value=mock.Mock())
    monkeypatch.setattr(auth, "verify", verify)
    result = CliRunner().invoke(
        cli,
        [
            "--host",
            "https://cluster.example",
            "--project",
            "reports",
            "--verify",
            "--api-key-stdin",
            "login",
            "--no-save-key",
        ],
        input="fixture-key\n",
    )
    assert result.exit_code == 0, result.output
    verify.assert_called_once_with(
        host="https://cluster.example",
        api_key_value="fixture-key",
        project="reports",
        hostname_verification=True,
    )
    assert "fixture-key" not in result.output


@pytest.mark.parametrize("host", ["https://", "https://:443", "https:///api", ""])
def test_login_rejects_a_missing_hostname_before_calling_sdk(
    tmp_home, monkeypatch, host
):
    connect = mock.Mock()
    monkeypatch.setattr(hopsworks, "login", connect)
    monkeypatch.setenv("HOPSWORKS_API_KEY", "fixture-key")
    result = CliRunner().invoke(cli, ["login", "--host", host, "--project", "desk"])

    connect.assert_not_called()
    assert result.exit_code != 0
    assert "hostname" in result.output
    assert "fixture-key" not in result.output
    assert not (tmp_home / ".hops.toml").exists()


def test_empty_root_host_does_not_fall_back_to_saved_login(authed_config, monkeypatch):
    connect = mock.Mock()
    monkeypatch.setattr(hopsworks, "login", connect)
    result = CliRunner().invoke(cli, ["--host", "", "login"])

    connect.assert_not_called()
    assert result.exit_code != 0
    assert "hostname" in result.output


def test_login_rejects_an_environment_url_without_a_hostname(tmp_home, monkeypatch):
    connect = mock.Mock()
    monkeypatch.setattr(hopsworks, "login", connect)
    monkeypatch.setenv("HOPSWORKS_HOST", "https://:443")
    result = CliRunner().invoke(
        cli, ["--api-key-stdin", "login", "--project", "desk"], input="fixture-key\n"
    )

    connect.assert_not_called()
    assert result.exit_code != 0
    assert "hostname" in result.output


def test_login_can_replace_a_saved_url_without_a_hostname(tmp_home, make_connection):
    profile = tmp_home / ".hops.toml"
    profile.write_text('[default]\nhost = "https://:443"\napi_key = "old-key"\n')
    make_connection.return_value._project_api._get_project.return_value = _project(
        "desk"
    )
    result = CliRunner().invoke(
        cli,
        ["login", "--host", "new.example", "--project", "desk"],
        input="new-key\n",
    )

    assert result.exit_code == 0, result.output
    assert make_connection.call_args.kwargs["host"] == "new.example"
    assert make_connection.call_args.kwargs["api_key_value"] == "new-key"
    assert "old-key" not in profile.read_text()


@pytest.fixture
def make_connection(monkeypatch):
    """Run the real ``hopsworks.login()`` against a fake connection."""
    make = mock.Mock()
    monkeypatch.setattr(hopsworks, "_make_connection", make)
    monkeypatch.setattr(hopsworks, "_hw_connection", make)
    monkeypatch.setattr(hopsworks, "_connected_project", None)
    monkeypatch.setattr(hopsworks, "_set_active_project", mock.Mock())
    monkeypatch.setattr(hopsworks, "_initialize_module_apis", mock.Mock())
    return make


def _project(name):
    project = mock.Mock()
    project.name = name
    project.get_url.return_value = f"https://fixture.invalid/p/{name}"
    return project


@pytest.fixture
def memberships(monkeypatch):
    """Serve the account's project memberships, as ``hops project list`` reads them."""
    teams = mock.Mock()
    monkeypatch.setattr(auth, "project_teams", teams)
    return teams


def test_headless_login_with_several_projects_refuses_before_login(
    tmp_home, make_connection, memberships
):
    memberships.return_value = [
        {"project": {"name": "two"}},
        {"project": {"name": "one"}},
    ]
    result = CliRunner().invoke(
        cli,
        ["--host", "fixture.invalid", "--api-key-stdin", "login"],
        input="fixture-key\n",
    )
    assert result.exit_code == 1, result.output
    assert "Pass --project NAME. Choices: one, two" in result.output
    make_connection.assert_not_called()
    assert not (tmp_home / ".hops.toml").exists()


def test_headless_login_without_projects_is_saved_without_one(
    tmp_home, make_connection, memberships
):
    """The account's first project can then be made with `hops project create`."""
    memberships.return_value = []
    make_connection.return_value._project_api._get_projects.return_value = []
    result = CliRunner().invoke(
        cli,
        ["--host", "fixture.invalid", "--api-key-stdin", "login"],
        input="fixture-key\n",
    )
    assert result.exit_code == 0, result.output
    assert "(no project)" in result.output
    assert (tmp_home / ".hops.toml").exists()


def test_headless_login_selects_the_only_project(
    tmp_home, make_connection, memberships
):
    memberships.return_value = [{"project": {"name": "solo"}}]
    connection = make_connection.return_value
    connection._project_api._get_project.return_value = _project("solo")
    result = CliRunner().invoke(
        cli,
        ["--host", "fixture.invalid", "--api-key-stdin", "login", "--no-save-key"],
        input="fixture-key\n",
    )
    assert result.exit_code == 0, result.output
    connection._project_api._get_project.assert_called_once_with("solo")
    assert "solo" in result.output


def test_login_in_pod_refuses_unverified_external_credentials(tmp_home, monkeypatch):
    endpoint = "https://mounted.invalid/hopsworks-api/api"
    enter_pod(monkeypatch, tmp_home, endpoint, project="mounted")
    connect = mock.Mock()
    monkeypatch.setattr(hopsworks, "login", connect)
    result = CliRunner().invoke(
        cli,
        ["--host", "another.invalid", "--api-key-stdin", "login"],
        input="fixture-key\n",
    )
    assert result.exit_code == 1
    assert "mounted" in result.output
    connect.assert_not_called()
    assert not (tmp_home / ".hops.toml").exists()


@pytest.mark.parametrize(
    ("flag", "env", "expected"),
    [("--verify", "false", True), ("--no-verify", "true", False)],
)
def test_explicit_tls_reaches_connection(
    tmp_home, monkeypatch, make_connection, flag, env, expected
):
    monkeypatch.setenv("HOPSWORKS_HOSTNAME_VERIFICATION", env)
    make_connection.return_value._project_api._get_project.return_value = _project(
        "desk"
    )
    result = CliRunner().invoke(
        cli,
        [
            "--host",
            "fixture.invalid",
            "--api-key-stdin",
            "--project",
            "desk",
            flag,
            "login",
            "--no-save-key",
        ],
        input="fixture-key\n",
    )
    assert result.exit_code == 0, result.output
    assert make_connection.call_args.kwargs["hostname_verification"] is expected
    assert os.environ["HOPSWORKS_HOSTNAME_VERIFICATION"] == env


def test_unverified_certificate_points_to_the_cli_flag(
    tmp_home, monkeypatch, make_connection
):
    from requests.exceptions import SSLError

    make_connection.side_effect = SSLError("certificate verify failed")
    result = CliRunner().invoke(
        cli,
        ["--host", "fixture.invalid", "--api-key-stdin", "--project", "desk"]
        + ["--verify", "login", "--no-save-key"],
        input="fixture-key\n",
    )
    assert result.exit_code == 1, result.output
    assert "certificate verify failed" in result.output
    assert "--no-verify" in result.output
    assert "HOPSWORKS_HOSTNAME_VERIFICATION" not in result.output


def test_plain_login_in_pod_uses_mounted_project_without_saving(tmp_home, monkeypatch):
    endpoint = "https://mounted.invalid:443/hopsworks-api/api"
    enter_pod(monkeypatch, tmp_home, endpoint, project="desk")
    connected = mock.Mock()
    connected.name = "desk"
    connect = mock.Mock(return_value=connected)
    monkeypatch.setattr(hopsworks, "login", connect)
    result = CliRunner().invoke(cli, ["login", "--host", "mounted.invalid"])
    assert result.exit_code == 0, result.output
    connect.assert_called_once_with(
        engine="python", hostname_verification=False, project="desk"
    )
    assert "mounted.invalid" in result.output
    assert "desk" in result.output
    assert not (tmp_home / ".hops.toml").exists()
