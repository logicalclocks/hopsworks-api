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


def test_headless_login_requires_project_for_multiple_memberships(
    tmp_home, monkeypatch
):
    from types import SimpleNamespace

    conn = mock.Mock()
    conn._project_api._get_projects.return_value = [
        SimpleNamespace(name=name) for name in ("one", "two")
    ]
    monkeypatch.setattr(hopsworks, "_make_connection", lambda **kwargs: conn)
    monkeypatch.setattr(hopsworks, "_hw_connection", None)
    monkeypatch.setattr(hopsworks, "_connected_project", None)
    monkeypatch.setattr(hopsworks, "logout", mock.Mock())
    result = CliRunner().invoke(
        cli,
        ["--host", "fixture.invalid", "--api-key-stdin", "login"],
        input="fixture-key\n",
    )
    assert result.exit_code == 1, result.output
    assert "--project" in result.output and "one, two" in result.output
    assert not (tmp_home / ".hops.toml").exists()


def test_login_in_pod_refuses_unverified_external_credentials(tmp_home, monkeypatch):
    monkeypatch.setenv("REST_ENDPOINT", "https://mounted.invalid/hopsworks-api/api")
    monkeypatch.setenv("SECRETS_DIR", str(tmp_home))
    monkeypatch.setenv("PROJECT_NAME", "mounted")
    connect = mock.Mock()
    monkeypatch.setattr(hopsworks, "login", connect)
    result = CliRunner().invoke(
        cli,
        ["--host", "another.invalid", "--api-key-stdin", "login"],
        input="fixture-key\n",
    )
    assert result.exit_code == 1 and "mounted" in result.output
    connect.assert_not_called()
    assert not (tmp_home / ".hops.toml").exists()


@pytest.mark.parametrize(
    ("flag", "env", "expected"),
    [("--verify", "false", True), ("--no-verify", "true", False)],
)
def test_explicit_tls_reaches_connection(tmp_home, monkeypatch, flag, env, expected):
    from types import SimpleNamespace

    monkeypatch.setenv("HOPSWORKS_HOSTNAME_VERIFICATION", env)
    conn = mock.Mock()
    conn._project_api._get_project.return_value = SimpleNamespace(name="desk")
    make = mock.Mock(return_value=conn)
    monkeypatch.setattr(hopsworks, "_make_connection", make)
    monkeypatch.setattr(hopsworks, "_hw_connection", None)
    monkeypatch.setattr(hopsworks, "_connected_project", None)
    monkeypatch.setattr(hopsworks, "logout", mock.Mock())
    monkeypatch.setattr(hopsworks, "_set_active_project", mock.Mock())
    monkeypatch.setattr(hopsworks, "_initialize_module_apis", mock.Mock())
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
    assert make.call_args.kwargs["hostname_verification"] is expected
    assert os.environ["HOPSWORKS_HOSTNAME_VERIFICATION"] == env


def test_plain_login_in_pod_uses_mounted_project_without_saving(tmp_home, monkeypatch):
    monkeypatch.setenv("REST_ENDPOINT", "https://mounted.invalid:443/hopsworks-api/api")
    monkeypatch.setenv("SECRETS_DIR", str(tmp_home))
    monkeypatch.setenv("PROJECT_NAME", "desk")
    connected = mock.Mock()
    connected.name = "desk"
    connect = mock.Mock(return_value=connected)
    monkeypatch.setattr(hopsworks, "login", connect)
    result = CliRunner().invoke(cli, ["login", "--host", "mounted.invalid"])
    assert result.exit_code == 0, result.output
    connect.assert_called_once_with(
        engine="python", hostname_verification=False, project="desk"
    )
    assert "mounted.invalid" in result.output and "desk" in result.output
    assert not (tmp_home / ".hops.toml").exists()
