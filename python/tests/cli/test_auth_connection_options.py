"""Tests for the connection options ``hopsworks.cli.auth`` builds before the SDK connects."""

from __future__ import annotations

import importlib
import os
import runpy
import stat
from unittest import mock

import hopsworks
import hopsworks_common.connection
import pytest
from hopsworks.cli import auth, main
from hopsworks.cli.config import HopsConfig
from hopsworks_common.client.exceptions import HopsworksSSLClientError
from hopsworks_common.constants import CLIENT


@pytest.fixture
def connection(monkeypatch):
    """Replace the SDK connection, which connects in its constructor, and serve no memberships."""
    connect = mock.Mock(spec=hopsworks_common.connection.Connection)
    connect.return_value._project_api._get_project_teams.return_value = []
    monkeypatch.setattr(hopsworks_common.connection, "Connection", connect)
    for name in ("HOPSWORKS_PORT", "HOPSWORKS_CERT_FOLDER", "REST_ENDPOINT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("HOPSWORKS_TRUST_STORE_PATH", "/trust/store.jks")
    return connect


def _teams(connection, host="https://h.example", **cfg):
    auth.project_teams(HopsConfig(host=host, api_key="fixture-key", **cfg))
    return connection.call_args.kwargs


def test_project_teams_connects_to_the_host_and_closes(connection):
    connection.return_value._project_api._get_project_teams.return_value = None
    assert auth.project_teams(HopsConfig(host="h.example", api_key="k")) == []
    assert connection.call_args.kwargs == {
        "engine": "python",
        "hostname_verification": False,
        "host": "h.example",
        "port": 443,
        "api_key_value": "k",
        "trust_store_path": "/trust/store.jks",
        "cert_folder": auth._own_cert_folder(),
    }
    connection.return_value._close.assert_called_once_with()


@pytest.mark.parametrize(
    ("host", "expected"),
    [("https://h.example", 8181), ("https://h.example:9443", 9443)],
)
def test_hopsworks_port_replaces_only_the_default_port(
    connection, monkeypatch, host, expected
):
    monkeypatch.setenv("HOPSWORKS_PORT", "8181")
    assert _teams(connection, host)["port"] == expected


def test_hopsworks_cert_folder_is_used_when_set(connection, monkeypatch):
    monkeypatch.setenv("HOPSWORKS_CERT_FOLDER", "/certs")
    assert _teams(connection)["cert_folder"] == "/certs"


def test_without_a_cert_folder_the_process_keeps_its_certificates_to_itself(
    connection,
):
    """The SDK's default folder is shared with the user's other SDK processes, and the SDK empties it on exit."""
    folder = _teams(connection)["cert_folder"]
    assert folder != CLIENT.CERT_FOLDER_DEFAULT
    assert os.path.isdir(folder)
    if os.name != "nt":  # Windows has no POSIX file modes.
        assert stat.S_IMODE(os.stat(folder).st_mode) == 0o700
    assert _teams(connection)["cert_folder"] == folder


def test_project_teams_in_a_pod_leaves_the_endpoint_to_the_sdk(connection, monkeypatch):
    monkeypatch.setenv("REST_ENDPOINT", "https://mounted.example/hopsworks-api/api")
    auth.project_teams(HopsConfig(host="https://mounted.example", internal=True))
    assert connection.call_args.kwargs == {
        "engine": "python",
        "hostname_verification": False,
    }


def test_project_teams_verification_wins_over_the_environment_in_a_pod(
    connection, monkeypatch
):
    """In a pod the SDK lets HOPSWORKS_HOSTNAME_VERIFICATION override its argument."""
    monkeypatch.setenv("REST_ENDPOINT", "https://mounted.example/hopsworks-api/api")
    monkeypatch.setenv("HOPSWORKS_HOSTNAME_VERIFICATION", "false")
    seen = []
    connection.side_effect = lambda **kwargs: (
        seen.append(os.environ["HOPSWORKS_HOSTNAME_VERIFICATION"]) or mock.DEFAULT
    )
    cfg = HopsConfig(host="https://mounted.example", internal=True)
    cfg.hostname_verification = True
    auth.project_teams(cfg)
    assert seen == ["True"]
    assert os.environ["HOPSWORKS_HOSTNAME_VERIFICATION"] == "false"


def test_project_teams_in_a_pod_refuses_an_api_key(connection, monkeypatch):
    monkeypatch.setenv("REST_ENDPOINT", "https://mounted.example")
    with pytest.raises(ValueError, match="mounted Hopsworks credentials"):
        _teams(connection, host="https://mounted.example")
    connection.assert_not_called()


@pytest.fixture
def mounted_login(monkeypatch):
    """The SDK login, in a pod whose mounted endpoint is mounted.example."""
    monkeypatch.setenv("REST_ENDPOINT", "https://mounted.example/hopsworks-api/api")
    login = mock.Mock(return_value=mock.Mock())
    monkeypatch.setattr(hopsworks, "login", login)
    return login


@pytest.mark.parametrize("host", ["https://mounted.example:443", None])
def test_in_pod_login_accepts_the_mounted_host_or_none(mounted_login, host):
    auth.login(host=host, internal=True)
    mounted_login.assert_called_once_with(engine="python", hostname_verification=False)


def test_in_pod_login_refuses_a_host_other_than_the_mounted_one(mounted_login):
    with pytest.raises(ValueError, match="differs from the mounted endpoint"):
        auth.login(host="https://other.example", internal=True)
    mounted_login.assert_not_called()


def test_in_pod_certificate_error_is_raised_unchanged(monkeypatch):
    monkeypatch.setenv("REST_ENDPOINT", "https://mounted.example")
    error = HopsworksSSLClientError("bad certificate")
    monkeypatch.setattr(hopsworks, "login", mock.Mock(side_effect=error))
    with pytest.raises(HopsworksSSLClientError) as raised:
        auth.login(host="", internal=True)
    assert raised.value is error


def _headless_login(connection, monkeypatch, names: list[str]) -> mock.Mock:
    """The SDK login, with no terminal and access to the projects named `names`."""
    connection.return_value._project_api._get_project_teams.return_value = [
        {"project": {"name": name}} for name in names
    ]
    monkeypatch.setattr("sys.stdin.isatty", lambda: False)
    login = mock.Mock(return_value=mock.Mock())
    login.return_value.name = "solo"
    monkeypatch.setattr(hopsworks, "login", login)
    return login


def test_headless_verify_picks_the_only_project(connection, monkeypatch):
    login = _headless_login(connection, monkeypatch, ["solo"])
    auth.verify("https://h.example", "fixture-key")
    assert login.call_args.kwargs["project"] == "solo"


def test_headless_verify_without_projects_logs_in_to_none(connection, monkeypatch):
    login = _headless_login(connection, monkeypatch, [])
    auth.verify("https://h.example", "fixture-key")
    assert login.call_args.kwargs.get("project") is None


def test_python_dash_m_runs_the_cli(monkeypatch):
    run = mock.Mock()
    monkeypatch.setattr(main, "main", run)
    runpy.run_module("hopsworks.cli", run_name="__main__")
    run.assert_called_once_with()


def test_importing_the_module_entry_point_does_not_run_the_cli(monkeypatch):
    run = mock.Mock()
    monkeypatch.setattr(main, "main", run)
    importlib.import_module("hopsworks.cli.__main__")
    run.assert_not_called()
