"""CliRunner tests for ``hops datasource credentials`` failure and JSON paths beyond test_datasource_credentials."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import datasource as ds
from hopsworks.cli.main import cli
from hopsworks_common.core.dataset_api import DatasetApi
from hsfs.storage_connector import SqlConnector


_BINDING = {
    "status": "VALID",
    "username_env_var": "DS_ORACLE_SALES_67_USER",
    "password_secret_name": "ds_oracle_sales_67_password",
}


@pytest.fixture
def fs(mock_project):
    return mock_project.get_feature_store.return_value


@pytest.fixture
def connector(fs):
    sc = mock.create_autospec(SqlConnector, instance=True)
    sc.credentials_mode = "PROVIDED"
    sc.user_credentials = {"status": "MISSING"}
    sc._env_name.return_value = "ORACLE_SALES"
    sc._validate_credentials.return_value = {"valid": True}
    sc.set_credentials.return_value = dict(_BINDING)
    sc.get_credentials.return_value = dict(_BINDING)
    fs.get_data_source.return_value.storage_connector = sc
    return sc


@pytest.fixture
def datasets(mock_project):
    api = mock.Mock(spec=DatasetApi)
    api.exists.return_value = False
    mock_project.get_dataset_api.return_value = api
    return api


@pytest.fixture
def users(monkeypatch):
    users_api = mock.Mock()
    users_api._get_current_user.return_value.username = "scott"
    monkeypatch.setattr("hopsworks.get_users_api", lambda: users_api, raising=False)
    return users_api


@pytest.fixture
def wallet(tmp_path):
    path = tmp_path / "Wallet_db.zip"
    path.write_bytes(b"PK")
    return path


def _run(*argv, stdin=None):
    return CliRunner().invoke(cli, ["datasource", "credentials", *argv], input=stdin)


def _set(command, *extra):
    return _run(command, "oracle-sales", "--user", "SCOTT", "--password", "t", *extra)


def test_an_unknown_data_source_is_reported(fs):
    fs.get_data_source.side_effect = RuntimeError("404")
    result = _run("show", "nope")
    assert result.exit_code == 1
    assert "Data source 'nope' not found: 404" in result.output


def test_a_data_source_without_member_credentials_is_refused(connector):
    connector.credentials_mode = None
    result = _run("show", "oracle-sales")
    assert result.exit_code == 1
    assert "does not take member credentials" in result.output


def test_a_missing_password_is_prompted_for_on_a_terminal(connector, monkeypatch):
    monkeypatch.setattr(ds, "_interactive", lambda: True)
    result = _run("set", "oracle-sales", "--user", "SCOTT", stdin="tiger\n")
    assert result.exit_code == 0, result.output
    assert connector.set_credentials.call_args.kwargs["password"] == "tiger"


def test_set_json_prints_the_binding(connector):
    result = _set("set", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == _BINDING


def test_an_interrupted_save_removes_the_staged_wallet(
    connector, datasets, users, wallet
):
    connector.set_credentials.side_effect = KeyboardInterrupt
    result = _set("set", "--wallet", str(wallet))
    assert result.exit_code == 1
    assert "Aborted!" in result.output
    staged = datasets.upload.call_args.args
    datasets.remove.assert_called_once_with(
        f"{staged[1]}/{staged[0].rsplit('/', 1)[1]}"
    )


def test_an_unknown_user_stages_no_wallet(connector, datasets, users, wallet):
    users._get_current_user.side_effect = RuntimeError("session expired")
    result = _set("set", "--wallet", str(wallet))
    assert result.exit_code == 1
    assert "Could not resolve your username: session expired" in result.output
    datasets.upload.assert_not_called()
    connector.set_credentials.assert_not_called()


def test_existing_wallet_directories_are_reused(connector, datasets, users, wallet):
    datasets.exists.return_value = True
    result = _set("set", "--wallet", str(wallet))
    assert result.exit_code == 0, result.output
    datasets.mkdir.assert_not_called()


def test_a_failed_wallet_upload_saves_nothing(connector, datasets, users, wallet):
    datasets.upload.side_effect = RuntimeError("quota")
    result = _set("set", "--wallet", str(wallet))
    assert result.exit_code == 1
    assert "Wallet upload failed: quota" in result.output
    connector.set_credentials.assert_not_called()


def test_a_wallet_that_cannot_be_removed_is_named(connector, datasets, users, wallet):
    datasets.remove.side_effect = RuntimeError("busy")
    result = _set("validate", "--wallet", str(wallet))
    assert result.exit_code == 0, result.output
    assert (
        "Could not remove the uploaded wallet Users/scott/.datasources" in result.output
    )


@pytest.mark.parametrize(
    ("verdict", "message"),
    [
        (RuntimeError("timeout"), "Validation failed: timeout"),
        (
            {"valid": False, "errorCode": "ORA-01017", "message": "logon denied"},
            "rejected the credentials (ORA-01017): logon denied",
        ),
        (
            {"valid": False},
            "rejected the credentials: the data source rejected the credentials",
        ),
    ],
)
def test_validate_reports_a_rejection(connector, verdict, message):
    if isinstance(verdict, Exception):
        connector._validate_credentials.side_effect = verdict
    else:
        connector._validate_credentials.return_value = verdict
    result = _set("validate")
    assert result.exit_code == 1
    assert message in result.output


def test_validate_json_prints_the_verdict(connector):
    connector._validate_credentials.return_value = {"valid": True, "message": "ok"}
    result = _set("validate", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"valid": True, "message": "ok"}
    connector.set_credentials.assert_not_called()


def test_show_reports_a_failed_read(connector):
    connector.get_credentials.side_effect = RuntimeError("403")
    result = _run("show", "oracle-sales")
    assert result.exit_code == 1
    assert "Could not read your credentials: 403" in result.output


def test_show_json_prints_the_binding(connector):
    result = _run("show", "oracle-sales", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == _BINDING


@pytest.mark.parametrize("flag", ["--yes", "--json"])
def test_delete_without_asking(connector, flag):
    result = _run("delete", "oracle-sales", flag)
    assert result.exit_code == 0, result.output
    connector.delete_credentials.assert_called_once_with()


def test_delete_reports_a_failure(connector):
    connector.delete_credentials.side_effect = RuntimeError("locked")
    result = _run("delete", "oracle-sales", "--yes")
    assert result.exit_code == 1
    assert "Could not remove the credentials: locked" in result.output
