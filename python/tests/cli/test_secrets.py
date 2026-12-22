"""CliRunner tests for ``hops secrets``: names only, never a value."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import RestAPIError


def _secret(name: str, value: str = "sk-live-do-not-print") -> mock.MagicMock:
    s = mock.MagicMock()
    s.name = name
    s.value = value
    s.visibility = "PRIVATE"
    s.scope = None
    s.created = "2026-11-01 10:00:00"
    return s


def test_secrets_list_shows_names_and_never_values(mock_project):
    with mock.patch("hopsworks.get_secrets_api") as api:
        api.return_value.get_secrets.return_value = [_secret("anthropic_api_key")]
        result = CliRunner().invoke(cli, ["secrets", "list"])
    assert result.exit_code == 0, result.output
    assert "anthropic_api_key" in result.output
    assert "PRIVATE" in result.output
    assert "sk-live-do-not-print" not in result.output


def test_secrets_list_json_has_no_value_field(mock_project):
    with mock.patch("hopsworks.get_secrets_api") as api:
        api.return_value.get_secrets.return_value = [_secret("anthropic_api_key")]
        result = CliRunner().invoke(cli, ["--json", "secrets", "list"])
    assert result.exit_code == 0, result.output
    rows = json.loads(result.output)
    assert rows == [
        {
            "name": "anthropic_api_key",
            "visibility": "PRIVATE",
            "scope": None,
            "added_on": "2026-11-01 10:00:00",
        }
    ]
    assert "sk-live-do-not-print" not in result.output


def test_secrets_list_failure_names_the_cause(mock_project):
    with mock.patch("hopsworks.get_secrets_api") as api:
        api.return_value.get_secrets.side_effect = RuntimeError("boom")
        result = CliRunner().invoke(cli, ["secrets", "list"])
    assert result.exit_code == 1
    assert "Could not list secrets: boom" in result.output


@pytest.fixture
def account(mock_project):
    """The account's secrets by name, and its variables as (name, secret name) pairs."""
    secrets = {n: _secret(n) for n in ("crm_key", "crm_key_2")}
    variables = []

    def env_vars(include_value=True):
        assert include_value is False
        rows = []
        for name, secret_name in variables:
            row = mock.MagicMock(secret_name=secret_name)
            row.name = name
            rows.append(row)
        return rows

    with (
        mock.patch("hopsworks.get_secrets_api") as api,
        mock.patch("hopsworks.get_env_vars_api") as env_api,
    ):
        api.return_value.get_secrets.side_effect = lambda: list(secrets.values())
        env_api.return_value.get_env_vars.side_effect = env_vars
        yield secrets, variables


def _deleted(secrets):
    return [name for name, s in secrets.items() if s.delete.called]


def test_secrets_delete_removes_the_exact_name_only(account):
    secrets, _ = account
    result = CliRunner().invoke(cli, ["secrets", "delete", "crm_key", "--yes"])
    assert result.exit_code == 0, result.output
    assert _deleted(secrets) == ["crm_key"]
    assert "does not record which app, job or deployment" in result.output
    assert "sk-live-do-not-print" not in result.output


@pytest.mark.parametrize("name", ["crm", "CRM_KEY", "crm_key*"])
def test_secrets_delete_of_an_unknown_name_fails(account, name):
    secrets, _ = account
    result = CliRunner().invoke(cli, ["secrets", "delete", name, "--yes"])
    assert result.exit_code == 1
    assert f"You have no secret '{name}'" in result.output
    assert _deleted(secrets) == []


def test_secrets_delete_without_yes_names_the_variables_and_deletes_nothing(account):
    secrets, variables = account
    variables += [("CRM_TOKEN", "crm_key"), ("OTHER", "crm_key_2"), ("PLAIN", None)]
    result = CliRunner().invoke(cli, ["secrets", "delete", "crm_key"])
    assert result.exit_code == 1
    assert "take their value from it: CRM_TOKEN." in result.output
    assert "Aborted!" in result.output
    assert _deleted(secrets) == []


def test_secrets_delete_json_keeps_the_warnings_off_stdout(account):
    _, variables = account
    variables.append(("CRM_TOKEN", "crm_key"))
    result = CliRunner().invoke(
        cli, ["--json", "secrets", "delete", "crm_key", "--yes"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "name": "crm_key",
        "deleted": True,
        "variables": ["CRM_TOKEN"],
    }
    assert "CRM_TOKEN" in result.stderr


def test_secrets_delete_says_a_data_source_still_reads_it(account):
    secrets, _ = account
    response = mock.MagicMock(status_code=400)
    response.json.return_value = {
        "errorCode": 160056,
        "usrMsg": "Cannot delete secret.",
    }
    secrets["crm_key"].delete.side_effect = RestAPIError("url", response)
    result = CliRunner().invoke(cli, ["secrets", "delete", "crm_key", "--yes"])
    assert result.exit_code == 1
    assert "a data source or a Trino catalog still reads it" in result.output
    assert "Deleted secret" not in result.output


@pytest.mark.parametrize(
    "other",
    ["github_username_github.com", "github_username_GitHub.com", "github_token"],
)
def test_secrets_delete_refuses_part_of_a_git_credential(account, other):
    secrets, _ = account
    name = "github_token_github.com"
    secrets.update({name: _secret(name), other: _secret(other)})
    result = CliRunner().invoke(cli, ["secrets", "delete", name, "--yes"])
    assert result.exit_code == 1
    assert other in result.output
    assert (
        "hops git provider delete --provider github --host github.com" in result.output
    )
    assert _deleted(secrets) == []


def test_secrets_delete_takes_a_git_named_secret_that_stands_alone(account):
    secrets, _ = account
    for name in ("github_token_ghe.acme.io", "github_username_github.com"):
        secrets[name] = _secret(name)
    result = CliRunner().invoke(
        cli, ["secrets", "delete", "github_token_ghe.acme.io", "--yes"]
    )
    assert result.exit_code == 0, result.output
    assert _deleted(secrets) == ["github_token_ghe.acme.io"]
