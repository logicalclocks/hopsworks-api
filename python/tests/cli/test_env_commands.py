"""CliRunner tests for `hops env list`, `libraries`, `clone` and the failures of `install`."""

from __future__ import annotations

import json
from importlib import metadata
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common import client
from hopsworks_common.client.base import Client
from hopsworks_common.core.environment_api import EnvironmentApi
from hopsworks_common.environment import Environment


@pytest.fixture
def env_api(mock_project):
    api = mock.Mock(spec=EnvironmentApi)
    mock_project.get_environment_api.return_value = api
    return api


def _environment(name="training", description="Training.\nWith extras."):
    return Environment(name=name, python_version="3.11", description=description)


@pytest.mark.parametrize("as_json", [False, True])
def test_list_shows_each_environment_with_its_first_description_line(env_api, as_json):
    env_api.get_environments.return_value = [
        _environment(),
        _environment("bare", description=None),
    ]
    result = CliRunner().invoke(cli, ["env", "list", *(["--json"] if as_json else [])])
    assert result.exit_code == 0, result.output
    if as_json:
        assert json.loads(result.stdout) == [
            {"name": "training", "python_version": "3.11", "description": "Training."},
            {"name": "bare", "python_version": "3.11", "description": "-"},
        ]
    else:
        assert "training" in result.output
        assert "Training." in result.output
        assert "With extras." not in result.output


def test_list_of_a_project_without_environments_is_empty(env_api):
    env_api.get_environments.return_value = None
    result = CliRunner().invoke(cli, ["env", "list", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []


# region Libraries


@pytest.fixture
def rest(mock_project, monkeypatch):
    rest = mock.Mock(spec=Client)
    rest._project_id = 119
    monkeypatch.setattr(client, "_get_instance", lambda: rest)
    monkeypatch.setattr(
        metadata,
        "distributions",
        lambda: [
            mock.Mock(metadata={"Name": "XGBoost"}, version="3.1.0"),
            mock.Mock(metadata={"Name": None}, version="0"),
        ],
    )
    return rest


def test_libraries_without_diff_lists_all_and_marks_the_missing_ones(rest):
    rest._send_request.return_value = {
        "items": [
            {"library": "xgboost", "version": "3.1.0"},
            {"library": "Catboost", "version": None},
        ]
    }
    result = CliRunner().invoke(cli, ["env", "libraries", "training"])
    assert result.exit_code == 0, result.output
    lines = result.output.splitlines()
    catboost = next(line for line in lines if "Catboost" in line)
    xgboost = next(line for line in lines if "xgboost" in line)
    assert "missing" in catboost
    assert xgboost.count("3.1.0") == 2
    assert lines.index(catboost) < lines.index(xgboost)


def test_libraries_compare_with_the_install_python_imports(rest, monkeypatch):
    monkeypatch.setattr(
        metadata,
        "distributions",
        lambda: [
            mock.Mock(metadata={"Name": "xgboost"}, version="3.1.0"),
            mock.Mock(metadata={"Name": "XGBoost"}, version="2.0.0"),
        ],
    )
    rest._send_request.return_value = {
        "items": [{"library": "xgboost", "version": "3.1.0"}]
    }
    result = CliRunner().invoke(
        cli, ["env", "libraries", "training", "--diff", "--json"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []


def test_libraries_of_an_environment_without_items_is_empty(rest):
    rest._send_request.return_value = {}
    result = CliRunner().invoke(cli, ["env", "libraries", "training", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []


def test_libraries_reports_a_failing_request(rest):
    rest._send_request.side_effect = RuntimeError("no such env")
    result = CliRunner().invoke(cli, ["env", "libraries", "nope"])
    assert result.exit_code == 1
    assert "Could not list 'nope': no such env" in result.output


# endregion

# region Clone


@pytest.mark.parametrize("as_json", [False, True])
def test_clone_waits_for_the_new_environment_and_shows_it(env_api, as_json):
    env_api.create_environment.return_value = _environment("mine")
    result = CliRunner().invoke(
        cli,
        ["env", "clone", "mine", "--from", "base", "--description", "Mine."]
        + (["--json"] if as_json else []),
    )
    assert result.exit_code == 0, result.output
    env_api.create_environment.assert_called_once_with(
        "mine", description="Mine.", base_environment_name="base", await_creation=True
    )
    if as_json:
        assert json.loads(result.stdout)["name"] == "mine"
    else:
        assert "several minutes" in result.output
        assert "Created environment 'mine'" in result.output
        assert "3.11" in result.output


def test_clone_reports_a_failure(env_api):
    env_api.create_environment.side_effect = RuntimeError("exists")
    result = CliRunner().invoke(cli, ["env", "clone", "mine"])
    assert result.exit_code == 1
    assert "Clone failed: exists" in result.output


# endregion

# region Install


def test_install_reports_a_failing_lookup(env_api):
    env_api.get_environment.side_effect = RuntimeError("forbidden")
    result = CliRunner().invoke(
        cli, ["env", "install", "training", "-f", "Users/r.txt"]
    )
    assert result.exit_code == 1
    assert "Lookup failed: forbidden" in result.output


@pytest.fixture
def training(env_api, monkeypatch):
    environment = _environment()
    monkeypatch.setattr(environment, "install_requirements", mock.Mock())
    env_api.get_environment.return_value = environment
    return environment


def test_install_reports_a_failing_install(training):
    training.install_requirements.side_effect = RuntimeError("conflict")
    result = CliRunner().invoke(
        cli, ["env", "install", "training", "-f", "Users/r.txt"]
    )
    assert result.exit_code == 1
    assert "Install failed: conflict" in result.output


def test_install_in_json_mode_reports_what_was_installed(training):
    result = CliRunner().invoke(
        cli, ["env", "install", "training", "-f", "Users/r.txt", "--json"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "environment": "training",
        "installed": "Users/r.txt",
    }
    training.install_requirements.assert_called_once_with(
        "Users/r.txt", await_installation=True
    )


# endregion
