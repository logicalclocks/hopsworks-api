"""CliRunner tests: list commands in a project made without the Serving service, so with no Models dataset.

The SDK's own guard raises: ModelServingApi._get and ModelRegistryApi._get run with the Models dataset
check answering False, as Hopsworks answers it in such a project.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import output, session
from hopsworks.cli.main import cli
from hsml.core.model_registry_api import ModelRegistryApi
from hsml.core.model_serving_api import ModelServingApi


@pytest.fixture
def no_models_dataset(mock_project, monkeypatch):
    monkeypatch.setattr(output, "JSON_MODE", False)
    sdk_client = SimpleNamespace(_project_name="wl_cli", _project_id=119, _project_backing_name="wl_cli")
    with mock.patch("hsml.core.dataset_api.DatasetApi.path_exists", return_value=False), mock.patch(
        "hsml.client._get_instance", return_value=sdk_client
    ):
        mock_project.get_model_serving.side_effect = lambda: ModelServingApi()._get()
        mock_project.get_model_registry.side_effect = lambda: ModelRegistryApi()._get()
        yield mock_project


def test_the_sdk_guard_is_what_the_cli_reads(no_models_dataset):
    for handle in (no_models_dataset.get_model_serving, no_models_dataset.get_model_registry):
        with pytest.raises(Exception) as e:
            handle()
        assert session.no_models_dataset(e.value)


@pytest.mark.parametrize(
    "args, headers",
    [
        (["agent", "list"], "ID  NAME  ENVIRONMENT  SCRIPT  STATUS"),
        (["model", "list"], "NAME  VERSION  FRAMEWORK  METRICS"),
        (["deployment", "list"], "ID  NAME  MODEL  VERSION  TOOL  STATUS"),
    ],
)
def test_a_listing_is_empty(no_models_dataset, args, headers):
    table = CliRunner().invoke(cli, args)
    assert table.exit_code == 0, table.output
    assert table.output.splitlines()[0].split() == headers.split()
    assert len(table.output.splitlines()) == 2
    listed = CliRunner().invoke(cli, ["--json", *args])
    assert listed.exit_code == 0, listed.output
    assert json.loads(listed.output) == []


def test_another_registry_refusal_still_fails(no_models_dataset):
    from hopsworks_common.client.exceptions import ModelRegistryException

    no_models_dataset.get_model_registry.side_effect = ModelRegistryException("No model registry shared with current project")
    result = CliRunner().invoke(cli, ["model", "list"])
    assert result.exit_code != 0
    assert "No model registry shared" in result.output + str(result.exception)


def test_info_keeps_the_sdk_error(no_models_dataset):
    result = CliRunner().invoke(cli, ["agent", "info", "anything"])
    assert result.exit_code != 0
    assert "No Models dataset exists" in result.output + str(result.exception)
