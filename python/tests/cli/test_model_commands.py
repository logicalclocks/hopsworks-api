"""CliRunner tests for `hops model` listing, lookups, register options, download and delete.

Models are real `hsml` objects whose HTTP-backed methods are patched; the registry is a `Mock(spec=ModelRegistry)`.
"""

from __future__ import annotations

import json
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common import client
from hopsworks_common.client.base import Client
from hsml.model import Model
from hsml.model_registry import ModelRegistry


@pytest.fixture
def registry(mock_project):
    mr = mock.Mock(spec=ModelRegistry)
    mr.model_registry_id = 5
    mock_project.get_model_registry.return_value = mr
    return mr


@pytest.fixture
def fraud(registry, monkeypatch):
    model = Model(1, "fraud", version=2, framework="SKLEARN", description="Fraud.")
    for method in ("download", "delete", "save"):
        monkeypatch.setattr(model, method, mock.Mock(name=method))
    monkeypatch.setattr(model, "get_tags", mock.Mock(return_value={}))
    registry.get_model.return_value = model
    registry.get_models.return_value = [model]
    return model


# region List


@pytest.fixture
def rest(monkeypatch):
    instance = mock.Mock(spec=Client)
    instance._project_id = 119
    monkeypatch.setattr(client, "_get_instance", lambda: instance)
    return instance


@pytest.mark.parametrize(
    "payload",
    [
        [{"name": "fraud", "version": 1, "metrics": {"auc": 0.9}}],
        {"items": [{"name": "fraud", "version": 1, "metrics": {"auc": 0.9}}]},
    ],
    ids=["list", "items"],
)
def test_list_reads_the_registry_models(registry, rest, payload):
    rest._send_request.return_value = payload
    result = CliRunner().invoke(cli, ["model", "list"])
    assert result.exit_code == 0, result.output
    assert "fraud" in result.output and "auc=0.9" in result.output
    assert rest._send_request.call_args.args[:2] == (
        "GET",
        ["project", 119, "modelregistries", 5, "models"],
    )


@pytest.mark.parametrize("payload", [{}, {"items": None}, None, "not json"], ids=str)
def test_list_of_an_empty_or_unreadable_reply_is_empty(registry, rest, payload):
    rest._send_request.return_value = payload
    result = CliRunner().invoke(cli, ["model", "list", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []


def test_list_without_a_registry_id_sends_no_request(registry, rest):
    registry.model_registry_id = None
    result = CliRunner().invoke(cli, ["model", "list", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == []
    rest._send_request.assert_not_called()


def test_list_shows_a_dash_for_a_model_without_metrics(registry, rest):
    rest._send_request.return_value = [{"name": "fraud", "version": 1}]
    result = CliRunner().invoke(cli, ["model", "list"])
    assert result.exit_code == 0, result.output
    row = next(line for line in result.output.splitlines() if "fraud" in line)
    assert row.split()[-1] == "-"


def test_list_reports_a_failing_request(registry, rest):
    rest._send_request.side_effect = RuntimeError("forbidden")
    result = CliRunner().invoke(cli, ["model", "list"])
    assert result.exit_code == 1
    assert "Could not list models: forbidden" in result.output


# endregion

# region Lookups


def test_info_of_a_missing_version_names_it(registry):
    registry.get_model.return_value = None
    result = CliRunner().invoke(cli, ["model", "info", "fraud", "--version", "99"])
    assert result.exit_code == 1
    assert "Model 'fraud' version 99 not found." in result.output
    registry.get_model.assert_called_once_with("fraud", version=99)


@pytest.mark.parametrize(
    "verb", [["info"], ["download"], ["delete", "--yes"], ["lineage"]]
)
@pytest.mark.parametrize(
    ("found", "message"),
    [
        ([], "Model 'fraud' not found."),
        (RuntimeError("down"), "Model 'fraud' not found: down"),
    ],
    ids=["missing", "failing"],
)
def test_a_missing_or_unreadable_model_is_not_found(registry, verb, found, message):
    if isinstance(found, Exception):
        registry.get_model.side_effect = found
        registry.get_models.side_effect = found
    else:
        registry.get_model.return_value = None
        registry.get_models.return_value = found
    version = ["--version", "1"] if verb[0] == "delete" else []
    result = CliRunner().invoke(cli, ["model", verb[0], "fraud", *version, *verb[1:]])
    assert result.exit_code == 1
    assert message in result.output


def test_info_shows_the_latest_version(fraud):
    result = CliRunner().invoke(cli, ["model", "info", "fraud"])
    assert result.exit_code == 0, result.output
    assert "SKLEARN" in result.output and "Fraud." in result.output


# endregion

# region Register


@pytest.fixture
def artifact(tmp_path):
    path = tmp_path / "model.pkl"
    path.write_bytes(b"model")
    return path


def _register(artifact, *args):
    return CliRunner().invoke(
        cli,
        ["model", "register", "fraud", str(artifact), "--framework", "sklearn", *args],
    )


def test_register_passes_the_input_example_and_metrics(registry, fraud, artifact):
    registry.sklearn.create_model.return_value = fraud
    example = artifact.parent / "example.json"
    example.write_text('{"amount": 1.5}')
    result = _register(
        artifact,
        "--input-example",
        str(example),
        "--metrics",
        "auc=0.9, ,noise,f1=0.8",
    )
    assert result.exit_code == 0, result.output
    kwargs = registry.sklearn.create_model.call_args.kwargs
    assert kwargs["input_example"] == {"amount": 1.5}
    assert kwargs["metrics"] == {"auc": 0.9, "f1": 0.8}
    fraud.save.assert_called_once_with(str(artifact))
    assert "Registered model fraud v2" in result.output


def test_register_rejects_an_input_example_that_is_not_json(registry, artifact):
    example = artifact.parent / "example.json"
    example.write_text("{amount")
    result = _register(artifact, "--input-example", str(example))
    assert result.exit_code == 1
    assert "Invalid input example" in result.output
    registry.sklearn.create_model.assert_not_called()


def test_register_rejects_a_metric_that_is_not_a_number(registry, artifact):
    result = _register(artifact, "--metrics", "auc=high")
    assert result.exit_code == 2
    assert "Metric 'auc=high' must be 'name=number'" in result.output
    registry.sklearn.create_model.assert_not_called()


def test_register_links_the_latest_feature_view(
    mock_project, registry, fraud, artifact
):
    fs = mock_project.get_feature_store.return_value
    view = mock.Mock(version=3)
    fs.get_feature_view.return_value = view
    registry.sklearn.create_model.return_value = fraud
    result = _register(artifact, "--feature-view", "txns", "--td-version", "4")
    assert result.exit_code == 0, result.output
    kwargs = registry.sklearn.create_model.call_args.kwargs
    assert kwargs["feature_view"] is view
    assert kwargs["training_dataset_version"] == 4


@pytest.mark.parametrize(
    ("found", "message"),
    [
        (None, "Feature view 'txns' not found."),
        (RuntimeError("down"), "Feature view 'txns' not found: down"),
    ],
    ids=["missing", "failing"],
)
def test_register_refuses_a_feature_view_it_cannot_find(
    mock_project, registry, artifact, found, message
):
    fs = mock_project.get_feature_store.return_value
    if isinstance(found, Exception):
        fs.get_feature_view.side_effect = found
    else:
        fs.get_feature_view.return_value = found
    result = _register(artifact, "--feature-view", "txns")
    assert result.exit_code == 1
    assert message in result.output
    registry.sklearn.create_model.assert_not_called()


def test_register_refuses_a_framework_the_registry_lacks(registry, artifact):
    registry.sklearn = None
    result = _register(artifact)
    assert result.exit_code == 1
    assert "Framework 'sklearn' not supported by the SDK." in result.output


def test_register_reports_a_failing_save(registry, fraud, artifact):
    registry.sklearn.create_model.return_value = fraud
    fraud.save.side_effect = RuntimeError("disk full")
    result = _register(artifact)
    assert result.exit_code == 1
    assert "Model register failed: disk full" in result.output


# endregion

# region Download and delete


def test_download_reports_a_failure(fraud):
    fraud.download.side_effect = RuntimeError("gone")
    result = CliRunner().invoke(cli, ["model", "download", "fraud"])
    assert result.exit_code == 1
    assert "Download failed: gone" in result.output


@pytest.mark.parametrize(
    ("answer", "exit_code", "deleted"), [("y\n", 0, True), ("n\n", 1, False)]
)
def test_delete_asks_for_confirmation(fraud, answer, exit_code, deleted):
    result = CliRunner().invoke(
        cli, ["model", "delete", "fraud", "--version", "2"], input=answer
    )
    assert result.exit_code == exit_code
    assert "Delete model 'fraud' v2?" in result.output
    assert fraud.delete.called is deleted


def test_delete_in_json_mode_does_not_ask(fraud):
    result = CliRunner().invoke(
        cli, ["model", "delete", "fraud", "--version", "2", "--json"]
    )
    assert result.exit_code == 0, result.output
    fraud.delete.assert_called_once_with()


def test_delete_reports_a_failure(fraud):
    fraud.delete.side_effect = RuntimeError("in use")
    result = CliRunner().invoke(
        cli, ["model", "delete", "fraud", "--version", "2", "--yes"]
    )
    assert result.exit_code == 1
    assert "Delete failed: in use" in result.output


# endregion
