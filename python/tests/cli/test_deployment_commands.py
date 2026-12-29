"""CliRunner tests for `hops deployment` reads, schema, create, predict, logs, delete and their failures.

Deployments and models are real `hsml` objects whose HTTP-backed methods are patched.
"""

from __future__ import annotations

import json
from unittest import mock

import pytest
from hopsworks_common import client
from hopsworks_common.constants import MODEL_SERVING
from hsml.deployment import Deployment
from hsml.deployment_schema import DeploymentSchema
from hsml.engine.serving_engine import ServingEngine
from hsml.model import Model
from hsml.model_registry import ModelRegistry
from hsml.predictor import Predictor

from tests.cli.helpers import invoke, set_outcome


SCHEMA = DeploymentSchema(
    serving_keys=[{"name": "cc_num", "type": "bigint"}],
    passed_features=[{"name": "amount", "type": "double"}],
    request_parameters=[{"name": "note"}],
    extra_logging_features=[{"name": "channel", "type": "string"}],
)


def _deployment(**predictor) -> Deployment:
    deployment = Deployment(
        Predictor(
            name="fraud",
            model_server="PYTHON",
            model_name="fraud",
            model_version=1,
            **predictor,
        )
    )
    for method in (
        "get_state",
        "start",
        "stop",
        "delete",
        "predict",
        "get_inference_url",
        "get_model",
        "read_logs",
        "tail_logs",
        "download_logs",
    ):
        setattr(deployment, method, mock.Mock(name=method))
    deployment.get_state.return_value = mock.Mock(status="Running")
    return deployment


@pytest.fixture
def serving(mock_project, monkeypatch):
    monkeypatch.setattr(client, "_is_kserve_installed", lambda: True)
    return mock_project.get_model_serving.return_value


@pytest.fixture
def fraud(serving):
    deployment = _deployment(schema=SCHEMA)
    serving.get_deployment.return_value = deployment
    return deployment


def _serve_stored_schema(monkeypatch, read) -> None:
    """Answer the download of a stored schema with `read`, raising it when it is an exception."""
    read_schema = mock.Mock()
    set_outcome(read_schema, read)
    monkeypatch.setattr(ServingEngine, "_read_schema", read_schema)


def _invoke(*args, **kwargs):
    """Run `hops deployment <args>`."""
    return invoke("deployment", *args, **kwargs)


# region Lookups and failing SDK calls


def test_list_reports_a_failure(serving):
    serving.get_deployments.side_effect = RuntimeError("down")
    result = _invoke("list")
    assert result.exit_code == 1
    assert "Could not list deployments: down" in result.output


@pytest.mark.parametrize("verb", ["info", "status", "schema", "start", "lineage"])
@pytest.mark.parametrize(
    ("found", "message"),
    [
        (None, "Deployment 'fraud' not found."),
        (RuntimeError("down"), "Deployment 'fraud' not found: down"),
    ],
    ids=["missing", "failing"],
)
def test_a_missing_or_unreadable_deployment_is_not_found(serving, verb, found, message):
    set_outcome(serving.get_deployment, found)
    result = _invoke(verb, "fraud")
    assert result.exit_code == 1
    assert message in result.output


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["start", "fraud"], "start", "Start failed: boom"),
        (["stop", "fraud"], "stop", "Stop failed: boom"),
        (["delete", "fraud", "--yes"], "delete", "Delete failed: boom"),
        (["predict", "fraud", "--data", "{}"], "predict", "Predict failed: boom"),
        (["logs", "fraud", "--download"], "download_logs", "Log download failed: boom"),
        (["logs", "fraud", "-f"], "tail_logs", "Log follow failed: boom"),
        (["logs", "fraud"], "read_logs", "Log fetch failed: boom"),
    ],
)
def test_a_failing_deployment_call_is_reported(fraud, args, method, message):
    getattr(fraud, method).side_effect = RuntimeError("boom")
    result = _invoke(*args)
    assert result.exit_code == 1
    assert message in result.output


# endregion

# region Info and status


def test_info_as_json(fraud):
    result = _invoke("info", "fraud", "--json")
    assert result.exit_code == 0, result.output
    info = json.loads(result.stdout)
    assert info["model_name"] == "fraud"
    assert info["schema_id"] == SCHEMA.schema_id
    assert info["status"] == "Running"


def _field(output: str, name: str) -> str:
    line = next(line for line in output.splitlines() if line.startswith(name + " "))
    return line[len(name) :].strip()


def test_info_shows_the_feature_view_and_manual_schema(serving):
    serving.get_deployment.return_value = _deployment(
        schema=SCHEMA,
        env_vars={
            MODEL_SERVING.FEATURE_VIEW_NAME_ENV_VAR: "txns",
            MODEL_SERVING.FEATURE_VIEW_VERSION_ENV_VAR: "2",
        },
    )
    result = _invoke("info", "fraud")
    assert result.exit_code == 0, result.output
    assert _field(result.output, "Feature view") == "txns v2"
    assert _field(result.output, "Schema") == "manual"


@pytest.mark.parametrize(
    ("schema_id", "read", "label"),
    [
        (None, None, "-"),
        ("s1", None, "-"),
        ("s1", DeploymentSchema(serving_keys=["id"], inferred=True), "inferred"),
        ("s1", RuntimeError("no file"), "unreadable"),
    ],
    ids=["no-schema", "schema-gone", "inferred", "unreadable"],
)
def test_info_labels_the_stored_schema(serving, monkeypatch, schema_id, read, label):
    env = {MODEL_SERVING.DEPLOYMENT_SCHEMA_ID_ENV_VAR: schema_id} if schema_id else {}
    serving.get_deployment.return_value = _deployment(env_vars=env)
    _serve_stored_schema(monkeypatch, read)
    result = _invoke("info", "fraud")
    assert result.exit_code == 0, result.output
    assert _field(result.output, "Schema") == label
    assert _field(result.output, "Feature view") == "-"


def test_status_falls_back_to_a_dash_when_the_state_cannot_be_fetched(fraud):
    fraud.get_state.side_effect = RuntimeError("unreachable")
    result = _invoke("status", "fraud")
    assert result.exit_code == 0, result.output
    assert result.output == "-\n"


def test_status_as_json_falls_back_to_a_dash_when_the_state_cannot_be_fetched(fraud):
    fraud.get_state.side_effect = RuntimeError("unreachable")
    result = _invoke("status", "fraud", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"name": "fraud", "status": "-"}


def test_status_uses_a_cached_status_when_the_state_has_none(fraud):
    fraud.get_state.return_value = None
    fraud.status = "Stopped"
    result = _invoke("status", "fraud")
    assert result.exit_code == 0, result.output
    assert result.output == "Stopped\n"


# endregion

# region Schema


def test_schema_lists_every_field_group(fraud):
    result = _invoke("schema", "fraud")
    assert result.exit_code == 0, result.output
    rows = {line.split()[1]: line.split() for line in result.output.splitlines()[2:6]}
    assert rows["cc_num"] == ["serving_keys", "cc_num", "bigint", "no", "yes"]
    assert rows["note"][2] == "unresolved"
    assert rows["channel"][-1] == "no"
    assert f"schema id: {SCHEMA.schema_id}" in result.output
    assert "unresolved types (not validated): note" in result.output


def test_schema_without_unresolved_types_says_nothing_about_them(serving):
    serving.get_deployment.return_value = _deployment(
        schema=DeploymentSchema(serving_keys=[{"name": "id", "type": "bigint"}])
    )
    result = _invoke("schema", "fraud")
    assert result.exit_code == 0, result.output
    assert "unresolved types" not in result.output


@pytest.mark.parametrize(
    ("args", "expected"),
    [
        (["--json"], SCHEMA.to_dict()),
        (["--json-schema"], SCHEMA.to_json_schema()),
    ],
    ids=["json", "json-schema"],
)
def test_schema_as_json(fraud, args, expected):
    result = _invoke("schema", "fraud", *args)
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == json.loads(json.dumps(expected))


@pytest.mark.parametrize(
    "url",
    ["https://serving.invalid/v1/models/fraud:predict", None],
    ids=["with-url", "without-istio"],
)
def test_schema_as_openapi(fraud, url):
    if url:
        fraud.get_inference_url.return_value = url
    else:
        fraud.get_inference_url.side_effect = RuntimeError("no istio")
    result = _invoke("schema", "fraud", "--openapi")
    assert result.exit_code == 0, result.output
    document = json.loads(result.stdout)
    assert document == json.loads(json.dumps(SCHEMA.to_openapi("fraud", url=url)))


@pytest.mark.parametrize(
    ("read", "message"),
    [
        (None, "Deployment 'fraud' has no deployment schema."),
        (RuntimeError("corrupt"), "Could not read the schema: corrupt"),
    ],
    ids=["none", "unreadable"],
)
def test_schema_without_a_readable_schema_fails(serving, monkeypatch, read, message):
    serving.get_deployment.return_value = _deployment(
        env_vars={MODEL_SERVING.DEPLOYMENT_SCHEMA_ID_ENV_VAR: "s1"}
    )
    _serve_stored_schema(monkeypatch, read)
    result = _invoke("schema", "fraud")
    assert result.exit_code == 1
    assert message in result.output


# endregion

# region Create


@pytest.fixture
def registry(mock_project):
    mr = mock.Mock(spec=ModelRegistry)
    mock_project.get_model_registry.return_value = mr
    return mr


@pytest.fixture
def model(registry, serving):
    model = Model(1, "fraud", version=3)
    model.deploy = mock.Mock(return_value=_deployment())
    registry.get_models.return_value = [model]
    registry.get_model.return_value = model
    return model


@pytest.mark.parametrize(
    ("found", "message"),
    [
        ([], "Model 'fraud' not found."),
        (RuntimeError("down"), "Model 'fraud' not found: down"),
    ],
    ids=["missing", "failing"],
)
def test_create_needs_the_model(registry, found, message):
    set_outcome(registry.get_models, found)
    result = _invoke("create", "fraud")
    assert result.exit_code == 1
    assert message in result.output


@pytest.mark.parametrize(
    ("uploaded", "script"),
    [
        (
            "Resources/deployments/scorer/predict.py",
            "/Projects/demo/Resources/deployments/scorer/predict.py",
        ),
        ("/Projects/demo/elsewhere/predict.py", "/Projects/demo/elsewhere/predict.py"),
        (None, "/Projects/demo/Resources/deployments/scorer/predict.py"),
    ],
    ids=["relative", "absolute", "unreported"],
)
def test_create_uploads_a_local_predictor_and_deploys_its_project_path(
    mock_project, model, tmp_path, uploaded, script
):
    predictor = tmp_path / "predict.py"
    predictor.write_text("class Predict: ...\n")
    dataset = mock_project.get_dataset_api.return_value
    dataset.mkdir.side_effect = RuntimeError("exists")
    dataset.upload.return_value = uploaded
    result = _invoke("create", "fraud", "--name", "scorer", "--script", str(predictor))
    assert result.exit_code == 0, result.output
    dataset.upload.assert_called_once_with(
        local_path=str(predictor),
        upload_path="Resources/deployments/scorer",
        overwrite=True,
    )
    assert model.deploy.call_args.kwargs["script_file"] == script
    assert f"Uploaded predictor -> {script}" in result.output


@pytest.mark.parametrize("given", ["predict.py", "/Projects/demo/Users/ann/predict.py"])
@pytest.mark.parametrize("mounted", [None, "Resources/deployments/scorer/predict.py"])
def test_create_uploads_a_file_of_the_local_disk_and_passes_one_of_the_mount(
    mock_project, model, monkeypatch, given, mounted
):
    monkeypatch.setattr("pathlib.Path.is_file", lambda self: str(self) == given)
    monkeypatch.setattr("hopsworks_common.util._hopsfs_path", lambda *_: mounted)
    dataset = mock_project.get_dataset_api.return_value
    dataset.upload.return_value = "Resources/deployments/scorer/predict.py"
    result = _invoke("create", "fraud", "--name", "scorer", "--script", given)
    assert result.exit_code == 0, result.output
    assert dataset.upload.called is (mounted is None)
    assert model.deploy.call_args.kwargs["script_file"] == (
        "/Projects/demo/Resources/deployments/scorer/predict.py"
    )


def test_create_passes_a_project_path_through(mock_project, model):
    result = _invoke("create", "fraud", "--script", "Resources/predict.py")
    assert result.exit_code == 0, result.output
    mock_project.get_dataset_api.assert_not_called()
    assert model.deploy.call_args.kwargs["script_file"] == "Resources/predict.py"


def test_create_reports_a_failing_upload(mock_project, model, tmp_path):
    predictor = tmp_path / "predict.py"
    predictor.write_text("")
    mock_project.get_dataset_api.return_value.upload.side_effect = RuntimeError("quota")
    result = _invoke("create", "fraud", "--script", str(predictor))
    assert result.exit_code == 1
    assert "Could not upload predictor: quota" in result.output
    model.deploy.assert_not_called()


def test_create_in_knative_mode_warns_that_it_is_deprecated(model):
    result = _invoke(
        "create",
        "fraud",
        "--knative",
        "--serving-tool",
        "kserve",
        "--passed-feature",
        "amount",
        "--no-default-predictor",
    )
    assert result.exit_code == 0, result.output
    assert "Knative mode is deprecated" in result.output
    kwargs = model.deploy.call_args.kwargs
    assert kwargs["knative_mode"] is True
    assert kwargs["serving_tool"] == "KSERVE"
    assert kwargs["passed_features"] == ["amount"]
    assert kwargs["default_predictor"] is False


def test_create_reports_a_failing_deploy(model):
    model.deploy.side_effect = RuntimeError("no capacity")
    result = _invoke("create", "fraud")
    assert result.exit_code == 1
    assert "Deployment creation failed: no capacity" in result.output


@pytest.mark.parametrize(
    ("schema", "reported"),
    [
        (
            SCHEMA,
            f"Deployment schema {SCHEMA.schema_id} with 4 field(s); unresolved types: note",
        ),
        (
            DeploymentSchema(serving_keys=[{"name": "id", "type": "bigint"}]),
            "with 1 field(s)\n",
        ),
    ],
    ids=["unresolved", "resolved"],
)
def test_create_reports_the_deployment_schema(model, schema, reported):
    model.deploy.return_value = _deployment(schema=schema)
    result = _invoke("create", "fraud")
    assert result.exit_code == 0, result.output
    assert "Deployed model fraud v3 as fraud" in result.output
    assert reported in result.output


def test_create_without_a_deployment_schema_reports_none(model):
    model.deploy.return_value = _deployment(schema=None)
    result = _invoke("create", "fraud")
    assert result.exit_code == 0, result.output
    assert "Deployed model fraud v3 as fraud" in result.output
    assert "Deployment schema" not in result.output


# endregion

# region Predict


def test_predict_requires_a_body(fraud):
    result = _invoke("predict", "fraud")
    assert result.exit_code == 2
    assert "Provide --data or --file." in result.output


def test_predict_rejects_a_body_that_is_not_json(fraud):
    result = _invoke("predict", "fraud", "--data", "{oops")
    assert result.exit_code == 2
    assert "Invalid JSON" in result.output
    fraud.predict.assert_not_called()


def test_predict_reads_a_file_and_can_skip_validation(fraud, tmp_path):
    body = tmp_path / "body.json"
    body.write_text('{"instances": [[1]]}')
    fraud.predict.return_value = {"predictions": [0.1]}
    result = _invoke("predict", "fraud", "--file", str(body), "--no-validate", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"predictions": [0.1]}
    fraud.predict.assert_called_once_with(data={"instances": [[1]]}, validate=False)


# endregion

# region Logs


def test_download_into_a_new_directory_in_json_mode(fraud, tmp_path):
    target = tmp_path / "logs"
    fraud.download_logs.return_value = [str(target / "a.log")]
    result = _invoke("logs", "fraud", "--download", "--dir", str(target), "--json")
    assert result.exit_code == 0, result.output
    assert target.is_dir()
    assert json.loads(result.stdout) == {"paths": [str(target / "a.log")]}


@pytest.mark.parametrize(
    ("args", "since"),
    [([], "now"), (["--since", "2026-01-01T00:00:00"], "2026-01-01T00:00:00")],
)
def test_follow_streams_until_interrupted(fraud, args, since):
    def chunks(**kwargs):
        yield "one\n"
        raise KeyboardInterrupt

    fraud.tail_logs.side_effect = chunks
    result = _invoke("logs", "fraud", "--follow", *args)
    assert result.exit_code == 0, result.output
    assert result.output == "one\n"
    assert fraud.tail_logs.call_args.kwargs["since"] == since


def test_follow_ends_when_the_stream_ends(fraud):
    fraud.tail_logs.return_value = iter(["a", "b\n"])
    result = _invoke("logs", "fraud", "-f")
    assert result.exit_code == 0, result.output
    assert result.output == "ab\n"


@pytest.mark.parametrize(
    ("text", "args", "expected"),
    [
        (None, [], "<no logs>\n"),
        ("line\n", ["--json"], {"component": "predictor", "logs": "line\n"}),
    ],
)
def test_one_shot_logs(fraud, text, args, expected):
    fraud.read_logs.return_value = text
    result = _invoke("logs", "fraud", *args)
    assert result.exit_code == 0, result.output
    assert (json.loads(result.stdout) if args else result.output) == expected


# endregion

# region Delete and lineage


def test_delete_deletes_once_confirmed(fraud):
    result = _invoke("delete", "fraud", "--force", input="y\n")
    assert result.exit_code == 0
    assert "Delete deployment 'fraud'?" in result.output
    fraud.delete.assert_called_once_with(force=True)


def test_delete_declined_deletes_nothing(fraud):
    result = _invoke("delete", "fraud", "--force", input="n\n")
    assert result.exit_code == 1
    assert "Delete deployment 'fraud'?" in result.output
    fraud.delete.assert_not_called()


def test_lineage_of_a_deployment_whose_model_is_gone_shows_only_the_model(fraud):
    fraud.get_model.return_value = None
    result = _invoke("lineage", "fraud", "--json")
    assert result.exit_code == 0, result.output
    assert "feature_view" not in result.stdout


# endregion
