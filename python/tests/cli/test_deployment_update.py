"""``hops deployment update``, end to end against the in-memory serving API.

The same real login, SDK and REST client as test_deployment_env, on the same
``serving_server.ServingBackend``.
"""

from __future__ import annotations

from tests.cli import test_deployment_env as env


backend, tls, run, run_json = env.backend, env.tls, env.run, env.run_json


SERVING = ("PUT", "/hopsworks-api/api/project/119/serving")


def _model(version: int, framework: str = "PYTHON") -> dict:
    return {
        "id": str(version),
        "name": "test_model_name",
        "version": version,
        "framework": framework,
        "model_registry_id": 119,
        "project_name": "demo",
        "tags": [],
    }


def test_update_saves_a_new_version_and_keeps_the_deployment(backend):
    result, out = run_json(
        "update",
        "echo",
        "--cores",
        "2",
        "--memory",
        "2048",
        "--min-instances",
        "1",
        "--max-instances",
        "3",
        "--env",
        "torch-inference-pipeline",
    )
    assert result.exit_code == 0, result.output
    d = backend.deployment(119, "echo")
    assert (d.id, d.active, [v["version"] for v in d.versions]) == (7, 2, [1, 2])
    assert (out["result"], out["accepted"], out["write"], out["phase"]) == (
        "applied",
        True,
        "ok",
        "done",
    )
    assert out["changes"] == {
        "cores": [0.3, 2.0],
        "memory": [17, 2048],
        "min_instances": [0, 1],
        "max_instances": [10, 3],
        "environment": ["pandas-inference-pipeline", "torch-inference-pipeline"],
    }
    saved = backend.saves[0]
    assert saved["predictorResources"]["limits"] == {
        "cores": 2.0,
        "memory": 2048,
        "gpus": 2,
    }
    assert saved["predictorResources"]["requests"] == {
        "cores": 1.0,
        "memory": 2048,
        "gpus": 1,
    }
    assert out["after"]["config"]["max_instances"] == 3
    assert out["after"]["revision"] != out["before"]["revision"]
    assert backend.writes() == [SERVING]


def test_update_script_from_hopsfs_leaves_the_default_predictor(backend):
    backend.deployment(119, "echo").versions[0]["config"] = {
        "predictor": "default_predictor.py"
    }
    backend.files.add("/Projects/demo/Resources/predictor.py")
    result, out = run_json(
        "update", "echo", "--script", "/Projects/demo/Resources/predictor.py"
    )
    assert result.exit_code == 0, result.output
    assert out["result"] == "applied"
    assert backend.saves[0]["predictor"] == "/Projects/demo/Resources/predictor.py"
    assert out["after"]["config"]["script"] == "predictor.py"
    assert backend.writes() == [SERVING]


def test_update_script_that_does_not_exist_saves_nothing(backend):
    result, out = run_json("update", "echo", "--script", "/Projects/demo/missing.py")
    assert result.exit_code == 1
    assert (out["result"], out["accepted"], out["write"]) == (
        "refused",
        False,
        "not_sent",
    )
    assert "missing.py" in out["error"]
    assert backend.writes() == []
    assert backend.deployment(119, "echo").active == 1


def test_update_model_version(backend):
    backend.models[("test_model_name", 2)] = _model(2)
    result, out = run_json("update", "echo", "--model-version", "2")
    assert result.exit_code == 0, result.output
    assert out["changes"] == {"model_version": [1, 2]}
    assert backend.saves[0]["modelVersion"] == 2
    assert backend.deployment(119, "echo").config()["modelVersion"] == 2


def test_update_model_version_missing_or_other_framework_is_refused(backend):
    result = run("update", "echo", "--model-version", "5")
    assert result.exit_code == 1
    assert "has no version 5" in result.output
    backend.models[("test_model_name", 3)] = _model(3, framework="TENSORFLOW")
    result = run("update", "echo", "--model-version", "3")
    assert result.exit_code == 1
    assert "cannot change" in result.output
    assert backend.writes() == []


def test_update_unchanged_writes_nothing(backend):
    result, out = run_json(
        "update", "echo", "--model-version", "1", "--max-instances", "10"
    )
    assert result.exit_code == 0, result.output
    assert (out["result"], out["changes"]) == ("unchanged", {})
    assert backend.writes() == []


def test_update_on_a_stopped_deployment_saves_and_stays_stopped(backend):
    backend.deployment(119, "echo").status = "Stopped"
    result = run("update", "echo", "--memory", "1024")
    assert result.exit_code == 0, result.output
    d = backend.deployment(119, "echo")
    assert (d.active, d.status, d.revision) == (2, "Stopped", 1)
    assert "Stopped" in result.output
    assert "hops deployment start echo" in result.output


def test_update_while_starting_is_refused(backend):
    backend.deployment(119, "echo").status = "Starting"
    result, out = run_json("update", "echo", "--cores", "1")
    assert result.exit_code == 1
    assert (out["result"], out["write"]) == ("refused", "not_sent")
    assert backend.writes() == []


def test_update_rollout_that_fails_names_the_rollback(backend):
    backend.rollout_status = "Failed"
    result = run("update", "echo", "--cores", "1", "--timeout", "4")
    assert result.exit_code == 1
    assert "not ready" in result.output
    assert "hops deployment rollback echo 1" in result.output


def test_update_rejected_by_hopsworks_is_refused(backend):
    backend.reject_writes = (400, 240043, "Not enough quota for this deployment")
    result, out = run_json("update", "echo", "--memory", "999999")
    assert result.exit_code == 1
    assert (out["result"], out["write"], out["accepted"]) == (
        "refused",
        "rejected",
        False,
    )
    assert "quota" in out["error"]
    assert backend.deployment(119, "echo").active == 1


def test_update_needs_a_change_and_a_valid_instance_range(backend):
    assert run("update", "echo").exit_code == 2
    result = run("update", "echo", "--min-instances", "4", "--max-instances", "2")
    assert result.exit_code == 2
    result = run("update", "echo", "--min-instances", "11")
    assert result.exit_code == 2
    assert "--max-instances" in result.output
    assert backend.writes() == []
