"""CliRunner tests for `hops app` failures, create validation, logs, and the monitoring rows of `info`.

Apps are real SDK `App` objects whose HTTP-backed methods are patched; the app API is autospecced from `AppApi`.
"""

from __future__ import annotations

import json
from unittest import mock

import pytest
from hopsworks_common.app import App
from hopsworks_common.client.exceptions import JobExecutionException
from hopsworks_common.core.app_api import AppApi

from tests.cli.helpers import invoke


@pytest.fixture
def apps(mock_project):
    api = mock.create_autospec(AppApi, instance=True)
    mock_project.get_app_api.return_value = api
    return api


def _app(**fields) -> App:
    app = App(job_id=42, name="dash", **fields)
    for method in ("run", "redeploy", "stop", "delete", "get_logs", "get_url"):
        setattr(app, method, mock.Mock(name=method))
    app.get_url.return_value = "https://ui.invalid/apps/42"
    return app


@pytest.fixture
def dash(apps):
    app = _app(state="FINISHED")
    apps.get_app.return_value = app
    return app


def _invoke(*args, **kwargs):
    """Run `hops app <args>`."""
    return invoke("app", *args, **kwargs)


# region Failing SDK calls


def test_list_reports_a_failure(apps):
    apps.get_apps.side_effect = RuntimeError("down")
    result = _invoke("list")
    assert result.exit_code == 1
    assert "Could not list apps: down" in result.output


def test_an_unknown_app_is_not_found(apps):
    apps.get_app.return_value = None
    result = _invoke("info", "ghost")
    assert result.exit_code == 1
    assert "App 'ghost' not found." in result.output


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["start", "dash"], "run", "Start failed: boom"),
        (["redeploy", "dash"], "redeploy", "Redeploy failed: boom"),
        (["stop", "dash"], "stop", "Stop failed: boom"),
        (["delete", "dash", "--yes"], "delete", "Delete failed: boom"),
    ],
)
def test_a_failing_lifecycle_call_is_reported(dash, args, method, message):
    getattr(dash, method).side_effect = RuntimeError("boom")
    result = _invoke(*args)
    assert result.exit_code == 1
    assert message in result.output


def test_delete_with_force_goes_on_when_the_stop_fails(dash):
    dash.stop.side_effect = RuntimeError("not running")
    result = _invoke("delete", "dash", "--yes", "--force")
    assert result.exit_code == 0, result.output
    dash.delete.assert_called_once_with()


@pytest.mark.parametrize("verb", ["start", "redeploy"])
def test_start_and_redeploy_without_a_url_print_no_url(apps, verb):
    app = _app(state="RUNNING")
    apps.get_app.return_value = app
    result = _invoke(verb, "dash", "--no-wait")
    assert result.exit_code == 0, result.output
    assert "https://" not in result.output


# endregion

# region Url and logs


def test_url_of_an_idle_app_in_json_mode(apps, monkeypatch):
    from hopsworks_common import client

    monkeypatch.setattr(
        client, "_get_instance", lambda: mock.Mock(_base_url="https://c.invalid")
    )
    apps.get_app.return_value = _app(state="IDLE", app_url="https://apps.invalid/dash")
    result = _invoke("url", "dash", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"url": "https://apps.invalid/dash"}


def test_logs_report_a_request_failure(dash):
    dash.get_logs.side_effect = RuntimeError("permission denied")
    result = _invoke("logs", "dash")
    assert result.exit_code == 1
    assert "Could not read logs for app 'dash': permission denied" in result.output


@pytest.mark.parametrize(
    ("stream", "expected"),
    [
        ("both", {"stdout": "out", "stderr": "err"}),
        ("stdout", {"stdout": "out"}),
        ("stderr", {"stderr": "err"}),
    ],
)
def test_logs_in_json_mode_hold_the_chosen_streams(dash, stream, expected):
    dash.get_logs.return_value = {"stdout": "out", "stderr": "err"}
    result = _invoke("logs", "dash", "--stream", stream, "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == expected


def test_logs_of_stdout_only_mark_an_empty_stream(dash):
    dash.get_logs.return_value = {"stdout": "", "stderr": "err"}
    result = _invoke("logs", "dash", "--stream", "stdout")
    assert result.exit_code == 0, result.output
    assert result.output == "=== stdout ===\n(empty)\n"


def test_logs_of_a_running_app_with_an_unreadable_pod_fail_in_json_mode(apps):
    app = _app(state="RUNNING", serving=True)
    app.get_logs.side_effect = JobExecutionException(
        "Cannot read the logs of running app 'dash' from its pod: no."
    )
    apps.get_app.return_value = app
    result = _invoke("logs", "dash", "--json")
    assert result.exit_code == 1
    assert "from its pod: no." in result.output
    assert "https://ui.invalid/apps/42" in result.output


# endregion

# region Create


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (
            ["--git-url", "https://git.invalid/r.git", "--entrypoint-script", "a.py"],
            "Streamlit Git repository apps require --git-provider.",
        ),
        (
            ["--path", "Resources/a.py", "--entrypoint-script", "a.py"],
            "--entrypoint-script is only supported for Git repository apps.",
        ),
        (
            [
                "--app-kind",
                "custom",
                "--entrypoint-command",
                "serve",
                "--git-url",
                "https://git.invalid/r.git",
            ],
            "Git repository apps require --git-provider.",
        ),
        (
            [
                "--app-kind",
                "custom",
                "--entrypoint-command",
                "serve",
                "--entrypoint-script",
                "a.py",
            ],
            "--entrypoint-script is only supported for Git repository apps of the other kinds.",
        ),
    ],
    ids=[
        "git-without-provider",
        "script-without-git",
        "custom-git-without-provider",
        "custom-with-script",
    ],
)
def test_create_rejects_an_inconsistent_source(apps, args, message):
    result = _invoke("create", "dash", *args)
    assert result.exit_code == 1
    assert message in result.output
    apps.create_app.assert_not_called()


def test_create_forwards_git_auto_redeploy(apps):
    apps.create_app.return_value = _app()
    result = _invoke(
        "create",
        "dash",
        "--git-url",
        "https://git.invalid/r.git",
        "--git-provider",
        "GitHub",
        "--entrypoint-script",
        "app.py",
        "--git-auto-redeploy",
    )
    assert result.exit_code == 0, result.output
    assert apps.create_app.call_args.kwargs["git_auto_redeploy"] is True
    assert "ignoring" not in result.output


def test_create_gives_the_app_a_model_of_the_llm_gateway(apps):
    apps.create_app.return_value = _app()

    picked = _invoke(
        "create", "dash", "--path", "Resources/a.py", "--llm", "external:openai/gpt-5.4"
    )

    assert picked.exit_code == 0, picked.output
    assert apps.create_app.call_args.kwargs["llm"] == {
        "source": "EXTERNAL",
        "id": "openai/gpt-5.4",
    }


@pytest.mark.parametrize("llm", [(), ("--llm", "default")])
def test_create_without_a_pick_follows_the_project_default(apps, llm):
    apps.create_app.return_value = _app()

    result = _invoke("create", "dash", "--path", "Resources/a.py", *llm)

    assert result.exit_code == 0, result.output
    assert "llm" not in apps.create_app.call_args.kwargs


def test_create_refuses_an_llm_it_cannot_read(apps):
    result = _invoke("create", "dash", "--path", "Resources/a.py", "--llm", "gpt-5.4")

    assert result.exit_code == 2
    assert "SOURCE:ID" in result.output
    apps.create_app.assert_not_called()


def test_create_reports_a_failure(apps):
    apps.create_app.side_effect = RuntimeError("name taken")
    result = _invoke("create", "dash", "--path", "Resources/a.py")
    assert result.exit_code == 1
    assert "Could not create app: name taken" in result.output


def test_create_passes_every_option_when_the_signature_cannot_be_read(apps):
    create = mock.Mock(return_value=_app())
    create.__signature__ = "unreadable"
    apps.create_app = create
    result = _invoke("create", "dash", "--path", "Resources/a.py", "--app-port", "80")
    assert result.exit_code == 0, result.output
    assert create.call_args.kwargs["app_port"] == 80


# endregion

# region Monitoring rows of info


def _row(output: str, field: str) -> str:
    return next(line for line in output.splitlines() if line.startswith(field))


@pytest.mark.parametrize(
    ("monitoring", "state", "routes"),
    [
        (
            {
                "monitoringConfig": {
                    "enabled": True,
                    "routes": [
                        {"path": "/api", "matchType": "PREFIX"},
                        {"path": "/plain"},
                        {"matchType": "EXACT"},
                    ],
                }
            },
            "enabled",
            "/api (PREFIX), /plain",
        ),
        (
            {"monitoringConfig": {"enabled": True, "routes": []}},
            "enabled",
            "default ignored paths",
        ),
        (
            {"monitoringConfig": {"enabled": False, "routes": [{"path": "/a"}]}},
            "disabled",
            "-",
        ),
        ({}, "enabled", "default ignored paths"),
    ],
    ids=["routes", "no-routes", "disabled", "older-server"],
)
def test_info_shows_the_monitoring_config(apps, monitoring, state, routes):
    response = {"jobId": 42, "name": "dash", "state": "FINISHED", **monitoring}
    apps.get_app.return_value = App.from_response_json(response)
    result = _invoke("info", "dash")
    assert result.exit_code == 0, result.output
    assert _row(result.output, "Monitoring ").split()[-1] == state
    assert routes in _row(result.output, "Monitoring routes")


# endregion
