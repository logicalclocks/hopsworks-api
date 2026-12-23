"""`hops job`: the job's configuration, its logs, and waits that follow an execution."""

from __future__ import annotations

from types import SimpleNamespace
from unittest import mock

import click
import pytest
from click.testing import CliRunner
from hopsworks.cli import session, waits
from hopsworks.cli.commands import job as job_cmd
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import RestAPIError

from tests.cli.conftest import PENDING_REASON, backend, execution


def _project(created: list):
    api = SimpleNamespace(
        get_configuration=lambda job_type: {
            "type": job_type,
            "environmentName": "default-env",
        },
        create_job=lambda name, config: (
            created.append((name, config)) or SimpleNamespace(name=name)
        ),
    )
    return SimpleNamespace(get_job_api=lambda: api)


def test_create_runs_the_job_in_the_named_environment(monkeypatch):
    created: list = []
    monkeypatch.setattr(session, "get_project", lambda ctx: _project(created))
    args = [
        "job",
        "create",
        "ingest",
        "--type",
        "python",
        "--app-path",
        "Resources/a.py",
    ]
    done = CliRunner().invoke(
        cli, [*args, "--env", "helpdesk-example-env", "--args", "--docs d"]
    )
    assert done.exit_code == 0, done.output
    name, config = created[0]
    assert name == "ingest" and config["appPath"] == "Resources/a.py"
    assert config["environmentName"] == "helpdesk-example-env"
    assert config["defaultArgs"] == "--docs d"

    # Without --env the type's default stays.
    assert CliRunner().invoke(cli, args).exit_code == 0
    assert created[1][1]["environmentName"] == "default-env"


def test_logs_download_into_the_given_dir_not_the_working_directory(
    monkeypatch, tmp_path
):
    calls = []
    execution = SimpleNamespace(
        id=7,
        download_logs=lambda path=None: (
            calls.append(path) or (f"{path}/stdout.log", f"{path}/stderr.log")
        ),
    )
    job = SimpleNamespace(get_executions=lambda: [execution])
    monkeypatch.setattr(
        session,
        "get_project",
        lambda ctx: SimpleNamespace(
            get_job_api=lambda: SimpleNamespace(get_job=lambda name: job)
        ),
    )
    logs = tmp_path / "Logs" / "factory" / "churn"
    done = CliRunner().invoke(cli, ["job", "logs", "churn-train", "--dir", str(logs)])
    assert done.exit_code == 0, done.output
    assert calls == [str(logs)] and logs.is_dir()
    assert "working directory" not in done.output


def test_kube_reason_names_why_a_pod_is_not_scheduled(unschedulable):
    assert waits.kube_reason(unschedulable) == PENDING_REASON


def test_kube_reason_is_the_newest_warning_event(unschedulable):
    pod = unschedulable["job"]["pods"]["items"][0]
    older = {**pod["events"]["items"][0], "age": "3m", "message": "0/6 nodes: older"}
    pod["events"]["items"].insert(0, older)
    assert waits.kube_reason(unschedulable) == PENDING_REASON


def test_kube_reason_falls_back_to_the_condition_of_a_pod_not_ready(unschedulable):
    unschedulable["job"]["pods"]["items"][0]["events"] = {"items": []}
    assert waits.kube_reason(unschedulable) == PENDING_REASON.removeprefix(
        "FailedScheduling: "
    )


def test_kube_reason_keeps_a_message_that_names_its_reason(unschedulable):
    event = {"type": "Warning", "reason": "BackOff", "message": "BackOff pulling image"}
    unschedulable["job"]["pods"]["items"][0]["events"] = {"items": [event]}
    assert waits.kube_reason(unschedulable) == "BackOff pulling image"


def test_kube_reason_without_a_reason():
    assert waits.kube_reason(None) is None
    assert waits.kube_reason({}) is None
    # A Python job's execution once its pod is gone, and a Python App's execution.
    assert waits.kube_reason(execution("get_python_failed")["kubeMonitor"]) is None
    assert waits.kube_reason(execution("get_app_running")["kubeMonitor"]) is None


# The backend's answer to an expansion it does not know, as captured.
NOT_FOUND = {
    "errorCode": 120004,
    "usrMsg": "HTTP 404 Not Found",
    "errorMsg": "Web application exception occurred",
}


def _rest_error(status: int, body: dict) -> RestAPIError:
    response = mock.Mock(status_code=status, reason="", content=b"")
    response.json.return_value = body
    return RestAPIError("https://h/hopsworks-api/api/project", response)


def test_execution_json_falls_back_when_the_backend_has_no_kube_monitor():
    fake = mock.MagicMock(_project_id=7)
    fake._send_request.side_effect = [
        _rest_error(404, NOT_FOUND),
        {"state": "FINISHED"},
    ]
    with mock.patch("hopsworks_common.client._get_instance", return_value=fake):
        assert job_cmd._execution_json("train", 3, kube=True) == {"state": "FINISHED"}
    first, second = fake._send_request.call_args_list
    assert first.kwargs == {"query_params": {"expand": "kube_monitor"}}
    assert second.args == ("GET", ["project", 7, "jobs", "train", "executions", 3])
    assert second.kwargs == {}


def test_execution_json_lets_any_other_error_through():
    fake = mock.MagicMock(_project_id=7)
    fake._send_request.side_effect = [_rest_error(500, {"errorMsg": "boom"})]
    with (
        mock.patch("hopsworks_common.client._get_instance", return_value=fake),
        pytest.raises(RestAPIError),
    ):
        job_cmd._execution_json("train", 3, kube=True)


QUOTA = {
    "method": "RESOURCE_QUOTA",
    "source": "hopsworks-compute",
    "cpu": {"limit": 4.15, "used": 2.2},
    "memory": {"limit": 17985175552.0, "used": 4966055936.0},
}


def _in_progress(name, job_type, ident, state):
    return {
        "name": name,
        "jobType": job_type,
        "executions": {"items": [{"id": ident, "state": state}]},
    }


JOBS_HERE = {
    "items": [
        _in_progress("transitmap", "PYTHON_APP", 3, "RUNNING"),
        _in_progress("etl", "PYTHON", 7, "QUEUED"),
        _in_progress("copy", "PYSPARK", 5, "QUEUED"),
        _in_progress("old", "PYTHON", 2, "FINISHED"),
    ]
}


def _held(states, monitor=None, reads=None, start_timeout=600):
    """`_follow` while the backend reports `states`, one per poll; only HTTP is fake."""
    polls = iter(states)

    def send(method, path, query_params=None, headers=None, data=None):
        if path[-1] in ("quota", "jobs"):
            if reads is None:
                raise _rest_error(500, {})
            return reads[path[-1]]
        return {"id": 7, "state": next(polls), "kubeMonitor": monitor or {}}

    fake = mock.MagicMock(_project_id=7)
    fake._send_request.side_effect = send
    with mock.patch("hopsworks_common.client._get_instance", return_value=fake):
        job_cmd._follow("etl", 7, "", start_timeout, None)


def test_a_held_wait_says_so_with_what_the_project_runs(clock, capsys):
    _held(
        [*["QUEUED"] * 30, "RUNNING", "FINISHED"],
        backend("job_held_unjudged")["kubeMonitor"],
        {"quota": QUOTA, "jobs": JOBS_HERE},
    )
    unjudged = "it waits in the cluster's queue (Kueue), which gives no reason yet"
    assert capsys.readouterr().out.splitlines() == [
        "etl: execution #7: QUEUED (0 s)",
        f"etl: execution #7: still QUEUED after 12 s: {unjudged}",
        "  The project uses 2.2 of 4.15 CPU cores and 4.62 of 16.75 GiB of memory.",
        "  Also in progress here: job copy (QUEUED), app transitmap (RUNNING).",
        f"etl: execution #7: still QUEUED after 72 s: {unjudged}",
        "etl: execution #7: RUNNING (90 s)",
        "etl: execution #7: FINISHED (93 s)",
    ]


def test_a_failed_project_read_is_said_and_ends_nothing(clock, capsys):
    _held([*["QUEUED"] * 6, "RUNNING", "FINISHED"])
    out = capsys.readouterr().out
    assert "still QUEUED after 12 s: Hopsworks gives no reason" in out
    assert "  The project's quota could not be read." in out
    assert "  The project's other runs could not be read." in out
    assert "FINISHED" in out


def test_a_held_wait_that_ends_says_why_on_one_line(clock):
    monitor = backend("job_held")["kubeMonitor"]
    for event in monitor["workload"]["events"]["items"]:
        event.update(reason="Failed", message="failed to pull image\nrpc error: NotFound")
    with pytest.raises(click.ClickException) as ended:
        _held(["DEPLOYING"] * 20, monitor, start_timeout=30)
    assert ended.value.message == (
        "etl: execution #7 still DEPLOYING after 30 s: Failed: failed to pull image rpc error: NotFound. "
        "The execution is left as is: `hops job wait etl --execution 7` waits again, "
        "`hops job stop etl` ends it, or raise --start-timeout."
    )


@pytest.mark.parametrize(
    ("args", "seconds"), [([], 30), (["--start-timeout", "60"], 60)]
)
def test_the_environment_sets_the_start_timeout_and_the_option_wins(
    monkeypatch, args, seconds
):
    monkeypatch.setenv("HOPS_START_TIMEOUT", "30")

    @click.command()
    @job_cmd._start_timeout_option
    def command(start_timeout):
        click.echo(start_timeout)

    assert CliRunner().invoke(command, args).output == f"{seconds}\n"
