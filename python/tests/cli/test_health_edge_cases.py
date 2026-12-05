"""Edge cases of the health report: odd timestamps and quantities, failures while reading, and absent tools."""

from __future__ import annotations

import subprocess
from datetime import datetime, timedelta, timezone
from unittest import mock

import hopsworks  # noqa: F401 - loads hsml in the order its modules need
import pytest
from hopsworks.cli import health, pipeline_data
from hopsworks_common import execution, job
from hsml import deployment, model_serving


SPEC = {
    "features": {"pipelines": [{"job": {"name": "fp"}}, {"job": {"name": "gone"}}]},
    "inference": {"realtime": {"deployment": "scorer"}},
}


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (0, datetime(1970, 1, 1, tzinfo=timezone.utc)),
        ("2026-01-02T03:04:05", datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)),
        ("yesterday", None),
        ("", None),
        (None, None),
        (
            datetime(2026, 1, 2, tzinfo=timezone.utc),
            datetime(2026, 1, 2, tzinfo=timezone.utc),
        ),
    ],
)
def test_submission_times_in_every_form_the_sdk_returns(value, expected):
    assert health._when(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"), [("", None), ("250m", 250), ("5000000n", 5), ("2", 2000)]
)
def test_cpu_quantities_in_millicores(value, expected):
    assert health._cpu_millis(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [("", None), ("512Mi", 512), ("2G", 2000), ("500K", 0.5), ("1048576", 1)],
)
def test_memory_quantities_in_mebibytes(value, expected):
    assert health._memory_mib(value) == expected


def _failed_run(download_logs):
    run = mock.Mock(spec=execution.Execution)
    run.id, run.state, run.final_status, run.duration = 7, "FAILED", "FAILED", None
    run.submission_time = datetime.now(timezone.utc) - timedelta(hours=1)
    run.download_logs.side_effect = download_logs
    return run


def _project(get_job, get_deployment):
    project = mock.Mock(name="Project")
    project.get_job_api.return_value.get_job.side_effect = get_job
    serving = mock.Mock(spec=model_serving.ModelServing)
    serving.get_deployment.side_effect = get_deployment
    project.get_model_serving.return_value = serving
    return project


# The real `_kubectl`, which `no_cluster` replaces in every test.
KUBECTL = health._kubectl


@pytest.fixture(autouse=True)
def no_cluster(monkeypatch):
    monkeypatch.setattr(health, "_kubectl", lambda *args: "")
    monkeypatch.setattr(pipeline_data, "collect", lambda project, doc, hours: [])


def test_unreadable_logs_and_jobs_are_reported_in_the_facts():
    fp = mock.Mock(spec=job.Job)
    fp.job_type, fp.job_schedule = "PYTHON", None
    fp.get_executions.return_value = [
        _failed_run(OSError("log server down")),
    ]
    jobs = {"fp": fp}

    def get_job(name):
        if name not in jobs:
            raise RuntimeError("job api unavailable")
        return jobs[name]

    facts = health.collect(_project(get_job, lambda name: None), SPEC, "demo")
    fp_facts, gone = facts["jobs"]
    assert fp_facts["runs"][0]["log_tail"] == "(logs unavailable: log server down)"
    assert fp_facts["runs"][0]["duration_s"] == 0
    assert fp_facts["scheduled"] is False
    assert gone == {"name": "gone", "error": "job api unavailable", "runs": []}
    assert facts["services"][0]["state"] == "missing"
    assert facts["overall"] == "failing"


def test_a_deployment_whose_state_cannot_be_read_is_unhealthy():
    scorer = mock.Mock(spec=deployment.Deployment)
    scorer.get_state.side_effect = RuntimeError("serving down")
    facts = health.collect(
        _project(lambda name: None, lambda name: scorer), SPEC, "demo"
    )
    assert facts["services"][0]["state"] == "unknown (serving down)"
    assert facts["counts"]["unhealthy_services"] == 1
    assert facts["overall"] == "failing"


def test_pod_usage_lines_without_every_column_are_skipped(monkeypatch):
    listed = (
        '{"items": [{"metadata": {"name": "scorer-predictor-1"}, "spec": {},'
        ' "status": {"phase": "Running"}}]}'
    )
    replies = {"get": listed, "top": "header-only\nscorer-predictor-1 c 100m 64Mi\n"}
    monkeypatch.setattr(health, "_kubectl", lambda *args: replies[args[0]])
    pod = health._pods({"scorer": "scorer-predictor"})["scorer"][0]
    assert (pod["cpu_m"], pod["memory_mib"], pod["ready"]) == (100, 64, "0/0")
    assert pod["cpu_limit_m"] is None


def test_kubectl_output_is_empty_without_kubectl(monkeypatch):
    monkeypatch.setattr(health.shutil, "which", lambda name: None)
    run = mock.Mock()
    monkeypatch.setattr(health.subprocess, "run", run)
    assert KUBECTL("get", "pods") == ""
    run.assert_not_called()


@pytest.mark.parametrize(
    ("returncode", "expected"), [(0, "pods"), (1, "")], ids=["succeeded", "failed"]
)
def test_kubectl_output_is_its_stdout_only_when_it_succeeds(
    monkeypatch, returncode, expected
):
    monkeypatch.setattr(health.shutil, "which", lambda name: "/bin/kubectl")
    run = mock.Mock(return_value=mock.Mock(returncode=returncode, stdout="pods"))
    monkeypatch.setattr(health.subprocess, "run", run)
    assert KUBECTL("get", "pods") == expected
    assert run.call_args.args[0] == ["kubectl", "get", "pods"]


@pytest.mark.parametrize(
    ("claude", "run"),
    [
        (None, mock.Mock()),
        ("/bin/claude", mock.Mock(side_effect=subprocess.TimeoutExpired("claude", 1))),
        (
            "/bin/claude",
            mock.Mock(return_value=mock.Mock(returncode=1, stdout="<p>x</p>")),
        ),
        ("/bin/claude", mock.Mock(side_effect=OSError("not a program"))),
    ],
    ids=["not-installed", "timed-out", "failed", "cannot-start"],
)
def test_no_summary_without_a_working_claude(monkeypatch, claude, run):
    monkeypatch.setattr(health.shutil, "which", lambda name: claude)
    monkeypatch.setattr(health.subprocess, "run", run)
    assert health.summarize({"counts": {}}) is None


def test_the_facts_go_to_claude_on_standard_input(monkeypatch):
    # On Windows `claude` is claude.cmd, and cmd.exe would read the quotes and ampersands
    # of log lines in its arguments as its own.
    claude = r"C:\npm\claude.cmd"
    monkeypatch.setattr(health.shutil, "which", lambda name: claude)
    run = mock.Mock(return_value=mock.Mock(returncode=0, stdout="<p>ok</p>"))
    monkeypatch.setattr(health.subprocess, "run", run)
    assert health.summarize({"log": 'say "hi" & exit'}) == "<p>ok</p>"
    assert run.call_args.args[0] == [claude, "-p", "--model", "haiku"]
    assert '\\"hi\\" & exit' in run.call_args.kwargs["input"]
    assert run.call_args.kwargs["encoding"] == "utf-8"
