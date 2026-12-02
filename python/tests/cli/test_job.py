"""`hops job create`: the job's configuration, including its environment."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.main import cli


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


@pytest.mark.parametrize("command", ["create", "deploy"])
@pytest.mark.parametrize(
    ("kind", "filename", "extra", "main_class", "defaults"),
    [
        (
            "SPARK",
            "aggregate.jar",
            ["--main-class", "com.acme.Aggregate"],
            "com.acme.Aggregate",
            {"mainClass": "com.acme.Default"},
        ),
        (
            "SPARK",
            "aggregate.jar",
            [],
            "com.acme.Default",
            {"mainClass": "com.acme.Default"},
        ),
        ("PYSPARK", "aggregate.py", [], "org.apache.spark.deploy.PythonRunner", {}),
        ("SPARK", "aggregate.jar", [], None, {}),
        (
            "SPARK",
            "aggregate.jar",
            [],
            None,
            {"mainClass": "org.apache.spark.deploy.PythonRunner"},
        ),
        (
            "SPARK",
            "aggregate.jar",
            ["--main-class", "org.apache.spark.deploy.PythonRunner"],
            None,
            {},
        ),
        ("SPARK", "aggregate.zip", ["--main-class", "com.acme.Aggregate"], None, {}),
        ("SPARK", "aggregate.jar", ["--main-class", "  "], None, {}),
        ("PYSPARK", "aggregate.py", ["--main-class", "com.acme.Aggregate"], None, {}),
    ],
)
def test_spark_job_main_class_wire_config(
    mock_project,
    tmp_path,
    monkeypatch,
    command,
    kind,
    filename,
    extra,
    main_class,
    defaults,
):
    from hopsworks_common import client
    from hopsworks_common.core.job_api import JobApi
    from hopsworks_common.job import Job

    writes = []

    def send(method, path, **options):
        if method == "GET":
            assert path[-2:] == [kind.lower(), "configuration"]
            return {"type": "sparkJobConfiguration", **defaults}
        assert method == "PUT" and path[-2:] == ["jobs", "aggregate"]
        cfg = json.loads(options["data"])
        writes.append(cfg)
        return {
            "id": 42,
            "name": "aggregate",
            "creationTime": 0,
            "jobType": kind,
            "creator": "operator",
            "config": cfg,
        }

    monkeypatch.setattr(
        client,
        "_get_instance",
        lambda: SimpleNamespace(
            _project_id=7, _project_name="demo", _send_request=send
        ),
    )
    monkeypatch.setattr(Job, "get_url", lambda self: "offline/job")
    mock_project.get_job_api.return_value = JobApi()
    dataset = mock_project.get_dataset_api.return_value
    remote_path = "Resources/" + filename
    dataset.upload.return_value = remote_path
    if command == "deploy":
        local = tmp_path / filename
        local.write_bytes(b"local artifact")
        target = [str(local)]
    else:
        target = ["--app-path", remote_path]
    result = CliRunner().invoke(
        cli, ["job", command, "aggregate", *target, "--type", kind, *extra]
    )
    if main_class is None:
        assert result.exit_code == 2 and "--main-class" in result.output, result.output
        assert not writes
        dataset.mkdir.assert_not_called()
        dataset.upload.assert_not_called()
    else:
        assert result.exit_code == 0, result.output
        (sent,) = writes
        assert sent["appPath"] == "hdfs:///Projects/demo/" + remote_path
        assert sent["mainClass"] == main_class


@pytest.mark.parametrize("command", ["run", "backfill"])
@pytest.mark.parametrize("active", [False, True])
def test_materialization_json_submission_result(mock_project, command, active):
    from hopsworks_common.job import Job

    job = Job(1, "events_offline_fg_materialization", 0, {}, "PYTHON", "user")
    job._job_api.last_execution = mock.Mock(
        return_value=[
            SimpleNamespace(final_status="UNDEFINED" if active else "SUCCEEDED")
        ]
    )
    job.get_url = lambda: "offline/job"
    execution = SimpleNamespace(
        id=16,
        state="RUNNING",
        final_status="UNDEFINED",
        submission_time=0,
        duration=0,
        resources=None,
        get_url=lambda: "offline/execution/16",
    )
    job._execution_api._start = mock.Mock(return_value=execution)
    mock_project.get_job_api.return_value.get_job.return_value = job
    args = ["job", command, job.name, "--json"]
    if command == "backfill":
        args += ["--start-time", "2026-03-01", "--end-time", "2026-03-02", "--no-wait"]
    result = CliRunner().invoke(cli, args)
    assert job._execution_api._start.call_count == int(not active)
    if active:
        assert result.exit_code == 1 and "no new execution" in result.stderr
        assert result.stdout == ""
    else:
        assert result.exit_code == 0, (result.exception, result.output)
        assert json.loads(result.stdout)["id"] == 16
        assert "Launching job" in result.stderr


def test_deploy_run_returns_one_json_execution(mock_project):
    job_api = mock_project.get_job_api.return_value
    job_api.get_configuration.return_value = {"type": "pythonJobConfiguration"}
    job = mock.Mock(id=3)
    job.name = "daily"

    def create(**kwargs):
        print("Job created successfully")
        return job

    job_api.create_job.side_effect = create

    def run(**kwargs):
        print("Job started successfully")
        return SimpleNamespace(id=9, state="RUNNING")

    job.run.side_effect = run
    result = CliRunner().invoke(
        cli, ["--json", "job", "deploy", "daily", "Resources/daily.py", "--run"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["id"] == 9
    assert "Job created" in result.stderr and "Job started" in result.stderr
    job.run.assert_called_once()
