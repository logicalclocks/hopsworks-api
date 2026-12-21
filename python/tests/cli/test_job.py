"""`hops job`: the configuration create and deploy write, and what run, backfill, deploy and logs report."""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli import session
from hopsworks.cli.main import cli
from hopsworks_common import client
from hopsworks_common.core.job_api import JobApi
from hopsworks_common.job import Job


def _project(created: list):
    api = SimpleNamespace(
        get_configuration=lambda job_type: {
            "type": job_type,
            "environmentName": "default-env",
        },
        get_job=lambda name: None,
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


def _submit_spark_job(
    mock_project, tmp_path, monkeypatch, command, kind, filename, extra, defaults
):
    """Run `hops job <command>` for the job `aggregate` against a backend whose job defaults are `defaults`.

    Returns the result, each job configuration the backend received, and the dataset API mock.
    """
    writes = []

    def send(method, path, **options):
        if method == "GET" and path[-2:] == ["jobs", "aggregate"]:
            # The job does not exist yet.
            return {}
        if method == "GET":
            assert path[-2:] == [kind.lower(), "configuration"]
            return {"type": "sparkJobConfiguration", **defaults}
        assert method == "PUT"
        assert path[-2:] == ["jobs", "aggregate"]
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

    backend = SimpleNamespace(_project_id=7, _project_name="demo", _send_request=send)
    monkeypatch.setattr(client, "_get_instance", lambda: backend)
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
    return result, writes, dataset


@pytest.mark.parametrize("command", ["create", "deploy"])
@pytest.mark.parametrize(
    ("kind", "filename", "extra", "defaults", "main_class"),
    [
        (
            "SPARK",
            "aggregate.jar",
            ["--main-class", "com.acme.Aggregate"],
            {"mainClass": "com.acme.Default"},
            "com.acme.Aggregate",
        ),
        (
            "SPARK",
            "aggregate.jar",
            [],
            {"mainClass": "com.acme.Default"},
            "com.acme.Default",
        ),
        ("PYSPARK", "aggregate.py", [], {}, "org.apache.spark.deploy.PythonRunner"),
    ],
    ids=["given", "default", "pyspark"],
)
def test_spark_job_main_class_wire_config(
    mock_project,
    tmp_path,
    monkeypatch,
    command,
    kind,
    filename,
    extra,
    defaults,
    main_class,
):
    result, writes, _ = _submit_spark_job(
        mock_project, tmp_path, monkeypatch, command, kind, filename, extra, defaults
    )
    assert result.exit_code == 0, result.output
    (sent,) = writes
    assert sent["appPath"] == "hdfs:///Projects/demo/Resources/" + filename
    assert sent["mainClass"] == main_class


@pytest.mark.parametrize("command", ["create", "deploy"])
@pytest.mark.parametrize(
    ("kind", "filename", "extra", "defaults"),
    [
        ("SPARK", "aggregate.jar", [], {}),
        (
            "SPARK",
            "aggregate.jar",
            [],
            {"mainClass": "org.apache.spark.deploy.PythonRunner"},
        ),
        (
            "SPARK",
            "aggregate.jar",
            ["--main-class", "org.apache.spark.deploy.PythonRunner"],
            {},
        ),
        ("SPARK", "aggregate.zip", ["--main-class", "com.acme.Aggregate"], {}),
        ("SPARK", "aggregate.jar", ["--main-class", "  "], {}),
        ("PYSPARK", "aggregate.py", ["--main-class", "com.acme.Aggregate"], {}),
    ],
    ids=[
        "none",
        "python-runner-default",
        "python-runner-given",
        "not-a-jar",
        "blank",
        "pyspark-given-one",
    ],
)
def test_a_spark_job_without_a_usable_main_class_is_refused(
    mock_project, tmp_path, monkeypatch, command, kind, filename, extra, defaults
):
    result, writes, dataset = _submit_spark_job(
        mock_project, tmp_path, monkeypatch, command, kind, filename, extra, defaults
    )
    assert result.exit_code == 2, result.output
    assert "--main-class" in result.output
    assert writes == []
    dataset.mkdir.assert_not_called()
    dataset.upload.assert_not_called()


@pytest.mark.parametrize("command", ["create", "deploy"])
@pytest.mark.parametrize(
    ("kind", "filename", "extra"),
    [
        ("PYSPARK", "train.jar", ["--main-class", "com.acme.Train"]),
        ("PYSPARK", "train.jar", []),
        ("SPARK", "train.py", []),
    ],
    ids=["pyspark-jar-with-a-class", "pyspark-jar", "spark-script"],
)
def test_a_spark_job_of_the_other_spark_type_is_refused(
    mock_project, tmp_path, monkeypatch, command, kind, filename, extra
):
    """The backend takes the type from the entry class, so it would record the other type."""
    result, writes, dataset = _submit_spark_job(
        mock_project, tmp_path, monkeypatch, command, kind, filename, extra, {}
    )
    assert result.exit_code == 2, result.output
    assert (
        "A PYSPARK application is a .py or .ipynb file, and a SPARK one a .jar file."
    ) in result.output
    assert writes == []
    dataset.upload.assert_not_called()


def _materialization_job(mock_project, last_status: str) -> Job:
    """A materialization job whose last execution ended in `last_status`, and whose next one is 16."""
    job = Job(1, "events_offline_fg_materialization", 0, {}, "PYTHON", "user")
    last = SimpleNamespace(final_status=last_status)
    job._job_api.last_execution = mock.Mock(return_value=[last])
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
    return job


# The arguments after the job name: run takes none, backfill a window.
SUBMISSIONS = {
    "run": [],
    "backfill": ["--start-time", "2026-03-01", "--end-time", "2026-03-02", "--no-wait"],
}


@pytest.mark.parametrize("command", SUBMISSIONS)
def test_materialization_json_submission_result(mock_project, command):
    job = _materialization_job(mock_project, "SUCCEEDED")
    result = CliRunner().invoke(
        cli, ["job", command, job.name, "--json", *SUBMISSIONS[command]]
    )
    assert result.exit_code == 0, (result.exception, result.output)
    job._execution_api._start.assert_called_once()
    assert json.loads(result.stdout)["id"] == 16
    assert "Launching job" in result.stderr


@pytest.mark.parametrize("command", SUBMISSIONS)
def test_materialization_with_an_active_execution_starts_none(mock_project, command):
    job = _materialization_job(mock_project, "UNDEFINED")
    result = CliRunner().invoke(
        cli, ["job", command, job.name, "--json", *SUBMISSIONS[command]]
    )
    assert result.exit_code == 1
    job._execution_api._start.assert_not_called()
    assert "no new execution" in result.stderr
    assert result.stdout == ""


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
    assert "Job created" in result.stderr
    assert "Job started" in result.stderr
    job.run.assert_called_once()
