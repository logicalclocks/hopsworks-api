"""CliRunner tests for `hops job` reads, deploy, runs, logs, schedules, tags and their failures.

Jobs and executions are real SDK objects whose HTTP-backed methods are patched; the job API is autospecced from `JobApi`.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common.core.execution_pod_log import ExecutionPodLog
from hopsworks_common.core.job_api import JobApi
from hopsworks_common.execution import Execution
from hopsworks_common.job import Job
from hopsworks_common.job_schedule import JobSchedule
from hopsworks_common.user import User

from tests.cli.helpers import invoke, set_outcome


NEW_YEAR_MS = 1767225600000

_JOB_METHODS = (
    "run",
    "get_executions",
    "delete",
    "save",
    "unschedule",
    "add_tag",
    "delete_tag",
    "get_tags",
    "get_tags_metadata",
)


@pytest.fixture
def job_api(mock_project):
    api = mock.create_autospec(JobApi, instance=True)
    api.get_configuration.return_value = {"type": "pythonJobConfiguration"}
    api.get_job.return_value = None
    mock_project.get_job_api.return_value = api
    return api


def _job(creator=None, creation_time=NEW_YEAR_MS, **fields) -> Job:
    job = Job(
        1,
        "ingest",
        creation_time,
        {"type": "pythonJobConfiguration", "appPath": "Resources/ingest.py"},
        "PYTHON",
        {"username": "robin"} if creator is None else creator,
        **fields,
    )
    for method in _JOB_METHODS:
        setattr(job, method, mock.Mock(name=method))
    job.get_tags.return_value = {}
    job._job_api = mock.Mock(spec=JobApi)
    return job


def _execution(id: int, **fields) -> Execution:
    execution = Execution(id=id, state="FINISHED", final_status="SUCCEEDED", **fields)
    execution.download_logs = mock.Mock(name="download_logs")
    execution.stop = mock.Mock(name="stop")
    return execution


@pytest.fixture
def ingest(job_api):
    job = _job()
    job_api.get_job.return_value = job
    return job


def _invoke(*args, **kwargs):
    """Run `hops job <args>`."""
    return invoke("job", *args, **kwargs)


# region List and info


@pytest.mark.parametrize(
    ("creator", "created", "creator_label", "created_label"),
    [
        ({"username": "robin"}, NEW_YEAR_MS, "robin", "2026-01-01T00:00:00Z"),
        (
            {"email": "r@x.invalid"},
            NEW_YEAR_MS // 1000,
            "r@x.invalid",
            "2026-01-01T00:00:00Z",
        ),
        ({"firstname": "Ro", "lastname": "Bin"}, "2026-01-01", "Ro Bin", "2026-01-01"),
        ({"lastname": ""}, None, "-", "-"),
        ("robin", "", "robin", "-"),
        (User(email="r@x.invalid"), "-", "r@x.invalid", "-"),
        (User(), None, "-", "-"),
    ],
    ids=["username", "email", "full-name", "nameless", "string", "user", "empty-user"],
)
def test_list_labels_the_creator_and_creation_time(
    job_api, creator, created, creator_label, created_label
):
    job_api.get_jobs.return_value = [_job(creator=creator, creation_time=created)]
    result = _invoke("list")
    assert result.exit_code == 0, result.output
    row = next(line for line in result.output.splitlines() if "ingest" in line)
    cells = row.split("  ")
    cells = [c.strip() for c in cells if c.strip()]
    assert cells[-2:] == [creator_label, created_label]


def test_list_shows_a_dash_for_a_missing_creator(job_api):
    job = _job()
    job._creator = None
    job_api.get_jobs.return_value = [job]
    result = _invoke("list")
    assert result.exit_code == 0, result.output
    assert "ingest" in result.output
    assert " - " in result.output


def test_list_reports_a_failure(job_api):
    job_api.get_jobs.side_effect = RuntimeError("down")
    result = _invoke("list")
    assert result.exit_code == 1
    assert "Could not list jobs: down" in result.output


def test_info_shows_the_job(ingest):
    ingest.description = "Ingests.\nEvery night."
    ingest.get_tags.return_value = {"owner": "data"}
    result = _invoke("info", "ingest")
    assert result.exit_code == 0, result.output
    assert "Ingests." in result.output
    assert "Every night." not in result.output
    assert "2026-01-01T00:00:00Z" in result.output
    assert "owner" in result.output
    assert "Schedule" in result.output


def test_info_shows_the_schedule_and_the_next_run(job_api):
    _scheduled(job_api)
    result = _invoke("info", "ingest")
    assert result.exit_code == 0, result.output
    assert "0 0 0 * * ?, next run 2026-01-02 00:00:00 UTC" in result.output
    info = json.loads(_invoke("info", "ingest", "--json").stdout)
    assert info["schedule"]["cronExpression"] == "0 0 0 * * ?"


@pytest.mark.parametrize(
    ("creator", "expected"),
    [
        ({"username": "robin"}, {"username": "robin"}),
        (
            User(username="robin", email="r@x.invalid"),
            {"username": "robin", "email": "r@x.invalid"},
        ),
        (User(), "-"),
    ],
    ids=["dict", "user", "empty-user"],
)
def test_info_as_json(job_api, creator, expected):
    job_api.get_job.return_value = _job(creator=creator)
    result = _invoke("info", "ingest", "--json")
    assert result.exit_code == 0, result.output
    info = json.loads(result.stdout)
    assert info["creator"] == expected
    assert info["config"]["appPath"] == "Resources/ingest.py"
    assert info["tags"] == {}


@pytest.mark.parametrize(
    "args",
    [
        ["info", "ghost"],
        ["history", "ghost"],
        ["unschedule", "ghost"],
        ["delete", "ghost", "--yes"],
        ["tags", "ghost"],
        ["schedule-info", "ghost"],
        ["run", "ghost"],
    ],
    ids=lambda args: args[0],
)
@pytest.mark.parametrize(
    ("found", "message"),
    [
        (None, "Job 'ghost' not found."),
        (RuntimeError("down"), "Job 'ghost' not found: down"),
    ],
    ids=["missing", "failing"],
)
def test_a_missing_or_unreadable_job_is_not_found(job_api, args, found, message):
    set_outcome(job_api.get_job, found)
    result = _invoke(*args)
    assert result.exit_code == 1
    assert message in result.output


# endregion

# region Create and deploy


def test_create_reports_a_config_that_cannot_be_loaded(job_api):
    job_api.get_configuration.side_effect = RuntimeError("unknown type")
    result = _invoke("create", "ingest", "--type", "python", "--app-path", "a.py")
    assert result.exit_code == 1
    assert "Could not load default config: unknown type" in result.output


def test_create_refuses_a_spark_application_of_another_kind(job_api):
    result = _invoke("create", "ingest", "--type", "pyspark", "--app-path", "a.txt")
    assert result.exit_code == 2
    assert (
        "A PYSPARK application is a .py or .ipynb file, and a SPARK one a .jar file."
    ) in result.output
    job_api.create_job.assert_not_called()


@pytest.mark.parametrize("command", ["create", "deploy"])
def test_docker_is_not_a_job_type(job_api, command):
    args = ["--app-path", "a.py"] if command == "create" else ["Resources/a.py"]
    result = _invoke(command, "ingest", *args, "--type", "docker")
    assert result.exit_code == 2
    # Click before 8.2 lists the choices in capitals
    assert "'docker' is not one of 'python', 'pyspark', 'spark'" in (
        result.output.casefold()
    )
    job_api.get_configuration.assert_not_called()


def test_create_passes_the_description(job_api):
    result = _invoke(
        "create",
        "ingest",
        "--type",
        "python",
        "--app-path",
        "a.py",
        "--description",
        "Ingests.",
    )
    assert result.exit_code == 0, result.output
    assert job_api.create_job.call_args.kwargs["config"]["description"] == "Ingests."


def test_create_reports_a_failure(job_api):
    job_api.create_job.side_effect = RuntimeError("name taken")
    result = _invoke("create", "ingest", "--type", "python", "--app-path", "a.py")
    assert result.exit_code == 1
    assert "Could not create job: name taken" in result.output


def test_deploy_reports_a_failing_upload(mock_project, job_api, tmp_path):
    script = tmp_path / "ingest.py"
    script.write_text("")
    mock_project.get_dataset_api.return_value.upload.side_effect = RuntimeError("quota")
    result = _invoke("deploy", "ingest", str(script))
    assert result.exit_code == 1
    assert "Could not upload script: quota" in result.output
    job_api.create_job.assert_not_called()


def test_deploy_reports_a_failing_create(job_api):
    job_api.create_job.side_effect = RuntimeError("bad config")
    result = _invoke("deploy", "ingest", "Resources/ingest.py")
    assert result.exit_code == 1
    assert "Could not deploy job: bad config" in result.output


def test_deploy_describes_the_job_and_gives_it_a_model_of_the_llm_gateway(job_api):
    job_api.create_job.return_value = _job()

    result = _invoke(
        "deploy",
        "ingest",
        "Resources/ingest.py",
        "--description",
        "churn: nightly ingest",
        "--llm",
        "EXTERNAL:openai/gpt-5.4",
    )

    assert result.exit_code == 0, result.output
    config = job_api.create_job.call_args.kwargs["config"]
    assert config["description"] == "churn: nightly ingest"
    assert config["llm"] == {"source": "EXTERNAL", "id": "openai/gpt-5.4"}


@pytest.mark.parametrize("llm", [(), ("--llm", "default")])
def test_deploy_without_a_pick_follows_the_project_default(job_api, llm):
    job_api.create_job.return_value = _job()

    result = _invoke("deploy", "ingest", "Resources/ingest.py", *llm)

    assert result.exit_code == 0, result.output
    config = job_api.create_job.call_args.kwargs["config"]
    assert "llm" not in config and "description" not in config


_PYTHON_DEFAULTS = {
    "type": "pythonJobConfiguration",
    "resourceConfig": {"cores": 1.0, "memory": 2048, "gpus": 0, "shmSize": 128},
}


def _python_defaults(job_api) -> None:
    """Each read of the type's defaults is its own dict, as each request's answer is."""
    job_api.get_configuration.side_effect = lambda _type: {
        **_PYTHON_DEFAULTS,
        "resourceConfig": dict(_PYTHON_DEFAULTS["resourceConfig"]),
    }


def _deployed(**config) -> Job:
    """The job as it exists: the type's defaults with `config` over them."""
    job = _job()
    job.config = {**_PYTHON_DEFAULTS, **config}
    return job


def test_deploy_sizes_a_new_job_with_the_resources_named(job_api):
    _python_defaults(job_api)
    job_api.create_job.return_value = _job()

    result = _invoke(
        "deploy", "ingest", "Resources/ingest.py", "--cores", "4", "--memory", "8192"
    )

    assert result.exit_code == 0, result.output
    assert job_api.create_job.call_args.kwargs["config"]["resourceConfig"] == {
        "cores": 4.0,
        "memory": 8192,
        "gpus": 0,
        "shmSize": 128,
    }


def test_deploying_a_job_again_keeps_what_the_caller_does_not_name(job_api):
    """A redeploy with a fixed script runs on the resources, description and model the job had."""
    _python_defaults(job_api)
    job_api.get_job.return_value = _deployed(
        resourceConfig={"cores": 2.0, "memory": 6144, "gpus": 0, "shmSize": 128},
        description="rag: index the papers",
        llm={"source": "EXTERNAL", "id": "openai/gpt-5.4"},
    )
    job_api.create_job.return_value = _job()

    kept = _invoke("deploy", "ingest", "Resources/ingest.py")

    assert kept.exit_code == 0, kept.output
    config = job_api.create_job.call_args.kwargs["config"]
    assert config["resourceConfig"]["cores"] == 2.0
    assert config["resourceConfig"]["memory"] == 6144
    assert config["description"] == "rag: index the papers"
    assert config["llm"] == {"source": "EXTERNAL", "id": "openai/gpt-5.4"}

    changed = _invoke(
        "deploy",
        "ingest",
        "Resources/ingest.py",
        "--memory",
        "12288",
        "--description",
        "rag: index",
        "--llm",
        "default",
    )

    assert changed.exit_code == 0, changed.output
    config = job_api.create_job.call_args.kwargs["config"]
    assert config["resourceConfig"] == {
        "cores": 2.0,
        "memory": 12288,
        "gpus": 0,
        "shmSize": 128,
    }
    assert config["description"] == "rag: index"
    assert "llm" not in config


def test_deploying_over_a_job_of_another_type_starts_from_that_types_defaults(job_api):
    _python_defaults(job_api)
    job_api.get_job.return_value = _deployed(
        type="sparkJobConfiguration", description="the Spark one"
    )
    job_api.create_job.return_value = _job()

    result = _invoke("deploy", "ingest", "Resources/ingest.py")

    assert result.exit_code == 0, result.output
    config = job_api.create_job.call_args.kwargs["config"]
    assert config["resourceConfig"]["memory"] == 2048 and "description" not in config


def test_a_spark_job_is_not_sized_by_cores_and_memory(job_api):
    job_api.get_configuration.return_value = {"type": "sparkJobConfiguration"}

    result = _invoke(
        "deploy", "agg", "Resources/agg.py", "--type", "pyspark", "--cores", "4"
    )

    assert result.exit_code == 2
    assert "a Spark job is sized by its spark.* settings" in result.output
    job_api.create_job.assert_not_called()


def test_create_sizes_the_job_and_keeps_an_existing_jobs_resources(job_api):
    _python_defaults(job_api)
    job_api.create_job.return_value = _job()

    sized = _invoke(
        "create", "ingest", "--type", "python", "--app-path", "a.py", "--gpus", "1"
    )

    assert sized.exit_code == 0, sized.output
    assert job_api.create_job.call_args.kwargs["config"]["resourceConfig"]["gpus"] == 1

    job_api.get_job.return_value = _deployed(
        resourceConfig={"cores": 8.0, "memory": 16384, "gpus": 1, "shmSize": 128}
    )
    again = _invoke("create", "ingest", "--type", "python", "--app-path", "b.py")

    assert again.exit_code == 0, again.output
    config = job_api.create_job.call_args.kwargs["config"]
    assert (config["resourceConfig"]["cores"], config["appPath"]) == (8.0, "b.py")


def test_create_keeps_an_existing_jobs_llm_gateway_model(job_api):
    """The backend replaces the stored configuration, so a pick that is not sent again is lost."""
    _python_defaults(job_api)
    job_api.get_job.return_value = _deployed(
        llm={"source": "EXTERNAL", "id": "openai/gpt-5.4"}
    )
    job_api.create_job.return_value = _job()

    result = _invoke(
        "create", "ingest", "--type", "python", "--app-path", "a.py", "--cores", "4"
    )

    assert result.exit_code == 0, result.output
    config = job_api.create_job.call_args.kwargs["config"]
    assert config["resourceConfig"]["cores"] == 4.0
    assert config["llm"] == {"source": "EXTERNAL", "id": "openai/gpt-5.4"}


def test_deploy_schedules_a_cron_shorthand_as_quartz(job_api):
    job = _job()
    job._job_api._schedule_job.return_value = JobSchedule(
        start_date_time=NEW_YEAR_MS, enabled=True, cron_expression="0 0 0 * * ?"
    )
    job_api.create_job.return_value = job
    result = _invoke("deploy", "ingest", "Resources/ingest.py", "--cron", "@Daily")
    assert result.exit_code == 0, result.output
    sent = job._job_api._schedule_job.call_args.args[1]
    assert sent["cronExpression"] == "0 0 0 * * ?"
    assert "Scheduled ingest (0 0 0 * * ?)" in result.output


def test_deploy_reports_a_failing_schedule(job_api):
    job = _job()
    job._job_api._schedule_job.side_effect = RuntimeError("invalid cron")
    job_api.create_job.return_value = job
    result = _invoke("deploy", "ingest", "Resources/ingest.py", "--cron", "0 0")
    assert result.exit_code == 1
    assert "Schedule failed: invalid cron" in result.output


def _deployable(job_api) -> None:
    """Make `deploy` create the job `ingest`, whose run is execution 9."""
    job = _job()
    job.run.return_value = _execution(9)
    job_api.create_job.return_value = job


def test_deploy_reports_the_job_or_its_run(job_api):
    _deployable(job_api)
    deployed = _invoke("deploy", "ingest", "Resources/ingest.py")
    assert deployed.exit_code == 0, deployed.output
    run = _invoke("deploy", "ingest", "Resources/ingest.py", "--run")
    assert run.exit_code == 0, run.output
    assert "Started ingest (execution #9, state=FINISHED)" in run.output


def test_deploy_reports_the_job_or_its_run_as_json(job_api):
    _deployable(job_api)
    deployed = _invoke("deploy", "ingest", "Resources/ingest.py", "--json")
    assert deployed.exit_code == 0, deployed.output
    assert json.loads(deployed.stdout) == {"id": 1, "name": "ingest"}
    run = _invoke("deploy", "ingest", "Resources/ingest.py", "--run", "--json")
    assert run.exit_code == 0, run.output
    assert json.loads(run.stdout)["id"] == 9


# endregion

# region Run, backfill and stop


def test_run_end_time_needs_a_start_time(ingest):
    result = _invoke("run", "ingest", "--end-time", "2026-01-02")
    assert result.exit_code == 2
    assert "--end-time requires --start-time." in result.output
    ingest.run.assert_not_called()


@pytest.mark.parametrize(
    ("given", "instant"),
    [
        ("2026-12-12T11:53:55.137Z", datetime(2026, 12, 12, 11, 53, 55, 137000)),
        ("2026-12-12T11:53:55.137", datetime(2026, 12, 12, 11, 53, 55, 137000)),
        ("2026-12-12T11:53:55+00:00", datetime(2026, 12, 12, 11, 53, 55)),
    ],
    ids=["fraction-z", "fraction", "offset"],
)
def test_run_takes_a_time_with_or_without_fractions_of_a_second(ingest, given, instant):
    ingest.run = mock.Mock(return_value=mock.Mock(id=4))
    result = _invoke("run", "ingest", "--start-time", given)
    assert result.exit_code == 0, result.output
    sent = ingest.run.call_args.kwargs["start_time"]
    assert sent == instant.replace(tzinfo=timezone.utc)


@pytest.mark.parametrize("verb", ["history", "executions", "status"])
def test_the_history_answers_to_the_names_agents_try(executions, verb):
    result = _invoke(verb, "ingest")
    assert result.exit_code == 0, result.output
    assert "DURATION_S" in result.output


def test_run_reports_a_failure(ingest):
    ingest.run.side_effect = RuntimeError("no quota")
    result = _invoke("run", "ingest")
    assert result.exit_code == 1
    assert "Run failed: no quota" in result.output


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-01-02", "2026-01-01"),
        ("2026-01-01T00:00:00", "2026-01-01T00:00:00+00:00"),
    ],
    ids=["before", "same-instant"],
)
def test_backfill_needs_an_end_after_the_start(ingest, start, end):
    result = _invoke("backfill", "ingest", "--start-time", start, "--end-time", end)
    assert result.exit_code == 2
    assert "--end-time must be strictly after --start-time." in result.output
    ingest.run.assert_not_called()


def test_stop_stops_the_latest_execution(ingest):
    older, latest = _execution(3), _execution(8)
    ingest.get_executions.return_value = [older, latest]
    result = _invoke("stop", "ingest")
    assert result.exit_code == 0, result.output
    latest.stop.assert_called_once_with()
    older.stop.assert_not_called()
    assert "Stopped execution 8 of ingest" in result.output


@pytest.mark.parametrize(
    ("executions", "message"),
    [
        (None, "No executions for job 'ingest'."),
        (RuntimeError("down"), "Could not list executions: down"),
    ],
    ids=["none", "failing"],
)
@pytest.mark.parametrize("verb", ["stop", "logs"])
def test_stop_and_logs_need_an_execution(ingest, verb, executions, message):
    set_outcome(ingest.get_executions, executions)
    result = _invoke(verb, "ingest")
    assert result.exit_code == 1
    assert message in result.output


def test_stop_reports_a_failure(ingest):
    execution = _execution(3)
    execution.stop.side_effect = RuntimeError("already done")
    ingest.get_executions.return_value = [execution]
    result = _invoke("stop", "ingest")
    assert result.exit_code == 1
    assert "Stop failed: already done" in result.output


# endregion

# region Logs


@pytest.fixture
def executions(ingest):
    older, latest = _execution(3), _execution(8)
    ingest.get_executions.return_value = [older, latest]
    return older, latest


def test_logs_of_a_chosen_execution(executions, tmp_path):
    older, latest = executions
    older.download_logs.return_value = ("/l/out", "/l/err")
    result = _invoke("logs", "ingest", "--execution", "3", "--dir", str(tmp_path))
    assert result.exit_code == 0, result.output
    older.download_logs.assert_called_once_with(path=str(tmp_path))
    latest.download_logs.assert_not_called()


def test_logs_take_the_execution_as_the_second_argument(executions, tmp_path):
    older, latest = executions
    older.download_logs.return_value = ("/l/out", "/l/err")
    result = _invoke("logs", "ingest", "3", "--dir", str(tmp_path))
    assert result.exit_code == 0, result.output
    older.download_logs.assert_called_once_with(path=str(tmp_path))
    result = _invoke("logs", "ingest", "3", "--execution", "8")
    assert result.exit_code == 2 and "Give the execution once" in result.output


def test_logs_of_an_unknown_execution_are_refused(executions):
    result = _invoke("logs", "ingest", "--execution", "5")
    assert result.exit_code == 1
    assert "Execution #5 not found." in result.output


def test_logs_to_stdout_keep_the_tail_and_mark_a_missing_stream(executions, tmp_path):
    _, latest = executions
    out = tmp_path / "stdout.log"
    out.write_text("one\ntwo\nthree\n")
    latest.download_logs.return_value = (str(out), str(tmp_path / "missing.log"))
    result = _invoke("logs", "ingest", "--stdout", "--tail", "2")
    assert result.exit_code == 0, result.output
    assert result.stdout == "two\nthree\n\n(empty)\n"


@pytest.fixture
def running(ingest):
    """The job's latest execution, still running: no log files yet."""
    execution = _execution(9)
    execution._state, execution._final_status = "RUNNING", "UNDEFINED"
    execution.download_logs.return_value = (None, None)
    execution.get_pod_logs = mock.Mock(name="get_pod_logs")
    ingest.get_executions.return_value = [_execution(3), execution]
    return execution


def _pod_log(status, log="", message=None):
    return ExecutionPodLog(
        status=status, available=status == "AVAILABLE", log=log, message=message
    )


def test_logs_to_stdout_of_a_running_execution_read_its_pod(running):
    # The log files are written when the execution stops (HWORKS-4198).
    running.get_pod_logs.return_value = _pod_log("AVAILABLE", log="step 1\n")
    result = _invoke("logs", "ingest", "--stdout", "--tail", "50", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"stdout": "step 1\n", "stderr": ""}
    running.get_pod_logs.assert_called_once_with(lines=50)
    running.download_logs.assert_not_called()


def test_logs_to_stdout_of_an_execution_without_a_pod_yet_are_empty(running):
    running.get_pod_logs.return_value = _pod_log("WAITING_FOR_POD")
    result = _invoke("logs", "ingest", "--stdout", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"stdout": "", "stderr": ""}


def test_logs_to_stdout_report_a_refused_pod_read(running):
    # A permissions failure is not an empty log.
    running.get_pod_logs.side_effect = RuntimeError("HTTP code: 403")
    result = _invoke("logs", "ingest", "--stdout", "--json")
    assert result.exit_code == 1
    assert "Could not read logs: HTTP code: 403" in result.output


@pytest.mark.parametrize("status", ["LOGS_UNAVAILABLE", "MULTIPLE_ACTIVE_PODS"])
def test_logs_to_stdout_report_a_pod_that_cannot_be_read(running, status):
    # The backend answers 200 with the reason; that is not an empty log either.
    running.get_pod_logs.return_value = _pod_log(status, message="Unable to read.")
    result = _invoke("logs", "ingest", "--stdout", "--json")
    assert result.exit_code == 1
    assert "execution #9 from its pod: Unable to read." in result.output


def test_logs_to_stdout_of_an_execution_that_just_ended_are_its_files(
    ingest, running, tmp_path
):
    # The log paths are set when the execution ends: only a fresh read of it has them.
    out = tmp_path / "stdout.log"
    out.write_text("done\n")
    ended = _execution(9)
    ended.download_logs.return_value = (str(out), None)
    ingest.get_executions.side_effect = [[_execution(3), running], [ended]]
    running.get_pod_logs.return_value = _pod_log("LOGS_UNAVAILABLE")
    result = _invoke("logs", "ingest", "--stdout", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"stdout": "done\n", "stderr": ""}
    running.download_logs.assert_not_called()


def test_logs_to_stdout_of_an_unreadable_pod_are_not_an_earlier_containers_files(
    running, tmp_path
):
    # Still running when read again: what an earlier container left is not its log.
    out = tmp_path / "stdout.log"
    out.write_text("from the container before\n")
    running.download_logs.return_value = (str(out), None)
    running.get_pod_logs.return_value = _pod_log("LOGS_UNAVAILABLE", message="No.")
    result = _invoke("logs", "ingest", "--stdout", "--json")
    assert result.exit_code == 1
    assert "execution #9 from its pod: No." in result.output
    running.download_logs.assert_not_called()


@pytest.mark.parametrize("tail", ["0", "1"])
def test_logs_to_stdout_of_a_running_execution_keep_the_tail(running, tail):
    running.get_pod_logs.return_value = _pod_log("AVAILABLE", log="one\ntwo\n")
    result = _invoke("logs", "ingest", "--stdout", "--tail", tail, "--json")
    assert result.exit_code == 0, result.output
    expected = "two\n" if tail == "1" else ""
    assert json.loads(result.stdout) == {"stdout": expected, "stderr": ""}
    # The backend reads a line at least, so a failing read is still reported.
    running.get_pod_logs.assert_called_once_with(lines=1)


def test_logs_to_stdout_with_a_tail_of_zero_print_no_archived_line(
    executions, tmp_path
):
    _, latest = executions
    out = tmp_path / "stdout.log"
    out.write_text("one\ntwo\n")
    latest.download_logs.return_value = (str(out), None)
    result = _invoke("logs", "ingest", "--stdout", "--tail", "0", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"stdout": "", "stderr": ""}


def test_logs_refuse_a_negative_tail(executions):
    # It meant one line of a pod and the whole of a file.
    result = _invoke("logs", "ingest", "--stdout", "--tail", "-1")
    assert result.exit_code == 2
    assert "--tail" in result.output


def test_logs_are_of_the_latest_submission_not_the_highest_id(ingest):
    # Ids are not monotonic across database nodes.
    older = _execution(101, submission_time="2026-12-01T10:00:00.000Z")
    newer = _execution(77, submission_time="2026-12-01T11:00:00.000Z")
    newer._state = "RUNNING"
    newer.get_pod_logs = mock.Mock(return_value=_pod_log("AVAILABLE", log="live\n"))
    ingest.get_executions.return_value = [newer, older]
    result = _invoke("logs", "ingest", "--stdout", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"stdout": "live\n", "stderr": ""}
    older.download_logs.assert_not_called()


def test_logs_to_stdout_of_a_finished_execution_never_read_a_pod(executions, tmp_path):
    # An empty log file is the log; the pod endpoint failing must not matter.
    _, latest = executions
    out = tmp_path / "stdout.log"
    out.write_text("")
    latest.download_logs.return_value = (str(out), None)
    latest.get_pod_logs = mock.Mock(side_effect=RuntimeError("HTTP code: 503"))
    result = _invoke("logs", "ingest", "--stdout", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"stdout": "", "stderr": ""}
    latest.get_pod_logs.assert_not_called()


# endregion

# region Schedules


def test_schedule_in_json_mode_prints_the_stored_schedule(ingest):
    ingest._job_api._schedule_job.side_effect = lambda name, body: (
        JobSchedule.from_response_json(body)
    )
    result = _invoke(
        "schedule", "ingest", "@hourly", "--max-catchup-runs", "3", "--json"
    )
    assert result.exit_code == 0, result.output
    stored = json.loads(result.stdout)
    assert stored["cronExpression"] == "0 0 * * * ?"
    assert stored["maxCatchupRuns"] == 3


@pytest.mark.parametrize(
    ("next_ms", "shown"),
    [
        (
            NEW_YEAR_MS + 3600 * 1000,
            "Next run: 2026-01-01 01:00:00 UTC, catching up on missed runs",
        ),
        (4102444800000, "Next run: 2100-01-01 00:00:00 UTC\n"),
    ],
    ids=["catching-up", "future"],
)
def test_schedule_says_when_the_job_runs_next(ingest, next_ms, shown):
    ingest._job_api._schedule_job.side_effect = lambda name, body: (
        JobSchedule.from_response_json({**body, "nextExecutionDateTime": next_ms})
    )
    result = _invoke(
        "schedule", "ingest", "@hourly", "--start-time", "2026-01-01T00:00:00"
    )
    assert result.exit_code == 0, result.output
    assert shown in result.output


def test_schedule_reports_a_failure(ingest):
    ingest._job_api._schedule_job.side_effect = RuntimeError("invalid cron")
    result = _invoke("schedule", "ingest", "nonsense")
    assert result.exit_code == 1
    assert "Schedule failed: invalid cron" in result.output


def _scheduled(job_api) -> Job:
    job = _job(
        job_schedule={
            "startDateTime": NEW_YEAR_MS,
            "enabled": True,
            "cronExpression": "0 0 0 * * ?",
            "nextExecutionDateTime": NEW_YEAR_MS + 24 * 3600 * 1000,
        }
    )
    job_api.get_job.return_value = job
    return job


def test_schedule_info_without_a_schedule(ingest):
    result = _invoke("schedule-info", "ingest")
    assert result.exit_code == 0, result.output
    assert "No schedule attached to ingest." in result.output


def test_schedule_info_json_without_a_schedule_is_null(ingest):
    result = CliRunner().invoke(cli, ["--json", "job", "schedule-info", "ingest"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) is None


def test_schedule_info_shows_the_schedule(job_api):
    _scheduled(job_api)
    result = _invoke("schedule-info", "ingest")
    assert result.exit_code == 0, result.output
    assert "0 0 0 * * ?" in result.output
    assert "True" in result.output
    assert "2026-01-02 00:00:00 UTC" in result.output


def test_schedule_info_shows_the_schedule_as_json(job_api):
    _scheduled(job_api)
    result = _invoke("schedule-info", "ingest", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["cronExpression"] == "0 0 0 * * ?"


def test_unschedule_reports_a_failure(ingest):
    ingest.unschedule.side_effect = RuntimeError("not scheduled")
    result = _invoke("unschedule", "ingest")
    assert result.exit_code == 1
    assert "Unschedule failed: not scheduled" in result.output


# endregion

# region Delete, tags and description


@pytest.mark.parametrize(
    ("answer", "exit_code", "deleted"), [("y\n", 0, True), ("n\n", 1, False)]
)
def test_delete_asks_for_confirmation(ingest, answer, exit_code, deleted):
    result = _invoke("delete", "ingest", input=answer)
    assert result.exit_code == exit_code
    assert "Delete job 'ingest'?" in result.output
    assert ingest.delete.called is deleted


def test_delete_in_json_mode_does_not_ask(ingest):
    result = _invoke("delete", "ingest", "--json")
    assert result.exit_code == 0, result.output
    ingest.delete.assert_called_once_with()


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["delete", "ingest", "--yes"], "delete", "Delete failed: boom"),
        (["tags", "ingest"], "get_tags_metadata", "Could not read tags: boom"),
        (
            ["add-tag", "ingest", "owner", "--value", "data"],
            "add_tag",
            "Could not add tag: boom",
        ),
        (["remove-tag", "ingest", "owner"], "delete_tag", "Could not remove tag: boom"),
        (
            ["describe", "ingest", "--description", "New."],
            "save",
            "Could not update description: boom",
        ),
    ],
)
def test_a_failing_job_call_is_reported(ingest, args, method, message):
    getattr(ingest, method).side_effect = RuntimeError("boom")
    result = _invoke(*args)
    assert result.exit_code == 1
    assert message in result.output


def test_tags_are_listed(ingest):
    ingest.get_tags_metadata.return_value = {
        "owner": mock.Mock(value="data", created_on=None)
    }
    result = _invoke("tags", "ingest", "--json")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["owner"]["value"] == "data"


@pytest.mark.parametrize(
    ("value", "parsed"), [('{"team": "data"}', {"team": "data"}), ("data", "data")]
)
def test_add_tag_parses_a_json_value(ingest, value, parsed):
    result = _invoke("add-tag", "ingest", "owner", "--value", value)
    assert result.exit_code == 0, result.output
    ingest.add_tag.assert_called_once_with(name="owner", value=parsed)


def test_remove_tag(ingest):
    result = _invoke("remove-tag", "ingest", "owner")
    assert result.exit_code == 0, result.output
    ingest.delete_tag.assert_called_once_with("owner")
    assert "Removed tag 'owner' from ingest" in result.output


def test_describe_saves_the_new_description(ingest):
    result = _invoke("describe", "ingest", "--description", "Nightly ingest.")
    assert result.exit_code == 0, result.output
    assert ingest.description == "Nightly ingest."
    assert ingest.config["description"] == "Nightly ingest."
    ingest.save.assert_called_once_with()


def test_describe_takes_the_description_after_the_name(ingest):
    result = _invoke("describe", "ingest", "Nightly ingest.")

    assert result.exit_code == 0, result.output
    assert ingest.description == "Nightly ingest."
    ingest.save.assert_called_once_with()


@pytest.mark.parametrize("given", [(), ("One.", "--description", "Another.")])
def test_describe_wants_the_description_once(ingest, given):
    result = _invoke("describe", "ingest", *given)

    assert result.exit_code == 2
    assert "Give the description once" in result.output
    ingest.save.assert_not_called()


# endregion
