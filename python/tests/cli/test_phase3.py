"""CliRunner tests for Phase 3: REST escape-hatch + chart/dashboard/superset.

Every command is driven through the shared ``mock_project`` fixture. We also
stub out ``hopsworks_common.client._get_instance`` where commands reach through
it for raw REST calls (connector create/delete).
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from unittest import mock

import pytest
from click.testing import CliRunner
from hopsworks.cli.main import cli


# --- deployment ------------------------------------------------------------


def test_deployment_start_calls_sdk(mock_project):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "start", "fraud"])
    assert result.exit_code == 0, result.output
    deployment.start.assert_called_with(await_running=600)


def test_deployment_stop_calls_sdk(mock_project):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "stop", "fraud", "--wait", "30"])
    assert result.exit_code == 0, result.output
    deployment.stop.assert_called_with(await_stopped=30)


def test_deployment_predict_parses_json_data(mock_project):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    deployment.predict.return_value = {"predictions": [0.9]}
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(
        cli, ["deployment", "predict", "fraud", "--data", '{"instances": [[1,2]]}']
    )
    assert result.exit_code == 0, result.output
    deployment.predict.assert_called_with(data={"instances": [[1, 2]]}, validate=True)


def test_deployment_logs_defaults_to_kubernetes_source(mock_project):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    deployment.read_logs.return_value = "line1\nline2"
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "logs", "fraud", "--tail", "5"])
    assert result.exit_code == 0, result.output
    deployment.read_logs.assert_called_with(
        component="predictor", tail=5, source="kubernetes", since=None, until=None
    )
    assert "line1" in result.output


def test_deployment_logs_download_calls_download_logs(mock_project):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    deployment.download_logs.return_value = ["/tmp/a.log"]
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "logs", "fraud", "--download"])
    assert result.exit_code == 0, result.output
    deployment.download_logs.assert_called_once_with(path=None)
    deployment.read_logs.assert_not_called()
    assert "/tmp/a.log" in result.output


def test_deployment_logs_download_goes_to_the_given_dir(mock_project, tmp_path):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    deployment.download_logs.return_value = []
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    logs = tmp_path / "Logs" / "factory" / "churn"
    result = CliRunner().invoke(
        cli, ["deployment", "logs", "fraud", "--download", "--dir", str(logs)]
    )
    assert result.exit_code == 0, result.output
    deployment.download_logs.assert_called_once_with(path=str(logs))
    assert logs.is_dir()


def test_deployment_logs_download_conflicts_with_follow_and_source(mock_project):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    for extra in (["--follow"], ["--source", "kubernetes"]):
        result = CliRunner().invoke(
            cli, ["deployment", "logs", "fraud", "--download", *extra]
        )
        assert result.exit_code != 0
        assert "--download cannot be combined" in result.output
    deployment.download_logs.assert_not_called()


def test_deployment_delete(mock_project):
    ms = mock.MagicMock()
    deployment = mock.MagicMock()
    ms.get_deployment.return_value = deployment
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["deployment", "delete", "fraud", "--yes"])
    assert result.exit_code == 0, result.output
    deployment.delete.assert_called_with(force=False)


def test_deployment_create_via_model_deploy(mock_project):
    mr = mock.MagicMock()
    model = mock.MagicMock()
    model.version = 1
    created = mock.MagicMock()
    created.name = "fraud"
    model.deploy.return_value = created
    mr.get_models.return_value = [model]
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(
        cli, ["deployment", "create", "fraud", "--name", "fraud"]
    )
    assert result.exit_code == 0, result.output
    model.deploy.assert_called_once()


def test_deployment_create_sets_the_cores_and_memory_it_is_given(mock_project):
    mr = mock.MagicMock()
    model = mock.MagicMock()
    model.version = 1
    model.deploy.return_value = mock.MagicMock()
    mr.get_models.return_value = [model]
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(cli, ["deployment", "create", "fraud", "--cores", "2"])
    assert result.exit_code == 0, result.output
    resources = model.deploy.call_args.kwargs["resources"]
    assert (resources.limits.cores, resources.limits.memory) == (2, 1024)
    assert (resources.requests.cores, resources.requests.memory) == (1, 1024)
    assert resources.num_instances == 1

    model.deploy.reset_mock()
    result = CliRunner().invoke(cli, ["deployment", "create", "fraud"])
    assert result.exit_code == 0, result.output
    assert model.deploy.call_args.kwargs["resources"] is None


def test_deployment_create_requests_the_gpus_it_is_given(mock_project):
    mr = mock.MagicMock()
    model = mock.MagicMock()
    model.version = 1
    model.deploy.return_value = mock.MagicMock()
    mr.get_models.return_value = [model]
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(
        cli,
        [
            "deployment",
            "create",
            "llm",
            "--gpus",
            "2",
            "--loading-strategy",
            "runai_streamer",
        ],
    )
    assert result.exit_code == 0, result.output
    kwargs = model.deploy.call_args.kwargs
    resources = kwargs["resources"]
    assert (resources.limits.gpus, resources.requests.gpus) == (2, 2)
    assert (resources.limits.cores, resources.limits.memory) == (1, 1024)
    assert kwargs["loading_strategy"] == "RUNAI_STREAMER"

    result = CliRunner().invoke(cli, ["deployment", "create", "llm", "--gpus", "-1"])
    assert result.exit_code != 0


def test_deployment_create_forwards_the_loading_strategy(mock_project):
    mr = mock.MagicMock()
    model = mock.MagicMock()
    model.version = 1
    model.deploy.return_value = mock.MagicMock()
    mr.get_models.return_value = [model]
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(
        cli, ["deployment", "create", "fraud", "--loading-strategy", "download"]
    )
    assert result.exit_code == 0, result.output
    assert model.deploy.call_args.kwargs["loading_strategy"] == "DOWNLOAD"

    model.deploy.reset_mock()
    result = CliRunner().invoke(cli, ["deployment", "create", "fraud"])
    assert result.exit_code == 0, result.output
    assert model.deploy.call_args.kwargs["loading_strategy"] is None


def test_deployment_create_deploys_the_latest_version_whatever_the_order(mock_project):
    # The registry lists versions newest first, so the last one is version 1.
    versions = []
    for number in (3, 1, 2):
        model = mock.MagicMock()
        model.version = number
        model.deploy.return_value = mock.MagicMock()
        versions.append(model)
    mr = mock.MagicMock()
    mr.get_models.return_value = versions
    mock_project.get_model_registry.return_value = mr
    result = CliRunner().invoke(
        cli, ["deployment", "create", "fraud", "--name", "fraud"]
    )
    assert result.exit_code == 0, result.output
    versions[0].deploy.assert_called_once()
    versions[1].deploy.assert_not_called()
    versions[2].deploy.assert_not_called()


# --- job -------------------------------------------------------------------


def test_job_run_with_wait(mock_project):
    api = mock.MagicMock()
    job = mock.MagicMock()
    execution = mock.MagicMock()
    execution.id, execution.state = 5, "RUNNING"
    job.run.return_value = execution
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "run", "etl", "--wait"])
    assert result.exit_code == 0, result.output
    job.run.assert_called_with(
        args=None,
        await_termination=True,
        start_time=None,
        end_time=None,
        resources=None,
    )


def test_job_run_passes_the_resources_of_the_execution(mock_project):
    api = mock.MagicMock()
    job = mock.MagicMock()
    job.run.return_value = mock.MagicMock(id=6, state="INITIALIZING")
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(
        cli,
        ["job", "run", "etl", "--resources", '{"resourceConfig": {"memory": 16384}}'],
    )
    assert result.exit_code == 0, result.output
    assert job.run.call_args.kwargs["resources"] == {
        "resourceConfig": {"memory": 16384}
    }


@pytest.mark.parametrize("value", ["{not json", "[1, 2]"])
def test_job_run_rejects_resources_that_are_not_a_json_object(mock_project, value):
    api = mock.MagicMock()
    job = mock.MagicMock()
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "run", "etl", "--resources", value])
    assert result.exit_code != 0
    assert "--resources" in result.output
    job.run.assert_not_called()


def test_job_backfill_reads_a_timestamp_without_offset_as_utc(mock_project):
    api = mock.MagicMock()
    job = mock.MagicMock()
    job.run.return_value = mock.MagicMock(id=7, state="INITIALIZING")
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(
        cli,
        [
            "job",
            "backfill",
            "etl",
            "--start-time",
            "2026-03-26",
            "--end-time",
            "2026-10-24T09:08:33+0000",
            "--no-wait",
        ],
    )
    assert result.exit_code == 0, result.output
    kwargs = job.run.call_args.kwargs
    assert kwargs["start_time"] == datetime(2026, 3, 26, tzinfo=timezone.utc)
    assert kwargs["end_time"] == datetime(2026, 10, 24, 9, 8, 33, tzinfo=timezone.utc)


def test_job_schedule(mock_project):
    api = mock.MagicMock()
    job = mock.MagicMock()
    job.schedule.return_value = mock.MagicMock(next_execution_date_time=None)
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "schedule", "etl", "0 0 * * * ?"])
    assert result.exit_code == 0, result.output
    # Use call_args + kwargs check rather than a full assert_called_with so the
    # test isn't tied to every backfill/catchup option the schedule API grows.
    kwargs = job.schedule.call_args.kwargs
    assert kwargs["cron_expression"] == "0 0 * * * ?"
    assert kwargs["start_time"] is None
    assert kwargs["end_time"] is None


def test_job_unschedule(mock_project):
    api = mock.MagicMock()
    job = mock.MagicMock()
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "unschedule", "etl"])
    assert result.exit_code == 0, result.output
    job.unschedule.assert_called_once()


def test_job_history(mock_project):
    api = mock.MagicMock()
    job = mock.MagicMock()
    e1 = mock.MagicMock()
    e1.id, e1.state, e1.final_status = 1, "FINISHED", "SUCCEEDED"
    e1.submission_time = "2026-04-01"
    e1.duration = 41_400
    e2 = mock.MagicMock()
    e2.id, e2.state, e2.final_status = 2, "RUNNING", "-"
    e2.submission_time = "2026-04-02"
    e2.duration = None
    job.get_executions.return_value = [e1, e2]
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "history", "etl"])
    assert result.exit_code == 0, result.output
    # Most recent first
    lines = [ln for ln in result.output.splitlines() if ln.startswith(("1", "2"))]
    assert lines and lines[0].startswith("2")
    # The finished run's duration in seconds; a running one has none yet.
    assert lines[1].split()[-1] == "41"
    assert lines[0].split()[-1] == "-"


def test_job_logs(mock_project):
    api = mock.MagicMock()
    job = mock.MagicMock()
    execution = mock.MagicMock()
    execution.download_logs.return_value = ("/tmp/out.log", "/tmp/err.log")
    job.get_executions.return_value = [execution]
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "logs", "etl"])
    assert result.exit_code == 0, result.output
    execution.download_logs.assert_called_once()


def test_job_logs_stdout(mock_project):
    import os
    import tempfile

    tmp = tempfile.mkdtemp()
    out = os.path.join(tmp, "out.log")
    err = os.path.join(tmp, "err.log")
    with open(out, "w") as fd:
        fd.write("metrics: {'r2': 0.5}\n")
    with open(err, "w") as fd:
        fd.write("warn: something\n")
    api = mock.MagicMock()
    job = mock.MagicMock()
    execution = mock.MagicMock(state="FINISHED")
    execution.download_logs.return_value = (out, err)
    job.get_executions.return_value = [execution]
    api.get_job.return_value = job
    mock_project.get_job_api.return_value = api
    result = CliRunner().invoke(cli, ["job", "logs", "etl", "--stdout"])
    assert result.exit_code == 0, result.output
    # content streamed to the terminal, not just a path printed
    assert "metrics:" in result.output
    assert "warn: something" in result.output


# --- files (formerly `dataset`) -------------------------------------------


def test_files_mkdir(mock_project):
    api = mock.MagicMock()
    api.mkdir.return_value = "/Projects/demo/newdir"
    mock_project.get_dataset_api.return_value = api
    result = CliRunner().invoke(cli, ["files", "mkdir", "/Projects/demo/newdir"])
    assert result.exit_code == 0, result.output
    api.mkdir.assert_called_with("/Projects/demo/newdir")


def test_files_upload_strips_matching_basename(mock_project, tmp_path):
    # When the destination basename equals the source filename, `files upload`
    # strips it: the SDK's upload() takes a *parent* path and re-appends the
    # local basename, so passing the full path through would double it
    # (e.g. .../key.json/key.json).
    api = mock.MagicMock()
    api.upload.return_value = "Resources/key.json"
    mock_project.get_dataset_api.return_value = api
    src = tmp_path / "key.json"
    src.write_text("{}")
    result = CliRunner().invoke(
        cli, ["files", "upload", str(src), "Resources/key.json"]
    )
    assert result.exit_code == 0, result.output
    api.upload.assert_called_with(
        local_path=str(src),
        upload_path="Resources",
        overwrite=False,
        file_name="key.json",
    )


def _missing(path):
    from hopsworks_common.client.exceptions import RestAPIError

    response = mock.MagicMock(status_code=404)
    response.json.return_value = {"errorCode": 110018, "usrMsg": "not found"}
    raise RestAPIError("url", response)


def test_files_upload_to_directory(mock_project, tmp_path):
    api = mock.MagicMock()
    api._get.side_effect = _missing
    api.upload.return_value = "Resources/folder/key.json"
    mock_project.get_dataset_api.return_value = api
    src = tmp_path / "key.json"
    src.write_text("{}")
    result = CliRunner().invoke(cli, ["files", "upload", str(src), "Resources/folder"])
    assert result.exit_code == 0, result.output
    api.upload.assert_called_with(
        local_path=str(src),
        upload_path="Resources/folder",
        overwrite=False,
        file_name=None,
    )


def test_files_upload_to_a_new_file_name_writes_that_file(mock_project, tmp_path):
    # `a.json` to `Resources/new/b.json` made b.json a directory holding a.json.
    api = mock.MagicMock()
    api._get.side_effect = _missing
    api.upload.return_value = "Resources/new/b.json"
    mock_project.get_dataset_api.return_value = api
    src = tmp_path / "a.json"
    src.write_text("{}")
    result = CliRunner().invoke(
        cli, ["files", "upload", str(src), "Resources/new/b.json"]
    )
    assert result.exit_code == 0, result.output
    api.upload.assert_called_with(
        local_path=str(src),
        upload_path="Resources/new",
        overwrite=False,
        file_name="b.json",
    )


def test_files_upload_onto_an_existing_file_takes_its_name(mock_project, tmp_path):
    api = mock.MagicMock()
    api._get.return_value = {"attributes": {"dir": False, "size": 2}}
    mock_project.get_dataset_api.return_value = api
    src = tmp_path / "a.json"
    src.write_text("{}")
    result = CliRunner().invoke(
        cli, ["files", "upload", str(src), "Resources/b", "--overwrite"]
    )
    assert result.exit_code == 0, result.output
    assert api.upload.call_args.kwargs["upload_path"] == "Resources"
    assert api.upload.call_args.kwargs["file_name"] == "b"


def test_files_upload_into_an_existing_directory_with_a_dot(mock_project, tmp_path):
    api = mock.MagicMock()
    api._get.return_value = {"attributes": {"dir": True}}
    mock_project.get_dataset_api.return_value = api
    src = tmp_path / "a.json"
    src.write_text("{}")
    result = CliRunner().invoke(cli, ["files", "upload", str(src), "Resources/v1.2"])
    assert result.exit_code == 0, result.output
    assert api.upload.call_args.kwargs["upload_path"] == "Resources/v1.2"
    assert api.upload.call_args.kwargs["file_name"] is None


def test_files_upload_with_a_trailing_slash_goes_into_the_folder(
    mock_project, tmp_path
):
    api = mock.MagicMock()
    api._get.side_effect = _missing
    mock_project.get_dataset_api.return_value = api
    src = tmp_path / "a.json"
    src.write_text("{}")
    result = CliRunner().invoke(cli, ["files", "upload", str(src), "Resources/b.json/"])
    assert result.exit_code == 0, result.output
    assert api.upload.call_args.kwargs["upload_path"] == "Resources/b.json"
    assert api.upload.call_args.kwargs["file_name"] is None
    api._get.assert_not_called()


def test_files_remove(mock_project):
    api = mock.MagicMock()
    mock_project.get_dataset_api.return_value = api
    result = CliRunner().invoke(
        cli, ["files", "remove", "/Projects/demo/stale", "--yes"]
    )
    assert result.exit_code == 0, result.output
    api.remove.assert_called_with("/Projects/demo/stale")


# --- datasource (formerly `connector`) writes -----------------------------


def test_datasource_create_jdbc_posts_body(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.id = 67
    fake_client = mock.MagicMock()
    fake_client._project_id = 119
    with mock.patch("hopsworks_common.client._get_instance", return_value=fake_client):
        result = CliRunner().invoke(
            cli,
            [
                "datasource",
                "create",
                "jdbc",
                "mydb",
                "--url",
                "jdbc:postgresql://host/db",
                "--user",
                "u",
                "--password",
                "p",
            ],
        )
    assert result.exit_code == 0, result.output
    call = fake_client._send_request.call_args
    assert call.args[0] == "POST"
    body = json.loads(call.kwargs["data"])
    # The Jackson polymorphic discriminator: without it the backend 500s with a
    # class-cast error (it cannot tell which connector subtype to build).
    assert body["type"] == "featurestoreJdbcConnectorDTO"
    assert body["storageConnectorType"] == "JDBC"
    assert body["connectionString"] == "jdbc:postgresql://host/db"
    assert {"name": "user", "value": "u"} in body["arguments"]


def _create_connector_body(args: list[str]) -> dict:
    """Invoke a ``datasource create`` command and return the POSTed JSON body."""
    fake_client = mock.MagicMock()
    fake_client._project_id = 119
    with mock.patch("hopsworks_common.client._get_instance", return_value=fake_client):
        result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    return json.loads(fake_client._send_request.call_args.kwargs["data"])


def test_datasource_create_carries_type_discriminator(mock_project):
    mock_project.get_feature_store.return_value.id = 67
    s3 = _create_connector_body(["datasource", "create", "s3", "lake", "--bucket", "b"])
    assert s3["type"] == "featurestoreS3ConnectorDTO"
    sf = _create_connector_body(
        [
            "datasource",
            "create",
            "snowflake",
            "wh",
            "--url",
            "https://x",
            "--user",
            "u",
            "--password",
            "p",
            "--database",
            "d",
            "--schema",
            "s",
            "--warehouse",
            "w",
        ]
    )
    assert sf["type"] == "featurestoreSnowflakeConnectorDTO"
    bq = _create_connector_body(
        [
            "datasource",
            "create",
            "bigquery",
            "bq",
            "--parent-project",
            "bill",
            "--project-id",
            "proj",
            "--key-path",
            "/Projects/p/k.json",
        ]
    )
    assert bq["type"] == "featurestoreBigqueryConnectorDTO"
    assert bq["parentProject"] == "bill"


def test_datasource_delete_calls_rest(mock_project):
    fs = mock_project.get_feature_store.return_value
    fs.id = 67
    fake_client = mock.MagicMock()
    fake_client._project_id = 119
    with mock.patch("hopsworks_common.client._get_instance", return_value=fake_client):
        result = CliRunner().invoke(cli, ["datasource", "delete", "mydb", "--yes"])
    assert result.exit_code == 0, result.output
    call = fake_client._send_request.call_args
    assert call.args[0] == "DELETE"
    assert call.args[1][-2:] == ["storageconnectors", "mydb"]


@pytest.mark.parametrize("backend_version", ["5.3.0", None])
def test_datasource_delete_keeps_data(mock_project, backend_version):
    fs = mock_project.get_feature_store.return_value
    fs.id = 67
    fake_client = mock.MagicMock()
    fake_client._project_id = 119
    with (
        mock.patch("hopsworks_common.client._get_instance", return_value=fake_client),
        mock.patch(
            "hopsworks_common.client._get_connection",
            return_value=mock.MagicMock(backend_version=backend_version),
        ),
    ):
        result = CliRunner().invoke(
            cli, ["datasource", "delete", "mydb", "--yes", "--keep-data"]
        )
    assert result.exit_code == 0, result.output
    call = fake_client._send_request.call_args
    assert call.args[1][-3:] == ["storageconnectors", "mydb", "keepdata"]
    assert call.kwargs["query_params"] is None


@pytest.mark.parametrize("backend_version", ["5.2.4", "v5.2.4"])
def test_datasource_delete_keeping_data_refuses_an_older_backend(
    mock_project, backend_version
):
    fs = mock_project.get_feature_store.return_value
    fs.id = 67
    fake_client = mock.MagicMock()
    fake_client._project_id = 119
    with (
        mock.patch("hopsworks_common.client._get_instance", return_value=fake_client),
        mock.patch(
            "hopsworks_common.client._get_connection",
            return_value=mock.MagicMock(backend_version=backend_version),
        ),
    ):
        result = CliRunner().invoke(
            cli, ["datasource", "delete", "mydb", "--yes", "--keep-data"]
        )
    assert result.exit_code != 0
    assert backend_version in result.output
    fake_client._send_request.assert_not_called()


def test_datasource_databases_delegates_to_sdk(mock_project):
    fs = mock_project.get_feature_store.return_value
    ds = mock.MagicMock()
    ds.get_databases.return_value = ["db1", "db2"]
    fs.get_data_source.return_value = ds
    result = CliRunner().invoke(cli, ["datasource", "databases", "mydb"])
    assert result.exit_code == 0, result.output
    assert "db1" in result.output


# `chart` and `dashboard` top-level commands were removed — Superset is now
# the single home for that workflow (see test_superset_dashboard_* below).


# --- superset --------------------------------------------------------------


def test_superset_dashboard_list(mock_project):
    api = mock.MagicMock()
    api.list_dashboards.return_value = {
        "result": [
            {"id": 1, "dashboard_title": "Ops", "published": True, "slug": "ops"}
        ],
        "count": 1,
    }
    mock_project.get_superset_api.return_value = api
    result = CliRunner().invoke(cli, ["superset", "dashboard", "list"])
    assert result.exit_code == 0, result.output
    assert "Ops" in result.output


def test_superset_outside_the_cluster_fails_with_a_reason(mock_project):
    with mock.patch("hopsworks_common.client._is_external", return_value=True):
        result = CliRunner().invoke(cli, ["superset", "dashboard", "list"])
    assert result.exit_code != 0
    assert "only inside the cluster" in result.output
    mock_project.get_superset_api.assert_not_called()


def test_superset_dashboard_create(mock_project):
    api = mock.MagicMock()
    api.create_dashboard.return_value = {"id": 3, "dashboard_title": "My Dash"}
    mock_project.get_superset_api.return_value = api
    result = CliRunner().invoke(
        cli, ["superset", "dashboard", "create", "My Dash", "--published"]
    )
    assert result.exit_code == 0, result.output
    api.create_dashboard.assert_called_with(
        dashboard_title="My Dash", published=True, slug=None
    )


def test_superset_dataset_list(mock_project):
    api = mock.MagicMock()
    api.list_datasets.return_value = {
        "result": [{"id": 1, "table_name": "txn", "schema": "public", "database": {}}],
    }
    mock_project.get_superset_api.return_value = api
    result = CliRunner().invoke(cli, ["superset", "dataset", "list"])
    assert result.exit_code == 0, result.output
    assert "txn" in result.output


def test_superset_chart_create(mock_project):
    api = mock.MagicMock()
    api.create_chart.return_value = {"id": 7, "slice_name": "Bar"}
    mock_project.get_superset_api.return_value = api
    result = CliRunner().invoke(
        cli,
        [
            "superset",
            "chart",
            "create",
            "--name",
            "Bar",
            "--viz-type",
            "bar",
            "--datasource-id",
            "1",
            "--params",
            "{}",
        ],
    )
    assert result.exit_code == 0, result.output
    api.create_chart.assert_called_once()


def test_superset_chart_delete(mock_project):
    api = mock.MagicMock()
    mock_project.get_superset_api.return_value = api
    result = CliRunner().invoke(cli, ["superset", "chart", "delete", "7", "--yes"])
    assert result.exit_code == 0, result.output
    api.delete_chart.assert_called_with(7)
