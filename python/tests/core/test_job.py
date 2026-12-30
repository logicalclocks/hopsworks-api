#
#   Copyright 2022 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#


import pytest
from hsfs.client import exceptions
from hsfs.core import execution, job


class TestJob:
    def test_from_response_json(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["job"]["get"]["response"]

        # Act
        j = job.Job.from_response_json(json)

        # Assert
        assert j.id == "test_id"
        assert j.name == "test_name"
        assert j.executions == "test_executions"
        assert j.href == "test_href"

    def test_from_response_json_empty(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["job"]["get_empty"]["response"]

        # Act
        j = job.Job.from_response_json(json)

        # Assert
        assert j.id == "test_id"
        assert j.name == "test_name"
        assert j.executions is None
        assert j.href is None

    def test_wait_for_job(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=mocker.Mock()
        )

        json = backend_fixtures["job"]["get"]["response"]
        x = job.Job.from_response_json(json).run(await_termination=False)

        # Act
        x.await_termination()

        # Assert
        assert mock_execution_api.return_value._get.call_count == 1

    def test_wait_for_job_wait_for_job_false(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_job_api = mocker.patch("hopsworks_common.core.execution_api.ExecutionApi")

        json = backend_fixtures["job"]["get"]["response"]
        job.Job.from_response_json(json).run(await_termination=False)

        # Assert
        assert mock_job_api.return_value._get.call_count == 0

    def test_wait_for_job_final_status_succeeded(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=mocker.Mock()
        )

        json = backend_fixtures["job"]["get"]["response"]
        x = job.Job.from_response_json(json).run(await_termination=False)

        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state=None, final_status="SUCCEEDED", job=mocker.Mock()
        )

        # Act
        x.await_termination()

        # Assert
        assert mock_execution_api.return_value._get.call_count == 1

    def test_wait_for_job_final_status_failed(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch(
            "hopsworks_common.execution.Execution.get_url",
            return_value="https://hopsworks/p/1/jobs/named/test_name/executions",
        )
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        pyspark_job_mock = mocker.Mock()
        pyspark_job_mock.name = "test_name"
        pyspark_job_mock.job_type = "PYSPARK"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=pyspark_job_mock
        )

        json = backend_fixtures["job"]["get"]["response"]
        x = job.Job.from_response_json(json).run(await_termination=False)

        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state="FINISHED", final_status="FAILED", job=pyspark_job_mock
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            x.await_termination()

        # Assert
        assert mock_execution_api.return_value._get.call_count == 1
        assert (
            str(e_info.value)
            == "Execution 1 of job test_name failed. Its logs say why: open them at "
            "https://hopsworks/p/1/jobs/named/test_name/executions, "
            "or download them with the execution's download_logs()."
        )

    def test_wait_for_job_final_status_killed(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        pyspark_job_mock = mocker.Mock()
        pyspark_job_mock.job_type = "PYSPARK"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=pyspark_job_mock
        )

        json = backend_fixtures["job"]["get"]["response"]
        x = job.Job.from_response_json(json).run(await_termination=False)

        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state="FINISHED", final_status="KILLED", job=pyspark_job_mock
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            x.await_termination()

        # Assert
        assert mock_execution_api.return_value._get.call_count == 1
        assert str(e_info.value) == "The Hopsworks Job was stopped"

    def test_run_await_termination_succeeds_on_success(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=mocker.Mock()
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state=None, final_status="SUCCEEDED", job=mocker.Mock()
        )

        json = backend_fixtures["job"]["get"]["response"]

        # Act — should not raise
        result = job.Job.from_response_json(json).run(await_termination=True)

        # Assert
        assert result is not None
        assert result.success is True

    def test_run_await_termination_does_not_wait_for_logs_that_were_not_saved(
        self, mocker, backend_fixtures, caplog
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_dataset_api = mocker.patch("hopsworks_common.core.dataset_api.DatasetApi")
        mock_dataset_api.return_value.exists.return_value = False
        mock_sleep = mocker.patch("hopsworks_common.engine.execution_engine.time.sleep")
        reason = (
            "Logs not saved: The project's storage quota is full. Free up space in"
            " the project or ask an administrator to raise the quota."
        )
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=mocker.Mock()
        )
        mock_execution_api.return_value._get.return_value = (
            execution.Execution.from_response_json(
                {
                    "id": 1,
                    "state": "FINISHED",
                    "finalStatus": "SUCCEEDED",
                    "reason": reason,
                },
                mocker.Mock(),
            )
        )

        json = backend_fixtures["job"]["get"]["response"]

        # Act
        result = job.Job.from_response_json(json).run(await_termination=True)

        # Assert
        assert result.success is True
        mock_sleep.assert_not_called()
        assert reason in caplog.text

    def test_run_await_termination_failure_without_saved_logs_does_not_point_at_them(
        self, mocker, backend_fixtures, caplog
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mocker.patch("hopsworks_common.core.dataset_api.DatasetApi")
        python_job_mock = mocker.Mock()
        python_job_mock.job_type = "PYTHON"
        reason = (
            "Crashed: The job exited with code 1. Logs not saved: The project's storage"
            " quota is full. Free up space in the project or ask an administrator to"
            " raise the quota."
        )
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=python_job_mock
        )
        mock_execution_api.return_value._get.return_value = (
            execution.Execution.from_response_json(
                {"id": 1, "state": "FAILED", "finalStatus": "FAILED", "reason": reason},
                python_job_mock,
            )
        )

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYTHON",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run(await_termination=True)

        # Assert
        assert str(e_info.value) == f"Execution 1 of job test_name failed. {reason}"
        assert "See the logs" not in caplog.text
        assert [r for r in caplog.records if r.levelname == "WARNING"] == []

    @pytest.mark.parametrize(
        ("final_status", "raised"),
        [("SUCCEEDED", None), ("FAILED", exceptions.JobExecutionException)],
    )
    def test_run_await_termination_ends_on_the_job_s_status_when_its_logs_cannot_be_read(
        self, mocker, backend_fixtures, final_status, raised
    ):
        # Arrange — a key without the DATASET_VIEW scope is refused the log lookup
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mocker.patch("hopsworks_common.engine.execution_engine.time.sleep")
        refused = mocker.Mock(status_code=403)
        refused.json.return_value = {"errorCode": 320004}
        mocker.patch(
            "hopsworks_common.core.dataset_api.DatasetApi.exists",
            side_effect=exceptions.RestAPIError("url", refused),
        )
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=mocker.Mock()
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state=None, final_status=final_status, job=mocker.Mock()
        )
        json = backend_fixtures["job"]["get"]["response"]

        # Act and assert
        if raised:
            with pytest.raises(raised):
                job.Job.from_response_json(json).run(await_termination=True)
        else:
            result = job.Job.from_response_json(json).run(await_termination=True)
            assert result.success is True

    def test_wait_for_job_internal_raises_on_failed(self, mocker, backend_fixtures):
        # Arrange — _wait_for_job is used by feature store ingestion jobs
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch(
            "hopsworks_common.execution.Execution.get_url",
            return_value="https://hopsworks/p/1/jobs/named/test_name/executions",
        )
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_job_api = mocker.patch("hopsworks_common.core.job_api.JobApi")
        pyspark_job_mock = mocker.Mock()
        pyspark_job_mock.name = "test_name"
        pyspark_job_mock.job_type = "PYSPARK"
        failed_execution = execution.Execution(
            id=1, state="FINISHED", final_status="FAILED", job=pyspark_job_mock
        )
        mock_job_api.return_value.last_execution.return_value = [failed_execution]
        mock_execution_api.return_value._get.return_value = failed_execution

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYSPARK",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j._wait_for_job(await_termination=True)

        # Assert
        assert (
            str(e_info.value)
            == "Execution 1 of job test_name failed. Its logs say why: open them at "
            "https://hopsworks/p/1/jobs/named/test_name/executions, "
            "or download them with the execution's download_logs()."
        )

    def test_wait_for_job_internal_no_raise_when_await_false(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )

        json = backend_fixtures["job"]["get"]["response"]
        j = job.Job.from_response_json(json)

        # Act — should not raise and should not poll
        j._wait_for_job(await_termination=False)

        # Assert
        assert mock_execution_api.return_value._get.call_count == 0

    def test_run_await_termination_pyspark_raises_on_failed(
        self, mocker, backend_fixtures
    ):
        # Arrange — PYSPARK jobs report failure via final_status, state stays FINISHED
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch(
            "hopsworks_common.execution.Execution.get_url",
            return_value="https://hopsworks/p/1/jobs/named/test_name/executions",
        )
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        pyspark_job_mock = mocker.Mock()
        pyspark_job_mock.name = "test_name"
        pyspark_job_mock.job_type = "PYSPARK"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=pyspark_job_mock
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state="FINISHED", final_status="FAILED", job=pyspark_job_mock
        )

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYSPARK",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run(await_termination=True)

        # Assert
        assert (
            str(e_info.value)
            == "Execution 1 of job test_name failed. Its logs say why: open them at "
            "https://hopsworks/p/1/jobs/named/test_name/executions, "
            "or download them with the execution's download_logs()."
        )

    def test_run_await_termination_pyspark_raises_on_framework_failure(
        self, mocker, backend_fixtures
    ):
        # Arrange — PYSPARK jobs report framework failure via final_status
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        pyspark_job_mock = mocker.Mock()
        pyspark_job_mock.job_type = "PYSPARK"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=pyspark_job_mock
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1,
            state="FINISHED",
            final_status="FRAMEWORK_FAILURE",
            job=pyspark_job_mock,
        )

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYSPARK",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run(await_termination=True)

        # Assert
        assert (
            str(e_info.value)
            == "The Hopsworks Job monitoring failed, could not determine the final status"
        )

    def test_run_await_termination_pyspark_raises_on_killed(
        self, mocker, backend_fixtures
    ):
        # Arrange — PYSPARK jobs report killed via final_status
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        pyspark_job_mock = mocker.Mock()
        pyspark_job_mock.job_type = "PYSPARK"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=pyspark_job_mock
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state="FINISHED", final_status="KILLED", job=pyspark_job_mock
        )

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYSPARK",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run(await_termination=True)

        # Assert
        assert str(e_info.value) == "The Hopsworks Job was stopped"

    def test_run_await_termination_python_raises_on_failed(
        self, mocker, backend_fixtures
    ):
        # Arrange — PYTHON jobs report failure via state
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch(
            "hopsworks_common.execution.Execution.get_url",
            return_value="https://hopsworks/p/1/jobs/named/test_name/executions",
        )
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        python_job_mock = mocker.Mock()
        python_job_mock.name = "test_name"
        python_job_mock.job_type = "PYTHON"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=python_job_mock
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state="FAILED", final_status="UNDEFINED", job=python_job_mock
        )

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYTHON",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run(await_termination=True)

        # Assert
        assert (
            str(e_info.value)
            == "Execution 1 of job test_name failed. Its logs say why: open them at "
            "https://hopsworks/p/1/jobs/named/test_name/executions, "
            "or download them with the execution's download_logs()."
        )

    def test_run_await_termination_python_failure_says_why(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch(
            "hopsworks_common.execution.Execution.get_url",
            return_value="https://hopsworks/p/1/jobs/named/test_name/executions",
        )
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        python_job_mock = mocker.Mock()
        python_job_mock.job_type = "PYTHON"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=python_job_mock
        )
        mock_execution_api.return_value._get.return_value = execution.Execution.from_response_json(
            {
                "id": 1,
                "state": "FAILED",
                "finalStatus": "UNDEFINED",
                "reason": "Crashed: The job was killed for running out of memory. Increase its memory.",
            },
            python_job_mock,
        )

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYTHON",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run(await_termination=True)

        # Assert
        assert str(e_info.value) == (
            "Execution 1 of job test_name failed. Its logs say why: open them at "
            "https://hopsworks/p/1/jobs/named/test_name/executions, "
            "or download them with the execution's download_logs()."
            " Crashed: The job was killed for running out of memory. Increase its memory."
        )

    def test_run_await_termination_python_raises_on_killed(
        self, mocker, backend_fixtures
    ):
        # Arrange — PYTHON jobs report killed via state
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        python_job_mock = mocker.Mock()
        python_job_mock.job_type = "PYTHON"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            job=python_job_mock
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state="KILLED", final_status="UNDEFINED", job=python_job_mock
        )

        j = job.Job(
            id="test_id",
            name="test_name",
            creation_time=None,
            config={},
            job_type="PYTHON",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run(await_termination=True)

        # Assert
        assert str(e_info.value) == "The Hopsworks Job was stopped"

    # --- PYTHON_APP tests ---

    def test_run_python_app_waits_for_running(self, mocker, backend_fixtures):
        # Arrange — PYTHON_APP calls _wait_for_running, not _wait_until_finished
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._base_url = "https://myhost:443"
        mock_client.return_value._replace_public_host.side_effect = lambda url: url
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_execution_engine = mocker.patch(
            "hopsworks_common.engine.execution_engine.ExecutionEngine",
        )

        python_app_job_mock = mocker.Mock()
        python_app_job_mock.job_type = "PYTHON_APP"
        started_execution = execution.Execution(
            id=1,
            state="INITIALIZING",
            job=python_app_job_mock,
            monitoring={"appUrl": "pythonapp/proj/myapp/"},
        )
        running_execution = execution.Execution(
            id=1,
            state="RUNNING",
            job=python_app_job_mock,
            monitoring={"appUrl": "pythonapp/proj/myapp/"},
        )
        mock_execution_api.return_value._start.return_value = started_execution
        mock_execution_engine.return_value._wait_for_running.return_value = (
            running_execution
        )

        j = job.Job(
            id="test_id",
            name="myapp",
            creation_time=None,
            config={},
            job_type="PYTHON_APP",
            creator=None,
        )

        # Act
        result = j.run()

        # Assert — _wait_for_running called, _wait_until_finished NOT called
        assert mock_execution_engine.return_value._wait_for_running.call_count == 1
        assert mock_execution_engine.return_value._wait_until_finished.call_count == 0
        assert result.state == "RUNNING"

    def test_run_python_app_does_not_await_termination(self, mocker, backend_fixtures):
        # Arrange — PYTHON_APP ignores await_termination flag
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_execution_engine = mocker.patch(
            "hopsworks_common.engine.execution_engine.ExecutionEngine",
        )

        python_app_job_mock = mocker.Mock()
        python_app_job_mock.job_type = "PYTHON_APP"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            id=1, state="INITIALIZING", job=python_app_job_mock
        )
        mock_execution_engine.return_value._wait_for_running.return_value = (
            execution.Execution(id=1, state="RUNNING", job=python_app_job_mock)
        )

        j = job.Job(
            id="test_id",
            name="myapp",
            creation_time=None,
            config={},
            job_type="PYTHON_APP",
            creator=None,
        )

        # Act — even with await_termination=True, should not call _wait_until_finished
        j.run(await_termination=True)

        # Assert
        assert mock_execution_engine.return_value._wait_until_finished.call_count == 0

    def test_run_python_app_raises_on_failure(self, mocker, backend_fixtures):
        # Arrange — PYTHON_APP that fails during startup
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        mock_execution_engine = mocker.patch(
            "hopsworks_common.engine.execution_engine.ExecutionEngine",
        )

        python_app_job_mock = mocker.Mock()
        python_app_job_mock.job_type = "PYTHON_APP"
        mock_execution_api.return_value._start.return_value = execution.Execution(
            id=1, state="INITIALIZING", job=python_app_job_mock
        )
        mock_execution_engine.return_value._wait_for_running.side_effect = (
            exceptions.JobExecutionException(
                "Python App failed to start. State: FAILED"
            )
        )

        j = job.Job(
            id="test_id",
            name="myapp",
            creation_time=None,
            config={},
            job_type="PYTHON_APP",
            creator=None,
        )

        # Act + Assert
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run()

        assert "Python App failed to start" in str(e_info.value)

    @pytest.mark.parametrize(
        ("reason", "message"),
        [
            (
                "Crashed: The app exited with code 1.",
                "Python App failed to start. State: FAILED. Crashed: The app exited"
                " with code 1.",
            ),
            (None, "Python App failed to start. State: FAILED"),
        ],
    )
    def test_run_python_app_that_fails_to_start_says_why(self, mocker, reason, message):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.execution.Execution.get_url")
        mocker.patch("hopsworks_common.engine.execution_engine.time.sleep")
        mock_execution_api = mocker.patch(
            "hopsworks_common.core.execution_api.ExecutionApi",
        )
        app_job = mocker.Mock(job_type="PYTHON_APP")
        mock_execution_api.return_value._start.return_value = execution.Execution(
            id=1, state="INITIALIZING", job=app_job
        )
        mock_execution_api.return_value._get.return_value = execution.Execution(
            id=1, state="FAILED", reason=reason, job=app_job
        )
        j = job.Job(
            id="test_id",
            name="myapp",
            creation_time=None,
            config={},
            job_type="PYTHON_APP",
            creator=None,
        )

        # Act
        with pytest.raises(exceptions.JobExecutionException) as e_info:
            j.run()

        # Assert
        assert str(e_info.value) == message


class TestExecution:
    def test_app_url_with_monitoring(self, mocker):
        # Arrange
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._base_url = "https://myhost:443"
        mock_client.return_value._replace_public_host.side_effect = lambda url: url

        ex = execution.Execution(
            id=1,
            state="RUNNING",
            monitoring={"appUrl": "pythonapp/proj/myapp/"},
            job=mocker.Mock(),
        )

        # Act + Assert
        assert ex.app_url == "https://myhost:443/hopsworks-api/pythonapp/proj/myapp/"

    def test_app_url_without_monitoring(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        ex = execution.Execution(
            id=1, state="RUNNING", monitoring=None, job=mocker.Mock()
        )

        # Act + Assert
        assert ex.app_url is None

    def test_app_url_with_empty_monitoring(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        ex = execution.Execution(
            id=1, state="RUNNING", monitoring={}, job=mocker.Mock()
        )

        # Act + Assert
        assert ex.app_url is None

    def test_app_url_monitoring_without_app_url_key(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        ex = execution.Execution(
            id=1,
            state="RUNNING",
            monitoring={"sparkUrl": "some/spark/url"},
            job=mocker.Mock(),
        )

        # Act + Assert
        assert ex.app_url is None

    def test_app_url_not_running(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        ex = execution.Execution(
            id=1,
            state="KILLED",
            monitoring={"appUrl": "pythonapp/proj/myapp/"},
            job=mocker.Mock(),
        )

        # Act + Assert
        assert ex.app_url is None


class TestJobDescription:
    def _job(self, mocker, **kwargs):
        mocker.patch("hopsworks_common.client._get_instance")
        return job.Job(
            id=1,
            name="test",
            creation_time=None,
            config={"appPath": "app.py"},
            job_type="PYTHON",
            creator=None,
            **kwargs,
        )

    def test_description_from_constructor(self, mocker):
        j = self._job(mocker, description="scalar description")

        assert j.description == "scalar description"

    def test_description_falls_back_to_config(self, mocker):
        # An old server does not send the scalar field; the config carries it.
        j = self._job(mocker)
        j._config["description"] = "config description"

        assert j.description == "config description"

    def test_description_none_when_absent_everywhere(self, mocker):
        j = self._job(mocker)

        assert j.description is None

    def test_description_setter_writes_config_too(self, mocker):
        # save() persists the config, so the setter must write it there.
        j = self._job(mocker)

        j.description = "new description"

        assert j._description == "new description"
        assert j._config["description"] == "new description"

    def test_config_setter_survives(self, mocker):
        # A duplicate `config` property definition used to shadow this setter.
        j = self._job(mocker)

        j.config = {"appPath": "other.py"}

        assert j.config == {"appPath": "other.py"}


class TestJobDelete:
    @pytest.mark.parametrize(("job_id", "query"), [(7, {"jobId": 7}), (None, None)])
    def test_delete_asks_for_the_job_with_its_own_id(self, mocker, job_id, query):
        # A job that took the name since this object was read has another id, and stays.
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        client._project_id = 119
        j = job.Job(
            id=job_id,
            name="train",
            creation_time=None,
            config={},
            job_type="PYTHON",
            creator=None,
        )

        j.delete()

        client._send_request.assert_called_once_with(
            "DELETE", ["project", 119, "jobs", "train"], query_params=query
        )


class TestJobTags:
    def _job(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_job_api = mocker.patch("hopsworks_common.core.job_api.JobApi")
        j = job.Job(
            id=1,
            name="test",
            creation_time=None,
            config={},
            job_type="PYTHON",
            creator=None,
        )
        return j, mock_job_api.return_value

    def test_add_tag_delegates(self, mocker):
        j, api = self._job(mocker)

        j.add_tag("meta", {"k": "v"})

        api._add_tag.assert_called_once_with(j, "meta", {"k": "v"})

    def test_delete_tag_delegates(self, mocker):
        j, api = self._job(mocker)

        j.delete_tag("meta")

        api._delete_tag.assert_called_once_with(j, "meta")

    def test_get_tag_delegates(self, mocker):
        j, api = self._job(mocker)
        api._get_tag.return_value = "v"

        assert j.get_tag("meta") == "v"
        api._get_tag.assert_called_once_with(j, "meta")

    def test_get_tags_delegates(self, mocker):
        j, api = self._job(mocker)
        api._get_tags.return_value = {"meta": "v"}

        assert j.get_tags() == {"meta": "v"}

    def test_get_tag_metadata_delegates(self, mocker):
        j, api = self._job(mocker)
        tag_obj = mocker.Mock()
        api._get_tags_metadata.return_value = {"meta": tag_obj}

        assert j.get_tag_metadata("meta") is tag_obj
        api._get_tags_metadata.assert_called_once_with(j, "meta")

    def test_get_tag_metadata_missing_is_none(self, mocker):
        j, api = self._job(mocker)
        api._get_tags_metadata.return_value = {}

        assert j.get_tag_metadata("meta") is None

    def test_get_tags_metadata_delegates(self, mocker):
        j, api = self._job(mocker)
        tag_obj = mocker.Mock()
        api._get_tags_metadata.return_value = {"meta": tag_obj}

        assert j.get_tags_metadata() == {"meta": tag_obj}
        api._get_tags_metadata.assert_called_once_with(j)
