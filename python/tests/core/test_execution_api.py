#
#   Copyright 2026 Hopsworks AB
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

import json
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
from hopsworks_common.core.execution_api import ExecutionApi
from hopsworks_common.core.job_api import JobApi


class TestExecutionApiStart:
    @pytest.fixture
    def mock_client(self, mocker):
        client_mock = Mock()
        client_mock._project_id = 42
        client_mock._send_request.return_value = {}
        mocker.patch(
            "hopsworks_common.core.execution_api.client._get_instance",
            return_value=client_mock,
        )
        return client_mock

    @pytest.fixture
    def mock_from_response(self, mocker):
        return mocker.patch(
            "hopsworks_common.core.execution_api.execution.Execution.from_response_json",
            return_value=Mock(),
        )

    @pytest.fixture
    def job(self):
        j = Mock()
        j.name = "my_job"
        return j

    def test_resources_are_sent_in_the_json_body(
        self, mock_client, mock_from_response, job
    ):
        resources = {"resourceConfig": {"memory": 16384, "gpus": 1}}

        ExecutionApi()._start(job, args="--flag value", resources=resources)

        _, kwargs = mock_client._send_request.call_args
        assert kwargs["headers"] == {"content-type": "application/json"}
        assert json.loads(kwargs["data"]) == {
            "args": "--flag value",
            "resources": resources,
        }

    def test_resources_without_args_leave_the_args_to_the_job(
        self, mock_client, mock_from_response, job
    ):
        # No "args" key: the backend then runs the job's default arguments.
        ExecutionApi()._start(job, resources={"spark.executor.memory": 16384})

        _, kwargs = mock_client._send_request.call_args
        assert json.loads(kwargs["data"]) == {
            "resources": {"spark.executor.memory": 16384}
        }

    def test_empty_resources_keep_the_plain_text_start(
        self, mock_client, mock_from_response, job
    ):
        ExecutionApi()._start(job, args="--flag value", resources={})

        _, kwargs = mock_client._send_request.call_args
        assert kwargs["headers"] == {"content-type": "text/plain"}
        assert kwargs["data"] == "--flag value"

    def test_legacy_args_sets_text_plain_content_type(
        self, mock_client, mock_from_response, job
    ):
        # Backend has two @POST handlers on /executions (text/plain and
        # application/json); without an explicit Content-Type Jersey can't
        # dispatch and returns 415. Lock in that the legacy path sends text/plain.
        ExecutionApi()._start(job, args="--flag value")

        mock_client._send_request.assert_called_once_with(
            "POST",
            ["project", 42, "jobs", "my_job", "executions"],
            headers={"content-type": "text/plain"},
            data="--flag value",
        )

    def test_json_path_sets_application_json_content_type(
        self, mock_client, mock_from_response, job
    ):
        logical_date = datetime(2026, 4, 1, tzinfo=timezone.utc)
        end_time = datetime(2026, 4, 2, tzinfo=timezone.utc)

        ExecutionApi()._start(
            job,
            args="--flag value",
            logical_date=logical_date,
            end_time=end_time,
            env_vars={"FOO": "bar"},
        )

        call = mock_client._send_request.call_args
        assert call.args == ("POST", ["project", 42, "jobs", "my_job", "executions"])
        assert call.kwargs["headers"] == {"content-type": "application/json"}

        body = json.loads(call.kwargs["data"])
        assert body["args"] == "--flag value"
        assert body["envVars"] == {
            "FOO": "bar",
            "HOPS_END_TIME": "2026-04-02T00:00:00Z",
        }
        assert body["logicalDate"] == "2026-04-01T00:00:00Z"
        assert body["dataIntervalEnd"] == "2026-04-02T00:00:00Z"


class TestJobApiLaunch:
    @pytest.fixture
    def mock_client(self, mocker):
        client_mock = Mock()
        client_mock._project_id = 42
        client_mock._send_request.return_value = {}
        mocker.patch(
            "hopsworks_common.core.job_api.client._get_instance",
            return_value=client_mock,
        )
        return client_mock

    def test_launch_sets_text_plain_content_type(self, mock_client):
        # Same dual-@POST dispatch issue as ExecutionApi._start: without an
        # explicit Content-Type Jersey can't pick between the text/plain and
        # application/json handlers and returns 415.
        JobApi().launch("my_job", args="--flag value")

        mock_client._send_request.assert_called_once_with(
            "POST",
            ["project", 42, "jobs", "my_job", "executions"],
            headers={"content-type": "text/plain"},
            data="--flag value",
        )


class TestExecutionApiPerTable:
    @pytest.fixture
    def mock_client(self, mocker):
        client_mock = Mock()
        client_mock._project_id = 42
        client_mock._send_request.return_value = {}
        mocker.patch(
            "hopsworks_common.core.execution_api.client._get_instance",
            return_value=client_mock,
        )
        return client_mock

    def test_stop_table_puts_table_status(self, mock_client):
        ExecutionApi()._stop_table("my_job", 5, 2)

        args, kwargs = mock_client._send_request.call_args
        assert args[0] == "PUT"
        assert kwargs["path_params"] == [
            "project",
            42,
            "jobs",
            "my_job",
            "executions",
            5,
            "tables",
            2,
            "status",
        ]

    def test_get_pod_logs_builds_query(self, mock_client, mocker):
        mocker.patch(
            "hopsworks_common.core.execution_api.execution_pod_log."
            "ExecutionPodLog.from_response_json",
            return_value=Mock(),
        )
        ExecutionApi()._get_pod_logs(
            "my_job", 5, table_index=2, lines=100, limit_bytes=2048
        )

        _, kwargs = mock_client._send_request.call_args
        assert kwargs["path_params"][-1] == "pod-logs"
        assert kwargs["query_params"] == {
            "tableIndex": 2,
            "lines": 100,
            "limitBytes": 2048,
        }

    def test_get_pod_logs_omits_unset_query_params(self, mock_client, mocker):
        mocker.patch(
            "hopsworks_common.core.execution_api.execution_pod_log."
            "ExecutionPodLog.from_response_json",
            return_value=Mock(),
        )
        ExecutionApi()._get_pod_logs("my_job", 5)

        _, kwargs = mock_client._send_request.call_args
        assert kwargs["query_params"] == {}
        # A kubelet read that hangs must not hang the caller.
        assert kwargs["timeout"] == 60


class TestExecutionPodLog:
    def test_from_response_json_decamelizes(self):
        from hopsworks_common.core.execution_pod_log import ExecutionPodLog

        podlog = ExecutionPodLog.from_response_json(
            {
                "status": "AVAILABLE",
                "available": True,
                "message": None,
                "log": "line1\nline2",
                "podName": "ingest-table-0",
                "containerName": "dlt",
            }
        )
        assert podlog.status == "AVAILABLE"
        assert podlog.available is True
        assert podlog.log == "line1\nline2"
        assert podlog.pod_name == "ingest-table-0"
        assert podlog.container_name == "dlt"


class TestStartTimeFormat:
    def test_a_window_bound_is_utc_with_z_as_the_scheduler_sets_it(self):
        from datetime import datetime, timedelta, timezone

        from hopsworks_common import util
        from hopsworks_common.core.execution_api import _to_iso

        stockholm = timezone(timedelta(hours=1))
        assert (
            _to_iso(datetime(2026, 2, 20, 1, 0, tzinfo=stockholm))
            == "2026-02-20T00:00:00Z"
        )
        assert _to_iso(datetime(2026, 2, 20)) == "2026-02-20T00:00:00Z"
        assert (
            _to_iso(datetime(2026, 2, 20, 0, 0, 0, 123456, tzinfo=timezone.utc))
            == "2026-02-20T00:00:00.123456Z"
        )
        for value in ("2026-02-20T00:00:00Z", "2026-02-20T00:00:00.123456Z"):
            util._get_timestamp_from_date_string(value)
