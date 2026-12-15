#
#   Copyright 2022 Logical Clocks AB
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
from datetime import datetime

from hopsworks_apigen import also_available_as
from hopsworks_common import client, execution
from hopsworks_common.core import execution_pod_log


# At most 1000 lines or the display size are read, in seconds when the kubelet answers.
_POD_LOG_REQUEST_TIMEOUT_S = 60


@also_available_as("hopsworks.core.execution_api.ExecutionApi")
class ExecutionApi:
    def _start(
        self,
        job,
        args: str = None,
        *,
        start_time: datetime = None,
        end_time: datetime = None,
        logical_date: datetime = None,
        env_vars: dict = None,
        resources: dict = None,
    ):
        """Start an execution.

        If any of start_time/end_time/logical_date/env_vars/resources is provided, POSTs a JSON
        body (endpoint accepts `application/json`); otherwise falls back to the original
        plain-text args body for backwards compatibility.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "jobs", job.name, "executions"]

        use_json = (
            start_time is not None
            or end_time is not None
            or logical_date is not None
            or env_vars is not None
            or bool(resources)
        )
        if not use_json:
            # The backend has two @POST handlers on this path (text/plain for legacy
            # args and application/json for logical-time params); without an explicit
            # Content-Type Jersey can't dispatch and returns 415.
            headers = {"content-type": "text/plain"}
            return execution.Execution.from_response_json(
                _client._send_request("POST", path_params, headers=headers, data=args),
                job,
            )

        # Merge start/end_time into envVars if supplied separately; the backend treats the
        # run envVars as the source of truth when set (overrides scheduler-provided HOPS_*).
        merged_env = dict(env_vars) if env_vars else {}
        if start_time is not None:
            merged_env.setdefault("HOPS_START_TIME", _to_iso(start_time))
        if end_time is not None:
            merged_env.setdefault("HOPS_END_TIME", _to_iso(end_time))

        body = {}
        if args is not None:
            body["args"] = args
        if merged_env:
            body["envVars"] = merged_env
        if logical_date is not None:
            body["logicalDate"] = _to_iso(logical_date)
        if end_time is not None:
            # data interval end mirrors HOPS_END_TIME for a one-shot backfill run.
            body["dataIntervalEnd"] = _to_iso(end_time)
        if resources:
            # A partial job configuration: only the compute fields to change for this run.
            body["resources"] = resources

        headers = {"content-type": "application/json"}
        return execution.Execution.from_response_json(
            _client._send_request(
                "POST", path_params, headers=headers, data=json.dumps(body)
            ),
            job,
        )

    def _get(self, job, id):
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "jobs",
            job.name,
            "executions",
            id,
        ]

        headers = {"content-type": "application/json"}
        return execution.Execution.from_response_json(
            _client._send_request("GET", path_params, headers=headers), job
        )

    def _get_all(self, job):
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "jobs", job.name, "executions"]

        query_params = {"sort_by": "submissiontime:desc"}

        headers = {"content-type": "application/json"}
        return execution.Execution.from_response_json(
            _client._send_request(
                "GET", path_params, headers=headers, query_params=query_params
            ),
            job,
        )

    def _delete(self, job_name, id):
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "jobs",
            job_name,
            "executions",
            id,
        ]
        _client._send_request("DELETE", path_params)

    def _rerun(self, job_name: str, id: int) -> dict:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "jobs",
            job_name,
            "executions",
            id,
            "rerun",
        ]
        return _client._send_request("POST", path_params)

    def _stop(self, job_name: str, id: int) -> None:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "jobs",
            job_name,
            "executions",
            id,
            "status",
        ]
        _client._send_request(
            "PUT",
            path_params=path_params,
            data={"state": "stopped"},
            headers={"Content-Type": "application/json"},
        )

    def _stop_table(self, job_name: str, id: int, table_index: int) -> None:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "jobs",
            job_name,
            "executions",
            id,
            "tables",
            table_index,
            "status",
        ]
        _client._send_request(
            "PUT",
            path_params=path_params,
            headers={"Content-Type": "application/json"},
        )

    def _get_pod_logs(
        self,
        job_name: str,
        id: int,
        table_index: int | None = None,
        lines: int | None = None,
        limit_bytes: int | None = None,
    ) -> execution_pod_log.ExecutionPodLog:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "jobs",
            job_name,
            "executions",
            id,
            "pod-logs",
        ]
        query_params = {}
        if table_index is not None:
            query_params["tableIndex"] = table_index
        if lines is not None:
            query_params["lines"] = lines
        if limit_bytes is not None:
            query_params["limitBytes"] = limit_bytes

        return execution_pod_log.ExecutionPodLog.from_response_json(
            _client._send_request(
                "GET",
                path_params=path_params,
                query_params=query_params,
                headers={"content-type": "application/json"},
                # The backend reads the log from the kubelet; a read that hangs must not hang the caller.
                timeout=_POD_LOG_REQUEST_TIMEOUT_S,
            )
        )


def _to_iso(dt: datetime) -> str:
    """ISO-8601 UTC string ending in `Z`, which the backend parses into an Instant and `fg.read()` in the job parses as the scheduler's own values."""
    from datetime import timezone as _tz

    if dt.tzinfo is None:
        # Treat naive as UTC rather than silently shift by the local offset.
        dt = dt.replace(tzinfo=_tz.utc)
    return dt.astimezone(_tz.utc).isoformat().replace("+00:00", "Z")
