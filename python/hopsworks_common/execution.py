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

from __future__ import annotations

import json

import humps
from hopsworks_apigen import public
from hopsworks_common import client, constants, usage, util
from hopsworks_common.core import execution_api, execution_pod_log
from hopsworks_common.engine import execution_engine


@public("hopsworks.execution.Execution", "hsfs.core.execution.Execution")
class Execution:
    def __init__(
        self,
        id=None,
        state=None,
        final_status=None,
        submission_time=None,
        stdout_path=None,
        stderr_path=None,
        app_id=None,
        hdfs_user=None,
        args=None,
        progress=None,
        user=None,
        files_to_remove=None,
        duration=None,
        monitoring=None,
        type=None,
        href=None,
        job=None,
        rerun_count=None,
        resources=None,
        resources_id=None,
        attempts=None,
        files_progress=None,
        **kwargs,
    ):
        self._id = id
        self._files_progress = files_progress
        self._rerun_count = rerun_count
        self._resources = resources
        self._resources_id = resources_id
        self._attempts = attempts
        self._final_status = final_status
        self._state = state
        self._submission_time = submission_time
        self._stdout_path = stdout_path
        self._stderr_path = stderr_path
        self._args = args
        self._progress = progress
        self._user = user
        self._duration = duration
        self._monitoring = monitoring
        self._app_id = app_id
        self._hdfs_user = hdfs_user
        self._job = job
        self._reason = kwargs.get("reason")

        self._execution_engine = execution_engine.ExecutionEngine()
        self._execution_api = execution_api.ExecutionApi()

    @staticmethod
    def _decamelize(json_dict):
        # `filesProgress` and `resources` are handed to the user as the backend
        # sends them, so their camelCase keys must survive the decamelization of
        # the rest. The keys of `resources` are names of the job configuration
        # (`resourceConfig`, `spark.executor.memory`), which `Job.run` takes back.
        # `monitoring` is read by the backend's own keys (`appUrl`).
        files_progress = json_dict.get("filesProgress")
        resources = json_dict.get("resources")
        monitoring = json_dict.get("monitoring")
        json_decamelized = humps.decamelize(json_dict)
        if monitoring is not None:
            json_decamelized["monitoring"] = monitoring
        if files_progress is not None:
            json_decamelized["files_progress"] = files_progress
        if resources is not None:
            json_decamelized["resources"] = resources
        return json_decamelized

    @classmethod
    def from_response_json(cls, json_dict, job):
        if "count" not in json_dict:
            return cls(**cls._decamelize(json_dict), job=job)
        if json_dict["count"] == 0:
            return []
        return [
            cls(**cls._decamelize(execution), job=job)
            for execution in json_dict["items"]
        ]

    def update_from_response_json(self, json_dict):
        json_decamelized = self._decamelize(json_dict)
        # The response carries no job; re-initialising without it would detach the
        # execution from the job it belongs to.
        self.__init__(**{**json_decamelized, "job": self._job})
        return self

    @public
    @property
    def id(self):
        """Id of the execution."""
        return self._id

    @public
    @property
    def job_name(self):
        """Name of the job the execution belongs to."""
        return self._job.name

    @public
    @property
    def job_type(self):
        """Type of the job the execution belongs to."""
        return self._job.job_type

    @public
    @property
    def state(self):
        """Current state of the execution.

        Can be: `INITIALIZING`, `INITIALIZATION_FAILED`, `FINISHED`, `RUNNING`, `ACCEPTED`,
        `FAILED`, `KILLED`, `NEW`, `NEW_SAVING`, `SUBMITTED`, `AGGREGATING_LOGS`,
        `FRAMEWORK_FAILURE`, `STARTING_APP_MASTER`, `APP_MASTER_START_FAILED`,
        `GENERATING_SECURITY_MATERIAL`, or `CONVERTING_NOTEBOOK`.
        """
        return self._state

    @public
    @property
    def final_status(self):
        """Final status of the execution. Can be UNDEFINED, SUCCEEDED, FAILED or KILLED."""
        return self._final_status

    @public
    @property
    def submission_time(self):
        """Timestamp when the execution was submitted."""
        return self._submission_time

    @public
    @property
    def stdout_path(self):
        """Path in Hopsworks Filesystem to stdout log file."""
        return self._stdout_path

    @public
    @property
    def stderr_path(self):
        """Path in Hopsworks Filesystem to stderr log file."""
        return self._stderr_path

    @public
    @property
    def app_id(self):
        """Application id for the execution."""
        return self._app_id

    @public
    @property
    def hdfs_user(self):
        """Filesystem user for the execution."""
        return self._hdfs_user

    @public
    @property
    def args(self):
        """Arguments set for the execution."""
        return self._args

    @public
    @property
    def progress(self):
        """Progress of the execution."""
        return self._progress

    @public
    @property
    def user(self):
        """User that submitted the execution."""
        return self._user

    @public
    @property
    def duration(self):
        """Duration in milliseconds the execution ran."""
        return self._duration

    @public
    @property
    def rerun_count(self) -> int:
        """How many times this execution was re-run in place after failing."""
        return self._rerun_count or 0

    @public
    @property
    def resources(self) -> dict | None:
        """The resources given for this execution alone, as a partial job configuration.

        Only the fields that were set when the execution was started; every other field was the job's.
        `None` for an execution that ran with the job's resources.
        """
        return self._resources

    @public
    @property
    def attempts(self) -> list[dict]:
        """The attempts before the current one, oldest first: how each ended and where its logs are.

        Each re-run sets the previous attempt's log files aside and records its outcome.
        An entry has the keys:

        - `attempt`: the attempt's number, counted from 1.
        - `state` and `final_status`: how the attempt ended, with the same values as [`state`][hopsworks_common.execution.Execution.state] and [`final_status`][hopsworks_common.execution.Execution.final_status].
        - `reason`: why it failed or was killed, as [`reason`][hopsworks_common.execution.Execution.reason] said then.
        - `start_time` and `stop_time`: when it ran, in milliseconds since the epoch.
        - `logs_path` (the attempt's directory), `stdout_path` and `stderr_path`.

        Only `attempt` is always there.
        A path is missing when the attempt did not leave the file, and a time when it did not get that far.
        An attempt that was set aside by a Hopsworks version that did not record outcomes has no `state`, `final_status` or `start_time`, and one that did not record reasons has no `reason`.
        The current attempt is not in the list: its outcome is the execution's own `state` and `final_status`.

        The list is as of when this object was fetched.
        Empty for an execution that was never re-run.

        Example: Print how every attempt of an execution ended
            ```python
            for attempt in execution.attempts:
                print(attempt["attempt"], attempt.get("final_status", "not recorded"))
            print(execution.rerun_count + 1, execution.final_status)
            ```
        """
        return self._attempts or []

    @public
    @property
    def success(self) -> bool | None:
        """Boolean to indicate if execution ran successfully or failed."""
        is_spark_job = (
            self.job_type.lower() == "spark" or self.job_type.lower() == "pyspark"
        )

        if not is_spark_job:
            if self.state in constants.JOBS.ERROR_STATES:
                return False
            if self.state in constants.JOBS.SUCCESS_STATES:
                return True
        if self.final_status in constants.JOBS.ERROR_STATES:
            return False
        if self.final_status in constants.JOBS.SUCCESS_STATES:
            return True
        return None

    @public
    @property
    def files_progress(self) -> dict | None:
        """Result of a files ingestion run, or `None` for other jobs and for a run that has not written its result yet.

        The backend attaches `datasetName`, `prefix` and `connectorName` to every execution of a files job; that stub alone, without `status` or `executionId`, is reported as `None`.
        Keys as the backend reports them: `executionId`, `status` (`ok`, `partial` or `failed`), `listed`, `copied`, `updated`, `skipped`, `deleted`, `failed`, `oversized`, `unsupported` (files that cannot be copied, such as Google-native documents or SFTP symlinks), `bytesCopied`, `listingComplete`, `deletionsSkipped`, `indexed`, `error`, `failedFiles` (`relativePath` and `error` of up to 100 files), `auditFile` (the run's audit CSV, relative to the job's state directory, or `None`), `auditPath` (the same file as an absolute HopsFS path, or `None`), `datasetName`, `connectorName`, `prefix`, `startedAt` and `finishedAt`.
        """
        progress = self._files_progress
        if not isinstance(progress, dict) or not (
            "status" in progress or "executionId" in progress
        ):
            return None
        return progress

    @public
    @property
    def app_url(self) -> str | None:
        """URL to the Python App UI (Streamlit) if the execution is running.

        Returns the full URL to access the Streamlit application through the Hopsworks proxy,
        or None if the execution is not running or the app URL is not available.
        """
        if (
            self._state == "RUNNING"
            and self._monitoring
            and isinstance(self._monitoring, dict)
            and self._monitoring.get("appUrl")
        ):
            return util._get_app_proxy_url(str(self._monitoring["appUrl"]))
        return None

    @public
    def download_logs(
        self, path: str | None = None, attempt: int | None = None
    ) -> tuple[str | None, str | None]:
        """Download stdout and stderr logs for the execution.

        By default the logs of the latest attempt are downloaded.
        For an execution that was re-run, pass `attempt` to get the logs of an earlier attempt.
        The attempt is resolved against the execution's current state in Hopsworks, not this object's, so it is safe to use on an object fetched before a re-run.

        Example: Downloading and printing the logs
            ```python
            # Download logs
            out_log_path, err_log_path = execution.download_logs()

            out_fd = open(out_log_path, "r")
            print(out_fd.read())

            err_fd = open(err_log_path, "r")
            print(err_fd.read())
            ```

        Example: Downloading the logs of the first attempt of a re-run execution
            ```python
            out_log_path, err_log_path = execution.download_logs(attempt=1)
            ```

        Parameters:
            path: Path to download the logs.
            attempt:
                Which attempt to download the logs of, counted from 1.
                The latest attempt is `rerun_count + 1`, and is the default.

        Returns:
            stdout: Path to downloaded log for stdout.
            stderr: Path to downloaded log for stderr.

        Raises:
            hopsworks.client.exceptions.JobExecutionException: If `path` does not exist, the execution has no such attempt, an earlier attempt left no log files, or Hopsworks could not save the logs, for example because the project is out of storage quota.
        """
        return self._execution_engine._download_logs(self, path, attempt)

    @public
    @usage._method_logger
    def delete(self):
        """Delete the execution.

        Danger: Potentially dangerous operation
            This operation deletes the execution.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._execution_api._delete(self._job.name, self.id)

    @public
    @usage._method_logger
    def rerun(self):
        """Re-run this failed execution in place.

        The execution keeps its id, submission time, arguments and the time window it was
        fired for (`HOPS_START_TIME` / `HOPS_END_TIME`), so it stays where it was in the
        executions timeline; `rerun_count` goes up by one and the previous attempt's log
        files are kept under an `attempt-N` directory next to the new ones; download them
        with `download_logs(attempt=N)`. Only failed or killed executions can be re-run.

        ```python

        execution = job.get_executions()[0]
        if execution.success is False:
            execution.rerun()
            execution.await_termination()
        ```

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the execution is not in a failure
                state or the backend encounters an error when handling the request.
        """
        self.update_from_response_json(
            self._execution_api._rerun(self.job_name, self.id)
        )

    @public
    @usage._method_logger
    def stop(self):
        """Stop the execution.

        Danger: Potentially dangerous operation
            This operation stops the execution.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._execution_api._stop(self.job_name, self.id)

    @public
    @usage._method_logger
    def stop_table(self, table_index: int) -> None:
        """Stop the ingestion of a single table of a multi-table ingestion execution.

        The other tables keep running.
        Use [`Execution.stop`][hopsworks.execution.Execution.stop] to stop the whole execution instead.
        To exclude a table from future runs rather than stopping the current one, disable it on the job with
        [`MultiTableIngestionJob.set_table_enabled`][hsfs.core.multi_table_ingestion.MultiTableIngestionJob.set_table_enabled].

        Parameters:
            table_index: Index of the table to stop, matching its position in the job's target list.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._execution_api._stop_table(self.job_name, self.id, table_index)

    @public
    def get_pod_logs(
        self,
        table_index: int | None = None,
        lines: int | None = None,
        limit_bytes: int | None = None,
    ) -> execution_pod_log.ExecutionPodLog:
        """Read the live log of the execution's pod, or of one table's pod.

        This streams the running pod, so it shows progress while the execution is still going,
        unlike [`Execution.download_logs`][hopsworks.execution.Execution.download_logs] which fetches the archived files.
        The returned [`ExecutionPodLog.status`][hopsworks_common.core.execution_pod_log.ExecutionPodLog.status] tells you whether the log is available yet.

        Parameters:
            table_index: For a multi-table ingestion, the index of the table whose pod to read; `None` reads the execution's own pod.
            lines: Number of log lines to tail from the end.
            limit_bytes: Maximum number of bytes to read from the pod log stream.

        Returns:
            The pod log, including its availability status and content.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._execution_api._get_pod_logs(
            self.job_name, self.id, table_index, lines, limit_bytes
        )

    @public
    def await_termination(self, timeout: float | None = None):
        """Wait until execution terminates.

        Parameters:
            timeout:
                The maximum waiting time in seconds.
                If `None` the waiting time is unbounded.
                **Note**: the actual waiting time may be bigger by approximately 3 seconds.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.JobExecutionException: If the execution finished with a failure status.
        """
        self._execution_engine._wait_until_finished(self._job, self, timeout)

    def json(self):
        return json.dumps(self, cls=util.Encoder)

    def __str__(self):
        return self.json()

    def __repr__(self):
        return f"Execution({self._final_status!r}, {self._state!r}, {self._submission_time!r}, {self._args!r})"

    @public
    def get_url(self):
        """Get url to view execution details in Hopsworks UI."""
        _client = client._get_instance()
        path = (
            "/p/"
            + str(_client._project_id)
            + "/jobs/named/"
            + self.job_name
            + "/executions"
        )
        return util._get_hostname_replaced_url(path)
