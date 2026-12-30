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

import logging
import os
import time
import uuid
from datetime import datetime
from typing import TYPE_CHECKING

from hopsworks_apigen import also_available_as
from hopsworks_common import constants
from hopsworks_common.client.exceptions import JobExecutionException, RestAPIError
from hopsworks_common.core import dataset_api, execution_api


if TYPE_CHECKING:
    from hopsworks_common.execution import Execution


@also_available_as("hopsworks.engine.execution_engine.ExecutionEngine")
class ExecutionEngine:
    def __init__(self):
        self._dataset_api = dataset_api.DatasetApi()
        self._execution_api = execution_api.ExecutionApi()
        self._log = logging.getLogger(__name__)

    def _download_logs(
        self,
        execution: Execution,
        path: str | None = None,
        attempt: int | None = None,
    ) -> tuple[str | None, str | None]:
        """Download execution logs to current directory.

        Parameters:
            execution: Execution to download logs for.
            path: Path to download the logs.
            attempt: Attempt to download the logs of, counted from 1; the latest one by default.

        Returns:
            Downloaded stdout and stderr log path.

        Raises:
            hopsworks.client.exceptions.JobExecutionException: If path is provided but does not exist, the execution has no such attempt, an earlier attempt left no log files, or Hopsworks could not save the logs, for example because the project is out of storage quota.
        """
        if path is not None and not os.path.exists(path):
            raise JobExecutionException(f"Path {path} does not exist")
        if path is None:
            path = os.getcwd()

        if attempt is not None:
            # Attempt numbers only mean something against the current rerun_count: on an
            # object fetched before a re-run, the latest-attempt paths belong to another
            # attempt and the earlier ones are not listed yet.
            execution = self._execution_api._get(execution._job, execution.id)
        stdout_path, stderr_path = self._attempt_log_paths(execution, attempt)

        has_stdout = stdout_path is not None and self._dataset_api.exists(stdout_path)
        has_stderr = stderr_path is not None and self._dataset_api.exists(stderr_path)

        earlier_attempt = attempt is not None and attempt <= execution.rerun_count
        if not has_stdout and not has_stderr:
            if earlier_attempt:
                # Nothing more will be written for an attempt that is over, so this is not
                # "not there yet": say so instead of returning two Nones.
                message = (
                    f"No log files were kept for attempt {attempt} of execution {execution.id} "
                    f"(looked for stdout at {stdout_path} and stderr at {stderr_path})."
                )
                # It says why, e.g. "Logs not saved: ..."
                reason = next(
                    (
                        a.get("reason")
                        for a in execution.attempts
                        if a["attempt"] == attempt
                    ),
                    None,
                )
                raise JobExecutionException(
                    f"{message} {reason}" if reason else message
                )
            # The backend says why when it could not save them, possibly after this object was read.
            current = self._execution_api._get(execution._job, execution.id)
            if self._logs_not_saved(current):
                raise JobExecutionException(current._reason)

        attempt_suffix = f"-attempt-{attempt}" if attempt is not None else ""
        job_logs_dir = f"logs-job-{execution.job_name}-exec-{str(execution.id)}{attempt_suffix}_{str(uuid.uuid4())[:16]}"
        download_log_dir = os.path.join(path, job_logs_dir)

        if not os.path.exists(download_log_dir):
            os.mkdir(download_log_dir)

        out_path = None
        if has_stdout:
            out_path = self._download_log(stdout_path, download_log_dir)

        err_path = None
        if has_stderr:
            err_path = self._download_log(stderr_path, download_log_dir)

        return out_path, err_path

    @staticmethod
    def _logs_not_saved(execution: Execution) -> bool:
        """Whether the backend could not save the execution's logs, so that they will never come.

        Its reason then says why, after any other reason it has, such as a crash.
        """
        return constants.JOBS.LOGS_NOT_SAVED in (execution._reason or "")

    @staticmethod
    def _attempt_log_paths(
        execution: Execution, attempt: int | None
    ) -> tuple[str | None, str | None]:
        """Stdout and stderr path of one attempt of an execution.

        The execution's own paths are the latest attempt's, numbered `rerun_count + 1`; a re-run moves the earlier ones aside and the backend lists them in `attempts`.
        """
        latest = execution.rerun_count + 1
        if attempt is None or attempt == latest:
            return execution.stdout_path, execution.stderr_path
        for earlier in execution.attempts:
            if earlier.get("attempt") == attempt:
                return earlier.get("stdout_path"), earlier.get("stderr_path")
        raise JobExecutionException(
            f"Execution {execution.id} has no attempt {attempt}; it has attempts 1 to {latest}."
        )

    def _download_log(self, path, download_log_dir):
        max_num_retries = 12
        retries = 0
        download_path = None
        while retries < max_num_retries:
            try:
                download_path = self._dataset_api.download(
                    path, download_log_dir, overwrite=True
                )
                break
            except RestAPIError as e:
                if (
                    e.response.json().get("errorCode", "") == 110021
                    and e.response.status_code == 400
                    and retries < max_num_retries
                ):
                    retries += 1
                    time.sleep(5)
                else:
                    raise e
        return download_path

    def _logs_exist(self, execution) -> bool:
        """Whether both log files of the execution are in place.

        A key that may not read datasets, or a failed lookup, reads as not yet, so the execution's own status still decides how the wait ends.
        """
        try:
            return self._dataset_api.exists(
                execution.stdout_path
            ) and self._dataset_api.exists(execution.stderr_path)
        except RestAPIError:
            return False

    def _wait_for_running(self, job, execution, timeout: float = 120) -> Execution:
        """Wait until a Python App execution reaches RUNNING state.

        Parameters:
            job: Job of the execution.
            execution: Execution to monitor.
            timeout: Maximum waiting time in seconds (default 120).

        Returns:
            The updated execution once it reaches RUNNING, a final state, or when the timeout is exceeded.
            On timeout the execution may still be in an intermediate state.

        Raises:
            hopsworks.client.exceptions.JobExecutionException: If the execution reaches an error state before RUNNING.
        """
        from hopsworks_common import constants

        start_time = datetime.now()
        MAX_LAG = 3.0
        updated_execution = self._execution_api._get(job, execution.id)
        while (
            updated_execution.state not in ["RUNNING"]
            and updated_execution.state not in constants.JOBS.ERROR_STATES
            and updated_execution.state not in constants.JOBS.SUCCESS_STATES
        ):
            elapsed = (datetime.now() - start_time).total_seconds()
            if elapsed + MAX_LAG >= timeout:
                self._log.info("Timed out waiting for app to reach RUNNING state.")
                return updated_execution
            time.sleep(MAX_LAG)
            updated_execution = self._execution_api._get(job, execution.id)
            self._log.info(
                f"Waiting for Python App to start. Current state: {updated_execution.state}"
            )

        if updated_execution.state in constants.JOBS.ERROR_STATES:
            message = f"Python App failed to start. State: {updated_execution.state}"
            if updated_execution._reason:
                message += f". {updated_execution._reason}"
            raise JobExecutionException(message)

        return updated_execution

    def _wait_until_finished(
        self, job, execution, timeout: float | None = None
    ) -> Execution | None:
        """Wait until execution terminates.

        Parameters:
            job: Job of the execution.
            execution: Execution to monitor.
            timeout:
                The maximum waiting time in seconds, if `None` the waiting time is unbounded.
                **Note**: the actual waiting time may be bigger by approximately 3 seconds.

        Returns:
            The final execution or `None` if the timeout is exceeded.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.JobExecutionException: If the execution finished with a failure status.
        """
        start_time = datetime.now()

        def passed():
            return (datetime.now() - start_time).total_seconds()

        MAX_LAG = 3.0

        is_spark_job = job.job_type is not None and (
            job.job_type.lower() == "spark" or job.job_type.lower() == "pyspark"
        )

        updated_execution = self._execution_api._get(job, execution.id)
        execution_state = None
        while updated_execution.success is None:
            if timeout and timeout <= passed() + MAX_LAG:
                self._log.info("The waiting timeout was exceeded.")
                return updated_execution
            time.sleep(MAX_LAG)
            updated_execution = self._execution_api._get(job, execution.id)
            if execution_state != updated_execution.state:
                if is_spark_job:
                    self._log.info(
                        f"Waiting for execution to finish. Current state: {updated_execution.state}. Final status: {updated_execution.final_status}"
                    )
                else:
                    self._log.info(
                        f"Waiting for execution to finish. Current state: {updated_execution.state}"
                    )
            execution_state = updated_execution.state

        logs_not_saved = self._logs_not_saved(updated_execution)
        if not logs_not_saved:
            # wait for log files to be aggregated, max 6 minutes
            await_time = 6 * 60.0
            log_aggregation_files_exist = self._logs_exist(updated_execution)
            log_aggregation_files_exist_already = log_aggregation_files_exist
            self._log.info("Waiting for log aggregation to finish.")
            while not log_aggregation_files_exist and await_time >= 0:
                if timeout and timeout <= passed() + MAX_LAG:
                    break
                await_time -= MAX_LAG
                time.sleep(MAX_LAG)
                updated_execution = self._execution_api._get(job, execution.id)

                log_aggregation_files_exist = self._logs_exist(updated_execution)

            if not log_aggregation_files_exist_already and (
                not timeout or timeout > passed() + 5
            ):
                time.sleep(5)  # Helps for log aggregation to flush to filesystem
        elif updated_execution.success:
            self._log.warning(updated_execution._reason)

        if updated_execution.success is False:
            if is_spark_job:
                status = updated_execution.final_status
            else:
                status = updated_execution.state
            # Without saved logs there is nothing to look at, and the reason says why.
            see_the_logs = (
                "" if logs_not_saved else " See the logs for more information."
            )
            self._log.error(f"Execution failed with status: {status}.{see_the_logs}")
            if status == "KILLED":
                raise JobExecutionException("The Hopsworks Job was stopped")
            if status == "FAILED":
                message = f"Execution {updated_execution.id} of job {job.name} failed."
                if not logs_not_saved:
                    message += (
                        f" Its logs say why: open them at {updated_execution.get_url()}, "
                        "or download them with the execution's download_logs()."
                    )
                if updated_execution._reason:
                    message += f" {updated_execution._reason}"
                raise JobExecutionException(message)
            if status == "FRAMEWORK_FAILURE":
                raise JobExecutionException(
                    "The Hopsworks Job monitoring failed, could not determine the final status"
                )
            raise JobExecutionException(
                f"Execution failed with status: {status}.{see_the_logs}"
            )
        self._log.info("Execution finished successfully.")

        return updated_execution
