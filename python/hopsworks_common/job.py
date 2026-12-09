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
import warnings
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Literal

import humps
from hopsworks_apigen import public
from hopsworks_common import alert, client, tag, usage, util
from hopsworks_common.client.exceptions import JobException
from hopsworks_common.core import alerts_api, execution_api, job_api
from hopsworks_common.engine import execution_engine
from hopsworks_common.job_schedule import JobSchedule


if TYPE_CHECKING:
    from hopsworks_common.execution import Execution


@public("hopsworks.job.Job", "hsfs.core.job.Job")
class Job:
    NOT_FOUND_ERROR_CODE = 130009

    def __init__(
        self,
        id,
        name,
        creation_time,
        config,
        job_type,
        creator,
        executions=None,
        type=None,
        href=None,
        expand=None,
        items=None,
        count=None,
        job_schedule=None,
        description=None,
        **kwargs,
    ):
        self._id = id
        self._name = name
        self._creation_time = creation_time
        self._config = config
        self._description = description
        self._job_type = job_type
        self._creator = creator
        self._executions = executions
        self._href = href
        self._job_schedule = (
            JobSchedule.from_response_json(job_schedule)
            if job_schedule
            else job_schedule
        )

        self._execution_engine = execution_engine.ExecutionEngine()
        self._execution_api = execution_api.ExecutionApi()
        self._execution_engine = execution_engine.ExecutionEngine()
        self._job_api = job_api.JobApi()
        self._alerts_api = alerts_api.AlertsApi()

    @classmethod
    def from_response_json(cls, json_dict):
        if "items" in json_dict:
            jobs = []
            for job in json_dict["items"]:
                # Job config should not be decamelized when updated
                config = job.pop("config")
                json_decamelized = humps.decamelize(job)
                json_decamelized["config"] = config
                jobs.append(cls(**json_decamelized))
            return jobs
        if "id" not in json_dict:
            return []
        # Job config should not be decamelized when updated
        config = json_dict.pop("config")
        json_decamelized = humps.decamelize(json_dict)
        json_decamelized["config"] = config
        return cls(**json_decamelized)

    @public
    @property
    def id(self):
        """Id of the job."""
        return self._id

    @public
    @property
    def name(self):
        """Name of the job."""
        return self._name

    @public
    @property
    def creation_time(self):
        """Date of creation for the job."""
        return self._creation_time

    @public
    @property
    def config(self):
        """Configuration for the job."""
        return self._config

    @config.setter
    def config(self, config: dict):
        self._config = config

    @public
    @property
    def description(self):
        """Description of the job.

        An old server does not send the scalar field; the description then comes from the job configuration.
        """
        if self._description is not None:
            return self._description
        if isinstance(self._config, dict):
            return self._config.get("description")
        return None

    @description.setter
    def description(self, description: str):
        # Written into the config too, so the existing save() persists it. Guarded like the getter:
        # a config that did not deserialize to a dict should fail the save, not this assignment.
        self._description = description
        if isinstance(self._config, dict):
            self._config["description"] = description

    @public
    @property
    def time_window_env_vars(self) -> bool:
        """Whether runs of this job get the `HOPS_LOGICAL_DATE`, `HOPS_START_TIME` and `HOPS_END_TIME` environment variables for their interval.

        Off unless set to `True`, also for a job saved before the setting existed.
        With `True`, a scheduled run gets them, and so does a run started by hand on a job with an enabled schedule; turn it on for an incremental job.
        With `False`, those runs get none of them, so [`FeatureGroup.read`][hsfs.feature_group.FeatureGroup.read] without a time range reads the whole feature group.
        A window passed with the run, as by [`Job.run`][hopsworks.job.Job.run] with `start_time` and `end_time`, still sets `HOPS_START_TIME` and `HOPS_END_TIME`, but with the setting off the run gets no `HOPS_LOGICAL_DATE`.
        A backfill window saved on the job reaches a run started by hand, as all three variables, whatever the setting.
        A re-run of an execution follows the setting as it is when the re-run starts.
        It applies to Python and Spark jobs; call [`Job.save`][hopsworks.job.Job.save] to apply a change.
        """
        if isinstance(self._config, dict):
            return self._config.get("timeWindowEnvVars") is True
        return False

    @time_window_env_vars.setter
    def time_window_env_vars(self, enabled: bool):
        if isinstance(self._config, dict):
            self._config["timeWindowEnvVars"] = enabled

    @public
    @property
    def job_type(self):
        """Type of the job."""
        return self._job_type

    @public
    @property
    def creator(self):
        """Creator of the job."""
        return self._creator

    @public
    @property
    def job_schedule(self):
        """Return the Job schedule."""
        return self._job_schedule

    @public
    @property
    def executions(self):
        """List of executions for the job."""
        return self._executions

    @public
    @property
    def href(self):
        """The URL of the job in Hopsworks UI, use `get_url` instead."""
        return self._href

    @public
    @usage._method_logger
    def run(
        self,
        args: str | None = None,
        await_termination: bool = True,
        *,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        logical_date: datetime | None = None,
        env_vars: dict[str, str] | None = None,
        resources: dict[str, Any] | None = None,
    ) -> Execution:
        """Run the job.

        Run the job, by default awaiting its completion, with the option of passing runtime arguments.

        Example (batch job):
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instances
            fg = fs.get_or_create_feature_group(...)

            # insert in to feature group
            job, _ = fg.insert(df, write_options={"start_offline_materialization": False})

            # run job
            execution = job.run()

            # True if job executed successfully
            print(execution.success)

            # Download logs
            out_log_path, err_log_path = execution.download_logs()
            ```

        Example (more resources for one run):
            ```python
            # This run gets 16 GB and a GPU; the cores, and everything else, stay the job's.
            # The job itself is not changed: the next plain run uses its own configuration.
            execution = job.run(resources={"resourceConfig": {"memory": 16384, "gpus": 1}})

            # A Spark job uses the names of its configuration. With dynamic allocation, the
            # default of a Spark job, the number of executors is set by its maximum
            execution = spark_job.run(
                resources={
                    "spark.executor.memory": 16384,
                    "spark.dynamicAllocation.maxExecutors": 8,
                }
            )

            # What the run was given; None for a run with the job's resources
            print(execution.resources)
            ```

        Example (Python App / Streamlit):
            ```python
            import hopsworks

            project = hopsworks.login()
            job_api = project.get_job_api()

            # Get default Python App configuration
            config = job_api.get_configuration("PYTHON_APP")
            config["appPath"] = "Resources/my_streamlit_app.py"

            # Create the job
            job = job_api.create_job("my_app", config)

            # Run - waits until the app is ready, then prints the App UI URL
            execution = job.run()

            # Access the Streamlit UI URL programmatically
            print(execution.app_url)

            # Stop the app
            execution.stop()

            # Delete the job
            job.delete()
            ```

        Parameters:
            args: Optional runtime arguments for the job.
            await_termination: Identifies if the client should wait for the job to complete.
                Ignored for Python App jobs which wait for RUNNING state instead.
            start_time:
                Optional. If set, injects `HOPS_START_TIME` (and `HOPS_END_TIME` if `end_time` is
                also set) as env vars on this one-shot execution. Useful for manual backfills
                without creating a schedule. Overrides any scheduler-computed value for this run.
            end_time:
                Optional. Paired with `start_time`; sets `HOPS_END_TIME` and also serves as the
                run's `data_interval_end` for reconciliation purposes.
            logical_date:
                Optional. If set, overrides the run's logical date (data interval start). Usually
                inferred from `start_time` / the schedule.
            env_vars:
                Optional dict of arbitrary env vars to inject into this execution. Values take
                precedence over anything with the same name from the job config or the scheduler.
            resources:
                Optional resources for this execution alone, as a partial job configuration: only
                the compute fields to change, under the names they have in the job configuration
                (see `job.config`). A field that is not given keeps the job's value, and the job
                is not modified. Python, Docker, ingestion and agent jobs take `resourceConfig`
                (`cores`, `memory`, `gpus`, `shmSize`, `diskGb`). Python, ingestion and agent jobs
                also take `hopsfsMountConfig` (`memory`, `cores`, `namenodeConnections`); a Docker
                job does not mount HopsFS, and an ingestion job on a cluster without the HopsFS CSI
                driver runs the mount inside its own container, so it takes `namenodeConnections`
                only. Spark jobs take `spark.driver.cores`, `spark.driver.memory`,
                `spark.executor.cores`, `spark.executor.memory`, `spark.executor.instances` and the
                `spark.dynamicAllocation.*` settings. `spark.executor.instances` applies to a job
                with static executors (`spark.dynamicAllocation.enabled` false, as every Spark job
                is on a cluster that queues Spark with Kueue); with dynamic allocation the number
                of executors follows `spark.dynamicAllocation.minExecutors` and `maxExecutors`.
                Ray jobs take `driverCores`, `driverMemory`, `driverGpus`, `workerCores`,
                `workerMemory`, `workerGpus`, `workerMinInstances`, `workerMaxInstances` and
                `hopsfsMountConfig`. Not available for Python Apps.

        Returns:
            The execution object for the submitted run.

        Raises:
            hopsworks.client.exceptions.JobExecutionException: If `await_termination` is `True` and the job finished with a failure status.
        """
        if self._is_materialization_running(args):
            return None
        print(f"Launching job: {self.name}")
        execution = self._execution_api._start(
            self,
            args=args,
            start_time=start_time,
            end_time=end_time,
            logical_date=logical_date,
            env_vars=env_vars,
            resources=resources,
        )
        if self._job_type == "PYTHON_APP":
            print("Python App started, waiting for it to become ready...")
            execution = self._execution_engine._wait_for_running(self, execution)
            if execution.app_url:
                print(f"App is running at:\n{execution.app_url}")
            else:
                print(
                    f"App started, you can follow the progress at \n{execution.get_url()}"
                )
        else:
            print(
                f"Job started successfully, you can follow the progress at \n{execution.get_url()}"
            )
            if await_termination:
                return self._execution_engine._wait_until_finished(self, execution)
        return execution

    @public
    def get_state(
        self,
    ) -> Literal[
        "UNDEFINED",
        "INITIALIZING",
        "INITIALIZATION_FAILED",
        "FINISHED",
        "RUNNING",
        "ACCEPTED",
        "FAILED",
        "KILLED",
        "NEW",
        "NEW_SAVING",
        "SUBMITTED",
        "AGGREGATING_LOGS",
        "FRAMEWORK_FAILURE",
        "STARTING_APP_MASTER",
        "APP_MASTER_START_FAILED",
        "GENERATING_SECURITY_MATERIAL",
        "CONVERTING_NOTEBOOK",
    ]:
        """Get the state of the job.

        Returns:
            The current state of the job.
            If no executions are found for the job, a warning is raised and it returns `UNDEFINED`.
        """
        last_execution = self._job_api.last_execution(self)
        if len(last_execution) != 1:
            raise JobException("No executions found for job")

        return last_execution[0].state

    @public
    def get_final_state(
        self,
    ) -> Literal[
        "UNDEFINED",
        "FINISHED",
        "FAILED",
        "KILLED",
        "FRAMEWORK_FAILURE",
        "APP_MASTER_START_FAILED",
        "INITIALIZATION_FAILED",
    ]:
        """Get the final state of the job.

        Returns:
            The final state of the job.
            `UNDEFINED` indicates that the job is still running.
        """
        last_execution = self._job_api.last_execution(self)
        if len(last_execution) != 1:
            raise JobException("No executions found for job")

        return last_execution[0].final_status

    @public
    def get_executions(self) -> list[Execution]:
        """Retrieves all executions for the job ordered by submission time.

        Returns:
            List of Execution objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._execution_api._get_all(self)

    @public
    @usage._method_logger
    def save(self) -> Job:
        """Save the job.

        This function should be called after changing a property such as the job configuration to save it persistently.

        ```python
        job.config['appPath'] = "Resources/my_app.py"
        job.save()
        ```

        Returns:
            The updated job object.
        """
        return self._job_api._update_job(self.name, self.config)

    @public
    @usage._method_logger
    def delete(self):
        """Delete the job.

        Danger: Potentially dangerous operation
            This operation deletes the job and all executions.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._job_api._delete(self)

    def _is_materialization_running(self, args: str) -> bool:
        if self.name.endswith("offline_fg_materialization") or self.name.endswith(
            "offline_fg_backfill"
        ):
            try:
                should_abort = self.get_final_state() == "UNDEFINED"
            except JobException as e:
                if "No executions found for job" in str(e):
                    should_abort = False
                else:
                    raise e
            if should_abort:
                warnings.warn(
                    "Materialization job is already running, aborting new execution."
                    "Please wait for the current execution to finish before triggering a new one."
                    "You can check the status of the current execution using `fg.materialization_job.get_state()`."
                    "or `fg.materialization_job.get_final_state()` or check it out in the Hopsworks UI."
                    f"at {self.get_url()}.\n"
                    f"Use fg.materialization_job.run(args={args}) to trigger the materialization job again.",
                    stacklevel=2,
                )
                return True
        return False

    def _wait_for_job(self, await_termination=True, timeout: float | None = None):
        # If the user passed the wait_for_job option consider it,
        # otherwise use the default True
        if await_termination:
            executions = self._job_api.last_execution(self)
            if len(executions) > 0:
                execution = executions[0]
            else:
                return
            self._execution_engine._wait_until_finished(
                job=self, execution=execution, timeout=timeout
            )

    @public
    def schedule(
        self,
        cron_expression: str,
        start_time: datetime = None,
        end_time: datetime = None,
        *,
        catchup: bool = False,
        max_active_runs: int = 1,
        start_time_offset_seconds: int | None = None,
        end_time_offset_seconds: int | None = None,
        skip_to_date: datetime = None,
        max_catchup_runs: int = None,
    ) -> JobSchedule:
        """Schedule the execution of the job.

        If a schedule for this job already exists, the method updates it.

        ```python
        # Defaults (None, None): HOPS_START_TIME = last execution time (= previous cron fire),
        # HOPS_END_TIME = current cron fire. Works on any cron — no per-schedule tuning needed.
        job.schedule(
            cron_expression="0 0 * ? * * *",
            start_time=datetime.now(tz=timezone.utc),
        )

        # Fixed 2-hour window ending at the cron fire (e.g. 08:00 → 10:00 at 10:00):
        job.schedule(
            cron_expression="0 0 * ? * * *",
            start_time_offset_seconds=-2 * 3600,   # HOPS_START_TIME = fire - 2h
            end_time_offset_seconds=0,             # HOPS_END_TIME   = fire
            catchup=True,              # replay all missed intervals on recovery
            max_active_runs=2,         # allow at most 2 concurrent runs
        )
        ```

        Parameters:
            cron_expression: The quartz cron expression.
            start_time:
                The schedule start time in UTC. If `None`, the current time is used.
                Can be in the past.
            end_time:
                The schedule end time in UTC. If `None`, runs indefinitely. Can be in the past.
            catchup:
                If True and the scheduler missed fires (outage, etc.), create one execution per
                missed interval on recovery. If False (default), only create the most recent.
            max_active_runs:
                Upper bound on concurrent executions for this job. Default 1.
            start_time_offset_seconds:
                Controls `HOPS_START_TIME`. Three modes:

                - `None` (default) — use the previous cron fire (last execution time). Adapts
                  to any cron naturally.
                - `int` — `HOPS_START_TIME = cron_fire + seconds`. Negative values look
                  backwards from the fire; positive look forward.
            end_time_offset_seconds:
                Controls `HOPS_END_TIME`. Three modes:

                - `None` (default) — use the cron fire time (`HOPS_END_TIME = cron_fire`).
                - `int` — `HOPS_END_TIME = cron_fire + seconds`.
            skip_to_date:
                If set, reconciliation skips every missed interval strictly before this date.
            max_catchup_runs:
                Upper bound on missed intervals created during reconciliation (keeps most recent).

        Returns:
            The schedule of the job.
        """
        job_schedule = JobSchedule(
            id=self._job_schedule.id if self._job_schedule else None,
            start_date_time=start_time if start_time else datetime.now(tz=timezone.utc),
            cron_expression=cron_expression,
            end_date_time=end_time,
            enabled=True,
            catchup=catchup,
            max_active_runs=max_active_runs,
            start_time_offset_seconds=start_time_offset_seconds,
            end_time_offset_seconds=end_time_offset_seconds,
            skip_to_date=skip_to_date,
            max_catchup_runs=max_catchup_runs,
        )
        self._job_schedule = self._job_api._schedule_job(
            self._name, job_schedule.to_dict()
        )
        return self._job_schedule

    @public
    @usage._method_logger
    def unschedule(self):
        """Unschedule the exceution of a Job."""
        self._job_api._delete_schedule_job(self._name)
        self._job_schedule = None

    @public
    @usage._method_logger
    def resume_schedule(self):
        """Resumes the schedule of a Job execution."""
        if self._job_schedule is None:
            raise JobException("No schedule found for job")

        job_schedule = JobSchedule(
            id=self._job_schedule.id,
            start_date_time=self._job_schedule.start_date_time,
            cron_expression=self._job_schedule.cron_expression,
            end_date_time=self._job_schedule.end_date_time,
            enabled=True,
        )
        return self._update_schedule(job_schedule)

    @public
    @usage._method_logger
    def pause_schedule(self):
        """Pauses the schedule of a Job execution."""
        if self._job_schedule is None:
            raise JobException("No schedule found for job")

        job_schedule = JobSchedule(
            id=self._job_schedule.id,
            start_date_time=self._job_schedule.start_date_time,
            cron_expression=self._job_schedule.cron_expression,
            end_date_time=self._job_schedule.end_date_time,
            enabled=False,
        )
        return self._update_schedule(job_schedule)

    @public
    @usage._method_logger
    def get_alerts(self) -> list[alert.JobAlert]:
        """Get all alerts for the job.

        Returns:
            List of JobAlert objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._alerts_api.get_job_alerts(self._name)

    @public
    @usage._method_logger
    def get_alert(self, alert_id: int) -> alert.JobAlert:
        """Get an alert for the job by ID.

        Parameters:
            alert_id: ID of the alert.

        Returns:
            The JobAlert object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._alerts_api.get_job_alert(self._name, alert_id)

    @public
    @usage._method_logger
    def create_alert(
        self,
        receiver: str,
        status: Literal["long_running", "failed", "finished", "killed"],
        severity: Literal["critical", "warning", "info"],
    ) -> alert.JobAlert:
        """Create an alert for the job.

        ```python
        # Create alert for the job
        job.create_alert(
            receiver="email",
            status="failed",
            severity="critical"
        )
        ```

        Parameters:
            receiver: The receiver of the alert.
            status: The status of the alert.
            severity: The severity of the alert.

        Returns:
            The created JobAlert object.

        Raises:
            ValueError: If `status` or `severity` is not valid.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._alerts_api.create_job_alert(self._name, receiver, status, severity)

    def _update_schedule(self, job_schedule):
        self._job_schedule = self._job_api.create_or_update_schedule_job(
            self._name, job_schedule.to_dict()
        )
        return self._job_schedule

    @public
    @usage._method_logger
    def add_tag(self, name: str, value: Any) -> None:
        """Attach a tag to the job.

        A tag consists of a name-value pair.
        Tag names are unique identifiers across the whole cluster.
        The value of a tag can be any valid json - primitives, arrays or json objects.

        ```python
        job.add_tag(name="example_tag", value="42")
        ```

        Parameters:
            name: Name of the tag to be added.
            value: Value of the tag to be added.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._job_api._add_tag(self, name, value)

    @public
    @usage._method_logger
    def delete_tag(self, name: str) -> None:
        """Delete a tag attached to the job.

        Parameters:
            name: Name of the tag to be removed.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._job_api._delete_tag(self, name)

    @public
    def get_tag(self, name: str) -> Any | None:
        """Get the value of a tag attached to the job.

        Parameters:
            name: Name of the tag to get.

        Returns:
            Tag value or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._job_api._get_tag(self, name)

    @public
    def get_tags(self) -> dict[str, Any]:
        """Retrieve all tags attached to the job.

        Returns:
            Dictionary of tag names and values.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._job_api._get_tags(self)

    @public
    def get_tag_metadata(self, name: str) -> tag.Tag | None:
        """Get a tag with its metadata, including the time it was attached.

        Unlike [`Job.get_tag`][hopsworks.job.Job.get_tag], which returns only the tag's value, this returns the [`Tag`][hopsworks.tag.Tag] object, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Parameters:
            name: Name of the tag to get.

        Returns:
            The tag object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._job_api._get_tags_metadata(self, name).get(name)

    @public
    def get_tags_metadata(self) -> dict[str, tag.Tag]:
        """Retrieve all tags attached to the job, with their metadata.

        Unlike [`Job.get_tags`][hopsworks.job.Job.get_tags], which returns only the tag values, this keeps the [`Tag`][hopsworks.tag.Tag] objects, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Returns:
            Dictionary of tag names to tag objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._job_api._get_tags_metadata(self)

    def json(self) -> str:
        return json.dumps(self, cls=util.Encoder)

    def __str__(self) -> str:
        return self.json()

    def __repr__(self) -> str:
        return f"Job({self._name!r}, {self._job_type!r})"

    @public
    def get_url(self):
        """Get url to the job in Hopsworks."""
        _client = client._get_instance()
        path = "/p/" + str(_client._project_id) + "/jobs/named/" + self.name
        return util._get_hostname_replaced_url(path)
