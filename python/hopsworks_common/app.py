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

from __future__ import annotations

import json
import logging
import time
import urllib.parse

import humps
from hopsworks_apigen import public
from hopsworks_common import client, usage, util
from hopsworks_common.client.exceptions import JobExecutionException
from hopsworks_common.core import app_api


_logger = logging.getLogger(__name__)

SERVING_POLL_INTERVAL = 3.0
SERVING_TIMEOUT = 600.0

# Terminal failure states reported by the backend (mirrors JobState.getFinalStates()).
# Image-pull and pod-scheduling failures surface as INITIALIZATION_FAILED or
# APP_MASTER_START_FAILED, not FAILED, so all must be checked to fail fast.
_FAILED_STATES = frozenset(
    {
        "FAILED",
        "KILLED",
        "FRAMEWORK_FAILURE",
        "APP_MASTER_START_FAILED",
        "INITIALIZATION_FAILED",
        "SUBMISSION_FAILED",
    }
)

# Every state an app's execution ends in (JobState.isFinalState()), and the app's own STOPPED.
_FINAL_STATES = _FAILED_STATES | {"FINISHED", "COMPLETED", "SUCCEEDED", "STOPPED"}


@public("hopsworks.app.App")
class App:
    """Represents a Hopsworks Python App."""

    def __init__(
        self,
        job_id=None,
        name=None,
        state=None,
        final_status=None,
        serving=None,
        app_url=None,
        app_path=None,
        execution_id=None,
        execution_start=None,
        creator=None,
        creator_firstname=None,
        creator_lastname=None,
        environment_name=None,
        cpu_usage=None,
        memory_usage=None,
        cpu_requested=None,
        memory_requested=None,
        description=None,
        app_kind=None,
        app_port=None,
        entrypoint_command=None,
        git_url=None,
        git_provider=None,
        git_branch=None,
        git_auto_redeploy=None,
        latest_commit=None,
        latest_branch=None,
        entrypoint_script=None,
        app_base_path=None,
        proxy_path_mode=None,
        readiness_probe_path=None,
        public_access=None,
        public_token=None,
        db_access=None,
        managed_db=None,
        table_prefix=None,
        table_count=None,
        idle_scale_to_zero=None,
        idle_cooldown_seconds=None,
        cold_start_timeout_seconds=None,
        agent_deployment_id=None,
        agent_chat_app=None,
        llm: dict[str, str] | None = None,
        sign_identity=None,
        semantic_access=None,
        agent_tracing=None,
        **kwargs,
    ):
        self._job_id = job_id
        self._name = name
        self._state = state
        self._final_status = final_status
        self._serving = serving or False
        self._app_url = app_url
        self._app_path = app_path
        self._execution_id = execution_id
        self._execution_start = execution_start
        self._creator = creator
        self._creator_firstname = creator_firstname
        self._creator_lastname = creator_lastname
        self._environment_name = environment_name
        self._cpu_usage = cpu_usage
        self._memory_usage = memory_usage
        self._cpu_requested = cpu_requested
        self._memory_requested = memory_requested
        self._description = description
        self._app_kind = app_kind
        self._app_port = app_port
        self._entrypoint_command = entrypoint_command
        self._git_url = git_url
        self._git_provider = git_provider
        self._git_branch = git_branch
        self._git_auto_redeploy = bool(git_auto_redeploy)
        self._latest_commit = latest_commit
        self._latest_branch = latest_branch
        self._entrypoint_script = entrypoint_script
        self._app_base_path = app_base_path
        self._proxy_path_mode = proxy_path_mode
        self._readiness_probe_path = readiness_probe_path
        self._public_access = public_access or False
        self._public_token = public_token
        # Backend default is True; None only happens for responses from older servers.
        self._db_access = True if db_access is None else bool(db_access)
        self._managed_db = bool(managed_db)
        self._table_prefix = table_prefix
        self._table_count = table_count or 0
        self._idle_scale_to_zero = bool(idle_scale_to_zero)
        self._idle_cooldown_seconds = idle_cooldown_seconds
        self._cold_start_timeout_seconds = cold_start_timeout_seconds
        self._agent_deployment_id = agent_deployment_id
        self._agent_chat_app = bool(agent_chat_app)
        self._agent_tracing = bool(agent_tracing)
        self._llm = llm
        # Envoy traffic monitoring, {"enabled": ..., "routes": [{"path": ..., "match_type": ...}]}; None from older servers.
        # The backend's field arrives through kwargs, which keeps the constructor's signature unchanged.
        self._monitoring_config = kwargs.get("monitoring_config")
        # As above; None from older servers.
        self._host_name = kwargs.get("host_name")
        self._app_host = kwargs.get("app_host")
        self._sign_identity = bool(sign_identity)
        self._semantic_access = bool(semantic_access)
        # Runtime env-var override; set by AppApi.create_app() and applied on run().
        # Not part of the persisted app config — the backend has no field for it.
        self._env_vars: dict[str, str] | None = None

        self._app_api = app_api.AppApi()

    @classmethod
    def from_response_json(cls, json_dict):
        if json_dict:
            json_decamelized = humps.decamelize(json_dict)
            return cls(**json_decamelized)
        return None

    @classmethod
    def from_response_json_list(cls, json_list):
        if isinstance(json_list, dict):
            json_decamelized = humps.decamelize(json_list)
            json_list = json_decamelized.get("items") or []
        if json_list and isinstance(json_list, list):
            return [cls.from_response_json(item) for item in json_list]
        return []

    @public
    @property
    def name(self) -> str:
        """Name of the app."""
        return self._name

    @public
    @property
    def state(self) -> str:
        """Current state of the app (RUNNING, IDLE, KILLED, FAILED, STOPPED, etc.).

        `IDLE` is an app that scales to zero when idle and has no pod right now; opening it wakes it.
        """
        return self._state

    @public
    @property
    def serving(self) -> bool:
        """Whether the app is serving (Streamlit health check passed)."""
        return self._serving

    @public
    @property
    def app_url(self) -> str | None:
        """URL to the app, or None while it is not serving.

        An app that scales to zero when idle keeps its URL in the `IDLE` state: a request to it is what wakes it.

        Example:
            ```python
            apps = project.get_app_api()
            app = apps.get_app("my_dashboard")
            if app.serving:
                print(app.app_url)
            ```
        """
        if (self._serving or self._state == "IDLE") and self._app_url:
            return util._get_app_proxy_url(self._app_url)
        return None

    @public
    @property
    def app_path(self) -> str | None:
        """Path to the app file in HopsFS."""
        return self._app_path

    @public
    @property
    def app_kind(self) -> str | None:
        """Configured app kind."""
        return self._app_kind

    @public
    @property
    def app_port(self) -> int | None:
        """Configured app port."""
        return self._app_port

    @public
    @property
    def entrypoint_command(self) -> str | None:
        """Configured startup command."""
        return self._entrypoint_command

    @public
    @property
    def description(self) -> str | None:
        """App description."""
        return self._description

    @public
    @property
    def git_url(self) -> str | None:
        """Configured Git repository URL."""
        return self._git_url

    @public
    @property
    def git_provider(self) -> str | None:
        """Configured Git provider."""
        return self._git_provider

    @public
    @property
    def git_branch(self) -> str | None:
        """Configured Git branch."""
        return self._git_branch

    @public
    @property
    def git_auto_redeploy(self) -> bool:
        """Whether the app is rolled to the branch HEAD when a new commit is pushed."""
        return self._git_auto_redeploy

    @public
    @property
    def latest_commit(self) -> str | None:
        """Latest deployed Git commit."""
        return self._latest_commit

    @public
    @property
    def latest_branch(self) -> str | None:
        """Branch the running clone resolved to.

        Only set when no branch was configured, in which case this is the
        repository's default branch that the app actually checked out.
        """
        return self._latest_branch

    @public
    @property
    def entrypoint_script(self) -> str | None:
        """Configured Git-backed Streamlit entrypoint script."""
        return self._entrypoint_script

    @public
    @property
    def app_base_path(self) -> str | None:
        """Configured app base path."""
        return self._app_base_path

    @public
    @property
    def proxy_path_mode(self) -> str | None:
        """ROOT when the proxy strips the browser mount before the app sees a request, PREFIX when it forwards it."""
        return self._proxy_path_mode

    @public
    @property
    def readiness_probe_path(self) -> str | None:
        """Configured readiness probe path."""
        return self._readiness_probe_path

    @public
    @property
    def execution_id(self) -> int | None:
        """ID of the current/latest execution."""
        return self._execution_id

    @public
    @property
    def environment_name(self) -> str | None:
        """Python environment name."""
        return self._environment_name

    @public
    @property
    def cpu_requested(self) -> str | None:
        """Requested CPU cores."""
        return self._cpu_requested

    @public
    @property
    def memory_requested(self) -> str | None:
        """Requested memory."""
        return self._memory_requested

    @public
    @usage._method_logger
    def run(self, await_serving: bool = True) -> App:
        """Start the app.

        Example:
            ```python
            apps = project.get_app_api()
            app = apps.get_app("my_dashboard")
            app.run()
            print(app.app_url)
            ```

        Parameters:
            await_serving: If True, wait until the app is serving before returning.

        Returns:
            Self, with updated state.

        Raises:
            hopsworks.client.exceptions.JobExecutionException: If the app fails to start or the serving timeout is exceeded.
        """
        _logger.info("Starting app: %s", self._name)
        if self._env_vars:
            self._app_api._start(self._name, env_vars=self._env_vars)
        else:
            self._app_api._start(self._name)

        if await_serving:
            _logger.info("Waiting for app to become ready...")
            return self._wait_for_serving()

        return self._refresh()

    @public
    @usage._method_logger
    def redeploy(self, await_serving: bool = True) -> App:
        """Redeploy the app by rolling its Kubernetes deployment.

        This stops the current running execution and starts a new one using the
        same app configuration and runtime parameters.

        Parameters:
            await_serving: If True, wait until the app is serving before returning.

        Returns:
            Self, with updated state.
        """
        _logger.info("Redeploying app: %s", self._name)
        self._app_api._redeploy(self._name)

        if await_serving:
            _logger.info("Waiting for app to become ready after redeploy...")
            return self._wait_for_serving()

        return self._refresh()

    @public
    @property
    def public_access(self) -> bool:
        """Whether the app is publicly accessible without a Hopsworks login."""
        return self._public_access

    @public
    @property
    def db_access(self) -> bool:
        """Whether the app gets access to the project's online feature store database.

        When True, the database is created on demand when the app starts and the
        `MYSQL_*` connection environment variables are injected into the app container.
        Trino access to the offline tables (`TRINO_*`) does not depend on this flag.
        """
        return self._db_access

    @public
    @property
    def managed_db(self) -> bool:
        """Whether the app owns a registered set of tables in the project's online database.

        Such an app connects as its own database user, which can read the project database but can only create and write tables registered with `register_table`.
        Apps created before table registration existed connect as the user who started them and have no registered tables.
        """
        return self._managed_db

    @public
    @property
    def table_prefix(self) -> str | None:
        """The prefix every table of the app must start with, for example `app_reviews__`; `None` when `managed_db` is False."""
        return self._table_prefix

    @public
    @property
    def table_count(self) -> int:
        """How many tables the app has registered."""
        return self._table_count

    @public
    @property
    def idle_scale_to_zero(self) -> bool:
        """Whether the app scales to zero when idle.

        The pod goes away once no request has been in flight for `idle_cooldown_seconds`, the app shows the `IDLE` state, and the next request brings the pod back, held for up to `cold_start_timeout_seconds`.
        """
        return self._idle_scale_to_zero

    @public
    @property
    def idle_cooldown_seconds(self) -> int | None:
        """Seconds without a request before the app scales to zero, when `idle_scale_to_zero` is set."""
        return self._idle_cooldown_seconds

    @public
    @property
    def cold_start_timeout_seconds(self) -> int | None:
        """Seconds the first request waits for the app to wake, when `idle_scale_to_zero` is set."""
        return self._cold_start_timeout_seconds

    @public
    @property
    def agent_deployment_id(self) -> int | None:
        """The id of the agent deployment the app reaches, if it was created with `agent=` or is an agent's chat app; None otherwise."""
        return self._agent_deployment_id

    @public
    @property
    def llm(self) -> dict[str, str] | None:
        """The model of the project's LLM gateway that code in the app gets by default, as `{"source": ..., "id": ...}`; `None` when the app follows the project default model."""
        return self._llm

    @public
    @property
    def agent_tracing(self) -> bool:
        """Whether the spans of the app's agent are kept in the project's agent trace feature groups, see [`AppApi.create_app`][hopsworks.core.app_api.AppApi.create_app]."""
        return self._agent_tracing

    @public
    @property
    def agent_chat_app(self) -> bool:
        """Whether the app is an agent's own chat app (`Agent.create_chat_app()`), as opposed to an app of your own that reaches an agent."""
        return self._agent_chat_app

    @public
    @property
    def sign_identity(self) -> bool:
        """Whether the proxy signs the name of the project member behind each request it forwards to the app (`AppApi.create_app(sign_identity=True)`).

        An app that reaches an agent is signed whatever this says.
        """
        return self._sign_identity

    @public
    @property
    def semantic_access(self) -> bool:
        """Whether the app queries the semantic layer as the project member behind each request (`AppApi.create_app(semantic_access=True)`).

        The proxy then adds the member's token to the request as `X-Hopsworks-User-Token`.
        Only a Data owner of the project can turn it on.
        """
        return self._semantic_access

    @public
    @property
    def public_url(self) -> str | None:
        """Public share URL.

        None when the app is not public, or when the caller is not a data owner
        (only data owners receive the share token from the backend).
        """
        return self._build_public_url(self._public_token)

    def _build_public_url(self, token: str | None) -> str | None:
        if not token:
            return None
        _client = client._get_instance()
        project = urllib.parse.quote(_client._project_name, safe="")
        name = urllib.parse.quote(self._name, safe="")
        # On the public host, as `app_url` is: this is the link given to people outside Hopsworks.
        return util._get_app_proxy_url(
            "pythonapp/"
            + project
            + "/"
            + name
            + "/__public?t="
            + urllib.parse.quote(token, safe="")
        )

    @public
    @usage._method_logger
    def register_table(self, name: str) -> str:
        """Reserve a table name for the app in the project's online database, without creating the table.

        The app's database user is granted the registered table only, and the table is dropped when the app is deleted.
        [`create_table`][hopsworks_common.app.App.create_table] registers the table too, so most apps only call that.
        Registering a table the app already owns does nothing, so it is safe on every start.

        Parameters:
            name: The table name, with or without the app's `table_prefix`; the prefix is added when missing.

        Returns:
            The full table name to use in SQL.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the name is not lowercase `a-z`, `0-9` and `_`, is longer than 64 characters with the prefix, already exists as another table, or belongs to another app, or if the app does not register tables (`managed_db` is False).
        """
        registered = self._app_api._register_table(
            self._name, self._full_table_name(name)
        )
        return registered["name"]

    def _full_table_name(self, name: str) -> str:
        if self._table_prefix is None or name.startswith(self._table_prefix):
            return name
        return self._table_prefix + name

    @public
    @usage._method_logger
    def create_table(self, name: str, definition: str, in_memory: bool = False) -> str:
        """Create a table of the app in the project's online database, stored on disk in RonDB or, with `in_memory`, in memory.

        The app's database user cannot create or alter tables, so Hopsworks runs the `CREATE TABLE`, registering the table first.
        Hopsworks sets the engine and the storage of the table, and `in_memory` is the only way to choose between the two storages.
        An on-disk table keeps its primary-key and other indexed columns in memory and its other columns in the RonDB tablespace, of which it holds a whole extent (16 MiB in a default installation) for every partition that has a row, so it fits a table that grows.
        An in-memory table keeps every column in RonDB memory, which all projects share and the project's RonDB quota bounds, so it fits a small operational table.
        Creating a table that exists does nothing, so it is safe on every start.
        Such a table keeps the storage it was created with, whatever `in_memory` says.

        ```python
        notes = app.create_table("notes", "id BIGINT AUTO_INCREMENT PRIMARY KEY, note TEXT")
        settings = app.create_table(
            "settings", "name VARCHAR(100) PRIMARY KEY, value TEXT", in_memory=True
        )
        ```

        Note: Hopsworks versions without in-memory app tables
            A Hopsworks version before 5.3 ignores `in_memory` and creates the table on disk.
            Read where a table is stored from `in_memory` of [`get_table`][hopsworks_common.app.App.get_table], which such a version leaves out.

        Parameters:
            name: The table name, with or without the app's `table_prefix`; the prefix is added when missing.
            definition: The columns and indexes, as written inside the parentheses of `CREATE TABLE`.
            in_memory: Whether to keep every column of the table in RonDB memory instead of the non-indexed ones on disk.

        Returns:
            The full table name to use in SQL.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the name is refused as by [`register_table`][hopsworks_common.app.App.register_table], if the definition sets an engine, tablespace or storage, if the database refuses the definition, or if an on-disk table is asked for and RonDB has no tablespace.
        """
        table_name = self._full_table_name(name)
        created = self._app_api._register_table(
            self._name, table_name, definition, in_memory=in_memory
        )
        return created["name"]

    @public
    @usage._method_logger
    def alter_table(self, name: str, alteration: str) -> None:
        """Change a table of the app, for example to add a column; the table keeps its storage, on disk or in memory.

        ```python
        app.alter_table("notes", "ADD COLUMN score DOUBLE")
        ```

        Parameters:
            name: The table name, with or without the app's `table_prefix`.
            alteration: What follows `ALTER TABLE <name>`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the app does not own the table, if the alteration sets an engine, tablespace or storage, or if the database refuses it.
        """
        self._app_api._alter_table(self._name, self._full_table_name(name), alteration)

    @public
    @usage._method_logger
    def get_tables(self) -> list[dict]:
        """List the tables the app registered.

        Returns:
            One dict per table with `name`, `registered`, `created` (False until the table is created), `rows` (an estimate) and, for a created table, where it is stored: `on_disk` is True for a table with its non-indexed columns on disk, `in_memory` for one with every column in RonDB memory.
            `onDisk` repeats `on_disk` under the name earlier versions of this method returned it.
        """
        tables = humps.decamelize(self._app_api._get_tables(self._name))
        for table in tables:
            if "on_disk" in table:
                table["onDisk"] = table["on_disk"]
        return tables

    @public
    @usage._method_logger
    def get_table(self, name: str) -> dict:
        """Get a registered table with its columns.

        Parameters:
            name: The full table name.

        Returns:
            The table dict of `get_tables` plus `columns`, each with `name`, `type`, `nullable`, `primary`, `default_value` and `on_disk`, which is False for the indexed columns of an on-disk table and for every column of an in-memory one.
        """
        return humps.decamelize(self._app_api._get_table(self._name, name))

    @public
    @usage._method_logger
    def preview_table(self, name: str, limit: int = 20) -> dict:
        """Read the first rows of a registered table.

        Parameters:
            name: The full table name.
            limit: How many rows, at most 100.

        Returns:
            A dict with `columns`, the column names, and `rows`, a list of rows whose values are strings or `None`.
        """
        return self._app_api._preview_table(self._name, name, limit)

    @public
    @usage._method_logger
    def make_public(self) -> str | None:
        """Make this app reachable without a Hopsworks login.

        Returns:
            `str`. The share URL to give out.

        Danger:
            Anyone with the link can use the app with the app's own credentials,
            data access, and secrets.
            This is not read-only access.
            Only data owners can enable it, and only when the administrator allows public apps.
        """
        _logger.info("Making app public: %s", self._name)
        response = self._app_api._set_public(self._name, True)
        self._public_access = True
        self._public_token = response.get("publicToken") if response else None
        return self.public_url

    @public
    @usage._method_logger
    def make_private(self) -> None:
        """Revoke public access.

        Every outstanding public link stops working immediately.
        """
        _logger.info("Making app private: %s", self._name)
        self._app_api._set_public(self._name, False)
        self._public_access = False
        self._public_token = None

    @public
    @property
    def host_name(self) -> str | None:
        """The name chosen for the app's host with [`App.set_host_name`][hopsworks.app.App.set_host_name], or None."""
        return self._host_name

    @public
    @property
    def app_host(self) -> str | None:
        """The host the app is served on, None on a cluster that serves apps on the Hopsworks host."""
        return self._app_host

    @public
    @usage._method_logger
    def set_host_name(self, host_name: str | None) -> None:
        """Choose the name of the app's host, or go back to the default one.

        Without a name, the app's host is `a-<job id>` under the apps domain of the cluster.
        Links to the app keep working after a change, but people who have it open must reload it.

        The previous name stays reserved for this project, so another app of the project can take it.

        ```python
        app.set_host_name("sales-dashboard")
        print(app.app_host)  # sales-dashboard.apps.example.com
        ```

        Parameters:
            host_name:
                3 to 63 lowercase letters, digits and single hyphens, starting with a letter and not ending with a hyphen, unique in the cluster.
                None goes back to the default host.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the name is invalid, reserved or taken, if you are not a data owner, or if the cluster has no domain for apps.
        """
        response = self._app_api._set_host(self._name, host_name) or {}
        self._host_name = response.get("hostName")
        self._app_host = response.get("appHost")

    @public
    @usage._method_logger
    def stop(self) -> App:
        """Stop the app.

        Returns:
            Self, with updated state.
        """
        if not self._execution_id:
            _logger.info("App is not running.")
            return self
        _logger.info("Stopping app: %s", self._name)
        self._app_api._stop(self._name, self._execution_id)
        # Poll until the state is final
        elapsed = 0.0
        while elapsed < 30.0:
            self._refresh()
            if self._state in ("KILLED", "STOPPED", "FAILED", "FINISHED"):
                return self
            time.sleep(SERVING_POLL_INTERVAL)
            elapsed += SERVING_POLL_INTERVAL
        _logger.warning("Timed out waiting for app to stop.")
        return self._refresh()

    @public
    @usage._method_logger
    def delete(self):
        """Delete the app entirely.

        This stops the app if running and removes the job configuration.
        Another app created under the same name since this one was read is kept, and the delete fails as not found.
        """
        _logger.info("Deleting app: %s", self._name)
        self._app_api._delete(self._name, self._job_id)

    @public
    @usage._method_logger
    def get_logs(self) -> dict[str, str]:
        """Get the logs of the latest app execution.

        While the app is running, this reads the log of its pod, as the live log view of the Hopsworks UI does: the last 1000 lines, with stdout and stderr interleaved as the container wrote them, returned under `stdout`.
        Once the app has stopped, it returns the stdout and stderr files archived for the execution.
        The app is read again from Hopsworks first, so the logs are those of its latest execution in its current state, whenever this object was fetched.

        Example:
            ```python
            app = project.get_app_api().get_app("my_dashboard")
            app.redeploy()
            print(app.get_logs()["stdout"])
            ```

        Returns:
            Dictionary with `stdout` and `stderr` log content.
            Both are empty while the app has no pod yet, as when it is starting or scaled to zero.

        Raises:
            hopsworks.client.exceptions.JobExecutionException: If the app no longer exists or has no execution, or it is running and the log of its pod cannot be read.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when retrieving logs.
        """
        # Whatever this object last saw: the app may have been started, stopped or restarted since.
        # One reading of it serves the whole call, also when another call refreshes this object meanwhile.
        current = self._read_again()
        self._update_from(current)
        state, execution_id = current._state, current._execution_id
        if not execution_id:
            raise JobExecutionException(
                f"Cannot get logs for app {self._name!r}: no execution is available."
            )
        if state in _FINAL_STATES:
            # Not the pod: it outlives the execution while it terminates, and holds one stream.
            return self._get_archived_logs(execution_id)

        pod_log = self._app_api._get_pod_log(self._name, execution_id)
        if pod_log.available:
            return {"stdout": pod_log.log or "", "stderr": ""}
        if pod_log.status == "WAITING_FOR_POD":
            _logger.info(
                "No logs to read for app %s yet: %s",
                self._name,
                pod_log.message or "waiting for its pod to start.",
            )
            return {"stdout": "", "stderr": ""}

        # The pod cannot be read: the execution may have ended since its state was read.
        current = self._read_again()
        self._update_from(current)
        if current._state in _FINAL_STATES and current._execution_id:
            return self._get_archived_logs(current._execution_id)
        raise JobExecutionException(
            f"Cannot read the logs of running app {self._name!r} from its pod: "
            f"{pod_log.message or pod_log.status}"
        )

    def _get_archived_logs(self, execution_id: int) -> dict[str, str]:
        """The stdout and stderr files archived for one execution of the app, which exist once it has stopped."""
        stdout = self._app_api._get_log(self._name, execution_id, "out") or {}
        stderr = self._app_api._get_log(self._name, execution_id, "err") or {}
        return {
            "stdout": stdout.get("log") or "",
            "stderr": stderr.get("log") or "",
        }

    @public
    def get_url(self) -> str:
        """Get URL to view the app in Hopsworks UI.

        Returns:
            The URL to the app page in the Hopsworks UI.
        """
        _client = client._get_instance()
        return util._get_hostname_replaced_url(
            "/p/" + str(_client._project_id) + "/apps"
        )

    def _refresh(self) -> App:
        """Re-fetch app state from the backend."""
        return self._update_from(self._read_again())

    def _read_again(self) -> App:
        """The app as the backend has it now, read into a new object."""
        updated = self._app_api.get_app(self._name)
        if updated is None:
            raise JobExecutionException(
                f"App {self._name!r} does not exist anymore; it was deleted."
            )
        return updated

    def _update_from(self, updated: App) -> App:
        """Take the state of `updated`, another reading of this app."""
        self._state = updated._state
        self._final_status = updated._final_status
        self._serving = updated._serving
        self._app_url = updated._app_url
        self._app_path = updated._app_path
        self._execution_id = updated._execution_id
        self._execution_start = updated._execution_start
        self._creator = updated._creator
        self._creator_firstname = updated._creator_firstname
        self._creator_lastname = updated._creator_lastname
        self._environment_name = updated._environment_name
        self._cpu_usage = updated._cpu_usage
        self._memory_usage = updated._memory_usage
        self._cpu_requested = updated._cpu_requested
        self._memory_requested = updated._memory_requested
        self._description = updated._description
        self._app_kind = updated._app_kind
        self._app_port = updated._app_port
        self._entrypoint_command = updated._entrypoint_command
        self._git_url = updated._git_url
        self._git_provider = updated._git_provider
        self._git_branch = updated._git_branch
        self._git_auto_redeploy = updated._git_auto_redeploy
        self._latest_commit = updated._latest_commit
        self._latest_branch = updated._latest_branch
        self._entrypoint_script = updated._entrypoint_script
        self._public_access = updated._public_access
        self._public_token = updated._public_token
        self._host_name = updated._host_name
        self._app_host = updated._app_host
        self._db_access = updated._db_access
        self._managed_db = updated._managed_db
        self._table_prefix = updated._table_prefix
        self._table_count = updated._table_count
        self._idle_scale_to_zero = updated._idle_scale_to_zero
        self._idle_cooldown_seconds = updated._idle_cooldown_seconds
        self._cold_start_timeout_seconds = updated._cold_start_timeout_seconds
        self._llm = updated._llm
        self._agent_deployment_id = updated._agent_deployment_id
        self._agent_chat_app = updated._agent_chat_app
        self._agent_tracing = updated._agent_tracing
        self._sign_identity = updated._sign_identity
        self._semantic_access = updated._semantic_access
        return self

    def _wait_for_serving(self) -> App:
        """Poll until the app reaches Serving state or fails.

        Raises:
            hopsworks.client.exceptions.JobExecutionException: If the app reaches an error state or the serving timeout is exceeded.
        """
        elapsed = 0.0
        while elapsed < SERVING_TIMEOUT:
            self._refresh()
            if self._serving:
                if self.app_url:
                    _logger.info("App is serving at:\n%s", self.app_url)
                return self
            if self._state in _FAILED_STATES:
                raise JobExecutionException(
                    f"App failed to start. State: {self._state}"
                )
            _logger.info("Waiting for app to start. Current state: %s", self._state)
            time.sleep(SERVING_POLL_INTERVAL)
            elapsed += SERVING_POLL_INTERVAL

        raise JobExecutionException(
            f"Timed out waiting for app to reach Serving state after {SERVING_TIMEOUT}s. "
            f"Current state: {self._state}"
        )

    def json(self):
        return json.dumps(self, cls=util.Encoder)

    def __str__(self):
        return f"App({self._name!r}, state={self._state!r}, serving={self._serving!r})"

    def __repr__(self):
        return self.__str__()
