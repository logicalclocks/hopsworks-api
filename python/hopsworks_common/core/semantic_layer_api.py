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
"""Hopsworks Semantic Layer client.

Semantic projects and their builds live on the Hopsworks REST API.
Discovery and queries go to the semantic gateway with the same credential and TLS settings as the Hopsworks client: at `/semantic-layer/v2` on the Hopsworks host from outside the cluster, and at the gateway's consul name from inside it.
A request made for a project member, with that member's token, carries the token instead of the client's credential.
"""

from __future__ import annotations

import datetime
import json
import logging
import os
import random
import re
import time
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlparse

import requests
from hopsworks_apigen import public
from hopsworks_common import client, decorators, semantic_layer, tag, usage
from hopsworks_common.client import auth
from hopsworks_common.client.exceptions import RestAPIError, SemanticLayerException
from hopsworks_common.core import job_api
from hopsworks_common.core.variable_api import VariableApi
from hopsworks_common.decorators import _uses_pyarrow


if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    import pyarrow as pa
    from hopsworks_common import execution, project


_logger = logging.getLogger(__name__)

# Overrides the gateway address, as `https://<host>:<port>`, for a cluster that exposes it elsewhere.
_GATEWAY_URL_ENV = "HOPSWORKS_SEMANTIC_LAYER_URL"
_GATEWAY_SERVICE_NAME = "semantic-gateway.service"
_GATEWAY_PORT = 18443
_GATEWAY_PATH = "semantic-layer/v2"
_JSON = "application/json"
_YAML = "application/yaml"
_TEXT = "text/plain"
# What a definition file may be: MetricFlow YAML, a saved query, or a page.
_FILE_EXTENSIONS = (".yml", ".yaml", ".sql", ".md")
_PRECONDITION_FAILED = 412
# The most query history records the control plane answers in one page.
_HISTORY_PAGE = 1000
_ARROW_STREAM = "application/vnd.apache.arrow.stream"
# The end-of-stream marker of the Arrow IPC streaming format, which only a complete stream ends with.
_ARROW_END_OF_STREAM = b"\xff\xff\xff\xff\x00\x00\x00\x00"
# The schema metadata key of an Arrow answer that holds the SQL that ran.
_SQL_METADATA = b"hopsworks.semantic.sql"
# The bytes of an Arrow answer read from the connection at a time.
_ARROW_CHUNK_BYTES = 1 << 20
# The headers in which every gateway answer advertises its QUERY_TIMEOUT_SECONDS and
# SESSION_CACHE_SECONDS, and the gateway's defaults of both, assumed until an answer says.
_QUERY_TIMEOUT_HEADER = "X-Semantic-Query-Timeout-Seconds"
_SESSION_HEADER = "X-Semantic-Session-Seconds"
_QUERY_TIMEOUT_SECONDS = 300
_SESSION_SECONDS = 60
# The gateway sends nothing until its answer is ready, so the read timeout bounds a whole query:
# the query timeout plus the gateway's 30 s wait for a query slot, its 60 s compile timeout and
# 30 s to spare, so the gateway's own 504 arrives first.
_GATEWAY_CONNECT_SECONDS = 30
_GATEWAY_READ_MARGIN_SECONDS = 120
# How long a read the gateway refuses as SEMANTIC_LAYER_BUSY is sent again, and the pauses
# between tries, doubled from the first to the last.
_BUSY_RETRY_SECONDS = 60
_BUSY_FIRST_PAUSE_SECONDS = 1
_BUSY_MAX_PAUSE_SECONDS = 15
# Seconds to connect and to read the semantic project listing, which every lookup by name runs.
_CONTROL_PLANE_TIMEOUT = (30, 120)
# Tries of an export job's control-plane request that fails with a 5xx or a connection error;
# the backend applies a repeated status report of one generation once.
_CONTROL_PLANE_TRIES = 5
_CONTROL_PLANE_FIRST_PAUSE_SECONDS = 2
_HINTS = {
    "SEMANTIC_LAYER_NO_VALID_BUILD": "Compile the semantic project and fix its errors: queries need one valid build.",
    "SEMANTIC_LAYER_FORBIDDEN": "The caller must be a member of the project, with an API key that has the FEATURESTORE and TRINO scopes.",
}
# The hints about the client's own credential, which a request sent with a member token does not carry.
_LOGIN_HINTS = frozenset({"SEMANTIC_LAYER_FORBIDDEN"})
# The units of an export's lookback, as a build accepts them.
_LOOKBACK_UNITS = ("hour", "day", "week", "month")
# Export statuses of a run that wrote nothing on purpose; any other failure is FAILED.
_EXPORT_REFUSALS = frozenset({"TRUNCATED", "TARGET_EXISTS"})
# The width of semantic_export.last_message.
_EXPORT_MESSAGE_CHARS = 1000

# How long past the gateway's session cache an export run waits for the gateway to serve the definition the run is of: each replica serves a caller the build it cached for up to that long after a promotion.
_EXPORT_SERVING_MARGIN_SECONDS = 60
_EXPORT_SERVING_POLL_SECONDS = 5


@public("hopsworks.core.semantic_layer_api.SemanticLayerApi")
class SemanticLayerApi:
    """The semantic projects of a Hopsworks project: MetricFlow definitions over feature groups, queried with MetricFlow SQL.

    A semantic project reads MetricFlow definitions from a HopsFS directory, usually in a Hopsworks git repository: YAML files with a top-level `knowledge:` key, and saved queries as `.sql` files.
    Its datasets are feature groups, and its queries run on Trino as the caller, so members see only the data they can already read.
    Each [`SemanticProject`][hopsworks_common.semantic_layer.SemanticProject] compiles, lists its tables and metrics, and turns MetricFlow SQL into Trino SQL or rows.

    Example: Register and query a semantic project
        ```python
        import hopsworks

        project = hopsworks.login()
        sl = project.get_semantic_layer_api()

        sales = sl.create_project("sales", "Jupyter/analytics/semantic")
        sales.compile()
        df = sales.query(
            "SELECT DATE_TRUNC('month', ordered_at) AS month, AGG(revenue) AS revenue "
            "FROM orders GROUP BY 1"
        )
        ```
    """

    def __init__(self, project: project.Project | None = None) -> None:
        if project is not None:
            self._project_id = project.id
            self._project_name = project.name
        else:
            _client = client._get_instance()
            self._project_id = _client._project_id
            self._project_name = _client._project_name
        self._gateway_url: str | None = None
        # What the gateway's last answer advertised, header to seconds.
        self._advertised: dict[str, int] = {}

    # region Semantic projects

    @public
    @usage._method_logger
    def get_projects(self) -> list[semantic_layer.SemanticProject]:
        """Every semantic project of the Hopsworks project.

        Returns:
            The semantic projects, each with its newest build.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        _client = client._get_instance()
        response = (
            _client._send_request("GET", self._path(), timeout=_CONTROL_PLANE_TIMEOUT)
            or {}
        )
        return [
            semantic_layer.SemanticProject.from_response_json(item, self)
            for item in response.get("items") or []
        ]

    @public
    @usage._method_logger
    def get_project(self, name: str) -> semantic_layer.SemanticProject | None:
        """A semantic project by name.

        Parameters:
            name: Name of the semantic project.

        Returns:
            The semantic project, or `None` if the Hopsworks project has none with that name.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return next((sp for sp in self.get_projects() if sp.name == name), None)

    @public
    @usage._method_logger
    def create_project(
        self,
        name: str,
        root_path: str,
        git_repository_id: int | None = None,
        deployment_mode: Literal["FOLLOW", "PINNED"] = "FOLLOW",
        tags: dict[str, Any] | None = None,
    ) -> semantic_layer.SemanticProject:
        """Register a directory of semantic definitions, which starts its first compile in the background.

        Parameters:
            name: Name of the semantic project, unique in the Hopsworks project, lowercase letters, digits and underscores starting with a letter.
            root_path:
                Directory of the definitions, relative to the project root, under `/hopsfs/` in a Hopsworks terminal, or an absolute `/Projects/<project>/...` path.
                A compile reads the `knowledge:` YAML files, the saved-query `.sql` files and the pages under it, and no other file.
            git_repository_id: Hopsworks git repository holding `root_path`, or `None` to detect it from the path.
            deployment_mode: `FOLLOW` to serve every new valid build, or `PINNED` to serve a build until another is promoted.
            tags:
                Schematised tags to attach in the same request, tag schema name to value, such as `{"ownership": {"owner": "finance"}}`.
                A cluster with mandatory semantic project tags refuses a project without them, so pass them here.

        Returns:
            The semantic project.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the name is taken or invalid, the path is outside the project, a tag is unknown, invalid or a missing mandatory one, or the backend encounters another error.
        """
        body: dict[str, Any] = {
            "name": name,
            "rootPath": self._absolute_path(root_path),
            "deploymentMode": deployment_mode.upper(),
        }
        if git_repository_id is not None:
            body["gitRepositoryId"] = git_repository_id
        if tags:
            # Each value is sent as JSON text, as the single-tag PUT sends it, so it reads back the same.
            body["tags"] = [
                {"name": name, "value": json.dumps(value)}
                for name, value in tags.items()
            ]
        _client = client._get_instance()
        response = _client._send_request(
            "POST",
            self._path(),
            headers={"content-type": _JSON},
            data=json.dumps(body),
        )
        return semantic_layer.SemanticProject.from_response_json(response, self)

    @public
    @usage._method_logger
    def delete_project(self, name: str) -> None:
        """Delete a semantic project and its builds; the definitions in HopsFS are left in place.

        Parameters:
            name: Name of the semantic project.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the Hopsworks project has no semantic project with that name.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        sp = self.get_project(name)
        if sp is None:
            raise SemanticLayerException(
                f"Project '{self._project_name}' has no semantic project named '{name}'.",
                error_code="SEMANTIC_LAYER_NOT_FOUND",
            )
        self._delete_by_id(sp.id)

    # endregion

    # region Control plane

    def _path(self, *tail: Any) -> list[Any]:
        return ["project", self._project_id, "semantic", "projects", *tail]

    def _absolute_path(self, root_path: str) -> str:
        if root_path.startswith("/hopsfs/"):
            root_path = root_path[len("/hopsfs/") :]
        if root_path.startswith("/"):
            return root_path
        return f"/Projects/{self._project_name}/{root_path.strip('/')}"

    def _compile(
        self,
        sp: semantic_layer.SemanticProject,
        wait: bool,
        timeout: tuple[float, float] | None = None,
    ) -> semantic_layer.SemanticBuild:
        _client = client._get_instance()
        response = _client._send_request(
            "POST",
            self._path(sp.id, "builds"),
            query_params={"wait": "true"} if wait else None,
            timeout=timeout,
        )
        return semantic_layer.SemanticBuild.from_response_json(response)

    def _validate(
        self,
        sp: semantic_layer.SemanticProject,
        files: Mapping[str, str | None] | None = None,
    ) -> semantic_layer.SemanticBuild:
        """Check the definitions under the root path as a compile would, storing nothing: the result has a status and issues, and no id.

        `files` are laid over the stored ones: a path relative to the root path to the text to check in its place, or to `None` to check as if the stored file were deleted.
        """
        _client = client._get_instance()
        response = _client._send_request(
            "POST",
            self._path(sp.id, "validate"),
            headers={"content-type": _JSON},
            data=json.dumps({"files": dict(files or {})}),
        )
        return semantic_layer.SemanticBuild.from_response_json(response)

    def _files(
        self, sp: semantic_layer.SemanticProject
    ) -> list[semantic_layer.SemanticFile]:
        _client = client._get_instance()
        response = _client._send_request("GET", self._path(sp.id, "files")) or {}
        return [
            semantic_layer.SemanticFile.from_response_json(item)
            for item in response.get("files") or []
        ]

    def _read_file(
        self, sp: semantic_layer.SemanticProject, path: str
    ) -> semantic_layer.SemanticFile:
        response = self._file_request(sp, "GET", path, "read", stream=True)
        return semantic_layer.SemanticFile(
            path=path,
            size=len(response.content),
            etag=_opaque_tag(response.headers.get("ETag") or "") or None,
            content=response.content.decode("utf-8"),
        )

    def _save_file(
        self,
        sp: semantic_layer.SemanticProject,
        path: str,
        content: str,
        etag: str | None,
    ) -> semantic_layer.SemanticFile:
        saved = self._file_request(
            sp,
            "PUT",
            path,
            "saved",
            headers={
                "content-type": _YAML
                if path.lower().endswith((".yml", ".yaml"))
                else _TEXT,
                **_precondition(etag),
            },
            data=content.encode("utf-8"),
        )
        file = semantic_layer.SemanticFile.from_response_json(saved)
        file.content = content
        return file

    def _delete_file(
        self, sp: semantic_layer.SemanticProject, path: str, etag: str
    ) -> None:
        self._file_request(sp, "DELETE", path, "deleted", headers=_precondition(etag))

    def _file_request(
        self,
        sp: semantic_layer.SemanticProject,
        method: str,
        path: str,
        done: str,
        **kwargs: Any,
    ) -> Any:
        segments = _file_path_segments(path)
        _client = client._get_instance()
        try:
            return _client._send_request(
                method,
                # One URL segment per directory, so that the slashes of the path are not encoded.
                self._path(sp.id, "files", *segments),
                **kwargs,
            )
        except RestAPIError as err:
            if err.response.status_code == _PRECONDITION_FAILED:
                raise _file_conflict(sp, path, done, err.response) from err
            raise _semantic_layer_error(sp, err.response) from err

    def _artifact(self, build_id: int) -> dict[str, Any]:
        _client = client._get_instance()
        return _client._send_request(
            "GET", ["semantic", "builds", build_id, "artifact"]
        )

    def _get_builds(
        self, sp: semantic_layer.SemanticProject
    ) -> list[semantic_layer.SemanticBuild]:
        _client = client._get_instance()
        response = _client._send_request("GET", self._path(sp.id, "builds")) or {}
        return [
            semantic_layer.SemanticBuild.from_response_json(item)
            for item in response.get("items") or []
        ]

    def _get_build(
        self,
        sp: semantic_layer.SemanticProject,
        build_id: int,
        timeout: tuple[float, float] | None = None,
    ) -> semantic_layer.SemanticBuild:
        _client = client._get_instance()
        return semantic_layer.SemanticBuild.from_response_json(
            _client._send_request(
                "GET", self._path(sp.id, "builds", build_id), timeout=timeout
            )
        )

    def _get(
        self, sp: semantic_layer.SemanticProject, timeout: tuple[float, float] | None
    ) -> dict[str, Any]:
        _client = client._get_instance()
        return _client._send_request("GET", self._path(sp.id), timeout=timeout)

    def _get_by_id(self, sp_id: int) -> semantic_layer.SemanticProject:
        _client = client._get_instance()
        return semantic_layer.SemanticProject.from_response_json(
            _client._send_request(
                "GET", self._path(sp_id), timeout=_CONTROL_PLANE_TIMEOUT
            ),
            self,
        )

    def _delete_by_id(self, sp_id: int) -> None:
        _client = client._get_instance()
        _client._send_request("DELETE", self._path(sp_id))

    def _update(
        self,
        sp: semantic_layer.SemanticProject,
        root_path: str | None,
        deployment_mode: str | None,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {}
        if root_path is not None:
            body["rootPath"] = self._absolute_path(root_path)
        if deployment_mode is not None:
            body["deploymentMode"] = deployment_mode.upper()
        _client = client._get_instance()
        return _client._send_request(
            "PUT",
            self._path(sp.id),
            headers={"content-type": _JSON},
            data=json.dumps(body),
        )

    def _transfer_ownership(
        self, sp: semantic_layer.SemanticProject, email: str
    ) -> dict[str, Any]:
        _client = client._get_instance()
        return _client._send_request(
            "PUT",
            self._path(sp.id, "owner"),
            headers={"content-type": _JSON},
            data=json.dumps({"email": email}),
        )

    def _promote(
        self, sp: semantic_layer.SemanticProject, build_id: int
    ) -> dict[str, Any]:
        _client = client._get_instance()
        return _client._send_request(
            "POST", self._path(sp.id, "builds", build_id, "promote")
        )

    def _add_tag(
        self, sp: semantic_layer.SemanticProject, name: str, value: Any
    ) -> None:
        _client = client._get_instance()
        _client._send_request(
            "PUT",
            self._path(sp.id, "tags", name),
            headers={"content-type": _JSON},
            data=json.dumps(value),
        )

    def _delete_tag(self, sp: semantic_layer.SemanticProject, name: str) -> None:
        _client = client._get_instance()
        _client._send_request("DELETE", self._path(sp.id, "tags", name))

    @decorators._catch_not_found("hopsworks_common.tag.Tag", fallback_return={})
    def _get_tags(self, sp: semantic_layer.SemanticProject) -> dict[str, Any]:
        _client = client._get_instance()
        response = _client._send_request("GET", self._path(sp.id, "tags"))
        return {t.name: t.value for t in tag.Tag.from_response_json(response)}

    @decorators._catch_not_found("hopsworks_common.tag.Tag", fallback_return=None)
    def _get_tag(self, sp: semantic_layer.SemanticProject, name: str) -> Any | None:
        _client = client._get_instance()
        response = _client._send_request("GET", self._path(sp.id, "tags", name))
        return {t.name: t.value for t in tag.Tag.from_response_json(response)}.get(name)

    def _mandatory_tags(self) -> set[str]:
        """Names of the tags a semantic project of this Hopsworks project must carry, by cluster or project rule."""
        _client = client._get_instance()
        names: set[str] = set()
        for path in (
            ["mandatorytags"],
            ["project", self._project_id, "mandatorytags", "project"],
        ):
            response = _client._send_request("GET", path) or {}
            names.update(
                item["name"]
                for item in response.get("items") or []
                if item.get("semanticProjectSpecific")
            )
        return names

    # endregion

    # region Superset

    def _create_dashboard(
        self, sp: semantic_layer.SemanticProject, request: dict[str, Any]
    ) -> dict[str, Any]:
        return self._superset_request(
            sp,
            "POST",
            "dashboards",
            headers={"content-type": _JSON},
            data=json.dumps(request),
        )

    def _explore_url(self, sp: semantic_layer.SemanticProject, metric: str) -> str:
        return self._superset_request(
            sp, "GET", "explore", query_params={"metric": metric}
        )["url"]

    def _superset_request(
        self,
        sp: semantic_layer.SemanticProject,
        method: str,
        resource: str,
        **kwargs: Any,
    ) -> dict[str, Any]:
        _client = client._get_instance()
        try:
            return _client._send_request(method, self._path(sp.id, resource), **kwargs)
        except RestAPIError as err:
            raise _semantic_layer_error(sp, err.response) from err

    # endregion

    # region Exports and clients

    def _exports(
        self, sp: semantic_layer.SemanticProject
    ) -> list[semantic_layer.SemanticExport]:
        _client = client._get_instance()
        listing = (
            _client._send_request(
                "GET", self._path(sp.id, "exports"), timeout=_CONTROL_PLANE_TIMEOUT
            )
            or {}
        )
        return [
            semantic_layer.SemanticExport.from_response_json(item)
            for item in listing.get("items") or []
        ]

    def _start_export(
        self, sp: semantic_layer.SemanticProject, name: str, wait: bool
    ) -> execution.Execution:
        _client = client._get_instance()
        started = _client._send_request(
            "POST", self._path(sp.id, "exports", name, "run")
        )
        job = job_api.JobApi().get_job(started["jobName"])
        run = job._execution_api._get(job, started["executionId"])
        if wait:
            return job._execution_engine._wait_until_finished(job, run)
        return run

    def _report_export(
        self, sp: semantic_layer.SemanticProject, name: str, report: dict[str, Any]
    ) -> bool:
        """Report the status of a run of an export's job, and say whether the control plane applied it.

        It applies a report only from the export's current generation; anything but an explicit `applied: true` counts as not applied.
        A report that fails with a 5xx or a connection error is sent again, a few times with backoff.
        """
        _client = client._get_instance()
        answer = _tried(
            f"The {report.get('status')} report of export '{name}'",
            lambda: _client._send_request(
                "PUT",
                self._path(sp.id, "exports", name, "status"),
                headers={"content-type": _JSON},
                data=json.dumps(report),
                timeout=_CONTROL_PLANE_TIMEOUT,
            ),
        )
        return isinstance(answer, dict) and answer.get("applied") is True

    def _query_history(
        self,
        sp: semantic_layer.SemanticProject,
        limit: int,
        status: list[str] | None,
        user: str | None,
    ) -> list[dict[str, Any]]:
        _client = client._get_instance()
        items: list[dict[str, Any]] = []
        cursor = None
        while len(items) < limit:
            params: dict[str, Any] = {"limit": min(limit - len(items), _HISTORY_PAGE)}
            if cursor:
                params["cursor"] = cursor
            if status:
                params["status"] = ",".join(status)
            if user:
                params["user"] = user
            page = (
                _client._send_request(
                    "GET", self._path(sp.id, "queries"), query_params=params
                )
                or {}
            )
            items.extend(page.get("items") or [])
            cursor = page.get("nextCursor")
            if not cursor:
                break
        return items[:limit]

    def _connection(self, sp: semantic_layer.SemanticProject) -> dict[str, Any]:
        _client = client._get_instance()
        return _client._send_request("GET", self._path(sp.id, "connection"))

    # endregion

    # region Gateway

    def _gateway_base_url(self) -> str:
        if self._gateway_url is not None:
            return self._gateway_url
        override = os.environ.get(_GATEWAY_URL_ENV)
        if override:
            self._gateway_url = override.rstrip("/")
            return self._gateway_url
        base_url = client._get_instance()._base_url.rstrip("/")
        domain = VariableApi()._get_service_discovery_domain()
        # An external client logged in at Payara's consul name, such as a job using an API key, is
        # inside the cluster too, and Payara does not route /semantic-layer/ as the ingress does.
        in_cluster = not client._is_external() or (
            bool(domain)
            and (urlparse(base_url).hostname or "").endswith(f".service.{domain}")
        )
        if not in_cluster:
            # The ingress routes /semantic-layer/ on the Hopsworks host to the gateway.
            self._gateway_url = base_url
        elif not domain:
            raise SemanticLayerException(
                "The semantic gateway cannot be found: the cluster's service discovery "
                f"domain is not set. Set {_GATEWAY_URL_ENV} to its https://<host>:<port>."
            )
        else:
            self._gateway_url = (
                f"https://{_GATEWAY_SERVICE_NAME}.{domain}:{_GATEWAY_PORT}"
            )
        return self._gateway_url

    def _gateway_request(
        self,
        method: str,
        sp: semantic_layer.SemanticProject,
        resource: str,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        accept: str = _JSON,
        as_member: str | None = None,
        busy_seconds: float = _BUSY_RETRY_SECONDS,
    ) -> requests.Response:
        """Send a request to the gateway as the process login, or with `as_member`, when it is not `None`, as the member that token names.

        The member token goes on this one request and is held nowhere else: not on the client, whose own login later requests keep using.
        A 401 on a request sent with it is raised, never retried under the process login, which would answer with another member's access.
        Every gateway request reads, so one refused as `SEMANTIC_LAYER_BUSY` is sent again, with growing pauses, until `busy_seconds` have passed.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: For a refusal, and for a request that got no answer, such as one that timed out, naming the gateway and the client's timeouts.
        """
        _client = client._get_instance()
        base_url = self._gateway_base_url()
        url = f"{base_url}/{_GATEWAY_PATH}/projects/{sp.id}/{resource}"
        headers = {"Accept": accept}
        if body is not None:
            headers["Content-Type"] = _JSON
        data = None if body is None else json.dumps(body)

        def send(credential: requests.auth.AuthBase) -> requests.Response:
            timeout = self._gateway_timeout()
            try:
                response = _client._session.request(
                    method,
                    url,
                    params=params,
                    data=data,
                    headers=headers,
                    auth=credential,
                    verify=_client._verify,
                    timeout=timeout,
                    # The body of an Arrow answer is read by _read_arrow_stream, which tells
                    # a failure after the headers from one before them.
                    stream=accept == _ARROW_STREAM,
                )
            except requests.exceptions.RequestException as err:
                raise SemanticLayerException(
                    f"The semantic gateway at {base_url} did not answer the {resource} "
                    f"request of semantic project '{sp.name}' ({type(err).__name__}: "
                    f"{err}). The client waits {timeout[0]} s to connect and "
                    f"{timeout[1]} s for each part of an answer, past the gateway's "
                    "query timeout; run it again."
                ) from err
            self._learn(response.headers)
            return response

        def answer() -> requests.Response:
            if as_member is not None:
                return send(auth.BearerAuth(as_member))
            response = send(_client._auth)
            if (
                response.status_code == 401
                and isinstance(_client._auth, auth.BearerAuth)
                and not _client._is_external()
            ):
                # A pod's JWT is rotated on disk; base.Client._retry_token_expired re-reads it the same way.
                _client._auth = auth.BearerAuth(_client._read_jwt())
                response.close()
                response = send(_client._auth)
            return response

        deadline = time.monotonic() + busy_seconds
        pause = _BUSY_FIRST_PAUSE_SECONDS
        response = answer()
        while _busy(response) and time.monotonic() + pause < deadline:
            response.close()
            _logger.info(
                "The semantic gateway is busy; asking again for semantic project '%s' in %s s.",
                sp.name,
                pause,
            )
            # Jittered, so that runs refused together do not all come back together.
            time.sleep(pause * random.uniform(0.5, 1))
            pause = min(pause * 2, _BUSY_MAX_PAUSE_SECONDS)
            response = answer()
        if response.status_code // 100 != 2:
            raise _semantic_layer_error(sp, response, as_member=as_member is not None)
        return response

    def _learn(self, headers: Mapping[str, str]) -> None:
        """Keep the settings a gateway answer advertises, which size the deadlines of later requests."""
        for header in (_QUERY_TIMEOUT_HEADER, _SESSION_HEADER):
            try:
                seconds = int(headers.get(header) or "")
            except ValueError:
                continue
            if seconds > 0:
                self._advertised[header] = seconds

    def _query_timeout_seconds(self) -> int:
        """The gateway's query timeout, as its last answer advertised it, else its default."""
        return self._advertised.get(_QUERY_TIMEOUT_HEADER, _QUERY_TIMEOUT_SECONDS)

    def _session_seconds(self) -> int:
        """How long the gateway keeps a caller's session, and with it the build it serves them, as its last answer advertised it, else its default."""
        return self._advertised.get(_SESSION_HEADER, _SESSION_SECONDS)

    def _gateway_timeout(self) -> tuple[int, int]:
        return (
            _GATEWAY_CONNECT_SECONDS,
            self._query_timeout_seconds() + _GATEWAY_READ_MARGIN_SECONDS,
        )

    def _gateway_json(
        self,
        method: str,
        sp: semantic_layer.SemanticProject,
        resource: str,
        params: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        as_member: str | None = None,
    ) -> dict[str, Any]:
        return _json_of(
            sp,
            self._gateway_request(
                method, sp, resource, params, body, as_member=as_member
            ),
        )

    def _serving(
        self, sp: semantic_layer.SemanticProject
    ) -> semantic_layer.SemanticServing:
        # Not _gateway_json: asking whether the build is stale should not also warn that it is.
        response = self._gateway_request("GET", sp, "catalog")
        result = response.json() or {}
        return semantic_layer.SemanticServing(
            build_id=result.get("buildId"),
            stale=result.get("stale") is True,
            session_seconds=_decoded(sp, _SESSION_HEADER, response.headers, int),
        )

    def _catalog(
        self,
        sp: semantic_layer.SemanticProject,
        table: str | None = None,
        as_member: str | None = None,
    ) -> dict[str, Any]:
        params = {"table": table} if table else None
        return self._gateway_json(
            "GET", sp, "catalog", params=params, as_member=as_member
        )

    def _saved_queries(
        self, sp: semantic_layer.SemanticProject, as_member: str | None = None
    ) -> list[dict[str, Any]]:
        result = self._gateway_json("GET", sp, "saved-queries", as_member=as_member)
        return result.get("savedQueries") or []

    def _search(
        self,
        sp: semantic_layer.SemanticProject,
        query: str,
        limit: int,
        offset: int,
        types: list[str] | None,
        as_member: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"q": query, "limit": limit, "offset": offset}
        if types:
            # requests repeats a parameter for each value of a list.
            params["type"] = types
        return self._gateway_json(
            "GET", sp, "search", params=params, as_member=as_member
        )

    def _objects(
        self,
        sp: semantic_layer.SemanticProject,
        ids: list[str],
        as_member: str | None = None,
    ) -> dict[str, Any]:
        result = self._gateway_json(
            "GET", sp, "objects", params={"id": ids}, as_member=as_member
        )
        return result.get("objects") or {}

    def _sql(
        self,
        sp: semantic_layer.SemanticProject,
        request: dict[str, Any],
        as_member: str | None = None,
    ) -> str:
        return self._gateway_json("POST", sp, "sql", body=request, as_member=as_member)[
            "sql"
        ]

    def _execute(
        self,
        sp: semantic_layer.SemanticProject,
        request: dict[str, Any],
        arrow: bool,
        as_member: str | None = None,
    ) -> tuple[pa.Table | dict[str, Any], dict[str, Any]]:
        """Run a query, returning an Arrow table, or the JSON result when the gateway answers in JSON, and what the gateway said about the run.

        The second value has `sql`, `build_id`, `stale`, `truncated` and `cache`, as [`SemanticQueryResult`][hopsworks_common.semantic_layer.SemanticQueryResult] documents them; one the gateway did not send is `None`.
        A result cut at the request's own `maxRows` is truncated without the warning a result cut at the gateway's cap logs.
        """
        response = self._gateway_request(
            "POST",
            sp,
            "query",
            body=request,
            accept=_ARROW_STREAM if arrow else _JSON,
            as_member=as_member,
        )
        headers = response.headers
        asked = request.get("maxRows")
        answered = {"cache": headers.get("X-Semantic-Cache")}
        if headers.get("Content-Type", "").startswith(_ARROW_STREAM):
            build_id = headers.get("X-Semantic-Build")
            _warn_if_stale(sp, headers.get("X-Semantic-Stale"), build_id)
            table, sql = _read_arrow_stream(sp, response)
            max_rows = headers.get("X-Semantic-Max-Rows")
            gateway_cap = int(max_rows) if max_rows else None
            caps = [cap for cap in (gateway_cap, asked) if cap]
            # An Arrow stream cannot flag truncation, so a result that fills the cap may have been cut.
            at_cap = bool(caps) and table.num_rows >= min(caps)
            if at_cap and min(caps) != asked:
                _logger.warning(
                    "The result of the query on semantic project '%s' may be cut at the "
                    "gateway's row limit of %s rows; add a LIMIT or a WHERE clause, or group by less.",
                    sp.name,
                    max_rows,
                )
            truncated = _flag(headers.get("X-Semantic-Truncated"))
            if at_cap:
                truncated = True
            elif truncated is None and caps:
                # The gateway sends the header only when the result was cut, and the result is below the cap.
                truncated = False
            answered.update(
                sql=sql,
                build_id=_decoded(sp, "X-Semantic-Build", headers, int),
                stale=_flag(headers.get("X-Semantic-Stale")),
                truncated=truncated,
            )
            return table, answered
        result = _json_of(sp, response)
        if result.get("truncated") and result.get("rowCount") != asked:
            _logger.warning(
                "The result of the query on semantic project '%s' was cut at %s rows "
                "by the gateway's row cap; add a LIMIT or narrow the query.",
                sp.name,
                result.get("rowCount"),
            )
        answered.update(
            sql=result.get("sql"),
            build_id=result.get("buildId"),
            stale=_flag(result.get("stale")),
            truncated=_flag(result.get("truncated")),
        )
        return result, answered

    # endregion


def _json_of(
    sp: semantic_layer.SemanticProject, response: requests.Response
) -> dict[str, Any]:
    result = response.json() or {}
    _warn_if_stale(sp, result.get("stale"), result.get("buildId"))
    return result


def _busy(response: requests.Response) -> bool:
    """Whether the gateway refused the request for want of a query slot, result memory or compiler capacity, which frees up shortly."""
    if response.status_code != 503:
        return False
    try:
        body = response.json()
    except ValueError:
        return False
    return isinstance(body, dict) and body.get("errorCode") == "SEMANTIC_LAYER_BUSY"


def _tried(what: str, call: Callable[[], Any]) -> Any:
    """`call`'s answer, sent again with doubling pauses, up to `_CONTROL_PLANE_TRIES` in all, while it fails with a 5xx or a connection error.

    Only for a request whose repetition the backend applies once.
    """
    pause = _CONTROL_PLANE_FIRST_PAUSE_SECONDS
    tried = 1
    while True:
        try:
            return call()
        except (
            RestAPIError,
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
        ) as err:
            transient = not isinstance(err, RestAPIError) or (
                err.response is not None and err.response.status_code >= 500
            )
            if not transient or tried >= _CONTROL_PLANE_TRIES:
                raise
            _logger.warning(
                "%s failed (%s); sending it again in %s s.", what, err, pause
            )
            time.sleep(pause)
            pause *= 2
            tried += 1


def _flag(value: Any) -> bool | None:
    """A boolean the gateway sent, as a JSON boolean or a header; `None` when it sent none."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    return None


def _decoded(
    sp: semantic_layer.SemanticProject,
    header: str,
    headers: Mapping[str, str],
    decode: Callable[[str], Any],
) -> Any:
    """A header the rows do not depend on, decoded; `None`, with a warning, when it is absent or malformed."""
    value = headers.get(header)
    if not value:
        return None
    try:
        return decode(value)
    except ValueError:
        _logger.warning(
            "Semantic project '%s' answered with a malformed %s header, which is ignored: %r",
            sp.name,
            header,
            value,
        )
        return None


def _file_path_segments(path: str) -> list[str]:
    """The URL segments of a definition file's path.

    Raises:
        ValueError: Unless `path` is relative, names a `.yml`, `.yaml`, `.sql` or `.md` file, has no empty, `.` or `..` component, and has none of `:`, a backslash, `%`, `;` and control characters.
    """
    problem = None
    if not isinstance(path, str) or not path:
        problem = "is empty"
    elif path.startswith("/"):
        problem = "must be relative to the root path"
    elif any(c in ":\\%;" or ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in path):
        problem = "must not contain ':', '\\', '%', ';' or a control character"
    elif any(part in ("", ".", "..") for part in path.split("/")):
        problem = "must not have an empty, '.' or '..' component"
    elif not path.lower().endswith(_FILE_EXTENSIONS):
        problem = "must name a .yml, .yaml, .sql or .md file"
    if problem is not None:
        raise ValueError(f"File path {path!r} {problem}.")
    return path.split("/")


def _warn_if_stale(
    sp: semantic_layer.SemanticProject, stale: Any, build_id: Any
) -> None:
    if stale is True or str(stale).lower() == "true":
        _logger.warning(
            "Semantic project '%s' answered from build %s, which is older than its "
            "newest compile: that compile is invalid or still running.",
            sp.name,
            build_id,
        )


def _semantic_layer_error(
    sp: semantic_layer.SemanticProject,
    response: requests.Response,
    as_member: bool = False,
) -> SemanticLayerException:
    """The exception for a refusal; `as_member` is set when the request was sent with a member token."""
    try:
        body = response.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        body = {}
    code = body.get("errorCode")
    error_msg = body.get("errorMsg") or response.reason
    usr_msg = body.get("usrMsg")
    status = f"HTTP {response.status_code}" + (f", {code}" if code else "")
    message = f"Semantic layer request on '{sp.name}' failed ({status}): {error_msg}"
    hint = None if as_member and code in _LOGIN_HINTS else _HINTS.get(code)
    for extra in (usr_msg, hint):
        if extra:
            message += f" {extra}"
    return SemanticLayerException(
        message,
        status_code=response.status_code,
        error_code=code,
        error_msg=error_msg,
        usr_msg=usr_msg,
    )


def _precondition(etag: str | None) -> dict[str, str]:
    """The header that makes a save create a file only if it is absent (`None`), or a save or delete apply only to the version `etag` names (`*` for any)."""
    if etag is None:
        return {"If-None-Match": "*"}
    if etag == "*":
        return {"If-Match": "*"}
    return {"If-Match": '"' + _opaque_tag(etag) + '"'}


def _opaque_tag(etag: str) -> str:
    """The tag inside `"..."` or `W/"..."`: the ingress weakens the ETag of a read it compresses."""
    return etag.removeprefix("W/").strip('"')


def _file_conflict(
    sp: semantic_layer.SemanticProject,
    path: str,
    done: str,
    response: requests.Response,
) -> SemanticLayerException:
    try:
        body = response.json()
    except ValueError:
        body = None
    if not isinstance(body, dict):
        body = {}
    error_msg = body.get("errorMsg") or response.reason
    usr_msg = body.get("usrMsg")
    return SemanticLayerException(
        f"File '{path}' of semantic project '{sp.name}' was not {done}: "
        f"{usr_msg or error_msg} "
        "The file is not the version the etag names, or exists already for a create. "
        "Read it again and repeat the change on what it holds now.",
        status_code=response.status_code,
        error_code=body.get("errorCode"),
        error_msg=error_msg,
        usr_msg=usr_msg,
    )


@_uses_pyarrow
def _read_arrow_stream(
    sp: semantic_layer.SemanticProject, response: requests.Response
) -> tuple[pa.Table, str | None]:
    """The table of an Arrow answer and the SQL that ran; raises unless the body is read whole and ends with the end-of-stream marker.

    The gateway sends its headers before the first batch, so a query that fails later can only end the body early.
    pyarrow reads a stream that stops between two batches as a complete one, so the marker is checked here.
    The body is read from the connection batch by batch, so only the table is held whole.
    The SQL comes in the schema metadata, which the returned table leaves out; it is `None` when the gateway sent none.
    """
    import pyarrow as pa

    source = _Body(response)
    try:
        reader = pa.ipc.open_stream(source)
        batches = []
        end = source.position
        while True:
            try:
                batches.append(reader.read_next_batch())
            except StopIteration:
                break
            end = source.position
        source._drain()
        complete = (
            source.position - end >= len(_ARROW_END_OF_STREAM)
            and source.tail == _ARROW_END_OF_STREAM
        )
    # requests' errors are OSErrors too.
    except (pa.ArrowInvalid, OSError) as err:
        raise _cut_off(sp, str(err)) from err
    finally:
        response.close()
    if not complete:
        raise _cut_off(sp, "the Arrow stream has no end-of-stream marker")
    schema = reader.schema
    metadata = dict(schema.metadata or {})
    sql = _sql_text(sp, metadata.pop(_SQL_METADATA, None))
    schema = schema.with_metadata(metadata) if metadata else schema.remove_metadata()
    table = pa.Table.from_batches(batches, schema=schema)
    return table, sql


class _Body:
    """The body of a streamed response as the file pyarrow reads an Arrow stream from.

    `read(n)` answers `n` bytes unless the body ends first, which pyarrow needs, and `position` and `tail` are the count and the last 8 of the bytes read.
    """

    def __init__(self, response: requests.Response) -> None:
        self._chunks = response.iter_content(chunk_size=_ARROW_CHUNK_BYTES)
        self._pending = memoryview(b"")
        self.position = 0
        self.tail = b""
        # pyarrow refuses a file without it, as closed.
        self.closed = False

    def read(self, size: int = -1) -> bytes:
        parts = []
        wanted = size
        while wanted != 0:
            if not self._pending:
                chunk = next(self._chunks, b"")
                if not chunk:
                    break
                self._pending = memoryview(chunk)
            part = self._pending if wanted < 0 else self._pending[:wanted]
            self._pending = self._pending[len(part) :]
            parts.append(part)
            if wanted > 0:
                wanted -= len(part)
        data = b"".join(parts)
        self.position += len(data)
        keep = len(_ARROW_END_OF_STREAM)
        self.tail = (self.tail + data[-keep:])[-keep:]
        return data

    def _drain(self) -> None:
        """Read what is left of the body, so that what follows the last batch is known and the connection can be reused."""
        while self.read(_ARROW_CHUNK_BYTES):
            pass


def _sql_text(sp: semantic_layer.SemanticProject, value: bytes | None) -> str | None:
    """The SQL of an Arrow answer, which the rows do not depend on; `None`, with a warning, when it is not UTF-8."""
    if value is None:
        return None
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        _logger.warning(
            "Semantic project '%s' answered with SQL metadata that is not UTF-8, which is ignored.",
            sp.name,
        )
        return None


def _cut_off(sp: semantic_layer.SemanticProject, cause: str) -> SemanticLayerException:
    return SemanticLayerException(
        f"The result of the query on semantic project '{sp.name}' was cut off before "
        f"its end, so no rows are returned: {cause}. The query failed on the query "
        "engine or the connection to the gateway broke; run it again."
    )


# region Export job


def _run_export(
    semantic_project_id: int, export_name: str, generation: int
) -> dict[str, Any]:
    """Run one export of a semantic project: the body of the export's job, which calls it after `hopsworks.login()`.

    The run first reports `RUNNING` with `generation`, and stops there, before any query or write, unless the control plane applies that report: it does not when the export's definition has changed since the job was started, so the run would write what a newer generation replaces.
    It reports `RUNNING` again just before it writes, and writes nothing when that report is not applied.
    The saved query runs by name, in full, past the gateway's result cache, once the gateway serves the definition the control plane lists for the export, with every source read at one Delta version when every source is a Delta feature group.
    Rows are written only from an answer carrying the hash of that definition; a definition listed or answered without a hash counts as another one.
    Its `primary_key`, `event_time` and `lookback` are those of the `export` config the gateway lists with the saved query; the feature group, its version and the id of the one the export created come from the control plane's export.
    A result the gateway's row cap cut ends the run as `TRUNCATED`, and a target feature group the export did not create as `TARGET_EXISTS`, both before anything is written.
    A result that stops before its end fails the run, also before anything is written.
    Otherwise the first run creates the Delta feature group, with that primary key and event time, and fills it; a later run replaces every row, or with a lookback the rows from the window start on, in one commit that keeps the feature group's id.
    The window starts at the execution's logical date, `HOPS_LOGICAL_DATE` (the start of a scheduled run's interval, now for a run without one), minus the lookback, truncated to the lookback's unit.

    The outcome is reported to the export's status with `generation` and the execution id from `HOPSWORKS_JOB_EXECUTION_ID`; a run that wrote nothing raises, so the job execution fails.

    Returns:
        The status reported.

    Raises:
        hopsworks.client.exceptions.SemanticLayerException: With `error_code` `SUPERSEDED` when a report was not applied, `TRUNCATED` or `TARGET_EXISTS` for a run that refused to write, and for an unknown export.
    """
    api = SemanticLayerApi()
    sp = _tried(
        f"Reading semantic project {semantic_project_id}",
        lambda: api._get_by_id(semantic_project_id),
    )
    exports = _tried(
        f"Listing the exports of semantic project '{sp.name}'",
        lambda: api._exports(sp),
    )
    export = next((e for e in exports if e.name == export_name), None)
    if export is None:
        raise SemanticLayerException(
            f"Semantic project '{sp.name}' has no export '{export_name}'.",
            error_code="SEMANTIC_LAYER_NOT_FOUND",
        )
    logical_time = _logical_time()
    execution_id = os.environ.get("HOPSWORKS_JOB_EXECUTION_ID")
    report: dict[str, Any] = {
        "generation": generation,
        "executionId": int(execution_id) if execution_id else None,
        "logicalTime": logical_time.replace(microsecond=0).isoformat() + "Z",
        "featureGroupId": export.feature_group_id,
        "rows": None,
    }
    _report_running(api, sp, export_name, report)
    try:
        _write_export(api, sp, export, logical_time, report)
    except Exception as err:
        if getattr(err, "error_code", None) == "SUPERSEDED":
            raise
        refused = (
            isinstance(err, SemanticLayerException)
            and err.error_code in _EXPORT_REFUSALS
        )
        report["status"] = err.error_code if refused else "FAILED"
        report["message"] = str(err)[:_EXPORT_MESSAGE_CHARS]
        api._report_export(sp, export_name, report)
        raise
    report["status"] = "SUCCEEDED"
    if not api._report_export(sp, export_name, report):
        raise SemanticLayerException(
            f"The definition of export '{export_name}' of semantic project '{sp.name}' changed "
            f"while this run of generation {generation} wrote its rows, so feature group "
            f"{export.feature_group} holds those of the earlier definition until the export runs again.",
            error_code="SUPERSEDED",
        )
    _logger.info("Export %s of %s: %s", export_name, sp.name, report["message"])
    return report


def _report_running(
    api: SemanticLayerApi,
    sp: semantic_layer.SemanticProject,
    export_name: str,
    report: dict[str, Any],
) -> None:
    """Report `RUNNING`, and stop the run unless the control plane applies it: the export then has a newer generation."""
    if not api._report_export(sp, export_name, {**report, "status": "RUNNING"}):
        raise SemanticLayerException(
            f"Export '{export_name}' of semantic project '{sp.name}' did not accept this "
            f"run of generation {report['generation']}, so nothing was written: its definition "
            "changed after the run was started, and a run of the new one replaces this.",
            error_code="SUPERSEDED",
        )


def _served_query(
    api: SemanticLayerApi,
    sp: semantic_layer.SemanticProject,
    export: semantic_layer.SemanticExport,
    started: float,
) -> dict[str, Any]:
    """The export's saved query as the gateway lists it, once that is the definition the control plane lists for the export.

    After a promotion each gateway replica can answer from the build before it for as long as it keeps a caller's session.
    """
    saved_query = export.saved_query or export.name
    while True:
        defined = next(
            (q for q in api._saved_queries(sp) if q.get("name") == saved_query), {}
        )
        if export.definition and defined.get("definition") == export.definition:
            break
        _await_gateway(api, export, started)
    if defined.get("export") is None:
        raise SemanticLayerException(
            f"Saved query '{saved_query}' of semantic project '{sp.name}' is not served "
            f"with an export config, so export '{export.name}' has nothing to write."
        )
    return defined


def _await_gateway(
    api: SemanticLayerApi, export: semantic_layer.SemanticExport, started: float
) -> None:
    """Pause before asking the gateway again, or raise once the run has waited since `started` past the gateway's session cache."""
    waited = api._session_seconds() + _EXPORT_SERVING_MARGIN_SECONDS
    if time.monotonic() >= started + waited:
        raise SemanticLayerException(
            f"The gateway still serves another definition of export '{export.name}' than this "
            f"run is of after {waited} s, so nothing was written: run the export again."
        )
    time.sleep(_EXPORT_SERVING_POLL_SECONDS)


def _check_target(
    export: semantic_layer.SemanticExport,
    fg: Any,
    primary_key: list[str],
    event_time: str | None,
) -> None:
    """Refuse to write `fg`, which an earlier run created, when its primary key or event time is no longer the export's.

    The feature group keeps those it was created with, and a run with a lookback would replace rows by one event time and write them by another.
    """
    has = (sorted(key.lower() for key in fg.primary_key), (fg.event_time or "").lower())
    wants = (sorted(key.lower() for key in primary_key), (event_time or "").lower())
    if has != wants:
        raise SemanticLayerException(
            f"Feature group {export.feature_group} version {fg.version} was created with primary key "
            f"{', '.join(fg.primary_key)} and event time {fg.event_time or 'none'}, and export "
            f"'{export.name}' now has {', '.join(primary_key)} and {event_time or 'none'}, so nothing "
            "was written. Give the export another version."
        )


def _write_export(
    api: SemanticLayerApi,
    sp: semantic_layer.SemanticProject,
    export: semantic_layer.SemanticExport,
    logical_time: datetime.datetime,
    report: dict[str, Any],
) -> None:
    """Query the export's saved query and write its rows, setting `rows`, `featureGroupId`, `parentFeatureGroupIds` and `message` in `report`."""
    import pandas as pd

    saved_query = export.saved_query or export.name
    started = time.monotonic()
    while True:
        defined = _served_query(api, sp, export, started)
        config = defined["export"]
        primary_key = list(config.get("primaryKey") or [])
        event_time = config.get("eventTime")
        lookback = config.get("lookback")
        if lookback and not event_time:
            raise SemanticLayerException(
                f"Export '{export.name}' has a lookback, which needs an event_time column to apply to."
            )
        table, parents, ran, pinned = _complete_result(api, sp, saved_query)
        if ran == defined["definition"]:
            break
        # Another replica ran it, from another build, or the answer carried no hash.
        _await_gateway(api, export, started)
    report["parentFeatureGroupIds"] = parents
    keys = [*primary_key, *([event_time] if event_time else [])]
    missing = [column for column in keys if column not in table.column_names]
    if missing:
        raise SemanticLayerException(
            f"Export '{export.name}' names {', '.join(missing)} as primary key or event time, "
            f"which saved query '{saved_query}' does not return: its columns are "
            f"{', '.join(table.column_names)}."
        )
    fs = client._get_connection()._get_feature_store(api._project_name)
    fg = fs.get_or_create_feature_group(
        name=export.feature_group,
        version=export.version or 1,
        description=defined.get("description")
        or f"Export of saved query {saved_query} of semantic project {sp.name}.",
        primary_key=primary_key,
        event_time=event_time,
        time_travel_format="DELTA",
        online_enabled=False,
        statistics_config=False,
    )
    if fg.id is not None and fg.id != export.feature_group_id:
        raise SemanticLayerException(
            f"Feature group {export.feature_group} version {fg.version} exists and export "
            f"'{export.name}' did not create it, so nothing was written. Delete it, or give "
            "the export another feature_group or version.",
            error_code="TARGET_EXISTS",
        )
    if fg.id is not None:
        _check_target(export, fg, primary_key, event_time)
    replace: bool | datetime.datetime = True
    if fg.id is None:
        message = f"Created feature group {export.feature_group} version {fg.version}."
    elif not lookback:
        message = "Replaced every row."
    elif not fg._delta_has_data():
        # A first run that failed after it had reported the feature group wrote no history.
        message = "Wrote every row: the feature group held none."
    else:
        replace = _window_start(logical_time, lookback)
        table = _rows_from(table, event_time, replace)
        message = f"Replaced the rows from {replace.isoformat()}Z on."
    frame = table.to_pandas(types_mapper=pd.ArrowDtype)
    # Last before the insert, so a promotion can supersede this run unnoticed only while it writes.
    # get_or_create_feature_group creates nothing before the insert, so a refusal leaves no feature group.
    _report_running(api, sp, export.name, report)
    try:
        fg.insert(frame, write_options={"replace": replace})
    finally:
        # A first run that fails after creating the feature group still owns it;
        # unrecorded, it would make every later run TARGET_EXISTS.
        report["featureGroupId"] = fg.id
    report["rows"] = table.num_rows
    if not pinned and parents:
        message += " Its sources were not read at one version each, so a write to one during the query may show in part."
    report["message"] = message


def _complete_result(
    api: SemanticLayerApi, sp: semantic_layer.SemanticProject, saved_query: str
) -> tuple[pa.Table, list[int], str | None, bool]:
    """The saved query's full result, the ids of the feature groups it read, which become the export's lineage parents, the hash of the definition that ran, and whether its sources were pinned.

    `pinVersions` makes the gateway read each source at the head of its Delta log, so a commit during the query cannot mix two versions of a source into the rows.
    The gateway answers unpinned when a source is not a Delta feature group or its log cannot be read.
    """
    response = api._gateway_request(
        "POST",
        sp,
        "query",
        body={"savedQuery": saved_query, "cache": False, "pinVersions": True},
        accept=_ARROW_STREAM,
        # Each query holds its slot at most the query timeout, so one frees up within it.
        busy_seconds=api._query_timeout_seconds(),
    )
    if not response.headers.get("Content-Type", "").startswith(_ARROW_STREAM):
        raise SemanticLayerException(
            f"The gateway answered saved query '{saved_query}' without an Arrow stream."
        )
    table, _ = _read_arrow_stream(sp, response)
    max_rows = response.headers.get("X-Semantic-Max-Rows")
    flagged = response.headers.get("X-Semantic-Truncated", "").lower() == "true"
    # The gateway streams Arrow, so its headers go out before it knows whether the cap
    # cut the result: one that fills the cap counts as cut, whatever the flag says.
    at_cap = bool(max_rows) and table.num_rows >= int(max_rows)
    if flagged or at_cap:
        raise SemanticLayerException(
            f"Saved query '{saved_query}' reached the gateway's cap of {max_rows} "
            "rows, so it may be incomplete and nothing was written. Narrow the "
            "saved query, or raise the gateway's MAX_ROWS.",
            error_code="TRUNCATED",
        )
    read = response.headers.get("X-Semantic-Feature-Groups", "")
    return (
        table,
        [int(fg_id) for fg_id in read.split(",") if fg_id.strip()],
        response.headers.get("X-Semantic-Definition"),
        "X-Semantic-Source-Versions" in response.headers,
    )


def _logical_time() -> datetime.datetime:
    """The execution's logical date as naive UTC, or now for an execution without one."""
    import pandas as pd

    value = os.environ.get("HOPS_LOGICAL_DATE")
    if not value:
        return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    instant = pd.Timestamp(value)
    if instant.tzinfo is not None:
        instant = instant.tz_convert("UTC").tz_localize(None)
    return instant.to_pydatetime()


def _window_start(logical_time: datetime.datetime, lookback: str) -> datetime.datetime:
    """`logical_time` minus a lookback such as `7 days`, truncated to the lookback's unit, so the window starts on a whole hour, day, week or month.

    Raises:
        hopsworks.client.exceptions.SemanticLayerException: If `lookback` is not a count and one of the units an export's `lookback` takes.
    """
    import pandas as pd

    match = re.fullmatch(r"\s*(\d+)\s*([A-Za-z]+?)s?\s*", lookback)
    unit = match.group(2).lower() if match else None
    if unit not in _LOOKBACK_UNITS:
        raise SemanticLayerException(
            f"Lookback {lookback!r} is not a count of hours, days, weeks or months, such as '7 days'."
        )
    offset = pd.DateOffset(**{f"{unit}s": int(match.group(1))})
    return _truncate((pd.Timestamp(logical_time) - offset).to_pydatetime(), unit)


def _truncate(instant: datetime.datetime, unit: str) -> datetime.datetime:
    """The start of the hour, day, week or month that holds `instant`; weeks start on Monday."""
    if unit == "hour":
        return instant.replace(minute=0, second=0, microsecond=0)
    midnight = instant.replace(hour=0, minute=0, second=0, microsecond=0)
    if unit == "month":
        return midnight.replace(day=1)
    if unit == "week":
        return midnight - datetime.timedelta(days=instant.weekday())
    return midnight


@_uses_pyarrow
def _rows_from(table: pa.Table, column: str, start: datetime.datetime) -> pa.Table:
    """The rows whose `column` is at or after `start`, a naive UTC datetime; a null is not."""
    import pyarrow as pa
    import pyarrow.compute as pc

    values = table[column]
    bound = start.date() if pa.types.is_date(values.type) else start
    return table.filter(pc.greater_equal(values, pa.scalar(bound, type=values.type)))


# endregion
