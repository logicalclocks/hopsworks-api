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
"""Semantic projects of the Hopsworks Semantic Layer, their builds, and the tables, metrics and saved queries they serve."""

from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass, field
from typing import TYPE_CHECKING, Any, Literal

import humps
import requests
from hopsworks_apigen import public
from hopsworks_common import usage, util
from hopsworks_common.client.exceptions import (
    SemanticBuildException,
    SemanticLayerException,
)
from hopsworks_common.constants import _temp_dir
from hopsworks_common.core.constants import HAS_PYARROW
from hopsworks_common.decorators import _uses_polars, _uses_pyarrow


if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    import pandas as pd
    import polars as pl
    import pyarrow as pa
    from hopsworks_common.core.semantic_layer_api import SemanticLayerApi
    from hopsworks_common.execution import Execution


_FINAL_BUILD_STATUSES = frozenset({"VALID", "INVALID", "FAILED"})
_COMPILE_POLL_SECONDS = 2.0
_COMPILE_TIMEOUT_SECONDS = 600.0
_DATAFRAME_TYPES = ("default", "pandas", "polars", "pyarrow", "python")
# The build document format `get_artifact` reads.
_ARTIFACT_FORMAT_VERSION = 3
# Query history fields as the control plane names them, and the columns query_history() gives them.
_HISTORY_COLUMNS = {
    "executionId": "execution_id",
    "user": "user",
    "surface": "surface",
    "buildId": "build_id",
    "status": "status",
    "error": "error",
    "rows": "rows",
    "startedAt": "started_at",
    "finishedAt": "finished_at",
    "durationMs": "duration_ms",
    "cache": "cache",
    "trinoQueryId": "trino_query_id",
    "request": "request",
    "sql": "sql",
}


def _known_fields(cls: type, json_decamelized: dict[str, Any]) -> dict[str, Any]:
    # A newer backend may send fields this client does not know yet.
    return {
        key: value
        for key, value in json_decamelized.items()
        if key in cls.__dataclass_fields__
    }


@public("hopsworks.semantic_layer.SemanticIssue")
@dataclass
class SemanticIssue:
    """A validation error or warning found while compiling a semantic project.

    `level` is `ERROR` or `WARNING`; only errors make a build `INVALID`.
    `rule` is the validation that raised it, such as `UNIQUE_NAMES`.
    `file`, `line` and `column` locate it in the YAML, with `file` relative to the project's root path, and are `None` when the issue is not tied to one place.
    `element` names the definition it concerns, such as `calculation:orders.revenue` or `saved_query:revenue_by_country`.
    """

    level: str | None = None
    rule: str | None = None
    message: str | None = None
    file: str | None = None
    line: int | None = None
    column: int | None = None
    element: str | None = None

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticIssue | None:
        if not json_dict:
            return None
        return cls(**_known_fields(cls, humps.decamelize(json_dict)))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def __str__(self) -> str:
        location = ":".join(
            str(part)
            for part in (self.file, self.line, self.column)
            if part is not None
        )
        head = " ".join(
            part for part in (self.level, self.rule, location, self.element) if part
        )
        return f"{head}: {self.message}" if head else str(self.message)


@public("hopsworks.semantic_layer.SemanticBuild")
@dataclass
class SemanticBuild:
    """One compile of a semantic project's definitions, immutable once it ends.

    `status` is `COMPILING` while the compile runs, then `VALID`, `INVALID` when the definitions have errors, or `FAILED` when the compile could not run.
    Only a `VALID` build can serve queries.
    `git_commit` is the commit the definitions were read at, and `None` outside a git repository.
    `fingerprint` identifies the files compiled, so compiling unchanged files returns their existing build.
    `issues` is filled by [`SemanticProject.get_build`][hopsworks_common.semantic_layer.SemanticProject.get_build] and is `None` on builds from a listing.
    """

    id: int | None = None
    semantic_project_id: int | None = None
    git_commit: str | None = None
    fingerprint: str | None = None
    status: str | None = None
    error_count: int | None = None
    warning_count: int | None = None
    created: str | None = None
    creator: str | None = None
    issues: list[SemanticIssue] | None = None

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticBuild | None:
        if not json_dict:
            return None
        return cls._from_decamelized(humps.decamelize(json_dict))

    @classmethod
    def _from_decamelized(cls, json_decamelized: dict[str, Any]) -> SemanticBuild:
        fields = _known_fields(cls, json_decamelized)
        if fields.get("issues") is not None:
            fields["issues"] = [
                SemanticIssue(**_known_fields(SemanticIssue, issue))
                for issue in fields["issues"]
            ]
        return cls(**fields)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def json(self) -> str:
        return json.dumps(self, cls=util.Encoder)


@public("hopsworks.semantic_layer.SemanticExport")
@dataclass
class SemanticExport:
    """A saved query's export: a feature group that a job fills with the saved query's rows, on a schedule or on demand.

    An export is defined in the saved query's `.sql` file, under `meta.hopsworks.export` of its `config(...)` header, and is named after the saved query.
    `feature_group` and `version` name the Delta feature group it writes, by default the saved query's name and version 1.
    `feature_group_id` is the feature group its first run created, `None` before that run; later runs write that feature group and no other, so a feature group of that name the export did not create fails the run with `TARGET_EXISTS`.
    `primary_key` names the saved query's output columns that are the feature group's primary key, and `event_time` the output column that is its event time, `None` for a feature group without one.
    `schedule` is a Quartz cron expression, `None` to run only through [`SemanticProject.run_export`][hopsworks_common.semantic_layer.SemanticProject.run_export].
    `lookback`, a count of hours, days, weeks or months such as `7 days`, makes each run replace only the rows whose `event_time` is at or after the run's logical time minus the lookback, truncated to the lookback's unit; without it a run replaces every row.
    Either way the run computes the whole saved query and replaces the rows in one commit, keeping the feature group and its id.
    `last_status` is `NEVER_RUN`, `RUNNING`, `SUCCEEDED`, `FAILED`, `TRUNCATED` (the result reached the gateway's row cap, so it may be incomplete and nothing was written), `TARGET_EXISTS`, `OWNER_NOT_DATA_OWNER` (the semantic project has no owner, or its owner is not a Data Owner or has a project role that does not allow Semantic layer: Run exports, so the export has no job), `JOB_ERROR` or `DISABLED`, and `last_message` says more.
    `last_rows` is the number of rows the last run wrote.
    `definition` is a hash of what a run exports, the one [`SemanticProject.list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries] gives for the saved query.
    """

    name: str | None = None
    saved_query: str | None = None
    feature_group: str | None = None
    feature_group_id: int | None = None
    version: int | None = None
    primary_key: list[str] = field(default_factory=list)
    event_time: str | None = None
    schedule: str | None = None
    lookback: str | None = None
    enabled: bool | None = None
    job_name: str | None = None
    last_status: str | None = None
    last_run: str | None = None
    last_rows: int | None = None
    last_message: str | None = None
    definition: str | None = None

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticExport | None:
        if not json_dict:
            return None
        json_decamelized = humps.decamelize(json_dict)
        # The control plane's listing names it `rows`.
        json_decamelized.setdefault("last_rows", json_decamelized.get("rows"))
        json_decamelized.setdefault("saved_query", json_decamelized.get("name"))
        fields = _known_fields(cls, json_decamelized)
        fields["primary_key"] = list(fields.get("primary_key") or [])
        return cls(**fields)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticServing")
@dataclass
class SemanticServing:
    """The build a semantic project answers queries from.

    `build_id` is that build.
    `stale` is set while it is older than the project's newest compile, because that compile is invalid or still running.
    `session_seconds` is how long the gateway keeps each caller's view of the project, which a newly served build can take to show; `None` when the gateway does not say.
    """

    build_id: int | None = None
    stale: bool = False
    session_seconds: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticFile")
@dataclass
class SemanticFile:
    """A definition file of a semantic project: a `.yml`, `.yaml`, `.sql` or `.md` file under its root path.

    A compile reads the YAML files with a top-level `knowledge:` key, the `.sql` files that start with a `config(metricflow=true, ...)` header, which are the saved queries, and the `.md` files a `pages:` entry names.
    `path` is relative to the project's root path, such as `models/orders.yml`.
    `size` is its length in bytes.
    `etag` identifies its content, so a save or delete can name the version it read: pass it to [`SemanticProject.save_file`][hopsworks_common.semantic_layer.SemanticProject.save_file] or [`SemanticProject.delete_file`][hopsworks_common.semantic_layer.SemanticProject.delete_file].
    `content` is its text, filled by [`SemanticProject.read_file`][hopsworks_common.semantic_layer.SemanticProject.read_file] and by a save, and `None` on files from a listing.
    """

    path: str | None = None
    size: int | None = None
    etag: str | None = None
    content: str | None = None

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticFile | None:
        if not json_dict:
            return None
        return cls(**_known_fields(cls, humps.decamelize(json_dict)))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticQueryResult")
@dataclass
class SemanticQueryResult:
    """The rows of a query together with what the gateway says about the run that produced them.

    `rows` are the rows as [`SemanticProject.query`][hopsworks_common.semantic_layer.SemanticProject.query] returns them, in the `dataframe_type` asked for.
    `sql` is the Trino statement the query compiled to, which ran on the query engine.
    `build_id` is the build that answered, and `stale` is set when the project's newest compile is invalid, failed or still running, so a newer definition may not be served yet; a `PINNED` project that serves an older build after a valid compile is not stale.
    `truncated` is set when the gateway's row cap cut the result; a result returned as an Arrow stream that exactly fills the cap is counted as cut, since the stream cannot say.
    `cache` is `hit` when the gateway's result cache answered, `miss` when the query ran, its result kept only when it fits in the cache, and `bypass` when the cache was not used.
    A value the gateway did not send is `None`.
    """

    rows: Any = None
    sql: str | None = None
    build_id: int | None = None
    stale: bool | None = None
    truncated: bool | None = None
    cache: str | None = None


@public("hopsworks.semantic_layer.SemanticProject")
class SemanticProject:
    """MetricFlow definitions in a HopsFS directory, compiled into builds and queried through the semantic gateway.

    Get one with [`SemanticLayerApi.get_project`][hopsworks_common.core.semantic_layer_api.SemanticLayerApi.get_project].
    Discovery and queries are answered from the current build, which is the last valid one; an answer from a build older than the newest compile logs a warning.

    A query is one statement of MetricFlow SQL: SQL over the project's datasets, entities, constellations and saved queries, named `<table>` or `<semantic project>.<table>`.
    A metric is read with `AGG(<metric>)`, and a field across a relationship as `<relationship>.<field>`.
    It compiles to Trino SQL over the feature groups the definitions are bound to, and runs as the caller.

    Example: Compile, discover and query
        ```python
        import hopsworks

        project = hopsworks.login()
        sl = project.get_semantic_layer_api()
        sales = sl.get_project("sales")

        sales.compile()
        for metric in sales.list_metrics():
            print(metric["name"], metric["label"])

        df = sales.query(
            "SELECT customer.country AS country, AGG(revenue) AS revenue "
            "FROM orders WHERE status <> 'cancelled' "
            "GROUP BY 1 ORDER BY 2 DESC LIMIT 100"
        )
        ```
    """

    def __init__(
        self,
        id: int | None = None,
        project_id: int | None = None,
        name: str | None = None,
        root_path: str | None = None,
        git_repository_id: int | None = None,
        deployment_mode: str | None = None,
        current_build_id: int | None = None,
        latest_build: dict[str, Any] | SemanticBuild | None = None,
        creator: str | None = None,
        owner: str | None = None,
        created: str | None = None,
        missing_mandatory_tags: list[dict[str, Any] | str] | None = None,
        tags: list[dict[str, Any]] | None = None,
        semantic_layer_api: SemanticLayerApi | None = None,
        **kwargs,
    ) -> None:
        self._id = id
        self._project_id = project_id
        self._name = name
        self._root_path = root_path
        self._git_repository_id = git_repository_id
        self._deployment_mode = deployment_mode
        self._current_build_id = current_build_id
        self._latest_build = (
            SemanticBuild._from_decamelized(latest_build)
            if isinstance(latest_build, dict)
            else latest_build
        )
        self._creator = creator
        self._owner = owner
        self._created = created
        self._missing_mandatory_tags = [
            tag["name"] if isinstance(tag, dict) else tag
            for tag in missing_mandatory_tags or []
        ]
        # Present only when the response was expanded with its tags; get_tags() reads them otherwise.
        self._tags = None if tags is None else {t["name"]: t.get("value") for t in tags}
        self._semantic_layer_api = semantic_layer_api

    @classmethod
    def from_response_json(
        cls,
        json_dict: dict[str, Any] | None,
        semantic_layer_api: SemanticLayerApi | None = None,
    ) -> SemanticProject | None:
        if not json_dict:
            return None
        return cls(**humps.decamelize(json_dict), semantic_layer_api=semantic_layer_api)

    def update_from_response_json(self, json_dict: dict[str, Any]) -> SemanticProject:
        self.__init__(
            **humps.decamelize(json_dict),
            semantic_layer_api=self._semantic_layer_api,
        )
        return self

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self._id,
            "project_id": self._project_id,
            "name": self._name,
            "root_path": self._root_path,
            "git_repository_id": self._git_repository_id,
            "deployment_mode": self._deployment_mode,
            "current_build_id": self._current_build_id,
            "latest_build": self._latest_build.to_dict()
            if self._latest_build
            else None,
            "creator": self._creator,
            "owner": self._owner,
            "created": self._created,
            "missing_mandatory_tags": self._missing_mandatory_tags,
            **({"tags": self._tags} if self._tags is not None else {}),
        }

    def json(self) -> str:
        return json.dumps(self, cls=util.Encoder)

    def __repr__(self) -> str:
        return (
            f"SemanticProject(name={self._name!r}, id={self._id!r}, "
            f"current_build_id={self._current_build_id!r})"
        )

    @public
    @property
    def id(self) -> int | None:
        """Id of the semantic project, which an Arrow Flight SQL client sends as the `environmentid` header to resolve unqualified table names to it."""
        return self._id

    @public
    @property
    def project_id(self) -> int | None:
        """Id of the Hopsworks project that owns the semantic project."""
        return self._project_id

    @public
    @property
    def name(self) -> str | None:
        """Name of the semantic project, unique within its Hopsworks project, which qualifies its tables in a statement as `<name>.<table>`."""
        return self._name

    @public
    @property
    def root_path(self) -> str | None:
        """HopsFS directory the definitions are read from."""
        return self._root_path

    @public
    @property
    def git_repository_id(self) -> int | None:
        """Id of the Hopsworks git repository holding `root_path`, whose pulls and checkouts recompile the project."""
        return self._git_repository_id

    @public
    @property
    def deployment_mode(self) -> str | None:
        """`FOLLOW` to serve every new valid build, or `PINNED` to serve a build until another is promoted."""
        return self._deployment_mode

    @public
    @property
    def current_build_id(self) -> int | None:
        """Id of the build that answers queries, or `None` until a build is valid."""
        return self._current_build_id

    @public
    @property
    def latest_build(self) -> SemanticBuild | None:
        """The newest build, which may be invalid or still compiling."""
        return self._latest_build

    @public
    @property
    def creator(self) -> str | None:
        """Username of the member who registered the semantic project, and its first owner."""
        return self._creator

    @public
    @property
    def owner(self) -> str | None:
        """Username of the member the export jobs run as, or `None` when that member's account no longer exists.

        Hand it to another Data Owner with [`transfer_ownership`][hopsworks_common.semantic_layer.SemanticProject.transfer_ownership].
        """
        return self._owner

    @public
    @property
    def created(self) -> str | None:
        """When the semantic project was registered, as an ISO-8601 UTC timestamp."""
        return self._created

    @public
    @property
    def missing_mandatory_tags(self) -> list[str]:
        """Names of the mandatory semantic project tags the project lacks, empty when it has them all or on a community cluster."""
        return self._missing_mandatory_tags

    # region Builds

    @public
    @usage._method_logger
    def compile(self, wait: bool = True) -> SemanticBuild:
        """Compile the definitions under `root_path` into a build.

        In `FOLLOW` mode a valid build starts answering queries at once; in `PINNED` mode it waits for [`promote`][hopsworks_common.semantic_layer.SemanticProject.promote].
        An invalid build never answers queries, so the project keeps serving its last valid build.

        Parameters:
            wait: Whether to block until the compile ends; without it the build is returned in status `COMPILING`.

        Returns:
            The build, in a final status when `wait` is set.

        Raises:
            hopsworks.client.exceptions.SemanticBuildException: When `wait` is set and the build is `INVALID` or `FAILED`; its `issues` say what to fix.
            hopsworks.client.exceptions.SemanticLayerException: When `wait` is set and the compile has not ended after ten minutes.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        api = self._semantic_layer_api
        if not wait:
            build = api._compile(self, wait)
            self._latest_build = build
            return build
        # One budget for the whole wait, every request included: the server's own wait and the polls.
        start = time.monotonic()

        def budget() -> tuple[float, float]:
            # Elapsed time rather than a deadline: when the clock has not ticked, (t + 600) - t can round above 600.
            remaining = _COMPILE_TIMEOUT_SECONDS - (time.monotonic() - start)
            if remaining <= 0:
                raise SemanticLayerException(
                    f"The compile of semantic project '{self._name}' has not ended after "
                    f"{_COMPILE_TIMEOUT_SECONDS:.0f} seconds."
                )
            return (min(30.0, remaining), remaining)

        try:
            build = api._compile(self, wait, timeout=budget())
            while build.status not in _FINAL_BUILD_STATUSES:
                time.sleep(_COMPILE_POLL_SECONDS)
                build = api._get_build(self, build.id, timeout=budget())
            # A compile in FOLLOW mode moves the build queries use.
            self.update_from_response_json(api._get(self, timeout=budget()))
            if build.status == "VALID":
                return build
            if build.issues is None:
                build = api._get_build(self, build.id, timeout=budget())
        except requests.Timeout as err:
            raise SemanticLayerException(
                f"The compile of semantic project '{self._name}' has not ended after "
                f"{_COMPILE_TIMEOUT_SECONDS:.0f} seconds."
            ) from err
        raise SemanticBuildException(self._name, build)

    @public
    @usage._method_logger
    def get_builds(self) -> list[SemanticBuild]:
        """The project's retained builds, newest first, without their issues.

        Returns:
            The builds.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._semantic_layer_api._get_builds(self)

    @public
    @usage._method_logger
    def get_build(self, build_id: int) -> SemanticBuild:
        """One build with its validation issues.

        Parameters:
            build_id: Id of the build.

        Returns:
            The build, with `issues` filled.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the build does not exist or the backend encounters an error.
        """
        return self._semantic_layer_api._get_build(self, build_id)

    @public
    @usage._method_logger
    def promote(self, build_id: int) -> SemanticProject:
        """Make a valid build the one that answers queries, in either deployment mode.

        In `FOLLOW` mode the next valid compile replaces it again.
        This object is updated in place.

        Parameters:
            build_id: Id of a `VALID` build of this project.

        Returns:
            This semantic project, with its new `current_build_id`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the build is not valid or the backend encounters an error.
        """
        return self.update_from_response_json(
            self._semantic_layer_api._promote(self, build_id)
        )

    @public
    @usage._method_logger
    def update(
        self,
        root_path: str | None = None,
        deployment_mode: Literal["FOLLOW", "PINNED"] | None = None,
    ) -> SemanticProject:
        """Change where the definitions are read from, or which build answers queries.

        A new root path compiles the definitions again in the background, and the git repository becomes the one the new root path is in.
        A setting left as `None` keeps its value; the name cannot change.
        This object is updated in place.

        Parameters:
            root_path: Directory of the definitions, relative to the project, under `/hopsfs/`, or `/Projects/<project>/...`.
            deployment_mode: `FOLLOW` serves every new valid build; `PINNED` serves a build until another is promoted.

        Returns:
            This semantic project, with its new settings.

        Raises:
            ValueError: If no setting is given.
            hopsworks.client.exceptions.RestAPIError: If the path is outside the project or the backend encounters another error.
        """
        if root_path is None and deployment_mode is None:
            raise ValueError("Give at least one of root_path and deployment_mode.")
        return self.update_from_response_json(
            self._semantic_layer_api._update(self, root_path, deployment_mode)
        )

    @public
    @usage._method_logger
    def transfer_ownership(self, email: str) -> SemanticProject:
        """Hand the semantic project over to another Data Owner of the Hopsworks project.

        The export jobs run as the owner, so they run as the new owner from then on.
        The caller must be a Data Owner whose project role allows Semantic layer: Run exports, and need not be the current owner, so a semantic project whose owner left the project can still be handed over.
        Removing the owner from the project with [`Project.remove_member`][hopsworks_common.project.Project.remove_member] hands their semantic projects over as part of the removal.
        `creator` keeps naming the member who registered the semantic project.
        This object is updated in place.

        Example:
            ```python
            sales = project.get_semantic_layer_api().get_project("sales")
            sales.transfer_ownership("carol@example.com")
            print(sales.owner)
            ```

        Parameters:
            email: Email address of the Data Owner who becomes the owner; their project role must allow Semantic layer: Run exports.

        Returns:
            This semantic project, with its new `owner`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the caller may not hand the semantic project over, the new owner is not a Data Owner of the project who may run exports, in which case the message gives the reason, or the backend encounters another error.
        """
        return self.update_from_response_json(
            self._semantic_layer_api._transfer_ownership(self, email)
        )

    @public
    @usage._method_logger
    def get_artifact(self, build_id: int | None = None) -> dict[str, Any]:
        """The compiled document of a valid build: the MetricFlow definitions it was compiled from and the feature groups its datasets were bound to.

        A build never changes, so its artifact can be kept for as long as the build is.
        It is the place to read which feature group and columns a dataset stands for, which the catalog does not say.

        Example: The feature group behind each dataset
            ```python
            artifact = sales.get_artifact()
            for dataset, relation in artifact["relations"].items():
                print(dataset, relation["table"], relation.get("featureGroupId"))
            ```

        Parameters:
            build_id: Id of a `VALID` build of this project; by default the build that answers queries, read from the backend, so this object's `current_build_id` is updated too.

        Returns:
            A dict with `formatVersion` (3), `compiler` (`{"package", "version"}`, the MetricFlow package that compiled it), `fragments` (the definitions as compiled), `pages`, `queries` (the saved queries, as [`list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries] gives them), `relations` and `issues` (the build's warnings).
            `relations` maps each dataset's name to `{"catalog", "schema", "table", "columns"}`, with `columns` a dict of column name to type, `featureGroupId` when the relation is a feature group and `sourceColumns` (feature name to table column) when a feature is named unlike its column.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If `build_id` is not given and the project has no build that answers queries, or if the build's artifact is not in format version 3 with its `relations`, as the artifact of a build an earlier release compiled is not: compile the semantic project again.
            hopsworks.client.exceptions.RestAPIError: If the build is not one of this project's, is not valid and so has no artifact, or the backend encounters another error.
        """
        api = self._semantic_layer_api
        if build_id is None:
            self.update_from_response_json(api._get(self, None))
            build_id = self._current_build_id
            if build_id is None:
                raise SemanticLayerException(
                    f"Semantic project '{self._name}' has no valid build yet, so there is "
                    "no artifact to read. Compile it and fix its errors first.",
                    error_code="SEMANTIC_LAYER_NO_VALID_BUILD",
                )
        else:
            # Looked up through this semantic project first, so a build of another one is refused.
            api._get_build(self, build_id)
        artifact = api._artifact(build_id)
        version = (artifact or {}).get("formatVersion")
        if version != _ARTIFACT_FORMAT_VERSION or not isinstance(
            artifact.get("relations"), dict
        ):
            raise SemanticLayerException(
                f"The artifact of build {build_id} of semantic project '{self._name}' is in "
                f"format version {version}, or lacks its relations; this client reads version "
                f"{_ARTIFACT_FORMAT_VERSION}. Compile the semantic project again."
            )
        return artifact

    # endregion

    # region Definition files

    @public
    @usage._method_logger
    def validate(self, files: Mapping[str, str | None] | None = None) -> SemanticBuild:
        """Check the definitions as a compile would, without storing a build or changing what answers queries.

        The check is the whole compile: the files are parsed, each dataset's feature group is resolved, and every calculation, relationship, metric and saved query is compiled.
        `files` are laid over the files stored under `root_path`, so a draft can be checked before it is saved: keep an unconfirmed draft out of the root path, where the next background compile would pick it up.

        Example: Check a drafted saved query before saving it
            ```python
            with open("units_by_country.sql") as draft_file:
                draft = draft_file.read()
            checked = sales.validate({"models/units_by_country.sql": draft})
            if checked.status == "VALID":
                sales.save_file("models/units_by_country.sql", draft)
                sales.compile()
            else:
                for issue in checked.issues:
                    print(issue.rule, issue.file, issue.line, issue.message)
            ```

        Parameters:
            files:
                Unsaved files, each a path relative to `root_path` to the text to check in place of the stored file, or in addition to the stored files when there is none at that path.
                A path given as `None` is checked as if its stored file were deleted.

        Returns:
            A build that was not stored: its `status` is `VALID` or `INVALID`, `error_count`, `warning_count` and `issues` are filled, and `id`, `fingerprint`, `git_commit`, `created` and `creator` are `None`.
            Each issue has its `rule`, `message`, `file`, `line`, `column` and `element`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If a path is refused, with status 429 when the cluster is busy with other validations, or if the backend encounters another error.
        """
        return self._semantic_layer_api._validate(self, files)

    @public
    @usage._method_logger
    def list_files(self) -> list[SemanticFile]:
        """The definition files stored under `root_path` now, which may be newer than the build that answers queries.

        Returns:
            The files a compile reads, each with its path, size and ETag, without its content.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._semantic_layer_api._files(self)

    @public
    @usage._method_logger
    def read_file(self, path: str) -> SemanticFile:
        """One definition file with its text and its ETag.

        Parameters:
            path: Path of the file relative to `root_path`, such as `models/orders.yml` or `models/revenue_by_country.sql`.

        Returns:
            The file, with `content` and `etag` filled.

        Raises:
            ValueError: Before any request, for a `path` that is not relative, does not end in `.yml`, `.yaml`, `.sql` or `.md`, has an empty, `.` or `..` component, or contains `:`, a backslash, `%`, `;` or a control character.
            hopsworks.client.exceptions.SemanticLayerException: With status 404 if the file does not exist, 400 for a path in a directory a compile does not read, or if the backend refuses the request for another reason.
        """
        return self._semantic_layer_api._read_file(self, path)

    @public
    @usage._method_logger
    def save_file(
        self, path: str, content: str, etag: str | None = None
    ) -> SemanticFile:
        """Create a definition file, or replace the version of it that was read.

        A save never overwrites a change it has not seen.
        Without `etag` the file is created, and the save is refused when a file exists at `path`.
        With the `etag` of [`read_file`][hopsworks_common.semantic_layer.SemanticProject.read_file] or of an earlier save, the file is replaced, and the save is refused when it has changed since or no longer exists.
        A save does not compile: call [`compile`][hopsworks_common.semantic_layer.SemanticProject.compile] to build and serve the change at once, or leave it to the next background compile.
        Files in a Hopsworks git repository cannot be saved here.

        Example: Change a file that others may be editing
            ```python
            file = sales.read_file("models/orders.yml")
            saved = sales.save_file(file.path, file.content.replace("Revenue", "Net revenue"), etag=file.etag)
            ```

        Parameters:
            path: Path of the file relative to `root_path`, ending in `.yml`, `.yaml`, `.sql` or `.md`; missing directories are created.
            content: Text of the file, at most 1 MiB as UTF-8.
            etag: `None` to create the file only if it does not exist, the file's ETag to replace only that version, or `"*"` to replace whatever version exists.

        Returns:
            The file as saved, with its new `etag`.

        Raises:
            ValueError: Before any request, for a `path` that [`read_file`][hopsworks_common.semantic_layer.SemanticProject.read_file] refuses.
            hopsworks.client.exceptions.SemanticLayerException:
                With status 412 when the file is not the version `etag` names or, for a create, exists already; nothing was written, so read the file again and repeat the change.
                With status 409 when the project's files cannot be changed here, and 400 for a refused path or content.
        """
        return self._semantic_layer_api._save_file(self, path, content, etag)

    @public
    @usage._method_logger
    def delete_file(self, path: str, etag: str) -> None:
        """Delete the version of a definition file that was read.

        Like a save, a delete does not compile.

        Parameters:
            path: Path of the file relative to `root_path`.
            etag: The file's ETag, to delete only that version, or `"*"` to delete whatever version exists.

        Raises:
            ValueError: Before any request, for a `path` that [`read_file`][hopsworks_common.semantic_layer.SemanticProject.read_file] refuses.
            hopsworks.client.exceptions.SemanticLayerException:
                With status 412 when the file is not the version `etag` names or no longer exists; nothing was deleted.
                With status 409 when the project's files cannot be changed here.
        """
        self._semantic_layer_api._delete_file(self, path, etag)

    # endregion

    # region Tags

    @public
    @usage._method_logger
    def add_tag(self, name: str, value: Any) -> None:
        """Attach a schematised tag to the semantic project, or replace its value.

        The tag schema `name` must exist, and `value` must match it; administrators create the schemas.
        The value can be any JSON value: a string, number, boolean, list or object.
        Schematised tags need Hopsworks Enterprise; other editions refuse the request.

        ```python
        sales.add_tag("ownership", {"owner": "finance", "certified": True})
        ```

        Parameters:
            name: Name of the tag schema.
            value: Value of the tag.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the schema does not exist, the value does not match it, or the backend encounters another error.
        """
        self._semantic_layer_api._add_tag(self, name, value)

    @public
    @usage._method_logger
    def delete_tag(self, name: str) -> None:
        """Remove a tag from the semantic project.

        A tag that a mandatory tag rule requires can still be removed; the project then lists it as missing.

        Parameters:
            name: Name of the tag schema.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._semantic_layer_api._delete_tag(self, name)

    @public
    def get_tag(self, name: str) -> Any | None:
        """The value of one tag attached to the semantic project.

        Parameters:
            name: Name of the tag schema.

        Returns:
            The tag value, or `None` if the project has no such tag.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._semantic_layer_api._get_tag(self, name)

    @public
    def get_tags(self) -> dict[str, Any]:
        """Every tag attached to the semantic project.

        Metric tags are not included: they are part of each metric's definition, and [`list_metrics`][hopsworks_common.semantic_layer.SemanticProject.list_metrics] gives them.

        Returns:
            Tag schema names to tag values, empty when the project has none.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._semantic_layer_api._get_tags(self)

    # endregion

    # region Discovery

    @public
    def for_member(self, token: str) -> MemberSemanticProject:
        """This semantic project as the member a token names, for code that answers several people, such as an app created with `semantic_access`.

        Every call of the returned object sends `token` in place of the process login, as `as_member` does.
        Bind the token of each request as the request arrives, and drop the bound object with the request: a member token is valid for five minutes.

        Example: Query as the member who sent the request
            ```python
            token = request.headers.get("X-Hopsworks-User-Token")
            if not token:
                abort(401)
            rows = sales.for_member(token).query(sql, dataframe_type="python")
            ```

        Parameters:
            token: A member token, the value of the `X-Hopsworks-User-Token` header of a member's request to an app created with `semantic_access`.

        Returns:
            The semantic project bound to that member.

        Raises:
            ValueError: If `token` is empty or `None`.
        """
        if not token:
            raise ValueError(
                "for_member needs a member token, the value of the "
                "X-Hopsworks-User-Token header of a member's request; it got none."
            )
        return MemberSemanticProject(self, token)

    @public
    @usage._method_logger
    def catalog(
        self, table: str | None = None, as_member: str | None = None
    ) -> dict[str, Any]:
        """The tables the current build serves and their fields: everything a query can name.

        A table is a dataset, an entity, a constellation or a saved query.
        A field's `kind` says how a query reads it.
        A `column`, `calculation`, `attribute`, `key` or `role` is selected, grouped and filtered by its name.
        A `metric` is read with `AGG(<name>)`.
        A `relationship`, and a `role` with a `target`, leads to the fields of its `target` table, as in `customer.country`.

        Example: The fields of one table
            ```python
            for field in sales.catalog(table="orders")["tables"][0]["fields"]:
                print(field["name"], field["kind"], field.get("datatype"))
            ```

        Warning: `as_member=None` sends the request as the process login
            Without a member token the request carries the credential of the process that called `hopsworks.login()`, such as the member who started an app, and is answered with what that login may read.
            Code that answers several people binds each request's token with [`for_member`][hopsworks_common.semantic_layer.SemanticProject.for_member], which refuses an empty token.

        Parameters:
            table: Name of one table, to leave out the others.
            as_member:
                A member token, the value of the `X-Hopsworks-User-Token` header of a member's request to an app created with `semantic_access`.
                The request is sent as that member in place of the process login, and the token is not kept.
                `None` sends it as the process login.

        Returns:
            A dict with `tables`, `buildId` (the build that answered) and `stale`.
            Each table is `{"name", "type", "label", "description", "fields"}`, with `type` one of `dataset`, `entity`, `constellation` and `saved_query`.
            Each field is `{"name", "kind", "datatype", "label", "description", "expr", "target", "tags", "groupBy"}`.
            `groupBy` is on a metric with a window that orders by a column, and lists what a query that reads the metric must group by, as SQL.
            A key that does not apply is left out, as `datatype`, a Trino type, is when MetricFlow cannot infer it.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example because no build is valid yet or the table is unknown, or with status 401 when it does not accept `as_member`.
        """
        return self._semantic_layer_api._catalog(self, table, as_member)

    @public
    @usage._method_logger
    def list_metrics(
        self, tags: str | Sequence[str] | None = None, as_member: str | None = None
    ) -> list[dict[str, Any]]:
        """Every metric of the current build: the aggregate calculations of its datasets and the metrics of its constellations.

        A metric belongs to its table and is read from it, as in `SELECT AGG(revenue) FROM orders`.

        Parameters:
            tags: Tag schema names; only metrics whose definitions set all of them are listed.
            as_member: A member token to send the request as, as for [`catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog].

        Returns:
            The metrics, each a dict with `name` (`<table>.<field>`), `table`, `field`, `label`, `description`, `datatype`, `expr`, `tags` (tag schema name to value) and `group_by`.
            `group_by` lists what a query that reads the metric must group by, as SQL, such as `ordered_day` for a running total over days; it is empty for a metric that needs no grouping.
            A value the definition does not set is `None`, and `tags` is then empty.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example because no build is valid yet, or with status 401 when it does not accept `as_member`.
        """
        catalog = self._semantic_layer_api._catalog(self, None, as_member)
        return _metrics(catalog, _as_list(tags))

    @public
    @usage._method_logger
    def list_saved_queries(self, as_member: str | None = None) -> list[dict[str, Any]]:
        """Every saved query of the current build: a named MetricFlow SQL query its owners agreed on, defined in a `.sql` file.

        Run one by name with `saved_query=` on [`query`][hopsworks_common.semantic_layer.SemanticProject.query], or read it as a table in a statement of your own, as in `SELECT * FROM revenue_by_country`.

        Parameters:
            as_member: A member token to send the request as, as for [`catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog].

        Returns:
            The saved queries, each a dict with `name`, `sql` (its MetricFlow SQL), `file`, `columns` (its output column names) and `definition`, and with `label`, `description`, `tags` and `export` when its definition sets them.
            `export` is `{"name", "exportAs", "featureGroup", "version", "enabled", "primaryKey"}`, with `schedule`, `lookback` and `eventTime` when set.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example because no build is valid yet, or with status 401 when it does not accept `as_member`.
        """
        return self._semantic_layer_api._saved_queries(self, as_member)

    @public
    @usage._method_logger
    def search(
        self,
        query: str,
        limit: int = 10,
        offset: int = 0,
        types: str | Sequence[str] | None = None,
        as_member: str | None = None,
    ) -> dict[str, Any]:
        """Search the current build's definitions by their names, labels and descriptions.

        Example: Find the metrics about revenue
            ```python
            found = sales.search("revenue", types=["Metric", "Calculation"])
            objects = sales.get_objects([hit["id"] for hit in found["results"]])
            ```

        Parameters:
            query: Text to search for.
            limit: Maximum number of results, from 1 to 100.
            offset: Number of results to skip: pass an answer's `next_offset` for the next page.
            types: Object types to keep, as MetricFlow names them, such as `Dataset`, `Calculation`, `Metric` and `Page`; every type by default.
            as_member: A member token to send the request as, as for [`catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog].

        Returns:
            A dict with `results`, `total` (the matches across every page) and `next_offset`, `None` on the last page.
            Each result is `{"id", "type", "label", "description", "parent", "score"}`, with `id` such as `f:orders:revenue` and `parent` the id of its table.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example for a `limit` out of range, or with status 401 when it does not accept `as_member`.
        """
        return self._semantic_layer_api._search(
            self, query, limit, offset, _as_list(types), as_member
        )

    @public
    @usage._method_logger
    def get_objects(
        self, ids: str | Sequence[str], as_member: str | None = None
    ) -> dict[str, Any]:
        """The definitions of objects of the current build, by id.

        Parameters:
            ids: One to 100 object ids, from [`search`][hopsworks_common.semantic_layer.SemanticProject.search] or written by kind and name, such as `dataset:orders` or `metric:orders:revenue`.
            as_member: A member token to send the request as, as for [`catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog].

        Returns:
            Each id as given to its object, a dict as MetricFlow describes that type, or to `None` when the build has no such object.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example for text that is not an id, or with status 401 when it does not accept `as_member`.
        """
        return self._semantic_layer_api._objects(self, _as_list(ids), as_member)

    @public
    @usage._method_logger
    def serving(self) -> SemanticServing:
        """The build the gateway answers this project's queries from, and whether a newer compile is pending or invalid.

        The gateway keeps each caller's view of the project for up to `session_seconds` of the answer, a minute by default, so a newly served build can take that long to show.

        Returns:
            The serving build.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example because no build is valid yet.
        """
        return self._semantic_layer_api._serving(self)

    # endregion

    # region Queries

    @public
    @usage._method_logger
    def sql(
        self,
        sql: str | None = None,
        *,
        saved_query: str | None = None,
        as_member: str | None = None,
    ) -> str:
        """The Trino SQL a MetricFlow SQL statement or a saved query compiles to, without running it.

        Use it to check a statement before running it, or to show how a number is computed.

        Example:
            ```python
            print(sales.sql("SELECT AGG(revenue) FROM orders"))
            ```

        Parameters:
            sql: One MetricFlow SQL query; leave it out with `saved_query`.
            saved_query: Name of a saved query, from [`list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries], instead of `sql`.
            as_member: A member token to send the request as, as for [`catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog].

        Returns:
            The compiled statement, which reads only the feature groups the build is bound to.

        Raises:
            ValueError: Unless exactly one of `sql` and `saved_query` is given.
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the statement, for example for an unknown table, field or saved query, or with status 401 when it does not accept `as_member`.
        """
        return self._semantic_layer_api._sql(
            self, _statement(sql, saved_query), as_member
        )

    @public
    @usage._method_logger
    def query(
        self,
        sql: str | None = None,
        *,
        saved_query: str | None = None,
        cache: bool = True,
        dataframe_type: Literal[
            "default", "pandas", "polars", "pyarrow", "python"
        ] = "default",
        as_member: str | None = None,
        max_rows: int | None = None,
    ) -> pd.DataFrame | pl.DataFrame | pa.Table | list[dict[str, Any]]:
        """Run a MetricFlow SQL statement or a saved query on the query engine, as the caller, and return its rows.

        Results come back as an Arrow stream when `pyarrow` is installed, which keeps column types, and as JSON otherwise.
        The gateway caps the number of rows it returns, and a result that may have been cut by the cap logs a warning.
        `max_rows` lowers that cap for one query, without a warning when the result reaches it.
        The gateway may answer a repeated query from its result cache, which drops a result once a feature group the query reads has a new commit; a change of the caller's access reaches the cache within a minute.
        [`execute`][hopsworks_common.semantic_layer.SemanticProject.execute] runs the same query and also returns its compiled SQL, the build that answered and whether the result was cut or came from the cache.

        Example: Revenue by month, read across a relationship
            ```python
            df = sales.query(
                "SELECT DATE_TRUNC('month', ordered_at) AS month, customer.country, AGG(revenue) "
                "FROM orders GROUP BY 1, 2 ORDER BY 1"
            )
            ```

        Example: Run a saved query
            ```python
            df = sales.query(saved_query="revenue_by_country")
            ```

        Warning: `as_member=None` runs the query as the process login
            The rows are then those the login that called `hopsworks.login()` may read, such as the member who started an app.
            Code that answers several people runs each request's query through [`for_member`][hopsworks_common.semantic_layer.SemanticProject.for_member], which refuses an empty token.

        Parameters:
            sql: One MetricFlow SQL query; leave it out with `saved_query`.
            saved_query: Name of a saved query, from [`list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries], instead of `sql`.
            cache: Whether the gateway may answer from its result cache; `False` always runs the query on the engine.
            dataframe_type: `pandas`, which `default` means too, `polars`, `pyarrow`, or `python` for a list of rows, each a dict keyed by column name.
            as_member:
                A member token to run the query as, as for [`catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog].
                The rows are then what that member may read.
            max_rows:
                The most rows the gateway returns, 1 or more, below its own cap; `None` for the gateway's cap alone.
                It bounds what the gateway sends back, keeping the statement's order; a `LIMIT` in the statement also bounds what the query engine computes.
                [`execute`][hopsworks_common.semantic_layer.SemanticProject.execute] says whether the result was cut.

        Returns:
            The rows, one column per expression the statement selects.

        Raises:
            ValueError: For an unknown `dataframe_type`, a `max_rows` below 1, or unless exactly one of `sql` and `saved_query` is given.
            ModuleNotFoundError: When `dataframe_type` is `polars` or `pyarrow` and that package is not installed.
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the statement, the query engine fails to run it, or the result stops before its end, in which case no rows are returned and the query can be run again; with status 401 when the gateway does not accept `as_member`.
        """
        return self._run(
            sql, saved_query, cache, dataframe_type, as_member, max_rows
        ).rows

    @public
    @usage._method_logger
    def execute(
        self,
        sql: str | None = None,
        *,
        saved_query: str | None = None,
        cache: bool = True,
        dataframe_type: Literal[
            "default", "pandas", "polars", "pyarrow", "python"
        ] = "default",
        as_member: str | None = None,
        max_rows: int | None = None,
    ) -> SemanticQueryResult:
        """Run a query as [`query`][hopsworks_common.semantic_layer.SemanticProject.query] does, and return its rows together with what the gateway says about the run.

        Use it when the answer has to be explained or checked: to show the SQL behind a number, to tell a complete result from one the row cap cut, or to know whether the rows were computed now or read from the result cache.
        The arguments, the rows and the errors are those of `query`.

        Example: Show the SQL behind an answer, and refuse a cut result
            ```python
            result = sales.execute("SELECT customer.country, AGG(revenue) FROM orders GROUP BY 1")
            if result.truncated:
                raise RuntimeError("Narrow the query: the result was cut.")
            print(result.sql, result.build_id, result.cache)
            df = result.rows
            ```

        Parameters:
            sql: One MetricFlow SQL query; leave it out with `saved_query`.
            saved_query: Name of a saved query, instead of `sql`.
            cache: Whether the gateway may answer from its result cache; `False` always runs the query on the engine.
            dataframe_type: `pandas`, which `default` means too, `polars`, `pyarrow`, or `python` for a list of rows, each a dict keyed by column name.
            as_member: A member token to run the query as, as for [`catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog].
            max_rows: The most rows the gateway returns, 1 or more, as for `query`; `truncated` is set when the result had more, and also when it has exactly that many from an Arrow answer.

        Returns:
            The rows, and the compiled SQL, build, staleness, truncation and cache outcome of the run.

        Raises:
            ValueError: For an unknown `dataframe_type`, a `max_rows` below 1, or unless exactly one of `sql` and `saved_query` is given.
            ModuleNotFoundError: When `dataframe_type` is `polars` or `pyarrow` and that package is not installed.
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the statement, the query engine fails to run it, or the result stops before its end, in which case no rows are returned and the query can be run again; with status 401 when the gateway does not accept `as_member`.
        """
        return self._run(sql, saved_query, cache, dataframe_type, as_member, max_rows)

    def _run(
        self,
        sql: str | None,
        saved_query: str | None,
        cache: bool,
        dataframe_type: str,
        as_member: str | None,
        max_rows: int | None = None,
    ) -> SemanticQueryResult:
        if dataframe_type not in _DATAFRAME_TYPES:
            raise ValueError(
                f"dataframe_type {dataframe_type!r} is not one of {', '.join(_DATAFRAME_TYPES)}."
            )
        if max_rows is not None and (
            isinstance(max_rows, bool) or not isinstance(max_rows, int) or max_rows < 1
        ):
            raise ValueError(
                f"max_rows must be a whole number of 1 or more, not {max_rows!r}."
            )
        request = _statement(sql, saved_query)
        if not cache:
            request["cache"] = False
        if max_rows is not None:
            request["maxRows"] = max_rows
        result, answered = self._semantic_layer_api._execute(
            self, request, arrow=HAS_PYARROW, as_member=as_member
        )
        return SemanticQueryResult(
            rows=_to_dataframe(result, dataframe_type), **answered
        )

    # endregion

    # region Superset

    @public
    @usage._method_logger
    def create_dashboard(
        self,
        table: str | None = None,
        metrics: str | Sequence[str] | None = None,
        group_by: str | Sequence[str] | None = None,
        time_column: str | None = None,
        title: str | None = None,
        saved_query: str | None = None,
    ) -> dict[str, Any]:
        """Build a Superset dashboard of a table's metrics, owned by the caller, on the caller's own semantic connection in Superset.

        Each member has one such connection per Hopsworks project, on which every semantic project of the project is a schema named after it.
        The charts read a dataset of `table` in this semantic project's schema, which runs each chart as a query with the caller's access, so they show the numbers [`query`][hopsworks_common.semantic_layer.SemanticProject.query] returns.
        The dashboard has a line chart of each metric over `time_column`, a big number with a trendline for the first metric, a table broken down by `group_by`, and native filters on up to three of those columns.
        For a table without a date or timestamp column it has a big number of each metric's total instead of the charts over time.
        A dashboard of the same title that the caller owns is updated in place, keeping its id and URL, so calling this again does not duplicate it.
        A dashboard from a saved query is a table of the saved query's rows, on its own table in that schema.

        Example:
            ```python
            dashboard = sales.create_dashboard(
                "orders", ["revenue", "order_count"], group_by="status", time_column="ordered_at"
            )
            print(dashboard["url"])
            ```

        Parameters:
            table: The dataset or constellation whose metrics to chart; leave it out with `saved_query`.
            metrics: One to eight metrics of `table`, by their field names, such as `revenue`.
            group_by:
                Columns of `table` for the breakdown table and the native filters, by default its first text column.
                A field of a related dataset is named by its path, such as `customer.country`.
            time_column: The date or timestamp column of `table` the charts over time read, by default its first one.
            title: Title of the dashboard; without one, Hopsworks names it after the semantic project and the metrics or the saved query.
            saved_query: Name of a saved query whose columns the dashboard shows, instead of `table`, `metrics`, `group_by` and `time_column`.

        Returns:
            The dashboard's Superset `id`, its `title`, and the `url` that opens it through Hopsworks, such as `https://<host>/hopsworks-api/superset/superset/dashboard/12/?projectId=119`.

        Raises:
            ValueError: If `saved_query` is given with any of `table`, `metrics`, `group_by` and `time_column`, or without it unless both `table` and `metrics` are given.
            hopsworks.client.exceptions.SemanticLayerException:
                With status 404 and `error_code` 600001 (`SEMANTIC_LAYER_NOT_FOUND`) for an unknown table or saved query.
                With status 400 for a metric or `time_column` that is not one of the table's, or a `group_by` that names no column of the table or of a dataset it has a relationship to.
                With status 409 when the project has no valid build, or with `error_code` 600017 (`SEMANTIC_LAYER_DATASET_CONFLICT`) when the caller has a Superset dataset of the table's name that the semantic layer did not generate.
                With status 503 and `error_code` 600014 (`SEMANTIC_LAYER_DASHBOARDS_DISABLED`) when semantic dashboards are not available: Superset, its semantic dashboards or the project's Superset service is off.
                With status 503 and `error_code` 600015 (`SEMANTIC_LAYER_SUPERSET_ERROR`) when Superset did not answer.
        """
        if saved_query is not None:
            if table or _as_list(metrics) or _as_list(group_by) or time_column:
                raise ValueError(
                    "A dashboard from a saved query shows the saved query's columns: "
                    "leave out table, metrics, group_by and time_column."
                )
            request: dict[str, Any] = {"savedQuery": saved_query, "title": title}
        elif not table or not _as_list(metrics):
            raise ValueError("Give table and metrics, or saved_query.")
        else:
            request = {
                "table": table,
                "metrics": _as_list(metrics),
                "groupBy": _as_list(group_by),
                "timeColumn": time_column,
                "title": title,
            }
        response = self._semantic_layer_api._create_dashboard(
            self, {key: value for key, value in request.items() if value is not None}
        )
        return {
            "id": response["dashboardId"],
            "title": response.get("title"),
            "url": response["url"],
        }

    @public
    @usage._method_logger
    def explore_url(self, metric: str) -> str:
        """A link that opens a metric in Superset's Explore view, on the caller's own semantic connection in Superset.

        It creates the caller's dataset of the metric's table in this semantic project's schema on that connection, or refreshes its columns and metrics; no chart is saved until the caller saves one in Superset.

        Parameters:
            metric: Name of the metric, `<table>.<field>` as [`list_metrics`][hopsworks_common.semantic_layer.SemanticProject.list_metrics] gives it.

        Returns:
            The URL, through Hopsworks.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: For the same causes as [`create_dashboard`][hopsworks_common.semantic_layer.SemanticProject.create_dashboard].
        """
        return self._semantic_layer_api._explore_url(self, metric)

    # endregion

    # region Exports

    @public
    @usage._method_logger
    def exports(self) -> list[SemanticExport]:
        """The exports of the build that answers queries, each with the outcome of its last run.

        Returns:
            The exports, empty when no saved query defines one.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._semantic_layer_api._exports(self)

    @public
    @usage._method_logger
    def run_export(self, name: str, wait: bool = False) -> Execution:
        """Run an export now, outside its schedule, through its job.

        The job runs as the semantic project's [`owner`][hopsworks_common.semantic_layer.SemanticProject.owner] and records its outcome in the export's `last_status`; runs of one export never overlap, so starting a run while another is going is refused.
        Only a Data Owner of the project can start one.

        Parameters:
            name: Name of the export, which is its saved query's, from [`exports`][hopsworks_common.semantic_layer.SemanticProject.exports].
            wait: Whether to block until the job execution ends.

        Returns:
            The job execution; [`exports`][hopsworks_common.semantic_layer.SemanticProject.exports] says how many rows it wrote, or why it wrote none.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If there is no such export, the caller is not a Data Owner, or the backend encounters another error.
            hopsworks.client.exceptions.JobExecutionException: When `wait` is set and the execution failed.
        """
        return self._semantic_layer_api._start_export(self, name, wait)

    # endregion

    # region History

    @public
    @usage._method_logger
    def query_history(
        self,
        limit: int = 100,
        status: str | Sequence[str] | None = None,
        user: str | None = None,
    ) -> pd.DataFrame:
        """The most recent queries run on this semantic project, newest first, one row per execution attempt.

        Every query the gateway runs over REST or Arrow Flight SQL is recorded, failed and cancelled ones included; catalog listings, searches and requests that only compile SQL are not.
        Members see their own queries; Data Owners see every member's, and can narrow them to one with `user`.
        History is best effort and is kept for 30 days; the request, SQL and error of a query are dropped after `semantic_query_strip_details_after_days` (7 by default).

        Parameters:
            limit: Maximum number of queries returned.
            status: `SUCCEEDED`, `FAILED` or `CANCELLED`, or several of them.
            user: User name whose queries to return; only Data Owners can read other users' queries.

        Returns:
            One row per query with columns `execution_id`, `user`, `surface` (`REST` or `FLIGHT`), `build_id`, `status`, `error`, `rows`, `started_at`, `finished_at`, `duration_ms`, `cache`, `trino_query_id`, `request` (what was asked: the statement or the saved query) and `sql` (the compiled statement); `started_at` and `finished_at` are UTC timestamps.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If a filter is invalid or the backend encounters an error when handling the request.
        """
        import pandas as pd

        statuses = [s.upper() for s in _as_list(status)] if status else None
        items = self._semantic_layer_api._query_history(self, limit, statuses, user)
        frame = pd.DataFrame(
            [
                {_HISTORY_COLUMNS[k]: item.get(k) for k in _HISTORY_COLUMNS}
                for item in items
            ],
            columns=list(_HISTORY_COLUMNS.values()),
        )
        # A timestamp on a whole second comes without a fraction, so the format pandas 2 infers from the first row does not fit every row.
        # Its "ISO8601" format accepts both; pandas 1 has no such format and parses each ISO 8601 string on its own.
        iso8601 = (
            {"format": "ISO8601"} if int(pd.__version__.split(".")[0]) >= 2 else {}
        )
        for column in ("started_at", "finished_at"):
            frame[column] = pd.to_datetime(frame[column], utc=True, **iso8601)
        for column in ("build_id", "rows", "duration_ms"):
            frame[column] = frame[column].astype("Int64")
        return frame

    # endregion

    # region Clients

    @public
    @usage._method_logger
    def connection_info(self, ca_path: str | None = None) -> dict[str, Any]:
        """What an Arrow Flight SQL client needs to reach this semantic project, apart from an API key.

        A client sends MetricFlow SQL as plain statements over Arrow Flight SQL: the JDBC driver takes `jdbc_url` and an ADBC driver `adbc_uri`, each with an API key that has the FEATURESTORE and TRINO scopes.
        The semantic project's tables are in the schema `schema` of the catalog `catalog`.
        A plain aggregate over a metric, such as `SUM(revenue)`, is read there as `AGG(revenue)`, for tools that write their own aggregates.
        When the cluster's certificates come from a private CA, the CA is written to `ca_path`, for the client to trust.

        Example:
            ```python
            info = sales.connection_info()
            print(info["jdbc_url"], info["catalog"], info["schema"], info["ca_path"])
            ```

        Parameters:
            ca_path: File to write the CA certificate to; by default `hopsworks_semantic_<project id>_<semantic project id>_ca.pem` in the temporary directory.

        Returns:
            A dict with `semantic_project_id`, `catalog`, `schema`, `rest_url` (the gateway's REST address of this semantic project), `flight_host`, `flight_port`, `jdbc_url`, `adbc_uri` and `ca_path`, which is `None` without a private CA.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        info = self._semantic_layer_api._connection(self)
        ca_pem = info.get("caPem")
        if ca_pem:
            ca_path = ca_path or os.path.join(
                _temp_dir(),
                f"hopsworks_semantic_{self._project_id}_{self._id}_ca.pem",
            )
            with open(ca_path, "w") as ca_file:
                ca_file.write(ca_pem)
        else:
            ca_path = None
        return {
            "semantic_project_id": info.get("semanticProjectId"),
            "catalog": info.get("catalog"),
            "schema": info.get("schema"),
            "rest_url": info.get("restUrl"),
            "flight_host": info.get("flightHost"),
            "flight_port": info.get("flightPort"),
            "jdbc_url": info.get("jdbcUrl"),
            "adbc_uri": info.get("adbcUri"),
            "ca_path": ca_path,
        }

    # endregion


@public("hopsworks.semantic_layer.MemberSemanticProject")
class MemberSemanticProject:
    """A semantic project bound to one member's token, from [`SemanticProject.for_member`][hopsworks_common.semantic_layer.SemanticProject.for_member].

    Its calls are the discovery and query calls of [`SemanticProject`][hopsworks_common.semantic_layer.SemanticProject], each sent with the bound token in place of the process login.
    A token the gateway does not accept raises with status 401, and the call is not sent again with the process login.
    Compiles, files, tags, dashboards and exports are not on it: the process login does those, on the semantic project itself.
    """

    def __init__(self, semantic_project: SemanticProject, token: str) -> None:
        self._semantic_project = semantic_project
        self._token = token

    def __repr__(self) -> str:
        # Without the token, so that logging the object does not log it.
        return f"MemberSemanticProject({self._semantic_project!r})"

    @public
    def catalog(self, table: str | None = None) -> dict[str, Any]:
        """[`SemanticProject.catalog`][hopsworks_common.semantic_layer.SemanticProject.catalog] as the bound member.

        Parameters:
            table: Name of one table, to leave out the others.

        Returns:
            A dict with `tables`, `buildId` and `stale`, as `SemanticProject.catalog` returns it.
        """
        return self._semantic_project.catalog(table, as_member=self._token)

    @public
    def list_metrics(
        self, tags: str | Sequence[str] | None = None
    ) -> list[dict[str, Any]]:
        """[`SemanticProject.list_metrics`][hopsworks_common.semantic_layer.SemanticProject.list_metrics] as the bound member.

        Parameters:
            tags: Tag schema names; only metrics whose definitions set all of them are listed.

        Returns:
            The metrics of the current build.
        """
        return self._semantic_project.list_metrics(tags, as_member=self._token)

    @public
    def list_saved_queries(self) -> list[dict[str, Any]]:
        """[`SemanticProject.list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries] as the bound member.

        Returns:
            The saved queries of the current build.
        """
        return self._semantic_project.list_saved_queries(as_member=self._token)

    @public
    def search(
        self,
        query: str,
        limit: int = 10,
        offset: int = 0,
        types: str | Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """[`SemanticProject.search`][hopsworks_common.semantic_layer.SemanticProject.search] as the bound member.

        Parameters:
            query: Text to search for.
            limit: Maximum number of results, from 1 to 100.
            offset: Number of results to skip: pass an answer's `next_offset` for the next page.
            types: Object types to keep, as MetricFlow names them; every type by default.

        Returns:
            The matches, with `results`, `total` and `next_offset`.
        """
        return self._semantic_project.search(
            query, limit, offset, types, as_member=self._token
        )

    @public
    def get_objects(self, ids: str | Sequence[str]) -> dict[str, Any]:
        """[`SemanticProject.get_objects`][hopsworks_common.semantic_layer.SemanticProject.get_objects] as the bound member.

        Parameters:
            ids: One to 100 object ids.

        Returns:
            Each id as given to its object, or to `None` when the build has no such object.
        """
        return self._semantic_project.get_objects(ids, as_member=self._token)

    @public
    def sql(self, sql: str | None = None, *, saved_query: str | None = None) -> str:
        """[`SemanticProject.sql`][hopsworks_common.semantic_layer.SemanticProject.sql] as the bound member.

        Parameters:
            sql: One MetricFlow SQL query; leave it out with `saved_query`.
            saved_query: Name of a saved query, instead of `sql`.

        Returns:
            The Trino SQL the statement compiles to.
        """
        return self._semantic_project.sql(
            sql, saved_query=saved_query, as_member=self._token
        )

    @public
    def query(
        self,
        sql: str | None = None,
        *,
        saved_query: str | None = None,
        cache: bool = True,
        dataframe_type: Literal[
            "default", "pandas", "polars", "pyarrow", "python"
        ] = "default",
        max_rows: int | None = None,
    ) -> pd.DataFrame | pl.DataFrame | pa.Table | list[dict[str, Any]]:
        """[`SemanticProject.query`][hopsworks_common.semantic_layer.SemanticProject.query] as the bound member: the rows are those the member may read.

        Parameters:
            sql: One MetricFlow SQL query; leave it out with `saved_query`.
            saved_query: Name of a saved query, instead of `sql`.
            cache: Whether the gateway may answer from its result cache.
            dataframe_type: `pandas`, which `default` means too, `polars`, `pyarrow`, or `python` for a list of rows.
            max_rows: The most rows the gateway returns, 1 or more; `None` for the gateway's own cap.

        Returns:
            The rows, one column per expression the statement selects.
        """
        return self._semantic_project.query(
            sql,
            saved_query=saved_query,
            cache=cache,
            dataframe_type=dataframe_type,
            as_member=self._token,
            max_rows=max_rows,
        )

    @public
    def execute(
        self,
        sql: str | None = None,
        *,
        saved_query: str | None = None,
        cache: bool = True,
        dataframe_type: Literal[
            "default", "pandas", "polars", "pyarrow", "python"
        ] = "default",
        max_rows: int | None = None,
    ) -> SemanticQueryResult:
        """[`SemanticProject.execute`][hopsworks_common.semantic_layer.SemanticProject.execute] as the bound member.

        Parameters:
            sql: One MetricFlow SQL query; leave it out with `saved_query`.
            saved_query: Name of a saved query, instead of `sql`.
            cache: Whether the gateway may answer from its result cache.
            dataframe_type: `pandas`, which `default` means too, `polars`, `pyarrow`, or `python` for a list of rows.
            max_rows: The most rows the gateway returns, 1 or more; `None` for the gateway's own cap.

        Returns:
            The rows, and the compiled SQL, build, staleness, truncation and cache outcome of the run.
        """
        return self._semantic_project.execute(
            sql,
            saved_query=saved_query,
            cache=cache,
            dataframe_type=dataframe_type,
            as_member=self._token,
            max_rows=max_rows,
        )


# region Requests and answers


def _as_list(value: Any) -> list[Any] | None:
    if value is None:
        return None
    if isinstance(value, str):
        return [value]
    return list(value)


def _statement(sql: str | None, saved_query: str | None) -> dict[str, Any]:
    """The gateway's body for a statement or a saved query.

    Raises:
        ValueError: Unless exactly one of the two is given.
    """
    if (sql is None) == (saved_query is None):
        raise ValueError(
            "Give exactly one of sql, a MetricFlow SQL query, and saved_query, the name of one."
        )
    return {"sql": sql} if saved_query is None else {"savedQuery": saved_query}


def _metrics(catalog: dict[str, Any], tags: list[str] | None) -> list[dict[str, Any]]:
    """The `metric` fields of a catalog answer, those that carry every one of `tags`."""
    metrics = []
    for table in catalog.get("tables") or []:
        for declared in table.get("fields") or []:
            if declared.get("kind") != "metric":
                continue
            carried = declared.get("tags") or {}
            if any(tag not in carried for tag in tags or []):
                continue
            metrics.append(
                {
                    "name": f"{table['name']}.{declared['name']}",
                    "table": table["name"],
                    "field": declared["name"],
                    "label": declared.get("label"),
                    "description": declared.get("description"),
                    "datatype": declared.get("datatype"),
                    "expr": declared.get("expr"),
                    "tags": carried,
                    "group_by": declared.get("groupBy") or [],
                }
            )
    return metrics


# endregion

# region Results


def _columns_and_rows(result: dict[str, Any]) -> tuple[list[str], list[list[Any]]]:
    names = [column["name"] for column in result.get("columns") or []]
    return names, result.get("rows") or []


def _to_dataframe(
    result: pa.Table | dict[str, Any], dataframe_type: str
) -> pd.DataFrame | pl.DataFrame | pa.Table | list[dict[str, Any]]:
    """Convert an Arrow table, or the gateway's JSON result, to the requested type."""
    if dataframe_type == "polars":
        return _to_polars(result)
    if dataframe_type == "pyarrow":
        return _to_arrow(result)
    if isinstance(result, dict):
        names, rows = _columns_and_rows(result)
        if dataframe_type == "python":
            return [dict(zip(names, row, strict=False)) for row in rows]
        import pandas as pd

        return pd.DataFrame(rows, columns=names)
    if dataframe_type == "python":
        return result.to_pylist()
    return result.to_pandas()


@_uses_polars
def _to_polars(result: pa.Table | dict[str, Any]) -> pl.DataFrame:
    import polars as pl

    if isinstance(result, dict):
        names, rows = _columns_and_rows(result)
        return pl.DataFrame(rows, schema=names, orient="row")
    return pl.from_arrow(result)


@_uses_pyarrow
def _to_arrow(result: pa.Table | dict[str, Any]) -> pa.Table:
    import pyarrow as pa

    if isinstance(result, dict):
        names, rows = _columns_and_rows(result)
        return pa.table(
            {name: [row[i] for row in rows] for i, name in enumerate(names)}
        )
    return result


# endregion
