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
"""Semantic projects of the Hopsworks Semantic Layer, their builds, and the metrics and group-bys they serve."""

from __future__ import annotations

import datetime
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


# MetricFlow's TimeGranularity values; a group-by name ending in `__<grain>` selects that grain.
_GRAINS = frozenset(
    {
        "nanosecond",
        "microsecond",
        "millisecond",
        "second",
        "minute",
        "hour",
        "day",
        "week",
        "month",
        "quarter",
        "year",
    }
)
_DATE_PART_PREFIX = "extract_"
_FINAL_BUILD_STATUSES = frozenset({"VALID", "INVALID", "FAILED"})
_COMPILE_POLL_SECONDS = 2.0
_COMPILE_TIMEOUT_SECONDS = 600.0
_DATAFRAME_TYPES = ("pandas", "polars", "pyarrow", "python")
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
    "servedFrom": "served_from",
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
    `element` names the definition it concerns, such as `metric:bookings`.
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


@public("hopsworks.semantic_layer.SemanticMetric")
@dataclass
class SemanticMetric:
    """A metric a semantic project serves.

    `type` is `SIMPLE`, `RATIO`, `DERIVED`, `CUMULATIVE` or `CONVERSION`.
    `agg` is the aggregation of a simple metric, such as `SUM` or `COUNT_DISTINCT`, and `None` for the other types.
    `queryable_granularities` are the grains `metric_time` can be grouped by for this metric.
    `requires_metric_time` is set when every query of the metric must group by `metric_time`, because its value is defined per period: a cumulative metric with a window or grain-to-date, or a derived metric with an offset input.
    `filter` is the metric's own filter, applied to every query of it.
    `tags` are the schematised tags its definition sets in `config.meta.hopsworks.tags`, tag schema name to value, checked against the tag schemas when the project compiles.
    """

    name: str | None = None
    label: str | None = None
    description: str | None = None
    type: str | None = None
    agg: str | None = None
    queryable_granularities: list[str] | None = None
    requires_metric_time: bool | None = None
    filter: str | None = None
    tags: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticMetric | None:
        if not json_dict:
            return None
        fields = _known_fields(cls, humps.decamelize(json_dict))
        # Tag schema names and the keys inside tag values are the user's, so they keep their case.
        fields["tags"] = json_dict.get("tags") or {}
        return cls(**fields)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticSavedQuery")
@dataclass
class SemanticSavedQuery:
    """A named metric query a semantic project defines under `saved_queries:` in its YAML, run by name with `saved_query=`.

    Run it with [`SemanticProject.query`][hopsworks_common.semantic_layer.SemanticProject.query] or [`SemanticProject.sql`][hopsworks_common.semantic_layer.SemanticProject.sql], which can refine it.
    `metrics` and `group_by` are what it queries, with group-bys as qualified names such as `metric_time__month`.
    `where` holds its filters in MetricFlow's call syntax, combined with `AND`.
    `order_by` is its sort, each entry a dict with the column `name` and the bool `descending`, and `limit` its row limit, `None` for no limit.
    `tags` are the schematised tags its definition sets in `config.meta.hopsworks.tags`, tag schema name to value.
    """

    name: str | None = None
    label: str | None = None
    description: str | None = None
    metrics: list[str] = field(default_factory=list)
    group_by: list[str] = field(default_factory=list)
    where: list[str] = field(default_factory=list)
    order_by: list[dict[str, Any]] = field(default_factory=list)
    limit: int | None = None
    tags: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticSavedQuery | None:
        if not json_dict:
            return None
        fields = _known_fields(cls, humps.decamelize(json_dict))
        for name in ("metrics", "group_by", "where", "order_by"):
            fields[name] = fields.get(name) or []
        # The gateway leaves out `descending` when it is false.
        fields["order_by"] = [_order_by(entry) for entry in fields["order_by"]]
        # Tag schema names and the keys inside tag values are the user's, so they keep their case.
        fields["tags"] = json_dict.get("tags") or {}
        return cls(**fields)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticExport")
@dataclass
class SemanticExport:
    """A saved query's export: a feature group that a job fills with the saved query's rows, on a schedule or on demand.

    An export is defined in the YAML, under a saved query's `exports:` with `export_as: table`; its schedule, version, lookback and whether it is enabled are under the saved query's `config.meta.hopsworks.exports.<export name>`.
    `feature_group` and `version` name the Delta feature group it writes, the export's `alias` or else its name.
    `feature_group_id` is the feature group its first run created, `None` before that run; later runs write that feature group and no other, so a feature group of that name the export did not create fails the run with `TARGET_EXISTS`.
    Every group-by except `metric_time` is the feature group's primary key, and `metric_time` its event time.
    `schedule` is a Quartz cron expression, `None` to run only through [`SemanticProject.run_export`][hopsworks_common.semantic_layer.SemanticProject.run_export].
    `lookback`, such as `7 days`, makes each run replace only the rows whose `metric_time` is at or after the run's logical time minus the lookback, truncated to the `metric_time` grain; without it a run replaces every row.
    Either way the run computes the whole saved query and replaces the rows in one commit, keeping the feature group and its id.
    `last_status` is `NEVER_RUN`, `RUNNING`, `SUCCEEDED`, `FAILED`, `TRUNCATED` (the result reached the gateway's row cap, so it may be incomplete and nothing was written), `TARGET_EXISTS`, `OWNER_NOT_DATA_OWNER` (the semantic project has no owner, or its owner is not a Data Owner or has a project role that does not allow Semantic layer: Run exports, so the export has no job), `JOB_ERROR` or `DISABLED`, and `last_message` says more.
    `last_rows` is the number of rows the last run wrote.
    """

    name: str | None = None
    saved_query: str | None = None
    export_as: str | None = None
    feature_group: str | None = None
    feature_group_id: int | None = None
    version: int | None = None
    schedule: str | None = None
    lookback: str | None = None
    enabled: bool | None = None
    job_name: str | None = None
    last_status: str | None = None
    last_run: str | None = None
    last_rows: int | None = None
    last_message: str | None = None

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticExport | None:
        if not json_dict:
            return None
        json_decamelized = humps.decamelize(json_dict)
        # The control plane's listing names it `rows`.
        json_decamelized.setdefault("last_rows", json_decamelized.get("rows"))
        return cls(**_known_fields(cls, json_decamelized))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticServing")
@dataclass
class SemanticServing:
    """The build a semantic project answers queries from.

    `build_id` is that build.
    `stale` is set while it is older than the project's newest compile, because that compile is invalid or still running.
    """

    build_id: int | None = None
    stale: bool = False

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticFile")
@dataclass
class SemanticFile:
    """A definition file of a semantic project: a `.yml` or `.yaml` file under its root path that a compile reads.

    `path` is relative to the project's root path, such as `models/metrics.yml`.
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
    """The rows of a metric query together with what the gateway says about the run that produced them.

    `rows` are the rows as [`SemanticProject.query`][hopsworks_common.semantic_layer.SemanticProject.query] returns them, in the `dataframe_type` asked for.
    `sql` is the statement that ran on the query engine.
    `build_id` is the build that answered, and `stale` is set when the project's newest compile is invalid, failed or still running, so a newer definition may not be served yet; a `PINNED` project that serves an older build after a valid compile is not stale.
    `truncated` is set when the gateway's row cap cut the result; a result returned as an Arrow stream that exactly fills the cap is counted as cut, since the stream cannot say.
    `cache` is `hit` when the gateway's result cache answered, `miss` when the query ran, its result kept only when it fits in the cache, and `bypass` when the cache was not used.
    `served_from` is `export:<export name>` when the rows were read from an export's feature group instead of being computed from the sources, and `None` otherwise.
    A value the gateway did not send is `None`, as `cache` is on an Arrow answer from a gateway older than 5.3.
    """

    rows: Any = None
    sql: str | None = None
    build_id: int | None = None
    stale: bool | None = None
    truncated: bool | None = None
    cache: str | None = None
    served_from: str | None = None


@public("hopsworks.semantic_layer.SemanticGroupBy")
@dataclass
class SemanticGroupBy:
    """A dimension, time dimension or entity that metrics can be grouped and filtered by.

    `name` is the qualified name to pass as a group-by, such as `listing__country_latest`; a time dimension also takes a grain suffix, as in `metric_time__month`.
    `type` is `CATEGORICAL`, `TIME` or `ENTITY`.
    `entity_path` is the chain of entities that qualifies the name, empty only for `metric_time`.
    `dimension` is the name the dimension has in its semantic model.
    For a time dimension, `granularity` is its finest grain and `queryable_granularities` every grain it can be grouped by, and `date_parts_supported` says whether date parts such as `dow` can be extracted from it.
    `event_time` is set on the time dimension linked to the `event_time` column of its feature group.
    """

    name: str | None = None
    type: str | None = None
    description: str | None = None
    label: str | None = None
    entity_path: list[str] | None = None
    dimension: str | None = None
    granularity: str | None = None
    queryable_granularities: list[str] | None = None
    date_parts_supported: bool | None = None
    event_time: bool = False

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | None
    ) -> SemanticGroupBy | None:
        if not json_dict:
            return None
        return cls(**_known_fields(cls, humps.decamelize(json_dict)))

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@public("hopsworks.semantic_layer.SemanticProject")
class SemanticProject:
    """Metric definitions in a HopsFS directory, compiled into builds and queried through the semantic gateway.

    Get one with [`SemanticLayerApi.get_project`][hopsworks_common.core.semantic_layer_api.SemanticLayerApi.get_project].
    Discovery and queries are answered from the current build, which is the last valid one; an answer from a build older than the newest compile logs a warning.

    Group-bys are qualified names such as `"listing__country_latest"` or `"metric_time__month"`.
    A grain suffix from `__nanosecond` to `__year` sets the grain of a time dimension, and a suffix `__extract_<part>`, with `<part>` one of `year`, `quarter`, `month`, `day`, `dow` and `doy`, extracts a date part from it.
    A dict `{"name": "metric_time", "grain": "month"}` or `{"name": "metric_time", "date_part": "dow"}` says the same explicitly.

    Example: Compile, discover and query
        ```python
        import hopsworks

        project = hopsworks.login()
        sl = project.get_semantic_layer_api()
        sales = sl.get_project("sales")

        sales.compile()
        print([m.name for m in sales.list_metrics()])
        print([d.name for d in sales.dimensions(metrics=["revenue"])])

        df = sales.query(
            metrics=["revenue", "order_count"],
            group_by=["metric_time__month", "customer__country"],
            where=["{{ Dimension('customer__country') }} != 'XX'"],
            order_by=["-revenue"],
            limit=100,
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
        format: str | None = None,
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
        self._format = format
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
            "format": self._format,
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
        """Id of the semantic project, also the `environmentId` dbt Semantic Layer clients connect with."""
        return self._id

    @public
    @property
    def project_id(self) -> int | None:
        """Id of the Hopsworks project that owns the semantic project."""
        return self._project_id

    @public
    @property
    def name(self) -> str | None:
        """Name of the semantic project, unique within its Hopsworks project."""
        return self._name

    @public
    @property
    def root_path(self) -> str | None:
        """HopsFS directory the definitions are read from, for example a dbt project."""
        return self._root_path

    @public
    @property
    def git_repository_id(self) -> int | None:
        """Id of the Hopsworks git repository holding `root_path`, whose pulls and checkouts recompile the project."""
        return self._git_repository_id

    @public
    @property
    def format(self) -> str | None:
        """Format of the definitions: `DBT`, `NATIVE`, `MANIFEST_JSON`, or `AUTO` to detect it from the files under `root_path`."""
        return self._format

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
        format: Literal["AUTO", "DBT", "NATIVE", "MANIFEST_JSON"] | None = None,
        deployment_mode: Literal["FOLLOW", "PINNED"] | None = None,
    ) -> SemanticProject:
        """Change where the definitions are read from, how they are read, or which build answers queries.

        A new root path or format compiles the definitions again in the background, and the git repository becomes the one the new root path is in.
        A setting left as `None` keeps its value; the name cannot change.
        This object is updated in place.

        Parameters:
            root_path: Directory of the definitions, relative to the project, under `/hopsfs/`, or `/Projects/<project>/...`.
            format: Format of the definitions; `AUTO` detects it from the files.
            deployment_mode: `FOLLOW` serves every new valid build; `PINNED` serves a build until another is promoted.

        Returns:
            This semantic project, with its new settings.

        Raises:
            ValueError: If no setting is given.
            hopsworks.client.exceptions.RestAPIError: If the path is outside the project or the backend encounters another error.
        """
        if root_path is None and format is None and deployment_mode is None:
            raise ValueError(
                "Give at least one of root_path, format and deployment_mode."
            )
        return self.update_from_response_json(
            self._semantic_layer_api._update(self, root_path, format, deployment_mode)
        )

    @public
    @usage._method_logger
    def transfer_ownership(self, email: str) -> SemanticProject:
        """Hand the semantic project over to another Data Owner of the Hopsworks project.

        The export jobs run as the owner, so they run as the new owner from then on.
        The caller must be a Data Owner whose project role allows Semantic layer: Create & edit, and need not be the current owner, so a semantic project whose owner left the project can still be handed over.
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
        """The compiled document of a valid build: the definition files it was compiled from and the feature groups its semantic models were bound to.

        A build never changes, so its artifact can be kept for as long as the build is.
        It is the place to read which feature group and columns a semantic model stands for, which the metric and dimension listings do not say.

        Example: The feature group behind each semantic model
            ```python
            artifact = sales.get_artifact()
            for model, relation in artifact["relations"].items():
                print(model, relation["table"], relation.get("featureGroupId"))
            ```

        Parameters:
            build_id: Id of a `VALID` build of this project; by default the build that answers queries, read from the backend, so this object's `current_build_id` is updated too.

        Returns:
            A dict with `formatVersion`, `format` (`DBT`, `NATIVE` or `MANIFEST_JSON`), `files` (a list of `{"path", "content"}`, every source file as compiled), `relations` (semantic model name to `{"catalog", "schema", "table", "columns"}`, with `columns` a dict of column name to type, `featureGroupId` only when the relation is a feature group and `eventTime` only when it has an event time), `timeSpines` (grain to such a relation, only from format version 2 on) and `issues` (the build's warnings).

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If `build_id` is not given and the project has no build that answers queries.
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
        return api._artifact(build_id)

    # endregion

    # region Definition files

    @public
    @usage._method_logger
    def validate(self, files: Mapping[str, str | None] | None = None) -> SemanticBuild:
        """Check the definitions as a compile would, without storing a build or changing what answers queries.

        The check is the whole compile: the YAML is parsed, the feature groups are resolved, the definitions are validated and every metric and saved query is planned.
        `files` are laid over the files stored under `root_path`, so a draft can be checked before it is saved: keep an unconfirmed draft out of the root path, where the next background compile would pick it up.

        Example: Check a drafted metric before saving it
            ```python
            with open("units_sold.yml") as draft_file:
                draft = draft_file.read()
            checked = sales.validate({"models/units_sold.yml": draft})
            if checked.status == "VALID":
                sales.save_file("models/units_sold.yml", draft)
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
            path: Path of the file relative to `root_path`, such as `models/metrics.yml`.

        Returns:
            The file, with `content` and `etag` filled.

        Raises:
            ValueError: Before any request, for a `path` that is not relative, does not end in `.yml` or `.yaml`, has an empty, `.` or `..` component, or contains `:`, a backslash, `%`, `;` or a control character.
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
        Files in a Hopsworks git repository, and those of a project compiled from a `semantic_manifest.json`, cannot be saved here.

        Example: Change a file that others may be editing
            ```python
            file = sales.read_file("models/metrics.yml")
            saved = sales.save_file(file.path, file.content.replace("Revenue", "Net revenue"), etag=file.etag)
            ```

        Parameters:
            path: Path of the file relative to `root_path`, ending in `.yml` or `.yaml`; missing directories are created.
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

        Metric tags are not included: they are part of each metric's definition, in [`SemanticMetric.tags`][hopsworks_common.semantic_layer.SemanticMetric].

        Returns:
            Tag schema names to tag values, empty when the project has none.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._semantic_layer_api._get_tags(self)

    # endregion

    # region Discovery

    @public
    @usage._method_logger
    def list_metrics(
        self, tag: str | Sequence[str] | None = None
    ) -> list[SemanticMetric]:
        """Every metric of the current build, or the metrics that carry every given tag.

        Parameters:
            tag: Tag schema names; only metrics whose definitions set all of them are listed.

        Returns:
            The metrics, each with its tags.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example because no build is valid yet.
        """
        return self._semantic_layer_api._metrics(self, _as_list(tag))

    @public
    @usage._method_logger
    def list_saved_queries(self) -> list[SemanticSavedQuery]:
        """Every saved query of the current build, as its YAML defines it.

        Run one by name with `saved_query=` on [`query`][hopsworks_common.semantic_layer.SemanticProject.query], [`sql`][hopsworks_common.semantic_layer.SemanticProject.sql] or [`create_dashboard`][hopsworks_common.semantic_layer.SemanticProject.create_dashboard].

        Returns:
            The saved queries.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example because no build is valid yet.
        """
        return self._semantic_layer_api._saved_queries(self)

    @public
    @usage._method_logger
    def serving(self) -> SemanticServing:
        """The build the gateway answers this project's queries from, and whether a newer compile is pending or invalid.

        The gateway keeps each caller's view of the project for up to a minute, so a newly served build can take that long to show.

        Returns:
            The serving build.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example because no build is valid yet.
        """
        return self._semantic_layer_api._serving(self)

    @public
    @usage._method_logger
    def dimensions(
        self, metrics: str | Sequence[str] | None = None
    ) -> list[SemanticGroupBy]:
        """Dimensions and time dimensions every one of the metrics can be grouped by.

        Parameters:
            metrics: Metric names, or `None` for the dimensions of every semantic model.

        Returns:
            The dimensions.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example for an unknown metric.
        """
        return self._semantic_layer_api._group_bys(
            self, "dimensions", _as_list(metrics)
        )

    @public
    @usage._method_logger
    def entities(
        self, metrics: str | Sequence[str] | None = None
    ) -> list[SemanticGroupBy]:
        """Entities every one of the metrics can be grouped by.

        Parameters:
            metrics: Metric names, or `None` for the entities of every semantic model.

        Returns:
            The entities.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example for an unknown metric.
        """
        return self._semantic_layer_api._group_bys(self, "entities", _as_list(metrics))

    @public
    @usage._method_logger
    def group_bys(
        self, metrics: str | Sequence[str] | None = None
    ) -> list[SemanticGroupBy]:
        """Everything the metrics can be grouped by: dimensions, time dimensions, entities and `metric_time`.

        Parameters:
            metrics: Metric names, or `None` for every semantic model.

        Returns:
            The group-bys.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example for an unknown metric.
        """
        return self._semantic_layer_api._group_bys(self, "group-bys", _as_list(metrics))

    @public
    @usage._method_logger
    def compatible_metrics(
        self, group_by: str | dict[str, Any] | Sequence[str | dict[str, Any]]
    ) -> list[str]:
        """Names of the metrics that can be grouped by all of the given group-bys.

        Parameters:
            group_by: Group-bys, as qualified names or dicts.

        Returns:
            The metric names.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request, for example for an unknown group-by.
        """
        return self._semantic_layer_api._compatible_metrics(
            self, [_group_by_ref(ref) for ref in _as_list(group_by)]
        )

    @public
    @usage._method_logger
    def dimension_values(
        self,
        group_by: str | dict[str, Any],
        metrics: str | Sequence[str] | None = None,
        limit: int = 1000,
    ) -> list[Any]:
        """Distinct values of one dimension, for example to fill a filter's choices.

        Parameters:
            group_by: The dimension, as a qualified name or dict.
            metrics: Metric names whose semantic models restrict the values, or `None` for every value.
            limit: Maximum number of values returned.

        Returns:
            The values.

        Raises:
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the request or the query fails.
        """
        request: dict[str, Any] = {"groupBy": _group_by_ref(group_by), "limit": limit}
        if metrics is not None:
            request["metrics"] = _as_list(metrics)
        return self._semantic_layer_api._dimension_values(self, request)

    # endregion

    # region Queries

    @public
    @usage._method_logger
    def sql(
        self,
        metrics: str | Sequence[str] | None = None,
        group_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
        where: str | Sequence[str] | None = None,
        filters: Sequence[dict[str, Any] | tuple] | None = None,
        having: Sequence[dict[str, Any] | tuple] | None = None,
        order_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        time_range: tuple | dict[str, Any] | None = None,
        group_limit: dict[str, Any] | None = None,
        saved_query: str | None = None,
        apply_group_by: bool = True,
    ) -> str:
        """The SQL a metric query compiles to, without running it.

        A query names its metrics, or runs a saved query by name and takes the metrics from it.
        On a saved query, `group_by`, `order_by` and `limit` replace its own when given, and `where` and `filters` are added to its filters.
        An empty `group_by` replaces its group-bys too, asking for its totals, and an empty `order_by` drops its sort.
        Its own order-bys by a group-by that a given `group_by` leaves out are dropped.

        A query without metrics lists the distinct values of its group-bys under its filters, read from the semantic model that reaches them all with the fewest joins; `having` and `group_limit` do not apply to it.
        With `apply_group_by=False` it lists every row instead, one per row of that semantic model, which is how to read rows and not aggregates through the semantic layer.
        `metric_time` among its group-bys comes from the time spine, cross joined to the rows, so each row then repeats once per time spine period the query keeps; group by the model's own time dimension, such as `order__order_ts__day`, to keep one per row.

        Example: Run a saved query by month instead of its own grain
            ```python
            sql = sales.sql(saved_query="revenue_by_country", group_by=["metric_time__month"])
            ```

        Parameters:
            metrics: Metric names; leave them out with `saved_query`.
            group_by: Group-bys, as qualified names or dicts.
            where:
                Text filters in MetricFlow's call syntax, such as `"{{ Dimension('listing__country_latest') }} = 'us'"`.
                Several filters are combined with `AND`.
            filters:
                Structured filters, each a dict `{"group_by", "op", "value"}` or a tuple `(group_by, op, value)`.
                `op` is one of `=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `IS NULL`, `IS NOT NULL` and `LIKE`; values are bound as literals, never parsed as SQL.
                A date or datetime value is sent as ISO-8601; a timezone-aware one is compared in UTC.
            having: Filters on metric values, each a dict `{"metric", "op", "value"}` or a tuple `(metric, op, value)`.
            order_by:
                Metric or group-by column names; a leading `-`, as in `"-revenue"`, sorts descending.
                NULLs sort last.
            limit: Maximum number of rows.
            offset: Number of rows to skip.
            time_range:
                A `(start, end)` tuple or a `{"start", "end"}` dict of ISO-8601 strings, dates or datetimes, either of which may be `None`.
                A timezone-aware datetime, or a string with an offset, is converted to UTC; one without is taken as UTC.
                It keeps `metric_time` from `start` through `end`, both inclusive, each truncated to the query's time grain: a monthly query ending `2026-02-01` includes all of February.
            group_limit: Keep only the top groups, as a dict `{"group_by", "top", "metric", "descending"}`, for example the five countries with the most revenue.
            saved_query: Name of a saved query to run, from [`list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries].
            apply_group_by: `False` on a query without metrics keeps every row, where the default returns each combination of group-by values once; with `metric_time` among the group-bys each row repeats once per time spine period.

        Returns:
            The SQL statement.

        Raises:
            ValueError: If both `metrics` and `saved_query` are given, or `apply_group_by` is `False` on a query with metrics or of a saved query.
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the query, for example for an unknown metric, group-by or saved query.
        """
        return self._semantic_layer_api._sql(
            self,
            _query_request(
                metrics,
                group_by=group_by,
                where=where,
                filters=filters,
                having=having,
                order_by=order_by,
                limit=limit,
                offset=offset,
                time_range=time_range,
                group_limit=group_limit,
                saved_query=saved_query,
                apply_group_by=apply_group_by,
            ),
        )

    @public
    @usage._method_logger
    def query(
        self,
        metrics: str | Sequence[str] | None = None,
        group_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
        where: str | Sequence[str] | None = None,
        filters: Sequence[dict[str, Any] | tuple] | None = None,
        having: Sequence[dict[str, Any] | tuple] | None = None,
        order_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        time_range: tuple | dict[str, Any] | None = None,
        group_limit: dict[str, Any] | None = None,
        dataframe_type: Literal["pandas", "polars", "pyarrow", "python"] = "pandas",
        saved_query: str | None = None,
        read_cache: bool = True,
        apply_group_by: bool = True,
    ) -> pd.DataFrame | pl.DataFrame | pa.Table | list[dict[str, Any]]:
        """Run a metric query on the query engine, as the caller, and return its rows.

        The arguments are those of [`sql`][hopsworks_common.semantic_layer.SemanticProject.sql], including how they refine a saved query.
        Results come back as an Arrow stream when `pyarrow` is installed, which keeps column types, and as JSON otherwise.
        The gateway caps the number of rows it returns, and a result that may have been cut by the cap logs a warning.
        The gateway may answer a repeated query from its result cache, which drops a result once a feature group the query reads has a new commit; a change of the caller's access reaches the cache within a minute.
        [`execute`][hopsworks_common.semantic_layer.SemanticProject.execute] runs the same query and also returns its SQL, the build that answered and whether the result was cut or came from the cache or an export.

        Example: Run a saved query, only for one country
            ```python
            df = sales.query(
                saved_query="revenue_by_country",
                where=["{{ Dimension('customer__country') }} = 'SE'"],
            )
            ```

        Example: List rows instead of aggregates
            ```python
            rows = sales.query(
                group_by=["order", "order__status", "order__order_ts__day"],
                filters=[("order__status", "=", "open")],
                apply_group_by=False,
                limit=100,
            )
            ```

        Parameters:
            metrics: Metric names; leave them out with `saved_query`.
            group_by: Group-bys, as qualified names or dicts.
            where: Text filters in MetricFlow's call syntax.
            filters: Structured filters, each a dict `{"group_by", "op", "value"}` or a tuple `(group_by, op, value)`.
            having: Filters on metric values, each a dict `{"metric", "op", "value"}` or a tuple `(metric, op, value)`.
            order_by: Metric or group-by column names; a leading `-` sorts descending.
            limit: Maximum number of rows.
            offset: Number of rows to skip.
            time_range: A `(start, end)` tuple or a `{"start", "end"}` dict bounding `metric_time`, both ends inclusive and truncated to the query's time grain.
            group_limit: Keep only the top groups, as a dict `{"group_by", "top", "metric", "descending"}`.
            dataframe_type: `pandas`, `polars`, `pyarrow`, or `python` for a list of rows, each a dict keyed by column name.
            saved_query: Name of a saved query to run, from [`list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries].
            read_cache: Whether the gateway may answer from its result cache; `False` always runs the query on the engine.
            apply_group_by: `False` on a query without metrics keeps every row, where the default returns each combination of group-by values once; with `metric_time` among the group-bys each row repeats once per time spine period.

        Returns:
            The rows, one column per group-by and metric.

        Raises:
            ValueError: For an unknown `dataframe_type`, if both `metrics` and `saved_query` are given, or if `apply_group_by` is `False` on a query with metrics or of a saved query.
            ModuleNotFoundError: When `dataframe_type` is `polars` or `pyarrow` and that package is not installed.
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the query, the query engine fails to run it, or the result stops before its end, in which case no rows are returned and the query can be run again.
        """
        return self._run(
            dataframe_type,
            read_cache,
            metrics,
            group_by=group_by,
            where=where,
            filters=filters,
            having=having,
            order_by=order_by,
            limit=limit,
            offset=offset,
            time_range=time_range,
            group_limit=group_limit,
            saved_query=saved_query,
            apply_group_by=apply_group_by,
        ).rows

    @public
    @usage._method_logger
    def execute(
        self,
        metrics: str | Sequence[str] | None = None,
        group_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
        where: str | Sequence[str] | None = None,
        filters: Sequence[dict[str, Any] | tuple] | None = None,
        having: Sequence[dict[str, Any] | tuple] | None = None,
        order_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        time_range: tuple | dict[str, Any] | None = None,
        group_limit: dict[str, Any] | None = None,
        dataframe_type: Literal["pandas", "polars", "pyarrow", "python"] = "pandas",
        saved_query: str | None = None,
        read_cache: bool = True,
        apply_group_by: bool = True,
    ) -> SemanticQueryResult:
        """Run a metric query as [`query`][hopsworks_common.semantic_layer.SemanticProject.query] does, and return its rows together with what the gateway says about the run.

        Use it when the answer has to be explained or checked: to show the SQL behind a number, to tell a complete result from one the row cap cut, or to know whether the rows were computed now or read from the result cache or an export.
        The arguments, the rows and the errors are those of `query`.

        Example: Show the SQL behind an answer, and refuse a cut result
            ```python
            result = sales.execute(metrics=["revenue"], group_by=["customer__country"])
            if result.truncated:
                raise RuntimeError("Narrow the query: the result was cut.")
            print(result.sql, result.build_id, result.cache, result.served_from)
            df = result.rows
            ```

        Parameters:
            metrics: Metric names; leave them out with `saved_query`.
            group_by: Group-bys, as qualified names or dicts.
            where: Text filters in MetricFlow's call syntax.
            filters: Structured filters, each a dict `{"group_by", "op", "value"}` or a tuple `(group_by, op, value)`.
            having: Filters on metric values, each a dict `{"metric", "op", "value"}` or a tuple `(metric, op, value)`.
            order_by: Metric or group-by column names; a leading `-` sorts descending.
            limit: Maximum number of rows.
            offset: Number of rows to skip.
            time_range: A `(start, end)` tuple or a `{"start", "end"}` dict bounding `metric_time`, both ends inclusive and truncated to the query's time grain.
            group_limit: Keep only the top groups, as a dict `{"group_by", "top", "metric", "descending"}`.
            dataframe_type: `pandas`, `polars`, `pyarrow`, or `python` for a list of rows, each a dict keyed by column name.
            saved_query: Name of a saved query to run, from [`list_saved_queries`][hopsworks_common.semantic_layer.SemanticProject.list_saved_queries].
            read_cache: Whether the gateway may answer from its result cache; `False` always runs the query on the engine.
            apply_group_by: `False` on a query without metrics keeps every row, where the default returns each combination of group-by values once; with `metric_time` among the group-bys each row repeats once per time spine period.

        Returns:
            The rows, and the SQL, build, truncation, cache outcome and export of the run.

        Raises:
            ValueError: For an unknown `dataframe_type`, if both `metrics` and `saved_query` are given, or if `apply_group_by` is `False` on a query with metrics or of a saved query.
            ModuleNotFoundError: When `dataframe_type` is `polars` or `pyarrow` and that package is not installed.
            hopsworks.client.exceptions.SemanticLayerException: If the gateway refuses the query, the query engine fails to run it, or the result stops before its end, in which case no rows are returned and the query can be run again.
        """
        return self._run(
            dataframe_type,
            read_cache,
            metrics,
            group_by=group_by,
            where=where,
            filters=filters,
            having=having,
            order_by=order_by,
            limit=limit,
            offset=offset,
            time_range=time_range,
            group_limit=group_limit,
            saved_query=saved_query,
            apply_group_by=apply_group_by,
        )

    def _run(
        self, dataframe_type: str, read_cache: bool, *args: Any, **kwargs: Any
    ) -> SemanticQueryResult:
        """Run the query `_query_request` builds from the other arguments."""
        if dataframe_type not in _DATAFRAME_TYPES:
            raise ValueError(
                f"dataframe_type {dataframe_type!r} is not one of {', '.join(_DATAFRAME_TYPES)}."
            )
        request = _query_request(*args, **kwargs)
        if not read_cache:
            request["cache"] = False
        result, answered = self._semantic_layer_api._execute(
            self, request, arrow=HAS_PYARROW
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
        metrics: str | Sequence[str] | None = None,
        group_by: str | Sequence[str] | None = None,
        title: str | None = None,
        saved_query: str | None = None,
    ) -> dict[str, Any]:
        """Build a Superset dashboard of the metrics, owned by the caller, on the caller's own semantic connection in Superset.

        Each member has one such connection per Hopsworks project, on which every semantic project of the project is a schema named after it.
        The charts read a dataset of the `metrics` table in this semantic project's schema, which runs each chart as a metric query with the caller's access, so they show the numbers [`query`][hopsworks_common.semantic_layer.SemanticProject.query] returns.
        The dashboard has a line chart of each metric over `metric_time`, a big number with a trendline for the first metric, a table broken down by a dimension, and native filters.
        A dashboard of the same title that the caller owns is updated in place, keeping its id and URL, so calling this again does not duplicate it.
        A dashboard from a saved query is built on the saved query's own table in that schema, with its metrics and group-bys.

        Parameters:
            metrics: Metric names, one to eight; leave them out with `saved_query`.
            group_by: Dimensions for the breakdown table and the native filters, such as `customer__country`; without them, the first categorical dimension the metrics share.
            title: Title of the dashboard; without one, `<semantic project>: <metric labels>`, or `<semantic project>: <saved query label>` for a saved query.
            saved_query: Name of a saved query whose metrics and group-bys the dashboard shows, instead of `metrics` and `group_by`.

        Returns:
            The dashboard's Superset `id`, its `title`, and the `url` that opens it through Hopsworks, such as `https://<host>/hopsworks-api/superset/superset/dashboard/12/?projectId=119`.

        Raises:
            ValueError: If neither `metrics` nor `saved_query` is given, or `saved_query` is given with `metrics` or `group_by`.
            hopsworks.client.exceptions.SemanticLayerException:
                With status 400 for an unknown metric or group-by or metrics with no time dimension in common, and 409 when the project has no valid build.
                With status 404 and `error_code` 600001 (`SEMANTIC_LAYER_NOT_FOUND`) for an unknown saved query.
                With status 503 and `error_code` 600014 (`SEMANTIC_LAYER_DASHBOARDS_DISABLED`) when semantic dashboards are not available: Superset 6, or Superset, its semantic dashboards or the project's Superset service off.
                With status 503 and `error_code` 600015 (`SEMANTIC_LAYER_SUPERSET_ERROR`) when Superset did not answer.
        """
        if saved_query is not None:
            if _as_list(metrics) or _as_list(group_by):
                raise ValueError(
                    "A dashboard from a saved query takes its metrics and group-bys "
                    "from it: leave out metrics and group_by."
                )
            request: dict[str, Any] = {"savedQuery": saved_query, "title": title}
        elif metrics is None:
            raise ValueError("Give metrics or saved_query.")
        else:
            request = {
                "metrics": _as_list(metrics),
                "groupBy": _as_list(group_by),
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
        """A link that opens the metric in Superset's Explore view as a line chart over `metric_time`, on the caller's own semantic connection in Superset.

        It creates the caller's dataset of the `metrics` table in this semantic project's schema on that connection, or refreshes its columns and metrics; no chart is saved until the caller saves one in Superset.

        Parameters:
            metric: Name of the metric.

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
            name: Name of the export, from [`exports`][hopsworks_common.semantic_layer.SemanticProject.exports].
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

        Every query the gateway runs over REST, Arrow Flight SQL or the BI tables is recorded, failed and cancelled ones included; listings of metrics and requests that only compile SQL are not.
        Members see their own queries; Data Owners see every member's, and can narrow them to one with `user`.
        History is best effort and is kept for 30 days; the request, SQL and error of a query are dropped after `semantic_query_strip_details_after_days` (7 by default).

        Parameters:
            limit: Maximum number of queries returned.
            status: `SUCCEEDED`, `FAILED` or `CANCELLED`, or several of them.
            user: User name whose queries to return; only Data Owners can read other users' queries.

        Returns:
            One row per query with columns `execution_id`, `user`, `surface`, `build_id`, `status`, `error`, `rows`, `started_at`, `finished_at`, `duration_ms`, `cache`, `served_from`, `trino_query_id`, `request` and `sql`; `started_at` and `finished_at` are UTC timestamps.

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
        """What a dbt Semantic Layer client needs to reach this semantic project, apart from an API key.

        `dbt-sl-sdk` takes the Hopsworks host, an API key and `environment_id`, with the `env` variables set; the Arrow Flight SQL JDBC driver takes `jdbc_url` and the API key as `token`.
        GraphQL at `graphql_url` serves metadata (metrics, dimensions, measures, entities, saved queries, granularities) and `compileSql`; queries run over Arrow Flight SQL at `adbc_url` or `jdbc_url`, or over REST.
        So `dbt-sl-sdk`'s `metrics()`, `dimensions()`, `compile_sql()`, `query()` and `dimension_values()` work, the last two over ADBC, and a query sent as a GraphQL operation is refused.
        When the cluster's certificates come from a private CA, the CA is written to `ca_path`, and `env` also points `SSL_CERT_FILE` and `REQUESTS_CA_BUNDLE` at it.

        Example: Query the semantic project with dbt-sl-sdk
            ```python
            import os

            info = sales.connection_info()
            # dbt-sl-sdk reads its DBT_SL_* variables when it is imported, so set them first.
            os.environ.update(info["env"])
            from dbtsl import SemanticLayerClient

            dbt = SemanticLayerClient(
                environment_id=info["environment_id"],
                auth_token=api_key,
                host="hopsworks.example.com",
            )
            ```

        Parameters:
            ca_path: File to write the CA certificate to; by default `hopsworks_semantic_<project id>_<semantic project id>_ca.pem` in the temporary directory.

        Returns:
            A dict with `environment_id`, `graphql_url`, `adbc_url`, `jdbc_url`, `flight_host`, `flight_port`, `env` (environment variable name to value) and `ca_path`, which is `None` without a private CA.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        info = self._semantic_layer_api._connection(self)
        env = dict(info.get("env") or {})
        ca_pem = info.get("caPem")
        if ca_pem:
            ca_path = ca_path or os.path.join(
                _temp_dir(),
                f"hopsworks_semantic_{self._project_id}_{self._id}_ca.pem",
            )
            with open(ca_path, "w") as ca_file:
                ca_file.write(ca_pem)
            env["SSL_CERT_FILE"] = ca_path
            env["REQUESTS_CA_BUNDLE"] = ca_path
        else:
            ca_path = None
        return {
            "environment_id": info.get("environmentId"),
            "graphql_url": info.get("graphqlUrl"),
            "adbc_url": info.get("adbcUrl"),
            "jdbc_url": info.get("jdbcUrl"),
            "flight_host": info.get("flightHost"),
            "flight_port": info.get("flightPort"),
            "env": env,
            "ca_path": ca_path,
        }

    # endregion


# region Request building


def _as_list(value: Any) -> list[Any] | None:
    if value is None:
        return None
    if isinstance(value, (str, dict)):
        return [value]
    return list(value)


def _group_by_ref(value: str | dict[str, Any]) -> dict[str, Any]:
    """Turn a qualified group-by name or dict into the gateway's object form.

    The suffix rule is MetricFlow's `StructuredLinkableSpecName.from_name`, extended with `__extract_<part>`, which MetricFlow accepts only in object form.
    A name whose last segment is neither a grain nor a date part is sent whole, for the gateway to resolve.
    """
    if isinstance(value, dict):
        ref: dict[str, Any] = {"name": value["name"]}
        grain = value.get("grain")
        date_part = value.get("date_part", value.get("datePart"))
        if grain:
            ref["grain"] = grain.lower()
        if date_part:
            ref["datePart"] = date_part.lower()
        return ref
    name, dunder, suffix = value.rpartition("__")
    suffix = suffix.lower()
    if dunder and suffix in _GRAINS:
        return {"name": name, "grain": suffix}
    if dunder and suffix.startswith(_DATE_PART_PREFIX):
        return {"name": name, "datePart": suffix[len(_DATE_PART_PREFIX) :]}
    return {"name": value}


def _order_by(value: str | dict[str, Any]) -> dict[str, Any]:
    if isinstance(value, dict):
        return {"name": value["name"], "descending": bool(value.get("descending"))}
    if value.startswith("-"):
        return {"name": value[1:], "descending": True}
    return {"name": value, "descending": False}


def _filter(value: dict[str, Any] | tuple) -> dict[str, Any]:
    if isinstance(value, dict):
        group_by = value.get("group_by", value.get("groupBy"))
        op, operand = value["op"], value.get("value")
    else:
        group_by, op, *rest = value
        operand = rest[0] if rest else None
    result = {"groupBy": _group_by_ref(group_by), "op": op.upper()}
    if operand is not None:
        result["value"] = (
            [_instant(v) for v in operand]
            if isinstance(operand, (list, tuple, set))
            else _instant(operand)
        )
    return result


def _having(value: dict[str, Any] | tuple) -> dict[str, Any]:
    if isinstance(value, dict):
        return {"metric": value["metric"], "op": value["op"], "value": value["value"]}
    metric, op, operand = value
    return {"metric": metric, "op": op, "value": operand}


def _instant(value: Any) -> Any:
    """A date or datetime as ISO-8601; any other value unchanged."""
    if isinstance(value, datetime.date):
        return value.isoformat()
    return value


def _time_range(value: tuple | dict[str, Any]) -> dict[str, str]:
    start, end = (
        (value.get("start"), value.get("end")) if isinstance(value, dict) else value
    )
    bounds = {"start": _instant(start), "end": _instant(end)}
    return {key: bound for key, bound in bounds.items() if bound is not None}


def _group_limit(value: dict[str, Any]) -> dict[str, Any]:
    group_by = value.get("group_by", value.get("groupBy"))
    return {
        "groupBy": [_group_by_ref(ref) for ref in _as_list(group_by) or []],
        "top": value["top"],
        "metric": value["metric"],
        "descending": bool(value.get("descending", True)),
    }


def _query_request(
    metrics: str | Sequence[str] | None,
    group_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
    where: str | Sequence[str] | None = None,
    filters: Sequence[dict[str, Any] | tuple] | None = None,
    having: Sequence[dict[str, Any] | tuple] | None = None,
    order_by: str | dict[str, Any] | Sequence[str | dict[str, Any]] | None = None,
    limit: int | None = None,
    offset: int | None = None,
    time_range: tuple | dict[str, Any] | None = None,
    group_limit: dict[str, Any] | None = None,
    saved_query: str | None = None,
    apply_group_by: bool = True,
) -> dict[str, Any]:
    """Build the gateway's `Query` body, leaving out every argument that is `None` and `applyGroupBy` unless it is `False`."""
    if saved_query is not None and _as_list(metrics):
        raise ValueError(
            f"Saved query '{saved_query}' names its own metrics: leave out metrics."
        )
    if not apply_group_by and (saved_query is not None or _as_list(metrics)):
        raise ValueError(
            "apply_group_by=False lists the rows of a query without metrics: "
            "leave out metrics and saved_query."
        )
    request: dict[str, Any] = {
        "metrics": None if saved_query is not None else _as_list(metrics) or [],
        "savedQuery": saved_query,
        "groupBy": None
        if group_by is None
        else [_group_by_ref(ref) for ref in _as_list(group_by)],
        "where": _as_list(where),
        "filters": None if filters is None else [_filter(f) for f in filters],
        "having": None if having is None else [_having(h) for h in having],
        "orderBy": None
        if order_by is None
        else [_order_by(o) for o in _as_list(order_by)],
        "limit": limit,
        "offset": offset,
        "timeRange": None if time_range is None else _time_range(time_range),
        "groupLimit": None if group_limit is None else _group_limit(group_limit),
        "applyGroupBy": None if apply_group_by else False,
    }
    return {key: value for key, value in request.items() if value is not None}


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
        from hsfs.engine import _pandas_integers

        return _pandas_integers._frame_from_rows(rows, names)
    if dataframe_type == "python":
        return result.to_pylist()
    from hsfs.engine import _pandas_integers

    return _pandas_integers._table_to_pandas(result)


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
