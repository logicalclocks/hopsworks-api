#
#   Copyright 2020 Logical Clocks AB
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

import copy
import json
import logging
import time
import warnings
from datetime import date, datetime, timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    TypeVar,
)
from urllib.parse import urlparse

import avro.schema
import hsfs.expectation_suite
import humps
from hopsworks_apigen import deprecated, deprecation, public
from hopsworks_common import client, job, spark_connect_utils
from hopsworks_common.client.exceptions import FeatureStoreException, RestAPIError
from hopsworks_common.core import alerts_api
from hopsworks_common.core.constants import (
    HAS_DELTALAKE_PYTHON,
    HAS_DELTALAKE_SPARK,
    HAS_NUMPY,
    HAS_POLARS,
    HAS_PYICEBERG,
)
from hopsworks_common.core.sink_job_configuration import SinkJobConfiguration
from hsfs import (
    engine,
    feature,
    feature_group_writer,
    tag,
    user,
    util,
)
from hsfs import (
    feature_store as feature_store_mod,
)
from hsfs import (
    storage_connector as sc,
)
from hsfs.constructor import filter as filter_module
from hsfs.constructor import query
from hsfs.core import data_source as ds
from hsfs.core import (
    deltastreamer_jobconf,
    expectation_suite_engine,
    explicit_provenance,
    external_feature_group_engine,
    feature_group_engine,
    feature_monitoring_config_engine,
    feature_monitoring_result_engine,
    feature_store_api,
    great_expectation_engine,
    job_api,
    kafka_engine,
    online_ingestion,
    online_ingestion_api,
    partition_transforms,
    spine_group_engine,
    statistics_engine,
    transformation_execution_dag,
    validation_report_engine,
    validation_result_engine,
)
from hsfs.core import feature_monitoring_config as fmc
from hsfs.core import feature_monitoring_result as fmr
from hsfs.core.constants import (
    HAS_CONFLUENT_KAFKA,
    HAS_GREAT_EXPECTATIONS,
)
from hsfs.core.variable_api import VariableApi
from hsfs.core.vector_db_client import VectorDbClient

# if great_expectations is not installed, we will default to using native Hopsworks class as return values
from hsfs.decorators import _uses_great_expectations, typechecked
from hsfs.embedding import EmbeddingIndex
from hsfs.online_config import OnlineConfig
from hsfs.statistics_config import StatisticsConfig
from hsfs.transformation_function import TransformationFunction, TransformationType
from hsfs.validation_report import ValidationReport


if TYPE_CHECKING:
    if HAS_CONFLUENT_KAFKA:
        import confluent_kafka
    if HAS_NUMPY:
        import numpy as np
    if HAS_POLARS:
        import polars as pl
    import pandas as pd
    from hopsworks_common.alert import FeatureGroupAlert
    from hsfs.constructor.filter import Filter, Logic
    from hsfs.core.job import Job
    from hsfs.core.multi_table_ingestion import MultiTableIngestionJob
    from hsfs.ge_validation_result import ValidationResult
    from hsfs.hopsworks_udf import HopsworksUdf
    from hsfs.statistics import Statistics


if HAS_GREAT_EXPECTATIONS:
    import great_expectations

_logger = logging.getLogger(__name__)


def _validate_partitioned_by(
    partitioned_by: list[str] | None,
    partition_key: list[str] | None,
    event_time: str | None,
    time_travel_format: str | None,
    primary_key: list[str] | None,
) -> list[str] | None:
    """Fast-fail client-side validation for `partitioned_by` transform expressions.

    Parses the expressions and applies the per-format matrix from
    [`partition_transforms`][hsfs.core.partition_transforms], returning the
    canonical expression strings. The backend remains the source of truth —
    schema-dependent checks (source column existence and types) run
    server-side against the final feature list.
    """
    if partitioned_by is None:
        return None
    if not isinstance(partitioned_by, list) or len(partitioned_by) == 0:
        raise FeatureStoreException(
            "partitioned_by must be a non-empty list of transform "
            "expressions, e.g. ['day(ts)', 'bucket(16, id)']."
        )
    if partition_key:
        raise FeatureStoreException(
            "Set either partition_key or partitioned_by, not both. "
            "partition_key is identity partitioning on columns; "
            "partitioned_by is the transform form."
        )
    transforms = partition_transforms._parse(partitioned_by)
    partition_transforms._validate_for_format(
        transforms, time_travel_format, primary_key, event_time
    )
    return partition_transforms._serialize(transforms)


def _canonical_columns(columns: list[str], param: str) -> list[str]:
    """Canonicalize a column list to stored feature names, rejecting duplicates.

    Hopsworks sanitizes feature names (lower case, spaces to underscores) via
    [`_autofix_feature_name`][hopsworks.util._autofix_feature_name], so a layout
    column list is rewritten to match the stored names; `["id", "ID"]` is one
    logical column and is rejected as a duplicate rather than silently kept.
    """
    canonical = []
    seen = set()
    for col in columns:
        if not isinstance(col, str) or not col:
            raise FeatureStoreException(f"{param} entries must be column names.")
        fixed = util._autofix_feature_name(col)
        if fixed in seen:
            raise FeatureStoreException(
                f"{param} contains duplicate columns: {columns}."
            )
        seen.add(fixed)
        canonical.append(fixed)
    return canonical


def _validate_zorder_by(
    zorder_by: list[str] | None,
    time_travel_format: str | None,
) -> list[str] | None:
    """Fast-fail client-side validation for `zorder_by`.

    z-ordering is supported for ICEBERG (applied by
    [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize]) and
    HUDI (inline clustering on writes). DELTA is rejected: liquid clustering
    through `clustered_by` covers the use case.
    """
    if zorder_by is None:
        return None
    if not isinstance(zorder_by, list) or len(zorder_by) == 0:
        raise FeatureStoreException(
            "zorder_by must be a non-empty list of column names."
        )
    # Feature names are sanitized to lower case, so columns are canonicalized
    # and deduplicated case-insensitively (["id", "ID"] is one column).
    canonical = _canonical_columns(zorder_by, "zorder_by")
    if len(canonical) > partition_transforms.MAX_CLUSTER_COLUMNS:
        raise FeatureStoreException(
            f"zorder_by supports at most "
            f"{partition_transforms.MAX_CLUSTER_COLUMNS} columns."
        )
    fmt = (time_travel_format or "NONE").upper()
    if fmt == "DELTA":
        raise FeatureStoreException(
            "zorder_by is not supported on DELTA. Use clustered_by: liquid "
            "clustering covers the same use case."
        )
    if fmt not in ("ICEBERG", "HUDI"):
        raise FeatureStoreException(
            f"zorder_by requires time_travel_format ICEBERG or HUDI; got {fmt!r}."
        )
    return canonical


def _validate_clustered_by(
    clustered_by: list[str] | None,
    time_travel_format: str | None,
    partition_key: list[str] | None,
) -> list[str] | None:
    """Fast-fail client-side validation for `clustered_by`.

    Liquid clustering is a Delta mechanism, so `clustered_by` requires
    `time_travel_format="DELTA"`.
    Delta forbids combining clustering with hive-style partitioning on the
    same table, so `clustered_by` and `partition_key` are mutually exclusive.
    """
    if clustered_by is None:
        return None
    if not isinstance(clustered_by, list) or len(clustered_by) == 0:
        raise FeatureStoreException(
            "clustered_by must be a non-empty list of column names."
        )
    # Feature names are sanitized to lower case, so columns are canonicalized
    # and deduplicated case-insensitively (["id", "ID"] is one column).
    canonical = _canonical_columns(clustered_by, "clustered_by")
    if len(canonical) > partition_transforms.MAX_CLUSTER_COLUMNS:
        raise FeatureStoreException(
            f"clustered_by supports at most "
            f"{partition_transforms.MAX_CLUSTER_COLUMNS} columns (the Delta "
            "liquid clustering limit)."
        )
    fmt = (time_travel_format or "NONE").upper()
    if fmt != "DELTA":
        raise FeatureStoreException(
            "clustered_by is Delta liquid clustering and requires "
            f"time_travel_format DELTA; got {fmt!r}. On ICEBERG use "
            "partitioned_by transforms and zorder_by instead."
        )
    if partition_key:
        raise FeatureStoreException(
            "Set either partition_key or clustered_by, not both: Delta does "
            "not support liquid clustering on a hive-partitioned table."
        )
    return canonical


def _validate_bucket_index(
    bucket_index: dict[str, Any] | None,
    time_travel_format: str | None,
    primary_key: list[str] | None,
) -> dict[str, Any] | None:
    """Fast-fail client-side validation for `bucket_index`.

    The Hudi bucket index hashes the given primary key field into a fixed
    number of buckets; other formats express bucketing as a partition
    transform (`bucket(N, col)` on Iceberg), so `bucket_index` requires
    `time_travel_format="HUDI"`.
    """
    if bucket_index is None:
        return None
    if not isinstance(bucket_index, dict) or not (
        {"field", "num_buckets"}
        <= set(bucket_index.keys())
        <= {"field", "num_buckets", "engine"}
    ):
        raise FeatureStoreException(
            "bucket_index must be a dict with the keys 'field' and "
            "'num_buckets' (and optionally 'engine'), e.g. "
            "{'field': 'id', 'num_buckets': 16}."
        )
    if (
        not isinstance(bucket_index["num_buckets"], int)
        or bucket_index["num_buckets"] < 1
    ):
        raise FeatureStoreException(
            "bucket_index 'num_buckets' must be a positive integer."
        )
    if bucket_index.get("engine") not in (None, "simple"):
        raise FeatureStoreException(
            "bucket_index 'engine' must be 'simple'. Consistent hashing "
            "requires a merge-on-read table with a clustering lifecycle, "
            "which Hopsworks Hudi feature groups (copy-on-write) do not "
            "support."
        )
    fmt = (time_travel_format or "NONE").upper()
    if fmt != "HUDI":
        raise FeatureStoreException(
            "bucket_index configures the Hudi bucket index and requires "
            f"time_travel_format HUDI; got {fmt!r}. On ICEBERG use the "
            "bucket(N, col) partition transform instead."
        )
    # Feature names are sanitized (lower case, spaces to underscores);
    # canonicalize the field so it matches the stored primary key.
    field = bucket_index["field"]
    if not isinstance(field, str) or not field:
        raise FeatureStoreException("bucket_index 'field' must be a column name.")
    field = util._autofix_feature_name(field)
    if primary_key and field not in [
        util._autofix_feature_name(pk) for pk in primary_key
    ]:
        raise FeatureStoreException(
            f"bucket_index field {bucket_index['field']!r} must be part of "
            f"the primary key {primary_key} (a Hudi bucket index hashes the "
            "record key)."
        )
    canonical = dict(bucket_index)
    canonical["field"] = field
    return canonical


def _validate_sort_order(
    sort_order: list[str] | None,
    time_travel_format: str | None,
    zorder_by: list[str] | None = None,
) -> list[str] | None:
    """Fast-fail client-side validation for `sort_order`.

    A persistent write sort order is an Iceberg table property, so
    `sort_order` requires `time_travel_format="ICEBERG"`.
    `sort_order` and `zorder_by` prescribe conflicting file layouts (writes
    sorted linearly, maintenance rewriting on the z-curve), so only one may
    be the stored default.
    Returns the canonical expression strings
    (`"col asc nulls first"` / `"col desc nulls last"`).
    """
    if sort_order is None:
        return None
    if not isinstance(sort_order, list) or len(sort_order) == 0:
        raise FeatureStoreException(
            "sort_order must be a non-empty list of sort expressions, "
            "e.g. ['merchant_id asc', 'amount desc nulls last']."
        )
    fmt = (time_travel_format or "NONE").upper()
    if fmt != "ICEBERG":
        raise FeatureStoreException(
            "sort_order is a persistent Iceberg table sort order and "
            f"requires time_travel_format ICEBERG; got {fmt!r}. On DELTA "
            "use clustered_by; on HUDI use zorder_by."
        )
    if zorder_by:
        raise FeatureStoreException(
            "Set either sort_order or zorder_by, not both: they prescribe "
            "conflicting file layouts (writes would sort linearly while "
            "optimize() rewrites on the z-curve). A one-off z-order stays "
            "available via optimize(strategy='zorder', columns=[...])."
        )
    return [str(f) for f in partition_transforms._parse_sort_order(sort_order)]


@public
@typechecked
class FeatureGroupBase:
    """Feature group object.

    Parameters:
        name: Name of the feature group to create.
        version: Version number of the feature group.
        featurestore_id: ID of the feature store to create the feature group in.
        location: Location to store the feature group data.
        event_time: Event time column for the feature group.
        online_enabled: Whether to enable online serving for this feature group.
        id: ID of the feature group.
        embedding_index: Embedding index configuration for vector similarity search.
        expectation_suite: Great Expectations suite for data validation.
        online_topic_name: Name of the Kafka topic for online serving.
        topic_name: Name of the Kafka topic for streaming.
        notification_topic_name: Name of the Kafka topic for notifications.
        deprecated: Whether this feature group is deprecated.
        online_config: Configuration for online serving.
        data_source: Data source configuration.
        ttl: Time-to-live (TTL) configuration for this feature group.
        ttl_enabled:
            Whether to enable time-to-live (TTL) for this feature group.
            Defaults to True if `ttl` is set.
        online_disk:
            Whether to enable online disk storage for this feature group.
            Overrides `online_config.table_space`.
            Defaults to using cluster wide configuration `featurestore_online_tablespace` to identify tablespace for disk storage.
        sink_enabled: Whether to enable sink from data source to feature group. A storage connector and data source must be defined for the feature group.
    """

    NOT_FOUND_ERROR_CODE = 270009

    # Subclasses that support transformation functions (FeatureGroup) shadow
    # this in __init__; the class-level default keeps graph-reading methods
    # (e.g. visualize_transformations) working on ExternalFeatureGroup and
    # SpineGroup instead of raising AttributeError.
    _transformation_function_execution_dag: (
        transformation_execution_dag.TransformationExecutionDAG | None
    ) = None

    @public
    def visualize_transformations(self, mode: str = "auto", orient: str = "LR") -> None:
        """Visualize the transformation function execution DAG attached to this feature group.

        Renders the transformation pipeline as a directed graph of input features,
        transformation functions, dependency edges with their linking column names,
        and output features.
        The default mode (`"auto"`) renders a Mermaid `flowchart` inline in Jupyter
        and falls back to a text representation otherwise.

        Parameters:
            mode: Display mode. One of `"auto"` (default), `"text"`, `"mermaid"`.
            orient: Layout direction for the rendered flowchart. One of:
                `"LR"` (left-to-right, default), `"TB"` (top-to-bottom),
                `"BT"` (bottom-to-top), `"RL"` (right-to-left).

        Raises:
            `FeatureStoreException`: If no transformation functions are attached to the feature group.
        """
        if self._transformation_function_execution_dag is None:
            raise FeatureStoreException(
                "No transformation functions attached to this feature group."
            )
        self._transformation_function_execution_dag._visualize(mode=mode, orient=orient)

    def __init__(
        self,
        name: str | None,
        version: int | None,
        featurestore_id: int | None,
        location: str | None,
        event_time: str | int | date | datetime | None = None,
        online_enabled: bool = False,
        id: int | None = None,
        embedding_index: EmbeddingIndex | None = None,
        expectation_suite: (
            hsfs.expectation_suite.ExpectationSuite
            | great_expectations.core.ExpectationSuite
            | dict[str, Any]
            | None
        ) = None,
        online_topic_name: str | None = None,
        topic_name: str | None = None,
        notification_topic_name: str | None = None,
        deprecated: bool = False,
        online_config: OnlineConfig | dict[str, Any] | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        ttl: float | timedelta | None = None,
        ttl_enabled: bool | None = None,
        online_disk: bool | None = None,
        sink_enabled: bool | None = False,
        missing_mandatory_tags: list[dict[str, Any]] | None = None,
        **kwargs,
    ) -> None:
        self._version = version
        self._name = name
        self.event_time = event_time
        self._online_enabled = online_enabled or embedding_index is not None
        self._location = location
        self._id = id
        self._subject = None
        self._online_topic_name = online_topic_name
        self._topic_name = topic_name
        self._notification_topic_name = notification_topic_name
        self._deprecated = deprecated
        self._feature_store_id = featurestore_id
        self._feature_store = None
        self._variable_api: VariableApi = VariableApi()
        self._alert_api = alerts_api.AlertsApi()
        self.ttl = ttl
        self._ttl_enabled = ttl_enabled if ttl_enabled is not None else ttl is not None
        self._sink_enabled = sink_enabled
        self._missing_mandatory_tags = missing_mandatory_tags or []

        self._online_config = (
            OnlineConfig.from_response_json(online_config)
            if isinstance(online_config, dict)
            else online_config
        )
        if online_disk is not None:
            if self._online_config is None:
                # Make sure online config is initialized
                self._online_config = OnlineConfig()

            if online_disk:
                self._online_config.table_space = (
                    self._variable_api._get_featurestore_online_tablespace()
                )
            else:
                # An empty string is interpreted as don't set table space, while None uses the cluster default
                self._online_config.table_space = ""

        if data_source:
            self.data_source = (
                ds.DataSource.from_response_json(data_source)
                if isinstance(data_source, dict)
                else data_source
            )
        else:
            self.data_source = ds.DataSource()

        self._multi_part_insert: bool = False
        self._embedding_index = embedding_index
        # use setter for correct conversion
        self.expectation_suite = expectation_suite

        self._feature_group_engine: feature_group_engine.FeatureGroupEngine | None = (
            None
        )
        self._statistics_engine: statistics_engine.StatisticsEngine = (
            statistics_engine.StatisticsEngine(featurestore_id, self.ENTITY_TYPE)
        )
        self._great_expectation_engine: great_expectation_engine.GreatExpectationEngine = great_expectation_engine.GreatExpectationEngine(
            featurestore_id
        )
        if self._id is not None:
            if expectation_suite:
                self._expectation_suite._init_expectation_engine(
                    feature_store_id=featurestore_id, feature_group_id=self._id
                )
            self._expectation_suite_engine: (
                expectation_suite_engine.ExpectationSuiteEngine | None
            ) = expectation_suite_engine.ExpectationSuiteEngine(
                feature_store_id=featurestore_id, feature_group_id=self._id
            )
            self._validation_report_engine: (
                validation_report_engine.ValidationReportEngine | None
            ) = validation_report_engine.ValidationReportEngine(
                featurestore_id, self._id
            )
            self._validation_result_engine: (
                validation_result_engine.ValidationResultEngine | None
            ) = validation_result_engine.ValidationResultEngine(
                featurestore_id, self._id
            )
            self._feature_monitoring_config_engine: (
                feature_monitoring_config_engine.FeatureMonitoringConfigEngine | None
            ) = feature_monitoring_config_engine.FeatureMonitoringConfigEngine(
                feature_store_id=featurestore_id,
                feature_group_id=self._id,
            )
            self._feature_monitoring_result_engine: feature_monitoring_result_engine.FeatureMonitoringResultEngine = feature_monitoring_result_engine.FeatureMonitoringResultEngine(
                feature_store_id=self._feature_store_id,
                feature_group_id=self._id,
            )

        self.check_deprecated()

    @public
    def check_deprecated(self) -> None:
        """Print a warning if this feature group is deprecated."""
        if self.deprecated:
            warnings.warn(
                f"Feature Group `{self._name}`, version `{self._version}` is deprecated",
                stacklevel=1,
            )

    @public
    def delete(
        self,
        force: bool = False,
        delete_feature_views: bool = False,
        delete_data: bool = True,
    ) -> None:
        """Drop the entire feature group along with its feature data.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(
                    name='bitcoin_price',
                    version=1
                    )

            # delete the feature group
            fg.delete()

            # or delete it and keep its offline data on its S3, GCS or Glue data source
            fg.delete(delete_data=False)
            ```

        Danger: Potentially dangerous operation
            This operation drops all metadata associated with **this version** of the feature group **and** all the feature data in offline and online storage associated with it.
            With `delete_data=False`, a feature group on an S3, GCS or Glue data source keeps its offline data: the objects under its path, and its Glue table.
            Its online data, commits, statistics and jobs are deleted either way.
            So is its Kafka topic, unless it is the project's shared topic, or another feature group or a model deployment uses it.

        Note: Recreating a feature group whose data was kept
            A feature group created later at the same table location, with the original table format, schema, primary key, event time and partition key, reads and writes the kept table; an upsert matches kept rows on those keys.
            A Hudi table also needs the original name, version and `hudi_precombine_key`, since Hudi refuses a write whose table name or precombine field differs from the ones the table was created with.
            On S3 or GCS the same name and version reach that location only when the original feature group used the default path; otherwise pass the original `path`.
            On Glue the location of an existing catalog table wins over the path, so the same database and table name reach it.
            Another table name starts empty only with no `path` or an unused one, since a `path` you pass is used when the catalog has no table of that name.
            Hopsworks commit history, statistics and online data are not restored: `commit_details()` starts empty, and `as_of` and incremental reads fail until an insert registers a commit.
            `insert()` upserts into the kept table, and `insert(overwrite=True)` replaces its rows. Where that empties the feature group first, the history goes too.

        Parameters:
            force: When True, delete the feature group even if feature views depend on it, leaving those feature views in place (degraded) rather than failing.
                When False, deletion fails if the feature group is used by a feature view.
            delete_feature_views: When True, also delete the feature views that depend on this feature group, along with their training data.
            delete_data: When False, keep the offline data the feature group stores on its S3, GCS or Glue data source.
                A feature group whose offline data is in Hopsworks cannot keep it, so the deletion fails.
                Requires Hopsworks 5.3 or later.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request, including `delete_data=False` on a feature group whose offline data is in Hopsworks.
            hopsworks.client.exceptions.FeatureStoreException: If `delete_data` is False and the backend predates Hopsworks 5.3.
        """
        warnings.warn(
            f"All jobs associated to feature group `{self._name}`, version `{self._version}` will be removed.",
            util.JobWarning,
            stacklevel=1,
        )
        self._feature_group_engine._delete(
            self,
            force=force,
            delete_feature_views=delete_feature_views,
            delete_data=delete_data,
        )

    @public
    def select_all(
        self,
        include_primary_key: bool = True,
        include_foreign_key: bool = True,
        include_partition_key: bool = True,
        include_event_time: bool = True,
    ) -> query.Query:
        """Select all features along with primary key and event time from the feature group and return a query object.

        The query can be used to construct joins of feature groups or create a feature view.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instances
            fg1 = fs.get_or_create_feature_group(...)
            fg2 = fs.get_or_create_feature_group(...)

            # construct the query
            query = fg1.select_all().join(fg2.select_all())

            # show first 5 rows
            query.show(5)

            # select all features exclude primary key and event time
            from hsfs.feature import Feature
            fg = fs.create_feature_group(
                    "fg",
                    features=[
                            Feature("id", type="string"),
                            Feature("ts", type="bigint"),
                            Feature("f1", type="date"),
                            Feature("f2", type="double")
                            ],
                    primary_key=["id"],
                    event_time="ts")

            query = fg.select_all()
            query.features
            # [Feature('id', ...), Feature('ts', ...), Feature('f1', ...), Feature('f2', ...)]

            query = fg.select_all(include_primary_key=False, include_event_time=False)
            query.features
            # [Feature('f1', ...), Feature('f2', ...)]
            ```

        Parameters:
            include_primary_key: If `True`, include primary key of the feature group to the feature list.
            include_foreign_key: If `True`, include foreign key of the feature group to the feature list.
            include_partition_key: If `True`, include partition key of the feature group to the feature list.
            include_event_time: If `True`, include event time of the feature group to the feature list.

        Returns:
            A query object with all features of the feature group.
        """
        removed_keys = []

        if not include_event_time:
            removed_keys += [self.event_time]
        if not include_primary_key:
            removed_keys += self.primary_key
        if not include_foreign_key:
            removed_keys += self.foreign_key
        if not include_partition_key:
            removed_keys += self.partition_key

        if removed_keys:
            return self.select_except(removed_keys)
        return query.Query(
            left_feature_group=self,
            left_features=self._features,
            feature_store_name=self._feature_store_name,
            feature_store_id=self._feature_store_id,
        )

    @public
    def select_features(self) -> query.Query:
        """Select all the features in the feature group and return a query object.

        Queries define the schema of Feature View objects which can be used to create Training Datasets, read from the Online Feature Store, and more.
        They can also be composed to create more complex queries using the `join` method.

        Info:
            This method does not select the primary key and event time of the feature group.
            Use `select_all` to include them.
            Note that primary keys do not need to be included in the query to allow joining on them.

        Example:
            ```python
            # connect to the Feature Store
            fs = hopsworks.login().get_feature_store()

            # Some dataframe to create the feature group with
            # both an event time and a primary key column
            my_df.head()
            +------------+------------+------------+------------+
            |    id      | feature_1  |    ...     |    ts      |
            +------------+------------+------------+------------+
            |     8      |     8      |            |    15      |
            |     3      |     3      |    ...     |    6       |
            |     1      |     1      |            |    18      |
            +------------+------------+------------+------------+

            # Create the Feature Group instances
            fg1 = fs.create_feature_group(
                    name = "fg1",
                    version=1,
                    primary_key=["id"],
                    event_time="ts",
                )

            # Insert data to the feature group.
            fg1.insert(my_df)

            # select all features from `fg1` excluding primary key and event time
            query = fg1.select_features()

            # show first 3 rows
            query.show(3)

            # Output, no id or ts columns
            +------------+------------+------------+
            | feature_1  | feature_2  | feature_3  |
            +------------+------------+------------+
            |     8      |     7      |    15      |
            |     3      |     1      |     6      |
            |     1      |     2      |    18      |
            +------------+------------+------------+
            ```

        Example:
            ```python
            # connect to the Feature Store
            fs = hopsworks.login().get_feature_store()

            # Get the Feature Group from the previous example
            fg1 = fs.get_feature_group("fg1", 1)

            # Some dataframe to create another feature group
            # with a primary key column
            +------------+------------+------------+
            |    id_2    | feature_6  | feature_7  |
            +------------+------------+------------+
            |     8      |     11     |            |
            |     3      |     4      |    ...     |
            |     1      |     9      |            |
            +------------+------------+------------+

            # join the two feature groups on their indexes, `id` and `id_2`
            # but does not include them in the query
            query = fg1.select_features().join(fg2.select_features(), left_on="id", right_on="id_2")

            # show first 5 rows
            query.show(3)

            # Output
            +------------+------------+------------+------------+------------+
            | feature_1  | feature_2  | feature_3  | feature_6  | feature_7  |
            +------------+------------+------------+------------+------------+
            |     8      |     7      |    15      |    11      |    15      |
            |     3      |     1      |     6      |     4      |     3      |
            |     1      |     2      |    18      |     9      |    20      |
            +------------+------------+------------+------------+------------+
            ```

        Returns:
            A query object with all features of the feature group.
        """
        select_features = self.primary_key + self.foreign_key + [self.event_time]
        if not isinstance(self, ExternalFeatureGroup):
            select_features = select_features + self.partition_key

        query = self.select_except(select_features)

        _logger.info(
            f"Using {[f.name for f in query.features]} from feature group `{self.name}` as features for the query."
            " To include primary key and event time use `select_all`."
        )

        return query

    @public
    def select(self, features: list[str | feature.Feature]) -> query.Query:
        """Select a subset of features of the feature group and return a query object.

        The query can be used to construct joins of feature groups or create a feature view with a subset of features of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            from hsfs.feature import Feature
            fg = fs.create_feature_group(
                    "fg",
                    features=[
                            Feature("id", type="string"),
                            Feature("ts", type="bigint"),
                            Feature("f1", type="date"),
                            Feature("f2", type="double")
                            ],
                    primary_key=["id"],
                    event_time="ts")

            # construct query
            query = fg.select(["id", "f1"])
            query.features
            # [Feature('id', ...), Feature('f1', ...)]
            ```

        Parameters:
            features: A list of `Feature` objects or feature names as strings to be selected.

        Returns:
            A query object with the selected features of the feature group.
        """
        return query.Query(
            left_feature_group=self,
            left_features=features,
            feature_store_name=self._feature_store_name,
            feature_store_id=self._feature_store_id,
        )

    @public
    def select_except(
        self, features: list[str | feature.Feature] | None = None
    ) -> query.Query:
        """Select all features including primary key and event time feature of the feature group except provided `features` and return a query object.

        The query can be used to construct joins of feature groups or create a feature view with a subset of features of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            from hsfs.feature import Feature
            fg = fs.create_feature_group(
                    "fg",
                    features=[
                            Feature("id", type="string"),
                            Feature("ts", type="bigint"),
                            Feature("f1", type="date"),
                            Feature("f2", type="double")
                            ],
                    primary_key=["id"],
                    event_time="ts")

            # construct query
            query = fg.select_except(["ts", "f1"])
            query.features
            # [Feature('id', ...), Feature('f1', ...)]
            ```

        Parameters:
            features:
                A list of `Feature` objects or feature names as strings to be excluded from the selection.
                `None` or `[]` selects all features.

        Returns:
            A query object with the selected features of the feature group.
        """
        if features:
            except_features = [
                f.name if isinstance(f, feature.Feature) else f for f in features
            ]
            return query.Query(
                left_feature_group=self,
                left_features=[
                    f for f in self._features if f.name not in except_features
                ],
                feature_store_name=self._feature_store_name,
                feature_store_id=self._feature_store_id,
            )
        return self.select_all()

    @staticmethod
    def _distinct_rows(frame: Any) -> Any:
        """Drop duplicate rows, in whichever dataframe the engine returned.

        Spark is checked before pandas, and by type: a Spark DataFrame carries
        `drop_duplicates` too, so a capability check would take the pandas branch and fail on
        its `ignore_index` keyword.
        """
        if spark_connect_utils._is_spark_dataframe(frame):
            return frame.distinct()
        if HAS_POLARS:
            import polars as pl

            if isinstance(frame, pl.DataFrame):
                return frame.unique(maintain_order=True)
        if hasattr(frame, "drop_duplicates"):  # pandas
            return frame.drop_duplicates(ignore_index=True)
        raise FeatureStoreException(
            f"Cannot take distinct rows of a {type(frame).__name__}. Read the primary keys as"
            " a dataframe: `dataframe_type` must be one of 'default', 'spark', 'pandas' or"
            " 'polars'."
        )

    @public
    def read_primary_keys(
        self,
        online: bool = False,
        dataframe_type: Literal["default", "spark", "pandas", "polars"] = "default",
        read_options: dict[str, Any] | None = None,
    ) -> pd.DataFrame | pl.DataFrame | TypeVar("pyspark.sql.DataFrame"):
        """Read the distinct primary key values of this feature group, one row per entity.

        A feature group holds one row per entity per event time, so its key columns repeat.
        This reads only those columns and returns each combination once, which is the set of
        entities the feature group knows about.

        The result is a frame of entities with no time in it, so it is not yet a `spine_df`:
        `get_batch_data` needs a prediction time per row. Cross it with the time to compute
        features as of.

        Example: the latest feature values for every entity
            ```python
            import datetime
            from hsfs.constructor.prediction_times import PredictionTimes

            fg = feature_view.get_root_fg()
            now = datetime.datetime.now(datetime.timezone.utc)

            spine_df = PredictionTimes.of([now]).cross(
                fg.read_primary_keys(), event_time=fg.event_time
            )
            latest = feature_view.get_batch_data(spine_df=spine_df)
            ```

        Parameters:
            online:
                Read from the online storage rather than the offline storage. Defaults to
                `False`.
            dataframe_type:
                One of `"default"`, `"spark"`, `"pandas"` or `"polars"`, as on
                [`read`][hsfs.feature_group.FeatureGroup.read]. `"default"` maps to a Spark
                dataframe under the Spark engine and a Pandas dataframe under the Python
                engine. `"pandas"` works on both. `"polars"` is a Python-engine type; the Spark
                engine's converter rejects it, as it does for `read`. Types with no notion of a
                distinct row, such as `"numpy"` and `"python"`, are refused here even though
                `read` returns them.
            read_options:
                Additional options as key/value pairs to pass to the execution engine.

        Returns:
            A dataframe of the primary key columns with duplicate rows removed.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the feature group has no
                primary key, or `dataframe_type` is one that cannot carry distinct rows.
        """
        if not self.primary_key:
            raise FeatureStoreException(
                f"Feature group `{self.name}` has no primary key, so it has no entities to"
                " return."
            )
        # Deliberately not self.read(): that path applies the scheduler's HOPS_START_TIME /
        # HOPS_END_TIME window, which would silently narrow the entity population to whatever
        # interval a job happens to be processing.
        frame = self.select(self.primary_key).read(
            online=online,
            dataframe_type=dataframe_type,
            read_options=read_options or {},
        )
        return self._distinct_rows(frame)

    @public
    def filter(self, f: filter_module.Filter | filter_module.Logic) -> query.Query:
        """Apply filter to the feature group.

        Selects all features and returns the resulting `Query` with the applied filter.

        Example:
            ```python
            from hsfs.feature import Feature

            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.filter(Feature("weekly_sales") > 1000)
            ```

        If you are planning to join the filtered feature group later on with another feature group, make sure to select the filtered feature explicitly from the respective feature group:

        Example:
            ```python
            fg.filter(fg.feature1 == 1).show(10)
            ```

        Composite filters require parenthesis and symbols for logical operands (e.g. `&`, `|`, ...):

        Example:
            ```python
            fg.filter((fg.feature1 == 1) | (fg.feature2 >= 2))
            ```

        Parameters:
            f: Filter object.

        Returns:
            The query object with the applied filter.
        """
        return self.select_all().filter(f)

    @public
    def add_tag(self, name: str, value: Any) -> None:
        """Attach a tag to a feature group.

        A tag consists of a name-value pair.
        Tag names are unique identifiers across the whole cluster.
        The value of a tag can be any valid json -- primitives, arrays or json objects.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.add_tag(name="example_tag", value="42")
            ```

        Parameters:
            name: Name of the tag to be added.
            value: Value of the tag to be added.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._add_tag(self, name, value)

    @public
    def delete_tag(self, name: str) -> None:
        """Delete a tag attached to a feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.delete_tag("example_tag")
            ```

        Parameters:
            name: Name of the tag to be removed.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._delete_tag(self, name)

    @public
    def get_tag(self, name: str) -> Any | None:
        """Get the tags of a feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg_tag_value = fg.get_tag("example_tag")
            ```

        Parameters:
            name: Name of the tag to get.

        Returns:
            Tag value or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_tag(self, name)

    @public
    def get_tags(self) -> dict[str, Any]:
        """Retrieves all tags attached to a feature group.

        Returns:
            The dictionary of tag names and values.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_tags(self)

    @public
    def get_tag_metadata(self, name: str) -> tag.Tag | None:
        """Get a tag with its metadata, including the time it was attached.

        Unlike [`FeatureGroupBase.get_tag`][hsfs.feature_group.FeatureGroupBase.get_tag], which returns only the tag's value, this returns the [`Tag`][hopsworks.tag.Tag] object, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Example:
            ```python
            fg_tag = fg.get_tag_metadata("example_tag")
            print(fg_tag.value, fg_tag.created_on)
            ```

        Parameters:
            name: Name of the tag to get.

        Returns:
            The tag object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_tag_metadata(self, name)

    @public
    def get_tags_metadata(self) -> dict[str, tag.Tag]:
        """Retrieves all tags attached to a feature group, with their metadata.

        Unlike [`FeatureGroupBase.get_tags`][hsfs.feature_group.FeatureGroupBase.get_tags], which returns only the tag values, this keeps the [`Tag`][hopsworks.tag.Tag] objects, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Returns:
            The dictionary of tag names to tag objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_tags_metadata(self)

    @public
    def get_keywords(self) -> list[str]:
        """Retrieve all keywords attached to a feature group.

        A keyword is a plain label without a value, used to categorize and search for artifacts.

        Returns:
            List of keywords.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_keywords(self)

    @public
    def get_keywords_metadata(self) -> dict[str, datetime | None]:
        """Retrieve all keywords attached to a feature group, with the time each was attached.

        Returns:
            Dictionary of keyword to attachment time.
            The time is `None` when it is unknown, for example for a keyword attached before Hopsworks recorded attachment times.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_keywords_metadata(self)

    @public
    def set_keywords(self, keywords: list[str]) -> list[str]:
        """Replace the whole keyword set of a feature group.

        Keywords not in `keywords` are removed.

        Parameters:
            keywords: The new keyword set.

        Returns:
            The updated list of keywords.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._set_keywords(self, keywords)

    @public
    def add_keywords(self, keywords: str | list[str]) -> list[str]:
        """Add keywords to a feature group, keeping the existing ones.

        This reads the current keywords and writes back their union with `keywords`, so a concurrent `add_keywords` or [`FeatureGroupBase.set_keywords`][hsfs.feature_group.FeatureGroupBase.set_keywords] call can lose additions.
        When the full keyword set is known, prefer [`FeatureGroupBase.set_keywords`][hsfs.feature_group.FeatureGroupBase.set_keywords].

        Parameters:
            keywords: A keyword or a list of keywords to add.

        Returns:
            The updated list of keywords.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if isinstance(keywords, str):
            keywords = [keywords]
        return self._feature_group_engine._add_keywords(self, keywords)

    @public
    def delete_keyword(self, keyword: str) -> list[str]:
        """Remove a single keyword from a feature group.

        Parameters:
            keyword: The keyword to remove.

        Returns:
            The updated list of keywords.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._delete_keyword(self, keyword)

    @public
    def get_parent_feature_groups(self) -> explicit_provenance.Links | None:
        """Get the parents of this feature group, based on explicit provenance.

        Parents are feature groups or external feature groups.
        These feature groups can be accessible, deleted or inaccessible.
        For deleted and inaccessible feature groups, only minimal information is returned.

        Returns:
            Object containing the section of provenance graph requested or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_parent_feature_groups(self)

    @public
    def get_storage_connector_provenance(self) -> explicit_provenance.Links | None:
        """Get the parents of this feature group, based on explicit provenance.

        Parents are storage connectors.
        These storage connector can be accessible, deleted or inaccessible.
        For deleted and inaccessible storage connector, only minimal information is returned.

        !!! warning "Deprecated"
            `get_storage_connector_provenance` method is deprecated. Use `get_data_source_provenance` instead.

        Returns:
            The storage connector used to generate this feature group or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_storage_connector_provenance(self)

    @public
    def get_data_source_provenance(self) -> explicit_provenance.Links | None:
        """Get the parents of this feature group, based on explicit provenance.

        Parents are storage connectors. These storage connector can be accessible,
        deleted or inaccessible.
        For deleted and inaccessible storage connector, only minimal information is
        returned.

        Returns:
            the data source used to generate this feature group or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request
        """
        return self._feature_group_engine._get_storage_connector_provenance(self)

    @public
    def get_storage_connector(self) -> sc.StorageConnector | None:
        """Get the storage connector using this feature group, based on explicit provenance.

        Only the accessible storage connector is returned.
        For more items use the base method, see [`get_storage_connector_provenance`][hsfs.feature_group.FeatureGroup.get_storage_connector_provenance].

        !!! warning "Deprecated"
            `get_storage_connector_provenance` method is deprecated. Use `get_data_source_provenance` instead.

        Returns:
            Storage connector or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        storage_connector_provenance = self.get_storage_connector_provenance()

        if storage_connector_provenance and (
            storage_connector_provenance.inaccessible
            or storage_connector_provenance.deleted
        ):
            _logger.info(
                "The parent storage connector is deleted or inaccessible. For more details access `get_storage_connector_provenance`"
            )

        if storage_connector_provenance and storage_connector_provenance.accessible:
            return storage_connector_provenance.accessible[0]
        return None

    @public
    def get_data_source(self) -> ds.DataSource | None:
        """Get the data source using this feature group, based on explicit provenance.

        Only the accessible data source is returned.
        For more items use the base method [`get_data_source_provenance`][hsfs.feature_group.FeatureGroup.get_data_source_provenance].

        Returns:
            Data source or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        data_source_provenance = self.get_data_source_provenance()

        if data_source_provenance and (
            data_source_provenance.inaccessible or data_source_provenance.deleted
        ):
            _logger.info(
                "The parent data source is deleted or inaccessible. For more details access `get_data_source_provenance`"
            )

        if data_source_provenance and data_source_provenance.accessible:
            return data_source_provenance.accessible[0]

        return None

    @public
    def get_generated_feature_views(self) -> explicit_provenance.Links | None:
        """Get the generated feature view using this feature group, based on explicit provenance.

        These feature views can be accessible or inaccessible.
        Explicit provenance does not track deleted generated feature view links, so deleted will always be empty.
        For inaccessible feature views, only a minimal information is returned.

        Returns:
            Object containing the section of provenance graph requested or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_generated_feature_views(self)

    @public
    def get_generated_feature_groups(self) -> explicit_provenance.Links | None:
        """Get the generated feature groups using this feature group, based on explicit provenance.

        These feature groups can be accessible or inaccessible.
        Explicit provenance does not track deleted generated feature group links, so deleted will always be empty.
        For inaccessible feature groups, only a minimal information is returned.

        Returns:
            Object containing the section of provenance graph requested or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_group_engine._get_generated_feature_groups(self)

    @public
    def share(
        self,
        target_project: str | int,
        features: list[str] | None = None,
    ) -> None:
        """Share this feature group with another project.

        Use ``features`` to share only a subset of columns: that is the only
        way to expose certain columns of a feature group while keeping others
        private. Primary keys and the event-time column are always included
        by the backend regardless of this list (they're required to read the
        data). When ``features`` is ``None`` the whole feature group is
        shared, identical to ``feature_store.share`` but scoped to one fg.

        Requires the **Data Owner** role in the source project.

        Example:
            ```python
            fg = fs.get_feature_group("transactions", version=1)

            # Share entire feature group
            fg.share("downstream_project")

            # Share only selected columns (PK + event_time always included)
            fg.share("downstream_project", features=["amount", "country"])
            ```

        Parameters:
            target_project: Project name (preferred) or numeric id.
            features: Optional whitelist of feature names. ``None`` shares
                the whole feature group.

        Raises:
            PermissionError: If the caller lacks Data Owner in the source
                project.
            hopsworks.client.exceptions.RestAPIError: If the target project
                or feature group doesn't exist, or the backend otherwise
                rejects the request.
        """
        from hsfs.core import share_api

        share_api.ShareApi()._share_feature_group(
            self._id, target_project, features=features
        )

    @public
    def shared_with(self) -> list[dict]:
        """List the projects this feature group has been shared with.

        Each entry has ``sharedWithProject`` (with ``name`` / ``id``),
        ``sharedBy``, ``sharedOn``, ``sharedEntirely`` (false when only
        specific columns were shared), and ``features`` (the column
        whitelist when not shared entirely; empty/null otherwise).

        Returns:
            A list of dicts as returned by the backend.

        Raises:
            PermissionError: If the caller's role is Feature store restricted.
        """
        from hsfs.core import share_api

        return share_api.ShareApi()._list_feature_group_shares(self._id)

    @public
    def unshare(self, target_project: str | int) -> None:
        """Revoke a previously-granted feature-group share.

        Requires the **Data Owner** role in the source project.

        Parameters:
            target_project: Project name or numeric id.

        Raises:
            PermissionError: If the caller lacks Data Owner in the source
                project.
            hopsworks.client.exceptions.RestAPIError: If the share doesn't
                exist or the backend otherwise rejects the request.
        """
        from hsfs.core import share_api

        share_api.ShareApi()._unshare_feature_group(self._id, target_project)

    @public
    def grant_restricted_access(
        self,
        user_email: str,
        features: list[str] | None = None,
    ) -> None:
        """Grant a `Feature store restricted` project member access to this feature group.

        Unlike ``share``, which exposes data to *another project*, this
        grants access to an individual member *within this project* who
        otherwise has no feature store access at all under the `Feature
        store restricted` role. The target user must already hold that
        role in the project.

        Requires the **Data Owner** role in the project.

        Example:
            ```python
            fg = fs.get_feature_group("transactions", version=1)

            # Grant access to the whole feature group
            fg.grant_restricted_access("restricted_user@example.com")

            # Grant access to selected columns only (PK + event_time always included)
            fg.grant_restricted_access("restricted_user@example.com", features=["amount", "country"])
            ```

        Parameters:
            user_email: Email of the project member to grant access to.
            features: Optional whitelist of feature names. `None` grants
                access to the whole feature group.

        Raises:
            PermissionError: If the caller lacks Data Owner in the project.
            hopsworks.client.exceptions.RestAPIError: If the target user
                doesn't exist, doesn't hold the `Feature store restricted`
                role, or already has restricted access to this feature group.
        """
        from hsfs.core import restricted_access_api

        restricted_access_api.RestrictedAccessApi(
            self._feature_store_id
        )._grant_restricted_access(self._id, user_email, features=features)

    @public
    def revoke_restricted_access(self, user_email: str) -> None:
        """Revoke a previously-granted restricted-access grant.

        Example:
            ```python
            fg = fs.get_feature_group("transactions", version=1)

            fg.revoke_restricted_access("restricted_user@example.com")
            ```

        Parameters:
            user_email: Email of the project member whose access is revoked.

        Raises:
            PermissionError: If the caller lacks Data Owner in the project.
            hopsworks.client.exceptions.RestAPIError: If the user doesn't
                exist or has no restricted-access grant on this feature group.
        """
        from hsfs.core import restricted_access_api

        restricted_access_api.RestrictedAccessApi(
            self._feature_store_id
        )._revoke_restricted_access(self._id, user_email)

    @public
    def get_restricted_access(self) -> list[dict]:
        """List the restricted members granted access to this feature group.

        Each entry has `grantedToUser`, `grantedBy`, `grantedOn`,
        `grantedEntirely` (`False` when only specific columns were
        granted), and `features` (the column whitelist when not granted
        entirely; empty/null otherwise).

        Example:
            ```python
            fg = fs.get_feature_group("transactions", version=1)

            for grant in fg.get_restricted_access():
                print(grant["grantedToUser"], grant["grantedEntirely"])
            ```

        Returns:
            A list of dicts as returned by the backend.

        Raises:
            PermissionError: If the caller's role is Feature store restricted.
        """
        from hsfs.core import restricted_access_api

        return restricted_access_api.RestrictedAccessApi(
            self._feature_store_id
        )._get_restricted_access(self._id)

    @public
    def get_feature(self, name: str) -> feature.Feature | None:
        """Retrieve a `Feature` object from the schema of the feature group.

        There are several ways to access features of a feature group:

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            # get Feature instanse
            fg.feature1
            fg["feature1"]
            fg.get_feature("feature1")
            ```

        Note:
            Attribute access to features works only for non-reserved names.
            For example, features named `id` or `name` will not be accessible via `fg.name`, instead this will return the name of the feature group itself.
            Fall back on using the `get_feature` method.

        Parameters:
            name: The name of the feature to retrieve

        Returns:
            The feature object or `None` if it does not exist.
        """
        try:
            return self.__getitem__(name)
        except KeyError:
            return None

    @public
    def update_statistics_config(
        self,
    ) -> FeatureGroup | ExternalFeatureGroup | SpineGroup | FeatureGroupBase:
        """Update the statistics configuration of the feature group.

        Change the `statistics_config` object and persist the changes by calling this method.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.update_statistics_config()
            ```

        Returns:
            The updated metadata object of the feature group.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If statistics are not supported for this feature group type.
        """
        self._check_statistics_support()  # raises an error if stats not supported
        self._feature_group_engine._update_statistics_config(self)
        return self

    @public
    def update_description(
        self, description: str
    ) -> FeatureGroupBase | FeatureGroup | ExternalFeatureGroup | SpineGroup:
        """Update the description of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.update_description(description="Much better description.")
            ```

        Inof: Safe update
            This method updates the feature group description safely.
            In case of failure your local metadata object will keep the old description.

        Parameters:
            description: New description string.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._update_description(self, description)
        return self

    @public
    def update_topic_name(
        self, topic_name: str
    ) -> FeatureGroupBase | ExternalFeatureGroup | SpineGroup | FeatureGroup:
        """Update the kafka topic name of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.update_topic_name(topic_name="topic_name")
            ```

        Warning: Pending data will not be migrated automatically
            Any data already inserted into the current topic will not be materialized to the new topic.
            Ensure all in-flight processing has completed before switching.

        Warning: Offline materialization will restart from the beginning
            After switching, offline materialization will start consuming from the earliest offset of the new topic, which may result in duplicate or reprocessed data.

        Info: Safe update
            This method updates the feature group kafka topic name safely.
            In case of failure your local metadata object will keep the old topic name.

        Parameters:
            topic_name:
                Name of the Kafka topic for streaming.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        warnings.warn(
            "Pending data will not be migrated automatically: "
            "Any data already inserted into the current topic will not be materialized to the new topic. "
            "Ensure all in-flight processing has completed before switching.",
            util.FeatureGroupWarning,
            stacklevel=1,
        )
        warnings.warn(
            "Offline materialization will restart from the beginning: "
            "After switching, offline materialization will start consuming from the earliest offset of the new topic, "
            "which may result in duplicate or reprocessed data.",
            util.FeatureGroupWarning,
            stacklevel=1,
        )
        self._feature_group_engine._update_topic_name(self, topic_name)
        return self

    @public
    def update_notification_topic_name(
        self, notification_topic_name: str
    ) -> FeatureGroupBase | ExternalFeatureGroup | SpineGroup | FeatureGroup:
        """Update the notification topic name of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.update_notification_topic_name(notification_topic_name="notification_topic_name")
            ```

        Info: Safe update
            This method updates the feature group notification topic name safely.
            In case of failure your local metadata object will keep the old notification topic name.

        Parameters:
            notification_topic_name:
                Name of the topic used for sending notifications when entries are inserted or updated on the online feature store.
                If set to None no notifications are sent.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._update_notification_topic_name(
            self, notification_topic_name
        )
        return self

    @public
    def update_deprecated(
        self, deprecate: bool = True
    ) -> FeatureGroupBase | FeatureGroup | ExternalFeatureGroup | SpineGroup:
        """Deprecate the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.update_deprecated(deprecate=True)
            ```

        Info: Safe update
            This method updates the feature group safely.
            In case of failure your local metadata object will be kept unchanged.

        Parameters:
            deprecate: Whether the feature group should be deprecated.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._update_deprecated(self, deprecate)
        return self

    @public
    def update_features(
        self, features: feature.Feature | list[feature.Feature]
    ) -> FeatureGroupBase | FeatureGroup | ExternalFeatureGroup | SpineGroup:
        """Update metadata of features in this feature group.

        Currently it's only supported to update the description of a feature.

        Danger: Unsafe update
            Note that if you use an existing `Feature` object of the schema in the feature group metadata object, this might leave your metadata object in a corrupted state if the update fails.

        Parameters:
            features: A feature object or list thereof to be updated.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        new_features = []
        if isinstance(features, feature.Feature):
            new_features.append(features)
        elif isinstance(features, list):
            for feat in features:
                if isinstance(feat, feature.Feature):
                    new_features.append(feat)
                else:
                    raise TypeError(
                        "The argument `features` has to be of type `Feature` or "
                        f"a list thereof, but an element is of type: `{type(features)}`"
                    )
        else:
            raise TypeError(
                "The argument `features` has to be of type `Feature` or a list "
                f"thereof, but is of type: `{type(features)}`"
            )
        self._feature_group_engine._update_features(self, new_features)
        return self

    @public
    def update_feature_description(
        self, feature_name: str, description: str
    ) -> FeatureGroupBase | FeatureGroup | ExternalFeatureGroup | SpineGroup:
        """Update the description of a single feature in this feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.update_feature_description(
                feature_name="min_temp",
                description="Much better feature description.",
            )
            ```

        Info: Safe update
            This method updates the feature description safely. In case of failure
            your local metadata object will keep the old description.

        Parameters:
            feature_name: Name of the feature to be updated.
            description: New description string.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        f_copy = copy.deepcopy(self[feature_name])
        f_copy.description = description
        self._feature_group_engine._update_features(self, [f_copy])
        return self

    @public
    def append_features(
        self, features: feature.Feature | list[feature.Feature]
    ) -> FeatureGroupBase | FeatureGroup | ExternalFeatureGroup | SpineGroup:
        """Append features to the schema of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # define features to be inserted in the feature group
            features = [
                Feature(name="id",type="int",online_type="int"),
                Feature(name="name",type="string",online_type="varchar(20)")
            ]

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.append_features(features)
            ```

        Info: Safe append
            This method appends the features to the feature group description safely.
            In case of failure your local metadata object will contain the correct schema.

        It is only possible to append features to a feature group.
        Removing features is considered a breaking change.
        Note that feature views built on top of this feature group will not read appended feature data.
        Create a new feature view based on an updated query via `fg.select` to include the new features.

        Parameters:
            features: A feature object or list thereof to append to the schema of the feature group.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        new_features = []
        if isinstance(features, feature.Feature):
            new_features.append(features)
        elif isinstance(features, list):
            for feat in features:
                if isinstance(feat, feature.Feature):
                    new_features.append(feat)
                else:
                    raise TypeError(
                        "The argument `features` has to be of type `Feature` or "
                        f"a list thereof, but an element is of type: `{type(features)}`"
                    )
        else:
            raise TypeError(
                "The argument `features` has to be of type `Feature` or a list "
                f"thereof, but is of type: `{type(features)}`"
            )
        self._feature_group_engine._append_features(self, new_features)
        return self

    @public
    def get_expectation_suite(
        self, ge_type: bool = HAS_GREAT_EXPECTATIONS
    ) -> (
        hsfs.expectation_suite.ExpectationSuite
        | great_expectations.core.ExpectationSuite
        | None
    ):
        """Return the expectation suite attached to the feature group if it exists.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            exp_suite = fg.get_expectation_suite()
            ```

        Parameters:
            ge_type:
                If `True` returns a native Great Expectation type, Hopsworks custom type otherwise.
                Conversion can be performed via the `to_ge_type()` method on hopsworks type.

        Returns:
            The expectation suite attached to the feature group or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        # Avoid throwing an error if Feature Group not initialised.
        if self._id:
            self._expectation_suite = self._expectation_suite_engine._get()

        if self._expectation_suite is not None and ge_type is True:
            return self._expectation_suite.to_ge_type()
        return self._expectation_suite

    @public
    def save_expectation_suite(
        self,
        expectation_suite: (
            hsfs.expectation_suite.ExpectationSuite
            | great_expectations.core.ExpectationSuite
        ),
        run_validation: bool = True,
        validation_ingestion_policy: Literal["always", "strict"] = "always",
        overwrite: bool = False,
    ) -> (
        hsfs.expectation_suite.ExpectationSuite
        | great_expectations.core.ExpectationSuite
    ):
        """Attach an expectation suite to a feature group and saves it for future use.

        If an expectation suite is already attached, it is replaced.
        Note that the provided expectation suite is modified inplace to include expectationId fields.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.save_expectation_suite(expectation_suite, run_validation=True)
            ```

        Parameters:
            expectation_suite: The expectation suite to attach to the Feature Group.
            run_validation: Set whether the expectation_suite will run on ingestion.
            validation_ingestion_policy:
                Set the policy for ingestion to the Feature Group.

                - "STRICT" only allows DataFrame passing validation to be inserted into Feature Group.
                - "ALWAYS" always insert the DataFrame to the Feature Group, irrespective of overall validation result.

            overwrite:
                If an Expectation Suite is already attached, overwrite it.
                The new suite will have its own validation history, but former reports are preserved.

        Returns:
            The saved expectation suite.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if HAS_GREAT_EXPECTATIONS and isinstance(
            expectation_suite, great_expectations.core.ExpectationSuite
        ):
            tmp_expectation_suite = (
                hsfs.expectation_suite.ExpectationSuite.from_ge_type(
                    ge_expectation_suite=expectation_suite,
                    run_validation=run_validation,
                    validation_ingestion_policy=validation_ingestion_policy,
                    feature_store_id=self._feature_store_id,
                    feature_group_id=self._id,
                )
            )
        elif isinstance(expectation_suite, hsfs.expectation_suite.ExpectationSuite):
            tmp_expectation_suite = expectation_suite.to_json_dict(decamelize=True)
            tmp_expectation_suite["feature_group_id"] = self._id
            tmp_expectation_suite["feature_store_id"] = self._feature_store_id
            tmp_expectation_suite = hsfs.expectation_suite.ExpectationSuite(
                **tmp_expectation_suite
            )
        else:
            raise TypeError(
                f"The provided expectation suite type `{type(expectation_suite)}` is not supported. Use Great Expectation `ExpectationSuite` or HSFS' own `ExpectationSuite` object."
            )

        # Converting checks the expectations' arguments, which the backend does not, so a broken suite fails before it is saved.
        if HAS_GREAT_EXPECTATIONS:
            tmp_expectation_suite.to_ge_type()

        if overwrite:
            self.delete_expectation_suite()

        if self._id:
            self._expectation_suite = self._expectation_suite_engine._save(
                tmp_expectation_suite
            )
        else:
            # Added to avoid throwing an error if Feature Group is not initialised with the backend
            self._expectation_suite = tmp_expectation_suite

    @public
    def delete_expectation_suite(self) -> None:
        """Delete the expectation suite attached to the Feature Group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.delete_expectation_suite()
            ```

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if self.get_expectation_suite(ge_type=False) is not None:
            self._expectation_suite_engine._delete(self._expectation_suite.id)
        self._expectation_suite = None

    @public
    def get_latest_validation_report(
        self, ge_type: bool = HAS_GREAT_EXPECTATIONS
    ) -> (
        ValidationReport
        | great_expectations.core.ExpectationSuiteValidationResult
        | None
    ):
        """Return the latest validation report attached to the Feature Group if it exists.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            latest_val_report = fg.get_latest_validation_report()
            ```

        Parameters:
            ge_type:
                If `True` returns a native Great Expectation type, Hopsworks custom type otherwise.
                Conversion can be performed via the `to_ge_type()` method on hopsworks type.

        Returns:
            The latest validation report attached to the Feature Group or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._validation_report_engine._get_last(ge_type=ge_type)

    @public
    def get_all_validation_reports(
        self, ge_type: bool = HAS_GREAT_EXPECTATIONS
    ) -> list[
        ValidationReport | great_expectations.core.ExpectationSuiteValidationResult
    ]:
        """Return the latest validation report attached to the feature group if it exists.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            val_reports = fg.get_all_validation_reports()
            ```

        Parameters:
            ge_type:
                If `True` returns a native Great Expectation type, Hopsworks custom type otherwise.
                Conversion can be performed via the `to_ge_type()` method on hopsworks type.

        Returns:
            All validation reports attached to the feature group.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If feature group is not registered with Hopsworks.
        """
        if self._id:
            return self._validation_report_engine._get_all(ge_type=ge_type)
        raise FeatureStoreException(
            "Only Feature Group registered with Hopsworks can fetch validation reports."
        )

    @public
    def save_validation_report(
        self,
        validation_report: (
            dict[str, Any]
            | ValidationReport
            | great_expectations.core.expectation_validation_result.ExpectationSuiteValidationResult
        ),
        ingestion_result: Literal[
            "UNKNOWN", "INGESTED", "REJECTED", "EXPERIMENT", "FG_DATA"
        ] = "UNKNOWN",
        ge_type: bool = HAS_GREAT_EXPECTATIONS,
    ) -> ValidationReport | great_expectations.core.ExpectationSuiteValidationResult:
        """Save validation report to hopsworks platform along previous reports of the same Feature Group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(..., expectation_suite=expectation_suite)

            validation_report = great_expectations.from_pandas(
                my_experimental_features_df,
                fg.get_expectation_suite()).validate()

            fg.save_validation_report(validation_report, ingestion_result="EXPERIMENT")
            ```

        Parameters:
            validation_report: The validation report to attach to the Feature Group.
            ingestion_result:
                Specify the fate of the associated data, defaults to `"UNKNOWN"`.
                Use `"INGESTED"` or `"REJECTED"` for validation of DataFrames to be inserted in the Feature Group.
                Use `"EXPERIMENT"` for testing and development and `"FG_DATA"` when validating data already in the Feature Group.
            ge_type:
                If `True` returns a native Great Expectation type, Hopsworks custom type otherwise.
                Conversion can be performed via the `to_ge_type()` method on hopsworks type.

        Returns:
            The saved validation report.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If feature group is not registered with Hopsworks.
        """
        if self._id:
            if HAS_GREAT_EXPECTATIONS and isinstance(
                validation_report,
                great_expectations.core.expectation_validation_result.ExpectationSuiteValidationResult,
            ):
                report = ValidationReport(
                    **validation_report.to_json_dict(),
                    ingestion_result=ingestion_result,
                )
            elif isinstance(validation_report, dict):
                report = ValidationReport(
                    **validation_report, ingestion_result=ingestion_result
                )
            elif isinstance(validation_report, ValidationReport):
                report = validation_report
                if ingestion_result != "UNKNOWN":
                    report.ingestion_result = ingestion_result

            return self._validation_report_engine._save(
                validation_report=report, ge_type=ge_type
            )
        raise FeatureStoreException(
            "Only Feature Group registered with Hopsworks can upload validation reports."
        )

    @public
    def get_validation_history(
        self,
        expectation_id: int,
        start_validation_time: str | int | datetime | date | None = None,
        end_validation_time: str | int | datetime | date | None = None,
        filter_by: list[
            Literal["INGESTED", "REJECTED", "FG_DATA", "EXPERIMENT", "UNKNOWN"]
        ] = None,
        ge_type: bool = HAS_GREAT_EXPECTATIONS,
    ) -> (
        list[ValidationResult]
        | list[great_expectations.core.ExpectationValidationResult]
    ):
        """Fetch validation history of an Expectation specified by its id.

        Example:
            ```python3
            validation_history = fg.get_validation_history(
                expectation_id=1,
                filter_by=["REJECTED", "UNKNOWN"],
                start_validation_time="2022-01-01 00:00:00",
                end_validation_time=datetime.datetime.now(),
                ge_type=False,
            )
            ```

        Parameters:
            expectation_id: ID of the Expectation for which to fetch the validation history.
            start_validation_time:
                Fetch only validation result posterior to the provided time, inclusive.
                Supported format include timestamps(int), datetime, date or string formatted to be datutils parsable.
                See examples above.
            end_validation_time:
                Fetch only validation result prior to the provided time, inclusive.
                Supported format include timestamps(int), datetime, date or string formatted to be datutils parsable.
                See examples above.
            filter_by: List of ingestion_result category to keep.
            ge_type:
                If `True` returns a native Great Expectation type, Hopsworks custom type otherwise.
                Conversion can be performed via the `to_ge_type()` method on hopsworks type.

        Returns:
            A list of validation result connected to the expectation_id

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if self._id:
            return self._validation_result_engine._get_validation_history(
                expectation_id=expectation_id,
                start_validation_time=start_validation_time,
                end_validation_time=end_validation_time,
                filter_by=filter_by or [],
                ge_type=ge_type,
            )
        raise FeatureStoreException(
            "Only Feature Group registered with Hopsworks can fetch validation history."
        )

    @public
    @_uses_great_expectations
    def validate(
        self,
        dataframe: pd.DataFrame | TypeVar("pyspark.sql.DataFrame") | None = None,
        expectation_suite: hsfs.expectation_suite.ExpectationSuite | None = None,
        save_report: bool = False,
        validation_options: dict[str, Any] | None = None,
        ingestion_result: Literal[
            "UNKNOWN", "INGESTED", "REJECTED", "EXPERIMENT", "FG_DATA"
        ] = "UNKNOWN",
        ge_type: bool = True,
    ) -> (
        great_expectations.core.ExpectationSuiteValidationResult
        | ValidationReport
        | None
    ):
        """Run validation based on the attached expectations.

        Runs the expectation suite attached to the feature group against the provided dataframe.
        Raise an error if the great_expectations package is not installed.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get feature group instance
            fg = fs.get_or_create_feature_group(...)

            ge_report = fg.validate(df, save_report=False)
            ```

        Parameters:
            dataframe: The dataframe to run the data validation expectations against.
            expectation_suite:
                Optionally provide an Expectation Suite to override the one that is possibly attached to the feature group.
                This is useful for testing new Expectation suites.
                When an extra suite is provided, the results will never be persisted.
            save_report:
                Whether to save the report to the backend.
                This is only possible if the Expectation suite is initialised and attached to the Feature Group.
            validation_options:
                Additional validation options as key-value pairs.

                - Key `"run_validation"` is a boolean value, set to `False` to skip validation temporarily on ingestion.
                - Key `"ge_validate_kwargs"` is a dictionary containing kwargs for the validate method of Great Expectations.

            ingestion_result:
                Specify the fate of the associated data.
                Use `"INGESTED"` or `"REJECTED"` for validation of DataFrames to be inserted in the Feature Group.
                Use `"EXPERIMENT"` for testing and development and `"FG_DATA"` when validating data already in the Feature Group.
            ge_type: Whether to return a Great Expectations object or Hopsworks own abstraction.

        Returns:
            A Validation Report produced by Great Expectations.
        """
        # Activity is logged only if the validation concerns the feature group and not a specific dataframe
        if dataframe is None:
            dataframe = self.read()
            if ingestion_result.upper() == "UNKNOWN":
                ingestion_result = "FG_DATA"

        return self._great_expectation_engine._validate(
            self,
            dataframe=engine._get_instance()._convert_to_default_dataframe(dataframe),
            expectation_suite=expectation_suite,
            save_report=save_report,
            validation_options=validation_options or {},
            ingestion_result=ingestion_result.upper(),
            ge_type=ge_type,
        )

    @classmethod
    def from_response_json(
        cls, feature_group_json: dict[str, Any]
    ) -> FeatureGroup | ExternalFeatureGroup | SpineGroup:
        if (
            feature_group_json["type"] == "onDemandFeaturegroupDTO"
            and not feature_group_json["spine"]
        ):
            feature_group_obj = ExternalFeatureGroup.from_response_json(
                feature_group_json
            )
        elif (
            feature_group_json["type"] == "onDemandFeaturegroupDTO"
            and feature_group_json["spine"]
        ):
            feature_group_obj = SpineGroup.from_response_json(feature_group_json)
        else:
            feature_group_obj = FeatureGroup.from_response_json(feature_group_json)
        return feature_group_obj

    @public
    def get_feature_monitoring_configs(
        self,
        name: str | None = None,
        feature_name: str | None = None,
        config_id: int | None = None,
    ) -> fmc.FeatureMonitoringConfig | list[fmc.FeatureMonitoringConfig] | None:
        """Fetch all feature monitoring configs attached to the feature group, or fetch by name or feature name only.

        If no arguments are provided the method will return all feature monitoring configs attached to the feature group, meaning all feature monitoring configs that are attach to a feature in the feature group.
        If you wish to fetch a single config, provide the its name.
        If you wish to fetch all configs attached to a particular feature, provide the feature name.

        Example:
            ```python3
            # fetch your feature group
            fg = fs.get_feature_group(name="my_feature_group", version=1)

            # fetch all feature monitoring configs attached to the feature group
            fm_configs = fg.get_feature_monitoring_configs()

            # fetch a single feature monitoring config by name
            fm_config = fg.get_feature_monitoring_configs(name="my_config")

            # fetch all feature monitoring configs attached to a particular feature
            fm_configs = fg.get_feature_monitoring_configs(feature_name="my_feature")

            # fetch a single feature monitoring config with a given id
            fm_config = fg.get_feature_monitoring_configs(config_id=1)
            ```

        Parameters:
            name: If provided fetch only the feature monitoring config with the given name.
            feature_name: If provided, fetch only configs attached to a particular feature.
            config_id: If provided, fetch only the feature monitoring config with the given id.

        Returns:
            A list of feature monitoring configs.
            If `name` is provided, returns either a single config or `None` if not found.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If feature group is not registered with Hopsworks.
            ValueError: If both name and feature_name are provided.
            TypeError: If name or feature_name are not string or None.
        """
        if not self._id:
            raise FeatureStoreException(
                "Only Feature Group registered with Hopsworks can fetch feature monitoring configurations."
            )

        return self._feature_monitoring_config_engine._get_feature_monitoring_configs(
            name=name,
            feature_name=feature_name,
            config_id=config_id,
        )

    @public
    def get_feature_monitoring_history(
        self,
        config_name: str | None = None,
        config_id: int | None = None,
        start_time: int | str | datetime | date | None = None,
        end_time: int | str | datetime | date | None = None,
        with_statistics: bool = True,
    ) -> list[fmr.FeatureMonitoringResult]:
        """Fetch feature monitoring history for a given feature monitoring config.

        Example:
            ```python3
            # fetch your feature group
            fg = fs.get_feature_group(name="my_feature_group", version=1)

            # fetch feature monitoring history for a given feature monitoring config
            fm_history = fg.get_feature_monitoring_history(
                config_name="my_config",
                start_time="2020-01-01",
            )

            # fetch feature monitoring history for a given feature monitoring config id
            fm_history = fg.get_feature_monitoring_history(
                config_id=1,
                start_time=datetime.now() - timedelta(weeks=2),
                end_time=datetime.now() - timedelta(weeks=1),
                with_statistics=False,
            )
            ```

        Parameters:
            config_name: The name of the feature monitoring config to fetch history for.
            config_id: The id of the feature monitoring config to fetch history for.
            start_time: The start date of the feature monitoring history to fetch.
            end_time: The end date of the feature monitoring history to fetch.
            with_statistics:
                Whether to include statistics in the feature monitoring history.
                If `False`, only metadata about the monitoring will be fetched.

        Returns:
            A list of feature monitoring results containing the monitoring metadata as well as the computed statistics for the detection and reference window if requested.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If feature group is not registered with Hopsworks.
            ValueError: If both config_name and config_id are provided.
            TypeError: If config_name or config_id are not respectively string, int or None.
        """
        if not self._id:
            raise FeatureStoreException(
                "Only Feature Group registered with Hopsworks can fetch feature monitoring history."
            )

        return self._feature_monitoring_result_engine._get_feature_monitoring_results(
            config_name=config_name,
            config_id=config_id,
            start_time=start_time,
            end_time=end_time,
            with_statistics=with_statistics,
        )

    @public
    def create_scheduled_statistics(
        self,
        name: str,
        feature_names: str | list[str] | None = None,
        description: str | None = None,
        start_date_time: int | str | datetime | date | pd.Timestamp | None = None,
        end_date_time: int | str | datetime | date | pd.Timestamp | None = None,
        cron_expression: str | None = "0 0 12 ? * * *",
        event_time: str | bool | None = None,
    ) -> fmc.FeatureMonitoringConfig:
        """Create a job to compute statistics on snapshot of feature data on a schedule.

        Experimental:
            Public API is subject to change, this feature is not suitable for production use-cases.

        Example:
            ```python3
            # fetch feature group
            fg = fs.get_feature_group(name="my_feature_group", version=1)

            # enable statistics monitoring
            my_config = fg.create_scheduled_statistics(
                name="my_config",
                start_date_time="2021-01-01 00:00:00",
                description="my description",
                cron_expression="0 0 12 ? * * *",
            ).with_detection_window(
                # Statistics computed on 10% of the last week of data
                time_offset="1w",
                row_percentage=0.1,
            ).save()
            ```

        Parameters:
            name:
                Name of the feature monitoring configuration.
                The name must be unique for all configurations attached to the feature group.
            feature_names:
                Name of the features to monitor.
                If not specified, statistics will be computed for all features.
            description: Description of the feature monitoring configuration.
            start_date_time: Start date and time from which to start computing statistics.
            end_date_time: End date and time at which to stop computing statistics.
            cron_expression:
                Cron expression to use to schedule the job.
                The cron expression must be in UTC and follow the Quartz specification.
                The default value means "every day at 12pm UTC".
            event_time:
                The feature the detection window is sliced by.
                When `None`, uses this feature group's own event-time feature if one is defined, otherwise commit time.
                Pass a feature name to slice by a different feature instead; it must exist on this feature group and have an offline type of TIMESTAMP, DATE or BIGINT.
                Pass `False` to force commit-time windows even when this feature group declares an event-time feature.

        Returns:
            Configuration with minimal information about the feature monitoring.
            Additional information are required before feature monitoring is enabled.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If feature group is not registered with Hopsworks, or if event_time names a feature that does not exist or has an unsupported type.
        """
        if not self._id:
            raise FeatureStoreException(
                "Only Feature Group registered with Hopsworks can enable scheduled statistics."
            )

        valid_features = {feat.name: feat.type for feat in self._features}
        valid_feature_names = list(valid_features.keys())

        if feature_names is None:
            # choose all features if none is selected
            feature_names = valid_feature_names
        elif not isinstance(feature_names, list):
            feature_names = [feature_names]

        resolved_event_time = (
            self._feature_monitoring_config_engine._resolve_event_time(
                event_time=event_time,
                default_event_time=self.event_time,
                valid_features=valid_features,
            )
        )

        return self._feature_monitoring_config_engine._build_default_scheduled_statistics_config(
            name=name,
            feature_names=feature_names,
            description=description,
            start_date_time=start_date_time,
            valid_feature_names=valid_feature_names,
            end_date_time=end_date_time,
            cron_expression=cron_expression,
            valid_features=valid_features,
            event_time=resolved_event_time,
        )

    @public
    def create_feature_monitoring(
        self,
        name: str,
        description: str | None = None,
        start_date_time: int | str | datetime | date | pd.Timestamp | None = None,
        end_date_time: int | str | datetime | date | pd.Timestamp | None = None,
        cron_expression: str | None = "0 0 12 ? * * *",
        event_time: str | bool | None = None,
    ) -> fmc.FeatureMonitoringConfig:
        """Enable feature monitoring to compare statistics on snapshots of feature data over time.

        Experimental:
            Public API is subject to change, this feature is not suitable for production use-cases.

        Example:
            ```python3
            # fetch feature group
            fg = fs.get_feature_group(name="my_feature_group", version=1)

            # enable feature monitoring
            my_config = fg.create_feature_monitoring(
                name="my_monitoring_config",
                description="my monitoring config description",
                cron_expression="0 0 12 ? * * *",
            ).with_detection_window(
                # Data inserted in the last day
                time_offset="1d",
                window_length="1d",
            ).with_reference_window(
                # Data inserted last week on the same day
                time_offset="1w1d",
                window_length="1d",
            ).compare_on(
                feature_name="my_feature",
                metric="mean",
                threshold=0.5,
            ).save()
            ```

        Parameters:
            name:
                Name of the feature monitoring configuration.
                The name must be unique for all configurations attached to the feature group.
            description: Description of the feature monitoring configuration.
            start_date_time: Start date and time from which to start computing statistics.
            end_date_time: End date and time at which to stop computing statistics.
            cron_expression:
                Cron expression to use to schedule the job.
                The cron expression must be in UTC and follow the Quartz specification.
                The default value means "every day at 12pm UTC".
            event_time:
                The feature the detection and reference windows are sliced by.
                When `None`, uses this feature group's own event-time feature if one is defined, otherwise commit time.
                Pass a feature name to slice by a different feature instead; it must exist on this feature group and have an offline type of TIMESTAMP, DATE or BIGINT.
                Pass `False` to force commit-time windows even when this feature group declares an event-time feature.

        Returns:
            Configuration with minimal information about the feature monitoring.
            Additional information are required before feature monitoring is enabled.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If feature group is not registered with Hopsworks, or if event_time names a feature that does not exist or has an unsupported type.
        """
        if not self._id:
            raise FeatureStoreException(
                "Only Feature Group registered with Hopsworks can enable feature monitoring."
            )

        valid_features = {feat.name: feat.type for feat in self._features}
        resolved_event_time = (
            self._feature_monitoring_config_engine._resolve_event_time(
                event_time=event_time,
                default_event_time=self.event_time,
                valid_features=valid_features,
            )
        )
        return self._feature_monitoring_config_engine._build_default_feature_monitoring_config(
            name=name,
            description=description,
            start_date_time=start_date_time,
            valid_feature_names=list(valid_features.keys()),
            end_date_time=end_date_time,
            cron_expression=cron_expression,
            valid_features=valid_features,
            event_time=resolved_event_time,
        )

    def __getattr__(self, name: str) -> Any:
        try:
            return self.__getitem__(name)
        except KeyError as err:
            raise AttributeError(
                f"'FeatureGroup' object has no attribute '{name}'. "
                "If you are trying to access a feature, fall back on "
                "using the `get_feature` method."
            ) from err

    def __getitem__(self, name: str) -> feature.Feature:
        if not isinstance(name, str):
            raise TypeError(
                f"Expected type `str`, got `{type(name)}`. "
                "Features and transformations are accessible by name."
            )
        feature = [f for f in self.__getattribute__("_features") if f.name == name]
        try:
            transformations = [
                tf.hopsworks_udf
                for tf in self.__getattribute__("_transformation_functions")
                if tf.hopsworks_udf.function_name == name
            ]
        except AttributeError:
            transformations = []
        if len(feature) == 1:
            return feature[0]
        if len(transformations) == 1:
            return transformations[0]
        raise KeyError(
            f"'FeatureGroup' object has no feature or transformation called '{name}'."
        )

    @public
    @property
    def statistics_config(self) -> StatisticsConfig:
        """Statistics configuration object defining the settings for statistics computation of the feature group.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If statistics are not supported for this feature group type.
        """
        self._check_statistics_support()  # raises an error if stats not supported
        return self._statistics_config

    @statistics_config.setter
    def statistics_config(
        self,
        statistics_config: StatisticsConfig | dict[str, Any] | bool | None,
    ) -> None:
        self._check_statistics_support()  # raises an error if stats not supported
        if isinstance(statistics_config, StatisticsConfig):
            self._statistics_config = statistics_config
        elif isinstance(statistics_config, dict):
            self._statistics_config = StatisticsConfig(**statistics_config)
        elif isinstance(statistics_config, bool):
            self._statistics_config = StatisticsConfig(statistics_config)
        elif statistics_config is None:
            self._statistics_config = StatisticsConfig()
        else:
            raise TypeError(
                f"The argument `statistics_config` has to be `None` of type `StatisticsConfig, `bool` or `dict`, but is of type: `{type(statistics_config)}`"
            )

    @public
    @property
    def online_config(self) -> OnlineConfig | None:
        """Online (RonDB) serving configuration of the feature group, or None.

        Exposes the online table settings, including the secondary indexes.
        Read [`OnlineConfig.secondary_indexes`][hsfs.online_config.OnlineConfig.secondary_indexes]
        to see which column groups are indexed in the online store; combine with
        [`FeatureGroup.partitioned_by`][hsfs.feature_group.FeatureGroup.partitioned_by]
        to tell apart online-indexed columns and event-time partition grains.
        """
        return self._online_config

    @public
    def get_latest_online_ingestion(self) -> online_ingestion.OnlineIngestion:
        """Retrieve the latest online ingestion operation for this feature group.

        This method fetches metadata about the most recent online ingestion job, including its status and progress, if available.

        Returns:
            The latest OnlineIngestion object for this feature group.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.

        Example:
            ```python
            fg = fs.get_feature_group("my_fg", 1)
            latest_ingestion = fg.get_latest_online_ingestion()
            ```
        """
        return online_ingestion_api.OnlineIngestionApi()._get_online_ingestion(
            self, query_params={"filter_by": "LATEST"}
        )

    @public
    def get_online_ingestion(self, id: int) -> online_ingestion.OnlineIngestion:
        """Retrieve a specific online ingestion operation by its ID for this feature group.

        This method fetches metadata about a particular online ingestion job, including its status and progress, if available.

        Parameters:
            id: The unique identifier of the online ingestion operation.

        Returns:
            The OnlineIngestion object with the specified ID.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.

        Example:
            ```python
            fg = fs.get_feature_group("my_fg", 1)
            ingestion = fg.get_online_ingestion(123)
            ```
        """
        return online_ingestion_api.OnlineIngestionApi()._get_online_ingestion(
            self, query_params={"filter_by": f"ID:{id}"}
        )

    @public
    @property
    def feature_store_id(self) -> int | None:
        """ID of the feature store to which the feature group belongs."""
        return self._feature_store_id

    @public
    @property
    def feature_store(self) -> feature_store_mod.FeatureStore:
        """Feature store to which the feature group belongs."""
        if self._feature_store is None:
            self._feature_store = feature_store_api.FeatureStoreApi()._get(
                self._feature_store_id
            )
        return self._feature_store

    @feature_store.setter
    def feature_store(self, feature_store: feature_store_mod.FeatureStore) -> None:
        self._feature_store = feature_store

    @public
    @property
    def id(self) -> int | None:
        """Feature group id."""
        return self._id

    @public
    @property
    def name(self) -> str | None:
        """Name of the feature group."""
        return self._name

    @public
    @property
    def version(self) -> int | None:
        """Version number of the feature group."""
        return self._version

    @version.setter
    def version(self, version: int) -> None:
        self._version = version

    @public
    @property
    def missing_mandatory_tags(self) -> list[dict[str, Any]]:
        """List of missing mandatory tags for the feature group."""
        return self._missing_mandatory_tags

    @public
    def get_fg_name(self) -> str:
        """Returns the full feature group name, that is, its base name combined with its version.

        Returns:
            The feature group name combined with its version, separated by an underscore.
        """
        return f"{self.name}_{self.version}"

    @public
    @property
    def statistics(self) -> Statistics | None:
        """Get the latest computed statistics for the whole feature group.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._check_statistics_support()  # raises an error if stats not supported
        return self._statistics_engine._get(self)

    @public
    @property
    def primary_key(self) -> list[str]:
        """List of features building the primary key."""
        return self._primary_key

    @primary_key.setter
    def primary_key(self, new_primary_key: list[str]) -> None:
        self._primary_key = [
            util._autofix_feature_name(pk, warn=True) for pk in new_primary_key
        ]

    @public
    def get_statistics(
        self,
        computation_time: str | float | datetime | date | None = None,
        feature_names: list[str] | None = None,
    ) -> Statistics | None:
        """Returns the statistics computed at a specific time for the current feature group.

        If `computation_time` is `None`, the most recent statistics are returned.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg_statistics = fg.get_statistics(computation_time=None)
            ```

        Parameters:
            computation_time:
                Date and time when statistics were computed.
                Strings should be formatted in one of the following formats: `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
            feature_names: List of feature names of which statistics are retrieved.

        Returns:
            Statistics object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If statistics are not supported for this feature group type.
        """
        self._check_statistics_support()  # raises an error if stats not supported
        return self._statistics_engine._get(
            self, computation_time=computation_time, feature_names=feature_names
        )

    @public
    def get_all_statistics(
        self,
        computation_time: str | float | datetime | date | None = None,
        feature_names: list[str] | None = None,
    ) -> list[Statistics] | None:
        """Returns all the statistics metadata computed before a specific time for the current feature group.

        If `computation_time` is `None`, all the statistics metadata are returned.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg_statistics = fg.get_statistics(computation_time=None)
            ```

        Parameters:
            computation_time:
                Date and time when statistics were computed.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
            feature_names: List of feature names of which statistics are retrieved.

        Returns:
            Statistics object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If statistics are not supported for this feature group type.
        """
        self._check_statistics_support()  # raises an error if stats not supported
        return self._statistics_engine._get_all(
            self, computation_time=computation_time, feature_names=feature_names
        )

    @public
    def compute_statistics(self) -> None:
        """Recompute the statistics for the feature group and save them to the feature store.

        Statistics are computed on the offline storage of the feature group, or on the external source for external feature groups.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            statistics_metadata = fg.compute_statistics()
            ```

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If statistics are not supported for this feature group type.
        """
        self._check_statistics_support()  # raises an error if stats not supported
        if self.statistics_config.enabled:
            # Don't read the dataframe here, to avoid triggering a read operation
            # for the Python engine. The Python engine is going to setup a Spark Job
            # to update the statistics.
            self._statistics_engine._compute_and_save_statistics(self)
        else:
            warnings.warn(
                (
                    f"The statistics are not enabled of feature group `{self._name}`, with version"
                    f" `{self._version}`. No statistics computed."
                ),
                util.StorageWarning,
                stacklevel=1,
            )

    @public
    def get_alerts(self) -> list[FeatureGroupAlert]:
        """Get all alerts for this feature group.

        Returns:
            The list of FeatureGroupAlerts.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.

        Example:
            ```python
            # Get all alerts
            alerts = fg.get_alerts()
            ```
        """
        return self._alert_api.get_feature_group_alerts(
            feature_store_id=self._feature_store_id,
            feature_group_id=self._id,
        )

    @public
    def get_alert(self, alert_id: int) -> FeatureGroupAlert:
        """Get an alert for this feature group by ID.

        Parameters:
            alert_id: The ID of the alert to get.

        Returns:
            The FeatureGroupAlert object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.

        Example:
            ```python
            # Get a specific alert
            alert = fg.get_alert(alert_id=1)
            ```
        """
        return self._alert_api.get_feature_group_alert(
            feature_store_id=self._feature_store_id,
            feature_group_id=self._id,
            alert_id=alert_id,
        )

    @public
    def create_alert(
        self,
        receiver: str,
        status: Literal[
            "feature_validation_success",
            "feature_validation_warning",
            "feature_validation_failure",
            "monitoring_shift_undetected",
            "monitoring_shift_detected",
            "monitoring_empty_detection_window",
            # deprecated since ~=3.8.1; kept for one release
            "feature_monitor_shift_undetected",
            "feature_monitor_shift_detected",
        ],
        severity: Literal["info", "warning", "critical"],
    ) -> FeatureGroupAlert:
        """Create an alert for this feature group.

        Parameters:
            receiver: The receiver of the alert.
            status: The status that will trigger the alert.
                A validation status fires when a validation report is saved as ingested or rejected, whatever the expectation suite's `validation_ingestion_policy`: `feature_validation_success` when the report passes, `feature_validation_failure` when it fails.
                A report saved with any other ingestion result fires no alert, such as one saved by [`FeatureGroup.save_validation_report`][hsfs.feature_group.FeatureGroup.save_validation_report] with its default `ingestion_result`.
                `feature_validation_warning` is accepted, but no validation outcome fires it.
                The names feature_monitor_shift_undetected and
                feature_monitor_shift_detected are deprecated since ~=3.8.1 and will
                be removed in a future release.
            severity: The severity of the alert.

        Returns:
            The created FeatureGroupAlert object.

        Raises:
            ValueError: If the status is not valid.
            ValueError: If the severity is not valid.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.

        Example:
            ```python
            fg.create_alert(
                receiver="email",
                status="feature_validation_failure",
                severity="critical",
            )
            ```
        """
        return self._alert_api.create_feature_group_alert(
            feature_store_id=self._feature_store_id,
            feature_group_id=self._id,
            receiver=receiver,
            status=status,
            severity=severity,
        )

    @public
    @property
    def embedding_index(self) -> EmbeddingIndex | None:
        # TODO: Add docstring
        if self._embedding_index:
            self._embedding_index.feature_group = self
        return self._embedding_index

    @embedding_index.setter
    def embedding_index(self, embedding_index: EmbeddingIndex | None) -> None:
        if embedding_index is not None and self._id is None:
            self.online_enabled = True
        self._embedding_index = embedding_index

    @public
    @property
    def event_time(self) -> str | None:
        """Event time feature in the feature group."""
        return self._event_time

    @event_time.setter
    def event_time(self, feature_name: str | None) -> None:
        if feature_name is None:
            self._event_time = None
            return
        if isinstance(feature_name, str):
            self._event_time = util._autofix_feature_name(feature_name, warn=True)
            return
        if (
            isinstance(feature_name, list)
            and len(feature_name) == 1
            and isinstance(feature_name[0], str)
        ):
            warnings.warn(
                "Providing event_time as a single-element list is deprecated"
                " and will be dropped in future versions. Provide the feature_name string instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            self._event_time = util._autofix_feature_name(feature_name[0], warn=True)
            return

        raise ValueError(
            "event_time must be a string corresponding to an existing feature name of the Feature Group."
        )

    @public
    @property
    def location(self) -> str | None:
        # TODO: Add docstring
        return self._location

    @public
    @property
    def expectation_suite(
        self,
    ) -> hsfs.expectation_suite.ExpectationSuite | None:
        """Expectation Suite configuration object defining the settings for data validation of the feature group."""
        return self._expectation_suite

    @expectation_suite.setter
    def expectation_suite(
        self,
        expectation_suite: (
            hsfs.expectation_suite.ExpectationSuite
            | great_expectations.core.ExpectationSuite
            | dict[str, Any]
            | None
        ),
    ) -> None:
        if isinstance(expectation_suite, hsfs.expectation_suite.ExpectationSuite):
            tmp_expectation_suite = expectation_suite.to_json_dict(decamelize=True)
            tmp_expectation_suite["feature_group_id"] = self._id
            tmp_expectation_suite["feature_store_id"] = self._feature_store_id
            self._expectation_suite = hsfs.expectation_suite.ExpectationSuite(
                **tmp_expectation_suite
            )
        elif HAS_GREAT_EXPECTATIONS and isinstance(
            expectation_suite,
            great_expectations.core.expectation_suite.ExpectationSuite,
        ):
            self._expectation_suite = hsfs.expectation_suite.ExpectationSuite(
                **expectation_suite.to_json_dict(),
                feature_store_id=self._feature_store_id,
                feature_group_id=self._id,
            )
        elif isinstance(expectation_suite, dict):
            tmp_expectation_suite = expectation_suite.copy()
            tmp_expectation_suite["feature_store_id"] = self._feature_store_id
            tmp_expectation_suite["feature_group_id"] = self._id
            self._expectation_suite = hsfs.expectation_suite.ExpectationSuite(
                **tmp_expectation_suite
            )
        elif expectation_suite is None:
            self._expectation_suite = None
        else:
            raise TypeError(
                f"The argument `expectation_suite` has to be `None` of type `ExpectationSuite` or `dict`, but is of type: `{type(expectation_suite)}`"
            )

    @public
    @property
    def online_enabled(self) -> bool:
        """Setting if the feature group is available in online storage."""
        return self._online_enabled

    @online_enabled.setter
    def online_enabled(self, online_enabled: bool) -> None:
        self._online_enabled = online_enabled

    @public
    @property
    def storage_connector(self) -> sc.StorageConnector:
        """Get the storage connector.

        !!! warning "Deprecated"
            `storage_connector` method is deprecated. Use
            `data_source` instead.
        """
        return self._data_source.storage_connector

    @storage_connector.setter
    def storage_connector(self, storage_connector: sc.StorageConnector) -> None:
        if self._data_source is None:
            self._data_source = ds.DataSource()
        self._data_source.storage_connector = storage_connector

    @public
    @property
    def data_source(self) -> ds.DataSource:
        # TODO: Add docstring
        return self._data_source

    @data_source.setter
    def data_source(self, data_source: ds.DataSource) -> None:
        self._data_source = data_source
        if self._data_source is not None and self._data_source.storage_connector:
            self._data_source._update_storage_connector(
                self._data_source.storage_connector
            )

    @public
    def prepare_spark_location(self) -> str:
        # TODO: Add docstring
        location = self.location
        if self.data_source is not None and self.data_source.storage_connector:
            location = self.data_source.storage_connector.prepare_spark(location)
        return location

    @public
    @property
    def topic_name(self) -> str | None:
        """The topic used for feature group data ingestion."""
        return self._topic_name

    @topic_name.setter
    def topic_name(self, topic_name: str | None) -> None:
        self._topic_name = topic_name

    @public
    @property
    def notification_topic_name(self) -> str | None:
        """The topic used for feature group notifications."""
        return self._notification_topic_name

    @notification_topic_name.setter
    def notification_topic_name(self, notification_topic_name: str | None) -> None:
        self._notification_topic_name = notification_topic_name

    @public
    @property
    def deprecated(self) -> bool:
        """Setting if the feature group is deprecated."""
        return self._deprecated

    @deprecated.setter
    def deprecated(self, deprecated: bool) -> None:
        self._deprecated = deprecated

    @public
    @property
    def subject(self) -> dict[str, Any]:
        """Subject of the feature group."""
        if self._subject is None:
            # cache the schema
            self._subject = self._feature_group_engine._get_subject(self)
        return self._subject

    @public
    @property
    def avro_schema(self) -> str:
        """Avro schema representation of the feature group."""
        return self.subject["schema"]

    @public
    def get_complex_features(self) -> list[str]:
        """Returns the names of all features with a complex data type in this feature group.

        Example:
            ```python
            complex_dtype_features = fg.get_complex_features()
            ```

        Returns:
            A list of feature names that have complex data types.
        """
        return [f.name for f in self.columns if f.is_complex()]

    def _get_encoded_avro_schema(self, schema: dict | None = None) -> str:
        """Replace complex fields in a freshly decoded Avro schema with nullable bytes."""
        complex_features = set(self.get_complex_features())
        if schema is None:
            schema = json.loads(self.avro_schema)

        for field in schema["fields"]:
            if field["name"] in complex_features:
                field["type"] = ["null", "bytes"]

        schema_s = json.dumps(schema)
        try:
            avro.schema.parse(schema_s)
        except avro.schema.SchemaParseException as e:
            raise FeatureStoreException(f"Failed to construct Avro Schema: {e}") from e
        return schema_s

    def _feature_types(self) -> dict[str, str] | None:
        """The offline type of each feature that is not computed on demand, or `None` before the features are known.

        The inputs of Arrow UDFs are cast to them, as they are online.
        """
        if not self._features:
            return None
        return {
            feature.name: feature.type
            for feature in self._features
            if not feature.on_demand
        }

    def _get_feature_avro_schema(self, feature_name: str) -> str | None:
        for field in json.loads(self.avro_schema)["fields"]:
            if field["name"] == feature_name:
                return json.dumps(field["type"])
        return None

    @public
    @property
    def features(self) -> list[feature.Feature]:
        """Feature Group schema (alias).

        Warning:
            hsfs.feature_group.FeatureGroupBase.features is deprecated.
            The function will be removed in a future release of hopsworks."
            Consider using [`FeatureGroupBase.columns`][hsfs.feature_group.FeatureGroupBase.columns] instead."
        """
        warnings.warn(
            deprecation.generate_deprecation_message(
                "hsfs.feature_group.FeatureGroupBase.features",
                "hsfs.feature_group.FeatureGroupBase.columns",
            ),
            deprecation.HopsworksDeprecationWarning,
            stacklevel=2,
        )

        return self.columns

    @public
    @property
    def columns(self) -> list[feature.Feature]:
        """Feature Group schema as a list of all feature definitions, including name, type, and metadata such as primary key or event time flags."""
        return self._features

    @public
    @property
    def schema(self) -> list[feature.Feature]:
        """Feature Group schema."""
        return self._features

    @public
    @property
    def column_names(self) -> list[str]:
        """Feature Group column names without type or metadata information, as plain strings.

        The order is the same as in the [`schema`][hsfs.feature_group.FeatureGroupBase.schema] and [`columns`][hsfs.feature_group.FeatureGroupBase.columns].
        """
        return [f.name for f in self._features]

    def _are_statistics_missing(self, statistics: Statistics) -> bool:
        if not self.statistics_config.enabled:
            return False
        if statistics is None:
            return True
        # The statistics configuration can have changed since these statistics were computed.
        # The row can also hold features another configuration profiled, which a job for this one would not profile again.
        columns = self.statistics_config.columns
        return any(
            fds._lacks_statistics(
                histograms=self.statistics_config.histograms,
                correlations=self.statistics_config.correlations,
                kll=self.statistics_config.kll,
                exact_uniqueness=self.statistics_config.exact_uniqueness,
            )
            for fds in statistics.feature_descriptive_statistics or []
            if not columns or fds.feature_name in columns
        )

    def _are_statistics_supported(self) -> bool:
        """Whether statistics are supported or not for the current Feature Group type."""
        return not isinstance(self, SpineGroup)

    def _check_statistics_support(self) -> None:
        """Check for statistics support on the current Feature Group type."""
        if not self._are_statistics_supported():
            raise FeatureStoreException(
                "Statistics not supported for this Feature Group type"
            )

    @features.setter
    def features(self, new_features: list[feature.Feature]) -> None:
        warnings.warn(
            deprecation.generate_deprecation_message(
                "hsfs.feature_group.FeatureGroupBase.features",
                "hsfs.feature_group.FeatureGroupBase.columns",
            ),
            deprecation.HopsworksDeprecationWarning,
            stacklevel=2,
        )

        self.columns = new_features

    @columns.setter
    def columns(self, new_columns: list[feature.Feature]) -> None:
        self._features = new_columns

    def _get_project_name(self) -> str:
        return util._strip_feature_store_suffix(self.feature_store_name)

    @public
    @property
    def ttl(self) -> int | None:
        """Get the time-to-live duration in seconds for features in this group.

        The TTL determines how long features should be retained before being automatically removed.
        The value is always returned in seconds, regardless of how it was originally specified.
        Returns `None` if no TTL is set.
        """
        return self._ttl

    @ttl.setter
    def ttl(self, new_ttl: float | timedelta | None) -> None:
        """Set the time-to-live duration for features in this group.

        The value is stored internally in seconds.

        Parameters:
            new_ttl:
                The new TTL value.
                Can be specified as:

                - An integer or float representing seconds
                - A timedelta object
                - `None` to remove TTL
        """
        if new_ttl is not None:
            if isinstance(new_ttl, timedelta):
                self._ttl = int(new_ttl.total_seconds())
            else:
                self._ttl = int(new_ttl)
        else:
            self._ttl = None

    @public
    @property
    def ttl_enabled(self) -> bool:
        """Get whether TTL (time-to-live) is enabled for this feature group.

        Returns `True` if TTL is enabled, `False` otherwise.
        """
        return self._ttl_enabled

    @ttl_enabled.setter
    def ttl_enabled(self, enabled: bool) -> None:
        """Set whether TTL (time-to-live) is enabled for this feature group.

        Parameters:
            enabled: Whether TTL should be enabled.
        """
        self._ttl_enabled = enabled

    @public
    def enable_ttl(
        self,
        ttl: float | timedelta | None = None,
    ) -> FeatureGroupBase | FeatureGroup | ExternalFeatureGroup | SpineGroup:
        """Enable or update the time-to-live (TTL) configuration of the feature group.

        If ttl is not set, the feature group will be enabled with the last TTL value being set.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            # Enable TTL with a TTL of 7 days
            fg.enable_ttl(timedelta(days=7))

            # Disable TTL
            fg.disable_ttl()

            # Enable TTL again with a TTL of 7 days
            fg.enable_ttl()
            ```

        Info: Safe update
            This method updates the TTL configuration safely.
            In case of failure your local metadata object will keep the old configuration.

        Parameters:
            ttl:
                Optional new TTL value.
                Can be specified as:

                - An integer or float representing seconds
                - A timedelta object
                - `None` to keep current value

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._update_ttl(self, ttl, True)
        return self

    @public
    def disable_ttl(self) -> FeatureGroup:
        """Disable the time-to-live (TTL) configuration of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            # Disable TTL
            fg.disable_ttl()
            ```

        Info: Safe update
            This method updates the TTL configuration safely.
            In case of failure your local metadata object will keep the old configuration.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._update_ttl(self, None, False)
        return self


@public
@typechecked
class FeatureGroup(FeatureGroupBase):
    # TODO: Add docstring
    CACHED_FEATURE_GROUP = "CACHED_FEATURE_GROUP"
    STREAM_FEATURE_GROUP = "STREAM_FEATURE_GROUP"
    ENTITY_TYPE = "featuregroups"

    def __init__(
        self,
        name: str,
        version: int | None,
        featurestore_id: int,
        description: str | None = "",
        partition_key: list[str] | None = None,
        primary_key: list[str] | None = None,
        foreign_key: list[str] | None = None,
        hudi_precombine_key: str | None = None,
        featurestore_name: str | None = None,
        embedding_index: EmbeddingIndex | None = None,
        created: str | None = None,
        creator: dict[str, Any] | None = None,
        id: int | None = None,
        features: list[feature.Feature | dict[str, Any]] | None = None,
        location: str | None = None,
        online_enabled: bool = False,
        time_travel_format: str | None = "DELTA",
        statistics_config: StatisticsConfig | dict[str, Any] | None = None,
        online_topic_name: str | None = None,
        topic_name: str | None = None,
        notification_topic_name: str | None = None,
        event_time: str | None = None,
        stream: bool = False,
        expectation_suite: (
            great_expectations.core.ExpectationSuite
            | hsfs.expectation_suite.ExpectationSuite
            | dict[str, Any]
            | None
        ) = None,
        parents: list[explicit_provenance.Links] | None = None,
        href: str | None = None,
        delta_streamer_job_conf: (
            dict[str, Any] | deltastreamer_jobconf.DeltaStreamerJobConf | None
        ) = None,
        deprecated: bool = False,
        transformation_functions: (
            list[TransformationFunction | HopsworksUdf] | None
        ) = None,
        online_config: OnlineConfig | dict[str, Any] | None = None,
        offline_backfill_every_hr: str | int | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        ttl: float | timedelta | None = None,
        ttl_enabled: bool | None = None,
        online_disk: bool | None = None,
        sink_enabled: bool | None = False,
        sink_job_conf: SinkJobConfiguration | dict[str, Any] | None = None,
        sink_job: job.Job | MultiTableIngestionJob | dict[str, Any] | None = None,
        missing_mandatory_tags: list[dict[str, Any]] | None = None,
        tags: list[tag.Tag] | None = None,
        partitioned_by: list[str] | None = None,
        online_partition_columns: bool = False,
        zorder_by: list[str] | None = None,
        clustered_by: list[str] | None = None,
        bucket_index: dict[str, Any] | None = None,
        sort_order: list[str] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(
            name,
            version,
            featurestore_id,
            location,
            event_time=event_time,
            online_enabled=online_enabled,
            embedding_index=embedding_index,
            id=id,
            expectation_suite=expectation_suite,
            online_topic_name=online_topic_name,
            topic_name=topic_name,
            notification_topic_name=notification_topic_name,
            deprecated=deprecated,
            online_config=online_config,
            data_source=data_source,
            ttl=ttl,
            ttl_enabled=ttl_enabled,
            online_disk=online_disk,
            sink_enabled=sink_enabled,
            missing_mandatory_tags=missing_mandatory_tags,
        )

        self._feature_store_name: str | None = featurestore_name
        self._description: str | None = description
        self._created = created
        self._creator = user.User.from_response_json(creator)
        self._sink_job = sink_job

        if sink_job_conf is not None and isinstance(sink_job_conf, dict):
            self._sink_job_conf = SinkJobConfiguration.from_response_json(sink_job_conf)
        else:
            self._sink_job_conf = sink_job_conf

        self._features = [
            feature.Feature.from_response_json(feat) if isinstance(feat, dict) else feat
            for feat in (features or [])
        ]

        self._time_travel_format = (
            time_travel_format.upper() if time_travel_format is not None else None
        )

        self._stream = stream
        self._parents = parents
        self._deltastreamer_jobconf = delta_streamer_job_conf
        self._tags: list[tag.Tag] | None = tags
        # Preserve [] so the validators below reject it explicitly rather
        # than silently treating it as unset.
        self._partitioned_by: list[str] | None = (
            None if partitioned_by is None else list(partitioned_by)
        )
        self._zorder_by: list[str] | None = (
            None if zorder_by is None else list(zorder_by)
        )
        self._clustered_by: list[str] | None = (
            None if clustered_by is None else list(clustered_by)
        )
        self._bucket_index: dict[str, Any] | None = (
            None if bucket_index is None else dict(bucket_index)
        )
        self._sort_order: list[str] | None = (
            None if sort_order is None else list(sort_order)
        )
        self._online_partition_columns: bool = bool(online_partition_columns)

        self._materialization_job: Job = None

        if self._id:
            # initialized by backend
            self.primary_key: list[str] = [
                feat.name for feat in self._features if feat.primary is True
            ]
            self.foreign_key: list[str] = [
                feat.name for feat in self._features if feat.foreign is True
            ]
            # The backend returns partition_key only for groups created with it;
            # for older groups and older backends the order is that of the
            # partition features, which their data was written in.
            # Grain columns synthesised by partitioned_by carry partition=True
            # on the backend FG schema, so they flow into partition_key like any
            # other partition column. The client materializes their values from
            # event_time before the offline write (see DeltaEngine), and the
            # offline_only flag keeps them out of the online write.
            self._partition_key: list[str] = (
                list(partition_key)
                if partition_key
                else [feat.name for feat in self._features if feat.partition is True]
            )
            if (
                time_travel_format is not None
                and time_travel_format.upper() == "HUDI"
                and self._features
            ):
                # hudi precombine key is always a single feature
                self._hudi_precombine_key: str | None = [
                    feat.name
                    for feat in self._features
                    if feat.hudi_precombine_key is True
                ][0]
            else:
                self._hudi_precombine_key: str | None = None

            self.statistics_config = statistics_config
            self._offline_backfill_every_hr = None

        else:
            self._resolve_sink_enabled()
            # Set time travel format and streaming based on engine type and sink configuration
            self._init_time_travel_and_stream(
                stream,
                time_travel_format,
            )

            # Validate against the resolved time travel format, before any
            # storage interaction. The existing-FG branch skips this: stored
            # specs are already validated, and unparseable pre-transform
            # specs are treated as opaque rather than failing the object.
            self._partitioned_by = _validate_partitioned_by(
                self._partitioned_by,
                partition_key,
                event_time,
                self._time_travel_format,
                primary_key,
            )
            self._zorder_by = _validate_zorder_by(
                self._zorder_by, self._time_travel_format
            )
            self._clustered_by = _validate_clustered_by(
                self._clustered_by, self._time_travel_format, partition_key
            )
            self._bucket_index = _validate_bucket_index(
                self._bucket_index, self._time_travel_format, primary_key
            )
            self._sort_order = _validate_sort_order(
                self._sort_order, self._time_travel_format, self._zorder_by
            )
            # Liquid clustering needs the Clustering and DomainMetadata Delta
            # writer features, which delta-rs does not implement, so a
            # clustered feature group is only writable by Spark. On the
            # python engine, stream=True routes writes through the Spark
            # materialization job and is therefore fine.
            if (
                self._clustered_by
                and engine._get_type() == "python"
                and not self._stream
            ):
                raise FeatureStoreException(
                    "clustered_by requires Spark writers: Delta liquid "
                    "clustering uses the Clustering and DomainMetadata "
                    "writer table features, which delta-rs does not "
                    "support. Create the feature group from a Spark "
                    "environment, or pass stream=True so writes go through "
                    "the Spark materialization job."
                )

            self.primary_key = primary_key
            self.foreign_key = foreign_key
            self.partition_key = partition_key
            self._hudi_precombine_key = (
                util._autofix_feature_name(hudi_precombine_key, warn=True)
                if hudi_precombine_key is not None
                and self._time_travel_format == "HUDI"
                else None
            )
            self.statistics_config = statistics_config
            self._offline_backfill_every_hr = offline_backfill_every_hr

        self._feature_group_engine: feature_group_engine.FeatureGroupEngine = (
            feature_group_engine.FeatureGroupEngine(featurestore_id)
        )
        self._vector_db_client: VectorDbClient | None = None
        self._href: str | None = href

        # cache for optimized writes
        self._kafka_producer: confluent_kafka.Producer | None = None
        self._feature_writers: dict[str, callable] | None = None
        self._writer: callable | None = None
        self._kafka_headers: dict[str, bytes] | None = None
        # On-Demand Transformation Functions
        self._transformation_functions: list[TransformationFunction] = []

        if transformation_functions:
            for transformation_function in transformation_functions:
                if not isinstance(transformation_function, TransformationFunction):
                    self._transformation_functions.append(
                        TransformationFunction(
                            featurestore_id,
                            hopsworks_udf=transformation_function,
                            version=1,
                            transformation_type=TransformationType.ON_DEMAND,
                        )
                    )
                else:
                    if (
                        not transformation_function.transformation_type
                        or transformation_function.transformation_type
                        == TransformationType.UNDEFINED
                    ):
                        transformation_function.transformation_type = (
                            TransformationType.ON_DEMAND
                        )
                    self._transformation_functions.append(transformation_function)

        self._transformation_function_execution_dag: (
            transformation_execution_dag.TransformationExecutionDAG | None
        ) = None
        if self._transformation_functions:
            self._transformation_functions = (
                FeatureGroup._sort_transformation_functions(
                    self._transformation_functions
                )
            )
            # Building the DAG rejects a cyclic on-demand configuration here.
            self._transformation_function_execution_dag = (
                transformation_execution_dag.TransformationExecutionDAG(
                    self.transformation_functions,
                    schema_feature_names={
                        feat.name for feat in self._features if not feat.on_demand
                    }
                    if self._features
                    else None,
                    feature_types=self._feature_types(),
                )
            )

    def _init_time_travel_and_stream(
        self,
        stream: bool,
        time_travel_format: str | None,
    ) -> None:
        """Initialize `self._time_travel_format` and `self._stream` for new objects.

        Extracted into testable helpers to simplify unit testing.
        """
        self._time_travel_format = FeatureGroup._resolve_time_travel_format(
            time_travel_format=time_travel_format,
        )

        if engine._get_type() == "python" and not self._sink_enabled:
            self._stream = FeatureGroup._resolve_stream_python(
                stream=stream,
                time_travel_format=self._time_travel_format,
                hopsfs_external=self._is_hopsfs_external(),
            )

    def _is_hopsfs_storage(self) -> bool:
        """Return True if the offline storage location is HopsFS.

        Sink-enabled feature groups can keep the source storage connector
        (for example Redshift) attached while their offline data still lives
        on the default HopsFS warehouse path.
        In that case the location is the reliable signal for how delta-rs
        should talk to storage.
        """
        location = getattr(self, "location", None)
        if isinstance(location, str):
            scheme = urlparse(location).scheme
            if scheme in {"hopsfs", "hdfs"}:
                return True

        return self.storage_connector is None or (
            self.storage_connector is not None
            and self.storage_connector.type == sc.StorageConnector.HOPSFS
        )

    def _resolve_sink_enabled(self, validate_requested_sink: bool = False):
        """Resolve sink enabled based on storage connector type.

        If `validate_requested_sink` is True and sink was explicitly requested,
        require that data source carries a storage connector and that connector
        type supports sink.
        """
        requested_sink = self._sink_enabled
        supported_sql_connector = (
            self.storage_connector is not None
            and self.storage_connector.type == sc.StorageConnector.SQL
            and getattr(self.storage_connector, "database_type", None)
            in [
                sc.SqlConnector.MYSQL,
                sc.SqlConnector.POSTGRESQL,
                sc.SqlConnector.ORACLE,
                sc.SqlConnector.CLICKHOUSE,
                sc.SqlConnector.TERADATA,
                sc.SqlConnector.SQLSERVER,
            ]
        )
        supported_sink_connector = (
            self.storage_connector is not None
            and self.storage_connector.type
            in [
                sc.StorageConnector.CRM,
                sc.StorageConnector.GOOGLE_SHEETS,
                sc.StorageConnector.REST,
                sc.StorageConnector.SNOWFLAKE,
                sc.StorageConnector.REDSHIFT,
                sc.StorageConnector.BIGQUERY,
                sc.StorageConnector.MONGODB,
                sc.StorageConnector.HOPSWORKS,
                sc.StorageConnector.SAP_HANA,
            ]
        ) or supported_sql_connector

        if (
            validate_requested_sink
            and requested_sink
            and (
                self._data_source is None or self._data_source.storage_connector is None
            )
        ):
            raise FeatureStoreException(
                "Sink cannot be enabled for the feature group when the data source has no storage connector."
            )

        if validate_requested_sink and requested_sink and not supported_sink_connector:
            connector_type = (
                self.storage_connector.type
                if self.storage_connector is not None
                else "UNKNOWN"
            )
            raise FeatureStoreException(
                f"Sink cannot be enabled for storage connector type '{connector_type}'. "
                "Supported connector types: CRM, GOOGLE_SHEETS, REST, SNOWFLAKE, REDSHIFT, "
                "BIGQUERY, MONGODB, HOPSWORKS, SAP_HANA, and SQL connectors with database_type "
                "MYSQL, POSTGRESQL, ORACLE, CLICKHOUSE, TERADATA, or SQLSERVER."
            )

        # CRM/Google Sheets/REST connectors always have sink enabled.
        if self.storage_connector is not None and self.storage_connector.type in [
            sc.StorageConnector.CRM,
            sc.StorageConnector.GOOGLE_SHEETS,
            sc.StorageConnector.REST,
        ]:
            self._sink_enabled = True
        else:
            self._sink_enabled = requested_sink and supported_sink_connector

    def _is_hopsfs_external(self) -> bool:
        """Whether the offline storage is HopsFS accessed from an external client."""
        try:
            is_external = client._get_instance()._is_external()
        except Exception:  # noqa: BLE001 - no client configured yet means not external
            return False
        return is_external and self._is_hopsfs_storage()

    @staticmethod
    def _resolve_stream_python(
        stream: bool,
        time_travel_format: str,
        hopsfs_external: bool = False,
    ) -> bool | None:
        # If stream is explicitly set to True, use it.
        # Otherwise, formats with direct offline writes from the Python engine
        # (DELTA via delta-rs, ICEBERG via pyiceberg) disable stream by
        # default; everything else writes through the materialization job.
        direct_write_formats = ["DELTA", "ICEBERG"]
        if hopsfs_external:
            # PyIceberg reaches HopsFS through libhdfs, which external Python
            # clients do not have; route through the materialization job.
            direct_write_formats.remove("ICEBERG")
        return stream or time_travel_format not in direct_write_formats

    @staticmethod
    def _resolve_time_travel_format(
        time_travel_format: str | None,
    ) -> str:
        """Resolve only the time travel format string."""
        if time_travel_format is None:
            return "NONE"
        fmt = time_travel_format.upper()
        if fmt == "DELTA" and not FeatureGroup._has_deltalake():
            raise FeatureStoreException(
                "Cannot use time_travel_format='DELTA': delta library is not installed."
            )
        if fmt == "ICEBERG" and not FeatureGroup._has_pyiceberg():
            raise FeatureStoreException(
                "Cannot use time_travel_format='ICEBERG': pyiceberg library is not installed."
            )
        return fmt

    @staticmethod
    def _has_deltalake():
        if engine._get_type() == "python":
            return HAS_DELTALAKE_PYTHON
        return HAS_DELTALAKE_SPARK

    @staticmethod
    def _has_pyiceberg():
        # The Spark engine talks to Iceberg through the JVM and does not need
        # the pyiceberg package.
        if engine._get_type() == "python":
            return HAS_PYICEBERG
        return True

    @staticmethod
    def _sort_transformation_functions(
        transformation_functions: list[TransformationFunction],
    ) -> list[TransformationFunction]:
        """Function that sorts transformation functions in the order of the output column names.

        The list of transformation functions are sorted based on the output columns names to maintain consistent ordering.

        Parameters:
            transformation_functions: List of transformation functions to be sorted.

        Returns:
            The sorted list of transformation functions.
        """
        return sorted(transformation_functions, key=lambda x: x.output_column_names[0])

    @public
    def read(
        self,
        wallclock_time: str | int | datetime | date | None = None,
        online: bool = False,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
        read_options: dict | None = None,
        start_time: str | int | datetime | date | None = None,
        end_time: str | int | datetime | date | None = None,
        limit: int | None = None,
        *,
        all_rows: bool | None = None,
    ) -> (
        pd.DataFrame
        | np.ndarray
        | list[list[Any]]
        | TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pl.DataFrame
    ):
        """Read the feature group into a dataframe.

        Reads the feature group by default from the offline storage as Spark DataFrame on Hopsworks and Databricks, and as Pandas dataframe on AWS Sagemaker and pure Python environments.

        Set `online` to `True` to read from the online storage, or change `dataframe_type` to read as a different format.

        Example: Reading feature group as of latest state
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)
            fg.read()
            ```

        Example: Reading feature group as of specific point in time:
            ```python
            fg = fs.get_or_create_feature_group(...)
            fg.read("2020-10-20 07:34:11")
            ```

        Example: Reading the first rows of a large feature group
            ```python
            fg = fs.get_or_create_feature_group(...)
            fg.read(limit=50)
            ```

        Example: Reading feature group with time-based filtering on event_time:
            ```python
            fg = fs.get_or_create_feature_group(...)
            # Using strings
            fg.read(start_time="2024-01-01", end_time="2024-01-31")
            # Using datetime objects
            from datetime import datetime
            fg.read(start_time=datetime(2024, 1, 1), end_time=datetime(2024, 1, 31))
            # Reading data from yesterday to now
            from datetime import datetime, timedelta
            fg.read(start_time=datetime.now() - timedelta(days=1), end_time=datetime.now())
            ```

        Example: Incremental feature pipeline — let the scheduler supply the window.
            When the Hopsworks scheduler fires a job, it injects `HOPS_START_TIME`
            and `HOPS_END_TIME` env vars describing the data interval the run
            should process. If `start_time` / `end_time` are not passed to `read`,
            these env vars are used as defaults, so the same feature-pipeline
            code works whether launched by the scheduler, by a backfill
            (`Job.run(start_time=..., end_time=...)`), or manually:

            ```python
            # No explicit time args — falls back to HOPS_START_TIME / HOPS_END_TIME
            # (scheduler-supplied) if set, otherwise reads the whole feature group.
            fg.read()
            ```

        Example: Read the whole feature group in a scheduled or backfill job
            A job that needs every row, such as a lookup table or the full entity population, ignores the scheduler's window with `all_rows=True`:

            ```python
            # Reads every row, even when HOPS_START_TIME or HOPS_END_TIME is set.
            fg.read(all_rows=True)
            ```

        Parameters:
            wallclock_time:
                If specified, retrieves feature group as of specific point in time.
                If not specified, returns as of most recent time.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
                Mutually exclusive with `start_time` / `end_time` (time-travel vs
                event-time filter are different operations). An explicit `wallclock_time`
                takes precedence over the scheduler-injected `HOPS_START_TIME` /
                `HOPS_END_TIME` env vars: when it is set, those defaults are ignored.
            online: If `True`, read from online feature store.
            dataframe_type:
                The type of the returned dataframe.
                By default, maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.
            read_options:
                Additional options as key/value pairs to pass to the execution engine.

                For spark engine: Dictionary of read options for Spark.

                For python engine:
                - key `"arrow_flight_config"` to pass a dictionary of arrow flight configurations.
                  For example: `{"arrow_flight_config": {"timeout": 900}}`.
                - key `"pandas_types"` and value `True` to retrieve columns as [Pandas nullable types](https://pandas.pydata.org/docs/user_guide/integer_na.html) rather than numpy/object(string) types (experimental).
            start_time:
                Inclusive lower bound on the `event_time` column (`event_time >= start_time`).
                If not provided and `wallclock_time` is also not set, defaults to the
                `HOPS_START_TIME` environment variable when set (scheduler-supplied
                data-interval start). When `wallclock_time` is set the env-var fallback is
                skipped — wallclock_time takes precedence. An explicit `start_time` always
                wins over both. If neither `start_time` nor `HOPS_START_TIME` is set, no
                lower bound is applied (the whole feature group is read).
                The env-var fallback is also skipped when `all_rows` is `True`.
                Can be a `datetime`, `date`, Unix timestamp (int), pandas `Timestamp`, or a string formatted as
                `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, `%Y-%m-%d %H:%M:%S.%f`,
                or ISO-8601 UTC `%Y-%m-%dT%H:%M:%S.%fZ` (e.g. `2026-01-01T00:00:00.000000Z`).
                Scheduler-injected `HOPS_START_TIME` / `HOPS_END_TIME` use the ISO-8601 form.
            end_time:
                Exclusive upper bound on the `event_time` column (`event_time < end_time`). Combined
                with the inclusive `start_time`, back-to-back scheduled windows partition the
                timeline — events at the boundary are read exactly once and never dropped.
                If not provided and `wallclock_time` is also not set, defaults to the
                `HOPS_END_TIME` environment variable when set (scheduler-supplied
                data-interval end). When `wallclock_time` is set the env-var fallback is
                skipped — wallclock_time takes precedence. An explicit `end_time` always
                wins over both. If neither `end_time` nor `HOPS_END_TIME` is set, no upper
                bound is applied (the whole feature group is read).
                The env-var fallback is also skipped when `all_rows` is `True`.
                Can be a `datetime`, `date`, Unix timestamp (int), pandas `Timestamp`, or a string formatted as
                `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, `%Y-%m-%d %H:%M:%S.%f`,
                or ISO-8601 UTC `%Y-%m-%dT%H:%M:%S.%fZ` (e.g. `2026-01-01T00:00:00.000000Z`).
                Scheduler-injected `HOPS_START_TIME` / `HOPS_END_TIME` use the ISO-8601 form.

            limit:
                The most rows to read; `None` reads them all.
                The Hopsworks Query Service stops after this many rows, so reading the first rows of a large feature group stays fast.
            all_rows:
                Whether to skip the scheduler's event-time window.
                `True` ignores both `HOPS_START_TIME` and `HOPS_END_TIME`, whether one or both are set; it cannot be combined with `start_time` or `end_time`.
                `False` fills each bound not passed as `start_time` or `end_time` from its environment variable.
                Left unset, it acts as `True` when neither environment variable is set and as `False` when either is, and an explicit `start_time` or `end_time` still applies.
                `wallclock_time` and `limit` still apply when `all_rows` is `True`.
                An online read of a feature group with an embedding index is a single vector database search, so without `limit` it returns at most the index's maximum result size.

        Returns:
            A dataframe in the requested format containing the feature group data.
            Possible types are Spark DataFrame, Pandas DataFrame, Polars DataFrame, NumPy ndarray, or Python list.

        Raises:
            hopsworks.client.exceptions.RestAPIError: No data is available for feature group with this commit date, if time travel enabled.
            hopsworks.client.exceptions.FeatureStoreException: If start_time or end_time is specified but no event_time column is defined for the feature group.
            hopsworks.client.exceptions.FeatureStoreException: If wallclock_time is used together with start_time or end_time.
            hopsworks.client.exceptions.FeatureStoreException: If all_rows is True and start_time or end_time is specified.
        """
        if all_rows and (start_time is not None or end_time is not None):
            raise FeatureStoreException(
                "Cannot use all_rows=True together with start_time/end_time. "
                "all_rows=True reads the feature group without an event_time window, "
                "while start_time/end_time set one."
            )
        # Scheduler env-var defaults apply only on the start_time/end_time path. If the caller
        # asked for time-travel via wallclock_time, leaving scheduler injection in place would
        # populate start/end behind their back and then raise the mutually-exclusive guard
        # below — even though they never set those args themselves. Likewise, if the FG has
        # no event_time column there is nothing to filter on, so the env vars must stay a
        # no-op rather than be promoted into args that then trip the no-event_time guard.
        if not all_rows and wallclock_time is None and self.event_time is not None:
            start_time, end_time = util._apply_scheduler_time_defaults(
                start_time, end_time
            )

        if wallclock_time and self._time_travel_format is None:
            raise FeatureStoreException(
                "Time travel format is not set for the feature group, cannot read as of specific point in time."
            )
        if wallclock_time and engine._get_type() == "python":
            raise FeatureStoreException(
                "Python environments does not support incremental queries. "
                "Read feature group without timestamp to retrieve latest snapshot or switch to "
                "environment with Spark Engine."
            )

        if start_time is not None or end_time is not None:
            if self.event_time is None:
                raise FeatureStoreException(
                    "Cannot filter by start_time/end_time: no event_time column is defined "
                    "for this feature group. Set event_time when creating the feature group "
                    "to enable time-based filtering."
                )
            # Reaching this branch with wallclock_time set means the caller passed BOTH
            # explicit start/end and wallclock_time (env-var defaults are skipped above
            # when wallclock_time is not None). That combination is still user error.
            if wallclock_time is not None:
                raise FeatureStoreException(
                    "Cannot use wallclock_time together with start_time/end_time. "
                    "wallclock_time is for time travel (reading historical snapshots), while "
                    "start_time/end_time filter on the event_time column values."
                )

        engine._get_instance()._set_job_group(
            "Fetching Feature group",
            f"Getting feature group: {self._name} from the featurestore {self._feature_store_name}",
        )

        query = self.select_all()

        if wallclock_time:
            query = query.as_of(wallclock_time)

        if start_time is not None or end_time is not None:
            event_time_feature = self.get_feature(self.event_time)
            time_filter = util._build_time_filter(
                event_time_feature, start_time, end_time
            )
            query = query.filter(time_filter)

        if limit is not None:
            query = query.limit(limit)
        return query.read(online, dataframe_type, read_options or {})

    @public
    def read_changes(
        self,
        start_wallclock_time: str | int | datetime | date,
        end_wallclock_time: str | int | datetime | date,
        read_options: dict | None = None,
    ) -> (
        pd.DataFrame
        | np.ndarray
        | list[list[Any]]
        | TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pl.DataFrame
    ):
        """Reads updates of this feature that occurred between specified points in time.

        Warning: Deprecated
            `read_changes` method is deprecated.
            Use `as_of(end_wallclock_time, exclude_until=start_wallclock_time).read(read_options=read_options)` instead.

        Warning: Pyspark/Spark Only
            Apache HUDI exclusively supports Time Travel and Incremental Query via Spark Context.

        Warning:
            This function only works for feature groups with time_travel_format='HUDI'.

        Parameters:
            start_wallclock_time:
                Start time of the time travel query.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
            end_wallclock_time:
                End time of the time travel query.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
            read_options:
                Additional options as key/value pairs to pass to the execution engine.
                For spark engine, it is a dictionary of read options for Spark.

        Returns:
            The spark dataframe containing the incremental changes of feature data.

        Raises:
            hopsworks.client.exceptions.RestAPIError: No data is available for feature group with this commit date.
            hopsworks.client.exceptions.FeatureStoreException: If the feature group does not have `HUDI` time travel format.
        """
        return (
            self.select_all()
            .pull_changes(start_wallclock_time, end_wallclock_time)
            .read(False, "default", read_options or {})
        )

    @public
    def find_neighbors(
        self,
        embedding: list[int | float],
        col: str | None = None,
        k: int | None = 10,
        filter: Filter | Logic | None = None,
        options: dict | None = None,
        *,
        ef_search: int | None = None,
        max_distance: float | None = None,
        min_score: float | None = None,
        rescore: bool | None = None,
        oversample_factor: float | None = None,
        exact: bool = False,
    ) -> list[tuple[float, list[Any]]]:
        """Finds the nearest neighbors for a given embedding in the vector database.

        If `filter` is specified, or if embedding feature is stored in default project index, the number of results returned may be less than k.
        Try using a large value of k and extract the top k items from the results if needed.

        Parameters:
            embedding:
                The target embedding for which neighbors are to be found.
                For a `byte` embedding feature, integers from -128 to 127; for a `binary` one, its bits packed 8 to each such integer.
            col:
                The column name used to compute similarity score.
                Required only if there are multiple embeddings.
            k: The number of nearest neighbors to retrieve.
            filter: A filter expression to restrict the search space.
                Build it from features read by name, as in `fg["subject"] == "physics"`.
                `fg.subject` is the feature group's own attribute when a feature shares its name, and comparing that gives a `bool`, which is refused.
            options:
                The options used for the request to the vector database.
                The keys are attribute values of the `hsfs.core.opensearch.OpensearchRequestOption` class.
            ef_search:
                How many candidates the approximate search keeps while walking the HNSW graph; higher finds more of the true nearest neighbors and is slower.
                It replaces, for this search, the `ef_search` the embedding feature was created with, or OpenSearch's default of 100.
            max_distance:
                Return the neighbors within this distance instead of the `k` nearest, still at most `k` of them.
                With `exact=True` they are every row within it; the approximate search can miss rows its graph walk does not reach, and OpenSearch runs it only on vectors compressed at most `2x` (not `on_disk`).
                The distance is OpenSearch's: the squared L2 distance for `L2`, one minus the cosine similarity for `COSINE`, the negated dot product for `DOT_PRODUCT`, and the number of differing bits for `HAMMING`.
                For `L2` and `HAMMING` it is the score this method returns.
                OpenSearch takes no bound on a binary embedding feature unless `exact` is set.
            min_score:
                Return the neighbors whose OpenSearch k-NN score is at least this value instead of the `k` nearest, still at most `k` of them, with the same limits as `max_distance`.
                Pass either `max_distance` or `min_score`.
            rescore:
                Whether to rescore the candidates of a compressed embedding feature with its full-precision vectors.
                OpenSearch rescores `on_disk` features by default; `False` skips it for speed.
                It applies to the `k` nearest and cannot be combined with `max_distance` or `min_score`.
            oversample_factor:
                Rescore this many times `k` candidates of a compressed embedding feature, to find more of the true nearest neighbors.
                It cannot be combined with `max_distance` or `min_score`.
            exact:
                Score every row that passes `filter` instead of searching the HNSW graph.
                It returns the true nearest neighbors, which makes it the reference for the recall of the approximate search, and it is faster when `filter` leaves few rows.
                It cannot be combined with `ef_search`, `rescore` or `oversample_factor`.
                It needs every shard of the index, and raises when one is unavailable rather than answering from the rest.

        Returns:
            A list of tuples representing the nearest neighbors.
            Each tuple contains: `(The similarity score, A list of feature values)`
            The score is `1 / OpenSearch score - 1`, so smaller is nearer, and is the squared distance for `L2`.
            A neighbor with an OpenSearch score of 0, such as a vector opposite to the query under `COSINE`, gets `math.inf`.

        Example:
            ```
            embedding_index = EmbeddingIndex()
            embedding_index.add_embedding(name="user_vector", dimension=3)
            fg = fs.create_feature_group(
                        name='air_quality',
                        embedding_index = embedding_index,
                        version=1,
                        primary_key=['id1'],
                        online_enabled=True,
                    )
            fg.insert(data)
            fg.find_neighbors(
                [0.1, 0.2, 0.3],
                k=5,
            )

            # apply filter
            fg.find_neighbors(
                [0.1, 0.2, 0.3],
                k=5,
                filter=(fg.id1 > 10) & (fg.id1 < 30)
            )
            # trade speed for recall, or bound the distance instead of taking the k nearest
            fg.find_neighbors([0.1, 0.2, 0.3], k=5, ef_search=200)
            fg.find_neighbors([0.1, 0.2, 0.3], k=100, max_distance=0.5)
            ```
        """
        if self._vector_db_client is None and self._embedding_index:
            self._vector_db_client = VectorDbClient(self.select_all())
        results = self._vector_db_client._find_neighbors(
            embedding,
            feature=(self.__getattr__(col) if col else None),
            k=k,
            filter=filter,
            options=options,
            ef_search=ef_search,
            max_distance=max_distance,
            min_score=min_score,
            rescore=rescore,
            oversample_factor=oversample_factor,
            exact=exact,
        )
        return [
            (result[0], VectorDbClient._row(result[1], self.columns))
            for result in results
        ]

    @public
    def show(self, n: int, online: bool = False) -> list[list[Any]]:
        """Show the first `n` rows of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            # make a query and show top 5 rows
            fg.select(['date','weekly_sales','is_holiday']).show(5)
            ```

        Parameters:
            n: Number of rows to show.
            online: If `True` read from online feature store.

        Returns:
            A list of rows, where each row is represented as a list of feature values.
        """
        engine._get_instance()._set_job_group(
            "Fetching Feature group",
            f"Getting feature group: {self._name} from the featurestore {self._feature_store_name}",
        )
        return self.select_all().show(n, online)

    @public
    def save(
        self,
        features: (
            pd.DataFrame
            | pl.DataFrame
            | TypeVar("pyspark.sql.DataFrame")
            | TypeVar("pyspark.RDD")
            | np.ndarray
            | list[feature.Feature]
        ) = None,
        write_options: dict[str, Any] | None = None,
        validation_options: dict[str, Any] | None = None,
        wait: bool = False,
        n_processes: int | None = None,
    ) -> tuple[
        Job | None,
        great_expectations.core.ExpectationSuiteValidationResult | None,
    ]:
        """Persist the metadata and materialize the feature group to the feature store.

        Warning: Changed in 3.3.0
            `insert` and `save` methods are now async by default in non-spark clients.
            To achieve the old behaviour, set `wait` argument to `True`.

        Calling `save` creates the metadata for the feature group in the feature store.
        If a Pandas DataFrame, Polars DatFrame, RDD or Ndarray is provided, the data is written to the online/offline feature store as specified.
        By default, this writes the feature group to the offline storage, and if `online_enabled` for the feature group, also to the online feature store.
        The `features` dataframe can be a Spark DataFrame or RDD, a Pandas DataFrame, or a two-dimensional Numpy array or a two-dimensional Python nested list.

        Parameters:
            features:
                Features to be saved.
                This argument is optional if the feature list is provided in the `create_feature_group` or in the `get_or_create_feature_group` method invokation.
            write_options:
                Additional write options as key-value pairs.

                When using the `python` engine, write_options can contain the following entries:

                - key `spark` and value an object of type [hsfs.core.job_configuration.JobConfiguration][hsfs.core.job_configuration.JobConfiguration] to configure the Hopsworks Job used to write data into the feature group.
                - key `wait_for_job` and value `True` or `False` to configure whether or not to the save call should return only after the Hopsworks Job has finished.
                  By default it does not wait.
                - key `wait_for_online_ingestion` and value `True` or `False` to configure whether or not to the save call should return only after the Hopsworks online ingestion has finished.
                  By default it does not wait.
                - key `online_ingestion_options` and value a dict to configure online ingestion behaviour.
                  Supported keys:
                    - `timeout`: seconds to wait for online ingestion completion, default `60`, set to `0` for indefinite.
                      Applies only when `wait_for_online_ingestion` is `True` or the `wait` parameter is `True`.
                    - `period`: polling interval in seconds, default `1`.
                      Applies only when `wait_for_online_ingestion` is `True` or the `wait` parameter is `True`.
                    - `upsert_if_newer`: `True` or `False` to only update a row if the new value is newer than the existing one, defaults to `False`.
                    - `mark_online_rows`: `True` or `False` to filter rows for online ingestion based on event time and primary key deduplication, defaults to `True`.
                    - `disable_online_ingestion_count`: `True` or `False` to disable sending the total number of entries to the online ingestion tracking system, defaults to `False`.
                      When `True`, no batch size is known to the ingestion tracker so `wait_for_online_ingestion` will wait until `timeout` is reached.
                      Combining it with `timeout` `0` waits forever, since neither the entry count nor the timeout can end the wait.
                - key `start_offline_backfill` and value `True` or `False` to configure whether or not to start the materialization job to write data to the offline storage. `start_offline_backfill` is deprecated.
                  Use `start_offline_materialization` instead.
                - key `start_offline_materialization` and value `True` or `False` to configure whether or not to start the materialization job to write data to the offline storage.
                  By default the materialization job gets started immediately.
                - key `kafka_producer_config` and value an object of type [properties](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.htmln) used to configure the Kafka client.
                  To optimize for throughput in high latency connection, consider changing the [producer properties](https://docs.confluent.io/cloud/current/client-apps/optimizing/throughput.html#producer).
                - key `internal_kafka` and value `True` or `False` in case you established connectivity from you Python environment to the internal advertised listeners of the Hopsworks Kafka Cluster.
                  Defaults to `False` and will use external listeners when connecting from outside of Hopsworks.
                - key `delta.enableChangeDataFeed` set to a *string* value of true or false to enable or disable cdf operations on the feature group delta table.
                  Set to true by default on Feature Group creation.

            validation_options:
                Additional validation options as key-value pairs.

                - key `run_validation` boolean value, set to `False` to skip validation temporarily on ingestion.
                - key `save_report` boolean value, set to `False` to skip upload of the validation report to Hopsworks.
                - key `ge_validate_kwargs` a dictionary containing kwargs for the validate method of Great Expectations.
                - key `schema_validation` boolean value, set to `True` to validate the schema.

            wait:
                Wait for job and online ingestion to finish before returning.
                Shortcut for write_options `{"wait_for_job": False, "wait_for_online_ingestion": False}`.

            n_processes:
                Number of worker processes for executing chained transformation functions on the input DataFrame.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.
                In the Spark engine the transformations are pushed down to Spark and this parameter is ignored.

        Returns:
            When using the `python` engine, it returns the Hopsworks Job that was launched to ingest the feature group data.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._resolve_sink_enabled(validate_requested_sink=True)
        if self._sink_enabled and self.storage_connector is None:
            raise FeatureStoreException(
                "Sink cannot be enabled for the feature group without a storage connector."
            )
        if self._sink_enabled and self._data_source is None:
            raise FeatureStoreException(
                "Sink cannot be enabled for the feature group without a data source."
            )
        if self._sink_enabled and self.time_travel_format != "DELTA":
            raise FeatureStoreException(
                "Sink can only be enabled for feature groups with time travel format DELTA."
            )

        if write_options is None:
            write_options = {}
        if all(
            [
                not self._id,
                self.time_travel_format == "DELTA",
                write_options.get("delta.enableChangeDataFeed") != "false",
            ]
        ):
            # New delta FG allow for change data capture query
            write_options["delta.enableChangeDataFeed"] = "true"

        if (
            (features is None and len(self._features) > 0)
            or (
                isinstance(features, list)
                and len(features) > 0
                and all(isinstance(f, feature.Feature) for f in features)
            )
            or (features is None and len(self.transformation_functions) > 0)
        ):
            # This is done for compatibility. Users can specify the feature list in the
            # (get_or_)create_feature_group. Users can also provide the feature list in the save().
            # Though it's an optional parameter.
            # For consistency reasons if the user specify both the feature list in the (get_or_)create_feature_group
            # and in the `save()` call, then the (get_or_)create_feature_group wins.
            # This is consistent with the behavior of the insert method where the feature list wins over the
            # dataframe structure
            self._features = (
                self._features
                if len(self._features) > 0
                else features
                if features
                else []
            )

            self._features = self._feature_group_engine._update_feature_group_schema_on_demand_transformations(
                self, self._features
            )

            self._feature_group_engine._save_feature_group_metadata(
                self, None, write_options or {}
            )

            return None, None

        if features is None:
            raise FeatureStoreException(
                "Feature list not provided in the create_feature_group or get_or_create_feature_group invokations."
                " Please provide a list of features or a Dataframe"
            )

        feature_dataframe = engine._get_instance()._convert_to_default_dataframe(
            features
        )

        user_version = self._version

        if "wait_for_job" not in write_options:
            write_options["wait_for_job"] = wait
        if "wait_for_online_ingestion" not in write_options:
            write_options["wait_for_online_ingestion"] = wait

        # fg_job is used only if the python engine is used
        fg_job, ge_report = self._feature_group_engine._save(
            self,
            feature_dataframe,
            write_options,
            validation_options or {},
            n_processes=n_processes,
        )

        # Stats are computed automatically by the ingestion-triggered FM job on the backend.
        # No client-side trigger needed.

        if user_version is None:
            warnings.warn(
                f"No version provided for creating feature group `{self._name}`, incremented version to `{self._version}`.",
                util.VersionWarning,
                stacklevel=1,
            )
        return (
            fg_job,
            ge_report.to_ge_type() if ge_report is not None else None,
        )

    @public
    def insert(
        self,
        features: (
            pd.DataFrame
            | pl.DataFrame
            | TypeVar("pyspark.sql.DataFrame")
            | TypeVar("pyspark.RDD")
            | np.ndarray
            | list[list]
        ),
        overwrite: bool = False,
        operation: Literal["insert", "upsert"] = "upsert",
        storage: str | None = None,
        write_options: dict[str, Any] | None = None,
        validation_options: dict[str, Any] | None = None,
        wait: bool = False,
        transformation_context: dict[str, Any] = None,
        transform: bool = True,
        n_processes: int | None = None,
    ) -> tuple[Job | None, ValidationReport | None]:
        """Persist the metadata and materialize the feature group to the feature store or insert data from a dataframe into the existing feature group.

        Incrementally insert data to a feature group or overwrite all data contained in the feature group.
        By default, the data is inserted into the offline storage as well as the online storage if the feature group is `online_enabled=True`.

        The `features` dataframe can be a Spark DataFrame or RDD, a Pandas DataFrame, a Polars DataFrame or a two-dimensional Numpy array or a two-dimensional Python nested list.
        If statistics are enabled, statistics are recomputed for the entire feature group.
        If feature group's time travel format is `HUDI` then `operation` argument can be either `insert` or `upsert`.

        If feature group doesn't exist the insert method will create the necessary metadata the first time it is invoked and writes the specified `features` dataframe as feature group to the online/offline feature store.

        Warning: Changed in 3.3.0
            `insert` and `save` methods are now async by default in non-spark clients.
            To achieve the old behaviour, set `wait` argument to `True`.

        Example: Upsert new feature data with time travel format `HUDI`
            ```python
            # connect to the Feature Store
            fs = ...

            fg = fs.get_or_create_feature_group(
                name='bitcoin_price',
                description='Bitcoin price aggregated for days',
                version=1,
                primary_key=['unix'],
                online_enabled=True,
                event_time='unix'
            )

            fg.insert(df_bitcoin_processed)
            ```

        Example: Async insert
            ```python
            # connect to the Feature Store
            fs = ...

            fg1 = fs.get_or_create_feature_group(
                name='feature_group_name1',
                description='Description of the first FG',
                version=1,
                primary_key=['unix'],
                online_enabled=True,
                event_time='unix'
            )
            # async insertion in order not to wait till finish of the job
            fg.insert(df_for_fg1, write_options={"wait_for_job" : False})

            fg2 = fs.get_or_create_feature_group(
                name='feature_group_name2',
                description='Description of the second FG',
                version=1,
                primary_key=['unix'],
                online_enabled=True,
                event_time='unix'
            )
            fg.insert(df_for_fg2)
            ```

        Parameters:
            features: Features to be saved.
            overwrite:
                Replace all data in the feature group with `features`.
                This does not affect metadata.
                A Delta feature group without a stream keeps its old rows until the new ones are in.
                Its offline table changes in one commit, and its online table holds the old or the new row of each key meanwhile.
                When the program ends in between, or a row cannot be encoded for the online store, some online keys can still be old.
                When another program writes to the feature group at the same time, a row of it can be left in one store alone. The next overwrite sets both right.
                An overwrite of an online table first reads its keys by SQL. A program that cannot reach the online store that way is refused, and nothing is changed.
                The earlier versions of its table stay and count in the storage quota of the project, until `delta_vacuum` deletes their files.
                From Spark, an overwrite of an online table first writes its rows to a temporary folder beside the table. It is refused in Spark Connect mode.
                Any other feature group is emptied first and written afterwards. A program that ends in between leaves it empty.
            operation: Apache Hudi operation type `"insert"` or `"upsert"`.
            storage:
                Overwrite default behaviour, write to offline storage only with `"offline"` or online only with `"online"`.
                On a stream feature group the records reach both stores through the same Kafka topic, so the choice travels with them and selects which store ingests them: `"online"` does not start the offline materialization job, and `"offline"` does not run an online ingestion.
                With `overwrite`, `"offline"` deletes the online rows too.
                `"online"` leaves the offline rows as they are, and is refused for a feature group that is emptied first.
            write_options:
                Additional write options as key-value pairs.

                When using the `python` engine, write_options can contain the following entries:

                - key `spark` and value an object of type [hsfs.core.job_configuration.JobConfiguration][hsfs.core.job_configuration.JobConfiguration] to configure the Hopsworks Job used to write data into the feature group.
                - key `wait_for_job` and value `True` or `False` to configure whether or not to the insert call should return only after the Hopsworks Job has finished. By default it waits.
                - key `wait_for_online_ingestion` and value `True` or `False` to configure whether or not to the save call should return only after the Hopsworks online ingestion has finished. By default it does not wait.
                - key `online_ingestion_options` and value a dict to configure online ingestion behaviour.
                  Supported keys:
                    - `timeout`: seconds to wait for online ingestion completion, default `60`, set to `0` for indefinite.
                      Applies only when `wait_for_online_ingestion` is `True` or the `wait` parameter is `True`.
                    - `period`: polling interval in seconds, default `1`.
                      Applies only when `wait_for_online_ingestion` is `True` or the `wait` parameter is `True`.
                    - `upsert_if_newer`: `True` or `False` to only update a row if the new value is newer than the existing one, defaults to `False`.
                    - `mark_online_rows`: `True` or `False` to filter rows for online ingestion based on event time and primary key deduplication, defaults to `True`.
                    - `disable_online_ingestion_count`: `True` or `False` to disable sending the total number of entries to the online ingestion tracking system, defaults to `False`.
                      When `True`, no batch size is known to the ingestion tracker so `wait_for_online_ingestion` will wait until `timeout` is reached.
                      Combining it with `timeout` `0` waits forever, since neither the entry count nor the timeout can end the wait.
                - key `start_offline_backfill` and value `True` or `False` to configure whether or not to start the materialization job to write data to the offline storage.
                  `start_offline_backfill` is deprecated.
                  Use `start_offline_materialization` instead.
                - key `start_offline_materialization` and value `True` or `False` to configure whether or not to start the materialization job to write data to the offline storage.
                  By default the materialization job gets started immediately.
                - key `kafka_producer_config` and value an object of type [properties](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.htmln) used to configure the Kafka client.
                  To optimize for throughput in high latency connection consider changing [producer properties](https://docs.confluent.io/cloud/current/client-apps/optimizing/throughput.html#producer).
                - key `internal_kafka` and value `True` or `False` in case you established connectivity from you Python environment to the internal advertised listeners of the Hopsworks Kafka Cluster.
                  Defaults to `False` and will use external listeners when connecting from outside of Hopsworks.
                - key `delta.enableChangeDataFeed` set to a *string* value of true or false to enable or disable cdf operations on the feature group delta table.
                  Set to true by default on Feature Group creation.

            validation_options:
                Additional validation options as key-value pairs.

                - key `run_validation` boolean value, set to `False` to skip validation temporarily on ingestion.
                - key `save_report` boolean value, set to `False` to skip upload of the validation report to Hopsworks.
                - key `ge_validate_kwargs` a dictionary containing kwargs for the validate method of Great Expectations.
                - key `fetch_expectation_suite` a boolean value, by default `True`, to control whether the expectation suite of the feature group should be fetched before every insert.
                - key `schema_validation` boolean value, set to `True` to validate the schema.

            wait:
                Wait for job and online ingestion to finish before returning.
                Shortcut for write_options `{"wait_for_job": False, "wait_for_online_ingestion": False}`.
            transformation_context:
                A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution.
            transform:
                When set to `False`, the dataframe is inserted without applying any on-demand transformations
                In this case, all required on-demand features must already exist in the provided dataframe.

            n_processes:
                Number of worker processes for executing chained transformation functions on the input DataFrame.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.
                In the Spark engine the transformations are pushed down to Spark and this parameter is ignored.

        Returns:
            Job: The job information if python engine is used.
            ValidationReport: The validation report if validation is enabled.

        Raises:
            hopsworks.client.exceptions.RestAPIError: e.g., fail to create feature group, dataframe schema does not match existing feature group schema, etc.
            hopsworks.client.exceptions.DataValidationException:
                If data validation fails and the expectation suite `validation_ingestion_policy` is set to `STRICT`.
                Data is NOT ingested.
            hopsworks.client.exceptions.FeatureStoreException: If `storage` is not one of `"offline"`, `"online"` or unset.
        """
        storage_normalized = storage.lower() if storage is not None else None
        if storage_normalized is not None and storage_normalized not in (
            "offline",
            "online",
        ):
            raise FeatureStoreException(
                f"Invalid storage: {storage}. Use 'offline', 'online', or leave it unset."
            )

        feature_dataframe = engine._get_instance()._convert_to_default_dataframe(
            features
        )

        if validation_options is None:
            validation_options = {}
        if write_options is None:
            write_options = {}
        if "wait_for_job" not in write_options:
            write_options["wait_for_job"] = wait
        if "wait_for_online_ingestion" not in write_options:
            write_options["wait_for_online_ingestion"] = wait
        if not self._id and self._offline_backfill_every_hr is not None:
            write_options["offline_backfill_every_hr"] = self._offline_backfill_every_hr
        if all(
            [
                not self._id,
                self.time_travel_format == "DELTA",
                write_options.get("delta.enableChangeDataFeed") != "false",
            ]
        ):
            # New delta FG allow for change data capture query
            write_options["delta.enableChangeDataFeed"] = "true"

        job, ge_report = self._feature_group_engine._insert(
            self,
            feature_dataframe=feature_dataframe,
            overwrite=overwrite,
            operation=operation,
            storage=storage_normalized,
            write_options=write_options,
            validation_options={"save_report": True, **validation_options},
            transformation_context=transformation_context,
            transform=transform,
            n_processes=n_processes,
        )

        # Stats are computed automatically by the ingestion-triggered FM job on the backend.
        # No client-side trigger needed.

        return (
            job,
            ge_report.to_ge_type() if ge_report is not None else None,
        )

    @public
    def multi_part_insert(
        self,
        features: (
            pd.DataFrame
            | pl.DataFrame
            | TypeVar("pyspark.sql.DataFrame")
            | TypeVar("pyspark.RDD")
            | np.ndarray
            | list[list]
            | None
        ) = None,
        overwrite: bool = False,
        operation: Literal["insert", "upsert"] = "upsert",
        storage: str | None = None,
        write_options: dict[str, Any] | None = None,
        validation_options: dict[str, Any] | None = None,
        transformation_context: dict[str, Any] = None,
        transform: bool = True,
        n_processes: int | None = None,
    ) -> (
        tuple[Job | None, ValidationReport | None]
        | feature_group_writer.FeatureGroupWriter
    ):
        """Get FeatureGroupWriter for optimized multi part inserts or call this method to start manual multi part optimized inserts.

        In use cases where very small batches (1 to 1000) rows per Dataframe need to be written to the feature store repeatedly, it might be inefficient to use the standard `feature_group.insert()` method as it performs some background actions to update the metadata of the feature group object first.

        For these cases, the feature group provides the `multi_part_insert` API, which is optimized for writing many small Dataframes after another.

        There are two ways to use this API:

        Example: Python Context Manager
            Using the Python `with` syntax you can acquire a FeatureGroupWriter object that implements the same `multi_part_insert` API.

            ```python
            feature_group = fs.get_or_create_feature_group("fg_name", version=1)

            with feature_group.multi_part_insert() as writer:
                # run inserts in a loop:
                while loop:
                    small_batch_df = ...
                    writer.insert(small_batch_df)
            ```

            The writer batches the small Dataframes and transmits them to Hopsworks efficiently.
            When exiting the context, the feature group writer is sure to exit only once all the rows have been transmitted.

        Example: Multi part insert with manual context management
            Instead of letting Python handle the entering and exiting of the multi part insert context, you can start and finalize the context manually.

            ```python
            feature_group = fs.get_or_create_feature_group("fg_name", version=1)

            while loop:
                small_batch_df = ...
                feature_group.multi_part_insert(small_batch_df)

            # IMPORTANT: finalize the multi part insert to make sure all rows
            # have been transmitted
            feature_group.finalize_multi_part_insert()
            ```

            Note that the first call to `multi_part_insert` initiates the context and be sure to finalize it.
            The `finalize_multi_part_insert` is a blocking call that returns once all rows have been transmitted.

            Once you are done with the multi part insert, it is good practice to start the materialization job in order to write the data to the offline storage:

            ```python
            feature_group.materialization_job.run(await_termination=True)
            ```

        Parameters:
            features: Features to be saved.
            overwrite:
                Replace all data in the feature group with `features`.
                This does not affect metadata.
                A Delta feature group without a stream keeps its old rows until the new ones are in.
                Its offline table changes in one commit, and its online table holds the old or the new row of each key meanwhile.
                When the program ends in between, or a row cannot be encoded for the online store, some online keys can still be old.
                When another program writes to the feature group at the same time, a row of it can be left in one store alone. The next overwrite sets both right.
                An overwrite of an online table first reads its keys by SQL. A program that cannot reach the online store that way is refused, and nothing is changed.
                The earlier versions of its table stay and count in the storage quota of the project, until `delta_vacuum` deletes their files.
                From Spark, an overwrite of an online table first writes its rows to a temporary folder beside the table. It is refused in Spark Connect mode.
                Any other feature group is emptied first and written afterwards. A program that ends in between leaves it empty.
            operation: Apache Hudi operation type `"insert"` or `"upsert"`.
            storage:
                Overwrite default behaviour, write to offline storage only with `"offline"` or online only with `"online"`.
                With `overwrite`, `"offline"` deletes the online rows too.
                `"online"` leaves the offline rows as they are, and is refused for a feature group that is emptied first.
            write_options:
                Additional write options as key-value pairs.

                When using the `python` engine, write_options can contain the following entries:

                - key `spark` and value an object of type [hsfs.core.job_configuration.JobConfiguration][hsfs.core.job_configuration.JobConfiguration] to configure the Hopsworks Job used to write data into the feature group.
                - key `wait_for_job` and value `True` or `False` to configure whether or not to the insert call should return only after the Hopsworks Job has finished.
                  By default it waits.
                - key `start_offline_backfill` and value `True` or `False` to configure whether or not to start the materialization job to write data to the offline storage.
                  `start_offline_backfill` is deprecated.
                  Use `start_offline_materialization` instead.
                - key `start_offline_materialization` and value `True` or `False` to configure whether or not to start the materialization job to write data to the offline storage.
                  By default the materialization job does not get started automatically for multi part inserts.
                - key `kafka_producer_config` and value an object of type [properties](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.htmln) used to configure the Kafka client.
                  To optimize for throughput in high latency connection consider changing [producer properties](https://docs.confluent.io/cloud/current/client-apps/optimizing/throughput.html#producer).
                - key `internal_kafka` and value `True` or `False` in case you established connectivity from you Python environment to the internal advertised listeners of the Hopsworks Kafka Cluster.
                  Defaults to `False` and will use external listeners when connecting from outside of Hopsworks.

            validation_options:
                Additional validation options as key-value pairs.

                - key `run_validation` boolean value, set to `False` to skip validation temporarily on ingestion.
                - key `save_report` boolean value, set to `False` to skip upload of the validation report to Hopsworks.
                - key `ge_validate_kwargs` a dictionary containing kwargs for the validate method of Great Expectations.
                - key `fetch_expectation_suite` a boolean value, by default `False` for multi part inserts, to control whether the expectation suite of the feature group should be fetched before every insert.

            transformation_context:
                A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution.
            transform:
                When set to `False`, the dataframe is inserted without applying any on-demand transformations.
                In this case, all required on-demand features must already exist in the provided dataframe.

            n_processes:
                Number of worker processes for executing chained transformation functions on the input DataFrame.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.
                In the Spark engine the transformations are pushed down to Spark and this parameter is ignored.

        Returns:
            A tuple of (Job, ValidationReport) when inserting directly, or a FeatureGroupWriter when used as a context manager.
        """
        self._multi_part_insert = True
        multi_part_writer = feature_group_writer.FeatureGroupWriter(self)
        if features is None:
            return multi_part_writer
        # go through writer to avoid setting multi insert defaults again
        return multi_part_writer.insert(
            features,
            overwrite,
            operation,
            storage,
            write_options or {},
            validation_options or {},
            transformation_context,
            transform=transform,
            n_processes=n_processes,
        )

    @public
    def finalize_multi_part_insert(self) -> None:
        """Finalizes and exits the multi part insert context opened by `multi_part_insert` in a blocking fashion once all rows have been transmitted.

        Example: Multi part insert with manual context management
            Instead of letting Python handle the entering and exiting of the multi part insert context, you can start and finalize the context manually.

            ```python
            feature_group = fs.get_or_create_feature_group("fg_name", version=1)

            while loop:
                small_batch_df = ...
                feature_group.multi_part_insert(small_batch_df)

            # IMPORTANT: finalize the multi part insert to make sure all rows
            # have been transmitted
            feature_group.finalize_multi_part_insert()
            ```

            Note that the first call to `multi_part_insert` initiates the context and be sure to finalize it.
            The `finalize_multi_part_insert` is a blocking call that returns once all rows have been transmitted.
        """
        # Cleared only once the flush succeeds, so that a failed or interrupted one can be retried.
        if self._kafka_producer is not None:
            kafka_engine._flush_producer(self._kafka_producer)
            self._kafka_producer = None
        self._feature_writers = None
        self._writer = None
        self._kafka_headers = None
        self._multi_part_insert = False

    @public
    def insert_stream(
        self,
        features: TypeVar("pyspark.sql.DataFrame"),  # noqa: F821
        query_name: str | None = None,
        output_mode: Literal["append", "complete", "update"] = "append",
        await_termination: bool = False,
        timeout: int | None = None,
        checkpoint_dir: str | None = None,
        write_options: dict[str, Any] | None = None,
        transformation_context: dict[str, Any] = None,
        transform: bool = True,
    ) -> TypeVar("pyspark.sql.streaming.StreamingQuery"):
        """Ingest a Spark Structured Streaming Dataframe to the online feature store.

        This method creates a long running Spark Streaming Query, you can control the termination of the query through the arguments.

        It is possible to stop the returned query with the `.stop()` and check its status with `.isActive`.

        To get a list of all active queries, use:

        ```python
        sqm = spark.streams

        # get the list of active streaming queries
        [q.name for q in sqm.active]
        ```

        Warning: Engine Support
            **Spark only**

            Stream ingestion using Pandas/Python as engine is currently not supported.
            Python/Pandas has no notion of streaming.

        Warning: Data Validation Support
            `insert_stream` does not perform any data validation using Great Expectations even when a expectation suite is attached.

        Parameters:
            features: Features in Streaming Dataframe to be saved.
            query_name: It is possible to optionally specify a name for the query to make it easier to recognise in the Spark UI.
            output_mode:
                Specifies how data of a streaming DataFrame/Dataset is written to a streaming sink.

                - `"append"`: Only the new rows in the streaming DataFrame/Dataset will be written to the sink.
                - `"complete"`: All the rows in the streaming DataFrame/Dataset will be written to the sink every time there is some update.
                - `"update"`: Only the rows that were updated in the streaming DataFrame/Dataset will be written to the sink every time there are some updates.
                  If the query doesn't contain aggregations, it will be equivalent to append mode.

            await_termination:
                Waits for the termination of this query, either by query.stop() or by an exception.
                If the query has terminated with an exception, then the exception will be thrown.
                If timeout is set, it returns whether the query has terminated or not within the timeout seconds.
            timeout: Only relevant in combination with `await_termination=True`.
            checkpoint_dir:
                Checkpoint directory location.
                This will be used to as a reference to from where to resume the streaming job.
                If `None` then hsfs will construct as "insert_stream_" + online_topic_name.
            write_options: Additional write options for Spark as key-value pairs.
            transformation_context:
                A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution.
            transform:
                When set to `False`, the dataframe is inserted without applying any on-demand transformations.
                In this case, all required on-demand features must already exist in the provided dataframe.

        Returns:
            Spark Structured Streaming Query object.
        """
        if (
            not engine._get_instance()._is_spark_dataframe(features)
            or not features.isStreaming
        ):
            raise TypeError(
                "Features have to be a streaming type spark dataframe. Use `insert()` method instead."
            )
        # lower casing feature names
        feature_dataframe = engine._get_instance()._convert_to_default_dataframe(
            features
        )
        warnings.warn(
            (
                f"Stream ingestion for feature group `{self._name}`, with version"
                f" `{self._version}` will not compute statistics."
            ),
            util.StatisticsWarning,
            stacklevel=1,
        )

        return self._feature_group_engine._insert_stream(
            self,
            feature_dataframe,
            query_name,
            output_mode,
            await_termination,
            timeout,
            checkpoint_dir,
            write_options or {},
            transformation_context=transformation_context,
            transform=transform,
        )

    @public
    def commit_details(
        self,
        wallclock_time: str | int | datetime | date | None = None,
        limit: int | None = None,
    ) -> dict[str, dict[str, str]]:
        """Retrieves commit timeline for this feature group.

        This method can only be used on time travel enabled feature groups

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            commit_details = fg.commit_details()
            ```

        Parameters:
            wallclock_time:
                Commit details as of specific point in time.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
            limit: Number of commits to retrieve.

        Returns:
            Dictionary object of commit metadata timeline, where Key is commit id and value is `dict[str, str]` with key value pairs of date committed on, number of rows updated, inserted and deleted.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If the feature group does not have a time travel enabled format (`HUDI`, `DELTA`, or `ICEBERG`).
        """
        return self._feature_group_engine._commit_details(self, wallclock_time, limit)

    @public
    def remove_rows(
        self,
        delete_df: TypeVar("pyspark.sql.DataFrame"),  # noqa: F821
        write_options: dict[Any, Any] | None = None,
        storage: str | None = None,
    ) -> None:
        """Drops records present in the provided DataFrame and commits it as update to this Feature group.

        This method can only be used on feature groups stored as HUDI, DELTA, or ICEBERG.

        Both stores of an online-enabled feature group are affected, mirroring [`insert`][hsfs.feature_group.FeatureGroup.insert], which writes to both.
        A feature group without an online store is deleted from offline only.
        Set `storage` to `"offline"` or `"online"` to delete from one store alone.

        Danger: A single-store delete leaves the two stores disagreeing
            Deleting from one store only is not reconciled by anything later: the rows stay in the other store until they are deleted there too.
            Reads served from the two stores return different results for those keys from then on.
        `delete_df` needs to carry the key columns the offline delete matches on: the primary key, plus `event_time` and any partition columns when the feature group has them.
        The online delete matches on the primary key alone and ignores every other column, so a value passed for a non-key feature has no effect on it.
        The online delete is tracked by the same online-ingestion record as an insert, and reported under its `DELETED` status, so the removed rows are counted apart from written ones.

        Warning: Deleting a row a stream feature group has not materialized yet
            The offline delete is applied to the offline table directly, while a stream feature group's inserts reach that table through the materialization job.
            Deleting a row whose insert has not been materialized yet deletes nothing offline, and the materialization job then writes the row, so it stays in the offline table while the online store has it deleted.
            Re-run the delete after the materialization job to reconcile the two stores.

        Parameters:
            delete_df: DataFrame containing records to be deleted.
            write_options: User provided write options.
                - key `wait_for_online_ingestion` and value `True` or `False` to configure whether or not the call should return only after the online delete has been applied.
                  By default it does not wait.
                  Applies only when the online store is deleted from.
                - key `online_ingestion_options` and value a dict to configure online ingestion behaviour.
                  Supported keys:
                    - `timeout`: seconds to wait for the online delete to complete, default `60`, set to `0` for indefinite.
                      Applies only when `wait_for_online_ingestion` is `True`.
                    - `period`: polling interval in seconds, default `1`.
                      Applies only when `wait_for_online_ingestion` is `True`.
                    - `disable_online_ingestion_count`: `True` or `False` to disable sending the total number of entries to the online ingestion tracking system, defaults to `False`.
                      Use it to skip counting a large `delete_df` on the Spark engine, where the count is a separate pass over the data.
                      When `True`, no batch size is known to the ingestion tracker so `wait_for_online_ingestion` will wait until `timeout` is reached.
                      Combining it with `timeout` `0` waits forever, since neither the entry count nor the timeout can end the wait.
                - key `internal_kafka` and value `True` or `False` in case you established connectivity from your Python environment to the internal advertised listeners of the Hopsworks Kafka Cluster.
            storage: The storage to delete from, `"offline"` or `"online"`, mirroring [`insert`][hsfs.feature_group.FeatureGroup.insert].
                Left unset it follows the feature group: both stores when it is online-enabled, offline alone when it is not.
                Set it to `"offline"` to delete from the offline table only, or `"online"` to delete from the online store only.
                On a feature group with an embedding index, the online store is the vector database, and the rows are removed from it by primary key.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If `storage` is not one of `"offline"`, `"online"` or unset; or is `"online"` on a feature group that is not online-enabled.
        """
        # Validate before either leg runs, so an unsupported request fails without
        # mutating a store.
        storage = storage.lower() if storage is not None else None
        if storage is not None and storage not in ("offline", "online"):
            raise FeatureStoreException(
                f"Invalid storage: {storage}. Use 'offline', 'online', or leave it unset."
            )

        # Unset follows the feature group, so a plain remove_rows works on every feature
        # group: it deletes online where there is an online store this release can delete
        # from, and offline-only everywhere else.
        delete_offline = storage != "online"
        delete_online = storage != "offline" and bool(self.online_enabled)

        # Online-only, so a feature group with no online store at all would delete
        # nothing. Refuse rather than no-op.
        if storage == "online" and not self.online_enabled:
            raise FeatureStoreException(
                "storage='online' was set but this feature group is not online-enabled."
            )

        if delete_offline:
            # Both guards are properties of the offline delete: a HUDI delete needs Spark,
            # and an ICEBERG one needs pyiceberg without it. An online-only delete goes to
            # Kafka and needs neither, so it stays available on those feature groups.
            if self.time_travel_format == "HUDI" and not engine._get_type().startswith(
                "spark"
            ):
                raise NotImplementedError(
                    "Deleting rows is only supported for HUDI feature groups when using the Spark engine."
                )
            if (
                self.time_travel_format == "ICEBERG"
                and not engine._get_type().startswith("spark")
                and not HAS_PYICEBERG
            ):
                raise NotImplementedError(
                    "Deleting rows from ICEBERG feature groups without Spark requires pyiceberg. "
                    "Install 'pyiceberg' to enable it."
                )

            self._feature_group_engine._commit_delete(
                self, delete_df, write_options or {}
            )

        if delete_online:
            # Requires an OnlineFS (clusterj-onlinefs) that understands the
            # `operation: delete` header, and on a feature group with an embedding index
            # also one whose vectordb committer routes a tombstone to a vector database
            # delete instead of indexing it as a document.
            #
            # That requirement is a deployment contract rather than a runtime check, and
            # it is not negotiated: OnlineFS is not reachable from the client and
            # publishes no capability of its own, and the backend version is not a proxy
            # for it, since backend, SDK and OnlineFS are versioned and backported
            # independently. Helm bumps the SDK images and OnlineFS together, so a
            # cluster is internally consistent; what that does not cover is a client
            # pinned to an SDK newer than the cluster it talks to, which the major.minor
            # compatibility check at connection time lets through. Against such an
            # OnlineFS the tombstone is applied as a write, not ignored: RonDB upserts a
            # row carrying only the primary key, and the vector database replaces the
            # document under that id with the tombstone payload. So pair a
            # delete-capable OnlineFS with this SDK.
            self._feature_group_engine._delete_online_records(
                self, delete_df, write_options or {}
            )

    @deprecated("hsfs.feature_group.FeatureGroup.remove_rows")
    @public
    def commit_delete_record(
        self,
        delete_df: TypeVar("pyspark.sql.DataFrame"),  # noqa: F821
        write_options: dict[Any, Any] | None = None,
    ) -> None:
        """**Deprecated**, use [`remove_rows`][hsfs.feature_group.FeatureGroup.remove_rows] instead.

        Unlike `remove_rows`, this method leaves the online store untouched, keeping the behaviour it
        had before the online delete existed.
        Pass `storage` to [`remove_rows`][hsfs.feature_group.FeatureGroup.remove_rows] to choose which
        stores a delete affects.

        Parameters:
            delete_df: DataFrame containing records to be deleted.
            write_options: User provided write options.
        """
        # Offline only, whatever the feature group: this exists for callers written before
        # the online delete, and remove_rows is where the choice lives now.
        return self.remove_rows(delete_df, write_options, "offline")

    @public
    def delta_optimize(
        self,
        after_ingest_date: str | None = None,
        max_concurrent_tasks: int = 1,
        target_size: int | None = None,
    ) -> dict | None:
        """Rewrite this feature group's small Delta files into larger ones.

        A table that is only appended to gains a file per commit, and every reader then
        opens all of them, so compaction is what keeps the file count flat.

        This method can only be used on feature groups stored as DELTA; it returns None
        for any other format.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            # compact everything
            fg.delta_optimize()

            # compact only the partitions from a date onwards
            fg.delta_optimize(after_ingest_date="2026-09-10")
            ```

        Parameters:
            after_ingest_date:
                Restrict the rewrite to partitions at or after this date, as `YYYY-MM-DD`.
                Requires the feature group to be partitioned by a date column, because only
                a partition column can select files without reading them.
                Defaults to None, which compacts the whole table.
            max_concurrent_tasks:
                Rewrite tasks to run at once.
                Defaults to 1, so a compaction running beside a writer does not take the
                whole CPU budget.
            target_size:
                Size in bytes to compact towards.
                Defaults to None, which takes the engine's own target.

        Returns:
            The engine's optimize metrics, or None when the feature group is not stored as
            DELTA.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If `after_ingest_date` is given
                and the feature group has no date partition column.
        """
        return self._feature_group_engine._delta_optimize(
            self, after_ingest_date, max_concurrent_tasks, target_size
        )

    @public
    def delta_compact(
        self,
        after_ingest_date: str | None = None,
        max_concurrent_tasks: int = 1,
        target_size: int | None = None,
    ) -> dict | None:
        """[`delta_optimize`][hsfs.feature_group.FeatureGroup.delta_optimize] under the other name the engines use.

        Delta's SQL calls this OPTIMIZE and delta-rs calls it `optimize.compact`, so both
        words are the right one to reach for depending on which you last read.

        Parameters:
            after_ingest_date: Rewrite only the partitions at or after this date, as `YYYY-MM-DD`.
            max_concurrent_tasks: Rewrite tasks to run at once.
            target_size: Size in bytes the rewritten files aim for.

        Returns:
            The engine's compaction metrics, or `None` when nothing was rewritten.
        """
        return self.delta_optimize(
            after_ingest_date=after_ingest_date,
            max_concurrent_tasks=max_concurrent_tasks,
            target_size=target_size,
        )

    @public
    def delta_checkpoint(self) -> dict | None:
        """Write a Delta checkpoint for this feature group.

        A reader opening a Delta table replays every commit since the last checkpoint, so
        without one the cost of opening the table grows with the number of commits.
        Spark writes checkpoints on its own every `delta.checkpointInterval` commits;
        delta-rs writes none, so on a table only ever written from Python this is the only
        thing that bounds the replay.

        Expiring the log entries a checkpoint covers is a separate call,
        [`delta_cleanup_metadata`][hsfs.feature_group.FeatureGroup.delta_cleanup_metadata].

        This method can only be used on feature groups stored as DELTA; it returns None
        for any other format.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.delta_checkpoint()
            ```

        Returns:
            The version checkpointed, or None when the feature group is not stored as DELTA.

        """
        return self._feature_group_engine._delta_checkpoint(self)

    def _delta_has_data(self) -> bool:
        """Whether the Delta table holds a data file; False for a table no write has reached, and for another format."""
        return self._feature_group_engine._delta_has_data(self)

    @public
    def delta_cleanup_metadata(self) -> dict | None:
        """Expire the Delta log entries an existing checkpoint already covers.

        The Delta log grows by one entry per commit. A checkpoint stops readers replaying
        those entries, and this deletes them, which is what stops the log directory itself
        growing without bound.

        Run it after
        [`delta_checkpoint`][hsfs.feature_group.FeatureGroup.delta_checkpoint] and never
        instead of it: the checkpoint is the state a reader falls back to once the
        individual commits are gone. What may be deleted is bounded by the table's own
        `delta.logRetentionDuration`, 30 days by default, so recent history and time travel
        inside that window keep working.

        This method can only be used on feature groups stored as DELTA; it returns None
        for any other format.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.delta_checkpoint()
            fg.delta_cleanup_metadata()
            ```

        Returns:
            The version the log was pruned against, or None when the feature group is not
            stored as DELTA.

        """
        return self._feature_group_engine._delta_cleanup_metadata(self)

    @public
    def delta_vacuum(
        self,
        retention_hours: int = None,
    ) -> None:
        """Vacuum files that are no longer referenced by a Delta table and are older than the retention threshold.

        This method can only be used on feature groups stored as DELTA.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            commit_details = fg.delta_vacuum(retention_hours = 168)
            ```

        Parameters:
            retention_hours:
                User provided retention period.
                The default retention threshold for the files is 7 days.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._feature_group_engine._delta_vacuum(self, retention_hours)

    def _require_time_travel_format(self, expected: str, operation: str) -> None:
        """Reject a format-specific layout operation on the wrong format.

        Returning None on the wrong format would be indistinguishable from
        an unconfigured layout, so the mismatch fails loudly instead.
        """
        if self.time_travel_format != expected:
            raise FeatureStoreException(
                f"{operation} requires a {expected} feature group; this "
                f"feature group has time_travel_format="
                f"{self.time_travel_format!r}. Use describe_layout() for a "
                "format-independent view."
            )

    @public
    def optimize(
        self,
        full: bool = False,
        strategy: str | None = None,
        columns: list[str] | None = None,
        rewrite_all: bool | None = None,
        target_file_size_mb: int | None = None,
        where: str | None = None,
    ) -> dict[str, Any] | None:
        """Rewrite the offline data files to apply or maintain the layout.

        On ICEBERG feature groups this runs an Iceberg `rewriteDataFiles` action and requires the Spark engine.
        `strategy` picks the rewrite: `"zorder"` (over `columns`, defaulting to [`zorder_by`][hsfs.feature_group.FeatureGroup.zorder_by]), `"sort"` (the table's persistent [`sort_order`][hsfs.feature_group.FeatureGroup.sort_order]), or `"binpack"`; unset, it follows the feature group's stored layout in that order.
        `rewrite_all` forces rewriting every file and defaults to False for every strategy, so a routine maintenance call never rewrites the whole table by accident; pass `rewrite_all=True` for the initial full z-order (the planner otherwise skips file groups below its thresholds).
        `target_file_size_mb` overrides the target file size, and `where` restricts the rewrite to the matching files through an Iceberg filter expression over the feature group's columns.
        On DELTA feature groups this runs `OPTIMIZE`, which incrementally clusters the data when the feature group has [`clustered_by`][hsfs.feature_group.FeatureGroup.clustered_by].
        `full=True` runs `OPTIMIZE FULL` to recluster all existing data after the clustering columns changed (clustered feature groups only), `where` restricts the rewrite with a predicate, and `strategy="zorder"` with `columns` runs the legacy `OPTIMIZE ... ZORDER BY`, which Delta only supports on unclustered tables (z-order and liquid clustering are incompatible).
        Clustered feature groups require Spark; without Spark only unclustered compaction is available.
        HUDI feature groups are rejected: layout maintenance runs through Hudi inline clustering on writes.

        Example:
            ```python
            fg = fs.get_feature_group("transactions", version=1)
            # initial full z-order after backfill
            fg.optimize(rewrite_all=True)
            # cheap incremental maintenance thereafter
            metrics = fg.optimize()
            ```

        Parameters:
            full: Recluster all existing data (DELTA only).
            strategy: Rewrite strategy: "zorder", "sort", or "binpack".
            columns: Columns for a z-order rewrite; defaults to `zorder_by`.
            rewrite_all: Rewrite every file regardless of thresholds (ICEBERG only).
            target_file_size_mb: Target rewritten file size (ICEBERG only).
            where: Predicate restricting the rewrite (DELTA and ICEBERG).

        Returns:
            Rewrite metrics as reported by the format, or None when unavailable.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format does not support the requested optimize.
        """
        return self._feature_group_engine._optimize(
            self,
            full=full,
            strategy=strategy,
            columns=columns,
            rewrite_all=rewrite_all,
            target_file_size_mb=target_file_size_mb,
            where=where,
        )

    @public
    def get_partition_spec(self) -> list[str] | None:
        """Return the table's current partition spec, read from the table format.

        Unlike
        [`partitioned_by`][hsfs.feature_group.FeatureGroup.partitioned_by],
        which returns the stored Hopsworks metadata, this inspects the
        actual Iceberg table, so external modifications and drift are
        visible. Each element is `"<field_name>: <transform>(<source>)"`.
        ICEBERG only.

        Returns:
            The current partition spec fields, or None for an unpartitioned table.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format is not ICEBERG.
        """
        self._require_time_travel_format("ICEBERG", "get_partition_spec()")
        return self._feature_group_engine._describe_layout(self)["partition_spec"]

    @public
    def get_partition_specs(self) -> list[list[str]] | None:
        """Return the table's partition spec history (Iceberg spec evolution).

        Ordered by spec id; because external engines can add non-default
        specs, the last element is not necessarily the current one — use
        [`FeatureGroup.get_partition_spec`][hsfs.feature_group.FeatureGroup.get_partition_spec]
        for that. ICEBERG only.

        Returns:
            One spec per evolution step, oldest first, or None when unavailable.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format is not ICEBERG.
        """
        self._require_time_travel_format("ICEBERG", "get_partition_specs()")
        return self._feature_group_engine._describe_layout(self)["partition_specs"]

    @public
    def get_clustering_columns(self) -> list[str] | None:
        """Return the table's actual Delta liquid clustering columns.

        Unlike
        [`clustered_by`][hsfs.feature_group.FeatureGroup.clustered_by],
        which returns the stored Hopsworks metadata, this inspects the Delta
        table itself. DELTA only, and requires the Spark engine.

        Returns:
            The clustering columns, or None when the table is not clustered.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format is not DELTA.
        """
        self._require_time_travel_format("DELTA", "get_clustering_columns()")
        return self._feature_group_engine._describe_layout(self)["clustering_columns"]

    @public
    def get_sort_order(self) -> list[str] | None:
        """Return the table's actual persistent sort order. ICEBERG only.

        Returns:
            Canonical sort expressions, or None when the table is unsorted.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format is not ICEBERG.
        """
        self._require_time_travel_format("ICEBERG", "get_sort_order()")
        return self._feature_group_engine._describe_layout(self)["sort_order"]

    @public
    def describe_layout(self) -> dict[str, Any]:
        """Return the stored layout metadata next to the actual table state.

        The `stored` entry carries the Hopsworks metadata
        (`partitioned_by`, `clustered_by`, `bucket_index`, `zorder_by`,
        `sort_order`) and the format-specific actual entries
        (`partition_spec`, `partition_specs`, `sort_order` for ICEBERG;
        `clustering_columns` for DELTA) come from the table itself, so a
        difference indicates drift (e.g. an external tool evolved the
        table).

        Returns:
            The layout description.
        """
        return self._feature_group_engine._describe_layout(self)

    @public
    def update_partition_spec(
        self,
        add: list[str] | None = None,
        remove: list[str] | None = None,
    ) -> FeatureGroup:
        """Evolve the Iceberg partition spec of the feature group.

        Iceberg partition evolution is a metadata operation: existing data
        keeps its old layout and new writes use the evolved spec, so no data
        is rewritten.
        `add` and `remove` take transform expressions with the
        [`partitioned_by`][hsfs.feature_group.FeatureGroup.partitioned_by]
        grammar, e.g. `add=["hour(ts)"], remove=["day(ts)"]`.
        After the table commit the evolved spec is read back from the table
        and persisted to Hopsworks, so the stored metadata always reflects
        the actual table state (including changes made by external engines).
        Called with neither `add` nor `remove`, no table change happens and
        only that metadata re-sync runs; use this to reconcile after a
        failed metadata update or an external spec evolution.
        ICEBERG only, and requires the Spark engine; from a pure Python
        environment this raises, evolve the spec from a Spark job or
        notebook instead.
        HUDI cannot evolve partitions (they are physical directories) and
        DELTA clustering changes go through
        [`FeatureGroup.update_clustering`][hsfs.feature_group.FeatureGroup.update_clustering].

        Example:
            ```python
            fg.update_partition_spec(add=["hour(ts)"], remove=["day(ts)"])
            ```

        Parameters:
            add: Transform expressions to add to the spec.
            remove: Transform expressions to remove from the spec.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format is not ICEBERG or Spark is not available.
        """
        self._feature_group_engine._update_partition_spec(self, add, remove)
        return self

    @public
    def update_clustering(self, columns: list[str]) -> FeatureGroup:
        """Change the Delta liquid clustering columns of the feature group.

        Runs `ALTER TABLE ... CLUSTER BY (...)`: new writes cluster on the
        new columns, and existing data is reclustered by
        [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize]
        with `full=True`.
        DELTA only, and requires the Spark engine; from a pure Python
        environment this raises, change the clustering from a Spark job or
        notebook instead.

        Example:
            ```python
            fg.update_clustering(["ts", "customer_id"])
            fg.optimize(full=True)
            ```

        Parameters:
            columns: The new clustering columns, at most 4.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format is not DELTA or Spark is not available.
        """
        self._feature_group_engine._update_clustering(self, columns)
        return self

    @public
    def disable_clustering(self) -> FeatureGroup:
        """Disable Delta liquid clustering on the feature group.

        Runs `ALTER TABLE ... CLUSTER BY NONE`: new writes are no longer
        clustered; existing data keeps its layout.
        DELTA only, and requires the Spark engine; from a pure Python
        environment this raises.

        Returns:
            The updated feature group object.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the format is not DELTA or Spark is not available.
        """
        self._feature_group_engine._update_clustering(self, None)
        return self

    @public
    def as_of(
        self,
        wallclock_time: str | int | datetime | date | None = None,
        exclude_until: str | int | datetime | date | None = None,
    ) -> query.Query:
        """Get Query object to retrieve all features of the group at a point in the past.

        Warning: Pyspark/Spark Only
            Apache HUDI exclusively supports Time Travel and Incremental Query via Spark Context

        This method selects all features in the feature group and returns a Query object at the specified point in time.
        Optionally, commits before a specified point in time can be excluded from the query.
        The Query can then either be read into a Dataframe or used further to perform joins or construct a training dataset.

        Example: Reading features at a specific point in time
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            # get data at a specific point in time and show it
            fg.as_of("2020-10-20 07:34:11").read().show()
            ```

        Example: Reading commits incrementally between specified points in time
            ```python
            fg.as_of("2020-10-20 07:34:11", exclude_until="2020-10-19 07:34:11").read().show()
            ```

        The first parameter is inclusive while the latter is exclusive.
        That means, in order to query a single commit, you need to query that commit time and exclude everything just before the commit.

        Example: Reading only the changes from a single commit
            ```python
            fg.as_of("2020-10-20 07:31:38", exclude_until="2020-10-20 07:31:37").read().show()
            ```

        When no wallclock_time is given, the latest state of features is returned. Optionally, commits before a specified point in time can still be excluded.

        Example: Reading the latest state of features, excluding commits before a specified point in time
            ```python
            fg.as_of(None, exclude_until="2020-10-20 07:31:38").read().show()
            ```

        Note that the interval will be applied to all joins in the query.
        If you want to query different intervals for different feature groups in the query, you have to apply them in a nested fashion:

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg1 = fs.get_or_create_feature_group(...)
            fg2 = fs.get_or_create_feature_group(...)

            fg1.select_all().as_of("2020-10-20", exclude_until="2020-10-19")
                .join(fg2.select_all().as_of("2020-10-20", exclude_until="2020-10-19"))
            ```

        If instead you apply another `as_of` selection after the join, all joined feature groups will be queried with this interval:

        Example:
            ```python
            fg1.select_all().as_of("2020-10-20", exclude_until="2020-10-19")  # as_of is not applied
                .join(fg2.select_all().as_of("2020-10-20", exclude_until="2020-10-15"))  # as_of is not applied
                .as_of("2020-10-20", exclude_until="2020-10-19")
            ```

        Warning:
            This function only works for feature groups with time_travel_format='HUDI'.

        Warning:
            Excluding commits via exclude_until is only possible within the range of the Hudi active timeline.
            By default, Hudi keeps the last 20 to 30 commits in the active timeline.
            If you need to keep a longer active timeline, you can overwrite the options: `hoodie.keep.min.commits` and `hoodie.keep.max.commits` when calling the `insert()` method.

        Parameters:
            wallclock_time:
                Read data as of this point in time.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, or `%Y-%m-%d %H:%M:%S`.
            exclude_until:
                Exclude commits until this point in time.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, or `%Y-%m-%d %H:%M:%S`.

        Returns:
            The query object with the applied time travel condition.
        """
        return self.select_all().as_of(
            wallclock_time=wallclock_time, exclude_until=exclude_until
        )

    @public
    def get_statistics_by_commit_window(
        self,
        from_commit_time: str | int | datetime | date | None = None,
        to_commit_time: str | int | datetime | date | None = None,
        feature_names: list[str] | None = None,
    ) -> Statistics | list[Statistics] | None:
        """Returns the statistics computed on a specific commit window for this feature group.

        If time travel is not enabled, it raises an exception.

        If `from_commit_time` is `None`, the commit window starts from the first commit.
        If `to_commit_time` is `None`, the commit window ends at the last commit.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...
            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)
            fg_statistics = fg.get_statistics_by_commit_window(from_commit_time=None, to_commit_time=None)
            ```

        Parameters:
            from_commit_time:
                Date and time of the first commit of the window.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
            to_commit_time:
                Date and time of the last commit of the window.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.
            feature_names: List of feature names of which statistics are retrieved.

        Returns:
            Statistics object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if not self._is_time_travel_enabled():
            raise ValueError("Time travel is not enabled for this feature group")
        return self._statistics_engine._get_by_time_window(
            self,
            start_commit_time=from_commit_time,
            end_commit_time=to_commit_time,
            feature_names=feature_names,
        )

    @public
    def compute_statistics(
        self, wallclock_time: str | int | datetime | date | None = None
    ) -> None:
        """Recompute the statistics for the feature group and save them to the feature store.

        Statistics are only computed for data in the offline storage of the feature group.

        Parameters:
            wallclock_time:
                If specified will recompute statistics on feature group as of specific point in time.
                If not specified then will compute statistics as of most recent time of this feature group.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, or `%Y-%m-%d %H:%M:%S.%f`.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the feature group has no data in the offline storage at that time.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if self.statistics_config.enabled and (
            self._is_time_travel_enabled() or wallclock_time is not None
        ):
            # Retrieve fg commit id related to this wall clock time and recompute statistics. It will throw
            # exception if its not time travel enabled feature group.
            # Without a wallclock time this is the latest commit, whatever the client's clock and time zone.
            commit_details = self._feature_group_engine._commit_details(
                self, wallclock_time, 1
            )
            if not commit_details:
                raise FeatureStoreException(
                    f"Feature group {self.name} version {self.version} has no data in the offline storage"
                    + (f" at {wallclock_time}" if wallclock_time is not None else "")
                    + ", so there are no statistics to compute. "
                    "Insert data, or wait for the offline materialization job to finish."
                )
            fg_commit_id = list(commit_details.keys())[0]
            registered_stats = self.get_statistics_by_commit_window(
                to_commit_time=fg_commit_id
            )
            if registered_stats is not None and self._are_statistics_missing(
                registered_stats
            ):
                registered_stats = None
            # Don't read the dataframe here, to avoid triggering a read operation
            # for the Python engine. The Python engine is going to setup a Spark Job
            # to update the statistics.
            return (
                registered_stats
                or self._statistics_engine._compute_and_save_statistics(
                    self,
                    feature_group_commit_id=fg_commit_id,
                )
            )
        return super().compute_statistics()

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any] | list[dict[str, Any]]
    ) -> FeatureGroup | list[FeatureGroup]:
        json_decamelized = humps.decamelize(json_dict)
        if isinstance(json_decamelized, dict):
            if "type" in json_decamelized:
                json_decamelized["stream"] = (
                    json_decamelized["type"] == "streamFeatureGroupDTO"
                )
            _ = json_decamelized.pop("type", None)
            json_decamelized.pop("validation_type", None)
            if "embedding_index" in json_decamelized:
                json_decamelized["embedding_index"] = EmbeddingIndex.from_response_json(
                    json_decamelized["embedding_index"]
                )
            if "tags" in json_decamelized and json_decamelized["tags"]:
                json_decamelized["tags"] = tag.Tag.from_response_json(
                    json_decamelized["tags"]
                )
            if "transformation_functions" in json_decamelized:
                transformation_functions = json_decamelized["transformation_functions"]
                json_decamelized["transformation_functions"] = [
                    TransformationFunction.from_response_json(
                        {
                            **transformation_function,
                            "transformation_type": TransformationType.ON_DEMAND,
                        }
                    )
                    for transformation_function in transformation_functions
                ]
            if isinstance(json_dict, dict) and "sinkJob" in json_dict:
                json_decamelized["sink_job"] = job.Job.from_response_json(
                    json_dict["sinkJob"]
                )
            return cls(**json_decamelized)
        for raw_fg, fg in zip(json_dict, json_decamelized, strict=False):
            if "type" in fg:
                fg["stream"] = fg["type"] == "streamFeatureGroupDTO"
            _ = fg.pop("type", None)
            fg.pop("validation_type", None)
            if "embedding_index" in fg:
                fg["embedding_index"] = EmbeddingIndex.from_response_json(
                    fg["embedding_index"]
                )
            if "transformation_functions" in fg:
                transformation_functions = fg["transformation_functions"]
                fg["transformation_functions"] = [
                    TransformationFunction.from_response_json(
                        {
                            **transformation_function,
                            "transformation_type": TransformationType.ON_DEMAND,
                        }
                    )
                    for transformation_function in transformation_functions
                ]
            if "sinkJob" in raw_fg:
                fg["sink_job"] = job.Job.from_response_json(raw_fg["sinkJob"])
        return [cls(**fg) for fg in json_decamelized]

    def update_from_response_json(self, json_dict: dict[str, Any]) -> FeatureGroup:
        json_decamelized = humps.decamelize(json_dict)
        json_decamelized["stream"] = json_decamelized["type"] == "streamFeatureGroupDTO"
        _ = json_decamelized.pop("type")
        if "embedding_index" in json_decamelized:
            json_decamelized["embedding_index"] = EmbeddingIndex.from_response_json(
                json_decamelized["embedding_index"]
            )
        if "transformation_functions" in json_decamelized:
            transformation_functions = json_decamelized["transformation_functions"]
            json_decamelized["transformation_functions"] = [
                TransformationFunction.from_response_json(
                    {
                        **transformation_function,
                        "transformation_type": TransformationType.ON_DEMAND,
                    }
                )
                for transformation_function in transformation_functions
            ]
        if "sinkJob" in json_dict:
            json_decamelized["sink_job"] = job.Job.from_response_json(
                json_dict["sinkJob"]
            )
        self.__init__(**json_decamelized)
        return self

    def json(self) -> str:
        """Get specific Feature Group metadata in json format.

        Example:
            ```python
            fg.json()
            ```

        Returns:
            A JSON string with all metadata of the feature group.
        """
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self) -> dict[str, Any]:
        """Get structured info about specific Feature Group in python dictionary format.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            fg.to_dict()
            ```

        Returns:
            A dictionary with all metadata of the feature group.
        """
        fg_meta_dict = {
            "id": self._id,
            "name": self._name,
            "version": self._version,
            "description": self._description,
            "onlineEnabled": self._online_enabled,
            "timeTravelFormat": self._time_travel_format,
            "features": self._features,
            "featurestoreId": self._feature_store_id,
            "type": (
                "cachedFeaturegroupDTO" if not self._stream else "streamFeatureGroupDTO"
            ),
            "statisticsConfig": self._statistics_config,
            "eventTime": self.event_time,
            "expectationSuite": self._expectation_suite,
            "parents": self._parents,
            "topicName": self.topic_name,
            "notificationTopicName": self.notification_topic_name,
            "deprecated": self.deprecated,
            "transformationFunctions": [
                tf.to_dict() for tf in self._transformation_functions
            ],
            "ttl": self.ttl,
            "ttlEnabled": self._ttl_enabled,
            "sinkEnabled": self._sink_enabled,
            "onlinePartitionColumns": self._online_partition_columns,
            "partitionKey": self._partition_key,
        }
        # None means unset; [] is the explicit clear sentinel used by the
        # layout evolution APIs, so both fields serialize when not None.
        if self._partitioned_by is not None:
            fg_meta_dict["partitionedBy"] = list(self._partitioned_by)
        if self._zorder_by:
            fg_meta_dict["zorderBy"] = list(self._zorder_by)
        if self._clustered_by is not None:
            fg_meta_dict["clusteredBy"] = list(self._clustered_by)
        if self._bucket_index:
            fg_meta_dict["bucketIndex"] = {
                "field": self._bucket_index["field"],
                "numBuckets": self._bucket_index["num_buckets"],
            }
            if self._bucket_index.get("engine"):
                fg_meta_dict["bucketIndex"]["engine"] = self._bucket_index["engine"]
        if self._sort_order:
            fg_meta_dict["sortOrder"] = list(self._sort_order)
        if self.data_source:
            fg_meta_dict["dataSource"] = self.data_source.to_dict()
        if self._online_config:
            fg_meta_dict["onlineConfig"] = self._online_config.to_dict()
        if self.embedding_index:
            fg_meta_dict["embeddingIndex"] = self.embedding_index.to_dict()
        if self._stream:
            fg_meta_dict["deltaStreamerJobConf"] = self._deltastreamer_jobconf
        tags_dict = tag.Tag._tags_to_dict(self._tags)
        if tags_dict:
            fg_meta_dict["tags"] = tags_dict
        return fg_meta_dict

    def _get_table_name(self) -> str:
        return self.feature_store_name + "." + self.get_fg_name()

    def _is_time_travel_enabled(self) -> bool:
        """Whether time-travel is enabled or not."""
        return (
            self._time_travel_format is not None
            and self._time_travel_format.upper() != "NONE"
        )

    @public
    def execute_odts(
        self,
        data: pd.DataFrame | pl.DataFrame | dict[str, Any],
        online: bool | None = None,
        transformation_context: dict[str, Any] | list[dict[str, Any]] = None,
        request_parameters: dict[str, Any] | list[dict[str, Any]] = None,
        n_processes: int | None = None,
    ) -> list[dict[str, Any]] | pd.DataFrame:
        """Apply on-demand transformations attached to the feature group on the provided data.

        This method allows you to test on-demand transformation functions locally.
        It executes all on-demand transformations(ODTs) attached to the feature group on the input data.

        !!! example "Testing on-demand transformations"
            ```python
            # Define and attach an on-demand transformation
            @udf(return_type=float)
            def compute_ratio(amount, quantity):
                return amount / quantity

            fg = fs.get_or_create_feature_group(name="transactions",
                                                version=1,
                                                primary_key=["pk"],
                                                transformation_functions=[compute_ratio("amount", "quantity")])

            # Test with a DataFrame (offline mode)
            test_df = pd.DataFrame({
                "amount": [100.0, 200.0, 300.0],
                "quantity": [2, 4, 5]
            })
            result_df = fg.execute_odts(test_df)

            # Test with a dictionary (online inference simulation)
            test_dict = {"amount": 100.0, "quantity": 2}
            result_dict = fg.execute_odts(test_dict, online=True)
            ```

        Parameters:
            data: Input data to apply transformations to.
                This can be a dataframe or a dictionary.
            online: Whether to apply transformations in online mode (single values) or offline mode (batch/vectorized).
                Defaults to offline mode.
            transformation_context: A dictionary mapping variable names to objects that provide contextual information to the transformation function at runtime.
                The `context` variables must be defined as parameters in the transformation function for these to be accessible during execution.
                For batch processing with different contexts per row, provide a list of dictionaries.
            request_parameters: Request parameters passed to the transformation functions.
                For batch processing with different parameters per row, provide a list of dictionaries.
                These parameters take **highest priority** when resolving feature values: if a key exists in both `request_parameters` and the input data, the value from `request_parameters` is used.
            n_processes: Number of worker processes for executing transformation functions.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.
                In the Spark engine the transformations are pushed down to Spark and this parameter is ignored.

        Returns:
            The transformed data in the same format as the input:
                - `pd.DataFrame` if input was a DataFrame
                - `dict[str, Any]` if input was a dictionary
        """
        if self.transformation_functions:
            data = self._feature_group_engine._apply_on_demand_transformations(
                execution_graph=self._transformation_function_execution_dag,
                data=data,
                online=online,
                transformation_context=transformation_context,
                request_parameters=request_parameters,
                n_processes=n_processes,
            )
        else:
            _logger.info(
                "No on-demand transformation functions attached to the feature group, no transformations applied."
            )
        return data

    @public
    @property
    def id(self) -> int | None:
        """Feature group id."""
        return self._id

    @public
    @property
    def description(self) -> str | None:
        """Description of the feature group contents."""
        return self._description

    @public
    @property
    def time_travel_format(self) -> str | None:
        """Setting of the feature group time travel format."""
        return self._time_travel_format

    @public
    @property
    def partition_key(self) -> list[str]:
        """List of features building the partition key, in partition nesting order, outermost first."""
        return self._partition_key

    @public
    @property
    def partitioned_by(self) -> list[str] | None:
        """Partition transform expressions of the feature group, or None.

        Each element is one transform, e.g. `"day(ts)"`, `"bucket(16,id)"`.
        The list is a native partition specification: an Iceberg
        `PartitionSpec` (hidden partitioning) or Hudi materialized identity
        and grain partition columns.
        Returns a fresh copy of the ordered expression list; `None` when the
        feature group was not created with `partitioned_by`.
        """
        return list(self._partitioned_by) if self._partitioned_by else None

    @public
    @property
    def zorder_by(self) -> list[str] | None:
        """Columns the offline data is z-ordered by, or None.

        On ICEBERG the z-order rewrite runs through
        [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize];
        on HUDI it is applied by inline clustering on writes.
        Returns a fresh copy of the column list; `None` when the feature
        group was not created with `zorder_by`.
        """
        return list(self._zorder_by) if self._zorder_by else None

    @public
    @property
    def clustered_by(self) -> list[str] | None:
        """Delta liquid clustering columns of the feature group, or None.

        Clustered feature groups are writable by Spark only: liquid
        clustering uses Delta writer table features that delta-rs does not
        support.
        Returns a fresh copy of the column list; `None` when the feature
        group was not created with `clustered_by`.
        """
        return list(self._clustered_by) if self._clustered_by else None

    @public
    @property
    def bucket_index(self) -> dict[str, Any] | None:
        """Hudi bucket index configuration of the feature group, or None.

        A dict with `field` (a primary key column), `num_buckets`, and
        optionally `engine` (`"simple"`, the only supported engine); the
        write path injects the corresponding `hoodie.bucket.index.*`
        options.
        Returns a fresh copy; `None` when the feature group was not created
        with `bucket_index`.
        """
        return dict(self._bucket_index) if self._bucket_index else None

    @public
    @property
    def sort_order(self) -> list[str] | None:
        """Persistent Iceberg write sort order of the feature group, or None.

        Each element is canonical `"col asc nulls first"` /
        `"col desc nulls last"`; new writes are range-distributed and sorted
        on these fields, and
        [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize]
        with `strategy="sort"` rewrites existing files to the order.
        Returns a fresh copy; `None` when the feature group was not created
        with `sort_order`.
        """
        return list(self._sort_order) if self._sort_order else None

    @public
    @property
    def online_partition_columns(self) -> bool:
        """Whether `partitioned_by` columns are also written to the online store.

        Only meaningful on HUDI, the one format whose `partitioned_by`
        creates synthetic grain columns; the other formats add no columns.
        Defaults to `False`: the derived columns live only in the offline
        storage and the online ingestion path filters them out.
        """
        return self._online_partition_columns

    @public
    @property
    def hudi_precombine_key(self) -> str | None:
        """Feature name that is the hudi precombine key."""
        return self._hudi_precombine_key

    @public
    @property
    def feature_store_name(self) -> str | None:
        """Name of the feature store in which the feature group is located."""
        return self._feature_store_name

    @public
    @property
    def creator(self) -> user.User | None:
        """Username of the creator."""
        return self._creator

    @public
    @property
    def created(self) -> str | None:
        """Timestamp when the feature group was created."""
        return self._created

    @public
    @property
    def stream(self) -> bool:
        """Whether to enable real time stream writing capabilities."""
        return self._stream

    @public
    @property
    def parents(self) -> list[explicit_provenance.Links]:
        """Parent feature groups as origin of the data in the current feature group.

        This is part of explicit provenance.
        """
        return self._parents

    @public
    @property
    def materialization_job(self) -> Job | None:
        """Get the Job object reference for the materialization job for this Feature Group."""
        if self._materialization_job is not None:
            return self._materialization_job
        _feature_group_name = util._feature_group_name(self)
        job_suffix_list = ["materialization", "backfill"]
        for job_suffix in job_suffix_list:
            job_name = f"{_feature_group_name}_offline_fg_{job_suffix}"
            for _ in range(3):  # retry starting job
                try:
                    self._materialization_job = job_api.JobApi().get(job_name)
                    return self._materialization_job
                except RestAPIError as e:
                    if e.response.status_code == 404:
                        if e.response.json().get("errorCode", "") == 130009:
                            break  # no need to retry, since no such job exists
                        time.sleep(1)  # backoff and then retry
                        continue
                    raise e
        raise FeatureStoreException("No materialization job was found")

    @public
    @property
    def statistics(self) -> Statistics:
        """Get the latest computed statistics for the whole feature group."""
        if self._is_time_travel_enabled():
            # retrieve the latests statistics computed on the whole Feature Group, including all the commits.
            now = util._convert_event_time_to_timestamp(datetime.now())
            return self._statistics_engine._get_by_time_window(
                self,
                start_commit_time=None,
                end_commit_time=now,
            )
        return super().statistics

    @public
    @property
    def transformation_functions(
        self,
    ) -> list[TransformationFunction]:
        """Get transformation functions."""
        return self._transformation_functions

    @description.setter
    def description(self, new_description: str | None) -> None:
        self._description = new_description

    @time_travel_format.setter
    def time_travel_format(self, new_time_travel_format: str | None) -> None:
        self._time_travel_format = new_time_travel_format

    @partition_key.setter
    def partition_key(self, new_partition_key: list[str]) -> None:
        self._partition_key = [
            util._autofix_feature_name(pk, warn=True) for pk in new_partition_key
        ]

    @hudi_precombine_key.setter
    def hudi_precombine_key(self, hudi_precombine_key: str) -> None:
        self._hudi_precombine_key = util._autofix_feature_name(
            hudi_precombine_key, warn=True
        )

    @stream.setter
    def stream(self, stream: bool) -> None:
        self._stream = stream

    @parents.setter
    def parents(self, new_parents: explicit_provenance.Links) -> None:
        self._parents = new_parents

    @transformation_functions.setter
    def transformation_functions(
        self,
        transformation_functions: list[TransformationFunction],
    ) -> None:
        self._transformation_functions = transformation_functions
        # Rebuild the execution DAG so downstream consumers see a consistent
        # topological order; a cyclic configuration is rejected here.
        self._transformation_function_execution_dag = (
            transformation_execution_dag.TransformationExecutionDAG(
                transformation_functions,
                schema_feature_names={
                    feat.name for feat in self._features if not feat.on_demand
                }
                if self._features
                else None,
                feature_types=self._feature_types(),
            )
            if transformation_functions
            else None
        )

    @public
    @property
    def offline_backfill_every_hr(self) -> int | str | None:
        """On Feature Group creation, used to set scheduled run of the materialisation job."""
        if self.id:
            job = self.materialization_job
            if job.job_schedule:
                print(
                    "You can checkout the full job schedule for the materialization job using `.materialization_job.job_schedule`"
                )
                return job.job_schedule.cron_expression
            warnings.warn(
                "No schedule found for the materialization job. Use `job = fg.materialization_job` "
                "to get the full job object and edit the schedule",
                stacklevel=1,
            )
            return None
        return self._offline_backfill_every_hr

    @offline_backfill_every_hr.setter
    def offline_backfill_every_hr(
        self, new_offline_backfill_every_hr: int | str | None
    ) -> None:
        if self.id:
            raise FeatureStoreException(
                "This property is read-only for existing Feature Groups. "
                "Use `job = fg.materialization_job` to get the full job object and edit the schedule"
            )
        self._offline_backfill_every_hr = new_offline_backfill_every_hr

    @public
    @property
    def sink_enabled(self) -> bool:
        """Get whether sink is enabled for this feature group."""
        return self._sink_enabled

    @public
    @property
    def sink_job(self) -> job.Job | MultiTableIngestionJob | None:
        """Return the sink job created for this feature group, if any.

        A feature group attached to a shared multi-table ingestion job holds that job's builder here, a [`MultiTableIngestionJob`][hsfs.core.multi_table_ingestion.MultiTableIngestionJob], also after the group is saved.
        The job on the server is what [`MultiTableIngestionJob.save`][hsfs.core.multi_table_ingestion.MultiTableIngestionJob.save] returns.
        """
        return self._sink_job

    @public
    @property
    def sink_job_conf(self) -> SinkJobConfiguration:
        """Sink job configuration object defining the settings for sink job of the feature group."""
        return self._sink_job_conf

    @sink_job_conf.setter
    def sink_job_conf(
        self, sink_job_conf: SinkJobConfiguration | dict[str, Any] | None
    ):
        if isinstance(sink_job_conf, SinkJobConfiguration):
            self._sink_job_conf = sink_job_conf
        elif isinstance(sink_job_conf, dict):
            self._sink_job_conf = SinkJobConfiguration(**sink_job_conf)
        elif sink_job_conf is None:
            self._sink_job_conf = SinkJobConfiguration()
        else:
            raise TypeError(
                f"The argument `sink_job_conf` has to be of type `SinkJobConfiguration` or `dict`, or be `None`, but is of type: `{type(sink_job_conf)}`"
            )


@public
@typechecked
class ExternalFeatureGroup(FeatureGroupBase):
    """A feature group that references data stored outside Hopsworks."""

    EXTERNAL_FEATURE_GROUP = "ON_DEMAND_FEATURE_GROUP"
    ENTITY_TYPE = "featuregroups"

    def __init__(
        self,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        name: str | None = None,
        version: int | None = None,
        description: str | None = None,
        primary_key: list[str] | None = None,
        foreign_key: list[str] | None = None,
        featurestore_id: int | None = None,
        featurestore_name: str | None = None,
        created: str | None = None,
        creator: dict[str, Any] | None = None,
        id: int | None = None,
        features: list[dict[str, Any]] | list[feature.Feature] | None = None,
        location: str | None = None,
        statistics_config: StatisticsConfig | dict[str, Any] | None = None,
        event_time: str | None = None,
        expectation_suite: (
            hsfs.expectation_suite.ExpectationSuite
            | great_expectations.core.ExpectationSuite
            | dict[str, Any]
            | None
        ) = None,
        online_enabled: bool = False,
        href: str | None = None,
        online_topic_name: str | None = None,
        topic_name: str | None = None,
        notification_topic_name: str | None = None,
        spine: bool = False,
        deprecated: bool = False,
        embedding_index: EmbeddingIndex | None = None,
        online_config: OnlineConfig | dict[str, Any] | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        ttl: float | timedelta | None = None,
        ttl_enabled: bool | None = None,
        online_disk: bool | None = None,
        missing_mandatory_tags: list[dict[str, Any]] | None = None,
        data_source_access: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(
            name,
            version,
            featurestore_id,
            location,
            event_time=event_time,
            online_enabled=online_enabled,
            id=id,
            embedding_index=embedding_index,
            expectation_suite=expectation_suite,
            online_topic_name=online_topic_name,
            topic_name=topic_name,
            notification_topic_name=notification_topic_name,
            deprecated=deprecated,
            online_config=online_config,
            data_source=data_source,
            ttl=ttl,
            ttl_enabled=ttl_enabled,
            online_disk=online_disk,
            missing_mandatory_tags=missing_mandatory_tags,
        )

        self._feature_store_name = featurestore_name
        self._description = description
        self._created = created
        self._creator = user.User.from_response_json(creator)
        self._data_format = data_format.upper() if data_format else None
        self._data_source_access = data_source_access

        self._features = [
            feature.Feature.from_response_json(feat) if isinstance(feat, dict) else feat
            for feat in (features or [])
        ]

        self._feature_group_engine: external_feature_group_engine.ExternalFeatureGroupEngine = external_feature_group_engine.ExternalFeatureGroupEngine(
            featurestore_id
        )

        if self._id:
            # Got from Hopsworks, deserialize features and storage connector.
            # self._features is already deserialized above (defaults to []).
            self.primary_key = (
                [feat.name for feat in self._features if feat.primary is True]
                if self._features
                else []
            )
            self.foreign_key = (
                [feat.name for feat in self._features if feat.foreign is True]
                if self._features
                else []
            )
            self.statistics_config = statistics_config

            self._options = (
                {option["name"]: option["value"] for option in options}
                if options
                else None
            )
        else:
            self.primary_key = primary_key
            self.foreign_key = foreign_key
            self.statistics_config = statistics_config
            self._options = options or {}

        self._vector_db_client: VectorDbClient | None = None
        self._href: str | None = href

    @public
    def save(self) -> None:
        """Persist the metadata for this external feature group.

        Without calling this method, your feature group will only exist
        in your Python Kernel, but not in Hopsworks.

        ```python
        query = "SELECT * FROM sales"

        fg = feature_store.create_external_feature_group(name="sales",
            version=1,
            description="Physical shop sales features",
            data_source=ds,
            primary_key=['ss_store_sk'],
            event_time='sale_date'
        )

        fg.save()
        ```
        """
        self._feature_group_engine._save(self)

        if self.statistics_config.enabled:
            self._statistics_engine._compute_and_save_statistics(self)

    @public
    def insert(
        self,
        features: (
            pd.DataFrame
            | TypeVar("pyspark.sql.DataFrame")
            | TypeVar("pyspark.RDD")
            | np.ndarray
            | list[list]
        ),
        write_options: dict[str, Any] | None = None,
        validation_options: dict[str, Any] | None = None,
        wait: bool = False,
    ) -> tuple[None, great_expectations.core.ExpectationSuiteValidationResult | None]:
        """Insert the dataframe feature values ONLY in the online feature store.

        External Feature Groups contains metadata about feature data in an external storage system.
        External storage system are usually offline, meaning feature values cannot be retrieved in real-time.
        In order to use the feature values for real-time use-cases, you can insert them in Hopsoworks Online Feature Store via this method.

        The Online Feature Store has a single-entry per primary key value, meaining that providing a new value with for a given primary key will overwrite the existing value.
        No record of the previous value is kept.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the External Feature Group instance
            fg = fs.get_feature_group(name="external_sales_records", version=1)

            # get the feature values, e.g reading from csv files in a S3 bucket
            feature_values = ...

            # insert the feature values in the online feature store
            fg.insert(feature_values)
            ```

        Note:
            Data Validation via Great Expectation is supported if you have attached an expectation suite to your External Feature Group.
            However, as opposed to regular Feature Groups, this can lead to discrepancies between the data in the external storage system and the online feature store.

        Parameters:
            features: Features to be saved.
            write_options:
                Additional write options as key-value pairs.

                When using the `python` engine, write_options can contain the following entries:

                - key `wait_for_job` and value `True` or `False` to configure whether or not to the insert call should return only after the Hopsworks Job has finished.
                  By default it waits.
                - key `wait_for_online_ingestion` and value `True` or `False` to configure whether or not to the save call should return only after the Hopsworks online ingestion has finished.
                  By default it does not wait.
                - key `online_ingestion_options` and value a dict to configure online ingestion behaviour.
                  Supported keys:
                    - `timeout`: seconds to wait for online ingestion completion, default `60`, set to `0` for indefinite.
                      Applies only when `wait_for_online_ingestion` is `True` or the `wait` parameter is `True`.
                    - `period`: polling interval in seconds, default `1`.
                      Applies only when `wait_for_online_ingestion` is `True` or the `wait` parameter is `True`.
                    - `upsert_if_newer`: `True` or `False` to only update a row if the new value is newer than the existing one, defaults to `False`.
                    - `mark_online_rows`: `True` or `False` to filter rows for online ingestion based on event time and primary key deduplication, defaults to `True`.
                    - `disable_online_ingestion_count`: `True` or `False` to disable sending the total number of entries to the online ingestion tracking system, defaults to `False`.
                      When `True`, no batch size is known to the ingestion tracker so `wait_for_online_ingestion` will wait until `timeout` is reached.
                      Combining it with `timeout` `0` waits forever, since neither the entry count nor the timeout can end the wait.
                - key `kafka_producer_config` and value an object of type [properties](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.htmln) used to configure the Kafka client.
                  To optimize for throughput in high latency connection consider changing [producer properties](https://docs.confluent.io/cloud/current/client-apps/optimizing/throughput.html#producer).
                - key `internal_kafka` and value `True` or `False` in case you established connectivity from you Python environment to the internal advertised listeners of the Hopsworks Kafka Cluster.
                  Defaults to `False` and will use external listeners when connecting from outside of Hopsworks.

            validation_options:
                Additional validation options as key-value pairs.

                - key `run_validation` boolean value, set to `False` to skip validation temporarily on ingestion.
                - key `save_report` boolean value, set to `False` to skip upload of the validation report to Hopsworks.
                - key `ge_validate_kwargs` a dictionary containing kwargs for the validate method of Great Expectations.
                - key `fetch_expectation_suite` a boolean value, by default `True`, to control whether the expectation suite of the feature group should be fetched before every insert.
            wait:
                Wait for job and online ingestion to finish before returning.
                Shortcut for write_options `{"wait_for_job": False, "wait_for_online_ingestion": False}`.

        Returns:
            The validation report if validation is enabled.

        Raises:
            hopsworks.client.exceptions.RestAPIError: e.g., fail to create feature group, dataframe schema does not match existing feature group schema, etc.
            hopsworks.client.exceptions.DataValidationException:
                If data validation fails and the expectation suite `validation_ingestion_policy` is set to `STRICT`.
                Data is NOT ingested.
        """
        feature_dataframe = engine._get_instance()._convert_to_default_dataframe(
            features
        )

        if validation_options is None:
            validation_options = {}
        if write_options is None:
            write_options = {}
        if "wait_for_job" not in write_options:
            write_options["wait_for_job"] = wait
        if "wait_for_online_ingestion" not in write_options:
            write_options["wait_for_online_ingestion"] = wait

        job, ge_report = self._feature_group_engine._insert(
            self,
            feature_dataframe=feature_dataframe,
            write_options=write_options,
            validation_options={"save_report": True, **validation_options},
        )

        if self.statistics_config.enabled:
            warnings.warn(
                (
                    f"Statistics are not computed for insertion to online enabled external feature group `{self._name}`, with version"
                    f" `{self._version}`. Call `compute_statistics` explicitly to compute statistics over the data in the external storage system."
                ),
                util.StorageWarning,
                stacklevel=1,
            )

        return (
            job,
            ge_report.to_ge_type() if ge_report is not None else None,
        )

    def _maybe_read_unity_catalog_via_spark(
        self, *, force_vended: bool = False
    ) -> Any | None:
        """Return a Spark DataFrame for UC-backed external FGs, or None.

        Returns None for any FG that isn't a UC external FG so the caller
        can fall through to the standard Query path.
        On Databricks-hosted Spark (auto-detected) routes to native
        `spark.read.table()`; otherwise delegates to the connector, which
        gets a bearer from Hopsworks and calls Databricks directly for
        vended S3 temp-credentials.
        `force_vended=True` skips the Databricks detection.
        """
        from hsfs import storage_connector as storage_connector_mod

        ds = getattr(self, "_data_source", None) or getattr(self, "data_source", None)
        connector = getattr(ds, "_storage_connector", None) if ds is not None else None
        if (
            connector is None
            or getattr(connector, "type", None)
            != storage_connector_mod.StorageConnector.UNITY_CATALOG
        ):
            return None

        spark = engine._get_instance()._spark_session
        return connector.read(
            spark,
            catalog=ds.database,
            schema=ds.group,
            table=ds.table,
            force_vended=force_vended,
        )

    @public
    def read(
        self,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
        online: bool = False,
        read_options: dict[str, Any] | None = None,
        start_time: str | int | datetime | date | None = None,
        end_time: str | int | datetime | date | None = None,
        limit: int | None = None,
        *,
        force_vended: bool = False,
        all_rows: bool | None = None,
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | pl.DataFrame
        | np.ndarray
    ):
        """Get the feature group as a DataFrame.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            df = fg.read()
            ```

        Example: Reading with time-based filtering on event_time:
            ```python
            fg = fs.get_or_create_feature_group(...)
            # Using strings
            fg.read(start_time="2024-01-01", end_time="2024-01-31")
            # Using datetime objects
            from datetime import datetime
            fg.read(start_time=datetime(2024, 1, 1), end_time=datetime(2024, 1, 31))
            # Reading data from yesterday to now
            from datetime import datetime, timedelta
            fg.read(start_time=datetime.now() - timedelta(days=1), end_time=datetime.now())
            ```

        Example: Incremental feature pipeline — let the scheduler supply the window.
            When the Hopsworks scheduler fires a job, it injects `HOPS_START_TIME`
            and `HOPS_END_TIME` env vars describing the data interval the run
            should process. If `start_time` / `end_time` are not passed to `read`,
            these env vars are used as defaults.

            ```python
            # No explicit time args — falls back to HOPS_START_TIME / HOPS_END_TIME
            # (scheduler-supplied) if set, otherwise reads the whole feature group.
            fg.read()
            ```

        Example: Read the whole feature group in a scheduled or backfill job
            ```python
            # Reads every row, even when HOPS_START_TIME or HOPS_END_TIME is set.
            fg.read(all_rows=True)
            ```

        Warning: Engine Support
            **Spark only**

            Reading an External Feature Group directly into a Pandas Dataframe using Python/Pandas as Engine is not supported, however, you can use the Query API to create Feature Views/Training Data containing External Feature Groups.

        Parameters:
            dataframe_type:
                The type of the returned dataframe.
                By default, maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.
            online: If `True` read from online feature store.
            read_options: Additional options as key/value pairs to pass to the spark engine.
            start_time:
                Inclusive lower bound on the `event_time` column (`event_time >= start_time`).
                If not provided, defaults to the `HOPS_START_TIME` environment variable when set (scheduler-supplied data-interval start), unless `all_rows` is `True`.
                An explicit value always takes precedence.
                Can be a `datetime`, `date`, Unix timestamp (int), pandas `Timestamp`, or a string formatted as
                `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, `%Y-%m-%d %H:%M:%S.%f`,
                or ISO-8601 UTC `%Y-%m-%dT%H:%M:%S.%fZ` (e.g. `2026-01-01T00:00:00.000000Z`).
                Scheduler-injected `HOPS_START_TIME` / `HOPS_END_TIME` use the ISO-8601 form.
            end_time:
                Exclusive upper bound on the `event_time` column (`event_time < end_time`). Combined
                with the inclusive `start_time`, back-to-back scheduled windows partition the
                timeline — events at the boundary are read exactly once and never dropped.
                If not provided, defaults to the `HOPS_END_TIME` environment variable when set (scheduler-supplied data-interval end), unless `all_rows` is `True`.
                An explicit value always takes precedence.
                Can be a `datetime`, `date`, Unix timestamp (int), pandas `Timestamp`, or a string formatted as
                `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`, `%Y-%m-%d %H:%M:%S.%f`,
                or ISO-8601 UTC `%Y-%m-%dT%H:%M:%S.%fZ` (e.g. `2026-01-01T00:00:00.000000Z`).
                Scheduler-injected `HOPS_START_TIME` / `HOPS_END_TIME` use the ISO-8601 form.
            limit:
                The most rows to read; `None` reads them all.
            force_vended:
                For Unity Catalog-backed external feature groups read with Spark: skip the
                Databricks-runtime auto-detection and always resolve vended S3 credentials
                via Hopsworks instead of falling through to `spark.read.table()`.
                Use when the Databricks cluster's identity lacks UC grants the connector's
                service principal has, or to force the Hopsworks read path in tests.
                Ignored for non-UC feature groups and for non-Spark dataframe types.
            all_rows:
                Whether to skip the scheduler's event-time window.
                `True` ignores both `HOPS_START_TIME` and `HOPS_END_TIME`, whether one or both are set; it cannot be combined with `start_time` or `end_time`.
                `False` fills each bound not passed as `start_time` or `end_time` from its environment variable.
                Left unset, it acts as `True` when neither environment variable is set and as `False` when either is, and an explicit `start_time` or `end_time` still applies.
                `limit` still applies when `all_rows` is `True`.
                An online read of a feature group with an embedding index is a single vector database search, so without `limit` it returns at most the index's maximum result size.

        Returns:
            A dataframe in the requested format containing the feature group data.
            Possible types are Spark DataFrame, Pandas DataFrame, NumPy ndarray, or Python list.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If trying to read an external feature group directly in.
            hopsworks.client.exceptions.FeatureStoreException: If start_time or end_time is specified but no event_time column is defined for the feature group.
            hopsworks.client.exceptions.FeatureStoreException: If all_rows is True and start_time or end_time is specified.
        """
        if all_rows and (start_time is not None or end_time is not None):
            raise FeatureStoreException(
                "Cannot use all_rows=True together with start_time/end_time. "
                "all_rows=True reads the feature group without an event_time window, "
                "while start_time/end_time set one."
            )
        # Fall back to scheduler-injected HOPS_START_TIME / HOPS_END_TIME env vars when
        # the caller didn't supply explicit values. Explicit args always win. If the FG
        # has no event_time column there is nothing to filter on, so the env vars must
        # stay a no-op rather than be promoted into args that then trip the no-event_time
        # guard below.
        if not all_rows and self.event_time is not None:
            start_time, end_time = util._apply_scheduler_time_defaults(
                start_time, end_time
            )

        # Unity Catalog external FG + spark engine: short-circuit through
        # the FG-level spark-options resolver. The standard Query path
        # can't read UC tables (no Spark UC adapter in the Hopsworks
        # cluster's Spark); the resolver vends short-lived S3 credentials
        # and we read the underlying Delta files directly.
        if (
            dataframe_type in ("default", "spark")
            and engine._get_type().startswith("spark")
            and not online
            and start_time is None
            and end_time is None
        ):
            uc_df = self._maybe_read_unity_catalog_via_spark(force_vended=force_vended)
            if uc_df is not None:
                return uc_df if limit is None else uc_df.limit(limit)

        if (
            engine._get_type() == "python"
            and not online
            and not engine._get_instance()._is_flyingduck_query_supported(
                self.select_all()
            )
        ):
            raise FeatureStoreException(
                "Reading an External Feature Group directly into a Pandas Dataframe using "
                "Python/Pandas as Engine from the external storage system "
                "is not supported, however, if the feature group is online enabled, you can read "
                "from online storage or you can use the "
                "Query API to create Feature Views/Training Data containing External "
                "Feature Groups."
            )

        if (start_time is not None or end_time is not None) and self.event_time is None:
            raise FeatureStoreException(
                "Cannot filter by start_time/end_time: no event_time column is defined "
                "for this feature group. Set event_time when creating the feature group "
                "to enable time-based filtering."
            )

        engine._get_instance()._set_job_group(
            "Fetching Feature group",
            f"Getting feature group: {self._name} from the featurestore {self._feature_store_name}",
        )

        query = self.select_all()

        if start_time is not None or end_time is not None:
            event_time_feature = self.get_feature(self.event_time)
            time_filter = util._build_time_filter(
                event_time_feature, start_time, end_time
            )
            query = query.filter(time_filter)

        if limit is not None:
            query = query.limit(limit)
        return query.read(
            dataframe_type=dataframe_type,
            online=online,
            read_options=read_options or {},
        )

    @public
    def show(self, n: int, online: bool = False) -> list[list[Any]]:
        """Show the first `n` rows of the feature group.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the Feature Group instance
            fg = fs.get_or_create_feature_group(...)

            # make a query and show top 5 rows
            fg.select(['date','weekly_sales','is_holiday']).show(5)
            ```

        Parameters:
            n: Number of rows to show.
            online: If `True` read from online feature store.

        Returns:
            A list of rows, where each row is represented as a list of feature values.
        """
        engine._get_instance()._set_job_group(
            "Fetching Feature group",
            f"Getting feature group: {self._name} from the featurestore {self._feature_store_name}",
        )
        return self.select_all().show(n, online)

    @public
    def find_neighbors(
        self,
        embedding: list[int | float],
        col: str | None = None,
        k: int | None = 10,
        filter: Filter | Logic | None = None,
        options: dict | None = None,
        *,
        ef_search: int | None = None,
        max_distance: float | None = None,
        min_score: float | None = None,
        rescore: bool | None = None,
        oversample_factor: float | None = None,
        exact: bool = False,
    ) -> list[tuple[float, list[Any]]]:
        """Finds the nearest neighbors for a given embedding in the vector database.

        If `filter` is specified, or if embedding feature is stored in default project index, the number of results returned may be less than k.
        Try using a large value of k and extract the top k items from the results if needed.

        Parameters:
            embedding:
                The target embedding for which neighbors are to be found.
                For a `byte` embedding feature, integers from -128 to 127; for a `binary` one, its bits packed 8 to each such integer.
            col:
                The column name used to compute similarity score.
                Required only if there are multiple embeddings.
            k: The number of nearest neighbors to retrieve.
            filter: A filter expression to restrict the search space.
                Build it from features read by name, as in `fg["subject"] == "physics"`.
                `fg.subject` is the feature group's own attribute when a feature shares its name, and comparing that gives a `bool`, which is refused.
            options:
                The options used for the request to the vector database.
                The keys are attribute values of the `hsfs.core.opensearch.OpensearchRequestOption` class.
            ef_search:
                How many candidates the approximate search keeps while walking the HNSW graph; higher finds more of the true nearest neighbors and is slower.
                It replaces, for this search, the `ef_search` the embedding feature was created with, or OpenSearch's default of 100.
            max_distance:
                Return the neighbors within this distance instead of the `k` nearest, still at most `k` of them.
                With `exact=True` they are every row within it; the approximate search can miss rows its graph walk does not reach, and OpenSearch runs it only on vectors compressed at most `2x` (not `on_disk`).
                The distance is OpenSearch's: the squared L2 distance for `L2`, one minus the cosine similarity for `COSINE`, the negated dot product for `DOT_PRODUCT`, and the number of differing bits for `HAMMING`.
                For `L2` and `HAMMING` it is the score this method returns.
                OpenSearch takes no bound on a binary embedding feature unless `exact` is set.
            min_score:
                Return the neighbors whose OpenSearch k-NN score is at least this value instead of the `k` nearest, still at most `k` of them, with the same limits as `max_distance`.
                Pass either `max_distance` or `min_score`.
            rescore:
                Whether to rescore the candidates of a compressed embedding feature with its full-precision vectors.
                OpenSearch rescores `on_disk` features by default; `False` skips it for speed.
                It applies to the `k` nearest and cannot be combined with `max_distance` or `min_score`.
            oversample_factor:
                Rescore this many times `k` candidates of a compressed embedding feature, to find more of the true nearest neighbors.
                It cannot be combined with `max_distance` or `min_score`.
            exact:
                Score every row that passes `filter` instead of searching the HNSW graph.
                It returns the true nearest neighbors, which makes it the reference for the recall of the approximate search, and it is faster when `filter` leaves few rows.
                It cannot be combined with `ef_search`, `rescore` or `oversample_factor`.
                It needs every shard of the index, and raises when one is unavailable rather than answering from the rest.

        Returns:
            A list of tuples representing the nearest neighbors.
            Each tuple contains: `(The similarity score, A list of feature values)`.
            The score is `1 / OpenSearch score - 1`, so smaller is nearer, and is the squared distance for `L2`.
            A neighbor with an OpenSearch score of 0, such as a vector opposite to the query under `COSINE`, gets `math.inf`.

        Example:
            ```
            embedding_index = EmbeddingIndex()
            embedding_index.add_embedding(name="user_vector", dimension=3)
            fg = fs.create_feature_group(
                        name='air_quality',
                        embedding_index = embedding_index,
                        version=1,
                        primary_key=['id1'],
                        online_enabled=True,
                    )
            fg.insert(data)
            fg.find_neighbors(
                [0.1, 0.2, 0.3],
                k=5,
            )

            # apply filter
            fg.find_neighbors(
                [0.1, 0.2, 0.3],
                k=5,
                filter=(fg.id1 > 10) & (fg.id1 < 30)
            )
            # trade speed for recall, or bound the distance instead of taking the k nearest
            fg.find_neighbors([0.1, 0.2, 0.3], k=5, ef_search=200)
            fg.find_neighbors([0.1, 0.2, 0.3], k=100, max_distance=0.5)
            ```
        """
        if self._vector_db_client is None and self._embedding_index:
            self._vector_db_client = VectorDbClient(self.select_all())
        results = self._vector_db_client._find_neighbors(
            embedding,
            feature=(self.__getattr__(col) if col else None),
            k=k,
            filter=filter,
            options=options,
            ef_search=ef_search,
            max_distance=max_distance,
            min_score=min_score,
            rescore=rescore,
            oversample_factor=oversample_factor,
            exact=exact,
        )
        return [
            (result[0], VectorDbClient._row(result[1], self.columns))
            for result in results
        ]

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any]
    ) -> ExternalFeatureGroup | list[ExternalFeatureGroup]:
        json_decamelized = humps.decamelize(json_dict)
        if isinstance(json_decamelized, dict):
            _ = json_decamelized.pop("type", None)
            if "embedding_index" in json_decamelized:
                json_decamelized["embedding_index"] = EmbeddingIndex.from_response_json(
                    json_decamelized["embedding_index"]
                )
            return cls(**json_decamelized)
        for fg in json_decamelized:
            _ = fg.pop("type", None)
            if "embedding_index" in fg:
                fg["embedding_index"] = EmbeddingIndex.from_response_json(
                    fg["embedding_index"]
                )
        return [cls(**fg) for fg in json_decamelized]

    def update_from_response_json(
        self, json_dict: dict[str, Any]
    ) -> ExternalFeatureGroup:
        json_decamelized = humps.decamelize(json_dict)
        if "type" in json_decamelized:
            _ = json_decamelized.pop("type")
        if "embedding_index" in json_decamelized:
            json_decamelized["embedding_index"] = EmbeddingIndex.from_response_json(
                json_decamelized["embedding_index"]
            )
        self.__init__(**json_decamelized)
        return self

    def json(self) -> str:
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self) -> dict[str, Any]:
        fg_meta_dict = {
            "id": self._id,
            "name": self._name,
            "description": self._description,
            "version": self._version,
            "features": self._features,
            "featurestoreId": self._feature_store_id,
            "dataFormat": self._data_format,
            "options": (
                [{"name": k, "value": v} for k, v in self._options.items()]
                if self._options
                else None
            ),
            "type": "onDemandFeaturegroupDTO",
            "statisticsConfig": self._statistics_config,
            "eventTime": self._event_time,
            "expectationSuite": self._expectation_suite,
            "onlineEnabled": self._online_enabled,
            "spine": False,
            "topicName": self.topic_name,
            "notificationTopicName": self.notification_topic_name,
            "deprecated": self.deprecated,
            "ttl": self.ttl,
            "ttlEnabled": self._ttl_enabled,
        }
        if self.data_source:
            fg_meta_dict["dataSource"] = self.data_source.to_dict()
        if self._online_config:
            fg_meta_dict["onlineConfig"] = self._online_config.to_dict()
        if self.embedding_index:
            fg_meta_dict["embeddingIndex"] = self.embedding_index
        return fg_meta_dict

    @public
    @property
    def id(self) -> int | None:
        """ID of the feature group, set by backend."""
        return self._id

    @public
    @property
    def description(self) -> str | None:
        """Description of the feature group, as it appears in the UI."""
        return self._description

    @public
    @property
    def data_format(self) -> str | None:
        # TODO: Add docstring
        return self._data_format

    @public
    @property
    def options(self) -> dict[str, Any] | None:
        # TODO: Add docstring
        return self._options

    @public
    @property
    def creator(self) -> user.User | None:
        """User who created the feature group."""
        return self._creator

    @public
    @property
    def created(self) -> str | None:
        # TODO: Add docstring
        return self._created

    @description.setter
    def description(self, new_description: str | None) -> None:
        self._description = new_description

    @public
    @property
    def feature_store_name(self) -> str | None:
        """Name of the feature store in which the feature group is located."""
        return self._feature_store_name

    @public
    @property
    def data_source_access(self) -> dict[str, Any] | None:
        """Whether you can read the table behind this feature group with your own credentials.

        Set only for feature groups mounted from a data source with provided credentials; `None` otherwise.
        Carries `status` (`PENDING`, `OK`, `NO_CREDENTIALS`, `INVALID_CREDENTIALS`, `NO_ACCESS` or `ERROR`), `error_code`, `message` and `checked_at`.
        The state informs you and does not gate reads: a read in `NO_ACCESS` still goes to the source and fails there.
        """
        return self._data_source_access

    @public
    def test_data_source_access(self) -> dict[str, Any]:
        """Check now whether your credentials can read the table behind this feature group.

        The check runs synchronously as you, with a limit of one row, and may take up to a minute.
        For a data source with provided credentials the result is stored and shown in the catalog; for one with shared credentials the shared credentials are tested and nothing is stored.
        Add your credentials with `set_credentials()` on the data source first when the state is `NO_CREDENTIALS`.

        Example:
            ```python
            fg = fs.get_feature_group("sales_external", version=1)
            access = fg.test_data_source_access()
            if access["status"] != "OK":
                print(access["status"], access["message"])
            ```

        Returns:
            The access state: `status`, `error_code`, `message` and `checked_at`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._data_source_access = humps.decamelize(
            self._feature_group_engine._test_data_source_access(self)
        )
        return self._data_source_access


@public
@typechecked
class SpineGroup(FeatureGroupBase):
    """A dataframe of labels or entities, joined point-in-time with a feature view's features.

    Warning: Deprecated
        Superseded by the `spine_df` argument on `FeatureView.get_batch_data` and on every
        training-data method. `spine_df` anchors an existing feature view on rows you supply,
        so nothing has to be decided when the view is created; a spine group has to be chosen
        up front and cannot be added to a view afterwards. Create these with
        `FeatureStore.get_or_create_spine_group`, which carries the same deprecation.

    The metadata is stored in the feature store, the rows are not: the dataframe lives on the
    object and is supplied again on every read through `spine=`.
    """

    SPINE_GROUP = "ON_DEMAND_FEATURE_GROUP"
    ENTITY_TYPE = "featuregroups"

    def __init__(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] = None,
        name: str | None = None,
        version: int | None = None,
        description: str | None = None,
        primary_key: list[str] | None = None,
        featurestore_id: int | None = None,
        featurestore_name: str | None = None,
        created: str | None = None,
        creator: dict[str, Any] | None = None,
        id: int | None = None,
        features: list[feature.Feature | dict[str, Any]] | None = None,
        location: str | None = None,
        statistics_config: StatisticsConfig | None = None,
        event_time: str | None = None,
        expectation_suite: (
            hsfs.expectation_suite.ExpectationSuite
            | great_expectations.core.ExpectationSuite
            | None
        ) = None,
        # spine groups are online enabled by default such that feature_view.get_feature_vector can be used
        online_enabled: bool = True,
        href: str | None = None,
        online_topic_name: str | None = None,
        topic_name: str | None = None,
        spine: bool = True,
        dataframe: str | None = None,
        deprecated: bool = False,
        online_config: OnlineConfig | dict[str, Any] | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        online_disk: bool | None = None,
        missing_mandatory_tags: list[dict[str, Any]] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(
            name,
            version,
            featurestore_id,
            location,
            event_time=event_time,
            online_enabled=online_enabled,
            id=id,
            expectation_suite=expectation_suite,
            online_topic_name=online_topic_name,
            topic_name=topic_name,
            deprecated=deprecated,
            online_config=online_config,
            data_source=data_source,
            online_disk=online_disk,
            missing_mandatory_tags=missing_mandatory_tags,
        )

        self._feature_store_name = featurestore_name
        self._description = description
        self._created = created
        self._creator = user.User.from_response_json(creator)

        self._features = [
            feature.Feature.from_response_json(feat) if isinstance(feat, dict) else feat
            for feat in (features or [])
        ]

        self._feature_group_engine: spine_group_engine.SpineGroupEngine = (
            spine_group_engine.SpineGroupEngine(featurestore_id)
        )
        self._statistics_config = None

        if self._id:
            # Got from Hopsworks, deserialize features and storage connector
            self._features = (
                [
                    (
                        feature.Feature.from_response_json(feat)
                        if isinstance(feat, dict)
                        else feat
                    )
                    for feat in features
                ]
                if features
                else None
            )
            self.primary_key = (
                [feat.name for feat in self._features if feat.primary is True]
                if self._features
                else []
            )
        else:
            self.primary_key = primary_key
            self._features = features

        self._href = href

        # has to happen last -> features and id are needed for schema verification
        # use setter to convert to default dataframe type for engine
        self.dataframe = dataframe

    def _save(self) -> SpineGroup:
        """Persist the metadata for this spine group.

        Without calling this method, your feature group will only exist
        in your Python Kernel, but not in Hopsworks.

        ```python
        query = "SELECT * FROM sales"

        fg = feature_store.create_spine_group(name="sales",
            version=1,
            description="Physical shop sales features",
            primary_key=['ss_store_sk'],
            event_time='sale_date',
            dataframe=df,
        )

        fg._save()
        ```
        """
        self._feature_group_engine._save(self)
        return self

    @public
    @property
    def dataframe(
        self,
    ) -> pd.DataFrame | TypeVar("pyspark.sql.DataFrame") | None:
        """Spine dataframe with primary key, event time and label column to use for point in time join when fetching features."""
        return self._dataframe

    @dataframe.setter
    def dataframe(
        self,
        dataframe: (
            pd.DataFrame
            | pl.DataFrame
            | np.ndarray
            | TypeVar("pyspark.sql.DataFrame")
            | TypeVar("pyspark.RDD")
            | None
        ),
    ) -> None:
        """Update the spine dataframe contained in the spine group.

        Parameters:
            dataframe: The new spine dataframe to assign.
        """
        if dataframe is None:
            warnings.warn(
                "Spine group dataframe is not set, use `spine_fg.dataframe = df` to set it"
                " before attempting to use it as a basis to join features. The dataframe will not"
                " be saved to Hopsworks when registering the spine group with `save` method.",
                UserWarning,
                stacklevel=1,
            )
            self._dataframe = (
                None  # if metadata fetched from backend the dataframe is not set
            )
        else:
            self._dataframe = engine._get_instance()._convert_to_default_dataframe(
                dataframe
            )

        # in fs query the features are not sent, so then don't do validation
        if (
            self._id is not None
            and self._dataframe is not None
            and self._features is not None
        ):
            dataframe_features = engine._get_instance()._parse_schema_feature_group(
                self._dataframe
            )
            self._feature_group_engine._verify_schema_compatibility(
                self._features, dataframe_features
            )

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any]
    ) -> SpineGroup | list[SpineGroup]:
        json_decamelized = humps.decamelize(json_dict)
        if isinstance(json_decamelized, dict):
            _ = json_decamelized.pop("type", None)
            return cls(**json_decamelized)
        for fg in json_decamelized:
            _ = fg.pop("type", None)
        return [cls(**fg) for fg in json_decamelized]

    def update_from_response_json(self, json_dict: dict[str, Any]) -> SpineGroup:
        json_decamelized = humps.decamelize(json_dict)
        if "type" in json_decamelized:
            _ = json_decamelized.pop("type")
        self.__init__(**json_decamelized)
        return self

    def json(self) -> str:
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self._id,
            "name": self._name,
            "description": self._description,
            "version": self._version,
            "features": self._features,
            "featurestoreId": self._feature_store_id,
            "type": "onDemandFeaturegroupDTO",
            "statisticsConfig": self._statistics_config,
            "eventTime": self._event_time,
            "spine": True,
            "topicName": self.topic_name,
            "deprecated": self.deprecated,
            "onlineEnabled": self._online_enabled,
        }
