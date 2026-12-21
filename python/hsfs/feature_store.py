#
#   Copyright 2020 Logical Clocks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in
#   writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
from __future__ import annotations

import warnings
from typing import TYPE_CHECKING, Any, Literal, TypeVar

import humps
from hopsworks_apigen import deprecated, public
from hopsworks_common.core.sink_job_configuration import SinkJobConfiguration
from hsfs import (
    expectation_suite,
    feature,
    feature_group,
    feature_view,
    storage_connector,
    tag,
    training_dataset,
    usage,
    util,
)
from hsfs.client.exceptions import FeatureStoreException
from hsfs.core import (
    data_source as ds,
)
from hsfs.core import (
    feature_group_api,
    feature_group_engine,
    feature_view_engine,
    keywords_api,
    search_api,
    storage_connector_api,
    training_dataset_api,
    transformation_function_engine,
)
from hsfs.core.chart import Chart
from hsfs.core.chart_api import ChartApi
from hsfs.core.dashboard import Dashboard
from hsfs.core.dashboard_api import DashboardApi
from hsfs.core.job import Job
from hsfs.decorators import typechecked
from hsfs.transformation_function import TransformationFunction


if TYPE_CHECKING:
    from hopsworks_common.core.constants import HAS_NUMPY, HAS_POLARS

    if HAS_NUMPY:
        import numpy as np
    if HAS_POLARS:
        import polars as pl

    import datetime
    from datetime import timedelta

    import pandas as pd
    from hsfs.constructor.query import Query
    from hsfs.core.multi_table_ingestion import MultiTableIngestionJob
    from hsfs.embedding import EmbeddingIndex
    from hsfs.hopsworks_udf import HopsworksUdf
    from hsfs.online_config import OnlineConfig
    from hsfs.statistics_config import StatisticsConfig


@public
@typechecked
class FeatureStore:
    """Feature Store class used to manage feature store entities, like feature groups and feature views."""

    DEFAULT_VERSION = 1

    def __init__(
        self,
        featurestore_id: int,
        featurestore_name: str,
        created: str | datetime.datetime,
        project_name: str,
        project_id: int,
        offline_featurestore_name: str,
        online_enabled: bool,
        num_feature_groups: int | None = None,
        num_training_datasets: int | None = None,
        num_storage_connectors: int | None = None,
        num_feature_views: int | None = None,
        online_featurestore_name: str | None = None,
        online_featurestore_size: int | None = None,
        **kwargs,
    ) -> None:
        self._id = featurestore_id
        self._name = featurestore_name
        self._created = created
        self._project_name = project_name
        self._project_id = project_id
        self._online_feature_store_name = online_featurestore_name
        self._online_feature_store_size = online_featurestore_size
        self._offline_feature_store_name = offline_featurestore_name
        self._online_enabled = online_enabled
        self._num_feature_groups = num_feature_groups
        self._num_training_datasets = num_training_datasets
        self._num_storage_connectors = num_storage_connectors
        self._num_feature_views = num_feature_views

        self._feature_group_api: feature_group_api.FeatureGroupApi = (
            feature_group_api.FeatureGroupApi()
        )
        self._storage_connector_api: storage_connector_api.StorageConnectorApi = (
            storage_connector_api.StorageConnectorApi()
        )
        self._training_dataset_api: training_dataset_api.TrainingDatasetApi = (
            training_dataset_api.TrainingDatasetApi(self._id)
        )

        self._feature_group_engine: feature_group_engine.FeatureGroupEngine = (
            feature_group_engine.FeatureGroupEngine(self._id)
        )

        self._transformation_function_engine: transformation_function_engine.TransformationFunctionEngine = transformation_function_engine.TransformationFunctionEngine(
            self._id
        )
        self._feature_view_engine: feature_view_engine.FeatureViewEngine = (
            feature_view_engine.FeatureViewEngine(self._id)
        )
        self._search_api: search_api.SearchApi = search_api.SearchApi()

    @classmethod
    def from_response_json(cls, json_dict: dict[str, Any]) -> FeatureStore:
        json_decamelized = humps.decamelize(json_dict)
        # fields below are removed from 3.4. remove them for backward compatibility.
        json_decamelized.pop("hdfs_store_path", None)
        json_decamelized.pop("featurestore_description", None)
        json_decamelized.pop("inode_id", None)
        return cls(**json_decamelized)

    @public
    def get_feature_group(
        self, name: str, version: int = None
    ) -> (
        feature_group.FeatureGroup
        | feature_group.ExternalFeatureGroup
        | feature_group.SpineGroup
    ):
        """Get a feature group entity from the feature store.

        Getting a feature group from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame or use the `Query`-API to perform joins between feature groups.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            fg = fs.get_feature_group(
                    name="electricity_prices",
                    version=1,
                )
            ```

        Parameters:
            name: Name of the feature group to get.
            version: Version of the feature group to retrieve, defaults to `None` and will return the `version=1`.

        Returns:
            The feature group metadata object, or `None` if it does not exist in any store accessible to the project.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
            hopsworks.client.exceptions.FeatureStoreException: If the feature group is not in this store but exists in a store shared with the project; the message names the store to call `get_feature_store(name=...)` on.
        """
        if version is None:
            warnings.warn(
                f"No version provided for getting feature group `{name}`, defaulting to `{self.DEFAULT_VERSION}`.",
                util.VersionWarning,
                stacklevel=1,
            )
            version = self.DEFAULT_VERSION
        feature_group_object = self._get_feature_group_in_store(name, version)
        if feature_group_object is not None:
            return feature_group_object

        # Not in this store. The same feature group may live in a store shared
        # with the project (the UI lists those too); returning a silent ``None``
        # there sends callers straight into an AttributeError on ``.read()``.
        # Point them at the right store instead. Best-effort: any failure in the
        # cross-store probe falls back to the documented ``None`` return.
        shared_store = self._find_in_shared_stores(name, version)
        if shared_store is not None:
            raise FeatureStoreException(
                f"Feature group `{name}` (version {version}) is not in feature "
                f"store `{self.name}`, but exists in shared store "
                f"`{shared_store}`. Get it with "
                f"`project.get_feature_store(name='{shared_store}')"
                f".get_feature_group('{name}', version={version})`."
            )
        return None

    def _get_feature_group_in_store(
        self, name: str, version: int
    ) -> (
        feature_group.FeatureGroup
        | feature_group.ExternalFeatureGroup
        | feature_group.SpineGroup
        | None
    ):
        """Get this store's version without searching stores shared with the project."""
        feature_group_object = self._feature_group_api._get(self.id, name, version)
        if feature_group_object:
            feature_group_object.feature_store = self
            util._check_missing_mandatory_tags(
                feature_group_object.missing_mandatory_tags
            )
            return feature_group_object

        return None

    def _find_in_shared_stores(self, name: str, version: int) -> str | None:
        """Return the name of an accessible shared store holding ``name``.

        ``None`` when not found. Best-effort: any failure yields ``None`` so the
        caller keeps its documented return-``None`` contract for an absent group.
        """
        try:
            from hsfs.core.feature_store_api import FeatureStoreApi

            for store in FeatureStoreApi()._get_all():
                if getattr(store, "id", None) == self.id:
                    continue
                if self._feature_group_api._get(store.id, name, version):
                    return store.name
        except Exception:  # noqa: BLE001 - hint is best-effort, never fatal
            return None
        return None

    @public
    def get_feature_groups(
        self, name: str | None = None
    ) -> list[
        feature_group.FeatureGroup
        | feature_group.ExternalFeatureGroup
        | feature_group.SpineGroup
    ]:
        """Get all feature groups from the feature store, or all versions of a feature group specified by its name.

        Getting a feature group from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame or use the `Query`-API to perform joins between feature groups.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # retrieve all versions of electricity_prices feature group
            fgs_list = fs.get_feature_groups(
                    name="electricity_prices"
                )
            ```

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # retrieve all feature groups available in the feature store
            fgs_list = fs.get_feature_groups()
            ```

        Parameters:
            name: Name of the feature group to get the versions of; by default it is `None` and all feature groups are returned.

        Returns:
            List of feature group metadata objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if name:
            feature_group_object = self._feature_group_api._get(self.id, name, None)
        else:
            feature_group_object = self._feature_group_api._get_all(self.id)
        for fg_object in feature_group_object:
            fg_object.feature_store = self
        return feature_group_object

    @public
    @usage._method_logger
    def get_on_demand_feature_group(
        self, name: str, version: int = None
    ) -> feature_group.ExternalFeatureGroup:
        """Get an external feature group entity from the feature store.

        Warning: Deprecated
            `get_on_demand_feature_group` method is deprecated.
            Use the `get_external_feature_group` method instead.

        Getting an external feature group from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame or use the `Query`-API to perform joins between feature groups.

        Parameters:
            name: Name of the external feature group to get.
            version: Version of the external feature group to retrieve, defaults to `None` and will return the `version=1`.

        Returns:
            The external feature group metadata object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self.get_external_feature_group(name, version)

    @public
    @usage._method_logger
    def get_external_feature_group(
        self, name: str, version: int = None
    ) -> feature_group.ExternalFeatureGroup:
        """Get an external feature group entity from the feature store.

        Getting an external feature group from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame or use the `Query`-API to perform joins between feature groups.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            external_fg = fs.get_external_feature_group("external_fg_test")
            ```

        Parameters:
            name: Name of the external feature group to get.
            version: Version of the external feature group to retrieve, by defaults to `None` and will return the `version=1`.

        Returns:
            The external feature group metadata object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if version is None:
            warnings.warn(
                f"No version provided for getting feature group `{name}`, defaulting to `{self.DEFAULT_VERSION}`.",
                util.VersionWarning,
                stacklevel=1,
            )
            version = self.DEFAULT_VERSION
        feature_group_object = self._feature_group_api._get(
            self.id,
            name,
            version,
        )
        if feature_group_object:
            feature_group_object.feature_store = self
            util._check_missing_mandatory_tags(
                feature_group_object.missing_mandatory_tags
            )
        return feature_group_object

    @public
    @usage._method_logger
    def get_on_demand_feature_groups(
        self, name: str
    ) -> list[feature_group.ExternalFeatureGroup]:
        """Get a list of all versions of an external feature group entity from the feature store.

        Warning: Deprecated
            `get_on_demand_feature_groups` method is deprecated.
            Use the `get_external_feature_groups` method instead.

        Getting an external feature group from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame or use the `Query`-API to perform joins between feature groups.

        Parameters:
            name: Name of the external feature group to get.

        Returns:
            List of external feature group metadata objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self.get_external_feature_groups(name)

    @public
    @usage._method_logger
    def get_external_feature_groups(
        self, name: str | None = None
    ) -> list[feature_group.ExternalFeatureGroup]:
        """Get a list of all external feature groups from the feature store, or all versions of an external feature group.

        Getting an external feature group from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame or use the `Query`-API to perform joins between feature groups.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            external_fgs_list = fs.get_external_feature_groups("external_fg_test")
            ```

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # retrieve all external feature groups available in the feature store
            external_fgs_list = fs.get_external_feature_groups()
            ```

        Parameters:
            name: Name of the external feature group to get the versions of; by default it is `None` and all external feature groups are returned.

        Returns:
            List of external feature group metadata objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        fgs = self.get_feature_groups(name)
        return [fg for fg in fgs if isinstance(fg, feature_group.ExternalFeatureGroup)]

    @public
    def get_training_dataset(
        self, name: str, version: int = None
    ) -> training_dataset.TrainingDataset:
        """Get a training dataset entity from the feature store.

        Warning: Deprecated
            `TrainingDataset` is deprecated, use `FeatureView` instead.
            You can still retrieve old training datasets using this method, but after upgrading the old training datasets will also be available under a Feature View with the same name and version.

            It is recommended to use this method only for old training datasets that have been created directly from Dataframes and not with Query objects.

        Getting a training dataset from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame.

        Parameters:
            name: Name of the training dataset to get.
            version: Version of the training dataset to retrieve, defaults to `None` and will return the `version=1`.

        Returns:
            The training dataset metadata object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if version is None:
            warnings.warn(
                f"No version provided for getting training dataset `{name}`, defaulting to `{self.DEFAULT_VERSION}`.",
                util.VersionWarning,
                stacklevel=1,
            )
            version = self.DEFAULT_VERSION
        training_dataset_object = self._training_dataset_api._get(name, version)
        if training_dataset_object:
            util._check_missing_mandatory_tags(
                training_dataset_object.missing_mandatory_tags
            )
        return training_dataset_object

    @public
    def get_training_datasets(
        self, name: str
    ) -> list[training_dataset.TrainingDataset]:
        """Get a list of all versions of a training dataset entity from the feature store.

        Warning: Deprecated
            `TrainingDataset` is deprecated, use `FeatureView` instead.

        Getting a training dataset from the Feature Store means getting its metadata handle so you can subsequently read the data into a Spark or Pandas DataFrame.

        Parameters:
            name: Name of the training dataset to get.

        Returns:
            List of training dataset metadata objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._training_dataset_api._get(name, None)

    @deprecated("hsfs.feature_store.FeatureStore.get_data_source")
    @public
    @usage._method_logger
    def get_storage_connector(self, name: str) -> storage_connector.StorageConnector:
        """Get a previously created storage connector from the feature store.

        Storage connectors encapsulate all information needed for the execution engine to read and write to specific storage.
        This storage can be S3, a JDBC compliant database or the distributed filesystem HOPSFS.

        If you want to connect to the online feature store, see the `get_online_storage_connector` method to get the JDBC connector for the Online Feature Store.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            sc = fs.get_storage_connector("demo_fs_meb10000_Training_Datasets")
            ```

        Parameters:
            name: Name of the storage connector to retrieve.

        Returns:
            Storage connector object.
        """
        return self.get_data_source(name).storage_connector

    @public
    @usage._method_logger
    def get_data_source(self, name: str) -> ds.DataSource:
        """Get a data source from the feature store.

        Data sources encapsulate all information needed for the execution engine
        to read and write to specific storage.

        If you want to connect to the online feature store, see the
        `get_online_data_source` method to get the JDBC connector for the Online
        Feature Store.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            data_source = fs.get_data_source("test_data_source")
            ```

        Parameters:
            name: Name of the data source to retrieve.

        Returns:
            `DataSource`. Data source object.
        """
        connector = self._storage_connector_api._get(
            self._id, name, with_mandatory_tags=True
        )
        if connector is not None:
            util._check_missing_mandatory_tags(connector.missing_mandatory_tags)
        return ds.DataSource(storage_connector=connector)

    @public
    @usage._method_logger
    def create_data_source(
        self,
        connector: storage_connector.StorageConnector,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
    ) -> ds.DataSource:
        """Create a new data source in the feature store from a storage connector.

        The connector is persisted to the backend and the resulting
        `DataSource` wrapping it is returned.

        Example:
            ```python
            import hopsworks
            from hsfs.storage_connector import S3Connector

            project = hopsworks.login()
            fs = project.get_feature_store()

            sc = S3Connector(
                id=None,
                name="my_s3_connector",
                featurestore_id=fs.id,
                bucket="my-bucket",
                region="eu-north-1",
            )
            data_source = fs.create_data_source(sc)
            ```

        Parameters:
            connector: Storage connector to persist and wrap as a data source.
            tags:
                Tags to attach to the data source as it is created, in the same request.
                Each tag names its tag schema and carries a value that the schema validates.
                Tags that are mandatory for data sources must be passed here, since the data source is not created without them.

        Returns:
            `DataSource`. Data source wrapping the created storage connector.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If `tags` are passed to a Hopsworks backend older than 5.3, which cannot store data source tags.
                Also if an S3 data source has an endpoint, which such a backend cannot store: the request is not sent, or, when the backend's version is unknown, the data source is stored without the endpoint and targets AWS S3.
            hopsworks.client.exceptions.RestAPIError: If a tag that is mandatory for data sources is missing from `tags`, if a tag value does not match its schema, or if the backend encounters another error when handling the request.
        """
        connector._featurestore_id = self._id
        saved = self._storage_connector_api._create(connector, tags)
        connector._check_stored(saved)
        return ds.DataSource(storage_connector=saved)

    @public
    @usage._method_logger
    def share(self, target_project: str | int) -> None:
        """Share this entire feature store with another project.

        After the share, members of ``target_project`` can read every
        feature group in this feature store (subject to per-feature-group
        permissions configured at share time on the backend).

        Requires the **Data Owner** role in the source project.

        Example:
            ```python
            project = hopsworks.login()
            fs = project.get_feature_store()
            fs.share("other_project")
            ```

        Parameters:
            target_project: Project name (preferred) or numeric id.

        Raises:
            PermissionError: If the caller lacks Data Owner in the source
                project.
            hopsworks.client.exceptions.RestAPIError: If the target project
                doesn't exist or the backend otherwise rejects the request.
        """
        from hsfs.core import share_api

        share_api.ShareApi()._share_feature_store(target_project)

    @public
    @usage._method_logger
    def shared_with(self) -> list[dict]:
        """List the projects this feature store has been shared with.

        Each entry has at least ``sharedWithProject`` (with ``name`` and
        ``id``), ``sharedBy``, ``sharedOn``, and ``sharedEntirely`` (true
        when the whole feature store was shared rather than an individual
        feature group).

        Example:
            ```python
            for share in fs.shared_with():
                print(share["sharedWithProject"]["name"], share["sharedOn"])
            ```

        Returns:
            A list of dicts as returned by the backend; empty when the
            feature store has not been shared.

        Raises:
            PermissionError: If the caller's role is Feature store restricted.
        """
        from hsfs.core import share_api

        return share_api.ShareApi()._list_feature_store_shares()

    @public
    @usage._method_logger
    def unshare(self, target_project: str | int) -> None:
        """Revoke a previously-granted feature-store-level share.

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

        share_api.ShareApi()._unshare_feature_store(target_project)

    @public
    def sql(
        self,
        query: str,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
        online: bool = False,
        read_options: dict | None = None,
    ) -> pd.DataFrame | pd.Series | np.ndarray | pl.DataFrame:
        """Execute SQL command on the offline or online feature store database.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # construct the query and show head rows
            query_res_head = fs.sql("SELECT * FROM `fg_1`").head()
            ```

        Parameters:
            query: The SQL query to execute.
            dataframe_type:
                The type of the returned dataframe.
                Defaults to `"default"`, which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.
            online: Set to true to execute the query against the online feature store.
            read_options:
                Additional options as key/value pairs to pass to the execution engine.

                For spark engine: Dictionary of read options for Spark.

                For python engine:
                If running queries on the online feature store, users can provide an entry `{'external': True}`, this instructs the library to use the `host` parameter in the [`hopsworks.login`][hopsworks.login] to establish the connection to the online feature store.
                If not set, or set to False, the online feature store storage connector is used which relies on the private ip.

        Returns:
            DataFrame depending on the chosen type.
        """
        return self._feature_group_engine._sql(
            query, self._name, dataframe_type, online, read_options or {}
        )

    @public
    @usage._method_logger
    def get_online_storage_connector(self) -> storage_connector.StorageConnector:
        """Get the storage connector for the Online Feature Store of the respective project's feature store.

        The returned storage connector depends on the project that you are connected to.

        !!! warning "Deprecated"
            `get_online_storage_connector` method is deprecated. Use `get_online_data_source` instead.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            online_storage_connector = fs.get_online_storage_connector()
            ```

        Returns:
            JDBC storage connector to the Online Feature Store.
        """
        return self.get_online_data_source().storage_connector

    @public
    @usage._method_logger
    def get_online_data_source(self) -> ds.DataSource:
        """Get the data source for the Online Feature Store of the respective project's feature store.

        The returned data source depends on the project that you are connected to.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            online_data_source = fs.get_online_data_source()
            ```

        Returns:
            `DataSource`. JDBC data source to the Online Feature Store.
        """
        return ds.DataSource(
            storage_connector=self._storage_connector_api._get_online_connector(
                self._id
            )
        )

    def _normalize_tags(
        self,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None,
    ) -> list[tag.Tag]:
        """Normalize tags input to a list of Tag objects.

        # Arguments
            tags: Tags in various formats (single Tag, dict, or list of Tags/dicts)

        # Returns
            `list[tag.Tag]`: List of Tag objects.
        """
        return tag.Tag._normalize(tags)

    @public
    @usage._method_logger
    def create_feature_group(
        self,
        name: str,
        version: int | None = None,
        description: str = "",
        online_enabled: bool = False,
        time_travel_format: str | None = None,
        partition_key: list[str] | None = None,
        primary_key: list[str] | None = None,
        foreign_key: list[str] | None = None,
        embedding_index: EmbeddingIndex | None = None,
        hudi_precombine_key: str | None = None,
        features: list[feature.Feature] | None = None,
        statistics_config: StatisticsConfig | bool | dict | None = None,
        event_time: str | None = None,
        stream: bool = False,
        expectation_suite: (
            expectation_suite.ExpectationSuite
            | TypeVar("great_expectations.core.ExpectationSuite")
            | None
        ) = None,
        parents: list[feature_group.FeatureGroup] | None = None,
        topic_name: str | None = None,
        notification_topic_name: str | None = None,
        transformation_functions: (
            list[TransformationFunction | HopsworksUdf] | None
        ) = None,
        online_config: OnlineConfig | dict[str, Any] | None = None,
        offline_backfill_every_hr: int | str | None = None,
        storage_connector: storage_connector.StorageConnector | dict[str, Any] = None,
        path: str | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        ttl: float | timedelta | None = None,
        ttl_enabled: bool | None = None,
        online_disk: bool | None = None,
        sink_enabled: bool | None = False,
        sink_job_conf: SinkJobConfiguration | dict[str, Any] | None = None,
        sink_job: Job | MultiTableIngestionJob | dict[str, Any] | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
        partitioned_by: list[str] | None = None,
        online_partition_columns: bool = False,
        zorder_by: list[str] | None = None,
        clustered_by: list[str] | None = None,
        bucket_index: dict[str, Any] | None = None,
        sort_order: list[str] | None = None,
    ) -> feature_group.FeatureGroup:
        """Create a feature group metadata object.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # define the on-demand transformation functions
            @udf(int)
            def plus_one(value):
                return value + 1

            @udf(int)
            def plus_two(value):
                return value + 2

            # construct list of "transformation functions" on features
            transformation_functions = [plus_one("feature1"), plus_two("feature2")]

            fg = fs.create_feature_group(
                name='air_quality',
                description='Air Quality characteristics of each day',
                version=1,
                primary_key=['city','date'],
                online_enabled=True,
                event_time='date',
                transformation_functions=transformation_functions,
                online_config={'online_comments': ['NDB_TABLE=READ_BACKUP=1']},
                online_disk=True,  # Online data will be stored on disk instead of in memory
                ttl=timedelta(days=7)  # features will be deleted after 7 days
            )
            ```

        Note: Lazy
            This method is lazy and does not persist any metadata or feature data in the feature store on its own.
            To persist the feature group and save feature data along the metadata in the feature store, call the `save()` method with a DataFrame.

        Parameters:
            name: Name of the feature group to create.
            version: Version of the feature group to create, defaults to `None` and will create the feature group with incremented version from the last version in the feature store.
            description: A string describing the contents of the feature group to improve discoverability for Data Scientists.
            online_enabled: Define whether the feature group should be made available also in the online feature store for low latency access.
            time_travel_format: Format used for time travel, either `"DELTA"`, `"HUDI"`, `"ICEBERG"`, or `None` to disable time travel; when left unset, the format of `data_source` is used if it specifies one, otherwise it falls back to `"DELTA"`.
            partition_key: A list of feature names to be used as partition key when writing the feature data to the offline storage, defaults to empty list `[]`.
                The list order is the partition nesting order, outermost first, and it is fixed once the feature group is created.
                For a feature group over an existing table, the list must match that table's partitioning, which it does not change.

                Info: Every writer must support the declared order, ~=5.4.0
                    A Python or Java client older than this, or a `spark-feature-pipeline` image that contains one, ignores the order of this list.
                    If such a writer creates the offline table, with the first write or with an overwrite, the data is partitioned in the order of the feature group's features instead.
                    Upgrade the clients that write to the feature group and the image that runs its materialization job before relying on the order.

            primary_key:
                A list of feature names to be used as primary key for the feature group.
                This primary key can be a composite key of multiple features and will be used as joining key, if not specified otherwise.
                Defaults to empty list `[]`, and the feature group won't have any primary key.
            foreign_key:
                A list of feature names to be used as foreign key for the feature group.
                Foreign key is referencing the primary key of another feature group and can be used as joining key.
                Defaults to empty list `[]`, and the feature group won't have any foreign key.
            embedding_index:
                [`EmbeddingIndex`][hsfs.embedding.EmbeddingIndex]. If an embedding index is provided, vector database is used as online feature store.
                This enables similarity search by using [`FeatureGroup.find_neighbors`][hsfs.feature_group.FeatureGroup.find_neighbors].
            hudi_precombine_key:
                A feature name to be used as a precombine key for the `"HUDI"` feature group.
                If feature group has time travel format `"HUDI"` and hudi precombine key was not specified then the first primary key of the feature group will be used as hudi precombine key.
            features:
                Optionally, define the schema of the feature group manually as a list of `Feature` objects.
                Defaults to empty list `[]` and will use the schema information of the DataFrame provided in the `save` method.
            statistics_config:
                A configuration object, or a dictionary with keys:

                - `enabled` to generally enable descriptive statistics computation for this feature group,
                - `correlations` to turn on feature correlation computation,
                - `histograms` to compute feature value frequencies, and
                - `exact_uniqueness` to compute uniqueness, distinctness and entropy.

                The values should be booleans indicating the setting.
                To fully turn off statistics computation pass `statistics_config=False`.
                By default, it computes only descriptive statistics.
            event_time:
                Optionally, provide the name of the feature containing the event time for the features in this feature group.
                If event_time is set the feature group can be used for point-in-time joins.

                Note: Event time data type restriction
                    The supported data types for the event time column are: `timestamp`, `date` and `bigint`.

            stream:
                Optionally, define whether the feature group should support real time stream writing capabilities.
                Stream enabled Feature Groups have unified single API for writing streaming features transparently to both online and offline store.
            expectation_suite:
                Optionally, attach an expectation suite to the feature group which dataframes should be validated against upon insertion.
            parents:
                Optionally, define the parents of this feature group as the origin where the data is coming from.
            topic_name:
                Optionally, define the name of the topic used for data ingestion.
                If left undefined it defaults to using project topic.
            notification_topic_name:
                Optionally, define the name of the topic used for sending notifications when entries are inserted or updated on the online feature store.
                If left undefined no notifications are sent.
            transformation_functions:
                On-demand transformation functions attached to the feature group.
                Each function should be defined using the hopsworks [`@udf`][hsfs.hopsworks_udf.udf] decorator.
                Transformation functions can be chained by passing the output of one function as input to another.
                Chained transformations are automatically organized into a DAG where independent transformations may run in parallel.
            online_config:
                Optionally, configure the underlying RonDB online table.
                Accepts an [`OnlineConfig`][hsfs.online_config.OnlineConfig] instance or a dictionary with snake_case keys (e.g. `{"primary_key_index_type": "HASH"}`).

                Recognized fields:

                - `online_comments`: List of RonDB `COMMENT` directives applied to the table (e.g. `NDB_TABLE=READ_BACKUP=1`).
                - `table_space`: Name of the RonDB tablespace for on-disk storage.
                  Overridden by `online_disk=True`.
                - `primary_key_index_type`: Primary key index shape — `"HASH"` (hash-only, fastest point lookups), `"ORDERED"` (hash + ordered indexes, supports both point lookups and range scans), or unset.
                  Left unset, a TTL-driven default is applied: `"HASH"` when TTL is disabled, hash + ordered when TTL is enabled so the TTL cleaner can range-scan by event time.
                  See [`OnlineConfig.primary_key_index_type`][hsfs.online_config.OnlineConfig.primary_key_index_type] for full per-value guidance.
                  Set at feature group creation time only — cannot be changed after the table exists.
            offline_backfill_every_hr:
                If specified, the materialization job will be scheduled to run periodically.
                The value can be either an integer representing the number of hours between each run or a string representing a cron expression.
                Set the value to None to avoid scheduling the materialization job.
                By default, no scheduling is done.
            storage_connector: The storage connector used to establish connectivity with the data source. **[DEPRECATED: Use `data_source` instead.]**
            path: The location within the scope of the storage connector, from where to read the data for the external feature group. **[DEPRECATED: Use `data_source` instead.]**
            data_source:
                The data source specifying the location of the data.
                Overrides the path and query arguments when specified.
            ttl:
                Optional time-to-live duration for features in this group.
                Can be specified as:

                - An integer or float representing seconds
                - A timedelta object

                This ttl value is added to the event time of the feature group and when the system time exceeds the event time + ttl, the entries will be automatically removed.
                The system time zone is in UTC.

                By default, no TTL is set.
            ttl_enabled:
                Optionally, enable TTL for this feature group.
                Defaults to True if ttl is set.
            online_disk:
                Optionally, specify online data storage for this feature group.
                When set to True data will be stored on disk, instead of in memory.
                Overrides online_config.table_space.
                Defaults to using cluster wide configuration 'featurestore_online_tablespace' to identify tablespace for disk storage.
            sink_enabled:
                Enable automatic ingestion from the configured data source using a sink job.
                A SQL data source names either a table or a SQL query to ingest, not both.
                With `online_enabled=True` the job writes every row to the online and the offline store; to write the online store only, pass a `sink_job_conf` with `storage="ONLINE"`.
                Online rows are removed once they are `ttl` older than their `event_time`.
                An incremental load upserts the online rows by primary key, so a row the source no longer has stays online until `ttl` removes it.
                A full load into the online and the offline store replaces the offline table and empties the online table before its first write.
                A full load into the online store alone empties the online table before its first write and leaves the offline table empty.
                Either way a row the source no longer has is gone from the online table after the next successful full load, also without a `ttl`, and a full load of a source that returns no rows leaves the online table empty.
                A full load that fails after its first write leaves the rows written before it failed, until a full load succeeds.
                Since it deletes online rows, a full load that writes online storage runs only for a Data owner of the project: Hopsworks refuses to start it for any other member.
            sink_job_conf:
                Optional configuration describing the sink job to create when `sink_enabled` is True.
                Accepts either a job configuration object or a dictionary.
                Its [`storage`][hopsworks_common.core.sink_job_configuration.SinkJobConfiguration.storage] chooses the store the job writes to.
            sink_job:
                Optional shared multi-table ingestion job from [`DataSource.new_ingestion_job`][hsfs.core.data_source.DataSource.new_ingestion_job].
                When set, this feature group is registered as a target of that job instead of getting its own sink job, and `sink_job_conf` supplies its per-target overrides.
            tags:
                Optionally, define tags for the feature group. Tags can be provided as:
                - A single Tag object
                - A dictionary with 'name' and 'value' keys (e.g., {"name": "tag1", "value": "value1"})
                - A list of Tag objects
                - A list of dictionaries with 'name' and 'value' keys
                Tags will be attached to the feature group after it is saved.
            partitioned_by:
                A list of native partition transform expressions applied to the offline data, e.g. `["day(ts)", "bucket(16, id)"]`.
                On ICEBERG the list compiles into the table's partition spec (hidden partitioning) and supports `identity(col)` (or a bare column name), `bucket(N, col)`, `truncate(W, col)`, `year(col)`, `month(col)`, `day(col)`, `hour(col)`, and `void(col)`.
                On HUDI it supports `identity(col)` plus the temporal grains `year/month/week/day/hour(event_time_col)`, which materialize as partition columns.
                DELTA is rejected because Delta has no partition transforms; use `clustered_by` or `partition_key` there.
                Mutually exclusive with `partition_key`; defaults to `None`.
            online_partition_columns:
                Whether the synthetic `partitioned_by` grain columns are also stored in the online feature store.
                Only meaningful on HUDI, the one format that creates synthetic columns.
                When `False` the grain columns live only in the offline storage; defaults to `False`.
            zorder_by:
                A list of column names to z-order the offline data by, e.g. `["merchant_id", "amount"]`.
                Supported for ICEBERG (applied by [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize]) and HUDI (applied by inline clustering on writes); DELTA is rejected because `clustered_by` covers the use case.
                At most 4 columns; defaults to `None`.
            clustered_by:
                A list of column names to liquid-cluster the offline data by, e.g. `["ts", "customer_id"]`; DELTA only, at most 4 columns.
                Clustered feature groups are writable by Spark only, because liquid clustering uses Delta writer table features that delta-rs does not support; from a Python environment pass `stream=True` so writes go through the Spark materialization job.
                Mutually exclusive with `partition_key`; defaults to `None`.
            bucket_index:
                Hudi bucket index configuration as `{"field": <primary key column>, "num_buckets": N}`, optionally with `"engine"` set to `"simple"` (the only supported engine; consistent hashing requires a merge-on-read table); HUDI only.
                Injects the corresponding `hoodie.bucket.index.*` write options; the same options, including a partition-level bucket index, can be set directly through `write_options`.
                Defaults to `None`.
            sort_order:
                A persistent Iceberg write sort order, e.g. `["merchant_id asc", "amount desc nulls last"]`; ICEBERG only.
                New writes are range-distributed and sorted on these fields, and [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize] with `strategy="sort"` rewrites existing files to the order.
                Mutually exclusive with `zorder_by` (the two prescribe conflicting file layouts); defaults to `None`.

        Returns:
            The feature group metadata object.
        """
        normalized_tags = self._normalize_tags(tags)

        if not data_source:
            data_source = ds.DataSource(storage_connector=storage_connector, path=path)
        elif storage_connector is not None or path is not None:
            warnings.warn(
                "When `data_source` is provided, `storage_connector` and `path` "
                "parameters are ignored. Use `data_source` only.",
                DeprecationWarning,
                stacklevel=2,
            )
        # When the format is left unset, use the one the data source advertises
        # if it specifies one, otherwise fall back to the default format.
        if time_travel_format is None:
            time_travel_format = data_source.format or "DELTA"
        feature_group_object = feature_group.FeatureGroup(
            name=name,
            version=version,
            description=description,
            online_enabled=online_enabled,
            time_travel_format=time_travel_format,
            partition_key=partition_key or [],
            primary_key=primary_key or [],
            foreign_key=foreign_key or [],
            hudi_precombine_key=hudi_precombine_key,
            featurestore_id=self._id,
            featurestore_name=self._name,
            features=features or [],
            embedding_index=embedding_index,
            statistics_config=statistics_config,
            event_time=event_time,
            stream=stream,
            expectation_suite=expectation_suite,
            parents=parents or [],
            topic_name=topic_name,
            notification_topic_name=notification_topic_name,
            transformation_functions=transformation_functions,
            online_config=online_config,
            offline_backfill_every_hr=offline_backfill_every_hr,
            data_source=data_source,
            ttl=ttl,
            ttl_enabled=ttl_enabled,
            online_disk=online_disk,
            sink_enabled=sink_enabled,
            sink_job_conf=sink_job_conf,
            sink_job=sink_job,
            tags=normalized_tags,
            partitioned_by=partitioned_by,
            online_partition_columns=online_partition_columns,
            zorder_by=zorder_by,
            clustered_by=clustered_by,
            bucket_index=bucket_index,
            sort_order=sort_order,
        )
        feature_group_object.feature_store = self
        return feature_group_object

    @public
    @usage._method_logger
    def get_or_create_feature_group(
        self,
        name: str,
        version: int,
        description: str | None = "",
        online_enabled: bool | None = False,
        time_travel_format: str | None = None,
        partition_key: list[str] | None = None,
        primary_key: list[str] | None = None,
        foreign_key: list[str] | None = None,
        embedding_index: EmbeddingIndex | None = None,
        hudi_precombine_key: str | None = None,
        features: list[feature.Feature] | None = None,
        statistics_config: StatisticsConfig | bool | dict | None = None,
        expectation_suite: (
            expectation_suite.ExpectationSuite
            | TypeVar("great_expectations.core.ExpectationSuite")
            | None
        ) = None,
        event_time: str | None = None,
        stream: bool | None = False,
        parents: list[feature_group.FeatureGroup] | None = None,
        topic_name: str | None = None,
        notification_topic_name: str | None = None,
        transformation_functions: (
            list[TransformationFunction | HopsworksUdf] | None
        ) = None,
        online_config: OnlineConfig | dict[str, Any] | None = None,
        offline_backfill_every_hr: int | str | None = None,
        storage_connector: storage_connector.StorageConnector | dict[str, Any] = None,
        path: str | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        ttl: float | timedelta | None = None,
        ttl_enabled: bool | None = None,
        online_disk: bool | None = None,
        sink_enabled: bool | None = False,
        sink_job_conf: SinkJobConfiguration | dict[str, Any] | None = None,
        sink_job: Job | MultiTableIngestionJob | dict[str, Any] | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
        partitioned_by: list[str] | None = None,
        online_partition_columns: bool = False,
        zorder_by: list[str] | None = None,
        clustered_by: list[str] | None = None,
        bucket_index: dict[str, Any] | None = None,
        sort_order: list[str] | None = None,
    ) -> (
        feature_group.FeatureGroup
        | feature_group.ExternalFeatureGroup
        | feature_group.SpineGroup
    ):
        """Get feature group metadata object or create a new one if it doesn't exist.

        This method doesn't update existing feature group metadata object.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            fg = fs.get_or_create_feature_group(
                name="electricity_prices",
                version=1,
                description="Electricity prices from NORD POOL",
                primary_key=["day", "area"],
                online_enabled=True,
                event_time="timestamp",
                transformation_functions=transformation_functions,
                online_config={'online_comments': ['NDB_TABLE=READ_BACKUP=1']},
                online_disk=True, # Online data will be stored on disk instead of in memory
                ttl=timedelta(days=30),
            )
            ```

        Note: Lazy
            This method is lazy and does not persist any metadata or feature data in the feature store on its own.
            To persist the feature group and save feature data along the metadata in the feature store, call the `insert()` method with a DataFrame.

        Parameters:
            name: Name of the feature group to create.
            version: Version of the feature group to retrieve or create.
            description: A string describing the contents of the feature group to improve discoverability for Data Scientists.
            online_enabled: Define whether the feature group should be made available also in the online feature store for low latency access.
            time_travel_format: Format used for time travel, either `"DELTA"`, `"HUDI"`, `"ICEBERG"`, or `None` to disable time travel; when left unset, the format of `data_source` is used if it specifies one, otherwise it falls back to `"DELTA"`.
            partition_key: A list of feature names to be used as partition key when writing the feature data to the offline storage, defaults to empty list `[]`.
                The list order is the partition nesting order, outermost first, and it is fixed once the feature group is created.
                For a feature group over an existing table, the list must match that table's partitioning, which it does not change.

                Info: Every writer must support the declared order, ~=5.4.0
                    A Python or Java client older than this, or a `spark-feature-pipeline` image that contains one, ignores the order of this list.
                    If such a writer creates the offline table, with the first write or with an overwrite, the data is partitioned in the order of the feature group's features instead.
                    Upgrade the clients that write to the feature group and the image that runs its materialization job before relying on the order.

            primary_key:
                A list of feature names to be used as primary key for the feature group.
                This primary key can be a composite key of multiple features and will be used as joining key, if not specified otherwise.
                Defaults to empty list `[]`, and the feature group won't have any primary key.
            foreign_key:
                A list of feature names to be used as foreign key for the feature group.
                Foreign key is referencing the primary key of another feature group and can be used as joining key.
                Defaults to empty list `[]`, and the feature group won't have any foreign key.
            embedding_index:
                [`EmbeddingIndex`][hsfs.embedding.EmbeddingIndex]. If an embedding index is provided, vector database is used as online feature store.
                This enables similarity search by using [`FeatureGroup.find_neighbors`][hsfs.feature_group.FeatureGroup.find_neighbors].
            hudi_precombine_key:
                A feature name to be used as a precombine key for the `"HUDI"` feature group.
                If feature group has time travel format `"HUDI"` and hudi precombine key was not specified then the first primary key of the feature group will be used as hudi precombine key.
            features:
                Optionally, define the schema of the feature group manually as a list of `Feature` objects.
                Defaults to empty list `[]` and will use the schema information of the DataFrame provided in the `save` method.
            statistics_config:
                A configuration object, or a dictionary with keys:

                - `enabled` to generally enable descriptive statistics computation for this feature group,
                - `correlations` to turn on feature correlation computation,
                - `histograms` to compute feature value frequencies, and
                - `exact_uniqueness` to compute uniqueness, distinctness and entropy.

                The values should be booleans indicating the setting.
                To fully turn off statistics computation pass `statistics_config=False`.
                By default, it computes only descriptive statistics.
            expectation_suite:
                Optionally, attach an expectation suite to the feature group which dataframes should be validated against upon insertion.
            event_time:
                Optionally, provide the name of the feature containing the event time for the features in this feature group.
                If event_time is set the feature group can be used for point-in-time joins.

                Note: Event time data type restriction
                    The supported data types for the event time column are: `timestamp`, `date` and `bigint`.

            stream:
                Optionally, define whether the feature group should support real time stream writing capabilities.
                Stream enabled Feature Groups have unified single API for writing streaming features transparently to both online and offline store.
            parents:
                Optionally, define the parents of this feature group as the origin where the data is coming from.
            topic_name:
                Optionally, define the name of the topic used for data ingestion.
                If left undefined it defaults to using project topic.
            notification_topic_name:
                Optionally, define the name of the topic used for sending notifications when entries are inserted or updated on the online feature store.
                If left undefined no notifications are sent.
            transformation_functions:
                On-demand transformation functions attached to the feature group.
                Each function should be defined using the hopsworks [`@udf`][hsfs.hopsworks_udf.udf] decorator.
                Transformation functions can be chained by passing the output of one function as input to another.
                Chained transformations are automatically organized into a DAG where independent transformations may run in parallel.
            online_config:
                Optionally, configure the underlying RonDB online table.
                Accepts an [`OnlineConfig`][hsfs.online_config.OnlineConfig] instance or a dictionary with snake_case keys (e.g. `{"primary_key_index_type": "HASH"}`).

                Recognized fields:

                - `online_comments`: List of RonDB `COMMENT` directives applied to the table (e.g. `NDB_TABLE=READ_BACKUP=1`).
                - `table_space`: Name of the RonDB tablespace for on-disk storage.
                  Overridden by `online_disk=True`.
                - `primary_key_index_type`: Primary key index shape — `"HASH"` (hash-only, fastest point lookups), `"ORDERED"` (hash + ordered indexes, supports both point lookups and range scans), or unset.
                  Left unset, a TTL-driven default is applied: `"HASH"` when TTL is disabled, hash + ordered when TTL is enabled so the TTL cleaner can range-scan by event time.
                  See [`OnlineConfig.primary_key_index_type`][hsfs.online_config.OnlineConfig.primary_key_index_type] for full per-value guidance.
                  Set at feature group creation time only — cannot be changed after the table exists.
            offline_backfill_every_hr:
                If specified, the materialization job will be scheduled to run periodically.
                The value can be either an integer representing the number of hours between each run or a string representing a cron expression.
                Set the value to None to avoid scheduling the materialization job.
                By default, no scheduling is done.
            storage_connector: The storage connector used to establish connectivity with the data source. **[DEPRECATED: Use `data_source` instead.]**
            path: The location within the scope of the storage connector, from where to read the data for the external feature group. **[DEPRECATED: Use `data_source` instead.]**
            data_source:
                The data source specifying the location of the data.
                Overrides the path and query arguments when specified.
            ttl:
                Optional time-to-live duration for features in this group.
                Can be specified as:

                - An integer or float representing seconds
                - A timedelta object

                This ttl value is added to the event time of the feature group and when the system time exceeds the event time + ttl, the entries will be automatically removed.
                The system time zone is in UTC.

                By default, no TTL is set.
            ttl_enabled:
                Optionally, enable TTL for this feature group.
                Defaults to True if ttl is set.
            online_disk:
                Optionally, specify online data storage for this feature group.
                When set to True data will be stored on disk, instead of in memory.
                Overrides online_config.table_space.
                Defaults to using cluster wide configuration 'featurestore_online_tablespace' to identify tablespace for disk storage.
            sink_enabled:
                Enable copying data from the configured data source to the feature group.
                A SQL data source names either a table or a SQL query to ingest, not both.
                With `online_enabled=True` the job writes every row to the online and the offline store; to write the online store only, pass a `sink_job_conf` with `storage="ONLINE"`.
                Online rows are removed once they are `ttl` older than their `event_time`.
                An incremental load upserts the online rows by primary key, so a row the source no longer has stays online until `ttl` removes it.
                A full load into the online and the offline store replaces the offline table and empties the online table before its first write.
                A full load into the online store alone empties the online table before its first write and leaves the offline table empty.
                Either way a row the source no longer has is gone from the online table after the next successful full load, also without a `ttl`, and a full load of a source that returns no rows leaves the online table empty.
                A full load that fails after its first write leaves the rows written before it failed, until a full load succeeds.
                Since it deletes online rows, a full load that writes online storage runs only for a Data owner of the project: Hopsworks refuses to start it for any other member.
            sink_job_conf:
                Optional configuration describing the sink job to create when `sink_enabled` is True.
                Its [`storage`][hopsworks_common.core.sink_job_configuration.SinkJobConfiguration.storage] chooses the store the job writes to.
            sink_job:
                Optional shared multi-table ingestion job from [`DataSource.new_ingestion_job`][hsfs.core.data_source.DataSource.new_ingestion_job].
                When set, this feature group is registered as a target of that job instead of getting its own sink job, and `sink_job_conf` supplies its per-target overrides.
            tags:
                Optionally, define tags for the feature group. Tags can be provided as:
                - A single Tag object
                - A dictionary with 'name' and 'value' keys (e.g., {"name": "tag1", "value": "value1"})
                - A list of Tag objects
                - A list of dictionaries with 'name' and 'value' keys
                Tags will be attached to the feature group after it is saved.
            partitioned_by:
                A list of native partition transform expressions applied to the offline data, e.g. `["day(ts)", "bucket(16, id)"]`.
                On ICEBERG the list compiles into the table's partition spec (hidden partitioning) and supports `identity(col)` (or a bare column name), `bucket(N, col)`, `truncate(W, col)`, `year(col)`, `month(col)`, `day(col)`, `hour(col)`, and `void(col)`.
                On HUDI it supports `identity(col)` plus the temporal grains `year/month/week/day/hour(event_time_col)`, which materialize as partition columns.
                DELTA is rejected because Delta has no partition transforms; use `clustered_by` or `partition_key` there.
                Mutually exclusive with `partition_key`; defaults to `None`.
            online_partition_columns:
                Whether the synthetic `partitioned_by` grain columns are also stored in the online feature store.
                Only meaningful on HUDI, the one format that creates synthetic columns.
                When `False` the grain columns live only in the offline storage; defaults to `False`.
            zorder_by:
                A list of column names to z-order the offline data by, e.g. `["merchant_id", "amount"]`.
                Supported for ICEBERG (applied by [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize]) and HUDI (applied by inline clustering on writes); DELTA is rejected because `clustered_by` covers the use case.
                At most 4 columns; defaults to `None`.
            clustered_by:
                A list of column names to liquid-cluster the offline data by, e.g. `["ts", "customer_id"]`; DELTA only, at most 4 columns.
                Clustered feature groups are writable by Spark only, because liquid clustering uses Delta writer table features that delta-rs does not support; from a Python environment pass `stream=True` so writes go through the Spark materialization job.
                Mutually exclusive with `partition_key`; defaults to `None`.
            bucket_index:
                Hudi bucket index configuration as `{"field": <primary key column>, "num_buckets": N}`, optionally with `"engine"` set to `"simple"` (the only supported engine; consistent hashing requires a merge-on-read table); HUDI only.
                Injects the corresponding `hoodie.bucket.index.*` write options; the same options, including a partition-level bucket index, can be set directly through `write_options`.
                Defaults to `None`.
            sort_order:
                A persistent Iceberg write sort order, e.g. `["merchant_id asc", "amount desc nulls last"]`; ICEBERG only.
                New writes are range-distributed and sorted on these fields, and [`FeatureGroup.optimize`][hsfs.feature_group.FeatureGroup.optimize] with `strategy="sort"` rewrites existing files to the order.
                Mutually exclusive with `zorder_by` (the two prescribe conflicting file layouts); defaults to `None`.

        Returns:
            The feature group metadata object.
        """
        feature_group_object = self._feature_group_api._get(self.id, name, version)
        if not feature_group_object:
            normalized_tags = self._normalize_tags(tags)
            if not data_source:
                data_source = ds.DataSource(
                    storage_connector=storage_connector, path=path
                )
            elif storage_connector is not None or path is not None:
                warnings.warn(
                    "When `data_source` is provided, `storage_connector` and `path` "
                    "parameters are ignored. Use `data_source` only.",
                    DeprecationWarning,
                    stacklevel=2,
                )
            # When the format is left unset, use the one the data source
            # advertises if it specifies one, otherwise fall back to the
            # default format.
            if time_travel_format is None:
                time_travel_format = data_source.format or "DELTA"
            feature_group_object = feature_group.FeatureGroup(
                name=name,
                version=version,
                description=description,
                online_enabled=online_enabled,
                time_travel_format=time_travel_format,
                partition_key=partition_key or [],
                primary_key=primary_key or [],
                foreign_key=foreign_key or [],
                embedding_index=embedding_index,
                hudi_precombine_key=hudi_precombine_key,
                featurestore_id=self._id,
                featurestore_name=self._name,
                features=features or [],
                statistics_config=statistics_config,
                event_time=event_time,
                stream=stream,
                expectation_suite=expectation_suite,
                parents=parents or [],
                topic_name=topic_name,
                notification_topic_name=notification_topic_name,
                transformation_functions=transformation_functions,
                online_config=online_config,
                offline_backfill_every_hr=offline_backfill_every_hr,
                data_source=data_source,
                ttl=ttl,
                ttl_enabled=ttl_enabled,
                online_disk=online_disk,
                sink_enabled=sink_enabled,
                sink_job_conf=sink_job_conf,
                sink_job=sink_job,
                tags=normalized_tags,
                partitioned_by=partitioned_by,
                online_partition_columns=online_partition_columns,
                zorder_by=zorder_by,
                clustered_by=clustered_by,
                bucket_index=bucket_index,
                sort_order=sort_order,
            )
        elif sink_job is not None:
            # The feature group already exists: attach it to a shared multi-table
            # ingestion job now, so a rerun still registers it as a target (a new
            # feature group attaches on save instead). Other sink_job types are
            # only wired at creation time and are ignored here.
            from hsfs.core.multi_table_ingestion import MultiTableIngestionJob

            if isinstance(sink_job, MultiTableIngestionJob):
                target_conf = (
                    SinkJobConfiguration.from_response_json(sink_job_conf)
                    if isinstance(sink_job_conf, dict)
                    else sink_job_conf
                )
                feature_group_object._feature_group_engine._attach_to_shared_ingestion_job(
                    feature_group_object,
                    sink_job,
                    target_conf,
                    feature_group_object.columns,
                )
        feature_group_object.feature_store = self
        return feature_group_object

    @public
    @usage._method_logger
    def create_on_demand_feature_group(
        self,
        name: str,
        storage_connector: storage_connector.StorageConnector | None = None,
        query: str | None = None,
        data_format: str | None = None,
        path: str | None = "",
        options: dict[str, str] | None = None,
        version: int | None = None,
        description: str | None = "",
        primary_key: list[str] | None = None,
        foreign_key: list[str] | None = None,
        features: list[feature.Feature] | None = None,
        statistics_config: StatisticsConfig | bool | dict | None = None,
        event_time: str | None = None,
        expectation_suite: (
            expectation_suite.ExpectationSuite
            | TypeVar("great_expectations.core.ExpectationSuite")
            | None
        ) = None,
        topic_name: str | None = None,
        notification_topic_name: str | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        online_enabled: bool = False,
        ttl: float | timedelta | None = None,
        ttl_enabled: bool | None = None,
    ) -> feature_group.ExternalFeatureGroup:
        """Create an external feature group metadata object.

        Warning: Deprecated
            `create_on_demand_feature_group` method is deprecated.
            Use the `create_external_feature_group` method instead.

        Note: Lazy
            This method is lazy and does not persist any metadata in the
            feature store on its own.
            To persist the feature group metadata in the feature store, call the `save()` method.

        Parameters:
            name: Name of the external feature group to create.
            storage_connector: The storage connector used to establish connectivity with the data source. **[DEPRECATED: Use `data_source` instead.]**
            query:
                A string containing a SQL query valid for the target data source.
                The query will be used to pull data from the data sources when the feature group is used. **[DEPRECATED: Use `data_source` instead.]**
            data_format: If the external feature groups refers to a directory with data, the data format to use when reading it; when left unset, the format of `data_source` is used if it specifies one.
            path: The location within the scope of the storage connector, from where to read the data for the external feature group. **[DEPRECATED: Use `data_source` instead.]**
            options:
                Additional options to be used by the engine when reading data from the specified storage connector.
                For example, `{"header": True}` when reading CSV files with column names in the first row.
            version: Version of the external feature group to retrieve, defaults to `None` and will create the feature group with incremented version from the last version in the feature store.
            description: A string describing the contents of the external feature group to improve discoverability for Data Scientists.
            primary_key:
                A list of feature names to be used as primary key for the feature group.
                This primary key can be a composite key of multiple features and will be used as joining key, if not specified otherwise.
                Defaults to empty list `[]`, and the feature group won't have any primary key.
            foreign_key:
                A list of feature names to be used as foreign key for the feature group.
                Foreign key is referencing the primary key of another feature group and can be used as joining key.
                Defaults to empty list `[]`, and the feature group won't have any foreign key.
            features:
                Optionally, define the schema of the external feature group manually as a list of `Feature` objects.
                Defaults to empty list `[]` and will use the schema information of the DataFrame resulting by executing the provided query against the data source.
            statistics_config:
                A configuration object, or a dictionary with keys:

                - `"enabled"` to generally enable descriptive statistics computation for this external feature group,
                - `"correlations"` to turn on feature correlation
                computation,
                - `"histograms"` to compute feature value frequencies, and
                - `"exact_uniqueness"` to compute uniqueness, distinctness and entropy.

                The values should be booleans indicating the setting.
                To fully turn off statistics computation pass `statistics_config=False`.
                Defaults to `None` and will compute only descriptive statistics.
            event_time:
                Optionally, provide the name of the feature containing the event time for the features in this feature group.
                If event_time is set the feature group can be used for point-in-time joins.

                Note: Event time data type restriction
                    The supported data types for the event time column are: `timestamp`, `date` and `bigint`.

            expectation_suite:
                Optionally, attach an expectation suite to the feature group which dataframes should be validated against upon insertion.
            topic_name:
                Optionally, define the name of the topic used for data ingestion.
                If left undefined it defaults to using project topic.
            notification_topic_name:
                Optionally, define the name of the topic used for sending notifications when entries are inserted or updated on the online feature store.
                If left undefined no notifications are sent.
            data_source:
                The data source specifying the location of the data.
                Overrides the storage_connector, path and query arguments when specified.
            online_enabled:
                Define whether it should be possible to sync the feature group to the online feature store for low latency access.
            ttl:
                Optional time-to-live duration for features in this group.

                Can be specified as:

                - An integer or float representing seconds
                - A timedelta object

                This ttl value is added to the event time of the feature group and when the system time exceeds the event time + ttl, the entries will be automatically removed.
                The system time zone is in UTC.
                By default no TTL is set.
            ttl_enabled:
                Optionally, enable TTL for this feature group.
                Defaults to True if ttl is set.

        Returns:
            The external feature group metadata object.
        """
        if not data_source:
            if not storage_connector:
                raise ValueError(
                    "Data source must be provided to create an external feature group."
                )
            data_source = ds.DataSource(
                storage_connector=storage_connector, query=query, path=path
            )
        elif (
            storage_connector is not None or query is not None or path not in (None, "")
        ):
            warnings.warn(
                "When `data_source` is provided, `storage_connector`, `query` and "
                "`path` parameters are ignored. Use `data_source` only.",
                DeprecationWarning,
                stacklevel=2,
            )
        # When the format is left unset, use the one the data source advertises
        # if it specifies one.
        if data_format is None:
            data_format = data_source.format
        feature_group_object = feature_group.ExternalFeatureGroup(
            name=name,
            data_format=data_format,
            options=options or {},
            version=version,
            description=description,
            primary_key=primary_key or [],
            foreign_key=foreign_key or [],
            featurestore_id=self._id,
            featurestore_name=self._name,
            features=features or [],
            statistics_config=statistics_config,
            event_time=event_time,
            expectation_suite=expectation_suite,
            topic_name=topic_name,
            notification_topic_name=notification_topic_name,
            data_source=data_source,
            online_enabled=online_enabled,
            ttl=ttl,
            ttl_enabled=ttl_enabled,
        )
        feature_group_object.feature_store = self
        return feature_group_object

    @public
    @usage._method_logger
    def create_external_feature_group(
        self,
        name: str,
        storage_connector: storage_connector.StorageConnector | None = None,
        query: str | None = None,
        data_format: str | None = None,
        path: str | None = "",
        options: dict[str, str] | None = None,
        version: int | None = None,
        description: str | None = "",
        primary_key: list[str] | None = None,
        foreign_key: list[str] | None = None,
        embedding_index: EmbeddingIndex | None = None,
        features: list[feature.Feature] | None = None,
        statistics_config: StatisticsConfig | bool | dict | None = None,
        event_time: str | None = None,
        expectation_suite: (
            expectation_suite.ExpectationSuite
            | TypeVar("great_expectations.core.ExpectationSuite")
            | None
        ) = None,
        online_enabled: bool = False,
        topic_name: str | None = None,
        notification_topic_name: str | None = None,
        online_config: OnlineConfig | dict[str, Any] | None = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        ttl: float | timedelta | None = None,
        ttl_enabled: bool | None = None,
        online_disk: bool | None = None,
    ) -> feature_group.ExternalFeatureGroup:
        """Create an external feature group metadata object.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            external_fg = fs.create_external_feature_group(
                name="sales",
                version=1,
                description="Physical shop sales features",
                data_source=data_source,
                primary_key=['ss_store_sk'],
                event_time='sale_date',
                ttl=timedelta(days=30),
            )
            ```

        Note: Lazy
            This method is lazy and does not persist any metadata in the
            feature store on its own.
            To persist the feature group metadata in the feature store, call the `save()` method.

        You can enable online storage for external feature groups, however, the sync from the external storage to Hopsworks online storage needs to be done manually:

        ```python
        external_fg = fs.create_external_feature_group(
            name="sales",
            version=1,
            description="Physical shop sales features",
            data_source=data_source,
            primary_key=['ss_store_sk'],
            event_time='sale_date',
            online_enabled=True,
            online_config={'online_comments': ['NDB_TABLE=READ_BACKUP=1']},
            online_disk=True, # Online data will be stored on disk instead of in memory
            ttl=timedelta(days=30),
        )
        external_fg.save()

        # read from external storage and filter data to sync to online
        df = external_fg.read().filter(external_fg.customer_status == "active")

        # insert to online storage
        external_fg.insert(df)
        ```

        Parameters:
            name: Name of the external feature group to create.
            storage_connector: The storage connector used to establish connectivity with the data source. **[DEPRECATED: Use `data_source` instead.]**
            query:
                A string containing a SQL query valid for the target data source.
                The query will be used to pull data from the data sources when the feature group is used. **[DEPRECATED: Use `data_source` instead.]**
            data_format:
                If the external feature groups refers to a directory with data, the data format to use when reading it.
                When left unset, the format of `data_source` is used if it specifies one.
            path:
                The location within the scope of the storage connector, from where to read the data for the external feature group. **[DEPRECATED: Use `data_source` instead.]**
            options:
                Additional options to be used by the engine when reading data from the specified storage connector.
                For example, `{"header": True}` when reading CSV files with column names in the first row.
            version:
                Version of the external feature group to retrieve, defaults to `None` and will create the feature group with incremented version from the last version in the feature store.
            description:
                A string describing the contents of the external feature group to improve discoverability for Data Scientists.
            primary_key:
                A list of feature names to be used as primary key for the feature group.
                This primary key can be a composite key of multiple features and will be used as joining key, if not specified otherwise.
                Defaults to empty list `[]`, and the feature group won't have any primary key.
            foreign_key:
                A list of feature names to be used as foreign key for the feature group.
                Foreign key is referencing the primary key of another feature group and can be used as joining key.
                Defaults to empty list `[]`, and the feature group won't have any foreign key.
            embedding_index:
                If an embedding index is provided, vector database is used as online feature store.
            features:
                Optionally, define the schema of the external feature group manually as a list of `Feature` objects.
                Defaults to empty list `[]` and will use the schema information of the DataFrame resulting by executing the provided query against the data source.
            statistics_config:
                A configuration object, or a dictionary with keys:

                - `"enabled"` to generally enable descriptive statistics computation for this external feature group,
                - `"correlations"` to turn on feature correlation
                computation,
                - `"histograms"` to compute feature value frequencies, and
                - `"exact_uniqueness"` to compute uniqueness, distinctness and entropy.

                The values should be booleans indicating the setting. To fully turn off statistics computation pass `statistics_config=False`.
                Defaults to `None` and will compute only descriptive statistics.
            event_time:
                Optionally, provide the name of the feature containing the event time for the features in this feature group.
                If event_time is set the feature group can be used for point-in-time joins.

                Note: Event time data type restriction
                    The supported data types for the event time column are: `timestamp`, `date` and `bigint`.

            expectation_suite:
                Optionally, attach an expectation suite to the feature group which dataframes should be validated against upon insertion.
            online_enabled:
                Define whether it should be possible to sync the feature group to the online feature store for low latency access.
            topic_name:
                Optionally, define the name of the topic used for data ingestion.
                If left undefined it defaults to using project topic.
            notification_topic_name:
                Optionally, define the name of the topic used for sending notifications when entries are inserted or updated on the online feature store.
                If left undefined no notifications are sent.
            online_config:
                Optionally, configure the underlying RonDB online table.
                Accepts an [`OnlineConfig`][hsfs.online_config.OnlineConfig] instance or a dictionary with snake_case keys (e.g. `{"primary_key_index_type": "HASH"}`).

                Recognized fields:

                - `online_comments`: List of RonDB `COMMENT` directives applied to the table (e.g. `NDB_TABLE=READ_BACKUP=1`).
                - `table_space`: Name of the RonDB tablespace for on-disk storage.
                  Overridden by `online_disk=True`.
                - `primary_key_index_type`: Primary key index shape — `"HASH"` (hash-only, fastest point lookups), `"ORDERED"` (hash + ordered indexes, supports both point lookups and range scans), or unset.
                  Left unset, a TTL-driven default is applied: `"HASH"` when TTL is disabled, hash + ordered when TTL is enabled so the TTL cleaner can range-scan by event time.
                  See [`OnlineConfig.primary_key_index_type`][hsfs.online_config.OnlineConfig.primary_key_index_type] for full per-value guidance.
                  Set at feature group creation time only — cannot be changed after the table exists.
            data_source:
                The data source specifying the location of the data.
                Overrides the storage_connector, path and query arguments when specified.
            ttl:
                Optional time-to-live duration for features in this group.

                Can be specified as:

                - An integer or float representing seconds
                - A timedelta object

                This ttl value is added to the event time of the feature group and when the system time exceeds the event time + ttl, the entries will be automatically removed.
                The system time zone is in UTC.
                By default no TTL is set.
            ttl_enabled:
                Optionally, enable TTL for this feature group.
                Defaults to True if ttl is set.
            online_disk:
                Optionally, specify online data storage for this feature group.
                When set to True data will be stored on disk, instead of in memory.
                Overrides online_config.table_space.
                Defaults to using cluster wide configuration 'featurestore_online_tablespace' to identify tablespace for disk storage.

        Returns:
            The external feature group metadata object.
        """
        if not data_source:
            if not storage_connector:
                raise ValueError(
                    "Data source must be provided to create an external feature group."
                )
            data_source = ds.DataSource(
                storage_connector=storage_connector, query=query, path=path
            )
        elif (
            storage_connector is not None or query is not None or path not in (None, "")
        ):
            warnings.warn(
                "When `data_source` is provided, `storage_connector`, `query` and "
                "`path` parameters are ignored. Use `data_source` only.",
                DeprecationWarning,
                stacklevel=2,
            )
        # When the format is left unset, use the one the data source advertises
        # if it specifies one.
        if data_format is None:
            data_format = data_source.format
        feature_group_object = feature_group.ExternalFeatureGroup(
            name=name,
            data_format=data_format,
            options=options or {},
            version=version,
            description=description,
            primary_key=primary_key or [],
            foreign_key=foreign_key or [],
            embedding_index=embedding_index,
            featurestore_id=self._id,
            featurestore_name=self._name,
            features=features or [],
            statistics_config=statistics_config,
            event_time=event_time,
            expectation_suite=expectation_suite,
            online_enabled=online_enabled,
            topic_name=topic_name,
            notification_topic_name=notification_topic_name,
            online_config=online_config,
            data_source=data_source,
            ttl=ttl,
            ttl_enabled=ttl_enabled,
            online_disk=online_disk,
        )
        feature_group_object.feature_store = self
        return feature_group_object

    @deprecated("hsfs.feature_view.FeatureView.get_batch_data")
    @public
    @usage._method_logger
    def get_or_create_spine_group(
        self,
        name: str,
        version: int | None = None,
        description: str | None = "",
        primary_key: list[str] | None = None,
        foreign_key: list[str] | None = None,
        event_time: str | None = None,
        features: list[feature.Feature] | None = None,
        dataframe: (
            pd.DataFrame
            | TypeVar("pyspark.sql.DataFrame")
            | TypeVar("pyspark.RDD")
            | np.ndarray
            | list[list]
        ) = None,
    ) -> feature_group.SpineGroup:
        """Create a spine group metadata object.

        Warning: Deprecated
            Spine groups are superseded by the `spine_df` argument on `get_batch_data` and on
            every training-data method, which anchors an existing feature view on rows you
            supply without the view having to be created with a spine group up front. A spine
            group has to be decided when the view is created and cannot be added later, which
            is the limitation `spine_df` removes.

        Instead of using a feature group to save a label/prediction target, you can use a spine together with a dataframe containing the labels.
        A Spine is essentially a metadata object similar to a feature group, however, the data is not materialized in the feature store.
        It only containes the needed metadata such as the relevant event time column and primary key columns to perform point-in-time correct joins.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            spine_df = pd.Dataframe()

            spine_group = fs.get_or_create_spine_group(
                name="sales",
                version=1,
                description="Physical shop sales features",
                primary_key=['ss_store_sk'],
                event_time='sale_date',
                dataframe=spine_df,
            )
            ```

        Note that you can inspect the dataframe in the spine group, or replace the dataframe:

        ```python
        spine_group.dataframe.show()

        spine_group.dataframe = new_df
        ```

        The spine can then be used to construct queries, with only one speciality:

        Note:
            Spines can only be used on the left side of a feature join, as this is the base set of entities for which features are to be fetched and the left side of the join determines the event timestamps to compare against.

        **If you want to use the query for a feature view to be used for online serving, you can only select the label or target feature from the spine.**
        For the online lookup, the label is not required, therefore it is important to only select label from the left feature group, so that we don't need to provide a spine for online serving.

        These queries can then be used to create feature views.
        Since the dataframe contained in the spine is not being materialized, every time you use a feature view created with spine to read data you will have to provide a dataframe with the same structure again.

        For example, to generate training data:

        ```python
        X_train, X_test, y_train, y_test = feature_view_spine.train_test_split(0.2, spine=training_data_entities)
        ```

        Or to get batches of fresh data for batch scoring:

        ```python
        feature_view_spine.get_batch_data(spine=scoring_entities_df).show()
        ```

        Here you have the chance to pass a different set of entities to generate the training dataset.

        Sometimes it might be handy to create a feature view with a regular feature group containing the label, but then at serving time to use a spine in order to fetch features for example only for a small set of primary key values.
        To do this, you can pass the spine group instead of a dataframe.
        Just make sure it contains the needed primary key, event time and label column.

        ```python
        feature_view.get_batch_data(spine=spine_group)
        ```

        Parameters:
            name: Name of the spine group to create.
            version: Version of the spine group to retrieve, defaults to `None` and will create the spine group with incremented version from the last version in the feature store.
            description: A string describing the contents of the spine group to improve discoverability for Data Scientists.
            primary_key:
                A list of feature names to be used as primary key for the spine group.
                This primary key can be a composite key of multiple features and will be used as joining key, if not specified otherwise.
                Defaults to empty list `[]`, and the spine group won't have any primary key.
            foreign_key:
                A list of feature names to be used as foreign key for the feature group.
                Foreign key is referencing the primary key of another feature group and can be used as joining key.
                Defaults to empty list `[]`, and the feature group won't have any foreign key.
            event_time:
                Optionally, provide the name of the feature containing the event time for the features in this spine group.
                If event_time is set the spine group can be used for point-in-time joins.
            features:
                Optionally, define the schema of the spine group manually as a list of `Feature` objects.
                Defaults to empty list `[]` and will use the schema information of the DataFrame resulting by executing the provided query against the data source.

                Note: Event time data type restriction
                    The supported data types for the event time column are: `timestamp`, `date` and `bigint`.

            dataframe: Spine dataframe with primary key, event time and label column to use for point in time join when fetching features.

        Returns:
            The spine group metadata object.
        """
        spine = self._feature_group_api._get(self.id, name, version)
        if spine:
            spine.dataframe = dataframe
            spine.feature_store = self
            return spine
        spine = feature_group.SpineGroup(
            name=name,
            version=version,
            description=description,
            primary_key=primary_key or [],
            foreign_key=foreign_key or [],
            event_time=event_time,
            features=features or [],
            dataframe=dataframe,
            featurestore_id=self._id,
            featurestore_name=self._name,
        )
        spine.feature_store = self
        return spine._save()

    @public
    def create_training_dataset(
        self,
        name: str,
        version: int | None = None,
        description: str | None = "",
        data_format: str | None = "tfrecords",
        coalesce: bool | None = False,
        storage_connector: storage_connector.StorageConnector | None = None,
        splits: dict[str, float] | None = None,
        location: str | None = "",
        seed: int | None = None,
        statistics_config: StatisticsConfig | bool | dict | None = None,
        label: list[str] | None = None,
        transformation_functions: dict[str, TransformationFunction] | None = None,
        train_split: str = None,
        data_source: ds.DataSource | dict[str, Any] | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
    ) -> training_dataset.TrainingDataset:
        """Create a training dataset metadata object.

        Warning: Deprecated
            `TrainingDataset` is deprecated, use `FeatureView` instead.
            From version 3.0 training datasets created with this API are not visibile in the API anymore.

        Note: Lazy
            This method is lazy and does not persist any metadata or feature data in the feature store on its own.
            To materialize the training dataset and save feature data along the metadata in the feature store, call the `save()` method with a `DataFrame` or `Query`.

        Info: Data Formats
            The feature store currently supports the following data formats for
            training datasets:

            1. tfrecord
            2. csv
            3. tsv
            4. parquet
            5. avro
            6. orc

            Currently not supported petastorm, hdf5 and npy file formats.

        Parameters:
            name: Name of the training dataset to create.
            version: Version of the training dataset to retrieve, defaults to `None` and will create the training dataset with incremented version from the last version in the feature store.
            description: A string describing the contents of the training dataset to improve discoverability for Data Scientists.
            data_format: The data format used to save the training dataset.
            coalesce:
                Applies to Spark materialization only, and is ignored when the training dataset is
                materialized by the Feature Query Service.
                Where it applies, the training dataset data will be coalesced into a single
                partition before writing, and the resulting training dataset will be a single file
                per split.
            storage_connector:
                Storage connector defining the sink location for the training dataset, defaults to `None`, and materializes training dataset on HopsFS. **[DEPRECATED: Use `data_source` instead.]**
            splits:
                A dictionary defining training dataset splits to be created.
                Keys in the dictionary define the name of the split as `str`, values represent percentage of samples in the split as `float`.
                Currently, only random splits are supported.
                Defaults to empty dict`{}`, creating only a single training dataset without splits.
            location:
                Path to complement the sink storage connector with, e.g., if the storage connector points to an S3 bucket, this path can be used to define a sub-directory inside the bucket to place the training dataset.
                Defaults to `""`, saving the training dataset at the root defined by the storage connector. **[DEPRECATED: Use `data_source` instead.]**
            seed: Optionally, define a seed to create the random splits with, in order to guarantee reproducability.
            statistics_config:
                A configuration object, or a dictionary with keys:
                - `"enabled"` to generally enable descriptive statistics computation for this feature group,
                - `"correlations"` to turn on feature correlation computation, and
                - `"histograms"` to compute feature value frequencies.

                The values should be booleans indicating the setting.
                To fully turn off statistics computation pass `statistics_config=False`.
                Defaults to `None` and will compute only descriptive statistics.
            label:
                A list of feature names constituting the prediction label/feature of the training dataset.
                When replaying a `Query` during model inference, the label features can be omitted from the feature vector retrieval.
                Defaults to `[]`, no label.
            transformation_functions:
                A dictionary mapping transformation functions to the features they should be applied to before writing out the training data and at inference time.
                Defaults to `{}`, no transformations.
            train_split:
                If `splits` is set, provide the name of the split that is going to be used for training.
                The statistics of this split will be used for transformation functions if necessary.
            data_source: The data source specifying the location of the data. Overrides the storage_connector and location arguments when specified.
            tags:
                Optionally, define tags for the training dataset. Tags can be provided as:
                - A single Tag object
                - A dictionary with 'name' and 'value' keys (e.g., {"name": "tag1", "value": "value1"})
                - A list of Tag objects
                - A list of dictionaries with 'name' and 'value' keys
                Tags will be attached to the training dataset after it is saved.

        Returns:
            The training dataset metadata object.
        """
        if not data_source:
            data_source = ds.DataSource(
                storage_connector=storage_connector, path=location
            )
        normalized_tags = self._normalize_tags(tags)

        return training_dataset.TrainingDataset(
            name=name,
            version=version,
            description=description,
            data_format=data_format,
            data_source=data_source,
            featurestore_id=self._id,
            splits=splits or {},
            seed=seed,
            statistics_config=statistics_config,
            label=label or [],
            coalesce=coalesce,
            transformation_functions=transformation_functions or {},
            train_split=train_split,
            tags=normalized_tags,
        )

    @public
    @usage._method_logger
    def create_transformation_function(
        self,
        transformation_function: HopsworksUdf,
        version: int | None = None,
    ) -> TransformationFunction:
        """Create a transformation function metadata object.

        Example:
            ```python
            # define the transformation function as a Hopsworks's UDF
            @udf(int)
            def plus_one(value):
                return value + 1

            # create transformation function
            plus_one_meta = fs.create_transformation_function(
                transformation_function=plus_one,
                version=1,
            )

            # persist transformation function in backend
            plus_one_meta.save()
            ```

        Note: Lazy
            This method is lazy and does not persist the transformation function in the feature store on its own.
            To materialize the transformation function and save call the `save()` method of the transformation function metadata object.

        Parameters:
            transformation_function: Hopsworks UDF.
            version: Version of the transformation function to create.

        Returns:
            The TransformationFunction metadata object.
        """
        return TransformationFunction(
            featurestore_id=self._id,
            hopsworks_udf=transformation_function,
            version=version,
        )

    @public
    @usage._method_logger
    def get_transformation_function(
        self,
        name: str,
        version: int | None = None,
    ) -> TransformationFunction:
        """Get  transformation function metadata object.

        Example: Get transformation function by name
            This will default to version 1.

            ```python
            # get feature store instance
            fs = ...

            # get transformation function metadata object
            plus_one_fn = fs.get_transformation_function(name="plus_one")
            ```

        Example: Get built-in transformation function min max scaler
            ```python
            # get feature store instance
            fs = ...

            # get transformation function metadata object
            min_max_scaler_fn = fs.get_transformation_function(name="min_max_scaler")
            ```

        Example: Get transformation function by name and version
            ```python
            # get feature store instance
            fs = ...

            # get transformation function metadata object
            min_max_scaler = fs.get_transformation_function(name="min_max_scaler", version=2)
            ```

        You can define in the feature view transformation functions as dict, where key is feature name and value is online transformation function instance.
        Then the transformation functions are applied when you read training data, get batch data, or get feature vector(s).

        Example: Attach transformation functions to the feature view
            ```python
            # get feature store instance
            fs = ...

            # define query object
            query = ...

            # get transformation function metadata object
            min_max_scaler = fs.get_transformation_function(name="min_max_scaler", version=1)

            # attach transformation functions
            feature_view = fs.create_feature_view(
                name='feature_view_name',
                query=query,
                labels=["target_column"],
                transformation_functions=[min_max_scaler("feature1")]
            )
            ```

        Built-in transformation functions are attached in the same way.
        The only difference is that it will compute the necessary statistics for the specific function in the background.
        For example min and max values for `min_max_scaler`; mean and standard deviation for `standard_scaler` etc.

        Example: Attach built-in transformation functions to the feature view
            ```python
            # get feature store instance
            fs = ...

            # define query object
            query = ...

            # retrieve transformation functions
            min_max_scaler = fs.get_transformation_function(name="min_max_scaler")
            standard_scaler = fs.get_transformation_function(name="standard_scaler")
            robust_scaler = fs.get_transformation_function(name="robust_scaler")
            label_encoder = fs.get_transformation_function(name="label_encoder")

            # attach built-in transformation functions while creating feature view
            feature_view = fs.create_feature_view(
                name='transactions_view',
                query=query,
                labels=["fraud_label"],
                transformation_functions = [
                    label_encoder("category_column"),
                    robust_scaler("weight"),
                    min_max_scaler("age"),
                    standard_scaler("salary")
                ]
            )
            ```

        Parameters:
            name: Name of transformation function.
            version:
                Version of transformation function.
                Optional, if not provided all functions that match to provided name will be retrieved.

        Returns:
            The TransformationFunction metadata object.
        """
        return self._transformation_function_engine._get_transformation_fn(
            name, version
        )

    @public
    @usage._method_logger
    def get_transformation_functions(self) -> list[TransformationFunction]:
        """Get  all transformation functions metadata objects.

        Example: Get all transformation functions
            ```python
            # get feature store instance
            fs = ...

            # get all transformation functions
            list_transformation_fns = fs.get_transformation_functions()
            ```

        Returns:
            List of transformation function instances.
        """
        return self._transformation_function_engine._get_transformation_fns()

    @public
    @usage._method_logger
    def create_feature_view(
        self,
        name: str,
        query: Query,
        version: int | None = None,
        description: str | None = "",
        labels: list[str] | None = None,
        inference_helper_columns: list[str] | None = None,
        training_helper_columns: list[str] | None = None,
        transformation_functions: (
            list[TransformationFunction | HopsworksUdf] | None
        ) = None,
        logging_enabled: bool | None = False,
        max_feature_age: timedelta | None = None,
        extra_log_columns: list[feature.Feature] | list[dict[str, str]] | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
        logging_materialization_interval: str | None = None,
        logging_transport: str | None = None,
    ) -> feature_view.FeatureView:
        """Create a feature view metadata object and saved it to hopsworks.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            # get the feature group instances
            fg1 = fs.get_or_create_feature_group(...)
            fg2 = fs.get_or_create_feature_group(...)

            # construct the query
            query = fg1.select_all().join(fg2.select_all())

            # define the transformation function as a Hopsworks's UDF
            @udf(int)
            def plus_one(value):
                return value + 1

            # construct list of "transformation functions" on features
            transformation_functions = [plus_one("feature1"), plus_one("feature1"))]

            feature_view = fs.create_feature_view(
                name='air_quality_fv',
                version=1,
                transformation_functions=transformation_functions,
                query=query
            )
            ```

        Example:
            ```python
            # get feature store instance
            fs = ...

            # define query object
            query = ...

            # define list of transformation functions
            mapping_transformers = ...

            # create feature view
            feature_view = fs.create_feature_view(
                name='feature_view_name',
                version=1,
                transformation_functions=mapping_transformers,
                query=query
            )
            ```

        Warning:
            `as_of` argument in the `Query` will be ignored because feature view does not support time travel query.

        Parameters:
            name: Name of the feature view to create.
            query: Feature store `Query`.
            version: Version of the feature view to create, defaults to `None` and will create the feature view with incremented version from the last version in the feature store.
            description: A string describing the contents of the feature view to improve discoverability for Data Scientists.
            labels:
                A list of feature names constituting the prediction label/feature of the feature view.
                When replaying a `Query` during model inference, the label features can be omitted from the feature vector retrieval.
                Defaults to `[]`, no label.
            inference_helper_columns:
                A list of feature names that are not used in training the model itself but can be used during batch or online inference for extra information.
                Inference helper column name(s) must be part of the `Query` object.
                If inference helper column name(s) belong to feature group that is part of a `Join` with `prefix` defined, then this prefix needs to be prepended to the original column name when defining `inference_helper_columns` list.
                When replaying a `Query` during model inference, the inference helper columns optionally can be omitted during batch (`get_batch_data`) and will be omitted during online  inference (`get_feature_vector(s)`).
                To get inference helper column(s) during online inference use `get_inference_helper(s)` method.
                Defaults to `[], no helper columns.
            training_helper_columns:
                A list of feature names that are not the part of the model schema itself but can be used during training as a helper for extra information.
                Training helper column name(s) must be part of the `Query` object.
                If training helper column name(s) belong to feature group that is part of a `Join` with `prefix` defined, then this prefix needs to prepended to the original column name when defining `training_helper_columns` list.
                When replaying a `Query` during model inference, the training helper columns will be omitted during both batch and online inference.
                Training helper columns can be optionally fetched with training data.
                For more details see documentation for feature view's get training data methods.
                Defaults to `[]`, no training helper columns.
            transformation_functions:
                Model-dependent transformation functions attached to the feature view.
                Each function should be defined using the hopsworks [`@udf`][hsfs.hopsworks_udf.udf] decorator.
                Transformation functions can be chained by using the output of one function as the input to another.
                Chained transformations are automatically organized into a DAG where independent transformations run in parallel.
                Use [`FeatureView.visualize_transformations`][hsfs.feature_view.FeatureView.visualize_transformations] to inspect the execution order.
            logging_enabled: If true, enable feature logging for the feature view.
            max_feature_age: How stale a looked-up row may be, relative to the time it is
                looked up as of, for reads anchored on a `spine_df`. A feature group whose
                newest row at or before that time is older than this returns `NULL` instead of
                a stale value. One `timedelta` for the whole view. Set here rather than per
                call, so a training set and an inference read cannot be built with different
                bounds. Unbounded by default.
            extra_log_columns:
                Extra columns to be logged in addition to the features used in the feature view.
                It can be a list of Feature objects or list a dictionaries that contains the the name and type of the columns as keys.
                Defaults to `None`, no extra log columns. Setting this argument implicitly enables feature logging.
            tags:
                Optionally, define tags for the feature view. Tags can be provided as:
                - A single Tag object
                - A dictionary with 'name' and 'value' keys (e.g., {"name": "tag1", "value": "value1"})
                - A list of Tag objects
                - A list of dictionaries with 'name' and 'value' keys
                Tags will be attached to the feature view after it is saved.
            logging_materialization_interval: How often the logs are written to the offline store, `"hour"` or `"day"`.
            logging_transport: How logged rows reach the logging feature group, `"realtime"` or `"job"`; `None` keeps the platform default.
                Only used when `logging_enabled` is true; `None` keeps the platform default.

        Returns:
            The feature view metadata object.
        """
        normalized_tags = self._normalize_tags(tags)

        feat_view = feature_view.FeatureView(
            name=name,
            query=query,
            featurestore_id=self._id,
            version=version,
            description=description,
            labels=labels or [],
            inference_helper_columns=inference_helper_columns or [],
            training_helper_columns=training_helper_columns or [],
            transformation_functions=transformation_functions or {},
            featurestore_name=self._name,
            # The backend enables logging on the platform transport while it
            # saves the view; a view that names its transport enables it after.
            logging_enabled=logging_enabled and logging_transport is None,
            max_feature_age=max_feature_age,
            extra_log_columns=extra_log_columns if logging_transport is None else None,
            tags=normalized_tags,
        )
        feat_view = self._feature_view_engine._save(feat_view)
        if (logging_enabled or extra_log_columns) and logging_transport is not None:
            feat_view.enable_logging(
                extra_log_columns=extra_log_columns,
                materialization_interval=logging_materialization_interval,
                transport=logging_transport,
            )
        elif logging_enabled and logging_materialization_interval is not None:
            feat_view.set_log_materialization_interval(logging_materialization_interval)
        return feat_view

    @public
    @usage._method_logger
    def get_or_create_feature_view(
        self,
        name: str,
        query: Query,
        version: int,
        description: str | None = "",
        labels: list[str] | None = None,
        inference_helper_columns: list[str] | None = None,
        training_helper_columns: list[str] | None = None,
        transformation_functions: dict[str, TransformationFunction] | None = None,
        logging_enabled: bool | None = False,
        max_feature_age: timedelta | None = None,
        extra_log_columns: list[feature.Feature] | list[dict[str, str]] | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
        logging_materialization_interval: str | None = None,
        logging_transport: str | None = None,
    ) -> feature_view.FeatureView:
        """Get feature view metadata object or create a new one if it doesn't exist.

        This method doesn't update existing feature view metadata object.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            feature_view = fs.get_or_create_feature_view(
                name='bitcoin_feature_view',
                version=1,
                transformation_functions=transformation_functions,
                query=query
            )
            ```

        Parameters:
            name: Name of the feature view to create.
            query: Feature store `Query`.
            version: Version of the feature view to create.
            description: A string describing the contents of the feature view to improve discoverability for Data Scientists.
            labels:
                A list of feature names constituting the prediction label/feature of the feature view.
                When replaying a `Query` during model inference, the label features can be omitted from the feature vector retrieval.
                Defaults to `[]`, no label.
            inference_helper_columns:
                A list of feature names that are not used in training the model itself but can be used during batch or online inference for extra information.
                Inference helper column name(s) must be part of the `Query` object.
                If inference helper column name(s) belong to feature group that is part of a `Join` with `prefix` defined, then this prefix needs to be prepended to the original column name when defining `inference_helper_columns` list.
                When replaying a `Query` during model inference, the inference helper columns optionally can be omitted during batch (`get_batch_data`) and will be omitted during online  inference (`get_feature_vector(s)`).
                To get inference helper column(s) during online inference use `get_inference_helper(s)` method.
                Defaults to `[], no helper columns.
            training_helper_columns:
                A list of feature names that are not the part of the model schema itself but can be used during training as a helper for extra information.
                Training helper column name(s) must be part of the `Query` object.
                If training helper column name(s) belong to feature group that is part of a `Join` with `prefix` defined, then this prefix needs to prepended to the original column name when defining `training_helper_columns` list.
                When replaying a `Query` during model inference, the training helper columns will be omitted during both batch and online inference.
                Training helper columns can be optionally fetched with training data.
                For more details see documentation for feature view's get training data methods.
                Defaults to `[]`, no training helper columns.
            transformation_functions:
                Model-dependent transformation functions attached to the feature view.
                Each function should be defined using the hopsworks [`@udf`][hsfs.hopsworks_udf.udf] decorator.
                Transformation functions can be chained by using the output of one function as the input to another.
                Chained transformations are automatically organized into a DAG where independent transformations run in parallel.
                Use [`FeatureView.visualize_transformations`][hsfs.feature_view.FeatureView.visualize_transformations] to inspect the execution order.
            logging_enabled: If true, enable feature logging for the feature view.
            max_feature_age: How stale a looked-up row may be, relative to the time it is
                looked up as of, for reads anchored on a `spine_df`. A feature group whose
                newest row at or before that time is older than this returns `NULL` instead of
                a stale value. One `timedelta` for the whole view. Set here rather than per
                call, so a training set and an inference read cannot be built with different
                bounds. Unbounded by default.
            extra_log_columns:
                Extra columns to be logged in addition to the features used in the feature view.
                It can be a list of Feature objects or list a dictionaries that contains the the name and type of the columns as keys.
                Defaults to `None`, no extra log columns.
                Setting this argument implicitly enables feature logging.
            tags:
                Optionally, define tags for the feature view. Tags can be provided as:
                - A single Tag object
                - A dictionary with 'name' and 'value' keys (e.g., {"name": "tag1", "value": "value1"})
                - A list of Tag objects
                - A list of dictionaries with 'name' and 'value' keys
                Tags will be attached to the feature view after it is saved.
            logging_materialization_interval: How often the logs are written to the offline store, `"hour"` or `"day"`.
            logging_transport: How logged rows reach the logging feature group, `"realtime"` or `"job"`; `None` keeps the platform default.
                Only used when `logging_enabled` is true; `None` keeps the platform default.

        Returns:
            The feature view metadata object.
        """
        fv_object = self._feature_view_engine._get(name, version)
        if not fv_object:
            fv_object = self.create_feature_view(
                name=name,
                query=query,
                version=version,
                description=description,
                labels=labels or [],
                inference_helper_columns=inference_helper_columns or [],
                training_helper_columns=training_helper_columns or [],
                transformation_functions=transformation_functions or [],
                logging_enabled=logging_enabled,
                max_feature_age=max_feature_age,
                extra_log_columns=extra_log_columns,
                tags=tags,
                logging_materialization_interval=logging_materialization_interval,
                logging_transport=logging_transport,
            )
        return fv_object

    @public
    @usage._method_logger
    def get_feature_view(
        self, name: str, version: int = None
    ) -> feature_view.FeatureView:
        """Get a feature view entity from the feature store.

        Getting a feature view from the Feature Store means getting its metadata.

        Example:
            ```python
            # get feature store instance
            fs = ...

            # get feature view instance
            feature_view = fs.get_feature_view(
                name='feature_view_name',
                version=1
            )
            ```

        Parameters:
            name: Name of the feature view to get.
            version: Version of the feature view to retrieve, defaults to `None` and will return the `version=1`.

        Returns:
            The feature view metadata object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if version is None:
            warnings.warn(
                f"No version provided for getting feature view `{name}`, defaulting to `{self.DEFAULT_VERSION}`.",
                util.VersionWarning,
                stacklevel=1,
            )
            version = self.DEFAULT_VERSION
        feature_view_object = self._feature_view_engine._get(name, version)
        if feature_view_object:
            util._check_missing_mandatory_tags(
                feature_view_object.missing_mandatory_tags
            )
        return feature_view_object

    @public
    @usage._method_logger
    def get_feature_views(self, name: str) -> list[feature_view.FeatureView]:
        """Get a list of all versions of a feature view entity from the feature store.

        Getting a feature view from the Feature Store means getting its metadata.

        Example:
            ```python
            # get feature store instance
            fs = ...

            # get a list of all versions of a feature view
            feature_view = fs.get_feature_views(
                name='feature_view_name'
            )
            ```

        Parameters:
            name: Name of the feature view to get.

        Returns:
            List of feature view metadata objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._feature_view_engine._get(name)

    def _disable_hopsworks_feature_query_service_client(self):
        """Disable Hopsworks feature query service for the current session. This behaviour is not persisted on reset."""
        from hsfs.core import arrow_flight_client

        arrow_flight_client._disable_feature_query_service_client()

    def _reset_hopsworks_feature_query_service_client(self):
        """Reset Hopsworks feature query service for the current session."""
        from hsfs.core import arrow_flight_client

        arrow_flight_client._close()
        arrow_flight_client._get_instance()

    @public
    def create_chart(
        self, title: str, description: str, url: str, job_id: int | None = None
    ) -> None:
        """Create a chart in the feature store.

        Registers an HTML file as a chart in Hopsworks.
        This enables it to be used in a `Dashboard`.

        Each chart with a set `job_id` has a refresh button which triggers the job and redraws the chart once the job finishes.
        You can use this job to conviniently extract and prepare the data from Hopsworks Feature Store using its Python API.
        Once the data is acquired, it can be put into JSON to simplify the Javascript code in the HTML.

        Note: Jobless charts
            Although charts can be created without a data preparation job, such charts are not suited to visualize data stored in Hopsworks.
            Jobless charts can be useful, for example, in case you want to display data which is already available in JSON via a REST API of an external service, or if the chart is completely static.
            Jobless charts do not have a refresh button attached to them.

        Example:
            ```python
            # get feature store instance
            fs = ...

            # create a chart
            fs.create_chart(
                title="My Chart",
                description="This is my chart description",
                url="/Resources/chart.html"
            )
            ```

        Parameters:
            title: Title of the chart.
            description: Description of the chart.
            url: URL where the chart is hosted or can be accessed.
            job_id: ID of the job that prepares the data to be displayed in the chart.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        chart = Chart(
            title=title,
            description=description,
            url=url,
            job=Job(id=job_id) if job_id else None,
        )
        return ChartApi()._create_chart(chart)

    @public
    def get_charts(self) -> list[Chart]:
        """Get all charts in the feature store.

        Example:
            ```python
            # get feature store instance
            fs = ...

            # get all charts
            charts = fs.get_charts()
            ```

        Returns:
            List of chart metadata objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return ChartApi()._get_charts()

    @public
    def get_chart(self, chart_id: int) -> Chart:
        """Get a chart by its ID.

        Example:
            ```python
            # get feature store instance
            fs = ...

            # get a specific chart
            chart = fs.get_chart(chart_id=123)
            ```

        Parameters:
            chart_id: ID of the chart to retrieve.

        Returns:
            The chart metadata object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return ChartApi()._get_chart(chart_id)

    @public
    def create_dashboard(self, name: str, charts: list[Chart] | None = None) -> None:
        """Create a dashboard in the feature store.

        Example:
            ```python
            # get feature store instance
            fs = ...

            chart = fs.get_chart(chart_id=321)
            chart.width = 12
            chart.height = 8
            chart.x = 0
            chart.y = 0

            # create a dashboard
            fs.create_dashboard(
                name="My Dashboard",
                charts=[chart]  # optional
            )
            ```

        Parameters:
            name: Name of the dashboard.
            charts: List of charts to include in the dashboard.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        dashboard = Dashboard(
            name=name,
            charts=charts,
        )
        return DashboardApi()._create_dashboard(dashboard)

    @public
    def get_dashboards(self) -> list[Dashboard]:
        """Get all dashboards in the feature store.

        Example:
            ```python
            # get feature store instance
            fs = ...

            # get all dashboards
            dashboards = fs.get_dashboards()
            ```

        Returns:
            List of dashboard metadata objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return DashboardApi()._get_dashboards()

    @public
    def get_dashboard(self, dashboard_id: int) -> Dashboard:
        """Get a dashboard by its ID.

        Example:
            ```python
            # get feature store instance
            fs = ...

            # get a specific dashboard
            dashboard = fs.get_dashboard(dashboard_id=123)
            ```

        Parameters:
            dashboard_id: ID of the dashboard to retrieve.

        Returns:
            The dashboard metadata object.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return DashboardApi()._get_dashboard(dashboard_id)

    @public
    @property
    def id(self) -> int:
        """Id of the feature store."""
        return self._id

    @public
    @property
    def name(self) -> str:
        """Name of the feature store."""
        return self._name

    @public
    @property
    def project_name(self) -> str:
        """Name of the project in which the feature store is located."""
        return self._project_name

    @public
    @property
    def project_id(self) -> int:
        """Id of the project in which the feature store is located."""
        return self._project_id

    @public
    @property
    def online_featurestore_name(self) -> str | None:
        """Name of the online feature store database."""
        return self._online_feature_store_name

    @public
    @property
    def online_enabled(self) -> bool:
        """Indicator whether online feature store is enabled."""
        return self._online_enabled

    @public
    @property
    def offline_featurestore_name(self) -> str:
        """Name of the offline feature store database."""
        return self._offline_feature_store_name

    @public
    @usage._method_logger
    def search(
        self,
        search_term: str = None,
        keyword_filter: str | list[str] | None = None,
        tag_filter: dict[str, str]
        | list[dict[str, str] | search_api.TagSearchFilter]
        | None = None,
        offset: int = 0,
        limit: int = 100,
        global_search: bool = False,
    ) -> search_api.FeaturestoreSearchResult:
        """Search for feature groups, feature views, training datasets and features.

        Parameters:
           search_term: the term to search for.
           keyword_filter: filter results by keywords. Can be a single string or an array of strings.
           tag_filter: filter results by tags. Can be a single dictionary, an array of dictionaries,
                or an array of TagSearchFilter objects. Each tag filter requires: ``name`` (the tag
                schema name as defined by Hopsworks Admin), ``key`` (the property within that tag
                schema), and ``value`` (the value to match).
           offset: the number of results to skip (default is 0).
           limit: the number of search results to return (default is 100).
           global_search: By default is false - search in current project only. Set to true if you want to search over all projects

        Returns:
           `FeaturestoreSearchResult`: The search results containing lists of metadata objects for feature groups, feature views, training datasets, and features.

        Raises:
           `hopsworks.client.exceptions.RestAPIError`: If the backend encounters an error when handling the request

        Example:
        ```python
        import hopsworks

        project = hopsworks.login()
        fs = project.get_feature_store()

        # Simple search
        result = fs.search("search-term")

        # Access results
        for fg_meta in result.feature_groups:
           print(f"Feature Group: {fg_meta.name} v{fg_meta.version}")
           print(f"Description: {fg_meta.description}")
           print(f"Highlights: {fg_meta.highlights}")

           # Get the same FeatureGroup object as returned by featurestore.get_feature_group
           fg = fg_meta.get()

        # Search with a single keyword (string)
        result = fs.search("search-term", keyword_filter="ml")

        # Search with multiple keywords (array of strings)
        result = fs.search("search-term", keyword_filter=["ml", "production"])

        # Search with tag filter as a single dictionary
        result = fs.search(
           "search-term",
           tag_filter={"name": "tag1", "key": "environment", "value": "production"}
        )

        # Search with tag filter as an array of dictionaries
        result = fs.search(
           "search-term",
           tag_filter=[
               {"name": "tag1", "key": "environment", "value": "production"},
               {"name": "tag2", "key": "version", "value": "v1.0"}
           ]
        )

        # Search with TagSearchFilter objects
        from hsfs.core.search_api import TagSearchFilter
        tags = [
           TagSearchFilter(name="tag1", key="environment", value="production"),
           TagSearchFilter(name="tag2", key="version", value="v1.0")
        ]
        result = fs.search("search-term", tag_filter=tags)

        # Search with both keyword_filter and tag_filter
        result = fs.search(
           "search-term",
           keyword_filter=["ml", "production"],
           tag_filter=tags
        )
        ```
        """
        return self._search_api.feature_store(
            search_term=search_term,
            tag_filter=tag_filter,
            keyword_filter=keyword_filter,
            offset=offset,
            limit=limit,
            global_search=global_search,
        )

    @public
    @usage._method_logger
    def search_feature_groups(
        self,
        search_term: str = None,
        keyword_filter: str | list[str] | None = None,
        tag_filter: dict[str, str]
        | list[dict[str, str] | search_api.TagSearchFilter]
        | None = None,
        offset: int = 0,
        limit: int = 100,
        global_search: bool = False,
    ) -> list[search_api.FeatureGroupSearchResult]:
        """Search for feature groups only.

        Parameters:
            search_term: the term to search for.
            keyword_filter: filter results by keywords. Can be a single string or an array of strings.
            tag_filter: filter results by tags. Can be a single dictionary, an array of dictionaries,
                or an array of TagSearchFilter objects. Each tag filter requires: ``name`` (the tag
                schema name as defined by Hopsworks Admin), ``key`` (the property within that tag
                schema), and ``value`` (the value to match).
            offset: the number of results to skip (default is 0).
            limit: the number of search results to return (default is 100).
            global_search: By default is false - search in current project only. Set to true if you want to search over all projects

        Returns:
            `List`: A list of metadata objects for feature groups matching the search criteria.

        Raises:
            `hopsworks.client.exceptions.RestAPIError`: If the backend encounters an error when handling the request

        Example:
        ```python
        import hopsworks

        project = hopsworks.login()
        fs = project.get_feature_store()

        # Search for feature groups
        fg_metas = fs.search_feature_groups("customer")

        for fg_meta in fg_metas:
            print(f"Feature Group: {fg_meta.name} v{fg_meta.version}")

            # Get the same FeatureGroup object as returned by featurestore.get_feature_group
            fg = fg_meta.get()
        ```
        """
        return self._search_api.feature_groups(
            search_term=search_term,
            tag_filter=tag_filter,
            keyword_filter=keyword_filter,
            offset=offset,
            limit=limit,
            global_search=global_search,
        )

    @public
    @usage._method_logger
    def search_feature_views(
        self,
        search_term: str = None,
        keyword_filter: str | list[str] | None = None,
        tag_filter: dict[str, str]
        | list[dict[str, str] | search_api.TagSearchFilter]
        | None = None,
        offset: int = 0,
        limit: int = 100,
        global_search: bool = False,
    ) -> list[search_api.FeatureViewSearchResult]:
        """Search for feature views only.

        Parameters:
            search_term: the term to search for.
            keyword_filter: filter results by keywords. Can be a single string or an array of strings.
            tag_filter: filter results by tags. Can be a single dictionary, an array of dictionaries,
                or an array of TagSearchFilter objects. Each tag filter requires: ``name`` (the tag
                schema name as defined by Hopsworks Admin), ``key`` (the property within that tag
                schema), and ``value`` (the value to match).
            offset: the number of results to skip (default is 0).
            limit: the number of search results to return (default is 100).
            global_search: By default is false - search in current project only. Set to true if you want to search over all projects

        Returns:
            `List`: A list of metadata objects for feature views matching the search criteria.

        Raises:
            `hopsworks.client.exceptions.RestAPIError`: If the backend encounters an error when handling the request

        Example:
        ```python
        import hopsworks

        project = hopsworks.login()
        fs = project.get_feature_store()

        # Search for feature views
        fv_metas = fs.search_feature_views("customer")

        for fv_meta in fv_metas:
            print(f"Feature View: {fv_meta.name} v{fv_meta.version}")

            # Get the same FeatureView object as returned by featurestore.get_feature_view
            fv = fv_meta.get()
        ```
        """
        return self._search_api.feature_views(
            search_term=search_term,
            tag_filter=tag_filter,
            keyword_filter=keyword_filter,
            offset=offset,
            limit=limit,
            global_search=global_search,
        )

    @public
    @usage._method_logger
    def search_training_datasets(
        self,
        search_term: str = None,
        keyword_filter: str | list[str] | None = None,
        tag_filter: dict[str, str]
        | list[dict[str, str] | search_api.TagSearchFilter]
        | None = None,
        offset: int = 0,
        limit: int = 100,
        global_search: bool = False,
    ) -> list[search_api.TrainingDatasetSearchResult]:
        """Search for training datasets only.

        Parameters:
            search_term: the term to search for.
            keyword_filter: filter results by keywords. Can be a single string or an array of strings.
            tag_filter: filter results by tags. Can be a single dictionary, an array of dictionaries,
                or an array of TagSearchFilter objects. Each tag filter requires: ``name`` (the tag
                schema name as defined by Hopsworks Admin), ``key`` (the property within that tag
                schema), and ``value`` (the value to match).
            offset: the number of results to skip (default is 0).
            limit: the number of search results to return (default is 100).
            global_search: By default is false - search in current project only. Set to true if you want to search over all projects

        Returns:
            `List`: A list of metadata objects for training datasets matching the search criteria.

        Raises:
            `hopsworks.client.exceptions.RestAPIError`: If the backend encounters an error when handling the request

        Example:
        ```python
        import hopsworks

        project = hopsworks.login()
        fs = project.get_feature_store()

        # Search for training datasets
        td_metas = fs.search_training_datasets("model")

        for td_meta in td_metas:
            print(f"Training Dataset: {td_meta.name} v{td_meta.version}")

            # Get the same TrainingDataset object as returned by featurestore.get_training_dataset
            td = td_meta.get()
        ```
        """
        return self._search_api.training_datasets(
            search_term=search_term,
            tag_filter=tag_filter,
            keyword_filter=keyword_filter,
            offset=offset,
            limit=limit,
            global_search=global_search,
        )

    @public
    @usage._method_logger
    def search_features(
        self,
        search_term: str = None,
        keyword_filter: str | list[str] | None = None,
        tag_filter: dict[str, str]
        | list[dict[str, str] | search_api.TagSearchFilter]
        | None = None,
        offset: int = 0,
        limit: int = 100,
        global_search: bool = False,
    ) -> list[search_api.FeatureSearchResult]:
        """Search for features only.

        Parameters:
            search_term: the term to search for.
            keyword_filter: filter results by keywords. Can be a single string or an array of strings.
            tag_filter: filter results by tags. Can be a single dictionary, an array of dictionaries,
                or an array of TagSearchFilter objects. Each tag filter requires: ``name`` (the tag
                schema name as defined by Hopsworks Admin), ``key`` (the property within that tag
                schema), and ``value`` (the value to match).
            offset: the number of results to skip (default is 0).
            limit: the number of search results to return (default is 100).
            global_search: By default is false - search in current project only. Set to true if you want to search over all projects

        Returns:
            `List`: A list of features matching the search criteria.

        Raises:
            `hopsworks.client.exceptions.RestAPIError`: If the backend encounters an error when handling the request

        Example:
        ```python
        import hopsworks

        project = hopsworks.login()
        fs = project.get_feature_store()

        # Search for features
        features = fs.search_features("age")

        for feature in features:
            print(f"Feature: {feature.name}")
        ```
        """
        return self._search_api.features(
            search_term=search_term,
            tag_filter=tag_filter,
            keyword_filter=keyword_filter,
            offset=offset,
            limit=limit,
            global_search=global_search,
        )

    @public
    @usage._method_logger
    def get_all_keywords(self) -> list[str]:
        """Retrieve the keyword vocabulary in use across the whole cluster.

        Despite being accessed through a feature store, the vocabulary is cluster-wide, not project-scoped: it contains every keyword attached to any artifact in any project.

        Returns:
            List of keywords.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return keywords_api.KeywordsApi()._get_all()
