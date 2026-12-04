#
#   Copyright 2025 Hopsworks AB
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
import textwrap
from typing import TYPE_CHECKING, Any

import humps
from hopsworks_apigen import public
from hopsworks_common import util
from hopsworks_common.core.rest_endpoint import RestEndpointConfig
from hsfs import storage_connector as sc


if TYPE_CHECKING:
    from hopsworks_common.job import Job
    from hopsworks_common.job_schedule import JobSchedule
    from hopsworks_common.tag import Tag
    from hsfs import feature_group as fg
    from hsfs.core import data_source_data as dsd
    from hsfs.core.explicit_provenance import Links
    from hsfs.core.inferred_metadata import InferredMetadata
    from hsfs.core.multi_table_ingestion import MultiTableIngestionJob
    from hsfs.training_dataset import TrainingDataset


@public
class DataSource:
    """Metadata object used to provide data source information.

    You can obtain data sources using [`FeatureStore.get_data_source`][hsfs.feature_store.FeatureStore.get_data_source].

    The DataSource class encapsulates the details of a data source that can be used for reading or writing data.
    It supports various types of sources, such as SQL queries, database tables, file paths, and storage connectors.

    For **Google Sheets** connectors, construct a DataSource directly and pass it to
    [`FeatureStore.create_feature_group`][hsfs.feature_store.FeatureStore.create_feature_group]
    with `sink_enabled=True`:

    ```python
    from hsfs.core.data_source import DataSource

    connector = fs.get_storage_connector("my_google_sheets_connector")

    fg = fs.create_feature_group(
        name="budget_actuals",
        version=1,
        primary_key=["id"],
        data_source=DataSource(
            storage_connector=connector,
            table="Q1 Actuals",          # sheet tab name (required)
            spreadsheet_id="1BxiMVs…",  # omit if already set on the connector
        ),
        sink_enabled=True,
    )
    fg.save()
    fg.sink_job.run()
    ```

    Parameters:
        query: SQL query string for the data source, if applicable.
        database: Name of the database containing the data source.
        group: Group or schema name for the data source.
        table: Table name for the data source.
            For Google Sheets connectors this is the sheet tab name.
        path: File system path for the data source.
        storage_connector: Storage connector object holds configuration for accessing the data source.
        metrics: List of metric column names for the data source.
        dimensions: List of dimension column names for the data source.
        rest_endpoint: REST endpoint configuration for the data source.
        spreadsheet_id: Google Spreadsheet ID for Google Sheets data sources.
            Only required when the spreadsheet ID was not set on the connector itself; the connector-level value is used otherwise.
        catalog: Glue data source whose Data Catalog holds the table, while `storage_connector` (S3 or GCS) holds its files.
    """

    def __init__(
        self,
        query: str | None = None,
        database: str | None = None,
        group: str | None = None,
        table: str | None = None,
        path: str | None = None,
        format: str | None = None,
        storage_connector: sc.StorageConnector | dict[str, Any] | None = None,
        metrics: list[str] | None = None,
        dimensions: list[str] | None = None,
        rest_endpoint: RestEndpointConfig | dict | None = None,
        spreadsheet_id: str | None = None,
        catalog: sc.StorageConnector | dict[str, Any] | None = None,
        **kwargs,
    ):
        """Initialize a DataSource object.

        Parameters:
            query: SQL query string for the data source, if applicable.
            database: Name of the database containing the data source.
            group: Group or schema name for the data source.
            table: Table name for the data source.
            path: File system path for the data source.
            format: Format of the data source (e.g., "hudi", "delta", "csv", "parquet", "orc", "avro").
            storage_connector: Storage connector object holds configuration for accessing the data source.
            metrics: List of metric column names for the data source.
            dimensions: List of dimension column names for the data source.
            rest_endpoint: REST endpoint configuration for the data source.
            spreadsheet_id: Google Spreadsheet ID for Google Sheets data sources.
            catalog: Glue data source whose Data Catalog holds the table, while `storage_connector` holds its files.
            **kwargs: Additional keyword arguments.
        """
        self._query = query
        self._database = database
        self._group = group
        self._table = table
        self._path = path
        self._format = format
        if storage_connector is not None and isinstance(storage_connector, dict):
            self._storage_connector = sc.StorageConnector.from_response_json(
                storage_connector
            )
        else:
            self._storage_connector: sc.StorageConnector = storage_connector
        self._metrics = metrics or []
        self._dimensions = dimensions or []
        self._rest_endpoint = (
            RestEndpointConfig.from_response_json(rest_endpoint)
            if isinstance(rest_endpoint, dict)
            else rest_endpoint
        )
        self._spreadsheet_id = spreadsheet_id
        self._catalog: sc.StorageConnector | None = (
            sc.StorageConnector.from_response_json(catalog)
            if isinstance(catalog, dict)
            else catalog
        )
        # The backend returns the catalog as a reference without settings or credentials.
        self._catalog_hydrated = False

    @classmethod
    def from_response_json(
        cls,
        json_dict: dict[str, Any],
        storage_connector: sc.StorageConnector | None = None,
    ) -> DataSource | list[DataSource] | None:
        """Create a DataSource object (or list of objects) from a JSON response.

        Parameters:
            json_dict: The JSON dictionary from the API response.
            storage_connector: The storage connector object.

        Returns:
            The created object(s), or None if input is None.
        """
        if json_dict is None:
            return None  # TODO: change to [] and fix the tests

        json_decamelized: dict = humps.decamelize(json_dict)

        if "items" not in json_decamelized:
            data_source = cls(**json_decamelized)
            if storage_connector is not None:
                data_source.storage_connector = storage_connector
            return data_source

        return [
            DataSource.from_response_json(item, storage_connector)
            for item in json_decamelized["items"]
        ]

    def to_dict(self) -> dict:
        """Convert the DataSource object to a dictionary.

        Returns:
            Dictionary representation of the object.
        """
        ds_meta_dict = {
            "query": self._query,
            "database": self._database,
            "group": self._group,
            "table": self._table,
            "path": self._path,
            "format": self._format,
            "metrics": self._metrics,
            "dimensions": self._dimensions,
            "restEndpoint": (
                self._rest_endpoint.to_dict() if self._rest_endpoint else None
            ),
            "spreadsheetId": self._spreadsheet_id,
        }
        if self._storage_connector:
            ds_meta_dict["storageConnector"] = self._storage_connector.to_dict()
        if self._catalog:
            # The base payload names the catalog without its credentials.
            ds_meta_dict["catalog"] = sc.StorageConnector.to_dict(self._catalog)
        return ds_meta_dict

    def json(self) -> str:
        """Serialize the DataSource object to a JSON string.

        Returns:
            JSON string representation of the object.
        """
        return json.dumps(self, cls=util.Encoder)

    @public
    @property
    def query(self) -> str | None:
        """Get or set the SQL query string for the data source."""
        return self._query

    @query.setter
    def query(self, query: str) -> None:
        self._query = query

    @public
    @property
    def database(self) -> str | None:
        """Get or set the database name for the data source."""
        return self._database

    @database.setter
    def database(self, database: str) -> None:
        self._database = database

    @public
    @property
    def group(self) -> str | None:
        """Get or set the group/schema name for the data source."""
        return self._group

    @group.setter
    def group(self, group: str) -> None:
        self._group = group

    @public
    @property
    def table(self) -> str | None:
        """Get or set the table name for the data source.

        For Google Sheets connectors this is the sheet tab name.
        """
        return self._table

    @table.setter
    def table(self, table: str) -> None:
        self._table = table

    @public
    @property
    def path(self) -> str | None:
        """Get or set the file system path for the data source."""
        return self._path

    @path.setter
    def path(self, path: str) -> None:
        self._path = path

    @public
    @property
    def format(self) -> str | None:
        """Get or set the format of the data source."""
        return self._format

    @format.setter
    def format(self, format: str) -> None:
        self._format = format

    @public
    @property
    def storage_connector(self) -> sc.StorageConnector | None:
        """Get or set the storage connector for the data source."""
        return self._storage_connector

    @storage_connector.setter
    def storage_connector(self, storage_connector: sc.StorageConnector) -> None:
        self._storage_connector = storage_connector

    @public
    @property
    def catalog(self) -> sc.StorageConnector | None:
        """Get or set the Glue data source whose Data Catalog holds the table.

        Without a catalog, a Glue data source as `storage_connector` serves as both the catalog and the storage.
        With one, `storage_connector` is the S3 or GCS data source holding the table files and `path` is relative to it, while the catalog registers the table under `database` and `table` with its own credentials.
        Catalog feature groups support the ICEBERG and DELTA formats for managed feature groups, and existing ICEBERG, DELTA and file tables for external ones.

        Example:
            ```python
            fg = fs.create_feature_group(
                name="transactions",
                version=1,
                primary_key=["id"],
                time_travel_format="ICEBERG",
                data_source=DataSource(
                    storage_connector=fs.get_data_source("gcs").storage_connector,
                    catalog=fs.get_data_source("glue").storage_connector,
                    database="sales",
                    path="transactions",
                ),
            )
            ```
        """
        return self._catalog

    @catalog.setter
    def catalog(self, catalog: sc.StorageConnector | None) -> None:
        self._catalog = catalog
        self._catalog_hydrated = False

    def _hydrated_catalog(self) -> sc.StorageConnector | None:
        """Return the catalog with its settings and credentials, fetching them once per data source."""
        if self._catalog is not None and not self._catalog_hydrated:
            self._catalog._refetch()
            self._catalog_hydrated = True
        return self._catalog

    @public
    def sync(self, **kwargs: Any) -> Job:
        """Copy a Gmail, Outlook or Confluence data source into a Delta feature group with a job.

        Takes the arguments of [`GmailConnector.sync`][hsfs.storage_connector.GmailConnector.sync], [`OutlookConnector.sync`][hsfs.storage_connector.OutlookConnector.sync] or [`ConfluenceConnector.sync`][hsfs.storage_connector.ConfluenceConnector.sync].

        Example:
            ```python
            job = fs.get_data_source("support_inbox").sync(schedule="daily")
            ```

        Returns:
            The sync job.

        Raises:
            ValueError: If the data source is not a Gmail, Outlook or Confluence data source.
        """
        if not isinstance(
            self._storage_connector,
            (sc.GmailConnector, sc.OutlookConnector, sc.ConfluenceConnector),
        ):
            raise ValueError(
                "Only Gmail, Outlook and Confluence data sources can be synced into a feature group."
            )
        return self._storage_connector.sync(**kwargs)

    @public
    def get_databases(self) -> list[str]:
        """Retrieve the list of available databases.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            data_source = fs.get_data_source("test_data_source")

            databases = data_source.get_databases()
            ```

        Returns:
            A list of database names available in the data source.
        """
        return self._storage_connector.get_databases()

    @public
    def get_tables(self, database: str | None = None) -> list[DataSource]:
        """Retrieve the list of tables from the specified database.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            data_source = fs.get_data_source("test_data_source")

            tables = data_source.get_tables()
            ```

        Parameters:
            database:
                The name of the database to list tables from.
                If not provided, the default database is used.

        Returns:
            A list of DataSource objects representing the tables.
        """
        return self._storage_connector.get_tables(database)

    def _describe(self) -> str | None:
        """Name this data source for an error message, by whichever of table, query or path it reads.

        Returns `None` when the source names none of the three, so the caller can
        fall back to whatever it does know about it.
        """
        if self._table:
            return f"table '{self._table}'"
        if self._query:
            query = textwrap.shorten(self._query, width=120, placeholder=" ...")
            return f"query '{query}'"
        if self._path:
            return f"path '{self._path}'"
        return None

    @public
    def get_data(
        self, use_cached: bool = True, file_columns: list[str] | None = None
    ) -> dsd.DataSourceData | None:
        """Retrieve the data from the data source.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            table = fs.get_data_source("test_data_source").get_tables()[0]

            data = table.get_data()
            ```

        Parameters:
            use_cached:
                Whether to use cached data if available.
                Only supported for CRM, Google Sheets, and REST connectors.
                Defaults to `True`.
            file_columns:
                SQL Server only: `varbinary(max)` or `image` columns to store as files, besides the FILESTREAM columns; `[]` for the FILESTREAM columns alone.
                Leave it `None` to read the source schema, as for an external feature group.
                Each file column is returned as a string path feature and a bigint `<column>_size` feature, and the preview shows its size instead of the bytes.

        Returns:
            An object containing the data retrieved from the data source, or `None` when the backend answered with an empty body.

        Raises:
            hopsworks.client.exceptions.DataSourceException: If the schema fetch failed for the data source.
        """
        return self._storage_connector.get_data(
            self, use_cached=use_cached, file_columns=file_columns
        )

    @public
    def get_metadata(self) -> dict:
        """Retrieve metadata information about the data source.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            table = fs.get_data_source("test_data_source").get_tables()[0]

            metadata = table.get_metadata()
            ```

        Returns:
            A dictionary containing metadata about the data source.
        """
        return self._storage_connector.get_metadata(self)

    @public
    def infer_metadata(
        self,
        preview_data: dsd.DataSourceData | None = None,
    ) -> InferredMetadata:
        """Use platform intelligence to infer feature metadata for this data source.

        Calls the same backend used by the "Infer metadata" button in the UI
        when creating an external feature group: an LLM proposes per-column
        renames, Hopsworks types, descriptions, and a suggested primary key
        and event time.

        Example:
            ```python
            fs = ...

            table = fs.get_data_source("test_data_source").get_tables()[0]

            inferred = table.infer_metadata()
            for f in inferred.features:
                print(f.original_name, "->", f.new_name, f.type, f.description)
            print("primary key:", inferred.suggested_primary_key)
            print("event time:", inferred.suggested_event_time)
            print("description:", inferred.suggested_description)
            ```

        Parameters:
            preview_data: Pre-fetched preview data to skip a server round-trip; if `None`, a preview is fetched via `get_data`.

        Returns:
            An object containing the suggested feature renames, types, descriptions, primary key, event time, and feature group description.

        Raises:
            hopsworks.client.exceptions.PlatformIntelligenceException: If platform intelligence is not available to the project, the LLM Gateway cannot be used right now, or the LLM call fails.
        """
        return self._storage_connector.infer_metadata(self, preview_data=preview_data)

    @public
    def new_ingestion_job(
        self,
        name: str,
        *,
        table_parallelism: int = 1,
        environment_name: str | None = None,
        transform_script_path: str | None = None,
        write_mode: str | None = None,
        batch_size: int | None = None,
        sql_source_fetch_chunk_size: int | None = None,
        source_read_workers: int | None = None,
        data_processing_workers: int | None = None,
        max_upload_batch_size_mb: int | None = None,
        sql_table_num_partitions: int | None = None,
        schedule_config: JobSchedule | dict | None = None,
    ) -> MultiTableIngestionJob:
        """Start assembling a multi-table ingestion job for this data source.

        Returns an empty [`MultiTableIngestionJob`][hsfs.core.multi_table_ingestion.MultiTableIngestionJob]
        you attach feature groups to, either by passing it as `sink_job` when creating
        each feature group or by calling
        [`MultiTableIngestionJob.add_target`][hsfs.core.multi_table_ingestion.MultiTableIngestionJob.add_target].
        Nothing is created on the server until you call
        [`MultiTableIngestionJob.save`][hsfs.core.multi_table_ingestion.MultiTableIngestionJob.save], so the
        job is built atomically from the full set of targets.

        The arguments here are the job-level defaults every target inherits unless it
        overrides them.

        Example:
            ```python
            fs = ...
            data_source = fs.get_data_source("hubspot")

            job = data_source.new_ingestion_job(name="hubspot_ingestion", table_parallelism=2)

            fs.get_or_create_feature_group(
                "contacts", version=1, data_source=data_source,
                sink_enabled=True, sink_job=job,
            ).save()
            fs.get_or_create_feature_group(
                "companies", version=1, data_source=data_source,
                sink_enabled=True, sink_job=job,
            ).save()

            job.save()   # creates one job with both feature groups as targets
            job.run()
            ```

        Parameters:
            name: Name of the ingestion job to create.
            table_parallelism: How many tables run at the same time; `1` runs them sequentially.
            environment_name: Python environment the job runs in.
            transform_script_path: Default transformation script path for targets that do not set their own.
            write_mode: Default write mode (`APPEND` or `MERGE`) for targets that do not set their own.
            batch_size: Default write batch size.
            sql_source_fetch_chunk_size: Default source fetch chunk size for SQL sources.
            source_read_workers: Default number of source read workers.
            data_processing_workers: Default number of data processing workers.
            max_upload_batch_size_mb: Default maximum upload batch size in MB.
            sql_table_num_partitions: Default number of read partitions for SQL sources.
            schedule_config: Optional schedule for the job.

        Returns:
            An empty ingestion job to collect targets on.
        """
        from hsfs.core.multi_table_ingestion import MultiTableIngestionJob

        if self._storage_connector is None:
            raise ValueError("The data source has no storage connector to ingest from.")

        return MultiTableIngestionJob(
            self,
            name,
            table_parallelism=table_parallelism,
            environment_name=environment_name,
            transform_script_path=transform_script_path,
            write_mode=write_mode,
            batch_size=batch_size,
            sql_source_fetch_chunk_size=sql_source_fetch_chunk_size,
            source_read_workers=source_read_workers,
            data_processing_workers=data_processing_workers,
            max_upload_batch_size_mb=max_upload_batch_size_mb,
            sql_table_num_partitions=sql_table_num_partitions,
            schedule_config=schedule_config,
        )

    @public
    def estimate_ingestion_resources(
        self,
        feature_group: fg.FeatureGroup | None = None,
        *,
        feature_group_id: int | None = None,
        write_mode: str | None = None,
        loading_strategy: str | None = None,
        batch_size: int | None = None,
        sql_source_fetch_chunk_size: int | None = None,
        source_read_workers: int | None = None,
        data_processing_workers: int | None = None,
        max_upload_batch_size_mb: int | None = None,
        sql_table_num_partitions: int | None = None,
        transform_script_path: str | None = None,
        configured_memory_mb: int | None = None,
        configured_cpu_cores: float | None = None,
    ) -> dict:
        """Estimate the memory and CPU an ingestion into a feature group needs.

        Calls the same backend the UI uses to size a DLTHub ingestion job.
        It derives a recommendation from the feature group's schema and the runtime
        knobs you pass, so you can set `resource_config` on a
        [`TableIngestionTarget`][hopsworks_common.core.sink_job_configuration.TableIngestionTarget]
        (or the worker resources of a single sink job) before running an ingestion,
        instead of guessing.
        Pass the same runtime knobs you intend to run the ingestion with, since a
        larger batch size or more workers raises the estimate.

        Example:
            ```python
            fs = ...
            data_source = fs.get_data_source("hubspot")
            contacts_fg = fs.get_feature_group("contacts", version=1)

            estimate = data_source.estimate_ingestion_resources(
                contacts_fg,
                write_mode="MERGE",
                batch_size=200000,
            )
            print(estimate["recommendedMemoryMb"], estimate["recommendedCpuCores"])
            ```

        Parameters:
            feature_group: The feature group the ingestion writes to; supplies the schema the estimate is based on.
            feature_group_id: Id of the target feature group, as an alternative to passing `feature_group`.
            write_mode: Write mode the ingestion will run with (`APPEND` or `MERGE`).
            loading_strategy: Loading strategy the ingestion will run with.
            batch_size: Write batch size the ingestion will run with.
            sql_source_fetch_chunk_size: Source fetch chunk size for SQL sources.
            source_read_workers: Number of source read workers.
            data_processing_workers: Number of data processing workers.
            max_upload_batch_size_mb: Maximum upload batch size in MB.
            sql_table_num_partitions: Number of read partitions for SQL sources.
            transform_script_path: Path of a transformation script the ingestion will run.
            configured_memory_mb: Memory you plan to give the job, to compare against the recommendation.
            configured_cpu_cores: CPU cores you plan to give the job, to compare against the recommendation.

        Returns:
            The backend estimation, including `recommendedMemoryMb`, `recommendedCpuCores`, `confidence`, `peakStage`, `reasons`, and `warnings`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.
        """
        from hsfs.core.data_source_api import DataSourceApi

        if self._storage_connector is None:
            raise ValueError("The data source has no storage connector to ingest from.")

        resolved_id = feature_group_id
        if resolved_id is None and feature_group is not None:
            resolved_id = feature_group.id
        if resolved_id is None:
            raise ValueError(
                "Pass either a feature_group or a feature_group_id to estimate for."
            )

        payload = {
            "featuregroupId": resolved_id,
            "featurestoreId": self._storage_connector._featurestore_id,
        }
        optional = {
            "writeMode": write_mode,
            "loadingStrategy": loading_strategy,
            "batchSize": batch_size,
            "sqlSourceFetchChunkSize": sql_source_fetch_chunk_size,
            "sourceReadWorkers": source_read_workers,
            "dataProcessingWorkers": data_processing_workers,
            "maxUploadBatchSizeMB": max_upload_batch_size_mb,
            "sqlTableNumPartitions": sql_table_num_partitions,
            "transformScriptPath": transform_script_path,
            "configuredMemoryMb": configured_memory_mb,
            "configuredCpuCores": configured_cpu_cores,
        }
        payload.update(
            {key: value for key, value in optional.items() if value is not None}
        )

        return DataSourceApi()._estimate_ingestion_resources(
            self._storage_connector, payload
        )

    @public
    def get_feature_groups_provenance(self) -> Links | None:
        """Get the generated feature groups using this data source, based on explicit provenance.

        These feature groups can be accessible or inaccessible.
        Explicit provenance does not track deleted generated feature group links, so deleted will always be empty.
        For inaccessible feature groups, only a minimal information is returned.

        Returns:
            The feature groups generated using this data source or `None` if none were created.

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.
        """
        return self._storage_connector.get_feature_groups_provenance()

    @public
    def get_feature_groups(self) -> list[fg.FeatureGroup]:
        """Get the feature groups using this data source, based on explicit provenance.

        Only the accessible feature groups are returned.
        For more items use the base method, [`DataSource.get_feature_groups_provenance`][hsfs.core.data_source.DataSource.get_feature_groups_provenance].

        Returns:
            List of feature groups.
        """
        return self._storage_connector.get_feature_groups()

    @public
    def get_training_datasets_provenance(self) -> Links:
        """Get the generated training datasets using this data source, based on explicit provenance.

        These training datasets can be accessible or inaccessible.
        Explicit provenance does not track deleted generated training dataset links, so deleted will always be empty.
        For inaccessible training datasets, only a minimal information is returned.

        Returns:
            The training datasets generated using this data source or `None` if none were created.

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.
        """
        return self._storage_connector.get_training_datasets_provenance()

    @public
    def get_training_datasets(self) -> list[TrainingDataset]:
        """Get the training datasets using this data source, based on explicit provenance.

        Only the accessible training datasets are returned.
        For more items use the base method, [`get_training_datasets_provenance`][hsfs.core.data_source.DataSource.get_training_datasets_provenance].

        Returns:
            List of training datasets.
        """
        return self._storage_connector.get_training_datasets()

    def _connector_to_tag(self) -> sc.StorageConnector:
        if self._storage_connector is None:
            raise ValueError("The data source has no storage connector to tag.")
        return self._storage_connector

    @public
    def add_tag(self, name: str, value: Any) -> None:
        """Attach a tag to the data source.

        The tag is stored on the data source's storage connector, so every data source of that connector shares it.
        A tag consists of a name-value pair.
        Tag names are unique identifiers across the whole cluster.
        The value of a tag can be any valid json -- primitives, arrays or json objects.
        Attaching a tag that is already attached replaces its value.
        Only a data owner of the project that owns the feature store can attach tags, and the online feature store connectors cannot be tagged.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            ds = fs.get_data_source("conn_name")

            ds.add_tag(name="example_tag", value={"owner": "risk"})
            ```

        Parameters:
            name: Name of the tag to be added.
            value: Value of the tag to be added.

        Raises:
            ValueError: If the data source has no storage connector.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._connector_to_tag().add_tag(name, value)

    @public
    def delete_tag(self, name: str) -> None:
        """Delete a tag attached to the data source's storage connector.

        The tag belongs to the storage connector, so it is removed from every data source that uses that connector, whatever table, query or path it names.
        Only a data owner of the project that owns the feature store can delete tags.

        Parameters:
            name: Name of the tag to be removed.

        Raises:
            ValueError: If the data source has no storage connector.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._connector_to_tag().delete_tag(name)

    @public
    def get_tag(self, name: str) -> Any | None:
        """Get the value of a tag attached to the data source's storage connector.

        Parameters:
            name: Name of the tag to get.

        Returns:
            Tag value or `None` if it does not exist.

        Raises:
            ValueError: If the data source has no storage connector.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._connector_to_tag().get_tag(name)

    @public
    def get_tags(self) -> dict[str, Any]:
        """Retrieve all tags attached to the data source's storage connector.

        Returns:
            The dictionary of tag names and values.

        Raises:
            ValueError: If the data source has no storage connector.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._connector_to_tag().get_tags()

    @public
    def get_tag_metadata(self, name: str) -> Tag | None:
        """Get a tag with its metadata, including the time it was attached.

        Unlike [`DataSource.get_tag`][hsfs.core.data_source.DataSource.get_tag], which returns only the tag's value, this returns the [`Tag`][hopsworks.tag.Tag] object, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Parameters:
            name: Name of the tag to get.

        Returns:
            The tag object or `None` if it does not exist.

        Raises:
            ValueError: If the data source has no storage connector.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._connector_to_tag().get_tag_metadata(name)

    @public
    def get_tags_metadata(self) -> dict[str, Tag]:
        """Retrieve all tags attached to the data source's storage connector, with their metadata.

        Unlike [`DataSource.get_tags`][hsfs.core.data_source.DataSource.get_tags], which returns only the tag values, this keeps the [`Tag`][hopsworks.tag.Tag] objects, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Returns:
            The dictionary of tag names to tag objects.

        Raises:
            ValueError: If the data source has no storage connector.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._connector_to_tag().get_tags_metadata()

    @public
    @property
    def missing_mandatory_tags(self) -> list[dict[str, Any]]:
        """Mandatory tags the data source's storage connector does not carry, as reported when it was last fetched.

        Adding a tag does not update this list on the object in hand; fetch the data source again to see the change.
        The list is empty when the data source has no storage connector.
        """
        if self._storage_connector is None:
            return []
        return self._storage_connector.missing_mandatory_tags

    @public
    @property
    def metrics(self) -> list[str]:
        return self._metrics

    @metrics.setter
    def metrics(self, metrics: list[str]) -> None:
        self._metrics = metrics

    @public
    @property
    def dimensions(self) -> list[str]:
        return self._dimensions

    @dimensions.setter
    def dimensions(self, dimensions: list[str]) -> None:
        self._dimensions = dimensions

    @public
    @property
    def spreadsheet_id(self) -> str | None:
        """Get or set the Google Spreadsheet ID for Google Sheets data sources.

        Only required when the spreadsheet ID was not configured on the connector itself.
        The connector-level value is used when this is not set.
        """
        return self._spreadsheet_id

    @spreadsheet_id.setter
    def spreadsheet_id(self, spreadsheet_id: str) -> None:
        self._spreadsheet_id = spreadsheet_id

    @public
    @property
    def rest_endpoint(self) -> RestEndpointConfig | None:
        return self._rest_endpoint

    @rest_endpoint.setter
    def rest_endpoint(self, rest_endpoint: RestEndpointConfig) -> None:
        self._rest_endpoint = rest_endpoint

    def _update_storage_connector(self, storage_connector: sc.StorageConnector):
        """Update the storage connector configuration using DataSource.

        This internal method updates the connectors target database, schema,
        and table to match the information stored in the provided DataSource object.

        Parameters:
            storage_connector: A StorageConnector instance to be updated depending on the connector type.
        """
        if not storage_connector:
            return

        if storage_connector.type == sc.StorageConnector.REDSHIFT:
            if self.database:
                storage_connector._database_name = self.database
            if self.group:
                storage_connector._database_group = self.group
            if self.table:
                storage_connector._table_name = self.table
        if storage_connector.type == sc.StorageConnector.SNOWFLAKE:
            if self.database:
                storage_connector._database = self.database
            if self.group:
                storage_connector._schema = self.group
            if self.table:
                storage_connector._table = self.table
        if storage_connector.type == sc.StorageConnector.BIGQUERY:
            if self.database:
                storage_connector._query_project = self.database
            if self.group:
                storage_connector._dataset = self.group
            if self.table:
                storage_connector._query_table = self.table
        if storage_connector.type == sc.StorageConnector.SQL and self.database:
            storage_connector._database = self.database
        if storage_connector.type == sc.StorageConnector.MONGODB:
            if self.database:
                storage_connector._database = self.database
            if self.table:
                storage_connector._collection = self.table
        if storage_connector.type == sc.StorageConnector.ELASTICSEARCH and self.table:
            storage_connector._default_index = self.table
