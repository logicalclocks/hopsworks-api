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

import base64
import copy
import logging
import os
import posixpath
import re
import time
import warnings
from abc import ABC, abstractmethod
from enum import Enum
from typing import TYPE_CHECKING, Any, Literal, TypeVar
from urllib.parse import urlsplit

import humps
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization
from hopsworks_apigen import public
from hopsworks_common import client, util
from hopsworks_common.client.exceptions import (
    DataSourceException,
    FeatureStoreException,
    RestAPIError,
)
from hopsworks_common.core import trino_catalog_api
from hopsworks_common.core.constants import HAS_NUMPY, HAS_POLARS
from hopsworks_common.core.opensearch_api import OPENSEARCH_CONFIG
from hopsworks_common.core.rest_endpoint import RestEndpointConfig
from hsfs import engine
from hsfs.core import data_source as ds
from hsfs.core import (
    data_source_api,
    data_source_credentials_api,
    elasticsearch_api,
    files_ingestion,
    sharepoint_api,
    sharepoint_sync,
    storage_connector_api,
)


if TYPE_CHECKING:
    from datetime import date, datetime

    from hopsworks_common.core.constants import HAS_NUMPY, HAS_POLARS
    from hopsworks_common.job import Job
    from hopsworks_common.tag import Tag

    if HAS_NUMPY:
        import numpy as np
    if HAS_POLARS:
        import polars as pl
    import pandas as pd
    from hsfs.core.data_source_data import DataSourceData
    from hsfs.core.explicit_provenance import Links
    from hsfs.core.inferred_metadata import InferredMetadata
    from hsfs.feature_group import FeatureGroup
    from hsfs.training_dataset import TrainingDataset


_logger = logging.getLogger(__name__)


@public(order=1)
class StorageConnector(ABC):
    HOPSFS = "HOPSFS"
    S3 = "S3"
    JDBC = "JDBC"
    REDSHIFT = "REDSHIFT"
    ADLS = "ADLS"
    SNOWFLAKE = "SNOWFLAKE"
    KAFKA = "KAFKA"
    GCS = "GCS"
    BIGQUERY = "BIGQUERY"
    SQL = "SQL"
    OPENSEARCH = "OPENSEARCH"
    CRM = "CRM"
    GOOGLE_SHEETS = "GOOGLE_SHEETS"
    REST = "REST"
    ORACLE = "ORACLE"
    CLICKHOUSE = "CLICKHOUSE"
    TERADATA = "TERADATA"
    SQLSERVER = "SQLSERVER"
    UNITY_CATALOG = "UNITY_CATALOG"
    SAP_HANA = "SAP_HANA"
    MONGODB = "MONGODB"
    GLUE = "GLUE"
    ELASTICSEARCH = "ELASTICSEARCH"
    HOPSWORKS = "HOPSWORKS"
    SHAREPOINT = "SHAREPOINT"
    GMAIL = "GMAIL"
    OUTLOOK = "OUTLOOK"
    SFTP = "SFTP"
    GOOGLE_DRIVE = "GOOGLE_DRIVE"
    CONFLUENCE = "CONFLUENCE"

    NOT_FOUND_ERROR_CODE = 270042

    # Must match the backend's JsonSubTypes names exactly, case included: any other spelling
    # deserialises as the base DTO, and creating the data source fails with a ClassCastException.
    _DTO_TYPE = {
        HOPSFS: "featurestoreHopsfsConnectorDTO",
        S3: "featurestoreS3ConnectorDTO",
        REDSHIFT: "featurestoreRedshiftConnectorDTO",
        ADLS: "featurestoreADLSConnectorDTO",
        SNOWFLAKE: "featurestoreSnowflakeConnectorDTO",
        SAP_HANA: "featureStoreSapHanaConnectorDTO",
        MONGODB: "featurestoreMongoConnectorDTO",
        GLUE: "featurestoreGlueConnectorDTO",
        JDBC: "featurestoreJdbcConnectorDTO",
        KAFKA: "featureStoreKafkaConnectorDTO",
        GCS: "featureStoreGcsConnectorDTO",
        BIGQUERY: "featurestoreBigqueryConnectorDTO",
        SQL: "featurestoreSqlConnectorDTO",
        ORACLE: "featurestoreSqlConnectorDTO",
        OPENSEARCH: "featurestoreOpensearchConnectorDTO",
        ELASTICSEARCH: "featurestoreElasticsearchConnectorDTO",
        HOPSWORKS: "featurestoreHopsworksConnectorDTO",
        SHAREPOINT: "featurestoreSharePointConnectorDTO",
        GMAIL: "featurestoreGmailConnectorDTO",
        OUTLOOK: "featurestoreOutlookConnectorDTO",
        SFTP: "featurestoreSftpConnectorDTO",
        GOOGLE_DRIVE: "featurestoreGoogleDriveConnectorDTO",
        CONFLUENCE: "featurestoreConfluenceConnectorDTO",
        CRM: "featurestoreCRMConnectorDTO",
        GOOGLE_SHEETS: "featurestoreGoogleSheetsConnectorDTO",
        UNITY_CATALOG: "featurestoreUnityCatalogConnectorDTO",
        REST: "featurestoreRESTConnectorDTO",
    }

    def __init__(
        self,
        id: int | None,
        name: str,
        description: str | None,
        featurestore_id: int,
        **kwargs,
    ) -> None:
        self._id = id
        self._name = name
        self._description = description
        self._featurestore_id = featurestore_id

        self._storage_connector_api = storage_connector_api.StorageConnectorApi()
        self._trino_catalog_api = trino_catalog_api.TrinoCatalogApi()
        self._data_source_api = data_source_api.DataSourceApi()
        # Set by from_response_json and update_from_response_json: the subclasses call this constructor without
        # their **kwargs, so the response key would not reach it.
        self._missing_mandatory_tags: list[dict[str, Any]] = []

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any]
    ) -> (
        StorageConnector
        | HopsFSConnector
        | S3Connector
        | RedshiftConnector
        | AdlsConnector
        | SnowflakeConnector
        | BigQueryConnector
        | SqlConnector
        | OpenSearchConnector
        | CRMAndAnalyticsConnector
        | RestConnector
        | UnityCatalogConnector
        | SapHanaConnector
        | MongoDBConnector
        | GlueConnector
        | ElasticsearchConnector
        | HopsworksConnector
        | SharePointConnector
        | GmailConnector
        | OutlookConnector
        | SftpConnector
        | GoogleDriveConnector
        | ConfluenceConnector
    ):
        if isinstance(json_dict, list) or "items" in json_dict:
            return cls._from_response_json_list(json_dict)
        json_decamelized = humps.decamelize(json_dict)
        _ = json_decamelized.pop("type", None)
        sc_type = json_decamelized.get("storage_connector_type")
        for subcls in cls.__subclasses__():
            if subcls.type == sc_type:
                _ = json_decamelized.pop("storage_connector_type")
                connector = subcls(**json_decamelized)
                connector._missing_mandatory_tags = (
                    json_decamelized.get("missing_mandatory_tags") or []
                )
                return connector
        raise ValueError(
            f"Unknown storage_connector_type {sc_type!r}; expected one of "
            f"{sorted({s.type for s in cls.__subclasses__() if isinstance(s.type, str)})}."
        )

    @classmethod
    def _from_response_json_list(
        cls, json_list: list[dict[str, Any]] | dict[str, Any]
    ) -> list[StorageConnector]:
        """Deserialize a list of connectors, skipping those of a type this client does not know.

        A newer backend may hold connector types this client predates, and one of them must not make every connector of the feature store unreadable.
        """
        items = json_list if isinstance(json_list, list) else json_list["items"] or []
        known = {subcls.type for subcls in cls.__subclasses__()}
        connectors = []
        for item in items:
            sc_type = item.get(
                "storageConnectorType", item.get("storage_connector_type")
            )
            if sc_type not in known:
                warnings.warn(
                    f"Skipping data source {item.get('name')!r} of type {sc_type!r}, "
                    "which this version of the hopsworks client does not support; "
                    "upgrade the client to use it.",
                    stacklevel=2,
                )
                continue
            connectors.append(cls.from_response_json(item))
        return connectors

    def update_from_response_json(
        self, json_dict: dict[str, Any]
    ) -> (
        StorageConnector
        | HopsFSConnector
        | S3Connector
        | RedshiftConnector
        | AdlsConnector
        | SnowflakeConnector
        | BigQueryConnector
        | SqlConnector
        | OpenSearchConnector
        | CRMAndAnalyticsConnector
        | RestConnector
        | UnityCatalogConnector
        | SapHanaConnector
        | MongoDBConnector
        | GlueConnector
        | ElasticsearchConnector
        | HopsworksConnector
        | SharePointConnector
        | GmailConnector
        | OutlookConnector
        | SftpConnector
        | GoogleDriveConnector
        | ConfluenceConnector
    ):
        json_decamelized = humps.decamelize(json_dict)
        _ = json_decamelized.pop("type", None)
        if self.type == json_decamelized["storage_connector_type"]:
            _ = json_decamelized.pop("storage_connector_type")
            known_missing = self._missing_mandatory_tags
            self.__init__(**json_decamelized)
            # Only the getters ask for the mandatory tags; a refetch without them keeps what the getter read.
            missing = json_decamelized.get("missing_mandatory_tags")
            self._missing_mandatory_tags = known_missing if missing is None else missing
        else:
            raise ValueError("Failed to update storage connector information.")
        return self

    def _require_credentials(self) -> None:
        """Refuse to use the data source while the caller still has to provide credentials for it."""
        return

    def _check_new(self) -> None:
        """Refuse to create the data source when its fields cannot be stored as given."""
        return

    def _check_stored(self, stored: StorageConnector) -> None:
        """Refuse a save or update that the backend accepted without storing a field this client sent."""
        return

    def to_dict(self) -> dict[str, int | str | None]:
        return {
            "id": self._id,
            "name": self._name,
            "description": self._description,
            "featurestoreId": self._featurestore_id,
            "storageConnectorType": self.type,
            "type": self._DTO_TYPE.get(self.type),
        }

    @public
    def save(
        self,
        tags: Tag | dict[str, Any] | list[Tag | dict[str, Any]] | None = None,
    ) -> StorageConnector:
        """Persist this storage connector to the feature store.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            fs = project.get_feature_store()

            sc = hsfs.storage_connector.S3Connector(
                id=None,
                name="my_s3_connector",
                featurestore_id=fs.id,
                bucket="my-bucket",
                region="eu-north-1",
            )
            sc.save(tags=[{"name": "data_owner", "value": "email@hopsworks.ai"}])
            ```

        Parameters:
            tags:
                Tags to attach to the data source as it is created, in the same request.
                Each tag names its tag schema and carries a value that the schema validates.
                Tags that are mandatory for data sources must be passed here, since the data source is not created without them.

        Returns:
            The saved storage connector with its assigned id.

        Raises:
            ValueError: If a SQL data source with provided credentials is given a username, password, wallet or wallet password, since each member sets their own with `set_credentials()`.
            hopsworks.client.exceptions.FeatureStoreException: If `tags` are passed to a Hopsworks backend older than 5.3, which cannot store data source tags.
                Also if an S3 data source has an endpoint, which such a backend cannot store: the request is not sent, or, when the backend's version is unknown, the data source is stored without the endpoint and targets AWS S3.
            hopsworks.client.exceptions.RestAPIError: If a tag that is mandatory for data sources is missing from `tags`, if a tag value does not match its schema, or if the backend encounters another error when handling the request.
        """
        self._check_new()
        stored = self._storage_connector_api._create(self, tags)
        self._check_stored(stored)
        return stored

    @public
    def update(self) -> StorageConnector:
        """Update this storage connector in the feature store.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            fs = project.get_feature_store()

            sc = fs.get_data_source("my_s3_connector").storage_connector
            sc._bucket = "new-bucket"
            sc.update()
            ```

        Returns:
            The updated storage connector.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If an S3 data source has an endpoint and the backend is older than 5.3, which cannot store it: the request is not sent, or, when the backend's version is unknown, the data source is stored without the endpoint and targets AWS S3.
            hopsworks.client.exceptions.RestAPIError: If the data source lacks a tag that is mandatory for data sources, which has to be added with [`add_tag`][hsfs.storage_connector.StorageConnector.add_tag] first, or if the backend encounters another error when handling the request.
        """
        # The response overwrites this instance, so keep what was sent to compare against it.
        requested = copy.copy(self)
        updated = self._storage_connector_api._update(self)
        requested._check_stored(updated)
        return updated

    @public
    def get_trino_catalog_template(self) -> dict[str, Any]:
        """A Trino catalog proposed from this data source, to review before creating it.

        Nothing is created by asking for this.
        The connector type and properties are derived from what this data source already holds.
        Credential properties come back as a reference to a Hopsworks secret or credential-file bundle rather than a value, so no credential is sent to the caller.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            fs = project.get_feature_store()

            sc = fs.get_data_source("my_snowflake_connector").storage_connector
            template = sc.get_trino_catalog_template()
            if template["supported"]:
                print(template["connectorType"], template["properties"])
            else:
                print("cannot be mapped:", template["reason"])
            ```

        Returns:
            `supported`, and `reason` when it is false. Otherwise `suggestedName`,
            `connectorType`, `properties` and `scope`, which is `PRIVATE` for a data source whose credentials each member provides.
        """
        return self._trino_catalog_api.get_catalog_template(
            self._name, self._featurestore_id
        )

    @public
    def create_trino_catalog(
        self,
        name: str | None = None,
        properties: dict[str, str] | None = None,
        test_connection: bool = True,
    ) -> dict[str, Any]:
        """Make this data source queryable from the query engine, as a Trino catalog.

        The catalog is derived from this data source, so nothing has to be supplied: credentials are read from the data source when the catalog is created and stored as a reference, never as a plaintext copy.
        It becomes queryable once the query engine restarts, on the cluster's schedule or immediately via `project.get_trino_catalog_api().restart()` as an administrator.

        A data source whose credentials each member provides (`credentials_mode="PROVIDED"`) always yields a private catalog, named `_<username>__...` and owned by the caller.
        It is available in every project the caller belongs to, it reads with the caller's own credentials, and only the caller can use it, so each member creates their own.
        Its connection is secured with the caller's own wallet, kept in their personal credential-file store.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            fs = project.get_feature_store()

            sc = fs.get_data_source("my_snowflake_connector").storage_connector
            catalog = sc.create_trino_catalog()
            print(catalog["name"], catalog["status"])
            ```

        Parameters:
            name: Catalog name, which must start with `<project>__` in lowercase, or with `_<username>__` for a data source whose credentials each member provides.
                Defaults to the name the template suggests, derived from this data source's own name.
            properties: Replace the derived properties entirely; keys are not merged with the template's.
                Start from the template's `properties` and apply your edits.
            test_connection: Verify the definition can reach the source before creating it, where the cluster supports it.
                On failure nothing is created and the engine's own error is raised, so an unreachable source is caught now rather than after a restart.

        Returns:
            The created catalog, including the `status` it is waiting in.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If this data source cannot be mapped
                to a Trino catalog; the message says why.
            hopsworks.client.exceptions.RestAPIError: If the connection test fails, or the backend
                encounters an error when handling the request.
        """
        template = self.get_trino_catalog_template()
        if not template.get("supported"):
            raise FeatureStoreException(
                f"Data source '{self._name}' cannot be mapped to a Trino catalog: "
                f"{template.get('reason')}"
            )

        catalog_name = name if name is not None else template["suggestedName"]
        catalog_properties = (
            properties if properties is not None else template["properties"]
        )
        connector_type = template["connectorType"]
        scope = template.get("scope")

        if test_connection and self._trino_catalog_api.get_capabilities().get(
            "testConnectionAvailable"
        ):
            self._trino_catalog_api.test_connection(
                catalog_name,
                connector_type,
                catalog_properties,
                data_source_name=self._name,
                featurestore_id=self._featurestore_id,
                scope=scope,
            )

        return self._trino_catalog_api.create_catalog(
            catalog_name,
            connector_type,
            catalog_properties,
            data_source_name=self._name,
            featurestore_id=self._featurestore_id,
            scope=scope,
        )

    _FILES_INGESTION_TYPES = ("S3", "GCS", "ADLS", "SFTP", "GOOGLE_DRIVE")

    @public
    def ingest_files(
        self,
        dataset: str,
        prefix: str = "",
        include: list[str] | None = None,
        exclude: list[str] | None = None,
        mirror_deletions: bool = False,
        index: bool | str = False,
        max_file_size_mb: int | None = None,
        schedule: str | None = None,
        resources: dict[str, Any] | None = None,
        name: str | None = None,
        fail_on_first_error: bool = False,
        files_per_page: int = 100,
        copy_workers: int = 4,
        transform_script: str | None = None,
        keep_original: bool = False,
    ) -> files_ingestion.FilesIngestionJob:
        """Create a job that copies the files under a prefix of this S3, GCS, ADLS, SFTP or Google Drive data source into a dataset.

        The job is created on the server at once; run it with
        [`FilesIngestionJob.run`][hsfs.core.files_ingestion.FilesIngestionJob.run].
        Each run lists the prefix, copies new and changed files, keeps unchanged ones and, with `mirror_deletions`, deletes from the dataset the files that are gone from the source.
        The dataset may exist (the caller must own it) or is created; one files job owns a dataset, so a second job on the same dataset is refused.
        Per-file failures do not stop the run: the copies that succeeded stay, the run ends as failed, and the execution's `files_progress` lists the failed files.
        Needs the Data Owner role.

        Example:
            ```python
            import hopsworks

            project = hopsworks.login()
            fs = project.get_feature_store()

            sc = fs.get_data_source("my_s3").storage_connector
            job = sc.ingest_files(
                dataset="acme_docs_handbook",
                prefix="handbook/2026/",
                include=["**/*.pdf"],
                schedule="0 0 2 ? * *",
                index=True,
            )
            execution = job.run(await_termination=True)
            print(execution.files_progress["copied"], job.last_stats["status"])
            ```

        Parameters:
            dataset: Name of the dataset the files are copied into; an existing one you own, or a new one.
            prefix: Prefix inside the bucket, container, SFTP root path or Drive folder, relative to it, e.g. `"handbook/2026/"`; `""` for everything under it.
            include: Glob patterns of the files to copy, e.g. `["**/*.pdf"]`; every file when empty.
            exclude: Glob patterns of the files to skip.
            mirror_deletions: Delete files from the dataset that are gone from the source, so the dataset equals the prefix after each run.
            index: `True` to keep a Delta feature group `files_<dataset>` with one row per file, a name to use instead, or `False` for no index.
            max_file_size_mb: Files larger than this are skipped and counted as oversized; `None` or `0` copies any size.
            schedule: Quartz cron expression in UTC, seconds first, e.g. `"0 0 2 ? * *"` for daily at 02:00; `None` creates no schedule.
            resources: Pod resources of a run, e.g. `{"cores": 1, "memory": 2048, "gpus": 0}`.
            name: Job name; `<connector>_<dataset>_files` with `_` for every character outside letters, digits and `_`, when `None`.
            fail_on_first_error: Stop a run at the first file that fails instead of copying the rest.
            files_per_page: Number of files listed per request to the source.
            copy_workers: Number of files downloaded at the same time, 1 to 16; `1` copies one file at a time. The transform script, when there is one, still runs on one file at a time.
            transform_script: Path in the project of a `.py` file whose `HopsFileTransformer` runs on every downloaded file before it is stored, such as `Resources/transform.py`; `None` copies the files as they are.
            keep_original: With a transform script, also store each file as it is in the source; the output of the transform then goes under `_transformed/` in the dataset.

        Returns:
            The created files ingestion job.

        Raises:
            ValueError: If this data source is not S3, GCS, ADLS, SFTP or Google Drive, or a setting is invalid.
            hopsworks.client.exceptions.RestAPIError: If the dataset belongs to another files job, the data source has no usable credentials, or the caller is not a data owner.
        """
        if self.type not in self._FILES_INGESTION_TYPES:
            raise ValueError(
                f"Data source '{self._name}' is {self.type}; files can only be "
                "ingested from S3, GCS, ADLS, SFTP or Google Drive data sources."
            )
        job = files_ingestion.FilesIngestionJob(
            self,
            dataset,
            prefix=prefix,
            include=include,
            exclude=exclude,
            mirror_deletions=mirror_deletions,
            index=index,
            max_file_size_mb=max_file_size_mb,
            schedule=schedule,
            resources=resources,
            name=name,
            fail_on_first_error=fail_on_first_error,
            files_per_page=files_per_page,
            copy_workers=copy_workers,
            transform_script=transform_script,
            keep_original=keep_original,
        )
        job.save()
        return job

    @public
    def get_files_ingestion_jobs(self) -> list[files_ingestion.FilesIngestionJob]:
        """List the files ingestion jobs of the project that read from this data source.

        Returns:
            The jobs created with [`ingest_files`][hsfs.storage_connector.StorageConnector.ingest_files] for this data source.
        """
        from hopsworks_common.core.job_api import JobApi

        jobs = []
        for job in JobApi().get_jobs():
            config = job.config if isinstance(job.config, dict) else {}
            files_config = config.get("filesConfig") or {}
            if (
                config.get("mode") == files_ingestion.MODE_FILES
                and files_config.get("storageConnectorId") == self._id
            ):
                jobs.append(files_ingestion.FilesIngestionJob.from_job(job))
        return jobs

    @public
    @property
    def type(self) -> str | None:
        """Type of the connector as string, e.g. "HOPFS, S3, ADLS, REDSHIFT, JDBC or SNOWFLAKE."""
        return self._type

    @public
    @property
    def id(self) -> int | None:
        """Id of the storage connector uniquely identifying it in the Feature store."""
        return self._id

    @public
    @property
    def name(self) -> str:
        """Name of the storage connector."""
        return self._name

    @public
    @property
    def description(self) -> str | None:
        """User provided description of the storage connector."""
        return self._description

    @public
    @property
    def missing_mandatory_tags(self) -> list[dict[str, Any]]:
        """Mandatory tags this data source does not carry, as reported when it was last fetched.

        Adding a tag does not update this list on the object in hand; fetch the data source again to see the change.
        """
        return self._missing_mandatory_tags

    @public
    @abstractmethod
    def spark_options(self) -> dict[str, Any]:
        """Return prepared options to be passed to Spark, based on the additional arguments.

        Returns:
            A dictionary containing the configuration options for Spark.
        """

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Prepare Spark to use this Storage Connector.

        Parameters:
            path: Path to prepare for reading from cloud storage.

        Returns:
            The path to be used for reading from Spark, which may be different from the input path if the connector has a base path configured.
        """
        return path

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a query or a path into a dataframe using the storage connector.

        Note, paths are only supported for object stores like S3, HopsFS and ADLS, while queries are meant for JDBC or databases like Redshift and Snowflake.

        Parameters:
            query:
                By default, the storage connector will read the table configured together with the connector, if any.
                It's possible to overwrite this by passing a SQL query here.
            data_format: When reading from object stores such as S3, HopsFS and ADLS, specify the file format to be read, e.g., `csv`, `parquet`.
            options: Any additional key/value options to be passed to the connector.
            path:
                Path to be read from within the bucket of the storage connector.
                Not relevant for JDBC or database based connectors such as Snowflake, JDBC or Redshift.
            dataframe_type:
                The type of the returned dataframe.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Returns:
            The read dataframe.
        """
        return engine._get_instance()._read(
            self,
            data_format,
            self._with_format_defaults(data_format, options),
            path,
            dataframe_type,
        )

    @staticmethod
    def _with_format_defaults(
        data_format: str | None, options: dict[str, Any] | None
    ) -> dict[str, Any]:
        """Add format-specific read defaults, letting caller options win.

        CSV/TSV carry no schema, so without `header`/`inferSchema` Spark returns
        positional, all-string columns (`_c0`, ...). Defaulting these lets the
        schema be inferred automatically while any explicit option still takes
        precedence.
        """
        options = options or {}
        if data_format and data_format.lower() in ("csv", "tsv"):
            delimiter = "\t" if data_format.lower() == "tsv" else ","
            return {
                "header": "true",
                "inferSchema": "true",
                "delimiter": delimiter,
                **options,
            }
        return options

    def _refetch(self) -> None:
        """Refetch storage connector."""
        self._storage_connector_api._refetch(self)

    def _get_path(self, sub_path: str) -> None:
        return None

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return prepared options to be passed to an external connector library.

        Not implemented for this connector type.

        Returns:
            An empty dictionary.
        """
        return {}

    @public
    def get_feature_groups_provenance(self) -> Links | None:
        """Get the generated feature groups using this storage connector, based on explicit provenance.

        These feature groups can be accessible or inaccessible.

        Explicit provenance does not track deleted generated feature group links, so deleted will always be empty.
        For inaccessible feature groups, only a minimal information is returned.

        Returns:
            The feature groups generated using this storage connector or `None` if none were created.

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.
        """
        links = self._storage_connector_api._get_feature_groups_provenance(self)
        if not links.is_empty():
            return links
        return None

    @public
    def get_feature_groups(self) -> list[FeatureGroup]:
        """Get the feature groups using this storage connector, based on explicit rovenance.

        Only the accessible feature groups are returned.
        For more items use the base method, see get_feature_groups_provenance.

        Returns:
            List of feature groups.
        """
        feature_groups_provenance = self.get_feature_groups_provenance()

        if feature_groups_provenance and (
            feature_groups_provenance.inaccessible or feature_groups_provenance.deleted
        ):
            _logger.info(
                "There are deleted or inaccessible feature groups. For more details access `get_feature_groups_provenance`"
            )

        if feature_groups_provenance and feature_groups_provenance.accessible:
            return feature_groups_provenance.accessible
        return []

    @public
    def get_training_datasets_provenance(self) -> Links | None:
        """Get the generated training datasets using this storage connector, based on explicit provenance.

        These training datasets can be accessible or inaccessible. Explicit
        provenance does not track deleted generated training dataset links, so deleted
        will always be empty.
        For inaccessible training datasets, only a minimal information is returned.

        Returns:
            The training datasets generated using this storage connector or `None` if none were created.

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.
        """
        links = self._storage_connector_api._get_training_datasets_provenance(self)
        if not links.is_empty():
            return links
        return None

    @public
    def get_training_datasets(self) -> list[TrainingDataset]:
        """Get the training datasets using this storage connector, based on explicit provenance.

        Only the accessible training datasets are returned.
        For more items use the base method, [`get_training_datasets_provenance`][hsfs.core.data_source.DataSource.get_training_datasets_provenance].

        Returns:
            List of training datasets.
        """
        training_datasets_provenance = self.get_training_datasets_provenance()

        if training_datasets_provenance and (
            training_datasets_provenance.inaccessible
            or training_datasets_provenance.deleted
        ):
            _logger.info(
                "There are deleted or inaccessible training datasets. For more details access `get_training_datasets_provenance`"
            )

        if training_datasets_provenance and training_datasets_provenance.accessible:
            return training_datasets_provenance.accessible
        return []

    @public
    def add_tag(self, name: str, value: Any) -> None:
        """Attach a tag to the storage connector.

        A tag consists of a name-value pair.
        Tag names are unique identifiers across the whole cluster.
        The value of a tag can be any valid json -- primitives, arrays or json objects.
        Attaching a tag that is already attached replaces its value.
        Only a data owner of the project that owns the feature store can attach tags, and the online feature store connectors cannot be tagged.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            sc = fs.get_data_source("conn_name").storage_connector

            sc.add_tag(name="example_tag", value={"owner": "risk"})
            ```

        Parameters:
            name: Name of the tag to be added.
            value: Value of the tag to be added.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._storage_connector_api._add_tag(self, name, value)

    @public
    def delete_tag(self, name: str) -> None:
        """Delete a tag attached to the storage connector.

        The tag is removed for every data source that uses this connector, not only for this object.
        Only a data owner of the project that owns the feature store can delete tags.

        Parameters:
            name: Name of the tag to be removed.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        self._storage_connector_api._delete_tag(self, name)

    @public
    def get_tag(self, name: str) -> Any | None:
        """Get the value of a tag attached to the storage connector.

        Parameters:
            name: Name of the tag to get.

        Returns:
            Tag value or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        attached = self.get_tag_metadata(name)
        return attached.value if attached is not None else None

    @public
    def get_tags(self) -> dict[str, Any]:
        """Retrieve all tags attached to the storage connector.

        Returns:
            The dictionary of tag names and values.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return {
            tag_name: attached.value
            for tag_name, attached in self.get_tags_metadata().items()
        }

    @public
    def get_tag_metadata(self, name: str) -> Tag | None:
        """Get a tag with its metadata, including the time it was attached.

        Unlike [`StorageConnector.get_tag`][hsfs.storage_connector.StorageConnector.get_tag], which returns only the tag's value, this returns the [`Tag`][hopsworks.tag.Tag] object, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Parameters:
            name: Name of the tag to get.

        Returns:
            The tag object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._storage_connector_api._get_tags_metadata(self, name).get(name)

    @public
    def get_tags_metadata(self) -> dict[str, Tag]:
        """Retrieve all tags attached to the storage connector, with their metadata.

        Unlike [`StorageConnector.get_tags`][hsfs.storage_connector.StorageConnector.get_tags], which returns only the tag values, this keeps the [`Tag`][hopsworks.tag.Tag] objects, whose [`Tag.created_on`][hopsworks_common.tag.Tag.created_on] is the attachment time.

        Returns:
            The dictionary of tag names to tag objects.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        return self._storage_connector_api._get_tags_metadata(self)

    @public
    def get_databases(self) -> list[str]:
        """Retrieve the list of available databases.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            sc = fs.get_storage_connector("conn_name")

            databases = sc.get_databases()
            ```

        Returns:
            A list of database names available in the storage connector.
        """
        if self.type in [
            StorageConnector.CRM,
            StorageConnector.GOOGLE_SHEETS,
            StorageConnector.REST,
            StorageConnector.SHAREPOINT,
            StorageConnector.GMAIL,
            StorageConnector.OUTLOOK,
            StorageConnector.CONFLUENCE,
        ]:
            raise ValueError("This connector type does not support fetching databases.")
        self._require_credentials()
        return self._data_source_api._get_databases(self)

    @public
    def get_tables(self, database: str | None = None) -> list[ds.DataSource]:
        """Retrieve the list of tables from the specified database.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            sc = fs.get_storage_connector("conn_name")

            tables = sc.get_tables("database_name")
            ```

        Parameters:
            database:
                The name of the database to list tables from.
                If not provided, the default database is used.
                Not required for Google Sheets connectors — sheet names are fetched from the connector's spreadsheet.

        Returns:
            A list of DataSource objects representing the tables.
            For Google Sheets connectors, each entry represents a sheet name.
        """
        if self.type in [
            StorageConnector.REST,
            StorageConnector.SHAREPOINT,
            StorageConnector.GMAIL,
            StorageConnector.OUTLOOK,
            StorageConnector.CONFLUENCE,
        ]:
            raise ValueError("This connector type does not support fetching tables.")
        self._require_credentials()
        if not database and self.type != StorageConnector.CRM:
            if self.type == StorageConnector.REDSHIFT:
                database = self.database_name
            elif self.type == StorageConnector.SNOWFLAKE:
                database = self.database
            elif self.type == StorageConnector.BIGQUERY:
                database = self.query_project
            elif self.type == StorageConnector.SQL:
                if self.database_type == StorageConnector.ORACLE:
                    # For Oracle the `database` field holds the service name
                    # (or TNS alias when using a wallet), not a schema, while
                    # the backend filters tables by OWNER (schema).
                    # Default to the connecting user's own schema.
                    user = self.user
                    if not user:
                        raise ValueError(
                            "A schema/owner is required for Oracle connectors "
                            "without a configured user. Pass it as the "
                            "`database` argument to get_tables()."
                        )
                    database = user.upper()
                else:
                    database = self.database
            elif self.type == StorageConnector.UNITY_CATALOG:
                if not self.default_catalog:
                    raise ValueError(
                        "Database name is required for Unity Catalog connectors. "
                        "Set a default catalog on the connector or pass an "
                        "explicit `database` to get_tables()."
                    )
                database = self.default_catalog
            elif self.type == StorageConnector.MONGODB:
                if not self.database:
                    raise ValueError(
                        "Database name is required for MongoDB connectors. "
                        "Set a default database on the connector or pass an "
                        "explicit `database` to get_tables()."
                    )
                database = self.database
            elif self.type == StorageConnector.GLUE:
                if not self.database:
                    raise ValueError(
                        "Database name is required for Glue connectors. "
                        "Set a database on the connector or pass an "
                        "explicit `database` to get_tables()."
                    )
                database = self.database
            elif self.type == StorageConnector.HOPSWORKS:
                database = self._default_feature_store()
            elif self.type in [
                StorageConnector.S3,
                StorageConnector.GCS,
                StorageConnector.GOOGLE_SHEETS,
                StorageConnector.ELASTICSEARCH,
            ]:
                pass
            else:
                raise ValueError(
                    "Database name is required for this connector type. "
                    "Please provide a database name."
                )
        if self.type == StorageConnector.CRM:
            if isinstance(self, CRMAndAnalyticsConnector) and self._is_notion():
                return [
                    ds.DataSource(table=database["id"], storage_connector=self)
                    for database in self._data_source_api._get_notion_databases(self)
                ]
            data: DataSourceData = self._data_source_api._get_crm_resources(self)
            return [
                ds.DataSource(table=resource, storage_connector=self)
                for resource in (data.supported_resources or [])
            ]
        if self.type == StorageConnector.GOOGLE_SHEETS:
            # Sheet tabs are the spreadsheet's "tables"; the backend lists them
            # only on the dedicated /sheets endpoint, not data_source/tables.
            return [
                ds.DataSource(table=sheet_name, storage_connector=self)
                for sheet_name in self._data_source_api._get_google_sheet_names(self)
            ]

        return self._data_source_api._get_tables(self, database)

    @public
    def get_data(
        self,
        data_source: ds.DataSource,
        use_cached: bool = True,
        file_columns: list[str] | None = None,
    ) -> DataSourceData | None:
        """Retrieve the data from the data source.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            sc = fs.get_storage_connector("conn_name")

            tables = sc.get_tables("database_name")

            data = sc.get_data(tables[0])
            ```
        Parameters:
            data_source (DataSource): The data source to retrieve data from.
            use_cached (bool): Whether to use cached data if available. Only supported for CRM, Google Sheets, and REST connectors. Defaults to `True`.
            file_columns: SQL Server only: `varbinary(max)` or `image` columns to store as files, besides the FILESTREAM columns; `[]` for the FILESTREAM columns alone.
                Leave it `None` to read the source schema, as for an external feature group.
                Each file column is returned as a string path feature and a bigint `<column>_size` feature, and the preview shows its size instead of the bytes.

        Returns:
            An object containing the data retrieved from the data source, or `None` when the backend answered with an empty body.

        Raises:
            hopsworks.client.exceptions.DataSourceException: If the schema fetch failed for the data source.
        """
        if self.type in (StorageConnector.GMAIL, StorageConnector.OUTLOOK):
            raise ValueError(
                "Mail data sources are not previewed; copy the mailbox with sync() and read its feature group."
            )
        if self.type == StorageConnector.CONFLUENCE:
            raise ValueError(
                "Confluence data sources are not previewed; copy spaces with sync() and read its feature group."
            )
        if self.type in [
            StorageConnector.REST,
            StorageConnector.CRM,
            StorageConnector.GOOGLE_SHEETS,
        ]:
            if not data_source.table:
                raise ValueError(
                    f"{self.type} data sources require a table name in data_source.table."
                )
            if self.type == StorageConnector.REST and data_source.rest_endpoint is None:
                data_source.rest_endpoint = RestEndpointConfig()
            return self._get_no_sql_data(data_source, use_cached)
        self._require_credentials()
        data = self._data_source_api._get_data(data_source, file_columns=file_columns)
        # When the source refuses the read, the backend still answers 200 and reports the failure
        # in schemaFetchFailed, so the UI can render the source's own message.
        # Read the features off that reply and the schema is simply empty, with the reason in a
        # field nobody looked at, so raise it here as the NoSQL path does.
        if data is not None:
            self._raise_if_schema_fetch_failed(data, data_source)
        return data

    @public
    def get_data_batch(
        self, data_sources: list[ds.DataSource], use_cached=True
    ) -> dict[str, DataSourceData]:
        """Retrieve the data of several data sources with a single schema-fetch job.

        Only supported for CRM, Google Sheets, and REST connectors.
        The backend starts ONE job that fetches the schemas of all resources sequentially in one container, instead of one job per resource.
        This call blocks until every resource has been fetched.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            sc = fs.get_storage_connector("conn_name")

            tables = sc.get_tables()

            data_by_resource = sc.get_data_batch(tables[:3])
            ```
        Parameters:
            data_sources: The data sources to retrieve data for; each needs a table name in `data_source.table`.
            use_cached: Whether to use cached data if available. Defaults to `True`.

        Returns:
            A dictionary mapping each resource name to the data retrieved for it.

        Raises:
            hopsworks.client.exceptions.DataSourceException: If the schema fetch failed for one or more resources.
        """
        if self.type not in [
            StorageConnector.REST,
            StorageConnector.CRM,
            StorageConnector.GOOGLE_SHEETS,
        ]:
            raise ValueError(
                "Batch data retrieval is only supported for CRM, Google Sheets, and REST connectors."
            )
        if not data_sources:
            raise ValueError("At least one data source must be provided.")
        for data_source in data_sources:
            if not data_source.table:
                raise ValueError(
                    f"{self.type} data sources require a table name in data_source.table."
                )
            if self.type == StorageConnector.REST and data_source.rest_endpoint is None:
                data_source.rest_endpoint = RestEndpointConfig()

        results = self._data_source_api._start_no_sql_schema_fetch(
            self, data_sources, use_cached
        )
        while any(data.schema_fetch_in_progress for data in results.values()):
            time.sleep(3)
            _logger.info("Schema fetch in progress...")
            # polling re-uses the batch endpoint without forceRefetch: the running
            # job is reported, never restarted
            results = self._data_source_api._start_no_sql_schema_fetch(
                self, data_sources
            )

        failed = {
            name: data for name, data in results.items() if data.schema_fetch_failed
        }
        if failed:
            details = "\n".join(
                f"{name}:\n{data.schema_fetch_logs}" for name, data in failed.items()
            )
            raise DataSourceException(
                f"Schema fetch failed for {len(failed)} of {len(results)} resource(s)"
                f" on data source '{self.name}':\n{details}"
            )
        _logger.info("Schema fetch succeeded for all %d resources.", len(results))
        return results

    @public
    def get_metadata(self, data_source: ds.DataSource) -> dict:
        """Retrieve metadata information about the data source.

        Example:
            ```python
            # connect to the Feature Store
            fs = ...

            sc = fs.get_storage_connector("conn_name")

            tables = sc.get_tables("database_name")

            metadata = sc.get_metadata(tables[0])
            ```

        Parameters:
            data_source: The data source to retrieve metadata from.

        Returns:
            A dictionary containing metadata about the data source.
        """
        if self.type in [
            StorageConnector.REST,
            StorageConnector.CRM,
            StorageConnector.GOOGLE_SHEETS,
            StorageConnector.GMAIL,
            StorageConnector.OUTLOOK,
            StorageConnector.CONFLUENCE,
        ]:
            raise ValueError("This connector type does not support fetching metadata.")
        return self._data_source_api._get_metadata(data_source)

    @public
    def infer_metadata(
        self,
        data_source: ds.DataSource,
        preview_data: DataSourceData | None = None,
    ) -> InferredMetadata:
        """Use platform intelligence to infer feature metadata for a data source table.

        Calls the same backend used by the "Infer metadata" button in the UI when
        creating an external feature group: an LLM proposes per-column renames,
        Hopsworks types, descriptions, and a suggested primary key and event time.

        Example:
            ```python
            fs = ...

            sc = fs.get_storage_connector("conn_name")

            tables = sc.get_tables("database_name")

            inferred = sc.infer_metadata(tables[0])
            ```

        Parameters:
            data_source: The data source (typically a table returned by `get_tables`) to infer metadata for.
            preview_data: Pre-fetched preview data to skip a server round-trip; if `None`, a preview is fetched via `get_data`.

        Returns:
            An object containing the suggested feature renames, types, descriptions, primary key, event time, and feature group description.

        Raises:
            hopsworks.client.exceptions.PlatformIntelligenceException: If platform intelligence is not available to the project, the LLM Gateway cannot be used right now, or the LLM call fails.
            hopsworks.client.exceptions.DataSourceException: If the schema fetch failed for the data source, or it returned no data to infer from.
        """
        if preview_data is None:
            preview_data = self.get_data(data_source)
        if preview_data is None:
            raise DataSourceException(
                f"No data was returned for {self._describe_source(data_source)},"
                " so there is nothing to infer metadata from."
            )
        return self._data_source_api._infer_metadata(self, preview_data)

    def _get_no_sql_data(
        self, data_source: ds.DataSource, use_cached=True
    ) -> DataSourceData:
        data: DataSourceData = self._data_source_api._get_no_sql_data(
            self, data_source, use_cached
        )

        while data.schema_fetch_in_progress:
            time.sleep(3)
            data = self._data_source_api._get_no_sql_data(self, data_source)
            _logger.info("Schema fetch in progress...")

        self._raise_if_schema_fetch_failed(data, data_source)
        _logger.info("Schema fetch succeeded.")

        return data

    def _describe_source(self, data_source: ds.DataSource) -> str:
        """Name a data source for an error message, by the resource it reads and this connector."""
        described = data_source._describe()
        if described is None:
            return f"data source '{self.name}'"
        return f"{described} on data source '{self.name}'"

    def _raise_if_schema_fetch_failed(
        self, data: DataSourceData, data_source: ds.DataSource
    ) -> None:
        if data.schema_fetch_failed:
            raise DataSourceException(
                f"Schema fetch failed for {self._describe_source(data_source)}:"
                f"\n{data.schema_fetch_logs}"
            )


@public
class HopsFSConnector(StorageConnector):
    type = StorageConnector.HOPSFS

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        hopsfs_path: str | None = None,
        dataset_name: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        # HopsFS
        self._hopsfs_path = hopsfs_path
        self._dataset_name = dataset_name

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "hopsfsPath": self._hopsfs_path,
                "datasetName": self._dataset_name,
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}

    def _get_path(self, sub_path: str) -> str:
        if sub_path:
            if self._hopsfs_path:
                return os.path.join(self._hopsfs_path, sub_path)
            return sub_path
        return self._hopsfs_path

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a path into a dataframe using the HopsFS storage connector.

        Parameters:
            query:
                Not used for HopsFS. Kept for interface consistency.
            data_format: The file format to be read, e.g., `csv`, `parquet`.
            options: Any additional key/value options to be passed to the connector.
            path:
                Path to be read within HopsFS. If the connector has a base path configured,
                relative paths will be resolved against it. Absolute `hopsfs://` paths are used as-is.
            dataframe_type:
                The type of the returned dataframe.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Returns:
            The read dataframe.
        """
        if path is None:
            path = ""
        if not path.startswith("hopsfs://"):
            path = self._get_path(path)
        return engine._get_instance()._read(
            self, data_format, options or {}, path, dataframe_type
        )


@public
class S3Connector(StorageConnector):
    """A data source on an S3 bucket, in AWS or in an S3-compatible store.

    Set [`endpoint`][hsfs.storage_connector.S3Connector.endpoint] to use an S3-compatible store such as MinIO, Dell ECS or Ceph.
    Such a data source needs an access key and a secret key, and cannot use IAM roles.
    Without a region it gets `us-east-1`, which stores without regions accept.

    Example:
        ```python
        sc = hsfs.storage_connector.S3Connector(
            id=None,
            name="ecs_landing",
            featurestore_id=fs.id,
            bucket="landing",
            region="us-east-1",
            access_key="...",
            secret_key="...",
            endpoint="https://s3.example.com:9021",
            path_style_access=True,
        )
        sc.save()
        ```
    """

    type = StorageConnector.S3

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        # members specific to type of connector
        access_key: str | None = None,
        secret_key: str | None = None,
        server_encryption_algorithm: str | None = None,
        server_encryption_key: str | None = None,
        bucket: str | None = None,
        path: str | None = None,
        region: str | None = None,
        session_token: str | None = None,
        iam_role: str | None = None,
        arguments: dict[str, Any] | None = None,
        endpoint: str | None = None,
        path_style_access: bool | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        # S3
        self._endpoint = endpoint
        self._path_style_access = path_style_access
        self._access_key = access_key
        self._secret_key = secret_key
        self._server_encryption_algorithm = server_encryption_algorithm
        self._server_encryption_key = server_encryption_key
        self._bucket = bucket
        self._path = path
        self._region = region
        self._session_token = session_token
        self._iam_role = iam_role
        self._arguments = (
            {opt["name"]: opt["value"] for opt in arguments} if arguments else {}
        )

    @public
    @property
    def access_key(self) -> str | None:
        """Access key."""
        return self._access_key

    @public
    @property
    def secret_key(self) -> str | None:
        """Secret key."""
        return self._secret_key

    @public
    @property
    def server_encryption_algorithm(self) -> str | None:
        """Encryption algorithm if server-side S3 bucket encryption is enabled."""
        return self._server_encryption_algorithm

    @public
    @property
    def server_encryption_key(self) -> str | None:
        """Encryption key if server-side S3 bucket encryption is enabled."""
        return self._server_encryption_key

    @public
    @property
    def bucket(self) -> str | None:
        """Return the bucket for S3 connectors."""
        return self._bucket

    @public
    @property
    def region(self) -> str | None:
        """Return the region for S3 connectors."""
        return self._region

    @public
    @property
    def session_token(self) -> str | None:
        """Session token."""
        return self._session_token

    @public
    @property
    def iam_role(self) -> str | None:
        """IAM role."""
        return self._iam_role

    @public
    @property
    def path(self) -> str | None:
        """If the connector refers to a path (e.g. S3) - return the path of the connector."""
        return posixpath.join(
            "s3://" + self._bucket, *os.path.split(self._path if self._path else "")
        )

    @public
    @property
    def arguments(self) -> dict[str, Any] | None:
        """Additional spark options for the S3 connector, passed as a dictionary.

        These are set using the `Spark Options` field in the UI when creating the connector.
        Example: `{"fs.s3a.endpoint": "s3.eu-west-1.amazonaws.com", "fs.s3a.path.style.access": "true"}`.
        For an S3-compatible store, set [`endpoint`][hsfs.storage_connector.S3Connector.endpoint] instead, which every Hopsworks client honours.
        """
        return self._arguments

    @public
    @property
    def endpoint(self) -> str | None:
        """The S3-compatible store this data source targets, as `http(s)://host[:port]`.

        `None` means AWS S3.
        The backend refuses an endpoint without an access key and a secret key, together with an IAM role, or next to the `fs.s3a.endpoint` and `fs.s3a.path.style.access` Spark options it replaces.
        A data source with an endpoint and no region gets the region `us-east-1`.
        An update that leaves it `None` keeps the stored endpoint; an empty string removes it.
        Changing it moves the data source, and the data it already holds stays on the previous store.
        """
        return self._endpoint

    @public
    @property
    def path_style_access(self) -> bool | None:
        """Whether requests to the endpoint name the bucket in the URL path instead of the host name.

        Most S3-compatible stores need it, since their host names do not resolve per bucket.
        It applies only together with an [`endpoint`][hsfs.storage_connector.S3Connector.endpoint], and `None` reads as `False`.
        """
        return self._path_style_access

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "bucket": self._bucket,
                "accessKey": self._access_key,
                "secretKey": self._secret_key,
                "serverEncryptionAlgorithm": self._server_encryption_algorithm,
                "serverEncryptionKey": self._server_encryption_key,
                "path": self._path,
                "region": self._region,
                "sessionToken": self._session_token,
                "iamRole": self._iam_role,
                "arguments": [
                    {"name": k, "value": v} for k, v in self._arguments.items()
                ],
                "endpoint": self._endpoint,
                "pathStyleAccess": self._path_style_access,
            }
        )
        return payload

    def _check_stored(self, stored: StorageConnector) -> None:
        if self._endpoint and self._endpoint.strip() and not stored._endpoint:
            raise FeatureStoreException(
                f"Data source '{self._name}' was saved without its endpoint, so it targets AWS S3: "
                "the Hopsworks cluster predates S3-compatible storage. "
                "Upgrade Hopsworks to 5.3 or later before using an endpoint."
            )

    def spark_options(self) -> dict[str, str]:
        return self._arguments

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Prepare Spark to use this Storage Connector.

        ```python
        conn.prepare_spark()

        spark.read.format("json").load("s3a://[bucket]/path")

        # or
        spark.read.format("json").load(conn.prepare_spark("s3a://[bucket]/path"))
        ```

        Parameters:
            path: Path to prepare for reading from cloud storage.
        """
        self._refetch()
        return engine._get_instance()._setup_storage_connector(self, path)

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return options to be passed to an external S3 connector library.

        The keys follow DuckDB's S3 secret: `endpoint` is a `host[:port]`, `use_ssl` a boolean and `url_style` either `path` or `vhost`.
        With an [`endpoint`][hsfs.storage_connector.S3Connector.endpoint] set, all three come from it and [`path_style_access`][hsfs.storage_connector.S3Connector.path_style_access].
        Otherwise they come from the `fs.s3a.endpoint`, `fs.s3a.connection.ssl.enabled` and `fs.s3a.path.style.access` Spark options, when those are set.

        Info: `"false"` in the Spark options takes effect, ~=5.3.0
            Before 5.3.0, `use_ssl` was the option's string as given and `url_style` was `path` for any value of `fs.s3a.path.style.access`, so `"false"` read as true.
        """
        self._refetch()
        options = {
            "access_key": self.access_key,
            "secret_key": self.secret_key,
            "session_token": self.session_token,
            "region": self.region,
        }
        if self.endpoint:
            parts = urlsplit(self.endpoint)
            options["endpoint"] = parts.netloc
            options["use_ssl"] = parts.scheme == "https"
            options["url_style"] = "path" if self.path_style_access else "vhost"
            return options
        if not self.arguments:
            return options
        # Spark's s3a and DuckDB name the same settings differently:
        # https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/connecting.html
        # https://duckdb.org/docs/stable/core_extensions/httpfs/s3api
        if self.arguments.get("fs.s3a.endpoint"):
            options["endpoint"] = self.arguments.get("fs.s3a.endpoint")
        if self.arguments.get("fs.s3a.connection.ssl.enabled"):
            options["use_ssl"] = (
                str(self.arguments.get("fs.s3a.connection.ssl.enabled")).lower()
                == "true"
            )
        if self.arguments.get("fs.s3a.path.style.access"):
            options["url_style"] = (
                "path"
                if str(self.arguments.get("fs.s3a.path.style.access")).lower() == "true"
                else "vhost"
            )
        return options

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a query or a path into a dataframe using the storage connector.

        Note, paths are only supported for object stores like S3, HopsFS and ADLS, while queries are meant for JDBC or databases like Redshift and Snowflake.

        Parameters:
            query: Not relevant for S3 connectors.
            data_format: The file format of the files to be read, e.g. `csv`, `parquet`.
            options: Any additional key/value options to be passed to the S3 connector.
            path: Path within the bucket to be read.
            dataframe_type:
                The type of the returned dataframe.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Returns:
            `DataFrame`.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: With the Spark engine, if the data source has an endpoint and `path` is in another bucket, or if the Spark application already uses the bucket name with another store.
        """
        if path is None:
            path = ""
        self._refetch()
        options = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        if not path.startswith(("s3://", "s3a://")):
            path = self._get_path(path)
            print(
                f"Prepending default bucket specified on connector, final path: {path}"
            )

        return engine._get_instance()._read(
            self, data_format, options, path, dataframe_type
        )

    def _get_path(self, sub_path: str) -> str:
        return posixpath.join(self.path, *os.path.split(sub_path))


@public
class RedshiftConnector(StorageConnector):
    type = StorageConnector.REDSHIFT
    JDBC_FORMAT = "jdbc"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        cluster_identifier: str | None = None,
        database_driver: str | None = None,
        database_endpoint: str | None = None,
        database_name: str | None = None,
        database_port: int | str | None = None,
        table_name: str | None = None,
        database_user_name: str | None = None,
        auto_create: bool | None = None,
        database_password: str | None = None,
        database_group: str | None = None,
        iam_role: Any | None = None,
        arguments: dict[str, Any] | None = None,
        expiration: int | str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        # Redshift
        self._cluster_identifier = cluster_identifier
        self._database_driver = database_driver
        self._database_endpoint = database_endpoint
        self._database_name = database_name
        self._database_port = database_port
        self._table_name = table_name
        self._database_user_name = database_user_name
        self._auto_create = auto_create
        self._database_password = database_password
        self._database_group = database_group
        self._iam_role = iam_role
        self._arguments = (
            {arg["name"]: arg.get("value", None) for arg in arguments}
            if isinstance(arguments, list)
            else arguments
        )
        self._expiration = expiration

    @public
    @property
    def cluster_identifier(self) -> str | None:
        """Cluster identifier for redshift cluster."""
        return self._cluster_identifier

    @public
    @property
    def database_driver(self) -> str | None:
        """Database endpoint for redshift cluster."""
        return self._database_driver

    @public
    @property
    def database_endpoint(self) -> str | None:
        """Database endpoint for redshift cluster."""
        return self._database_endpoint

    @public
    @property
    def database_name(self) -> str | None:
        """Database name for redshift cluster."""
        return self._database_name

    @public
    @property
    def database_port(self) -> int | str | None:
        """Database port for redshift cluster."""
        return self._database_port

    @public
    @property
    def table_name(self) -> str | None:
        """Table name for redshift cluster."""
        return self._table_name

    @public
    @property
    def database_user_name(self) -> str | None:
        """Database username for redshift cluster."""
        return self._database_user_name

    @public
    @property
    def auto_create(self) -> bool | None:
        """Database username for redshift cluster."""
        return self._auto_create

    @public
    @property
    def database_group(self) -> str | None:
        """Database username for redshift cluster."""
        return self._database_group

    @public
    @property
    def database_password(self) -> str | None:
        """Database password for redshift cluster."""
        return self._database_password

    @public
    @property
    def iam_role(self) -> Any | None:
        """IAM role."""
        return self._iam_role

    @public
    @property
    def expiration(self) -> int | str | None:
        """Cluster temporary credential expiration time."""
        return self._expiration

    @public
    @property
    def arguments(self) -> str | None:
        """Additional JDBC, REDSHIFT, or Snowflake arguments."""
        if isinstance(self._arguments, dict):
            return ",".join(
                [k + ("" if v is None else "=" + v) for k, v in self._arguments.items()]
            )
        return self._arguments

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "clusterIdentifier": self._cluster_identifier,
                "databaseDriver": self._database_driver,
                "databaseEndpoint": self._database_endpoint,
                "databaseName": self._database_name,
                "databasePort": self._database_port,
                "tableName": self._table_name,
                "databaseUserName": self._database_user_name,
                "autoCreate": self._auto_create,
                "databasePassword": self._database_password,
                "databaseGroup": self._database_group,
                "iamRole": self._iam_role,
                "expiration": self._expiration,
                "arguments": (
                    [{"name": k, "value": v} for k, v in self._arguments.items()]
                    if isinstance(self._arguments, dict)
                    else self._arguments
                ),
            }
        )
        return payload

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return options to be passed to an external Redshift connector library."""
        props = {
            "host": self._cluster_identifier + "." + self._database_endpoint,
            "port": self._database_port,
            "database": self._database_name,
        }
        if self._database_user_name:
            props["user"] = self._database_user_name
        if self._database_password:
            props["password"] = self._database_password
        if self._iam_role:
            props["iam_role"] = self._iam_role
            props["iam"] = "True"
        return props

    def spark_options(self) -> dict[str, Any]:
        connstr = (
            "jdbc:redshift://"
            + self._cluster_identifier
            + "."
            + self._database_endpoint
            + ":"
            + str(self._database_port)
            + "/"
            + self._database_name
        )
        if isinstance(self.arguments, str):
            connstr = connstr + "?" + self.arguments
        props = {
            "url": connstr,
            "driver": self._database_driver,
            "user": self._database_user_name,
            "password": self._database_password,
        }
        if self._table_name is not None:
            props["dbtable"] = self._table_name

        return props

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a table or query into a dataframe using the storage connector.

        Parameters:
            query: By default, the storage connector will read the table configured together
                with the connector, if any. It's possible to overwrite this by passing a SQL
                query here.
            data_format: Not relevant for JDBC based connectors such as Redshift.
            options: Any additional key/value options to be passed to the JDBC connector.
            path: Not relevant for JDBC based connectors such as Redshift.
            dataframe_type: str, optional. The type of the returned dataframe.
                Possible values are `"default"`, `"spark"`,`"pandas"`, `"polars"`, `"numpy"` or `"python"`.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Returns:
            `DataFrame`.
        """
        # refetch to update temporary credentials
        self._storage_connector_api._refetch(self)
        options = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        if query:
            options["query"] = query
            # if table also specified we override to use query
            options.pop("dbtable", None)

        return engine._get_instance()._read(
            self, self.JDBC_FORMAT, options, None, dataframe_type
        )

    @public
    def refetch(self) -> None:
        """Refetch storage connector in order to retrieve updated temporary credentials."""
        self._refetch()


@public
class AdlsConnector(StorageConnector):
    type = StorageConnector.ADLS

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        generation: str | None = None,
        directory_id: str | None = None,
        application_id: str | None = None,
        service_credential: str | None = None,
        account_name: str | None = None,
        container_name: str | None = None,
        spark_options: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        # ADL
        self._generation = generation
        self._directory_id = directory_id
        self._application_id = application_id
        self._account_name = account_name
        self._service_credential = service_credential
        self._container_name = container_name

        self._spark_options = (
            {opt["name"]: opt["value"] for opt in spark_options}
            if spark_options
            else {}
        )

    @public
    @property
    def generation(self) -> str | None:
        """Generation of the ADLS storage connector."""
        return self._generation

    @public
    @property
    def directory_id(self) -> str | None:
        """Directory ID of the ADLS storage connector."""
        return self._directory_id

    @public
    @property
    def application_id(self) -> str | None:
        """Application ID of the ADLS storage connector."""
        return self._application_id

    @public
    @property
    def account_name(self) -> str | None:
        """Account name of the ADLS storage connector."""
        return self._account_name

    @public
    @property
    def container_name(self) -> str | None:
        """Container name of the ADLS storage connector."""
        return self._container_name

    @public
    @property
    def service_credential(self) -> str | None:
        """Service credential of the ADLS storage connector."""
        return self._service_credential

    @public
    @property
    def path(self) -> str | None:
        """If the connector refers to a path (e.g. ADLS) - return the path of the connector."""
        if self.generation == 2:
            return f"abfss://{self.container_name}@{self.account_name}.dfs.core.windows.net"
        return f"adl://{self.account_name}.azuredatalakestore.net"

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "generation": self._generation,
                "directoryId": self._directory_id,
                "applicationId": self._application_id,
                "serviceCredential": self._service_credential,
                "accountName": self._account_name,
                "containerName": self._container_name,
                "sparkOptions": (
                    [{"name": k, "value": v} for k, v in self._spark_options.items()]
                    if self._spark_options
                    else None
                ),
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return self._spark_options

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Prepare Spark to use this Storage Connector.

        ```python
        conn.prepare_spark()

        spark.read.format("json").load("abfss://[container-name]@[account_name].dfs.core.windows.net/[path]")

        # or
        spark.read.format("json").load(conn.prepare_spark("abfss://[container-name]@[account_name].dfs.core.windows.net/[path]"))
        ```

        Parameters:
            path: Path to prepare for reading from cloud storage.
        """
        return engine._get_instance()._setup_storage_connector(self, path)

    def _get_path(self, sub_path: str) -> str:
        return os.path.join(self.path, sub_path)

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a path into a dataframe using the storage connector.

        Parameters:
            query: Not relevant for ADLS connectors.
            data_format: The file format of the files to be read, e.g. `csv`, `parquet`.
            options: Any additional key/value options to be passed to the ADLS connector.
            path:
                Path within the bucket to be read.
                For example, path=`path` will read directly from the container specified on connector by constructing the URI as 'abfss://[container-name]@[account_name].dfs.core.windows.net/[path]'.
                If no path is specified default container path will be used from connector.
            dataframe_type: str, optional. The type of the returned dataframe.
                Possible values are `"default"`, `"spark"`,`"pandas"`, `"polars"`, `"numpy"` or `"python"`.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Returns:
            `DataFrame`.
        """
        if path is None:
            path = ""
        path = path.strip()
        if not path.startswith("abfss://") or path.startswith("adl://"):
            path = self._get_path(path)
            print(f"Using default container specified on connector, final path: {path}")

        return engine._get_instance()._read(
            self, data_format, options or {}, path, dataframe_type
        )


@public
class SnowflakeConnector(StorageConnector):
    type = StorageConnector.SNOWFLAKE
    SNOWFLAKE_FORMAT = "net.snowflake.spark.snowflake"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        # members specific to type of connector
        database: str | None = None,
        password: str | None = None,
        token: str | None = None,
        role: Any | None = None,
        schema: str | None = None,
        table: str | None = None,
        url: str | None = None,
        user: Any | None = None,
        warehouse: str | None = None,
        application: Any | None = None,
        sf_options: dict[str, Any] | None = None,
        private_key: str | None = None,
        passphrase: str | None = None,
        token_url: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        scope: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        # SNOWFLAKE
        self._url = url
        self._warehouse = warehouse
        self._database = database
        self._user = user
        self._password = password
        self._token = token
        self._schema = schema
        self._table = table
        self._role = role
        self._application = application
        self._private_key = private_key
        self._passphrase = passphrase
        self._token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._scope = scope

        self._options = (
            {opt["name"]: opt["value"] for opt in sf_options} if sf_options else {}
        )

    @public
    @property
    def url(self) -> str | None:
        """URL of the Snowflake storage connector."""
        return self._url

    @public
    @property
    def warehouse(self) -> str | None:
        """Warehouse of the Snowflake storage connector."""
        return self._warehouse

    @public
    @property
    def database(self) -> str | None:
        """Database of the Snowflake storage connector."""
        return self._database

    @public
    @property
    def user(self) -> Any | None:
        """User of the Snowflake storage connector."""
        return self._user

    @public
    @property
    def password(self) -> str | None:
        """Password of the Snowflake storage connector."""
        return self._password

    @public
    @property
    def token(self) -> str | None:
        """OAuth token of the Snowflake storage connector."""
        return self._token

    @public
    @property
    def schema(self) -> str | None:
        """Schema of the Snowflake storage connector."""
        return self._schema

    @public
    @property
    def table(self) -> str | None:
        """Table of the Snowflake storage connector."""
        return self._table

    @public
    @property
    def role(self) -> Any | None:
        """Role of the Snowflake storage connector."""
        return self._role

    @public
    @property
    def account(self) -> str | None:
        """Account of the Snowflake storage connector."""
        return self._url.replace("https://", "").replace(".snowflakecomputing.com", "")

    @public
    @property
    def application(self) -> Any:
        """Application of the Snowflake storage connector."""
        return self._application

    @public
    @property
    def options(self) -> dict[str, Any] | None:
        """Additional options for the Snowflake storage connector."""
        return self._options

    @public
    @property
    def private_key(self) -> str | None:
        """Path to the private key file for key pair authentication."""
        return self._private_key

    @public
    @property
    def passphrase(self) -> str | None:
        """Passphrase for the private key file."""
        return self._passphrase

    @public
    @property
    def token_url(self) -> str | None:
        """Token endpoint of the identity provider, for OAuth client credentials through Snowflake External OAuth."""
        return self._token_url

    @public
    @property
    def client_id(self) -> str | None:
        """Client ID of the OAuth client, for OAuth client credentials."""
        return self._client_id

    @public
    @property
    def client_secret(self) -> str | None:
        """Client secret set on this object to be saved; Hopsworks never returns a stored one."""
        return self._client_secret

    @public
    @property
    def scope(self) -> str | None:
        """Scope the access token is requested with; `None` means `session:role:<role>`."""
        return self._scope

    @public
    def snowflake_connector_options(self) -> dict[str, Any] | None:
        """Alias for `connector_options`.

        Returns:
            A dictionary with the needed arguments for you to connect to a Snowflake database.
        """
        return self.connector_options()

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "url": self._url,
                "warehouse": self._warehouse,
                "database": self._database,
                "user": self._user,
                "password": self._password,
                "token": self._token,
                "schema": self._schema,
                "table": self._table,
                "role": self._role,
                "application": self._application,
                "privateKey": self._private_key,
                "passphrase": self._passphrase,
                "tokenUrl": self._token_url,
                "clientId": self._client_id,
                "clientSecret": self._client_secret,
                "scope": self._scope,
                "sfOptions": (
                    [{"name": k, "value": v} for k, v in self._options.items()]
                    if self._options
                    else None
                ),
            }
        )
        return payload

    @public
    def connector_options(self) -> dict[str, Any] | None:
        """Prepare a Python dictionary with the needed arguments for you to connect to a Snowflake database.

        It is useful for the `snowflake.connector` Python library, which this client does
        not depend on and does not install. Install it yourself to use the example below:

        ```bash
        pip install snowflake-connector-python
        ```

        ```python
        import snowflake.connector

        sc = fs.get_storage_connector("snowflake_conn")
        ctx = snowflake.connector.connect(**sc.connector_options())
        ```

        Returns:
            A dictionary with the needed arguments for you to connect to a Snowflake database.
        """
        props = {
            "user": self._user,
            "account": self.account,
            "database": self._database + "/" + self._schema,
        }
        if self._password:
            props["password"] = self._password
        elif self._token or self._client_id:
            props["authenticator"] = "oauth"
            props["token"] = self._oauth_token()
        elif self._private_key:
            props["private_key"] = self._private_key_der()
        if self._warehouse:
            props["warehouse"] = self._warehouse
        if self._role:
            props["role"] = self._role
        if self._application:
            props["application"] = self._application
        return props

    def spark_options(self) -> dict[str, Any]:
        # A copy, so credentials never land in the options a later save sends back.
        props = dict(self._options)
        props["sfURL"] = self._url
        props["sfSchema"] = self._schema
        props["sfDatabase"] = self._database
        props["sfUser"] = self._user
        if self._password:
            props["sfPassword"] = self._password
        elif self._token or self._client_id:
            props["sfAuthenticator"] = "oauth"
            props["sfToken"] = self._oauth_token()
        elif self._private_key:
            private_key_content = self._read_private_key()
            if private_key_content:
                props["pem_private_key"] = private_key_content

        if self._warehouse:
            props["sfWarehouse"] = self._warehouse
        if self._application:
            props["application"] = self._application
        if self._role:
            props["sfRole"] = self._role
        if self._table:
            props["dbtable"] = self._table

        return props

    def _oauth_token(self) -> str:
        """The stored OAuth token, or with client credentials a token Hopsworks mints for this read."""
        if not self._client_id:
            return self._token
        bearer = self._storage_connector_api._get_snowflake_bearer(
            self._featurestore_id, self._name
        )
        return bearer["access_token"]

    def _load_private_key(self):
        return serialization.load_pem_private_key(
            self._private_key.encode(),
            password=self._passphrase.encode() if self._passphrase else None,
            backend=default_backend(),
        )

    def _private_key_der(self) -> bytes:
        """Return the private key as unencrypted PKCS#8 DER.

        That is the only form `snowflake.connector.connect` accepts for its
        `private_key` argument; the spark-snowflake `pem_private_key` option
        takes the header-stripped string from `_read_private_key` instead.
        """
        return self._load_private_key().private_bytes(
            encoding=serialization.Encoding.DER,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )

    def _read_private_key(self) -> str | None:
        """Reads the private key from the specified key path."""
        p_key = self._load_private_key()

        private_key_bytes = p_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        private_key_content = private_key_bytes.decode("UTF-8")
        # remove both regular and encrypted PEM headers, e.g.
        # -----BEGIN PRIVATE KEY----- and -----BEGIN ENCRYPTED PRIVATE KEY-----
        return re.sub(
            r"-*\s*(BEGIN|END)(?: ENCRYPTED)? PRIVATE KEY-*\r?\n",
            "",
            private_key_content,
        ).replace("\n", "")

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a table or query into a dataframe using the storage connector.

        Parameters:
            query: By default, the storage connector will read the table configured together
                with the connector, if any. It's possible to overwrite this by passing a SQL
                query here.
            data_format: Not relevant for Snowflake connectors.
            options: Any additional key/value options to be passed to the engine.
            path: Not relevant for Snowflake connectors.
            dataframe_type: str, optional. The type of the returned dataframe.
                Possible values are `"default"`, `"spark"`,`"pandas"`, `"polars"`, `"numpy"` or `"python"`.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Returns:
            `DataFrame`.
        """
        # validate engine supports connector type
        if not engine._get_instance()._is_connector_type_supported(self.type):
            raise NotImplementedError(
                "Snowflake connector not yet supported for engine: "
                + engine._get_type()
            )

        options = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        if query:
            options["query"] = query
            # if table also specified we override to use query
            options.pop("dbtable", None)

        return engine._get_instance()._read(
            self, self.SNOWFLAKE_FORMAT, options, None, dataframe_type
        )

    @public
    def prepare_spark(self, path=None):
        return engine._get_instance()._setup_storage_connector(self, path)


@public
class SapHanaConnector(StorageConnector):
    """SAP HANA storage connector backed by the SAP JDBC driver.

    Use this connector to register an external feature group whose data lives
    in SAP HANA, and to ingest data from HANA via the dlt-based ingestion job.
    """

    type = StorageConnector.SAP_HANA
    JDBC_FORMAT = "jdbc"
    DRIVER = "com.sap.db.jdbc.Driver"
    DEFAULT_PORT = 39015

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        schema: str | None = None,
        table: str | None = None,
        user: str | None = None,
        password: str | None = None,
        application: str | None = None,
        arguments: list[dict[str, Any]] | dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        self._host = host
        self._port = port if port is not None else self.DEFAULT_PORT
        self._database = database
        self._schema = schema
        self._table = table
        self._user = user
        self._password = password
        self._application = application
        self._arguments = (
            {opt["name"]: opt["value"] for opt in arguments}
            if isinstance(arguments, list)
            else arguments
            if isinstance(arguments, dict)
            else {}
        )

    @public
    @property
    def host(self) -> str | None:
        """Hostname of the SAP HANA endpoint."""
        return self._host

    @public
    @property
    def port(self) -> int | None:
        """Port of the SAP HANA endpoint."""
        return self._port

    @public
    @property
    def database(self) -> str | None:
        """Tenant database name on the SAP HANA endpoint."""
        return self._database

    @public
    @property
    def schema(self) -> str | None:
        """Default schema applied to unqualified queries."""
        return self._schema

    @public
    @property
    def table(self) -> str | None:
        """Table the connector points at when no query is provided."""
        return self._table

    @public
    @property
    def user(self) -> str | None:
        """Database user."""
        return self._user

    @public
    @property
    def password(self) -> str | None:
        """Database password."""
        return self._password

    @public
    @property
    def application(self) -> str | None:
        """Optional SAP HANA application name surfaced for session tracing."""
        return self._application

    @public
    @property
    def options(self) -> dict[str, Any]:
        """Additional Spark and JDBC options merged into reads."""
        return self._arguments

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "host": self._host,
                "port": self._port,
                "database": self._database,
                "schema": self._schema,
                "table": self._table,
                "user": self._user,
                "password": self._password,
                "application": self._application,
                "arguments": (
                    [{"name": k, "value": v} for k, v in self._arguments.items()]
                    if self._arguments
                    else None
                ),
            }
        )
        return payload

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return arguments suitable for an external Python HANA driver such as `hdbcli`.

        ```python
        from hdbcli import dbapi

        sc = fs.get_storage_connector("hana_conn")
        conn = dbapi.connect(**sc.connector_options())
        ```
        """
        props: dict[str, Any] = {
            "address": self._host,
            "port": self._port,
            "user": self._user,
        }
        if self._password:
            props["password"] = self._password
        if self._database:
            props["databaseName"] = self._database
        if self._schema:
            props["currentSchema"] = self._schema
        if self._application:
            props["sessionVariables"] = {"APPLICATION": self._application}
        return props

    def spark_options(self) -> dict[str, Any]:
        """Return Spark JDBC options for the SAP HANA connector."""
        if not self._host:
            raise DataSourceException(
                "SAP HANA connector requires a host. The connector was likely loaded "
                "without credentials (basic info only); refetch it before reading."
            )
        opts: dict[str, Any] = {**(self._arguments or {})}
        opts["driver"] = self.DRIVER
        url = f"jdbc:sap://{self._host}:{self._port}/"
        url_params: list[str] = []
        if self._database:
            url_params.append(f"databaseName={self._database}")
        if self._schema:
            url_params.append(f"currentschema={self._schema}")
        if url_params:
            url += "?" + "&".join(url_params)
        opts["url"] = url
        if self._user:
            opts["user"] = self._user
        if self._password:
            opts["password"] = self._password
        if self._table:
            opts["dbtable"] = self._table
        return opts

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Read a table or query from SAP HANA into a dataframe.

        Parameters:
            query: SQL query to read; overrides any configured table.
            data_format: Not used for SAP HANA.
            options: Extra key/value options passed to the Spark JDBC reader.
            path: Not used for SAP HANA.
            dataframe_type: Type of the returned dataframe.

        Returns:
            `DataFrame`.
        """
        if not engine._get_instance()._is_connector_type_supported(self.type):
            raise NotImplementedError(
                "SAP HANA connector not yet supported for engine: " + engine._get_type()
            )
        self._refetch()
        merged = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        if query:
            merged["query"] = query
            merged.pop("dbtable", None)
        return engine._get_instance()._read(
            self, self.JDBC_FORMAT, merged, None, dataframe_type
        )

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Prepare the Spark session with the SAP HANA driver classpath when needed."""
        return engine._get_instance()._setup_storage_connector(self, path)


@public
class MongoDBConnector(StorageConnector):
    """MongoDB storage connector backed by the official ``mongo-spark-connector`` and ``pymongo``.

    Use this connector to register an external feature group whose data lives in a MongoDB collection.
    The ``connection_string`` is a MongoDB URI without embedded credentials; the username and password
    are kept in the Hopsworks secret store and spliced in at read time.
    """

    type = StorageConnector.MONGODB
    MONGODB_FORMAT = "mongodb"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        connection_string: str | None = None,
        database: str | None = None,
        collection: str | None = None,
        user: str | None = None,
        password: str | None = None,
        auth_source: str | None = None,
        auth_mechanism: str | None = None,
        options: list[dict[str, Any]] | dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._connection_string = connection_string
        self._database = database
        self._collection = collection
        self._user = user
        self._password = password
        self._auth_source = auth_source
        self._auth_mechanism = auth_mechanism
        self._options = (
            {opt["name"]: opt["value"] for opt in options}
            if isinstance(options, list)
            else options
            if isinstance(options, dict)
            else {}
        )

    @public
    @property
    def connection_string(self) -> str | None:
        """MongoDB connection URI (``mongodb://`` or ``mongodb+srv://``) without embedded credentials."""
        return self._connection_string

    @public
    @property
    def database(self) -> str | None:
        """Default database name."""
        return self._database

    @public
    @property
    def collection(self) -> str | None:
        """Default collection name used when none is provided at read time."""
        return self._collection

    @public
    @property
    def user(self) -> str | None:
        """Database user."""
        return self._user

    @public
    @property
    def password(self) -> str | None:
        """Database password resolved from the Hopsworks secret store."""
        return self._password

    @public
    @property
    def auth_source(self) -> str | None:
        """MongoDB ``authSource`` URI parameter (typically ``admin``)."""
        return self._auth_source

    @public
    @property
    def auth_mechanism(self) -> str | None:
        """MongoDB ``authMechanism`` URI parameter (e.g. ``SCRAM-SHA-256``)."""
        return self._auth_mechanism

    @public
    @property
    def options(self) -> dict[str, Any]:
        """Extra options forwarded to the Spark / pymongo client."""
        return self._options

    def _connection_uri(self) -> str:
        """Build a connection URI that embeds the secret credentials and the auth parameters.

        ``authSource`` and ``authMechanism`` are always appended to the URI when set —
        they are valid query parameters independent of whether userinfo is embedded
        (e.g. a deployment authenticating via TLS client certs still needs
        ``authMechanism=MONGODB-X509``). Userinfo is spliced in only when ``user``
        is set; ``password`` remains optional.
        """
        if not self._connection_string:
            raise DataSourceException(
                "MongoDB connector requires a connection_string. The connector was likely "
                "loaded without credentials (basic info only); refetch it before reading."
            )
        from urllib.parse import quote_plus

        base = self._connection_string.strip()
        scheme_end = base.find("://")
        if scheme_end < 0:
            # Malformed URI — surface as-is, the driver's parser will reject it.
            return base
        prefix = base[: scheme_end + 3]
        rest = base[scheme_end + 3 :]
        # Inject userinfo before the host portion only when a user is set.
        if self._user:
            userinfo = quote_plus(self._user)
            if self._password:
                userinfo = f"{userinfo}:{quote_plus(self._password)}"
            rest = f"{userinfo}@{rest}"
        # MongoDB connection-string spec requires a path component (`/`) before
        # the query string. Add an empty path if the URI doesn't already have
        # one before the existing query parameters (or before we add ours).
        host_part, sep_existing, query_existing = rest.partition("?")
        if "/" not in host_part:
            host_part = f"{host_part}/"
        url = f"{prefix}{host_part}"
        params = []
        if sep_existing:
            params.append(query_existing)
        if self._auth_source:
            params.append(f"authSource={quote_plus(self._auth_source)}")
        if self._auth_mechanism:
            params.append(f"authMechanism={quote_plus(self._auth_mechanism)}")
        if params:
            url = url + "?" + "&".join(params)
        return url

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "connectionString": self._connection_string,
                "database": self._database,
                "collection": self._collection,
                "user": self._user,
                "password": self._password,
                "authSource": self._auth_source,
                "authMechanism": self._auth_mechanism,
                "options": (
                    [{"name": k, "value": v} for k, v in self._options.items()]
                    if self._options
                    else None
                ),
            }
        )
        return payload

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return arguments suitable for an external ``pymongo`` client.

        ```python
        from pymongo import MongoClient

        sc = fs.get_storage_connector("mongo_conn")
        client = MongoClient(**sc.connector_options())
        ```

        Forwards any persisted ``self.options`` whose key looks like a
        ``MongoClient`` constructor kwarg (lowercase letters, digits, and
        underscores) so operator-set tuning knobs — ``maxPoolSize``,
        ``serverSelectionTimeoutMS``, ``tlsAllowInvalidCertificates``, etc. —
        reach the driver. Keys that look like URI parameters (camelCase,
        already embedded in ``connection_uri``) and anything non-string are
        dropped to avoid duplicate-config errors from pymongo.
        """
        opts: dict[str, Any] = {"host": self._connection_uri()}
        # Pass through additional pymongo kwargs from self._options. Keep
        # the filter conservative — anything we can't classify confidently
        # is dropped so we don't trip the driver's argument validation.
        for key, value in (self._options or {}).items():
            if not isinstance(key, str) or not key:
                continue
            if key == "host":  # already set from connection_uri
                continue
            if value is None:
                continue
            opts[key] = value
        return opts

    def spark_options(self) -> dict[str, Any]:
        """Return options for ``spark.read.format('mongodb')``."""
        opts: dict[str, Any] = {**(self._options or {})}
        opts["connection.uri"] = self._connection_uri()
        if self._database:
            opts["database"] = self._database
        if self._collection:
            opts["collection"] = self._collection
        return opts

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Read a collection from MongoDB into a dataframe.

        Parameters:
            query: Not used for MongoDB.
            data_format: Not used for MongoDB.
            options: Extra key/value options merged into the Spark reader configuration.
            path: Not used for MongoDB.
            dataframe_type: Type of the returned dataframe.

        Returns:
            `DataFrame`.
        """
        if not engine._get_instance()._is_connector_type_supported(self.type):
            raise NotImplementedError(
                "MongoDB connector not yet supported for engine: " + engine._get_type()
            )
        merged = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        return engine._get_instance()._read(
            self, self.MONGODB_FORMAT, merged, None, dataframe_type
        )

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Ensure the Spark session is wired with the ``mongo-spark-connector`` classpath."""
        return engine._get_instance()._setup_storage_connector(self, path)


@public
class JdbcConnector(StorageConnector):
    type = StorageConnector.JDBC
    JDBC_FORMAT = "jdbc"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        connection_string: str | None = None,
        arguments: dict[str, Any] = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        # JDBC
        self._connection_string = connection_string
        self._arguments = arguments

    @public
    @property
    def connection_string(self) -> str | None:
        """JDBC connection string."""
        return self._connection_string

    @public
    @property
    def arguments(self) -> dict[str, Any] | None:
        """Additional JDBC arguments.

        When running hsfs with PySpark/Spark in Hopsworks, the driver is automatically provided in the classpath but you need to set the `driver` argument to `com.mysql.cj.jdbc.Driver` when creating the Storage Connector.
        """
        return self._arguments

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "connectionString": self._connection_string,
                "arguments": self._arguments,
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        options = (
            {arg.get("name"): arg.get("value") for arg in self._arguments}
            if self._arguments
            else {}
        )

        options["url"] = self._connection_string

        return options

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a query into a dataframe using the storage connector.

        Parameters:
            query: A SQL query to be read.
            data_format: Not relevant for JDBC based connectors.
            options: Any additional key/value options to be passed to the JDBC connector.
            path: Not relevant for JDBC based connectors.
            dataframe_type: str, optional. The type of the returned dataframe.
                Possible values are `"default"`, `"spark"`,`"pandas"`, `"polars"`, `"numpy"` or `"python"`.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Returns:
            `DataFrame`.
        """
        self._refetch()
        options = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        if query:
            options["query"] = query

        return engine._get_instance()._read(
            self, self.JDBC_FORMAT, options, None, dataframe_type
        )


@public
class KafkaConnector(StorageConnector):
    type = StorageConnector.KAFKA
    SPARK_FORMAT = "kafka"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        bootstrap_servers: list[str] | None = None,
        security_protocol: str | None = None,
        ssl_truststore_location: str | None = None,
        ssl_truststore_password: str | None = None,
        ssl_keystore_location: str | None = None,
        ssl_keystore_password: str | None = None,
        ssl_key_password: str | None = None,
        ssl_endpoint_identification_algorithm: str | None = None,
        options: dict[str, Any] | None = None,
        external_kafka: bool | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        # KAFKA
        self._bootstrap_servers = bootstrap_servers
        self._security_protocol = security_protocol
        self._ssl_truststore_location = ssl_truststore_location
        self._ssl_truststore_password = ssl_truststore_password
        self._ssl_keystore_location = ssl_keystore_location
        self._ssl_keystore_password = ssl_keystore_password
        self._ssl_key_password = ssl_key_password
        self._ssl_endpoint_identification_algorithm = (
            ssl_endpoint_identification_algorithm
        )
        self._options = (
            {option["name"]: option["value"] for option in options}
            if options is not None
            else {}
        )
        self._external_kafka = external_kafka
        self._pem_files_created = False

    @public
    @property
    def bootstrap_servers(self) -> list[str] | None:
        """Bootstrap servers string."""
        return self._bootstrap_servers

    @public
    @property
    def security_protocol(self) -> str | None:
        """Bootstrap servers string."""
        return self._security_protocol

    @public
    @property
    def ssl_truststore_location(self) -> str | None:
        """Bootstrap servers string."""
        return self._ssl_truststore_location

    @public
    @property
    def ssl_keystore_location(self) -> str | None:
        """Bootstrap servers string."""
        return self._ssl_keystore_location

    @public
    @property
    def ssl_endpoint_identification_algorithm(self) -> str | None:
        """Bootstrap servers string."""
        return self._ssl_endpoint_identification_algorithm

    @public
    @property
    def options(self) -> dict[str, Any]:
        """Bootstrap servers string."""
        return self._options

    @public
    def create_pem_files(self, kafka_options: dict[str, Any]) -> None:
        """Create PEM (Privacy Enhanced Mail) files for Kafka SSL authentication.

        This method writes the necessary PEM files for SSL authentication with Kafka,
        using the provided keystore and truststore locations and passwords. The generated
        file paths are stored as the following instance variables:

            - self.ca_chain_path: Path to the generated CA chain PEM file.
            - self.client_cert_path: Path to the generated client certificate PEM file.
            - self.client_key_path: Path to the generated client key PEM file.

        These files are used for configuring secure Kafka connections (e.g., with Spark or confluent_kafka).
        The method is idempotent and will only create the files once per connector instance.

        Parameters:
            kafka_options: A dictionary containing the Kafka configuration options, including keystore and truststore locations and passwords.
        """
        if not self._pem_files_created:
            (
                self.ca_chain_path,
                self.client_cert_path,
                self.client_key_path,
            ) = client._get_instance()._write_pem(
                kafka_options["ssl.keystore.location"],
                kafka_options["ssl.keystore.password"],
                kafka_options["ssl.truststore.location"],
                kafka_options["ssl.truststore.password"],
                f"kafka_sc_{client._get_instance()._project_id}_{self._id}",
            )
            self._pem_files_created = True

    @public
    def kafka_options(self, distribute: bool = True) -> dict[str, Any]:
        """Return prepared options to be passed to kafka, based on the additional arguments.

        See <https://kafka.apache.org/documentation/>.

        Parameters:
            distribute: Whether to distribute the SSL certificates to the cluster nodes.

        Returns:
            A dictionary containing the configuration options for kafka.
        """
        config = {}

        # set kafka storage connector options
        config.update(self.options)

        # set connection properties
        config.update(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "security.protocol": self.security_protocol,
            }
        )

        # set ssl
        config["ssl.endpoint.identification.algorithm"] = (
            self._ssl_endpoint_identification_algorithm
        )

        # Here we cannot use `not self._external_kafka` as for normal kafka connectors
        # this option is not set and so the `not self._external_kafka` would return true
        # overwriting the user specified certificates
        if self._external_kafka is False:
            ssl_truststore_location = client._get_instance()._get_jks_trust_store_path()
            ssl_truststore_password = client._get_instance()._cert_key
            ssl_keystore_location = client._get_instance()._get_jks_key_store_path()
            ssl_keystore_password = client._get_instance()._cert_key
            ssl_key_password = client._get_instance()._cert_key
        else:
            ssl_truststore_location = engine._get_instance()._add_file(
                self._ssl_truststore_location, distribute=distribute
            )
            ssl_truststore_password = self._ssl_truststore_password
            ssl_keystore_location = engine._get_instance()._add_file(
                self._ssl_keystore_location, distribute=distribute
            )
            ssl_keystore_password = self._ssl_keystore_password
            ssl_key_password = self._ssl_key_password

        if ssl_truststore_location is not None:
            config["ssl.truststore.location"] = ssl_truststore_location
        if ssl_truststore_password is not None:
            config["ssl.truststore.password"] = ssl_truststore_password
        if ssl_keystore_location is not None:
            config["ssl.keystore.location"] = ssl_keystore_location
        if ssl_keystore_password is not None:
            config["ssl.keystore.password"] = ssl_keystore_password
        if ssl_key_password is not None:
            config["ssl.key.password"] = ssl_key_password

        return config

    @public
    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "bootstrapServers": self._bootstrap_servers,
                "securityProtocol": self._security_protocol,
                "sslTruststoreLocation": self._ssl_truststore_location,
                "sslTruststorePassword": self._ssl_truststore_password,
                "sslKeystoreLocation": self._ssl_keystore_location,
                "sslKeystorePassword": self._ssl_keystore_password,
                "sslKeyPassword": self._ssl_key_password,
                "sslEndpointIdentificationAlgorithm": self._ssl_endpoint_identification_algorithm,
                "externalKafka": self._external_kafka,
                "options": (
                    [{"name": k, "value": v} for k, v in self._options.items()]
                    if self._options
                    else None
                ),
            }
        )
        return payload

    @public
    def confluent_options(self) -> dict[str, Any]:
        """Return prepared options to be passed to confluent_kafka, based on the provided apache spark configuration.

        Right now only producer values with Importance >= medium are implemented.

        See <https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html>.

        Returns:
            A dictionary containing the configuration options for confluent_kafka.
        """
        pem_files_assigned = False
        config = {}
        kafka_options = self.kafka_options()
        for key, value in kafka_options.items():
            if (
                key
                in [
                    "ssl.truststore.location",
                    "ssl.truststore.password",
                    "ssl.keystore.location",
                    "ssl.keystore.password",
                ]
                and not pem_files_assigned
            ):
                self.create_pem_files(kafka_options)
                config["ssl.ca.location"] = (
                    kafka_options.get("ssl.ca.location") or self.ca_chain_path
                )
                config["ssl.certificate.location"] = self.client_cert_path
                config["ssl.key.location"] = self.client_key_path
                pem_files_assigned = True
            elif key == "sasl.jaas.config":
                groups = re.search(
                    "(.+?) .*username=[\"'](.+?)[\"'] .*password=[\"'](.+?)[\"']",
                    value,
                )
                # Java clients take the mechanism from sasl.mechanism, which is passed on as it is below.
                # The login module only names its family, and SCRAM can be SCRAM-SHA-256 or SCRAM-SHA-512.
                if "sasl.mechanism" not in kafka_options:
                    mechanism = groups.group(1)
                    mechanism_value = None
                    if (
                        mechanism
                        == "org.apache.kafka.common.security.plain.PlainLoginModule"
                    ):
                        mechanism_value = "PLAIN"
                    elif (
                        mechanism
                        == "org.apache.kafka.common.security.scram.ScramLoginModule"
                    ):
                        mechanism_value = "SCRAM-SHA-256"
                    elif (
                        mechanism
                        == "org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginModule"
                    ):
                        mechanism_value = "OAUTHBEARER"
                    config["sasl.mechanisms"] = mechanism_value
                config["sasl.username"] = groups.group(2)
                config["sasl.password"] = groups.group(3)
            elif key == "ssl.endpoint.identification.algorithm":
                config[key] = "none" if value == "" else value
            elif key == "queued.max.requests":
                config["queue.buffering.max.messages"] = value
            elif key == "queued.max.request.bytes":
                config["queue.buffering.max.kbytes"] = value
            elif key in [
                "bootstrap.servers",
                "security.protocol",
                "compression.type",
                "sasl.mechanism",
                "request.timeout.ms",
                "group.id",
                "transactional.id",
                "transaction.timeout.ms",
                "enable.idempotence",
                "message.max.bytes",
                "linger.ms",
                "retries",
                "retry.backoff.ms",
                "acks",
                "socket.connection.setup.timeout.ms",
                "connections.max.idle.ms",
                "reconnect.backoff.ms",
                "reconnect.backoff.max.ms",
                "delivery.timeout.ms",
            ]:
                # same between config
                config[key] = value
            else:
                # ignored values (if not specified then configuration is ignored)
                continue

        return config

    def _read_pem(self, file_name):
        with open(file_name) as file:
            return file.read()

    @public
    def spark_options(self) -> dict[str, Any]:
        """Return prepared options to be passed to Spark, based on the additional arguments.

        This is done by just adding 'kafka.' prefix to kafka_options.

        See <https://spark.apache.org/docs/latest/structured-streaming-kafka-integration.html#kafka-specific-configurations>.
        """
        from packaging import version

        kafka_client_supports_pem = version.parse(
            engine._get_instance()._get_spark_version()
        ) >= version.parse("3.2.0")

        pem_files_assigned = False
        spark_config = {}
        # Only distribute the files if the Kafka client does not support being configured with PEM content
        kafka_options = self.kafka_options(distribute=not kafka_client_supports_pem)
        for key, value in kafka_options.items():
            if (
                key
                in [
                    "ssl.truststore.location",
                    "ssl.truststore.password",
                    "ssl.keystore.location",
                    "ssl.keystore.password",
                    "ssl.key.password",
                ]
                and kafka_client_supports_pem
            ):
                if not pem_files_assigned:
                    # We can only use this in the newer version of Spark which depend on Kafka > 2.7.0
                    # Kafka 2.7.0 adds support for providing the SSL credentials as PEM objects.
                    self.create_pem_files(kafka_options)
                    spark_config["kafka.ssl.truststore.certificates"] = self._read_pem(
                        self.ca_chain_path
                    )
                    spark_config["kafka.ssl.keystore.certificate.chain"] = (
                        self._read_pem(self.client_cert_path)
                    )
                    spark_config["kafka.ssl.keystore.key"] = self._read_pem(
                        self.client_key_path
                    )
                    spark_config["kafka.ssl.truststore.type"] = "PEM"
                    spark_config["kafka.ssl.keystore.type"] = "PEM"
                    pem_files_assigned = True
            else:
                spark_config[f"{KafkaConnector.SPARK_FORMAT}.{key}"] = value

        return spark_config

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> None:
        """\

        Failure:
            This operation is not supported.
            Use [`read_stream`][hsfs.storage_connector.KafkaConnector.read_stream] instead to read a Kafka stream into a streaming Spark Dataframe.

        Raises:
            NotImplementedError: Always, since this operation is not supported.
        """
        raise NotImplementedError(
            "Reading a Kafka Stream into a static Spark Dataframe is not supported."
        )

    @public
    def read_stream(
        self,
        topic: str,
        topic_pattern: bool = False,
        message_format: str = "avro",
        schema: str | None = None,
        options: dict[str, Any] | None = None,
        include_metadata: bool = False,
    ) -> TypeVar("pyspark.sql.DataFrame") | TypeVar(
        "pyspark.sql.streaming.StreamingQuery"
    ):
        """Reads a Kafka stream from a topic or multiple topics into a Dataframe.

        Warning: Engine Support
            **Spark only**

            Reading from data streams using Pandas/Python as engine is currently not supported.
            Python/Pandas has no notion of streaming.

        Parameters:
            topic: Name or pattern of the topic(s) to subscribe to.
            topic_pattern: Flag to indicate if `topic` string is a pattern.
            message_format: The format of the messages to use for decoding.
                Can be `"avro"` or `"json"`.
            schema: Optional schema, to use for decoding, can be an Avro schema string for
                `"avro"` message format, or for JSON encoding a Spark StructType schema,
                or a DDL formatted string.
            options: Additional options as key/value string pairs to be passed to Spark.
                Defaults to `{}`.
            include_metadata: Indicate whether to return additional metadata fields from
                messages in the stream. Otherwise, only the decoded value fields are
                returned.

        Raises:
            ValueError: Malformed arguments.

        Returns:
            A Spark streaming dataframe.
        """
        if message_format.lower() not in ["avro", "json", None]:
            raise ValueError("Can only read JSON and AVRO encoded records from Kafka.")
        if options is None:
            options = {}
        if topic_pattern is True:
            options["subscribePattern"] = topic
        else:
            options["subscribe"] = topic

        return engine._get_instance()._read_stream(
            self,
            message_format.lower(),
            schema,
            options,
            include_metadata,
        )


@public
class GcsConnector(StorageConnector):
    """This storage connector provides integration to Google Cloud Storage (GCS).

    Once you create a connector in FeatureStore, you can transact data from a GCS bucket into a spark dataframe
    by calling the `read` API.

    Authentication to GCP is handled by uploading the `JSON keyfile for service account` to the Hopsworks Project. For more information
    on service accounts and creating keyfile in GCP, read [Google Cloud documentation](https://cloud.google.com/docs/authentication/production#create_service_account
    'creating service account keyfile').

    The connector also supports the optional encryption method `Customer Supplied Encryption Key` by Google.
    The encryption details are stored as `Secrets` in the FeatureStore for keeping it secure.
    Read more about encryption on [Google Documentation](https://cloud.google.com/storage/docs/encryption#customer-supplied_encryption_keys).

    The storage connector uses the Google `gcs-connector-hadoop` behind the scenes. For more information, check out [Google Cloud Storage Connector for Spark and Hadoop](
    https://github.com/GoogleCloudDataproc/hadoop-connectors/tree/master/gcs#google-cloud-storage-connector-for-spark-and-hadoop 'google-cloud-storage-connector-for-spark-and-hadoop').
    """

    type = StorageConnector.GCS
    GS_FS_PREFIX = "gs://"  # Google Storage Filesystem prefix

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        key_path: str | None = None,
        bucket: str | None = None,
        algorithm: str | None = None,
        encryption_key: str | None = None,
        encryption_key_hash: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        self._bucket = bucket
        self._key_path = key_path
        self._algorithm = algorithm
        self._encryption_key = encryption_key
        self._encryption_key_hash = encryption_key_hash

    @public
    @property
    def key_path(self) -> str | None:
        """JSON keyfile for service account."""
        return self._key_path

    @public
    @property
    def algorithm(self) -> str | None:
        """Encryption Algorithm."""
        return self._algorithm

    @public
    @property
    def encryption_key(self) -> str | None:
        """Encryption Key."""
        return self._encryption_key

    @public
    @property
    def encryption_key_hash(self) -> str | None:
        """Encryption Key Hash."""
        return self._encryption_key_hash

    @public
    @property
    def path(self) -> str | None:
        """The path of the connector along with gs file system prefixed."""
        return self.GS_FS_PREFIX + self._bucket

    @public
    @property
    def bucket(self) -> str | None:
        """GCS Bucket."""
        return self._bucket

    def _get_path(self, sub_path: str) -> str | None:
        if sub_path:
            return os.path.join(self.path, sub_path)
        return self.path

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "keyPath": self._key_path,
                "bucket": self._bucket,
                "algorithm": self._algorithm,
                "encryptionKey": self._encryption_key,
                "encryptionKeyHash": self._encryption_key_hash,
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads GCS path into a dataframe using the storage connector.

        To read directly from the default bucket, you can omit the path argument:
        ```python
        conn.read(data_format='spark_formats')
        ```
        Or to read objects from default bucket provide the object path without gsUtil URI schema. For example,
        following will read from a path gs://bucket_on_connector/Path/object :
        ```python
        conn.read(data_format='spark_formats', paths='Path/object')
        ```
        Or to read with full gsUtil URI path,
        ```python
        conn.read(data_format='spark_formats',path='gs://BUCKET/DATA')
        ```

        Parameters:
            query: Not relevant for GCS connectors.
            data_format: Spark data format.
            options: Spark options.
            path: GCS path.
            dataframe_type: str, optional. The type of the returned dataframe.
                Possible values are `"default"`, `"spark"`,`"pandas"`, `"polars"`, `"numpy"` or `"python"`.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Raises:
            ValueError: Malformed arguments.

        Returns:
            A Spark dataframe.
        """
        if path is None:
            path = ""
        # validate engine supports connector type
        if not engine._get_instance()._is_connector_type_supported(self.type):
            raise NotImplementedError(
                "GCS connector not yet supported for engine: " + engine._get_type()
            )

        # validate path begins with gs://
        if not path.startswith(self.GS_FS_PREFIX):
            path = self._get_path(path)
            print(
                f"Prepending default bucket specified on connector, final path: {path}"
            )

        return engine._get_instance()._read(
            self, data_format, options or {}, path, dataframe_type
        )

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Prepare Spark to use this Storage Connector.

        ```python
        conn.prepare_spark()
        spark.read.format("json").load("gs://bucket/path")
        # or
        spark.read.format("json").load(conn.prepare_spark("gs://bucket/path"))
        ```

        Parameters:
            path: Path to prepare for reading from Google cloud storage.
        """
        return engine._get_instance()._setup_storage_connector(self, path)


@public
class BigQueryConnector(StorageConnector):
    """The BigQuery storage connector provides integration to Google Cloud BigQuery.

    You can use it to run bigquery on your GCP cluster and load results into spark dataframe by calling the `read` API.

    Authentication to GCP is handled by uploading the `JSON keyfile for service account` to the Hopsworks Project. For more information
    on service accounts and creating keyfile in GCP, read [Google Cloud documentation](https://cloud.google.com/docs/authentication/production#create_service_account
    'creating service account keyfile').

    The storage connector uses the Google `spark-bigquery-connector` behind the scenes.
    To read more about the spark connector, like the spark options or usage, check [Apache Spark SQL connector for Google BigQuery](https://github.com/GoogleCloudDataproc/spark-bigquery-connector#usage
    'github.com/GoogleCloudDataproc/spark-bigquery-connector').
    """

    type = StorageConnector.BIGQUERY
    BIGQUERY_FORMAT = "bigquery"
    BIGQ_CREDENTIALS = "credentials"
    BIGQ_PARENT_PROJECT = "parentProject"
    BIGQ_MATERIAL_DATASET = "materializationDataset"
    BIGQ_VIEWS_ENABLED = "viewsEnabled"
    BIGQ_PROJECT = "project"
    BIGQ_DATASET = "dataset"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        key_path: str | None = None,
        parent_project: str | None = None,
        dataset: str | None = None,
        query_table: str | None = None,
        query_project: str | None = None,
        materialization_dataset: str | None = None,
        arguments: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._key_path = key_path
        self._parent_project = parent_project
        self._dataset = dataset
        self._query_table = query_table
        self._query_project = query_project
        self._materialization_dataset = materialization_dataset
        self._arguments = (
            {opt["name"]: opt["value"] for opt in arguments} if arguments else {}
        )

    @public
    @property
    def key_path(self) -> str | None:
        """JSON keyfile for service account."""
        return self._key_path

    @public
    @property
    def parent_project(self) -> str | None:
        """BigQuery parent project (Google Cloud Project ID of the table to bill for the export)."""
        return self._parent_project

    @public
    @property
    def dataset(self) -> str | None:
        """BigQuery dataset (The dataset containing the table)."""
        return self._dataset

    @public
    @property
    def query_table(self) -> str | None:
        """BigQuery table name."""
        return self._query_table

    @public
    @property
    def query_project(self) -> str | None:
        """BigQuery project (The Google Cloud Project ID of the table)."""
        return self._query_project

    @public
    @property
    def materialization_dataset(self) -> str | None:
        """BigQuery materialization dataset (The dataset where the materialized view is going to be created, used in case of query)."""
        return self._materialization_dataset

    @public
    @property
    def arguments(self) -> dict[str, Any]:
        """Additional spark options."""
        return self._arguments

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "keyPath": self._key_path,
                "parentProject": self._parent_project,
                "dataset": self._dataset,
                "queryTable": self._query_table,
                "queryProject": self._query_project,
                "materializationDataset": self._materialization_dataset,
                "arguments": (
                    [{"name": k, "value": v} for k, v in self._arguments.items()]
                    if self._arguments
                    else None
                ),
            }
        )
        return payload

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return options to be passed to an external BigQuery connector library."""
        return {
            "key_path": self._key_path,
            "project_id": self._parent_project,
            "dataset_id": self._dataset,
        }

    def spark_options(self) -> dict[str, Any]:
        properties = self._arguments
        properties[self.BIGQ_PARENT_PROJECT] = self._parent_project

        local_key_path = engine._get_instance()._add_file(self._key_path)
        with open(local_key_path, "rb") as credentials_file:
            properties[self.BIGQ_CREDENTIALS] = str(
                base64.b64encode(credentials_file.read()), "utf-8"
            )

        if self._materialization_dataset:
            properties[self.BIGQ_MATERIAL_DATASET] = self._materialization_dataset
            properties[self.BIGQ_VIEWS_ENABLED] = "true"

        if self._query_project:
            properties[self.BIGQ_PROJECT] = self._query_project

        if self._dataset:
            properties[self.BIGQ_DATASET] = self._dataset

        return properties

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads results from BigQuery into a spark dataframe using the storage connector.

          Reading from bigquery is done via either specifying the BigQuery table or BigQuery query.
          For example, to read from a BigQuery table, set the BigQuery project, dataset and table on storage connector
          and read directly from the corresponding path.
            ```python
            conn.read()
            ```
          OR, to read results from a BigQuery query, set `Materialization Dataset` on storage connector,
           and pass your SQL to `query` argument.
            ```python
            conn.read(query='SQL')
            ```
          Optionally, passing `query` argument will take priority at runtime if the table options were also set
          on the storage connector. This allows user to run from both a query or table with same connector, assuming
          all fields were set.
          Also, user can set the `path` argument to a bigquery table path to read at runtime,
           if table options were not set initially while creating the connector.
            ```python
            conn.read(path='project.dataset.table')
            ```

        Parameters:
            query: BigQuery query.
            data_format: Spark data format.
            options: Spark options.
            path: BigQuery table path.
            dataframe_type: str, optional. The type of the returned dataframe.
                Possible values are `"default"`, `"spark"`,`"pandas"`, `"polars"`, `"numpy"` or `"python"`.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        Raises:
            ValueError: Malformed arguments.

        Returns:
            A Spark dataframe.
        """
        # validate engine supports connector type
        if not engine._get_instance()._is_connector_type_supported(self.type):
            raise NotImplementedError(
                "BigQuery connector not yet supported for engine: " + engine._get_type()
            )
        # merge user spark options on top of default spark options
        options = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        if query:
            if not {self.BIGQ_MATERIAL_DATASET, self.BIGQ_VIEWS_ENABLED}.issubset(
                options.keys()
            ):
                raise ValueError(
                    "BigQuery materialization views should be enabled for SQL query. "
                    "Set spark options viewsEnabled=True and "
                    + self.BIGQ_MATERIAL_DATASET
                    + "=<temporaryDatasetName> to options argument or instead use BigQuery Query type connector from UI."
                )
            path = query
        elif self._query_table:
            path = self._query_table
        elif path:
            pass
        else:
            raise ValueError(
                "Either query should be provided "
                "or Query Project,Dataset and Table should be set"
            )

        return engine._get_instance()._read(
            self, self.BIGQUERY_FORMAT, options, path, dataframe_type
        )


class SqlConnector(StorageConnector):
    type = StorageConnector.SQL
    JDBC_FORMAT = "jdbc"

    SHARED = "SHARED"
    PROVIDED = "PROVIDED"

    MYSQL = "MYSQL"
    POSTGRESQL = "POSTGRESQL"
    ORACLE = "ORACLE"
    CLICKHOUSE = "CLICKHOUSE"
    TERADATA = "TERADATA"
    SQLSERVER = "SQLSERVER"

    _DRIVERS = {
        MYSQL: "com.mysql.cj.jdbc.Driver",
        POSTGRESQL: "org.postgresql.Driver",
        ORACLE: "oracle.jdbc.driver.OracleDriver",
        CLICKHOUSE: "com.clickhouse.jdbc.ClickHouseDriver",
        TERADATA: "com.teradata.jdbc.TeraDriver",
        SQLSERVER: "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    }
    # Connection settings the connector's own fields supply, so a free-form argument must never be
    # able to replace them.
    _RESERVED_CONNECTOR_ARGUMENTS = frozenset(
        {
            "host",
            "port",
            "dbs_port",
            "database",
            "databasename",
            # SQL Server's JDBC driver reads the host and port under these names too.
            "server",
            "servername",
            "portnumber",
            "database_type",
            "user",
            "username",
            "password",
        }
    )
    _JDBC_SCHEMES = {
        MYSQL: "mysql",
        POSTGRESQL: "postgresql",
        ORACLE: "oracle:thin",
        # No protocol in the scheme: the 0.9.x driver defaults to HTTP (port 8123).
        CLICKHOUSE: "clickhouse",
        TERADATA: "teradata",
        SQLSERVER: "sqlserver",
    }

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        database_type: str | None = None,
        host: str | None = None,
        port: int | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
        arguments: list[dict[str, Any]] | dict[str, Any] | str | None = None,
        # Oracle-specific optional fields
        wallet_path: str | None = None,
        wallet_password: str | None = None,
        credentials_mode: str | None = None,
        user_credentials: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._data_source_credentials_api = (
            data_source_credentials_api.DataSourceCredentialsApi()
        )
        if database_type is not None:
            database_type = database_type.upper()
            if database_type not in self._DRIVERS:
                raise ValueError(
                    f"Unsupported database_type '{database_type}'. "
                    f"Supported values are: {sorted(self._DRIVERS)}."
                )
        self._database_type = database_type
        self._host = host
        self._port = port
        self._database = database
        self._user = user
        self._password = password
        self._arguments = (
            {opt["name"]: opt["value"] for opt in arguments}
            if isinstance(arguments, list)
            else arguments
            if isinstance(arguments, dict)
            else {}
        )
        # Oracle-specific fields
        self._wallet_path = wallet_path
        self._wallet_password = wallet_password
        self._credentials_mode = (credentials_mode or self.SHARED).upper()
        self._user_credentials = user_credentials
        # Set once this object saves or deletes credentials, which makes the values the runtime started with stale.
        self._runtime_env_stale = False

    @property
    def database_type(self) -> str | None:
        """The database type, e.g. MYSQL or POSTGRESQL."""
        return self._database_type

    @property
    def credentials_mode(self) -> str:
        """`SHARED` when every member reads with the credentials stored on the data source, `PROVIDED` when each member brings their own."""
        return self._credentials_mode

    @property
    def user_credentials(self) -> dict[str, Any] | None:
        """Status and account entry names of your own credentials for a data source with provided credentials, never their values."""
        return self._user_credentials

    @property
    def host(self) -> str | None:
        return self._host

    @property
    def port(self) -> int | None:
        return self._port

    @property
    def database(self) -> str | None:
        return self._database

    @property
    def user(self) -> str | None:
        return self._resolve("USER", self._user)

    @property
    def password(self) -> str | None:
        return self._resolve("PASSWORD", self._password)

    @property
    def arguments(self) -> dict[str, Any]:
        """Additional options."""
        return self._arguments

    @property
    def wallet_path(self) -> str | None:
        """Path to Oracle wallet zip file for mTLS connections (only relevant when database_type is ORACLE).

        Inside a Hopsworks runtime that mounts your wallet for a data source with provided credentials, this is the local `/hopsfs/...` path of the mounted file rather than its HopsFS path, so it cannot be passed to HopsFS APIs such as the dataset API.
        """
        return self._local_wallet_path() or self._hopsfs_wallet_path()

    @property
    def wallet_password(self) -> str | None:
        """Password for the Oracle wallet (only relevant when database_type is ORACLE)."""
        return self._resolve("WALLET_PASSWORD", self._wallet_password)

    def _env_name(self) -> str:
        return re.sub(r"[^A-Z0-9_]", "_", self._name.upper())

    def _env_var(self, suffix: str) -> str:
        return f"HOPS_DS_{self._env_name()}_{suffix}"

    def _runtime_env(self, suffix: str) -> str | None:
        """A provided credential injected into a Hopsworks runtime for this very data source.

        Only the runtime's own feature store is injected, so a data source of the same name read from another feature store has a different id and must not pick these values up.
        """
        if (
            self._credentials_mode != self.PROVIDED
            or self._id is None
            or self._runtime_env_stale
        ):
            return None
        if os.environ.get(self._env_var("CONNECTOR_ID")) != str(self._id):
            return None
        return os.environ.get(self._env_var(suffix)) or None

    # The entry of the caller's binding that names the account entry holding each provided credential.
    _ACCOUNT_ENTRIES = {
        "USER": ("username_env_var", data_source_credentials_api.ENV_VAR),
        "PASSWORD": ("password_secret_name", data_source_credentials_api.SECRET),
        "WALLET_PASSWORD": (
            "wallet_password_secret_name",
            data_source_credentials_api.SECRET,
        ),
    }

    def _resolve(self, suffix: str, dto_value: str | None) -> str | None:
        """A provided credential is read from the caller's own account at each use, so a rotation made anywhere is picked up.

        The backend never returns a provided credential with the data source.
        The runtime's env var, set when the runtime started, is used only when the account cannot be asked.
        """
        if self._credentials_mode != self.PROVIDED:
            return dto_value
        key, kind = self._ACCOUNT_ENTRIES[suffix]
        name = (self._user_credentials or {}).get(key)
        if name:
            try:
                return self._data_source_credentials_api._account_value(kind, name)
            except Exception as err:  # noqa: BLE001
                _logger.debug(
                    "Could not read %s of data source '%s' from your account: %s",
                    key,
                    self._name,
                    err,
                )
        return self._runtime_env(suffix)

    def _hopsfs_wallet_path(self) -> str | None:
        """The bound wallet's HopsFS path, which for provided credentials is in the caller's binding."""
        bound = (self._user_credentials or {}).get("wallet_path")
        if self._credentials_mode == self.PROVIDED and bound:
            return bound
        return self._wallet_path

    def _local_wallet_path(self) -> str | None:
        """The wallet mounted into a Hopsworks runtime, which is a local path rather than one in HopsFS.

        Not every runtime mounts HopsFS (Spark does not), so the path is only used when it can be read here.
        """
        path = self._runtime_env("WALLET_PATH")
        if not path or not os.access(path, os.R_OK):
            return None
        # A wallet bound after the runtime started has another file name, and the mount would serve the old one.
        bound = self._hopsfs_wallet_path()
        if bound and os.path.basename(path) != os.path.basename(bound):
            return None
        return path

    def _require_credentials(self) -> None:
        if self._credentials_mode != self.PROVIDED:
            return
        status = (self._user_credentials or {}).get("status")
        if status != "VALID" and not self._runtime_env("USER"):
            raise FeatureStoreException(
                data_source_credentials_api._not_provided_message(self._name, status)
            )

    def _check_new(self) -> None:
        if self._credentials_mode != self.PROVIDED or self._id is not None:
            return
        given = [
            name
            for name, value in (
                ("user", self._user),
                ("password", self._password),
                ("wallet_path", self._wallet_path),
                ("wallet_password", self._wallet_password),
            )
            if value
        ]
        if given:
            raise ValueError(
                f"Data source '{self._name}' has provided credentials, so it stores no "
                f"{', '.join(given)}: each member adds their own with "
                "`set_credentials()` once the data source exists. Create it without them."
            )

    def _default_secret_name(self, kind: str) -> str:
        return f"ds_{self._env_name().lower()}_{self._featurestore_id}_{kind}"

    def _credentials_body(
        self,
        user: str | None,
        password: str | None,
        wallet_path: str | None,
        wallet_password: str | None,
        user_env_var: str | None,
        password_secret: str | None,
        wallet_password_secret: str | None,
    ) -> dict[str, Any]:
        """The CredentialsDTO, where an entry not given keeps the one already bound, and a username falls back to the default env var."""
        bound = self._user_credentials or {}
        password_secret = password_secret or (
            None if password else bound.get("password_secret_name")
        )
        if not (password or password_secret):
            raise ValueError(
                "A password (`password` or `password_secret`) is required."
            )
        body = {
            "username": _credential_entry(
                "envVarName",
                user_env_var
                or (None if user else bound.get("username_env_var"))
                or f"DS_{self._env_name()}_{self._featurestore_id}_USER",
                user,
            ),
            "password": _credential_entry(
                "secretName",
                password_secret or self._default_secret_name("password"),
                password,
            ),
        }
        wallet_path = wallet_path or bound.get("wallet_path")
        if wallet_path:
            body["walletPath"] = wallet_path
            wallet_password_secret = wallet_password_secret or (
                None if wallet_password else bound.get("wallet_password_secret_name")
            )
        if wallet_password or wallet_password_secret:
            body["walletPassword"] = _credential_entry(
                "secretName",
                wallet_password_secret or self._default_secret_name("wallet_password"),
                wallet_password,
            )
        return body

    def _validate_credentials(
        self,
        user: str | None = None,
        password: str | None = None,
        wallet_path: str | None = None,
        wallet_password: str | None = None,
        user_env_var: str | None = None,
        password_secret: str | None = None,
        wallet_password_secret: str | None = None,
    ) -> dict[str, Any]:
        """The backend's verdict on the credentials, with its error code and message when they are rejected."""
        return self._data_source_credentials_api._validate(
            self,
            self._credentials_body(
                user,
                password,
                wallet_path,
                wallet_password,
                user_env_var,
                password_secret,
                wallet_password_secret,
            ),
        )

    @public
    def validate_credentials(
        self,
        user: str | None = None,
        password: str | None = None,
        wallet_path: str | None = None,
        wallet_password: str | None = None,
        user_env_var: str | None = None,
        password_secret: str | None = None,
        wallet_password_secret: str | None = None,
    ) -> bool:
        """Test your own credentials against this data source without storing them.

        Only a data source with `credentials_mode` `PROVIDED` takes member credentials.
        The backend opens a connection with exactly these values and runs `SELECT 1 FROM DUAL`.
        Nothing is written to your account, so a rejected set of credentials leaves your existing binding untouched.

        Example:
            ```python
            sc = fs.get_data_source("oracle_sales").storage_connector
            if sc.validate_credentials(user="SCOTT", password="..."):
                sc.set_credentials(user="SCOTT", password="...")
            ```

        Parameters:
            user: The database username, stored in your account as an env var when you save it.
            password: The database password, stored in your account as a secret when you save it.
            wallet_path:
                An Oracle wallet zip already uploaded to your home directory in this project, under `/Projects/<project>/Users/<username>/.datasources/<name>/`, where `<name>` is the lower-cased form of `<NAME>`.
                The wallet has to be in HopsFS for the test to read it.
                Defaults to the wallet already bound.
            wallet_password: The password of the wallet, when it has one.
            user_env_var:
                The name of an env var in your account to take the username from, or to store it under.
                Defaults to the env var already bound when no `user` is given, else to `DS_<NAME>_<feature store id>_USER`, where `<NAME>` is this data source's name upper-cased with every character outside `[A-Z0-9_]` replaced by `_`.
            password_secret:
                The name of a secret in your account to take the password from, or to store it under.
                Defaults to the secret already bound when no `password` is given, else to `ds_<name>_<feature store id>_password`.
            wallet_password_secret:
                The name of a secret in your account to take the wallet password from, or to store it under.
                Defaults to the secret already bound when no `wallet_password` is given, else to `ds_<name>_<feature store id>_wallet_password`.

        Returns:
            Whether the data source accepted the credentials.
            The reason for a rejection is logged as a warning.

        Raises:
            ValueError: If no password is given, by value or by account entry name, and none is bound yet.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request, for example because this data source has shared credentials.
        """
        result = self._validate_credentials(
            user,
            password,
            wallet_path,
            wallet_password,
            user_env_var,
            password_secret,
            wallet_password_secret,
        )
        if not result.get("valid"):
            _logger.warning(
                "Data source '%s' rejected the credentials: %s",
                self._name,
                result.get("message"),
            )
        return bool(result.get("valid"))

    @public
    def set_credentials(
        self,
        user: str | None = None,
        password: str | None = None,
        wallet_path: str | None = None,
        wallet_password: str | None = None,
        user_env_var: str | None = None,
        password_secret: str | None = None,
        wallet_password_secret: str | None = None,
    ) -> dict[str, Any]:
        """Store your own credentials for this data source and bind them to it.

        Only a data source with `credentials_mode` `PROVIDED` takes member credentials.
        The backend validates the credentials first and stores nothing when they are rejected.
        On success the password and wallet password become secrets in your account and the username an env var, both private to you, and every external feature group mounted from this data source is re-checked for your access.
        From then on your reads through this data source use these credentials, starting with this object.
        The backend never returns the values with the data source: the SDK reads the username, password and wallet password from your account entries each time it builds a connection, so a rotation is picked up at once.
        Runtimes you start afterwards also receive them as `HOPS_DS_<NAME>_USER`, `HOPS_DS_<NAME>_PASSWORD`, `HOPS_DS_<NAME>_WALLET_PATH` and `HOPS_DS_<NAME>_WALLET_PASSWORD`, next to `HOPS_DS_<NAME>_CONNECTOR_ID`, the id of the data source they belong to.
        The SDK uses those env vars only when it cannot read your account, and never on an object whose credentials were set or deleted after the runtime started.
        A name given for an entry that already exists in your account updates that entry.
        An entry you do not give keeps the one already bound: `set_credentials(password="...")` rotates only the password, and keeps your username, your wallet and its password.
        A username never bound and not given is read from the default env var `DS_<NAME>_<feature store id>_USER` in your account.

        Example:
            ```python
            sc = fs.get_data_source("oracle_sales").storage_connector
            sc.set_credentials(user="SCOTT", password="...")

            # reuse a secret you already keep in your account
            sc.set_credentials(user="SCOTT", password_secret="my_oracle_pwd")
            ```

        Parameters:
            user: The database username, stored in your account as an env var.
            password: The database password, stored in your account as a secret.
            wallet_path:
                An Oracle wallet zip already uploaded to your home directory in this project, under `/Projects/<project>/Users/<username>/.datasources/<name>/`, where `<name>` is the lower-cased form of `<NAME>`.
                A wallet anywhere else is refused.
                Defaults to the wallet already bound; to drop a bound wallet, call `delete_credentials()` first.
            wallet_password: The password of the wallet, when it has one.
            user_env_var:
                The name of an env var in your account to take the username from, or to store it under.
                Defaults to the env var already bound when no `user` is given, else to `DS_<NAME>_<feature store id>_USER`, where `<NAME>` is this data source's name upper-cased with every character outside `[A-Z0-9_]` replaced by `_`.
            password_secret:
                The name of a secret in your account to take the password from, or to store it under.
                Defaults to the secret already bound when no `password` is given, else to `ds_<name>_<feature store id>_password`.
            wallet_password_secret:
                The name of a secret in your account to take the wallet password from, or to store it under.
                Defaults to the secret already bound when no `wallet_password` is given, else to `ds_<name>_<feature store id>_wallet_password`.

        Returns:
            Your binding: its `status`, the names of the account entries it references, the wallet path and `validated_at`.

        Raises:
            ValueError: If no password is given, by value or by account entry name, and none is bound yet.
            hopsworks.client.exceptions.FeatureStoreException: If the data source rejected the credentials; the message carries the data source's own error.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request, for example because this data source has shared credentials.
        """
        body = self._credentials_body(
            user,
            password,
            wallet_path,
            wallet_password,
            user_env_var,
            password_secret,
            wallet_password_secret,
        )
        try:
            binding = self._data_source_credentials_api._set(self, body)
        except RestAPIError as err:
            if (
                err.error_code
                == RestAPIError.FeatureStoreErrorCode.DATA_SOURCE_CREDENTIALS_INVALID
            ):
                raise FeatureStoreException(
                    err.user_message
                    or f"Data source '{self._name}' rejected the credentials."
                ) from err
            raise
        self._user_credentials = humps.decamelize(binding)
        self._runtime_env_stale = True
        return self._user_credentials

    @public
    def get_credentials(self) -> dict[str, Any]:
        """Your binding for this data source, as names only.

        Only a data source with `credentials_mode` `PROVIDED` has member bindings.
        Values are never returned: the password and wallet password live in your account's secrets and the username in your account's env vars.

        Example:
            ```python
            sc = fs.get_data_source("oracle_sales").storage_connector
            binding = sc.get_credentials()
            if binding["status"] != "VALID":
                sc.set_credentials(user="SCOTT", password="...")
            ```

        Returns:
            The binding with its `status` (`VALID`, `MISSING` or `INCOMPLETE`), `username_env_var`, `password_secret_name`, `wallet_path`, `wallet_password_secret_name` and `validated_at`.
            `INCOMPLETE` means a referenced secret or env var was deleted from your account since you saved the binding.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request, for example because this data source has shared credentials.
        """
        self._user_credentials = humps.decamelize(
            self._data_source_credentials_api._get(self)
        )
        return self._user_credentials

    @public
    def delete_credentials(self) -> None:
        """Remove your binding for this data source, the wallet file it referenced and its default-named account entries.

        The env var `DS_<NAME>_<feature store id>_USER` and the secrets `ds_<name>_<feature store id>_password` and `ds_<name>_<feature store id>_wallet_password` are deleted from your account.
        An entry you named yourself with `user_env_var`, `password_secret` or `wallet_password_secret` is kept, since you may use it elsewhere.
        Your access state on every external feature group mounted from this data source becomes `NO_CREDENTIALS`.

        Example:
            ```python
            sc = fs.get_data_source("oracle_sales").storage_connector
            sc.delete_credentials()
            ```

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request, for example because this data source has shared credentials.
        """
        self._data_source_credentials_api._delete(self)
        self._runtime_env_stale = True
        self._user_credentials = {"status": "MISSING"}
        self._wallet_path = None

    def _inline_tns_url(self, wallet_dir: str) -> str:
        """Build a JDBC URL with the TNS descriptor inlined from tnsnames.ora.

        Avoids setting oracle.net.tns_admin to a driver-local path, which
        would fail on executor pods that don't share the driver filesystem.
        Prefers the alias matching the configured database (TNS aliases are
        case-insensitive); falls back to the _tp alias (general-purpose),
        then the first alias.
        """
        tnsnames_path = os.path.join(wallet_dir, "tnsnames.ora")
        aliases: dict[str, str] = {}
        current_alias: str | None = None
        current_desc: list[str] = []
        with open(tnsnames_path) as f:
            for line in f:
                if line and not line[0].isspace() and "=" in line:
                    if current_alias:
                        aliases[current_alias] = "".join(current_desc).strip()
                    current_alias, _, rest = line.partition("=")
                    current_alias = current_alias.strip().lower()
                    current_desc = [rest]
                elif current_alias:
                    current_desc.append(line)
        if current_alias:
            aliases[current_alias] = "".join(current_desc).strip()
        database = (self._database or "").lower()
        alias = (
            database
            if database in aliases
            else next(
                (a for a in aliases if a.endswith("_tp")),
                next(iter(aliases), None),
            )
        )
        if alias:
            return f"jdbc:{self._JDBC_SCHEMES[self.ORACLE]}:@{aliases[alias]}"
        return self.spark_options()["url"]

    def _prepare_wallet(self) -> str | None:
        """Download (if needed) and extract the wallet, returning a local directory.

        The wallet is downloaded to the driver only — JDBC reads are forced to
        a single partition so no executor ever needs the wallet files.
        Returns ``None`` when no wallet path is configured.
        """
        local_path = self._local_wallet_path()
        if not local_path:
            hopsfs_path = self._hopsfs_wallet_path()
            if not hopsfs_path:
                return None
            local_path = engine._get_instance()._add_file(hopsfs_path, distribute=False)
        if local_path.endswith(".zip") and os.path.isfile(local_path):
            return util._extract_zip(local_path)
        return local_path

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        # The backend refuses credential fields on a PROVIDED connector, whose credentials live in
        # each member's account.
        provided = self._credentials_mode == self.PROVIDED
        payload.update(
            {
                "databaseType": self._database_type,
                "host": self._host,
                "port": self._port,
                "database": self._database,
                "credentialsMode": self._credentials_mode,
                "user": None if provided else self._user,
                "password": None if provided else self._password,
                "walletPath": None if provided else self._wallet_path,
                "walletPassword": None if provided else self._wallet_password,
                "arguments": (
                    [{"name": k, "value": v} for k, v in self._arguments.items()]
                    if self._arguments
                    else None
                ),
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        self._require_credentials()
        # The connection settings below are built from the connector's own fields, so an argument
        # repeating one is dropped rather than forwarded. Spark hands anything it does not
        # recognise to the JDBC driver as a connection property, where a stray ``dbs_port`` or
        # ``database`` would contradict the URL that was just built from those same fields.
        opts = {
            **{
                name: value
                for name, value in (self._arguments or {}).items()
                if name.lower() not in self._RESERVED_CONNECTOR_ARGUMENTS
            },
            "user": self.user,
            "password": self.password,
            "driver": self._DRIVERS.get(
                self._database_type, self._DRIVERS[self.POSTGRESQL]
            ),
        }
        scheme = self._JDBC_SCHEMES.get(
            self._database_type, self._JDBC_SCHEMES[self.POSTGRESQL]
        )
        host_port = f"{self._host}:{self._port}" if self._host and self._port else None
        if self._database_type == self.ORACLE:
            # Oracle thin URL uses `:@` instead of `://`, and switches to tcps
            # when a wallet is configured for mTLS.
            if host_port:
                prefix = "tcps://" if self.wallet_path else ""
                opts["url"] = f"jdbc:{scheme}:@{prefix}{host_port}/{self._database}"
            elif self.wallet_path:
                # Wallet-only: the database field is a TNS alias resolved via
                # the wallet's tnsnames.ora — the URL carries only the alias.
                opts["url"] = f"jdbc:{scheme}:@{self._database}"
            else:
                raise DataSourceException(
                    "Oracle connector requires either host+port or a wallet."
                )
        elif self._database_type == self.TERADATA:
            # Teradata takes no port after the host and no database path: both are comma-separated
            # parameters after a single slash, e.g.
            # jdbc:teradata://host/DATABASE=db,DBS_PORT=1025
            if not self._host:
                raise DataSourceException("Teradata connector requires a host.")
            params = []
            if self._database:
                params.append(f"DATABASE={self._database}")
            if self._port:
                params.append(f"DBS_PORT={self._port}")
            opts["url"] = f"jdbc:{scheme}://{self._host}/" + ",".join(params)
        elif self._database_type == self.SQLSERVER:
            # The database is a ;-separated property, not a path, braced so a ; or = in it cannot
            # start another property; }} is a literal } inside braces.
            database = (self._database or "").replace("}", "}}")
            opts["url"] = f"jdbc:{scheme}://{host_port};databaseName={{{database}}}"
        else:
            opts["url"] = f"jdbc:{scheme}://{host_port}/{self._database}"
        return opts

    def connector_options(self) -> dict[str, Any]:
        """Return options to be passed to an external SQL connector library."""
        self._require_credentials()
        props = {
            "host": self.host,
            "port": self.port,
            "database": self.database,
            "database_type": self.database_type,
        }
        # Each read of a provided credential asks the caller's account, so read it once.
        user, password = self.user, self.password
        if user:
            props["user"] = user
        if password:
            props["password"] = password
        if self._database_type == self.ORACLE:
            # Oracle Python drivers (e.g. oracledb) expect ``service_name``.
            props["service_name"] = self.database
            wallet_path, wallet_password = self.wallet_path, self.wallet_password
            if wallet_path:
                props["wallet_path"] = wallet_path
            if wallet_password:
                props["wallet_password"] = wallet_password
        if self._database_type == self.CLICKHOUSE:
            # clickhouse-connect's name for the JDBC ``ssl=true`` argument.
            props["secure"] = str(self._arguments.get("ssl", "false")).lower() == "true"
        if self._database_type == self.TERADATA:
            # How the logon happens lives in the arguments (``logmech``, ``sslmode`` and the
            # certificate settings), and Teradata's Python driver takes them under the same names as
            # the JDBC one. Spark already receives them through ``spark_options``; without this the
            # Python engine is the only path still attempting a default TD2 logon, so an LDAP-only
            # source fails here while Spark reads it.
            props.update(
                {
                    name: value
                    for name, value in self._arguments.items()
                    # The fields above own these; an argument repeating one would change which
                    # database is read, or whose identity it is read as.
                    if name.lower() not in self._RESERVED_CONNECTOR_ARGUMENTS
                }
            )
        return props

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Reads a query into a dataframe using the storage connector.

        Parameters:
            query: A SQL query to be read.
            data_format: Not relevant for SQL based connectors.
            options: Any additional key/value options to be passed to the SQL connector.
            path: Not relevant for SQL based connectors.
            dataframe_type: str, optional. The type of the returned dataframe.
                Possible values are `"default"`, `"spark"`,`"pandas"`, `"polars"`, `"numpy"` or `"python"`.
                Defaults to "default", which maps to Spark dataframe for the Spark Engine and Pandas dataframe for the Python engine.

        !!! note "Oracle"
            The native Python engine reads Oracle only via the Hopsworks Query
            Service (Arrow Flight). There is no SQLAlchemy / oracledb fallback
            in `core/util_sql.py` — use the Spark engine or route through
            Arrow Flight.

        Returns:
            `DataFrame`.
        """
        options = (
            {**self.spark_options(), **options}
            if options is not None
            else self.spark_options()
        )
        if query:
            options["query"] = query

        if self._database_type == self.ORACLE:
            wallet_dir = self._prepare_wallet()
            if wallet_dir:
                wallet_password = self.wallet_password
                jks = os.path.join(wallet_dir, "keystore.jks")
                trust_jks = os.path.join(wallet_dir, "truststore.jks")
                if os.path.isfile(jks) and os.path.isfile(trust_jks):
                    # OCI wallet with JKS files — inline the TNS descriptor into
                    # the URL (avoids tns_admin path on executors) and set JKS
                    # paths for SSL.  The read is forced to the driver because
                    # the JKS files only exist there.
                    if not self._host:
                        options["url"] = self._inline_tns_url(wallet_dir)
                    options["javax.net.ssl.keyStore"] = jks
                    options["javax.net.ssl.trustStore"] = trust_jks
                    if wallet_password:
                        options["javax.net.ssl.keyStorePassword"] = wallet_password
                        options["javax.net.ssl.trustStorePassword"] = wallet_password
                    return engine._get_instance()._read_jdbc_on_driver(
                        options, dataframe_type
                    )
                # No JKS — fall back to Oracle wallet (requires oraclepki.jar
                # + osdt_core.jar + osdt_cert.jar on classpath).
                options["oracle.net.tns_admin"] = wallet_dir
                options["oracle.net.wallet_location"] = (
                    f"(SOURCE=(METHOD=FILE)(METHOD_DATA=(DIRECTORY={wallet_dir})))"
                )
                if wallet_password:
                    options["oracle.net.wallet_password"] = wallet_password
                return engine._get_instance()._read_jdbc_on_driver(
                    options, dataframe_type
                )
        return engine._get_instance()._read(
            self, self.JDBC_FORMAT, options, None, dataframe_type
        )


def _credential_entry(name_key: str, name: str, value: str | None) -> dict[str, str]:
    """One CredentialsDTO entry: with a value it creates or updates the account entry, without one it references it."""
    entry = {name_key: name}
    if value:
        entry["value"] = value
    return entry


class OpenSearchConnector(StorageConnector):
    type = StorageConnector.OPENSEARCH

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        host: str | None = None,
        port: int | None = None,
        scheme: str | None = None,
        verify: bool | None = None,
        username: str | None = None,
        password: str | None = None,
        trust_store_path: str | None = None,
        trust_store_password: str | None = None,
        arguments: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._host = host
        self._port = port
        self._scheme = scheme
        self._verify = verify
        self._username = username
        self._password = password
        self._trust_store_path = trust_store_path
        self._trust_store_password = trust_store_password
        self._arguments = (
            {arg["name"]: arg.get("value", None) for arg in arguments}
            if isinstance(arguments, list)
            else (arguments if arguments else {})
        )

    @property
    def host(self) -> str | None:
        """OpenSearch host address."""
        return self._host

    @property
    def port(self) -> int | None:
        """OpenSearch port number."""
        return self._port

    @property
    def scheme(self) -> str | None:
        """Connection scheme (http or https)."""
        return self._scheme

    @property
    def verify(self) -> bool | None:
        """Whether to verify SSL certificates."""
        return self._verify

    @property
    def username(self) -> str | None:
        """OpenSearch username for authentication."""
        return self._username

    @property
    def password(self) -> str | None:
        """OpenSearch password for authentication."""
        return self._password

    @property
    def arguments(self) -> dict[str, Any]:
        """Additional OpenSearch connection options."""
        return self._arguments

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "host": self._host,
                "port": self._port,
                "scheme": self._scheme,
                "verify": self._verify,
                "username": self._username,
                "password": self._password,
                "trustStorePath": self._trust_store_path,
                "trustStorePassword": self._trust_store_password,
                "arguments": (
                    [{"name": k, "value": v} for k, v in self._arguments.items()]
                    if self._arguments
                    else None
                ),
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return self.connector_options()

    def connector_options(self) -> dict[str, Any]:
        """Return options to be passed to an external OpenSearch connector library."""
        props = {
            "http_compress": False,
        }
        if self._host:
            props[OPENSEARCH_CONFIG.HOSTS] = [
                {"host": self._host, "port": self._port or 9200}
            ]
        if self._scheme:
            props[OPENSEARCH_CONFIG.USE_SSL] = self._scheme == "https"
        if self._verify is not None:
            props[OPENSEARCH_CONFIG.VERIFY_CERTS] = self._verify
        # do not set http_auth, the client use jwt for authentication
        ca_certs = self._create_ca_certs()
        if ca_certs:
            props[OPENSEARCH_CONFIG.CA_CERTS] = ca_certs
        # Merge additional arguments
        for key, value in self._arguments.items():
            if key.startswith("opensearchpy."):
                props[key.replace("opensearchpy.", "")] = value
        return props

    def _create_ca_certs(self) -> str | None:
        """Convert truststore JKS to PEM chain and return the PEM path.

        Uses the underlying Hopsworks client helper to convert the JKS truststore
        into a PEM CA chain file that can be consumed by Python libraries such as
        `opensearch-py`. If the `trust_store_path` is
        not configured on the connector, this method returns `None`.
        """
        # Return cached path if already created
        ca_attr = "_ca_certs_path"
        if hasattr(self, ca_attr):
            return getattr(self, ca_attr)

        # Only require a path; the password may legitimately be an empty string.
        if not self._trust_store_path:
            return None

        # Download the truststore from HDFS / remote storage to a local path first
        local_trust_store_path = engine._get_instance()._add_file(
            self._trust_store_path
        )

        # Reuse the same truststore for both keystore and truststore inputs since
        # we only need a CA chain for server verification.
        ca_chain_path, _, _ = client._get_instance()._write_pem(
            local_trust_store_path,
            self._trust_store_password,
            local_trust_store_path,
            self._trust_store_password,
            f"opensearch_sc_{client._get_instance()._project_id}_{self._id}",
        )

        setattr(self, ca_attr, ca_chain_path)
        return ca_chain_path

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """\

        Failure:
            This operation is not supported.
            Use [`feature_group.read`][hsfs.feature_group.FeatureGroup.read] instead.

        Raises:
            NotImplementedError: Always, since this operation is not supported.
        """
        raise NotImplementedError(
            "Cannot read from OpenSearch connector. Please use feature_group.read() instead."
        )


@public
class ElasticsearchConnector(StorageConnector):
    """Elasticsearch storage connector.

    Use this connector to browse the indices, aliases and data streams of an Elasticsearch cluster and to register an external feature group on one of them.
    With the Python engine, external feature groups are read through the Hopsworks Query Service; with the Spark engine, through the `elasticsearch-spark` connector, whose jar must be on the Spark classpath.
    The password or API key is kept in the Hopsworks secret store.

    Example:
        ```python
        fs = ...
        sc = fs.get_storage_connector("my_elasticsearch")
        events = sc.get_tables()
        fg = fs.create_external_feature_group(
            name="events",
            version=1,
            primary_key=["event_id"],
            data_source=events[0],
        )
        fg.save()
        ```
    """

    type = StorageConnector.ELASTICSEARCH
    ELASTICSEARCH_FORMAT = "org.elasticsearch.spark.sql"
    AUTH_NONE = "NONE"
    AUTH_BASIC = "BASIC"
    AUTH_API_KEY = "API_KEY"
    _FEATURE_NAME_MAX_LENGTH = 63

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        host: str | None = None,
        port: int | None = None,
        scheme: str | None = None,
        verify: bool | None = None,
        auth_type: str | None = None,
        username: str | None = None,
        password: str | None = None,
        api_key: str | None = None,
        default_index: str | None = None,
        trust_store_path: str | None = None,
        trust_store_password: str | None = None,
        arguments: list[dict[str, Any]] | dict[str, Any] | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._host = host
        self._port = port
        self._scheme = scheme
        self._verify = verify
        self._auth_type = auth_type
        self._username = username
        self._password = password
        self._api_key = api_key
        self._default_index = default_index
        self._trust_store_path = trust_store_path
        self._trust_store_password = trust_store_password
        self._elasticsearch_api = elasticsearch_api.ElasticsearchApi()
        self._arguments = (
            {opt["name"]: opt["value"] for opt in arguments}
            if isinstance(arguments, list)
            else dict(arguments)
            if isinstance(arguments, dict)
            else {}
        )

    @public
    @property
    def host(self) -> str | None:
        """Hostname or IP address of an Elasticsearch node or load balancer."""
        return self._host

    @public
    @property
    def port(self) -> int | None:
        """HTTP port of the cluster; 9200 when unset."""
        return self._port

    @public
    @property
    def scheme(self) -> str | None:
        """`https` (the default) or `http`."""
        return self._scheme

    @public
    @property
    def verify(self) -> bool | None:
        """Whether the server certificate and hostname are verified; true when unset.

        Spark reads honour `False` only for a single self-signed certificate; use a truststore for a private CA.
        """
        return self._verify

    @public
    @property
    def auth_type(self) -> str | None:
        """`NONE`, `BASIC` (username and password) or `API_KEY`."""
        return self._auth_type

    @public
    @property
    def username(self) -> str | None:
        """Username for `BASIC` authentication."""
        return self._username

    @public
    @property
    def password(self) -> str | None:
        """Password for `BASIC` authentication, resolved from the secret store."""
        return self._password

    @public
    @property
    def api_key(self) -> str | None:
        """Encoded API key for `API_KEY` authentication, resolved from the secret store."""
        return self._api_key

    @public
    @property
    def default_index(self) -> str | None:
        """Index, alias, data stream or pattern read when the data source names none."""
        return self._default_index

    @public
    @property
    def trust_store_path(self) -> str | None:
        """HopsFS path of a JKS truststore holding the CA of a cluster with a private certificate."""
        return self._trust_store_path

    @public
    @property
    def arguments(self) -> dict[str, Any]:
        """Extra options, e.g. `page_size` and `request_timeout` for the Query Service, or `es.*` Spark settings."""
        return self._arguments

    def _ensure_full(self) -> None:
        """Refetch the connector when it is the basic-info copy a data source or feature group carries.

        The index chosen through ``DataSource.table`` survives the refetch, which reinitialises every field.
        """
        if self._host:
            return
        index = self._default_index
        self._refetch()
        if index:
            self._default_index = index

    def _base_url(self) -> str:
        host = self._host or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        return f"{(self._scheme or 'https').lower()}://{host}:{self._port or 9200}"

    def _resolved_auth_type(self) -> str:
        if self._auth_type:
            return self._auth_type.upper()
        if self._username:
            return self.AUTH_BASIC
        return self.AUTH_API_KEY if self._api_key else self.AUTH_NONE

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "host": self._host,
                "port": self._port,
                "scheme": self._scheme,
                "verify": self._verify,
                "authType": self._auth_type,
                "username": self._username,
                "password": self._password,
                "apiKey": self._api_key,
                "defaultIndex": self._default_index,
                "trustStorePath": self._trust_store_path,
                "trustStorePassword": self._trust_store_password,
                "arguments": [
                    {"name": k, "value": v} for k, v in self._arguments.items()
                ]
                or None,
            }
        )
        return payload

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return keyword arguments for the official `elasticsearch` Python client.

        ```python
        from elasticsearch import Elasticsearch

        sc = fs.get_storage_connector("my_elasticsearch")
        es = Elasticsearch(**sc.connector_options())
        ```

        The client library is not a Hopsworks dependency; install the major version that matches the cluster.
        """
        self._ensure_full()
        opts: dict[str, Any] = {"hosts": [self._base_url()]}
        auth_type = self._resolved_auth_type()
        if auth_type == self.AUTH_BASIC:
            opts["basic_auth"] = (self._username, self._password)
        elif auth_type == self.AUTH_API_KEY:
            opts["api_key"] = self._api_key
        if (self._scheme or "https").lower() == "https":
            if self._verify is False:
                opts["verify_certs"] = False
                opts["ssl_show_warn"] = False
            else:
                ca_certs = self._create_ca_certs()
                if ca_certs:
                    opts["ca_certs"] = ca_certs
        return opts

    def spark_options(self) -> dict[str, Any]:
        """Return options for `spark.read.format("org.elasticsearch.spark.sql")`.

        With `verify=False` the Spark connector accepts a single self-signed certificate only; a cluster whose certificate chains to a private CA needs `trust_store_path` instead.
        """
        self._ensure_full()
        # Arguments first, so the address, TLS and secret-backed auth settings below always win.
        opts: dict[str, Any] = {
            k: v for k, v in self._arguments.items() if k.startswith("es.")
        }
        opts |= {
            "es.nodes": self._host,
            "es.port": str(self._port or 9200),
            # Talk to the given address only: cluster-internal node addresses are rarely reachable from Spark.
            "es.nodes.wan.only": "true",
            "es.net.ssl": str((self._scheme or "https").lower() == "https").lower(),
        }
        auth_type = self._resolved_auth_type()
        if auth_type == self.AUTH_BASIC:
            opts["es.net.http.auth.user"] = self._username
            opts["es.net.http.auth.pass"] = self._password
        elif auth_type == self.AUTH_API_KEY:
            opts["es.net.http.header.Authorization"] = f"ApiKey {self._api_key}"
        if self._verify is False:
            opts["es.net.ssl.cert.allow.self.signed"] = "true"
        elif self._trust_store_path:
            opts["es.net.ssl.truststore.location"] = (
                engine._get_instance()._add_file_as_url(self._trust_store_path)
            )
            if self._trust_store_password:
                opts["es.net.ssl.truststore.pass"] = self._trust_store_password
        return opts

    def _create_ca_certs(self) -> str | None:
        if getattr(self, "_ca_certs_path", None):
            return self._ca_certs_path
        if not self._trust_store_path:
            return None
        local_trust_store_path = engine._get_instance()._add_file(
            self._trust_store_path
        )
        self._ca_certs_path, _, _ = client._get_instance()._write_pem(
            local_trust_store_path,
            self._trust_store_password,
            local_trust_store_path,
            self._trust_store_password,
            f"elasticsearch_sc_{client._get_instance()._project_id}_{self._id}",
        )
        return self._ca_certs_path

    @classmethod
    def _to_feature_name(cls, path: str) -> str:
        # Must match flyingduck's elasticsearch_reader.to_feature_name, so Spark and the Query Service agree on names.
        name = re.sub(r"[^a-z0-9_]", "_", path.lower()).strip("_")
        name = re.sub(r"__+", "_", name)
        if not name or not name[0].isalpha():
            name = "f_" + name
        return name[: cls._FEATURE_NAME_MAX_LENGTH]

    def _get_mapping(self, index: str, spark_options: dict[str, Any]) -> dict[str, Any]:
        """Fetch the `_mapping` of every index behind `index`, connecting as the Spark reader does.

        The address, path prefix, headers and credentials come from `spark_options`, so overrides passed to the read apply here too.
        """
        node = str(spark_options.get("es.nodes") or self._host).split(",")[0].strip()
        ssl = str(spark_options.get("es.net.ssl", "true")).lower() == "true"
        scheme, _, address = node.rpartition("://")
        scheme = scheme or ("https" if ssl else "http")
        address = address.rstrip("/")
        # A node without its own port takes es.port, scheme-qualified or not, as elasticsearch-hadoop does.
        if re.search(r"(^[^:]*|\])(:\d+)$", address) is None:
            port = spark_options.get("es.port") or 9200
            bracketed = ":" in address and not address.startswith("[")
            address = f"[{address}]:{port}" if bracketed else f"{address}:{port}"
        node = f"{scheme}://{address}"
        prefix = str(spark_options.get("es.nodes.path.prefix") or "").strip("/")
        base_url = node.rstrip("/") + (f"/{prefix}" if prefix else "")
        user = spark_options.get("es.net.http.auth.user")
        headers = {
            key[len("es.net.http.header.") :]: str(value)
            for key, value in spark_options.items()
            if key.startswith("es.net.http.header.")
        }
        verify: bool | str = True
        if (
            ssl
            and str(
                spark_options.get("es.net.ssl.cert.allow.self.signed", "false")
            ).lower()
            == "true"
        ):
            verify = False
        elif ssl:
            verify = self._create_ca_certs() or True
        return self._elasticsearch_api._get_mapping(
            base_url,
            index,
            (user, spark_options.get("es.net.http.auth.pass")) if user else None,
            headers,
            verify,
            engine._get_instance()._run_where_spark_runs,
        )

    @staticmethod
    def _object_paths(mapping_response: dict[str, Any]) -> set[str]:
        """Return the dotted paths mapped as objects with properties in any index, which the Query Service flattens.

        Every other field, `nested` and `geo_point` included, is one feature even when Spark reads it as a struct.
        """
        paths: set[str] = set()

        def visit(properties, prefix):
            for field, spec in properties.items():
                if "properties" in spec and spec.get("type", "object") == "object":
                    paths.add(prefix + field)
                    visit(spec["properties"], prefix + field + ".")

        for index_mapping in mapping_response.values():
            visit((index_mapping.get("mappings") or {}).get("properties") or {}, "")
        return paths

    @classmethod
    def _flatten_columns(cls, dataframe: Any, object_paths: set[str]) -> Any:
        """Flatten object fields into one column per leaf, named and shaped as the Query Service returns them.

        An object field holding an array of objects gives one array column per leaf, and arrays met along the way are concatenated into one list.
        Any other struct or array of structs, such as a `nested` or `geo_point` field, becomes a JSON string.
        """
        from pyspark.sql import functions as F
        from pyspark.sql.types import ArrayType, StructType

        columns = []
        sources: dict[str, str] = {}

        def visit(fields, parents, parent, in_array):
            # parent is a struct column, or an array of structs once an array has been crossed.
            for field in fields:
                parts = [*parents, field.name]
                path = ".".join(parts)
                column = (
                    F.col("`" + field.name.replace("`", "``") + "`")
                    if parent is None
                    else parent.getField(field.name)
                )
                data_type = field.dataType
                is_array = isinstance(data_type, ArrayType)
                element = data_type.elementType if is_array else data_type
                # Spark nests one array level per array crossed; the Query Service returns one flat list.
                # flatten() is null when any inner array is, so an element missing the field is dropped first.
                if in_array and is_array:
                    column = F.flatten(
                        F.filter(column, lambda inner: inner.isNotNull())
                    )
                if path in object_paths and isinstance(element, StructType):
                    visit(element.fields, parts, column, in_array or is_array)
                    continue
                name = cls._to_feature_name(path)
                if name in sources:
                    raise ValueError(
                        f"Elasticsearch fields '{sources[name]}' and '{path}' both map to "
                        f"feature name '{name}'; rename one of the fields in Elasticsearch"
                    )
                sources[name] = path
                if in_array:
                    # The Query Service skips elements without the leaf and gives null when none has it. An
                    # array-valued leaf already lost its missing elements before flatten(), and keeps explicit nulls.
                    if not is_array:
                        column = F.filter(column, lambda value: value.isNotNull())
                    column = F.when(F.size(column) > 0, column)
                if isinstance(element, StructType):
                    column = F.to_json(column)
                columns.append(column.alias(name))

        visit(dataframe.schema.fields, [], None, False)
        return dataframe.select(*columns)

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Read an index into a dataframe with the Spark engine.

        With the Python engine, create an external feature group on the index and read it with [`FeatureGroup.read`][hsfs.feature_group.FeatureGroup.read].

        Parameters:
            query: Index, alias, data stream or pattern to read, or a JSON query DSL document (a bare query clause or a body with a `query` key) applied to the default index.
            data_format: Not used for Elasticsearch.
            options: Extra `es.*` options for the Spark reader; fields holding arrays must be listed in `es.read.field.as.array.include`.
                The truststore comes from the connector's `trust_store_path` only.
            path: Not used for Elasticsearch.
            dataframe_type: Type of the returned dataframe.

        Returns:
            `DataFrame` with object fields flattened into `parent_child` columns.

        Raises:
            NotImplementedError: With the Python engine.
            ValueError: If neither the query nor the connector names an index, or the options or connector arguments set a truststore.
        """
        if engine._get_type() != "spark":
            raise NotImplementedError(
                "Reading an Elasticsearch connector directly needs the Spark engine. "
                "With the Python engine, create an external feature group on the index and use feature_group.read()."
            )
        import json

        self._ensure_full()
        # The mapping request trusts the connector's truststore, so Spark must not be handed another.
        truststore_overrides = [
            key
            for key in ("es.net.ssl.truststore.location", "es.net.ssl.truststore.pass")
            if key in (options or {}) or key in self._arguments
        ]
        if truststore_overrides:
            raise ValueError(
                f"Elasticsearch read does not take {', '.join(truststore_overrides)}: "
                "set trust_store_path and trust_store_password on the connector instead."
            )
        merged = {**self.spark_options(), **(options or {})}
        index = self._default_index
        text = (query or "").strip()
        if text.startswith("{"):
            body = json.loads(text)
            merged["es.query"] = json.dumps(
                body if "query" in body else {"query": body}
            )
        elif text:
            index = text
        if not index:
            raise ValueError(
                "Elasticsearch read needs an index: pass it as the query or set a default index on the connector."
            )
        merged["es.resource"] = index
        dataframe = engine._get_instance()._read(
            self, self.ELASTICSEARCH_FORMAT, merged, None, "spark"
        )
        dataframe = self._flatten_columns(
            dataframe, self._object_paths(self._get_mapping(index, merged))
        )
        return engine._get_instance()._return_dataframe_type(dataframe, dataframe_type)


@public
class HopsworksConnector(StorageConnector):
    """Storage connector to a project on another Hopsworks cluster.

    Use this connector to browse the feature stores and feature groups that the remote project can read, to register an external feature group on one of its feature groups, and to ingest one into a local feature group with a DLTHub ingestion job.
    External feature groups are read through the Hopsworks Query Service of the remote cluster.
    The API key is kept in the Hopsworks secret store and needs the `PROJECT` and `FEATURESTORE` scopes on the remote cluster.

    Example:
        ```python
        fs = ...
        sc = fs.get_storage_connector("my_remote_cluster")
        tables = sc.get_tables("sales_featurestore")
        fg = fs.create_external_feature_group(
            name="transactions",
            version=1,
            primary_key=["id"],
            data_source=tables[0],
        )
        fg.save()
        ```
    """

    type = StorageConnector.HOPSWORKS

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        host: str | None = None,
        port: int | None = None,
        project: str | None = None,
        api_key: str | None = None,
        verify: bool | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._host = host
        self._port = port
        self._project = project
        self._api_key = api_key
        self._verify = verify

    @public
    @property
    def host(self) -> str | None:
        """Host name or IP address of the remote Hopsworks cluster."""
        return self._host

    @public
    @property
    def port(self) -> int | None:
        """HTTPS port of the remote cluster; 443 when unset."""
        return self._port

    @public
    @property
    def project(self) -> str | None:
        """Name of the project on the remote cluster that the API key belongs to."""
        return self._project

    @public
    @property
    def api_key(self) -> str | None:
        """API key of a user of the remote project, set to create the connector or to replace its key.

        Hopsworks keeps the key in its secret store and does not return it, so a connector fetched from Hopsworks has none.
        Saving such a connector keeps the stored key, unless the host, port or project changes or certificate verification is turned off, which needs a new key.
        """
        return self._api_key

    @public
    @property
    def verify(self) -> bool | None:
        """Whether the TLS certificate and host name of the remote cluster are verified; true when unset."""
        return self._verify

    def _ensure_full(self) -> None:
        """Refetch the connector when it is the basic-info copy a data source or feature group carries."""
        if not self._host:
            self._refetch()

    def _default_feature_store(self) -> str:
        """Name of the remote project's own feature store, browsed when no database is given."""
        self._ensure_full()
        if not self._project:
            raise ValueError(
                "Database name is required for Hopsworks connectors without a project. "
                "Pass the remote feature store name as the `database` argument to get_tables()."
            )
        return f"{self._project.lower()}_featurestore"

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "host": self._host,
                "port": self._port,
                "project": self._project,
                "apiKey": self._api_key,
                "verify": self._verify,
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Not supported: read a remote feature group through an external feature group instead.

        Create an external feature group on a table from [`get_tables`][hsfs.storage_connector.StorageConnector.get_tables] and read it with [`FeatureGroup.read`][hsfs.feature_group.FeatureGroup.read], which goes through the Hopsworks Query Service.

        Parameters:
            query: Not used.
            data_format: Not used.
            options: Not used.
            path: Not used.
            dataframe_type: Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "Cannot read from a Hopsworks connector directly. Create an external feature group "
            "on one of its tables and use feature_group.read() instead."
        )


@public
class SharePointConnector(StorageConnector):
    """SharePoint Online data source.

    Holds the Microsoft Entra ID application credentials, the cloud and the site.
    It is not read through Spark and backs no feature group; instead it copies folders of the site's document libraries into datasets of the project, once or on a schedule, through [`SharePointSync`][hsfs.core.sharepoint_sync.SharePointSync] objects.
    The client secret is kept in the Hopsworks secret store and never returned by the backend.

    Each sync runs as a Python job whose script is `DataSources/<connector>/sharepoint_sync.py` in the project, which data owners can edit.

    Example:
        ```python
        from hsfs.storage_connector import SharePointConnector

        fs = project.get_feature_store()
        sc = fs.create_data_source(
            SharePointConnector(
                id=None,
                name="finance_sharepoint",
                featurestore_id=fs.id,
                tenant_id="...",
                client_id="...",
                client_secret="...",
                site_url="https://contoso.sharepoint.com/sites/Finance",
            )
        ).storage_connector
        drive = sc.list_drives()[0]
        sync = sc.create_sync(drive_id=drive["id"], folder_path="Reports/2026")
        ```
    """

    type = StorageConnector.SHAREPOINT
    CLOUD_GLOBAL = "GLOBAL"
    CLOUD_US_GOV = "US_GOV"
    CLOUD_CHINA = "CHINA"
    AUTH_APP = "APP"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        cloud: str | None = None,
        auth_mode: str | None = None,
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        client_secret_set: bool | None = None,
        site_url: str | None = None,
        site_id: str | None = None,
        pinned: bool | None = None,
        script_path: str | None = None,
        script_template_version: int | None = None,
        script_modified: bool | None = None,
        current_template_version: int | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._cloud = cloud
        self._auth_mode = auth_mode
        self._tenant_id = tenant_id
        self._client_id = client_id
        self._client_secret = client_secret
        self._client_secret_set = client_secret_set
        self._site_url = site_url
        self._site_id = site_id
        self._pinned = pinned
        self._script_path = script_path
        self._script_template_version = script_template_version
        self._script_modified = script_modified
        self._current_template_version = current_template_version
        self._sharepoint_api = sharepoint_api.SharePointApi()

    @public
    @property
    def cloud(self) -> str | None:
        """Microsoft cloud of the tenant: `GLOBAL` (the default when unset), `US_GOV` or `CHINA`."""
        return self._cloud

    @public
    @property
    def auth_mode(self) -> str | None:
        """How the data source signs in to Microsoft Graph; `APP` (application credentials) when unset."""
        return self._auth_mode

    @public
    @property
    def tenant_id(self) -> str | None:
        """Directory (tenant) id of the Microsoft Entra ID tenant; fixed while the data source has syncs."""
        return self._tenant_id

    @public
    @property
    def client_id(self) -> str | None:
        """Application (client) id of the Entra ID app registration."""
        return self._client_id

    @public
    @property
    def client_secret(self) -> str | None:
        """Client secret of the app registration, to send with the next `save()` or `update()`.

        The backend never returns it, so it is `None` on a fetched data source; see `client_secret_set`.
        It can be rotated at any time, also while syncs exist.
        """
        return self._client_secret

    @client_secret.setter
    def client_secret(self, client_secret: str | None) -> None:
        self._client_secret = client_secret

    @public
    @property
    def client_secret_set(self) -> bool | None:
        """Whether the backend holds a client secret for this data source."""
        return self._client_secret_set

    @public
    @property
    def site_url(self) -> str | None:
        """URL of the SharePoint site, e.g. `https://contoso.sharepoint.com/sites/Finance`; fixed while the data source has syncs."""
        return self._site_url

    @public
    @property
    def site_id(self) -> str | None:
        """Graph id of the site, for apps granted `Sites.Selected` that cannot look the site up by URL."""
        return self._site_id

    @public
    @property
    def pinned(self) -> bool | None:
        """Whether syncs exist, which fixes the tenant, cloud and site of the data source."""
        return self._pinned

    @public
    @property
    def script_path(self) -> str | None:
        """Path of the sync script in the project, shared by every sync of this data source."""
        return self._script_path

    @public
    @property
    def script_template_version(self) -> int | None:
        """Template version the sync script was written from, `None` when the script was removed."""
        return self._script_template_version

    @public
    @property
    def script_modified(self) -> bool | None:
        """Whether the sync script differs from the current platform template."""
        return self._script_modified

    @public
    @property
    def current_template_version(self) -> int | None:
        """Version of the platform template that `reset_script()` writes; newer than `script_template_version` when the script predates a template upgrade."""
        return self._current_template_version

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "cloud": self._cloud,
                "authMode": self._auth_mode,
                "tenantId": self._tenant_id,
                "clientId": self._client_id,
                "clientSecret": self._client_secret,
                "siteUrl": self._site_url,
                "siteId": self._site_id,
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        """Not supported: a SharePoint data source is not read through Spark.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "SharePoint data sources sync files into a dataset; they are not read through Spark"
        )

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Not supported: sync the files into a dataset with `create_sync()` or `copy_folder()` and read them there.

        Parameters:
            query: Not used.
            data_format: Not used.
            options: Not used.
            path: Not used.
            dataframe_type: Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "SharePoint data sources sync files into a dataset; use create_sync() "
            "or copy_folder() and read the files from the dataset."
        )

    def _sync(self, json_dict: dict[str, Any]) -> sharepoint_sync.SharePointSync:
        return sharepoint_sync.SharePointSync.from_response_json(
            json_dict, self._featurestore_id, self._name
        )

    @public
    def list_drives(self) -> list[dict[str, Any]]:
        """List the document libraries of the site.

        Returns:
            One dict per library with `id`, `name` and `web_url`; pass `id` as `drive_id` to the other methods.
        """
        return humps.decamelize(
            self._sharepoint_api._get_drives(self._featurestore_id, self._name)
        )

    @public
    def list_folders(self, drive_id: str, path: str = "") -> list[dict[str, Any]]:
        """List the child folders of a folder in a document library.

        Parameters:
            drive_id: Id of the library, from [`list_drives`][hsfs.storage_connector.SharePointConnector.list_drives].
            path: Folder path inside the library, `""` for the library root.

        Returns:
            One dict per child folder with its `id`, `name`, `web_url` and `path`, relative to the library root without a leading slash.
        """
        return humps.decamelize(
            self._sharepoint_api._get_folders(
                self._featurestore_id, self._name, drive_id, path
            )
        )

    @public
    def create_sync(
        self,
        drive_id: str,
        folder_path: str = "",
        dataset_name: str = "sharepoint",
        schedule: str | None = "0 0 * ? * *",
        include: list[str] | None = None,
        exclude: list[str] | None = None,
        max_file_size_mb: int = 1024,
        mirror_deletions: bool | None = None,
        verify_checksums: bool = False,
        checksum_every: int = 24,
        transfers: int | None = None,
        alert_receiver: str | None = None,
        run_now: bool = True,
        index_files: bool = False,
        index_feature_group: str | None = None,
    ) -> sharepoint_sync.SharePointSync:
        """Create a sync that copies a library folder into a new dataset of the project.

        The sync creates the dataset (members read it, data owners write it) and a Python job that copies the folder with rclone.
        With mirror deletions, each run makes the dataset equal to the folder: files deleted in SharePoint, and files added or changed in Hopsworks, are deleted or restored.
        Data only flows from SharePoint to Hopsworks.
        Needs the Data Owner role.

        Parameters:
            drive_id: Id of the library, from [`list_drives`][hsfs.storage_connector.SharePointConnector.list_drives].
            folder_path: Folder path inside the library, `""` for the library root.
            dataset_name: Name of the top-level dataset to create; it must not exist.
            schedule:
                Quartz cron expression in UTC, with seconds first; the default is hourly.
                `None` creates no schedule, so the sync copies only when started.
            include: Filter patterns, in rclone syntax, of the files to copy; when given, every other file is skipped.
            exclude: Filter patterns, in rclone syntax, of the files to skip.
            max_file_size_mb: Files larger than this are skipped; 0 copies files of any size.
            mirror_deletions:
                Delete files from the dataset that are not in the folder.
                Defaults to on with a schedule and off without one.
            verify_checksums: Compare file contents by checksum on every run, not only size and modification time.
            checksum_every: Make every this many runs a checksum run when `verify_checksums` is off.
            transfers: Number of files downloaded in parallel; the cluster default when `None`.
            alert_receiver: Alert receiver notified when a run fails or is killed.
            run_now: Start the first run as soon as the sync is created.
            index_files:
                Index the dataset's files in a Delta feature group, one row per file, partitioned by the day the file was first indexed.
                Each run updates it; see [`SharePointSync.get_index_feature_group`][hsfs.core.sharepoint_sync.SharePointSync.get_index_feature_group].
            index_feature_group: Name of the index feature group; `sharepoint_<dataset_name>` when `None`.

        Returns:
            The created sync.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the folder does not resolve, the dataset exists, the schedule is more frequent than the cluster allows, or a pattern or the alert receiver is invalid.
        """
        if mirror_deletions is None:
            mirror_deletions = schedule is not None
        body = {
            "driveId": drive_id,
            "folderPath": folder_path,
            "datasetName": dataset_name,
            "cronExpression": schedule,
            "includePatterns": list(include or []),
            "excludePatterns": list(exclude or []),
            "maxFileSizeMb": max_file_size_mb,
            "mirrorDeletions": mirror_deletions,
            "verifyChecksums": verify_checksums,
            "checksumEvery": checksum_every,
            "transfers": transfers,
            "alertReceiver": alert_receiver,
            "runNow": run_now,
            "indexFiles": index_files or index_feature_group is not None,
            "indexFeatureGroup": index_feature_group,
        }
        return self._sync(
            self._sharepoint_api._create_sync(self._featurestore_id, self._name, body)
        )

    @public
    def copy_folder(
        self,
        drive_id: str,
        folder_path: str = "",
        dataset_name: str = "sharepoint",
        alert_receiver: str | None = None,
        index_files: bool = False,
    ) -> sharepoint_sync.SharePointSync:
        """Copy a library folder into a new dataset now, without a schedule.

        This is [`create_sync`][hsfs.storage_connector.SharePointConnector.create_sync] with no schedule, no mirror deletions and an immediate run.
        Refresh the copy later with [`SharePointSync.run`][hsfs.core.sharepoint_sync.SharePointSync.run], or schedule it with [`SharePointSync.set_schedule`][hsfs.core.sharepoint_sync.SharePointSync.set_schedule].

        Parameters:
            drive_id: Id of the library, from [`list_drives`][hsfs.storage_connector.SharePointConnector.list_drives].
            folder_path: Folder path inside the library, `""` for the library root.
            dataset_name: Name of the top-level dataset to create; it must not exist.
            alert_receiver: Alert receiver notified when the copy fails or is killed.
            index_files: Index the copied files in a feature group, as [`create_sync`][hsfs.storage_connector.SharePointConnector.create_sync] does.

        Returns:
            The created sync.
        """
        return self.create_sync(
            drive_id=drive_id,
            folder_path=folder_path,
            dataset_name=dataset_name,
            schedule=None,
            mirror_deletions=False,
            alert_receiver=alert_receiver,
            run_now=True,
            index_files=index_files,
        )

    @public
    def get_syncs(self) -> list[sharepoint_sync.SharePointSync]:
        """List the syncs of this data source.

        Returns:
            The syncs, with their status.
        """
        return [
            self._sync(item)
            for item in self._sharepoint_api._get_syncs(
                self._featurestore_id, self._name
            )
        ]

    @public
    def get_sync(self, sync_id: int) -> sharepoint_sync.SharePointSync:
        """Get one sync of this data source.

        Parameters:
            sync_id: Id of the sync.

        Returns:
            The sync, with its status.
        """
        return self._sync(
            self._sharepoint_api._get_sync(self._featurestore_id, self._name, sync_id)
        )

    @public
    def reset_script(self) -> None:
        """Overwrite the sync script in the project with the current platform template.

        Warning: Discards edits to the script
            Every sync of this data source runs the script, so changes a data owner made to it are lost for all of them.
            Copy the file first to keep them.
        """
        self.update_from_response_json(
            self._sharepoint_api._reset_script(self._featurestore_id, self._name)
        )


class CRMSource(Enum):
    HUBSPOT = "hubspot"
    FACEBOOK_ADS = "facebook_ads"
    SALESFORCE = "salesforce"
    PIPEDRIVE = "pipedrive"
    FRESHDESK = "freshdesk"
    GOOGLE_ADS = "google_ads"
    GOOGLE_ANALYTICS = "google_analytics"
    SHOPIFY = "shopify"
    ZENDESK = "zendesk"
    SERVICENOW = "servicenow"
    STRIPE = "stripe"
    SLACK = "slack"
    NOTION = "notion"
    GITHUB = "github"
    JIRA = "jira"


class CRMAndAnalyticsConnector(StorageConnector):
    type = StorageConnector.CRM

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        crm_type: CRMSource,
        description: str | None = None,
        # members specific to type of connector
        api_key: str | None = None,
        username: str | None = None,
        password: str | None = None,
        domain: str | None = None,
        account_id: str | None = None,
        key_path: str | None = None,
        property_id: str | None = None,
        dev_token: str | None = None,
        customer_id: str | None = None,
        impersonated_email: str | None = None,
        refresh_token: str | None = None,
        headers: dict[str, Any] | None = None,
        parameters: dict[str, Any] | None = None,
        shop_url: str | None = None,
        private_app_password: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        subdomain: str | None = None,
        email: str | None = None,
        instance: str | None = None,
        auth_method: str | None = None,
        channels: list[str] | None = None,
        scopes: str | None = None,
        owner: str | None = None,
        repository: str | None = None,
        period: str | None = None,
        jql: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._api_key = api_key
        self._crm_type = crm_type
        self._username = username
        self._password = password
        self._domain = domain
        self._account_id = account_id
        self._key_path = key_path
        self._property_id = property_id
        self._dev_token = dev_token
        self._customer_id = customer_id
        self._impersonated_email = impersonated_email
        self._refresh_token = refresh_token
        self._headers = headers or {}
        self._parameters = parameters or {}
        self._shop_url = shop_url
        self._private_app_password = private_app_password
        self._client_id = client_id
        self._client_secret = client_secret
        self._subdomain = subdomain
        self._email = email
        self._instance = instance
        self._auth_method = auth_method
        self._channels = channels
        self._scopes = scopes
        self._owner = owner
        self._repository = repository
        self._period = period
        self._jql = jql

    @property
    def api_key(self):
        return self._api_key

    @property
    def crm_type(self):
        return self._crm_type

    @property
    def username(self):
        return self._username

    @property
    def password(self):
        return self._password

    @property
    def domain(self):
        """Account domain, for Freshdesk.

        For Salesforce's `OAUTH_CLIENT_CREDENTIALS` auth method, the org's My Domain host, such as `acme.my.salesforce.com`.
        """
        return self._domain

    @property
    def account_id(self):
        return self._account_id

    @property
    def key_path(self):
        return self._key_path

    @property
    def property_id(self):
        return self._property_id

    @property
    def dev_token(self):
        return self._dev_token

    @property
    def customer_id(self):
        return self._customer_id

    @property
    def impersonated_email(self):
        return self._impersonated_email

    @property
    def refresh_token(self):
        return self._refresh_token

    @property
    def headers(self):
        """Additional headers."""
        return self._headers

    @property
    def parameters(self):
        """Additional parameters."""
        return self._parameters

    @property
    def shop_url(self):
        """Shop URL, for Shopify."""
        return self._shop_url

    @property
    def private_app_password(self):
        """Private app password, for Shopify."""
        return self._private_app_password

    @property
    def client_id(self):
        """App client ID, for Shopify's client-credentials grant and the OAuth auth methods of Salesforce, Zendesk and ServiceNow.

        For Salesforce, the connected app's consumer key.
        """
        return self._client_id

    @property
    def client_secret(self):
        """App client secret, for Shopify's client-credentials grant and the OAuth auth methods of Salesforce, Zendesk and ServiceNow.

        For Salesforce, the connected app's consumer secret.
        """
        return self._client_secret

    @property
    def subdomain(self) -> str | None:
        """Account subdomain: the `<subdomain>` of `<subdomain>.zendesk.com` for Zendesk, of `<subdomain>.atlassian.net` for Jira."""
        return self._subdomain

    @property
    def email(self) -> str | None:
        """Email of the agent to authenticate as, for Zendesk's `API_TOKEN` auth method.

        For Jira, the email of the Atlassian account whose API token is the `api_key`; every run reads Jira as that account.
        """
        return self._email

    @property
    def instance(self) -> str | None:
        """Instance name (`dev12345`), host, or `https://` and the host without a path, for ServiceNow."""
        return self._instance

    @property
    def auth_method(self) -> str | None:
        """How the source signs in, for Salesforce (`PASSWORD`, `OAUTH_CLIENT_CREDENTIALS`), Zendesk (`API_TOKEN`, `OAUTH_TOKEN`, `OAUTH_CLIENT_CREDENTIALS`) and ServiceNow (`BASIC`, `OAUTH_CLIENT_CREDENTIALS`, `OAUTH_PASSWORD`, `API_KEY`).

        Left out on create, the backend stores the type's default, `PASSWORD`, `API_TOKEN` or `BASIC`.
        With Zendesk's `OAUTH_CLIENT_CREDENTIALS`, each run mints a token valid 24 hours from the client ID and secret.
        With Salesforce's `OAUTH_CLIENT_CREDENTIALS`, each run mints a token at the My Domain in `domain`, valid for the connected app's session timeout.
        """
        return self._auth_method

    @property
    def channels(self) -> list[str] | None:
        """Channel names or IDs whose messages are read, for Slack; none or empty reads every public channel the token can read.

        The `channels` and `users` resources list every channel and user the token can see, whatever this selects.
        """
        return self._channels

    @property
    def owner(self) -> str | None:
        """The user or organization that owns the repository, for GitHub, as in its URL `github.com/<owner>/<repository>`."""
        return self._owner

    @property
    def repository(self) -> str | None:
        """The name of the repository, for GitHub; a GitHub data source reads one repository."""
        return self._repository

    @property
    def period(self) -> str | None:
        """Which rows a GitHub or Jira run loads: GitHub rows by when they were created, Jira issues and worklogs by when they were last updated.

        One of `LAST_30_DAYS`, `LAST_90_DAYS`, `LAST_180_DAYS`, `LAST_1_YEAR` (the default), `PREVIOUS_YEAR`, `THIS_AND_PREVIOUS_YEAR`, `LAST_2_YEARS`, `LAST_5_YEARS` and `LAST_10_YEARS`.
        Days count back from 00:00 UTC of the day the run starts; `PREVIOUS_YEAR` is the previous calendar year in UTC, and `THIS_AND_PREVIOUS_YEAR` runs from 1 January of the previous year.
        Each run loads the period anew, so rows that leave it leave the feature group.
        """
        return self._period

    @property
    def jql(self) -> str | None:
        """JQL that selects the issues a Jira run loads, and with them their comments and changelogs, such as `project = KAN`.

        Left out, every issue the account can see is selected.
        It must not contain `ORDER BY`.
        Worklogs are loaded for the whole site, whatever this selects.
        """
        return self._jql

    def _is_notion(self) -> bool:
        crm_type = getattr(self._crm_type, "value", self._crm_type)
        return isinstance(crm_type, str) and crm_type.upper() == "NOTION"

    @public
    def notion_databases(self) -> list[dict[str, str]]:
        """List the databases shared with a Notion data source's integration.

        A Notion data source ingests a database by its id; `get_tables()` lists the same databases by id only.

        Example:
            ```python
            notion = fs.get_storage_connector("notion")

            for database in notion.notion_databases():
                print(database["id"], database["title"])
            ```

        Returns:
            One dict per database, with its `id` and its `title`, which is empty for an untitled database, sorted by title.

        Raises:
            ValueError: If the data source is not a Notion one.
            hopsworks.client.exceptions.RestAPIError: If Notion refuses the integration secret or cannot be reached.
        """
        if not self._is_notion():
            raise ValueError("Only a Notion data source lists Notion databases.")
        return self._data_source_api._get_notion_databases(self)

    @property
    def scopes(self) -> str | None:
        """Space-separated read scopes a Zendesk OAuth client credentials token is minted with, such as `tickets:read users:read`.

        Left out, the backend asks for `read`; the OAuth client must allow the scopes asked for.
        """
        return self._scopes

    def to_dict(self) -> dict[str, Any]:
        crm_type = (
            self._crm_type.value if hasattr(self._crm_type, "value") else self._crm_type
        )
        payload = super().to_dict()
        payload.update(
            {
                "apiKey": self._api_key,
                # Jackson CRM subtype ids are uppercase, unlike CRMSource values.
                "crmType": crm_type.upper() if isinstance(crm_type, str) else crm_type,
                "username": self._username,
                "password": self._password,
                "domain": self._domain,
                "accountId": self._account_id,
                "keyPath": self._key_path,
                "propertyId": self._property_id,
                "devToken": self._dev_token,
                "customerId": self._customer_id,
                "impersonatedEmail": self._impersonated_email,
                "refreshToken": self._refresh_token,
                "headers": self._headers,
                "parameters": self._parameters,
                "shopUrl": self._shop_url,
                "privateAppPassword": self._private_app_password,
                "clientId": self._client_id,
                "clientSecret": self._client_secret,
                "subdomain": self._subdomain,
                "email": self._email,
                "instance": self._instance,
                "authMethod": self._auth_method,
                "channels": self._channels,
                "scopes": self._scopes,
                "owner": self._owner,
                "repository": self._repository,
                "period": self._period,
                "jql": self._jql,
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}


@public
class UnityCatalogConnector(StorageConnector):
    """Databricks Unity Catalog storage connector.

    Reads Delta-formatted tables governed by Unity Catalog via the Arrow Flight query service.
    Direct Spark reads are not supported in this release; use the Arrow Flight path instead.
    """

    type = StorageConnector.UNITY_CATALOG

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        workspace_url: str | None = None,
        access_token: str | None = None,
        default_catalog: str | None = None,
        aws_region: str | None = None,
        arguments: list[dict[str, Any]] | dict[str, Any] | None = None,
        auth_method: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        oauth_endpoint: str | None = None,
        account_id: str | None = None,
        account_host: str | None = None,
        has_access_token: bool | None = None,
        has_client_secret: bool | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._workspace_url = workspace_url
        self._access_token = access_token
        self._default_catalog = default_catalog
        self._aws_region = aws_region
        # auth_method defaults to 'PAT' for back-compat with connectors created
        # before OAuth support landed; oauth_endpoint defaults to 'WORKSPACE'
        # when caller asks for OAUTH_M2M without specifying one.
        if auth_method is None:
            self._auth_method = "PAT"
        else:
            self._auth_method = auth_method
        self._client_id = client_id
        self._client_secret = client_secret
        if self._auth_method == "OAUTH_M2M" and oauth_endpoint is None:
            self._oauth_endpoint = "WORKSPACE"
        else:
            self._oauth_endpoint = oauth_endpoint
        self._account_id = account_id
        self._account_host = account_host
        # has_access_token / has_client_secret are server-emitted booleans that
        # let callers tell whether a secret is on file without exposing it.
        # They are never sent back on write (the backend ignores them).
        self._has_access_token = (
            bool(has_access_token)
            if has_access_token is not None
            else (access_token is not None)
        )
        self._has_client_secret = (
            bool(has_client_secret)
            if has_client_secret is not None
            else (client_secret is not None)
        )
        if isinstance(arguments, list):
            # Match the other connectors in this file: tolerate name-only entries
            # and skip entries without a name. Backend serialises these as a list
            # of {name, value} dicts but `value` is permitted to be missing.
            self._arguments = {
                a["name"]: a.get("value")
                for a in arguments
                if a.get("name") is not None
            }
        else:
            self._arguments = arguments or {}

    @public
    @property
    def workspace_url(self) -> str | None:
        """Databricks workspace URL used for API calls."""
        return self._workspace_url

    @public
    @property
    def access_token(self) -> str | None:
        """Databricks personal access token, decrypted from the Hopsworks secret store on retrieval."""
        return self._access_token

    @public
    @property
    def default_catalog(self) -> str | None:
        """Optional default Unity Catalog catalog to use when no catalog is explicitly specified."""
        return self._default_catalog

    @public
    @property
    def aws_region(self) -> str | None:
        """Optional explicit AWS region for the managed storage backing this Unity Catalog.

        When unset, the Arrow Flight read path guesses the region from the STS
        session-token Databricks returns with temporary table credentials.
        """
        return self._aws_region

    @public
    @property
    def arguments(self) -> dict[str, Any]:
        """Additional Unity Catalog connection arguments passed through to the Arrow Flight server."""
        return self._arguments

    @public
    @property
    def auth_method(self) -> str:
        """Authentication method for the Databricks workspace, either "PAT" or "OAUTH_M2M".

        Defaults to "PAT" for connectors created before OAuth support landed.
        """
        return self._auth_method

    @public
    @property
    def client_id(self) -> str | None:
        """Databricks service principal client ID, only set when [`auth_method`][hsfs.storage_connector.UnityCatalogConnector.auth_method] is "OAUTH_M2M"."""
        return self._client_id

    @public
    @property
    def client_secret(self) -> str | None:
        """Databricks service principal client secret.

        Write-only on the backend: this property is only populated when the
        caller has just constructed the connector locally with a secret in hand.
        Server responses never carry it; use [`has_client_secret`][hsfs.storage_connector.UnityCatalogConnector.has_client_secret] to test
        whether a secret is on file.
        """
        return self._client_secret

    @public
    @property
    def oauth_endpoint(self) -> str | None:
        """OAuth token endpoint flavour, either "WORKSPACE" or "ACCOUNT".

        Only set when [`auth_method`][hsfs.storage_connector.UnityCatalogConnector.auth_method] is "OAUTH_M2M".
        """
        return self._oauth_endpoint

    @public
    @property
    def account_id(self) -> str | None:
        """Databricks account ID, only set when [`oauth_endpoint`][hsfs.storage_connector.UnityCatalogConnector.oauth_endpoint] is "ACCOUNT"."""
        return self._account_id

    @public
    @property
    def account_host(self) -> str | None:
        """Databricks account-console host, only set when [`oauth_endpoint`][hsfs.storage_connector.UnityCatalogConnector.oauth_endpoint] is "ACCOUNT"."""
        return self._account_host

    @public
    @property
    def has_access_token(self) -> bool:
        """True iff a personal access token is on file for this connector.

        The server never returns the access token itself on read; this boolean
        lets callers tell whether one exists without exposing the secret.
        """
        return self._has_access_token

    @public
    @property
    def has_client_secret(self) -> bool:
        """True iff a client secret is on file for this connector.

        The server never returns the client secret itself on read; this boolean
        lets callers tell whether one exists without exposing the secret.
        """
        return self._has_client_secret

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        arguments = self._arguments if isinstance(self._arguments, dict) else {}
        payload.update(
            {
                "workspaceUrl": self._workspace_url,
                "accessToken": self._access_token,
                "defaultCatalog": self._default_catalog,
                "awsRegion": self._aws_region,
                "authMethod": self._auth_method,
                "clientId": self._client_id,
                "clientSecret": self._client_secret,
                "oauthEndpoint": self._oauth_endpoint,
                "accountId": self._account_id,
                "accountHost": self._account_host,
                "arguments": (
                    [{"name": k, "value": v} for k, v in arguments.items()]
                    if arguments
                    else None
                ),
            }
        )
        return payload

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return UC connector options shaped for external library use."""
        return {
            "workspace_url": self._workspace_url,
            "default_catalog": self._default_catalog,
            "aws_region": self._aws_region,
        }

    def spark_options(self) -> dict[str, Any]:
        # The bare spark_options() with no table argument can't return
        # anything useful for UC — vended credentials are scoped per-table.
        # Callers that want Spark options should use spark_options_for(...)
        # or read(...) below.
        raise NotImplementedError(
            "Unity Catalog Spark options are table-scoped. Call "
            "spark_options_for(catalog, schema, table) or read(spark, "
            "catalog, schema, table) instead."
        )

    @public
    def spark_options_for(
        self,
        catalog: str,
        schema: str,
        table: str,
    ) -> UnityCatalogSparkOptions:
        """Resolve Spark read options for a Unity Catalog table.

        Mirrors the Python / Arrow Flight architecture: Hopsworks vends the
        Databricks bearer; the SDK calls Databricks directly for vended S3
        temp-credentials, then builds the per-bucket S3A keys + Delta path.

        v1 supports AWS-backed Delta tables only.
        Non-AWS storage (Azure / GCP) raises here.
        Credentials live ~1 h; call this close to the action that triggers the read.

        Parameters:
            catalog: UC catalog name (e.g. `"main"`).
            schema: UC schema name within the catalog (e.g. `"default"`).
            table: UC table name within the schema (e.g. `"transactions"`).

        Returns:
            A typed [`UnityCatalogSparkOptions`][hsfs.storage_connector.UnityCatalogSparkOptions]
            object carrying the Delta path, per-bucket S3A keys, and credential expiry metadata.
        """
        return _resolve_uc_spark_options(self, catalog, schema, table)

    @public
    def read(
        self,
        spark: Any,
        catalog: str,
        schema: str,
        table: str,
        *,
        force_vended: bool = False,
    ) -> Any:
        """Read a Unity Catalog table as a Spark DataFrame.

        Default behavior: if the SparkSession is connected to a Databricks
        cluster, dispatch to native UC access (`spark.read.table()`),
        which is faster, auth'd by the cluster identity, and skips the
        Hopsworks round-trip.
        Otherwise resolves vended S3 credentials via Hopsworks and reads
        the Delta path directly.

        Set `force_vended=True` to skip detection and always use the
        vended path, useful if the cluster identity lacks the grants the
        connector's SP has.
        """
        if not force_vended and _running_in_databricks(spark):
            qualified = _quote_uc_identifier(catalog, schema, table)
            return spark.read.table(qualified)
        opts = self.spark_options_for(catalog=catalog, schema=schema, table=table)
        return opts.read(spark)


# Auto-detect a Databricks-hosted Spark session so the SDK can route to
# native UC access. Works for both Databricks Runtime notebooks/jobs and
# Databricks Connect (the cluster's config is propagated to the client).
def _running_in_databricks(spark: Any) -> bool:
    try:
        cluster_name = spark.conf.get(
            "spark.databricks.clusterUsageTags.clusterName", None
        )
        if cluster_name:
            return True
    except Exception:  # noqa: BLE001 — SparkSession variants vary
        pass
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def _quote_uc_identifier(catalog: str, schema: str, table: str) -> str:
    """Escape each level for backtick-quoted Spark SQL identifiers.

    Backticks in UC names are escaped by doubling per Databricks rules.
    """
    return ".".join(f"`{part.replace('`', '``')}`" for part in (catalog, schema, table))


def _resolve_uc_spark_options(
    connector: UnityCatalogConnector,
    catalog: str,
    schema: str,
    table: str,
) -> UnityCatalogSparkOptions:
    """Build Spark read options for a Unity Catalog table from the SDK side.

    Steps: get a bearer from EE, ask UC for its table id, ask UC for vended
    temp-table-credentials, then translate the AWS branch into per-bucket
    S3A Hadoop keys plus the Delta storage location.
    """
    import requests  # local import, dependency already pinned for the SDK
    from hsfs.core import storage_connector_api  # avoid circular import

    api = storage_connector_api.StorageConnectorApi()
    bearer_resp = api._get_uc_bearer(connector._featurestore_id, connector._name)
    bearer = bearer_resp.get("access_token") or bearer_resp.get("accessToken")
    expires_in = int(
        bearer_resp.get("expires_in_seconds")
        or bearer_resp.get("expiresInSeconds")
        or 0
    )
    if not bearer:
        from hopsworks_common.client.exceptions import FeatureStoreException

        raise FeatureStoreException(
            "Hopsworks vended an empty Unity Catalog bearer for connector "
            f"{connector._name}."
        )

    workspace = (connector._workspace_url or "").rstrip("/")
    if not workspace:
        from hopsworks_common.client.exceptions import FeatureStoreException

        raise FeatureStoreException(
            f"Unity Catalog connector {connector._name} has no workspace_url; "
            "cannot call Databricks for vended credentials."
        )

    headers = {
        "Authorization": f"Bearer {bearer}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }

    table_url = f"{workspace}/api/2.1/unity-catalog/tables/{catalog}.{schema}.{table}"
    table_resp = requests.get(table_url, headers=headers, timeout=30)
    _raise_for_uc_status(table_resp, "table lookup")
    table_payload = table_resp.json()
    table_id = table_payload.get("table_id")
    data_source_format = (table_payload.get("data_source_format") or "").upper()
    storage_location = table_payload.get("storage_location") or ""
    if data_source_format != "DELTA":
        from hopsworks_common.client.exceptions import FeatureStoreException

        raise FeatureStoreException(
            "Hopsworks PySpark support for Unity Catalog is limited to Delta "
            f"tables (this v1). Table {catalog}.{schema}.{table} is "
            f"{data_source_format or 'unknown'}."
        )

    creds_url = f"{workspace}/api/2.0/unity-catalog/temporary-table-credentials"
    creds_resp = requests.post(
        creds_url,
        headers=headers,
        json={"table_id": table_id, "operation": "READ"},
        timeout=30,
    )
    _raise_for_uc_status(creds_resp, "temporary-table-credentials")
    creds_payload = creds_resp.json()
    aws = creds_payload.get("aws_temp_credentials")
    if not aws:
        from hopsworks_common.client.exceptions import FeatureStoreException

        raise FeatureStoreException(
            "Hopsworks PySpark support for Unity Catalog is AWS-only in this v1. "
            f"Table {catalog}.{schema}.{table} returned no aws_temp_credentials."
        )

    s3a_path = storage_location
    if s3a_path.startswith("s3://"):
        s3a_path = "s3a://" + s3a_path[len("s3://") :]
    elif not s3a_path.startswith("s3a://"):
        from hopsworks_common.client.exceptions import FeatureStoreException

        raise FeatureStoreException(
            "Hopsworks PySpark support for Unity Catalog is AWS-only in this v1. "
            f"Table {catalog}.{schema}.{table} storage_location is "
            f"{storage_location!r}."
        )

    bucket = s3a_path[len("s3a://") :].split("/", 1)[0]
    storage_options: dict[str, str] = {
        f"fs.s3a.bucket.{bucket}.access.key": aws.get("access_key_id", ""),
        f"fs.s3a.bucket.{bucket}.secret.key": aws.get("secret_access_key", ""),
        f"fs.s3a.bucket.{bucket}.session.token": aws.get("session_token", ""),
        f"fs.s3a.bucket.{bucket}.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider"
        ),
    }
    if connector._aws_region:
        storage_options[f"fs.s3a.bucket.{bucket}.endpoint.region"] = (
            connector._aws_region
        )

    return UnityCatalogSparkOptions(
        fmt="delta",
        path=s3a_path,
        cloud="aws",
        storage_options=storage_options,
        expires_at=creds_payload.get("expiration_time"),
        expires_in_seconds=expires_in,
    )


def _raise_for_uc_status(resp: Any, what: str) -> None:
    """Convert a non-2xx Databricks UC response into a FeatureStoreException."""
    if 200 <= resp.status_code < 300:
        return
    from hopsworks_common.client.exceptions import FeatureStoreException

    body = (resp.text or "")[:500]
    raise FeatureStoreException(
        f"Databricks Unity Catalog {what} failed with HTTP {resp.status_code}: {body}"
    )


@public
class UnityCatalogSparkOptions:
    """Typed Spark read options vended for a Unity Catalog table.

    Returned by [`UnityCatalogConnector.spark_options_for`][hsfs.storage_connector.UnityCatalogConnector.spark_options_for].
    Carries short-lived AWS credentials (in [`storage_options`][hsfs.storage_connector.UnityCatalogSparkOptions.storage_options])
    plus the Delta path the table is stored at.

    Use [`apply_to`][hsfs.storage_connector.UnityCatalogSparkOptions.apply_to]
    to wire the S3A credentials onto a SparkSession's Hadoop config, then
    `spark.read.format(opts.format).load(opts.path)`.
    Or use [`read`][hsfs.storage_connector.UnityCatalogSparkOptions.read]
    which does both in one call.

    Credentials live ~1 h.
    Spark is lazy, so a long delay between `spark_options_for()`
    and the first action that actually reads from S3 can outlive the
    credentials. Mitigation: call close to the action, or use `read()`.
    """

    def __init__(
        self,
        fmt: str,
        path: str,
        cloud: str,
        storage_options: dict[str, str],
        expires_at: str | None,
        expires_in_seconds: int,
    ) -> None:
        self._format = fmt
        self._path = path
        self._cloud = cloud
        self._storage_options = storage_options or {}
        self._expires_at = expires_at
        self._expires_in_seconds = int(expires_in_seconds)

    @public
    @property
    def format(self) -> str:
        """Spark read format. Currently always `"delta"`."""
        return self._format

    @public
    @property
    def path(self) -> str:
        """S3A path to the Delta table root."""
        return self._path

    @public
    @property
    def cloud(self) -> str:
        """Cloud the storage is on. Currently always `"aws"`."""
        return self._cloud

    @public
    @property
    def storage_options(self) -> dict[str, str]:
        """Per-bucket S3A Hadoop config keys + values."""
        return dict(self._storage_options)

    @public
    @property
    def expires_at(self) -> str | None:
        """ISO-8601 instant when the vended credentials expire."""
        return self._expires_at

    @public
    @property
    def expires_in_seconds(self) -> int:
        """Seconds remaining at the moment the server built this response."""
        return self._expires_in_seconds

    @public
    def apply_to(self, spark: Any) -> None:
        """Apply the per-bucket S3A keys to spark's Hadoop config.

        Per-bucket scope (`fs.s3a.bucket.<bucket>.*`) means adjacent reads
        to other buckets in the same SparkSession are unaffected.
        Subsequent reads of the same bucket will pick up the most-recently-applied
        credentials — matches AWS STS rotation semantics.

        Parameters:
            spark: A `SparkSession`; the per-bucket keys are written to
                its underlying Hadoop configuration.
        """
        hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()
        for k, v in self._storage_options.items():
            hadoop_conf.set(k, v)

    @public
    def read(self, spark: Any) -> Any:
        """Apply credentials, then issue the Delta read.

        Parameters:
            spark: A `SparkSession`; the per-bucket S3A keys are applied
                to its Hadoop configuration before the read.

        Returns:
            The Spark `DataFrame` produced by reading the Delta path.
        """
        # delta-spark 3.x rejects path reads when the SparkSession was built
        # without the DeltaSparkSessionExtension. Detect that up front and
        # raise an actionable error pointing at the fix, rather than let
        # delta-spark surface its generic "configure your session" message
        # several frames down. Skipped on Databricks, where the runtime has
        # Delta wired in and the extension config isn't user-visible.
        _assert_delta_extension_loaded(spark)
        self.apply_to(spark)
        return spark.read.format(self._format).load(self._path)


def _assert_delta_extension_loaded(spark: Any) -> None:
    if _running_in_databricks(spark):
        return
    is_connect = not hasattr(spark, "sparkContext")
    if not is_connect:
        # Classic Spark: spark.sql.catalog.spark_catalog is mutable at runtime.
        spark.conf.set(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        return
    try:
        exts = spark.conf.get("spark.sql.extensions", "") or ""
    except Exception:  # noqa: BLE001 — SparkSession variants vary
        exts = ""
    if "io.delta.sql.DeltaSparkSessionExtension" in exts:
        return
    from hopsworks_common.client.exceptions import FeatureStoreException

    raise FeatureStoreException(
        "Reading a Unity Catalog table requires the Delta extension on the "
        "SparkSession. The current session was built without it, and "
        "spark.sql.extensions can only be set when the session is created "
        "— not afterwards. Restart your kernel and put this block FIRST, "
        "before any other Spark or Hopsworks call:\n\n"
        "    from pyspark.sql import SparkSession\n"
        "    spark = (\n"
        "        SparkSession.builder\n"
        '            .config("spark.sql.extensions",\n'
        '                    "io.delta.sql.DeltaSparkSessionExtension")\n'
        '            .config("spark.sql.catalog.spark_catalog",\n'
        '                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")\n'
        "            .enableHiveSupport()\n"
        "            .getOrCreate()\n"
        "    )\n\n"
        "If you are running inside Databricks Runtime or Databricks Connect, "
        "the SDK should have routed to spark.read.table() instead; if you "
        "see this error there, file a bug."
    )


class RestConnectorHeader:
    def __init__(self, name: str, value: str) -> None:
        self._name = name
        self._value = value

    @property
    def name(self) -> str:
        return self._name

    @property
    def value(self) -> str:
        return self._value

    def to_dict(self) -> dict[str, str]:
        return {
            "name": self._name,
            "value": self._value,
        }


class RestConnectorClientConfig:
    def __init__(
        self, base_url: str, headers: list[RestConnectorHeader] | None = None
    ) -> None:
        self._base_url = base_url
        self._headers = self._normalize_headers(headers or [])

    def _normalize_headers(
        self, headers: list[RestConnectorHeader | dict[str, str]]
    ) -> list[RestConnectorHeader]:
        normalized_headers: list[RestConnectorHeader] = []
        for header in headers:
            if isinstance(header, RestConnectorHeader):
                normalized_headers.append(header)
            elif isinstance(header, dict):
                normalized_headers.append(RestConnectorHeader(**header))
            else:
                raise TypeError(
                    "REST connector headers must be RestConnectorHeader or dict."
                )
        return normalized_headers

    @property
    def base_url(self) -> str:
        return self._base_url

    @property
    def headers(self):
        return self._headers

    def to_dict(self) -> dict[str, Any]:
        return {
            "baseUrl": self._base_url,
            "headers": [header.to_dict() for header in self._headers],
        }


class RestConnectorAuthConfig:
    def __init__(
        self,
        auth_type: RestConnectorAuthType | str | None = None,
        bearer_token: str | None = None,
        api_key: str | None = None,
        username: str | None = None,
        password: str | None = None,
        access_token: str | None = None,
        access_token_url: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        access_token_request_params: list[dict[str, Any]] | None = None,
        default_token_timeout_minutes: int | None = None,
    ) -> None:
        self._auth_type = self._normalize_auth_type(auth_type)
        self._bearer_token = bearer_token
        self._api_key = api_key
        self._username = username
        self._password = password
        self._access_token = access_token
        self._access_token_url = access_token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self._access_token_request_params = access_token_request_params or []
        self._default_token_timeout_minutes = default_token_timeout_minutes

    def _normalize_auth_type(
        self, auth_type: RestConnectorAuthType | str | None
    ) -> RestConnectorAuthType | str | None:
        if isinstance(auth_type, RestConnectorAuthType) or auth_type is None:
            return auth_type
        if isinstance(auth_type, str):
            try:
                return RestConnectorAuthType[auth_type.upper()]
            except KeyError:
                try:
                    return RestConnectorAuthType(auth_type)
                except ValueError:
                    return auth_type
        return auth_type

    def _serialize_auth_type(self) -> str | None:
        if isinstance(self._auth_type, RestConnectorAuthType):
            return self._auth_type.name
        if isinstance(self._auth_type, str):
            return self._auth_type
        return None

    @property
    def auth_type(self):
        return self._auth_type

    @property
    def bearer_token(self):
        return self._bearer_token

    @property
    def api_key(self):
        return self._api_key

    @property
    def username(self):
        return self._username

    @property
    def password(self):
        return self._password

    @property
    def access_token(self):
        return self._access_token

    @property
    def access_token_url(self):
        return self._access_token_url

    @property
    def client_id(self):
        return self._client_id

    @property
    def client_secret(self):
        return self._client_secret

    @property
    def access_token_request_params(self):
        return self._access_token_request_params

    @property
    def default_token_timeout_minutes(self):
        return self._default_token_timeout_minutes

    def to_dict(self) -> dict[str, Any]:
        access_token_request_params = (
            self._access_token_request_params
            if self._access_token_request_params
            else None
        )
        payload = {
            "authType": self._serialize_auth_type(),
            "bearerToken": self._bearer_token,
            "apiKey": self._api_key,
            "username": self._username,
            "password": self._password,
            "accessToken": self._access_token,
            "accessTokenUrl": self._access_token_url,
            "clientId": self._client_id,
            "clientSecret": self._client_secret,
            "accessTokenRequestParams": access_token_request_params,
            "defaultTokenTimeoutMinutes": self._default_token_timeout_minutes,
        }
        return {key: value for key, value in payload.items() if value is not None}


class RestConnectorAuthType(Enum):
    NONE = "none"
    BASIC = "http_basic"
    BEARER = "bearer"
    API_KEY = "api_key"
    OAUTH2 = "oauth2_client_credentials"


class RestConnector(StorageConnector):
    type = StorageConnector.REST

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        # members specific to type of connector
        client_config: RestConnectorClientConfig | None = None,
        auth_config: RestConnectorAuthConfig | None = None,
        auth_type: RestConnectorAuthType | None = RestConnectorAuthType.NONE,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._client_config = self._normalize_client_config(client_config)
        self._auth_config = self._normalize_auth_config(auth_config, auth_type)
        self._auth_type = (
            self._auth_config.auth_type if self._auth_config else auth_type
        )

    def _normalize_client_config(
        self, client_config: RestConnectorClientConfig | dict[str, Any] | None
    ) -> RestConnectorClientConfig | None:
        if client_config is None:
            return None
        if isinstance(client_config, RestConnectorClientConfig):
            return client_config
        if isinstance(client_config, dict):
            return RestConnectorClientConfig(**humps.decamelize(client_config))
        raise TypeError("REST connector client config must be dict or object.")

    def _normalize_auth_config(
        self,
        auth_config: RestConnectorAuthConfig | dict[str, Any] | None,
        auth_type: RestConnectorAuthType | None,
    ) -> RestConnectorAuthConfig | None:
        if auth_config is None:
            if auth_type is None:
                return None
            return RestConnectorAuthConfig(auth_type=auth_type)
        if isinstance(auth_config, RestConnectorAuthConfig):
            return auth_config
        if isinstance(auth_config, dict):
            config = humps.decamelize(auth_config)
            if "auth_type" not in config and auth_type is not None:
                config["auth_type"] = auth_type
            return RestConnectorAuthConfig(**config)
        raise TypeError("REST connector auth config must be dict or object.")

    @property
    def client_config(self):
        return self._client_config

    @property
    def auth_config(self):
        return self._auth_config

    @property
    def auth_type(self):
        if self._auth_config and self._auth_config.auth_type is not None:
            return self._auth_config.auth_type
        return self._auth_type

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "authConfig": (
                    self._auth_config.to_dict() if self._auth_config else None
                ),
                "clientConfig": (
                    self._client_config.to_dict() if self._client_config else None
                ),
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}


@public
class GlueConnector(StorageConnector):
    """The Glue storage connector integrates with the AWS Glue Data Catalog.

    The connector points at a Glue database backed by Amazon S3.
    Data always lives on S3, so the connector provides the same S3 credentials
    (`access_key`, `secret_key`, `session_token`, `region`) that the
    [`S3Connector`][hsfs.storage_connector.S3Connector] does.
    This works for any data format — Apache Iceberg, Delta Lake, Apache Hudi, as
    well as plain file formats such as `csv` and `parquet`.

    How the Glue Data Catalog itself is used depends on the format:

    - Iceberg: the catalog owns the table's current-metadata pointer, so reads
      and writes are mediated by the catalog (the table is addressed by
      `<database>.<table>`).
    - Delta and Hudi: the on-path transaction log or timeline stays
      authoritative; the catalog is a discoverability mirror that is registered
      on create and synced on write so external engines (Athena, EMR, ...) can
      find the table by name.
    - Plain file formats (`csv`, `parquet`, ...): the connector is used only for
      S3 access; nothing is registered in the catalog.

    For direct Spark or PyIceberg access outside the feature group APIs, the
    connector supplies the matching catalog properties; see
    [`GlueConnector.catalog_options`][hsfs.storage_connector.GlueConnector.catalog_options]
    (Spark) and
    [`GlueConnector.pyiceberg_catalog_options`][hsfs.storage_connector.GlueConnector.pyiceberg_catalog_options]
    (PyIceberg).

    Note: Feature group path is optional when the Glue database has a location.
        When creating a feature group from this connector and the Glue database has a location, the feature group path is generated automatically by appending the new table to that database location, so no path needs to be set.
        Otherwise, the path must be set explicitly on the data source, for example:

        ```python
        ds = fs.get_data_source("glue")
        ds.path = "s3://mybucket/iceberg-warehouse/myglue.db/fg_1/"
        ```

        An explicitly set path always takes precedence over the generated one.
    """

    type = StorageConnector.GLUE
    GLUE_CATALOG_IMPL = "org.apache.iceberg.aws.glue.GlueCatalog"
    GLUE_IO_IMPL = "org.apache.iceberg.aws.s3.S3FileIO"
    DEFAULT_CATALOG_NAME = "glue_catalog"
    # PyIceberg identifies the AWS Glue catalog by type rather than impl class.
    PYICEBERG_CATALOG_TYPE = "glue"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        # members specific to type of connector
        access_key: str | None = None,
        secret_key: str | None = None,
        session_token: str | None = None,
        iam_role: str | None = None,
        region: str | None = None,
        database: str | None = None,
        table: str | None = None,
        arguments: list[dict[str, Any]] | dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)

        self._access_key = access_key
        self._secret_key = secret_key
        self._session_token = session_token
        self._iam_role = iam_role
        self._region = region
        self._database = database
        self._table = table
        self._arguments = (
            {opt["name"]: opt["value"] for opt in arguments} if arguments else {}
        )

    @public
    @property
    def access_key(self) -> str | None:
        """Access key."""
        return self._access_key

    @public
    @property
    def secret_key(self) -> str | None:
        """Secret key."""
        return self._secret_key

    @public
    @property
    def session_token(self) -> str | None:
        """Session token."""
        return self._session_token

    @public
    @property
    def iam_role(self) -> str | None:
        """IAM role."""
        return self._iam_role

    @public
    @property
    def region(self) -> str | None:
        """AWS region of the Glue Data Catalog and the backing S3 bucket."""
        return self._region

    @public
    @property
    def database(self) -> str | None:
        """Default Glue database for the connector.

        This is only a fallback: when a feature group's data source specifies a
        database, that one takes precedence over this connector default.
        """
        return self._database

    @public
    @property
    def table(self) -> str | None:
        """Name of the table within the Glue database, if any."""
        return self._table

    @property
    def server_encryption_algorithm(self) -> str | None:
        """Server-side encryption algorithm, exposed for reuse of the S3 setup."""
        return None

    @property
    def server_encryption_key(self) -> str | None:
        """Server-side encryption key, exposed for reuse of the S3 setup."""
        return None

    @property
    def bucket(self) -> str | None:
        """No fixed bucket; the bucket is part of the table's S3 location."""
        return None

    @public
    @property
    def arguments(self) -> dict[str, Any]:
        """Additional Spark options for the connector, passed as a dictionary.

        These are forwarded to the S3 setup the same way as for the
        [`S3Connector`][hsfs.storage_connector.S3Connector], so any
        `fs.s3a.*` option (e.g. `{"fs.s3a.endpoint": "..."}`) applies here too.
        """
        return self._arguments

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "accessKey": self._access_key,
                "secretKey": self._secret_key,
                "sessionToken": self._session_token,
                "iamRole": self._iam_role,
                "region": self._region,
                "database": self._database,
                "table": self._table,
                "arguments": [
                    {"name": k, "value": v} for k, v in self._arguments.items()
                ],
            }
        )
        return payload

    def spark_options(self) -> dict[str, str]:
        return self._arguments

    def _get_path(self, sub_path: str) -> str | None:
        # Glue tables carry their full S3 location in the data source path
        # (there is no connector-level bucket to join against), so the path is
        # already absolute and is returned unchanged.
        return sub_path

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Prepare Spark to use this Storage Connector.

        Sets the S3 credentials on the Spark session and rewrites the path to
        the `s3a://` scheme, so reads and writes to the table's S3 location
        work, mirroring the [`S3Connector`][hsfs.storage_connector.S3Connector].

        Parameters:
            path: Path to prepare for reading from cloud storage.

        Returns:
            The path rewritten to the `s3a://` scheme.
        """
        self._refetch()
        return engine._get_instance()._setup_storage_connector(self, path)

    @public
    def connector_options(self) -> dict[str, Any]:
        """Return options to be passed to an external S3 connector library."""
        self._refetch()
        return {
            "access_key": self.access_key,
            "secret_key": self.secret_key,
            "session_token": self.session_token,
            "region": self.region,
        }

    @public
    def catalog_options(self, warehouse: str | None = None) -> dict[str, str]:
        """Return Iceberg catalog properties for committing through the Glue Data Catalog.

        The returned properties configure the Iceberg `GlueCatalog` and its
        `S3FileIO`, including the connector's S3 credentials.
        Pass these together with the `iceberg.catalog` write option (prefixed
        with `iceberg.catalog.`) to register the table in the Glue Data Catalog
        on write while the data stays on S3.

        Hopsworks routes Glue feature groups through the Glue catalog
        automatically, so passing these options manually is only needed for
        direct Spark or PyIceberg access outside the feature group APIs.

        Example:
            ```python
            connector = fs.get_data_source("glue").storage_connector
            options = {
                "iceberg.catalog": "glue_catalog",
                **{
                    f"iceberg.catalog.{k}": v
                    for k, v in connector.catalog_options().items()
                },
            }
            fg.insert(df, write_options=options)
            ```

        Parameters:
            warehouse: S3 warehouse location for the catalog; defaults to the catalog's configured location.

        Returns:
            A dictionary of Iceberg Glue catalog properties.
        """
        options = {
            "catalog-impl": self.GLUE_CATALOG_IMPL,
            "io-impl": self.GLUE_IO_IMPL,
        }
        if self._region:
            options["client.region"] = self._region
        if warehouse:
            options["warehouse"] = warehouse
        if self._access_key:
            options["s3.access-key-id"] = self._access_key
        if self._secret_key:
            options["s3.secret-access-key"] = self._secret_key
        if self._session_token:
            options["s3.session-token"] = self._session_token
        return options

    @public
    def pyiceberg_catalog_options(self, warehouse: str | None = None) -> dict[str, str]:
        """Return PyIceberg catalog properties for the Glue Data Catalog.

        PyIceberg identifies the catalog by `type` rather than by the
        implementation class used by the Iceberg Spark connector, and uses its
        own credential and region property names, so the
        [`catalog_options`][hsfs.storage_connector.GlueConnector.catalog_options]
        Spark properties cannot be reused.
        Use these when reading or writing a Glue table without Spark.

        Parameters:
            warehouse: S3 warehouse location for the catalog; defaults to the catalog's configured location.

        Returns:
            A dictionary of PyIceberg Glue catalog properties.
        """
        options = {"type": self.PYICEBERG_CATALOG_TYPE}
        if self._region:
            options["glue.region"] = self._region
            options["s3.region"] = self._region
        if warehouse:
            options["warehouse"] = warehouse
        if self._access_key:
            options["s3.access-key-id"] = self._access_key
            options["glue.access-key-id"] = self._access_key
        if self._secret_key:
            options["s3.secret-access-key"] = self._secret_key
            options["glue.secret-access-key"] = self._secret_key
        if self._session_token:
            options["s3.session-token"] = self._session_token
            options["glue.session-token"] = self._session_token
        return options


@public
class GoogleSheetsConnector(StorageConnector):
    """A Google Sheets storage connector authenticated by a GCP service-account keyfile.

    The connector stores the path to a service-account JSON key uploaded to HopsFS.
    An optional spreadsheet ID can be set at connector level; if omitted it must be provided per feature group via `DataSource.spreadsheet_id`.
    """

    type = StorageConnector.GOOGLE_SHEETS

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int,
        description: str | None = None,
        key_path: str | None = None,
        spreadsheet_id: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._key_path = key_path
        self._spreadsheet_id = spreadsheet_id

    @public
    @property
    def key_path(self) -> str | None:
        """Get or set the HopsFS path to the service-account JSON keyfile."""
        return self._key_path

    @key_path.setter
    def key_path(self, key_path: str) -> None:
        self._key_path = key_path

    @public
    @property
    def spreadsheet_id(self) -> str | None:
        """Get or set the Google Spreadsheet ID.

        Optional at connector level — can be provided per feature group via `DataSource.spreadsheet_id` instead.
        """
        return self._spreadsheet_id

    @spreadsheet_id.setter
    def spreadsheet_id(self, spreadsheet_id: str) -> None:
        self._spreadsheet_id = spreadsheet_id

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "keyPath": self._key_path,
                "spreadsheetId": self._spreadsheet_id,
            }
        )
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}


@public
class MailAccessToken:
    """A short-lived access token that reads the mailbox of a Gmail or Outlook data source.

    The backend mints it from the data source's stored credentials, which never leave Hopsworks.
    It is read-only, `gmail.readonly` for Gmail and `Mail.Read` for Outlook, and expires within an hour.
    """

    def __init__(
        self,
        access_token: str,
        expires_at: int | None = None,
        mailbox: str | None = None,
        scope: str | None = None,
        user_path: str | None = None,
        **kwargs: Any,
    ) -> None:
        self._token = access_token
        self._expires_at = expires_at
        self._mailbox = mailbox
        self._scope = scope
        self._user_path = user_path

    @public
    @property
    def token(self) -> str:
        """The bearer token, sent as `Authorization: Bearer <token>` to the Gmail API or Microsoft Graph."""
        return self._token

    @public
    @property
    def expires_at(self) -> int | None:
        """When the token expires, in epoch milliseconds."""
        return self._expires_at

    @public
    @property
    def mailbox(self) -> str | None:
        """The email address of the mailbox the token reads."""
        return self._mailbox

    @public
    @property
    def scope(self) -> str | None:
        """The OAuth scope the token was requested with."""
        return self._scope

    @public
    @property
    def user_path(self) -> str | None:
        """For Outlook, the Microsoft Graph path of the mailbox after `/v1.0/`, `users/<mailbox>`; `None` for Gmail."""
        return self._user_path

    def __repr__(self) -> str:
        return f"MailAccessToken(mailbox={self._mailbox!r}, expires_at={self._expires_at!r})"


@public
class MailSyncJobConfig:
    """The configuration of a job that copies a Gmail or Outlook data source into a feature group.

    Returned by `get_sync_job` and `list_sync_jobs` of [`GmailConnector`][hsfs.storage_connector.GmailConnector] and [`OutlookConnector`][hsfs.storage_connector.OutlookConnector].
    """

    def __init__(
        self,
        job_name: str,
        feature_group_name: str,
        path: str,
        query: str | None = None,
        labels: list[str] | None = None,
        loading_strategy: str | None = None,
        initial_value: int | None = None,
        environment_name: str | None = None,
        connector_name: str | None = None,
        mailbox: str | None = None,
        **kwargs: Any,
    ) -> None:
        self._job_name = job_name
        self._feature_group_name = feature_group_name
        self._path = path
        self._query = query or ""
        self._labels = labels or []
        self._loading_strategy = loading_strategy
        self._initial_value = initial_value
        self._environment_name = environment_name
        self._connector_name = connector_name
        self._mailbox = mailbox

    @classmethod
    def from_response_json(cls, json_dict: dict[str, Any]) -> MailSyncJobConfig:
        return cls(**humps.decamelize(json_dict))

    @public
    @property
    def job_name(self) -> str:
        """Name of the job, as listed on the Jobs page."""
        return self._job_name

    @public
    @property
    def feature_group_name(self) -> str:
        """Name of the Delta feature group, version 1, that the job upserts the emails into."""
        return self._feature_group_name

    @public
    @property
    def path(self) -> str:
        """Directory the attachments are written to, relative to the project root."""
        return self._path

    @public
    @property
    def query(self) -> str:
        """Gmail search query that selects the messages; empty for all of them, and always for Outlook."""
        return self._query

    @public
    @property
    def labels(self) -> list[str]:
        """Gmail label ids or Outlook folder ids that select the messages copied: a message in any of them is copied, and without any every message is."""
        return self._labels

    @public
    @property
    def loading_strategy(self) -> str | None:
        """`FULL_LOAD` or `INCREMENTAL_TIMESTAMP`."""
        return self._loading_strategy

    @public
    @property
    def initial_value(self) -> int | None:
        """Earliest receive time copied, in epoch milliseconds; `None` for the whole mailbox."""
        return self._initial_value

    @public
    @property
    def environment_name(self) -> str | None:
        """Python environment the job runs in."""
        return self._environment_name

    @public
    @property
    def connector_name(self) -> str | None:
        """Name of the data source the job copies."""
        return self._connector_name

    @public
    @property
    def mailbox(self) -> str | None:
        """Email address of the mailbox the job copies."""
        return self._mailbox

    def __repr__(self) -> str:
        return (
            f"MailSyncJobConfig(job_name={self._job_name!r}, "
            f"feature_group_name={self._feature_group_name!r}, path={self._path!r}, "
            f"loading_strategy={self._loading_strategy!r})"
        )


class _MailSyncMixin:
    """The sync jobs and access tokens shared by the Gmail and Outlook data sources; `_SERVICE` is the REST path segment."""

    _SERVICE: str
    _STRATEGIES = ("FULL_LOAD", "INCREMENTAL_TIMESTAMP")
    # Quartz expressions; daily runs at 00:00 UTC.
    _SCHEDULES = {"hourly": "0 0 * ? * * *", "daily": "0 0 0 * * ? *"}

    def _access_token(self) -> MailAccessToken:
        return MailAccessToken(
            **humps.decamelize(
                self._storage_connector_api._get_mail_access_token(
                    self._featurestore_id, self._name, self._SERVICE
                )
            )
        )

    def _sync(
        self,
        feature_group_name: str | None,
        attachments_path: str | None,
        query: str | None,
        labels: list[str] | None,
        loading_strategy: str,
        initial_value: str | int | datetime | date | None,
        schedule: str | None,
        job_name: str | None,
        environment: str | None,
        start: bool,
    ) -> Job:
        from hopsworks_common.core import job_api

        strategy = getattr(loading_strategy, "value", loading_strategy).upper()
        if strategy not in self._STRATEGIES:
            raise ValueError(
                f"loading_strategy must be one of {', '.join(self._STRATEGIES)}"
            )
        if schedule is not None and schedule.lower() not in self._SCHEDULES:
            raise ValueError(f"schedule must be one of {', '.join(self._SCHEDULES)}")
        name = job_name or re.sub(
            r"[^A-Za-z0-9_-]", "_", f"{self._name}_{self._SERVICE}_sync"
        )
        body = {
            "featureGroupName": feature_group_name,
            "path": attachments_path,
            "query": query or "",
            "labels": list(labels or []),
            "loadingStrategy": strategy,
            "initialValue": util._convert_event_time_to_timestamp(initial_value),
            "environmentName": environment,
        }
        self._storage_connector_api._put_sync_job(
            self._featurestore_id, self._name, self._SERVICE, name, body
        )
        job = job_api.JobApi().get(name)
        if start:
            job.run(await_termination=False)
        if schedule is not None:
            job.schedule(cron_expression=self._SCHEDULES[schedule.lower()])
        return job

    def _list_sync_jobs(self) -> list[MailSyncJobConfig]:
        return [
            MailSyncJobConfig.from_response_json(job)
            for job in self._storage_connector_api._get_sync_jobs(
                self._featurestore_id, self._name, self._SERVICE
            )
            or []
        ]

    def _get_sync_job(self, job_name: str) -> MailSyncJobConfig:
        return MailSyncJobConfig.from_response_json(
            self._storage_connector_api._get_sync_job_config(
                self._featurestore_id, self._name, self._SERVICE, job_name
            )
        )

    def _delete_sync_job(self, job_name: str) -> None:
        self._storage_connector_api._delete_sync_job_config(
            self._featurestore_id, self._name, self._SERVICE, job_name
        )


@public
class GmailConnector(_MailSyncMixin, StorageConnector):
    """A Gmail mailbox, read with credentials that stay in Hopsworks.

    The data source holds either an OAuth client with a refresh token granted by the mailbox owner, or a Google Workspace service account with domain-wide delegation that impersonates the mailbox.
    Both need the `https://www.googleapis.com/auth/gmail.readonly` scope.
    The credentials are write-only: reading the data source back returns `credentials_set` instead, and code that needs to call Gmail asks for a short-lived token with [`get_access_token`][hsfs.storage_connector.GmailConnector.get_access_token].

    Copy the mailbox into a Delta feature group with [`sync`][hsfs.storage_connector.GmailConnector.sync], which creates a job that runs on demand, hourly or daily.

    Example:
        ```python
        fs = project.get_feature_store()
        gmail = GmailConnector(
            id=None,
            name="support_inbox",
            featurestore_id=fs.id,
            mailbox="support@example.com",
            auth_type="OAUTH",
            client_id="...apps.googleusercontent.com",
            client_secret="...",
            refresh_token="...",
        )
        gmail.save()
        job = gmail.sync(schedule="hourly")
        emails = fs.get_feature_group("support_examples", version=1)
        ```
    """

    type = StorageConnector.GMAIL
    _SERVICE = "gmail"
    OAUTH = "OAUTH"
    SERVICE_ACCOUNT = "SERVICE_ACCOUNT"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        mailbox: str | None = None,
        auth_type: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
        key_path: str | None = None,
        credentials_set: bool | None = None,
        service_account_email: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._mailbox = mailbox
        self._auth_type = auth_type
        self._client_id = client_id
        self._client_secret = client_secret
        self._refresh_token = refresh_token
        self._key_path = key_path
        self._credentials_set = credentials_set
        self._service_account_email = service_account_email

    @public
    @property
    def mailbox(self) -> str | None:
        """Email address of the mailbox."""
        return self._mailbox

    @mailbox.setter
    def mailbox(self, mailbox: str) -> None:
        self._mailbox = mailbox

    @public
    @property
    def auth_type(self) -> str | None:
        """`OAUTH` or `SERVICE_ACCOUNT`."""
        return self._auth_type

    @public
    @property
    def client_id(self) -> str | None:
        """OAuth client id; `None` for a service account."""
        return self._client_id

    @public
    @property
    def credentials_set(self) -> bool | None:
        """Whether credentials are stored; the credentials themselves are never returned."""
        return self._credentials_set

    @public
    @property
    def service_account_email(self) -> str | None:
        """The service account that impersonates the mailbox; `None` for OAuth."""
        return self._service_account_email

    @public
    def set_credentials(
        self,
        auth_type: str,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
        key_path: str | None = None,
    ) -> None:
        """Replace the credentials sent by the next [`save`][hsfs.storage_connector.StorageConnector.save] or [`update`][hsfs.storage_connector.StorageConnector.update].

        Parameters:
            auth_type: `OAUTH` or `SERVICE_ACCOUNT`.
            client_id: OAuth client id.
            client_secret: OAuth client secret.
            refresh_token: OAuth refresh token granted with the `gmail.readonly` scope.
            key_path: HopsFS path of a service account's JSON key; Hopsworks stores the key's contents, so the file can be deleted afterwards.
        """
        self._auth_type = auth_type
        self._client_id = client_id
        self._client_secret = client_secret
        self._refresh_token = refresh_token
        self._key_path = key_path

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update({"mailbox": self._mailbox, "authType": self._auth_type})
        for key, value in (
            ("clientId", self._client_id),
            ("clientSecret", self._client_secret),
            ("refreshToken", self._refresh_token),
            ("keyPath", self._key_path),
        ):
            if value:
                payload[key] = value
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}

    def __repr__(self) -> str:
        return (
            f"GmailConnector(name={self._name!r}, mailbox={self._mailbox!r}, "
            f"auth_type={self._auth_type!r}, credentials_set={self._credentials_set!r})"
        )

    @public
    def get_access_token(self) -> MailAccessToken:
        """Get a short-lived, read-only Gmail access token for the mailbox.

        Use it to call the [Gmail API](https://developers.google.com/gmail/api/reference/rest) from your own code without holding the data source's credentials.
        Ask for a new token when the previous one is about to expire.

        Example:
            ```python
            import requests

            gmail = fs.get_data_source("support_inbox").storage_connector
            token = gmail.get_access_token()
            labels = requests.get(
                f"https://gmail.googleapis.com/gmail/v1/users/{token.mailbox}/labels",
                headers={"Authorization": f"Bearer {token.token}"},
            ).json()
            ```

        Returns:
            The token, its expiry and the mailbox it reads.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If Google refuses the stored credentials, for example because the refresh token was revoked.
        """
        return self._access_token()

    @public
    def get_labels(self) -> dict[str, str]:
        """Get the labels of the mailbox that a sync can select, by id.

        System labels, such as `INBOX`, `SENT`, `STARRED` and `CATEGORY_PERSONAL`, come first, then the labels the mailbox's owner created.
        Spam, trash and drafts are left out, since a sync never copies them.

        Example:
            ```python
            gmail = fs.get_data_source("support_inbox").storage_connector
            print(gmail.get_labels())  # {'INBOX': 'INBOX', 'SENT': 'SENT', ..., 'Label_12': 'receipts'}
            gmail.sync(labels=["INBOX"], schedule="hourly")
            ```

        Returns:
            The label names, keyed by the ids that [`sync`][hsfs.storage_connector.GmailConnector.sync] takes.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If Google refuses the stored credentials or Gmail cannot be reached.
        """
        return {
            label["id"]: label["name"]
            for label in self._storage_connector_api._get_gmail_labels(
                self._featurestore_id, self._name
            )
            or []
        }

    @public
    def sync(
        self,
        feature_group_name: str | None = None,
        attachments_path: str | None = None,
        query: str | None = None,
        labels: list[str] | None = None,
        loading_strategy: Literal[
            "INCREMENTAL_TIMESTAMP", "FULL_LOAD"
        ] = "INCREMENTAL_TIMESTAMP",
        initial_value: str | int | datetime | date | None = None,
        schedule: Literal["hourly", "daily"] | None = None,
        job_name: str | None = None,
        environment: str | None = None,
        start: bool = True,
    ) -> Job:
        """Copy the mailbox into a Delta feature group with a job that runs now, hourly or daily.

        The job upserts one row per email into the feature group, version 1, keyed by `message_id`, with `internal_date`, Gmail's `internalDate`, as its event time.
        The table is partitioned by `day` (`YYYY-MM-DD`) of `internal_date` in UTC.
        An hourly job adds about one Parquet file to the current day per run, and the first run after a day ends compacts that day's files into files of up to 192 MiB.
        Its columns are `message_id`, `thread_id`, `history_id`, `internal_date`, `day`, `hour`, `date_header`, `from_address`, `to_addresses`, `cc_addresses`, `bcc_addresses`, `subject`, `labels`, `snippet`, `size_estimate`, `body_text` and `attachments`.
        Attachments are written as files under `<attachments_path>/day=YYYY-MM-DD/<message_id>/<filename>`, and `attachments` lists their full `/Projects/...` paths.
        Spam, trash and drafts are not copied.

        `INCREMENTAL_TIMESTAMP` upserts the messages Gmail received since the previous run; its first run copies everything from `initial_value` on, upserting every 5000 messages as it goes.
        A scheduled run that starts while the previous one is still copying does nothing, and fails if that one has made no progress for two hours.
        A run fails after waiting an hour in total on rate limits.
        `FULL_LOAD` copies every selected message on every run, then removes the rows and attachments of the messages it did not copy.
        The copy is an archive: an incremental run does not remove messages deleted from Gmail, nor follow label changes.

        Calling `sync` again with the same `job_name` updates the job.

        Example:
            ```python
            gmail = fs.get_data_source("support_inbox").storage_connector
            job = gmail.sync(query="-category:promotions", initial_value="2026-01-01", schedule="hourly")
            emails = fs.get_feature_group("support_examples", version=1).read()
            ```

        Parameters:
            feature_group_name: Name of the feature group; defaults to the mailbox's local part and first domain label, as in `jane_doe_gmails` for `jane.doe@gmail.com`.
            attachments_path: Directory inside a dataset, relative to the project root, that attachments are written to; defaults to `Resources/gmail/<feature group name>`.
            query: Gmail search query selecting the messages, written as in the Gmail search box.
            labels: Gmail label ids selecting the messages to copy, such as `["INBOX", "SENT"]`; a message carrying any of them is copied, and without labels every message is. [`get_labels`][hsfs.storage_connector.GmailConnector.get_labels] lists the mailbox's labels.
            loading_strategy: `INCREMENTAL_TIMESTAMP` or `FULL_LOAD`.
            initial_value: Earliest receive time to copy, as a date or datetime, a date string, or epoch milliseconds.
            schedule: `hourly`, at the top of every hour, or `daily`, at 00:00 UTC; `None` leaves the job's schedule as it is.
            job_name: Name of the job; defaults to `<data source name>_gmail_sync`.
            environment: Python environment for a new job; defaults to `python-feature-pipeline`, and an update without it keeps the job's environment.
            start: Whether to start a run now, without waiting for it.

        Returns:
            The job, which can be run, scheduled and monitored like any other.

        Raises:
            ValueError: If `loading_strategy` or `schedule` is not one of the values above.
            hopsworks.client.exceptions.RestAPIError: If the backend refuses the job, for example because another sync job already writes to the feature group or the attachments path.
        """
        return self._sync(
            feature_group_name,
            attachments_path,
            query,
            labels,
            loading_strategy,
            initial_value,
            schedule,
            job_name,
            environment,
            start,
        )

    @public
    def list_sync_jobs(self) -> list[MailSyncJobConfig]:
        """List the sync jobs of this data source.

        Returns:
            One configuration per sync job.
        """
        return self._list_sync_jobs()

    @public
    def get_sync_job(self, job_name: str) -> MailSyncJobConfig:
        """Get the configuration of one sync job of this data source.

        Parameters:
            job_name: Name of the sync job.

        Returns:
            The job's configuration.
        """
        return self._get_sync_job(job_name)

    @public
    def delete_sync_job(self, job_name: str) -> None:
        """Delete a sync job of this data source, with its schedule; the copied emails stay.

        Parameters:
            job_name: Name of the sync job.
        """
        self._delete_sync_job(job_name)


@public
class OutlookConnector(_MailSyncMixin, StorageConnector):
    """An Outlook mailbox, on Outlook.com or Microsoft 365, read through Microsoft Graph with credentials that stay in Hopsworks.

    The data source holds an app registration in Microsoft Entra ID with either:

    - `OAUTH`: a refresh token granted by the mailbox's owner with the delegated `Mail.Read` and `offline_access` permissions, for the owner's own mailbox, personal or work;
    - `CLIENT_CREDENTIALS`: a client secret with the application permission `Mail.Read`, granted by a tenant admin, for any mailbox of the tenant the admin allows.

    The credentials are write-only: reading the data source back returns `credentials_set` instead, and code that needs to call Graph asks for a short-lived token with [`get_access_token`][hsfs.storage_connector.OutlookConnector.get_access_token].
    Microsoft replaces a refresh token each time it is used, and Hopsworks stores the new one, so a data source that syncs at least every 90 days keeps working.

    Copy the mailbox into a Delta feature group with [`sync`][hsfs.storage_connector.OutlookConnector.sync], which creates a job that runs on demand, hourly or daily.

    Example:
        ```python
        fs = project.get_feature_store()
        outlook = OutlookConnector(
            id=None,
            name="support_outlook",
            featurestore_id=fs.id,
            mailbox="support@contoso.com",
            auth_type="CLIENT_CREDENTIALS",
            tenant_id="contoso.onmicrosoft.com",
            client_id="00000000-0000-0000-0000-000000000000",
            client_secret="...",
        )
        outlook.save()
        job = outlook.sync(schedule="hourly")
        emails = fs.get_feature_group("support_contosos", version=1)
        ```
    """

    type = StorageConnector.OUTLOOK
    _SERVICE = "outlook"
    OAUTH = "OAUTH"
    CLIENT_CREDENTIALS = "CLIENT_CREDENTIALS"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        mailbox: str | None = None,
        auth_type: str | None = None,
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
        credentials_set: bool | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._mailbox = mailbox
        self._auth_type = auth_type
        self._tenant_id = tenant_id
        self._client_id = client_id
        self._client_secret = client_secret
        self._refresh_token = refresh_token
        self._credentials_set = credentials_set

    @public
    @property
    def mailbox(self) -> str | None:
        """Email address of the mailbox."""
        return self._mailbox

    @mailbox.setter
    def mailbox(self, mailbox: str) -> None:
        self._mailbox = mailbox

    @public
    @property
    def auth_type(self) -> str | None:
        """`OAUTH` or `CLIENT_CREDENTIALS`."""
        return self._auth_type

    @public
    @property
    def tenant_id(self) -> str | None:
        """Microsoft Entra tenant: its id or domain, or `common`, `consumers` or `organizations` for a delegated token."""
        return self._tenant_id

    @public
    @property
    def client_id(self) -> str | None:
        """Application (client) id of the app registration."""
        return self._client_id

    @public
    @property
    def credentials_set(self) -> bool | None:
        """Whether credentials are stored; the credentials themselves are never returned."""
        return self._credentials_set

    @public
    def set_credentials(
        self,
        auth_type: str,
        client_id: str,
        tenant_id: str | None = None,
        client_secret: str | None = None,
        refresh_token: str | None = None,
    ) -> None:
        """Replace the credentials sent by the next [`save`][hsfs.storage_connector.StorageConnector.save] or [`update`][hsfs.storage_connector.StorageConnector.update].

        Parameters:
            auth_type: `OAUTH` or `CLIENT_CREDENTIALS`.
            client_id: Application (client) id.
            tenant_id: Tenant id or domain; defaults to `common` for `OAUTH`, and `CLIENT_CREDENTIALS` needs the mailbox's tenant.
            client_secret: Client secret; required for `CLIENT_CREDENTIALS`, and for `OAUTH` unless the app is a public client.
            refresh_token: For `OAUTH`, a refresh token granted with `Mail.Read offline_access`.
        """
        self._auth_type = auth_type
        self._client_id = client_id
        self._tenant_id = tenant_id
        self._client_secret = client_secret
        self._refresh_token = refresh_token

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update({"mailbox": self._mailbox, "authType": self._auth_type})
        for key, value in (
            ("tenantId", self._tenant_id),
            ("clientId", self._client_id),
            ("clientSecret", self._client_secret),
            ("refreshToken", self._refresh_token),
        ):
            if value:
                payload[key] = value
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}

    def __repr__(self) -> str:
        return (
            f"OutlookConnector(name={self._name!r}, mailbox={self._mailbox!r}, "
            f"auth_type={self._auth_type!r}, credentials_set={self._credentials_set!r})"
        )

    @public
    def get_access_token(self) -> MailAccessToken:
        """Get a short-lived, read-only Microsoft Graph access token for the mailbox.

        Use it to call [Microsoft Graph](https://learn.microsoft.com/graph/api/resources/mail-api-overview) from your own code without holding the data source's credentials.
        Ask for a new token when the previous one is about to expire.

        Example:
            ```python
            import requests

            outlook = fs.get_data_source("support_outlook").storage_connector
            token = outlook.get_access_token()
            inbox = requests.get(
                f"https://graph.microsoft.com/v1.0/{token.user_path}/mailFolders/inbox",
                headers={"Authorization": f"Bearer {token.token}"},
            ).json()
            ```

        Returns:
            The token, its expiry, the mailbox it reads and the Graph path of that mailbox.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If Microsoft refuses the stored credentials, for example because the refresh token expired or was revoked.
        """
        return self._access_token()

    @public
    def get_folders(self) -> dict[str, str]:
        """Get the mail folders of the mailbox that a sync can select, by id.

        Example:
            ```python
            outlook = fs.get_data_source("support_outlook").storage_connector
            folders = outlook.get_folders()  # {'AAMk...': 'Inbox', 'AAMl...': 'Inbox/Projects', ...}
            inbox = [i for i, path in folders.items() if path == "Inbox"]
            outlook.sync(folders=inbox, schedule="hourly")
            ```

        Returns:
            The folder paths, such as `Inbox/Projects`, keyed by the ids that [`sync`][hsfs.storage_connector.OutlookConnector.sync] takes.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If Microsoft refuses the stored credentials or Graph cannot be reached.
        """
        return {
            folder["id"]: folder.get("path") or folder["name"]
            for folder in self._storage_connector_api._get_outlook_folders(
                self._featurestore_id, self._name
            )
            or []
        }

    @public
    def sync(
        self,
        feature_group_name: str | None = None,
        attachments_path: str | None = None,
        folders: list[str] | None = None,
        loading_strategy: Literal[
            "INCREMENTAL_TIMESTAMP", "FULL_LOAD"
        ] = "INCREMENTAL_TIMESTAMP",
        initial_value: str | int | datetime | date | None = None,
        schedule: Literal["hourly", "daily"] | None = None,
        job_name: str | None = None,
        environment: str | None = None,
        start: bool = True,
    ) -> Job:
        """Copy the mailbox into a Delta feature group with a job that runs now, hourly or daily.

        The job upserts one row per email into the feature group, version 1, keyed by `message_id`, the message's immutable Graph id, with `internal_date`, its `receivedDateTime`, as the event time.
        The feature group has the columns of a Gmail data source's, so the same queries search both.
        `labels` holds the path of the message's folder, such as `Inbox/Projects`, then its categories; `thread_id` is the conversation id and `snippet` the body preview.
        The table is partitioned by `day` (`YYYY-MM-DD`) of `internal_date` in UTC.
        An hourly job adds about one Parquet file to the current day per run, and the first run after a day ends compacts that day's files into files of up to 192 MiB.
        Attachments are written as files under `<attachments_path>/day=YYYY-MM-DD/<message_id>/<filename>`, and `attachments` lists their full `/Projects/...` paths.
        Drafts are never copied, and without `folders` neither are Deleted Items, Junk Email and Outbox, nor the folders below them, such as a folder deleted in Outlook.

        `INCREMENTAL_TIMESTAMP` upserts the messages received since the previous run; its first run copies everything from `initial_value` on, upserting every 5000 messages as it goes.
        A scheduled run that starts while the previous one is still copying does nothing, and fails if that one has made no progress for two hours.
        A run fails after waiting an hour in total on rate limits.
        `FULL_LOAD` copies every selected message on every run, then removes the rows and attachments of the messages it did not copy.
        The copy is an archive: an incremental run does not remove messages deleted from Outlook, nor follow moves between folders.

        Calling `sync` again with the same `job_name` updates the job.

        Example:
            ```python
            outlook = fs.get_data_source("support_outlook").storage_connector
            job = outlook.sync(initial_value="2026-01-01", schedule="hourly")
            emails = fs.get_feature_group("support_contosos", version=1).read()
            ```

        Parameters:
            feature_group_name: Name of the feature group; defaults to the mailbox's local part and first domain label, as in `jane_doe_outlooks` for `jane.doe@outlook.com`.
            attachments_path: Directory inside a dataset, relative to the project root, that attachments are written to; defaults to `Resources/outlook/<feature group name>`.
            folders: Folder ids selecting the messages to copy; a message in any of them is copied. [`get_folders`][hsfs.storage_connector.OutlookConnector.get_folders] lists the mailbox's folders. A chosen folder's subfolders are not included unless chosen too.
            loading_strategy: `INCREMENTAL_TIMESTAMP` or `FULL_LOAD`.
            initial_value: Earliest receive time to copy, as a date or datetime, a date string, or epoch milliseconds.
            schedule: `hourly`, at the top of every hour, or `daily`, at 00:00 UTC; `None` leaves the job's schedule as it is.
            job_name: Name of the job; defaults to `<data source name>_outlook_sync`.
            environment: Python environment for a new job; defaults to `python-feature-pipeline`, and an update without it keeps the job's environment.
            start: Whether to start a run now, without waiting for it.

        Returns:
            The job, which can be run, scheduled and monitored like any other.

        Raises:
            ValueError: If `loading_strategy` or `schedule` is not one of the values above.
            hopsworks.client.exceptions.RestAPIError: If the backend refuses the job, for example because another sync job already writes to the feature group or the attachments path.
        """
        return self._sync(
            feature_group_name,
            attachments_path,
            None,
            folders,
            loading_strategy,
            initial_value,
            schedule,
            job_name,
            environment,
            start,
        )

    @public
    def list_sync_jobs(self) -> list[MailSyncJobConfig]:
        """List the sync jobs of this data source.

        Returns:
            One configuration per sync job.
        """
        return self._list_sync_jobs()

    @public
    def get_sync_job(self, job_name: str) -> MailSyncJobConfig:
        """Get the configuration of one sync job of this data source.

        Parameters:
            job_name: Name of the sync job.

        Returns:
            The job's configuration.
        """
        return self._get_sync_job(job_name)

    @public
    def delete_sync_job(self, job_name: str) -> None:
        """Delete a sync job of this data source, with its schedule; the copied emails stay.

        Parameters:
            job_name: Name of the sync job.
        """
        self._delete_sync_job(job_name)


@public
class ConfluenceSyncJobConfig:
    """The configuration of a job that copies Confluence spaces into a feature group.

    Returned by `get_sync_job` and `list_sync_jobs` of [`ConfluenceConnector`][hsfs.storage_connector.ConfluenceConnector].
    """

    def __init__(
        self,
        job_name: str,
        feature_group_name: str,
        path: str,
        spaces: list[str] | None = None,
        include_blog_posts: bool = True,
        include_attachments: bool = True,
        sync_mode: str | None = None,
        full_refresh_days: int | None = None,
        environment_name: str | None = None,
        connector_name: str | None = None,
        **kwargs: Any,
    ) -> None:
        self._job_name = job_name
        self._feature_group_name = feature_group_name
        self._path = path
        self._spaces = spaces or []
        self._include_blog_posts = include_blog_posts
        self._include_attachments = include_attachments
        self._sync_mode = sync_mode
        self._full_refresh_days = full_refresh_days
        self._environment_name = environment_name
        self._connector_name = connector_name

    @classmethod
    def from_response_json(cls, json_dict: dict[str, Any]) -> ConfluenceSyncJobConfig:
        return cls(**humps.decamelize(json_dict))

    @public
    @property
    def job_name(self) -> str:
        """Name of the job, as listed on the Jobs page."""
        return self._job_name

    @public
    @property
    def feature_group_name(self) -> str:
        """Name of the Delta feature group, version 1, that the job mirrors the pages into; fixed when the job is created."""
        return self._feature_group_name

    @public
    @property
    def path(self) -> str:
        """Directory the attachments are written to, relative to the project root; fixed when the job is created."""
        return self._path

    @public
    @property
    def spaces(self) -> list[str]:
        """Keys of the spaces the job copies."""
        return self._spaces

    @public
    @property
    def include_blog_posts(self) -> bool:
        """Whether blog posts are copied along with pages."""
        return self._include_blog_posts

    @public
    @property
    def include_attachments(self) -> bool:
        """Whether attachments are written as files."""
        return self._include_attachments

    @public
    @property
    def sync_mode(self) -> str | None:
        """`INCREMENTAL` or `FULL_LOAD`."""
        return self._sync_mode

    @public
    @property
    def full_refresh_days(self) -> int | None:
        """Days after which an incremental run fetches every page again, to pick up label and attachment changes."""
        return self._full_refresh_days

    @public
    @property
    def environment_name(self) -> str | None:
        """Python environment the job runs in."""
        return self._environment_name

    @public
    @property
    def connector_name(self) -> str | None:
        """Name of the data source the job copies."""
        return self._connector_name

    def __repr__(self) -> str:
        return (
            f"ConfluenceSyncJobConfig(job_name={self._job_name!r}, "
            f"feature_group_name={self._feature_group_name!r}, spaces={self._spaces!r}, "
            f"sync_mode={self._sync_mode!r})"
        )


@public
class ConfluenceConnector(StorageConnector):
    """A Confluence Cloud site or Confluence Data Center server, read with a token that stays in Hopsworks.

    Confluence Cloud takes the email address of an account and an API token of it: an account's own token, or a scoped token of a service account.
    It also takes an Atlassian service account's OAuth 2.0 credential, with `auth_method="SERVICE_ACCOUNT_OAUTH"`, a client ID and a client secret: Hopsworks mints an hour-long token from them for every access, and the secret stays in Hopsworks.
    Confluence Data Center 7.9 or later takes a personal access token.
    The token and client secret are write-only: reading the data source back returns `credentials_set` instead, and an update without one keeps the stored one while the deployment, URL, username, method and client ID stay the same.

    Mirror spaces into a Delta feature group with [`sync`][hsfs.storage_connector.ConfluenceConnector.sync], which creates a job that runs on demand, hourly or daily.
    Everyone who can read that feature group or the attachments directory reads every page and attachment the token could read, whatever page restrictions apply in Confluence.

    Example:
        ```python
        fs = project.get_feature_store()
        confluence = ConfluenceConnector(
            id=None,
            name="eng_wiki",
            featurestore_id=fs.id,
            deployment="CLOUD",
            base_url="https://example.atlassian.net",
            username="sync@example.com",
            token="...",
        )
        confluence.save()
        job = confluence.sync(spaces=["ENG", "OPS"], schedule="daily")
        pages = fs.get_feature_group("eng_wiki_pages", version=1)
        ```
    """

    type = StorageConnector.CONFLUENCE
    CLOUD = "CLOUD"
    DATA_CENTER = "DATA_CENTER"
    _SERVICE = "confluence"
    _SYNC_MODES = ("INCREMENTAL", "FULL_LOAD")
    _MAX_SPACES = 50
    # Quartz expressions; daily runs at 00:00 UTC.
    _SCHEDULES = {"hourly": "0 0 * ? * * *", "daily": "0 0 0 * * ? *"}

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        deployment: str | None = None,
        base_url: str | None = None,
        username: str | None = None,
        token: str | None = None,
        cloud_id: str | None = None,
        credentials_set: bool = False,
        auth_method: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._deployment = deployment
        self._base_url = base_url
        self._username = username
        self._token = token
        self._cloud_id = cloud_id
        self._credentials_set = credentials_set
        self._auth_method = auth_method
        self._client_id = client_id
        self._client_secret = client_secret

    @public
    @property
    def deployment(self) -> str | None:
        """`CLOUD` or `DATA_CENTER`."""
        return self._deployment

    @public
    @property
    def base_url(self) -> str | None:
        """URL of the site, such as `https://example.atlassian.net`, or of the Data Center server including its context path."""
        return self._base_url

    @public
    @property
    def username(self) -> str | None:
        """Email address of the Cloud account the token belongs to; `None` for Data Center."""
        return self._username

    @public
    @property
    def cloud_id(self) -> str | None:
        """Id of the Cloud site, or `None`.

        Hopsworks records it only when the site refused the token and Hopsworks went through Atlassian's API gateway instead, which scoped and service-account tokens need.
        """
        return self._cloud_id

    @public
    @property
    def credentials_set(self) -> bool:
        """Whether a token or client secret is stored; neither is ever returned."""
        return self._credentials_set

    @public
    @property
    def auth_method(self) -> str | None:
        """`API_TOKEN`, the default, or `SERVICE_ACCOUNT_OAUTH` for an Atlassian service account's OAuth 2.0 credential on Cloud."""
        return self._auth_method

    @public
    @property
    def client_id(self) -> str | None:
        """Client ID of the service account's OAuth 2.0 credential."""
        return self._client_id

    @public
    def set_credentials(self, token: str) -> None:
        """Replace the token, or with `SERVICE_ACCOUNT_OAUTH` the client secret, sent by the next [`save`][hsfs.storage_connector.StorageConnector.save] or [`update`][hsfs.storage_connector.StorageConnector.update].

        Parameters:
            token: API token for Cloud, personal access token for Data Center, or the service account credential's client secret.
        """
        if self._auth_method == "SERVICE_ACCOUNT_OAUTH":
            self._client_secret = token
        else:
            self._token = token

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "deployment": self._deployment,
                "baseUrl": self._base_url,
                "username": self._username,
            }
        )
        if self._auth_method:
            payload["authMethod"] = self._auth_method
        if self._client_id:
            payload["clientId"] = self._client_id
        if self._token:
            payload["token"] = self._token
        if self._client_secret:
            payload["clientSecret"] = self._client_secret
        return payload

    def spark_options(self) -> dict[str, Any]:
        return {}

    def __repr__(self) -> str:
        return (
            f"ConfluenceConnector(name={self._name!r}, deployment={self._deployment!r}, "
            f"base_url={self._base_url!r}, credentials_set={self._credentials_set!r})"
        )

    def _access(self) -> dict[str, Any]:
        """The Authorization header and API base URL a sync job reads Confluence with; only data source editors of the feature store's own project get them."""
        return self._storage_connector_api._get_confluence_access(
            self._featurestore_id, self._name
        )

    @public
    def get_spaces(self, key: str | None = None) -> list[dict[str, Any]]:
        """Get the spaces the token can read, which a sync can select: team spaces, then personal ones.

        Example:
            ```python
            confluence = fs.get_data_source("eng_wiki").storage_connector
            [space["key"] for space in confluence.get_spaces()]  # ['ENG', 'OPS', '~5ead126e...']
            ```

        Parameters:
            key: A space key, to check that one space can be read; without it, every space is listed.

        Returns:
            One dictionary per space, with its `id`, `key`, `name` and `type`.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If Confluence refuses the stored token or cannot be reached.
            hopsworks.client.exceptions.DataSourceException: If the server returns a cursor it returned before, which would list the same spaces forever.
        """
        spaces: list[dict[str, Any]] = []
        cursor = None
        seen: set[str] = set()
        while True:
            page = self._storage_connector_api._get_confluence_spaces(
                self._featurestore_id, self._name, key, cursor
            )
            spaces.extend(page.get("items") or [])
            cursor = page.get("next")
            if not cursor:
                return spaces
            if cursor in seen:
                raise DataSourceException(
                    f"Listing the spaces of {self._name} returned a cursor it had returned before; try again later"
                )
            seen.add(cursor)

    @public
    def sync(
        self,
        spaces: str | list[str],
        feature_group_name: str | None = None,
        attachments_path: str | None = None,
        include_blog_posts: bool = True,
        include_attachments: bool = True,
        sync_mode: Literal["INCREMENTAL", "FULL_LOAD"] = "INCREMENTAL",
        full_refresh_days: int = 7,
        schedule: Literal["hourly", "daily"] | None = None,
        job_name: str | None = None,
        environment: str | None = None,
        start: bool = True,
    ) -> Job:
        """Mirror the pages and blog posts of Confluence spaces into a Delta feature group with a job that runs now, hourly or daily.

        The job upserts one row per page or blog post into the feature group, version 1, keyed by `page_id`, with `created_at` as the event time and no partitions.
        A row holds the page's space, title, place in the page tree (`ancestor_ids`, `ancestor_titles`), labels, authors, version, timestamps, link (`web_url`), the body as Markdown (`body`) and in Confluence's storage format (`body_storage`).
        Attachments are written as files under `<attachments_path>/<page_id>/<attachment_id>/<version>/<filename>`, and `attachments` lists their full `/Projects/...` paths; a file over 512 MiB is left out and counted in `attachments_skipped`.

        The feature group mirrors what the token can read in the spaces at the last successful run.
        Every run lists all pages of the spaces, copies the new and changed ones, and removes the rows and files of pages deleted, archived, restricted away from the token or moved out of the spaces.
        A run that cannot list a space, or every page of one, removes nothing and fails, naming the space; the rows already copied stay until the space is removed from the job.
        `INCREMENTAL` copies pages whose version changed; a change of labels or attachments alone does not change a page's version, so an incremental run fetches every page again once the last full fetch is older than `full_refresh_days`, or after the job's spaces or options change.
        `FULL_LOAD` fetches every page on every run.
        A scheduled run that starts while the previous one is still copying does nothing.

        Calling `sync` again with the same `job_name` updates the job; its feature group and attachments path cannot change.

        Example:
            ```python
            confluence = fs.get_data_source("eng_wiki").storage_connector
            job = confluence.sync(spaces=["ENG"], schedule="daily")
            pages = fs.get_feature_group("eng_wiki_pages", version=1).read()
            ```

        Parameters:
            spaces: Key of a space, or keys of up to 50 spaces; [`get_spaces`][hsfs.storage_connector.ConfluenceConnector.get_spaces] lists them.
            feature_group_name: Name of the feature group; defaults to `<data source name>_pages`.
            attachments_path: Directory inside a dataset, relative to the project root, that attachments are written to; defaults to `Resources/confluence/<feature group name>`.
            include_blog_posts: Whether to copy the spaces' blog posts as well as their pages.
            include_attachments: Whether to write attachments as files.
            sync_mode: `INCREMENTAL` or `FULL_LOAD`.
            full_refresh_days: Days, from 1 to 90, after which an incremental run fetches every page again.
            schedule: `hourly`, at the top of every hour, or `daily`, at 00:00 UTC; `None` leaves the job's schedule as it is.
            job_name: Name of the job; defaults to `<data source name>_confluence_sync`.
            environment: Python environment for a new job; defaults to `python-feature-pipeline`, and an update without it keeps the job's environment.
            start: Whether to start a run now, without waiting for it.

        Returns:
            The job, which can be run, scheduled and monitored like any other.

        Raises:
            ValueError: If `spaces` is empty or holds more than 50 keys, or `sync_mode` or `schedule` is not one of the values above.
            hopsworks.client.exceptions.RestAPIError: If the backend refuses the job, for example because another sync job already writes to the feature group or the attachments path.
        """
        from hopsworks_common.core import job_api

        keys = [spaces] if isinstance(spaces, str) else list(spaces or [])
        if not keys or len(keys) > self._MAX_SPACES:
            raise ValueError(
                f"spaces must hold between 1 and {self._MAX_SPACES} space keys"
            )
        mode = getattr(sync_mode, "value", sync_mode).upper()
        if mode not in self._SYNC_MODES:
            raise ValueError(f"sync_mode must be one of {', '.join(self._SYNC_MODES)}")
        if schedule is not None and schedule.lower() not in self._SCHEDULES:
            raise ValueError(f"schedule must be one of {', '.join(self._SCHEDULES)}")
        name = job_name or re.sub(
            r"[^A-Za-z0-9_-]", "_", f"{self._name}_{self._SERVICE}_sync"
        )
        body = {
            "featureGroupName": feature_group_name,
            "path": attachments_path,
            "spaces": keys,
            "includeBlogPosts": include_blog_posts,
            "includeAttachments": include_attachments,
            "syncMode": mode,
            "fullRefreshDays": full_refresh_days,
            "environmentName": environment,
        }
        self._storage_connector_api._put_sync_job(
            self._featurestore_id, self._name, self._SERVICE, name, body
        )
        job = job_api.JobApi().get(name)
        if start:
            job.run(await_termination=False)
        if schedule is not None:
            job.schedule(cron_expression=self._SCHEDULES[schedule.lower()])
        return job

    @public
    def list_sync_jobs(self) -> list[ConfluenceSyncJobConfig]:
        """List the sync jobs of this data source.

        Returns:
            One configuration per sync job.
        """
        return [
            ConfluenceSyncJobConfig.from_response_json(job)
            for job in self._storage_connector_api._get_sync_jobs(
                self._featurestore_id, self._name, self._SERVICE
            )
            or []
        ]

    @public
    def get_sync_job(self, job_name: str) -> ConfluenceSyncJobConfig:
        """Get the configuration of one sync job of this data source.

        Parameters:
            job_name: Name of the sync job.

        Returns:
            The job's configuration.
        """
        return ConfluenceSyncJobConfig.from_response_json(
            self._storage_connector_api._get_sync_job_config(
                self._featurestore_id, self._name, self._SERVICE, job_name
            )
        )

    @public
    def delete_sync_job(self, job_name: str) -> None:
        """Delete a sync job of this data source, with its schedule; the copied pages and files stay.

        Parameters:
            job_name: Name of the sync job.
        """
        self._storage_connector_api._delete_sync_job_config(
            self._featurestore_id, self._name, self._SERVICE, job_name
        )


@public
class SftpConnector(StorageConnector):
    """An SFTP server, reached with a password or a private key that stay in Hopsworks.

    The data source backs files ingestion only: [`ingest_files`][hsfs.storage_connector.StorageConnector.ingest_files] copies the files under a prefix of `path` into a dataset.
    It holds no tables, so it cannot be read through Spark, mounted as a feature group or used as a DLT table source.
    The credentials are write-only: reading the data source back returns `credentials_set` instead of the password, private key or passphrase, and an update without them keeps the stored ones.

    Example:
        ```python
        fs = project.get_feature_store()
        sftp = SftpConnector(
            id=None,
            name="partner_drop",
            featurestore_id=fs.id,
            host="sftp.example.com",
            username="hopsworks",
            path="/outgoing",
            private_key=open("id_ed25519").read(),
        )
        sftp.save()
        job = sftp.ingest_files(dataset="partner_drop", prefix="2026/")
        ```
    """

    type = StorageConnector.SFTP
    PASSWORD = "PASSWORD"
    PRIVATE_KEY = "PRIVATE_KEY"

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        host: str | None = None,
        port: int = 22,
        username: str | None = None,
        path: str = "/",
        auth_type: str | None = None,
        password: str | None = None,
        private_key: str | None = None,
        passphrase: str | None = None,
        credentials_set: bool | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._host = host
        self._port = port
        self._username = username
        self._path = path
        if password or private_key or passphrase:
            self._check_credentials(password, private_key, passphrase)
        self._password = password
        self._private_key = private_key
        self._passphrase = passphrase
        self._credentials_set = credentials_set
        self._auth_type = auth_type or self._inferred_auth_type()

    @staticmethod
    def _check_credentials(
        password: str | None, private_key: str | None, passphrase: str | None
    ) -> None:
        if bool(password) == bool(private_key):
            raise ValueError("Give exactly one of password and private_key.")
        if passphrase and not private_key:
            raise ValueError("A passphrase needs a private_key.")

    def _inferred_auth_type(self) -> str | None:
        if self._private_key:
            return self.PRIVATE_KEY
        if self._password:
            return self.PASSWORD
        return None

    @public
    @property
    def host(self) -> str | None:
        """Host name or IP address of the server, without a scheme or a path."""
        return self._host

    @host.setter
    def host(self, host: str) -> None:
        self._host = host

    @public
    @property
    def port(self) -> int:
        """TCP port of the server."""
        return self._port

    @port.setter
    def port(self, port: int) -> None:
        self._port = port

    @public
    @property
    def username(self) -> str | None:
        """User the job logs in as."""
        return self._username

    @username.setter
    def username(self, username: str) -> None:
        self._username = username

    @public
    @property
    def path(self) -> str:
        """Absolute root path on the server; the `prefix` of a files ingestion job is relative to it."""
        return self._path

    @path.setter
    def path(self, path: str) -> None:
        self._path = path

    @public
    @property
    def auth_type(self) -> str | None:
        """`PASSWORD` or `PRIVATE_KEY`; derived from the credential given when not set."""
        return self._auth_type

    @public
    @property
    def credentials_set(self) -> bool | None:
        """Whether a password or a private key is stored; the credentials themselves are never returned."""
        return self._credentials_set

    @public
    def set_credentials(
        self,
        password: str | None = None,
        private_key: str | None = None,
        passphrase: str | None = None,
    ) -> None:
        """Replace the credentials sent by the next [`save`][hsfs.storage_connector.StorageConnector.save] or [`update`][hsfs.storage_connector.StorageConnector.update].

        Exactly one of `password` and `private_key` is given; it also sets `auth_type`.

        Parameters:
            password: Password of the user, for `PASSWORD` authentication.
            private_key: PEM-encoded private key of the user, for `PRIVATE_KEY` authentication.
            passphrase: Passphrase of an encrypted private key.

        Raises:
            ValueError: If both or neither of `password` and `private_key` are given, or a passphrase comes without a private key.
        """
        self._check_credentials(password, private_key, passphrase)
        self._password = password
        self._private_key = private_key
        self._passphrase = passphrase
        self._auth_type = self._inferred_auth_type()

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "host": self._host,
                "port": self._port,
                "username": self._username,
                "path": self._path,
                "authType": self._auth_type,
            }
        )
        if self._credentials_set is not None:
            payload["credentialsSet"] = self._credentials_set
        for key, value in (
            ("password", self._password),
            ("privateKey", self._private_key),
            ("passphrase", self._passphrase),
        ):
            if value:
                payload[key] = value
        return payload

    def spark_options(self) -> dict[str, Any]:
        """Not supported: an SFTP data source is not read through Spark.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "SFTP data sources copy files into a dataset with ingest_files(); they are not read through Spark."
        )

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Not supported: an SFTP data source is not read through Spark.

        Parameters:
            path: Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "SFTP data sources copy files into a dataset with ingest_files(); they are not read through Spark."
        )

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Not supported: copy the files into a dataset with `ingest_files()` and read them there.

        Parameters:
            query: Not used.
            data_format: Not used.
            options: Not used.
            path: Not used.
            dataframe_type: Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "SFTP data sources copy files into a dataset; use ingest_files() and read the files from the dataset."
        )

    def __repr__(self) -> str:
        return (
            f"SftpConnector(name={self._name!r}, host={self._host!r}, port={self._port!r}, "
            f"username={self._username!r}, path={self._path!r}, auth_type={self._auth_type!r}, "
            f"credentials_set={self._credentials_set!r})"
        )


@public
class GoogleDriveConnector(StorageConnector):
    """A Google Drive folder, read with a service account whose key is stored in the project.

    The data source backs files ingestion only: [`ingest_files`][hsfs.storage_connector.StorageConnector.ingest_files] copies the files under a prefix of the folder into a dataset.
    It holds no tables, so it cannot be read through Spark, mounted as a feature group or used as a DLT table source.
    `key_path` is the HopsFS path of the service account's JSON key, uploaded to the project beforehand as for a GCS data source, e.g. `/Projects/<project>/Resources/key.json`; Hopsworks deletes the key with the data source.
    The folder, or the shared drive it lives in, must be shared with the service account, whose address is returned as `service_account_email`.

    Example:
        ```python
        fs = project.get_feature_store()
        drive = GoogleDriveConnector(
            id=None,
            name="shared_docs",
            featurestore_id=fs.id,
            key_path="/Projects/my_project/Resources/drive-sa.json",
            folder_id="1AbCdEfGhIjKlMnOpQrStUvWxYz",
            folder_name="Handbook",
        )
        drive.save()
        job = drive.ingest_files(dataset="shared_docs", include=["**/*.pdf"])
        ```
    """

    type = StorageConnector.GOOGLE_DRIVE

    def __init__(
        self,
        id: int | None,
        name: str,
        featurestore_id: int | None,
        description: str | None = None,
        key_path: str | None = None,
        folder_id: str | None = None,
        folder_name: str | None = None,
        service_account_email: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(id, name, description, featurestore_id)
        self._key_path = key_path
        self._folder_id = folder_id
        self._folder_name = folder_name
        self._service_account_email = service_account_email

    @public
    @property
    def key_path(self) -> str | None:
        """HopsFS path of the service account's JSON key, inside the project."""
        return self._key_path

    @key_path.setter
    def key_path(self, key_path: str) -> None:
        self._key_path = key_path

    @public
    @property
    def folder_id(self) -> str | None:
        """ID of the Drive folder the files are read from, the last part of its URL in Drive."""
        return self._folder_id

    @folder_id.setter
    def folder_id(self, folder_id: str) -> None:
        self._folder_id = folder_id

    @public
    @property
    def folder_name(self) -> str | None:
        """Display name of the folder, for people; the folder is found by `folder_id`."""
        return self._folder_name

    @folder_name.setter
    def folder_name(self, folder_name: str | None) -> None:
        self._folder_name = folder_name

    @public
    @property
    def service_account_email(self) -> str | None:
        """Address of the service account the key belongs to, to share the folder with; read from the key by the backend."""
        return self._service_account_email

    def to_dict(self) -> dict[str, Any]:
        payload = super().to_dict()
        payload.update(
            {
                "keyPath": self._key_path,
                "folderId": self._folder_id,
                "folderName": self._folder_name,
            }
        )
        if self._service_account_email is not None:
            payload["serviceAccountEmail"] = self._service_account_email
        return payload

    def spark_options(self) -> dict[str, Any]:
        """Not supported: a Google Drive data source is not read through Spark.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "Google Drive data sources copy files into a dataset with ingest_files(); they are not read through Spark."
        )

    @public
    def prepare_spark(self, path: str | None = None) -> str | None:
        """Not supported: a Google Drive data source is not read through Spark.

        Parameters:
            path: Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "Google Drive data sources copy files into a dataset with ingest_files(); they are not read through Spark."
        )

    @public
    def read(
        self,
        query: str | None = None,
        data_format: str | None = None,
        options: dict[str, Any] | None = None,
        path: str | None = None,
        dataframe_type: Literal[
            "default", "spark", "pandas", "polars", "numpy", "python"
        ] = "default",
    ) -> (
        TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
        | pd.DataFrame
        | np.ndarray
        | pl.DataFrame
    ):
        """Not supported: copy the files into a dataset with `ingest_files()` and read them there.

        Parameters:
            query: Not used.
            data_format: Not used.
            options: Not used.
            path: Not used.
            dataframe_type: Not used.

        Raises:
            NotImplementedError: Always.
        """
        raise NotImplementedError(
            "Google Drive data sources copy files into a dataset; use ingest_files() and read the files from the dataset."
        )

    def __repr__(self) -> str:
        return (
            f"GoogleDriveConnector(name={self._name!r}, folder_id={self._folder_id!r}, "
            f"folder_name={self._folder_name!r}, key_path={self._key_path!r}, "
            f"service_account_email={self._service_account_email!r})"
        )
