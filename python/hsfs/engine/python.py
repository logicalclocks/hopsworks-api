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

import itertools
import json
import logging
import math
import numbers
import os
import random
import re
import uuid
import warnings
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
)

from hopsworks_common import constants
from hsfs.core.type_systems import (
    _cast_column_to_offline_type,
    _cast_column_to_online_type,
)


if TYPE_CHECKING:
    from collections.abc import Iterator

    import great_expectations
    from hsfs.constructor.filter import Filter, Logic
    from hsfs.training_dataset import TrainingDataset

import boto3
import hsfs
import pandas as pd
import pyarrow as pa
from botocore.config import Config as BotocoreConfig
from botocore.response import StreamingBody
from hopsworks_common import client, execution
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core import inode
from hopsworks_common.core.constants import HAS_POLARS, polars_not_installed_message
from hopsworks_common.core.type_systems import (
    _convert_offline_type_to_pyarrow_type,
    _create_extended_type,
)
from hopsworks_common.decorators import _uses_great_expectations, _uses_polars
from hopsworks_common.util import _generate_fully_qualified_feature_name
from hsfs import (
    feature,
    feature_view,
    util,
)
from hsfs import feature_group as fg_mod
from hsfs import storage_connector as sc
from hsfs.constructor import query
from hsfs.constructor.fs_query import FsQuery
from hsfs.core import (
    arrow_udf,
    dataset_api,
    delta_engine,
    feature_group_api,
    feature_view_api,
    iceberg_engine,
    ingestion_job_conf,
    job,
    job_api,
    kafka_engine,
    seeded_split,
    statistics_api,
    storage_connector_api,
    training_dataset_api,
    training_dataset_job_conf,
    transformation_function_engine,
)
from hsfs.core.constants import (
    GE_MAJOR,
    HAS_AIOMYSQL,
    HAS_GREAT_EXPECTATIONS,
    HAS_NUMPY,
    HAS_PANDAS,
    HAS_PYARROW,
    HAS_SQLALCHEMY,
)
from hsfs.core.feature_logging import FeatureLogging, LoggingMetaData
from hsfs.core.type_systems import PYARROW_HOPSWORKS_DTYPE_MAPPING
from hsfs.core.vector_db_client import VectorDbClient
from hsfs.feature_group import ExternalFeatureGroup, FeatureGroup
from hsfs.hopsworks_udf import HopsworksUdf, UDFExecutionMode
from hsfs.training_dataset_split import TrainingDatasetSplit


if HAS_GREAT_EXPECTATIONS:
    import great_expectations

if HAS_NUMPY:
    import numpy as np

if HAS_AIOMYSQL and HAS_SQLALCHEMY:
    from hsfs.core import util_sql

if HAS_SQLALCHEMY:
    from sqlalchemy import sql

if HAS_PANDAS:
    from hsfs.core.type_systems import _convert_pandas_dtype_to_offline_type

if HAS_POLARS:
    import polars as pl

_logger = logging.getLogger(__name__)


def _request_parameters_json(row: pd.Series) -> dict:
    """One request-parameter row as a JSON-serialisable dict.

    pandas 2's `to_dict` turns `pd.NA` and `NaT` into `None`; pandas 1.x hands them over
    as they are and `json.dumps` raises `TypeError` on the `NAType`. Both must produce
    the same stored string, so the conversion is done here rather than left to the
    installed pandas.
    """
    return {
        name: None if value is pd.NA or value is pd.NaT else value
        for name, value in row.to_dict().items()
    }


class Engine:
    def __init__(self) -> None:
        _logger.debug("Initialising Python Engine...")
        self._dataset_api: dataset_api.DatasetApi = dataset_api.DatasetApi()
        self._job_api: job_api.JobApi = job_api.JobApi()
        self._feature_group_api: feature_group_api.FeatureGroupApi = (
            feature_group_api.FeatureGroupApi()
        )
        self._storage_connector_api: storage_connector_api.StorageConnectorApi = (
            storage_connector_api.StorageConnectorApi()
        )

        # cache the sql engine which contains the connection pool
        self._mysql_online_fs_engine = None
        _logger.info("Python Engine initialized.")

    def _sql(
        self,
        sql_query: str,
        feature_store: str,
        online_conn: sc.JdbcConnector | None,
        dataframe_type: str,
        read_options: dict[str, Any] | None,
        schema: list[feature.Feature] | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        if not online_conn:
            return self._sql_offline(
                sql_query,
                dataframe_type,
                schema,
                arrow_flight_config=(
                    read_options.get("arrow_flight_config", {}) if read_options else {}
                ),
            )
        return self._jdbc(sql_query, online_conn, dataframe_type, read_options, schema)

    def _register_spine_temporary_view(self, spine: Any, alias: str) -> None:
        raise FeatureStoreException(
            "ASOF batch inference needs the Hopsworks Query Service, which is not available for"
            " this query. Remove read_options={'use_spark': True} or enable the service."
        )

    def _is_flyingduck_query_supported(
        self, query: query.Query, read_options: dict[str, Any] | None = None
    ) -> bool:
        from hsfs.core import arrow_flight_client

        return arrow_flight_client._is_query_supported(query, read_options or {})

    def _validate_dataframe_type(self, dataframe_type: str):
        if not isinstance(dataframe_type, str) or dataframe_type.lower() not in [
            "pandas",
            "polars",
            "numpy",
            "python",
            "default",
        ]:
            raise FeatureStoreException(
                f'dataframe_type : {dataframe_type} not supported. Possible values are "default", "pandas", "polars", "numpy" or "python"'
            )

    def _extract_logging_metadata(
        self,
        untransformed_features: pd.DataFrame | pl.DataFrame,
        transformed_features: pd.DataFrame | pl.DataFrame,
        feature_view: feature_view.FeatureView,
        transformed: bool,
        inference_helpers: bool,
        event_time: bool,
        primary_key: bool,
        request_parameters: pd.DataFrame | pl.DataFrame = None,
    ):
        """Extract logging data and attach logging metadata to the returned dataframe.

        The logging metadata is created as a hidden attribute named `hopsworks_logging_metadata` of the returned dataframe.

        The return dataframe will only contain the features that the user requested (i.e. if the user requested to not include primary keys, event time or inference helpers, those features will be excluded).

        Parameters:
            untransformed_features: DataFrame containing the untransformed feature values.
            transformed_features: DataFrame containing the transformed feature values.
            feature_view: The feature view whose features are being logged.
            transformed: Whether to include transformed features in the log.
            inference_helpers: Whether to include inference helper columns.
            event_time: Whether to include the event time column.
            primary_key: Whether to include the primary key columns.
            request_parameters: DataFrame containing request parameter values, if any.
        """
        # Get the fully qualified names for the event time and serving keys.
        # This required since the since Hopsworks returns primary keys and event time as fully qualified names, if they are not explicitly selected in the feature view query.
        fully_qualified_root_fg_event_time = _generate_fully_qualified_feature_name(
            feature_view.query._left_feature_group,
            feature_view.query._left_feature_group.event_time,
        )

        fully_qualified_serving_key_mapper = {
            _generate_fully_qualified_feature_name(
                key._feature_group, key.feature_name
            ): key.feature_name
            for key in feature_view.serving_keys
            if key.required
        }
        fully_qualified_event_time_mapper = {
            fully_qualified_root_fg_event_time: feature_view._root_feature_group_event_time_column_name
        }

        # Extract the serving key and rename if primary key has a fully qualified name, this is required since fully qualified names are not used for logging.
        serving_keys_df = untransformed_features[
            [
                col
                for col in feature_view._fully_qualified_primary_keys
                if col in fully_qualified_serving_key_mapper
                or col in fully_qualified_serving_key_mapper.values()
            ]
        ].rename(columns=fully_qualified_serving_key_mapper)

        # Extract event time and rename if necessary.
        event_time_df = untransformed_features[
            [
                fully_qualified_root_fg_event_time
                if fully_qualified_root_fg_event_time
                in feature_view._fully_qualified_event_time
                else feature_view._root_feature_group_event_time_column_name
            ]
        ].rename(columns=fully_qualified_event_time_mapper)

        # Extract inference_helpers
        inference_helpers_df = untransformed_features[
            feature_view.inference_helper_columns
        ]

        # Drop unneeded columns and prepare dataframe to be be returned to user
        dropped_columns = []

        if not inference_helpers:
            dropped_columns.extend(feature_view.inference_helper_columns)

        if not event_time:
            dropped_columns.extend(feature_view._fully_qualified_event_time)

        if not primary_key:
            dropped_columns.extend(feature_view._fully_qualified_primary_keys)

        if dropped_columns:
            untransformed_features = self._drop_columns(
                untransformed_features, drop_cols=dropped_columns
            )
            transformed_features = self._drop_columns(
                transformed_features, drop_cols=dropped_columns
            )

        # Create Logging metadata
        logging_meta_data = LoggingMetaData()
        logging_meta_data.inference_helper = inference_helpers_df
        logging_meta_data.untransformed_features = untransformed_features
        logging_meta_data.transformed_features = transformed_features
        logging_meta_data.request_parameters = request_parameters
        logging_meta_data.serving_keys = serving_keys_df
        logging_meta_data.event_time = event_time_df

        # Create extended dataframe that includes logging metadata and return to user
        batch_dataframe = (
            transformed_features if transformed else untransformed_features
        )

        extended_type = _create_extended_type(type(batch_dataframe))
        batch_dataframe = extended_type(batch_dataframe)
        batch_dataframe.hopsworks_logging_metadata = logging_meta_data

        return batch_dataframe

    def _sql_offline(
        self,
        sql_query: str | FsQuery,
        dataframe_type: str,
        schema: list[feature.Feature] | None = None,
        arrow_flight_config: dict[str, Any] | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        self._validate_dataframe_type(dataframe_type)
        if isinstance(sql_query, FsQuery):
            from hsfs.core import arrow_flight_client

            result_df = util._run_with_loading_animation(
                "Reading data from Hopsworks, using Hopsworks Feature Query Service",
                arrow_flight_client._get_instance()._read_query,
                sql_query,
                arrow_flight_config or {},
                dataframe_type,
            )
        else:
            raise ValueError(
                "The Python engine reads offline data through the Hopsworks Query Service, which cannot run this query. "
                "It reads DELTA, HUDI and ICEBERG feature groups at their latest data or at a training dataset's commits, "
                "but not time-travel reads with as_of, nor feature groups without a time travel format. "
                "Read this query with the Spark engine instead."
            )
        if schema:
            result_df = Engine._cast_columns(result_df, schema)
        return self._return_dataframe_type(result_df, dataframe_type)

    def _stream_batches(
        self,
        sql_query: str | FsQuery,
        connector: sc.JdbcConnector | None,
        read_options: dict[str, Any] | None,
        online: bool,
        batch_size: int,
        arrow_flight_config: dict[str, Any] | None = None,
        schema: list[feature.Feature] | None = None,
    ) -> Iterator[pa.RecordBatch]:
        """The record batches of a read, without materialising the whole result.

        Online reads go through a server-side cursor and fetch `batch_size` rows
        at a time, so the client holds a batch rather than the result. Wrapping
        an already buffered result in chunks would not: the buffering is what
        costs the memory. Offline reads take the Arrow Flight stream as the
        server produces it.

        The cursor and its connection are released when the caller stops,
        whether it ran out of batches, left early or raised.

        Every batch of an online read is built against one schema, taken from
        the query's own feature types. Letting each batch describe itself from
        the values it happens to hold makes the batches of one read disagree: a
        nullable column is `null` in an all-null batch and `string` in the next,
        and a decimal's precision and scale follow whichever values arrived, so
        putting the batches back together fails.
        """
        if not online:
            if not isinstance(sql_query, FsQuery):
                raise ValueError(
                    "Streaming an offline read needs the Hopsworks Query Service."
                )
            from hsfs.core import arrow_flight_client

            yield from arrow_flight_client._get_instance()._stream_query(
                sql_query, arrow_flight_config or {}
            )
            return

        if self._mysql_online_fs_engine is None:
            self._mysql_online_fs_engine = util_sql._create_mysql_engine(
                connector,
                (
                    client._is_external()
                    if not read_options or "external" not in read_options
                    else read_options["external"]
                ),
            )
        statement = sql.text(sql_query) if isinstance(sql_query, str) else sql_query
        # stream_results asks the driver for a server-side cursor; without it
        # the whole result is already in the client before the first partition.
        with self._mysql_online_fs_engine.connect().execution_options(
            stream_results=True, max_row_buffer=batch_size
        ) as connection:
            result = connection.execute(statement)
            names = list(result.keys())
            declared = Engine._declared_arrow_types(schema)
            batch_schema = None
            # fetchmany rather than partitions(): partitions() is only in
            # SQLAlchemy from 1.4.24 and this client supports 1.x from earlier
            # than that, while fetchmany streams the same way on both.
            while True:
                rows = result.fetchmany(batch_size)
                if not rows:
                    break
                columns = list(zip(*rows, strict=True))
                arrays = [
                    Engine._online_array(list(column), declared.get(name))
                    for column, name in zip(columns, names, strict=True)
                ]
                if batch_schema is None:
                    # Declared where the query says so, and settled here for
                    # anything it does not describe, so that the stream has one
                    # schema either way.
                    batch_schema = pa.schema(
                        [
                            pa.field(name, array.type)
                            for name, array in zip(names, arrays, strict=True)
                        ]
                    )
                else:
                    arrays = [
                        Engine._as_batch_field(array, field)
                        for array, field in zip(arrays, batch_schema, strict=True)
                    ]
                yield pa.RecordBatch.from_arrays(arrays, schema=batch_schema)

    @staticmethod
    def _as_batch_field(array: pa.Array, field: pa.Field) -> pa.Array:
        """One column of a later batch, as the schema of the read describes it.

        A column the query does not describe is settled by the first batch, and
        a first batch that was entirely null settles it as null, because nothing
        else can be read from it. A later batch with real values cannot be cast
        to that, so the caller is told which column it was and what to do about
        it rather than being handed an Arrow cast error it never asked for.
        Passing the query's features, as `read_batches` does, describes the
        column before any row is read and this cannot arise.
        """
        if array.type == field.type:
            return array
        try:
            return array.cast(field.type)
        except pa.ArrowInvalid as error:
            raise FeatureStoreException(
                f"Column {field.name!r} arrived as {array.type} after the read "
                f"settled on {field.type}, so the batches of this read cannot "
                "share one schema. That column has no declared type: pass the "
                "query's features so that it is known before the first row."
            ) from error

    @staticmethod
    def _online_array(values: list[Any], declared: pa.DataType | None) -> pa.Array:
        """One column of an online batch, built against its declared type."""
        if declared is not None and pa.types.is_boolean(declared):
            # The online store keeps a boolean as TINYINT, so it arrives as 0 or 1.
            return pa.array(values).cast(pa.bool_())
        return pa.array(values, type=declared)

    @staticmethod
    def _declared_arrow_types(
        schema: list[feature.Feature] | None,
    ) -> dict[str, pa.DataType]:
        """The Arrow type each column of an online read arrives as, where it is known.

        Building every batch against a declared type is what makes an all-null
        batch describe its column the same way a full one does, and keeps a
        decimal's precision and scale from following the values that happened to
        arrive. A feature whose type has no Arrow equivalent is left out, and the
        first batch settles that column for the rest of the read.

        The online store keeps arrays, maps and structs serialised in VARBINARY,
        so those columns are declared binary, which is what the rows hold.
        A name two features share with different types is left out too, since
        the column it names cannot be told apart.
        """
        declared = {}
        ambiguous = set()
        for feat in schema or []:
            offline_type = (feat.type or "").strip().lower()
            if offline_type.startswith(("array<", "map<", "struct<")):
                arrow_type = pa.binary()
            else:
                try:
                    arrow_type = _convert_offline_type_to_pyarrow_type(feat.type)
                except Exception:  # noqa: BLE001 - an unmappable type is settled by the first batch
                    _logger.debug(
                        "No Arrow type for feature %s (%s); its batches follow the first",
                        feat.name,
                        feat.type,
                    )
                    continue
            if declared.get(feat.name, arrow_type) != arrow_type:
                ambiguous.add(feat.name)
            declared[feat.name] = arrow_type
        for name in ambiguous:
            del declared[name]
        return declared

    def _jdbc(
        self,
        sql_query: str,
        connector: sc.JdbcConnector,
        dataframe_type: str,
        read_options: dict[str, Any] | None,
        schema: list[feature.Feature] | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        self._validate_dataframe_type(dataframe_type)
        if self._mysql_online_fs_engine is None:
            self._mysql_online_fs_engine = util_sql._create_mysql_engine(
                connector,
                (
                    client._is_external()
                    if "external" not in read_options
                    else read_options["external"]
                ),
            )
        with self._mysql_online_fs_engine.connect() as mysql_conn:
            if "sqlalchemy" in str(type(mysql_conn)):
                sql_query = sql.text(sql_query)
            if dataframe_type.lower() == "polars":
                if not HAS_POLARS:
                    raise ModuleNotFoundError(polars_not_installed_message)
                result_df = pl.read_database(sql_query, mysql_conn)
            else:
                result_df = pd.read_sql(sql_query, mysql_conn)
            if schema:
                result_df = Engine._cast_columns(result_df, schema, online=True)
        return self._return_dataframe_type(result_df, dataframe_type)

    def _read(
        self,
        storage_connector: sc.StorageConnector,
        data_format: str,
        read_options: dict[str, Any] | None,
        location: str | None,
        dataframe_type: Literal["polars", "pandas", "default"],
    ) -> pd.DataFrame | pl.DataFrame:
        if not data_format:
            raise FeatureStoreException("data_format is not specified")

        if storage_connector.type == storage_connector.HOPSFS:
            df_list = self._read_hopsfs(
                location, data_format, read_options, dataframe_type
            )
        elif storage_connector.type in (
            storage_connector.S3,
            storage_connector.GLUE,
        ):
            # This reads raw files at a path (not a Glue table): a Glue
            # connector's data lives on S3, so path reads go through S3 the same
            # way as for an S3 connector. Reading a Glue-registered table by
            # database/table is a Spark-engine, catalog-mediated path instead.
            df_list = self._read_s3(
                storage_connector, location, data_format, dataframe_type
            )
        else:
            raise NotImplementedError(
                f"{storage_connector.type} Storage Connectors for training datasets are not supported yet for external environments."
            )
        if dataframe_type.lower() == "polars":
            if not HAS_POLARS:
                raise ModuleNotFoundError(polars_not_installed_message)
            # Below check performed since some files materialized when creating training data are empty
            # If empty dataframe is in df_list then polars cannot concatenate df_list due to schema mismatch
            # However if the entire split contains only empty files which can occur when the data size is very small then one of the empty dataframe is return so that the column names can be accessed.
            non_empty_df_list = [df for df in df_list if not df.is_empty()]
            if non_empty_df_list:
                return self._return_dataframe_type(
                    pl.concat(non_empty_df_list), dataframe_type=dataframe_type
                )
            return df_list[0]
        return self._return_dataframe_type(
            pd.concat(df_list, ignore_index=True), dataframe_type=dataframe_type
        )

    def _read_pandas(self, data_format: str, obj: Any) -> pd.DataFrame:
        if data_format.lower() == "csv":
            return pd.read_csv(obj)
        if data_format.lower() == "tsv":
            return pd.read_csv(obj, sep="\t")
        if data_format.lower() == "parquet":
            from hsfs.engine import _pandas_export

            if isinstance(obj, StreamingBody):
                obj = BytesIO(obj.read())
            if _pandas_export._enabled.get():
                import pyarrow.parquet as pq

                table = pq.read_table(obj, use_pandas_metadata=True)
                return table.to_pandas(types_mapper=_pandas_export._map_dtype)
            return pd.read_parquet(obj)
        raise TypeError(
            f"{data_format} training dataset format is not supported to read as pandas dataframe."
        )

    @_uses_polars
    def _read_polars(
        self, data_format: Literal["csv", "tsv", "parquet"], obj: Any
    ) -> pl.DataFrame:
        if not HAS_POLARS:
            raise ModuleNotFoundError(polars_not_installed_message)
        if data_format.lower() == "csv":
            return pl.read_csv(obj)
        if data_format.lower() == "tsv":
            return pl.read_csv(obj, separator="\t")
        if data_format.lower() == "parquet" and isinstance(obj, StreamingBody):
            return pl.read_parquet(BytesIO(obj.read()), use_pyarrow=True)
        if data_format.lower() == "parquet":
            return pl.read_parquet(obj, use_pyarrow=True)
        raise TypeError(
            f"{data_format} training dataset format is not supported to read as polars dataframe."
        )

    def _is_metadata_file(self, path):
        return Path(path).stem.startswith("_")

    def _read_hopsfs(
        self,
        location: str,
        data_format: str,
        read_options: dict[str, Any] | None = None,
        dataframe_type: str = "default",
    ) -> list[pd.DataFrame | pl.DataFrame]:
        return self._read_hopsfs_remote(
            location, data_format, read_options or {}, dataframe_type
        )

    # This read method uses the Hopsworks REST APIs or Flyingduck Server
    # To read the training dataset content, this to allow users to read Hopsworks training dataset from outside
    def _read_hopsfs_remote(
        self,
        location: str,
        data_format: str,
        read_options: dict[str, Any] | None = None,
        dataframe_type: str = "default",
    ) -> list[pd.DataFrame | pl.DataFrame]:
        df_list = []
        if read_options is None:
            read_options = {}

        # Check if the location is a file or directory
        path_metadata = self._dataset_api._get(location)
        is_dir = path_metadata.get("attributes", {}).get("dir", False)

        if is_dir:
            # Location is a directory, list all files
            total_count = 10000
            offset = 0
            while offset < total_count:
                total_count, inode_list = self._dataset_api._list_dataset_path(
                    location, inode.Inode, offset=offset, limit=100
                )

                for inode_entry in inode_list:
                    if not self._is_metadata_file(inode_entry.path):
                        df = self._read_single_hopsfs_file(
                            inode_entry.path, data_format, read_options, dataframe_type
                        )
                        df_list.append(df)
                offset += len(inode_list)
        else:
            # Location is a single file, read it directly
            if not self._is_metadata_file(location):
                df = self._read_single_hopsfs_file(
                    location, data_format, read_options, dataframe_type
                )
                df_list.append(df)

        return df_list

    def _read_single_hopsfs_file(
        self,
        path: str,
        data_format: str,
        read_options: dict[str, Any],
        dataframe_type: str,
    ) -> pd.DataFrame | pl.DataFrame:
        from hsfs.core import arrow_flight_client

        if arrow_flight_client._is_data_format_supported(data_format, read_options):
            arrow_flight_config = read_options.get("arrow_flight_config")
            return arrow_flight_client._get_instance()._read_path(
                path,
                arrow_flight_config,
                dataframe_type=dataframe_type,
            )
        content_stream = self._dataset_api.read_content(path)
        if dataframe_type.lower() == "polars":
            return self._read_polars(data_format, BytesIO(content_stream.content))
        return self._read_pandas(data_format, BytesIO(content_stream.content))

    def _read_s3(
        self,
        storage_connector: sc.S3Connector,
        location: str,
        data_format: str,
        dataframe_type: str = "default",
    ) -> list[pd.DataFrame | pl.DataFrame]:
        # get key prefix
        path_parts = location.replace("s3://", "").split("/")
        location_bucket = path_parts.pop(0)  # pop first element -> bucket

        prefix = "/".join(path_parts)

        # Connectors without a fixed bucket (e.g. Glue) take it from the path.
        bucket = storage_connector.bucket or location_bucket

        endpoint = getattr(storage_connector, "endpoint", None)
        if endpoint:
            # Stores such as Dell ECS refuse the flexible checksums botocore 1.36+ sends by default.
            # Older botocore has neither the options nor the default.
            checksums = (
                {
                    "request_checksum_calculation": "when_required",
                    "response_checksum_validation": "when_required",
                }
                if "request_checksum_calculation" in BotocoreConfig.OPTION_DEFAULTS
                else {}
            )
            s3 = boto3.client(
                "s3",
                aws_access_key_id=storage_connector.access_key,
                aws_secret_access_key=storage_connector.secret_key,
                aws_session_token=storage_connector.session_token,
                endpoint_url=endpoint,
                region_name=storage_connector.region,
                config=BotocoreConfig(
                    s3={
                        "addressing_style": "path"
                        if storage_connector.path_style_access
                        else "virtual"
                    },
                    **checksums,
                ),
            )
        elif storage_connector.session_token is not None:
            # This is only for AWS IAM role passthrough.
            # We don't need to set the endpoint_url and region here.
            s3 = boto3.client(
                "s3",
                aws_access_key_id=storage_connector.access_key,
                aws_secret_access_key=storage_connector.secret_key,
                aws_session_token=storage_connector.session_token,
            )
        else:
            s3 = boto3.client(
                "s3",
                aws_access_key_id=storage_connector.access_key,
                aws_secret_access_key=storage_connector.secret_key,
                endpoint_url=storage_connector.arguments.get("fs.s3a.endpoint"),
                region_name=storage_connector.region,
            )

        df_list = []
        list_kwargs = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
        while True:
            object_list = s3.list_objects_v2(**list_kwargs)
            for obj in object_list.get("Contents", []):
                if not self._is_metadata_file(obj["Key"]) and obj["Size"] > 0:
                    obj = s3.get_object(
                        Bucket=bucket,
                        Key=obj["Key"],
                    )
                    if dataframe_type.lower() == "polars":
                        df_list.append(self._read_polars(data_format, obj["Body"]))
                    else:
                        df_list.append(self._read_pandas(data_format, obj["Body"]))
            if not object_list.get("IsTruncated"):
                return df_list
            list_kwargs["ContinuationToken"] = object_list["NextContinuationToken"]

    def _read_options(
        self, data_format: str | None, provided_options: dict[str, Any] | None
    ) -> dict[str, Any]:
        return provided_options or {}

    def _read_stream(
        self,
        storage_connector: sc.StorageConnector,
        message_format: Any,
        schema: Any,
        options: dict[str, Any] | None,
        include_metadata: bool,
    ) -> Any:
        raise NotImplementedError(
            "Streaming Sources are not supported for pure Python Environments."
        )

    def _show(
        self,
        sql_query: str,
        feature_store: str,
        n: int,
        online_conn: sc.JdbcConnector,
        read_options: dict[str, Any] | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        return self._sql(
            sql_query, feature_store, online_conn, "default", read_options or {}
        ).head(n)

    def _read_vector_db(
        self,
        feature_group: hsfs.feature_group.FeatureGroup,
        n: int = None,
        dataframe_type: str = "default",
        filter: Filter | Logic = None,
    ) -> pd.DataFrame | pl.DataFrame | np.ndarray | list[list[Any]]:
        dataframe_type = dataframe_type.lower()
        self._validate_dataframe_type(dataframe_type)

        results = VectorDbClient._read_feature_group(feature_group, n, filter=filter)
        feature_names = [f.name for f in feature_group.columns]
        if dataframe_type == "polars":
            if not HAS_POLARS:
                raise ModuleNotFoundError(polars_not_installed_message)
            df = pl.DataFrame(results, schema=feature_names)
        else:
            df = pd.DataFrame(results, columns=feature_names, index=None)
        return self._return_dataframe_type(df, dataframe_type)

    def _is_source_pushdown_supported(self) -> bool:
        # FlyingDuck fetches each feature group separately through its own connector entry, so a
        # single pushed-down query has nowhere to go until that payload can carry one.
        return False

    def _register_pushdown_query(self, fs_query: FsQuery) -> str:
        raise NotImplementedError(
            "Source pushdown is not supported by the python engine."
        )

    def _register_external_temporary_table(
        self, external_fg: ExternalFeatureGroup, alias: str
    ) -> None:
        # No op to avoid query failure
        pass

    def _register_delta_temporary_table(
        self,
        delta_fg_alias,
        feature_store_id,
        feature_store_name,
        read_options,
        is_cdc_query: bool = False,
    ):
        # No op to avoid query failure
        pass

    def _register_hudi_temporary_table(
        self,
        hudi_fg_alias: hsfs.constructor.hudi_feature_group_alias.HudiFeatureGroupAlias,
        feature_store_id: int,
        feature_store_name: str,
        read_options: dict[str, Any] | None,
    ) -> None:
        if hudi_fg_alias and (
            hudi_fg_alias.left_feature_group_end_timestamp is not None
            or hudi_fg_alias.left_feature_group_start_timestamp is not None
        ):
            raise FeatureStoreException(
                "Incremental queries are not supported in the python client."
                " Read feature group without timestamp to retrieve latest snapshot or switch to "
                "environment with Spark Engine."
            )

    def _register_iceberg_temporary_table(
        self,
        iceberg_fg_alias: hsfs.constructor.hudi_feature_group_alias.HudiFeatureGroupAlias,
        feature_store_id: int,
        feature_store_name: str,
        read_options: dict[str, Any] | None,
    ) -> None:
        if iceberg_fg_alias and (
            iceberg_fg_alias.left_feature_group_end_timestamp is not None
            or iceberg_fg_alias.left_feature_group_start_timestamp is not None
        ):
            raise FeatureStoreException(
                "Time travel queries are not supported in the python client."
                " Read feature group without timestamp to retrieve latest snapshot or switch to "
                "environment with Spark Engine."
            )

    def _profile_by_spark(
        self,
        metadata_instance: FeatureGroup
        | ExternalFeatureGroup
        | feature_view.FeatureView
        | TrainingDataset,
        end_commit_time: int | None = None,
    ) -> job.Job:
        stat_api = statistics_api.StatisticsApi(
            metadata_instance.feature_store_id, metadata_instance.ENTITY_TYPE
        )
        job = stat_api._compute(metadata_instance, end_commit_time=end_commit_time)
        print(
            f"Statistics Job started successfully, you can follow the progress at \n{util._get_job_url(job.href)}"
        )

        started = self._started_execution(job)
        if started is not None:
            job._execution_engine._wait_until_finished(job=job, execution=started)
        else:
            job._wait_for_job()
        return job

    @staticmethod
    def _started_execution(started_job: job.Job) -> execution.Execution | None:
        """The execution the compute endpoint started, when the backend returned it.

        A feature group's statistics job is shared with the ingestion trigger, so waiting on the job's latest execution can wait on a run that a concurrent commit started.
        The backend returns the execution it started with the job.
        Older backends return the job alone, and the caller then falls back to the latest execution.
        """
        executions = started_job.executions
        if isinstance(executions, list):
            # a bare list of execution payloads: the first is the one the endpoint started
            executions = executions[0] if executions else None
        if not isinstance(executions, dict):
            return None
        # An older backend returns the unexpanded DTO, {"href": ".../executions"}.
        if "id" not in executions and not executions.get("items"):
            return None
        started = execution.Execution.from_response_json(executions, started_job)
        if isinstance(started, list):
            return started[0] if started else None
        return started

    def _profile(
        self,
        df: pd.DataFrame | pl.DataFrame,
        relevant_columns: list[str],
        correlations: Any,
        histograms: Any,
        exact_uniqueness: bool = True,
        kll: bool = False,
        histogram_bins: int | None = None,
        mergeable_state: bool = False,
    ) -> str:
        """Profile a dataframe in process.

        Parameters:
            df: The dataframe to profile.
            relevant_columns: Columns to include, all columns if empty.
            correlations: Ignored, the in-process profiler computes no correlations.
            histograms: Ignored, the in-process profiler computes no histograms.
            exact_uniqueness: Ignored, the in-process profiler computes no exact uniqueness.
            kll: Ignored, percentiles are always computed.
            histogram_bins: Ignored, the in-process profiler computes no histograms.
            mergeable_state: Accepted for the Spark Connect fallback and ignored, because the in-process profiler keeps no sketches.

        Returns:
            The profile as a JSON string.
        """
        # TODO: add statistics for correlations, histograms and exact_uniqueness
        _logger.info("Computing insert statistics")
        is_polars = HAS_POLARS and isinstance(
            df, (pl.DataFrame, pl.dataframe.frame.DataFrame)
        )
        if relevant_columns is None or len(relevant_columns) == 0:
            relevant_columns = list(df.columns)
        # Transformation statistics list a label-encoded feature both as a statistics feature
        # and as an encoder feature; a frame with duplicate columns has no Arrow schema.
        relevant_columns = list(dict.fromkeys(relevant_columns))
        # Selecting builds a new frame, so schema inference only scans the profiled columns
        # and nothing below can modify the caller's frame.
        df = df.select(relevant_columns) if is_polars else df[relevant_columns]
        arrow_schema = (
            df.to_arrow().schema
            if is_polars
            else pa.Schema.from_pandas(df, preserve_index=False)
        )
        data_types = {
            field.name: self._profile_data_type(field.name, field.type)
            for field in arrow_schema
        }
        # pandas describe() and nunique() hang or fail on unhashable values
        complex_cols = {
            field.name
            for field in arrow_schema
            if (
                pa.types.is_list(field.type)
                or pa.types.is_large_list(field.type)
                or pa.types.is_fixed_size_list(field.type)
                or pa.types.is_struct(field.type)
                or pa.types.is_map(field.type)
            )
        }
        numeric_cols = [
            col
            for col in relevant_columns
            if data_types[col] in ("Integral", "Fractional")
        ]
        other_cols = [
            col
            for col in relevant_columns
            if col not in numeric_cols and col not in complex_cols
        ]

        if is_polars:
            stats, counts = self._profile_polars(df, numeric_cols, other_cols)
        else:
            stats, counts = self._profile_pandas(df, numeric_cols, other_cols)
        for col in complex_cols:
            stats[col] = {}
        num_rows = len(df)

        final_stats = []
        for col in relevant_columns:
            stat = self._convert_pandas_statistics(stats[col], data_types[col])
            stat["isDataTypeInferred"] = "false"
            stat["column"] = col.split(".")[-1]
            stat["completeness"] = counts[col] / num_rows if num_rows > 0 else 0.0
            final_stats.append(stat)

        return json.dumps(
            {"columns": final_stats},
        )

    # Fractions 0.01 .. 0.99, the 99 entries of approxPercentiles the Spark profiler emits.
    # Transformations that index them (winsorize) find the same shape on every engine; the interpolation differs.
    _PERCENTILE_FRACTIONS = [(ii + 1) / 100 for ii in range(99)]

    def _profile_pandas(
        self, df: pd.DataFrame, numeric_cols: list[str], other_cols: list[str]
    ) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
        stats = {}
        if numeric_cols:
            numeric = df[numeric_cols]
            # An object column of Python numbers infers a numeric Arrow type, but describe()
            # skips object columns.
            object_cols = [col for col in numeric_cols if numeric[col].dtype == object]
            if object_cols:
                numeric = numeric.assign(
                    **{col: pd.to_numeric(numeric[col]) for col in object_cols}
                )
            stats = numeric.describe().to_dict()
            # Linear interpolation, as describe() uses for its 25%, 50% and 75%.
            percentiles = numeric.quantile(self._PERCENTILE_FRACTIONS)
            for col in numeric_cols:
                stats[col]["percentiles"] = percentiles[col].tolist()
        if other_cols:
            try:
                unique = df[other_cols].nunique().to_dict()
            except Exception:
                unique = {}
                for col in other_cols:
                    try:
                        unique[col] = df[col].nunique()
                    except Exception as e:
                        warnings.warn(
                            f"Failed to compute stats for column {col}: {e}, adding empty stats",
                            util.FeatureGroupWarning,
                            stacklevel=1,
                        )
            non_null = df[other_cols].count().to_dict()
            for col in other_cols:
                stats[col] = (
                    {"count": non_null[col], "unique": unique[col]}
                    if col in unique
                    else {}
                )
        return stats, df.count().to_dict()

    def _profile_polars(
        self, df: pl.DataFrame, numeric_cols: list[str], other_cols: list[str]
    ) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
        stats = {}
        counts = df.select([pl.col(col).count() for col in df.columns]).row(
            0, named=True
        )
        if numeric_cols:
            described = df.select(numeric_cols).describe().to_dict(as_series=False)
            for col in numeric_cols:
                stats[col] = dict(
                    zip(described["statistic"], described[col], strict=False)
                )
            # Nearest-rank, as describe() uses for its 25%, 50% and 75%.
            # One sort per column, gathered at the 99 ranks, instead of one quantile()
            # call per rank.
            fractions = pl.lit(pl.Series(self._PERCENTILE_FRACTIONS))
            # NaN is missing in pandas but a value in Polars, where it sorts last and
            # would land on the top percentiles.
            valid = {}
            for col in numeric_cols:
                values = pl.col(col).drop_nulls()
                if df.schema[col].is_float():
                    values = values.drop_nans()
                valid[col] = values
            lengths = df.select(
                [values.len().alias(col) for col, values in valid.items()]
            ).row(0, named=True)
            with_values = [col for col in numeric_cols if lengths[col] > 0]
            percentiles = {}
            if with_values:
                ranked = []
                for col in with_values:
                    values = valid[col]
                    # Rounded half away from zero, as Polars' "nearest" does.
                    rank = (
                        ((values.len() - 1).cast(pl.Float64) * fractions + 0.5)
                        .floor()
                        .cast(pl.Int64)
                    )
                    ranked.append(values.sort().gather(rank).alias(col))
                percentiles = (
                    df.lazy().select(ranked).collect().to_dict(as_series=False)
                )
            for col in numeric_cols:
                stats[col]["percentiles"] = percentiles.get(
                    col, [None] * len(self._PERCENTILE_FRACTIONS)
                )
        if other_cols:
            row = df.select(
                [pl.col(col).count().alias(f"count_{col}") for col in other_cols]
                + [
                    pl.col(col).drop_nulls().n_unique().alias(f"unique_{col}")
                    for col in other_cols
                ]
            ).row(0, named=True)
            for col in other_cols:
                stats[col] = {
                    "count": row[f"count_{col}"],
                    "unique": row[f"unique_{col}"],
                }
        return stats, counts

    def _profile_data_type(self, col: str, arrow_type: pa.DataType) -> str:
        hopsworks_type = PYARROW_HOPSWORKS_DTYPE_MAPPING.get(arrow_type, None)
        if (
            pa.types.is_null(arrow_type)
            or pa.types.is_list(arrow_type)
            or pa.types.is_large_list(arrow_type)
            or pa.types.is_fixed_size_list(arrow_type)
            or pa.types.is_struct(arrow_type)
            or pa.types.is_map(arrow_type)
            or hopsworks_type in ["timestamp", "date", "binary", "string"]
        ):
            return "String"
        if hopsworks_type in ["float", "double"]:
            return "Fractional"
        if hopsworks_type in ["int", "bigint"]:
            return "Integral"
        if hopsworks_type == "boolean":
            return "Boolean"
        _logger.warning(
            "Data type could not be inferred for column '%s'. Defaulting to 'String'",
            col.split(".")[-1],
        )
        return "String"

    def _convert_pandas_statistics(
        self, stat: dict[str, Any], dataType: str
    ) -> dict[str, Any]:
        _logger.debug(
            f"Converting pandas statistics: {stat} of type {dataType} to be similar to Deequ stats"
        )
        content_dict = {"dataType": dataType}
        if "count" in stat:
            content_dict["count"] = stat["count"]
        if dataType != "String":
            # pandas emits NaN for the statistics of all-null or constant
            # columns; skip those values so they are not serialized (NaN is
            # not valid JSON and aborts the statistics registration)
            if "percentiles" in stat:
                if not any(pd.isna(value) for value in stat["percentiles"]):
                    content_dict["approxPercentiles"] = stat["percentiles"]
            elif "25%" in stat and not pd.isna(stat["25%"]):
                percentiles = [0] * 100
                percentiles[24] = stat["25%"]
                percentiles[49] = stat["50%"]
                percentiles[74] = stat["75%"]
                content_dict["approxPercentiles"] = percentiles
            if "mean" in stat and not pd.isna(stat["mean"]):
                content_dict["mean"] = stat["mean"]
                if "count" in stat and isinstance(stat["mean"], numbers.Number):
                    content_dict["sum"] = stat["mean"] * stat["count"]
            if "max" in stat and not pd.isna(stat["max"]):
                content_dict["maximum"] = stat["max"]
            if "std" in stat and not pd.isna(stat["std"]):
                content_dict["stdDev"] = stat["std"]
            if "min" in stat and not pd.isna(stat["min"]):
                content_dict["minimum"] = stat["min"]
        if "unique" in stat:
            content_dict["approximateNumDistinctValues"] = stat["unique"]
            content_dict["exactNumDistinctValues"] = stat["unique"]

        _logger.debug(f"Converted statistics: {content_dict}")

        return content_dict

    def _validate(
        self, dataframe: pd.DataFrame, expectations: Any, log_activity: bool = True
    ) -> None:
        raise NotImplementedError(
            "Deequ data validation is only available with Spark Engine. Use validate_with_great_expectations"
        )

    @_uses_great_expectations
    def _validate_with_great_expectations(
        self,
        dataframe: pl.DataFrame | pd.DataFrame,
        expectation_suite: great_expectations.core.ExpectationSuite,
        ge_validate_kwargs: dict[Any, Any] | None = None,
    ) -> great_expectations.core.ExpectationSuiteValidationResult:
        # This conversion might cause a bottleneck in performance when using polars with greater expectations.
        # This patch is done becuase currently great_expecatations does not support polars, would need to be made proper when support added.
        if HAS_POLARS and (
            isinstance(dataframe, (pl.DataFrame, pl.dataframe.frame.DataFrame))
        ):
            warnings.warn(
                "Currently Great Expectations does not support Polars dataframes. This operation will convert to Pandas dataframe that can be slow.",
                util.FeatureGroupWarning,
                stacklevel=1,
            )
            dataframe = dataframe.to_pandas()
        if ge_validate_kwargs is None:
            ge_validate_kwargs = {}
        if GE_MAJOR == 1:
            # GE 1.x removed from_pandas; use the get_context + dataframe asset chain.
            context = great_expectations.get_context(mode="ephemeral")
            data_source = context.data_sources.add_pandas("hopsworks_pandas")
            asset = data_source.add_dataframe_asset("hopsworks_asset")
            batch_definition = asset.add_batch_definition_whole_dataframe(
                "hopsworks_batch"
            )
            batch = batch_definition.get_batch(
                batch_parameters={"dataframe": dataframe}
            )
            return batch.validate(expectation_suite, **ge_validate_kwargs)
        return great_expectations.from_pandas(
            dataframe, expectation_suite=expectation_suite
        ).validate(**ge_validate_kwargs)

    def _set_job_group(self, group_id: str, description: str | None) -> None:
        pass

    def _convert_to_default_dataframe(
        self, dataframe: pd.DataFrame | pl.DataFrame | pl.dataframe.frame.DataFrame
    ) -> pd.DataFrame | None:
        if isinstance(dataframe, pd.DataFrame) or (
            HAS_POLARS
            and (isinstance(dataframe, (pl.DataFrame, pl.dataframe.frame.DataFrame)))
        ):
            upper_case_features = [
                col for col in dataframe.columns if any(re.finditer("[A-Z]", col))
            ]
            space_features = [col for col in dataframe.columns if " " in col]

            # make shallow copy so the original df does not get changed
            # this is always needed to keep the user df unchanged
            if isinstance(dataframe, pd.DataFrame):
                dataframe_copy = dataframe.copy(deep=False)
            else:
                dataframe_copy = dataframe.clone()

            # making a shallow copy of the dataframe so that column names are unchanged
            if len(upper_case_features) > 0:
                warnings.warn(
                    f"The ingested dataframe contains upper case letters in feature names: `{upper_case_features}`. "
                    "Feature names are sanitized to lower case in the feature store.",
                    util.FeatureGroupWarning,
                    stacklevel=1,
                )
            if len(space_features) > 0:
                warnings.warn(
                    f"The ingested dataframe contains feature names with spaces: `{space_features}`. "
                    "Feature names are sanitized to use underscore '_' in the feature store.",
                    util.FeatureGroupWarning,
                    stacklevel=1,
                )
            dataframe_copy.columns = [
                util._autofix_feature_name(x) for x in dataframe_copy.columns
            ]

            # convert timestamps with timezone to UTC
            for col in dataframe_copy.columns:
                if isinstance(
                    dataframe_copy[col].dtype, pd.core.dtypes.dtypes.DatetimeTZDtype
                ):
                    dataframe_copy[col] = dataframe_copy[col].dt.tz_convert(None)
                elif (
                    HAS_POLARS
                    and isinstance(dataframe_copy[col].dtype, pl.Datetime)
                    and dataframe_copy[col].dtype.time_zone is not None
                ):
                    # cast to tz-naive Datetime; this converts the wall-clock to UTC
                    # first, mirroring pandas' dt.tz_convert(None). Plain
                    # dt.replace_time_zone(None) would just drop the tz and leave
                    # the wall-clock time, silently producing different values for
                    # non-UTC zones than the pandas branch above.
                    dataframe_copy = dataframe_copy.with_columns(
                        pl.col(col).cast(pl.Datetime(time_zone=None))
                    )
            return dataframe_copy
        if dataframe == "spine":
            return None

        raise TypeError(
            "The provided dataframe type is not recognized. Supported types are: pandas dataframe, polars dataframe. "
            f"The provided dataframe has type: {type(dataframe)}"
        )

    @staticmethod
    def _widen_integer_arrays(dataframe, names: set[str]):
        """Turn the columns in `names` that are arrays of 8- or 16-bit integers into arrays of wider integers, and fixed-width arrays into lists."""
        narrow = (pa.int8(), pa.int16(), pa.uint8(), pa.uint16())
        if isinstance(dataframe, pd.DataFrame):
            schema = pa.Schema.from_pandas(dataframe, preserve_index=False)
            widened = {}
            for column in dataframe.columns:
                field_type = schema.field(column).type
                if util._autofix_feature_name(column) not in names:
                    continue
                if pa.types.is_fixed_size_list(field_type):
                    # A fixed-width Arrow list, which schema inference does not take, becomes a list.
                    value_type = (
                        pa.int32()
                        if field_type.value_type in narrow
                        else field_type.value_type
                    )
                    widened[column] = dataframe[column].astype(
                        pd.ArrowDtype(pa.list_(value_type))
                    )
                elif pa.types.is_list(field_type) and field_type.value_type in narrow:
                    widened[column] = dataframe[column].map(
                        lambda vector: (
                            None
                            if vector is None
                            else [int(component) for component in vector]
                        )
                    )
            return dataframe.assign(**widened) if widened else dataframe
        if HAS_POLARS and isinstance(dataframe, pl.DataFrame):
            narrow_polars = (pl.Int8, pl.Int16, pl.UInt8, pl.UInt16)
            columns = []
            for column, dtype in dataframe.schema.items():
                if util._autofix_feature_name(column) not in names or not isinstance(
                    dtype, (pl.List, pl.Array)
                ):
                    continue
                inner = pl.Int32 if dtype.inner in narrow_polars else dtype.inner
                # A fixed-width pl.Array becomes an Arrow fixed-size list, which the schema conversion does not take.
                expression = (
                    pl.col(column).arr.to_list()
                    if isinstance(dtype, pl.Array)
                    else pl.col(column)
                )
                if isinstance(dtype, pl.Array) or inner != dtype.inner:
                    columns.append(expression.cast(pl.List(inner)).alias(column))
            return dataframe.with_columns(columns) if columns else dataframe
        return dataframe

    @staticmethod
    def _cast_decimals_to_declared(dataframe, features: list[feature.Feature]):
        """Cast the decimal columns of `dataframe` to the precision and scale their features declare, where every value fits.

        Without a declared type, pyarrow gives a column of decimals the smallest precision and scale that hold its values.
        A feature group's own read-back data, declared decimal(12,2), would then arrive as decimal(5,2) and fail the schema check.
        The cast is safe: a column with a value that needs more digits or decimal places than declared is left as it is, so the schema check still rejects it.
        """
        declared = {}
        for feat in features or []:
            offline_type = (feat.type or "").lower().replace(" ", "")
            if not offline_type.startswith("decimal("):
                continue
            decimal_type = _convert_offline_type_to_pyarrow_type(offline_type)
            # Only a type that names both precision and scale; the schema check keeps handling one such as decimal(10).
            if _convert_pandas_dtype_to_offline_type(decimal_type) == offline_type:
                declared[util._autofix_feature_name(feat.name)] = decimal_type
        if not declared:
            return dataframe

        def cast_if_fits(
            array: pa.Array, decimal_type: pa.Decimal128Type
        ) -> pa.Array | None:
            if not pa.types.is_decimal(array.type) or array.type == decimal_type:
                return None
            try:
                return array.cast(decimal_type)
            except pa.ArrowInvalid:
                return None

        if isinstance(dataframe, pd.DataFrame):
            # pandas 1.5 added ArrowDtype, the only pandas type that keeps a decimal's precision and scale.
            if getattr(pd, "ArrowDtype", None) is None:
                return dataframe
            cast = {}
            for column in dataframe.columns:
                decimal_type = declared.get(util._autofix_feature_name(column))
                if decimal_type is None:
                    continue
                try:
                    array = pa.Array.from_pandas(dataframe[column])
                except (pa.ArrowException, TypeError, ValueError):
                    # The schema check reports a column pyarrow cannot convert.
                    continue
                fitted = cast_if_fits(array, decimal_type)
                if fitted is not None:
                    cast[column] = pd.Series(
                        pd.arrays.ArrowExtensionArray(fitted),
                        index=dataframe.index,
                        name=column,
                    )
            return dataframe.assign(**cast) if cast else dataframe
        if HAS_POLARS and isinstance(dataframe, pl.DataFrame):
            columns = []
            for column, dtype in dataframe.schema.items():
                decimal_type = declared.get(util._autofix_feature_name(column))
                if decimal_type is None or not isinstance(dtype, pl.Decimal):
                    continue
                fitted = cast_if_fits(dataframe[column].to_arrow(), decimal_type)
                if fitted is not None:
                    columns.append(pl.Series(column, fitted))
            return dataframe.with_columns(columns) if columns else dataframe
        return dataframe

    def _parse_schema_feature_group(
        self,
        dataframe: pd.DataFrame | pl.DataFrame,
        time_travel_format: str | None = None,
        features: list[feature.Feature] | None = None,
    ) -> list[feature.Feature]:
        feature_type_map = {}
        if features:
            for _feature in features:
                feature_type_map[_feature.name] = _feature.type
        if isinstance(dataframe, pd.DataFrame):
            arrow_schema = pa.Schema.from_pandas(dataframe, preserve_index=False)
        elif (
            HAS_POLARS
            and isinstance(dataframe, pl.DataFrame)
            or isinstance(dataframe, pl.dataframe.frame.DataFrame)
        ):
            arrow_schema = dataframe.to_arrow().schema
        features = []
        for i in range(len(arrow_schema.names)):
            feat_name = arrow_schema.names[i]
            name = util._autofix_feature_name(feat_name)
            try:
                pd_type = arrow_schema.field(feat_name).type
                if pa.types.is_null(pd_type) and feature_type_map.get(name):
                    converted_type = feature_type_map.get(name)
                else:
                    converted_type = _convert_pandas_dtype_to_offline_type(pd_type)
            except ValueError as e:
                raise FeatureStoreException(f"Feature '{name}': {str(e)}") from e
            features.append(feature.Feature(name, converted_type))

        return features

    def _parse_schema_training_dataset(
        self, dataframe: pd.DataFrame | pl.DataFrame
    ) -> list[feature.Feature]:
        raise NotImplementedError(
            "Training dataset creation from Dataframes is not "
            "supported in Python environment. Use HSFS Query object instead."
        )

    def _to_arrow_table(self, dataframe: pd.DataFrame | pl.DataFrame):
        """Convert a pandas or polars DataFrame to a pyarrow.Table.

        Parameters:
            dataframe: Union[pd.DataFrame, pl.DataFrame]

        Returns:
            pyarrow.Table

        Raises:
            ImportError: if pyarrow is not installed
            TypeError: if the dataframe is not supported type
        """
        try:
            import pyarrow as pa
        except ImportError as e:
            raise ImportError("pyarrow is required to convert to Arrow table.") from e

        if isinstance(dataframe, pd.DataFrame):
            return pa.Table.from_pandas(dataframe, preserve_index=False)
        if HAS_POLARS and isinstance(dataframe, pl.DataFrame):
            return dataframe.to_arrow()
        raise TypeError(
            f"Unsupported dataframe type for arrow conversion: {type(dataframe)}"
        )

    def _mark_online_rows(
        self,
        feature_group: FeatureGroup,
        dataframe: pd.DataFrame | pl.DataFrame,
    ) -> list[bool]:
        """Return a per-row boolean list indicating which rows should be written to online storage.

        For TTL-enabled feature groups, rows whose event time has already expired
        are marked False.
        For non-TTL feature groups, only the last occurrence per primary key is
        marked True; earlier duplicates are marked False.
        """
        event_time = feature_group.event_time
        pk_cols = feature_group.primary_key

        if not pk_cols:
            return [True] * len(dataframe)

        if HAS_POLARS and isinstance(dataframe, pl.DataFrame):
            if feature_group.ttl_enabled and feature_group.ttl:
                if event_time:
                    threshold = datetime.now(tz=timezone.utc) - timedelta(
                        seconds=feature_group.ttl
                    )
                    # cast (rather than dt.replace_time_zone("UTC")) so that
                    # tz-aware columns convert to the UTC instant; replace_time_zone
                    # only relabels and would silently misclassify rows from non-UTC
                    # zones. Naive datetimes are interpreted as UTC, mirroring the
                    # pandas branch's pd.to_datetime(..., utc=True).
                    # A row without an event time cannot be shown unexpired, so it stays offline, as in pandas and Spark.
                    return (
                        dataframe[event_time]
                        .cast(pl.Datetime(time_zone="UTC"))
                        .gt(threshold)
                        .fill_null(False)
                        .to_list()
                    )
                return [True] * len(dataframe)
            df = dataframe.with_row_index("__row_idx__")
            order_col = event_time if event_time else "__row_idx__"
            max_idx = df.group_by(pk_cols).agg(
                pl.col("__row_idx__").sort_by(order_col).last().alias("__max_idx__")
            )
            df = df.join(max_idx, on=pk_cols, how="left")
            return (df["__row_idx__"] == df["__max_idx__"]).to_list()
        if feature_group.ttl_enabled and feature_group.ttl:
            if event_time:
                threshold = datetime.now(tz=timezone.utc) - timedelta(
                    seconds=feature_group.ttl
                )
                return (
                    pd.to_datetime(dataframe[event_time], utc=True) > threshold
                ).tolist()
            return [True] * len(dataframe)
        df = dataframe.reset_index(drop=True)
        if event_time:
            # Of the rows without an event time, only the last one of a key can be kept.
            is_last = ~df.duplicated(pk_cols, keep="last")
            is_candidate = df[event_time].notna() | is_last
            columns = list({*pk_cols, event_time})
            newest_first = df.loc[is_candidate, columns].sort_values(
                event_time, ascending=False, kind="stable", na_position="last"
            )
            max_idx = newest_first.groupby(pk_cols, sort=False).head(1).index
        else:
            max_idx = df.groupby(pk_cols, sort=False).tail(1).index
        flags = pd.Series(False, index=df.index)
        flags.loc[max_idx] = True
        return flags.tolist()

    def _save_dataframe(
        self,
        feature_group: FeatureGroup,
        dataframe: pd.DataFrame | pl.DataFrame,
        operation: str,
        online_enabled: bool,
        storage: str,
        offline_write_options: dict[str, Any],
        online_write_options: dict[str, Any],
        validation_id: int | None = None,
    ) -> job.Job | None:
        if (
            not isinstance(feature_group, fg_mod.ExternalFeatureGroup)
            and feature_group.stream
        ):
            # Both stores of a streaming feature group are fed from the topic, so
            # `storage` selects which of its two consumers reads the records rather than
            # which write happens: it travels with them as the Kafka storage header.
            return self._run_materialization_job(
                feature_group,
                dataframe,
                offline_write_options,
                storage,
            )

        inserted = False
        if (
            storage in [None, "offline"]
            and not isinstance(feature_group, fg_mod.ExternalFeatureGroup)
            and feature_group.time_travel_format == "DELTA"
        ):
            # ExternalFeatureGroups have no offline storage, so offline writes are skipped.
            delta_engine_instance = delta_engine.DeltaEngine(
                feature_store_id=feature_group.feature_store_id,
                feature_store_name=feature_group.feature_store_name,
                feature_group=feature_group,
                spark_context=None,
                spark_session=None,
            )
            delta_engine_instance._save_delta_fg(
                dataframe,
                write_options=offline_write_options,
                validation_id=validation_id,
                operation=operation,
            )
            inserted = True
        if (
            storage in [None, "offline"]
            and not isinstance(feature_group, fg_mod.ExternalFeatureGroup)
            and feature_group.time_travel_format == "ICEBERG"
        ):
            # Direct offline writes through PyIceberg, mirroring the delta-rs path.
            iceberg_engine_instance = iceberg_engine.IcebergEngine(
                feature_store_id=feature_group.feature_store_id,
                feature_store_name=feature_group.feature_store_name,
                feature_group=feature_group,
                spark_session=None,
                spark_context=None,
            )
            iceberg_engine_instance._save_iceberg_fg(
                dataframe,
                write_options=offline_write_options,
                validation_id=validation_id,
                operation=operation,
            )
            inserted = True
        if storage in [None, "online"] and feature_group.online_enabled:
            # Mark the records for OnlineFS alone whenever this call has already covered the
            # offline leg itself — the direct write above (`inserted`), a feature group with
            # no offline store at all, or a caller that asked for online only — so that a
            # materialization job cannot write the same rows to the offline table a second
            # time.
            # Anything else leaves the offline leg to a consumer of the topic, so the records
            # stay unmarked and both consumers read them.
            kafka_storage = (
                kafka_engine._STORAGE_ONLINE
                if inserted
                or isinstance(feature_group, fg_mod.ExternalFeatureGroup)
                or storage == "online"
                else None
            )
            self._write_dataframe_kafka(
                feature_group,
                dataframe,
                offline_write_options,
                kafka_storage,
            )
            inserted = True

        if not inserted:
            # for backwards compatibility
            return self._legacy_save_dataframe(
                feature_group,
                dataframe,
                operation,
                online_enabled,
                storage,
                offline_write_options,
                online_write_options,
                validation_id,
            )
        return None

    def _legacy_save_dataframe(
        self,
        feature_group: FeatureGroup,
        dataframe: pd.DataFrame | pl.DataFrame,
        operation: str,
        online_enabled: bool,
        storage: str,
        offline_write_options: dict[str, Any],
        online_write_options: dict[str, Any],
        validation_id: int | None = None,
    ) -> job.Job | None:
        # App configuration
        app_options = self._get_app_options(offline_write_options)

        # Setup job for ingestion
        # Configure Hopsworks ingestion job
        print("Configuring ingestion job...")
        ingestion_job = self._feature_group_api._ingestion(feature_group, app_options)

        # Upload dataframe into Hopsworks
        print("Uploading Pandas dataframe...")
        self._dataset_api.upload_feature_group(
            feature_group, ingestion_job.data_path, dataframe
        )

        # run job
        ingestion_job.job.run(
            await_termination=offline_write_options is None
            or offline_write_options.get("wait_for_job", True)
        )

        return ingestion_job.job

    def _get_training_data(
        self,
        training_dataset_obj: TrainingDataset,
        feature_view_obj: feature_view.FeatureView,
        query_obj: query.Query,
        read_options: dict[str, Any],
        dataframe_type: str,
        training_dataset_version: int = None,
        transformation_context: dict[str, Any] = None,
        n_processes: int | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        """Function that creates or retrieves already created the training dataset.

        Parameters:
            training_dataset_obj: The training dataset metadata object.
            feature_view_obj: The feature view object for the which the training data is being created.
            query_obj: The query object that contains the query used to create the feature view.
            read_options: Dictionary that can be used to specify extra parameters for reading data.
            dataframe_type: The type of dataframe returned.
            training_dataset_version: Version of training data to be retrieved.
            transformation_context:
                A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution. If no context variables are provided, this parameter defaults to `None`.
            n_processes: Number of worker processes for executing chained transformation functions.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.

        Returns:
            The training data as a DataFrame.

        Raises:
            ValueError: If the training dataset statistics could not be retrieved.
        """
        # dataframe_type of list and numpy are prevented here because statistics needs to be computed from the returned dataframe.
        # The daframe is converted into required types in the function _split_labels
        if dataframe_type.lower() not in ["default", "polars", "pandas"]:
            dataframe_type = "default"

        if training_dataset_obj.splits:
            return self._prepare_transform_split_df(
                query_obj,
                training_dataset_obj,
                feature_view_obj,
                read_options,
                dataframe_type,
                training_dataset_version,
                transformation_context=transformation_context,
                n_processes=n_processes,
            )
        df = query_obj.read(read_options=read_options, dataframe_type=dataframe_type)
        return transformation_function_engine.TransformationFunctionEngine._fit_and_transform(
            training_dataset_obj,
            feature_view_obj,
            df,
            transformation_context=transformation_context,
            n_processes=n_processes,
            training_dataset_version=self._statistics_version(
                training_dataset_obj, training_dataset_version
            ),
            is_read=training_dataset_version is not None,
        )

    @staticmethod
    def _statistics_version(
        training_dataset_obj: TrainingDataset, training_dataset_version: int | None
    ) -> int | None:
        """The version whose stored transformation statistics a read applies, or None to fit them on the rows read.

        A reproducible version reads the rows it was created from, so the statistics stored with it still apply.
        Any other version reads the current data and refits them.
        """
        return training_dataset_version if training_dataset_obj.reproducible else None

    def _split_labels(
        self,
        df: pd.DataFrame | pl.DataFrame,
        labels: list[str],
        dataframe_type: str,
    ) -> tuple[pd.DataFrame | pl.DataFrame, pd.DataFrame | pl.DataFrame | None]:
        if labels:
            labels_df = df[labels]
            df_new = self._drop_columns(df, labels)
            return (
                self._return_dataframe_type(df_new, dataframe_type),
                self._return_dataframe_type(labels_df, dataframe_type),
            )
        return self._return_dataframe_type(df, dataframe_type), None

    def _drop_columns(
        self, df: pd.DataFrame | pl.DataFrame, drop_cols: list[str]
    ) -> pd.DataFrame | pl.DataFrame:
        """Drop columns from a Pandas or Polars dataframe.

        Accepts a single column name or a list of column names.
        Columns that do not exist in the dataframe are silently ignored:
        the chained-TF scheduler may have already dropped intermediate
        columns by the time a later TF's `drop=` list is processed, and
        raising on those would force every caller to filter twice. Callers
        that need strict drop semantics should validate names themselves.

        Parameters:
            df: The source dataframe.
            drop_cols: Column name(s) to remove.

        Returns:
            A new dataframe with the specified columns removed.
        """
        drop_cols = [drop_cols] if isinstance(drop_cols, str) else drop_cols
        drop_cols = [col for col in drop_cols if col in df.columns]
        if HAS_POLARS and (
            isinstance(df, (pl.DataFrame, pl.dataframe.frame.DataFrame))
        ):
            return df.drop(*drop_cols)
        return df.drop(columns=drop_cols)

    def _prepare_transform_split_df(
        self,
        query_obj: query.Query,
        training_dataset_obj: TrainingDataset,
        feature_view_obj: feature_view.FeatureView,
        read_option: dict[str, Any],
        dataframe_type: str,
        training_dataset_version: int = None,
        transformation_context: dict[str, Any] = None,
        n_processes: int | None = None,
    ) -> dict[str, pd.DataFrame | pl.DataFrame]:
        """Split a df into slices defined by `splits`. `splits` is a `dict(str, int)` which keys are name of split and values are split ratios.

        Parameters:
            query_obj: The query object that contains the query used to create the feature view.
            training_dataset_obj: The training dataset metadata object.
            feature_view_obj: The feature view object for the which the training data is being created.
            read_options: Dictionary that can be used to specify extra parameters for reading data.
            dataframe_type: The type of dataframe returned.
            training_dataset_version: Version of training data to be retrieved.
            transformation_context:
                A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution. If no context variables are provided, this parameter defaults to `None`.
            n_processes: Number of worker processes for executing chained transformation functions.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.

        Raises:
            ValueError: If the training dataset statistics could not be retrieved.
        """
        if (
            training_dataset_obj.splits[0].split_type
            == TrainingDatasetSplit.TIME_SERIES_SPLIT
        ):
            event_time = query_obj._left_feature_group.event_time

            event_time_feature = [
                _feature
                for _feature in query_obj.features
                if (
                    _feature.name == event_time
                    and _feature._feature_group_id == query_obj._left_feature_group.id
                )
            ]

            if not event_time_feature:
                # Event time feature not in query manually adding event_time of root feature group.
                # Using fully qualified name of the event time feature to avoid ambiguity.

                event_time_feature = query_obj._left_feature_group.__getattr__(
                    event_time
                )
                event_time_feature.use_fully_qualified_name = True

                query_obj.append_feature(event_time_feature)
                event_time = event_time_feature._get_fully_qualified_feature_name(
                    feature_group=query_obj._left_feature_group
                )

                result_dfs = self._time_series_split(
                    query_obj.read(
                        read_options=read_option, dataframe_type=dataframe_type
                    ),
                    training_dataset_obj,
                    event_time,
                    drop_event_time=True,
                )
            else:
                # Use the fully qualified name of the event time feature if required
                event_time = event_time_feature[0]._get_fully_qualified_feature_name(
                    feature_group=query_obj._left_feature_group
                )

                result_dfs = self._time_series_split(
                    query_obj.read(
                        read_options=read_option, dataframe_type=dataframe_type
                    ),
                    training_dataset_obj,
                    event_time,
                )
        else:
            result_dfs = self._random_split(
                query_obj.read(read_options=read_option, dataframe_type=dataframe_type),
                training_dataset_obj,
                identity=seeded_split._identity(feature_view_obj),
            )

        return transformation_function_engine.TransformationFunctionEngine._fit_and_transform(
            training_dataset_obj,
            feature_view_obj,
            result_dfs,
            transformation_context=transformation_context,
            n_processes=n_processes,
            training_dataset_version=self._statistics_version(
                training_dataset_obj, training_dataset_version
            ),
            is_read=training_dataset_version is not None,
        )

    def _random_split(
        self,
        df: pd.DataFrame | pl.DataFrame,
        training_dataset_obj: TrainingDataset,
        identity: list[tuple[str, str]] | None = None,
    ) -> dict[str, pd.DataFrame | pl.DataFrame]:
        split_column = f"_SPLIT_INDEX_{uuid.uuid1()}"
        result_dfs = {}
        splits = training_dataset_obj.splits
        if training_dataset_obj.reproducibility_protocol:
            # The backend lists splits in no fixed order, and each split's interval follows from the order.
            splits = sorted(splits, key=lambda split: split.name)
        if (
            not math.isclose(
                sum([split.percentage for split in splits]), 1
            )  # relative tolerance = 1e-09
            or sum([split.percentage > 1 or split.percentage < 0 for split in splits])
            > 1
        ):
            raise ValueError(
                "Sum of split ratios should be 1 and each values should be in range (0, 1)"
            )

        if training_dataset_obj.reproducibility_protocol:
            # A re-read puts the same rows in the same split whatever order the Query Service returns them in.
            groups = seeded_split._assign(
                df,
                identity,
                training_dataset_obj.seed,
                [split.percentage for split in splits],
            ).tolist()
        else:
            # A training dataset created before reproducible splits keeps its old split: the
            # seed shuffles the split labels over the rows in read order.
            df_size = len(df)
            groups = []
            for i, split in enumerate(splits):
                groups += [i] * int(df_size * split.percentage)
            groups += [len(splits) - 1] * (df_size - len(groups))
            random.Random(training_dataset_obj.seed).shuffle(groups)
        if HAS_POLARS and (
            isinstance(df, (pl.DataFrame, pl.dataframe.frame.DataFrame))
        ):
            df = df.with_columns(pl.Series(name=split_column, values=groups))
        else:
            df[split_column] = groups
        for i, split in enumerate(splits):
            if HAS_POLARS and (
                isinstance(df, (pl.DataFrame, pl.dataframe.frame.DataFrame))
            ):
                split_df = df.filter(pl.col(split_column) == i).drop(split_column)
            else:
                split_df = df[df[split_column] == i].drop(split_column, axis=1)
            result_dfs[split.name] = split_df
        return {
            split.name: result_dfs[split.name] for split in training_dataset_obj.splits
        }

    def _time_series_split(
        self,
        df: pd.DataFrame | pl.DataFrame,
        training_dataset_obj: TrainingDataset,
        event_time: str,
        drop_event_time: bool = False,
    ) -> dict[str, pd.DataFrame | pl.DataFrame]:
        result_dfs = {}
        for split in training_dataset_obj.splits:
            if len(df[event_time]) > 0:
                result_df = df[
                    [
                        split.start_time
                        <= util._convert_event_time_to_timestamp(t)
                        < split.end_time
                        for t in df[event_time]
                    ]
                ]
            else:
                # if df[event_time] is empty, it returns an empty dataframe
                result_df = df
            if drop_event_time:
                result_df = result_df.drop([event_time], axis=1)
            result_dfs[split.name] = result_df
        return result_dfs

    def _write_training_dataset(
        self,
        training_dataset: TrainingDataset,
        dataset: query.Query | pd.DataFrame | pl.DataFrame,
        user_write_options: dict[str, Any],
        save_mode: str,
        feature_view_obj: feature_view.FeatureView | None = None,
        to_df: bool = False,
        transformation_context: dict[str, Any] = None,
    ) -> job.Job | Any:
        if not feature_view_obj and not isinstance(dataset, query.Query):
            raise Exception(
                "Currently only query based training datasets are supported by the Python engine"
            )

        try:
            from hsfs.core import arrow_flight_client

            arrow_flight_client_imported = True
        except ImportError:
            arrow_flight_client_imported = False

        # The Query Service create-training-dataset action does not receive the
        # training dataset's sink and always materializes to the default HopsFS
        # location.
        # If the training dataset targets an external connector or specifies a
        # non-empty sink path, use the Spark materialization job instead.
        has_user_supplied_sink = (
            training_dataset.training_dataset_type == training_dataset.EXTERNAL
            or bool(training_dataset.data_source and training_dataset.data_source.path)
        )

        if (
            arrow_flight_client_imported
            and arrow_flight_client._is_query_supported(dataset, user_write_options)
            and len(training_dataset.splits) == 0
            and feature_view_obj
            and len(feature_view_obj.transformation_functions) == 0
            and training_dataset.data_format == "parquet"
            and not transformation_context
            and not has_user_supplied_sink
        ):
            query_obj, _ = dataset._prep_read(False, user_write_options)
            return util._run_with_loading_animation(
                "Materializing data to Hopsworks, using Hopsworks Feature Query Service",
                arrow_flight_client._get_instance()._create_training_dataset,
                feature_view_obj,
                training_dataset,
                query_obj,
                user_write_options.get("arrow_flight_config", {}),
            )

        # As for creating a feature group, users have the possibility of passing
        # a spark_job_configuration object as part of the user_write_options with the key "spark"
        spark_job_configuration = user_write_options.pop("spark", None)

        # Pass transformation context to the training dataset job
        if transformation_context:
            raise FeatureStoreException(
                "Cannot pass transformation context to training dataset materialization job from the Python Kernel. Please use the Spark Kernel."
            )

        td_app_conf = training_dataset_job_conf.TrainingDatasetJobConf(
            query=dataset,
            overwrite=(save_mode == "overwrite"),
            write_options=user_write_options,
            spark_job_configuration=spark_job_configuration,
        )

        if feature_view_obj:
            fv_api = feature_view_api.FeatureViewApi(feature_view_obj.featurestore_id)
            td_job = fv_api._compute_training_dataset(
                feature_view_obj.name,
                feature_view_obj.version,
                training_dataset.version,
                td_app_conf,
            )
        else:
            td_api = training_dataset_api.TrainingDatasetApi(
                training_dataset.feature_store_id
            )
            td_job = td_api._compute(training_dataset, td_app_conf)
        print(
            f"Training dataset job started successfully, you can follow the progress at \n{util._get_job_url(td_job.href)}"
        )

        td_job._wait_for_job(
            await_termination=user_write_options.get("wait_for_job", True)
        )
        return td_job

    def _return_dataframe_type(
        self, dataframe: pd.DataFrame | pl.DataFrame, dataframe_type: str
    ) -> pd.DataFrame | pl.DataFrame | np.ndarray | list[list[Any]]:
        """Returns a dataframe of particular type.

        Parameters:
            dataframe: Input dataframe
            dataframe_type: Type of dataframe to be returned

        Returns:
            DataFrame of required type.
        """
        if dataframe_type.lower() in ["default", "pandas"]:
            return dataframe
        if dataframe_type.lower() == "polars":
            if not HAS_POLARS:
                raise ModuleNotFoundError(polars_not_installed_message)
            if not (isinstance(dataframe, (pl.DataFrame, pl.Series))):
                return pl.from_pandas(dataframe)
            return dataframe
        if dataframe_type.lower() == "numpy":
            return dataframe.values
        if dataframe_type.lower() == "python":
            return dataframe.values.tolist()

        raise TypeError(
            f"Dataframe type `{dataframe_type}` not supported on this platform."
        )

    def _is_spark_dataframe(
        self, dataframe: pd.DataFrame | pl.DataFrame
    ) -> Literal[False]:
        return False

    def _save_stream_dataframe(
        self,
        feature_group: FeatureGroup | ExternalFeatureGroup,
        dataframe: pd.DataFrame | pl.DataFrame,
        query_name: str | None,
        output_mode: str | None,
        await_termination: bool,
        timeout: int | None,
        write_options: dict[str, Any] | None,
    ) -> None:
        raise NotImplementedError(
            "Stream ingestion is not available on Python environments, because it requires Spark as engine."
        )

    def _update_table_schema(
        self, feature_group: FeatureGroup | ExternalFeatureGroup
    ) -> None:
        _job = self._feature_group_api._update_table_schema(feature_group)
        _job._wait_for_job(await_termination=True)

    def _get_app_options(
        self, user_write_options: dict[str, Any] | None = None
    ) -> ingestion_job_conf.IngestionJobConf:
        """Generate the options that should be passed to the application doing the _ingestion.

        Options should be data format, data options to read the input dataframe and
        insert options to be passed to the insert method.

        Users can pass Spark configurations to the save/insert method
        Property name should match the value in the JobConfiguration.__init__
        """
        spark_job_configuration = (
            user_write_options.pop("spark", None) if user_write_options else None
        )

        return ingestion_job_conf.IngestionJobConf(
            data_format="PARQUET",
            data_options=[],
            write_options=user_write_options or {},
            spark_job_configuration=spark_job_configuration,
        )

    def _add_file(self, file: str | None, distribute=True) -> str | None:
        if not file:
            return file

        # This is used for unit testing
        if not file.startswith("file://"):
            file = "hdfs://" + file

        local_file = os.path.join(constants._temp_dir(), os.path.basename(file))
        if not os.path.exists(local_file):
            content_stream = self._dataset_api.read_content(
                file, util._get_dataset_type(file)
            )
            bytesio_object = BytesIO(content_stream.content)
            # Write the stuff
            with open(local_file, "wb") as f:
                f.write(bytesio_object.getbuffer())
        return local_file

    def _shallow_copy_dataframe(
        self, dataframe: pd.DataFrame | pl.DataFrame
    ) -> pd.DataFrame | pl.DataFrame:
        if HAS_POLARS and (
            isinstance(dataframe, (pl.DataFrame, pl.dataframe.frame.DataFrame))
        ):
            return dataframe.clone()
        if HAS_PANDAS and isinstance(dataframe, pd.DataFrame):
            return dataframe.copy(deep=False)
        raise ValueError(
            f"Dataframe type {type(dataframe)} not supported in the Python engine."
        )

    def _concat_dataframes(
        self, dataframes: list[pd.DataFrame | pl.DataFrame]
    ) -> pd.DataFrame | pl.DataFrame:
        """Horizontally concatenate a list of dataframes.

        Parameters:
            dataframes: List of dataframes to concatenate.

        Returns:
            The concatenated dataframe.
        """
        if HAS_POLARS and isinstance(dataframes[0], pl.DataFrame):
            return pl.concat(dataframes, how="horizontal")
        return pd.concat(dataframes, axis=1)

    def _apply_udf_on_dataframe(
        self,
        udf: HopsworksUdf,
        dataframe: pd.DataFrame | pl.DataFrame,
        online: bool = False,
        engine_type: str | None = None,
        input_types: dict[str, Any] | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        """Apply a UDF to a dataframe.

        Internal helper. The result contains only the transformed output
        columns, not the merged input plus outputs. The chained-TF scheduler
        in `TransformationFunctionEngine` merges the result back into the
        source DataFrame after every TF in the chain completes. External
        callers should not depend on the result carrying the full DataFrame.

        Parameters:
            udf: The UDF to apply.
            dataframe: The dataframe to apply the UDF to.
            online: Whether the UDF is being applied in online serving context.
            engine_type: Override the engine type instead of auto-detecting it.
            input_types: The declared Arrow type of each input of an Arrow UDF by feature name.

        Returns:
            A new DataFrame containing only the transformed output columns,
            indexed by the input DataFrame's index.
        """
        execution_mode = udf.execution_mode._get_current_execution_mode(online=online)
        if execution_mode == UDFExecutionMode.ARROW:
            return self._apply_arrow_udf(
                hopsworks_udf=udf,
                dataframe=dataframe,
                engine_type=engine_type,
                input_types=input_types,
            )
        if execution_mode == UDFExecutionMode.PANDAS:
            return self._apply_pandas_udf(
                hopsworks_udf=udf,
                dataframe=dataframe,
                online=online,
                engine_type=engine_type,
            )
        return self._apply_python_udf(
            hopsworks_udf=udf,
            dataframe=dataframe,
            online=online,
            engine_type=engine_type,
        )

    def _apply_arrow_udf(
        self,
        hopsworks_udf: HopsworksUdf,
        dataframe: pd.DataFrame | pl.DataFrame,
        engine_type: str | None = None,
        input_types: dict[str, Any] | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        """Apply an Arrow UDF to a dataframe.

        A polars dataframe is passed and returned without a conversion to pandas.
        An input of a declared type is cast to it, as it is online.

        Returns:
            A dataframe of the same kind with the transformed columns only.

        Raises:
            hopsworks.client.exceptions.TransformationFunctionException: If a feature has no Arrow type, or the result is not what the UDF declares.
        """
        features = hopsworks_udf.transformation_features
        result = arrow_udf._call_like_inputs(
            # Never the online wrapper: it leaves NaN in place, and a dataframe column has to hold one kind of missing value.
            hopsworks_udf._get_udf(online=False, engine_type=engine_type),
            [dataframe[feature] for feature in features],
            hopsworks_udf.output_column_names,
            hopsworks_udf.function_name,
            [(input_types or {}).get(feature) for feature in features],
        )
        return result.to_frame() if len(hopsworks_udf.return_types) == 1 else result

    def _apply_python_udf(
        self,
        hopsworks_udf: HopsworksUdf,
        dataframe: pd.DataFrame | pl.DataFrame,
        online: bool = False,
        engine_type: str | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        """Apply a python udf to a dataframe.

        Parameters:
            transformation_functions: List of transformation functions.
            dataset: A pandas or polars dataframe.

        Returns:
            A pandas dataframe with the transformed data.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If any of the features mentioned in the transformation function is not present in the Feature View.
        """
        udf = hopsworks_udf._get_udf(online=online, engine_type=engine_type)

        transformed_data = (
            pd.DataFrame() if isinstance(dataframe, pd.DataFrame) else pl.DataFrame()
        )

        if isinstance(dataframe, pd.DataFrame):
            # Use zip-based iteration instead of dataframe.apply(axis=1) to
            # avoid per-row pandas overhead. .tolist() converts to native Python
            # types, avoiding numpy scalar overhead inside the UDF.
            features = hopsworks_udf.transformation_features
            col_lists = [dataframe[f].tolist() for f in features]
            results = [udf(*vals) for vals in zip(*col_lists, strict=False)]

            if len(hopsworks_udf.return_types) > 1:
                transformed_data = pd.DataFrame(
                    results,
                    columns=hopsworks_udf.output_column_names,
                    index=dataframe.index,
                )
            else:
                transformed_data = pd.DataFrame(
                    {hopsworks_udf.output_column_names[0]: results},
                    index=dataframe.index,
                )
        elif HAS_POLARS and (
            isinstance(dataframe, (pl.DataFrame, pl.dataframe.frame.DataFrame))
        ):
            # Dynamically creating lambda function so that we do not need to loop though to extract features required for the udf.
            # This is done because polars 'map_rows' provides rows as tuples to the udf.
            transformation_features = ", ".join(
                [
                    f"x[{dataframe.columns.index(feature)}]"
                    for feature in hopsworks_udf.transformation_features
                ]
            )
            feature_mapping_wrapper = eval(
                f"lambda x: udf({transformation_features})", locals()
            )
            transformed_features = dataframe.map_rows(feature_mapping_wrapper)
            transformed_data = transformed_data.with_columns(
                transformed_features.rename(
                    dict(
                        zip(
                            transformed_features.columns,
                            hopsworks_udf.output_column_names,
                            strict=False,
                        )
                    )
                )
            )
        return transformed_data

    def _apply_pandas_udf(
        self,
        hopsworks_udf: HopsworksUdf,
        dataframe: pd.DataFrame | pl.DataFrame,
        online: bool = False,
        engine_type: str | None = None,
    ) -> pd.DataFrame | pl.DataFrame:
        """Apply a pandas udf to a dataframe.

        Parameters:
            transformation_functions: List of transformation functions.
            dataset: A pandas or polars dataframe.

        Returns:
            A pandas dataframe with the transformed data.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If any of the features mentioned in the transformation function is not present in the Feature View.
        """
        # Cast to pandas if polars dataframe to avoid errors when applying the pandas UDF.
        if HAS_POLARS and (
            isinstance(dataframe, (pl.DataFrame, pl.dataframe.frame.DataFrame))
        ):
            # Converting polars dataframe to pandas because currently we support only pandas UDF's as transformation functions.
            if HAS_PYARROW:
                dataframe = dataframe.to_pandas(
                    use_pyarrow_extension_array=True
                )  # Zero copy if pyarrow extension can be used.
            else:
                dataframe = dataframe.to_pandas(use_pyarrow_extension_array=False)

        transformed_data = pd.DataFrame()

        if len(hopsworks_udf.return_types) > 1:
            transformed_data[hopsworks_udf.output_column_names] = (
                hopsworks_udf._get_udf(online=online, engine_type=engine_type)(
                    *(
                        [
                            dataframe[feature]
                            for feature in hopsworks_udf.transformation_features
                        ]
                    )
                ).set_index(dataframe.index)
            )
        else:
            transformed_data[hopsworks_udf.output_column_names[0]] = (
                hopsworks_udf._get_udf(online=online, engine_type=engine_type)(
                    *(
                        [
                            dataframe[feature]
                            for feature in hopsworks_udf.transformation_features
                        ]
                    )
                ).set_axis(dataframe.index)
            )
        return transformed_data

    @staticmethod
    def _get_unique_values(
        feature_dataframe: pd.DataFrame | pl.DataFrame, feature_name: str
    ) -> np.ndarray:
        return feature_dataframe[feature_name].unique()

    @staticmethod
    def _iter_dataframe_rows(
        dataframe: pd.DataFrame | pl.DataFrame,
    ) -> Iterator[dict[str, Any]]:
        if isinstance(dataframe, pd.DataFrame):
            # itertuples returns Python NamedTuple; convert to dict to serialize via Avro
            for row in dataframe.itertuples(index=False):
                yield row._asdict()
        else:
            yield from dataframe.iter_rows(named=True)

    @staticmethod
    def _produce_row_kafka(
        feature_group: FeatureGroup | ExternalFeatureGroup,
        producer: Any,
        row: dict[str, Any],
        headers: dict[str, bytes],
        feature_writers: dict[str, Any],
        writer: Any,
        acked: Any,
        offline_write_options: dict[str, Any],
    ) -> None:
        encoded_row = kafka_engine._encode_row(feature_writers, writer, row)
        key = "".join([str(row[pk]) for pk in sorted(feature_group.primary_key)])
        kafka_engine._kafka_produce(
            producer=producer,
            key=key,
            encoded_row=encoded_row,
            topic_name=feature_group._online_topic_name,
            headers=headers,
            acked=acked,
            debug_kafka=offline_write_options.get("debug_kafka", False),
        )

    @staticmethod
    def _produce_encoded_row_kafka(
        feature_group: FeatureGroup | ExternalFeatureGroup,
        producer: Any,
        encoded_row: tuple[bytes, str],
        headers: dict[str, bytes],
        acked: Any,
        offline_write_options: dict[str, Any],
    ) -> None:
        payload, key = encoded_row
        kafka_engine._kafka_produce(
            producer=producer,
            key=key,
            encoded_row=payload,
            topic_name=feature_group._online_topic_name,
            headers=headers,
            acked=acked,
            debug_kafka=offline_write_options.get("debug_kafka", False),
        )

    def _write_dataframe_kafka(
        self,
        feature_group: FeatureGroup | ExternalFeatureGroup,
        dataframe: pd.DataFrame | pl.DataFrame,
        offline_write_options: dict[str, Any],
        storage: str | None,
    ) -> None:
        """Produce `dataframe` to the online topic of `feature_group`.

        `storage` is the destination of the records: `"online"` when only OnlineFS is
        meant to ingest them, `"offline"` when only the offline materialization job is,
        `None` when both are.
        It travels with every record as the Kafka storage header, except that a row the
        online store has no use for is marked `"offline"` individually.
        """
        # Compute per-row online flags before building the Avro schema so the
        # marker never enters the writer and avoids column name mangling.
        online_flags = None
        if (
            feature_group.online_enabled
            and storage in [None, kafka_engine._STORAGE_ONLINE]
            and offline_write_options.get("online_ingestion_options", {}).get(
                "mark_online_rows", True
            )
        ):
            online_flags = self._mark_online_rows(feature_group, dataframe)

        # n_rows counts the records produced, num_entries those OnlineFS is meant to ingest.
        if offline_write_options.get("online_ingestion_options", {}).get(
            "disable_online_ingestion_count", False
        ):
            n_rows = num_entries = None
        else:
            n_rows = len(dataframe)
            num_entries = n_rows if online_flags is None else sum(online_flags)
            if storage == kafka_engine._STORAGE_ONLINE:
                n_rows = num_entries

        producer, headers, feature_writers, writer = kafka_engine._get_kafka_resources(
            feature_group,
            offline_write_options,
            num_entries=num_entries,
            storage=storage,
        )
        # A skipped row is left out of the online ingestion, by its count and by carrying no ingestion id: OnlineFS before 2.4 reports nothing for a record it skips, so counting it would leave the ingestion short forever.
        offline_row_headers = {
            key: value for key, value in headers.items() if key != "onlineIngestionId"
        }
        offline_row_headers["storage"] = kafka_engine._STORAGE_OFFLINE_HEADER

        acked, progress_bar = (
            kafka_engine._build_ack_callback_and_optional_progress_bar(
                n_rows=n_rows,
                is_multi_part_insert=feature_group._multi_part_insert,
                offline_write_options=offline_write_options,
            )
        )

        encoded_rows = kafka_engine._prepare_native_rows(feature_group, dataframe)
        if encoded_rows is not None and kafka_engine._is_native_producer(producer):
            kafka_engine._produce_native_rows(
                producer,
                encoded_rows,
                headers,
                None
                if storage == kafka_engine._STORAGE_ONLINE
                else offline_row_headers,
                online_flags,
                progress_bar,
            )
        else:
            native_rows = (
                None
                if encoded_rows is None
                else kafka_engine._encoded_row_pairs(encoded_rows)
            )

            # loop over rows
            for row, online_flag in zip(
                self._iter_dataframe_rows(dataframe)
                if native_rows is None
                else native_rows,
                online_flags if online_flags is not None else itertools.repeat(None),
                strict=False,
            ):
                # A row the online store has no use for goes to the offline table alone, so
                # override the destination of the write for that row only.
                # Rows that do belong online keep the headers of the write: they are the common
                # case, and leaving the header out of them is what keeps the default insert cheap
                # on the wire.
                row_headers = headers
                if online_flag is not None and not online_flag:
                    if storage == kafka_engine._STORAGE_ONLINE:
                        # Online-only write — nobody would read the row, so do not produce it.
                        continue
                    row_headers = offline_row_headers

                if native_rows is None:
                    self._produce_row_kafka(
                        feature_group,
                        producer,
                        row,
                        row_headers,
                        feature_writers,
                        writer,
                        acked,
                        offline_write_options,
                    )
                else:
                    self._produce_encoded_row_kafka(
                        feature_group,
                        producer,
                        row,
                        row_headers,
                        acked,
                        offline_write_options,
                    )

        # make sure producer blocks and everything is delivered
        if not feature_group._multi_part_insert:
            kafka_engine._flush_producer(producer, progress_bar)
            del producer
            progress_bar.close()

        kafka_engine._wait_for_online_ingestion(
            feature_group, headers, offline_write_options
        )

    def _delete_dataframe_kafka(
        self,
        feature_group: FeatureGroup | ExternalFeatureGroup,
        dataframe: pd.DataFrame | pl.DataFrame,
        offline_write_options: dict[str, Any],
    ) -> None:
        # Produce an online delete tombstone for every row in `dataframe`.
        # Each message carries the row encoded against the feature group Avro
        # schema plus an `operation: delete` header; OnlineFS deletes the row by
        # primary key and ignores the values. `dataframe` needs to carry only the
        # primary key: non-key fields are filled with null so the record serializes.
        fill_values = kafka_engine._online_delete_fill_values(feature_group)
        n_rows = (
            None
            if offline_write_options.get("online_ingestion_options", {}).get(
                "disable_online_ingestion_count", False
            )
            else len(dataframe)
        )
        # The tombstone is for OnlineFS alone: remove_rows has already applied the offline
        # delete directly to the table, so the storage header keeps the materialization job
        # from re-inserting the key the delete removed.
        # `operation` is what makes it a delete rather than an upsert: OnlineFsHandler.getRow
        # turns it into Row.delete.
        # The materialization job also drops records carrying it, which is what protects the
        # offline table against tombstones from clients that predate the storage header.
        producer, headers, feature_writers, writer = kafka_engine._get_kafka_resources(
            feature_group,
            offline_write_options,
            num_entries=n_rows,
            storage=kafka_engine._STORAGE_ONLINE,
        )

        acked, progress_bar = (
            kafka_engine._build_ack_callback_and_optional_progress_bar(
                n_rows=n_rows,
                is_multi_part_insert=feature_group._multi_part_insert,
                offline_write_options=offline_write_options,
            )
        )

        row_headers = {**headers, "operation": b"delete"}

        # Build the tombstone from the primary key only: null every non-key
        # field and keep just the caller's primary-key values. Any other columns
        # in `delete_df` are ignored for the online delete (OnlineFS deletes by
        # primary key and discards the values), so a stale or unserializable
        # non-key value cannot fail the tombstone after the offline delete has
        # already committed.
        encoded_rows = kafka_engine._prepare_native_rows(
            feature_group, dataframe, primary_key_only=True
        )
        if encoded_rows is not None and kafka_engine._is_native_producer(producer):
            kafka_engine._produce_native_rows(
                producer, encoded_rows, row_headers, None, None, progress_bar
            )
        elif encoded_rows is None:
            for row in self._iter_dataframe_rows(dataframe):
                row = {
                    **fill_values,
                    **{pk: row[pk] for pk in feature_group.primary_key},
                }
                self._produce_row_kafka(
                    feature_group,
                    producer,
                    row,
                    row_headers,
                    feature_writers,
                    writer,
                    acked,
                    offline_write_options,
                )
        else:
            for encoded_row in kafka_engine._encoded_row_pairs(encoded_rows):
                self._produce_encoded_row_kafka(
                    feature_group,
                    producer,
                    encoded_row,
                    row_headers,
                    acked,
                    offline_write_options,
                )

        kafka_engine._flush_producer(producer, progress_bar)
        del producer
        if progress_bar is not None:
            progress_bar.close()

        # wait for online ingestion so callers that set wait_for_online_ingestion do not
        # return before OnlineFS has applied the deletes (matches the insert path).
        kafka_engine._wait_for_online_ingestion(
            feature_group, headers, offline_write_options
        )

    def _run_materialization_job(
        self,
        feature_group: FeatureGroup | ExternalFeatureGroup,
        dataframe: pd.DataFrame | pl.DataFrame,
        offline_write_options: dict[str, Any],
        storage: str | None,
    ) -> job.Job | None:
        initial_check_point = ""

        online_only = storage == kafka_engine._STORAGE_ONLINE
        if not feature_group._multi_part_insert and not online_only:
            # set initial_check_point to the current offset
            initial_check_point = kafka_engine._kafka_get_offsets(
                topic_name=feature_group._online_topic_name,
                feature_store_id=feature_group.feature_store_id,
                offline_write_options=offline_write_options,
                high=True,
            )

        self._write_dataframe_kafka(
            feature_group, dataframe, offline_write_options, storage
        )

        # An online-only write is written for OnlineFS alone and carries a storage header
        # the materialization job skips, so running that job would materialize nothing.
        if online_only:
            return None

        # start materialization job if not an external feature group, otherwise return None
        if isinstance(feature_group, ExternalFeatureGroup):
            return None
        # if topic didn't exist, always run the materialization job to reset the offsets except if it's a multi insert
        if not initial_check_point and not feature_group._multi_part_insert:
            if self._start_offline_materialization(offline_write_options):
                warnings.warn(
                    "This is the first ingestion after an upgrade or backup/restore, running materialization job even though `start_offline_materialization` was set to `False`.",
                    util.FeatureGroupWarning,
                    stacklevel=1,
                )
            # set the initial_check_point to the lowest offset (it was not set previously due to topic not existing)
            initial_check_point = kafka_engine._kafka_get_offsets(
                topic_name=feature_group._online_topic_name,
                feature_store_id=feature_group.feature_store_id,
                offline_write_options=offline_write_options,
                high=False,
            )
            now = datetime.now(timezone.utc)
            feature_group.materialization_job.run(
                args=feature_group.materialization_job.config.get("defaultArgs", "")
                + (
                    f" -initialCheckPointString {initial_check_point}"
                    if initial_check_point
                    else ""
                ),
                await_termination=offline_write_options.get("wait_for_job", False),
            )
            self._schedule_materialization(feature_group, offline_write_options, now)

        elif self._start_offline_materialization(offline_write_options):
            if not offline_write_options.get(
                "skip_offsets", False
            ) and self._job_api.last_execution(
                feature_group.materialization_job
            ):  # always skip offsets if executing job for the first time
                # don't provide the current offsets (read from where the job last left off)
                initial_check_point = ""
            # provide the initial_check_point as it will reduce the read amplification of materialization job
            feature_group.materialization_job.run(
                args=feature_group.materialization_job.config.get("defaultArgs", "")
                + (
                    f" -initialCheckPointString {initial_check_point}"
                    if initial_check_point
                    else ""
                ),
                await_termination=offline_write_options.get("wait_for_job", False),
            )

        if "offline_backfill_every_hr" in offline_write_options:
            # Set only by the insert that creates the group. The branch above attaches it
            # only when the topic did not exist yet, but a new group's topic already exists.
            self._schedule_materialization(
                feature_group, offline_write_options, datetime.now(timezone.utc)
            )

        return feature_group.materialization_job

    @staticmethod
    def _schedule_materialization(
        feature_group: FeatureGroup,
        offline_write_options: dict[str, Any],
        now: datetime,
    ) -> None:
        offline_backfill_every_hr = offline_write_options.pop(
            "offline_backfill_every_hr", None
        )
        if not offline_backfill_every_hr:
            _logger.info("Materialisation job was not scheduled.")
            return
        if isinstance(offline_backfill_every_hr, str):
            cron_expression = offline_backfill_every_hr
        else:
            # The scheduler accepts only 0 in the seconds field. Quartz reads `h/n` as
            # "from hour h", so start at h mod n to fire every n hours all day long.
            every = offline_backfill_every_hr
            cron_expression = f"0 {now.minute} {now.hour % every}/{every} ? * * *"
        feature_group.materialization_job.schedule(
            cron_expression=cron_expression,
            # added 2 seconds after the current time to avoid retriggering the job directly
            start_time=now + timedelta(seconds=2),
        )

    @staticmethod
    def _cast_columns(
        df: pd.DataFrame, schema: list[feature.Feature], online: bool = False
    ) -> pd.DataFrame:
        for _feat in schema:
            if not online:
                df[_feat.name] = _cast_column_to_offline_type(
                    df[_feat.name], _feat.type
                )
            else:
                df[_feat.name] = _cast_column_to_online_type(
                    df[_feat.name], _feat.online_type
                )
        return df

    @staticmethod
    def _is_connector_type_supported(connector_type: str) -> bool:
        return connector_type in [
            sc.StorageConnector.HOPSFS,
            sc.StorageConnector.S3,
            sc.StorageConnector.KAFKA,
        ]

    @staticmethod
    def _start_offline_materialization(offline_write_options: dict[str, Any]) -> bool:
        if offline_write_options is not None:
            if "start_offline_materialization" in offline_write_options:
                return offline_write_options.get("start_offline_materialization")
            if "start_offline_backfill" in offline_write_options:
                return offline_write_options.get("start_offline_backfill")
            return True
        return True

    @staticmethod
    def _convert_feature_log_to_df(
        feature_log: list[Any]
        | list[list[Any]]
        | pd.DataFrame
        | pl.DataFrame
        | list[dict[str, Any]]
        | dict[str, Any],
        cols: list[str],
    ) -> pd.DataFrame:
        """Function that converts the feature log to a pandas dataframe.

        In case the feature log is a list of lists, list of numpy arrays, list of dictionaries, pandas dataframe, polars dataframe, pandas series or a polars series it is directly converted to a pandas dataframe.
        If the feature_log is `None` and cols are provided an empty dataframe with the provided columns is returned.

        Parameters:
            feature_log: Feature log provided by the user.
            cols: List of expected features in the logging dataframe.

        Returns:
            A pandas dataframe with the feature log that contains the expected features.
        """
        if feature_log is None and cols:
            return pd.DataFrame(columns=cols)
        if not (
            isinstance(feature_log, (list, pd.DataFrame, pd.Series))
            or (HAS_POLARS and isinstance(feature_log, (pl.DataFrame, pl.Series)))
            or (HAS_NUMPY and isinstance(feature_log, np.ndarray))
        ):
            raise ValueError(f"Type '{type(feature_log)}' not accepted")
        if isinstance(feature_log, list) or (
            HAS_NUMPY and isinstance(feature_log, np.ndarray)
        ):
            if all(isinstance(item, dict) for item in feature_log):
                return pd.DataFrame(feature_log)
            Engine._validate_logging_list(feature_log, cols)
            return pd.DataFrame(feature_log, columns=cols)
        if HAS_POLARS and isinstance(feature_log, pl.DataFrame):
            return feature_log.clone().to_pandas()
        if isinstance(feature_log, pd.DataFrame):
            return feature_log.copy(deep=False).reset_index(drop=True)
        if HAS_POLARS and isinstance(feature_log, pl.Series):
            return feature_log.to_frame().to_pandas().reset_index(drop=True)
        if isinstance(feature_log, pd.Series):
            return feature_log.to_frame().reset_index(drop=True)
        return None

    @staticmethod
    def _validate_logging_list(
        feature_log: list[list[Any]] | list[Any], cols: list[str]
    ) -> None:
        """Function to check if the provided list has the same number of features/labels as expected.

        If the feature_log provided is a list then it is considered as a single feature (column).

        Parameters:
            feature_log: List of features/labels provided for logging.
            cols: List of expected features in the logging dataframe.
        """
        if isinstance(feature_log[0], list) or (
            HAS_NUMPY and isinstance(feature_log[0], np.ndarray)
        ):
            provided_len = len(feature_log[0])
        else:
            provided_len = 1
        assert provided_len == len(cols), (
            f"Expecting {len(cols)} features/labels but {provided_len} provided."
        )

    @staticmethod
    def _get_logging_metadata(
        size=None,
        td_col_name: str | None = None,
        time_col_name: str | None = None,
        model_col_name: str | None = None,
        training_dataset_version: int | None = None,
        model_name: str | None = None,
        model_version: int | None = None,
    ):
        batch = True
        if size is None:
            size = 1
            batch = False

        now = datetime.now()
        metadata = {
            td_col_name: [
                training_dataset_version if training_dataset_version else pd.NA
                for _ in range(size)
            ],
            model_col_name: [model_name for _ in range(size)],
            time_col_name: pd.Series([now for _ in range(size)]),
            constants.FEATURE_LOGGING.LOG_ID_COLUMN_NAME: [
                str(uuid.uuid4()) for _ in range(size)
            ],
        }
        # Legacy (pre-FSTORE-1871) logging feature groups carry the version inside the
        # hsml_model value and have no model_version column to receive it.
        if model_col_name != constants.FEATURE_LOGGING.LEGACY_MODEL_COLUMN_NAME:
            metadata[constants.FEATURE_LOGGING.MODEL_VERSION_COLUMN_NAME] = [
                str(model_version) for _ in range(size)
            ]

        if not batch:
            for k, v in metadata.items():
                metadata[k] = v[0]
        return metadata

    def _get_feature_logging_df(
        self,
        logging_data: pd.DataFrame
        | pl.DataFrame
        | list[list[Any]]
        | list[dict[str, Any]]
        | np.ndarray = None,
        logging_feature_group_features: list[feature.Feature] = None,
        logging_feature_group_feature_names: list[str] = None,
        logging_features: list[str] = None,
        transformed_features: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list[Any]]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[Any],
        ]
        | None = None,
        untransformed_features: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        predictions: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        serving_keys: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        helper_columns: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        request_parameters: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        event_time: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        request_id: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        extra_logging_features: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            str,
            list[str],
        ]
        | None = None,
        td_col_name: str | None = None,
        time_col_name: str | None = None,
        model_col_name: str | None = None,
        training_dataset_version: int | None = None,
        model_name: str | None = None,
        model_version: int | None = None,
    ) -> tuple[pd.DataFrame, list[str], list[str]]:
        """Function that combines all the logging components into a single pandas dataframe that can be logged to the feature store.

        Parameters:
            logging_data: Feature log provided by the user.
            logging_feature_group_features: List of features in the logging feature group.
            logging_feature_group_feature_names: The names of the logging feature group features.
            logging_features: The names of the logging features, this excludes the names of all metadata columns.
            transformed_features: Tuple of transformed features to be logged, transformed feature names and a log component name (a constant named "transformed_features").
            untransformed_features: Tuple of untransformed features, feature names and log component name (a constant named "untransformed_features").
            predictions: Tuple of predictions, prediction names and log component name (a constant named "predictions").
            serving_keys: Tuple of serving keys, serving key names and log component name (a constant named "serving_keys").
            helper_columns: Tuple of helper columns, helper column names and log component name (a constant named "helper_columns").
            request_parameters: Tuple of request parameters, request parameter names and log component name (a constant named "request_parameters").
            event_time: Tuple of event time, event time column name and log component name (a constant named "event_time").
            request_id: Tuple of request id, request id column name and log component name (a constant named "request_id").
            extra_logging_features: Tuple of extra logging features, extra logging feature names and log component name (a constant named "extra_logging_features").
            td_col_name: Name of the training dataset version column.
            time_col_name: Name of the event time column.
            model_col_name: Name of the model column.
            training_dataset_version: Version of the training dataset.
            model_name: Name of the model.
            model_version: Version of the model.

        Returns:
            A tuple of (dataframe, additional_feature_names, missing_feature_names).
        """
        if logging_data is not None:
            try:
                logging_df = Engine._convert_feature_log_to_df(
                    logging_data, logging_features
                )
            except AssertionError as e:
                raise FeatureStoreException(
                    f"Error logging data `{constants.FEATURE_LOGGING.LOGGING_DATA}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.LOGGING_DATA}` to ensure that it has the following features : {logging_features}."
                ) from e
        else:
            logging_df = None

        # Iterate through all logging components validate them and collect them into a single dataframe.
        for data, feature_names, log_component_name in [
            transformed_features,
            untransformed_features,
            predictions,
            serving_keys,
            helper_columns,
            request_id,
            request_parameters,
            event_time,
            extra_logging_features,
        ]:
            try:
                df = (
                    Engine._convert_feature_log_to_df(data, feature_names)
                    if data is not None or feature_names
                    else None
                )
            except AssertionError as e:
                raise FeatureStoreException(
                    f"Error logging data `{log_component_name}` do not have all required features. Please check the `{log_component_name}` to ensure that it has the following features : {feature_names}."
                ) from e

            if df is None or df.empty:
                continue
            if logging_df is None or logging_df.empty:
                logging_df = df
            # If one of the logging components has only one row and the other has multiple rows, we repeat the single row to match the length of the other component.
            elif len(df) == 1 and len(logging_df) > 1:
                for col in df.columns:
                    if col not in logging_df.columns:
                        logging_df[col] = (
                            df[col]
                            .loc[df.index.repeat(len(logging_df))]
                            .reset_index(drop=True)
                        )
            elif len(df) != len(logging_df):
                raise FeatureStoreException(
                    f"Length of `{log_component_name}` provided do not match other arguments. Please check the logging data to make sure that all arguments have the same length."
                )
            else:
                for col in df.columns:
                    if col not in logging_df.columns:
                        logging_df[col] = df[col]
                    elif not df[col].isna().all():
                        # If the column already exists in the logging dataframe and the new column has some non-null values, we overwrite the existing column.
                        # Higher precedence is given if the user explicitly passed the logging component.
                        logging_df[col] = df[col]

        # Rename prediction columns to the name they take in the logging feature group
        # (predicted_<label>, or the bare label name for legacy pre-FSTORE-1871 feature groups).
        _, predictions_feature_names, _ = predictions
        if predictions_feature_names:
            prediction_column_names = FeatureLogging._prediction_column_names(
                predictions_feature_names, logging_feature_group_feature_names
            )
            logging_df = logging_df.rename(
                columns={
                    feature_name: target_name
                    for feature_name, target_name in prediction_column_names.items()
                    if target_name != feature_name
                }
            )

        # Creating a json column for request parameters
        request_parameter_data, request_parameter_columns, _ = request_parameters
        missing_request_parameter_columns = set()
        if request_parameter_columns and (
            constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME
            not in logging_df.columns
        ):
            request_parameter_data = Engine._convert_feature_log_to_df(
                request_parameter_data, request_parameter_columns
            )

            # If there are any request parameter columns that are not part of the request parameter data but are present in the logging dataframe, we add them to the request parameter data.
            for col in request_parameter_columns:
                if (
                    request_parameter_data.empty
                    or col not in request_parameter_data.columns
                    or request_parameter_data[col].isna().all()
                ):
                    if col in logging_df.columns:
                        request_parameter_data[col] = logging_df[col]
                    else:
                        request_parameter_data[col] = None
                        missing_request_parameter_columns.add(col)

            logging_df[constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME] = (
                constants.FEATURE_LOGGING.EMPTY_REQUEST_PARAMETER_COLUMN_VALUE
                if request_parameter_data.empty
                else request_parameter_data.apply(
                    lambda x: json.dumps(_request_parameters_json(x)), axis=1
                )
            )

            # Drop any request parameter columns that are not explicitly part of the logging feature group so that they are not logged.
            logging_df.drop(
                [
                    feature
                    for feature in request_parameter_data.columns
                    if feature in logging_df
                    and feature not in logging_feature_group_feature_names
                ],
                axis=1,
                inplace=True,
            )

        # Add meta data columns
        logging_metadata = Engine._get_logging_metadata(
            size=len(logging_df),
            td_col_name=td_col_name,
            time_col_name=time_col_name,
            model_col_name=model_col_name,
            training_dataset_version=training_dataset_version,
            model_name=model_name,
            model_version=model_version,
        )

        for k, v in logging_metadata.items():
            logging_df[k] = pd.Series(v)

        # Find any missing columns in the logging dataframe and set them to None
        # Find any additional columns in the logging dataframe that are not in the logging feature group and ignore them.
        missing_logging_features = (
            set(logging_feature_group_feature_names)
            .difference(set(logging_df.columns))
            .union(missing_request_parameter_columns)
        )
        additional_logging_features = set(logging_df.columns).difference(
            set(logging_feature_group_feature_names)
        )

        # Cast columns to the correct types
        for f in logging_feature_group_features:
            if f.name in logging_df.columns:
                logging_df[f.name] = _cast_column_to_offline_type(
                    logging_df[f.name], f.type
                )

        if missing_logging_features:
            # Set missing columns to None
            for col in missing_logging_features:
                logging_df[col] = None

        missing_event_time_feature = [
            feature.name
            for feature in logging_feature_group_features
            if (feature.type == "timestamp" or feature.type == "date")
            and feature.name in missing_logging_features
        ]

        # Replace NaT with None for event time feature as pd.NaT is not serializable by fastavro.
        if missing_event_time_feature:
            logging_df[missing_event_time_feature] = logging_df[
                missing_event_time_feature
            ].replace({pd.NaT: None})

        return (
            logging_df[logging_feature_group_feature_names],
            additional_logging_features,
            missing_logging_features,
        )

    def _get_feature_logging_list(
        self,
        logging_data: pd.DataFrame
        | pl.DataFrame
        | list[dict[str, Any]]
        | list[list]
        | np.ndarray = None,
        logging_feature_group_features: list[feature.Feature] = None,
        logging_feature_group_feature_names: list[str] = None,
        logging_features: list[str] = None,
        transformed_features: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        untransformed_features: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        predictions: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        serving_keys: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        helper_columns: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        request_parameters: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        request_id: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        event_time: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        extra_logging_features: tuple[
            pd.DataFrame
            | pl.DataFrame
            | list[list]
            | list[dict[str, Any]]
            | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        td_col_name: str | None = None,
        time_col_name: str | None = None,
        model_col_name: str | None = None,
        training_dataset_version: int | None = None,
        model_name: str | None = None,
        model_version: int | None = None,
    ) -> list[dict[str, Any]]:
        """Function that combines all the logging components into a single list of dictionaries that can be logged to send to the inference logger side cart for writing to the feature store.

        Parameters:
            logging_data: Feature log provided by the user.
            logging_feature_group_features: List of features in the logging feature group.
            logging_feature_group_feature_names: The names of the logging feature group features.
            logging_features: The names of the logging features, this excludes the names of all metadata columns.
            transformed_features: Tuple of transformed features to be logged, transformed feature names and a log component name (a constant named "transformed_features").
            untransformed_features: Tuple of untransformed features, feature names and log component name (a constant named "untransformed_features").
            predictions: Tuple of predictions, prediction names and log component name (a constant named "predictions").
            serving_keys: Tuple of serving keys, serving key names and log component name (a constant named "serving_keys").
            helper_columns: Tuple of helper columns, helper column names and log component name (a constant named "helper_columns").
            request_parameters: Tuple of request parameters, request parameter names and log component name (a constant named "request_parameters").
            request_id: Tuple of request id, request id column name and log component name (a constant named "request_id").
            event_time: Tuple of event time, event time column name and log component name (a constant named "event_time").
            extra_logging_features: Tuple of extra logging features, extra logging feature names and log component name
            td_col_name: Name of the training dataset version column.
            time_col_name: Name of the event time column.
            model_col_name: Name of the model column.
            training_dataset_version: Version of the training dataset.
            model_name: Name of the model.
            model_version: Version of the model.

        Returns:
            A list of dictionaries with all the logging components
        """
        _, label_columns, _ = predictions
        # Name each label column takes in the logging feature group (predicted_<label>, or the bare
        # label name for legacy pre-FSTORE-1871 feature groups).
        prediction_column_names = FeatureLogging._prediction_column_names(
            label_columns or [], logging_feature_group_feature_names
        )
        # If any of the logging components is a dataframe, we use the _get_feature_logging_df function to get a dataframe and then _convert it to a list of dictionaries.
        if any(
            (HAS_PANDAS and isinstance(data, pd.DataFrame))
            or (HAS_POLARS and isinstance(data, pl.DataFrame))
            for data, _, _ in [
                (logging_data, logging_feature_group_feature_names, "logging_data"),
                transformed_features,
                untransformed_features,
                predictions,
                serving_keys,
                helper_columns,
                request_parameters,
                event_time,
                extra_logging_features,
                request_id,
            ]
        ):
            logging_data, additional_logging_features, missing_logging_features = (
                self._get_feature_logging_df(
                    logging_data=logging_data,
                    logging_feature_group_features=logging_feature_group_features,
                    logging_feature_group_feature_names=logging_feature_group_feature_names,
                    logging_features=logging_features,
                    transformed_features=transformed_features,
                    untransformed_features=untransformed_features,
                    predictions=predictions,
                    serving_keys=serving_keys,
                    helper_columns=helper_columns,
                    request_parameters=request_parameters,
                    event_time=event_time,
                    request_id=request_id,
                    extra_logging_features=extra_logging_features,
                    td_col_name=td_col_name,
                    time_col_name=time_col_name,
                    model_col_name=model_col_name,
                    training_dataset_version=training_dataset_version,
                    model_name=model_name,
                    model_version=model_version,
                )
            )

            return (
                logging_data.to_dict(orient="records"),
                additional_logging_features,
                missing_logging_features,
            )

        log_vectors: list[dict[Any, str]] = None
        all_missing_columns = set()
        for data, feature_names, log_component_name in [
            (logging_data, logging_features, constants.FEATURE_LOGGING.LOGGING_DATA),
            transformed_features,
            untransformed_features,
            predictions,
            serving_keys,
            helper_columns,
            request_parameters,
            event_time,
            extra_logging_features,
            request_id,
        ]:
            if not data:
                if log_component_name == constants.FEATURE_LOGGING.PREDICTIONS:
                    feature_names = [
                        prediction_column_names.get(
                            name, constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + name
                        )
                        for name in feature_names
                    ]
                all_missing_columns.update(set(feature_names))
                continue
            try:
                # Handle cases where logging data is a list or a dictionary.
                if isinstance(data, (list)):
                    # If not all elements in the row are list or dict, then the data can be single row or a single column.
                    if not all(isinstance(element, (list, dict)) for element in data):
                        # If length of data is same as feature names, then it should be a single row else it is a single column.
                        if len(data) == len(feature_names):
                            data = [data]
                        else:
                            data = [[item] for item in data]
                # If data is dictionary, then it should be a dictionary representing a single row
                elif isinstance(data, dict):
                    data = [data]
                if not all(isinstance(row, dict) for row in data):
                    Engine._validate_logging_list(data, feature_names)
                else:
                    # If all elements in the row are dictionary, then we check if all required features are present in each row and set the missing features to None.
                    for row in data:
                        column_names = (
                            set(row.keys())
                            if log_component_name
                            != constants.FEATURE_LOGGING.LOGGING_DATA
                            else {
                                col
                                if col not in label_columns
                                else prediction_column_names[col]
                                for col in row
                            }
                        )
                        missing_columns = set(feature_names).difference(
                            set(column_names)
                        )
                        all_missing_columns.update(missing_columns)
                        additional_logging_features = set(column_names).difference(
                            feature_names
                        )
                        if missing_columns:
                            _logger.info(
                                f"The following columns : `{'`, `'.join(missing_columns)}` are missing in the logging data provided `{log_component_name}`. Setting them to None."
                            )
                            for col in missing_columns:
                                row[col] = None
                        if additional_logging_features:
                            _logger.info(
                                f"The following columns : `{'`, `'.join(additional_logging_features)}` are additional columns the logging data provided `{log_component_name}` and is not present in the logging feature groups. They will be ignored."
                            )
                            if (
                                log_component_name
                                != constants.FEATURE_LOGGING.REQUEST_PARAMETERS
                            ):  # We do not remove additional request parameter columns here as they are handled later.
                                for col in additional_logging_features:
                                    row.pop(col)

            except AssertionError as e:
                raise FeatureStoreException(
                    f"Error logging data `{log_component_name}` do not have all required features. Please check the `{log_component_name}` to ensure that it has the following features : {feature_names}."
                ) from e

            if log_vectors is None:
                log_vectors = [
                    dict(zip(feature_names, row, strict=False))
                    if not isinstance(row, dict)
                    else row
                    for row in data
                ]
            # If one of the logging components has only one row and the other has multiple rows, we repeat the single row to match the length of the other component.
            elif len(data) == 1:
                for log_vector in log_vectors:
                    log_vector.update(
                        dict(zip(feature_names, data[0], strict=False))
                        if not isinstance(data[0], dict)
                        else data[0]
                    )
            elif len(data) != len(log_vectors):
                if len(log_vectors) != len(data):
                    raise FeatureStoreException(
                        f"Length of `{log_component_name}` provided do not match other arguments. Please check the logging data to make sure that all arguments have the same length."
                    )
            else:
                for log_vector, row in zip(log_vectors, data, strict=False):
                    log_vector.update(
                        dict(zip(feature_names, row, strict=False))
                        if not isinstance(row, dict)
                        else row
                    )

        # rename prediction columns
        _, predictions_feature_names, _ = predictions
        if predictions_feature_names:
            for log_vector in log_vectors:
                for feature_name in predictions_feature_names:
                    target_name = prediction_column_names[feature_name]
                    if feature_name in log_vector and target_name != feature_name:
                        log_vector[target_name] = log_vector.pop(feature_name)

        # Create a json column for request parameters
        request_parameter_data, request_parameter_names, _ = request_parameters
        if request_parameter_names:
            # Get any request parameters that the user passed explicitly.
            if request_parameter_data is not None:
                request_parameter_data = [
                    dict(zip(request_parameter_names, row, strict=False))
                    if not isinstance(row, dict)
                    else row
                    for row in request_parameter_data
                ]
            else:
                request_parameter_data = [{} for _ in range(len(log_vectors))]

            # Iterate through the log vectors and try to parse request parameters from the log vector if they are not explicitly passed by the user.
            for log_vector, passed_rp_data in zip(
                log_vectors, request_parameter_data, strict=False
            ):
                for col in request_parameter_names:
                    if col not in passed_rp_data and col in log_vector:
                        passed_rp_data[col] = log_vector[col]
                        if col not in logging_feature_group_feature_names:
                            # If the request parameter column is not part of the logging feature group, we remove it from the log vector so that it is not logged as a separate column.
                            log_vector.pop(col)

                if (
                    constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME
                    not in log_vector
                    and passed_rp_data
                ):
                    log_vector[
                        constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME
                    ] = json.dumps(passed_rp_data)
                else:
                    log_vector[
                        constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME
                    ] = constants.FEATURE_LOGGING.EMPTY_REQUEST_PARAMETER_COLUMN_VALUE

        # get metadata
        for row in log_vectors:
            row.update(
                Engine._get_logging_metadata(
                    td_col_name=td_col_name,
                    time_col_name=time_col_name,
                    model_col_name=model_col_name,
                    training_dataset_version=training_dataset_version,
                    model_name=model_name,
                    model_version=model_version,
                )
            )

        # Set missing columns any missing columns to None.
        for row in log_vectors:
            for col in all_missing_columns:
                if col not in row:
                    row[col] = None

        # Additional and missing columns are null in this case since we would have thrown expections for these cases.
        return log_vectors, None, None

    @staticmethod
    def _read_feature_log(query, time_col, online: bool = False):
        df = query.read(online=online)
        return df.drop(["log_id", time_col], axis=1)

    def _check_supported_dataframe(self, dataframe: Any) -> bool:
        """Check if a dataframe is supported by the engine.

        Both Pandas and Polars dataframes are supported in the Python Engine.

        Parameters:
            dataframe: A dataframe to check.

        Returns:
            `True` if the dataframe is supported, `False` otherwise.
        """
        if (HAS_POLARS and isinstance(dataframe, pl.DataFrame)) or (
            HAS_PANDAS and isinstance(dataframe, pd.DataFrame)
        ):
            return True
        return None
