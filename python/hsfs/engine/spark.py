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
import hashlib
import json
import os
import re
import shutil
import threading
import urllib.parse
import uuid
import warnings
from datetime import date, datetime, timezone
from typing import TYPE_CHECKING, Any, TypeVar


if TYPE_CHECKING:
    from collections.abc import Callable

    import great_expectations
    from hsfs.constructor import hudi_feature_group_alias
    from hsfs.constructor.filter import Filter, Logic
    from pyspark.rdd import RDD
    from pyspark.sql import DataFrame

import pandas as pd
import tzlocal
from hopsworks_common import constants
from hopsworks_common.core.constants import HAS_NUMPY, HAS_PANDAS
from hsfs.constructor import query

# in case importing in %%local
from hsfs.core.vector_db_client import VectorDbClient


if HAS_NUMPY:
    import numpy as np


try:
    import pyspark
    from pyspark import SparkFiles
    from pyspark.rdd import RDD
    from pyspark.sql import DataFrame, SparkSession, Window
    from pyspark.sql.avro.functions import from_avro, to_avro
    from pyspark.sql.functions import (
        array,
        col,
        concat,
        current_timestamp,
        datediff,
        expr,
        from_json,
        length,
        lit,
        monotonically_increasing_id,
        regexp_replace,
        row_number,
        struct,
        udf,
        unix_millis,
        when,
    )
    from pyspark.sql.types import (
        ArrayType,
        BinaryType,
        BooleanType,
        ByteType,
        DateType,
        DecimalType,
        DoubleType,
        FloatType,
        IntegerType,
        LongType,
        ShortType,
        StringType,
        StructField,
        StructType,
        TimestampNTZType,
        TimestampType,
    )

    if pd.__version__ >= "2.0.0" and pyspark.__version__ < "3.2.3":

        def _iteritems(self):
            return self.items()

        pd.DataFrame.iteritems = _iteritems
except ImportError:
    pass

import logging

from hopsworks_common import client
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.spark_connect_utils import (
    _is_spark_connect_env,
    _is_spark_connect_session,
    _is_spark_dataframe,
)
from hopsworks_common.util import _generate_fully_qualified_feature_name
from hsfs import (
    feature,
    feature_view,
    training_dataset,
    training_dataset_feature,
    util,
)
from hsfs import feature_group as fg_mod
from hsfs.core import (
    dataset_api,
    delta_engine,
    hudi_engine,
    iceberg_engine,
    kafka_engine,
    seeded_split,
    transformation_execution_dag,
    transformation_function_engine,
)
from hsfs.core.constants import GE_MAJOR, HAS_AVRO, HAS_GREAT_EXPECTATIONS
from hsfs.core.feature_logging import FeatureLogging, LoggingMetaData
from hsfs.decorators import _uses_great_expectations
from hsfs.storage_connector import StorageConnector
from hsfs.training_dataset_split import TrainingDatasetSplit


if HAS_GREAT_EXPECTATIONS:
    import great_expectations

if HAS_AVRO:
    import avro

_logger = logging.getLogger(__name__)

# Bucket name to the endpoint of the store this process uses it with, None for AWS S3.
# Kept for the process rather than per Engine or per SparkContext: reconnecting builds a new Engine, and every
# SparkContext of a PySpark process runs in the same JVM, whose Hadoop filesystem cache outlives a stopped context.
_S3_BUCKET_STORES: dict[str, str | None] = {}
# Held across checking and recording a data source's buckets, so concurrent reads cannot both claim one bucket.
_S3_BUCKET_LOCK = threading.Lock()


def _s3_path_bucket(path):
    if not path:
        return None
    parts = urllib.parse.urlsplit(path)
    return parts.netloc if parts.scheme in ("s3", "s3a") else None


class Engine:
    HIVE_FORMAT = "hive"
    KAFKA_FORMAT = "kafka"

    APPEND = "append"
    OVERWRITE = "overwrite"

    # Prefix only; each registration appends a unique suffix so two pushdown reads in one
    # session cannot land on the same view.
    PUSHDOWN_RESULT_VIEW_PREFIX = "pushdown_result_hopsworks"

    def _create_spark_session(self):
        """Create and return a SparkSession.

        Subclasses can override to customize the session builder
        (e.g. skip Hive support or add Delta extensions).
        """
        if _is_spark_connect_env():
            return SparkSession.builder.getOrCreate()
        return SparkSession.builder.enableHiveSupport().getOrCreate()

    def __init__(self):
        self._spark_session = self._create_spark_session()

        self._is_connect = _is_spark_connect_session(self._spark_session)

        if self._is_connect:
            self._spark_context = None
            self._jvm = None
        else:
            self._spark_context = self._spark_session.sparkContext
            self._jvm = self._spark_context._jvm

        self._spark_session.conf.set("hive.exec.dynamic.partition", "true")
        self._spark_session.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")
        self._spark_session.conf.set("spark.sql.hive.convertMetastoreParquet", "false")
        self._spark_session.conf.set("spark.sql.session.timeZone", "UTC")
        self._dataset_api = dataset_api.DatasetApi()

        # Stage metrics: enabled by default in Connect mode, can be overridden
        self._metrics = None
        try:
            metrics_override = self._spark_session.conf.get(
                "hsfs.metrics.enabled", None
            )
        except Exception:
            metrics_override = None
        metrics_enabled = (
            metrics_override.lower() in ("1", "true")
            if metrics_override is not None
            else self._is_connect
        )
        if metrics_enabled:
            from hsfs.engine.spark_metrics import SparkStageMetrics

            self._metrics = SparkStageMetrics(self._spark_session)

    def _set_hadoop_conf(self, key, value):
        """Set a Hadoop configuration property via the appropriate mechanism."""
        if self._is_connect:
            self._spark_session.conf.set(f"spark.hadoop.{key}", value)
        else:
            self._spark_context._jsc.hadoopConfiguration().set(key, value)

    def _set_hadoop_conf_if_unset(self, key, value):
        """Set a Hadoop configuration property only if not already set."""
        if self._is_connect:
            try:
                existing = self._spark_session.conf.get(f"spark.hadoop.{key}")
                if existing:
                    return
            except Exception:
                pass
            self._spark_session.conf.set(f"spark.hadoop.{key}", value)
        else:
            self._spark_context._jsc.hadoopConfiguration().setIfUnset(key, value)

    def _unset_hadoop_conf(self, key):
        """Unset a Hadoop configuration property."""
        if self._is_connect:
            self._spark_session.conf.unset(f"spark.hadoop.{key}")
        else:
            self._spark_context._jsc.hadoopConfiguration().unset(key)

    def _sql(
        self,
        sql_query,
        feature_store,
        connector,
        dataframe_type,
        read_options,
        schema=None,
    ):
        if self._metrics:
            self._metrics._snapshot()
        if not connector:
            result_df = self._sql_offline(sql_query, feature_store)
        else:
            result_df = connector.read(sql_query, None, read_options, None)

        self._set_job_group("", "")
        if self._metrics:
            self._metrics._report("sql")
        return self._return_dataframe_type(result_df, dataframe_type)

    def _is_flyingduck_query_supported(self, query, read_options=None):
        return False  # we do not support flyingduck on pyspark clients

    def _sql_offline(self, sql_query, feature_store):
        # ``USE <feature_store>`` switches the active database in Spark's
        # catalog. On Hopsworks the catalog is backed by Hive, so on the Spark
        # Connect server (HopsFS-only, no Hive client provisioned) this call
        # explodes with ``HiveException: Unable to instantiate
        # SessionHiveMetaStoreClient``. Skip it in Connect mode — Delta and
        # Hudi feature groups are already registered as session-global temp
        # views by the query planner, which the SQL references unqualified.
        if not self._is_connect:
            self._spark_session.sql(f"USE {feature_store}")
        return self._spark_session.sql(sql_query)

    def _show(self, sql_query, feature_store, n, online_conn, read_options=None):
        return self._sql(
            sql_query, feature_store, online_conn, "default", read_options
        ).show(n)

    def _read_vector_db(
        self,
        feature_group: fg_mod.FeatureGroup,
        n: int = None,
        dataframe_type: str = "default",
        filter: Filter | Logic = None,
    ) -> pd.DataFrame | np.ndarray | list[list[Any]] | TypeVar("pyspark.sql.DataFrame"):
        results = VectorDbClient._read_feature_group(feature_group, n, filter=filter)
        feature_names = [f.name for f in feature_group.columns]
        dataframe_type = dataframe_type.lower()
        if dataframe_type in ["default", "spark"]:
            if len(results) == 0:
                return self._spark_session.createDataFrame([], StructType())
            return self._spark_session.createDataFrame(results, feature_names)
        df = pd.DataFrame(results, columns=feature_names, index=None)
        return self._return_dataframe_type(df, dataframe_type)

    def _set_job_group(self, group_id, description):
        if self._is_connect:
            return
        self._spark_session.sparkContext.setJobGroup(group_id, description)

    def _is_source_pushdown_supported(self):
        return True

    def _register_pushdown_query(self, fs_query):
        external_fg = fs_query.on_demand_fg_aliases[0].on_demand_feature_group
        dataframe = external_fg.data_source.storage_connector.read(
            fs_query.pushdown_query
        )

        # Feature names in the feature store are always lower case, while a warehouse that folds
        # unquoted identifiers returns them upper case. Lower casing can only move a returned
        # column towards its feature name, so it stays correct for warehouses that fold the other
        # way or not at all.
        for column in dataframe.columns:
            if column != column.lower():
                dataframe = dataframe.withColumnRenamed(column, column.lower())

        # A fixed name would let two concurrent reads in one session overwrite each other's
        # result between registration and execution, and answer from the wrong one.
        view = f"{self.PUSHDOWN_RESULT_VIEW_PREFIX}_{uuid.uuid4().hex}"
        dataframe.createOrReplaceTempView(view)
        return f"SELECT * FROM {view}"

    def _register_spine_temporary_view(self, spine, alias):
        # A per-request alias, not a fixed name: two reads in one SparkSession would otherwise
        # overwrite each other's view between registration and analysis, the same race
        # _register_pushdown_query avoids.
        #
        # The schema is declared from the same types the Python engine writes to Parquet rather
        # than inferred by Spark from the frame. Inference refused a key column that is entirely
        # NULL, which is a legitimate spine whose lookups all come back NULL, and typed an integer
        # column with missing values as double. Both engines now read one schema.
        #
        # A pandas frame with a declared schema, not the Arrow table: PySpark localises Arrow
        # timestamps through pyarrow's timezone database, which the cluster's Python image does
        # not ship ("Cannot locate or parse timezone 'UTC'"), while the pandas route converts
        # tz-aware values itself. Missing values in pandas' nullable extension columns become
        # None first, since the row converter accepts None and not pd.NA.
        schema = StructType(
            [
                StructField(
                    column["name"],
                    Engine._convert_offline_type_to_spark_type(column["type"]),
                    True,
                )
                for column in spine.to_dict()["columns"]
            ]
        )
        frame = spine.dataframe.copy()
        for column in frame.columns:
            dtype = frame[column].dtype
            if pd.api.types.is_extension_array_dtype(dtype) and not isinstance(
                dtype, pd.DatetimeTZDtype
            ):
                frame[column] = (
                    frame[column].astype(object).where(frame[column].notna(), None)
                )
        self._spark_session.createDataFrame(
            frame, schema=schema
        ).createOrReplaceTempView(alias)

    def _drop_spine_temporary_view(self, alias):
        # Called from a finally block: a read that already failed must not be masked by a cleanup
        # error, and an unregistered view is the state we wanted anyway.
        try:
            self._spark_session.catalog.dropTempView(alias)
        except Exception as e:
            _logger.warning("Could not drop the inference spine view %s: %s", alias, e)

    def _register_external_temporary_table(self, external_fg, alias):
        glue = (
            self._iceberg_glue_catalog(external_fg)
            if not isinstance(external_fg, fg_mod.SpineGroup)
            else None
        )
        if glue is not None:
            # Glue holds the table's current metadata pointer; the location has no version-hint.text to read by path.
            glue._configure_spark_session(
                self._spark_session,
                None if self._is_connect else self._spark_context,
                iceberg_engine.IcebergEngine.ICEBERG_SPARK_CATALOG_IMPL,
            )
            external_dataset = (
                self._spark_session.read.format(
                    iceberg_engine.IcebergEngine.ICEBERG_SPARK_FORMAT
                )
                .options(**(external_fg.options or {}))
                .table(glue.qualified_name)
            )
        elif not isinstance(external_fg, fg_mod.SpineGroup):
            external_dataset = external_fg.data_source.storage_connector.read(
                external_fg.data_source.query,
                external_fg.data_format,
                external_fg.options,
                external_fg.data_source.storage_connector._get_path(
                    external_fg.data_source.path
                ),  # cant rely on location since this method can be used before FG is saved
            )
            if (
                external_fg.data_source.storage_connector.type
                == StorageConnector.MONGODB
            ):
                # The query constructor response omits features from the
                # on-demand FG payload. Fetch the full FG to get column_name
                # mappings so we can rename source fields to feature names.
                # Needed for MongoDB since the field names cannot be set using
                # the query constructor's select statement (unlike with file-based
                # sources where we can use "SELECT col AS feature_name").
                full_fg = external_fg._feature_group_engine._feature_group_api._get(
                    external_fg.feature_store_id, external_fg.name, external_fg.version
                )
                columns = full_fg.columns if full_fg else []
                for feat in columns:
                    if feat.column_name != feat.name:
                        external_dataset = external_dataset.withColumnRenamed(
                            feat.column_name, feat.name
                        )
        else:
            external_dataset = external_fg.dataframe

        external_dataset.createOrReplaceTempView(alias)
        return external_dataset

    @staticmethod
    def _iceberg_glue_catalog(external_fg):
        """Return the Glue catalog binding of an external ICEBERG feature group, or None for any other external feature group."""
        from hsfs.core.glue_catalog import GlueCatalog

        if (external_fg.data_format or "").upper() != "ICEBERG":
            return None
        return GlueCatalog._for_feature_group(external_fg)

    def _register_hudi_temporary_table(
        self, hudi_fg_alias, feature_store_id, feature_store_name, read_options
    ):
        if self._is_connect:
            raise FeatureStoreException(
                "Hudi time-travel format is not supported in Spark Connect mode "
                "because it requires JVM bridge access. "
                "Use DELTA format or no time-travel format instead."
            )
        hudi_engine_instance = hudi_engine.HudiEngine(
            feature_store_id,
            feature_store_name,
            hudi_fg_alias.feature_group,
            self._spark_context,
            self._spark_session,
        )

        hudi_engine_instance._register_temporary_table(
            hudi_fg_alias,
            read_options,
        )

    def _register_delta_temporary_table(
        self,
        delta_fg_alias: hudi_feature_group_alias.HudiFeatureGroupAlias,
        feature_store_id: int,
        feature_store_name: str,
        read_options: dict[str, Any] | None,
        is_cdc_query: bool = False,
    ):
        delta_engine_instance = delta_engine.DeltaEngine(
            feature_store_id=feature_store_id,
            feature_store_name=feature_store_name,
            feature_group=delta_fg_alias.feature_group,
            spark_session=self._spark_session,
            spark_context=self._spark_context,
        )

        delta_engine_instance._register_temporary_table(
            delta_fg_alias=delta_fg_alias,
            read_options=read_options,
            is_cdc_query=is_cdc_query,
        )

    def _register_iceberg_temporary_table(
        self,
        iceberg_fg_alias: hudi_feature_group_alias.HudiFeatureGroupAlias,
        feature_store_id: int,
        feature_store_name: str,
        read_options: dict[str, Any] | None,
    ):
        iceberg_engine_instance = iceberg_engine.IcebergEngine(
            feature_store_id,
            feature_store_name,
            iceberg_fg_alias.feature_group,
            self._spark_session,
            None if self._is_connect else self._spark_context,
        )

        iceberg_engine_instance._register_temporary_table(
            iceberg_fg_alias,
            read_options=read_options,
        )

    def _return_dataframe_type(self, dataframe, dataframe_type):
        if dataframe_type.lower() in ["default", "spark"]:
            return dataframe

        # Converting to pandas dataframe if return type is not spark
        if _is_spark_dataframe(dataframe):
            dataframe = dataframe.toPandas()

        if dataframe_type.lower() == "pandas":
            return dataframe
        if dataframe_type.lower() == "numpy":
            return dataframe.values
        if dataframe_type.lower() == "python":
            return dataframe.values.tolist()

        raise TypeError(
            f"Dataframe type `{dataframe_type}` not supported on this platform."
        )

    def _convert_to_default_dataframe(self, dataframe, column_names=None):
        """Normalize ``dataframe`` to a Spark DataFrame ready for ingestion.

        Accepts ``list``, ``numpy.ndarray``, ``pandas.DataFrame``, ``RDD``,
        and Spark DataFrames. Both classic ``pyspark.sql.DataFrame`` and
        Spark Connect ``pyspark.sql.connect.dataframe.DataFrame`` are
        supported via ``_is_spark_dataframe``; the all-nullable schema
        rebuild uses ``DataFrame.to(schema)`` which works in both modes.

        ``RDD`` inputs are rejected when running under Spark Connect — the
        client has no JVM bridge to materialize them.

        Parameters:
            dataframe: The input dataframe to normalize.
            column_names: Optional column names for list/ndarray inputs.

        Returns:
            A Spark DataFrame with lowercased, sanitized column names and an
            all-nullable schema, or ``None`` for the spine sentinel.
        """
        if isinstance(dataframe, list):
            dataframe = self._convert_list_to_spark_dataframe(dataframe, column_names)
        elif HAS_NUMPY and isinstance(dataframe, np.ndarray):
            dataframe = self._convert_numpy_to_spark_dataframe(dataframe, column_names)
        elif HAS_PANDAS and isinstance(dataframe, pd.DataFrame):
            dataframe = self._convert_pandas_to_spark_dataframe(dataframe)
        elif isinstance(dataframe, RDD):
            if self._is_connect:
                raise FeatureStoreException(
                    "RDD input is not supported in Spark Connect mode. "
                    "Convert to a DataFrame first."
                )
            dataframe = dataframe.toDF()

        if _is_spark_dataframe(dataframe):
            upper_case_features = [
                c for c in dataframe.columns if util._contains_uppercase(c)
            ]
            space_features = [
                c for c in dataframe.columns if util._contains_whitespace(c)
            ]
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

            lowercase_dataframe = dataframe.select(
                [col(x).alias(util._autofix_feature_name(x)) for x in dataframe.columns]
            )
            # for streaming dataframes this will be handled in DeltaStreamerTransformer.java class
            if not lowercase_dataframe.isStreaming:
                nullable_schema = copy.deepcopy(lowercase_dataframe.schema)
                for struct_field in nullable_schema:
                    struct_field.nullable = True
                # Relax every column to nullable=True without using ``.rdd``
                # (Spark Connect has no ``.rdd`` accessor — see the dedicated
                # regression test ``test_convert_to_default_dataframe_does_not_call_rdd``)
                # and without using ``DataFrame.to(schema)`` alone (it only
                # reconciles names/casts and keeps the source nullability when
                # the column has no NULL rows, leaving ``nullable=False`` intact
                # and breaking Hudi/Delta writers downstream).
                #
                # Trick: ``unionByName`` widens nullability — the result field
                # is nullable iff either side is. Unioning the frame with an
                # empty all-nullable frame of the same schema therefore
                # rebuilds the plan with every column nullable=True, on both
                # classic PySpark and Spark Connect.
                empty_nullable = self._spark_session.createDataFrame(
                    [], nullable_schema
                )
                lowercase_dataframe = empty_nullable.unionByName(lowercase_dataframe)

            return lowercase_dataframe
        if dataframe == "spine":
            return None

        raise TypeError(
            "The provided dataframe type is not recognized. Supported types are: spark rdds, spark dataframes, "
            f"pandas dataframes, python 2D lists, and numpy 2D arrays. The provided dataframe has type: {type(dataframe)}"
        )

    @staticmethod
    def _utc_disguised_as_local(dt):
        local_tz = tzlocal.get_localzone()
        utc = timezone.utc
        if not dt.tzinfo:
            dt = dt.replace(tzinfo=utc)
        return dt.astimezone(utc).replace(tzinfo=local_tz)

    def _convert_list_to_spark_dataframe(self, dataframe, column_names=None):
        if HAS_NUMPY:
            return self._convert_numpy_to_spark_dataframe(
                np.array(dataframe), column_names=column_names
            )
        try:
            dataframe[0][0]
        except TypeError:
            raise TypeError(
                "Cannot convert a list that has less than two dimensions to a dataframe."
            ) from None
        ok = False
        try:
            dataframe[0][0][0]
        except TypeError:
            ok = True
        if not ok:
            raise TypeError(
                "Cannot convert a list that has more than two dimensions to a dataframe."
            ) from None
        num_cols = len(dataframe[0])
        if column_names and num_cols != len(column_names):
            raise ValueError(
                "The number of column names provided does not match the number of columns in the dataframe. "
                f"Number of columns in dataframe: {num_cols}. Number of column names provided: {len(column_names)}."
            )
        if HAS_PANDAS:
            dataframe_dict = {}
            for n_col in range(num_cols):
                c = "col_" + str(n_col) if not column_names else column_names[n_col]
                dataframe_dict[c] = [dataframe[i][n_col] for i in range(len(dataframe))]
            return self._convert_pandas_to_spark_dataframe(pd.DataFrame(dataframe_dict))
        for i in range(len(dataframe)):
            dataframe[i] = [
                self._utc_disguised_as_local(d) if isinstance(d, datetime) else d
                for d in dataframe[i]
            ]
        return self._spark_session.createDataFrame(
            dataframe,
            [
                "col_" + str(n) if column_names is None else column_names[n]
                for n in range(num_cols)
            ],
        )

    def _convert_numpy_to_spark_dataframe(self, dataframe, column_names=None):
        is_list_of_dict = (
            all(isinstance(row, dict) for row in dataframe)
            if len(dataframe) > 0
            else False
        )
        if dataframe.ndim != 2 and not is_list_of_dict:
            raise TypeError(
                "Cannot convert numpy array that do not have two dimensions to a dataframe. "
                f"The number of dimensions are: {dataframe.ndim}"
            )
        num_cols = dataframe.shape[1] if not is_list_of_dict else len(dataframe[0])
        if HAS_PANDAS:
            dataframe_dict = {}
            if not is_list_of_dict:
                if column_names:
                    assert num_cols == len(column_names), (
                        f"Expecting {len(column_names)} features/labels but {num_cols} provided."
                    )
                for n_col in range(num_cols):
                    c = (
                        "col_" + str(n_col)
                        if column_names is None
                        else column_names[n_col]
                    )
                    dataframe_dict[c] = dataframe[:, n_col]
            else:
                dataframe_dict = dataframe.tolist()
            return self._convert_pandas_to_spark_dataframe(pd.DataFrame(dataframe_dict))
        # convert timestamps to current timezone
        for n_col in range(num_cols):
            if dataframe[:, n_col].dtype == np.dtype("datetime64[ns]"):
                # set the timezone to the client's timezone because that is
                # what spark expects.
                dataframe[:, n_col] = np.array(
                    [
                        self._utc_disguised_as_local(d.item())
                        for d in dataframe[:, n_col]
                    ]
                )
        return self._spark_session.createDataFrame(
            dataframe.tolist(),
            [
                "col_" + str(n) if column_names is None else column_names[n]
                for n in range(num_cols)
            ],
        )

    def _convert_pandas_to_spark_dataframe(self, dataframe):
        # convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        # make shallow copy so the original df does not get changed
        dataframe_copy = dataframe.copy(deep=False)
        for c in dataframe_copy.columns:
            if isinstance(
                dataframe_copy[c].dtype, pd.core.dtypes.dtypes.DatetimeTZDtype
            ):
                # convert to utc timestamp
                dataframe_copy[c] = dataframe_copy[c].dt.tz_convert(None)
            if HAS_NUMPY and dataframe_copy[c].dtype == np.dtype("datetime64[ns]"):
                # set the timezone to the client's timezone because that is
                # what spark expects.
                dataframe_copy[c] = dataframe_copy[c].dt.tz_localize(
                    str(local_tz), ambiguous="infer", nonexistent="shift_forward"
                )
        return self._spark_session.createDataFrame(dataframe_copy)

    def _save_dataframe(
        self,
        feature_group,
        dataframe,
        operation,
        online_enabled,
        storage,
        offline_write_options,
        online_write_options,
        validation_id=None,
    ):
        if self._metrics:
            self._metrics._snapshot()
        try:
            # ExternalFeatureGroups have no offline storage, so offline writes are skipped.
            # FeatureGroups with stream=True use the same batch insert logic as non-stream
            # feature groups in spark; streaming ingestion is handled by save_stream_dataframe.
            if not isinstance(
                feature_group, fg_mod.ExternalFeatureGroup
            ) and storage in [None, "offline"]:
                self._save_offline_dataframe(
                    feature_group,
                    dataframe,
                    operation,
                    offline_write_options,
                    validation_id,
                )
            if (storage in [None, "online"]) and online_enabled:
                self._save_online_dataframe(
                    feature_group, dataframe, online_write_options
                )
        except Exception as e:
            raise FeatureStoreException(e).with_traceback(e.__traceback__) from e
        finally:
            if self._metrics:
                self._metrics._report("save_dataframe")

    def _save_stream_dataframe(
        self,
        feature_group: fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup,
        dataframe,
        query_name,
        output_mode,
        await_termination: bool,
        timeout,
        checkpoint_dir: str | None,
        write_options: dict[str, Any] | None,
    ):
        write_options = kafka_engine._get_kafka_config(
            feature_group.feature_store_id, write_options, engine="spark"
        )
        serialized_df = self._serialize_to_avro(feature_group, dataframe)

        if query_name is None:
            query_name = (
                f"insert_stream_{feature_group.feature_store.project_id}_{feature_group._id}"
                f"_{feature_group.name}_{feature_group.version}_onlinefs"
            )

        # No storage header: the topic is the only source of both stores here, so OnlineFS
        # and the offline materialization job both read these records.
        headers = kafka_engine._get_headers(feature_group, options=write_options)
        query = (
            serialized_df.withColumn("headers", self._headers_column(headers))
            .writeStream.outputMode(output_mode)
            .format(self.KAFKA_FORMAT)
            .option(
                "checkpointLocation",
                "/Projects/"
                + client._get_instance()._project_name
                + "/Resources/"
                + query_name
                + "-checkpoint"
                if checkpoint_dir is None
                else checkpoint_dir,
            )
            .options(**write_options)
            .option("topic", feature_group._online_topic_name)
            .queryName(query_name)
            .start()
        )

        if await_termination:
            query.awaitTermination(timeout)
            kafka_engine._wait_for_online_ingestion(
                feature_group, headers, write_options
            )

        return query

    def _save_offline_dataframe(
        self,
        feature_group,
        dataframe,
        operation,
        write_options,
        validation_id=None,
    ):
        if feature_group.time_travel_format == "HUDI":
            if self._is_connect:
                raise FeatureStoreException(
                    "Hudi time-travel format is not supported in Spark Connect mode "
                    "because it requires JVM bridge access. "
                    "Use DELTA format or no time-travel format instead."
                )
            hudi_engine_instance = hudi_engine.HudiEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                self._spark_session,
                self._spark_context,
            )

            hudi_engine_instance._save_hudi_fg(
                dataframe, self.APPEND, operation, write_options, validation_id
            )
        elif feature_group.time_travel_format == "DELTA":
            delta_engine_instance = delta_engine.DeltaEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                self._spark_session,
                None if self._is_connect else self._spark_context,
            )
            delta_engine_instance._save_delta_fg(
                dataframe, write_options, validation_id, operation=operation
            )
        elif feature_group.time_travel_format == "ICEBERG":
            iceberg_engine_instance = iceberg_engine.IcebergEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                self._spark_session,
                None if self._is_connect else self._spark_context,
            )
            iceberg_engine_instance._save_iceberg_fg(
                dataframe, write_options, validation_id, operation=operation
            )
        else:
            dataframe.write.format(self.HIVE_FORMAT).mode(self.APPEND).options(
                **write_options
            ).partitionBy(
                feature_group.partition_key if feature_group.partition_key else []
            ).saveAsTable(feature_group._get_table_name())

    def _filter_online_dataframe(self, feature_group, dataframe):
        """Filter a dataframe before online ingestion to avoid overwriting newer data with older records.

        For TTL-enabled feature groups, rows whose event time has already expired are dropped.
        For non-TTL feature groups, only the last record per primary key is kept:
        ordered by event time if configured, otherwise by insertion order.
        """
        event_time = feature_group.event_time

        if feature_group.ttl_enabled and feature_group.ttl:
            if event_time:
                # Drop rows whose event time is older than the TTL window.
                # event_time column is expected to be a timestamp; compare against current time minus TTL seconds.
                ttl_threshold = current_timestamp().cast("long") - lit(
                    feature_group.ttl
                )
                dataframe = dataframe.filter(
                    col(event_time).cast("long") > ttl_threshold
                )
        else:
            # Keep only the last record per primary key.
            # Use event time as the ordering column when available, otherwise fall back to insertion order.
            order_col = (
                col(event_time).desc()
                if event_time
                else monotonically_increasing_id().desc()
            )
            window = Window.partitionBy(
                *[col(k) for k in feature_group.primary_key]
            ).orderBy(order_col)
            dataframe = (
                dataframe.withColumn("_rn", row_number().over(window))
                .filter(col("_rn") == 1)
                .drop("_rn")
            )

        return dataframe

    def _save_online_dataframe(
        self, feature_group, dataframe, write_options, operation=None
    ):
        write_options = kafka_engine._get_kafka_config(
            feature_group.feature_store_id, write_options, engine="spark"
        )

        if operation == "delete":
            # `dataframe` needs to carry only the primary key: non-key columns are filled
            # with null so the record serializes against the feature group schema. OnlineFS
            # deletes by primary key and ignores the values.
            dataframe = self._pad_online_delete_dataframe(feature_group, dataframe)
        elif write_options.get("online_ingestion_options", {}).get(
            "mark_online_rows", True
        ):
            dataframe = self._filter_online_dataframe(feature_group, dataframe)
        serialized_df = self._serialize_to_avro(feature_group, dataframe)

        headers = kafka_engine._get_headers(
            feature_group,
            None
            if write_options.get("online_ingestion_options", {}).get(
                "disable_online_ingestion_count", False
            )
            else dataframe.count(),
            write_options,
            operation=operation,
            # Spark writes the offline leg straight to the table, so these records are for
            # OnlineFS alone: without the header the materialization job would write them to
            # the offline table a second time.
            storage=kafka_engine._STORAGE_ONLINE,
        )
        (
            serialized_df.withColumn("headers", self._headers_column(headers))
            .write.format(self.KAFKA_FORMAT)
            .options(**write_options)
            .option("topic", feature_group._online_topic_name)
            .save()
        )

        # wait for online ingestion. On a delete this keeps callers that set
        # wait_for_online_ingestion from returning before OnlineFS has applied it.
        kafka_engine._wait_for_online_ingestion(feature_group, headers, write_options)

    def _delete_online_dataframe(self, feature_group, dataframe, write_options):
        # Produce an online delete tombstone for every row in `dataframe`. Each message
        # carries the row encoded against the feature group Avro schema plus an
        # `operation: delete` header, which is what makes OnlineFS delete rather than upsert.
        return self._save_online_dataframe(
            feature_group, dataframe, write_options, operation="delete"
        )

    def _pad_online_delete_dataframe(self, feature_group, dataframe):
        # Build the tombstone from the primary key only: keep the caller's primary-key
        # columns and force every other feature group column to a typed null. Non-key
        # columns are ignored for the online delete (OnlineFS deletes by primary key
        # and discards the values), so overriding them here honors the remove_rows
        # contract and prevents a stale or type-incompatible caller value from failing
        # Avro serialization after the offline delete has already committed.
        # The nulls have to be typed because _serialize_to_avro encodes complex
        # features against their Avro schema, which an untyped null cannot satisfy.
        primary_key = set(feature_group.primary_key)
        return dataframe.select(
            *[col(name) for name in feature_group.primary_key],
            *[
                lit(None).cast(_feature.type).alias(_feature.name)
                for _feature in feature_group.columns
                if _feature.name not in primary_key
            ],
        )

    @staticmethod
    def _headers_column(headers: dict[str, bytes]) -> array:
        return array(
            *[
                struct(lit(key).alias("key"), lit(value).alias("value"))
                for key, value in headers.items()
            ]
        )

    def _serialize_to_avro(
        self,
        feature_group: fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup,
        dataframe: RDD | DataFrame,
        serialized_column: str = "value",
    ):
        """Encodes all complex type features to binary using their avro type as schema."""
        encoded_dataframe = dataframe.select(
            [
                field["name"]
                if field["name"] not in feature_group.get_complex_features()
                else to_avro(
                    field["name"], feature_group._get_feature_avro_schema(field["name"])
                ).alias(field["name"])
                for field in json.loads(feature_group.avro_schema)["fields"]
            ]
        )

        """Packs all features into named struct to be serialized to single avro/binary
        column. And packs primary key into arry to be serialized for partitioning.
        """
        return encoded_dataframe.select(
            [
                # be aware: primary_key array should always be sorted
                to_avro(
                    concat(
                        *[
                            col(f).cast("string")
                            for f in sorted(feature_group.primary_key)
                        ]
                    )
                ).alias("key"),
                to_avro(
                    struct(
                        [
                            field["name"]
                            for field in json.loads(feature_group.avro_schema)["fields"]
                        ]
                    ),
                    feature_group._get_encoded_avro_schema(),
                ).alias(serialized_column),
            ]
        )

    def _generate_wrapper_record_avro_schema(
        self,
        feature_name: str,
        feature_group: fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup,
    ) -> str:
        """Function to generate a wrapper record avro schema for a struct feature.

        This is required to deserialize a union of null and a struct field in spark, since spark expects the top level avro schema to be a record in this case.

        Parameters:
            feature_name: The name of the feature to generate the wrapper record avro schema for.
            feature_group: The feature group object.

        Returns:
            The wrapper record avro schema.
        """
        return (
            '{"type": "record", "name": "Wrapper", "fields": [{"name": "'
            + feature_name
            + '",  "type": '
            + feature_group._get_feature_avro_schema(feature_name)
            + "}]}"
        )

    def _deserialize_from_avro(
        self,
        feature_group: fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup,
        dataframe: RDD | DataFrame,
        serialized_column: str = "value",
    ):
        """Step 1: Deserializes 'value' column from binary using avro schema."""
        decoded_dataframe = dataframe.withColumn(
            serialized_column,
            from_avro(serialized_column, feature_group._get_encoded_avro_schema()),
        )

        """
        Step 2: Replace complex fields in the 'value' column
        """
        new_value_fields = []
        unwrapped_field_names = []
        needs_unwrapping = False
        for field in json.loads(feature_group.avro_schema)["fields"]:
            field_name = field["name"]
            field_path = f"{serialized_column}.{field_name}"

            if field_name in feature_group.get_complex_features():
                # If the feature is a struct, use a wrapper record avro schema to deserialize it.
                is_stuct = feature_group.get_feature(field_name).type.startswith(
                    "struct<"
                )

                if is_stuct:
                    avro_schema = self._generate_wrapper_record_avro_schema(
                        field_name, feature_group
                    )
                    unwrapped_field_name = col(f"{field_path}.{field_name}").alias(
                        field_name
                    )
                    # We need to unwrap the struct field after deserialization to get the actual struct values.
                    needs_unwrapping = True
                else:
                    avro_schema = feature_group._get_feature_avro_schema(field_name)
                    unwrapped_field_name = col(field_path).alias(field_name)

                # re-apply from_avro on the nested field
                decoded_field = from_avro(
                    col(field_path),
                    avro_schema,
                ).alias(field_name)
            else:
                decoded_field = col(field_path).alias(field_name)
                unwrapped_field_name = decoded_field
            new_value_fields.append(decoded_field)
            unwrapped_field_names.append(unwrapped_field_name)
        """
        Step 3: Rebuild the "value" struct
        """
        updated_value_col = struct(*new_value_fields).alias(serialized_column)

        decoded_dataframe = decoded_dataframe.select(
            *[col(c) for c in decoded_dataframe.columns if c != serialized_column],
            updated_value_col,
        )

        if needs_unwrapping:
            # Unwrap the struct field after deserialization to get the actual struct values.
            unwrapped_value_col = struct(*unwrapped_field_names).alias(
                serialized_column
            )
            decoded_dataframe = decoded_dataframe.select(
                *[col(c) for c in decoded_dataframe.columns if c != serialized_column],
                unwrapped_value_col,
            )

        return decoded_dataframe

    def _get_training_data(
        self,
        training_dataset: training_dataset.TrainingDataset,
        feature_view_obj: feature_view.FeatureView,
        query_obj: query.Query,
        read_options: dict[str, Any],
        dataframe_type: str,
        training_dataset_version: int | None = None,
        transformation_context: dict[str, Any] | None = None,
        n_processes: int | None = None,
    ):
        """Function that creates or retrieves already created the training dataset.

        Parameters:
            training_dataset: The training dataset metadata object.
            feature_view_obj: The feature view object for the which the training data is being created.
            query_obj: The query object that contains the query used to create the feature view.
            read_options: Dictionary that can be used to specify extra parameters for reading data.
            dataframe_type: The type of dataframe returned.
            training_dataset_version: Version of training data to be retrieved.
            transformation_context:
                A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution.
                If no context variables are provided, this parameter defaults to `None`.
            n_processes: Accepted for engine interchangeability and ignored; the Spark engine pushes the transformations down to Spark.

        Raises:
            ValueError: If the training dataset statistics could not be retrieved.
        """
        return self._write_training_dataset(
            training_dataset,
            query_obj,
            read_options,
            None,
            read_options=read_options,
            to_df=True,
            feature_view_obj=feature_view_obj,
            training_dataset_version=training_dataset_version,
            transformation_context=transformation_context,
        )

    def _split_labels(self, df, labels, dataframe_type):
        if labels:
            if isinstance(df, pd.DataFrame):
                labels_df = df[labels]
                df_new = df.drop(columns=labels)
            else:
                labels_df = df.select(*labels)
                df_new = df.drop(*labels)
            return (
                self._return_dataframe_type(df_new, dataframe_type),
                self._return_dataframe_type(labels_df, dataframe_type),
            )
        return self._return_dataframe_type(df, dataframe_type), None

    def _drop_columns(self, df, drop_cols):
        return df.drop(*drop_cols)

    def _write_training_dataset(
        self,
        training_dataset: training_dataset.TrainingDataset,
        query_obj: query.Query,
        user_write_options: dict[str, Any],
        save_mode: str,
        read_options: dict[str, Any] = None,
        feature_view_obj: feature_view.FeatureView = None,
        to_df: bool = False,
        training_dataset_version: int | None = None,
        transformation_context: dict[str, Any] = None,
    ):
        """Function that creates or retrieves already created the training dataset.

        Parameters:
            training_dataset: The training dataset metadata object.
            query_obj: The query object that contains the query used to create the feature view.
            user_write_options: Dictionary that can be used to specify extra parameters for writing data using spark.
            save_mode: Spark save mode to be used while writing data.
            read_options: Dictionary that can be used to specify extra parameters for reading data.
            feature_view_obj: The feature view object for the which the training data is being created.
            to_df: Return dataframe instead of writing the data.
            training_dataset_version: Version of training data to be retrieved.
            transformation_context:
                A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution. If no context variables are provided, this parameter defaults to `None`.

        Raises:
            ValueError: If the training dataset statistics could not be retrieved.
        """
        write_options = self._write_options(
            training_dataset.data_format, user_write_options
        )
        if read_options is None:
            read_options = {}

        if len(training_dataset.splits) == 0:
            if isinstance(query_obj, query.Query):
                dataset = self._convert_to_default_dataframe(
                    query_obj.read(read_options=read_options)
                )
            else:
                raise ValueError("Dataset should be a query.")

            # A reproducible version reads the rows it was created from, so the statistics stored
            # with it still apply; any other version refits them on the rows read now.
            statistics_version = (
                training_dataset_version if training_dataset.reproducible else None
            )
            # Fitting statistics reads the query result and writing reads it again, so without
            # the cache the query runs twice.
            # A returned dataframe is not cached, as before: the caller would have no handle to
            # release the cache.
            fits_statistics = (
                not to_df
                and statistics_version is None
                and feature_view_obj is not None
                and any(
                    tf.hopsworks_udf.statistics_required
                    for tf in feature_view_obj.transformation_functions
                )
            )
            if fits_statistics:
                dataset = dataset.cache()
            try:
                # coalesce(1) must land between the fit and the transformations,
                # so the engine applies it.
                transformed = transformation_function_engine.TransformationFunctionEngine._fit_and_transform(
                    training_dataset,
                    feature_view_obj,
                    dataset,
                    transformation_context=transformation_context,
                    training_dataset_version=statistics_version,
                    pre_transform=(
                        (lambda frame: frame.coalesce(1))
                        if training_dataset.coalesce
                        else None
                    ),
                    is_read=to_df and training_dataset_version is not None,
                )

                path = training_dataset.location + "/" + training_dataset.name
                return self._write_training_dataset_single(
                    transformed,
                    training_dataset.data_source.storage_connector,
                    training_dataset.data_format,
                    write_options,
                    save_mode,
                    path,
                    to_df=to_df,
                )
            finally:
                if fits_statistics:
                    dataset.unpersist()
        split_dataset = self._split_df(
            query_obj,
            training_dataset,
            read_options=read_options,
            identity=seeded_split._identity(feature_view_obj),
        )
        for key in split_dataset:
            if training_dataset.coalesce:
                split_dataset[key] = split_dataset[key].coalesce(1)

            split_dataset[key] = split_dataset[key].cache()
        cached_splits = list(split_dataset.values())

        # The writer unpersists the transformed splits, which were never cached; the caches
        # are on the splits as read.
        # Returned dataframes still read from them.
        released = not to_df
        try:
            split_dataset = transformation_function_engine.TransformationFunctionEngine._fit_and_transform(
                training_dataset,
                feature_view_obj,
                split_dataset,
                transformation_context=transformation_context,
                training_dataset_version=training_dataset_version,
            )

            return self._write_training_dataset_splits(
                training_dataset,
                split_dataset,
                write_options,
                save_mode,
                to_df=to_df,
            )
        except Exception:
            released = True
            raise
        finally:
            if released:
                for split in cached_splits:
                    split.unpersist()

    def _split_df(self, query_obj, training_dataset, read_options=None, identity=None):
        if read_options is None:
            read_options = {}
        if (
            training_dataset.splits[0].split_type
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
                event_time_feature = query_obj._left_feature_group.__getattr__(
                    event_time
                )
                event_time_feature.use_fully_qualified_name = True

                query_obj.append_feature(event_time_feature)
                event_time = event_time_feature._get_fully_qualified_feature_name(
                    feature_group=query_obj._left_feature_group
                )

                return self._time_series_split(
                    training_dataset,
                    query_obj.read(read_options=read_options),
                    event_time,
                    drop_event_time=True,
                )
            # Use the fully qualified name of the event time feature if required
            event_time = event_time_feature[0]._get_fully_qualified_feature_name(
                feature_group=query_obj._left_feature_group
            )

            return self._time_series_split(
                training_dataset,
                query_obj.read(read_options=read_options),
                event_time,
            )
        return self._random_split(
            query_obj.read(read_options=read_options), training_dataset, identity
        )

    def _random_split(self, dataset, training_dataset, identity=None):
        splits = [(split.name, split.percentage) for split in training_dataset.splits]
        if training_dataset.reproducibility_protocol:
            # The backend lists splits in no fixed order, and each split's interval follows from the order.
            splits.sort()
        split_weights = [split[1] for split in splits]
        if not training_dataset.reproducibility_protocol:
            # a training dataset created before reproducible splits keeps its old split
            split_dataset = dataset.randomSplit(split_weights, training_dataset.seed)
            return {split[0]: split_dataset[i] for i, split in enumerate(splits)}
        # randomSplit depends on how the input is partitioned, which a re-read does not keep;
        # a point from a seeded hash of the row's content does not.
        point = seeded_split._spark_point(dataset, identity, training_dataset.seed)
        result, lower = {}, 0.0
        for (name, _), upper in zip(
            splits, seeded_split._upper_bounds(split_weights), strict=True
        ):
            result[name] = dataset.where((point >= lower) & (point < upper))
            lower = upper
        return {split.name: result[split.name] for split in training_dataset.splits}

    def _time_series_split(
        self, training_dataset, dataset, event_time, drop_event_time=False
    ):
        # duplicate the code from util module to avoid udf errors on windows
        def check_timestamp_format_from_date_string(input_date):
            date_format_patterns = {
                r"^([0-9]{4})([0-9]{2})([0-9]{2})$": "%Y%m%d",
                r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})$": "%Y%m%d%H",
                r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})$": "%Y%m%d%H%M",
                r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})$": "%Y%m%d%H%M%S",
                r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{3})$": "%Y%m%d%H%M%S%f",
                r"^([0-9]{4})([0-9]{2})([0-9]{2})T([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{6})Z$": "ISO",
            }
            normalized_date = (
                input_date.replace("/", "")
                .replace("-", "")
                .replace(" ", "")
                .replace(":", "")
                .replace(".", "")
            )

            date_format = None
            for pattern in date_format_patterns:
                date_format_pattern = re.match(pattern, normalized_date)
                if date_format_pattern:
                    date_format = date_format_patterns[pattern]
                    break

            if date_format is None:
                raise ValueError(
                    "Unable to identify format of the provided date value : "
                    + input_date
                )

            return normalized_date, date_format

        def get_timestamp_from_date_string(input_date):
            norm_input_date, date_format = check_timestamp_format_from_date_string(
                input_date
            )
            try:
                if date_format != "ISO":
                    date_time = datetime.strptime(norm_input_date, date_format)
                else:
                    date_time = datetime.fromisoformat(input_date[:-1])
            except ValueError as err:
                raise ValueError(
                    "Unable to parse the normalized input date value : "
                    + norm_input_date
                    + " with format "
                    + date_format
                ) from err
            if date_time.tzinfo is None:
                date_time = date_time.replace(tzinfo=timezone.utc)
            return int(float(date_time.timestamp()) * 1000)

        def convert_event_time_to_timestamp(event_time):
            if not event_time:
                return None
            if isinstance(event_time, str):
                return get_timestamp_from_date_string(event_time)
            if isinstance(event_time, pd._libs.tslibs.timestamps.Timestamp):
                # convert to unix epoch time in milliseconds.
                event_time = event_time.to_pydatetime()
                # convert to unix epoch time in milliseconds.
                if event_time.tzinfo is None:
                    event_time = event_time.replace(tzinfo=timezone.utc)
                return int(event_time.timestamp() * 1000)
            if isinstance(event_time, datetime):
                # convert to unix epoch time in milliseconds.
                if event_time.tzinfo is None:
                    event_time = event_time.replace(tzinfo=timezone.utc)
                return int(event_time.timestamp() * 1000)
            if isinstance(event_time, date):
                # convert to unix epoch time in milliseconds.
                event_time = datetime(*event_time.timetuple()[:7])
                if event_time.tzinfo is None:
                    event_time = event_time.replace(tzinfo=timezone.utc)
                return int(event_time.timestamp() * 1000)
            if isinstance(event_time, int):
                if event_time == 0:
                    raise ValueError("Event time should be greater than 0.")
                # jdbc supports timestamp precision up to second only.
                if len(str(event_time)) <= 10:
                    event_time = event_time * 1000
                return event_time
            raise ValueError(
                "Given event time should be in `datetime`, `date`, `str` or `int` type"
            )

        # A Python UDF below the coalesced write pins a 64 MB HybridRowQueue
        # per shuffle partition (FSTORE-2109); use a native expression when
        # the column type allows one.
        ts_col = self._event_time_epoch_millis(dataset, event_time)
        if ts_col is None:
            ts_col = udf(convert_event_time_to_timestamp, LongType())(col(event_time))

        result_dfs = {}
        for split in training_dataset.splits:
            result_df = dataset.filter(ts_col >= split.start_time).filter(
                ts_col < split.end_time
            )
            if drop_event_time:
                result_df = result_df.drop(event_time)
            result_dfs[split.name] = result_df
        return result_dfs

    @staticmethod
    def _event_time_epoch_millis(dataset, event_time):
        """Epoch milliseconds of the event time column as a native expression.

        Returns None when the column type has no native form.
        """
        # not schema[event_time]: that subscript is case sensitive, col() is not
        event_time_type = next(
            (f.dataType for f in dataset.schema.fields if f.name == event_time), None
        )
        if isinstance(event_time_type, TimestampNTZType):
            # unix_millis rejects timestamp_ntz; with both operands NTZ the
            # result does not depend on spark.sql.session.timeZone.
            quoted = event_time.replace("`", "``")
            return expr(
                "timestampdiff(MILLISECOND, TIMESTAMP_NTZ '1970-01-01 00:00:00', "
                f"`{quoted}`)"
            )
        if isinstance(event_time_type, TimestampType):
            return unix_millis(col(event_time))
        if isinstance(event_time_type, DateType):
            # midnight UTC of that day, independent of the session zone
            days = datediff(col(event_time), lit("1970-01-01")).cast(LongType())
            return days * lit(86_400_000)
        if isinstance(event_time_type, (IntegerType, LongType)):
            # up to ten digits is seconds
            value = col(event_time).cast(LongType())
            return (
                when(value == 0, lit(None).cast(LongType()))
                .when(length(value.cast("string")) <= 10, value * lit(1000))
                .otherwise(value)
            )
        return None

    def _write_training_dataset_splits(
        self,
        training_dataset,
        feature_dataframes,
        write_options,
        save_mode,
        to_df=False,
    ):
        for split_name, feature_dataframe in feature_dataframes.items():
            split_path = training_dataset.location + "/" + str(split_name)
            feature_dataframes[split_name] = self._write_training_dataset_single(
                feature_dataframe,
                training_dataset.data_source.storage_connector,
                training_dataset.data_format,
                write_options,
                save_mode,
                split_path,
                to_df=to_df,
            )

        if to_df:
            return feature_dataframes
        return None

    def _write_training_dataset_single(
        self,
        feature_dataframe,
        storage_connector,
        data_format,
        write_options,
        save_mode,
        path,
        to_df=False,
    ):
        # The dataframe arrives fully transformed (see
        # TransformationFunctionEngine._fit_and_transform); this method only
        # writes it.
        if to_df:
            return feature_dataframe
        # TODO: currently not supported petastorm, hdf5 and npy file formats
        if data_format.lower() == "tsv":
            data_format = "csv"

        path = self._setup_storage_connector(storage_connector, path)

        feature_dataframe.write.format(data_format).options(**write_options).mode(
            save_mode
        ).save(path)

        feature_dataframe.unpersist()
        return None

    def _read(
        self, storage_connector, data_format, read_options, location, dataframe_type
    ):
        if not data_format:
            raise FeatureStoreException("data_format is not specified")

        # Apply format-specific read defaults (e.g. header/inferSchema for
        # CSV/TSV, recordType for tfrecord), letting caller options win.
        # Without these, schemaless formats come back as positional all-string
        # columns (`_c0`, ...) and reads of external feature groups fail to
        # resolve their feature names.
        read_options = self._read_options(data_format, read_options)

        if isinstance(location, str):
            if data_format.lower() in [
                "delta",
                "parquet",
                "hudi",
                "iceberg",
                "orc",
                "bigquery",
            ]:
                # All the above data format readers can handle partitioning
                # by their own, they don't need /**
                # for bigquery, argument location can be a SQL query
                path = location
            elif os.path.splitext(location.rstrip("/"))[-1]:
                # Path already points to a specific file (has an extension) —
                # appending /** would make it a non-existent directory glob.
                path = location
            else:
                path = location + "/**"

            if data_format.lower() == "tsv":
                data_format = "csv"

        else:
            path = None

        path = self._setup_storage_connector(storage_connector, path)

        return self._return_dataframe_type(
            self._spark_session.read.format(data_format)
            .options(**(read_options if read_options else {}))
            .load(path),
            dataframe_type=dataframe_type,
        )

    def _read_jdbc_on_driver(self, options, dataframe_type):
        # Wallet files exist on the driver only — read via JVM DriverManager
        # directly on the driver process, collect into pandas, then wrap in a
        # Spark DataFrame.  Spark always dispatches jdbc tasks to executors
        # (even with numPartitions=1), so spark.read.jdbc cannot be used here.
        import pandas as pd

        jvm = self._jvm
        props = jvm.java.util.Properties()
        for k, v in options.items():
            if k not in ("url", "query", "dbtable"):
                props.setProperty(k, str(v))

        url = options["url"]
        sql = options.get("query") or f"SELECT * FROM {options['dbtable']}"

        from pyspark.sql.types import StringType, StructField, StructType

        driver_class = options.get("driver")
        if driver_class:
            # JDBC driver jars arrive via spark.jars, which live in Spark's
            # mutable classloader. java.sql.DriverManager only hands out
            # drivers visible to the caller's classloader, so it cannot see
            # them ("No suitable driver found"). Spark's DriverRegistry loads
            # the driver from its classloader and registers a DriverWrapper
            # (which lives on the system classpath) with DriverManager,
            # making the driver reachable through the regular lookup.
            jvm.org.apache.spark.sql.execution.datasources.jdbc.DriverRegistry.register(
                driver_class
            )
        conn = jvm.java.sql.DriverManager.getConnection(url, props)
        try:
            stmt = conn.createStatement()
            rs = stmt.executeQuery(sql)
            meta = rs.getMetaData()
            col_count = meta.getColumnCount()
            columns = [meta.getColumnLabel(i + 1) for i in range(col_count)]
            rows = []
            while rs.next():
                row = []
                for i in range(col_count):
                    val = rs.getObject(i + 1)
                    row.append(None if val is None else str(val))
                rows.append(row)
            rs.close()
            stmt.close()
        finally:
            conn.close()

        # All values are strings — use an explicit all-string schema so
        # nullable/all-null columns don't cause inference to fail.
        # Type coercion happens when Spark executes SQL against the temp view.
        schema = StructType(
            [StructField(col, StringType(), nullable=True) for col in columns]
        )

        pdf = pd.DataFrame(rows, columns=columns)
        return self._return_dataframe_type(
            self._spark_session.createDataFrame(pdf, schema=schema),
            dataframe_type=dataframe_type,
        )

    def _read_stream(
        self,
        storage_connector,
        message_format,
        schema,
        options,
        include_metadata,
    ):
        # ideally all this logic should be in the storage connector in case we add more
        # streaming storage connectors...
        stream = self._spark_session.readStream.format(
            storage_connector.SPARK_FORMAT
        )  # todo SPARK_FORMAT available only for KAFKA connectors

        # set user options last so that they overwrite any default options
        stream = stream.options(**storage_connector.spark_options(), **options)

        if storage_connector.type == StorageConnector.KAFKA:
            return self._read_stream_kafka(
                stream, message_format, schema, include_metadata
            )
        return None

    def _read_stream_kafka(self, stream, message_format, schema, include_metadata):
        kafka_cols = [
            col("key"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp"),
            col("timestampType"),
        ]

        if message_format == "avro" and schema is not None:
            # check if vallid avro schema
            avro.schema.parse(schema)
            df = stream.load()
            if include_metadata is True:
                return df.select(
                    *kafka_cols, from_avro(df.value, schema).alias("value")
                ).select(*kafka_cols, col("value.*"))
            return df.select(from_avro(df.value, schema).alias("value")).select(
                col("value.*")
            )
        if message_format == "json" and schema is not None:
            df = stream.load()
            if include_metadata is True:
                return df.select(
                    *kafka_cols,
                    from_json(df.value.cast("string"), schema).alias("value"),
                ).select(*kafka_cols, col("value.*"))
            return df.select(
                from_json(df.value.cast("string"), schema).alias("value")
            ).select(col("value.*"))

        if include_metadata is True:
            return stream.load()
        return stream.load().select("key", "value")

    def _add_file(self, file, distribute=True):
        if not file:
            return file

        file_name = os.path.basename(file)

        # Another edge / workaround here. In k8s since the materialization doesn't work as in Yarn
        # If you want to use the Kafka connector for instance, you need to attach the files to the Spark job
        # from Hopsworks. This is done already in Hopsworks. When that happens, the files will be available
        # on both drivers and executors under `/srv/hops/artifacts`. In that case, the paths are also going
        # to be present in the APP_FILES environment variable.
        if "APP_FILES" in os.environ and file in os.environ["APP_FILES"]:
            return f"{os.environ['MATERIALISATION_DIR']}/{file_name}"

        # This is used for unit testing
        if not file.startswith("file://"):
            file = "hdfs://" + file

        # for external clients, download the file using the dataset API
        # also if the client is internal, but we only need the files on the driver
        if client._is_external() or not distribute or self._is_connect:
            tmp_file = os.path.join(constants._temp_dir(), file_name)
            _logger.info("Reading key file from storage connector.")
            response = self._dataset_api.read_content(
                file, util._get_dataset_type(file)
            )

            with open(tmp_file, "wb") as f:
                f.write(response.content)

            file = f"file://{tmp_file}"

        # If we need the files on the executors, then we should call addFile
        if distribute and not self._is_connect:
            self._spark_context.addFile(file)
            return SparkFiles.get(file_name)
        if distribute and self._is_connect:
            _logger.warning(
                "Spark Connect does not support distributing files to executors "
                "via addFile(). The file is available on the driver only."
            )
        # Remove the 'file://' prefix for local file paths
        return file[7:]

    def _add_file_as_url(self, file: str) -> str:
        """Distribute `file` and return a `file:` URL that opens it on the driver and on every executor.

        `SparkFiles.get` is the driver's own copy, an absolute path executors do not have, while executors keep added files in their working directory.
        So the file is added under a content-derived name and copied into the driver JVM's working directory, where the same relative URL finds it.
        """
        shared = "APP_FILES" in os.environ and file in os.environ["APP_FILES"]
        if self._is_connect and not shared:
            raise FeatureStoreException(
                f"Spark Connect cannot distribute '{file}' to the remote Spark driver and executors; "
                "attach it to the job instead, or read without it."
            )
        local = self._add_file(file, distribute=False)
        if shared:
            return "file://" + local
        with open(local, "rb") as f:
            digest = hashlib.sha256(f.read()).hexdigest()[:16]
        name = f".hopsworks-{digest}-{os.path.basename(local)}"
        jvm_cwd = self._spark_context._jvm.java.lang.System.getProperty("user.dir")
        target = os.path.join(jvm_cwd, name)
        try:
            if not os.path.exists(target):
                shutil.copyfile(local, target)
        except OSError as e:
            raise FeatureStoreException(
                f"Could not copy '{file}' into the Spark driver's working directory {jvm_cwd}, "
                f"from where executors and the driver both read it: {e}"
            ) from e
        self._spark_context.addFile(target)
        return "file:" + name

    def _run_where_spark_runs(self, func: Callable[[], Any], return_type: str) -> Any:
        """Return `func()`, called in a Spark task under Spark Connect, where this process may not reach what Spark reaches.

        `func` must be self-contained, since Spark Connect pickles it by value; `return_type` is the Spark DDL type of its result.
        """
        if not self._is_connect:
            return func()
        from pyspark.sql import functions as F

        task = F.udf(lambda _: func(), return_type)
        return (
            self._spark_session.range(1).select(task("id").alias("result")).first()[0]
        )

    def _profile(
        self,
        dataframe,
        relevant_columns,
        correlations,
        histograms,
        exact_uniqueness=True,
        kll=False,
        histogram_bins=None,
        mergeable_state=False,
    ):
        """Profile a dataframe with Deequ.

        Falls back to pandas-based profiling in Spark Connect mode where the
        JVM bridge is unavailable.

        Parameters:
            dataframe: The Spark DataFrame to profile.
            relevant_columns: List of column names to include in profiling.
            correlations: Whether to compute feature correlations.
            histograms: Whether to compute feature value frequency histograms.
            exact_uniqueness: Whether to compute exact uniqueness metrics.
            kll: Whether to compute KLL sketches for percentile estimates.
            histogram_bins: Number of histogram bins. None falls back to the Deequ default (20).
            mergeable_state: Also emit the sketches and moments a later profile is merged into this one with.
                Incremental statistics use it.
        """
        if self._is_connect:
            _logger.warning(
                "Deequ-based profiling is not available in Spark Connect mode. "
                "Falling back to pandas-based profiling."
            )
            from hsfs.engine.python import Engine as PythonEngine

            if relevant_columns:
                pdf = dataframe.select(*relevant_columns).toPandas()
            else:
                pdf = dataframe.toPandas()
            python_engine = PythonEngine.__new__(PythonEngine)
            return python_engine._profile(
                pdf,
                relevant_columns,
                correlations,
                histograms,
                exact_uniqueness,
                kll,
                histogram_bins,
            )
        jvm_spark_engine = (
            self._jvm.com.logicalclocks.hsfs.spark.engine.SparkEngine.getInstance()
        )
        if mergeable_state:
            # The mergeable state is the sketches and moments a later profile is merged
            # into this one with, for incremental statistics.
            return jvm_spark_engine.profile(
                dataframe._jdf,
                relevant_columns,
                correlations,
                histograms,
                exact_uniqueness,
                bool(kll),
                int(histogram_bins) if histogram_bins is not None else 20,
                True,
            )
        # py4j cannot disambiguate Java method overloads when a trailing arg is None
        # (the Integer param on the 7-arg overload). Route to the 5-arg overload when
        # neither kll nor histogram_bins was set — keeps the common path working and
        # preserves the JVM-side defaults. Fall through to the 7-arg overload only
        # when at least one of the two is explicitly configured, and always pass a
        # concrete Integer (20 mirrors the JVM default applied inside SparkEngine).
        if not kll and histogram_bins is None:
            return jvm_spark_engine.profile(
                dataframe._jdf,
                relevant_columns,
                correlations,
                histograms,
                exact_uniqueness,
            )
        return jvm_spark_engine.profile(
            dataframe._jdf,
            relevant_columns,
            correlations,
            histograms,
            exact_uniqueness,
            bool(kll),
            int(histogram_bins) if histogram_bins is not None else 20,
        )

    @_uses_great_expectations
    def _validate_with_great_expectations(
        self,
        dataframe: DataFrame,  # noqa: F821
        expectation_suite: great_expectations.core.ExpectationSuite,  # noqa: F821
        ge_validate_kwargs: dict | None,
    ):
        if ge_validate_kwargs is None:
            ge_validate_kwargs = {}
        if GE_MAJOR == 1:
            # GE 1.x removed BaseDataContext + RuntimeBatchRequest. The Spark
            # validation path under 1.x uses get_context + spark dataframe assets.
            context = great_expectations.get_context(mode="ephemeral")
            data_source = context.data_sources.add_spark("hopsworks_spark")
            asset = data_source.add_dataframe_asset("hopsworks_asset")
            batch_definition = asset.add_batch_definition_whole_dataframe(
                "hopsworks_batch"
            )
            batch = batch_definition.get_batch(
                batch_parameters={"dataframe": dataframe}
            )
            return batch.validate(expectation_suite, **ge_validate_kwargs)

        # NOTE: InMemoryStoreBackendDefaults SHOULD NOT BE USED in normal settings. You
        # may experience data loss as it persists nothing. It is used here for testing.
        # Please refer to docs to learn how to instantiate your DataContext.
        store_backend_defaults = (
            great_expectations.data_context.types.base.InMemoryStoreBackendDefaults()
        )
        data_context_config = (
            great_expectations.data_context.types.base.DataContextConfig(
                store_backend_defaults=store_backend_defaults,
                checkpoint_store_name=store_backend_defaults.checkpoint_store_name,
            )
        )
        context = great_expectations.data_context.BaseDataContext(
            project_config=data_context_config
        )

        datasource = {
            "name": "my_spark_dataframe",
            "class_name": "Datasource",
            "execution_engine": {
                "class_name": "SparkDFExecutionEngine",
                "force_reuse_spark_context": True,
            },
            "data_connectors": {
                "default_runtime_data_connector_name": {
                    "class_name": "RuntimeDataConnector",
                    "batch_identifiers": ["batch_id"],
                }
            },
        }
        context.add_datasource(**datasource)

        # Here is a RuntimeBatchRequest using a dataframe
        batch_request = great_expectations.core.batch.RuntimeBatchRequest(
            datasource_name="my_spark_dataframe",
            data_connector_name="default_runtime_data_connector_name",
            data_asset_name="<YOUR_MEANGINGFUL_NAME>",  # This can be anything that identifies this data_asset for you
            batch_identifiers={"batch_id": "default_identifier"},
            runtime_parameters={"batch_data": dataframe},  # Your dataframe goes here
        )
        context.save_expectation_suite(expectation_suite)
        validator = context.get_validator(
            batch_request=batch_request,
            expectation_suite_name=expectation_suite.expectation_suite_name,
        )
        return validator.validate(**ge_validate_kwargs)

    def _write_options(self, data_format, provided_options):
        if data_format.lower() == "tfrecords" or data_format.lower() == "tfrecord":
            options = {"recordType": "Example"}
            options.update(provided_options)
        elif data_format.lower() == "csv":
            options = {"delimiter": ",", "header": "true"}
            options.update(provided_options)
        elif data_format.lower() == "tsv":
            options = {"delimiter": "\t", "header": "true"}
            options.update(provided_options)
        else:
            options = {}
            options.update(provided_options)
        return options

    def _read_options(self, data_format, provided_options):
        if provided_options is None:
            provided_options = {}
        if data_format.lower() == "tfrecords":
            options = dict(recordType="Example", **provided_options)
            options.update(provided_options)
        elif data_format.lower() == "tfrecord":
            options = {"recordType": "Example"}
            options.update(provided_options)
        elif data_format.lower() == "csv":
            options = {"delimiter": ",", "header": "true", "inferSchema": "true"}
            options.update(provided_options)
        elif data_format.lower() == "tsv":
            options = {"delimiter": "\t", "header": "true", "inferSchema": "true"}
            options.update(provided_options)
        else:
            options = {}
            options.update(provided_options)
        return options

    @staticmethod
    def _widen_integer_arrays(dataframe, names: set[str]):
        """Cast the columns in `names` that are arrays of 8- or 16-bit integers to arrays of 32-bit integers."""
        for field in dataframe.schema:
            if (
                util._autofix_feature_name(field.name) in names
                and isinstance(field.dataType, ArrayType)
                and isinstance(field.dataType.elementType, (ByteType, ShortType))
            ):
                dataframe = dataframe.withColumn(
                    field.name, col(field.name).cast(ArrayType(IntegerType()))
                )
        return dataframe

    def _parse_schema_feature_group(
        self,
        dataframe,
        time_travel_format=None,
        **kwargs,
    ):
        features = []

        using_hudi = time_travel_format == "HUDI"
        for feat in dataframe.schema:
            name = util._autofix_feature_name(feat.name)
            try:
                converted_type = Engine._convert_spark_type_to_offline_type(
                    feat.dataType, using_hudi
                )
            except ValueError as e:
                raise FeatureStoreException(f"Feature '{feat.name}': {str(e)}") from e
            features.append(
                feature.Feature(
                    name, converted_type, feat.metadata.get("description", None)
                )
            )
        return features

    def _parse_schema_training_dataset(self, dataframe):
        return [
            training_dataset_feature.TrainingDatasetFeature(
                util._autofix_feature_name(feat.name), feat.dataType.simpleString()
            )
            for feat in dataframe.schema
        ]

    def _setup_storage_connector(self, storage_connector, path=None):
        if storage_connector.type in (StorageConnector.S3, StorageConnector.GLUE):
            # Glue tables are backed by S3 (in any format: Iceberg, Delta, CSV,
            # ...), so the S3 credentials setup applies to them as well.
            return self._setup_s3_hadoop_conf(storage_connector, path)
        if storage_connector.type == StorageConnector.ADLS:
            return self._setup_adls_hadoop_conf(storage_connector, path)
        if storage_connector.type == StorageConnector.GCS:
            return self._setup_gcp_hadoop_conf(storage_connector, path)
        if storage_connector.type == StorageConnector.MONGODB:
            return self._setup_mongodb_spark_conf(storage_connector, path)
        return path

    def _setup_mongodb_spark_conf(self, storage_connector, path):
        """Configure the SparkConf for `spark.read.format("mongodb").load()`.

        Sets `spark.mongodb.read.connection.uri` (and the matching `.write.`
        prefix) plus optional database/collection defaults. The
        `mongo-spark-connector` jar must already be on the cluster — it's
        bundled in the Hopsworks Spark image, so production-equivalent
        clusters resolve `spark.read.format("mongodb")` without the user
        passing `--packages`. Returns `path` unchanged: MongoDB reads
        identify a collection through Spark options, not a path.
        """
        uri = storage_connector._connection_uri()
        self._set_spark_conf("spark.mongodb.read.connection.uri", uri)
        # Write URI mirrors the read URI today — if/when we expose
        # MongoDB as a write target we can split them out.
        self._set_spark_conf("spark.mongodb.write.connection.uri", uri)
        if getattr(storage_connector, "database", None):
            self._set_spark_conf(
                "spark.mongodb.read.database", storage_connector.database
            )
            self._set_spark_conf(
                "spark.mongodb.write.database", storage_connector.database
            )
        if getattr(storage_connector, "collection", None):
            self._set_spark_conf(
                "spark.mongodb.read.collection", storage_connector.collection
            )
            self._set_spark_conf(
                "spark.mongodb.write.collection", storage_connector.collection
            )
        return path

    def _set_spark_conf(self, key, value):
        """Set a SparkConf entry on the active session (no-op if not running)."""
        if value is None:
            return
        try:
            self._spark_session.conf.set(key, str(value))
        except Exception:  # noqa: BLE001
            # Older Spark may reject runtime updates of `spark.mongodb.*`;
            # the user can pass these through `--conf` instead.
            _logger.debug(
                "Could not set Spark conf %s at runtime; "
                "set it via --conf at session creation if reads fail",
                key,
            )

    def _setup_s3_hadoop_conf(self, storage_connector, path):
        FS_S3_GLOBAL_CONF = "fs.s3a.global-conf"

        # Before any configuration changes, so a refused data source leaves the session as it was.
        path_bucket = _s3_path_bucket(path)
        endpoint = getattr(storage_connector, "endpoint", None)
        # The endpoint is set for the data source's own bucket only, so another bucket would reach AWS or another store.
        if (
            endpoint
            and path_bucket
            and storage_connector.bucket
            and path_bucket != storage_connector.bucket
        ):
            raise FeatureStoreException(
                f"Data source '{storage_connector.name}' uses its endpoint for bucket '{storage_connector.bucket}' only, "
                f"so it cannot use {path} in bucket '{path_bucket}'."
            )
        # A Glue data source has no bucket of its own, and an AWS data source may read an absolute path in another
        # bucket, which Spark opens with whatever that bucket is configured for: the path's bucket is claimed too.
        self._claim_s3_buckets(
            storage_connector,
            [b for b in (storage_connector.bucket, path_bucket) if b],
        )

        # Iceberg opens s3:// manifest paths even when the top-level location uses s3a://.
        # Spark Connect and already initialized Iceberg catalogs need the mapping at server or driver startup.
        if not self._is_connect:
            self._set_hadoop_conf_if_unset(
                "fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
            )

        # The argument arrive here as strings
        if storage_connector.arguments.get(FS_S3_GLOBAL_CONF, "True").lower() == "true":
            # For legacy behaviour set the S3 values at global level
            self._set_s3_hadoop_conf(storage_connector, "fs.s3a")

        # Set credentials at bucket level as well to allow users to use multiple
        # storage connector in the same application. Connectors without a fixed
        # bucket (e.g. Glue, where the bucket is part of the table location)
        # only configure the global level.
        if storage_connector.bucket:
            self._set_s3_hadoop_conf(
                storage_connector, f"fs.s3a.bucket.{storage_connector.bucket}"
            )
            self._set_s3_endpoint_hadoop_conf(
                storage_connector, f"fs.s3a.bucket.{storage_connector.bucket}"
            )
        return path.replace("s3://", "s3a://", 1) if path is not None else None

    def _claim_s3_buckets(self, storage_connector, buckets):
        """Record which store this process uses the bucket names with, all or none of them.

        s3a keeps one filesystem per bucket name, and Hadoop's filesystem cache outlives a stopped SparkContext, so a
        second store under the same bucket name in the same process would silently read and write the first one.

        Raises:
            FeatureStoreException: The process already uses one of the bucket names with another store.
        """
        endpoint = getattr(storage_connector, "endpoint", None) or None
        with _S3_BUCKET_LOCK:
            for bucket in buckets:
                known = _S3_BUCKET_STORES.get(bucket, endpoint)
                if known != endpoint:
                    raise FeatureStoreException(
                        f"Data source '{storage_connector.name}' uses bucket '{bucket}' on {endpoint or 'AWS S3'}, "
                        f"but this Spark application already uses that bucket name on {known or 'AWS S3'}. "
                        "Spark keeps one S3 client per bucket name for as long as its process runs, "
                        "so use this data source in a new Spark application process, such as a new job run."
                    )
            for bucket in buckets:
                _S3_BUCKET_STORES[bucket] = endpoint

    def _set_s3_endpoint_hadoop_conf(self, storage_connector, prefix):
        # Bucket scope only, and after the forwarded Spark options so it wins over them:
        # at global scope it would redirect later data sources on AWS in the same session.
        endpoint = getattr(storage_connector, "endpoint", None)
        if not endpoint:
            return
        # Without a provider of its own the bucket inherits a global temporary-credentials
        # provider and session token that an IAM-role data source set earlier in the session,
        # and would send that token to this store.
        if (
            not storage_connector.session_token
            and "fs.s3a.aws.credentials.provider"
            not in storage_connector.spark_options()
        ):
            self._set_hadoop_conf(
                f"{prefix}.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
        self._set_hadoop_conf(f"{prefix}.endpoint", endpoint)
        self._set_hadoop_conf(
            f"{prefix}.path.style.access",
            "true" if storage_connector.path_style_access else "false",
        )
        self._set_hadoop_conf(
            f"{prefix}.connection.ssl.enabled",
            "true" if endpoint.startswith("https://") else "false",
        )
        # The backend and the Java SDK sign with the typed region, so a forwarded
        # fs.s3a.endpoint.region must not override it here.
        if storage_connector.region:
            self._set_hadoop_conf(f"{prefix}.endpoint.region", storage_connector.region)

    def _set_s3_hadoop_conf(self, storage_connector, prefix):
        if storage_connector.access_key:
            self._set_hadoop_conf(f"{prefix}.access.key", storage_connector.access_key)
        if storage_connector.secret_key:
            self._set_hadoop_conf(f"{prefix}.secret.key", storage_connector.secret_key)
        if storage_connector.server_encryption_algorithm:
            self._set_hadoop_conf(
                f"{prefix}.server-side-encryption-algorithm",
                storage_connector.server_encryption_algorithm,
            )
        if storage_connector.server_encryption_key:
            self._set_hadoop_conf(
                f"{prefix}.server-side-encryption-key",
                storage_connector.server_encryption_key,
            )
        if storage_connector.session_token:
            _logger.debug("Session token set for %s", prefix)
            self._set_hadoop_conf(
                f"{prefix}.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            self._set_hadoop_conf(
                f"{prefix}.session.token",
                storage_connector.session_token,
            )
        if storage_connector.region:
            self._set_hadoop_conf(
                f"{prefix}.endpoint.region",
                storage_connector.region,
            )

        # Forward all user-specified fs.s3a.* options to Hadoop conf
        for key, value in storage_connector.spark_options().items():
            if not isinstance(key, str):
                continue
            if not key.startswith("fs.s3a."):
                continue
            if value is None:
                continue
            # Strip the leading 'fs.s3a.' so we can prefix with the connector specific prefix
            suffix = key.split("fs.s3a.", 1)[1]
            self._set_hadoop_conf(
                f"{prefix}.{suffix}",
                str(value),
            )

    def _setup_adls_hadoop_conf(self, storage_connector, path):
        for k, v in storage_connector.spark_options().items():
            self._set_hadoop_conf(k, v)

        return path

    def _is_spark_dataframe(self, dataframe):
        """Return True for any Spark DataFrame, classic or Spark Connect.

        Delegates to the shared predicate in
        ``hopsworks_common.spark_connect_utils`` so a single rule decides
        what counts as a Spark DataFrame across the codebase.

        Parameters:
            dataframe: The object to type-test.

        Returns:
            True for both ``pyspark.sql.DataFrame`` and
            ``pyspark.sql.connect.dataframe.DataFrame``; False otherwise.
        """
        return _is_spark_dataframe(dataframe)

    def _update_table_schema(self, feature_group):
        if feature_group.time_travel_format == "DELTA":
            self._add_cols_to_delta_table(feature_group)
        elif feature_group.time_travel_format == "ICEBERG":
            self._add_cols_to_iceberg_table(feature_group)
        else:
            self._save_empty_dataframe(feature_group)

    def _save_empty_dataframe(self, feature_group):
        location = feature_group.prepare_spark_location()

        dataframe = self._spark_session.read.format("hudi").load(location)

        for _feature in feature_group.columns:
            if _feature.name not in dataframe.columns:
                dataframe = dataframe.withColumn(
                    _feature.name, lit(None).cast(_feature.type)
                )

        self._save_dataframe(
            feature_group,
            dataframe.limit(0),
            "upsert",
            feature_group.online_enabled,
            "offline",
            {},
            {},
        )

    def _add_cols_to_delta_table(self, feature_group):
        self._spark_session.conf.set(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        location = feature_group.prepare_spark_location()

        dataframe = self._spark_session.read.format("delta").load(location)

        for _feature in feature_group.columns:
            if _feature.name not in dataframe.columns:
                dataframe = dataframe.withColumn(
                    _feature.name, lit(None).cast(_feature.type)
                )

        dataframe.limit(0).write.format("delta").mode("append").option(
            "mergeSchema", "true"
        ).option("spark.databricks.delta.schema.autoMerge.enabled", "true").save(
            location
        )

    def _add_cols_to_iceberg_table(self, feature_group):
        iceberg_engine_instance = iceberg_engine.IcebergEngine(
            feature_group.feature_store_id,
            feature_group.feature_store_name,
            feature_group,
            self._spark_session,
            None if self._is_connect else self._spark_context,
        )
        glue = iceberg_engine_instance._glue_catalog()
        if glue is not None:
            # The table's metadata pointer lives in Glue, so the schema must be
            # evolved through the catalog rather than the path-based API.
            iceberg_engine_instance._add_columns_via_catalog(glue)
            return

        if self._is_connect:
            raise FeatureStoreException(
                "Updating the schema of an Iceberg feature group is not supported "
                "in Spark Connect mode because it requires JVM bridge access."
            )
        location = feature_group.prepare_spark_location()

        # Evolve the schema through the Iceberg API as a metadata-only commit.
        # Writing an empty dataframe with a merge-schema option does not work
        # here: Spark's analyzer rejects the extra columns before the Iceberg
        # writer gets to merge them.
        # Only the missing columns are added; existing columns are never
        # altered, so type-mapping differences between writers (for example
        # timestamp vs timestamptz) cannot conflict.
        table = self._jvm.org.apache.iceberg.hadoop.HadoopTables(
            self._spark_context._jsc.hadoopConfiguration()
        ).load(location)
        existing_columns = {field.name() for field in table.schema().columns()}
        new_features = [
            _feature
            for _feature in feature_group.columns
            if _feature.name not in existing_columns
        ]
        if not new_features:
            return

        update_schema = table.updateSchema()
        for _feature in new_features:
            # Spark's TimestampType converts to Iceberg timestamptz, while
            # Hopsworks stores Hive-style timestamps without a zone, so map
            # the type through Spark's timestamp_ntz instead.
            # The lookahead keeps struct field names (which precede ':')
            # untouched.
            feature_type = re.sub(
                r"(?<![\w])timestamp(?![\w:])", "timestamp_ntz", _feature.type
            )
            spark_schema = self._jvm.org.apache.spark.sql.types.StructType.fromDDL(
                f"{_feature.name} {feature_type}"
            )
            iceberg_type = (
                self._jvm.org.apache.iceberg.spark.SparkSchemaUtil.convert(spark_schema)
                .columns()
                .get(0)
                .type()
            )
            update_schema.addColumn(_feature.name, iceberg_type)
        update_schema.commit()
        iceberg_engine_instance._sync_metastore()

    def _shallow_copy_dataframe(self, dataframe: DataFrame) -> DataFrame:
        return dataframe.copy(deep=False)

    def _apply_transformation_function(
        self,
        execution_graph: transformation_execution_dag.TransformationExecutionDAG,
        dataset: DataFrame,
        transformation_context: dict[str, Any] = None,
        expected_features: set[str] = None,
        request_parameters: dict[str, Any] = None,
    ):
        """Apply transformation functions to a Spark DataFrame.

        Chains ``.withColumn()`` calls in topological order so Spark's
        Catalyst optimizer sees the full plan and handles scheduling,
        parallelism, and pipelining internally, so no Python-side DAG
        scheduling is needed.

        Parameters:
            execution_graph: The transformation DAG.
            dataset: A Spark DataFrame.
            transformation_context: Context variables passed to UDFs.
            expected_features: Features to keep even if they appear in
                ``dropped_features``.
            request_parameters: Extra columns to add before transformations.

        Returns:
            ``DataFrame``: Spark DataFrame with transformations applied.
        """
        # Merge request parameters once.
        # Spark DataFrame inputs are always row-uniform, so only the dict
        # shape is meaningful here. Reject the list-of-dicts shape that the
        # SDK accepts on Python-engine entry points so a wrong-shape caller
        # gets a clear error instead of a cryptic Spark failure.
        if request_parameters:
            if isinstance(request_parameters, list):
                raise FeatureStoreException(
                    "Spark engine accepts request_parameters as a single dict "
                    "applied to every row, not a list of per-row dicts."
                )
            for c in request_parameters:
                dataset = dataset.withColumn(c, lit(request_parameters[c]))

        # Pre-compute dropped features and TF outputs, and set context on every TF.
        dropped_features: set[str] = set()
        # All TF output columns in topological order. Outputs are tracked
        # separately (not name-dropped) so that an output whose name reuses an
        # input feature (an in-place overwrite, e.g. an unaliased `data1` UDF on
        # feature `data1`) survives and moves to the end, matching the python
        # engine's column_order. Relying on the final name-based drop instead
        # would delete the overwrite output.
        tf_output_cols: list[str] = []
        tf_output_set: set[str] = set()
        for tf in execution_graph.nodes:
            hopsworks_udf = tf.hopsworks_udf
            hopsworks_udf.transformation_context = transformation_context

            if hopsworks_udf.dropped_features:
                dropped_features.update(
                    {
                        f
                        for f in hopsworks_udf.dropped_features
                        if f not in expected_features
                    }
                    if expected_features is not None
                    else hopsworks_udf.dropped_features
                )

            for col in hopsworks_udf.output_column_names:
                if col not in tf_output_set:
                    tf_output_set.add(col)
                    tf_output_cols.append(col)

        # Chain transformations in topological order.
        # Nodes are already topo-sorted, so every dependency is available
        # by the time a dependent is reached. Each .withColumn() is lazy;
        # Spark's Catalyst optimizer collapses them into a single optimized
        # plan and executes it in one pass.
        from pyspark.sql.utils import AnalysisException

        try:
            for tf in execution_graph.nodes:
                hopsworks_udf = tf.hopsworks_udf
                output_col_name = hopsworks_udf.output_column_names[0]

                dataset = dataset.withColumn(
                    output_col_name,
                    hopsworks_udf._get_udf()(*hopsworks_udf.transformation_features),
                )

                # Multi-output UDFs produce a struct column. Explode it
                # immediately so downstream TFs can reference individual fields.
                if len(hopsworks_udf.return_types) > 1:
                    remaining = [c for c in dataset.columns if c != output_col_name]
                    existing = set(remaining)
                    collisions = [
                        s for s in hopsworks_udf.output_column_names if s in existing
                    ]
                    if collisions:
                        raise FeatureStoreException(
                            f"Multi-output transformation '{hopsworks_udf.function_name}' "
                            f"produces sub-field(s) {collisions} that collide with "
                            f"existing columns in the dataset."
                        )
                    dataset = dataset.select(*remaining, f"{output_col_name}.*")

            # Surviving untransformed columns (original order), then TF outputs
            # appended at the end. Mirrors the python engine's column_order: an
            # overwrite output (output name == a dropped input name) is excluded
            # from the surviving set but re-appended here, so it is never lost to
            # the name-based drop.
            surviving = [
                c
                for c in dataset.columns
                if c not in tf_output_set and c not in dropped_features
            ]
            final_columns = surviving + [
                c for c in tf_output_cols if c in dataset.columns
            ]
            return dataset.select(*final_columns)
        except AnalysisException as e:
            # Extract a likely missing-column name from Spark's message so the
            # wrapped error names the column like the Python-engine path does.
            # The trailing `(?!\s*\()` lookahead skips tokens followed by `(`,
            # so a UDF-resolution failure does not yield a "missing column
            # <udf>" hint; DOTALL lets the match span the multi-line phrasing
            # Spark uses for nested exceptions.
            msg = str(e)
            match = re.search(
                r"(?:UNRESOLVED_COLUMN|cannot resolve|column not found)"
                r".*?[`'\"]([^`'\"]+)[`'\"](?!\s*\()",
                msg,
                re.IGNORECASE | re.DOTALL,
            )
            missing_hint = (
                f" (likely missing column `{match.group(1)}`)" if match else ""
            )
            raise FeatureStoreException(
                f"Spark failed to resolve a transformation function during DAG "
                f"execution{missing_hint}: {e}"
            ) from e

    def _extract_logging_metadata(
        self,
        untransformed_features: DataFrame,
        transformed_features: DataFrame,
        feature_view: feature_view.FeatureView,
        transformed: bool,
        inference_helpers: bool,
        event_time: bool,
        primary_key: bool,
        request_parameters: DataFrame = None,
    ):
        """Extracts the logging data from the passed dataframes and returns the expected batch dataframe with the logging metadata attached.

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
        # Extract primary keys and event time from fully qualified names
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

        # Create an expression to select the primary key, event time and alias it to original name if needed.
        severing_key_select_expr = []
        for col in feature_view._fully_qualified_primary_keys:
            if col in fully_qualified_serving_key_mapper:
                severing_key_select_expr.append(
                    f"{col} as {fully_qualified_serving_key_mapper[col]}"
                )
            elif col in fully_qualified_serving_key_mapper.values():
                severing_key_select_expr.append(col)

        event_time_select_expr = []
        if (
            fully_qualified_root_fg_event_time
            in feature_view._fully_qualified_event_time
        ):
            event_time_select_expr.append(
                f"{fully_qualified_root_fg_event_time} as {feature_view._root_feature_group_event_time_column_name}"
            )
        else:
            event_time_select_expr.append(
                feature_view._root_feature_group_event_time_column_name
            )

        serving_keys_df = untransformed_features.selectExpr(*severing_key_select_expr)
        event_time_df = untransformed_features.selectExpr(*event_time_select_expr)

        # Extract inference_helpers
        inference_helpers_df = untransformed_features.selectExpr(
            *feature_view.inference_helper_columns
        )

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

        # Setting data directly in spark dataframe since spark dataframe cannot be created directly using a constructor
        batch_dataframe.hopsworks_logging_metadata = logging_meta_data

        return batch_dataframe

    def _setup_gcp_hadoop_conf(self, storage_connector, path):
        PROPERTY_ENCRYPTION_KEY = "fs.gs.encryption.key"
        PROPERTY_ENCRYPTION_HASH = "fs.gs.encryption.key.hash"
        PROPERTY_ALGORITHM = "fs.gs.encryption.algorithm"
        PROPERTY_GCS_FS_KEY = "fs.AbstractFileSystem.gs.impl"
        PROPERTY_GCS_FS_VALUE = "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS"
        PROPERTY_GCS_ACCOUNT_ENABLE = "google.cloud.auth.service.account.enable"
        PROPERTY_ACCT_EMAIL = "fs.gs.auth.service.account.email"
        PROPERTY_ACCT_KEY_ID = "fs.gs.auth.service.account.private.key.id"
        PROPERTY_ACCT_KEY = "fs.gs.auth.service.account.private.key"
        # The AbstractFileSystem for 'gs:' URIs
        self._set_hadoop_conf_if_unset(PROPERTY_GCS_FS_KEY, PROPERTY_GCS_FS_VALUE)
        # Whether to use a service account for GCS authorization. Setting this
        # property to `false` will disable use of service accounts for authentication.
        self._set_hadoop_conf_if_unset(PROPERTY_GCS_ACCOUNT_ENABLE, "true")

        # The JSON key file of the service account used for GCS
        # access when google.cloud.auth.service.account.enable is true.
        local_path = self._add_file(storage_connector.key_path)
        with open(local_path) as f_in:
            jsondata = json.load(f_in)
        self._set_hadoop_conf(PROPERTY_ACCT_EMAIL, jsondata["client_email"])
        self._set_hadoop_conf(PROPERTY_ACCT_KEY_ID, jsondata["private_key_id"])
        self._set_hadoop_conf(PROPERTY_ACCT_KEY, jsondata["private_key"])

        if storage_connector.algorithm:
            # if encryption fields present
            self._set_hadoop_conf(PROPERTY_ALGORITHM, storage_connector.algorithm)
            self._set_hadoop_conf(
                PROPERTY_ENCRYPTION_KEY, storage_connector.encryption_key
            )
            self._set_hadoop_conf(
                PROPERTY_ENCRYPTION_HASH, storage_connector.encryption_key_hash
            )
        else:
            # unset if already set
            self._unset_hadoop_conf(PROPERTY_ALGORITHM)
            self._unset_hadoop_conf(PROPERTY_ENCRYPTION_HASH)
            self._unset_hadoop_conf(PROPERTY_ENCRYPTION_KEY)

        return path

    def _create_empty_df(self, streaming_df):
        return self._spark_session.createDataFrame([], streaming_df.schema)

    @staticmethod
    def _get_unique_values(feature_dataframe, feature_name):
        unique_values = feature_dataframe.select(feature_name).distinct().collect()
        return [field[feature_name] for field in unique_values]

    @staticmethod
    def _convert_spark_type_to_offline_type(spark_type, using_hudi):
        # The HiveSyncTool is strict and does not support schema evolution from tinyint/short to
        # int. Avro, on the other hand, does not support tinyint/short and delivers them as int
        # to Hive. Therefore, we need to force Hive to create int-typed columns in the first place.

        if not using_hudi:
            return spark_type.simpleString()
        if type(spark_type) is ByteType or type(spark_type) is ShortType:
            return "int"
        if type(spark_type) in [
            BooleanType,
            IntegerType,
            LongType,
            FloatType,
            DoubleType,
            DecimalType,
            TimestampType,
            DateType,
            StringType,
            ArrayType,
            StructType,
            BinaryType,
        ]:
            return spark_type.simpleString()

        raise ValueError(f"spark type {str(type(spark_type))} not supported")

    @staticmethod
    def _convert_offline_type_to_spark_type(offline_type):
        if offline_type[:6] == "array<":
            return ArrayType(
                Engine._convert_offline_type_to_spark_type(offline_type[6:-1])
            )
        if "struct<label:string,index:int>" in offline_type:
            return StructType(
                [
                    StructField("label", StringType(), True),
                    StructField("index", IntegerType(), True),
                ]
            )
        if offline_type.startswith("decimal"):
            return DecimalType()
        offline_type_spark_type_mapping = {
            "string": StringType(),
            "bigint": LongType(),
            "int": IntegerType(),
            "smallint": ShortType(),
            "tinyint": ByteType(),
            "float": FloatType(),
            "double": DoubleType(),
            "timestamp": TimestampType(),
            "boolean": BooleanType(),
            "date": DateType(),
            "binary": BinaryType(),
        }
        if offline_type in offline_type_spark_type_mapping:
            return offline_type_spark_type_mapping[offline_type]
        raise FeatureStoreException(
            f"Offline type {offline_type} cannot be converted to a spark type."
        )

    @staticmethod
    def _cast_columns(df, schema, online=False):
        pyspark_schema = {
            _feat.name: Engine._convert_offline_type_to_spark_type(_feat.type)
            for _feat in schema
        }
        for _feat in pyspark_schema:
            df = df.withColumn(_feat, col(_feat).cast(pyspark_schema[_feat]))
        return df

    @staticmethod
    def _is_connector_type_supported(type):
        return True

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

    def _get_feature_logging_df(
        self,
        logging_data: pd.DataFrame
        | pyspark.sql.DataFrame
        | list[list]
        | np.ndarray = None,
        logging_feature_group_features: list[feature.Feature] = None,
        logging_feature_group_feature_names: list[str] = None,
        logging_features: list[str] = None,
        transformed_features: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        untransformed_features: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        predictions: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        serving_keys: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        helper_columns: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        request_parameters: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        event_time: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        extra_logging_features: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
            list[str],
            str,
        ]
        | None = None,
        request_id: tuple[
            pd.DataFrame | pyspark.sql.DataFrame | list[list] | np.ndarray,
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
    ) -> tuple[pyspark.sql.DataFrame, list[str], list[str]]:
        """Function that combines all the logging data into a single dataframe that can be written to the logging feature group.

        The function takes care of renaming the prediction columns, creating a json column for the request parameters and adding the meta data columns.

        Parameters:
            logging_data: The data to be logged.
            logging_feature_group_features: The features of the logging feature group.
            logging_feature_group_feature_names: The names of the logging feature group features.
            logging_features: The names of the logging features, this excludes the names of all metadata columns.
            transformed_features: A tuple containing the transformed features and their feature names and a log component name (a constant named "transformed_features").
            untransformed_features: A tuple containing the untransformed features and their feature names and a log component name (a constant named "untransformed_features").
            predictions: A tuple containing the predictions and their feature names and a log component name (a constant named "predictions").
            serving_keys: A tuple containing the serving keys and their feature names and a log component name (a constant named "serving_keys").
            helper_columns: A tuple containing the helper columns and their feature names and a log component name (a constant named "helper_columns").
            request_parameters: A tuple containing the request parameters and their feature names and a log component name (a constant named "request_parameters").
            event_time: A tuple containing the event time and their feature names and a log component name (a constant named "event_time").
            extra_logging_features: A tuple containing extra logging features and their feature names and a log component name (a constant named "extra_logging_features").
            request_id: A tuple containing the request id and their feature names and a log component name (a constant named "request_id").
            td_col_name: The name of the training dataset version column.
            time_col_name: The name of the time column.
            model_col_name: The name of the model column.
            training_dataset_version: The version of the training dataset.
            model_name: The name of the model.
            model_version: The version of the model.

        Returns:
            A tuple of (dataframe, additional_feature_names, missing_feature_names).
        """
        TEMP_JOIN_KEY = "row_id"

        if logging_data is not None:
            try:
                logging_df = (
                    self._convert_to_default_dataframe(logging_data, logging_features)
                    if logging_data is not None
                    else None
                )
            except AssertionError as e:
                raise FeatureStoreException(
                    f"Error logging data `{constants.FEATURE_LOGGING.LOGGING_DATA}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.LOGGING_DATA}` to ensure that it has the following features : {logging_features}."
                ) from e

            logging_df = logging_df.withColumn(
                TEMP_JOIN_KEY,
                row_number().over(Window.orderBy(monotonically_increasing_id())),
            )
        else:
            logging_df = None
        user_passed_request_parameters = []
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
            if data is None:
                continue
            try:
                df = (
                    self._convert_to_default_dataframe(data, feature_names)
                    if data is not None or feature_names
                    else None
                )
            except AssertionError as e:
                raise FeatureStoreException(
                    f"Error logging data `{log_component_name}` do not have all required features. Please check the `{log_component_name}` to ensure that it has the following features : {feature_names}."
                ) from e
            if df.count() == 0:
                continue
            if logging_df is None or logging_df.count() == 0:
                logging_df = df
                logging_df = logging_df.withColumn(
                    TEMP_JOIN_KEY,
                    row_number().over(Window.orderBy(monotonically_increasing_id())),
                )
            elif df.count() == 1 and logging_df.count() > 1:
                df = df.withColumn(
                    TEMP_JOIN_KEY,
                    row_number().over(Window.orderBy(monotonically_increasing_id())),
                )

                missing_columns = [
                    column_name
                    for column_name in df.columns
                    if (
                        column_name not in logging_df.columns
                        or column_name == TEMP_JOIN_KEY
                    )
                ]

                logging_df = logging_df.join(
                    df.select(*missing_columns), TEMP_JOIN_KEY, "left"
                )
            elif df.count() != logging_df.count():
                raise FeatureStoreException(
                    f"Length of `{log_component_name}` provided do not match other arguments. Please check the logging data to make sure that all arguments have the same length."
                )
            else:
                df = df.withColumn(
                    TEMP_JOIN_KEY,
                    row_number().over(Window.orderBy(monotonically_increasing_id())),
                )
                common_columns = [
                    column_name
                    for column_name in df.columns
                    if column_name in logging_df.columns
                    and column_name != TEMP_JOIN_KEY
                ]
                # Dropping common columns so that it gets overwritten
                if common_columns:
                    logging_df = logging_df.drop(*common_columns)

                logging_df = logging_df.join(df.select("*"), TEMP_JOIN_KEY, "left")

            if log_component_name == constants.FEATURE_LOGGING.REQUEST_PARAMETERS:
                user_passed_request_parameters = [
                    col for col in df.columns if col != TEMP_JOIN_KEY
                ]

        # Renaming prediction columns to the name they take in the logging feature group
        # (predicted_<label>, or the bare label name for legacy pre-FSTORE-1871 feature groups).
        _, predictions_feature_names, _ = predictions
        prediction_column_names = FeatureLogging._prediction_column_names(
            predictions_feature_names or [], logging_feature_group_feature_names
        )
        for prediction_feature_name, target_name in prediction_column_names.items():
            if target_name != prediction_feature_name:
                logging_df = logging_df.withColumnRenamed(
                    prediction_feature_name, target_name
                )

        # Creating a json column for request parameters
        missing_request_parameters = []
        _, request_parameter_columns, _ = request_parameters
        if request_parameter_columns and (
            constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME
            not in logging_df.columns
        ):
            from pyspark.sql.functions import struct, to_json

            avaiable_request_parameters = [
                column_name
                for column_name in logging_df.columns
                if column_name in request_parameter_columns
            ]
            missing_request_parameters = [
                column_name
                for column_name in request_parameter_columns
                if column_name not in avaiable_request_parameters
                and column_name not in user_passed_request_parameters
            ]

            for column_name in missing_request_parameters:
                logging_df = logging_df.withColumn(column_name, lit(None))

            request_parameter_columns += [
                col
                for col in user_passed_request_parameters
                if col not in request_parameter_columns
            ]

            logging_df = logging_df.withColumn(
                constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME,
                regexp_replace(
                    to_json(struct(*request_parameter_columns)), r"([,:])", r"$1 "
                ),
            )

            # Drop individual request parameter columns that are not part of the logging feature group.
            logging_df = logging_df.drop(
                *[
                    feature
                    for feature in request_parameter_columns
                    if feature not in logging_feature_group_feature_names
                ]
            )
        # Adding meta data columns
        uuid_udf = udf(lambda: str(uuid.uuid4()), StringType())
        logging_df = logging_df.withColumn(
            td_col_name, lit(training_dataset_version).cast(LongType())
        )
        logging_df = logging_df.withColumn(
            model_col_name, lit(model_name).cast(StringType())
        )
        # Legacy (pre-FSTORE-1871) logging feature groups carry the version inside the
        # hsml_model value and have no model_version column to receive it.
        if model_col_name != constants.FEATURE_LOGGING.LEGACY_MODEL_COLUMN_NAME:
            logging_df = logging_df.withColumn(
                constants.FEATURE_LOGGING.MODEL_VERSION_COLUMN_NAME,
                lit(model_version).cast(StringType()),
            )
        now = datetime.now()
        logging_df = logging_df.withColumn(
            time_col_name, lit(now).cast(TimestampType())
        )
        logging_df = logging_df.withColumn("log_id", uuid_udf())

        # Removing the temporary row_id column
        logging_df = logging_df.drop(TEMP_JOIN_KEY)

        # Find all missing logging features and add them as null columns.
        # Find all additional logging features that are not part of the logging feature group and drop them.
        missing_logging_features = (
            set(logging_feature_group_feature_names) - set(logging_df.columns)
        ).union(missing_request_parameters)
        additional_logging_features = (
            set(logging_df.columns)
            - set(logging_feature_group_feature_names)
            - set(request_parameter_columns)
            - set(user_passed_request_parameters)
        )

        # Cast all features to their respective offline type before writing.
        for f in logging_feature_group_features:
            if f.name in missing_logging_features:
                try:
                    offline_type = Engine._convert_offline_type_to_spark_type(f.type)
                except FeatureStoreException:
                    offline_type = f.type
                try:
                    logging_df = logging_df.withColumn(
                        f.name,
                        lit(None).cast(offline_type),
                    )
                except Exception as e:
                    raise FeatureStoreException(
                        f"Feature '{f.name}' cannot be set as Null. Cast into type '{f.type}' failed."
                    ) from e
            else:
                try:
                    offline_type = Engine._convert_offline_type_to_spark_type(f.type)
                except FeatureStoreException:
                    offline_type = f.type
                try:
                    logging_df = logging_df.withColumn(
                        f.name,
                        col(f.name).cast(offline_type),
                    )
                except Exception as e:
                    raise FeatureStoreException(
                        f"Feature '{f.name}' cannot be cast into type '{f.type}'."
                    ) from e

        # Select the required columns
        return (
            logging_df.select(*logging_feature_group_feature_names),
            additional_logging_features,
            missing_logging_features,
        )

    @staticmethod
    def _read_feature_log(query, time_col, online: bool = False):
        df = query.read(online=online)
        return df.drop("log_id", time_col)

    def _get_spark_version(self):
        return self._spark_session.version

    def _check_supported_dataframe(self, dataframe: Any) -> bool | None:
        """Check if a dataframe is supported by the engine.

        Both Pandas and Spark dataframes are supported in the Spark Engine.

        Parameters:
            dataframe: A dataframe to check.

        Returns:
            `True` if the dataframe is supported, `False` otherwise.
        """
        if _is_spark_dataframe(dataframe) or isinstance(dataframe, pd.DataFrame):
            return True
        return None


class SchemaError(Exception):
    """Thrown when schemas don't match."""
