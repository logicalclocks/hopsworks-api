#
#   Copyright 2022 Hopsworks AB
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

import contextlib
import datetime
import io
import json
import logging
import os
import sys
import threading
from unittest.mock import MagicMock, PropertyMock, call, mock_open

import fastavro
import hopsworks_common
import numpy
import pandas as pd
import pyspark.sql
import pytest
from hopsworks_common import constants
from hsfs import (
    expectation_suite,
    feature,
    feature_group,
    feature_view,
    storage_connector,
    training_dataset,
    transformation_function,
    util,
)
from hsfs.builtin_transformations import min_max_scaler
from hsfs.client import exceptions
from hsfs.constructor import fs_query as fs_query_mod
from hsfs.constructor import hudi_feature_group_alias, query
from hsfs.core import data_source as ds
from hsfs.core import (
    online_ingestion,
    training_dataset_engine,
    transformation_function_engine,
)
from hsfs.core.constants import GE_MAJOR, HAS_GREAT_EXPECTATIONS
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import spark
from hsfs.hopsworks_udf import udf
from hsfs.serving_key import ServingKey
from hsfs.training_dataset_feature import TrainingDatasetFeature
from hsfs.transformation_function import TransformationType
from hsfs.transformation_statistics import TransformationStatistics
from pyspark.sql import DataFrame, Row, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    lit,
    monotonically_increasing_id,
    regexp_replace,
    row_number,
    struct,
    to_json,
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
    MapType,
    ShortType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)


hopsworks_common.connection._hsfs_engine_type = "spark"
_PANDAS_UNSUPPORTED_BY_PYSPARK = tuple(
    int(part) for part in pd.__version__.split(".")[:2]
) < (2, 2)


@pytest.fixture(autouse=True)
def fresh_s3_bucket_registry(monkeypatch):
    monkeypatch.setattr(spark, "_S3_BUCKET_STORES", {})


@pytest.mark.skipif(
    sys.platform.startswith("win"),
    reason="Spark tests transiently fail on Windows.",
)
@pytest.mark.skipif(
    _PANDAS_UNSUPPORTED_BY_PYSPARK,
    reason="PySpark 4.1 requires pandas >= 2.2.0.",
)
class TestSpark:
    # Helper Functions
    @staticmethod
    def get_expected_logging_df(
        logging_data=None,
        untransformed_feature_df=None,
        transformed_feature_df=None,
        predictions_df=None,
        serving_keys_df=None,
        inference_helper_df=None,
        extra_log_columns_df=None,
        event_time_df=None,
        request_id_df=None,
        request_parameters_df=None,
        logging_feature_group_features=None,
        spark_engine=None,
        metadata_logging_columns=None,
        column_names=None,
    ):
        logging_df = None
        missing_columns = []
        additional_columns = []

        # Aggregate all logging dataframes
        for df in [
            logging_data,
            untransformed_feature_df,
            transformed_feature_df,
            predictions_df,
            serving_keys_df,
            inference_helper_df,
            extra_log_columns_df,
            event_time_df,
            request_id_df,
            request_parameters_df,
        ]:
            if df is None:
                continue
            if logging_df is None:
                logging_df = df
                logging_df = logging_df.withColumn(
                    "row_id_temp",
                    row_number().over(Window.orderBy(monotonically_increasing_id())),
                )
                continue
            duplicate_columns = [
                col
                for col in df.columns
                if col in logging_df.columns and col != "row_id_temp"
            ]
            df = df.withColumn(
                "row_id_temp",
                row_number().over(Window.orderBy(monotonically_increasing_id())),
            )
            logging_df = logging_df.drop(*duplicate_columns)
            logging_df = logging_df.join(df, on="row_id_temp", how="left")

        expected_columns = [feature.name for feature in logging_feature_group_features]
        metadata_logging_columns_names = [col.name for col in metadata_logging_columns]

        # Rename Prediction columns
        for col in column_names["predictions"]:
            if col in logging_df.columns:
                logging_df = logging_df.withColumnRenamed(col, f"predicted_{col}")

        # Handle request parameters
        user_passed_request_params = (
            request_parameters_df.columns if request_parameters_df is not None else []
        )
        avaiable_request_params = [
            col
            for col in column_names["request_parameters"]
            if col not in user_passed_request_params and col in logging_df.columns
        ]
        missing_request_params = [
            col
            for col in column_names["request_parameters"]
            if col not in user_passed_request_params and col not in logging_df.columns
        ]

        if not user_passed_request_params and avaiable_request_params:
            request_parameters_df = logging_df.select(
                *(avaiable_request_params + ["row_id_temp"])
            )
        elif avaiable_request_params:
            request_parameters_df = request_parameters_df.withColumn(
                "row_id_temp",
                row_number().over(Window.orderBy(monotonically_increasing_id())),
            )
            request_parameters_df = request_parameters_df.join(
                logging_df.select(*avaiable_request_params + ["row_id_temp"]),
                on="row_id_temp",
                how="left",
            )

        if request_parameters_df is not None:
            for col in missing_request_params:
                if col in logging_df.columns:
                    request_parameters_df = request_parameters_df.withColumn(
                        col, lit(None)
                    )
            logging_df = logging_df.drop(
                *[
                    col
                    for col in request_parameters_df.columns
                    if col in logging_df.columns and col != "row_id_temp"
                ]
            )
            if "row_id_temp" not in request_parameters_df.columns:
                request_parameters_df = request_parameters_df.withColumn(
                    "row_id_temp",
                    row_number().over(Window.orderBy(monotonically_increasing_id())),
                )
            logging_df = logging_df.join(
                request_parameters_df, on="row_id_temp", how="left"
            )
            logging_df = logging_df.withColumn(
                constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME,
                regexp_replace(
                    to_json(
                        struct(
                            *[
                                col
                                for col in request_parameters_df.columns
                                if col != "row_id_temp"
                            ]
                        )
                    ),
                    r"([,:])",
                    r"$1 ",
                ),
            )
        else:
            logging_df = logging_df.withColumn(
                constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME,
                lit(constants.FEATURE_LOGGING.EMPTY_REQUEST_PARAMETER_COLUMN_VALUE),
            )

        missing_columns = [
            col
            for col in expected_columns
            if col not in logging_df.columns
            and col not in metadata_logging_columns_names
        ]
        for col in missing_columns:
            logging_df = logging_df.withColumn(col, lit(None))
        missing_columns += [
            col for col in missing_request_params if col not in missing_columns
        ]
        additional_columns = [
            col
            for col in logging_df.columns
            if col not in expected_columns and col != "row_id_temp"
        ]

        return (
            logging_df.select(
                *[
                    col
                    for col in expected_columns
                    if col not in metadata_logging_columns_names
                ]
            ).cache(),
            expected_columns,
            additional_columns,
            missing_columns,
        )

    @staticmethod
    def get_logging_arguments(
        logging_data=None,
        transformed_features=None,
        untransformed_features=None,
        predictions=None,
        serving_keys=None,
        helper_columns=None,
        request_parameters=None,
        event_time=None,
        request_id=None,
        extra_logging_features=None,
        column_names=None,
        logging_feature_group_features=None,
    ):
        return {
            "logging_data": logging_data,
            "logging_feature_group_features": logging_feature_group_features,
            "logging_feature_group_feature_names": [
                feat.name for feat in logging_feature_group_features
            ],
            "logging_features": [
                feat.name
                for feat in logging_feature_group_features
                if feat.name not in constants.FEATURE_LOGGING.LOGGING_METADATA_COLUMNS
            ],
            "transformed_features": (
                transformed_features,
                column_names["transformed_features"],
                constants.FEATURE_LOGGING.TRANSFORMED_FEATURES,
            ),
            "untransformed_features": (
                untransformed_features,
                column_names["untransformed_features"],
                constants.FEATURE_LOGGING.UNTRANSFORMED_FEATURES,
            ),
            "predictions": (
                predictions,
                column_names["predictions"],
                constants.FEATURE_LOGGING.PREDICTIONS,
            ),
            "serving_keys": (
                serving_keys,
                column_names["serving_keys"],
                constants.FEATURE_LOGGING.SERVING_KEYS,
            ),
            "helper_columns": (
                helper_columns,
                column_names["helper_columns"],
                constants.FEATURE_LOGGING.INFERENCE_HELPER_COLUMNS,
            ),
            "request_parameters": (
                request_parameters,
                column_names["request_parameters"],
                constants.FEATURE_LOGGING.REQUEST_PARAMETERS,
            ),
            "event_time": (
                event_time,
                column_names["event_time"],
                constants.FEATURE_LOGGING.EVENT_TIME,
            ),
            "request_id": (
                request_id,
                column_names["request_id"],
                constants.FEATURE_LOGGING.REQUEST_ID,
            ),
            "extra_logging_features": (
                extra_logging_features,
                column_names["extra_logging_features"],
                constants.FEATURE_LOGGING.EXTRA_LOGGING_FEATURES,
            ),
            "td_col_name": constants.FEATURE_LOGGING.TRAINING_DATASET_VERSION_COLUMN_NAME,
            "time_col_name": constants.FEATURE_LOGGING.LOG_TIME_COLUMN_NAME,
            "model_col_name": constants.FEATURE_LOGGING.MODEL_COLUMN_NAME,
            "training_dataset_version": 1,
            "model_name": "test_model",
        }

    # Pytest Fixtures
    @pytest.fixture(scope="class")
    def spark_engine(self):
        spark_engine = spark.Engine()
        # Set shuffle partitions to 1 for testing purposes
        spark_engine._spark_session.conf.set("spark.sql.shuffle.partitions", "1")
        yield spark_engine

    @pytest.fixture
    def logging_features(self):
        meta_data_logging_columns = [
            feature.Feature(
                constants.FEATURE_LOGGING.LOG_ID_COLUMN_NAME,
                primary=True,
                type="string",
            ),
            feature.Feature(
                constants.FEATURE_LOGGING.TRAINING_DATASET_VERSION_COLUMN_NAME,
                type="int",
            ),
            feature.Feature(
                constants.FEATURE_LOGGING.LOG_TIME_COLUMN_NAME, type="timestamp"
            ),
            feature.Feature(constants.FEATURE_LOGGING.MODEL_COLUMN_NAME, type="string"),
            feature.Feature(
                constants.FEATURE_LOGGING.MODEL_VERSION_COLUMN_NAME, type="int"
            ),
        ]

        logging_features = [
            # Metdata Columns
            feature.Feature("primary_key", primary=True, type="bigint"),
            feature.Feature("event_time", type="timestamp"),
            feature.Feature("feature_1", type="double"),
            feature.Feature("feature_2", type="double"),
            feature.Feature("feature_3", type="int"),
            feature.Feature(
                constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label", type="string"
            ),
            feature.Feature("min_max_scaler_feature_3", type="double"),
            feature.Feature("extra_1", type="string"),
            feature.Feature("extra_2", type="int"),
            feature.Feature("inference_helper_1", type="double"),
            feature.Feature("rp_1", type="int"),
            feature.Feature("rp_2", type="int"),
            feature.Feature(
                constants.FEATURE_LOGGING.REQUEST_ID_COLUMN_NAME, type="string"
            ),
            feature.Feature(
                constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME, type="string"
            ),
        ]

        column_names = {
            "untransformed_features": ["feature_1", "feature_2", "feature_3"],
            "transformed_features": [
                "feature_1",
                "feature_2",
                "min_max_scaler_feature_3",
            ],
            "predictions": ["label"],
            "serving_keys": ["primary_key"],
            "helper_columns": ["inference_helper_1"],
            "request_parameters": ["rp_1", "rp_2"],
            "event_time": ["event_time"],
            "request_id": ["request_id"],
            "extra_logging_features": ["extra_1", "extra_2"],
        }
        yield logging_features, meta_data_logging_columns, column_names

    @pytest.fixture
    def logging_test_dataframe(self, spark_engine):
        # Create Spark DataFrame directly using schema
        schema = StructType(
            [
                StructField("primary_key", LongType(), True),
                StructField("event_time", TimestampType(), True),
                StructField("feature_1", DoubleType(), True),
                StructField("feature_2", DoubleType(), True),
                StructField("feature_3", IntegerType(), True),
                StructField("label", StringType(), True),
                StructField("min_max_scaler_feature_3", DoubleType(), True),
                StructField("rp_1", IntegerType(), True),
                StructField("rp_2", IntegerType(), True),
                StructField("extra_1", StringType(), True),
                StructField("extra_2", IntegerType(), True),
                StructField("request_id", StringType(), True),
                StructField("inference_helper_1", DoubleType(), True),
            ]
        )

        log_data_list = [
            (
                1,
                datetime.datetime(2025, 1, 1, 12, 0, 0),
                0.25,
                5.0,
                100,
                "A",
                0.25,
                1,
                4,
                "extra_a",
                10,
                "req_1",
                0.95,
            ),
            (
                2,
                datetime.datetime(2025, 1, 2, 13, 30, 0),
                0.75,
                10.2,
                200,
                "B",
                0.75,
                2,
                5,
                "extra_b",
                20,
                "req_2",
                0.85,
            ),
            (
                3,
                datetime.datetime(2025, 1, 3, 15, 45, 0),
                1.1,
                7.7,
                300,
                "A",
                1.1,
                3,
                6,
                "extra_c",
                30,
                "req_3",
                0.76,
            ),
        ]

        return spark_engine._spark_session.createDataFrame(
            log_data_list, schema
        ).cache()

    def test_sql(self, mocker):
        # Arrange
        mock_spark_engine_sql_offline = mocker.patch(
            "hsfs.engine.spark.Engine._sql_offline"
        )
        mocker.patch("hsfs.engine.spark.Engine._set_job_group")
        mock_spark_engine_return_dataframe_type = mocker.patch(
            "hsfs.engine.spark.Engine._return_dataframe_type"
        )

        spark_engine = spark.Engine()

        # Act
        spark_engine._sql(
            sql_query=None,
            feature_store=None,
            connector=None,
            dataframe_type=None,
            read_options=None,
        )

        # Assert
        assert mock_spark_engine_sql_offline.call_count == 1
        assert mock_spark_engine_return_dataframe_type.call_count == 1

    def test_sql_connector(self, mocker):
        # Arrange
        mock_spark_engine_sql_offline = mocker.patch(
            "hsfs.engine.spark.Engine._sql_offline"
        )
        mocker.patch("hsfs.engine.spark.Engine._set_job_group")
        mock_spark_engine_return_dataframe_type = mocker.patch(
            "hsfs.engine.spark.Engine._return_dataframe_type"
        )

        spark_engine = spark.Engine()

        connector = mocker.Mock()

        # Act
        spark_engine._sql(
            sql_query=None,
            feature_store=None,
            connector=connector,
            dataframe_type=None,
            read_options={"numPartitions": 5},
        )

        # Assert
        assert mock_spark_engine_sql_offline.call_count == 0
        assert connector.read.call_count == 1
        assert connector.read.call_args[0][2] == {"numPartitions": 5}
        assert mock_spark_engine_return_dataframe_type.call_count == 1

    def test_sql_offline(self, mocker):
        # Arrange
        mock_sql = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sql",
            new_callable=PropertyMock,
            return_value=mock_sql,
        )

        spark_engine = spark.Engine()

        # Act
        spark_engine._sql_offline(
            sql_query=None,
            feature_store=None,
        )

        # Assert
        assert mock_sql.call_count == 2

    def test_show(self, mocker):
        # Arrange
        mock_spark_engine_sql = mocker.patch("hsfs.engine.spark.Engine._sql")

        spark_engine = spark.Engine()

        # Act
        spark_engine._show(
            sql_query=None,
            feature_store=None,
            n=None,
            online_conn=None,
        )

        # Assert
        assert mock_spark_engine_sql.call_count == 1

    def test_set_job_group(self, mocker):
        # Arrange
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        # Act
        spark_engine._set_job_group(
            group_id=None,
            description=None,
        )

        # Assert
        mock_spark_context.setJobGroup.assert_called_once()

    def test_register_external_temporary_table(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_sc_read = mocker.patch("hsfs.storage_connector.JdbcConnector.read")

        spark_engine = spark.Engine()

        jdbc_connector = storage_connector.JdbcConnector(
            id=1,
            name="test_connector",
            featurestore_id=1,
            connection_string="",
            arguments="",
        )

        external_fg = feature_group.ExternalFeatureGroup(
            id=10,
            location="test_location",
            data_source=ds.DataSource(storage_connector=jdbc_connector),
        )

        # Act
        spark_engine._register_external_temporary_table(
            external_fg=external_fg,
            alias=None,
        )

        # Assert
        assert mock_sc_read.return_value.createOrReplaceTempView.call_count == 1

    def test_register_pushdown_query(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        json = backend_fixtures["fs_query"]["get"]["response"]
        fs_query = fs_query_mod.FsQuery.from_response_json(json)

        # A warehouse that folds unquoted identifiers hands back upper-case columns, while
        # feature names in the feature store are always lower case.
        mocker.patch(
            "hsfs.storage_connector.JdbcConnector.read",
            return_value=spark_engine._spark_session.createDataFrame(
                [("key", 1)], ["PK1", "Value_2"]
            ),
        )

        # Act
        result = spark_engine._register_pushdown_query(fs_query)

        # Assert
        # The view name carries a unique suffix, so match the prefix and read the view back.
        assert result.startswith("SELECT * FROM pushdown_result_hopsworks_")
        assert spark_engine._spark_session.sql(result).columns == ["pk1", "value_2"]

    def test_register_pushdown_query_uses_a_distinct_view_per_call(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        json = backend_fixtures["fs_query"]["get"]["response"]
        fs_query = fs_query_mod.FsQuery.from_response_json(json)

        mocker.patch(
            "hsfs.storage_connector.JdbcConnector.read",
            side_effect=[
                spark_engine._spark_session.createDataFrame([("a",)], ["PK1"]),
                spark_engine._spark_session.createDataFrame([("b",)], ["PK1"]),
            ],
        )

        # Act
        first = spark_engine._register_pushdown_query(fs_query)
        second = spark_engine._register_pushdown_query(fs_query)

        # Assert
        # Two reads in one session must not answer from each other's result.
        assert first != second
        assert spark_engine._spark_session.sql(first).collect()[0][0] == "a"
        assert spark_engine._spark_session.sql(second).collect()[0][0] == "b"

    def test_register_hudi_temporary_table(self, mocker):
        # Arrange
        mock_hudi_engine = mocker.patch("hsfs.core.hudi_engine.HudiEngine")
        mocker.patch("hsfs.feature_group.FeatureGroup.from_response_json")

        spark_engine = spark.Engine()

        hudi_fg_alias = hudi_feature_group_alias.HudiFeatureGroupAlias(
            feature_group=None, alias=None
        )

        # Act
        spark_engine._register_hudi_temporary_table(
            hudi_fg_alias=hudi_fg_alias,
            feature_store_id=None,
            feature_store_name=None,
            read_options=None,
        )

        # Assert
        assert mock_hudi_engine.return_value._register_temporary_table.call_count == 1

    def test_register_delta_temporary_table(self, mocker):
        # Arrange
        mock_delta_engine = mocker.patch("hsfs.core.delta_engine.DeltaEngine")
        mocker.patch("hsfs.feature_group.FeatureGroup.from_response_json")

        spark_engine = spark.Engine()

        hudi_fg_alias = hudi_feature_group_alias.HudiFeatureGroupAlias(
            feature_group=None, alias=None
        )

        # Act
        spark_engine._register_delta_temporary_table(
            delta_fg_alias=hudi_fg_alias,
            feature_store_id=None,
            feature_store_name=None,
            read_options=None,
        )

        # Assert
        assert mock_delta_engine.return_value._register_temporary_table.call_count == 1

    def test_return_dataframe_type_default(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_df = mocker.Mock()

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df

    def test_return_dataframe_type_spark(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_df = mocker.Mock()

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="spark",
        )

        # Assert
        assert result == mock_df

    def test_return_dataframe_type_pandas(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_df = mocker.Mock(spec=DataFrame)

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="pandas",
        )
        # Assert
        assert result == mock_df.toPandas()

        mock_df = mocker.Mock(spec=pd.DataFrame)

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="pandas",
        )
        # Assert
        assert result == mock_df

    def test_return_dataframe_type_numpy(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_df = mocker.Mock(spec=DataFrame)

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="numpy",
        )

        # Assert
        assert result == mock_df.toPandas().values

        mock_df = mocker.Mock(spec=pd.DataFrame)

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="numpy",
        )
        # Assert
        assert result == mock_df.values

    def test_return_dataframe_type_python(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_df = mocker.Mock(spec=DataFrame)

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="python",
        )

        # Assert
        assert result == mock_df.toPandas().values.tolist()

        mock_df = mocker.Mock(spec=pd.DataFrame)

        # Act
        result = spark_engine._return_dataframe_type(
            dataframe=mock_df,
            dataframe_type="python",
        )
        # Assert
        assert result == mock_df.values.tolist()

    def test_return_dataframe_type_other(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_df = mocker.Mock()

        # Act
        with pytest.raises(TypeError) as e_info:
            spark_engine._return_dataframe_type(
                dataframe=mock_df,
                dataframe_type="other",
            )

        # Assert
        assert (
            str(e_info.value)
            == "Dataframe type `other` not supported on this platform."
        )

    def test_convert_to_default_dataframe_list_1dimension(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        with pytest.raises(TypeError) as e_info:
            spark_engine._convert_to_default_dataframe(
                dataframe=[],
            )

        # Assert
        assert (
            str(e_info.value)
            == "Cannot convert numpy array that do not have two dimensions to a dataframe. The number of dimensions are: 1"
        )

    def test_convert_to_default_dataframe_list(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        expected = pd.DataFrame(data=d)

        # Act
        result = spark_engine._convert_to_default_dataframe(
            dataframe=[[1, "test_1"], [2, "test_2"]],
        )

        # Assert
        result_df = result.toPandas()
        assert list(result_df) == list(expected)
        for column in list(result_df):
            assert result_df[column].equals(result_df[column])

    def test_convert_to_default_dataframe_numpy_array(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        expected = pd.DataFrame(data=d)

        # Act
        result = spark_engine._convert_to_default_dataframe(
            dataframe=numpy.array([[1, "test_1"], [2, "test_2"]]),
        )

        # Assert
        result_df = result.toPandas()
        assert list(result_df) == list(expected)
        for column in list(result_df):
            assert result_df[column].equals(result_df[column])

    def test_convert_to_default_dataframe_pandas_dataframe(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        expected = pd.DataFrame(data=d)

        # Act
        result = spark_engine._convert_to_default_dataframe(
            dataframe=expected,
        )

        # Assert
        result_df = result.toPandas()
        assert list(result_df) == list(expected)
        for column in list(result_df):
            assert result_df[column].equals(result_df[column])

    def test_convert_to_default_dataframe_returns_all_nullable(self):
        """Convert path produces an all-nullable schema.

        ``df.to(schema)`` is the Spark Connect-compatible replacement for
        ``createDataFrame(df.rdd, nullable_schema)``; this confirms it still
        produces an all-nullable schema on a classic Spark session.
        """
        # Arrange
        spark_engine = spark.Engine()
        original = spark_engine._spark_session.createDataFrame(
            [(1, "a"), (2, "b")], ["id", "name"]
        )

        # Act
        result = spark_engine._convert_to_default_dataframe(dataframe=original)

        # Assert — every field is nullable, regardless of source nullability.
        for field in result.schema.fields:
            assert field.nullable is True

    def test_convert_to_default_dataframe_does_not_call_rdd(self, mocker):
        """Convert path must not touch ``DataFrame.rdd``.

        ``df.rdd`` raises ``PySparkNotImplementedError`` under Spark Connect,
        so the conversion must use ``DataFrame.to`` instead.
        """
        # Arrange
        spark_engine = spark.Engine()
        original = spark_engine._spark_session.createDataFrame(
            [(1, "a")], ["id", "name"]
        )

        # Spy on the ``rdd`` property; if anyone touches it, the test fails.
        rdd_spy = mocker.patch.object(
            type(original),
            "rdd",
            new_callable=mocker.PropertyMock,
        )

        # Act
        spark_engine._convert_to_default_dataframe(dataframe=original)

        # Assert — the conversion path no longer touches ``.rdd``.
        rdd_spy.assert_not_called()

    def test_convert_to_default_dataframe_pyspark_rdd(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"_1": [1, 2], "_2": ["test_1", "test_2"]}
        expected = pd.DataFrame(data=d)

        rdd = spark_engine._spark_session.sparkContext.parallelize(
            [[1, "test_1"], [2, "test_2"]]
        )

        # Act
        result = spark_engine._convert_to_default_dataframe(
            dataframe=rdd,
        )

        # Assert
        result_df = result.toPandas()
        assert list(result_df) == list(expected)
        for column in list(result_df):
            assert result_df[column].equals(result_df[column])

    def test_convert_to_default_dataframe_pyspark_dataframe(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        expected = pd.DataFrame(data=d)

        df = spark_engine._spark_session.createDataFrame(expected)

        # Act
        result = spark_engine._convert_to_default_dataframe(
            dataframe=df,
        )

        # Assert
        result_df = result.toPandas()
        assert list(result_df) == list(expected)
        for column in list(result_df):
            assert result_df[column].equals(result_df[column])

    def test_convert_to_default_dataframe_pyspark_dataframe_capitalized_columns(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "Col_1": ["test_1", "test_2"]}
        expected = pd.DataFrame(data=d)

        df = spark_engine._spark_session.createDataFrame(expected)

        # Act
        result = spark_engine._convert_to_default_dataframe(
            dataframe=df,
        )

        # Assert
        result_df = result.toPandas()
        assert list(result_df) != list(expected)
        for column in list(result_df):
            assert result_df[util._autofix_feature_name(column)].equals(
                result_df[column]
            )

    def test_convert_to_default_dataframe_wrong_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        with pytest.raises(TypeError) as e_info:
            spark_engine._convert_to_default_dataframe(
                dataframe=None,
            )

        # Assert
        assert (
            str(e_info.value)
            == "The provided dataframe type is not recognized. Supported types are: spark rdds, spark dataframes, pandas dataframes, python 2D lists, and numpy 2D arrays. The provided dataframe has type: <class 'NoneType'>"
        )

    def test_convert_to_default_dataframe_nullable(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [None, "test_2"]}
        data = pd.DataFrame(data=d)

        schema = StructType(
            [
                StructField("col_0", IntegerType(), nullable=False),
                StructField("col_1", StringType(), nullable=False),
                StructField("col_2", StringType(), nullable=True),
            ]
        )
        original_df = spark_engine._spark_session.createDataFrame(data, schema=schema)

        # Act
        result_df = spark_engine._convert_to_default_dataframe(dataframe=original_df)

        # Assert
        original_schema = StructType(
            [
                StructField("col_0", IntegerType(), nullable=False),
                StructField("col_1", StringType(), nullable=False),
                StructField("col_2", StringType(), nullable=True),
            ]
        )
        result_schema = StructType(
            [
                StructField("col_0", IntegerType(), nullable=True),
                StructField("col_1", StringType(), nullable=True),
                StructField("col_2", StringType(), nullable=True),
            ]
        )

        assert original_schema == original_df.schema
        assert result_schema == result_df.schema

    def test_convert_to_default_dataframe_nullable_uppercase_and_spaced(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"COL_0": [1, 2], "COL_1": ["test_1", "test_2"], "COL 2": [None, "test_2"]}
        data = pd.DataFrame(data=d)

        schema = StructType(
            [
                StructField("COL_0", IntegerType(), nullable=False),
                StructField("COL_1", StringType(), nullable=False),
                StructField("COL 2", StringType(), nullable=True),
            ]
        )
        original_df = spark_engine._spark_session.createDataFrame(data, schema=schema)

        # Act
        result_df = spark_engine._convert_to_default_dataframe(dataframe=original_df)

        # Assert
        original_schema = StructType(
            [
                StructField("COL_0", IntegerType(), nullable=False),
                StructField("COL_1", StringType(), nullable=False),
                StructField("COL 2", StringType(), nullable=True),
            ]
        )
        result_schema = StructType(
            [
                StructField("col_0", IntegerType(), nullable=True),
                StructField("col_1", StringType(), nullable=True),
                StructField("col_2", StringType(), nullable=True),
            ]
        )

        assert original_schema == original_df.schema
        assert result_schema == result_df.schema

    def test_shallow_copy_dataframe_is_shallow(self):
        # Arrange
        spark_engine = spark.Engine()
        df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})

        # Act
        copy = spark_engine._shallow_copy_dataframe(df)

        # Assert - separate object but shares underlying arrays
        assert copy is not df
        assert copy["a"].values.base is df["a"].values.base or (
            copy["a"].values is df["a"].values
        )

    def test_shallow_copy_dataframe_column_assign_does_not_mutate_original(self):
        # Arrange - column assignment on the copy must not affect the original
        spark_engine = spark.Engine()
        df = pd.DataFrame({"a": [1, 2], "b": [3, 4]})
        original_columns = list(df.columns)

        # Act
        copy = spark_engine._shallow_copy_dataframe(df)
        copy["c"] = [5, 6]
        copy["a"] = [99, 99]

        # Assert
        assert list(df.columns) == original_columns
        assert list(df["a"]) == [1, 2]

    @pytest.mark.parametrize(
        "online_enabled, storage, stream, expected_online_calls, expected_offline_calls",
        [
            # cached fg
            ## not online_enabled
            (False, None, False, 0, 1),
            (False, "offline", False, 0, 1),
            (False, "online", False, 0, 0),
            ## online_enabled
            (True, None, False, 1, 1),
            (True, "offline", False, 0, 1),
            (True, "online", False, 1, 0),
            # stream fg
            ## not online_enabled
            (False, None, True, 0, 1),
            (False, "offline", True, 0, 1),
            (False, "online", True, 0, 0),
            ## online_enabled
            (True, None, True, 1, 1),
            (True, "offline", True, 0, 1),
            (True, "online", True, 1, 0),
        ],
    )
    def test_save_dataframe(
        self,
        mocker,
        online_enabled,
        storage,
        stream,
        expected_online_calls,
        expected_offline_calls,
    ):
        # Arrange
        mock_spark_engine_save_online_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._save_online_dataframe"
        )
        mock_spark_engine_save_offline_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._save_offline_dataframe"
        )

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            stream=stream,
        )

        # Act
        spark_engine._save_dataframe(
            feature_group=fg,
            dataframe=None,
            operation=None,
            online_enabled=online_enabled,
            storage=storage,
            offline_write_options=None,
            online_write_options=None,
            validation_id=None,
        )

        # Assert
        assert (
            mock_spark_engine_save_online_dataframe.call_count == expected_online_calls
        )
        assert (
            mock_spark_engine_save_offline_dataframe.call_count
            == expected_offline_calls
        )

    @pytest.mark.parametrize(
        "online_enabled, storage, expected_online_calls, expected_offline_calls",
        [
            # not online_enabled
            (False, None, 0, 0),
            (False, "offline", 0, 0),
            (False, "online", 0, 0),
            # online_enabled
            (True, None, 1, 0),
            (True, "offline", 0, 0),
            (True, "online", 1, 0),
        ],
    )
    def test_save_dataframe_external_fg(
        self,
        mocker,
        online_enabled,
        storage,
        expected_online_calls,
        expected_offline_calls,
    ):
        # Arrange
        mock_spark_engine_save_online_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._save_online_dataframe"
        )
        mock_spark_engine_save_offline_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._save_offline_dataframe"
        )

        spark_engine = spark.Engine()

        fg = feature_group.ExternalFeatureGroup(
            id=10,
            online_enabled=online_enabled,
        )

        # Act
        spark_engine._save_dataframe(
            feature_group=fg,
            dataframe=None,
            operation=None,
            online_enabled=online_enabled,
            storage=storage,
            offline_write_options=None,
            online_write_options=None,
            validation_id=None,
        )

        # Assert
        assert (
            mock_spark_engine_save_online_dataframe.call_count == expected_online_calls
        )
        assert (
            mock_spark_engine_save_offline_dataframe.call_count
            == expected_offline_calls
        )

    def test_save_stream_dataframe(self, mocker, backend_fixtures):
        # Arrange
        mock_common_client_get_instance = mocker.patch(
            "hopsworks_common.client._get_instance"
        )
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_spark_engine_serialize_to_avro = mocker.patch(
            "hsfs.engine.spark.Engine._serialize_to_avro"
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
        )
        fg.feature_store = mocker.Mock()
        project_id = 1
        fg.feature_store.project_id = project_id

        mock_common_client_get_instance.return_value._project_name = "test_project_name"

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        spark_engine._save_stream_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            query_name=None,
            output_mode="test_mode",
            await_termination=None,
            timeout=None,
            checkpoint_dir=None,
            write_options={"test_name": "test_value"},
        )

        # Assert
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.call_args[0][0]
            == "headers"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.call_args[
                0
            ][0]
            == "test_mode"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.call_args[
                0
            ][0]
            == "kafka"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][0]
            == "checkpointLocation"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][1]
            == f"/Projects/test_project_name/Resources/{self._get_spark_query_name(project_id, fg)}-checkpoint"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.call_args[
                1
            ]
            == {
                "kafka.bootstrap.servers": "test_bootstrap_servers",
                "kafka.security.protocol": "test_security_protocol",
                "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
                "kafka.ssl.key.password": "test_ssl_key_password",
                "kafka.ssl.keystore.location": "result_from_add_file",
                "kafka.ssl.keystore.password": "test_ssl_keystore_password",
                "kafka.ssl.truststore.location": "result_from_add_file",
                "kafka.ssl.truststore.password": "test_ssl_truststore_password",
                "kafka.test_option_name": "test_option_value",
                "test_name": "test_value",
            }
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][0]
            == "topic"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][1]
            == "test_online_topic_name"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.call_args[
                0
            ][0]
            == self._get_spark_query_name(project_id, fg)
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.return_value.start.return_value.awaitTermination.call_count
            == 0
        )

    def test_save_stream_dataframe_query_name(self, mocker, backend_fixtures):
        # Arrange
        mock_common_client_get_instance = mocker.patch(
            "hopsworks_common.client._get_instance"
        )
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_spark_engine_serialize_to_avro = mocker.patch(
            "hsfs.engine.spark.Engine._serialize_to_avro"
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
        )
        fg.feature_store = mocker.Mock()

        mock_common_client_get_instance.return_value._project_name = "test_project_name"

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        spark_engine._save_stream_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            query_name="test_query_name",
            output_mode="test_mode",
            await_termination=None,
            timeout=None,
            checkpoint_dir=None,
            write_options={"test_name": "test_value"},
        )

        # Assert
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.call_args[0][0]
            == "headers"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.call_args[
                0
            ][0]
            == "test_mode"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.call_args[
                0
            ][0]
            == "kafka"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][0]
            == "checkpointLocation"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][1]
            == "/Projects/test_project_name/Resources/test_query_name-checkpoint"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.call_args[
                1
            ]
            == {
                "kafka.bootstrap.servers": "test_bootstrap_servers",
                "kafka.security.protocol": "test_security_protocol",
                "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
                "kafka.ssl.key.password": "test_ssl_key_password",
                "kafka.ssl.keystore.location": "result_from_add_file",
                "kafka.ssl.keystore.password": "test_ssl_keystore_password",
                "kafka.ssl.truststore.location": "result_from_add_file",
                "kafka.ssl.truststore.password": "test_ssl_truststore_password",
                "kafka.test_option_name": "test_option_value",
                "test_name": "test_value",
            }
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][0]
            == "topic"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][1]
            == "test_online_topic_name"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.call_args[
                0
            ][0]
            == "test_query_name"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.return_value.start.return_value.awaitTermination.call_count
            == 0
        )

    def _get_spark_query_name(self, project_id, feature_group):
        return (
            f"insert_stream_{project_id}_{feature_group.id}"
            f"_{feature_group.name}_{feature_group.version}_onlinefs"
        )

    def test_save_stream_dataframe_checkpoint_dir(self, mocker, backend_fixtures):
        # Arrange
        mock_common_client_get_instance = mocker.patch(
            "hopsworks_common.client._get_instance"
        )
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_spark_engine_serialize_to_avro = mocker.patch(
            "hsfs.engine.spark.Engine._serialize_to_avro"
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
        )
        fg.feature_store = mocker.Mock()
        project_id = 1
        fg.feature_store.project_id = project_id

        mock_common_client_get_instance.return_value._project_name = "test_project_name"

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        spark_engine._save_stream_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            query_name=None,
            output_mode="test_mode",
            await_termination=None,
            timeout=None,
            checkpoint_dir="test_checkpoint_dir",
            write_options={"test_name": "test_value"},
        )

        # Assert
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.call_args[0][0]
            == "headers"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.call_args[
                0
            ][0]
            == "test_mode"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.call_args[
                0
            ][0]
            == "kafka"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][0]
            == "checkpointLocation"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][1]
            == "test_checkpoint_dir"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.call_args[
                1
            ]
            == {
                "kafka.bootstrap.servers": "test_bootstrap_servers",
                "kafka.security.protocol": "test_security_protocol",
                "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
                "kafka.ssl.key.password": "test_ssl_key_password",
                "kafka.ssl.keystore.location": "result_from_add_file",
                "kafka.ssl.keystore.password": "test_ssl_keystore_password",
                "kafka.ssl.truststore.location": "result_from_add_file",
                "kafka.ssl.truststore.password": "test_ssl_truststore_password",
                "kafka.test_option_name": "test_option_value",
                "test_name": "test_value",
            }
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][0]
            == "topic"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][1]
            == "test_online_topic_name"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.call_args[
                0
            ][0]
            == self._get_spark_query_name(project_id, fg)
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.return_value.start.return_value.awaitTermination.call_count
            == 0
        )

    def test_save_stream_dataframe_await_termination(self, mocker, backend_fixtures):
        # Arrange
        mock_common_client_get_instance = mocker.patch(
            "hopsworks_common.client._get_instance"
        )
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_spark_engine_serialize_to_avro = mocker.patch(
            "hsfs.engine.spark.Engine._serialize_to_avro"
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
        )
        fg.feature_store = mocker.Mock()
        project_id = 1
        fg.feature_store.project_id = project_id

        mock_common_client_get_instance.return_value._project_name = "test_project_name"

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        spark_engine._save_stream_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            query_name=None,
            output_mode="test_mode",
            await_termination=True,
            timeout=123,
            checkpoint_dir=None,
            write_options={"test_name": "test_value"},
        )

        # Assert
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.call_args[0][0]
            == "headers"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.call_args[
                0
            ][0]
            == "test_mode"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.call_args[
                0
            ][0]
            == "kafka"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][0]
            == "checkpointLocation"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.call_args[
                0
            ][1]
            == f"/Projects/test_project_name/Resources/{self._get_spark_query_name(project_id, fg)}-checkpoint"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.call_args[
                1
            ]
            == {
                "kafka.bootstrap.servers": "test_bootstrap_servers",
                "kafka.security.protocol": "test_security_protocol",
                "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
                "kafka.ssl.key.password": "test_ssl_key_password",
                "kafka.ssl.keystore.location": "result_from_add_file",
                "kafka.ssl.keystore.password": "test_ssl_keystore_password",
                "kafka.ssl.truststore.location": "result_from_add_file",
                "kafka.ssl.truststore.password": "test_ssl_truststore_password",
                "kafka.test_option_name": "test_option_value",
                "test_name": "test_value",
            }
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][0]
            == "topic"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.call_args[
                0
            ][1]
            == "test_online_topic_name"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.call_args[
                0
            ][0]
            == self._get_spark_query_name(project_id, fg)
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.return_value.start.return_value.awaitTermination.call_count
            == 1
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.writeStream.outputMode.return_value.format.return_value.option.return_value.options.return_value.option.return_value.queryName.return_value.start.return_value.awaitTermination.call_args[
                0
            ][0]
            == 123
        )

    def test_save_offline_dataframe(self, mocker):
        # Arrange
        mocker.patch(
            "hsfs.feature_group.FeatureGroup._get_table_name",
            return_value="test_get_table_name",
        )
        mock_hudi_engine = mocker.patch("hsfs.core.hudi_engine.HudiEngine")

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            id=10,
            time_travel_format="NONE",
        )
        fg.feature_store = mocker.Mock()

        mock_df = mocker.Mock()

        # Act
        spark_engine._save_offline_dataframe(
            feature_group=fg,
            dataframe=mock_df,
            operation=None,
            write_options={"test_name": "test_value"},
            validation_id=None,
        )

        # Assert
        assert mock_df.write.format.call_count == 1
        assert mock_hudi_engine.return_value._save_hudi_fg.call_count == 0
        assert mock_df.write.format.call_args[0][0] == "hive"
        assert mock_df.write.format.return_value.mode.call_args[0][0] == "append"
        assert mock_df.write.format.return_value.mode.return_value.options.call_args[
            1
        ] == {"test_name": "test_value"}
        assert (
            mock_df.write.format.return_value.mode.return_value.options.return_value.partitionBy.call_args[
                0
            ][0]
            == []
        )
        assert (
            mock_df.write.format.return_value.mode.return_value.options.return_value.partitionBy.return_value.saveAsTable.call_args[
                0
            ][0]
            == "test_get_table_name"
        )

    def test_save_offline_dataframe_partition_by(self, mocker):
        # Arrange
        mocker.patch(
            "hsfs.feature_group.FeatureGroup._get_table_name",
            return_value="test_get_table_name",
        )
        mock_hudi_engine = mocker.patch("hsfs.core.hudi_engine.HudiEngine")

        spark_engine = spark.Engine()

        f = feature.Feature(name="f", type="str", partition=True)
        f1 = feature.Feature(name="f1", type="str")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            features=[f, f1],
            time_travel_format="NONE",
        )

        mock_df = mocker.Mock()

        # Act
        spark_engine._save_offline_dataframe(
            feature_group=fg,
            dataframe=mock_df,
            operation=None,
            write_options={"test_name": "test_value"},
            validation_id=None,
        )

        # Assert
        assert mock_df.write.format.call_count == 1
        assert mock_hudi_engine.return_value._save_hudi_fg.call_count == 0
        assert mock_df.write.format.call_args[0][0] == "hive"
        assert mock_df.write.format.return_value.mode.call_args[0][0] == "append"
        assert mock_df.write.format.return_value.mode.return_value.options.call_args[
            1
        ] == {"test_name": "test_value"}
        assert (
            mock_df.write.format.return_value.mode.return_value.options.return_value.partitionBy.call_args[
                0
            ][0]
            == ["f"]
        )
        assert (
            mock_df.write.format.return_value.mode.return_value.options.return_value.partitionBy.return_value.saveAsTable.call_args[
                0
            ][0]
            == "test_get_table_name"
        )

    def test_save_offline_dataframe_hudi_time_travel_format(self, mocker):
        # Arrange
        mock_hudi_engine = mocker.patch("hsfs.core.hudi_engine.HudiEngine")

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            time_travel_format="HUDI",
        )

        mock_df = mocker.Mock()

        # Act
        spark_engine._save_offline_dataframe(
            feature_group=fg,
            dataframe=mock_df,
            operation=None,
            write_options=None,
            validation_id=None,
        )

        # Assert
        assert mock_df.write.format.call_count == 0
        assert mock_hudi_engine.return_value._save_hudi_fg.call_count == 1

    def test_save_offline_dataframe_iceberg_time_travel_format(self, mocker):
        # Arrange
        mock_iceberg_engine = mocker.patch("hsfs.core.iceberg_engine.IcebergEngine")

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            time_travel_format="ICEBERG",
        )

        mock_df = mocker.Mock()

        # Act
        spark_engine._save_offline_dataframe(
            feature_group=fg,
            dataframe=mock_df,
            operation="upsert",
            write_options=None,
            validation_id=None,
        )

        # Assert
        assert mock_df.write.format.call_count == 0
        assert mock_iceberg_engine.return_value._save_iceberg_fg.call_count == 1

    def test_add_cols_to_iceberg_table(self, mocker):
        # Arrange
        spark_engine = spark.Engine()
        jvm_mock = mocker.MagicMock()
        mocker.patch.object(spark_engine, "_jvm", jvm_mock)
        mocker.patch.object(spark_engine, "_spark_context", mocker.MagicMock())
        mocker.patch.object(spark_engine, "_is_connect", False)
        mock_sync = mocker.patch(
            "hsfs.core.iceberg_engine.IcebergEngine._sync_metastore"
        )

        table_mock = jvm_mock.org.apache.iceberg.hadoop.HadoopTables.return_value.load.return_value
        existing_field = mocker.Mock()
        existing_field.name.return_value = "f"
        table_mock.schema.return_value.columns.return_value = [existing_field]

        fg = mocker.MagicMock()
        fg.prepare_spark_location.return_value = "hopsfs://nn/fs.db/fg_1"
        f = feature.Feature(name="f", type="int")
        f1 = feature.Feature(name="col_1", type="string")
        f2 = feature.Feature(name="col_2", type="timestamp")
        fg.columns = [f, f1, f2]

        # Act
        spark_engine._add_cols_to_iceberg_table(fg)

        # Assert
        # only the missing columns are added, through a metadata-only commit;
        # timestamps map to timestamp_ntz to stay zone-less like Hive
        from_ddl_calls = [
            call.args[0]
            for call in jvm_mock.org.apache.spark.sql.types.StructType.fromDDL.call_args_list
        ]
        assert from_ddl_calls == ["col_1 string", "col_2 timestamp_ntz"]
        update_schema_mock = table_mock.updateSchema.return_value
        added_columns = [
            call.args[0] for call in update_schema_mock.addColumn.call_args_list
        ]
        assert added_columns == ["col_1", "col_2"]
        update_schema_mock.commit.assert_called_once()
        mock_sync.assert_called_once()

    def test_add_cols_to_iceberg_table_no_new_columns(self, mocker):
        # Arrange
        spark_engine = spark.Engine()
        jvm_mock = mocker.MagicMock()
        mocker.patch.object(spark_engine, "_jvm", jvm_mock)
        mocker.patch.object(spark_engine, "_spark_context", mocker.MagicMock())
        mocker.patch.object(spark_engine, "_is_connect", False)
        mock_sync = mocker.patch(
            "hsfs.core.iceberg_engine.IcebergEngine._sync_metastore"
        )

        table_mock = jvm_mock.org.apache.iceberg.hadoop.HadoopTables.return_value.load.return_value
        existing_field = mocker.Mock()
        existing_field.name.return_value = "f"
        table_mock.schema.return_value.columns.return_value = [existing_field]

        fg = mocker.MagicMock()
        fg.prepare_spark_location.return_value = "hopsfs://nn/fs.db/fg_1"
        fg.columns = [feature.Feature(name="f", type="int")]

        # Act
        spark_engine._add_cols_to_iceberg_table(fg)

        # Assert
        table_mock.updateSchema.assert_not_called()
        mock_sync.assert_not_called()

    def test_save_online_dataframe(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_spark_engine_serialize_to_avro = mocker.patch(
            "hsfs.engine.spark.Engine._serialize_to_avro"
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
        )
        fg.feature_store = mocker.Mock()

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        spark_engine._save_online_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            write_options={"test_name": "test_value"},
        )

        # Assert
        assert mock_spark_engine_serialize_to_avro.call_count == 1
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.call_args[0][0]
            == "headers"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.write.format.call_args[
                0
            ][0]
            == "kafka"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.write.format.return_value.options.call_args[
                1
            ]
            == {
                "kafka.bootstrap.servers": "test_bootstrap_servers",
                "kafka.security.protocol": "test_security_protocol",
                "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
                "kafka.ssl.key.password": "test_ssl_key_password",
                "kafka.ssl.keystore.location": "result_from_add_file",
                "kafka.ssl.keystore.password": "test_ssl_keystore_password",
                "kafka.ssl.truststore.location": "result_from_add_file",
                "kafka.ssl.truststore.password": "test_ssl_truststore_password",
                "kafka.test_option_name": "test_option_value",
                "test_name": "test_value",
            }
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.write.format.return_value.options.return_value.option.call_args[
                0
            ][0]
            == "topic"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.write.format.return_value.options.return_value.option.call_args[
                0
            ][1]
            == "test_online_topic_name"
        )
        assert (
            mock_spark_engine_serialize_to_avro.return_value.withColumn.return_value.write.format.return_value.options.return_value.option.return_value.save.call_count
            == 1
        )

    def _mock_online_ingestion_wait(self, mocker, backend_fixtures):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mocker.patch("hsfs.engine.spark.Engine._serialize_to_avro")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = (
            storage_connector.StorageConnector.from_response_json(json)
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        mock_get_online_ingestion = mocker.patch(
            "hsfs.feature_group.FeatureGroup.get_online_ingestion"
        )
        mock_get_latest_online_ingestion = mocker.patch(
            "hsfs.feature_group.FeatureGroup.get_latest_online_ingestion"
        )

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
            online_enabled=True,
        )
        fg.feature_store = mocker.Mock()
        fg._subject = {"id": 823}
        return fg, mock_get_online_ingestion, mock_get_latest_online_ingestion

    def test_save_online_dataframe_waits_on_its_own_online_ingestion(
        self, mocker, backend_fixtures
    ):
        # Arrange
        fg, mock_get_online_ingestion, mock_get_latest_online_ingestion = (
            self._mock_online_ingestion_wait(mocker, backend_fixtures)
        )
        spark_engine = spark.Engine()
        spark_df = spark_engine._spark_session.createDataFrame(
            pd.DataFrame(data={"col_0": [1, 2]})
        )

        # Act
        spark_engine._save_online_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            write_options={
                "wait_for_online_ingestion": True,
                "online_ingestion_options": {"mark_online_rows": False},
            },
        )

        # Assert: the wait follows the ingestion this write created, not whichever one the
        # backend reports as latest.
        mock_get_online_ingestion.assert_called_once_with(123)
        mock_get_online_ingestion.return_value.wait_for_completion.assert_called_once()
        mock_get_latest_online_ingestion.assert_not_called()

    def test_save_stream_dataframe_waits_on_its_own_online_ingestion(
        self, mocker, backend_fixtures
    ):
        # Arrange
        fg, mock_get_online_ingestion, mock_get_latest_online_ingestion = (
            self._mock_online_ingestion_wait(mocker, backend_fixtures)
        )
        spark_engine = spark.Engine()
        spark_df = spark_engine._spark_session.createDataFrame(
            pd.DataFrame(data={"col_0": [1, 2]})
        )

        # Act
        spark_engine._save_stream_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            query_name="test_query",
            output_mode="append",
            await_termination=True,
            timeout=1,
            checkpoint_dir="test_checkpoint_dir",
            write_options={"wait_for_online_ingestion": True},
        )

        # Assert
        mock_get_online_ingestion.assert_called_once_with(123)
        mock_get_online_ingestion.return_value.wait_for_completion.assert_called_once()
        mock_get_latest_online_ingestion.assert_not_called()

    def test_save_online_dataframe_sends_num_entries_by_default(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_spark_engine_serialize_to_avro = mocker.patch(
            "hsfs.engine.spark.Engine._serialize_to_avro"
        )
        mock_get_headers = mocker.patch(
            "hsfs.core.kafka_engine._get_headers", return_value={}
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        json_data = backend_fixtures["storage_connector"]["get_kafka_external"][
            "response"
        ]
        sc = storage_connector.StorageConnector.from_response_json(json_data)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
            features=[
                feature.Feature("col_0", primary=True),
                feature.Feature("col_1"),
            ],
        )
        fg.feature_store = mocker.Mock()

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        spark_engine._save_online_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            write_options={},
        )

        # Assert - num_entries should be dataframe row count (2) when flag is not set
        mock_get_headers.assert_called_once_with(
            fg,
            2,
            {
                "kafka.test_option_name": "test_option_value",
                "kafka.bootstrap.servers": "test_bootstrap_servers",
                "kafka.security.protocol": "test_security_protocol",
                "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
                "kafka.ssl.truststore.location": "result_from_add_file",
                "kafka.ssl.truststore.password": "test_ssl_truststore_password",
                "kafka.ssl.keystore.location": "result_from_add_file",
                "kafka.ssl.keystore.password": "test_ssl_keystore_password",
                "kafka.ssl.key.password": "test_ssl_key_password",
            },
            operation=None,
            storage="online",
        )
        mock_spark_engine_serialize_to_avro.assert_called_once()

    def test_save_online_dataframe_disable_online_ingestion_count(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_spark_engine_serialize_to_avro = mocker.patch(
            "hsfs.engine.spark.Engine._serialize_to_avro"
        )
        mock_get_headers = mocker.patch(
            "hsfs.core.kafka_engine._get_headers", return_value={}
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi._create_online_ingestion",
            return_value=online_ingestion.OnlineIngestion(id=123),
        )
        json_data = backend_fixtures["storage_connector"]["get_kafka_external"][
            "response"
        ]
        sc = storage_connector.StorageConnector.from_response_json(json_data)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
        )
        fg.feature_store = mocker.Mock()

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        spark_engine._save_online_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            write_options={
                "online_ingestion_options": {"disable_online_ingestion_count": True}
            },
        )

        # Assert - num_entries should be None when disable_online_ingestion_count is True
        mock_get_headers.assert_called_once_with(
            fg,
            None,
            {
                "kafka.test_option_name": "test_option_value",
                "kafka.bootstrap.servers": "test_bootstrap_servers",
                "kafka.security.protocol": "test_security_protocol",
                "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
                "kafka.ssl.truststore.location": "result_from_add_file",
                "kafka.ssl.truststore.password": "test_ssl_truststore_password",
                "kafka.ssl.keystore.location": "result_from_add_file",
                "kafka.ssl.keystore.password": "test_ssl_keystore_password",
                "kafka.ssl.key.password": "test_ssl_key_password",
                "online_ingestion_options": {"disable_online_ingestion_count": True},
            },
            operation=None,
            storage="online",
        )
        mock_spark_engine_serialize_to_avro.assert_called_once()

    def test_pad_online_delete_dataframe(self):
        # Arrange
        spark_engine = spark.Engine()

        features = [
            feature.Feature(name="id", type="bigint", primary=True),
            feature.Feature(name="name", type="string"),
            feature.Feature(name="scores", type="array<bigint>"),
            feature.Feature(name="created", type="timestamp"),
        ]
        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=["id"],
            partition_key=[],
            id=10,
            features=features,
        )

        delete_df = spark_engine._spark_session.createDataFrame(
            pd.DataFrame(data={"id": [1, 2], "ignored": ["a", "b"]})
        )

        # Act
        padded = spark_engine._pad_online_delete_dataframe(fg, delete_df)

        # Assert - every feature is present with its declared type, non-key values are
        # null, and a column the feature group does not have is dropped
        assert padded.columns == ["id", "name", "scores", "created"]
        assert {
            field.name: field.dataType.simpleString() for field in padded.schema
        } == {
            "id": "bigint",
            "name": "string",
            "scores": "array<bigint>",
            "created": "timestamp",
        }
        assert [row.asDict() for row in padded.orderBy("id").collect()] == [
            {"id": 1, "name": None, "scores": None, "created": None},
            {"id": 2, "name": None, "scores": None, "created": None},
        ]

    def test_pad_online_delete_dataframe_keeps_composite_primary_key(self):
        # Arrange
        spark_engine = spark.Engine()

        features = [
            feature.Feature(name="id", type="bigint", primary=True),
            feature.Feature(name="region", type="string", primary=True),
            feature.Feature(name="measurement", type="double"),
        ]
        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=["id", "region"],
            partition_key=[],
            id=10,
            features=features,
        )

        delete_df = spark_engine._spark_session.createDataFrame(
            pd.DataFrame(data={"id": [1], "region": ["eu"], "measurement": [3.5]})
        )

        # Act
        padded = spark_engine._pad_online_delete_dataframe(fg, delete_df)

        # Assert - both key columns keep the caller's values, and a value the caller
        # passed for a non-key feature is overridden with null
        assert padded.collect()[0].asDict() == {
            "id": 1,
            "region": "eu",
            "measurement": None,
        }

    def test_delete_online_dataframe_disable_online_ingestion_count(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mocker.patch("hsfs.engine.spark.Engine._serialize_to_avro")
        mock_get_headers = mocker.patch(
            "hsfs.core.kafka_engine._get_headers", return_value={}
        )

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )

        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json_data = backend_fixtures["storage_connector"]["get_kafka_external"][
            "response"
        ]
        sc = storage_connector.StorageConnector.from_response_json(json_data)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            online_topic_name="test_online_topic_name",
        )
        fg.feature_store = mocker.Mock()

        df = pd.DataFrame(data={"col_0": [1, 2], "col_1": ["test_1", "test_2"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)
        # the padding is covered by its own tests; keep the frame countable here
        mocker.patch(
            "hsfs.engine.spark.Engine._pad_online_delete_dataframe",
            return_value=spark_df,
        )

        # Act
        spark_engine._delete_online_dataframe(
            feature_group=fg,
            dataframe=spark_df,
            write_options={
                "online_ingestion_options": {"disable_online_ingestion_count": True}
            },
        )

        # Assert - num_entries should be None when disable_online_ingestion_count is True
        assert mock_get_headers.call_args[0][1] is None
        assert mock_get_headers.call_args[1]["operation"] == "delete"
        # the tombstone is for OnlineFS alone: the offline delete already hit the table
        assert mock_get_headers.call_args[1]["storage"] == "online"

    def test_serialize_to_avro(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_to_avro = mocker.patch("hsfs.engine.spark.to_avro")
        mock_to_avro.return_value = lit(b"111")

        fg_data = []
        fg_data.append(("ekarson", ["GRAVITY RUSH 2", "KING'S QUEST"]))
        fg_data.append(("ratmilkdrinker", ["NBA 2K", "CALL OF DUTY"]))
        pandas_df = pd.DataFrame(fg_data, columns=["account_id", "last_played_games"])

        df = spark_engine._spark_session.createDataFrame(pandas_df)

        features = [
            feature.Feature(name="account_id", type="str"),
            feature.Feature(name="last_played_games", type="array"),
        ]

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            features=features,
        )
        fg._subject = {
            "id": 1025,
            "subject": "fg_1",
            "version": 1,
            "schema": '{"type":"record","name":"fg_1","namespace":"test_featurestore.db","fields":[{"name":"account_id","type":["null","string"]},{"name":"last_played_games","type":["null",{"type":"array","items":["null","string"]}]}]}',
        }

        # Act
        serialized_df = spark_engine._serialize_to_avro(
            feature_group=fg,
            dataframe=df,
        )

        # Assert
        assert (
            serialized_df.schema.json()
            == '{"fields":[{"metadata":{},"name":"key","nullable":false,"type":"binary"},{"metadata":{},"name":"value","nullable":false,"type":"binary"}],"type":"struct"}'
        )

    def test_deserialize_from_avro(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        data = []
        data.append((b"2121", b"21212121"))
        data.append((b"1212", b"12121212"))
        pandas_df = pd.DataFrame(data, columns=["key", "value"])

        df = spark_engine._spark_session.createDataFrame(pandas_df)

        features = [
            feature.Feature(name="account_id", type="str"),
            feature.Feature(name="last_played_games", type="array"),
            feature.Feature(name="event_time", type="timestamp"),
        ]

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            features=features,
        )
        fg._subject = {
            "id": 1025,
            "subject": "fg_1",
            "version": 1,
            "schema": '{"type":"record","name":"fg_1","namespace":"test_featurestore.db","fields":[{"name":"account_id","type":["null","string"]},{"name":"last_played_games","type":["null",{"type":"array","items":["null","string"]}]},{"name":"event_time","type":["null",{"type":"long","logicalType":"timestamp-micros"}]}]}',
        }

        # Act
        deserialized_df = spark_engine._deserialize_from_avro(
            feature_group=fg,
            dataframe=df,
        )

        # Assert
        expected_schema = json.loads("""{
            "fields": [
                {"metadata": {}, "name": "key", "nullable": true, "type": "binary"},
                {"metadata": {}, "name": "value", "nullable": true, "type": {
                    "fields": [
                        {"metadata": {}, "name": "account_id", "nullable": true, "type": "string"},
                        {"metadata": {}, "name": "last_played_games", "nullable": true, "type": {
                            "containsNull": true, "elementType": "string", "type": "array"}},
                        {"metadata": {}, "name": "event_time", "nullable": true, "type": "timestamp"}
                    ],
                    "type": "struct"
                }}
            ],
            "type": "struct"
        }""")

        actual_schema = json.loads(deserialized_df.schema.json())
        assert actual_schema == expected_schema

    def test_serialize_deserialize_avro(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        now = datetime.datetime.now()

        fg_data = []
        fg_data.append(
            ("ekarson", ["GRAVITY RUSH 2", "KING'S QUEST"], pd.Timestamp(now))
        )
        fg_data.append(
            ("ratmilkdrinker", ["NBA 2K", "CALL OF DUTY"], pd.Timestamp(now))
        )
        pandas_df = pd.DataFrame(
            fg_data, columns=["account_id", "last_played_games", "event_time"]
        )

        df = spark_engine._spark_session.createDataFrame(pandas_df)

        features = [
            feature.Feature(name="account_id", type="str"),
            feature.Feature(name="last_played_games", type="array"),
            feature.Feature(name="event_time", type="timestamp"),
        ]

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            features=features,
        )
        fg._subject = {
            "id": 1025,
            "subject": "fg_1",
            "version": 1,
            "schema": '{"type":"record","name":"fg_1","namespace":"test_featurestore.db","fields":[{"name":"account_id","type":["null","string"]},{"name":"last_played_games","type":["null",{"type":"array","items":["null","string"]}]},{"name":"event_time","type":["null",{"type":"long","logicalType":"timestamp-micros"}]}]}',
        }

        # Act
        serialized_df = spark_engine._serialize_to_avro(
            feature_group=fg,
            dataframe=df,
        )

        deserialized_df = spark_engine._deserialize_from_avro(
            feature_group=fg,
            dataframe=serialized_df,
        )

        # Assert
        assert (
            serialized_df.schema.json()
            == '{"fields":[{"metadata":{},"name":"key","nullable":false,"type":"binary"},{"metadata":{},"name":"value","nullable":false,"type":"binary"}],"type":"struct"}'
        )
        assert df.schema == deserialized_df.schema["value"].dataType
        assert df.collect() == deserialized_df.select("value.*").collect()

    def test_serialize_deserialize_avro_with_struct_feature(self, mocker, spark_engine):
        # Arrange
        now = datetime.datetime.now()

        fg_data = []
        fg_data.append(
            ("ekarson", ["GRAVITY RUSH 2", "KING'S QUEST"], now, {"value": "test"})
        )
        fg_data.append(
            ("ratmilkdrinker", ["NBA 2K", "CALL OF DUTY"], now, {"value": "test"})
        )

        schema = StructType(
            [
                StructField("account_id", StringType(), True),
                StructField("last_played_games", ArrayType(StringType()), True),
                StructField("event_time", TimestampType(), True),
                StructField(
                    "struct_feature",
                    StructType([StructField("value", StringType(), True)]),
                ),
            ]
        )

        df = spark_engine._spark_session.createDataFrame(data=fg_data, schema=schema)

        features = [
            feature.Feature(name="account_id", type="str"),
            feature.Feature(name="last_played_games", type="array"),
            feature.Feature(name="event_time", type="timestamp"),
            feature.Feature(name="struct_feature", type="struct<value:string>"),
        ]

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            features=features,
        )
        fg._subject = {
            "id": 1025,
            "subject": "fg_1",
            "version": 1,
            "schema": '{"type":"record","name":"fg_1","namespace":"test_featurestore.db","fields":[{"name":"account_id","type":["null","string"]},{"name":"last_played_games","type":["null",{"type":"array","items":["null","string"]}]},{"name":"event_time","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},{"name":"struct_feature","type":["null",{"type":"record","name":"S_struct_feature","fields":[{"name":"value","type":["null","string"]}]}]}]}',
        }

        # Act
        serialized_df = spark_engine._serialize_to_avro(
            feature_group=fg,
            dataframe=df,
        )

        deserialized_df = spark_engine._deserialize_from_avro(
            feature_group=fg,
            dataframe=serialized_df,
        )

        # Assert
        assert (
            serialized_df.schema.json()
            == '{"fields":[{"metadata":{},"name":"key","nullable":false,"type":"binary"},{"metadata":{},"name":"value","nullable":false,"type":"binary"}],"type":"struct"}'
        )
        assert df.schema == deserialized_df.schema["value"].dataType
        assert df.collect() == deserialized_df.select("value.*").collect()

    def test_deserialize_from_avro_gives_records_that_cannot_be_deserialized_a_null_value(
        self, spark_engine
    ):
        # Arrange
        features = [
            feature.Feature(name="account_id", type="str"),
            feature.Feature(name="last_played_games", type="array"),
            feature.Feature(name="struct_feature", type="struct<value:string>"),
        ]
        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            features=features,
        )
        fg._subject = {
            "id": 1025,
            "subject": "fg_1",
            "version": 1,
            "schema": '{"type":"record","name":"fg_1","namespace":"test_featurestore.db","fields":[{"name":"account_id","type":["null","string"]},{"name":"last_played_games","type":["null",{"type":"array","items":["null","string"]}]},{"name":"struct_feature","type":["null",{"type":"record","name":"S_struct_feature","fields":[{"name":"value","type":["null","string"]}]}]}]}',
        }

        def encode(schema, datum):
            out = io.BytesIO()
            fastavro.schemaless_writer(
                out, fastavro.parse_schema(json.loads(schema)), datum
            )
            return out.getvalue()

        encoded_schema = fg._get_encoded_avro_schema()
        games = encode(fg._get_feature_avro_schema("last_played_games"), ["NBA 2K"])
        struct_value = encode(
            fg._get_feature_avro_schema("struct_feature"), {"value": "test"}
        )
        # Not a value of the schema
        bad = b"\x0a"
        records = [
            (
                "valid",
                encode(
                    encoded_schema,
                    {
                        "account_id": "ekarson",
                        "last_played_games": games,
                        "struct_feature": struct_value,
                    },
                ),
            ),
            (
                "all null",
                encode(
                    encoded_schema,
                    {
                        "account_id": None,
                        "last_played_games": None,
                        "struct_feature": None,
                    },
                ),
            ),
            (
                "encoded nulls",
                encode(
                    encoded_schema,
                    {
                        "account_id": "x",
                        "last_played_games": b"\x00",
                        "struct_feature": b"\x00",
                    },
                ),
            ),
            ("bad value", bad),
            (
                "null array with more bytes",
                encode(
                    encoded_schema,
                    {
                        "account_id": "x",
                        "last_played_games": b"\x00\x02",
                        "struct_feature": struct_value,
                    },
                ),
            ),
            (
                "bad array",
                encode(
                    encoded_schema,
                    {
                        "account_id": "x",
                        "last_played_games": bad,
                        "struct_feature": struct_value,
                    },
                ),
            ),
            (
                "bad struct",
                encode(
                    encoded_schema,
                    {
                        "account_id": "x",
                        "last_played_games": games,
                        "struct_feature": bad,
                    },
                ),
            ),
            ("no value", None),
        ]
        df = spark_engine._spark_session.createDataFrame(
            records, "key string, value binary"
        )

        # Act
        values = {
            row.key: row.value
            for row in spark_engine._deserialize_from_avro(fg, df).collect()
        }

        # Assert
        assert values == {
            "valid": Row(
                account_id="ekarson",
                last_played_games=["NBA 2K"],
                struct_feature=Row(value="test"),
            ),
            "all null": Row(
                account_id=None, last_played_games=None, struct_feature=None
            ),
            "encoded nulls": Row(
                account_id="x", last_played_games=None, struct_feature=None
            ),
            "bad value": None,
            "null array with more bytes": None,
            "bad array": None,
            "bad struct": None,
            "no value": None,
        }

    def test_get_training_data(self, mocker):
        # Arrange
        mock_spark_engine_write_training_dataset = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset"
        )

        spark_engine = spark.Engine()

        # Act
        spark_engine._get_training_data(
            training_dataset=None,
            feature_view_obj=None,
            query_obj=None,
            read_options=None,
            dataframe_type="default",
        )

        # Assert
        assert mock_spark_engine_write_training_dataset.call_count == 1

    def test_split_labels(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": ["test_1", "test_2"], "col_1": ["test_1", "test_2"]}
        df = pd.DataFrame(data=d)

        # Act
        result = spark_engine._split_labels(
            df=df, labels=None, dataframe_type="default"
        )

        # Assert
        assert result == (df, None)

    def test_split_labels_labels(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df_new = pd.DataFrame(data={"col_1": ["test_1", "test_2"]})
        expected_labels_df = pd.DataFrame(data={"col_0": [1, 2]})

        # Act
        df_new, labels_df = spark_engine._split_labels(
            df=spark_df, labels=["col_0"], dataframe_type="default"
        )

        # Assert
        result_df_new = df_new.toPandas()
        result_labels_df = labels_df.toPandas()
        assert result_labels_df.equals(expected_labels_df)
        assert result_df_new.equals(expected_df_new)

    def test_write_training_dataset(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mock_spark_engine_convert_to_default_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._convert_to_default_dataframe"
        )
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )
        mocker.patch("hsfs.engine.spark.Engine._split_df")
        mock_spark_engine_write_training_dataset_splits = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_splits"
        )

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
        )

        # Act
        with pytest.raises(ValueError) as e_info:
            spark_engine._write_training_dataset(
                training_dataset=td,
                query_obj=None,
                user_write_options=None,
                save_mode=None,
                read_options=None,
                feature_view_obj=None,
                to_df=None,
            )

        # Assert
        assert str(e_info.value) == "Dataset should be a query."
        assert (
            mock_spark_engine_convert_to_default_dataframe.return_value.coalesce.call_count
            == 0
        )
        assert mock_spark_engine_write_training_dataset_single.call_count == 0
        assert mock_spark_engine_write_training_dataset_splits.call_count == 0

    def test_get_training_data_accepts_feature_view_engine_call_shape(self, mocker):
        # FeatureViewEngine._get_training_data forwards the same arguments to
        # whichever engine is active, so the Spark engine must accept every
        # keyword the Python engine does (n_processes is accepted and ignored).
        # A missing parameter here only crashes inside a cluster Spark job, so
        # the call shape is pinned by this test.
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_write_training_dataset = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset"
        )
        mock_feature_view = mocker.patch("hsfs.feature_view.FeatureView")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            location="",
        )

        # Act: positional and keyword arguments exactly as
        # feature_view_engine.py passes them.
        result = spark_engine._get_training_data(
            td,
            mock_feature_view,
            mocker.Mock(spec=query.Query),
            {},
            "default",
            1,
            transformation_context={"k": "v"},
            n_processes=4,
        )

        # Assert
        assert result is mock_write_training_dataset.return_value
        kwargs = mock_write_training_dataset.call_args.kwargs
        assert kwargs["transformation_context"] == {"k": "v"}
        assert kwargs["training_dataset_version"] == 1

    @pytest.mark.parametrize(
        ("version", "to_df", "is_read"),
        [(1, True, True), (None, True, False), (1, False, False)],
    )
    def test_only_reading_an_existing_version_is_a_read(
        self, mocker, version, to_df, is_read
    ):
        # (1, False) recreates the version's files.
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mocker.patch("hsfs.engine.spark.Engine._convert_to_default_dataframe")
        mocker.patch("hsfs.engine.spark.Engine._write_training_dataset_single")
        fit = mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform"
        )
        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            location="",
        )

        spark.Engine()._write_training_dataset(
            training_dataset=td,
            query_obj=mocker.Mock(spec=query.Query),
            user_write_options={},
            save_mode="",
            feature_view_obj=None,
            to_df=to_df,
            training_dataset_version=version,
        )

        assert fit.call_args.kwargs["is_read"] is is_read

    def test_write_training_dataset_writes_fit_and_transform_result(self, mocker):
        # The writer receives the dataset returned by
        # TransformationFunctionEngine._fit_and_transform; no transformation is
        # applied at write time.
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mocker.patch("hsfs.engine.spark.Engine._convert_to_default_dataframe")
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )
        transformed_dataset = mocker.Mock()
        mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform",
            return_value=transformed_dataset,
        )
        mock_feature_view = mocker.patch("hsfs.feature_view.FeatureView")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            location="",
        )

        # Act
        spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=mocker.Mock(spec=query.Query),
            user_write_options={},
            save_mode=None,
            read_options={},
            feature_view_obj=mock_feature_view,
            to_df=True,
        )

        # Assert
        args = mock_spark_engine_write_training_dataset_single.call_args[0]
        assert args[0] is transformed_dataset

    @pytest.mark.parametrize("to_df", [False, True])
    def test_write_training_dataset_caches_the_query_result_for_the_fit(
        self, mocker, to_df
    ):
        # Fitting statistics and writing both read the query result.
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        dataset = mocker.Mock()
        mocker.patch(
            "hsfs.engine.spark.Engine._convert_to_default_dataframe",
            return_value=dataset,
        )
        mocker.patch("hsfs.engine.spark.Engine._write_training_dataset_single")
        mock_fit_and_transform = mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform"
        )
        feature_view_obj = mocker.Mock()
        feature_view_obj.transformation_functions = [
            mocker.Mock(**{"hopsworks_udf.statistics_required": True})
        ]
        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            location="",
        )

        spark.Engine()._write_training_dataset(
            training_dataset=td,
            query_obj=mocker.Mock(spec=query.Query),
            user_write_options={},
            save_mode=None,
            read_options={},
            feature_view_obj=feature_view_obj,
            to_df=to_df,
        )

        if to_df:
            # The caller would have no handle to release a cache.
            dataset.cache.assert_not_called()
            assert mock_fit_and_transform.call_args[0][2] is dataset
        else:
            cached = dataset.cache.return_value
            assert mock_fit_and_transform.call_args[0][2] is cached
            cached.unpersist.assert_called_once()

    def test_write_training_dataset_releases_the_cache_when_the_fit_fails(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        dataset = mocker.Mock()
        mocker.patch(
            "hsfs.engine.spark.Engine._convert_to_default_dataframe",
            return_value=dataset,
        )
        mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform",
            side_effect=RuntimeError("fit failed"),
        )
        feature_view_obj = mocker.Mock()
        feature_view_obj.transformation_functions = [
            mocker.Mock(**{"hopsworks_udf.statistics_required": True})
        ]
        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            location="",
        )

        with pytest.raises(RuntimeError):
            spark.Engine()._write_training_dataset(
                training_dataset=td,
                query_obj=mocker.Mock(spec=query.Query),
                user_write_options={},
                save_mode=None,
                read_options={},
                feature_view_obj=feature_view_obj,
            )

        dataset.cache.return_value.unpersist.assert_called_once()

    @pytest.mark.parametrize("fit_fails", [False, True])
    def test_write_training_dataset_splits_releases_the_split_caches(
        self, mocker, fit_fails
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mocker.patch("hsfs.engine.spark.Engine._write_training_dataset_splits")
        splits = {"train": mocker.Mock(), "test": mocker.Mock()}
        mocker.patch("hsfs.engine.spark.Engine._split_df", return_value=dict(splits))
        mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform",
            side_effect=RuntimeError("fit failed") if fit_fails else None,
        )
        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"train": 0.8, "test": 0.2},
            train_split="train",
            location="",
        )

        raised = (
            pytest.raises(RuntimeError, match="fit failed")
            if fit_fails
            else contextlib.nullcontext()
        )
        with raised:
            spark.Engine()._write_training_dataset(
                training_dataset=td,
                query_obj=mocker.Mock(spec=query.Query),
                user_write_options={},
                save_mode=None,
                read_options={},
                feature_view_obj=mocker.Mock(),
                to_df=False,
            )

        for split in splits.values():
            split.cache.return_value.unpersist.assert_called_once()

    def test_write_training_dataset_splits_writes_fit_and_transform_result(
        self, mocker
    ):
        # The cached raw splits are handed to _fit_and_transform as one
        # dictionary (with the training dataset version, so backend statistics
        # can be used); the writer receives the transformed frames.
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mock_spark_engine_write_training_dataset_splits = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_splits"
        )
        train_split_df = mocker.Mock()
        test_split_df = mocker.Mock()
        mocker.patch(
            "hsfs.engine.spark.Engine._split_df",
            return_value={"train": train_split_df, "test": test_split_df},
        )
        transformed_splits = {"train": mocker.Mock(), "test": mocker.Mock()}
        mock_fit_and_transform = mocker.patch(
            "hsfs.core.transformation_function_engine.TransformationFunctionEngine._fit_and_transform",
            return_value=transformed_splits,
        )
        mock_feature_view = mocker.patch("hsfs.feature_view.FeatureView")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"train": 0.8, "test": 0.2},
            train_split="train",
            location="",
        )

        # Act
        spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=mocker.Mock(spec=query.Query),
            user_write_options={},
            save_mode=None,
            read_options={},
            feature_view_obj=mock_feature_view,
            to_df=True,
            training_dataset_version=7,
        )

        # Assert
        raw_splits = mock_fit_and_transform.call_args[0][2]
        assert raw_splits["train"] is train_split_df.cache.return_value
        assert raw_splits["test"] is test_split_df.cache.return_value
        assert mock_fit_and_transform.call_args.kwargs["training_dataset_version"] == 7
        split_frames = mock_spark_engine_write_training_dataset_splits.call_args[0][1]
        assert split_frames is transformed_splits

    def test_write_training_dataset_to_df(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        jsonq = backend_fixtures["query"]["get"]["response"]
        q = query.Query.from_response_json(jsonq)

        mock_query_read = mocker.patch("hsfs.constructor.query.Query.read")
        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "col_2": [3, 4],
            "event_time": [1, 2],
        }
        df = pd.DataFrame(data=d)
        query_df = spark_engine._spark_session.createDataFrame(df)
        mock_query_read.side_effect = [query_df]

        td = training_dataset.TrainingDataset(
            name="test",
            version=None,
            splits={},
            event_start_time=None,
            event_end_time=None,
            description="test",
            storage_connector=None,
            featurestore_id=10,
            data_format="tsv",
            location="",
            statistics_config=None,
            training_dataset_type=training_dataset.TrainingDataset.IN_MEMORY,
            extra_filter=None,
        )

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("id"), feature.Feature("tf_name")],
            id=11,
            stream=False,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg.select_all(),
            featurestore_id=99,
            transformation_functions=[],
        )

        # Act
        df_returned = spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=q,
            user_write_options={},
            save_mode=training_dataset_engine.TrainingDatasetEngine.OVERWRITE,
            read_options={},
            feature_view_obj=fv,
            to_df=True,
        )

        # Assert
        assert set(df_returned.columns) == {"col_0", "col_1", "col_2", "event_time"}
        assert df_returned.count() == 2
        assert df_returned.exceptAll(query_df).rdd.isEmpty()

    def test_write_training_dataset_split_to_df(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        jsonq = backend_fixtures["query"]["get"]["response"]
        q = query.Query.from_response_json(jsonq)

        mock_query_read = mocker.patch("hsfs.constructor.query.Query.read")
        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "col_2": [3, 4],
            "event_time": [1, 2],
        }
        df = pd.DataFrame(data=d)
        query_df = spark_engine._spark_session.createDataFrame(df)
        mock_query_read.side_effect = [query_df]

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("id"), feature.Feature("tf_name")],
            id=11,
            stream=False,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg.select_all(),
            featurestore_id=99,
            transformation_functions=[],
        )

        td = training_dataset.TrainingDataset(
            name="test",
            version=None,
            splits={},
            test_size=0.5,
            train_start=None,
            train_end=None,
            test_start=None,
            test_end=None,
            time_split_size=2,
            description="test",
            storage_connector=None,
            featurestore_id=12,
            data_format="tsv",
            location="",
            statistics_config=None,
            training_dataset_type=training_dataset.TrainingDataset.IN_MEMORY,
            extra_filter=None,
            seed=1,
        )

        # Act
        split_dfs_returned = spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=q,
            user_write_options={},
            save_mode=training_dataset_engine.TrainingDatasetEngine.OVERWRITE,
            read_options={},
            feature_view_obj=fv,
            to_df=True,
        )

        # Assert
        sum_rows = 0
        for key in split_dfs_returned:
            df_returned = split_dfs_returned[key]
            assert set(df_returned.columns) == {"col_0", "col_1", "col_2", "event_time"}
            sum_rows += df_returned.count()

        assert sum_rows == 2

    def test_write_training_dataset_query(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mock_spark_engine_convert_to_default_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._convert_to_default_dataframe"
        )
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )
        mocker.patch("hsfs.engine.spark.Engine._split_df")
        mock_spark_engine_write_training_dataset_splits = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_splits"
        )

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("id"), feature.Feature("tf_name")],
            id=11,
            stream=False,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg.select_all(),
            featurestore_id=99,
            transformation_functions=[],
        )

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
        )

        q = query.Query(left_feature_group=None, left_features=None)

        # Act
        spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=q,
            user_write_options=None,
            save_mode=None,
            read_options=None,
            feature_view_obj=fv,
            to_df=None,
        )

        # Assert
        assert (
            mock_spark_engine_convert_to_default_dataframe.return_value.coalesce.call_count
            == 0
        )
        assert mock_spark_engine_write_training_dataset_single.call_count == 1
        assert mock_spark_engine_write_training_dataset_splits.call_count == 0

    def test_write_training_dataset_query_coalesce(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mock_spark_engine_convert_to_default_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._convert_to_default_dataframe"
        )
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )
        mocker.patch("hsfs.engine.spark.Engine._split_df")
        mock_spark_engine_write_training_dataset_splits = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_splits"
        )

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("id"), feature.Feature("tf_name")],
            id=11,
            stream=False,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg.select_all(),
            featurestore_id=99,
            transformation_functions=[],
        )

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            coalesce=True,
        )

        q = query.Query(left_feature_group=None, left_features=None)

        # Act
        spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=q,
            user_write_options=None,
            save_mode=None,
            read_options=None,
            feature_view_obj=fv,
            to_df=None,
        )

        # Assert
        assert (
            mock_spark_engine_convert_to_default_dataframe.return_value.coalesce.call_count
            == 1
        )
        assert mock_spark_engine_write_training_dataset_single.call_count == 1
        assert mock_spark_engine_write_training_dataset_splits.call_count == 0

    def test_write_training_dataset_td_splits(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mock_spark_engine_convert_to_default_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._convert_to_default_dataframe"
        )
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )
        mock_spark_engine_split_df = mocker.patch("hsfs.engine.spark.Engine._split_df")
        mock_spark_engine_write_training_dataset_splits = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_splits"
        )

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("id"), feature.Feature("tf_name")],
            id=11,
            stream=False,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg.select_all(),
            featurestore_id=99,
            transformation_functions=[],
        )

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"name": "value"},
        )

        q = query.Query(left_feature_group=None, left_features=None)

        m = mocker.Mock()

        mock_spark_engine_split_df.return_value = {"temp": m}

        # Act
        spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=q,
            user_write_options=None,
            save_mode=None,
            read_options=None,
            feature_view_obj=fv,
            to_df=None,
        )

        # Assert
        assert (
            mock_spark_engine_convert_to_default_dataframe.return_value.coalesce.call_count
            == 0
        )
        assert mock_spark_engine_write_training_dataset_single.call_count == 0
        assert m.coalesce.call_count == 0
        assert mock_spark_engine_write_training_dataset_splits.call_count == 1

    def test_write_training_dataset_td_splits_coalesce(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mocker.patch("hsfs.engine.spark.Engine._write_options")
        mock_spark_engine_convert_to_default_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._convert_to_default_dataframe"
        )
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )
        mock_spark_engine_split_df = mocker.patch("hsfs.engine.spark.Engine._split_df")
        mock_spark_engine_write_training_dataset_splits = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_splits"
        )

        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("id"), feature.Feature("tf_name")],
            id=11,
            stream=False,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg.select_all(),
            featurestore_id=99,
            transformation_functions=[],
        )

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"name": "value"},
            coalesce=True,
        )

        q = query.Query(left_feature_group=None, left_features=None)

        m = mocker.Mock()

        mock_spark_engine_split_df.return_value = {"temp": m}

        # Act
        spark_engine._write_training_dataset(
            training_dataset=td,
            query_obj=q,
            user_write_options=None,
            save_mode=None,
            read_options=None,
            feature_view_obj=fv,
            to_df=None,
        )

        # Assert
        assert (
            mock_spark_engine_convert_to_default_dataframe.return_value.coalesce.call_count
            == 0
        )
        assert mock_spark_engine_write_training_dataset_single.call_count == 0
        assert m.coalesce.call_count == 1
        assert mock_spark_engine_write_training_dataset_splits.call_count == 1

    def test_split_df(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mock_spark_engine_time_series_split = mocker.patch(
            "hsfs.engine.spark.Engine._time_series_split"
        )
        mock_spark_engine_random_split = mocker.patch(
            "hsfs.engine.spark.Engine._random_split"
        )

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": 1},
        )

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            event_time="event_time",
        )

        q = query.Query(left_feature_group=fg, left_features=None)

        # Act
        spark_engine._split_df(
            query_obj=q,
            training_dataset=td,
            read_options={},
        )

        # Assert
        assert mock_spark_engine_time_series_split.call_count == 0
        assert mock_spark_engine_random_split.call_count == 1

    def test_split_df_time_split_td_features(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mock_spark_engine_time_series_split = mocker.patch(
            "hsfs.engine.spark.Engine._time_series_split"
        )
        mock_spark_engine_random_split = mocker.patch(
            "hsfs.engine.spark.Engine._random_split"
        )

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": 1},
            train_start=1000000000,
            train_end=2000000000,
            test_end=3000000000,
        )

        f = feature.Feature(name="col1", type="str")
        f1 = feature.Feature(name="col2", type="str")
        f2 = feature.Feature(name="event_time", type="str")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            event_time="event_time",
            features=[f, f1, f2],
            featurestore_name="test_fs",
        )

        q = query.Query(left_feature_group=fg, left_features=None)

        # Act
        spark_engine._split_df(
            query_obj=q,
            training_dataset=td,
            read_options={},
        )

        # Assert
        assert mock_spark_engine_time_series_split.call_count == 1
        assert mock_spark_engine_random_split.call_count == 0

    def test_split_df_time_split_query_features(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mock_spark_engine_time_series_split = mocker.patch(
            "hsfs.engine.spark.Engine._time_series_split"
        )
        mock_spark_engine_random_split = mocker.patch(
            "hsfs.engine.spark.Engine._random_split"
        )

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": 1},
            train_start=1000000000,
            train_end=2000000000,
            test_end=3000000000,
        )

        f = feature.Feature(name="col1", type="str")
        f1 = feature.Feature(name="col2", type="str")
        f2 = feature.Feature(name="event_time", type="str")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[f, f1, f2],
            id=10,
            event_time="event_time",
            featurestore_name="test_fs",
        )

        q = query.Query(left_feature_group=fg, left_features=[f, f1, f2])

        # Act
        spark_engine._split_df(
            query_obj=q,
            training_dataset=td,
            read_options={},
        )

        # Assert
        assert mock_spark_engine_time_series_split.call_count == 1
        assert mock_spark_engine_random_split.call_count == 0

    def test_split_df_time_split_query_features_fully_qualified_name(self, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.constructor.query.Query.read")
        mock_spark_engine_time_series_split = mocker.patch(
            "hsfs.engine.spark.Engine._time_series_split"
        )
        mock_spark_engine_random_split = mocker.patch(
            "hsfs.engine.spark.Engine._random_split"
        )

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": 1},
            train_start=1000000000,
            train_end=2000000000,
            test_end=3000000000,
        )

        f = feature.Feature(name="col1", type="str")
        f1 = feature.Feature(name="col2", type="str")
        f2 = feature.Feature(
            name="event_time", type="str", use_fully_qualified_name=True
        )

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[f, f1, f2],
            id=10,
            event_time="event_time",
            featurestore_name="test_fs",
        )

        q = query.Query(left_feature_group=fg, left_features=[f, f1, f2])

        # Act
        spark_engine._split_df(
            query_obj=q,
            training_dataset=td,
            read_options={},
        )

        # Assert
        assert mock_spark_engine_time_series_split.call_count == 1
        assert mock_spark_engine_random_split.call_count == 0

    def test_random_split(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"test_split1": 0.5, "test_split2": 0.5},
            seed=1,
        )

        d = {
            "col_0": [1, 2, 3, 4, 5, 6],
            "col_1": ["test_1", "test_2", "test_3", "test_4", "test_5", "test_6"],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        result = spark_engine._random_split(
            dataset=spark_df,
            training_dataset=td,
        )

        # Assert
        assert list(result) == ["test_split1", "test_split2"]
        sum_rows = 0
        for column in list(result):
            assert result[column].schema == spark_df.schema
            sum_rows += result[column].count()
        assert sum_rows == 6

    def test_random_split_is_the_same_whatever_the_partitioning_and_extra_columns(
        self, mocker
    ):
        # A re-read comes back in another order and partitioning, and may carry columns
        # the first read did not ask for; neither may move a row to another split.
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()
        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"train": 0.8, "test": 0.2},
            seed=1,
        )
        df = pd.DataFrame(
            {"col_0": list(range(1000)), "label": [i % 2 for i in range(1000)]}
        )
        first_read = spark_engine._spark_session.createDataFrame(df)
        reread = (
            spark_engine._spark_session.createDataFrame(
                df.sample(frac=1, random_state=4)
            )
            .repartition(7)
            .withColumn("pk", F.col("col_0") * 10)
        )

        identity = [("col_0", "bigint"), ("label", "bigint")]
        first = spark_engine._random_split(first_read, td, identity)
        # the backend lists splits in no fixed order
        td._splits = list(reversed(td.splits))
        second = spark_engine._random_split(reread, td, identity)

        for name in ("train", "test"):
            assert sorted(r["col_0"] for r in first[name].collect()) == sorted(
                r["col_0"] for r in second[name].collect()
            )
        assert 700 < first["train"].count() < 900

    def test_random_split_is_reproducible_with_seed(self, mocker):
        # A user-provided seed must make the random split reproducible across
        # runs; the Spark engine forwards it to DataFrame.randomSplit.
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"test_split1": 0.5, "test_split2": 0.5},
            seed=1,
        )

        df = pd.DataFrame({"col_0": list(range(100))})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        first = spark_engine._random_split(dataset=spark_df, training_dataset=td)
        second = spark_engine._random_split(dataset=spark_df, training_dataset=td)

        # Assert
        for name in ("test_split1", "test_split2"):
            first_rows = sorted(r["col_0"] for r in first[name].collect())
            second_rows = sorted(r["col_0"] for r in second[name].collect())
            assert first_rows == second_rows

    def test_random_split_depends_on_seed(self, mocker):
        # Different seeds must yield different splits, proving the seed is
        # actually forwarded rather than ignored or hard-coded.
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        df = pd.DataFrame({"col_0": list(range(100))})
        spark_df = spark_engine._spark_session.createDataFrame(df)

        def train_rows(seed):
            td = training_dataset.TrainingDataset(
                name="test",
                version=1,
                data_format="CSV",
                featurestore_id=99,
                splits={"test_split1": 0.5, "test_split2": 0.5},
                seed=seed,
            )
            result = spark_engine._random_split(dataset=spark_df, training_dataset=td)
            return sorted(r["col_0"] for r in result["test_split1"].collect())

        # Act / Assert
        assert train_rows(1) != train_rows(2)

    def test_time_series_split(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": None, "col2": None},
            id=10,
            train_start=1000000000,
            train_end=2000000000,
            test_end=3000000000,
        )

        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "event_time": [1000000000, 2000000000],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        train_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 1]
        )

        test_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 2]
        )

        expected = {"train": train_spark_df, "test": test_spark_df}

        # Act
        result = spark_engine._time_series_split(
            training_dataset=td,
            dataset=spark_df,
            event_time="event_time",
            drop_event_time=False,
        )

        # Assert
        assert list(result) == list(expected)
        for column in list(result):
            assert result[column].schema == expected[column].schema
            assert result[column].collect() == expected[column].collect()

    def test_time_series_split_date(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": None, "col2": None},
            id=10,
            train_start=1000000000,
            train_end=1488600000,
            test_end=1488718800,
        )

        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "event_time": ["2017-03-04", "2017-03-05"],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        spark_df = spark_df.withColumn(
            "event_time", spark_df["event_time"].cast(DateType())
        )

        train_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 1]
        )
        train_spark_df = train_spark_df.withColumn(
            "event_time", train_spark_df["event_time"].cast(DateType())
        )

        test_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 2]
        )
        test_spark_df = test_spark_df.withColumn(
            "event_time", test_spark_df["event_time"].cast(DateType())
        )

        expected = {"train": train_spark_df, "test": test_spark_df}

        # Act
        result = spark_engine._time_series_split(
            training_dataset=td,
            dataset=spark_df,
            event_time="event_time",
            drop_event_time=False,
        )

        # Assert
        assert list(result) == list(expected)
        for column in list(result):
            assert result[column].schema == expected[column].schema
            assert result[column].collect() == expected[column].collect()

    def test_time_series_split_timestamp(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": None, "col2": None},
            id=10,
            train_start=1000000000,
            train_end=1488600000,
            test_end=1488718800,
        )

        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "event_time": ["2017-03-04", "2017-03-05"],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        spark_df = spark_df.withColumn(
            "event_time", spark_df["event_time"].cast(TimestampType())
        )

        train_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 1]
        )
        train_spark_df = train_spark_df.withColumn(
            "event_time", train_spark_df["event_time"].cast(TimestampType())
        )

        test_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 2]
        )
        test_spark_df = test_spark_df.withColumn(
            "event_time", test_spark_df["event_time"].cast(TimestampType())
        )

        expected = {"train": train_spark_df, "test": test_spark_df}

        # Act
        result = spark_engine._time_series_split(
            training_dataset=td,
            dataset=spark_df,
            event_time="event_time",
            drop_event_time=False,
        )

        # Assert
        assert list(result) == list(expected)
        for column in list(result):
            assert result[column].schema == expected[column].schema
            assert result[column].collect() == expected[column].collect()

    def test_time_series_split_timestamp_ntz(self, mocker):
        # TimestampNTZType is not a TimestampType; only the plan shows a
        # fall-through to the UDF, the rows come out right either way.
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": None, "col2": None},
            id=10,
            train_start=1000000000,
            train_end=1488600000,
            test_end=1488718800,
        )

        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "event_time": ["2017-03-04", "2017-03-05"],
        }
        df = pd.DataFrame(data=d)
        spark_df = spark_engine._spark_session.createDataFrame(df)
        spark_df = spark_df.withColumn(
            "event_time", spark_df["event_time"].cast(TimestampNTZType())
        )
        assert isinstance(spark_df.schema["event_time"].dataType, TimestampNTZType)

        # Act
        result = spark_engine._time_series_split(
            training_dataset=td,
            dataset=spark_df,
            event_time="event_time",
            drop_event_time=False,
        )

        # Assert
        for split in result:
            plan = result[split]._jdf.queryExecution().executedPlan().toString()
            assert "BatchEvalPython" not in plan, plan
            assert "ArrowEvalPython" not in plan, plan
        assert [r["col_0"] for r in result["train"].collect()] == [1]
        assert [r["col_0"] for r in result["test"].collect()] == [2]

    def test_time_series_split_event_time_case_mismatch(self, mocker):
        # must reach the UDF fallback, not raise KEY_NOT_EXISTS
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": None, "col2": None},
            id=10,
            train_start=1000000000,
            train_end=1488600000,
            test_end=1488718800,
        )

        df = pd.DataFrame({"col_0": [1, 2], "event_time": ["2017-03-04", "2017-03-05"]})
        spark_df = spark_engine._spark_session.createDataFrame(df)
        spark_df = spark_df.withColumn(
            "event_time", spark_df["event_time"].cast(TimestampType())
        )

        # Act
        result = spark_engine._time_series_split(
            training_dataset=td,
            dataset=spark_df,
            event_time="EVENT_TIME",
            drop_event_time=False,
        )

        # Assert
        assert [r["col_0"] for r in result["train"].collect()] == [1]
        assert [r["col_0"] for r in result["test"].collect()] == [2]

    def test_time_series_split_epoch_sec(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": None, "col2": None},
            id=10,
            train_start=1000000000,
            train_end=1488600001,
            test_end=1488718801,
        )

        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "event_time": [1488600000, 1488718800],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        train_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 1]
        )

        test_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 2]
        )

        expected = {"train": train_spark_df, "test": test_spark_df}

        # Act
        result = spark_engine._time_series_split(
            training_dataset=td,
            dataset=spark_df,
            event_time="event_time",
            drop_event_time=False,
        )

        # Assert
        assert list(result) == list(expected)
        for column in list(result):
            assert result[column].schema == expected[column].schema
            assert result[column].collect() == expected[column].collect()

    def test_time_series_split_drop_event_time(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"col1": None, "col2": None},
            id=10,
            train_start=1000000000,
            train_end=2000000000,
            test_end=3000000000,
        )

        d = {
            "col_0": [1, 2],
            "col_1": ["test_1", "test_2"],
            "event_time": [1000000000, 2000000000],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        train_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 1]
        )

        test_spark_df = spark_engine._spark_session.createDataFrame(
            df.loc[df["col_0"] == 2]
        )

        expected = {"train": train_spark_df, "test": test_spark_df}
        expected["train"] = expected["train"].drop("event_time")
        expected["test"] = expected["test"].drop("event_time")

        # Act
        result = spark_engine._time_series_split(
            training_dataset=td,
            dataset=spark_df,
            event_time="event_time",
            drop_event_time=True,
        )

        # Assert
        assert list(result) == list(expected)
        for column in list(result):
            assert result[column].schema == expected[column].schema
            assert result[column].collect() == expected[column].collect()

    def test_write_training_dataset_splits(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
        )

        # Act
        result = spark_engine._write_training_dataset_splits(
            training_dataset=td,
            feature_dataframes={"col_0": None, "col_1": None},
            write_options=None,
            save_mode=None,
            to_df=False,
        )

        # Assert
        assert result is None
        assert mock_spark_engine_write_training_dataset_single.call_count == 2

    def test_write_training_dataset_splits_to_df(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_spark_engine_write_training_dataset_single = mocker.patch(
            "hsfs.engine.spark.Engine._write_training_dataset_single"
        )

        spark_engine = spark.Engine()

        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
        )

        # Act
        result = spark_engine._write_training_dataset_splits(
            training_dataset=td,
            feature_dataframes={"col_0": None, "col_1": None},
            write_options=None,
            save_mode=None,
            to_df=True,
        )

        # Assert
        assert result is not None
        assert mock_spark_engine_write_training_dataset_single.call_count == 2

    def test_write_training_dataset_single(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()
        feature_dataframe = mocker.Mock()

        # Act
        spark_engine._write_training_dataset_single(
            feature_dataframe=feature_dataframe,
            storage_connector=None,
            data_format="csv",
            write_options={},
            save_mode=None,
            path=None,
            to_df=False,
        )

        # Assert
        assert mock_spark_engine_setup_storage_connector.call_count == 1
        assert feature_dataframe.write.format.call_args[0][0] == "csv"
        assert feature_dataframe.unpersist.call_count == 1

    def test_write_training_dataset_single_tsv(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()
        feature_dataframe = mocker.Mock()

        # Act
        spark_engine._write_training_dataset_single(
            feature_dataframe=feature_dataframe,
            storage_connector=None,
            data_format="tsv",
            write_options={},
            save_mode=None,
            path=None,
            to_df=False,
        )

        # Assert
        assert mock_spark_engine_setup_storage_connector.call_count == 1
        assert feature_dataframe.write.format.call_args[0][0] == "csv"

    def test_write_training_dataset_single_to_df(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()
        feature_dataframe = mocker.Mock()

        # Act
        result = spark_engine._write_training_dataset_single(
            feature_dataframe=feature_dataframe,
            storage_connector=None,
            data_format=None,
            write_options={},
            save_mode=None,
            path=None,
            to_df=True,
        )

        # Assert
        assert result is feature_dataframe
        assert mock_spark_engine_setup_storage_connector.call_count == 0

    def test_read_none_data_format(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        with pytest.raises(exceptions.FeatureStoreException) as e_info:
            spark_engine._read(
                storage_connector=None,
                data_format=None,
                read_options=None,
                location=None,
                dataframe_type="default",
            )

        # Assert
        assert str(e_info.value) == "data_format is not specified"

    def test_read_empty_data_format(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        with pytest.raises(exceptions.FeatureStoreException) as e_info:
            spark_engine._read(
                storage_connector=None,
                data_format="",
                read_options=None,
                location=None,
                dataframe_type="default",
            )

        # Assert
        assert str(e_info.value) == "data_format is not specified"

    def test_read_read_options(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="csv",
            read_options={"name": "value"},
            location=None,
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("csv")
        mock_read.format.return_value.options.assert_called_once_with(
            delimiter=",", header="true", inferSchema="true", name="value"
        )
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(None, None)

    def test_read_location_format_delta(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="delta",
            read_options={"header": "true"},
            location="test_location",
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("delta")
        mock_read.format.return_value.options.assert_called_once_with(header="true")
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(
            None, "test_location"
        )

    def test_read_location_format_parquet(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="parquet",
            read_options={"header": "true"},
            location="test_location",
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("parquet")
        mock_read.format.return_value.options.assert_called_once_with(header="true")
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(
            None, "test_location"
        )

    def test_read_location_format_hudi(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="hudi",
            read_options={"header": "true"},
            location="test_location",
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("hudi")
        mock_read.format.return_value.options.assert_called_once_with(header="true")
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(
            None, "test_location"
        )

    def test_read_location_format_orc(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="orc",
            read_options={"header": "true"},
            location="test_location",
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("orc")
        mock_read.format.return_value.options.assert_called_once_with(header="true")
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(
            None, "test_location"
        )

    def test_read_location_format_bigquery(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="bigquery",
            read_options={"header": "true"},
            location="test_location",
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("bigquery")
        mock_read.format.return_value.options.assert_called_once_with(header="true")
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(
            None, "test_location"
        )

    def test_read_location_format_csv(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="csv",
            read_options={"header": "true"},
            location="test_location",
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("csv")
        mock_read.format.return_value.options.assert_called_once_with(
            delimiter=",", header="true", inferSchema="true"
        )
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(
            None, "test_location/**"
        )

    def test_read_location_format_tsv(self, mocker):
        # Arrange
        mock_df = MagicMock(name="DataFrame")

        mock_read = MagicMock()
        mock_read.format.return_value.options.return_value.load.return_value = mock_df
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "read",
            new_callable=PropertyMock,
            return_value=mock_read,
        )

        # Patch Engine.setup_storage_connector as before
        mock_spark_engine_setup_storage_connector = mocker.patch(
            "hsfs.engine.spark.Engine._setup_storage_connector"
        )

        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read(
            storage_connector=None,
            data_format="csv",
            read_options={"header": "true"},
            location="test_location",
            dataframe_type="default",
        )

        # Assert
        assert result == mock_df
        mock_read.format.assert_called_once_with("csv")
        mock_read.format.return_value.options.assert_called_once_with(
            delimiter=",", header="true", inferSchema="true"
        )
        mock_read.format.return_value.options.return_value.load.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once()
        mock_spark_engine_setup_storage_connector.assert_called_once_with(
            None, "test_location/**"
        )

    def test_read_stream(self, mocker):
        # Arrange
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mocker.patch("hopsworks_common.client._get_instance")
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"

        mock_read_stream = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "readStream",
            new_callable=PropertyMock,
            return_value=mock_read_stream,
        )

        mock_spark_engine_read_stream_kafka = mocker.patch(
            "hsfs.engine.spark.Engine._read_stream_kafka"
        )

        spark_engine = spark.Engine()

        kafka_connector = storage_connector.KafkaConnector(
            id=1,
            name="test_connector",
            featurestore_id=99,
        )

        # Act
        result = spark_engine._read_stream(
            storage_connector=kafka_connector,
            message_format=None,
            schema=None,
            options={},
            include_metadata=None,
        )

        # Assert
        assert result is not None
        mock_spark_engine_read_stream_kafka.assert_called_once()
        mock_read_stream.format.assert_called_once_with("kafka")
        mock_read_stream.format.return_value.options.assert_called_once()

    def test_read_stream_kafka(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_stream = mocker.Mock()

        d = {
            "key": [1, 2],
            "topic": ["test_topic", "test_topic"],
            "partition": ["test_partition", "test_partition"],
            "offset": ["test_offset", "test_offset"],
            "timestamp": ["test_timestamp", "test_timestamp"],
            "timestampType": ["test_timestampType", "test_timestampType"],
            "value": ['{"name": "value1"}', '{"name": "value2"}'],
            "x": [True, False],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        mock_stream.load.return_value = spark_df

        expected_spark_df = spark_df.select("key", "value")

        # Act
        result = spark_engine._read_stream_kafka(
            stream=mock_stream,
            message_format=None,
            schema=None,
            include_metadata=None,
        )

        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_read_stream_kafka_include_metadata(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_stream = mocker.Mock()

        d = {
            "key": [1, 2],
            "topic": ["test_topic", "test_topic"],
            "partition": ["test_partition", "test_partition"],
            "offset": ["test_offset", "test_offset"],
            "timestamp": ["test_timestamp", "test_timestamp"],
            "timestampType": ["test_timestampType", "test_timestampType"],
            "value": ['{"name": "value1"}', '{"name": "value2"}'],
            "x": [True, False],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        mock_stream.load.return_value = spark_df

        expected_spark_df = spark_df

        # Act
        result = spark_engine._read_stream_kafka(
            stream=mock_stream,
            message_format=None,
            schema=None,
            include_metadata=True,
        )

        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_read_stream_kafka_message_format_json(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_stream = mocker.Mock()

        d = {
            "key": [1, 2],
            "topic": ["test_topic", "test_topic"],
            "partition": ["test_partition", "test_partition"],
            "offset": ["test_offset", "test_offset"],
            "timestamp": ["test_timestamp", "test_timestamp"],
            "timestampType": ["test_timestampType", "test_timestampType"],
            "value": ['{"name": "value1"}', '{"name": "value2"}'],
            "x": [True, False],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        mock_stream.load.return_value = spark_df

        expected_df = pd.DataFrame(data={"name": ["value1", "value2"]})

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._read_stream_kafka(
            stream=mock_stream,
            message_format="json",
            schema=StructType([StructField("name", StringType())]),
            include_metadata=None,
        )

        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_read_stream_kafka_message_format_json_include_metadata(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_stream = mocker.Mock()
        d = {
            "key": [1, 2],
            "topic": ["test_topic", "test_topic"],
            "partition": ["test_partition", "test_partition"],
            "offset": ["test_offset", "test_offset"],
            "timestamp": ["test_timestamp", "test_timestamp"],
            "timestampType": ["test_timestampType", "test_timestampType"],
            "value": ['{"name": "value1"}', '{"name": "value2"}'],
            "x": [True, False],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        mock_stream.load.return_value = spark_df

        expected_df = pd.DataFrame(
            data={
                "key": [1, 2],
                "topic": ["test_topic", "test_topic"],
                "partition": ["test_partition", "test_partition"],
                "offset": ["test_offset", "test_offset"],
                "timestamp": ["test_timestamp", "test_timestamp"],
                "timestampType": ["test_timestampType", "test_timestampType"],
                "name": ["value1", "value2"],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._read_stream_kafka(
            stream=mock_stream,
            message_format="json",
            schema=StructType([StructField("name", StringType())]),
            include_metadata=True,
        )

        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_read_stream_kafka_message_format_avro(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_stream = mocker.Mock()

        d = {
            "key": [1, 2],
            "topic": ["test_topic", "test_topic"],
            "partition": ["test_partition", "test_partition"],
            "offset": ["test_offset", "test_offset"],
            "timestamp": ["test_timestamp", "test_timestamp"],
            "timestampType": ["test_timestampType", "test_timestampType"],
            "value": [b"21212121", b"12121212"],
            "x": [True, False],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        mock_stream.load.return_value = spark_df

        schema_string = """{
                                "namespace": "example.avro",
                                "type": "record",
                                "name": "KeyValue",
                                "fields": [
                                    {"name": "name", "type": "string"}
                                ]
                            }"""

        # Act
        result = spark_engine._read_stream_kafka(
            stream=mock_stream,
            message_format="avro",
            schema=schema_string,
            include_metadata=False,
        )

        # Assert
        assert len(result.columns) == 1
        assert "name" in result.columns
        assert result.schema["name"].dataType == StringType()

    def test_read_stream_kafka_message_format_avro_include_metadata(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        mock_stream = mocker.Mock()
        d = {
            "key": [1, 2],
            "topic": ["test_topic", "test_topic"],
            "partition": ["test_partition", "test_partition"],
            "offset": ["test_offset", "test_offset"],
            "timestamp": ["test_timestamp", "test_timestamp"],
            "timestampType": ["test_timestampType", "test_timestampType"],
            "value": [b"21212121", b"12121212"],
            "x": [True, False],
        }
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)
        mock_stream.load.return_value = spark_df

        schema_string = """{
                                "namespace": "example.avro",
                                "type": "record",
                                "name": "KeyValue",
                                "fields": [
                                    {"name": "name", "type": "string"}
                                ]
                            }"""

        # Act
        result = spark_engine._read_stream_kafka(
            stream=mock_stream,
            message_format="avro",
            schema=schema_string,
            include_metadata=True,
        )

        # Assert
        assert len(result.columns) == 7
        assert "name" in result.columns
        assert result.schema["name"].dataType == StringType()

    @pytest.mark.parametrize(
        "distribute_arg",
        [
            None,  # Test without providing distribute argument (uses default)
            True,  # Test with distribute=True
            False,  # Test with distribute=False
        ],
    )
    def test_add_file(self, mocker, distribute_arg):
        # Arrange
        mock_dataset_api = mocker.patch("hsfs.core.dataset_api.DatasetApi")
        mock_pyspark_files_get = mocker.patch("pyspark.files.SparkFiles.get")
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mocker.patch("shutil.copy")

        mock_add_file = mocker.patch("pyspark.SparkContext.addFile")

        spark_engine = spark.Engine()

        # Mock dataset API and file I/O for distribute=False case
        if distribute_arg is False:
            mock_dataset_api.return_value.read_content.return_value.content = b""
            mocker.patch("builtins.open", mocker.mock_open())

        # Act
        if distribute_arg is None:
            # Call without distribute argument
            spark_engine._add_file(file="test_file")
        else:
            # Call with distribute argument
            spark_engine._add_file(file="test_file", distribute=distribute_arg)

        # Assert
        if distribute_arg is False:
            # When distribute=False, read_content should be called once
            mock_dataset_api.return_value.read_content.assert_called_once()
            # addFile and SparkFiles.get should NOT be called
            mock_add_file.assert_not_called()
            mock_pyspark_files_get.assert_not_called()
        else:
            # When distribute is True or None (default), addFile should be called
            mock_dataset_api.return_value.read_content.assert_not_called()
            mock_add_file.assert_called_once_with("hdfs://test_file")
            mock_pyspark_files_get.assert_called_once_with("test_file")

    def test_add_file_external_downloads_to_temp_dir(self, mocker):
        # Arrange
        mock_dataset_api = mocker.patch("hsfs.core.dataset_api.DatasetApi")
        mock_dataset_api.return_value.read_content.return_value.content = b""
        mocker.patch("hopsworks_common.client._is_external", return_value=True)

        spark_engine = spark.Engine()
        mock_open_file = mocker.patch("builtins.open", mocker.mock_open())

        # Act
        path = spark_engine._add_file(file="test_file", distribute=False)

        # Assert
        expected = os.path.join(constants._temp_dir(), "test_file")
        assert path == expected
        mock_open_file.assert_called_once_with(expected, "wb")

    def test_add_file_if_present_in_job_configuration(self, mocker):
        # Arrange
        mocker.patch(
            "os.environ",
            {
                "APP_FILES": "/Projects/test_file",
                "MATERIALISATION_DIR": "/tmp/materialisation_dir",
            },
        )

        mock_add_file = mocker.patch("pyspark.SparkContext.addFile")

        spark_engine = spark.Engine()

        # Act
        path = spark_engine._add_file(
            file="/Projects/test_file",
        )

        # Assert
        assert path == "/tmp/materialisation_dir/test_file"
        mock_add_file.assert_not_called()

    def test_add_file_as_url_is_relative_to_the_driver_jvm(self, mocker, tmp_path):
        downloaded = tmp_path / "ts.jks"
        downloaded.write_bytes(b"truststore")
        jvm_cwd = tmp_path / "work-dir"
        jvm_cwd.mkdir()
        spark_engine = spark.Engine()
        mocker.patch.object(spark_engine, "_add_file", return_value=str(downloaded))
        spark_engine._spark_context = MagicMock()
        spark_engine._spark_context._jvm.java.lang.System.getProperty.return_value = (
            str(jvm_cwd)
        )

        url = spark_engine._add_file_as_url("/Projects/p/Resources/ts.jks")
        again = spark_engine._add_file_as_url("/Projects/p/Resources/ts.jks")

        spark_engine._add_file.assert_called_with(
            "/Projects/p/Resources/ts.jks", distribute=False
        )
        name = url[len("file:") :]
        assert url == again
        assert name.startswith(".hopsworks-") and name.endswith("-ts.jks")
        assert (jvm_cwd / name).read_bytes() == b"truststore"
        spark_engine._spark_context.addFile.assert_called_with(str(jvm_cwd / name))

    def test_add_file_as_url_keeps_a_job_attached_file_in_place(self, mocker):
        mocker.patch(
            "os.environ",
            {
                "APP_FILES": "/Projects/test_file",
                "MATERIALISATION_DIR": "/tmp/materialisation_dir",
            },
        )
        mock_add_file = mocker.patch("pyspark.SparkContext.addFile")

        url = spark.Engine()._add_file_as_url("/Projects/test_file")

        assert url == "file:///tmp/materialisation_dir/test_file"
        mock_add_file.assert_not_called()

    def test_add_file_as_url_refuses_spark_connect(self, mocker):
        spark_engine = spark.Engine()
        spark_engine._is_connect = True
        mock_add_file = mocker.patch.object(spark_engine, "_add_file")

        with pytest.raises(exceptions.FeatureStoreException, match="Spark Connect"):
            spark_engine._add_file_as_url("/Projects/p/Resources/ts.jks")

        mock_add_file.assert_not_called()

    def test_run_where_spark_runs_calls_in_process_without_spark_connect(self):
        spark_engine = spark.Engine()
        spark_engine._is_connect = False

        assert spark_engine._run_where_spark_runs(lambda: (200, "{}"), "unused") == (
            200,
            "{}",
        )

    def test_run_where_spark_runs_uses_a_spark_task_under_spark_connect(self):
        spark_engine = spark.Engine()
        spark_engine._is_connect = True
        spark_engine._spark_session = pyspark.sql.SparkSession.builder.getOrCreate()

        status, text = spark_engine._run_where_spark_runs(
            lambda: (200, "{}"), "struct<status:int,text:string>"
        )

        assert (status, text) == (200, "{}")

    def test_profile(self, mocker):
        # Arrange
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        # Act
        spark_engine._profile(
            dataframe=mocker.Mock(),
            relevant_columns=None,
            correlations=None,
            histograms=None,
            exact_uniqueness=True,
        )

        # Assert
        assert (
            mock_spark_context._jvm.com.logicalclocks.hsfs.spark.engine.SparkEngine.getInstance.return_value.profile.call_count
            == 1
        )

    @pytest.mark.skipif(
        HAS_GREAT_EXPECTATIONS is False or GE_MAJOR != 0,
        reason="GE 0.x-only Spark validate path: BaseDataContext + RuntimeBatchRequest were removed in GE 1.x.",
    )
    def test_validate_with_great_expectations(self, mocker):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "event_time": [1, 2]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        es = expectation_suite.ExpectationSuite(
            expectation_suite_name="es_name", expectations=None, meta={}
        )

        # Act
        result = spark_engine._validate_with_great_expectations(
            dataframe=spark_df,
            expectation_suite=es.to_ge_type(),
            ge_validate_kwargs={"run_name": "test_run_id"},
        )

        # Assert
        assert result.to_json_dict() == {
            "evaluation_parameters": {},
            "meta": {
                "active_batch_definition": {
                    "batch_identifiers": {"batch_id": "default_identifier"},
                    "data_asset_name": "<YOUR_MEANGINGFUL_NAME>",
                    "data_connector_name": "default_runtime_data_connector_name",
                    "datasource_name": "my_spark_dataframe",
                },
                "batch_markers": {"ge_load_time": mocker.ANY},
                "batch_spec": {
                    "batch_data": "SparkDataFrame",
                    "data_asset_name": "<YOUR_MEANGINGFUL_NAME>",
                },
                "checkpoint_name": None,
                "expectation_suite_name": "es_name",
                "great_expectations_version": "0.18.12",
                "run_id": {"run_name": "test_run_id", "run_time": mocker.ANY},
                "validation_time": mocker.ANY,
            },
            "results": [],
            "statistics": {
                "evaluated_expectations": 0,
                "success_percent": None,
                "successful_expectations": 0,
                "unsuccessful_expectations": 0,
            },
            "success": True,
        }

    @pytest.mark.skipif(
        HAS_GREAT_EXPECTATIONS is False or GE_MAJOR != 1,
        reason="GE 1.x-only Spark validate path: uses gx.get_context + add_spark.",
    )
    def test_validate_with_great_expectations_v1(self):
        import great_expectations
        from great_expectations.expectations.expectation_configuration import (
            ExpectationConfiguration,
        )

        # Arrange: a Spark DataFrame with one all-non-null column.
        spark_engine = spark.Engine()
        df = pd.DataFrame(
            {"col_0": [1, 2, 3], "col_1": ["a", "b", "c"], "event_time": [1, 2, 3]}
        )
        spark_df = spark_engine._spark_session.createDataFrame(df)
        ge_suite = great_expectations.core.ExpectationSuite(
            name="es_name",
            expectations=[
                ExpectationConfiguration(
                    type="expect_column_values_to_not_be_null",
                    kwargs={"column": "col_0"},
                    meta={},
                ),
            ],
        )

        # Act
        result = spark_engine._validate_with_great_expectations(
            dataframe=spark_df,
            expectation_suite=ge_suite,
            ge_validate_kwargs={},
        )

        # Assert: 1.x ESVR shape differs structurally from 0.x (no run_id /
        # batch_markers / active_batch_definition); pin only the stable fields
        # that the SDK and the wire format rely on.
        assert isinstance(
            result, great_expectations.core.ExpectationSuiteValidationResult
        )
        assert result.success is True
        assert len(result.results) == 1
        assert result.results[0].success is True
        # The result is what gets converted to a Hopsworks ValidationReport
        # downstream; its expectation_config carries the legacy-shape type field
        # by way of _normalize_expectation_config_to_legacy_shape applied at the
        # ValidationReport.results setter (validation_report.py).
        assert (
            result.results[0].expectation_config.to_json_dict()["type"]
            == "expect_column_values_to_not_be_null"
        )

    def test_write_options(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._write_options(
            data_format="",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"test_key": "test_value"}

    def test_write_options_tfrecords(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._write_options(
            data_format="tfrecords",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"recordType": "Example", "test_key": "test_value"}

    def test_write_options_tfrecord(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._write_options(
            data_format="tfrecord",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"recordType": "Example", "test_key": "test_value"}

    def test_write_options_csv(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._write_options(
            data_format="csv",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"delimiter": ",", "header": "true", "test_key": "test_value"}

    def test_write_options_tsv(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._write_options(
            data_format="tsv",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"delimiter": "\t", "header": "true", "test_key": "test_value"}

    def test_read_options(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read_options(
            data_format="",
            provided_options=None,
        )

        # Assert
        assert result == {}

    def test_read_options_provided_options(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read_options(
            data_format="",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"test_key": "test_value"}

    def test_read_options_provided_options_tfrecords(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read_options(
            data_format="tfrecords",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"recordType": "Example", "test_key": "test_value"}

    def test_read_options_provided_options_tfrecord(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read_options(
            data_format="tfrecord",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {"recordType": "Example", "test_key": "test_value"}

    def test_read_options_provided_options_csv(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read_options(
            data_format="csv",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {
            "delimiter": ",",
            "header": "true",
            "inferSchema": "true",
            "test_key": "test_value",
        }

    def test_read_options_provided_options_tsv(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._read_options(
            data_format="tsv",
            provided_options={"test_key": "test_value"},
        )

        # Assert
        assert result == {
            "delimiter": "\t",
            "header": "true",
            "inferSchema": "true",
            "test_key": "test_value",
        }

    def test_parse_schema_feature_group(self, mocker):
        # Arrange
        mock_spark_engine_convert_spark_type = mocker.patch(
            "hsfs.engine.spark.Engine._convert_spark_type_to_offline_type"
        )

        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        result = spark_engine._parse_schema_feature_group(
            dataframe=spark_df,
            time_travel_format=None,
        )

        # Assert
        assert result[0].name == "col_0"
        assert result[1].name == "col_1"
        assert mock_spark_engine_convert_spark_type.call_count == 2
        assert mock_spark_engine_convert_spark_type.call_args[0][1] is False

    def test_parse_schema_feature_group_hudi(self, mocker):
        # Arrange
        mock_spark_engine_convert_spark_type = mocker.patch(
            "hsfs.engine.spark.Engine._convert_spark_type_to_offline_type"
        )

        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        result = spark_engine._parse_schema_feature_group(
            dataframe=spark_df,
            time_travel_format="HUDI",
        )

        # Assert
        assert result[0].name == "col_0"
        assert result[1].name == "col_1"
        assert mock_spark_engine_convert_spark_type.call_count == 2
        assert mock_spark_engine_convert_spark_type.call_args[0][1] is True

    def test_parse_schema_feature_group_value_error(self, mocker):
        # Arrange
        mock_spark_engine_convert_spark_type = mocker.patch(
            "hsfs.engine.spark.Engine._convert_spark_type_to_offline_type"
        )

        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        mock_spark_engine_convert_spark_type.side_effect = ValueError(
            "test error response"
        )

        # Act
        with pytest.raises(exceptions.FeatureStoreException) as e_info:
            spark_engine._parse_schema_feature_group(
                dataframe=spark_df,
                time_travel_format=None,
            )

        # Assert
        assert str(e_info.value) == "Feature 'col_0': test error response"

    def test_parse_schema_training_dataset(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        result = spark_engine._parse_schema_training_dataset(
            dataframe=spark_df,
        )

        # Assert
        assert result[0].name == "col_0"
        assert result[1].name == "col_1"

    def test_convert_spark_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=IntegerType(),
            using_hudi=False,
        )

        # Assert
        assert result == "int"

    def test_cast_columns(self):
        class LabelIndex:
            def __init__(self, label, index):
                self.label = label
                self.index = index

        spark_engine = spark.Engine()
        d = {
            "string": ["s"],
            "bigint": ["1"],
            "int": ["1"],
            "smallint": ["1"],
            "tinyint": ["1"],
            "float": ["1"],
            "double": ["1"],
            "timestamp": [1641340800000],
            "boolean": ["False"],
            "date": ["2022-01-27"],
            "binary": ["1"],
            "array<string>": [["123"]],
            "struc": [LabelIndex("0", "1")],
            "decimal": ["1.1"],
        }
        df = pd.DataFrame(data=d)
        spark_df = spark_engine._spark_session.createDataFrame(df)
        schema = [
            TrainingDatasetFeature("string", type="string"),
            TrainingDatasetFeature("bigint", type="bigint"),
            TrainingDatasetFeature("int", type="int"),
            TrainingDatasetFeature("smallint", type="smallint"),
            TrainingDatasetFeature("tinyint", type="tinyint"),
            TrainingDatasetFeature("float", type="float"),
            TrainingDatasetFeature("double", type="double"),
            TrainingDatasetFeature("timestamp", type="timestamp"),
            TrainingDatasetFeature("boolean", type="boolean"),
            TrainingDatasetFeature("date", type="date"),
            TrainingDatasetFeature("binary", type="binary"),
            TrainingDatasetFeature("array<string>", type="array<string>"),
            TrainingDatasetFeature("struc", type="struct<label:string,index:int>"),
            TrainingDatasetFeature("decimal", type="decimal"),
        ]
        cast_df = spark_engine._cast_columns(spark_df, schema)
        expected = {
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
            "array<string>": ArrayType(StringType()),
            "struc": StructType(
                [
                    StructField("label", StringType(), True),
                    StructField("index", IntegerType(), True),
                ]
            ),
            "decimal": DecimalType(),
        }
        for col in cast_df.dtypes:
            assert col[1] == expected[col[0]].simpleString()

    def test_convert_spark_type_using_hudi_byte_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=ByteType(),
            using_hudi=True,
        )

        # Assert
        assert result == "int"

    def test_convert_spark_type_using_hudi_short_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=ShortType(),
            using_hudi=True,
        )

        # Assert
        assert result == "int"

    def test_convert_spark_type_using_hudi_bool_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=BooleanType(),
            using_hudi=True,
        )

        # Assert
        assert result == "boolean"

    def test_convert_spark_type_using_hudi_int_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=IntegerType(),
            using_hudi=True,
        )

        # Assert
        assert result == "int"

    def test_convert_spark_type_using_hudi_long_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=LongType(),
            using_hudi=True,
        )

        # Assert
        assert result == "bigint"

    def test_convert_spark_type_using_hudi_float_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=FloatType(),
            using_hudi=True,
        )

        # Assert
        assert result == "float"

    def test_convert_spark_type_using_hudi_double_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=DoubleType(),
            using_hudi=True,
        )

        # Assert
        assert result == "double"

    def test_convert_spark_type_using_hudi_decimal_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=DecimalType(),
            using_hudi=True,
        )

        # Assert
        assert result == "decimal(10,0)"

    def test_convert_spark_type_using_hudi_timestamp_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=TimestampType(),
            using_hudi=True,
        )

        # Assert
        assert result == "timestamp"

    def test_convert_spark_type_using_hudi_date_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=DateType(),
            using_hudi=True,
        )

        # Assert
        assert result == "date"

    def test_convert_spark_type_using_hudi_string_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=StringType(),
            using_hudi=True,
        )

        # Assert
        assert result == "string"

    def test_convert_spark_type_using_hudi_struct_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=StructType(),
            using_hudi=True,
        )

        # Assert
        assert result == "struct<>"

    def test_convert_spark_type_using_hudi_binary_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._convert_spark_type_to_offline_type(
            spark_type=BinaryType(),
            using_hudi=True,
        )

        # Assert
        assert result == "binary"

    def test_convert_spark_type_using_hudi_map_type(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        with pytest.raises(ValueError) as e_info:
            spark_engine._convert_spark_type_to_offline_type(
                spark_type=MapType(StringType(), StringType()),
                using_hudi=True,
            )

        # Assert
        assert (
            str(e_info.value)
            == "spark type <class 'pyspark.sql.types.MapType'> not supported"
        )

    def test_setup_storage_connector_s3(self, mocker):
        # Arrange
        mocker.patch("hsfs.storage_connector.S3Connector._refetch")
        mock_spark_engine_setup_s3_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_s3_hadoop_conf"
        )
        mock_spark_engine_setup_adls_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_adls_hadoop_conf"
        )
        mock_spark_engine_setup_gcp_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_gcp_hadoop_conf"
        )

        spark_engine = spark.Engine()

        s3_connector = storage_connector.S3Connector(
            id=1,
            name="test_connector",
            featurestore_id=99,
        )

        # Act
        spark_engine._setup_storage_connector(
            storage_connector=s3_connector,
            path="test_path",
        )

        # Assert
        assert mock_spark_engine_setup_s3_hadoop_conf.call_count == 1
        assert mock_spark_engine_setup_adls_hadoop_conf.call_count == 0
        assert mock_spark_engine_setup_gcp_hadoop_conf.call_count == 0

    def test_setup_storage_connector_adls(self, mocker):
        # Arrange
        mocker.patch("hsfs.storage_connector.AdlsConnector._refetch")
        mock_spark_engine_setup_s3_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_s3_hadoop_conf"
        )
        mock_spark_engine_setup_adls_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_adls_hadoop_conf"
        )
        mock_spark_engine_setup_gcp_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_gcp_hadoop_conf"
        )

        spark_engine = spark.Engine()

        adls_connector = storage_connector.AdlsConnector(
            id=1,
            name="test_connector",
            featurestore_id=99,
        )

        # Act
        spark_engine._setup_storage_connector(
            storage_connector=adls_connector,
            path="test_path",
        )

        # Assert
        assert mock_spark_engine_setup_s3_hadoop_conf.call_count == 0
        assert mock_spark_engine_setup_adls_hadoop_conf.call_count == 1
        assert mock_spark_engine_setup_gcp_hadoop_conf.call_count == 0

    def test_setup_storage_connector_gcs(self, mocker):
        # Arrange
        mocker.patch("hsfs.storage_connector.GcsConnector._refetch")
        mock_spark_engine_setup_s3_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_s3_hadoop_conf"
        )
        mock_spark_engine_setup_adls_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_adls_hadoop_conf"
        )
        mock_spark_engine_setup_gcp_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_gcp_hadoop_conf"
        )

        spark_engine = spark.Engine()

        gcs_connector = storage_connector.GcsConnector(
            id=1,
            name="test_connector",
            featurestore_id=99,
        )

        # Act
        spark_engine._setup_storage_connector(
            storage_connector=gcs_connector,
            path="test_path",
        )

        # Assert
        assert mock_spark_engine_setup_s3_hadoop_conf.call_count == 0
        assert mock_spark_engine_setup_adls_hadoop_conf.call_count == 0
        assert mock_spark_engine_setup_gcp_hadoop_conf.call_count == 1

    def test_setup_storage_connector_jdbc(self, mocker):
        # Arrange
        mocker.patch("hsfs.storage_connector.JdbcConnector._refetch")
        mock_spark_engine_setup_s3_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_s3_hadoop_conf"
        )
        mock_spark_engine_setup_adls_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_adls_hadoop_conf"
        )
        mock_spark_engine_setup_gcp_hadoop_conf = mocker.patch(
            "hsfs.engine.spark.Engine._setup_gcp_hadoop_conf"
        )

        spark_engine = spark.Engine()

        jdbc_connector = storage_connector.JdbcConnector(
            id=1,
            name="test_connector",
            featurestore_id=99,
        )

        # Act
        result = spark_engine._setup_storage_connector(
            storage_connector=jdbc_connector,
            path="test_path",
        )

        # Assert
        assert result == "test_path"
        assert mock_spark_engine_setup_s3_hadoop_conf.call_count == 0
        assert mock_spark_engine_setup_adls_hadoop_conf.call_count == 0
        assert mock_spark_engine_setup_gcp_hadoop_conf.call_count == 0

    @pytest.mark.parametrize(
        "connector_class",
        [storage_connector.S3Connector, storage_connector.GlueConnector],
    )
    @pytest.mark.parametrize("path", [None, "s3://existing-tables/table"])
    def test_s3_connector_sets_default_filesystem_mapping(self, connector_class, path):
        engine = spark.Engine.__new__(spark.Engine)
        engine._is_connect = False
        engine._spark_context = MagicMock()
        connector = connector_class(id=1, name="existing_tables", featurestore_id=1)

        engine._setup_storage_connector(connector, path)

        conf = engine._spark_context._jsc.hadoopConfiguration.return_value
        conf.setIfUnset.assert_called_once_with(
            "fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )

    def test_setup_s3_hadoop_conf_legacy(self, mocker):
        # Arrange
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        s3_connector = storage_connector.S3Connector(
            id=1,
            name="test_connector",
            featurestore_id=99,
            bucket="bucket-name",
            access_key="1",
            secret_key="2",
            server_encryption_algorithm="3",
            server_encryption_key="4",
            session_token="5",
            arguments=[{"name": "fs.s3a.endpoint", "value": "testEndpoint"}],
        )

        # Act
        result = spark_engine._setup_s3_hadoop_conf(
            storage_connector=s3_connector,
            path="s3://_test_path",
        )

        # Assert
        assert result == "s3a://_test_path"
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.set.call_count
            == 14
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.access.key", s3_connector.access_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.secret.key", s3_connector.secret_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.server-side-encryption-algorithm",
            s3_connector.server_encryption_algorithm,
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.server-side-encryption-key", s3_connector.server_encryption_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.session.token", s3_connector.session_token
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.endpoint", s3_connector.arguments.get("fs.s3a.endpoint")
        )

    def test_setup_s3_hadoop_conf_disable_legacy(self, mocker):
        # Arrange
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        s3_connector = storage_connector.S3Connector(
            id=1,
            name="test_connector",
            featurestore_id=99,
            bucket="bucket-name",
            access_key="1",
            secret_key="2",
            server_encryption_algorithm="3",
            server_encryption_key="4",
            region="eu-west-1",
            session_token="5",
            arguments=[
                {"name": "fs.s3a.endpoint", "value": "testEndpoint"},
                {"name": "fs.s3a.global-conf", "value": "False"},
                {"name": "fs.s3a.path.style.access", "value": "True"},
                {"name": "fs.s3a.connection.timeout", "value": "200000"},
            ],
        )

        # Act
        result = spark_engine._setup_s3_hadoop_conf(
            storage_connector=s3_connector,
            path="s3://_test_path",
        )

        # Assert
        assert result == "s3a://_test_path"
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.set.call_count
            == 11  # Options should only be set at bucket level
        )
        assert (
            call("fs.s3a.access.key", s3_connector.access_key)
            not in mock_spark_context._jsc.hadoopConfiguration.return_value.set.mock_calls
        )
        assert (
            call("fs.s3a.secret.key", s3_connector.secret_key)
            not in mock_spark_context._jsc.hadoopConfiguration.return_value.set.mock_calls
        )
        assert (
            call(
                "fs.s3a.server-side-encryption-algorithm",
                s3_connector.server_encryption_algorithm,
            )
            not in mock_spark_context._jsc.hadoopConfiguration.return_value.set.mock_calls
        )

        assert (
            call(
                "fs.s3a.server-side-encryption-key", s3_connector.server_encryption_key
            )
            not in mock_spark_context._jsc.hadoopConfiguration.return_value.set.mock_calls
        )

        assert (
            call(
                "fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            )
            not in mock_spark_context._jsc.hadoopConfiguration.return_value.set.mock_calls
        )

        assert (
            call("fs.s3a.session.token", s3_connector.session_token)
            not in mock_spark_context._jsc.hadoopConfiguration.return_value.set.mock_calls
        )

        assert (
            call("fs.s3a.endpoint", s3_connector.arguments.get("fs.s3a.endpoint"))
            not in mock_spark_context._jsc.hadoopConfiguration.return_value.set.mock_calls
        )

        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.access.key", s3_connector.access_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.secret.key", s3_connector.secret_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.server-side-encryption-algorithm",
            s3_connector.server_encryption_algorithm,
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.server-side-encryption-key",
            s3_connector.server_encryption_key,
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.session.token", s3_connector.session_token
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.endpoint",
            s3_connector.arguments.get("fs.s3a.endpoint"),
        )

    def test_setup_s3_hadoop_conf_bucket_scope(self, mocker):
        # Arrange
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        s3_connector = storage_connector.S3Connector(
            id=1,
            name="test_connector",
            featurestore_id=99,
            bucket="bucket-name",
            access_key="1",
            secret_key="2",
            server_encryption_algorithm="3",
            server_encryption_key="4",
            session_token="5",
            arguments=[{"name": "fs.s3a.endpoint", "value": "testEndpoint"}],
        )

        # Act
        result = spark_engine._setup_s3_hadoop_conf(
            storage_connector=s3_connector,
            path="s3://_test_path",
        )

        # Assert
        assert result == "s3a://_test_path"
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.set.call_count
            == 14
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.access.key", s3_connector.access_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.secret.key", s3_connector.secret_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.server-side-encryption-algorithm",
            s3_connector.server_encryption_algorithm,
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.server-side-encryption-key",
            s3_connector.server_encryption_key,
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.session.token", s3_connector.session_token
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.s3a.bucket.bucket-name.endpoint",
            s3_connector.arguments.get("fs.s3a.endpoint"),
        )

    @pytest.mark.parametrize(
        ("endpoint", "path_style", "ssl", "path_style_value"),
        [
            ("https://s3.example.com:9021", True, "true", "true"),
            ("http://minio.example.com:9000", None, "false", "false"),
        ],
    )
    def test_setup_s3_hadoop_conf_endpoint_at_bucket_scope_only(
        self, mocker, endpoint, path_style, ssl, path_style_value
    ):
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )
        spark_engine = spark.Engine()
        s3_connector = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=99,
            bucket="landing",
            region="us-east-1",
            access_key="1",
            secret_key="2",
            endpoint=endpoint,
            path_style_access=path_style,
        )

        spark_engine._setup_s3_hadoop_conf(
            storage_connector=s3_connector, path="s3://landing/fg"
        )

        hadoop_set = mock_spark_context._jsc.hadoopConfiguration.return_value.set
        hadoop_set.assert_any_call("fs.s3a.bucket.landing.endpoint", endpoint)
        hadoop_set.assert_any_call(
            "fs.s3a.bucket.landing.path.style.access", path_style_value
        )
        hadoop_set.assert_any_call("fs.s3a.bucket.landing.connection.ssl.enabled", ssl)
        hadoop_set.assert_any_call("fs.s3a.bucket.landing.endpoint.region", "us-east-1")
        global_keys = {call.args[0] for call in hadoop_set.call_args_list}
        assert "fs.s3a.endpoint" not in global_keys
        assert "fs.s3a.path.style.access" not in global_keys
        assert "fs.s3a.connection.ssl.enabled" not in global_keys

    def test_setup_s3_hadoop_conf_endpoint_wins_over_spark_option_at_bucket_scope(
        self, mocker
    ):
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )
        spark_engine = spark.Engine()
        s3_connector = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=99,
            bucket="landing",
            region="us-east-1",
            endpoint="https://s3.example.com:9021",
            arguments=[
                {"name": "fs.s3a.endpoint", "value": "s3.eu-west-1.amazonaws.com"},
                {"name": "fs.s3a.endpoint.region", "value": "eu-west-1"},
            ],
        )

        spark_engine._setup_s3_hadoop_conf(
            storage_connector=s3_connector, path="s3://landing/fg"
        )

        hadoop_set = mock_spark_context._jsc.hadoopConfiguration.return_value.set

        def last_bucket_value(key):
            return [
                call.args[1]
                for call in hadoop_set.call_args_list
                if call.args[0] == f"fs.s3a.bucket.landing.{key}"
            ][-1]

        assert last_bucket_value("endpoint") == "https://s3.example.com:9021"
        assert last_bucket_value("endpoint.region") == "us-east-1"

    @pytest.mark.parametrize(
        ("session_token", "arguments", "expected"),
        [
            (None, [], "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"),
            (
                "token",
                [],
                "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            ),
            (
                None,
                [
                    {
                        "name": "fs.s3a.aws.credentials.provider",
                        "value": "com.example.Provider",
                    }
                ],
                "com.example.Provider",
            ),
        ],
    )
    def test_setup_s3_hadoop_conf_endpoint_bucket_has_its_own_credentials_provider(
        self, mocker, session_token, arguments, expected
    ):
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )
        spark_engine = spark.Engine()
        s3_connector = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=99,
            bucket="landing",
            region="us-east-1",
            access_key="1",
            secret_key="2",
            session_token=session_token,
            endpoint="https://s3.example.com:9021",
            arguments=arguments,
        )

        spark_engine._setup_s3_hadoop_conf(
            storage_connector=s3_connector, path="s3://landing/fg"
        )

        hadoop_set = mock_spark_context._jsc.hadoopConfiguration.return_value.set
        providers = [
            call.args[1]
            for call in hadoop_set.call_args_list
            if call.args[0] == "fs.s3a.bucket.landing.aws.credentials.provider"
        ]
        assert providers[-1] == expected

    def test_setup_s3_hadoop_conf_aws_bucket_keeps_the_global_provider(self, mocker):
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )
        spark_engine = spark.Engine()
        s3_connector = storage_connector.S3Connector(
            id=1,
            name="aws",
            featurestore_id=99,
            bucket="landing",
            access_key="1",
            secret_key="2",
        )

        spark_engine._setup_s3_hadoop_conf(
            storage_connector=s3_connector, path="s3://landing/fg"
        )

        hadoop_set = mock_spark_context._jsc.hadoopConfiguration.return_value.set
        keys = {call.args[0] for call in hadoop_set.call_args_list}
        assert "fs.s3a.bucket.landing.aws.credentials.provider" not in keys

    @pytest.mark.parametrize(
        ("first", "second", "refused"),
        [
            ("https://ecs.example.com:9021", None, True),
            (None, "https://ecs.example.com:9021", True),
            ("https://ecs.example.com:9021", "http://minio.example.com:9000", True),
            ("https://ecs.example.com:9021", "https://ecs.example.com:9021", False),
            (None, None, False),
        ],
    )
    def test_setup_s3_hadoop_conf_one_store_per_bucket_name(
        self, mocker, first, second, refused
    ):
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=MagicMock(),
        )
        spark_engine = spark.Engine()

        def connector(name, endpoint):
            return storage_connector.S3Connector(
                id=1,
                name=name,
                featurestore_id=99,
                bucket="landing",
                region="us-east-1",
                access_key="1",
                secret_key="2",
                endpoint=endpoint,
            )

        spark_engine._setup_s3_hadoop_conf(
            storage_connector=connector("first", first), path="s3://landing/a"
        )
        if refused:
            with pytest.raises(
                exceptions.FeatureStoreException, match="already uses that bucket name"
            ):
                spark_engine._setup_s3_hadoop_conf(
                    storage_connector=connector("second", second),
                    path="s3://landing/b",
                )
        else:
            spark_engine._setup_s3_hadoop_conf(
                storage_connector=connector("second", second), path="s3://landing/b"
            )

    def test_setup_s3_hadoop_conf_bucket_claim_outlives_a_reconnect(self, mocker):
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=MagicMock(),
        )
        endpoint_connector = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=99,
            bucket="landing",
            endpoint="https://ecs.example.com:9021",
        )
        aws_connector = storage_connector.S3Connector(
            id=2, name="aws", featurestore_id=99, bucket="landing"
        )

        spark.Engine()._setup_s3_hadoop_conf(endpoint_connector, "s3://landing/a")

        with pytest.raises(
            exceptions.FeatureStoreException, match="already uses that bucket name"
        ):
            spark.Engine()._setup_s3_hadoop_conf(aws_connector, "s3://landing/b")

    @pytest.mark.parametrize("glue_first", [True, False])
    def test_setup_s3_hadoop_conf_glue_claims_the_bucket_of_its_path(
        self, mocker, glue_first
    ):
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=MagicMock(),
        )
        spark_engine = spark.Engine()
        endpoint_connector = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=99,
            bucket="landing",
            endpoint="https://ecs.example.com:9021",
        )
        glue_connector = storage_connector.GlueConnector(
            id=2, name="glue", featurestore_id=99, region="eu-west-1"
        )
        setups = [
            (glue_connector, "s3://landing/db/table"),
            (endpoint_connector, "s3://landing/fg"),
        ]
        if not glue_first:
            setups.reverse()

        spark_engine._setup_s3_hadoop_conf(*setups[0])
        with pytest.raises(
            exceptions.FeatureStoreException, match="already uses that bucket name"
        ):
            spark_engine._setup_s3_hadoop_conf(*setups[1])

    def test_setup_s3_hadoop_conf_glue_and_aws_share_a_bucket(self, mocker):
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=MagicMock(),
        )
        spark_engine = spark.Engine()
        glue_connector = storage_connector.GlueConnector(
            id=2, name="glue", featurestore_id=99, region="eu-west-1"
        )
        aws_connector = storage_connector.S3Connector(
            id=1, name="aws", featurestore_id=99, bucket="landing"
        )

        spark_engine._setup_s3_hadoop_conf(glue_connector, "s3://landing/db/table")
        spark_engine._setup_s3_hadoop_conf(aws_connector, "s3://landing/fg")
        spark_engine._setup_s3_hadoop_conf(glue_connector, None)

    @pytest.mark.parametrize("endpoint_first", [True, False])
    def test_setup_s3_hadoop_conf_aws_path_claims_the_bucket_it_reads(
        self, mocker, endpoint_first
    ):
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )
        spark_engine = spark.Engine()
        endpoint_connector = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=99,
            bucket="landing",
            access_key="ecs-key",
            secret_key="ecs-secret",
            endpoint="https://ecs.example.com:9021",
        )
        aws_connector = storage_connector.S3Connector(
            id=2,
            name="aws",
            featurestore_id=99,
            bucket="other",
            access_key="aws-key",
            secret_key="aws-secret",
        )
        hadoop_set = mock_spark_context._jsc.hadoopConfiguration.return_value.set
        setups = [
            (endpoint_connector, "s3a://landing/fg"),
            (aws_connector, "s3://landing/data"),
        ]
        if not endpoint_first:
            setups.reverse()

        spark_engine._setup_s3_hadoop_conf(*setups[0])
        hadoop_set.reset_mock()
        with pytest.raises(
            exceptions.FeatureStoreException, match="already uses that bucket name"
        ):
            spark_engine._setup_s3_hadoop_conf(*setups[1])

        hadoop_set.assert_not_called()
        # Nothing is claimed for a refused data source, its own bucket included.
        assert ("other" in spark._S3_BUCKET_STORES) == (not endpoint_first)

    def test_claim_s3_buckets_admits_one_store_under_concurrent_claims(
        self, mocker, monkeypatch
    ):
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=MagicMock(),
        )
        first_checked = threading.Event()
        release_first = threading.Event()

        class PausingRegistry(dict):
            # The first lookup stops after reading, between the first claim's check and its record.
            paused = False

            def get(self, key, default=None):
                value = super().get(key, default)
                if not PausingRegistry.paused:
                    PausingRegistry.paused = True
                    first_checked.set()
                    release_first.wait(5)
                return value

        monkeypatch.setattr(spark, "_S3_BUCKET_STORES", PausingRegistry())
        outcomes = {}
        # Built here: the first engine of a process starts the JVM, which can outlast the waits below.
        engine = spark.Engine()

        def claim(name, endpoint):
            connector = storage_connector.S3Connector(
                id=1, name=name, featurestore_id=99, bucket="landing", endpoint=endpoint
            )
            try:
                engine._claim_s3_buckets(connector, ["landing"])
                outcomes[name] = "claimed"
            except exceptions.FeatureStoreException:
                outcomes[name] = "refused"

        first = threading.Thread(
            target=claim, args=("ecs", "https://ecs.example.com:9021")
        )
        first.start()
        assert first_checked.wait(5)
        second = threading.Thread(
            target=claim, args=("minio", "https://minio.example.com:9000")
        )
        second.start()
        # Without the lock the second claim completes here, inside the first one's window.
        second.join(0.3)
        release_first.set()
        first.join(5)
        second.join(5)

        assert outcomes == {"ecs": "claimed", "minio": "refused"}

    def test_setup_s3_hadoop_conf_aws_path_in_another_bucket_in_a_clean_session(
        self, mocker
    ):
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=MagicMock(),
        )
        aws_connector = storage_connector.S3Connector(
            id=2, name="aws", featurestore_id=99, bucket="other"
        )

        spark.Engine()._setup_s3_hadoop_conf(aws_connector, "s3://landing/data")

        assert spark._S3_BUCKET_STORES == {"other": None, "landing": None}

    def test_setup_s3_hadoop_conf_endpoint_refuses_a_path_in_another_bucket(
        self, mocker
    ):
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )
        spark_engine = spark.Engine()
        endpoint_connector = storage_connector.S3Connector(
            id=1,
            name="ecs",
            featurestore_id=99,
            bucket="landing",
            access_key="ecs-key",
            secret_key="ecs-secret",
            endpoint="https://ecs.example.com:9021",
        )
        aws_connector = storage_connector.S3Connector(
            id=2, name="aws", featurestore_id=99, bucket="aws-landing"
        )
        hadoop_set = mock_spark_context._jsc.hadoopConfiguration.return_value.set

        with pytest.raises(
            exceptions.FeatureStoreException, match="cannot use s3://archive/data"
        ):
            spark_engine._setup_s3_hadoop_conf(endpoint_connector, "s3://archive/data")
        hadoop_set.assert_not_called()

        spark_engine._setup_s3_hadoop_conf(endpoint_connector, "s3a://landing/data")
        spark_engine._setup_s3_hadoop_conf(aws_connector, "s3://archive/data")

    def test_setup_s3_hadoop_conf_refused_data_source_leaves_the_conf(self, mocker):
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )
        spark_engine = spark.Engine()
        spark_engine._setup_s3_hadoop_conf(
            storage_connector.S3Connector(
                id=1,
                name="ecs",
                featurestore_id=99,
                bucket="landing",
                access_key="ecs-key",
                secret_key="ecs-secret",
                endpoint="https://ecs.example.com:9021",
            ),
            "s3://landing/a",
        )
        hadoop_set = mock_spark_context._jsc.hadoopConfiguration.return_value.set
        hadoop_set.reset_mock()

        with pytest.raises(exceptions.FeatureStoreException):
            spark_engine._setup_s3_hadoop_conf(
                storage_connector.S3Connector(
                    id=2,
                    name="aws",
                    featurestore_id=99,
                    bucket="landing",
                    access_key="aws-key",
                    secret_key="aws-secret",
                ),
                "s3://landing/b",
            )

        hadoop_set.assert_not_called()

    def test_setup_adls_hadoop_conf(self, mocker):
        # Arrange
        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        adls_connector = storage_connector.AdlsConnector(
            id=1,
            name="test_connector",
            featurestore_id=99,
            spark_options=[
                {"name": "name_1", "value": "value_1"},
                {"name": "name_2", "value": "value_2"},
            ],
        )

        # Act
        result = spark_engine._setup_adls_hadoop_conf(
            storage_connector=adls_connector,
            path="adls_test_path",
        )

        # Assert
        assert result == "adls_test_path"
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.set.call_count == 2
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "name_1", "value_1"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "name_2", "value_2"
        )

    def test_is_spark_dataframe(self):
        # Arrange
        spark_engine = spark.Engine()

        # Act
        result = spark_engine._is_spark_dataframe(
            dataframe=None,
        )

        # Assert
        assert result is False

    def test_is_spark_dataframe_spark_dataframe(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        result = spark_engine._is_spark_dataframe(
            dataframe=spark_df,
        )

        # Assert
        assert result is True

    def test_update_table_schema_hudi(self, mocker):
        # Arrange
        mock_spark_engine_save_dataframe = mocker.patch(
            "hsfs.engine.spark.Engine._save_dataframe"
        )
        mock_spark_read = mocker.patch("pyspark.sql.SparkSession.read")
        mock_format = mocker.Mock()
        mock_spark_read.format.return_value = mock_format

        # Arrange
        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            featurestore_name="test_featurestore",
            time_travel_format="HUDI",
        )

        # Act
        spark_engine._update_table_schema(feature_group=fg)

        # Assert
        assert mock_spark_engine_save_dataframe.call_count == 1
        assert mock_spark_read.format.call_count == 1

    def test_update_table_schema_delta(self, mocker):
        # Arrange
        mock_spark_read = mocker.patch("pyspark.sql.SparkSession.read")
        mock_format = mocker.Mock()
        mock_spark_read.format.return_value = mock_format

        # Mock the conf property and its set method
        mock_conf = mocker.Mock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "conf",
            new_callable=PropertyMock,
            return_value=mock_conf,
        )

        # Arrange
        spark_engine = spark.Engine()

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
            featurestore_name="test_featurestore",
            time_travel_format="DELTA",
        )

        # Act
        spark_engine._update_table_schema(feature_group=fg)

        # Assert
        assert mock_spark_read.format.call_count == 1
        # Verify that the Delta catalog configuration is set
        mock_conf.set.assert_called_with(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

    def test_apply_transformation_function_single_output_udf_default_mode(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, drop=["col1"])
        def plus_one(col1):
            return col1 + 1

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "plus_one_col_0_": [2, 3],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_fit_and_transform_coalesce_keeps_udf_above_the_merge(self, mocker):
        # a UDF below the Coalesce runs once per parent partition (FSTORE-2109)
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, drop=["col_0"])
        def plus_one(col_0):
            return col_0 + 1

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature(name="col_0", type=IntegerType(), index=0)],
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )
        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="PARQUET",
            featurestore_id=99,
            splits={},
            id=10,
            coalesce=True,
        )
        spark_df = spark_engine._spark_session.createDataFrame(
            pd.DataFrame({"col_0": list(range(20))})
        ).repartition(4)

        # Act
        merged_first = transformation_function_engine.TransformationFunctionEngine._fit_and_transform(
            training_dataset=td,
            feature_view_obj=fv,
            dataset=spark_df,
            pre_transform=lambda frame: frame.coalesce(1),
        )
        # the pre-change shape: transform first, merge afterwards
        merged_last = transformation_function_engine.TransformationFunctionEngine._fit_and_transform(
            training_dataset=td, feature_view_obj=fv, dataset=spark_df
        ).coalesce(1)

        # Assert
        def node_order(df):
            plan = df._jdf.queryExecution().executedPlan().toString()
            evals = [
                plan.index(name)
                for name in ("BatchEvalPython", "ArrowEvalPython")
                if name in plan
            ]
            assert evals, plan
            return min(evals), plan.index("Coalesce")

        # a parent prints above its children
        udf_pos, coalesce_pos = node_order(merged_first)
        assert udf_pos < coalesce_pos
        udf_pos_last, coalesce_pos_last = node_order(merged_last)
        assert coalesce_pos_last < udf_pos_last
        assert merged_first.rdd.getNumPartitions() == 1
        assert merged_first.collect() == merged_last.collect()

    def test_fit_and_transform_coalesce_fits_statistics_before_the_merge(self, mocker):
        # Merging before the fit would also cure the OOM, but on different
        # statistics.
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=min_max_scaler("f1"),
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature(name="f1", type=IntegerType(), index=0)],
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("f1")],
        )
        td = training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="PARQUET",
            featurestore_id=99,
            splits={},
            id=10,
            coalesce=True,
        )
        spark_df = spark_engine._spark_session.createDataFrame(
            pd.DataFrame({"f1": [float(i) for i in range(20)]})
        ).repartition(4)

        profiled_partitions = []

        def fake_compute(
            training_dataset_obj,
            columns,
            label_encoder_features,
            feature_dataframe,
            feature_view_obj,
            is_read=False,
        ):
            profiled_partitions.append(feature_dataframe.rdd.getNumPartitions())
            return mocker.Mock(
                feature_descriptive_statistics=[
                    FeatureDescriptiveStatistics(
                        feature_name=c, min=0.0, max=19.0, mean=9.5
                    )
                    for c in columns
                ]
            )

        mocker.patch.object(
            transformation_function_engine.TransformationFunctionEngine,
            "_compute_transformation_fn_statistics",
            side_effect=fake_compute,
        )

        # Act
        result = transformation_function_engine.TransformationFunctionEngine._fit_and_transform(
            training_dataset=td,
            feature_view_obj=fv,
            dataset=spark_df,
            pre_transform=lambda frame: frame.coalesce(1),
        )

        # Assert
        # profiled on all four partitions, merged only for the transform
        assert profiled_partitions == [4]
        assert result.rdd.getNumPartitions() == 1

    def test_apply_transformation_function_overwrite_feature(self, mocker):
        # An unaliased single-output UDF named after its input feature
        # produces an output column with that same name (an in-place overwrite,
        # function_name == output_column_names[0]). The transformed column must
        # survive and move to the end of the frame (matching the python engine
        # and the documented contract), not be removed by the final name-based
        # drop.
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, mode="default")
        def col_0(col_0):
            return col_0 + 1

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=2)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[col_0],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)
        spark_df = spark_engine._spark_session.createDataFrame(df)

        # The overwritten feature is dropped from its original position and the
        # transformed column is appended at the end.
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "col_0": [2, 3],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )

        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    @pytest.mark.parametrize("mode", ["python", "pandas", "arrow"])
    def test_apply_transformation_function_drops_like_the_python_engine(
        self, mocker, mode
    ):
        # The output that another function drops goes, the one that replaced its own dropped input stays.
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, mode=mode)
        def same(value):
            return value

        @udf(int, mode=mode, drop=["value"])
        def same_and_drop(value):
            return value

        graph = TransformationExecutionDAG(
            [
                transformation_function.TransformationFunction(
                    99,
                    hopsworks_udf=function,
                    transformation_type=TransformationType.MODEL_DEPENDENT,
                )
                for function in (
                    same("x").alias("y"),
                    same_and_drop("y").alias("z"),
                    same_and_drop("w").alias("w"),
                )
            ]
        )
        frame = spark_engine._spark_session.createDataFrame(
            pd.DataFrame({"x": [1], "w": [5], "v": [6]})
        )

        result = spark_engine._apply_transformation_function(graph, frame)
        kept = spark_engine._apply_transformation_function(
            graph, frame, expected_features={"y"}
        )

        assert set(result.columns) == {"x", "v", "z", "w"}
        assert result.first().asDict() == {"x": 1, "v": 6, "z": 1, "w": 5}
        assert set(kept.columns) == {"x", "v", "y", "z", "w"}

    def test_apply_transformation_function_leaves_the_context_of_the_function(
        self, mocker
    ):
        # A server reads the context of the same function, also while Spark transforms a batch.
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, mode="python")
        def add(value, context):
            return value + context["offset"]

        function = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=add("x").alias("y"),
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        function.hopsworks_udf.transformation_context = {"offset": 100}
        graph = TransformationExecutionDAG([function])
        frame = spark_engine._spark_session.createDataFrame(pd.DataFrame({"x": [1]}))

        with_own = spark_engine._apply_transformation_function(graph, frame)
        with_other = spark_engine._apply_transformation_function(
            graph, frame, transformation_context={"offset": 1000}
        )

        assert with_own.first()["y"] == 101
        assert with_other.first()["y"] == 1001
        assert function.hopsworks_udf.transformation_context == {"offset": 100}

    def test_fit_transform_keeps_a_dropped_output_for_later_statistics(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hsfs.engine._get_instance", return_value=spark_engine)

        @udf(int, mode="python")
        def same(value):
            return value

        @udf(int, mode="python", drop=["value"])
        def same_and_drop(value):
            return value

        @udf(float, mode="python")
        def centred(value, statistics=TransformationStatistics("value")):  # noqa: B008
            return value - statistics.value.mean

        functions = [
            transformation_function.TransformationFunction(
                99,
                hopsworks_udf=function,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
            for function in (
                same("x").alias("a"),
                same_and_drop("a").alias("b"),
                centred("a").alias("c"),
            )
        ]
        view = mocker.Mock(
            transformation_functions=functions,
            _model_dependent_transformation_execution_graph=TransformationExecutionDAG(
                functions
            ),
            _feature_types=mocker.Mock(return_value={"x": "bigint"}),
        )
        training_dataset = mocker.Mock()
        statistics_engine = training_dataset._statistics_engine
        statistics_engine._compute_transformation_fn_statistics_no_save.side_effect = (
            lambda features, _, frame: mocker.Mock(
                feature_descriptive_statistics=[
                    FeatureDescriptiveStatistics(
                        feature_name=name,
                        mean=float(frame.toPandas()[name].mean()),
                    )
                    for name in features
                ]
            )
        )
        statistics_engine._save_transformation_fn_statistics.side_effect = (
            lambda values, *_, **__: mocker.Mock(feature_descriptive_statistics=values)
        )

        result = TransformationFunctionEngine._fit_transform_train(
            training_dataset,
            view,
            spark_engine._spark_session.createDataFrame(pd.DataFrame({"x": [1, 3]})),
        )

        assert [row.asDict() for row in result.orderBy("x").collect()] == [
            {"x": 1, "b": 1, "c": -1.0},
            {"x": 3, "b": 3, "c": 1.0},
        ]

    def test_get_udf_spark_snapshots_statistics_per_call(self):
        # Spark batch UDFs serialize lazily, so _get_udf() must return a wrapper
        # carrying its own immutable statistics snapshot. If a cached Spark
        # wrapper's scope were mutated in place on every call, a later _get_udf()
        # with different statistics (e.g. a full-dataset mean fit for a later
        # training-dataset version) would silently change the statistics an
        # already-returned train-split UDF computes with, causing train/test
        # split data leakage for an overwrite TF.
        spark.Engine()  # ensure an active SparkSession for pandas_udf

        @udf(float, mode="pandas")
        def col_0(col_0, statistics=TransformationStatistics("col_0")):  # noqa: B008
            return col_0 + statistics.col_0.mean

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=col_0("col_0"),
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        hudf = tf.hopsworks_udf

        # Fit train-split statistics and obtain the Spark UDF.
        hudf.transformation_statistics = [
            FeatureDescriptiveStatistics(feature_name="col_0", mean=49.0)
        ]
        udf_train = hudf._get_udf(engine_type="spark", online=False)

        # A later training-dataset step fits a full-dataset mean on the same TF.
        hudf.transformation_statistics = [
            FeatureDescriptiveStatistics(feature_name="col_0", mean=50.5)
        ]
        udf_full = hudf._get_udf(engine_type="spark", online=False)

        # The earlier UDF must still carry the train-split mean (49.0); the two
        # are independent snapshots, not one shared/mutated wrapper.
        assert udf_train is not udf_full
        assert udf_train.func.__globals__["statistics"].col_0.mean == 49.0
        assert udf_full.func.__globals__["statistics"].col_0.mean == 50.5

    def test_apply_transformation_function_single_output_udf_python_mode(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, drop=["col1"], mode="python")
        def plus_one(col1):
            return col1 + 1

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "plus_one_col_0_": [2, 3],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_single_output_udf_pandas_mode(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, drop=["col1"], mode="pandas")
        def plus_one(col1):
            return col1 + 1

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "plus_one_col_0_": [2, 3],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    @pytest.mark.parametrize("execution_mode", ["default", "pandas", "python"])
    def test_apply_transformation_function_single_output_udf_transformation_context(
        self, mocker, execution_mode
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf(int, drop=["col1"], mode=execution_mode)
        def plus_one(col1, context):
            return col1 + context["test"]

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "plus_one_col_0_": [21, 22],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
            transformation_context={"test": 20},
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_output_udf_default_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1"])
        def plus_two(col1):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col1 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_two,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "plus_two_col_0_0": [2, 3],
                "plus_two_col_0_1": [3, 4],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_output_udf_pandas_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1"], mode="pandas")
        def plus_two(col1):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col1 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_two,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "plus_two_col_0_0": [2, 3],
                "plus_two_col_0_1": [3, 4],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_output_udf_python_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1"], mode="python")
        def plus_two(col1):
            return col1 + 1, col1 + 2

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=plus_two,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=BooleanType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [True, False]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "plus_two_col_0_0": [2, 3],
                "plus_two_col_0_1": [3, 4],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_udf_default_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int])
        def test(col1, col2):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col2 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [10, 11],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_udf_python_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], mode="python")
        def test(col1, col2):
            return col1 + 1, col2 + 2

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [10, 11],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_udf_pandas_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], mode="pandas")
        def test(col1, col2):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col2 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [10, 11],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_drop_some_udf_default_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1"])
        def test(col1, col2):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col2 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [10, 11],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_drop_some_udf_pandas_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1"], mode="pandas")
        def test(col1, col2):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col2 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [10, 11],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_drop_some_udf_python_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1"], mode="python")
        def test(col1, col2):
            return col1 + 1, col2 + 2

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [10, 11],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_drop_all_udf_default_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1", "col2"])
        def test(col1, col2):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col2 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_drop_all_udf_pandas_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1", "col2"], mode="pandas")
        def test(col1, col2):
            return pd.DataFrame({"new_col1": col1 + 1, "new_col2": col2 + 2})

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_transformation_function_multiple_input_output_drop_all_udf_python_mode(
        self, mocker
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        hopsworks_common.connection._hsfs_engine_type = "spark"
        spark_engine = spark.Engine()

        @udf([int, int], drop=["col1", "col2"], mode="python")
        def test(col1, col2):
            return col1 + 1, col2 + 2

        tf = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=test,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        f = feature.Feature(name="col_0", type=IntegerType(), index=0)
        f1 = feature.Feature(name="col_1", type=StringType(), index=1)
        f2 = feature.Feature(name="col_2", type=IntegerType(), index=1)
        features = [f, f1, f2]
        fg1 = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=features,
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test",
            featurestore_id=99,
            query=fg1.select_all(),
            transformation_functions=[tf("col_0", "col_2")],
        )

        d = {"col_0": [1, 2], "col_1": ["test_1", "test_2"], "col_2": [10, 11]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "test_col_0_col_2_0": [2, 3],
                "test_col_0_col_2_1": [12, 13],
            }
        )

        expected_spark_df = spark_engine._spark_session.createDataFrame(expected_df)

        # Act
        result = spark_engine._apply_transformation_function(
            execution_graph=TransformationExecutionDAG(fv.transformation_functions),
            dataset=spark_df,
        )
        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_setup_gcp_hadoop_conf(self, mocker):
        # Arrange
        mock_spark_engine_add_file = mocker.patch("hsfs.engine.spark.Engine._add_file")

        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        content = (
            '{"type": "service_account", "project_id": "test", "private_key_id": "123456", '
            '"private_key": "-----BEGIN PRIVATE KEY-----test-----END PRIVATE KEY-----", '
            '"client_email": "test@project.iam.gserviceaccount.com"}'
        )
        credentialsFile = "keyFile.json"
        with open(credentialsFile, "w") as f:
            f.write(content)

        gcs_connector = storage_connector.GcsConnector(
            id=1, name="test_connector", featurestore_id=99, key_path=credentialsFile
        )

        mock_spark_engine_add_file.return_value = "keyFile.json"

        # Act
        result = spark_engine._setup_gcp_hadoop_conf(
            storage_connector=gcs_connector,
            path="test_path",
        )

        # Assert
        assert result == "test_path"
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.setIfUnset.call_count
            == 2
        )
        assert mock_spark_engine_add_file.call_count == 1
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.set.call_count == 3
        )
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.unset.call_count
            == 3
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.setIfUnset.assert_any_call(
            "fs.AbstractFileSystem.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.setIfUnset.assert_any_call(
            "google.cloud.auth.service.account.enable", "true"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.auth.service.account.email", "test@project.iam.gserviceaccount.com"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.auth.service.account.private.key.id", "123456"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.auth.service.account.private.key",
            "-----BEGIN PRIVATE KEY-----test-----END PRIVATE KEY-----",
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.unset.assert_any_call(
            "fs.gs.encryption.algorithm"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.unset.assert_any_call(
            "fs.gs.encryption.key"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.unset.assert_any_call(
            "fs.gs.encryption.key.hash"
        )

    def test_setup_gcp_hadoop_conf_algorithm(self, mocker):
        # Arrange
        mock_spark_engine_add_file = mocker.patch("hsfs.engine.spark.Engine._add_file")

        mock_spark_context = MagicMock()
        mocker.patch.object(
            pyspark.sql.SparkSession,
            "sparkContext",
            new_callable=PropertyMock,
            return_value=mock_spark_context,
        )

        spark_engine = spark.Engine()

        content = (
            '{"type": "service_account", "project_id": "test", "private_key_id": "123456", '
            '"private_key": "-----BEGIN PRIVATE KEY-----test-----END PRIVATE KEY-----", '
            '"client_email": "test@project.iam.gserviceaccount.com"}'
        )
        credentialsFile = "keyFile.json"
        with open(credentialsFile, "w") as f:
            f.write(content)

        gcs_connector = storage_connector.GcsConnector(
            id=1,
            name="test_connector",
            featurestore_id=99,
            key_path=credentialsFile,
            algorithm="temp_algorithm",
            encryption_key="1",
            encryption_key_hash="2",
        )

        mock_spark_engine_add_file.return_value = "keyFile.json"

        # Act
        result = spark_engine._setup_gcp_hadoop_conf(
            storage_connector=gcs_connector,
            path="test_path",
        )

        # Assert
        assert result == "test_path"
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.setIfUnset.call_count
            == 2
        )
        assert mock_spark_engine_add_file.call_count == 1
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.set.call_count == 6
        )
        assert (
            mock_spark_context._jsc.hadoopConfiguration.return_value.unset.call_count
            == 0
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.setIfUnset.assert_any_call(
            "fs.AbstractFileSystem.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.setIfUnset.assert_any_call(
            "google.cloud.auth.service.account.enable", "true"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.encryption.algorithm", gcs_connector.algorithm
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.encryption.key", gcs_connector.encryption_key
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.encryption.key.hash", gcs_connector.encryption_key_hash
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.auth.service.account.email", "test@project.iam.gserviceaccount.com"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.auth.service.account.private.key.id", "123456"
        )
        mock_spark_context._jsc.hadoopConfiguration.return_value.set.assert_any_call(
            "fs.gs.auth.service.account.private.key",
            "-----BEGIN PRIVATE KEY-----test-----END PRIVATE KEY-----",
        )

    def test_get_unique_values(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2, 2], "col_1": ["test_1", "test_2", "test_3"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        result = spark_engine._get_unique_values(
            feature_dataframe=spark_df,
            feature_name="col_0",
        )

        # Assert
        assert result == [1, 2]

    def test_create_empty_df(self):
        # Arrange
        spark_engine = spark.Engine()

        d = {"col_0": [1, 2, 2], "col_1": ["test_1", "test_2", "test_3"]}
        df = pd.DataFrame(data=d)

        spark_df = spark_engine._spark_session.createDataFrame(df)

        # Act
        result = spark_engine._create_empty_df(
            streaming_df=spark_df,
        )

        # Assert
        assert result.schema == spark_df.schema
        assert result.collect() == []

    def test_get_feature_logging_df_logging_data_no_missing_no_additional_dataframe(
        self, mocker, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        args = TestSpark.get_logging_arguments(
            logging_data=logging_test_dataframe,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, _ = TestSpark.get_expected_logging_df(
            logging_data=logging_test_dataframe,
            logging_feature_group_features=logging_feature_group_features,
            spark_engine=spark_engine,
            column_names=column_names,
            metadata_logging_columns=meta_data_logging_columns,
        )

        # Assert
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_logging_data_no_missing_no_additional_list(
        self, mocker, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        logging_features_names = [
            feature.name
            for feature in logging_features
            if feature.name != constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME
        ]
        logging_features_names = [
            name if name != "predicted_label" else "label"
            for name in logging_features_names
        ]
        log_data_df_list = [
            list(row)
            for row in logging_test_dataframe.select(*logging_features_names).collect()
        ]
        args = TestSpark.get_logging_arguments(
            logging_data=log_data_df_list,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, _ = TestSpark.get_expected_logging_df(
            logging_data=logging_test_dataframe,
            logging_feature_group_features=logging_feature_group_features,
            spark_engine=spark_engine,
            column_names=column_names,
            metadata_logging_columns=meta_data_logging_columns,
        )

        # Assert
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_logging_data_no_missing_no_additional_dict(
        self, mocker, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        logging_features_names = [
            feature.name
            for feature in logging_features
            if feature.name != constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME
        ]
        logging_features_names = [
            name if name != "predicted_label" else "label"
            for name in logging_features_names
        ]
        # Select column in the correct order
        log_data_df_dict = [
            row.asDict()
            for row in logging_test_dataframe.select(*logging_features_names).collect()
        ]
        args = TestSpark.get_logging_arguments(
            logging_data=log_data_df_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, _ = spark_engine._get_feature_logging_df(**args)

        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, _ = TestSpark.get_expected_logging_df(
            logging_data=logging_test_dataframe,
            logging_feature_group_features=logging_feature_group_features,
            spark_engine=spark_engine,
            column_names=column_names,
            metadata_logging_columns=meta_data_logging_columns,
        )

        # Assert
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_logging_data_missing_columns_and_additional_dataframe(
        self,
        mocker,
        caplog,
        logging_features,
        logging_test_dataframe,
        spark_engine,
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.drop("feature_3", "extra_2").withColumn(
            "additional_col", lit(0)
        )
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            logging_data=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                logging_data=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)

        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_logging_data_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.drop("feature_3", "extra_2").withColumn(
            "additional_col", lit(0)
        )
        caplog.set_level(logging.INFO)
        log_data_df_dict = [row.asDict() for row in spark_df.select("*").collect()]
        args = TestSpark.get_logging_arguments(
            logging_data=log_data_df_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                logging_data=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )

        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_logging_data_missing_columns_and_additional_list(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.drop("feature_3", "extra_2").withColumn(
            "additional_col", lit(0)
        )
        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                logging_data=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )
            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        # Assert
        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.LOGGING_DATA}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.LOGGING_DATA}` to ensure that it has the following features : ['primary_key', 'event_time', 'feature_1', 'feature_2', 'feature_3', 'predicted_label', 'min_max_scaler_feature_3', 'extra_1', 'extra_2', 'inference_helper_1', 'rp_1', 'rp_2', 'request_id']."
        )

    def test_get_feature_logging_df_untransformed_features_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(
            *column_names["untransformed_features"]
        )
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            untransformed_features=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                untransformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )

        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_untransformed_features_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(
            *column_names["untransformed_features"]
        )
        untransformed_features_data = [
            list(row) for row in spark_df.select("*").collect()
        ]
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            untransformed_features=untransformed_features_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                untransformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_untransformed_features_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select(
            *column_names["untransformed_features"]
        )
        untransformed_features_dict = [
            row.asDict() for row in spark_df.select("*").collect()
        ]
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            untransformed_features=untransformed_features_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                untransformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_untransformed_features_missing_columns_and_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("feature_1").withColumn(
            "additional_col", lit(None).cast(IntegerType())
        )
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            untransformed_features=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                untransformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_untransformed_features_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("feature_1").withColumn(
            "additional_col", lit(1).cast(DoubleType())
        )
        caplog.set_level(logging.INFO)

        untransformed_data_df_dict = [
            row.asDict() for row in spark_df.select("*").collect()
        ]
        args = TestSpark.get_logging_arguments(
            untransformed_features=untransformed_data_df_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                untransformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_untransformed_features_missing_columns_and_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("feature_1").withColumn(
            "additional_col", lit(1).cast(DoubleType())
        )
        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                untransformed_features=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )
            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        # Assert
        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.UNTRANSFORMED_FEATURES}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.UNTRANSFORMED_FEATURES}` to ensure that it has the following features : {column_names['untransformed_features']}."
        )

    def test_get_feature_logging_df_transformed_features_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["transformed_features"])
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            logging_data=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                transformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_transformed_features_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select(*column_names["transformed_features"])
        transformed_features_data = [
            list(row) for row in spark_df.select("*").collect()
        ]
        caplog.set_level(logging.INFO)
        arg = TestSpark.get_logging_arguments(
            transformed_features=transformed_features_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**arg)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                transformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_transformed_features_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["transformed_features"])
        transformed_features_dict = [
            row.asDict() for row in spark_df.select("*").collect()
        ]
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            transformed_features=transformed_features_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                transformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_transformed_features_missing_columns_and_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("feature_1").withColumn(
            "additional_col", lit(1).cast(DoubleType())
        )
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            transformed_features=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                transformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_transformed_features_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        caplog.set_level(logging.INFO)

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("feature_1").withColumn(
            "additional_col", lit(1).cast(DoubleType())
        )
        transformed_data_df_dict = [
            row.asDict() for row in spark_df.select("*").collect()
        ]

        args = TestSpark.get_logging_arguments(
            transformed_features=transformed_data_df_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                transformed_feature_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_transformed_features_missing_columns_and_additional_list(
        self, mocker, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select("feature_1").withColumn(
            "additional_col", lit(1).cast(DoubleType())
        )
        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                transformed_features=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )
            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        # Assert
        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.TRANSFORMED_FEATURES}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.TRANSFORMED_FEATURES}` to ensure that it has the following features : {column_names['transformed_features']}."
        )

    def test_get_feature_logging_df_predictions_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        caplog.set_level(logging.INFO)
        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select(*column_names["predictions"])
        args = TestSpark.get_logging_arguments(
            logging_data=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                predictions_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_predictions_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        # Select column in the correct order
        spark_df = logging_test_dataframe.select(*column_names["predictions"])
        predictions_data = [list(row) for row in spark_df.select("*").collect()]
        print(predictions_data)
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            predictions=predictions_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                predictions_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        print(logging_dataframe.select("predicted_label").collect())
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.select(*logging_feature_names).collect()
            == expected_dataframe.select(*logging_feature_names).collect()
        )

    def test_get_feature_logging_df_predictions_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        # Select column in the correct order
        spark_df = logging_test_dataframe.select(*column_names["predictions"])
        prediction_dict = [row.asDict() for row in spark_df.select("*").collect()]
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            predictions=prediction_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                predictions_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_predictions_missing_columns_and_additional_dataframe(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        caplog.set_level(logging.INFO)

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = [
            feature
            for feature in logging_features
            if feature.name != constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label"
        ]
        logging_features.append(
            feature.Feature(
                constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label1", type="string"
            )
        )
        logging_features.append(
            feature.Feature(
                constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label2", type="string"
            )
        )
        logging_feature_group_features = meta_data_logging_columns + logging_features
        column_names["predictions"] = ["label1"]
        spark_df = (
            logging_test_dataframe.select("label")
            .withColumn("label1", lit("1").cast(StringType()))
            .withColumnRenamed("label", "label_additional")
        )

        # Specify column names for each type of data
        args = TestSpark.get_logging_arguments(
            predictions=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                predictions_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_predictions_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = [
            feature
            for feature in logging_features
            if feature.name != constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label"
        ]
        logging_features.append(
            feature.Feature(
                constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label1", type="string"
            )
        )
        logging_features.append(
            feature.Feature(
                constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label2", type="string"
            )
        )
        logging_feature_group_features = meta_data_logging_columns + logging_features
        column_names["predictions"] = ["label1"]
        spark_df = (
            logging_test_dataframe.select("label")
            .withColumn("label1", lit("1").cast(StringType()))
            .withColumnRenamed("label", "label_additional")
        )
        caplog.set_level(logging.INFO)

        predictions_dict = [row.asDict() for row in spark_df.select("*").collect()]

        args = TestSpark.get_logging_arguments(
            predictions=predictions_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                predictions_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_predictions_missing_columns_and_additional_list(
        self, mocker, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = [
            feature
            for feature in logging_features
            if feature.name != constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label"
        ]
        logging_features.append(
            feature.Feature(
                constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label1", type="string"
            )
        )
        logging_features.append(
            feature.Feature(
                constants.FEATURE_LOGGING.PREFIX_PREDICTIONS + "label2", type="string"
            )
        )

        logging_feature_group_features = meta_data_logging_columns + logging_features
        column_names["predictions"] = ["label1"]
        spark_df = (
            logging_test_dataframe.select("label")
            .withColumn("label_additional", lit("1").cast(StringType()))
            .withColumnRenamed("label", "label1")
        )

        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        # Specify column names for each type of data
        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                predictions=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )
            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.PREDICTIONS}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.PREDICTIONS}` to ensure that it has the following features : {column_names['predictions']}."
        )

    def test_get_feature_logging_df_serving_keys_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        caplog.set_level(logging.INFO)

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["serving_keys"])
        args = TestSpark.get_logging_arguments(
            serving_keys=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                serving_keys_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_serving_keys_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["serving_keys"])
        serving_key_data = [list(row) for row in spark_df.select("*").collect()]
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            serving_keys=serving_key_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                serving_keys_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_serving_keys_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["serving_keys"])
        serving_key_data = [row.asDict() for row in spark_df.select("*").collect()]

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            serving_keys=serving_key_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                serving_keys_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_serving_keys_missing_columns_and_additional_dataframe(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = [
            feature for feature in logging_features if feature.name != "primary_key"
        ]
        logging_features.append(feature.Feature("primary_key1", type="bigint"))
        logging_features.append(feature.Feature("primary_key2", type="bigint"))
        logging_feature_group_features = meta_data_logging_columns + logging_features
        column_names["serving_keys"] = ["primary_key1", "primary_key2"]

        spark_df = (
            logging_test_dataframe.select("primary_key")
            .withColumn("primary_key1", lit(1).cast("bigint"))
            .withColumnRenamed("primary_key", "primary_key_additional")
        )

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            serving_keys=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                serving_keys_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key1")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key1")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_serving_keys_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = [
            feature for feature in logging_features if feature.name != "primary_key"
        ]
        logging_features.append(feature.Feature("primary_key1", type="bigint"))
        logging_features.append(feature.Feature("primary_key2", type="bigint"))

        logging_feature_group_features = meta_data_logging_columns + logging_features

        column_names["serving_keys"] = ["primary_key1", "primary_key2"]
        spark_df = (
            logging_test_dataframe.select("primary_key")
            .withColumn("primary_key1", lit(1).cast("bigint"))
            .withColumnRenamed("primary_key", "primary_key_additional")
        )
        caplog.set_level(logging.INFO)
        serving_key_dict = [row.asDict() for row in spark_df.select("*").collect()]
        args = TestSpark.get_logging_arguments(
            serving_keys=serving_key_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                serving_keys_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key1")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key1")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_serving_key_missing_columns_and_additional_list(
        self, mocker, logging_features, logging_test_dataframe, spark_engine
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = [
            feature for feature in logging_features if feature.name != "primary_key"
        ]
        logging_features.append(feature.Feature("primary_key1", type="bigint"))
        logging_features.append(feature.Feature("primary_key2", type="bigint"))

        logging_feature_group_features = meta_data_logging_columns + logging_features

        column_names["serving_keys"] = ["primary_key1", "primary_key2"]
        spark_df = logging_test_dataframe.select("primary_key").withColumnRenamed(
            "primary_key", "primary_key1"
        )

        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                serving_keys=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )
            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        # Assert
        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.SERVING_KEYS}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.SERVING_KEYS}` to ensure that it has the following features : {column_names['serving_keys']}."
        )

    def test_get_feature_logging_df_inference_helpers_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["helper_columns"])
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            helper_columns=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                inference_helper_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_inference_helper_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["helper_columns"])
        inference_helper_list = [list(row) for row in spark_df.select("*").collect()]
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            helper_columns=inference_helper_list,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                inference_helper_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_inference_helper_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["helper_columns"])
        inference_helper_data = [row.asDict() for row in spark_df.select("*").collect()]
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            helper_columns=inference_helper_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                inference_helper_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_inference_helpers_missing_columns_and_additional_dataframe(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = list(logging_features)
        logging_features.append(feature.Feature("inference_helper_2", type="double"))
        logging_feature_group_features = meta_data_logging_columns + logging_features
        column_names["helper_columns"] = ["inference_helper_1", "inference_helper_2"]
        spark_df = logging_test_dataframe.select("inference_helper_1").withColumn(
            "inference_helper_additional", lit(1.1).cast(DoubleType())
        )
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            helper_columns=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                inference_helper_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_inference_helpers_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = list(logging_features)

        logging_features.append(feature.Feature("inference_helper_2", type="double"))
        logging_feature_group_features = meta_data_logging_columns + logging_features
        column_names["helper_columns"] = ["inference_helper_1", "inference_helper_2"]
        spark_df = logging_test_dataframe.select("inference_helper_1").withColumn(
            "inference_helper_additional", lit(1.1).cast(DoubleType())
        )
        caplog.set_level(logging.INFO)
        inference_helpers_dict = [
            row.asDict() for row in spark_df.select("*").collect()
        ]
        args = TestSpark.get_logging_arguments(
            helper_columns=inference_helpers_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                inference_helper_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_inference_helpers_missing_columns_and_additional_list(
        self, mocker, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = list(logging_features)
        logging_feature_group_features = meta_data_logging_columns + logging_features

        inference_helper_features = ["inference_helper_1"]
        spark_df = logging_test_dataframe.select("inference_helper_1").withColumn(
            "inference_helper_additional", lit(1.1).cast(DoubleType())
        )
        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                helper_columns=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )
            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        # Assert
        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.INFERENCE_HELPER_COLUMNS}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.INFERENCE_HELPER_COLUMNS}` to ensure that it has the following features : {inference_helper_features}."
        )

    def test_get_feature_logging_df_extra_log_columns_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(
            *column_names["extra_logging_features"]
        )
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            extra_logging_features=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                extra_log_columns_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_extra_log_columns_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(
            *column_names["extra_logging_features"]
        )
        extra_logging_data = [list(row) for row in spark_df.select("*").collect()]
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            extra_logging_features=extra_logging_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                extra_log_columns_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)

        # Assert expected columns using Spark DataFrame methods
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3

        # Verify specific columns exist and have expected data types
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_extra_log_columns_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select(
            *column_names["extra_logging_features"]
        )
        extra_logging_data = [row.asDict() for row in spark_df.select("*").collect()]

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            extra_logging_features=extra_logging_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, _, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                extra_log_columns_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )

        assert sorted(missing_features) == sorted(missing_logging_features)

        # Assert expected columns using Spark DataFrame methods
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3

        # Verify specific columns exist and have expected data types
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_extra_log_missing_columns_and_additional_dataframe(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select(
            "extra_1", "extra_2"
        ).withColumnRenamed("extra_2", "extra_additional")

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            extra_logging_features=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                extra_log_columns_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_extra_log_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(
            "extra_1", "extra_2"
        ).withColumnRenamed("extra_2", "extra_additional")
        caplog.set_level(logging.INFO)
        extra_log_columns_dict = [
            row.asDict() for row in spark_df.select("*").collect()
        ]
        args = TestSpark.get_logging_arguments(
            extra_logging_features=extra_log_columns_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                extra_log_columns_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(additional_features) == sorted(additional_logging_features)
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_extra_log_missing_columns_and_additional_list(
        self, mocker, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("extra_1").withColumnRenamed(
            "extra_2", "extra_additional"
        )

        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                extra_logging_features=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )

            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        # Assert
        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.EXTRA_LOGGING_FEATURES}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.EXTRA_LOGGING_FEATURES}` to ensure that it has the following features : {column_names['extra_logging_features']}."
        )

    def test_get_feature_logging_df_event_time_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["event_time"])
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            event_time=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                event_time_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_event_time_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select(*column_names["event_time"])
        event_time_data = [list(row) for row in spark_df.select("*").collect()]
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            event_time=event_time_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                event_time_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_event_time_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["event_time"])
        event_time_data = [row.asDict() for row in spark_df.select("*").collect()]

        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            event_time=event_time_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                event_time_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_id_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["request_id"])

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            request_id=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_id_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_id_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["request_id"])

        request_id_data = [list(row) for row in spark_df.select("*").collect()]
        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            request_id=request_id_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_id_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )

        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_id_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["request_id"])
        event_time_data = [row.asDict() for row in spark_df.select("*").collect()]

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            request_id=event_time_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_id_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_parameters_no_missing_no_additional_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["request_parameters"])
        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            request_parameters=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_parameters_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_parameters_no_missing_no_additional_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        #  Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["request_parameters"])
        request_parameter_data = [list(row) for row in spark_df.select("*").collect()]

        caplog.set_level(logging.INFO)

        args = TestSpark.get_logging_arguments(
            request_parameters=request_parameter_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_parameters_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_parameters_no_missing_no_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select(*column_names["request_parameters"])
        inference_helper_data = [row.asDict() for row in spark_df.select("*").collect()]

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            request_parameters=inference_helper_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_parameters_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)

        # Assert expected columns using Spark DataFrame methods
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3

        # Verify specific columns exist and have expected data types
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_parameters_missing_columns_and_additional_dataframe(
        self, mocker, caplog, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_features = list(logging_features)

        logging_feature_group_features = meta_data_logging_columns + logging_features
        spark_df = logging_test_dataframe.select("rp_1", "rp_2").withColumnRenamed(
            "rp_2", "rp_3"
        )

        caplog.set_level(logging.INFO)
        args = TestSpark.get_logging_arguments(
            request_parameters=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_parameters_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )

        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_parameters_missing_columns_and_additional_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("rp_1", "rp_2").withColumnRenamed(
            "rp_2", "rp_3"
        )

        caplog.set_level(logging.INFO)
        request_parameters_data = [
            row.asDict() for row in spark_df.select("*").collect()
        ]

        args = TestSpark.get_logging_arguments(
            request_parameters=request_parameters_data,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, missing_features = (
            TestSpark.get_expected_logging_df(
                request_parameters_df=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert sorted(missing_features) == sorted(missing_logging_features)
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_request_parameters_missing_columns_and_additional_list(
        self, mocker, logging_features, spark_engine, logging_test_dataframe
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("rp_1").withColumnRenamed(
            "rp_1", "rp_3"
        )
        log_data_df_list = [list(row) for row in spark_df.select("*").collect()]

        with pytest.raises(exceptions.FeatureStoreException) as exp:
            args = TestSpark.get_logging_arguments(
                request_parameters=log_data_df_list,
                logging_feature_group_features=logging_feature_group_features,
                column_names=column_names,
            )
            # Act
            _ = spark_engine._get_feature_logging_df(**args)

        # Assert
        assert (
            str(exp.value)
            == f"Error logging data `{constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME}` do not have all required features. Please check the `{constants.FEATURE_LOGGING.REQUEST_PARAMETERS_COLUMN_NAME}` to ensure that it has the following features : {column_names['request_parameters']}."
        )

    def test_get_feature_logging_df_logging_data_override_dataframe(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features

        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("*")

        untransformed_feature_data = [
            (
                100.25,
                105.0,
                10100,
            ),
            (
                100.75,
                102.2,
                10200,
            ),
            (
                101.1,
                107.7,
                10300,
            ),
        ]
        untransformed_feature_schema = StructType(
            [
                StructField("feature_1", DoubleType(), True),
                StructField("feature_2", DoubleType(), True),
                StructField("feature_3", IntegerType(), True),
            ]
        )
        untransformed_feature_df = spark_engine._spark_session.createDataFrame(
            untransformed_feature_data, untransformed_feature_schema
        )

        transformed_features_schema = StructType(
            [
                StructField("feature_1", DoubleType(), True),
                StructField("feature_2", DoubleType(), True),
                StructField("min_max_scaler_feature_3", DoubleType(), True),
            ]
        )
        transformed_features_data = [
            (
                100.25,
                105.0,
                10100.0,
            ),
            (
                100.75,
                102.2,
                100.75,
            ),
            (
                101.1,
                107.7,
                100.25,
            ),
        ]
        transformed_feature_df = spark_engine._spark_session.createDataFrame(
            transformed_features_data, transformed_features_schema
        )

        predictions_schema = StructType(
            [
                StructField("label", StringType(), True),
            ]
        )
        predictions_data = [
            ("X",),
            ("Y",),
            ("Z",),
        ]
        predictions_df = spark_engine._spark_session.createDataFrame(
            predictions_data, predictions_schema
        )

        serving_keys_schema = StructType(
            [
                StructField("primary_key", IntegerType(), True),
            ]
        )
        serving_keys_data = [
            (100,),
            (200,),
            (300,),
        ]
        serving_keys_df = spark_engine._spark_session.createDataFrame(
            serving_keys_data, serving_keys_schema
        )

        inference_helper_schema = StructType(
            [
                StructField("inference_helper_1", DoubleType(), True),
            ]
        )
        inference_helper_data = [
            (10.1,),
            (20.0,),
            (30.0,),
        ]
        inference_helper_df = spark_engine._spark_session.createDataFrame(
            inference_helper_data, inference_helper_schema
        )

        extra_log_columns_schema = StructType(
            [
                StructField("extra_1", StringType(), True),
                StructField("extra_2", IntegerType(), True),
            ]
        )
        extra_log_columns_data = [
            ("extra_1_1_value", 11),
            ("extra_2_2_value", 22),
            ("extra_3_3_value", 33),
        ]
        extra_log_columns_df = spark_engine._spark_session.createDataFrame(
            extra_log_columns_data, extra_log_columns_schema
        )

        event_time_schema = StructType(
            [
                StructField("event_time", TimestampType(), True),
            ]
        )
        event_time_data = [
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
        ]
        event_time_df = spark_engine._spark_session.createDataFrame(
            event_time_data, event_time_schema
        )

        request_id_schema = StructType(
            [
                StructField("request_id", StringType(), True),
            ]
        )
        request_id_data = [
            ("request_1_1",),
            ("request_2_2",),
            ("request_3_3",),
        ]
        request_id_df = spark_engine._spark_session.createDataFrame(
            request_id_data, request_id_schema
        )

        request_parameters_schema = StructType(
            [
                StructField("rp_1", IntegerType(), True),
                StructField("rp_2", IntegerType(), True),
            ]
        )
        request_parameters_data = [
            (100, 200),
            (200, 300),
            (300, 400),
        ]

        request_parameters_df = spark_engine._spark_session.createDataFrame(
            request_parameters_data, request_parameters_schema
        )

        args = TestSpark.get_logging_arguments(
            logging_data=spark_df,
            untransformed_features=untransformed_feature_df,
            transformed_features=transformed_feature_df,
            predictions=predictions_df,
            serving_keys=serving_keys_df,
            helper_columns=inference_helper_df,
            extra_logging_features=extra_log_columns_df,
            event_time=event_time_df,
            request_id=request_id_df,
            request_parameters=request_parameters_df,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )

        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, _, _ = TestSpark.get_expected_logging_df(
            extra_log_columns_df=extra_log_columns_df,
            event_time_df=event_time_df,
            request_id_df=request_id_df,
            request_parameters_df=request_parameters_df,
            untransformed_feature_df=untransformed_feature_df,
            transformed_feature_df=transformed_feature_df,
            predictions_df=predictions_df,
            serving_keys_df=serving_keys_df,
            inference_helper_df=inference_helper_df,
            logging_data=spark_df,
            logging_feature_group_features=logging_feature_group_features,
            spark_engine=spark_engine,
            column_names=column_names,
            metadata_logging_columns=meta_data_logging_columns,
        )
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_logging_data_override_dict(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features

        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("*")
        spark_df_dict = [row.asDict() for row in spark_df.select("*").collect()]

        untransformed_feature_data = [
            (
                100.25,
                105.0,
                10100,
            ),
            (
                100.75,
                102.2,
                10200,
            ),
            (
                101.1,
                107.7,
                10300,
            ),
        ]
        untransformed_feature_schema = StructType(
            [
                StructField("feature_1", DoubleType(), True),
                StructField("feature_2", DoubleType(), True),
                StructField("feature_3", IntegerType(), True),
            ]
        )
        untransformed_feature_df = spark_engine._spark_session.createDataFrame(
            untransformed_feature_data, untransformed_feature_schema
        )
        untransformed_feature_dict = [
            row.asDict() for row in untransformed_feature_df.select("*").collect()
        ]

        transformed_features_schema = StructType(
            [
                StructField("feature_1", DoubleType(), True),
                StructField("feature_2", DoubleType(), True),
                StructField("min_max_scaler_feature_3", DoubleType(), True),
            ]
        )
        transformed_features_data = [
            (
                100.25,
                105.0,
                10100.0,
            ),
            (
                100.75,
                102.2,
                100.75,
            ),
            (
                101.1,
                107.7,
                100.25,
            ),
        ]
        transformed_feature_df = spark_engine._spark_session.createDataFrame(
            transformed_features_data, transformed_features_schema
        )
        transformed_feature_dict = [
            row.asDict() for row in transformed_feature_df.select("*").collect()
        ]

        predictions_schema = StructType(
            [
                StructField("label", StringType(), True),
            ]
        )
        predictions_data = [
            ("X",),
            ("Y",),
            ("Z",),
        ]
        predictions_df = spark_engine._spark_session.createDataFrame(
            predictions_data, predictions_schema
        )
        predictions_dict = [
            row.asDict() for row in predictions_df.select("*").collect()
        ]

        serving_keys_schema = StructType(
            [
                StructField("primary_key", IntegerType(), True),
            ]
        )
        serving_keys_data = [
            (100,),
            (200,),
            (300,),
        ]
        serving_keys_df = spark_engine._spark_session.createDataFrame(
            serving_keys_data, serving_keys_schema
        )
        serving_keys_dict = [
            row.asDict() for row in serving_keys_df.select("*").collect()
        ]

        inference_helper_schema = StructType(
            [
                StructField("inference_helper_1", DoubleType(), True),
            ]
        )
        inference_helper_data = [
            (10.1,),
            (20.0,),
            (30.0,),
        ]
        inference_helper_df = spark_engine._spark_session.createDataFrame(
            inference_helper_data, inference_helper_schema
        )
        inference_helper_dict = [
            row.asDict() for row in inference_helper_df.select("*").collect()
        ]

        extra_log_columns_schema = StructType(
            [
                StructField("extra_1", StringType(), True),
                StructField("extra_2", IntegerType(), True),
            ]
        )
        extra_log_columns_data = [
            ("extra_1_1_value", 11),
            ("extra_2_2_value", 22),
            ("extra_3_3_value", 33),
        ]
        extra_log_columns_df = spark_engine._spark_session.createDataFrame(
            extra_log_columns_data, extra_log_columns_schema
        )
        extra_log_columns_dict = [
            row.asDict() for row in extra_log_columns_df.select("*").collect()
        ]

        event_time_schema = StructType(
            [
                StructField("event_time", TimestampType(), True),
            ]
        )
        event_time_data = [
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
        ]
        event_time_df = spark_engine._spark_session.createDataFrame(
            event_time_data, event_time_schema
        )
        event_time_dict = [row.asDict() for row in event_time_df.select("*").collect()]

        request_id_schema = StructType(
            [
                StructField("request_id", StringType(), True),
            ]
        )
        request_id_data = [
            ("request_1_1",),
            ("request_2_2",),
            ("request_3_3",),
        ]
        request_id_df = spark_engine._spark_session.createDataFrame(
            request_id_data, request_id_schema
        )
        request_id_dict = [row.asDict() for row in request_id_df.select("*").collect()]

        request_parameters_schema = StructType(
            [
                StructField("rp_1", IntegerType(), True),
                StructField("rp_2", IntegerType(), True),
            ]
        )
        request_parameters_data = [
            (100, 200),
            (200, 300),
            (300, 400),
        ]

        request_parameters_df = spark_engine._spark_session.createDataFrame(
            request_parameters_data, request_parameters_schema
        )
        request_parameters_dict = [
            row.asDict() for row in request_parameters_df.select("*").collect()
        ]

        # Specify column names for each type of data
        args = TestSpark.get_logging_arguments(
            logging_data=spark_df_dict,
            untransformed_features=untransformed_feature_dict,
            transformed_features=transformed_feature_dict,
            predictions=predictions_dict,
            serving_keys=serving_keys_dict,
            helper_columns=inference_helper_dict,
            extra_logging_features=extra_log_columns_dict,
            event_time=event_time_dict,
            request_id=request_id_dict,
            request_parameters=request_parameters_dict,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                extra_log_columns_df=extra_log_columns_df,
                event_time_df=event_time_df,
                request_id_df=request_id_df,
                request_parameters_df=request_parameters_df,
                untransformed_feature_df=untransformed_feature_df,
                transformed_feature_df=transformed_feature_df,
                predictions_df=predictions_df,
                serving_keys_df=serving_keys_df,
                inference_helper_df=inference_helper_df,
                logging_data=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_get_feature_logging_df_logging_data_override_list(
        self, mocker, caplog, logging_features, logging_test_dataframe, spark_engine
    ):
        # Prepare
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")

        logging_features, meta_data_logging_columns, column_names = logging_features
        logging_feature_group_features = meta_data_logging_columns + logging_features

        spark_df = logging_test_dataframe.select("*")

        untransformed_feature_data = [
            (
                100.25,
                105.0,
                10100,
            ),
            (
                100.75,
                102.2,
                10200,
            ),
            (
                101.1,
                107.7,
                10300,
            ),
        ]
        untransformed_feature_schema = StructType(
            [
                StructField("feature_1", DoubleType(), True),
                StructField("feature_2", DoubleType(), True),
                StructField("feature_3", IntegerType(), True),
            ]
        )
        untransformed_feature_df = spark_engine._spark_session.createDataFrame(
            untransformed_feature_data, untransformed_feature_schema
        )
        untransformed_features_list = [
            list(row) for row in untransformed_feature_df.select("*").collect()
        ]

        transformed_features_schema = StructType(
            [
                StructField("feature_1", DoubleType(), True),
                StructField("feature_2", DoubleType(), True),
                StructField("min_max_scaler_feature_3", DoubleType(), True),
            ]
        )
        transformed_features_data = [
            (
                100.25,
                105.0,
                10100.0,
            ),
            (
                100.75,
                102.2,
                100.75,
            ),
            (
                101.1,
                107.7,
                100.25,
            ),
        ]
        transformed_feature_df = spark_engine._spark_session.createDataFrame(
            transformed_features_data, transformed_features_schema
        )
        transformed_features_list = [
            list(row) for row in transformed_feature_df.select("*").collect()
        ]

        predictions_schema = StructType(
            [
                StructField("label", StringType(), True),
            ]
        )
        predictions_data = [
            ("X",),
            ("Y",),
            ("Z",),
        ]
        predictions_df = spark_engine._spark_session.createDataFrame(
            predictions_data, predictions_schema
        )
        predictions_list = [list(row) for row in predictions_df.select("*").collect()]

        serving_keys_schema = StructType(
            [
                StructField("primary_key", IntegerType(), True),
            ]
        )
        serving_keys_data = [
            (100,),
            (200,),
            (300,),
        ]
        serving_keys_df = spark_engine._spark_session.createDataFrame(
            serving_keys_data, serving_keys_schema
        )
        serving_keys_list = [list(row) for row in serving_keys_df.select("*").collect()]

        inference_helper_schema = StructType(
            [
                StructField("inference_helper_1", DoubleType(), True),
            ]
        )
        inference_helper_data = [
            (10.1,),
            (20.0,),
            (30.0,),
        ]
        inference_helper_df = spark_engine._spark_session.createDataFrame(
            inference_helper_data, inference_helper_schema
        )
        inference_helper_list = [
            list(row) for row in inference_helper_df.select("*").collect()
        ]

        extra_log_columns_schema = StructType(
            [
                StructField("extra_1", StringType(), True),
                StructField("extra_2", IntegerType(), True),
            ]
        )
        extra_log_columns_data = [
            ("extra_1_1_value", 11),
            ("extra_2_2_value", 22),
            ("extra_3_3_value", 33),
        ]
        extra_log_columns_df = spark_engine._spark_session.createDataFrame(
            extra_log_columns_data, extra_log_columns_schema
        )
        extra_log_columns_list = [
            list(row) for row in extra_log_columns_df.select("*").collect()
        ]

        event_time_schema = StructType(
            [
                StructField("event_time", TimestampType(), True),
            ]
        )
        event_time_data = [
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
            (datetime.datetime(2021, 1, 1, 12, 0, 0),),
        ]
        event_time_df = spark_engine._spark_session.createDataFrame(
            event_time_data, event_time_schema
        )
        event_time_list = [list(row) for row in event_time_df.select("*").collect()]

        request_id_schema = StructType(
            [
                StructField("request_id", StringType(), True),
            ]
        )
        request_id_data = [
            ("request_1_1",),
            ("request_2_2",),
            ("request_3_3",),
        ]
        request_id_df = spark_engine._spark_session.createDataFrame(
            request_id_data, request_id_schema
        )
        request_id_list = [list(row) for row in request_id_df.select("*").collect()]

        request_parameters_schema = StructType(
            [
                StructField("rp_1", IntegerType(), True),
                StructField("rp_2", IntegerType(), True),
            ]
        )
        request_parameters_data = [
            (100, 200),
            (200, 300),
            (300, 400),
        ]

        request_parameters_df = spark_engine._spark_session.createDataFrame(
            request_parameters_data, request_parameters_schema
        )
        request_parameters_list = [
            list(row) for row in request_parameters_df.select("*").collect()
        ]

        # Specify column names for each type of data
        args = TestSpark.get_logging_arguments(
            logging_data=spark_df,
            untransformed_features=untransformed_features_list,
            transformed_features=transformed_features_list,
            predictions=predictions_list,
            serving_keys=serving_keys_list,
            helper_columns=inference_helper_list,
            extra_logging_features=extra_log_columns_list,
            event_time=event_time_list,
            request_id=request_id_list,
            request_parameters=request_parameters_list,
            logging_feature_group_features=logging_feature_group_features,
            column_names=column_names,
        )
        # Act
        logging_dataframe, additional_logging_features, missing_logging_features = (
            spark_engine._get_feature_logging_df(**args)
        )

        # Assert
        logging_feature_names = [feature.name for feature in logging_features]
        expected_dataframe, expected_columns, additional_features, missing_features = (
            TestSpark.get_expected_logging_df(
                extra_log_columns_df=extra_log_columns_df,
                event_time_df=event_time_df,
                request_id_df=request_id_df,
                request_parameters_df=request_parameters_df,
                untransformed_feature_df=untransformed_feature_df,
                transformed_feature_df=transformed_feature_df,
                predictions_df=predictions_df,
                serving_keys_df=serving_keys_df,
                inference_helper_df=inference_helper_df,
                logging_data=spark_df,
                logging_feature_group_features=logging_feature_group_features,
                spark_engine=spark_engine,
                column_names=column_names,
                metadata_logging_columns=meta_data_logging_columns,
            )
        )
        assert logging_dataframe.columns == expected_columns
        assert logging_dataframe.count() == 3
        assert logging_dataframe.columns == expected_columns
        assert (
            logging_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
            == expected_dataframe.sort("primary_key")
            .select(*logging_feature_names)
            .collect()
        )

    def test_extract_logging_metadata_all_columns_and_drop_none(
        self, mocker, spark_engine, logging_test_dataframe
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=["primary_key"],
            event_time="event_time",
            partition_key=[],
            features=[
                feature.Feature("primary_key", primary=True, type="bigint"),
                feature.Feature("event_time", type="timestamp"),
                feature.Feature("feature_1", type="float"),
                feature.Feature("feature_2", type="float"),
                feature.Feature("inference_helper_1", type="float"),
            ],
            id=11,
            stream=False,
            featurestore_name="test_fs",
        )

        query = fg.select_all()

        fv = feature_view.FeatureView(
            name="fv_name",
            query=query,
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["inference_helper_1"],
            labels=["label"],
        )

        fv.schema = [
            TrainingDatasetFeature(name="primary_key", type="bigint", label=False),
            TrainingDatasetFeature(name="event_time", type="timestamp", label=False),
            TrainingDatasetFeature(name="feature_1", type="float", label=False),
            TrainingDatasetFeature(name="feature_2", type="float", label=False),
            TrainingDatasetFeature(name="label", type="string", label=False),
            TrainingDatasetFeature(
                name="inference_helper_1", type="float", label=False
            ),
        ]

        fv._serving_keys = [
            ServingKey(feature_name="primary_key", join_index=0, feature_group=fg)
        ]

        untransformed_spark_df = logging_test_dataframe.select(
            "primary_key", "event_time", "feature_1", "feature_2", "inference_helper_1"
        )
        transformed_spark_df = logging_test_dataframe.select(
            "primary_key",
            "event_time",
            "min_max_scaler_feature_3",
            "inference_helper_1",
        )

        request_parameters_spark_df = logging_test_dataframe.select("rp_1", "rp_2")

        # Act
        untransformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=False,
            inference_helpers=True,
            event_time=True,
            primary_key=True,
            request_parameters=request_parameters_spark_df,
        )

        transformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=True,
            inference_helpers=True,
            event_time=True,
            primary_key=True,
            request_parameters=request_parameters_spark_df,
        )

        # Check the column in the returned dataframe are as expected.
        assert untransformed_result.columns == [
            "primary_key",
            "event_time",
            "feature_1",
            "feature_2",
            "inference_helper_1",
        ]
        assert transformed_result.columns == [
            "primary_key",
            "event_time",
            "min_max_scaler_feature_3",
            "inference_helper_1",
        ]

        # Check if the metadata is correctly attached to the returned dataframe.
        for result in [untransformed_result, transformed_result]:
            assert hasattr(result, "hopsworks_logging_metadata")
            assert (
                result.hopsworks_logging_metadata.untransformed_features.columns
                == untransformed_spark_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.untransformed_features.collect()
                == untransformed_spark_df.collect()
            )
            assert (
                result.hopsworks_logging_metadata.transformed_features.columns
                == transformed_spark_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.transformed_features.collect()
                == transformed_spark_df.collect()
            )
            assert result.hopsworks_logging_metadata.event_time.columns == [
                "event_time"
            ]
            assert (
                result.hopsworks_logging_metadata.event_time.collect()
                == untransformed_spark_df.select("event_time").collect()
            )
            assert result.hopsworks_logging_metadata.serving_keys.columns == [
                "primary_key"
            ]
            assert (
                result.hopsworks_logging_metadata.serving_keys.collect()
                == untransformed_spark_df.select("primary_key").collect()
            )
            assert result.hopsworks_logging_metadata.inference_helper.columns == [
                "inference_helper_1"
            ]
            assert (
                result.hopsworks_logging_metadata.inference_helper.collect()
                == untransformed_spark_df.select("inference_helper_1").collect()
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.columns
                == request_parameters_spark_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.collect()
                == request_parameters_spark_df.collect()
            )

    def test_extract_logging_metadata_all_columns_and_drop_all(
        self, mocker, spark_engine, logging_test_dataframe
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=["primary_key"],
            event_time="event_time",
            partition_key=[],
            features=[
                feature.Feature("primary_key", primary=True, type="bigint"),
                feature.Feature("event_time", type="timestamp"),
                feature.Feature("feature_1", type="float"),
                feature.Feature("feature_2", type="float"),
                feature.Feature("inference_helper_1", type="float"),
            ],
            id=11,
            stream=False,
            featurestore_name="test_fs",
        )

        query = fg.select_all()

        fv = feature_view.FeatureView(
            name="fv_name",
            query=query,
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["inference_helper_1"],
            labels=["label"],
        )

        fv.schema = [
            TrainingDatasetFeature(name="primary_key", type="bigint", label=False),
            TrainingDatasetFeature(name="event_time", type="timestamp", label=False),
            TrainingDatasetFeature(name="feature_1", type="float", label=False),
            TrainingDatasetFeature(name="feature_2", type="float", label=False),
            TrainingDatasetFeature(name="label", type="string", label=False),
            TrainingDatasetFeature(
                name="inference_helper_1", type="float", label=False
            ),
        ]

        fv._serving_keys = [
            ServingKey(feature_name="primary_key", join_index=0, feature_group=fg)
        ]

        untransformed_spark_df = logging_test_dataframe.select(
            "primary_key", "event_time", "feature_1", "feature_2", "inference_helper_1"
        )
        transformed_spark_df = logging_test_dataframe.select(
            "primary_key",
            "event_time",
            "min_max_scaler_feature_3",
            "inference_helper_1",
        )
        request_parameters_spark_df = logging_test_dataframe.select("rp_1", "rp_2")

        # Act
        untransformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=False,
            inference_helpers=False,
            event_time=False,
            primary_key=False,
            request_parameters=request_parameters_spark_df,
        )

        transformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=True,
            inference_helpers=False,
            event_time=False,
            primary_key=False,
            request_parameters=request_parameters_spark_df,
        )

        # Check if the column in the returned dataframe are as expected.
        assert untransformed_result.columns == ["feature_1", "feature_2"]
        assert transformed_result.columns == [
            "min_max_scaler_feature_3",
        ]

        # Check if the metadata is correctly attached to the returned dataframe.
        for result in [untransformed_result, transformed_result]:
            assert hasattr(result, "hopsworks_logging_metadata")
            assert result.hopsworks_logging_metadata.untransformed_features.columns == [
                "feature_1",
                "feature_2",
            ]
            assert (
                result.hopsworks_logging_metadata.untransformed_features.collect()
                == untransformed_spark_df.select("feature_1", "feature_2").collect()
            )
            assert result.hopsworks_logging_metadata.transformed_features.columns == [
                "min_max_scaler_feature_3",
            ]
            assert (
                result.hopsworks_logging_metadata.transformed_features.collect()
                == transformed_spark_df.select("min_max_scaler_feature_3").collect()
            )
            assert result.hopsworks_logging_metadata.event_time.columns == [
                "event_time"
            ]
            assert (
                result.hopsworks_logging_metadata.event_time.collect()
                == untransformed_spark_df.select("event_time").collect()
            )
            assert result.hopsworks_logging_metadata.serving_keys.columns == [
                "primary_key"
            ]
            assert (
                result.hopsworks_logging_metadata.serving_keys.collect()
                == untransformed_spark_df.select("primary_key").collect()
            )
            assert result.hopsworks_logging_metadata.inference_helper.columns == [
                "inference_helper_1"
            ]
            assert (
                result.hopsworks_logging_metadata.inference_helper.collect()
                == untransformed_spark_df.select("inference_helper_1").collect()
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.columns
                == request_parameters_spark_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.collect()
                == request_parameters_spark_df.collect()
            )

    def test_extract_logging_metadata_all_columns_and_drop_none_fully_qualified_names(
        self, mocker, spark_engine, logging_test_dataframe
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=["primary_key"],
            event_time="event_time",
            partition_key=[],
            features=[
                feature.Feature("primary_key", primary=True, type="bigint"),
                feature.Feature("event_time", type="timestamp"),
                feature.Feature("feature_1", type="float"),
                feature.Feature("feature_2", type="float"),
                feature.Feature("inference_helper_1", type="float"),
            ],
            id=11,
            stream=False,
            featurestore_name="test_fs",
        )

        query = fg.select_features()

        fv = feature_view.FeatureView(
            name="fv_name",
            query=query,
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["inference_helper_1"],
            labels=["label"],
        )

        # Since only features are selected, the primary key and event time are not included in the schema.
        # They would be read as fully qualified names from the feature view if required.
        fv.schema = [
            TrainingDatasetFeature(name="feature_1", type="float", label=False),
            TrainingDatasetFeature(name="feature_2", type="float", label=False),
            TrainingDatasetFeature(name="label", type="string", label=False),
            TrainingDatasetFeature(
                name="inference_helper_1", type="float", label=False
            ),
        ]

        fv._serving_keys = [
            ServingKey(feature_name="primary_key", join_index=0, feature_group=fg)
        ]

        # Dataframes read has the fully qualified names for the primary key and event time.
        # The fully qualified name is constructed as <feature_store_name>_<_feature_group_name>_<feature_group_version>_<feature_name>
        untransformed_spark_df = (
            logging_test_dataframe.select(
                "primary_key",
                "event_time",
                "feature_1",
                "feature_2",
                "inference_helper_1",
            )
            .withColumnRenamed("primary_key", "test_fs_test1_1_primary_key")
            .withColumnRenamed("event_time", "test_fs_test1_1_event_time")
        )
        transformed_spark_df = (
            logging_test_dataframe.select(
                "primary_key",
                "event_time",
                "min_max_scaler_feature_3",
                "inference_helper_1",
            )
            .withColumnRenamed("primary_key", "test_fs_test1_1_primary_key")
            .withColumnRenamed("event_time", "test_fs_test1_1_event_time")
        )
        request_parameters_spark_df = logging_test_dataframe.select("rp_1", "rp_2")

        # Act
        untransformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=False,
            inference_helpers=True,
            event_time=True,
            primary_key=True,
            request_parameters=request_parameters_spark_df,
        )

        transformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=True,
            inference_helpers=True,
            event_time=True,
            primary_key=True,
            request_parameters=request_parameters_spark_df,
        )

        # Assert

        # Check the column in the returned dataframe are as expected.
        assert untransformed_result.columns == [
            "test_fs_test1_1_primary_key",
            "test_fs_test1_1_event_time",
            "feature_1",
            "feature_2",
            "inference_helper_1",
        ]
        assert transformed_result.columns == [
            "test_fs_test1_1_primary_key",
            "test_fs_test1_1_event_time",
            "min_max_scaler_feature_3",
            "inference_helper_1",
        ]

        batch_data_df = untransformed_spark_df.withColumnRenamed(
            "test_fs_test1_1_primary_key", "primary_key"
        ).withColumnRenamed("test_fs_test1_1_event_time", "event_time")

        # Check if the metadata is correctly attached to the returned dataframe.
        for result in [untransformed_result, transformed_result]:
            assert hasattr(result, "hopsworks_logging_metadata")
            assert (
                result.hopsworks_logging_metadata.untransformed_features.columns
                == untransformed_result.columns
            )
            assert (
                result.hopsworks_logging_metadata.untransformed_features.collect()
                == untransformed_result.collect()
            )
            assert (
                result.hopsworks_logging_metadata.transformed_features.columns
                == transformed_spark_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.transformed_features.collect()
                == transformed_spark_df.collect()
            )
            assert result.hopsworks_logging_metadata.event_time.columns == [
                "event_time"
            ]
            assert (
                result.hopsworks_logging_metadata.event_time.collect()
                == batch_data_df.select("event_time").collect()
            )
            assert result.hopsworks_logging_metadata.serving_keys.columns == [
                "primary_key"
            ]
            assert (
                result.hopsworks_logging_metadata.serving_keys.collect()
                == batch_data_df.select("primary_key").collect()
            )
            assert result.hopsworks_logging_metadata.inference_helper.columns == [
                "inference_helper_1"
            ]
            assert (
                result.hopsworks_logging_metadata.inference_helper.collect()
                == batch_data_df.select("inference_helper_1").collect()
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.columns
                == request_parameters_spark_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.collect()
                == request_parameters_spark_df.collect()
            )

    def test_extract_logging_metadata_all_columns_and_drop_all_fully_qualified_names(
        self, mocker, spark_engine, logging_test_dataframe
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fg = feature_group.FeatureGroup(
            name="test1",
            version=1,
            featurestore_id=99,
            primary_key=["primary_key"],
            event_time="event_time",
            partition_key=[],
            features=[
                feature.Feature("primary_key", primary=True, type="bigint"),
                feature.Feature("event_time", type="timestamp"),
                feature.Feature("feature_1", type="float"),
                feature.Feature("feature_2", type="float"),
                feature.Feature("inference_helper_1", type="float"),
            ],
            id=11,
            stream=False,
            featurestore_name="test_fs",
        )

        query = fg.select_features()

        fv = feature_view.FeatureView(
            name="fv_name",
            query=query,
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["inference_helper_1"],
            labels=["label"],
        )

        # Since only features are selected, the primary key and event time are not included in the schema.
        # They would be read as fully qualified names from the feature view if required.
        fv.schema = [
            TrainingDatasetFeature(name="feature_1", type="float", label=False),
            TrainingDatasetFeature(name="feature_2", type="float", label=False),
            TrainingDatasetFeature(name="label", type="string", label=False),
            TrainingDatasetFeature(
                name="inference_helper_1", type="float", label=False
            ),
        ]

        fv._serving_keys = [
            ServingKey(feature_name="primary_key", join_index=0, feature_group=fg)
        ]

        # Dataframes read has the fully qualified names for the primary key and event time.
        # The fully qualified name is constructed as <feature_store_name>_<_feature_group_name>_<feature_group_version>_<feature_name>
        untransformed_spark_df = (
            logging_test_dataframe.select(
                "primary_key",
                "event_time",
                "feature_1",
                "feature_2",
                "inference_helper_1",
            )
            .withColumnRenamed("primary_key", "test_fs_test1_1_primary_key")
            .withColumnRenamed("event_time", "test_fs_test1_1_event_time")
        )
        transformed_spark_df = (
            logging_test_dataframe.select(
                "primary_key",
                "event_time",
                "min_max_scaler_feature_3",
                "inference_helper_1",
            )
            .withColumnRenamed("primary_key", "test_fs_test1_1_primary_key")
            .withColumnRenamed("event_time", "test_fs_test1_1_event_time")
        )
        request_parameters_spark_df = logging_test_dataframe.select("rp_1", "rp_2")

        # Act
        untransformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=False,
            inference_helpers=False,
            event_time=False,
            primary_key=False,
            request_parameters=request_parameters_spark_df,
        )

        transformed_result = spark_engine._extract_logging_metadata(
            untransformed_features=untransformed_spark_df,
            transformed_features=transformed_spark_df,
            feature_view=fv,
            transformed=True,
            inference_helpers=False,
            event_time=False,
            primary_key=False,
            request_parameters=request_parameters_spark_df,
        )

        # Assert
        assert untransformed_result.columns == ["feature_1", "feature_2"]
        assert transformed_result.columns == [
            "min_max_scaler_feature_3",
        ]

        expected_untransformed_df = untransformed_spark_df.drop(
            *[
                "test_fs_test1_1_primary_key",
                "test_fs_test1_1_event_time",
                "inference_helper_1",
            ]
        )

        expected_transformed_df = transformed_spark_df.drop(
            *[
                "test_fs_test1_1_primary_key",
                "test_fs_test1_1_event_time",
                "inference_helper_1",
            ]
        )

        # Check if the metadata is correctly attached to the returned dataframe.
        for result in [untransformed_result, transformed_result]:
            assert hasattr(result, "hopsworks_logging_metadata")
            assert (
                result.hopsworks_logging_metadata.untransformed_features.columns
                == expected_untransformed_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.untransformed_features.collect()
                == expected_untransformed_df.collect()
            )
            assert (
                result.hopsworks_logging_metadata.transformed_features.columns
                == expected_transformed_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.transformed_features.collect()
                == expected_transformed_df.collect()
            )
            assert result.hopsworks_logging_metadata.event_time.columns == [
                "event_time"
            ]
            assert (
                result.hopsworks_logging_metadata.event_time.collect()
                == untransformed_spark_df.select("test_fs_test1_1_event_time").collect()
            )
            assert result.hopsworks_logging_metadata.serving_keys.columns == [
                "primary_key"
            ]
            assert (
                result.hopsworks_logging_metadata.serving_keys.collect()
                == untransformed_spark_df.select(
                    "test_fs_test1_1_primary_key"
                ).collect()
            )
            assert result.hopsworks_logging_metadata.inference_helper.columns == [
                "inference_helper_1"
            ]
            assert (
                result.hopsworks_logging_metadata.inference_helper.collect()
                == untransformed_spark_df.select("inference_helper_1").collect()
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.columns
                == request_parameters_spark_df.columns
            )
            assert (
                result.hopsworks_logging_metadata.request_parameters.collect()
                == request_parameters_spark_df.collect()
            )

    class TestFilterOnlineDataframe:
        @pytest.fixture(autouse=True)
        def patch_engine_type(self, mocker):
            mocker.patch("hsfs.engine._get_type", return_value="spark")
            mocker.patch(
                "hsfs.feature_group.FeatureGroup._has_deltalake", return_value=True
            )

        @pytest.fixture(autouse=True)
        def spark_engine(self):
            engine = spark.Engine()
            engine._spark_session.conf.set("spark.sql.shuffle.partitions", "1")
            return engine

        def _make_fg(self, primary_key, event_time=None, ttl=None, ttl_enabled=None):
            return feature_group.FeatureGroup(
                name="test",
                version=1,
                featurestore_id=1,
                primary_key=primary_key,
                partition_key=[],
                event_time=event_time,
                ttl=ttl,
                ttl_enabled=ttl_enabled,
            )

        def _make_df(self, spark_engine, data, schema):
            return spark_engine._spark_session.createDataFrame(data, schema=schema)

        def test_no_event_time_no_duplicates_returns_all_rows(self, spark_engine):
            # Arrange
            fg = self._make_fg(primary_key=["id"])
            schema = StructType(
                [StructField("id", IntegerType()), StructField("val", StringType())]
            )
            df = self._make_df(spark_engine, [(1, "a"), (2, "b")], schema)

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 2

        def test_no_event_time_deduplicates_by_last_row_per_primary_key(
            self, spark_engine
        ):
            # Arrange: two rows for the same primary key — last one should win
            fg = self._make_fg(primary_key=["id"])
            schema = StructType(
                [StructField("id", IntegerType()), StructField("val", StringType())]
            )
            df = self._make_df(spark_engine, [(1, "a"), (1, "b"), (2, "c")], schema)

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 2
            ids = {r["id"] for r in result.collect()}
            assert ids == {1, 2}

        def test_event_time_keeps_latest_per_primary_key(self, spark_engine):
            # Arrange: two rows for id=1 with different event times — only newer survives
            fg = self._make_fg(primary_key=["id"], event_time="ts")
            schema = StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("val", StringType()),
                    StructField("ts", TimestampType()),
                ]
            )
            older = datetime.datetime(2024, 1, 1)
            newer = datetime.datetime(2024, 6, 1)
            df = self._make_df(
                spark_engine,
                [(1, "old", older), (1, "new", newer), (2, "only", older)],
                schema,
            )

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 2
            row = next(r for r in result.collect() if r["id"] == 1)
            assert row["val"] == "new"

        def test_event_time_out_of_order_batch_picks_max(self, spark_engine):
            # Arrange: older record appears after newer in the dataframe
            fg = self._make_fg(primary_key=["id"], event_time="ts")
            schema = StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("val", StringType()),
                    StructField("ts", TimestampType()),
                ]
            )
            newer = datetime.datetime(2024, 6, 1)
            older = datetime.datetime(2024, 1, 1)
            df = self._make_df(
                spark_engine,
                [(1, "new", newer), (1, "old", older)],
                schema,
            )

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 1
            assert result.collect()[0]["val"] == "new"

        def test_ttl_filters_expired_rows(self, spark_engine):
            # Arrange: one row with a very old timestamp (expired), one with now
            fg = self._make_fg(
                primary_key=["id"], event_time="ts", ttl=3600, ttl_enabled=True
            )
            schema = StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("val", StringType()),
                    StructField("ts", TimestampType()),
                ]
            )
            expired = datetime.datetime(2000, 1, 1)
            fresh = datetime.datetime.now()
            df = self._make_df(
                spark_engine,
                [(1, "expired", expired), (2, "fresh", fresh)],
                schema,
            )

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 1
            assert result.collect()[0]["val"] == "fresh"

        def test_ttl_keeps_all_rows_when_none_expired(self, spark_engine):
            # Arrange: all rows are fresh
            fg = self._make_fg(
                primary_key=["id"], event_time="ts", ttl=3600, ttl_enabled=True
            )
            schema = StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("val", StringType()),
                    StructField("ts", TimestampType()),
                ]
            )
            fresh = datetime.datetime.now()
            df = self._make_df(spark_engine, [(1, "a", fresh), (2, "b", fresh)], schema)

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 2

        def test_ttl_disabled_falls_back_to_dedup_by_event_time(self, spark_engine):
            # Arrange: ttl_enabled=False — should deduplicate by event time instead
            fg = self._make_fg(
                primary_key=["id"], event_time="ts", ttl=3600, ttl_enabled=False
            )
            schema = StructType(
                [
                    StructField("id", IntegerType()),
                    StructField("val", StringType()),
                    StructField("ts", TimestampType()),
                ]
            )
            older = datetime.datetime(2024, 1, 1)
            newer = datetime.datetime(2024, 6, 1)
            df = self._make_df(
                spark_engine,
                [(1, "old", older), (1, "new", newer)],
                schema,
            )

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 1
            assert result.collect()[0]["val"] == "new"

        def test_composite_primary_key(self, spark_engine):
            # Arrange: primary key is (user_id, item_id) — two entries for same pair
            fg = self._make_fg(primary_key=["user_id", "item_id"], event_time="ts")
            schema = StructType(
                [
                    StructField("user_id", IntegerType()),
                    StructField("item_id", IntegerType()),
                    StructField("val", StringType()),
                    StructField("ts", TimestampType()),
                ]
            )
            older = datetime.datetime(2024, 1, 1)
            newer = datetime.datetime(2024, 6, 1)
            df = self._make_df(
                spark_engine,
                [
                    (1, 10, "old", older),
                    (1, 10, "new", newer),
                    (1, 20, "only", older),
                ],
                schema,
            )

            # Act
            result = spark_engine._filter_online_dataframe(fg, df)

            # Assert
            assert result.count() == 2
            row = next(
                r for r in result.collect() if r["user_id"] == 1 and r["item_id"] == 10
            )
            assert row["val"] == "new"


class TestSparkConnectMode:
    """Tests for Spark Connect compatibility guards."""

    @staticmethod
    def _make_connect_engine():
        """Create a spark.Engine instance configured for Connect mode."""
        engine = spark.Engine.__new__(spark.Engine)
        engine._spark_session = MagicMock()
        engine._spark_context = None
        engine._jvm = None
        engine._is_connect = True
        engine._metrics = None
        engine._dataset_api = MagicMock()
        return engine

    def test_set_job_group_noop_in_connect(self):
        engine = self._make_connect_engine()
        # Should not raise even though sparkContext is None
        engine._set_job_group("group1", "description")

    def test_set_hadoop_conf_uses_spark_conf(self):
        engine = self._make_connect_engine()
        engine._set_hadoop_conf("fs.s3a.access.key", "my-key")
        engine._spark_session.conf.set.assert_called_once_with(
            "spark.hadoop.fs.s3a.access.key", "my-key"
        )

    def test_set_hadoop_conf_classic_mode(self):
        engine = spark.Engine.__new__(spark.Engine)
        engine._spark_session = MagicMock()
        engine._spark_context = MagicMock()
        engine._jvm = MagicMock()
        engine._is_connect = False
        engine._set_hadoop_conf("fs.s3a.access.key", "my-key")
        engine._spark_context._jsc.hadoopConfiguration().set.assert_called_once_with(
            "fs.s3a.access.key", "my-key"
        )

    def test_unset_hadoop_conf_connect(self):
        engine = self._make_connect_engine()
        engine._unset_hadoop_conf("fs.gs.encryption.algorithm")
        engine._spark_session.conf.unset.assert_called_once_with(
            "spark.hadoop.fs.gs.encryption.algorithm"
        )

    def test_create_empty_df(self):
        engine = self._make_connect_engine()
        mock_streaming_df = MagicMock()
        mock_streaming_df.schema = StructType([StructField("col1", StringType())])
        engine._create_empty_df(mock_streaming_df)
        engine._spark_session.createDataFrame.assert_called_once_with(
            [], mock_streaming_df.schema
        )

    def test_save_offline_dataframe_blocks_hudi(self):
        engine = self._make_connect_engine()
        fg = MagicMock()
        fg.time_travel_format = "HUDI"
        df = MagicMock()

        with pytest.raises(exceptions.FeatureStoreException, match="Hudi"):
            engine._save_offline_dataframe(fg, df, "upsert", {})

    def test_convert_to_default_dataframe_blocks_rdd(self):
        from pyspark.rdd import RDD

        engine = self._make_connect_engine()
        mock_rdd = MagicMock(spec=RDD)

        with pytest.raises(
            exceptions.FeatureStoreException, match="RDD input is not supported"
        ):
            engine._convert_to_default_dataframe(mock_rdd)

    def test_add_file_skips_spark_context(self, tmp_path):
        from unittest.mock import patch as mock_patch

        engine = self._make_connect_engine()

        with mock_patch("hsfs.engine.spark.client") as mock_client:
            mock_client._is_external.return_value = False
            mock_response = MagicMock()
            mock_response.content = b"file-content"
            engine._dataset_api.read_content.return_value = mock_response

            with (
                mock_patch("hsfs.engine.spark.util") as mock_util,
                mock_patch("builtins.open", mock_open()),
            ):
                mock_util._get_dataset_type.return_value = "DATASET"
                result = engine._add_file("hdfs:///path/to/file.jks", distribute=True)

        # Should not have called sparkContext.addFile
        assert engine._spark_context is None
        assert result.endswith("file.jks")

    def test_create_spark_session_connect_skips_hive(self):
        from unittest.mock import patch as mock_patch

        with (
            mock_patch("hsfs.engine.spark._is_spark_connect_env", return_value=True),
            mock_patch("hsfs.engine.spark.SparkSession") as mock_spark,
        ):
            engine = self._make_connect_engine()
            engine._create_spark_session()
            mock_spark.builder.getOrCreate.assert_called_once()
            mock_spark.builder.enableHiveSupport.assert_not_called()

    def test_create_spark_session_classic_enables_hive(self):
        from unittest.mock import patch as mock_patch

        with (
            mock_patch("hsfs.engine.spark._is_spark_connect_env", return_value=False),
            mock_patch("hsfs.engine.spark.SparkSession") as mock_spark,
        ):
            engine = self._make_connect_engine()
            engine._create_spark_session()
            mock_spark.builder.enableHiveSupport.assert_called_once()

    def test_profile_connect_forwards_kll_and_histogram_bins(self):
        # In Spark Connect mode profiling falls back to the pandas profiler.
        # The kll and histogram_bins options must be forwarded so Connect
        # produces the same statistics as classic Spark.
        from unittest.mock import patch as mock_patch

        engine = self._make_connect_engine()
        with mock_patch(
            "hsfs.engine.python.Engine._profile", return_value="{}"
        ) as mock_profile:
            engine._profile(
                MagicMock(),
                relevant_columns=["amount"],
                correlations=False,
                histograms=False,
                exact_uniqueness=True,
                kll=True,
                histogram_bins=12,
            )

        # Signature: profile(pdf, relevant_columns, correlations, histograms,
        # exact_uniqueness, kll, histogram_bins) — assert the last two reach it.
        args = mock_profile.call_args.args
        assert args[-2] is True  # kll
        assert args[-1] == 12  # histogram_bins
