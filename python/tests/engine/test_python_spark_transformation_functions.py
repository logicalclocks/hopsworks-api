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

import datetime
import os
import statistics

import pandas as pd
import pytest
import tzlocal
from hsfs import (
    engine,
    training_dataset,
    training_dataset_feature,
    transformation_function,
)
from hsfs.client.exceptions import FeatureStoreException
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python, spark
from hsfs.hopsworks_udf import HopsworksUdf, udf
from hsfs.transformation_function import TransformationType
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


# TODO : Remove skipping UT in windows after Greater expectations has been upgraded to 1.0 or after it has been made optional
@pytest.mark.skipif(
    os.name == "nt"
    or tuple(int(part) for part in pd.__version__.split(".")[:2]) < (2, 2),
    reason="Skip on unsupported Spark runtime: Windows, or pandas < 2.2 for PySpark 4.1.",
)
class TestPythonSparkTransformationFunctions:
    def _create_training_dataset(self):
        f = training_dataset_feature.TrainingDatasetFeature(
            name="col_0", type=IntegerType(), index=0
        )
        f1 = training_dataset_feature.TrainingDatasetFeature(
            name="col_1", type=StringType(), index=1
        )
        f2 = training_dataset_feature.TrainingDatasetFeature(
            name="col_2", type=BooleanType(), index=1
        )
        features = [f, f1, f2]

        return training_dataset.TrainingDataset(
            name="test",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            features=features,
        )

    def _validate_on_python_engine(self, td, df, expected_df, transformation_functions):
        # Arrange
        python_engine = python.Engine()
        tf_engine = TransformationFunctionEngine(feature_store_id=99)
        engine._set_instance(engine=python_engine, engine_type="python")
        # Act
        result = tf_engine._apply_transformation_functions(
            execution_graph=TransformationExecutionDAG(transformation_functions),
            data=df,
        )
        assert list(result.columns) == list(expected_df.columns)
        for result_dtype, expected_dtype in zip(
            result.dtypes, expected_df.dtypes, strict=False
        ):
            assert str(result_dtype) == str(expected_dtype)
        pd.testing.assert_frame_equal(
            result, expected_df, check_dtype=False, check_exact=True
        )

    def _validate_on_spark_engine(
        self, td, spark_df, expected_spark_df, transformation_functions
    ):
        # Arrange
        spark_engine = spark.Engine()
        tf_engine = TransformationFunctionEngine(feature_store_id=99)
        engine._set_instance(engine=spark_engine, engine_type="spark")
        # Act
        result = tf_engine._apply_transformation_functions(
            execution_graph=TransformationExecutionDAG(transformation_functions),
            data=spark_df,
        )

        # Assert
        assert result.schema == expected_spark_df.schema
        assert result.collect() == expected_spark_df.collect()

    def test_apply_builtin_minmax_from_backend(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("min_max_scaler_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "min_max_scaler_col_0_": [0.0, 1.0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        tf_fun_source = (
            "import numpy as np\nimport pandas as pd\nfrom hsfs.transformation_statistics import TransformationStatistics\n"
            "from hsfs.hopsworks_udf import udf\n"
            'feature_statistics = TransformationStatistics("feature")\n'
            "@udf(float)\n"
            "def min_max_scaler(feature: pd.Series, statistics = feature_statistics) -> pd.Series:\n"
            "    return (feature - statistics.feature.min) / (statistics.feature.max - statistics.feature.min)"
        )
        udf_response = {
            "sourceCode": tf_fun_source,
            "outputTypes": ["double"],
            "transformationFeatures": [],
            "statisticsArgumentNames": ["feature"],
            "name": "min_max_scaler",
            "droppedArgumentNames": ["feature"],
            "executionMode": "default",
        }

        tf_fun = HopsworksUdf.from_response_json(udf_response)

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun("col_0"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        transformation_functions[0].transformation_statistics = [
            FeatureDescriptiveStatistics(feature_name="col_0", min=1, max=2)
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_builtin_minmax(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("min_max_scaler_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "min_max_scaler_col_0_": [0.0, 1.0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        from hsfs.builtin_transformations import min_max_scaler

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=min_max_scaler("col_0"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        transformation_functions[0].transformation_statistics = [
            FeatureDescriptiveStatistics(feature_name="col_0", min=1, max=2)
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_builtin_standard_scaler_from_backend(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("standard_scaler_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "standard_scaler_col_0_": [-1.0, 1.0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        tf_fun_source = (
            "import numpy as np\nimport pandas as pd\nfrom hsfs.transformation_statistics import TransformationStatistics\n"
            "from hsfs.hopsworks_udf import udf\n"
            'feature_statistics = TransformationStatistics("feature")\n'
            "@udf(float)\n"
            "def standard_scaler(feature: pd.Series, statistics = feature_statistics) -> pd.Series:\n"
            "    return (feature - statistics.feature.mean) / statistics.feature.std_dev"
        )
        udf_response = {
            "sourceCode": tf_fun_source,
            "outputTypes": ["double"],
            "transformationFeatures": [],
            "statisticsArgumentNames": ["feature"],
            "name": "standard_scaler",
            "droppedArgumentNames": ["feature"],
            "executionMode": "default",
        }

        tf_fun = HopsworksUdf.from_response_json(udf_response)

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun("col_0"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]
        mean = statistics.mean([1, 2])
        std_dev = statistics.pstdev([1, 2])
        transformation_functions[0].transformation_statistics = [
            FeatureDescriptiveStatistics(
                feature_name="col_0", mean=mean, std_dev=std_dev
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_builtin_standard_scaler(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("standard_scaler_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "standard_scaler_col_0_": [-1.0, 1.0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        from hsfs.builtin_transformations import standard_scaler

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=standard_scaler("col_0"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        mean = statistics.mean([1, 2])
        std_dev = statistics.pstdev([1, 2])
        transformation_functions[0].transformation_statistics = [
            FeatureDescriptiveStatistics(
                feature_name="col_0", mean=mean, std_dev=std_dev
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_builtin_robust_scaler_from_backend(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("robust_scaler_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "robust_scaler_col_0_": [-1.0, 0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        tf_fun_source = (
            "import numpy as np\nimport pandas as pd\nfrom hsfs.transformation_statistics import TransformationStatistics\n"
            "from hsfs.hopsworks_udf import udf\n"
            'feature_statistics = TransformationStatistics("feature")\n'
            "@udf(float)\n"
            "def robust_scaler(feature: pd.Series, statistics = feature_statistics) -> pd.Series:\n"
            "    return (feature - statistics.feature.percentiles[49]) / (statistics.feature.percentiles[74] - "
            "statistics.feature.percentiles[24])"
        )
        udf_response = {
            "sourceCode": tf_fun_source,
            "outputTypes": ["double"],
            "transformationFeatures": [],
            "statisticsArgumentNames": ["feature"],
            "name": "robust_scaler",
            "droppedArgumentNames": ["feature"],
            "executionMode": "default",
        }

        tf_fun = HopsworksUdf.from_response_json(udf_response)

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun("col_0"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]
        percentiles = [1] * 100
        percentiles[24] = 1
        percentiles[49] = 2
        percentiles[74] = 2
        transformation_functions[0].transformation_statistics = [
            FeatureDescriptiveStatistics(feature_name="col_0", percentiles=percentiles)
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_builtin_robust_scaler(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("robust_scaler_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "robust_scaler_col_0_": [-1.0, 0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        from hsfs.builtin_transformations import robust_scaler

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=robust_scaler("col_0"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        percentiles = [1] * 100
        percentiles[24] = 1
        percentiles[49] = 2
        percentiles[74] = 2
        transformation_functions[0].transformation_statistics = [
            FeatureDescriptiveStatistics(feature_name="col_0", percentiles=percentiles)
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_builtin_log_transform(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("log_transform_col_0_", DoubleType(), True),
            ]
        )
        import math as _math

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "log_transform_col_0_": [0.0, _math.log(2)],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        from hsfs.builtin_transformations import log_transform

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=log_transform("col_0"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def _nullable_category_data(self, spark_engine):
        """A nullable category column whose training statistics list the null among the unique values."""
        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2, 3],
                "col_1": ["test_2", None, "test_1"],
                "col_2": [True, False, True],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)
        statistics = [
            FeatureDescriptiveStatistics(
                feature_name="col_1",
                extended_statistics={"unique_values": ["test_2", None, "test_1"]},
            )
        ]
        return df, spark_df, statistics

    def test_apply_builtin_label_encoder_null_category(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()
        df, spark_df, statistics = self._nullable_category_data(spark_engine)

        expected_df = pd.DataFrame(
            data={
                "col_0": [1, 2, 3],
                "col_2": [True, False, True],
                "label_encoder_col_1_": pd.array([1, None, 0], dtype="Int64"),
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            [(1, True, 1), (2, False, None), (3, True, 0)],
            schema=StructType(
                [
                    StructField("col_0", IntegerType(), True),
                    StructField("col_2", BooleanType(), True),
                    StructField("label_encoder_col_1_", LongType(), True),
                ]
            ),
        )

        from hsfs.builtin_transformations import label_encoder

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=label_encoder("col_1"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]
        transformation_functions[0].transformation_statistics = statistics

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_builtin_one_hot_encoder_null_category(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()
        df, spark_df, statistics = self._nullable_category_data(spark_engine)

        # The null keeps the last column, which is always False.
        expected_df = pd.DataFrame(
            data={
                "col_0": [1, 2, 3],
                "col_2": [True, False, True],
                "one_hot_encoder_col_1_0": [False, False, True],
                "one_hot_encoder_col_1_1": [True, False, False],
                "one_hot_encoder_col_1_2": [False, False, False],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df,
            schema=StructType(
                [
                    StructField("col_0", IntegerType(), True),
                    StructField("col_2", BooleanType(), True),
                    StructField("one_hot_encoder_col_1_0", BooleanType(), True),
                    StructField("one_hot_encoder_col_1_1", BooleanType(), True),
                    StructField("one_hot_encoder_col_1_2", BooleanType(), True),
                ]
            ),
        )

        from hsfs.builtin_transformations import one_hot_encoder

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=one_hot_encoder("col_1"),
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]
        transformation_functions[0].transformation_statistics = statistics

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_int_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", LongType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [2, 3],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(int, drop=["col_0"])
        def tf_fun(col_0):
            return col_0 + 1

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_int_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", LongType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [2, 3],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(int, drop=["col_0"], mode="python")
        def tf_fun(col_0):
            return col_0 + 1

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_int_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", LongType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [2, 3],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(int, drop=["col_0"], mode="pandas")
        def tf_fun(col_0):
            return col_0 + 1

        td = self._create_training_dataset()

        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_str(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", StringType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": ["1", "2"],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", StringType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": ["11", "21"],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(str, drop="col_0")
        def tf_fun(col_0):
            return col_0 + "1"

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_str_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", StringType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": ["1", "2"],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", StringType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": ["11", "21"],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(str, drop="col_0", mode="python")
        def tf_fun(col_0):
            return col_0 + "1"

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_str_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", StringType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": ["1", "2"],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", StringType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": ["11", "21"],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(str, drop="col_0", mode="pandas")
        def tf_fun(col_0):
            return col_0 + "1"

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_double_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [2.0, 3.0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        # Arrange
        @udf(float, drop="col_0")
        def tf_fun(col_0):
            return col_0 + 1.0

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_double_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [2.0, 3.0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        # Arrange
        @udf(float, drop="col_0", mode="python")
        def tf_fun(col_0):
            return col_0 + 1.0

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_double_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1, 2],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", DoubleType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [2.0, 3.0],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        # Arrange
        @udf(float, drop="col_0", mode="pandas")
        def tf_fun(col_0):
            return col_0 + 1.0

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_no_tz_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )

        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1640995201),
                    datetime.datetime.utcfromtimestamp(1640995202),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0")
        def tf_fun(col_0):
            return pd.to_datetime(col_0 + 1, unit="s")

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_tz_utc_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1640995201),
                    datetime.datetime.utcfromtimestamp(1640995202),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0")
        def tf_fun(col_0) -> datetime.datetime:
            import datetime

            return pd.to_datetime(col_0 + 1, unit="s").dt.tz_localize(
                datetime.timezone.utc
            )

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_no_tz_python(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )

        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1640995201),
                    datetime.datetime.utcfromtimestamp(1640995202),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0", mode="pandas")
        def tf_fun(col_0):
            return pd.to_datetime(col_0 + 1, unit="s")

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_tz_utc_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1640995200)
                    + datetime.timedelta(milliseconds=1),
                    datetime.datetime.utcfromtimestamp(1640995201)
                    + datetime.timedelta(milliseconds=1),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0", mode="python")
        def tf_fun(col_0) -> datetime.datetime:
            import datetime

            return (
                datetime.datetime.utcfromtimestamp(col_0)
                + datetime.timedelta(milliseconds=1)
            ).replace(tzinfo=datetime.timezone.utc)

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_no_tz_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", TimestampType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [
                    datetime.datetime.utcfromtimestamp(1640995200),
                    datetime.datetime.utcfromtimestamp(1640995201),
                ],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )

        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1640995200)
                    + datetime.timedelta(milliseconds=1),
                    datetime.datetime.utcfromtimestamp(1640995201)
                    + datetime.timedelta(milliseconds=1),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0", mode="pandas")
        def tf_fun(col_0):
            import datetime

            return col_0 + datetime.timedelta(milliseconds=1)

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_tz_utc_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1640995201),
                    datetime.datetime.utcfromtimestamp(1640995202),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0", mode="pandas")
        def tf_fun(col_0) -> datetime.datetime:
            import datetime

            return pd.to_datetime(col_0 + 1, unit="s").dt.tz_localize(
                datetime.timezone.utc
            )

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_tz_pst_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1641024001),
                    datetime.datetime.utcfromtimestamp(1641024002),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0")
        def tf_fun(col_0) -> datetime.datetime:
            import pytz

            pdt = pytz.timezone("US/Pacific")
            return pd.to_datetime(col_0 + 1, unit="s").dt.tz_localize(pdt)

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_tz_pst_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1641024001),
                    datetime.datetime.utcfromtimestamp(1641024002),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0", mode="python")
        def tf_fun(col_0) -> datetime.datetime:
            import datetime

            import pytz

            pdt = pytz.timezone("US/Pacific")
            return pdt.localize(datetime.datetime.utcfromtimestamp(col_0 + 1))

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_tz_pst_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1641024001),
                    datetime.datetime.utcfromtimestamp(1641024002),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop="col_0", mode="pandas")
        def tf_fun(col_0) -> datetime.datetime:
            import pytz

            pdt = pytz.timezone("US/Pacific")
            return pd.to_datetime(col_0 + 1, unit="s").dt.tz_localize(pdt)

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_ts_none_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    None,
                    datetime.datetime.utcfromtimestamp(1640995202),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop=["col_0"])
        def tf_fun(col_0) -> datetime.datetime:
            return pd.Series(
                None if data == 1640995200 else pd.to_datetime(data + 1, unit="s")
                for data in col_0
            )

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_ts_none_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [None, datetime.datetime.utcfromtimestamp(1640995202)],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop=["col_0"], mode="python")
        def tf_fun(col_0) -> datetime.datetime:
            import datetime

            return (
                None
                if col_0 == 1640995200
                else datetime.datetime.utcfromtimestamp(col_0 + 1)
            )

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_datetime_ts_none_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1640995200, 1640995201],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", TimestampType(), True),
            ]
        )

        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    None,
                    datetime.datetime.utcfromtimestamp(1640995202),
                ],
            }
        )
        # _convert timestamps to current timezone
        local_tz = tzlocal.get_localzone()
        expected_df_localized = expected_df.copy(True)
        expected_df_localized["tf_fun_col_0_"] = expected_df_localized[
            "tf_fun_col_0_"
        ].dt.tz_localize(str(local_tz))
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df_localized, schema=expected_schema
        )

        # Arrange
        @udf(datetime.datetime, drop=["col_0"], mode="pandas")
        def tf_fun(col_0) -> datetime.datetime:
            return pd.Series(
                None if data == 1640995200 else pd.to_datetime(data + 1, unit="s")
                for data in col_0
            )

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(
            td, df, expected_df_localized, transformation_functions
        )
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_date_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1641045600, 1641132000],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", DateType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1641045601).date(),
                    datetime.datetime.utcfromtimestamp(1641132001).date(),
                ],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(datetime.date, drop=["col_0"])
        def tf_fun(col_0):
            return pd.to_datetime(col_0 + 1, unit="s").dt.date

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_date_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", DateType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [
                    datetime.datetime.utcfromtimestamp(1641045600).date(),
                    datetime.datetime.utcfromtimestamp(1641132000).date(),
                ],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", DateType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1641045600).date()
                    + datetime.timedelta(days=1),
                    datetime.datetime.utcfromtimestamp(1641132000).date()
                    + datetime.timedelta(days=1),
                ],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(datetime.date, drop=["col_0"], mode="python")
        def tf_fun(col_0):
            import datetime

            return col_0 + datetime.timedelta(days=1)

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_date_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        spark_engine = spark.Engine()

        schema = StructType(
            [
                StructField("col_0", IntegerType(), True),
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
            ]
        )
        df = pd.DataFrame(
            data={
                "col_0": [1641045600, 1641132000],
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
            }
        )
        spark_df = spark_engine._spark_session.createDataFrame(df, schema=schema)

        expected_schema = StructType(
            [
                StructField("col_1", StringType(), True),
                StructField("col_2", BooleanType(), True),
                StructField("tf_fun_col_0_", DateType(), True),
            ]
        )
        expected_df = pd.DataFrame(
            data={
                "col_1": ["test_1", "test_2"],
                "col_2": [True, False],
                "tf_fun_col_0_": [
                    datetime.datetime.utcfromtimestamp(1641045601).date(),
                    datetime.datetime.utcfromtimestamp(1641132001).date(),
                ],
            }
        )
        expected_spark_df = spark_engine._spark_session.createDataFrame(
            expected_df, schema=expected_schema
        )

        # Arrange
        @udf(datetime.date, drop=["col_0"], mode="pandas")
        def tf_fun(col_0):
            return pd.to_datetime(col_0 + 1, unit="s").dt.date

        td = self._create_training_dataset()
        transformation_functions = [
            transformation_function.TransformationFunction(
                hopsworks_udf=tf_fun,
                featurestore_id=99,
                transformation_type=TransformationType.MODEL_DEPENDENT,
            )
        ]

        # Assert
        self._validate_on_python_engine(td, df, expected_df, transformation_functions)
        self._validate_on_spark_engine(
            td, spark_df, expected_spark_df, transformation_functions
        )

    def test_apply_plus_one_invalid_type_default(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        # Arrange
        with pytest.raises(FeatureStoreException) as e_info:

            @udf(list, drop="a")
            def tf_fun(a):
                return a + 1

        assert (
            str(e_info.value)
            == f"Output type {list} is not supported. Please refer to the documentation to get more information on the supported types."
        )

    def test_apply_plus_one_invalid_type_pandas(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        # Arrange
        with pytest.raises(FeatureStoreException) as e_info:

            @udf(list, drop="a", mode="pandas")
            def tf_fun(a):
                return a + 1

        assert (
            str(e_info.value)
            == f"Output type {list} is not supported. Please refer to the documentation to get more information on the supported types."
        )

    def test_apply_plus_one_invalid_type_python(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        # Arrange
        with pytest.raises(FeatureStoreException) as e_info:

            @udf(list, drop="a", mode="python")
            def tf_fun(a):
                return a + 1

        assert (
            str(e_info.value)
            == f"Output type {list} is not supported. Please refer to the documentation to get more information on the supported types."
        )
