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
"""Byte and binary embeddings given as native 8-bit integer arrays are widened before their schema is inferred."""

import importlib.util
from unittest.mock import Mock

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
from hopsworks_common import util
from hopsworks_common.core.constants import HAS_POLARS
from hsfs.core.feature_group_engine import FeatureGroupEngine
from hsfs.embedding import EmbeddingIndex, SimilarityFunctionType
from hsfs.engine import python


if HAS_POLARS:
    import polars as pl

HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None
# pandas 1.x has no ArrowDtype, so its columns cannot hold Arrow lists
HAS_ARROW_DTYPE = hasattr(pd, "ArrowDtype")


def _index(data_type):
    index = EmbeddingIndex()
    similarity = (
        SimilarityFunctionType.HAMMING
        if data_type == "binary"
        else SimilarityFunctionType.L2
    )
    index.add_embedding("vector", 16, similarity, data_type=data_type)
    return index


@pytest.mark.skipif(not HAS_PYSPARK, reason="PySpark is not installed")
@pytest.mark.parametrize("data_type", ["byte", "binary"])
def test_spark_byte_arrays_are_widened(mocker, data_type):
    from hsfs.engine import spark
    from pyspark.sql.types import (
        ArrayType,
        ByteType,
        IntegerType,
        LongType,
        StructField,
        StructType,
    )

    engine = spark.Engine()
    mocker.patch("hsfs.engine._get_instance", return_value=engine)
    rows = [(1, [-128, 0, 127]), (2, [-1, 5, -7])]
    df = engine._spark_session.createDataFrame(
        rows,
        StructType(
            [
                StructField("id", LongType()),
                StructField("vector", ArrayType(ByteType())),
            ]
        ),
    )
    index = _index(data_type)

    widened = FeatureGroupEngine._widen_embedding_integer_arrays(
        Mock(embedding_index=index), df
    )

    assert widened.schema["vector"].dataType == ArrayType(IntegerType())
    assert [tuple(r) for r in widened.orderBy("id").collect()] == rows
    for time_travel_format in ("HUDI", "DELTA"):
        features = engine._parse_schema_feature_group(widened, time_travel_format)
        assert {f.name: f.type for f in features}["vector"] == "array<int>"
        util._validate_embedding_feature_type(index, features)


def test_pandas_int8_arrays_are_widened(mocker):
    engine = python.Engine()
    mocker.patch("hsfs.engine._get_instance", return_value=engine)
    df = pd.DataFrame(
        {
            "id": [1, 2],
            "vector": [
                np.array([-128, 0, 127], dtype=np.int8),
                np.array([-1, 5, -7], dtype=np.int8),
            ],
        }
    )
    index = _index("byte")

    widened = FeatureGroupEngine._widen_embedding_integer_arrays(
        Mock(embedding_index=index), df
    )

    features = engine._parse_schema_feature_group(widened)
    assert {f.name: f.type for f in features}["vector"] == "array<bigint>"
    util._validate_embedding_feature_type(index, features)
    assert widened["vector"].tolist() == [[-128, 0, 127], [-1, 5, -7]]
    # the caller's dataframe is left as it was
    assert df["vector"][0].dtype == np.int8


@pytest.mark.skipif(not HAS_POLARS, reason="Polars is not installed")
def test_polars_int8_lists_are_widened(mocker):
    engine = python.Engine()
    mocker.patch("hsfs.engine._get_instance", return_value=engine)
    df = pl.DataFrame(
        {"id": [1, 2], "vector": [[-128, 0, 127], [-1, 5, -7]]},
        schema={"id": pl.Int64, "vector": pl.List(pl.Int8)},
    )

    widened = FeatureGroupEngine._widen_embedding_integer_arrays(
        Mock(embedding_index=_index("binary")), df
    )

    assert widened.schema["vector"] == pl.List(pl.Int32)
    assert widened["vector"].to_list() == [[-128, 0, 127], [-1, 5, -7]]


@pytest.mark.skipif(not HAS_POLARS, reason="Polars is not installed")
@pytest.mark.parametrize(
    "inner, widened_inner",
    [("Int8", "Int32"), ("Int16", "Int32"), ("Int64", "Int64")],
)
def test_polars_fixed_width_arrays_become_lists_through_schema_inference(
    mocker, inner, widened_inner
):
    # A pl.Array is an Arrow fixed-size list, which schema inference refuses.
    # The Polars types are built here, so the module collects without Polars.
    dtype = pl.Array(getattr(pl, inner), 3)
    widened = pl.List(getattr(pl, widened_inner))
    engine = python.Engine()
    mocker.patch("hsfs.engine._get_instance", return_value=engine)
    df = pl.DataFrame(
        {"id": [1, 2], "vector": [[-128, 0, 127], [-1, 5, -7]]},
        schema={"id": pl.Int64, "vector": dtype},
    )
    index = _index("byte")

    widened_df = FeatureGroupEngine._widen_embedding_integer_arrays(
        Mock(embedding_index=index), df
    )

    assert widened_df.schema["vector"] == widened
    assert widened_df["vector"].to_list() == [[-128, 0, 127], [-1, 5, -7]]
    features = engine._parse_schema_feature_group(widened_df)
    assert {f.name: f.type for f in features}["vector"] in (
        "array<int>",
        "array<bigint>",
    )
    util._validate_embedding_feature_type(index, features)


@pytest.mark.skipif(not HAS_ARROW_DTYPE, reason="pandas 1.x has no ArrowDtype")
@pytest.mark.parametrize(
    "value_type, widened",
    [
        (pa.int8(), pa.int32()),
        (pa.int16(), pa.int32()),
        (pa.int64(), pa.int64()),
    ],
)
def test_pandas_fixed_width_arrow_lists_become_lists_through_schema_inference(
    mocker, value_type, widened
):
    # pd.ArrowDtype(pa.list_(type, n)) is an Arrow fixed-size list, which schema inference refuses.
    engine = python.Engine()
    mocker.patch("hsfs.engine._get_instance", return_value=engine)
    df = pd.DataFrame(
        {
            "id": [1, 2],
            "vector": pd.Series(
                [[-128, 0, 127], [-1, 5, -7]],
                dtype=pd.ArrowDtype(pa.list_(value_type, 3)),
            ),
        }
    )
    index = _index("binary")

    widened_df = FeatureGroupEngine._widen_embedding_integer_arrays(
        Mock(embedding_index=index), df
    )

    assert widened_df["vector"].dtype == pd.ArrowDtype(pa.list_(widened))
    assert [list(v) for v in widened_df["vector"]] == [[-128, 0, 127], [-1, 5, -7]]
    features = engine._parse_schema_feature_group(widened_df)
    assert {f.name: f.type for f in features}["vector"] in (
        "array<int>",
        "array<bigint>",
    )
    util._validate_embedding_feature_type(index, features)


def test_float_embeddings_and_other_columns_are_left_alone(mocker):
    engine = python.Engine()
    mocker.patch("hsfs.engine._get_instance", return_value=engine)
    df = pd.DataFrame(
        {
            "vector": [np.array([1, 2], dtype=np.int8)],
            "other": [np.array([1, 2], dtype=np.int8)],
        }
    )
    index = EmbeddingIndex()
    index.add_embedding("vector", 2)

    assert (
        FeatureGroupEngine._widen_embedding_integer_arrays(
            Mock(embedding_index=index), df
        )
        is df
    )
    byte_index = _index("byte")
    widened = FeatureGroupEngine._widen_embedding_integer_arrays(
        Mock(embedding_index=byte_index), df
    )
    assert widened["other"][0].dtype == np.int8
