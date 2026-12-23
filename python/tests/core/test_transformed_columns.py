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
from __future__ import annotations

from types import SimpleNamespace

import pandas as pd
import pytest
from hopsworks_common.core.constants import HAS_PYARROW
from hsfs import engine, feature_group, feature_view
from hsfs.builtin_transformations import one_hot_encoder
from hsfs.core import vector_server
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.feature_group_engine import FeatureGroupEngine
from hsfs.core.feature_view_engine import FeatureViewEngine
from hsfs.core.transformation_execution_dag import TransformationExecutionDAG
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python
from hsfs.feature import Feature
from hsfs.hopsworks_udf import udf
from hsfs.training_dataset_feature import TrainingDatasetFeature
from hsfs.transformation_function import TransformationFunction, TransformationType
from hsfs.transformation_statistics import TransformationStatistics


@pytest.fixture(autouse=True)
def python_engine(mocker):
    mocker.patch("hopsworks_common.client._get_instance")
    mocker.patch("hsfs.engine._get_type", return_value="python")
    instance = python.Engine()
    mocker.patch.object(engine, "_get_instance", return_value=instance)
    return instance


@udf(int, mode="python")
def inc(value):
    return value + 1


@udf(int, drop=["value"], mode="python")
def double(value):
    return value * 2


@udf(int, mode="python")
def x(x):
    return x + 1


# The functions of a feature view over the features x and w and the label y, and the columns its training data has.
CASES = {
    "dropped output": (
        lambda: [inc("x").alias("a"), double("a").alias("b")],
        ["x", "w", "b"],
    ),
    "attached last function first": (
        lambda: [inc("a").alias("b"), inc("x").alias("a")],
        ["x", "w", "a", "b"],
    ),
    "dropped input": (lambda: [double("x").alias("a")], ["w", "a"]),
    "overwritten input": (lambda: [x("x")], ["w", "x"]),
    "overwritten and dropped input": (
        lambda: [double("x").alias("x")],
        ["w", "x"],
    ),
    "overwritten, then dropped by another": (
        lambda: [x("x"), double("x").alias("a")],
        ["w", "a"],
    ),
}


def _feature_view(functions):
    group = feature_group.FeatureGroup(
        name="group",
        version=1,
        featurestore_id=99,
        primary_key=[],
        partition_key=[],
        features=[Feature(name, type="bigint") for name in ("x", "w", "y")],
        id=11,
        stream=False,
    )
    view = feature_view.FeatureView(
        name="view",
        version=1,
        featurestore_id=99,
        query=group.select_all(),
        labels=["y"],
        transformation_functions=functions,
    )
    view.schema = [
        TrainingDatasetFeature(name="x", type="bigint"),
        TrainingDatasetFeature(name="w", type="bigint"),
        TrainingDatasetFeature(name="y", type="bigint", label=True),
    ]
    return view


@pytest.mark.parametrize("case", CASES)
class TestTransformedColumns:
    """Training data, its schema and the feature vectors of one feature view have the same columns, in one order."""

    def test_training_data_schema_and_vector(self, case):
        functions, expected = CASES[case]
        view = _feature_view(functions())
        server = vector_server.VectorServer(
            feature_store_id=99,
            features=view.features,
            feature_view_name="view",
            feature_view_version=1,
        )
        server._init_transformation(view, None)

        frame = TransformationFunctionEngine._transform(
            view, pd.DataFrame({"x": [1], "w": [5]}), None, 1
        )
        schema = FeatureViewEngine(99)._training_schema_for_version(view, None)
        names = server.transformed_feature_vector_col_name
        vector = TransformationFunctionEngine._apply_transformation_functions(
            execution_graph=server._model_dependent_transformation_functions_execution_graph,
            data=[{"x": 1, "w": 5}],
            online=True,
            expected_features=set(names),
        )[0]

        assert list(frame.columns) == expected
        assert [column.name for column in schema] == expected + ["y"]
        assert names == expected
        assert vector == frame.iloc[0].to_dict()

    def test_feature_group_schema(self, case):
        functions, expected = CASES[case]
        if case == "overwritten and dropped input":
            expected = ["w"]
        group = feature_group.FeatureGroup(
            name="group",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            # Delta, the default, needs a library that the Windows runners do not have.
            time_travel_format="HUDI",
            transformation_functions=[
                TransformationFunction(
                    99,
                    hopsworks_udf=function,
                    transformation_type=TransformationType.ON_DEMAND,
                )
                for function in functions()
            ],
        )

        schema = FeatureGroupEngine(
            99
        )._update_feature_group_schema_on_demand_transformations(
            group, [Feature(name, type="bigint") for name in ("x", "w")]
        )

        frame = TransformationFunctionEngine._apply_transformation_functions(
            execution_graph=TransformationExecutionDAG(group.transformation_functions),
            data=pd.DataFrame({"x": [1], "w": [5]}),
            online=False,
        )
        assert {column.name for column in schema} == set(expected)
        assert set(frame.columns) == set(expected)


def _vector(view, row, version=None):
    """The names and values of a feature vector, from a server with a training dataset version."""
    server = vector_server.VectorServer(
        feature_store_id=99,
        features=view.features,
        feature_view_name="view",
        feature_view_version=1,
    )
    server._init_transformation(view, version)
    names = server.transformed_feature_vector_col_name
    result = TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=server._model_dependent_transformation_functions_execution_graph,
        data=[row],
        online=True,
        expected_features=set(names),
    )[0]
    return names, [result[name] for name in names]


class TestLabels:
    """An output computed from a label is a label, also through other functions."""

    def _view(self):
        return _feature_view(
            [
                inc("y").alias("a"),
                double("a").alias("b"),
                inc("x").alias("c"),
            ]
        )

    def test_the_schema_has_the_labels_at_the_end(self):
        schema = FeatureViewEngine(99)._training_schema_for_version(self._view(), None)

        assert [(column.name, column.label) for column in schema] == [
            ("x", False),
            ("w", False),
            ("c", False),
            ("y", True),
            ("b", True),
        ]

    def test_the_label_names_are_in_the_order_of_the_training_data(self):
        assert self._view()._get_label_column_names() == ["y", "b"]

    def test_a_label_with_the_name_of_a_feature(self):
        view = _feature_view(
            [inc("y").alias("a"), double("a").alias("x"), inc("w").alias("c")]
        )

        names, vector = _vector(view, {"x": 1, "w": 5})
        schema = FeatureViewEngine(99)._training_schema_for_version(view, None)

        assert (names, vector) == (["w", "c"], [5, 6])
        assert [column.name for column in schema if not column.label] == names

    def test_a_label_that_is_replaced_is_not_logged_as_a_feature(self):
        view = _feature_view([double("y").alias("new_label"), inc("x").alias("a")])

        assert view._get_untransformed_feature_names() == ["x", "w"]
        assert view._get_transformed_feature_names() == ["x", "w", "a"]

    def test_a_vector_has_none_of_them(self):
        assert _vector(self._view(), {"x": 1, "w": 5}) == (["x", "w", "c"], [1, 5, 2])


@pytest.mark.parametrize(
    ("name", "outputs_after_the_encoder"),
    [("z", ["z", "zz"]), ("a", ["zz", "a"])],
)
def test_functions_that_read_a_one_hot_column(mocker, name, outputs_after_the_encoder):
    # The encoder names its outputs from its statistics, and the feature view orders its functions by output name.
    # That order stays when it runs the encoder before the function that reads its output.
    view = _feature_view(
        [
            one_hot_encoder("x"),
            inc("one_hot_encoder_x_0").alias(name),
            inc("w").alias("zz"),
        ]
    )
    statistics = [
        FeatureDescriptiveStatistics(
            feature_name="x", extended_statistics={"unique_values": [1, 2]}
        )
    ]
    mocker.patch.object(
        view._statistics_engine, "_get"
    ).return_value.feature_descriptive_statistics = statistics
    mocker.patch.object(
        TransformationFunctionEngine, "_compute_transformation_fn_statistics"
    ).return_value.feature_descriptive_statistics = statistics

    frame = TransformationFunctionEngine._fit_transform_train(
        mocker.Mock(), view, pd.DataFrame({"x": [1], "w": [5], "y": [3]})
    )
    schema = FeatureViewEngine(99)._training_schema_for_version(view, 1)
    names, vector = _vector(view, {"x": 1, "w": 5}, 1)

    assert names == [
        "w",
        "one_hot_encoder_x_0",
        "one_hot_encoder_x_1",
        *outputs_after_the_encoder,
    ]
    assert [name for name in frame.columns if name != "y"] == names
    assert [column.name for column in schema] == names + ["y"]
    assert frame[names].iloc[0].tolist() == vector


def test_statistics_of_an_output_that_another_function_drops(mocker):
    @udf(float, mode="python")
    def centred(value, statistics=TransformationStatistics("value")):  # noqa: B008
        return value - statistics.value.mean

    view = _feature_view(
        [
            inc("x").alias("a"),
            double("a").alias("b"),
            centred("a").alias("c"),
        ]
    )
    training_dataset = mocker.Mock()

    def statistics(features, _, frame):
        return SimpleNamespace(
            feature_descriptive_statistics=[
                FeatureDescriptiveStatistics(
                    feature_name=name, mean=float(frame[name].mean())
                )
                for name in features
            ]
        )

    engine_mock = training_dataset._statistics_engine
    engine_mock._compute_transformation_fn_statistics_no_save.side_effect = statistics
    engine_mock._save_transformation_fn_statistics.side_effect = (
        lambda values, *_, **__: SimpleNamespace(feature_descriptive_statistics=values)
    )

    frame = TransformationFunctionEngine._fit_transform_train(
        training_dataset, view, pd.DataFrame({"x": [1, 3], "w": [5, 6]})
    )

    assert list(frame.columns) == ["x", "w", "b", "c"]
    assert frame["b"].tolist() == [4, 8]
    assert frame["c"].tolist() == [-1.0, 1.0]


@pytest.mark.skipif(not HAS_PYARROW, reason="Arrow UDFs need pyarrow")
def test_missing_integer_in_training_data_is_an_integer(mocker):
    """A pandas read of a BIGINT with a missing value is float64, and the function gets the int64 of the schema."""
    import pyarrow.compute as pc

    @udf(float, mode="arrow")
    def half(value):
        return pc.divide(value, 2)

    view = _feature_view([half("x").alias("h")])

    frame = TransformationFunctionEngine._fit_transform_train(
        mocker.Mock(), view, pd.DataFrame({"x": [3.0, None], "w": [5, 6]})
    )

    assert frame["h"][0] == 1.0
    assert pd.isna(frame["h"][1])


@pytest.mark.skipif(not HAS_PYARROW, reason="Arrow UDFs need pyarrow")
def test_stage_after_an_overwrite_gets_the_type_of_the_output(mocker):
    """A later stage reads the overwritten feature as the type its function returns, not as the BIGINT of the schema."""
    import pyarrow as pa
    import pyarrow.compute as pc

    @udf(float, mode="arrow")
    def halved(value):
        return pc.divide(pc.cast(value, pa.float64()), 2)

    @udf(float, mode="arrow")
    def centred(value, statistics=TransformationStatistics("value")):  # noqa: B008
        return pc.subtract(value, statistics.value.mean)

    view = _feature_view([halved("x").alias("x"), centred("x").alias("c")])
    training_dataset = mocker.Mock()

    def statistics(features, _, frame):
        return SimpleNamespace(
            feature_descriptive_statistics=[
                FeatureDescriptiveStatistics(
                    feature_name=name, mean=float(frame[name].mean())
                )
                for name in features
            ]
        )

    engine_mock = training_dataset._statistics_engine
    engine_mock._compute_transformation_fn_statistics_no_save.side_effect = statistics
    engine_mock._save_transformation_fn_statistics.side_effect = (
        lambda values, *_, **__: SimpleNamespace(feature_descriptive_statistics=values)
    )

    frame = TransformationFunctionEngine._fit_transform_train(
        training_dataset, view, pd.DataFrame({"x": [1, 3], "w": [5, 6]})
    )

    assert frame["c"].tolist() == [-0.5, 0.5]
