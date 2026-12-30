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
import datetime
import inspect
import json
import typing
import warnings

import pandas as pd
import pytest
from hopsworks_common import version
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import feature, feature_group, feature_view, training_dataset_feature
from hsfs.builtin_transformations import one_hot_encoder
from hsfs.constructor import query
from hsfs.core.feature_logging import FeatureLogging
from hsfs.feature_store import FeatureStore
from hsfs.hopsworks_udf import udf
from hsfs.serving_key import ServingKey
from hsfs.transformation_function import TransformationType
from hsfs.util import VersionWarning


fg1 = feature_group.FeatureGroup(
    name="test1",
    version=1,
    featurestore_id=99,
    primary_key=["primary_key"],
    event_time="event_time",
    partition_key=[],
    features=[
        feature.Feature("primary_key", primary=True, type="bigint"),
        feature.Feature("event_time", type="timestamp"),
        feature.Feature("fg1_feature", type="float"),
        feature.Feature("label", type="string"),
        feature.Feature("fg1_inference_helper", type="int"),
        feature.Feature("fg1_training_helper", type="int"),
    ],
    id=11,
    stream=False,
    featurestore_name="test_fs",
)

fg2 = feature_group.FeatureGroup(
    name="test2",
    version=1,
    featurestore_id=99,
    primary_key=["primary_key"],
    event_time="event_time",
    partition_key=[],
    features=[
        feature.Feature("primary_key", primary=True, type="bigint"),
        feature.Feature("event_time", type="timestamp"),
        feature.Feature("fg2_feature", type="float"),
        feature.Feature("fg2_inference_helper", type="int"),
        feature.Feature("fg2_training_helper", type="int"),
    ],
    id=11,
    stream=False,
    featurestore_name="test_fs",
)


class TestFeatureView:
    def test_constructed_feature_view_is_json_serializable(self, mocker):
        # The exact payload the client POSTs at feature view creation. A stale
        # attribute or method reference inside to_dict surfaces as an
        # AttributeError that the JSON encoder masks into "not JSON
        # serializable", so the suite must exercise the real serialization of a
        # constructor-built instance (a missed Tag._tags_to_dict rename
        # reached the cluster precisely because no unit test did).
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")

        @udf(int)
        def plus_one(col1):
            return col1 + 1

        fg = feature_group.FeatureGroup(
            name="test_fg",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("col1"), feature.Feature("col2")],
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="test_fv",
            featurestore_id=99,
            query=fg.select_all(),
            version=1,
            transformation_functions=[plus_one],
        )

        payload = json.loads(fv.json())

        assert payload["name"] == "test_fv"
        assert payload["version"] == 1
        assert len(payload["transformationFunctions"]) == 1

    def test_from_response_json(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch.object(
            FeatureStore,
            "project_id",
            return_value=99,
        )
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hsfs.core.feature_store_api.FeatureStoreApi._get")
        json = backend_fixtures["feature_view"]["get"]["response"]
        # Act
        fv = feature_view.FeatureView.from_response_json(json)

        # Assert
        assert fv.name == "test_name"
        assert fv.id == 11
        assert isinstance(fv.query, query.Query)
        assert fv.featurestore_id == 5
        assert fv.version == 1
        assert fv.description == "test_description"
        assert fv.labels == ["intt"]
        assert fv.transformation_functions == []
        assert len(fv.schema) == 2
        assert isinstance(fv.schema[0], training_dataset_feature.TrainingDatasetFeature)

    def test_from_response_json_basic_info(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["feature_view"]["get_basic_info"]["response"]

        # Act
        fv = feature_view.FeatureView.from_response_json(json)

        # Assert
        assert fv.name == "test_name"
        assert fv.id is None
        assert isinstance(fv.query, query.Query)
        assert fv.featurestore_id == 5
        assert fv.version is None
        assert fv.description is None
        assert fv.labels == []
        assert fv.transformation_functions == []
        assert len(fv.schema) == 0
        assert fv.query._left_feature_group.deprecated is False

    def test_from_response_json_transformation_function(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch.object(
            FeatureStore,
            "project_id",
            return_value=99,
        )
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hsfs.core.feature_store_api.FeatureStoreApi._get")
        json = backend_fixtures["feature_view"]["get_transformations"]["response"]
        # Act
        fv = feature_view.FeatureView.from_response_json(json)

        # Assert
        assert fv.name == "test_name"
        assert fv.id == 11
        assert isinstance(fv.query, query.Query)
        assert fv.featurestore_id == 5
        assert fv.version == 1
        assert fv.description == "test_description"
        assert fv.labels == ["intt"]
        assert len(fv.transformation_functions) == 2
        assert (
            fv.transformation_functions[0].hopsworks_udf.function_name == "add_mean_fs"
        )
        assert (
            fv.transformation_functions[1].hopsworks_udf.function_name == "add_one_fs"
        )
        assert (
            fv.transformation_functions[0].hopsworks_udf._function_source
            == "\n@udf(float)\ndef add_mean_fs(data1 : pd.Series, statistics=stats):\n    return data1 + statistics.data1.mean\n"
        )
        assert (
            fv.transformation_functions[1].hopsworks_udf._function_source
            == "\n@udf(float)\ndef add_one_fs(data1 : pd.Series):\n    return data1 + 1\n"
        )
        assert (
            fv.transformation_functions[0].transformation_type
            == TransformationType.MODEL_DEPENDENT
        )
        assert (
            fv.transformation_functions[1].transformation_type
            == TransformationType.MODEL_DEPENDENT
        )

        assert len(fv.schema) == 2
        assert isinstance(fv.schema[0], training_dataset_feature.TrainingDatasetFeature)

    def test_on_demand_transformation_functions_dedup_multi_output_tf(self, mocker):
        """A multi-output ODT is attached to each feature it produces.

        Without dedup, the property returns the TF once per feature, and
        TransformationExecutionDAG raises "Output column 'x' is produced by both
        'tf' and 'tf'." when the backend response is read back at FV creation,
        breaking any chained pipeline with a multi-output TF (e.g.
        add_two -> odt2_1, odt2_2).
        """
        from hsfs.core import transformation_execution_dag
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf([float, float])
        def add_two(feature):
            return feature + 2, feature + 2

        tf = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=add_two,
            transformation_type=TransformationType.ON_DEMAND,
        )("feature").alias("odt2_1", "odt2_2")

        fv = feature_view.FeatureView(
            name="fv_dedup",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        # Multi-output TF -> the SAME TF appears on every output feature.
        # The backend response path produces fresh Python instances per feature,
        # so simulate that by attaching distinct copies that compare equal.
        fv.schema = [
            training_dataset_feature.TrainingDatasetFeature(
                name="odt2_1",
                type="float",
                transformation_function=tf,
            ),
            training_dataset_feature.TrainingDatasetFeature(
                name="odt2_2",
                type="float",
                transformation_function=tf,
            ),
        ]

        # Property must dedup
        odts = fv._on_demand_transformation_functions
        assert len(odts) == 1
        assert odts[0].hopsworks_udf.function_name == "add_two"

        # DAG construction must succeed (no "produced by both 'add_two' and 'add_two'")
        dag = transformation_execution_dag.TransformationExecutionDAG(odts)
        assert len(dag.nodes) == 1

    def test_from_response_json_hydrates_complete_on_demand_chain(
        self, mocker, backend_fixtures
    ):
        """The backend-serialized on-demand list is hydrated as the complete chain.

        A chain that drops an intermediate (apply_offset -> offset_count, then
        to_micrograms drops offset_count -> pm25_ugm3) surfaces only
        pm25_ugm3 as a feature. The producer apply_offset is attached to no
        feature, so reconstructing from features would lose it. Hydrating the
        backend list recovers the full chain and builds the on-demand graph
        from it.
        """
        import copy

        from hsfs.transformation_function import TransformationFunction

        mocker.patch.object(FeatureStore, "project_id", return_value=99)
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hsfs.core.feature_store_api.FeatureStoreApi._get")

        @udf(float)
        def apply_offset(raw_pm25):
            return raw_pm25 + 1

        @udf(float)
        def to_micrograms(offset_count):
            return offset_count * 1000

        producer = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=apply_offset,
            transformation_type=TransformationType.ON_DEMAND,
        )("raw_pm25").alias("offset_count")
        surfaced = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=to_micrograms,
            transformation_type=TransformationType.ON_DEMAND,
        )("offset_count").alias("pm25_ugm3")

        json = copy.deepcopy(
            backend_fixtures["feature_view"]["get_transformations"]["response"]
        )
        json["onDemandTransformationFunctions"] = [
            producer.to_dict(),
            surfaced.to_dict(),
        ]

        fv = feature_view.FeatureView.from_response_json(json)

        odts = fv._on_demand_transformation_functions
        assert {o.hopsworks_udf.function_name for o in odts} == {
            "apply_offset",
            "to_micrograms",
        }
        assert all(o.transformation_type == TransformationType.ON_DEMAND for o in odts)
        # The producer of the dropped intermediate is part of the executable graph.
        assert len(fv._on_demand_transformation_execution_graph.nodes) == 2

    def test_on_demand_transformation_functions_prefers_serialized_list(self, mocker):
        """The hydrated list is authoritative; the feature-walk is only a fallback.

        The feature-walk recovers only transformations surfacing a feature, so a
        dropped-intermediate producer is missing from it. When the backend list
        is present it takes precedence and carries the full chain.
        """
        from hsfs.transformation_function import TransformationFunction

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(float)
        def apply_offset(raw_pm25):
            return raw_pm25 + 1

        @udf(float)
        def to_micrograms(offset_count):
            return offset_count * 1000

        producer = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=apply_offset,
            transformation_type=TransformationType.ON_DEMAND,
        )("raw_pm25").alias("offset_count")
        surfaced = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=to_micrograms,
            transformation_type=TransformationType.ON_DEMAND,
        )("offset_count").alias("pm25_ugm3")

        fv = feature_view.FeatureView(
            name="fv_chain",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        # Only the surfaced output is a feature; offset_count (and apply_offset)
        # surface nothing.
        fv.schema = [
            training_dataset_feature.TrainingDatasetFeature(
                name="pm25_ugm3",
                type="float",
                transformation_function=surfaced,
            ),
        ]

        # Fallback: the feature-walk recovers only the surfaced producer.
        assert [
            o.hopsworks_udf.function_name
            for o in fv._on_demand_transformation_functions
        ] == ["to_micrograms"]

        # Hydrated list takes precedence and carries the dropped-intermediate producer.
        fv._FeatureView__on_demand_transformation_functions = [producer, surfaced]
        assert {
            o.hopsworks_udf.function_name
            for o in fv._on_demand_transformation_functions
        } == {"apply_offset", "to_micrograms"}

    def test_construction_rejects_cyclic_transformations(self, mocker):
        """Building a feature view with a cyclic model-dependent chain is rejected.

        A cycle is caught when the execution DAG is built, which happens during
        feature view construction.
        """
        from hopsworks_common.client.exceptions import TransformationFunctionException
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def f_a(out_b):
            return out_b + 1

        @udf(int)
        def f_b(out_a):
            return out_a + 1

        tf_a = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=f_a("out_b").alias("out_a"),
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        tf_b = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=f_b("out_a").alias("out_b"),
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        with pytest.raises(
            TransformationFunctionException, match="Cyclic dependency detected"
        ):
            feature_view.FeatureView(
                name="fv_cyclic",
                query=fg1.select_features(),
                featurestore_id=99,
                featurestore_name="test_fs",
                transformation_functions=[tf_a, tf_b],
            )

    def test_warmup_transformation_workers_guard(self, mocker):
        """Pool warmup fires only for a parallel request on the Python engine with transformations."""
        from hsfs.core.transformation_function_engine import (
            TransformationFunctionEngine,
        )
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        mocker.patch("hopsworks_common.client._get_instance")
        get_type = mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_one(feature):
            return feature + 1

        mdt = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        fv = feature_view.FeatureView(
            name="fv_warmup",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[mdt("fg1_feature")],
        )

        warmup = mocker.patch.object(
            TransformationFunctionEngine, "_warmup_online_workers"
        )

        # No parallelism requested: nothing to warm.
        fv._warmup_transformation_workers(None)
        fv._warmup_transformation_workers(1)
        warmup.assert_not_called()

        # Parallel request on the Python engine with transformations: warm the pool.
        fv._warmup_transformation_workers(4)
        warmup.assert_called_once_with(4)

        # Spark pushes transformations down, so the local pool is never warmed.
        warmup.reset_mock()
        get_type.return_value = "spark"
        fv._warmup_transformation_workers(4)
        warmup.assert_not_called()

        # A feature view with no transformations has nothing to warm.
        get_type.return_value = "python"
        fv_no_tf = feature_view.FeatureView(
            name="fv_no_tf",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        fv_no_tf._warmup_transformation_workers(4)
        warmup.assert_not_called()

    def test_init_serving_stores_and_warms_n_processes(self, mocker):
        """init_serving records the worker count and pre-spawns the pool."""
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_one(feature):
            return feature + 1

        mdt = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[mdt("fg1_feature")],
        )

        mocker.patch.object(fv._vector_server, "_init_serving")
        fv._vector_server.serving_keys = []
        mocker.patch.object(fv, "_get_embedding_fgs", return_value=[])
        # init_serving calls init_batch_scoring internally; isolate its own wiring.
        mocker.patch.object(fv, "init_batch_scoring")
        warmup = mocker.patch.object(fv, "_warmup_transformation_workers")

        fv.init_serving(training_dataset_version=1, n_processes=4)

        assert fv._transformation_n_processes == 4
        warmup.assert_called_once_with(4)

    def test_init_batch_scoring_stores_and_warms_n_processes(self, mocker):
        """init_batch_scoring records the worker count and pre-spawns the pool."""
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_one(feature):
            return feature + 1

        mdt = TransformationFunction(
            featurestore_id=99,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[mdt("fg1_feature")],
        )

        mocker.patch.object(fv._batch_scoring_server, "_init_batch_scoring")
        warmup = mocker.patch.object(fv, "_warmup_transformation_workers")

        fv.init_batch_scoring(training_dataset_version=1, n_processes=4)

        assert fv._transformation_n_processes == 4
        warmup.assert_called_once_with(4)

    def test_get_feature_vector_defaults_n_processes_from_init(self, mocker):
        """get_feature_vector falls back to the worker count recorded by init_serving."""
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )

        fv._vector_server._serving_initialized = True
        fv._vector_db_client = None
        fv._transformation_n_processes = 4
        get_vector = mocker.patch.object(fv._vector_server, "_get_feature_vector")

        fv.get_feature_vector(entry={"primary_key": 1})

        assert get_vector.call_args.kwargs["n_processes"] == 4

        # An explicit value still overrides the recorded default.
        get_vector.reset_mock()
        fv.get_feature_vector(entry={"primary_key": 1}, n_processes=2)

        assert get_vector.call_args.kwargs["n_processes"] == 2

    def test_the_async_single_call_initialises_the_rest_client_it_asks_for(
        self, mocker
    ):
        """As the blocking call does: asking for REST first must not set up SQL alone."""
        import asyncio

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        fv._vector_server._serving_initialized = False
        fv._vector_db_client = None
        init_serving = mocker.patch.object(fv, "init_serving")

        async def answered(**_kwargs):
            return [1]

        mocker.patch.object(
            fv._vector_server, "_get_feature_vector_async", side_effect=answered
        )

        asyncio.run(
            fv.get_feature_vector_async(
                entry={"primary_key": 1}, force_rest_client=True
            )
        )

        assert init_serving.call_args.kwargs["init_rest_client"] is True

    @pytest.mark.parametrize(
        ("method", "keys", "passed_as"),
        [
            ("get_feature_vector_async", {"primary_key": 1}, "entry"),
            ("get_feature_vectors_async", [{"primary_key": 1}], "entries"),
        ],
    )
    def test_the_async_calls_take_the_serving_keys_as_the_blocking_ones(
        self, mocker, method, keys, passed_as
    ):
        import asyncio

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        fv._vector_server._serving_initialized = True
        fv._vector_db_client = None
        asked = []

        async def answered(**kwargs):
            asked.append(kwargs)
            return [1]

        mocker.patch.object(fv._vector_server, f"_{method}", side_effect=answered)

        asyncio.run(getattr(fv, method)(serving_keys=keys))

        assert asked[0][passed_as] == keys
        assert "serving_keys" not in asked[0]

    def test_from_response_json_basic_info_deprecated(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hopsworks_common.client._get_instance")
        json = backend_fixtures["feature_view"]["get_basic_info_deprecated"]["response"]

        # Act
        with warnings.catch_warnings(record=True) as warning_record:
            fv = feature_view.FeatureView.from_response_json(json)

        # Assert
        assert fv.name == "test_name"
        assert fv.id is None
        assert isinstance(fv.query, query.Query)
        assert fv.featurestore_id == 5
        assert fv.version is None
        assert fv.description is None
        assert fv.labels == []
        assert fv.transformation_functions == []
        assert len(fv.schema) == 0
        assert fv.query._left_feature_group.deprecated is True
        assert len(warning_record) == 1
        assert str(warning_record[0].message) == (
            f"Feature Group `{fv.query._left_feature_group.name}`, version `{fv.query._left_feature_group.version}` is deprecated"
        )

    def test_transformation_function_instances(self, mocker, backend_fixtures):
        # Arrange
        feature_store_id = 99
        mocked_connection = mocker.MagicMock()
        mocked_connection.backend_version = version.__version__
        mocked_connection = mocker.patch(
            "hopsworks_common.client._get_connection", return_value=mocked_connection
        )
        mocker.patch("hsfs.core.feature_view_engine.FeatureViewEngine")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        json = backend_fixtures["query"]["get"]["response"]

        # Act
        q = query.Query.from_response_json(json)

        @udf(int)
        def test(col1):
            return col1 + 1

        fv = feature_view.FeatureView(
            featurestore_id=feature_store_id,
            name="test_fv",
            version=1,
            query=q,
            transformation_functions=[test("data1"), test("data2")],
        )

        transformation_functions = fv.transformation_functions

        assert transformation_functions[0] != transformation_functions[1]

    def test_logging_enabled_instances(self, mocker, backend_fixtures):
        # Arrange
        mocked_connection = mocker.MagicMock()
        mocked_connection.backend_version = version.__version__
        mocked_connection = mocker.patch(
            "hopsworks_common.client._get_connection", return_value=mocked_connection
        )
        mocker.patch("hsfs.core.feature_view_engine.FeatureViewEngine")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        json = backend_fixtures["feature_view"]["get_feature_view_logging_enabled"][
            "response"
        ]

        # Act
        fv = feature_view.FeatureView.from_response_json(json)

        # Assert
        assert fv.logging_enabled is True

    def _logging_feature_view(self, mocker, legacy):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mocker.patch("hsfs.core.feature_view_engine.FeatureViewEngine")
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            labels=["label"],
        )
        fv.logging_enabled = True
        mocker.patch.object(
            feature_view.FeatureView,
            "_label_column_names",
            new_callable=mocker.PropertyMock,
            return_value={"label"},
        )
        transformed_fg = mocker.MagicMock() if legacy else None
        mocker.patch.object(
            feature_view.FeatureView,
            "feature_logging",
            new_callable=mocker.PropertyMock,
            return_value=FeatureLogging(1, transformed_fg, mocker.MagicMock()),
        )
        return fv

    def test_log_positional_predictions_reroute_on_legacy(self, mocker):
        # Arrange
        fv = self._logging_feature_view(mocker, legacy=True)
        features_df = pd.DataFrame({"fg1_feature": [0.1, 0.2]})
        predictions_df = pd.DataFrame({"label": ["a", "b"]})

        # Act: pre-4.6 call style log(features, predictions) on a legacy feature view.
        fv.log(features_df, predictions_df)

        # Assert: arguments are re-bound to the old positional order.
        call_kwargs = fv._feature_view_engine._log_features.call_args[1]
        assert call_kwargs["logs"] is None
        assert call_kwargs["untransformed_features"] is features_df
        assert call_kwargs["predictions"] is predictions_df
        assert call_kwargs["transformed_features"] is None

    def test_log_is_a_span_of_the_request_that_calls_it(self, mocker, span_exporter):
        trace = pytest.importorskip("opentelemetry.trace")
        fv = self._logging_feature_view(mocker, legacy=False)

        with trace.get_tracer("test").start_as_current_span("predict"):
            fv.log(pd.DataFrame({"fg1_feature": [0.1]}))

        spans = {s.name: s for s in span_exporter.get_finished_spans()}
        assert (
            spans["feature_view.log"].parent.span_id == spans["predict"].context.span_id
        )
        fv._feature_view_engine._log_features.assert_called_once()

    def test_log_positional_predictions_reroute_on_legacy_three_args(self, mocker):
        # Arrange
        fv = self._logging_feature_view(mocker, legacy=True)
        features_df = pd.DataFrame({"fg1_feature": [0.1, 0.2]})
        predictions_df = pd.DataFrame({"label": ["a", "b"]})
        transformed_df = pd.DataFrame({"fg1_feature": [0.5, 0.6]})

        # Act: pre-4.6 call style log(features, predictions, transformed_features).
        fv.log(features_df, predictions_df, transformed_df)

        # Assert
        call_kwargs = fv._feature_view_engine._log_features.call_args[1]
        assert call_kwargs["logs"] is None
        assert call_kwargs["untransformed_features"] is features_df
        assert call_kwargs["predictions"] is predictions_df
        assert call_kwargs["transformed_features"] is transformed_df

    def test_log_positional_predictions_warns_on_combined(self, mocker):
        # Arrange
        fv = self._logging_feature_view(mocker, legacy=False)
        features_df = pd.DataFrame({"fg1_feature": [0.1, 0.2]})
        predictions_df = pd.DataFrame({"label": ["a", "b"]})

        # Act: same call style on a combined feature group warns but is not re-routed.
        with pytest.warns(UserWarning, match="label schema"):
            fv.log(features_df, predictions_df)

        # Assert
        call_kwargs = fv._feature_view_engine._log_features.call_args[1]
        assert call_kwargs["logs"] is features_df
        assert call_kwargs["untransformed_features"] is predictions_df
        assert call_kwargs["predictions"] is None

    def test_log_new_style_not_rerouted_on_legacy(self, mocker):
        # Arrange
        fv = self._logging_feature_view(mocker, legacy=True)
        features_df = pd.DataFrame({"fg1_feature": [0.1, 0.2]})
        untransformed_df = pd.DataFrame({"fg1_feature": [0.3, 0.4]})

        # Act: second argument does not match the label schema, so nothing is re-bound.
        fv.log(features_df, untransformed_df)

        # Assert
        call_kwargs = fv._feature_view_engine._log_features.call_args[1]
        assert call_kwargs["logs"] is features_df
        assert call_kwargs["untransformed_features"] is untransformed_df
        assert call_kwargs["predictions"] is None

    def test_label_column_name(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features().join(fg2.select_features()),
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["fg1_inference_helpers", "fg2_inference_helpers"],
            training_helper_columns=["fg1_training_helper", "fg2_training_helper"],
            labels=["label"],
        )

        # Act
        mocker.patch.object(
            fv,
            "get_training_dataset_schema",
            return_value=[
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_feature", type="float"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_inference_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_training_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="label", type="int", label=True
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_feature", type="float"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_inference_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_training_helper", type="int"
                ),
            ],
        )

        # Assert
        assert fv._label_column_names == ["label"]

    def test_get_feature_delegates_to_query(self, mocker):
        # FeatureView.get_feature is a thin wrapper over Query.get_feature.
        # Verify the call routes through, the argument is forwarded
        # verbatim, and the query's return value is returned unchanged.
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            labels=[],
        )
        sentinel = object()
        mock_get_feature = mocker.patch.object(
            fv._query, "get_feature", return_value=sentinel
        )

        result = fv.get_feature("fg1_feature")

        mock_get_feature.assert_called_once_with("fg1_feature")
        assert result is sentinel

    def test_get_feature_propagates_not_found(self, mocker):
        # FeatureView.get_feature must surface a Query-level
        # FeatureStoreException unchanged — callers rely on the error
        # type to distinguish a missing feature from a real lookup result.
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            labels=[],
        )
        mocker.patch.object(
            fv._query,
            "get_feature",
            side_effect=FeatureStoreException("not found"),
        )

        with pytest.raises(FeatureStoreException, match="not found"):
            fv.get_feature("missing")

    def test_get_feature_propagates_ambiguity(self, mocker):
        # Same propagation contract for the ambiguous-name path so the
        # caller can prompt the user to pass a prefixed name.
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features().join(fg2.select_features()),
            featurestore_id=99,
            labels=[],
        )
        mocker.patch.object(
            fv._query,
            "get_feature",
            side_effect=FeatureStoreException("ambiguous"),
        )

        with pytest.raises(FeatureStoreException, match="ambiguous"):
            fv.get_feature("primary_key")

    def test_init_batch_scoring_delegates_to_server(self, mocker):
        # Regression: FeatureView.init_batch_scoring must call the (now
        # private) VectorServer._init_batch_scoring. A spec'd mock makes a
        # call to the pre-rename name (init_batch_scoring) raise instead of
        # silently passing on an auto-created attribute.
        from hsfs.core.vector_server import VectorServer

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            labels=[],
        )
        server = mocker.MagicMock(spec=VectorServer)
        fv._FeatureView__batch_scoring_server = server

        fv.init_batch_scoring(training_dataset_version=1)

        assert fv._serving_training_dataset_version == 1
        server._init_batch_scoring.assert_called_once_with(
            fv, training_dataset_version=1
        )

    def _fv_with_spec_server(self, mocker):
        # Build a FeatureView whose (lazy) vector servers are spec'd
        # VectorServer mocks. ``spec`` restricts the mock to attributes that
        # really exist on VectorServer, so any call to a pre-rename public
        # name (e.g. get_feature_vector instead of _get_feature_vector)
        # raises AttributeError instead of silently passing.
        from hsfs.core.vector_server import VectorServer

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            labels=[],
        )
        server = mocker.MagicMock(spec=VectorServer)
        server._serving_initialized = True
        server.serving_keys = []
        fv._FeatureView__vector_server = server
        fv._FeatureView__batch_scoring_server = server
        fv._vector_db_client = None
        return fv, server

    def test_init_serving_delegates_to_server(self, mocker):
        # Regression guard for the renamed VectorServer._init_serving.
        fv, server = self._fv_with_spec_server(mocker)
        mocker.patch.object(fv, "_get_embedding_fgs", return_value=[])

        fv.init_serving(training_dataset_version=1)

        server._init_serving.assert_called_once()
        assert server._init_serving.call_args.kwargs["entity"] is fv

    def test_get_feature_vector_delegates_to_server(self, mocker):
        # Regression guard for the renamed VectorServer._get_feature_vector.
        fv, server = self._fv_with_spec_server(mocker)

        result = fv.get_feature_vector(entry={"primary_key": 1})

        server._get_feature_vector.assert_called_once()
        assert result is server._get_feature_vector.return_value

    def test_get_feature_vectors_delegates_to_server(self, mocker):
        # Regression guard for the renamed VectorServer._get_feature_vectors.
        fv, server = self._fv_with_spec_server(mocker)

        result = fv.get_feature_vectors(entry=[{"primary_key": 1}])

        server._get_feature_vectors.assert_called_once()
        assert result is server._get_feature_vectors.return_value

    def test_get_inference_helper_delegates_to_server(self, mocker):
        # Regression guard for the renamed VectorServer._get_inference_helper.
        fv, server = self._fv_with_spec_server(mocker)

        result = fv.get_inference_helper(entry={"primary_key": 1})

        server._get_inference_helper.assert_called_once()
        assert result is server._get_inference_helper.return_value

    def test_get_inference_helpers_delegates_to_server(self, mocker):
        # Regression guard for the renamed VectorServer._get_inference_helpers.
        fv, server = self._fv_with_spec_server(mocker)

        result = fv.get_inference_helpers(entry=[{"primary_key": 1}])

        server._get_inference_helpers.assert_called_once()
        assert result is server._get_inference_helpers.return_value

    def test_get_inference_helpers_initialises_serving_first(self, mocker):
        fv, server = self._fv_with_spec_server(mocker)
        server._serving_initialized = False
        init_serving = mocker.patch.object(feature_view.FeatureView, "init_serving")

        fv.get_inference_helpers(entry=[{"primary_key": 1}])

        init_serving.assert_called_once()

    def test_transformed_feature_name(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features().join(fg2.select_features()),
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["fg1_inference_helper", "fg2_inference_helper"],
            training_helper_columns=["fg1_training_helper", "fg2_training_helper"],
            labels=["label"],
        )

        mocker.patch.object(
            fv,
            "get_training_dataset_schema",
            return_value=[
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_feature", type="float"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_inference_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_training_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_transformed_features", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="label", type="int", label=True
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_feature", type="float"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_inference_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_training_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_transformed_features", type="int"
                ),
            ],
        )

        # Act
        transformed_features = fv._transformed_feature_names

        # Assert
        assert transformed_features == [
            "fg1_feature",
            "fg1_transformed_features",
            "fg2_feature",
            "fg2_transformed_features",
        ]

    def test_untransformed_feature_names(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features().join(fg2.select_features()),
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["fg1_inference_helper", "fg2_inference_helper"],
            training_helper_columns=["fg1_training_helper", "fg2_training_helper"],
            labels=["label"],
        )

        mocker.patch.object(
            fv,
            "get_training_dataset_schema",
            return_value=[
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_feature", type="float"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_inference_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_training_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="label", type="int", label=True
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_feature", type="float"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_inference_helper", type="int"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg2_training_helper", type="int"
                ),
            ],
        )

        # Act
        transformed_features = fv._transformed_feature_names

        # Assert
        assert transformed_features == ["fg1_feature", "fg2_feature"]

    def test_required_serving_key_names(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features().join(fg2.select_features()),
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["fg1_inference_helper", "fg2_inference_helper"],
            training_helper_columns=["fg1_training_helper", "fg2_training_helper"],
            labels=["label"],
        )

        fv._serving_keys = [
            ServingKey(
                feature_name="primary_key",
                join_index=0,
                feature_group=fg1,
                required=True,
            ),
            ServingKey(
                feature_name="primary_key",
                join_index=0,
                feature_group=fg2,
                required=False,
            ),
        ]

        # Act
        required_serving_keys = fv._required_serving_key_names

        # Assert
        assert required_serving_keys == ["primary_key"]

    def test_root_feature_group_event_time_column_name(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features().join(fg2.select_features()),
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["fg1_inference_helper", "fg2_inference_helper"],
            training_helper_columns=["fg1_training_helper", "fg2_training_helper"],
            labels=["label"],
        )

        # Act
        root_feature_group_event_time = fv._root_feature_group_event_time_column_name

        # Assert
        assert root_feature_group_event_time == "event_time"

    def test_event_time_valid_features_adds_unselected_root_event_time(self, mocker):
        # The left FG's event time can be named as a monitoring basis even
        # when the view does not select it, matching what event_time=None resolves to.
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select(["fg1_feature"]).join(fg2.select(["fg2_feature"])),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        selected = {"fg1_feature": "float", "fg2_feature": "float"}

        valid = fv._event_time_valid_features(selected)

        assert valid["event_time"] == "timestamp"
        assert set(selected) < set(valid)
        assert "event_time" not in selected  # the selectable map is left untouched

    def test_delete_feature_view_force(self, mocker, backend_fixtures):
        # Arrange
        mock_engine = mocker.patch(
            "hsfs.core.feature_view_engine.FeatureViewEngine._delete"
        )
        mocker.patch("hsfs.engine._get_type", return_value="python")

        json = backend_fixtures["feature_view"]["get"]["response"]
        fv = feature_view.FeatureView.from_response_json(json)

        # Act: delete without force (default)
        fv.delete()
        # Act: delete with force=True
        fv.delete(force=True)

        # Assert
        # First call: force should be False (default)
        # Second call: force should be True
        assert mock_engine.call_count == 2
        call_args_list = mock_engine.call_args_list
        assert call_args_list[0][0][2] is False  # (name, version, force)
        assert call_args_list[1][0][2] is True

    def test_clean_deletes_the_feature_view_version(self, mocker):
        mock_delete = mocker.patch(
            "hsfs.core.feature_view_api.FeatureViewApi._delete_by_name_version",
            autospec=True,
        )

        feature_view.FeatureView.clean(
            feature_store_id=99,
            feature_view_name="fv_name",
            feature_view_version=1,
        )

        mock_delete.assert_called_once_with(mocker.ANY, "fv_name", 1, False)
        assert mock_delete.call_args.args[0]._feature_store_id == 99

    def test_clean_passes_force(self, mocker):
        mock_delete = mocker.patch(
            "hsfs.core.feature_view_api.FeatureViewApi._delete_by_name_version",
            autospec=True,
        )

        feature_view.FeatureView.clean(
            feature_store_id=99,
            feature_view_name="fv_name",
            feature_view_version=1,
            force=True,
        )

        mock_delete.assert_called_once_with(mocker.ANY, "fv_name", 1, True)

    def test_clean_rejects_a_non_integer_feature_store_id(self, mocker):
        mock_delete = mocker.patch(
            "hsfs.core.feature_view_api.FeatureViewApi._delete_by_name_version",
            autospec=True,
        )

        with pytest.raises(ValueError, match="`feature_store_id` should be an integer"):
            feature_view.FeatureView.clean(
                feature_store_id="99",
                feature_view_name="fv_name",
                feature_view_version=1,
            )

        mock_delete.assert_not_called()

    def test_training_data_passes_normalized_tags(self, mocker):
        # Arrange
        from hopsworks_common.tag import Tag

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="test_fv", featurestore_id=99, query=fg1.select_all(), version=1
        )
        get_training_data = mocker.patch.object(
            fv._feature_view_engine,
            "_get_training_data",
            side_effect=lambda self, read_options, training_dataset_obj, **kwargs: (
                training_dataset_obj,
                "df",
            ),
        )
        mocker.patch.object(fv, "update_last_accessed_training_dataset")

        # Act: a dict tag is normalized before reaching the training dataset.
        fv.training_data(tags={"name": "team", "value": "fraud"})

        # Assert
        td = get_training_data.call_args.kwargs["training_dataset_obj"]
        assert len(td._tags) == 1
        assert isinstance(td._tags[0], Tag)
        assert (td._tags[0].name, td._tags[0].value) == ("team", "fraud")

    def test_train_test_split_passes_normalized_tags(self, mocker):
        # Arrange
        from hopsworks_common.tag import Tag

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="test_fv", featurestore_id=99, query=fg1.select_all(), version=1
        )
        get_training_data = mocker.patch.object(
            fv._feature_view_engine,
            "_get_training_data",
            side_effect=lambda self, read_options, training_dataset_obj, **kwargs: (
                training_dataset_obj,
                "df",
            ),
        )
        mocker.patch.object(fv, "update_last_accessed_training_dataset")

        # Act
        fv.train_test_split(test_size=0.2, tags=[Tag(name="team", value="fraud")])

        # Assert
        td = get_training_data.call_args.kwargs["training_dataset_obj"]
        assert [(t.name, t.value) for t in td._tags] == [("team", "fraud")]

    def test_train_validation_test_split_passes_normalized_tags(self, mocker):
        # Arrange
        from hopsworks_common.tag import Tag

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        fv = feature_view.FeatureView(
            name="test_fv", featurestore_id=99, query=fg1.select_all(), version=1
        )
        get_training_data = mocker.patch.object(
            fv._feature_view_engine,
            "_get_training_data",
            side_effect=lambda self, read_options, training_dataset_obj, **kwargs: (
                training_dataset_obj,
                "df",
            ),
        )
        mocker.patch.object(fv, "update_last_accessed_training_dataset")

        # Act
        fv.train_validation_test_split(
            validation_size=0.2,
            test_size=0.2,
            tags=[{"name": "team", "value": "fraud"}],
        )

        # Assert
        td = get_training_data.call_args.kwargs["training_dataset_obj"]
        assert isinstance(td._tags[0], Tag)
        assert [(t.name, t.value) for t in td._tags] == [("team", "fraud")]


class TestFeatureViewExecuteOdts:
    def test_execute_odts_with_transformations(self, mocker):
        import pandas as pd
        from hsfs.hopsworks_udf import udf
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_one(feature):
            return feature + 1

        odt = TransformationFunction(
            featurestore_id=10,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.ON_DEMAND,
        )
        odts_list = [odt("fg1_feature")]

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        # Mock the property since it's computed from features
        mocker.patch.object(
            type(fv),
            "_on_demand_transformation_functions",
            new_callable=mocker.PropertyMock,
            return_value=odts_list,
        )

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
            side_effect=lambda **kwargs: kwargs["data"],
        )

        # Test with DataFrame (offline)
        df_test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})
        result_df = fv.execute_odts(data=df_test_data, online=False)

        mock_apply.assert_called_with(
            execution_graph=fv._on_demand_transformation_execution_graph,
            data=df_test_data,
            online=False,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )
        pd.testing.assert_frame_equal(result_df, df_test_data)

        # Test with dict (online)
        dict_test_data = {"fg1_feature": 1.0}
        result_dict = fv.execute_odts(data=dict_test_data, online=True)

        mock_apply.assert_called_with(
            execution_graph=fv._on_demand_transformation_execution_graph,
            data=dict_test_data,
            online=True,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )
        assert result_dict == dict_test_data

    def test_execute_odts_with_transformation_context_and_request_parameters(
        self, mocker
    ):
        import pandas as pd
        from hsfs.hopsworks_udf import udf
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_context_value(feature, context):
            return feature + context["value"]

        odt = TransformationFunction(
            featurestore_id=10,
            hopsworks_udf=add_context_value,
            transformation_type=TransformationType.ON_DEMAND,
        )
        odts_list = [odt("fg1_feature")]

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        mocker.patch.object(
            type(fv),
            "_on_demand_transformation_functions",
            new_callable=mocker.PropertyMock,
            return_value=odts_list,
        )

        context = {"value": 10}
        request_params = {"param1": "value1"}

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
            side_effect=lambda **kwargs: kwargs["data"],
        )

        # Test with DataFrame (offline) and transformation_context
        df_test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})
        result_df = fv.execute_odts(
            data=df_test_data, online=False, transformation_context=context
        )

        mock_apply.assert_called_with(
            execution_graph=fv._on_demand_transformation_execution_graph,
            data=df_test_data,
            online=False,
            transformation_context=context,
            request_parameters=None,
            n_processes=None,
        )
        pd.testing.assert_frame_equal(result_df, df_test_data)

        # Test with dict (online) and request_parameters
        dict_test_data = {"fg1_feature": 1.0}
        result_dict = fv.execute_odts(
            data=dict_test_data, online=True, request_parameters=request_params
        )

        mock_apply.assert_called_with(
            execution_graph=fv._on_demand_transformation_execution_graph,
            data=dict_test_data,
            online=True,
            transformation_context=None,
            request_parameters=request_params,
            n_processes=None,
        )
        assert result_dict == dict_test_data

    def test_execute_odts_no_transformations(self, mocker, caplog):
        import logging

        import pandas as pd

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        # Mock empty list - no ODTs attached
        mocker.patch.object(
            type(fv),
            "_on_demand_transformation_functions",
            new_callable=mocker.PropertyMock,
            return_value=[],
        )

        test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
        )

        # Act
        with caplog.at_level(logging.INFO):
            result = fv.execute_odts(data=test_data, online=False)

        # Assert
        mock_apply.assert_not_called()
        assert (
            "No on-demand transformation functions attached to the feature view"
            in caplog.text
        )
        pd.testing.assert_frame_equal(result, test_data)

    @pytest.mark.parametrize("execution_mode", ["python", "pandas", "default"])
    def test_execute_odts_execution_modes(self, mocker, execution_mode):
        import pandas as pd
        from hsfs.hopsworks_udf import udf
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int, mode=execution_mode)
        def add_one(feature):
            return feature + 1

        odt = TransformationFunction(
            featurestore_id=10,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.ON_DEMAND,
        )
        odts_list = [odt("fg1_feature")]

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        mocker.patch.object(
            type(fv),
            "_on_demand_transformation_functions",
            new_callable=mocker.PropertyMock,
            return_value=odts_list,
        )

        if execution_mode == "default":
            online_test_data = {"fg1_feature": 1.0}
            offline_test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})
        elif execution_mode == "python":
            online_test_data = offline_test_data = {"fg1_feature": 1.0}
        elif execution_mode == "pandas":
            online_test_data = offline_test_data = pd.DataFrame(
                {"fg1_feature": [1.0, 2.0, 3.0]}
            )

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
            side_effect=lambda **kwargs: kwargs["data"],
        )

        # Act - online
        fv.execute_odts(data=online_test_data, online=True)

        # Assert - online
        mock_apply.assert_called_with(
            execution_graph=fv._on_demand_transformation_execution_graph,
            data=online_test_data,
            online=True,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )

        # Act - offline
        fv.execute_odts(data=offline_test_data, online=False)

        # Assert - offline
        mock_apply.assert_called_with(
            execution_graph=fv._on_demand_transformation_execution_graph,
            data=offline_test_data,
            online=False,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )


class TestFeatureViewExecuteMdts:
    def test_execute_mdts_with_transformations(self, mocker):
        import pandas as pd
        from hsfs.hopsworks_udf import udf
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_one(feature):
            return feature + 1

        mdt = TransformationFunction(
            featurestore_id=10,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[mdt("fg1_feature")],
        )

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
            side_effect=lambda **kwargs: kwargs["data"],
        )

        # Test with DataFrame (offline)
        df_test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})
        result_df = fv.execute_mdts(data=df_test_data, online=False)

        mock_apply.assert_called_with(
            execution_graph=fv._model_dependent_transformation_execution_graph,
            data=df_test_data,
            online=False,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )
        pd.testing.assert_frame_equal(result_df, df_test_data)

        # Test with dict (online)
        dict_test_data = {"fg1_feature": 1.0}
        result_dict = fv.execute_mdts(data=dict_test_data, online=True)

        mock_apply.assert_called_with(
            execution_graph=fv._model_dependent_transformation_execution_graph,
            data=dict_test_data,
            online=True,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )
        assert result_dict == dict_test_data

    def test_execute_mdts_with_transformation_context_and_request_parameters(
        self, mocker
    ):
        import pandas as pd
        from hsfs.hopsworks_udf import udf
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_context_value(feature, context):
            return feature + context["value"]

        mdt = TransformationFunction(
            featurestore_id=10,
            hopsworks_udf=add_context_value,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[mdt("fg1_feature")],
        )

        context = {"value": 10}
        request_params = {"param1": "value1"}

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
            side_effect=lambda **kwargs: kwargs["data"],
        )

        # Test with DataFrame (offline) and transformation_context
        df_test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})
        result_df = fv.execute_mdts(
            data=df_test_data, online=False, transformation_context=context
        )

        mock_apply.assert_called_with(
            execution_graph=fv._model_dependent_transformation_execution_graph,
            data=df_test_data,
            online=False,
            transformation_context=context,
            request_parameters=None,
            n_processes=None,
        )
        pd.testing.assert_frame_equal(result_df, df_test_data)

        # Test with dict (online) and request_parameters
        dict_test_data = {"fg1_feature": 1.0}
        result_dict = fv.execute_mdts(
            data=dict_test_data, online=True, request_parameters=request_params
        )

        mock_apply.assert_called_with(
            execution_graph=fv._model_dependent_transformation_execution_graph,
            data=dict_test_data,
            online=True,
            transformation_context=None,
            request_parameters=request_params,
            n_processes=None,
        )
        assert result_dict == dict_test_data

    def test_execute_mdts_with_statistics(self, mocker):
        import pandas as pd
        from hsfs.hopsworks_udf import udf
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )
        from hsfs.transformation_statistics import TransformationStatistics

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        stats = TransformationStatistics("feature")

        @udf(float, mode="pandas")
        def normalize(feature, statistics=stats):
            return (feature - statistics.feature.mean) / statistics.feature.std_dev

        mdt = TransformationFunction(
            featurestore_id=10,
            hopsworks_udf=normalize,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[mdt("fg1_feature")],
        )

        test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})
        expected_result = pd.DataFrame(
            {"fg1_feature": [1.0, 2.0, 3.0], "normalize_fg1_feature_": [-1.0, 0.0, 1.0]}
        )

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
            return_value=expected_result,
        )

        # Act
        result = fv.execute_mdts(data=test_data, online=False)

        # Assert
        mock_apply.assert_called_once_with(
            execution_graph=fv._model_dependent_transformation_execution_graph,
            data=test_data,
            online=False,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )
        assert result is expected_result

    def test_execute_mdts_no_transformations(self, mocker, caplog):
        import logging

        import pandas as pd

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[],
        )

        test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
        )

        # Act
        with caplog.at_level(logging.INFO):
            result = fv.execute_mdts(data=test_data, online=False)

        # Assert
        mock_apply.assert_not_called()
        assert (
            "No model dependent transformation functions attached to the feature view"
            in caplog.text
        )
        pd.testing.assert_frame_equal(result, test_data)

    @pytest.mark.parametrize("execution_mode", ["python", "pandas", "default"])
    def test_execute_mdts_execution_modes(self, mocker, execution_mode):
        import pandas as pd
        from hsfs.hopsworks_udf import udf
        from hsfs.transformation_function import (
            TransformationFunction,
            TransformationType,
        )

        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int, mode=execution_mode)
        def add_one(feature):
            return feature + 1

        mdt = TransformationFunction(
            featurestore_id=10,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[mdt("fg1_feature")],
        )

        if execution_mode == "default":
            online_test_data = {"fg1_feature": 1.0}
            offline_test_data = pd.DataFrame({"fg1_feature": [1.0, 2.0, 3.0]})
        elif execution_mode == "python":
            online_test_data = offline_test_data = {"fg1_feature": 1.0}
        elif execution_mode == "pandas":
            online_test_data = offline_test_data = pd.DataFrame(
                {"fg1_feature": [1.0, 2.0, 3.0]}
            )

        mock_apply = mocker.patch.object(
            fv._feature_view_engine,
            "_apply_transformations",
            side_effect=lambda **kwargs: kwargs["data"],
        )

        # Act - online
        fv.execute_mdts(data=online_test_data, online=True)

        # Assert - online
        mock_apply.assert_called_with(
            execution_graph=fv._model_dependent_transformation_execution_graph,
            data=online_test_data,
            online=True,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )

        # Act - offline
        fv.execute_mdts(data=offline_test_data, online=False)

        # Assert - offline
        mock_apply.assert_called_with(
            execution_graph=fv._model_dependent_transformation_execution_graph,
            data=offline_test_data,
            online=False,
            transformation_context=None,
            request_parameters=None,
            n_processes=None,
        )


class TestFeatureViewVisualizeTransformations:
    def _make_fv_with_odts(self, mocker, odts_list):
        """Helper: create a FeatureView and wire up ODTs."""
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )
        mocker.patch.object(
            type(fv),
            "_on_demand_transformation_functions",
            new_callable=mocker.PropertyMock,
            return_value=odts_list,
        )
        return fv

    def test_visualize_transformations_model_dependent(self, mocker):
        from hsfs import transformation_function

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        @udf(int)
        def add_one(col1):
            return col1 + 1

        tf1 = transformation_function.TransformationFunction(
            99,
            hopsworks_udf=add_one,
            transformation_type=TransformationType.MODEL_DEPENDENT,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
            transformation_functions=[tf1],
        )

        # visualize() returns None, so verify via _to_mermaid on the DAG
        src = fv._model_dependent_transformation_execution_graph._to_mermaid()
        assert "add_one" in src
        assert "Input Features" in src
        assert "Output Features" in src
        # Also verify visualize_transformations doesn't raise
        fv.visualize_transformations(kind="model_dependent", mode="text")

    def test_visualize_transformations_invalid_kind(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")

        fv = feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features(),
            featurestore_id=99,
            featurestore_name="test_fs",
        )

        with pytest.raises(ValueError, match="Invalid kind"):
            fv.visualize_transformations(kind="invalid")


class TestFeatureViewTrainingDatasetVersionResolution:
    """The transformed schema of a feature view with a one_hot_encoder depends on the training statistics.

    `get_training_dataset_schema()` raises without a version for such a feature view, which is why feature logging was impossible on it.
    These tests pin which version the derived feature names are resolved against, and that switching versions is noticed.
    """

    def _feature_view(self, mocker, one_hot: bool = True):
        """A feature view that one-hot encodes a feature, unless asked for one that does not.

        Only a one_hot_encoder makes the schema depend on the training statistics, so it is what makes the version matter at all.
        """
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        return feature_view.FeatureView(
            name="fv_name",
            query=fg1.select_features().join(fg2.select_features()),
            featurestore_id=99,
            featurestore_name="test_fs",
            inference_helper_columns=["fg1_inference_helper", "fg2_inference_helper"],
            training_helper_columns=["fg1_training_helper", "fg2_training_helper"],
            labels=["label"],
            transformation_functions=(
                [one_hot_encoder("fg2_feature")] if one_hot else []
            ),
        )

    def _one_hot_schema(self, *categories):
        """A schema shaped like a one-hot encoded training dataset.

        The encoded column set is what differs between training dataset versions, which is exactly what a version-blind lookup gets wrong.
        """
        return [
            training_dataset_feature.TrainingDatasetFeature(
                name="fg1_feature", type="float"
            ),
            *[
                training_dataset_feature.TrainingDatasetFeature(
                    name=f"fg2_feature_{category}", type="int"
                )
                for category in categories
            ],
            training_dataset_feature.TrainingDatasetFeature(
                name="fg1_inference_helper", type="int"
            ),
            training_dataset_feature.TrainingDatasetFeature(
                name="fg1_training_helper", type="int"
            ),
            training_dataset_feature.TrainingDatasetFeature(
                name="label", type="int", label=True
            ),
        ]

    def _schema_per_version(self, mocker, fv, schemas):
        """Mock `get_training_dataset_schema` so each version answers with its own column set.

        A version with no entry raises the way the backend does for an unspecified version, so a lookup that forgets the version fails the test loudly instead of silently picking the wrong columns.
        """

        def get_schema(training_dataset_version=None):
            if training_dataset_version not in schemas:
                raise FeatureStoreException(
                    "The feature view includes the one_hot_encoder transformation function. "
                    "Please specify the version of the training dataset."
                )
            return schemas[training_dataset_version]

        return mocker.patch.object(
            fv, "get_training_dataset_schema", side_effect=get_schema
        )

    def test_serving_version_is_used(self, mocker):
        """`init_serving(training_dataset_version=2)` records the version, so the schema lookup has one to use."""
        # Arrange
        fv = self._feature_view(mocker)
        schema = self._schema_per_version(mocker, fv, {2: self._one_hot_schema("a")})
        fv._serving_training_dataset_version = 2

        # Act
        names = fv._transformed_feature_names

        # Assert
        assert names == ["fg1_feature", "fg2_feature_a"]
        schema.assert_called_once_with(2)

    def test_batch_scoring_version_is_used(self, mocker):
        """Batch scoring records its own version, and nothing else does on that path."""
        # Arrange
        fv = self._feature_view(mocker)
        schema = self._schema_per_version(mocker, fv, {3: self._one_hot_schema("b")})
        batch_scoring_server = mocker.MagicMock()
        batch_scoring_server.training_dataset_version = 3
        fv._FeatureView__batch_scoring_server = batch_scoring_server

        # Act
        names = fv._transformed_feature_names

        # Assert
        assert names == ["fg1_feature", "fg2_feature_b"]
        schema.assert_called_once_with(3)

    def test_last_accessed_version_is_the_final_fallback(self, mocker):
        """Neither serving nor batch scoring was initialised, but the feature view still remembers what it last read."""
        # Arrange
        fv = self._feature_view(mocker)
        schema = self._schema_per_version(mocker, fv, {4: self._one_hot_schema("c")})
        fv._last_accessed_training_dataset = 4

        # Act
        names = fv._transformed_feature_names

        # Assert
        assert names == ["fg1_feature", "fg2_feature_c"]
        schema.assert_called_once_with(4)

    def test_an_explicit_version_wins_over_serving_state(self, mocker):
        """The version `log()` resolved has to be the version the columns come from.

        `log(training_dataset_version=...)` and `model.training_dataset_version` both override serving state when stamping the log, so a schema taken from serving state would label the row with one training dataset's columns and stamp it with another's.
        """
        # Arrange
        fv = self._feature_view(mocker)
        schema = self._schema_per_version(
            mocker,
            fv,
            {2: self._one_hot_schema("a"), 5: self._one_hot_schema("x", "y")},
        )
        fv._serving_training_dataset_version = 2

        # Act
        names = fv._get_transformed_feature_names(5)

        # Assert
        assert names == ["fg1_feature", "fg2_feature_x", "fg2_feature_y"]
        schema.assert_called_once_with(5)

    def test_an_explicit_version_is_used_on_a_fresh_feature_view(self, mocker):
        """The reported reproduction: nothing has been initialised and nothing accessed, only `log(training_dataset_version=3)`.

        Every other source of a version is empty here, so a resolver that ignores the explicit one asks for `None` and a one-hot feature view raises the exact error this fix targets.
        """
        # Arrange
        fv = self._feature_view(mocker)
        schema = self._schema_per_version(mocker, fv, {3: self._one_hot_schema("z")})

        # Act
        names = fv._get_transformed_feature_names(3)

        # Assert
        assert names == ["fg1_feature", "fg2_feature_z"]
        schema.assert_called_once_with(3)

    def test_log_forwards_its_resolved_version_to_the_engine(self, mocker):
        """`log()` owns the resolution order, and what it resolves is what the engine has to receive.

        Together with the engine-side test that the received version reaches the three name lookups, this closes the loop between the version stamped on the row and the columns the row is written under.
        """
        # Arrange
        fv = self._feature_view(mocker)
        fv._serving_training_dataset_version = 2
        mocker.patch.object(
            type(fv),
            "logging_enabled",
            new_callable=mocker.PropertyMock,
            return_value=True,
        )
        mocker.patch.object(
            type(fv),
            "feature_logging",
            new_callable=mocker.PropertyMock,
            return_value=mocker.MagicMock(),
        )
        log_features = mocker.patch.object(fv._feature_view_engine, "_log_features")

        # Act
        fv.log(untransformed_features=[[1]], training_dataset_version=3)

        # Assert: the explicit version beats the initialised one, all the way down.
        assert log_features.call_args.kwargs["training_dataset_version"] == 3

    def test_labels_and_untransformed_names_take_the_explicit_version_too(self, mocker):
        """All three derived name sets are read side by side when a row is logged, so all three have to agree on the version."""
        # Arrange
        fv = self._feature_view(mocker)
        self._schema_per_version(
            mocker,
            fv,
            {2: self._one_hot_schema("a"), 5: self._one_hot_schema("x", "y")},
        )
        fv._serving_training_dataset_version = 2

        # Act
        fv.schema = [
            training_dataset_feature.TrainingDatasetFeature(
                name="fg1_feature", type="float"
            ),
            training_dataset_feature.TrainingDatasetFeature(
                name="fg2_feature", type="string"
            ),
            training_dataset_feature.TrainingDatasetFeature(
                name="fg1_inference_helper", type="int"
            ),
            training_dataset_feature.TrainingDatasetFeature(
                name="label", type="int", label=True
            ),
        ]
        labels = fv._get_label_column_names(5)
        untransformed = fv._get_untransformed_feature_names(5)

        # Assert: the untransformed names come from the feature view's own features, but which of them is a label is read from the version asked for.
        assert labels == ["label"]
        assert untransformed == ["fg1_feature", "fg2_feature"]

    def test_switching_versions_refreshes_the_derived_names(self, mocker):
        """Re-initialising serving against a different training dataset must not keep serving the previous schema.

        The names are cached because logging reads them on every row, and a cache that ignores the version is how the stale-column bug would come back.
        """
        # Arrange
        fv = self._feature_view(mocker)
        schema = self._schema_per_version(
            mocker,
            fv,
            {2: self._one_hot_schema("a"), 5: self._one_hot_schema("x", "y")},
        )

        # Act
        fv._serving_training_dataset_version = 2
        before = fv._transformed_feature_names
        fv._serving_training_dataset_version = 5
        after = fv._transformed_feature_names

        # Assert
        assert before == ["fg1_feature", "fg2_feature_a"]
        assert after == ["fg1_feature", "fg2_feature_x", "fg2_feature_y"]
        assert schema.call_count == 2

    def test_the_schema_is_fetched_once_per_version(self, mocker):
        """Feature logging asks for these names on every logged row, so the fetch has to be cached, and cached per version rather than globally."""
        # Arrange
        fv = self._feature_view(mocker)
        schema = self._schema_per_version(
            mocker,
            fv,
            {2: self._one_hot_schema("a"), 5: self._one_hot_schema("x", "y")},
        )
        fv._serving_training_dataset_version = 2

        # Act
        for _ in range(3):
            fv._get_transformed_feature_names(2)
            fv._get_transformed_feature_names(5)
            fv._get_label_column_names(2)
            fv._get_untransformed_feature_names(5)

        # Assert: one fetch for version 2 and one for version 5, not one per access.
        assert schema.call_count == 2
        assert sorted(call.args[0] for call in schema.call_args_list) == [2, 5]

    def test_init_serving_records_the_version_it_actually_uses(self, mocker):
        """`init_serving()` with no version defaults to 1 and serves version 1.

        It used to record `None` instead, because the attribute was set before the default was applied.
        Feature logging reads that attribute for both the schema and the `td_version` stamped on the row, so a row served against version 1 was stamped with whatever the feature view had last accessed.
        """
        # Arrange
        fv = self._feature_view(mocker)
        mocker.patch.object(fv, "init_batch_scoring")
        mocker.patch.object(fv._vector_server, "_init_serving")
        mocker.patch.object(fv, "_get_embedding_fgs", return_value=[])
        mocker.patch.object(fv, "_warmup_transformation_workers")

        # Act
        with pytest.warns(VersionWarning):
            fv.init_serving()

        # Assert
        assert fv._serving_training_dataset_version == 1

    def test_init_serving_records_an_explicit_version(self, mocker):
        # Arrange
        fv = self._feature_view(mocker)
        mocker.patch.object(fv, "init_batch_scoring")
        mocker.patch.object(fv._vector_server, "_init_serving")
        mocker.patch.object(fv, "_get_embedding_fgs", return_value=[])
        mocker.patch.object(fv, "_warmup_transformation_workers")

        # Act
        fv.init_serving(training_dataset_version=3)

        # Assert
        assert fv._serving_training_dataset_version == 3

    def test_no_version_is_resolved_when_the_schema_does_not_need_one(self, mocker):
        """A schema with no one_hot_encoder is the same whichever training dataset produced it.

        Asking for a version there is not merely redundant: `get_training_dataset_schema` validates that the version still exists, so resolving one turns a local computation into a request, and into a failure once that training dataset is deleted.
        """
        # Arrange
        fv = self._feature_view(mocker, one_hot=False)
        fv._serving_training_dataset_version = 2
        fv._last_accessed_training_dataset = 4
        schema = mocker.patch.object(
            fv,
            "get_training_dataset_schema",
            return_value=[
                training_dataset_feature.TrainingDatasetFeature(
                    name="fg1_feature", type="float"
                ),
                training_dataset_feature.TrainingDatasetFeature(
                    name="label", type="int", label=True
                ),
            ],
        )

        # Act
        names = fv._get_transformed_feature_names(5)

        # Assert: no version asked for, even with three of them available.
        assert names == ["fg1_feature"]
        schema.assert_called_once_with(None)


class TestFeatureViewDeploy:
    def test_deploy_builds_predictor_and_deploys(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        fg = feature_group.FeatureGroup(
            name="fg",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[feature.Feature("col1")],
            id=11,
            stream=False,
        )
        fv = feature_view.FeatureView(
            name="fv", featurestore_id=99, query=fg.select_all(), version=2, labels=[]
        )
        for_feature_view = mocker.patch("hsml.predictor.Predictor.for_feature_view")

        result = fv.deploy(
            name="d",
            passed_features=["a"],
            training_dataset_version=3,
            tracing={"enabled": True},
        )

        for_feature_view.assert_called_once_with(
            fv,
            name="d",
            description=None,
            training_dataset_version=3,
            passed_features=["a"],
            schema=None,
            script_file=None,
            resources=None,
            scaling_configuration=None,
            environment=None,
            env_vars=None,
            tags=None,
            feature_logging=None,
            tracing={"enabled": True},
        )
        assert result is for_feature_view.return_value.deploy.return_value


class TestServingKeysAlias:
    """`entry` is the original name for the serving keys and is kept working, with a warning."""

    METHODS = [
        "get_feature_vector",
        "get_feature_vectors",
        "get_inference_helper",
        "get_inference_helpers",
    ]

    @pytest.mark.parametrize("method", METHODS)
    def test_serving_keys_is_first_and_entry_is_last(self, method):
        # Positional callers were passing the serving keys first and must keep working, so
        # serving_keys takes that position and entry moves to the end as a keyword.
        params = list(
            inspect.signature(getattr(feature_view.FeatureView, method)).parameters
        )
        assert params[1] == "serving_keys"
        assert params[-1] == "entry"

    def test_entry_is_returned_with_a_deprecation_warning(self):
        with pytest.warns(DeprecationWarning, match="Use `serving_keys` instead"):
            resolved = feature_view.FeatureView._resolve_serving_keys(
                None, {"id": 1}, "get_feature_vector"
            )
        assert resolved == {"id": 1}

    def test_serving_keys_alone_does_not_warn(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            assert feature_view.FeatureView._resolve_serving_keys(
                {"id": 1}, None, "get_feature_vector"
            ) == {"id": 1}

    def test_both_names_together_are_refused(self):
        # They name one argument, so disagreeing values are a caller bug, not a preference.
        with pytest.raises(
            FeatureStoreException, match="both `serving_keys` and `entry`"
        ):
            feature_view.FeatureView._resolve_serving_keys(
                {"id": 1}, {"id": 2}, "get_feature_vector"
            )

    def test_neither_name_is_passed_through_untouched(self):
        assert (
            feature_view.FeatureView._resolve_serving_keys(
                None, None, "get_feature_vector"
            )
            is None
        )


class TestMaxFeatureAge:
    @pytest.fixture(autouse=True)
    def _engine(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")

    def _fv(self, max_feature_age):
        return feature_view.FeatureView(
            name="test_fv",
            featurestore_id=99,
            query=fg1.select_all(),
            version=1,
            max_feature_age=max_feature_age,
        )

    def test_a_timedelta_goes_on_the_wire_as_seconds(self):
        fv = self._fv(datetime.timedelta(hours=12))
        assert json.loads(fv.json())["maxFeatureAgeSecs"] == 43200

    def test_the_signature_matches_what_is_accepted(self):
        """The annotation is the API reference, so a form it advertises has to work.

        It advertised the withdrawn per-feature-group map, which always raises.
        """
        # Compared as source text, which is both what mkdocstrings renders and all that can be
        # read here: `get_type_hints` cannot resolve this signature, whose other annotations
        # name TYPE_CHECKING-only classes.
        annotation = (
            inspect.signature(feature_view.FeatureView.__init__)
            .parameters["max_feature_age"]
            .annotation
        )
        assert annotation == "timedelta | int | None"

    def test_the_withdrawn_map_form_names_its_replacement(self):
        with pytest.raises(TypeError, match="not a bound per feature group"):
            self._fv({"weather": datetime.timedelta(days=1)})

    def test_it_reads_back_as_a_timedelta(self):
        assert self._fv(datetime.timedelta(days=1)).max_feature_age == (
            datetime.timedelta(days=1)
        )

    def test_unbounded_by_default(self):
        fv = self._fv(None)
        assert fv.max_feature_age is None
        assert "maxFeatureAgeSecs" not in json.loads(fv.json())

    def test_the_bound_is_read_only(self):
        # A bound changed after training would silently skew inference against the training set.
        with pytest.raises(AttributeError):
            self._fv(datetime.timedelta(days=1)).max_feature_age = datetime.timedelta(
                days=2
            )

    @pytest.mark.parametrize(
        "bound", [datetime.timedelta(0), datetime.timedelta(seconds=-1)]
    )
    def test_a_non_positive_bound_is_refused(self, bound):
        with pytest.raises(FeatureStoreException, match="positive duration"):
            self._fv(bound)

    def test_a_number_is_refused(self):
        with pytest.raises(TypeError, match="must be a timedelta"):
            self._fv(3600.0)

    def test_a_refresh_carries_the_bound_without_assigning_the_property(self, mocker):
        # The property has no setter, so a refresh must not go through one.
        fv = self._fv(datetime.timedelta(days=1))
        refreshed = self._fv(datetime.timedelta(hours=1))
        refreshed._serving_keys = [ServingKey(feature_name="primary_key", join_index=0)]
        mocker.patch.object(
            feature_view.FeatureView, "from_response_json", return_value=refreshed
        )
        fv.update_from_response_json({})
        assert fv.max_feature_age == datetime.timedelta(hours=1)


class TestGetRootFg:
    @pytest.fixture(autouse=True)
    def _engine(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")

    def test_it_is_the_left_side_of_the_query(self):
        fv = feature_view.FeatureView(
            name="test_fv",
            featurestore_id=99,
            query=fg1.select_all(),
            version=1,
        )
        assert fv.get_root_fg() is fg1

    def test_a_join_does_not_change_the_root(self):
        # The root is what the view is anchored on, not whichever feature group is joined in.
        fv = feature_view.FeatureView(
            name="test_fv",
            featurestore_id=99,
            query=fg1.select_all().join(fg2.select_all()),
            version=1,
        )
        assert fv.get_root_fg() is fg1

    def test_the_return_type_is_the_base_not_the_subclass(self):
        """The annotation has to admit every root the docstring promises.

        An external feature group and a spine group are siblings of `FeatureGroup`, not
        subclasses, so the narrower annotation made those two roots fail under
        `HOPSWORKS_RUN_WITH_TYPECHECK`, which the CI unit-test job sets.
        """
        hints = typing.get_type_hints(feature_view.FeatureView.get_root_fg)
        assert hints["return"] is feature_group.FeatureGroupBase
        for cls in (
            feature_group.FeatureGroup,
            feature_group.ExternalFeatureGroup,
            feature_group.SpineGroup,
        ):
            assert issubclass(cls, hints["return"])

    def test_an_external_feature_group_root_comes_back(self):
        external = object.__new__(feature_group.ExternalFeatureGroup)
        fv = feature_view.FeatureView(
            name="test_fv",
            featurestore_id=99,
            query=fg1.select_all(),
            version=1,
        )
        fv._query._left_feature_group = external
        assert fv.get_root_fg() is external

    def test_its_event_time_names_the_spine_column(self):
        # This is what makes get_root_fg() useful for building a spine_df.
        fv = feature_view.FeatureView(
            name="test_fv",
            featurestore_id=99,
            query=fg1.select_all(),
            version=1,
        )
        assert fv.get_root_fg().event_time == fg1.event_time


class TestSpineDeprecation:
    @pytest.fixture(autouse=True)
    def _engine(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")

    def test_passing_spine_warns(self):
        with pytest.warns(DeprecationWarning, match="`spine` is deprecated"):
            feature_view.FeatureView._warn_spine_deprecated(
                [{"a": 1}], "get_batch_data"
            )

    def test_not_passing_spine_does_not_warn(self):
        with warnings.catch_warnings():
            warnings.simplefilter("error", DeprecationWarning)
            feature_view.FeatureView._warn_spine_deprecated(None, "get_batch_data")

    def test_the_warning_points_at_spine_df(self):
        with pytest.warns(DeprecationWarning, match="Use `spine_df` instead"):
            feature_view.FeatureView._warn_spine_deprecated([{"a": 1}], "training_data")

    def test_every_method_taking_spine_warns(self):
        # A method that accepts `spine` but never warns is a deprecation with a hole in it.
        import inspect

        missing = []
        for name, member in inspect.getmembers(
            feature_view.FeatureView, predicate=inspect.isfunction
        ):
            try:
                takes_spine = "spine" in inspect.signature(member).parameters
            except (ValueError, TypeError):
                continue
            if not takes_spine:
                continue
            source = inspect.getsource(member)
            if "_warn_spine_deprecated" not in source:
                missing.append(name)
        assert missing == [], f"these accept `spine` but never warn: {missing}"

    def test_every_method_pointing_at_spine_df_accepts_it(self):
        """A deprecation that names a replacement the method does not take is a dead end.

        `recreate_training_dataset` told callers to use `spine_df` and had no such parameter,
        so the only way to follow the advice was to not use the method.
        """
        wrong = []
        for name, member in inspect.getmembers(
            feature_view.FeatureView, predicate=inspect.isfunction
        ):
            doc = inspect.getdoc(member) or ""
            if "use `spine_df` instead" not in doc:
                continue
            if "spine_df" not in inspect.signature(member).parameters:
                wrong.append(name)
        assert wrong == [], f"these point at `spine_df` but do not accept it: {wrong}"


class TestUnknownKeywordArguments:
    """`**kwargs` exists for the deprecated `primary_keys` spelling and swallowed everything else."""

    @pytest.fixture(autouse=True)
    def _client(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")

    def _fv(self):
        return feature_view.FeatureView(
            name="test_fv", featurestore_id=99, query=fg1.select_all(), version=1
        )

    def test_the_withdrawn_prediction_times_argument_names_its_replacement(self):
        with pytest.raises(TypeError, match="PredictionTimes.cross"):
            self._fv().get_batch_data(prediction_times=["2026-09-16"])

    def test_a_misspelled_argument_is_refused(self):
        with pytest.raises(TypeError, match="spine_dff"):
            self._fv().get_batch_data(spine_dff=[{"id": 1}])

    def test_the_deprecated_primary_keys_spelling_still_passes(self, mocker):
        fv = self._fv()
        engine = mocker.patch.object(fv, "_feature_view_engine")
        fv.get_batch_data(primary_keys=True)
        # The engine takes it positionally, after the read options and the spine group.
        assert engine._get_batch_data.call_args.args[7] is True

    def test_it_covers_the_training_data_methods_too(self):
        with pytest.raises(TypeError, match="PredictionTimes.cross"):
            self._fv().training_data(prediction_times=["2026-09-16"])


class TestRecreateTrainingDataset:
    @pytest.fixture(autouse=True)
    def _engine(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")

    def test_the_spine_reaches_the_engine(self, mocker):
        # Without it the dataset is rebuilt anchored on the root feature group, since the
        # frame is not recorded with the training dataset.
        fv = feature_view.FeatureView(
            name="test_fv", featurestore_id=99, query=fg1.select_all(), version=1
        )
        engine = mocker.patch.object(fv, "_feature_view_engine")
        engine._recreate_training_dataset.return_value = (mocker.MagicMock(), "job")
        mocker.patch.object(fv, "update_last_accessed_training_dataset")
        frame = [{"id": 1}]

        fv.recreate_training_dataset(training_dataset_version=3, spine_df=frame)

        assert engine._recreate_training_dataset.call_args.kwargs["spine_df"] is frame
