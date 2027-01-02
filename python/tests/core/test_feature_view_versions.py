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

import copy
import pickle
import threading
from types import SimpleNamespace

import pandas as pd
import pytest
from hsfs import engine, feature_group, feature_view
from hsfs.builtin_transformations import one_hot_encoder, standard_scaler
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.core.feature_view_engine import FeatureViewEngine
from hsfs.core.transformation_function_engine import TransformationFunctionEngine
from hsfs.engine import python
from hsfs.feature import Feature
from hsfs.hopsworks_udf import udf
from hsfs.training_dataset_feature import TrainingDatasetFeature
from hsfs.transformation_statistics import TransformationStatistics


CATEGORIES = {1: ["a", "b"], 2: ["a", "b", "c"]}


@udf(float, mode="python")
def above_mean(amount, context, statistics=TransformationStatistics("amount")):  # noqa: B008
    return amount - statistics.amount.mean + context.get("offset", 0)


@udf(int, mode="python")
def inc(amount, context):
    return amount + context.get("step", 1)


@pytest.fixture(autouse=True)
def python_engine(mocker):
    mocker.patch("hopsworks_common.client._get_instance")
    mocker.patch("hsfs.engine._get_type", return_value="python")
    mocker.patch.object(engine, "_get_instance", return_value=python.Engine())


def _statistics(version):
    """Training dataset version N has the mean N and, for version 2, one category more."""
    return SimpleNamespace(
        feature_descriptive_statistics=[
            FeatureDescriptiveStatistics(
                feature_name="amount", mean=float(version), stddev=1.0
            ),
            FeatureDescriptiveStatistics(
                feature_name="kind",
                extended_statistics={"unique_values": CATEGORIES[version]},
            ),
        ]
    )


@pytest.fixture
def make_view(mocker):
    def make(*functions):
        group = feature_group.FeatureGroup(
            name="group",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            features=[Feature("amount", type="double"), Feature("kind", type="string")],
            id=11,
            stream=False,
        )
        view = feature_view.FeatureView(
            name="view",
            version=1,
            featurestore_id=99,
            query=group.select_all(),
            transformation_functions=list(functions),
        )
        view.schema = [
            TrainingDatasetFeature(name="amount", type="double"),
            TrainingDatasetFeature(name="kind", type="string"),
        ]
        mocker.patch.object(
            view._statistics_engine,
            "_get",
            side_effect=lambda *_, training_dataset_version, **__: _statistics(
                training_dataset_version
            ),
        )
        return view

    return make


def _init(view, server, version):
    """Initialise a server's transformations, without the online store."""
    server._init_transformation(view, version)


def _run(server, amount=10.0, kind="a"):
    row = TransformationFunctionEngine._apply_transformation_functions(
        execution_graph=server._model_dependent_transformation_functions_execution_graph,
        data=[{"amount": amount, "kind": kind}],
        online=True,
        expected_features=set(server.transformed_feature_vector_col_name),
    )[0]
    return [row[name] for name in server.transformed_feature_vector_col_name]


class TestVersionsOfOneFeatureView:
    def test_serving_and_batch_scoring_keep_their_own_version(self, make_view):
        view = make_view(standard_scaler("amount").alias("scaled"))

        _init(view, view._vector_server, 1)
        _init(view, view._batch_scoring_server, 2)

        assert _run(view._vector_server)[-1] == 9.0
        assert _run(view._batch_scoring_server)[-1] == 8.0

    def test_two_initialisations_at_the_same_time(self, make_view):
        view = make_view(standard_scaler("amount").alias("scaled"))
        read = view._statistics_engine._get.side_effect

        def batch_scoring_comes_between(*args, training_dataset_version, **kwargs):
            if training_dataset_version == 1:
                _init(view, view._batch_scoring_server, 2)
            return read(
                *args, training_dataset_version=training_dataset_version, **kwargs
            )

        view._statistics_engine._get.side_effect = batch_scoring_comes_between
        _init(view, view._vector_server, 1)

        assert _run(view._vector_server)[-1] == 9.0
        assert _run(view._batch_scoring_server)[-1] == 8.0

    def test_reading_the_schema_of_another_version(self, make_view):
        view = make_view(
            standard_scaler("amount").alias("scaled"), one_hot_encoder("kind")
        )
        _init(view, view._vector_server, 1)
        served = _run(view._vector_server, kind="b")
        transformed = view.execute_mdts({"amount": 10.0, "kind": "b"}, online=True)

        schema = FeatureViewEngine(99)._training_schema_for_version(view, 2)

        assert len(schema) == len(served) + 1
        assert _run(view._vector_server, kind="b") == served
        assert (
            view.execute_mdts({"amount": 10.0, "kind": "b"}, online=True) == transformed
        )

    def test_computing_the_statistics_of_new_training_data(self, make_view, mocker):
        view = make_view(standard_scaler("amount").alias("scaled"))
        _init(view, view._vector_server, 1)
        mocker.patch.object(
            TransformationFunctionEngine,
            "_compute_transformation_fn_statistics",
            return_value=_statistics(2),
        )

        frame = TransformationFunctionEngine._fit_transform_train(
            mocker.Mock(), view, pd.DataFrame({"amount": [10.0], "kind": ["a"]})
        )

        assert frame["scaled"].tolist() == [8.0]
        assert _run(view._vector_server)[-1] == 9.0

    def test_transform_applies_the_version_initialised_last(self, make_view):
        view = make_view(standard_scaler("amount").alias("scaled"))

        for version, scaled in ((1, 9.0), (2, 8.0), (1, 9.0)):
            _init(view, view._vector_server, version)
            row = view.execute_mdts({"amount": 10.0}, online=True)
            assert row["scaled"] == scaled

    def test_one_server_initialised_again_with_other_categories(self, make_view):
        view = make_view(one_hot_encoder("kind"))
        server = view._vector_server

        for version, encoded in (
            (1, [False, False]),
            (2, [False, False, True]),
            (1, [False, False]),
        ):
            _init(view, server, version)
            assert _run(server, kind="c")[1:] == encoded

    def test_the_schema_has_the_columns_of_the_vector(self, make_view):
        view = make_view(one_hot_encoder("kind"))

        for version in (1, 2, 1):
            _init(view, view._vector_server, version)
            schema = FeatureViewEngine(99)._training_schema_for_version(view, version)
            assert [
                feature.name for feature in schema
            ] == view._vector_server.transformed_feature_vector_col_name


class TestFailedInitialisation:
    def test_the_feature_view_keeps_its_statistics(self, make_view):
        view = make_view(
            standard_scaler("amount").alias("scaled"), one_hot_encoder("kind")
        )
        _init(view, view._vector_server, 1)
        row = {"amount": 10.0, "kind": "b"}
        before = view.execute_mdts(dict(row), online=True)
        statistics = _statistics(2)
        statistics.feature_descriptive_statistics[1] = FeatureDescriptiveStatistics(
            feature_name="kind"
        )
        view._statistics_engine._get.side_effect = None
        view._statistics_engine._get.return_value = statistics

        with pytest.raises(TypeError):
            _init(view, view._vector_server, 2)

        assert view.execute_mdts(dict(row), online=True) == before

    def test_batch_scoring_keeps_the_version_before(self, make_view):
        view = make_view(standard_scaler("amount").alias("scaled"))
        view.init_batch_scoring(1)
        view._statistics_engine._get.side_effect = None
        view._statistics_engine._get.return_value = None

        with pytest.raises(ValueError, match="No statistics available"):
            view.init_batch_scoring(2)

        assert view._batch_scoring_server.training_dataset_version == 1
        assert view._serving_training_dataset_version == 1
        assert _run(view._batch_scoring_server)[-1] == 9.0


class TestContextOfAServer:
    def test_what_a_function_writes_does_not_reach_the_next_request(self, make_view):
        @udf(float, mode="python")
        def first(amount, context):
            return context.setdefault("first", amount)

        view = make_view(first("amount").alias("out"))
        _init(view, view._vector_server, None)

        assert [_run(view._vector_server, amount)[-1] for amount in (10.0, 99.0)] == [
            10.0,
            99.0,
        ]

    @pytest.mark.parametrize("function", [above_mean, inc])
    def test_a_context_set_later_applies(self, make_view, function):
        view = make_view(function("amount").alias("out"))
        _init(view, view._vector_server, 1)
        before = _run(view._vector_server)[-1]

        getattr(view, function.function_name).transformation_context = {
            "offset": 100,
            "step": 101,
        }

        assert _run(view._vector_server)[-1] == before + 100

    @pytest.mark.parametrize(
        "duplicate", [copy.deepcopy, lambda pair: pickle.loads(pickle.dumps(pair))]
    )
    def test_the_context_is_still_shared_in_a_copy_of_both(self, duplicate):
        function = above_mean("amount")
        function.transformation_context = {"offset": 1}
        own = function._copy_sharing_context()

        function, own = duplicate((function, own))
        function.transformation_context = {"offset": 2}

        assert own.transformation_context == {"offset": 2}

    def test_a_context_that_cannot_be_copied(self, make_view):
        view = make_view(above_mean("amount").alias("out"))
        view.above_mean.transformation_context = {
            "offset": 1,
            "lock": threading.Lock(),
        }

        _init(view, view._vector_server, 1)

        assert _run(view._vector_server)[-1] == 10.0

    def test_only_functions_with_statistics_are_copied(self, make_view):
        view = make_view(above_mean("amount").alias("a"), inc("amount").alias("b"))

        functions = TransformationFunctionEngine._get_ready_to_use_transformation_fns(
            view, 1
        )

        assert functions[0] is not view.transformation_functions[0]
        assert functions[1] is view.transformation_functions[1]


class TestLoggedVersion:
    @pytest.fixture
    def logged(self, make_view, mocker):
        view = make_view(standard_scaler("amount").alias("scaled"))
        for name, value in (
            ("logging_enabled", True),
            ("feature_logging", mocker.MagicMock()),
        ):
            mocker.patch.object(
                type(view), name, new_callable=mocker.PropertyMock, return_value=value
            )
        log_features = mocker.patch.object(view._feature_view_engine, "_log_features")

        def version(*args, **kwargs):
            view.log(*args, **kwargs)
            return log_features.call_args.kwargs["training_dataset_version"]

        return view, version

    def _online(self, mocker, view, version):
        """The serving server of the view, over a mocked online store."""
        row = {"amount": 10.0, "kind": "a"}
        server = view._vector_server
        _init(view, server, version)
        server._serving_initialized = True
        server._ronsql_statements = []
        server._ronsql_batch_statements = []
        server._feature_view_logging_enabled = True
        server._root_feature_group = SimpleNamespace(event_time=None)
        mocker.patch.object(
            server, "_which_client_and_ensure_initialised", return_value="rest"
        )
        mocker.patch.object(server, "_raise_transformation_warnings")
        mocker.patch.object(
            server, "_validate_entry", side_effect=lambda entry, **_: entry
        )
        mocker.patch.object(
            type(server), "rest_client_engine", new_callable=mocker.PropertyMock
        ).return_value = mocker.MagicMock(
            **{
                "_get_single_feature_vector.return_value": row,
                "_get_batch_feature_vectors.return_value": [row],
            }
        )
        return server

    @pytest.mark.parametrize("batch", [False, True])
    def test_a_vector_is_logged_with_the_version_that_made_it(
        self, logged, mocker, batch
    ):
        view, version = logged
        server = self._online(mocker, view, 1)
        if batch:
            vector = server._get_feature_vectors(
                entries=[{"id": 1}],
                vector_db_features=[],
                return_type="list",
                logging_data=True,
            )
        else:
            vector = server._get_feature_vector(
                entry={"id": 1},
                vector_db_features={},
                return_type="list",
                logging_data=True,
            )
        # Batch scoring with another version comes between the read and the log.
        _init(view, view._batch_scoring_server, 2)
        view._serving_training_dataset_version = 2

        assert version(vector) == 1
        assert version(vector, training_dataset_version=3) == 3
        assert version(untransformed_features=[[1.0, "a"]]) == 2

    def test_a_view_without_transformations(self, make_view, mocker):
        view = make_view()
        server = self._online(mocker, view, 1)

        vector = server._get_feature_vector(
            entry={"id": 1},
            vector_db_features={},
            return_type="list",
            logging_data=True,
        )

        logged = vector.hopsworks_logging_metadata
        assert vector == [10.0, "a"]
        assert logged.training_dataset_version == 1
        assert logged.untransformed_features == [[10.0, "a"]]
        assert logged.transformed_features == [[10.0, "a"]]

    def test_a_server_initialised_again_during_the_lookup(self, logged, mocker):
        view, version = logged
        server = self._online(mocker, view, 1)

        def lookup(*_, **__):
            _init(view, server, 2)
            return {"amount": 10.0, "kind": "a"}

        server.rest_client_engine._get_single_feature_vector.side_effect = lookup
        vector = server._get_feature_vector(
            entry={"id": 1},
            vector_db_features={},
            return_type="list",
            logging_data=True,
        )

        assert vector[-1] == 8.0
        assert version(vector) == 2

    def test_batch_data_is_logged_with_the_version_that_made_it(self, logged, mocker):
        view, version = logged
        frame = pd.DataFrame({"amount": [10.0], "kind": ["a"]})
        _init(view, view._batch_scoring_server, 2)
        view._serving_training_dataset_version = 1
        mocker.patch.object(
            FeatureViewEngine, "_get_batch_query"
        ).return_value = mocker.Mock(**{"read.return_value": frame})

        def with_metadata(transformed_features, **_):
            data = transformed_features.copy()
            data.hopsworks_logging_metadata = SimpleNamespace()
            return data

        mocker.patch.object(
            engine._get_instance(),
            "_extract_logging_metadata",
            side_effect=with_metadata,
        )

        batch = view._feature_view_engine._get_batch_data(
            view,
            None,
            None,
            2,
            view._batch_scoring_server._model_dependent_transformation_functions_execution_graph,
            logging_data=True,
        )

        assert version(batch) == 2
