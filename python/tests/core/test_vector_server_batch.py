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
"""Transformations of a batch of feature vectors, which run once for the whole batch.

`per_vector` makes a server take the path of a feature view with a Pandas UDF, one vector at a time.
It is the control: both must return the same.
"""

import copy
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest
from hopsworks_common.core.constants import HAS_PYARROW


if not HAS_PYARROW:
    pytest.skip("Arrow UDFs need pyarrow", allow_module_level=True)

import pyarrow as pa
import pyarrow.compute as pc
from hopsworks_common.client.exceptions import TransformationFunctionException
from hsfs import engine
from hsfs import feature_group as fg_mod
from hsfs import training_dataset_feature as tdf_mod
from hsfs.core import vector_server
from hsfs.engine import python
from hsfs.hopsworks_udf import udf
from hsfs.transformation_function import TransformationFunction, TransformationType


# One list for the module: a function below keeps the globals it was first compiled with.
RECORDED = []


@pytest.fixture(autouse=True)
def calls(monkeypatch):
    """`CALLS` in a function below: its globals are those of `__main__`, not of this module."""
    import __main__

    monkeypatch.setattr(__main__, "CALLS", RECORDED, raising=False)
    RECORDED.clear()
    return RECORDED


@pytest.fixture(autouse=True)
def python_engine(mocker):
    mocker.patch("hopsworks_common.client._get_instance")
    engine._set_instance(engine=python.Engine(), engine_type="python")


@udf(float, mode="arrow")
def share(amount, budget):
    CALLS.append(("share", len(amount)))  # noqa: F821
    return pc.divide(amount, pc.cast(budget, pa.float64()))


@udf(float, mode="arrow", drop=["amount"])
def scaled(amount, context=None):
    CALLS.append(("scaled", len(amount)))  # noqa: F821
    return pc.multiply(amount, context["factor"] if context else 2.0)


@udf(str, mode="python")
def label(share):
    CALLS.append(("label", 1))  # noqa: F821
    return "none" if share is None or share != share else f"{share:.2f}"


@udf(int)
def length(label):
    CALLS.append(("length", 1))  # noqa: F821
    return len(label)


@udf(float, mode="pandas")
def doubled(amount):
    CALLS.append(("doubled", len(amount)))  # noqa: F821
    return amount * 2


STORE = {
    1: {"id": 1, "amount": 10.0, "helper": "a", "day": "mon"},
    2: {"id": 2, "amount": None, "helper": "b", "day": "tue"},
    3: {"id": 3, "amount": 30.0, "helper": "c", "day": "wed"},
    4: {"id": 4, "amount": 40.0, "helper": "d", "day": "thu"},
}


def feature(name, type_, **flags):
    made = tdf_mod.TrainingDatasetFeature(name=name, type=type_)
    made.inference_helper_column = flags.get("helper", False)
    made._on_demand_transformation_function = flags.get("function")
    made._feature_group = fg_mod.FeatureGroup(
        name="fg", version=1, featurestore_id=99, primary_key=[], id=11
    )
    return made


@pytest.fixture
def serve(mocker):
    """A vector server over `STORE`, for a feature view with these functions."""

    def build(model_dependent, on_demand=(), per_vector=False, prefix=None):
        on_demand = [
            TransformationFunction(
                99, hopsworks_udf=u, transformation_type=TransformationType.ON_DEMAND
            )
            for u in on_demand
        ]
        if prefix:
            for tf in on_demand:
                tf.hopsworks_udf.feature_name_prefix = prefix
        prefix = prefix or ""
        features = [
            feature("id", "bigint"),
            feature(f"{prefix}amount", "double"),
            feature("helper", "string", helper=True),
            *(
                feature(column, "double", function=tf)
                for tf in on_demand
                for column in tf.hopsworks_udf.output_column_names
            ),
        ]
        server = vector_server.VectorServer(
            feature_store_id=1,
            features=features,
            feature_store_name="fs",
            feature_view_name="fv",
            feature_view_version=1,
        )
        server._init_transformation(
            SimpleNamespace(
                labels=[],
                features=features,
                transformation_functions=[
                    TransformationFunction(
                        99,
                        hopsworks_udf=u,
                        transformation_type=TransformationType.MODEL_DEPENDENT,
                    )
                    for u in model_dependent
                ],
                _on_demand_transformation_functions=on_demand,
            ),
            None,
        )
        server._root_feature_group = SimpleNamespace(event_time="day")
        server._feature_view_logging_enabled = True
        server._sql_client = SimpleNamespace(
            _get_batch_feature_vectors=lambda entries, **_: (
                [
                    {
                        f"{prefix}{k}" if k == "amount" else k: v
                        for k, v in copy.deepcopy(STORE.get(entry["id"], {})).items()
                    }
                    for entry in entries
                ],
                None,
            )
        )
        mocker.patch.object(
            server, "_which_client_and_ensure_initialised", return_value="sql"
        )
        mocker.patch.object(server, "_batch_lookup_arguments", return_value=False)
        mocker.patch.object(
            server, "_validate_entry", side_effect=lambda entry, **_: entry
        )
        for graph in (
            server._on_demand_transformation_functions_execution_graph,
            server._model_dependent_transformation_functions_execution_graph,
        ):
            graph._has_pandas_udf |= per_vector
        return server

    return build


MIXED = (
    [share("amount", "budget").alias("share")],
    [
        scaled("amount").alias("scaled"),
        label("share").alias("label"),
        length("label").alias("length"),
    ],
)


def both(serve, call, on_demand=MIXED[0], model_dependent=MIXED[1], **kwargs):
    batched, control = (
        call(serve(model_dependent, on_demand, per_vector=per_vector, **kwargs))
        for per_vector in (False, True)
    )
    assert str(batched) == str(control)
    return batched


def entries(*ids):
    return [{"id": i} if i else {} for i in ids]


class TestFeatureVectors:
    def test_values(self, serve):
        vectors = both(
            serve,
            lambda server: server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 2, 3),
                request_parameters=[{"budget": 4}, {"budget": 4}, {"budget": 100}],
                return_type="list",
            ),
        )

        # id, share, scaled, label, length; `amount` is dropped.
        assert vectors[0] == [1, 2.5, 20.0, "2.50", 4]
        assert str(vectors[1]) == str([2, float("nan"), float("nan"), "none", 4])
        assert vectors[2] == [3, 0.3, 60.0, "0.30", 4]

    def test_each_vector_is_the_one_read_alone(self, serve):
        """Against a call for each entry, with parameters and values of different types."""
        parameters = [{"budget": 4}, {"budget": 2.5}, {"budget": 7}]
        passed = [{}, {"amount": 5}, {"amount": 8.0}]

        def call(rows):
            return serve(MIXED[1], MIXED[0])._get_feature_vectors(
                entries=[entries(1, 3, 4)[i] for i in rows],
                passed_features=[passed[i] for i in rows],
                vector_db_features=[],
                request_parameters=[parameters[i] for i in rows],
                return_type="list",
            )

        assert call([0, 1, 2]) == [call([i])[0] for i in range(3)]

    @pytest.mark.parametrize("transform", [True, False])
    @pytest.mark.parametrize("on_demand_features", [True, False])
    @pytest.mark.parametrize("return_type", ["list", "pandas"])
    def test_every_selection_of_kinds(
        self, serve, transform, on_demand_features, return_type
    ):
        vectors = both(
            serve,
            lambda server: server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 3),
                request_parameters={"budget": 4},
                transform=transform,
                on_demand_features=on_demand_features,
                return_type=return_type,
            ),
        )

        names = (
            ["id", "share", "scaled", "label", "length"]
            if transform
            else ["id", "amount", "share"]
            if on_demand_features
            else ["id", "amount"]
        )
        if return_type == "pandas":
            assert list(vectors.columns) == names
        else:
            assert [len(vector) for vector in vectors] == [len(names)] * 2

    def test_skipped_and_missing_entries_are_dropped(self, serve):
        vectors = both(
            serve,
            lambda server: server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 0, 3, 99, 4),
                request_parameters=[{"budget": b} for b in (1, 2, 3, 4, 5)],
                return_type="list",
                # Looked up as nothing and dropped, as before: the control agrees.
            ),
            # Without on-demand features an entry that finds nothing is dropped.
            on_demand=[],
            model_dependent=[scaled("amount").alias("scaled")],
        )

        assert vectors == [[1, 20.0], [3, 60.0], [4, 80.0]]

    def test_allow_missing_keeps_every_entry(self, serve):
        vectors = both(
            serve,
            lambda server: server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 99, 3),
                passed_features=[{}, {"amount": None}, {"amount": 8.0}],
                request_parameters={"budget": 4},
                allow_missing=True,
                return_type="list",
            ),
        )

        assert [vector[1] for vector in vectors][0::2] == [2.5, 2.0]
        assert np.isnan(vectors[1][1])

    def test_a_function_is_called_once_with_the_batch(self, serve, calls):
        serve(MIXED[1], MIXED[0])._get_feature_vectors(
            vector_db_features=[],
            entries=entries(1, 2, 3, 4),
            request_parameters={"budget": 4},
            return_type="list",
        )

        assert [call for call in calls if call[0] in ("share", "scaled")] == [
            ("share", 4),
            ("scaled", 4),
        ]
        assert calls.count(("label", 1)) == calls.count(("length", 1)) == 4

    def test_a_pandas_function_keeps_one_vector_at_a_time(self, serve, calls):
        vectors = serve(
            [scaled("amount").alias("scaled"), doubled("amount").alias("doubled")]
        )._get_feature_vectors(
            entries=entries(1, 3), vector_db_features=[], return_type="list"
        )

        assert sorted(calls) == [("doubled", 1)] * 2 + [("scaled", 1)] * 2
        assert vectors == [[1, 20.0, 20.0], [3, 60.0, 60.0]]

    def test_one_context_for_the_request(self, serve):
        vectors = both(
            serve,
            lambda server: server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 3),
                transformation_context={"factor": 10.0},
                return_type="list",
            ),
            on_demand=[],
            model_dependent=[scaled("amount").alias("scaled")],
        )

        assert vectors == [[1, 100.0], [3, 300.0]]

    def test_the_callers_values_are_not_written(self, serve):
        parameters = [{"budget": 4}, {"budget": 5}]
        passed = [{"amount": 1.0}, {}]

        both(
            serve,
            lambda server: server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 3),
                passed_features=passed,
                request_parameters=parameters,
                return_type="list",
            ),
        )

        assert parameters == [{"budget": 4}, {"budget": 5}]
        assert passed == [{"amount": 1.0}, {}]

    def test_each_row_names_its_request_parameters(self, serve):
        """A parameter is found under its own name or the prefixed one, whichever the row has."""
        vectors = both(
            serve,
            lambda server: server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 3),
                request_parameters=[{"r_budget": 4}, {"budget": 5}],
                return_type="list",
                transform=False,
            ),
            on_demand=[share("amount", "budget").alias("r_share")],
            model_dependent=[],
            prefix="r_",
        )

        assert [vector[-1] for vector in vectors] == [2.5, 6.0]

    @pytest.mark.parametrize("logging_data", [True, False])
    def test_request_parameters_without_entries(self, serve, logging_data):
        """A view of on-demand features only looks nothing up, and returns a vector for each set of parameters."""

        def call(server):
            server._features = [
                f for f in server._features if f.on_demand_transformation_function
            ]
            server._on_demand_feature_vector_col_name = ["share"]
            server._feature_vector_col_name = ["share"]
            server._untransformed_feature_vector_col_name = []
            return server._get_feature_vectors(
                entries=[],
                vector_db_features=[],
                request_parameters=[
                    {"amount": 10.0, "budget": 4},
                    {"amount": 30.0, "budget": 5},
                ],
                transform=False,
                return_type="list",
                logging_data=logging_data,
            )

        vectors = both(serve, call, model_dependent=[])

        assert vectors == [[2.5], [6.0]]
        if logging_data:
            logged = vectors.hopsworks_logging_metadata
            assert len(logged.serving_keys) == len(logged.untransformed_features) == 2

    def test_a_row_without_its_request_parameter_is_named(self, serve):
        for per_vector in (False, True):
            server = serve(MIXED[1], MIXED[0], per_vector=per_vector)
            with pytest.raises(Exception, match="budget"):
                server._get_feature_vectors(
                    vector_db_features=[],
                    entries=entries(1, 3),
                    request_parameters=[{"budget": 4}, {}],
                    return_type="list",
                )


class TestLogging:
    def test_every_list_has_the_rows_that_were_served(self, serve):
        def log(server):
            vectors = server._get_feature_vectors(
                vector_db_features=[],
                entries=entries(1, 0, 3, 99, 4),
                request_parameters=[{"user": i} for i in range(5)],
                return_type="list",
                logging_data=True,
            )
            return vars(vectors.hopsworks_logging_metadata)

        logged = both(
            serve,
            log,
            on_demand=[],
            model_dependent=[scaled("amount").alias("scaled")],
        )

        assert logged["serving_keys"] == entries(1, 3, 4)
        assert logged["request_parameters"] == [{"user": 0}, {"user": 2}, {"user": 4}]
        assert logged["untransformed_features"] == [[1, 10.0], [3, 30.0], [4, 40.0]]
        assert logged["transformed_features"] == [[1, 20.0], [3, 60.0], [4, 80.0]]
        assert logged["event_time"] == [["mon"], ["wed"], ["thu"]]
        assert logged["inference_helper"] == [["a"], ["c"], ["d"]]


class TestStandalone:
    @pytest.mark.parametrize("frame", [True, False])
    def test_transform(self, serve, calls, frame):
        vectors = [[1, 10.0, 2.5], [3, 30.0, 0.3]]
        if frame:
            vectors = pd.DataFrame(vectors, columns=["id", "amount", "share"])

        transformed = both(
            serve, lambda server: server._transform(vectors, return_type="list")
        )

        assert transformed == [[1, 2.5, 20.0, "2.50", 4], [3, 0.3, 60.0, "0.30", 4]]
        assert [call for call in calls if call[0] == "scaled"] == [
            ("scaled", 2),  # batched
            ("scaled", 1),  # and the control
            ("scaled", 1),
        ]

    def test_compute_on_demand_features(self, serve, calls):
        computed = both(
            serve,
            lambda server: server._compute_on_demand_features(
                [[1, 10.0], [3, 30.0]],
                request_parameters=[{"budget": 4}, {"budget": 5}],
            ),
        )

        assert computed == [[1, 10.0, 2.5], [3, 30.0, 6.0]]
        assert calls == [("share", 2), ("share", 1), ("share", 1)]

    def test_one_vector_stays_one_vector(self, serve):
        assert both(
            serve,
            lambda server: server._compute_on_demand_features(
                [1, 10.0], request_parameters={"budget": 4}
            ),
        ) == [1, 10.0, 2.5]

    def test_request_parameters_alone(self, serve):
        assert both(
            serve,
            lambda server: server._compute_on_demand_features(
                request_parameters=[
                    {"amount": 10.0, "budget": 4},
                    {"amount": 30.0, "budget": 5},
                ]
            ),
        ) == [[None, 10.0, 2.5], [None, 30.0, 6.0]]

    def test_no_rows(self, serve):
        empty = pd.DataFrame({"id": [], "amount": []})

        computed = both(serve, lambda server: server._compute_on_demand_features(empty))

        assert list(computed.columns) == ["id", "amount", "share"]
        assert len(computed) == 0

    @pytest.mark.parametrize("per_vector", [True, False])
    def test_request_parameters_of_another_length(self, serve, per_vector):
        server = serve(MIXED[1], MIXED[0], per_vector=per_vector)

        with pytest.raises(TransformationFunctionException, match="same length"):
            server._compute_on_demand_features(
                [[1, 10.0], [3, 30.0]], request_parameters=[{"budget": 4}]
            )
