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
"""The warnings for calls that succeed on a satellite project but lose data or read nothing."""

from __future__ import annotations

import logging
import warnings
from types import SimpleNamespace

import pytest
from hopsworks_common import util
from hopsworks_common.kafka_topic import KafkaTopic
from hopsworks_common.util import _warn_without_failing
from hsfs.core import feature_store_api, feature_view_engine
from hsfs.core.vector_server import VectorServer
from hsfs.feature_store import FeatureStore
from hsml.core.serving_api import ServingApi
from hsml.inference_logger import InferenceLogger


SATELLITE_STORE = {
    "featurestoreId": 11,
    "featurestoreName": "sat_project_featurestore",
    "created": "2026-12-16",
    "projectName": "sat_project",
    "projectId": 67,
    "offlineFeaturestoreName": "sat_project_featurestore",
    "onlineEnabled": True,
    "externalOnlineStore": True,
    "satellite": "sat",
    "externalKafka": True,
}


CENTRAL = {"externalOnlineStore": None, "satellite": None}


def _store(**changes) -> FeatureStore:
    return FeatureStore.from_response_json({**SATELLITE_STORE, **changes})


def _fetched(mocker, feature_store=None, error=None):
    return mocker.patch.object(
        feature_store_api.FeatureStoreApi,
        "_get_fetched",
        return_value=feature_store,
        side_effect=error,
    )


@pytest.fixture(autouse=True)
def _forget_fetched_stores(monkeypatch):
    monkeypatch.setattr(feature_store_api, "_fetched_feature_stores", {})


def _satellite_warnings(record) -> list[str]:
    return [str(w.message) for w in record if "satellite" in str(w.message)]


class TestFeatureStoreFields:
    def test_satellite_fields_are_read(self):
        store = _store()

        assert store._external_online_store is True
        assert store._satellite == "sat"
        assert store._online_store_location() == "satellite cluster sat"

    def test_an_older_backend_means_central(self):
        response = {
            k: v
            for k, v in SATELLITE_STORE.items()
            if k not in ("externalOnlineStore", "satellite", "externalKafka")
        }

        store = FeatureStore.from_response_json(response)

        assert store._external_online_store is False
        assert store._satellite is None

    def test_an_external_store_the_backend_cannot_place(self):
        store = _store(satellite=None)

        assert store._external_online_store is True
        assert store._online_store_location() == "a RonDB outside this cluster"

    def test_a_store_is_fetched_once(self, mocker):
        client_instance = mocker.Mock()
        client_instance._project_id = 67
        client_instance._base_url = "https://central:443"
        client_instance._send_request.return_value = dict(SATELLITE_STORE)
        mocker.patch(
            "hopsworks_common.client._get_instance", return_value=client_instance
        )
        api = feature_store_api.FeatureStoreApi()

        # As at login, by name: the lookup by id that follows needs no request.
        api._get("sat_project_featurestore")
        store = api._get_fetched(11)

        assert store._satellite == "sat"
        client_instance._send_request.assert_called_once()

    def test_a_store_of_another_endpoint_is_fetched_again(self, mocker):
        client_instance = mocker.Mock()
        client_instance._project_id = 67
        client_instance._base_url = "https://central:443"
        client_instance._send_request.return_value = dict(SATELLITE_STORE)
        mocker.patch(
            "hopsworks_common.client._get_instance", return_value=client_instance
        )
        api = feature_store_api.FeatureStoreApi()
        api._get("sat_project_featurestore")

        # Logged in to another Hopsworks, store 11 is another store.
        client_instance._base_url = "https://other:443"
        api._get_fetched(11)

        assert client_instance._send_request.call_count == 2


class TestWarnWithoutFailing:
    def test_warns(self):
        with pytest.warns(UserWarning, match="rows are lost"):
            _warn_without_failing("rows are lost")

    def test_logs_instead_of_raising_when_warnings_are_errors(
        self, caplog, monkeypatch
    ):
        monkeypatch.setattr(util, "_logged_warnings", set())
        with warnings.catch_warnings(), caplog.at_level(logging.WARNING):
            warnings.simplefilter("error")
            _warn_without_failing("rows are lost")
            _warn_without_failing("rows are lost")
            _warn_without_failing("other rows are lost")

        assert caplog.text.count("rows are lost") == 2


class TestRestHostWarning:
    @staticmethod
    def _server(mocker, feature_group_store_ids, default_host=True):
        rest_client = mocker.Mock()
        rest_client._uses_default_host.return_value = default_host
        mocker.patch(
            "hsfs.core.vector_server.online_store_rest_client._get_instance",
            return_value=rest_client,
        )
        server = VectorServer.__new__(VectorServer)
        server._feature_store_id = 11
        server._feature_view_name = "fv"
        server._feature_view_version = 1
        server._parent_feature_groups = [
            SimpleNamespace(feature_store_id=store_id)
            for store_id in feature_group_store_ids
        ]
        return server

    def test_warns_and_names_the_satellite(self, mocker):
        fetched = _fetched(mocker, _store())
        server = self._server(mocker, [11])

        with pytest.warns(UserWarning, match="satellite cluster sat") as record:
            server._warn_if_rest_reads_another_online_store()

        # Looked up by the view's feature store id, so a view rebuilt from a response warns too.
        fetched.assert_called_once_with(11)
        assert "config_rest_client" in str(record[0].message)

    @pytest.mark.parametrize(
        "feature_group_store_ids, default_host, store_changes",
        [
            ([11], False, {}),  # the user set the satellite's REST server
            ([12], True, {}),  # every feature group is shared from another store
            ([11], True, CENTRAL),
        ],
    )
    def test_no_warning(
        self, mocker, feature_group_store_ids, default_host, store_changes
    ):
        _fetched(mocker, _store(**store_changes))
        server = self._server(mocker, feature_group_store_ids, default_host)

        with warnings.catch_warnings(record=True) as record:
            warnings.simplefilter("always")
            server._warn_if_rest_reads_another_online_store()

        assert _satellite_warnings(record) == []

    def test_a_failed_lookup_is_not_an_error(self, mocker):
        _fetched(mocker, error=RuntimeError("backend down"))
        server = self._server(mocker, [11])

        with warnings.catch_warnings(record=True) as record:
            warnings.simplefilter("always")
            server._warn_if_rest_reads_another_online_store()

        assert _satellite_warnings(record) == []


class TestLoggingTransportWarning:
    @staticmethod
    def _engine(mocker, transport, store_changes):
        _fetched(mocker, _store(**store_changes))
        engine = feature_view_engine.FeatureViewEngine.__new__(
            feature_view_engine.FeatureViewEngine
        )
        engine._feature_view_api = mocker.Mock()
        engine._feature_view_api._get_feature_logging.return_value = SimpleNamespace(
            transport=transport
        )
        return engine

    def test_realtime_on_a_satellite_warns(self, mocker):
        engine = self._engine(mocker, "realtime", {})
        fv = SimpleNamespace(name="fv", version=1, featurestore_id=11)

        with pytest.warns(UserWarning, match="satellite cluster sat") as record:
            engine._get_feature_logging(fv)

        assert "transport='job'" in str(record[0].message)

    @pytest.mark.parametrize(
        "transport, store_changes", [("job", {}), ("realtime", CENTRAL)]
    )
    def test_no_warning(self, mocker, transport, store_changes):
        engine = self._engine(mocker, transport, store_changes)
        fv = SimpleNamespace(name="fv", version=1, featurestore_id=11)

        with warnings.catch_warnings(record=True) as record:
            warnings.simplefilter("always")
            engine._get_feature_logging(fv)

        assert _satellite_warnings(record) == []

    def test_a_view_created_with_platform_logging_is_checked(self, mocker):
        store = _store()
        engine = mocker.Mock()
        store._feature_view_engine = engine
        mocker.patch("hsfs.feature_store.feature_view.FeatureView")
        query = mocker.Mock()

        store.create_feature_view(name="fv", query=query, logging_enabled=True)

        engine._get_feature_logging.assert_called_once()


class TestInferenceLoggingWarning:
    @staticmethod
    def _deployment(requested: InferenceLogger | None, stored_response: dict):
        predictor = SimpleNamespace(inference_logger=requested)
        deployment = SimpleNamespace(name="dep", predictor=predictor)
        deployment.json = lambda: "{}"

        def update_from_response_json(_json):
            predictor.inference_logger = InferenceLogger.from_response_json(
                stored_response
            )
            return deployment

        deployment.update_from_response_json = update_from_response_json
        return deployment

    @staticmethod
    def _put(mocker, deployment):
        client_instance = mocker.MagicMock()
        client_instance._project_id = 1
        mocker.patch(
            "hsml.core.serving_api.client._get_instance", return_value=client_instance
        )
        return ServingApi()._put(deployment)

    def test_requested_logging_stored_as_none_warns(self, mocker):
        # For a project whose Kafka is external the backend keeps the mode and drops the topic.
        deployment = self._deployment(
            InferenceLogger(kafka_topic=KafkaTopic(), mode="ALL"),
            {"inferenceLogging": "ALL"},
        )

        with pytest.warns(UserWarning, match="not logged"):
            self._put(mocker, deployment)

    @pytest.mark.parametrize(
        "requested, stored_response",
        [
            (
                InferenceLogger(kafka_topic=KafkaTopic(), mode="ALL"),
                {"inferenceLogging": "ALL", "kafkaTopicDTO": {"name": "topic"}},
            ),
            (None, {"inferenceLogging": "NONE"}),
        ],
    )
    def test_no_warning(self, mocker, requested, stored_response):
        deployment = self._deployment(requested, stored_response)

        with warnings.catch_warnings(record=True) as record:
            warnings.simplefilter("always")
            self._put(mocker, deployment)

        assert [str(w.message) for w in record if "not logged" in str(w.message)] == []
