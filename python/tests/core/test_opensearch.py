#
#   Copyright 2024 Hopsworks AB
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
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock

import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core import opensearch_api
from hopsworks_common.core.opensearch import ProjectOpenSearchClient
from hopsworks_common.core.opensearch_api import (
    OPENSEARCH_CONFIG,
    OpenSearchApi,
    _pool_maxsize,
    _with_pool_maxsize,
)
from hsfs.client.exceptions import VectorDatabaseException
from hsfs.core.opensearch import OpenSearchClientSingleton, OpensearchRequestOption
from opensearchpy import OpenSearch
from opensearchpy.exceptions import (
    AuthenticationException,
    AuthorizationException,
    ConnectionError,
    ConnectionTimeout,
    NotFoundError,
    RequestError,
    SerializationError,
    TransportError,
)


class TestOpenSearchClientSingleton:
    @pytest.mark.parametrize(
        "message, expected_reason, expected_info",
        [
            (
                "[knn] requires k <= 5",
                VectorDatabaseException.REQUESTED_K_TOO_LARGE,
                {VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K: 5},
            ),
            (
                # Added bracket to number
                "[knn] requires k <= [5]",
                VectorDatabaseException.REQUESTED_K_TOO_LARGE,
                {},
            ),
            (
                # Newer OpenSearch k-NN range format
                "[knn] requires k to be in the range (0, 10000]",
                VectorDatabaseException.REQUESTED_K_TOO_LARGE,
                {VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K: 10000},
            ),
            (
                "Result window is too large, from + size must be less than or equal to: [10000] but was [80000]",
                VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE,
                {VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE_INFO_N: 10000},
            ),
            (
                # Removed the bracket from numbers
                "Result window is too large, from + size must be less than or equal to: 10000 but was 80000",
                VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE,
                {},
            ),
            (
                # Lower-bound violation is not a "too large" error
                "[knn] requires k > 0",
                VectorDatabaseException.OTHERS,
                {},
            ),
            (
                # Unrelated knn validation must not be misclassified as too large
                "[knn] requires exactly one of k, distance or score to be set",
                VectorDatabaseException.OTHERS,
                {},
            ),
            (
                "Some other error message",
                VectorDatabaseException.OTHERS,
                {},
            ),
        ],
    )
    def test_create_vector_database_exception(
        self, message, expected_reason, expected_info
    ):
        # Use a lightweight ProjectOpenSearchClient instance that does not
        # require an initialized Hopsworks client.
        target = ProjectOpenSearchClient(opensearch_client=None)
        exception = target._create_vector_database_exception(message)
        assert isinstance(exception, VectorDatabaseException)
        assert exception.reason == expected_reason
        assert exception.info == expected_info

    @pytest.mark.parametrize(
        "error",
        [
            # A knn query with the filter inside, OpenSearch 2.x
            {
                "type": "illegal_argument_exception",
                "reason": "[knn] requires k to be in the range (0, 10000]",
            },
            # A knn query inside a bool query
            {
                "type": "x_content_parse_exception",
                "reason": "[1:83] [bool] failed to parse field [must]",
                "caused_by": {
                    "type": "illegal_argument_exception",
                    "reason": "[knn] requires k to be in the range (0, 10000]",
                },
            },
        ],
        ids=["top_level", "caused_by"],
    )
    def test_search_reports_k_too_large(self, error):
        opensearch_client = MagicMock()
        opensearch_client.search.side_effect = RequestError(
            400, error["type"], {"error": error, "status": 400}
        )
        target = ProjectOpenSearchClient(
            opensearch_client=opensearch_client, is_cluster_client=False
        )

        with pytest.raises(VectorDatabaseException) as e:
            target._search(index="index", body={})

        assert e.value.reason == VectorDatabaseException.REQUESTED_K_TOO_LARGE
        assert e.value.info == {
            VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K: 10000
        }

    @pytest.mark.parametrize(
        "first_error",
        [
            AuthenticationException(401, "security_exception", {}),
            ConnectionError("N/A", "connection refused", None),
        ],
        ids=["expired_token", "closed_connection"],
    )
    def test_search_converts_request_error_after_refresh(self, mocker, first_error):
        error = {
            "type": "illegal_argument_exception",
            "reason": "[knn] requires k to be in the range (0, 10000]",
        }
        opensearch_client = MagicMock()
        opensearch_client.search.side_effect = [
            first_error,
            RequestError(400, error["type"], {"error": error, "status": 400}),
        ]
        target = ProjectOpenSearchClient(
            opensearch_client=opensearch_client, is_cluster_client=False
        )
        mock_refresh = mocker.patch.object(target, "_refresh_opensearch_connection")

        with pytest.raises(VectorDatabaseException) as e:
            target._search(index="index", body={})

        mock_refresh.assert_called_once()
        assert e.value.reason == VectorDatabaseException.REQUESTED_K_TOO_LARGE
        assert isinstance(e.value.__cause__, RequestError)

    @staticmethod
    def _over_connection(mocker, perform_request):
        """A wrapper over a real OpenSearch client and transport, with only the HTTP connection substituted."""
        opensearch_client = OpenSearch(hosts=[{"host": "localhost", "port": 9200}])
        connection = opensearch_client.transport.connection_pool.connections[0]
        requests = mocker.patch.object(
            connection, "perform_request", side_effect=perform_request
        )
        target = ProjectOpenSearchClient(
            opensearch_client=opensearch_client, is_cluster_client=False
        )
        refresh = mocker.patch.object(target, "_refresh_opensearch_connection")
        return target, opensearch_client, requests, refresh

    def test_search_once_makes_one_request_within_its_timeout(self, mocker):
        target, _, requests, _ = self._over_connection(
            mocker,
            lambda *args, **kwargs: (
                200,
                {"content-type": "application/json"},
                '{"hits": {}}',
            ),
        )

        assert target._search_once(index="index", body={}, request_timeout=3) == {
            "hits": {}
        }
        requests.assert_called_once()
        assert requests.call_args.args[1] == "/index/_search"
        # the HTTP request's own timeout, not the server's search timeout
        assert requests.call_args.kwargs["timeout"] == 3
        assert "timeout" not in requests.call_args.args[2]

    @pytest.mark.parametrize(
        "error",
        [
            # the transport retries both of these itself
            TransportError(503, "service_unavailable", {}),
            ConnectionError("N/A", "connection refused", None),
        ],
        ids=["unavailable", "closed_connection"],
    )
    def test_search_once_is_not_retried_by_the_transport(self, mocker, error):
        target, opensearch_client, requests, _ = self._over_connection(mocker, error)

        with pytest.raises(type(error)):
            target._search_once(index="index", body={}, request_timeout=1)

        requests.assert_called_once()
        # the shared client keeps its retries for everything else
        assert opensearch_client.transport.max_retries == 3

    @pytest.mark.parametrize(
        "error",
        [
            AuthenticationException(401, "security_exception", {}),
            ConnectionError("N/A", "connection refused", None),
        ],
        ids=["expired_token", "closed_connection"],
    )
    def test_search_once_refreshes_the_connection_for_the_next_request(
        self, mocker, error
    ):
        target, _, requests, refresh = self._over_connection(mocker, error)

        with pytest.raises(type(error)):
            target._search_once(index="index", body={})

        requests.assert_called_once()
        refresh.assert_called_once()

    def test_search_once_neither_retries_nor_refreshes_a_timeout(self, mocker):
        target, _, requests, refresh = self._over_connection(
            mocker, ConnectionTimeout("TIMEOUT", "Read timed out", None)
        )

        with pytest.raises(ConnectionTimeout):
            target._search_once(index="index", body={}, request_timeout=1)

        requests.assert_called_once()
        refresh.assert_not_called()

    @pytest.mark.parametrize(
        "error",
        [
            AuthorizationException(403, "security_exception", {}),
            NotFoundError(404, "index_not_found_exception", {}),
        ],
        ids=["refused", "missing"],
    )
    def test_field_mapping_unreadable_keeps_federated_client(self, mocker, error):
        opensearch_client = MagicMock()
        opensearch_client.indices.get_field_mapping.side_effect = error
        target = ProjectOpenSearchClient(
            opensearch_client=opensearch_client,
            feature_store_id=99,
            is_cluster_client=False,
        )
        invalidate = mocker.patch.object(OpenSearchClientSingleton, "_invalidate_cache")

        assert target._get_field_mapping(index="index", field="f2") is None

        invalidate.assert_not_called()
        opensearch_client.close.assert_not_called()

    @pytest.fixture(autouse=True)
    def reset_singleton(self):
        """Ensure clean singleton state for each test.

        Resets the singleton instance before and after each test.
        """
        OpenSearchClientSingleton._instance = None
        yield
        OpenSearchClientSingleton._instance = None

    def test_uses_default_client_when_no_federated_connector(self, mocker):
        """If there is no `federated_opensearch` connector for the feature store.

        The OpenSearch client for that feature store should be the same object
        as the default one.
        """
        # Arrange: mock OpenSearchApi.get_default_py_config so we don't hit real cluster
        mock_default_cfg = {"hosts": [{"host": "default-host", "port": 9200}]}
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchApi.get_default_py_config",
            return_value=mock_default_cfg,
        )

        # Ensure no federated connector is found
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchClientSingleton._get_federated_opensearch_config",
            return_value=None,
        )

        # Also mock OpenSearch client class to avoid real connections
        mock_opensearch_cls = mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearch", autospec=True
        )

        # Return different MagicMock instances for each construction so we can
        # detect reuse; we will assert on identity via the singleton cache.
        first_default_client = MagicMock(name="default_client")
        second_client = MagicMock(name="second_client")
        mock_opensearch_cls.side_effect = [first_default_client, second_client]

        # Act: get default client (no feature_store_id)
        default_wrapper = OpenSearchClientSingleton()
        default_client = default_wrapper._get_opensearch_client()

        # Act: get client for a specific feature store with no federated connector
        fs_id = 123
        fs_wrapper = OpenSearchClientSingleton(feature_store_id=fs_id)
        fs_client = fs_wrapper._get_opensearch_client()

        # Assert: the feature-store-specific client is the same as the default one
        assert default_client is fs_client, (
            "When no federated_opensearch connector exists, the feature-store client must reuse the default client instance."
        )

    def test_uses_different_client_when_federated_connector_available(self, mocker):
        """If a `federated_opensearch` connector exists for the feature store.

        The OpenSearch client for that feature store should be a different object
        than the default one.
        """
        # Arrange: mock default config
        mock_default_cfg = {"hosts": [{"host": "default-host", "port": 9200}]}
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchApi.get_default_py_config",
            return_value=mock_default_cfg,
        )

        # Federated connector config for the feature store
        federated_cfg = {"hosts": [{"host": "federated-host", "port": 9200}]}
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchClientSingleton._get_federated_opensearch_config",
            return_value=federated_cfg,
        )
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchApi._get_authorization_token",
            return_value="test-token",
        )

        # Mock OpenSearch client class
        mock_opensearch_cls = mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearch", autospec=True
        )

        # First call -> default client, second call -> federated client
        default_client = MagicMock(name="default_client")
        federated_client = MagicMock(name="federated_client")
        mock_opensearch_cls.side_effect = [default_client, federated_client]

        # Act: get default client (no feature_store_id)
        default_wrapper = OpenSearchClientSingleton()
        default_client_from_wrapper = default_wrapper._get_opensearch_client()

        # Act: get client for a specific feature store with federated connector
        fs_id = 456
        fs_wrapper = OpenSearchClientSingleton(feature_store_id=fs_id)
        fs_client_from_wrapper = fs_wrapper._get_opensearch_client()

        # Assert: the feature-store-specific client is NOT the same as the default one
        assert default_client_from_wrapper is not fs_client_from_wrapper, (
            "When a federated_opensearch connector exists, the feature-store client must NOT reuse the default client instance."
        )

    @pytest.mark.parametrize(
        "create_fs_id, close_opensearch_client, expect_close_calls",
        [
            (123, False, 0),
            (123, True, 1),
            (None, False, 0),
        ],
        ids=[
            "invalidate_specific_feature_store_no_close",
            "invalidate_specific_feature_store_with_close",
            "invalidate_all_default_client_noop",
        ],
    )
    def test_invalidate_cache(
        self,
        mocker,
        create_fs_id,
        close_opensearch_client,
        expect_close_calls,
    ):
        """Test that invalidate_cache clears cache and creates new client on next access."""
        # Arrange: mock default config
        mock_default_cfg = {"hosts": [{"host": "default-host", "port": 9200}]}
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchApi.get_default_py_config",
            return_value=mock_default_cfg,
        )

        # No federated connector
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchClientSingleton._get_federated_opensearch_config",
            return_value=None,
        )

        # Mock OpenSearch client class
        mock_opensearch_cls = mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearch", autospec=True
        )

        first_client = MagicMock(name="first_client")
        second_client = MagicMock(name="second_client")
        mock_opensearch_cls.side_effect = [first_client, second_client]

        # Act: create client
        wrapper1 = OpenSearchClientSingleton(feature_store_id=create_fs_id)
        client1 = wrapper1._get_opensearch_client()

        # Invalidate cache
        OpenSearchClientSingleton._invalidate_cache(
            feature_store_id=create_fs_id,
            close_opensearch_client=close_opensearch_client,
        )

        # Get client again - should create a new one
        wrapper2 = OpenSearchClientSingleton(feature_store_id=create_fs_id)
        client2 = wrapper2._get_opensearch_client()

        assert first_client.close.call_count == expect_close_calls
        # Expect a new client when close_opensearch_client=True; otherwise reuse.
        if close_opensearch_client:
            assert client1 is not client2
        else:
            assert client1 is client2

    def test_invalidate_cache_no_op_when_no_instance(self):
        """Test that invalidate_cache is a no-op when singleton not initialized."""
        # Ensure no instance exists
        OpenSearchClientSingleton._instance = None

        # Should not raise any exception
        OpenSearchClientSingleton._invalidate_cache()
        OpenSearchClientSingleton._invalidate_cache(feature_store_id=123)

    def test_invalidate_cache_closes_federated_client_and_recreates(self, mocker):
        """invalidate_cache should close federated client, clear caches, and recreate."""
        # Arrange: default config plus two federated configs to detect cache refresh
        mock_default_cfg = {"hosts": [{"host": "default-host", "port": 9200}]}
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchApi.get_default_py_config",
            return_value=mock_default_cfg,
        )
        federated_cfg_v1 = {"hosts": [{"host": "fed-v1", "port": 9200}]}
        federated_cfg_v2 = {"hosts": [{"host": "fed-v2", "port": 9200}]}
        mock_get_federated = mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchClientSingleton._get_federated_opensearch_config",
            side_effect=[federated_cfg_v1, federated_cfg_v2],
        )
        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchApi._get_authorization_token",
            return_value="test-token",
        )

        # Mock OpenSearch client to return distinct instances
        mock_opensearch_cls = mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearch", autospec=True
        )
        federated_client_v1 = MagicMock(name="federated_client_v1")
        federated_client_v2 = MagicMock(name="federated_client_v2")
        mock_opensearch_cls.side_effect = [federated_client_v1, federated_client_v2]

        fs_id = 321

        # Act: create initial federated client
        wrapper1 = OpenSearchClientSingleton(feature_store_id=fs_id)
        client1 = wrapper1._get_opensearch_client()

        # Invalidate cache with close_opensearch_client=True
        OpenSearchClientSingleton._invalidate_cache(
            feature_store_id=fs_id, close_opensearch_client=True
        )

        # Act: fetch client again; should be recreated with fresh config
        wrapper2 = OpenSearchClientSingleton(feature_store_id=fs_id)
        client2 = wrapper2._get_opensearch_client()

        # Assert: old client closed, caches cleared (federated config refetched), new client created
        assert federated_client_v1.close.call_count == 1
        assert client1 is not client2
        assert mock_get_federated.call_count == 2


class TestPoolMaxsize:
    ENV_VAR = OPENSEARCH_CONFIG.POOL_MAXSIZE_ENV_VAR

    def test_default(self, monkeypatch):
        monkeypatch.delenv(self.ENV_VAR, raising=False)
        assert _pool_maxsize() == 10

    def test_environment_variable(self, monkeypatch):
        monkeypatch.setenv(self.ENV_VAR, " 25 ")
        assert _pool_maxsize() == 25

    @pytest.mark.parametrize("value", ["", "  "])
    def test_empty_environment_variable_counts_as_unset(self, monkeypatch, value):
        monkeypatch.setenv(self.ENV_VAR, value)
        assert _pool_maxsize() == 10

    @pytest.mark.parametrize("value", ["0", "-1", "ten", "2.5"])
    def test_invalid_environment_variable(self, monkeypatch, value):
        monkeypatch.setenv(self.ENV_VAR, value)
        with pytest.raises(FeatureStoreException, match=self.ENV_VAR):
            _pool_maxsize()

    @pytest.mark.parametrize("configured", ["20", 20])
    def test_connector_value_wins_and_becomes_an_int(self, monkeypatch, configured):
        monkeypatch.setenv(self.ENV_VAR, "5")
        assert _pool_maxsize(configured) == 20

    def test_invalid_connector_value(self):
        with pytest.raises(FeatureStoreException, match="opensearchpy.pool_maxsize"):
            _pool_maxsize("many")

    @pytest.mark.parametrize("value, expected", [(None, 10), ("25", 25)])
    def test_opensearch_client_keeps_the_connections(
        self, monkeypatch, value, expected
    ):
        """No connection is opened: opensearch-py creates its pools lazily."""
        if value is None:
            monkeypatch.delenv(self.ENV_VAR, raising=False)
        else:
            monkeypatch.setenv(self.ENV_VAR, value)
        opensearch_client = OpenSearch(
            **_with_pool_maxsize({"hosts": [{"host": "localhost", "port": 9200}]})
        )
        connection = opensearch_client.transport.connection_pool.connections[0]
        assert connection.pool.pool.maxsize == expected

    def test_legacy_driver_reads_maxsize(self, monkeypatch):
        monkeypatch.delenv(self.ENV_VAR, raising=False)
        monkeypatch.setattr(opensearch_api, "_POOL_MAXSIZE_ARGUMENT", "maxsize")

        config = _with_pool_maxsize({OPENSEARCH_CONFIG.POOL_MAXSIZE: "20"})

        assert config == {"maxsize": 20}

    def test_default_py_config(self, mocker, monkeypatch):
        monkeypatch.delenv(self.ENV_VAR, raising=False)
        mocker.patch("hopsworks_common.core.opensearch_api.client._get_instance")
        mocker.patch.object(
            OpenSearchApi, "_get_opensearch_url", return_value="https://os:9200"
        )
        mocker.patch.object(OpenSearchApi, "_get_authorization_token")

        config = OpenSearchApi().get_default_py_config()

        assert config[opensearch_api._POOL_MAXSIZE_ARGUMENT] == 10


class TestClientLifecycle:
    @pytest.fixture(autouse=True)
    def instance(self, mocker):
        OpenSearchClientSingleton._instance = None
        OpenSearchClientSingleton._wrapper_cache.clear()
        instance = object.__new__(OpenSearchClientSingleton)
        instance._cache_lock = threading.RLock()
        instance._default_opensearch_client = None
        instance._federated_connector_cache = {}
        instance._opensearch_api = MagicMock()
        OpenSearchClientSingleton._instance = instance
        mocker.patch.object(OpenSearchApi, "_get_authorization_token")
        self.opensearch_cls = mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearch",
            side_effect=lambda **kwargs: MagicMock(name="opensearch_client"),
        )
        yield instance
        OpenSearchClientSingleton._instance = None
        OpenSearchClientSingleton._wrapper_cache.clear()

    def _federated(self, feature_store_id=7):
        target = ProjectOpenSearchClient(
            opensearch_client=MagicMock(name="federated_client"),
            feature_store_id=feature_store_id,
            is_cluster_client=False,
        )
        OpenSearchClientSingleton._wrapper_cache[f"fs_{feature_store_id}"] = target
        return target

    def test_concurrent_first_use_creates_one_cluster_client(self, mocker, instance):
        mocker.patch.object(OpenSearchApi, "get_default_py_config", return_value={})

        def slow_client(**kwargs):
            time.sleep(0.05)
            return MagicMock(name="cluster_client")

        self.opensearch_cls.side_effect = slow_client
        start = threading.Barrier(8)
        clients = []

        def first_use():
            start.wait()
            clients.append(instance._get_or_create_cluster_client())

        threads = [threading.Thread(target=first_use) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert self.opensearch_cls.call_count == 1
        assert all(client is clients[0] for client in clients)

    def test_concurrent_first_use_gets_a_complete_instance(self, mocker):
        OpenSearchClientSingleton._instance = None

        class SlowOpenSearchApi:
            def __init__(self):
                time.sleep(0.05)

            def get_default_py_config(self):
                return {}

            def _get_authorization_token(self, feature_store_id):
                return "token"

        mocker.patch(
            "hopsworks_common.core.opensearch.OpenSearchApi", SlowOpenSearchApi
        )
        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._get",
            return_value=None,
        )

        with ThreadPoolExecutor(8) as threads:
            wrappers = list(threads.map(OpenSearchClientSingleton, [7] * 8))

        assert all(wrapper is wrappers[0] for wrapper in wrappers)

    def test_refresh_reads_the_connector_again(self, mocker, instance):
        from hsfs.storage_connector import OpenSearchConnector

        connector = MagicMock(spec=OpenSearchConnector)
        connector.connector_options.side_effect = [{"hosts": "old"}, {"hosts": "new"}]
        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._get",
            return_value=connector,
        )
        target = OpenSearchClientSingleton(7)
        failed = target._opensearch_client

        target._refresh_opensearch_connection(failed)
        # A request that failed on the same client, finishing later.
        target._refresh_opensearch_connection(failed)

        assert [c.kwargs["hosts"] for c in self.opensearch_cls.call_args_list] == [
            "old",
            "new",
        ]

    def test_refresh_forgets_the_connector_before_the_client(self, mocker, instance):
        # Another thread can create the next client as soon as the failed one is gone.
        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._get",
            return_value=None,
        )
        target = OpenSearchClientSingleton(7)
        target._is_cluster_client = False
        instance._federated_connector_cache["fs_7"] = "old"
        seen = []

        class Watched(type(target)):
            def __setattr__(self, name, value):
                if name == "_opensearch_client" and value is None:
                    seen.append("fs_7" in instance._federated_connector_cache)
                super().__setattr__(name, value)

        target.__class__ = Watched
        target._detach_client(target._opensearch_client)

        assert seen == [False]

    def test_second_refresh_of_the_cluster_client_keeps_its_replacement(
        self, mocker, instance
    ):
        mocker.patch.object(OpenSearchApi, "get_default_py_config", return_value={})
        target = ProjectOpenSearchClient(opensearch_client=None)
        failed = target._get_opensearch_client()

        target._refresh_opensearch_connection(failed)
        replacement = target._get_opensearch_client()
        # a request that failed on the same client, finishing later
        target._refresh_opensearch_connection(failed)

        failed.close.assert_called_once()
        replacement.close.assert_not_called()
        assert target._get_opensearch_client() is replacement

    def test_second_refresh_of_a_federated_client_keeps_its_replacement(
        self, mocker, instance
    ):
        target = self._federated()
        failed = target._opensearch_client
        replacement = MagicMock(name="replacement")
        mocker.patch.object(
            instance,
            "_get_or_create_opensearch_client",
            return_value=(False, replacement),
        )

        target._refresh_opensearch_connection(failed)
        target._refresh_opensearch_connection(failed)

        failed.close.assert_called_once()
        replacement.close.assert_not_called()
        assert target._opensearch_client is replacement

    def test_search_refreshes_the_client_it_used(self, mocker, instance):
        target = self._federated()
        failed = target._opensearch_client
        failed.search.side_effect = AuthenticationException(401, "expired", {})
        replacement = MagicMock(name="replacement")
        mocker.patch.object(
            instance,
            "_get_or_create_opensearch_client",
            return_value=(False, replacement),
        )

        target._search(index="index", body={})

        failed.close.assert_called_once()
        replacement.search.assert_called_once()

    @pytest.mark.parametrize(
        "method, kwargs",
        [
            ("_search", {"index": "index", "body": {}}),
            ("_count", {"index": "index"}),
            ("_multi_search_request", {"index": "index", "body": []}),
            ("_get_field_mapping", {"index": "index", "field": "f"}),
        ],
    )
    def test_request_sends_with_the_client_it_looked_up(
        self, mocker, instance, method, kwargs
    ):
        """A second lookup could return a replacement, which a refresh after its failure would not name."""
        target = self._federated()
        get_client = mocker.spy(target, "_get_opensearch_client")

        getattr(target, method)(**kwargs)

        assert get_client.call_count == 1

    def test_close_all_closes_federated_and_cluster_clients(self, mocker, instance):
        mocker.patch.object(OpenSearchApi, "get_default_py_config", return_value={})
        cluster_client = instance._get_or_create_cluster_client()
        OpenSearchClientSingleton._wrapper_cache["default"] = ProjectOpenSearchClient(
            opensearch_client=cluster_client
        )
        OpenSearchClientSingleton._wrapper_cache["fs_3"] = ProjectOpenSearchClient(
            opensearch_client=cluster_client, feature_store_id=3
        )
        federated = self._federated()
        federated_client = federated._opensearch_client

        OpenSearchClientSingleton._close_all()

        federated_client.close.assert_called_once()
        cluster_client.close.assert_called_once()
        assert OpenSearchClientSingleton._wrapper_cache == {}
        assert OpenSearchClientSingleton._instance is None

    def test_invalidating_a_wrapper_without_client_creates_none(self, mocker, instance):
        target = self._federated()
        target._opensearch_client = None
        create = mocker.patch.object(instance, "_get_or_create_opensearch_client")

        OpenSearchClientSingleton._invalidate_cache(7, close_opensearch_client=True)

        create.assert_not_called()
        assert "fs_7" not in OpenSearchClientSingleton._wrapper_cache

    @pytest.mark.parametrize(
        "error",
        [
            NotFoundError(404, "index_not_found_exception", {}),
            AuthorizationException(403, "security_exception", {}),
            TransportError(500, "internal_server_error", {}),
        ],
        ids=["missing", "refused", "server_error"],
    )
    def test_http_error_keeps_federated_client(self, mocker, error):
        target = self._federated()
        opensearch_client = target._opensearch_client
        opensearch_client.search.side_effect = error
        invalidate = mocker.patch.object(OpenSearchClientSingleton, "_invalidate_cache")

        with pytest.raises(type(error)):
            target._search(index="index", body={})

        invalidate.assert_not_called()
        opensearch_client.close.assert_not_called()

    def test_error_without_http_status_replaces_federated_client(self, mocker):
        target = self._federated()
        opensearch_client = target._opensearch_client
        opensearch_client.search.side_effect = SerializationError("unreadable")

        with pytest.raises(SerializationError):
            target._search(index="index", body={})

        opensearch_client.close.assert_called_once()
        assert "fs_7" not in OpenSearchClientSingleton._wrapper_cache

    def test_late_failure_on_a_replaced_client_keeps_the_replacement(self):
        target = self._federated()
        failed = target._opensearch_client
        replacement = MagicMock(name="replacement")

        def fail_after_another_refresh(**kwargs):
            target._opensearch_client = replacement
            raise SerializationError("unreadable")

        failed.search.side_effect = fail_after_another_refresh

        with pytest.raises(SerializationError):
            target._search(index="index", body={})

        replacement.close.assert_not_called()
        assert OpenSearchClientSingleton._wrapper_cache["fs_7"] is target
        assert target._opensearch_client is replacement

    def test_logout_during_client_creation_closes_the_new_client(
        self, mocker, instance
    ):
        target = self._federated()
        target._opensearch_client = None
        created = MagicMock(name="created")
        logout = threading.Thread(target=OpenSearchClientSingleton._close_all)

        def create_while_logging_out(feature_store_id):
            logout.start()
            # Logout reaches the wrapper's lock while the client is still being created.
            time.sleep(0.05)
            return False, created

        mocker.patch.object(
            instance,
            "_get_or_create_opensearch_client",
            side_effect=create_while_logging_out,
        )

        target._get_opensearch_client()
        logout.join(timeout=30)

        assert not logout.is_alive()
        created.close.assert_called_once()
        assert target._opensearch_client is None
        assert OpenSearchClientSingleton._wrapper_cache == {}

    def test_wrapper_dropped_on_logout_creates_no_client(self, mocker, instance):
        target = self._federated()
        target._opensearch_client = None
        create = mocker.patch.object(instance, "_get_or_create_opensearch_client")

        OpenSearchClientSingleton._close_all()
        with pytest.raises(FeatureStoreException, match="closed"):
            target._get_opensearch_client()

        create.assert_not_called()

    def test_lookup_that_a_logout_overtakes_gets_no_client_of_the_next_login(
        self, mocker
    ):
        mocker.patch.object(
            OpenSearchClientSingleton,
            "_get_or_create_opensearch_client",
            return_value=(False, MagicMock(name="client")),
        )
        OpenSearchClientSingleton._instance = None
        OpenSearchClientSingleton(feature_store_id=7)
        before = OpenSearchClientSingleton._instance

        OpenSearchClientSingleton._close_all()
        OpenSearchClientSingleton(feature_store_id=7)

        with pytest.raises(FeatureStoreException, match="closed"):
            before._get_client_wrapper(7)

    def test_lookup_while_logout_closes_a_client_creates_nothing(
        self, mocker, instance
    ):
        target = self._federated()
        create = mocker.patch.object(instance, "_get_or_create_opensearch_client")
        lookups = []

        def look_up_while_closing():
            # The wrapper has left the cache, so these would otherwise create a new wrapper and cluster client.
            for lookup in (
                lambda: OpenSearchClientSingleton(feature_store_id=7),
                instance._get_or_create_cluster_client,
            ):
                with pytest.raises(FeatureStoreException, match="closed"):
                    lookup()
                lookups.append(lookup)

        target._opensearch_client.close.side_effect = look_up_while_closing

        OpenSearchClientSingleton._close_all()

        assert len(lookups) == 2
        create.assert_not_called()
        self.opensearch_cls.assert_not_called()
        assert OpenSearchClientSingleton._wrapper_cache == {}

    @pytest.mark.parametrize("is_cluster_client", [False, True])
    def test_authentication_error_after_logout_reports_a_closed_client(
        self, mocker, instance, is_cluster_client
    ):
        if is_cluster_client:
            mocker.patch.object(OpenSearchApi, "get_default_py_config", return_value={})
            target = ProjectOpenSearchClient(opensearch_client=None)
            OpenSearchClientSingleton._wrapper_cache["default"] = target
        else:
            target = self._federated()
        opensearch_client = target._get_opensearch_client()

        def expire_after_logout(**kwargs):
            OpenSearchClientSingleton._close_all()
            raise AuthenticationException(401, "expired", {})

        opensearch_client.search.side_effect = expire_after_logout

        with pytest.raises(FeatureStoreException, match="closed"):
            target._search(index="index", body={})

    def test_timeout_keeps_the_client(self, mocker):
        mocker.patch("retrying.time.sleep")
        target = self._federated()
        opensearch_client = target._opensearch_client
        opensearch_client.search.side_effect = [
            ConnectionTimeout("TIMEOUT", "Read timed out", None),
            {"hits": {}},
        ]
        refresh = mocker.spy(target, "_refresh_opensearch_connection")

        assert target._search(index="index", body={}) == {"hits": {}}

        refresh.assert_not_called()
        opensearch_client.close.assert_not_called()
        assert opensearch_client.search.call_count == 2

    @pytest.mark.parametrize(
        "connector_pool_maxsize, expected", [(None, 10), ("20", 20)]
    )
    def test_federated_client_pool_maxsize(
        self, mocker, monkeypatch, instance, connector_pool_maxsize, expected
    ):
        monkeypatch.delenv(OPENSEARCH_CONFIG.POOL_MAXSIZE_ENV_VAR, raising=False)
        config = {"hosts": [{"host": "federated", "port": 9200}]}
        if connector_pool_maxsize is not None:
            config[OPENSEARCH_CONFIG.POOL_MAXSIZE] = connector_pool_maxsize
        mocker.patch.object(
            instance, "_get_federated_opensearch_config", return_value=config
        )

        instance._get_or_create_opensearch_client(7)

        assert (
            self.opensearch_cls.call_args.kwargs[opensearch_api._POOL_MAXSIZE_ARGUMENT]
            == expected
        )

    def test_refreshed_federated_client_reads_the_environment_again(
        self, mocker, monkeypatch, instance
    ):
        cached_config = {"hosts": [{"host": "federated", "port": 9200}]}
        mocker.patch.object(
            instance, "_get_federated_opensearch_config", return_value=cached_config
        )
        monkeypatch.delenv(OPENSEARCH_CONFIG.POOL_MAXSIZE_ENV_VAR, raising=False)
        instance._get_or_create_opensearch_client(7)
        monkeypatch.setenv(OPENSEARCH_CONFIG.POOL_MAXSIZE_ENV_VAR, "25")

        instance._get_or_create_opensearch_client(7)

        assert (
            self.opensearch_cls.call_args.kwargs[opensearch_api._POOL_MAXSIZE_ARGUMENT]
            == 25
        )
        assert cached_config == {"hosts": [{"host": "federated", "port": 9200}]}

    def test_invalid_connector_pool_maxsize_is_not_cached(self, mocker, instance):
        from hsfs.storage_connector import OpenSearchConnector

        connector = MagicMock(spec=OpenSearchConnector)
        connector.connector_options.side_effect = [
            {OPENSEARCH_CONFIG.POOL_MAXSIZE: "many"},
            {OPENSEARCH_CONFIG.POOL_MAXSIZE: "25"},
        ]
        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._get",
            return_value=connector,
        )

        with pytest.raises(FeatureStoreException, match="opensearchpy.pool_maxsize"):
            instance._get_federated_opensearch_config(7)
        # The connector was corrected on the backend.
        config = instance._get_federated_opensearch_config(7)

        assert config == {OPENSEARCH_CONFIG.POOL_MAXSIZE: 25}
        assert instance._federated_connector_cache["fs_7"] == config

    def test_feature_store_without_connector_keeps_its_own_client(
        self, mocker, instance
    ):
        mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi._get",
            return_value=None,
        )
        default_config = {"hosts": [{"host": "cluster", "port": 9200}]}
        instance._opensearch_api.get_default_py_config.return_value = default_config

        is_cluster_client, opensearch_client = (
            instance._get_or_create_opensearch_client(7)
        )

        assert is_cluster_client is False
        assert opensearch_client is not instance._default_opensearch_client
        assert self.opensearch_cls.call_args.kwargs["hosts"] == default_config["hosts"]


class TestOpensearchRequestOption:
    def test_version_1_no_options(self, monkeypatch):
        monkeypatch.setattr(OpensearchRequestOption, "get_version", lambda: (1, 1))
        options = OpensearchRequestOption.get_options({})
        assert options == {"timeout": "30s"}

    def test_version_1_with_options_timeout_int(self, monkeypatch):
        monkeypatch.setattr(OpensearchRequestOption, "get_version", lambda: (1, 1))
        options = OpensearchRequestOption.get_options({"timeout": 45})
        assert options == {"timeout": "45s"}

    def test_version_2_3_no_options(self, monkeypatch):
        monkeypatch.setattr(OpensearchRequestOption, "get_version", lambda: (2, 3))
        options = OpensearchRequestOption.get_options({})
        assert options == {"timeout": 30}

    def test_version_2_3_with_options(self, monkeypatch):
        monkeypatch.setattr(OpensearchRequestOption, "get_version", lambda: (2, 3))
        options = OpensearchRequestOption.get_options({"timeout": 50})
        assert options == {"timeout": 50}


class TestMultiSearchReportsFailedEntries:
    """A search that fails inside a batch fails the way it does on its own.

    OpenSearch answers a multi-search with HTTP 200 and puts each failure in its
    own entry, so nothing raises. Reading hits out of such an entry yields no
    results, which is indistinguishable from a key that genuinely matched
    nothing: a permission error, a shard failure or an overloaded node then
    reads as missing feature data.
    """

    def _client(self, mocker, responses):
        client = ProjectOpenSearchClient.__new__(ProjectOpenSearchClient)
        inner = mocker.Mock()
        inner.msearch.return_value = {"responses": responses}
        mocker.patch.object(client, "_get_opensearch_client", return_value=inner)
        return client

    FORBIDDEN = {
        "error": {
            "type": "security_exception",
            "reason": "no permissions for [indices:data/read/search]",
        },
        "status": 403,
    }

    def test_a_failed_entry_raises(self, mocker):
        client = self._client(mocker, [self.FORBIDDEN])

        with pytest.raises(VectorDatabaseException) as raised:
            client._multi_search(body=[])

        assert "no permissions" in str(raised.value)

    def test_a_failure_beside_a_success_still_raises(self, mocker):
        """One bad entry must not be hidden by the entries that worked."""
        client = self._client(
            mocker, [{"hits": {"hits": [{"_source": {"a": 1}}]}}, self.FORBIDDEN]
        )

        with pytest.raises(VectorDatabaseException):
            client._multi_search(body=[])

    def test_matching_nothing_is_not_a_failure(self, mocker):
        client = self._client(mocker, [{"hits": {"hits": []}}, {"hits": {"hits": []}}])

        assert client._multi_search(body=[])["responses"] == [
            {"hits": {"hits": []}},
            {"hits": {"hits": []}},
        ]

    def test_an_unreadable_entry_raises(self, mocker):
        client = self._client(mocker, ["not a response"])

        with pytest.raises(VectorDatabaseException):
            client._multi_search(body=[])
