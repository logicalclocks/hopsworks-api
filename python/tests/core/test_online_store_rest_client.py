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
import pytest
import requests
from furl import furl
from hopsworks_common.client import exceptions, online_store_rest_client


class TestOnlineStoreRestClient:
    def test_stop_closes_a_client_being_initialized(self, monkeypatch, mocker):
        import threading
        from concurrent.futures import ThreadPoolExecutor

        initializing = threading.Event()
        finish_ping = threading.Event()
        stopping = threading.Event()
        instance = mocker.Mock()

        def create(**kwargs):
            initializing.set()
            assert finish_ping.wait(timeout=5)
            return instance

        def stop():
            stopping.set()
            online_store_rest_client._stop()

        monkeypatch.setattr(online_store_rest_client, "_online_store_rest_client", None)
        monkeypatch.setattr(
            online_store_rest_client, "OnlineStoreRestClientSingleton", create
        )
        with ThreadPoolExecutor(max_workers=2) as executor:
            started = executor.submit(
                online_store_rest_client._init_or_reset_online_store_rest_client
            )
            try:
                assert initializing.wait(timeout=5)
                stopped = executor.submit(stop)
                assert stopping.wait(timeout=5)
            finally:
                finish_ping.set()
            started.result(timeout=5)
            stopped.result(timeout=5)

        instance._close.assert_called_once_with()
        assert online_store_rest_client._online_store_rest_client is None

    def test_setup_rest_client_external(self, mocker):
        # Arrange
        online_store_rest_client._online_store_rest_client = None

        mocker.patch("hopsworks_common.client._is_external", return_value=True)
        mocker.patch("hopsworks_common.client._get_instance")
        variable_api_mock = mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_loadbalancer_external_domain",
            return_value="eu-west.cloud.hopsworks.ai",
        )
        ping_rdrs_mock = mocker.patch(
            "hopsworks_common.client.online_store_rest_client.OnlineStoreRestClientSingleton._is_connected",
        )

        # Act
        online_store_rest_client._init_or_reset_online_store_rest_client()
        online_store_rest_client_instance = online_store_rest_client._get_instance()

        # Assert
        variable_api_mock.assert_called_once()
        assert (
            online_store_rest_client_instance._current_config["host"]
            == "eu-west.cloud.hopsworks.ai"
        )
        assert online_store_rest_client_instance._current_config["port"] == 4406
        assert online_store_rest_client_instance._current_config["verify_certs"] is True
        assert online_store_rest_client_instance._base_url == furl(
            "https://eu-west.cloud.hopsworks.ai:4406/0.1.0"
        )
        assert ping_rdrs_mock.call_count == 1

    def test_setup_online_store_rest_client_internal(self, mocker):
        # Arrange
        online_store_rest_client._online_store_rest_client = None

        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mocker.patch("hopsworks_common.client._get_instance")
        variable_api_mock = mocker.patch(
            "hopsworks_common.core.variable_api.VariableApi._get_service_discovery_domain",
            return_value="consul",
        )
        optional_config = {"api_key": "provided_api_key"}
        ping_rdrs_mock = mocker.patch(
            "hopsworks_common.client.online_store_rest_client.OnlineStoreRestClientSingleton._is_connected",
        )

        # Act
        with pytest.raises(exceptions.FeatureStoreException):
            online_store_rest_client._init_or_reset_online_store_rest_client()
        online_store_rest_client._init_or_reset_online_store_rest_client(
            optional_config=optional_config
        )
        online_store_rest_client_instance = online_store_rest_client._get_instance()

        # Assert
        assert variable_api_mock.call_count == 2
        assert (
            online_store_rest_client_instance._current_config["host"]
            == "rdrs.service.consul"
        )
        assert online_store_rest_client_instance._current_config["port"] == 4406
        assert online_store_rest_client_instance._current_config["verify_certs"] is True
        assert online_store_rest_client_instance._base_url == furl(
            "https://rdrs.service.consul:4406/0.1.0"
        )
        assert online_store_rest_client_instance._auth._token == "provided_api_key"
        assert ping_rdrs_mock.call_count == 1


class TestPing:
    def _client(self, mocker, ping_error):
        rest_client = online_store_rest_client.OnlineStoreRestClientSingleton.__new__(
            online_store_rest_client.OnlineStoreRestClientSingleton
        )
        rest_client._pool = mocker.Mock()
        mocker.patch.object(rest_client, "_send_request", side_effect=ping_error)
        return rest_client

    def test_an_unverified_certificate_says_how_to_trust_it(self, mocker):
        rest_client = self._client(
            mocker, requests.exceptions.SSLError("hostname mismatch")
        )

        with pytest.raises(exceptions.HopsworksSSLClientError) as e_info:
            rest_client._is_connected()

        assert "'ca_certs'" in str(e_info.value)
        assert "'verify_certs': False" in str(e_info.value)

    def test_an_unreachable_server_names_the_sql_client(self, mocker):
        rest_client = self._client(
            mocker, requests.exceptions.ConnectionError("Connection refused")
        )

        with pytest.raises(requests.exceptions.ConnectionError) as e_info:
            rest_client._is_connected()

        assert "online feature store REST server" in str(e_info.value)
        assert "force_sql_client=True" in str(e_info.value)

    def test_a_connect_timeout_keeps_its_own_error(self, mocker):
        timeout = requests.exceptions.ConnectTimeout("no answer within 2 seconds")
        rest_client = self._client(mocker, timeout)

        with pytest.raises(requests.exceptions.ConnectTimeout) as e_info:
            rest_client._is_connected()

        assert e_info.value is timeout

    def test_a_proxy_failure_keeps_its_own_error(self, mocker):
        proxy_error = requests.exceptions.ProxyError("proxy refused the tunnel")
        rest_client = self._client(mocker, proxy_error)

        with pytest.raises(requests.exceptions.ProxyError) as e_info:
            rest_client._is_connected()

        assert e_info.value is proxy_error
