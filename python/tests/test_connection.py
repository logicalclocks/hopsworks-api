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
from unittest.mock import MagicMock

import pytest
from hopsworks_common.client.exceptions import RestAPIError
from hsml.connection import (
    HOPSWORKS_PORT_DEFAULT,
    HOSTNAME_VERIFICATION_DEFAULT,
    Connection,
)
from hsml.constants import HOSTS


class TestConnection:
    # constants

    def test_constants(self):
        # The purpose of this test is to ensure that (1) we don't make undesired changes to contant values
        # that might break things somewhere else, and (2) we remember to update the pytests accordingly by
        # adding / removing / updating tests, if necessary.
        assert HOSTS.SAAS_HOST == "eu-west.cloud.hopsworks.ai"
        assert HOPSWORKS_PORT_DEFAULT == 443
        assert HOSTNAME_VERIFICATION_DEFAULT is False

    # constructor

    def test_constructor_default(self, mocker):
        # Arrange
        class MockConnection:
            pass

        mock_connection = MockConnection()
        mock_connection._connect = mocker.MagicMock()
        mock_connection.init = Connection.__init__

        # Act
        mock_connection.init(mock_connection)

        # Assert
        assert mock_connection._host is None
        assert mock_connection._port == HOPSWORKS_PORT_DEFAULT
        assert mock_connection._project is None
        assert mock_connection._hostname_verification == HOSTNAME_VERIFICATION_DEFAULT
        assert mock_connection._trust_store_path is None
        assert mock_connection._api_key_file is None
        assert mock_connection._api_key_value is None
        assert not mock_connection._connected
        mock_connection._connect.assert_called_once()

    def test_constructor(self, mocker):
        # Arrange
        class MockConnection:
            pass

        mock_connection = MockConnection()
        mock_connection._connect = mocker.MagicMock()
        mock_connection.init = Connection.__init__

        # Act
        mock_connection.init(
            mock_connection,
            host="host",
            port=1234,
            project="project",
            hostname_verification=False,
            trust_store_path="ts_path",
            api_key_file="ak_file",
            api_key_value="ak_value",
        )

        # Assert
        assert mock_connection._host == "host"
        assert mock_connection._port == 1234
        assert mock_connection._project == "project"
        assert not mock_connection._hostname_verification
        assert mock_connection._trust_store_path == "ts_path"
        assert mock_connection._api_key_file == "ak_file"
        assert mock_connection._api_key_value == "ak_value"
        assert not mock_connection._connected
        mock_connection._connect.assert_called_once()

    # handlers

    def test_get_model_registry(self, mocker):
        # Arrange. A spec'd ModelRegistryApi makes a call to the pre-rename
        # public name (.get) raise instead of silently passing on an
        # auto-created mock attribute.
        from hsml.core.model_registry_api import ModelRegistryApi

        mock_connection = mocker.MagicMock()
        mock_connection._get_model_registry = Connection._get_model_registry
        mock_connection._model_registry_api = mocker.MagicMock(spec=ModelRegistryApi)
        mock_connection._model_registry_api._get = mocker.MagicMock(return_value="mr")

        # Act
        mr = mock_connection._get_model_registry(mock_connection)

        # Assert
        assert mr == "mr"
        mock_connection._model_registry_api._get.assert_called_once()

    def test_get_model_serving(self, mocker):
        # Arrange (spec'd ModelServingApi — see test_get_model_registry).
        from hsml.core.model_serving_api import ModelServingApi

        mock_connection = mocker.MagicMock()
        mock_connection._get_model_serving = Connection._get_model_serving
        mock_connection._model_serving_api = mocker.MagicMock(spec=ModelServingApi)
        mock_connection._model_serving_api._get = mocker.MagicMock(return_value="ms")

        # Act
        ms = mock_connection._get_model_serving(mock_connection)

        # Assert
        assert ms == "ms"
        mock_connection._model_serving_api._get.assert_called_once()

    # connection

    # TODO: Add tests for connection-related methods

    def test_connect(self, mocker):
        pass

    def test_close(self, mocker):
        pass

    def test_connection(self, mocker):
        pass


class TestProvideProject:
    # Tests for Connection._provide_project (runs during hopsworks.login() after the
    # client is initialized) and Connection._load_serving_defaults (runs on first use
    # of anything model-serving related).

    @pytest.fixture
    def conn(self):
        conn = MagicMock(spec=Connection)
        conn._connected = True
        conn._project = None
        conn._engine = "python"
        conn._serving_defaults_loaded = False
        conn._serving_defaults_loading = False
        conn._serving_defaults_lock = threading.RLock()
        conn._variable_api = MagicMock()
        conn._model_serving_api = MagicMock()
        # Bind the real methods so the decorator can read _connected from our mock.
        conn._provide_project = Connection._provide_project.__get__(conn, Connection)
        conn._load_serving_defaults = Connection._load_serving_defaults.__get__(
            conn, Connection
        )
        return conn

    @pytest.fixture
    def client_instance(self, mocker):
        hw_client = MagicMock()
        hw_client._project_name = None
        hw_client._is_external.return_value = True
        hw_client._provide_project = MagicMock()
        mocker.patch(
            "hopsworks_common.connection.client._get_instance", return_value=hw_client
        )
        return hw_client

    @pytest.fixture(autouse=True)
    def _stub_hsfs_engine(self, mocker):
        self.engine_get = mocker.patch("hsfs.engine._get_instance")

    def _make_rest_error(self, status_error_code, error_code):
        err = RestAPIError.__new__(RestAPIError)
        err.response = MagicMock()
        err.response.error_code = status_error_code
        err.error_code = error_code
        return err

    def test_name_delegates_to_external_client(self, conn, client_instance):
        conn._provide_project(name="proj")
        assert conn._project == "proj"
        client_instance._provide_project.assert_called_once_with("proj")

    def test_name_is_not_forwarded_when_internal(self, conn, client_instance):
        client_instance._is_external.return_value = False
        conn._provide_project(name="proj")
        assert conn._project == "proj"
        client_instance._provide_project.assert_not_called()

    def test_uses_client_project_name_when_already_set(self, conn, client_instance):
        client_instance._project_name = "already-set"
        conn._provide_project()
        assert conn._project == "already-set"

    def test_short_circuits_when_no_project(self, conn, client_instance):
        conn._provide_project()
        conn._load_serving_defaults()
        conn._variable_api._get_data_science_profile_enabled.assert_not_called()
        conn._model_serving_api._load_default_configuration.assert_not_called()

    def test_provide_project_defers_serving_defaults(self, conn, client_instance):
        # Login no longer pays for the serving lookups; they run on first use.
        client_instance._project_name = "proj"
        conn._variable_api._get_data_science_profile_enabled.return_value = True
        conn._provide_project()
        conn._model_serving_api._load_default_configuration.assert_not_called()
        conn._variable_api._get_data_science_profile_enabled.assert_not_called()

    def test_python_engine_does_not_warm_up_hsfs(self, conn, client_instance):
        client_instance._project_name = "proj"
        conn._provide_project()
        self.engine_get.assert_not_called()
        conn._engine = "spark"
        conn._provide_project()
        self.engine_get.assert_called_once()

    def test_loads_default_configuration_when_profile_enabled(
        self, conn, client_instance
    ):
        client_instance._project_name = "proj"
        conn._variable_api._get_data_science_profile_enabled.return_value = True
        conn._provide_project()
        conn._load_serving_defaults()
        conn._load_serving_defaults()  # idempotent
        conn._model_serving_api._load_default_configuration.assert_called_once()

    def test_skips_default_configuration_when_profile_disabled(
        self, conn, client_instance, mocker
    ):
        set_kserve = mocker.patch(
            "hopsworks_common.connection.client._set_kserve_installed"
        )
        set_limits = mocker.patch(
            "hopsworks_common.connection.client._set_serving_num_instances_limits"
        )
        set_knative = mocker.patch(
            "hopsworks_common.connection.client._set_knative_domain"
        )
        client_instance._project_name = "proj"
        conn._variable_api._get_data_science_profile_enabled.return_value = False
        conn._provide_project()
        conn._load_serving_defaults()
        conn._model_serving_api._load_default_configuration.assert_not_called()
        # Serving off: the getters get definite values rather than None.
        set_kserve.assert_called_once_with(False)
        set_limits.assert_called_once_with([-1, -1])
        set_knative.assert_called_once_with("")

    def test_missing_serving_scope_is_swallowed(self, conn, client_instance, capsys):
        # 403 + 320004 means the API key lacks the SERVING scope; model serving is disabled
        # but the caller must still succeed.
        client_instance._project_name = "proj"
        conn._variable_api._get_data_science_profile_enabled.return_value = True
        conn._model_serving_api._load_default_configuration.side_effect = (
            self._make_rest_error(status_error_code=403, error_code=320004)
        )
        conn._provide_project()
        conn._load_serving_defaults()
        assert "SERVING" in capsys.readouterr().out

    def test_other_rest_api_errors_are_reraised(self, conn, client_instance):
        client_instance._project_name = "proj"
        conn._variable_api._get_data_science_profile_enabled.return_value = True
        conn._model_serving_api._load_default_configuration.side_effect = (
            self._make_rest_error(status_error_code=500, error_code=999999)
        )
        conn._provide_project()
        with pytest.raises(RestAPIError):
            conn._load_serving_defaults()
        # A failed load must not be remembered as done: the next call retries.
        assert conn._serving_defaults_loaded is False
        conn._model_serving_api._load_default_configuration.side_effect = None
        conn._load_serving_defaults()
        assert conn._serving_defaults_loaded is True
        assert conn._model_serving_api._load_default_configuration.call_count == 2

    def test_load_is_not_reentrant(self, conn, client_instance):
        # Loading reads the serving settings itself; a nested call must no-op
        # instead of recursing, and the load still counts as done afterwards.
        client_instance._project_name = "proj"
        conn._variable_api._get_data_science_profile_enabled.return_value = True
        conn._model_serving_api._load_default_configuration.side_effect = lambda: (
            conn._load_serving_defaults()
        )
        conn._provide_project()
        conn._load_serving_defaults()
        conn._model_serving_api._load_default_configuration.assert_called_once()
        assert conn._serving_defaults_loaded is True

    def test_missing_scope_counts_as_loaded(
        self, conn, client_instance, capsys, mocker
    ):
        set_kserve = mocker.patch(
            "hopsworks_common.connection.client._set_kserve_installed"
        )
        client_instance._project_name = "proj"
        conn._variable_api._get_data_science_profile_enabled.return_value = True
        conn._model_serving_api._load_default_configuration.side_effect = (
            self._make_rest_error(status_error_code=403, error_code=320004)
        )
        conn._provide_project()
        conn._load_serving_defaults()
        conn._load_serving_defaults()
        assert capsys.readouterr().out.count("SERVING") == 1
        set_kserve.assert_called_once_with(False)


class TestServingDefaultsAcrossThreads:
    def test_threads_wait_for_the_one_load(self):
        # 64 threads calling an agent on a cold connection: all but the loading
        # thread saw the in-progress flag, went on before the istio client
        # existed, and failed with "no inference gateway" (398 of 399 on prod).
        loading = threading.Event()
        release = threading.Event()
        loads = []

        class Variables:
            def _get_data_science_profile_enabled(self):
                return True

        class Serving:
            def _load_default_configuration(self):
                loads.append(threading.get_ident())
                loading.set()
                assert release.wait(10)

        class Offline(Connection):
            def _connect(self):
                self._connected = True
                self._project = "proj"
                self._variable_api = Variables()
                self._model_serving_api = Serving()

        conn = Offline()
        returned_after_load = []

        def call():
            conn._load_serving_defaults()
            returned_after_load.append(release.is_set())

        first = threading.Thread(target=call)
        first.start()
        assert loading.wait(5)
        others = [threading.Thread(target=call) for _ in range(16)]
        for t in others:
            t.start()
        # Give the others time to return early, as they did without the lock.
        first.join(0.5)
        release.set()
        for t in [first, *others]:
            t.join(10)
            assert not t.is_alive()

        assert returned_after_load == [True] * 17
        assert len(loads) == 1
        assert conn._serving_defaults_loaded is True
