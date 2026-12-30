#
#   Copyright 2023 Hopsworks AB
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
import getpass
import importlib
import json
import os
import shutil
import tempfile
import uuid
from contextlib import contextmanager
from unittest import TestCase, mock, skip

import hopsworks
import hopsworks_common.client
import pytest
import requests
from hopsworks.client import exceptions
from hopsworks.project import Project
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.constants import HOSTS


@contextmanager
def input(*cmds):
    """Replace input."""
    hidden_cmds = [c.get("hidden") for c in cmds if isinstance(c, dict)]
    with mock.patch("getpass.getpass", side_effect=hidden_cmds):
        yield


class TestLogin(TestCase):
    """Test hopsworks login."""

    def setUp(self):
        if not hasattr(self, "system_tmp"):
            importlib.reload(tempfile)
            self.system_tmp = tempfile.gettempdir()

        self.cwd_path = os.path.join(self.system_tmp, str(uuid.uuid4()))
        self.temp_dir = os.path.join(self.cwd_path, "tmp")
        self.home_dir = os.path.join(self.cwd_path, "home")

        os.environ["TMP"] = self.temp_dir
        os.environ["HOME"] = self.home_dir

        os.mkdir(self.cwd_path)
        os.mkdir(self.temp_dir)
        os.mkdir(self.home_dir)

        importlib.reload(tempfile)

        os.chdir(self.cwd_path)

    def tearDown(self):
        os.environ["TMP"] = self.system_tmp
        shutil.rmtree(self.cwd_path)
        hopsworks.logout()

    def _check_api_key_existence(self):
        path = hopsworks._get_cached_api_key_path()

        api_key_name = ".hw_api_key"
        api_key_folder = f".{getpass.getuser()}_hopsworks_app"

        # Path for current working directory api key
        cwd_api_key_path = os.path.join(os.getcwd(), api_key_name)

        # Path for home api key
        home_dir_path = os.path.expanduser("~")
        home_api_key_path = os.path.join(home_dir_path, api_key_folder, api_key_name)

        # Path for tmp api key
        temp_dir_path = tempfile.gettempdir()
        temp_api_key_path = os.path.join(temp_dir_path, api_key_folder, api_key_name)

        return (
            path,
            path == cwd_api_key_path,
            path == home_api_key_path,
            path == temp_api_key_path,
        )

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_api_key_as_input(self):
        # Should accept api key as input from command line

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is True and not os.path.exists(path)
        assert in_tmp is False

        with input({"hidden": os.environ["APP_API_KEY"]}):
            project = hopsworks.login()
            self.assertTrue(isinstance(project, Project))

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is True and os.path.exists(path)
        assert in_tmp is False

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_api_key_as_argument(self):
        # Should accept api key as argument
        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is True and not os.path.exists(path)
        assert in_tmp is False
        # Should create API key in home by default
        project = hopsworks.login(api_key_value=os.environ["APP_API_KEY"])
        self.assertTrue(isinstance(project, Project))

        self.api_key_path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is True and not os.path.exists(path)
        assert in_tmp is False

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_cmd_input_incorrect(self):
        # Should fail to login with incorrect API key

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is True and not os.path.exists(path)
        assert in_tmp is False

        with (
            self.assertRaises(exceptions.RestAPIError),
            input({"hidden": "incorrect_api_key"}),
        ):
            hopsworks.login()

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_fallback_to_tmp(self):
        # Should fall back to storing api key in tmp folder if home is not write and executable for user
        os.chmod(self.home_dir, 0o400)

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is False
        assert in_tmp is True and not os.path.exists(path)

        # Should use API key in tmp folder
        with input({"hidden": os.environ["APP_API_KEY"]}):
            project = hopsworks.login()
            self.assertTrue(isinstance(project, Project))

        assert in_cwd is False
        assert in_home is False
        assert in_tmp is True and os.path.exists(path)

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_use_cwd_api_key(self):
        # Should use API key in cwd if exists

        api_key_path = os.path.join(os.getcwd(), ".hw_api_key")
        with open(api_key_path, "w") as f:
            f.write(os.environ["APP_API_KEY"])

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is True and os.path.exists(path)
        assert in_home is False
        assert in_tmp is False

        project = hopsworks.login()
        self.assertTrue(isinstance(project, Project))

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is True and os.path.exists(path)
        assert in_home is False
        assert in_tmp is False

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_use_home_api_key(self):
        # Should use API key in home if exists

        api_key_folder_path = os.path.join(
            os.path.expanduser("~"), f".{getpass.getuser()}_hopsworks_app"
        )
        os.mkdir(api_key_folder_path)
        with open(os.path.join(api_key_folder_path, ".hw_api_key"), "w") as f:
            f.write(os.environ["APP_API_KEY"])

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is True and os.path.exists(path)
        assert in_tmp is False

        project = hopsworks.login()
        self.assertTrue(isinstance(project, Project))

        path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

        assert in_cwd is False
        assert in_home is True and os.path.exists(path)
        assert in_tmp is False

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_api_key_as_environ(self):
        # Should accept api key as environmet variable
        try:
            os.environ["HOPSWORKS_API_KEY"] = os.environ["APP_API_KEY"]

            path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

            assert in_cwd is False
            assert in_home is True and not os.path.exists(path)
            assert in_tmp is False

            project = hopsworks.login()
            self.assertTrue(isinstance(project, Project))

            path, in_cwd, in_home, in_tmp = self._check_api_key_existence()

            assert in_cwd is False
            assert in_home is True and not os.path.exists(path)
            assert in_tmp is False
        except Exception as e:
            raise e
        finally:
            del os.environ["HOPSWORKS_API_KEY"]

    @skip(
        "To be removed once https://hopsworks.atlassian.net/browse/FSTORE-1474 is resolved."
    )
    def test_login_newline_in_api_key(self):
        try:
            imaginaryApiKey = "ImaginaryApiKey\n"
            hopsworks.login(api_key_value=imaginaryApiKey)
        except Exception as e:
            self.assertNotIn(imaginaryApiKey.strip(), str(e))


class TestLoginUnit:
    """Unit tests for hopsworks.login() — all network I/O is mocked."""

    def setup_method(self):
        # Arrange — reset module globals so tests are isolated.
        hopsworks._connected_project = None
        hopsworks._hw_connection = hopsworks.Connection._connection

    def teardown_method(self):
        hopsworks._connected_project = None
        hopsworks._hw_connection = hopsworks.Connection._connection

    def _mock_conn_factory(self, mocker, mock_project):
        """Patch Connection.connection to return a mock connection instance."""
        mock_conn_instance = mocker.MagicMock()
        mock_conn_instance._get_project.return_value = mock_project
        mock_conn_factory = mocker.patch.object(
            hopsworks.Connection, "_connection", return_value=mock_conn_instance
        )
        return mock_conn_factory, mock_conn_instance

    def _patch_side_effects(self, mocker, mock_project):
        """Suppress helpers that are not under test."""
        # hopsworks.client gets overridden to the hopsworks/client/ subpackage
        # (which lacks stop()) once `from hopsworks.client import exceptions` runs.
        # create=True injects stop() into that subpackage namespace.
        mocker.patch("hopsworks.client._stop", create=True)
        mocker.patch("hopsworks._prompt_project", return_value=mock_project)
        mocker.patch("hopsworks._set_active_project")
        mocker.patch("hopsworks._initialize_module_apis")

    # ── SaaS paths ────────────────────────────────────────────────────────────

    def test_login_saas_with_api_key_value(self, mocker):
        # Arrange
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://eu-west.cloud.hopsworks.ai/p/1"
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mock_project)
        self._patch_side_effects(mocker, mock_project)

        # Act
        result = hopsworks.login(api_key_value="test-api-key")

        # Assert
        mock_conn_factory.assert_called_once()
        call_kwargs = mock_conn_factory.call_args.kwargs
        assert call_kwargs["host"] == HOSTS.SAAS_HOST
        assert call_kwargs["api_key_value"] == "test-api-key"
        assert result is mock_project

    def test_login_saas_with_cached_key_file(self, mocker, tmp_path):
        # Arrange — a cached .hw_api_key file already exists on disk.
        api_key_path = tmp_path / ".hw_api_key"
        api_key_path.write_text("cached-key")
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://eu-west.cloud.hopsworks.ai/p/1"
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mock_project)
        self._patch_side_effects(mocker, mock_project)
        mocker.patch(
            "hopsworks._get_cached_api_key_path", return_value=str(api_key_path)
        )

        # Act
        result = hopsworks.login()

        # Assert — connection must be opened with the cached key file, not a value.
        mock_conn_factory.assert_called_once()
        call_kwargs = mock_conn_factory.call_args.kwargs
        assert call_kwargs["api_key_file"] == str(api_key_path)
        assert result is mock_project

    def test_login_saas_prefers_the_hopsworks_api_key_env_var_to_a_cached_key(
        self, mocker, monkeypatch, tmp_path
    ):
        # Arrange — both a cached .hw_api_key and HOPSWORKS_API_KEY are there.
        api_key_path = tmp_path / ".hw_api_key"
        api_key_path.write_text("cached-key")
        monkeypatch.setenv("HOPSWORKS_API_KEY", "env-key")
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://eu-west.cloud.hopsworks.ai/p/1"
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mock_project)
        self._patch_side_effects(mocker, mock_project)
        mocker.patch(
            "hopsworks._get_cached_api_key_path", return_value=str(api_key_path)
        )

        # Act
        result = hopsworks.login()

        # Assert — the key the user set wins over the cached one.
        mock_conn_factory.assert_called_once()
        assert mock_conn_factory.call_args.kwargs["api_key_value"] == "env-key"
        assert result is mock_project

    def test_login_saas_prompts_and_saves_key_when_no_cached_file(
        self, mocker, tmp_path
    ):
        # Arrange — no cached key; login must prompt the user and persist the result.
        api_key_path = tmp_path / "subdir" / ".hw_api_key"  # parent does not exist yet
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://eu-west.cloud.hopsworks.ai/p/1"
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mock_project)
        self._patch_side_effects(mocker, mock_project)
        mocker.patch(
            "hopsworks._get_cached_api_key_path", return_value=str(api_key_path)
        )
        mock_getpass = mocker.patch("getpass.getpass", return_value="prompted-key")

        # Act
        result = hopsworks.login()

        # Assert
        mock_getpass.assert_called_once()
        mock_conn_factory.assert_called_once()
        call_kwargs = mock_conn_factory.call_args.kwargs
        assert call_kwargs["api_key_value"] == "prompted-key"
        assert api_key_path.exists(), "prompted key must be persisted to disk"
        assert api_key_path.read_text() == "prompted-key"
        assert result is mock_project

    def test_login_saas_invalid_cached_key_falls_back_to_prompt(self, mocker, tmp_path):
        # Arrange — cached key exists but the server rejects it; login must delete
        # the stale file and prompt for a fresh key.
        api_key_path = tmp_path / ".hw_api_key"
        api_key_path.write_text("expired-key")
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://eu-west.cloud.hopsworks.ai/p/1"
        mock_conn_instance = mocker.MagicMock()
        mock_conn_instance._get_project.return_value = mock_project
        mock_response = mocker.MagicMock()
        mock_response.json.return_value = {}
        mock_response.status_code = 401
        mock_response.reason = "Unauthorized"
        mock_response.content = b""
        mock_conn_factory = mocker.patch.object(
            hopsworks.Connection,
            "_connection",
            side_effect=[
                RestAPIError("https://eu-west.cloud.hopsworks.ai", mock_response),
                mock_conn_instance,
            ],
        )
        self._patch_side_effects(mocker, mock_project)
        mocker.patch(
            "hopsworks._get_cached_api_key_path", return_value=str(api_key_path)
        )
        mock_getpass = mocker.patch("getpass.getpass", return_value="new-key")

        # Act
        result = hopsworks.login()

        # Assert
        assert mock_conn_factory.call_count == 2
        mock_getpass.assert_called_once()
        # The stale file is deleted then re-created with the fresh key.
        assert api_key_path.exists()
        assert api_key_path.read_text() == "new-key"
        assert result is mock_project

    # ── Non-SaaS paths ────────────────────────────────────────────────────────

    def test_login_non_saas_with_api_key_value(self, mocker):
        # Arrange
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://my.hopsworks.server/p/1"
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mock_project)
        self._patch_side_effects(mocker, mock_project)

        # Act
        result = hopsworks.login(
            host="my.hopsworks.server", api_key_value="non-saas-key"
        )

        # Assert
        mock_conn_factory.assert_called_once()
        call_kwargs = mock_conn_factory.call_args.kwargs
        assert call_kwargs["host"] == "my.hopsworks.server"
        assert call_kwargs["api_key_value"] == "non-saas-key"
        assert result is mock_project

    def test_login_non_saas_uses_hopsworks_api_key_env_var(self, mocker, monkeypatch):
        # Arrange
        monkeypatch.setenv("HOPSWORKS_API_KEY", "env-key")
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://my.hopsworks.server/p/1"
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mock_project)
        self._patch_side_effects(mocker, mock_project)

        # Act
        result = hopsworks.login(host="my.hopsworks.server")

        # Assert
        mock_conn_factory.assert_called_once()
        call_kwargs = mock_conn_factory.call_args.kwargs
        assert call_kwargs["api_key_value"] == "env-key"
        assert result is mock_project

    def test_login_non_saas_with_api_key_file(self, mocker, tmp_path):
        # Arrange
        key_file = tmp_path / "my_key.txt"
        key_file.write_text("file-key")
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "https://my.hopsworks.server/p/1"
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mock_project)
        self._patch_side_effects(mocker, mock_project)

        # Act
        result = hopsworks.login(host="my.hopsworks.server", api_key_file=str(key_file))

        # Assert — the file content is read and passed as api_key_value.
        mock_conn_factory.assert_called_once()
        call_kwargs = mock_conn_factory.call_args.kwargs
        assert call_kwargs["api_key_value"] == "file-key"
        assert result is mock_project

    # ── Inside Hopsworks (REST_ENDPOINT) path ─────────────────────────────────

    def test_login_inside_hopsworks_uses_rest_endpoint(self, mocker, monkeypatch):
        # Arrange — REST_ENDPOINT env var signals an on-cluster client; the
        # connection factory is called without host/api-key and project is
        # retrieved directly from the connection, not via _prompt_project.
        monkeypatch.setenv("REST_ENDPOINT", "http://localhost:8181")
        mock_project = mocker.MagicMock()
        mock_project.get_url.return_value = "http://localhost:8181/p/1"
        mock_conn_instance = mocker.MagicMock()
        mock_conn_instance._get_project.return_value = mock_project
        mock_conn_factory = mocker.patch.object(
            hopsworks.Connection, "_connection", return_value=mock_conn_instance
        )
        mocker.patch("hopsworks.client._stop", create=True)
        mocker.patch("hopsworks._initialize_module_apis")
        mock_prompt_project = mocker.patch("hopsworks._prompt_project")

        # Act
        result = hopsworks.login()

        # Assert
        mock_conn_factory.assert_called_once()
        mock_conn_instance._get_project.assert_called_once()
        mock_prompt_project.assert_not_called()
        assert result is mock_project

    # ── Failures ──────────────────────────────────────────────────────────────

    def _rest_api_error(self, mocker, status_code):
        response = mocker.MagicMock()
        response.status_code = status_code
        response.json.return_value = {"errorCode": 320013, "usrMsg": "server reason"}
        return RestAPIError("https://my.hopsworks.server", response)

    def test_login_non_saas_without_api_key_names_the_ways_to_give_one(
        self, mocker, monkeypatch
    ):
        monkeypatch.delenv("HOPSWORKS_API_KEY", raising=False)
        mock_conn_factory, _ = self._mock_conn_factory(mocker, mocker.MagicMock())
        self._patch_side_effects(mocker, mocker.MagicMock())

        with pytest.raises(
            ValueError, match="No API key given for my.hopsworks.server"
        ):
            hopsworks.login(host="my.hopsworks.server")

        mock_conn_factory.assert_not_called()

    def test_login_saas_without_a_terminal_names_the_ways_to_give_a_key(
        self, mocker, tmp_path
    ):
        mocker.patch(
            "hopsworks._get_cached_api_key_path",
            return_value=str(tmp_path / ".hw_api_key"),
        )
        mocker.patch("getpass.getpass", side_effect=EOFError)

        with pytest.raises(EOFError, match="set the HOPSWORKS_API_KEY"):
            hopsworks.login()

    def test_login_saas_keeps_a_cached_key_the_server_accepted(self, mocker, tmp_path):
        api_key_path = tmp_path / ".hw_api_key"
        api_key_path.write_text("valid-key")
        self._mock_conn_factory(mocker, mocker.MagicMock())
        mocker.patch("hopsworks.client._stop", create=True)
        mocker.patch(
            "hopsworks._prompt_project",
            side_effect=self._rest_api_error(mocker, 403),
        )
        mocker.patch(
            "hopsworks._get_cached_api_key_path", return_value=str(api_key_path)
        )

        with pytest.raises(RestAPIError):
            hopsworks.login(project="not_a_member")

        assert api_key_path.read_text() == "valid-key"

    # ── _prompt_project ───────────────────────────────────────────────────────

    def test_prompt_project_keeps_a_refused_key_s_error(self, mocker):
        connection = mocker.MagicMock()
        refusal = self._rest_api_error(mocker, 401)
        connection._project_api._get_project.side_effect = refusal

        with pytest.raises(RestAPIError) as error:
            hopsworks._prompt_project(connection, "my_project", is_saas=False)

        assert error.value.__cause__ is refusal
        assert str(error.value) == str(refusal)

    def test_prompt_project_reports_a_missing_project(self, mocker):
        connection = mocker.MagicMock()
        connection._project_api._get_project.side_effect = self._rest_api_error(
            mocker, 404
        )

        with pytest.raises(
            exceptions.ProjectException, match="Could not find project typo"
        ):
            hopsworks._prompt_project(connection, "typo", is_saas=False)

    def test_prompt_project_without_a_terminal_lists_the_projects(self, mocker):
        connection = mocker.MagicMock()
        first, second = mocker.MagicMock(), mocker.MagicMock()
        first.name = "p_one"
        second.name = "p_two"
        connection._project_api._get_projects.return_value = [first, second]
        mocker.patch("builtins.input", side_effect=EOFError)

        with pytest.raises(
            exceptions.ProjectException,
            match=r"Several projects are available \(p_one, p_two\)",
        ) as error:
            hopsworks._prompt_project(connection, None, is_saas=False)

        assert isinstance(error.value, EOFError)


class TestLoginAgainstAServer:
    """Failed logins with a real connection and client; only the HTTP requests are answered here."""

    @pytest.fixture(autouse=True)
    def server(self, mocker, monkeypatch):
        for name in ("REST_ENDPOINT", "HOPSWORKS_PROJECT", "HOPSWORKS_ENGINE"):
            monkeypatch.delenv(name, raising=False)
        # Importing hopsworks.client.exceptions, as this file does, hides client._stop from hopsworks.logout().
        mocker.patch("hopsworks.client", hopsworks_common.client)
        self.projects = ["existing"]
        self.refusals = {}
        mocker.patch(
            "hopsworks_common.client.external.Client._send_request",
            side_effect=self._answer,
        )
        yield
        hopsworks.logout()

    def _answer(self, method, path_params, query_params=None, **kwargs):
        if path_params == ["variables", "versions"]:
            return [{"software": "hopsworks", "version": hopsworks.__version__}]
        if path_params == ["project"] and method == "POST":
            self.projects.append(query_params["projectName"])
            return None
        if path_params == ["project"]:
            return [
                {"project": {"name": name}, "user": {"username": "meb10000"}}
                for name in self.projects
            ]
        name = path_params[-1]
        if name in self.refusals:
            raise self.refusals[name]
        if name not in self.projects:
            raise self._error(404)
        return {"projectId": 119, "projectName": name}

    def _error(self, status_code, error_code=150068):
        response = requests.Response()
        response.status_code = status_code
        response._content = json.dumps(
            {"errorCode": error_code, "usrMsg": "server reason"}
        ).encode()
        return RestAPIError("https://my.hopsworks.server", response)

    def _login(self, project, engine="training"):
        return hopsworks.login(
            host="my.hopsworks.server",
            api_key_value="key",
            project=project,
            engine=engine,
        )

    def test_a_missing_project_can_be_created_after_the_failed_login(self):
        with pytest.raises(
            exceptions.ProjectException, match="Could not find project new"
        ):
            self._login("new")

        assert hopsworks.create_project("new").name == "new"
        assert hopsworks.get_current_project().name == "new"

    def test_a_failed_login_does_not_keep_the_previous_project(self):
        self._login("existing")

        with pytest.raises(exceptions.ProjectException, match="Could not find"):
            self._login("typo")

        with pytest.raises(exceptions.ProjectException, match="No project is set"):
            hopsworks.get_current_project()

    @pytest.mark.parametrize("status_code", [401, 403, 500, 503])
    @pytest.mark.parametrize("handled", [exceptions.ProjectException, RestAPIError])
    def test_a_refused_project_keeps_the_server_reason_and_the_connection(
        self, status_code, handled
    ):
        self.refusals["refused"] = self._error(status_code)

        with pytest.raises(handled, match="server reason") as error:
            self._login("refused")

        assert error.value.response.status_code == status_code
        assert error.value.error_code == 150068
        assert [p.name for p in hopsworks._hw_connection._get_projects()] == [
            "existing"
        ]

    @pytest.mark.parametrize("project", ["typo", "refused", "unavailable"])
    def test_a_cached_key_the_server_accepted_keeps_the_connection(
        self, mocker, tmp_path, project
    ):
        self.refusals["refused"] = self._error(403)
        self.refusals["unavailable"] = self._error(503)
        api_key_path = tmp_path / ".hw_api_key"
        api_key_path.write_text("valid-key")
        mocker.patch(
            "hopsworks._get_cached_api_key_path", return_value=str(api_key_path)
        )

        with pytest.raises(exceptions.ProjectException):
            hopsworks.login(host=HOSTS.SAAS_HOST, project=project, engine="training")

        assert api_key_path.read_text() == "valid-key"
        assert hopsworks.create_project("new").name == "new"

    @pytest.mark.parametrize(
        ("status_code", "error_code"), [(401, 320012), (403, 320004)]
    )
    def test_a_cached_key_the_server_refused_is_asked_for_again(
        self, mocker, tmp_path, capsys, status_code, error_code
    ):
        self.refusals["existing"] = self._error(status_code, error_code)
        api_key_path = tmp_path / ".hw_api_key"
        api_key_path.write_text("refused-key")
        mocker.patch(
            "hopsworks._get_cached_api_key_path", return_value=str(api_key_path)
        )

        def enter_a_new_key(prompt):
            self.refusals.clear()
            return "new-key"

        mocker.patch("getpass.getpass", side_effect=enter_a_new_key)

        project = hopsworks.login(
            host=HOSTS.SAAS_HOST, project="existing", engine="training"
        )

        assert project.name == "existing"
        assert api_key_path.read_text() == "new-key"
        assert 'invalid or lacks the "PROJECT" scope' in capsys.readouterr().out

    def test_a_refused_project_list_logs_out(self, mocker):
        mocker.patch(
            "hopsworks_common.core.project_api.ProjectApi._get_projects",
            side_effect=self._error(403),
        )

        with pytest.raises(RestAPIError):
            self._login(project=None)

        assert not hopsworks._is_connection_active()

    @pytest.fixture
    def no_pyspark(self, mocker, monkeypatch):
        mocker.patch("importlib.util.find_spec", return_value=None)
        monkeypatch.delattr(
            "hopsworks_common.client.external.SparkSession", raising=False
        )

    @pytest.mark.usefixtures("no_pyspark")
    @pytest.mark.parametrize("engine", ["spark", "spark-no-metastore", "spark-delta"])
    def test_a_spark_engine_without_pyspark_says_to_install_it(self, engine):
        with pytest.raises(
            exceptions.FeatureStoreException, match=f"'{engine}' engine needs PySpark"
        ):
            self._login("existing", engine=engine)

    @pytest.mark.usefixtures("no_pyspark")
    def test_a_spark_connection_without_a_project_does_not_need_pyspark(self):
        connection = hopsworks.connection(
            host="my.hopsworks.server", api_key_value="key", engine="spark"
        )

        assert [p.name for p in connection._get_projects()] == ["existing"]
