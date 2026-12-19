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

import pytest
from hopsworks_common.app import App
from hopsworks_common.core.app_api import AppApi
from hsfs.client import exceptions


class TestApp:
    def test_from_response_json(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        json_data = {
            "jobId": 42,
            "name": "my_app",
            "state": "RUNNING",
            "finalStatus": "UNDEFINED",
            "serving": True,
            "appUrl": "pythonapp/proj/my_app/",
            "appPath": "hdfs:///Projects/proj/Resources/app.py",
            "executionId": 10,
            "executionStart": 1000000,
            "creator": "user@test.com",
            "creatorFirstname": "Test",
            "creatorLastname": "User",
            "environmentName": "python-feature-pipeline",
            "cpuRequested": "1.0",
            "memoryRequested": "2048Mi",
        }

        app = App.from_response_json(json_data)

        assert app.name == "my_app"
        assert app.state == "RUNNING"
        assert app.serving is True
        assert app.execution_id == 10
        assert app.environment_name == "python-feature-pipeline"
        assert app.cpu_requested == "1.0"
        assert app.memory_requested == "2048Mi"
        assert app.app_path == "hdfs:///Projects/proj/Resources/app.py"

    def test_from_response_json_preserves_app_metadata(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        json_data = {
            "jobId": 42,
            "name": "my_app",
            "state": "RUNNING",
            "serving": True,
            "appPath": "hdfs:///Projects/proj/Resources/app.py",
            "appKind": "CUSTOM",
            "appPort": 8080,
            "entrypointCommand": 'python -m uvicorn my_app:app --host 0.0.0.0 --port "$APP_PORT"',
            "description": "Custom FastAPI app",
            "gitUrl": "https://github.com/org/repo.git",
            "gitProvider": "GitHub",
            "gitBranch": "main",
            "latestCommit": "0123456789abcdef0123456789abcdef01234567",
            "entrypointScript": "streamlitapp.py",
        }

        app = App.from_response_json(json_data)

        assert app.app_path == "hdfs:///Projects/proj/Resources/app.py"
        assert app.app_kind == "CUSTOM"
        assert app.app_port == 8080
        assert app.entrypoint_command == (
            'python -m uvicorn my_app:app --host 0.0.0.0 --port "$APP_PORT"'
        )
        assert app.description == "Custom FastAPI app"
        assert app.git_url == "https://github.com/org/repo.git"
        assert app.git_provider == "GitHub"
        assert app.git_branch == "main"
        assert app.latest_commit == "0123456789abcdef0123456789abcdef01234567"
        assert app.entrypoint_script == "streamlitapp.py"

    def test_from_response_json_list(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        json_list = [
            {"jobId": 1, "name": "app1", "state": "RUNNING", "serving": True},
            {"jobId": 2, "name": "app2", "state": "KILLED", "serving": False},
        ]

        apps = App.from_response_json_list(json_list)

        assert len(apps) == 2
        assert apps[0].name == "app1"
        assert apps[1].name == "app2"

    def test_from_response_json_list_with_collection_wrapper(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        json_data = {
            "count": 2,
            "items": [
                {"jobId": 1, "name": "app1", "state": "RUNNING", "serving": True},
                {"jobId": 2, "name": "app2", "state": "KILLED", "serving": False},
            ],
        }

        apps = App.from_response_json_list(json_data)

        assert len(apps) == 2
        assert apps[0].name == "app1"
        assert apps[1].name == "app2"

    def test_app_url_when_serving(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._replace_public_host.side_effect = lambda url: url
        mock_client.return_value._base_url = "https://myhost:443"

        app = App(
            name="my_app",
            state="RUNNING",
            serving=True,
            app_url="pythonapp/proj/my_app/",
        )

        assert app.app_url == "https://myhost:443/hopsworks-api/pythonapp/proj/my_app/"

    def test_app_url_when_serving_with_prefixed_path(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._replace_public_host.side_effect = lambda url: url
        mock_client.return_value._base_url = "https://myhost:443"

        app = App(
            name="my_app",
            state="RUNNING",
            serving=True,
            app_url="/hopsworks-api/pythonapp/proj/my_app/",
        )

        assert app.app_url == "https://myhost:443/hopsworks-api/pythonapp/proj/my_app/"

    def test_app_url_when_not_serving(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")

        app = App(
            name="my_app",
            state="RUNNING",
            serving=False,
            app_url="pythonapp/proj/my_app/",
        )

        assert app.app_url is None

    def test_app_url_when_no_url(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")

        app = App(name="my_app", state="KILLED", serving=False)

        assert app.app_url is None

    def test_run_waits_for_serving(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._base_url = "https://myhost:443"
        mock_client.return_value._replace_public_host.side_effect = lambda url: url
        mocker.patch("hopsworks_common.app.time.sleep")
        mock_api = mocker.patch(
            "hopsworks_common.core.app_api.AppApi",
        )

        # First poll: not serving, second poll: serving
        not_serving = App(name="my_app", state="RUNNING", serving=False)
        serving = App(
            name="my_app",
            state="RUNNING",
            serving=True,
            app_url="pythonapp/proj/my_app/",
        )
        mock_api.return_value.get_app.side_effect = [not_serving, serving]

        app = App(name="my_app", state="STOPPED")
        app._app_api = mock_api.return_value

        result = app.run(await_serving=True)

        assert mock_api.return_value._start.call_count == 1
        assert result._serving is True

    def test_run_raises_on_failure(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch(
            "hopsworks_common.core.app_api.AppApi",
        )

        failed = App(name="my_app", state="FAILED", serving=False)
        mock_api.return_value.get_app.return_value = failed

        app = App(name="my_app", state="STOPPED")
        app._app_api = mock_api.return_value

        with pytest.raises(exceptions.JobExecutionException) as e_info:
            app.run(await_serving=True)

        assert "App failed to start" in str(e_info.value)

    def test_redeploy_waits_for_serving(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._base_url = "https://myhost:443"
        mock_client.return_value._replace_public_host.side_effect = lambda url: url
        mocker.patch("hopsworks_common.app.time.sleep")
        mock_api = mocker.patch(
            "hopsworks_common.core.app_api.AppApi",
        )

        not_serving = App(name="my_app", state="RUNNING", serving=False)
        serving = App(
            name="my_app",
            state="RUNNING",
            serving=True,
            app_url="pythonapp/proj/my_app/",
        )
        mock_api.return_value.get_app.side_effect = [not_serving, serving]

        app = App(name="my_app", state="STOPPED")
        app._app_api = mock_api.return_value

        result = app.redeploy(await_serving=True)

        mock_api.return_value._redeploy.assert_called_once_with("my_app")
        assert result._serving is True

    def test_stop(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch(
            "hopsworks_common.core.app_api.AppApi",
        )

        stopped = App(name="my_app", state="KILLED", serving=False)
        mock_api.return_value.get_app.return_value = stopped

        app = App(name="my_app", state="RUNNING", execution_id=10)
        app._app_api = mock_api.return_value

        result = app.stop()

        mock_api.return_value._stop.assert_called_once_with("my_app", 10)
        assert result._state == "KILLED"

    def test_delete(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch(
            "hopsworks_common.core.app_api.AppApi",
        )

        app = App(job_id=17, name="my_app", state="STOPPED")
        app._app_api = mock_api.return_value

        app.delete()

        mock_api.return_value._delete.assert_called_once_with("my_app", 17)

    def test_get_logs(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")
        mock_api.return_value._get_log.side_effect = [
            {"type": "out", "log": "stdout content"},
            {"type": "err", "log": "stderr content"},
        ]

        app = App(name="my_app", state="KILLED", execution_id=10)
        app._app_api = mock_api.return_value
        mock_api.return_value.get_app.return_value = App(
            name="my_app", state="KILLED", execution_id=10
        )

        logs = app.get_logs()

        assert logs == {"stdout": "stdout content", "stderr": "stderr content"}
        mock_api.return_value._get_log.assert_has_calls(
            [
                mocker.call("my_app", 10, "out"),
                mocker.call("my_app", 10, "err"),
            ]
        )

    def test_get_logs_normalizes_missing_logs(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")
        mock_api.return_value._get_log.side_effect = [
            {"type": "out"},
            {"type": "err", "log": None},
        ]

        app = App(name="my_app", state="KILLED", execution_id=10)
        app._app_api = mock_api.return_value
        mock_api.return_value.get_app.return_value = App(
            name="my_app", state="KILLED", execution_id=10
        )

        assert app.get_logs() == {"stdout": "", "stderr": ""}

    def test_get_logs_normalizes_empty_log_responses(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")
        mock_api.return_value._get_log.side_effect = [{}, {}]

        app = App(name="my_app", state="KILLED", execution_id=10)
        app._app_api = mock_api.return_value
        mock_api.return_value.get_app.return_value = App(
            name="my_app", state="KILLED", execution_id=10
        )

        assert app.get_logs() == {"stdout": "", "stderr": ""}

    def test_get_logs_normalizes_none_log_responses(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")
        mock_api.return_value._get_log.side_effect = [None, None]

        app = App(name="my_app", state="KILLED", execution_id=10)
        app._app_api = mock_api.return_value
        mock_api.return_value.get_app.return_value = App(
            name="my_app", state="KILLED", execution_id=10
        )

        assert app.get_logs() == {"stdout": "", "stderr": ""}

    def test_get_log_normalizes_empty_backend_response(self, mocker):
        mock_client = mocker.Mock()
        mock_client._project_id = 99
        mock_client._send_request.return_value = None
        mocker.patch("hopsworks_common.client._get_instance", return_value=mock_client)

        logs = AppApi()._get_log("my_app", 10, "out")

        assert logs == {}
        mock_client._send_request.assert_called_once_with(
            "GET",
            ["project", 99, "jobs", "my_app", "executions", 10, "log", "out"],
            headers={"content-type": "application/json"},
        )

    def test_get_logs_requires_execution(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")

        app = App(name="my_app", state="STOPPED", execution_id=None)
        app._app_api = mocker.Mock()
        app._app_api.get_app.return_value = App(name="my_app", state="STOPPED")

        with pytest.raises(exceptions.JobExecutionException) as e_info:
            app.get_logs()

        assert "no execution is available" in str(e_info.value)

    def test_run_without_await_serving(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        refreshed = App(name="my_app", state="RUNNING", serving=False)
        mock_api.return_value.get_app.return_value = refreshed

        app = App(name="my_app", state="STOPPED")
        app._app_api = mock_api.return_value

        result = app.run(await_serving=False)

        mock_api.return_value._start.assert_called_once_with("my_app")
        assert result._state == "RUNNING"

    def test_run_passes_env_vars(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        refreshed = App(name="my_app", state="RUNNING", serving=False)
        mock_api.return_value.get_app.return_value = refreshed

        app = App(name="my_app", state="STOPPED")
        app._app_api = mock_api.return_value
        app._env_vars = {"FOO": "bar"}

        app.run(await_serving=False)

        mock_api.return_value._start.assert_called_once_with(
            "my_app", env_vars={"FOO": "bar"}
        )

    def test_stop_when_not_running(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        app = App(name="my_app", state="STOPPED", execution_id=None)
        app._app_api = mock_api.return_value

        result = app.stop()

        mock_api.return_value._stop.assert_not_called()
        assert result is app

    def test_wait_for_serving_timeout(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.app.time.sleep")
        mocker.patch("hopsworks_common.app.SERVING_TIMEOUT", 6.0)
        mocker.patch("hopsworks_common.app.SERVING_POLL_INTERVAL", 3.0)
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        not_serving = App(name="my_app", state="RUNNING", serving=False)
        mock_api.return_value.get_app.return_value = not_serving

        app = App(name="my_app", state="RUNNING")
        app._app_api = mock_api.return_value

        with pytest.raises(exceptions.JobExecutionException) as e_info:
            app._wait_for_serving()

        assert "Timed out" in str(e_info.value)

    @pytest.mark.parametrize(
        "failed_state",
        [
            "FAILED",
            "KILLED",
            "FRAMEWORK_FAILURE",
            "APP_MASTER_START_FAILED",
            "INITIALIZATION_FAILED",
            "SUBMISSION_FAILED",
        ],
    )
    def test_wait_for_serving_failed_state(self, mocker, failed_state):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.app.time.sleep")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        failed = App(name="my_app", state=failed_state, serving=False)
        mock_api.return_value.get_app.return_value = failed

        app = App(name="my_app", state="RUNNING")
        app._app_api = mock_api.return_value

        with pytest.raises(exceptions.JobExecutionException) as e_info:
            app._wait_for_serving()

        assert "App failed to start" in str(e_info.value)
        assert failed_state in str(e_info.value)

    def test_wait_for_serving_follows_a_replacing_redeploy(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.app.time.sleep")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        # Another call's redeploy kills this execution, then starts its own, which serves.
        killed = App(name="my_app", state="KILLED", serving=False)
        replacing = App(name="my_app", state="INITIALIZING", serving=False)
        serving = App(
            name="my_app",
            state="RUNNING",
            serving=True,
            app_url="pythonapp/proj/my_app/",
        )
        mock_api.return_value.get_app.side_effect = [killed, replacing, serving]

        app = App(name="my_app", state="RUNNING")
        app._app_api = mock_api.return_value

        assert app._wait_for_serving()._serving is True

    def test_wait_for_serving_raises_once_a_killed_app_is_not_replaced(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        sleep = mocker.patch("hopsworks_common.app.time.sleep")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        killed = App(name="my_app", state="KILLED", serving=False)
        mock_api.return_value.get_app.return_value = killed

        app = App(name="my_app", state="RUNNING")
        app._app_api = mock_api.return_value

        with pytest.raises(exceptions.JobExecutionException) as e_info:
            app._wait_for_serving()

        assert "App failed to start. State: KILLED" in str(e_info.value)
        assert sleep.call_count == 5

    def test_wait_for_serving_waits_while_a_redeploy_holds_the_app(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.app.time.sleep")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        # Another call's redeploy ended this execution and creates its own 18 s later, holding the app throughout.
        replacing = App(
            name="my_app", state="KILLED", serving=False, lifecycle_busy=True
        )
        initializing = App(name="my_app", state="INITIALIZING", serving=False)
        serving = App(
            name="my_app",
            state="RUNNING",
            serving=True,
            app_url="pythonapp/proj/my_app/",
        )
        mock_api.return_value.get_app.side_effect = [replacing] * 7 + [
            initializing,
            serving,
        ]

        app = App(name="my_app", state="RUNNING")
        app._app_api = mock_api.return_value

        assert app._wait_for_serving()._serving is True

    def test_wait_for_serving_raises_once_nothing_holds_a_killed_app(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        sleep = mocker.patch("hopsworks_common.app.time.sleep")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        stopping = App(
            name="my_app", state="KILLED", serving=False, lifecycle_busy=True
        )
        stopped = App(name="my_app", state="KILLED", serving=False)
        mock_api.return_value.get_app.side_effect = [stopping] * 2 + [stopped] * 10

        app = App(name="my_app", state="RUNNING")
        app._app_api = mock_api.return_value

        with pytest.raises(exceptions.JobExecutionException) as e_info:
            app._wait_for_serving()

        assert "App failed to start. State: KILLED" in str(e_info.value)
        # The grace starts at the last poll that found the app held, 3 s in.
        assert sleep.call_count == 6

    def test_str_repr(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")

        app = App(name="my_app", state="RUNNING", serving=True)

        assert "my_app" in str(app)
        assert "RUNNING" in str(app)
        assert "True" in str(app)

    def test_public_url_none_without_token(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")

        app = App(name="my_app", public_access=True, public_token=None)

        # No token (e.g. not a data owner) -> no URL even when public.
        assert app.public_url is None

    def test_public_url_built_from_client_and_token(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._replace_public_host.side_effect = lambda url: url
        mock_client.return_value._base_url = "https://myhost:443"
        mock_client.return_value._project_name = "proj"

        app = App(name="my app", public_access=True, public_token="tok en/+")

        # base_url + project + app + token, with project/app/token URL-encoded.
        assert app.public_url == (
            "https://myhost:443/hopsworks-api/pythonapp/proj/my%20app"
            "/__public?t=tok%20en%2F%2B"
        )

    def test_make_public_sets_state_and_returns_url(self, mocker):
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._replace_public_host.side_effect = lambda url: url
        mock_client.return_value._base_url = "https://myhost:443"
        mock_client.return_value._project_name = "proj"
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")
        mock_api.return_value._set_public.return_value = {"publicToken": "tok"}

        app = App(name="my_app")
        app._app_api = mock_api.return_value

        url = app.make_public()

        mock_api.return_value._set_public.assert_called_once_with("my_app", True)
        assert app.public_access is True
        assert (
            url
            == "https://myhost:443/hopsworks-api/pythonapp/proj/my_app/__public?t=tok"
        )

    def test_make_private_clears_state(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mock_api = mocker.patch("hopsworks_common.core.app_api.AppApi")

        app = App(name="my_app", public_access=True, public_token="tok")
        app._app_api = mock_api.return_value

        app.make_private()

        mock_api.return_value._set_public.assert_called_once_with("my_app", False)
        assert app.public_access is False
        assert app.public_url is None


class TestAppTables:
    def _app(self, mocker, **extra):
        mocker.patch("hopsworks_common.client._get_instance")
        return App.from_response_json(
            {"jobId": 7, "name": "reviews", "state": "RUNNING", **extra}
        )

    def test_managed_fields_from_response(self, mocker):
        app = self._app(
            mocker, managedDb=True, tablePrefix="app_reviews__", tableCount=2
        )
        assert app.managed_db is True
        assert app.table_prefix == "app_reviews__"
        assert app.table_count == 2

    def test_identity_signing_from_response(self, mocker):
        assert self._app(mocker, signIdentity=True).sign_identity is True
        assert self._app(mocker).sign_identity is False

    def test_older_app_is_not_managed(self, mocker):
        app = self._app(mocker)
        assert app.managed_db is False
        assert app.table_prefix is None
        assert app.table_count == 0

    def test_register_table_adds_missing_prefix(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        register = mocker.patch.object(
            AppApi, "_register_table", return_value={"name": "app_reviews__notes"}
        )
        assert app.register_table("notes") == "app_reviews__notes"
        register.assert_called_once_with("reviews", "app_reviews__notes")

    def test_register_table_keeps_a_prefixed_name(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        register = mocker.patch.object(
            AppApi, "_register_table", return_value={"name": "app_reviews__notes"}
        )
        app.register_table("app_reviews__notes")
        register.assert_called_once_with("reviews", "app_reviews__notes")

    def test_get_table_decamelizes_columns(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        mocker.patch.object(
            AppApi,
            "_get_table",
            return_value={
                "name": "app_reviews__notes",
                "columns": [{"name": "id", "defaultValue": None, "primary": True}],
            },
        )
        table = app.get_table("app_reviews__notes")
        assert table["columns"][0]["default_value"] is None
        assert table["columns"][0]["primary"] is True

    def test_get_table_and_preview_table_add_a_missing_prefix(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        get_table = mocker.patch.object(
            AppApi, "_get_table", return_value={"name": "app_reviews__notes"}
        )
        preview = mocker.patch.object(
            AppApi, "_preview_table", return_value={"columns": [], "rows": []}
        )
        app.get_table("notes")
        app.preview_table("notes", limit=5)
        get_table.assert_called_once_with("reviews", "app_reviews__notes")
        preview.assert_called_once_with("reviews", "app_reviews__notes", 5)

    def test_get_tables_delegates(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        get_tables = mocker.patch.object(
            AppApi, "_get_tables", return_value=[{"name": "app_reviews__notes"}]
        )
        assert app.get_tables() == [{"name": "app_reviews__notes"}]
        get_tables.assert_called_once_with("reviews")

    def test_get_tables_says_where_each_table_is_stored(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        mocker.patch.object(
            AppApi,
            "_get_tables",
            return_value=[
                {"name": "app_reviews__notes", "onDisk": True, "inMemory": False},
                {"name": "app_reviews__settings", "onDisk": False, "inMemory": True},
                {"name": "app_reviews__later", "created": False},
            ],
        )
        notes, settings, later = app.get_tables()
        assert (notes["on_disk"], notes["in_memory"]) == (True, False)
        assert (settings["on_disk"], settings["in_memory"]) == (False, True)
        assert "in_memory" not in later
        assert (notes["onDisk"], settings["onDisk"]) == (True, False)
        assert "onDisk" not in later

    def test_get_tables_keeps_on_disk_under_its_earlier_key(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        # A backend from before in-memory app tables sends onDisk only.
        mocker.patch.object(
            AppApi,
            "_get_tables",
            return_value=[
                {
                    "name": "app_reviews__notes",
                    "registered": "2026-11-01T10:00:00Z",
                    "created": True,
                    "rows": 3,
                    "onDisk": True,
                }
            ],
        )
        (notes,) = app.get_tables()
        assert notes["onDisk"] is True
        assert notes["on_disk"] is True
        assert "in_memory" not in notes

    def test_get_table_says_where_the_table_is_stored(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        mocker.patch.object(
            AppApi,
            "_get_table",
            return_value={
                "name": "app_reviews__settings",
                "onDisk": False,
                "inMemory": True,
                "columns": [{"name": "name", "primary": True, "onDisk": False}],
            },
        )
        table = app.get_table("app_reviews__settings")
        assert table["in_memory"] is True
        assert table["on_disk"] is False
        assert table["columns"][0]["on_disk"] is False

    def test_preview_table_delegates_with_limit(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        preview = mocker.patch.object(
            AppApi, "_preview_table", return_value={"columns": ["id"], "rows": [["1"]]}
        )
        assert app.preview_table("app_reviews__notes", limit=5)["rows"] == [["1"]]
        preview.assert_called_once_with("reviews", "app_reviews__notes", 5)

    def test_refresh_copies_table_metadata(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        assert app.table_count == 0
        mocker.patch.object(
            AppApi,
            "get_app",
            return_value=App.from_response_json(
                {
                    "jobId": 7,
                    "name": "reviews",
                    "state": "RUNNING",
                    "managedDb": True,
                    "tablePrefix": "app_reviews__",
                    "tableCount": 1,
                }
            ),
        )
        app._refresh()
        assert app.table_count == 1
        assert app.managed_db is True
        assert app.table_prefix == "app_reviews__"

    def test_create_table_sends_the_definition_with_the_prefixed_name(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        register = mocker.patch.object(
            AppApi, "_register_table", return_value={"name": "app_reviews__notes"}
        )
        name = app.create_table("notes", "id BIGINT PRIMARY KEY, note TEXT")
        assert name == "app_reviews__notes"
        register.assert_called_once_with(
            app.name,
            "app_reviews__notes",
            "id BIGINT PRIMARY KEY, note TEXT",
            in_memory=False,
        )

    def test_create_table_in_memory_passes_the_flag_not_sql(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        register = mocker.patch.object(
            AppApi, "_register_table", return_value={"name": "app_reviews__settings"}
        )
        definition = "name VARCHAR(100) PRIMARY KEY, value TEXT"
        name = app.create_table("settings", definition, in_memory=True)
        assert name == "app_reviews__settings"
        register.assert_called_once_with(
            app.name, "app_reviews__settings", definition, in_memory=True
        )

    def test_alter_table_sends_the_alteration(self, mocker):
        app = self._app(mocker, managedDb=True, tablePrefix="app_reviews__")
        alter = mocker.patch.object(AppApi, "_alter_table", return_value={})
        app.alter_table("notes", "ADD COLUMN score DOUBLE")
        alter.assert_called_once_with(
            app.name, "app_reviews__notes", "ADD COLUMN score DOUBLE"
        )
