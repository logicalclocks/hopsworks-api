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

import inspect
import json
from unittest.mock import Mock

import pytest
from hopsworks_common.app import App
from hopsworks_common.client.exceptions import JobExecutionException, RestAPIError
from hopsworks_common.core.app_api import AppApi
from hopsworks_common.core.execution_pod_log import ExecutionPodLog


class TestAppApiCreate:
    class _ProviderLike:
        def __init__(self, git_provider: str):
            self.git_provider = git_provider

    @pytest.fixture
    def mock_client(self, mocker):
        client_mock = Mock()
        client_mock._project_id = 119
        client_mock._project_name = "demo"
        client_mock._send_request.return_value = {}
        client_mock._replace_public_host.side_effect = lambda url: url
        mocker.patch(
            "hopsworks_common.core.app_api.client._get_instance",
            return_value=client_mock,
        )
        return client_mock

    @pytest.fixture
    def api(self, mocker):
        api = AppApi()
        mocker.patch.object(api, "get_app", return_value=App(name="created"))
        return api

    def test_an_app_file_on_the_local_disk_is_refused_with_the_command_that_uploads_it(
        self, mock_client, api, mocker
    ):
        mocker.patch("os.path.exists", return_value=True)
        mocker.patch("hopsworks_common.util._hopsfs_path", return_value=None)

        with pytest.raises(ValueError, match="hops files upload <file> Resources"):
            api.create_app(
                "my_app",
                app_path="/Projects/demo/Users/ann/churn/app.py",
                app_kind="STREAMLIT",
            )

        mock_client._send_request.assert_not_called()

    def test_create_streamlit_app_defaults(self, mock_client, api, mocker):
        mocker.patch(
            "hopsworks_common.core.app_api.util._convert_to_abs",
            return_value="/Projects/demo/Resources/app.py",
        )

        created = api.create_app("my_app", app_path="Resources/app.py")

        assert created.name == "created"
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["type"] == "pythonAppJobConfiguration"
        assert body["appName"] == "my_app"
        assert body["appKind"] == "STREAMLIT"
        assert body["appPath"] == "hdfs:///Projects/demo/Resources/app.py"
        assert body["environmentName"] == "python-app-pipeline"
        assert body["resourceConfig"] == {
            "memory": 2048,
            "cores": 1.0,
            "gpus": 0,
            "shmSize": 128,
        }
        assert "entrypointCommand" not in body
        assert "appPort" not in body
        assert "description" not in body

    def test_create_app_sends_if_none_match(self, mock_client, api, mocker):
        mocker.patch(
            "hopsworks_common.core.app_api.util._convert_to_abs",
            return_value="/Projects/demo/Resources/app.py",
        )

        api.create_app("my_app", app_path="Resources/app.py")

        headers = mock_client._send_request.call_args.kwargs["headers"]
        assert headers["If-None-Match"] == "*"

    def test_create_app_with_overwrite_sends_no_if_none_match(
        self, mock_client, api, mocker
    ):
        mocker.patch(
            "hopsworks_common.core.app_api.util._convert_to_abs",
            return_value="/Projects/demo/Resources/app.py",
        )

        api.create_app("my_app", app_path="Resources/app.py", overwrite=True)

        headers = mock_client._send_request.call_args.kwargs["headers"]
        assert "If-None-Match" not in headers

    def test_create_streamlit_app_requires_path(self, mock_client, api):
        with pytest.raises(ValueError, match="app_path is required"):
            api.create_app("my_app")

    def test_create_streamlit_git_app_payload(self, mock_client, api):
        api.create_app(
            "streamlit_git_app",
            app_kind="STREAMLIT",
            git_url="https://github.com/gibchikafa/appshopsworkstests.git",
            git_provider="github",
            git_branch="main",
            entrypoint_script="streamlitapp.py",
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["appKind"] == "STREAMLIT"
        assert body["gitUrl"] == "https://github.com/gibchikafa/appshopsworkstests.git"
        assert body["gitProvider"] == "GitHub"
        assert body["gitBranch"] == "main"
        assert body["entrypointScript"] == "streamlitapp.py"
        assert body["gitAutoRedeploy"] is False
        assert "appPath" not in body
        assert "entrypointCommand" not in body
        assert "appPort" not in body

    def test_create_git_app_with_auto_redeploy(self, mock_client, api):
        api.create_app(
            "streamlit_git_app",
            app_kind="STREAMLIT",
            git_url="https://github.com/gibchikafa/appshopsworkstests.git",
            git_provider="github",
            git_branch="main",
            git_auto_redeploy=True,
            entrypoint_script="streamlitapp.py",
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["gitAutoRedeploy"] is True

    def test_create_app_rejects_auto_redeploy_without_git_source(
        self, mock_client, api
    ):
        # Mirrors PythonAppJobValidator, so the caller gets the reason locally
        # rather than a REST error.
        with pytest.raises(ValueError, match="git_auto_redeploy is only supported"):
            api.create_app(
                "file_app",
                app_kind="STREAMLIT",
                app_path="Resources/app.py",
                git_auto_redeploy=True,
            )

    def test_create_streamlit_git_app_accepts_provider_like_object(
        self, mock_client, api
    ):
        api.create_app(
            "streamlit_git_app",
            app_kind="STREAMLIT",
            git_url="https://github.com/gibchikafa/appshopsworkstests.git",
            git_provider=self._ProviderLike("github"),
            entrypoint_script="streamlitapp.py",
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["gitProvider"] == "GitHub"

    def test_create_streamlit_git_app_requires_entrypoint_script(
        self, mock_client, api
    ):
        with pytest.raises(ValueError, match="entrypoint_script is required"):
            api.create_app(
                "streamlit_git_app",
                app_kind="STREAMLIT",
                git_url="https://github.com/gibchikafa/appshopsworkstests.git",
                git_provider="GitHub",
            )

    def test_create_custom_app_payload(self, mock_client, api, mocker):
        mocker.patch(
            "hopsworks_common.core.app_api.util._convert_to_abs",
            return_value="/Projects/demo/Resources/fastapi_custom_app.py",
        )

        api.create_app(
            "fastapi_app",
            app_path="Resources/fastapi_custom_app.py",
            app_kind="custom",
            entrypoint_command=(
                "python -m uvicorn fastapi_custom_app:app --host 0.0.0.0 "
                '--port "$APP_PORT"'
            ),
            app_port=8080,
            description="FastAPI demo",
            app_base_path="/myapp",
            readiness_probe_path="/health",
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["appKind"] == "CUSTOM"
        assert (
            body["appPath"] == "hdfs:///Projects/demo/Resources/fastapi_custom_app.py"
        )
        assert body["entrypointCommand"] == (
            'python -m uvicorn fastapi_custom_app:app --host 0.0.0.0 --port "$APP_PORT"'
        )
        assert body["appPort"] == 8080
        assert body["description"] == "FastAPI demo"
        assert body["appBasePath"] == "/myapp"
        assert body["readinessProbePath"] == "/health"
        assert body["proxyPathMode"] == "ROOT"
        assert body["dbAccess"] is True

    def test_create_app_without_db_access(self, mock_client, api):
        api.create_app("dash", app_path="Resources/dash.py", db_access=False)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["dbAccess"] is False

    def test_create_app_without_an_agent_names_none(self, mock_client, api):
        api.create_app("dash", app_path="Resources/dash.py")

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert "agentDeploymentId" not in body

    def test_create_app_with_an_agent_names_its_deployment(self, mock_client, api):
        class Agent:
            id = 7

        api.create_app("ui", app_path="Resources/ui.py", agent=Agent())
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["agentDeploymentId"] == 7

        api.create_app("ui", app_path="Resources/ui.py", agent=8)
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["agentDeploymentId"] == 8

    def test_create_app_leaves_identity_signing_out_unless_asked(
        self, mock_client, api
    ):
        api.create_app("dash", app_path="Resources/dash.py")

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert "signIdentity" not in body

    def test_create_custom_app_with_identity_signing(self, mock_client, api):
        api.create_app(
            "sales-ontology",
            app_path="Resources/sales-ontology/app.py",
            app_kind="CUSTOM",
            entrypoint_command="python app.py",
            sign_identity=True,
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["signIdentity"] is True
        assert "agentDeploymentId" not in body

    def test_semantic_access_is_off_unless_asked_also_for_a_replaced_app(
        self, mock_client, api
    ):
        api.create_app("dash", app_path="Resources/dash.py", overwrite=True)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["semanticAccess"] is False

    def test_create_app_with_semantic_access(self, mock_client, api):
        api.create_app(
            "sales-ontology",
            app_path="Resources/sales-ontology/app.py",
            app_kind="CUSTOM",
            entrypoint_command="python app.py",
            sign_identity=True,
            semantic_access=True,
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["semanticAccess"] is True
        assert body["signIdentity"] is True

    def test_create_app_leaves_agent_tracing_to_the_environment_unless_asked(
        self, mock_client, api
    ):
        api.create_app("dash", app_path="Resources/dash.py")
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert "agentTracing" not in body

        api.create_app("dash", app_path="Resources/dash.py", agent_tracing=False)
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["agentTracing"] is False

        api.create_app("dash", app_path="Resources/dash.py", agent_tracing=True)
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["agentTracing"] is True

    def test_agent_tracing_comes_after_the_parameters_callers_already_pass(self, api):
        names = list(inspect.signature(api.create_app).parameters)
        assert names[-2:] == ["overwrite", "agent_tracing"]

    def test_create_app_leaves_idle_scale_to_zero_to_the_cluster_default(
        self, mock_client, api
    ):
        api.create_app("dash", app_path="Resources/dash.py")

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert "idleScaleToZero" not in body
        assert "idleCooldownSeconds" not in body
        assert "coldStartTimeoutSeconds" not in body

    def test_create_app_sends_the_llm_pick(self, mock_client, api):
        api.create_app(
            "dash",
            app_path="Resources/dash.py",
            llm={"source": "external", "id": "openai/gpt-5.4-mini"},
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["llm"] == {"source": "EXTERNAL", "id": "openai/gpt-5.4-mini"}

    @pytest.mark.parametrize("llm", [None, {"source": "DEFAULT"}])
    def test_create_app_without_a_pick_follows_the_default(self, mock_client, api, llm):
        api.create_app("dash", app_path="Resources/dash.py", llm=llm)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert "llm" not in body

    def test_create_app_refuses_a_pick_without_an_id(self, mock_client, api):
        with pytest.raises(ValueError, match="id"):
            api.create_app(
                "dash", app_path="Resources/dash.py", llm={"source": "PROJECT"}
            )

    def test_app_reads_the_llm_pick_from_the_response(self):
        monitor = {
            "jobId": 12,
            "name": "dash",
            "state": "RUNNING",
            "serving": True,
            "appUrl": "pythonapp/demo/dash/",
            "appKind": "STREAMLIT",
            "appPath": "Resources/dash.py",
            "executionId": 3,
            "creator": "meb10000",
            "environmentName": "pandas-inference-pipeline",
            "envVars": ["A=b"],
            "kubeMonitor": {"podName": "dash-0"},
            "llm": {"source": "PROJECT", "id": "mymodel"},
        }

        app = App.from_response_json(monitor)

        assert app.llm == {"source": "PROJECT", "id": "mymodel"}
        assert App.from_response_json({**monitor, "llm": None}).llm is None
        assert App.from_response_json({"name": "dash"}).llm is None

    def test_create_app_with_idle_scale_to_zero_off_sends_it_off(
        self, mock_client, api
    ):
        api.create_app("dash", app_path="Resources/dash.py", idle_scale_to_zero=False)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["idleScaleToZero"] is False
        assert "idleCooldownSeconds" not in body

    def test_create_app_idle_timeouts_alone_turn_the_option_on(self, mock_client, api):
        api.create_app("dash", app_path="Resources/dash.py", idle_cooldown_seconds=120)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["idleScaleToZero"] is True
        assert body["idleCooldownSeconds"] == 120

    def test_create_app_with_idle_scale_to_zero_sends_the_timeouts(
        self, mock_client, api
    ):
        api.create_app(
            "dash",
            app_path="Resources/dash.py",
            idle_scale_to_zero=True,
            idle_cooldown_seconds=120,
            cold_start_timeout_seconds=45,
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["idleScaleToZero"] is True
        assert body["idleCooldownSeconds"] == 120
        assert body["coldStartTimeoutSeconds"] == 45

    def test_create_app_with_idle_scale_to_zero_leaves_the_defaults_to_the_backend(
        self, mock_client, api
    ):
        api.create_app("dash", app_path="Resources/dash.py", idle_scale_to_zero=True)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["idleScaleToZero"] is True
        assert "idleCooldownSeconds" not in body
        assert "coldStartTimeoutSeconds" not in body

    def test_create_app_rejects_idle_timeouts_with_the_option_off(
        self, mock_client, api
    ):
        with pytest.raises(ValueError, match="idle_scale_to_zero"):
            api.create_app(
                "dash",
                app_path="Resources/dash.py",
                idle_scale_to_zero=False,
                idle_cooldown_seconds=120,
            )

    def test_app_reads_idle_fields_from_the_response(self):
        a = App.from_response_json(
            {
                "name": "dash",
                "state": "IDLE",
                "idleScaleToZero": True,
                "idleCooldownSeconds": 120,
                "coldStartTimeoutSeconds": 45,
            }
        )
        assert a.state == "IDLE"
        assert a.idle_scale_to_zero is True
        assert a.idle_cooldown_seconds == 120
        assert a.cold_start_timeout_seconds == 45

    def test_idle_app_keeps_its_url(self, mock_client):
        mock_client._base_url = "https://hopsworks.example.com"
        a = App.from_response_json(
            {
                "name": "dash",
                "state": "IDLE",
                "serving": False,
                "appUrl": "pythonapp/demo/dash/",
                "idleScaleToZero": True,
            }
        )
        assert (
            a.app_url
            == "https://hopsworks.example.com/hopsworks-api/pythonapp/demo/dash/"
        )

    def test_app_url_is_on_the_public_host(self, mock_client):
        # Inside the cluster the client reaches the backend at a service address.
        mock_client._base_url = "https://hopsworks.glassfish.service.consul:8182"
        mock_client._replace_public_host.side_effect = lambda url: url._replace(
            netloc="hopsworks.example.com"
        )
        a = App.from_response_json(
            {
                "name": "dash",
                "state": "RUNNING",
                "serving": True,
                "appUrl": "pythonapp/demo/dash/",
            }
        )
        assert (
            a.app_url
            == "https://hopsworks.example.com/hopsworks-api/pythonapp/demo/dash/"
        )

    def test_public_url_is_on_the_public_host(self, mock_client):
        # The link given to people without a Hopsworks login (HWORKS-4199).
        mock_client._base_url = "https://hopsworks.glassfish.service.consul:8182"
        mock_client._replace_public_host.side_effect = lambda url: url._replace(
            netloc="hopsworks.example.com"
        )
        a = App(name="dash", public_token="t k")

        assert a.public_url == (
            "https://hopsworks.example.com/hopsworks-api/pythonapp/demo/dash/__public?t=t%20k"
        )

    def test_running_but_not_serving_app_has_no_url(self, mock_client):
        mock_client._base_url = "https://hopsworks.example.com"
        a = App.from_response_json(
            {
                "name": "dash",
                "state": "RUNNING",
                "serving": False,
                "appUrl": "pythonapp/demo/dash/",
            }
        )
        assert a.app_url is None

    def test_app_from_an_older_server_does_not_scale_to_zero(self):
        a = App.from_response_json({"name": "dash", "state": "RUNNING"})
        assert a.idle_scale_to_zero is False
        assert a.idle_cooldown_seconds is None

    def test_create_custom_app_without_path_omits_app_path(self, mock_client, api):
        api.create_app(
            "flask_app",
            app_kind="CUSTOM",
            entrypoint_command=(
                "python -m pip install --no-cache-dir flask && "
                'exec python -m flask --app flask_custom_app run --host 0.0.0.0 --port "$APP_PORT"'
            ),
            app_port=8080,
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["appKind"] == "CUSTOM"
        assert "appPath" not in body
        assert body["appPort"] == 8080
        assert body["entrypointCommand"].startswith(
            "python -m pip install --no-cache-dir flask"
        )

    def test_create_custom_git_app_payload(self, mock_client, api):
        api.create_app(
            "fastapi_app",
            app_kind="CUSTOM",
            git_url="https://github.com/gibchikafa/appshopsworkstests.git",
            git_provider="GitHub",
            git_branch="main",
            entrypoint_command=(
                'python -m uvicorn fastapiapp:app --host 0.0.0.0 --port "$APP_PORT"'
            ),
            app_port=8080,
        )

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body["appKind"] == "CUSTOM"
        assert body["gitUrl"] == "https://github.com/gibchikafa/appshopsworkstests.git"
        assert body["gitProvider"] == "GitHub"
        assert body["gitBranch"] == "main"
        assert body["entrypointCommand"] == (
            'python -m uvicorn fastapiapp:app --host 0.0.0.0 --port "$APP_PORT"'
        )
        assert body["appPort"] == 8080
        assert "appPath" not in body
        assert "entrypointScript" not in body

    def test_create_custom_app_requires_entrypoint(self, mock_client, api):
        with pytest.raises(ValueError, match="entrypoint_command is required"):
            api.create_app("custom_app", app_kind="CUSTOM", app_path=None)

    def test_redeploy_posts_to_backend(self, mock_client):
        api = AppApi()
        api._redeploy("my_app")

        assert mock_client._send_request.call_args.args[0] == "POST"
        assert mock_client._send_request.call_args.args[1] == [
            "project",
            119,
            "apps",
            "my_app",
            "redeploy",
        ]

    def test_set_public_enable_posts_to_backend(self, mock_client):
        api = AppApi()
        api._set_public("my_app", True)

        assert mock_client._send_request.call_args.args[0] == "POST"
        assert mock_client._send_request.call_args.args[1] == [
            "project",
            119,
            "apps",
            "my_app",
            "public",
        ]
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body == {"enabled": True}

    def test_set_public_disable_sends_enabled_false(self, mock_client):
        api = AppApi()
        api._set_public("my_app", False)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body == {"enabled": False}

    def test_get_tables_gets_the_tables_path(self, mock_client):
        AppApi()._get_tables("my_app")

        assert mock_client._send_request.call_args.args == (
            "GET",
            ["project", 119, "apps", "my_app", "tables"],
        )

    def test_register_table_posts_the_name(self, mock_client):
        AppApi()._register_table("my_app", "app_my_app__notes")

        assert mock_client._send_request.call_args.args == (
            "POST",
            ["project", 119, "apps", "my_app", "tables"],
        )
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body == {"name": "app_my_app__notes"}

    def test_create_on_disk_sends_no_storage(self, mock_client):
        AppApi()._register_table("my_app", "app_my_app__notes", "id INT PRIMARY KEY")

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body == {"name": "app_my_app__notes", "definition": "id INT PRIMARY KEY"}

    def test_create_in_memory_sends_the_flag_beside_the_definition(self, mock_client):
        definition = "id INT PRIMARY KEY, note TEXT"
        AppApi()._register_table(
            "my_app", "app_my_app__notes", definition, in_memory=True
        )

        assert mock_client._send_request.call_args.args == (
            "POST",
            ["project", 119, "apps", "my_app", "tables"],
        )
        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        # The storage is a field of its own: the definition travels as it was given.
        assert body == {
            "name": "app_my_app__notes",
            "definition": definition,
            "inMemory": True,
        }

    def test_registering_without_a_definition_sends_no_storage(self, mock_client):
        AppApi()._register_table("my_app", "app_my_app__notes", in_memory=True)

        body = json.loads(mock_client._send_request.call_args.kwargs["data"])
        assert body == {"name": "app_my_app__notes"}

    def test_get_table_gets_the_table_path(self, mock_client):
        AppApi()._get_table("my_app", "app_my_app__notes")

        assert mock_client._send_request.call_args.args == (
            "GET",
            ["project", 119, "apps", "my_app", "tables", "app_my_app__notes"],
        )

    def test_preview_table_passes_the_limit(self, mock_client):
        AppApi()._preview_table("my_app", "app_my_app__notes", 5)

        assert mock_client._send_request.call_args.args == (
            "GET",
            [
                "project",
                119,
                "apps",
                "my_app",
                "tables",
                "app_my_app__notes",
                "preview",
            ],
        )
        assert mock_client._send_request.call_args.kwargs["query_params"] == {
            "limit": 5
        }


class TestAppApiCreateKinds:
    @pytest.fixture
    def mock_client(self, mocker):
        client_mock = Mock()
        client_mock._project_id = 119
        client_mock._project_name = "demo"
        client_mock._send_request.return_value = {}
        mocker.patch(
            "hopsworks_common.core.app_api.client._get_instance",
            return_value=client_mock,
        )
        return client_mock

    @pytest.fixture
    def api(self, mocker):
        api = AppApi()
        mocker.patch.object(api, "get_app", return_value=App(name="created"))
        return api

    @staticmethod
    def _body(mock_client):
        return json.loads(mock_client._send_request.call_args.kwargs["data"])

    def test_flask_app_is_launched_from_its_file_on_a_port(self, mock_client, api):
        api.create_app(
            "web", app_path="Resources/app.py", app_kind="flask", app_port=5000
        )
        body = self._body(mock_client)
        assert body["appKind"] == "FLASK"
        assert body["appPath"] == "hdfs:///Projects/demo/Resources/app.py"
        assert body["appPort"] == 5000
        assert "entrypointCommand" not in body

    def test_node_app_takes_javascript_and_typescript_files(self, mock_client, api):
        for entry in (
            "server.js",
            "server.mjs",
            "server.cjs",
            "server.ts",
            "server.mts",
        ):
            api.create_app("api", app_path=f"Resources/{entry}", app_kind="NODEJS")
            assert self._body(mock_client)["appKind"] == "NODEJS"
        with pytest.raises(ValueError, match="app_path must be a .js"):
            api.create_app("api", app_path="Resources/app.py", app_kind="NODEJS")

    def test_gradio_git_app_needs_an_entrypoint_script(self, mock_client, api):
        with pytest.raises(
            ValueError, match="entrypoint_script is required for Gradio"
        ):
            api.create_app(
                "demo",
                app_kind="GRADIO",
                git_url="https://github.com/acme/demo",
                git_provider="GitHub",
            )
        api.create_app(
            "demo",
            app_kind="GRADIO",
            git_url="https://github.com/acme/demo",
            git_provider="GitHub",
            entrypoint_script="demo/app.py",
            app_port=7860,
        )
        body = self._body(mock_client)
        assert body["entrypointScript"] == "demo/app.py"
        assert body["appPort"] == 7860
        assert "appPath" not in body

    def test_file_launched_kinds_refuse_an_entrypoint_command(self, mock_client, api):
        with pytest.raises(
            ValueError, match="entrypoint_command is only used for custom apps"
        ):
            api.create_app(
                "web",
                app_path="Resources/app.py",
                app_kind="FLASK",
                entrypoint_command="flask run",
            )
        with pytest.raises(ValueError, match="app_path is required for Flask"):
            api.create_app("web", app_kind="FLASK")

    def test_unknown_kind_is_refused(self, mock_client, api):
        with pytest.raises(ValueError, match="Unknown app_kind"):
            api.create_app("web", app_path="Resources/app.py", app_kind="DJANGO")


class TestAppApiDelete:
    @pytest.mark.parametrize(
        ("job_id", "query_params"), [(17, {"jobId": 17}), (None, None)]
    )
    def test_names_the_app_it_means_by_its_id(self, mocker, job_id, query_params):
        client_mock = mocker.MagicMock(_project_id=7)
        mocker.patch(
            "hopsworks_common.core.app_api.client._get_instance",
            return_value=client_mock,
        )

        AppApi()._delete("sales-chat", job_id)

        client_mock._send_request.assert_called_once_with(
            "DELETE", ["project", 7, "jobs", "sales-chat"], query_params=query_params
        )


class TestAppGetLogs:
    @pytest.fixture
    def app(self):
        a = App(name="dash", state="RUNNING", execution_id=7)
        a._app_api = Mock()
        a._app_api.get_app.return_value = App(
            name="dash", state="RUNNING", execution_id=7
        )
        a._app_api._get_log.side_effect = lambda name, execution_id, log_type: {
            "log": log_type + " file"
        }
        return a

    def _pod_log(self, status, log="", message=None):
        return ExecutionPodLog(
            status=status, available=status == "AVAILABLE", log=log, message=message
        )

    def test_running_app_reads_its_pod(self, app):
        app._app_api._get_pod_log.return_value = self._pod_log(
            "AVAILABLE", log="listening on 8080\n"
        )

        assert app.get_logs() == {"stdout": "listening on 8080\n", "stderr": ""}
        app._app_api._get_pod_log.assert_called_once_with("dash", 7)
        app._app_api._get_log.assert_not_called()

    def _now(self, app, state, execution_id=7):
        """What Hopsworks answers for the app when it is read again."""
        app._app_api.get_app.return_value = (
            None
            if state is None
            else App(name="dash", state=state, execution_id=execution_id)
        )

    @pytest.mark.parametrize("cached", ["RUNNING", "KILLED"])
    def test_stopped_app_reads_the_archived_files_and_not_its_pod(self, app, cached):
        # A pod outlives its execution while it terminates, and would still answer.
        app._state = cached
        self._now(app, "KILLED")
        app._app_api._get_pod_log.return_value = self._pod_log("AVAILABLE", log="tail")

        assert app.get_logs() == {"stdout": "out file", "stderr": "err file"}
        app._app_api._get_pod_log.assert_not_called()
        assert app.state == "KILLED"

    def test_stopped_app_reads_its_archive_whatever_the_pod_endpoint_does(self, app):
        self._now(app, "FAILED")
        app._app_api._get_pod_log.side_effect = _rest_api_error(503)

        assert app.get_logs() == {"stdout": "out file", "stderr": "err file"}

    @pytest.mark.parametrize("cached", ["RUNNING", "KILLED"])
    def test_restarted_app_reads_the_pod_of_its_new_execution(self, app, cached):
        # Also from an object that saw the previous execution end.
        app._state = cached
        self._now(app, "RUNNING", execution_id=8)
        app._app_api._get_pod_log.return_value = self._pod_log("AVAILABLE", log="new")

        assert app.get_logs() == {"stdout": "new", "stderr": ""}
        app._app_api._get_pod_log.assert_called_once_with("dash", 8)
        app._app_api._get_log.assert_not_called()

    def test_app_started_since_it_was_fetched_reads_its_pod(self, app):
        app._state, app._execution_id = "STOPPED", None
        self._now(app, "RUNNING", execution_id=8)
        app._app_api._get_pod_log.return_value = self._pod_log("AVAILABLE", log="new")

        assert app.get_logs() == {"stdout": "new", "stderr": ""}

    def test_overlapping_reads_do_not_mix_two_executions(self, app):
        # Another call refreshes the shared object between this call's two file reads.
        self._now(app, "KILLED", execution_id=7)

        def read(name, execution_id, log_type):
            app._execution_id = 8
            return {"log": f"{log_type} of {execution_id}"}

        app._app_api._get_log.side_effect = read

        assert app.get_logs() == {"stdout": "out of 7", "stderr": "err of 7"}

    def test_app_deleted_since_it_was_fetched_is_named(self, app):
        self._now(app, None)

        with pytest.raises(JobExecutionException) as e_info:
            app.get_logs()

        assert "'dash' does not exist anymore" in str(e_info.value)

    def test_app_without_a_pod_yet_has_empty_logs(self, app):
        app._app_api._get_pod_log.return_value = self._pod_log(
            "WAITING_FOR_POD", message="Waiting for pod to start."
        )

        assert app.get_logs() == {"stdout": "", "stderr": ""}
        app._app_api._get_log.assert_not_called()

    @pytest.mark.parametrize("status", ["LOGS_UNAVAILABLE", "MULTIPLE_ACTIVE_PODS"])
    def test_running_app_with_an_unreadable_pod_says_why(self, app, status):
        app._app_api._get_pod_log.return_value = self._pod_log(
            status, message="Unable to read pod logs right now."
        )

        with pytest.raises(JobExecutionException) as e_info:
            app.get_logs()

        assert "Unable to read pod logs right now." in str(e_info.value)

    def test_app_that_ended_after_its_state_was_read_reads_the_archive(self, app):
        app._app_api.get_app.side_effect = [
            App(name="dash", state="RUNNING", execution_id=7),
            App(name="dash", state="KILLED", execution_id=7),
        ]
        app._app_api._get_pod_log.return_value = self._pod_log("LOGS_UNAVAILABLE")

        assert app.get_logs() == {"stdout": "out file", "stderr": "err file"}
        app._app_api._get_pod_log.assert_called_once_with("dash", 7)
        assert app.state == "KILLED"

    def test_unreadable_pod_of_a_running_app_never_reads_the_archive(self, app):
        # Nor lets a failure of such a read replace the pod's reason.
        app._app_api._get_pod_log.return_value = self._pod_log(
            "LOGS_UNAVAILABLE", message="Unable to read pod logs right now."
        )
        app._app_api._get_log.side_effect = _rest_api_error(503)

        with pytest.raises(JobExecutionException) as e_info:
            app.get_logs()

        assert "Unable to read pod logs right now." in str(e_info.value)
        app._app_api._get_log.assert_not_called()

    def test_a_refused_pod_read_of_a_running_app_is_raised(self, app):
        app._app_api._get_pod_log.side_effect = _rest_api_error(403)

        with pytest.raises(RestAPIError):
            app.get_logs()

    def test_errors_of_the_archived_files_are_raised(self, app):
        self._now(app, "KILLED")
        app._app_api._get_log.side_effect = _rest_api_error(130009)

        with pytest.raises(RestAPIError):
            app.get_logs()

    def test_app_without_an_execution_is_refused(self):
        a = App(name="dash", state="STOPPED")
        a._app_api = Mock()
        a._app_api.get_app.return_value = App(name="dash", state="STOPPED")

        with pytest.raises(JobExecutionException):
            a.get_logs()


def _rest_api_error(error_code):
    response = Mock()
    response.status_code = 400
    response.reason = "Bad Request"
    response.content = b""
    response.json.return_value = {"errorCode": error_code, "errorMsg": "", "usrMsg": ""}
    return RestAPIError("url", response)
