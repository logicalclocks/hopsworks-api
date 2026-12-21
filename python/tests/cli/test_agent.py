"""CliRunner tests for ``hops agent`` commands.

Drive every verb through the shared ``mock_project`` fixture so no test hits
real Hopsworks. The fake ``ModelServing`` returns ``Deployment``-shaped mocks
that mimic the ``has_model`` / ``model_name`` shape ``_is_agent`` relies on.
"""

from __future__ import annotations

import json
from unittest import mock

import pytest
import requests
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common import client
from hopsworks_common.client.istio.external import Client
from hopsworks_common.constants import MODEL_SERVING
from hopsworks_common.project import Project
from hsml.deployment import Deployment
from hsml.predictor import Predictor
from hsml.python.feature_view_endpoint import FeatureViewEndpoint


def _agent_mock(name: str = "my-agent", deployment_id: int = 7) -> mock.MagicMock:
    """Build a Deployment-shaped mock that ``_is_agent`` classifies as agent."""
    d = mock.MagicMock()
    d.id = deployment_id
    d.name = name
    d.has_model = False
    d.model_name = None
    d.serving_tool = "DEFAULT"
    d.model_server = "PYTHON"
    d.api_protocol = "REST"
    d.description = ""
    predictor = mock.MagicMock()
    predictor.environment = "agent-env"
    predictor.script_file = "/Projects/demo/Resources/agents/my-agent/agent.py"
    d.predictor = predictor
    return d


def _model_mock(name: str = "fraud") -> mock.MagicMock:
    d = mock.MagicMock()
    d.id = 99
    d.name = name
    d.has_model = True
    d.model_name = name
    return d


def test_agent_help_lists_subcommands():
    result = CliRunner().invoke(cli, ["agent", "--help"])
    assert result.exit_code == 0, result.output
    for verb in ("list", "info", "create", "start", "stop", "query", "logs", "delete"):
        assert verb in result.output


def test_agent_list_filters_out_model_deployments(mock_project):
    ms = mock.MagicMock()
    ms.get_deployments.return_value = [_agent_mock("my-agent"), _model_mock("fraud")]
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "list"])
    assert result.exit_code == 0, result.output
    assert "my-agent" in result.output
    assert "fraud" not in result.output


def test_agent_info_unknown_name_errors(mock_project):
    ms = mock.MagicMock()
    ms.get_deployment.return_value = None
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "info", "missing"])
    assert result.exit_code != 0
    assert "not found" in result.output


def test_agent_info_rejects_model_deployment(mock_project):
    ms = mock.MagicMock()
    ms.get_deployment.return_value = _model_mock("fraud")
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "info", "fraud"])
    assert result.exit_code != 0
    assert "not found" in result.output


def test_agent_start_calls_sdk(mock_project):
    ms = mock.MagicMock()
    agent = _agent_mock("my-agent")
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "start", "my-agent", "--wait", "30"])
    assert result.exit_code == 0, result.output
    agent.start.assert_called_with(await_running=30)


def test_agent_stop_calls_sdk(mock_project):
    ms = mock.MagicMock()
    agent = _agent_mock("my-agent")
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "stop", "my-agent", "--wait", "45"])
    assert result.exit_code == 0, result.output
    agent.stop.assert_called_with(await_stopped=45)


@pytest.mark.parametrize("key", ["instances", "inputs"])
def test_agent_query_preserves_model_inference_payload(mock_project, monkeypatch, key):
    monkeypatch.setattr(client, "_is_kserve_installed", lambda: True)
    deployment = Deployment(
        Predictor(
            id=3,
            name="legacy",
            model_server="PYTHON",
            chat_config={
                "protocol": "simple",
                "path": "/ask",
                "message_field_in": "body",
                "message_field_name": key,
            },
        )
    )
    mock_project.get_model_serving.return_value.get_deployment.return_value = deployment
    send = mock.Mock(return_value={"predictions": [42]})
    monkeypatch.setattr(
        deployment._serving_engine._serving_api, "_send_inference_request", send
    )
    payload = {key: [[1, 2]]}
    result = CliRunner().invoke(
        cli, ["agent", "query", "legacy", "--data", json.dumps(payload), "--json"]
    )
    assert result.exit_code == 0, (result.exception, result.output)
    assert json.loads(result.stdout) == {"predictions": [42]}
    assert send.call_args.args[1] == payload
    mock_project.get_agent_serving.assert_not_called()


def test_agent_query_requires_data_or_file(mock_project):
    ms = mock.MagicMock()
    ms.get_deployment.return_value = _agent_mock("my-agent")
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "query", "my-agent"])
    assert result.exit_code != 0
    assert "Provide --data or --file" in result.output


def test_agent_logs_one_shot_defaults_to_kubernetes_source(mock_project):
    ms = mock.MagicMock()
    agent = _agent_mock("my-agent")
    agent.read_logs.return_value = "line1\nline2"
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "logs", "my-agent", "--tail", "5"])
    assert result.exit_code == 0, result.output
    agent.read_logs.assert_called_with(
        component="predictor", tail=5, source="kubernetes", since=None, until=None
    )
    assert "line1" in result.output


def test_agent_logs_download_calls_download_logs(mock_project):
    ms = mock.MagicMock()
    agent = _agent_mock("my-agent")
    agent.download_logs.return_value = ["/tmp/a.log", "/tmp/b.log"]
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "logs", "my-agent", "--download"])
    assert result.exit_code == 0, result.output
    agent.download_logs.assert_called_once_with(path=None)
    agent.read_logs.assert_not_called()
    assert "/tmp/a.log" in result.output
    assert "/tmp/b.log" in result.output


def test_agent_logs_download_conflicts_with_follow_and_source(mock_project):
    ms = mock.MagicMock()
    agent = _agent_mock("my-agent")
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    for extra in (["--follow"], ["--source", "kubernetes"]):
        result = CliRunner().invoke(
            cli, ["agent", "logs", "my-agent", "--download", *extra]
        )
        assert result.exit_code != 0
        assert "--download cannot be combined" in result.output
    agent.download_logs.assert_not_called()


def test_agent_delete(mock_project):
    ms = mock.MagicMock()
    agent = _agent_mock("my-agent")
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "delete", "my-agent", "--yes"])
    assert result.exit_code == 0, result.output
    agent.delete.assert_called_with(force=False)


def test_agent_create_invokes_deploy_agent(mock_project, tmp_path):
    ms = mock.MagicMock()
    created = _agent_mock("entry")
    ms.deploy_agent.return_value = created
    mock_project.get_model_serving.return_value = ms

    entry = tmp_path / "entry.py"
    entry.write_text("def predict(x):\n    return x\n")

    result = CliRunner().invoke(
        cli,
        [
            "agent",
            "create",
            str(entry),
            "--name",
            "my-agent",
            "--description",
            "demo",
        ],
    )
    assert result.exit_code == 0, result.output
    ms.deploy_agent.assert_called_once()
    kwargs = ms.deploy_agent.call_args.kwargs
    assert kwargs["entry"] == str(entry)
    assert kwargs["name"] == "my-agent"
    assert kwargs["description"] == "demo"
    assert kwargs["resources"] is None


def test_agent_create_sets_a_memory_limit(mock_project, tmp_path):
    ms = mock.MagicMock()
    ms.deploy_agent.return_value = _agent_mock("entry")
    mock_project.get_model_serving.return_value = ms
    entry = tmp_path / "entry.py"
    entry.write_text("")
    result = CliRunner().invoke(
        cli, ["agent", "create", str(entry), "--memory", "3072"]
    )
    assert result.exit_code == 0, result.output
    resources = ms.deploy_agent.call_args.kwargs["resources"]
    assert resources.limits.memory == 3072
    # The rest keep the platform defaults.
    assert resources.limits.cores is not None and resources.requests.memory is not None


def test_agent_list_falls_back_to_model_name_heuristic(mock_project):
    """Non-SDK deployment objects without ``has_model`` still classify correctly."""
    legacy_agent = mock.MagicMock(spec=["id", "name", "model_name", "predictor"])
    legacy_agent.id = 1
    legacy_agent.name = "legacy-agent"
    legacy_agent.model_name = None
    legacy_agent.predictor = mock.MagicMock(
        environment="agent-env", script_file="/x/y.py"
    )

    legacy_model = mock.MagicMock(spec=["id", "name", "model_name", "predictor"])
    legacy_model.id = 2
    legacy_model.name = "legacy-model"
    legacy_model.model_name = "fraud"
    legacy_model.predictor = mock.MagicMock(environment="env", script_file="-")

    ms = mock.MagicMock()
    ms.get_deployments.return_value = [legacy_agent, legacy_model]
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "list"])
    assert result.exit_code == 0, result.output
    assert "legacy-agent" in result.output
    assert "legacy-model" not in result.output


class TestInfoShowsTheStatus:
    """`hops agent info` printing `Status -` for a running agent.

    A deployment's state is fetched, not stored: `get_state()` asks serving for it.
    Reading `status` off the object found nothing every time, so the one line the
    command exists for was always a dash while the pod was up and answering.
    """

    @staticmethod
    def _deployment(status=None, raises=False):
        class State:
            def __init__(self, status):
                self.status = status

        class Deployment:
            def get_state(self):
                if raises:
                    raise RuntimeError("serving unreachable")
                return State(status)

        return Deployment()

    def test_the_fetched_status_is_used(self):
        from hopsworks.cli.commands.agent import _deployment_status

        assert _deployment_status(self._deployment("Running")) == "Running"

    def test_a_status_that_cannot_be_fetched_is_a_dash_not_a_crash(self):
        from hopsworks.cli.commands.agent import _deployment_status

        assert _deployment_status(self._deployment(raises=True)) == "-"

    def test_an_object_carrying_its_own_status_still_works(self):
        from hopsworks.cli.commands.agent import _deployment_status

        class Legacy:
            status = "Stopped"

        assert _deployment_status(Legacy()) == "Stopped"


def test_agent_create_passes_framework_and_chat_contract(mock_project, tmp_path):
    ms = mock.MagicMock()
    ms.deploy_agent.return_value = _agent_mock("entry")
    mock_project.get_model_serving.return_value = ms
    entry = tmp_path / "entry.py"
    entry.write_text("")
    result = CliRunner().invoke(
        cli,
        [
            "agent",
            "create",
            str(entry),
            "--framework",
            "openai_agents",
            "--chat-contract",
            "openai",
        ],
    )
    assert result.exit_code == 0, result.output
    assert ms.deploy_agent.call_args.kwargs["framework"] == "openai_agents"
    assert ms.deploy_agent.call_args.kwargs["chat_config"] == "openai"


def test_agent_create_leaves_framework_and_chat_contract_to_the_sdk(
    mock_project, tmp_path
):
    # Omitted flags reach the SDK as None, so it reads the code or keeps what is stored.
    ms = mock.MagicMock()
    ms.deploy_agent.return_value = _agent_mock("entry")
    mock_project.get_model_serving.return_value = ms
    entry = tmp_path / "entry.py"
    entry.write_text("")
    result = CliRunner().invoke(cli, ["agent", "create", str(entry)])
    assert result.exit_code == 0, result.output
    assert ms.deploy_agent.call_args.kwargs["framework"] is None
    assert ms.deploy_agent.call_args.kwargs["chat_config"] is None
    assert ms.deploy_agent.call_args.kwargs["public_card"] is None


@pytest.mark.parametrize(
    ("flag", "value"), [("--public-card", True), ("--no-public-card", False)]
)
def test_agent_create_passes_public_card(mock_project, tmp_path, flag, value):
    ms = mock.MagicMock()
    ms.deploy_agent.return_value = _agent_mock("entry")
    mock_project.get_model_serving.return_value = ms
    entry = tmp_path / "entry.py"
    entry.write_text("")
    result = CliRunner().invoke(cli, ["agent", "create", str(entry), flag])
    assert result.exit_code == 0, result.output
    assert ms.deploy_agent.call_args.kwargs["public_card"] is value


@pytest.mark.parametrize(
    ("flag", "pick"),
    [
        (None, None),
        ("default", {"source": "DEFAULT"}),
        ("EXTERNAL:openai/gpt-5.4", {"source": "EXTERNAL", "id": "openai/gpt-5.4"}),
        ("shared:other/qwen", {"source": "SHARED", "id": "other/qwen"}),
        ("PROJECT:qwen:8b", {"source": "PROJECT", "id": "qwen:8b"}),
    ],
)
def test_agent_create_passes_the_llm_pick(mock_project, tmp_path, flag, pick):
    ms = mock.MagicMock()
    ms.deploy_agent.return_value = _agent_mock("entry")
    mock_project.get_model_serving.return_value = ms
    entry = tmp_path / "entry.py"
    entry.write_text("")
    args = ["agent", "create", str(entry)] + (["--llm", flag] if flag else [])
    result = CliRunner().invoke(cli, args)
    assert result.exit_code == 0, result.output
    assert ms.deploy_agent.call_args.kwargs["llm"] == pick


@pytest.mark.parametrize("flag", ["gpt-5.4", "VENDOR:gpt", "EXTERNAL:", "EXTERNAL: "])
def test_agent_create_refuses_an_llm_that_is_not_a_pick(mock_project, tmp_path, flag):
    ms = mock.MagicMock()
    mock_project.get_model_serving.return_value = ms
    entry = tmp_path / "entry.py"
    entry.write_text("")
    result = CliRunner().invoke(cli, ["agent", "create", str(entry), "--llm", flag])
    assert result.exit_code != 0
    assert "--llm" in result.output
    ms.deploy_agent.assert_not_called()


@pytest.mark.parametrize(
    ("pick", "shown"),
    [(None, "project default"), ({"source": "PROJECT", "id": "qwen"}, "PROJECT:qwen")],
)
def test_agent_info_shows_the_llm(mock_project, pick, shown):
    agent = _agent_mock("my-agent")
    agent.predictor.llm = pick
    ms = mock.MagicMock()
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms
    result = CliRunner().invoke(cli, ["agent", "info", "my-agent"])
    assert result.exit_code == 0, result.output
    assert shown in result.output


def test_agent_create_rejects_an_unknown_framework(mock_project, tmp_path):
    entry = tmp_path / "entry.py"
    entry.write_text("")
    result = CliRunner().invoke(
        cli, ["agent", "create", str(entry), "--framework", "crewai"]
    )
    assert result.exit_code != 0
    assert "crewai" in result.output


def test_agent_info_shows_framework_and_chat_contract(mock_project):
    agent = _agent_mock("my-agent")
    agent.predictor.agent_framework = "langgraph"
    agent.predictor.chat_config = {"protocol": "hopsworks"}
    ms = mock.MagicMock()
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "info", "my-agent"])
    assert result.exit_code == 0, result.output
    assert "langgraph" in result.output
    assert "hopsworks" in result.output


def test_agent_info_shows_an_unset_chat_contract_as_auto_detect(mock_project):
    agent = _agent_mock("my-agent")
    agent.predictor.agent_framework = None
    agent.predictor.chat_config = None
    ms = mock.MagicMock()
    ms.get_deployment.return_value = agent
    mock_project.get_model_serving.return_value = ms

    result = CliRunner().invoke(cli, ["agent", "info", "my-agent"])
    assert result.exit_code == 0, result.output
    assert "auto-detect" in result.output


@pytest.mark.parametrize("operation", ["list", "delete"])
def test_feature_view_endpoint_is_excluded_from_agent_operations(
    mock_project, monkeypatch, operation
):
    monkeypatch.setattr(client, "_is_kserve_installed", lambda: True)
    endpoint = Deployment(
        FeatureViewEndpoint(
            name="features",
            env_vars={
                MODEL_SERVING.FEATURE_VIEW_NAME_ENV_VAR: "customers",
                MODEL_SERVING.FEATURE_VIEW_VERSION_ENV_VAR: "1",
            },
        )
    )
    assert endpoint.has_feature_view
    assert not endpoint.has_model
    ms = mock_project.get_model_serving.return_value
    ms.get_deployment.return_value = endpoint
    ms.get_deployments.return_value = [endpoint]
    delete = mock.Mock()
    monkeypatch.setattr(endpoint, "delete", delete)
    if operation == "list":
        result = CliRunner().invoke(cli, ["agent", "list", "--json"])
        assert result.exit_code == 0
        assert json.loads(result.stdout) == []
    else:
        result = CliRunner().invoke(cli, ["agent", "delete", "features", "--yes"])
        assert result.exit_code == 1
        assert "not found" in result.output
        delete.assert_not_called()


def _serve_agent(mock_project, monkeypatch, contract, namespace, **predictor):
    """Make `helpdesk` a deployment in `namespace` that chats by `contract`, reached through the agent gateway."""
    monkeypatch.setattr(client, "_is_kserve_installed", lambda: True)
    deployment = Deployment(
        Predictor(
            id=19,
            name="helpdesk",
            model_server="PYTHON",
            project_namespace=namespace,
            chat_config=contract,
            **predictor,
        )
    )
    mock_project.get_model_serving.return_value.get_deployment.return_value = deployment
    mock_project.get_agent_serving.side_effect = lambda: Project.get_agent_serving(
        mock_project
    )


@pytest.mark.parametrize(
    ("contract", "payload", "expected_path", "expected_body"),
    [
        (
            None,
            {"prompt": "hello"},
            "/custom/v1/chat/completions/",
            {"model": "helpdesk", "messages": [{"role": "user", "content": "hello"}]},
        ),
        (
            {
                "protocol": "generic",
                "path": "/ask/",
                "message_field_in": "query",
                "message_field_name": "inputs",
            },
            {"inputs": "hello"},
            "/ask/?inputs=hello",
            None,
        ),
        (
            {
                "protocol": "simple",
                "path": "/ask/",
                "message_field_in": "body",
                "message_field_name": "instances",
            },
            {"instances": "hello"},
            "/ask/",
            {"instances": "hello"},
        ),
        (
            {"protocol": "hopsworks"},
            {"prompt": "hello", "conversation_id": "turn1"},
            "/custom/chat",
            {
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": "hello"}],
                },
                "conversation_id": "turn1",
            },
        ),
        (
            {"protocol": "hopsworks"},
            {
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": "hello"}],
                },
                "metadata": {"source": "cli"},
            },
            "/custom/chat",
            {
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": "hello"}],
                },
                "metadata": {"source": "cli"},
            },
        ),
        (
            {"protocol": "openai", "path": "/custom/completions"},
            {"prompt": "hello"},
            "/custom/completions",
            {"messages": [{"role": "user", "content": "hello"}], "model": "helpdesk"},
        ),
        (
            {
                "protocol": "simple",
                "path": "/ask",
                "message_field_in": "body",
                "message_field_name": "question",
                "extra_body": {"clientID": "factory"},
                "extra_query": {"threadID": "$SESSION"},
            },
            {"prompt": "hello", "threadID": "turn1"},
            "/ask?threadID=turn1",
            {"question": "hello", "clientID": "factory"},
        ),
        (
            {
                "protocol": "generic",
                "path": "/ask",
                "message_field_in": "query",
                "message_field_name": "question",
            },
            {"prompt": "hello"},
            "/ask?question=hello",
            None,
        ),
    ],
    ids=[
        "auto-detected",
        "generic-query",
        "simple-body",
        "hopsworks-prompt",
        "hopsworks-message",
        "openai",
        "simple-extras",
        "generic-question",
    ],
)
def test_chat_protocol_posts_to_authenticated_agent_gateway(
    mock_project,
    monkeypatch,
    contract,
    payload,
    expected_path,
    expected_body,
    discovered_gateway,
):
    _serve_agent(
        mock_project,
        monkeypatch,
        contract,
        namespace="lab-ns",
        agent_framework="custom",
    )
    gateway, base_url = discovered_gateway
    requests_sent = []

    def respond(prepared, **options):
        requests_sent.append((prepared, options))
        response = requests.Response()
        response.status_code = 200
        if prepared.method == "GET" and prepared.url.endswith("openapi.json"):
            response._content = (
                b'{"paths":{"/custom/v1/chat/completions/":{"post":{}}}}'
            )
        elif prepared.method == "GET":
            response.status_code = 200 if contract else 404
            response._content = json.dumps(
                {"endpoints": {"chat": "/custom/chat"}} if contract else {}
            ).encode()
        else:
            response._content = b'{"answer":"ok","metadata":{"preserved":true}}'
        return response

    monkeypatch.setattr(gateway._session, "send", respond)
    result = CliRunner().invoke(
        cli, ["agent", "query", "helpdesk", "--data", json.dumps(payload), "--json"]
    )
    assert result.exit_code == 0, (result.exception, result.output)
    assert json.loads(result.stdout) == {
        "answer": "ok",
        "metadata": {"preserved": True},
    }
    base = base_url + "/v1/lab-ns/helpdesk"
    if not contract or contract["protocol"] == "hopsworks":
        probe, _ = requests_sent[0]
        assert (probe.method, probe.url) == (
            "GET",
            base + "/.well-known/hopsworks-agent.json",
        )
    prepared, options = requests_sent[-1]
    assert (prepared.method, prepared.url) == ("POST", base + expected_path)
    assert prepared.headers["Authorization"] == "ApiKey fixture-token"
    assert options["verify"] == "/fixture/cluster-ca.pem"
    sent_body = json.loads(prepared.body) if prepared.body is not None else None
    assert sent_body == expected_body


@pytest.fixture(
    params=[
        ({}, "https://gateway.invalid:9443"),
        ({"url": "https://inference.invalid"}, "https://inference.invalid"),
    ],
    ids=["legacy_address", "advertised_address"],
)
def discovered_gateway(monkeypatch, request):
    """The agent gateway client, addressed by its host and port or by the URL Hopsworks advertises, and its base URL."""
    kwargs, expected = request.param
    platform = mock.Mock(_base_url="https://platform.invalid", _project_name="lab")
    monkeypatch.setattr(client, "_get_instance", lambda: platform)
    gateway = Client(
        "gateway.invalid",
        9443,
        "lab",
        "fixture-token",
        scheme="https",
        hostname_verification="true",
        trust_store_path="/fixture/cluster-ca.pem",
        **kwargs,
    )
    monkeypatch.setattr(client.istio, "_get_instance", lambda: gateway)
    return gateway, expected


OPENAI_STREAM = 'data: {"choices":[{"delta":{"content":"hi"}}]}\n\ndata: [DONE]\n\n'
BODY_FIELD = {"message_field_name": "q", "message_field_in": "body"}


@pytest.mark.parametrize(
    ("contract", "payload", "reply", "expected"),
    [
        (
            {"protocol": "simple", "path": "/ask", **BODY_FIELD},
            {"prompt": "hello"},
            "Accepted\r\nNext step\n",
            "Accepted\r\nNext step\n",
        ),
        (
            {"protocol": "generic", "path": "/ask", **BODY_FIELD},
            {"prompt": "hello"},
            '{"answer": "accepted"}',
            {"answer": "accepted"},
        ),
        (
            {"protocol": "openai", "path": "/ask"},
            {"prompt": "hello", "stream": True},
            OPENAI_STREAM,
            OPENAI_STREAM,
        ),
    ],
    ids=["simple", "generic", "openai"],
)
def test_query_returns_mapped_text_and_openai_event_streams(
    mock_project, monkeypatch, contract, payload, reply, expected, discovered_gateway
):
    _serve_agent(mock_project, monkeypatch, contract, namespace="demo")
    gateway, _ = discovered_gateway
    sent = []

    def respond(prepared, **options):
        sent.append(prepared)
        response = requests.Response()
        response.status_code = 200
        response._content = reply.encode()
        response._content_consumed = True
        return response

    monkeypatch.setattr(gateway._session, "send", respond)
    result = CliRunner().invoke(
        cli, ["agent", "query", "helpdesk", "--data", json.dumps(payload), "--json"]
    )
    assert result.exit_code == 0, result.output
    assert len(sent) == 1
    assert json.loads(result.stdout) == expected
