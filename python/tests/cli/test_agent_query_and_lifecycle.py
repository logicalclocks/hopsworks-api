"""CliRunner tests for `hops agent` error paths, chat discovery, logs and delete.

Deployments are real `hsml` objects; the fakes stop at the SDK calls that do HTTP and at the agent transport.
"""

from __future__ import annotations

import json
import uuid
from unittest import mock

import pytest
import requests
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_agents.eval.sdk import AgentServing
from hopsworks_agents.eval.sdk._transport import AgentServingError, Transport
from hopsworks_common import client
from hsml.deployment import Deployment
from hsml.predictor import Predictor


REPLY = {"answer": "ok"}


@pytest.fixture
def model_serving(mock_project, monkeypatch):
    monkeypatch.setattr(client, "_is_kserve_installed", lambda: True)
    return mock_project.get_model_serving.return_value


def _deployment(chat_config=None, **predictor) -> Deployment:
    deployment = Deployment(
        Predictor(
            id=19,
            name="helpdesk",
            model_server="PYTHON",
            project_namespace="desk",
            chat_config=chat_config,
            **predictor,
        )
    )
    deployment.get_state = mock.Mock(return_value=mock.Mock(status="Running"))
    return deployment


@pytest.fixture
def agent(model_serving):
    deployment = _deployment()
    model_serving.get_deployment.return_value = deployment
    return deployment


def _transport(mock_project, gets=None, post=REPLY) -> mock.Mock:
    """Serve `gets` (route to reply or exception) on GET and `post` on POST, 404 for any other route."""
    transport = mock.Mock(spec=Transport)

    def request(method, segments, **kwargs):
        if method == "GET":
            reply = (gets or {}).get(
                "/".join(segments[3:]), AgentServingError("Not Found", 404)
            )
        else:
            reply = post
        if isinstance(reply, Exception):
            raise reply
        return reply

    transport.agent_request.side_effect = request
    mock_project.get_agent_serving.return_value = AgentServing(
        "https://h", 119, transport=transport
    )
    return transport


def _post(transport: mock.Mock) -> tuple[str, dict | None]:
    call = transport.agent_request.call_args_list[-1]
    assert call.args[0] == "POST"
    return "/" + "/".join(call.args[1][3:]), call.kwargs["json"]


def _query(*args: str):
    return CliRunner().invoke(cli, ["agent", "query", "helpdesk", *args])


# region Failing SDK calls


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["list"], "get_deployments", "Could not list agents: down"),
        (["info", "helpdesk"], "get_deployment", "Agent 'helpdesk' not found: down"),
    ],
)
def test_a_failing_serving_lookup_is_reported(model_serving, args, method, message):
    getattr(model_serving, method).side_effect = RuntimeError("down")
    result = CliRunner().invoke(cli, ["agent", *args])
    assert result.exit_code == 1
    assert message in result.output


def test_a_failing_create_is_reported(model_serving, tmp_path):
    model_serving.deploy_agent.side_effect = RuntimeError("no quota")
    entry = tmp_path / "agent.py"
    entry.write_text("")
    result = CliRunner().invoke(cli, ["agent", "create", str(entry)])
    assert result.exit_code == 1
    assert "Agent create failed: no quota" in result.output


@pytest.mark.parametrize(
    ("verb", "method", "message"),
    [
        ("start", "start", "Start failed: boom"),
        ("stop", "stop", "Stop failed: boom"),
        ("delete", "delete", "Delete failed: boom"),
    ],
)
def test_a_failing_lifecycle_call_is_reported(agent, verb, method, message):
    setattr(agent, method, mock.Mock(side_effect=RuntimeError("boom")))
    extra = ["--yes"] if verb == "delete" else []
    result = CliRunner().invoke(cli, ["agent", verb, "helpdesk", *extra])
    assert result.exit_code == 1
    assert message in result.output


# endregion

# region Info


def test_info_as_json_reports_the_agent(agent):
    result = CliRunner().invoke(cli, ["agent", "info", "helpdesk", "--json"])
    assert result.exit_code == 0, result.output
    info = json.loads(result.stdout)
    assert info["name"] == "helpdesk"
    assert info["status"] == "Running"
    assert info["git_url"] is None
    assert info["git_auto_redeploy"] is False


def test_info_of_an_agent_from_a_project_file_has_no_git_rows(agent):
    result = CliRunner().invoke(cli, ["agent", "info", "helpdesk"])
    assert result.exit_code == 0, result.output
    assert "Git URL" not in result.output
    assert "Running" in result.output


@pytest.mark.parametrize(
    ("branch", "resolved", "shown"),
    [("dev", "main", "dev"), (None, "main", "main"), (None, None, "default branch")],
)
def test_info_of_a_git_agent_shows_the_branch_it_runs(
    model_serving, branch, resolved, shown
):
    model_serving.get_deployment.return_value = _deployment(
        git_url="https://git.invalid/repo.git",
        git_branch=branch,
        git_resolved_branch=resolved,
        git_auto_redeploy=True,
        git_current_commit="abc123",
    )
    result = CliRunner().invoke(cli, ["agent", "info", "helpdesk"])
    assert result.exit_code == 0, result.output
    row = next(line for line in result.output.splitlines() if "Git branch" in line)
    assert shown in row
    assert "Enabled" in result.output
    assert "abc123" in result.output


# endregion

# region Query: the request


def test_query_reads_the_body_from_a_file_and_prints_the_reply(
    agent, mock_project, tmp_path
):
    transport = _transport(mock_project)
    request = tmp_path / "request.json"
    request.write_text('{"prompt": "hello"}')
    result = _query("--file", str(request))
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == REPLY
    assert _post(transport)[0] == "/v1/chat"


def test_query_rejects_a_body_that_is_not_json(agent):
    result = _query("--data", "{not json")
    assert result.exit_code == 2
    assert "Invalid JSON" in result.output


@pytest.mark.parametrize("body", ['["hello"]', '"hello"', "42"])
def test_query_rejects_a_request_that_is_not_an_object(agent, mock_project, body):
    transport = _transport(mock_project)
    result = _query("--data", body)
    assert result.exit_code == 1
    assert "An agent chat request must be a JSON object." in result.output
    transport.agent_request.assert_not_called()


# endregion

# region Query: discovering the chat contract


@pytest.mark.parametrize(
    ("manifest", "route"),
    [
        ({"endpoints": {"chat": "/assist/turn"}}, "/assist/turn"),
        ({"protocol_version": "1", "endpoints": {}}, "/v1/chat"),
    ],
    ids=["manifest-route", "default-route"],
)
def test_a_manifest_selects_the_hopsworks_chat_route(
    agent, mock_project, manifest, route
):
    transport = _transport(mock_project, {".well-known/hopsworks-agent.json": manifest})
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 0, result.output
    path, body = _post(transport)
    assert path == route
    assert body["message"]["content"][0]["text"] == "hello"


@pytest.mark.parametrize(
    "refusal",
    [
        AgentServingError("Not Found", 404),
        AgentServingError("Method Not Allowed", 405),
        requests.exceptions.JSONDecodeError("Expecting value", "<html>", 0),
        ["not", "an", "object"],
    ],
    ids=["404", "405", "not-json", "not-an-object"],
)
def test_an_agent_without_a_readable_manifest_or_schema_gets_the_default_route(
    agent, mock_project, refusal
):
    transport = _transport(
        mock_project,
        {".well-known/hopsworks-agent.json": refusal, "openapi.json": refusal},
    )
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 0, result.output
    assert _post(transport)[0] == "/v1/chat"


def test_a_discovery_failure_other_than_not_found_fails_the_query(agent, mock_project):
    transport = _transport(
        mock_project,
        {".well-known/hopsworks-agent.json": AgentServingError("Unavailable", 503)},
    )
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 1
    assert "Query failed: Unavailable" in result.output
    assert all(c.args[0] == "GET" for c in transport.agent_request.call_args_list)


@pytest.mark.parametrize(
    ("paths", "route"),
    [
        ({"/v1/chat/completions": {"post": {}}}, "/v1/chat/completions"),
        ({"/v1/chat/completions": {"get": {}}, "/health": {"post": {}}}, "/v1/chat"),
    ],
    ids=["openai-schema", "no-chat-completions-post"],
)
def test_an_openapi_schema_decides_between_openai_and_the_default(
    agent, mock_project, paths, route
):
    transport = _transport(mock_project, {"openapi.json": {"paths": paths}})
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 0, result.output
    assert _post(transport)[0] == route


def _query_parameter(name: str) -> dict:
    return {"name": name, "in": "query", "schema": {"type": "string"}}


def _json_body(schema: dict) -> dict:
    return {"requestBody": {"content": {"application/json": {"schema": schema}}}}


QUERY_CONTRACT = {
    "paths": {
        "/query": {
            "post": {
                "parameters": [
                    _query_parameter("session_id"),
                    _query_parameter("message"),
                ]
            }
        }
    }
}
REFERENCED_BODY_CONTRACT = {
    "paths": {"/ask": {"post": _json_body({"$ref": "#/components/schemas/Ask"})}},
    "components": {
        "schemas": {
            "Ask": {
                "properties": {
                    "thread_id": {"anyOf": [{"type": "string"}, {"type": "null"}]},
                    "text": {"type": "string"},
                }
            }
        }
    },
}
REQUIRED_STRING_CONTRACT = {
    "paths": {
        "/v2/invoke": {
            "post": _json_body(
                {
                    "properties": {"q": {"type": "string"}, "k": {"type": "integer"}},
                    "required": ["q"],
                }
            )
        }
    }
}


@pytest.mark.parametrize(
    ("document", "route", "body", "query"),
    [
        (QUERY_CONTRACT, "/query", None, {"message": "hello", "session_id": "S"}),
        (REFERENCED_BODY_CONTRACT, "/ask", {"text": "hello", "thread_id": "S"}, {}),
        (REQUIRED_STRING_CONTRACT, "/v2/invoke", {"q": "hello"}, {}),
    ],
    ids=["query-string", "referenced-body", "one-required-string"],
)
def test_an_openapi_chat_route_gets_its_message_and_a_session(
    agent, mock_project, document, route, body, query
):
    transport = _transport(mock_project, {"openapi.json": document})
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 0, result.output
    call = transport.agent_request.call_args_list[-1]
    assert _post(transport)[0] == route
    assert _session_shown_as_s(call.kwargs["json"]) == body
    assert _session_shown_as_s(call.kwargs["params"]) == query


def _session_shown_as_s(values: dict | None) -> dict | None:
    """`values` with the session id, new for each request, shown as "S"."""
    if values is None:
        return None
    shown = dict(values)
    for key in ("session_id", "thread_id"):
        if key in shown:
            uuid.UUID(shown[key])
            shown[key] = "S"
    return shown


def test_an_openapi_route_that_requires_more_than_a_message_is_passed_over(
    agent, mock_project
):
    """A body without its required `k` would fail the route's own schema."""
    document = {
        "paths": {
            "/v2/invoke": {
                "post": _json_body(
                    {
                        "properties": {
                            "q": {"type": "string"},
                            "k": {"type": "integer"},
                        },
                        "required": ["q", "k"],
                    }
                )
            },
            # A route with a trailing slash is chat-style too.
            "/ask/": {
                "post": _json_body({"properties": {"inputs": {"type": "string"}}})
            },
        }
    }
    transport = _transport(mock_project, {"openapi.json": document})
    result = _query("--data", '{"inputs": "hello"}')
    assert result.exit_code == 0, result.output
    assert _post(transport) == ("/ask/", {"inputs": "hello"})


_MESSAGE_BODY = {"properties": {"message": {"type": "string"}}, "required": ["message"]}


@pytest.mark.parametrize(
    "operation",
    [
        {
            "parameters": [{**_query_parameter("message"), "required": True}],
            "requestBody": {
                "required": True,
                "content": {"application/json": {"schema": _MESSAGE_BODY}},
            },
        },
        {
            **_json_body(_MESSAGE_BODY),
            "parameters": [
                {"name": "X-Tenant", "in": "header", "required": True},
            ],
        },
        {
            "parameters": [
                {"name": "query", "in": "query", "schema": {"type": "integer"}}
            ]
        },
        {
            "requestBody": {
                "content": {
                    "application/x-www-form-urlencoded": {"schema": _MESSAGE_BODY}
                }
            }
        },
    ],
    ids=["message-in-query-and-body", "required-header", "integer-query", "form-only"],
)
def test_an_openapi_route_a_mapped_request_cannot_call_is_passed_over(
    agent, mock_project, operation
):
    document = {
        "paths": {
            "/chat": {"post": operation},
            "/ask/": {
                "post": _json_body({"properties": {"inputs": {"type": "string"}}})
            },
        }
    }
    transport = _transport(mock_project, {"openapi.json": document})
    result = _query("--data", '{"inputs": "hello"}')
    assert result.exit_code == 0, result.output
    assert _post(transport) == ("/ask/", {"inputs": "hello"})


def test_an_openapi_route_with_a_path_parameter_is_passed_over(agent, mock_project):
    """The request would go to the path's template, which names no route."""
    document = {
        "paths": {
            "/agents/{agent_id}/chat": {"post": _json_body(_MESSAGE_BODY)},
            "/ask/": {
                "post": _json_body({"properties": {"inputs": {"type": "string"}}})
            },
        }
    }
    transport = _transport(mock_project, {"openapi.json": document})
    result = _query("--data", '{"inputs": "hello"}')
    assert result.exit_code == 0, result.output
    assert _post(transport) == ("/ask/", {"inputs": "hello"})


def test_an_openapi_route_that_is_not_chat_style_gets_the_default_route(
    agent, mock_project
):
    document = {"paths": {"/run": QUERY_CONTRACT["paths"]["/query"]}}
    transport = _transport(mock_project, {"openapi.json": document})
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 0, result.output
    assert _post(transport)[0] == "/v1/chat"


# endregion

# region Query: the stored contract


def test_a_query_default_named_like_the_body_message_leaves_the_message_in_the_body(
    model_serving, mock_project
):
    model_serving.get_deployment.return_value = _deployment(
        {
            "protocol": "generic",
            "path": "/ask",
            "message_field_name": "input",
            "message_field_in": "body",
            "extra_query": {"input": "text"},
        }
    )
    transport = _transport(mock_project)
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 0, result.output
    assert _post(transport) == ("/ask", {"input": "hello"})
    assert transport.agent_request.call_args.kwargs["params"] == {"input": "text"}


def test_an_openai_request_with_its_own_messages_is_sent_as_given(
    model_serving, mock_project
):
    model_serving.get_deployment.return_value = _deployment({"protocol": "openai"})
    transport = _transport(mock_project)
    messages = [{"role": "user", "content": "hi"}]
    result = _query("--data", json.dumps({"messages": messages, "model": "m"}))
    assert result.exit_code == 0, result.output
    assert _post(transport) == (
        "/v1/chat/completions",
        {"messages": messages, "model": "m"},
    )


@pytest.mark.parametrize(
    "contract",
    [
        {"protocol": "simple", "message_field_name": "q", "message_field_in": "body"},
        {"protocol": "simple", "path": "/ask", "message_field_in": "body"},
        {"protocol": "generic", "path": "/ask", "message_field_name": "q"},
        {
            "protocol": "generic",
            "path": "/ask",
            "message_field_name": "q",
            "message_field_in": "header",
        },
    ],
    ids=["no-path", "no-field", "no-location", "bad-location"],
)
def test_an_incomplete_mapped_contract_fails_the_query(
    model_serving, mock_project, contract
):
    model_serving.get_deployment.return_value = _deployment(contract)
    transport = _transport(mock_project)
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 1
    assert "requires a path, message field name and location" in result.output
    transport.agent_request.assert_not_called()


def test_an_unsupported_contract_protocol_fails_the_query(model_serving, mock_project):
    model_serving.get_deployment.return_value = _deployment({"protocol": "grpc"})
    transport = _transport(mock_project)
    result = _query("--data", '{"prompt": "hello"}')
    assert result.exit_code == 1
    assert "Unsupported agent chat protocol 'grpc'." in result.output
    transport.agent_request.assert_not_called()


def test_a_text_answer_is_printed_as_it_came(model_serving, mock_project):
    contract = {
        "protocol": "simple",
        "path": "/ask",
        "message_field_name": "q",
        "message_field_in": "body",
    }
    model_serving.get_deployment.return_value = _deployment(contract)
    answer = "Hello,\nhow can I help?"
    _transport(
        mock_project,
        post=requests.exceptions.JSONDecodeError("Expecting value", answer, 0),
    )
    result = _query("--data", json.dumps({"prompt": "hello"}))
    assert result.exit_code == 0, result.output
    assert result.output == answer + "\n"


@pytest.mark.parametrize(
    ("contract", "body"),
    [
        ({"protocol": "hopsworks"}, {"prompt": "hello"}),
        ({"protocol": "openai"}, {"prompt": "hello"}),
        ({"protocol": "openai"}, {"prompt": "hello", "stream": False}),
    ],
    ids=["hopsworks", "openai", "openai-not-streaming"],
)
def test_a_reply_that_is_not_json_fails_a_json_contract(
    model_serving, mock_project, contract, body
):
    model_serving.get_deployment.return_value = _deployment(contract)
    _transport(
        mock_project,
        post=requests.exceptions.JSONDecodeError("Expecting value", "plain", 0),
    )
    result = _query("--data", json.dumps(body))
    assert result.exit_code == 1
    assert "Query failed: Expecting value" in result.output


# endregion

# region Logs


@pytest.fixture
def logs(agent, monkeypatch):
    for method in ("read_logs", "tail_logs", "download_logs"):
        monkeypatch.setattr(agent, method, mock.Mock(name=method))
    return agent


def test_download_creates_the_directory_and_downloads_into_it(logs, tmp_path):
    target = tmp_path / "logs" / "helpdesk"
    logs.download_logs.return_value = [str(target / "a.log")]
    result = CliRunner().invoke(
        cli, ["agent", "logs", "helpdesk", "--download", "--dir", str(target), "--json"]
    )
    assert result.exit_code == 0, result.output
    assert target.is_dir()
    logs.download_logs.assert_called_once_with(path=str(target))
    assert json.loads(result.stdout) == {"paths": [str(target / "a.log")]}


@pytest.mark.parametrize(
    ("args", "method", "message"),
    [
        (["--download"], "download_logs", "Log download failed: gone"),
        (["--follow"], "tail_logs", "Log follow failed: gone"),
        ([], "read_logs", "Log fetch failed: gone"),
    ],
)
def test_a_failing_log_read_is_reported(logs, args, method, message):
    getattr(logs, method).side_effect = RuntimeError("gone")
    result = CliRunner().invoke(cli, ["agent", "logs", "helpdesk", *args])
    assert result.exit_code == 1
    assert message in result.output


def test_follow_streams_chunks_from_now_until_interrupted(logs):
    def chunks(**kwargs):
        yield "one\n"
        yield "two\n"
        raise KeyboardInterrupt

    logs.tail_logs.side_effect = chunks
    result = CliRunner().invoke(
        cli, ["agent", "logs", "helpdesk", "-f", "--interval", "0.1"]
    )
    assert result.exit_code == 0, result.output
    assert result.output == "one\ntwo\n"
    assert logs.tail_logs.call_args.kwargs == {
        "component": "predictor",
        "interval": 0.1,
        "source": "kubernetes",
        "since": "now",
    }


def test_follow_ends_when_the_stream_ends(logs):
    logs.tail_logs.return_value = iter(["only\n"])
    result = CliRunner().invoke(
        cli, ["agent", "logs", "helpdesk", "-f", "--since", "2026-01-01T00:00:00"]
    )
    assert result.exit_code == 0, result.output
    assert result.output == "only\n"
    assert logs.tail_logs.call_args.kwargs["since"] == "2026-01-01T00:00:00"


def test_one_shot_logs_say_when_there_are_none(logs):
    logs.read_logs.return_value = ""
    result = CliRunner().invoke(cli, ["agent", "logs", "helpdesk"])
    assert result.exit_code == 0, result.output
    assert result.output == "<no logs>\n"


def test_one_shot_logs_as_json(logs):
    logs.read_logs.return_value = "line\n"
    result = CliRunner().invoke(cli, ["agent", "logs", "helpdesk", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {"component": "predictor", "logs": "line\n"}


# endregion

# region Delete


@pytest.mark.parametrize(
    ("answer", "exit_code", "deleted"), [("y\n", 0, True), ("n\n", 1, False)]
)
def test_delete_asks_for_confirmation(agent, monkeypatch, answer, exit_code, deleted):
    delete = mock.Mock()
    monkeypatch.setattr(agent, "delete", delete)
    result = CliRunner().invoke(cli, ["agent", "delete", "helpdesk"], input=answer)
    assert result.exit_code == exit_code
    assert "Delete agent 'helpdesk'?" in result.output
    assert delete.called is deleted


def test_delete_in_json_mode_does_not_ask(agent, monkeypatch):
    delete = mock.Mock()
    monkeypatch.setattr(agent, "delete", delete)
    result = CliRunner().invoke(
        cli, ["agent", "delete", "helpdesk", "--force", "--json"]
    )
    assert result.exit_code == 0, result.output
    delete.assert_called_once_with(force=True)


# endregion


def test_openapi_post_inherits_path_parameters_and_can_override_them():
    from hopsworks.cli.agent_chat import from_openapi

    message = {"name": "message", "in": "query", "schema": {"type": "string"}}
    header = {"name": "tenant", "in": "header", "required": True}
    route = {
        "parameters": [{"$ref": "#/components/parameters/message"}, header],
        "post": {},
    }
    doc = {
        "paths": {"/query": route},
        "components": {"parameters": {"message": message}},
    }
    assert from_openapi(doc) is None
    route["post"]["parameters"] = [{**header, "required": False}]
    mapping = from_openapi(doc)
    assert (
        mapping["path"],
        mapping["message_field_in"],
        mapping["message_field_name"],
    ) == ("/query", "query", "message")
