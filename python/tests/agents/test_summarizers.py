"""The shipped summarizers: what they send, and where the key comes from."""

import asyncio
import sys
import types
from unittest import mock

import pytest


def _fake_openai(monkeypatch, reply="folded", finish_reasons=("stop",)):
    """A stand-in ``openai`` module recording how the client was built and called.

    Each call stops for the next of ``finish_reasons``; the last one repeats.
    """
    calls = {"creates": []}
    reasons = list(finish_reasons)

    class AsyncOpenAI:
        def __init__(self, **kwargs):
            calls["client"] = kwargs
            self.chat = types.SimpleNamespace(
                completions=types.SimpleNamespace(create=self._create)
            )

        async def _create(self, **kwargs):
            calls["create"] = kwargs
            calls["creates"].append(kwargs)
            reason = reasons.pop(0) if len(reasons) > 1 else reasons[0]
            message = types.SimpleNamespace(content=reply)
            choice = types.SimpleNamespace(message=message, finish_reason=reason)
            return types.SimpleNamespace(choices=[choice])

    module = types.ModuleType("openai")
    module.AsyncOpenAI = AsyncOpenAI
    monkeypatch.setitem(sys.modules, "openai", module)
    return calls


TURNS = [
    {"role": "user", "content": "I live in Oslo"},
    {"role": "assistant", "content": "Noted."},
]


class TestOpenAISummarizer:
    def test_sends_the_prompt_and_returns_the_reply(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import (
            SYSTEM_PROMPT,
            openai_summarizer,
        )

        calls = _fake_openai(monkeypatch)
        monkeypatch.setenv("OPENAI_API_KEY", "sk-env")
        summarize = openai_summarizer()

        assert asyncio.run(summarize("older summary", TURNS)) == "folded"
        assert calls["client"] == {"api_key": "sk-env"}
        create = calls["create"]
        assert create["model"] == "gpt-6-luna"
        # a reasoning model rejects max_tokens with a 400, and its reasoning would
        # spend the budget a summary needs; in extra_body, as openai before 1.45
        # refuses max_completion_tokens and before 1.58 reasoning_effort
        assert create["extra_body"] == {
            "max_completion_tokens": 1024,
            "reasoning_effort": "none",
        }
        assert "max_tokens" not in create
        assert "max_completion_tokens" not in create
        assert create["messages"][0] == {"role": "system", "content": SYSTEM_PROMPT}
        user = create["messages"][1]["content"]
        assert "older summary" in user and "user: I live in Oslo" in user

    def test_first_summary_is_marked_as_such(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        calls = _fake_openai(monkeypatch)
        asyncio.run(openai_summarizer(api_key="k")(None, TURNS))
        assert "first summary" in calls["create"]["messages"][1]["content"]

    def test_custom_endpoint_and_client_options(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        calls = _fake_openai(monkeypatch)
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        summarize = openai_summarizer(
            "llama-3.1-8b",
            base_url="http://vllm:8000/v1",
            api_key="none",
            default_headers={"X-Team": "ml"},
        )
        asyncio.run(summarize(None, TURNS))
        assert calls["client"] == {
            "base_url": "http://vllm:8000/v1",
            "api_key": "none",
            "default_headers": {"X-Team": "ml"},
        }
        assert calls["create"]["model"] == "llama-3.1-8b"
        assert calls["create"]["extra_body"] == {"max_tokens": 1024}

    def test_sol_and_astra_reason_at_low_as_they_reject_none(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        for model in ("gpt-6.2-sol", "gpt-6.2-astra"):
            calls = _fake_openai(monkeypatch)
            monkeypatch.setenv("OPENAI_API_KEY", "sk-env")
            asyncio.run(openai_summarizer(model)(None, TURNS))
            assert calls["create"]["extra_body"]["reasoning_effort"] == "low"

    def test_a_cut_off_summary_is_asked_again_with_double_the_budget(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        calls = _fake_openai(monkeypatch, finish_reasons=("length", "stop"))
        monkeypatch.setenv("OPENAI_API_KEY", "sk-env")
        assert asyncio.run(openai_summarizer()(None, TURNS)) == "folded"
        limits = [c["extra_body"]["max_completion_tokens"] for c in calls["creates"]]
        assert limits == [1024, 2048]

    def test_a_vllm_summary_doubles_max_tokens(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        calls = _fake_openai(monkeypatch, finish_reasons=("length", "stop"))
        summarize = openai_summarizer(
            "llama-3.1-8b", base_url="http://vllm:8000/v1", api_key="k"
        )
        asyncio.run(summarize(None, TURNS))
        limits = [c["extra_body"]["max_tokens"] for c in calls["creates"]]
        assert limits == [1024, 2048]

    def test_a_summary_still_cut_off_at_four_times_the_budget_fails(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        calls = _fake_openai(
            monkeypatch, reply="half a sum", finish_reasons=("length",)
        )
        monkeypatch.setenv("OPENAI_API_KEY", "sk-env")
        with pytest.raises(RuntimeError, match="ran out of output tokens at 4096"):
            asyncio.run(openai_summarizer()(None, TURNS))
        limits = [c["extra_body"]["max_completion_tokens"] for c in calls["creates"]]
        assert limits == [1024, 2048, 4096]

    def test_without_a_key_the_sdk_resolves_it(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        calls = _fake_openai(monkeypatch)
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        monkeypatch.delenv("OPENAI_API_KEY_SECRET_NAME", raising=False)
        asyncio.run(openai_summarizer()(None, TURNS))
        assert "api_key" not in calls["client"]

    def test_key_comes_from_a_hopsworks_secret(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        calls = _fake_openai(monkeypatch)
        monkeypatch.delenv("OPENAI_API_KEY", raising=False)
        secrets = mock.MagicMock()
        secrets.get.return_value = "sk-secret"
        hopsworks = types.ModuleType("hopsworks")
        hopsworks.get_secrets_api = lambda: secrets
        monkeypatch.setitem(sys.modules, "hopsworks", hopsworks)

        asyncio.run(openai_summarizer(api_key_secret="openai-key")(None, TURNS))
        secrets.get.assert_called_once_with("openai-key")
        assert calls["client"] == {"api_key": "sk-secret"}

    def test_empty_reply_is_empty_not_none(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        _fake_openai(monkeypatch, reply=None)
        assert asyncio.run(openai_summarizer(api_key="k")(None, TURNS)) == ""

    def test_missing_sdk_is_named(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import openai_summarizer

        monkeypatch.setitem(sys.modules, "openai", None)
        with pytest.raises(ImportError, match="pip install openai"):
            openai_summarizer()


class TestAnthropicSummarizer:
    def test_key_resolution_prefers_explicit_then_env(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import anthropic_summarizer

        built = {}

        class AsyncAnthropic:
            def __init__(self, **kwargs):
                built.update(kwargs)
                self.messages = types.SimpleNamespace(create=self._create)

            async def _create(self, **kwargs):
                built["create"] = kwargs
                return types.SimpleNamespace(
                    content=[types.SimpleNamespace(type="text", text=" ok ")]
                )

        module = types.ModuleType("anthropic")
        module.AsyncAnthropic = AsyncAnthropic
        monkeypatch.setitem(sys.modules, "anthropic", module)
        monkeypatch.setenv("ANTHROPIC_API_KEY", "env-key")

        assert (
            asyncio.run(anthropic_summarizer(api_key="explicit")(None, TURNS)) == "ok"
        )
        assert built["api_key"] == "explicit"
        assert built["create"]["messages"][0]["role"] == "user"

        asyncio.run(anthropic_summarizer()(None, TURNS))
        assert built["api_key"] == "env-key"


def test_both_summarizers_are_exported():
    import hopsworks_agents.protocol as protocol

    assert callable(protocol.openai_summarizer)
    assert callable(protocol.anthropic_summarizer)


class TestHopsworksSummarizer:
    """Resolved once; the gateway's key replaces the SDK's; the model is discovered."""

    def _fake_openai(self, monkeypatch, models=("llama-3.1-8b",)):
        calls = _fake_openai(monkeypatch)
        AsyncOpenAI = sys.modules["openai"].AsyncOpenAI

        async def list_models():
            return types.SimpleNamespace(
                data=[types.SimpleNamespace(id=m) for m in models]
            )

        original_init = AsyncOpenAI.__init__

        def init(self, **kwargs):
            original_init(self, **kwargs)
            self.models = types.SimpleNamespace(list=list_models)

        monkeypatch.setattr(AsyncOpenAI, "__init__", init)
        httpx = types.ModuleType("httpx")
        httpx.AsyncClient = lambda **kw: ("httpx", kw)
        monkeypatch.setitem(sys.modules, "httpx", httpx)
        return calls

    def _resolved(self, monkeypatch, verify=False):
        import hopsworks_agents.protocol.summarizers as mod

        seen = []

        def resolve(deployment):
            seen.append(deployment)
            return "https://gw/v1/g1/my-llm/v1", "serving-key", verify

        monkeypatch.setattr(mod, "_resolve_hopsworks_deployment", resolve)
        return seen

    def test_goes_through_the_gateway_with_its_key_and_the_served_model(
        self, monkeypatch
    ):
        from hopsworks_agents.protocol.summarizers import hopsworks_summarizer

        calls = self._fake_openai(monkeypatch)
        seen = self._resolved(monkeypatch)
        summarize = hopsworks_summarizer("my-llm")

        assert asyncio.run(summarize(None, TURNS)) == "folded"
        assert asyncio.run(summarize("s", TURNS)) == "folded"
        assert seen == ["my-llm"]  # resolved once
        assert calls["client"] == {
            "base_url": "https://gw/v1/g1/my-llm/v1",
            "api_key": "hopsworks",
            "default_headers": {"Authorization": "ApiKey serving-key"},
            "http_client": ("httpx", {"verify": False}),
        }
        assert calls["create"]["model"] == "llama-3.1-8b"

    def test_an_explicit_model_skips_discovery(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import hopsworks_summarizer

        calls = self._fake_openai(monkeypatch, models=())
        self._resolved(monkeypatch)
        asyncio.run(hopsworks_summarizer("my-llm", "mistral-7b")(None, TURNS))
        assert calls["create"]["model"] == "mistral-7b"

    def test_no_models_listed_is_an_error(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import hopsworks_summarizer

        self._fake_openai(monkeypatch, models=())
        self._resolved(monkeypatch)
        with pytest.raises(ValueError, match="pass model="):
            asyncio.run(hopsworks_summarizer("my-llm")(None, TURNS))

    def test_extra_headers_and_client_options_are_kept(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import hopsworks_summarizer

        calls = self._fake_openai(monkeypatch)
        self._resolved(monkeypatch, verify="/certs/ca.pem")
        summarize = hopsworks_summarizer(
            "my-llm", default_headers={"X-Team": "ml"}, timeout=30
        )
        asyncio.run(summarize(None, TURNS))
        assert calls["client"]["default_headers"] == {
            "Authorization": "ApiKey serving-key",
            "X-Team": "ml",
        }
        assert calls["client"]["timeout"] == 30
        assert calls["client"]["http_client"] == ("httpx", {"verify": "/certs/ca.pem"})

    def test_resolution_reads_the_serving_api_and_the_gateway_client(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import (
            _resolve_hopsworks_deployment,
        )

        deployment = mock.MagicMock(name="deployment")
        deployment.name = "my-llm"
        deployment.get_openai_url.return_value = "https://gw/v1/g1/my-llm/v1"
        serving = mock.MagicMock()
        serving.get_deployment.side_effect = lambda n: (
            deployment if n == "my-llm" else None
        )
        hopsworks = types.ModuleType("hopsworks")
        hopsworks.login = lambda: types.SimpleNamespace(
            get_model_serving=lambda: serving
        )
        monkeypatch.setitem(sys.modules, "hopsworks", hopsworks)
        from hopsworks_common.client import istio

        gateway = types.SimpleNamespace(
            _auth=types.SimpleNamespace(_token="serving-key"), _verify=False
        )
        monkeypatch.setattr(istio, "_get_instance", lambda: gateway)

        assert _resolve_hopsworks_deployment("my-llm") == (
            "https://gw/v1/g1/my-llm/v1",
            "serving-key",
            False,
        )
        # a Deployment object is used as is
        assert _resolve_hopsworks_deployment(deployment)[0].endswith("/v1")
        with pytest.raises(ValueError, match="No deployment named"):
            _resolve_hopsworks_deployment("other")
        deployment.get_openai_url.return_value = None
        with pytest.raises(ValueError, match="no OpenAI-compatible endpoint"):
            _resolve_hopsworks_deployment("my-llm")


class TestGatewaySummarizer:
    """The workload's own model on the project's LLM gateway, with the workload's key."""

    def _resolved(self, monkeypatch, served="default", family="openai/gpt-6-luna"):
        import hopsworks_agents.protocol.summarizers as mod

        seen = []

        def resolve(model):
            seen.append(model)
            return "http://gateway/v1", "serving-key", model or served, family, True

        monkeypatch.setattr(mod, "_resolve_gateway", resolve)
        httpx = types.ModuleType("httpx")
        httpx.AsyncClient = lambda **kw: ("httpx", kw)
        monkeypatch.setitem(sys.modules, "httpx", httpx)
        return seen

    def test_calls_the_gateway_with_the_workloads_key_and_model(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import gateway_summarizer

        calls = _fake_openai(monkeypatch)
        seen = self._resolved(monkeypatch)
        summarize = gateway_summarizer()

        assert asyncio.run(summarize(None, TURNS)) == "folded"
        assert asyncio.run(summarize("s", TURNS)) == "folded"
        assert seen == [None]  # resolved once
        assert calls["client"] == {
            "base_url": "http://gateway/v1",
            "api_key": "hopsworks",
            "default_headers": {"Authorization": "ApiKey serving-key"},
            "http_client": ("httpx", {"verify": True}),
            "timeout": 60.0,
            "max_retries": 1,
        }
        assert calls["create"]["model"] == "default"

    def test_the_model_is_resolved_again_after_the_gateway_refuses_it(
        self, monkeypatch
    ):
        from hopsworks_agents.protocol.summarizers import gateway_summarizer

        _fake_openai(monkeypatch)
        fake = sys.modules["openai"]
        seen = self._resolved(monkeypatch)
        create = fake.AsyncOpenAI._create
        failures = [400, 503]

        class Refused(Exception):
            def __init__(self, status_code):
                self.status_code = status_code

        async def refusing(self, **kwargs):
            if failures:
                raise Refused(failures.pop(0))
            return await create(self, **kwargs)

        monkeypatch.setattr(fake.AsyncOpenAI, "_create", refusing)
        summarize = gateway_summarizer()

        with pytest.raises(Refused):
            asyncio.run(summarize(None, TURNS))
        assert seen == [None]
        # A bad request has the next summary resolve the model again.
        with pytest.raises(Refused):
            asyncio.run(summarize(None, TURNS))
        assert seen == [None, None]
        # A failure of the gateway itself keeps what was resolved.
        assert asyncio.run(summarize(None, TURNS)) == "folded"
        assert seen == [None, None]

    def test_the_default_model_gets_the_parameters_of_the_model_it_stands_for(
        self, monkeypatch
    ):
        from hopsworks_agents.protocol.summarizers import gateway_summarizer

        calls = _fake_openai(monkeypatch)
        self._resolved(monkeypatch)
        asyncio.run(gateway_summarizer()(None, TURNS))
        # gpt-6 rejects max_tokens, and would spend the budget reasoning.
        assert calls["create"]["extra_body"] == {
            "max_completion_tokens": 1024,
            "reasoning_effort": "none",
        }

    def test_a_model_served_in_the_project_keeps_max_tokens(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import gateway_summarizer

        calls = _fake_openai(monkeypatch)
        self._resolved(monkeypatch, served="llama31", family="llama31")
        asyncio.run(gateway_summarizer()(None, TURNS))
        assert calls["create"]["model"] == "llama31"
        assert calls["create"]["extra_body"] == {"max_tokens": 1024}

    def test_a_named_model_and_client_options_are_kept(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import gateway_summarizer

        calls = _fake_openai(monkeypatch)
        seen = self._resolved(monkeypatch, family="openai/gpt-6.1-terra")
        summarize = gateway_summarizer(
            "openai/gpt-6.1-terra", default_headers={"X-Team": "ml"}, timeout=30
        )
        asyncio.run(summarize(None, TURNS))
        assert seen == ["openai/gpt-6.1-terra"]
        assert calls["create"]["model"] == "openai/gpt-6.1-terra"
        assert calls["client"]["default_headers"] == {
            "Authorization": "ApiKey serving-key",
            "X-Team": "ml",
        }
        assert calls["client"]["timeout"] == 30

    def test_resolution_reads_the_workloads_llm_and_the_projects_default(
        self, monkeypatch
    ):
        from hopsworks_agents.protocol.summarizers import _resolve_gateway

        workload = types.SimpleNamespace(base_url="http://gateway/v1", api_key="k")
        serving = mock.MagicMock()
        serving.get_workload_llm_client.return_value = (workload, "default")
        serving.get_llm_models.return_value = {
            "default_model": {"source": "EXTERNAL", "id": "openai/gpt-6-luna"}
        }
        hopsworks = types.ModuleType("hopsworks")
        hopsworks.login = lambda: types.SimpleNamespace(
            get_model_serving=lambda: serving
        )
        monkeypatch.setitem(sys.modules, "hopsworks", hopsworks)
        from hopsworks_common import client

        monkeypatch.setattr(
            client, "_get_instance", lambda: types.SimpleNamespace(_verify=False)
        )

        assert _resolve_gateway(None) == (
            "http://gateway/v1",
            "k",
            "default",
            "openai/gpt-6-luna",
            False,
        )
        # A named model is its own family, and the project's default is not looked up.
        serving.get_llm_models.reset_mock()
        assert _resolve_gateway("llama31")[2:4] == ("llama31", "llama31")
        serving.get_llm_models.assert_not_called()

    def test_missing_sdk_is_named(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import gateway_summarizer

        monkeypatch.setitem(sys.modules, "openai", None)
        with pytest.raises(ImportError, match="pip install openai"):
            gateway_summarizer()


def test_the_gateway_summarizer_is_exported():
    import hopsworks_agents.protocol as protocol

    assert callable(protocol.gateway_summarizer)


def test_all_three_summarizers_are_exported():
    import hopsworks_agents.protocol as protocol

    assert callable(protocol.hopsworks_summarizer)


def _fake_claude_code(monkeypatch, reply="folded", error=None):
    """A stand-in ``claude_agent_sdk`` recording the options and the prompt of a run."""
    calls = {}

    class ClaudeAgentOptions:
        def __init__(self, **kwargs):
            calls["options"] = kwargs

    class TextBlock:
        def __init__(self, text):
            self.text = text

    class AssistantMessage:
        def __init__(self, content, error=None):
            self.content = content
            self.error = error

    class ResultMessage:
        def __init__(self, result, is_error=False):
            self.result = result
            self.is_error = is_error

    async def query(prompt, options):
        calls["prompt"] = prompt
        if error:
            yield AssistantMessage([TextBlock(error)], error="authentication_failed")
            raise Exception("Claude Code returned an error result: success")
        yield AssistantMessage([TextBlock(reply)])
        yield ResultMessage(reply)

    module = types.ModuleType("claude_agent_sdk")
    module.ClaudeAgentOptions = ClaudeAgentOptions
    module.TextBlock = TextBlock
    module.AssistantMessage = AssistantMessage
    module.ResultMessage = ResultMessage
    module.query = query
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", module)
    return calls


class TestClaudeAgentsSummarizer:
    def test_one_claude_code_session_with_no_tools_and_the_same_prompt(
        self, monkeypatch
    ):
        from hopsworks_agents.protocol.summarizers import (
            SYSTEM_PROMPT,
            claude_agents_summarizer,
        )

        calls = _fake_claude_code(monkeypatch)
        assert asyncio.run(claude_agents_summarizer()(None, TURNS)) == "folded"
        options = calls["options"]
        # the alias, so the bundled Claude Code resolves its own current Haiku
        assert options["model"] == "haiku"
        assert options["tools"] == [] and options["setting_sources"] == []
        assert options["max_turns"] == 1
        assert options["system_prompt"] == SYSTEM_PROMPT
        assert "effort" not in options
        assert "user: I live in Oslo" in calls["prompt"]

    def test_effort_and_model_are_passed_when_given(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import claude_agents_summarizer

        calls = _fake_claude_code(monkeypatch)
        asyncio.run(claude_agents_summarizer("sonnet", effort="low")(None, TURNS))
        assert calls["options"]["model"] == "sonnet"
        assert calls["options"]["effort"] == "low"

    def test_a_run_that_cannot_reach_the_model_raises_claude_codes_reason(
        self, monkeypatch
    ):
        # the SDK's own line names the result's subtype ("success"); the cause is
        # the synthetic assistant message before it
        from hopsworks_agents.protocol.summarizers import claude_agents_summarizer

        _fake_claude_code(
            monkeypatch, error="API Error: 401 OAuth access token is invalid."
        )
        with pytest.raises(RuntimeError, match="401 OAuth access token is invalid"):
            asyncio.run(claude_agents_summarizer()(None, TURNS))

    def test_missing_sdk_is_named(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import claude_agents_summarizer

        monkeypatch.setitem(sys.modules, "claude_agent_sdk", None)
        with pytest.raises(ImportError, match="claude-agent-sdk"):
            claude_agents_summarizer()


class TestAnthropicSummarizerOnAClaudeCodeLogin:
    """A deployment on the login the user connected has no key, and must still fold.

    And it must never put the login on the API client: Claude Code alone honours it.
    """

    def _no_anthropic_client(self, monkeypatch):
        class AsyncAnthropic:
            def __init__(self, **kwargs):
                raise AssertionError("the Anthropic client was built")

        module = types.ModuleType("anthropic")
        module.AsyncAnthropic = AsyncAnthropic
        monkeypatch.setitem(sys.modules, "anthropic", module)

    def test_with_only_the_login_it_summarizes_through_claude_code(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import anthropic_summarizer

        self._no_anthropic_client(monkeypatch)
        calls = _fake_claude_code(monkeypatch)
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        monkeypatch.delenv("ANTHROPIC_API_KEY_SECRET_NAME", raising=False)
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "sk-ant-oat01-x")

        summarize = anthropic_summarizer()
        assert asyncio.run(summarize("older", TURNS)) == "folded"
        # the default model id becomes the alias the login's Claude Code resolves
        assert calls["options"]["model"] == "haiku"
        assert "older" in calls["prompt"]
        # decided once: the second fold goes the same way
        assert asyncio.run(summarize("newer", TURNS)) == "folded"

    def test_an_explicit_model_is_kept_on_the_login(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import anthropic_summarizer

        self._no_anthropic_client(monkeypatch)
        calls = _fake_claude_code(monkeypatch)
        monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "sk-ant-oat01-x")
        asyncio.run(anthropic_summarizer(model="claude-sonnet-5")(None, TURNS))
        assert calls["options"]["model"] == "claude-sonnet-5"

    def test_a_key_still_wins_over_the_login(self, monkeypatch):
        from hopsworks_agents.protocol.summarizers import anthropic_summarizer

        built = {}

        class AsyncAnthropic:
            def __init__(self, **kwargs):
                built.update(kwargs)
                self.messages = types.SimpleNamespace(create=self._create)

            async def _create(self, **kwargs):
                return types.SimpleNamespace(
                    content=[types.SimpleNamespace(type="text", text="api")]
                )

        module = types.ModuleType("anthropic")
        module.AsyncAnthropic = AsyncAnthropic
        monkeypatch.setitem(sys.modules, "anthropic", module)
        calls = _fake_claude_code(monkeypatch)
        monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-env")
        monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "sk-ant-oat01-x")
        assert asyncio.run(anthropic_summarizer()(None, TURNS)) == "api"
        assert built["api_key"] == "sk-env"
        assert "prompt" not in calls


def _fake_anthropic(monkeypatch, text=" folded ", stop_reasons=("end_turn",)):
    """A stand-in ``anthropic`` module recording the requests it was sent.

    ``sent`` holds the last request and ``sent["all"]`` every one. Each call stops for
    the next of ``stop_reasons``; the last one repeats.
    """
    sent = {"all": []}
    reasons = list(stop_reasons)

    class AsyncAnthropic:
        def __init__(self, **kwargs):
            self.messages = types.SimpleNamespace(create=self._create)

        async def _create(self, **kwargs):
            sent.update(kwargs)
            sent["all"].append(kwargs)
            reason = reasons.pop(0) if len(reasons) > 1 else reasons[0]
            block = types.SimpleNamespace(type="text", text=text)
            return types.SimpleNamespace(content=[block], stop_reason=reason)

    module = types.ModuleType("anthropic")
    module.AsyncAnthropic = AsyncAnthropic
    monkeypatch.setitem(sys.modules, "anthropic", module)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-env")
    return sent


def test_the_anthropic_request_suits_the_default_haiku(monkeypatch):
    # Haiku 5.5 answers sampling parameters, extended thinking and a prefilled
    # assistant turn with a 400, so the request carries none of them. It thinks
    # by default within max_tokens, so it is asked for low effort.
    from hopsworks_agents.protocol.summarizers import (
        SYSTEM_PROMPT,
        anthropic_summarizer,
    )

    sent = _fake_anthropic(monkeypatch)

    assert asyncio.run(anthropic_summarizer()(None, TURNS)) == "folded"
    assert sent["model"] == "claude-haiku-5-5"
    assert sent["max_tokens"] == 1024
    assert sent["system"] == SYSTEM_PROMPT
    assert [m["role"] for m in sent["messages"]] == ["user"]
    # in extra_body: the SDK takes output_config as an argument only from 0.77
    assert sent["extra_body"] == {"output_config": {"effort": "low"}}
    assert not {"temperature", "top_p", "top_k", "thinking", "output_config"} & set(
        sent
    )


def test_a_claude_that_thinks_only_when_asked_gets_no_effort(monkeypatch):
    from hopsworks_agents.protocol.summarizers import anthropic_summarizer

    sent = _fake_anthropic(monkeypatch)

    asyncio.run(anthropic_summarizer("claude-haiku-4-5")(None, TURNS))
    assert sent["extra_body"] is None


def test_a_cut_off_anthropic_summary_is_asked_again_with_double_the_budget(
    monkeypatch,
):
    from hopsworks_agents.protocol.summarizers import anthropic_summarizer

    sent = _fake_anthropic(monkeypatch, stop_reasons=("max_tokens", "end_turn"))

    assert asyncio.run(anthropic_summarizer()(None, TURNS)) == "folded"
    assert [r["max_tokens"] for r in sent["all"]] == [1024, 2048]


def test_an_anthropic_summary_still_cut_off_at_four_times_the_budget_fails(
    monkeypatch,
):
    from hopsworks_agents.protocol.summarizers import anthropic_summarizer

    sent = _fake_anthropic(monkeypatch, text="half a sum", stop_reasons=("max_tokens",))

    with pytest.raises(RuntimeError, match="ran out of output tokens at 4096"):
        asyncio.run(anthropic_summarizer()(None, TURNS))
    assert [r["max_tokens"] for r in sent["all"]] == [1024, 2048, 4096]


def test_the_claude_code_summarizer_is_exported():
    import hopsworks_agents.protocol as protocol

    assert callable(protocol.claude_agents_summarizer)
