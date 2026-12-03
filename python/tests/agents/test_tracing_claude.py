import sys
import types

import pytest
from hopsworks_agents.protocol import tracing


async def _original_query(**kwargs):
    yield "untraced"


async def _traced_query(**kwargs):
    yield "traced"


@pytest.fixture
def fake_claude(monkeypatch):
    """A Claude Agent SDK and an instrumentor that swaps the module attribute, as the real one does."""
    sdk = types.ModuleType("claude_agent_sdk")
    sdk.query = _original_query
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", sdk)

    class ClaudeAgentSDKInstrumentor:
        def instrument(self, tracer_provider=None):
            sdk.query = _traced_query

    instrumentor = types.ModuleType("openinference.instrumentation.claude_agent_sdk")
    instrumentor.ClaudeAgentSDKInstrumentor = ClaudeAgentSDKInstrumentor
    monkeypatch.setitem(
        sys.modules, "openinference.instrumentation.claude_agent_sdk", instrumentor
    )
    return sdk


def _agent_module(monkeypatch, name, **attrs):
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    monkeypatch.setitem(sys.modules, name, module)
    return module


class TestClaudeQueryImportedEarly:
    def test_a_query_imported_before_the_app_is_traced(self, fake_claude, monkeypatch):
        # `from claude_agent_sdk import query` at the top of the agent's module,
        # before AgentApp(...) instruments: the bug left this name untraced.
        agent = _agent_module(monkeypatch, "my_agent", query=_original_query)
        aliased = _agent_module(monkeypatch, "other_agent", run=_original_query)

        assert tracing._instrument(tracing.FRAMEWORK_CLAUDE_AGENTS, None) is True

        assert fake_claude.query is _traced_query
        assert agent.query is _traced_query
        assert aliased.run is _traced_query

    def test_other_names_are_left_alone(self, fake_claude, monkeypatch):
        def unrelated():
            pass

        agent = _agent_module(monkeypatch, "my_agent", helper=unrelated)

        tracing._instrument(tracing.FRAMEWORK_CLAUDE_AGENTS, None)

        assert agent.helper is unrelated

    def test_nothing_is_rebound_when_the_instrumentor_changed_nothing(self):
        assert tracing._rebind_early_imports(_original_query, _original_query) == 0
