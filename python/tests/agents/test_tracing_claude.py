import importlib.abc
import importlib.machinery
import importlib.util
import sys
import types

import pytest
from hopsworks_agents.protocol import tracing


class _Wrapper:
    """Stands in for wrapt's FunctionWrapper: callable, and keeps what it wraps."""

    def __init__(self, wrapped):
        self.__wrapped__ = wrapped

    def __call__(self, *args, **kwargs):
        return self.__wrapped__(*args, **kwargs)


@pytest.fixture
def fake_claude(monkeypatch):
    """A Claude Agent SDK and an instrumentor that behaves like the real one.

    It is a singleton, swaps the module attribute for a wrapper that keeps the original, does nothing when instrumented twice, and restores the attribute on uninstrument.
    Every test gets functions of its own, so a rebinding in one test cannot make another pass.
    """

    async def query(**kwargs):
        yield "untraced"

    sdk = types.ModuleType("claude_agent_sdk")
    sdk.query = query
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", sdk)

    class ClaudeAgentSDKInstrumentor:
        _instance = None

        def __new__(cls):
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._on = False
            return cls._instance

        def instrument(self, tracer_provider=None):
            if not self._on:
                self._on = True
                sdk.query = _Wrapper(sdk.query)

        def uninstrument(self):
            if self._on:
                self._on = False
                self._uninstrument()

        def _uninstrument(self, **kwargs):
            sdk.query = sdk.query.__wrapped__

    instrumentor = types.ModuleType("openinference.instrumentation.claude_agent_sdk")
    instrumentor.ClaudeAgentSDKInstrumentor = ClaudeAgentSDKInstrumentor
    monkeypatch.setitem(
        sys.modules, "openinference.instrumentation.claude_agent_sdk", instrumentor
    )
    sdk.instrumentor = ClaudeAgentSDKInstrumentor
    return sdk


def _agent_module(monkeypatch, name, **attrs):
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    monkeypatch.setitem(sys.modules, name, module)
    return module


def _instrument():
    return tracing._instrument(tracing.FRAMEWORK_CLAUDE_AGENTS, None)


class TestClaudeQueryImportedEarly:
    def test_a_query_imported_before_the_app_is_traced(self, fake_claude, monkeypatch):
        # `from claude_agent_sdk import query` at the top of the agent's module,
        # before AgentApp(...) instruments: the bug left this name untraced.
        original = fake_claude.query
        agent = _agent_module(monkeypatch, "my_agent", query=original)
        aliased = _agent_module(monkeypatch, "other_agent", run=original)

        assert _instrument() is True

        assert isinstance(fake_claude.query, _Wrapper)
        assert agent.query is fake_claude.query
        assert aliased.run is fake_claude.query

    def test_other_names_are_left_alone(self, fake_claude, monkeypatch):
        def unrelated():
            pass

        agent = _agent_module(monkeypatch, "my_agent", helper=unrelated)

        _instrument()

        assert agent.helper is unrelated

    def test_an_instrumentation_active_before_setup_still_rebinds(
        self, fake_claude, monkeypatch
    ):
        original = fake_claude.query
        agent = _agent_module(monkeypatch, "my_agent", query=original)
        fake_claude.instrumentor().instrument()

        _instrument()

        assert agent.query is fake_claude.query
        assert agent.query is not original

    def test_uninstrument_restores_the_rebound_names(self, fake_claude, monkeypatch):
        original = fake_claude.query
        agent = _agent_module(monkeypatch, "my_agent", query=original)
        moved = _agent_module(monkeypatch, "moved_agent", query=original)
        _instrument()

        def own():
            pass

        moved.query = own
        fake_claude.instrumentor().uninstrument()

        assert fake_claude.query is original
        assert agent.query is original
        # A name the agent pointed elsewhere after setup is not taken back.
        assert moved.query is own
        assert "_uninstrument" not in vars(fake_claude.instrumentor())

    def test_a_lazily_loaded_module_is_not_executed(self, fake_claude, monkeypatch):
        executed = []

        class _Loader(importlib.abc.Loader):
            def create_module(self, spec):
                return None

            def exec_module(self, module):
                executed.append(module.__name__)
                raise RuntimeError("a deferred dependency failed to load")

        spec = importlib.machinery.ModuleSpec(
            "deferred_dependency", importlib.util.LazyLoader(_Loader())
        )
        lazy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(lazy)
        monkeypatch.setitem(sys.modules, "deferred_dependency", lazy)
        agent = _agent_module(monkeypatch, "my_agent", query=fake_claude.query)

        assert _instrument() is True

        assert executed == []
        assert agent.query is fake_claude.query

    def test_nothing_is_rebound_when_the_instrumentor_changed_nothing(self):
        def query():
            pass

        assert tracing._rebind_early_imports(query, query) == []
