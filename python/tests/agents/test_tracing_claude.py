import importlib
import importlib.abc
import importlib.machinery
import importlib.util
import os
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
                cls._instance.provider = None
            return cls._instance

        @property
        def is_instrumented_by_opentelemetry(self):
            return self._on

        def instrument(self, tracer_provider=None, config=None):
            # Like BaseInstrumentor: a second call keeps the first provider.
            if not self._on:
                self._on = True
                self.provider = tracer_provider
                # Like OpenInference: the config lives on the tracer it builds,
                # a default one when none is passed.
                self._tracer = types.SimpleNamespace(
                    _self_config=config if config is not None else DEFAULT_CONFIG
                )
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


def _installed(name):
    """Import ``name``, skipping the case when it is missing.

    The CI job that installs the Claude extra sets `HOPSWORKS_REQUIRE_CLAUDE_SDK`, and there a missing package fails the case instead.
    """
    if os.environ.get("HOPSWORKS_REQUIRE_CLAUDE_SDK"):
        return importlib.import_module(name)
    return pytest.importorskip(name)


HOPSWORKS_PROVIDER = object()
DEFAULT_CONFIG = object()


def _instrument():
    return tracing._instrument(tracing.FRAMEWORK_CLAUDE_AGENTS, HOPSWORKS_PROVIDER)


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

    def test_an_earlier_instrumentation_is_moved_to_the_deployments_provider(
        self, fake_claude, monkeypatch
    ):
        # The agent (or a library) instrumented with a provider of its own first:
        # a second instrument() would keep it, and the model calls and tokens would
        # never reach the deployment's exporter.
        original = fake_claude.query
        early = _agent_module(monkeypatch, "my_agent", query=original)
        fake_claude.instrumentor().instrument(tracer_provider="the agent's own")
        earlier_wrapper = fake_claude.query
        late = _agent_module(monkeypatch, "late_agent", query=earlier_wrapper)

        _instrument()

        assert fake_claude.instrumentor().provider is HOPSWORKS_PROVIDER
        assert fake_claude.query is not earlier_wrapper
        assert fake_claude.query.__wrapped__ is original
        assert early.query is fake_claude.query
        assert late.query is fake_claude.query

    def test_setting_up_twice_keeps_one_wrapper(self, fake_claude, monkeypatch):
        original = fake_claude.query
        agent = _agent_module(monkeypatch, "my_agent", query=original)
        _instrument()

        _instrument()

        assert agent.query is fake_claude.query
        assert fake_claude.query.__wrapped__ is original
        fake_claude.instrumentor().uninstrument()
        assert agent.query is original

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

    def test_an_unloaded_modules_state_is_released(self, fake_claude, monkeypatch):
        import gc
        import weakref

        class State:
            pass

        agent = _agent_module(
            monkeypatch, "my_agent", query=fake_claude.query, state=State()
        )
        _instrument()
        released = weakref.ref(agent.state)
        # Not monkeypatch.delitem, which keeps the module to put it back.
        sys.modules.pop("my_agent")
        del agent
        gc.collect()

        assert released() is None
        fake_claude.instrumentor().uninstrument()

    def test_an_earlier_instrumentations_config_is_kept(self, fake_claude):
        # hide_inputs and the like: taking over the instrumentation must not export
        # what the agent chose to redact.
        config = object()
        fake_claude.instrumentor().instrument(tracer_provider=object(), config=config)

        _instrument()

        instrumentor = fake_claude.instrumentor()
        assert instrumentor.provider is HOPSWORKS_PROVIDER
        assert instrumentor._tracer._self_config is config

    def test_an_earlier_instrumentation_whose_config_cannot_be_read_is_kept(
        self, fake_claude, caplog
    ):
        # Taking over with the defaults could export what the earlier config
        # redacted, so the earlier instrumentation stays as it is.
        fake_claude.instrumentor().instrument(tracer_provider="the agent's own")
        earlier_wrapper = fake_claude.query
        del fake_claude.instrumentor()._tracer

        with caplog.at_level("WARNING", logger=tracing.log.name):
            assert _instrument() is True

        instrumentor = fake_claude.instrumentor()
        assert instrumentor.provider == "the agent's own"
        assert fake_claude.query is earlier_wrapper
        assert "cannot be read" in caplog.text
        instrumentor.uninstrument()

    def test_a_module_whose_class_cannot_be_read_is_skipped(
        self, fake_claude, monkeypatch
    ):
        class Proxy:
            @property
            def __class__(self):
                raise RuntimeError("the proxied module failed to load")

        monkeypatch.setitem(sys.modules, "lazy_proxy", Proxy())
        agent = _agent_module(monkeypatch, "my_agent", query=fake_claude.query)

        assert _instrument() is True
        assert agent.query is fake_claude.query

    def test_a_package_agents_main_is_traced(self, fake_claude, monkeypatch, tmp_path):
        # A package deployment runs <package>/__main__.py through the runner
        # deploy_agent generates, not as `python <script>`.
        from hsml.model_serving import _runner_source

        package = tmp_path / "pkg_agent"
        package.mkdir()
        (package / "__init__.py").write_text("")
        (package / "__main__.py").write_text(
            "from claude_agent_sdk import query\n"
            "from hopsworks_agents.protocol import tracing\n"
            "import claude_agent_sdk\n"
            "tracing._instrument(tracing.FRAMEWORK_CLAUDE_AGENTS, object())\n"
            "RESULT['traced'] = query is claude_agent_sdk.query\n"
        )
        monkeypatch.syspath_prepend(str(tmp_path))
        result = {}
        import builtins

        monkeypatch.setattr(builtins, "RESULT", result, raising=False)
        main = sys.modules["__main__"]

        exec(_runner_source("pkg_agent"), {"__name__": "runner"})  # noqa: S102 -- the generated runner itself

        assert sys.modules["__main__"] is main
        assert result == {"traced": True}

    def test_nothing_is_rebound_when_the_instrumentor_changed_nothing(self):
        def query():
            pass

        assert tracing._rebind_early_imports([query], query) == []


class TestWithTheRealInstrumentor:
    """The Claude Agent SDK and its instrumentor as installed, with the CLI mocked out."""

    def test_query_and_turn_reach_the_deployments_exporter_together(self, monkeypatch):
        sdk = _installed("claude_agent_sdk")
        instrumentation = _installed("openinference.instrumentation.claude_agent_sdk")
        _installed("opentelemetry.sdk")
        from fastapi.testclient import TestClient
        from hopsworks_agents.protocol import AgentApp
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
            InMemorySpanExporter,
        )

        query_module = sys.modules["claude_agent_sdk.query"]

        class _NoCli:
            async def process_query(self, prompt, options, transport=None):
                yield sdk.ResultMessage(
                    subtype="success",
                    duration_ms=5,
                    duration_api_ms=4,
                    is_error=False,
                    num_turns=1,
                    session_id="session-1",
                    usage={"input_tokens": 11, "output_tokens": 7},
                    result="hi",
                )

        monkeypatch.setattr(query_module, "InternalClient", _NoCli)

        def exporting():
            exporter = InMemorySpanExporter()
            provider = TracerProvider()
            provider.add_span_processor(SimpleSpanProcessor(exporter))
            return provider, exporter

        instrumentor = instrumentation.ClaudeAgentSDKInstrumentor()
        own_provider, own_exporter = exporting()
        provider, exporter = exporting()
        # The agent instrumented with a provider of its own and then imported
        # query by name, before the AgentApp was built.
        instrumentor.instrument(tracer_provider=own_provider)
        agent = _agent_module(monkeypatch, "my_agent", query=sdk.query)
        try:
            tracing._instrument(tracing.FRAMEWORK_CLAUDE_AGENTS, provider)
            app = AgentApp(name="Claude agent", tracing=False)
            app.tracer_provider = provider

            @app.chat
            async def chat(request):
                async for message in agent.query(prompt=request.text):
                    if isinstance(message, sdk.ResultMessage):
                        return message.result
                return ""

            TestClient(app).post(
                "/v1/chat",
                json={
                    "message": {
                        "role": "user",
                        "content": [{"type": "text", "text": "hello"}],
                    }
                },
            )
        finally:
            instrumentor.uninstrument()

        spans = exporter.get_finished_spans()
        names = [span.name for span in spans]
        assert "ClaudeAgentSDK.query" in names
        assert any(name.startswith("invoke_agent") for name in names)
        model = next(span for span in spans if span.name == "ClaudeAgentSDK.query")
        assert model.attributes["llm.token_count.prompt"] == 11
        assert model.attributes["llm.token_count.completion"] == 7
        assert len({span.context.trace_id for span in spans}) == 1
        assert own_exporter.get_finished_spans() == ()

    def test_an_earlier_hide_inputs_still_applies(self, monkeypatch):
        sdk = _installed("claude_agent_sdk")
        instrumentation = _installed("openinference.instrumentation.claude_agent_sdk")
        _installed("opentelemetry.sdk")
        import asyncio

        from openinference.instrumentation import TraceConfig
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import (
            InMemorySpanExporter,
        )

        query_module = sys.modules["claude_agent_sdk.query"]

        class _NoCli:
            async def process_query(self, prompt, options, transport=None):
                yield sdk.ResultMessage(
                    subtype="success",
                    duration_ms=5,
                    duration_api_ms=4,
                    is_error=False,
                    num_turns=1,
                    session_id="session-1",
                    usage={"input_tokens": 11, "output_tokens": 7},
                    result="hi",
                )

        monkeypatch.setattr(query_module, "InternalClient", _NoCli)
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        instrumentor = instrumentation.ClaudeAgentSDKInstrumentor()
        instrumentor.instrument(config=TraceConfig(hide_inputs=True))
        try:
            tracing._instrument(tracing.FRAMEWORK_CLAUDE_AGENTS, provider)

            async def run():
                async for _ in sdk.query(prompt="the secret prompt"):
                    pass

            asyncio.run(run())
        finally:
            instrumentor.uninstrument()

        model = next(
            span
            for span in exporter.get_finished_spans()
            if span.name == "ClaudeAgentSDK.query"
        )
        assert "the secret prompt" not in str(dict(model.attributes))


class TestAFailingToolSaysWhy:
    """The error of a tool that raised is on its span and in the log."""

    class Span:
        def __init__(self):
            self.attributes = {}
            self.ended = False

        def set_attribute(self, key, value):
            assert not self.ended, "an ended span takes no attributes"
            self.attributes[key] = value

    @pytest.fixture
    def tracker(self, monkeypatch):
        span_type = self.Span

        class _ToolSpanTracker:
            def __init__(self):
                self._in_flight = {"toolu_1": span_type()}
                self._tool_names = {"toolu_1": "mcp__papers__read_page"}
                self.ended_with = []

            def end_tool_span_with_error(self, tool_use_id, error):
                span = self._in_flight.pop(str(tool_use_id), None)
                if span is not None:
                    span.ended = True
                self.ended_with.append((tool_use_id, error))

        wrappers = types.ModuleType(
            "openinference.instrumentation.claude_agent_sdk._wrappers"
        )
        wrappers._ToolSpanTracker = _ToolSpanTracker
        wrappers._format_tool_error = lambda error: str(error)
        package = types.ModuleType("openinference.instrumentation.claude_agent_sdk")
        package._wrappers = wrappers
        monkeypatch.setitem(
            sys.modules, "openinference.instrumentation.claude_agent_sdk", package
        )
        monkeypatch.setitem(sys.modules, wrappers.__name__, wrappers)
        return _ToolSpanTracker

    def test_the_error_becomes_the_spans_output_and_is_logged(self, tracker, caplog):
        from hopsworks_agents.protocol import tracing

        assert tracing._surface_claude_tool_errors() is True
        instance = tracker()
        span = instance._in_flight["toolu_1"]

        with caplog.at_level("WARNING", logger=tracing.log.name):
            instance.end_tool_span_with_error("toolu_1", ValueError("page 9 not found"))

        assert span.attributes["output.value"] == "page 9 not found"
        assert span.ended is True
        assert instance.ended_with == [("toolu_1", instance.ended_with[0][1])]
        assert "mcp__papers__read_page failed: page 9 not found" in caplog.text

    def test_an_error_the_span_redacted_stays_out_of_the_log(self, tracker, caplog):
        # hide_outputs masks the attribute as it is set; the log must not say what the span will not
        from hopsworks_agents.protocol import tracing

        tracing._surface_claude_tool_errors()
        instance = tracker()
        span = instance._in_flight["toolu_1"]
        span.set_attribute = lambda key, value: span.attributes.update(
            {key: "__REDACTED__"}
        )

        with caplog.at_level("WARNING", logger=tracing.log.name):
            instance.end_tool_span_with_error("toolu_1", "card 4111 1111 declined")

        assert "4111" not in caplog.text
        assert "mcp__papers__read_page failed; its error is redacted" in caplog.text

    def test_a_span_that_cannot_be_read_back_is_treated_as_redacted(
        self, tracker, caplog
    ):
        from hopsworks_agents.protocol import tracing

        tracing._surface_claude_tool_errors()
        instance = tracker()
        span = instance._in_flight["toolu_1"]
        span.set_attribute = lambda key, value: None

        with caplog.at_level("WARNING", logger=tracing.log.name):
            instance.end_tool_span_with_error("toolu_1", "card 4111 1111 declined")

        assert "4111" not in caplog.text
        assert "is redacted" in caplog.text

    def test_setting_up_twice_wraps_once(self, tracker):
        from hopsworks_agents.protocol import tracing

        tracing._surface_claude_tool_errors()
        wrapped = tracker.end_tool_span_with_error
        tracing._surface_claude_tool_errors()

        assert tracker.end_tool_span_with_error is wrapped

    def test_a_span_already_gone_still_ends_as_before(self, tracker):
        from hopsworks_agents.protocol import tracing

        tracing._surface_claude_tool_errors()
        instance = tracker()

        instance.end_tool_span_with_error("unknown", "boom")
        instance.end_tool_span_with_error(None, "boom")

        assert len(instance.ended_with) == 2

    def test_an_instrumentor_without_the_tracker_is_left_alone(self, monkeypatch):
        from hopsworks_agents.protocol import tracing

        package = types.ModuleType("openinference.instrumentation.claude_agent_sdk")
        monkeypatch.setitem(
            sys.modules, "openinference.instrumentation.claude_agent_sdk", package
        )
        # None makes the import fail even where the real instrumentor is installed.
        monkeypatch.setitem(sys.modules, package.__name__ + "._wrappers", None)

        assert tracing._surface_claude_tool_errors() is False
