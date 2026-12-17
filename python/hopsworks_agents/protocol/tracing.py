"""Automatic OTel tracing for Hopsworks agent deployments.

When tracing is enabled on a Hopsworks agent deployment, the platform runs an
OTLP collector sidecar and injects ``OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`` into
the predictor container. This module keys off that env var: if it is present,
a TracerProvider exporting to the sidecar is built and the framework-matching
OpenInference instrumentor is activated — no tracing code in the agent.

Frameworks:
- ``langgraph``  -> openinference-instrumentation-langchain (LangChain/LangGraph)
- ``llamaindex`` -> openinference-instrumentation-llama-index
- ``openai_agents`` -> openinference-instrumentation-openai-agents
- ``claude_agents`` -> openinference-instrumentation-claude-agent-sdk
- ``custom``     -> provider only; instrument manually via ``app.tracer_provider``

It also owns the *turn span*: one SERVER span per request, continuing whatever
trace context the caller sent. Without it the agent starts a fresh trace on
every request, which means a caller that knows the trace id it asked for — the
eval runner — cannot find the trace the agent actually produced.

All imports are lazy and failures are non-fatal: a missing instrumentation
package logs a warning and the agent runs untraced.
"""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from hopsworks_apigen import public

from .conventions import BAGGAGE_PREFIXES, OUTPUT_VALUE


if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping


log = logging.getLogger(__name__)

TRACES_ENDPOINT_ENV = "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"

#: How long a finished span may wait to be exported, in milliseconds. The SDK's
#: default is five seconds; a trace here is read back within a turn or two, by
#: the chat UI's feedback control and by the eval runner's trace poll.
EXPORT_DELAY_MS = 1000

FRAMEWORK_ENV = "AGENT_FRAMEWORK"

FRAMEWORK_LANGGRAPH = "langgraph"
FRAMEWORK_LLAMAINDEX = "llamaindex"
FRAMEWORK_OPENAI_AGENTS = "openai_agents"
FRAMEWORK_CLAUDE_AGENTS = "claude_agents"
FRAMEWORK_CUSTOM = "custom"
FRAMEWORK_ALIASES = {
    "openai-agents": FRAMEWORK_OPENAI_AGENTS,
    "openaiagents": FRAMEWORK_OPENAI_AGENTS,
    "claude-agents": FRAMEWORK_CLAUDE_AGENTS,
    "claudeagents": FRAMEWORK_CLAUDE_AGENTS,
    "claude-agent-sdk": FRAMEWORK_CLAUDE_AGENTS,
    "claude_agent_sdk": FRAMEWORK_CLAUDE_AGENTS,
}
KNOWN_FRAMEWORKS = (
    FRAMEWORK_LANGGRAPH,
    FRAMEWORK_LLAMAINDEX,
    FRAMEWORK_OPENAI_AGENTS,
    FRAMEWORK_CLAUDE_AGENTS,
    FRAMEWORK_CUSTOM,
)


@public
def resolve_framework(framework: str | None) -> str:
    """Explicit argument wins; else the platform-injected AGENT_FRAMEWORK.

    env var; else 'custom'.
    """
    raw = framework or os.environ.get(FRAMEWORK_ENV) or FRAMEWORK_CUSTOM
    value = raw.strip().lower()
    value = FRAMEWORK_ALIASES.get(value, value)
    if value not in KNOWN_FRAMEWORKS:
        log.warning(
            "Unknown agent framework %r, falling back to 'custom' (known: %s)",
            value,
            ", ".join(KNOWN_FRAMEWORKS),
        )
        return FRAMEWORK_CUSTOM
    return value


@public
def setup_tracing(framework: str, enabled: bool | None = None) -> Any | None:
    """Build a TracerProvider exporting to the deployment's OTLP sidecar and.

    instrument the given framework. Returns the provider, or None when tracing
    is off/unavailable.

    ``enabled=None`` (default) auto-detects from the presence of the
    ``OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`` env var; ``False`` disables even
    when the env var is present.
    """
    endpoint = os.environ.get(TRACES_ENDPOINT_ENV)
    if enabled is False:
        return None
    if endpoint is None:
        if enabled is True:
            log.warning(
                "Tracing requested but %s is not set — is tracing enabled on "
                "the deployment?",
                TRACES_ENDPOINT_ENV,
            )
        return None

    try:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.sdk import trace as trace_sdk
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        log.warning(
            "Tracing endpoint %s is set but the OpenTelemetry SDK is not "
            "installed; running untraced. Install "
            "hopsworks-agent-protocol[tracing].",
            endpoint,
        )
        return None

    provider = trace_sdk.TracerProvider()
    # On its own thread, not on the request's. SimpleSpanProcessor exports when a
    # span ends, and the turn span ends on the async request task even when the
    # handler itself ran in a worker thread -- so a slow collector, or one
    # exporter retry, stopped the whole replica: other chats waited, and so did
    # /health, which is what the kubelet reads to decide the pod is alive.
    #
    # The sidecar is fine with a batch: it fills its per-trace message cache from
    # every row of a request before it propagates them to the root span, and
    # children still end (and so queue) before their parent either way. The delay
    # is kept short because a trace is read back almost immediately -- the chat
    # UI's feedback control and the eval runner both go looking for it.
    provider.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(endpoint=endpoint),
            schedule_delay_millis=EXPORT_DELAY_MS,
        )
    )
    install_baggage_propagation(provider)

    # Registered globally as well as held here. Without this, a span the agent
    # opens the conventional way -- opentelemetry.trace.get_tracer(__name__) --
    # or any instrumentor it enables itself without passing tracer_provider
    # gets the no-op provider and disappears, with nothing to say it did.
    try:
        from opentelemetry import trace as _trace

        _trace.set_tracer_provider(provider)
    except Exception:  # noqa: BLE001 -- already-set is a warning, not a failure
        log.debug("Could not set the global tracer provider", exc_info=True)

    # Whether this turn produced model calls is a question about the turn, not
    # about what was instrumented here: a custom agent may instrument itself,
    # and an instrumented framework may call a model through a client its
    # instrumentor cannot see. The detector answers it per turn.
    from .autoevents import install_llm_span_detection

    install_llm_span_detection(provider)

    instrumented = _instrument(framework, provider)
    log.info(
        "Tracing enabled (framework=%s, instrumented=%s, endpoint=%s)",
        framework,
        instrumented,
        endpoint,
    )
    return provider


@public
def install_baggage_propagation(tracer_provider: Any) -> bool:
    """Copy allowlisted baggage entries onto every span as attributes.

    Baggage rides the request context but does not become span attributes on
    its own, so the eval runner's ``hopsworks.eval.*`` ids would reach the
    agent and stop there — never reaching the sidecar, which only sees spans.

    Only entries under :data:`BAGGAGE_PREFIXES` are copied. Baggage arrives
    over the wire from whoever called the agent, so copying it wholesale would
    let any caller write arbitrary attributes into the project's trace tables.

    Returns True when installed. Best-effort: any failure logs and returns
    False without disturbing tracing.
    """
    try:
        from opentelemetry import baggage
        from opentelemetry.sdk.trace import SpanProcessor
    except ImportError:
        return False

    class _BaggageSpanProcessor(SpanProcessor):
        def on_start(self, span: Any, parent_context: Any = None) -> None:
            try:
                entries = baggage.get_all(parent_context)
            except Exception:  # noqa: BLE001 — never disturb the span
                log.debug("baggage read failed", exc_info=True)
                return
            for key, value in entries.items():
                if not str(key).startswith(BAGGAGE_PREFIXES):
                    continue
                try:
                    span.set_attribute(str(key), str(value))
                except Exception:  # noqa: BLE001
                    log.debug("baggage attribute failed", exc_info=True)

        def on_end(self, span: Any) -> None:
            pass

        def shutdown(self) -> None:
            pass

        def force_flush(self, timeout_millis: int = 30000) -> bool:
            return True

    try:
        tracer_provider.add_span_processor(_BaggageSpanProcessor())
        return True
    except Exception:  # noqa: BLE001
        log.warning("Could not install the baggage span processor", exc_info=True)
        return False


@public
def extract_context(headers: Mapping[str, str] | None) -> Any | None:
    """W3C ``traceparent`` + ``baggage`` from request headers as an OTel.

    Context, or None when unavailable.
    """
    if not headers:
        return None
    try:
        from opentelemetry.propagate import extract
    except ImportError:
        return None
    try:
        return extract({str(k).lower(): v for k, v in headers.items()})
    except Exception:  # noqa: BLE001 — a malformed header must not fail a turn
        log.debug("trace context extraction failed", exc_info=True)
        return None


def _without_eval_baggage(context: Any) -> Any:
    """The caller's context with the eval ids taken out of its baggage.

    An unverified turn must not be able to label itself as an evaluation trial:
    the attributes the baggage processor copies are what the platform reads
    back to tell a test from a customer.
    """
    try:
        from opentelemetry import baggage

        for key in list(baggage.get_all(context)):
            if str(key).startswith(BAGGAGE_PREFIXES):
                context = baggage.remove_baggage(str(key), context)
    except Exception:  # noqa: BLE001 — never fail a turn over baggage
        log.debug("could not strip eval baggage", exc_info=True)
    return context


@contextmanager
@public
def turn_span(
    tracer_provider: Any,
    *,
    name: str,
    headers: Mapping[str, str] | None = None,
    attributes: dict[str, Any] | None = None,
    keep_eval_baggage: bool = False,
) -> Iterator[Any]:
    """One SERVER span for the whole turn, parented to the caller's trace.

    Yields the span, or None when tracing is off or the OTel SDK is missing —
    so every call site is written the same way and degrades silently.

    The extracted context is *attached* rather than only passed as the span's
    parent: that keeps the caller's baggage active for the whole turn, so the
    baggage span processor sees it on child spans the framework creates too.

    ``keep_eval_baggage`` says whether this turn was accepted as an evaluation.
    It is false by default and the eval baggage is dropped from the context
    then: baggage arrives over the wire, and anything copied onto the spans is
    what the platform reads back as "this was a test" -- so without it, any
    caller could label their own traffic as an evaluation trial and have the
    monitor leave it out of the deployment's quality numbers.
    """
    token, span_cm = _begin_turn_span(
        tracer_provider, name, headers, attributes, keep_eval_baggage
    )
    try:
        if span_cm is None:
            yield None
        else:
            with span_cm as span:
                yield span
    finally:
        if token is not None:
            try:
                from opentelemetry import context as context_api

                context_api.detach(token)
            except Exception:  # noqa: BLE001
                log.debug("context detach failed", exc_info=True)


def _begin_turn_span(
    tracer_provider: Any,
    name: str,
    headers: Mapping[str, str] | None,
    attributes: dict[str, Any] | None,
    keep_eval_baggage: bool = False,
) -> tuple[Any | None, Any | None]:
    """Attach the caller's context and build the span context manager.

    Returns ``(detach_token, span_context_manager)``, either of which may be
    None. Kept separate from :func:`turn_span` so that a failure here yields
    None once rather than twice — a generator context manager cannot.
    """
    if tracer_provider is None:
        return None, None
    token = None
    try:
        from opentelemetry import context as context_api
        from opentelemetry import trace

        extracted = extract_context(headers)
        if extracted is not None and not keep_eval_baggage:
            extracted = _without_eval_baggage(extracted)
        if extracted is not None:
            token = context_api.attach(extracted)
        tracer = tracer_provider.get_tracer("hopsworks_agents.protocol")
        return token, tracer.start_as_current_span(
            name,
            kind=trace.SpanKind.SERVER,
            attributes=attributes or {},
        )
    except Exception:  # noqa: BLE001 — tracing must never break a turn
        log.warning("Could not start the turn span", exc_info=True)
        return token, None


def _instrument(framework: str, provider: Any) -> bool:
    """Instrument the framework; True when it will emit LLM spans of its own.

    False for 'custom' and for a framework whose instrumentor is not
    installed: nothing but the turn span will carry tokens, and the readers
    of those tokens need to know which case they are in.
    """
    if framework == FRAMEWORK_LANGGRAPH:
        try:
            from openinference.instrumentation.langchain import LangChainInstrumentor

            LangChainInstrumentor().instrument(tracer_provider=provider)
            return True
        except ImportError:
            log.warning(
                "framework='langgraph' but openinference-instrumentation-langchain "
                "is not installed; spans from the framework will be missing. "
                "Install hopsworks-agent-protocol[langgraph].",
            )
    elif framework == FRAMEWORK_LLAMAINDEX:
        try:
            from openinference.instrumentation.llama_index import LlamaIndexInstrumentor

            LlamaIndexInstrumentor().instrument(tracer_provider=provider)
            return True
        except ImportError:
            log.warning(
                "framework='llamaindex' but openinference-instrumentation-llama-index "
                "is not installed; spans from the framework will be missing. "
                "Install hopsworks-agent-protocol[llamaindex].",
            )
    elif framework == FRAMEWORK_OPENAI_AGENTS:
        try:
            from openinference.instrumentation.openai_agents import (
                OpenAIAgentsInstrumentor,
            )

            OpenAIAgentsInstrumentor().instrument(tracer_provider=provider)
            return True
        except ImportError:
            log.warning(
                "framework='openai_agents' but "
                "openinference-instrumentation-openai-agents is not installed; "
                "spans from the framework will be missing. Install "
                "hopsworks-agent-protocol[openai-agents].",
            )
    elif framework == FRAMEWORK_CLAUDE_AGENTS:
        try:
            import claude_agent_sdk
            from openinference.instrumentation.claude_agent_sdk import (
                ClaudeAgentSDKInstrumentor,
            )

            instrumentor = ClaudeAgentSDKInstrumentor()
            previous = claude_agent_sdk.query
            config = None
            if getattr(instrumentor, "is_instrumented_by_opentelemetry", False):
                # What the earlier instrument() was configured with, such as
                # hide_inputs: instrumenting again without it would export what
                # the agent chose to redact.
                config = _instrumentation_config(instrumentor)
                if config is None:
                    # An instrumentor version that keeps it elsewhere: taking over
                    # with the defaults could drop that redaction, so leave the
                    # earlier instrumentation as it is.
                    log.warning(
                        "The Claude Agent SDK was already instrumented, and its "
                        "configuration cannot be read; leaving that instrumentation "
                        "in place, so its spans keep going to the earlier tracer "
                        "provider rather than to the deployment's"
                    )
                    return True
                # Instrumented earlier with a provider of its own: a second
                # instrument() keeps that provider, and the turn's model calls and
                # tokens went there while the deployment's exporter got the turn
                # span alone.
                log.warning(
                    "The Claude Agent SDK was already instrumented; instrumenting it "
                    "again with the deployment's tracer provider"
                )
                instrumentor.uninstrument()
            if config is None:
                instrumentor.instrument(tracer_provider=provider)
            else:
                instrumentor.instrument(tracer_provider=provider, config=config)
            _surface_claude_tool_errors()
            traced = claude_agent_sdk.query
            # The wrapper keeps the function it wraps.
            original = getattr(traced, "__wrapped__", None)
            if original is not None:
                # A name bound before this setup holds the original, or the earlier
                # instrumentation's wrapper, which no longer reaches this provider.
                stale = {id(original): original, id(previous): previous}
                stale.pop(id(traced), None)
                rebound = _rebind_early_imports(list(stale.values()), traced)
                _restore_on_uninstrument(instrumentor, rebound, original, traced)
            return True
        except ImportError:
            log.warning(
                "framework='claude_agents' but "
                "openinference-instrumentation-claude-agent-sdk is not "
                "installed; spans from the framework will be missing. Install "
                "hopsworks-agent-protocol[claude-agents].",
            )
    # 'custom': provider only — the agent instruments itself
    return False


#: The longest tool error kept on a span and written to the log.
MAX_TOOL_ERROR_CHARS = 4000


def _surface_claude_tool_errors() -> bool:
    """Make a failing Claude Agent SDK tool say why, on its span and in the log.

    OpenInference ends the span of a tool that raised with an error status and an exception event, and writes no ``output.value``.
    A trace reader that shows a tool's result, and every check that reads one, then sees a failed call with nothing in it.
    The exception never reaches the log either, because the SDK hands it to the model as a tool result instead of raising it.
    So the error is written as the span's output before the span ends, and logged with the tool's name.
    The log carries the error text only when the span kept it: under `hide_outputs` both are redacted.

    Reaches into the instrumentor's tool tracker (`_wrappers._ToolSpanTracker` in openinference-instrumentation-claude-agent-sdk 0.1.7).
    A version without it is left as it is: its spans are the instrumentor's own, as before.
    """
    try:
        from openinference.instrumentation.claude_agent_sdk import _wrappers

        tracker = _wrappers._ToolSpanTracker
        original = tracker.end_tool_span_with_error
    except (ImportError, AttributeError):
        log.debug("this Claude Agent SDK instrumentor has no tool tracker to extend")
        return False
    if getattr(original, "_hopsworks_surfaces_error", False):
        return True
    describe = getattr(_wrappers, "_format_tool_error", str)

    def end_tool_span_with_error(self: Any, tool_use_id: Any, error: Any) -> None:
        try:
            key = None if tool_use_id is None else str(tool_use_id)
            span = getattr(self, "_in_flight", {}).get(key)
            if span is not None:
                message = str(describe(error))[:MAX_TOOL_ERROR_CHARS]
                name = getattr(self, "_tool_names", {}).get(key) or "tool"
                span.set_attribute(OUTPUT_VALUE, message)
                # Only what the span itself kept goes to the log: the tracer applies the agent's redaction (hide_outputs) when the attribute is set, and an error can carry the same customer data or credentials an output does.
                # A span that cannot be read back is treated as redacted.
                kept = (getattr(span, "attributes", None) or {}).get(OUTPUT_VALUE)
                if kept == message:
                    log.warning("Tool %s failed: %s", name, message)
                else:
                    log.warning(
                        "Tool %s failed; its error is redacted by the tracing configuration",
                        name,
                    )
        except Exception:  # noqa: BLE001 -- saying why must not get in the way of the span ending
            log.debug("could not record a tool error on its span", exc_info=True)
        original(self, tool_use_id, error)

    end_tool_span_with_error._hopsworks_surfaces_error = True  # type: ignore[attr-defined]
    tracker.end_tool_span_with_error = end_tool_span_with_error
    return True


def _instrumentation_config(instrumentor: Any) -> Any:
    """The `TraceConfig` an OpenInference instrumentor was instrumented with, None when it cannot say.

    OpenInference keeps it on the tracer it built (`_tracer._self_config` in openinference-instrumentation-claude-agent-sdk 0.1.7).
    """
    try:
        return getattr(getattr(instrumentor, "_tracer", None), "_self_config", None)
    except Exception:  # noqa: BLE001 -- a private attribute; without it the defaults apply
        return None


def _rebind_early_imports(stale: list[Any], traced: Any) -> list[tuple[Any, str]]:
    """Point every module global still holding one of ``stale`` at ``traced``.

    The Claude Agent SDK instrumentor traces ``query()`` by replacing the module attribute when the AgentApp is built.
    An agent that imported ``query`` by name at the top of its module bound the original before that.
    Every turn it ran was then untraced: the trace held the turn span alone, with no tool calls and no tokens.
    The other frameworks' instrumentors hook a class or a registry, so import order does not matter for them.

    Returns a weak reference to each module rebound with the name, so that they can be put back without keeping an unloaded module alive.
    """
    import sys
    import types
    import weakref

    stale_ids = {id(value) for value in stale if value is not traced}
    if not stale_ids:
        return []
    rebound = []
    for module in list(sys.modules.values()):
        # The real type, not isinstance: that reads __class__ through the object, and a lazy proxy registered as a module may resolve its target there.
        if not issubclass(type(module), types.ModuleType):
            continue
        try:
            # Read past the module's own attribute access, since a module deferred by importlib's LazyLoader runs on its first attribute read.
            # Such a module has not run yet, so it holds no import of query, and a dependency failing to load there must not stop tracing setup.
            namespace = object.__getattribute__(module, "__dict__")
            # A snapshot, since another thread may import into the namespace while it is read.
            items = list(namespace.items())
            reference = weakref.ref(module)
        except Exception:  # noqa: BLE001 -- one odd module must not stop tracing setup
            continue
        for name, value in items:
            if id(value) in stale_ids:
                namespace[name] = traced
                rebound.append((reference, name))
    if rebound:
        log.info("Traced %d early import(s) of claude_agent_sdk.query", len(rebound))
    return rebound


def _restore_on_uninstrument(
    instrumentor: Any, rebound: list[tuple[Any, str]], original: Any, traced: Any
) -> None:
    """Put the rebound names back when the instrumentor is uninstrumented.

    The instrumentor restores the SDK's own exports, but it has no record of the names rebound here.
    Without this, those names kept exporting spans after tracing was turned off.
    The instrumentor is a singleton, so the hook is set on the instance every caller gets.
    """
    if not rebound:
        return
    uninstrument = instrumentor._uninstrument

    def _uninstrument(**kwargs: Any) -> None:
        try:
            uninstrument(**kwargs)
        finally:
            for reference, name in rebound:
                module = reference()
                if module is None:  # unloaded and collected since
                    continue
                namespace = object.__getattribute__(module, "__dict__")
                # A name the agent has since pointed elsewhere is left alone.
                if namespace.get(name) is traced:
                    namespace[name] = original
            rebound.clear()
            vars(instrumentor).pop("_uninstrument", None)

    instrumentor._uninstrument = _uninstrument
