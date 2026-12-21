"""Automatic tool-event emission from OpenInference spans.

When ``tool_events`` is on and tracing is active, this bridges the framework
instrumentation the SDK already runs (LangChain/LangGraph, LlamaIndex, OpenAI
Agents, Claude Agent SDK) to AG-UI tool-call events — so tool calls show up
in the chat panel with zero code in the agent, the same way they do in
framework tracing.

A span processor watches for TOOL/RETRIEVER spans and, using the request's
:class:`HandlerContext` tracked in a context variable, emits a ``running``
event on span start and ``done``/``failed`` on end, keyed by span id so the
client collapses them into one updating chip.
"""

from __future__ import annotations

import contextvars
import logging
from typing import TYPE_CHECKING, Any

from hopsworks_apigen import public


if TYPE_CHECKING:
    from .context import HandlerContext

log = logging.getLogger(__name__)

# the HandlerContext of the turn currently executing on this async task; read
# by the span processor (which runs in sync OTel callbacks)
current_context: contextvars.ContextVar[HandlerContext | None] = contextvars.ContextVar(
    "hopsworks_agent_current_context", default=None
)

# OpenInference span-kind attribute -> the kinds we surface as tool events
_TOOL_KINDS = {"TOOL", "RETRIEVER"}
_SPAN_KIND_ATTR = "openinference.span.kind"


def _span_kind(span: Any) -> str | None:
    attrs = getattr(span, "attributes", None) or {}
    kind = attrs.get(_SPAN_KIND_ATTR)
    return kind.upper() if isinstance(kind, str) else None


def _tool_name(span: Any, kind: str) -> str:
    attrs = getattr(span, "attributes", None) or {}
    return attrs.get("tool.name") or getattr(span, "name", None) or kind.lower()


#: What a model call is called, and what it reports, in the conventions in use.
#: The same keys the sidecar classifies on: the two have to agree about what a
#: model call is, or a turn whose call one of them counted and the other did not
#: reports its usage twice -- once from the span, once from the turn's own
#: fallback figure.
_MODEL_KEYS = ("gen_ai.request.model", "llm.model_name", "gen_ai.response.model")
_USAGE_KEYS = (
    "gen_ai.usage.input_tokens",
    "gen_ai.usage.prompt_tokens",
    "llm.token_count.prompt",
    "llm.token_count.input",
    "gen_ai.usage.output_tokens",
    "gen_ai.usage.completion_tokens",
    "llm.token_count.completion",
    "llm.token_count.output",
)


def _reports_usage(attrs: dict) -> bool:
    for key in _USAGE_KEYS:
        value = attrs.get(key)
        if isinstance(value, (int, float)) and value > 0:
            return True
        if isinstance(value, str) and value.strip().isdigit() and int(value) > 0:
            return True
    return False


def _is_llm_span(span: Any) -> bool:
    """Whether this span is a model call, by any convention in use."""
    attrs = getattr(span, "attributes", None) or {}
    kind = attrs.get(_SPAN_KIND_ATTR)
    if isinstance(kind, str) and kind.upper() == "LLM":
        return True
    operation = attrs.get("gen_ai.operation.name")
    if isinstance(operation, str) and operation.lower() == "chat":
        return True
    # A span that names a model and reports what the call cost is a model call
    # whatever kind it declares: the Claude Agent SDK reports its calls on AGENT
    # spans. The sidecar reads those as model calls, so this must too.
    return bool(any(attrs.get(key) for key in _MODEL_KEYS)) and _reports_usage(attrs)


@public
def install_llm_span_detection(tracer_provider: Any) -> bool:
    """Record, per turn, whether any model call was traced.

    The turn span carries the agent's own usage figure for the whole turn, and
    whether that figure is the only one a reader will see depends on this turn,
    not on what was instrumented at start-up: a custom agent may instrument
    itself (the global provider now reaches it), and an instrumented framework
    may call a model through a client its instrumentor does not see. Asked at
    start-up the answer was wrong both ways -- the sidecar counted the turn and
    its model calls, or neither.

    Best-effort, like the tool-event processor: a failure here costs an
    attribute, not a turn.
    """
    try:
        from opentelemetry.sdk.trace import SpanProcessor
    except ImportError:
        return False

    class _LlmSpanProcessor(SpanProcessor):
        def on_start(self, span: Any, parent_context: Any = None) -> None:
            pass

        def on_end(self, span: Any) -> None:
            ctx = current_context.get()
            if ctx is None or not _is_llm_span(span):
                return
            ctx._saw_llm_span = True

        def shutdown(self) -> None:
            pass

        def force_flush(self, timeout_millis: int = 30000) -> bool:
            return True

    try:
        tracer_provider.add_span_processor(_LlmSpanProcessor())
        return True
    except Exception:  # noqa: BLE001
        log.warning("Could not install the LLM-span detector", exc_info=True)
        return False


# Where OpenInference and the GenAI conventions put a tool call's arguments and
# its result.
_ARG_KEYS = ("input.value", "tool.parameters", "gen_ai.tool.call.arguments")
_RESULT_KEYS = ("output.value", "gen_ai.tool.call.result")


def _attribute(span: Any, keys: tuple[str, ...]) -> Any:
    attributes = getattr(span, "attributes", None) or {}
    for key in keys:
        value = attributes.get(key)
        if value not in (None, ""):
            return value
    return None


@public
def install_auto_tool_events(tracer_provider: Any) -> bool:
    """Register the span processor on the given provider. Returns True when.

    installed. Best-effort: any failure (OTel missing, unexpected API) logs and
    returns False without disturbing tracing.
    """
    try:
        from opentelemetry.sdk.trace import SpanProcessor
    except ImportError:
        return False

    class _ToolEventSpanProcessor(SpanProcessor):
        def on_start(self, span: Any, parent_context: Any = None) -> None:
            ctx = current_context.get()
            if ctx is None:
                return
            kind = _span_kind(span)
            if kind not in _TOOL_KINDS:
                # Not a tool, or an instrumentation that says so only when the span
                # closes (OpenInference's LangChain tracer): on_end decides then.
                return
            span_id = format(span.get_span_context().span_id, "016x")
            name = _tool_name(span, kind)
            if name in ctx._handler_emitted:
                # The handler reports this tool itself. Emitting here as well gave
                # two chips for one call under two id spaces -- the framework's call
                # id and this span id -- one of them closing under the event's name
                # rather than the tool's.
                ctx._auto_suppressed.add(span_id)
                return
            if kind == "TOOL" and ctx._helper_calls._active:
                # A framework stream helper is reading, and may report this call
                # itself: held until the span closes, when the two can be paired.
                return
            ctx._auto_opened.add(span_id)
            try:
                ctx._emit_sync(
                    name,
                    "running",
                    None,
                    None,
                    span_id,
                    kind="tool",
                    args=_attribute(span, _ARG_KEYS),
                )
            except Exception:  # noqa: BLE001 — never disturb the span
                log.debug("auto tool-event on_start failed", exc_info=True)

        def on_end(self, span: Any) -> None:
            ctx = current_context.get()
            if ctx is None:
                return
            kind = _span_kind(span)
            if kind not in _TOOL_KINDS:
                return
            span_id = format(span.get_span_context().span_id, "016x")
            name = _tool_name(span, kind)
            if span_id in ctx._auto_suppressed:
                # The open was suppressed, so the close is too. Only the open decides:
                # a handler that starts reporting this tool while its span is already
                # open came after the automatic "running" was sent, and suppressing
                # the close then left that chip running for good.
                ctx._auto_suppressed.discard(span_id)
                return
            status = getattr(getattr(span, "status", None), "status_code", None)
            failed = status is not None and getattr(status, "name", "") == "ERROR"
            closing = {
                "id": span_id,
                "name": name,
                "status": "failed" if failed else "done",
                "message": getattr(span.status, "description", None)
                if failed
                else None,
                # Instrumentations set the arguments once the call is made, after
                # the span opened, so the close is usually the first to see them.
                "args": _attribute(span, _ARG_KEYS),
                "result": None if failed else _attribute(span, _RESULT_KEYS),
            }
            if span_id in ctx._auto_opened:
                ctx._auto_opened.discard(span_id)
            else:
                # Nothing was sent when this span opened: it was held for a stream
                # helper, or it was not yet known to be a tool.
                if name in ctx._handler_emitted:
                    return
                if kind == "TOOL" and ctx._helper_calls._closed(closing):
                    # The helper's to report, or reported when it stops reading.
                    return
                # Nobody's but this span's: its start was never sent, so send it now.
                try:
                    ctx._emit_sync(
                        name,
                        "running",
                        None,
                        None,
                        span_id,
                        kind="tool",
                        args=closing["args"],
                    )
                except Exception:  # noqa: BLE001
                    log.debug("auto tool-event late start failed", exc_info=True)
            try:
                ctx._emit_sync(
                    name,
                    closing["status"],
                    closing["message"],
                    None,
                    span_id,
                    kind="tool",
                    args=closing["args"],
                    result=closing["result"],
                )
            except Exception:  # noqa: BLE001
                log.debug("auto tool-event on_end failed", exc_info=True)

        def shutdown(self) -> None:
            pass

        def force_flush(self, timeout_millis: int = 30000) -> bool:
            return True

    try:
        tracer_provider.add_span_processor(_ToolEventSpanProcessor())
        log.info("Automatic tool events enabled")
        return True
    except Exception:  # noqa: BLE001
        log.warning("Could not install the tool-event span processor", exc_info=True)
        return False
