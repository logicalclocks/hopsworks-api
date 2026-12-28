"""The Ask agent's spans, kept when the app runs beside a trace collector: a Python app with agent tracing on, the default on python-agent-pipeline.

Each question is one AGENT span, each model call an LLM span under it and each panel read a TOOL span, with the OpenInference attributes the `hops-otlp` collector reads into the project's agent trace feature groups.
Without the collector's endpoint (`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`), or without `hopsworks_agents` and the OpenTelemetry SDK, every span is a no-op.
"""

from __future__ import annotations

import contextlib
import contextvars
import json
import logging
import os
from collections.abc import Iterator
from typing import Any


# Kept per message: a panel's rows can run to tens of thousands of characters, and a trace is read in a browser.
MAX_MESSAGE_CHARS = 16_000

_logger = logging.getLogger(__name__)
_tracer: Any = None
# The tokens of the turn being answered, added up over its model calls.
_turn_tokens: contextvars.ContextVar[list[int] | None] = contextvars.ContextVar("turn_tokens", default=None)


def setup() -> bool:
    """Export spans to the app's collector when it has one; whether it does."""
    global _tracer
    if _tracer is not None:
        return True
    if not os.environ.get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"):
        return False
    try:
        from hopsworks_agents.protocol.tracing import setup_tracing

        provider = setup_tracing("custom")
    except Exception:
        _logger.warning("The app has a trace collector but could not start tracing; it answers untraced", exc_info=True)
        return False
    if provider is not None:
        _tracer = provider.get_tracer("dashboard_runtime")
    return _tracer is not None


@contextlib.contextmanager
def span(name: str, attributes: dict[str, Any], server: bool = False) -> Iterator[Any]:
    """A span under the current one, or None when untraced; an exception leaving it marks it failed."""
    if _tracer is None:
        yield None
        return
    from opentelemetry import trace

    kind = trace.SpanKind.SERVER if server else trace.SpanKind.INTERNAL
    with _tracer.start_as_current_span(name, kind=kind, attributes=_clean(attributes)) as current:
        yield current


@contextlib.contextmanager
def turn(dashboard_title: str, question: str, page: str, panels: list[str], filters: Any, conversation: str | None) -> Iterator[Any]:
    """The AGENT span of one question; `answered` stamps the answer and the turn's tokens on it."""
    token = _turn_tokens.set([0, 0, 0])
    attributes = {
        "openinference.span.kind": "AGENT",
        "gen_ai.operation.name": "invoke_agent",
        "gen_ai.agent.name": dashboard_title,
        "input.value": cut(question),
        "session.id": conversation,
        "gen_ai.conversation.id": conversation,
        "dashboard.page": page,
        "dashboard.panels": panels,
        "dashboard.filters": filters,
    }
    try:
        with span(f"invoke_agent {dashboard_title}", attributes, server=True) as current:
            yield current
    finally:
        _turn_tokens.reset(token)


def answered(current: Any, answer: str, read: list[dict[str, Any]]) -> None:
    """Stamp the answer on the turn span, with its tokens under hopsworks.turn.*, so they are not counted twice."""
    input_tokens, output_tokens, calls = _turn_tokens.get() or [0, 0, 0]
    annotate(
        current,
        {
            "output.value": cut(answer),
            "dashboard.panels_read": [r["panel"] for r in read],
            "hopsworks.turn.input_tokens": input_tokens,
            "hopsworks.turn.output_tokens": output_tokens,
            "hopsworks.turn.llm_spans": calls > 0,
        },
    )


def llm_attributes(model: str, messages: list[dict[str, Any]]) -> dict[str, Any]:
    """The LLM span's request: the model and the messages sent, each cut at MAX_MESSAGE_CHARS."""
    attributes: dict[str, Any] = {
        "openinference.span.kind": "LLM",
        "gen_ai.operation.name": "chat",
        "llm.model_name": model,
        "gen_ai.request.model": model,
    }
    for i, message in enumerate(messages):
        attributes[f"llm.input_messages.{i}.message.role"] = message.get("role", "")
        attributes[f"llm.input_messages.{i}.message.content"] = cut(message.get("content") or "")
    return attributes


def llm_reply(current: Any, content: str, calls: list[dict[str, Any]], usage: Any) -> None:
    """The LLM span's reply: the text, the tool calls and the tokens, also added to the turn's."""
    attributes: dict[str, Any] = {
        "llm.output_messages.0.message.role": "assistant",
        "llm.output_messages.0.message.content": cut(content),
    }
    for j, call in enumerate(calls):
        function = call.get("function") or {}
        prefix = f"llm.output_messages.0.message.tool_calls.{j}.tool_call.function"
        attributes[f"{prefix}.name"] = function.get("name", "")
        attributes[f"{prefix}.arguments"] = cut(str(function.get("arguments", "")))
    if current is None:
        return
    prompt, completion = _count(usage, "prompt_tokens"), _count(usage, "completion_tokens")
    if usage is not None:
        attributes["llm.token_count.prompt"] = prompt
        attributes["llm.token_count.completion"] = completion
        attributes["llm.token_count.total"] = prompt + completion
    tokens = _turn_tokens.get()
    if tokens is not None:
        tokens[0] += prompt
        tokens[1] += completion
        tokens[2] += 1
    annotate(current, attributes)


def tool_attributes(call: dict[str, Any]) -> dict[str, Any]:
    """The TOOL span of one panel read: the arguments the model gave."""
    function = call.get("function") or {}
    return {
        "openinference.span.kind": "TOOL",
        "gen_ai.operation.name": "execute_tool",
        "tool.name": function.get("name", ""),
        "gen_ai.tool.call.id": call.get("id", ""),
        "input.value": cut(str(function.get("arguments", ""))),
    }


def annotate(current: Any, attributes: dict[str, Any]) -> None:
    if current is not None:
        current.set_attributes(_clean(attributes))


def cut(text: str) -> str:
    """`text`, at most MAX_MESSAGE_CHARS of it, the cut marked."""
    mark = " [cut]"
    return text if len(text) <= MAX_MESSAGE_CHARS else text[: MAX_MESSAGE_CHARS - len(mark)] + mark


def _count(usage: Any, name: str) -> int:
    """A token count from a reply's usage; a provider that sends none, or no number, counts 0."""
    value = getattr(usage, name, None)
    return value if isinstance(value, int) else 0


def _clean(attributes: dict[str, Any]) -> dict[str, Any]:
    """OTel takes scalars and lists of strings; None is left out and anything else is written as JSON."""
    cleaned: dict[str, Any] = {}
    for key, value in attributes.items():
        if value is None:
            continue
        if isinstance(value, (str, bool, int, float)):
            cleaned[key] = value
        elif isinstance(value, list) and all(isinstance(v, str) for v in value):
            cleaned[key] = value
        else:
            cleaned[key] = json.dumps(value, default=str, sort_keys=True)
    return cleaned
