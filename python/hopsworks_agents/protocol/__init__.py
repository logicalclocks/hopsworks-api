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
# ruff: noqa: F401 -- the TYPE_CHECKING imports below are for type checkers; runtime loads lazily
"""Server helpers for the Hopsworks Agent Protocol.

``AgentApp`` makes any Python agent chat-ready in the Hopsworks UI; the
memory, vector-store and tool helpers give it durable memory. All of that
needs the ``agents`` extra (FastAPI, pydantic, OpenTelemetry) and runs inside
an agent deployment.

The names are loaded on first use rather than at import, because the same
package also carries what a client needs -- the wire conventions, the
detectors -- and a notebook that only talks to a deployed agent must be able
to import it without a web framework installed.
"""

from __future__ import annotations

import importlib
import os
from typing import TYPE_CHECKING, Any


#: The switch of the a2a-sdk's own OpenTelemetry instrumentation, which the SDK
#: reads once, when it is first imported.
A2A_SDK_TRACING_ENV = "OTEL_INSTRUMENTATION_A2A_SDK_ENABLED"
# Off unless the author turns it on. The a2a-sdk wraps its internal methods in
# spans of their own, dozens for one message, named after the qualified method:
# they bury the agent's turn, its model calls and its tools in a trace, and are
# most of what a traced A2A agent would store. Set here, in the package every
# A2A module of ours is under, so it is in place before the a2a-sdk is imported.
os.environ.setdefault(A2A_SDK_TRACING_ENV, "false")


if TYPE_CHECKING:  # pragma: no cover - for type checkers only
    from .a2a_client import RemoteAgent, RemoteAgentError, RemoteEvent, remote_agent
    from .app import AgentApp
    from .context import HandlerContext
    from .embeddings import load_sentence_transformer, register_sentence_transformer
    from .harness_sessions import ClaudeSession
    from .memory import (
        ChatMemory,
        InMemoryAgentMemory,
        ManagedMemoryService,
        deployment_mysql_url,
    )
    from .memory_config import memory_from_env
    from .models import (
        AgentError,
        AgentResponse,
        AgentSkill,
        Artifact,
        AudioContent,
        ChatMessage,
        ChatRequest,
        ChatResponse,
        FileContent,
        ImageContent,
        ResumeAnswer,
        TextContent,
        UrlContent,
    )
    from .semantic import semantic_tools
    from .summarizers import (
        anthropic_summarizer,
        claude_agents_summarizer,
        gateway_summarizer,
        hopsworks_summarizer,
        openai_summarizer,
        sentence_transformer_embedder,
    )
    from .tools import (
        forget,
        identify,
        identity_tools,
        memory_tools,
        recall,
        remember,
        search,
    )
    from .vectorstore import (
        HopsworksVectorStore,
        InMemoryVectorStore,
        VectorStore,
        vector_store_for,
    )

# name -> the submodule that defines it
_EXPORTS: dict[str, str] = {
    "AgentApp": "app",
    "RemoteAgent": "a2a_client",
    "RemoteAgentError": "a2a_client",
    "RemoteEvent": "a2a_client",
    "remote_agent": "a2a_client",
    "HandlerContext": "context",
    "ClaudeSession": "harness_sessions",
    "ChatMemory": "memory",
    "InMemoryAgentMemory": "memory",
    "ManagedMemoryService": "memory",
    "MemoryEraseError": "memory",
    "deployment_mysql_url": "memory",
    "memory_from_env": "memory_config",
    "load_sentence_transformer": "embeddings",
    "register_sentence_transformer": "embeddings",
    "semantic_tools": "semantic",
    "anthropic_summarizer": "summarizers",
    "claude_agents_summarizer": "summarizers",
    "openai_summarizer": "summarizers",
    "hopsworks_summarizer": "summarizers",
    "gateway_summarizer": "summarizers",
    "sentence_transformer_embedder": "summarizers",
    "HopsworksVectorStore": "vectorstore",
    "vector_store_for": "vectorstore",
    "InMemoryVectorStore": "vectorstore",
    "VectorStore": "vectorstore",
    "forget": "tools",
    "identify": "tools",
    "identity_tools": "tools",
    "memory_tools": "tools",
    "recall": "tools",
    "remember": "tools",
    "search": "tools",
    "AgentError": "models",
    "AgentResponse": "models",
    "AgentSkill": "models",
    "Artifact": "models",
    "AudioContent": "models",
    "ChatMessage": "models",
    "ChatRequest": "models",
    "ChatResponse": "models",
    "ResumeAnswer": "models",
    "FileContent": "models",
    "ImageContent": "models",
    "TextContent": "models",
    "UrlContent": "models",
}

__all__ = sorted(_EXPORTS)


def __getattr__(name: str) -> Any:
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    try:
        return getattr(importlib.import_module(f".{module}", __name__), name)
    except ModuleNotFoundError as err:
        # the client half of the package is installed; the server half is an extra
        raise ModuleNotFoundError(
            f"{err.name} is needed for hopsworks_agents.protocol.{name}; install "
            "hopsworks[agents] to serve an agent"
        ) from err


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))
