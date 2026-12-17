"""AgentApp: a FastAPI subclass that serves the Hopsworks Agent Protocol.

Registers automatically:

- ``GET  /.well-known/hopsworks-agent.json``  — manifest: endpoints and
  AG-UI capabilities
- ``POST /v1/run``                            — one AG-UI run: ``RunAgentInput``
  in, AG-UI events out as server-sent events (see ``agui``)
- ``POST /v1/chat``                           — the same turn as one JSON reply,
  for callers that do not stream
- ``GET  /health``                            — liveness probe
- ``GET  /metrics``                           — request rate and latency for
  Prometheus (see ``metrics``)

Being a FastAPI subclass, it works anywhere a FastAPI app does (uvicorn,
KServe/Knative on Hopsworks) and extra routes can be added the normal way.
CORS is enabled by default so the Hopsworks UI chat panel can call the agent
directly through the Istio ingress.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from ag_ui.core import AgentCapabilities, RunAgentInput
from ag_ui.core.version import PROTOCOL_VERSION as AGUI_PROTOCOL_VERSION
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from hopsworks_apigen import public

from . import conventions
from . import metrics as request_metrics
from .agui import RunStream, _resume_answer, _to_chat_request
from .context import HandlerContext, Interrupted, _question_fingerprint
from .evaluation import RunVerifier, env_eval_mode, parse_baggage
from .evaluation import active as eval_active
from .limits import _RequestSizeLimit, _resolve_limits
from .memory import TURN_ABANDONED, TURN_CLOSED, ChatMemory, MemoryEraseError
from .memory_config import memory_from_env
from .models import (
    PROTOCOL,
    PROTOCOL_VERSION,
    AgentError,
    AgentResponse,
    AgentSkill,
    Artifact,
    ChatRequest,
    ChatResponse,
    FeedbackRequest,
    ResumeAnswer,
    TextContent,
    new_conversation_id,
    new_response_id,
)
from .pending import EXPIRED_GRACE, RETENTION, _PendingQuestions, _ProcessPending
from .skills import DeploymentSkills
from .tracing import resolve_framework, setup_tracing, turn_span


if TYPE_CHECKING:
    from .a2a import A2AConfig


ChatHandler = Callable[..., Awaitable[ChatResponse | str] | ChatResponse | str]
StreamHandler = Callable[..., AsyncIterator["str | ChatResponse"]]


def _wants_context(handler: Callable[..., Any]) -> bool:
    """True when the handler declares a second positional parameter (the.

    HandlerContext), so ``def chat(request)`` and ``def chat(request, ctx)``
    both work.
    """
    try:
        params = [
            p
            for p in inspect.signature(handler).parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        return len(params) >= 2
    except (ValueError, TypeError):
        return False


class _NotGiven:
    """Marker for a constructor argument nobody passed.

    `memory=None` has to keep meaning "no memory", so it cannot also mean
    "decide for me": an agent that switched memory off in code must stay off
    when the deployment configures some.
    """

    def __repr__(self) -> str:  # pragma: no cover - debugging only
        return "<not given>"


NOT_GIVEN = _NotGiven()


#: conversations whose latest trace the app keeps in memory for feedback by conversation
LAST_TRACE_LIMIT = 10_000
# How long an AG-UI run may be silent before a comment line keeps the
# connection alive: a proxy in front (ingress-nginx: 60 s) closes a response
# it has not seen a byte of, and a long model call or a slow tool is longer.
# A comment is a transport frame every SSE reader drops; it never becomes an
# event.
SSE_KEEP_ALIVE_S = 15.0


class AgentApp(FastAPI):
    def __init__(
        self,
        name: str = "Hopsworks agent",
        description: str = "",
        version: str = "1.0.0",
        welcome_message: str | None = None,
        suggested_prompts: list[str] | None = None,
        placeholder: str | None = None,
        input_modalities: list[str] | None = None,
        output_modalities: list[str] | None = None,
        framework: str | None = None,
        tracing: bool | None = None,
        memory: ChatMemory | None | _NotGiven = NOT_GIVEN,
        tool_events: bool = False,
        graph: Any = None,
        platform: Any | None = None,
        allow_cors: bool = True,
        eval_per_request: bool = False,
        memory_routes: bool = True,
        a2a: bool | A2AConfig | None = None,
        skills: list[AgentSkill] | None = None,
        public_url: str | None = None,
        fetch_urls: list[str] | None = None,
        input_media_types: list[str] | None = None,
        output_media_types: list[str] | None = None,
        platform_skills: Sequence[str] | None = None,
        attachment_limits: dict[str, int] | None = None,
        **fastapi_kwargs: Any,
    ):
        super().__init__(title=name, description=description, **fastapi_kwargs)
        self._agent_name = name
        self._agent_description = description
        self._agent_version = version
        self._welcome_message = welcome_message
        self._suggested_prompts = suggested_prompts or []
        self._placeholder = placeholder
        self._input_modalities = input_modalities or ["text"]
        self._output_modalities = output_modalities or ["text"]
        # What the A2A Agent Card says beyond the fields above: the skills it
        # lists (one "chat" skill derived from the agent when none are given),
        # the base URL its interfaces are reachable at (the platform sets it;
        # otherwise it is read from each request), the hosts whose URLs a
        # caller may have the agent fetch (none by default: a URL part reaches
        # the handler as a URL), and the exact media types in and out when the
        # ones derived from the modalities are not right.
        self._skills = list(skills or [])
        self._public_url = public_url
        self._fetch_urls = [h.lower() for h in fetch_urls or []]
        self._input_media_types = input_media_types
        # How much one message may carry: published in the manifest for every
        # client to read, and the request size enforced at the door. See limits.py.
        self._attachment_limits = _resolve_limits(attachment_limits)
        self._output_media_types = output_media_types
        # Set when the pod was told to stop: /ready says so, and turns still
        # running get the drain window to finish (see _drain). The window is
        # counted from the stop signal when it reached the process (see
        # _install_stop_handlers), else from the lifespan's shutdown.
        self._draining = False
        self._drain_deadline: float | None = None
        self._drain_watchdog: asyncio.Task | None = None
        self._stop_handlers: list[tuple[int, Any]] = []
        self._streams_follow_drain = False
        # Records which conversation was with whom, for anyone later holding a
        # customer key and no way to find their conversations. Constructed
        # unconditionally but connects nothing until something identifies a
        # conversation, so an agent that never does pays for a field.
        from .identity import ConversationSubjectIndex

        self._subjects = ConversationSubjectIndex()

        # Whether this agent serves the memory routes at all: listing
        # conversations, reading a transcript, deleting a conversation or a
        # subject's facts. On, because that is what the chat panel's memory
        # view and a client's "new session" call use, and the credential that
        # opens them is the one that opens chat.
        #
        # Off is for an agent whose serving key reaches people who should not
        # have that reach -- a public end-user client holding the key, say.
        # There is no second credential to hand such a client: any serving key
        # for the project opens these routes, so the only way to withhold them
        # is not to serve them.
        self._memory_routes = memory_routes
        # Erases the Claude sessions past the message retention, from startup on.
        self._sessions_sweeper: asyncio.Task | None = None

        # report tool calls the framework makes as AG-UI tool calls, from its
        # tracing spans; off by default
        self._tool_events = tool_events
        self._auto_tool_events = False

        # optional agent structure graph (e.g. agent.get_graph() for a compiled
        # LangGraph) served at /v1/graph for the chat panel's Graph tab
        from .graph import to_graph_spec

        self._graph_spec = to_graph_spec(graph)

        # End-user feedback, relayed to Hopsworks over the deployment's own
        # credential. The last trace of each conversation is remembered so a
        # client that never kept the trace id can still name the turn.
        from .platform import PlatformClient

        self._platform = platform if platform is not None else PlatformClient()
        self._last_trace: OrderedDict[str, str] = OrderedDict()
        # Evaluation trials' bindings, by trial conversation; see _resolve_subject.
        self._trial_subjects: _BoundedDict = _BoundedDict(LAST_TRACE_LIMIT)
        # What each paused conversation waits on, when the memory store does
        # not keep it (no memory, or one that is not shared). In this process
        # only: a resume another replica or a restarted pod receives is then
        # refused, since answers nobody asked for must not reach the handler.
        self._local_pending = _ProcessPending()

        # framework: explicit arg > AGENT_FRAMEWORK env (platform-injected) >
        # 'custom'. Drives which OpenInference instrumentor tracing activates.
        self.framework = resolve_framework(framework)
        self.platform_skills = DeploymentSkills(
            platform_skills, framework=self.framework
        )
        # platform-injected when the deployment runs with tools mocked or
        # pointed at scratch resources; reported in the manifest so an eval
        # runner can verify it rather than trust a naming convention
        self._eval_mode = env_eval_mode()
        # The agent's declaration that its tools consult
        # evaluation.in_evaluation() per turn, so one deployment can serve
        # customers and be evaluated at once. Only the author can make that
        # promise, hence an argument and not a default. Irrelevant under
        # EVAL_MODE, which makes every turn an evaluation regardless.
        self._eval_per_request = eval_per_request
        # Verifies a claimed run with Hopsworks before a turn is treated as an
        # evaluation; see evaluation.py for why a bare header is not enough.
        self._eval_verifier = RunVerifier()

        # The stop signal starts the drain budget; the lifespan's shutdown is
        # where the turns still running are waited for. Registered before the
        # span flush below, since FastAPI runs shutdown handlers in order and
        # a drained turn's spans must be flushed after it ends.
        @self.on_event("startup")
        async def _watch_for_stop() -> None:  # pragma: no cover - lifespan hook
            self._install_stop_handlers()

        @self.on_event("shutdown")
        async def _drain_turns() -> None:  # pragma: no cover - lifespan hook
            try:
                await self._drain()
            finally:
                self._restore_stop_handlers()

        @self.on_event("startup")
        async def _sweep_sessions() -> None:  # pragma: no cover - lifespan hook
            self._sessions_sweeper = asyncio.ensure_future(self._sweep_sessions())

        @self.on_event("shutdown")
        async def _stop_sweeping() -> None:  # pragma: no cover - lifespan hook
            if self._sessions_sweeper is not None:
                self._sessions_sweeper.cancel()

        # tracing: None auto-detects from the platform-injected OTLP endpoint
        # env var (set iff tracing is enabled on the deployment)
        self.tracer_provider = setup_tracing(self.framework, enabled=tracing)
        if self.tracer_provider is not None:
            # The batch processor exports on its own thread, so the last turn's
            # spans can still be queued when the pod is told to stop. SIGTERM ends
            # the lifespan before the process exits, which is the last point at
            # which the queue can be drained in an orderly way -- the SDK's own
            # atexit hook runs later, and after the event loop is gone.
            @self.on_event("shutdown")
            async def _flush_spans() -> None:  # pragma: no cover - lifespan hook
                import logging  # noqa: PLC0415 -- the module's one logger use

                try:
                    await asyncio.to_thread(self.tracer_provider.force_flush, 5000)
                except Exception:  # noqa: BLE001 -- shutdown must not raise
                    logging.getLogger(__name__).debug(
                        "could not flush spans on shutdown", exc_info=True
                    )

        # optional conversation memory: the user message is recorded when the
        # turn opens and the reply when it closes, so a failed turn is marked
        # abandoned rather than leaving a question with no answer. Handlers read
        # history with self.memory.get(request.conversation_id). Skip it if your
        # framework persists state itself (e.g. a LangGraph checkpointer).
        # Code wins over configuration. An explicit store is used as passed,
        # an explicit None stays off, and only an agent that said nothing takes
        # the deployment's policy (AGENT_MEMORY_CONFIG) -- which is what lets an
        # agent be given memory without editing it. Reading it is still the
        # handler's call: see memory_config for why that cannot be automatic.
        if isinstance(memory, _NotGiven):
            self.memory = memory_from_env()
            self._memory_source = "deployment" if self.memory is not None else None
        else:
            self.memory = memory
            self._memory_source = "code" if memory is not None else None
        self._chat_handler: ChatHandler | None = None
        self._stream_handler: StreamHandler | None = None

        # A private agent (memory_routes=False) keeps each caller's
        # conversations, memory and open questions apart: every id is
        # namespaced by the caller the gateway named, at the stores, and a
        # request that names no caller is refused at the door. See scope.py.
        self._private = not memory_routes
        if not memory_routes:
            from .scope import _PrincipalGate, _ScopedMemory, _ScopedPending

            if self.memory is not None:
                self.memory = _ScopedMemory(self.memory)
            self._local_pending = _ScopedPending(self._local_pending)
            self.add_middleware(_PrincipalGate)

        # when tool events are on and tracing is active, auto-emit tool events
        # from the framework's spans so tool calls show up with zero agent code
        if self._tool_events and self.tracer_provider is not None:
            from .autoevents import install_auto_tool_events

            self._auto_tool_events = install_auto_tool_events(self.tracer_provider)

        # Added before CORS so CORS wraps it: a refusal for size still carries
        # the headers a browser needs to read it.
        self.add_middleware(
            _RequestSizeLimit, max_bytes=self._attachment_limits["max_request_bytes"]
        )

        if allow_cors:
            self.add_middleware(
                CORSMiddleware,
                allow_origins=["*"],
                allow_methods=["*"],
                allow_headers=["*"],
            )

        # Added last so it wraps the others: a turn is timed from its first
        # byte to its last, refusals included.
        self._serves_metrics = request_metrics._register()
        # what the deployment is called, so the series of a model's predictor
        # and an agent's are told apart the same way
        self._metrics_name = os.environ.get("DEPLOYMENT_NAME") or name
        if self._serves_metrics:
            self.add_middleware(
                request_metrics._RequestTimer, model_name=self._metrics_name
            )

        self._register_routes()

        # A2A: the Agent Card and the JSON-RPC and REST bindings, on the same
        # turn pipeline. Off removes them all; nothing else changes. Unsaid,
        # it is on when the a2a-sdk package is there and off, with a line in
        # the log and the manifest, when it is not: an environment that
        # upgraded hopsworks without the agents extra keeps its AG-UI agent.
        self._a2a: Any = None
        self._a2a_missing = False
        # why A2A is off although nobody turned it off, for the manifest
        self._a2a_off_reason: str | None = None
        if a2a is None or a2a:
            try:
                from .a2a import A2AConfig, A2AServer, _NoDatabase
            except ModuleNotFoundError as err:
                if a2a is not None or (err.name or "").split(".")[0] != "a2a":
                    raise
                self._a2a_missing = True
                import logging  # noqa: PLC0415

                logging.getLogger(__name__).warning(
                    "a2a-sdk is not installed, so this agent serves no Agent Card "
                    "and no A2A routes; install hopsworks[agents] to serve A2A"
                )
                self._a2a_off_reason = "sdk_missing"
            else:
                try:
                    self._a2a = A2AServer(
                        self, a2a if isinstance(a2a, A2AConfig) else A2AConfig()
                    )
                except _NoDatabase as off:
                    # Durable tasks are what a deployment's A2A promises, and
                    # this one has nowhere to keep them. Memory is never a
                    # silent fallback: the author chooses it, or A2A is off.
                    self._a2a_off_reason = off.reason
                    import logging  # noqa: PLC0415

                    logging.getLogger(__name__).warning(
                        "this deployment cannot keep A2A tasks in the project's "
                        "online database (%s), so the agent serves no Agent Card "
                        "and no A2A routes; give the project an online feature "
                        "store and the environment hopsworks[agents-memory], or "
                        'pass a2a=A2AConfig(task_store="memory") to keep tasks '
                        "in the process, per replica",
                        off.reason,
                    )
                else:

                    @self.on_event("startup")
                    async def _start_a2a() -> None:  # pragma: no cover - lifespan hook
                        await self._a2a._start()

                    @self.on_event("shutdown")
                    async def _stop_a2a() -> None:  # pragma: no cover - lifespan hook
                        await self._a2a._stop()

    # ── handler decorators ────────────────────────────────────────────────

    @public
    def chat(self, handler: ChatHandler) -> ChatHandler:
        """Register the chat handler.

        The handler receives a :class:`ChatRequest` whose ``conversation_id``
        is always set (generated on the first turn) and returns a
        :class:`ChatResponse` (see :class:`AgentResponse`) or a plain string.
        """
        self._chat_handler = handler
        return handler

    @public
    def stream(self, handler: StreamHandler) -> StreamHandler:
        """Register a streaming handler: an async generator yielding text.

        deltas (``str``). Optionally yield a final :class:`ChatResponse` to
        attach citations/usage/metadata to the completed message.

        Registering a stream handler turns on the ``streaming`` capability;
        if no plain chat handler is registered, ``/v1/chat`` is served by
        collecting the stream.
        """
        self._stream_handler = handler
        return handler

    @public
    def memory_tools(self, framework: str | None = None, include=None) -> list[Any]:
        """Framework-native ``remember`` / ``recall`` / ``forget`` / ``search`` tools.

        Add them to your agent's tool list yourself — the SDK cannot reach into
        an arbitrary framework's tools, and appending to them behind your back
        would be worse than asking::

            agent = create_react_agent(llm, [*tools, *app.memory_tools()])

        Defaults to the app's detected framework. ``include`` registers a
        subset by name, e.g. ``include=("recall", "search")`` for an agent that
        must not let the model write subject-scoped state — see
        :func:`~hopsworks_agents.protocol.tools.memory_tools`.
        """
        from .tools import memory_tools as _memory_tools

        return _memory_tools(framework or self.framework, include=include)

    @public
    def identity_tools(self, framework: str | None = None) -> list[Any]:
        """Framework-native ``identify`` tool, for agents that ask who they are with.

        Registered separately from :meth:`memory_tools` on purpose::

            agent = create_react_agent(llm, [*tools, *app.identity_tools()])

        What it records is what a traces view will show as the person on the
        other end of the conversation, and the caller is a model reading text a
        user typed. It labels only: an agent that must act on a verified
        identity should check the claim itself and call
        ``ctx.rebind_subject()``.
        """
        from .tools import identity_tools as _identity_tools

        return _identity_tools(framework or self.framework)

    # ── internals ─────────────────────────────────────────────────────────

    def _memory_capabilities(self) -> dict[str, Any]:
        """Which memory tiers this agent has, so the panel lights up the right.

        inspector views instead of guessing.

        The wire names predate the vocabulary the UI now uses: ``summary`` is
        short-term memory, ``state`` is semantic memory and ``search`` is
        episodic memory. They stay as they are — clients key off them.
        """
        if self.memory is None:
            return {
                "conversation_history": False,
                "summary": False,
                "state": False,
                "search": False,
                "source": None,
            }
        return {
            "source": self._memory_source,
            "conversation_history": True,
            "summary": getattr(self.memory, "_summarize", None) is not None,
            "state": bool(getattr(self.memory, "_long_term", False)),
            "search": getattr(self.memory, "_vector_store", None) is not None,
        }

    def _manifest(self) -> dict[str, Any]:
        """What this agent is and what it can do, for a client to discover it.

        AG-UI defines no discovery endpoint, so the manifest is ours, but its
        ``capabilities`` are AG-UI's ``AgentCapabilities``: a TypeScript client
        can hand them out of ``getCapabilities()`` as they are.
        What only Hopsworks reads is under ``capabilities.custom.hopsworks``,
        where ``streaming`` still means a stream handler is registered, so the
        answer arrives token by token rather than whole.
        """
        streaming = self._stream_handler is not None
        endpoints: dict[str, str] = {"run": "/v1/run", "chat": "/v1/chat"}
        if self.memory is not None and self._memory_routes:
            # server-managed history is available: clients can list/clear it
            endpoints["conversations"] = "/v1/conversations"
            if getattr(self.memory, "_long_term", False):
                # durable per-subject memory is inspectable and deletable
                endpoints["subjects"] = "/v1/subjects"
        if self._graph_spec is not None:
            endpoints["graph"] = "/v1/graph"
        # always served: a chat UI built on the gateway has nowhere else to send a verdict
        endpoints["feedback"] = "/v1/feedback"
        if self._a2a is not None:
            endpoints.update(self._a2a._endpoints())
        hopsworks: dict[str, Any] = {
            # Whether this agent is also an A2A agent, with what, so the UI,
            # the evaluation runner and the loadtest can tell one on an older
            # SDK from one that opted out.
            "a2a": self._a2a._capabilities()
            if self._a2a is not None
            else {"enabled": False, "reason": self._a2a_off_reason}
            if self._a2a_off_reason
            else {"enabled": False},
            "streaming": streaming,
            # protocol-level statement that history is server-side. The
            # per-tier detail is under "memory" below; this was previously
            # hardcoded True even with no store configured, which was wrong.
            "conversation_history": self.memory is not None,
            "memory": self._memory_capabilities(),
            # server-side history is inspectable/clearable via the endpoints
            "conversation_management": self.memory is not None,
            "attachments": any(m != "text" for m in self._input_modalities),
            "input_modalities": self._input_modalities,
            "output_modalities": self._output_modalities,
            # How many files a message may attach and how large; a client
            # refuses a file by these before sending it. Absent means an SDK
            # that declared none and enforced none.
            "attachment_limits": dict(self._attachment_limits),
            "citations": False,
            "tool_events": self._tool_events,
            # a structure graph is available to visualize the agent
            "graph": self._graph_spec is not None,
            # end users can rate a turn through the agent itself
            "feedback": True,
            # This agent continues an incoming W3C trace context and
            # propagates hopsworks.eval.* baggage onto its spans, so a
            # caller that generated the traceparent can find the trace
            # afterwards. False means tracing is off on the deployment;
            # *absent* means an SDK too old to do it at all. The eval
            # runner checks this before running a suite, rather than
            # discovering afterwards that every trial points at a trace
            # that was never created.
            "trace_correlation": self.tracer_provider is not None,
            # Running with tools mocked or pointed at scratch resources.
            # Lets the runner refuse to fire a sandboxed suite — one full
            # of injection and exfiltration attempts — at a deployment
            # whose tools can still mutate production systems.
            "eval_mode": self._eval_mode,
            # This agent reads hopsworks.eval.* baggage and skips its
            # production side effects for a turn that belongs to a
            # verified run — so a sandboxed suite may be fired at it even
            # while it serves real traffic. The runner accepts either this
            # or eval_mode.
            "eval_per_request": self._eval_per_request,
        }
        inputs = set(self._input_modalities)
        outputs = set(self._output_modalities)
        capabilities = AgentCapabilities.model_validate(
            {
                "identity": {
                    "name": self._agent_name,
                    "description": self._agent_description,
                    "version": self._agent_version,
                    "provider": "hopsworks",
                },
                "transport": {"streaming": True},
                "multimodal": {
                    "input": {
                        "image": "image" in inputs,
                        "audio": "audio" in inputs,
                        "file": "file" in inputs,
                    },
                    "output": {
                        "image": "image" in outputs,
                        "audio": "audio" in outputs,
                    },
                },
                "state": {
                    "memory": self.memory is not None,
                    "persistent_state": bool(getattr(self.memory, "_long_term", False)),
                },
                "human_in_the_loop": {"feedback": True},
                "custom": {"hopsworks": hopsworks},
            }
        )
        return {
            "protocol": PROTOCOL,
            "protocol_version": AGUI_PROTOCOL_VERSION,
            "hopsworks_version": PROTOCOL_VERSION,
            "agent": {
                "name": self._agent_name,
                "description": self._agent_description,
                "version": self._agent_version,
                "framework": self.framework,
            },
            "endpoints": endpoints,
            "capabilities": capabilities.model_dump(by_alias=True, exclude_none=True),
            "ui": {
                "welcome_message": self._welcome_message,
                "suggested_prompts": self._suggested_prompts,
                "placeholder": self._placeholder,
                "allow_markdown": True,
            },
        }

    def _turn_span_name(self) -> str:
        # OTel GenAI convention: "{operation} {target}"
        return f"{conventions.OPERATION_INVOKE_AGENT} {self._agent_name}"

    def _turn_span_attributes(self, ctx: HandlerContext) -> dict[str, Any]:
        """What is known before the handler runs.

        ``input.value`` matters more than it looks: it is the sidecar's
        last-resort message source, so a root span that sets it produces a
        correct transcript with no sidecar change — and retires the
        reconstruct-the-root-span-from-its-children heuristics for SDK agents.
        """
        attributes: dict[str, Any] = {
            conventions.SPAN_KIND: conventions.SPAN_KIND_AGENT,
            conventions.GEN_AI_OPERATION_NAME: conventions.OPERATION_INVOKE_AGENT,
            conventions.GEN_AI_AGENT_NAME: self._agent_name,
            conventions.GEN_AI_AGENT_VERSION: self._agent_version,
            conventions.GEN_AI_CONVERSATION_ID: ctx.conversation_id,
            conventions.CONVERSATION_ID: ctx.conversation_id,
            conventions.FRAMEWORK: ctx.framework,
        }
        if ctx.has_subject:
            # only when the client asserted one. The per-conversation fallback
            # is not an end user, and stamping it here would publish a
            # conversation id as somebody's identity.
            attributes[conventions.USER_ID] = ctx.subject
        if ctx.message_id:
            attributes[conventions.MESSAGE_ID] = ctx.message_id
        if ctx.deployment_id:
            attributes[conventions.DEPLOYMENT_ID] = ctx.deployment_id
        if ctx.request.resume:
            attributes[conventions.TURN_RESUMED] = [
                f"{a.interrupt_id}:{a.status}" for a in ctx.request.resume
            ]
        text = ctx.request.text
        if text:
            attributes[conventions.INPUT_VALUE] = text
        return attributes

    def _prepare(self, request: ChatRequest, protocol: str = "chat") -> HandlerContext:
        # handlers can always rely on conversation_id being present
        if not request.conversation_id:
            request.conversation_id = new_conversation_id()
        if request.message.id is None:
            from .models import new_message_id

            request.message.id = new_message_id()
        from .memory import new_turn_id

        # the response id is generated up front so ctx.response_id matches the
        # id on the response the client ultimately receives (correlation)
        ctx = HandlerContext(
            request=request,
            memory=self.memory,
            framework=self.framework,
            response_id=new_response_id(),
            turn_id=new_turn_id(),
            subject=getattr(request, "subject", None),
            subjects=self._subjects,
            trial_subjects=self._trial_subjects,
        )
        ctx.protocol = protocol
        ctx._a2a = self._a2a
        ctx._private = self._private
        return ctx

    async def _attach_evaluation(
        self, ctx: HandlerContext, headers: Any
    ) -> AgentError | None:
        """Decide whether this turn is an evaluation, from the request's baggage.

        Returns the refusal to send, or None to proceed. Called before the turn
        opens, so a refused trial records nothing — not even the question.

        The environment wins: under EVAL_MODE every turn is already an
        evaluation and the ids are kept only so ctx.evaluation can say which.
        Otherwise the baggage counts only if the app declared eval_per_request
        (an agent that never said its tools check would run them for real) and
        the run checks out with Hopsworks (a header anyone can send must not
        be enough to make the agent claim success while doing nothing).
        """
        trial = parse_baggage(headers)
        if trial is None:
            return None
        if self._eval_mode:
            ctx.evaluation = trial
            ctx._eval_labelled = True
            return None
        verified = await asyncio.to_thread(self._eval_verifier.verify, trial)
        if not self._eval_per_request:
            # The agent never promised that its tools check, so the turn is served
            # exactly as a customer's -- but if Hopsworks knows the run, the trace
            # is still a trial and is labelled as one. That is how a read-only
            # suite shows up as a run rather than as traffic. An id nobody can
            # vouch for labels nothing.
            ctx._eval_labelled = verified
            return None
        if not verified:
            return AgentError(
                f"Evaluation run {trial.run_id} could not be verified with "
                "Hopsworks, so this turn was not run: an unverified trial would "
                "either reach production systems or misreport what it did.",
                "eval_unverified",
                403,
            )
        ctx.evaluation = trial
        ctx._eval_labelled = True
        return None

    async def _resolve_subject(self, ctx: HandlerContext) -> None:
        """Fill in the person this conversation was bound to, when the client did not.

        A turn carries whatever the client asserted, and a client that reloaded
        has forgotten even that -- while an agent that identified the caller on
        an earlier turn bound durable memory to a subject the client was never
        told. Without this the next turn falls back to the conversation id, and
        the facts the agent filed under the person it worked out are invisible
        to every turn after the one that learned them.

        The store is the only thing that can answer it, so this is one read
        before the turn opens, and only for a turn that asserted no subject.
        """
        if ctx.has_subject:
            # The client said who this is, which is the one identity that actually
            # keys durable memory -- and it reached the span and nothing else, so
            # the traces table, feedback by user and failure analysis by user all
            # showed nothing while memory quietly followed the person. Recorded
            # here as the client's claim, which is what subject_source is for.
            if ctx.subject_source == "client":
                ctx.record_subject(ctx.subject, source="client")
            return
        if ctx._in_trial:
            # A trial's binding is kept in this process rather than read from the
            # store, which files a trial's messages under the trial so they never
            # join the person's own. Held here, the next turn of the trial finds the
            # person turn one identified, as the next turn of a real conversation
            # does. A deployment scaled to several replicas may send the next turn
            # elsewhere, which leaves it unbound as before.
            bound = self._trial_subjects.get(ctx.conversation_id)
            if bound:
                ctx.subject = bound
                ctx.has_subject = True
                ctx.subject_source = "conversation"
            return
        if self.memory is None:
            return
        try:
            subject = await asyncio.to_thread(
                self.memory.conversation_subject, ctx.conversation_id
            )
        except Exception:  # noqa: BLE001 -- memory must never break a turn
            import logging  # noqa: PLC0415 -- the module's one logger use

            logging.getLogger(__name__).exception(
                "Failed to read the conversation's subject"
            )
            return
        # A store with no per-row subject answers None, and a conversation
        # nobody identified answers with the fallback it was filed under.
        if not subject or subject == ctx.conversation_id:
            return
        ctx.subject = subject
        ctx.has_subject = True
        # the server's own record: neither the client's assertion nor a fallback
        ctx.subject_source = "conversation"

    async def _open_turn(self, ctx: HandlerContext) -> None:
        """Record the user message and open the turn, before the handler runs.

        Writing it up front is what lets a handler read back the message it is
        answering, and (from Phase 2) lets anything the agent remembers point at
        the turn that caused it. The row is invisible to ``get()`` until the
        turn closes, so an in-flight turn never shows up as a question with no
        answer.
        """
        if self.memory is None:
            return
        # A message with no text is still a message. Skipped, the turn never
        # opened, so neither the question nor the answer was recorded and a
        # conversation of photographs read back as empty. What goes in the
        # transcript is the text when there is any, and otherwise a note of
        # what arrived instead.
        recorded = ctx.request.text or _describe_parts(ctx.request)
        if not recorded:
            return
        try:
            await asyncio.to_thread(
                self.memory.begin_turn,
                ctx.conversation_id,
                ctx.turn_id,
                "user",
                recorded,
                message_id=ctx.message_id,
                subject=ctx._stamp_subject,
            )
            ctx._turn_open = True
        except Exception:  # noqa: BLE001 — memory must never break a turn
            import logging

            logging.getLogger(__name__).exception("Failed to open memory turn")

    async def _finalize_turn(
        self, ctx: HandlerContext, response: ChatResponse | None
    ) -> None:
        """Close the turn. Must run on every exit path, including failures.

        The pre-inserted user message makes this obligatory rather than
        housekeeping: skip it and the store keeps a question whose answer never
        arrived, which then reappears as history on the next turn.
        """
        # Answered only when the turn completed: a handler that reported the turn
        # failed has not answered, so the question goes back to the person rather
        # than leaving them a 409 nothing_to_resume on their retry.
        await self._settle_pending(
            ctx, answered=response is not None and response.status == "completed"
        )
        # Whatever the turn's outcome: the transcript holds what the model saw,
        # and a failed turn resumed without it would start from an older one.
        await self._save_sessions(ctx)
        if self.memory is None or not ctx._turn_open:
            return
        ctx._turn_open = False
        try:
            completed = response is not None and response.status == "completed"
            if completed:
                await asyncio.to_thread(self._write_turn_items, ctx, response)
            await asyncio.to_thread(
                self.memory.end_turn,
                ctx.conversation_id,
                ctx.turn_id,
                status=TURN_CLOSED if completed else TURN_ABANDONED,
            )
            # After the last token: summarizing and embedding cost request
            # duration, never time-to-answer. Both are awaited rather than
            # fired off, because a scale-to-zero pod would take an un-awaited
            # task with it.
            if completed:
                await self.memory.ingest_turn(ctx.conversation_id, ctx.turn_id)
                await self.memory.maybe_summarize(ctx.conversation_id)
            await asyncio.to_thread(self.memory.maybe_reap)
        except Exception:  # noqa: BLE001 — memory failures must not break chat
            import logging

            logging.getLogger(__name__).exception("Failed to finalize memory turn")

    async def _save_sessions(self, ctx: HandlerContext) -> None:
        """Save the Claude sessions the turn ran in, once its handler has returned; at most once per turn.

        A `def` handler goes on in its worker thread after a client hangs up, with the CLI still writing the transcript, so the copy waits for it.
        """
        if ctx._close_claude_sessions_if_none():
            # A handler that opens a session after this is refused rather than
            # left holding the conversation with nothing to release it.
            return
        import logging

        logger = logging.getLogger(__name__)
        if not ctx._handler_returned.is_set():
            returned = await asyncio.to_thread(
                ctx._handler_returned.wait, self._drain_window()
            )
            if not returned:
                logger.warning(
                    "Not saving the Claude sessions of turn %s: its handler is "
                    "still running",
                    ctx.turn_id,
                )
                ctx._release_claude_sessions()
                return
        try:
            await asyncio.to_thread(ctx._save_claude_sessions)
        except Exception:  # noqa: BLE001 -- saving must never break a turn
            logger.exception("Failed to save Claude sessions")
            ctx._release_claude_sessions()

    async def _sweep_sessions(self, interval_s: float = 3600) -> None:
        """Erase the stored Claude sessions past the message retention, at startup and then hourly.

        From startup rather than after a turn, so that a deployment nobody talks to still erases them while it runs, and whether or not it has memory now.
        A session restored after its retention is erased then too.
        """
        from .harness_sessions import _prune

        while True:
            # With memory off, or none configured now, each session goes by the
            # expiry it was saved with.
            retention = getattr(self.memory, "_message_retention", None)
            try:
                await asyncio.to_thread(
                    _prune, retention if isinstance(retention, int) else None
                )
            except Exception:  # noqa: BLE001 -- the next sweep tries again
                import logging

                logging.getLogger(__name__).exception(
                    "Failed to erase expired Claude sessions"
                )
            await asyncio.sleep(interval_s)

    def _write_turn_items(self, ctx: HandlerContext, response: ChatResponse) -> None:
        """Assistant reply + any tool events, in emission order."""
        for event in ctx._recorded_events:
            self.memory.record_item(
                ctx.conversation_id,
                ctx.turn_id,
                "tool",
                json.dumps(event),
                memory_type="event",
                message_id=ctx.message_id,
                subject=ctx._stamp_subject,
            )
        answer = "".join(
            part.text for part in response.message.content if part.type == "text"
        )
        if answer:
            self.memory.record_item(
                ctx.conversation_id,
                ctx.turn_id,
                "assistant",
                answer,
                message_id=ctx.message_id,
                subject=ctx._stamp_subject,
            )

    def _finalize(
        self, result: ChatResponse | str, ctx: HandlerContext
    ) -> ChatResponse:
        from .models import AgentResponse

        response = AgentResponse.text(result) if isinstance(result, str) else result
        if not response.conversation_id:
            response.conversation_id = ctx.conversation_id
        response.id = ctx.response_id
        # non-streaming tool events (buffered on the context) ride on metadata
        if ctx._event_buffer:
            response.metadata.setdefault("tool_events", ctx._event_buffer)
        # artifact chunks emitted with no transport to stream them: assembled
        # into whole artifacts next to the ones the handler returned
        if ctx._artifact_buffer:
            response.artifacts.extend(_assemble_artifacts(ctx._artifact_buffer))
            ctx._artifact_buffer = []
        # Which subject this turn's memory was actually keyed on. Only reported
        # when the agent identified the user itself (rebind_subject): the client
        # already knows the subject it asserted, but it cannot know one the
        # agent derived mid-turn — and without this a memory inspector reads the
        # subject it sent, finds an empty bucket, and reports "nothing stored"
        # about a user the agent has been happily remembering.
        if ctx.subject_source == "app":
            response.metadata.setdefault("subject", ctx.subject)
        _annotate_span(ctx, response)
        self._remember_trace(response)
        return response

    def _merge_stream_result(
        self,
        chunks: list[str],
        final: ChatResponse | None,
        ctx: HandlerContext,
    ) -> ChatResponse:
        """A final ChatResponse yielded by a stream handler may carry only.

        citations/usage; fill its text from the streamed chunks when empty.
        """
        if final is None:
            return self._finalize("".join(chunks), ctx)
        if contentful(final):
            streamed = "".join(chunks)
            has_text = any(
                part.type == "text" and part.text for part in final.message.content
            )
            if streamed and not has_text:
                # final carried only non-text parts: keep the streamed text too
                from .models import TextContent

                final.message.content.insert(0, TextContent(text=streamed))
            return self._finalize(final, ctx)
        # The final response carried no content, so the streamed chunks are the
        # answer — but everything else about the turn is still the handler's
        # verdict on it. Its status most of all: a handler that streams a
        # partial answer and then yields ChatResponse(status="failed") is
        # reporting a failure, and building a fresh completed response over it
        # told the caller, the memory and the span that the turn went fine.
        #
        # Carried before finalization, not after, so the status the span records
        # and the answer the memory stores are the ones the handler meant.
        # _finalize only fills in what is missing (tool_events, trace_id, the
        # resolved subject), so the handler's own keys still win.
        from .models import AgentResponse

        merged = AgentResponse.text("".join(chunks))
        merged.status = final.status
        merged.citations = final.citations
        merged.usage = final.usage
        merged.metadata = {**final.metadata}
        merged.artifacts = list(final.artifacts)
        if final.conversation_id:
            merged.conversation_id = final.conversation_id
        return self._finalize(merged, ctx)

    def _invoke_stream(self, ctx: HandlerContext) -> AsyncIterator[str | ChatResponse]:
        assert self._stream_handler is not None
        stream = (
            self._stream_handler(ctx.request, ctx)
            if _wants_context(self._stream_handler)
            else self._stream_handler(ctx.request)
        )
        return self._then_pause(stream, ctx)

    @staticmethod
    async def _then_pause(
        stream: AsyncIterator[str | ChatResponse], ctx: HandlerContext
    ) -> AsyncIterator[str | ChatResponse]:
        """The handler's stream, ending in a pause when a tool of the turn left a question for a person."""
        async for item in stream:
            yield item
        if ctx._deferred_interrupts:
            raise Interrupted(list(ctx._deferred_interrupts))

    async def _run_chat(self, ctx: HandlerContext) -> ChatResponse:
        from .autoevents import current_context

        token = current_context.set(ctx)
        try:
            if self._chat_handler is not None:
                handler = self._chat_handler
                call = (
                    (lambda: handler(ctx.request, ctx))
                    if _wants_context(handler)
                    else (lambda: handler(ctx.request))
                )
                if inspect.iscoroutinefunction(handler):
                    result = await call()
                else:
                    # A plain `def` handler is the documented form, and what it
                    # does is a blocking model or tool call lasting seconds.
                    # Called inline it holds the event loop for the whole turn:
                    # every other conversation waits, and so do /health and
                    # /ready — a liveness probe that times out restarts the pod
                    # in the middle of someone's chat. asyncio.to_thread copies
                    # the context, so current_context, the turn's span and the
                    # tool-event buffer are all visible inside the thread.
                    ctx._handler_returned.clear()

                    def call_in_thread() -> Any:
                        try:
                            return call()
                        finally:
                            ctx._handler_returned.set()

                    result = await asyncio.to_thread(call_in_thread)
                if inspect.isawaitable(result):
                    # a sync function that returned a coroutine: it has not
                    # started, so awaiting it here runs it on the loop
                    result = await result
                if ctx._deferred_interrupts:
                    # a tool of the turn has a question for a person, asked
                    # where raising would not have reached this handler
                    raise Interrupted(list(ctx._deferred_interrupts))
                # The handler returned: tool spans a stream helper it left open
                # still holds belong in this turn's events.
                ctx._helper_calls._stop()
                return self._finalize(result, ctx)
            # collect the stream into a single response
            chunks: list[str] = []
            final: ChatResponse | None = None
            async for item in self._invoke_stream(ctx):
                if isinstance(item, ChatResponse):
                    final = item
                else:
                    chunks.append(item)
            ctx._helper_calls._stop()
            return self._merge_stream_result(chunks, final, ctx)
        finally:
            current_context.reset(token)

    def _pending_store(self) -> _PendingQuestions:
        """Where paused conversations are kept: the memory store's, when it has one."""
        shared = self.memory._pending_questions() if self.memory is not None else None
        return shared if shared is not None else self._local_pending

    @staticmethod
    def _conversation_key(conversation_id: str | None) -> str | None:
        """A conversation's own pending key: its id, once it is known to name no task's record.

        Raises:
            AgentError: The id carries a control character, which only a task's
                key may (``pending.TASK_KEY_SEPARATOR``).
        """
        from .models import _printable  # noqa: PLC0415

        if conversation_id and not _printable(conversation_id):
            raise AgentError(
                "The conversation id may not carry control characters.",
                "invalid_request",
                422,
            )
        return conversation_id

    async def _check_resume(
        self,
        pending_key: str | None,
        answers: list[ResumeAnswer],
        run_id: str | None,
    ) -> ChatRequest | None:
        """The paused request a resume replays, with every answer it has, after checking and claiming it.

        The record is the one under ``pending_key``: the conversation's own on
        the chat and AG-UI routes, a task's over A2A, where one context may
        hold several paused tasks (``pending._task_key``); the turn settles
        the same key when it ends.
        The replay is the request the turn paused on, not the resume's own: the
        handler is asked the same thing again, with the same context, metadata,
        state and history, and only the answers are new. A client answering a
        question sends just the answers.

        A turn that asks twice pauses twice, and a client answers only what is
        open, as AG-UI asks; the answers from earlier pauses are kept with the
        paused request and handed back, since the replay asks those questions
        again too.

        AG-UI asks a resume to answer every open interrupt and nothing else, and
        a question past its expiry cannot be answered any more. The record is
        claimed before the replay runs, so that two replicas handed the same
        answer do not both run the action it approves; ``_settle_pending``
        deletes it when the turn completes and gives it back when it does not.
        Returns None when the request resumes nothing.

        Raises:
            AgentError: The conversation is not paused (it never was, it was
                answered already, or its record is gone with a restarted pod),
                another resume holds it, the answers leave a question open,
                answer one that was not asked or answer one that has expired,
                or the store could not be read.
        """
        if not answers:
            return None
        store = self._pending_store()
        try:
            pending = await asyncio.to_thread(store._get, pending_key or "")
        except Exception as err:  # noqa: BLE001 -- said to the client, retryable
            raise AgentError(
                "The agent could not read what this conversation is waiting on.",
                "pending_unavailable",
                503,
            ) from err
        if pending is None:
            # Unchecked answers would be consumed by ctx.interrupt() without
            # pausing: a fresh or finished conversation could approve an
            # action nobody was asked about, and repeat it.
            raise AgentError(
                "The resume answers questions this conversation is not waiting "
                "on: it was never paused, it was answered already, or the agent "
                "restarted since. Send the message again instead.",
                "nothing_to_resume",
                409,
            )
        if pending.claimed:
            raise _resume_in_progress()
        record = json.loads(pending.record)
        paused = _restore_request(record["request"])
        expires: dict[str, str | None] = record["expires"]
        asked: dict[str, str] = record.get("asked") or {}
        earlier = {a.interrupt_id: a for a in paused.resume}
        # each answer carries what it answers, so the replay takes it for that question only
        answers = [
            a.model_copy(update={"asked": asked.get(a.interrupt_id)})
            for a in answers
            if a.interrupt_id not in earlier
        ]
        asked = set(expires)
        answered = {answer.interrupt_id for answer in answers}
        if asked - answered:
            raise AgentError(
                "The resume leaves these questions unanswered: "
                + ", ".join(sorted(asked - answered)),
                "unanswered_interrupts",
                400,
            )
        if answered - asked:
            raise AgentError(
                "The resume answers questions this conversation was not asked: "
                + ", ".join(sorted(answered - asked)),
                "unknown_interrupt",
                400,
            )
        now = datetime.now(timezone.utc)
        expired = sorted(i for i, at in expires.items() if at and _before(at, now))
        if expired:
            raise AgentError(
                "These questions expired before they were answered: "
                + ", ".join(expired),
                "interrupt_expired",
                400,
            )
        try:
            claimed = await asyncio.to_thread(
                store._claim, pending_key or "", pending.version
            )
        except Exception as err:  # noqa: BLE001
            raise AgentError(
                "The agent could not take up the answers just now.",
                "pending_unavailable",
                503,
            ) from err
        if not claimed:
            raise _resume_in_progress()
        return paused.model_copy(
            update={"resume": [*earlier.values(), *answers], "run_id": run_id}
        )

    async def _pause(
        self, ctx: HandlerContext, span: Any, interrupts: list[dict]
    ) -> AgentError | None:
        """Record what the conversation now waits on, and say so on the span.

        Returns the error to end the turn with when it could not be recorded:
        a question the agent cannot recognise the answer to must not be asked.
        """
        # A question asked again under an id already answered (the replay asked a
        # different question by it) sheds that answer: the one that comes is for it.
        asked_now = {q["id"] for q in interrupts}
        kept = ctx.request.model_copy(
            update={
                "resume": [
                    a for a in ctx.request.resume if a.interrupt_id not in asked_now
                ]
            }
        )
        record = {
            # the request as the handler was given it, answers so far included
            "request": kept.model_dump(mode="json"),
            "expires": {q["id"]: q.get("expires_at") for q in interrupts},
            # what each question asked: its answer is for that question only
            "asked": {q["id"]: _question_fingerprint(q) for q in interrupts},
        }
        expiry = _record_expiry(interrupts)
        try:
            await asyncio.to_thread(
                self._pending_store()._put,
                ctx._pending_key,
                json.dumps(record),
                expiry,
            )
            # what the turn asked of other agents is kept as long as the turn
            # can still be resumed, so the run that resumes it asks nothing twice
            await self._keep_delegations(ctx, expiry)
        except Exception:  # noqa: BLE001
            import logging  # noqa: PLC0415

            logging.getLogger(__name__).exception("could not record the questions")
            failure = AgentError(
                "The agent asked a question it could not record, so it would not "
                "recognise the answer. Try again.",
                "pending_unavailable",
                503,
            )
            _record_span_error(span, failure)
            return failure
        ctx._paused = True
        _set_span_attribute(
            span, conventions.TURN_INTERRUPTS, [q["id"] for q in interrupts]
        )
        return None

    @staticmethod
    def _let_finish(ctx: HandlerContext, task: asyncio.Task) -> bool:
        """When the client hangs up: whether the handler is left to finish rather than cancelled.

        A resumed turn's handler may be running the action the person approved
        (a refund, a delete), in a thread a cancel would not stop. Cancelling
        the task and giving the claim back would let a retry of the resume run
        the action a second time; so the handler runs to its end, and the
        record is settled from what it did (``_finish_detached``), while the
        claim keeps a second resume out. Any other turn is cancelled as before.
        """
        if ctx._claimed and not task.done():
            return True
        task.cancel()
        return False

    async def _finish_detached(
        self, ctx: HandlerContext, task: asyncio.Task, outcome: dict[str, Any]
    ) -> None:
        """End a resumed turn whose client hung up, once its handler is really done."""
        import contextlib  # noqa: PLC0415

        # the pump logged the handler's own failure; what it produced is in `outcome`
        with contextlib.suppress(BaseException):
            await task
        if "interrupt" in outcome:
            # asked again after the client left: recorded for whoever comes back
            await self._pause(ctx, None, outcome["interrupt"])
            await self._finalize_turn(ctx, None)
            return
        response = outcome.get("answered")
        if response is None and (outcome["chunks"] or outcome.get("final")):
            response = self._merge_stream_result(
                outcome["chunks"], outcome.get("final"), ctx
            )
        await self._finalize_turn(ctx, response)

    async def _settle_pending(self, ctx: HandlerContext, *, answered: bool) -> None:
        """Clean up what the conversation waited on, as the turn ends.

        Answered, the record is deleted: its questions are behind the
        conversation, and so are they when a new message moved it on instead.
        A resume that did not finish gives its claim back, so the person can
        answer again. Best effort: a record that cannot be deleted stays
        claimed, which refuses a second resume until the lease runs out.
        """
        if answered or (ctx._claimed and not ctx._paused):
            store = self._pending_store()
            try:
                if answered:
                    await asyncio.to_thread(store._clear, ctx._pending_key)
                else:
                    await asyncio.to_thread(store._release, ctx._pending_key)
            except Exception:  # noqa: BLE001
                import logging  # noqa: PLC0415

                logging.getLogger(__name__).exception(
                    "could not settle what conversation %s waited on",
                    ctx.conversation_id,
                )
                # the turn may be resumed once more: what it asked is kept
                return
        if (
            answered
            and ctx.protocol != "a2a"
            and (ctx._delegations_made or ctx._delegations_claimed or ctx._claimed)
        ):
            # The turn is over and can no longer be resumed: what it asked of
            # other agents is not followed again. Dropped last, so a turn that
            # can still run again still finds it. Over A2A the turn is a task,
            # run again until its final state is stored: its records go then
            # (``_A2AServer``), not here.
            await self._forget_delegations(ctx)

    async def _keep_delegations(self, ctx: HandlerContext, until: Any) -> None:
        """Keep what a paused turn asked of other agents for as long as its questions can be answered. Best effort."""
        if not (ctx._delegations_made or ctx._delegations_claimed):
            return
        try:
            from .a2a_client import RemoteAgent  # noqa: PLC0415
            from .pending import EXPIRED_GRACE  # noqa: PLC0415

            records, _ = RemoteAgent._stores(ctx)
            await records._keep(
                RemoteAgent._owner(ctx),
                ctx._pending_key or ctx.conversation_id,
                until + EXPIRED_GRACE,
            )
        except Exception:  # noqa: BLE001
            import logging  # noqa: PLC0415

            logging.getLogger(__name__).warning(
                "could not extend the delegation records of conversation %s",
                ctx.conversation_id,
                exc_info=True,
            )

    async def _forget_delegations(self, ctx: HandlerContext) -> None:
        """Drop the records of the tasks a finished turn opened on other agents. Best effort: a record left behind expires."""
        try:
            from .a2a_client import RemoteAgent  # noqa: PLC0415

            records, _ = RemoteAgent._stores(ctx)
            await records._clear(
                RemoteAgent._owner(ctx), ctx._pending_key or ctx.conversation_id
            )
        except Exception:  # noqa: BLE001
            import logging  # noqa: PLC0415

            logging.getLogger(__name__).debug(
                "could not drop the delegation records of conversation %s",
                ctx.conversation_id,
                exc_info=True,
            )

    def _register_routes(self) -> None:
        @self.get("/.well-known/hopsworks-agent.json")
        async def manifest() -> dict[str, Any]:
            return self._manifest()

        @self.get("/health")
        async def health() -> dict[str, str]:
            # lightweight liveness: the process is up
            return {"status": "ok"}

        @self.get("/ready")
        async def ready() -> JSONResponse:
            # operational readiness: everything needed to actually serve chat
            checks = {
                "handler": self._chat_handler is not None
                or self._stream_handler is not None,
                "memory": self.memory is None or self.memory.healthcheck(),
                # a pod told to stop takes no new work while its turns finish
                "accepting": not self._draining,
            }
            ok = all(checks.values())
            return JSONResponse(
                {"status": "ready" if ok else "not_ready", "checks": checks},
                status_code=200 if ok else 503,
            )

        if self._serves_metrics:
            # Where the platform's Prometheus scrapes a deployment's pods.
            @self.get("/metrics", include_in_schema=False)
            async def prometheus_metrics() -> Response:
                body, content_type = request_metrics._exposition()
                return Response(body, media_type=content_type)

        @self.post("/v1/chat")
        async def chat_route(request: ChatRequest, raw: Request) -> JSONResponse:
            if self._chat_handler is None and self._stream_handler is None:
                return _error_response(
                    AgentError("No chat handler registered.", "not_implemented", 501)
                )
            try:
                replay = await self._check_resume(
                    self._conversation_key(request.conversation_id),
                    request.resume,
                    request.run_id,
                )
            except AgentError as err:
                return _error_response(err)
            if replay is not None:
                request = replay
            if request.message is None:
                return _error_response(
                    AgentError(
                        "The request has no message, and resumes no paused turn.",
                        "no_message",
                        422,
                    )
                )
            ctx = self._prepare(request, protocol="chat")
            ctx._claimed = replay is not None
            refused = await self._attach_evaluation(ctx, raw.headers)
            if refused is not None:
                await self._settle_pending(ctx, answered=False)
                return _error_response(refused)
            await self._resolve_subject(ctx)
            await self._open_turn(ctx)
            response: ChatResponse | None = None
            with (
                eval_active(ctx.evaluation),
                turn_span(
                    self.tracer_provider,
                    name=self._turn_span_name(),
                    headers=raw.headers,
                    attributes=self._turn_span_attributes(ctx),
                    # Only a turn this agent accepted as an evaluation carries the
                    # eval ids onto its spans. Baggage comes over the wire, and those
                    # attributes are what the platform reads back to tell a test from
                    # a customer -- so an unverified header must not set them.
                    keep_eval_baggage=ctx._eval_labelled,
                ) as span,
            ):
                ctx._span = span
                try:
                    response = await self._run_chat(ctx)
                except Interrupted as paused:
                    # Not finalized as an answer: the turn is abandoned, and the
                    # resume asks it again, so the transcript holds it once.
                    unrecorded = await self._pause(ctx, span, paused.interrupts)
                    if unrecorded is not None:
                        return _error_response(unrecorded)
                    interrupted = AgentResponse.text(
                        "", conversation_id=ctx.conversation_id
                    )
                    interrupted.status = "interrupted"
                    interrupted.interrupts = paused.interrupts
                    interrupted.id = ctx.response_id
                    trace_id = _trace_id(span)
                    if trace_id:
                        interrupted.metadata["trace_id"] = trace_id
                    return JSONResponse(interrupted.model_dump())
                except AgentError as err:
                    _record_span_error(span, err)
                    return _error_response(err)
                except Exception as err:  # noqa: BLE001 -- answered, not swallowed
                    # Said in the body, as the stream route says it in its error
                    # event. Left to the framework it was a bare "500 Internal Server
                    # Error": a model refusing a parameter on every request read the
                    # same as a crash, and the reason was only in the pod log.
                    import logging  # noqa: PLC0415

                    logging.getLogger(__name__).exception("the chat handler failed")
                    failure = AgentError(
                        f"{type(err).__name__}: {err}", "agent_error", 500
                    )
                    _record_span_error(span, failure)
                    return _error_response(failure)
                finally:
                    # in a finally because an AgentError must not leave the turn
                    # open: its user message is already recorded
                    await self._finalize_turn(ctx, response)
            return JSONResponse(response.model_dump())

        @self.post("/v1/run")
        async def run_route(run: RunAgentInput, raw: Request) -> Response:
            # Refusals before the run starts are plain HTTP errors, as AG-UI
            # clients expect: nothing has streamed yet, so there is no run to end.
            if self._chat_handler is None and self._stream_handler is None:
                return _error_response(
                    AgentError("No chat handler registered.", "not_implemented", 501)
                )
            try:
                replay = await self._check_resume(
                    self._conversation_key(run.thread_id),
                    [_resume_answer(entry) for entry in run.resume or []],
                    run.run_id or None,
                )
                request = replay or _to_chat_request(
                    run, server_history=self.memory is not None
                )
            except AgentError as err:
                return _error_response(err)
            ctx = self._prepare(request, protocol="agui")
            ctx._claimed = replay is not None
            refused = await self._attach_evaluation(ctx, raw.headers)
            if refused is not None:
                await self._settle_pending(ctx, answered=False)
                return _error_response(refused)
            await self._resolve_subject(ctx)
            await self._open_turn(ctx)
            stream = RunStream(
                ctx.conversation_id,
                request.run_id or ctx.turn_id,
                accept=raw.headers.get("accept"),
            )
            return StreamingResponse(
                self._run_events(ctx, raw, stream), media_type=stream.media_type
            )

        self._register_feedback_route()
        if self.memory is not None and self._memory_routes:
            self._register_conversation_routes()

        if self._graph_spec is not None:

            @self.get("/v1/graph")
            async def graph() -> dict[str, Any]:
                return self._graph_spec

    def _remember_trace(self, response: ChatResponse) -> None:
        trace_id = (response.metadata or {}).get("trace_id")
        if not trace_id or not response.conversation_id:
            return
        self._last_trace[response.conversation_id] = str(trace_id)
        self._last_trace.move_to_end(response.conversation_id)
        while len(self._last_trace) > LAST_TRACE_LIMIT:
            self._last_trace.popitem(last=False)

    def _register_feedback_route(self) -> None:
        @self.post("/v1/feedback")
        async def feedback_route(request: FeedbackRequest) -> JSONResponse:
            try:
                trace_id = await asyncio.to_thread(self._resolve_trace, request)
                body = {
                    "verdict": request.verdict,
                    "issueCategory": request.issue_category,
                    "correctedAnswer": request.corrected_answer,
                    "expectedToolBehavior": request.expected_tool_behavior,
                    "note": request.note,
                    "source": request.source,
                    # filed under the end user, never under the deployment's own account
                    "reviewer": (request.subject or "").strip() or "anonymous",
                }
                stored = await asyncio.to_thread(
                    self._platform.post_feedback,
                    trace_id,
                    {k: v for k, v in body.items() if v is not None},
                )
            except AgentError as err:
                return _error_response(err)
            return JSONResponse(
                {
                    "feedback_id": (stored or {}).get("feedbackId"),
                    "trace_id": trace_id,
                    "verdict": request.verdict,
                    "reviewer": (stored or {}).get("reviewer"),
                }
            )

    def _resolve_trace(self, request: FeedbackRequest) -> str:
        """The turn a verdict is about: the trace named, or the conversation's latest."""
        if request.trace_id:
            return request.trace_id
        if not request.conversation_id:
            raise AgentError(
                "name the turn: trace_id from the reply, or conversation_id",
                code="invalid_request",
                status_code=400,
            )
        remembered = self._last_trace.get(request.conversation_id)
        if remembered:
            return remembered
        found = self._platform.latest_trace_id(request.conversation_id)
        if not found:
            raise AgentError(
                f"no trace recorded yet for conversation {request.conversation_id}",
                code="trace_not_found",
                status_code=404,
            )
        return found

    def _register_conversation_routes(self) -> None:
        @self.get("/v1/conversations")
        async def list_conversations(
            subject: str = "", limit: int = 50
        ) -> dict[str, Any]:
            # The manifest has always advertised this path; without it a client
            # can only show conversations it happens to remember locally, so
            # clearing a browser's storage loses a transcript the server still
            # holds in full.
            if self.memory is None:
                return {"conversations": []}
            conversations = await asyncio.to_thread(
                self.memory.list_conversations,
                subject=subject or None,
                limit=max(1, min(limit, 500)),
            )
            return {"conversations": conversations}

        @self.get("/v1/conversations/{conversation_id}/messages")
        async def list_messages(
            conversation_id: str, include: str = ""
        ) -> dict[str, Any]:
            # The human-facing record, which is NOT the same as what the model
            # reads: once turns are folded they leave ctx.history but stay here.
            # `summary` carries the folded part and `summarized_through` marks
            # where the two diverge, so a UI can render "older context,
            # compacted" instead of appearing to have lost messages.
            assert self.memory is not None
            include_events = "events" in {part.strip() for part in include.split(",")}
            messages = await asyncio.to_thread(
                self.memory.transcript,
                conversation_id,
                include_events=include_events,
            )
            summary = await asyncio.to_thread(self.memory.get_summary, conversation_id)
            cutoff = await asyncio.to_thread(
                self.memory.summarized_through, conversation_id
            )
            # The subject the server actually filed this conversation under,
            # which a client cannot derive: it may have been rebound mid-turn
            # to an identity the client was never told, and a client that
            # reloaded has forgotten even the subject it asserted.
            subject = await asyncio.to_thread(
                self.memory.conversation_subject, conversation_id
            )
            return {
                "conversation_id": conversation_id,
                "messages": messages,
                "summary": summary,
                "summarized_through": cutoff,
                "subject": subject,
            }

        @self.delete("/v1/conversations/{conversation_id}")
        async def clear_conversation(conversation_id: str) -> JSONResponse:
            # "new session" on the client can drop server-side memory too.
            # Session-scoped state goes with it; user- and app-scoped state does
            # NOT — those are subject/agent-scoped, and starting a new chat must
            # not erase what the agent knows about the person. Forgetting that
            # is a separate, explicit action (the /subjects routes below).
            assert self.memory is not None
            # Every store is erased before any failure is reported: one store's
            # outage must not leave another's copy behind until it is over.
            failures: list[AgentError] = []
            try:
                await asyncio.to_thread(self.memory.clear, conversation_id)
                await asyncio.to_thread(
                    self.memory.delete_state, "session", conversation_id
                )
            except MemoryEraseError as err:
                # A database outage answered 204 and the conversation was still
                # there on the next read. Erasure is the one operation where an
                # unreported failure is worse than an error.
                failures.append(
                    AgentError(
                        f"the conversation could not be deleted: {err}",
                        code="memory_erase_failed",
                        status_code=500,
                        retryable=True,
                    )
                )
            # A Claude Agent SDK session keeps its own copy of the conversation,
            # which a later turn with the same id would otherwise resume.
            from .harness_sessions import _conversation_session_id, _erase

            try:
                await asyncio.to_thread(
                    _erase, _conversation_session_id(conversation_id, self._private)
                )
            except OSError as err:
                failures.append(
                    AgentError(
                        "the conversation's Claude session transcript could not "
                        f"be removed: {err}",
                        code="session_erase_failed",
                        status_code=500,
                        retryable=True,
                    )
                )
            # the vector store holds a copy of the content, so deleting from
            # SQL alone would leave it searchable
            try:
                await asyncio.to_thread(
                    self.memory.purge_vectors, conversation_id=conversation_id
                )
            except Exception as err:  # noqa: BLE001 -- answered, not swallowed
                # 204 here told the caller their data was gone while copies of
                # it were still searchable, so it is reported rather than logged.
                failures.append(
                    AgentError(
                        "the conversation's searchable copies could not be "
                        f"removed: {err}",
                        code="vector_purge_failed",
                        status_code=500,
                        retryable=True,
                    )
                )
            if failures:
                if len(failures) > 1:
                    failures[0].message = "; ".join(f.message for f in failures)
                return _error_response(failures[0])
            return JSONResponse(status_code=204, content=None)

        @self.delete("/v1/conversations/{conversation_id}/summary")
        async def clear_summary(conversation_id: str) -> JSONResponse:
            # The summary is written by a model out of what a user typed, and
            # it lands in every later system prompt — so a user who talks the
            # agent into a false one has put it somewhere that outlives the
            # turn. Facts can be dropped one key at a time; before this, the
            # only way out of a bad summary was deleting the conversation.
            assert self.memory is not None
            dropped = await asyncio.to_thread(
                self.memory.clear_summary, conversation_id
            )
            return JSONResponse(
                {"conversation_id": conversation_id, "dropped": dropped}
            )

        @self.get("/v1/subjects/{subject}/state")
        async def list_subject_state(subject: str) -> dict[str, Any]:
            # The audit half of durable memory. Model-written state is
            # attacker-influenceable — a user can talk the agent into
            # remembering something false about them, and it then loads into
            # every later conversation. Caps and TTLs bound that; being able to
            # see and delete it is what actually fixes it, so this ships with
            # the feature rather than after it.
            assert self.memory is not None
            values = await asyncio.to_thread(self.memory.list_state, "user", subject)
            return {"subject": subject, "state": values}

        @self.delete("/v1/subjects/{subject}/state")
        async def clear_subject_state(
            subject: str, key: str | None = None
        ) -> JSONResponse:
            assert self.memory is not None
            try:
                removed = await asyncio.to_thread(
                    self.memory.delete_state, "user", subject, key
                )
            except MemoryEraseError as err:
                return _error_response(
                    AgentError(
                        f"this subject's stored facts could not be deleted: {err}",
                        code="memory_erase_failed",
                        status_code=500,
                        retryable=True,
                    )
                )
            vectors = 0
            if key is None:
                # forgetting a whole subject includes their embedded messages
                try:
                    vectors = await asyncio.to_thread(
                        self.memory.purge_vectors, subject=subject
                    )
                except Exception as err:  # noqa: BLE001 -- answered, not swallowed
                    return _error_response(
                        AgentError(
                            f"{removed} stored facts were removed but this "
                            "subject's searchable copies could not be: "
                            f"{err}",
                            code="vector_purge_failed",
                            status_code=500,
                            retryable=True,
                        )
                    )
            return JSONResponse({"removed": removed, "vectors_removed": vectors})

    async def _run_events(
        self, ctx: HandlerContext, raw: Request, stream: RunStream
    ) -> AsyncIterator[str]:
        # One AG-UI run. With no stream handler the chat handler runs and its
        # answer goes out whole, so a caller never has to ask which was written.
        #
        # Every exit below — normal completion, AgentError, handler crash,
        # client disconnect — has to end the turn, because its user message is
        # already in the store. Hence one finally around the whole generator.
        #
        # One generator, deliberately: delegating the body to an inner async
        # generator reads better but breaks the disconnect path. GeneratorExit
        # at the yield unwinds this frame, and an inner generator's finally
        # would then be deferred to async-generator finalization instead of
        # running here — leaving the turn open with its question already
        # recorded, until the stale-turn reaper eventually caught it.
        #
        # The span is opened here rather than in the route for the
        # mirror-image reason: the route returns as soon as the
        # StreamingResponse is constructed, so a span opened there would
        # close before the first token.
        #
        # The evaluation flag is activated here too, and for the same reason:
        # the pump task below is created inside this frame and inherits the
        # context, so tools running under the handler see in_evaluation().
        with (
            eval_active(ctx.evaluation),
            turn_span(
                self.tracer_provider,
                name=self._turn_span_name(),
                headers=raw.headers,
                attributes=self._turn_span_attributes(ctx),
                keep_eval_baggage=ctx._eval_labelled,
            ) as span,
        ):
            ctx._span = span
            trace_id = _trace_id(span)
            completed: ChatResponse | None = None
            run: _TurnRun | None = None
            try:
                yield stream._started(trace_id)
                run = _TurnRun(self, ctx)
                try:
                    while True:
                        try:
                            kind, payload = await run._next(timeout=SSE_KEEP_ALIVE_S)
                        except asyncio.TimeoutError:
                            if await raw.is_disconnected():
                                _mark_cancelled(span)
                                run._hangup()
                                return
                            yield ": keep-alive\n\n"
                            continue
                        if kind == "done":
                            break
                        if await raw.is_disconnected():
                            # Says so on the span: the turn ended without an
                            # answer, and left unmarked it counts as a success
                            # with a short latency -- the shape of a fast,
                            # healthy reply.
                            _mark_cancelled(span)
                            run._hangup()
                            return
                        if kind == "error":
                            _record_span_error(span, payload)
                            yield stream._error(payload, trace_id=trace_id)
                            return
                        if kind == "interrupt":
                            # The run ends here with the question; the turn is
                            # abandoned and asked again when it is resumed.
                            unrecorded = await self._pause(ctx, span, payload)
                            if unrecorded is not None:
                                yield stream._error(unrecorded, trace_id=trace_id)
                                return
                            # Saved before the question goes out, as a finished
                            # run is: a client that resumes at once would find
                            # the session still held, or the turn not in it.
                            await self._save_sessions(ctx)
                            yield stream._interrupted(payload, trace_id=trace_id)
                            return
                        if kind == "tool_event":
                            yield stream._progress(payload)
                        elif kind == "artifact":
                            yield stream._artifact(payload)
                        elif kind == "delta":
                            yield stream._text(payload)
                except asyncio.CancelledError:
                    # What a client hanging up actually looks like. Starlette
                    # cancels the generator on disconnect, so the await above
                    # raises here and the is_disconnected() branch never runs.
                    # Unmarked, the span ended UNSET -- the shape of a fast,
                    # healthy reply -- and the turn stayed open until the
                    # reaper called it abandoned much later.
                    _mark_cancelled(span)
                    run._hangup()
                    raise
                except GeneratorExit:
                    # the same hang-up, as a server that closes the generator
                    # instead of cancelling it reports it
                    _mark_cancelled(span)
                    run._hangup()
                    raise

                response = run._response()
                completed = response
                # Saved before the client hears the run finished: a client that
                # sends its next message at once would otherwise start a turn
                # on the session before this one is in it.
                await self._save_sessions(ctx)
                yield stream._finished(
                    response,
                    subject=ctx.subject if ctx.has_subject else None,
                    subject_source=ctx.subject_source if ctx.has_subject else None,
                )
            finally:
                # Best effort: if the whole task tree is being cancelled this
                # may not get to run, which is what the store's stale-turn
                # reaper is there to catch.
                if run is None:
                    await self._finalize_turn(ctx, completed)
                else:
                    await run._close(completed)

    def _drain_window(self) -> float:
        """How long the turns still running get once the pod is told to stop."""
        import os  # noqa: PLC0415

        try:
            return float(os.environ.get("HOPSWORKS_AGENT_TASK_DRAIN_SECONDS", "600"))
        except ValueError:
            return 600.0

    def _install_stop_handlers(self) -> None:
        """Start the drain budget at the stop signal, not at the lifespan's end.

        uvicorn closes the listener at SIGTERM and runs the lifespan's shutdown
        only once every open connection has ended, so a budget that began
        there would begin after the time it is meant to bound: a blocking
        ``SendMessage`` or a stream would hold the process for as long as its
        handler ran. The handler chains to the server's own, which is what
        stops serving; the drain's deadline is counted from here, and a
        watchdog aborts what is still running when it passes, which ends the
        connections the server waits for.
        Main thread only, where a signal handler can be set; a server driven
        from elsewhere (a test client) keeps the lifespan's drain.
        """
        import signal  # noqa: PLC0415
        import threading  # noqa: PLC0415

        if threading.current_thread() is not threading.main_thread():
            return
        # sse-starlette ends every open stream the moment the server is told
        # to exit, which would cut a streaming caller off from its terminal
        # event; the streams are kept through the drain instead, and closed
        # when it ends (_streams_may_close), as its contract asks.
        _sse_streams_follow_the_drain(True)
        self._streams_follow_drain = True
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                previous = signal.getsignal(sig)
            except (ValueError, OSError):
                continue

            def handler(signum: int, frame: Any, previous: Any = previous) -> None:
                loop.call_soon_threadsafe(self._begin_drain)
                if callable(previous):
                    previous(signum, frame)

            try:
                signal.signal(sig, handler)
            except (ValueError, OSError):
                continue
            self._stop_handlers.append((sig, previous))

    def _restore_stop_handlers(self) -> None:
        import contextlib  # noqa: PLC0415
        import signal  # noqa: PLC0415

        for sig, previous in self._stop_handlers:
            with contextlib.suppress(ValueError, OSError, TypeError):
                signal.signal(sig, previous)
        self._stop_handlers.clear()
        self._streams_may_close()
        if self._streams_follow_drain:
            _sse_streams_follow_the_drain(False)
            self._streams_follow_drain = False

    def _streams_may_close(self) -> None:
        """The drain is over: the streams it kept open may end now."""
        if self._streams_follow_drain:
            _sse_streams_follow_the_drain(None)

    def _begin_drain(self) -> None:
        """The pod was told to stop: take no new work, and start the budget.

        Called on the event loop. The deadline is kept for ``_drain``, and a
        watchdog aborts the turns still running when it passes, so that a
        request held open by one of them ends and the server can reach the
        lifespan's shutdown.
        """
        if self._draining:
            return
        self._draining = True
        self._drain_deadline = asyncio.get_running_loop().time() + self._drain_window()
        self._drain_watchdog = asyncio.create_task(self._abort_at_deadline())
        # uvicorn closes the HTTP listener here; the gRPC server stops taking
        # calls too, and the ones open get the same budget
        if self._a2a is not None:
            self._a2a._stop_accepting(self._drain_window())

    async def _abort_at_deadline(self) -> None:
        loop = asyncio.get_running_loop()
        deadline = self._drain_deadline or loop.time()
        await asyncio.sleep(max(0.0, deadline - loop.time()))
        await self._abort_turns()

    async def _abort_turns(self) -> None:
        """The budget is spent: cut the handlers still running short, and let them report it."""
        late = {task for task in _DETACHED if not task.done()}
        if self._a2a is not None:
            for run in list(self._a2a.executor.runs.values()):
                if not run.task.done():
                    run._abort()
            late |= self._a2a._running()
        for task in late & _DETACHED:
            task.cancel()
        # the executors report the abort and settle their turns; give them a moment
        if late:
            await asyncio.wait(late, timeout=5)
        if self._a2a is not None:
            await self._a2a.executor._settled(timeout=5)
        self._streams_may_close()

    async def _drain(self) -> None:
        """Let the turns still running finish before the process exits.

        A turn detached from its client (a resumed turn whose caller hung up, an
        A2A task sent with ``returnImmediately``) has no request the server waits
        for, so the lifespan's shutdown is the last point at which it can be
        given time.
        ``HOPSWORKS_AGENT_TASK_DRAIN_SECONDS`` (default 600) bounds that, from
        the stop signal when the process saw it (``_begin_drain``) and from
        here otherwise; a turn still running at the deadline is aborted: its
        handler is cancelled, its turn abandoned in the store, and an A2A task
        fails with ``executor_shutdown`` so the caller knows to resend.
        """
        loop = asyncio.get_running_loop()
        if not self._draining:
            self._draining = True
            self._drain_deadline = loop.time() + self._drain_window()
        if self._a2a is not None:
            self._a2a._stop_accepting(
                max(0.0, (self._drain_deadline or loop.time()) - loop.time())
            )
        if self._drain_watchdog is not None and not self._drain_watchdog.done():
            self._drain_watchdog.cancel()
        keepers = {task for task in _DETACHED if not task.done()}
        # every A2A execution accepted so far, running or queued behind a
        # context lock: a queued one that gets its turn now fails as shutdown
        # instead of starting, so the set cannot grow behind the wait
        executions = self._a2a._running() if self._a2a is not None else set()
        pending = keepers | executions
        if not pending:
            return
        remaining = max(0.0, (self._drain_deadline or loop.time()) - loop.time())
        _, late = await asyncio.wait(pending, timeout=remaining)
        if not late:
            self._streams_may_close()
            return
        await self._abort_turns()


def _sse_streams_follow_the_drain(keep: bool | None) -> None:
    """Tell sse-starlette whether open streams outlive the exit signal.

    ``True`` keeps them open past the signal, ``None`` lets them close now
    (the drain is over), ``False`` restores the library's own behaviour.
    sse-starlette is the SDK's SSE response; without it there is nothing to do.
    """
    try:
        from sse_starlette.sse import AppStatus  # noqa: PLC0415
    except ImportError:  # pragma: no cover - the agents extra brings it
        return
    if keep is True:
        AppStatus.disable_automatic_graceful_drain()
    elif keep is None:
        AppStatus.should_exit = True
    else:
        AppStatus.enable_automatic_graceful_drain_mode()


# Turns settled after their client hung up, held so the loop keeps them.
_DETACHED: set[asyncio.Task] = set()


class _TurnRun:
    """One turn's handler, run as a task feeding a queue of events for a transport to encode.

    Both transports consume it: ``AgentApp._run_events`` turns the events into
    AG-UI frames and the A2A executor into task events.
    The handler runs as a task so progress events (``ctx.emit_event``, automatic
    tool calls, artifact chunks) go out while it works rather than after it.
    What the handler produced is kept on the run, outside the queue: a resumed
    turn whose client hung up is settled from it once the handler is really
    done (``_finish_detached``).
    """

    def __init__(self, app: AgentApp, ctx: HandlerContext):
        from .autoevents import current_context

        self._app = app
        self._current_context = current_context
        self.ctx = ctx
        self.queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
        ctx._event_queue = self.queue
        ctx._loop = asyncio.get_running_loop()
        # everything the handler produced, for a turn settled after its client left
        self.outcome: dict[str, Any] = {"chunks": []}
        # what the consumer saw, which is what the answer is built from
        self.chunks: list[str] = []
        self.final: ChatResponse | None = None
        self.answered: ChatResponse | None = None
        self.detached = False
        #: Set once the turn has been reported and closed: what a cancel that
        #: must let the turn finish waits for.
        self.finished = asyncio.Event()
        self._closed = False
        #: The pod is stopping and the handler was cut short: what ``done`` then means.
        self.aborted = False
        self.task = asyncio.create_task(self._pump())

    async def _pump(self) -> None:
        app, ctx, queue, outcome = self._app, self.ctx, self.queue, self.outcome
        token = self._current_context.set(ctx)
        try:
            if app._stream_handler is None:
                response = await app._run_chat(ctx)
                outcome["answered"] = response
                await queue.put(("final", response))
            else:
                async for item in app._invoke_stream(ctx):
                    if isinstance(item, ChatResponse):
                        # Before the final goes out: tool spans a stream helper
                        # the handler left open still holds belong in this turn.
                        ctx._helper_calls._stop()
                        outcome["final"] = item
                        await queue.put(("stream_final", item))
                    else:
                        outcome["chunks"].append(item)
                        await queue.put(("delta", item))
        except Interrupted as paused:
            outcome["interrupt"] = paused.interrupts
            await queue.put(("interrupt", paused.interrupts))
        except AgentError as err:
            await queue.put(("error", err))
        except Exception as err:  # noqa: BLE001 — surfaced to the client
            import logging  # noqa: PLC0415

            logging.getLogger(__name__).exception("the handler failed")
            await queue.put(
                (
                    "error",
                    AgentError(f"{type(err).__name__}: {err}", "agent_error", 500),
                )
            )
        finally:
            # A handler that failed or was cut short: nothing stays held.
            ctx._helper_calls._stop()
            self._current_context.reset(token)
            await queue.put(("done", None))

    async def _next(self, timeout: float | None = None) -> tuple[str, Any]:
        """The next event, noted for the answer it contributes to.

        Kinds: ``delta`` (a piece of the reply), ``tool_event``, ``artifact``,
        ``final`` (the chat handler's whole answer), ``stream_final`` (a stream
        handler's closing response), ``interrupt``, ``error`` and ``done``.

        Raises:
            asyncio.TimeoutError: Nothing arrived within ``timeout`` seconds.
        """
        if timeout is None:
            kind, payload = await self.queue.get()
        else:
            kind, payload = await asyncio.wait_for(self.queue.get(), timeout=timeout)
        if kind == "final":
            self.answered = payload
        elif kind == "stream_final":
            self.final = payload
        elif kind == "delta":
            self.chunks.append(payload)
        return kind, payload

    def _response(self) -> ChatResponse:
        """The finished answer, once ``done`` was seen."""
        if self.answered is not None:
            return self.answered
        return self._app._merge_stream_result(self.chunks, self.final, self.ctx)

    def _hangup(self) -> None:
        """The client went away or cancelled: stop the handler, or let a resumed one finish."""
        self.ctx.cancelled.set()
        self.detached = self._app._let_finish(self.ctx, self.task)

    def _abort(self) -> None:
        """The process is stopping: the handler is cancelled whatever it is doing."""
        self.aborted = True
        self.ctx.cancelled.set()
        if not self.task.done():
            self.task.cancel()

    async def _close(self, completed: ChatResponse | None) -> None:
        """End the turn: now, or when a detached handler is really done. Once."""
        if self._closed:
            return
        self._closed = True
        if self.detached:
            keeper = asyncio.create_task(
                self._app._finish_detached(self.ctx, self.task, self.outcome)
            )
            _DETACHED.add(keeper)
            keeper.add_done_callback(_DETACHED.discard)
            return
        if not self.task.done():
            self.task.cancel()
        await self._app._finalize_turn(self.ctx, completed)


def _assemble_artifacts(chunks: list[dict[str, Any]]) -> list[Artifact]:
    """Whole artifacts from the chunks a handler emitted, in emission order.

    A chunk that appends to an artifact whose last part is text, with text,
    extends that text; any other chunk adds a part.
    """
    from pydantic import TypeAdapter  # noqa: PLC0415

    from .models import ContentPart  # noqa: PLC0415

    adapter = TypeAdapter(ContentPart)
    assembled: OrderedDict[str, Artifact] = OrderedDict()
    for chunk in chunks:
        part = adapter.validate_python(chunk["part"])
        artifact = assembled.get(chunk["id"])
        if artifact is None or not chunk.get("append"):
            assembled[chunk["id"]] = Artifact(
                id=chunk["id"],
                name=chunk["name"],
                parts=[part],
                description=chunk.get("description"),
            )
            continue
        last = artifact.parts[-1] if artifact.parts else None
        if last is not None and last.type == "text" and part.type == "text":
            artifact.parts[-1] = TextContent(text=last.text + part.text)
        else:
            artifact.parts.append(part)
    return list(assembled.values())


def _set_span_attribute(span: Any, key: str, value: Any) -> None:
    if span is None:
        return
    import contextlib  # noqa: PLC0415

    with contextlib.suppress(Exception):  # never let telemetry break a turn
        span.set_attribute(key, value)


def _trace_id(span: Any) -> str | None:
    """The turn's trace id as a hex string, or None when the turn is untraced."""
    if span is None:
        return None
    try:
        context = span.get_span_context()
    except Exception:  # noqa: BLE001 — correlation is best-effort
        return None
    if not getattr(context, "is_valid", False):
        return None
    return format(context.trace_id, "032x")


def _stamp_request_context(span: Any, ctx: HandlerContext) -> None:
    """The client's request context, as JSON, for a promoted task to replay.

    Left off when empty, and when too large to keep whole: a cut JSON object is
    not a smaller context, it is no context, and a replay given one would fail
    for a reason the original turn never had.
    """
    context = getattr(ctx.request, "context", None) or {}
    if not context:
        return
    try:
        text = json.dumps(context, default=str)
    except (TypeError, ValueError):
        return
    if len(text) <= conventions.MAX_REQUEST_CONTEXT_CHARS:
        span.set_attribute(conventions.REQUEST_CONTEXT, text)


def _describe_parts(request: Any) -> str:
    """What a message carried, for a transcript, when it carried no text.

    Not the content itself: an image is megabytes of base64 and belongs in the
    request, not in a chat log. A reader needs to know a message happened and
    roughly what it was.
    """
    counts: OrderedDict[str, int] = OrderedDict()
    for part in request.message.content:
        if part.type == "text":
            continue
        counts[part.type] = counts.get(part.type, 0) + 1
    if not counts:
        return ""
    return (
        "["
        + ", ".join(
            kind if count == 1 else f"{count} {kind}s" for kind, count in counts.items()
        )
        + "]"
    )


@public
def contentful(response: ChatResponse) -> bool:
    # any non-text part counts as content; text parts count when non-empty
    return any(part.type != "text" or part.text for part in response.message.content)


class _BoundedDict(OrderedDict):
    """A dict that forgets its oldest entries past a limit."""

    def __init__(self, limit: int):
        super().__init__()
        self._limit = limit

    def __setitem__(self, key: Any, value: Any) -> None:
        super().__setitem__(key, value)
        self.move_to_end(key)
        while len(self) > self._limit:
            self.popitem(last=False)


def _error_response(err: AgentError) -> JSONResponse:
    return JSONResponse({"detail": err.detail()}, status_code=err.status_code)


def _mark_cancelled(span: Any) -> None:
    """Record that the caller hung up, without calling the turn an error."""
    if span is None:
        return
    import contextlib

    with contextlib.suppress(Exception):  # never let telemetry break a turn
        span.set_attribute(conventions.TURN_CANCELLED, True)


def _record_span_error(span: Any, err: Exception) -> None:
    """Mark the turn span as failed. Trace status is how the sidecar's error.

    metrics and the eval runner's failure classification tell a broken turn
    from a slow one, so a handled AgentError still has to land on the span.
    """
    if span is None:
        return
    try:
        from opentelemetry.trace import Status, StatusCode

        span.set_status(Status(StatusCode.ERROR, str(err)))
        span.record_exception(err)
    except Exception:  # noqa: BLE001 — never let telemetry break a turn
        pass


def _annotate_span(ctx: HandlerContext, response: ChatResponse) -> None:
    """Close out the turn span with what only the finished response knows, and.

    surface the trace id in the response metadata so a caller can join this
    turn to its trace without parsing headers.

    Prefers the turn span the route opened over the ambient current span: by
    the time this runs the framework's own spans have ended, so
    ``get_current_span()`` is only right because the turn span is still open —
    and relying on that was what made this function a silent no-op before the
    turn span existed. No-op when tracing is not active.
    """
    try:
        from opentelemetry import trace
    except ImportError:
        return
    span = ctx._span if ctx._span is not None else trace.get_current_span()
    if span is None:
        return
    ctxt = span.get_span_context()
    if not getattr(ctxt, "is_valid", False):
        return
    try:
        # Re-stamped rather than left to the turn span's start attributes: when
        # the SDK is untraced but the agent instruments itself, the span found
        # here is the agent's own and has never seen them.
        span.set_attribute(conventions.CONVERSATION_ID, ctx.conversation_id)
        span.set_attribute(conventions.FRAMEWORK, ctx.framework)
        if ctx.message_id:
            span.set_attribute(conventions.MESSAGE_ID, ctx.message_id)
        if ctx.deployment_id:
            span.set_attribute(conventions.DEPLOYMENT_ID, ctx.deployment_id)
        span.set_attribute(conventions.RESPONSE_ID, response.id)
        # Who the turn ran as, as it ended rather than as it began: an agent
        # that identified the person mid-turn ran its memory reads under them.
        if ctx.has_subject:
            span.set_attribute(conventions.USER_ID, ctx.subject)
            span.set_attribute(conventions.SUBJECT_SOURCE, ctx.subject_source)
        _stamp_request_context(span, ctx)
        # the authoritative final answer, straight from the response object,
        # rather than reconstructed downstream from whichever child span
        # happened to look most like an answer
        answer = "".join(
            part.text for part in response.message.content if part.type == "text"
        )
        if answer:
            span.set_attribute(conventions.OUTPUT_VALUE, answer)
        # Under hopsworks.turn.*, not gen_ai.usage.*: this span is the turn,
        # not a model call, and every reader that counts tokens was counting
        # the turn once as itself and again as each LLM call inside it. The
        # flag says whether those LLM calls exist to be counted.
        usage = response.usage or {}
        for key, attr in (
            ("input_tokens", conventions.TURN_INPUT_TOKENS),
            ("prompt_tokens", conventions.TURN_INPUT_TOKENS),
            ("output_tokens", conventions.TURN_OUTPUT_TOKENS),
            ("completion_tokens", conventions.TURN_OUTPUT_TOKENS),
        ):
            if isinstance(usage.get(key), int):
                span.set_attribute(attr, usage[key])
        if usage:
            span.set_attribute(conventions.TURN_LLM_SPANS, bool(ctx._saw_llm_span))
        if response.status == "failed":
            _record_span_error(span, AgentError("Handler returned status=failed"))
        response.metadata.setdefault("trace_id", format(ctxt.trace_id, "032x"))
    except Exception:  # noqa: BLE001 — correlation is best-effort
        pass


def _before(stamp: str, now: datetime) -> bool:
    """Whether an ISO timestamp is in the past: as a time, not as text.

    Compared as strings, "+00:00" against "Z" or a different precision gave the
    wrong answer for a stamp a client wrote itself.
    """
    try:
        at = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return stamp < now.isoformat()
    if at.tzinfo is None:
        at = at.replace(tzinfo=timezone.utc)
    return at < now


def _resume_in_progress() -> AgentError:
    return AgentError(
        "Another request is answering these questions already.",
        "resume_in_progress",
        409,
    )


def _record_expiry(interrupts: list[dict]) -> Any:
    """When a paused record can go: its last question's expiry, or the retention for one that has none."""
    from datetime import datetime, timezone  # noqa: PLC0415

    now = datetime.now(timezone.utc)
    ends = []
    for question in interrupts:
        at = question.get("expires_at")
        if not at:
            ends = []
            break
        ends.append(datetime.fromisoformat(str(at).replace("Z", "+00:00")))
    # a day past the last expiry, so a late answer is told the question
    # expired rather than that the conversation was never paused
    end = max(ends) + EXPIRED_GRACE if ends else now + RETENTION
    return end.astimezone(timezone.utc).replace(tzinfo=None)


def _restore_request(data: dict[str, Any]) -> ChatRequest:
    """A paused request back from its record, AG-UI messages and tools as the models they were."""
    request = ChatRequest.model_validate(data)
    try:
        from ag_ui.core import Message, Tool  # noqa: PLC0415
        from pydantic import TypeAdapter  # noqa: PLC0415

        request.messages = TypeAdapter(list[Message]).validate_python(request.messages)
        request.tools = TypeAdapter(list[Tool]).validate_python(request.tools)
    except Exception:  # noqa: BLE001 -- a /v1/chat request carries plain values
        pass
    return request
