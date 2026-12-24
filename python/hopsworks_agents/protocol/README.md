# hopsworks_agents.protocol

Server helpers that make any Python agent chat-ready in the Hopsworks UI with a few lines. `AgentApp` is a FastAPI subclass that speaks [AG-UI](https://docs.ag-ui.com), the open agent–user interaction protocol, so any AG-UI client can talk to it, and automatically exposes:

| Route | Purpose |
|---|---|
| `GET /.well-known/hopsworks-agent.json` | Manifest — endpoints and AG-UI `AgentCapabilities`; the Hopsworks chat panel auto-detects the agent from it |
| `POST /v1/run` | One AG-UI run: `RunAgentInput` in, AG-UI events out as server-sent events |
| `POST /v1/chat` | The same turn as one JSON reply, for callers that do not stream |
| `GET /health` | Liveness probe |
| `GET /metrics` | Request rate and latency for Prometheus |
| `GET /.well-known/agent-card.json`, `POST /a2a`, `/a2a/rest/...` | The A2A face of the same agent (see below) |
| `POST /a2a/notifications` | Where an agent this one called posts that a task changed (see "Calling another agent") |

What Hopsworks adds to AG-UI rides under a `hopsworks` key in AG-UI's own extension points: the subject, context and metadata in `forwardedProps.hopsworks`; the trace id in `RUN_STARTED.metadata.hopsworks`; the trace id, subject and citations in `RUN_FINISHED.result.hopsworks`, and there too, as `text`, a stream handler's final text when it rewrites the draft it streamed (a final text that only adds to the draft streams the rest instead); the would-be HTTP status and retryability in `RUN_ERROR.metadata.hopsworks`; and image, file or audio parts of the reply as `CUSTOM` events named `hopsworks.media`. A client that knows nothing of it ignores it.

CORS is enabled by default (required for the in-browser chat panel). Part of the `hopsworks` package; serving an agent needs the `agents` extra (`pip install 'hopsworks[agents]'`).

The same app is also an [A2A (Agent2Agent)](https://a2a-protocol.org) 1.0 agent, so another agent or any A2A client can discover it and delegate work to it; see [A2A](#a2a-agent2agent).

## Quick start

```python
from hopsworks_agents.protocol import AgentApp, AgentResponse

agent_app = AgentApp(
    name="My agent",
    description="A custom LangGraph agent",
    welcome_message="How can I help?",
    suggested_prompts=["What is attention?"],
)


@agent_app.chat
async def chat(request):
    result = await my_agent.ainvoke(
        {"messages": request.to_framework_messages()},
        config={"configurable": {"thread_id": request.conversation_id}},
    )
    return AgentResponse.text(
        text=result["messages"][-1].content,
        conversation_id=request.conversation_id,
    )
```

Run it like any FastAPI app (`uvicorn my_agent:agent_app`). Deploy it as a Hopsworks agent deployment and the UI chat panel works with zero configuration.

Notes:

- `request.conversation_id` is **always set** (the AG-UI `threadId`, generated on the first turn) — safe to pass straight to a LangGraph checkpointer / LlamaIndex chat store.
- An AG-UI client may resend the whole conversation. With memory configured the server's transcript is the history and the resent messages are ignored; without it they reach the handler as `request.prior_messages`, and `to_framework_messages()` returns them before the new message.
- `request.text` gives the plain message text; `request.to_framework_messages()` gives `[{"role", "content"}]` accepted by LangChain/LangGraph/LlamaIndex.
- Returning a plain `str` from the handler is shorthand for `AgentResponse.text(...)`.
- Raise `AgentError("msg", code="...", status_code=400, retryable=False)` for structured errors.

## Streaming

Register an async generator; the manifest advertises `streaming: true` (under `capabilities.custom.hopsworks`) automatically, `/v1/run` emits the deltas as AG-UI `TEXT_MESSAGE_CONTENT` events, and `/v1/chat` still works by collecting the stream:

```python
@agent_app.stream
async def stream(request):
    async for event in my_agent.astream_events(...):
        if delta := extract_text(event):
            yield delta
    # optional: attach citations/usage to the final message
    yield AgentResponse.text(text="", citations=[...], usage={"output_tokens": 42})
```

If only a `@chat` handler exists, `/v1/run` sends its answer as one text message.

## Multimodal (v1.1)

Declare what your agent accepts/returns and use content parts:

```python
from hopsworks_agents.protocol import AgentApp, AgentResponse, ImageContent, TextContent

agent_app = AgentApp(
    name="Vision agent",
    input_modalities=["text", "image"],
    output_modalities=["text", "image"],
)

@agent_app.chat
async def chat(request):
    for image in request.images:          # base64 in image.data, image.media_type
        ...
    return AgentResponse.parts(
        TextContent(text="Here's the chart:"),
        ImageContent(media_type="image/png", data=chart_base64),
        conversation_id=request.conversation_id,
    )
```

`request.images` / `request.files` / `request.audio_clips` expose non-text parts; the manifest advertises the modalities so the Hopsworks chat panel enables the matching attachment pickers and renders returned images/files/audio inline. Binary parts don't stream: AG-UI assistant messages carry text only, so on `/v1/run` each one arrives as a `CUSTOM` event named `hopsworks.media`, before `RUN_FINISHED`. Inbound, an AG-UI image, audio or document part must carry its bytes inline (`source.type` `data`).

How much one message may carry is the agent's to say, in `attachment_limits`:

```python
agent_app = AgentApp(
    name="Vision agent",
    input_modalities=["text", "image"],
    attachment_limits={"max_files": 20, "max_file_bytes": 2 * 1024 * 1024},
)
```

| Limit | Default | What it bounds |
|---|---|---|
| `max_files` | 10 | files attached to one message |
| `max_text_bytes` | 256 KB | a text file, which is written into the message |
| `max_file_bytes` | 5 MB | a picture, a recording or any other file |
| `max_total_bytes` | 20 MB | the files of one message together, before encoding |
| `max_request_bytes` | 32 MB | the request as sent; refused with 413 `request_too_large` |

The manifest publishes them (`capabilities.custom.hopsworks.attachment_limits`), and the chat panel and the evaluation runner refuse a file by them before sending it.
The request size is enforced by the agent itself, on every route a turn arrives by, before the body is parsed.
Limits that contradict one another are refused when the app is built.

## Tracing (automatic)

When tracing is enabled on the Hopsworks deployment, the platform injects
`OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` and runs an OTLP collector sidecar. The
library detects this and wires OTel automatically — no tracing code in the
agent. Declare the framework so the right OpenInference instrumentor is used
(or let the platform-injected `AGENT_FRAMEWORK` env var decide):

```python
agent_app = AgentApp(name="My agent", framework="langgraph")
```

- `framework="langgraph"` → LangChain/LangGraph instrumentation (`pip install openinference-instrumentation-langchain`)
- `framework="llamaindex"` → LlamaIndex instrumentation (`openinference-instrumentation-llama-index`)
- `framework="openai_agents"` → OpenAI Agents SDK instrumentation (`openinference-instrumentation-openai-agents`)
- `framework="claude_agents"` → Claude Agent SDK instrumentation (`openinference-instrumentation-claude-agent-sdk`)
- `framework="custom"` → provider only; instrument manually via `agent_app.tracer_provider`
- `tracing=False` opts out; `tracing=True` warns if the deployment has no tracing endpoint
- Missing instrumentation packages never crash the agent — it runs untraced with a warning

## Memory

The protocol keeps history server-side (`conversation_id`), so the SDK can own
storage. One store, three tiers — each opt-in, all served by the same object.
The tiers are the ones the agent-memory literature names, and the chat panel's
Memory tab labels them the same way:

```python
from hopsworks_agents.protocol import (
    AgentApp, ManagedMemoryService, anthropic_summarizer,
)

agent_app = AgentApp(
    name="My agent",
    memory=ManagedMemoryService(          # zero-config in a deployment
        summarize=anthropic_summarizer(),  # short-term memory
        long_term=True,                    # semantic + episodic memory
    ),
)
```

| Tier | Holds | Turn on with |
|---|---|---|
| 1. Working memory (in context) | the turns of this conversation the agent sees verbatim | `memory=` alone |
| 2. Short-term memory | the rest of this conversation, compacted into a rolling summary instead of dropped | `summarize=` |
| 3. Semantic memory | what the agent decides to remember, kept across conversations | `long_term=True` |
| 3. Episodic memory | what was said in the user's earlier conversations, reached by `search` | `long_term=True` |

Working memory is `ctx.history`, short-term memory is `ctx.summary`, and
long-term memory is `remember` / `recall`
/ `forget` / `search`. Two words that look alike and are not: *semantic memory*
is the facts the agent stores, *semantic search* is one way `search` retrieves
past turns. The keyword arguments keep their original names (`summarize=`,
`long_term=`) so existing agents go on working.

### Configured by the deployment

A deployment can carry the policy instead, set in its form and injected as
`AGENT_MEMORY_CONFIG`. `AgentApp` applies it only when the agent passed no
`memory=` of its own, so **code wins**: an explicit store is used as given, and
an explicit `memory=None` stays off however the deployment is configured. The
manifest reports which it was, under `capabilities.custom.hopsworks.memory.source`.

`deploy_agent` gives an `AgentApp` agent with no stored policy one when the call
names none: every tier on, the summary folded by the provider the code uses
(`openai_agents` and `claude_agents` by their own, another agent by the single
one of OpenAI and Anthropic it imports). Nothing is folded when that is not
clear, when the code points its client at an endpoint of its own (`base_url`,
Azure, Bedrock, Vertex), or when the source is a git repository the SDK does not
read: a summary carries the conversation and must not go anywhere the agent's
own calls do not. A redeploy keeps a stored policy, `memory=True` replaces it
with the default, and `memory=False` deploys without. Configuring memory this
way, rather than with a store in code, is what lets `memory=False` work: a store
built in code wins over every policy.

A policy switches on every tier it does not mention, so `{"enabled": true}` gives
semantic and episodic memory as well as the conversation itself; `"long_term":
false` or `"search": false` leaves one out. The summarizer is the exception,
since there is nothing to fold with until a provider is named.

Only the policy travels. Storage was already the platform's to provide, and
reading memory stays the handler's: a deployment that switches memory on records
turns, it cannot make an agent read them, so the two lines below are still
yours to write. A policy that cannot be honoured in full degrades to the part
that can be and says so in the log, rather than stopping the agent.

### Reading it in a handler

```python
@agent_app.chat
async def chat(request, ctx):
    system = MY_PROMPT + ctx.system_context()   # summary + what you know
    messages = ctx.history + [{"role": "user", "content": request.text}]
    ...
```

> **`ctx.history` stops meaning "the conversation" once short-term memory is on.** It is
> the turns *since the last fold*; everything older is in `ctx.summary`. Passing
> `ctx.history` alone silently drops the compacted part.
> `ctx.system_context()` assembles the summary and this user's stored facts into
> a block for your system prompt, and returns `""` when there is nothing yet, so
> it is safe to concatenate unconditionally. The SDK builds it every turn but
> never places it — where context belongs is a property of your prompt.

Summarizing runs *after* the response has streamed and is awaited before the
route returns, so it costs request duration every Nth turn and never
time-to-answer. `summarize` is any callable
`(previous_summary, turns) -> str`, sync or async. Two are shipped:
`anthropic_summarizer()` for Claude and `openai_summarizer()` for OpenAI and
for anything that speaks its chat-completions API through `base_url` — a vLLM
or Ollama instance in the cluster, a LiteLLM proxy, Azure:

```python
summarize=openai_summarizer()                                      # OPENAI_API_KEY
summarize=openai_summarizer("llama-3.1-8b", base_url="http://vllm:8000/v1", api_key="none")
```

Both resolve the key on first use — explicit argument, then the environment
(`OPENAI_API_KEY` / `ANTHROPIC_API_KEY`), then the Hopsworks secret named by
`api_key_secret` — so a deployment reuses the secret its agent already holds.

A deployment that runs on the Claude Code login the user connected
(`CLAUDE_CODE_OAUTH_TOKEN`) rather than on a key summarizes through Claude Code:
`anthropic_summarizer()` does so by itself when it finds the login and no key,
and `claude_agents_summarizer()` does so by name. Each summary is one Claude
Code session with every built-in tool off, on the login's current Haiku unless
`model` names another alias or id:

```python
summarize=anthropic_summarizer()              # ANTHROPIC_API_KEY, or the login when there is none
summarize=claude_agents_summarizer("sonnet")  # the login, explicitly
```

An LLM deployed in Hopsworks needs no key at all. `hopsworks_summarizer` finds
the deployment by name, goes through the inference gateway with the serving
key the pod already has, and uses the model the deployment serves:

```python
summarize=hopsworks_summarizer("my-llm")                    # an LLM deployment in the project
summarize=hopsworks_summarizer("my-llm", "llama-3.1-8b")    # when it serves several
```

`gateway_summarizer` needs no key either: it folds with the model the project's
LLM gateway gives the workload, the one picked for the deployment or the
project's default, which is the model an agent built on the gateway answers with:

```python
summarize=gateway_summarizer()                              # the workload's own model on the LLM gateway
```

Anything else is just a function with that shape.

### Writing durable memory from your own code

`ctx.state(scope)` reads a whole scope, `ctx.recall` one key of it, and
`ctx.remember` / `ctx.forget` write it — all four under the owner each scope is
keyed by:

```python
ctx.remember("preferred_language", "Swedish")       # the subject, across their conversations
ctx.remember("cart_id", cart.id, scope="session")   # this conversation only
ctx.recall("cart_id", scope="session")              # one key; None when it is not there
ctx.forget("cart_id", scope="session")              # one key, or the whole scope with no key
```

The owner is the point: `user` scope is keyed by the subject and `session` by
the conversation, and state written under the wrong one is never read back and
never reports anything. `app` scope is agent-wide and cannot be written from a
turn — it is injected into every user's context, so one conversation writing it
is how a prompt injection reaches everybody; operators write it out of band with
`memory.set_state`.

A fact written this way is recorded as the agent's, which is what bounds it: cut
to the store's cap, given an expiry, and listed as agent-written in the subject's
own audit view, with `source_ref` pointing at the turn it came from unless you
pass your own.

In an `async def` handler use `await ctx.arecall(...)` / `await ctx.aremember(...)` / `await ctx.aforget(...)`
— see [Reading memory in an `async def` handler](#reading-memory-in-an-async-def-handler).

### Agent-callable memory tools

Long-term memory adds `remember` / `recall` / `forget` / `search`, which the agent's own
LLM calls when it decides to — so there is no extraction model in the SDK
guessing what is worth keeping. Register them in your agent's tool list; the SDK
cannot reach into an arbitrary framework's tools, and appending to yours behind
your back would be worse than asking:

```python
from hopsworks_agents.protocol import memory_tools

agent = create_react_agent(llm, [*my_tools, *memory_tools("langgraph")])
# memory_tools("llamaindex") -> [FunctionTool]
# memory_tools("openai_agents") -> [@function_tool wrappers]
# memory_tools("claude_agents") -> [Claude Agent SDK tools]
# memory_tools("plain") -> bare functions
```

They take no store or user argument — those resolve from the request context, so
the signature the model sees carries no plumbing.

`search` is the episodic side: it looks over the user's own past conversations.
It works as soon as `long_term=True`, using keyword matching; add an `embedder`
and a `vector_store` to upgrade
it to semantic search over a Hopsworks embedding feature group, with no prompt
change:

```python
from hopsworks_agents.protocol import sentence_transformer_embedder, vector_store_for

embedder = sentence_transformer_embedder()          # hopsworks[agents-memory]
ManagedMemoryService(long_term=True, embedder=embedder,
                      vector_store=vector_store_for(embedder))
```

The embedder loads its model from the project's model registry, so a pod never
downloads it from the internet. Register it once, where there is internet (a
notebook, or the feature pipeline that embeds the data):

```python
from hopsworks_agents.protocol import register_sentence_transformer, load_sentence_transformer

register_sentence_transformer("all-MiniLM-L6-v2")    # idempotent; force=True for a new version
embed = load_sentence_transformer("all-MiniLM-L6-v2")  # from the registry, the hub only as fallback
```

`load_sentence_transformer` is also what to call for a model the agent's own
tools use. An unregistered model still comes from the hub, with a warning;
`fallback=False` makes it an error for pods that must stay offline.

### Claude Agent SDK sessions kept on HopsFS

The Claude CLI keeps a session as a transcript on the pod's disk, which a restart or a scale to zero loses.
`ctx.claude_session()` gives each conversation a session id of its own and keeps its transcript on HopsFS, under `Resources/agent_sessions/<deployment id>/<session id>/`; the deployment's folder is readable by the deployment's owner alone.
It puts the latest transcript back before the turn, and `AgentApp` saves it when the turn ends, failed turns included, as the next numbered commit after the one the turn restored.
HopsFS publishes a commit with a rename that fails when it already exists, so of two replicas answering the same conversation at once exactly one save is kept; the other turn is logged and stays in managed memory only.
Deleting the conversation publishes a deletion marker and removes the copies, so a turn running at the time cannot bring it back.
The message retention applies from when the session's oldest content was written, including history given to a session that resumed nothing, and expired sessions are erased hourly from startup on; a stopped deployment erases them when it starts.
Each commit carries its expiry, so a deployment redeployed without memory still erases them.
Deleting the deployment removes its folder, `Resources/agent_sessions/<deployment id>/` (the backend does it, since no pod is left).
A second turn of a conversation that is still answering on the same pod is refused with a retryable 409 (`conversation_busy`).
An agent without memory gets a new session each turn that is kept nowhere.
A stored transcript that cannot be read fails the turn with a retryable 503 (`session_unavailable`).

```python
session = await asyncio.to_thread(ctx.claude_session)
options = ClaudeAgentOptions(**session.options, system_prompt=SYSTEM, tools=[])
prompt = request.text if session.resumed else with_history(await ctx.ahistory(), request.text)
async for message in query(prompt=prompt, options=options):
    ...
```

Use the options for the `query()` that answers the user only: a nested one (an analyst called as a tool) is a run of its own.
`resumed` is false on a first turn and when the transcript was lost, and then the history goes in the prompt instead.
Without a HopsFS mount (an agent run locally) the transcripts stay on local disk.
A deployment that calls `claude_session()` gets no summarizer by default, since the session carries the conversation.

### Telling the traces who a conversation was with

An agent that asks for a customer key learns who it is talking to *during* the
conversation — after the first turn's spans have been exported and can no
longer be changed. `identify` records the answer against the conversation
instead, so a developer holding that key can find every conversation it had:

```python
from hopsworks_agents.protocol import identity_tools

agent = create_react_agent(llm, [*my_tools, *identity_tools("langgraph")])
```

Registered separately from `memory_tools`, and not for tidiness. What it writes
is what the Traces view shows as the person on the other end, and the caller is
a model reading text a user typed, so it **labels only** — it changes nothing
about what the agent may remember or recall. An agent that must act on an
identity should verify the claim itself and call `ctx.rebind_subject()`, which
does both.

When the client already knows who the user is and asserts `subject` on the
request, nothing needs registering: the SDK stamps OpenInference `user.id` on
the turn span and the traces pick it up from there.

### Backends and behaviour

- `InMemoryAgentMemory()` — zero-config for development. Lost on restart and
  per-replica; agent deployments can scale to zero, so not for production.
  Short-term and long-term memory are no-ops on it.
- `ManagedMemoryService()` — inside a Hopsworks agent deployment this is
  zero-config: the project MySQL URL is built from the platform-injected
  `MYSQL_*` env vars (password via the `MYSQL_PASSWORD_SECRET_NAME` secret)
  and table names are derived from `DEPLOYMENT_ID`. Outside a deployment pass
  any SQLAlchemy URL (`hopsworks[agents-memory]`). Survives restarts, shared across
  replicas.
- **A turn is recorded as it happens, not after it succeeds.** The user message
  is written when the turn opens — that is what lets a handler read back the
  message it is answering, and lets anything the agent remembers point at the
  turn that caused it. An open turn is invisible to `ctx.history` until it
  closes, and a turn that fails (handler error, client disconnect) is marked
  *abandoned* rather than left as a question whose answer never arrived.
- Memory failures never break the chat — they log and the reply still goes out.
- **If your framework persists state itself** (LangGraph checkpointer,
  LlamaIndex chat store), key it by `conversation_id` and skip `memory=` —
  keep one source of truth for history.
- **`subject` is client-asserted.** Long-term memory is keyed by
  `ChatRequest.subject`; the ingress authenticates a project-wide serving key,
  not a person, so the agent cannot verify it. Without one it falls back to the
  conversation id (memory degrades to per-conversation durability). Fine between
  project members; not a security boundary — see below for where the boundary
  actually is.

## Semantic layer tools

An agent answers questions about metrics from a semantic project: the definitions hold the joins and aggregations the metric's owners agreed on, so the model writes MetricFlow SQL, `SELECT customer.country, AGG(revenue) FROM orders GROUP BY 1`, and never a join or an aggregate of its own.
Register the tools in the agent's tool list, as with `memory_tools`:

```python
from hopsworks_agents.protocol import semantic_tools

agent = create_react_agent(llm, [*my_tools, *semantic_tools("langgraph", "sales")])
# semantic_tools("llamaindex", "sales"), ("openai_agents", "sales"), ("claude_agents", "sales"), ("plain", "sales")
```

| Tool | Does |
|---|---|
| `list_metrics` | the metrics the semantic project serves, each with its table |
| `get_semantic_catalog` | the fields of the tables: what a statement can select, group and filter by |
| `search_semantic_layer` | the definitions that match some words |
| `get_semantic_objects` | the definitions behind ids, as JSON |
| `list_saved_queries` | the named queries the owners agreed on |
| `query_semantic_layer`, `run_saved_query` | the rows of a MetricFlow SQL query or of a saved query, as CSV |
| `get_compiled_sql` | the Trino SQL a query compiles to, without running it |

- The names, arguments and answers are those of the Hopsworks MCP server's semantic layer tools. The tools are read only: none compiles or edits the definitions.
- **Bound to one semantic project**, `semantic_tools("langgraph", "sales")`, the model never names it. Without a name every tool takes `semantic_project` and `list_semantic_projects` is added.
- `include=("list_saved_queries", "run_saved_query")` registers a subset, for an agent that may run only the saved queries.
- A query's answer is CSV, its first 100 rows unless the model asks for another `limit`, and cut at 50,000 characters with a line saying so. Keep the semantic project small enough for a model to read: see the `hops-semantic-views` skill.
- A refused query, a semantic project with no valid build, or a semantic layer that is off comes back as a sentence the model can act on, never an exception.
- With tracing on, each query a tool runs has a span of its own, `semantic_layer.query`, with `hopsworks.semantic.project`, `.sql`, `.build_id`, `.stale`, `.truncated` and `.cache`: the SQL behind a number, and whether it was computed or read from the result cache.
- After the rows, a blank line and then lines that start with `Note: ` say what to know about them: that the query returned more rows than the `limit` shows; that the result reached the semantic layer's row limit, so there may be more rows; that an older build answered; or that the answer was cut at 50,000 characters.
- Code that parses an answer as CSV calls `split_notes(answer)` from `hopsworks_agents.protocol.semantic` first: it returns the CSV and the notes. A row is never a blank line, so a cell that itself starts with `Note: ` stays a row.
- `list_metrics` takes `tag`, to list only the metrics whose definitions set those tags.

> **Queries run as the deployment's user, not as the person in the conversation.**
> They run on Trino as the `<project>__<user>` of whoever last started or updated the deployment, so every caller of the agent sees what that user can read.
> An update, a rollback or a Git sync by another member moves the agent's queries to that member.
> Do not give these tools to an agent whose callers may see less.

## A2A (Agent2Agent)

Every `AgentApp` serves the A2A 1.0 protocol next to AG-UI, built on the official `a2a-sdk`, with no change to the handler:

| Route | Purpose |
|---|---|
| `GET /.well-known/agent-card.json` | The Agent Card: name, skills, media types, security schemes, and the interface URLs below |
| `POST /a2a` | The JSON-RPC binding (`SendMessage`, `SendStreamingMessage`, `GetTask`, `ListTasks`, `CancelTask`, `SubscribeToTask`) |
| `/a2a/rest/...` | The HTTP+JSON binding of the same operations (`/message:send`, `/tasks/{id}`, ...) |
| `GET /a2a/artifacts/{task}/{digest}` | A large part of a task, kept beside the database, for whoever may read the task |
| gRPC, port `HOPSWORKS_AGENT_GRPC_PORT` (9090) | The gRPC binding (`lf.a2a.v1.A2AService`, and `a2a.v1.A2AService` for 0.3), when the platform routes gRPC to the deployment; see [Hostnames, the public card and gRPC](#hostnames-the-public-card-and-grpc) |

A message becomes a turn: `contextId` is the `conversation_id`, `text` parts the text, `raw` parts images, audio or files by media type, `data` parts the request `context`, and `url` parts reach the handler as `request.urls` untouched, unless `AgentApp(fetch_urls=["files.example.com"])` names hosts whose URLs are fetched into files first. The turn becomes a task: the reply text is always the artifact named `response`, streamed chunk by chunk from a stream handler, and the final status message carries the answer with `metadata.hopsworks` (`trace_id`, `citations`, `usage`, `subject`). `ctx.emit_event` goes out as a working status with the step under `metadata.hopsworks.step`; `ctx.interrupt` pauses the task in `INPUT_REQUIRED`, or `AUTH_REQUIRED` for `reason="auth_required"`, and the answer comes back as a message on the same task: a `data` part `{"<interrupt id>": <payload>}`, or plain text when one question is open. An answer that names a question the task did not ask, or leaves one open, is refused as the JSON-RPC `InvalidParamsError` and the task stays paused; a question that expired, or whose record is gone (the pod restarted, the task was dropped past the store budget, the conversation was erased), fails the task with `interrupt_expired` or `nothing_to_resume`. `CancelTask` stops a running turn, and clears the question of a paused one; a resumed turn is running the action a person approved, so the cancel waits for it and is refused as `TaskNotCancelableError`, with the task in the state the action earned. Credentials never travel in a message: an `auth_required` question describes what is needed in its `metadata`, and the answer is a reference such as `{"credential_ref": "<secret name>"}` the handler resolves itself.

Several tasks may run on one `contextId` at once (two replicas, or one caller sending twice). Each turn reads the conversation as it was when the turn first read it, and the store keeps every turn's rows together, in the order the turns started. An agent that wants one task at a time per context sets `AgentApp(a2a=A2AConfig(serialize_context=True))`: the next task waits as `SUBMITTED` until the running one ends or pauses, per replica. `A2AConfig` also bounds the in-memory task store (`max_tasks`, `max_task_bytes`): finished tasks and tasks paused on a question count, and are dropped oldest first; a paused task dropped this way takes its open question with it, so a late answer is refused rather than resumed. On a stop signal the agent takes no new work and the drain budget (`HOPSWORKS_AGENT_TASK_DRAIN_SECONDS`, 600 by default) runs from the signal, not from the end of the server's own shutdown: every accepted task gets that long, a queued one included, an open stream stays open until its task ends, and one still running at the deadline fails as `executor_shutdown`; one whose turn comes after the drain began fails the same way instead of starting.

Named outputs beyond the reply are artifacts, returned whole or streamed while the handler works. The first chunk of an artifact creates it, a later chunk appends unless sent with `append=False`, which replaces it; a stream handler whose final text rewrites the draft it streamed replaces the `response` artifact the same way. Artifacts whose media type the caller did not accept are left out and listed under `metadata.hopsworks.dropped_artifacts`:

```python
from hopsworks_agents.protocol import AgentApp, AgentResponse, AgentSkill, Artifact, TextContent
from hopsworks_agents.protocol.a2a import A2AConfig

agent_app = AgentApp(
    name="Churn analyst",
    skills=[AgentSkill(id="churn-report", name="Churn report", tags=["churn"], output_modes=["text/csv"])],
)


@agent_app.chat
async def chat(request, ctx):
    await ctx.emit_artifact("log", TextContent(text="fetching segments..."))
    summary, csv_b64 = await churn_report(request.text)
    return AgentResponse.text(summary, artifacts=[Artifact(name="churn.csv", media_type="text/csv", data=csv_b64)])
```

Any A2A client works; a client of your own must send `A2A-Version: 1.0` on every request, as the official ones do, since a request without it is taken for the 0.3 protocol. With the Python SDK, against the same URL and credential the chat panel uses:

```python
import httpx
from a2a.client import A2ACardResolver, ClientConfig, ClientFactory
from a2a.types import Message, Part, Role, SendMessageRequest

base = "https://<inference-lb>/v1/<project-namespace>/<deployment>"
async with httpx.AsyncClient(headers={"Authorization": f"ApiKey {serving_key}"}) as http:
    card = await A2ACardResolver(http, base).get_agent_card()
    client = ClientFactory(ClientConfig(httpx_client=http, streaming=False)).create(card)
    async for event in client.send_message(
        SendMessageRequest(message=Message(role=Role.ROLE_USER, parts=[Part(text="Which segments churned?")]))
    ):
        task = event.task
```

A URL part from a host in `fetch_urls` is fetched at the address the host resolved to when it was checked (the name is kept for TLS and `Host`), with no redirects, a size cap and a deadline for the whole fetch; on a deployment the URL must be HTTPS, loopback, link-local, multicast and cloud metadata addresses are refused whatever was listed, and a private address only when the platform listed the host or its network in `HOPSWORKS_AGENT_PUSH_INTERNAL_ALLOW` (an entry starting with a dot, which the platform adds for the agent domain, covers a host under it at the address the domain's wildcard record points at, the gateway, and not a name in that zone with a record of its own elsewhere; a local run may also fetch `http://localhost`). The server's certificate is verified against the public roots, plus the cluster's CA chain and `HOPSWORKS_AGENT_GATEWAY_CA` (the CA of the agent hostnames' certificate, which the platform sets when a private or self-signed issuer signed it); the same trust applies to push notifications, and the hostname is always checked. What the card says comes from the app: `skills=` (one `chat` skill from the name, description and suggested prompts when absent), `input_media_types=` / `output_media_types=` to replace the media types derived from the modalities (the lists are exact, a wildcard matches nothing), and `public_url=` for the interface URLs when the platform has not set `HOPSWORKS_AGENT_PUBLIC_URL` and the request's `Host` is not the right base. `a2a=False` removes the card and the routes; left unsaid, A2A is on when the `a2a-sdk` package is installed (the `agents` extra) and off, with a line in the log and `a2a: {enabled: false, reason: "sdk_missing"}` in the manifest, when it is not. The card also carries the 0.3 fields (`url`, `preferredTransport`, `protocolVersion`), so a 0.3 client can discover the agent and call it without the version header.

### Where tasks are kept

On a deployment, tasks are kept in the project's online database, in tables the platform creates (`agent_a2a_tasks` and its companions), so any replica reads, lists, cancels, answers or follows (`SubscribeToTask`) a task, and a task outlives the pod that ran it.
A local run keeps them in the process; `HOPSWORKS_AGENT_A2A_DATABASE_URL` (any async SQLAlchemy URL, `sqlite+aiosqlite:///tasks.db` say) gives a local run the database stores.
`A2AConfig(task_store="memory")` chooses the in-process store on a deployment too: tasks are then per replica and gone with the pod.
Memory is never a silent fallback: a deployment that cannot reach a database, whose author did not choose memory, serves no card and no A2A routes, and its manifest says `a2a: {enabled: false, reason: "no_database"}` (`no_database_driver` when the `agents-memory` extra is missing).
The manifest's `task_store` says which store is in use.

A `raw` part larger than `HOPSWORKS_AGENT_ARTIFACT_INLINE_BYTES` (256 KiB) is written to the deployment's artifact storage when its task is saved, and the stored task carries a `url` part pointing at `/a2a/artifacts/...` instead; when a task is still larger than `HOPSWORKS_AGENT_TASK_MAX_BYTES` (2 MiB), measured as the JSON the store writes, its largest remaining parts (`text` and `data` too, a `data` part as an `application/json` file) go the same way.
Without storage, or when it fails, the task gives up its oldest history, then the content of its largest parts, then metadata beyond the `hopsworks` key, and says so in `metadata.hopsworks.truncated`; a task that still does not fit is stored without its artifacts and history, with a short note as its status message.
A deleted task's files are removed with it; a removal that fails is retried by the sweep (20 times), and, for files in the project, by the platform when no replica is left.
`HOPSWORKS_AGENT_ARTIFACT_DIR` puts the files in a directory of the author's instead (one every replica mounts), which the platform does not know of: only a replica with that directory retries a failed removal there, so if no replica of the deployment ever runs again, those files stay and are the author's to remove.
The same holds for tasks Hopsworks deletes itself, at the end of their retention or with the deployment: it removes the files it keeps in the project, not those in the author's directory.
A streaming caller receives the bytes inline in the events; a caller that reads the task afterwards receives the URL, and fetches it with the credential it reads the task with.

### Who may see a task

By default every holder of the deployment's credential sees every task of the deployment, as `/v1/conversations` works.
An agent built with `memory_routes=False` is **private**: a task, a conversation, its memory, its open questions and its push configs belong to the caller the gateway verified (`x-hopsworks-principal`), over A2A and over `/v1/run` and `/v1/chat` alike.
Where the platform gives the deployment the gateway's public key (`HOPSWORKS_AGENT_PRINCIPAL_KEY`) and the deployment a signature must name (`HOPSWORKS_AGENT_PRINCIPAL_AUDIENCE`, `<namespace>/<deployment>`), the header counts only with the authenticator's signature over it (`x-hopsworks-principal-signature`: Ed25519 over `hopsworks-agent-principal-v1`, the deployment, the principal, the auth kind and `x-hopsworks-principal-time`, at most five minutes old, or as old as `HOPSWORKS_AGENT_PRINCIPAL_MAX_AGE_S` allows: the platform sets it to the deployment's cold-start timeout plus five minutes, since the gateway holds the request that wakes a deployment scaled to zero). The private key never leaves the Hopsworks namespace, so a workload that reaches the pod around the gateway, even one that can read the pod's spec, cannot name a caller, and a signature made for another deployment does not verify. Without the key (an older platform, a local run) the header is taken as it comes.
Another caller's task is `TaskNotFoundError`, and a new task by another caller on the same `contextId` starts an empty conversation.
The handler and the wire still see the plain ids; the caller's namespace is added where memory is stored.
Behind the gateway a private agent refuses a request that names no caller (`401`, `principal_required`); a local run has no gateway and treats every caller as `anonymous`.
The platform cannot tell apart the end users behind one shared credential: an app that calls the agent with one key on behalf of many people is itself the boundary between them.

### A task whose replica is lost

A running turn holds a lease in the database, renewed every 10 seconds.
The heartbeat also keeps the claim of a resumed turn, so a turn longer than the claim's 15 minutes is not resumed twice, and notices a cancel that reached another replica, so the handler stops within one interval even inside a tool that reports nothing (`ctx.cancelled` is set).
A replica that finds its lease taken, or cannot reach the database for three intervals, stops the turn and writes nothing more to the task.
A lease nobody renews for 30 seconds is taken by a surviving replica, or by the platform when none is left, and the task ends `FAILED` with `metadata.hopsworks {status: "executor_lost", outcome: "unknown", retryable: true}`: nothing is known about how far the handler got, so the caller decides whether to resend.
An agent whose tools are safe to repeat says so, `A2AConfig(idempotent=True, retry_lost_tasks=1)`: a surviving replica then runs the task again from the start, `attempt` counted in its metadata, and the task stays `WORKING` until it ends or the retries run out. The policy is written on the lease when the task starts, so whoever finds the task lost applies the same one, and a replica that runs the retry keeps it whatever its own configuration says; when the platform finds it, it hands the task back and a replica takes it within 10 seconds, and fails it after 90 seconds if none does. Such an agent should keep at least one replica.
A resumed turn running an action a person approved is marked on its lease before the action starts: a cancel from any replica is refused from then on, and a cancel that landed first means the action does not run.

### Push notifications

A caller registers a webhook with a message (`configuration.taskPushNotificationConfig`) or later, and the task's events are posted there, with the caller's `token` in `X-A2A-Notification-Token` and its `authentication` as the `Authorization` header.
Delivery is queued, so a slow receiver never holds the task's own stream; an event is tried again three times (after 1, 4 and 16 seconds) on a connection error or a 5xx, and never on a redirect or a 4xx.
The webhook's host is checked like a fetched URL (HTTPS, public addresses, the platform's internal allow-list, and only the hosts in `HOPSWORKS_AGENT_PUSH_ALLOWED_HOSTS` when that is set) and the request is made to the address that was checked.
Events before the last are best effort and may be dropped under backpressure; the terminal event is owed until it was delivered, and the platform delivers it when the replica could not. A receiver should tolerate duplicates and read the task for the truth.

### The extended card, and the signature

`GetExtendedAgentCard` returns the card with what the Hopsworks manifest knows (memory tiers, the conversation and feedback endpoints, tool events, the graph) under the Hopsworks extension's `agent` parameter.
On a deployment the card served at `HOPSWORKS_AGENT_PUBLIC_URL` carries a signature the platform made at start: the key never enters a pod, the platform signs only a card whose URLs it gave this deployment, and a client verifies it against the cluster's `/hopsworks-api/api/agents/jwks.json`. The manifest's `signed` says whether it is.

### Hostnames, the public card and gRPC

A cluster that serves agents on the Gateway API path can give every agent deployment a hostname of its own (`<deployment>-<serving id>.<domain>`, set up by the administrator).
The platform then sets `HOPSWORKS_AGENT_PUBLIC_URL` to `https://<host>`, the card's interfaces are at the domain root (`https://<host>/a2a`, `https://<host>/a2a/rest`), and A2A discovery works as the protocol expects: a client needs only the hostname.
Without one the path form stays, and the manifest says why under `hostname_off`: `no_domain` (the cluster configures no agent domain), `knative_mode` (a Knative-mode deployment while Envoy Gateway serves inference), `not_reserved` (the deployment owns no hostname yet: one from before hostnames were reserved that was not restarted since, or one whose hostname another deployment owns), or `not_set` (a local run or an older platform).

The card is anonymous only when the deployment asks for it, `deploy_agent(..., public_card=True)` or the "Public Agent Card" switch, and the administrator allows public cards: the gateway then lets `GET /.well-known/agent-card.json` on the agent's hostname through without a credential, and the platform sets `HOPSWORKS_AGENT_PUBLIC_CARD=true`.
What is served there is the public card, the same one an authenticated caller reads; the extended card and every other request still need the deployment's credential, and a private agent refuses them without a caller, a principal header that is present but empty included.

gRPC is served when the platform routes it to the deployment (Standard mode, gRPC on in the cluster): it sets `HOPSWORKS_AGENT_GRPC_URL` to `<host>:443`, and the card lists a `GRPC` interface at that address after the HTTP ones.
The server starts with the app, before it reports ready, on `HOPSWORKS_AGENT_GRPC_PORT` (9090) with the same handler, so a task sent over gRPC is read, followed and cancelled over HTTP and the other way round; on a stop signal it takes no new calls and the open ones get the drain budget.
The gateway passes the caller as gRPC metadata (`x-hopsworks-principal`), which a private agent reads as it reads the HTTP header, and a call without it is refused as `UNAUTHENTICATED`.
gRPC needs `grpcio`, which the agent image has (`a2a-sdk[grpc]`); without it, or when the port cannot be opened, the agent serves HTTP alone, the card names no gRPC interface and the manifest's `grpc` is false.

```python
import grpc
from a2a.client import A2ACardResolver, ClientConfig, ClientFactory
from a2a.utils.constants import TransportProtocol

# the card at the hostname: anonymous when the card is public, with the API key otherwise
card = await A2ACardResolver(http, "https://<host>").get_agent_card()


def api_key(context, callback):
    callback((("authorization", f"ApiKey {serving_key}"),), None)


credentials = grpc.composite_channel_credentials(
    grpc.ssl_channel_credentials(), grpc.metadata_call_credentials(api_key)
)
client = ClientFactory(
    ClientConfig(
        grpc_channel_factory=lambda url: grpc.aio.secure_channel(url, credentials),
        supported_protocol_bindings=[TransportProtocol.GRPC],
    )
).create(card)
```

The manifest's `a2a` lists `grpc`, `grpc_url`, `hostname`, `url` (the agent's own URL on its hostname, scheme included), `public_card` and, without a hostname, `hostname_off`, and the extended card carries the same.

### What a trace of an A2A turn holds

A turn that arrives over A2A is traced like any other: the turn's span, the model calls and the tools under it, with the caller's trace continued when the request carries one.
The `a2a-sdk` can also trace itself, wrapping its internal methods in spans of their own, dozens for one message.
That instrumentation is off in an agent built on this SDK, because those spans bury the agent's own and are most of what a traced A2A agent would store.
Set `OTEL_INSTRUMENTATION_A2A_SDK_ENABLED=true` on the deployment to turn it on, when debugging the protocol layer itself.
The `a2a-sdk` reads the variable once, when it is first imported, so a program that imports `a2a` before `hopsworks_agents.protocol` keeps the SDK's own default, which is on.

### Calling another agent

An agent calls another one with `remote_agent`: a deployment of the same project by name, or any A2A agent by URL.

```python
from hopsworks_agents.protocol import AgentApp, remote_agent

agent_app = AgentApp(name="concierge")
pricing = remote_agent("pricing-assistant")
partner = remote_agent(
    "https://agents.partner.example.com/quotes",
    headers={"Authorization": f"Bearer {partner_token}"},
)


@agent_app.chat
async def chat(request, ctx):
    quote = await pricing.ask(f"Price this order: {request.text}")
    return f"Here is the quote: {quote}"
```

A name is looked up in the project's agent directory and called with the deployment's own key (`SERVING_API_KEY`), so it works only on a deployment.
A URL is called with the `headers` given and nothing else: the deployment's key is never sent to an address the author wrote.
The credentials go to the address named and nowhere else: an interface the card names at another address is not called by an agent that has credentials to send, unless its host is listed in `credential_hosts=[...]`, and the keys a card is signed with are fetched without them.
Nothing is contacted until the first call, so `remote_agent(...)` can be made at import time.
The binding is the first of JSON-RPC and HTTP+JSON the remote card lists, or the ones named in `bindings=` (`"GRPC"` included, with `grpcio`).

| Call | What it does |
|---|---|
| `await agent.ask(text)` | Ask and return the answer's text, once the remote task completed |
| `await agent.ask_task(text)` | The same, returning the completed A2A `Task` with its artifacts |
| `agent.stream(text)` | An async iterator of the task's events (`task`, `status`, `delta`, `artifact`, `message`) |
| `await agent.send(message, return_immediately=...)` | One `SendMessage`, as the protocol answers it; nothing recorded, nothing waited for |
| `get_task`, `list_tasks`, `cancel`, `subscribe` | The rest of the A2A client surface |
| `agent.as_tool("langgraph")` | `ask` as a tool for a model, for `langgraph`, `llamaindex`, `openai_agents`, `claude_agents` or `plain` |
| `await agent.card()`, `extended_card()`, `signature()` | The remote card, and whether its signature verifies against the issuers trusted |

`ask`, `ask_task` and the tool are what a handler should use, because a handler can run more than once for one turn (`ctx.interrupt` replays it; a lost task of an idempotent agent is run again):

- **Asked once.** The remote task a call opens is recorded under the turn and the call before the handler sees it. A later run of the same turn finds the record and follows that task, so the remote agent is not asked, and does not act, a second time. A call is the earlier call that sent the same message, wherever it stood, so the same calls in another order, or with a new call ahead of them, get each its own answer; a message no earlier call sent is a new call, which takes no earlier call's place and cancels nothing. A message must therefore be the same on every run to be recognised; `key=` names a call yourself, and a named call is the same call whatever it says. The record is written before the message is sent and gets the task's id when the remote agent gives it: a run lost in between is settled by the next one, which lists the remote agent's tasks of that conversation, reads each in full and takes the one holding the message; when none does, the message is sent again under the same id to a Hopsworks agent (which opens a task for every message it takes), and `remote_outcome_unknown` is raised for any other agent, which may have answered without a task, or when the tasks cannot be listed or are kept without their messages. An answer that comes as a message, with no task behind it, is kept in the record and returned by a later run without asking. Two calls under one `key=` are one call: the second gets the first's outcome. The records are in the project's online database when the agent's tasks are (`agent_a2a_delegations`), and in the process otherwise; the manifest's `a2a.delegations` says which; a database that could not be asked at start is asked again rather than given up on. They are kept while the turn can still run again (until an A2A task's final state is stored, and as long as a question the turn asked can be answered), then dropped.
- **Its questions are yours.** When the remote task pauses on a question (`INPUT_REQUIRED`, `AUTH_REQUIRED`), the calling turn pauses with that question through `ctx.interrupt`, so the person answers in whichever client they use. The run that resumes passes the answer on and returns the remote agent's final answer. Outside a turn there is nobody to ask, and the call raises `RemoteAgentError` with code `remote_input_required` and the task. The answer to a request for credentials is a reference, never the credentials; the reference (`{"credential_ref": ...}`, a project secret's name) is passed on only to an agent found by name in the project, and each answer of a pause that asks for both input and credentials is held to its own question.
- **Waited for by reading.** A remote agent that streams is followed over its stream. Otherwise the task is read again after 5 seconds, then 10, up to every 60, until it ends or `A2AConfig(delegation_timeout=...)` (an hour) passes, which bounds the whole call, from finding the agent and settling an earlier run to a stream and the reads; the call then raises `delegation_timeout` and the remote task is left running, for a later run to find. When both agents can, the remote one is also told to post to this agent's `POST /a2a/notifications`, with a token per task and, on a deployment, a key that opens only that route. A notification only cuts the wait short: the task is read for the truth, so a duplicate, a late or a lost notification changes nothing.
- **One trace.** Every call carries the turn's `traceparent`, so the remote turn is a child span of the calling one; the turn's subject is told to an agent that declares the Hopsworks extension, beside whatever metadata the message carries.
- **One evaluation.** A trial that makes the agent call another agent of the project is the same trial there, on the platform's word for who calls: the calling deployment asks Hopsworks (`POST .../serving/{id}/agents/eval-delegation`, served only to the deployment's own workload key) for a signed delegation naming itself, the agent called and the run, and sends it in the baggage (`hopsworks.eval.delegation`). The remote agent verifies it against the cluster's keys and accepts a live run that targets the deployment it names. An `eval_per_request` agent then runs the turn as a trial; any other serves it as usual with its trace labelled as the trial's. A delegation is not passed on, and an agent called by URL gets none.

The tool is `ask` made for a model.
A model words and orders its calls anew each time the turn runs. A call that repeats an earlier request word for word follows that request's task; any other call made while requests of an earlier run are still open could be one of them reworded or a new one, and the tool does not guess, even with one to choose from: it sends nothing, tells the model what was asked before under short names (`r1`, `r2`), and the model calls again with the tool's second argument, `earlier`, set to the one it repeats or to `new`.
Most frameworks turn an exception raised in a tool into a message for the model, so the tool does not raise the pause: it tells the model the person is being asked, and the turn pauses with the remote agent's question once the handler returns.

A remote task that ends failed, cancelled or rejected raises `RemoteAgentError` (`remote_task_failed`, `remote_task_canceled`, `remote_task_rejected`) with the remote agent's message; the tool returns a sentence saying so instead, for the model to act on.
A card signed by the cluster is verified against its JWKS: the signature names the cluster's public address (`HOPSWORKS_PUBLIC_HOST`), and the keys are read from inside the cluster (`REST_ENDPOINT`), with a client that carries no credentials whichever client makes the calls; `trusted_issuers=[...]` adds issuers, and `require_signed=True` refuses an agent whose card no trusted issuer signed.
An interface the card names at another address than the one called is held to the rule for any URL an agent is handed, so a card cannot send the caller's requests into the cluster, and it is connected to at the address that was checked.
gRPC uses TLS, except to an agent named over plain HTTP, whose gRPC the platform serves without TLS on the same port; `await agent.close()` closes the HTTP client and the gRPC channels.

## Handler context (optional)

Declare a second parameter and the SDK passes a `HandlerContext` with per-turn
conveniences — `def chat(request)` and `def chat(request, ctx)` both work:

```python
@agent_app.chat
async def chat(request, ctx):
    history = ctx.history                       # turns since the last fold
    ctx.logger.info("turn for %s", ctx.conversation_id)
    await ctx.emit_event("retrieve", status="running", message="searching")
    ...
```

`ctx` exposes `conversation_id`, `request`, `memory`, `logger`, `deployment_id`,
`framework`, `response_id`/`message_id`/`turn_id`, and `emit_event`, plus the
memory accessors: `history`, `summary`, `state(scope=...)`, `recall`/`remember`/`forget`,
`system_context()`, and `subject` (see [Memory](#memory)).

## Progress (tool) events

With `AgentApp(tool_events=True)`, progress surfaces as AG-UI events on `/v1/run`
(buffered into response `metadata` on `/v1/chat`), which the chat panel renders as
progress chips. Tool calls are AG-UI tool calls (`TOOL_CALL_START`, `_ARGS`, `_END`,
`_RESULT`, with the arguments and the result); what the agent reports with
`ctx.emit_event` is an AG-UI step (`STEP_STARTED` / `STEP_FINISHED`), its status,
message and data under the event's `metadata.hopsworks`.

- **Automatic** — when tracing is active, the SDK taps the framework
  instrumentation it already runs (LangChain/LangGraph, LlamaIndex, OpenAI
  Agents, Claude Agent SDK) and emits a `running`/`done` event per tool span,
  keyed by span id. Zero code in the agent. (Requires the framework to
  propagate context into worker threads; LangChain does. Frameworks that don't
  will not auto-emit — use manual events or the trace view.)
- **Manual** — `await ctx.emit_event(name, status, message, data, event_id)`
  for custom progress; pass the same `event_id` for a call's start and end so
  the client shows one updating chip.
- **LangChain/LangGraph helper** — pipe `astream_events(version="v2")` through
  `ctx.stream_langchain(...)`: it yields the assistant text deltas and turns
  `on_tool_start`/`on_tool_end`/`on_tool_error` into tool-event chips
  automatically, with no `emit_event` calls and no dependency on tracing:

  ```python
  @agent_app.stream
  async def stream(request, ctx):
      async for delta in ctx.stream_langchain(agent.astream_events(inputs, version="v2")):
          yield delta
  ```
- **LlamaIndex helper** — `ctx.stream_llamaindex(handler)` does the same for a
  LlamaIndex workflow agent's run handler (`AgentStream` deltas + `ToolCall` /
  `ToolCallResult` chips):

  ```python
  @agent_app.stream
  async def stream(request, ctx):
      async for delta in ctx.stream_llamaindex(agent.run(msg)):
          yield delta
  ```

## Asking a person first (human in the loop)

`ctx.interrupt(...)` pauses a turn to ask a person, and returns their answer once they give it. The run ends with an AG-UI interrupt (`RUN_FINISHED` with `outcome.type` `interrupt`); the client answers with a new run on the same thread whose `resume` answers every open question, and the turn runs again from the start with the answers attached, so the same call now returns instead of pausing:

```python
@agent_app.chat
async def chat(request, ctx):
    order = await find_order(request.text)
    answer = ctx.interrupt(
        f"Refund {order.amount} to order {order.id}?",
        key=f"refund-{order.id}",
        response_schema={"type": "object", "properties": {"approved": {"type": "boolean"}}},
    )
    if answer.cancelled or not answer.payload.get("approved"):
        return "Understood, no refund."
    await refund(order)
    return "Refunded."
```

- Everything before the call runs again on resume, so ask before acting, never after.
- `key` names the question the same way each time the turn runs; without it the question is named by its place in the turn (`interrupt-0`, `interrupt-1`, ...).
- A turn can ask several times: each pause asks one question, and a client answers only what is open — the agent keeps the earlier answers.
- The agent keeps the paused turn's request (message, context, metadata, state, history), so a resume needs only the answers, and the replay sees exactly what the paused turn saw. It checks the resume answers exactly the open questions and none has passed `expires_in`. A resume on a conversation that is not waiting on anything (never paused, or answered already) is refused with 409 `nothing_to_resume`: answers nobody asked for never reach `ctx.interrupt`, and the client sends the message again instead.
- What a conversation waits on is kept by the memory store: with `ManagedMemoryService` in its own table (`agent_memory_pending_1`, created by Hopsworks), so any replica can take the answer and a restart forgets nothing. Without memory, or with `InMemoryAgentMemory`, it is kept in the process, and a resume another replica or a restarted pod receives is refused.
- A resume claims the record before the replay runs, so two replicas handed the same answer do not both run the action: the second gets 409 `resume_in_progress`. The record is deleted when the turn completes, and also when a new message moves the conversation on instead of answering; a turn that fails gives the claim back, so the person can answer again. A claim held longer than 15 minutes (a replica that died mid-turn) can be taken again. Deleting the conversation deletes the record, and a record whose questions expired goes a day later (30 days for questions with no expiry). The paused run is not a turn of its own in memory: the transcript holds the question once, with the answer that finished it.
- `/v1/chat` pauses too: the reply has `status: "interrupted"` and the questions in `interrupts`, and a request carrying `resume` (and no message) continues it. From Python, `agent.chat(None, conversation_id=..., resume={"refund-42": {"approved": True}})`.
- In an evaluation run nobody is there to answer: the runner answers from the task context's `interrupt_answers` (question id to payload) and cancels the rest.

## End-user feedback

A chat UI built on the agent's endpoint has the gateway, the serving credential and the
`trace_id` on every reply, and nothing else -- no Hopsworks address, and its users need no
Hopsworks account. So the agent takes the verdict and relays it itself:

```http
POST /v1/feedback
{"trace_id": "<metadata.trace_id of the reply>", "verdict": "negative",
 "issue_category": "wrong_tool", "corrected_answer": "...", "note": "...",
 "subject": "alice", "source": "my-portal"}
```

`verdict` is `positive`, `negative` or `false_alarm`. A client that kept no trace id sends
`conversation_id` instead and the latest turn of that conversation is rated. `subject` is who
is speaking, asserted by the client like the chat request's; the row lands in Hopsworks under
the reviewer `user:<subject>` (`user:anonymous` without one), so it never collides with a
reviewer's account, shows as **user** in the Feedback tab, and reaches the failure analysis as
a signal to triage rather than a verdict that closes the trace. `source` is optional: where
the verdict was given, a short tag of lowercase letters, digits, `_` and `-` (an agent's chat
app sends `chat-app`), stored with the row so a reviewer can tell one place's verdicts from
another's. The manifest advertises
`endpoints.feedback` and `capabilities.custom.hopsworks.feedback` (and AG-UI's `capabilities.humanInTheLoop.feedback`).

The relay runs over the deployment's own credential (`REST_ENDPOINT`, `DEPLOYMENT_ID` and the
key the platform mounts), the same way an agent reaches the feature store; outside a
deployment the route answers `503 platform_unavailable`.

## Operational endpoints

- `GET /health` — liveness (process up).
- `GET /ready` — readiness: a handler is registered and the memory backend (if
  configured) is reachable; `503` otherwise, with per-check detail.
- `GET /metrics` — the Prometheus registry of the process, served when
  `prometheus_client` is installed (the agent image has it).
  Every turn (`POST /v1/chat`, `POST /v1/run`, an A2A message over any binding,
  gRPC included) is timed to the end of its reply or of its stream, which over
  HTTP is the last byte sent; reading or cancelling an A2A task is not a turn,
  and neither is a lost task run again on another replica.
  The time goes into two histograms, both labelled `model_name` with the
  deployment's name:
  - `request_predict_seconds`, the histogram a model deployment's predictor
    publishes, with the same bucket bounds (up to 10 s), so the "Requests" row
    of the deployment dashboard in Grafana shows an agent's request rate and
    latency too, alone or summed with predictors;
  - `hopsworks_agent_request_seconds`, the same turns over bounds from 50 ms
    to 10 minutes, for the latency of turns longer than 10 s.
- With memory configured:
  - `GET /v1/conversations/{id}/messages` — the **human-facing transcript**,
    which is deliberately not what the model sees: once turns are folded they
    leave `ctx.history` but stay here, with `summary` and `summarized_through`
    marking where the two diverge. `?include=events` adds tool/event rows and
    abandoned turns.
  - `DELETE /v1/conversations/{id}` — what a client's "new session" calls to
    also drop server-side memory. Clears the conversation and its
    session-scoped state; leaves durable per-user memory alone, because
    starting a new chat must not erase what the agent knows about the person.
- `GET /v1/conversations` — every conversation this deployment holds, with its
  subject, message count and last activity.
- `DELETE /v1/conversations/{id}/summary` — drop the rolling summary and keep
  the conversation. The summary is written by a model out of what a user
  typed and then lands in every later system prompt, so a user who talks the
  agent into a false one has put it somewhere that outlives the turn. The
  folded turns come back and the next fold writes a fresh summary.
- With `long_term=True`, `GET`/`DELETE /v1/subjects/{subject}/state` let a user
  see every durable value held about them — with its provenance and whether the
  agent or an operator wrote it — and delete any of them. Caps and TTLs bound a
  false memory; being able to see and delete it is what fixes it.

### Reading memory in an `async def` handler

Every read here is a database round trip. A `def` handler runs in a worker
thread, so `ctx.history`, `ctx.summary` and `ctx.system_context()` are the
right thing to use there. In an `async def` handler they run on the event
loop, and while they do, every other conversation in the replica waits — and
so do `/health` and `/ready`. Use the awaited forms:

```python
@agent_app.chat
async def chat(request, ctx):
    history = await ctx.ahistory()
    system = MY_PROMPT + await ctx.asystem_context()
    await ctx.aremember("preferred_language", "Swedish")
```

Single-key reads and writes are round trips too: `arecall`, `aremember` and
`aforget` are the awaited forms of `recall`, `remember` and `forget`.

The memory tools are ordinary synchronous functions; a framework that awaits
tools runs them in a thread of its own, which is why they are not async here.

### Who can read and erase memory

**The boundary is the project's agents.** These routes sit behind the same
ingress as chat, and the credential that opens them is a serving key scoped to
the project. Anyone holding it can do everything here: list the conversations,
read any transcript, and delete any conversation or any subject's stored facts.
That is the intended model — a caller entitled to talk to the agent is entitled
to its memory.

There is no narrower key to hand out: a second serving key is another
project-scoped key and opens exactly the same routes. So if a client should
not have that reach — a browser or a public end-user app holding the key —
either put your own service in front of the agent, holding the key and
authenticating its own users, or stop serving the routes:

```python
agent_app = AgentApp(name="Support", memory_routes=False)
```

The agent still remembers; it just does not answer questions about what it
remembers. The chat panel's memory view and a client's "new session" call go
with them, so leave them on for an agent whose callers are your own team.

**Below that line nothing is a boundary**, and `subject` least of all: it is
asserted by the caller, so one holder of the key can read and erase another
subject's memory by naming it.

**Above it, nothing crosses.** An agent reaches its own rows only: the memory
tables are the project's own, every statement is filtered by deployment, and
the embedding feature group is per deployment — so neither another project nor
another agent in the same project can be reached from here, whatever the caller
sends. `TestDeploymentIsolation` and `TestRoutesStayInsideTheirDeployment` are
what keep it that way.

## Agent structure graph

Expose the agent's structure and the chat panel shows a **Graph** tab. For a
compiled LangGraph, pass it straight in:

```python
graph = build_graph()            # a compiled LangGraph
agent_app = AgentApp(name="My agent", graph=graph)  # or graph=graph.get_graph()
```

The SDK serves `{nodes, edges}` at `GET /v1/graph` and advertises the `graph`
capability. A **LlamaIndex `Workflow`** works too — its graph is derived from
the `@step` methods' consumed/produced event types (event nodes collapsed into
labeled edges, `StartEvent`/`StopEvent` → `__start__`/`__end__`), so a custom
workflow renders as cleanly as a LangGraph. A plain `{"nodes", "edges"}` dict
works as well; an unreadable object is ignored (the tab just won't appear).

## Extra routes

`AgentApp` is a `FastAPI` — add anything else the usual way:

```python
@agent_app.get("/my/custom/route")
def custom():
    ...
```

## Client: talking to agents, tracing and evaluation from Python

Everything the Hopsworks UI does for agents is reachable from the project's
agent-serving API. It rides the connected `hopsworks` client, so nothing else
needs configuring inside a job or a notebook, and an API key from outside.

```python
import hopsworks
from hopsworks_agents.eval.sdk import check

project = hopsworks.login()
agents = project.get_agent_serving()

# the agents: by name or id, or all of them
agent = agents.get_agent("support")
print(agent.url, agent.is_running())

# talk to one; the reply carries the conversation to continue and the trace it recorded
reply = agent.chat("Where is order 42?")
print(reply.text, reply.trace_id)
agent.chat("And order 43?", conversation_id=reply.conversation_id)
agent.give_feedback(reply.trace_id, "positive")

# or streamed: text as it is produced, the agent's steps, then the completed reply
stream = agent.chat_stream("Cancel order 43")
for delta in stream:
    print(delta, end="", flush=True)
print(stream.reply.trace_id, [t.name for t in stream.tool_events])
for frame in agent.chat_stream("Refund it").events():   # every frame: delta / tool / completed
    ...

# suites, tasks, the evaluator library
suite = agents.suites.create(
    "Refunds",
    checks=[check("llm_judge", "quality", provider="anthropic",
                  criteria=["Answers the question", "Uses the customer key"]),
            check("no_tool_error")],
    tags=["regression"],
)
suite.add_task("Refund order 42", expectations={"quality": "Confirms the refund and its amount."})
suite.import_tasks([{"question": "Where is my order?"}, {"question": "Cancel it"}])
suite = suite.publish()          # frozen; runs can say what they executed
suite.update(description="Refund flows")   # name, tags, description at any time

# runs against the agent
run = agent.run(suite, n_trials=3).wait()
for trial in run.trials():
    print(trial.task_id, trial.status, trial.latency_ms)
for result in run.results():
    print(result.evaluator_name, result.passed, result.reason)
print(agent.gates().passed)

# production: traces, sessions, feedback
for trace in agent.traces(search="customer key", search_field="messages"):
    print(trace.trace_id, trace.session_id, trace.latency_ms, trace.failed)
for turn in agent.conversation("conv_123"):
    print(turn["user"], "->", turn["assistant"])
agent.give_feedback("305b97bb...", "negative", issue_category="wrong_tool",
                    corrected_answer="Look the customer up by the key they gave.")
page = agent.feedback(verdict="negative")
print(page.count, [f.reviewer for f in page.feedback])

# failure analysis: the job, the proposals, the clusters
job = agents.jobs.ensure_review_job(agent.id, provider="anthropic", model="claude-sonnet-5-5",
                                    sources=["feedback", "errors", "judge"], read_source_code=True)
run = job.analyse().wait()                       # or job.analyse(since=..., until=...) / trace_id=...
for triage in agent.triage(page.feedback):
    print(triage.category, triage.failure_summary, triage.suspected_code_bug, triage.findings)
    agent.decide_triage(triage, "accepted")
for cluster in agent.clusters():
    print(cluster.label, cluster.size)
task = agent.promote_cluster(agent.clusters()[0])   # PENDING_REDACTION
task.confirm_redaction().add_to_regressions()
agents.jobs.run_regressions(agent.id)

# monitoring
agent.sample(evaluator=agents.evaluators.find("Hallucination"))
agent.trace_metrics(since=..., until=...); agent.llm_metrics(); agent.tool_metrics()

# lifecycle, the same as model serving's
agent = agents.deploy_agent("my_agent.py", name="support")
agent.start(); agent.restart(); agent.stop()
agent.deployment       # the hsml Deployment, for resources, scaling and logs
```

Every model keeps `raw`, the API's dict, so a field the model does not name is
still there. A refusal raises `AgentServingError` with the API's own message and
the status. Messages reach the agent through the cluster's inference gateway
(the same route the chat panel uses); outside Hopsworks the API key is the
credential, and `AgentServing(..., gateway_url=...)` names the gateway when the
library cannot discover it.

## Development

```bash
cd python && uv sync --extra dev
pytest tests/agents
```

Extras of the `hopsworks` package: `agents` (FastAPI, pydantic, OpenTelemetry: serve an
agent), `agents-eval` (the judges' provider SDKs, for the evaluation and analysis jobs),
`agents-memory` (SQLAlchemy and sentence-transformers, for durable memory). The client
half -- talking to a deployed agent, the evaluation and tracing API -- needs none of them.
The framework instrumentations (`openinference-instrumentation-*`) are installed alongside
the framework they instrument.
