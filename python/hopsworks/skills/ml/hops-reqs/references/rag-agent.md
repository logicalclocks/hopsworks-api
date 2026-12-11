# Building a RAG agent system

An agent system with `requirements.task: rag` (the help desk example) answers a
user's question from documents the user uploads and from the user's recent
events. It is built phase by phase like a batch or real-time system, with these
phases, from the reference implementation in [rag_agent/](rag_agent/):

| Phase | Builds | From |
| --- | --- | --- |
| `reqs` | the docs directory, and the user's documents in it | this page |
| `data` | the events feature group, online | hops-synthetic-data |
| `features` | the chunk embedding feature group with its vector index, and the ingestion job | `rag_agent/ingest_docs.py` |
| `train` | the embedding model, downloaded from Hugging Face into the Model Registry; nothing is trained | `rag_agent/register_embedder.py` |
| `infer` | the agent deployment: a LangGraph workflow served with the Hopsworks agent SDK (`AgentApp`) | `rag_agent/agent.py`, `rag_agent/deploy_agent.py` |
| `app` | the JavaScript chat UI | `rag_agent/app/` |

Names come from `system.yaml`; the reference files carry the help desk
example's (`helpdesk_doc_chunks`, `user_events`, `helpdesk_embedder`,
`helpdeskagent`). Copy each file into the system and change only those names:
the code is tested as it is.

## reqs: the documents

Create the docs directory without asking: `hops files mkdir <data.docs.path>`
(`Resources/helpdesk-docs` for the example; creating an existing one is fine).
Then ask with `AskUserQuestion` (`ask_user` in GitHub Copilot), printing where and what:

> Upload the help desk documents to `Resources/helpdesk-docs` (in the Hopsworks
> file browser: Resources, then helpdesk-docs, then drag the files in). PDF, TXT,
> Markdown, Word (.docx) and OpenDocument (.odt) files are read.

with the options "Uploaded", "Use the sample documents" (copy
`rag_agent/sample_docs/*` there with `hops files upload`) and "Later"
(continue with the sample documents and say the ingestion job is run again
after an upload). Count the files with `hops files list`; `data.docs.files` records
the count and `data.docs.status: present` when there is at least one.

The LLM is not asked here. The `ml-agent` factory's form asked for its URL and API key and saved
them as the user's account environment variables `LLM_URL`, `LLM_API_KEY` and
`LLM_MODEL`, which Hopsworks sets in every job, app and deployment the user
starts; `inference.agent.llm` records their names, never their values. When
they are missing (`python -c "import hopsworks; hopsworks.login(); print([v.name
for v in hopsworks.get_env_vars_api().get_env_vars(include_value=False)])"`), the agent still
deploys and answers with the retrieved passages only, and the report says how to
add them (Account settings, Environment variables).

## data: the user's events

Synthetic, as **hops-synthetic-data** says, into an online feature group
`user_events` with `primary_key: [user_id, event_id]` and `event_time`: per user
a few purchases, and some of them returned, refunded, delivered late or
complained about, with `product_name` and `amount`. The agent reads a user's
events with an online read filtered on `user_id`
(`fg.filter(fg.user_id == u).read(online=True)`), so the group is
online-enabled and `user_id` is part of its key. `met` when the backfill is
materialized and an online read for one user returns rows.

## The environments

Two, because Hopsworks runs jobs only in an environment built from a feature or
training pipeline base, and an agent built on the Hopsworks agent SDK is served
from `python-agent-pipeline`, the one base that ships the SDK
(`hopsworks_agents.protocol` with its extras), LangGraph and the tracing
instrumentation. Never clone the agent's environment from an inference base
(`torch-inference-pipeline`): `AgentApp` does not import there. Both requirements
files pin the same sentence-transformers, so documents and questions are embedded
by the same library version:

```bash
hops env clone <slug>-jobs-env --from torch-training-pipeline     # ingestion and registration jobs
hops env install <slug>-jobs-env -f requirements.txt
hops env clone <slug>-agent-env --from python-agent-pipeline      # the agent deployment
hops env install <slug>-agent-env -f agent-requirements.txt
```

They are `rag_agent/requirements.txt` and `rag_agent/agent-requirements.txt`,
copied into the system. The app runs in `python-agent-pipeline` itself.

## train: the embedding model

`register_embedder.py` as the job `<slug>-register-embedder`, in `<slug>-jobs-env`
(`hops job deploy <slug>-register-embedder src/<slug_pkg>/register_embedder.py
--env <slug>-jobs-env --run --wait`): it downloads `sentence-transformers/all-MiniLM-L6-v2` (the default; another
sentence-transformers model when `training.embedding_model.repo` names one) at a
pinned revision and registers it as `training.embedding_model.name`. Record
`training: {required: false, embedding_model: {repo, revision, name, version,
dimension}, status: met}`. It is idempotent: a second run finds the revision
registered and leaves it.

## features: the chunk embeddings

`ingest_docs.py` as the job `<slug>-ingest-docs`, in `<slug>-jobs-env`
(`hops job deploy <slug>-ingest-docs src/<slug_pkg>/ingest_docs.py --env <slug>-jobs-env
--args "--docs <data.docs.path> --fg <name> --model <embedding_model.name>" --run --wait`). It reads
every document in the directory, cuts each page into chunks of paragraphs
(400 to 1200 characters, never across a page), embeds each chunk, and writes
`chunk_id, doc_name, path, url, page, offset, text, embedding` into an
online feature group with an `EmbeddingIndex` on `embedding` (cosine, the
model's dimension). `url` opens the document's folder in the file browser,
relative to the UI's origin; `page` is 1-based, `offset` the 0-based paragraph
in the page. A re-run overwrites the chunks of each document and deletes those of
documents that were removed, so **the job is the command that reads all the
documents**: run it again (`hops job run <slug>-ingest-docs --wait`) after
uploading more. Record the pipeline with its job; `met` when the group has rows
for every readable document and `find_neighbors` returns hits for a sample
question.

## infer: the agent

`agent.py` is built on the Hopsworks agent SDK, as **hops-agent-deployment** says
every agent is: load that skill before changing it. `AgentApp`
(`hopsworks_agents.protocol`) is the server, so the deployment is chat-ready in
the Hopsworks UI, speaks AG-UI (`/v1/run`, `/v1/chat`) and A2A, is traced without
tracing code, has managed memory, and can be evaluated (**hops-agent-evals**).
Never replace it with a hand-written FastAPI server or `/predict` routes, and
keep `AgentApp(framework="langgraph")` a string literal: the deployment reads it.

The agent serves the support team, not one customer: a question is general (what
the documents say, or something across customers) unless the request narrows it to
a customer. It is a LangGraph workflow with three nodes in a fixed order: `events`
(the selected customer's 20 most recent events, online; none for a general
question), `retrieve` (the query embedded and the `k` nearest chunks from the
vector index, `k` 25 by default and per request), and `answer` (both in the LLM's
context window, with the passages cited as `[doc_name p.page ¶offset]`). The two
lookups are LangChain tools the workflow calls itself, so each is a TOOL span in
the trace and a progress chip in the chat. The answering model has one lookup of
its own, `find_events`, which searches the events of all customers by product,
event type or customer, for questions such as "which customers bought X". It reads
the online table and narrows it in the pod, which suits thousands of rows; for a
larger table put the narrowing in the query. The graph is built before the server listens, so the deployment is ready
only when it can answer.

The agent has every tier of the agent SDK's memory, and keeps all of them when
the code is adapted (**hops-agent-deployment**, "Every agent has memory"):

| Tier | What the agent does with it | Where |
| --- | --- | --- |
| Working memory | the earlier turns of the conversation go in the messages, so a follow-up question is understood | `ctx.ahistory()` in `agent.py` |
| Short-term memory | older turns are folded into a rolling summary, which goes in the system prompt | `ctx.asystem_context()` in `agent.py`; the summarizer in `deploy_agent.py` |
| Semantic memory | the answering model stores how the person it helps wants answers and recalls it in a later conversation | `memory_tools("langgraph")` in `agent.py` |
| Episodic memory | the answering model searches that person's earlier conversations | the `search` memory tool; on in the policy |

Memory is the deployment's policy; the code builds no store and no checkpointer.
The summarizer is the one tier that is off until a model is named, and
`hops agent create` cannot name one, so the agent is deployed with
`deploy_agent.py`, which names the agent's own LLM: the `LLM_URL` and `LLM_MODEL`
account variables. No key is written in the policy: `agent.py` binds the
deployment's `LLM_API_KEY` to the summarizer at `LLM_URL` (`bind_summarizer_key`),
so that endpoint is never sent another provider's key. Search embeds with the
registered `helpdesk_embedder` (`search: {model: ...}`), which a pod without
internet can load, where the SDK's default model would fall back to keywords.
Without those variables it deploys the other three tiers and says so; run it
again once they are set. It also sets the framework, the chat contract, tracing
and the pod's 3 GB (torch and the embedder; the 1 GB default is OOM-killed), and
starts the agent:

```bash
python src/<slug_pkg>/deploy_agent.py --entry src/<slug_pkg>/agent.py \
  --name <inference.agent.deployment> --environment <slug>-agent-env
hops agent info <inference.agent.deployment>     # Framework: langgraph, Chat contract: hopsworks
hops agent query <inference.agent.deployment> --data '{"prompt": "Where is their refund?", "subject": "dana", "context": {"user_id": 17}}'
```

It prints the memory the running agent reports (`conversation_history`,
`summary`, `state`, `search`); record it in `inference.agent.memory`, and a tier
that reads false is a finding to fix or report, never to leave silent.
Memory belongs to the request's `subject`, the support person asking, never the
customer asked about, so one conversation can move from a general question to one
customer and on to another.
The model may call `remember`, `recall` and `search`, not `forget`: the documents
and events are in its prompt, and text in them must not be able to erase what is
kept. The prompt forbids storing contact or payment details; when the system's
requirements say what personal data may be kept, change it to match and record
that in `decisions`.
`subject` and `context.user_id` are claims the agent believes, and `find_events`
reads every customer's events: anyone who may call the agent can read any
customer's. It is a tool for the support team. When the system's requirements say
customers use it themselves, remove `find_events`, take `user_id` from the user the
front end authenticated, and make that customer the subject; record it in
`decisions`. The agent checks only that `user_id` is a whole number.
Tracing is on for a new agent; set the token prices of `LLM_MODEL` when they are
known, or cost reads zero (**hops-agent-deployment**, "Price the turns").

A request is a chat turn: the message is the question, and the request context
carries optionally `user_id` (the customer it is narrowed to, whose events are
read) and `k`. `subject` is who is asking, which keys the agent's per-user memory
and labels its traces; the app sends the signed-in member. Without `user_id`, as
from the Hopsworks chat panel, the question is general: the agent answers from the
documents and calls `find_events` when it needs events. The reply is the answer, with the
passages as `citations` (`doc_name, url, path, page, offset, score, text`), the
selected customer's events read in `metadata.events` and what `find_events`
returned in `metadata.found`. From Python:

```python
agent = project.get_agent_serving().get_agent("<inference.agent.deployment>")
reply = agent.chat("Which customers bought a standing desk?", subject="dana")
reply = agent.chat("Where is their refund?", conversation_id=reply.conversation_id, subject="dana", context={"user_id": 17, "k": 25})
reply.text, reply.citations, reply.metadata["events"], reply.trace_id
```

`measured` gets one line per benchmark run: the p99 over 50 questions of the
sample set, each sent with `agent.chat`, against `requirements.sla.agent`.
`met` when `agent.manifest()` answers (the agent is served by the SDK), a chat
turn returns citations and events, and an answer when the LLM is configured.

## app: the chat

Copy `rag_agent/app/` to `<slug>/app/` and deploy it as **hops-app** says, in
`python-agent-pipeline`. It is laid out as a chat: a sidebar with New chat, the
earlier chats of the person using the app and who is signed in; beside it a top
bar with the customer box, then the conversation and the input. A chat is about
all customers until a customer is picked in that box (it searches the users with
events as an id is typed; "All customers" clears it): the questions that follow
are narrowed to that customer in the same chat. The top bar shows the latest
events as chips (`api/events`: of all customers, or of the picked one) and its
button opens and closes a panel on the right with more of them: the picked
customer's, or the latest of all customers, each with its customer's id, which
narrows the chat to that customer when clicked. An answer that looked events up
across customers (`find_events`, in the reply's `metadata.found`) shows the events
it found in that panel, and keeps a "N events found" button under it. The panel
is resized by dragging its left edge, and keeps its width.
The page renders the answer's Markdown itself (paragraphs, lists, tables, bold,
code, links), as elements and never as HTML, and the agent is told to list several
events or customers as a table. What an answer used sits under that answer, not in
a side panel: each citation the
agent wrote (`[doc_name p.page ¶offset]`) becomes a numbered button, the cited
sources are numbered chips under the answer that open the passage in place, and
the other passages the agent read are listed on demand. The input is one rounded
bar, as in the default agent chat app: in the middle of the page under "How can I
help you today?" for a new chat, with the suggested questions below it, and under
the conversation once something is said. The earlier chats come from the agent's
memory (`api/conversations`, from `agent.memory_conversations` and
`agent.memory_transcript` for the signed-in member as the subject), so they survive
a reload, and opening one continues it. Keep that layout when the system's app shows
other things beside the chat. The sidebar says who is signed in to Hopsworks, as
the default chat app does: create the app from Python with
`project.get_app_api().create_app(..., sign_identity=True)` (`hops app create` has
no such option), and the app verifies the proxy's signed `X-Hopsworks-User`
headers (`signed_user` in `app.py`). That member is the subject of every run, so
each person has their own chats and memory; without `sign_identity` no name is
shown and everyone using the app shares one set of chats. The app speaks AG-UI,
the protocol the agent serves: Send posts `{user_id, query, thread_id}` to
`api/run` (`user_id` only when a customer is picked), the app starts a run on the
agent with `agent.chat_stream` (the agent's `/v1/run`; the member as the subject,
the customer in the context, one thread per chat) and relays the agent's AG-UI events to
the page as server-sent events, unchanged. The page writes the answer as its
`TEXT_MESSAGE_CONTENT` deltas arrive, names each lookup from `TOOL_CALL_START`,
and reads the cited passages (with a link to each document), the events the agent
read and the thread id from `RUN_FINISHED`; a `RUN_ERROR` is shown as the error.
Keep it on AG-UI: never call the agent through `predict` or a route of its own.
For a plain chat page with no user picker, write nothing:
`agent.create_chat_app()` (**hops-agent-chat**).
