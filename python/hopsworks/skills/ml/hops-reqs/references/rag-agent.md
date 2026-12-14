# Building a RAG agent system

An agent system with `requirements.problem.task: rag` (the help desk example) answers a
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
| `app` | the chat page: Hopsworks' chat (`@hopsworks/agent-chat`, AG-UI end to end) with the customers' events beside it | `rag_agent/app/` |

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
copied into the system. The app runs in `python-app-pipeline` itself, the base
that ships the chat package.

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
selected customer's events read in `metadata.events`. In the answer each citation
of a passage that was read is a Markdown link to its document, labelled with the
passage (`cite_links`): `[returns.pdf p.2 ¶0](<url>)`. From Python:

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

Copy `rag_agent/app/` to `<slug>/app/`, upload it to a project folder and create
the app with `deploy_app.py` (`--name`, `--agent`, `--path`, the folder), which
also restarts it after a change. It is a custom app in `python-app-pipeline`,
created with `agent=` so Hopsworks tells it where the agent is and gives it the
key members' names are signed with (**hops-agent-chat**, "Embedding the chat in an
app of your own").

The chat is AG-UI end to end, and none of it is written in this app. Never write
a chat page against the agent, and never relay its events through routes of the
app's own: the page is Hopsworks' chat page, `<HopsworksChat />` from
`@hopsworks/agent-chat/react` (React on CopilotKit, an AG-UI client), and
`hopsworks-agent-chat`, the package's chat server, runs beside the app's server
and runs each turn on the agent's `/v1/run`. The package owns the conversation,
the earlier chats, who is signed in (the member is the subject of every run, so
each person has their own chats and memory), the agent's lookups as they happen,
Markdown (an answer's table is a table), feedback and attachments. Three parts,
started by `start.sh`, the app's command:

- `hopsworks-agent-chat --port 8081 --base-path chat/`, the chat server;
- the page, built from `web/main.jsx` with the package's `buildPage` (give it the
  folder as an absolute path) into a folder outside the project;
- `app.py` (FastAPI) on `$APP_PORT`: the built page, `chat/*` forwarded to the
  chat server as it is and streamed (with the cookie and the proxy's signed
  `X-Hopsworks-User` headers, which the chat server verifies itself), and the
  help desk's own data routes.

What the help desk adds is in `web/main.jsx`, around the chat, using the hooks of
an AG-UI client rather than a protocol of its own:

- **The customer** a question is narrowed to: a box in the header that searches the
  users with events (`api/users`); empty is all customers. While one is picked the
  page gives it to the agent as AG-UI context (`useAgentContext`, `user_id`), which
  the agent reads as `request.context["user_id"]`, so one chat moves between
  general questions and customers.
- **The events**, in a panel on the right that opens, closes and is resized by its
  left edge: the latest of all customers, or of the picked one (`api/events`). A
  customer's id in it narrows the chat to that customer.
- **What an answer found**: the agent's `find_events` tool call is drawn in the
  conversation (`useRenderTool`) as what it looked for and an "N events found"
  button, and the panel lists them. A tool's result is cut short in the AG-UI
  stream, so the page sends the call's arguments to `api/events/found`, which
  reads the same events the same way; keep the two filters the same.
- **The sources**: a citation is a link in the answer, so it survives a reload. A
  click on one (`onLinkClick`) shows the passage in the panel (`api/passage`), and
  "Open the document" shows the document itself there, at the cited page
  (`api/document`, which serves only an ingested document, from the project's
  files); a Cmd/Ctrl-click on the citation opens its folder in Hopsworks.

Keep that split when the system's app shows other things beside the chat: data
routes in `app.py`, called with relative URLs, and everything said to or by the
agent through the package.
For a plain chat page with no user picker, write nothing:
`agent.create_chat_app()` (**hops-agent-chat**).
