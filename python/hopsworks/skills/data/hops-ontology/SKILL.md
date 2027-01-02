---
name: hops-ontology
description: Use when building an ontology system with the `ontology` factory or using one, an auto-generated business glossary and chat over the project's feature groups and SQL data sources, answered through the Hopsworks semantic layer (Auto-Ontology on Hopsworks). Auto-invoke on "ontology", "text-to-SQL", "ask my database", "business glossary", "hops ontology", "drafted metric", "/hops-factory-ontology". Input data sources with SHARED credentials or feature groups, glossaries and guides in project directories, and a question; output a Python app, jobs, a relate graph store and a vectors store, a semantic project, an embedding model from the Model Registry that the app and the jobs load on CPU by default, vLLM deployments only for models set to local, a CPU embedding deployment only for embeddings set to deployment, and answers with their semantic query and SQL, or with citations of the documents.
---

# Ontology systems

An ontology system reads the project's feature groups, among them the tables of its SQL data sources mounted as external feature groups, compiles them with an LLM into business terms, generates a semantic project of datasets and metrics over them, and answers questions about the data through the Hopsworks semantic layer.
Each system of the `ontology` factory is one ontology, named by its slug:

| Part | Name |
| --- | --- |
| Python environment | `python-agent-pipeline` when its image ships the ontology app of its release line; otherwise `ontology-<commit>`, a clone of it with the app installed at the commit the line's branch is at, shared by the project's ontology systems |
| Python app (API, UI, the chat's answers) | `<slug>`, a custom app in that environment |
| Chat agent | the name `system.yaml` records, which for a new system is `<slug>agent`, or for a slug with dashes the slug without them, `agent` and the dashes' positions joined by `x` (`sales-ontology`: `salesontologyagent5`), and past 46 characters the slug's first 29 letters and digits, `agent` and 12 hex digits of its sha256; an agent deployment of the Hopsworks agent SDK in that environment, named on the app: it holds each member's conversations, traces every turn and records the feedback given on a reply; on the system's `llm` it works on a question with tools (the app's chat for the data, Cypher on the graph, the semantic layer, changes to the ontology and its context files), reads the context files and Markdown views of the newest project copy, and ends each answer with where it came from; while that model cannot be reached the app's chat answers alone; the app's **Chat** page is its chat |
| App tables (settings, conversations, drafted metrics, the graph's history) | `<app table_prefix><table>` in the project's online database |
| Jobs | `<slug>-ingest`, `<slug>-compile` (both scheduled), `<slug>-embed`, `<slug>-reset`, `<slug>-resolve`, with documents `<slug>-documents` (scheduled), and with a UI language other than English `<slug>-translate` |
| The app's text in its UI language, only with a UI language other than English | `ui/messages.<language>.json` in the system's directory, which `<slug>-translate` writes with the system's LLM before the app first starts and after each move to a new app commit |
| Sources | external feature groups mounted from a data source's tables, reached through the project's Trino catalog of the data source, and cached, stream or external feature groups picked directly; `system.yaml` records each catalog and mount with whether the system created it |
| Semantic project | named in `ontology.yaml` (`<slug_>` by default), root `Resources/ontology/<slug>/semantic`, `FOLLOW` or `PINNED`, recorded in `system.yaml` by its id; or an existing semantic project of the project that the system adopted, at its own root and in its own mode, recorded `created: false` |
| Documents (online feature groups), only with documents | `<slug_>_passages` v1: the documents' passages and their embeddings, in an embedding index; `<slug_>_documents` v1: one row per file; `<slug_>_document_pages` v1: the PDF pages without text, skipped or scanned; `system.yaml` records them under `documents.writes` |
| Entity aliases (online feature groups) | `<slug_>_<term>_<key>_entity_alias` v1: every spelling of a term's entities in the sources, and the entity it names; `<slug_>_<term>_<key>_entity_vectors` v1: their embeddings, personal data left out. `<slug_>` is the slug with underscores, and `<key>` is 8 hex digits of the term's id, so a renamed term keeps its groups |
| Ontology graph (relate) | the store: `checkpoint-<id>` directories in `relate/graph/` of the system's directory, which whoever can read that directory reads: only the owner when it is in their home folder; the project's copy, which every member reads: `checkpoint-<generation>-v<version>-<id>` directories in `/hopsfs/Resources/ontology/<slug>/graph/` |
| Ontology vectors (relate) | the vectors store: `checkpoint-<id>` directories in `relate/vectors/` of the system's directory, derived from the graph, which whoever can read that directory reads: only the owner when it is in their home folder; its text holds sample values, so it is never copied to the project's copy |
| Models and vLLM deployments, only for models set to local, shared by the project's ontology systems | `Nemotron_3_5_Embed_1B_BF16` as `nemotronembed`, `NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8` as `nemotronllm` |
| Embedding model on CPU in the app and the jobs, the default, shared by the project's ontology systems | `multilingual_e5_base` (or `multilingual_e5_small`, or a model the user saved into the Model Registry) in the Model Registry, which the app and each job load themselves; no deployment |
| Model and CPU deployment, only for embeddings set to deployment, shared by the project's ontology systems | `multilingual_e5_base` as `e5baseembed` (or `multilingual_e5_small` as `e5smallembed`, or a model the user saved into the Model Registry as `mr<name>embed`), a Python deployment in the environment `ontology-embedding`, a clone of `python-agent-pipeline` |

The system uses two LLM roles, each a model of the project's LLM gateway (`gateway`, the default) or local, and an embedding model, which by default the app and the jobs load on CPU in their own processes (`cpu`) from the project's Model Registry, and which can also be on the gateway, local, or a CPU deployment of the project (`deployment`).
`llm` is the strong role, for SQL generation and compilation, and `llm_fast` the cheap one, for descriptions, personal data detection, foreign key suggestions, follow-up questions and charts; [references/auto_ontology/README.md](references/auto_ontology/README.md) lists which step uses which.
The factory's form picks each LLM from the models of the project's LLM gateway: the project's default model (`default`), a model of a provider a cluster administrator registered under **Cluster settings > LLM Providers** and granted the project, or one a Data owner registered for the project, named `<provider>/<model>` such as `openai/gpt-5.4` for `llm` and `openai/gpt-5.4-mini` for `llm_fast`, or a vLLM deployment of the project.
An embedding model on the gateway is named the same way, such as `openai/text-embedding-3-small` at 1,024 dimensions.
The app and the jobs call the gateway with their own Hopsworks credentials, so the provider's key stays with the gateway and none is read from a member's account, and they refuse to start when the gateway is off for the project or does not serve the model.
A local model is a vLLM deployment in the project, for sites that keep their data in the cluster: one GPU, time-sliced, serves the LLM for both roles and the embedding model.
The embedding model on CPU is `intfloat/multilingual-e5-base` (768 dimensions, English and Swedish, the default), `intfloat/multilingual-e5-small` (384, for English-only sites or little CPU), or any sentence-transformers model already in the project's Model Registry, with its query and passage prefixes.
In `cpu` mode the app holds one copy of it and each running job another, in an environment whose image carries CPU torch: `python-agent-pipeline` or a clone of it.
In `deployment` mode one Python deployment of 2 cores and 3 GB serves it to every system of the project, with one instance always up and up to four during a first build: the choice for a large catalog or several systems in one project.
[references/auto_ontology/README.md](references/auto_ontology/README.md#the-embedding-model-on-cpu) says when each mode is the right one.
Every model the project runs itself, the embedding model on CPU among them, comes from the project's Model Registry when a version of it is there, and is imported from Hugging Face only when it is not.
A cluster that cannot reach Hugging Face, such as an air-gapped one, needs each such model saved into the Model Registry by hand before the app can run, or another model chosen in the factory; [references/auto_ontology/README.md](references/auto_ontology/README.md#a-model-the-cluster-cannot-download) says how.
In an air-gapped install the LLM gateway serves models hosted in Hopsworks, an embedding model among them.

## Contract
- **Input:** SQL data sources with SHARED credentials of a type Trino reads (MySQL, PostgreSQL), feature groups of the project, or both; the semantic layer and Trino switched on; for models on the LLM gateway, the gateway switched on for the project and the models granted to it or registered for it; for the embedding model on CPU, the default, the CPU torch of the `python-agent-pipeline` image; for local models, a GPU node with time-slicing; for models the project runs itself on a cluster that cannot reach Hugging Face, the models in the project's Model Registry.
- **Output:** a running app that answers questions through the system's semantic project, with the semantic query and the SQL it planned, and drafts a metric for a question no metric answers.
- **Pre-condition:** a Data owner builds it, and `hops factory run ontology` refuses anyone else (its app queries the semantic layer as each member who opens it, which only a Data owner can set up; the example creates tables, a new catalog needs a Data owner, and delete needs a Data owner); the `hops ontology` commands and the MCP tools work in a Terminal as they are, and from a client that logs in with an API key they need `hopsable_proxy_enabled` on the cluster (as they do in a Terminal on Hopsworks before 5.3), which the build, the app and its chat agent do not need: where no proxy token is minted the build records it and verifies through the agent.

## Build one

```bash
hops factory run ontology                          # asks the form's questions here
hops factory run ontology --preset wwi-example     # the sales example: its own tables and data source
```

Then `/hops-factory-ontology <slug>` in the system's directory builds it, phase by phase (reqs, env, models, app, sources, documents, compile, verify), from [references/auto_ontology/README.md](references/auto_ontology/README.md).
The build copies the app and job launchers in [references/auto_ontology/](references/auto_ontology/) verbatim and writes only `ontology.yaml` (schema version 2, [the template](references/auto_ontology/ontology.yaml.template)) from the answers: the code is the `auto_ontology` package the environment ships.

```yaml
sources:
  - data_source: sales_mysql                 # its tables, mounted as external feature groups
    tables: [sales_orders, sales_order_lines]  # or all, with exclude: [tmp_*]
  - feature_groups:                          # or all, with exclude
      - {name: web_events, version: 2}
semantic_project: {name: sales_ontology, mode: FOLLOW}   # or PINNED
```

`tables: all` over the project's own online database leaves out the tables of apps, agents and the platform, reads each feature group through its offline table instead of its online one, and stands for every feature group of the project unless a `feature_groups` entry is given.

Documents are entries of project directories or files, each with what it is: a `glossary` (terms, definitions, synonyms, acronyms, a data dictionary's descriptions of tables and columns), a `guide` (a how-to or handbook: processes, their steps, roles and systems, business rules), both, a `policy` (read as a guide is; its business rules bind every answer of the system's chat agent), or `other`, alone, a file that is only indexed for search: its passages are searched and cited, and nothing is extracted from it.
Every file an entry covers is indexed for search, and the Data owners and Data scientists of the project search and read its passages.
The factory's form picks the files and directories in a file browser, each with its kind, which **Classify** guesses with Platform Intelligence, or none, and a directory with or without its subdirectories (`recursive: false`) and with patterns, which **Which files** makes from words; it counts the files and passages and warns above 200 files or 5,000 passages.
An item left without a kind becomes an entry with `kinds: [auto]`, which the app classifies from its files' text on the system's first documents run and keeps; the owner changes a document's kinds in the app's **Data > Documents**.
A Data owner adds files for indexing later in the app's **Data** view, which writes the entries into `ontology.yaml` and starts the documents job, creating it from the ingest job when the system has none.
A Data owner removes indexed files there too: the app drops a file's own entry and leaves the file out of every other entry with an `exclude` pattern, which it also lists under the entry's `removed`; adding the file again in the app takes back only the patterns `removed` lists.
An entry a Data owner other than the system's owner adds names them in `added_by`, and the documents job reads of it only what their own HopsFS user may read at each run.
Keep an entry's `exclude`, `removed` and `added_by` as they are when you change it by hand.
The `<slug>-documents` job reads PDF (the text layer), DOCX, XLSX, PPTX, Markdown and text into passages of at most 1,000 characters, replaces personal identifiers in them, and embeds them into `<slug_>_passages`; later runs read only new or changed files and the files of an entry whose language or role addresses changed, and a deleted file loses its passages and statements.
It then extracts what each document states into the graph, each statement with its citation, `extracted` until a member certifies or rejects it, and starts compile when that changed a term or a description.
A term is the organisation's own vocabulary: the job makes no term of a code value or a code list's label (kept as a code of the term the list names), a table or column name, an abbreviation by itself (an acronym, and a synonym of the term it expands to), a word defined only by its translation, or an everyday word such as project, whose definition goes to the term it names, which stays under **Terms from data**.
What a document states is kept in the document's language; the descriptions compile generates are written in the system's language, `language` at the top level of `ontology.yaml` (such as `sv`), else the language most of the documents' passages are in.
A PDF page without text is skipped unless the entry has `scan: true` or a member asks for a scan, and then read once by `llm.vision_model`, one model call a page.
Files in SharePoint, Google Drive or an object store are read from the project directory their sync or files ingestion copies them into.
In `python-agent-pipeline` and the terminals, `pdftotext -l 2 <file>.pdf - | head -c 4000` reads a PDF's first pages from bash, for example to classify a document before adding it.
The build estimates from the files' sizes how long the first run embeds, at the job's own rates, which on CPU make a large document set want the CPU deployment or the gateway's embedding model; the passages of every system share the cluster's OpenSearch, whose memory bounds a large set ([the README](references/auto_ontology/README.md#documents): the estimate, the run report, large document sets).

```yaml
language: sv                                 # optional: the system's language; from the documents when absent
documents:
  - path: Resources/handbooks                # a directory, with its subdirectories, or one file
    kinds: [glossary, guide]                 # required: [auto], alone, for the app to classify on its first run
    scan: false                              # read PDF pages without text with llm.vision_model
    include: ["*.pdf", "*.docx"]             # optional, as are exclude and language
    role_addresses: [planering]              # optional: words of role e-mail addresses to keep
    # removed: [old_returns.pdf]             # written by the app's Remove, beside the same pattern in exclude
    # added_by: curator                      # written by the app for an entry a member other than the owner added
  - path: Resources/notices
    kinds: [other]                           # only indexed for search
    recursive: false                         # its own files, none of its subdirectories
llm: {mode: gateway, model: openai/gpt-5.4, vision_model: null}   # null scans with the LLM itself
```

The form's **UI language** is English by default, or French, Spanish, German or Italian, written as `ui: {language: fr}` in `ontology.yaml` and absent for English.
For another language than English, the build creates `<slug>-translate` and runs it before the app first starts: the job translates the app's own text with the system's LLM into `ui/messages.<language>.json` in the system's directory, and the app shows English for what it lacks, also when the run fails.
Text from the app's server, the chat's answers and the data stay as they are.
To change the language later, set `ui.language` in `ontology.yaml`, run `<slug>-translate`, which [the README](references/auto_ontology/README.md#the-ui-language) creates when the system has none, and restart the app.

A system built before schema version 2, whose sources were the ontology's own connections, is not upgraded: its app refuses to start.
Delete it with `hops factory system delete <slug> --assets` and build it again.
A system built before the app moved to `python-agent-pipeline` runs in `python-feature-pipeline` or a clone of it: its app and jobs move to `python-agent-pipeline` or an `ontology-<commit>` clone of it, as [the README](references/auto_ontology/README.md#moving-a-built-system) says, and one in `python-feature-pipeline` itself before its app next starts, since that image no longer ships the app or torch.
A system built on relate 1.4.0 is upgraded in place when its app and jobs move to an app on relate 1.5.0 or later: the app as it starts, or a job as it checks the store out, publishes the graph's head and the vectors again as generations that relate opens read-only, and the project's copy is built from them.
One built on relate 1.5.0 needs no such step for relate 1.7.0, which reads its checkpoints as they are; an app on relate 1.5.0 does not open what one on relate 1.7.0 published, so the app is not moved back once it has served.
Move it while none of its jobs runs: the app waits 30 s for a job's lease and then does not start.

## Use one

```bash
hops ontology status <slug>                                    # can it answer, and what blocks it; exits 1 when not
hops ontology ask <slug> "Which state has the most customers, and how many?"  # the answer, its semantic query, its SQL and up to 100 rows
hops ontology ask <slug> "And in Texas?" --conversation-id <uuid>  # a follow-up in a saved conversation
hops ontology draft show <slug> <draft id>                     # a metric chat drafted for you, and where its confirmation stands
hops ontology draft confirm <slug> <draft id> --hash <hash>    # add it to the semantic project and answer the question with it
hops ontology checkpoint <slug>                                # the accepted checkpoint of the ontology graph, and where to read it
hops ontology history <slug>                                   # the earlier generations a Data owner can restore
hops ontology documents list <slug>                            # each document: kinds, pages with text, scanned, skipped, passages, statements
hops ontology documents items <slug> --kind Term --state extracted   # what the documents state, with the quote it is cited by
hops ontology documents certify <slug> <kind> <id>             # or reject: a member's decision on a statement
hops ontology documents scan <slug> <document>                 # read its PDF pages without text on the next documents run
hops ontology documents kinds <slug> <document> glossary guide # what a document is read as (or other, alone); --reset gives back its entry's
hops ontology documents delete <slug> <document>... --dry-run  # the system's owner: delete the files from the project; --passages, --statements or --all also take what was extracted
hops ontology terms certify <slug> <id>...                     # or remove: up to 200 Terms in one write; remove rejects a document's Term, skips one from data
hops semantic metrics <semantic project>                       # every metric the system's semantic project serves
hops app url <slug>                                            # the app: catalog, terms, graph, chat
```

The app is also the App view of the system on its Factory page, at `/hopsworks-api/pythonapp/<project>/<slug>/`.

Chat answers through the semantic layer, as the member who asks: it picks metrics, group-bys, filters and a time range from the served build's catalog, or a listing of rows with no metric, renders them as one MetricFlow SQL statement, and the semantic layer compiles that to the SQL Trino runs.
A group-by is named by its path, as the catalog and MetricFlow SQL write it (`customer.city.name`), a date with its grain after a colon (`order_date:month`, `DATE_TRUNC('month', order_date)` in the statement); a time range bounds the date the table is reported by, and the answer's columns have plain names (`state_province_name`, `order_date_month`).
`hops ontology ask` prints the answer, the semantic query (its kind, the project and build, the metrics and the rest of the request), the compiled SQL and the rows.
With documents, chat also answers from what they state: a question about them alone (kind `document`), or a query's result with what the documents say beside it, in one reply; each statement a document makes is numbered, and `ask` prints the citations under the answer, each with its document, place, quote and the link that opens the file, and `--json` carries them as `passages`.
A citation says where a statement came from, not that it is right.
A question no metric answers comes back with a drafted metric, `pending_confirmation`, in words and as YAML: only the member who asked sees it and confirms it, naming its hash.
Before it is offered, a value it compares a column with is written as the column holds it, and its question's query runs once with the expression written into it, so a definition Trino cannot run is drafted again.
Confirmation saves it as `models/drafted/<dataset>.<metric>.yml` and compiles; it is then `completed` with the answer, `pending_promotion` in a `PINNED` project until a Data owner promotes the build, or `failed` with the semantic layer's message, the file taken out again when the metric's query cannot run once the build serves it.
A draft that computes a metric the project serves is refused with the reason.
Chat, its earlier turns and the dashboard treat a column tagged as personal data like any other: they group, filter and show by what the served build offers over it.

The MCP server (`hopsworks-mcp`) has the same reads as tools, each taking the slug as `system`: `check_readiness`, `search_terms`, `get_term`, `get_term_columns`, `get_term_metrics` (a term's metrics and the fields over its columns), `list_system_metrics` (every metric of the system's semantic project), `describe_table`, `check_answerable` (a cheap pre-flight), `ask_question` (slow: tens of seconds, steps reported as progress; its `passages` are the answer's citations), `list_documents` and `list_document_items` (what the documents state).
Prefer a term's metrics to inventing arithmetic, and check readiness when an answer comes back empty.

The CLI and the tools reach the app through the Hopsworks app proxy with a proxy token minted for the caller, so the app sees the caller's name and applies the caller's project role.

## The semantic project

Compile generates the system's semantic project from the ontology, as `knowledge:` YAML and saved-query `.sql` files, under `Resources/ontology/<slug>/semantic`.
The factory can adopt an existing semantic project of the project instead (`semantic_project` with `root` and `adopted: true` in `ontology.yaml`): compile writes `models/generated.yml` there beside what members wrote, refuses a project whose `models/generated.yml` another system generated, and deleting the system keeps it.

| File | Written by |
| --- | --- |
| `models/generated.yml` | compile, replaced whole at every run: a dataset per feature group with its primary key, relationships from the joins, under `meta.ontology.time` the date its metrics are reported by and why (`order_date`, or `sales_orders.order_date` over a relationship), and the metrics the LLM proposes as aggregate calculations and ratios over `AGG`, each named uniquely within its dataset |
| `models/saved/<name>.sql` | compile: the certified suggested questions, as saved queries whose header names the system; members' own saved queries may sit beside them |
| `models/drafted/<dataset>.<metric>.yml` | the app, when a member confirms a drafted metric |
| any other file under `models/` | members, in Hopsworks; compile never touches it |

Compile defines over a column tagged as personal data what it defines over any other column.
A member adds or changes a definition in a file of their own under `models/`; it is compiled with the rest, and the graph mirrors the served build, so the app lists it with origin `authored` next to the `generated` and `drafted` ones.
The graph's `Metric` nodes, with `READS` to the tables and columns they read, and each column's `dimension`, the served build's field over it, mirror the served build.

## Query the ontology graph

The ontology is a [relate](https://github.com/relatedb/relate) graph store, queried with Cypher from any job, app, agent or terminal without the app.
The app publishes each edit and every job each of its steps as a new checkpoint, and a history in the app's tables accepts one generation at a time.
`relate/graph/` also holds uploads that were never accepted and older generations, so never take the newest directory there: `hops ontology checkpoint <slug>` names the accepted checkpoint.

- **The owner** reads the accepted checkpoint itself, in the system's directory, the `owner reads` path; it holds everything, sample values and rules included.
- **Every other member**, Observers included, reads the project's copy: the newest `checkpoint-<generation>-v<version>-<id>` in `/hopsfs/Resources/ontology/<slug>/graph/`, built from the accepted generation when a job ends and about 30 s after the app serves an edit, which leaves out what an Observer may not see.
  Only complete copies carry that name, and the names sort by generation, so the last one listed is the newest; `<version>` is the version of the rules the copy was built under, and each build removes older copies, copies of other versions and those an earlier system of the slug left.
  An Observer cannot mint the app's proxy token, so `hops ontology checkpoint <slug>` lists this directory with the Observer's own permissions and names the newest copy whose `publication.json` names it, its generation and the checkpoint it copies (`copy_path` in `--json`), without the owner's path or the head generation.

In the app, **Settings > Cypher** runs one read-only statement at a time, for up to 10 seconds and 1,000 rows, on the same stores: the owner on the generation the app serves or on the project's copy, every other member on the project's copy.
The `relate` CLI and the `relate-db` package are in `python-feature-pipeline`, `python-app-pipeline`, `python-agent-pipeline` and the terminal images; the terminals also carry relate's own skill for its CLI and Cypher dialect.

```bash
hops ontology checkpoint <slug>                                          # generation, publication time, and both paths
G=$(hops ontology checkpoint <slug> --json | python -c "import json, sys; print(json.load(sys.stdin)['owner_path'])")
# Every other member: G=$(ls -d /hopsfs/Resources/ontology/<slug>/graph/checkpoint-* | tail -1)
relate --read-only -d $G --json "MATCH (t:Table)-[:REPRESENTS]->(term:Term) RETURN t.name AS table, term.name AS term, term.synonyms AS synonyms"
```

```python
import json
import subprocess

import relate

graph = json.loads(subprocess.run(["hops", "ontology", "checkpoint", "<slug>", "--json"], capture_output=True, text=True, check=True).stdout)
db = relate.connect(graph["owner_path"], read_only=True)  # loads the generation into memory once
for row in db.execute("MATCH (m:Metric)-[:READS]->(t:Table) RETURN m.name AS metric, m.origin AS origin, t.name AS reads"):
    print(row)
db.close()
```

- **Always `--read-only` / `read_only=True`.** A writable open writes a log into the checkpoint, which then no longer matches its `publication.json`, and the app and the jobs refuse it; nothing written there is ever accepted.
- **relate 1.5.0 refuses a checkpoint or a project copy that relate 1.4.0 wrote** until the app or a job has published the graph again; relate's message names a writable open as the repair, which is the open the bullet above forbids.
  Run `hops ontology checkpoint` again once the app serves on relate 1.5.0 or later.
- **relate 1.5.0 does not open what relate 1.7.0 wrote** (`unsupported snapshot version 9`): a Terminal started before the upgrade keeps its relate until it is restarted.
- **A read-only handle keeps the generation it loaded.** For a newer one, run `hops ontology checkpoint` again and open what it names; a checkpoint's directory is never reused, and an old one is deleted once it is past retention.
- Each checkpoint has `publication.json` beside the store: its generation, publication time, graph model and counts.
- The labels, properties and relationships, and more queries: [references/graph.md](references/graph.md).

## Restore an earlier generation

The history keeps earlier generations of the graph: the last five, every one younger than an hour, and the last of each of the previous seven days.
A job deletes the directories of the others.
A Data owner lists the generations still there and publishes one of them again as the newest, after a bad reset for example:

```bash
hops ontology history <slug>                     # newest first: checkpoint id, generation, state, when it was accepted, what it was restored from
hops ontology restore <slug> <checkpoint id>     # publish that generation again as the newest; the app serves it when the command returns
```

- A restore adds a generation and deletes nothing: the generation it replaces stays in the history and can be restored in turn.
- It is refused while one of the system's jobs runs (HTTP 423): run it again once the job has ended.
- The vectors are rebuilt for the restored generation in the background, and until then a search can miss objects the restore brought back.
- Retention is not a backup: every generation is in the system's directory, and the store has only the HopsFS backup the deployment makes of a project's files, if any.
- A copy of an accepted checkpoint directory is a complete backup.
  The history keeps the row of every generation it accepted after its directory is deleted, so a copy put back into `relate/graph/` of the system's directory under its own name, `checkpoint-<id>`, is restored by its id with `hops ontology restore <slug> <id>`.
  It is checked against the digest the history recorded before anything changes.

## Roles

| Project role | In the app |
| --- | --- |
| Data owner | everything: compilation and PII settings, reset, restore, tags and rules, prompts, analytics, chat, drafted metrics, documents: add files for indexing, certify, reject, scan, kinds, with quotes |
| Data scientist | read, catalog edits, saved analyses, chat, drafted metrics, documents: certify, reject, scan, kinds, with quotes |
| Observer, Feature store restricted | the catalog and tags, read-only, without sample values, and what the documents state without quotes; no chat |
| Not a member | refused |

Only Data owners and Data scientists can mint the proxy token, so only they can use `hops ontology` and the MCP tools; `hops ontology checkpoint` alone also answers an Observer, and anyone on a cluster that mints no proxy token, from the project's copy.

## When it does not answer

- **409 not compiled:** run `hops job run <slug>-compile --wait`, then `hops job run <slug>-embed --wait`.
- **No source ingested:** `hops job run <slug>-ingest --wait`; its log says which source failed, and why its sources stage stopped (a catalog Trino has not loaded yet, a catalog a Data scientist may not create, a changed key of a mount).
- **The semantic project serves no build:** `hops semantic builds <semantic project>` shows the builds and their issues; in `PINNED` a Data owner promotes one.
- **App not serving:** `hops app logs <slug>`, then `hops app start <slug>`.
- **An answer from stale terms:** an edit in the app reaches the vectors once it is saved; an object whose embedding failed is left out of searches until the app or `<slug>-embed` embeds it again.
- **A stale graph:** an edit in the app is in the accepted checkpoint once it is saved, and a job's work once the job publishes it; the project's copy follows when a job ends.
- **The app does not start, and its log says the system was built with an earlier layout:** delete the system and build it again (Build one).
- **A documents run failed:** its run report, `documents/runs/<time>-<execution id>.json` in the system's directory, lists each failed file with its error, and `refused` when the vision model does not read images, which `llm.vision_model` fixes.
- **The app shows English, though `ontology.yaml` names another UI language:** `hops job logs <slug>-translate` says why its last run failed; once fixed, `hops job run <slug>-translate --wait`, then `hops app stop <slug>` and `hops app start <slug>`.
- **The app or a job does not start with the embedding model on CPU:** its log names the fix: torch missing from its environment's image (choose `deployment` or `gateway` for the embedding model), a model version not in the Model Registry, or the `embedding.dimension` to set.

## Delete

`hops factory system delete <slug> --assets` deletes what `system.yaml` says the system created, after listing it:

- the documents feature groups `documents.writes` records;
- the app and its tables, the jobs, `<slug>-translate` among them, and the entity resolution groups (only those whose description says `ontology system <slug>; term <term id>` with this system's slug and that no other system's `system.yaml` names, so a system whose slug extends this one's, `sales-eu` for `sales`, keeps its own);
- the semantic project, by the id `system.yaml` records and only while the project of that name still has that id and root, and the definitions members wrote under its root, which the delete lists before it asks; an adopted project, recorded `created: false`, is kept;
- the Trino catalogs and the mounted feature groups the system created, never those it found, and a deleted catalog's connection secret when it is among the caller's secrets (else the delete says whose it is);
- a cloned `ontology-<commit>` environment when no other system names it and no job, app or deployment runs in it (never `python-agent-pipeline` or `python-feature-pipeline`);
- the system's directory with the graph store and the vectors store in it, `Resources/<slug>`, and `Resources/ontology/<slug>`, the project's copy of the graph and the semantic project's root; of all three, the root of a semantic project that is still registered stays with the directories that lead to it, such as an adopted one or one a member created again under it, and a directory inside such a root stays whole, such as `Resources/<slug>` while a semantic project is rooted at `Resources`.

When the system's directory keeps such a root, its `system.yaml` stays until the registry entry is removed, so a delete that stops there can be run again.
A directory that holds the system's code directory or another registered system's code stays whole, and so does one that overlaps a pipeline input; whatever another system's `system.yaml` names is kept.
While the `system.yaml` of another registered system cannot be read, the delete keeps what that system could use (feature groups, feature views, data sources, mounts, catalogs, a shared environment, the semantic project and the directories the pipelines write), keeps the repository, the code directory and the registry entry, and exits 1; run it again once that `system.yaml` can be read.
A system of a clone of the factory is deleted the same way.
The data sources and the example's tables are kept, and so are the shared models and deployments while another system names them; they go with the last one only when their description names it.

## Next steps
- [hops-factory](../../platform/hops-factory/SKILL.md): the factory definitions and `hops factory system`.
- [hops-data-sources](../hops-data-sources/SKILL.md): creating the SQL data sources an ontology reads.
- [hops-semantic](../hops-semantic/SKILL.md): the semantic layer the system's semantic project lives in.
- [hops-app](../../dashboards/hops-app/SKILL.md): the custom app the system runs.
