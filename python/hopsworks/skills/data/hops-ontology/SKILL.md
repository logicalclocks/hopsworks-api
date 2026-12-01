---
name: hops-ontology
description: Use when building an ontology system with the `ontology` factory or using one, an auto-generated business glossary and text-to-SQL chat over the project's SQL data sources (Auto-Ontology on Hopsworks). Auto-invoke on "ontology", "text-to-SQL", "ask my database", "business glossary", "hops ontology", "/hops-factory-ontology". Input data sources with SHARED credentials and a question; output a Python app, jobs, a relate graph store and a vectors store, vLLM deployments only for models set to local, a CPU embedding deployment only for embeddings set to deployment, and answers with their SQL.
---

# Ontology systems

An ontology system reads the metadata of the project's SQL data sources, compiles it with an LLM into business terms mapped to tables, columns and reviewed SQL, and answers questions about the data by writing and running SQL.
Each system of the `ontology` factory is one ontology, named by its slug:

| Part | Name |
| --- | --- |
| Python environment, shared by the project's ontology systems | `ontology-<commit>`, a clone of `python-feature-pipeline` with the ontology app installed from the pinned commit |
| Python app (API, UI, chat) | `<slug>`, a custom app in that environment |
| App tables (catalog, ontology, chats) | `<app table_prefix><table>` in the project's online database |
| Jobs | `<slug>-ingest`, `<slug>-compile` (both scheduled), `<slug>-embed`, `<slug>-reset`, `<slug>-import`, `<slug>-resolve` |
| Entity aliases (online feature groups) | `<slug_>_<term>_<key>_entity_alias` v1: every spelling of a term's entities in the sources, and the entity it names; `<slug_>_<term>_<key>_entity_vectors` v1: their embeddings, personal data left out. `<slug_>` is the slug with underscores, and `<key>` is 8 hex digits of the term's id, so a renamed term keeps its groups |
| Ontology graph (relate) | the store: `checkpoint-<id>` directories in `relate/graph/` of the system's directory, which only the owner reads; the project's copy, which every member reads: `checkpoint-<generation>-v<version>-<id>` directories in `/hopsfs/Resources/ontology/<slug>/graph/` |
| Ontology vectors (relate) | the vectors store: `checkpoint-<id>` directories in `relate/vectors/` of the system's directory, derived from the graph, which only the owner reads, since its text holds sample values; it is never copied to the project's copy |
| Models and vLLM deployments, only for models set to local, shared by the project's ontology systems | `Nemotron_3_5_Embed_1B_BF16` as `nemotronembed`, `NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8` as `nemotronllm` |
| Model and CPU deployment, only for embeddings set to deployment, shared by the project's ontology systems | `multilingual_e5_base` as `e5baseembed` (or `multilingual_e5_small` as `e5smallembed`, or a model the user saved into the Model Registry as `mr<name>embed`), a Python deployment in the environment `ontology-embedding`, a clone of `python-agent-pipeline` |

The system uses two LLM roles and an embedding model, each on the project's LLM gateway (`gateway`, the default), on an OpenAI-compatible endpoint of your own (`external`), or local.
`llm` is the strong role, for SQL generation and compilation, and `llm_fast` the cheap one, for descriptions, personal data detection, foreign key suggestions, follow-up questions and charts; [references/auto_ontology/README.md](references/auto_ontology/README.md) lists which step uses which.
A model on the LLM gateway is named `<provider>/<model>`, such as `openai/gpt-5.4` for `llm`, `openai/gpt-5.4-mini` for `llm_fast` and `openai/text-embedding-3-small` at 1,024 dimensions for the embedding model, as a cluster administrator registered the provider under **Cluster settings > LLM Providers** and granted the model to the project, or is a vLLM deployment of the project.
The app and the jobs call the gateway with their own Hopsworks credentials, so the provider's key stays with the cluster, and they refuse to start when the gateway is off for the project or does not serve the model.
An external model is an OpenAI-compatible endpoint from the account variables: `LLM_URL`, `LLM_MODEL` and `LLM_API_KEY` for `llm`; `LLM_FAST_URL`, `LLM_FAST_MODEL` and `LLM_FAST_API_KEY` for `llm_fast`, each falling back to the `LLM_*` one when unset and `llm` is external too; `EMBEDDING_URL`, `EMBEDDING_MODEL` and `EMBEDDING_API_KEY` for the embedding model.
`LLM_API_KEY` is sent only to `LLM_URL`, so a fast model on an endpoint of its own needs `LLM_FAST_API_KEY`.
With OpenAI, `LLM_URL` and `EMBEDDING_URL` are `https://api.openai.com/v1`, `LLM_MODEL` is `gpt-5.4`, `LLM_FAST_MODEL` is `gpt-5.4-mini`, `EMBEDDING_MODEL` is `text-embedding-3-small` at 1,024 dimensions, `LLM_API_KEY` and `EMBEDDING_API_KEY` are the OpenAI key, and `LLM_FAST_URL` and `LLM_FAST_API_KEY` stay unset.
A local model is a vLLM deployment in the project, for sites that keep their data in the cluster: one GPU, time-sliced, serves the LLM for both roles and the embedding model.
The embedding model can also run in the project without a GPU (`deployment`): `intfloat/multilingual-e5-base` (768 dimensions, English and Swedish), `intfloat/multilingual-e5-small` (384, for English-only sites or little CPU), or any sentence-transformers model already in the project's Model Registry, with its query and passage prefixes, on a Python deployment of 2 cores and 3 GB, with one instance always up and up to four during a first build of a large catalog.
Every model served in the project comes from the project's Model Registry when a version of it is there, and is imported from Hugging Face only when it is not.
A cluster that cannot reach Hugging Face, such as an air-gapped one, needs each such model saved into the Model Registry by hand before the app can run, or another model chosen in the factory; [references/auto_ontology/README.md](references/auto_ontology/README.md#a-model-the-cluster-cannot-download) says how.
In an air-gapped install the LLM gateway serves models hosted in Hopsworks, an embedding model among them.

## Contract
- **Input:** data sources of type MySQL, PostgreSQL, ClickHouse, Snowflake or Databricks with SHARED credentials; for models on the LLM gateway, the gateway switched on for the project and the models granted to it; the account variables of each external model; for local models, a GPU node with time-slicing; for models served in the project on a cluster that cannot reach Hugging Face, the models in the project's Model Registry.
- **Output:** a running app that answers questions with their SQL, and its catalog and ontology.
- **Pre-condition:** a Data owner builds it (the example creates tables, and delete needs a Data owner); `hopsable_proxy_enabled` on the cluster for the CLI and MCP tools.

## Build one

```bash
hops factory run ontology                          # asks the form's questions here
hops factory run ontology --preset wwi-example     # the sales example: its own schema and data source
```

Then `/hops-factory-ontology <slug>` in the system's directory builds it, phase by phase (reqs, models, app, ingest, compile, verify), from [references/auto_ontology/README.md](references/auto_ontology/README.md).
The build copies the app and job launchers in [references/auto_ontology/](references/auto_ontology/) verbatim and writes only `ontology.yaml` from the answers: the code is the `auto_ontology` package the environment ships.

A system built before this version keeps its ontology in the app's tables, with a `relate.db` beside `ontology.yaml` and a `<slug>-graph` job.
It is not upgraded: its app refuses to start on the new environment.
Delete it with `hops factory system delete <slug> --assets` and build it again.
A model export from its app, taken first, keeps the terms, SQL attributes, custom analyses and zones, under new ids, for an import into the new system; rules, tag assignments, groups, PQL analyses, acronyms and query history are not in it.

A system built before its vectors moved to the vectors store is upgraded in place: the first start of its app or of one of its jobs on the new environment builds `relate/vectors/` from the accepted graph, and until then the chat answers that the vectors are being built.
Its feature groups `<slug_>_data_objects` and `<slug_>_semantic` are no longer used: delete them with `hops fg delete <slug_>_data_objects --version 1` and `hops fg delete <slug_>_semantic --version 1`.

## Use one

```bash
hops ontology status <slug>                                    # can it answer, and what blocks it; exits 1 when not
hops ontology ask <slug> "Which state has the most customers, and how many?"  # the answer, its SQL and up to 100 rows
hops ontology ask <slug> "And in Texas?" --conversation-id <uuid>  # a follow-up in a saved conversation
hops ontology checkpoint <slug>                                # the accepted checkpoint of the ontology graph, and where to read it
hops ontology history <slug>                                   # the earlier generations a Data owner can restore
hops app url <slug>                                            # the app: catalog, terms, graph, chat
```

The app is also the App view of the system on its Factory page, at `/hopsworks-api/pythonapp/<project>/<slug>/`.
The MCP server (`hopsworks-mcp`) has the same reads as tools, each taking the slug as `system`: `check_readiness`, `search_terms`, `get_term`, `get_term_columns`, `get_term_sql_attributes`, `get_sql_attribute`, `describe_table`, `check_answerable` (a cheap pre-flight) and `ask_question` (slow: tens of seconds, steps reported as progress).
Prefer a term's SQL attributes to inventing arithmetic, and check readiness when an answer comes back empty.

The CLI and the tools reach the app through the Hopsworks app proxy with a proxy token minted for the caller, so the app sees the caller's name and applies the caller's project role.

## Query the ontology graph

The ontology is a [relate](https://github.com/relatedb/relate) graph store, queried with Cypher from any job, app, agent or terminal without the app.
The app publishes each edit and every job each of its steps as a new checkpoint, and a history in the app's tables accepts one generation at a time.
`relate/graph/` also holds uploads that were never accepted and older generations, so never take the newest directory there: `hops ontology checkpoint <slug>` names the accepted checkpoint.

- **The owner**, in whose home the system's directory is, reads the accepted checkpoint itself, the `owner reads` path; it holds everything, sample values and rules included.
- **Every other member**, Observers included, reads the project's copy: the newest `checkpoint-<generation>-v<version>-<id>` in `/hopsfs/Resources/ontology/<slug>/graph/`, built from the accepted generation when a job ends and about 30 s after the app serves an edit, which leaves out what an Observer may not see.
  Only complete copies carry that name, and the names sort by generation, so the last one listed is the newest; `<version>` is the version of the rules the copy was built under, and each build removes older copies, copies of other versions and those an earlier system of the slug left.
  An Observer cannot mint the app's proxy token, so `hops ontology checkpoint <slug>` lists this directory with the Observer's own permissions and names the newest copy whose `publication.json` names it, its generation and the checkpoint it copies (`copy_path` in `--json`), without the owner's path or the head generation.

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
for row in db.execute("MATCH (c:Column)-[:FOREIGN_KEY]->(k:Column)<-[:CONTAINS]-(t:Table) RETURN c.name AS column, t.name AS references"):
    print(row)
db.close()
```

- **Always `--read-only` / `read_only=True`.** A writable open writes a log into the checkpoint, which then no longer matches its `publication.json`, and the app and the jobs refuse it; nothing written there is ever accepted.
- **A read-only handle keeps the generation it loaded.** For a newer one, run `hops ontology checkpoint` again and open what it names; a checkpoint's directory is never reused, and an old one is deleted once it is past retention.
- Each checkpoint has `publication.json` beside the store: its generation, publication time, graph model and counts.
- The labels, properties and relationships, and more queries: [references/graph.md](references/graph.md).

## Restore an earlier generation

The history keeps earlier generations of the graph: the last five, every one younger than an hour, and the last of each of the previous seven days.
A job deletes the directories of the others.
A Data owner lists the generations still there and publishes one of them again as the newest, after a bad import or reset for example:

```bash
hops ontology history <slug>                     # newest first: checkpoint id, generation, state, when it was accepted, what it was restored from
hops ontology restore <slug> <checkpoint id>     # publish that generation again as the newest; the app serves it when the command returns
```

- A restore adds a generation and deletes nothing: the generation it replaces stays in the history and can be restored in turn.
- It is refused while one of the system's jobs runs (HTTP 423): run it again once the job has ended.
- The vectors are rebuilt for the restored generation in the background, and until then a search can miss objects the restore brought back.
- Retention is not a backup: every generation is in the owner's home directory, and the store has only the HopsFS backup the deployment makes of a project's files, if any.
- A copy of an accepted checkpoint directory is a complete backup.
  The history keeps the row of every generation it accepted after its directory is deleted, so a copy put back into `relate/graph/` of the system's directory under its own name, `checkpoint-<id>`, is restored by its id with `hops ontology restore <slug> <id>`.
  It is checked against the digest the history recorded before anything changes.

## Roles

| Project role | In the app |
| --- | --- |
| Data owner | everything: sources, compilation and PII settings, reset, import and export, restore, tags and rules, prompts, analytics, chat |
| Data scientist | read, catalog edits, saved analyses, chat |
| Observer, Feature store restricted | the catalog and tags, read-only, without sample values; no chat, since chat runs SQL on the data sources |
| Not a member | refused |

Only Data owners and Data scientists can mint the proxy token, so only they can use `hops ontology` and the MCP tools; `hops ontology checkpoint` alone also answers an Observer, from the project's copy.

## When it does not answer

- **409 not compiled:** run `hops job run <slug>-compile --wait`, then `hops job run <slug>-embed --wait`.
- **No database ingested:** `hops job run <slug>-ingest --wait`; its log says which source failed.
- **App not serving:** `hops app logs <slug>`, then `hops app start <slug>`.
- **An answer from stale terms:** an edit in the app reaches the vectors once it is saved; an object whose embedding failed is left out of searches until the app or `<slug>-embed` embeds it again.
- **A stale graph:** an edit in the app is in the accepted checkpoint once it is saved, and a job's work once the job publishes it; the project's copy follows when a job ends.
- **The app does not start, and its log says the system was built with the earlier layout:** delete the system and build it again (Build one).

## Delete

`hops factory system delete <slug> --assets` deletes the app, the jobs, the feature groups, the semantic projects whose definitions are in the system's directory, the system's directory with the graph store and the vectors store in it, and the project's copy of the graph in `Resources/ontology/<slug>`.
Of the entity resolution groups, it deletes only those whose description says `ontology system <slug>; term <term id>` with this system's slug and that no other system's `system.yaml` names, so a system whose slug extends this one's (`sales-eu` for `sales`) keeps its own.
The shared models and deployments stay while another system names them, and go with the last one only when their description names it.

## Next steps
- [hops-factory](../../platform/hops-factory/SKILL.md): the factory definitions and `hops factory system`.
- [hops-data-sources](../hops-data-sources/SKILL.md): creating the SQL data sources an ontology reads.
- [hops-app](../../dashboards/hops-app/SKILL.md): the custom app the system runs.
