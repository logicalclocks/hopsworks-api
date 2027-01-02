# Building an ontology system

The build of the `ontology` factory, phase by phase, for the system's agent (Claude Code or GitHub Copilot) in a Hopsworks terminal, run as `/hops-factory-ontology <slug>` in the system's directory.
Each phase starts with `status: running` and `started` in its block of `system.yaml` and ends with `status: met` and `finished`, written as the factory command says (never in place: `hops factory system write-doc`).
Names and shapes are fixed by the HWORKS-3744 contract; nothing here may rename them.

## Before the first phase

Only a Data owner of the project builds an ontology system: its app queries the semantic layer as each member who opens it, which only a Data owner can set up, and `hops factory run ontology` refuses anyone else.
Check your role first, before any phase or change request:

```bash
hops project list                            # ROLE of the project marked * in ACTIVE
```

When it is not `Data owner`, change nothing and set nothing in `system.yaml`: tell the user that only a Data owner of the project can build this ontology system, because its app queries the semantic layer as each member who opens it, and that a Data owner of the project builds it; then stop.

```bash
SLUG=<slug>                                  # the system, also the app's name
SLUG_=${SLUG//-/_}                           # feature groups and the semantic project use underscores
REF=/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology
SYSTEM_DIR=$(python -c "import os, pathlib; h = pathlib.Path(os.environ['HOPSFS_USER_HOME_DIR']); print(pathlib.Path.cwd().resolve().relative_to(h.parent.parent.resolve()))")
echo "$SYSTEM_DIR"                           # project-relative, such as Users/meb10000/sales-ontology
AO_REF=$(grep -o 'ontology-app@[^ ]*' $REF/requirements.txt | cut -d@ -f2)
echo "$AO_REF"                               # the branch of logicalclocks/ontology-app this release line follows
```

Outside a terminal, `REF` is `skills/data/hops-ontology/references/auto_ontology` under the installed `hopsworks` package.

The app and the jobs keep their data in this directory, beside the code: the graph and the vectors (`relate/`), each member's chat answers and the questions asked (`chats/`, `analytics/`), the dashboard's results (`dashboard/`) and the chat agent's key (`agent/`).
None of it is ever committed, so the repository ignores them before its first commit of a phase:

```bash
for d in relate/ chats/ analytics/ dashboard/ agent/; do grep -qxF "$d" .gitignore 2>/dev/null || echo "$d" >> .gitignore; done
```

A system's sources are feature groups: the tables of a SQL data source, which the ingest job mounts as external feature groups and reads through the project's Trino catalog of the data source, and cached, stream or external feature groups picked directly.
Its jobs compile business terms into a relate graph store whose root is `relate/graph/` in this directory, with a project copy in `/hopsfs/Resources/ontology/$SLUG/graph/` that every member reads, and its vectors into a second relate store, `relate/vectors/`, which whoever can read this directory reads: only the owner when it is in their home folder.
The vectors store's text holds sample values, so it has no project copy.
Compile also generates the system's semantic project under `Resources/ontology/$SLUG/semantic`, or into an existing semantic project of the project that the system adopted, whose metrics the chat queries through the Hopsworks semantic layer.
A system with documents, glossaries, guides and other files in project directories, has a sixth job, `<slug>-documents`, which indexes them for search as passages in three feature groups of the system, and reads what the glossaries and guides state into the graph, which the chat answers from with citations ([documents](#documents)).
A system whose app shows another language than English has the job `<slug>-translate`, which translates the app's own text with the system's LLM into `ui/messages.<language>.json` in this directory, before the app first starts ([The UI language](#the-ui-language)).
The jobs record what they create in this directory's `system.yaml`, which the factory wrote: the catalogs and mounts under `sources`, the semantic project under `semantic_project`, the documents feature groups under `documents.writes`.
Never move or rename `system.yaml`: a job that does not find it beside `ontology.yaml` records nothing, and `hops factory system delete` then keeps what the system created.
A system built before `ontology.yaml` schema version 2 is not upgraded: its app refuses to start on the new app; delete it with `hops factory system delete <slug> --assets` and build it again.

The form's answers are in `requirements`, each under its field id:

| Key | Values |
| --- | --- |
| `requirements.data_sources` | a list of `{name, tables, exclude, database}`: `tables` comma-separated, empty for every table; `exclude` comma-separated names or patterns, only with every table; `database` empty unless the data source lists several |
| `requirements.feature_groups` | the picked feature groups, each with its `name` and `version` |
| `requirements.all_feature_groups` | true for every feature group of the project instead of the picked ones |
| `requirements.feature_group_exclude` | comma-separated names or patterns, only with `all_feature_groups` |
| `requirements.documents` | the files and directories to index for search, empty for a system without documents: a file `{path, kind}`, with `dir: false` or no `dir`, and `kind` `glossary`, `guide`, `both`, `policy` or `other`, or no `kind` when the member left it for the app to classify, and a directory `{path, dir: true, kind, recursive, include, exclude}`, read with its subdirectories unless `recursive` is false, which is the only value written, and `include` and `exclude` lists of shell patterns below it, each absent when empty; answers written before the form had a files field have the older shape, `{path, kinds, scan, include, exclude, language}` with `kinds` `[glossary]`, `[guide]` or both, `include` and `exclude` comma-separated, and `scan` and `language` per item, which the build reads as well; an item of either shape may also carry `role_addresses`, a list of words, which the form does not ask for and only a change asked for in the system's chat adds |
| `requirements.documents_scan`, `requirements.documents_language` | for every item: true or false, whether the job reads PDF pages without text with the vision model; the documents' language, such as `sv`, absent when not answered |
| `requirements.semantic_project`, `requirements.semantic_mode` | `{create: true}` for a new project named `<slug_>`, `{create: true, name}` for a new one of that name, or `{create: false, name, id}` for an existing semantic project of the project, which the system adopts; older answers give the name as text, empty for `<slug_>`; `FOLLOW` or `PINNED`, only for a new project, since an adopted one keeps its own |
| `requirements.describe_tables` | true or false |
| `requirements.llm_mode`, `requirements.llm_fast_mode`, `requirements.embedding_mode` | `gateway` (the form's default for the LLM roles) or `local`, and for `embedding_mode` also `cpu` (the form's default), the model loaded on CPU by the app and the jobs, and `deployment`, a CPU deployment in the project; an answer without `llm_fast_mode` takes `llm_mode` for it |
| `requirements.vision_model` | the model that reads scanned pages, on the LLM's endpoint: a model on the gateway, or a deployment of the project for a local LLM; empty for the LLM's own model |
| `requirements.llm_gateway_model`, `requirements.llm_fast_gateway_model` | the model on the LLM gateway of each LLM role set to `gateway`, as the form picked it: `{source: DEFAULT}` for the project's default model (the form's default), or `{source: PROJECT \| SHARED \| EXTERNAL, id}` as `ModelServing.get_llm_models()` lists it, such as `{source: EXTERNAL, id: openai/gpt-5.4}`; an older answer is the model's name as text |
| `requirements.embedding_gateway_model` | with `embedding_mode: gateway`, the embedding model on the LLM gateway as text: `<provider>/<model>`, such as `openai/text-embedding-3-small` (the form's default), or the name of a deployment of the project |
| `requirements.embedding_deployment_model` | with `embedding_mode` `cpu` or `deployment`, `intfloat/multilingual-e5-base` (the form's default), `intfloat/multilingual-e5-small`, or `registry`, a sentence-transformers model already in the project's Model Registry; the rows of [The embedding model on CPU](#the-embedding-model-on-cpu) |
| `requirements.embedding_registry_model`, `requirements.embedding_registry_version` | with `embedding_deployment_model: registry`, the model's name in the Model Registry and its version, absent for the newest |
| `requirements.embedding_query_prefix`, `requirements.embedding_passage_prefix` | with `embedding_deployment_model: registry`, the text the model expects before a question and before a stored text, absent for none; the form drops a trailing space, so a prefix ending in `:` gets one back (e5's are `query: ` and `passage: `) |
| `requirements.embedding_dim` | the string `"1024"` (the default) or `"2048"`; `embedding_mode: local` always gets 2048, and `embedding_mode` `cpu` or `deployment` the size the model answers |
| `requirements.ingest_cadence`, `requirements.compile_cadence` | `daily`, `weekly` or `on_demand` |
| `requirements.pii_detection` | true or false |
| `requirements.example` | `wwi` for the sales example, else absent |
| `requirements.description` | who asks questions, and about what |
| `requirements.ui_language` | the language of the app's own text: `en` (the form's default), `fr`, `es`, `de` or `it`; absent, in answers written before the form asked it, for `en` |

An example system never asks: a gap goes under `unavailable` and is named at the end.

## system.yaml

Besides the phase blocks, record these keys exactly as shown, here for the slug `sales-ontology`: every name containing `sales-ontology` or `sales_ontology` follows the slug, the models and deployments keep their names, and every model version is the one the models phase imported or reused.
The schedules are for `daily`; `weekly` is `0 0 2 ? * MON`, `0 30 2 ? * MON` and `0 0 3 ? * MON`, and `on_demand` records no `schedule`; the `documents` pipeline is there only with documents, and the `translate` pipeline only with a UI language other than `en`.
The `agent` deployment is the system's chat agent, which every system has; a rebuild keeps the name its `system.yaml` records, as step 1 of the [app](#app) phase says.
The example has every model local: with neither `llm_mode` nor `llm_fast_mode` local leave out `model` and the `nemotronllm` deployment; with `embedding_mode` not local leave out the `nemotronembed` deployment and record `embedding_model` and any deployment of it as the README's models phase does, none for an embedding model on the gateway.

```yaml
app: {name: sales-ontology, url: /hopsworks-api/pythonapp/<project>/sales-ontology/}
features:
  pipelines:
    - {name: ingest, job: {name: sales-ontology-ingest,  schedule: "0 0 2 * * ?", creator: <username>}}
    - {name: compile, job: {name: sales-ontology-compile, schedule: "0 0 3 * * ?", creator: <username>}}
    - {name: documents, job: {name: sales-ontology-documents, schedule: "0 30 2 * * ?", creator: <username>}}
    - {name: embed, job: {name: sales-ontology-embed}}
    - {name: reset, job: {name: sales-ontology-reset}}
    - {name: resolve, job: {name: sales-ontology-resolve}}
    - {name: translate, job: {name: sales-ontology-translate}}
  writes:
    - {feature_group: "sales_ontology_*_entity_alias", version: 1}
    - {feature_group: "sales_ontology_*_entity_vectors", version: 1}
embedding_model: {name: Nemotron_3_5_Embed_1B_BF16, version: <imported version>}
model: {name: NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8, version: <imported version>}
serving:
  deployments:
    - {deployment: salesontologyagent5, role: agent, chat_app: salesontologyagent5_chat}
    - {deployment: nemotronllm, role: llm, model: NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8, model_version: <imported version>, shared: true}
    - {deployment: nemotronembed, role: embed, model: Nemotron_3_5_Embed_1B_BF16, model_version: <imported version>, shared: true}
```

The jobs record the rest, and nothing else writes it: the ingest job's sources stage records each Trino catalog and each mounted feature group under `sources.catalogs` and `sources.mounts`, with `created: true` for what it made and `created: false` for what it found; compile records the semantic project as `semantic_project: {id, name, root, created}`; the documents job records its three feature groups under `documents.writes`.
`hops factory system delete <slug> --assets` deletes by these records: the semantic project by its id, the documents groups, and only the catalogs and mounts the system created.
An adopted semantic project is recorded with `created: false`, and the delete keeps it and the files under its root.
Of the system's directory, `Resources/$SLUG` and `Resources/ontology/$SLUG`, the delete keeps the root of every semantic project still registered with the directories that lead to it, and keeps whole one that lies inside such a root.
When the system's directory keeps such a root, its `system.yaml` stays until the registry entry is removed, so a delete that stops there can be run again.
A directory that holds the system's code directory or another registered system's code stays whole, and so does one that overlaps a pipeline input; whatever another system's `system.yaml` names is kept.
While the `system.yaml` of another registered system cannot be read, the delete keeps what that system could use, the repository, the code directory and the registry entry, and exits 1, so it can be run again once that `system.yaml` can be read.
A system of a clone of this factory (`hops factory clone ontology <name>`) is deleted the same way, since its `requirements.system_type` is still `ontology`.
The app records the `documents` pipeline too when it creates the documents job for files added in its **Data** view.

## reqs

1. **The sales example.** With `requirements.example: wwi`, run the example setup as a Data owner (a Data scientist cannot create tables):

   ```bash
   python $REF/examples/wwi/setup.py
   ```

   It creates the `sales_*` tables in the project's online database, fills them from a fixed seed, creates the MySQL data source `sales_mysql` with SHARED credentials, and prints the one `sources` entry to use, `{"data_source": "sales_mysql", "tables": ["sales_state_provinces", ...]}`.
   That entry is the system's only source: the six tables by name, since every table of the project's online database would also take the project's feature groups.
2. **The platform.** The semantic layer and Trino must be on, and the build is told whether Trino loads a new catalog at once:

   ```python
   import hopsworks

   project = hopsworks.login()
   try:
       project.get_semantic_layer_api().get_projects()
       print("semantic layer: on")
   except Exception as err:
       print("semantic layer:", err)                     # HTTP 404 SEMANTIC_LAYER_DISABLED: it is off
   print(project.get_trino_catalog_api().get_capabilities())  # an error: Trino is off
   ```

   With `dynamicCatalogs` false, Trino loads a catalog the build creates only at its next restart, `nextScheduledRestart`: say so now, since the `sources` phase then stops until that time.
3. **The data sources.** Each must exist, have SHARED credentials, be of a type Trino reads, and have a project catalog created from it, or create one:

   ```python
   import hopsworks

   project = hopsworks.login()
   fs = project.get_feature_store()
   trino = project.get_trino_catalog_api()
   catalogs = trino.get_catalogs()
   for name in ["<each requirements.data_sources[].name>"]:
       sc = fs.get_data_source(name).storage_connector          # None: the project has no data source by that name
       if sc is None:
           print(name, "MISSING")
           continue
       template = trino.get_catalog_template(name, fs.id)
       made = [c["name"] for c in catalogs if c.get("createdFromDataSource") == name or c["name"] == f"{project.name.lower()}__{name.lower()}"]
       print(name, sc.type, getattr(sc, "database_type", None), getattr(sc, "credentials_mode", "SHARED"),
             "catalog type:", template.get("connectorType") if template.get("supported", True) else f"none ({template.get('reason')})",
             "catalog:", made or "none yet")
   ```

   Refuse, setting `reqs` `unmet` with the reason, a missing data source; one with PROVIDED credentials, whose catalog would be private to one member and which the semantic layer does not read; and one with no catalog type.
   The ingest job reads a source's declared keys through its catalog only when a Data owner runs it, so a Data scientist's system takes Platform Intelligence's suggestion or a column named like a key instead.
4. **The feature groups.** Each picked one must exist at its version (`fs.get_feature_group(name, version)`).
   With `all_feature_groups`, the ingest job takes every cached, stream and external feature group but those of agents and of ontology systems, less what `feature_group_exclude` matches.
5. **The documents.** Each `requirements.documents` item, in either shape, needs:
   - a `path` that exists in the project: a directory when the item says `dir: true`, else a file, and in the older shape either;
   - a kind or none: `kind` `glossary`, `guide`, `both`, `policy` or `other`, or in the older shape `kinds` `[glossary]`, `[guide]` or both, and no other, since the app and every job refuse an `ontology.yaml` entry with another; an item without a kind becomes an entry with `kinds: [auto]`;
   - patterns below its directory, as Hopsworks and the app check them: none empty, starting or ending with a space (a no-break space or a tab too), longer than 200 characters, holding a control character, absolute, or with a `..` part;
   - a path written as the project's datasets name it, such as `Resources/wwi_documents`: relative to the project, with no empty, `.` or `..` part, no first part `Projects`, and no `:`, `%`, backslash or control character;
   - a place the app and the documents job may read, which they refuse otherwise, the job failing its run on a refused entry and reading none of its files: not `Users` itself, nor another member's home under `Users/`, since the app and the job run as you, the system's owner, and every Data owner and Data scientist of the project searches the passages; not `$SYSTEM_DIR` itself, recursive or not, nor anything at or under its `relate`, `chats`, `analytics` or `dashboard` directory, which hold the system's graph, chats and analytics; and not a directory read with its subdirectories that holds `$SYSTEM_DIR`; another directory of the system's, such as `$SYSTEM_DIR/wwi_documents`, may be read.

   Set `reqs` `unmet` naming each item that fails.
   Then estimate, from each file's size, the passages a first documents run embeds, which with the embedding model on CPU is the job's cost by far, and how long that takes at the embedding rates the job itself uses:

   ```python
   import fnmatch
   import math
   import re
   import zipfile
   from collections import Counter
   from pathlib import Path

   import hopsworks

   ENTRIES = [  # each requirements.documents item; recursive false only when it says so; an older item's include and exclude split on commas
       {"path": "<path>", "recursive": True, "include": [], "exclude": []},
   ]
   MODE = "<requirements.embedding_mode>"
   READ = {".pdf", ".docx", ".xlsx", ".pptx", ".md", ".markdown", ".txt"}
   # Bytes of Markdown or text a passage takes, as the app's splitter cuts long text, and bytes of PDF per
   # passage, the median over a large set of PDFs, whose pages hold images and fonts beside their text; a
   # PowerPoint deck's masters, layouts and pictures outweigh its text, as the app estimates it.
   TEXT_BYTES, PDF_BYTES, PPTX_BYTES = 720, 24_000, 150_000
   # Passages embedded a second: the documents job's EMBED_RATES, and its CPU_RATE_PER_CORE of 0.75 on the job's 2 cores
   # (auto_ontology/jobs/documents.py), whose run report gives the same estimate as embed_estimate; a deployment's rate is
   # that of one instance.
   RATES = {"cpu": 0.75 * 2, "deployment": 1.5, "local": 1.5, "gateway": 100.0}


   def passages(found: Path) -> int:
       """At least one passage a heading or sheet, since a passage never crosses one."""
       suffix = found.suffix.lower()
       if suffix in {".pdf", ".pptx"}:
           return math.ceil(found.stat().st_size / (PDF_BYTES if suffix == ".pdf" else PPTX_BYTES))
       if suffix in {".docx", ".xlsx"}:
           try:
               with zipfile.ZipFile(found) as archive:
                   parts = [n for n in archive.namelist() if n in ("word/document.xml", "xl/sharedStrings.xml") or n.startswith("xl/worksheets/")]
                   xml = b"".join(archive.read(n) for n in parts)
           except zipfile.BadZipFile:
               return 1  # the job reports it as that document's error
           text = len(re.sub(rb"<[^>]+>", b"", xml))
           sections = xml.count(b'w:val="Heading') + sum(n.startswith("xl/worksheets/") for n in parts)
       else:
           data = found.read_bytes()
           text, sections = len(data), len(re.findall(rb"^#", data, re.M))
       return max(math.ceil(text / TEXT_BYTES), sections, 1)


   datasets = hopsworks.login().get_dataset_api()
   seen, files, total = set(), Counter(), 0
   for entry in ENTRIES:
       if not datasets.exists(entry["path"]):
           print(entry["path"], "MISSING")
           continue
       root = Path("/hopsfs") / entry["path"]
       below_root = root.rglob("*") if entry["recursive"] else root.glob("*")
       for found in [root] if root.is_file() else sorted(below_root):
           below = found.name if found == root else found.relative_to(root).as_posix()
           suffix = found.suffix.lower()
           if found in seen or not found.is_file() or suffix not in READ:
               continue
           if entry["include"] and not any(fnmatch.fnmatchcase(below, p) for p in entry["include"]):
               continue
           if any(fnmatch.fnmatchcase(below, p) for p in entry["exclude"]):
               continue
           seen.add(found)
           files[suffix] += 1
           total += passages(found)
   print("files:", dict(files), "passages:", total)
   print(f"embedding mode {MODE}: {RATES[MODE]} passages a second, about {math.ceil(total / RATES[MODE] / 60)} minutes")
   ```

   For the five example files of 3 to 38 KB, which make 20 passages, it gives 18.
   Tell the user the estimate.
   Above an hour, about 5,000 passages on CPU, recommend before going on `embedding_mode: deployment`, the same model on a Python deployment, to which the job sends four requests at a time and which adds instances, up to four, or the gateway's embedding model, which takes no CPU of the project; neither was measured on passages.
   Choose now: the first documents run creates the passages feature group with the embedding model's dimension.
   Above about 30,000 passages, also tell the user that the passages live in the cluster's OpenSearch, whose memory bounds them ([Large document sets](#large-document-sets)).
   Above about 200 files that are not `other`, tell the user too that the extraction reads at most 200 sections a run, so their terms and processes reach the ontology over several runs, while their passages are searchable after the first.
6. **The semantic project.** A new one, `{create: true}` with or without a `name`, or an older name: compile creates it under `Resources/ontology/$SLUG/semantic`, and stops when a project of its name is already rooted elsewhere, so check that `project.get_semantic_layer_api().get_project(<name>)` is None or rooted there.
   An existing one, `{create: false, name, id}`, is adopted: compile writes its `models/generated.yml` into it, beside what members wrote there, never creates it, and deleting the system keeps it and the files under its root, also a root in `Resources/$SLUG` or in the system's directory, whose other files the delete removes, and keeps whole a directory of the system that lies inside its root, such as `Resources/$SLUG` under a project rooted at `Resources`.
   Check it:

   ```python
   import hopsworks
   from hopsworks.client.exceptions import SemanticLayerException

   NAME, ID = "<requirements.semantic_project.name>", int("<requirements.semantic_project.id>")
   found = hopsworks.login().get_semantic_layer_api().get_project(NAME)
   if found is None:
       print(NAME, "MISSING")
   else:
       try:
           generated = found.read_file("models/generated.yml").content or ""
           first = generated.split("\n", 1)[0] or "empty"
       except SemanticLayerException as err:
           first = "none yet" if err.status_code == 404 else f"unreadable: {err}"
       print("id matches:", found.id == ID, "mode:", found.deployment_mode)
       print("root:", found.root_path, "generated.yml:", first)
   ```

   Refuse, setting `reqs` `unmet` with the reason: a project not found, or found with another id, since another project has its name now; one rooted in a member's home under `Users/`, which the other members cannot read; and one whose `generated.yml` begins with anything but `# Generated from the ontology of system <slug>.`, since another system writes it.
   Its root must be readable by every member and editable by the system's members: a confirmed drafted metric is saved under its `models/drafted/` as the member who runs the app.
   `requirements.semantic_mode` does not apply to it: it keeps its own mode.
7. **Models on the LLM gateway.** The LLM gateway is the project's OpenAI-compatible endpoint, where a cluster administrator registers external providers with their keys and grants their models to projects, and a Data owner may register providers of the project's own, so no key is in the project and none is read from a member's account.
   The app and the jobs reach it with their own Hopsworks credentials and refuse to start when it does not serve a model set to `gateway`.
   A picked LLM is named on the gateway as `default` for `{source: DEFAULT}`, the project's default model, and by its `id` for `PROJECT` and `EXTERNAL`; an older answer's text is the name.
   When the default is a DeepSeek model that `granted` below names, write that name instead of `default` for an LLM role: the app turns a DeepSeek model's thinking off by its name, and with it on a page of a document takes minutes.
   The form and `hops factory run` offer no `SHARED` model for these fields, but an older answer may still hold one.
   A `SHARED` pick sets `reqs` `unmet`: the app and the jobs call the project's own gateway, which does not serve another project's deployment, so ask for a model of this project.
   Check the names here first:

   ```python
   import hopsworks

   project = hopsworks.login()
   serving = project.get_model_serving()
   state = serving._serving_api._get_llm_gateway()  # get_llm_gateway() leaves out externalModels
   granted = sorted(m["name"] for m in state.get("externalModels") or [])
   print("available:", state["available"], "enabled:", state["enabled"], "blocked by:", state.get("reservedDeployment"))
   print("granted:", granted, "default:", state.get("defaultModel"), "routable:", state.get("defaultRoutable"))
   # Only the roles set to gateway; llm.vision_model only when requirements.documents_scan is true, or an older item scans, and requirements.vision_model is set.
   for role, model in {"llm": "<model>", "llm_fast": "<model>", "embedding": "<model>", "llm.vision_model": "<model>"}.items():
       if model == "default":
           served = bool(state.get("defaultRoutable"))
       else:
           served = model in granted or ("/" not in model and serving.get_deployment(model) is not None)
       print(role, model, "ok" if served else "NOT SERVED")
   ```

   - `available: False`: the cluster does not publish the LLM gateway; the user asks a cluster administrator to turn it on.
   - `enabled: False`: the LLM gateway is switched off for the project; a Data owner switches it on in the project's settings, under **LLM gateway**, or with `project.get_model_serving().set_llm_gateway(True)`.
   - `blocked by` a deployment name: that deployment has the gateway's name and stops it for the project; it is renamed or deleted.
   - `default` `NOT SERVED`: the project has no default model the gateway can reach; a Data owner sets one in the project's settings, under **LLM gateway**, or the user picks a model.
   - another `NOT SERVED`: the user asks a cluster administrator to register the provider under **Cluster settings > LLM Providers** (`/settings/llm-providers`) and grant the model to the project, or a Data owner registers a provider for the project in the project's settings, under **LLM gateway**; the name must be exactly one of `granted`: a provider registered as `openai-eu` makes `openai-eu/gpt-5.4`, and the build writes that name.

   Any of these sets `reqs` `unmet`, naming what to ask for; the `local` mode is the alternative.
   The gateway routes a request by its model name alone, so a granted embedding model such as `openai/text-embedding-3-small` answers `/embeddings`.
   An administrator registers it with the chat capability, since every registered model declares chat, messages or responses: the check takes a model by its name and never by its capabilities.
8. **The embedding dimension.**
   The runtime asks an embedding model on the gateway for `requirements.embedding_dim` dimensions through the `dimensions` field of the embeddings request, so the model must take that field (OpenAI's text-embedding-3 models do) or return that size anyway.
   With `embedding_mode: local` the dimension is 2048 whatever the answer, since the local deployment returns 2048 dimensions and the runtime does not truncate them: when the answer was `"1024"`, say so in the phase's report.
   With `embedding_mode` `cpu` or `deployment` it is the size the model answers, whatever the answer: 768 for `intfloat/multilingual-e5-base` and 384 for `intfloat/multilingual-e5-small`, and the models phase measures it for any model; say so in the phase's report too.
   `embedding_deployment_model: registry` without an `embedding_registry_model` sets `reqs` `unmet`, naming the field.
9. **ontology.yaml.** Write `ontology.yaml` in this directory from `$REF/ontology.yaml.template`, the only file written from the answers:
    - `name` and `app` are the slug;
    - `embedding.mode` and `llm.mode` are `requirements.embedding_mode` and `requirements.llm_mode`;
    - in cpu mode, the default, `embedding.model` is the registry name of `requirements.embedding_deployment_model`'s row in [The embedding model on CPU](#the-embedding-model-on-cpu), `multilingual_e5_base` or `multilingual_e5_small`, and for `registry` `requirements.embedding_registry_model`; `embedding.query_prefix` and `embedding.passage_prefix` are the row's, e5's, and for `registry` `requirements.embedding_query_prefix` and `requirements.embedding_passage_prefix`, null when absent; `embedding.model_version` is the version the models phase writes; the app and the jobs load the model themselves and read no account variable;
    - in the other modes leave out `embedding.model_version`, `embedding.query_prefix` and `embedding.passage_prefix`; in gateway mode `embedding.model` is `requirements.embedding_gateway_model` and `llm.model` the name of `requirements.llm_gateway_model` (step 7), and the runtime reads no account variable; in local mode `llm.model` is null and `embedding.model` is `nvidia/Nemotron-3.5-Embed-1B-BF16` with `embedding.deployment` `nemotronembed`;
    - in deployment mode `embedding.model` is `requirements.embedding_deployment_model` and `embedding.deployment` its deployment in [The embedding model on CPU](#the-embedding-model-on-cpu), `e5baseembed` or `e5smallembed`, and for `registry` `embedding.model` is `requirements.embedding_registry_model` and `embedding.deployment` the deployment named after it there; the runtime calls that deployment and reads no account variable;
    - `llm_fast` stays commented out when `requirements.llm_fast_mode` is `requirements.llm_mode` and, in gateway mode, `requirements.llm_fast_gateway_model` names the same model as `requirements.llm_gateway_model`: the cheap role then takes `llm`'s mode and model; otherwise uncomment it, with `mode` the answer, `deployment: nemotronllm`, and `model` the name of the fast model on the gateway (step 7) in gateway mode, else null;
    - `embedding.dimension` is `requirements.embedding_dim` as a number, 2048 in local mode, and in cpu and deployment mode 768 for e5-base, 384 for e5-small and the answer for a registry model until the models phase writes the size the model answers; `embedding.request` stays `v1-prefix`;
    - `sources` has one `data_source` entry per data source: `tables: all` when its `tables` answer is empty, with `exclude` split on commas, else `tables` split on commas and no `exclude`; `database` only when answered;
    - then, when any feature group is picked, one `feature_groups` entry listing them as `{name, version}`, or with `all_feature_groups` the entry `{feature_groups: all, exclude: [...]}`; no entry otherwise;
    - `semantic_project` for a new project has `name`, the answer's `name` or the older answer's text, or `<slug_>` when neither is given, and `mode`, `requirements.semantic_mode`; for an adopted one, `{create: false, name, id}`, it has `name`, `root`, the project's `root_path` as the semantic layer gives it, and `adopted: true`, and no `mode`, which the project keeps; never `create` or `id`: compile finds the project by its name and root and records its id in `system.yaml`;
    - `llm.vision_model` is `requirements.vision_model`, null when it is empty, and the job then scans with `llm`'s model;
    - `documents` has one entry per `requirements.documents` item, in its order, and no `documents` key without an item:
      - `path` without a leading or trailing `/`;
      - `kinds` from `kind`: `glossary` as `[glossary]`, `guide` as `[guide]`, `both` as `[glossary, guide]`, `policy` as `[policy]` and `other` as `[other]`, alone; an item without a kind as `[auto]`, alone, which the app classifies from the entry's text on the first documents run ([documents](#documents)); an older item's `kinds` as answered;
      - `recursive: false` only for a directory item that says so;
      - `include` and `exclude` as lists, an older item's split on commas, each only when not empty;
      - `scan: true` when `requirements.documents_scan` is true, or an older item's own `scan` is;
      - `language`, `requirements.documents_language` or an older item's own, only when answered;
      - `role_addresses` only when the item has it;
      - never `dir` or `kind`: the app and every job refuse an entry with a key they do not know;
      - never `removed`, which only the app's **Remove** writes, or `added_by`, which only the app writes ([documents](#documents)); when you write `ontology.yaml` again for a system that has one, keep each entry's `exclude`, `removed` and `added_by` as they are;
    - `pii_detection` and `describe_tables` are their answers;
    - `ui: {language: <code>}` is `requirements.ui_language` when it is `fr`, `es`, `de` or `it`, with `jobs.translate: <slug>-translate`; leave both out for `en` or no answer, since the app shows English without them;
    - `jobs.documents` is `<slug>-documents` when `documents` has an entry, and left out without one: the app finds the documents job by this name, to show and start its runs ([documents](#documents));
    - `entity_resolution_pii` is false: entity resolution leaves columns tagged as personal data alone unless an administrator sets it true later.
    Before a build with `describe_tables` (the form's default), tell the user once that the build samples up to 50 rows of each table it mounts, before personal data is detected, for the project's default LLM, which Platform Intelligence calls, to write the feature descriptions.
    `tables: all` over the project's own online database leaves out the tables of apps, of agents and of the platform, reads each feature group through its offline table instead of its online one, and, unless a `feature_groups` entry is written, stands for every feature group of the project too.

Record `reqs: {status: met, data_sources: [{name, type, credentials: SHARED, catalog: <name, or "created by the sources phase">}], feature_groups: <the picked ones, or all>, documents: {items: <n>, files: <n>, passages_estimate: <n>, embed_minutes: <n>}, semantic_project: {name, new: <true or false>, mode}, ui_language: <code>}`, `documents` only with documents, an adopted project's own `mode`, and `ui_language` `en` for no answer.

## env

The app and the jobs run in `python-agent-pipeline` itself when its image ships the ontology app of its release line, installed from a branch of the app's repository, and otherwise in `ontology-<first 8 characters of $AO_COMMIT>`, a clone of `python-agent-pipeline` with the app installed at the commit the branch `$AO_REF` is at.
`AO_COMMIT`, the commit of the app the system runs, comes out of this phase: the image's when the image ships the app, else the one the clone is made for.
The agent image carries the CPU torch and sentence-transformers the embedding model on CPU needs, and the document readers; `python-feature-pipeline` no longer ships the app or torch.
The clone is shared by the project's ontology systems: reuse it when another system already made it, and a newer commit of the branch makes a new one.
Move a system to a commit whose `relate-db` is newer than the image's only once the images ship that relate (step 1's `relate`, the image's `relate --version`): the `relate` CLI stays at the image's release, and an older relate cannot open what a newer one writes.
The repository commits the built web UI, so the install needs no Node.

1. **What the image ships.** Run `$REF/app_commit.py` as a Python job in `python-agent-pipeline`, every time: it prints the app the image ships, its version and the commit pip recorded for it, and the image's `relate` version:

   ```bash
   cp $REF/app_commit.py .
   ```

   ```python
   import hopsworks

   SLUG, SYSTEM_DIR = "<slug>", "<SYSTEM_DIR>"
   project = hopsworks.login()
   api = project.get_job_api()
   config = api.get_configuration("PYTHON")
   config["appPath"] = f"/Projects/{project.name}/{SYSTEM_DIR}/app_commit.py"
   config["environmentName"] = "python-agent-pipeline"
   job = api.create_job(f"{SLUG}-app-commit", config)
   execution = job.run(await_termination=True)
   out, _ = execution.download_logs()
   print(open(out).read().strip().splitlines()[-1])    # {"version": "1.3.0", "commit": "<40 hex>", "ref": "main", "agent": true, "relate": "1.7.0"}
   job.delete()
   ```

   Delete `app_commit.py` from this directory afterwards.
   The image ships its release line's app when `ref` is a branch name, any value other than `null` and a 40-character commit.
   An image that installed the app at a commit prints that commit as `ref`, one that installed it from a wheel prints `null` for `commit` and `ref`, and one without the app `null` for the version too: none of them ships the release line's app.
   Decide from this job, not from `hops env libraries python-agent-pipeline`: that list is what the platform recorded for the environment, and it can lag an image pushed after it.
2. **The image's environment.** When it ships the app, `ENV=python-agent-pipeline` and `AO_COMMIT` is the `commit` the job printed: nothing is cloned or installed.
3. **A clone.** Otherwise the app is installed from GitHub, at the commit `$AO_REF` is at, into `ENV=ontology-${AO_COMMIT:0:8}`.
   A cluster without internet access cannot reach GitHub: there, set `env` `unmet` and say that the cluster's `python-agent-pipeline` image must ship the app.
   Cloning and installing the app's dependencies takes several minutes, so say so before it starts:

   ```bash
   AO_COMMIT=$(git ls-remote https://github.com/logicalclocks/ontology-app "refs/heads/$AO_REF" | cut -f1)
   sed "s|ontology-app@$AO_REF|ontology-app@$AO_COMMIT|" $REF/requirements.txt > requirements.txt
   ```

   ```python
   import hopsworks

   ENV, SYSTEM_DIR = "<ENV>", "<SYSTEM_DIR>"
   env_api = hopsworks.login().get_environment_api()
   if env_api.get_environment(ENV) is None:
       env = env_api.create_environment(
           ENV,
           description="The ontology app for the project's ontology systems",
           base_environment_name="python-agent-pipeline",
           await_creation=True,
       )
       env.install_requirements(f"{SYSTEM_DIR}/requirements.txt", await_installation=True)
   print(ENV, "ready")
   ```

   `install_requirements` returning without an error is the success signal.
   Then run step 1's job once more with `config["environmentName"] = ENV`: its line must show `commit` equal to `$AO_COMMIT` and `"agent": true`.
   With another commit the install did not take; with `"agent": false` the environment cannot run the chat agent's launcher, so set `env` `unmet` and say which it is, since the app phase would otherwise deploy an agent that cannot start.
   A failed install leaves the clone behind without the package: read the error, delete the clone with `env_api.get_environment(ENV).delete()`, fix the cause and run the block again.

Record `env: {status: met, name: <ENV>, auto_ontology_commit: <AO_COMMIT>, cloned: <true for ontology-..., false for python-agent-pipeline>}`.
`hops factory system delete` deletes a clone only when no other system names it and no job or app runs in it, and never `python-agent-pipeline` or `python-feature-pipeline`.

### Moving a built system

A built system moves to the environment of a newer app when steps 1 to 3 above give another `AO_COMMIT` than its `env.auto_ontology_commit`: they give `ENV`, `python-agent-pipeline` or an `ontology-<commit>` clone of it.
A system built before the app moved, whose `env.name` is `python-feature-pipeline` or an `ontology-<commit>` clone of it, moves the same way, since `python-feature-pipeline`'s image no longer ships the app, torch or sentence-transformers.
Then, with the system's schedules paused and none of its jobs running (the app waits 30 s for a job's lease and then does not start), stop the app, move it and its jobs, translate the new commit's text when the UI language is not `en`, and start it:

```python
import hopsworks
import yaml

SLUG, ENV = "<slug>", "<ENV>"
project = hopsworks.login()
apps, jobs = project.get_app_api(), project.get_job_api()
apps.get_app(SLUG).stop()
# The app is the job named <slug>, so saving its configuration moves it as it moves the system's jobs; the names are
# listed, since another system's slug may start with this one's.
for name in [SLUG] + [f"{SLUG}-{job}" for job in ("ingest", "compile", "embed", "reset", "resolve", "documents", "translate")]:
    job = jobs.get_job(name)
    if job is not None:
        job.config["environmentName"] = ENV
        if name == SLUG:
            # The app queries the semantic project as the member who asks; only a Data owner can turn it on.
            job.config["semanticAccess"] = True
        job.save()
        print(name, jobs.get_job(name).config["environmentName"])
translate = jobs.get_job(f"{SLUG}-translate")
if translate is not None and (yaml.safe_load(open("ontology.yaml")).get("ui") or {}).get("language", "en") != "en":
    # The new commit's app may have new or changed text, which the run translates, keeping the rest.
    execution = translate.run(await_termination=True)
    print(translate.name, execution.final_status)
    if execution.final_status != "SUCCEEDED":
        out, err = execution.download_logs()
        print(open(err or out).read()[-3000:])
apps.get_app(SLUG).run(await_serving=True)
print(apps.get_app(SLUG).environment_name)
```

A translation that fails leaves the app in English for the text the run did not translate: tell the user with the log it printed, and run it again as [The UI language](#the-ui-language) says once the cause is fixed.
Then run steps 1 and 5 of the [app](#app) phase again, after copying the agent's launcher as that phase does: they deploy the chat agent in `ENV` from the new commit's code, and give its chat app the page this skill ships.
A system built before it had a chat agent gets one this way: record it under `serving.deployments` and `chat: agent` in the `app` block, as the app phase says.
Then record the new `env` block and resume the schedules.
Tell the user which environment the system moved from and to.
A system that moved from `python-feature-pipeline` itself must move before its app next starts on an image without the app, or the app does not start.

## models

With `embedding_mode: cpu`, the default, the phase takes the embedding model from the project's Model Registry and deploys nothing: the app and the jobs load it themselves ([The embedding model on CPU](#the-embedding-model-on-cpu)).
With `embedding_mode: deployment` it deploys that model as a Python deployment ([The CPU embedding deployment](#the-cpu-embedding-deployment)).
Each model set to `local` it deploys with vLLM, below.
With no model set to `local` and the embedding model on the gateway, there is nothing to do: set the phase `skipped`.
The models and the deployments are shared by every ontology system of the project: reuse what another system already made.
Each model comes from the project's Model Registry first, and is imported from Hugging Face only when the registry has no version of it and the cluster can download it: [A model the cluster cannot download](#a-model-the-cluster-cannot-download).
One `nemotronllm` deployment serves every LLM role set to `local`.

| Role | Hugging Face id | Revision | Registry name | Deployment | vLLM config |
| --- | --- | --- | --- | --- | --- |
| embed (`embedding_mode: local`) | `nvidia/Nemotron-3.5-Embed-1B-BF16` | `e24ca1e346bcc53572bd7bdc02b3e8ebf66c197c` | `Nemotron_3_5_Embed_1B_BF16` | `nemotronembed` | `vllm/embed.yaml` |
| llm (`llm_mode` or `llm_fast_mode` local) | `RedHatAI/NVIDIA-Nemotron-3.5-Lightning-30B-A3B-FP8` | `bff279eb543e15f7c0e3f922661e66a1b78ac2e0` | `NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8` | `nemotronllm` | `vllm/llm.yaml` |

The LLM checkpoint is about 32 GB, so an import of it takes a while: say so before it starts.
The two deployments share one GPU through time-slicing (a cluster prerequisite: the NVIDIA device plugin with `replicas: 2`), each requesting `nvidia.com/gpu: 1` and running one replica; their `gpu-memory-utilization` caps (0.12 and 0.80) are what keep them apart.
The configs carry no `served-model-name`: Hopsworks passes the deployment name, which is the `model` of every request.

```python
import os
import sys

import hopsworks
from hsml.llm.predictor import Predictor as VllmPredictor
from hsml.resources import PredictorResources, Resources
from hsml.scaling_config import PredictorScalingConfig

SLUG = "<slug>"
REF = "/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"
CONFIGS = "Resources/ontology-vllm"   # shared by the project's ontology systems, outlives each of them
WANTED = [  # embed for embedding_mode: local, llm for llm_mode or llm_fast_mode local; embed first
    ("embed", "nvidia/Nemotron-3.5-Embed-1B-BF16", "e24ca1e346bcc53572bd7bdc02b3e8ebf66c197c",
     "Nemotron_3_5_Embed_1B_BF16", "nemotronembed", "embed.yaml", 2, 8192),
    ("llm", "RedHatAI/NVIDIA-Nemotron-3.5-Lightning-30B-A3B-FP8", "bff279eb543e15f7c0e3f922661e66a1b78ac2e0",
     "NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8", "nemotronllm", "llm.yaml", 4, 32768),
]

sys.path.insert(0, REF)
from model_source import model_for

project = hopsworks.login()
mr, ms, datasets = project.get_model_registry(), project.get_model_serving(), project.get_dataset_api()
if not datasets.exists(CONFIGS):
    datasets.mkdir(CONFIGS)
for role, repo, revision, registry_name, name, config, cores, memory in WANTED:
    model, verified = model_for(
        mr, registry_name, repo=repo, revision=revision, hf_token=os.environ.get("HF_TOKEN") or None,
        role="embedding model" if role == "embed" else "LLM",
    )
    print(role, model.name, model.version, "at the pinned revision" if verified else "REVISION NOT VERIFIED")
    datasets.upload(f"{REF}/vllm/{config}", CONFIGS, overwrite=True)
    deployment = ms.get_deployment(name)
    if deployment is None:
        # Built directly: hf_download registers the embedding model as TORCH, which deploy() would serve without vLLM.
        deployment = VllmPredictor(
            name=name,
            model_name=model.name,
            model_path=model.model_path,
            model_version=model.version,
            config_file=f"/Projects/{project.name}/{CONFIGS}/{config}",
            description=f"The {role} model of the project's ontology systems, created by {SLUG}",
            resources=PredictorResources(
                requests=Resources(cores=cores, memory=memory, gpus=1),
                limits=Resources(cores=cores, memory=memory, gpus=1),
            ),
            scaling_configuration=PredictorScalingConfig(min_instances=1, max_instances=1),
        ).deploy()
    if not deployment.is_running():
        deployment.start(await_running=1800)
    print(role, model.name, model.version, deployment.name, deployment.get_state().status)
```

A `ModelUnavailable` from `model_for` stops the phase, and a model printed with `REVISION NOT VERIFIED` is one a user saved by hand: [A model the cluster cannot download](#a-model-the-cluster-cannot-download) says what to do with each.
The description names the slug on purpose: `hops factory system delete --assets` keeps a shared deployment while any other system names it, and deletes it with the last one only when its description names that system.
A deployment that does not reach Running: read `hops deployment logs <name>`; out of GPU memory means the other deployment holds more than its cap, and no GPU means time-slicing is missing on the node.

Check that each local deployment answers one request, with the deployment name as the model:

```python
client = ms.get_deployment("nemotronllm").get_openai_client()
print(client.chat.completions.create(
    model="nemotronllm", max_tokens=16, messages=[{"role": "user", "content": "Say OK."}],
    extra_body={"chat_template_kwargs": {"enable_thinking": False}},
).choices[0].message.content)
client = ms.get_deployment("nemotronembed").get_openai_client()
print(len(client.embeddings.create(model="nemotronembed", input=["query: How many orders?"]).data[0].embedding))  # 2048
```

Record, leaving out what the models not set to local do not use:

```yaml
models: {status: met, revisions: {embed: e24ca1e346bcc53572bd7bdc02b3e8ebf66c197c, llm: bff279eb543e15f7c0e3f922661e66a1b78ac2e0}, configs: Resources/ontology-vllm}
embedding_model: {name: Nemotron_3_5_Embed_1B_BF16, version: <v>}
model: {name: NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8, version: <v>}
serving:
  deployments:
    - {deployment: nemotronllm,   role: llm,   model: NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8, model_version: <v>, shared: true}
    - {deployment: nemotronembed, role: embed, model: Nemotron_3_5_Embed_1B_BF16, model_version: <v>, shared: true}
```

With neither `llm_mode` nor `llm_fast_mode` local leave out `model` and the `nemotronllm` entry; with `embedding_mode` not local leave out the `nemotronembed` entry, and `embedding_model` unless a block below records it.

### The embedding model on CPU

With `embedding_mode` `cpu` or `deployment` the embedding model is a sentence-transformers model on CPU, for sites that keep their data in the cluster and have no GPU: a multilingual E5 model, or one already in the project's Model Registry.
Each text gets its input type's prefix before it is embedded, and the vectors are L2-normalised.

| `requirements.embedding_deployment_model` | Revision | Registry name | Prefixes | Dimension | Deployment, in deployment mode |
| --- | --- | --- | --- | --- | --- |
| `intfloat/multilingual-e5-base` (the default; English and Swedish) | `d128750597153bb5987e10b1c3493a34e5a4502a` | `multilingual_e5_base` | `query: `, `passage: ` | 768 | `e5baseembed` |
| `intfloat/multilingual-e5-small` (English-only sites, or little CPU) | `614241f622f53c4eeff9890bdc4f31cfecc418b3` | `multilingual_e5_small` | `query: `, `passage: ` | 384 | `e5smallembed` |
| `registry`, a sentence-transformers model a user saved into the Model Registry | none | `requirements.embedding_registry_model`, at `requirements.embedding_registry_version` or the newest version | `requirements.embedding_query_prefix`, `requirements.embedding_passage_prefix`, none when absent | the size it answers | `deployment_name(<registry name>)` of [model_source.py](model_source.py): `mr`, the name's letters and digits in lowercase (at most 24), and `embed`, such as `mrallminilml6v2embed` for `all_MiniLM_L6_v2` |

A registry model's files are a sentence-transformers model directory, with its `modules.json`, saved as [A model the cluster cannot download](#a-model-the-cluster-cannot-download) shows; it is never imported from Hugging Face, and its speed was not measured.

| `embedding_mode` | The right one for |
| --- | --- |
| `cpu`, the default | Most systems, and an air-gapped cluster: no deployment and no endpoint outside the project. The app loads one copy of the model as it starts and its chat workers embed through it; each job loads its own copy as it starts and frees it when its step ends. |
| `deployment` | A large catalog, since the deployment adds instances, up to four, during a first build, where a job embeds on its own 2 cores; or several systems in one project, which then share one copy of the model instead of one in each app. |
| `gateway` | An embedding model a cluster administrator registered on the LLM gateway, such as OpenAI's, or one hosted in Hopsworks in an air-gapped install: no CPU or memory for it in the project. |
| `local` | A GPU node with time-slicing, which also serves the LLM. |

On 2 cores e5-base embeds about 5 texts per second and e5-small about 25: a first build of 36,000 objects takes 1.9 to 2.6 hours with e5-base on one job or one instance, less as a deployment adds instances, and 24 to 44 minutes with e5-small; one question takes about 35 ms with e5-base.
A chat question asked during a build goes before the build's next pass, so each of its embedding calls waits at most for the pass in progress, which is sized to take under a second with e5-base on 2 cores.
The CPU deployment's process holds e5-base in about 1.3 GB under load; in `cpu` mode the app's pod and each running job, which have 4 GB each, hold a copy each.
An import of the model from Hugging Face, 1.1 GB for e5-base, takes several minutes: say so before it starts.
With any of these models entity resolution joins two spellings by its rules or by the LLM's decision, and never on their embeddings' similarity alone: no threshold was measured for them, and e5-base scores two different customers of one chain 0.97.

#### In the app and the jobs

With `embedding_mode: cpu` the app and the jobs load the model from the Model Registry in their own processes, in `$ENV`, whose image carries CPU torch and sentence-transformers: `python-agent-pipeline` or a clone of it.
They write each text's prefix from `embedding.query_prefix` and `embedding.passage_prefix`, and the vectors store is named after the model's registry name and version, so another version rebuilds the vectors.
The block takes the model from the registry, or imports it, and runs [embedding_dimension.py](embedding_dimension.py) as a Python job in `$ENV`, which loads the model as the app does and prints the size of its vectors; it deploys nothing.
It copies the script into this directory for the job and deletes the copy however the job ends:

```python
import json
import os
import shutil
import sys

import hopsworks

SLUG, SYSTEM_DIR, ENV = "<slug>", "<SYSTEM_DIR>", "<ENV>"
REF = "/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"
# The row of requirements.embedding_deployment_model; for registry, REPO and REVISION are None and VERSION is requirements.embedding_registry_version.
REPO, REVISION, REGISTRY_NAME, VERSION = (
    "intfloat/multilingual-e5-base", "d128750597153bb5987e10b1c3493a34e5a4502a", "multilingual_e5_base", None,
)

sys.path.insert(0, REF)
from model_source import model_for

project = hopsworks.login()
model, verified = model_for(
    project.get_model_registry(), REGISTRY_NAME, repo=REPO, revision=REVISION, version=VERSION,
    hf_token=os.environ.get("HF_TOKEN") or None,
)
if REVISION and not verified:
    print(model.name, model.version, "REVISION NOT VERIFIED")
shutil.copy(f"{REF}/embedding_dimension.py", "embedding_dimension.py")
try:
    api = project.get_job_api()
    config = api.get_configuration("PYTHON")
    config["appPath"] = f"/Projects/{project.name}/{SYSTEM_DIR}/embedding_dimension.py"
    config["environmentName"] = ENV
    config["resourceConfig"].update(cores=2.0, memory=4096, gpus=0)  # as the system's jobs
    job = api.get_job(f"{SLUG}-embedding-dimension") or api.create_job(f"{SLUG}-embedding-dimension", config)
    execution = job.run(args=f"{model.name} {model.version}", await_termination=True)
    out, err = execution.download_logs()
    job.delete()
finally:
    os.remove("embedding_dimension.py")
if not execution.success:
    raise SystemExit(open(err).read()[-3000:])
print(model.name, model.version, json.loads(open(out).read().strip().splitlines()[-1]))  # {"dimension": 768, ...}
```

A `ModelUnavailable` from `model_for` stops the phase before the script is copied or any job runs: [A model the cluster cannot download](#a-model-the-cluster-cannot-download).
A job that fails with `No module named 'torch'` or `No module named 'sentence_transformers'` ran in an environment whose image has no CPU torch, one of a Hopsworks release before it: set `models` `unmet` and tell the user to choose `deployment` or `gateway` for the embedding model in the factory.
Any other failure: the error the block prints names it.

Write into `ontology.yaml` `embedding.model_version`, the version the block printed, and `embedding.dimension`, the size it printed, for any model, and say so in the phase's report when the size differs from the number `reqs` wrote.

Record, with the e5-small names for that model:

```yaml
models: {status: met, revisions: {embed: d128750597153bb5987e10b1c3493a34e5a4502a}, dimension: 768, load_seconds: <s>, peak_mib: <MiB>}
embedding_model: {name: multilingual_e5_base, version: <v>}
```

For a registry model, `revisions` gives way to `prefixes: {query: <prefix>, passage: <prefix>}`, and `embedding_model` names the registry name and the version loaded.
A model of a pinned row whose revision is not verified adds `revision_verified: false` to the block.
With local LLM roles beside it, the `nemotronllm` entry and `model` are recorded as well.

### The CPU embedding deployment

With `embedding_mode: deployment` the model of [The embedding model on CPU](#the-embedding-model-on-cpu) is served by a Python deployment of the project, shared by its ontology systems.
The deployment runs [embedding_predictor.py](embedding_predictor.py) in a clone of `python-agent-pipeline`, which carries CPU torch and sentence-transformers, so nothing is installed.
The predictor answers KServe `:predict`, not the OpenAI API: the app and the jobs call it through the Hopsworks client, with each text's input type, and it writes the model's prefixes itself, from the deployment's environment variables `EMBEDDING_QUERY_PREFIX` and `EMBEDDING_PASSAGE_PREFIX`, which default to e5's.

Each instance has 2 cores and 3 GB, and runs one forward pass at a time.
One instance is always up, so a chat question never waits for a cold start, and the autoscaler adds instances, up to four, while their CPU stays above 70%, as during a first build of a large catalog.
Cloning the environment takes several minutes: say so before it starts.
When the predictor script shipped with the skill differs from the one the deployment's instances started with, whose hash the deployment's `EMBEDDING_PREDICTOR_SHA256` records, or the deployment's environment from the row's prefixes, the block below saves the deployment, which replaces its instances one by one, about a minute each; the deployment is shared by the project's systems, so say so first.

```python
import hashlib
import os
import sys

import hopsworks
from hsml.python.predictor import Predictor as PythonPredictor
from hsml.resources import PredictorResources, Resources
from hsml.scaling_config import PredictorScalingConfig, ScaleMetric

SLUG = "<slug>"
REF = "/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"
ENV = "ontology-embedding"            # shared by the project's ontology systems, outlives each of them
SCRIPTS = "Resources/ontology-embedding"
# The row of requirements.embedding_deployment_model; for registry, REPO and REVISION are None.
REPO, REVISION, REGISTRY_NAME, VERSION, NAME = (
    "intfloat/multilingual-e5-base", "d128750597153bb5987e10b1c3493a34e5a4502a", "multilingual_e5_base", None, "e5baseembed",
)
PREFIXES = {"EMBEDDING_QUERY_PREFIX": "query: ", "EMBEDDING_PASSAGE_PREFIX": "passage: "}

sys.path.insert(0, REF)
from model_source import check_deployment, model_for

project = hopsworks.login()
mr, ms = project.get_model_registry(), project.get_model_serving()
env_api, datasets = project.get_environment_api(), project.get_dataset_api()
model, verified = model_for(
    mr, REGISTRY_NAME, repo=REPO, revision=REVISION, version=VERSION, hf_token=os.environ.get("HF_TOKEN") or None,
)
if REVISION and not verified:
    print(model.name, model.version, "REVISION NOT VERIFIED")
deployment = ms.get_deployment(NAME)
if deployment is not None:
    check_deployment(deployment, model)
if env_api.get_environment(ENV) is None:
    env_api.create_environment(
        ENV,
        description="CPU embedding model of the project's ontology systems",
        base_environment_name="python-agent-pipeline",
        await_creation=True,
    )
if not datasets.exists(SCRIPTS):
    datasets.mkdir(SCRIPTS)
script = f"/Projects/{project.name}/{SCRIPTS}/embedding_predictor.py"
with open(f"{REF}/embedding_predictor.py", "rb") as shipped:
    predictor_sha256 = hashlib.sha256(shipped.read()).hexdigest()
datasets.upload(f"{REF}/embedding_predictor.py", SCRIPTS, overwrite=True)
# One worker per instance: the predictor gives every core to one copy of the model.
# The hash records the script the instances started with: they run a copy made when the deployment was saved, and the file in SCRIPTS is shared by every CPU embedding deployment.
wanted = {"KSERVE_WORKERS": "1", "EMBEDDING_PREDICTOR_SHA256": predictor_sha256, **PREFIXES}
if deployment is not None and any((deployment.env_vars or {}).get(k) != v for k, v in wanted.items()):
    # A deployment reads its script and environment when an instance starts: saving it replaces the instances one by one.
    deployment.script_file = script
    deployment.env_vars = {**(deployment.env_vars or {}), **wanted}
    deployment.save(await_update=600)
if deployment is None:
    deployment = PythonPredictor(
        name=NAME,
        model_name=model.name,
        model_path=model.model_path,
        model_version=model.version,
        script_file=script,
        environment=ENV,
        description=f"The CPU embedding model of the project's ontology systems, created by {SLUG}",
        resources=PredictorResources(
            requests=Resources(cores=2, memory=3072, gpus=0),
            limits=Resources(cores=2, memory=3072, gpus=0),
        ),
        scaling_configuration=PredictorScalingConfig(
            min_instances=1, max_instances=4, scale_metric=ScaleMetric.CPU, target=70
        ),
        env_vars=wanted,
    ).deploy()
if not deployment.is_running():
    deployment.start(await_running=900)
answer = deployment.predict(data={"instances": [{"text": "How many orders?", "input_type": "query"}]})
print(deployment.name, model.name, model.version, "dimension", len(answer["predictions"][0]))  # 768 for e5-base, 384 for e5-small
```

The description names the slug for the same reason as the vLLM deployments'.
A deployment that does not reach Running, or a predict call that fails: read `hops deployment logs <name>`; the predictor refuses a malformed request with HTTP 400 and names what it expected.
A `ModelUnavailable` from `model_for` stops the phase before anything is created: [A model the cluster cannot download](#a-model-the-cluster-cannot-download).
A `DeploymentConflict` from `check_deployment` stops it before anything is created or saved: the deployment of that name already serves another model for the project's other systems (two registry names that differ only in case and punctuation, or after their first 24 letters and digits, get one name), or another version of this one, and is left as it is; set `models` `unmet` with its message and tell the user what it says.

The dimension the block prints is the system's: set `embedding.dimension` in `ontology.yaml` to it, for any model, and say so in the phase's report when it differs from the number `reqs` wrote.

Record, with the e5-small names for that model:

```yaml
models: {status: met, revisions: {embed: d128750597153bb5987e10b1c3493a34e5a4502a}, dimension: 768, environment: ontology-embedding, scripts: Resources/ontology-embedding}
embedding_model: {name: multilingual_e5_base, version: <v>}
serving:
  deployments:
    - {deployment: e5baseembed, role: embed, model: multilingual_e5_base, model_version: <v>, shared: true}
```

For a registry model, `revisions` gives way to `prefixes: {query: <prefix>, passage: <prefix>}`, and `embedding_model` and the deployment entry name the registry name, the version served and the deployment `deployment_name` gives it.
A model of a pinned row whose revision is not verified adds `revision_verified: false` to the block; a registry model has no pinned revision and records none.
With local LLM roles beside it, the `nemotronllm` entry and `model` are recorded as well.

### A model the cluster cannot download

`model_for` in [model_source.py](model_source.py) takes each model from the project's Model Registry, under its registry name: the newest version whose description names the pinned revision, as an import from Hugging Face writes it, else the newest version under that name, which a user saved by hand.
A model saved by hand whose description does not name the revision is served as it is, and the blocks print `REVISION NOT VERIFIED` for it: say in the phase's report that its revision is not verified, naming its version.
Only when the registry has no version under the name does `model_for` import the model from Hugging Face, and first it asks `huggingface.co` for the model's revision from the terminal, with a 10 s timeout.
The import runs in the backend, so it can fail even when the terminal reaches Hugging Face, and a failed import counts the same.

When the registry has no version and the import is not possible, `model_for` raises `ModelUnavailable`, and the phase stops: set `models` `unmet` with its message and tell the user, in plain words, that the model (its repository and revision) is not in the project's Model Registry and the cluster cannot download it.
They put it there under the registry name of its row above before the app can run, as below; or they choose another model in the factory: for embeddings, a model on the LLM gateway, which in an air-gapped install serves an embedding model hosted in Hopsworks, or a sentence-transformers model already in the Model Registry (`embedding_deployment_model: registry`).
Nothing after the models phase runs until then; the build resumes at `models`.

On a machine with internet access, download the model directory at the pinned revision, here e5-base, keeping only the safetensors weights: the other formats are copies of the same weights, and the download's cache directory is not part of the model:

```python
import shutil
from pathlib import Path

from huggingface_hub import snapshot_download

directory = snapshot_download(
    "intfloat/multilingual-e5-base",
    revision="d128750597153bb5987e10b1c3493a34e5a4502a",
    local_dir="multilingual-e5-base",
    ignore_patterns=[
        "onnx/*",
        "openvino/*",
        "pytorch_model.bin",
        "tf_model.h5",
        "rust_model.ot",
        "flax_model.msgpack",
    ],
)
shutil.rmtree(Path(directory) / ".cache", ignore_errors=True)
```

Bring the directory into the project, such as to `Resources/multilingual-e5-base`, and save it as a Python model under the registry name, with the repository and the revision in its description, from a terminal or a notebook of the project:

```python
import hopsworks

mr = hopsworks.login().get_model_registry()
model = mr.python.create_model(
    "multilingual_e5_base",
    description="intfloat/multilingual-e5-base at revision d128750597153bb5987e10b1c3493a34e5a4502a",
)
model.save("Resources/multilingual-e5-base")  # moves the directory into the registry
```

A machine that reaches both Hugging Face and the cluster saves the downloaded directory directly, after `hopsworks.login(host=..., project=..., api_key_value=...)`.
The Nemotron models of local mode are saved the same way, under their own registry names, repositories and revisions, and without `ignore_patterns`.
Any other sentence-transformers model is saved the same way, under a name the user chooses, and served with `embedding_deployment_model: registry`, that name and the model's prefixes.


## app

Copy the launchers, the agent's with the system's directory written into it, then deploy the system's chat agent, create the app in `$ENV`, translate its text when `ontology.yaml` has `ui`, start it, and give the agent its chat app.

```bash
cp $REF/app.py . && mkdir -p jobs && cp $REF/jobs/*.py jobs/
sed "s|<SYSTEM_DIR>|$SYSTEM_DIR|" $REF/agent.py > agent.py
```

1. **Deploy the chat agent.**
   The chat is an agent deployment of the Hopsworks agent SDK: it holds each member's conversations, traces every turn and records the thumbs a member gives a reply on its trace.
   It works on a question with the system's `llm`, read from `ontology.yaml`, and asks the app, which reads the ontology, for whoever is chatting; while that model cannot be reached, the app's chat answers alone.
   It reads tables and metrics as the member who asks, and has no shell.
   It is started here and not waited for, since the app's start below takes longer.
   Its name is the one `system.yaml` records for it, and a system that records none yet gets the name `agent_name` in [agent_deployment.py](agent_deployment.py) gives its slug: `<slug>agent` for a slug without dashes, else the slug without them, `agent` and the positions of its dashes joined by `x` (`sales-ontology` gives `salesontologyagent5`), so no two slugs share a name.
   A name longer than 46 characters, the most the deployment's Kubernetes objects take, gives way to the slug's first 29 letters and digits, `agent` and 12 hex digits of the slug's sha256: two long slugs share such a name only when those digits agree.
   A recorded name is used as it is, whatever its length.
   A deployment of that name that already exists is updated only when its description names this system; any other stops the block with an `AgentConflict` before anything is changed.

   ```python
   import sys

   import hopsworks
   import yaml
   from hsml.deployment_memory_config import DeploymentMemoryConfig
   from hsml.resources import PredictorResources, Resources

   SLUG, ENV = "<slug>", "<ENV>"
   REF = "/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"

   sys.path.insert(0, REF)
   from agent_deployment import check_agent, description, name_for

   AGENT = name_for(SLUG, yaml.safe_load(open("system.yaml")))
   project = hopsworks.login()
   existing = project.get_model_serving().get_deployment(AGENT)
   if existing is not None:
       check_agent(existing, SLUG)
   agent = project.get_agent_serving().deploy_agent(
       "agent.py",
       name=AGENT,
       environment=ENV,                        # the app's: it ships the agent's code and the agent SDK
       description=description(SLUG),
       framework="langgraph",                  # it runs a deepagents agent
       chat_config="hopsworks",                # it speaks the Hopsworks agent protocol
       tracing={"enabled": True},              # the thumbs are recorded on a turn's trace
       # The conversations only: the agent is given each turn's history as it was written.
       memory=DeploymentMemoryConfig(long_term=False, search=False),
       resources=PredictorResources(limits=Resources(cores=None, memory=2048, gpus=None)),
   )
   try:
       agent.restart(await_running=5) if agent.is_running() else agent.start(await_running=5)
   except Exception as starting:               # still starting after the first poll, as expected
       print(type(starting).__name__, str(starting)[:200])
   print(agent.name, agent.id)
   ```

   Record the agent under `serving.deployments` at once, under the name it printed, as the end of this phase shows: step 5, verify and every later build read its name from there.
   An `AgentConflict` deploys and records nothing: leave the deployment it names as it is, tell the user what the message says, skip step 5 and record `chat: app`, as for an agent that did not start.

2. **Create it.**

   ```python
   import hopsworks

   SLUG, SYSTEM_DIR, ENV = "<slug>", "<SYSTEM_DIR>", "<ENV>"
   apps = hopsworks.login().get_app_api()
   app = apps.get_app(SLUG) or apps.create_app(
       SLUG,
       app_path=f"{SYSTEM_DIR}/app.py",        # project-relative: the app runs in /hopsfs/<SYSTEM_DIR> and reads ./ontology.yaml
       environment=ENV,
       memory=3072,                            # four chats at once peak near 2.4 GB with the embedding model in the app
       cores=2.0,
       app_kind="CUSTOM",
       entrypoint_command="python app.py",
       app_port=8080,
       readiness_probe_path="/health",
       db_access=True,
       idle_scale_to_zero=False,
       sign_identity=True,                     # the app reads each caller's name, and so their project role, from the proxy
       semantic_access=True,                   # the proxy adds each member's semantic layer token, so queries run as that member; only a Data owner can turn it on
       description=f"Ontology app of the ontology system {SLUG}",
   )
   print(app.name, app.state)
   ```

3. **Its language.** With `ui` in `ontology.yaml`, run the block of [The UI language](#the-ui-language) now, once: it creates `<slug>-translate` and runs it, and the first page a member sees is then in that language.
   The job looks the app up as every job of the system does, so it runs after the app exists, and needs none of the app's tables, so it runs before the app first starts.
   A run that fails printed the end of its log: tell the user what it says and go on, since the app then shows English; [The UI language](#the-ui-language) says how to run it again.
4. **Start it.**

   ```python
   import hopsworks

   SLUG = "<slug>"
   apps = hopsworks.login().get_app_api()
   apps.get_app(SLUG).run(await_serving=True)
   app = apps.get_app(SLUG)
   print(app.state, app.serving, app.table_prefix, app.table_count)
   ```

5. **The agent's chat app.**
   The app's **Chat** page is the agent's chat app, a second Hopsworks app that runs the agent SDK's chat page (`@hopsworks/agent-chat`, in `python-app-pipeline`) with the ontology's page: the questions a conversation starts from, the chat's steps, under each reply the answer's query, chart or table as the app shows them, the dialog a member confirms in what the agent proposes for `AGENTS.md`, a skill or a policy, and the session the app keeps the member's token under, which each question the page asks the agent carries.
   Its page goes into the chat app's folder first, with the app's name written into it, so that the chat app's first start from that folder builds it.

   ```bash
   AGENT=$(python $REF/agent_deployment.py "$SLUG")   # the name step 1 recorded
   mkdir -p /hopsfs/Resources/chat-apps/${AGENT}_chat/web
   sed "s|<app>|$SLUG|" $REF/chat/web/main.jsx > /hopsfs/Resources/chat-apps/${AGENT}_chat/web/main.jsx
   cp $REF/chat/web/ontology.css /hopsfs/Resources/chat-apps/${AGENT}_chat/web/
   ```

   ```python
   import sys
   import time

   import hopsworks
   import yaml

   SLUG = "<slug>"
   REF = "/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"

   sys.path.insert(0, REF)
   from agent_deployment import name_for

   AGENT = name_for(SLUG, yaml.safe_load(open("system.yaml")))
   project = hopsworks.login()
   agent = project.get_agent_serving().get_agent(AGENT)
   status = agent.deployment.get_state().status
   for _ in range(120):                        # ten minutes at most; it was started in step 1
       if status in ("Running", "Failed", "Stopped"):
           break
       time.sleep(5)
       status = agent.deployment.get_state().status
   print(agent.name, status)
   agent.create_chat_app(f"{AGENT}_chat")      # the one it has, when it has one
   chat = agent.customize_chat_app()           # starts it again from Resources/chat-apps/<agent>_chat
   apps = project.get_app_api()
   for _ in range(60):                         # five minutes at most
       if apps.get_app(chat.name).serving:
           break
       time.sleep(5)
   print(chat.name, apps.get_app(chat.name).serving)
   ```

Serving means `/health` answered the readiness probe; a `table_count` above zero means the app created its tables on start.
With `embedding_mode: cpu` the app copies the model's files to its pod's disk and loads them before it serves, which each start of a pod waits for; it refuses to start, naming the fix, when its environment has no torch or sentence-transformers, the model's version is not in the Model Registry, or the model answers another size than `embedding.dimension`.
Every job but `<slug>-translate` refuses to start until the app has created its tables, so the app comes before the `sources` phase.
Then check it through the app proxy: `hops ontology status <slug>` prints the facts and, before ingest and compile, exits 1 with blockers such as no source ingested and the ontology not compiled, which is expected here; an HTTP error is not.
An error that names `hopsable_proxy_enabled` means the cluster mints this client no app proxy token (a Terminal's session gets one from Hopsworks 5.3; a client with an API key only with that variable set), which every `hops ontology` command but `checkpoint` needs: record `proxy_tokens: disabled` in the `app` block and go on, since the app serves, as step 4 printed.
The later phases say what replaces a `hops ontology` command then: `checkpoint` reads the project's copy of the graph, and verify asks its questions through the chat agent.
A Terminal refuses `kubectl port-forward` and `kubectl exec`, so nothing reaches the app around the proxy.
A failed start: `hops app logs <slug>`, fix, `hops app start <slug>`, at most five times.
The agent's state is `Running` once its pod answers; one that failed says why in `hops deployment logs <agent>`.
The chat app's log (`hops app logs <agent>_chat`) says when its page did not build, in which case it serves the SDK's default page, whose questions carry no session, so the app answers none of them: fix what the log names and run this step again.
While the agent has no chat app that serves, the app's **Chat** page is the app's own chat, which asks the app directly and records no trace or feedback: when the agent or its chat app did not start, tell the user why, record `chat: app` in the `app` block, and go on.

Record `app: {status: met, name: <slug>, url: /hopsworks-api/pythonapp/<project>/<slug>/, table_prefix: <prefix>, chat: agent, ui: {language: <code>, translated: <true or false>}}`: the phase's block is the app's; `ui` only with `ui` in `ontology.yaml`, and `translated` false with the run's error when it failed; `proxy_tokens: disabled` only on a cluster that mints none.
Record the agent under `serving.deployments` as `{deployment: <agent>, role: agent, chat_app: <agent>_chat}`, with `<agent>` the name step 1 printed and never renamed afterwards, beside the system's model deployments: it is this system's own, so `hops factory system delete <slug> --assets` deletes it, Hopsworks deletes its chat app with it, and the delete removes the chat app's folder, `Resources/chat-apps/<agent>_chat`.
With `<slug>-translate`, also record `{name: translate, job: {name: <slug>-translate}}` under `features.pipelines`, beside the jobs the sources phase records.

### The UI language

The app's own text, its menus, labels and messages, is written in English, the catalog the app ships.
With `ui: {language: <code>}` in `ontology.yaml`, `fr`, `es`, `de` or `it`, the job `<slug>-translate` runs the module `auto_ontology.jobs.translate_ui`, which sends that catalog to the system's LLM (`llm`) and writes the translation to `ui/messages.<code>.json` in this directory, with the English catalog's hash, so that a later run translates only the text that is new or changed, or whose saved translation fails one of its checks as they are now.
The app reads it as it starts, and shows English for whatever it lacks: a key the run left out or could not translate, a translation that fails those checks, or the whole text when the file is missing.
Text the app's server composes, such as an error, the chat's answers and the data, such as term names and documents, stay as they are.

The job is a Python job in `$ENV` like the system's other jobs, with the default arguments `--config <SYSTEM_DIR>/ontology.yaml` and no schedule; the block creates it when the system has none and runs it once:

```python
import hopsworks
import yaml

SLUG, SYSTEM_DIR, ENV = "<slug>", "<SYSTEM_DIR>", "<ENV>"
language = (yaml.safe_load(open("ontology.yaml")).get("ui") or {}).get("language", "en")
project = hopsworks.login()
api = project.get_job_api()
name = f"{SLUG}-translate"
if language == "en":
    print("ontology.yaml has no ui.language: the app shows English")
else:
    if api.get_job(name) is None:
        config = api.get_configuration("PYTHON")
        config["appPath"] = f"/Projects/{project.name}/{SYSTEM_DIR}/jobs/translate.py"
        config["environmentName"] = ENV
        config["defaultArgs"] = f"--config {SYSTEM_DIR}/ontology.yaml"
        config["resourceConfig"].update(cores=2.0, memory=4096, gpus=0)
        api.create_job(name, config)
    execution = api.get_job(name).run(await_termination=True)
    print(name, language, execution.final_status)
    if execution.final_status != "SUCCEEDED":
        out, err = execution.download_logs()
        print(open(err or out).read()[-3000:])
```

**Changing the language later.** Set `ui` in `ontology.yaml` to `{language: <code>}`, with `jobs.translate: <slug>-translate`, or remove both for English.
A system built before the app had a UI language has no `jobs/translate.py` in this directory, which the job runs: copy it from the skill first, as the app phase copies the launchers.

```bash
mkdir -p jobs && cp $REF/jobs/translate.py jobs/
```

Run the block above, which creates `<slug>-translate` when the system has none, then restart the app, which reads the catalog as it starts: `hops app stop <slug>` and `hops app start <slug>`.
Record the new language in the `app` block, and the job under `features.pipelines` when the block created it.

## sources

1. **The jobs.** Create the five jobs, each a PYTHON job in `$ENV` with 2 cores, 4096 MB and no GPU, whose default arguments name `ontology.yaml` by its project-relative path:

   ```python
   import hopsworks

   SLUG, SYSTEM_DIR, ENV = "<slug>", "<SYSTEM_DIR>", "<ENV>"
   project = hopsworks.login()
   api = project.get_job_api()
   for name in ["ingest", "compile", "embed", "reset", "resolve"]:
       job_name = f"{SLUG}-{name}"
       if api.get_job(job_name) is None:
           config = api.get_configuration("PYTHON")
           config["appPath"] = f"/Projects/{project.name}/{SYSTEM_DIR}/jobs/{name}.py"
           config["environmentName"] = ENV
           config["defaultArgs"] = f"--config {SYSTEM_DIR}/ontology.yaml"
           config["resourceConfig"].update(cores=2.0, memory=4096, gpus=0)
           api.create_job(job_name, config)
       # create_job's response carries no creator; read the job back for it.
       print(job_name, api.get_job(job_name).creator["username"])
   ```

   Schedule ingest and compile by their cadences, ingest an hour before compile:

   | Cadence | `<slug>-ingest` | `<slug>-compile` |
   | --- | --- | --- |
   | `daily` | `0 0 2 * * ?` | `0 0 3 * * ?` |
   | `weekly` | `0 0 2 ? * MON` | `0 0 3 ? * MON` |
   | `on_demand` | no schedule | no schedule |

   ```bash
   hops job schedule $SLUG-ingest "0 0 2 * * ?"
   hops job schedule $SLUG-compile "0 0 3 * * ?"
   ```

   A scheduled run starts as the job's creator, so record each job's creator.
2. **Ingest.** Run it; the first ingest of a source takes a few minutes, most of it the wait for a new catalog:

   ```bash
   hops job run $SLUG-ingest --wait
   ```

   Its first stage, the sources stage, runs before the job takes the ontology's writer, so a wait for a catalog never blocks the app's edits.
   For each `data_source` entry it uses the project's Trino catalog created from the data source, or creates one and waits, up to five minutes, until a statement on it answers, which is the test, since the catalog's status lags it.
   It reads each table's keys before mounting it, since a feature group's key cannot change: the source's declared keys through the catalog, which Trino answers only in a Data owner's run, else Platform Intelligence's suggestion where it is on, else a column named like a key; a key is kept only when a probe shows it unique and never null, and a table without one is mounted without a key.
   It mounts each selected table that no feature group reads yet, named after the table, its features named after the columns with Trino's types and no statistics, and an event time only for a date or timestamp column.
   It reads a table some feature group already reads through that feature group, and extends only the mounts it created: a column the source gained is added to them, and a changed key or type stops the stage, since it needs a new version of the feature group.
   It records each catalog and each mount in this phase's block, `sources.catalogs` and `sources.mounts`, with `created: true` for what it made and `created: false` for what it found; never edit them.
   Then ingest reads the feature groups and their features into the catalog, detects personal data when `pii_detection` is on, embeds them into the vectors store, and starts `<slug>-compile` as it ends.
3. **When the stage stops.** Its log says why, and the phase is `unmet` with that reason:
   - **Static catalogs**: the stage created the catalog and stopped with the time of Trino's next restart, after which Trino loads it. An administrator can apply it sooner: in Cluster settings, Query Engine, select the catalog under the pending catalogs, approve it and press **Restart Trino**, which interrupts running queries. Say so in the report, and resume this phase after that time or once the administrator has restarted Trino; never restart Trino.
   - **No catalog, and a Data scientist's run**: a Data owner creates the catalog from the data source, or runs the job once.
   - **A changed key or type** of a mount the system created: a new version of the feature group is needed; tell the user.
4. **Check.** The run ends `SUCCEEDED` (else `hops job logs $SLUG-ingest --stdout`); `sources.catalogs` in `system.yaml` has an entry for every `data_source` entry; every mount in `sources.mounts` exists at its version (`fs.get_feature_group(name, version)`); `hops ontology status <slug>` lists every source with its tables (`sources`) and the feature store with `catalog_present` true; and no `Published the vectors as generation <n>, built for graph generation <m>` line of `hops job logs $SLUG-ingest --stdout` ends with `(behind it)`, which would mean an embedding failed and `hops job run $SLUG-embed --wait` embeds what it left out.

Record, besides what the job wrote into the block:

```yaml
features:
  pipelines:
    - {name: ingest,  job: {name: <slug>-ingest,  schedule: "0 0 2 * * ?", creator: <username>}}
    - {name: compile, job: {name: <slug>-compile, schedule: "0 0 3 * * ?", creator: <username>}}
    - {name: embed,   job: {name: <slug>-embed}}
    - {name: reset,   job: {name: <slug>-reset}}
    - {name: resolve, job: {name: <slug>-resolve}}
    - {name: translate, job: {name: <slug>-translate}}
  writes:
    - {feature_group: "<slug_>_*_entity_alias", version: 1}
    - {feature_group: "<slug_>_*_entity_vectors", version: 1}
sources: {status: met, tables: <n>}
```

`on_demand` records no `schedule`, and the `translate` entry, which the app phase recorded, stays only when that phase created `<slug>-translate`.

## documents

Without `requirements.documents` there is nothing to do: set the phase `skipped`.
A system that gains documents later runs this phase then, or gets them from the app's **Data** view, where a Data owner adds files for indexing: the app writes their entries into `ontology.yaml`, creates the documents job from the ingest job's configuration when the system has none, schedules it half an hour after ingest, also across midnight for a daily or weekly ingest (23:45 gives 00:15 the next day), records it in `system.yaml`, and starts it; a cadence it cannot follow is a setup error the app shows, and the job is then created without a schedule.

The `<slug>-documents` job reads the files of `ontology.yaml`'s `documents` entries through the dataset API, as the member who runs it:

- **Which files.** An entry is a directory, read with its subdirectories unless it says `recursive: false`, and then only the files directly in it, or one file; `include` and `exclude` are shell patterns matched against a file's path below the entry's directory, where `*` also matches `/`, and a file two entries cover belongs to the one with the longer path.
  A Data owner's **Remove** in the app drops a removed file's own entry and leaves the file out of every other entry that selects it with an `exclude` pattern that matches it alone, which it also lists under the entry's `removed`.
  Adding the file again in the app's **Data** view takes back only the patterns `removed` lists, and only for a file an added entry selects; an `exclude` pattern a person wrote stays.
  The system's owner alone deletes a document's file from the project, with **Delete files** in the app or `hops ontology documents delete <slug> <document>...`: the request is a row of the `document_requests` table, the next run deletes the file as the owner, and of what was extracted from it only what the request names goes with it, `passages` (`--passages`: its passages, page ledger and row) and `statements` (`--statements`: what it states in the graph, as for a removed file); `--all` is both, and neither leaves the file's content in the system, listed as `deleted` with what is `kept`, until a later request takes it.
  The deletion drops the file's own entry from `ontology.yaml` and leaves a directory's entry as it is; a file a later run finds at the path cancels the request and is read as any other, in place of what was kept.
  A Data owner other than the system's owner chooses in the app only what their own HopsFS user may read, which the app asks Hopsworks (`POST /project/{id}/factories/files/access`, ACL entries included), and an entry they add names them in `added_by`: the job, which reads as the owner, reads of it at each run only what they may read then, so a file they may no longer read leaves the index, also when another entry over a directory above it lists it, and while Hopsworks cannot say, the entry is not read, keeps its documents and fails the run.
  Keep `added_by` as it is; an entry the owner adds again in the app has none.
  It reads PDF (each page's text layer), DOCX (headings, paragraphs, lists and tables; not headers, footers or text boxes), XLSX (each sheet a table under its first non-empty row), PPTX (each slide's text frames and tables in order, under the slide's number and title, then its speaker notes; not charts, pictures or SmartArt), Markdown and plain text (`.pdf`, `.docx`, `.xlsx`, `.pptx`, `.md`, `.markdown`, `.txt`), and leaves out every other file.
- **Entries the app classifies.** An entry with `kinds: [auto]`, which the build writes for an item the member left without a kind, is classified by the first run from the beginning of its files' text, before they are read, and the result is stored: later runs read the entry by those kinds, and its owner changes a document's kinds in the app's **Data > Documents** or with `hops ontology documents kinds`.
  A file over 64 MB (refused before it is downloaded, or as soon as its download passes the limit), an encrypted PDF or one its parser cannot read is that document's error.
- **What changed.** A later run reads only a new or changed file, by its size and modification time, or by the content hash of the index feature group that a files ingestion or a SharePoint sync keeps for its directory, and a file whose entry's `language` or `role_addresses` changed; a file gone from every entry, or a file an entry names that was deleted, loses its passages and its statements, every indexed file too when no entry is left.
  The app asks for a run each time it changes the entries, counted in the `documents.runs` row of its `configurations` table with whether a run is open and who holds it, and starts one unless a run is open to read them; of two requests at once only the one that claims the start submits an execution, a failed start is given back to the next request, and a claim whose execution never appears is taken over after two minutes.
  When a run is done the job reads `ontology.yaml` again as HopsFS holds it then and, when a run was asked for during the run or its `documents` entries changed, such as by a removal in the app or an edit by hand, runs again with them in the same execution, at most four runs, each writing its report, the second as `<UTC time>-<execution id>-2.json`, and after the fourth starts the job again, exiting 1 when it could not, as when the job is no longer in the project, unless another request claimed the start of the next run; else the run closes, and a run asked for after that starts a new execution at once, even while Hopsworks still shows this one running.
  When `ontology.yaml` cannot be read again, three tries five seconds apart, the run stays open and the job exits 1, and the next request, finding no execution running, starts a run that reads the change.
- **Passages.** Each file is split along its headings, paragraphs and tables into passages of at most 1,000 characters, within one PDF page or sheet, a table's rows with its header row repeated.
  Before a passage is stored, e-mail addresses of persons, phone numbers with a country code and Swedish mobile numbers, Swedish personal and coordination numbers, US social security numbers, payment card numbers and IBANs are replaced by `[<kind>]`; an address that names a function, such as `registrator@` or `info@`, is kept, and an entry's `role_addresses`, such as `[planering, lager]`, adds words such an address may be made of, compared without case and with å, ä and ö as a, a and o; names and street addresses are not found.
  A change of an entry's `role_addresses` or `language` reads its files again on the next run: their passages are redacted again, embedded again where their text changed, and extracted again; a scanned page keeps an address replaced until it is scanned again.
  The passages are embedded with the system's embedding model and written into the online feature group `<slug_>_passages`, version 1, with an embedding index of the system's dimension, beside `<slug_>_documents`, one row per file, and `<slug_>_document_pages`, one row per page without text; a long slug is cut as the entity groups' is, and the job records the three names under `documents.writes` in `system.yaml`.
- **Pages without text.** A PDF page with fewer than 40 characters of text that draws an image, such as a scan, is recorded as skipped.
  With `scan: true` on its entry, the job renders it and the vision model, `llm.vision_model` or else `llm`'s model on the LLM's endpoint, transcribes it: one model call a page, about 2,600 input tokens and 10 to 14 s, at most 200 pages a run (`--scan-pages`), the rest on the next run.
  A page scanned once is never sent again while its content is unchanged, also when the file changes elsewhere; a failed page is tried again by the next run, three times in all; turning `scan` off keeps what was scanned.
  A member asks for a scan of one document from the app's **Documents** page or with `hops ontology documents scan <slug> <document>`, which the next run does.
- **What the documents state.** Then the job extracts, by each document's kinds, what it states into the graph, with the strong model (`llm`): from a glossary, terms with their definitions and synonyms, acronyms, and from a data dictionary, read in code with no model call, the descriptions of the system's tables and columns; from a guide, processes with their steps, the roles that perform them and the systems they use, and business rules; from either, the terms' `IS_A`, `PART_OF` and named `RELATED_TO` relationships.
  A relation makes no term: it is kept only when each end is a term of the ontology or one a document defines, and is counted under `relation:` and its end's reason otherwise, such as `relation: a term no document defines`.
  Each statement carries a citation, its passage and the quote, and is `extracted` until a member certifies or rejects it; a document is extracted again only when its content, its scanned pages or its kinds change, or when an upgrade of the app changed what it extracts.
  What the new rules no longer state then goes if it is still `extracted`; what a member certified, rejected or edited stays.
  A document whose kind is `other` is only indexed for search: its passages are searched and cited, nothing is extracted from it, and its passages do not count towards the system's language.
  The chat answers from the statements at once ([verify](#verify)).
- **What is a term.** A term is a word of the organisation's own vocabulary that a document defines.
  Decided in code: a name of one or two characters is never a term; a row of a code list or an enumeration that says no more than its label is a code value, kept as a code of the term the list's heading or sheet names and left out when it names none; a table's or a column's name is the data dictionary's business, and so are a name that holds one (in backticks, with an underscore, or as `table.column`), a term whose defining sentence begins with one, and a table whose rows name the system's columns as `table.column`, which describes those columns; an abbreviation by itself is an acronym, and a synonym of the term its expansion names; a definition that only repeats the term's name, a synonym, a translation or its abbreviation in brackets is no definition, and such a term only adds its synonyms to a term it names; a column's name is no code of a term, nor is the term's own abbreviation when it has a definition.
  Judged by the model: a word any reader of business text understands, such as project or key, makes no new term, and neither does a label of the document's own notation, a value listed inside a sentence, or a phrase that describes a column or a quantity.
  A term's definition is the document's whole sentence that defines it, or an entry's text without its name; the extraction asks the model with temperature 0 and a fixed seed where it accepts them, which narrows the differences between runs without removing them.
  When it names a term the ontology already has, by name, synonym or a translation the document gives, that term gets the document's definition and stays under **Terms from data**.
  A match by meaning holds only when every word of one of the document's names for the term is a word of one of the ontology term's names, as Order line names Sales Order Line.
  Each term of a document that matches a term adds its own definition, and the term shows first the one a member certified, then the one that matched by name.
  The app's **Glossary** view holds the terms a document makes and those a member wrote, edited or certified, or whose addition from a document a member certified; every other term compile made for a table stays under **Terms from data**, whatever a document adds to it.
  A document extracted again states its terms afresh: the terms an older extraction made do not keep themselves.
  The report counts what was not made a term by its reason under `extraction.refused` (`code value`, `identifier`, `abbreviation`, `no definition`, `generic word`), with `extraction.refused_examples`.
- **Language.** What a document states is kept in the document's language and in its own words, the language its entry's `language` names or else the one most of its text is in.
  The descriptions compile generates are written in the system's language: `language` at the top level of `ontology.yaml`, an ISO 639-1 code, else the language most of the glossary and guide passages are in, which the first documents run records once and reports as `extraction.language`.
  The names of the terms compile makes for tables, and the semantic project's metric descriptions, are not translated.
- **Its leases.** The reading and the embedding hold a lease of their own, so a documents run started while another runs fails at once; the extraction takes the ontology's writer, as compile does, and waits up to 15 minutes for a job that holds it.
- **Compile.** When the extraction changed what compile reads, a term, a description or a synonym, and semantic compilation is on, the job starts `<slug>-compile` as it ends, so the semantic project takes the documents' descriptions; its report's `compile` says `started`, `already active` (a compile run waiting for the writer compiles what the documents published), `not needed`, `switched off`, or `not started: <why>`.

1. **The job.** Create `<slug>-documents` with the sources phase's block, its list of names `["documents"]`, and schedule it by `requirements.ingest_cadence`, half an hour after ingest:

   | Cadence | `<slug>-documents` |
   | --- | --- |
   | `daily` | `0 30 2 * * ?` |
   | `weekly` | `0 30 2 ? * MON` |
   | `on_demand` | no schedule |

2. **Wait for compile.** The compile run that ingest started must end first (`hops job history $SLUG-compile` shows it): the extraction matches each document's terms with the terms compile wrote, and takes the ontology's writer, which a running compile holds.
3. **The first run.** Say how long it will take, from the estimate `reqs` recorded, then run it and read its run report, which the job writes to `documents/runs/<UTC time>-<execution id>.json` in this directory, with `embed_estimate`, the passages it embedded and how long that took at the same rates (`measured_seconds`), beside what it extracted and whether it started compile:

   ```python
   import json
   from pathlib import Path

   import hopsworks

   SLUG = "<slug>"
   job = hopsworks.login().get_job_api().get_job(f"{SLUG}-documents")
   execution = job.run(await_termination=True)
   reports = sorted(Path("documents/runs").glob(f"*-{execution.id}.json"))
   if not reports:
       _, err = execution.download_logs()
       raise SystemExit(f"{execution.final_status}, no run report:\n{open(err).read()[-3000:]}")
   report = json.loads(reports[-1].read_text())
   for failure in report["failures"] + (report.get("extraction") or {}).get("failed", []):
       print("FAILED", failure["path"], failure["error"])
   if report["refused"]:
       print("REFUSED", report["refused"])
   print(execution.final_status, reports[-1].name, {k: v for k, v in report.items() if k not in ("failures", "changed")})
   ```

   A run fails when a document failed to be read or extracted, an entry could not be listed, or the vision model was refused; the job still writes the passages of every other document.
   A failed document's error says why, such as a file over 64 MB or an encrypted PDF: a file the parser cannot read is read again once it changes, and one that could not be downloaded, embedded or written is tried again by the next run.
   A refusal is `pages without text are not scanned: this model does not read images (<the provider's answer>). Set llm.vision_model in ontology.yaml to a model that reads images (now <model>).`: tell the user to set **Vision model, for scanned pages** in the factory to a model on the LLM's endpoint that reads images, such as `openai/gpt-5.4` on the gateway, or to turn the entry's scan off; the pages stay skipped until then, and a run after the change scans only them.
   `hops job run <slug>-documents --wait --args "--config <SYSTEM_DIR>/ontology.yaml --scan <path>"` scans one document's pages whatever its entry says.
   The extraction makes one model call per section of up to 6,000 characters, at most 200 a run (`--extract-calls`), and leaves the documents past that, listed in `extraction.waiting`, for the next run.
4. **Check.** The run's final status is `SUCCEEDED`; its report has no `failures`, no `refused` and no `extraction.failed`; `extraction.documents` counts the documents that were read; and `documents.writes` in `system.yaml` names `<slug_>_documents`, `<slug_>_passages` and `<slug_>_document_pages` at version 1.
   Each failure, or the refusal, sets the phase `unmet` with its words.
   `compile` in the report decides what the compile phase waits for.

Record, besides `writes`, which the job keeps in the same block, and the job in `features.pipelines`:

```yaml
features:
  pipelines:
    - {name: documents, job: {name: <slug>-documents, schedule: "0 30 2 * * ?", creator: <username>}}
documents: {status: met, files: <documents>, read: <read>, passages: <passages_written>, pages_skipped: <n>, pages_scanned: <n>, embed_estimate: {passages: <n>, seconds: <n>, measured_seconds: <n>}, extracted: <extraction.documents>, calls: <extraction.calls>, items: <extraction.items>, compile: <compile>, seconds: <sum of seconds>, report: documents/runs/<name>.json}
```

### Large document sets

- **OpenSearch's memory, not the job, bounds them.** The passages are rows of an embedding index in the cluster's OpenSearch, which every project's indexes share: 100,000 passages of 768 dimensions take about 1 GB of its disk and 290 MB of its k-NN memory.
  On OpenSearch's default memory, 4000Mi, a load of 100,000 such passages was stopped at about 34,000 as OpenSearch neared its limit, and OpenSearch keeps that memory until it restarts.
  The job cannot see or change how much is left: before a first run of more than about 30,000 passages, ask a cluster administrator to give OpenSearch more memory.
- **The first run of a large document set takes tens of minutes.** At a passage per 720 bytes, a megabyte of Markdown is about 1,400 passages, which the job embeds on CPU in about a quarter of an hour before the extraction begins, and the extraction holds the ontology's writer for as long as its model calls take: a compile or a reset started meanwhile waits up to 15 minutes before it fails, and the app refuses an edit after 10 seconds.
  The data dictionary's sections are read in code, so its size adds no model call.
- **Who reads passages and quotes.** Data owners and Data scientists search `<slug_>_passages` and see each statement's quote and place in the app and in `hops ontology documents items`; a Feature store restricted member searches it only once the feature group is granted to them, and an Observer never.
  Observers and Feature store restricted members see each statement with its document and a link to the file, and no quote; the project's copy of the graph holds the statements without their quotes and passages.
  A chat answer cites passages to whoever asks, a Data owner or a Data scientist, since the chat searches as the member who runs the app, and a turn's stored citations are read back by the member who asked it alone.

## compile

```bash
hops ontology checkpoint $SLUG          # note the generation: the run publishes the ones after it
hops job history $SLUG-compile          # the run the ingest or the documents job started, if one did
```

When semantic compilation is on, the ingest run started a compile run as it ended, and with documents the documents run started another when its report's `compile` says `started` or `already active`: while that run is queued or running, wait for it instead of starting another; otherwise run `hops job run $SLUG-compile --wait`.
With documents, the run compiles the documents' descriptions of tables and columns into `models/generated.yml` and replaces the descriptions it generated on the feature groups with them.
A job started while another of the system's jobs runs waits up to 15 minutes for it to end before it fails.
It sends many LLM calls, to both roles as [Which LLM role each step uses](#which-llm-role-each-step-uses) lists: on one GPU, expect tens of minutes for a few dozen tables; with a provider's model on the LLM gateway, such as OpenAI's, a few minutes for the example's six tables.

Compile profiles each feature group through Trino, finds keys and joins, writes the terms, their column attributes and the semantic foreign keys into the graph, and then generates the semantic project:

- **The project.** One per system, named as `ontology.yaml`'s `semantic_project` says, with its root `Resources/ontology/<slug>/semantic`, which every member can read, recorded in `system.yaml` as `semantic_project: {id, name, root, created}`.
  An adopted project keeps its root and mode, is recorded with `created: false`, and is refused while its `models/generated.yml` was generated from another system.
- **Its files.** `models/generated.yml`, the `knowledge:` YAML of every dataset, relationship and calculation compile generates, replaced whole at each run in one save; `models/saved/<name>.sql`, the certified suggested questions as saved queries, each naming the system in its header; `models/drafted/<name>.yml`, the metrics members confirm in chat; anything else under `models/`, what members write themselves, which compile never touches.
- **What it generates.** A dataset per feature group, read with `ref()` and pinned to its version in `meta.hopsworks`, with its primary key, a relationship per join it found, and the calculations the LLM proposes from the numeric columns, ratios and derived metrics as `AGG` expressions, each kept only if the project still validates and the metric answers a one-row query, and the suggested questions as MetricFlow SQL queries. A column tagged as personal data is defined like any other; the job log lists what was left out, and why.
- **Serving.** In `FOLLOW` the semantic layer serves each valid build; in `PINNED` compile promotes the first valid build once, and from then on a Data owner promotes builds in Hopsworks.
  Then the graph mirrors the served build's catalog: a `Metric` node per metric, with `READS` to what it reads, and on each column the `<dataset>.<field>` a statement reads it by.

Then check the exit conditions, reading the accepted generation read-only:

```bash
hops ontology checkpoint $SLUG
# The owner's path, or the project's copy where the cluster mints no proxy token (`owner_path` is then null).
G=$(hops ontology checkpoint $SLUG --json | python -c "import json, sys; d = json.load(sys.stdin); print(d['owner_path'] or d['copy_path'])")
# Every eligible table has a Term; a table whose columns are all foreign keys legitimately gets none.
relate --read-only -d $G --json "MATCH (t:Table) WHERE NOT (t)-[:REPRESENTS]->(:Term) AND EXISTS { MATCH (t)-[:CONTAINS]->(c:Column) WHERE NOT (c)-[:FOREIGN_KEY]->(:Column) } RETURN t.name AS table"
relate --read-only -d $G "MATCH (:Table)-[:REPRESENTS]->(term:Term) RETURN count(DISTINCT term) AS terms"
relate --read-only -d $G --json "MATCH (o:Ontology) RETURN o.semantic_build AS build; MATCH (m:Metric) RETURN count(m) AS metrics"
```

An environment whose image has no `relate` CLI (`command -v relate` prints nothing) runs the same queries through the Python package:

```bash
python -c "import relate, sys; print(relate.connect(sys.argv[1], read_only=True).execute(sys.argv[2]).fetchall())" $G "MATCH (:Table)-[:REPRESENTS]->(term:Term) RETURN count(DISTINCT term) AS terms"
```

```python
import hopsworks
import yaml

record = yaml.safe_load(open("system.yaml"))["semantic_project"]
project = hopsworks.login().get_semantic_layer_api().get_project(record["name"])
build = project.get_build(project.serving().build_id)
print(project.id == record["id"], project.root_path, build.id, build.status, len(project.list_metrics()))
```

- **Graph.** `hops ontology checkpoint` prints a `generation` above the one it printed before the run, equal to `head generation`, and a `published at` after the run started.
  Where the cluster mints no proxy token it prints the project's copy, with neither of the last two: the `generation` above the earlier one is the check, and the copy is built as the run ends.
- **Terms.** The first query returns no table, and the second counts the Terms.
- **Semantic project.** The recorded project has that id and a root that ends in `/ontology/<slug>/semantic`, or the adopted project's root, it serves a `VALID` build with at least one metric, and the graph's `Ontology` node names that build or an earlier one of the same files.
  The semantic layer makes a new build of unchanged files when a feature group of the project is created or recreated, as the documents run and other systems do, so the served build can be later than the one compile mirrored (`mirrored build <n>` in its log) and still define the same: the count of `Metric` nodes then equals the served build's metrics, and no compile is run for it, whose log would only say `build <m> defines what build <n> did: the graph mirrors it already`.
- **Vectors.** Run `hops job run $SLUG-embed --wait` once: it renders every object of the graph's head, embeds those without a vector of their current text, deletes the vectors of objects that are gone and publishes the vectors store; `hops job logs $SLUG-embed --stdout` then says `Published the vectors as generation <n>, built for graph generation <m>`, with `<m>` the `head generation` and no `(behind it)`.

Compile also proposes which columns name an entity of a term (a customer's or a supplier's name), and ends by running entity resolution on the columns a person has certified in the app (a term's Entities section, where entities are also merged and split): each such term gets an online feature group `<slug_>_<term>_<key>_entity_alias`, version 1, with every spelling the sources use and the entity it names, and `<slug_>_<term>_<key>_entity_vectors`, version 1, with the embeddings of the spellings that are not personal data; `<slug>-resolve` runs it on its own.
The patterns in `writes` are how `hops factory system delete --assets` finds those groups; it deletes a group a pattern matches only when the group's description says `ontology system <slug>; term <term id>` with this system's slug and no other system names the group.

A condition that fails after one more compile and embed: set `compile` `unmet` with the numbers.
Record `compile: {status: met, terms: <n>, metrics: <n>, semantic_project: {name: <name>, build: <served build id>}, vectors: {generation: <n>, graph_generation: <m>}, tables_without_term: [], graph: {checkpoint: <checkpoint id>, generation: <n>, published_at: <UTC>, path: <owner path>, project_copy: Resources/ontology/<slug>/graph}}`.

## verify

Ask the questions: for `wwi` the five in `$REF/examples/wwi/questions.yaml`, otherwise three drawn from `requirements.description`.

```bash
time hops ontology ask $SLUG "How many orders were placed in March 2025?" --json
```

Each answer has its text, `semantic_query` (the kind, `metric_query` or `listing`, and the metrics, group-bys, filters and time range the chat asked of the semantic project, with the project and the build that answered), the SQL the semantic layer compiled the request's MetricFlow SQL to, which is the statement Trino ran, and its rows (at most 100, with `truncated`).
For `wwi`, compare each with `answer` in `questions.yaml`; its `sql` is the reference query over the source tables.
A question asked without `--conversation-id` is answered on its own, with no earlier turns.
Asked in a conversation (`--conversation-id <uuid>`), a follow-up changes the earlier query, and a question about what was shown runs no query: `semantic_query.kind` is then `redraw` (the earlier rows drawn again), `about_result` (answered from those rows and the served definitions) or `no_earlier_turn`, and `semantic_query.refers_to` names the turn.
A question no metric answers comes back with a drafted metric, `draft` in the answer, `pending_confirmation`: record it as drafted, with the draft's name, and leave it, since only the member who asked confirms a draft (`hops ontology draft confirm`).

With documents, also ask one question the documents answer, such as what a term one of them defines means:

```bash
hops ontology documents items $SLUG --kind Term --state extracted --json | python -c "import json, sys; print([i['name'] for i in json.load(sys.stdin)][:10])"
time hops ontology ask $SLUG "What does <one of those terms> mean?" --json
```

The answer's `semantic_query.kind` is `document`, or a query's kind with `with_documents` true, and its `passages` hold at least one with a `number`, which its text cites as `[<number>]`, the `name` of one of the system's documents and the `quote`; `hops ontology documents list $SLUG` lists the documents.
An answer without such a passage sets `verify` `unmet` with the question and the answer's kind.
With `proxy_tokens: disabled` in the `app` block, `hops ontology ask` is refused, and so is a question through the chat agent, which runs as the member only with a session the app made from a request the app proxy sent it for them.
Ask the user to ask these questions and the follow-up below on the app's **Chat** page, which does that, and to paste each answer with its kind and SQL; leave out the block below.
The kind of a reply of the chat agent is in its `metadata["ontology"]`; one without a `kind` was answered from the agent's other tools, and its record holds the answer alone. The answer ends with lines on where it came from and the link to the kept answer.
Take the term to ask about from what the documents run reported, since `hops ontology documents items` is refused too.

Then ask again through the chat agent, as the app's **Chat** page does, the first of these questions whose answer ran a query (its kind is `metric_query` or `listing`), and a follow-up in the same conversation.
Never ask again a question that drafted a metric, which would draft it a second time under another name.
The app answers the agent as the member who asks, with the token the app proxy sends it on the member's own requests: `keep_token` has the app keep that token for four minutes under a session, a new one or the live one it is given, and returns the session, which each question then carries in its state under `ontology_session`, as the Chat page's questions do.

```python
import os
import pathlib
import sys

import hopsworks
import yaml

SLUG = "<slug>"
REF = "/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"

sys.path.insert(0, REF)
from agent_deployment import name_for
from hopsworks_common.core import ontology_api


def keep_token(session=None):
    kept = ontology_api._post(SLUG, "api/agent-chat/turn", {"session": session} if session else {})
    return kept["session"]


AGENT = name_for(SLUG, yaml.safe_load(open("system.yaml")))
member = pathlib.Path(os.environ["HOPSFS_USER_HOME_DIR"]).name   # the agent answers for a member of the project
agent = hopsworks.login().get_agent_serving().get_agent(AGENT)
session = keep_token()
first = agent.chat("<the first question that ran a query>", subject=member, state={"ontology_session": session}, timeout=300)
print(first.text)
session = keep_token(session)
again = agent.chat("Show that as a table", conversation_id=first.conversation_id, subject=member, state={"ontology_session": session}, timeout=300)
print(again.text)
```

The first reply is the answer `hops ontology ask` gave, ending with `From your data` and a link to the kept answer in the app, and the second shows the first one's result as a table, `metadata["ontology"]["kind"]` `redraw`, or `metric_query` when the agent asked the app for it again in full: the agent reaches the app, and the conversation carries from one question to the next.
A reply that says the app is not answering, that the system's model did not answer, that names no member, or that the app keeps no member token sets `verify` `unmet` with that reply.
A first reply without the line on where it came from was the app's chat alone, since the agent could not reach the system's model: set `verify` `unmet` with that, and `hops deployment logs <agent>` says why.

Then run `hops ontology status <slug>` (exits 0 when ready; left out with `proxy_tokens: disabled`) and `hops factory system status <slug>`, fix what fails, and run them again.

Record each question, answer, kind, metrics, SQL and time, and the documents' question with the documents it cites, and set `system.status: built`:

```yaml
verify:
  status: met
  questions:
    - {question: "How many orders were placed in March 2025?", answer: "14", kind: metric_query, metrics: [order_count], sql: "SELECT ...", seconds: 21.4, matches: true}
    - {question: "What does backorder mean?", kind: document, cited: [wwi_handbook.md], seconds: 6.2}
  last_run: {when: <UTC>, problems: []}
```

With `proxy_tokens: disabled`, tell the user that the `hops ontology` commands, but `checkpoint`, and the MCP tools are refused on this cluster until an administrator sets the variable `hopsable_proxy_enabled` to `true` or upgrades Hopsworks to 5.3, whose Terminals need no such variable, and that the app, its chat and the agent need nothing of it.
Tell the user where the app is (`hops app url <slug>`, and the system's App view in the Factory), that its **Chat** page is the chat of the system's agent deployment, which keeps each member's conversations, so a question can refer to an earlier answer, and takes a thumbs up or down on a reply, recorded with the turn's trace on the agent's page in Hopsworks, that `hops ontology ask` and the MCP tools ask it from a terminal, that the semantic project can be opened and extended in Hopsworks under `Resources/ontology/<slug>/semantic`, or an adopted one at its own root, that a chat answer with rows can be kept on the app's **Dashboard**, shared by the Data owners and Data scientists, and refreshed there without the LLM, and that Observers and Feature store restricted members get the catalog read-only, no chat and no dashboard.
With documents, tell them too that what the documents state is used at once, with its citation, and that a Data owner or Data scientist certifies or rejects it on the app's **Documents** page or with `hops ontology documents certify` and `reject`.
With `ui` in `ontology.yaml`, tell them that the app's own text is in that language, that text from its server, the chat's answers and the data stay as they are, and, when `<slug>-translate` failed, that the app shows English until it runs again ([The UI language](#the-ui-language)).
Tell them that a Data owner adds files for indexing later in the app's **Data** view, and that the **Terms** page's **Compact** list certifies or removes many Terms at once, as `hops ontology terms certify` and `remove` do.

## Which LLM role each step uses

`llm` is the strong role and `llm_fast` the cheap one.
A call on `llm_fast` that fails after its retries is made again on `llm`, and a step whose `llm_fast` client cannot be built uses `llm`.

| Step | Where | Role |
| --- | --- | --- |
| Detect the columns that hold personal data | ingest, with `pii_detection` | `llm_fast` |
| Transcribe a page without text | documents, with `scan` | `llm.vision_model`, else `llm`'s model, on `llm`'s endpoint |
| What a document states, and which of the system's terms a document's term is | documents | `llm` |
| A table's term, with its description and synonyms | compile | `llm_fast` |
| Suggest foreign keys | compile | `llm_fast` |
| Joins between terms (semantic foreign keys) | compile | `llm` |
| Descriptions of columns and of their column attributes | compile | `llm_fast` |
| The columns that name a term's entities | compile | `llm_fast` |
| The measures and metrics of the semantic project | compile | `llm` |
| Suggested questions of the semantic project | compile | `llm` |
| Entity resolution: which spellings name one entity | compile, resolve | `llm` |
| The chat's semantic query, a drafted metric, or an answer from the documents with its citations | app | `llm` |
| The answer in words, and a query's answer merged with what the documents state | app | `llm_fast` |
| Rewrite a follow-up question to stand alone | app | `llm_fast` |
| Charts of an answer | app | `llm_fast` |
| Entity coverage of a question | app | `llm` |
| The app's own text in the UI language | translate, with `ui` | `llm` |
