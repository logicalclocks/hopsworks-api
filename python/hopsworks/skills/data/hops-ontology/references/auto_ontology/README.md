# Building an ontology system

The build of the `ontology` factory, phase by phase, for Claude Code in a Hopsworks terminal, run as `/hops-factory-ontology <slug>` in the system's directory.
Each phase starts with `status: running` and `started` in its block of `system.yaml` and ends with `status: met` and `finished`, written as the factory command says (never in place: `hops factory system write-doc`).
Names and shapes are fixed by the HWORKS-3744 contract; nothing here may rename them.

## Before the first phase

```bash
SLUG=<slug>                                  # the system, also the app's name
SLUG_=${SLUG//-/_}                           # feature groups and the semantic project use underscores
REF=/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology
SYSTEM_DIR=$(python -c "import os, pathlib; h = pathlib.Path(os.environ['HOPSFS_USER_HOME_DIR']); print(pathlib.Path.cwd().resolve().relative_to(h.parent.parent.resolve()))")
echo "$SYSTEM_DIR"                           # project-relative, such as Users/meb10000/sales-ontology
AO_COMMIT=$(grep -o '@[0-9a-f]\{40\}' $REF/requirements.txt | tr -d @)
echo "$AO_COMMIT"                            # the commit of logicalclocks/ontology-app the system runs
```

Outside a terminal, `REF` is `skills/data/hops-ontology/references/auto_ontology` under the installed `hopsworks` package.

A system's sources are feature groups: the tables of a SQL data source, which the ingest job mounts as external feature groups and reads through the project's Trino catalog of the data source, and cached, stream or external feature groups picked directly.
Its jobs compile business terms into a relate graph store whose root is `relate/graph/` in this directory, with a project copy in `/hopsfs/Resources/ontology/$SLUG/graph/` that every member reads, and its vectors into a second relate store, `relate/vectors/`, which only the owner reads since its text holds sample values.
Compile also generates the system's semantic project under `Resources/ontology/$SLUG/semantic`, whose metrics the chat queries through the Hopsworks semantic layer.
The jobs record what they create in this directory's `system.yaml`, which the factory wrote: the catalogs and mounts under `sources`, the semantic project under `semantic_project`.
Never move or rename `system.yaml`: a job that does not find it beside `ontology.yaml` records nothing, and `hops factory system delete` then keeps what the system created.
A system built before `ontology.yaml` schema version 2 is not upgraded: its app refuses to start on the new app; delete it with `hops factory system delete <slug> --assets` and build it again.

The form's answers are in `requirements`, each under its field id:

| Key | Values |
| --- | --- |
| `requirements.data_sources` | a list of `{name, tables, exclude, database}`: `tables` comma-separated, empty for every table; `exclude` comma-separated names or patterns, only with every table; `database` empty unless the data source lists several |
| `requirements.feature_groups` | the picked feature groups, each with its `name` and `version` |
| `requirements.all_feature_groups` | true for every feature group of the project instead of the picked ones |
| `requirements.feature_group_exclude` | comma-separated names or patterns, only with `all_feature_groups` |
| `requirements.semantic_project`, `requirements.semantic_mode` | the semantic project's name, empty for `<slug_>`; `FOLLOW` or `PINNED` |
| `requirements.describe_tables` | true or false |
| `requirements.llm_mode`, `requirements.embedding_mode` | `local` or `external` |
| `requirements.embedding_dim` | the string `"2048"` or `"1024"`; `"1024"` only with `embedding_mode: external` |
| `requirements.ingest_cadence`, `requirements.compile_cadence` | `daily`, `weekly` or `on_demand` |
| `requirements.pii_detection` | true or false |
| `requirements.example` | `wwi` for the sales example, else absent |
| `requirements.description` | who asks questions, and about what |

An example system never asks: a gap goes under `unavailable` and is named at the end.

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
3. **The data sources.** Each must exist, have SHARED credentials, be of a type Trino reads, and have a project catalog created from it, or you must be allowed to create one, which takes a Data owner (`hops project list` prints your role):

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

   Refuse, setting `reqs` `unmet` with the reason, a missing data source; one with PROVIDED credentials, whose catalog would be private to one member and which the semantic layer does not read; one with no catalog type; and one without a catalog when you are not a Data owner: a Data owner creates the catalog from the data source, or builds the system.
   The ingest job reads a source's declared keys through its catalog only when a Data owner runs it, so a Data scientist's system takes Platform Intelligence's suggestion or a column named like a key instead.
4. **The feature groups.** Each picked one must exist at its version (`fs.get_feature_group(name, version)`).
   With `all_feature_groups`, the ingest job takes every cached, stream and external feature group but those of agents and of ontology systems, less what `feature_group_exclude` matches.
5. **Resources, for a Data scientist.** When you are a Data scientist, `Resources` must be editable by members (`project.get_dataset_api().get("Resources")` answers its `permission`, `EDITABLE`): the semantic project's root is under it, and a confirmed drafted metric is saved there as the member who runs the app.
   Ask a Data owner to make it editable otherwise, and set `reqs` `unmet` until then.
6. **External modes.** For `llm_mode: external`, `LLM_URL` and `LLM_MODEL` must be account variables; for `embedding_mode: external`, `EMBEDDING_URL` and `EMBEDDING_MODEL`. Check them by name only, never by value:
   `python -c "import hopsworks; hopsworks.login(); print(sorted(v.name for v in hopsworks.get_env_vars_api().get_env_vars(include_value=False)))"`.
   The runtime asks an external embedding model for `requirements.embedding_dim` dimensions through the `dimensions` field of the embeddings request, so the model must take that field (OpenAI's text-embedding-3 models do) or return that size anyway.
   With `embedding_mode: local`, `requirements.embedding_dim` must be `"2048"`: the local deployment returns 2048 dimensions and the runtime does not truncate them, so a 1024-dimension vectors store would refuse every vector.
   Set `reqs` `unmet` with that reason otherwise.
7. **ontology.yaml.** Write `ontology.yaml` in this directory from `$REF/ontology.yaml.template`, the only file written from the answers:
   - `name` and `app` are the slug;
   - `embedding.mode` and `llm.mode` are the two modes; in external mode `embedding.model` and `llm.model` are null, and the runtime reads `EMBEDDING_MODEL` and `LLM_MODEL`;
   - `embedding.dimension` is `requirements.embedding_dim` as a number (2048 in local mode), and `embedding.request` stays `v1-prefix`;
   - `sources` has one `data_source` entry per data source: `tables: all` when its `tables` answer is empty, with `exclude` split on commas, else `tables` split on commas and no `exclude`; `database` only when answered;
   - then, when any feature group is picked, one `feature_groups` entry listing them as `{name, version}`, or with `all_feature_groups` the entry `{feature_groups: all, exclude: [...]}`; no entry otherwise;
   - `semantic_project.name` is `requirements.semantic_project`, or `<slug_>` when it is empty, and `semantic_project.mode` is `requirements.semantic_mode`;
   - `pii_detection` and `describe_tables` are their answers;
   - `entity_resolution_pii` is false: entity resolution leaves columns tagged as personal data alone unless an administrator sets it true later.
   Before a build with `describe_tables`, tell the user once that 50 rows of each table it mounts go to the cluster's Platform Intelligence model.
   `tables: all` over the project's own online database leaves out the tables of apps, of agents and of the platform, reads each feature group through its offline table instead of its online one, and, unless a `feature_groups` entry is written, stands for every feature group of the project too.

Record `reqs: {status: met, data_sources: [{name, type, credentials: SHARED, catalog: <name, or "created by the sources phase">}], feature_groups: <the picked ones, or all>, semantic_project: {name, mode}}`.

## env

The app and the jobs run in `python-feature-pipeline` itself when its image already ships the ontology app at `$AO_COMMIT`, and otherwise in `ontology-<first 8 characters of $AO_COMMIT>`, a clone of `python-feature-pipeline` with the app installed from the commit `$REF/requirements.txt` pins.
The clone is shared by the project's ontology systems: reuse it when another system already made it, and a newer pin makes a new one.
The repository commits the built web UI, so the install needs no Node.

1. **What the image ships.** `hops env libraries python-feature-pipeline --json` lists `auto-ontology-server` when the image ships an app at all; then run `$REF/app_commit.py` there as a Python job, which prints the app's version and the commit pip recorded for it:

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
   config["environmentName"] = "python-feature-pipeline"
   job = api.create_job(f"{SLUG}-app-commit", config)
   execution = job.run(await_termination=True)
   out, _ = execution.download_logs()
   print(open(out).read().strip().splitlines()[-1])    # {"version": "1.3.0", "commit": "<40 hex>"}
   job.delete()
   ```

   Delete `app_commit.py` from this directory afterwards.
   The image ships the pinned app when that `commit` is `$AO_COMMIT`; an image that installed the app from a wheel records no commit and does not match a commit pin.
2. **The image's environment.** When it matches, `ENV=python-feature-pipeline`: nothing is cloned or installed.
3. **A clone.** Otherwise `ENV=ontology-${AO_COMMIT:0:8}`; cloning and installing the app's dependencies takes several minutes, so say so before it starts:

   ```bash
   cp $REF/requirements.txt .
   ```

   ```python
   import hopsworks

   ENV, SYSTEM_DIR = "<ENV>", "<SYSTEM_DIR>"
   env_api = hopsworks.login().get_environment_api()
   if env_api.get_environment(ENV) is None:
       env = env_api.create_environment(
           ENV,
           description="The ontology app for the project's ontology systems",
           base_environment_name="python-feature-pipeline",
           await_creation=True,
       )
       env.install_requirements(f"{SYSTEM_DIR}/requirements.txt", await_installation=True)
   print(ENV, "ready")
   ```

   `install_requirements` returning without an error is the success signal.
   A failed install leaves the clone behind without the package: read the error, delete the clone with `env_api.get_environment(ENV).delete()`, fix the cause and run the block again.

Record `env: {status: met, name: <ENV>, auto_ontology_commit: <AO_COMMIT>, cloned: <true for ontology-..., false for python-feature-pipeline>}`.
`hops factory system delete` deletes a clone only when no other system names it and no job or app runs in it, and never `python-feature-pipeline`.

## models

With both modes external there is nothing to do: set the phase `skipped`.
Otherwise each local model is imported and deployed once per project and shared by every ontology system in it: reuse what another system already made.

| Role | Hugging Face id | Revision | Registry name | Deployment | vLLM config |
| --- | --- | --- | --- | --- | --- |
| embed (`embedding_mode: local`) | `nvidia/Nemotron-3.5-Embed-1B-BF16` | `e24ca1e346bcc53572bd7bdc02b3e8ebf66c197c` | `Nemotron_3_5_Embed_1B_BF16` | `nemotronembed` | `vllm/embed.yaml` |
| llm (`llm_mode: local`) | `RedHatAI/NVIDIA-Nemotron-3.5-Lightning-30B-A3B-FP8` | `bff279eb543e15f7c0e3f922661e66a1b78ac2e0` | `NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8` | `nemotronllm` | `vllm/llm.yaml` |

The LLM checkpoint is about 32 GB, so its import takes a while: say so before it starts.
The two deployments share one GPU through time-slicing (a cluster prerequisite: the NVIDIA device plugin with `replicas: 2`), each requesting `nvidia.com/gpu: 1` and running one replica; their `gpu-memory-utilization` caps (0.12 and 0.80) are what keep them apart.
The configs carry no `served-model-name`: Hopsworks passes the deployment name, which is the `model` of every request.

```python
import os

import hopsworks
from hsml.llm.predictor import Predictor as VllmPredictor
from hsml.resources import PredictorResources, Resources
from hsml.scaling_config import PredictorScalingConfig

SLUG = "<slug>"
REF = "/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"
CONFIGS = "Resources/ontology-vllm"   # shared by the project's ontology systems, outlives each of them
WANTED = [  # keep only the roles whose mode is local, embed first
    ("embed", "nvidia/Nemotron-3.5-Embed-1B-BF16", "e24ca1e346bcc53572bd7bdc02b3e8ebf66c197c",
     "Nemotron_3_5_Embed_1B_BF16", "nemotronembed", "embed.yaml", 2, 8192),
    ("llm", "RedHatAI/NVIDIA-Nemotron-3.5-Lightning-30B-A3B-FP8", "bff279eb543e15f7c0e3f922661e66a1b78ac2e0",
     "NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8", "nemotronllm", "llm.yaml", 4, 32768),
]

project = hopsworks.login()
mr, ms, datasets = project.get_model_registry(), project.get_model_serving(), project.get_dataset_api()
if not datasets.exists(CONFIGS):
    datasets.mkdir(CONFIGS)
for role, repo, revision, registry_name, name, config, cores, memory in WANTED:
    model = next((m for m in mr.get_models(registry_name) or [] if revision in (m.description or "")), None)
    if model is None:
        model = mr.hf_download(repo, hf_token=os.environ.get("HF_TOKEN") or None, revision=revision)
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

The description names the slug on purpose: `hops factory system delete --assets` keeps a shared deployment while any other system names it, and deletes it with the last one only when its description names that system.
A deployment that does not reach Running: read `hops deployment logs <name>`; out of GPU memory means the other deployment holds more than its cap, and no GPU means time-slicing is missing on the node.

Check that each answers one request, with the deployment name as the model:

```python
client = ms.get_deployment("nemotronllm").get_openai_client()
print(client.chat.completions.create(
    model="nemotronllm", max_tokens=16, messages=[{"role": "user", "content": "Say OK."}],
    extra_body={"chat_template_kwargs": {"enable_thinking": False}},
).choices[0].message.content)
client = ms.get_deployment("nemotronembed").get_openai_client()
print(len(client.embeddings.create(model="nemotronembed", input=["query: How many orders?"]).data[0].embedding))  # 2048
```

Record, leaving out what an external mode does not use:

```yaml
models: {status: met, revisions: {embed: e24ca1e346bcc53572bd7bdc02b3e8ebf66c197c, llm: bff279eb543e15f7c0e3f922661e66a1b78ac2e0}, configs: Resources/ontology-vllm}
embedding_model: {name: Nemotron_3_5_Embed_1B_BF16, version: <v>}
model: {name: NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8, version: <v>}
serving:
  deployments:
    - {deployment: nemotronllm,   role: llm,   model: NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8, model_version: <v>, shared: true}
    - {deployment: nemotronembed, role: embed, model: Nemotron_3_5_Embed_1B_BF16, model_version: <v>, shared: true}
```

With `llm_mode: external` leave out `model` and the `nemotronllm` entry; with `embedding_mode: external` leave out `embedding_model` and the `nemotronembed` entry.


## app

Copy the launchers verbatim, then create and start the app in `$ENV`.

```bash
cp $REF/app.py . && mkdir -p jobs && cp $REF/jobs/*.py jobs/
```

```python
import hopsworks

SLUG, SYSTEM_DIR, ENV = "<slug>", "<SYSTEM_DIR>", "<ENV>"
apps = hopsworks.login().get_app_api()
app = apps.get_app(SLUG) or apps.create_app(
    SLUG,
    app_path=f"{SYSTEM_DIR}/app.py",        # project-relative: the app runs in /hopsfs/<SYSTEM_DIR> and reads ./ontology.yaml
    environment=ENV,
    memory=4096,
    cores=2.0,
    app_kind="CUSTOM",
    entrypoint_command="python app.py",
    app_port=8080,
    readiness_probe_path="/health",
    db_access=True,
    idle_scale_to_zero=False,
    sign_identity=True,                     # the app reads each caller's name, and so their project role, from the proxy
    description=f"Ontology app of the ontology system {SLUG}",
)
app.run(await_serving=True)
app = apps.get_app(SLUG)
print(app.state, app.serving, app.table_prefix, app.table_count)
```

Serving means `/health` answered the readiness probe; a `table_count` above zero means the app created its tables on start.
The jobs refuse to start until the app has created them, so the app comes before the `sources` phase.
Then check it through the app proxy: `hops ontology status <slug>` prints the facts and, before ingest and compile, exits 1 with blockers such as no source ingested and the ontology not compiled, which is expected here; an HTTP error is not.
A failed start: `hops app logs <slug>`, fix, `hops app start <slug>`, at most five times.

Record `app: {status: met, name: <slug>, url: /hopsworks-api/pythonapp/<project>/<slug>/, table_prefix: <prefix>}`: the phase's block is the app's.

## sources

1. **The time spine.** A cumulative or offset metric needs the day time spine, `time_spine_day` version 1, which the semantic project's `models/time_spine.yml` binds by name.
   When `hops fg list` has none, create it, which takes seconds:

   ```bash
   hops semantic time-spine create --start 2000-01-01 --end 2040-12-31
   ```

   Record `time_spine: {feature_group: time_spine_day, version: 1, created: <true when you created it, false when it was there>}`.
   `hops factory system delete` deletes the spine only when the system created it and no other semantic project remains in the project, since any of them may read it.
2. **The jobs.** Create the five jobs, each a PYTHON job in `$ENV` with 2 cores, 4096 MB and no GPU, whose default arguments name `ontology.yaml` by its project-relative path:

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
3. **Ingest.** Run it; the first ingest of a source takes a few minutes, most of it the wait for a new catalog:

   ```bash
   hops job run $SLUG-ingest --wait
   ```

   Its first stage, the sources stage, runs before the job takes the ontology's writer, so a wait for a catalog never blocks the app's edits.
   For each `data_source` entry it uses the project's Trino catalog created from the data source, or creates one and waits, up to five minutes, until a statement on it answers, which is the test, since the catalog's status lags it.
   It reads each table's keys before mounting it, since a feature group's key cannot change: the source's declared keys through the catalog, which Trino answers only in a Data owner's run, else Platform Intelligence's suggestion where it is on, else a column named like a key; a key is kept only when a probe shows it unique and never null, and a table without one is mounted without a key.
   It mounts each selected table that no feature group reads yet, named after the table, its features named after the columns with Trino's types and no statistics, and an event time only for a date or timestamp column that is not personal data.
   It reads a table some feature group already reads through that feature group, and extends only the mounts it created: a column the source gained is added to them, and a changed key or type stops the stage, since it needs a new version of the feature group.
   It records each catalog and each mount in this phase's block, `sources.catalogs` and `sources.mounts`, with `created: true` for what it made and `created: false` for what it found; never edit them.
   Then ingest reads the feature groups and their features into the catalog, detects personal data when `pii_detection` is on, embeds them into the vectors store, and starts `<slug>-compile` as it ends.
4. **When the stage stops.** Its log says why, and the phase is `unmet` with that reason:
   - **Static catalogs**: the stage created the catalog and stopped with the time of Trino's next restart, after which Trino loads it; an administrator can apply it sooner. Resume this phase after that time; never restart Trino.
   - **No catalog, and a Data scientist's run**: a Data owner creates the catalog from the data source, or runs the job once.
   - **A changed key or type** of a mount the system created: a new version of the feature group is needed; tell the user.
5. **Check.** The run ends `SUCCEEDED` (else `hops job logs $SLUG-ingest --stdout`); `sources.catalogs` in `system.yaml` has an entry for every `data_source` entry; every mount in `sources.mounts` exists at its version (`fs.get_feature_group(name, version)`); `hops ontology status <slug>` lists every source with its tables (`sources`) and the feature store with `catalog_present` true; and no `Published the vectors as generation <n>, built for graph generation <m>` line of `hops job logs $SLUG-ingest --stdout` ends with `(behind it)`, which would mean an embedding failed and `hops job run $SLUG-embed --wait` embeds what it left out.

Record, besides what the job wrote into the block:

```yaml
features:
  pipelines:
    - {name: ingest,  job: {name: <slug>-ingest,  schedule: "0 0 2 * * ?", creator: <username>}}
    - {name: compile, job: {name: <slug>-compile, schedule: "0 0 3 * * ?", creator: <username>}}
    - {name: embed,   job: {name: <slug>-embed}}
    - {name: reset,   job: {name: <slug>-reset}}
    - {name: resolve, job: {name: <slug>-resolve}}
  writes:
    - {feature_group: "<slug_>_*_entity_alias", version: 1}
    - {feature_group: "<slug_>_*_entity_vectors", version: 1}
sources: {status: met, tables: <n>}
```

`on_demand` records no `schedule`.

## compile

```bash
hops ontology checkpoint $SLUG          # note the generation: the run publishes the ones after it
hops job history $SLUG-compile          # the run the ingest started, if it did
```

When semantic compilation is on, the ingest run started a compile run as it ended: wait for it instead of starting another, or else run `hops job run $SLUG-compile --wait`.
A job started while another of the system's jobs runs waits up to 15 minutes for it to end before it fails.
It sends many LLM calls: on one GPU, expect tens of minutes for a few dozen tables; with an external model such as OpenAI's, a few minutes for the example's six tables.

Compile profiles each feature group through Trino, finds keys and joins, writes the terms, their column attributes and the semantic foreign keys into the graph, and then generates the semantic project:

- **The project.** One per system, in the dbt format, named as `ontology.yaml`'s `semantic_project` says, with its root `Resources/ontology/<slug>/semantic`, which every member can read, recorded in `system.yaml` as `semantic_project: {id, name, root, created}`.
- **Its files.** `dbt_project.yml` and `models/time_spine.yml`, written once; `models/generated.yml`, every semantic model, entity, dimension, measure and metric compile generates, replaced whole at each run in one save; `models/drafted/<metric>.yml`, the metrics members confirm in chat; anything else under `models/`, what members write themselves, which compile never touches.
- **What it generates.** A semantic model per feature group, entities from its key and the joins, a dimension per column (time dimensions at the grain of a day), the measures and metrics the LLM proposes from the numeric columns, each kept only if the project still validates and the metric answers a one-row query, and the suggested questions as saved queries. No definition reads a column tagged as personal data, except a key as an entity and in the count of its own rows; the job log lists what was left out, and why.
- **Serving.** In `FOLLOW` the semantic layer serves each valid build; in `PINNED` compile promotes the first valid build once, and from then on a Data owner promotes builds in Hopsworks.
  Then the graph mirrors the served build: a `Metric` node per metric, with `READS` to what it reads, and on each column the group-by over it.

Then check the exit conditions, reading the accepted generation read-only:

```bash
hops ontology checkpoint $SLUG
G=$(hops ontology checkpoint $SLUG --json | python -c "import json, sys; print(json.load(sys.stdin)['owner_path'])")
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
- **Terms.** The first query returns no table, and the second counts the Terms.
- **Semantic project.** The recorded project has that id and a root that ends in `/ontology/<slug>/semantic`, it serves a `VALID` build with at least one metric, and the graph's `Ontology` node names that build.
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

Each answer has its text, `semantic_query` (the kind, `metric_query` or `listing`, and the metrics, group-bys, filters and time range the chat asked of the semantic project, with the project and the build that answered), the SQL the semantic layer planned, which is the statement Trino ran, and its rows (at most 100, with `truncated`).
For `wwi`, compare each with `answer` in `questions.yaml`; its `sql` is the reference query over the source tables.
A question no metric answers comes back with a drafted metric, `draft` in the answer, `pending_confirmation`: record it as drafted, with the draft's name, and leave it, since only the member who asked confirms a draft (`hops ontology draft confirm`).
Then run `hops ontology status <slug>` (exits 0 when ready) and `hops factory system status <slug>`, fix what fails, and run them again.

Record each question, answer, kind, metrics, SQL and time, and set `system.status: built`:

```yaml
verify:
  status: met
  questions:
    - {question: "How many orders were placed in March 2025?", answer: "14", kind: metric_query, metrics: [order_count], sql: "SELECT ...", seconds: 21.4, matches: true}
  last_run: {when: <UTC>, problems: []}
```

Tell the user where the app is (`hops app url <slug>`, and the system's App view in the Factory), that `hops ontology ask` and the MCP tools ask it from a terminal, that the semantic project can be opened and extended in Hopsworks under `Resources/ontology/<slug>/semantic`, and that Observers and Feature store restricted members get the catalog read-only and no chat, since chat answers with the login of the member who runs the app.
