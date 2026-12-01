# Building an ontology system

The build of the `ontology` factory, phase by phase, for Claude Code in a Hopsworks terminal, run as `/hops-factory-ontology <slug>` in the system's directory.
Each phase starts with `status: running` and `started` in its block of `system.yaml` and ends with `status: met` and `finished`, written as the factory command says (never in place: `hops factory system write-doc`).
Names and shapes are fixed by the HWORKS-3744 contract; nothing here may rename them.

## Before the first phase

```bash
SLUG=<slug>                                  # the system, also the app's name
SLUG_=${SLUG//-/_}                           # feature groups use underscores
REF=/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology
SYSTEM_DIR=$(python -c "import os, pathlib; h = pathlib.Path(os.environ['HOPSFS_USER_HOME_DIR']); print(pathlib.Path.cwd().resolve().relative_to(h.parent.parent.resolve()))")
echo "$SYSTEM_DIR"                           # project-relative, such as Users/meb10000/sales-ontology
AO_COMMIT=$(grep -o '@[0-9a-f]\{40\}' $REF/requirements.txt | tr -d @)
ENV=ontology-${AO_COMMIT:0:8}                # the environment the app and the jobs run in
echo "$ENV"
```

Outside a terminal, `REF` is `skills/data/hops-ontology/references/auto_ontology` under the installed `hopsworks` package.

The ontology is a relate graph store whose root is `relate/graph/` in this directory: the app and the jobs publish its checkpoints there, and a history in the app's tables accepts them.
Its vectors are a second relate store, `relate/vectors/` in this directory, derived from the graph: only the owner reads it, since its text holds sample values, and it is never copied to the project's copy.
Every member reads the project's copy of the graph in `/hopsfs/Resources/ontology/$SLUG/graph/`, which the jobs build.
A system built before this version, with a `relate.db` beside its `ontology.yaml`, its ontology in the app's tables and a `<slug>-graph` job, is not upgraded, since its app refuses to start on the new environment: delete it with `hops factory system delete <slug> --assets` and build it again.
A model export taken from its app first keeps the terms, SQL attributes, custom analyses and zones for an import into the new one.
A system built before its vectors moved to `relate/vectors/` is upgraded in place: the first start of its app or of one of its jobs on the new environment builds the vectors store from the accepted graph.
Its feature groups `<slug_>_data_objects` and `<slug_>_semantic` are no longer used: delete them with `hops fg delete <slug_>_data_objects --version 1` and `hops fg delete <slug_>_semantic --version 1`.

The form's answers are in `requirements`, each under its field id:

| Key | Values |
| --- | --- |
| `requirements.sources` | a list of `{name, schemas, table_regex}`; `schemas` is a comma-separated allowlist or empty |
| `requirements.llm_mode`, `requirements.llm_fast_mode`, `requirements.embedding_mode` | `gateway` (the form's default), `external` or `local`, and for `embedding_mode` also `deployment`, a CPU deployment in the project; an answer without `llm_fast_mode` takes `llm_mode` for it |
| `requirements.llm_gateway_model`, `requirements.llm_fast_gateway_model`, `requirements.embedding_gateway_model` | the model on the LLM gateway of each role set to `gateway`: `<provider>/<model>` as a cluster administrator registered it, such as `openai/gpt-5.4`, `openai/gpt-5.4-mini` and `openai/text-embedding-3-small` (the form's defaults), or the name of a vLLM deployment of the project |
| `requirements.embedding_deployment_model` | with `embedding_mode: deployment`, `intfloat/multilingual-e5-base` (the form's default), `intfloat/multilingual-e5-small`, or `registry`, a sentence-transformers model already in the project's Model Registry; the rows of [The CPU embedding deployment](#the-cpu-embedding-deployment) |
| `requirements.embedding_registry_model`, `requirements.embedding_registry_version` | with `embedding_deployment_model: registry`, the model's name in the Model Registry and its version, absent for the newest |
| `requirements.embedding_query_prefix`, `requirements.embedding_passage_prefix` | with `embedding_deployment_model: registry`, the text the model expects before a question and before a stored text, absent for none; the form drops a trailing space, so a prefix ending in `:` gets one back (e5's are `query: ` and `passage: `) |
| `requirements.embedding_dim` | the string `"1024"` (the default) or `"2048"`; `embedding_mode: local` always gets 2048, and `embedding_mode: deployment` the size the deployment answers |
| `requirements.ingest_cadence`, `requirements.compile_cadence` | `daily`, `weekly` or `on_demand` |
| `requirements.pii_detection` | true or false |
| `requirements.mount_tables` | `automatic`, `yes` or `no`; absent means `automatic` |
| `requirements.example` | `wwi` for the sales example, else absent |
| `requirements.description` | who asks questions, and about what |

An example system never asks: a gap goes under `unavailable` and is named at the end.

## reqs

1. **The sales example.** With `requirements.example: wwi`, run the example setup as a Data owner (a Data scientist cannot create tables):

   ```bash
   python $REF/examples/wwi/setup.py
   ```

   It creates the `sales_*` tables in the project's online database, fills them from a fixed seed, creates the MySQL data source `sales_mysql` with SHARED credentials, and prints the one `sources` entry to use, such as `{"name": "sales_mysql", "schemas": ["demo"], "table_regex": "^sales_"}`.
   The schema is the project's online database: a member cannot create a database named `sales`, so the tables carry the `sales_` prefix instead.
   That entry replaces `requirements.sources`.
2. **Check every source.** Each must exist, be a supported type, and have SHARED credentials: a PROVIDED source answers with one member's credentials while the app and the jobs answer every member.

   ```python
   import hopsworks

   SUPPORTED = {("SQL", "MYSQL"), ("SQL", "POSTGRESQL"), ("SQL", "CLICKHOUSE"), ("SNOWFLAKE", None), ("UNITY_CATALOG", None)}
   fs = hopsworks.login().get_feature_store()
   for name in ["<each requirements.sources[].name>"]:
       sc = fs.get_data_source(name).storage_connector          # None: the project has no data source by that name
       if sc is None:
           print(name, "MISSING")
           continue
       kind = (sc.type, getattr(sc, "database_type", None) if sc.type == "SQL" else None)
       mode = getattr(sc, "credentials_mode", "SHARED")
       print(name, kind, mode, "ok" if kind in SUPPORTED and mode == "SHARED" else "REFUSED")
   ```

   Supported are MySQL, PostgreSQL and ClickHouse SQL data sources, Snowflake, and Databricks (Unity Catalog).
   A missing or refused source stops the build: set `reqs` `unmet` with the reason, naming the source and, when it exists, its type and its credentials mode.
3. **Models on the LLM gateway.** The LLM gateway is the project's OpenAI-compatible endpoint, where a cluster administrator registers external providers with their keys and grants their models to projects, so no key is in the project.
   The app and the jobs reach it with their own Hopsworks credentials and refuse to start when it does not serve a model set to `gateway`; check it here first:

   ```python
   import hopsworks

   project = hopsworks.login()
   serving = project.get_model_serving()
   state = serving._serving_api._get_llm_gateway()  # get_llm_gateway() leaves out externalModels
   granted = sorted(m["name"] for m in state.get("externalModels") or [])
   print("available:", state["available"], "enabled:", state["enabled"], "blocked by:", state.get("reservedDeployment"))
   print("granted:", granted)
   for role, model in {"llm": "<model>", "llm_fast": "<model>", "embedding": "<model>"}.items():  # only the roles set to gateway
       served = model in granted or ("/" not in model and serving.get_deployment(model) is not None)
       print(role, model, "ok" if served else "NOT SERVED")
   ```

   - `available: False`: the cluster does not publish the LLM gateway; the user asks a cluster administrator to turn it on.
   - `enabled: False`: the LLM gateway is switched off for the project; a Data owner switches it on in the project's settings, under **LLM gateway**, or with `project.get_model_serving().set_llm_gateway(True)`.
   - `blocked by` a deployment name: that deployment has the gateway's name and stops it for the project; it is renamed or deleted.
   - `NOT SERVED`: the user asks a cluster administrator to register the provider under **Cluster settings > LLM Providers** (`/settings/llm-providers`) and grant the model to the project; the name must be exactly one of `granted`: a provider registered as `openai-eu` makes `openai-eu/gpt-5.4`, and the build writes that name.

   Any of these sets `reqs` `unmet`, naming what to ask for; the `external` and `local` modes are the alternatives.
   The gateway routes a request by its model name alone, so a granted embedding model such as `openai/text-embedding-3-small` answers `/embeddings`.
   An administrator registers it with the chat capability, since every registered model declares chat, messages or responses: the check takes a model by its name and never by its capabilities.
4. **External models.** Each model set to `external` needs its account variables; check them by name only, never by value:
   `python -c "import hopsworks; hopsworks.login(); print(sorted(v.name for v in hopsworks.get_env_vars_api().get_env_vars(include_value=False)))"`.

   | Answer | Account variables it needs |
   | --- | --- |
   | `llm_mode: external` | `LLM_URL`, `LLM_MODEL`, `LLM_API_KEY` |
   | `llm_fast_mode: external` | with `llm_mode: external`: `LLM_FAST_URL` or `LLM_URL`; `LLM_FAST_MODEL` or `LLM_MODEL`; `LLM_FAST_API_KEY` when `LLM_FAST_URL` is set, else `LLM_API_KEY`; with `llm_mode` `gateway` or `local`: `LLM_FAST_URL`, `LLM_FAST_MODEL` and `LLM_FAST_API_KEY` |
   | `embedding_mode: external` | `EMBEDDING_URL`, `EMBEDDING_MODEL`, and `EMBEDDING_API_KEY` when the endpoint needs a key |

   The runtime builds no LLM client without a key, so an LLM endpoint that takes none still needs its key variable, set to any value.
   `LLM_API_KEY` is sent only to `LLM_URL`: `LLM_FAST_URL` is for a fast model on another endpoint, and needs `LLM_FAST_API_KEY` with it.
   With OpenAI's models: `LLM_URL` and `EMBEDDING_URL` are `https://api.openai.com/v1`, `LLM_MODEL` is `gpt-5.4`, `LLM_FAST_MODEL` is `gpt-5.4-mini`, `EMBEDDING_MODEL` is `text-embedding-3-small`, and `LLM_API_KEY` and `EMBEDDING_API_KEY` are the OpenAI key.
   Without `LLM_FAST_MODEL` the fast role runs on `LLM_MODEL`.
   The runtime asks a gateway or external embedding model for `requirements.embedding_dim` dimensions through the `dimensions` field of the embeddings request, so the model must take that field (OpenAI's text-embedding-3 models do) or return that size anyway.
   With `embedding_mode: local` the dimension is 2048 whatever the answer, since the local deployment returns 2048 dimensions and the runtime does not truncate them: when the answer was `"1024"`, say so in the phase's report.
   With `embedding_mode: deployment` it is the size the deployment answers, whatever the answer: 768 for `intfloat/multilingual-e5-base` and 384 for `intfloat/multilingual-e5-small`, and the models phase measures it for any model; say so in the phase's report too.
   A missing variable sets `reqs` `unmet`, naming the variables.
   So does `embedding_deployment_model: registry` without an `embedding_registry_model`, naming the field.
5. **ontology.yaml.** Write `ontology.yaml` in this directory from `$REF/ontology.yaml.template`, the only file written from the answers:
   - `name` and `app` are the slug;
   - `embedding.mode` and `llm.mode` are `requirements.embedding_mode` and `requirements.llm_mode`;
   - in gateway mode `embedding.model` and `llm.model` are `requirements.embedding_gateway_model` and `requirements.llm_gateway_model`, and the runtime reads no account variable; in external mode they are null, and the runtime reads `EMBEDDING_MODEL` and `LLM_MODEL`; in local mode `llm.model` is null and `embedding.model` stays the template's;
   - in deployment mode `embedding.model` is `requirements.embedding_deployment_model` and `embedding.deployment` its deployment in [The CPU embedding deployment](#the-cpu-embedding-deployment), `e5baseembed` or `e5smallembed`, and for `registry` `embedding.model` is `requirements.embedding_registry_model` and `embedding.deployment` the deployment named after it there; the runtime calls that deployment and reads no account variable;
   - `llm_fast` stays commented out when `requirements.llm_fast_mode` is `requirements.llm_mode` and, in gateway mode, `requirements.llm_fast_gateway_model` is `requirements.llm_gateway_model`: the cheap role then takes `llm`'s mode and model, and in external mode still reads each `LLM_FAST_*` variable before its `LLM_*` one; otherwise uncomment it, with `mode` the answer, `deployment: nemotronllm`, and `model` the fast model on the gateway in gateway mode, else null;
   - `embedding.dimension` is `requirements.embedding_dim` as a number, 2048 in local mode, and in deployment mode 768 for e5-base, 384 for e5-small and the answer for a registry model until the models phase writes the size the deployment answers; `embedding.request` stays `v1-prefix`;
   - `sources` has one entry per source, `schemas` split on commas (null when empty) and `table_regex` null when empty;
   - `pii_detection` is `requirements.pii_detection`;
   - `entity_resolution_pii` is false: entity resolution leaves columns tagged as personal data alone unless an administrator sets it true later;
   - `mount_tables` and `describe_tables` come from `requirements.mount_tables` and the cluster.
     Run `hops datasource platform-intelligence`, which prints `enabled` or `disabled` and calls no model.
     `automatic` mounts and describes when it prints `enabled` and does neither otherwise; `yes` mounts either way and describes only when it prints `enabled`; `no` does neither.
     Before a build that will describe tables, tell the user once that a preview of the rows of every table in scope goes to the cluster's platform intelligence model.

Record `reqs: {status: met, sources: [{name, type, credentials: SHARED}], mount_tables: <true|false>, describe_tables: <true|false>}`.

## env

The app and the jobs run in `$ENV`, a clone of `python-feature-pipeline` with the ontology app installed from the commit of logicalclocks/ontology-app that `$REF/requirements.txt` pins.
The repository commits the built web UI, so the install needs no Node.
The name carries the commit: a newer pin makes a new environment, and systems built on an older one keep theirs.
It is shared by the project's ontology systems, so reuse it when another system already made it.
Cloning and installing the package's dependencies takes several minutes: say so before it starts.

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
        description="Auto-Ontology for the project's ontology systems",
        base_environment_name="python-feature-pipeline",
        await_creation=True,
    )
    env.install_requirements(f"{SYSTEM_DIR}/requirements.txt", await_installation=True)
print(ENV, "ready")
```

`install_requirements` returning without an error is the success signal.
A failed install leaves the clone behind without the package: read the error, delete the clone with `env_api.get_environment(ENV).delete()`, fix the cause and run the block again.

Record `env: {status: met, name: <ENV>, auto_ontology_commit: <AO_COMMIT>}`.

## models

With no model set to `local` and `embedding_mode` not `deployment`, the default, there is nothing to do: set the phase `skipped`.
Otherwise each local model, and the embedding model of `embedding_mode: deployment` ([The CPU embedding deployment](#the-cpu-embedding-deployment)), is deployed once per project and shared by every ontology system in it: reuse what another system already made.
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

With neither `llm_mode` nor `llm_fast_mode` local leave out `model` and the `nemotronllm` entry; with `embedding_mode` not local leave out `embedding_model` and the `nemotronembed` entry.

### The CPU embedding deployment

With `embedding_mode: deployment` the embedding model is a sentence-transformers model served on CPU by a Python deployment of the project, for sites that keep their data in the cluster and have no GPU: a multilingual E5 model, or one already in the project's Model Registry.
The deployment runs [embedding_predictor.py](embedding_predictor.py) in a clone of `python-agent-pipeline`, which carries CPU torch and sentence-transformers, so nothing is installed.
The predictor answers KServe `:predict`, not the OpenAI API: the app and the jobs call it through the Hopsworks client, with each text's input type, and it writes the model's prefixes itself, from the deployment's environment variables `EMBEDDING_QUERY_PREFIX` and `EMBEDDING_PASSAGE_PREFIX`, which default to e5's.

| `requirements.embedding_deployment_model` | Revision | Registry name | Deployment | Prefixes | Dimension |
| --- | --- | --- | --- | --- | --- |
| `intfloat/multilingual-e5-base` (the default; English and Swedish) | `d128750597153bb5987e10b1c3493a34e5a4502a` | `multilingual_e5_base` | `e5baseembed` | `query: `, `passage: ` | 768 |
| `intfloat/multilingual-e5-small` (English-only sites, or little CPU) | `614241f622f53c4eeff9890bdc4f31cfecc418b3` | `multilingual_e5_small` | `e5smallembed` | `query: `, `passage: ` | 384 |
| `registry`, a sentence-transformers model a user saved into the Model Registry | none | `requirements.embedding_registry_model`, at `requirements.embedding_registry_version` or the newest version | `deployment_name(<registry name>)` of [model_source.py](model_source.py): `mr`, the name's letters and digits in lowercase (at most 24), and `embed`, such as `mrallminilml6v2embed` for `all_MiniLM_L6_v2` | `requirements.embedding_query_prefix`, `requirements.embedding_passage_prefix`, empty when absent | the size it answers |

A registry model's files are a sentence-transformers model directory, with its `modules.json`, saved as [A model the cluster cannot download](#a-model-the-cluster-cannot-download) shows; it is never imported from Hugging Face, and its speed was not measured.

Each instance has 2 cores and 3 GB, of which e5-base takes about 1.3 GB under load, and runs one forward pass at a time.
One instance is always up, so a chat question never waits for a cold start, and the autoscaler adds instances, up to four, while their CPU stays above 70%, as during a first build of a large catalog.
On 2 cores e5-base embeds about 5 texts per second and e5-small about 25: a first build of 36,000 objects takes 1.9 to 2.6 hours on one instance of e5-base, less as instances are added, and 24 to 44 minutes with e5-small; one question takes about 35 ms with e5-base.
A chat question asked during a build goes before the build's next pass, so each of its embedding calls waits at most for the pass in progress, which is sized to take under a second with e5-base on 2 cores.
Cloning the environment, and an import of the model from Hugging Face, 1.1 GB for e5-base, take several minutes: say so before it starts.
With any of these models entity resolution joins two spellings by its rules or by the LLM's decision, and never on their embeddings' similarity alone: no threshold was measured for them, and e5-base scores two different customers of one chain 0.97.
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
from model_source import model_for

project = hopsworks.login()
mr, ms = project.get_model_registry(), project.get_model_serving()
env_api, datasets = project.get_environment_api(), project.get_dataset_api()
model, verified = model_for(
    mr, REGISTRY_NAME, repo=REPO, revision=REVISION, version=VERSION, hf_token=os.environ.get("HF_TOKEN") or None,
)
if REVISION and not verified:
    print(model.name, model.version, "REVISION NOT VERIFIED")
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
deployment = ms.get_deployment(NAME)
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

Copy the launchers verbatim, then create and start the app.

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
    description=f"Ontology and text-to-SQL app of the ontology system {SLUG}",
)
app.run(await_serving=True)
app = apps.get_app(SLUG)
print(app.state, app.serving, app.table_prefix, app.table_count)
```

Serving means `/health` answered the readiness probe; a `table_count` above zero means the app created its tables on start.
Then check it through the app proxy: `hops ontology status <slug>` prints the facts and, before ingest and compile, exits 1 with blockers such as no data source configured and the ontology not compiled, which is expected here; an HTTP error is not.
A failed start: `hops app logs <slug>`, fix, `hops app start <slug>`, at most five times.

Record `app: {status: met, name: <slug>, url: /hopsworks-api/pythonapp/<project>/<slug>/, table_prefix: <prefix>}`: the phase's block is the app's.

## ingest

Create the six jobs, each a PYTHON job in `$ENV` with 2 cores, 4096 MB and no GPU, whose default arguments name `ontology.yaml` by its project-relative path:

```python
import hopsworks

SLUG, SYSTEM_DIR, ENV = "<slug>", "<SYSTEM_DIR>", "<ENV>"
project = hopsworks.login()
api = project.get_job_api()
for name, launcher in [("ingest", "ingest"), ("compile", "compile"), ("embed", "embed"), ("reset", "reset"), ("import", "import_model"), ("resolve", "resolve")]:
    job_name = f"{SLUG}-{name}"
    if api.get_job(job_name) is None:
        config = api.get_configuration("PYTHON")
        config["appPath"] = f"/Projects/{project.name}/{SYSTEM_DIR}/jobs/{launcher}.py"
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
hops job run $SLUG-ingest --wait
```

A scheduled run starts as the job's creator, so record each job's creator.
Check the result: the ingest run ends `SUCCEEDED` (else `hops job logs $SLUG-ingest --stdout`), `hops ontology status <slug>` lists the sources' databases with `catalog_present` true, and no `Published the vectors as generation <n>, built for graph generation <m>` line of `hops job logs $SLUG-ingest --stdout` ends with `(behind it)`; one that does means an embedding failed, and `hops job run $SLUG-embed --wait` embeds what it left out.

Record:

```yaml
features:
  pipelines:
    - {name: ingest,  job: {name: <slug>-ingest,  schedule: "0 0 2 * * ?", creator: <username>}}
    - {name: compile, job: {name: <slug>-compile, schedule: "0 0 3 * * ?", creator: <username>}}
    - {name: embed,   job: {name: <slug>-embed}}
    - {name: reset,   job: {name: <slug>-reset}}
    - {name: import,  job: {name: <slug>-import}}
    - {name: resolve, job: {name: <slug>-resolve}}
  writes:
    - {feature_group: "<slug_>_*_entity_alias", version: 1}
    - {feature_group: "<slug_>_*_entity_vectors", version: 1}
ingest: {status: met, tables: <n>}
```

`on_demand` records no `schedule`.

## compile

```bash
hops ontology checkpoint $SLUG          # note the generation: the run publishes the ones after it
hops job run $SLUG-compile --wait
```

When semantic compilation is on, the ingest run starts a compile run itself as it ends: check `hops job history $SLUG-compile` first, and when that run is there, wait for it to finish instead of starting another.
A job started while another of the system's jobs runs (a certification starts `<slug>-resolve`, for example) waits up to 15 minutes for it to end before it fails.
It sends many LLM calls, to both roles as [Which LLM role each step uses](#which-llm-role-each-step-uses) lists: with OpenAI's gpt-5.4-mini for both roles, about a minute for the example's six tables; on one GPU, expect tens of minutes for a few dozen tables.
When `mount_tables` is on, the semantic layer is on and the project has a Trino catalog created from the source (`project.get_trino_catalog_api().get_catalogs()` lists it with `createdFromDataSource`, or under the name `<project>__<source>`, status `SYNCED`), the job then publishes each database as the semantic project `<slug_>_<database>`, its tables bound to the feature groups they are mounted as.
Its metrics are the aggregate SQL attributes and, for each table with a single-column key and a date or time column, a count of its rows; a MySQL source has no query history, so the counts can be all it has until someone writes an aggregate SQL attribute.
The job log lists what the semantic project left out, and why.
Compile also proposes which columns name an entity of a term (a customer's or a supplier's name), and ends by running entity resolution on the columns a person has certified in the app (a term's Entities section, where entities are also merged and split): each such term gets an online feature group `<slug_>_<term>_<key>_entity_alias`, version 1, with every spelling the sources use and the entity it names, and `<slug_>_<term>_<key>_entity_vectors`, version 1, with the embeddings of the spellings that are not personal data; `<slug>-resolve` runs it on its own.
The patterns in `writes` are how `hops factory system delete --assets` finds those groups, which appear only once columns are certified; it deletes a group a pattern matches only when the group's description says `ontology system <slug>; term <term id>` with this system's slug and no other system names the group.
The same delete removes the project's copy of the graph, `Resources/ontology/<slug>`, for a system whose `factory.name` is `ontology`.
Without such a catalog the job says so and publishes no semantic project: tell the user, who can create the catalog from the data source; the build does not create catalogs.
Then check the four exit conditions.
The compile run publishes what it writes as new generations of the graph store; read the accepted one, read-only:

```bash
hops ontology checkpoint $SLUG
G=$(hops ontology checkpoint $SLUG --json | python -c "import json, sys; print(json.load(sys.stdin)['owner_path'])")
# Every eligible table has a Term; a table whose columns are all foreign keys legitimately gets none.
relate --read-only -d $G --json "MATCH (t:Table) WHERE NOT (t)-[:REPRESENTS]->(:Term) AND EXISTS { MATCH (t)-[:CONTAINS]->(c:Column) WHERE NOT (c)-[:FOREIGN_KEY]->(:Column) } RETURN t.name AS table"
relate --read-only -d $G "MATCH (:Table)-[:REPRESENTS]->(term:Term) RETURN count(DISTINCT term) AS terms"
```

An environment whose image has no `relate` CLI (`command -v relate` prints nothing) runs the same queries through the Python package:

```bash
python -c "import relate, sys; print(relate.connect(sys.argv[1], read_only=True).execute(sys.argv[2]).fetchall())" $G "MATCH (:Table)-[:REPRESENTS]->(term:Term) RETURN count(DISTINCT term) AS terms"
```

- **Graph.** `hops ontology checkpoint` prints a `generation` above the one it printed before the run, equal to `head generation`, and a `published at` after the run started.
  The graph and its vectors are never found by listing `relate/graph/` or `relate/vectors/`, which also hold uploads that were never accepted.
- **Terms.** The first query returns no table, and the second counts the Terms.
- **Vectors.** Run `hops job run $SLUG-embed --wait` once: it renders every object of the graph's head, embeds those without a vector of their current text, deletes the vectors of objects that are gone and publishes the vectors store, and fails when an embedding fails.
- **Vectors store.** `hops job logs $SLUG-embed --stdout` says `Published the vectors as generation <n>, built for graph generation <m>`, with `<m>` the `head generation` of `hops ontology checkpoint` and no `(behind it)`.

A condition that fails after one more compile and embed: set `compile` `unmet` with the numbers.
Record `compile: {status: met, terms: <n>, vectors: {generation: <n>, graph_generation: <m>}, tables_without_term: [], graph: {checkpoint: <checkpoint id>, generation: <n>, published_at: <UTC>, path: <owner path>, project_copy: Resources/ontology/<slug>/graph}}`.

## verify

Ask the questions: for `wwi` the five in `$REF/examples/wwi/questions.yaml`, otherwise three drawn from `requirements.description`.

```bash
time hops ontology ask $SLUG "How many orders were placed in March 2025?" --json
```

Each answer prints the answer text, its SQL and its rows (at most 100, with `truncated`).
For `wwi`, compare each with `answer` in `questions.yaml`; its `sql` is the reference query.
Then run `hops ontology status <slug>` (exits 0 when ready) and `hops factory system status <slug>`, fix what fails, and run them again.

Record each question, answer, SQL and time, and set `system.status: built`:

```yaml
verify:
  status: met
  questions:
    - {question: "How many orders were placed in March 2025?", answer: "14", sql: "SELECT ...", seconds: 21.4, matches: true}
  last_run: {when: <UTC>, problems: []}
```

Tell the user where the app is (`hops app url <slug>`, and the system's App view in the Factory), that `hops ontology ask` and the MCP tools ask it from a terminal, and that Observers and Feature store restricted members get the catalog read-only and no chat, since chat runs SQL on the data sources.

## Which LLM role each step uses

`llm` is the strong role and `llm_fast` the cheap one.
A call on `llm_fast` that fails after its retries is made again on `llm`, and a step whose `llm_fast` client cannot be built uses `llm`.

| Step | Where | Role |
| --- | --- | --- |
| Detect the columns that hold personal data | ingest, with `pii_detection` | `llm_fast` |
| A table's term, with its description and synonyms | compile | `llm_fast` |
| Suggest foreign keys | compile | `llm_fast` |
| SQL attributes from a table's columns | compile | `llm` |
| SQL attributes from the query history | compile | `llm` |
| SQL attributes of bridge tables | compile | `llm` |
| Joins between terms (semantic foreign keys) | compile | `llm` |
| Descriptions of columns and of their column attributes | compile | `llm_fast` |
| The columns that name a term's entities | compile | `llm_fast` |
| Suggested questions of a semantic project | compile | `llm` |
| Entity resolution: which spellings name one entity | compile, resolve | `llm` |
| The chat's SQL agent | app | `llm`, or `llm_fast` when no `llm` client can be built |
| Rewrite a follow-up question to stand alone | app | `llm_fast` |
| Charts of an answer | app | `llm_fast` |
| Predictions (KumoRFM), where configured | app | `llm_fast` |
| Entity coverage of a question | app | `llm` |
| Suggest a SQL attribute's description | app | `llm` |
