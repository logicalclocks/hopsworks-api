---
name: hops
description: Use when working with Hopsworks — feature groups, feature views, training datasets, storage connectors, models, deployments, projects, jobs, and datasets. Auto-invoke when the user discusses feature engineering, feature store operations, ML pipelines, model serving, external data sources, Superset, or needs to interact with Hopsworks.
allowed-tools: Bash(hops *)
---

# Hopsworks CLI

You have access to the `hops` CLI to interact with the user's Hopsworks cluster.
Run read-only commands directly and confirm before destructive actions.

## Current Context

Project:
!`hops project info --json 2>/dev/null`

Feature Groups:
!`hops fg list --json 2>/dev/null`

Feature Views:
!`hops fv list --json 2>/dev/null`

Jobs:
!`hops job list --json 2>/dev/null`

## Authentication

```bash
hops setup                 # Browser token flow (first run on a new machine)
hops login --api-key ...   # Scripted fallback (CI, containers)
hops project use <name>    # Switch active project
```

Inside a Hopsworks terminal pod, authentication is automatic via JWT.

## Projects

```bash
hops project list                         # List projects
hops project use <name>                   # Switch active project
hops project info                         # Current project details
hops project costs --window month         # Kubernetes cost of the project (data owners); --project NAME, --json
```

## Platform administration

```bash
hops admin costs --window week            # Cost of every namespace (HOPS_ADMIN, API key with the ADMIN scope)
hops admin costs --by department          # The same, one row per department
```

## Feature Groups

```bash
hops fg list                              # List all feature groups
hops fg info <name> [--version N]         # Show details + schema + tags
hops fg preview <name> [--n 10]           # Preview data rows
hops fg features <name>                   # List features with types
hops fg stats <name> --compute            # Trigger statistics computation
hops fg search <name> --vector "0.1,..."  # KNN similarity search
hops fg keywords <name>                   # List tags (aka keywords)
hops fg add-keyword <name> <kw>           # Attach a keyword
hops fg remove-keyword <name> <kw>        # Remove a keyword
hops fg lineage <name> [--version N]      # Upstream/downstream lineage
hops fg delete <name> --version N --yes                  # Delete
hops fg delete <name> --version N --force                # Delete even if feature views depend on it (leaves them in place)
hops fg delete <name> --version N --delete-feature-views # Delete + also delete dependent feature views
```

`lineage` shows parent feature groups, the storage connector, and the data
source upstream, plus generated feature views and feature groups downstream.

### Create

```bash
hops fg create <name> --primary-key <cols> [flags]
```

Flags:
- `--primary-key <cols>` — comma-separated primary-key columns (required)
- `--features "name:type[:description],..."` — schema (bigint, double, boolean, timestamp, string, `array<float>`); the optional third field is a per-column description
- `--partition-key <cols>` — comma-separated partition columns
- `--online` — enable online storage (Kafka + RonDB + Spark materialization)
- `--event-time <col>` — event-time column for time-travel queries
- `--embedding "col:dim[:metric]"` — vector column, auto-enables online (metrics: cosine, l2, dot_product)
- `--description <text>` — free-form description
- `--version <n>` — explicit version (backend auto-assigns when omitted)

### External Feature Groups

An external feature group reads from a data source in place; Hopsworks stores only its metadata.
Give one source spec:

```bash
# SQL / warehouse sources (Snowflake, BigQuery, Redshift, JDBC, ...)
hops fg create-external <name> --connector <ds> --query "SELECT ... FROM ..." --primary-key <cols>
# Object storage (S3, ADLS, GCS): a file or a prefix
hops fg create-external <name> --connector <ds> --path sales/ --data-format parquet --primary-key <cols>
# MongoDB collection
hops fg create-external <name> --connector <ds> --database <db> --table <collection> --primary-key <cols>
```

- Outside Spark, give the schema with `--features "id:bigint,city:string,..."`.
- `--online` enables the online store; rows then go in with `hops fg insert`, offline data stays in the source.
- `hops fg list` shows every type in its TYPE column (`managed`, `stream`, `external`, `spine`); `--type external` lists only external groups.
- `hops fg info <name>` shows the connector, query or path, and the access state.
- `hops fg test-access <name>` checks that the stored credentials can read the source.
- `hops fg delete` on an external group removes its metadata only; the source table is untouched.

### Insert

```bash
hops fg insert <name> --file data.csv     # Load CSV / JSON
hops fg insert <name> --generate 100      # Synthetic rows from the schema
cat data.json | hops fg insert <name>     # Stdin JSON
```

`--online` skips offline materialization (writes only to Kafka/RonDB).

### Derive

```bash
hops fg derive enriched \
  --base transactions \
  --join "products LEFT product_id=id p_" \
  --join "customers LEFT customer_id" \
  --primary-key order_id
```

Join spec: `"<fg>[:<ver>] <INNER|LEFT|RIGHT|FULL> <on>[=<right_on>] [prefix]"`.

## Feature Views

```bash
hops fv list
hops fv info <name> [--version N]
hops fv create <name> --feature-group <fg> [--join <spec>] [--transform <fn:col>]
hops fv get <name> --entry "id=42,region=eu"       # Online vector lookup
hops fv read <name> [--n 100] [--output data.parquet]
hops fv lineage <name> [--version N]               # Parent FGs + generated models
hops fv delete <name> --version N --yes
```

## Training Datasets

```bash
hops td list <fv> <fv-version>
hops td compute <fv> <fv-version>                   # Materialize
hops td compute <fv> <fv-version> --split "train:0.8,test:0.2"
hops td read <fv> <fv-version> --td-version N [--split train] [--output train.parquet]
hops td lineage <fv> <fv-version> [--td-version N]   # Parent FGs + trained models
hops td delete <fv> <fv-version> [--td-version N] --yes
```

In CSV exports from `fv read` and `td read`, arrays and structs are stored as JSON inside each cell. Nested binary values that contain valid UTF-8 become strings. Other binary values become arrays of byte values, so the bytes `ff 8a` appear as `[255, 138]`.

## Transformations

```bash
hops transformation list
hops transformation create --file scaler.py
hops transformation create --code '@udf(float)
def double_it(value):
    return value * 2'
```

## Models

```bash
hops model list
hops model info <name> [--version N]
hops model register <name> <path> [flags]
hops model download <name> [--version N] [--output dir]
hops model lineage <name> [--version N]   # Upstream feature view + training dataset
hops model delete <name> --version N --yes
```

Register flags:
- `--framework <sklearn|tensorflow|torch|python|llm>` (default: python)
- `--metrics "accuracy=0.95,auc=0.91"`
- `--feature-view <name>` + `--td-version <n>` — provenance + auto schema
- `--input-example <file>` — JSON file with a sample input
- `--description <text>`

## Deployments

```bash
hops deployment list
hops deployment info <name>
hops deployment create <model> [--version N] [--script predict.py]
hops deployment start <name> [--wait 600]
hops deployment stop <name>
hops deployment predict <name> --data '{"instances": [[1,2,3]]}'
hops deployment logs <name> [--component predictor] [--tail 50]
hops deployment lineage <name>                  # Served model + its FV/TD lineage
hops deployment delete <name> --yes
```

**Tips**
- sklearn serving image uses pinned versions — train with `scikit-learn==1.3.2` to match.
- Deployment names must be alphanumeric only.
- Artifact layout at inference time: predictor script at `/mnt/artifacts/`, model at `/mnt/models/`.

## Jobs

```bash
hops job list
hops job info <name>
hops job create <name> --type python --app-path Resources/jobs/x.py [--env <environment>]
hops job run <name> [--wait] [--args "..."]
hops job stop <name>
hops job logs <name> [--execution ID]
hops job history <name>
hops job schedule <name> "0 0 * * * ?"              # Quartz 6-field cron
hops job schedule-info <name>
hops job unschedule <name>
hops job delete <name> --yes
```

## Storage Connectors

```bash
hops datasource list
hops datasource info <name>
hops datasource databases <name>
hops datasource tables <name> --database X
hops datasource preview <name> <table> [--database X]
hops datasource delete <name> --yes
```

### Create

```bash
hops datasource create jdbc <name> --url "jdbc:..." --user u --password p
hops datasource create s3 <name> --bucket b --access-key ... --secret-key ... [--region eu-west-1]
hops datasource create snowflake <name> --url ... --user u --password p \
  --database D --schema S --warehouse W [--role R]
hops datasource create bigquery <name> --parent-project billing-proj --project-id gcp-proj \
  --dataset D --key-path /Projects/<project>/Resources/key.json
```

## Superset

Wraps `project.get_superset_api()`. Use this for dashboards.

```bash
hops superset dataset list
hops superset dataset create --database-id N --table-name T [--schema S] [--sql "SELECT ..."]

hops superset chart list
hops superset chart types [TYPE]               # chart types; one type's config schema
hops superset chart generate --dataset N --type xy --x event_time --y 'SUM(amount)' [--group-by c] [--time-grain P1D] [--name X] [--preview]
hops superset chart generate --dataset N --config @chart.json

hops superset dashboard list
hops superset dashboard create "My Dashboard" [--published]
```

`chart generate` goes through Superset's MCP service, which validates the config against the dataset before it saves the chart.

## Semantic Layer

Wraps `project.get_semantic_layer_api()`: metrics defined in `knowledge:` YAML over feature groups, queried with MetricFlow SQL (`AGG(<metric>)`, `<relationship>.<field>`).
The `hops-semantic` skill covers the definitions and every command; `hops semantic --help` lists them.

```bash
hops semantic list
hops semantic init <name> --from-fg <fg>[:<version>] ... [--path <dir>] [--repo new|<url>]   # scaffold datasets, register, compile
hops semantic create <name> --path <dir> [--mode FOLLOW|PINNED] [--tag NAME=VALUE]
hops semantic show <name>                                   # settings, the build queries use, and whether it is stale
hops semantic compile <name> [--wait]                       # --wait shows the issues and exits 1 on an INVALID or FAILED build
hops semantic test <name> [--metric <table>.<field>] [--no-compile]   # compile, run each metric once on Trino, compile each saved query; exit 1 on any failure
hops semantic metrics <name> [--tag T]                      # TABLE, METRIC (<table>.<field>), LABEL, DATATYPE, TAGS
hops semantic catalog <name> [--table T]                    # every field a query can name: kind, datatype, target
hops semantic search <name> <text> [--type Metric]          # the definitions that match
hops semantic saved-queries <name>
hops semantic sql <name> "SELECT AGG(revenue) FROM orders"  # the compiled Trino SQL; nothing runs
hops semantic query <name> "SELECT customer.country, AGG(revenue) FROM orders GROUP BY 1" [--no-cache]
hops semantic query <name> --saved-query <saved query>
hops semantic dashboard <name> --table <t> --metric <m> [--metric <m2>] [--group-by <f>] [--time-column <c>] [--title T]   # Superset dashboard on your own semantic connection
hops semantic connect <name>                                # catalog, schema, Flight host and port, JDBC URL, ADBC URI
hops semantic export run <name> <saved query> [--wait]      # run an export's job now (Data Owner)
```

## File system (HopsFS)

```bash
hops files list [path]
hops files mkdir /Projects/<proj>/newdir
hops files upload ./file.txt /Projects/<proj>/Resources/
hops files download /Projects/<proj>/Resources/out.log --output ./
hops files remove /Projects/<proj>/stale --yes

# Share a dataset with another project (Data Owner role required in source project)
hops files share Resources/my_dir --target other_project [--permission READ_ONLY|EDITABLE|EDITABLE_BY_OWNERS]
hops files unshare Resources/my_dir --target other_project
```

## Search

```bash
# Project-scoped search across feature groups, feature views, training datasets, features,
# datasets, semantic layer metrics, semantic projects and saved queries, jobs, apps, models, deployments,
# agents and data sources
hops search "transactions"

# Global search across every project the caller can see
hops search "transactions" --global

# Restrict to one entity type: feature_group, feature_view, training_dataset, feature,
# dataset, metric, semantic_project, saved_query, job, app, model, deployment, agent, data_source
hops search "transactions" --type feature_group
hops search "fraud" --type model
hops search "revenue" --type metric   # DETAIL leads with the metric's semantic project
hops search "sales" --type semantic_project   # DETAIL is the semantic project's root path
hops search "revenue" --type saved_query   # DETAIL leads with the saved query's semantic project

# Filter by keyword and/or schematized tag (repeatable)
hops search "transactions" --keyword fraud --keyword production
hops search --tag "ownership:owner=jim" --tag "lifecycle:env=prod"
```

## Free the project's compute

Stop what runs; nothing is deleted and each starts again by its own command.

```bash
hops job stop <name> | hops app stop <name> | hops deployment stop <name>
hops session stop                          # your own terminal
hops workload list                         # owner: every member's Jupyter, terminals, Ray, DAGs
hops workload stop jupyter|terminal|ray|dag <ref>   # a DAG pauses; `hops workload resume dag <id>`
```

## Session (teleport)

Move a coding agent session between this machine and a Hopsworks terminal pod (Claude Code is pre-installed in the pod image). `push` hands the session you are in to the pod, which lands it on its own; `pull` reclaims it; `new` starts a fresh one on the pod; `mirror` streams the live pod terminal to your laptop.

```bash
hops session push [SESSION_ID]     # Hand the current session to the pod (baton hand-off)
hops session push --fork           # Copy instead of hand off (local stays canonical)
hops session new [--prompt "..."]  # Start a fresh session on the pod
hops session pull [SESSION_ID]     # Reclaim a session onto this machine
hops session pull --force          # Steal the baton from a live pod
hops session list [--all]          # Show sessions and where each lives
hops session stop                  # Stop the pod terminal from the CLI
hops session extend [--hours N]    # Give the pod terminal more time (CLI-started ones last 12h)
hops session mirror [--write]      # Attach to the live pod terminal
hops git provider list             # Git provider tokens registered with Hopsworks
hops git provider set --provider github --username <you>   # Register a personal access token (prompted, hidden)
hops git provider login            # Browser login saved as the account's GitHub provider (no delete_repo; gh's own login is untouched)
```

Notes:
1. Push and new wait briefly for the pod's landing ack, then print `Landed on pod`. On a cold start (the push that boots the pod) it may print `Not landed yet`; it still lands via the pod boot shell.
2. The watcher lands a pushed session only once a terminal is open (a tmux session exists). Open the terminal tab first, then run `hops session new`.
3. Sessions stage per working directory (a slug of the cwd). `claude --resume` resolves only from a path that hashes to the same slug, which `pull` prints for you.
4. `push` can sync your git checkout to the pod. It asks once how the pod should authenticate: an existing SSH key, a new passphrase-free key it generates for Hopsworks (`ssh-keygen`, then `gh ssh-key add` when the GitHub CLI is logged in; Linux/macOS/WSL only), or a provider personal access token registered with Hopsworks (the pod clones over HTTPS; the only option for an HTTPS remote). The answer is remembered in `~/.hops.toml`.

## Context and LLM Integration

```bash
hops context              # Markdown summary for LLM ingestion
hops context --json       # Same content as JSON
```

## Global Flags

```
--host <url>              # Override Hopsworks host
--api-key <key>           # Override API key
--project <name>          # Override project
--json                    # Machine-readable output
```

## Working with Hopsworks Efficiently

1. Start with `hops project list` then `hops project use <name>`.
2. Use `hops fg list` and `hops fv list` to discover resources.
3. Use `hops fg info <name>` before writing code that depends on a schema.
4. Use `hops context` for a full snapshot when you are about to plan work.
5. Use `--json` whenever parsing output programmatically.
6. Feature group and feature view names are case-sensitive.
