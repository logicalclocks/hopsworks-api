---
name: hops-data-sources
description: Mount or ingest a table from a supported datasource. Mount tables from a datasource as an external feature group or ingest data into a new feature group using DLTHub. Auto-invoke when user works with external data (Snowflake, BigQuery, Redshift, S3, ADLS, GCS, JDBC, SQL, Databricks Unity Catalog, Postgres, MySQL, Oracle, ClickHouse, Teradata, SQL Server, SAP, MongoDB, Elasticsearch, another Hopsworks cluster, CRM, REST APIs, Gmail, Outlook, Confluence) or copies files from SharePoint, S3, GCS, ADLS, an SFTP server or a Google Drive folder into a dataset. For searching copied emails use hops-email-search; for searching copied Confluence pages use hops-confluence-search; for searching copied files use hops-files-search.
---

Prefer the `hops` CLI for mounting or ingesting external tables from a datasource. Use the `hopsworks` Python SDK if the CLI is unsuccessful.

A secret option of `hops datasource create` (`--password`, `--api-key`, ...) takes the value itself, `-` to read it from stdin, or `account:NAME` to read your account variable `NAME`. Use `account:NAME` for a credential the user saved in their account (the Factory's forms do): the value goes to the data source without a shell, a file or a printout, and never through `$(...)` around a command that also prints, such as `hopsworks.login()`.

Never ask the user for a password, token or key in the conversation, in a message or with AskUserQuestion (`ask_user` in GitHub Copilot): whatever is typed there reaches the model. In the Factory's chat, end your reply with a `hops-secret` block instead. It is a form: the secret as a hidden field, the plain settings that go with it (`fields`, never a secret) and, for a data source, a `test` command the form's Test button runs:

```hops-secret
{"name": "CRM_PASSWORD", "label": "CRM password", "description": "Password of the hopsworks_reader user",
 "fields": [{"name": "host", "label": "Host"}, {"name": "port", "label": "Port", "default": "5432"},
            {"name": "database", "label": "Database"}, {"name": "user", "label": "User"}],
 "test": "hops datasource create sql crm --database-type POSTGRESQL --host {{host}} --port {{port}} --database {{database}} --user {{user}} --password account:CRM_PASSWORD --test"}
```

`name` is in capitals, digits and underscores. `test` is a `hops datasource create ... --test` command, which checks the connection and creates nothing; `{{field}}` stands for a field's value. The chat saves the secret as the user's private account variable `name`, and replies with the settings and the secret's name, never its value. Then create the data source with the same command without `--test`. Outside the chat, ask the user to add the account variable in their account settings and tell you its name.

Mounting and ingesting both build a feature pipeline's input side: an external feature group leaves data in the source (no copy, no copy-time MITs); a DLTHub ingest copies the source into a managed feature group. Mounting is the lower-cost path when the source already holds the data you want, since reuse beats rebuilding a pipeline.

## Contract
- **Input:** a configured connector + a table from it.
- **Output:** an external feature group (mounted in place), or a managed feature group ingested via DLTHub.
- **Pre-condition:** a connector exists. Create one with `hops datasource create <type>` (see below), or in the UI.
- **Pick mount vs ingest:** mounting serves the offline store only. To load the online store or a vector index, ingest (an ETL path) instead.

## Smoke-test: what connectors exist

```bash
hops datasource list                 # configured connectors
hops datasource info <connector>     # detail for one
```

## Infer metadata (platform intelligence)

Use platform intelligence to (1) select the primary key and event_time columns and (2) write column descriptions for the mounted/ingested feature group. It returns, per column, a suggested snake_case feature name, an offline data type, and a one-line description, plus a suggested primary key and event-time column.

```bash
hops datasource infer-metadata <connector-name> <table> [--database <db>]
```

If platform intelligence is not available to the project, the command exits with the reason: the cluster does not publish the LLM Gateway, the project has no default model it can call, or the gateway does not admit your role.
Ask the cluster admin to change what the error names rather than guessing the metadata by hand.
To find out first without calling the model, `hops datasource platform-intelligence` prints `enabled` or `disabled`.

Programmatic equivalent: `data_source.infer_metadata()` on a `DataSource` returned by `data_source.get_tables()`; it raises `hopsworks.client.exceptions.PlatformIntelligenceException` (with `.reason` of `NOT_CONFIGURED` or `INFERENCE_FAILED`) on the same failure modes.

## Preview source schema and data (CRM / Google Sheets / REST)

Non-SQL sources (CRM, Google Sheets, REST) have no catalog to read the schema from, so Hopsworks samples the source with a server-side schema-fetch job and infers it.
`StorageConnector.get_data(data_source)` fetches one resource and starts one job per call.
`StorageConnector.get_data_batch(data_sources)` fetches several resources with ONE job that processes them sequentially in a single container — prefer it whenever you preview more than one resource.

```python
sc = fs.get_data_source("my_crm_connector").storage_connector
tables = sc.get_tables()                  # CRM: the connector's supported resources

by_name = sc.get_data_batch(tables[:3])   # N resources, ONE schema-fetch job
by_name["contacts"].features              # inferred schema of one resource
by_name["contacts"].preview               # sampled rows

data = sc.get_data(tables[0])             # single resource fallback
```

Both calls block until the fetch finishes and raise `hopsworks.client.exceptions.DataSourceException` with the job logs when it fails; `get_data_batch` reports every failed resource in one exception.
`get_data` raises the same exception for SQL sources, where the read is served inline rather than by a job: a refused read is answered with HTTP 200 and the source's own message, so the exception carries that message.
`DataSourceException` is a subclass of `FeatureStoreException`, so an `except FeatureStoreException` around `fg.save()` catches a failed schema fetch during schema inference.
Results are cached server-side per resource — pass `use_cached=False` to force a refetch.
For REST connectors there is no `get_tables()`; build each entry yourself with `DataSource(table="issues", rest_endpoint=RestEndpointConfig(relative_url="v1/issues"))` so every endpoint carries its own request config.

## Mount a table as an external feature group

An external feature group leaves data in the source and queries it through the connector, no copy into Hopsworks. It is offline-only: reads serve training and batch inference. Set an `event_time` column so the feature store can read point-in-time correct snapshots and so polling can read a `start_time`/`end_time` range for backfill or incremental runs.

```python
import hopsworks

project = hopsworks.login()
fs = project.get_feature_store()

ds = fs.get_data_source("my_connector")          # the configured connector
table = ds.get_tables(database="my_db")[0]        # pick a table
meta = table.infer_metadata()                     # PK / event_time / descriptions

ext_fg = fs.create_external_feature_group(
    name="customers_external",
    version=1,
    data_source=table,                            # the source table
    primary_key=meta.primary_key,
    event_time=meta.event_time,
    online_enabled=False,
)
ext_fg.save()
```

## Create a connector

Connectors are not UI-only.
`hops datasource create <type>` exists for every type the UI offers and sends the backend type discriminator for you.
`hops datasource create <type> --help` lists the options; the ones the backend always requires are marked `[required]`, and the rules between options (which credentials an auth type needs, Oracle's host or wallet) are checked before anything is sent.
An option that does not belong to the selected mode is refused, not silently stored.

**Never put a secret on the command line.**
Passwords, keys and tokens written as arguments end up in tool transcripts, process listings and shell history.
Every secret option takes `-` to read the value from stdin, so feed it from a file the user already has (`--password - < /path/to/secret`), or export `HOPSWORKS_DS_<CONNECTOR>_<OPTION>` beforehand, outside the transcript (`HOPSWORKS_DS_SQL_PASSWORD`, `HOPSWORKS_DS_REST_API_KEY`, `HOPSWORKS_DS_UNITY_CATALOG_CLIENT_SECRET`); the variables are scoped to one connector type, and `--help` names them.
Only one option per command can read stdin, so a connector with several secrets takes the rest from its variables.
A required secret that is neither given nor exported is asked for without echo when a person is at the terminal, and is an error otherwise.

```bash
hops datasource create jdbc <name> --url "jdbc:postgresql://host:5432/db" --user U --password - < pw.txt
hops datasource create sql <name> --database-type POSTGRESQL --host H --port 5432 --database D --user U --password - < pw.txt
hops datasource create sql <name> --database-type ORACLE --wallet-path /Projects/<project>/Resources/wallet --port 1522 --database TNS_ALIAS --user U --password - < pw.txt   # HOPSWORKS_DS_SQL_WALLET_PASSWORD for the wallet
hops datasource create sql <name> --database-type CLICKHOUSE --host H --port 8123 --database D --user U --password - < pw.txt   # --argument ssl=true for HTTPS (8443)
hops datasource create sql <name> --database-type TERADATA --host H --port 1025 --database D --user U --password - < pw.txt   # --argument logmech=LDAP for LDAP logon; a Trino catalog needs the Teradata plugin in the cluster's Trino image and `teradata` in the trino_connectors variable
hops datasource create sql <name> --database-type SQLSERVER --host H --port 1433 --database D --user U --password - < pw.txt   # tables are database.schema.table, so pick the schema (often dbo) as the group; --argument trustServerCertificate=true for a self-signed server certificate (Spark, Trino)
hops datasource create s3 <name> --bucket my-bucket --access-key AK --secret-key - --region eu-north-1 < secret_key.txt
hops datasource create s3 <name> --bucket my-bucket --access-key AK --secret-key - --endpoint https://s3.example.com:9021 --path-style-access < secret_key.txt   # S3-compatible store (MinIO, Dell ECS, Ceph); needs keys, no IAM roles; region defaults to us-east-1
hops datasource create gcs <name> --bucket my-bucket --key-path /Projects/<project>/Resources/key.json
hops datasource create adls <name> --account-name A --generation 2 --container-name C --directory-id T --application-id APP --service-credential - < credential.txt
hops datasource create hopsfs <name> --dataset Resources
hops datasource create snowflake <name> --url https://acct.snowflakecomputing.com --user U --database D --schema S --warehouse W --password - < pw.txt
hops datasource create bigquery <name> --parent-project billed-proj --project-id proj --dataset ds --key-path /Projects/<project>/Resources/key.json
hops datasource create redshift <name> --cluster-identifier C --endpoint E --database D --port 5439 --user U --password - < pw.txt
hops datasource create glue <name> --database D --region eu-north-1 --iam-role arn:aws:iam::123456789012:role/R
hops datasource create unity-catalog <name> --workspace-url https://dbc-xxx.cloud.databricks.com --access-token - < token.txt
hops datasource create unity-catalog <name> --workspace-url https://dbc-xxx.cloud.databricks.com --auth-method OAUTH_M2M --oauth-endpoint WORKSPACE --client-id C --client-secret - < client_secret.txt
hops datasource create sap-hana <name> --host H --user U --password - < pw.txt
hops datasource create mongodb <name> --connection-string mongodb+srv://cluster.mongodb.net --database D --user U --password - < pw.txt
hops datasource create kafka <name> --bootstrap-servers broker:9092 --security-protocol PLAINTEXT --external
hops datasource create opensearch <name> --host H --port 9200 --user U --password - < pw.txt
hops datasource create elasticsearch <name> --host H --user U --password - < pw.txt   # port 9200, https; --auth-type API_KEY --api-key - < key.txt for an API key
hops datasource create hopsworks <name> --host H --project REMOTE_PROJECT --api-key - < key.txt   # a project on another Hopsworks cluster; port 443; the API key needs the PROJECT and FEATURESTORE scopes there; --no-tls-verify for a self-signed certificate
hops datasource create sharepoint <name> --tenant-id T --client-id C --client-secret - --site-url https://contoso.sharepoint.com/sites/Finance < client_secret.txt   # --cloud US_GOV|CHINA; --site-id for a Sites.Selected app
hops datasource create google-sheets <name> --spreadsheet-id ID --key-path /Projects/<project>/Resources/key.json
hops datasource create rest <name> --base-url https://api.example.com --auth-type API_KEY --api-key - < api_key.txt
hops datasource create crm <name> --crm-type HUBSPOT --api-key - < api_key.txt
hops datasource create sftp <name> --host sftp.example.com --port 22 --username U --path /outgoing --password - < pw.txt   # or --private-key-file ~/.ssh/id_ed25519 [--passphrase -]; files only, see "Copy files"
hops datasource create google-drive <name> --key-file ./drive-sa.json --folder-id 1AbC...   # uploads the key to Resources/datasources/<name>/; --key-path for a key already in the project; files only
hops datasource delete <name> --yes
```

Files a connector points at (`--key-path`, truststores, keystores, wallets) are HopsFS paths and must be absolute: `/Projects/<project>/Resources/key.json`, not `Resources/key.json`. Upload the file first.

`--argument key=value` (and Kafka's or MongoDB's `--option`) carries plain connector settings only. Those values are stored and returned in clear text, so a key that looks like a credential (`sasl.jaas.config`, anything containing `password`, `secret`, `token`) is refused; there is no safe way to pass Kafka SASL credentials through the CLI until the backend keeps them in the secret store.

**Confirm before deleting.** `hops datasource delete` removes the storage connector and every feature group on it irreversibly; confirm the exact name with the user, and never delete one that feature groups still read from unless they asked.
`--keep-data` (Hopsworks 5.3+) keeps the offline data of its feature groups on an S3, GCS or Glue data source.

## Keep the table in Glue and the files on S3 or GCS

A Glue data source can be the catalog of a feature group whose files are on an S3 or GCS data source: `DataSource(storage_connector=<S3 or GCS>, catalog=<Glue>, ...)`.
`fg.update_catalog(<Glue>)` moves an existing feature group there and keeps its data and history; it cannot be undone.
Both need Hopsworks 5.3+ and Python; read [references/glue-catalog.md](references/glue-catalog.md) first.

## Tag a data source

Schematized tags classify a data source (owner, source system, sensitivity) and make it findable in search.
A tag that an admin made mandatory for data sources must be passed when the data source is created.
`hops datasource create` cannot attach tags, so it fails while a tag is mandatory; create the data source from Python with `sc.save(tags=[...])` or `fs.create_data_source(sc, tags=[...])` instead.
The SDK calls, mandatory tags and search are in [references/tags.md](references/tags.md).

## Provided credentials (Oracle)

A data source has a credentials mode.
`SHARED` (the default) stores one username and password on the data source and every member reads with them.
`PROVIDED` stores only host, port and service name; each member adds their own credentials, which live in that member's account and are used whenever that member reads through the data source or an external feature group mounted from it.
Only Oracle supports `PROVIDED` today, and the mode cannot be changed after creation.

```bash
hops datasource create sql oracle_sales --database-type ORACLE --credentials-mode provided --host H --port 1522 --database SVC   # no --user, no --password
hops datasource credentials set oracle_sales --user SCOTT --password - < pw.txt     # validates, then saves to your account
HOPSWORKS_DS_CREDENTIALS_WALLET_PASSWORD=... hops datasource credentials set oracle_sales --user SCOTT --password - --wallet ./Wallet_db.zip < pw.txt   # only one secret per call can come from stdin
hops datasource credentials set oracle_sales --password - < new_pw.txt            # rotate the password; the bound username and wallet stay
hops datasource credentials show oracle_sales                                       # status and the names of your secret and env var, never values
hops datasource list                                                                 # CREDENTIALS column: shared, provided: yours set, provided: missing
hops fg list                                                                         # ACCESS column per mounted table: ok, no_credentials, invalid_credentials, no_access, error
hops fg test-access sales_external                                                   # re-check your access to one mounted table now
```

Reading a `PROVIDED` data source before adding your credentials fails with a message naming `set_credentials`; run `hops datasource credentials set` first.
A Data owner who creates a `PROVIDED` data source must add their own credentials before `hops datasource tables` or mounting a feature group, since both run as the caller.
A mounted table a member cannot read shows `no_access` in `hops fg list`; their database account lacks a grant the Data owner's has.
Fetching a `PROVIDED` data source never returns credential values, only the names of your secrets and env var; the SDK reads the values from your account when it connects.
Inside Hopsworks runtimes your credentials are also available as `HOPS_DS_<NAME>_USER`, `HOPS_DS_<NAME>_PASSWORD`, `HOPS_DS_<NAME>_WALLET_PATH` and `HOPS_DS_<NAME>_WALLET_PASSWORD`, with `HOPS_DS_<NAME>_CONNECTOR_ID` naming the data source they belong to.
A Trino catalog on a `PROVIDED` data source is private to the member who creates it (`_<username>__<name>`), so each member creates their own with `sc.create_trino_catalog()`.
It reads the data source with the owner's own login from every Trino client, Superset included.
SDK equivalents, the naming rules and the access states are in [references/provided-credentials.md](references/provided-credentials.md).

## Ingest into a new feature group with DLTHub

DLTHub copies a source into a managed feature group for the cases mounting cannot serve: loading the online store or a vector index, or pulling from an API/SaaS/REST endpoint. Ingestion runs server-side in the `dlthub-ingestion-pipeline` environment, driven by a `SinkJobConfiguration` attached to a sink-enabled feature group. It is configuration plus a server job, not an in-process `dlt` call.

The per-feature-group `sink_job` shown here is for ingesting a **single** table. When ingesting more than one table from the same connector, default to one multi-table job for all of them — see [Ingest many tables with one job](#ingest-many-tables-with-one-job) — instead of looping this pattern.

A SQL source (the SQL databases, Snowflake, Redshift, BigQuery and SAP HANA) is ingested from a table or from a SQL query, never both.
For a table, give the feature group a `DataSource` with its `database` and `table`, such as one from `get_tables()`.
For a query, give it `DataSource(storage_connector=..., query="SELECT ...")` with no `table`: the job runs the query against the connector's database, so a filter or a join can be ingested without a view.
A `DataSource` with both a `table` and a `query` is rejected with HTTP 400 and error code 270136; a cluster older than Hopsworks 5.3 rejects a query with no `table` with the same code.
The query must be a single `SELECT` or `WITH` statement; anything else is rejected with the same code.
An incremental load of a query filters its cursor column over the query's result, so the query must return that column; full loads run the query as written, while incremental loads wrap it in a derived table, where SQL Server and Teradata reject an `ORDER BY` and SQL Server rejects a `WITH` clause.

```python
import hopsworks
from hopsworks.core import SinkJobConfiguration
from hopsworks.core.rest_endpoint import RestEndpointConfig

project = hopsworks.login()
fs = project.get_feature_store()

fg = fs.create_feature_group(
    name="events",
    version=1,
    primary_key=["id"],
    data_source=fs.get_data_source("my_connector"),   # the source to pull from
    sink_enabled=True,                                 # provision a sink job
    sink_job_conf=SinkJobConfiguration(
        write_mode="APPEND",
        # REST sources: describe the endpoint to pull.
        endpoint_config=RestEndpointConfig(relative_url="v1/events", query_params={"limit": 1000}),
        # Optional custom transform: a SCRIPT PATH in HopsFS, not a local import.
        transform_script_path="Resources/ingest/transform.py",
    ),
)
fg.save()

# size the job's worker from the backend estimate before the first run (see "Size resources before ingesting")
# pass the knobs the job runs with: the transform script adds to the estimate
est = fs.get_data_source("my_connector").estimate_ingestion_resources(
    fg, write_mode="APPEND", transform_script_path="Resources/ingest/transform.py"
)
# merge into the existing resources: assigning a fresh dict resets gpus, shmSize and diskGb
fg.sink_job.config["resourceConfig"] = {
    **(fg.sink_job.config.get("resourceConfig") or {}),
    "memory": est["recommendedMemoryMb"],
    "cores": est["recommendedCpuCores"],
}
fg.sink_job.save()

fg.sink_job.run()   # runs the ingestion job server-side (see hops-job to monitor)
```

The custom transform is a Python file uploaded to HopsFS and executed inside the ingestion environment, where `dlt` is installed. Write it as a script and point at it with `transform_script_path`; do not import `dlt` in your interactive session.

```python
# Resources/ingest/transform.py: runs in dlthub-ingestion-pipeline, not locally.
import pandas as pd
from dlt.destinations.impl.hopsworks_fg import HopsIngestionTransformer

class MyTransformer(HopsIngestionTransformer):
    def transform(self, df: pd.DataFrame, context: dict) -> pd.DataFrame:
        return df  # model-independent only; do encoding/scaling in a feature view
```

`from dlt.destinations...` resolves only in that server environment. Importing it in the interactive venv raises `ModuleNotFoundError`, which is why the transform is referenced by path, never imported into your session.

### Tag the ingested table as bronze

A table ingested raw is a bronze table of an analytics layer; tag it so the Factory offers it as a source for a silver layer (**hops-analytics**).
The UI's ingestion review has a "Tag as a bronze table" checkbox, off by default; from code, tag each feature group after it is created:

```python
fg.add_tag("analytics_table", {"layer": "bronze", "lifecycle": "dev"})
```

## Ingest many tables with one job

**This is the default whenever more than one table is ingested from the same connector.** The per-feature-group `sink_job` above creates one ingestion job per feature group — use it only for a single table. To copy several source tables under a **single** job — one worker pod per table, at most `table_parallelism` at a time — create the ingestion job first and pass it in as each feature group is created. Only fall back to a loop of per-FG sink jobs when the tables come from different connectors or genuinely need independent schedules.

Create the empty job with `data_source.new_ingestion_job(name)`, then pass it as `sink_job=` to each feature group. A new feature group is registered as a target by its `.save()`, and one that exists already when `get_or_create_feature_group` returns it, both **locally**; nothing is created on the server until you call the job's `.save()`, so a failed or partial set of feature groups never leaves a half-built job behind. It is one job to schedule, run, and monitor instead of N.

```python
import hopsworks
from hopsworks.core import SinkJobConfiguration

project = hopsworks.login()
fs = project.get_feature_store()

ds = fs.get_data_source("my_connector")   # the source all targets pull from

# 1. create the ingestion job first
job = ds.new_ingestion_job(
    name="crm_nightly_ingest",
    table_parallelism=2,                  # tables copied concurrently: 1 up to the number of targets
    write_mode="APPEND",                  # job-level default for every target
)

# 2. pass it in as each feature group is created
accounts = fs.get_or_create_feature_group(
    "accounts", version=1, data_source=ds,
    sink_enabled=True, sink_job=job,
)                                         # an existing "accounts" is registered as a target here
contacts = fs.get_or_create_feature_group(
    "contacts", version=1, data_source=ds,
    sink_enabled=True, sink_job=job,
    sink_job_conf=SinkJobConfiguration(write_mode="MERGE"),   # override this table only
)
for fg in (accounts, contacts):
    if fg.id is None:                     # a new one is created, and registered, by save();
        fg.save()                         # saving one that exists is refused, so a rerun skips it

# 3. size each table's worker from the backend estimate (see "Size resources before ingesting")
for fg in (accounts, contacts):
    est = ds.estimate_ingestion_resources(fg, write_mode="MERGE" if fg.name == "contacts" else "APPEND")
    job.set_resource_config(fg, resource_config={"memory": est["recommendedMemoryMb"], "cores": est["recommendedCpuCores"]})

# 4. create the job with all its targets, then run it
job.save()   # ONE atomic create with both feature groups as targets
job.run()    # runs the multi-table job server-side (see hops-job to monitor)
```

A feature group's own `sink_job_conf` supplies that target's overrides: the settings the config was created with or assigned, whatever their value, so `SinkJobConfiguration(write_mode="APPEND")` appends under a job created with `write_mode="MERGE"`, and a feature group with a bare config (or none) inherits the job-level defaults. Each target's column mappings are generated automatically from its feature group's schema — where the SDK sanitized a source column name (e.g. `"Total Amount"` -> `total_amount`), the mapping back to the original source column is added for you, just like a single-table sink job. For REST sources, the endpoint from the feature group's data source is carried onto its target automatically. Attach a schedule with `schedule_config=` on `new_ingestion_job` to run the whole set on a cadence.

Passing `sink_job=` to `get_or_create_feature_group` registers the feature group whether it is newly created or already exists, so re-running the same script rebuilds the full job. To add a feature group object you already hold (not via `get_or_create`), call `job.add_target(fg)` before `job.save()`. `add_target` does not read the feature group's own `sink_job_conf`: give the table's settings as keywords, so `job.add_target(fg, write_mode="APPEND")` appends that table under a job that merges, as `sink_job_conf=SinkJobConfiguration(write_mode="APPEND")` does through `sink_job=`.

### Control and monitor individual tables

A multi-table job runs one worker pod per table, and you can act on a single table by its index in the target list (the order you added them):

```python
execution = job.run()          # or job.job.get_executions()[0] for a running one

# Stream one table's live pod log (progress while it is still running), rather
# than the whole job's archived stdout/stderr from execution.download_logs().
podlog = execution.get_pod_logs(table_index=1, lines=200)
print(podlog.status, podlog.log)   # status: AVAILABLE / WAITING_FOR_POD / ...

execution.stop_table(1)        # stop just that table; the others keep running
execution.stop()               # stop the whole execution
```

To exclude a table from *future* runs (rather than stopping the current one), disable it on the job and re-run:

```python
job.set_table_enabled(fs.get_feature_group("contacts", 1), enabled=False)
job.run()                      # "contacts" is skipped; its config and mappings are kept
```

`set_table_enabled` works on a job object you hold; it re-saves the job when it has already been created. `enabled=False` at creation time (via a target or `sink_job_conf`) does the same up front.

### Size resources before ingesting

**Always** size an ingestion job's workers with `data_source.estimate_ingestion_resources` before its first run; never guess memory and CPU, and never leave the defaults unchecked. The backend derives a recommendation from the target feature group's schema and the runtime knobs you pass, so pass the same `write_mode`, `loading_strategy`, `transform_script_path`, batch sizes and worker counts the job will run with (a bigger batch or more workers raises the estimate). Leave `batch_size` and `sql_source_fetch_chunk_size` out unless you set them on the job too: the backend then applies the same per-source defaults as the job. `batch_size` is 800 rows for REST, CRM and Google Sheets sources, which the job writes while it pages the source, and 100000 for the others. `sql_source_fetch_chunk_size` applies to SQL sources only (default 50000); other sources are read page by page and ignore it. The estimate never recommends less than 2048 MB, and the backend refuses to save a job or a table with a lower `memory`: the worker needs that much to start and log in to Hopsworks, however small the batches are.

The estimate needs the feature group to exist, so call it after the feature group's `save()` and before the job runs:

```python
est = ds.estimate_ingestion_resources(
    fs.get_feature_group("contacts", 1),
    write_mode="MERGE",
)
print(est["recommendedMemoryMb"], est["recommendedCpuCores"], est["confidence"])
resources = {"memory": est["recommendedMemoryMb"], "cores": est["recommendedCpuCores"]}

# multi-table job: set it on the table's target, which keeps the target's column mappings and overrides
job.set_resource_config(fs.get_feature_group("contacts", 1), resource_config=resources)

# single-table sink job: merge it into the job's resources, keeping gpus, shmSize and diskGb
fg.sink_job.config["resourceConfig"] = {**(fg.sink_job.config.get("resourceConfig") or {}), **resources}
fg.sink_job.save()
```

Do not re-add a table with `job.add_target(fg, resource_config=...)` to set its resources: that replaces the target, dropping the column mappings and overrides it got from `sink_job=`. The returned dict also carries `peakStage`, `reasons`, and `warnings` explaining the recommendation; tell the user about any warning. Pass `configured_memory_mb`/`configured_cpu_cores` to have the estimate compare against resources you already plan to give the job.

## Ingest from Google Sheets

Google Sheets is an independent top-level connector (type `GOOGLE_SHEETS`) authenticated by a GCP service-account JSON keyfile.
Ingestion uses DLTHub under the hood; the sheet tab name maps to `range_names` and the spreadsheet ID maps to `spreadsheet_url_or_id` in the dlt config.

**Prerequisites**

1. Upload the service-account JSON keyfile to HopsFS (e.g. `Resources/gsheets-key.json`).
2. Share the spreadsheet with the service account email (`... @<project>.iam.gserviceaccount.com`) and enable the Google Sheets API in your GCP project.

**Create the connector (UI or SDK)**

In the UI: Storage Connectors → New → Google Sheets.
Fill in the keyfile path.
The spreadsheet ID is optional at connector level — you can leave it blank and provide it per feature group instead.

```python
# The connector only needs to be created once.
connector = fs.get_data_source("my_google_sheets_connector").storage_connector
```

**Ingest a sheet into a feature group**

Provide the sheet tab name via `DataSource.table`.
If the spreadsheet ID was not set on the connector, pass it via `DataSource.spreadsheet_id`.

```python
import hopsworks
from hsfs.core.data_source import DataSource

project = hopsworks.login()
fs = project.get_feature_store()

connector = fs.get_data_source("my_google_sheets_connector").storage_connector

fg = fs.create_feature_group(
    name="budget_actuals",
    version=1,
    primary_key=["id"],
    data_source=DataSource(
        storage_connector=connector,
        table="Q1 Actuals",           # sheet tab name (required)
        spreadsheet_id="1BxiMVs…",   # omit if already set on the connector
    ),
    sink_enabled=True,
)
fg.save()

fg.sink_job.run()   # copies the sheet into the managed feature group
```

**Multiple sheet tabs → multiple feature groups**

Each feature group targets one sheet tab. Reuse the same connector and vary `table` (and `spreadsheet_id` if the tabs live in different spreadsheets). As with any multi-table ingest, default to ONE multi-table job for all tabs (see [Ingest many tables with one job](#ingest-many-tables-with-one-job)) rather than one sink job per tab:

```python
ds = fs.get_data_source("my_google_sheets_connector")

job = ds.new_ingestion_job(name="gsheets_ingest", table_parallelism=2)

for tab, fg_name in [("Users", "gs_users"), ("Orders", "gs_orders")]:
    fg = fs.get_or_create_feature_group(
        name=fg_name,
        version=1,
        primary_key=["id"],
        data_source=DataSource(storage_connector=connector, table=tab),
        sink_enabled=True,
        sink_job=job,
    )                       # local: an existing feature group is registered as a target here
    if fg.id is None:
        fg.save()           # a new one is created, and registered, by save()
    est = ds.estimate_ingestion_resources(fg)   # size the tab's worker before the first run
    job.set_resource_config(fg, resource_config={"memory": est["recommendedMemoryMb"], "cores": est["recommendedCpuCores"]})

job.save()   # ONE atomic create with every tab as a target
job.run()    # one job copies all tabs, one worker pod per tab
```

## Mount an Elasticsearch index

Elasticsearch has no databases: `get_tables()` lists every open index, alias and data stream, hidden and system ones excluded.
Fields become features named by their lowercased path with dots as underscores, so `user.name` is `user_name` and `@timestamp` is `timestamp`; two paths that collide are refused.
Object fields are flattened, while `nested`, `geo_*` and other structured fields arrive as JSON strings.
A field holding arrays becomes `array<...>` when the preview sees a list; a list arriving later in a column the feature group declares scalar fails the read and names the document, so recreate the feature group with the array type.

```python
ds = fs.get_data_source("my_elasticsearch")
index = [t for t in ds.get_tables() if t.table == "events"][0]
ext_fg = fs.create_external_feature_group(
    name="events", version=1, data_source=index, primary_key=["event_id"], event_time="timestamp"
)
ext_fg.save()
df = ext_fg.read()   # Python engine: via the Hopsworks Query Service
```

Set `data_source.query` to a query DSL document (a bare clause or `{"query": ...}`) to mount a subset of the index named by `data_source.table`.
Filters on the feature group are pushed down as an Elasticsearch bool query.
`ds.storage_connector.read("events")` and external feature group reads on the Spark engine need the `elasticsearch-spark-40_2.13` jar on the Spark classpath, and array fields listed in the `es.read.field.as.array.include` argument.
On Spark, `verify=False` accepts only a single self-signed certificate; a cluster whose certificate chains to a private CA needs a truststore.
`ds.storage_connector.connector_options()` returns keyword arguments for the official `elasticsearch` client, which is not a Hopsworks dependency.

## Mount a feature group from another Hopsworks cluster

A `hopsworks` data source reads a project on another Hopsworks cluster.
Its databases are the feature stores the remote project can read, its own `<project>_featurestore` and the ones shared with it, and its tables are their feature groups, named `<name>_<version>`.
External feature groups are read through the remote cluster's Hopsworks Query Service, and DLTHub ingestion copies one into a local feature group.

```python
ds = fs.get_data_source("my_remote_cluster")
table = [t for t in ds.get_tables("sales_featurestore") if t.table == "transactions_1"][0]
ext_fg = fs.create_external_feature_group(
    name="remote_transactions", version=1, data_source=table, primary_key=["id"]
)
ext_fg.save()
df = ext_fg.read()   # Python engine: via the remote Hopsworks Query Service
```

The remote cluster must have its Hopsworks Query Service reachable from this one, through its `feature_query` load balancer.
There is no SQL query and no Trino catalog for this data source type.

## Copy or sync SharePoint folders into a dataset

A SharePoint data source has no tables: it copies a folder of a document library into a new top-level dataset of the project, once or on a cron schedule.
With `index_files` a sync also keeps a Delta feature group with one row per file in the dataset; search it with **hops-files-search**.
Each sync is an ordinary Python job, `sharepoint_<connector>_<dataset>`, running the script `DataSources/<connector>/sharepoint_sync.py` that data owners can edit; `reset_script()` restores the template.
Creating, running and changing syncs needs the Data Owner role; members read the dataset and the audit log.
With mirror deletions (the default for a schedule) the dataset equals the folder after each run; files edited or deleted in Hopsworks are restored, and data never flows back to SharePoint.

### Set up SharePoint access first

Hopsworks reads SharePoint as a Microsoft Entra ID application (client credentials, no user sign-in), so a tenant administrator prepares:

- An app registration (single tenant, no redirect URI); note its **tenant id** and **client id**.
- A Microsoft Graph **application** permission with admin consent: `Sites.Read.All`, or `Sites.Selected` plus a read grant on the site (`POST /sites/{site-id}/permissions`).
- A client secret: copy its **Value**, not the Secret ID (`AADSTS7000215` means the wrong one was used).
- A SharePoint Online license on the tenant and the site URL, e.g. `https://contoso.sharepoint.com/sites/Finance`.
- Outbound HTTPS from the cluster to `login.microsoftonline.com`, `graph.microsoft.com` and `<tenant>.sharepoint.com` (other hosts for `US_GOV` and `CHINA`).

Check the credentials before creating anything with `hops datasource create sharepoint ... --test`, which lists the site's libraries or exits 1.
Step-by-step registration, the `Sites.Selected` grant commands and a troubleshooting table by error code are in [references/sharepoint-setup.md](references/sharepoint-setup.md).

```python
from hsfs.storage_connector import SharePointConnector

sc = fs.create_data_source(SharePointConnector(
    id=None, name="finance_sharepoint", featurestore_id=fs.id,
    tenant_id="...", client_id="...", client_secret="...",
    site_url="https://contoso.sharepoint.com/sites/Finance",
    cloud="GLOBAL",                     # default; GLOBAL | US_GOV | CHINA
)).storage_connector
sc.list_drives()                        # [{"id": "b!...", "name": "Documents", "web_url": ...}, ...]
sc.list_folders(drive_id="b!...", path="Reports/2026")

copy = sc.copy_folder(drive_id="b!...", folder_path="Reports/2026", dataset_name="reports_2026")
# = create_sync(..., schedule=None, mirror_deletions=False, run_now=True)

sync = sc.create_sync(
    drive_id="b!...",
    folder_path="Reports/2026",         # "" for the library root
    dataset_name="sharepoint",          # default; must not exist
    schedule="0 0 * ? * *",             # Quartz cron in UTC, seconds first (hourly); None = copy once
    include=["*.pdf", "*.xlsx"],
    exclude=["drafts/**"],
    max_file_size_mb=1024,
    mirror_deletions=True,
    alert_receiver="ops-slack",         # optional; FAILED and KILLED alerts on the sync job
    run_now=True,
    index_files=True,                   # optional; index feature group sharepoint_<dataset>, version 1
)
sync.status()      # dict: state, paused, scheduled, last_run_*, files_total, bytes_total, last_error, ...
sync.run()         # returns the Execution
sync.pause(); sync.resume()
sync.set_schedule("0 0 2 ? * *"); sync.set_schedule(None)
sync.force_full_resync()               # next run compares checksums
sync.set_folder("Reports/2027")        # re-point; next run reconciles
sync.update(index_files=False)         # stop indexing; the feature group is kept
sync.get_index_feature_group()         # FeatureGroup, after the first indexed run
sync.audit_path                        # ".../DataSources/finance_sharepoint/audit/sharepoint"
sync.get_audit(day=None)               # changed paths of a day (default: today, UTC)
sync.delete(keep_files=True)           # without keep_files the dataset is deleted; False = still DELETING, sync.retry() finishes it
sc.get_syncs()
```

```bash
hops datasource sharepoint drives <name>
hops datasource sharepoint folders <name> --drive DRIVE_ID [--path P]
hops datasource sharepoint copy <name> --drive DRIVE_ID [--folder P] [--dataset N]
hops datasource sharepoint sync create <name> --drive DRIVE_ID [--folder P] [--cron "0 0 * ? * *"] [--include G]... [--exclude G]... [--no-mirror-deletions] [--no-run-now] [--index-files] [--index-feature-group FG]
hops datasource sharepoint sync index <name> SYNC_ID --on|--off [--feature-group FG]
hops datasource sharepoint sync list|status|run|pause|resume|resync|schedule|set-folder|delete|audit <name> [SYNC_ID] ...
hops datasource sharepoint reset-script <name>
```

The index feature group is partitioned by `ingestion_date`, the day a file was first indexed, and keyed by the SharePoint item id; its columns are listed in **hops-files-search**.
Each run writes the rows of new, changed, renamed and removed files with delta-rs, and compacts each earlier day that holds more than one file into files of about 200 MB.
Deleting a sync deletes its index feature group unless `keep_files=True`.

The audit log is CSV in `date=YYYY-MM-DD` partitions (columns `execution_id, op, kind, path, src_path`), written only by runs that changed something and kept 7 days by default; read it with DuckDB `read_csv(..., hive_partitioning = true)` to prune by date.

## Copy files from S3, GCS, ADLS, SFTP or Google Drive into a dataset

An S3, GCS or ADLS data source can also copy files, not tables: a files ingestion job copies every object under a prefix of the bucket or container into a project dataset, once or on a cron schedule.
An `sftp` or `google-drive` data source exists for this alone: it holds no tables, cannot be mounted as a feature group or read through Spark (`read()` raises), and `prefix` is relative to the SFTP root `--path` or to the Drive folder.
It is the DLT ingestion job in `FILES` mode (`hops job` shows it as an INGESTION job), so it runs in the `dlthub-ingestion-pipeline` environment and needs no script.
Only data owners create, change or run one; members read the dataset.
The dataset may be new or an existing one the caller owns, and one job owns a dataset: a second files job on the same dataset is refused.
An S3 data source with an IAM role works when the cluster maps a role for it; the backend assumes the role at launch.

**SFTP.** `hops datasource create sftp <name> --host H [--port 22] --username U [--path /] (--password - | --private-key-file PATH [--passphrase -])`: the key file is read locally and stored in Hopsworks, never uploaded to the project; `--password` and `--passphrase` also read `HOPSWORKS_DS_SFTP_PASSWORD` / `HOPSWORKS_DS_SFTP_PASSPHRASE`.
The credentials are write-only (`credentials_set` on read) and belong to the data source, so `hops datasource credentials set` does not apply; rotate them with `sc.set_credentials(password=...)` or `sc.set_credentials(private_key=..., passphrase=...)` then `sc.update()`.
`--test` only checks that an SSH server answers at the host and port.

**Google Drive.** `hops datasource create google-drive <name> --key-file ./sa.json --folder-id ID [--folder-name N]` uploads the service-account key to `Resources/datasources/<name>/` and sends its path, refusing to replace a key already there (`--key-path /Projects/<project>/...` reuses a key already in the project); the folder ID is the last part of the folder's URL in Drive.
Share the folder, or its shared drive, with the service account as `Viewer`: `hops datasource info <name>` shows its address as `Service account`, and `--test` reports it.
The Drive API must be enabled in the service account's Google Cloud project; neither `--test` nor the UI checks sharing or the API, the first run does.
Console steps and a troubleshooting table by Google's error message (`403 ... API has not been used`, `404 File not found` = not shared, `invalid_grant: Invalid JWT Signature` = key deleted or rotated) are in [references/google-drive-setup.md](references/google-drive-setup.md).

```python
sftp = hsfs.storage_connector.SftpConnector(id=None, name="partner_drop", featurestore_id=fs.id,
    host="sftp.example.com", port=22, username="hopsworks", path="/outgoing",
    private_key=open("id_ed25519").read())            # or password="..."; auth_type follows
sftp.save()
drive = hsfs.storage_connector.GoogleDriveConnector(id=None, name="shared_docs", featurestore_id=fs.id,
    key_path="/Projects/<project>/Resources/drive-sa.json",   # upload the key first, as for GCS
    folder_id="1AbCdEfGhIjKlMnOpQrStUvWxYz", folder_name="Handbook")
drive.save()
```

```bash
hops datasource ingest-files <source> --dataset NAME [--prefix P] [--include GLOB]... [--exclude GLOB]... [--mirror-deletions] [--index | --index-name FG] [--max-file-size-mb N] [--copy-workers N] [--transform-script Resources/transform.py [--keep-original]] [--cron "0 0 2 ? * *"] [--name JOB] [--no-run]
hops datasource files-jobs <source>          # the files jobs of this data source: job, dataset, prefix, schedule, mirror, index
hops job history <job>                       # runs; a run that failed on some files is FAILED, the successful copies stay
```

```python
sc = fs.get_data_source("my_s3").storage_connector     # S3, GCS, ADLS, SFTP or Google Drive; others raise ValueError
job = sc.ingest_files(
    dataset="acme_docs_handbook",      # existing (owned) or new
    prefix="handbook/2026/",           # relative to the bucket root, SFTP --path or Drive folder, no leading "/"; "" = everything
    include=["**/*.pdf"],              # globs over the path below the prefix; [] = every file
    exclude=["**/~$*"],
    mirror_deletions=False,            # True: files gone from the source are deleted from the dataset
    index=False,                       # True -> feature group files_<dataset>; or a name
    max_file_size_mb=None,             # None or 0 = no cap; larger files are counted as oversized
    copy_workers=4,                    # files downloaded at the same time, 1-16; 1 = one at a time
    transform_script=None,             # project path of a .py with a HopsFileTransformer, see "Transform files" below
    keep_original=False,               # with a script: also store the file as it is in the source
    schedule=None,                     # Quartz cron in UTC, seconds first; None = run only when started
    resources=None,                    # {"cores": 1, "memory": 2048, "gpus": 0}
    name=None,                         # default "<source>_<dataset>_files"
)                                      # created on the server at once
execution = job.run(await_termination=True)
execution.files_progress               # {"status": "ok|partial|failed", "listed", "copied", "updated", "skipped",
                                       #  "deleted", "failed", "oversized", "bytesCopied", "failedFiles": [...], "auditPath", ...}
job.last_stats                         # the same dict for the latest run, None before the first
job.update(prefix="handbook/2027/", include=["**/*.pdf", "**/*.docx"], mirror_deletions=True, index=True, schedule="0 0 2 ? * *")
job.index_feature_group                # "files_acme_docs_handbook" | None
job.delete(delete_files=False, delete_index=False)   # the job, its runs and state; the dataset and index only when asked
sc.get_files_ingestion_jobs()          # the FILES jobs of this data source in the project
```

Each run lists the prefix (`files_per_page` objects per request), copies new and changed files (size, modification time or ETag differ from the manifest), and skips the rest; a file that fails does not stop the run (unless `fail_on_first_error=True`), the copies that succeeded stay, and the run ends FAILED with the failures in `files_progress["failedFiles"]`.
`copy_workers` files are downloaded at the same time; raise it for many small files, lower it when the source throttles or refuses connections (SFTP and Google Drive open one connection per worker).
The transform script, when there is one, still runs on one file at a time.
`prefix`, `include`, `exclude`, `mirror_deletions`, `index`, `max_file_size_mb`, `copy_workers`, `transform_script`, `keep_original`, `schedule` and `resources` can change with `update(...)`; the data source and the dataset cannot, create another job instead.

**Transform files before they are stored.** `transform_script` names a `.py` file in the project (upload it first, e.g. to `Resources/`) that runs on every downloaded and checksum-verified file before anything of it is in the dataset:

```python
# Resources/transform.py: runs in dlthub-ingestion-pipeline, not locally.
import os
from dlt.destinations.impl.hopsworks_fg import HopsFileTransformer

class Redact(HopsFileTransformer):
    def transform(self, path: str, context: dict) -> str | None:
        if context["file_name"].startswith("~"):
            return None                                  # store nothing of this file
        out = os.path.join(context["work_dir"], os.path.splitext(context["file_name"])[0] + ".txt")
        with open(path, errors="replace") as src, open(out, "w") as dst:
            dst.write(src.read().replace("SECRET", "***"))
        return out                                       # its name becomes the stored name
```

Return a new file written under `context["work_dir"]`, `path` itself (edited in place, or to store it unchanged), or `None`.
`context` also has `relative_path`, `source_url`, `size_bytes`, `modified_at`, `mime_type`, `etag`, `connector`, `dataset`, `job_name`, `execution_id` and `keep_original`.
By default the output replaces the file at the source's path (`handbook/a.docx` becomes `handbook/a.txt`); with `keep_original=True` the original is stored as usual and the output goes to `_transformed/<path>`, and `path` is then the stored original, which must not be modified.
A raising transform fails that file only (`transform failed: ...` in `failedFiles`); a script that does not import fails the run before it lists anything.
Editing the script, changing `transform_script` or removing it processes every file again on the next run, from the stored originals when they are kept and from the source otherwise.
Two source files must not produce the same output path; the second fails with `output path ... is already used by ...`.
`files_progress` counts `transformed` and, for files a transform stored nothing of, `dropped`.
Keep heavy work (PDF parsing, chunking, embedding) in a separate job that reads the index; the script needs its imports installed in the job's environment.

**Mirror semantics.** With `mirror_deletions=True` the dataset equals the prefix after each run: copies whose source file disappeared, or that a new `prefix`, `include`, `exclude` or size cap now leaves out, are deleted from the dataset (and from the index).
Deletions are skipped, and the run reports `deletionsSkipped: true`, when the listing did not complete (`listingComplete: false`), so a source outage never empties the dataset.
Without mirror deletions nothing is ever deleted from the dataset; data never flows back to the source.

**State** lives in `DataSources/<source>/files/<dataset>/` of the project (`/hopsfs/DataSources/...` in a terminal), owned by the job and deleted with it:

- `owner.json` names the job that owns the dataset; `lease.json` is the running execution's lease, so two overlapping runs do not race (the second exits at once).
- `manifest.jsonl` has one row per source file: `file_id`, `source_url`, `relative_path`, `hopsfs_path`, `size_bytes`, `modified_at`, `etag`, `content_hash`, `execution_id`, `copied_at`; with a transform also `original_path`, `output_path`, `source_size_bytes`, `transform_hash`, and `hopsfs_path`, `size_bytes` and `content_hash` describe the output.
- `audit/date=YYYY-MM-DD/<HHMMSS>Z_<executionId>.csv` lists what a run changed (`execution_id, op, kind, path, src_path`; op `copied|updated|deleted|failed|oversized|unsupported|transformed|dropped`), written only by runs that changed something and kept for the cluster's audit retention (7 days by default); read it with DuckDB `read_csv(..., hive_partitioning = true)`.
- `<executionId>_files_stats.json` is the run's result, the same object as `execution.files_progress`.

**Index.** With `index=True` (or a name) the backend creates a Delta feature group `files_<dataset>` version 1 at job creation, keyed by `file_id` (SHA-1 of the source URL) and partitioned by `ingestion_date`, the day a file was first indexed; each run upserts the rows of new and changed files and removes the rows of mirrored-away files.
Turning the index on later indexes every file of the manifest on the next run.
Its columns are listed in **hops-files-search**; `delete(delete_index=True)` removes it only when this job created it.

## Copy a Gmail mailbox into a feature group

A `gmail` data source is a mailbox, read with an OAuth refresh token or a Workspace service account with domain-wide delegation, both with the `gmail.readonly` scope.
Its credentials are write-only; code that calls Gmail itself asks for a short-lived token with `get_access_token()`.
It is not browsed or mounted: a sync job upserts its emails into a Delta feature group named after the mailbox (`jane.doe@gmail.com` → `jane_doe_gmails`), partitioned by the `day` of the UTC receive time (an hourly job adds a file per run, and the first run after midnight compacts the finished day), and writes attachments as files whose paths the `attachments` column lists.

```bash
hops datasource create gmail support_inbox --mailbox support@example.com --auth-type OAUTH --client-id CID --client-secret - < client_secret.txt   # HOPSWORKS_DS_GMAIL_REFRESH_TOKEN for the refresh token
hops datasource labels support_inbox    # label ids and names: INBOX, SENT, Label_12 (receipts), ...
hops datasource sync support_inbox --label INBOX --label SENT --start-date 2026-01-01 --schedule hourly
hops datasource sync-jobs support_inbox
```

Each `--label` (SDK `labels=[...]`) adds the messages carrying that label; without any label, every message except spam, trash and drafts is copied.

```python
fs.get_data_source("support_inbox").sync(query="-category:promotions", schedule="daily")
emails = fs.get_feature_group("support_examples", version=1)
```

`INCREMENTAL_TIMESTAMP` (the default) upserts messages received since the previous run, and its first run backfills from `initial_value`; `FULL_LOAD` copies every selected message on every run, then removes the rows and attachments of the messages it did not copy.
The copy is an archive: deletions and label changes in Gmail after a message was copied do not reach it until a full load.
A sync job is a Python job; schedule it `hourly` or `daily`, and monitor it like any job.
To search the emails, use **hops-email-search**.

## Copy an Outlook mailbox into a feature group

An `outlook` data source is a Microsoft 365 or Outlook.com mailbox, read through Microsoft Graph with an app registration in Microsoft Entra ID:
- `OAUTH`: a refresh token the mailbox owner granted with `Mail.Read offline_access`;
- `CLIENT_CREDENTIALS`: a client secret of an app with the `Mail.Read` application permission in the mailbox's tenant, which needs `--tenant-id`.

Its credentials are write-only, and Hopsworks stores the new refresh token Microsoft returns on each use.
It syncs exactly like Gmail, into a feature group with the same columns (`jane.doe@outlook.com` → `jane_doe_outlooks`), so **hops-email-search** works on it too.
It selects folders instead of labels and takes no query:

```bash
hops datasource create outlook support_outlook --mailbox support@contoso.com --auth-type CLIENT_CREDENTIALS --tenant-id contoso.com --client-id APP_ID --client-secret - < secret.txt
hops datasource labels support_outlook    # folder ids and paths: Inbox, Inbox/Projects, Sent Items, ...
hops datasource sync support_outlook --label <inbox folder id> --start-date 2026-01-01 --schedule hourly
```

Without `--label` (SDK `folders=[...]`), every folder but Deleted Items, Junk Email, Drafts and Outbox and the folders below them is copied; a chosen folder's subfolders need choosing too.
A message keeps its key when moved between folders, but its `labels` keep the folder it was in when copied.

## Mirror Confluence spaces into a feature group

A `confluence` data source is a Confluence Cloud site, read with the email address and API token of an account (or a service account's scoped token), or a Confluence Data Center 7.9+ server, read with a personal access token.
The token is write-only; set it up as [references/confluence-setup.md](references/confluence-setup.md) describes.
It is not browsed or mounted: a sync job mirrors the current pages and blog posts of up to 50 spaces into a Delta feature group (default `<data source>_pages`), one row per page keyed by `page_id`, with the body as Markdown (`body`) and in Confluence's storage format (`body_storage`), and writes attachments as files whose paths the `attachments` column lists.

```bash
hops datasource create confluence eng_wiki --deployment CLOUD --url https://example.atlassian.net --username sync@example.com --token account:CONFLUENCE_TOKEN
hops datasource spaces eng_wiki           # space keys the token can read
hops datasource sync eng_wiki --space ENG --space OPS --schedule daily
hops datasource sync-jobs eng_wiki
```

```python
confluence = fs.get_data_source("eng_wiki").storage_connector
job = confluence.sync(spaces=["ENG"], include_attachments=False, schedule="daily")
pages = fs.get_feature_group("eng_wiki_pages", version=1)
```

The copy is a mirror of what the token can read: each run lists every page of the spaces, copies new and changed pages, and removes pages deleted, archived, restricted away from the token or moved out of the spaces.
A run that cannot list a space fails and removes nothing, so a space the token lost keeps its last copy until it is taken out of the job.
A label-only or attachment-only change does not change a page's version, so it arrives with the next full fetch, which an incremental run does on its own every 7 days (`--full-refresh-days`, SDK `full_refresh_days`); `--full-load` fetches every page on every run.
The feature group and attachments path of a sync job cannot change; sync into a new feature group instead.
Everyone who can read the feature group or the attachments directory reads every page the token could read, whatever page restrictions apply in Confluence, so pick a token limited to the spaces the project may see.
To search the pages, use **hops-confluence-search**.

## Next Steps

- Discover connectors/tables first: **hops-data-discovery**.
- Work with the resulting feature group: **hops-fg** (read/insert), **hops-fv** (build a view).
- Query the mounted table via SQL: **hops-trino-sql**.
