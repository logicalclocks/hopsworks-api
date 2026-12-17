# Data sources: the three routes and what to gather for each

Every entry in `requirements.data_sources` takes exactly one route, and the
requirements conversation settles, per source, what the data phase will need.
Run `hops context`, `hops fg list` and `hops datasource list` before asking
anything, so the user picks from what exists rather than recalling names.

## Route 1: an existing feature group

The default, offered first. Show candidates with `hops fg list`,
`hops search <term>` and `hops fg info <name> --version <v>` (grain, primary
key, event time) and let the user pick.

```yaml
- {name: telco_customers, kind: feature_group, version: 1, grain: one row per customer, event_time: snapshot_date, status: present}
```

A feature group in a feature store shared with the project also records that store, as `feature_store: <store>`.
Read it with `hops fg --featurestore <store>` and, in pipeline code, through `project.get_feature_store("<store>")`.

The data phase checks it exists, has rows (`hops fg preview <name> --n 5`, a
bounded read) and that its key and event time match the declared grain.

## Route 2: a new data source

A storage connector reaches the external system; `hops datasource create
<type>` exists for every type the UI offers. Name the type from what the user
says holds the data, list the options it requires (table below, and
`hops datasource create <type> --help`, which wins when they disagree), and
record them under `needs` so the user can gather them before the data phase.

**Secrets are never asked for in the conversation** and never passed as
arguments. Nothing of a secret lands in the transcript, `system.yaml` or the
repository. A secret option takes `-` to read one line from stdin, or its value
from `HOPSWORKS_DS_<TYPE>_<OPTION>`. The agent's shell has no terminal to type
into, so the data phase offers two ways, in this order:

- Print the exact command for the user to paste into a separate shell, then
  continue once `hops datasource info <name>` finds the connector. It reads each
  secret with `read -rs`, so nothing is echoed, into that secret's environment
  variable inside a subshell, so nothing outlives the command:

  ```bash
  ( read -rsp 'Snowflake password: ' HOPSWORKS_DS_SNOWFLAKE_PASSWORD; echo
    export HOPSWORKS_DS_SNOWFLAKE_PASSWORD
    hops datasource create snowflake acme_snowflake --url "https://ACCOUNT.snowflakecomputing.com" --user USER \
      --database DATABASE --schema SCHEMA --warehouse WAREHOUSE )
  ```

  One `read -rsp` per secret the chosen mode needs. Tell the user not to run it
  with the agent's `!` prefix (Claude Code and GitHub Copilot both have one), which puts the command and its output into the
  conversation, and not to use `--password -` at a terminal, which echoes what
  is typed.
- The user writes the secret to a file outside the repository (`chmod 600`),
  and the data phase runs the command with `--password - < <file>`, then asks
  the user to delete the file. The file's content never appears in a command or
  its output.

```yaml
- {name: billing, kind: datasource, type: snowflake, connector: acme_snowflake, table: BILLING.INVOICES,
   grain: one row per invoice, event_time: invoice_date, status: needs_connection,
   needs: [url, user, database, schema, warehouse; password by stdin or HOPSWORKS_DS_SNOWFLAKE_PASSWORD]}
```

Status: `needs_connection` until the connector exists (`hops datasource list`),
`connected` once it exists but the table is not yet a feature group, and
`present` only once it is mounted or ingested, since a connector alone gives the
pipelines nothing to read. The data phase then follows the mount-or-ingest rule
of **hops-data-sources**: mount as an external feature group when the system
reads it offline; ingest with a DLTHub job when the online store or a vector
index must be loaded, or the source is an API with no table to mount.

| Type | Holds | Required options | Secret options (stdin `-` or environment variable) |
| --- | --- | --- | --- |
| adls | Azure Data Lake Storage | `--account-name`, `--generation`, `--directory-id`, `--application-id` | `--service-credential` (`HOPSWORKS_DS_ADLS_SERVICE_CREDENTIAL`) |
| bigquery | Google BigQuery | `--parent-project`, `--key-path` | none; the key file is uploaded to HopsFS first |
| confluence | Confluence Cloud or Data Center spaces, mirrored into a Delta feature group by `hops datasource sync --space`; Cloud also needs `--username` | `--deployment`, `--url` | `--token` (`HOPSWORKS_DS_CONFLUENCE_TOKEN`) |
| crm | CRM and analytics APIs: HubSpot, Salesforce (`--auth-method`, `--user` or `--domain` and `--client-id`), Pipedrive, Freshdesk, Facebook Ads, Google Ads, Google Analytics, Shopify, Zendesk (`--subdomain`, `--auth-method`, `--email`), ServiceNow (`--instance`, `--auth-method`, `--user`, `--client-id`), Stripe, Slack (`--channels`), Notion, GitHub (`--owner`, `--repository`, `--period`), Jira (`--subdomain`, `--email`, `--jql`, `--period`) | `--crm-type` | `--api-key`, `--password`, `--dev-token`, `--refresh-token`, `--private-app-password`, `--client-secret` (`HOPSWORKS_DS_CRM_<OPTION>`) |
| elasticsearch | Elasticsearch | `--host` | `--password`, `--api-key`, `--truststore-password` (`HOPSWORKS_DS_ELASTICSEARCH_<OPTION>`) |
| gcs | Google Cloud Storage | `--bucket`, `--key-path` | `--encryption-key` (`HOPSWORKS_DS_GCS_ENCRYPTION_KEY`) |
| glue | AWS Glue Data Catalog | `--database`, `--region` | `--secret-key`, `--session-token` (`HOPSWORKS_DS_GLUE_<OPTION>`) |
| gmail | A Gmail mailbox, upserted into a Delta feature group by `hops datasource sync` | `--mailbox`, `--auth-type` | `--client-secret`, `--refresh-token` (`HOPSWORKS_DS_GMAIL_<OPTION>`) |
| outlook | An Outlook mailbox read through Microsoft Graph, upserted into a Delta feature group by `hops datasource sync` | `--mailbox`, `--auth-type`, `--client-id` | `--client-secret`, `--refresh-token` (`HOPSWORKS_DS_OUTLOOK_<OPTION>`) |
| google-drive | A Google Drive folder, copied into a dataset by `hops datasource ingest-files` rather than mounted; `--key-file` (uploaded for you) or `--key-path` too | `--folder-id` | none; the service-account key is a file |
| google-sheets | Google Sheets | `--key-path` | none; the key file is uploaded to HopsFS first |
| hopsfs | A dataset in this project | `--dataset` | none |
| hopsworks | Feature groups of a project on another Hopsworks cluster | `--host`, `--project` | `--api-key` (`HOPSWORKS_DS_HOPSWORKS_API_KEY`) |
| jdbc | Any JDBC database | `--url` | `--password` (`HOPSWORKS_DS_JDBC_PASSWORD`) |
| kafka | An external Kafka cluster | `--bootstrap-servers`, `--security-protocol` | `--ssl-truststore-password`, `--ssl-keystore-password`, `--ssl-key-password` (`HOPSWORKS_DS_KAFKA_<OPTION>`) |
| mongodb | MongoDB | `--connection-string`, `--database` | `--password` (`HOPSWORKS_DS_MONGODB_PASSWORD`) |
| opensearch | OpenSearch | `--host`, `--port` | `--password`, `--truststore-password` (`HOPSWORKS_DS_OPENSEARCH_<OPTION>`) |
| redshift | Amazon Redshift | `--cluster-identifier`, `--endpoint`, `--database`, `--port` | `--password` (`HOPSWORKS_DS_REDSHIFT_PASSWORD`) |
| rest | A REST API | `--base-url`, `--auth-type` | `--api-key`, `--bearer-token`, `--password`, `--client-secret`, `--access-token` (`HOPSWORKS_DS_REST_<OPTION>`) |
| s3 | Amazon S3, or an S3-compatible store with `--endpoint`, which also needs `--access-key` (`--region` defaults to `us-east-1`) | `--bucket` | `--secret-key` (`HOPSWORKS_DS_S3_SECRET_KEY`) |
| sap-hana | SAP HANA | `--host`, `--user` | `--password` (`HOPSWORKS_DS_SAP_HANA_PASSWORD`) |
| sftp | An SFTP server, copied into a dataset by `hops datasource ingest-files` rather than mounted; `--password` or `--private-key-file` too | `--host`, `--username` | `--password`, `--passphrase` (`HOPSWORKS_DS_SFTP_<OPTION>`) |
| sharepoint | SharePoint Online document libraries, copied into a dataset rather than mounted | `--tenant-id`, `--client-id`, `--site-url` | `--client-secret` (`HOPSWORKS_DS_SHAREPOINT_CLIENT_SECRET`) |
| snowflake | Snowflake | `--url`, `--user`, `--database`, `--schema`, `--warehouse` | `--password` (`HOPSWORKS_DS_SNOWFLAKE_PASSWORD`) |
| sql | MySQL, PostgreSQL, Oracle, SQL Server, ClickHouse, Teradata and other SQL databases; `--user` too unless `--credentials-mode PROVIDED` (Oracle only), where each member saves their own | `--database-type`, `--port`, `--database` | `--password`, `--wallet-password` (`HOPSWORKS_DS_SQL_<OPTION>`) |
| unity-catalog | Databricks Unity Catalog | `--workspace-url` | `--access-token`, `--client-secret` (`HOPSWORKS_DS_UNITY_CATALOG_<OPTION>`) |

`<OPTION>` is the option name upper-cased with hyphens as underscores
(`--refresh-token` is `HOPSWORKS_DS_CRM_REFRESH_TOKEN`). The auth mode decides
which secret a type needs: ask which mode the user has, then list only its
secrets under `needs`.

Shopify (`--crm-type SHOPIFY --shop-url https://<shop>.myshopify.com`) takes
`--private-app-password`, or an app's `--client-id` and `--client-secret`: each
run then mints a token valid 24 h from issuance, so a run (queue time included)
must finish within that.

Zendesk (`--crm-type ZENDESK --subdomain <subdomain>`, the `<subdomain>` of `<subdomain>.zendesk.com`) takes an API token as `--api-key` with the `--email` of the agent to authenticate as (`--auth-method API_TOKEN`, the default).
With `--auth-method OAUTH_TOKEN`, `--api-key` is an OAuth access token and `--email` is refused.
With `--auth-method OAUTH_CLIENT_CREDENTIALS`, pass the OAuth client's `--client-id` and `--client-secret`, and optionally `--scopes` (read scopes the client allows, such as `tickets:read users:read`; `read` when left out); each run mints a token valid 24 hours.

ServiceNow (`--crm-type SERVICENOW --instance dev12345`, or a host, or `https://` and the host without a path) takes `--auth-method BASIC` (the default: `--user`, `--password`), `OAUTH_CLIENT_CREDENTIALS` (`--client-id`, `--client-secret`), `OAUTH_PASSWORD` (all four) or `API_KEY` (`--api-key`).
The options of the other methods are refused.
Besides the tables it lists (`incident`, `change_request`, `sys_user` and others), it accepts a custom table by its name (lowercase letters, digits and underscores, such as `u_asset_audit`).

Stripe (`--crm-type STRIPE`) takes a secret key, or a restricted key with read access, as `--api-key`.

Slack (`--crm-type SLACK`) takes a token as `--api-key` and, optionally, `--channels general,C0123456789` (channel names or IDs whose messages are loaded).
Left out, the messages of every public channel the token can read are loaded; the `channels` and `users` resources always list everything the token can see.
A bot token reads only the channels it was added to, so with a bot token name those channels.

Notion (`--crm-type NOTION`) takes an internal integration secret as `--api-key`.
Its tables are the databases shared with the integration (in Notion, the database's "..." menu, then "Add connections"), each named by its database id, the 32 hex digits in the database's URL.
`hops datasource tables <name>` lists them by id and title.
Each row is a page of the database; its properties arrive as one JSON column, `properties`.

Pipedrive custom fields load under their names in snake_case, such as `contract_value`.

GitHub (`--crm-type GITHUB`) reads one repository, `--owner` and `--repository` as in `github.com/<owner>/<repository>`, and takes no token.
Each run reads GitHub as the GitHub login of the member who runs it: log in once with `hops git provider login --host github.com` or in Account settings > Git providers. A login with `--minimal` (metadata only) reads public repositories; a private one needs the default login, which can read all repositories.
A private repository needs a login that may read it.
Its tables are `issues`, `pull_requests`, `stargazers` and `repo_events`; nested values (authors, comments, reactions, payloads) arrive as JSON text.
`--period` picks the rows by when they were created: `LAST_30_DAYS`, `LAST_90_DAYS`, `LAST_180_DAYS`, `LAST_1_YEAR` (the default), `PREVIOUS_YEAR`, `THIS_AND_PREVIOUS_YEAR`, `LAST_2_YEARS`, `LAST_5_YEARS` or `LAST_10_YEARS`.
GitHub keeps at most 300 events of a repository, from the past 30 days.
An ingestion job uses the GitHub login of the member who saved it, only in the runs that member starts; after another member saves it, its owner saves it again.

Jira (`--crm-type JIRA --subdomain <subdomain>`, the `<subdomain>` of `<subdomain>.atlassian.net`) reads a Jira Cloud site with the `--email` of an Atlassian account and its API token as `--api-key`; every run reads Jira as that account.
The token is one made with **Create API token** in the account's Atlassian security settings; a token with scopes is not supported.
`users` needs the account to have the Browse users and groups global permission, and `workflows` and `workflow_statuses` need Jira administration permission; without them only those tables fail.
Its tables are `issues`, `issue_comments`, `issue_changelogs`, `worklogs`, `issue_fields`, `users`, `workflows`, `workflow_statuses` and `projects`.
`--jql` selects the issues, and with them their comments and changelogs, such as `project = KAN`; it must not contain `ORDER BY`, and left out every issue the account can see is selected.
It is at most 2,000 characters, and each run writes it to the job's log.
`--period` picks the issues and worklogs by when they were last updated, with the same values as GitHub and the same default; worklogs are loaded for the whole site, whatever the JQL selects, and the other five tables are loaded whole.
An issue has typed columns for Jira's single-valued system fields, JSON text for objects and lists such as `status`, `assignee` and `labels`, every custom field in one JSON column `custom_fields` keyed by field id (`customfield_10016`; the `issue_fields` table names them), and any other system field in `other_fields`.

Zendesk, ServiceNow, Stripe, Slack, Notion, GitHub and Jira load in full, like the other CRM sources: each run reads every selected resource from the start.

After creating the connector, find and inspect the table before deciding how it
enters the feature store:

```bash
hops datasource info acme_snowflake
hops datasource databases acme_snowflake
hops datasource tables acme_snowflake --database BILLING
hops datasource preview acme_snowflake INVOICES --database BILLING        # a small sample through the connector
hops datasource infer-metadata acme_snowflake INVOICES --database BILLING  # primary key, event time, descriptions, when the cluster has it
```

## Route 3: a file or a URL

`kind: file` for a file on the laptop or already in HopsFS, `kind: url` for one
the cluster or the laptop can fetch; `status: needs_download` until it is under
`Resources/<slug>/data/`. A local file goes up with `hops files upload`; a URL
the cluster reaches is fetched by a small job; one it cannot is downloaded on the
laptop and uploaded. Nothing is read from the laptop at run time.

## Synthetic data

Offered when the user has no data yet, wants to try the system's shape before
connecting a real source, or is building a demo. Settle the shape (batch tables
or a stream of events), the entity and its cardinality, the event time, the
columns with types and rough distributions, and the **story**: one or two
sentences saying which columns carry the signal the target depends on and how
strongly. The story is a requirement: it bounds what any model can achieve.
Generation is **hops-synthetic-data**.

```yaml
- {name: usage_events, kind: synthetic, shape: events, grain: one row per call, entity: customer_id, event_time: ts, status: needs_generation}
```

## Sizing tier

Asked once, `small` proposed, recorded as `requirements.sizing.tier`. No `hops`
command reports the cluster's size, and a terminal's `kubectl` role is
namespace-scoped, so the tier is the user's statement:

| Tier | For | Batch, per table | Events | Online store at a 7-day TTL | Offline growth |
| --- | --- | --- | --- | --- | --- |
| small (default) | serverless, trial, a development cluster of a few workers | 10,000 entities, 100,000 history rows | 5 events/s over 2,000 entities, 10 s ticks | about 3 million rows | about 100 MB a day |
| medium | a shared team cluster | 100,000 entities, 1 million rows | 50 events/s over 20,000 entities, 10 s ticks | about 30 million rows | about 1 GB a day |
| large | a production cluster the user is willing to load | the user's numbers | the user's numbers, 1 s ticks allowed | rate x TTL | as computed |

The tier caps what the data phase accepts without a warning, and it bounds the
engine choice in the features phase. It never raises a default on its own.
