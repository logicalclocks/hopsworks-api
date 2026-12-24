---
name: hops-analytics
description: Use when building an analytics layer on Hopsworks (bronze, silver, gold tables), tagging tables with the analytics_table tag, building the example bronze layer of generated data (`hops factory run analytics-bronze --preset clickstream-example`, `/hops-bronze`), building a silver layer from bronze feature groups (`hops factory run analytics-silver`, `/hops-silver`), or a gold layer of Kimball data marts from silver tables (`hops factory run analytics-gold`, `/hops-gold`), with the Factory's "From Template > Analytics". Auto-invoke on "silver layer", "gold layer", "data mart", "star schema", "bronze table", "analytics", "cleanse raw data". Input bronze (for silver) or silver (for gold) feature groups; output materialized feature groups refreshed incrementally by scheduled jobs.
---

# Analytics layers on Hopsworks

Bronze tables hold raw data exactly as it arrived; silver tables hold it cleansed, conformed and normalized to third normal form (deduplicated, typed, standardized, validated, PII protected); gold tables hold consumption-ready models, denormalized (star schemas, aggregates, wide feature tables) for their consumers.
On Hopsworks every layer is a set of offline feature groups, and every silver and gold table is materialized: a feature group written by a job, never a view.
A silver or gold layer is built by the Factory (**From Template > Analytics**) or `hops factory run analytics-silver|analytics-gold`, which records the request in `<slug>/system.yaml` and starts Claude Code on `/hops-silver <slug>` or `/hops-gold <slug>`.
An example bronze layer of generated data is built by the Factory's **From Template > Analytics > Blueprints**, or `hops factory run analytics-bronze --preset <example>`, which starts Claude Code on `/hops-bronze <slug>` (Bronze layers of generated data, below).
Each layer is its own Factory entry and directory; an analytics pipeline's layers share one git work tree and one GitHub repository, `hops-<prefix>` (the layers' slug without `-bronze`, `-silver` or `-gold`; a silver layer joins the repository of the bronze layer that writes its sources, a gold layer that of the silver layer that builds them), recorded as `layer.repo`; a gold layer is built as data marts (Gold layers and data marts, below).

## Contract

- **Input:** one or more bronze feature groups, the silver tasks to perform, and the engine (dbt on Trino by default, PySpark when a task needs it).
- **Output:** silver feature groups tagged `analytics_table` `{"layer": "silver"}`, written by one scheduled Hopsworks job that processes only the bronze rows that arrived since its last run, and `system.yaml` describing what runs.
- **Pre-condition:** the project has bronze feature groups with raw data.
  Without them there is nothing to build a silver or gold layer from: say that bronze tables with raw data are needed first (ingest them with a DLTHub data source, **hops-data-sources**, and tick "Tag as a bronze table", or build the example bronze layer of generated data).

## The analytics_table tag

Hopsworks installs a schematized tag `analytics_table`, archived, so every change of its value is kept in the tag history:

```json
{"type": "object",
 "properties": {
   "layer": {"type": "string", "enum": ["bronze", "silver", "gold"]},
   "lifecycle": {"type": "string", "enum": ["dev", "staging", "prod"]}},
 "required": ["layer"]}
```

```bash
hops fg add-tag crm_customers analytics_table --value '{"layer": "bronze", "lifecycle": "dev"}'
hops fg tags crm_customers
```

```python
fg.add_tag("analytics_table", {"layer": "silver", "lifecycle": "dev"})
```

A table's layer never changes; its lifecycle moves from `dev` to `staging` to `prod` as it is promoted, and the history records when.
A cluster installed before the tag existed gets it from a platform admin: `POST /hopsworks-api/api/tags?name=analytics_table&archive=true` with the schema above as the body.

## Silver is in third normal form

Every silver layer is normalized to third normal form (3NF); denormalizing for a consumer is the gold layer's job.

- **One table per entity or event**, keyed by its business key (or a surrogate key): customers, products, orders, order lines, payments.
- **First normal form:** every column holds one atomic value; a repeating group or a list in a column (`item_1, item_2`, a JSON array of lines) becomes rows of a child table keyed by the parent's key plus its own.
- **Second normal form:** every non-key column depends on the whole key; in a table with a composite key, a column that depends on part of it (a product's name in an order line) moves to the table that part identifies.
- **Third normal form:** no non-key column depends on another non-key column; a descriptive attribute of a referenced entity (a customer's city in an order, a country's name next to its code) lives only in that entity's table, and the referencing table keeps just the foreign key.
- **Lookups are tables:** a set of codes with attributes (countries, currencies, channels, product types) is its own silver table, referenced by code.
- **No derived or aggregated columns:** totals, counts, rates and flags computed from other rows belong in gold; silver keeps the facts they are computed from.
- A bronze table that mixes entities (an order export with customer and product columns on every line) is split into one silver table per entity, each deduplicated on its own key.

The design records each table's key, its foreign keys (`references: {column: <table>.<key>}`) and the functional dependencies that justified the split, so a reviewer can check the normal form from `system.yaml`.

## Silver tasks

Each task is one step of the silver transformation, chosen in the Factory form or listed in `system.yaml` `tasks`; [references/silver-tasks.md](references/silver-tasks.md) has the SQL and PySpark for each.

| Task | What it does |
| --- | --- |
| `deduplicate` | One row per business key and event time; retries and full snapshots collapse. |
| `cast_types` | Columns get their real types: timestamps, decimals, booleans, integers. |
| `standardize` | One spelling per value: trimmed and cased strings, country and currency codes, units. |
| `handle_nulls` | Empty strings and sentinels become nulls; required columns are filled or the row is rejected. |
| `validate` | Rules each row must meet (ranges, formats, allowed values); failures go to a rejects table, never silently dropped. |
| `mask_pii` | Personal data is hashed (joinable) or masked (display) before it leaves bronze. |
| `conform_entities` | The same entity from several sources is matched into one table with one key. |
| `surrogate_keys` | A stable surrogate key per entity, independent of source key changes. |
| `referential_checks` | Foreign keys are checked against their entity tables; orphans are flagged. |

Additional tasks the user writes in free text (for example "anonymize the email column of crm_customers") are designed in the build like these, and recorded in `system.yaml` `extra_tasks` and `decisions`.

## The engine

- **dbt on Trino** is the default, and is used whenever every task can be written in SQL, which all the tasks above can.
  Such a layer starts with its runner, `run_layer.py`, its deploy script and its test harness (`references/dbt_layer/`), all driven by `system.yaml`; the build writes the models. A gold layer's data marts start with the same runner, run with `--mart <mart>`.
  dbt compiles ephemeral models; the runner executes the compiled SQL for the job's window on Trino and writes the rows to the silver feature group through the feature group API, so the table is materialized with its schema, statistics and lineage (**hops-dbt**).
- **PySpark** when a task needs code SQL cannot express well: fuzzy entity matching, a Python library (address parsing, language detection), a model, or bronze volumes Trino cannot process in one window.
  The job reads the bronze feature groups with `fg.read()` (the window applies itself, below) and inserts into the silver feature group (**hops-spark**).

## Refresh frequencies: one job per cadence

Bronze tables are not all updated at the same rate, so each source has its own `cadence` (hourly, daily or weekly) in `sources`, chosen per table in the Factory form and defaulting to the layer's `schedule.cadence`.
A silver table refreshes as often as its most frequently updated source: a table built only from daily sources is daily, one that joins an hourly source is hourly.
The build groups the silver tables by cadence and deploys one job per cadence, `<slug>-<cadence>`, each writing only its tables from only their sources, with its own cron and catch-up limit from `schedule.cadences` and its own freshness target from `freshness.max_age_hours`.
One program serves every job: the runner takes `--cadence <cadence>` as the job's argument and builds that cadence's tables.
`outputs.tables[].cadence` and `outputs.jobs` (`{name, cadence, cron, tables}`) record the split.
A table that references one of a slower cadence (an hourly fact keyed on a daily entity) can see keys the entity has not loaded yet; `referential_checks` flags them as orphans until the slower job runs, never drops them.

## Incremental processing

Each silver job is a Hopsworks job with a cron schedule.
Every scheduled run gets `HOPS_START_TIME` and `HOPS_END_TIME` (ISO-8601 UTC) in its environment: one cron interval, consecutive runs tiling with no gap or overlap, and a re-run of an execution gets the same window.
A scheduled run also gets `-start_time <fire instant>` (and may get `-end_time`) appended to its arguments: the instant the schedule fired, which ends the window rather than starting it. The program accepts both and ignores them, naming them in its parser rather than switching to `parse_known_args`, and never reads its window from them (**hops-job**, Windows and backfill).
The job processes only the bronze rows whose arrival column falls in `[HOPS_START_TIME, HOPS_END_TIME)`:

- The arrival column is the bronze feature group's `event_time`, or a load timestamp the ingestion writes; the build records it per source in `system.yaml` `sources[].arrival_column`.
  A bronze table with neither cannot be processed incrementally: ask the user which column marks arrival, or whether the table is small enough to reprocess in full each run, and record the answer.
- **PySpark:** `fg.read()` on a feature group with an `event_time` defaults its `start_time` and `end_time` to the two variables, so the read is already the window.
- **dbt:** the model filters with `{{ window_filter('<arrival column>') }}`, a macro of the layer's `dbt/macros/analytics.sql`, on the window the runner passes as dbt vars, its lookback included.
  Without the variables (the build's first run, before the job is scheduled) the filter is left out and the whole bronze history is processed; after that, a backfill reprocesses it (`hops job run <job> --start-time 1970-01-01 --end-time <now> --wait` for each job).
- The silver feature group's primary key is the business key; with `history: full` its `event_time` is the record's own time, and the merge is on both; with `history: latest` it has none, and the merge is on the key. Either way a replayed window is idempotent.

Order: deploy the job, run it once without a window to backfill the whole bronze history, then schedule it (`hops job schedule <job> "<cron>"`) with the time that backfill started as `--start-time`, so the first scheduled window has the rows that arrived while it ran.
The first run is the first time the cron fires after the start time, not at it.

## The layer's settings

The Factory form asks for these, with these defaults, and `system.yaml` records them; the build implements each in the job.

| Setting | Values | What the job does |
| --- | --- | --- |
| `history` | `full` (default), `latest` | `latest`: one row per business key, the newest; the silver feature group has no `event_time`, so the merge is on the key alone and a newer row replaces the older. `full`: every version, `event_time` the record's time, merged on key plus time, which a feature view's point-in-time join reads. |
| `deletes` | `ignore` (default), `propagate` | `propagate`: a row deleted from bronze, or flagged deleted (a soft-delete column the profile finds), is deleted from silver with `fg.remove_rows(df)`, `df` holding its primary key, its event time with `history: full` and every partition column, which the delete matches on; a source reprocessed in full deletes the keys no longer in it. |
| `schema_changes` | `fail` (default), `evolve` | The job compares each bronze table's schema with the one `system.yaml` recorded at design. `fail`: it stops before writing, naming the change, for an apply to redesign. `evolve`: a new nullable column is added to the silver table it belongs to (`fg.append_features`) and recorded; a removed or retyped column still fails. |
| `late_data.lookback` | `interval` (default), `0`, `1d`, `7d` | Each run also re-reads that much before its window: the read starts at `HOPS_START_TIME` minus the lookback. `interval` is one refresh of the job's own cadence (1 hour, 1 day or 7 days): a bronze job on the same clock is often still writing a window when silver first reads it, so with `0` those rows reach silver only on a full backfill. The upsert makes the overlap harmless. The schedule's window is never moved with offsets; the program derives the read window. |
| `quality.max_reject_pct` | 0 to 100, default 5 | A run whose rejected share of rows exceeds it fails after writing the rejects table and before writing silver, so bad data never reaches silver silently. |
| `quality.alert_on_failure` | `true` (default) | A Hopsworks alert on the job's failure: `hops alert job create <job> --receiver <receiver> --status failed --severity critical`. |
| `freshness.max_age_hours` | per cadence: 2 h hourly, 26 h daily, 170 h weekly | A silver table not written for longer than its cadence's target is stale; the layer's status report flags it. |

## Lineage, partitioning, schedule and status

- **Lineage.** Every silver feature group is created with `parents=[<bronze feature groups it reads>]`, and every rejects feature group with its silver table's sources, so Hopsworks' lineage shows bronze to silver (`hops fg lineage <silver>`).
- **Partitioning.** Decided per silver table at design with **hops-partitioning**, from the bronze table's files on the terminal's mount (`/hopsfs/featurestore/<project>_featurestore.db/<fg>_<version>`): none for small tables, else by hour, day or week, and recorded in `system.yaml` `partitioning` with the evidence.
- **Schedule.** Each job: `hops job schedule <slug>-<cadence> "<schedule.cadences.<cadence>.cron>" --catchup --max-catchup-runs <its max_catchup_runs>`, so windows missed while the scheduler was down are replayed, one execution each, instead of skipped.
- **Status.** `hops factory system status <layer>` writes `status/report.html` in the layer's directory: the job's runs, and for every silver and rejects table its rows, last write against the freshness target, rejected share against the gate, and file layout (the hops-table-maintenance scanner), with Claude's summary. The layer's page shows it with **Status**.
- **Delete.** `hops factory system delete <layer> --assets` deletes a layer with its jobs, tables and directory, then its Factory entry; without `--assets` only the entry. If a semantic layer created an app, verify its recorded job ID, then remove that app with `hops app delete <name>` before retrying cleanup. Use `--force` to stop a running app. Keep an app the layer reused. Part of a layer (a job, or a data mart in gold) is deleted by a change request (**Delete job**, **Delete data mart**, the factory's `changes`), which the build carries out with `hops factory system delete-assets`; in silver the job's cadence and its sources leave the spec with it. A layer never deletes what it reads: a source, or a table tagged as a lower layer (bronze, and silver from gold), stops the delete before anything is deleted.
- **Changes.** A change to a built layer is requested in the Factory, or with `hops factory run <factory> <slug> --change <id> [--answers FILE]`, as one of its factory's `changes` (silver: **Add tables**, **Delete job**; gold: **Add data mart**, **Edit data mart**, **Delete data mart**, **Delete job**). It is recorded in `system.yaml` under `changes` with `status: pending`, and the build carries it out when it resumes. **Add tables** adds bronze sources (each with its cadence) and a description of the tables wanted, recorded under `additions`, which `/hops-silver <slug> apply` builds.
- **Backfill.** `hops job run <job> --start-time 1970-01-01 --end-time <now> --wait` for each job, slowest cadence first, reprocesses every bronze row; once the job is scheduled, a plain `hops job run` gets the last cron interval as its window instead. The layer's page has **Backfill**, which runs exactly that.

## Changing a layer: system.yaml drives recomputation

`system.yaml` is the layer's specification, as an ML system's is.
The spec is `sources`, `tasks`, `extra_tasks`, `engine`, `schedule`, `layer.lifecycle` and the settings above; after every build or apply, `outputs.applied_spec` records the spec the tables were built from.
A spec that differs from `outputs.applied_spec` is a pending change, which the Factory shows on the layer's page with **Apply changes**, and `/hops-silver <slug> apply` applies:

| Change | What it recomputes |
| --- | --- |
| `layer.lifecycle` | nothing: every silver and rejects feature group is retagged, and the tag history records the promotion |
| `schedule` | nothing: the job is rescheduled with the new cron, continuing from the last window |
| a source's `cadence` | the tables it feeds move to that cadence's job, deployed and scheduled when the cadence is new, and a job left with no tables is deleted; no table gets a new version |
| `late_data`, `quality`, `freshness` | nothing: the job's settings and alert are changed and redeployed |
| `history`, `deletes` or `schema_changes` | the code, and for `history` each silver table, which gets a new version (the merge key changes), backfilled as below |
| `tasks`, `extra_tasks` or `engine` | the silver tables whose content changes: the code is changed and tested, each such table gets a new feature group version backfilled over the whole bronze history, and the job is switched to write the new versions |
| a source added | the tables that read it: profiled and designed like a new source, then built as above |
| a source removed | the tables that read only it stop being written; those that also read others are rebuilt as above |

Superseded versions are kept and named in `decisions`, never deleted by an apply, so a consumer can move to the new version when it is ready, and reverting the apply commit returns the job to them.
An apply ends with `outputs.applied_spec` set to the spec it applied, in one commit `[<slug>] apply: <what changed>`.

## Gold layers and data marts

A gold layer serves analysts with a Kimball dimensional model, star or snowflake schema as `layer.modeling` says, built from silver tables.
It is a set of data marts, each the unit that is added, changed and deleted (the **Add data mart**, **Edit data mart** and **Delete data mart** change requests), with its own requirements, fact and dimension tables, and jobs at its own cadence, `<slug>-<mart>-<cadence>`.
A conformed dimension is built once and marked `shared` in every other mart that reads it; deleting a mart never deletes a table another mart lists.
Gold feature groups are tagged `{"layer": "gold"}` with their silver tables as `parents`.
The requirement questions every mart answers, the modeling rules and the standards are in [references/gold-marts.md](references/gold-marts.md); `/hops-gold <slug> <mart>` builds a mart or applies its changed requirements (`marts[].requirements` against `marts[].applied`).

## Bronze layers of generated data

A bronze layer built by the Factory is generated data, for trying silver and gold layers without a source system: `system.yaml` has `layer.kind: bronze`, and its `generator` names the program copied from a directory of these references (`reference_code`), with the jobs that run it per cadence in `schedule.cadences` and the tables it writes in `tables`.
The clickstream example, [references/clickstream_bronze/](references/clickstream_bronze/clickstream.py), writes a web shop's `clickstream_customers`, `clickstream_products`, `clickstream_orders` and `clickstream_clicks`: a backfill of the 30 days up to the last midnight (10,000 customers, 1,000 products, 20,000 orders, 1,000,000 clicks), each hour's clicks at the history's rate (about 1,400 an hour, more in the evening), and each day's new and changed customers, products and orders.
Its data is raw on purpose: about 0.001% of clicks arrive twice (the same `click_id` under a new `ingest_id`, the bronze primary key), customers, products and orders arrive again whole when they change (`updated_at` is the event time), and an order's lines are a JSON array in `items`, which a silver layer normalizes into an order lines table.
Every job writes the window `[HOPS_START_TIME, HOPS_END_TIME)` from a generator seeded with the window's start, so a replayed window rewrites the same rows.
It also keeps three fact tables current, one row per key and tagged `{"layer": "gold"}`: `clickstream_fct_sessions` (a session's events of each type), `clickstream_fct_product_activity` (a product's views and cart events per hour) and `clickstream_fct_order_lines` (each order line with its order's latest status).
Its semantic layer, [references/clickstream_bronze/semantic/](references/clickstream_bronze/semantic/models/clickstream.yml), defines 31 metrics on them: traffic (sessions, clicks, session duration), the conversion funnel (sessions reaching a product view, a cart, a checkout and a purchase, and their rates), interest in products, and sales (revenue, orders, buyers, average order value, cancellation and return rates, a trailing 7-day revenue and week-over-week growth), sliced by device, referrer, country, visitor type, category, brand, product and customer segment.
Its dashboard program, `clickstream_dashboard.py`, builds a Superset dashboard of those metrics.
`/hops-bronze <slug>` tests the generator, runs the backfill job, registers and reconciles the semantic project, builds the dashboard, deploys and schedules a job per cadence from the backfill's end with catch-up, and verifies a run; the generator tags each table when it creates it.
Deleting a bronze layer deletes its jobs, the tables it wrote, which no other layer ever deletes, and the semantic project and dashboard it built.

## Blueprints of the data pipeline factory

The `analytics-pipeline` factory's blueprints build one pipeline from a directory of these references, named in `requirements.reference_code`, as its `README.md` says.
The TPC-H blueprint, [references/tpch_duckdb/](references/tpch_duckdb/README.md), generates TPC-H at scale factor 1 in DuckDB, runs TPC-H Q8 (Brazil's share of the American market per year) as a DAG of dbt models in DuckDB in the `dbt-pipeline` environment, writes the outputs `tpch_brazil_market_share` and `tpch_america_volume_by_nation`, and the eight TPC-H tables (`tpch_<table>`) when the user wants them, to offline Delta feature groups in a 1-core job of 1536 MB with the tables or 1024 MB without (`--no-tpch-tables`), and builds their Superset dashboard with `tpch_dashboard.py`.

A dashboard over these tables as a system of its own, a code-first app with an Ask box or a Superset dashboard, is the `analytics-dashboard` factory's: see **hops-dashboard**.

## Building a silver layer

`/hops-silver <slug>` builds what `system.yaml` asks for, phase by phase, recording each in `system.yaml`:

1. **profile**: for each bronze source, its schema, row count, key candidates and duplicate rate on them, null rates, distinct values of low-cardinality strings, and its arrival column (`hops fg info`, `hops fg preview`, `hops trino query`).
2. **design**: the silver tables in third normal form (one per entity or event, named after it in lowercase, `customers`, `order_lines`), each with its sources, business key, foreign keys, `event_time`, columns and the tasks applied to it; the engine; the cron.
3. **code**: the dbt project and runner, or the PySpark program, in the layer's directory, with unit tests of the transformations (DuckDB over sample rows for dbt SQL, pandas or local Spark for PySpark) and dbt data tests for `validate`.
4. **backfill**: deploy the job, run it once over the whole bronze history, and check the silver tables: row counts against bronze, no duplicate keys, no nulls in required columns, rejects counted.
5. **schedule**: schedule the job; tag every silver feature group `analytics_table` `{"layer": "silver", "lifecycle": <system.yaml lifecycle>}`.
6. **verify**: run the job for one window (`hops job run <job> --start-time ... --end-time ... --wait`) and check that only that window's rows were processed.

## Rules

- Silver tables are materialized feature groups, never views or external feature groups over bronze.
- Every silver and gold feature group is created with `statistics_config=False`: from a Python job, Hopsworks otherwise starts a Spark statistics job (`<fg>_<version>_compute_stats`) after every insert; the layer's checks and status report measure what it needs.
- Silver tables are in third normal form; no star schema, wide table or aggregate in silver.
- A silver table never takes the name of an existing feature group, bronze above all: `get_or_create_feature_group` would return that group and the job would write into it. Prefix the names with the domain or the layer (`shop_orders`) when they would collide, and check `hops fg list` at design.
- Bronze is never modified: no updates, deletes or masking in place; the silver layer reads it.
- The silver tables' names, keys and columns are recorded in `system.yaml` before any code is written, and `system.yaml` always reflects what runs.
- A silver feature group has a description, and each of its features a description of what was done to it.
- Logs never go into the layer's directory; see its `AGENTS.md`.
- Every silver feature group records its bronze parents, and its partitioning is decided from the data, never by default.

## Next Steps

- Bronze ingestion: **hops-data-sources**. dbt and its runner: **hops-dbt**. PySpark: **hops-spark**. Job schedules and windows: **hops-job**. Feature groups: **hops-fg**.
