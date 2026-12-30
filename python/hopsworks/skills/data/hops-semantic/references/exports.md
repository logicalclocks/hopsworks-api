# Exports: saved queries written to feature groups

An export writes a saved query's rows into a Delta feature group, refreshed by a job on a schedule or on demand.
Feature views, models and pipelines then read the governed numbers as an ordinary feature group.

## Definition

The export is `meta.hopsworks.export` in the saved query's `config(...)` header, and is named after the saved query, here `models/saved/revenue_by_country_daily.sql`:

```sql
{{ config(
    metricflow=true,
    label='Revenue by country and day',
    meta={'hopsworks': {'export': {
        'feature_group': 'revenue_daily',
        'version': 1,
        'schedule': '0 0 2 * * ?',
        'primary_key': ['country'],
        'event_time': 'day',
        'lookback': '7 days',
    }}},
) }}
SELECT customer.country AS country, CAST(ordered_at AS DATE) AS day, AGG(revenue) AS revenue
FROM orders
GROUP BY 1, 2
```

| Key | Value |
|---|---|
| `feature_group` | The feature group's name, the saved query's name by default |
| `version` | The feature group's version, 1 by default |
| `schedule` | A Quartz cron expression of 6 or 7 fields; leave it out to run on demand only |
| `primary_key` | Required: the output columns that identify a row, the feature group's primary key |
| `event_time` | The output column that is the feature group's event time, a date or timestamp; none by default |
| `lookback` | `<n> hours`, `days`, `weeks` or `months`: each run replaces only that last stretch of rows; needs `event_time` |
| `enabled` | `false` keeps the export defined without running it |

Compile errors, at the saved query's file: `EXPORT` (not a mapping), `EXPORT_TARGET` (a feature group name outside `[a-z][a-z0-9_]*`, or a version below 1), `EXPORT_SCHEDULE` (not Quartz), `EXPORT_LOOKBACK` (not a count of hours, days, weeks or months, or without `event_time`), `EXPORT_KEYS` (no `primary_key`, or `primary_key` or `event_time` names a column the query does not return).

## The feature group

- One feature per output column, named as the column; primary key `primary_key`, event time `event_time`.
- Delta, offline only, created by the export's first run, which records its id; later runs write that feature group and no other.
- Changing the query's columns changes the schema, which the existing feature group refuses: raise `version` so the next run creates a new one.
- A query of the saved query always computes it from its sources; read the export's feature group for the stored rows.

## A run

1. Runs the whole saved query, past the gateway's result cache, reading each source feature group at one commit.
2. Writes nothing and ends `TRUNCATED` when the result reaches the gateway's row cap, since it may be incomplete.
3. Writes nothing and ends `TARGET_EXISTS` when a feature group of that name and version exists that the export did not create.
4. Replaces every row, or with a `lookback` the rows whose `event_time` is at or after the window start, in one commit that keeps the feature group's id.
   The window starts at the run's logical time (the start of a scheduled run's interval) minus the lookback, truncated to the lookback's unit.
   A `lookback` run that finds the feature group without data, as a first run does, writes every row.
   Groups that vanished from the window are removed, rows before it are kept, and an empty result empties the window.

The job runs as the semantic project's owner, who must be a Data Owner of the project whose project role allows Semantic layer: Run exports; otherwise the export is `OWNER_NOT_DATA_OWNER` and has no job.
The owner is the member who created the semantic project until a Data Owner hands it over with `hops semantic transfer-ownership <name> <email>` (`sales.transfer_ownership(email)`); the jobs follow at once.
Removing the owner from the project hands their semantic projects to the Data Owner who takes over their files, or to the Data Owner doing the removal, and is refused when neither may run exports.
Runs of one export never overlap.

## Commands

```bash
hops semantic export list sales                                     # feature group, schedule, lookback, last status, run, rows and message
hops semantic export run sales revenue_by_country_daily --wait      # run now (Data Owner), by the saved query's name, then print the outcome
hops semantic show sales                                            # owner: the member the export jobs run as
hops semantic transfer-ownership sales carol@example.com --yes      # hand the semantic project to another Data Owner
```

```python
[(e.name, e.feature_group, e.version, e.last_status, e.last_rows) for e in sales.exports()]
execution = sales.run_export("revenue_by_country_daily", wait=True)
```

| `last_status` | Meaning | Fix |
|---|---|---|
| `NEVER_RUN`, `RUNNING`, `SUCCEEDED` | As named | |
| `FAILED` | The query or the write failed; `last_message` has the error | Fix the cause, run again |
| `TRUNCATED` | The result reached the gateway's row cap | Group by less, a coarser grain, or a filter |
| `TARGET_EXISTS` | Another feature group has the target name and version | Delete it, or change `feature_group` or `version` |
| `OWNER_NOT_DATA_OWNER` | The semantic project has no owner, or its owner is not a Data Owner or has a custom project role that removes Semantic layer: Run exports | `hops semantic transfer-ownership <name> <email>` to a Data Owner who may run exports, or give the owner such a role |
| `JOB_ERROR` | Hopsworks could not create or update the export's job | `last_message` |
| `DISABLED` | `enabled: false` | |
