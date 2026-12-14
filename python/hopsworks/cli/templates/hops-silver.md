---
description: Hopsworks silver layer builder. Builds the silver analytics layer that system.yaml describes, from bronze feature groups to materialized silver feature groups refreshed incrementally by a scheduled job (dbt on Trino by default, PySpark when a task needs it), and tags them. Phases can be run alone.
argument-hint: "[<slug>] [profile|design|code|backfill|schedule|verify|apply]"
---

You are running `/hops-silver` with arguments: `$ARGUMENTS`

Already known, no need to look again before the first question:
- Layers here (`system.yaml` alone: this directory is the layer): !`ls -d system.yaml */system.yaml 2>/dev/null | head -5 || true`
- UTC now: !`date -u +%FT%H:%MZ`
- Feature groups: !`hops fg list 2>&1 | head -40`

## Dispatch

| First word | Do |
| --- | --- |
| the slug of a layer above | work on that layer: carry out its pending change requests, then dispatch the rest of the arguments by this table (the Factory and `hops factory run analytics-silver` start the build this way) |
| none | with a `system.yaml` above: resume it from its first phase that is not `done`; without one: reply that the Factory's **From Template > Analytics**, or `hops factory run analytics-silver --answers`, records a layer first, and stop |
| `profile`, `design`, `code`, `backfill`, `schedule`, `verify` | that phase, then every later phase that is not `done` |
| `apply` | apply the changes to `system.yaml` since the layer was built (below) |

When every phase is `done` and the spec differs from `outputs.applied_spec`, a bare `/hops-silver <slug>` also runs `apply`.

Load **hops-analytics** first: its `SKILL.md` (the tag, the tasks, the settings, the engine, incremental processing, lineage, partitioning, schedule, the phases) and `references/silver-tasks.md` are what this builder runs on, and **hops-partitioning** for the design.
Load **hops-dbt** for a `dbt_trino` engine and **hops-spark** for `pyspark`, and **hops-job** and **hops-fg** before deploying the job or creating a feature group.
Find a skill at `.claude/skills/<name>/` in the repository, else `~/.claude/skills/<name>/` (in a Hopsworks terminal that links to `/opt/hops/agent-skills/`).

**Where it runs.** The Factory starts Claude Code in the layer's directory, `<slug>/`, so it reads the layer's `AGENTS.md`; every `<slug>/<path>` here is `<path>` in the current directory.

## Rules

- **Change requests.** The Factory and `hops factory run <factory> <slug> --change <id>` record a change to the system as a `changes` entry with `status: pending`, holding its `label`, `answers` and `instructions`. Before anything else, carry out each pending one, oldest first: follow its `instructions` with its `answers`, then set its `status: done` and `finished` (UTC), or `status: failed` with a `reason` you also report, and commit `[<slug>] <label>`. Delete a job or a feature group only with `hops factory system delete-assets <slug> --job <name> --table <name>:<version>`, before removing it from `system.yaml`: it refuses what the system reads, what another system names, a version of a table this `system.yaml` records that it does not list, and anything neither in this `system.yaml` nor carrying the slug.
- **A cloned factory's additions.** `system.yaml`'s `factory` block names the factory that created the system. When it has `instructions`, a project factory cloned from a built-in one added them: follow them as well as this command, and treat `requirements.extra` as further requirements the user gave.
- **system.yaml is the record.** Set `layer.status` to `building` when you start and `built` or `failed` when you end; set each phase's `status`, `started` and `finished` (UTC, from `date -u`) as it runs, and `progress.now` to one line on what you are doing. The Factory reads it every few seconds.
- **Ask, never guess.** When the arrival column of a source, the business key of a table, a match rule between sources, or the meaning of an extra task is unclear, ask with `AskUserQuestion`: one call, up to four questions, two to four concrete options each with the recommended one first. Record every answer and every choice you make yourself in `decisions` (`at`, `by: user` or `by: claude`, `what`, `why`).
- **The engine.** Keep `dbt_trino` unless a task needs code SQL cannot express well (hops-analytics, The engine); then say why, record it in `decisions`, and switch `engine` to `pyspark`.
- **Materialized, incremental, idempotent.** Silver tables are feature groups the job writes; the scheduled window is `[HOPS_START_TIME, HOPS_END_TIME)`, and the job reads each source's arrival column from `late_data.lookback` before the window's start to its end when the variables are set (`interval`, the default, reads one more refresh of the job's cadence, and `0` the scheduled window alone), and the whole history when they are not; replaying a window changes nothing.
- **Third normal form.** Every silver table is in 3NF; a design that is not, or a change that would break it, is redesigned rather than built.
- **Bronze is read-only.** Never insert into, update, delete or retag a bronze feature group.
- **Commit each phase** in the layer's git work tree: `[<slug>] <phase>: <what>`, `system.yaml` with the code.
- **The repository.** A `layer.repo.url` of `local` keeps the code in Hopsworks only: commit as below, never add a remote, `gh repo create` or push.
  Otherwise, an analytics pipeline's silver and gold layers share one work tree, `layer.repo.name` (`hops-<prefix>`, the parent of this directory), and one repository; each layer is a directory in it.
  A `layer.repo.url` with a `layer.repo.provider` is an existing repository the Factory was given (**Create new GitHub repo** unchecked): when the work tree has no `origin`, add that URL as `origin` and, when it has commits, put the work tree's commits on its history as below; for `gitlab`, `bitbucket` or `git` use git alone (no `gh`; access is a token for that host in Hopsworks Account Settings, Git providers, or an SSH key it accepts, and when `git ls-remote origin` fails say which fixes it and keep committing locally).
  With no `layer.repo.url`, a new private GitHub repository: when the work tree already has an `origin` (another layer of the analytics pipeline set it), record its URL; else when `gh repo view <layer.repo.name>` finds the repository, add it as `origin` and put the work tree's commits on its history (`git fetch origin` then `git rebase origin/<its default branch>`; the work tree was started fresh, and each layer's commits touch only its own directory); else, with GitHub access, create it (`gh repo create <layer.repo.name> --private --source .. --remote origin`, then the first push, `git push -u origin HEAD`). GitHub access is the `gh` login (`gh auth status`), or else a GitHub token saved in Hopsworks Account Settings (Git providers): `export GH_TOKEN="$(hops factory github-token)"` in each shell that runs `gh`, never printed and never run without capturing its output; non-empty, `gh` works with it and git pushes with the same credential. When `layer.repo.account` is recorded, it is the GitHub account the Factory showed the user who asked for the new repository, and the repository is created under no other: with the `gh` login, `gh api user --jq .login` must be that account, ignoring case; with the token, every such export is `export GH_TOKEN="$(hops factory github-token --account <layer.repo.account>)"` instead, so the token `gh` is given is the very one that was checked: it is empty unless GitHub says the token is that account's (a token saved or replaced in Account Settings reaches a running terminal within a few minutes, so try again for up to five). With the token, before the first push, `hops factory github-token --remote origin >/dev/null`, with the same `--account <layer.repo.account>` when one is recorded, must succeed: every URL a push to `origin` goes to is an HTTPS URL that git sends that token to. When a check fails, stop and tell the user what the command said on stderr, and never create or push as another account.
  Record the URL as `layer.repo.url`.
  Commit only this layer's directory (`git add -A -- .`, `git commit -m ... -- .`), so another layer's work in progress stays out of the commit, and push after every commit.
  Without GitHub access, say once that `github-login`, or a GitHub token in Hopsworks Account Settings (Git providers), connects it, and keep committing locally.
- **Logs stay out of the directory**, as `AGENTS.md` says.
- **No secrets** in arguments, `system.yaml` or the code: a salt or key is a Hopsworks secret read at run time.
- **Never delete** what this build did not create.

## The phases

### profile

For each source in `sources`: `hops fg info <name> --version <v>`, `hops fg preview <name> --version <v> --n 20`, and Trino queries (`hops trino query`) for the row count, the duplicate rate on each key candidate, null rates, the distinct values of low-cardinality strings, and the range of each timestamp.
Set `sources[].arrival_column`: the feature group's `event_time`, else a load timestamp the ingestion wrote; when neither exists, ask (the column to use, or full reprocessing each run for a small table).
Record the profile in `system.yaml` under each source (`rows`, `key_candidates`, `duplicate_rate`, `nulls`, `notes`).

### design

Design the silver tables from the sources, the `tasks` and `extra_tasks`, in third normal form (hops-analytics, Silver is in third normal form): find the entities and events in the bronze tables and the functional dependencies between their columns from the profile, split repeating groups into child tables, move each attribute to the table of the key it depends on, and make lookups their own tables.
One table per entity or event, named after it, lowercase with underscores (`customers`, `order_lines`), each with its sources, business key (the feature group's primary key, a surrogate key when `surrogate_keys` is a task), foreign keys (`references`), `event_time`, columns, the tasks applied to each, and the dependencies that justify the split.
No aggregates, derived totals or denormalized copies of another table's attributes: those are gold.
No silver table takes the name of an existing feature group (check `hops fg list`): `get_or_create_feature_group` would return that group, a bronze one included, and the job would write into it; prefix the names with the domain or the layer when they would collide.
With `validate`, a `<table>_rejects` feature group per table.
Decide each table's partitioning with **hops-partitioning**: run its `partition_advisor.py` on the bronze tables' files under `/hopsfs/featurestore/<project>_featurestore.db/<fg>_<version>` with the arrival column, and record the decision, column and evidence in `partitioning` (per table when they differ).
Record each bronze table's schema (column names and types) under its source, for the schema-change check.
Give each silver table the cadence of its most frequently updated source (`sources[].cadence`; hourly before daily before weekly), and group the tables into one job per cadence: `<slug>-<cadence>`, environment `dbt-pipeline` (or a PySpark job), cron and catch-up limit from `schedule.cadences.<cadence>`; record `outputs.tables[].cadence` and `outputs.jobs` (`{name, cadence, cron, tables}`). Ask when a table's sources span cadences and the user may want it slower.
Write it all to `outputs` (versions 1) before any code, and show the design as a short table; ask only what is unclear.

### code

One program runs in every job, taking `--cadence <cadence>` to build only that cadence's tables from their sources.
For `dbt_trino` it is there already: `run_layer.py`, `deploy.sh`, `dbt/` (its project, profiles, and the macros of `macros/analytics.sql`: `window_filter`, `clean`, `matches`, `record_json`, `reject_key`, `calendar_days`, the `unique_combination` test) and `tests/conftest.py` with `tests/test_runner.py`, all tested, so read `run_layer.py`'s docstring rather than writing a runner.
It does everything below from `system.yaml`: each table in `outputs.tables` needs `name`, `version`, `sources`, `primary_key`, `description`, `columns` (`name`, `type`, `description`), and with `history: full` its `event_time`, with partitioning its `partition_key` (a list); each rejects table `name`, `version`, `table`, `sources`; each source its `schema` as Trino names the types; each job `name`, `cadence`, `tables` in the order to write them.
You write `dbt/models/`: `sources.yml` over the bronze tables, mapping models, and in `models/silver/` one model per table with that table's name, `{{ config(tags=['<cadence>']) }}` and its columns, one per rejects table (`reject_key`, `reject_reason`, `record`, `arrival_ts`), with `deletes: propagate` a `<table>_deletes` of the rows to remove (their primary key, the event time with `history: full` and every partition column), and `schema.yml` with the data tests of `validate`.
Change the runner only when a task needs code it does not have, and say so in `decisions`.
For `pyspark`, write `silver.py` reading each source with `fg.read()` and inserting each table.
Every silver feature group is created with `get_or_create_feature_group` (Delta, offline, `statistics_config=False` so an insert from a Python job starts no Spark statistics job, primary key as designed, `event_time` only with `history: full`, `partition_key` as decided, `parents=` the bronze feature groups it reads, a description, a description per feature) in the program, so the first run creates it.
Implement the settings (hops-analytics, The layer's settings): the read window starts `late_data.lookback` before `HOPS_START_TIME` (`interval` is the job's own cadence: 1 hour, 1 day or 7 days); the bronze schemas are checked against the recorded ones first (`schema_changes`); rejected rows are counted and the run fails above `quality.max_reject_pct` before silver is written; deletes are propagated when `deletes: propagate`.
The program logs its window, the rows read, written and rejected per table, and each check's result.
A table aggregated from the events of the window, such as sessions from clicks, is read from the lookback too, which holds the start of an entity the run before already wrote: write only the entities that start at least their longest duration after the read start (`var('start_time')`), so a run never writes one from part of its events.
Write unit tests in `tests/` for every task, and run them: for dbt, sample rows in `tests/sample.py` and tests of the tables that `conftest.py`'s `full` and `models` fixtures build from them on DuckDB; for PySpark, pandas or local Spark.
The Terminal has no dbt; run them, from the layer's directory, with `uv run --no-project --python 3.13 --with dbt-duckdb,pandas,pyarrow,pytest,pyyaml python -m pytest -q -p no:cacheprovider tests`.

### backfill

Deploy one job per cadence (`bash deploy.sh` for dbt: it uploads the program, `dbt/` and `system.yaml` and deploys the jobs in `outputs.jobs`), run each once without a window, slowest cadence first (`hops job run <slug>-<cadence> --wait`; before it is scheduled the run gets no window), and check each silver table: row count against its sources, no duplicate primary key (and `event_time` with `history: full`), no nulls in key columns, the rejects counted, and its parents (`hops fg lineage <name>`).
Fix and rerun until the checks pass; record the counts in `outputs`.

### schedule

Schedule each job with catch-up (`hops job schedule <slug>-<cadence> "<schedule.cadences.<cadence>.cron>" --start-time <when the backfill started> --catchup --max-catchup-runs <its max_catchup_runs>`), so the windows continue from the backfill and missed ones are replayed.
The start time is the time that job's backfill run started, not rounded: the first run is the first time the cron fires after it, for the cron interval that ends then, so rows that arrived during the backfill are in it.
The command prints the next run, which with a start in the past is a missed window being replayed; record the first window, in `outputs.jobs`.
With `quality.alert_on_failure`, create a failure alert on each job (`hops alert job create <slug>-<cadence> --receiver <receiver> --status failed --severity critical`; `hops alert receiver list` for the receiver, asking which one when there are several, and recording it).
Tag every silver and rejects feature group `analytics_table` with `{"layer": "silver", "lifecycle": "<layer.lifecycle>"}` (`hops fg add-tag <name> analytics_table --value '...'`).

### verify

For each job, run one window of its cadence (`hops job run <slug>-<cadence> --start-time <t0> --end-time <t1> --wait`) over a stretch of bronze arrivals, check that the rows read are those of the read window and no others, the read window being the scheduled window extended back by the job's lookback (the job's log states the scheduled window, where the read starts and the row counts), that a second run of the same window leaves every silver table unchanged, and that the tags are set.
Jobs of different cadences write different tables, so run them at the same time in one shell, each in the background with its own log, and wait for each by its process id, since a bare `wait` returns 0 whatever the jobs did: `hops job run <hourly job> ... --wait > hourly.log 2>&1 & hourly=$!; hops job run <daily job> ... --wait > daily.log 2>&1 & daily=$!; wait $hourly; h=$?; wait $daily; d=$?; [ $h -eq 0 ] && [ $d -eq 0 ]`, which fails when either job failed. Never poll for them with `pgrep -f`, whose pattern matches the polling shell itself.
`select count(*), to_hex(checksum(row(<columns>))) from <table>` is the same before and after a run that changed nothing.
Run `hops factory system status <slug>` and fix anything it flags.
**Semantic layer.**
If the dbt project in `dbt/` contains `semantic_models:`, register and test `<layer>_silver` as described in the Semantic layer section of **hops-analytics** `references/gold-marts.md`.
Record its `id` from `hops --json semantic show <layer>_silver` in `outputs.semantic_project.id`, and `created: true` there when a build of this layer created it with `hops semantic create`.
Set `outputs.applied_spec` to the spec just built (`sources` names and versions, `tasks`, `extra_tasks`, `engine`, `schedule`, `layer.lifecycle`, `history`, `deletes`, `schema_changes`, `late_data`, `quality`, `freshness`), set `layer.status: built`, and report the silver tables, the job, its schedule and the checks, in a few lines.

### apply

Compare the spec with `outputs.applied_spec`, and read `git log -p -- system.yaml` since the last build or apply commit for why it changed.
Each `additions` entry with `status: pending` (an **Add tables** change request records one) asks for new tables from its sources, described in the user's words: profile those sources, design the tables in 3NF with the rest, and build them as a source added; set the entry's `status: applied` when they are verified.
Show what changed and what each change recomputes (hops-analytics, Changing a layer) as a short table, and ask only when a change is ambiguous.
Set `layer.status: building` and the affected phases back to `pending`, then run them: a lifecycle change retags every silver and rejects feature group; a schedule change reschedules the job; a changed task, extra task, engine or source changes and tests the code, creates the next version of each silver table whose content changes, backfills it over the whole bronze history, switches the job to it, and verifies one window.
Record each new version in `outputs`, and each superseded one in `decisions`; never delete one.
End with `outputs.applied_spec` set to the spec applied and `layer.status: built`, in one commit `[<slug>] apply: <what changed>`.
