---
description: Hopsworks bronze layer builder. Builds the bronze analytics layer of generated data that system.yaml describes, from its generator program to offline Delta feature groups tagged bronze, backfilled once and written by scheduled jobs, with the generator's semantic layer and Superset dashboard when it has them. Phases can be run alone.
argument-hint: "[<slug>] [code|backfill|semantic|dashboard|schedule|verify]"
---

You are running `/hops-bronze` with arguments: `$ARGUMENTS`

Already known, no need to look again before the first question:
- Layers here (`system.yaml` alone: this directory is the layer): !`ls -d system.yaml */system.yaml 2>/dev/null | head -5 || true`
- UTC now: !`date -u +%FT%H:%MZ`
- Feature groups: !`hops fg list 2>&1 | head -40`
- Python environments: !`hops env list 2>&1 | head -20`

## Dispatch

| First word | Do |
| --- | --- |
| the slug of a layer above | work on that layer: carry out its pending change requests, then resume it from its first phase that is not `done` (the Factory and `hops factory run analytics-bronze` start the build this way) |
| none | with a `system.yaml` above: resume it from its first phase that is not `done`; without one: reply that the Factory's **From Template > Analytics > Blueprints**, or `hops factory run analytics-bronze --preset <example>`, record a layer first, and stop |
| `code`, `backfill`, `semantic`, `dashboard`, `schedule`, `verify` | that phase, then every later phase that is not `done` |

Load **hops-analytics** first (the `analytics_table` tag and the layers built on bronze), and **hops-job** and **hops-fg** before deploying a job or checking a feature group.
A layer with a `semantic_project` also loads **hops-semantic** for its `semantic` phase, and one with a `dashboard` **hops-superset** for its `dashboard` phase; `phases` in `system.yaml` lists the phases the layer has, in order.
Find a skill at `.claude/skills/<name>/` in the repository, else `~/.claude/skills/<name>/` (in a Hopsworks terminal that links to `/opt/hops/agent-skills/`).

**Where it runs.** The Factory starts Claude Code in the layer's directory, `<slug>/`, so it reads the layer's `AGENTS.md`; every `<slug>/<path>` here is `<path>` in the current directory.

## Rules

- **Change requests.** A `changes` entry with `status: pending` in `system.yaml` is a change the Factory recorded: before anything else, carry out each, oldest first, following its `instructions` with its `answers`, then set its `status: done` and `finished` (UTC), or `status: failed` with a `reason`, and commit `[<slug>] <label>`. Delete a job or a feature group only with `hops factory system delete-assets <slug> --job <name> --table <name>:<version>`, before removing it from `system.yaml`: it refuses what the system reads, what another system names, a version of a table this `system.yaml` records that it does not list, and anything neither in this `system.yaml` nor carrying the slug.
- **system.yaml is the record.** Set `layer.status` to `building` when you start and `built` or `failed` when you end; set each phase's `status`, `started` and `finished` (UTC, from `date -u`) as it runs, and `progress.now` to one line on what you are doing. The Factory reads it every few seconds.
- **The generator is given.** `generator.program` was copied from the hops-analytics references and its tests are in `tests/`. Run it as it is; change it only to fix a failure, recording the fix and why in `decisions`.
- **Ask, never guess.** When a feature group the generator writes already exists and was not written by this layer, or the jobs' Python environment is missing, ask with `AskUserQuestion` (one call, up to four questions, two to four concrete options each with the recommended one first). Record every answer and every choice you make yourself in `decisions` (`at`, `by: user` or `by: claude`, `what`, `why`).
- **Commit each phase** in the layer's git work tree: `[<slug>] <phase>: <what>`, `system.yaml` with the code.
- **The repository.** A `layer.repo.url` of `local` keeps the code in Hopsworks only: commit as below, never add a remote, `gh repo create` or push.
  Otherwise, an analytics pipeline's layers share one work tree, `layer.repo.name` (`hops-<prefix>`, the parent of this directory), and one repository; each layer is a directory in it.
  A `layer.repo.url` with a `layer.repo.provider` is an existing repository the Factory was given (**Create new GitHub repo** unchecked): when the work tree has no `origin`, add that URL as `origin` and, when it has commits, put the work tree's commits on its history as below; for `gitlab`, `bitbucket` or `git` use git alone (no `gh`; access is a token for that host in Hopsworks Account Settings, Git providers, or an SSH key it accepts, and when `git ls-remote origin` fails say which fixes it and keep committing locally).
  With no `layer.repo.url`, a new private GitHub repository: when the work tree already has an `origin`, record its URL; else when `gh repo view <layer.repo.name>` finds the repository, add it as `origin` and put the work tree's commits on its history (`git fetch origin` then `git rebase origin/<its default branch>`; the work tree was started fresh, and each layer's commits touch only its own directory); else, with GitHub access, create it (`gh repo create <layer.repo.name> --private --source .. --remote origin`, then the first push, `git push -u origin HEAD`). GitHub access is the `gh` login (`gh auth status`), or else a GitHub token saved in Hopsworks Account Settings (Git providers): `export GH_TOKEN="$(hops factory github-token)"` in each shell that runs `gh`, never printed and never run without capturing its output; non-empty, `gh` works with it and git pushes with the same credential. When `layer.repo.account` is recorded, it is the GitHub account the Factory showed the user who asked for the new repository, and the repository is created under no other: with the `gh` login, `gh api user --jq .login` must be that account, ignoring case; with the token, every such export is `export GH_TOKEN="$(hops factory github-token --account <layer.repo.account>)"` instead, so the token `gh` is given is the very one that was checked: it is empty unless GitHub says the token is that account's (a token saved or replaced in Account Settings reaches a running terminal within a few minutes, so try again for up to five). With the token, before the first push, `hops factory github-token --remote origin >/dev/null`, with the same `--account <layer.repo.account>` when one is recorded, must succeed: every URL a push to `origin` goes to is an HTTPS URL that git sends that token to. When a check fails, stop and tell the user what the command said on stderr, and never create or push as another account.
  Record the URL as `layer.repo.url`.
  Commit only this layer's directory (`git add -A -- .`, `git commit -m ... -- .`) and push after every commit.
  Without GitHub access, say once that `github-login`, or a GitHub token in Hopsworks Account Settings (Git providers), connects it, and keep committing locally.
- **Logs stay out of the directory**, as `AGENTS.md` says.
- **Never delete** what this build did not create.

## The phases

### code

Run the generator's tests: `python -m pytest -q tests` (`uv pip install pytest` first when it is missing).
Check that none of the feature groups in `tables` exists yet (`hops fg list`), nor the semantic project `semantic_project.name` (`hops semantic list`); one that does and is not this layer's (a feature group tagged `analytics_table` with the `layer` its entry in `tables` gives, `bronze` without one) belongs to someone else: ask before going on, and never write into it.
Check that `generator.environment` is one of the project's Python environments; when it is not, ask which to use.
Create the GitHub repository, as the rules say, and commit.

### backfill

Deploy the backfill job and run it once, waiting for it: `hops job deploy <slug>-backfill <generator.program> --env <generator.environment> --args "<generator.backfill.args>" --run --wait`.
It creates the feature groups in `tables` (offline, Delta), writes the history up to the last midnight (UTC), adds each feature's description and tags each `analytics_table` `{"layer": "<its layer, bronze without one>", "lifecycle": "<layer.lifecycle>"}`.
A scheduled run appends `-start_time <fire instant>` to the program's arguments, which the program accepts and ignores (**hops-job**, Windows and backfill).
When it fails, read its log (`hops job logs <slug>-backfill --stdout --tail 200`, which prints both stdout and stderr), fix the cause, and run it again; a rerun rewrites the same rows.
Check each table: its rows against `tables[].rows` where it has them (the fact tables' rows follow from the others: one per session, per product and hour, per order line) (`hops trino query --catalog delta --schema <project>_featurestore "SELECT count(*) FROM <table>_1"`, the project name lowercased), that it is offline and Delta (`hops fg info <name>`), and its tag (`hops fg tags <name>`).
Record each in `outputs.tables` (`name`, `version`, `cadence`, `primary_key`, `event_time`, `rows`), the job in `outputs.jobs` (`{name, environment, tables}`, no cadence), and the backfill's end in `decisions`.

### semantic

With a `semantic_project`: the metrics are defined in its `path`, a dbt project in this directory, over the fact tables the generator writes, never over the raw bronze tables, which hold duplicate deliveries and every version of a row.
For each grain in `semantic_project.time_spine.grains` (`day` when it names none), unless `hops fg list` shows `time_spine_<grain>`, write it with `hops semantic time-spine create --start <semantic_project.time_spine.start> --end <semantic_project.time_spine.end> --grain <grain>`; `dbt/models/time_spine.yml` declares each.
Register it, `hops semantic create <name> --path "$(pwd)/<semantic_project.path>"`, then `hops semantic compile <name> --wait`; an `INVALID` build lists each issue at its file and line: fix the definitions, record why in `decisions`, and compile again.
Then `hops semantic test <name>`, which runs every metric once on Trino and exits 1 on any failure.
For each metric in `reconcile`, query its total over all time (`hops semantic query <name> --metrics <metric> -o json`) and run its SQL on Trino (`hops trino query --catalog delta --schema <project>_featurestore "<sql>"`, the project name lowercased); the two must be equal, to the cent for money.
A mismatch is a defect in the definitions or the generator: find it, fix it, and reconcile again.
Run the saved queries (`hops semantic saved-queries <name>`, then `hops semantic query <name> --saved-query <saved query> --limit 5`) and check each returns rows.
Record `outputs.semantic_project` (`name`, `id` from `hops --json semantic show <name>`, the serving `build`, the number of `metrics` from `hops semantic metrics <name>`, and `created: true` when a build of this layer created it) and each reconciliation in `outputs.reconciled` (`metric`, `semantic`, `sql`, `match`).

### dashboard

With a `dashboard`: run its program here, `python <dashboard.program>`, which builds the Superset dashboard of the semantic project's metrics, or updates it in place, and prints one JSON line with its `id`, `title`, `url` and the charts that returned no rows (`empty`), exiting 1 when there are any.
Its charts read the semantic layer through the member's semantic connection in Superset, or, where Superset has none, datasets over the metric queries' SQL on Trino; the program picks.
An empty chart is a defect to fix, in the program or the definitions, before going on.
Record it in `outputs.dashboards` as `{name, id, url, script, charts}`, `name` its title in Superset and `id` a number: the layer's delete removes a dashboard by its id while it still has that title.

### schedule

For each cadence in `schedule.cadences`, deploy its job: `hops job deploy <slug>-<cadence> <generator.program> --env <generator.environment> --args "<its args>"`.
Schedule it from the backfill's end, with catch-up, so the windows continue from the history: `hops job schedule <slug>-<cadence> "<its cron>" --start-time <the backfill's end> --catchup --max-catchup-runs <its max_catchup_runs>`.
The hourly job's catch-up then writes today's hours so far, one run each; the daily job first runs at the next midnight.
Record each in `outputs.jobs` (`{name, cadence, cron, environment, tables}`).

### verify

Wait for the first catch-up run of the most frequent cadence to finish (`hops job history <slug>-<cadence>`), then check from its log that it wrote its window and from the table that the rows of that window are there.
Run the daily job once by hand for the last full day only when no daily window has run yet and the user wants it now: it writes yesterday's changes, which the next scheduled run would also write, and a rerun of the same window rewrites the same rows.
Check the duplicate deliveries a silver layer will have to remove, for the clickstream example: `SELECT count(*) - count(DISTINCT click_id) FROM clickstream_clicks_1` (same catalog and schema) is about 0.001% of the clicks.
With a `semantic_project`, reconcile `clicks` and `sessions` again: the hourly runs write the fact tables too, so the totals still agree.
Run `hops factory system status <slug>` and fix anything it flags.
Set `outputs.applied_spec` to the spec just built (`generator`, `tables`, `schedule`, `semantic_project`, `dashboard`, `layer.lifecycle`), set `layer.status: built`, and report the tables with their rows, the jobs with their schedules, the semantic project with its number of metrics and the reconciled totals, the dashboard's URL, and that the bronze tables are ready for a silver layer (**From Template > Analytics > Silver layer**), in a few lines.
