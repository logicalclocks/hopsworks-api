---
description: Hopsworks semantic layer builder. Builds the semantic layer blueprint that system.yaml describes, from its generator program to offline Delta feature groups, the metric definitions registered and compiled as a semantic project whose metric totals reconcile with SQL over the tables, a chat app that turns questions into metric queries through an LLM, and the daily job. Phases can be run alone.
argument-hint: "[<slug>] [code|backfill|semantic|verify|app|schedule]"
---

You are running `/hops-semantic-layer` with arguments: `$ARGUMENTS`

Already known, no need to look again before the first question:
- Layers here (`system.yaml` alone: this directory is the layer): !`ls -d system.yaml */system.yaml 2>/dev/null | head -5 || true`
- UTC now: !`date -u +%FT%H:%MZ`
- Feature groups: !`hops fg list 2>&1 | head -40`
- Semantic projects: !`hops semantic list 2>&1 | head -20`
- Python environments: !`hops env list 2>&1 | head -20`
- Your role in each project, `*` marking this one: !`hops project list 2>&1 | head -20`

**Data owners only.** Check this first, before any phase or change request: the app phase creates the chat app with `--semantic-access`, which only a Data owner of the project can turn on.
When your role in this project is not `Data owner`, change nothing and reply that only a Data owner of the project `<project>` can build this semantic layer, because its chat app queries the semantic layer as each member who opens it, and that a Data owner of the project builds it; then stop.

## Dispatch

| First word | Do |
| --- | --- |
| the slug of a layer above | work on that layer: carry out its pending change requests, then resume it from its first phase that is not `done` (the Factory and `hops factory run analytics-semantic` start the build this way) |
| none | with a `system.yaml` above: resume it from its first phase that is not `done`; without one: reply that the Factory's **From Template > Analytics > Blueprints**, or `hops factory run analytics-semantic --preset <example>`, record a semantic layer first, and stop |
| `code`, `backfill`, `semantic`, `verify`, `app`, `schedule` | that phase, then every later phase that is not `done` |

Load **hops-semantic** first (registering, compiling, testing and querying a semantic project), **hops-analytics** (the `analytics_table` tag), **hops-job** and **hops-fg** before deploying a job or checking a feature group, and **hops-app** before deploying the app.
Find a skill at `.claude/skills/<name>/` in the repository, else `~/.claude/skills/<name>/` (in a Hopsworks terminal that links to `/opt/hops/agent-skills/`).

**Where it runs.** The Factory starts Claude Code in the layer's directory, `<slug>/`, so it reads the layer's `AGENTS.md`; every `<slug>/<path>` here is `<path>` in the current directory.

## Rules

- **Change requests.** A `changes` entry with `status: pending` in `system.yaml` is a change the Factory recorded: before anything else, carry out each, oldest first, following its `instructions` with its `answers`, then set its `status: done` and `finished` (UTC), or `status: failed` with a `reason`, and commit `[<slug>] <label>`. Delete a job or a feature group only with `hops factory system delete-assets <slug> --job <name> --table <name>:<version>`, before removing it from `system.yaml`.
- **system.yaml is the record.** Set `layer.status` to `building` when you start and `built` or `failed` when you end; set each phase's `status`, `started` and `finished` (UTC, from `date -u`) as it runs, and `progress.now` to one line on what you are doing. The Factory reads it every few seconds.
- **The blueprint is given.** The generator, its tests, the metric definitions and the app were copied from the hops-analytics references. Run them as they are; change one only to fix a failure, recording the fix and why in `decisions`.
- **Ask, never guess.** When a feature group the generator writes, the semantic project or the app already exists and was not made by this layer, or a Python environment is missing, ask with `AskUserQuestion` (one call, up to four questions, two to four concrete options each with the recommended one first). Record every answer and every choice you make yourself in `decisions` (`at`, `by: user` or `by: claude`, `what`, `why`).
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

Run the tests of the generator and of the app's translator: `python -m pytest -q tests` (`uv pip install pytest` first when it is missing).
Check that none of the feature groups in `tables` exists yet (`hops fg list`), and that neither the semantic project `semantic_project.name` (`hops semantic list`) nor the app `app.name` (`hops app list`) does; one that does and is not this layer's: ask before going on, and never write into it.
Check that `generator.environment` and `app.environment` are Python environments of the project; when one is not, ask which to use.
Create the repository, as the rules say, and commit.

### backfill

Deploy the backfill job and run it once, waiting for it: `hops job deploy <slug>-backfill <generator.program> --env <generator.environment> --args "<generator.backfill.args> --lifecycle <layer.lifecycle>" --run --wait`.
It creates the feature groups in `tables` (offline, Delta), writes the two years of history up to the last midnight (UTC), adds each feature's description and tags each `analytics_table` `{"layer": "gold", "lifecycle": "<layer.lifecycle>"}`.
A scheduled run appends `-start_time <fire instant>` to the program's arguments, which the program accepts and ignores (**hops-job**, Windows and backfill).
When it fails, read its log (`hops job logs <slug>-backfill --stdout --tail 200`, which prints both stdout and stderr), fix the cause, and run it again; a rerun rewrites the same rows.
Check each table's rows (`hops trino query --catalog delta --schema <project>_featurestore "SELECT count(*) FROM <table>_1"`, the project name lowercased) against the counts the job's log printed, and its tag (`hops fg tags <name>`).
Record each in `outputs.tables` (`name`, `version`, `cadence`, `primary_key`, `event_time`, `rows`), the job in `outputs.jobs` (`{name, environment, tables}`, no cadence), and the backfill's end in `decisions`.

### semantic

The metrics are `knowledge:` YAML and the saved queries `.sql` files in `semantic_project.path`, over the feature groups the generator writes.
Register that directory as the semantic project `semantic_project.name`: `hops semantic create <name> --path "$(pwd)/<semantic_project.path>"`, then `hops semantic compile <name> --wait`.
An `INVALID` build lists each issue at its file and line: fix the definitions, record why in `decisions`, and compile again.
Then `hops semantic test <name>`, which runs every metric once on Trino, compiles every saved query and exits 1 on any failure.
Record `outputs.semantic_project` (`name`, `id` from `hops --json semantic show <name>`, the serving `build`, the number of `metrics` from `hops semantic metrics <name>`, and `created: true` when a build of this layer created it).

### verify

For each metric in `reconcile`, named `<table>.<field>`, query its total over all time (`hops semantic query <name> "SELECT AGG(<field>) AS total FROM <table>" -o json`) and run its SQL on Trino (`hops trino query --catalog delta --schema <project>_featurestore "<sql>"`); the two must be equal, to the cent for money.
Record each in `outputs.reconciled` (`metric`, `semantic`, `sql`, `match`); a mismatch is a defect in the definitions or the generator: find it, fix it, and verify again.
Then run the saved queries (`hops semantic saved-queries <name>`, then `hops semantic query <name> --saved-query <saved query> -o csv | head -3`, its header and first two rows) and two of the app's example questions by hand, as MetricFlow SQL (`app/app.json`, `examples`), checking that each returns rows and that the year-over-year growth for the last full month is about 0.3, the generator's trend.

### app

The chat app's LLM is a model of the project's LLM gateway, which Hopsworks gives the app and the app calls with its own serving key: never ask for an endpoint or an API key, and set no account variable.
`app.llm` in `system.yaml` is the form's pick: `{source: DEFAULT}`, or no `llm` at all, for the project default model, which an app follows without being told, and otherwise `{source, id}` as `ModelServing.get_llm_models()` lists it, which the app is created with as `--llm <source>:<id>`.
Before deploying, run the app here and smoke-test it: `uv pip install -r <app.path>/app-requirements.txt` when a package is missing, `APP_PORT=18080 python <app.path>/app.py &` (a Terminal's own server holds 8080), then with `curl` on `http://localhost:18080`: `/health` answers, and `/api/catalog` answers 401, since a request that did not come through the Hopsworks proxy has no member to read the data as; stop it afterwards.
Deploy the app from this directory, as **hops-app** says for a custom app, after looking for it with `hops app info <app.name>`.
When there is no app of that name, create it with its path relative to the project (the terminal's `/hopsfs/` mount is the project's root, and an app path is not read through it): `hops app create <app.name> --path "${PWD#/hopsfs/}/<app.path>/app.py" --app-kind custom --entrypoint-command "python app.py" --app-port 8080 --readiness-probe-path /health --semantic-access --environment <app.environment> --start`, with `--llm <source>:<id>` when `app.llm` names a model other than the default, adding `app-requirements.txt` to the environment only when **hops-app**'s reuse rule says the environment lacks them.
`--semantic-access` has the proxy hand the app each member's semantic layer token, and the app queries as that member; only a Data owner of the project can turn it on. Never leave it out, and never change the app to query with its own login: each member sees what they can read themselves.
When there is one and `outputs.app` records it as this layer's, update it: run the same `hops app create` with `--overwrite` and without `--start`, so it takes this build's path, environment, LLM and semantic access, then restart it on the files just written, by the state `hops app info` shows: `hops app start <app.name>` when its run has ended (`STOPPED`, `FINISHED`, `KILLED`, `FAILED` or another failure such as `INITIALIZATION_FAILED`), and `hops app redeploy <app.name>` in any other state, such as `RUNNING`, `IDLE` or `REDEPLOYING` (start refuses an app whose run has not ended, and redeploy one whose run has).
When there is one that `outputs.app` does not record as this layer's, it is not this layer's to replace: never create it again with `--overwrite`, and never start, redeploy or stop it; follow the user's answer from the code phase, or ask as the rules say, and when the user picks another name, set `app.name` to it and deploy under that name.
`--start`, `hops app start` and `hops app redeploy` return once the readiness probe on `/health` passes; check that it serves with `hops app info <app.name>` (`kubectl port-forward` is refused in a Hopsworks terminal).
When it fails, read `hops app logs <app.name>`, fix the cause, and start or redeploy it by its state, as above.
Once it serves, ask it as yourself through the proxy, as `hops-analytics/references/semantic-app-check.md` shows: its catalog lists the semantic project's tables, `/api/run` returns rows and `/api/ask` answers.
A 401 saying the app answers only project members means it lacks `--semantic-access`: create it again with `--overwrite`, as above; any other 401 is your session's: log in again.
`llm.configured` in the app's `/api/catalog` answer says whether the model is usable, and `llm.problem` why not.
When it is not, go on, since the app's Build a query form works without an LLM, and say in the report what `llm.problem` says and who fixes it: a cluster administrator publishes the LLM gateway, and a Data owner sets the project default model or registers a provider in the project settings, under LLM Gateway; the app then answers questions within five minutes, with no restart.
Record `outputs.app` (`name`, `id` from `hops --json app info <app.name>`, `url` from `hops app url <app.name>`, and `created: true` when a build of this layer created it).

### schedule

For each cadence in `schedule.cadences`, deploy its job: `hops job deploy <slug>-<cadence> <generator.program> --env <generator.environment> --args "<its args> --lifecycle <layer.lifecycle>"`.
Schedule it from the backfill's end, with catch-up, so the days continue from the history: `hops job schedule <slug>-<cadence> "<its cron>" --start-time <the backfill's end> --catchup --max-catchup-runs <its max_catchup_runs>`.
The catch-up writes the days since the backfill, one run each; wait for the first run (`hops job history <slug>-<cadence>`) and check from its log that it wrote its day.
Record each in `outputs.jobs` (`{name, cadence, cron, environment, tables}`).
Run `hops factory system status <slug>` and fix anything it flags.
Set `outputs.applied_spec` to the spec just built (`generator`, `tables`, `schedule`, `semantic_project`, `app`, `layer.lifecycle`), set `layer.status: built`, and report in a few lines: the tables with their rows, the semantic project with its metrics and the reconciled totals, the app's URL and whether its LLM is configured, and the jobs with their schedules.
