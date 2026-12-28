# A semantic layer over generated data, built from system.yaml

This directory is a semantic layer on Hopsworks, built by Claude Code or GitHub Copilot running `/hops-semantic-layer <slug>` (a blueprint under the Factory's **From Template > Analytics > Blueprints** in the Hopsworks UI), where `<slug>` is this directory's name.
`system.yaml` is the specification: the generator program and the feature groups it writes, the metric definitions registered as the semantic project, the totals its metrics must reconcile with, the chat app, the jobs and their schedules, and the decisions the build made.
The skills **hops-semantic** (the semantic layer) and **hops-analytics** (the `analytics_table` tag and the layers) describe the parts.

## Only a Data owner builds this layer or changes its app

The chat app queries the semantic layer as each member who opens it, which only a Data owner of the project can set up.
Before a build, or a change to the app, read your role in the project with `hops project list`: when it is not `Data owner`, change nothing and say that a Data owner of the project does it.

## system.yaml always describes the layer as it is

Every change you make to this layer updates `system.yaml` in the same commit, and records why in `decisions`.
`system.yaml` must always reflect what runs: before you finish, check that every table, version, job, schedule, semantic project and app it names is the one that exists, and correct it where it is not.
Commit to this directory only (`git add -A -- .`, `git commit -- .`) and push every commit to the repository in `layer.repo`.
With `layer.repo.url: local` the code stays in Hopsworks: commit, never push.

## The metrics are the contract

The metric definitions in `semantic/models/` are what the semantic layer answers with, through the SDK, the CLI, BI tools and the chat app alike.
A change to a metric compiles before it is committed (`hops semantic compile <name> --wait`), passes `hops semantic test <name>`, and keeps every total in `reconcile` equal to its SQL over the tables; a new metric that has an SQL equivalent gets an entry there.
Never answer a metric question with SQL over the feature groups: query the metric.

## The chat app never runs SQL from the LLM

The LLM writes a small JSON plan; `app/translator.py` checks every name in it against the semantic project's catalog, writes the MetricFlow SQL itself with the filter values as typed literals, and has the gateway compile the statement before it runs.
Keep it that way: the model sees the question and the catalog, with the values of the small text fields, never a query's result or the engine's error text, and nothing it writes reaches the gateway as SQL.
Every query runs as the member who asks: the app is created with `--semantic-access`, which only a Data owner of the project can turn on, reads their token from `X-Hopsworks-User-Token` on each request and binds the semantic project to it with `for_member`, and answers 401 without one, as to a public-link visitor.
Never query the semantic layer with the app's own login, never keep or log the token, and never keep rows or sampled field values where another member's request, or the catalog of another build, can read them.
The LLM is the model Hopsworks gives the app on the project's LLM gateway, the one picked for the app (`app.llm` in `system.yaml`) or the project default model, which the app calls with its own serving key: no endpoint or API key is set in the account or in this directory.

## Incremental runs

The daily job writes only the days of the window `[HOPS_START_TIME, HOPS_END_TIME)` that Hopsworks injects into the run.
Every row is a function of its day, so a replayed day rewrites the same rows.
A run without the variables writes the last full day.

## Logs stay out of the repository

Never write a log file or a directory of logs into this directory: logs are not checked in.

- The jobs log to stdout and stderr, which Hopsworks archives in the project's `Logs` dataset; never redirect them into a file here.
- Programs you run in the terminal for this layer write their logs to `${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>/`; create it with `mkdir -p` first.
- Read job logs with `hops job logs <job> --stdout --tail 200`, and an app's with `hops app logs <app>`.
