# Building, changing and deleting a dashboard

The steps behind the Dashboard factory's phases.
Run them from the system's directory in the Terminal, where Trino, the semantic layer and Superset are reachable.
`SKILL` below is `/opt/hopsworks-api/python/hopsworks/skills/dashboards/hops-dashboard` in a Terminal.

## data: queries and metrics

1. For each source the requirements name, look at it at the version the requirements record: `hops fg info <name> --version <v>`, `hops fg preview <name> --version <v>`; for a semantic project `hops semantic list` and `hops semantic catalog <name>`, its tables with their metrics, fields and relationships (**hops-semantic**).
   A table Trino cannot read is not a source: stop and say it is ingested first (the Data ingestion factory).
2. Write `queries/<name>.sql`: one row per event or entity, with the columns the metrics aggregate, the time column and every dimension a filter or a breakdown uses.
   Run it once with `hops sql "<query> LIMIT 5"` (**hops-trino-sql**).
3. Write `metrics/<name>.yaml` over it: the time column, the dimensions with their labels, and each metric's `expr`, `format` and a one-line description (the Ask agent reads it).
   For a semantic project, a metrics file naming it, the table, its time field, its metrics and the fields to group and filter by.
4. Record `data.reads` (each feature group with its version, each semantic project), `data.queries` and `data.metrics`.

## build: pages and components

1. Copy the runtime: `cp -r $SKILL/references/dashboard_app app` (on resume or `revise`, replace `app/` whole when `$SKILL/references/dashboard_app/version.txt` is higher than `app/version.txt`; never edit `app/`).
2. Write `connection.yaml` and `theme.yaml` ([markup.md](markup.md)); the blueprint's are a good start.
3. Write `partials/header.md` with the `<Header>` and `<Ask />` right below it, the filter bar and the KPI row as partials, then `pages/<page>.md` from the requirements: one panel per KPI, metric and component the user asked for, in the order they asked.
   A chart the runtime's panels do not draw directly is a component in `components/`.
4. Check, from the system's directory: `(cd app && python -m dashboard_runtime.check)` until it prints `ok`, then `(cd app && python -m dashboard_runtime.check --live)`: every panel returns rows or is reported empty; a failed panel is fixed in its query, metric or page and checked again.
   `app/tests/test_dashboard.py` runs the static check where pytest is installed (the Terminal has none).

## deploy: the app

The app's model is the form's `llm`: `{source: DEFAULT}` or none follows the project default; `{source, id}` is passed as `--llm <source>:<id>`.

The live check above is the check before deploying: the Terminal has no uvicorn to serve the app, and it is not given the gateway's address, so the Ask box is checked on the deployed app.

Look for the app with `hops app info <slug>`.
When there is none, create it:

```bash
hops app create <slug> --path "${PWD#/hopsfs/}/app/app.py" --app-kind custom \
  --entrypoint-command "python app.py" --app-port 8080 --readiness-probe-path /health \
  --environment python-agent-pipeline --no-db-access --start [--llm <source>:<id>]
```

When `outputs.apps` records it with the ID `hops app info <slug>` shows, it is this system's, so update it: the same command with `--overwrite` and without `--start`, then `hops app start <slug>` when its run has ended (`STOPPED`, `FINISHED`, `KILLED`, `FAILED`, or another failure such as `INITIALIZATION_FAILED`) and `hops app redeploy <slug>` otherwise.
An app of that name this system did not create is not its to replace: ask for another name.
When it fails, read `hops app logs <slug>`, fix the cause, and start or redeploy it.

On `python-agent-pipeline` the app's agent is traced by default: each question is kept as a trace (the question, each model call with its tokens, each panel read, the answer) in the project's agent trace feature groups, and the app's page shows them under Traces.
`--no-agent-tracing` turns that off when the request asks for it.

Record `app: {status: met, name, url (hops app url <slug>), environment, llm, agent_tracing, runtime (app/version.txt)}`, `outputs.apps: [{name, id}]` with the ID `hops app info <slug>` shows, and `dashboard: {status: met, kind: custom, pages: [...]}`.

## deploy: the Superset dashboard

Follow `hops-dashboard-builder`'s rules: a semantic connection first for governed metrics (`hops semantic dashboard <project> --table <table> --metric <metric> --title <title>`), otherwise a program at `dashboards/<slug>.py` filled from **hops-superset**'s `references/dashboard_program.py`, run with `python dashboards/<slug>.py`.
Record `dashboard: {status: met, kind: superset, dashboards: [{name, id, url}]}` and `outputs.dashboards: [{name, id}]`.

## verify

Custom: `(cd app && python -m dashboard_runtime.check --live)` again against the deployed data, then `hops app info <slug>` (RUNNING, and its ID).
Then call the deployed app at its pod, since its proxy URL needs a browser login: `POD=$(kubectl get pods -l job-id=<ID> -o name)`, `http://$(kubectl get $POD -o jsonpath='{.status.podIP}'):8080`, where `/api/dashboard` lists no `problems`, every `POST /api/panels/<page>/<panel>` with `{}` answers, `/agent/status` names the model, and `POST /agent/ask` with `{"question", "page", "panels": [<one panel>]}` answers; give the answer's first line in the report.
With agent tracing on, `hops app info <slug>` says the traces are kept and the app's page lists that question under Traces within a minute.
Record `verify: {status: met, last_run: {when, panels, empty, ask}}` with `ask` `answered`, or `no_llm` with what `/agent/status` says and who fixes it (a Data owner sets the project default model under LLM Gateway in the project settings; the app picks it up within five minutes, with no restart).

Superset: `hops superset dashboard info <id>`, and each chart's params against **hops-superset**'s `references/chart_params.md` for its viz type, since a check from the Terminal cannot run a chart as Superset's page does: `chart info` and the MCP service's data and preview tools build their own queries, and pass a chart that breaks the whole dashboard (an aggregate table sorted with `order_by_cols` naming a metric's label fails it with "Found invalid orderby options").
Say in the report that the user should open the dashboard once in the Factory's App view.
Record the same with `ask: none`.

## revise

Change the files the request names (a panel, a metric, a filter, the theme), refresh `app/` by its `version.txt`, check, then redeploy (`hops app redeploy <slug>`) or rerun the Superset program.
The kind stays: another kind is a new system.

## delete

`hops factory system delete <slug> --assets` removes what `outputs` records (the app, the Superset dashboard, the blueprint's generated feature group and job), each by the id recorded beside its name, and nothing else: `data.reads` stays, and so does an app, job or folder that `outputs` does not record, even one named after the slug or in the `app` block.
An app, job or feature group recorded without its id, or whose name another id has now, also stays: it may be one created under that name since.
So record each asset in `outputs` with its id (`hops app info`, `hops job info`, `hops fg info --version`) as soon as the build creates it.
