---
name: hops-dashboard
description: Use when building, changing or deleting a dashboard with the Dashboard factory (analytics-dashboard), or a code-first dashboard app (a header, a filter bar, KPI tiles with sparklines, metric charts, custom panels and tables defined as files in partials/, metrics/, components/, queries/, pages/, connection.yaml and theme.yaml) served by a FastAPI app with a JavaScript UI and an Ask box whose agent answers questions about the panels the user selects with the project's LLM. Also the factory's Superset kind. Auto-invoke on /hops-factory-analytics-dashboard, "dashboard factory", "custom dashboard", "Ask box", "dashboard_runtime". Input what the dashboard should capture and its data; output a running dashboard and its URL.
---

# Dashboards from the Dashboard factory

The Dashboard factory (`analytics-dashboard`) builds one of two kinds, recorded in `system.yaml` as `dashboard.kind`:

| Kind | What it is | Ask box |
|---|---|---|
| `custom` (default) | A Hopsworks app (`CUSTOM`, FastAPI, `python-agent-pipeline`) serving a JavaScript UI over the dashboard's files | Yes: the user selects panels and asks; the app's agent answers from their data with the project's LLM |
| `superset` | A Superset dashboard, free-form, through an idempotent program (**hops-superset**) | No |

## Contract

- **Input:** what the dashboard captures (header, filter-by, KPIs, metrics, other components) and the tables that feed it: offline feature groups Trino reads, or a semantic project's metrics.
- **Output:** a running app and its URL (`custom`), or a Superset dashboard and its URL (`superset`), recorded in `system.yaml`.
- **Pre-condition:** Trino reads every source (offline materialized); apps can be created (`custom`); Superset answers (`superset`); the LLM gateway has a model for the Ask box (optional: without one the dashboard works and the box says why).

## Smoke-test

```bash
hops fg list                                   # the sources
hops app list                                  # a custom dashboard's app, RUNNING when built
hops superset dashboard list                   # a Superset dashboard
cd <slug>/app && python -m dashboard_runtime.check .. --live   # every panel's query, from the Terminal
```

## The custom dashboard

The system's directory is the dashboard: its files beside the runtime.

```
<slug>/
  partials/     header.md (the header and <Ask />), <slug>-filter-bar.md, <slug>-kpis.md
  metrics/      <source>.yaml     metric definitions over one source
  components/   <chart>.md        custom charts, declarative
  queries/      <name>.sql        saved SQL, one SELECT each
  pages/        <page>.md         dashboard definitions
  connection.yaml  theme.yaml
  app/          the runtime: app.py, dashboard_runtime/, static/, tests/, version.txt
```

The markup, the metric files, components, filters and theme: [references/markup.md](references/markup.md).
Build, deploy, change and delete, and what to record: [references/build.md](references/build.md).
A complete example, the sales overview blueprint with its data generator: [references/sales_overview/](references/sales_overview/README.md).

**`app/` is the runtime, never edited.**
Copy it from `references/dashboard_app/` and change the dashboard only through its files.
A newer skill replaces `app/` whole when its `version.txt` is higher, so a fix to the runtime reaches every built dashboard and no content is overwritten.

**Data:** every panel reads one metrics file.
A SQL source (`source: <query>`) is aggregated by the runtime from row level at the panel's grain, so a distinct count or an average is right at every grain; write the query to return one row per event or entity, never pre-aggregated.
A semantic source (`semantic_project: <name>`, `table: <table>`) is read through `SemanticProject.query()` with one MetricFlow SQL statement at the panel's group-bys and filters, never aggregated again.
A table Trino cannot read is ingested first (the Data ingestion factory).

**The Ask box:** `<Ask />` below the header, a text box with the Ask button on the same line.
Each panel has a Select toggle; the question goes to the agent with the selected panels' rows (computed again on the server with the page's filters) and the filters.
Its one tool reads another panel of the page, with filter values the filter bar offers.
It runs only for a question, at most four rounds.
`ask=false` on a panel keeps it out.
The model is the app's on the project's LLM gateway: the one the app was created with (`--llm`), or the project default.

**Trust model:** the files are the system's code, as `app.py` is.
The browser and the model are not trusted: every filter value must be one the filter bar offers and is a bound parameter, or an escaped literal for a semantic project, whose SQL takes none, every name is checked against the files, there is no free SQL and no JavaScript in content.
As in every Hopsworks app, queries run as the member who started the app, so a member who opens it sees what its starter can read; the Ask box reaches no further than the page.

## The Superset dashboard

Free-form: settle with the user which questions it answers and which charts do (a big number per KPI, a time series on the event time, bars over a low-cardinality category, a table).
Build it as `hops-dashboard-builder` does: a semantic connection first for governed metrics (`hops semantic dashboard`), otherwise a program from **hops-superset**'s `references/dashboard_program.py` at `dashboards/<slug>.py`, run from the Terminal.
Record the dashboard's id in `dashboard.dashboards` and `outputs.dashboards`, so the Factory shows it and `hops factory system delete --assets` removes it.

## Ask the user (only when state is ambiguous)

- Which table and column a KPI or filter reads, when two could.
- A metric's definition (its aggregate, its time column) when the data allows more than one.
- **Before deleting:** the app, the Superset dashboard and the blueprint's generated feature group go with `hops factory system delete <slug> --assets`; the tables the dashboard only reads stay.
  Confirm the system's name first.
