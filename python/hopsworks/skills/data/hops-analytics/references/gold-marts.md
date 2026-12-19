# Gold layers and data marts

A gold layer serves analysts: consumption-ready tables in a Kimball dimensional model, star or snowflake schema, built from silver tables.
It is organised as data marts, each serving one business process for one group of analysts, and each added, changed and deleted on its own, with its own jobs at its own cadence.
One gold layer is one directory, in the GitHub repository it shares with the silver layer it reads (`layer.repo`); every mart's code lives in its directory.

## The data mart's requirements

The Factory's form asks these questions and `system.yaml` records the answers under `marts[].requirements`; `/hops-gold` asks the ones left blank, one `AskUserQuestion` (`ask_user` in GitHub Copilot) call at a time, before designing anything.

| Key | Question |
| --- | --- |
| `analysts` | Who are the analysts this mart serves? |
| `decisions` | What decisions and reports will it support? |
| `approver` | Who approves the business definitions (metrics, grain, filters)? |
| `existing_tables` | Do suitable facts or dimensions already exist? The build lists the gold tables of every mart in the project and suggests reusing or extending them before creating new ones from silver. |
| `grain.represents` | What exactly does one row represent? |
| `grain.identifier` | What uniquely identifies a row? |
| `grain.type` | `transaction` (individual events), `periodic_snapshot`, or `accumulating_snapshot`, or an aggregate of one of these. |
| `metrics` | Each metric's exact formula, exclusions, filters, currency and unit. |
| `cadence`, `freshness_hours` | How often the mart is refreshed, and how stale it may be. |
| `late_data` | How late arrivals, updates and deletes from silver are processed. |
| `restate` | Whether a correction restates results already published, or only changes results from now on. |
| `invariants` | The invariants and edge cases the tests must cover. |
| `on_check_failure` | `fail` the run and publish nothing, `quarantine` the failing rows, or `warn` and publish. |
| `access` | Who may read which rows and columns. |
| `share` | Whether the mart is shared with other projects, and which. |
| `dashboards` | The dashboards to build from the mart, in plain text: for each, who reads it, the questions it answers, and the charts and filters wanted. Empty for none. |

### Verification: how the user knows the mart is right

These three are the mart's acceptance tests, and the mart is not `built` until each one passes on the cluster.

| Key | Question |
| --- | --- |
| `example_queries` | Example questions with the answers the user expects, in plain English ("revenue in Europe in the first week of 2024 is about 1.2M EUR"). The build turns each into SQL over the mart and checks the answer. |
| `reconcile` | Totals that must reconcile, and with what. Suggestions: the fact's row count equals the silver rows at its grain for the same window; each additive measure's total equals the silver total it is computed from; distinct dimension keys equal the distinct silver entities; a monthly total is within a stated tolerance of an existing report or source system. |
| `refresh_checks` | Proof that refreshes and reruns behave. Suggestions: rerunning a window leaves every table unchanged; a refresh writes only the new window's rows; a late-arriving silver row updates the period it belongs to (or not, as `restate` says); a backfill over the whole history equals the sum of incremental runs. |

## Modeling

- **Facts** hold measurements at the declared grain, keyed by the dimensions' surrogate keys and the event or snapshot time; additive measures are stored, ratios are computed from stored numerators and denominators.
- **Dimensions** hold descriptive attributes, with a surrogate key; slowly changing attributes the analysts filter history by are type 2 (`valid_from`, `valid_to`, `is_current`), the rest type 1.
- **Star schema**: each dimension is one denormalized table. **Snowflake schema**: dimensions normalized into their hierarchies (product to category), as the layer's `modeling` says.
- **Conformed dimensions** (customer, product, date) are built once in the layer and shared: a mart that needs one reads it and lists it with `shared: true`.
- A date dimension is generated, not derived from the data.

## Standards

Every mart follows the layer's `standards`; the Factory proposes these, and the user may edit them:

- **Naming**: `fct_<process>` for facts, `dim_<entity>` for dimensions, `agg_<process>_<grain>` for aggregates, snake case, the business's terms; never the name of an existing feature group.
- **Modeling**: one declared grain per fact; surrogate keys on every dimension; no measure without a unit; no nulls in foreign keys (an "unknown" dimension member instead).
- **Documentation**: every table and column has a description, every metric its formula in the feature group description, and the mart's `README.md` in the repository lists its tables, grain, metrics, owner and approver.
- **Quality**: dbt tests (or Great Expectations) for keys, not-null foreign keys, accepted values and the mart's invariants; the reconciliation checks run on every refresh; a check failure is handled as `on_check_failure` says.

## Semantic layer

A mart with metric definitions over its gold tables, `knowledge:` YAML and saved queries in `marts/<mart>/semantic/` (load **hops-semantic**), is registered as the semantic project `<layer>_<mart>`, `<layer>` being the slug and each `-` in either name becoming `_`, unless `hops semantic show <layer>_<mart>` already finds it: `hops semantic create <layer>_<mart> --path <dir>`, with `<dir>` the definitions' HopsFS directory (`$PWD/marts/<mart>/semantic` under the terminal's HopsFS mount, or where the backfill uploaded it from an external client) and the cluster's mandatory semantic project tags as `--tag` when a create is refused for them.
Then `hops semantic test <layer>_<mart>` runs, and the definitions are fixed until every metric runs and every saved query compiles; the mart records `semantic_project: {name, id, path, build, tested, created}`: its `id` from `hops --json semantic show <layer>_<mart>`, the build the test compiled, `tested` in UTC, and `created: true` when a build of this layer created it with `hops semantic create`.
A teardown deletes only a semantic project its layer created.
The definitions stay out of `marts/<mart>/models/`, where dbt would read a saved query as a model.
A mart without definitions registers nothing.
A silver layer with definitions in `semantic/`, beside its dbt project, does the same as one semantic project, `<layer>_silver`, from `$PWD/semantic`, recorded in `outputs.semantic_project`.
A dashboard chart of a metric the semantic project defines reads it as hops-superset's "Metrics from the semantic layer" says.

## Dashboards

The last phase of a mart, `dashboards`, builds the Superset dashboards its `dashboards` requirement describes, over the mart's gold tables, once the mart is verified; with the requirement empty it is done at once, with nothing built.
Each dashboard is a program in the mart's directory, `marts/<mart>/dashboards/<name>.py`, that creates it or updates it in place (hops-superset), so a rerun keeps its id and URL; the mart records each as `dashboards: [{name, id, url, script, charts}]`.
A dashboard's charts read the gold tables through Trino, so every number it shows is one the mart's verification already checked.

## Jobs

A mart has one job per cadence it needs, `<slug>-<mart>-<cadence>`, running one program (dbt on Trino by default) that builds that mart's tables for the window, scheduled with catch-up, and reading its silver sources incrementally as the silver layer does.
Each job is listed in the mart's `jobs` with the tables it writes, so a job, and the tables only it writes, can be deleted on their own.
