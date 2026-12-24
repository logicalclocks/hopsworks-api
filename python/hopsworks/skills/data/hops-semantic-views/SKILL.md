---
name: hops-semantic-views
description: Use when creating or reshaping a semantic view on Hopsworks, the semantic project that agents and Superset users read to answer questions with metrics. Scope it to one business domain and the questions it answers, compose it from datasets joined through relationships, calculations built on calculations (ratios, windows, two-step aggregates), constellations across datasets, entities and saved queries, scaffold it from only the feature groups those need, keep it under 100k tokens so it does not swamp an agent's context window, measure it, and split one that grew too large. Auto-invoke for a semantic view, a metric view, a semantic project meant for agents, dataset, metric or query composition, relationships across datasets, or metric and catalog lists that come back cut. Input the questions and the feature groups that hold the data; output a compiled semantic project sized for agents.
---

# Semantic Views on Hopsworks

A semantic view is one semantic project: the datasets, calculations, relationships, constellations, entities and saved queries that one set of questions needs.
Hopsworks serves it to agents through the `hops semantic` CLI and the MCP tools, and to Superset as a schema of each member's own semantic connection, with one table per dataset, entity, constellation and saved query.
The definition format, compiling and querying are in [hops-semantic](../hops-semantic/SKILL.md); this skill covers what goes in a view and how large it may get.

## Contract
- **Input:** the questions the view answers, and the feature groups that hold the data.
- **Output:** a compiled semantic project under 100k tokens, with saved queries for the common questions.
- **Pre-condition:** the feature groups exist with primary keys and event time ([hops-fg](../../ml/hops-fg/SKILL.md)).

## Smoke-test (cheap pre/post-flight)
```bash
hops semantic list                       # existing views; reuse one whose domain fits before creating another
hops semantic show <name>                # root path, and the build that answers queries
hops semantic metrics <name>             # what an agent sees first
hops semantic catalog <name>             # every field an agent can name
```

## Budget: under 100k tokens per view

Keep each view under 100k tokens, counting what an agent reads to change it and what it reads to query it:
- the definitions under the root path: the `knowledge:` YAML and the saved queries' `.sql` files;
- the discovery lists: metrics, the catalog and the saved queries.

An agent loads these into its context window before it writes a query.
A view larger than that leaves too little room for the question, the query results and the agent's reasoning, and answers degrade well before the window is full.
The MCP tools also cut each list at 50,000 characters and add a line saying so: an agent never sees the metrics or fields past the cut.

Estimate tokens as characters / 3, since YAML and CSV full of snake_case identifiers run at about 3 characters per token: 100k tokens is about 300,000 characters.

## Measure

```bash
hops semantic show sales      # root path /Projects/<project>/<dir>; a terminal or job mounts it at /hopsfs/<dir>
D=/hopsfs/Resources/semantic/sales
{ grep -rlE --include='*.yml' --include='*.yaml' '^knowledge:' "$D"; grep -rlE --include='*.sql' 'metricflow *= *true' "$D"; } \
  | xargs -r cat | wc -c                                              # the definitions
for list in metrics catalog saved-queries; do
  printf '%-14s' "$list"; hops semantic "$list" sales --json | wc -c   # keep each list under 50,000
done
```

Add the definitions and the three lists, and divide by 3.
The `--json` lists are larger than the CSV the MCP tools return, so the estimate errs on the safe side.
Measure again after every change that adds datasets, calculations or relationships.

## Composition

A view composes at three levels; YAML and the rules for each: [references/composition.md](references/composition.md).
- **Tables:** datasets connect through relationships, read across as `customer.country` with no join written; constellations put metrics of unrelated datasets side by side on shared roles; entities compose one business object from several datasets.
- **Calculations:** a metric reads other metrics with `AGG()`, for ratios, differences, windows and two-step aggregates, within a dataset or across a constellation's facts.
- **Queries:** one statement reads several metrics, fields across relationships, and saved queries as tables.

| Capability | On Hopsworks |
| --- | --- |
| Derived metrics from existing metrics | Yes, `AGG(a) / AGG(b)` in a calculation or a constellation metric |
| Derived metrics across logical tables | Yes, a constellation's metrics over its facts' calculations |
| Derived metrics referencing other derived metrics | Yes, `AGG()` reads any metric of the table, derived ones included |
| Relationships between tables | Yes, `relationships:` on datasets, many-to-one or one-to-many, to datasets, entities or constellations |
| Automatic joins | Yes, a `<relationship>.<field>` path adds the joins, to any depth, without double counting across one-to-many |
| Semantic view built directly on another semantic view | No; a semantic project reads only the files under its root, and a dataset can be declared in several views |
| Query multiple datasets together | Yes, across relationships, or through a constellation |
| Reuse semantic query results as input | Yes: a saved query is a table that statements read, and its export writes it into a feature group a dataset can read |

Composition keeps a view small: one shared `customers` dataset reached through each fact's `customer` relationship serves every fact, and a ratio replaces a second copy of the data it is computed from.

## Scope a view

- **One view per business domain or team** (sales, finance, support), named after it, rather than one per warehouse or data source.
  The Factory's gold layers already work this way: each data mart registers as its own semantic project ([hops-analytics](../hops-analytics/SKILL.md)).
- **Start from the questions.** Write down the 10 to 20 questions the view answers, then add only the datasets and metrics they need.
- **Only the feature groups those metrics read**, plus the ones their breakdowns reach through relationships: `hops semantic init sales --from-fg orders --from-fg customers` with nothing else.
- **Narrow feature groups.** The catalog lists every feature of each dataset's feature group, so a wide one costs its width on every read; prefer a gold table with the columns people group and filter by.
- **Relationships only for the paths the questions use.**
- **One calculation per measure and filter that matters.** `revenue` grouped by `customer.region` answers what `revenue_eu` and `revenue_us` would, at a fraction of the listing, and `AGG(revenue) FILTER (WHERE ...)` narrows it in a query.
- **Short labels, one-sentence descriptions.** A description that restates the name costs tokens and tells the agent nothing; one that says the unit, the filter, the grain a window needs and when to use the metric earns its place.
- **Saved queries for the most-asked questions.** An agent runs one by name with `run_saved_query`, without discovering the fields first, and Superset gets a table of it.
- **Pages for what fits no single object**, such as which metric answers which question: one short page, which search finds.

## Exports for agents

A saved query with `meta.hopsworks.export` is also a feature group that a job keeps fresh ([hops-semantic](../hops-semantic/SKILL.md), Exports).
`list_exports` tells an agent which saved queries are materialized, under which feature group, and how fresh (`last_run`, `last_status`).
Point feature views, models and pipelines at the export's feature group rather than re-running the saved query; answer a question with `run_saved_query`, which runs the saved query now.

## Split a view that grew too large

- Split by domain into semantic projects with their own root paths.
  Two semantic projects can declare datasets over the same feature group, so a shared table such as customers goes into each view that reads it.
- Move rarely asked metrics into a view of their own rather than deleting them; `hops search <word> --type metric` still finds them across views.
- Compile and measure each view after the split.

## Steps (generic, non-binding)
1. Write down the questions and pick the domain.
2. `hops semantic init <domain> --from-fg <fg> ...` with only the feature groups the questions need.
3. Uncomment only the calculations needed, give them labels and one-sentence descriptions, and add the relationships the questions follow.
   Compose the rest from them: ratios, windows and constellation metrics rather than new copies of the data ([references/composition.md](references/composition.md)).
4. Add saved queries for the top questions ([hops-semantic](../hops-semantic/SKILL.md) has the format).
5. `hops semantic compile <name> --wait`, then `hops semantic test <name>`.
6. Measure; prune or split until the view is under 100k tokens and each list under 50,000 characters.

## Toolset
- **CLI:** `hops semantic init|compile|test|show|metrics|catalog|search|saved-queries`, `hops search --type metric|saved_query`
- **MCP:** `list_semantic_projects`, `list_metrics`, `get_semantic_catalog`, `search_semantic_layer`, `list_saved_queries`, `run_saved_query`, `list_exports`
- **SDK:** `project.get_semantic_layer_api().get_project(<name>)`

## Related skills
- [hops-semantic](../hops-semantic/SKILL.md): the definitions, compiling, querying and tags.
- [hops-superset](../../dashboards/hops-superset/SKILL.md): dashboards on the semantic project's tables in Superset.
- [hops-analytics](../hops-analytics/SKILL.md): gold data marts, one semantic project each.
