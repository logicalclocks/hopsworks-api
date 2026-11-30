# The ontology graph

A system's ontology is a relate graph store: a lineage of checkpoints, each a closed relate store with an empty write-ahead log, and a history in the app's tables that accepts one of them at a time as the next generation.
The app publishes each edit, and every job each of its steps, as a new `checkpoint-<id>` directory in `/hopsfs/<SYSTEM_DIR>/relate/graph/`.
A checkpoint never reuses an earlier name and is never written again: a HopsFS mount keeps the file sizes of a path it has read, so a store rewritten under the same path would read back corrupt in a long-lived pod.
That directory also holds uploads that were never accepted and the generations kept after the head, so its newest entry is not the graph: `hops ontology checkpoint <slug>` names the accepted checkpoint.
It keeps the labels and relationship types of NVIDIA Auto-Ontology, whose store these tables were ported from.

## Which directory to read

| Reader | Directory | Holds |
| --- | --- | --- |
| The owner, in whose home the system's directory is | `owner reads` of `hops ontology checkpoint <slug>` | everything below, and what the project's copy leaves out |
| Every other member, Observers included | the newest `checkpoint-<generation>-v<version>-<id>` in `/hopsfs/Resources/ontology/<slug>/graph/` (`members read`) | the labels, properties and relationship types below, and no relationship properties |

The project's copy is built from the accepted generation when a job ends and about 30 s after the app serves an edit, so for that long it can be the generation before.
Its names sort by generation and only complete copies carry them, so the last one listed is the newest; `<version>` is the version of the rules the copy was built under, and each build removes older copies, copies of other versions and those an earlier system of the slug left.
Its `CustomAnalysis` nodes are the analyses the app lists to an Observer: not rejected, with a SQL statement or a structured query.
Both kinds hold `publication.json` beside the store: the system, the generation, the publication time, the graph model (2) and the counts per label and relationship type.

## Nodes

Every node has an `id`; a property whose value is null is absent.

| Label | What it is | Properties in the project's copy |
| --- | --- | --- |
| `Database` | A source database | `name`, `description`, `owner_id`, `connection` (JSON: the Hopsworks data source name and its schema and table filters, no credentials) |
| `Schema` | A schema in a database | `name`, `description`, `owner_id` |
| `Table` | A table or view | `name`, `description`, `description_certified`, `owner_id`, `table_type` |
| `Column` | A column | `name`, `description`, `description_certified`, `data_type`, `ordinal_position` |
| `Term` | A business term | `name`, `description`, `synonyms` (list), `name_certified`, `description_certified`, `owner_id`, `created`, `modified`, `created_by`, `modified_by` |
| `ColumnAttribute` | A term's property, held by a column | `name`, `description`, `datatype`, `source_column`, `term_name`, `table_id`, `certified`, and the four audit properties |
| `SqlAttribute` | A term's property as a reviewed SQL expression, such as a measure | `name`, `description`, `description_suggestion`, `expression`, `source` (`manual`, `sql`, `table`, `bridgeTable`), `certified`, `owner_id`, and the four audit properties |
| `Sql` | A statement seen in the query history | `sql_full_query` |
| `CustomAnalysis` | A saved SQL analysis, or one the ontology suggested | `name`, `description`, `origin`, `state`, `structured_query` |
| `PqlAnalysis` | A saved predictive (PQL) analysis | `name`, `description`, `pql` |
| `Tag` | A label such as `PII` | `name`, and the four audit properties |
| `Acronym` | A glossary acronym | `name`, `description`, `created_at`, `updated_at` |

The owner's checkpoint also has:

- on `Column`, `sample_values`, `distinct_values`, `format`, `is_unique`, `is_nullable` and `distinct_ratio`; on `Table`, `pk` and `is_junction_table`; on `Sql`, its counters (`total_counter`, `last_seen`, `join_count`, `union_count`); on `Term` and `ColumnAttribute`, `source`;
- the labels `Rule` (a tagging rule and its search), `Group` and `Account` (user groups and their members), `TermFamily` and `Zone`, and `Ontology`, the store's record of its schema;
- on every node and relationship, where the fact came from: `src` (such as `source_catalog`, `model`, `person` or `rule`), `src_ref`, `at` (when), `by` (who) and `gen` (the operation that first wrote it).
  The `Ontology` node, the store's record of its schema, is the exception and carries none of them.

## Relationships

| Type | From, to |
| --- | --- |
| `CONTAINS` | `Database` to `Schema`, `Schema` to `Table`, `Table` to `Column` |
| `FOREIGN_KEY` | `Column` to the `Column` it references |
| `SQL` | `Sql` to each `Table` and `Column` it reads |
| `REPRESENTS` | `Table` to the `Term` it holds rows of |
| `HAS_ATTRIBUTE` | `Column` to the `ColumnAttribute` it is an instance of |
| `SEMANTIC_FK` | `Column` to the `ColumnAttribute` on another table it refers to |
| `PROPERTY_OF` | `ColumnAttribute` or `SqlAttribute` to its `Term` |
| `HAS_SQL` | `SqlAttribute` or `CustomAnalysis` to its `Sql` |
| `TAGGED` | `Term`, `Table`, `Column`, `ColumnAttribute` or `SqlAttribute` to a `Tag` |

The owner's checkpoint also has `JOIN` and `UNION` (`Column` to `Column`, seen in the query history, with `refs`; `JOIN` also `Table` to `Table` from an imported model), `APPLIES` (`Rule` to `Tag`), `HAS_MEMBER` (`Group` to `Account`), `MEMBER_OF` (`Term` to `TermFamily`), `NAMES` (`Column` to the `Term` whose entities it names, with its review state) and `ZONE_OF`, and relationship properties such as `TAGGED`'s `tagged_by`, `tagged` and `rule_id`, and `SEMANTIC_FK`'s `use_in_join_paths`.

## Queries

```cypher
// What the graph holds
MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS n ORDER BY label;

// The tables behind a business term, matched on its name or a synonym
MATCH (t:Table)-[:REPRESENTS]->(term:Term)
WHERE toLower(term.name) = 'customer' OR 'customer' IN [s IN term.synonyms | toLower(s)]
RETURN t.name AS table, term.description AS meaning;

// A term's reviewed measures
MATCH (a:SqlAttribute)-[:PROPERTY_OF]->(:Term {name: 'Order'})
RETURN a.name AS measure, a.expression AS sql, a.certified AS certified;

// How two tables join through declared foreign keys
MATCH (:Table {name: 'orders'})-[:CONTAINS]->(c:Column)-[:FOREIGN_KEY]-(k:Column)<-[:CONTAINS]-(t:Table {name: 'customers'})
RETURN c.name AS orders_column, k.name AS customers_column;

// Every column tagged PII, with its table
MATCH (t:Table)-[:CONTAINS]->(c:Column)-[:TAGGED]->(:Tag {name: 'PII'})
RETURN t.name AS table, c.name AS column;

// Tables with no term, leaving out those whose columns are all foreign keys
MATCH (t:Table)
WHERE NOT (t)-[:REPRESENTS]->(:Term)
  AND EXISTS { MATCH (t)-[:CONTAINS]->(c:Column) WHERE NOT (c)-[:FOREIGN_KEY]->(:Column) }
RETURN t.name AS table;
```

From the CLI, end each statement with `;` to run several at once, and add `--json` for rows a script can parse.
