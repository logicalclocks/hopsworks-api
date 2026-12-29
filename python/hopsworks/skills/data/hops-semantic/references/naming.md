# Names a compile accepts

The name rules `hops semantic compile` enforces; each issue names its rule and the element, such as `dataset:orders` or `calculation:orders.revenue`.

| Rule | Applies to | A valid name |
|---|---|---|
| `NAMING` | datasets, entities, constellations, saved queries (the file name without `.sql`), and their calculations, relationships, attributes, metrics and roles | starts with a lowercase letter, then lowercase letters, digits and `_`; at most 100 characters |
| `UNIQUE_NAMES` | datasets, entities, constellations and saved queries | one name is one table: a dataset and a saved query, or a dataset and a constellation, cannot share a name |
| `UNIQUE_NAMES` | a dataset's source | is declared in one file only |

- A field name is unique among its table's fields.
- A name has no namespace: `sales.orders` is not a name, since a statement uses `<semantic project>.<table>` to name a table.
- The rules apply to the names a definition declares; a feature with any name is read through an expression, quoted when it is an SQL keyword: `expr: '"from"'`.
- Two semantic projects may use the same names; each statement reads one semantic project.
