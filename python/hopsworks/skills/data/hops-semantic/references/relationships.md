# Relationships, constellations, entities and pages

How the tables of a semantic project connect: relationships between datasets, constellations of datasets that share roles, entities composed from several datasets, and markdown pages beside them.
Each block goes under the top-level `knowledge:` key of any file under the root path; files that declare the same object are merged.

## Relationships

A relationship names the target's key and how this dataset computes it.

```yaml
knowledge:
  datasets:
    - name: orders
      source: ref('orders')
      primary_key: [order_id]
      relationships:
        - name: customer                  # many-to-one: binds customers' whole primary key
          target: customers
          key: [{name: customer_id, expr: customer_id}]
        - name: items                     # one-to-many: order_id is only part of order_items' key
          target: order_items
          key: [{name: order_id, expr: order_id}]
    - name: order_items
      source: ref('order_items')
      primary_key: [order_id, line_number]
      relationships:
        - name: order
          target: orders
          key: [{name: order_id, expr: order_id}]
          always_matches: true            # every line has its order
      calculations:
        - name: item_revenue
          expr: SUM(price * quantity)
    - name: customers
      source: ref('customers')
      primary_key: [customer_id]
      relationships:
        - name: region
          target: regions
          key: [{name: country, expr: country}]
    - name: regions
      source: ref('regions')
      primary_key: [country]
```

```sql
-- many-to-one, chained: MetricFlow adds the joins
SELECT customer.region.sales_region AS sales_region, AGG(revenue) FROM orders GROUP BY 1

-- a line item reads its order's date and customer
SELECT DATE_TRUNC('month', order.ordered_at) AS month, order.customer.country AS country, AGG(item_revenue)
FROM order_items GROUP BY 1, 2

-- one-to-many: only inside AGG, and computed without double counting
SELECT customer.country AS country, AGG(order_count), AGG(items.item_revenue) FROM orders GROUP BY 1
```

- A key binding all of the target's `primary_key` makes the relationship many-to-one; any other key makes it one-to-many. `cardinality` declares it, and must agree with the key.
- A field across a many-to-one relationship is read anywhere; across a one-to-many one only inside `AGG`.
- `key[].name` is a key part or field of the target dataset, a key column of a target entity, or a role of a target constellation; `expr` is SQL over this dataset.
- `always_matches: true` says every non-NULL key has a row in the target, like a foreign key, so MetricFlow can read the target's key fields without the join; many-to-one only.
- `target` is looked up among entities, then datasets, then constellations.
- Two relationships may target one dataset under different names, such as `buyer` and `seller` of a `customers` dataset.
- A relationship is itself a field: `PER (order.customer)` and a constellation role read it.

## Constellations

A constellation puts metrics of several datasets side by side, joined on the roles they share: each fact dataset is aggregated on its own, then the results are joined on the roles the query groups by.
Use one for datasets that have no relationship between them, such as orders and web sessions.

```yaml
knowledge:
  constellations:
    - name: engagement
      description: Orders and web sessions by customer and time.
      roles:
        - {name: datetime, datatype: TIMESTAMP}
        - {name: customer, datatype: REF(customers)}
      facts:
        - dataset: orders
          roles:
            - {name: datetime, expr: ordered_at}
            - {name: customer, expr: customer}     # the relationship of orders named customer
        - dataset: sessions
          roles:
            - {name: datetime, expr: started_at}
            - {name: customer, expr: customer}
      metrics:
        - name: order_count
          expr: AGG(orders.order_count)
        - name: session_count
          expr: AGG(sessions.session_count)
        - name: orders_per_session
          label: Orders per session
          expr: CAST(AGG(order_count) AS DOUBLE) / NULLIF(AGG(session_count), 0)
```

```sql
SELECT DATE_TRUNC('month', datetime) AS month, customer.country AS country,
       AGG(order_count), AGG(session_count), AGG(orders_per_session)
FROM engagement
GROUP BY 1, 2
```

- A metric reads a fact's calculations as `AGG(<fact>.<calculation>)` or a fact's columns in an aggregate, `SUM(orders.amount)`, and the constellation's other metrics as `AGG(<metric>)`.
- A role of type `REF(<dataset or entity>)` is provided by a relationship of each fact and is read across, as `customer.country`; another role is a column expression of each fact.
- Declared roles are optional: without them they are inferred from the facts, and with them the facts' expressions are checked against their types.
- `alias` on a fact is the name its metrics read it by, the dataset's name by default.
- `imports: [{constellation: engagement, fields: [datetime, order_count]}]` takes fields of another constellation, so constellations share metrics instead of copying them.
- A constellation has rows only through its facts: read its metrics with `AGG`; `COUNT(*)` over it is refused.
- A constellation and a dataset cannot share a name.

## Entities

An entity is a business object composed from several datasets, queried like a table, with attributes from each source.

```yaml
knowledge:
  entities:
    - name: customer
      description: A customer, from the CRM and their first order.
      key:
        - {name: id, datatype: BIGINT}
      sources:
        - dataset: customers
          'on': customer_id = :id
        - dataset: orders                  # each customer's first order: one row per customer
          'on': customer_id = :id AND customer_order_number = 1
      attributes:
        - name: name
          expr: customers.customer_name
        - name: segment
          expr: customers.segment
        - name: first_channel
          description: The channel of the customer's first order.
          expr: orders.channel
```

```sql
SELECT name, segment, first_channel FROM customer
```

- A relationship or a constellation role targets an entity by its key: `key: [{name: id, expr: customer_id}]`, or `datatype: REF(customer)`, and then reads its attributes as `customer.first_channel`; the compiler joins only the sources a query needs.
- `on` is SQL over the source dataset, with the entity's key as `:<key>`; quote the YAML key as `'on'`.
- Another file can add a source or attributes to the same entity, and everything that targets it gets them.
- `primary_source` names a source that holds every key, so `SELECT ... FROM customer` reads only that one's keys.

## Pages

A page is a markdown document of business context that does not fit on one object, such as which metric answers which question and what to watch out for; search finds it beside the definitions.

```yaml
knowledge:
  pages:
    - path: "*.md"                         # every markdown file next to this one
```

- `path` is relative to the file that declares it, and can be a file, a directory or a glob; each page is named by its path without `.md`.
- Frontmatter sets a page's `label` and `description`.
- A link to an object uses its reference as the URL: `[revenue](calculation:orders:revenue)`, `[orders per session](metric:engagement:orders_per_session)`, `[customer](entity:customer)`.
- Only the `.md` files a `pages:` entry names are read.
