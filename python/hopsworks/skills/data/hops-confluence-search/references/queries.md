# Confluence page queries

Copy-paste query shapes for the pages table, and a ranked full-text search.
`T` is the table path, as [SKILL.md](../SKILL.md) sets it.

## Query variants

Pages with a label, under a part of the tree:

```bash
duckdb -init /opt/duckdb/init.sql -c "
SELECT title, array_to_string(ancestor_titles, ' / ') AS path, updated_at, web_url
FROM delta_scan('$T')
WHERE list_contains(labels, 'architecture')
  AND list_contains(ancestor_titles, 'Platform')
ORDER BY title LIMIT 30;"
```

Text search with a short excerpt:

```bash
duckdb -init /opt/duckdb/init.sql -c "
SELECT title, web_url,
       substr(body, greatest(strpos(lower(body), 'failover') - 300, 1), 900) AS excerpt
FROM delta_scan('$T')
WHERE body ILIKE '%failover%'
ORDER BY updated_at DESC LIMIT 10;"
```

Recently changed pages and who changed them:

```bash
duckdb -init /opt/duckdb/init.sql -c "
SELECT updated_at, last_modified_by, space_key, title, web_url
FROM delta_scan('$T')
WHERE updated_at >= now() - INTERVAL 14 DAY
ORDER BY updated_at DESC LIMIT 30;"
```

Pages per space and label:

```bash
duckdb -init /opt/duckdb/init.sql -c "
SELECT space_key, unnest(labels) AS label, count(*) AS pages
FROM delta_scan('$T')
GROUP BY ALL ORDER BY pages DESC LIMIT 30;"
```

A whole page, once chosen:

```bash
duckdb -init /opt/duckdb/init.sql -noheader -list -c "
SELECT body FROM delta_scan('$T') WHERE page_id = '123456';"
```

Attachments of matching pages; in a terminal `/Projects/<project>/<path>` is `/hopsfs/<path>`:

```bash
duckdb -init /opt/duckdb/init.sql -c "
SELECT title, unnest(attachments) AS path
FROM delta_scan('$T')
WHERE len(attachments) > 0 AND title ILIKE '%design%'
LIMIT 20;"
```

## Ranked full-text search

`ILIKE` is substring search.
For ranked keyword search, build a BM25 index in a scratch database file once, then query it:

```bash
duckdb -init /opt/duckdb/init.sql /tmp/wiki.duckdb -c "
CREATE OR REPLACE TABLE pages AS
SELECT page_id, space_key, title, web_url, body
FROM delta_scan('$T');
PRAGMA create_fts_index('pages', 'page_id', 'title', 'body', overwrite = 1);"

duckdb -init /opt/duckdb/init.sql /tmp/wiki.duckdb -c "
SELECT space_key, title, web_url, score
FROM (SELECT *, fts_main_pages.match_bm25(page_id, 'incident escalation policy') AS score FROM pages)
WHERE score IS NOT NULL ORDER BY score DESC LIMIT 10;"
```

The scratch file holds a copy of the pages: delete it (`rm /tmp/wiki.duckdb`) when done.
