---
name: hops-app-db
description: Use when a Hopsworks Python app or agent deployment needs its own
  database (app state, sessions, agent memory) or wants to query the project's
  online feature store tables with SQL from inside the pod. Explains the
  `MYSQL_*` variables that `db_access` injects, how to resolve the password
  secret, which privileges the connection has, and the RonDB table rules.
  Auto-invoke when user asks how an app connects to a database, where to store
  app state, or how to read the online feature store with SQL. Examples in
  Python (PyMySQL / SQLAlchemy), plain SQL, and Node.js.
---

# App database access — the project's online feature store database

## Concept

Every project owns one MySQL-compatible database on **RonDB**, the online
feature store, named after the project (lowercase). It holds the online feature
group tables (`<fg_name>_<version>`) and it is also where an app keeps its own
tables: sessions, user preferences, agent memory, job results. There is no
separate "app database"; the app and the feature store share the project schema.

The database is **created on demand**. Historically that happened with the first
online feature group; now it also happens when a Python app with `db_access=True`
(the default) or an agent deployment starts. Both get the same five environment
variables, so code written for one works in the other.

## Key facts / rules

### What the pod gets

| Variable | Value |
|---|---|
| `MYSQL_HOST` | internal DNS name of the online feature store MySQL server |
| `MYSQL_PORT` | its port (normally `3306`) |
| `MYSQL_DB` | the project database, `<project_name>` lowercased |
| `MYSQL_USER` | the app's own MySQL user, `hopsapp_<app id>`; for an app created before table registration, the user of the person who **started** it, `<project>_<username>` |
| `MYSQL_PASSWORD_SECRET_NAME` | name of the **Hopsworks secret** holding that user's password (same string as `MYSQL_USER`) |

- The password is never put in the environment. Read the secret named by
  `MYSQL_PASSWORD_SECRET_NAME` through the SDK or the REST API; it is a private
  secret of the starting user, and the pod authenticates as that user with the
  job JWT in `$SECRETS_DIR/token.jwt`, so nothing else has to be configured.
- The variables exist **only inside the pod**. For local development pass an
  explicit URL, or guard on `"MYSQL_HOST" in os.environ`.
- `MYSQL_*` is absent when the online feature store is disabled on the cluster
  or the project has no feature store service, and when the app was created with
  `db_access=False` (`hops app create --no-db-access`). Fail with a clear message
  instead of a `KeyError`.
- Injection happens before the app's own `env_vars`, so an app can override
  `MYSQL_DB` etc. to point at a different database if it must.

### Offline feature groups through Trino (independent of `db_access`)

When Trino is enabled on the cluster, every app also gets the identifiers of
the project's Trino coordinator, so an app in any language can read the
**offline** feature group tables with SQL (the Python SDK does this through
`project.get_trino_api()`, see **hops-trino-sql**). This does not depend on
`db_access`, which is about the online database only: an app created with
`db_access=False` still gets `TRINO_*`.

| Variable | Value |
|---|---|
| `TRINO_HOST` / `TRINO_PORT` | internal DNS name and HTTPS port (`8443`) of the Trino coordinator |
| `TRINO_USER` | `<project>__<username>` of the person who **started** the app (the HDFS username, two underscores) |
| `TRINO_PASSWORD_SECRET_NAME` | name of the **Hopsworks secret** holding that user's Trino password (same string as `TRINO_USER`) |
| `TRINO_SCHEMA` | `<project>_featurestore`, the project's offline feature store schema |

There is deliberately **no `TRINO_CATALOG`**: the catalog depends on each feature
group's format, so pick it in the app.

- Same password rule as MySQL: read the secret through the SDK or the REST API
  with the job JWT. `TRINO_USER` and `MYSQL_USER` are different users with
  different secrets; do not mix them up.
- Tables are `<catalog>.<TRINO_SCHEMA>.<fg_name>_<version>`. The catalog is the
  feature group's format: `delta` for Delta groups, `hudi` for Hudi ones
  (`fg.time_travel_format` in the SDK, or the format shown on the feature group
  page). Either pass `catalog` when creating the client or fully qualify every
  table name. Trino's access rules give the app exactly the starter's project
  role (and the feature stores shared with the project).
- Trino is for scans and aggregations over the lakehouse tables. Primary-key
  lookups belong on the online tables through `MYSQL_*`.
- **Python apps read offline feature groups with the SDK first**
  (`fg.select(...).filter(...).read()`, feature views for batch data, see
  **hops-fg** / **hops-fv**): it knows the format and location and keeps the
  model's transformations. Trino is the extra option for a Python app (ad-hoc
  SQL, joins with other Trino catalogs, `project.get_trino_api()`), and the
  main path for an app in another language.

### TLS to the platform from a non-Python app

`REST_ENDPOINT` and the Trino coordinator serve certificates signed by the
cluster CA, which is not in the image's system bundle. The pod gets the CA as
PEM at `$LIBHDFS_ROOT_CA_BUNDLE`, and `NODE_EXTRA_CA_CERTS` points at the same
file, so Node's `fetch` / `https` verify both with nothing to configure. Other
runtimes pass `$LIBHDFS_ROOT_CA_BUNDLE` as the CA file. Do not point
`SSL_CERT_FILE` or `REQUESTS_CA_BUNDLE` at it: those replace the system bundle
and the app's calls to public HTTPS APIs stop verifying.

### Hopsworks creates and alters the app's tables

An app connects as its own user, which can `SELECT` anything in the project database but cannot create or alter a table.
Hopsworks does that for it, and sets the engine and the storage of every app table.
`app.create_table(name, definition)` registers the table and runs `CREATE TABLE <name> (<definition>)` with `ENGINE=NDBCLUSTER TABLESPACE <ts> STORAGE DISK` appended, which stores the table on disk in RonDB.
`app.create_table(name, definition, in_memory=True)` appends `ENGINE=NDBCLUSTER` alone, which keeps the table in RonDB memory.
Memory storage needs Hopsworks 5.3 on the cluster as well as in the SDK: an earlier SDK has no `in_memory` argument, and an earlier cluster creates the table on disk.
`app.alter_table(name, alteration)` runs `ALTER TABLE <name> <alteration>` and never changes where the table is stored.
The app's user is granted `SELECT`, `INSERT`, `UPDATE`, `DELETE`, `DROP` and `REFERENCES` on its tables (not `CREATE`, `ALTER`, `INDEX`, `CREATE VIEW` or `TRIGGER`):

```python
import os, hopsworks
project = hopsworks.login()
app = project.get_app_api().get_app(os.environ["HOPSWORKS_JOB_NAME"])
NOTES = app.create_table(                    # -> "app_reviews__notes"; a no-op if it exists
    "notes",
    "id BIGINT AUTO_INCREMENT PRIMARY KEY, note TEXT, score DOUBLE, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP",
)
SETTINGS = app.create_table(                 # small and operational: kept in RonDB memory
    "settings", "name VARCHAR(100) PRIMARY KEY, value TEXT", in_memory=True
)
```

Put every column in the definition `create_table` gets, and keep `alter_table` out of the code that runs on every start.
Two sessions of an app starting together can both read the column list before either adds the column, and the second `ALTER` then fails with a duplicate-column error.
A column added after a table shipped is a migration to run once (from a terminal or a one-off job), for the tables an earlier version of the app created:

```python
columns = [c["name"] for c in app.get_table(NOTES)["columns"]]
if "score" not in columns:
    app.alter_table("notes", "ADD COLUMN score DOUBLE")  # through Hopsworks too
```

Choose the storage per table when creating it:

- **On disk, the default**, for a table that grows: chat history, logs, job results.
  Only its primary-key and other indexed columns take RonDB memory.
  It holds a whole extent of the RonDB tablespace (16 MiB in a default installation) for every partition that has a row, so a table of ten rows can take tens of MB of disk, and many small on-disk tables fill the tablespace (MySQL error 1114, `table is full`).
- **In memory, `in_memory=True`**, for a small operational table: settings, a lease, schema versions, a lookup of a few thousand short rows.
  It takes no tablespace, but every column is in RonDB memory, which all projects share with the online feature groups and which the project's RonDB quota bounds where an administrator set one.
- A table keeps the storage it was created with.
  `create_table` on a table that exists is a no-op whatever `in_memory` says, and there is no way to move a table: create a new one and copy the rows.
  `app.get_table(SETTINGS).get("in_memory") is True` says a table is in memory: `get_table` takes the full name, which `create_table` returns, and a cluster before 5.3 leaves `in_memory` out.

- Table names are `<app.table_prefix><name>`, the prefix being
  `app_<app name, lowercased, other characters as _>__` (an app name longer than
  24 characters is cut and ends in a hash, so read `app.table_prefix` or use the
  name `create_table` returns), in lowercase `a-z`, `0-9` and `_`, at most 64
  characters. `create_table` adds the prefix when it
  is missing. A name that already exists as another table (a feature group
  table, say) or belongs to another app is refused.
- The definition is what goes inside the parentheses of `CREATE TABLE`: columns,
  keys, indexes and foreign keys. One that sets `ENGINE`, `TABLESPACE` or
  `STORAGE` is refused (error 130088), for an in-memory table too: `in_memory`
  is the only way to choose the storage. One the database refuses fails with its
  MySQL error (130089). Call `create_table` on every start; it is idempotent.
- `CREATE TABLE` or `ALTER TABLE` run by the app itself fails with MySQL error
  1142 (`command denied`). `app.register_table(name)` reserves a name without
  creating the table.
- Deleting the app **drops its registered tables** (the project database stays).
  Hopsworks only ever drops registered tables, and the app could create nothing
  else.
- The Apps page shows a database icon for an app with tables: each table's
  columns and a preview of its rows. `app.get_tables()`, `app.get_table(name)`
  and `app.preview_table(name)` return the same.
- Who starts the app does not change what it can do; a Data Scientist can start
  it and it still writes its own tables.
- Project members reach the app tables with their own online feature store
  credentials: a Data Scientist can `SELECT`, `INSERT`, `UPDATE` and `DELETE`
  rows of every app table, but not create, alter or drop one; a Data Owner has
  `ALL PRIVILEGES` on the project database.
- Apps created before table registration (`app.managed_db` is False) keep
  connecting as the user who started them, with that user's privileges: a Data
  Owner starter gets `ALL PRIVILEGES` on the project database; a Data Scientist
  starter reads the whole project database, creates no table, and writes the
  rows of the tables a Data Scientist is granted writes on, the registered
  tables of the project's newer apps among them. They have no registered tables
  of their own and none are dropped on delete.

### Table rules on RonDB

- RonDB is MySQL Cluster: app tables are always `ENGINE=NDBCLUSTER`, because
  Hopsworks creates them, with their non-indexed columns on disk unless the
  table was created with `in_memory=True`. RonDB memory is
  shared with every online feature group; primary-key and other indexed columns
  stay in memory in any case, so index only what the app looks rows up by, and
  keep in memory only tables that stay small. The
  Apps page table viewer shows which columns are in memory.
- Always define a `PRIMARY KEY` (NDB adds a hidden one otherwise, which makes
  updates and replication slower).
- Keep rows small: NDB stores at most ~30 000 bytes per row in-row; long
  `VARCHAR` columns count in full. Use `TEXT` / `JSON` / `BLOB` for large values,
  they are stored out of row.
- Prefer creating tables complete; adding foreign keys with `alter_table`
  afterwards is where NDB most often refuses a schema change.
- App tables carry the app's prefix (see above), so they cannot collide with
  feature group tables, which are named `<fg_name>_<version>`.
- Never write into a feature group table directly. Insert through
  `fg.insert()` so the offline store, statistics and validation stay in sync.
  Reading them with SQL is fine and is the fastest way to serve a dashboard.
- `hops sql` / Trino queries the **offline** lakehouse tables, not this database.

## Python

`PyMySQL` and SQLAlchemy ship with the `hopsworks` package, so nothing extra is
needed in `python-app-pipeline`.

```python
# db.py — one helper shared by Streamlit / FastAPI apps and agents
import os
import hopsworks
import pymysql
from sqlalchemy.engine import URL

def mysql_settings() -> dict:
    try:
        host, db, user = (os.environ["MYSQL_HOST"], os.environ["MYSQL_DB"], os.environ["MYSQL_USER"])
    except KeyError as err:
        raise RuntimeError(
            f"{err.args[0]} is not set: the app was created with db_access=False, "
            "or this is not running inside a Hopsworks app/agent pod."
        ) from err
    password = os.environ.get("MYSQL_PASSWORD")          # explicit override, e.g. local dev
    if password is None:
        hopsworks.login()                                # in-cluster: JWT + certs, no prompt
        password = hopsworks.get_secrets_api().get(os.environ["MYSQL_PASSWORD_SECRET_NAME"])
    return dict(host=host, port=int(os.environ.get("MYSQL_PORT", "3306")),
                user=user, password=password, database=db)

def connect() -> pymysql.Connection:
    return pymysql.connect(**mysql_settings(), autocommit=True,
                           cursorclass=pymysql.cursors.DictCursor)

def sqlalchemy_url() -> URL:
    # URL.create, not an f-string: the password is random and may contain @ / : #
    s = mysql_settings()
    return URL.create("mysql+pymysql", username=s["user"], password=s["password"],
                      host=s["host"], port=s["port"], database=s["database"])
```

Plain PyMySQL:

```python
from db import connect

# app as above; create_table returns the full name and is a no-op once the table exists.
NOTES = app.create_table("notes", """
    id         BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_email VARCHAR(255) NOT NULL,
    note       TEXT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
""")
with connect() as conn, conn.cursor() as cur:
    cur.execute(f"INSERT INTO {NOTES} (user_email, note) VALUES (%s, %s)", (email, note))
    cur.execute(f"SELECT * FROM {NOTES} ORDER BY created_at DESC LIMIT 20")
    rows = cur.fetchall()
```

SQLAlchemy, cached once per Streamlit process (the secret lookup is a REST call,
do not repeat it on every rerun):

```python
import streamlit as st
from sqlalchemy import create_engine, text
from db import sqlalchemy_url

@st.cache_resource
def get_engine():
    return create_engine(sqlalchemy_url(), pool_pre_ping=True, pool_recycle=1800)

@st.cache_data(ttl=60)
def latest_transactions(n: int = 100):
    with get_engine().connect() as conn:          # read the online FG table directly
        return conn.execute(text("SELECT * FROM transactions_1 ORDER BY event_time DESC LIMIT :n"),
                            {"n": n}).mappings().all()
```

Agents: `hopsworks_agent_protocol.ManagedMemoryService()` already reads these
variables (see **hops-agent-deployment**); the helper above is the same logic for
an app's own tables.

## SQL

The statements the app runs. Its tables are created through Hopsworks (see
above), from a definition such as this one for `app_dashboard__settings`:
`user_email VARCHAR(255) NOT NULL, settings JSON NOT NULL, updated_at TIMESTAMP NOT
NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, PRIMARY KEY
(user_email)`. An app created before table registration and started by a Data
Scientist can only read.

```sql

-- upsert
INSERT INTO app_dashboard__settings (user_email, settings) VALUES (?, ?)
  ON DUPLICATE KEY UPDATE settings = VALUES(settings);

-- read an online feature group (table = <fg_name>_<version>); primary-key lookups are the fast path
SELECT * FROM transactions_1 WHERE cc_num = ?;

-- what is in the project database
SHOW TABLES;
```

Reading feature group tables by their primary key is what the online store is
built for; large scans and aggregations belong in Trino over the offline tables
(**hops-trino-sql**).

## Node.js

A custom app (`app_kind="CUSTOM"`) can run Node. Two prerequisites:

1. **Node in the environment.** `python-app-pipeline` is a Python image; if
   `node` is not on the path, clone the environment and add the pip-installable
   `nodejs-bin` to its `app-requirements.txt` (see **hops-environments**), or
   build a custom image.
2. **The password.** `@hopsworks/app`, pre-installed in `python-app-pipeline`
   (no `package.json` entry needed), resolves it: `mysqlConfig()` returns
   `{ host, port, user, password, database }` for `mysql2`, reading the secret
   over the REST API with the job JWT. The module's full API, local-development
   pattern and what it does underneath are in
   [references/nodejs_hopsworks_app.md](references/nodejs_hopsworks_app.md).
   Resolving the password with the Python SDK in the entrypoint and handing it
   to Node as `MYSQL_PASSWORD` also works and is honoured by `mysqlConfig()`.

```python
node_app = apps.create_app(
    name="node_api",
    app_kind="CUSTOM",
    git_url="https://github.com/<org>/<repo>.git",
    git_provider="GitHub",
    entrypoint_command='bash -lc "npm ci --omit=dev && exec node server.js"',
    app_port=8080,
    environment="node-app-env",     # the clone that has node
)
```

```js
// server.js — mysql2 pool over the injected variables; bind to 0.0.0.0:$APP_PORT
import express from "express";
import mysql from "mysql2/promise";
import { mysqlConfig, createTable } from "@hopsworks/app";   // throws a HopsworksEnvError naming the missing MYSQL_* variable

const pool = mysql.createPool({ ...(await mysqlConfig()), waitForConnections: true, connectionLimit: 5 });
const NOTES = await createTable("notes",                            // "app_node_api__notes"; idempotent, on disk
  "id BIGINT AUTO_INCREMENT PRIMARY KEY, note TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP");

const app = express();
app.use(express.json());

app.get("/", (_req, res) => res.json({ status: "ok" }));          // readiness probe (custom apps probe "/")

app.get("/api/transactions/:ccNum", async (req, res) => {          // online FG table <fg>_<version>
  const [rows] = await pool.execute("SELECT * FROM transactions_1 WHERE cc_num = ?", [req.params.ccNum]);
  res.json(rows);
});

app.post("/api/notes", async (req, res) => {                        // the app's registered table
  await pool.execute(`INSERT INTO ${NOTES} (note) VALUES (?)`, [req.body.note]);
  res.status(201).end();
});

app.listen(Number(process.env.APP_PORT), "0.0.0.0");
```

`package.json` needs `express` and `mysql2` (`"type": "module"` for the
top-level `await`; CommonJS can `require("@hopsworks/app")` instead). Because
the browser reaches the app under the Hopsworks proxy mount, build client-side
URLs relative to the mount and route on path suffixes, not on an exact `/`
(**hops-app**, "Routing and readiness").

### Offline feature groups from Node.js with Trino

`@hopsworks/app` speaks the Trino REST protocol with the `TRINO_*` variables:
`trinoClient({ catalog })` returns an authenticated client (the password is the
Hopsworks secret named by `TRINO_PASSWORD_SECRET_NAME`, read once over REST with
the job JWT), `query()` collects a result as `[{ column: value }]`,
`streamQuery()` yields rows page by page for large results and cancels the
query if you leave the loop early, and `featureGroupTable()` builds a fully
qualified name. Integers above 2^53 arrive as `BigInt`, never rounded (full reference:
[references/nodejs_hopsworks_app.md](references/nodejs_hopsworks_app.md)).
`NODE_EXTRA_CA_CERTS` already makes the coordinator's certificate trusted.

```js
// trino.js — one client per process; creating it is the one REST call for the secret
import { trinoClient, query, streamQuery, featureGroupTable } from "@hopsworks/app";

export const trino = await trinoClient({ catalog: "delta" });   // the feature groups' format: delta or hudi

// offline feature group table <fg_name>_<version> in the project schema; filter on the partition key
const recent = await query(trino,
  `SELECT cc_num, amount, event_time FROM transactions_1 WHERE event_time >= DATE '2025-01-01' LIMIT 100`);

// a Hudi group, or a shared feature store, through a fully qualified name
const shared = await query(trino,
  `SELECT count(*) AS n FROM ${featureGroupTable("transactions", 1, { catalog: "hudi", schema: "other_featurestore" })}`);

// large results: constant memory
for await (const row of streamQuery(trino, "SELECT * FROM transactions_1")) process(row);
```

Quote identifiers with double quotes and never interpolate user input into the
SQL text; Trino's HTTP protocol has no bound parameters, so validate values
first. Outside a pod the functions throw a `HopsworksEnvError` naming the
missing variable, so guard local development on `inHopsworks()`.

## Commands / API

```bash
hops app create <name> --path /Projects/<p>/Users/<u>/app.py --start   # db access on by default
hops app create <name> ... --no-db-access                              # opt out
hops app info <name>                                                   # "Database access" row
```

```python
apps.create_app(name=..., app_path=..., db_access=True)   # default
app.db_access
```

## Docs

- Online feature store / RonDB: https://docs.hopsworks.ai/latest/concepts/fs/feature_group/fg_overview/
- Secrets API: https://docs.hopsworks.ai/latest/user_guides/projects/secrets/create_secret/

## Related skills

- **hops-app** — writing, creating and running the app that uses this database.
- **hops-agent-deployment** — agent deployments get the same variables; `ManagedMemoryService` uses them.
- **hops-fg** / **hops-fv** — write features through the SDK, never straight into the online tables.
- **hops-trino-sql** — SQL over the offline tables for scans and aggregations.
- **hops-environments** — clone `python-app-pipeline` to add Node or extra drivers.
