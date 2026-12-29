"""Questions in plain language to MetricFlow SQL, through an LLM, checked before they run.

The LLM sees the semantic project's catalog (each table's metrics and the fields they are grouped
and filtered by, with the values of each text field that has at most `LISTED_VALUES` of them) and
the question, never a query's result, and answers with a small JSON plan: a table, metrics,
group-bys, filters, a time range, an order and a limit. `check` refuses every name the catalog does
not have and a filter value a field does not take, and `statement` writes the plan as MetricFlow
SQL itself: names come only from the catalog and values are written as literals of their field's
type, so nothing the model writes reaches the gateway as SQL. The gateway compiles the statement
(`SemanticProject.sql`) before it runs (`SemanticProject.query`). A plan `check` refuses goes back
to the model once with the reason, and so does a statement the compiler refuses, whose reason names
only definitions and the statement; a query the engine fails goes back with its error code alone,
since the engine's message can quote data.
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import Any, Callable


OPS = ("=", "!=", "<", "<=", ">", ">=", "IN", "NOT IN", "LIKE")
GRAINS = ("day", "week", "month", "quarter", "year")
CHARTS = ("line", "bar", "table", "number")
MAX_METRICS = 6
MAX_LIMIT = 500
DEFAULT_LIMIT = 200
# A text field with at most this many values has them listed in the prompt and checked in filters.
LISTED_VALUES = 60
ATTEMPTS = 2

# The catalog kinds a query selects, groups and filters by name; a role with a target is a reference.
_PLAIN = ("column", "calculation", "attribute", "key", "role")
# Every name the translator writes into a statement matches this, so none needs quoting.
_NAME = re.compile(r"[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)?\Z")
_TRUNC = re.compile(
    r"DATE_TRUNC\(\s*'(?P<grain>[a-z]+)'\s*,\s*(?P<field>[a-z][a-z0-9_.]*)\s*\)\Z",
    re.IGNORECASE,
)
# A window over AGG partitioned by everything but this field compiles only grouped by the field.
_WINDOW_KEY = re.compile(r"PARTITION\s+BY\s+EXCLUDING\s+([a-z][a-z0-9_.]*)", re.IGNORECASE)


@dataclass
class Table:
    """A table of the catalog that has metrics: its metrics, and the fields a query groups and filters them by."""

    name: str
    label: str
    description: str
    metrics: dict[str, dict[str, Any]]
    fields: dict[str, dict[str, Any]]


@dataclass
class Catalog:
    """What a query may name: the tables with metrics, by name."""

    tables: dict[str, Table]
    examples: list[str] = field(default_factory=list)


def _kind_of(datatype: str | None) -> str:
    """A field's Trino type as the translator treats it: time, date, number, boolean or text."""
    name = (datatype or "").lower()
    if name.startswith("timestamp"):
        return "time"
    if name == "date":
        return "date"
    if name.startswith(
        ("bigint", "integer", "smallint", "tinyint", "double", "real", "decimal")
    ):
        return "number"
    if name == "boolean":
        return "boolean"
    return "text"


def _plain_fields(table: dict[str, Any]) -> list[dict[str, Any]]:
    return [
        f
        for f in table.get("fields") or []
        if f.get("kind") in _PLAIN and not f.get("target")
    ]


def _window_key(expr: str | None) -> str | None:
    match = _WINDOW_KEY.search(expr or "")
    return match.group(1) if match else None


def catalog_from(
    answer: dict[str, Any],
    semantic,
    examples: list[str] | None = None,
    values: dict[tuple[str, str], list[str] | None] | None = None,
) -> Catalog:
    """What a query may name, from the semantic project's catalog `answer`, with the values of its small text fields.

    A field across a relationship, or across a role that references a table, is listed one hop
    deep, as `customer.region`. The values of a text field are read through `semantic`, from the
    table that holds it, with one query each. They are rows of data, so they are those its member
    may read: `values` keeps the ones read already, and must never hold another member's, nor
    those of a build other than the one that gave `answer`. Values another build answered with
    are neither listed nor kept.
    """
    served = {t["name"]: t for t in answer["tables"]}
    if values is None:
        values = {}

    def values_of(table: str, name: str) -> list[str] | None:
        if (table, name) not in values:
            try:
                sampled = semantic.execute(
                    f"SELECT DISTINCT {name} FROM {table} ORDER BY 1 LIMIT {LISTED_VALUES + 1}",
                    dataframe_type="python",
                )
            except Exception:  # noqa: BLE001 - a field without listed values is still queried
                sampled = None
            if sampled is not None and sampled.build_id != answer.get("buildId"):
                return None
            rows = None if sampled is None else sampled.rows
            values[(table, name)] = (
                sorted(str(r[name]) for r in rows if r.get(name) is not None)
                if rows is not None and len(rows) <= LISTED_VALUES
                else None
            )
        return values[(table, name)]

    def describe(owner: str, f: dict[str, Any], prefix: str = "") -> dict[str, Any]:
        entry = {
            "label": prefix + (f.get("label") or f["name"]),
            "description": f.get("description") or "",
            "kind": _kind_of(f.get("datatype")),
        }
        if entry["kind"] == "text" and (listed := values_of(owner, f["name"])):
            entry["values"] = listed
        return entry

    tables: dict[str, Table] = {}
    for name, table in served.items():
        metrics = {
            f["name"]: {
                "label": f.get("label") or f["name"],
                "description": f.get("description") or "",
                "window_key": _window_key(f.get("expr")),
            }
            for f in table.get("fields") or []
            if f.get("kind") == "metric"
        }
        if not metrics or not _NAME.match(name):
            continue
        fields = {f["name"]: describe(name, f) for f in _plain_fields(table)}
        for link in table.get("fields") or []:
            target = served.get(link.get("target") or "")
            if target is None:
                continue
            prefix = f"{link.get('label') or link['name']}: "
            for f in _plain_fields(target):
                fields[f"{link['name']}.{f['name']}"] = describe(target["name"], f, prefix)
        tables[name] = Table(
            name,
            table.get("label") or name,
            table.get("description") or "",
            {m: spec for m, spec in metrics.items() if _NAME.match(m)},
            {path: spec for path, spec in fields.items() if _NAME.match(path)},
        )
    return Catalog(tables, examples or [])


def system_prompt(catalog: Catalog, today: date) -> str:
    """The instructions and the catalog, the whole of what the model knows about the data."""
    sections = []
    for name, table in sorted(catalog.tables.items()):
        lines = [f"## {name}: {table.label}. {table.description}".rstrip(), "Metrics:"]
        for metric, m in sorted(table.metrics.items()):
            parts = [f"{m['label']}.", m["description"]]
            if m["window_key"]:
                parts.append(f"Must be grouped by {m['window_key']}.")
            lines.append(f"- {metric}: " + " ".join(p for p in parts if p))
        lines.append("Fields:")
        for path, f in sorted(table.fields.items()):
            line = f"- {path}" + (f": {f['description']}" if f["description"] else ".")
            if f["kind"] == "time":
                line += " A timestamp."
            elif f["kind"] == "date":
                line += " A date."
            if f.get("values"):
                line += f" Values: {', '.join(f['values'])}."
            lines.append(line)
        sections.append("\n".join(lines))
    tables = "\n\n".join(sections)
    return f"""You translate a question about an online shop's sales into one query of its semantic layer.
Today is {today.isoformat()} (UTC). Reply with one JSON object and nothing else.

The tables, each with its metrics and the fields they are grouped and filtered by:

{tables}

The JSON query:
{{"table": "order_items",
  "metrics": ["revenue"],
  "group_by": ["DATE_TRUNC('month', ordered_at)", "customer.region"],
  "filters": [{{"field": "customer.segment", "op": "IN", "value": ["Enterprise"]}}],
  "time_range": {{"field": "ordered_at", "start": "2026-01-01", "end": "2026-06-30"}},
  "order_by": ["-revenue"],
  "limit": 100,
  "chart": "line",
  "explanation": "Net revenue per region and month for enterprise customers in the first half of 2026."}}

Rules:
- One table per query: every metric is one of its metrics, and every group-by and filter one of its fields, exactly as written.
- Group a timestamp by a grain, DATE_TRUNC('<grain>', <field>) with day, week, month, quarter or year; a date may also be grouped as it is. For a trend over time group by the grain the question implies; for a total, leave time out.
- time_range bounds a date or timestamp field of the table, both ends inclusive, as YYYY-MM-DD; null for all time. Resolve "last month", "this year", "last 90 days" or "Q3 2025" from today. A month or quarter that has not ended is partial.
- op is one of {", ".join(OPS)}. IN and NOT IN take a list; LIKE takes a pattern with %. Filter values of fields with listed values must be one of the listed values.
- "Top 5 countries by revenue" is order_by ["-revenue"] and limit 5. order_by names a metric or a group-by of the query.
- chart: line for a trend over time, bar for a comparison of categories, number for a single total, table otherwise.
- A metric described as a share, or from 0 to 1, is a fraction: 0.25 is 25%.
- explanation: one sentence on what the query shows, in the question's terms, naming the time range.
- When no metric fits the question, reply {{"clarify": "<what you can answer instead, naming metrics>"}}.
- A follow-up refines the previous query: keep what it does not change."""


def parse(text: str) -> dict[str, Any]:
    """The JSON object in a model's reply, which may wrap it in prose or a code fence."""
    match = re.search(r"\{.*\}", text or "", re.DOTALL)
    if not match:
        raise ValueError("the reply holds no JSON object")
    reply = json.loads(match.group(0))
    if not isinstance(reply, dict):
        raise ValueError("the reply is not a JSON object")
    return reply


def split_group_by(group_by: str) -> tuple[str, str | None]:
    """A group-by as its field and its grain: `DATE_TRUNC('month', ordered_at)` is `('ordered_at', 'month')`."""
    match = _TRUNC.match(group_by.strip())
    if match:
        return match.group("field"), match.group("grain").lower()
    return group_by.strip(), None


def alias(group_by: str) -> str:
    """The column a group-by is returned as: `customer.region` as customer_region, a month of ordered_at as ordered_at_month."""
    name, grain = split_group_by(group_by)
    return name.replace(".", "_") + (f"_{grain}" if grain else "")


def _iso_date(value: Any, what: str, problems: list[str]) -> str | None:
    if value in (None, ""):
        return None
    try:
        return date.fromisoformat(str(value)[:10]).isoformat()
    except ValueError:
        problems.append(f"{what} {value!r} is not a YYYY-MM-DD date")
        return None


def _canonical(value: Any, values: list[str]) -> Any:
    """A filter value in the field's own spelling, when it matches one ignoring case."""
    by_lower = {v.lower(): v for v in values}
    return by_lower.get(str(value).lower(), value)


def _typed(value: Any, kind: str, name: str, problems: list[str]) -> Any:
    """A filter value as its field's type, with a problem when it is not one."""
    if kind == "number":
        try:
            number = float(value) if not isinstance(value, bool) else math.nan
        except (TypeError, ValueError):
            number = math.nan
        if not math.isfinite(number):
            problems.append(f"{name} takes a number, not {value!r}")
            return value
        return int(number) if number.is_integer() and "." not in str(value) else number
    if kind == "boolean":
        if str(value).lower() not in ("true", "false"):
            problems.append(f"{name} takes true or false, not {value!r}")
            return value
        return str(value).lower() == "true"
    if kind in ("time", "date"):
        return _iso_date(value, name, problems) or value
    return str(value)


def _table_of(query: dict[str, Any], catalog: Catalog, problems: list[str]) -> Table | None:
    """The table the query names, or the one table that has all its metrics when it names none."""
    name = query.get("table")
    if name:
        table = catalog.tables.get(str(name))
        if table is None:
            problems.append(f"unknown table {name!r}")
        return table
    metrics = {str(m) for m in query.get("metrics") or []}
    having = sorted(t.name for t in catalog.tables.values() if metrics <= set(t.metrics))
    if len(having) == 1:
        return catalog.tables[having[0]]
    problems.append(
        f"name the table: {', '.join(having)} all have these metrics"
        if having
        else "no table has all these metrics"
    )
    return None


def check(query: dict[str, Any], catalog: Catalog) -> tuple[dict[str, Any], list[str]]:
    """The query normalized, and what is wrong with it: an empty list means `statement` may write it."""
    problems: list[str] = []
    metrics = query.get("metrics")
    if not isinstance(metrics, list) or not metrics:
        return query, ["metrics must be a non-empty list of metric names"]
    metrics = [str(m) for m in metrics][:MAX_METRICS]
    table = _table_of(query, catalog, problems)
    if table is None:
        return query, problems
    for m in metrics:
        if m not in table.metrics:
            problems.append(f"{table.name} has no metric {m!r}")

    group_by = [str(g).strip() for g in query.get("group_by") or []]
    for g in group_by:
        name, grain = split_group_by(g)
        f = table.fields.get(name)
        if f is None:
            problems.append(f"{table.name} has no field {name!r} to group by")
        elif grain is not None and grain not in GRAINS:
            problems.append(f"{g} has no grain {grain!r}: use one of {', '.join(GRAINS)}")
        elif grain is not None and f["kind"] not in ("time", "date"):
            problems.append(f"{name} is not a date or timestamp and takes no grain")
        elif grain is None and f["kind"] == "time":
            problems.append(
                f"{name} is a timestamp: group by a grain, such as DATE_TRUNC('month', {name})"
            )
    grouped = {split_group_by(g)[0] for g in group_by}
    for m in metrics:
        key = table.metrics.get(m, {}).get("window_key")
        if key and key not in grouped:
            problems.append(
                f"{m} must be grouped by {key}, as it is or by a grain such as DATE_TRUNC('month', {key})"
            )
    columns = [*map(alias, group_by), *metrics]
    if len(set(columns)) < len(columns):
        problems.append("two group-bys or metrics share a column name")

    filters = []
    for f in query.get("filters") or []:
        if not isinstance(f, dict):
            problems.append(f"filter {f!r} is not an object")
            continue
        name, op, value = (
            str(f.get("field", "")),
            str(f.get("op", "")).upper(),
            f.get("value"),
        )
        spec = table.fields.get(name)
        if spec is None:
            problems.append(f"{table.name} has no field {name!r} to filter by")
            continue
        if op not in OPS:
            problems.append(f"filter op {op!r} is not one of {', '.join(OPS)}")
            continue
        if op in ("IN", "NOT IN"):
            value = value if isinstance(value, list) else [value]
            if not value:
                problems.append(f"{op} on {name} needs at least one value")
        elif isinstance(value, list):
            problems.append(f"{op} on {name} takes one value, not a list")
            continue
        if op == "LIKE":
            value = str(value)
        elif isinstance(value, list):
            value = [_typed(v, spec["kind"], name, problems) for v in value]
        else:
            value = _typed(value, spec["kind"], name, problems)
        listed = spec.get("values")
        if listed and op in ("=", "!=", "IN", "NOT IN"):
            value = (
                [_canonical(v, listed) for v in value]
                if isinstance(value, list)
                else _canonical(value, listed)
            )
            unknown = [
                v
                for v in (value if isinstance(value, list) else [value])
                if v not in listed
            ]
            if unknown:
                problems.append(
                    f"{name} has no value {', '.join(map(repr, unknown))}; it takes {', '.join(listed)}"
                )
        filters.append({"field": name, "op": op, "value": value})

    time_range = None
    if isinstance(query.get("time_range"), dict):
        given = query["time_range"]
        start = _iso_date(given.get("start"), "time_range start", problems)
        end = _iso_date(given.get("end"), "time_range end", problems)
        if start and end and start > end:
            problems.append(f"time_range starts {start}, after its end {end}")
        if start or end:
            on = str(given.get("field") or "") or _time_field(table, group_by)
            if table.fields.get(on or "", {}).get("kind") not in ("time", "date"):
                problems.append(
                    f"time_range needs a date or timestamp field of {table.name}"
                    + (f", which {on!r} is not" if on else "")
                )
            time_range = {"field": on, "start": start, "end": end}

    order_by = [str(o).strip() for o in query.get("order_by") or []]
    for o in order_by:
        if o.lstrip("-") not in set(metrics) | set(group_by):
            problems.append(f"order_by {o!r} is not a metric or group-by of the query")
    try:
        limit = int(query.get("limit") or DEFAULT_LIMIT)
    except (TypeError, ValueError):
        limit = DEFAULT_LIMIT
    chart = (
        query.get("chart")
        if query.get("chart") in CHARTS
        else _default_chart(group_by, table)
    )

    return {
        "table": table.name,
        "metrics": metrics,
        "group_by": group_by,
        "filters": filters,
        "time_range": time_range,
        "order_by": order_by,
        "limit": max(1, min(limit, MAX_LIMIT)),
        "chart": chart,
        "explanation": str(query.get("explanation") or ""),
    }, problems


def _is_time(table: Table, group_by: str) -> bool:
    return table.fields.get(split_group_by(group_by)[0], {}).get("kind") in ("time", "date")


def _time_field(table: Table, group_by: list[str]) -> str | None:
    """The field a time range bounds when the query names none: the first date or timestamp it groups by, else the table's first."""
    for g in group_by:
        if _is_time(table, g):
            return split_group_by(g)[0]
    return next((n for n, f in table.fields.items() if f["kind"] in ("time", "date")), None)


def _default_chart(group_by: list[str], table: Table) -> str:
    if any(_is_time(table, g) for g in group_by):
        return "line"
    return "bar" if group_by else "number"


def _literal(value: Any, kind: str) -> str:
    """A checked value as a SQL literal of its field's kind."""
    if kind == "number":
        return repr(value)
    if kind == "boolean":
        return "TRUE" if value else "FALSE"
    if kind == "date":
        return f"DATE '{date.fromisoformat(value).isoformat()}'"
    if kind == "time":
        return f"TIMESTAMP '{date.fromisoformat(value).isoformat()} 00:00:00'"
    return "'" + str(value).replace("'", "''") + "'"


def _period_start(day: str, grain: str | None) -> str:
    """The first day of the period of `grain` that `day` falls in."""
    d = date.fromisoformat(day)
    if grain == "week":
        d -= timedelta(days=d.weekday())
    elif grain == "month":
        d = d.replace(day=1)
    elif grain == "quarter":
        d = d.replace(month=(d.month - 1) // 3 * 3 + 1, day=1)
    elif grain == "year":
        d = d.replace(month=1, day=1)
    return d.isoformat()


def _expression(group_by: str) -> str:
    name, grain = split_group_by(group_by)
    return f"DATE_TRUNC('{grain}', {name})" if grain else name


def statement(query: dict[str, Any], catalog: Catalog) -> str:
    """The checked query as one MetricFlow SQL statement.

    Every name is one `check` found in the catalog and every value a literal of its field's kind.
    A window metric reads the periods before the time range, so the range bounds its result, by
    the group-by of the window's field, rather than the rows it aggregates.
    """
    table = catalog.tables[query["table"]]
    selects = [f"{_expression(g)} AS {alias(g)}" for g in query["group_by"]]
    selects += [f"AGG({m}) AS {m}" for m in query["metrics"]]
    where = []
    for f in query["filters"]:
        kind = table.fields[f["field"]]["kind"]
        if f["op"] in ("IN", "NOT IN"):
            listed = ", ".join(_literal(v, kind) for v in f["value"])
            where.append(f"{f['field']} {f['op']} ({listed})")
        elif f["op"] == "LIKE":
            where.append(f"{f['field']} LIKE {_literal(f['value'], 'text')}")
        else:
            op = "<>" if f["op"] == "!=" else f["op"]
            where.append(f"{f['field']} {op} {_literal(f['value'], kind)}")
    window_keys = [
        table.metrics[m]["window_key"]
        for m in query["metrics"]
        if table.metrics[m]["window_key"]
    ]
    outer = []
    span = query["time_range"]
    if span and window_keys:
        grouped = next(g for g in query["group_by"] if split_group_by(g)[0] == window_keys[0])
        kind = table.fields[window_keys[0]]["kind"]
        if span["start"]:
            start = _period_start(span["start"], split_group_by(grouped)[1])
            outer.append(f"{alias(grouped)} >= {_literal(start, kind)}")
        if span["end"]:
            outer.append(f"{alias(grouped)} <= {_literal(span['end'], kind)}")
    elif span:
        kind = table.fields[span["field"]]["kind"]
        if span["start"]:
            where.append(f"{span['field']} >= {_literal(span['start'], kind)}")
        if span["end"]:
            after = (date.fromisoformat(span["end"]) + timedelta(days=1)).isoformat()
            where.append(f"{span['field']} < {_literal(after, kind)}")
    sql = f"SELECT {', '.join(selects)} FROM {table.name}"
    if where:
        sql += " WHERE " + " AND ".join(where)
    if query["group_by"]:
        sql += " GROUP BY " + ", ".join(str(i + 1) for i in range(len(query["group_by"])))
    if outer:
        columns = [*map(alias, query["group_by"]), *query["metrics"]]
        sql = f"SELECT {', '.join(columns)} FROM ({sql}) AS answer WHERE " + " AND ".join(outer)
    if query["order_by"]:
        sql += " ORDER BY " + ", ".join(
            _column(o.lstrip("-"), query) + (" DESC" if o.startswith("-") else "")
            for o in query["order_by"]
        )
    return f"{sql} LIMIT {query['limit']}"


def _column(name: str, query: dict[str, Any]) -> str:
    return name if name in query["metrics"] else alias(name)


def _result(query: dict[str, Any], sql: str, compiled: str, rows: list[dict]) -> dict[str, Any]:
    names = [*map(alias, query["group_by"]), *query["metrics"]]
    return {
        "columns": [*query["group_by"], *query["metrics"]],
        "rows": [[row.get(n) for n in names] for row in rows],
        "statement": sql,
        "sql": compiled,
    }


def run(query: dict[str, Any], catalog: Catalog, semantic) -> dict[str, Any]:
    """Compile a checked query on the gateway, then run it; raises when the gateway refuses either.

    `semantic` has the semantic project's `sql(statement)` and
    `query(statement, dataframe_type=...)`, as the member who asks. Returns the columns, named as the query's group-bys
    and metrics, the rows in that order, the MetricFlow SQL `statement` and the `sql` it compiled to.
    """
    sql = statement(query, catalog)
    compiled = semantic.sql(sql)
    return _result(query, sql, compiled, semantic.query(sql, dataframe_type="python"))


def messages(
    catalog: Catalog, today: date, question: str, history: list[dict[str, Any]]
) -> list[dict[str, str]]:
    """The conversation sent to the model: the instructions, earlier turns and their queries, the question."""
    turns = [{"role": "system", "content": system_prompt(catalog, today)}]
    for turn in history[-4:]:
        if turn.get("question") and turn.get("query"):
            turns.append({"role": "user", "content": str(turn["question"])})
            turns.append({"role": "assistant", "content": json.dumps(turn["query"])})
    turns.append({"role": "user", "content": question})
    return turns


_AGAIN = " Reply with a corrected JSON query."


def translate(
    llm: Callable[[list[dict[str, str]]], str],
    catalog: Catalog,
    question: str,
    history: list[dict[str, Any]],
    semantic,
    today: date,
) -> dict[str, Any]:
    """Ask the model for a query, check it, compile it and run it; a refused query goes back to the model once.

    `llm` takes chat messages and returns the reply's text; `semantic` is as for `run`. The model
    is told the compiler's `error_msg` for a statement it refuses, and only the `error_code` of a
    query the engine fails. Returns `clarify` with the model's question, or `query` and `result`
    (as `run` returns it), or `error` with the last reason, and `attempts`. Raises when the
    gateway refuses the member's token, which no other query would change.
    """
    turns = messages(catalog, today, question, history)
    shown = ""
    for attempt in range(1, ATTEMPTS + 1):
        reply = llm(turns)
        turns.append({"role": "assistant", "content": reply})
        try:
            raw = parse(reply)
        except (ValueError, json.JSONDecodeError) as err:
            reason = shown = f"Your reply was not one JSON object ({err})."
        else:
            if raw.get("clarify"):
                return {"clarify": str(raw["clarify"]), "attempts": attempt}
            query, problems = check(raw, catalog)
            if problems:
                reason = shown = "The query is invalid: " + "; ".join(problems) + "."
            else:
                result, reason, shown = _ask(query, catalog, semantic)
                if result is not None:
                    return {"query": query, "result": result, "attempts": attempt}
        turns.append({"role": "user", "content": reason + _AGAIN})
    return {"error": shown, "attempts": ATTEMPTS}


def _unauthenticated(err: Exception) -> bool:
    return getattr(err, "status_code", None) == 401


def _ask(
    query: dict[str, Any], catalog: Catalog, semantic
) -> tuple[dict[str, Any] | None, str, str]:
    """As `run`, but a refusal is returned: `(None, the reason for the model, the reason for the person)`."""
    sql = statement(query, catalog)
    try:
        compiled = semantic.sql(sql)
    except Exception as err:  # noqa: BLE001 - any refusal goes back to the model
        if _unauthenticated(err):
            raise
        why = getattr(err, "error_msg", None) or getattr(err, "error_code", None)
        return (
            None,
            "The semantic layer refused the query" + (f": {why}." if why else "."),
            f"The semantic layer refused the query: {err}",
        )
    try:
        rows = semantic.query(sql, dataframe_type="python")
    except Exception as err:  # noqa: BLE001 - any failure goes back to the model
        if _unauthenticated(err):
            raise
        code = getattr(err, "error_code", None)
        # The person asking reads the engine's reason; the model gets the code alone.
        return (
            None,
            "The query failed to run" + (f" ({code})." if code else "."),
            f"The query failed to run: {err}",
        )
    return _result(query, sql, compiled, rows), "", ""
