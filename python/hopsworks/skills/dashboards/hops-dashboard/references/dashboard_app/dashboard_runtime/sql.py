"""One aggregate request over a metrics source, as Trino SQL with bound parameters or as MetricFlow SQL.

Identifiers come from the dashboard's files and are checked and quoted here again; every value a browser
or a model chose (filter values, dates) is a `?` parameter, never part of the SQL text. MetricFlow SQL takes
no parameters, so there each value is written by `literal`, which escapes text and refuses any other type.
A metric's `expr` and a saved query are the dashboard's own code and are used as written.
"""

from __future__ import annotations

import datetime as dt
import decimal
import math
from dataclasses import dataclass, field
from typing import Any

from .content import GRAINS, IDENT


@dataclass
class Aggregate:
    """Metrics of one source, grouped by a time grain and dimensions, with filters and a time range [start, end)."""

    metrics: list[str]
    dimensions: list[str] = field(default_factory=list)
    grain: str | None = None
    where: list[tuple[str, str, list[str]]] = field(default_factory=list)
    start: dt.date | None = None
    end: dt.date | None = None
    by_metric: bool = False
    limit: int = 100


def quote(name: str) -> str:
    """`name` as a quoted Trino identifier; refuses anything but a plain column name."""
    if not IDENT.fullmatch(name):
        raise ValueError(f"{name!r} is not a column name")
    return f'"{name}"'


def aggregate_sql(
    source_sql: str, time: str | None, expressions: dict[str, str], request: Aggregate
) -> tuple[str, list]:
    """The SQL and parameters of `request` over `source_sql`, whose metrics are `expressions` by name.

    The result has a column per grain, dimension and metric, in that order, sorted by them or, with
    `by_metric`, by the first metric descending, and at most `limit + 1` rows, so a cut result shows.
    """
    if request.grain is not None and (request.grain not in GRAINS or not time):
        raise ValueError(f"grain {request.grain!r} needs a time column")
    select: list[str] = []
    if request.grain:
        # The grain is one of GRAINS, so the literal is never caller text.
        select.append(f"date_trunc('{request.grain}', {quote(time)}) AS {quote(request.grain)}")
    select += [quote(d) for d in request.dimensions]
    keys = len(select)
    select += [f"{expressions[m]} AS {quote(m)}" for m in request.metrics]
    conditions, params = _conditions(time, request)
    sql = f"SELECT {', '.join(select)} FROM ({source_sql}) AS src"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    if keys:
        sql += " GROUP BY " + ", ".join(str(i) for i in range(1, keys + 1))
        order = [f"{keys + 1} DESC"] if request.by_metric else []
        order += [str(i) for i in range(1, keys + 1)]
        sql += " ORDER BY " + ", ".join(order)
    sql += f" LIMIT {int(request.limit) + 1}"
    return sql, params


def max_time_sql(source_sql: str, time: str, request: Aggregate) -> tuple[str, list]:
    """The SQL of the latest `time` among the rows `request` selects."""
    conditions, params = _conditions(time, request)
    sql = f"SELECT max({quote(time)}) FROM ({source_sql}) AS src"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    return sql, params


def distinct_sql(source_sql: str, column: str, limit: int) -> str:
    """The SQL of a column's distinct values, for a dropdown."""
    col = quote(column)
    return f"SELECT DISTINCT {col} FROM ({source_sql}) AS src WHERE {col} IS NOT NULL ORDER BY 1 LIMIT {int(limit) + 1}"


def table_sql(source_sql: str, request: Aggregate, time: str | None) -> tuple[str, list]:
    """The rows of a saved query as they are, with `request`'s filters on its own columns."""
    conditions, params = _conditions(time, request)
    sql = f"SELECT * FROM ({source_sql}) AS src"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    return sql + f" LIMIT {int(request.limit) + 1}", params


def _conditions(time: str | None, request: Aggregate) -> tuple[list[str], list]:
    conditions: list[str] = []
    params: list = []
    for column, op, values in request.where:
        if op not in ("IN", "NOT IN") or not values:
            raise ValueError(f"unsupported filter {op} on {column}")
        condition = f"{quote(column)} {op} ({', '.join('?' for _ in values)})"
        # NOT IN is unknown for a null, so without this a row with no value would be on neither side of a split.
        conditions.append(f"({condition} OR {quote(column)} IS NULL)" if op == "NOT IN" else condition)
        params += list(values)
    if request.start is not None or request.end is not None:
        if not time:
            raise ValueError("a time range needs a time column")
        if request.start is not None:
            conditions.append(f"{quote(time)} >= ?")
            params.append(request.start)
        if request.end is not None:
            conditions.append(f"{quote(time)} < ?")
            params.append(request.end)
    return conditions, params


def semantic_sql(table: str, time: str | None, request: Aggregate) -> str:
    """`request` over a semantic project's `table`, as the MetricFlow SQL `SemanticProject.query` runs.

    Its columns are named by position (`semantic_columns`), so a field's name never meets a reserved word.
    """
    if request.grain is not None and (request.grain not in GRAINS or not time):
        raise ValueError(f"grain {request.grain!r} needs a time column")
    keys = [f"DATE_TRUNC('{request.grain}', {quote_path(time)})"] if request.grain else []
    keys += [quote_path(d) for d in request.dimensions]
    select = keys + [f"AGG({quote(m)})" for m in request.metrics]
    named = (f"{expression} AS {name}" for expression, name in zip(select, semantic_columns(request)))
    sql = f"SELECT {', '.join(named)} FROM {quote(table)}"
    conditions = []
    for path, op, values in request.where:
        if op not in ("IN", "NOT IN") or not values:
            raise ValueError(f"unsupported filter {op} on {path}")
        column = quote_path(path)
        condition = f"{column} {op} ({', '.join(literal(v) for v in values)})"
        # As in _conditions: a row with no value belongs to the rest of a split.
        conditions.append(f"({condition} OR {column} IS NULL)" if op == "NOT IN" else condition)
    if request.start is not None or request.end is not None:
        if not time:
            raise ValueError("a time range needs a time column")
        if request.start is not None:
            conditions.append(f"{quote_path(time)} >= {literal(request.start)}")
        if request.end is not None:
            conditions.append(f"{quote_path(time)} < {literal(request.end)}")
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    if keys:
        positions = [str(i) for i in range(1, len(keys) + 1)]
        order = [f"{len(keys) + 1} DESC", *positions] if request.by_metric else positions
        sql += f" GROUP BY {', '.join(positions)} ORDER BY {', '.join(order)}"
    return sql + f" LIMIT {int(request.limit) + 1}"


def semantic_columns(request: Aggregate) -> list[str]:
    """The names of `semantic_sql`'s columns, in order: the grain, the dimensions, the metrics."""
    return [f"c{i}" for i in range(bool(request.grain) + len(request.dimensions) + len(request.metrics))]


def semantic_max_time_sql(table: str, time: str, request: Aggregate) -> str:
    """The statement of the latest day `request`'s metrics have among the rows it selects, as `c0`."""
    days = Aggregate(
        request.metrics, grain="day", where=request.where, start=request.start, end=request.end, limit=0
    )
    return semantic_sql(table, time, days).replace(" ORDER BY 1 ", " ORDER BY 1 DESC ")


def semantic_distinct_sql(table: str, path: str, limit: int) -> str:
    """The statement of a field's distinct values, as `c0`, for a dropdown."""
    column = quote_path(path)
    return (
        f"SELECT {column} AS c0 FROM {quote(table)} WHERE {column} IS NOT NULL "
        f"GROUP BY 1 ORDER BY 1 LIMIT {int(limit) + 1}"
    )


def quote_path(path: str) -> str:
    """A field's path, `customer.region`, with each step quoted; refuses anything but plain names."""
    return ".".join(quote(step) for step in path.split("."))


def literal(value: Any) -> str:
    """`value` as a SQL literal of its own type: MetricFlow SQL takes no parameters.

    Raises:
        ValueError: For a value of any other type, or a number that is not finite.
    """
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, dt.datetime):
        if value.tzinfo is not None:
            raise ValueError(f"{value!r} has a time zone, which a filter value may not")
        return f"TIMESTAMP '{value.isoformat(sep=' ')}'"
    if isinstance(value, dt.date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, (int, float, decimal.Decimal)) and math.isfinite(value):
        return format(value, "f") if isinstance(value, decimal.Decimal) else repr(value)
    raise ValueError(f"{value!r} is not a filter value")
