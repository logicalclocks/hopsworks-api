"""One aggregate request over a metrics source, as Trino SQL with bound parameters or as semantic layer query arguments.

Identifiers come from the dashboard's files and are checked and quoted here again; every value a browser
or a model chose (filter values, dates) is a `?` parameter, never part of the SQL text.
A metric's `expr` and a saved query are the dashboard's own code and are used as written.
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field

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


def semantic_arguments(request: Aggregate) -> dict:
    """`request` as keyword arguments of `SemanticProject.query`, whose time range is inclusive at both ends."""
    group_by = ([f"metric_time__{request.grain}"] if request.grain else []) + list(request.dimensions)
    args: dict = {
        "metrics": list(request.metrics),
        "group_by": group_by,
        "filters": [(column, op, list(values)) for column, op, values in request.where],
        "limit": int(request.limit) + 1,
        "dataframe_type": "python",
    }
    if request.by_metric:
        args["order_by"] = [f"-{request.metrics[0]}"]
    elif group_by:
        args["order_by"] = group_by
    if request.start is not None or request.end is not None:
        end = request.end - dt.timedelta(days=1) if request.end is not None else None
        args["time_range"] = (request.start, end)
    return args
