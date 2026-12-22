"""The data behind each panel: filters checked against what the filter bar offers, then one or two aggregates per panel.

`Runner` reads through two callables, so tests and `check --live` give it their own:
`sql_rows(sql, params)` returns `(columns, rows)` from Trino, and
`semantic_rows(project, **arguments)` returns the rows of `SemanticProject.query` as dicts.
Results are cached for `connection.yaml`'s `cache_seconds`, keyed by the panel and the filters, and requests
for the same result at the same time share one read.
"""

from __future__ import annotations

import calendar
import datetime as dt
import decimal
import json
import threading
import time
from collections import OrderedDict
from concurrent.futures import Future
from typing import Any, Callable

from . import sql as compile_sql
from .content import Dashboard, Page, Source
from .sql import Aggregate


MAX_FILTER_VALUES = 50
MAX_VALUE_LENGTH = 200
MAX_OPTIONS = 200
CACHE_ENTRIES = 512
# The largest whole number a browser reads exactly.
MAX_EXACT_INT = 2**53 - 1


class FilterError(ValueError):
    """A filter value the page's filter bar does not offer."""


def today() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()


def period_bounds(preset: str, now: dt.date) -> tuple[dt.date | None, dt.date | None]:
    """A DateRange preset as [start, end) dates, relative to `now`."""
    tomorrow = now + dt.timedelta(days=1)
    if preset == "last_30_days":
        return now - dt.timedelta(days=29), tomorrow
    if preset == "last_90_days":
        return now - dt.timedelta(days=89), tomorrow
    if preset == "last_12_months":
        return _add_months(now.replace(day=1), -11), tomorrow
    if preset == "year_to_date":
        return now.replace(month=1, day=1), tomorrow
    if preset == "previous_year":
        return dt.date(now.year - 1, 1, 1), dt.date(now.year, 1, 1)
    return None, None


def _add_months(day: dt.date, months: int) -> dt.date:
    index = day.year * 12 + day.month - 1 + months
    year, month = divmod(index, 12)
    return dt.date(year, month + 1, min(day.day, calendar.monthrange(year, month + 1)[1]))


def plain(value: Any) -> Any:
    """A value as JSON carries it: dates as ISO text, decimals as floats."""
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    return value


class Runner:
    def __init__(
        self,
        dashboard: Dashboard,
        sql_rows: Callable[[str, list], tuple[list[str], list[tuple]]],
        semantic_rows: Callable[..., list[dict[str, Any]]] | None = None,
        now: Callable[[], dt.date] = today,
    ):
        self.dashboard = dashboard
        self._sql_rows = sql_rows
        self._semantic_rows = semantic_rows
        self._now = now
        connection = dashboard.connection
        self.max_rows = int(connection.get("max_rows") or 5000)
        self.cache_seconds = int(connection.get("cache_seconds", 300))
        self._cache: OrderedDict[str, tuple[float, Any]] = OrderedDict()
        self._reads: dict[str, Future] = {}
        self._lock = threading.Lock()

    # region Filters

    def options(self, page: Page, name: str) -> list[str]:
        """The values a Dropdown offers: the distinct values of its dimension, at most MAX_OPTIONS, as text."""
        return list(self._options(page, name))

    def _options(self, page: Page, name: str) -> dict[str, Any]:
        """A Dropdown's values as the page shows them, each to the value a query binds: a number stays a number."""
        flt = page.filters.get(name)
        if flt is None or flt["tag"] != "Dropdown":
            raise KeyError(name)
        source = self.dashboard.sources[flt["source"]]
        dimension = flt["dimension"]

        def read() -> dict[str, Any]:
            if source.query:
                sql = compile_sql.distinct_sql(self.dashboard.queries[source.query], dimension, MAX_OPTIONS)
                _, rows = self._sql_rows(sql, [])
                values = [r[0] for r in rows]
            else:
                rows = self._semantic(
                    source,
                    group_by=[dimension],
                    order_by=[dimension],
                    limit=MAX_OPTIONS + 1,
                    dataframe_type="python",
                )
                values = [r.get(dimension) for r in rows]
            shown = [v for v in values if v is not None][:MAX_OPTIONS]
            return {str(plain(v)): v for v in shown}

        return self._cached(f"options/{source.name}/{dimension}", read)

    def resolve(self, page: Page, raw: Any) -> dict[str, Any]:
        """The page's filters from a request's `{name: value}`: a DateRange as `{preset}` or `{start, end}`, a Dropdown as a list of offered values.

        A filter left out takes its default: a DateRange its default preset, a Dropdown no selection.

        Raises:
            FilterError: For an unknown filter, a malformed value, or a value the dropdown does not offer.
        """
        raw = raw or {}
        if not isinstance(raw, dict):
            raise FilterError("filters must be an object of filter names to values")
        unknown = [n for n in raw if n not in page.filters]
        if unknown:
            raise FilterError(f"unknown filters: {', '.join(map(str, unknown))}")
        resolved: dict[str, Any] = {}
        for name, flt in page.filters.items():
            value = raw.get(name)
            if flt["tag"] == "DateRange":
                resolved[name] = self._period(flt, value)
            else:
                resolved[name] = self._choice(page, flt, value)
        return resolved

    def _period(self, flt: dict[str, Any], value: Any) -> dict[str, Any]:
        if value is None:
            value = {"preset": flt["default"]}
        if not isinstance(value, dict) or not value or not (set(value) == {"preset"} or set(value) <= {"start", "end"}):
            raise FilterError(f"{flt['name']} must be {{preset}} or {{start, end}}")
        if "preset" in value:
            preset = value["preset"]
            if preset not in flt["presets"]:
                raise FilterError(f"{flt['name']} offers no preset {preset!r}")
            start, end = period_bounds(preset, self._now())
            return {"preset": preset, "start": start, "end": end}
        try:
            start = dt.date.fromisoformat(str(value["start"])) if value.get("start") else None
            last = dt.date.fromisoformat(str(value["end"])) if value.get("end") else None
        except (KeyError, ValueError) as exc:
            raise FilterError(f"{flt['name']} takes ISO dates, YYYY-MM-DD") from exc
        if start and last and last < start:
            raise FilterError(f"{flt['name']} ends before it starts")
        end = last + dt.timedelta(days=1) if last and last < dt.date.max else None
        return {"preset": None, "start": start, "end": end}

    def _choice(self, page: Page, flt: dict[str, Any], value: Any) -> list[Any]:
        if value in (None, "", []):
            return []
        values = value if isinstance(value, list) else [value]
        if len(values) > MAX_FILTER_VALUES or any(
            not isinstance(v, str) or len(v) > MAX_VALUE_LENGTH for v in values
        ):
            raise FilterError(f"{flt['name']} takes at most {MAX_FILTER_VALUES} values of text")
        offered = self._options(page, flt["name"])
        missing = [v for v in values if v not in offered]
        if missing:
            raise FilterError(f"{flt['name']} offers no {', '.join(repr(v) for v in missing[:3])}")
        return [offered[v] for v in sorted(set(values))]

    # endregion

    # region Panels

    def panel(self, page: Page, panel_id: str, filters: dict[str, Any]) -> dict[str, Any]:
        """A panel's data for resolved `filters`, with the filters it does not follow named in `not_filtered_by`.

        `truncated` says rows were cut by the default limit or `max_rows`; a limit the page set is not a cut.
        """
        panel = page.panels[panel_id]
        key = json.dumps([page.name, panel_id, filters], default=str, sort_keys=True)
        result = self._cached(key, lambda: self._compute(page, panel, filters))
        if panel.get("limit_set") and panel["limit"] <= self.max_rows and result.get("truncated"):
            result = {**result, "truncated": False}
        return result

    def latest(self, page: Page, panel_id: str, filters: dict[str, Any]) -> dt.date | None:
        """The newest day in a panel's rows for `filters`, or None for a panel with no time column."""
        panel = page.panels[panel_id]
        source = None if panel.get("query") else self.dashboard.source_of(panel)
        if source is None or not source.time:
            return None
        key = json.dumps([page.name, panel_id, "latest", filters], default=str, sort_keys=True)
        return self._cached(key, lambda: self._max_time(source, self._request(page, panel, filters)))

    def _request(self, page: Page, panel: dict[str, Any], filters: dict[str, Any]) -> Aggregate:
        request = Aggregate(metrics=panel["metrics"], limit=min(panel["limit"], self.max_rows))
        for name in page.filters:
            if not self.dashboard.follows(page, panel, name):
                continue
            flt, value = page.filters[name], filters.get(name)
            if flt["tag"] == "DateRange" and value:
                request.start, request.end = value["start"], value["end"]
            elif flt["tag"] == "Dropdown" and value:
                request.where.append((flt["dimension"], "IN", list(value)))
        return request

    def _compute(self, page: Page, panel: dict[str, Any], filters: dict[str, Any]) -> dict[str, Any]:
        followed = [n for n in page.filters if self.dashboard.follows(page, panel, n)]
        request = self._request(page, panel, filters)
        result = {
            "id": panel["id"],
            "kind": panel["kind"],
            "not_filtered_by": [f["label"] for n, f in page.filters.items() if n not in followed],
        }
        if panel.get("query"):
            result.update(self._table(panel, request))
            return result
        source = self.dashboard.source_of(panel)
        metrics = [self.dashboard.metrics[m] for m in panel["metrics"]]
        result["metrics"] = [
            {"name": m.name, "label": m.label, "format": m.format, "description": m.description} for m in metrics
        ]
        result["labels"] = dict(source.dimensions)
        kind = panel["kind"]
        if kind == "KPI":
            total = self._aggregate(source, _with(request, limit=1))
            result["value"] = total["rows"][0][0] if total["rows"] else None
            if panel.get("sparkline"):
                series = self._aggregate(source, _with(request, grain=panel["sparkline"], limit=self.max_rows))
                result["series"] = series["rows"]
            return result
        if kind == "LineChart":
            data = self._aggregate(
                source, _with(request, grain=panel["x"], dimensions=panel["by"], limit=self.max_rows)
            )
            result.update(data, x=panel["x"], by=panel["by"])
        elif kind in ("BarChart", "DataTable"):
            result.update(self._aggregate(source, _with(request, dimensions=panel["by"], by_metric=True)), by=panel["by"])
        elif kind == "PivotTable":
            column = panel["columns"][0]
            grain = column if column not in source.dimensions else None
            dims = panel["rows"] + ([] if grain else [column])
            data = self._aggregate(source, _with(request, grain=grain, dimensions=dims, limit=self.max_rows))
            if grain:
                # The grain comes first out of an aggregate; the table reads [...rows, column, value].
                n = len(panel["rows"])
                data["columns"] = [*data["columns"][1 : n + 1], data["columns"][0], *data["columns"][n + 1 :]]
                data["rows"] = [[*r[1 : n + 1], r[0], *r[n + 1 :]] for r in data["rows"]]
            # A row's total is its own query, not a sum of its cells, so averages and distinct counts stay right.
            totals = self._aggregate(source, _with(request, dimensions=panel["rows"], limit=self.max_rows))
            result.update(data, rows_by=panel["rows"], columns_by=column, grain=grain, totals=totals["rows"])
        elif kind == "Waterfall":
            result.update(self._waterfall(source, panel, request))
        elif kind == "DivergingBar":
            result.update(self._diverging(source, panel, request))
        return result

    def _waterfall(self, source: Source, panel: dict[str, Any], request: Aggregate) -> dict[str, Any]:
        """The metric by dimension over the last `months` whole months of data, against the same span before, and the change of the whole.

        A month the data has not finished is left out of both, so a partial month never counts as a fall.
        `net_change` is the change between the two spans' totals, each read by its own query, so it holds for
        any metric however many values the panel shows.
        Only for an additive metric (`Metric.additive`) do the values' changes add up to it: a value missing from
        a span then counts as zero, and `other_change` is the change of the values a cut left out.
        For any other metric a value missing from a span has no change, and there is no `other_change`.
        """
        latest = self._max_time(source, request)
        by = panel["by"]
        if latest is None:
            return {"rows": [], "by": by}
        additive = self.dashboard.metrics[panel["metrics"][0]].additive
        months = panel["months"]
        whole = latest.day == calendar.monthrange(latest.year, latest.month)[1]
        end = _add_months(latest.replace(day=1), 1 if whole else 0)
        start = _add_months(end, -months)
        before = _add_months(start, -months)
        current = self._aggregate(source, _with(request, dimensions=by, start=start, end=end, limit=self.max_rows))
        previous = self._aggregate(source, _with(request, dimensions=by, start=before, end=start, limit=self.max_rows))
        current_total = self._total(source, _with(request, start=start, end=end))
        previous_total = self._total(source, _with(request, start=before, end=start))
        earlier = {r[0]: r[1] for r in previous["rows"]}
        now = {r[0]: r[1] for r in current["rows"]}
        keys, truncated = _joined_keys((now, current["truncated"]), (earlier, previous["truncated"]), self.max_rows)
        rows = [[k, now.get(k), earlier.get(k), _change(now.get(k), earlier.get(k), additive)] for k in keys]
        net_change = _change(current_total, previous_total, additive)
        return {
            "columns": [by[0], "current", "previous", "change"],
            "rows": rows,
            "current_total": current_total,
            "previous_total": previous_total,
            "net_change": net_change,
            "additive": additive,
            "other_change": net_change - sum(r[3] for r in rows) if additive and truncated else None,
            "by": by,
            "current": _span(start, end),
            "previous": _span(before, start),
            "truncated": truncated,
        }

    def _total(self, source: Source, request: Aggregate) -> Any:
        rows = self._aggregate(source, _with(request, limit=1))["rows"]
        return rows[0][0] if rows else None

    def _diverging(self, source: Source, panel: dict[str, Any], request: Aggregate) -> dict[str, Any]:
        """The metric by dimension for the split's values (left) against every other value (right), as two queries, so a metric that does not add up stays right."""
        split, by = panel["split"], panel["by"]
        left = self._aggregate(
            source,
            _with(request, dimensions=by, where=[*request.where, (split["dimension"], "IN", split["values"])]),
        )
        right = self._aggregate(
            source,
            _with(request, dimensions=by, where=[*request.where, (split["dimension"], "NOT IN", split["values"])]),
        )
        lefts = {r[0]: r[1] for r in left["rows"]}
        rights = {r[0]: r[1] for r in right["rows"]}
        keys, truncated = _joined_keys((lefts, left["truncated"]), (rights, right["truncated"]), request.limit)
        ordered = sorted(keys, key=lambda k: -(abs(lefts.get(k) or 0) + abs(rights.get(k) or 0)))
        return {
            "columns": [by[0], "left", "right"],
            "rows": [[k, lefts.get(k), rights.get(k)] for k in ordered],
            "by": by,
            "left_label": split["label"],
            "right_label": split["rest_label"],
            "truncated": truncated,
        }

    def _table(self, panel: dict[str, Any], request: Aggregate) -> dict[str, Any]:
        sql, params = compile_sql.table_sql(self.dashboard.queries[panel["query"]], request, panel.get("time"))
        columns, rows = self._sql_rows(sql, params)
        return _rows(list(columns), [[_exact(v) for v in row] for row in rows], request.limit)

    # endregion

    # region Engines

    def _aggregate(self, source: Source, request: Aggregate) -> dict[str, Any]:
        if source.query:
            expressions = {m: self.dashboard.metrics[m].expr for m in request.metrics}
            sql, params = compile_sql.aggregate_sql(
                self.dashboard.queries[source.query], source.time, expressions, request
            )
            columns, rows = self._sql_rows(sql, params)
            return _rows(list(columns), rows, request.limit)
        args = compile_sql.semantic_arguments(request)
        found = self._semantic(source, **args)
        keys = ([f"metric_time__{request.grain}"] if request.grain else []) + list(request.dimensions)
        names = ([request.grain] if request.grain else []) + list(request.dimensions) + list(request.metrics)
        rows = [[r.get(k) for k in keys + list(request.metrics)] for r in found]
        return _rows(names, rows, request.limit)

    def _max_time(self, source: Source, request: Aggregate) -> dt.date | None:
        if source.query:
            sql, params = compile_sql.max_time_sql(self.dashboard.queries[source.query], source.time, request)
            _, rows = self._sql_rows(sql, params)
            value = rows[0][0] if rows else None
        else:
            args = compile_sql.semantic_arguments(_with(request, grain="day", dimensions=[], limit=0))
            args["order_by"] = ["-metric_time__day"]
            found = self._semantic(source, **args)
            value = found[0].get("metric_time__day") if found else None
        if isinstance(value, dt.datetime):
            return value.date()
        if isinstance(value, dt.date):
            return value
        if isinstance(value, str) and value:
            return dt.date.fromisoformat(value[:10])
        return None

    def _semantic(self, source: Source, **arguments: Any) -> list[dict[str, Any]]:
        if self._semantic_rows is None:
            raise RuntimeError("this dashboard reads a semantic project, and no semantic layer client is set")
        return self._semantic_rows(source.semantic_project, **arguments)

    # endregion

    def _cached(self, key: str, compute: Callable[[], Any]) -> Any:
        """The cached value of `key`, or `compute`'s; callers that ask while it is being computed wait for that one, and get its error if it fails."""
        with self._lock:
            hit = self._cache.get(key)
            if hit and hit[0] > time.monotonic():
                self._cache.move_to_end(key)
                return hit[1]
            read = self._reads.get(key)
            mine = read is None
            if mine:
                read = self._reads[key] = Future()
        if not mine:
            return read.result()
        try:
            value = compute()
        except BaseException as exc:
            with self._lock:
                del self._reads[key]
            read.set_exception(exc)
            raise
        with self._lock:
            del self._reads[key]
            if self.cache_seconds:
                self._cache[key] = (time.monotonic() + self.cache_seconds, value)
                while len(self._cache) > CACHE_ENTRIES:
                    self._cache.popitem(last=False)
        read.set_result(value)
        return value


def _with(request: Aggregate, **changes: Any) -> Aggregate:
    fields = {**request.__dict__, **changes}
    fields["where"] = list(fields["where"])
    return Aggregate(**fields)


def _exact(value: Any) -> Any:
    """A whole number too large for a browser to read exactly, such as an id, as text."""
    return str(value) if isinstance(value, int) and abs(value) > MAX_EXACT_INT else value


def _rows(columns: list[str], rows: list, limit: int) -> dict[str, Any]:
    rows = [[plain(v) for v in row] for row in rows]
    return {"columns": columns, "rows": rows[:limit], "truncated": len(rows) > limit}


def _joined_keys(
    first: tuple[dict[Any, Any], bool], second: tuple[dict[Any, Any], bool], limit: int
) -> tuple[list[Any], bool]:
    """The keys of two queries of one panel, at most `limit`, and whether any were cut.

    A key missing from a cut side may lie beyond the cut, so it is left out rather than read as zero.
    """
    (a, a_cut), (b, b_cut) = first, second
    keys = list(a) + [k for k in b if k not in a]
    if a_cut:
        keys = [k for k in keys if k in a]
    if b_cut:
        keys = [k for k in keys if k in b]
    return keys[:limit], a_cut or b_cut or len(keys) > limit


def _change(now: Any, before: Any, additive: bool) -> Any:
    """`now - before`; an additive metric's missing value is zero, any other metric's makes the change unknown (None)."""
    if additive:
        return (now or 0) - (before or 0)
    return None if now is None or before is None else now - before


def _span(start: dt.date, end: dt.date) -> str:
    last = end - dt.timedelta(days=1)
    return f"{start:%b %Y}–{last:%b %Y}"
