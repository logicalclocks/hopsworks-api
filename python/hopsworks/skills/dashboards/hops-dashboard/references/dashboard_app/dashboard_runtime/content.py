"""A dashboard's files, loaded and checked.

The dashboard directory holds `partials/`, `metrics/`, `components/`, `queries/`, `pages/`, `connection.yaml` and `theme.yaml`.
`load()` reads all of it into a `Dashboard` and lists every problem it finds, so a builder fixes them in one pass.
The files are the system's code, written in its repository; nothing here is input from a browser or a model.
Names are still checked strictly, since they end up as SQL identifiers and in the page.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


GRAINS = ("day", "week", "month", "quarter", "year")
FORMATS = ("usd", "usd2", "number", "decimal", "percent", "text")
PERIODS = (
    "all",
    "last_30_days",
    "last_90_days",
    "last_12_months",
    "year_to_date",
    "previous_year",
)
PANELS = ("KPI", "LineChart", "BarChart", "Waterfall", "PivotTable", "DataTable", "Custom")
RENDERERS = ("KPI", "LineChart", "BarChart", "Waterfall", "PivotTable", "DivergingBar")
LAYOUT = ("Header", "Ask", "FilterBar", "Grid", "DateRange", "Dropdown")
CONTAINERS = ("FilterBar", "Grid")
FILTERS = ("DateRange", "Dropdown")
MAX_LIMIT = 500
MAX_PARTIAL_DEPTH = 5

IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# A field of a semantic project's table, or of one its relationships lead to: customer.region.
PATH = re.compile(rf"{IDENT.pattern}(?:\.{IDENT.pattern})*")
FILE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,100}\.md")
COLOR = re.compile(r"#(?:[0-9a-fA-F]{3}|[0-9a-fA-F]{6})")
FONT = re.compile(r"[A-Za-z0-9 ,'\"-]{1,200}")
# Component tags start with a capital letter; lowercase HTML in a page is shown as text.
TOKEN = re.compile(
    r"<(?P<close>/)?(?P<tag>[A-Z][A-Za-z]*)(?P<attrs>(?:\s+[a-z_][a-z0-9_]*"
    r"(?:=(?:\"[^\"]*\"|'[^']*'|[^\s\"'>/]+))?)*)\s*(?P<self>/)?>"
)
ATTR = re.compile(
    r"(?P<key>[a-z_][a-z0-9_]*)(?:=(?:\"(?P<dq>[^\"]*)\"|'(?P<sq>[^']*)'|(?P<bare>[^\s\"'>/]+)))?"
)
PARTIAL = re.compile(r"\{@partial\s+\"(?P<file>[^\"]+)\"\s*\}")
FRONT_MATTER = re.compile(r"\A---\s*\n(?P<yaml>.*?)\n---\s*(?:\n|\Z)", re.S)
# A sum or a count, not of distinct values, over the whole expression: `inside` must close only at the end.
ADDITIVE = re.compile(r"\s*(?:sum|count)\s*\((?!\s*distinct\b)(?P<inside>.*)\)\s*", re.I | re.S)


@dataclass
class Metric:
    name: str
    label: str
    source: str
    expr: str | None
    format: str
    description: str

    @property
    def additive(self) -> bool:
        """Whether a group's value is the sum of its parts' values: a sum or a count, not of distinct values, of a saved query's rows.

        A semantic project's metric is defined in the semantic layer, so it is not known to add up.
        """
        found = ADDITIVE.fullmatch(self.expr or "")
        if not found:
            return False
        depth = 0
        for char in found["inside"]:
            depth += {"(": 1, ")": -1}.get(char, 0)
            if depth < 0:
                return False
        return depth == 0


@dataclass
class Source:
    """A metrics file: a saved query (`query`) or a table of a semantic project (`semantic_project`, `table`) with its dimensions and metrics."""

    name: str
    query: str | None
    semantic_project: str | None
    time: str | None
    dimensions: dict[str, str]
    metrics: dict[str, Metric]
    table: str | None = None


@dataclass
class Page:
    name: str
    title: str
    description: str
    order: int
    blocks: list[dict[str, Any]]
    panels: dict[str, dict[str, Any]]
    filters: dict[str, dict[str, Any]]


@dataclass
class Dashboard:
    root: Path
    connection: dict[str, Any]
    theme: dict[str, Any]
    queries: dict[str, str]
    sources: dict[str, Source]
    metrics: dict[str, Metric]
    components: dict[str, dict[str, Any]]
    pages: dict[str, Page]
    problems: list[str] = field(default_factory=list)

    @property
    def title(self) -> str:
        first = self.ordered_pages()
        return first[0].title if first else "Dashboard"

    def ordered_pages(self) -> list[Page]:
        return sorted(self.pages.values(), key=lambda p: (p.order, p.name))

    def source_of(self, panel: dict[str, Any]) -> Source | None:
        metrics = panel.get("metrics") or []
        return self.sources.get(self.metrics[metrics[0]].source) if metrics and metrics[0] in self.metrics else None

    def follows(self, page: Page, panel: dict[str, Any], name: str) -> bool:
        """Whether `panel` is filtered by the page's filter `name`."""
        if name not in panel["follows"]:
            return False
        # A table over a saved query follows exactly the filters it names, on its own columns.
        if panel.get("query"):
            return True
        source = self.source_of(panel)
        flt = page.filters[name]
        if source is None:
            return False
        if flt["tag"] == "DateRange":
            return bool(source.time)
        return flt["dimension"] in source.dimensions


def load(root: str | Path) -> Dashboard:
    """The dashboard in `root`, with `problems` listing everything wrong in its files; it is servable only when empty."""
    root = Path(root).resolve()
    problems: list[str] = []
    connection = _yaml_file(root / "connection.yaml", problems) or {}
    theme = _yaml_file(root / "theme.yaml", problems) or {}
    _check_connection(connection, problems)
    _check_theme(theme, problems)
    queries = _queries(root / "queries", problems)
    sources, metrics = _sources(root / "metrics", queries, problems)
    components = _components(root / "components", problems)
    dashboard = Dashboard(root, connection, theme, queries, sources, metrics, components, {}, problems)
    pages_dir = root / "pages"
    if not pages_dir.is_dir():
        problems.append("pages/ is missing.")
    else:
        for path in sorted(pages_dir.glob("*.md")):
            page = _page(dashboard, path, problems)
            if page is not None:
                dashboard.pages[page.name] = page
    if not dashboard.pages:
        problems.append("pages/ has no page.")
    return dashboard


# region Files


def _yaml_file(path: Path, problems: list[str]) -> Any:
    if not path.is_file():
        problems.append(f"{path.name} is missing.")
        return None
    try:
        return yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        problems.append(f"{path.name} is not valid YAML: {exc}")
        return None


def _check_connection(connection: Any, problems: list[str]) -> None:
    if not isinstance(connection, dict):
        problems.append("connection.yaml must be a mapping.")
        return
    if connection.get("type", "trino") != "trino":
        problems.append("connection.yaml: type must be trino.")
    for key in ("catalog", "schema"):
        value = connection.get(key)
        if value not in (None, "") and not (isinstance(value, str) and IDENT.fullmatch(value)):
            problems.append(f"connection.yaml: {key} must be an identifier.")
    for key, top in (("cache_seconds", 86400), ("max_rows", 50000), ("query_timeout_seconds", 3600)):
        value = connection.get(key)
        if value is not None and not (isinstance(value, int) and 0 <= value <= top):
            problems.append(f"connection.yaml: {key} must be a whole number from 0 to {top}.")


def _check_theme(theme: Any, problems: list[str]) -> None:
    if not isinstance(theme, dict):
        problems.append("theme.yaml must be a mapping.")
        return
    if theme.get("mode", "auto") not in ("auto", "dark", "light"):
        problems.append("theme.yaml: mode must be auto, dark or light.")
    if "font" in theme and not (isinstance(theme["font"], str) and FONT.fullmatch(theme["font"])):
        problems.append("theme.yaml: font must be a CSS font list of letters, digits, spaces, commas and quotes.")
    colors = theme.get("colors") or {}
    if not isinstance(colors, dict):
        problems.append("theme.yaml: colors must be a mapping of names to #rgb or #rrggbb.")
        colors = {}
    for name, value in colors.items():
        if not IDENT.fullmatch(str(name)) or not (isinstance(value, str) and COLOR.fullmatch(value)):
            problems.append(f"theme.yaml: colors.{name} must be #rgb or #rrggbb.")
    series = theme.get("series") or []
    if not isinstance(series, list) or any(not (isinstance(c, str) and COLOR.fullmatch(c)) for c in series):
        problems.append("theme.yaml: series must be a list of #rgb or #rrggbb.")


def _queries(folder: Path, problems: list[str]) -> dict[str, str]:
    queries: dict[str, str] = {}
    if not folder.is_dir():
        return queries
    for path in sorted(folder.glob("*.sql")):
        name = path.stem
        if not IDENT.fullmatch(name):
            problems.append(f"queries/{path.name}: the file name must be an identifier, such as sales.sql.")
            continue
        sql = path.read_text(encoding="utf-8").strip().rstrip(";").strip()
        if ";" in sql:
            problems.append(f"queries/{path.name} must hold one statement.")
        elif not re.match(r"(?is)\A(?:--[^\n]*\n\s*)*(select|with)\b", sql):
            problems.append(f"queries/{path.name} must be a SELECT or a WITH ... SELECT.")
        queries[name] = sql
    return queries


def _sources(
    folder: Path, queries: dict[str, str], problems: list[str]
) -> tuple[dict[str, Source], dict[str, Metric]]:
    sources: dict[str, Source] = {}
    metrics: dict[str, Metric] = {}
    if not folder.is_dir():
        problems.append("metrics/ is missing.")
        return sources, metrics
    for path in sorted(folder.glob("*.y*ml")):
        where = f"metrics/{path.name}"
        doc = _yaml_file(path, problems)
        if not isinstance(doc, dict):
            problems.append(f"{where} must be a mapping.")
            continue
        query, semantic = doc.get("source"), doc.get("semantic_project")
        if bool(query) == bool(semantic):
            problems.append(f"{where} needs exactly one of source (a file of queries/) and semantic_project.")
            continue
        if query and query not in queries:
            problems.append(f"{where}: source {query} is not a file of queries/.")
        if semantic and not IDENT.fullmatch(str(semantic)):
            problems.append(f"{where}: semantic_project must be an identifier.")
        table = doc.get("table")
        if semantic and not IDENT.fullmatch(str(table or "")):
            problems.append(f"{where} needs table, the dataset or constellation of {semantic} its metrics are fields of.")
        elif query and table:
            problems.append(f"{where}: table goes with semantic_project; source {query} names its tables itself.")
        time = doc.get("time")
        names = PATH if semantic else IDENT
        if time is not None and not names.fullmatch(str(time)):
            problems.append(f"{where}: time must be a column name.")
        dimensions = _dimensions(doc.get("dimensions"), names, where, problems)
        source = Source(path.stem, query, semantic, time, dimensions, {}, table)
        for name, spec in (doc.get("metrics") or {}).items():
            metric = _metric(str(name), spec, source, where, problems)
            if metric is None:
                continue
            if name in metrics:
                problems.append(f"{where}: metric {name} is defined in another file too.")
                continue
            source.metrics[metric.name] = metric
            metrics[metric.name] = metric
        if not source.metrics:
            problems.append(f"{where} defines no metric.")
        sources[source.name] = source
    return sources, metrics


def _dimensions(raw: Any, names: re.Pattern, where: str, problems: list[str]) -> dict[str, str]:
    """Dimension names and their labels, from a list of names or a mapping of names to `{label}`."""
    if raw is None:
        return {}
    items = raw.items() if isinstance(raw, dict) else ((name, None) for name in raw) if isinstance(raw, list) else None
    if items is None:
        problems.append(f"{where}: dimensions must be a list or a mapping.")
        return {}
    dimensions: dict[str, str] = {}
    for name, spec in items:
        name = str(name)
        if not names.fullmatch(name):
            problems.append(f"{where}: dimension {name} must be a column name.")
            continue
        label = spec.get("label") if isinstance(spec, dict) else None
        dimensions[name] = str(label or name.rsplit(".", 1)[-1].replace("_", " ").capitalize())
    return dimensions


def _metric(name: str, spec: Any, source: Source, where: str, problems: list[str]) -> Metric | None:
    if not IDENT.fullmatch(name):
        problems.append(f"{where}: metric {name} must be an identifier.")
        return None
    if not isinstance(spec, dict):
        problems.append(f"{where}: metric {name} must be a mapping with label, format and, for a query, expr.")
        return None
    expr = spec.get("expr")
    if source.query and not (isinstance(expr, str) and expr.strip()):
        problems.append(f"{where}: metric {name} needs expr, a SQL aggregate such as sum(amount).")
        return None
    if source.semantic_project and expr:
        problems.append(f"{where}: metric {name} of a semantic project takes no expr; the semantic layer defines it.")
    if isinstance(expr, str) and ";" in expr:
        problems.append(f"{where}: metric {name}'s expr must not contain ;.")
        return None
    fmt = spec.get("format", "number")
    if fmt not in FORMATS:
        problems.append(f"{where}: metric {name}'s format must be one of {', '.join(FORMATS)}.")
    return Metric(
        name,
        str(spec.get("label") or name.replace("_", " ").capitalize()),
        source.name,
        expr.strip() if isinstance(expr, str) and source.query else None,
        fmt if fmt in FORMATS else "number",
        str(spec.get("description") or ""),
    )


def _components(folder: Path, problems: list[str]) -> dict[str, dict[str, Any]]:
    components: dict[str, dict[str, Any]] = {}
    if not folder.is_dir():
        return components
    for path in sorted(folder.glob("*.md")):
        where = f"components/{path.name}"
        meta, body = _front_matter(path.read_text(encoding="utf-8"), where, problems)
        if meta.get("renderer") not in RENDERERS:
            problems.append(f"{where}: renderer must be one of {', '.join(RENDERERS)}.")
            continue
        components[path.stem] = {**meta, "text": body.strip()}
    return components


def _front_matter(text: str, where: str, problems: list[str]) -> tuple[dict[str, Any], str]:
    found = FRONT_MATTER.match(text)
    if not found:
        return {}, text
    try:
        meta = yaml.safe_load(found["yaml"]) or {}
    except yaml.YAMLError as exc:
        problems.append(f"{where}: the front matter is not valid YAML: {exc}")
        return {}, text[found.end():]
    if not isinstance(meta, dict):
        problems.append(f"{where}: the front matter must be a mapping.")
        meta = {}
    return meta, text[found.end():]


# endregion

# region Pages


def _expand(text: str, partials: Path, where: str, problems: list[str], depth: int = 0) -> str:
    """`text` with each {@partial "file.md"} replaced by that file of partials/, at most MAX_PARTIAL_DEPTH deep."""

    def include(found: re.Match) -> str:
        name = found["file"]
        if not FILE_NAME.fullmatch(name) or "/" in name or name.startswith("."):
            problems.append(f"{where}: partial {name!r} must be a file name in partials/, such as header.md.")
            return ""
        path = partials / name
        if not path.is_file():
            problems.append(f"{where}: partials/{name} does not exist.")
            return ""
        if depth >= MAX_PARTIAL_DEPTH:
            problems.append(f"{where}: partials nest deeper than {MAX_PARTIAL_DEPTH} at {name}.")
            return ""
        _, body = _front_matter(path.read_text(encoding="utf-8"), f"partials/{name}", problems)
        return _expand(body, partials, f"partials/{name}", problems, depth + 1)

    return PARTIAL.sub(include, text)


def parse(text: str, where: str, problems: list[str]) -> list[dict[str, Any]]:
    """The blocks of a page's Markdown: component tags as `{"tag", attributes...}`, containers with `children`, and text as Markdown blocks."""
    root: list[dict[str, Any]] = []
    stack: list[tuple[str | None, list[dict[str, Any]]]] = [(None, root)]
    position = 0

    def text_until(end: int) -> None:
        chunk = text[position:end]
        if chunk.strip():
            stack[-1][1].append({"tag": "Markdown", "text": chunk.strip("\n")})

    for found in TOKEN.finditer(text):
        text_until(found.start())
        position = found.end()
        tag = found["tag"]
        if tag not in PANELS and tag not in LAYOUT:
            problems.append(f"{where}: <{tag}> is not a component of the dashboard markup.")
            continue
        if found["close"]:
            if stack[-1][0] == tag:
                stack.pop()
            else:
                problems.append(f"{where}: </{tag}> closes no open <{tag}>.")
            continue
        node: dict[str, Any] = {"tag": tag}
        for attr in ATTR.finditer(found["attrs"] or ""):
            value = next((attr[g] for g in ("dq", "sq", "bare") if attr[g] is not None), "true")
            node[attr["key"]] = value
        stack[-1][1].append(node)
        if tag in CONTAINERS and not found["self"]:
            node["children"] = []
            stack.append((tag, node["children"]))
    text_until(len(text))
    for tag, _ in stack[1:]:
        problems.append(f"{where}: <{tag}> is never closed.")
    return root


def _page(dashboard: Dashboard, path: Path, problems: list[str]) -> Page | None:
    where = f"pages/{path.name}"
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", path.stem):
        problems.append(f"{where}: a page's file name must be lowercase letters, digits and hyphens.")
        return None
    meta, body = _front_matter(path.read_text(encoding="utf-8"), where, problems)
    body = _expand(body, dashboard.root / "partials", where, problems)
    blocks = parse(body, where, problems)
    page = Page(
        path.stem,
        str(meta.get("title") or path.stem.replace("-", " ").capitalize()),
        str(meta.get("description") or ""),
        int(meta.get("order", 100)) if str(meta.get("order", 100)).lstrip("-").isdigit() else 100,
        blocks,
        {},
        {},
    )
    for node in _walk(blocks):
        if node["tag"] in FILTERS:
            _filter(dashboard, page, node, where, problems)
    for node in _walk(blocks):
        if node["tag"] in PANELS:
            _panel(dashboard, page, node, where, problems)
    return page


def _walk(blocks: list[dict[str, Any]]):
    for node in blocks:
        yield node
        yield from _walk(node.get("children") or [])


def _filter(dashboard: Dashboard, page: Page, node: dict[str, Any], where: str, problems: list[str]) -> None:
    name = node.get("name", "")
    at = f"{where}: <{node['tag']} name={name}>"
    if not IDENT.fullmatch(name) or name in page.filters:
        problems.append(f"{at} needs a name, an identifier unique on the page.")
        return
    if node["tag"] == "DateRange":
        node.setdefault("label", "Period")
        presets = _list(node.get("presets")) or list(PERIODS)
        unknown = [p for p in presets if p not in PERIODS]
        if unknown:
            problems.append(f"{at}: presets {', '.join(unknown)} are not among {', '.join(PERIODS)}.")
        node["presets"] = [p for p in presets if p in PERIODS]
        node.setdefault("default", "all")
        if node["default"] not in node["presets"]:
            problems.append(f"{at}: default {node['default']} is not among its presets.")
    else:
        dimension = node.get("dimension", "")
        having = [s for s in dashboard.sources.values() if dimension in s.dimensions]
        if node.get("source"):
            having = [s for s in having if s.name == node["source"]]
        if not having:
            problems.append(f"{at}: dimension {dimension!r} is not a dimension of any file of metrics/.")
            return
        node["source"] = having[0].name
        node.setdefault("label", having[0].dimensions[dimension])
    page.filters[name] = node


def _panel(dashboard: Dashboard, page: Page, node: dict[str, Any], where: str, problems: list[str]) -> None:
    panel_id = node.get("id", "")
    at = f"{where}: <{node['tag']} id={panel_id}>"
    if not IDENT.fullmatch(panel_id) or panel_id in page.panels:
        problems.append(f"{at} needs an id, an identifier unique on the page.")
        return
    kind = node["tag"]
    spec = dict(node)
    if kind == "Custom":
        component = dashboard.components.get(node.get("component", ""))
        if component is None:
            problems.append(f"{at}: component {node.get('component')!r} is not a file of components/.")
            return
        spec = {**{k: v for k, v in component.items() if k != "text"}, **node}
        spec.setdefault("subtitle", component.get("text", ""))
        kind = component["renderer"]
    panel: dict[str, Any] = {
        "id": panel_id,
        "kind": kind,
        "tag": node["tag"],
        "title": str(spec.get("title") or ""),
        "subtitle": str(spec.get("subtitle") or ""),
        "ask": str(spec.get("ask", "true")).lower() != "false",
        "metrics": _list(spec.get("metric")),
        "limit": _int(spec.get("limit"), 100, at, problems),
        # A limit the page sets is a top-N by design, so its cut is not reported as one.
        "limit_set": spec.get("limit") is not None,
    }
    named = _list(spec.get("filters")) if spec.get("filters") is not None else None
    unknown = [f for f in named or [] if f not in page.filters]
    if unknown:
        problems.append(f"{at}: filters {', '.join(unknown)} are not filters of the page.")
    default_follows = [] if kind == "DataTable" and spec.get("query") else list(page.filters)
    panel["follows"] = [f for f in (named if named is not None else default_follows) if f in page.filters]
    _panel_fields(dashboard, kind, spec, panel, at, problems)
    if not panel["title"]:
        first = dashboard.metrics.get(panel["metrics"][0]) if panel["metrics"] else None
        panel["title"] = first.label if first else panel_id.replace("_", " ").capitalize()
    node["id"] = panel_id
    page.panels[panel_id] = panel


def _panel_fields(
    dashboard: Dashboard, kind: str, spec: dict[str, Any], panel: dict[str, Any], at: str, problems: list[str]
) -> None:
    if kind == "DataTable" and spec.get("query"):
        if spec["query"] not in dashboard.queries:
            problems.append(f"{at}: query {spec['query']} is not a file of queries/.")
        panel["query"] = spec["query"]
        panel["metrics"] = []
        panel["time"] = spec.get("time")
        if panel["time"] is not None and not IDENT.fullmatch(panel["time"]):
            problems.append(f"{at}: time must be a column name.")
        return
    metrics = panel["metrics"]
    if not metrics:
        problems.append(f"{at} needs metric.")
        return
    missing = [m for m in metrics if m not in dashboard.metrics]
    if missing:
        problems.append(f"{at}: metric {', '.join(missing)} is not defined in metrics/.")
        return
    sources = {dashboard.metrics[m].source for m in metrics}
    if len(sources) > 1:
        problems.append(f"{at}: its metrics come from {', '.join(sorted(sources))}; a panel reads one file of metrics/.")
        return
    source = dashboard.sources[sources.pop()]
    # A bar chart, and a line chart split by a dimension, draw one metric.
    one_metric = kind in ("KPI", "Waterfall", "PivotTable", "DivergingBar", "BarChart") or (
        kind == "LineChart" and spec.get("by")
    )
    if one_metric and len(metrics) > 1:
        problems.append(f"{at} shows one metric.")

    def dimension(key: str, required: bool, grain: bool = False) -> list[str]:
        names = _list(spec.get(key))
        if required and not names:
            problems.append(f"{at} needs {key}.")
        for name in names:
            if grain and name in GRAINS:
                if not source.time:
                    problems.append(f"{at}: {key}={name} needs a time column in metrics/{source.name}.")
            elif name not in source.dimensions:
                allowed = ", ".join([*source.dimensions, *(GRAINS if grain else ())])
                problems.append(f"{at}: {key} {name} is not among {allowed}.")
        return names

    if kind == "KPI":
        panel["sparkline"] = spec.get("sparkline")
        if panel["sparkline"] not in (None, *GRAINS):
            problems.append(f"{at}: sparkline must be one of {', '.join(GRAINS)}.")
        elif panel["sparkline"] and not source.time:
            problems.append(f"{at}: a sparkline needs a time column in metrics/{source.name}.")
    elif kind == "LineChart":
        panel["x"] = spec.get("x", "month")
        if panel["x"] not in GRAINS or not source.time:
            problems.append(f"{at}: x must be one of {', '.join(GRAINS)}, over a source with a time column.")
        panel["by"] = dimension("by", False)[:1]
    elif kind == "BarChart":
        panel["by"] = dimension("by", True)[:1]
        panel["horizontal"] = str(spec.get("horizontal", "false")).lower() == "true"
    elif kind == "Waterfall":
        panel["by"] = dimension("by", True)[:1]
        panel["months"] = _int(spec.get("months"), 12, at, problems)
        if not source.time:
            problems.append(f"{at}: a waterfall compares periods, so metrics/{source.name} needs a time column.")
    elif kind == "PivotTable":
        panel["rows"] = dimension("rows", True)
        panel["columns"] = dimension("columns", True, grain=True)[:1]
    elif kind == "DataTable":
        panel["by"] = dimension("by", True)
    elif kind == "DivergingBar":
        panel["by"] = dimension("by", True)[:1]
        split = spec.get("split")
        if not isinstance(split, dict) or split.get("dimension") not in source.dimensions or not _list(split.get("values")):
            problems.append(f"{at}: split needs a dimension of metrics/{source.name} and the values on the left.")
            return
        panel["split"] = {
            "dimension": split["dimension"],
            "values": [str(v) for v in _list(split["values"])],
            "label": str(split.get("label") or ", ".join(_list(split["values"]))),
            "rest_label": str(split.get("rest_label") or "Everyone else"),
        }


def _list(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, list):
        return [str(v).strip() for v in value if str(v).strip()]
    return [v.strip() for v in str(value).split(",") if v.strip()]


def _int(value: Any, default: int, at: str, problems: list[str]) -> int:
    if value is None:
        return default
    text = str(value)
    if not text.isdigit() or not 1 <= int(text) <= MAX_LIMIT:
        problems.append(f"{at}: {value!r} must be a whole number from 1 to {MAX_LIMIT}.")
        return default
    return int(text)


# endregion
