#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
"""The semantic layer as tools an agent's model calls: governed metrics, found by search and queried with MetricFlow SQL.

The tools have the names and arguments of the Hopsworks MCP server's and answer with the same text.
They are read only: an agent searches and queries what a semantic project serves, and never compiles or edits it.

A query runs on Trino as the user the deployment runs as, not as the person in the conversation, so every caller of the agent sees what that user can read.
"""

from __future__ import annotations

import contextlib
import csv
import inspect
import logging
import re
import threading
from typing import Any, get_type_hints

from hopsworks_apigen import public

from . import conventions
from .tools import _wrap


log = logging.getLogger(__name__)

_login_lock = threading.Lock()


def _project() -> Any:
    """The Hopsworks project of this process, logging in as the deployment when nothing has yet."""
    import hopsworks  # noqa: PLC0415 -- an agent without these tools never loads the client

    with _login_lock:
        try:
            return hopsworks.get_current_project()
        except Exception:  # noqa: BLE001 -- nothing connected yet
            return hopsworks.login()


class _Refused(Exception):
    """A tool cannot answer; the message is the sentence the model reads."""


def _semantic_project(name: str) -> Any:
    sp = _project().get_semantic_layer_api().get_project(name)
    if sp is None:
        raise _Refused(
            f"There is no semantic project named {name!r} in this Hopsworks project. "
            "Tell the user, and do not retry with the same name."
        )
    return sp


def _failure(err: Exception) -> tuple[Any, Any, str]:
    """The HTTP status, the error code and what was wrong, of either client's error.

    The gateway's client raises `SemanticLayerException`, which has them as attributes.
    The REST client, which looks a semantic project up, raises `RestAPIError`: its status is on the response, and its message is a diagnostic with the URL and the raw body, not something to hand a model.
    """
    response = getattr(err, "response", None)
    if response is None:
        detail = " ".join(
            part
            for part in (
                getattr(err, "error_msg", None),
                getattr(err, "usr_msg", None),
            )
            if part
        ) or str(err)
        return (
            getattr(err, "status_code", None),
            getattr(err, "error_code", None),
            detail,
        )
    try:
        body = response.json()
    except Exception:  # noqa: BLE001 -- not every refusal has a JSON body
        body = None
    if not isinstance(body, dict):
        body = {}
    detail = " ".join(
        str(part) for part in (body.get("errorMsg"), body.get("usrMsg")) if part
    ) or str(getattr(response, "reason", None) or "the request was refused")
    return (
        getattr(response, "status_code", None),
        getattr(err, "error_code", None),
        detail,
    )


def _full_stop(detail: str) -> str:
    detail = detail.strip()
    return detail if detail.endswith((".", "!", "?")) else detail + "."


def _sentence(err: Exception) -> str:
    """What a failure reads as to the model: what was wrong, and whether trying again can help."""
    if isinstance(err, _Refused):
        return str(err)
    status, code, detail = _failure(err)
    detail = _full_stop(detail)
    if code == "SEMANTIC_LAYER_INVALID_QUERY":
        return (
            f"The query was refused: {detail} Call list_metrics for the metrics and "
            "their tables, and get_semantic_catalog for the fields of a table, then "
            "correct the statement and ask again."
        )
    if code == "SEMANTIC_LAYER_NO_VALID_BUILD":
        return (
            "This semantic project has no valid build yet, so it answers no queries. "
            "Tell the user its definitions have to be compiled, and do not retry."
        )
    if code == "SEMANTIC_LAYER_NOT_FOUND":
        return f"Not found: {detail} Call list_saved_queries for the saved queries."
    if status in (401, 403):
        return (
            f"This agent is not allowed to read the semantic layer: {detail} "
            "Tell the user, and do not retry."
        )
    if status == 404:
        return (
            f"The semantic layer is not available in this Hopsworks project: {detail} "
            "It may be turned off. Tell the user, and do not retry."
        )
    return (
        f"The semantic layer could not answer: {detail} "
        "Tell the user what failed rather than guessing a number."
    )


#: What a line about an answer's rows starts with.
NOTE_PREFIX = "Note: "


def _noted(text: str, notes: list[str] | None = None) -> str:
    """An answer with its notes after a blank line, the formatter's cut notice among them.

    A CSV row is never a blank line: a row of one empty cell is written `""`.
    So the blank line tells the notes from the rows whatever the rows hold, a cell that starts with "Note: " included.
    """
    from hopsworks_common.core.semantic_layer_text import (  # noqa: PLC0415
        MAX_RESPONSE_CHARS,
        _cut_notice,
    )

    notes = list(notes or [])
    cut = _cut_notice()
    # The notice has a comma, so as a row's only cell it would be quoted: this is the formatter's line.
    if text.endswith("\n" + cut):
        text = text[: -len(cut)]
        notes.insert(
            0,
            f"the answer was cut at {MAX_RESPONSE_CHARS} characters, so some of it is missing. "
            "Ask for less with a LIMIT, a WHERE clause or fewer columns.",
        )
    if not notes:
        return text
    return text + "\n" + "".join(f"{NOTE_PREFIX}{note}\n" for note in notes)


@public
def split_notes(answer: str) -> tuple[str, list[str]]:
    """Split a tool's answer into its CSV and the notes after it.

    A tool that has something to say about its rows adds a blank line after them and then one line per note, each starting with `Note: `: that the result reached the row limit, that an older build answered, or that the answer was cut.
    Code that parses an answer as CSV calls this first, since a note is not a row.
    An answer with no notes is returned whole.

    Args:
        answer: what a semantic layer tool returned.

    Returns:
        The CSV, and the notes without their prefix.
    """
    body = answer[:-1] if answer.endswith("\n") else answer
    lines = body.split("\n")
    reader = csv.reader(lines)
    blank = None
    try:
        for record in reader:
            # a blank line outside a quoted cell; one inside is part of a record
            if not record:
                blank = reader.line_num
    except csv.Error:
        return answer, []
    if blank is None:
        return answer, []
    notes = lines[blank:]
    if not notes or not all(note.startswith(NOTE_PREFIX) for note in notes):
        return answer, []
    return (
        "\n".join(lines[: blank - 1]) + "\n",
        [note[len(NOTE_PREFIX) :] for note in notes],
    )


def _answer(call) -> str:
    """Run a tool body, turning a refusal into a sentence instead of an exception.

    A tool that raises is read by the model as a broken tool and called again; a sentence that says what was wrong, such as an unknown field, is something it can act on.
    """
    try:
        return _noted(call())
    except Exception as err:  # noqa: BLE001 -- every failure becomes a tool result
        log.warning("Semantic layer tool failed: %s", err)
        return _sentence(err)


@contextlib.contextmanager
def _query_span(semantic_project: str):
    """A span for one query, so a trace shows the SQL behind each number.

    A span of its own, not the span that is current when the tool runs: a framework that traces tool calls from its callbacks, as LangChain's instrumentation does, never makes the tool's span current, so the current one is the turn's, where a second query would overwrite the first and a value the second did not have would be left from the first.
    Yields a function that records how the query was answered; with tracing off it records nothing.
    """
    try:
        from opentelemetry import trace  # noqa: PLC0415

        tracer = trace.get_tracer(__name__)
    except Exception:  # noqa: BLE001 -- provenance must never cost the answer
        yield lambda result: None
        return
    with tracer.start_as_current_span(
        conventions.SEMANTIC_QUERY_SPAN,
        attributes={conventions.SEMANTIC_PROJECT: semantic_project},
    ) as span:

        def record(result: Any) -> None:
            values = {
                conventions.SEMANTIC_SQL: result.sql,
                conventions.SEMANTIC_BUILD_ID: result.build_id,
                conventions.SEMANTIC_STALE: result.stale,
                conventions.SEMANTIC_TRUNCATED: result.truncated,
                conventions.SEMANTIC_CACHE: result.cache,
            }
            try:
                for key, value in values.items():
                    if value is not None:
                        span.set_attribute(key, value)
            except Exception:  # noqa: BLE001
                log.debug("Could not record the semantic query", exc_info=True)

        yield record


def _run_query(
    semantic_project: str,
    limit: int,
    sql: str | None = None,
    saved_query: str | None = None,
) -> str:
    from hopsworks_common.core.semantic_layer_text import (  # noqa: PLC0415
        _frame_csv,
    )

    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
        raise _Refused(f"limit must be a whole number of 1 or more, not {limit!r}.")
    sp = _semantic_project(semantic_project)
    with _query_span(semantic_project) as record:
        result = sp.execute(
            sql, saved_query=saved_query, dataframe_type="pandas", max_rows=limit
        )
        record(result)
    notes = []
    rows = result.rows
    # A result that exactly fills the limit is flagged too, so the flag is not proof of more.
    if result.truncated and len(rows) >= limit:
        notes.append(
            f"these are the first {limit} rows, and the query may have more. "
            "Add a LIMIT, a WHERE clause or group by less to see the rest."
        )
    elif result.truncated:
        notes.append(
            "the result reached the semantic layer's row limit, so there may be more "
            "rows than it returned. Narrow the query with a WHERE clause, a LIMIT or "
            "fewer GROUP BY columns before drawing a conclusion from it."
        )
    if result.stale:
        notes.append(
            "the newest definitions of this semantic project have not compiled, so an "
            "older build answered."
        )
    return _noted(_frame_csv(rows), notes)


@public
def list_semantic_projects() -> str:
    """List the semantic projects of this Hopsworks project, as CSV with the columns name and serving.

    A semantic project is a set of metric definitions over the project's data; every other semantic layer tool takes its name.
    `serving` is yes when it answers queries, and otherwise says why it does not.
    """

    def call() -> str:
        from hopsworks_common.core.semantic_layer_text import _csv  # noqa: PLC0415

        rows = []
        for sp in _project().get_semantic_layer_api().get_projects():
            try:
                sp.serving()
                serving = "yes"
            except Exception as err:  # noqa: BLE001 -- one project's state, not the list's
                serving = getattr(err, "error_msg", None) or str(err)
            rows.append([sp.name, serving])
        return _csv(["name", "serving"], rows)

    return _answer(call)


@public
def list_metrics(semantic_project: str, tag: list[str] | None = None) -> str:
    """List the metrics a semantic project serves, as CSV with the columns table, metric, label, description, datatype, expr, group_by and tags.

    Call this first: a metric is read from its table with `SELECT AGG(<metric>) FROM <table>`, and get_semantic_catalog lists what that table can be grouped and filtered by.

    Args:
        semantic_project: name of the semantic project.
        tag: tag names; only the metrics whose definitions set all of them are listed.
    """

    def call() -> str:
        from hopsworks_common.core.semantic_layer_text import (  # noqa: PLC0415
            _metrics_csv,
        )

        return _metrics_csv(_semantic_project(semantic_project), tags=tag)

    return _answer(call)


@public
def get_semantic_catalog(semantic_project: str, table: str | None = None) -> str:
    """List the fields of a semantic project's tables, as CSV with the columns table, type, field, kind, datatype, target and description.

    `kind` says how a statement reads a field: a column, calculation, attribute, key or role by its name, a metric with `AGG(<field>)`, and a relationship, or a role with a target, as `<field>.<a field of the target table>`.

    Args:
        semantic_project: name of the semantic project.
        table: name of one table, from list_metrics; without it every table is listed.
    """

    def call() -> str:
        from hopsworks_common.core.semantic_layer_text import (  # noqa: PLC0415
            _catalog_csv,
        )

        return _catalog_csv(_semantic_project(semantic_project).catalog(table=table))

    return _answer(call)


@public
def search_semantic_layer(
    semantic_project: str,
    query: str,
    types: list[str] | None = None,
    limit: int = 10,
    offset: int = 0,
) -> str:
    """Search a semantic project's definitions by name, label and description, as CSV with the columns id, type, label, description, parent and score.

    Use it to find the tables and fields a question is about; `parent` is the id of a field's table, and get_semantic_objects gives the definition behind an `id`.

    Args:
        semantic_project: name of the semantic project.
        query: words to search for, such as `revenue` or `customer country`.
        types: object types to keep, such as `Dataset`, `Calculation`, `Metric`, `Relationship` or `Page`; every type by default.
        limit: maximum number of results, from 1 to 100.
        offset: number of results to skip, to read the next page.
    """

    def call() -> str:
        from hopsworks_common.core.semantic_layer_text import (  # noqa: PLC0415
            _search_csv,
        )

        found = _semantic_project(semantic_project).search(
            query, limit=limit, offset=offset, types=types
        )
        notes = []
        if found.get("next_offset") is not None:
            notes.append(
                f"{found.get('total')} results match; ask again with offset "
                f"{found['next_offset']} for the next ones."
            )
        return _noted(_search_csv(found), notes)

    return _answer(call)


@public
def get_semantic_objects(semantic_project: str, ids: list[str]) -> str:
    """Return the definitions of objects of a semantic project as JSON, each id to its definition, or to null when there is none.

    A definition has the object's label, description and `spec`: a calculation's or a metric's expression, a relationship's target and key, a dataset's primary key.

    Args:
        semantic_project: name of the semantic project.
        ids: one to 100 ids, from search_semantic_layer or written by kind and name, such as `dataset:orders`, `metric:orders:revenue` or `entity:customer`.
    """

    def call() -> str:
        from hopsworks_common.core.semantic_layer_text import (  # noqa: PLC0415
            _objects_json,
        )

        return _objects_json(_semantic_project(semantic_project).get_objects(ids))

    return _answer(call)


@public
def list_saved_queries(semantic_project: str) -> str:
    """List the saved queries of a semantic project, as CSV with the columns name, label, description, columns and sql.

    A saved query is a named query its owners agreed on; run one with run_saved_query, or read it as a table in a statement, `SELECT ... FROM <name>`.

    Args:
        semantic_project: name of the semantic project.
    """

    def call() -> str:
        from hopsworks_common.core.semantic_layer_text import (  # noqa: PLC0415
            _saved_queries_csv,
        )

        return _saved_queries_csv(_semantic_project(semantic_project))

    return _answer(call)


@public
def query_semantic_layer(semantic_project: str, sql: str, limit: int = 100) -> str:
    """Run one MetricFlow SQL query and return its rows as CSV, one column per selected expression.

    Answer a question about a metric with this rather than with SQL over the tables or from memory: the definitions hold the joins and aggregations the metric's owners agreed on.
    MetricFlow SQL is SQL over the semantic project's tables: read a metric with `AGG(<metric>)`, and a field of a related table as `<relationship>.<field>`, with no JOIN.
    For example: `SELECT customer.country, DATE_TRUNC('month', ordered_at) AS month, AGG(revenue) FROM orders WHERE status = 'paid' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 20`.

    Args:
        semantic_project: name of the semantic project.
        sql: one SELECT statement over the tables and fields of get_semantic_catalog.
        limit: maximum number of rows returned to you, 1 or more; the statement's own LIMIT bounds what is computed.
    """
    return _answer(lambda: _run_query(semantic_project, limit, sql=sql))


@public
def run_saved_query(semantic_project: str, name: str, limit: int = 100) -> str:
    """Run a saved query and return its rows as CSV, one column per column of the saved query.

    Prefer a saved query that answers the question to writing a statement with query_semantic_layer.

    Args:
        semantic_project: name of the semantic project.
        name: name of the saved query, from list_saved_queries.
        limit: maximum number of rows returned to you, 1 or more.
    """
    return _answer(lambda: _run_query(semantic_project, limit, saved_query=name))


@public
def get_compiled_sql(semantic_project: str, sql: str) -> str:
    """Return the Trino SQL a MetricFlow SQL query compiles to, without running it, to check a statement or explain how a number is computed.

    Args:
        semantic_project: name of the semantic project.
        sql: one MetricFlow SQL query, as for query_semantic_layer.
    """
    return _answer(lambda: _semantic_project(semantic_project).sql(sql))


#: The tools that take a semantic project's name, in the order a model uses them.
SEMANTIC_TOOLS = (
    list_metrics,
    get_semantic_catalog,
    search_semantic_layer,
    get_semantic_objects,
    list_saved_queries,
    query_semantic_layer,
    run_saved_query,
    get_compiled_sql,
)

_PROJECT_PARAM = "semantic_project"
_PROJECT_ARG_LINE = re.compile(rf"^[ \t]*{_PROJECT_PARAM}:.*\n?", re.MULTILINE)
# An argument section the removal left with nothing in it.
_EMPTY_ARGS = re.compile(r"\n+Args:\s*\Z")


def _bound(fn, semantic_project: str):
    """``fn`` for one semantic project: the same tool without the argument that names it.

    The signature and the docstring are what a framework shows the model, so both lose the argument; a model that cannot pass a name cannot pass a wrong one.
    """
    hints = get_type_hints(fn)
    signature = inspect.signature(fn)
    parameters = [
        parameter.replace(annotation=hints.get(name, parameter.annotation))
        for name, parameter in signature.parameters.items()
        if name != _PROJECT_PARAM
    ]

    def tool(*args, **kwargs):
        return fn(semantic_project, *args, **kwargs)

    tool.__name__ = fn.__name__
    tool.__qualname__ = fn.__name__
    tool.__module__ = fn.__module__
    doc = _PROJECT_ARG_LINE.sub("", inspect.getdoc(fn) or "", count=1)
    tool.__doc__ = _EMPTY_ARGS.sub("", doc).rstrip()
    tool.__signature__ = signature.replace(
        parameters=parameters, return_annotation=hints.get("return", str)
    )
    tool.__annotations__ = {
        name: hint for name, hint in hints.items() if name != _PROJECT_PARAM
    }
    return tool


def _select(tools, include):
    if include is None:
        return list(tools)
    by_name = {fn.__name__: fn for fn in tools}
    # once: an iterator would be spent by the check and select nothing
    include = list(include)
    unknown = [name for name in include if name not in by_name]
    if unknown:
        raise ValueError(
            f"Unknown semantic layer tool(s) {unknown}. Available: {sorted(by_name)}."
        )
    wanted = set(include)
    return [fn for fn in tools if fn.__name__ in wanted]


@public
def semantic_tools(
    framework: str = "plain",
    semantic_project: str | None = None,
    include=None,
):
    """The semantic layer tools wrapped in a framework's tool type.

    Register them in the agent's tool list, as with `memory_tools`::

        agent = create_react_agent(llm, [*my_tools, *semantic_tools("langgraph", "sales")])

    With ``semantic_project`` the tools answer for that one semantic project and the model never names it.
    Without it every tool takes the name, and ``list_semantic_projects`` is added so the model can find one.

    ``include`` registers a subset by name, for example an agent that may run only the saved queries its owners agreed on::

        semantic_tools("langgraph", "sales", include=("list_saved_queries", "run_saved_query"))

    A query runs as the user the deployment runs as, whoever is in the conversation: do not give these tools to an agent whose callers may see less than that user.

    Args:
        framework: ``langgraph``, ``llamaindex``, ``openai_agents``, ``claude_agents``, or ``plain`` for bare functions.
        semantic_project: name of the semantic project the tools are bound to.
        include: names of the tools to register; all of them by default.
    """
    if semantic_project is None:
        tools = _select((list_semantic_projects, *SEMANTIC_TOOLS), include)
    else:
        tools = [
            _bound(fn, semantic_project) for fn in _select(SEMANTIC_TOOLS, include)
        ]
    return _wrap(tools, framework, "semantic_tools")
