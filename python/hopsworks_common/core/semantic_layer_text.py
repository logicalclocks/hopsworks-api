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
"""What the semantic layer's agent tools answer with: CSV text, cut at `MAX_RESPONSE_CHARS` characters.

The Hopsworks MCP server and the agent SDK's `semantic_tools` both serve these, so a list or a query result reads the same from either.
Nothing here imports an MCP or agent framework.
"""

from __future__ import annotations

import csv
import io
import json
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    import pandas as pd
    from hopsworks_common.semantic_layer import SemanticProject


MAX_RESPONSE_CHARS = 50_000


def _cell(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        return " ".join(str(v) for v in value)
    if isinstance(value, dict):
        return json.dumps(value, default=str) if value else ""
    return value


def _cut_notice() -> str:
    return (
        f"... cut at {MAX_RESPONSE_CHARS} characters: "
        "ask for less with a LIMIT, a WHERE clause or fewer columns.\n"
    )


def _capped(text: str) -> str:
    """``text`` cut at the last line within MAX_RESPONSE_CHARS, then a line saying so, when it is longer."""
    if len(text) <= MAX_RESPONSE_CHARS:
        return text
    cut = text.rfind("\n", 0, MAX_RESPONSE_CHARS) + 1
    return text[:cut] + _cut_notice()


def _csv(header: Sequence[str], rows: Iterable[Sequence[Any]]) -> str:
    """CSV of the whole rows within MAX_RESPONSE_CHARS, then a line saying so when some were left out.

    A quoted cell can hold newlines, so the cut falls between rows, never at a line inside one.
    """
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    for row in rows:
        line = io.StringIO()
        csv.writer(line, lineterminator="\n").writerow([_cell(value) for value in row])
        if buffer.tell() + len(line.getvalue()) > MAX_RESPONSE_CHARS:
            return buffer.getvalue() + _cut_notice()
        buffer.write(line.getvalue())
    return buffer.getvalue()


def _metrics_csv(
    sp: SemanticProject, tags: list[str] | None = None, as_member: str | None = None
) -> str:
    """The metrics of a semantic project as CSV: read one with `SELECT AGG(<metric>) FROM <table>`."""
    return _csv(
        [
            "table",
            "metric",
            "label",
            "description",
            "datatype",
            "expr",
            "group_by",
            "tags",
        ],
        [
            [
                m["table"],
                m["field"],
                m["label"],
                m["description"],
                m["datatype"],
                m["expr"],
                ", ".join(m["group_by"]),
                m["tags"],
            ]
            for m in sp.list_metrics(tags=tags, as_member=as_member)
        ],
    )


def _catalog_csv(catalog: dict[str, Any]) -> str:
    """A `SemanticProject.catalog` answer as CSV, one row per field of each table."""
    return _csv(
        ["table", "type", "field", "kind", "datatype", "target", "description"],
        [
            [
                table.get("name"),
                table.get("type"),
                declared.get("name"),
                declared.get("kind"),
                declared.get("datatype"),
                declared.get("target"),
                declared.get("description") or declared.get("label"),
            ]
            for table in catalog.get("tables") or []
            for declared in table.get("fields") or []
        ],
    )


def _saved_queries_csv(sp: SemanticProject, as_member: str | None = None) -> str:
    return _csv(
        ["name", "label", "description", "columns", "sql"],
        [
            [
                q.get("name"),
                q.get("label"),
                q.get("description"),
                q.get("columns"),
                q.get("sql"),
            ]
            for q in sp.list_saved_queries(as_member=as_member)
        ],
    )


def _search_csv(answer: dict[str, Any]) -> str:
    """The results of a `SemanticProject.search` answer as CSV, best match first."""
    return _csv(
        ["id", "type", "label", "description", "parent", "score"],
        [
            [
                hit.get("id"),
                hit.get("type"),
                hit.get("label"),
                hit.get("description"),
                hit.get("parent"),
                hit.get("score"),
            ]
            for hit in answer.get("results") or []
        ],
    )


def _objects_json(objects: dict[str, Any]) -> str:
    """A `SemanticProject.get_objects` answer as indented JSON, an id to its definition or to null."""
    return _capped(json.dumps(objects, indent=2, default=str) + "\n")


def _frame_csv(df: pd.DataFrame) -> str:
    """A pandas DataFrame as CSV, a missing value as an empty cell."""
    rows = df.astype(object).where(df.notna(), None)
    return _csv(list(df.columns), rows.itertuples(index=False, name=None))
