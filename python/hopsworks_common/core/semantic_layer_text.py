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
"""What the semantic layer's agent tools answer with: CSV text, cut at `MAX_RESPONSE_CHARS` characters as dbt-mcp does.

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
        "ask for fewer rows with a limit, filters or fewer group-bys.\n"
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


def _metrics_csv(sp: SemanticProject, tag: list[str] | None = None) -> str:
    return _csv(
        ["name", "type", "label", "description", "tags"],
        [
            [m.name, m.type, m.label, m.description, m.tags]
            for m in sp.list_metrics(tag=tag)
        ],
    )


def _saved_queries_csv(sp: SemanticProject) -> str:
    return _csv(
        ["name", "label", "description", "metrics", "group_by"],
        [
            [q.name, q.label, q.description, q.metrics, q.group_by]
            for q in sp.list_saved_queries()
        ],
    )


def _dimensions_csv(sp: SemanticProject, metrics: list[str]) -> str:
    return _csv(
        ["name", "type", "granularities", "entity_path", "description"],
        [
            [
                d.name,
                d.type,
                d.queryable_granularities,
                "__".join(d.entity_path or []),
                d.description,
            ]
            for d in sp.dimensions(metrics=metrics)
        ],
    )


def _entities_csv(sp: SemanticProject, metrics: list[str] | None = None) -> str:
    return _csv(
        ["name", "entity_path", "description"],
        [
            [e.name, "__".join(e.entity_path or []), e.description]
            for e in sp.entities(metrics=metrics)
        ],
    )


def _dimension_values_csv(
    sp: SemanticProject,
    dimension: str,
    metrics: list[str] | None = None,
    limit: int = 100,
) -> str:
    values = sp.dimension_values(dimension, metrics=metrics, limit=limit)
    return _csv([dimension], [[value] for value in values])


def _query_csv(sp: SemanticProject, **kwargs: Any) -> str:
    """The rows of a metric query as CSV; `kwargs` are those of `SemanticProject.query`."""
    return _frame_csv(sp.query(dataframe_type="pandas", **kwargs))


def _frame_csv(df: pd.DataFrame) -> str:
    """A pandas DataFrame as CSV, a missing value as an empty cell."""
    rows = df.astype(object).where(df.notna(), None)
    return _csv(list(df.columns), rows.itertuples(index=False, name=None))
