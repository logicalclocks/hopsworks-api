"""The dashboard's readers on Hopsworks: Trino for saved queries, the semantic layer for semantic projects.

Both run as the identity the process logged in with: in an app, the member who started it.
"""

from __future__ import annotations

import threading
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Callable


if TYPE_CHECKING:
    from .content import Dashboard

# The longest a query may queue and run when connection.yaml sets no `query_timeout_seconds`.
QUERY_TIMEOUT_S = 120


@lru_cache(maxsize=1)
def project():
    # Deferred so the app starts and answers /health before the SDK connects.
    import hopsworks

    return hopsworks.login()


def readers(
    dashboard: Dashboard,
) -> tuple[Callable[[str, list], tuple[list[str], list[tuple]]], Callable[..., list[dict[str, Any]]]]:
    """`(sql_rows, semantic_rows)` for `data.Runner`, on a Trino connection per thread."""
    local = threading.local()
    connection = dashboard.connection
    timeout = int(connection.get("query_timeout_seconds") or QUERY_TIMEOUT_S)

    def cursor():
        if getattr(local, "connection", None) is None:
            proj = project()
            local.connection = proj.get_trino_api().connect(
                catalog=connection.get("catalog") or "delta",
                schema=connection.get("schema") or f"{proj.name.lower()}_featurestore",
                # Trino's own limit is hours, and each query holds one of the app's threads.
                session_properties={"query_max_run_time": f"{timeout}s"},
            )
        return local.connection.cursor()

    def sql_rows(sql: str, params: list) -> tuple[list[str], list[tuple]]:
        try:
            cur = cursor()
            cur.execute(sql, params) if params else cur.execute(sql)
            rows = cur.fetchall()
        except Exception:
            # The next query logs in again, so a changed password or a restarted Trino needs no app restart.
            local.connection = None
            raise
        return [d[0] for d in cur.description or []], rows

    semantic_projects: dict[str, Any] = {}
    lock = threading.Lock()

    def semantic_rows(name: str, sql: str) -> list[dict[str, Any]]:
        with lock:
            found = semantic_projects.get(name)
            if found is None:
                found = project().get_semantic_layer_api().get_project(name)
                if found is None:
                    raise LookupError(f"no semantic project {name} in {project().name}")
                semantic_projects[name] = found
        return found.query(sql, dataframe_type="python")

    return sql_rows, semantic_rows
