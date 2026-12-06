# ruff: noqa: INP001
"""App description.

The description above is the app's record: `/hops app` writes it from the
user's words and updates it on every edit, so the next edit starts from what
the app is now.

A custom Hopsworks app: one process serving a JSON API under /api and a static
JavaScript UI, bound to 0.0.0.0:$APP_PORT, with /health for the readiness probe.
The UI calls the API with relative URLs, so the Hopsworks proxy mount
(/hopsworks-api/pythonapp/<project>/<app>/) works without the app knowing it.
"""

from __future__ import annotations

import os
import threading
import time
from functools import lru_cache
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

STATIC = Path(__file__).resolve().parent / "static"
CACHE_SECONDS = 30

app = FastAPI(title="App", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")
_cache: dict[tuple, tuple[float, list]] = {}
_cache_lock = threading.Lock()


@lru_cache(maxsize=4)
def _connection(catalog: str = "delta"):
    """Trino on the project's feature store; `catalog` follows the table format: delta, hudi or iceberg."""
    # Deferred so the app starts and answers /health before the SDK connects.
    import hopsworks

    project = hopsworks.login()
    return project.get_trino_api().connect(
        catalog=catalog, schema=f"{project.name.lower()}_featurestore"
    )


def _query(sql: str, params: tuple, catalog: str = "delta") -> list[tuple]:
    """Rows of `sql`, its values bound as parameters, from a cache of CACHE_SECONDS."""
    key = (sql, params, catalog)
    now = time.monotonic()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and hit[0] > now:
            return hit[1]
    cursor = _connection(catalog).cursor()
    cursor.execute(sql, params)
    rows = cursor.fetchall()
    with _cache_lock:
        _cache[key] = (now + CACHE_SECONDS, rows)
        for stale in [k for k, (until, _) in _cache.items() if until <= now]:
            del _cache[stale]
    return rows


@app.get("/health")
def health() -> dict:
    """Readiness: the process serves; the data connection is checked by the API routes."""
    return {"status": "ok"}


@app.get("/")
def index() -> FileResponse:
    """The UI."""
    return FileResponse(STATIC / "index.html")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("APP_PORT", "8080")))
