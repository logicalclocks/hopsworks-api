# ruff: noqa: INP001
"""The dashboard app of a system built by the Dashboard factory.

Serves the dashboard defined by the files beside app/ (partials/, metrics/, components/, queries/,
pages/, connection.yaml, theme.yaml) as a JavaScript UI, the panels' data under /api, and the Ask
agent under /agent. This directory is the factory's runtime, copied from the hops-dashboard skill:
change the dashboard by changing its files, never this code; a newer runtime replaces app/ whole.

A custom Hopsworks app: one process bound to 0.0.0.0:$APP_PORT, with /health for the readiness probe.
The UI calls the app with relative URLs, so the Hopsworks proxy mount
(/hopsworks-api/pythonapp/<project>/<app>/) works without the app knowing it. Queries run on Trino,
or on the semantic layer, as the member who started the app.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from dashboard_runtime import agent_service, content, data, engines


HERE = Path(__file__).resolve().parent
STATIC = HERE / "static"
CONTENT = Path(os.environ.get("DASHBOARD_DIR") or HERE.parent)
RUNTIME_VERSION = (HERE / "version.txt").read_text(encoding="utf-8").strip()

_logger = logging.getLogger(__name__)


# A redeployed dashboard replaces these files under the same names, so browsers revalidate them on every load.
NO_CACHE = {"Cache-Control": "no-cache"}


class _RevalidatedStatic(StaticFiles):
    def file_response(self, *args: Any, **kwargs: Any) -> Any:
        response = super().file_response(*args, **kwargs)
        response.headers.update(NO_CACHE)
        return response


class PanelRequest(BaseModel):
    filters: dict[str, Any] = Field(default_factory=dict)


def create(dashboard: content.Dashboard, runner: data.Runner, gateway: Any) -> FastAPI:
    """The app over a loaded dashboard; tests pass a runner and a gateway of their own."""
    app = FastAPI(title=dashboard.title, docs_url=None, redoc_url=None, openapi_url=None)
    app.mount("/static", _RevalidatedStatic(directory=STATIC), name="static")
    app.mount("/agent", agent_service.build(dashboard, runner, gateway))

    def page_of(name: str) -> content.Page:
        page = dashboard.pages.get(name)
        if page is None:
            raise HTTPException(404, f"No page {name}")
        return page

    @app.get("/health")
    async def health() -> dict:
        """Readiness: the process serves; the data is checked by the routes that read it.

        On the event loop, not a server thread, so it answers while slow queries hold all of those.
        """
        return {"status": "ok"}

    @app.get("/")
    def index() -> FileResponse:
        """The UI."""
        return FileResponse(STATIC / "index.html", headers=NO_CACHE)

    @app.get("/api/dashboard")
    def get_dashboard() -> dict:
        """The dashboard's title, pages and theme, or the problems of its files."""
        return {
            "title": dashboard.title,
            "runtime": RUNTIME_VERSION,
            "problems": dashboard.problems,
            "theme": dashboard.theme,
            "pages": [{"name": p.name, "title": p.title} for p in dashboard.ordered_pages()],
        }

    @app.get("/api/pages/{name}")
    def get_page(name: str) -> dict:
        """A page as its blocks, its panels and its filters."""
        page = page_of(name)
        return {
            "name": page.name,
            "title": page.title,
            "description": page.description,
            "blocks": _blocks(page.blocks),
            "panels": {pid: _panel(dashboard, p) for pid, p in page.panels.items()},
            "filters": {
                n: {k: f[k] for k in ("tag", "name", "label", "presets", "default", "multiple") if k in f}
                for n, f in page.filters.items()
            },
        }

    @app.get("/api/filters/{name}/{flt}")
    def get_options(name: str, flt: str) -> dict:
        """The values a dropdown of the page offers."""
        page = page_of(name)
        try:
            return {"options": runner.options(page, flt)}
        except KeyError as exc:
            raise HTTPException(404, f"No dropdown {flt} on {name}") from exc
        except Exception as exc:
            _logger.exception("The options of %s/%s could not be read", name, flt)
            raise HTTPException(502, "The options could not be read; the app's log has the detail.") from exc

    @app.post("/api/panels/{name}/{panel_id}")
    def get_panel(name: str, panel_id: str, body: PanelRequest) -> dict:
        """A panel's data for the page's filters."""
        page = page_of(name)
        if panel_id not in page.panels:
            raise HTTPException(404, f"No panel {panel_id} on {name}")
        try:
            return runner.panel(page, panel_id, runner.resolve(page, body.filters))
        except data.FilterError as exc:
            raise HTTPException(400, str(exc)) from exc
        except Exception as exc:
            _logger.exception("Panel %s/%s failed", name, panel_id)
            raise HTTPException(502, "The panel's query failed; the app's log has the detail.") from exc

    return app


def _blocks(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The page's blocks for the UI: panels by id, filters by name, the rest as written."""
    shown = []
    for node in blocks:
        tag = node["tag"]
        if tag in content.PANELS:
            shown.append({"tag": "Panel", "id": node.get("id")})
        elif tag in content.FILTERS:
            shown.append({"tag": "Filter", "name": node.get("name")})
        else:
            item = {k: v for k, v in node.items() if k != "children"}
            if "children" in node:
                item["children"] = _blocks(node["children"])
            shown.append(item)
    return shown


def _panel(dashboard: content.Dashboard, panel: dict[str, Any]) -> dict[str, Any]:
    keys = ("id", "kind", "title", "subtitle", "ask", "sparkline", "x", "by", "rows", "columns", "horizontal", "months")
    shown = {k: panel[k] for k in keys if k in panel}
    shown["metrics"] = [
        {"name": m, "label": dashboard.metrics[m].label, "format": dashboard.metrics[m].format}
        for m in panel["metrics"]
        if m in dashboard.metrics
    ]
    return shown


def main() -> FastAPI:
    dashboard = content.load(CONTENT)
    for problem in dashboard.problems:
        _logger.error("Dashboard problem: %s", problem)
    runner = data.Runner(dashboard, *engines.readers(dashboard))
    return create(dashboard, runner, agent_service.Gateway(engines.project))


app = main()


if __name__ == "__main__":
    import uvicorn

    logging.basicConfig(level=logging.INFO)
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("APP_PORT", "8080")))
