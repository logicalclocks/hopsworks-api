# ruff: noqa: INP001
"""Ask the shop.

A chat over the ecommerce semantic layer. A person asks about the shop's sales in plain language, such
as "net revenue by region per month this year" or "which customer segment had the highest average
order value last quarter?", and the app has an LLM translate the question into a semantic layer query,
checks every name in it against the semantic project's catalog, runs it, and shows the answer as a
chart and a table, with the query, one sentence on what it shows, and its SQL. A follow-up ("only
Europe", "by quarter instead") refines the previous query. The query of an answer can be edited in
place (metrics, group-bys, filters, time range) and run again without the LLM, and the catalog panel
lists every metric and dimension with its description.

The LLM only writes the query: it sees the question and the catalog, which lists the values of each
categorical dimension with at most 60 of them, and never a query's result or the engine's error text.
The filters it writes are bound as literals, never run as SQL (translator.py). Queries run on Trino as the member
who started the app, so they see what that member can read.

The LLM is the model Hopsworks gives the app on the project's LLM gateway: the one picked for the app,
or the project default model. The app calls it with its own serving key, so no endpoint and no API key
is set anywhere. Without a usable model the app says so and still runs queries edited by hand.
The semantic project is named in app.json, beside this file.

A custom Hopsworks app: one process serving a JSON API under /api and a static JavaScript UI, bound
to 0.0.0.0:$APP_PORT, with /health for the readiness probe. The UI calls the API with relative URLs,
so the Hopsworks proxy mount (/hopsworks-api/pythonapp/<project>/<app>/) works without the app
knowing it.
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import logging
import os
import re
import threading
import time
from functools import lru_cache
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import translator

HERE = Path(__file__).resolve().parent
STATIC = HERE / "static"
SETTINGS = json.loads((HERE / "app.json").read_text(encoding="utf-8"))
# A new build can add metrics: the catalog is read again after this long.
CATALOG_SECONDS = 600
LLM_TIMEOUT_S = 90
# A Data owner can set the project default model while the app runs: the LLM is looked up again after this long.
LLM_SECONDS = 300

app = FastAPI(title="Ask the shop", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")
_catalog: dict[str, Any] = {}
_catalog_lock = threading.Lock()
_llm_found: dict[str, Any] = {}
_llm_lock = threading.Lock()


class Ask(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    history: list[dict[str, Any]] = Field(default_factory=list, max_length=20)


class Run(BaseModel):
    query: dict[str, Any]


@lru_cache(maxsize=1)
def _project():
    # Deferred so the app starts and answers /health before the SDK connects.
    import hopsworks

    return hopsworks.login()


@lru_cache(maxsize=1)
def _semantic_project():
    project = _project()
    found = project.get_semantic_layer_api().get_project(SETTINGS["semantic_project"])
    if found is None:
        raise HTTPException(
            503, f"No semantic project {SETTINGS['semantic_project']} in {project.name}"
        )
    return found


def catalog() -> translator.Catalog:
    with _catalog_lock:
        if _catalog.get("until", 0) < time.monotonic():
            _catalog["value"] = translator.catalog_from(
                _semantic_project(), SETTINGS.get("examples", [])
            )
            _catalog["until"] = time.monotonic() + CATALOG_SECONDS
        return _catalog["value"]


def _unit(metric: dict[str, Any]) -> str:
    """How the UI formats a metric: money, a share shown as a percentage, or a count."""
    text = metric["description"]
    if "USD" in text:
        return "usd"
    if "from 0 to 1" in text or "as a share" in text:
        return "share"
    return "number"


def _look_up_llm() -> tuple[Any, str | None, str | None]:
    from hsml.client.exceptions import ModelServingException

    try:
        client, model = _project().get_model_serving().get_workload_llm_client(
            timeout=LLM_TIMEOUT_S
        )
    except ModelServingException as exc:  # the gateway off, or no default model
        return None, None, str(exc)
    except Exception:
        # Its text can hold a raw backend response, which the page would show.
        logging.getLogger(__name__).exception("Could not look up the app's LLM")
        return None, None, "The app's LLM could not be looked up; the app's log says why."
    return client, model, None


def _llm() -> tuple[Any, str | None, str | None]:
    """The app's model on the project's LLM gateway: `(client, model, None)`, or `(None, None, why)` without one."""
    with _llm_lock:
        if _llm_found.get("until", 0) < time.monotonic():
            _llm_found["value"] = _look_up_llm()
            _llm_found["until"] = time.monotonic() + LLM_SECONDS
        return _llm_found["value"]


def _temperature(model: str) -> dict[str, float]:
    """Temperature 0 for repeatable answers, left out for OpenAI's reasoning models.

    The o-series, GPT-5 and GPT-6 set their own sampling, so they are sent none. Only
    their whole ids match (o3, o4-mini, gpt-5.1), so a deployment named o11y keeps 0.
    `default`, the project default model, may be one of them, so it is sent none too.
    """
    name = model.strip().lower().rsplit("/", 1)[-1]
    if name == "default" or re.match(r"(o[134]|gpt-[56])([.-]|$)", name):
        return {}
    return {"temperature": 0}


def _chat(messages: list[dict[str, str]]) -> str:
    """One reply of the app's LLM, at temperature 0 where the model takes one."""
    client, model, _ = _llm()
    try:
        reply = client.chat.completions.create(
            model=model, messages=messages, **_temperature(model)
        )
    except Exception as exc:
        # The gateway's reply can carry a provider's text, so it stays in the app's log.
        logging.getLogger(__name__).exception("The LLM %s did not answer", model)
        status = getattr(exc, "status_code", None)
        raise HTTPException(
            502,
            (f"The LLM answered {status}" if status else "The LLM did not answer")
            + "; the app's log has the detail.",
        ) from exc
    return reply.choices[0].message.content or ""


def _plain(value: Any) -> Any:
    if isinstance(value, (dt.datetime, dt.date)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return float(value)
    return value


def _run(query: dict[str, Any]) -> dict[str, Any]:
    """Rows and SQL of a checked query."""
    project = _semantic_project()
    args = translator.sdk_arguments(query)
    rows = project.query(**args, dataframe_type="python")
    columns = [*query["group_by"], *query["metrics"]]
    return {
        "columns": columns,
        "rows": [[_plain(row.get(c)) for c in columns] for row in rows],
        "sql": project.sql(**args),
    }


def _answer(
    query: dict[str, Any], result: dict[str, Any], attempts: int
) -> dict[str, Any]:
    metrics = catalog().metrics
    return {
        "kind": "answer",
        "query": query,
        "attempts": attempts,
        "units": {m: _unit(metrics[m]) for m in query["metrics"]},
        "labels": {m: metrics[m]["label"] for m in query["metrics"]},
        **result,
    }


@app.get("/health")
def health() -> dict:
    """Readiness: the process serves; the semantic layer is checked by the API routes."""
    return {"status": "ok"}


@app.get("/")
def index() -> FileResponse:
    """The UI."""
    return FileResponse(STATIC / "index.html")


@app.get("/api/catalog")
def get_catalog() -> dict:
    """The metrics and dimensions a question can use, the example questions, and whether an LLM is set."""
    found = catalog()
    client, model, problem = _llm()
    return {
        "semantic_project": SETTINGS["semantic_project"],
        "llm": {
            "configured": client is not None,
            "model": ("the project default model" if model == "default" else model),
            "problem": problem,
        },
        "examples": found.examples,
        "metrics": [
            {"name": n, "unit": _unit(m), **m} for n, m in sorted(found.metrics.items())
        ],
        "dimensions": [{"name": n, **d} for n, d in sorted(found.dimensions.items())],
    }


@app.post("/api/ask")
def ask(body: Ask) -> dict:
    """A question in plain language, translated into a semantic layer query and run."""
    problem = _llm()[2]
    if problem:
        raise HTTPException(
            503,
            f"The app has no LLM on the project's LLM gateway: {problem} "
            "Queries edited by hand still run.",
        )
    found = catalog()
    outcome = translator.translate(
        _chat,
        found,
        body.question,
        body.history,
        _run,
        dt.datetime.now(dt.timezone.utc).date(),
    )
    if "clarify" in outcome:
        return {
            "kind": "clarify",
            "message": outcome["clarify"],
            "attempts": outcome["attempts"],
        }
    if "error" in outcome:
        return {
            "kind": "error",
            "message": outcome["error"],
            "attempts": outcome["attempts"],
        }
    return _answer(outcome["query"], outcome["result"], outcome["attempts"])


@app.post("/api/run")
def run(body: Run) -> dict:
    """A query edited in the UI, checked and run without the LLM."""
    query, problems = translator.check(body.query, catalog())
    if problems:
        raise HTTPException(400, "; ".join(problems))
    try:
        return _answer(query, _run(query), 0)
    except HTTPException:
        raise
    except Exception as err:  # noqa: BLE001 - the gateway's reason is the answer
        raise HTTPException(400, str(err)) from err


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("APP_PORT", "8080")))
