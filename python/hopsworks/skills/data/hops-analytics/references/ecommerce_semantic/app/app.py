# ruff: noqa: INP001
"""Ask the shop.

A chat over the ecommerce semantic layer. A person asks about the shop's sales in plain language, such
as "net revenue by region per month this year" or "which customer segment had the highest average
order value last quarter?", and the app has an LLM translate the question into a query plan, checks
every name in it against the semantic project's catalog, writes it as MetricFlow SQL, has the gateway
compile it and then run it, and shows the answer as a chart and a table, with the plan, one sentence
on what it shows, its MetricFlow SQL and the SQL it compiled to. A follow-up ("only Europe", "by
quarter instead") refines the previous query. The query of an answer can be edited in place (table,
metrics, group-bys, filters, time range) and run again without the LLM, and the catalog panel lists
every table with its metrics and fields.

The LLM only writes the plan: it sees the question and the catalog, which lists the values of each
text field with at most 60 of them, and never a query's result or the engine's error text. The app
writes the SQL itself, with the plan's filter values as typed literals (translator.py).

Every read of data runs as the member who asks, so they see what they can read themselves, and never
what the member who started the app can. The app is created with `semantic_access`: the Hopsworks proxy
then puts a token of the member in the X-Hopsworks-User-Token header of each of their requests, which
the app passes to the semantic layer as `as_member`. A request without one, such as a public-link
visitor's, is answered 401. The sampled values are kept a few minutes, apart for each member and for
each build of the semantic project; the token is neither kept nor logged.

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

import base64
import datetime as dt
import decimal
import json
import logging
import os
import re
import threading
import time
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import translator

HERE = Path(__file__).resolve().parent
STATIC = HERE / "static"
SETTINGS = json.loads((HERE / "app.json").read_text(encoding="utf-8"))
# The member's token for the semantic layer, which the proxy sets and no client can.
TOKEN_HEADER = "X-Hopsworks-User-Token"
NO_TOKEN = (
    "This app answers only project members, each with their own access to the data. "
    "Log in to Hopsworks and open the app from the project; a public link cannot ask it."
)
REFUSED_TOKEN = "Hopsworks did not accept your session. Reload the page, or log in again."
# How long a member's sampled field values are kept: as long as a member token lives, so a lost
# access shows within that time.
VALUES_SECONDS = 300
LLM_TIMEOUT_S = 90
# A Data owner can set the project default model while the app runs: the LLM is looked up again after this long.
LLM_SECONDS = 300

app = FastAPI(title="Ask the shop", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")
_sampled: dict[tuple[str, int | None], dict[str, Any]] = {}
_sampled_lock = threading.Lock()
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


class Member:
    """The semantic project as the member of one request: every call carries their token."""

    def __init__(self, project, token: str):
        self._project = project
        self._token = token

    def catalog(self) -> dict[str, Any]:
        return self._project.catalog(as_member=self._token)

    def sql(self, statement: str) -> str:
        return self._project.sql(statement, as_member=self._token)

    def query(self, statement: str, dataframe_type: str = "python") -> Any:
        return self._project.query(
            statement, dataframe_type=dataframe_type, as_member=self._token
        )

    def execute(self, statement: str, dataframe_type: str = "python") -> Any:
        return self._project.execute(
            statement, dataframe_type=dataframe_type, as_member=self._token
        )


@dataclass
class Visit:
    """One request's member, and what that member may name in a query."""

    semantic: Member
    catalog: translator.Catalog


def _subject(token: str) -> str | None:
    """The member a token names. Nothing here checks its signature: read it only once the gateway accepted the token."""
    try:
        claims = token.split(".")[1]
        decoded = json.loads(base64.urlsafe_b64decode(claims + "=" * (-len(claims) % 4)))
        return decoded.get("sub") or None
    except (IndexError, ValueError, AttributeError):
        return None


def _values_of(member: str | None, build: int | None) -> dict:
    """The field values sampled as `member` from `build`, to read and add to; empty, and not kept, without a member."""
    if member is None:
        return {}
    now = time.monotonic()
    with _sampled_lock:
        for key in [k for k, kept in _sampled.items() if kept["until"] < now]:
            del _sampled[key]
        kept = _sampled.setdefault(
            (member, build), {"until": now + VALUES_SECONDS, "values": {}}
        )
        return kept["values"]


def _refusal(err: Exception, other: int) -> HTTPException:
    """The semantic layer's refusal as the app's answer, with status `other` unless the token or the access was refused."""
    status = getattr(err, "status_code", None)
    if status == 401:
        return HTTPException(401, REFUSED_TOKEN)
    return HTTPException(403 if status == 403 else other, str(err))


def visit(request: Request, response: Response) -> Visit:
    """The member behind a request, whose token the gateway accepts; 401 without one."""
    token = request.headers.get(TOKEN_HEADER)
    if not token:
        raise HTTPException(401, NO_TOKEN)
    response.headers["Cache-Control"] = "no-store"
    semantic = Member(_semantic_project(), token)
    try:
        # Asked on every request: the gateway checks the token, and the values kept for the
        # member it names are read only after that.
        answer = semantic.catalog()
    except Exception as err:
        raise _refusal(err, 502) from err
    return Visit(
        semantic,
        translator.catalog_from(
            answer,
            semantic,
            SETTINGS.get("examples", []),
            _values_of(_subject(token), answer.get("buildId")),
        ),
    )


Visitor = Annotated[Visit, Depends(visit)]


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


def _answer(
    catalog: translator.Catalog, query: dict[str, Any], result: dict[str, Any], attempts: int
) -> dict[str, Any]:
    metrics = catalog.tables[query["table"]].metrics
    return {
        "kind": "answer",
        "query": query,
        "attempts": attempts,
        "units": {m: _unit(metrics[m]) for m in query["metrics"]},
        "labels": {m: metrics[m]["label"] for m in query["metrics"]},
        **result,
        "rows": [[_plain(value) for value in row] for row in result["rows"]],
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
def get_catalog(visitor: Visitor) -> dict:
    """The tables a question can use with their metrics and fields, the example questions, and whether an LLM is set."""
    found = visitor.catalog
    client, model, problem = _llm()
    return {
        "semantic_project": SETTINGS["semantic_project"],
        "llm": {
            "configured": client is not None,
            "model": ("the project default model" if model == "default" else model),
            "problem": problem,
        },
        "examples": found.examples,
        "tables": [
            {
                "name": table.name,
                "label": table.label,
                "description": table.description,
                "metrics": [
                    {"name": n, "unit": _unit(m), **m}
                    for n, m in sorted(table.metrics.items())
                ],
                "fields": [{"name": n, **f} for n, f in sorted(table.fields.items())],
            }
            for table in sorted(found.tables.values(), key=lambda t: t.name)
        ],
    }


@app.post("/api/ask")
def ask(body: Ask, visitor: Visitor) -> dict:
    """A question in plain language, translated into MetricFlow SQL, compiled and run as the member who asks."""
    problem = _llm()[2]
    if problem:
        raise HTTPException(
            503,
            f"The app has no LLM on the project's LLM gateway: {problem} "
            "Queries edited by hand still run.",
        )
    try:
        outcome = translator.translate(
            _chat,
            visitor.catalog,
            body.question,
            body.history,
            visitor.semantic,
            dt.datetime.now(dt.timezone.utc).date(),
        )
    except Exception as err:
        if getattr(err, "status_code", None) != 401:
            raise
        raise HTTPException(401, REFUSED_TOKEN) from err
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
    return _answer(
        visitor.catalog, outcome["query"], outcome["result"], outcome["attempts"]
    )


@app.post("/api/run")
def run(body: Run, visitor: Visitor) -> dict:
    """A query edited in the UI, checked, compiled and run as the member who asks, without the LLM."""
    query, problems = translator.check(body.query, visitor.catalog)
    if problems:
        raise HTTPException(400, "; ".join(problems))
    try:
        result = translator.run(query, visitor.catalog, visitor.semantic)
    except Exception as err:  # noqa: BLE001 - the gateway's reason is the answer
        raise _refusal(err, 400) from err
    return _answer(visitor.catalog, query, result, 0)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("APP_PORT", "8080")))
