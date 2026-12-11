# ruff: noqa: INP001
"""Help desk.

A support chat over the help desk agent. A person picks a user id from the ones
that have events, writes a question and presses Send; the app runs the question
on the agent deployment as an AG-UI run of that user and shows the answer as it
is written, the document passages it cited (name, page, paragraph, a link to the
document) and the user's recent events it read.
Questions asked for the same user continue one conversation (an AG-UI thread),
so the agent's memory holds what was said before.

The app speaks AG-UI, the protocol the agent serves: `POST api/run` starts a run
(`agent.chat_stream`, the agent's `/v1/run`) and passes the agent's event stream
on to the page as it is, every AG-UI event and keep-alive line of it:
`TEXT_MESSAGE_CONTENT` carries the answer's text, `TOOL_CALL_START` each lookup
the agent makes, and `RUN_FINISHED` the thread id, the citations and the events
read. The agent's credential stays in the app; the page never sees it.

A custom Hopsworks app: one process serving a JSON API under /api and a static
JavaScript UI, bound to 0.0.0.0:$APP_PORT, with /health for the readiness probe.
The UI calls the API with relative URLs, so the Hopsworks proxy mount
(/hopsworks-api/pythonapp/<project>/<app>/) works without the app knowing it.
"""

from __future__ import annotations

import json
import logging
import os
import threading
from functools import lru_cache
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

STATIC = Path(__file__).resolve().parent / "static"
EVENTS = {"name": "user_events", "version": 1}
_logger = logging.getLogger("helpdesk_app")

AGENT = "helpdeskagent"

app = FastAPI(title="Help desk", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


_login = threading.Lock()


@lru_cache(maxsize=1)
def _connect():
    import hopsworks

    return hopsworks.login()


def _project():
    # Deferred so the app starts and answers /health before the SDK connects.
    # One login at a time: two first requests arriving together would each log in,
    # and the second login closes the connection the first is still using.
    with _login:
        return _connect()


class Question(BaseModel):
    """What the UI sends."""

    user_id: int
    query: str = Field(min_length=1, max_length=2000)
    k: int = Field(default=25, ge=1, le=100)
    # The AG-UI thread an earlier run for this user belongs to; a new one when absent.
    thread_id: str | None = Field(default=None, max_length=200)


@app.get("/health")
def health() -> dict:
    """Readiness: the process serves; the agent is checked by /api/run."""
    return {"status": "ok"}


@app.get("/")
def index() -> FileResponse:
    """The UI."""
    return FileResponse(STATIC / "index.html")


@app.get("/api/users")
def users() -> list[int]:
    """The user ids that have events, to pick from."""
    fs = _project().get_feature_store()
    fg = fs.get_feature_group(EVENTS["name"], version=EVENTS["version"])
    ids = fg.select(["user_id"]).read(dataframe_type="pandas")["user_id"]
    return sorted(int(i) for i in ids.unique())


def _sse(event: dict) -> str:
    """One AG-UI event as a server-sent event."""
    return f"data: {json.dumps(event, default=str)}\n\n"


def _run(agent, question: Question):
    """The server-sent events of one run on the agent, as the agent sends them."""
    try:
        stream = agent.chat_stream(
            question.query,
            conversation_id=question.thread_id,
            # Who the customer is: keys the agent's per-user memory and labels its traces.
            subject=str(question.user_id),
            # What the agent reads beside the message: whose events, and how many passages.
            context={"user_id": question.user_id, "k": question.k},
        )
        # The agent's own stream, not read here: its lifecycle events, its RUN_ERROR
        # and the comment lines that keep the connection open all reach the page.
        yield from stream.sse()
    except Exception:  # noqa: BLE001 - shown to the user as the agent's error
        # The agent could not be reached, or the stream broke: said in AG-UI's shape,
        # after a blank line that ends whatever event was cut short. The cause goes
        # to the app's log, not to the browser.
        _logger.exception("the run on %s failed", AGENT)
        yield "\n" + _sse(
            {"type": "RUN_ERROR", "message": "The agent could not answer. Try again."}
        )


@app.post("/api/run")
def run(question: Question) -> StreamingResponse:
    """One question from one user as an AG-UI run on the agent, streamed."""
    agent = _project().get_agent_serving().get_agent(AGENT)
    if agent is None:
        raise HTTPException(status_code=503, detail=f"the agent {AGENT} is not deployed")
    return StreamingResponse(
        _run(agent, question),
        media_type="text/event-stream",
        # Not cached and not buffered on the way, so the answer arrives as it is written.
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("APP_PORT", "8080")))
