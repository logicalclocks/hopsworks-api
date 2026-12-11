# ruff: noqa: INP001
"""Help desk.

A support chat over the help desk agent, for the support team. A question is
general by default (what the documents say, or something across customers); picking
a customer (a user id that has events) narrows the questions that follow to that
customer. The latest events (`api/events`), of all customers or of the picked
one, are shown above the conversation and in a panel beside it.
Each question is an AG-UI run on the agent deployment, and the page shows the answer
as it is written, with each citation numbered and the passages it cited under it
(name, page, paragraph, a link to the document).
A chat is one conversation (an AG-UI thread), so the agent's memory holds what
was said before. The chats belong to the person using the app, the signed-in
Hopsworks member (`signed_user`), not to a customer: the sidebar lists that
person's earlier chats, read from the agent's memory (`api/conversations`), and
opens any of them to continue it.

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

import hashlib
import hmac
import json
import logging
import os
import threading
import time
from functools import lru_cache
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

STATIC = Path(__file__).resolve().parent / "static"
EVENTS = {"name": "user_events", "version": 1}
_logger = logging.getLogger("helpdesk_app")

AGENT = "helpdeskagent"
MAX_CHATS = 20  # chats listed in the sidebar
RECENT_EVENTS = 20  # a customer's events shown above the conversation
LATEST_EVENTS = 50  # events of all customers shown when no customer is picked
TITLE_CHARS = 60
# Whose memory a chat is kept under when the app is not told who is signed in
# (created without `sign_identity=True`): everyone using the app shares the chats.
SHARED_SUBJECT = "helpdesk"
IDENTITY_MAX_AGE_S = 300  # how old a signed user header may be

app = FastAPI(title="Help desk", docs_url=None, redoc_url=None)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


_login = threading.Lock()


@lru_cache(maxsize=1)
def _connect():
    import hopsworks

    project = hopsworks.login()
    # The feature store and serving clients import their packages on first use.
    # Here, under the lock: two requests importing them at once deadlock on the
    # import, and the one that loses leaves the package half imported.
    project.get_feature_store()
    project.get_agent_serving()
    return project


def _project():
    # Deferred so the app starts and answers /health before the SDK connects.
    # One login at a time: two first requests arriving together would each log in,
    # and the second login closes the connection the first is still using.
    with _login:
        return _connect()


class Question(BaseModel):
    """What the UI sends."""

    # The customer the question is narrowed to; none for a general question.
    user_id: int | None = None
    query: str = Field(min_length=1, max_length=2000)
    k: int = Field(default=25, ge=1, le=100)
    # The AG-UI thread an earlier run of this chat belongs to; a new one when absent.
    thread_id: str | None = Field(default=None, max_length=200)


@app.get("/health")
def health() -> dict:
    """Readiness: the process serves; the agent is checked by /api/run."""
    return {"status": "ok"}


@app.get("/")
def index() -> FileResponse:
    """The UI."""
    return FileResponse(STATIC / "index.html")


def signed_user(headers, key: str | None = None, now: float | None = None) -> str | None:
    """The project member the Hopsworks proxy signed this request for, or None.

    An app created with `sign_identity=True` gets every member's request with
    `X-Hopsworks-User`, `X-Hopsworks-User-Time` (epoch seconds) and
    `X-Hopsworks-User-Signature`: the hex HMAC-SHA256 of the name and the time
    joined by a newline, under the key in `HOPSWORKS_APP_IDENTITY_KEY`. A name is
    believed only with a signature that verifies and a time of the last minutes;
    a public-link visitor is signed with an empty name.
    """
    key = key if key is not None else os.environ.get("HOPSWORKS_APP_IDENTITY_KEY", "")
    user = headers.get("x-hopsworks-user")
    stamp = headers.get("x-hopsworks-user-time")
    signature = headers.get("x-hopsworks-user-signature")
    if not key or not user or stamp is None or signature is None or not stamp.isdigit():
        return None
    if abs((time.time() if now is None else now) - int(stamp)) > IDENTITY_MAX_AGE_S:
        return None
    expected = hmac.new(key.encode(), f"{user}\n{stamp}".encode(), hashlib.sha256).hexdigest()
    return user if hmac.compare_digest(expected, signature.lower()) else None


@app.get("/api/me")
def me(request: Request) -> dict:
    """Who is signed in to Hopsworks, for the page's sidebar; null when not known."""
    return {"user": signed_user(request.headers)}


@app.get("/api/users")
def users() -> list[int]:
    """The user ids that have events, to pick from."""
    fs = _project().get_feature_store()
    fg = fs.get_feature_group(EVENTS["name"], version=EVENTS["version"])
    ids = fg.select(["user_id"]).read(dataframe_type="pandas")["user_id"]
    return sorted(int(i) for i in ids.unique())


@app.get("/api/events")
def events(user_id: int | None = None) -> list[dict]:
    """The most recent events, latest first: one customer's, or all customers' without `user_id`."""
    fs = _project().get_feature_store()
    fg = fs.get_feature_group(EVENTS["name"], version=EVENTS["version"])
    # All customers' events are sorted here, which suits a table of thousands of
    # rows; a larger one needs the latest rows picked in the query.
    scope = fg if user_id is None else fg.filter(fg.user_id == user_id)
    rows = scope.read(online=True, dataframe_type="pandas")
    if len(rows):
        latest = LATEST_EVENTS if user_id is None else RECENT_EVENTS
        rows = rows.sort_values("event_time", ascending=False).head(latest)
    return json.loads(rows.to_json(orient="records", date_format="iso"))


def _subject(request: Request) -> str:
    """Whose chats these are: the signed-in member's, else the ones everyone shares."""
    return signed_user(request.headers) or SHARED_SUBJECT


def _agent():
    agent = _project().get_agent_serving().get_agent(AGENT)
    if agent is None:
        raise HTTPException(status_code=503, detail=f"the agent {AGENT} is not deployed")
    return agent


# A chat is titled by its first question, which never changes: read once per chat.
_titles: dict[str, str] = {}


def _title(agent, conversation_id: str) -> str:
    if conversation_id not in _titles:
        messages = agent.memory_transcript(conversation_id)["messages"]
        first = next((str(m["content"]) for m in messages if m.get("role") == "user"), "")
        if not first:
            return "Chat"  # not stored yet: asked again next time
        _titles[conversation_id] = " ".join(first.split())[:TITLE_CHARS]
    return _titles[conversation_id]


@app.get("/api/conversations")
def conversations(request: Request) -> list[dict]:
    """The chats of the person using the app, most recent first, from the agent's memory."""
    agent = _agent()
    listed = agent.memory_conversations(subject=_subject(request), limit=MAX_CHATS)
    return [
        {
            "id": c["conversation_id"],
            "title": _title(agent, c["conversation_id"]),
            "last_active_at": c.get("last_active_at"),
            "message_count": c.get("message_count"),
        }
        for c in listed
    ]


@app.get("/api/conversations/{conversation_id}")
def conversation(conversation_id: str, request: Request) -> dict:
    """One of the person's chats: what was asked and answered, in order."""
    stored = _agent().memory_transcript(conversation_id)
    # Only their own: a chat id alone does not open another person's chat.
    if not stored["messages"] or stored.get("subject") != _subject(request):
        raise HTTPException(status_code=404, detail="no such chat")
    return {
        "id": conversation_id,
        "messages": [
            {"role": m["role"], "content": str(m["content"]), "created_at": m.get("created_at")}
            for m in stored["messages"]
            if m.get("role") in ("user", "assistant") and m.get("content")
        ],
    }


def _sse(event: dict) -> str:
    """One AG-UI event as a server-sent event."""
    return f"data: {json.dumps(event, default=str)}\n\n"


def _run(agent, question: Question, subject: str):
    """The server-sent events of one run on the agent, as the agent sends them."""
    try:
        stream = agent.chat_stream(
            question.query,
            conversation_id=question.thread_id,
            # Who is asking: keys the agent's per-user memory and labels its traces.
            subject=subject,
            # What the agent reads beside the message: how many passages and, when the
            # question is narrowed to a customer, whose events.
            context={
                "k": question.k,
                **({} if question.user_id is None else {"user_id": question.user_id}),
            },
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
def run(question: Question, request: Request) -> StreamingResponse:
    """One question as an AG-UI run on the agent, streamed."""
    return StreamingResponse(
        _run(_agent(), question, _subject(request)),
        media_type="text/event-stream",
        # Not cached and not buffered on the way, so the answer arrives as it is written.
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("APP_PORT", "8080")))
