# ruff: noqa: INP001
"""Help desk.

A support chat over the help desk agent, for the support team, with the customers'
events beside it. The chat is AG-UI end to end, and none of it is written here: the
page is Hopsworks' chat page (`@hopsworks/agent-chat`, React on CopilotKit, an AG-UI
client) and `hopsworks-agent-chat`, the package's chat server, runs beside this
process and reaches the agent's `/v1/run`. It decides who is chatting (the signed-in
Hopsworks member, the subject of every run), keeps each person's conversations
apart, and holds the way to the agent, so no credential reaches the browser.

This process serves what the help desk adds:

- the page, built from `web/` with the package when the app starts (`start.sh`);
- `chat/*`, forwarded as it is to the chat server, streamed;
- the data the page shows beside the chat: the customers to narrow a question to
  (`api/users`), the latest events (`api/events`), the events a question across
  customers matched (`api/events/found`), a cited passage (`api/passage`) and the
  document it is from (`api/document`), which the page shows beside the chat.

The page tells the agent which customer a question is narrowed to as AG-UI context
(`user_id`), and shows the agent's `find_events` tool call as a button that lists
what it found. A custom Hopsworks app, created with `agent=` so Hopsworks tells it
where the agent is; bound to 0.0.0.0:$APP_PORT, with /health for the readiness
probe. The page calls everything with relative URLs, so the Hopsworks proxy mount
(/hopsworks-api/pythonapp/<project>/<app>/) works without the app knowing it.
"""

from __future__ import annotations

import json
import os
import threading
from functools import lru_cache
from pathlib import Path

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from starlette.background import BackgroundTask

# Where `start.sh` builds the page, and where the chat server listens.
PAGE = Path(os.environ.get("HELPDESK_PAGE_DIR", "/tmp/helpdesk-page"))
CHAT_SERVER = f"http://127.0.0.1:{os.environ.get('CHAT_PORT', '8081')}"
EVENTS = {"name": "user_events", "version": 1}
CHUNKS = {"name": "helpdesk_doc_chunks", "version": 1}

RECENT_EVENTS = 20  # a customer's events shown beside the conversation
LATEST_EVENTS = 50  # events of all customers shown when no customer is picked
MAX_FOUND = 200  # events listed for a question across customers
FOUND_FIELDS = ("user_id", "event_time", "event_type", "product_name", "amount")
PASSAGE_FIELDS = ("doc_name", "url", "page", "offset", "text")
# The project's files, as this app sees them: a chunk's `path` is
# /Projects/<project>/<folder>/<document>, which is <folder>/<document> here.
PROJECT_FILES = Path(os.environ.get("HOPSFS_MOUNT", "/hopsfs"))
# Not passed on in either direction: they describe one connection, not the message.
HOP_HEADERS = {
    "connection",
    "content-encoding",
    "content-length",
    "host",
    "keep-alive",
    "transfer-encoding",
    "upgrade",
}

app = FastAPI(title="Help desk", docs_url=None, redoc_url=None)
_login = threading.Lock()


@lru_cache(maxsize=1)
def _connect():
    import hopsworks

    project = hopsworks.login()
    # The feature store client imports its packages on first use. Here, under the
    # lock: two requests importing them at once deadlock on the import, and the one
    # that loses leaves the package half imported.
    project.get_feature_store()
    return project


def _feature_group(named: dict):
    # Deferred so the app starts and answers /health before the SDK connects.
    # One login at a time: two first requests arriving together would each log in,
    # and the second login closes the connection the first is still using.
    with _login:
        project = _connect()
    return project.get_feature_store().get_feature_group(named["name"], version=named["version"])


def _records(rows) -> list[dict]:
    return json.loads(rows.to_json(orient="records", date_format="iso"))


@app.get("/health")
def health() -> dict:
    """Readiness: the process serves; the chat server and the agent answer for themselves."""
    return {"status": "ok"}


# region The data beside the chat


@app.get("/api/users")
def users() -> list[int]:
    """The user ids that have events, to narrow a question to."""
    ids = _feature_group(EVENTS).select(["user_id"]).read(dataframe_type="pandas")["user_id"]
    return sorted(int(i) for i in ids.unique())


@app.get("/api/events")
def events(user_id: int | None = None) -> list[dict]:
    """The most recent events, latest first: one customer's, or all customers' without `user_id`."""
    fg = _feature_group(EVENTS)
    # All customers' events are sorted here, which suits a table of thousands of
    # rows; a larger one needs the latest rows picked in the query.
    scope = fg if user_id is None else fg.filter(fg.user_id == user_id)
    rows = scope.read(online=True, dataframe_type="pandas")
    if len(rows):
        latest = LATEST_EVENTS if user_id is None else RECENT_EVENTS
        rows = rows.sort_values("event_time", ascending=False).head(latest)
    return _records(rows)


@app.get("/api/events/found")
def found_events(product: str = "", event_type: str = "", user_id: int | None = None) -> dict:
    """What a `find_events` call of the agent matched, for the page to list.

    The page gives the arguments of the tool call the agent made (they arrive whole
    in the AG-UI stream; the tool's result is cut short there) and this reads the
    same events the same way, so the list is the one the agent answered from.
    """
    rows = _feature_group(EVENTS).read(online=True, dataframe_type="pandas")
    if product.strip():
        names = rows["product_name"].astype(str)
        rows = rows[names.str.contains(product.strip(), case=False, regex=False)]
    if event_type.strip():
        rows = rows[rows["event_type"].astype(str).str.lower() == event_type.strip().lower()]
    if user_id is not None:
        rows = rows[rows["user_id"] == user_id]
    found = rows.sort_values("event_time", ascending=False).head(MAX_FOUND)
    found = found[[c for c in FOUND_FIELDS if c in found.columns]]
    return {
        "matched": len(rows),
        "customers": int(rows["user_id"].nunique()),
        "events": _records(found),
    }


@app.get("/api/passage")
def passage(doc: str, page: int, offset: int) -> dict:
    """One passage of a document, as the agent read it: what a citation points at."""
    fg = _feature_group(CHUNKS)
    rows = (
        fg.select(list(PASSAGE_FIELDS))
        .filter((fg.doc_name == doc) & (fg.page == page) & (fg.offset == offset))
        .read(dataframe_type="pandas")
    )
    if not len(rows):
        raise HTTPException(status_code=404, detail="no such passage")
    return _records(rows.head(1))[0]


@app.get("/api/document")
def document(doc: str) -> FileResponse:
    """A document the agent answers from, to read in the page.

    Only a document that was ingested: where it is comes from its chunks, never
    from the request, and it is served only from the project's files.
    """
    fg = _feature_group(CHUNKS)
    rows = fg.select(["doc_name", "path"]).filter(fg.doc_name == doc).read(dataframe_type="pandas")
    if not len(rows):
        raise HTTPException(status_code=404, detail="no such document")
    # /Projects/<project>/<folder>/<document>, without its first two parts.
    inside = Path(*Path(str(rows["path"].iloc[0])).parts[3:])
    file = (PROJECT_FILES / inside).resolve()
    if not file.is_relative_to(PROJECT_FILES.resolve()) or not file.is_file():
        raise HTTPException(status_code=404, detail="the document is not in the project")
    # Shown, not downloaded, and as nothing that runs: a page of the project's
    # files is not a page of this app.
    return FileResponse(
        file,
        content_disposition_type="inline",
        filename=file.name,
        headers={"X-Content-Type-Options": "nosniff", "Content-Security-Policy": "sandbox"},
    )


# endregion

# region The chat: forwarded to the chat server


@lru_cache(maxsize=1)
def _chat_client() -> httpx.AsyncClient:
    # No read timeout: a reply is a stream that stays open while the agent works.
    return httpx.AsyncClient(base_url=CHAT_SERVER, timeout=httpx.Timeout(10, read=None))


def _passed_on(headers) -> list[tuple[str, str]]:
    """The headers of a message without the ones of its connection, repeats kept.

    Going in they carry who is asking: the cookie of a visitor and the proxy's
    signed `X-Hopsworks-User` headers, which the chat server verifies itself.
    Coming back, each `Set-Cookie`.
    """
    return [(name, value) for name, value in headers.items() if name.lower() not in HOP_HEADERS]


@app.api_route("/chat/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE"])
async def chat(path: str, request: Request) -> StreamingResponse:
    """Everything under `chat/`, handed to the chat server and streamed back."""
    client = _chat_client()
    forwarded = client.build_request(
        request.method,
        f"/{path}",
        params=list(request.query_params.multi_items()),
        headers=_passed_on(request.headers),
        # Read whole: a question and its attachments, which the chat server caps.
        content=await request.body(),
    )
    try:
        reply = await client.send(forwarded, stream=True)
    except httpx.HTTPError:
        raise HTTPException(status_code=502, detail="the chat server is not answering") from None
    response = StreamingResponse(
        reply.aiter_raw(),
        status_code=reply.status_code,
        background=BackgroundTask(reply.aclose),
    )
    # Not the response's own defaults: the chat server's headers, each of them.
    response.raw_headers = [
        (name.encode("latin-1"), value.encode("latin-1"))
        for name, value in reply.headers.multi_items()
        if name.lower() not in HOP_HEADERS
    ]
    return response


# endregion

# region The page


@app.get("/")
def index() -> FileResponse:
    """The page, as `start.sh` built it."""
    built = PAGE / "index.html"
    if not built.is_file():
        raise HTTPException(status_code=503, detail="the page is not built yet")
    return FileResponse(built, headers={"Cache-Control": "no-cache"})


# After the routes above, so it serves only what they do not: the page's script,
# styles and chunks. `check_dir=False`: the page is built after this module loads.
app.mount("/", StaticFiles(directory=PAGE, check_dir=False), name="page")

# endregion

if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("APP_PORT", "8080")))
