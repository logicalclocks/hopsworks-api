"""How much one message may carry, declared by the agent and enforced at its door.

An agent says in its manifest how many files a message may attach and how large
they and the whole request may be.
Every client -- the chat panel, the chat app, the evaluation runner -- reads the
numbers from there instead of keeping a copy, so an agent built for twenty
pictures a message says so once.

The request size is also enforced here, before a byte of an oversized body is
parsed: a pod that reads whatever it is sent can be taken down by one request.
The other numbers are what a client is told, and what it refuses a file by
before sending it.
"""

from __future__ import annotations

import json
from typing import Any


#: What an agent that says nothing allows.
#: `max_total_bytes` is the files of one message together, before encoding;
#: `max_request_bytes` is the request as sent, which base64 makes a third larger.
DEFAULT_ATTACHMENT_LIMITS: dict[str, int] = {
    "max_files": 10,
    "max_text_bytes": 256 * 1024,
    "max_file_bytes": 5 * 1024 * 1024,
    "max_total_bytes": 20 * 1024 * 1024,
    "max_request_bytes": 32 * 1024 * 1024,
}


def _resolve_limits(given: dict[str, int] | None) -> dict[str, int]:
    """The defaults with an agent's own numbers over them, checked.

    Refused rather than corrected: a limit that contradicts another -- one file
    allowed to be larger than all of them together, a request too small to
    carry what the message may attach -- would be published to every client
    and fail there, far from the line that set it.
    """
    limits = dict(DEFAULT_ATTACHMENT_LIMITS)
    for key, value in (given or {}).items():
        if key not in DEFAULT_ATTACHMENT_LIMITS:
            raise ValueError(
                f"attachment_limits has no {key!r}; it takes "
                f"{', '.join(DEFAULT_ATTACHMENT_LIMITS)}"
            )
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"attachment_limits[{key!r}] must be a positive integer")
        limits[key] = value
    if limits["max_file_bytes"] > limits["max_total_bytes"]:
        raise ValueError(
            "attachment_limits: max_file_bytes is over max_total_bytes, so a file "
            "of the size allowed could never be sent"
        )
    # base64 turns three bytes into four
    encoded = -(-limits["max_total_bytes"] * 4 // 3)
    if encoded > limits["max_request_bytes"]:
        raise ValueError(
            "attachment_limits: max_request_bytes is too small for "
            f"max_total_bytes once encoded ({encoded} bytes); raise it to at least "
            "that, with room for the message itself"
        )
    return limits


class _RequestSizeLimit:
    """Refuse a request body over the limit, without reading past it.

    ASGI rather than a route dependency so it covers every way a turn arrives --
    the chat routes, the AG-UI run, the A2A bindings -- and runs before the
    body is parsed.
    A declared `Content-Length` is refused at once; a body sent without one is
    counted as it streams, and refused when it crosses the limit.
    """

    def __init__(self, app: Any, max_bytes: int):
        self._app = app
        self._max_bytes = max_bytes

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] != "http" or scope.get("method") not in (
            "POST",
            "PUT",
            "PATCH",
        ):
            await self._app(scope, receive, send)
            return
        declared = _content_length(scope)
        if declared is not None and declared > self._max_bytes:
            await self._refuse(send)
            return

        seen = 0
        started = False
        refused = False

        async def counted() -> Any:
            nonlocal seen, refused
            message = await receive()
            if message["type"] == "http.request":
                seen += len(message.get("body") or b"")
                if seen > self._max_bytes:
                    refused = True
                    # The handler sees the client gone, and stops reading.
                    return {"type": "http.disconnect"}
            return message

        async def guarded(message: Any) -> None:
            nonlocal started
            if refused and not started:
                # The body crossed the limit before anything was answered: the
                # app's own reply to the cut-off body is dropped for the refusal.
                return
            if message["type"] == "http.response.start":
                started = True
            await send(message)

        await self._app(scope, counted, guarded)
        if refused and not started:
            await self._refuse(send)

    async def _refuse(self, send: Any) -> None:
        body = json.dumps(
            {
                "detail": {
                    "code": "request_too_large",
                    "message": (
                        f"The request is over this agent's limit of "
                        f"{self._max_bytes} bytes (attachment_limits."
                        "max_request_bytes in its manifest)."
                    ),
                    "retryable": False,
                }
            }
        ).encode()
        await send(
            {
                "type": "http.response.start",
                "status": 413,
                "headers": [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(body)).encode()),
                ],
            }
        )
        await send({"type": "http.response.body", "body": body})


def _content_length(scope: Any) -> int | None:
    for name, value in scope.get("headers") or []:
        if name == b"content-length":
            try:
                return int(value)
            except ValueError:
                return None
    return None
