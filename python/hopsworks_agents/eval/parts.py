"""What a trial sends beyond text, and what it keeps of the reply beyond text.

Attachments go to the agent exactly as the chat panel sends them, because a
suite measures the agent people talk to: a picture or a recording as a part when
the agent declares that modality, a text file inlined into the message, and any
other file as a ``file`` part when the agent takes files. The rules are the
panel's (``ChatInput.classify`` in hopsworks-front); a change there is a change
here. The limits are the agent's own, read from its manifest
(``attachment_limits``) as the panel reads them, with the SDK's defaults for an
agent that declares none.

The reply's non-text parts -- and the parts of any artifacts it returned -- are
kept on the trial for the part checks to grade and for the run's page to show.
"""

from __future__ import annotations

import base64
import logging
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from hopsworks_agents.protocol.limits import DEFAULT_ATTACHMENT_LIMITS

from .models import Part


if TYPE_CHECKING:
    from collections.abc import Sequence


log = logging.getLogger(__name__)

#: The default limits, for an agent that declares none: a text file is inlined
#: up to this many bytes...
MAX_TEXT_BYTES = DEFAULT_ATTACHMENT_LIMITS["max_text_bytes"]
#: ...and a picture, a recording or a file is sent up to this many.
MAX_BINARY_BYTES = DEFAULT_ATTACHMENT_LIMITS["max_file_bytes"]
#: The largest output part whose bytes are stored with the run.
MAX_STORED_BYTES = 10 * 1024 * 1024
#: How much of one reply is held for grading: this many parts and this many
#: bytes of them, decoded. A reply is not bounded by its agent -- nothing stops
#: one returning a dozen large artifacts -- and each is otherwise decoded and
#: held at once. A part past the budget is listed with its type and size, and
#: neither graded on its content nor stored.
MAX_REPLY_PARTS = 64
MAX_REPLY_BYTES = 64 * 1024 * 1024

_TEXT_EXTENSIONS = re.compile(
    r"\.(txt|md|markdown|csv|tsv|json|jsonl|yaml|yml|xml|html|css|js|ts|tsx|jsx|py"
    r"|java|scala|sql|sh|toml|ini|cfg|conf|log)$",
    re.IGNORECASE,
)

#: The trial's error type when the agent cannot take what the task attaches.
MODALITY_NOT_ACCEPTED = "MODALITY_NOT_ACCEPTED"
#: The trial's error type when an attachment, or all of them together, is over
#: the agent's limit.
ATTACHMENT_TOO_LARGE = "ATTACHMENT_TOO_LARGE"
#: The trial's error type when the task attaches more files than a message may.
TOO_MANY_ATTACHMENTS = "TOO_MANY_ATTACHMENTS"


@dataclass
class _Delivery:
    """The first turn's extra content, or why the task cannot be sent at all."""

    #: Inlined text files, appended to the turn's text.
    inlined: list[str] = field(default_factory=list)
    #: Protocol content parts, sent after the text part.
    parts: list[dict[str, Any]] = field(default_factory=list)
    #: The trial's error type and message when an attachment cannot be sent.
    refusal: tuple[str, str] | None = None

    def _text(self, text: str) -> str:
        """The turn's text with the text files inlined, as the panel joins them."""
        return "\n\n".join(piece for piece in (text, *self.inlined) if piece)


def _input_modalities(manifest: dict[str, Any] | None) -> list[str]:
    """What the agent accepts, as the chat panel reads it: text alone unless it says more.

    The panel's rule exactly (``parseModalities`` in hopsworks-front): the
    declared list when it is a list of strings, and text only otherwise -- for
    an agent that declares nothing and for a list that is not what it should
    be. A run that sent such an agent a picture would be grading a message the
    panel never sends it.
    """
    custom = ((manifest or {}).get("capabilities") or {}).get("custom") or {}
    hopsworks = custom.get("hopsworks") if isinstance(custom, dict) else None
    declared = (hopsworks or {}).get("input_modalities")
    if isinstance(declared, list) and all(isinstance(m, str) for m in declared):
        return list(declared)
    return ["text"]


def _limits(manifest: dict[str, Any] | None) -> dict[str, int]:
    """How much a message to this agent may carry: its declared limits over the defaults.

    An agent on an SDK that declared none gets the defaults, which are what the
    chat panel applies to it too.
    A declared number that is not a positive integer is ignored for the same
    reason: the panel would fall back, and a run must send what the panel sends.
    """
    custom = ((manifest or {}).get("capabilities") or {}).get("custom") or {}
    hopsworks = custom.get("hopsworks") if isinstance(custom, dict) else None
    declared = (hopsworks or {}).get("attachment_limits")
    limits = dict(DEFAULT_ATTACHMENT_LIMITS)
    if isinstance(declared, dict):
        for key in limits:
            value = declared.get(key)
            if isinstance(value, int) and not isinstance(value, bool) and value > 0:
                limits[key] = value
    return limits


def _kind(part: Part) -> str:
    """How the panel would deliver this file: image, audio, text or file."""
    media = (part.media_type or "").lower()
    if media.startswith("image/"):
        return "image"
    if media.startswith("audio/"):
        return "audio"
    if _TEXT_EXTENSIONS.search(part.name or "") or media.startswith("text/"):
        return "text"
    return "file"


def _delivered_as(part: Part, accepts: list[str]) -> str | None:
    """How this file goes to an agent accepting these modalities, or None when it cannot.

    An image or a recording the agent does not declare falls through to the
    file rules, as it does in the panel: a PNG sent to an agent that takes files
    but not images arrives as a file.
    """
    kind = _kind(part)
    if kind in ("image", "audio") and kind not in accepts:
        kind = "text" if _TEXT_EXTENSIONS.search(part.name or "") else "file"
    if kind == "file" and "file" not in accepts:
        return None
    return kind


def _size_limit(kind: str, limits: dict[str, int]) -> int:
    """The largest a file delivered this way may be."""
    return limits["max_text_bytes"] if kind == "text" else limits["max_file_bytes"]


def _refusal(
    attached: Sequence[Part], manifest: dict[str, Any] | None, text: str = ""
) -> tuple[str, str] | None:
    """Why these attachments cannot be sent to this agent, or None when they can.

    Decided from each file's name, type and size alone, so it can be asked of
    a task's listing before a byte is downloaded and again of the bytes
    themselves: the two answers come from one rule and cannot disagree.
    Anything the agent cannot take refuses the trial, named, because sending it
    anyway would grade the agent on a request it said it cannot read, and
    dropping it would grade it on a question without the thing the question
    is about.
    """
    accepts = _input_modalities(manifest)
    limits = _limits(manifest)
    if len(attached) > limits["max_files"]:
        return (
            TOO_MANY_ATTACHMENTS,
            f"the task attaches {len(attached)} files and the agent takes "
            f"{limits['max_files']} a message (attachment_limits.max_files in its "
            "manifest)",
        )
    sizes = [max(part.size, len(part.data)) for part in attached]
    if sum(sizes) > limits["max_total_bytes"]:
        return (
            ATTACHMENT_TOO_LARGE,
            f"the task's attachments are {sum(sizes)} bytes together and the agent "
            f"takes {limits['max_total_bytes']} a message "
            "(attachment_limits.max_total_bytes in its manifest)",
        )
    # The least the request can weigh: the question as it is and every other
    # file in base64, with nothing for the JSON around them. A floor, so a
    # task is refused here only when it cannot fit; one that is close is sent,
    # and the agent, which measures the request itself, has the last word.
    request = len(text.encode())
    for part, size in zip(attached, sizes, strict=True):
        kind = _delivered_as(part, accepts)
        if kind is None:
            return (
                MODALITY_NOT_ACCEPTED,
                f"the task attaches {part.name} ({part.media_type or 'no media type'}) "
                f"and the agent accepts only {', '.join(accepts)}: declare the "
                "modality on the agent (input_modalities) or attach something it reads",
            )
        limit = _size_limit(kind, limits)
        if size > limit:
            how = (
                "a text file is inlined into the message"
                if kind == "text"
                else "an attachment is sent"
            )
            return (
                ATTACHMENT_TOO_LARGE,
                f"{part.name} is {size} bytes; {how} up to {limit} bytes, as the "
                "chat panel does",
            )
        request += size if kind == "text" else 4 * ((size + 2) // 3)
    if request > limits["max_request_bytes"]:
        return (
            ATTACHMENT_TOO_LARGE,
            f"the message would be at least {request} bytes as sent and the agent "
            f"takes a request of {limits['max_request_bytes']} "
            "(attachment_limits.max_request_bytes in its manifest)",
        )
    return None


def _deliver(
    attached: Sequence[Part], manifest: dict[str, Any] | None, text: str = ""
) -> _Delivery:
    """The first turn's attachments, as the chat panel would send them."""
    delivery = _Delivery()
    delivery.refusal = _refusal(attached, manifest, text)
    if delivery.refusal is not None:
        return delivery
    accepts = _input_modalities(manifest)
    for part in attached:
        kind = _delivered_as(part, accepts)
        if kind == "text":
            content = part.data.decode("utf-8", errors="replace")
            delivery.inlined.append(
                f"--- Attached file: {part.name} ---\n{content}\n--- End of {part.name} ---"
            )
            continue
        encoded = base64.b64encode(part.data).decode()
        media_type = part.media_type or "application/octet-stream"
        if kind == "file":
            delivery.parts.append(
                {
                    "type": "file",
                    "name": part.name,
                    "media_type": media_type,
                    "data": encoded,
                }
            )
        else:
            delivery.parts.append(
                {"type": kind, "media_type": media_type, "data": encoded}
            )
    return delivery


def _decoded(raw: Any) -> bytes | None:
    """A part's bytes out of its base64, or None when what it carries is not base64.

    None and empty are different answers: an agent may return an empty file,
    and a part whose data cannot be decoded returned nothing at all.
    """
    if raw is None or raw == "":
        return b""
    if not isinstance(raw, str):
        return None
    try:
        # Line breaks are allowed in base64 and nothing else is: without
        # `validate` a string of anything decodes to whatever survives.
        return base64.b64decode("".join(raw.split()), validate=True)
    except ValueError:
        return None


def _part_from(
    raw: Any, artifact: str = "", index: int = 0, room: int | None = None
) -> Part | None:
    """One protocol content part as a :class:`Part`, or None for text.

    ``room`` is how many bytes may still be held of this reply; a part that
    does not fit is listed by its size without being decoded.
    """
    if not isinstance(raw, dict):
        return None
    kind = str(raw.get("type") or "")
    if kind in ("", "text"):
        return None
    if kind == "url":
        return Part(
            type="url",
            media_type=str(raw.get("media_type") or ""),
            name=str(raw.get("name") or raw.get("url") or ""),
            url=str(raw.get("url") or ""),
            artifact=artifact,
        )
    media_type = str(raw.get("media_type") or "")
    encoded = raw.get("data")
    # the decoded size, from the encoded length less its padding
    estimate = len(encoded.rstrip("=")) * 3 // 4 if isinstance(encoded, str) else 0
    over_budget = room is not None and estimate > room
    decoded = b"" if over_budget else _decoded(encoded)
    data = decoded or b""
    kind_out = kind if kind in ("image", "audio", "file") else "file"
    # No bytes is a file an agent may mean to return, and a picture or a
    # recording it cannot: an agent whose chart failed to render sends an image
    # part with nothing in it, and that is not the chart the task asked for.
    malformed = decoded is None or (
        not over_budget and not data and kind_out in ("image", "audio")
    )
    name = str(raw.get("name") or "") or (artifact if artifact else "")
    if not name:
        extension = media_type.split("/", 1)[-1].split(";", 1)[0].strip() or "bin"
        name = f"{kind}-{index + 1}.{extension}"
    return Part(
        type=kind_out,
        media_type=media_type,
        name=name,
        data=data,
        size=estimate if over_budget else len(data),
        artifact=artifact,
        malformed=malformed,
        # nothing to store of a part with no readable bytes, or one not held
        kept=malformed or over_budget,
        not_held=over_budget,
    )


def _parts_of(body: dict[str, Any]) -> list[Part]:
    """Everything a reply carried beyond text: its message's parts, then its artifacts'.

    Held up to a budget (``MAX_REPLY_PARTS``, ``MAX_REPLY_BYTES``); what is past
    it is still listed, so the trial shows the agent returned it.
    """
    parts: list[Part] = []
    held = 0

    def add(raw: Any, artifact: str = "") -> bool:
        nonlocal held
        room = MAX_REPLY_BYTES - held if len(parts) < MAX_REPLY_PARTS else 0
        part = _part_from(raw, artifact=artifact, index=len(parts), room=room)
        if part is None:
            return False
        held += len(part.data)
        parts.append(part)
        return True

    content = (body.get("message") or {}).get("content") or []
    for raw in content if isinstance(content, list) else []:
        add(raw)
    for artifact in body.get("artifacts") or []:
        if not isinstance(artifact, dict):
            continue
        name = str(artifact.get("name") or artifact.get("id") or "")
        for raw in artifact.get("parts") or []:
            if add(raw, name):
                continue
            if isinstance(raw, dict) and raw.get("type") == "text":
                # An artifact made of text is a file the agent returned, not
                # more of its reply: kept, so a file check can read it.
                text = str(raw.get("text") or "").encode()
                fits = len(parts) < MAX_REPLY_PARTS and held + len(text) <= (
                    MAX_REPLY_BYTES
                )
                held += len(text) if fits else 0
                parts.append(
                    Part(
                        type="file",
                        media_type="text/plain",
                        name=name or f"artifact-{len(parts) + 1}.txt",
                        data=text if fits else b"",
                        size=len(text),
                        artifact=name,
                        kept=not fits,
                        not_held=not fits,
                    )
                )
    return parts


_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")


def _segment(value: str, fallback: str = "part") -> str:
    """A name safe as one path segment: no separators, no leading dot."""
    # No run of dots either: the backend reads a stored part back by this name
    # and refuses one that could climb out of its folder.
    cleaned = re.sub(r"\.{2,}", ".", _UNSAFE.sub("_", value or "")).lstrip(".")[:120]
    return cleaned or fallback


def _trial_dir(task_id: str, task_version: int, trial_index: int) -> str:
    """The folder one trial's outputs are stored in, under the run's outputs."""
    return _segment(f"{task_id}-v{task_version}-t{trial_index}", "trial")
