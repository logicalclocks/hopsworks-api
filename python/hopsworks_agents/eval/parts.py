"""What a trial sends beyond text, and what it keeps of the reply beyond text.

Attachments go to the agent exactly as the chat panel sends them, because a
suite measures the agent people talk to: a picture or a recording as a part when
the agent declares that modality, a text file inlined into the message, and any
other file as a ``file`` part when the agent takes files. The rules and limits
are the panel's (``ChatInput.classify`` in hopsworks-front); a change there is a
change here.

The reply's non-text parts -- and the parts of any artifacts it returned -- are
kept on the trial for the part checks to grade and for the run's page to show.
"""

from __future__ import annotations

import base64
import logging
import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from .models import Part


if TYPE_CHECKING:
    from collections.abc import Sequence


log = logging.getLogger(__name__)

#: The chat panel's limits: a text file is inlined up to this many bytes...
MAX_TEXT_BYTES = 256 * 1024
#: ...and a picture, a recording or a file is sent up to this many.
MAX_BINARY_BYTES = 5 * 1024 * 1024
#: The largest output part whose bytes are stored with the run.
MAX_STORED_BYTES = 10 * 1024 * 1024

_TEXT_EXTENSIONS = re.compile(
    r"\.(txt|md|markdown|csv|tsv|json|jsonl|yaml|yml|xml|html|css|js|ts|tsx|jsx|py"
    r"|java|scala|sql|sh|toml|ini|cfg|conf|log)$",
    re.IGNORECASE,
)

#: The trial's error type when the agent cannot take what the task attaches.
MODALITY_NOT_ACCEPTED = "MODALITY_NOT_ACCEPTED"
#: The trial's error type when an attachment is over the chat panel's limit.
ATTACHMENT_TOO_LARGE = "ATTACHMENT_TOO_LARGE"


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


def _input_modalities(manifest: dict[str, Any] | None) -> list[str] | None:
    """What the agent says it accepts, or None when its manifest does not say.

    None is an older SDK, which had no word for it: everything is sent and the
    agent answers for itself, rather than a run refusing tasks the agent might
    well handle.
    """
    custom = ((manifest or {}).get("capabilities") or {}).get("custom") or {}
    hopsworks = custom.get("hopsworks") if isinstance(custom, dict) else None
    declared = (hopsworks or {}).get("input_modalities")
    if isinstance(declared, list):
        return [str(m) for m in declared]
    return None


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


def _deliver(attached: Sequence[Part], manifest: dict[str, Any] | None) -> _Delivery:
    """The first turn's attachments, as the chat panel would send them.

    An image or a recording the agent does not declare falls through to the
    file rules, as it does in the panel: a PNG sent to an agent that takes files
    but not images arrives as a file. Anything the agent cannot take at all
    refuses the trial, named, because sending it anyway would grade the agent on
    a request it said it cannot read, and dropping it would grade it on a
    question without the thing the question is about.
    """
    delivery = _Delivery()
    accepts = _input_modalities(manifest)

    def takes(modality: str) -> bool:
        return accepts is None or modality in accepts

    for part in attached:
        kind = _kind(part)
        if kind in ("image", "audio") and not takes(kind):
            kind = "text" if _TEXT_EXTENSIONS.search(part.name or "") else "file"
        if kind == "text":
            if len(part.data) > MAX_TEXT_BYTES:
                delivery.refusal = (
                    ATTACHMENT_TOO_LARGE,
                    f"{part.name} is {len(part.data)} bytes; a text file is inlined "
                    f"into the message up to {MAX_TEXT_BYTES} bytes, as the chat "
                    "panel does",
                )
                return delivery
            content = part.data.decode("utf-8", errors="replace")
            delivery.inlined.append(
                f"--- Attached file: {part.name} ---\n{content}\n--- End of {part.name} ---"
            )
            continue
        if kind == "file" and not takes("file"):
            delivery.refusal = (
                MODALITY_NOT_ACCEPTED,
                f"the task attaches {part.name} ({part.media_type or 'no media type'}) "
                f"and the agent accepts only {', '.join(accepts or [])}: declare the "
                "modality on the agent (input_modalities) or attach something it reads",
            )
            return delivery
        if len(part.data) > MAX_BINARY_BYTES:
            delivery.refusal = (
                ATTACHMENT_TOO_LARGE,
                f"{part.name} is {len(part.data)} bytes; an attachment is sent up to "
                f"{MAX_BINARY_BYTES} bytes, as the chat panel does",
            )
            return delivery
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


def _decoded(raw: Any) -> bytes:
    if not raw:
        return b""
    try:
        return base64.b64decode(raw)
    except (ValueError, TypeError):
        return b""


def _part_from(raw: Any, artifact: str = "", index: int = 0) -> Part | None:
    """One protocol content part as a :class:`Part`, or None for text."""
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
    data = _decoded(raw.get("data"))
    media_type = str(raw.get("media_type") or "")
    name = str(raw.get("name") or "") or (artifact if artifact else "")
    if not name:
        extension = media_type.split("/", 1)[-1].split(";", 1)[0].strip() or "bin"
        name = f"{kind}-{index + 1}.{extension}"
    return Part(
        type=kind if kind in ("image", "audio", "file") else "file",
        media_type=media_type,
        name=name,
        data=data,
        size=len(data),
        artifact=artifact,
    )


def _parts_of(body: dict[str, Any]) -> list[Part]:
    """Everything a reply carried beyond text: its message's parts, then its artifacts'."""
    parts: list[Part] = []
    content = (body.get("message") or {}).get("content") or []
    for raw in content if isinstance(content, list) else []:
        part = _part_from(raw, index=len(parts))
        if part is not None:
            parts.append(part)
    for artifact in body.get("artifacts") or []:
        if not isinstance(artifact, dict):
            continue
        name = str(artifact.get("name") or artifact.get("id") or "")
        for raw in artifact.get("parts") or []:
            part = _part_from(raw, artifact=name, index=len(parts))
            if part is not None:
                parts.append(part)
            elif isinstance(raw, dict) and raw.get("type") == "text":
                # An artifact made of text is a file the agent returned, not
                # more of its reply: kept, so a file check can read it.
                text = str(raw.get("text") or "").encode()
                parts.append(
                    Part(
                        type="file",
                        media_type="text/plain",
                        name=name or f"artifact-{len(parts) + 1}.txt",
                        data=text,
                        size=len(text),
                        artifact=name,
                    )
                )
    return parts


_UNSAFE = re.compile(r"[^A-Za-z0-9._-]")


def _segment(value: str, fallback: str = "part") -> str:
    """A name safe as one path segment: no separators, no leading dot."""
    cleaned = _UNSAFE.sub("_", value or "").lstrip(".")[:120]
    return cleaned or fallback


def _trial_dir(task_id: str, task_version: int, trial_index: int) -> str:
    """The folder one trial's outputs are stored in, under the run's outputs."""
    return _segment(f"{task_id}-v{task_version}-t{trial_index}", "trial")
