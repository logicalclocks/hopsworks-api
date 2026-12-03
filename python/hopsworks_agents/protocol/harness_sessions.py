"""Claude Agent SDK sessions that outlive the pod.

The Claude CLI under the Claude Agent SDK keeps a session as a transcript file on local disk.
A restart, a scale to zero or a new revision starts without it, so an agent that resumed its session lost the conversation.
This module gives each conversation a session id of its own, puts the transcript back from HopsFS before the turn resumes it, and copies it to HopsFS when the turn ends.

Agent pods mount the project at ``/hopsfs``; transcripts are kept under ``Resources/agent_sessions/<deployment id>/``.
A conversation has its transcript ``<session id>.jsonl``, a folder of side files ``<session id>/`` when the CLI wrote any, and a manifest ``<session id>.json`` naming the revision last saved.
Without the mount (an agent run on a laptop) the transcripts stay on local disk only.

Every save writes a new revision, and a replica saves only over the revision it last restored or saved itself.
A replica whose copy is older is given the newer one before its next turn, so turns answered by different replicas one after another are all kept.
Two replicas answering the same conversation at the same moment are not coordinated: the later save is refused and that turn is missing from the transcript, though not from managed memory.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import shutil
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any

from hopsworks_apigen import public


_logger = logging.getLogger(__name__)

#: Where the platform mounts the project's HopsFS root in an agent pod.
HOPSFS_MOUNT = "/hopsfs"
#: The project folder that holds every deployment's transcripts.
SESSIONS_FOLDER = "Resources/agent_sessions"
#: Overrides the transcripts folder of this deployment, for a test or a non-standard mount.
SESSIONS_DIR_ENV = "HOPSWORKS_AGENT_SESSIONS_DIR"

#: Fixed, so one deployment's conversation maps to the same session id in every process.
_SESSION_NAMESPACE = uuid.UUID("5d3c3d62-4a5e-4c55-9a3e-7f0a6f2b9c11")
#: The CLI's project folder that restored transcripts are put in.
#: The CLI finds a session to resume in any of its project folders, so this need not match the working directory.
_RESTORED_PROJECT = "-hopsworks-agent-sessions"
#: Transcript lines that hold the conversation, as opposed to metadata.
_CONVERSATION_TYPES = frozenset({"user", "assistant"})

#: The revision this process last restored or saved, by Claude home and session.
#: Keyed by the Claude home as well, because that is what a replica's own disk is.
_known: dict[tuple[str, str], str] = {}
_locks: dict[str, threading.Lock] = {}
_locks_guard = threading.Lock()


class SessionUnavailable(Exception):  # noqa: N818 -- a condition, raised to the context
    """The session's stored transcript exists but could not be read; the turn must not start over."""


@public
class ClaudeSession:
    """This conversation's Claude Agent SDK session, as returned by [`HandlerContext.claude_session`][hopsworks_agents.protocol.context.HandlerContext.claude_session].

    Spread [`options`][hopsworks_agents.protocol.harness_sessions.ClaudeSession.options] into `ClaudeAgentOptions` so that the coordinator's `query()` runs in it.
    When [`resumed`][hopsworks_agents.protocol.harness_sessions.ClaudeSession.resumed] is false the session has no earlier turns, and a conversation that had them must be given its history in the prompt.
    """

    def __init__(self, session_id: str, resumed: bool, cwd: str | None):
        self._session_id = session_id
        self._resumed = resumed
        self._cwd = cwd

    @property
    def session_id(self) -> str:
        """The session id the CLI runs this conversation under, the same on every turn and replica while memory is on."""
        return self._session_id

    @property
    def resumed(self) -> bool:
        """Whether the session carries the conversation's earlier turns.

        False on a conversation's first turn, when its transcript was lost or expired, and on every turn of an agent without memory.
        """
        return self._resumed

    @property
    def options(self) -> dict[str, str]:
        """Keyword arguments for `ClaudeAgentOptions`: `resume` or `session_id`, and `cwd` when one was given."""
        options = (
            {"resume": self._session_id}
            if self._resumed
            else {"session_id": self._session_id}
        )
        if self._cwd is not None:
            options["cwd"] = self._cwd
        return options

    def __repr__(self) -> str:
        return (
            f"ClaudeSession(session_id={self._session_id!r}, resumed={self._resumed})"
        )


# region Identity and places


def _deployment_key() -> str:
    """What sessions are keyed by: the deployment's id, which a recreated deployment of the same name does not share."""
    return os.environ.get("DEPLOYMENT_ID") or os.environ.get("DEPLOYMENT_NAME") or ""


def _session_id(deployment: str, conversation_key: str) -> str:
    """The session id of a conversation of a deployment."""
    return str(uuid.uuid5(_SESSION_NAMESPACE, f"{deployment}\n{conversation_key}"))


def _conversation_session_id(conversation_id: str, private: bool) -> str:
    """The session id of a conversation, scoped to the caller when the app keeps callers apart."""
    key = conversation_id
    if private:
        from .scope import _scoped

        key = _scoped(key)
    return _session_id(_deployment_key(), key)


def _remote_dir() -> Path | None:
    """This deployment's transcripts folder on HopsFS, or None where there is none."""
    override = os.environ.get(SESSIONS_DIR_ENV)
    if override:
        return Path(override)
    deployment = os.environ.get("DEPLOYMENT_ID")
    if not deployment or not os.path.isdir(HOPSFS_MOUNT):
        return None
    return Path(HOPSFS_MOUNT, SESSIONS_FOLDER, deployment)


def _claude_home() -> Path:
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")


def _local_transcripts(session_id: str) -> list[Path]:
    """The session's transcripts on local disk, in whichever project folders the CLI put them."""
    return sorted((_claude_home() / "projects").glob(f"*/{session_id}.jsonl"))


def _lock(session_id: str) -> threading.Lock:
    with _locks_guard:
        return _locks.setdefault(session_id, threading.Lock())


def _known_key(session_id: str) -> tuple[str, str]:
    return (str(_claude_home()), session_id)


# endregion

# region Private files


def _private_dirs(path: Path) -> None:
    """Create ``path`` and any missing parents readable by the owner alone, whatever the umask."""
    missing = []
    while not path.exists():
        missing.append(path)
        path = path.parent
    for directory in reversed(missing):
        try:
            directory.mkdir(mode=0o700)
        except FileExistsError:
            continue


def _write_private(target: Path, write: Any) -> None:
    """Write ``target`` owner-only, through a temporary file of its own, so no reader sees half of it."""
    _private_dirs(target.parent)
    handle, partial = tempfile.mkstemp(
        dir=target.parent, prefix=f".{target.name}.", suffix=".partial"
    )
    try:
        with os.fdopen(handle, "wb") as out:
            write(out)
        os.replace(partial, target)
    finally:
        if os.path.exists(partial):
            os.unlink(partial)


def _copy_private(source: Path, target: Path) -> None:
    def write(out: Any) -> None:
        with open(source, "rb") as src:
            shutil.copyfileobj(src, out)

    _write_private(target, write)


def _copy_tree_private(source: Path, target: Path) -> None:
    """Copy a session's folder of side files (subagent transcripts, tool results), when it has one."""
    if not source.is_dir():
        return
    for path in sorted(source.rglob("*")):
        if path.is_file():
            _copy_private(path, target / path.relative_to(source))


def _remove(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


# endregion

# region Transcript content


def _holds_conversation(path: Path) -> bool:
    """Whether a transcript has a turn in it: one with metadata only cannot be resumed, and the CLI says no conversation was found."""
    try:
        with open(path, encoding="utf-8", errors="replace") as transcript:
            for line in transcript:
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if isinstance(entry, dict) and entry.get("type") in _CONVERSATION_TYPES:
                    return True
    except OSError:
        return False
    return False


def _discard_local(session_id: str) -> None:
    """Drop the session's local files, so that a new session can take the id."""
    for path in _local_transcripts(session_id):
        _remove(path.parent / session_id)
        _remove(path)
    _known.pop(_known_key(session_id), None)


def _resumable_local(session_id: str) -> bool:
    """Whether the local transcript can be resumed; one that cannot is dropped so the id is free again."""
    local = _local_transcripts(session_id)
    if local and _holds_conversation(local[-1]):
        return True
    if local:
        _discard_local(session_id)
    return False


# endregion

# region Manifest


def _read_manifest(remote: Path, session_id: str) -> dict[str, Any] | None:
    """The stored manifest, None when there is none.

    Raises:
        SessionUnavailable: It exists but could not be read.
    """
    path = remote / f"{session_id}.json"
    try:
        with open(path, encoding="utf-8") as manifest:
            value = json.load(manifest)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as err:
        raise SessionUnavailable(f"{path}: {err}") from err
    if not isinstance(value, dict) or not isinstance(value.get("revision"), str):
        raise SessionUnavailable(f"{path}: not a session manifest")
    return value


def _expired(manifest: dict[str, Any], retention_days: int | None) -> bool:
    created = manifest.get("created")
    if retention_days is None or not isinstance(created, (int, float)):
        return False
    return created + retention_days * 86400 < time.time()


# endregion

# region Restore, save, erase


def _restore(session_id: str, retention_days: int | None = None) -> bool:
    """Make the session's latest transcript available to the CLI, and say whether there is one to resume.

    The local copy is used when it is the revision this replica last restored or saved; otherwise the stored one replaces it.
    A stored copy that is gone while this replica had saved one means the conversation was deleted, so the local copy goes too.

    Raises:
        SessionUnavailable: The stored transcript exists but could not be read or installed.
            Starting over would answer without the conversation and then save over it.
    """
    with _lock(session_id):
        remote = _remote_dir()
        if remote is None:
            return _resumable_local(session_id)
        manifest = _read_manifest(remote, session_id)
        known = _known.get(_known_key(session_id))
        if manifest is None:
            if known is not None:
                _discard_local(session_id)
                return False
            return _resumable_local(session_id)
        if _expired(manifest, retention_days):
            _erase_locked(session_id, remote)
            return False
        local = _local_transcripts(session_id)
        if local and known == manifest["revision"]:
            return _resumable_local(session_id)
        _install(remote, session_id, local[-1] if local else None)
        _known[_known_key(session_id)] = manifest["revision"]
        return _resumable_local(session_id)


def _install(remote: Path, session_id: str, replacing: Path | None) -> None:
    """Put the stored transcript where the CLI finds it, its side files first, so that it is never there without them."""
    target = replacing or (
        _claude_home() / "projects" / _RESTORED_PROJECT / f"{session_id}.jsonl"
    )
    side = target.parent / session_id
    try:
        _remove(side)
        _copy_tree_private(remote / session_id, side)
        _copy_private(remote / f"{session_id}.jsonl", target)
    except OSError as err:
        # Neither half is left behind: a transcript without its side files, or
        # side files with an older transcript, is a session the CLI misreads.
        for path in (side, target):
            with contextlib.suppress(OSError):
                _remove(path)
        raise SessionUnavailable(
            f"could not restore session {session_id} from {remote}: {err}"
        ) from err


def _save(session_id: str, retention_days: int | None = None) -> bool:
    """Copy the session's transcript to HopsFS as a new revision; True when it was saved.

    Only over the revision this replica last restored or saved: a newer one was written by another replica, and replacing it would drop its turns.
    """
    with _lock(session_id):
        remote = _remote_dir()
        local = _local_transcripts(session_id)
        if remote is None or not local or not _holds_conversation(local[-1]):
            return False
        try:
            manifest = _read_manifest(remote, session_id)
        except SessionUnavailable:
            _logger.warning(
                "Not saving Claude session %s: its manifest could not be read",
                session_id,
                exc_info=True,
            )
            return False
        known = _known.get(_known_key(session_id))
        stored = manifest["revision"] if manifest is not None else None
        if stored != known:
            if stored is None:
                # Deleted while the turn ran: saving would bring it back.
                _discard_local(session_id)
            else:
                _logger.warning(
                    "Not saving Claude session %s: another replica saved it since "
                    "this one read it; this turn stays in managed memory only",
                    session_id,
                )
            return False
        revision = uuid.uuid4().hex
        created = manifest.get("created") if manifest is not None else None
        try:
            _copy_tree_private(local[-1].parent / session_id, remote / session_id)
            _copy_private(local[-1], remote / f"{session_id}.jsonl")
            body = json.dumps(
                {
                    "revision": revision,
                    "created": created if created is not None else time.time(),
                    "saved": time.time(),
                }
            ).encode()
            _write_private(remote / f"{session_id}.json", lambda out: out.write(body))
        except OSError:
            _logger.warning(
                "Could not save Claude session %s to %s; a restart before the next "
                "save loses the turns since the last one",
                session_id,
                remote,
                exc_info=True,
            )
            return False
        _known[_known_key(session_id)] = revision
        return True


def _erase(session_id: str) -> None:
    """Delete every copy of the session, on local disk and on HopsFS.

    Raises:
        OSError: A stored copy could not be deleted.
    """
    with _lock(session_id):
        _erase_locked(session_id, _remote_dir())


def _erase_locked(session_id: str, remote: Path | None) -> None:
    _discard_local(session_id)
    if remote is None:
        return
    # The manifest first: without it the rest is no longer resumed, even if
    # deleting it fails halfway.
    for name in (f"{session_id}.json", f"{session_id}.jsonl", session_id):
        _remove(remote / name)


def _discard_ephemeral(session_id: str) -> None:
    """Drop the local files of a session that was never meant to be kept."""
    with _lock(session_id):
        _discard_local(session_id)


def _prune(retention_days: int | None) -> int:
    """Erase the stored sessions older than the retention; returns how many."""
    remote = _remote_dir()
    if retention_days is None or remote is None or not remote.is_dir():
        return 0
    erased = 0
    for manifest_path in remote.glob("*.json"):
        session_id = manifest_path.stem
        try:
            with _lock(session_id):
                manifest = _read_manifest(remote, session_id)
                if manifest is not None and _expired(manifest, retention_days):
                    _erase_locked(session_id, remote)
                    erased += 1
        except (OSError, SessionUnavailable):
            _logger.warning(
                "Could not prune Claude session %s", session_id, exc_info=True
            )
    return erased


# endregion
