"""Claude Agent SDK sessions that outlive the pod.

The Claude CLI under the Claude Agent SDK keeps a session as a transcript file on local disk.
A restart, a scale to zero or a new revision starts without it, so an agent that resumed its session lost the conversation.
This module gives each conversation a session id of its own, puts the transcript back from HopsFS before the turn resumes it, and copies it to HopsFS when the turn ends.

Agent pods mount the project at ``/hopsfs``; transcripts are kept under ``Resources/agent_sessions/<deployment>/``, one ``<session id>.jsonl`` per conversation.
Without the mount (an agent run on a laptop) the transcripts stay on local disk only.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
import uuid
from pathlib import Path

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
#: The CLI names a project's folder by its working directory with every other character replaced.
_PROJECT_DIR_CHARS = re.compile(r"[^a-zA-Z0-9]")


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
        """The session id the CLI runs this conversation under, the same on every turn and replica."""
        return self._session_id

    @property
    def resumed(self) -> bool:
        """Whether the session carries the conversation's earlier turns.

        False on a conversation's first turn, and when its transcript was lost.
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


def _session_id(deployment: str, conversation_key: str) -> str:
    """The session id of a conversation of a deployment."""
    return str(uuid.uuid5(_SESSION_NAMESPACE, f"{deployment}\n{conversation_key}"))


def _remote_dir() -> Path | None:
    """This deployment's transcripts folder on HopsFS, or None where there is none."""
    override = os.environ.get(SESSIONS_DIR_ENV)
    if override:
        return Path(override)
    deployment = os.environ.get("DEPLOYMENT_NAME")
    if not deployment or not os.path.isdir(HOPSFS_MOUNT):
        return None
    return Path(HOPSFS_MOUNT, SESSIONS_FOLDER, deployment)


def _claude_home() -> Path:
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")


def _project_dir(cwd: str) -> Path:
    """Where the CLI keeps the sessions it runs in ``cwd``."""
    name = _PROJECT_DIR_CHARS.sub("-", os.path.abspath(cwd))
    return _claude_home() / "projects" / name


def _local_transcript(session_id: str) -> Path | None:
    """The session's transcript on local disk, in whichever project folder the CLI put it."""
    for path in (_claude_home() / "projects").glob(f"*/{session_id}.jsonl"):
        return path
    return None


def _copy_file(source: Path, target: Path) -> None:
    """Copy so that a reader never sees half a transcript: a temporary file, then a rename."""
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(f".{target.name}.{os.getpid()}.partial")
    try:
        shutil.copyfile(source, partial)
        os.replace(partial, target)
    finally:
        partial.unlink(missing_ok=True)


def _copy_tree(source: Path, target: Path) -> None:
    """Copy a session's folder of side files (subagent transcripts, tool results), when it has one."""
    if source.is_dir():
        shutil.copytree(source, target, dirs_exist_ok=True)


def _restore(session_id: str, cwd: str) -> bool:
    """Make the session's transcript available to the CLI, and say whether there is one.

    A transcript on local disk is this pod's own and the newest there is.
    Otherwise the one on HopsFS is put where the CLI running in ``cwd`` looks for it.
    """
    if _local_transcript(session_id) is not None:
        return True
    remote = _remote_dir()
    if remote is None:
        return False
    stored = remote / f"{session_id}.jsonl"
    try:
        if not stored.is_file():
            return False
        local_dir = _project_dir(cwd)
        _copy_file(stored, local_dir / stored.name)
        _copy_tree(remote / session_id, local_dir / session_id)
        return True
    except OSError:
        # A conversation that cannot be resumed still gets an answer: the agent
        # gives the model the history instead, as it does on a first turn.
        _logger.warning(
            "Could not restore Claude session %s from %s",
            session_id,
            remote,
            exc_info=True,
        )
        return False


def _save(session_id: str) -> bool:
    """Copy the session's transcript to HopsFS; True when it was copied."""
    remote = _remote_dir()
    local = _local_transcript(session_id)
    if remote is None or local is None:
        return False
    try:
        _copy_file(local, remote / local.name)
        _copy_tree(local.parent / session_id, remote / session_id)
        return True
    except OSError:
        _logger.warning(
            "Could not save Claude session %s to %s; a restart before the next "
            "save loses the turns since the last one",
            session_id,
            remote,
            exc_info=True,
        )
        return False
