"""Claude Agent SDK sessions that outlive the pod.

The Claude CLI under the Claude Agent SDK keeps a session as a transcript file on local disk.
A restart, a scale to zero or a new revision starts without it, so an agent that resumed its session lost the conversation.
This module gives each conversation a session id of its own, puts the transcript back from HopsFS before the turn resumes it, and copies it to HopsFS when the turn ends.

Agent pods mount the project at ``/hopsfs``; transcripts are kept under ``Resources/agent_sessions/<deployment id>/<session id>/``.
The deployment's folder is readable by the deployment's owner alone; the shared folder above it is left as the mount makes it, so that every deployment of the project can make its own.
Without the mount (an agent run on a laptop) the transcripts stay on local disk only.

A session's folder holds numbered commits, ``commit-<n>.json``, and the copies they name, ``data-<uuid>/``.
A copy is never changed once written; a save writes a new one and then publishes the next commit with a rename that fails when that commit already exists.
HopsFS decides that rename atomically, so of two replicas saving over the same commit exactly one succeeds, whichever pods they run on, and the other's turn is reported and left out rather than lost silently.
Every turn saves over the commit it restored, not over whatever this process saw last.
Deleting a conversation publishes a commit that marks it deleted and removes the copies, so a turn that was running at the time cannot bring it back.
"""

from __future__ import annotations

import contextlib
import ctypes
import ctypes.util
import errno
import json
import logging
import os
import re
import shutil
import stat
import sys
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass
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
#: The longest project folder name the CLI uses as is; a longer one is cut and given a hash of the path.
_PROJECT_NAME_LIMIT = 200
#: Transcript lines that hold the conversation, as opposed to metadata.
_CONVERSATION_TYPES = frozenset({"user", "assistant"})

_COMMIT = re.compile(r"^commit-(\d{10})\.json$")
_TRANSCRIPT = "transcript.jsonl"
_SIDE_FILES = "side"
#: How long a deleted session's marker is kept; a turn still running after this would bring it back.
_TOMBSTONE_SECONDS = 86400
#: A copy that no commit names and is this old was left by a save that failed or lost.
_ORPHAN_SECONDS = 3600
#: How often a restore is retried when a newer save removed the copy it was reading.
_RESTORE_ATTEMPTS = 3

#: The stored copy the local transcript is, by Claude home and session: the ``data-<uuid>`` a commit names.
#: The copy's name rather than the commit's number, because numbers start again once a deleted session's marker is forgotten.
#: Keyed by the Claude home as well, because that is what a replica's own disk is.
#: An empty name is a session this process started and has not saved yet.
_known: dict[tuple[str, str], str] = {}
#: The sessions a turn of this process is running in, so a second turn of the same conversation is turned away.
_busy: set[tuple[str, str]] = set()
_busy_guard = threading.Lock()
#: A fixed set, so that a stateless agent's one session per turn adds no lock each.
_LOCKS = tuple(threading.Lock() for _ in range(64))
#: Deployment folders this process has made private, so that it checks once.
_private_remotes: set[str] = set()
_private_guard = threading.Lock()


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
    if not deployment:
        return None
    try:
        mount = os.stat(HOPSFS_MOUNT)
    except FileNotFoundError:
        return None
    except OSError as err:
        # A mount that is there but not answering (ENOTCONN, EIO) is not the
        # same as no mount: read as none, a turn would start over and a delete
        # would answer 204 while the stored copy stays.
        raise SessionUnavailable(f"{HOPSFS_MOUNT} is not readable: {err}") from err
    if not stat.S_ISDIR(mount.st_mode):
        return None
    return Path(HOPSFS_MOUNT, SESSIONS_FOLDER, deployment)


def _claude_home() -> Path:
    return Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")


def _base36(number: int) -> str:
    digits = "0123456789abcdefghijklmnopqrstuvwxyz"
    out = ""
    while True:
        number, rest = divmod(number, 36)
        out = digits[rest] + out
        if number == 0:
            return out


def _project_folder(cwd: str | None) -> Path:
    """The CLI's project folder for a working directory, where it writes a new session and looks for one to resume.

    The bundled CLI of claude-agent-sdk 0.2.123 (CLI 2.1.215) resumes a session only from this folder, so a restored transcript goes here rather than into a folder of its own.
    The CLI runs in the directory itself, so its name is of the path with symbolic links resolved.
    """
    return (
        _claude_home()
        / "projects"
        / _project_name(os.path.realpath(cwd or os.getcwd()))
    )


def _project_name(path: str) -> str:
    """The CLI's name for a working directory's project folder.

    Every UTF-16 unit that is not an ASCII letter or digit becomes `-`; a name over 200 characters is cut there and given the path's Java-style string hash in base 36.
    """
    raw = path.encode("utf-16-le", "surrogatepass")
    units = [raw[i] | raw[i + 1] << 8 for i in range(0, len(raw), 2)]
    name = "".join(chr(u) if u < 128 and chr(u).isalnum() else "-" for u in units)
    if len(name) > _PROJECT_NAME_LIMIT:
        digest = 0
        for unit in units:
            digest = (digest * 31 + unit) & 0xFFFFFFFF
        if digest >= 1 << 31:
            digest -= 1 << 32
        name = f"{name[:_PROJECT_NAME_LIMIT]}-{_base36(abs(digest))}"
    return name


def _local_transcripts(session_id: str) -> list[Path]:
    """The session's transcripts on local disk, in whichever project folders the CLI put them."""
    return sorted((_claude_home() / "projects").glob(f"*/{session_id}.jsonl"))


def _lock(session_id: str) -> threading.Lock:
    return _LOCKS[uuid.uuid5(_SESSION_NAMESPACE, session_id).int % len(_LOCKS)]


def _known_key(session_id: str) -> tuple[str, str]:
    return (str(_claude_home()), session_id)


def _claim(session_id: str) -> bool:
    """Take the session for a turn; False when another turn of this process holds it.

    Two turns of one conversation on one pod would run two CLI processes on the same transcript, and the copy saved would interleave them.
    """
    with _busy_guard:
        key = _known_key(session_id)
        if key in _busy:
            return False
        _busy.add(key)
        return True


def _release(session_id: str) -> None:
    with _busy_guard:
        _busy.discard(_known_key(session_id))


# endregion

# region Private files


def _private_dirs(path: Path) -> None:
    """Create ``path`` and any missing parents readable by the owner alone, whatever the umask.

    Only for folders that are this deployment's own: on local disk, or under the deployment's folder on HopsFS.
    """
    missing = []
    while not path.exists():
        missing.append(path)
        path = path.parent
    for directory in reversed(missing):
        try:
            directory.mkdir(mode=0o700)
        except FileExistsError:
            continue


def _private_remote(remote: Path) -> None:
    """Make the deployment's folder, owner-only, and leave the shared folder above it as the mount makes it.

    The shared folder is created by whichever deployment of the project saves first.
    Made owner-only, it would keep every deployment run by another member out of its own folder.
    The mount gives what it creates group access whatever mode is asked for, so the deployment's folder is changed after it is made, and checked.

    Raises:
        OSError: The folder could not be made, or not made private.
    """
    key = str(remote)
    with _private_guard:
        if key in _private_remotes:
            return
    remote.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(FileExistsError):
        remote.mkdir()
    if os.name == "posix":
        os.chmod(remote, 0o700)
        mode = remote.stat().st_mode & 0o777
        if mode & 0o077:
            raise PermissionError(
                errno.EACCES,
                f"{remote} is {oct(mode)} and could not be made private to its owner",
            )
    with _private_guard:
        _private_remotes.add(key)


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
    """Copy a regular file; a symbolic link is refused rather than followed."""

    def write(out: Any) -> None:
        handle = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(handle, "rb") as src:
            shutil.copyfileobj(src, out)

    _write_private(target, write)


def _copy_tree_private(source: Path, target: Path) -> None:
    """Copy a session's folder of side files (subagent transcripts, tool results), when it has one.

    Regular files only: a symbolic link in it, or the folder being one, would copy whatever it points at into the stored copy.
    """
    if source.is_symlink() or not source.is_dir():
        return

    def unlisted(err: OSError) -> None:
        # os.walk skips a folder it cannot list; a copy without it is a smaller
        # session that the next save would store over the complete one.
        raise err

    for root, folders, files in os.walk(source, onerror=unlisted, followlinks=False):
        folders.sort()
        for name in sorted(files):
            path = Path(root, name)
            if path.is_symlink() or not path.is_file():
                continue
            _copy_private(path, target / path.relative_to(source))


def _remove(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def _rename_no_replace(source: Path, target: Path) -> bool:
    """Rename ``source`` to ``target`` unless ``target`` exists; False when it does.

    The file system decides, atomically, so two processes on different pods cannot both succeed.
    HopsFS does this for ``renameat2`` with ``RENAME_NOREPLACE`` through the mount.

    Raises:
        OSError: The rename failed for another reason, or the file system cannot rename without replacing.
    """
    if sys.platform.startswith("linux"):
        result = _libc().renameat2(
            -100, os.fsencode(source), -100, os.fsencode(target), 1
        )
    elif sys.platform == "darwin":
        result = _libc().renamex_np(os.fsencode(source), os.fsencode(target), 0x4)
    else:
        try:
            # Windows refuses to rename onto a file that exists.
            os.rename(source, target)
        except FileExistsError:
            return False
        return True
    if result == 0:
        return True
    code = ctypes.get_errno()
    if code == errno.EEXIST:
        return False
    raise OSError(code, os.strerror(code), str(target))


_libc_handle: Any = None


def _libc() -> Any:
    global _libc_handle
    if _libc_handle is None:
        _libc_handle = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
    return _libc_handle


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


def _resumable_local(session_id: str) -> bool:
    """Whether the local transcript can be resumed; one that cannot is dropped so the id is free again."""
    local = _local_transcripts(session_id)
    if local and _holds_conversation(local[-1]):
        return True
    if local:
        _discard_local(session_id)
    return False


# endregion

# region Commits


@dataclass(frozen=True)
class _Commit:
    revision: int
    data: str | None
    deleted: bool
    created: float | None
    saved: float | None
    expires: float | None = None


@dataclass(frozen=True)
class _Opened:
    """What a turn restored: whether it can resume, the commit its save goes over, and when the session's content was first written."""

    resumed: bool
    revision: int | None
    created: float | None


def _commit_name(revision: int) -> str:
    return f"commit-{revision:010d}.json"


def _revisions(folder: Path) -> list[int]:
    try:
        names = os.listdir(folder)
    except FileNotFoundError:
        return []
    return sorted(int(m.group(1)) for m in map(_COMMIT.match, names) if m)


def _latest(folder: Path) -> _Commit | None:
    """The session's newest commit, None when it was never saved.

    Raises:
        SessionUnavailable: The commit exists, or the folder, but could not be read.
    """
    for _ in range(10):
        try:
            revisions = _revisions(folder)
        except OSError as err:
            raise SessionUnavailable(f"{folder}: {err}") from err
        if not revisions:
            return None
        commit = _read_commit(folder, revisions[-1])
        if commit is not None:
            return commit
        # Gone since it was listed: a save or an erase published a newer commit
        # and removed this one. Not a session that was never saved: look again.
    raise SessionUnavailable(f"{folder}: its commits kept changing while read")


def _read_commit(folder: Path, revision: int) -> _Commit | None:
    """Commit ``revision``, None when there is none.

    Raises:
        SessionUnavailable: It exists but could not be read.
    """
    path = folder / _commit_name(revision)
    try:
        with open(path, encoding="utf-8") as commit:
            value = json.load(commit)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as err:
        raise SessionUnavailable(f"{path}: {err}") from err
    if not isinstance(value, dict):
        raise SessionUnavailable(f"{path}: not a session commit")

    def number(key: str) -> float | None:
        found = value.get(key)
        return found if isinstance(found, (int, float)) else None

    return _Commit(
        revision=revision,
        data=value.get("data") if isinstance(value.get("data"), str) else None,
        deleted=bool(value.get("deleted")),
        created=number("created"),
        saved=number("saved"),
        expires=number("expires"),
    )


def _publish(folder: Path, revision: int, body: dict[str, Any]) -> bool:
    """Publish commit ``revision``; False when another process published it first."""
    encoded = json.dumps(body).encode()
    handle, partial = tempfile.mkstemp(
        dir=folder, prefix=f".{_commit_name(revision)}.", suffix=".partial"
    )
    try:
        with os.fdopen(handle, "wb") as out:
            out.write(encoded)
        return _rename_no_replace(Path(partial), folder / _commit_name(revision))
    finally:
        if os.path.exists(partial):
            os.unlink(partial)


def _collect(folder: Path, current: int, keep: str | None) -> None:
    """Remove the commits before ``current`` and the copies nothing current names.

    A copy no commit names may be a save still in progress, so it is left alone until it is old.
    """
    named: set[str] = set()
    for revision in _revisions(folder):
        if revision >= current:
            continue
        path = folder / _commit_name(revision)
        with contextlib.suppress(OSError, ValueError):
            data = json.loads(path.read_text(encoding="utf-8")).get("data")
            if isinstance(data, str):
                named.add(data)
        with contextlib.suppress(OSError):
            path.unlink()
    now = time.time()
    for entry in os.listdir(folder):
        if not entry.startswith("data-") or entry == keep:
            continue
        path = folder / entry
        with contextlib.suppress(OSError):
            if entry in named or now - path.stat().st_mtime > _ORPHAN_SECONDS:
                shutil.rmtree(path)


def _expired(commit: _Commit, retention_days: int | None) -> bool:
    """Whether the session is past its retention.

    The deployment's current retention when it has memory, or else the expiry the commit was saved with, so a deployment redeployed without memory still lets its sessions go.
    """
    if retention_days is not None and commit.created is not None:
        return commit.created + retention_days * 86400 < time.time()
    return commit.expires is not None and commit.expires < time.time()


# endregion

# region Restore, save, erase


def _restore(
    session_id: str, retention_days: int | None = None, cwd: str | None = None
) -> _Opened:
    """Make the session's latest transcript available to the CLI, and say what the turn opened.

    The local copy is used when it is the stored copy this replica last restored or saved and it is in the project folder of `cwd` (the process's working directory when None); otherwise the stored one replaces it there.
    A local copy this process cannot vouch for is dropped: it may be of a conversation deleted since.
    A commit whose copy is gone, and stays gone, is a session lost: the turn starts over and saves over that commit, rather than failing every turn of the conversation.

    Raises:
        SessionUnavailable: The stored transcript exists but could not be read or installed, or the mount is not readable.
            Starting over would answer without the conversation and then save over it.
    """
    with _lock(session_id):
        remote = _remote_dir()
        if remote is None:
            return _Opened(_resumable_local(session_id), None, None)
        folder = remote / session_id
        key = _known_key(session_id)
        for _ in range(_RESTORE_ATTEMPTS):
            commit = _latest(folder)
            known = _known.get(key)
            if commit is None:
                if known != "":
                    _discard_local(session_id)
                    _known[key] = ""
                return _Opened(_resumable_local(session_id), 0, None)
            if commit.deleted or commit.data is None:
                _discard_local(session_id)
                _known[key] = ""
                return _Opened(False, commit.revision, None)
            if _expired(commit, retention_days):
                revision = _erase_locked(session_id, remote, fence=True)
                _known[key] = ""
                return _Opened(False, revision, None)
            target = _project_folder(cwd) / f"{session_id}.jsonl"
            if known == commit.data and target.is_file():
                return _Opened(
                    _resumable_local(session_id), commit.revision, commit.created
                )
            try:
                _install(folder / commit.data, session_id, target)
            except FileNotFoundError:
                again = _latest(folder)
                if again is not None and again.revision == commit.revision:
                    _logger.warning(
                        "Claude session %s: commit %s names a copy that is gone; "
                        "starting the session over",
                        session_id,
                        commit.revision,
                    )
                    _discard_local(session_id)
                    _known[key] = ""
                    return _Opened(False, commit.revision, None)
                # A newer save removed the copy this commit names: read again.
                continue
            _known[key] = commit.data
            return _Opened(
                _resumable_local(session_id), commit.revision, commit.created
            )
        raise SessionUnavailable(
            f"session {session_id} kept changing while it was restored"
        )


def _install(data: Path, session_id: str, target: Path) -> None:
    """Put a stored copy at `target`, its side files first, so that it is never there without them.

    Every other local copy of the session is removed first: it is older, and a CLI that looks in every project folder could resume it instead.

    Raises:
        FileNotFoundError: The copy was removed while it was read.
        SessionUnavailable: It could not be read or installed for another reason.
    """
    side = target.parent / session_id
    try:
        _discard_local(session_id)
        _remove(side)
        _copy_tree_private(data / _SIDE_FILES, side)
        _copy_private(data / _TRANSCRIPT, target)
    except OSError as err:
        # Neither half is left behind: a transcript without its side files, or
        # side files with an older transcript, is a session the CLI misreads.
        for path in (side, target):
            with contextlib.suppress(OSError):
                _remove(path)
        if isinstance(err, FileNotFoundError):
            raise
        raise SessionUnavailable(
            f"could not restore session {session_id} from {data}: {err}"
        ) from err


def _landed(folder: Path, revision: int, data: str) -> bool:
    """Whether commit ``revision`` names ``data``: a publish that reported a failure may have happened all the same.

    The mount retries a rename whose reply was lost, and the retry finds its own result there.
    """
    try:
        commit = _read_commit(folder, revision)
    except SessionUnavailable:
        return False
    return commit is not None and commit.data == data


def _superseded(folder: Path, revision: int) -> bool:
    """Whether a commit newer than ``revision`` exists; False when the folder cannot be listed."""
    try:
        return any(other > revision for other in _revisions(folder))
    except OSError:
        return False


def _save(
    session_id: str,
    opened: _Opened,
    created: float | None = None,
    retention_days: int | None = None,
) -> bool:
    """Copy the session's transcript to HopsFS as the commit after the one the turn opened; True when it was saved.

    The commit after it exists when another replica saved, or the conversation was deleted, while the turn ran: then this turn is not kept, and nothing is replaced.

    Parameters:
        created: When the oldest content of a session that resumed nothing was written, for its retention.
        retention_days: The deployment's message retention, stored with the commit so that it is erased in time whatever the deployment becomes.
    """
    with _lock(session_id):
        try:
            remote = _remote_dir()
        except SessionUnavailable:
            _logger.warning("Not saving Claude session %s", session_id, exc_info=True)
            return False
        local = _local_transcripts(session_id)
        if (
            remote is None
            or opened.revision is None
            or not local
            or local[-1].is_symlink()
            or not _holds_conversation(local[-1])
        ):
            return False
        key = _known_key(session_id)
        folder = remote / session_id
        revision = opened.revision + 1
        data = folder / f"data-{uuid.uuid4().hex}"
        first_written = opened.created if opened.resumed else created
        first_written = first_written if first_written is not None else time.time()
        published: bool | None
        try:
            _private_remote(remote)
            _private_dirs(folder)
            _copy_tree_private(local[-1].parent / session_id, data / _SIDE_FILES)
            _copy_private(local[-1], data / _TRANSCRIPT)
            published = _publish(
                folder,
                revision,
                {
                    "data": data.name,
                    "created": first_written,
                    "saved": time.time(),
                    "expires": first_written + retention_days * 86400
                    if retention_days is not None
                    else None,
                },
            )
        except OSError:
            _logger.warning(
                "Could not save Claude session %s to %s",
                session_id,
                remote,
                exc_info=True,
            )
            published = None
        if published is not True and _landed(folder, revision, data.name):
            published = True
        if published and _superseded(folder, revision):
            # Landed behind a newer commit, such as a second delete's marker that
            # unlinked the first: a commit nobody reads, with a copy kept for it.
            with contextlib.suppress(OSError):
                (folder / _commit_name(revision)).unlink()
            published = False
        if published is None:
            with contextlib.suppress(OSError):
                _remove(data)
            _logger.warning(
                "Claude session %s was not saved; a restart before the next save "
                "loses the turns since the last one",
                session_id,
            )
            return False
        if not published:
            with contextlib.suppress(OSError):
                _remove(data)
            try:
                newer = _latest(folder)
            except SessionUnavailable:
                newer = None
            if newer is not None and newer.deleted:
                # Deleted while the turn ran: the local copy must not outlive it.
                _discard_local(session_id)
                _known[key] = ""
            else:
                _logger.warning(
                    "Not saving Claude session %s: another replica saved it while "
                    "this turn ran; this turn stays in managed memory only",
                    session_id,
                )
                _known.pop(key, None)
            return False
        _known[key] = data.name
        with contextlib.suppress(OSError):
            _collect(folder, revision, data.name)
        return True


def _erase(session_id: str) -> None:
    """Delete every copy of the session, on local disk and on HopsFS, and mark it deleted.

    Nothing is written for a deployment that never kept a session and has none open in this process: a conversation delete of an agent that does not use Claude sessions leaves HopsFS alone.

    Raises:
        OSError: The session could not be marked deleted, a stored copy could not be removed, or the mount is not readable.
    """
    with _lock(session_id):
        try:
            remote = _remote_dir()
        except SessionUnavailable as err:
            raise OSError(errno.EIO, str(err)) from err
        opened_here = _known_key(session_id) in _known
        fence = opened_here or (remote is not None and remote.is_dir())
        _erase_locked(session_id, remote, fence=fence)


def _erase_locked(session_id: str, remote: Path | None, fence: bool) -> int | None:
    """Erase under the session's lock; returns the deletion commit, None when none was written.

    Parameters:
        fence: Whether to publish a deletion marker even when nothing is stored yet, against a first turn still running.
    """
    _discard_local(session_id)
    _known.pop(_known_key(session_id), None)
    if remote is None:
        return None
    folder = remote / session_id
    if not fence and not folder.exists():
        return None
    for _ in range(10):
        try:
            commit = _latest(folder)
        except SessionUnavailable as err:
            raise OSError(errno.EIO, str(err)) from err
        # A new marker even over a deletion marker: a turn that opened the
        # earlier one would otherwise save the next revision over this delete.
        revision = commit.revision + 1 if commit is not None else 1
        _private_remote(remote)
        _private_dirs(folder)
        # The marker first: once it is published no turn can save over it, even
        # if removing the copies fails halfway.
        if _publish(folder, revision, {"deleted": True, "saved": time.time()}):
            break
    else:
        raise OSError(errno.EBUSY, f"session {session_id} kept changing while erased")
    # The copies the earlier commits name. One a later commit names is a new
    # conversation under the same id, saved over the marker, and stays.
    named: set[str] = set()
    newer: set[str] = set()
    unread: set[int] = set()
    for other in _revisions(folder):
        if other == revision:
            continue
        try:
            found = _read_commit(folder, other)
        except SessionUnavailable:
            unread.add(other)
            continue
        if found is not None and found.data:
            (named if other < revision else newer).add(found.data)
    for name in named - newer:
        _remove(folder / name)
    for old in _revisions(folder):
        # A commit that could not be read stays, so a retry finds its copy.
        if old < revision and old not in unread:
            (folder / _commit_name(old)).unlink()
    _sweep_orphans(folder, keep=newer)
    if any(old < revision for old in unread):
        raise OSError(
            errno.EIO, f"session {session_id}: an earlier commit could not be read"
        )
    return revision


def _sweep_orphans(folder: Path, keep: set[str] | frozenset[str] = frozenset()) -> None:
    """Remove the copies no commit names that are old enough to be a save that died, not one in progress."""
    now = time.time()
    for entry in os.listdir(folder):
        if not entry.startswith("data-") or entry in keep:
            continue
        path = folder / entry
        with contextlib.suppress(OSError):
            if now - path.stat().st_mtime > _ORPHAN_SECONDS:
                shutil.rmtree(path)


def _discard_ephemeral(session_id: str) -> None:
    """Drop the local files of a session that was never meant to be kept."""
    with _lock(session_id):
        _discard_local(session_id)
        _known.pop(_known_key(session_id), None)


def _prune(retention_days: int | None) -> int:
    """Erase the stored sessions past their retention, forget old deletion markers, and remove copies left by saves that died; returns how many sessions were erased.

    Parameters:
        retention_days: The deployment's current retention, or None to go by the expiry each session was saved with.
    """
    remote = _remote_dir()
    if remote is None or not remote.is_dir():
        return 0
    erased = 0
    for folder in remote.iterdir():
        if not folder.is_dir():
            continue
        session_id = folder.name
        try:
            with _lock(session_id):
                commit = _latest(folder)
                if commit is None:
                    # A first save that died before it published.
                    _sweep_orphans(folder)
                    with contextlib.suppress(OSError):
                        folder.rmdir()
                    continue
                if commit.deleted:
                    if (
                        commit.saved is not None
                        and time.time() - commit.saved > _TOMBSTONE_SECONDS
                    ):
                        shutil.rmtree(folder)
                elif _expired(commit, retention_days):
                    _erase_locked(session_id, remote, fence=True)
                    erased += 1
                else:
                    _sweep_orphans(folder, keep={commit.data} if commit.data else set())
        except (OSError, SessionUnavailable):
            _logger.warning(
                "Could not prune Claude session %s", session_id, exc_info=True
            )
    return erased


# endregion
