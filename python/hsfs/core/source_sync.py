#
#   Copyright 2026 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
"""What the sync jobs of data sources share, whatever service they copy.

A sync job runs as a PYTHON job that the backend creates for a data source and writes through the HopsFS mount of its pod.
`mail_sync_job` and `confluence_sync_job` build their runs from these parts: the lease that keeps one execution per directory, file names HopsFS can store, atomic writes, and the numbered state files a run leaves for the next one.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
import unicodedata
import uuid
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path
    from typing import Self


_logger = logging.getLogger(__name__)

LEASE_SUFFIX = ".__lease__"
# A run that has waited this long on rate limits fails, so a source the service keeps throttling shows as a failed job.
MAX_THROTTLED_S = 3600.0
# A lease whose holder cannot be checked is taken over after this long; no sync runs for a day.
UNVERIFIABLE_LEASE_MS = 24 * 3600_000
# A run that finds the lease held by an execution that has recorded no progress for this long fails instead of doing nothing.
# Twice MAX_THROTTLED_S: a holder still within its throttling allowance is not reported.
STALLED_LEASE_MS = 2 * int(MAX_THROTTLED_S * 1000)
# A lease that cannot be read is held for this long after it was created or rewritten: its holder can still be writing it.
LEASE_WRITE_GRACE_MS = 60_000
# The holder records its progress in the lease at most this often.
LEASE_TOUCH_INTERVAL_S = 60.0
# UTF-8 bytes; HopsFS names hold 255, and a write first goes to the name plus a 37-byte temporary suffix.
MAX_FILENAME_LENGTH = 200
# Names the data source and feature group whose files the path holds; written before the first row or file.
OWNER_FILE = "_sync_owner.json"

_UNSAFE_NAME = re.compile(r"[\x00-\x1f\x7f/\\:*?\"<>|]+")
# HopsFS keeps inode names in a latin1 column (hops.hdfs_inodes.name), and its mount answers EIO for any other character.
_NOT_LATIN1 = re.compile(r"[^\x00-\xff]+")


class _SyncError(Exception):
    """A sync run that cannot continue; its message is shown in the job log."""


class _LeaseHeld(_SyncError):
    """Another execution is syncing the same directory."""


# region Names and files


def _safe_name(name: str) -> str:
    """A file name that stays inside its directory and that HopsFS can store, whatever the source called the file.

    The name it returns comes back unchanged from a second call.
    """
    # Mail clients on macOS send decomposed accents (o + U+0308); composed, most of them are latin1.
    name = unicodedata.normalize("NFC", name)
    name = _UNSAFE_NAME.sub("_", _NOT_LATIN1.sub("_", name)).strip(" .")
    if len(name.encode()) > MAX_FILENAME_LENGTH:
        stem, dot, ext = name.rpartition(".")
        if dot and len(ext) < 16:
            name = (
                _utf8_prefix(stem, MAX_FILENAME_LENGTH - len(ext.encode()) - 1)
                + "."
                + ext
            )
        else:
            # The cut can leave a trailing space or dot, which a second call would strip.
            name = _utf8_prefix(name, MAX_FILENAME_LENGTH).rstrip(" .")
    return name or "attachment"


def _utf8_prefix(text: str, max_bytes: int) -> str:
    return text.encode()[:max_bytes].decode(errors="ignore")


def _unique(name: str, taken: set[str]) -> str:
    """`name`, or `name-2`, `name-3`... before its extension when an earlier file took it."""
    candidate, n = name, 1
    stem, dot, ext = name.rpartition(".")
    while candidate in taken:
        n += 1
        candidate = f"{stem}-{n}.{ext}" if dot and stem else f"{name}-{n}"
    taken.add(candidate)
    return candidate


def _atomic_write(path: Path, content: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".{uuid.uuid4().hex}.tmp")
    tmp.write_bytes(content)
    _replace(tmp, path)


def _replace(source: Path, target: Path) -> None:
    try:
        os.replace(source, target)
    except OSError:
        # A FUSE mount that cannot rename over an existing file: remove it first.
        # Only a retry of the same run reaches this, and it rewrites the same content.
        if target.exists():
            target.unlink()
        os.replace(source, target)


# endregion

# region State


def _read_state(
    directory: Path, state_dir: str, state_type: Callable[..., Any]
) -> tuple[Any | None, int]:
    """The newest readable state in `directory / state_dir`, built with `state_type(**fields)`, and its sequence number; (None, 0) when there is none.

    Raises:
        _SyncError: When state versions exist but none can be read.
            Starting over would copy the whole source again.
    """
    states = directory / state_dir
    if not states.is_dir():
        return None, 0
    versions = sorted(
        (int(p.stem), p)
        for p in states.iterdir()
        if p.suffix == ".json" and p.stem.isdigit()
    )
    for seq, path in reversed(versions):
        try:
            return state_type(**json.loads(path.read_text())), seq
        except (ValueError, TypeError):
            _logger.warning("Skipping unreadable sync state %s", path.name)
    if versions:
        raise _SyncError(
            f"The sync state in {states} cannot be read; run a full load to rebuild it"
        )
    return None, 0


def _latest_seq(directory: Path, state_dir: str) -> int:
    """The sequence number of the newest state version, readable or not; 0 when there is none."""
    states = directory / state_dir
    if not states.is_dir():
        return 0
    return max(
        (
            int(p.stem)
            for p in states.iterdir()
            if p.suffix == ".json" and p.stem.isdigit()
        ),
        default=0,
    )


def _write_state(directory: Path, state_dir: str, state: Any, seq: int) -> None:
    """Record the dataclass `state` as version `seq`; earlier versions are pruned only after it is in place."""
    states = directory / state_dir
    _atomic_write(states / f"{seq}.json", json.dumps(state.__dict__).encode())
    for path in states.iterdir():
        if path.suffix == ".json" and path.stem.isdigit() and int(path.stem) < seq - 1:
            path.unlink(missing_ok=True)


# endregion

# region Lease


class _Lease:
    """Exclusive use of a directory by one execution, recoverable after that execution dies.

    `is_running(holder)` reports whether the holder recorded in an existing lease still runs, or None when it cannot tell.
    The holder records its progress with `_touch`, and a run that finds a running holder without progress for `STALLED_LEASE_MS` fails.
    HopsFS has no hard links, so a claim cannot be written whole and then linked into place: it is created empty, then written, and an unreadable lease counts as held for `LEASE_WRITE_GRACE_MS` after it was last written.
    Progress rewrites the lease in place, never by replacing the file, so there is no moment without a lease for another run to create one in.
    """

    def __init__(
        self,
        target: Path,
        holder: str,
        is_running: Callable[[str], bool | None],
        clock: Callable[[], float] = time.time,
    ):
        self._path = target.with_name(target.name + LEASE_SUFFIX)
        self._holder = holder
        self._is_running = is_running
        self._clock = clock
        self._since = 0
        self._touched_at = 0.0

    def __enter__(self) -> Self:
        for _ in range(3):
            try:
                fd = os.open(self._path, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
            except FileExistsError:
                if self._take_over_stale():
                    continue
                raise _LeaseHeld(
                    f"Another sync of this directory is running; remove {self._path} only if it is not"
                ) from None
            self._since = self._now_ms()
            self._touched_at = self._clock()
            with os.fdopen(fd, "w") as f:
                f.write(self._claim())
            return self
        raise _SyncError(f"Could not take the lease {self._path}")

    def _now_ms(self) -> int:
        return int(self._clock() * 1000)

    def _claim(self) -> str:
        return json.dumps(
            {"holder": self._holder, "since": self._since, "progress": self._now_ms()}
        )

    def _read(self, path: Path) -> dict | None:
        try:
            lease = json.loads(path.read_text())
        except (OSError, ValueError):
            return None
        return lease if isinstance(lease, dict) and lease.get("holder") else None

    def _touch(self, force: bool = False) -> None:
        """Record that the holder is still making progress, at most every `LEASE_TOUCH_INTERVAL_S` unless `force`.

        Raises:
            _SyncError: When the lease file is gone, so this run no longer holds it.
        """
        now = self._clock()
        if not force and now - self._touched_at < LEASE_TOUCH_INTERVAL_S:
            return
        try:
            fd = os.open(self._path, os.O_WRONLY | os.O_TRUNC)
        except FileNotFoundError:
            raise _SyncError(
                f"The lease {self._path} was removed while this run held it; another sync may be writing the same directory"
            ) from None
        with os.fdopen(fd, "w") as f:
            f.write(self._claim())
        self._touched_at = now

    def _take_over_stale(self) -> bool:
        """Move a stale lease aside and report True, so the caller claims it again; False when the lease is held.

        Raises:
            _SyncError: When the holder runs but has made no progress for `STALLED_LEASE_MS`.
        """
        lease = self._read(self._path)
        now = self._now_ms()
        if lease is None:
            try:
                created_ms = int(self._path.stat().st_mtime * 1000)
            except FileNotFoundError:
                return True
            if now - created_ms < LEASE_WRITE_GRACE_MS:
                return False
            # Its creator stopped between creating and writing it.
            holder, running, since, progress = None, False, created_ms, created_ms
        else:
            holder = lease["holder"]
            running = self._is_running(holder)
            since = int(lease.get("since") or 0)
            progress = int(lease.get("progress") or since)
        if running and now - progress >= STALLED_LEASE_MS:
            raise _SyncError(
                f"Execution {holder} holds {self._path} but has recorded no progress for over "
                f"{STALLED_LEASE_MS // 3600_000} hours; stop it if it is stuck"
            )
        if running or (running is None and now - since < UNVERIFIABLE_LEASE_MS):
            return False
        _logger.info("Taking over the lease of %s, which no longer runs", holder)
        # Moved aside rather than removed, so that of two runs taking over the same lease only one succeeds.
        aside = self._path.with_name(f"{self._path.name}.{uuid.uuid4().hex}.stale")
        try:
            os.rename(self._path, aside)
        except FileNotFoundError:
            return True
        moved = self._read(aside)
        if lease is not None and (
            moved is None or moved.get("since") != lease.get("since")
        ):
            # Another run took the lease over and claimed it between the read above and the move: give it back.
            os.rename(aside, self._path)
            return False
        aside.unlink(missing_ok=True)
        return True

    def __exit__(self, *exc: object) -> None:
        lease = self._read(self._path)
        if lease is not None and lease["holder"] == self._holder:
            self._path.unlink(missing_ok=True)


# endregion

# region Job


def _project_relative(path: str) -> str:
    return re.sub(r"^(hdfs://[^/]*)?/Projects/[^/]+/", "", path).strip("/")


def _execution_liveness(project, job_name: str) -> Callable[[str], bool | None]:
    """`is_running` for a `_Lease` whose holder is an execution id, or `<job name>/<execution id>` for an execution of another job."""

    def is_running(holder: str) -> bool | None:
        job, _, execution_id = holder.rpartition("/")
        if not execution_id.isdigit():
            return None
        try:
            job = project.get_job_api().get_job(job or job_name)
            for execution in job.get_executions():
                if str(execution.id) == execution_id:
                    return execution.success is None
            return False
        except Exception:
            # Unknown, not stale: the lease then falls back to its age.
            return None

    return is_running


# endregion
