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

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import humps
from hopsworks_apigen import public


CREATED = "created"
MODIFIED = "modified"
DELETED = "deleted"
MOVED_FROM = "moved_from"
MOVED_TO = "moved_to"
ATTRIBUTES = "attributes"
TAGGED = "tagged"
OVERFLOW = "overflow"


@public("hopsworks.file_event.FileEventWatch")
@dataclass(frozen=True)
class FileEventWatch:
    """Which changes of files a project publishes to its Kafka topic for file events."""

    name: str
    """Name of the watch, unique in the project."""

    path: str
    """The directory the watch covers with everything below it, relative to the project."""

    topic: str
    """The Kafka topic the events are published to."""

    events: list[str]
    """The types of events the watch covers."""

    suffix: str | None = None
    """What the name of a file has to end with, or `None` for any name."""

    creator: str | None = None
    """Username of the member who created the watch, or `None` when that account is gone."""

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any]
    ) -> FileEventWatch | list[FileEventWatch]:
        decamelized = humps.decamelize(json_dict)
        if "count" in decamelized:
            return [cls._from_item(item) for item in decamelized.get("items") or []]
        return cls._from_item(decamelized)

    @classmethod
    def _from_item(cls, item: dict[str, Any]) -> FileEventWatch:
        return cls(
            name=item["name"],
            path=item["path"].strip("/"),
            topic=item["topic"],
            events=list(item["events"]),
            suffix=item.get("suffix"),
            creator=item.get("creator"),
        )


@public("hopsworks.file_event.FileEventCallback")
@dataclass(frozen=True)
class FileEventCallback:
    """A job that Hopsworks runs, or an alert that it sends, on the events of a watch."""

    name: str
    """Name of the callback, unique in the project."""

    watch: str
    """Name of the watch."""

    job: str | None
    """Name of the job, or `None` for a callback that sends an alert."""

    max_events: int | None
    """The most events that one run is started for, or `None` without a job."""

    max_active_runs: int | None
    """The number of unfinished executions of the job, whoever started them, at which events wait, or `None` without a job."""

    creator: str | None = None
    """Username of the member the job runs as, who created the callback or was the last to update it."""

    execution_id: int | None = None
    """The last execution that was started, or `None` before the first and after an alert."""

    failures: int = 0
    """How often in a row the job could not be started, or the alert not be sent. Hopsworks tries again, at least every 5 minutes."""

    error: str | None = None
    """Why the last attempt failed, or `None` when it did not."""

    receiver: str | None = None
    """Name of the alert receiver, or `None` for a callback that runs a job."""

    severity: str | None = None
    """Severity of the alerts: `info`, `warning` or `critical`, or `None` for a callback that runs a job."""

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any]
    ) -> FileEventCallback | list[FileEventCallback]:
        decamelized = humps.decamelize(json_dict)
        if "count" in decamelized:
            return [cls._from_item(item) for item in decamelized.get("items") or []]
        return cls._from_item(decamelized)

    @classmethod
    def _from_item(cls, item: dict[str, Any]) -> FileEventCallback:
        severity = item.get("severity")
        return cls(
            name=item["name"],
            watch=item["rule"],
            job=item.get("job"),
            max_events=item.get("max_events"),
            max_active_runs=item.get("max_active_runs"),
            creator=item.get("creator"),
            execution_id=item.get("execution_id"),
            failures=item.get("failures") or 0,
            error=item.get("error"),
            receiver=item.get("receiver"),
            severity=severity and severity.lower(),
        )


@public("hopsworks.file_event.FileEvent")
@dataclass(frozen=True)
class FileEvent:
    """A change of a file or directory in a dataset."""

    type: str
    """What happened.

    - `created`: a new file was closed, or a directory was made.
    - `modified`: an append, truncate or concat was completed.
    - `deleted`: the file or directory is gone, also when its directory was deleted or another file replaced it.
    - `moved_from` and `moved_to`: the old and the new path of a rename. Only one comes when the watch does not cover the other.
    - `attributes`: the owner, group or permissions changed.
    - `tagged`: tags or other extended attributes changed.
    - `overflow`: events are missing. List the directory in `path` to see what is there now.
    """

    path: str
    """Full path at the time of the change, for example `/Projects/demo/Resources/a.pdf`. The file can have moved since."""

    is_dir: bool = False
    """Whether it is a directory. A `moved_from` of a directory stands for everything that was below it."""

    size: int | None = None
    """Size of the file in bytes after the change."""

    time: datetime | None = None
    """When the change happened."""

    user: str | None = None
    """The HopsFS user who made the change, or `None` when unknown."""

    old_path: str | None = None
    """In a `moved_to`, where the file was before, when that is in the same dataset."""

    new_path: str | None = None
    """In a `moved_from`, where the file went, when that is in the same dataset."""

    id: str | None = None
    """Identifies the event: one that is published twice has the same `id` both times."""

    inode: int | None = None
    """Identifies the file for as long as it exists, across renames. A new file with the same path has another one."""

    sequence: int | None = None
    """Grows with each change of the same `inode`, with gaps."""

    project: str | None = None
    """The project that owns the dataset."""

    dataset: str | None = None
    """The dataset the file is in."""

    _watches: tuple[str, ...] = field(default=(), repr=False)

    @classmethod
    def _from_message(cls, value: bytes | None, watch_path: str) -> FileEvent | None:
        """The event in a record, or None for a record of anything else.

        A topic that had the name before Hopsworks kept it for file events can hold others.
        """
        try:
            return cls._from_record(json.loads(value or b""), watch_path)
        except (AttributeError, KeyError, TypeError, ValueError):
            return None

    @classmethod
    def _from_record(cls, item: dict[str, Any], watch_path: str) -> FileEvent:
        if item["type"] != OVERFLOW and not (
            isinstance(item["path"], str)
            and isinstance(item["inode"], int)
            and isinstance(item["sequence"], int)
        ):
            raise TypeError("not a change of a file")
        time = item.get("time")
        return cls(
            type=item["type"],
            # An overflow is about a dataset, and a reader has to list what its own watch covers.
            path=item.get("path", watch_path),
            is_dir=item.get("is_dir", item["type"] == OVERFLOW),
            size=item.get("size"),
            # Python before 3.11 does not read the Z.
            time=datetime.fromisoformat(time.replace("Z", "+00:00")) if time else None,
            user=item.get("user"),
            old_path=item.get("old_path"),
            new_path=item.get("new_path"),
            id=item.get("id"),
            inode=item.get("inode"),
            sequence=item.get("sequence"),
            project=item.get("project"),
            dataset=item.get("dataset"),
            _watches=tuple(item["rules"]),
        )
