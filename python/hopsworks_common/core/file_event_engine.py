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

import contextlib
import json
import os
import time
from collections import OrderedDict
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from hopsworks_common import file_event
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core.constants import HAS_CONFLUENT_KAFKA
from hopsworks_common.decorators import _uses_confluent_kafka
from hopsworks_common.file_event import FileEvent


if HAS_CONFLUENT_KAFKA:
    import confluent_kafka

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from hopsworks_common.core.inode import Inode
    from hopsworks_common.file_event import FileEventRule


# Files whose last sequence number a consumer remembers, to skip events that are published twice.
_REMEMBERED_FILES = 100_000

# So long without an answer from Kafka to a program that does not want to wait for ever is a failure.
_SILENCE_S = 120


class _FileEventReader:
    """What the ways to read the events of a rule have in common."""

    @_uses_confluent_kafka
    def __init__(
        self,
        rule: FileEventRule,
        project: str,
        config: dict[str, Any],
        walk: Callable[[str], Iterator[Inode]],
    ) -> None:
        self._rule = rule
        self._project = project
        self._config = {**config, "auto.offset.reset": "earliest"}
        self._walk = walk
        # By partition and inode: only the events of one partition come in order.
        self._sequences: OrderedDict[tuple[int, int], int] = OrderedDict()
        self._last_overflow: str | None = None

    @property
    def _path(self) -> str:
        return f"/Projects/{self._project}/{self._rule.path}"

    def _refresh(self) -> None:
        """Take over what the rule covers now, where that is what the caller wants."""

    def _overflow(self) -> FileEvent:
        self._refresh()
        return FileEvent(file_event.OVERFLOW, self._path, is_dir=True)

    def _forget(self, partition: int) -> None:
        for key in [key for key in self._sequences if key[0] == partition]:
            del self._sequences[key]

    def _read(self, message) -> Iterator[FileEvent]:
        """The events for the caller in a record: none for a record of another rule or one that came before."""
        event = FileEvent._from_message(message.value(), self._path)
        if (
            event is None
            or self._rule.name not in event._rules
            or not self._is_new(event, message.partition())
        ):
            return
        if event.type == file_event.OVERFLOW:
            self._refresh()
            yield replace(event, path=self._path)
        else:
            yield from self._expand(event)

    def _is_new(self, event: FileEvent, partition: int) -> bool:
        if event.type == file_event.OVERFLOW:
            # Each partition has a copy of it, after which the sequences in that partition can start again.
            self._forget(partition)
            if event.id == self._last_overflow:
                return False
            self._last_overflow = event.id
            return True
        key = (partition, event.inode)
        if event.sequence <= self._sequences.get(key, -1):
            return False
        self._sequences[key] = event.sequence
        self._sequences.move_to_end(key)
        if len(self._sequences) > _REMEMBERED_FILES:
            self._sequences.popitem(last=False)
        return True

    def _expand(self, event: FileEvent) -> Iterator[FileEvent]:
        """The event, or for a directory that moved to where the rule sees it, one for each file it brought."""
        if not (event.is_dir and event.type == file_event.MOVED_TO):
            yield event
            return
        self._refresh()
        # The rule's directory can be below the one that moved.
        holds_rule = self._path.startswith(event.path + "/")
        if not holds_rule and self._rule.suffix is None:
            yield event
        if not holds_rule and not (event.path + "/").startswith(self._path + "/"):
            # The rule covers another directory now.
            return
        for inode in self._walk(self._path if holds_rule else event.path):
            if inode.under_construction or (
                self._rule.suffix is not None
                and (inode.dir or not inode.path.endswith(self._rule.suffix))
            ):
                continue
            old_path = event.old_path
            if old_path is not None:
                old_path += inode.path[len(event.path) :]
            yield FileEvent(
                file_event.MOVED_TO,
                inode.path,
                is_dir=inode.dir,
                size=inode._size,
                time=event.time,
                user=event.user,
                old_path=old_path,
                project=event.project,
                dataset=event.dataset,
            )


class _FileEventEngine(_FileEventReader):
    """Reads the events of a rule as they come, in a consumer group."""

    def __init__(
        self,
        rule: FileEventRule,
        project: str,
        config: dict[str, Any],
        walk: Callable[[str], Iterator[Inode]],
        get_rule: Callable[[], FileEventRule],
    ) -> None:
        super().__init__(rule, project, config, walk)
        self._get_rule = get_rule
        self._config.update(
            {
                # An event counts as read when the caller asks for the next one, and not when it was fetched.
                "enable.auto.offset.store": False,
                "enable.auto.commit": True,
                "auto.commit.interval.ms": 1000,
                # The longest there is: the caller takes as long as it needs for an event.
                "max.poll.interval.ms": 86_400_000,
            }
        )
        self._gap = False
        # By partition, the offset that the next record has unless Kafka deleted it.
        self._next: dict[int, int] = {}
        # By partition, the offset after the last record when Kafka let this consumer read.
        self._ends: dict[int, int] = {}
        # Since when no event of the rule has come: None until Kafka lets this consumer read, which can take seconds.
        self._waiting_since: float | None = None
        # How long Kafka has been asked since it returned a record of those before the ends.
        self._silence = 0.0

    def _refresh(self) -> None:
        try:
            self._rule = self._get_rule()
        except RestAPIError as e:
            # Deleted, with events of it still in the topic: they are about what it covered last.
            if e.response.status_code != RestAPIError.STATUS_CODE_NOT_FOUND:
                raise

    def _events(self, timeout: float | None) -> Iterator[FileEvent]:
        consumer = confluent_kafka.Consumer(self._config)
        try:
            consumer.subscribe([self._rule.topic], on_assign=self._on_assign)
            asked = time.monotonic()
            while True:
                polled = time.monotonic()
                message = consumer.poll(1.0 if timeout is None else min(1.0, timeout))
                self._silence += time.monotonic() - polled
                if message is not None and message.error():
                    if not message.error().retriable():
                        raise confluent_kafka.KafkaException(message.error())
                    message = None
                if message is not None:
                    expected = self._next.get(message.partition(), message.offset())
                    if message.offset() > expected:
                        self._gap = True
                        self._forget(message.partition())
                    self._next[message.partition()] = message.offset() + 1
                    if message.offset() < self._ends.get(message.partition(), 0):
                        self._silence = 0.0
                if self._gap:
                    self._gap = False
                    yield self._overflow()
                    self._waiting_since = time.time()
                if (
                    timeout is not None
                    and self._silence > _SILENCE_S
                    and self._has_unread()
                ):
                    raise TimeoutError(
                        f"Kafka did not return the events in {self._rule.topic} for {_SILENCE_S} seconds."
                    )
                if message is None:
                    if timeout is None:
                        continue
                    if self._waiting_since is None:
                        if time.monotonic() - asked > max(timeout, _SILENCE_S):
                            raise TimeoutError(
                                f"Kafka did not let this program read {self._rule.topic}."
                            )
                    elif (
                        not self._has_unread()
                        and time.time() - self._waiting_since >= timeout
                    ):
                        return
                    continue
                found = False
                for event in self._read(message):
                    found = True
                    yield event
                # Another consumer of the group has the partition when the caller took too long, and reads the event again.
                with contextlib.suppress(confluent_kafka.KafkaException):
                    consumer.store_offsets(message)
                if found:
                    self._waiting_since = time.time()
                elif (
                    timeout is not None
                    and not self._has_unread()
                    and message.timestamp()[1] / 1000 - self._waiting_since > timeout
                ):
                    # The topic has gone on for that long without an event of the rule.
                    return
        finally:
            consumer.close()

    def _on_assign(self, consumer, partitions) -> None:
        """Notes what there is to read, and when Kafka has deleted events that this group has not read."""
        self._ends = {}
        for partition in consumer.committed(partitions, timeout=30):
            # Another consumer can have read on in it.
            self._forget(partition.partition)
            first, end = consumer.get_watermark_offsets(partition, timeout=30)
            read = max(partition.offset, 0)
            self._gap |= first > read
            self._next[partition.partition] = max(first, read)
            self._ends[partition.partition] = end
        self._silence = 0.0
        if self._waiting_since is None:
            self._waiting_since = time.time()

    def _has_unread(self) -> bool:
        return any(self._next[partition] < end for partition, end in self._ends.items())


class _CallbackEventReader(_FileEventReader):
    """Reads the events that Hopsworks started a run of a callback's job for."""

    # The run's environment variable, in JSON: the callback, its rule as it was then, the topic, and the ranges of it,
    # each with its partition, the offset of its first event and the offset after its last.
    ENV = "HOPS_FILE_EVENTS"
    # Up to so many records between two ranges are read, which takes less than asking Kafka for the second one.
    SKIPPED = 1000

    @classmethod
    def _batch(cls) -> dict[str, Any]:
        batch = os.environ.get(cls.ENV)
        if not batch:
            raise ValueError(
                "This program was not started by a file event callback: only a run that Hopsworks starts for one has "
                f"the environment variable {cls.ENV}."
            )
        return json.loads(batch)

    def _events(self, topic: str, ranges: list[list[int]]) -> Iterator[FileEvent]:
        by_partition: dict[int, list[tuple[int, int]]] = {}
        for partition, first, end in ranges:
            by_partition.setdefault(partition, []).append((first, end))
        consumer = confluent_kafka.Consumer(
            {**self._config, "enable.auto.commit": False, "enable.partition.eof": True}
        )
        told = False
        try:
            for partition, spans in by_partition.items():
                position = None
                for first, end in sorted(spans):
                    if position is None or first - position > self.SKIPPED:
                        position = first
                        consumer.assign(
                            [confluent_kafka.TopicPartition(topic, partition, first)]
                        )
                    while position is not None and position < end:
                        message = self._next_message(consumer, topic)
                        offset = end if message is None else message.offset()
                        if offset > max(position, first):
                            # Kafka has deleted them.
                            self._forget(partition)
                            if not told:
                                told = True
                                yield self._overflow()
                        if offset >= end:
                            position = None
                            continue
                        position = offset + 1
                        if offset >= first:
                            yield from self._read(message)
        finally:
            consumer.close()

    def _next_message(self, consumer, topic: str):
        """The next record, or None at the end of the partition."""
        asked = time.monotonic()
        while True:
            message = consumer.poll(1.0)
            if message is not None and not message.error():
                return message
            if message is not None and not message.error().retriable():
                if message.error().code() == confluent_kafka.KafkaError._PARTITION_EOF:
                    return None
                raise confluent_kafka.KafkaException(message.error())
            if time.monotonic() - asked > _SILENCE_S:
                raise TimeoutError(
                    f"Kafka did not return the events in {topic} for {_SILENCE_S} seconds."
                )
