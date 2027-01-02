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
import logging
import os
import time
from collections import OrderedDict, deque
from dataclasses import replace
from typing import TYPE_CHECKING, Any, TypeVar

import requests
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
    from hopsworks_common.file_event import FileEventWatch


# Files whose last changes a consumer remembers, to skip events that are published twice, and how many of each.
_REMEMBERED_FILES = 100_000
_REMEMBERED_CHANGES = 100

# So long without an answer from Kafka to a program that does not want to wait for ever is a failure.
_SILENCE_S = 120

# Longer than Hopsworks takes to start again.
_HOPSWORKS_AWAY_S = 600

# How often a program that waits without an end for events asks whether the watch still exists.
_WATCH_CHECK_S = 300

# How many overflows a consumer remembers, each of which comes once in every partition.
_REMEMBERED_OVERFLOWS = 100

# How long a request waits for the next part of its answer.
_ANSWER_S = 60

# The error codes of Hopsworks for a file, dataset, directory or watch that does not exist, or for a file in the place of a directory.
_GONE = (110008, 110011, 110018, 110019, 110039, 110063)

_T = TypeVar("_T")

_logger = logging.getLogger(__name__)


def _is_refused(error: RestAPIError) -> bool:
    """Whether Hopsworks refused the request itself.

    While it starts, the server or proxy in front of it answers 404 as well, without an error code of Hopsworks.
    """
    status = error.response.status_code
    return status in (401, 403) or (
        # Too many requests, for longer than the client has sent this one again.
        status < 500 and status != 429 and bool(getattr(error, "error_code", None))
    )


def _is_gone(error: RestAPIError) -> bool:
    return getattr(error, "error_code", None) in _GONE


def _ask_hopsworks(request: Callable[[], _T]) -> _T:
    """The answer to a request that changes nothing, which is sent again while Hopsworks is away."""
    first = time.monotonic()
    wait = 1
    while True:
        try:
            return request()
        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
            requests.exceptions.ChunkedEncodingError,
            RestAPIError,
        ) as e:
            if (
                isinstance(e, RestAPIError) and _is_refused(e)
            ) or time.monotonic() - first > _HOPSWORKS_AWAY_S:
                raise
            _logger.warning(
                "Hopsworks did not answer, asking again in %s s: %s", wait, e
            )
        time.sleep(wait)
        wait = min(2 * wait, 30)


def _is_permanent(error: confluent_kafka.KafkaError) -> bool:
    """Whether waiting does not help. `KafkaError.retriable` is only set for transactions of a producer."""
    return error.fatal() or error.code() in (
        confluent_kafka.KafkaError._AUTHENTICATION,
        confluent_kafka.KafkaError.SASL_AUTHENTICATION_FAILED,
        confluent_kafka.KafkaError.TOPIC_AUTHORIZATION_FAILED,
        confluent_kafka.KafkaError.GROUP_AUTHORIZATION_FAILED,
        confluent_kafka.KafkaError.CLUSTER_AUTHORIZATION_FAILED,
    )


def _is_without_topic(error: confluent_kafka.KafkaError) -> bool:
    return error.code() in (
        confluent_kafka.KafkaError._UNKNOWN_TOPIC,
        # A topic that was created again can have fewer partitions.
        confluent_kafka.KafkaError._UNKNOWN_PARTITION,
        confluent_kafka.KafkaError.UNKNOWN_TOPIC_OR_PART,
    )


class _FileEventReader:
    """What the ways to read the events of a watch have in common."""

    @_uses_confluent_kafka
    def __init__(
        self,
        watch: FileEventWatch,
        project: str,
        config: dict[str, Any],
        walk: Callable[[str], Iterator[Inode]],
    ) -> None:
        self._watch = watch
        self._project = project
        self._config = {**config, "auto.offset.reset": "earliest"}
        self._walk = walk
        # By partition and inode, the sequences of the last changes.
        self._sequences: OrderedDict[tuple[int, int], set[int]] = OrderedDict()
        self._overflows: deque[str] = deque(maxlen=_REMEMBERED_OVERFLOWS)

    @property
    def _path(self) -> str:
        return f"/Projects/{self._project}/{self._watch.path}"

    def _refresh(self) -> None:
        """Take over what the watch covers now, where that is what the caller wants."""

    def _overflow(self) -> FileEvent:
        self._refresh()
        return FileEvent(file_event.OVERFLOW, self._path, is_dir=True)

    def _forget(self, partition: int) -> None:
        for key in [key for key in self._sequences if key[0] == partition]:
            del self._sequences[key]

    def _read(self, message) -> Iterator[FileEvent]:
        """The events for the caller in a record: none for a record of another watch or one that came before."""
        event = FileEvent._from_message(message.value(), self._path)
        if (
            event is None
            or self._watch.name not in event._watches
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
            if event.id in self._overflows:
                return False
            self._overflows.append(event.id)
            return True
        key = (partition, event.inode)
        seen = self._sequences.setdefault(key, set())
        self._sequences.move_to_end(key)
        # A lower sequence alone does not tell: an event that was held up comes after the next ones of its file.
        if event.sequence in seen:
            return False
        seen.add(event.sequence)
        if len(seen) > _REMEMBERED_CHANGES:
            seen.remove(min(seen))
        if len(self._sequences) > _REMEMBERED_FILES:
            self._sequences.popitem(last=False)
        return True

    def _expand(self, event: FileEvent) -> Iterator[FileEvent]:
        """The event, or for a directory that moved to where the watch sees it, one for each file it brought."""
        if not (event.is_dir and event.type == file_event.MOVED_TO):
            yield event
            return
        self._refresh()
        # The watch's directory can be below the one that moved.
        holds_watch = self._path.startswith(event.path + "/")
        if not holds_watch and self._watch.suffix is None:
            yield event
        if not holds_watch and not (event.path + "/").startswith(self._path + "/"):
            # The watch covers another directory now.
            return
        for inode in self._walk(self._path if holds_watch else event.path):
            if inode.under_construction or (
                self._watch.suffix is not None
                and (inode.dir or not inode.path.endswith(self._watch.suffix))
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
    """Reads the events of a watch as they come, in a consumer group."""

    def __init__(
        self,
        watch: FileEventWatch,
        project: str,
        config: dict[str, Any],
        walk: Callable[[str], Iterator[Inode]],
        get_watch: Callable[[], FileEventWatch],
    ) -> None:
        super().__init__(watch, project, config, walk)
        self._get_watch = get_watch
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
        # By partition in which Kafka has deleted events that were not read, the offset of the first one after them.
        self._gaps: dict[int, int] = {}
        # Since when Kafka returns errors and no records, and the first of these errors.
        self._failing: tuple[float, confluent_kafka.KafkaError] | None = None
        # Whether Kafka said that the topic does not exist when it was last asked.
        self._missing = False
        # By partition, the offset that the next record has unless Kafka deleted it.
        self._next: dict[int, int] = {}
        # By partition, the offset after the last record when Kafka let this consumer read.
        self._ends: dict[int, int] = {}
        # Since when no event of the watch has come: None until Kafka lets this consumer read, which can take seconds.
        self._waiting_since: float | None = None
        # How long Kafka has been asked since it returned a record of those before the ends.
        self._silence = 0.0
        # Whether the caller wants to wait for as long as Kafka is away.
        self._patient = True
        # When Hopsworks was last asked for the watch, and since when it is known to be deleted, with its answer.
        self._watch_checked = time.time()
        self._deleted: tuple[float, RestAPIError] | None = None

    def _refresh(self) -> None:
        try:
            self._watch = _ask_hopsworks(self._get_watch)
        except RestAPIError as e:
            # Deleted, with events of it still in the topic: they are about what it covered last.
            if not _is_gone(e):
                raise

    def _check_watch(self, message) -> None:
        """Fails when the watch is deleted and its events have been read.

        Hopsworks keeps the topic, which belongs to the project, so Kafka does not tell.
        """
        now = time.time()
        if self._deleted is not None:
            if message is None or message.timestamp()[1] / 1000 > self._deleted[0]:
                raise self._deleted[1]
        elif now - self._watch_checked > _WATCH_CHECK_S:
            self._watch_checked = now
            try:
                self._watch = self._get_watch()
            except RestAPIError as e:
                if _is_gone(e):
                    self._deleted = now, e
            except requests.exceptions.RequestException as e:
                _logger.debug("Hopsworks did not answer: %s", e)

    def _events(self, timeout: float | None) -> Iterator[FileEvent]:
        consumer = confluent_kafka.Consumer(self._config)
        self._patient = timeout is None
        try:
            consumer.subscribe([self._watch.topic], on_assign=self._on_assign)
            asked = time.monotonic()
            while True:
                polled = time.monotonic()
                message = consumer.poll(1.0 if timeout is None else min(1.0, timeout))
                self._silence += time.monotonic() - polled
                if message is not None and message.error():
                    self._failed(message.error())
                    message = None
                self._check_topic(consumer)
                if message is not None:
                    self._failing = None
                    self._missing = False
                    expected = self._next.get(message.partition(), message.offset())
                    if message.offset() > expected:
                        self._gaps[message.partition()] = message.offset()
                        self._forget(message.partition())
                    self._next[message.partition()] = message.offset() + 1
                    if message.offset() < self._ends.get(message.partition(), 0):
                        self._silence = 0.0
                if self._gaps:
                    yield self._overflow()
                    self._skip_gaps(consumer)
                    self._waiting_since = time.time()
                if (
                    timeout is not None
                    and self._silence > _SILENCE_S
                    and self._has_unread()
                ):
                    raise TimeoutError(
                        f"Kafka did not return the events in {self._watch.topic} for {_SILENCE_S} seconds."
                    )
                if message is None:
                    if timeout is None:
                        if self._failing is None and not self._has_unread():
                            self._check_watch(None)
                        continue
                    if self._waiting_since is None:
                        if time.monotonic() - asked > max(timeout, _SILENCE_S):
                            raise TimeoutError(
                                f"Kafka did not let this program read {self._watch.topic}."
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
                elif timeout is None:
                    self._check_watch(message)
                elif (
                    not self._has_unread()
                    and message.timestamp()[1] / 1000 - self._waiting_since > timeout
                ):
                    # The topic has gone on for that long without an event of the watch.
                    return
        finally:
            consumer.close()

    def _failed(self, error: confluent_kafka.KafkaError) -> None:
        if _is_permanent(error):
            raise confluent_kafka.KafkaException(error)
        if self._failing is None:
            self._failing = time.monotonic(), error
            _logger.warning(
                "Kafka returned an error for %s, reading on: %s",
                self._watch.topic,
                error,
            )

    def _check_topic(self, consumer) -> None:
        """Fails when an error lasts because the topic does not exist, which Kafka tells only once."""
        if self._failing is None or time.monotonic() - self._failing[0] <= _SILENCE_S:
            return
        error = self._failing[1]
        self._failing = None
        try:
            topic = consumer.list_topics(self._watch.topic, timeout=10).topics[
                self._watch.topic
            ]
        except confluent_kafka.KafkaException as e:
            self._failed(e.args[0])
            return
        missing = topic.error is not None and _is_without_topic(topic.error)
        # A broker that starts again can miss a topic for a moment.
        if missing and (self._missing or _is_without_topic(error)):
            raise confluent_kafka.KafkaException(topic.error)
        self._missing = missing
        if topic.error is not None:
            self._failed(topic.error)

    def _skip_gaps(self, consumer) -> None:
        """Stores that the caller knows about the gaps, or each start of it would tell them until a record follows."""
        offsets = [
            confluent_kafka.TopicPartition(self._watch.topic, partition, offset)
            for partition, offset in self._gaps.items()
        ]
        self._gaps = {}
        with contextlib.suppress(confluent_kafka.KafkaException):
            consumer.store_offsets(offsets=offsets)

    def _on_assign(self, consumer, partitions) -> None:
        """Notes what there is to read, and when Kafka has deleted events that this group has not read."""
        self._ends = {}
        self._gaps = {}
        for partition, first, end in self._positions(consumer, partitions):
            # Another consumer can have read on in it.
            self._forget(partition.partition)
            read = max(partition.offset, 0)
            if first > read:
                self._gaps[partition.partition] = first
            self._next[partition.partition] = max(first, read)
            self._ends[partition.partition] = end
        self._failing = None
        self._silence = 0.0
        if self._waiting_since is None:
            self._waiting_since = time.time()

    def _positions(self, consumer, partitions) -> list[tuple[Any, int, int]]:
        """Each partition with the offset that the group has read up to, and the offsets of its first and next record."""
        asked = time.monotonic()
        missing_since = None
        while True:
            try:
                committed = consumer.committed(partitions, timeout=30)
                for partition in committed:
                    if partition.error is not None:
                        raise confluent_kafka.KafkaException(partition.error)
                return [
                    (partition, *consumer.get_watermark_offsets(partition, timeout=30))
                    for partition in committed
                ]
            except confluent_kafka.KafkaException as e:
                now = time.monotonic()
                if not _is_without_topic(e.args[0]):
                    missing_since = None
                elif missing_since is None:
                    missing_since = now
                # Any other error can come from a broker that starts again.
                if (
                    _is_permanent(e.args[0])
                    or (not self._patient and now - asked > _SILENCE_S)
                    or (missing_since is not None and now - missing_since > _SILENCE_S)
                ):
                    raise
                _logger.warning(
                    "Kafka did not tell what there is to read in %s, asking again: %s",
                    self._watch.topic,
                    e,
                )
            time.sleep(1)

    def _has_unread(self) -> bool:
        return any(self._next[partition] < end for partition, end in self._ends.items())


class _CallbackEventReader(_FileEventReader):
    """Reads the events that Hopsworks started a run of a callback's job for."""

    # The run's environment variable, in JSON: the callback, its watch as it was then, the topic, and the ranges of it,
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
        failed = None
        while True:
            message = consumer.poll(1.0)
            error = message.error() if message is not None else None
            if message is not None and error is None:
                return message
            if error is not None:
                if error.code() == confluent_kafka.KafkaError._PARTITION_EOF:
                    return None
                failed = error
            if failed is not None and (
                _is_permanent(failed) or time.monotonic() - asked > _SILENCE_S
            ):
                raise confluent_kafka.KafkaException(failed)
            if time.monotonic() - asked > _SILENCE_S:
                raise TimeoutError(
                    f"Kafka did not return the events in {topic} for {_SILENCE_S} seconds."
                )
