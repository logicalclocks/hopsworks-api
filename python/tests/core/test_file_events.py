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

import itertools
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import confluent_kafka
import pytest
import requests
from hopsworks_common import file_event
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import file_event_engine
from hopsworks_common.core.dataset_api import DatasetApi
from hopsworks_common.core.file_event_engine import _FileEventEngine
from hopsworks_common.core.inode import Inode
from hopsworks_common.file_event import FileEventWatch


WATCH = {
    "name": "pdfs",
    "path": "/Resources/in",
    "topic": "demo_file_events",
    "events": ["created", "moved_to"],
    "suffix": ".pdf",
    "creator": "alice000",
    "created": 1735550000000,
}


def _event(inode, sequence, path="/Projects/demo/Resources/in/a.pdf", **kwargs):
    return {
        "version": 1,
        "id": f"{inode}-{sequence}",
        "type": "created",
        "project": "demo",
        "dataset": "Resources",
        "time": "2026-12-30T09:32:55.120Z",
        "path": path,
        "is_dir": False,
        "size": 7,
        "inode": inode,
        "sequence": sequence,
        "rules": ["pdfs"],
        **kwargs,
    }


def _overflow(ident):
    return {
        "version": 1,
        "id": ident,
        "type": "overflow",
        "project": "demo",
        "dataset": "Resources",
        "time": "2026-12-30T09:32:55.120Z",
        "rules": ["pdfs"],
    }


class _Message:
    def __init__(self, value, error=None, offset=None, partition=0, seconds=0):
        self._value = value
        self._error = error
        self._offset = offset
        self._partition = partition
        self._seconds = seconds

    def offset(self):
        return self._offset

    def partition(self):
        return self._partition

    def timestamp(self):
        return confluent_kafka.TIMESTAMP_CREATE_TIME, self._seconds * 1000

    def value(self):
        return json.dumps(self._value).encode()

    def error(self):
        return self._error


def _error(code):
    return confluent_kafka.KafkaError(code)


class _Consumer:
    """A consumer that is given one partition with the messages, and then nothing more."""

    def __init__(self, messages, committed=-1001, first=0):
        self._messages = list(messages)
        records = [m for m in self._messages if m._error is None]
        for offset, message in enumerate(records, start=max(first, committed, 0)):
            if message._offset is None:
                message._offset = offset
        self._committed = committed
        self._first = first
        self._on_assign = None
        self.stored = []
        self.closed = False

    def subscribe(self, topics, on_assign):
        self.topics = topics
        self.on_assign = self._on_assign = on_assign

    def poll(self, timeout):
        if self._on_assign:
            on_assign, self._on_assign = self._on_assign, None
            on_assign(self, [SimpleNamespace(partition=0)])
        return self._messages.pop(0) if self._messages else None

    def committed(self, partitions, timeout):
        return [
            SimpleNamespace(partition=p.partition, offset=self._committed, error=None)
            for p in partitions
        ]

    def get_watermark_offsets(self, partition, timeout):
        offsets = [
            m._offset
            for m in self._messages
            if m._error is None and m._partition == partition.partition
        ]
        return self._first, max(
            [self._first, self._committed, *(o + 1 for o in offsets)]
        )

    def store_offsets(self, message=None, offsets=None):
        if offsets is not None:
            self.stored.append({o.partition: o.offset for o in offsets})
            return
        value = message._value
        self.stored.append(value["id"] if isinstance(value, dict) else value)

    def close(self):
        self.closed = True


def _read(mocker, messages, suffix=".pdf", tree=(), timeout=0, now=None, **consumer):
    fake = _Consumer(
        [m if isinstance(m, _Message) else _Message(m) for m in messages], **consumer
    )
    mocker.patch.object(confluent_kafka, "Consumer", return_value=fake)
    watch = FileEventWatch.from_response_json({**WATCH, "suffix": suffix})

    def walk(path):
        walk.paths.append(path)
        return [
            Inode({"path": p, "dir": d, "size": 1, "under_construction": u})
            for p, d, u in tree
        ]

    walk.paths = []
    engine = _FileEventEngine(
        watch, "demo", {"group.id": "g"}, walk, now or (lambda: watch)
    )
    return engine._events(timeout=timeout), fake, walk


def _rest_error(mocker, status, body=b'{"errorCode": 110008}'):
    response = mocker.Mock(status_code=status, reason="", content=body)
    response.json.side_effect = lambda: json.loads(body)
    return RestAPIError("url", response)


def _gone(mocker, code):
    """What Hopsworks answers for something that does not exist, or with another code for a request it cannot do."""
    return _rest_error(mocker, 400, json.dumps({"errorCode": code}).encode())


class TestReadEvents:
    def test_yields_events_of_the_watch(self, mocker):
        events, consumer, _ = _read(
            mocker, [_event(1, 1, user="demo__alice"), _event(2, 1, rules=["other"])]
        )

        got = list(events)

        assert [e.id for e in got] == ["1-1"]
        assert got[0].path == "/Projects/demo/Resources/in/a.pdf"
        assert got[0].time == datetime(
            2026, 12, 30, 9, 32, 55, 120000, tzinfo=timezone.utc
        )
        assert (got[0].user, got[0].size, got[0].is_dir) == ("demo__alice", 7, False)
        assert consumer.topics == ["demo_file_events"]
        assert consumer.stored == ["1-1", "2-1"]
        assert consumer.closed

    def test_skips_records_that_are_no_events(self, mocker):
        class Other(_Message):
            def value(self):
                return self._value

        others = [Other(v) for v in (None, b"", b"\x00\x01", b"7", b'{"id": 1}')]
        no_path = _event(2, 1, type="moved_to", is_dir=True, path=None)
        events, consumer, _ = _read(mocker, [*others, no_path, _event(1, 1)])

        assert [e.id for e in events] == ["1-1"]
        assert len(consumer.stored) == 7

    def test_event_is_read_when_the_next_one_is_asked_for(self, mocker):
        events, consumer, _ = _read(mocker, [_event(1, 1), _event(2, 1)])

        next(events)
        assert consumer.stored == []
        next(events)
        assert consumer.stored == ["1-1"]
        events.close()
        assert consumer.stored == ["1-1"]
        assert consumer.closed

    def test_skips_events_that_come_again(self, mocker):
        events, consumer, _ = _read(
            mocker,
            [_event(1, s) for s in (3, 4, 5, 4, 5, 6)] + [_event(2, 1)],
        )

        assert [e.id for e in events] == ["1-3", "1-4", "1-5", "1-6", "2-1"]
        assert len(consumer.stored) == 7

    def test_an_event_that_was_held_up_comes_after_the_next_ones(self, mocker):
        events, _, _ = _read(mocker, [_event(1, s) for s in (3, 5, 4, 5, 4, 3)])

        assert [e.id for e in events] == ["1-3", "1-5", "1-4"]

    def test_remembers_the_last_changes_of_a_file(self, mocker):
        mocker.patch.object(file_event_engine, "_REMEMBERED_CHANGES", 2)
        events, _, _ = _read(mocker, [_event(1, s) for s in (3, 4, 6, 3, 5, 5, 4)])

        # Older than those it remembers: rather twice than not at all.
        assert [e.id for e in events] == ["1-3", "1-4", "1-6", "1-3", "1-5", "1-4"]

    def test_remembers_the_files_seen_last(self, mocker):
        mocker.patch.object(file_event_engine, "_REMEMBERED_FILES", 2)
        events, _, _ = _read(
            mocker,
            [
                _event(1, 1),
                _event(2, 1),
                _event(1, 2),
                _event(3, 1),
                _event(1, 2),
                _event(2, 1),
            ],
        )

        assert [e.id for e in events] == ["1-1", "2-1", "1-2", "3-1", "2-1"]

    def test_overflow_comes_once_and_forgets_the_sequences(self, mocker):
        events, _, _ = _read(
            mocker, [_event(1, 5), _overflow("o1"), _event(1, 5), _overflow("o1")]
        )

        got = list(events)

        assert [e.id for e in got] == ["1-5", "o1", "1-5"]
        assert (got[1].path, got[1].is_dir) == ("/Projects/demo/Resources/in", True)

    def test_overflows_whose_copies_alternate_come_once(self, mocker):
        copies = [
            _Message(_overflow(ident), partition=partition)
            for partition in (0, 1)
            for ident in ("o1", "o2")
        ]
        events, _, _ = _read(mocker, copies)

        assert [e.id for e in events] == ["o1", "o2"]

    def test_each_copy_of_an_overflow_forgets_the_sequences_of_its_partition(
        self, mocker
    ):
        def of(partition, *values):
            return [_Message(v, partition=partition, offset=i) for i, v in values]

        events, _, _ = _read(
            mocker,
            [
                *of(0, (0, _event(1, 5)), (1, _overflow("o1"))),
                *of(1, (0, _event(2, 8)), (1, _overflow("o1")), (2, _event(2, 3))),
                *of(0, (2, _event(1, 5)), (3, _event(1, 5))),
            ],
        )

        assert [e.id for e in events] == ["1-5", "o1", "2-8", "2-3", "1-5"]

    def test_a_file_whose_events_change_the_partition(self, mocker):
        events, _, _ = _read(
            mocker,
            [
                _Message(_event(1, 6), partition=1, offset=0),
                _Message(_event(1, 5), partition=0, offset=0),
            ],
        )

        assert [e.id for e in events] == ["1-6", "1-5"]

    def test_a_partition_that_comes_back_is_read_as_a_new_one(self, mocker):
        events, consumer, _ = _read(mocker, [_event(1, 5)])
        next(events)
        consumer.subscribe([], consumer.on_assign)
        consumer._messages.append(_Message(_event(1, 5), offset=0))

        assert [e.id for e in events] == ["1-5"]

    def test_an_overflow_has_the_path_that_the_watch_has_now(self, mocker):
        watches = [
            FileEventWatch.from_response_json({**WATCH, "path": path})
            for path in ("/Resources/two", "/Resources/three")
        ]
        events, _, _ = _read(
            mocker,
            [_overflow("o1"), _overflow("o2"), _overflow("o3")],
            now=mocker.Mock(side_effect=[*watches, _gone(mocker, 110063)]),
        )

        assert [e.path for e in events] == [
            "/Projects/demo/Resources/two",
            "/Projects/demo/Resources/three",
            "/Projects/demo/Resources/three",
        ]

    def test_an_error_while_the_watch_is_read_leaves_the_event_unread(self, mocker):
        events, consumer, _ = _read(
            mocker,
            [_overflow("o1")],
            now=mocker.Mock(
                side_effect=_rest_error(mocker, 403, b'{"errorCode": 110000}')
            ),
        )

        with pytest.raises(RestAPIError):
            next(events)
        assert consumer.stored == []

    def test_waits_for_hopsworks_to_come_back(self, mocker):
        sleep = mocker.patch.object(file_event_engine.time, "sleep")
        watch = FileEventWatch.from_response_json({**WATCH, "path": "/Resources/two"})
        events, _, _ = _read(
            mocker,
            [_overflow("o1")],
            now=mocker.Mock(
                side_effect=[
                    _rest_error(mocker, 503),
                    requests.exceptions.ConnectionError(),
                    _rest_error(mocker, 429),
                    requests.exceptions.ReadTimeout(),
                    watch,
                ]
            ),
        )

        assert [e.path for e in events] == ["/Projects/demo/Resources/two"]
        assert [c.args[0] for c in sleep.call_args_list] == [1, 2, 4, 8]

    def test_does_not_wait_for_hopsworks_for_ever(self, mocker):
        clock = itertools.count(0, 200)
        mocker.patch.object(file_event_engine.time, "sleep")
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: next(clock)
        )
        request = mocker.Mock(side_effect=_rest_error(mocker, 503))

        with pytest.raises(RestAPIError):
            file_event_engine._ask_hopsworks(request)
        assert request.call_count == 4

    @pytest.mark.parametrize(
        ("committed", "first", "missing"),
        [(-1001, 0, False), (-1001, 10, True), (10, 10, False), (9, 10, True)],
    )
    def test_tells_when_kafka_deleted_unread_events(
        self, mocker, committed, first, missing
    ):
        events, consumer, _ = _read(
            mocker, [_event(1, 1)], committed=committed, first=first
        )

        got = list(events)

        assert [e.type for e in got] == ["overflow"] * missing + ["created"]
        assert got[0].path.startswith("/Projects/demo/Resources/in")
        assert consumer.stored == [{0: first}] * missing + ["1-1"]

    def test_tells_a_gap_once_when_no_event_follows(self, mocker):
        events, consumer, _ = _read(mocker, [], first=10)

        assert [e.type for e in events] == ["overflow"]
        assert consumer.stored == [{0: 10}]

        events, _, _ = _read(mocker, [], committed=10, first=10)
        assert list(events) == []

    def test_a_gap_is_not_stored_before_the_caller_had_it(self, mocker):
        events, consumer, _ = _read(mocker, [], first=10)

        next(events)
        events.close()
        assert consumer.stored == []

    def test_tells_when_kafka_deletes_events_before_the_first_is_read(self, mocker):
        events, _, _ = _read(
            mocker, [_Message(_event(1, 1), offset=12)], committed=10, first=10
        )

        assert [e.type for e in events] == ["overflow", "created"]

    def test_tells_when_kafka_overtakes_the_consumer(self, mocker):
        events, consumer, _ = _read(
            mocker, [_event(1, 1), _Message(_event(1, 9), offset=5), _event(1, 10)]
        )
        consumer._messages[2]._offset = 6

        assert [e.type for e in events] == ["created", "overflow", "created", "created"]

    def test_ends_in_a_topic_that_is_busy_with_other_watches(self, mocker):
        clock = mocker.patch.object(file_event_engine.time, "time", return_value=1000)
        others = [
            _Message(_event(i, 1, rules=["other"]), seconds=990 + i) for i in range(50)
        ]
        events, consumer, _ = _read(mocker, others, timeout=20)
        # The others came after it was let in.
        consumer.get_watermark_offsets = lambda partition, timeout: (0, 10)

        assert list(events) == []
        # Up to 1010 they were published before the wait began or soon after, and an event of the watch could follow.
        assert len(consumer.stored) == 32
        assert clock.called

    def test_counts_the_timeout_from_when_kafka_lets_it_read(self, mocker):
        clock = [1000.0]
        mocker.patch.object(
            file_event_engine.time, "time", side_effect=lambda: clock[0]
        )
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: clock[0]
        )
        events, consumer, _ = _read(mocker, [_event(1, 1)], timeout=10)
        poll = consumer.poll
        joining = iter(range(3))

        def slow_poll(timeout):
            clock[0] += 9
            return poll(timeout) if next(joining, None) is None else None

        consumer.poll = slow_poll

        assert [e.id for e in events] == ["1-1"]

    @pytest.mark.parametrize("silence", [100, 200])
    def test_waits_longer_for_what_is_in_the_topic(self, mocker, silence):
        clock = [1000.0]
        for name in ("time", "monotonic"):
            mocker.patch.object(
                file_event_engine.time, name, side_effect=lambda: clock[0]
            )
        events, consumer, _ = _read(mocker, [_event(1, 1), _event(2, 1)], timeout=1)
        poll = consumer.poll
        polls = itertools.count()

        def slow_poll(timeout):
            clock[0] += 10
            if next(polls) > 0 and clock[0] <= 1000 + silence:
                return None
            return poll(timeout)

        consumer.poll = slow_poll

        if silence < file_event_engine._SILENCE_S:
            assert [e.id for e in events] == ["1-1", "2-1"]
        else:
            with pytest.raises(TimeoutError, match="did not return"):
                list(events)
        assert consumer.closed

    def test_a_silent_partition_is_noticed_next_to_a_busy_one(self, mocker):
        clock = [1000.0]
        for name in ("time", "monotonic"):
            mocker.patch.object(
                file_event_engine.time, name, side_effect=lambda: clock[0]
            )
        others = [
            _Message(_event(i, 1, rules=["other"]), partition=1, seconds=1000)
            for i in range(50)
        ]
        events, consumer, _ = _read(mocker, others, timeout=1)
        # Partition 0 has a record that never comes.
        consumer.get_watermark_offsets = lambda partition, timeout: (0, 1)
        poll = consumer.poll

        def slow_poll(timeout):
            clock[0] += 10
            return poll(timeout)

        consumer.poll = slow_poll

        with pytest.raises(TimeoutError, match="did not return"):
            list(events)
        assert len(consumer.stored) == 12

    def test_does_not_wait_for_a_partition_that_another_consumer_got(self, mocker):
        events, consumer, _ = _read(mocker, [_event(1, 1), _event(2, 1)])
        next(events)
        consumer.on_assign(consumer, [])
        consumer._messages.clear()

        assert list(events) == []

    def test_tells_when_kafka_never_lets_it_read(self, mocker):
        clock = itertools.count(1000, 50)
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: next(clock)
        )
        events, consumer, _ = _read(mocker, [], timeout=10)
        consumer.poll = lambda timeout: None

        with pytest.raises(TimeoutError, match="demo_file_events"):
            list(events)
        assert consumer.closed

    def test_skips_events_it_cannot_read(self, mocker):
        broken = [
            _event(1, 1, rules=None),
            _event(1, 1, time=7),
            _event(1, None),
            {k: v for k, v in _event(1, 1).items() if k != "inode"},
        ]
        events, consumer, _ = _read(mocker, [*broken, _event(2, 1)])

        assert [e.id for e in events] == ["2-1"]
        assert len(consumer.stored) == 5

    @pytest.mark.parametrize(
        "code",
        [
            confluent_kafka.KafkaError.UNKNOWN_TOPIC_OR_PART,
            confluent_kafka.KafkaError.NOT_LEADER_FOR_PARTITION,
            confluent_kafka.KafkaError._TRANSPORT,
            confluent_kafka.KafkaError._MAX_POLL_EXCEEDED,
        ],
    )
    def test_reads_on_after_an_error(self, mocker, code):
        events, _, _ = _read(mocker, [_Message(None, _error(code)), _event(1, 1)])

        assert [e.id for e in events] == ["1-1"]

    @pytest.mark.parametrize(
        "error",
        [
            _error(confluent_kafka.KafkaError.TOPIC_AUTHORIZATION_FAILED),
            _error(confluent_kafka.KafkaError.GROUP_AUTHORIZATION_FAILED),
            _error(confluent_kafka.KafkaError._AUTHENTICATION),
            confluent_kafka.KafkaError(
                confluent_kafka.KafkaError._FATAL, "fenced", True
            ),
        ],
    )
    def test_ends_when_kafka_refuses_it(self, mocker, error):
        events, consumer, _ = _read(mocker, [_Message(None, error)])

        with pytest.raises(confluent_kafka.KafkaException):
            list(events)
        assert consumer.closed

    @pytest.mark.parametrize(
        ("now", "exists"),
        [
            (None, True),
            (confluent_kafka.KafkaError.LEADER_NOT_AVAILABLE, True),
            (confluent_kafka.KafkaError.UNKNOWN_TOPIC_OR_PART, False),
        ],
    )
    def test_an_error_that_lasts(self, mocker, now, exists):
        clock = itertools.count(1000, 50)
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: next(clock)
        )
        unknown = _error(confluent_kafka.KafkaError.UNKNOWN_TOPIC_OR_PART)
        events, consumer, _ = _read(mocker, [_Message(None, unknown)], timeout=None)
        # Kafka tells the error once, and has a record only much later.
        silence = [None] * 10
        poll = consumer.poll
        consumer.poll = lambda timeout: (
            poll(timeout) if consumer._messages else silence.pop() if silence else late
        )
        late = _Message(_event(1, 1), offset=0)
        consumer.list_topics = mocker.Mock(
            return_value=SimpleNamespace(
                topics={
                    "demo_file_events": SimpleNamespace(
                        error=None if now is None else _error(now)
                    )
                }
            )
        )

        if exists:
            assert next(events).id == "1-1"
        else:
            with pytest.raises(confluent_kafka.KafkaException, match="UNKNOWN_TOPIC"):
                next(events)
        assert consumer.list_topics.called

    @pytest.mark.parametrize(
        ("timeout", "code", "waits"),
        [
            (None, confluent_kafka.KafkaError._TIMED_OUT, True),
            (None, confluent_kafka.KafkaError.UNKNOWN_TOPIC_OR_PART, False),
            (None, confluent_kafka.KafkaError._UNKNOWN_PARTITION, False),
            (0, confluent_kafka.KafkaError._TIMED_OUT, False),
        ],
    )
    def test_waits_for_kafka_as_long_as_the_caller_does(
        self, mocker, timeout, code, waits
    ):
        clock = itertools.count(0, 50)
        mocker.patch.object(file_event_engine.time, "sleep")
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: next(clock)
        )
        events, consumer, _ = _read(mocker, [_event(1, 1)], timeout=timeout)
        answer = consumer.committed([SimpleNamespace(partition=0)], 1)
        consumer.committed = mocker.Mock(
            side_effect=[*[confluent_kafka.KafkaException(_error(code))] * 9, answer]
        )

        if waits:
            assert next(events).id == "1-1"
        else:
            with pytest.raises(confluent_kafka.KafkaException):
                next(events)
            assert consumer.committed.call_count < 9

    def test_a_topic_that_a_starting_broker_misses_for_a_moment(self, mocker):
        clock = itertools.count(0, 50)
        mocker.patch.object(file_event_engine.time, "sleep")
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: next(clock)
        )
        events, consumer, _ = _read(mocker, [_event(1, 1)], timeout=None)
        answer = consumer.committed([SimpleNamespace(partition=0)], 1)
        away = confluent_kafka.KafkaException(
            _error(confluent_kafka.KafkaError._TIMED_OUT)
        )
        missing = confluent_kafka.KafkaException(
            _error(confluent_kafka.KafkaError.UNKNOWN_TOPIC_OR_PART)
        )
        consumer.committed = mocker.Mock(
            side_effect=[away, away, away, missing, away, missing, missing, answer]
        )

        assert next(events).id == "1-1"

    @pytest.mark.parametrize("again", [True, False])
    def test_a_topic_is_missing_when_kafka_says_so_twice(self, mocker, again):
        clock = itertools.count(1000, 50)
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: next(clock)
        )
        away = _error(confluent_kafka.KafkaError._TRANSPORT)
        missing = _error(confluent_kafka.KafkaError.UNKNOWN_TOPIC_OR_PART)
        events, consumer, _ = _read(mocker, [_Message(None, away)], timeout=None)
        silence = [None] * 20
        poll = consumer.poll
        consumer.poll = lambda timeout: (
            poll(timeout) if consumer._messages else silence.pop() if silence else late
        )
        late = _Message(_event(1, 1), offset=0)
        consumer.list_topics = mocker.Mock(
            side_effect=[
                SimpleNamespace(topics={"demo_file_events": SimpleNamespace(error=e)})
                for e in (missing, missing if again else None)
            ]
        )

        if again:
            with pytest.raises(confluent_kafka.KafkaException, match="UNKNOWN_TOPIC"):
                next(events)
        else:
            assert next(events).id == "1-1"
        assert consumer.list_topics.call_count == 2

    @pytest.mark.parametrize("busy", [True, False])
    def test_ends_when_the_watch_is_deleted(self, mocker, busy):
        clock = [1000.0]
        mocker.patch.object(
            file_event_engine.time, "time", side_effect=lambda: clock[0]
        )
        watch = FileEventWatch.from_response_json(WATCH)
        now = mocker.Mock(
            side_effect=[
                watch,
                _rest_error(mocker, 503, b"{}"),
                requests.exceptions.ConnectionError(),
                _gone(mocker, 110063),
            ]
        )
        events, consumer, _ = _read(
            mocker, [_event(1, 1)], suffix=None, timeout=None, now=now
        )
        poll = consumer.poll
        numbers = itertools.count(2)

        def slow_poll(timeout):
            clock[0] += 200
            message = poll(timeout)
            if message is None and busy:
                n = next(numbers)
                # The last event of the watch, published before it was deleted.
                watches = ["pdfs"] if n == 9 else ["other"]
                return _Message(
                    _event(n, 1, rules=watches), offset=n - 1, seconds=clock[0]
                )
            return message

        consumer.poll = slow_poll

        got = []
        with pytest.raises(RestAPIError) as e:
            for event in events:
                got.append(event.id)
        assert e.value.error_code == 110063
        assert got == (["1-1", "9-1"] if busy else ["1-1"])
        assert now.call_count == 4
        assert consumer.closed

    def test_asks_again_what_there_is_to_read(self, mocker):
        mocker.patch.object(file_event_engine.time, "sleep")
        events, consumer, _ = _read(mocker, [_event(1, 1)], committed=3, first=3)
        committed, offsets = consumer.committed, consumer.get_watermark_offsets
        away = confluent_kafka.KafkaException(
            _error(confluent_kafka.KafkaError._TRANSPORT)
        )
        in_answer = [
            SimpleNamespace(
                partition=0,
                offset=-1001,
                error=_error(confluent_kafka.KafkaError.COORDINATOR_LOAD_IN_PROGRESS),
            )
        ]
        consumer.committed = mocker.Mock(
            side_effect=[
                away,
                in_answer,
                *[committed([SimpleNamespace(partition=0)], 1)] * 2,
            ]
        )
        consumer.get_watermark_offsets = mocker.Mock(
            side_effect=[away, offsets(SimpleNamespace(partition=0), 1)]
        )

        # Without the offset that the group has read up to, it would tell a gap here.
        assert [e.type for e in events] == ["created"]

    def test_partition_lost_to_another_consumer(self, mocker):
        events, consumer, _ = _read(mocker, [_event(1, 1), _event(2, 1)])
        consumer.store_offsets = mocker.Mock(side_effect=confluent_kafka.KafkaException)

        assert [e.id for e in events] == ["1-1", "2-1"]


class TestMovedDirectory:
    TREE = [
        ("/Projects/demo/Resources/in/new/b.pdf", False, False),
        ("/Projects/demo/Resources/in/new/c.txt", False, False),
        ("/Projects/demo/Resources/in/new/open.pdf", False, True),
        ("/Projects/demo/Resources/in/new/sub.pdf", True, False),
    ]

    def _moved(self, **kwargs):
        return _event(
            9,
            4,
            "/Projects/demo/Resources/in/new",
            type="moved_to",
            is_dir=True,
            old_path="/Projects/demo/Resources/old",
            **kwargs,
        )

    def test_brings_the_files_with_the_suffix(self, mocker):
        events, consumer, walk = _read(mocker, [self._moved()], tree=self.TREE)

        got = list(events)

        assert [(e.type, e.path, e.old_path) for e in got] == [
            (
                "moved_to",
                "/Projects/demo/Resources/in/new/b.pdf",
                "/Projects/demo/Resources/old/b.pdf",
            )
        ]
        assert walk.paths == ["/Projects/demo/Resources/in/new"]
        assert consumer.stored == ["9-4"]

    def test_without_a_suffix_comes_itself_too(self, mocker):
        events, _, _ = _read(mocker, [self._moved()], suffix=None, tree=self.TREE)

        assert [(e.path.rsplit("/", 1)[1], e.is_dir) for e in events] == [
            ("new", True),
            ("b.pdf", False),
            ("c.txt", False),
            ("sub.pdf", True),
        ]

    def test_that_holds_the_directory_of_the_watch(self, mocker):
        moved = {**self._moved(), "path": "/Projects/demo/Resources"}
        events, _, walk = _read(mocker, [moved], suffix=None, tree=self.TREE[:1])

        assert [e.path for e in events] == [self.TREE[0][0]]
        assert walk.paths == ["/Projects/demo/Resources/in"]

    @pytest.mark.parametrize("suffix", [".pdf", None])
    @pytest.mark.parametrize("path", ["before/new", "in2", "i"])
    def test_that_the_watch_does_not_cover_anymore(self, mocker, suffix, path):
        moved = {**self._moved(), "path": f"/Projects/demo/Resources/{path}"}
        events, _, walk = _read(mocker, [moved], suffix=suffix, tree=self.TREE)

        assert [e.path for e in events] == [moved["path"]] * (suffix is None)
        assert walk.paths == []

    def test_that_is_the_directory_of_the_watch(self, mocker):
        moved = {**self._moved(), "path": "/Projects/demo/Resources/in"}
        events, _, walk = _read(mocker, [moved], tree=self.TREE)

        assert [e.path for e in events] == [self.TREE[0][0]]
        assert walk.paths == ["/Projects/demo/Resources/in"]

    def test_after_the_watch_got_another_directory(self, mocker):
        moved = {**self._moved(), "path": "/Projects/demo/Resources/other"}
        now = FileEventWatch.from_response_json(
            {**WATCH, "path": "/Resources/other/deep", "suffix": ".txt"}
        )
        tree = [
            ("/Projects/demo/Resources/other/deep/a.txt", False, False),
            ("/Projects/demo/Resources/other/deep/b.pdf", False, False),
        ]
        events, _, walk = _read(mocker, [moved], tree=tree, now=lambda: now)

        assert [e.path for e in events] == [tree[0][0]]
        assert walk.paths == ["/Projects/demo/Resources/other/deep"]

    def test_that_left_comes_as_it_is(self, mocker):
        left = {**self._moved(), "type": "moved_from"}
        events, _, walk = _read(mocker, [left], tree=self.TREE)

        assert [(e.type, e.is_dir) for e in events] == [("moved_from", True)]
        assert walk.paths == []


class TestWatches:
    @pytest.fixture
    def client(self, mocker):
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        client._project_id = 119
        client._project_name = "demo"
        client._send_request.return_value = WATCH
        return client

    def test_create(self, client):
        watch = DatasetApi().create_event_watch(
            "pdfs", "Resources/in", events=("created",), suffix=".pdf"
        )

        assert watch.path == "Resources/in"
        assert watch.topic == "demo_file_events"
        assert watch.events == ["created", "moved_to"]
        (method, path), kwargs = client._send_request.call_args
        assert (method, path) == ("POST", ["project", 119, "fsevents", "rules"])
        assert json.loads(kwargs["data"]) == {
            "name": "pdfs",
            "path": "Resources/in",
            "events": ["created"],
            "suffix": ".pdf",
        }

    def test_update_get_and_delete_name_the_watch(self, client):
        api = DatasetApi()
        api.update_event_watch("pdfs", "Resources/in")
        assert json.loads(client._send_request.call_args[1]["data"])["events"] is None
        api.get_event_watch("pdfs")
        api.delete_event_watch("pdfs")

        assert [
            (c[0][0], c[0][1][-1]) for c in client._send_request.call_args_list
        ] == [("PUT", "pdfs"), ("GET", "pdfs"), ("DELETE", "pdfs")]

    def test_list(self, client):
        client._send_request.return_value = {"count": 1, "items": [WATCH]}
        assert [w.name for w in DatasetApi().get_event_watches()] == ["pdfs"]
        client._send_request.return_value = {"count": 0}
        assert DatasetApi().get_event_watches() == []

    @pytest.mark.parametrize(
        ("group", "expected"),
        [(None, "demo__fsevents__pdfs"), ("a", "demo__fsevents__pdfs.a")],
    )
    def test_reading_has_a_group_per_watch(self, mocker, client, group, expected):
        mocker.patch(
            "hopsworks_common.core.kafka_api.KafkaApi.get_default_config",
            return_value={"group.id": "my-group-id", "bootstrap.servers": "b:9092"},
        )
        engine = mocker.patch.object(file_event_engine, "_FileEventEngine")

        DatasetApi().read_events("pdfs", group=group, timeout=3)

        watch, project, config, _, get_watch = engine.call_args[0]
        assert (watch.name, project) == ("pdfs", "demo")
        assert get_watch() == watch
        assert config == {"group.id": expected, "bootstrap.servers": "b:9092"}
        engine.return_value._events.assert_called_once_with(3)

    @pytest.mark.parametrize(
        "other", [{"_project_id": 120}, {"_host": "another.cluster"}, {"_port": 8443}]
    )
    def test_reading_ends_with_a_login_to_another_project(self, mocker, client, other):
        mocker.patch.object(DatasetApi, "_get_kafka_config", return_value={})
        walked, closed = [], []

        def events(timeout):
            try:
                yield "directory"
                walked.append(1)
                yield "file"
            finally:
                closed.append(1)

        engine = mocker.patch.object(file_event_engine, "_FileEventEngine")
        engine.return_value._events = events

        assert list(DatasetApi().read_events("pdfs")) == ["directory", "file"]
        assert (walked, closed) == ([1], [1])

        events = DatasetApi().read_events("pdfs")
        assert next(events) == "directory"
        client.configure_mock(**other)
        with pytest.raises(RuntimeError, match="demo"):
            next(events)
        assert (walked, closed) == ([1], [1, 1])

    def test_reading_ends_with_a_login_while_it_waits(self, mocker, client):
        mocker.patch.object(DatasetApi, "_get_kafka_config", return_value={})

        def events(timeout):
            client._project_id = 120
            yield "listed in the other project"

        engine = mocker.patch.object(file_event_engine, "_FileEventEngine")
        engine.return_value._events = events

        with pytest.raises(RuntimeError, match="demo"):
            next(DatasetApi().read_events("pdfs"))

    @pytest.mark.parametrize("external", [True, False])
    def test_reading_outside_the_cluster_gets_the_certificates_first(
        self, mocker, client, external
    ):
        client._is_external.return_value = external
        mocker.patch(
            "hopsworks_common.core.kafka_api.KafkaApi.get_default_config",
            side_effect=lambda: {"there": client._ensure_pem_files.called},
        )
        engine = mocker.patch.object(file_event_engine, "_FileEventEngine")

        DatasetApi().read_events("pdfs")

        assert engine.call_args[0][2]["there"] is external


class TestWalk:
    @staticmethod
    def _api(mocker, files, change=lambda request: None):
        """Lists the files with these ids, which `change` can edit after each request."""
        requests = itertools.count()

        def list_entries(path, offset, limit, timeout):
            page = [
                Inode({"id": i, "path": f"/d/{i}"})
                for i in sorted(files)[offset : offset + limit]
            ]
            change(next(requests))
            return page

        api = DatasetApi()
        return api, mocker.patch.object(api, "_list_entries", side_effect=list_entries)

    def test_lists_a_directory_before_it_hands_it_out(self, mocker):
        pages = {
            ("/d", 0): [Inode({"id": i, "path": f"/d/{i}"}) for i in range(1000)],
            ("/d", 900): [
                *(Inode({"id": i, "path": f"/d/{i}"}) for i in range(900, 1000)),
                Inode({"id": 1000, "path": "/d/sub", "dir": True}),
            ],
            ("/d/sub", 0): [Inode({"id": 1001, "path": "/d/sub/x"})],
        }
        api = DatasetApi()
        listing = mocker.patch.object(
            api, "_list_entries", side_effect=lambda p, offset, **_: pages[p, offset]
        )

        walk = api._walk("/d", lambda: None)
        next(walk)
        assert listing.call_count == 2
        rest = [i.path for i in walk]
        assert len(rest) == 1001
        assert rest[-3:] == ["/d/999", "/d/sub", "/d/sub/x"]

    @pytest.mark.parametrize("count", [0, 1, 999, 1000, 1001, 1999, 2000, 3500])
    def test_lists_every_entry_once(self, mocker, count):
        api, _ = self._api(mocker, set(range(count)))

        assert [i._id for i in api._walk("/d", lambda: None)] == list(range(count))

    @pytest.mark.parametrize(
        "deleted",
        [
            {0: [0]},
            {0: [999]},
            {0: range(1000)},
            # What is left moves to the first page, twice.
            {1: range(1000), 3: [1000]},
            {n: range(300 * n, 300 * n + 300) for n in range(8)},
        ],
    )
    def test_files_deleted_meanwhile_hide_no_other(self, mocker, deleted):
        files = set(range(2501))
        api, _ = self._api(
            mocker, files, lambda n: files.difference_update(deleted.get(n, ()))
        )

        found = [i._id for i in api._walk("/d", lambda: None)]

        assert len(found) == len(set(found))
        assert files <= set(found)

    def test_a_directory_that_never_stops_changing(self, mocker):
        files = set(range(3000))

        def change(n):
            files.discard(min(files))
            files.add(3000 + n)

        api, listing = self._api(mocker, files, change)

        assert set(range(500, 3000)) <= {i._id for i in api._walk("/d", lambda: None)}
        assert listing.call_count < 10

    def test_directory_that_is_gone(self, mocker):
        api = DatasetApi()
        listing = mocker.patch.object(
            api, "_list_entries", side_effect=_gone(mocker, 110018)
        )

        assert list(api._walk("/d", lambda: None)) == []
        # Or a server that does not answer stops the program without a word.
        assert listing.call_args.kwargs["timeout"] == file_event_engine._ANSWER_S

    def test_another_refusal_does_not_say_gone(self, mocker):
        api = DatasetApi()
        mocker.patch.object(api, "_list_entries", side_effect=_gone(mocker, 110001))

        with pytest.raises(RestAPIError):
            list(api._walk("/d", lambda: None))

    def test_waits_for_hopsworks_to_come_back(self, mocker):
        mocker.patch.object(file_event_engine.time, "sleep")
        api = DatasetApi()
        mocker.patch.object(
            api,
            "_list_entries",
            side_effect=[
                _rest_error(mocker, 502),
                [Inode({"id": 1, "path": "/d/a"})],
            ],
        )

        assert [i.path for i in api._walk("/d", lambda: None)] == ["/d/a"]

    @pytest.mark.parametrize("body", [b"<html>Not Found</html>", b"{}"])
    def test_a_404_of_the_server_that_starts_hopsworks_does_not_say_gone(
        self, mocker, body
    ):
        mocker.patch.object(file_event_engine.time, "sleep")
        api = DatasetApi()
        mocker.patch.object(
            api,
            "_list_entries",
            side_effect=[
                _rest_error(mocker, 404, body),
                [Inode({"id": 1, "path": "/d/a"})],
            ],
        )

        assert [i.path for i in api._walk("/d", lambda: None)] == ["/d/a"]

    @pytest.mark.parametrize("gone", [True, False])
    def test_an_answer_of_another_project_is_not_used(self, mocker, gone):
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        client._project_id = 119
        api = DatasetApi()

        def list_entries(path, **_):
            client._project_id = 120
            if gone:
                raise _gone(mocker, 110018)
            return [Inode({"id": 1, "path": "/d/a"})]

        mocker.patch.object(api, "_list_entries", side_effect=list_entries)

        with pytest.raises(RuntimeError, match="another project"):
            list(api._walk("/d", api._login_check()))


class _Broker:
    """A consumer of partitions with records at the offsets from `first`, for assign. A record can be missing."""

    def __init__(self, partitions, first=0):
        self._partitions = partitions
        self._first = first
        self._assigned = None
        self.closed = False
        self.starts = []

    def assign(self, starts):
        (self._assigned,) = starts
        self.starts.append((self._assigned.partition, self._assigned.offset))

    def poll(self, timeout):
        partition = self._assigned.partition
        offset = max(self._assigned.offset, self._first)
        records = self._partitions[partition]
        while (
            offset - self._first < len(records)
            and records[offset - self._first] is None
        ):
            offset += 1
        if offset - self._first >= len(records):
            return _Message(
                None,
                _error(confluent_kafka.KafkaError._PARTITION_EOF),
            )
        self._assigned.offset = offset + 1
        return _Message(
            records[offset - self._first],
            offset=offset,
            partition=partition,
        )

    def close(self):
        self.closed = True


class TestCallbackEvents:
    @pytest.fixture
    def run(self, mocker, monkeypatch):
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        client._project_id = 119
        client._project_name = "demo"
        # The watch can have changed since.
        client._send_request.side_effect = AssertionError
        mocker.patch(
            "hopsworks_common.core.kafka_api.KafkaApi.get_default_config",
            return_value={"group.id": "my-group-id"},
        )

        def run(ranges, partitions, **kwargs):
            batch = {
                "callback": "index",
                "rule": "pdfs",
                "path": "Resources/in",
                "suffix": ".pdf",
                "topic": "demo_file_events",
                "ranges": ranges,
                "next": [],
            }
            monkeypatch.setenv("HOPS_FILE_EVENTS", json.dumps(batch))
            broker = _Broker(partitions, **kwargs)
            self.consumer = mocker.patch.object(
                confluent_kafka, "Consumer", return_value=broker
            )
            events = [(e.id or e.type) for e in DatasetApi().get_callback_events()]
            assert broker.closed
            self.starts = broker.starts
            return events

        return run

    def test_are_those_of_the_ranges(self, run):
        partitions = [
            [
                _event(1, i, **({"rules": ["other"]} if i == 4 else {}))
                for i in range(9)
            ],
            [_event(2, 0), _event(2, 1)],
        ]

        got = run([[0, 1, 2], [0, 3, 6], [1, 1, 2]], partitions)

        assert got == ["1-1", "1-3", "1-5", "2-1"]
        assert self.starts == [(0, 1), (1, 1)]
        config = self.consumer.call_args.args[0]
        assert config["enable.auto.commit"] is False

    def test_are_the_same_when_it_runs_again(self, run):
        partitions = [[_event(1, 0), _event(1, 0), _event(1, 1)]]

        assert run([[0, 0, 3]], partitions) == ["1-0", "1-1"]
        assert run([[0, 0, 3]], partitions) == ["1-0", "1-1"]

    def test_tell_what_kafka_does_not_have(self, run):
        partitions = [[_event(1, 7), _event(1, 8)], [_event(2, 7)]]

        assert run([[0, 2, 7], [0, 7, 8], [1, 3, 5]], partitions, first=7) == [
            "overflow",
            "1-7",
        ]

    @pytest.mark.parametrize("missing", [1, 2, 3])
    def test_tell_when_kafka_deletes_them_meanwhile(self, run, missing):
        records = [_event(1, i) for i in range(4)]
        records[missing] = None

        got = run([[0, 0, 2], [0, 2, 4]], [records])

        expected = [f"1-{i}" for i in range(4)]
        expected[missing] = "overflow"
        assert got == expected

    def test_start_the_sequences_again_at_each_gap(self, run):
        # RonDB lost the last changes in both gaps, and then gave the file sequences that it had before.
        records = [_event(1, 5), None, _event(1, 3), None, _event(1, 2)]

        assert run([[0, 0, 5]], [records]) == ["1-5", "overflow", "1-3", "1-2"]

    def test_ignore_what_is_missing_between_the_ranges(self, run):
        records = [_event(1, i) for i in range(5)]
        records[1] = records[2] = None

        assert run([[0, 0, 1], [0, 3, 4]], [records]) == ["1-0", "1-3"]

    def test_tell_when_the_partition_ends_before_them(self, run):
        assert run([[0, 0, 9]], [[_event(1, 0)]]) == ["1-0", "overflow"]

    def test_ask_kafka_for_ranges_that_are_far_apart(self, run):
        records = [_event(1, i) for i in range(3000)]

        got = run([[0, 2999, 3000], [0, 0, 1], [0, 1001, 1002]], [records])

        assert got == ["1-0", "1-1001", "1-2999"]
        assert self.starts == [(0, 0), (0, 2999)]

    def test_a_directory_brings_the_files_that_match_the_watch(self, run, mocker):
        mocker.patch.object(
            DatasetApi,
            "_walk",
            return_value=[
                SimpleNamespace(
                    path=f"/Projects/demo/Resources/in/new/{name}",
                    dir=False,
                    under_construction=False,
                    _size=5,
                )
                for name in ("a.pdf", "b.txt")
            ],
        )
        moved = _event(
            1, 0, "/Projects/demo/Resources/in/new", type="moved_to", is_dir=True
        )

        assert run([[0, 0, 1]], [[moved]]) == ["moved_to"]

    def test_read_on_after_an_error(self, run, mocker):
        poll = _Broker.poll
        errors = [_error(confluent_kafka.KafkaError.NOT_LEADER_FOR_PARTITION)]
        mocker.patch.object(
            _Broker,
            "poll",
            lambda self, timeout: (
                _Message(None, errors.pop()) if errors else poll(self, timeout)
            ),
        )

        assert run([[0, 0, 1]], [[_event(1, 0)]]) == ["1-0"]
        assert errors == []

    def test_end_when_kafka_refuses_them(self, run, mocker):
        refusal = _error(confluent_kafka.KafkaError.TOPIC_AUTHORIZATION_FAILED)
        mocker.patch.object(_Broker, "poll", return_value=_Message(None, refusal))

        with pytest.raises(confluent_kafka.KafkaException):
            run([[0, 0, 1]], [[_event(1, 0)]])

    def test_silence_is_an_error(self, run, mocker):
        mocker.patch.object(_Broker, "poll", return_value=None)
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=range(0, 1000, 50)
        )
        with pytest.raises(TimeoutError, match="demo_file_events"):
            run([[0, 0, 1]], [[_event(1, 0)]])

    def test_only_in_a_run_of_a_callback(self, monkeypatch):
        monkeypatch.delenv("HOPS_FILE_EVENTS", raising=False)
        with pytest.raises(ValueError, match="not started by a file event callback"):
            DatasetApi().get_callback_events()


class TestCallbacks:
    CALLBACK = {
        "name": "index",
        "rule": "pdfs",
        "job": "index_files",
        "maxEvents": 10,
        "maxActiveRuns": 2,
        "creator": "alice000",
        "created": 1735550000000,
        "executionId": 7,
        "failures": 3,
        "error": "no quota",
    }

    @pytest.fixture
    def client(self, mocker):
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        client._project_id = 119
        client._send_request.return_value = self.CALLBACK
        return client

    def test_create_and_update(self, client):
        api = DatasetApi()
        watch = FileEventWatch.from_response_json(WATCH)
        job = SimpleNamespace(name="index_files")

        callback = api.create_event_callback("index", watch, job)
        api.update_event_callback("index", "pdfs", "index_files", 10, 2)

        assert callback == file_event.FileEventCallback(
            "index", "pdfs", "index_files", 10, 2, "alice000", 7, 3, "no quota"
        )
        create, update = client._send_request.call_args_list
        base = ["project", 119, "fsevents", "callbacks"]
        assert create.args == ("POST", base)
        assert json.loads(create.kwargs["data"]) == {
            "name": "index",
            "rule": "pdfs",
            "job": "index_files",
            "maxEvents": None,
            "maxActiveRuns": None,
            "receiver": None,
            "severity": None,
        }
        assert update.args == ("PUT", [*base, "index"])
        assert json.loads(update.kwargs["data"])["maxEvents"] == 10

    @pytest.mark.parametrize(
        ("receiver", "expected"),
        [
            ("team", "demo__team"),
            ("demo__team", "demo__team"),
            ("global-receiver__slack", "global-receiver__slack"),
        ],
    )
    def test_an_alert(self, client, receiver, expected):
        client._project_name = "demo"
        client._send_request.return_value = {
            "name": "tell",
            "rule": "pdfs",
            "receiver": expected,
            "severity": "WARNING",
            "failures": 0,
        }

        callback = DatasetApi().create_event_callback(
            "tell", "pdfs", receiver=receiver, severity="warning"
        )

        sent = json.loads(client._send_request.call_args.kwargs["data"])
        assert (sent["receiver"], sent["severity"]) == (expected, "WARNING")
        assert sent["job"] is sent["maxEvents"] is sent["maxActiveRuns"] is None
        assert (callback.receiver, callback.severity) == (expected, "warning")
        assert callback.job is callback.max_events is callback.max_active_runs is None

    def test_get_and_delete(self, client):
        api = DatasetApi()
        assert api.get_event_callback("index").failures == 3
        api.delete_event_callback("index")
        client._send_request.return_value = {"count": 1, "items": [self.CALLBACK]}
        assert [c.name for c in api.get_event_callbacks()] == ["index"]
        client._send_request.return_value = {"count": 0}
        assert api.get_event_callbacks() == []

        assert [c.args[0] for c in client._send_request.call_args_list] == [
            "GET",
            "DELETE",
            "GET",
            "GET",
        ]
