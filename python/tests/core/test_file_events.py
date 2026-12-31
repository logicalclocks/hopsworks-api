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
from hopsworks_common import file_event
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import file_event_engine
from hopsworks_common.core.dataset_api import DatasetApi
from hopsworks_common.core.file_event_engine import _FileEventEngine
from hopsworks_common.core.inode import Inode
from hopsworks_common.file_event import FileEventRule


RULE = {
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
            SimpleNamespace(partition=p.partition, offset=self._committed)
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

    def store_offsets(self, message):
        value = message._value
        self.stored.append(value["id"] if isinstance(value, dict) else value)

    def close(self):
        self.closed = True


def _watch(mocker, messages, suffix=".pdf", tree=(), timeout=0, now=None, **consumer):
    fake = _Consumer(
        [m if isinstance(m, _Message) else _Message(m) for m in messages], **consumer
    )
    mocker.patch.object(confluent_kafka, "Consumer", return_value=fake)
    rule = FileEventRule.from_response_json({**RULE, "suffix": suffix})

    def walk(path):
        walk.paths.append(path)
        return [
            Inode({"path": p, "dir": d, "size": 1, "under_construction": u})
            for p, d, u in tree
        ]

    walk.paths = []
    engine = _FileEventEngine(
        rule, "demo", {"group.id": "g"}, walk, now or (lambda: rule)
    )
    return engine._events(timeout=timeout), fake, walk


def _rest_error(mocker, status):
    response = mocker.Mock(status_code=status, reason="", content=b"{}")
    response.json.return_value = {"errorCode": 110008}
    return RestAPIError("url", response)


class TestWatch:
    def test_yields_events_of_the_rule(self, mocker):
        events, consumer, _ = _watch(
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
        events, consumer, _ = _watch(mocker, [*others, _event(1, 1)])

        assert [e.id for e in events] == ["1-1"]
        assert len(consumer.stored) == 6

    def test_event_is_read_when_the_next_one_is_asked_for(self, mocker):
        events, consumer, _ = _watch(mocker, [_event(1, 1), _event(2, 1)])

        next(events)
        assert consumer.stored == []
        next(events)
        assert consumer.stored == ["1-1"]
        events.close()
        assert consumer.stored == ["1-1"]
        assert consumer.closed

    def test_skips_events_that_come_again(self, mocker):
        events, consumer, _ = _watch(
            mocker,
            [_event(1, s) for s in (3, 4, 5, 4, 5, 6)] + [_event(2, 1)],
        )

        assert [e.id for e in events] == ["1-3", "1-4", "1-5", "1-6", "2-1"]
        assert len(consumer.stored) == 7

    def test_remembers_the_files_seen_last(self, mocker):
        mocker.patch.object(file_event_engine, "_REMEMBERED_FILES", 2)
        events, _, _ = _watch(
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
        events, _, _ = _watch(
            mocker, [_event(1, 5), _overflow("o1"), _event(1, 5), _overflow("o1")]
        )

        got = list(events)

        assert [e.id for e in got] == ["1-5", "o1", "1-5"]
        assert (got[1].path, got[1].is_dir) == ("/Projects/demo/Resources/in", True)

    def test_each_copy_of_an_overflow_forgets_the_sequences_of_its_partition(
        self, mocker
    ):
        def of(partition, *values):
            return [_Message(v, partition=partition, offset=i) for i, v in values]

        events, _, _ = _watch(
            mocker,
            [
                *of(0, (0, _event(1, 5)), (1, _overflow("o1"))),
                *of(1, (0, _event(2, 8)), (1, _overflow("o1")), (2, _event(2, 3))),
                *of(0, (2, _event(1, 5)), (3, _event(1, 4))),
            ],
        )

        assert [e.id for e in events] == ["1-5", "o1", "2-8", "2-3", "1-5"]

    def test_a_file_whose_events_change_the_partition(self, mocker):
        events, _, _ = _watch(
            mocker,
            [
                _Message(_event(1, 6), partition=1, offset=0),
                _Message(_event(1, 5), partition=0, offset=0),
            ],
        )

        assert [e.id for e in events] == ["1-6", "1-5"]

    def test_a_partition_that_comes_back_is_read_as_a_new_one(self, mocker):
        events, consumer, _ = _watch(mocker, [_event(1, 5)])
        next(events)
        consumer.subscribe([], consumer.on_assign)
        consumer._messages.append(_Message(_event(1, 5), offset=0))

        assert [e.id for e in events] == ["1-5"]

    def test_an_overflow_has_the_path_that_the_rule_has_now(self, mocker):
        rules = [
            FileEventRule.from_response_json({**RULE, "path": path})
            for path in ("/Resources/two", "/Resources/three")
        ]
        events, _, _ = _watch(
            mocker,
            [_overflow("o1"), _overflow("o2"), _overflow("o3")],
            now=mocker.Mock(side_effect=[*rules, _rest_error(mocker, 404)]),
        )

        assert [e.path for e in events] == [
            "/Projects/demo/Resources/two",
            "/Projects/demo/Resources/three",
            "/Projects/demo/Resources/three",
        ]

    def test_an_error_while_the_rule_is_read_leaves_the_event_unread(self, mocker):
        events, consumer, _ = _watch(
            mocker,
            [_overflow("o1")],
            now=mocker.Mock(side_effect=_rest_error(mocker, 500)),
        )

        with pytest.raises(RestAPIError):
            next(events)
        assert consumer.stored == []

    @pytest.mark.parametrize(
        ("committed", "first", "missing"),
        [(-1001, 0, False), (-1001, 10, True), (10, 10, False), (9, 10, True)],
    )
    def test_tells_when_kafka_deleted_unread_events(
        self, mocker, committed, first, missing
    ):
        events, consumer, _ = _watch(
            mocker, [_event(1, 1)], committed=committed, first=first
        )

        got = list(events)

        assert [e.type for e in got] == ["overflow"] * missing + ["created"]
        assert got[0].path.startswith("/Projects/demo/Resources/in")
        assert consumer.stored == ["1-1"]

    def test_tells_when_kafka_deletes_events_before_the_first_is_read(self, mocker):
        events, _, _ = _watch(
            mocker, [_Message(_event(1, 1), offset=12)], committed=10, first=10
        )

        assert [e.type for e in events] == ["overflow", "created"]

    def test_tells_when_kafka_overtakes_the_consumer(self, mocker):
        events, consumer, _ = _watch(
            mocker, [_event(1, 1), _Message(_event(1, 9), offset=5), _event(1, 10)]
        )
        consumer._messages[2]._offset = 6

        assert [e.type for e in events] == ["created", "overflow", "created", "created"]

    def test_ends_in_a_topic_that_is_busy_with_other_rules(self, mocker):
        clock = mocker.patch.object(file_event_engine.time, "time", return_value=1000)
        others = [
            _Message(_event(i, 1, rules=["other"]), seconds=990 + i) for i in range(50)
        ]
        events, consumer, _ = _watch(mocker, others, timeout=20)
        # The others came after it was let in.
        consumer.get_watermark_offsets = lambda partition, timeout: (0, 10)

        assert list(events) == []
        # Up to 1010 they were published before the wait began or soon after, and one of the rule could follow.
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
        events, consumer, _ = _watch(mocker, [_event(1, 1)], timeout=10)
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
        events, consumer, _ = _watch(mocker, [_event(1, 1), _event(2, 1)], timeout=1)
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
        events, consumer, _ = _watch(mocker, others, timeout=1)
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
        events, consumer, _ = _watch(mocker, [_event(1, 1), _event(2, 1)])
        next(events)
        consumer.on_assign(consumer, [])
        consumer._messages.clear()

        assert list(events) == []

    def test_tells_when_kafka_never_lets_it_read(self, mocker):
        clock = itertools.count(1000, 50)
        mocker.patch.object(
            file_event_engine.time, "monotonic", side_effect=lambda: next(clock)
        )
        events, consumer, _ = _watch(mocker, [], timeout=10)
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
        events, consumer, _ = _watch(mocker, [*broken, _event(2, 1)])

        assert [e.id for e in events] == ["2-1"]
        assert len(consumer.stored) == 5

    def test_errors(self, mocker):
        def error(code, retriable):
            return mocker.Mock(retriable=lambda: retriable, code=lambda: code)

        events, _, _ = _watch(
            mocker, [_Message(None, error(1, True)), _event(1, 1)], timeout=0.05
        )
        assert [e.id for e in events] == ["1-1"]

        events, consumer, _ = _watch(mocker, [_Message(None, error(2, False))])
        with pytest.raises(confluent_kafka.KafkaException):
            list(events)
        assert consumer.closed

    def test_partition_lost_to_another_consumer(self, mocker):
        events, consumer, _ = _watch(mocker, [_event(1, 1), _event(2, 1)])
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
        events, consumer, walk = _watch(mocker, [self._moved()], tree=self.TREE)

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
        events, _, _ = _watch(mocker, [self._moved()], suffix=None, tree=self.TREE)

        assert [(e.path.rsplit("/", 1)[1], e.is_dir) for e in events] == [
            ("new", True),
            ("b.pdf", False),
            ("c.txt", False),
            ("sub.pdf", True),
        ]

    def test_that_holds_the_directory_of_the_rule(self, mocker):
        moved = {**self._moved(), "path": "/Projects/demo/Resources"}
        events, _, walk = _watch(mocker, [moved], suffix=None, tree=self.TREE[:1])

        assert [e.path for e in events] == [self.TREE[0][0]]
        assert walk.paths == ["/Projects/demo/Resources/in"]

    @pytest.mark.parametrize("suffix", [".pdf", None])
    @pytest.mark.parametrize("path", ["before/new", "in2", "i"])
    def test_that_the_rule_does_not_cover_anymore(self, mocker, suffix, path):
        moved = {**self._moved(), "path": f"/Projects/demo/Resources/{path}"}
        events, _, walk = _watch(mocker, [moved], suffix=suffix, tree=self.TREE)

        assert [e.path for e in events] == [moved["path"]] * (suffix is None)
        assert walk.paths == []

    def test_that_is_the_directory_of_the_rule(self, mocker):
        moved = {**self._moved(), "path": "/Projects/demo/Resources/in"}
        events, _, walk = _watch(mocker, [moved], tree=self.TREE)

        assert [e.path for e in events] == [self.TREE[0][0]]
        assert walk.paths == ["/Projects/demo/Resources/in"]

    def test_after_the_rule_got_another_directory(self, mocker):
        moved = {**self._moved(), "path": "/Projects/demo/Resources/other"}
        now = FileEventRule.from_response_json(
            {**RULE, "path": "/Resources/other/deep", "suffix": ".txt"}
        )
        tree = [
            ("/Projects/demo/Resources/other/deep/a.txt", False, False),
            ("/Projects/demo/Resources/other/deep/b.pdf", False, False),
        ]
        events, _, walk = _watch(mocker, [moved], tree=tree, now=lambda: now)

        assert [e.path for e in events] == [tree[0][0]]
        assert walk.paths == ["/Projects/demo/Resources/other/deep"]

    def test_that_left_comes_as_it_is(self, mocker):
        left = {**self._moved(), "type": "moved_from"}
        events, _, walk = _watch(mocker, [left], tree=self.TREE)

        assert [(e.type, e.is_dir) for e in events] == [("moved_from", True)]
        assert walk.paths == []


class TestRules:
    @pytest.fixture
    def client(self, mocker):
        client = mocker.patch("hopsworks_common.client._get_instance").return_value
        client._project_id = 119
        client._project_name = "demo"
        client._send_request.return_value = RULE
        return client

    def test_create(self, client):
        rule = DatasetApi().create_event_rule(
            "pdfs", "Resources/in", events=("created",), suffix=".pdf"
        )

        assert rule.path == "Resources/in"
        assert rule.topic == "demo_file_events"
        assert rule.events == ["created", "moved_to"]
        (method, path), kwargs = client._send_request.call_args
        assert (method, path) == ("POST", ["project", 119, "fsevents", "rules"])
        assert json.loads(kwargs["data"]) == {
            "name": "pdfs",
            "path": "Resources/in",
            "events": ["created"],
            "suffix": ".pdf",
        }

    def test_update_get_and_delete_name_the_rule(self, client):
        api = DatasetApi()
        api.update_event_rule("pdfs", "Resources/in")
        assert json.loads(client._send_request.call_args[1]["data"])["events"] is None
        api.get_event_rule("pdfs")
        api.delete_event_rule("pdfs")

        assert [
            (c[0][0], c[0][1][-1]) for c in client._send_request.call_args_list
        ] == [("PUT", "pdfs"), ("GET", "pdfs"), ("DELETE", "pdfs")]

    def test_list(self, client):
        client._send_request.return_value = {"count": 1, "items": [RULE]}
        assert [r.name for r in DatasetApi().get_event_rules()] == ["pdfs"]
        client._send_request.return_value = {"count": 0}
        assert DatasetApi().get_event_rules() == []

    @pytest.mark.parametrize(
        ("group", "expected"),
        [(None, "demo__fsevents__pdfs"), ("a", "demo__fsevents__pdfs.a")],
    )
    def test_watch_has_a_group_per_rule(self, mocker, client, group, expected):
        mocker.patch(
            "hopsworks_common.core.kafka_api.KafkaApi.get_default_config",
            return_value={"group.id": "my-group-id", "bootstrap.servers": "b:9092"},
        )
        engine = mocker.patch.object(file_event_engine, "_FileEventEngine")

        DatasetApi().watch("pdfs", group=group, timeout=3)

        rule, project, config, _, get_rule = engine.call_args[0]
        assert (rule.name, project) == ("pdfs", "demo")
        assert get_rule() == rule
        assert config == {"group.id": expected, "bootstrap.servers": "b:9092"}
        engine.return_value._events.assert_called_once_with(3)

    @pytest.mark.parametrize(
        "other", [{"_project_id": 120}, {"_host": "another.cluster"}, {"_port": 8443}]
    )
    def test_watch_ends_with_a_login_to_another_project(self, mocker, client, other):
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

        assert list(DatasetApi().watch("pdfs")) == ["directory", "file"]
        assert (walked, closed) == ([1], [1])

        watch = DatasetApi().watch("pdfs")
        assert next(watch) == "directory"
        client.configure_mock(**other)
        with pytest.raises(RuntimeError, match="demo"):
            next(watch)
        assert (walked, closed) == ([1], [1, 1])

    def test_watch_ends_with_a_login_while_it_waits(self, mocker, client):
        mocker.patch.object(DatasetApi, "_get_kafka_config", return_value={})

        def events(timeout):
            client._project_id = 120
            yield "listed in the other project"

        engine = mocker.patch.object(file_event_engine, "_FileEventEngine")
        engine.return_value._events = events

        with pytest.raises(RuntimeError, match="demo"):
            next(DatasetApi().watch("pdfs"))

    @pytest.mark.parametrize("external", [True, False])
    def test_watch_outside_the_cluster_gets_the_certificates_first(
        self, mocker, client, external
    ):
        client._is_external.return_value = external
        mocker.patch(
            "hopsworks_common.core.kafka_api.KafkaApi.get_default_config",
            side_effect=lambda: {"there": client._ensure_pem_files.called},
        )
        engine = mocker.patch.object(file_event_engine, "_FileEventEngine")

        DatasetApi().watch("pdfs")

        assert engine.call_args[0][2]["there"] is external


class TestWalk:
    def test_lists_a_directory_before_it_hands_it_out(self, mocker):
        directory = Inode({"path": "/d/sub", "dir": True})
        pages = {
            ("/d", 0): [Inode({"path": f"/d/{i}"}) for i in range(1000)],
            ("/d", 1000): [directory],
            ("/d/sub", 0): [Inode({"path": "/d/sub/x"})],
        }
        api = DatasetApi()
        listing = mocker.patch.object(
            api, "_list_entries", side_effect=lambda p, offset, limit: pages[p, offset]
        )

        walk = api._walk("/d")
        next(walk)
        # Twice, to see that nothing changed while the pages were read.
        assert listing.call_count == 4
        assert [i.path for i in walk][-2:] == ["/d/sub", "/d/sub/x"]

    def test_a_file_deleted_while_the_pages_are_read_hides_no_other(self, mocker):
        files = [Inode({"path": f"/d/{i}"}) for i in range(1500)]

        def list_entries(path, offset, limit):
            page = files[offset : offset + limit]
            if len(files) == 1500:
                del files[0]
            return page

        api = DatasetApi()
        mocker.patch.object(api, "_list_entries", side_effect=list_entries)

        # 1000 was on the second page, and then the last of the first.
        assert {i.path for i in api._walk("/d")} >= {f"/d/{i}" for i in range(1, 1500)}

    def test_a_directory_that_never_stops_changing(self, mocker):
        numbers = itertools.count()
        api = DatasetApi()
        listing = mocker.patch.object(
            api,
            "_list_entries",
            side_effect=lambda path, offset, limit: [
                Inode({"path": f"/d/{next(numbers)}"})
                for _ in range(limit if offset == 0 else 1)
            ],
        )

        assert len(list(api._walk("/d"))) == 5 * 1001
        assert listing.call_count == 10

    def test_directory_that_is_gone(self, mocker):
        api = DatasetApi()
        mocker.patch.object(api, "_list_entries", side_effect=_rest_error(mocker, 404))

        assert list(api._walk("/d")) == []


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
                SimpleNamespace(
                    retriable=lambda: False,
                    code=lambda: confluent_kafka.KafkaError._PARTITION_EOF,
                ),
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
        # The rule can have changed since.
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

    def test_a_directory_brings_the_files_that_match_the_rule(self, run, mocker):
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
        rule = FileEventRule.from_response_json(RULE)
        job = SimpleNamespace(name="index_files")

        callback = api.create_event_callback("index", rule, job)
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
