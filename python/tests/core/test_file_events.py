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

import json
from datetime import datetime, timezone
from types import SimpleNamespace

import confluent_kafka
import pytest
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
        for offset, message in enumerate(self._messages, start=max(first, committed)):
            if message._offset is None:
                message._offset = offset
        self._committed = committed
        self._first = first
        self._on_assign = None
        self.stored = []
        self.closed = False

    def subscribe(self, topics, on_assign):
        self.topics = topics
        self._on_assign = on_assign

    def poll(self, timeout):
        if self._on_assign:
            on_assign, self._on_assign = self._on_assign, None
            on_assign(self, [SimpleNamespace(partition=0)])
        return self._messages.pop(0) if self._messages else None

    def committed(self, partitions, timeout):
        return [SimpleNamespace(partition=0, offset=self._committed)]

    def get_watermark_offsets(self, partition, timeout):
        return self._first, self._first + len(self._messages)

    def store_offsets(self, message):
        value = message._value
        self.stored.append(value["id"] if isinstance(value, dict) else value)

    def close(self):
        self.closed = True


def _watch(mocker, messages, suffix=".pdf", tree=(), timeout=0, **consumer):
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
    engine = _FileEventEngine(rule, "demo", {"group.id": "g"}, walk)
    return engine._events(timeout=timeout), fake, walk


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

        assert list(events) == []
        # Up to 1010 they were published before the wait began or soon after, and one of the rule could follow.
        assert len(consumer.stored) == 32
        assert clock.called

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

    def test_of_an_earlier_path_of_the_rule(self, mocker):
        moved = {**self._moved(), "path": "/Projects/demo/Resources/before/new"}
        tree = [("/Projects/demo/Resources/before/new/b.pdf", False, False)]
        events, _, walk = _watch(mocker, [moved], tree=tree)

        assert [(e.path, e.old_path) for e in events] == [
            (tree[0][0], "/Projects/demo/Resources/old/b.pdf")
        ]
        assert walk.paths == ["/Projects/demo/Resources/before/new"]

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

        rule, project, config, _ = engine.call_args[0]
        assert (rule.name, project) == ("pdfs", "demo")
        assert config == {"group.id": expected, "bootstrap.servers": "b:9092"}
        engine.return_value._events.assert_called_once_with(3)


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

    def test_directory_that_is_gone(self, mocker):
        api = DatasetApi()
        response = mocker.Mock(status_code=404, reason="", content=b"{}")
        response.json.return_value = {"errorCode": 110008}
        mocker.patch.object(
            api, "_list_entries", side_effect=RestAPIError("url", response)
        )

        assert list(api._walk("/d")) == []
