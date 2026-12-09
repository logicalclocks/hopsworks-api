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

import base64
import json
import logging
import os
import re
from datetime import datetime, timezone
from email.message import EmailMessage

import pytest
from hsfs.core import gmail_sync_job as g
from hsfs.core import mail_sync_job as m
from hsfs.core import source_sync


NOW_MS = int(datetime(2026, 10, 25, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
DAY1 = int(
    datetime(2026, 10, 20, 23, 59, 59, 999000, tzinfo=timezone.utc).timestamp() * 1000
)
DAY2 = DAY1 + 1
HOUR = 3_600_000
# A run two hours after NOW_MS, by when new mail has arrived.
LATER = NOW_MS + 2 * HOUR
PROJECT_ROOT = "/Projects/mail"


def _raw(
    subject="Hello",
    body="Body text",
    sender="Bob <bob@example.com>",
    to="alice@example.com",
    html=None,
    attachments=(),
    charset=None,
):
    message = EmailMessage()
    message["From"] = sender
    message["To"] = to
    message["Subject"] = subject
    message["Date"] = "Tue, 20 Oct 2026 23:59:59 +0000"
    if html is not None:
        message.set_content(html, subtype="html")
    elif charset is not None:
        message.set_content(
            body.encode(charset),
            maintype="text",
            subtype="plain",
            cte="8bit",
            params={"charset": charset},
        )
    else:
        message.set_content(body)
    for name, content in attachments:
        message.add_attachment(
            content, maintype="application", subtype="octet-stream", filename=name
        )
    return base64.urlsafe_b64encode(message.as_bytes()).decode().rstrip("=")


def _message(message_id, internal_ms, labels=("INBOX",), received_ms=None, **kwargs):
    """A message in `raw` format; `received_ms`, when Gmail got it, defaults to `internal_ms`."""
    return {
        "_received_ms": internal_ms if received_ms is None else received_ms,
        "id": message_id,
        "threadId": "t-" + message_id,
        "historyId": "100",
        "internalDate": str(internal_ms),
        "labelIds": list(labels),
        "snippet": "Snippet &amp; more",
        "sizeEstimate": 1234,
        "raw": _raw(**kwargs),
    }


class FakeGmail:
    """The two calls a sync run makes, over an in-memory mailbox."""

    def __init__(self, messages=()):
        self.messages = {m["id"]: m for m in messages}
        self.queries = []
        self.fail_ids = set()

    def add(self, *messages):
        for message in messages:
            self.messages[message["id"]] = message

    def _list_message_ids(self, query, label_ids):
        self.queries.append((query, list(label_ids)))
        # Like Gmail, after: and before: search on when a message was received, and labelIds selects the messages carrying every label given.
        after = re.search(r"after:(\d+)", query)
        before = re.search(r"before:(\d+)", query)

        def selected(m):
            received_s = m["_received_ms"] // 1000
            return (
                set(label_ids) <= set(m["labelIds"])
                and (after is None or received_s > int(after.group(1)))
                and (before is None or received_s < int(before.group(1)))
            )

        return sorted(
            (i for i, m in self.messages.items() if selected(m)),
            key=lambda i: -int(self.messages[i]["internalDate"]),
        )

    def _get_raw_message(self, message_id):
        if message_id in self.fail_ids:
            raise m._MailSyncError("Gmail returned HTTP 400: failedPrecondition")
        return self.messages.get(message_id)


class FakeWriter:
    """A feature group that upserts by message id, as the Delta merge does."""

    def __init__(self):
        self.table = {}
        self.calls = []
        self.compacted = []
        self.compactions = 0
        self.removed = []

    def _compact(self, days):
        self.compacted.extend(days)
        self.compactions += 1

    def _upsert(self, rows):
        self.calls.append(len(rows))
        for row in rows:
            self.table[row["message_id"]] = row

    def _keys(self):
        return [
            {k: row[k] for k in ("message_id", "internal_date", "day")}
            for row in self.table.values()
        ]

    def _remove(self, keys):
        self.removed.append(len(keys))
        for key in keys:
            del self.table[key["message_id"]]


def _config(strategy="INCREMENTAL_TIMESTAMP", **kwargs):
    values = {
        "schemaVersion": 2,
        "jobName": "inbox_sync",
        "connectorId": 42,
        "connectorName": "inbox",
        "featureGroupName": "alice_examples",
        "path": "Resources/mail",
        "loadingStrategy": strategy,
    }
    values.update(kwargs)
    return m._SyncConfig.from_json(values)


def _run(
    tmp_path,
    client,
    config,
    writer,
    execution_id="7",
    is_running=lambda h: False,
    now_ms=NOW_MS,
):
    (tmp_path / "Resources").mkdir(exist_ok=True)
    return m._SyncRun(
        config,
        "alice@example.com",
        g._GmailSource(client, config.query, config.labels),
        writer,
        tmp_path,
        PROJECT_ROOT,
        execution_id,
        is_running,
        clock=lambda: now_ms / 1000,
        scratch=tmp_path / "scratch",
    )._run()


class TestParseMessage:
    def test_columns(self):
        row = g._parse_message(
            _message("m1", DAY1, to="Alice <alice@example.com>, carol@example.com"),
            None,
            PROJECT_ROOT + "/Resources/mail",
        )
        assert [name for name, _ in m.COLUMNS] == list(row)
        assert row["subject"] == "Hello"
        assert row["from_address"] == "Bob <bob@example.com>"
        assert row["to_addresses"] == ["Alice <alice@example.com>", "carol@example.com"]
        assert row["date_header"] == "Tue, 20 Oct 2026 23:59:59 +0000"
        assert row["body_text"] == "Body text"
        assert row["snippet"] == "Snippet & more"
        assert (row["day"], row["hour"]) == ("2026-10-20", "23")

    def test_non_ascii_addresses_stay_readable(self):
        row = g._parse_message(
            _message(
                "m1",
                DAY1,
                to='=?utf-8?q?J=C3=B6ran?= <j\u00f6ran@example.se>, "Doe, John" <john@example.com>',
            ),
            None,
            PROJECT_ROOT + "/Resources/mail",
        )
        assert row["to_addresses"] == [
            "J\u00f6ran <j\u00f6ran@example.se>",
            '"Doe, John" <john@example.com>',
        ]

    def test_attachments_are_written_and_listed_by_full_path(self, tmp_path):
        root = tmp_path / "attachments"
        row = g._parse_message(
            _message(
                "m1",
                DAY1,
                attachments=[("report.pdf", b"%PDF"), ("report.pdf", b"%PDF-2")],
            ),
            root,
            PROJECT_ROOT + "/Resources/mail",
        )
        assert row["attachments"] == [
            "/Projects/mail/Resources/mail/day=2026-10-20/m1/report.pdf",
            "/Projects/mail/Resources/mail/day=2026-10-20/m1/report-2.pdf",
        ]
        assert (root / "day=2026-10-20" / "m1" / "report.pdf").read_bytes() == b"%PDF"
        assert (
            root / "day=2026-10-20" / "m1" / "report-2.pdf"
        ).read_bytes() == b"%PDF-2"

    @pytest.mark.parametrize(
        ("sent", "stored"),
        [
            ("../../etc/passwd", "_.._etc_passwd"),
            ("a/b\\c.txt", "a_b_c.txt"),
            ("..", "attachment"),
            ("x" * 300 + ".pdf", "x" * 196 + ".pdf"),
            ("Fo\u0308rening.pdf", "F\u00f6rening.pdf"),
            ("\u6587\u4ef6 report \U0001f600.pdf", "_ report _.pdf"),
            ("\u00f6" * 150 + ".pdf", "\u00f6" * 98 + ".pdf"),
        ],
    )
    def test_attachment_names_stay_inside_their_directory(self, sent, stored):
        assert m._safe_name(sent) == stored

    def test_html_only_message_is_reduced_to_text(self):
        html = "<html><style>p{}</style><p>Hi <b>there</b></p><p>Second &amp; last</p></html>"
        row = g._parse_message(_message("m1", DAY1, html=html), None, PROJECT_ROOT)
        assert row["body_text"] == "Hi there\nSecond & last"

    def test_latin1_message_is_decoded(self):
        row = g._parse_message(
            _message("m1", DAY1, body="Grüße", charset="latin-1"), None, PROJECT_ROOT
        )
        assert row["body_text"] == "Grüße"

    def test_unknown_charset_keeps_what_decodes(self):
        message = _message("m1", DAY1)
        raw = base64.urlsafe_b64decode(message["raw"] + "==").replace(
            b'charset="utf-8"', b'charset="x-unknown"'
        )
        message["raw"] = base64.urlsafe_b64encode(raw).decode()
        assert "Body text" in g._parse_message(message, None, PROJECT_ROOT)["body_text"]


class TestIncremental:
    @pytest.mark.parametrize("strategy", ["INCREMENTAL_TIMESTAMP", "FULL_LOAD"])
    def test_directories_below_the_dataset_are_created(self, tmp_path, strategy):
        config = _config(strategy, path="Resources/gmail/alice_examples")
        _run(tmp_path, FakeGmail([_message("a", DAY1)]), config, FakeWriter())
        assert (tmp_path / "Resources" / "gmail" / "alice_examples").is_dir()

    def test_a_missing_dataset_is_refused(self, tmp_path):
        with pytest.raises(m._MailSyncError, match="dataset Mail does not exist"):
            _run(
                tmp_path,
                FakeGmail([_message("a", DAY1)]),
                _config(path="Mail/alice"),
                FakeWriter(),
            )
        assert not (tmp_path / "Mail").exists()

    def test_later_runs_upsert_only_new_messages(self, tmp_path):
        client, writer = (
            FakeGmail([_message("a", DAY1), _message("b", DAY2)]),
            FakeWriter(),
        )
        assert _run(tmp_path, client, _config(), writer).copied == 2
        client.add(_message("c", NOW_MS + HOUR))
        second = _run(
            tmp_path, client, _config(), writer, execution_id="8", now_ms=LATER
        )
        assert second.copied == 1
        assert second.cursor_ms == LATER - m.RUN_HORIZON_MS
        assert (
            _run(
                tmp_path, client, _config(), writer, execution_id="9", now_ms=LATER
            ).copied
            == 0
        )
        assert sorted(writer.table) == ["a", "b", "c"]
        assert writer.removed == []

    def test_rows_carry_day_and_hour_partitions(self, tmp_path):
        client = FakeGmail([_message("a", DAY2), _message("b", DAY2 + HOUR)])
        writer = FakeWriter()
        _run(tmp_path, client, _config(), writer)
        assert {(r["day"], r["hour"]) for r in writer.table.values()} == {
            ("2026-10-21", "00"),
            ("2026-10-21", "01"),
        }

    def test_query_excludes_drafts_and_overlaps_the_cursor_by_a_second(self, tmp_path):
        client, writer = FakeGmail([_message("a", DAY1)]), FakeWriter()
        _run(tmp_path, client, _config(query="from:bob", labels=["INBOX"]), writer)
        _run(
            tmp_path,
            client,
            _config(query="from:bob", labels=["INBOX"]),
            writer,
            execution_id="8",
        )
        query, labels = client.queries[-1]
        assert query.startswith("(from:bob) -in:drafts after:")
        assert f"after:{(NOW_MS - m.RUN_HORIZON_MS) // 1000 - 1}" in query
        assert labels == ["INBOX"]

    @pytest.mark.parametrize("strategy", ["INCREMENTAL_TIMESTAMP", "FULL_LOAD"])
    def test_labels_select_the_messages_carrying_any_of_them(self, tmp_path, strategy):
        client = FakeGmail(
            [
                _message("sent", DAY1 - 9 * m.WINDOW_MS, labels=("SENT",)),
                _message("inbox", DAY1, labels=("INBOX",)),
                _message("both", DAY1 + 1000, labels=("INBOX", "SENT")),
                _message("other", DAY1 + 2000, labels=("Label_1",)),
            ]
        )
        writer = FakeWriter()
        _run(tmp_path, client, _config(strategy, labels=["INBOX", "SENT"]), writer)
        # The SENT-only message is the oldest, so the backfill must start from it.
        assert sorted(writer.table) == ["both", "inbox", "sent"]

    def test_messages_in_the_overlap_with_the_cursor_are_neither_lost_nor_duplicated(
        self, tmp_path
    ):
        cursor = NOW_MS - m.RUN_HORIZON_MS
        # Received in the cursor's second: one before the cursor, one after it but indexed only after the run.
        client = FakeGmail([_message("before", DAY1, received_ms=cursor - 200)])
        writer = FakeWriter()
        _run(tmp_path, client, _config(), writer)
        client.add(_message("late", DAY1, received_ms=cursor + 300))
        upserted_before = sum(writer.calls)
        second = _run(
            tmp_path, client, _config(), writer, execution_id="8", now_ms=LATER
        )
        assert second.copied == 1
        assert sum(writer.calls) == upserted_before + 1
        assert sorted(writer.table) == ["before", "late"]

    def test_a_message_is_copied_whenever_gmail_received_it(self, tmp_path):
        # Gmail searches on when it received a message; internalDate can be the sender's Date, days away.
        client = FakeGmail(
            [
                _message("dated_later", DAY1, received_ms=DAY1 - 9 * 24 * HOUR),
                _message("dated_earlier", DAY1 - 3 * m.WINDOW_MS, received_ms=DAY1),
                _message("old_date", 0, received_ms=DAY1 - 2 * m.WINDOW_MS),
                _message("anchor", DAY1 - 4 * m.WINDOW_MS),
            ]
        )
        writer = FakeWriter()
        _run(tmp_path, client, _config(), writer)
        assert sorted(writer.table) == [
            "anchor",
            "dated_earlier",
            "dated_later",
            "old_date",
        ]
        client.add(_message("delayed", DAY1, received_ms=NOW_MS + HOUR))
        _run(tmp_path, client, _config(), writer, execution_id="8", now_ms=LATER)
        assert "delayed" in writer.table

    def test_a_cursor_from_an_earlier_version_is_refused(self, tmp_path):
        client, writer = FakeGmail([_message("a", DAY1)]), FakeWriter()
        _run(tmp_path, client, _config(), writer)
        state_dir = tmp_path / "Resources" / "mail" / g.STATE_DIR
        for path in state_dir.iterdir():
            state = json.loads(path.read_text())
            path.write_text(json.dumps({**state, "schema_version": 2}))
        with pytest.raises(m._MailSyncError, match="earlier version"):
            _run(tmp_path, client, _config(), writer, execution_id="8")

    def test_initial_value_is_an_inclusive_lower_bound(self, tmp_path):
        client = FakeGmail(
            [
                _message("old", DAY1 - 5_000),
                _message("edge", DAY1),
                _message("new", DAY2),
            ]
        )
        writer = FakeWriter()
        _run(tmp_path, client, _config(initialValue=DAY1), writer)
        assert sorted(writer.table) == ["edge", "new"]

    def test_messages_inside_the_run_horizon_wait_for_the_next_run(self, tmp_path):
        client, writer = FakeGmail([_message("a", NOW_MS - 10_000)]), FakeWriter()
        assert _run(tmp_path, client, _config(), writer).copied == 0
        later = _run(
            tmp_path,
            client,
            _config(),
            writer,
            execution_id="8",
            now_ms=NOW_MS + 120_000,
        )
        assert later.copied == 1

    def test_the_cursor_is_checkpointed_after_every_batch(self, tmp_path, monkeypatch):
        monkeypatch.setattr(m, "UPSERT_BATCH", 2)
        client = FakeGmail(
            [_message(str(i), NOW_MS - (5 - i) * m.WINDOW_MS) for i in range(5)]
        )
        writer = FakeWriter()
        real_write_state = m._write_state

        def crash_after_second_checkpoint(directory, state_dir, state, seq):
            real_write_state(directory, state_dir, state, seq)
            if seq == 2:
                raise OSError("pod killed")

        monkeypatch.setattr(m, "_write_state", crash_after_second_checkpoint)
        with pytest.raises(OSError):
            _run(tmp_path, client, _config(), writer)
        monkeypatch.setattr(m, "_write_state", real_write_state)
        upserts_before = len(writer.calls)
        retry = _run(tmp_path, client, _config(), writer, execution_id="8")
        assert retry.copied == 1
        assert len(writer.calls) == upserts_before + 1
        assert sorted(writer.table) == ["0", "1", "2", "3", "4"]

    def test_a_backfill_upserts_as_it_reads_its_windows(self, tmp_path, monkeypatch):
        monkeypatch.setattr(m, "UPSERT_BATCH", 2)
        weeks_ago = [5, 4, 3, 2, 1]
        client = FakeGmail(
            [_message(str(w), NOW_MS - w * m.WINDOW_MS) for w in weeks_ago]
        )
        writer = FakeWriter()
        result = _run(tmp_path, client, _config(), writer)
        assert result.copied == 5
        assert writer.calls == [2, 2, 1]
        assert list(writer.table) == ["5", "4", "3", "2", "1"]
        state, _ = m._read_state(tmp_path / "Resources" / "mail", g.STATE_DIR)
        assert state.cursor_ms == NOW_MS - m.RUN_HORIZON_MS
        assert writer.compacted == result.days

    def test_large_messages_are_upserted_in_smaller_batches(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(m, "UPSERT_BATCH_BYTES", 30_000)
        client = FakeGmail(
            [
                _message(str(i), NOW_MS - (5 - i) * m.WINDOW_MS, body="x" * 20_000)
                for i in range(5)
            ]
        )
        writer = FakeWriter()
        result = _run(tmp_path, client, _config(), writer)
        assert result.copied == 5
        # Each window adds about 20 kB, so a batch is cut after every second window.
        assert writer.calls == [2, 2, 1]

    def test_a_busy_window_is_upserted_in_bounded_batches(self, tmp_path, monkeypatch):
        monkeypatch.setattr(m, "UPSERT_BATCH", 2)
        client = FakeGmail([_message(str(i), DAY1 - i) for i in range(5)])
        writer = FakeWriter()
        cursors = []
        real_write_state = m._write_state

        def record(directory, state_dir, state, seq):
            cursors.append(state.cursor_ms)
            real_write_state(directory, state_dir, state, seq)

        monkeypatch.setattr(m, "_write_state", record)
        result = _run(tmp_path, client, _config(initialValue=DAY1 - HOUR), writer)
        assert result.copied == 5
        assert writer.calls == [2, 2, 1]
        # The cursor moves only once the window has been read to its end.
        assert cursors[:3] == [None, None, NOW_MS - m.RUN_HORIZON_MS]

    def test_a_crash_inside_a_busy_window_is_repaired_by_the_retry(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(m, "UPSERT_BATCH", 2)
        client = FakeGmail([_message(str(i), DAY1 - i) for i in range(5)])
        writer = FakeWriter()
        real_upsert = writer._upsert

        def crash_on_second_upsert(rows):
            if len(writer.calls) == 1:
                raise OSError("pod killed")
            real_upsert(rows)

        writer._upsert = crash_on_second_upsert
        config = _config(initialValue=DAY1 - HOUR)
        with pytest.raises(OSError):
            _run(tmp_path, client, config, writer)
        writer._upsert = real_upsert
        assert _run(tmp_path, client, config, writer, execution_id="8").copied == 5
        assert sorted(writer.table) == ["0", "1", "2", "3", "4"]

    def test_without_a_start_date_the_oldest_message_is_copied(self, tmp_path):
        years_ago = NOW_MS - 2 * 365 * 24 * HOUR
        client = FakeGmail([_message("old", years_ago), _message("new", DAY1)])
        writer = FakeWriter()
        assert _run(tmp_path, client, _config(), writer).copied == 2
        assert list(writer.table) == ["old", "new"]

    def test_a_crash_after_an_upsert_is_repaired_by_the_retrys_upsert(
        self, tmp_path, monkeypatch
    ):
        client = FakeGmail([_message("a", DAY1), _message("b", DAY2)])
        writer = FakeWriter()
        monkeypatch.setattr(
            m, "_write_state", lambda *a: (_ for _ in ()).throw(OSError("killed"))
        )
        with pytest.raises(OSError):
            _run(tmp_path, client, _config(), writer)
        monkeypatch.undo()
        del client.messages["a"]
        client.add(_message("c", DAY2 + 1))
        _run(tmp_path, client, _config(), writer, execution_id="8")
        assert sorted(writer.table) == ["a", "b", "c"]

    def test_attachments_land_next_to_the_cursor_state(self, tmp_path):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer = FakeWriter()
        _run(tmp_path, client, _config(), writer)
        mail = tmp_path / "Resources" / "mail"
        assert (mail / "day=2026-10-20" / "a" / "x.bin").read_bytes() == b"1"
        assert writer.table["a"]["attachments"] == [
            "/Projects/mail/Resources/mail/day=2026-10-20/a/x.bin"
        ]
        assert (mail / g.STATE_DIR).is_dir()

    def test_a_failed_fetch_commits_nothing(self, tmp_path):
        client = FakeGmail([_message("a", DAY1), _message("b", DAY2)])
        client.fail_ids.add("b")
        writer = FakeWriter()
        with pytest.raises(m._MailSyncError):
            _run(tmp_path, client, _config(), writer)
        assert writer.calls == []
        assert not (tmp_path / "Resources" / "mail" / g.STATE_DIR).exists()

    def test_a_message_deleted_after_listing_is_skipped(self, tmp_path):
        client, writer = FakeGmail([_message("a", DAY1)]), FakeWriter()
        original = client._get_raw_message
        client._get_raw_message = lambda i: None if i == "a" else original(i)
        assert _run(tmp_path, client, _config(), writer).skipped_deleted == 1

    def test_an_unparseable_message_is_left_out(self, tmp_path, monkeypatch, caplog):
        client = FakeGmail([_message("a", DAY1), _message("b", DAY1 + 1000)])
        writer = FakeWriter()
        parse = g._parse_message

        def fail_on_a(message, *args):
            if message["id"] == "a":
                raise ValueError("unusual header")
            return parse(message, *args)

        monkeypatch.setattr(g, "_parse_message", fail_on_a)
        result = _run(tmp_path, client, _config(), writer)
        assert (result.copied, result.skipped_unreadable) == (1, 1)
        assert "Leaving out message a" in caplog.text

    def test_a_filesystem_error_fails_the_run(self, tmp_path, monkeypatch):
        client, writer = FakeGmail([_message("a", DAY1)]), FakeWriter()

        def eio(*args):
            raise OSError(5, "Input/output error")

        monkeypatch.setattr(g, "_parse_message", eio)
        with pytest.raises(OSError):
            _run(tmp_path, client, _config(), writer)
        assert writer.calls == []

    @pytest.mark.parametrize(
        "changed", [{"labels": ["INBOX", "IMPORTANT"]}, {"featureGroupName": "other"}]
    )
    def test_a_changed_selection_or_feature_group_refuses_the_old_cursor(
        self, tmp_path, changed
    ):
        client, writer = FakeGmail([_message("a", DAY1)]), FakeWriter()
        _run(tmp_path, client, _config(labels=["INBOX"]), writer)
        with pytest.raises(m._MailSyncError, match="full load|holds the attachments"):
            _run(
                tmp_path,
                client,
                _config(**{"labels": ["INBOX"], **changed}),
                writer,
                execution_id="8",
            )

    def test_an_unreadable_state_refuses_to_start_over(self, tmp_path):
        client, writer = FakeGmail([_message("a", DAY1)]), FakeWriter()
        _run(tmp_path, client, _config(), writer)
        for state in (tmp_path / "Resources" / "mail" / g.STATE_DIR).iterdir():
            state.write_text("{not json")
        with pytest.raises(m._MailSyncError, match="cannot be read"):
            _run(tmp_path, client, _config(), writer, execution_id="8")

    def test_checkpoints_keep_the_previous_version(self, tmp_path, monkeypatch):
        monkeypatch.setattr(m, "UPSERT_BATCH", 1)
        client = FakeGmail([_message(str(i), DAY1 - i * m.WINDOW_MS) for i in range(4)])
        _run(tmp_path, client, _config(), FakeWriter())
        names = sorted(
            p.name for p in (tmp_path / "Resources" / "mail" / g.STATE_DIR).iterdir()
        )
        # A checkpoint per upsert, one more for the cut inside the first window, whose second of overlap also lists the next message, then one for the compaction.
        assert names == ["5.json", "6.json"]


class TestCompaction:
    def test_a_day_is_compacted_by_the_first_run_after_it_ends(self, tmp_path):
        today = NOW_MS - 2 * HOUR
        client = FakeGmail([_message("a", today - 3 * HOUR), _message("b", today)])
        writer = FakeWriter()
        _run(tmp_path, client, _config(), writer)
        assert writer.compacted == []
        client.add(_message("c", today + HOUR))
        _run(
            tmp_path,
            client,
            _config(),
            writer,
            execution_id="8",
            now_ms=NOW_MS + 2 * HOUR,
        )
        assert writer.compacted == []
        next_day = NOW_MS + 13 * HOUR
        _run(tmp_path, client, _config(), writer, execution_id="9", now_ms=next_day)
        assert writer.compacted == ["2026-10-25"]
        _run(
            tmp_path,
            client,
            _config(),
            writer,
            execution_id="10",
            now_ms=next_day + HOUR,
        )
        assert writer.compacted == ["2026-10-25"]

    def test_a_backfill_compacts_every_ended_day_but_today(self, tmp_path):
        client = FakeGmail(
            [_message("a", DAY1), _message("b", DAY2), _message("c", NOW_MS - 2 * HOUR)]
        )
        writer = FakeWriter()
        _run(tmp_path, client, _config(), writer)
        assert writer.compacted == ["2026-10-20", "2026-10-21"]
        assert writer.compactions == 1

    def test_a_failed_compaction_is_retried_by_the_next_run(self, tmp_path):
        client = FakeGmail([_message("a", DAY1)])
        writer = FakeWriter()

        def fail(days):
            raise OSError("namenode unavailable")

        writer._compact = fail
        with pytest.raises(OSError):
            _run(tmp_path, client, _config(), writer)
        writer._compact = writer.compacted.extend
        _run(tmp_path, client, _config(), writer, execution_id="8")
        assert writer.compacted == ["2026-10-20"]
        assert sorted(writer.table) == ["a"]

    def test_a_full_load_compacts_its_ended_days(self, tmp_path):
        client = FakeGmail([_message("a", DAY1), _message("b", DAY2)])
        writer = FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer)
        assert writer.compacted == ["2026-10-20", "2026-10-21"]


class TestFullLoad:
    def test_a_full_load_removes_the_messages_it_did_not_see(self, tmp_path):
        client = FakeGmail(
            [_message("a", DAY1, attachments=[("x.bin", b"1")]), _message("b", DAY2)]
        )
        writer = FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer)
        del client.messages["a"]
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer, execution_id="8")
        assert sorted(writer.table) == ["b"]
        assert writer.removed == [1]
        assert not (tmp_path / "Resources" / "mail" / "day=2026-10-20").exists()
        assert sorted(p.name for p in (tmp_path / "Resources").iterdir()) == ["mail"]

    def test_a_full_load_upserts_in_batches_without_emptying_the_feature_group(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(m, "UPSERT_BATCH", 2)
        client = FakeGmail([_message(str(i), DAY1 - i * m.WINDOW_MS) for i in range(5)])
        writer = FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer)
        assert writer.calls == [2, 2, 1]
        assert len(writer.table) == 5 and writer.removed == []

    def test_a_full_load_that_fails_after_its_first_batch_keeps_the_previous_rows(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(m, "UPSERT_BATCH", 2)
        messages = [
            _message(str(i), DAY1 - i * m.WINDOW_MS, attachments=[("x.bin", b"1")])
            for i in range(5)
        ]
        client = FakeGmail(messages)
        writer = FakeWriter()
        config = _config(strategy="FULL_LOAD")
        _run(tmp_path, client, config, writer)
        before = dict(writer.table)
        client.fail_ids.add("0")
        with pytest.raises(m._MailSyncError):
            _run(tmp_path, client, config, writer, execution_id="8")
        assert writer.calls[-1] == 2
        assert writer.table == before
        for row in writer.table.values():
            for path in row["attachments"]:
                assert (tmp_path / path.removeprefix(PROJECT_ROOT + "/")).exists()

    def test_an_empty_full_load_clears_the_rows_and_their_attachments(self, tmp_path):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer = FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer)
        assert (tmp_path / "Resources" / "mail" / "day=2026-10-20" / "a").is_dir()
        config = _config(strategy="FULL_LOAD", query="from:nobody@example.com")
        client.messages.clear()
        result = _run(tmp_path, client, config, writer, execution_id="8")
        assert result.copied == 0
        assert writer.table == {}
        assert not list((tmp_path / "Resources" / "mail").glob("day=*"))

    def test_a_full_load_keeps_files_it_did_not_write(self, tmp_path):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer = FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer)
        foreign = tmp_path / "Resources" / "mail" / "day=2026-10-20" / "user-data"
        foreign.mkdir()
        (foreign / "important.bin").write_bytes(b"keep")
        client.messages.clear()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer, execution_id="8")
        assert writer.table == {}
        assert (foreign / "important.bin").read_bytes() == b"keep"
        assert not (foreign.parent / "a").exists()

    def test_a_full_load_refuses_a_path_another_feature_group_owns(self, tmp_path):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer_a = FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer_a)
        client.messages.clear()
        config_b = _config(strategy="FULL_LOAD", featureGroupName="bob_examples")
        with pytest.raises(m._MailSyncError, match="alice_examples"):
            _run(tmp_path, client, config_b, FakeWriter(), execution_id="8")
        attachment = writer_a.table["a"]["attachments"][0]
        assert (tmp_path / attachment.removeprefix(PROJECT_ROOT + "/")).exists()

    def test_the_next_full_load_deletes_what_a_failed_cleanup_left(
        self, tmp_path, monkeypatch
    ):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer = FakeWriter()
        config = _config(strategy="FULL_LOAD")
        _run(tmp_path, client, config, writer)
        left = tmp_path / "Resources" / "mail" / "day=2026-10-20" / "a"
        client.messages.clear()
        rmtree = m.shutil.rmtree

        def fail(path, *args, **kwargs):
            if "day=" not in str(path):
                return rmtree(path, *args, **kwargs)
            raise PermissionError(path)

        monkeypatch.setattr(m.shutil, "rmtree", fail)
        with pytest.raises(PermissionError):
            _run(tmp_path, client, config, writer, execution_id="8")
        assert writer.table == {}
        assert left.is_dir()
        monkeypatch.setattr(m.shutil, "rmtree", rmtree)
        _run(tmp_path, client, config, writer, execution_id="9")
        assert not left.parent.exists()

    def test_a_full_load_skips_a_leftover_directory_already_gone(
        self, tmp_path, monkeypatch
    ):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer = FakeWriter()
        config = _config(strategy="FULL_LOAD")
        _run(tmp_path, client, config, writer)
        client.messages.clear()
        rmtree = m.shutil.rmtree

        def fail(path, *args, **kwargs):
            if "day=" not in str(path):
                return rmtree(path, *args, **kwargs)
            raise PermissionError(path)

        monkeypatch.setattr(m.shutil, "rmtree", fail)
        with pytest.raises(PermissionError):
            _run(tmp_path, client, config, writer, execution_id="8")
        monkeypatch.setattr(m.shutil, "rmtree", rmtree)
        rmtree(tmp_path / "Resources" / "mail" / "day=2026-10-20")
        _run(tmp_path, client, config, writer, execution_id="9")

    def test_an_interrupted_first_full_load_still_owns_its_path(
        self, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(m, "UPSERT_BATCH", 2)
        messages = [
            _message(str(i), DAY1 - i * m.WINDOW_MS, attachments=[("x.bin", b"1")])
            for i in range(5)
        ]
        client = FakeGmail(messages)
        client.fail_ids.add("0")
        writer_a = FakeWriter()
        with pytest.raises(m._MailSyncError):
            _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer_a)
        assert writer_a.table
        client.fail_ids.clear()
        client.messages.clear()
        config_b = _config(strategy="FULL_LOAD", featureGroupName="bob_examples")
        with pytest.raises(m._MailSyncError, match="alice_examples"):
            _run(tmp_path, client, config_b, FakeWriter(), execution_id="8")
        attachment = next(iter(writer_a.table.values()))["attachments"][0]
        assert (tmp_path / attachment.removeprefix(PROJECT_ROOT + "/")).exists()

    def test_an_unreadable_state_does_not_release_the_path(self, tmp_path):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer_a = FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer_a)
        target = tmp_path / "Resources" / "mail"
        for state in target.rglob("[0-9]*.json"):
            state.write_text("{")
        config_b = _config(strategy="FULL_LOAD", featureGroupName="bob_examples")
        with pytest.raises(m._MailSyncError, match="alice_examples"):
            _run(tmp_path, client, config_b, FakeWriter(), execution_id="8")
        assert (target / "day=2026-10-20" / "a" / "x.bin").exists()

    def test_a_path_whose_owner_cannot_be_told_is_refused(self, tmp_path):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), FakeWriter())
        target = tmp_path / "Resources" / "mail"
        (target / m.OWNER_FILE).write_text("{")
        with pytest.raises(m._MailSyncError, match="cannot be read"):
            _run(
                tmp_path,
                client,
                _config(strategy="FULL_LOAD"),
                FakeWriter(),
                execution_id="8",
            )
        (target / m.OWNER_FILE).unlink()
        for state in target.rglob("[0-9]*.json"):
            state.unlink()
        with pytest.raises(m._MailSyncError, match="cannot tell"):
            _run(
                tmp_path,
                client,
                _config(strategy="FULL_LOAD"),
                FakeWriter(),
                execution_id="9",
            )

    @pytest.mark.parametrize(
        "entry", ["/elsewhere", "day=2026-10-20/..", "../outside/x", "day=../x"]
    )
    def test_a_full_load_deletes_only_attachment_directories(self, tmp_path, entry):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer = FakeWriter()
        config = _config(strategy="FULL_LOAD")
        _run(tmp_path, client, config, writer)
        target = tmp_path / "Resources" / "mail"
        outside = tmp_path / "elsewhere"
        outside.mkdir()
        (outside / "keep.txt").write_text("keep")
        for path in target.rglob("[0-9]*.json"):
            state = json.loads(path.read_text())
            state["stale_dirs"] = [entry.replace("/elsewhere", str(outside))]
            path.write_text(json.dumps(state))
        with pytest.raises(m._MailSyncError, match="Not deleting"):
            _run(tmp_path, client, config, writer, execution_id="8")
        assert (outside / "keep.txt").exists()

    def test_a_row_with_an_unexpected_day_is_not_deleted_from(self, tmp_path):
        client = FakeGmail([_message("a", DAY1, attachments=[("x.bin", b"1")])])
        writer = FakeWriter()
        config = _config(strategy="FULL_LOAD")
        _run(tmp_path, client, config, writer)
        writer.table["a"]["day"] = "../../elsewhere"
        client.messages.clear()
        with pytest.raises(m._MailSyncError, match="Not deleting"):
            _run(tmp_path, client, config, writer, execution_id="8")
        assert "a" in writer.table

    def test_incremental_after_a_full_load_continues_from_its_cursor(self, tmp_path):
        client, writer = FakeGmail([_message("a", DAY1)]), FakeWriter()
        _run(tmp_path, client, _config(strategy="FULL_LOAD"), writer)
        client.add(_message("b", NOW_MS + HOUR))
        assert (
            _run(
                tmp_path, client, _config(), writer, execution_id="8", now_ms=LATER
            ).copied
            == 1
        )
        assert sorted(writer.table) == ["a", "b"]

    def test_a_full_load_replaces_the_cursor_of_other_labels(self, tmp_path):
        client = FakeGmail([_message("a", DAY1), _message("b", DAY2, labels=["SENT"])])
        writer = FakeWriter()
        _run(tmp_path, client, _config(), writer)
        sent = {"labels": ["SENT"]}
        _run(tmp_path, client, _config(strategy="FULL_LOAD", **sent), writer, "8")
        assert sorted(writer.table) == ["b"]
        assert _run(tmp_path, client, _config(**sent), writer, "9").copied == 0


class TestLease:
    def _lease(self, tmp_path, holder, since):
        (tmp_path / "Resources").mkdir()
        lease = tmp_path / "Resources" / "mail.__lease__"
        lease.write_text(json.dumps({"holder": holder, "since": since}))
        return lease

    def test_a_running_holder_keeps_the_mailbox(self, tmp_path):
        self._lease(tmp_path, "5", NOW_MS)
        with pytest.raises(m._MailSyncError, match="Another sync"):
            _run(
                tmp_path,
                FakeGmail([_message("a", DAY1)]),
                _config(),
                FakeWriter(),
                is_running=lambda h: h == "5",
            )

    def test_a_finished_holder_is_taken_over(self, tmp_path):
        lease = self._lease(tmp_path, "5", NOW_MS)
        result = _run(
            tmp_path, FakeGmail([_message("a", DAY1)]), _config(), FakeWriter()
        )
        assert result.copied == 1
        assert not lease.exists()

    def test_an_unverifiable_holder_is_taken_over_only_when_old(self, tmp_path):
        lease = self._lease(tmp_path, "local-x", NOW_MS - 1000)
        client = FakeGmail([_message("a", DAY1)])
        with pytest.raises(m._MailSyncError):
            _run(tmp_path, client, _config(), FakeWriter(), is_running=lambda h: None)
        lease.write_text(
            json.dumps(
                {
                    "holder": "local-x",
                    "since": NOW_MS - source_sync.UNVERIFIABLE_LEASE_MS - 1,
                }
            )
        )
        result = _run(
            tmp_path, client, _config(), FakeWriter(), is_running=lambda h: None
        )
        assert result.copied == 1

    def test_a_running_holder_without_progress_fails_the_run(self, tmp_path):
        self._lease(tmp_path, "5", NOW_MS - source_sync.STALLED_LEASE_MS - 1)
        with pytest.raises(m._MailSyncError, match="has recorded no progress") as e:
            _run(
                tmp_path,
                FakeGmail([_message("a", DAY1)]),
                _config(),
                FakeWriter(),
                is_running=lambda h: h == "5",
            )
        assert not isinstance(e.value, m._LeaseHeld)

    def test_the_holder_records_progress_per_window(self, tmp_path):
        (tmp_path / "Resources").mkdir()
        lease_path = tmp_path / "Resources" / "mail.__lease__"
        progress = []
        touch = m._Lease._touch

        def record(lease, force=False):
            touch(lease, force)
            progress.append(json.loads(lease_path.read_text())["progress"])

        m._Lease._touch = record
        try:
            _run(tmp_path, FakeGmail([_message("a", DAY1)]), _config(), FakeWriter())
        finally:
            m._Lease._touch = touch
        assert progress and not lease_path.exists()

    def test_progress_rewrites_the_lease_in_place_at_most_once_a_minute(self, tmp_path):
        (tmp_path / "Resources").mkdir()
        target = tmp_path / "Resources" / "mail"
        clock = [NOW_MS / 1000]
        with m._Lease(target, "1", lambda h: False, clock=lambda: clock[0]) as lease:
            inode = lease._path.stat().st_ino
            clock[0] += 10
            lease._touch()
            assert json.loads(lease._path.read_text())["progress"] == NOW_MS
            clock[0] += source_sync.LEASE_TOUCH_INTERVAL_S
            lease._touch()
            assert json.loads(lease._path.read_text())["progress"] == int(
                clock[0] * 1000
            )
            clock[0] += 1
            lease._touch(force=True)
            assert json.loads(lease._path.read_text())["progress"] == int(
                clock[0] * 1000
            )
            # Rewritten in place: never a moment without a lease file for another run to create.
            assert lease._path.stat().st_ino == inode

    def test_a_removed_lease_fails_the_run_at_its_next_progress(self, tmp_path):
        (tmp_path / "Resources").mkdir()
        target = tmp_path / "Resources" / "mail"
        with (
            pytest.raises(m._MailSyncError, match="was removed while this run held it"),
            m._Lease(
                target, "1", lambda h: False, clock=lambda: NOW_MS / 1000
            ) as lease,
        ):
            lease._path.unlink()
            lease._touch(force=True)

    @pytest.mark.parametrize("age_s, held", [(10, True), (120, False)])
    def test_an_unreadable_lease_is_held_while_its_holder_can_still_be_writing_it(
        self, tmp_path, age_s, held
    ):
        (tmp_path / "Resources").mkdir()
        lease = tmp_path / "Resources" / "mail.__lease__"
        lease.write_text("")
        created = NOW_MS / 1000 - age_s
        os.utime(lease, (created, created))
        client = FakeGmail([_message("a", DAY1)])
        if held:
            with pytest.raises(m._LeaseHeld):
                _run(tmp_path, client, _config(), FakeWriter())
        else:
            assert _run(tmp_path, client, _config(), FakeWriter()).copied == 1

    def test_a_run_releases_only_its_own_claim(self, tmp_path):
        (tmp_path / "Resources").mkdir()
        target = tmp_path / "Resources" / "mail"
        lease = m._Lease(target, "1", lambda h: False, clock=lambda: NOW_MS / 1000)
        with lease:
            lease._path.write_text(json.dumps({"holder": "2", "since": NOW_MS}))
        assert json.loads(lease._path.read_text())["holder"] == "2"

    def test_a_takeover_that_lost_the_race_gives_the_new_claim_back(self, tmp_path):
        (tmp_path / "Resources").mkdir()
        target = tmp_path / "Resources" / "mail"
        winner = {"holder": "2", "since": NOW_MS, "progress": NOW_MS}
        lease = m._Lease(target, "3", lambda h: h == "2", clock=lambda: NOW_MS / 1000)
        lease._path.write_text(json.dumps(winner))
        read = lease._read
        stale_once = [{"holder": "1", "since": NOW_MS - 1000}]

        def stale_first(path):
            # What this run read before run 2 took the stale lease over and claimed it.
            return stale_once.pop() if stale_once else read(path)

        lease._read = stale_first
        assert lease._take_over_stale() is False
        assert json.loads(lease._path.read_text()) == winner
        assert [p.name for p in target.parent.iterdir()] == ["mail.__lease__"]


class _FakeFeatureGroup:
    def __init__(self, id=None):
        self.id = id
        self.description = None
        self.inserts = []
        self.removals = []
        self.saved = None

    def insert(self, frame, wait):
        self.inserts.append((frame, wait))

    def remove_rows(self, frame, storage):
        self.removals.append((frame, storage))

    def save(self, features):
        self.saved = features


class TestFeatureGroup:
    def test_the_writer_sends_typed_columns(self):
        fg = _FakeFeatureGroup(1)
        row = g._parse_message(_message("a", DAY1), None, PROJECT_ROOT)
        m._FeatureGroupWriter(fg)._upsert([row])
        frame, wait = fg.inserts[0]
        assert list(frame.columns) == [name for name, _ in m.COLUMNS]
        assert str(frame["internal_date"].dtype).endswith(", UTC]")
        assert frame["internal_date"][0].year == 2026
        assert str(frame["size_estimate"].dtype) == "Int64"
        assert frame["to_addresses"][0] == ["alice@example.com"]
        assert wait is True

    def test_removals_match_on_the_merge_keys(self):
        fg = _FakeFeatureGroup(1)
        row = g._parse_message(_message("a", DAY1), None, PROJECT_ROOT)
        key = {k: row[k] for k in ("message_id", "internal_date", "day")}
        m._FeatureGroupWriter(fg)._remove([key])
        frame, storage = fg.removals[0]
        assert list(frame.columns) == ["message_id", "internal_date", "day"]
        assert str(frame["internal_date"].dtype).endswith(", UTC]")
        assert frame["internal_date"][0].timestamp() * 1000 == DAY1
        assert storage == "offline"

    def test_a_batch_without_any_cc_or_bcc_keeps_the_feature_group_types(self):
        from hsfs.engine import python

        fg = _FakeFeatureGroup(1)
        rows = [g._parse_message(_message(i, DAY1), None, PROJECT_ROOT) for i in "ab"]
        assert all(r["bcc_addresses"] == [] for r in rows)
        for row in rows:
            row["date_header"] = None
        m._FeatureGroupWriter(fg)._upsert(rows)
        features = python.Engine._parse_schema_feature_group(
            None, fg.inserts[0][0], "DELTA"
        )
        assert {f.name: f.type for f in features} == dict(m.COLUMNS)

    def test_an_isolated_upsert_runs_in_a_child_process(self, tmp_path, mocker):
        fg = _FakeFeatureGroup(1)
        fg.name, fg.version = "alice_examples", 1
        rows = [g._parse_message(_message(i, DAY1), None, PROJECT_ROOT) for i in "ab"]
        sent = {}

        def write_from_file(name, version, path, remove):
            # The child reads the rows the parent wrote, before the parent removes them.
            with open(path) as f:
                ids = [json.loads(line)["message_id"] for line in f]
            sent.update(name=name, version=version, remove=remove, ids=ids)

        def child(argv):
            exec(argv[2], {})
            return mocker.MagicMock(returncode=0)

        mocker.patch.object(m, "_write_from_file", side_effect=write_from_file)
        run = mocker.patch.object(m.subprocess, "run", side_effect=child)
        m._FeatureGroupWriter(fg, isolated=True, scratch=tmp_path)._upsert(rows)
        assert run.call_args.args[0][0] == m.sys.executable
        assert sent == {
            "name": "alice_examples",
            "version": 1,
            "remove": False,
            "ids": ["a", "b"],
        }
        assert fg.inserts == [] and list(tmp_path.iterdir()) == []

    def test_a_child_killed_for_memory_fails_the_run(self, tmp_path, mocker):
        fg = _FakeFeatureGroup(1)
        fg.name, fg.version = "alice_examples", 1
        mocker.patch.object(
            m.subprocess, "run", return_value=mocker.MagicMock(returncode=-9)
        )
        row = g._parse_message(_message("a", DAY1), None, PROJECT_ROOT)
        with pytest.raises(m._MailSyncError, match="running out of memory"):
            m._FeatureGroupWriter(fg, isolated=True, scratch=tmp_path)._upsert([row])

    def test_the_child_upserts_the_rows_of_its_file(self, tmp_path, mocker):
        import hopsworks

        fg = _FakeFeatureGroup(1)
        project = mocker.MagicMock()
        project.get_feature_store.return_value.get_feature_group.return_value = fg
        mocker.patch.object(hopsworks, "login", return_value=project)
        rows_path = tmp_path / "rows.jsonl"
        row = g._parse_message(_message("a", DAY1), None, PROJECT_ROOT)
        rows_path.write_text(json.dumps(row) + "\n")
        m._write_from_file("alice_examples", 1, str(rows_path), False)
        frame, wait = fg.inserts[0]
        assert list(frame["message_id"]) == ["a"] and wait is True
        project.get_feature_store.return_value.get_feature_group.assert_called_once_with(
            "alice_examples", version=1
        )

    def test_a_new_feature_group_is_created_with_the_full_schema(self, mocker):
        fg = _FakeFeatureGroup()
        fs = mocker.MagicMock()
        fs.get_or_create_feature_group.return_value = fg
        assert (
            m._feature_group(fs, "alice_examples", "alice@example.com", "Gmail", 7)
            is fg
        )
        kwargs = fs.get_or_create_feature_group.call_args.kwargs
        assert kwargs["name"] == "alice_examples"
        assert kwargs["description"].endswith("(sync of data source 7)")
        assert kwargs["primary_key"] == ["message_id"]
        assert kwargs["partition_key"] == ["day"]
        assert kwargs["event_time"] == "internal_date"
        assert kwargs["time_travel_format"] == "DELTA"
        assert kwargs["online_enabled"] is False
        assert [(f.name, f.type) for f in fg.saved] == list(m.COLUMNS)

    def test_a_feature_group_the_sync_created_is_reused(self, mocker):
        fg = _FakeFeatureGroup(5)
        fg.description = "Emails of alice@example.com, copied by its Gmail sync job (sync of data source 7)"
        fs = mocker.MagicMock()
        fs.get_or_create_feature_group.return_value = fg
        m._feature_group(fs, "alice_examples", "alice@example.com", "Gmail", 7)
        assert fg.saved is None

    @pytest.mark.parametrize(
        "description",
        [
            None,
            "Customer churn features",
            "Emails of bob@example.com, copied by its Outlook sync job (sync of data source 8)",
        ],
    )
    def test_a_feature_group_the_sync_did_not_create_is_refused(
        self, mocker, description
    ):
        fg = _FakeFeatureGroup(5)
        fg.description = description
        fs = mocker.MagicMock()
        fs.get_or_create_feature_group.return_value = fg
        with pytest.raises(m._MailSyncError, match="was not created by the sync"):
            m._feature_group(fs, "alice_examples", "alice@example.com", "Gmail", 7)
        assert fg.saved is None


class _Response:
    def __init__(self, status, body=None, headers=None):
        self.status_code = status
        self._body = body or {}
        self.headers = headers or {}

    def json(self):
        return self._body


class _Session:
    def __init__(self, responses):
        self.responses = list(responses)
        self.auth_headers = []

    def get(self, url, params=None, headers=None, timeout=None, stream=False):
        self.auth_headers.append(headers["Authorization"])
        return self.responses.pop(0)


def _rate_limited(reason):
    return _Response(403, {"error": {"code": 403, "errors": [{"reason": reason}]}})


class TestGmailClient:
    def _client(self, responses, tokens=("t1", "t2")):
        issued = list(tokens)
        sleeps = []
        session = _Session(responses)
        client = g._GmailClient(
            "alice@example.com",
            lambda: (issued.pop(0), NOW_MS + 3_600_000),
            session=session,
            sleep=sleeps.append,
            clock=lambda: NOW_MS / 1000,
        )
        return client, session, sleeps

    def test_rate_limits_are_retried_and_retry_after_is_honoured(self):
        client, sleeps = self._clocked_client(
            [
                _rate_limited("userRateLimitExceeded"),
                _Response(429, headers={"Retry-After": "7"}),
                _Response(503),
                _Response(200, {"id": "a"}),
            ]
        )
        assert client._get_raw_message("a") == {"id": "a"}
        assert sleeps[1] == 7.0
        assert len(sleeps) == 3

    def _clocked_client(self, responses):
        sleeps = []
        client = g._GmailClient(
            "alice@example.com",
            lambda: ("t", None),
            session=_Session(responses),
            sleep=sleeps.append,
            clock=lambda: NOW_MS / 1000 + sum(sleeps),
        )
        return client, sleeps

    def test_rate_limits_are_retried_until_gmail_serves_the_request(self):
        # 50 throttles at the 64s cap is about 50 minutes of backoff, inside MAX_THROTTLED_S.
        throttled = [_rate_limited("rateLimitExceeded")] * 50
        client, sleeps = self._clocked_client([*throttled, _Response(200, {"id": "a"})])
        assert client._get_raw_message("a") == {"id": "a"}
        assert len(sleeps) == 50
        assert max(sleeps) <= m.MAX_RATE_LIMIT_BACKOFF_S + 1

    def test_a_request_throttled_past_the_cap_fails(self):
        throttled = [_rate_limited("rateLimitExceeded")] * 200
        client, sleeps = self._clocked_client([*throttled, _Response(200, {"id": "a"})])
        with pytest.raises(m._MailSyncError, match="throttled the sync for over 60"):
            client._get_raw_message("a")
        assert sum(sleeps) + m.MAX_RATE_LIMIT_BACKOFF_S + 1 > m.MAX_THROTTLED_S

    def test_a_throttled_request_holds_back_a_concurrent_one(self):
        clock = [NOW_MS / 1000]
        sleeps = []
        client = g._GmailClient(
            "alice@example.com",
            lambda: ("t", None),
            session=_Session([_Response(200, {"id": "b"})]),
            sleep=sleeps.append,
            clock=lambda: clock[0],
        )
        client._pause(3, None)
        client._get_raw_message("b")
        assert len(sleeps) == 1
        assert 8 <= sleeps[0] <= 9

    def test_server_errors_keep_the_attempt_count(self):
        client, sleeps = self._clocked_client([_Response(503)] * 100)
        with pytest.raises(m._MailSyncError, match="HTTP 503"):
            client._get_raw_message("a")
        assert len(sleeps) == m.MAX_ATTEMPTS - 1

    def test_throttling_is_logged_once_per_interval(self, caplog):
        caplog.set_level(logging.INFO)
        client, _, _ = self._client(
            [_rate_limited("rateLimitExceeded")] * 3 + [_Response(200, {"id": "a"})]
        )
        client._get_raw_message("a")
        lines = [
            r.getMessage() for r in caplog.records if "throttling" in r.getMessage()
        ]
        assert lines == [
            "Gmail is throttling the sync (HTTP 403 rateLimitExceeded); 1 retries so far"
        ]

    def test_a_forbidden_mailbox_is_not_retried(self):
        client, _, sleeps = self._client([_rate_limited("insufficientPermissions")])
        with pytest.raises(m._MailSyncError, match="403: insufficientPermissions"):
            client._get_raw_message("a")
        assert sleeps == []

    def test_an_expired_token_is_renewed_once(self):
        client, session, _ = self._client([_Response(401), _Response(200, {"id": "a"})])
        assert client._get_raw_message("a") == {"id": "a"}
        assert session.auth_headers == ["Bearer t1", "Bearer t2"]

    def test_listing_follows_pages(self):
        client, _, _ = self._client(
            [
                _Response(200, {"messages": [{"id": "a"}], "nextPageToken": "p2"}),
                _Response(200, {"messages": [{"id": "b"}]}),
            ]
        )
        assert list(client._list_message_ids("q", [])) == ["a", "b"]

    def test_a_deleted_message_is_none(self):
        client, _, _ = self._client([_Response(404)])
        assert client._get_raw_message("a") is None


def test_logs_carry_no_message_content_or_credentials(tmp_path, caplog):
    caplog.set_level(logging.DEBUG)
    client = FakeGmail(
        [_message("a", DAY1, subject="Secret subject", body="Secret body")]
    )
    _run(tmp_path, client, _config(), FakeWriter())
    assert "Secret" not in caplog.text
    assert "bob@example.com" not in caplog.text


def test_the_scheduler_argument_is_ignored(tmp_path, monkeypatch):
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path / "missing"))
    with pytest.raises(m._MailSyncError, match="HopsFS mount"):
        g._main(
            [
                "--config",
                "Resources/jobs/x/gmail_sync.json",
                "-start_time",
                "2026-10-25T12:00:00Z",
            ]
        )


def test_a_run_that_finds_another_one_syncing_does_nothing(tmp_path, monkeypatch):
    import hopsworks

    config = tmp_path / "Resources" / "jobs" / "x" / "gmail_sync.json"
    config.parent.mkdir(parents=True)
    config.write_text(
        json.dumps(
            {
                "schemaVersion": 2,
                "jobName": "x",
                "connectorId": 42,
                "connectorName": "inbox",
                "featureGroupName": "alice_examples",
                "path": "Resources/mail",
            }
        )
    )
    monkeypatch.setenv("HOPSFS_MOUNT", str(tmp_path))
    connector = type("C", (), {"id": 42, "type": "GMAIL", "mailbox": "a@b.c"})()
    data_source = type("D", (), {"storage_connector": connector})()
    fs = type("F", (), {"get_data_source": lambda self, name: data_source})()
    project = type("P", (), {"name": "mail", "get_feature_store": lambda self: fs})()
    monkeypatch.setattr(hopsworks, "login", lambda: project)
    monkeypatch.setattr(m, "_feature_group", lambda *a: None)

    class HeldRun:
        def __init__(self, *a):
            pass

        def _run(self):
            raise m._LeaseHeld("Another sync of this mailbox is running")

    monkeypatch.setattr(m, "_SyncRun", HeldRun)
    g._main(["--config", "Resources/jobs/x/gmail_sync.json"])


def test_configs_from_before_the_feature_group_are_refused():
    with pytest.raises(m._MailSyncError, match="save the sync job again"):
        m._SyncConfig.from_json({"schemaVersion": 1})
