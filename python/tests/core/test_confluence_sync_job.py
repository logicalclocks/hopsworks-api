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

import io
import json
import logging
import traceback
import unicodedata
from dataclasses import dataclass, field

import pytest
import requests
from hsfs.core import confluence_sync_job as c
from hsfs.core import mail_sync_job as m
from hsfs.core import source_sync
from requests.adapters import BaseAdapter


NOW_MS = 1_780_000_000_000
DAY = c.DAY_MS
PATH = "Resources/confluence/wiki_pages"
PREFIX = f"/Projects/p/{PATH}"
SITE = "https://example.atlassian.net"


# region Fakes


@dataclass
class FakeContent:
    id: str
    space: str
    content_type: str = "page"
    version: int = 1
    title: str = ""
    parent: str | None = None
    parent_type: str | None = "page"
    body: str = "<p>text</p>"
    labels: list[str] = field(default_factory=list)
    # (id, title, version, bytes)
    attachments: list[tuple[str, str, int, bytes]] = field(default_factory=list)
    created_ms: int = NOW_MS - 30 * DAY
    current: bool = True


class FakeConfluence:
    """An in-memory Confluence site, read the way a sync run reads one through `_Source`."""

    def __init__(self, *spaces: str):
        self.spaces = {
            key: c._Space(str(i + 100), key, f"{key} space")
            for i, key in enumerate(spaces)
        }
        self.content: dict[str, FakeContent] = {}
        self.folders: dict[str, tuple[str, str | None, str | None]] = {}
        self.denied: set[str] = set()
        self.broken_listing: set[str] = set()
        # Page ids whose attachments Confluence answers without showing all of them.
        self.incomplete_attachments: set[str] = set()
        # Called with the space key once its listing has been read, to change the site in the middle of a scan.
        self.after_listing = lambda key: None
        self.fetched: list[str] = []
        self.downloads: list[str] = []

    def add(self, content_id: str, space: str, **kwargs) -> FakeContent:
        item = FakeContent(content_id, space, **kwargs)
        item.title = item.title or f"Page {content_id}"
        self.content[content_id] = item
        return item

    def _web_base(self):
        return SITE + "/wiki"

    def _space(self, key):
        if key in self.denied:
            raise source_sync._SyncError("Confluence returned HTTP 403: FORBIDDEN")
        return self.spaces.get(key)

    def _listing(self, space, content_type):
        items = [
            i
            for i in list(self.content.values())
            if i.space == space.key and i.content_type == content_type and i.current
        ]
        for n, item in enumerate(items):
            if space.key in self.broken_listing and n == 1:
                raise source_sync._SyncError("Confluence returned HTTP 404: unknown")
            yield c._Listed(
                item.id,
                content_type,
                space.key,
                item.version,
                item.title,
                item.parent,
                item.parent_type if item.parent else None,
            )
        if content_type == "page":
            self.after_listing(space.key)

    def _page(self, item):
        return c._Page(
            id=item.id,
            content_type=item.content_type,
            space_key=item.space,
            title=item.title,
            version=item.version,
            created_ms=item.created_ms,
            updated_ms=item.created_ms + item.version,
            author_id="acc1",
            last_modified_by_id="acc2",
            web_url=f"{SITE}/wiki/spaces/{item.space}/pages/{item.id}",
            body_storage=item.body,
            parent_id=item.parent,
            parent_type=item.parent_type if item.parent else None,
        )

    def _fetch(self, refs, spaces):
        self.fetched += [i for i, _ in refs]
        return [
            self._page(self.content[i])
            for i, t in refs
            if i in self.content
            and self.content[i].current
            and self.content[i].space in spaces
            and self.content[i].content_type == t
        ]

    def _current(self, refs, spaces):
        return {
            i
            for i, _ in refs
            if i in self.content
            and self.content[i].current
            and self.content[i].space in spaces
        }

    def _labels(self, page):
        return list(self.content[page.id].labels)

    def _attachments(self, page):
        if page.id in self.incomplete_attachments:
            raise c._Incomplete(
                f"Confluence answered the attachments of page {page.id} with a broken link"
            )
        return [
            c._Attachment(
                a_id, title, version, len(data), f"{page.id}:{a_id}:{version}"
            )
            for a_id, title, version, data in self.content[page.id].attachments
        ]

    def _download(self, attachment, target):
        self.downloads.append(attachment.download)
        page_id, a_id, _ = attachment.download.split(":")
        data = next(d for i, _, _, d in self.content[page_id].attachments if i == a_id)
        target.write_bytes(data)
        return True

    def _folder(self, folder_id):
        return self.folders.get(folder_id)

    def _names(self, account_ids):
        return {i: f"User {i}" for i in account_ids}


class FakeWriter:
    """The pages feature group, in memory."""

    def __init__(self):
        self.rows: dict[str, dict] = {}
        self.upserts: list[list[str]] = []
        self.removes: list[list[str]] = []
        self.compactions = 0
        self.fail_next_upsert = False

    def _upsert(self, rows):
        if self.fail_next_upsert:
            self.fail_next_upsert = False
            raise source_sync._SyncError("Upserting failed with exit code 137")
        for row in rows:
            self.rows[row["page_id"]] = dict(row)
        self.upserts.append(sorted(r["page_id"] for r in rows))

    def _remove(self, keys):
        for key in keys:
            assert self.rows[key["page_id"]]["created_at"] == key["created_at"]
            del self.rows[key["page_id"]]
        self.removes.append(sorted(k["page_id"] for k in keys))

    def _index(self):
        return {
            i: c._Indexed(
                content_type=r["content_type"],
                space_key=r["space_key"],
                space_name=r["space_name"],
                ancestor_ids=list(r["ancestor_ids"]),
                ancestor_titles=list(r["ancestor_titles"]),
                version=r["version"],
                created_ms=r["created_at"],
                attachments=list(r["attachments"]),
            )
            for i, r in self.rows.items()
        }

    def _compact(self):
        self.compactions += 1


def _config(**overrides):
    values = {
        "schemaVersion": 1,
        "jobName": "wiki_confluence_sync",
        "connectorId": 7,
        "connectorName": "wiki",
        "featureGroupName": "wiki_pages",
        "path": PATH,
        "spaces": ["ENG"],
        "includeBlogPosts": True,
        "includeAttachments": True,
        "syncMode": "INCREMENTAL",
        "fullRefreshDays": 7,
    }
    values.update(overrides)
    return c._SyncConfig.from_json(values)


def _identity(**overrides):
    values = {
        "deployment": "CLOUD",
        "base_url": SITE,
        "connector_id": 7,
        "feature_group": "wiki_pages",
        "path": PATH,
        "cloud_id": "c1",
    }
    values.update(overrides)
    return c._SyncState(**values)


def _run(tmp_path, source, writer, now_ms=NOW_MS, identity=None, **config):
    (tmp_path / "Resources").mkdir(exist_ok=True)
    return c._SyncRun(
        _config(**config),
        identity or _identity(),
        source,
        writer,
        tmp_path,
        "/Projects/p",
        "wiki_confluence_sync/1",
        lambda holder: False,
        clock=lambda: now_ms / 1000,
    )._run()


def _site():
    """ENG with a home page, a child with an attachment, a grandchild, and a blog post."""
    site = FakeConfluence("ENG", "OPS")
    site.add("1", "ENG", title="Home")
    site.add(
        "2",
        "ENG",
        title="Design",
        parent="1",
        body='<p>See</p><ac:image><ri:attachment ri:filename="diagram.png" /></ac:image>',
        labels=["spec", "arch"],
        attachments=[("att5", "diagram.png", 1, b"png-bytes")],
    )
    site.add("3", "ENG", title="Details", parent="2")
    site.add("4", "ENG", content_type="blogpost", title="News")
    return site


def _file(tmp_path, page_id, att_id, version, name):
    return tmp_path / PATH / page_id / att_id / str(version) / name


# endregion

# region Sync runs


def test_a_first_run_copies_every_page_with_its_place_labels_and_files(tmp_path):
    site, writer = _site(), FakeWriter()

    result = _run(tmp_path, site, writer)

    assert (result.listed, result.upserted, result.removed, result.full) == (
        4,
        4,
        0,
        True,
    )
    design = writer.rows["2"]
    assert [name for name, _ in c.COLUMNS] == list(design)
    assert (design["space_key"], design["space_name"], design["content_type"]) == (
        "ENG",
        "ENG space",
        "page",
    )
    assert (design["ancestor_ids"], design["ancestor_titles"]) == (["1"], ["Home"])
    assert writer.rows["3"]["ancestor_titles"] == ["Home", "Design"]
    assert design["labels"] == ["arch", "spec"]
    assert (design["author"], design["last_modified_by"]) == ("User acc1", "User acc2")
    path = f"{PREFIX}/2/att5/1/diagram.png"
    assert design["attachments"] == [path]
    assert _file(tmp_path, "2", "att5", 1, "diagram.png").read_bytes() == b"png-bytes"
    assert f"![diagram.png]({path})" in design["body"]
    assert writer.rows["4"]["content_type"] == "blogpost"
    owner = json.loads((tmp_path / PATH / source_sync.OWNER_FILE).read_text())
    assert owner == {"connector_id": 7, "feature_group": "wiki_pages"}


def test_an_unchanged_run_upserts_nothing(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.fetched.clear()

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert (result.full, result.upserted, result.rechecked, result.removed) == (
        False,
        0,
        0,
        0,
    )
    assert site.fetched == [] and len(writer.upserts) == 1


def test_a_new_version_is_fetched_alone(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.content["3"].version = 2
    site.content["3"].body = "<p>new</p>"

    _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert writer.upserts[-1] == ["3"]
    assert writer.rows["3"]["body"] == "new"


def test_renaming_a_page_refetches_the_pages_below_it(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.content["2"].title, site.content["2"].version = "Architecture", 2

    _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert writer.upserts[-1] == ["2", "3"]
    assert writer.rows["3"]["ancestor_titles"] == ["Home", "Architecture"]


def test_folders_are_named_in_the_page_tree(tmp_path):
    site, writer = FakeConfluence("ENG"), FakeWriter()
    site.folders["f9"] = ("Runbooks", "1", "page")
    site.add("1", "ENG", title="Home")
    site.add("2", "ENG", title="Restart", parent="f9", parent_type="folder")

    _run(tmp_path, site, writer)

    assert (writer.rows["2"]["ancestor_ids"], writer.rows["2"]["ancestor_titles"]) == (
        ["1", "f9"],
        ["Home", "Runbooks"],
    )


def test_a_move_between_folders_the_token_cannot_read_is_fetched(tmp_path):
    site, writer = FakeConfluence("ENG"), FakeWriter()
    site.add("2", "ENG", title="Restart", parent="f1", parent_type="folder")
    _run(tmp_path, site, writer)
    site.content["2"].parent = "f2"

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert result.upserted == 1
    row = writer.rows["2"]
    assert (row["parent_id"], row["ancestor_ids"], row["ancestor_titles"]) == (
        "f2",
        ["f2"],
        [None],
    )


@pytest.mark.parametrize("spaces", [["ENG", "OPS"], ["OPS", "ENG"]])
def test_a_move_between_selected_spaces_keeps_the_row(tmp_path, spaces):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer, spaces=spaces)
    created = writer.rows["3"]["created_at"]
    site.content["3"].space = "OPS"

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000, spaces=spaces)

    assert result.removed == 0 and writer.removes == []
    assert (writer.rows["3"]["space_key"], writer.rows["3"]["created_at"]) == (
        "OPS",
        created,
    )


def test_a_page_moved_into_a_space_already_listed_is_kept(tmp_path):
    site, writer = _site(), FakeWriter()
    site.content["3"].space = "OPS"
    _run(tmp_path, site, writer, spaces=["ENG", "OPS"])

    def move(key):
        if key == "ENG":
            site.content["3"].space = "ENG"

    site.after_listing = move
    result = _run(
        tmp_path, site, writer, now_ms=NOW_MS + 3600_000, spaces=["ENG", "OPS"]
    )

    assert (result.rechecked, result.removed) == (1, 0)
    assert writer.rows["3"]["space_key"] == "ENG"


def test_a_page_listed_in_two_spaces_is_asked_about(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer, spaces=["ENG", "OPS"])

    def move(key):
        if key == "ENG":
            site.content["3"].space = "OPS"

    site.after_listing = move
    result = _run(
        tmp_path, site, writer, now_ms=NOW_MS + 3600_000, spaces=["ENG", "OPS"]
    )

    assert (result.rechecked, result.removed) == (1, 0)
    assert writer.rows["3"]["space_key"] == "OPS"


def test_a_move_out_of_the_selection_removes_the_row_and_its_files(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.content["2"].space = "OPS"

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert (result.rechecked, result.removed) == (1, 1)
    assert "2" not in writer.rows
    assert not (tmp_path / PATH / "2").exists()


def test_deleted_and_archived_pages_are_removed(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    del site.content["4"]
    site.content["3"].current = False

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert result.removed == 2 and writer.removes == [["3", "4"]]


def test_a_listing_that_breaks_off_removes_nothing(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    del site.content["4"]
    site.content["1"].version = 2
    site.broken_listing.add("ENG")

    with pytest.raises(
        source_sync._SyncError, match="Could not list every page of ENG"
    ):
        _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert writer.removes == [] and "4" in writer.rows
    assert writer.upserts[-1] == ["1"]


def test_a_space_the_token_cannot_read_fails_and_keeps_its_rows(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.denied.add("ENG")

    with pytest.raises(source_sync._SyncError, match="ENG"):
        _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert len(writer.rows) == 4 and writer.removes == []


def test_a_space_removed_from_the_job_is_removed_from_the_copy(tmp_path):
    site, writer = _site(), FakeWriter()
    site.add("9", "OPS", title="Oncall")
    _run(tmp_path, site, writer, spaces=["ENG", "OPS"])

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000, spaces=["OPS"])

    assert result.full and result.removed == 4
    assert set(writer.rows) == {"9"}


def test_an_empty_space_copies_nothing(tmp_path):
    writer = FakeWriter()

    result = _run(tmp_path, FakeConfluence("ENG"), writer)

    assert (result.listed, result.upserted) == (0, 0) and writer.upserts == []


def test_blog_posts_can_be_left_out(tmp_path):
    site, writer = _site(), FakeWriter()

    _run(tmp_path, site, writer, includeBlogPosts=False)

    assert "4" not in writer.rows and len(writer.rows) == 3


def test_blog_posts_left_out_after_a_run_with_them_are_removed(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.fetched.clear()

    result = _run(
        tmp_path, site, writer, now_ms=NOW_MS + 3600_000, includeBlogPosts=False
    )

    assert (result.rechecked, result.removed) == (0, 1)
    assert writer.removes == [["4"]] and set(writer.rows) == {"1", "2", "3"}
    assert "4" not in site.fetched


def test_changed_options_force_a_full_fetch(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)

    result = _run(
        tmp_path, site, writer, now_ms=NOW_MS + 3600_000, includeAttachments=False
    )

    assert result.full and result.upserted == 4
    assert writer.rows["2"]["attachments"] == []
    assert not _file(tmp_path, "2", "att5", 1, "diagram.png").exists()


@pytest.mark.parametrize(("days", "full"), [(1, False), (7, True), (8, True)])
def test_an_incremental_run_fetches_everything_after_full_refresh_days(
    tmp_path, days, full
):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + days * DAY)

    assert result.full is full
    assert result.upserted == (4 if full else 0)


def test_full_load_fetches_every_page_each_run(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer, syncMode="FULL_LOAD")

    result = _run(
        tmp_path, site, writer, now_ms=NOW_MS + 3600_000, syncMode="FULL_LOAD"
    )

    assert result.full and result.upserted == 4


def test_a_label_change_arrives_with_the_full_refresh(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.content["2"].labels = ["spec"]

    _run(tmp_path, site, writer, now_ms=NOW_MS + DAY)
    assert writer.rows["2"]["labels"] == ["arch", "spec"]
    _run(tmp_path, site, writer, now_ms=NOW_MS + 7 * DAY)
    assert writer.rows["2"]["labels"] == ["spec"]


def test_a_page_keeps_the_creation_time_it_was_first_copied_with(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    first = writer.rows["2"]["created_at"]
    site.content["2"].created_ms += 1234
    site.content["2"].version = 2

    _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert writer.rows["2"]["created_at"] == first


def test_a_copy_from_another_source_is_refused(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)

    with pytest.raises(source_sync._SyncError, match="another Confluence site"):
        _run(
            tmp_path,
            site,
            writer,
            now_ms=NOW_MS + 3600_000,
            identity=_identity(base_url="https://other.atlassian.net"),
        )


def test_an_unreadable_state_makes_a_full_fetch(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    states = tmp_path / PATH / c.STATE_DIR
    for state in states.iterdir():
        state.write_text("{")

    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert result.full and result.upserted == 4


def test_a_path_another_sync_owns_is_refused(tmp_path):
    (tmp_path / PATH).mkdir(parents=True)
    (tmp_path / PATH / source_sync.OWNER_FILE).write_text(
        json.dumps({"connector_id": 8, "feature_group": "other"})
    )

    with pytest.raises(source_sync._SyncError, match="another sync"):
        _run(tmp_path, _site(), FakeWriter())


def test_a_path_holding_unknown_files_is_refused(tmp_path):
    (tmp_path / PATH).mkdir(parents=True)
    (tmp_path / PATH / "notes.txt").write_text("mine")

    with pytest.raises(source_sync._SyncError, match="cannot tell"):
        _run(tmp_path, _site(), FakeWriter())


def test_a_held_lease_is_reported(tmp_path):
    (tmp_path / "Resources" / "confluence").mkdir(parents=True)
    lease = tmp_path / (PATH + source_sync.LEASE_SUFFIX)
    lease.write_text(
        json.dumps({"holder": "other_job/5", "since": NOW_MS, "progress": NOW_MS})
    )
    run = c._SyncRun(
        _config(),
        _identity(),
        _site(),
        FakeWriter(),
        tmp_path,
        "/Projects/p",
        "wiki_confluence_sync/6",
        lambda holder: holder == "other_job/5",
        clock=lambda: NOW_MS / 1000,
    )

    with pytest.raises(source_sync._LeaseHeld):
        run._run()


def test_a_failed_upsert_leaves_files_the_next_run_reuses(tmp_path):
    site, writer = _site(), FakeWriter()
    writer.fail_next_upsert = True

    with pytest.raises(source_sync._SyncError, match="137"):
        _run(tmp_path, site, writer)
    assert _file(tmp_path, "2", "att5", 1, "diagram.png").exists()

    _run(tmp_path, site, writer, now_ms=NOW_MS + 60_000)

    assert len(writer.rows) == 4 and len(site.downloads) == 1


def test_a_new_attachment_version_replaces_the_file_after_the_commit(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.content["2"].attachments = [("att5", "diagram.png", 2, b"v2")]
    site.content["2"].version = 2

    _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert writer.rows["2"]["attachments"] == [f"{PREFIX}/2/att5/2/diagram.png"]
    assert _file(tmp_path, "2", "att5", 2, "diagram.png").read_bytes() == b"v2"
    assert not (tmp_path / PATH / "2" / "att5" / "1").exists()


def test_obsolete_files_of_a_run_that_died_after_its_commit_are_deleted_next_time(
    tmp_path, monkeypatch
):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.content["2"].attachments = [("att5", "diagram.png", 2, b"v2")]
    site.content["2"].version = 2
    real_delete = c._SyncRun._delete

    def die(self, relative):
        raise OSError("pod killed")

    monkeypatch.setattr(c._SyncRun, "_delete", die)
    with pytest.raises(OSError):
        _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)
    assert writer.rows["2"]["attachments"] == [f"{PREFIX}/2/att5/2/diagram.png"]
    assert _file(tmp_path, "2", "att5", 1, "diagram.png").exists()

    monkeypatch.setattr(c._SyncRun, "_delete", real_delete)
    _run(tmp_path, site, writer, now_ms=NOW_MS + 7200_000)

    assert not _file(tmp_path, "2", "att5", 1, "diagram.png").exists()


def test_a_full_fetch_deletes_files_no_row_lists(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    stray = _file(tmp_path, "2", "att7", 1, "left.bin")
    stray.parent.mkdir(parents=True)
    stray.write_bytes(b"x")

    _run(tmp_path, site, writer, now_ms=NOW_MS + DAY)
    assert stray.exists()
    _run(tmp_path, site, writer, now_ms=NOW_MS + 7 * DAY)
    assert not stray.exists()
    assert _file(tmp_path, "2", "att5", 1, "diagram.png").exists()


def test_a_full_fetch_leaves_files_outside_the_attachment_layout(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    foreign = [
        _file(tmp_path, "2", "att5", "v_1", "notes.txt"),
        _file(tmp_path, "2", "att5", "v1", "notes.txt"),
        _file(tmp_path, "2", "att5", 1, " notes.txt"),
    ]
    partial = _file(tmp_path, "2", "att7", 1, f".{'0' * 32}.part")
    for path in [*foreign, partial]:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x")

    _run(tmp_path, site, writer, now_ms=NOW_MS + 7 * DAY)

    assert all(path.exists() for path in foreign)
    assert not partial.exists()


def test_recorded_deletions_outside_the_attachment_layout_are_skipped(tmp_path, caplog):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    outside = tmp_path / "outside.txt"
    absolute = tmp_path / "Resources" / "absolute.txt"
    for path in (outside, absolute):
        path.write_text("keep")
    states = tmp_path / PATH / c.STATE_DIR
    latest = max(
        (p for p in states.iterdir() if p.suffix == ".json"), key=lambda p: int(p.stem)
    )
    state = json.loads(latest.read_text())
    state["cleanup"] = [
        "../../../outside.txt",
        str(absolute),
        "2/att5/1/../../../../../outside.txt",
        7,
    ]
    latest.write_text(json.dumps(state))

    with caplog.at_level(logging.WARNING):
        _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert outside.read_text() == "keep" and absolute.read_text() == "keep"
    assert "Skipped 4 recorded deletions" in caplog.text
    assert _file(tmp_path, "2", "att5", 1, "diagram.png").exists()


def test_a_page_whose_attachments_cannot_be_listed_whole_keeps_its_last_copy(
    tmp_path,
):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    before = dict(writer.rows["2"])
    site.content["2"].version, site.content["2"].body = 2, "<p>new</p>"
    site.incomplete_attachments.add("2")

    with pytest.raises(
        source_sync._SyncError, match="labels or attachments of 1 pages"
    ):
        _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert writer.rows["2"] == before and writer.removes == []
    assert _file(tmp_path, "2", "att5", 1, "diagram.png").exists()

    site.incomplete_attachments.clear()
    _run(tmp_path, site, writer, now_ms=NOW_MS + 7200_000)

    assert (writer.rows["2"]["version"], writer.rows["2"]["body"]) == (2, "new")
    assert writer.rows["2"]["attachments"] == before["attachments"]


def test_a_full_fetch_with_a_page_left_incomplete_is_repeated(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.incomplete_attachments.add("2")

    with pytest.raises(source_sync._SyncError, match="next run fetches them again"):
        _run(tmp_path, site, writer, now_ms=NOW_MS + 7 * DAY)
    site.incomplete_attachments.clear()
    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 7 * DAY + 3600_000)

    assert result.full and result.upserted == 4


def test_attachments_over_the_limit_are_counted_not_written(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "MAX_ATTACHMENT_BYTES", 4)
    site, writer = _site(), FakeWriter()

    result = _run(tmp_path, site, writer)

    assert writer.rows["2"]["attachments"] == []
    assert (
        writer.rows["2"]["attachments_skipped"] == 1 and result.attachments_skipped == 1
    )


def test_attachment_names_become_names_hopsfs_can_store(tmp_path):
    site, writer = FakeConfluence("ENG"), FakeWriter()
    decomposed = unicodedata.normalize("NFD", "Résumé.pdf")
    site.add(
        "1",
        "ENG",
        attachments=[
            ("att1", "Résumé.pdf", 1, b"a"),
            ("att2", decomposed, 1, b"b"),
            ("att3", "📈 chart.png", 1, b"c"),
            ("att4", "x" * 300 + ".txt", 1, b"d"),
        ],
    )

    _run(tmp_path, site, writer)

    names = [p.rsplit("/", 1)[1] for p in writer.rows["1"]["attachments"]]
    assert names[:2] == ["Résumé.pdf", "Résumé.pdf"]
    assert names[2] == "_ chart.png"
    assert (
        names[3].endswith(".txt")
        and len(names[3].encode()) <= source_sync.MAX_FILENAME_LENGTH
    )
    for name in names:
        name.encode("latin-1")


@pytest.mark.parametrize(
    "name",
    [
        "a" * 199 + " " + "b" * 10,
        "a" * 199 + "." + "b" * 20,
        "a" * 198 + " ." + "b" * 20,
        "é" * 99 + "x " + "y" * 10,
        "x" + "é" * 100 + " tail",
        "a" * 190 + " " * 20 + ".txt",
        "x" * 300 + ".txt",
    ],
)
def test_a_name_cut_at_the_byte_limit_is_stable(name):
    safe = source_sync._safe_name(name)

    assert source_sync._safe_name(safe) == safe
    assert len(safe.encode()) <= source_sync.MAX_FILENAME_LENGTH
    assert not safe.endswith((" ", "."))


def test_the_table_is_compacted_every_24_writing_runs(tmp_path):
    site, writer = _site(), FakeWriter()
    for run in range(24):
        site.content["1"].version = run + 1
        _run(tmp_path, site, writer, now_ms=NOW_MS + run * 3600_000)

    assert writer.compactions == 1


# endregion

# region Configuration and frames


def test_an_unknown_configuration_version_is_refused():
    with pytest.raises(source_sync._SyncError, match="save the sync job again"):
        _config(schemaVersion=2)


def test_a_configuration_without_spaces_is_refused():
    with pytest.raises(source_sync._SyncError, match="no spaces"):
        _config(spaces=[])


@pytest.mark.parametrize("epoch_ms", [0, 1, 999, NOW_MS + 123, 1_700_000_000_001])
def test_the_event_time_survives_the_round_trip_through_the_table(epoch_ms):
    frame = c._frame(
        [
            {
                **dict.fromkeys((n for n, _ in c.COLUMNS)),
                "page_id": "1",
                "created_at": epoch_ms,
                "labels": [],
                "ancestor_ids": [],
                "ancestor_titles": [],
                "attachments": [],
                "version": 1,
                "attachments_skipped": 0,
            }
        ]
    )
    assert c._datetime_ms(frame["created_at"].iloc[0].to_pydatetime()) == epoch_ms
    assert str(frame["labels"].dtype).startswith("list<item: string>")
    assert str(frame["version"].dtype) == "Int32"


def test_unpaired_surrogates_are_replaced():
    assert c._clean("a\ud800b") == "a?b"


# endregion

# region Body conversion


def _md(storage, paths=None):
    return c._to_markdown(storage, paths or {}, SITE + "/wiki", "ENG")


def test_code_macros_become_fenced_code():
    markdown = _md(
        '<ac:structured-macro ac:name="code"><ac:parameter ac:name="language">python</ac:parameter>'
        '<ac:plain-text-body><![CDATA[def f(x):\n    return x < 2 and "a&b"]]></ac:plain-text-body>'
        "</ac:structured-macro>"
    )
    assert markdown == '```python\ndef f(x):\n    return x < 2 and "a&b"\n```'


def test_panels_become_quotes_and_other_macros_their_body():
    markdown = _md(
        '<ac:structured-macro ac:name="info"><ac:rich-text-body><p>Careful</p></ac:rich-text-body></ac:structured-macro>'
        '<ac:structured-macro ac:name="expand"><ac:parameter ac:name="title">More</ac:parameter>'
        "<ac:rich-text-body><p>Hidden</p>"
        '<ac:structured-macro ac:name="noformat"><ac:plain-text-body><![CDATA[raw]]></ac:plain-text-body></ac:structured-macro>'
        "</ac:rich-text-body></ac:structured-macro>"
        '<ac:structured-macro ac:name="toc" />'
    )
    assert "> Careful" in markdown
    assert "Hidden" in markdown and "```\nraw\n```" in markdown
    assert "More" not in markdown and "toc" not in markdown


def test_status_lozenges_keep_their_label():
    markdown = _md(
        "<table><tbody><tr><th>Step</th><th>State</th></tr><tr><td><p>Deploy</p></td><td><p>"
        '<ac:structured-macro ac:name="status"><ac:parameter ac:name="colour">Green</ac:parameter>'
        '<ac:parameter ac:name="title">DONE</ac:parameter></ac:structured-macro>'
        '</p></td></tr></tbody></table><p><ac:structured-macro ac:name="status" /></p>'
    )
    assert "| Deploy | [DONE] |" in markdown
    assert "Green" not in markdown and "[]" not in markdown


def test_links_point_at_confluence_or_the_copied_files():
    markdown = _md(
        '<p><ac:link><ri:page ri:content-title="Other page" /><ac:plain-text-link-body><![CDATA[other]]></ac:plain-text-link-body></ac:link> '
        '<ac:link><ri:page ri:space-key="OPS" ri:content-title="Runbook" /></ac:link> '
        '<ac:link><ri:attachment ri:filename="spec.pdf" /></ac:link> '
        '<a href="https://example.com/x">site</a></p>',
        {"spec.pdf": f"{PREFIX}/1/att2/1/spec.pdf"},
    )
    assert f"[other]({SITE}/wiki/display/ENG/Other+page)" in markdown
    assert f"[Runbook]({SITE}/wiki/display/OPS/Runbook)" in markdown
    assert f"[spec.pdf]({PREFIX}/1/att2/1/spec.pdf)" in markdown
    assert "[site](https://example.com/x)" in markdown


def test_tasks_tables_and_emoticons():
    markdown = _md(
        "<ac:task-list><ac:task><ac:task-status>incomplete</ac:task-status><ac:task-body>do it</ac:task-body></ac:task>"
        "<ac:task><ac:task-status>complete</ac:task-status><ac:task-body>done</ac:task-body></ac:task></ac:task-list>"
        "<table><tbody><tr><th>A</th><th>B</th></tr><tr><td><p>1</p></td><td><p>2</p></td></tr></tbody></table>"
        '<p>ok <ac:emoticon ac:name="tick" ac:emoji-fallback="✅" /> my_var</p>'
    )
    assert "- [ ] do it" in markdown and "- [x] done" in markdown
    assert "| A | B |" in markdown and "| 1 | 2 |" in markdown
    assert "ok ✅ my_var" in markdown


def test_a_body_that_cannot_be_converted_keeps_its_row(tmp_path, monkeypatch):
    site, writer = _site(), FakeWriter()

    def broken(*args):
        raise RuntimeError("secret page text")

    monkeypatch.setattr(c, "_to_markdown", broken)
    result = _run(tmp_path, site, writer)

    assert result.unconverted == 4
    assert writer.rows["1"]["body"] is None and writer.rows["1"]["body_storage"]


# endregion

# region Confluence clients


class _Response:
    def __init__(self, status, body=None, headers=None, content=b""):
        self.status_code = status
        self._body = body
        self.headers = headers or {}
        self.content = content

    def json(self):
        if self._body is None:
            raise ValueError("no body")
        return self._body

    def iter_content(self, size):
        yield from (
            self.content[i : i + size] for i in range(0, len(self.content), size)
        )

    def close(self):
        pass


class _Session:
    """Answers requests from a table of URL to responses, recording each request."""

    def __init__(self, routes):
        self.routes = {url: list(answers) for url, answers in routes.items()}
        self.requests = []
        self.follows_redirects = []

    def _answer(self, method, url, params, headers, json_body, allow_redirects):
        query = "&".join(f"{k}={v}" for k, v in (params or {}).items())
        full = f"{url}?{query}" if query else url
        self.requests.append((method, full, headers, json_body))
        self.follows_redirects.append(allow_redirects)
        answers = self.routes.get(full)
        if not answers:
            raise AssertionError(f"unexpected request {method} {full}")
        return answers.pop(0) if len(answers) > 1 else answers[0]

    def get(
        self,
        url,
        params=None,
        headers=None,
        timeout=None,
        stream=False,
        allow_redirects=True,
    ):
        return self._answer("GET", url, params, headers, None, allow_redirects)

    def post(
        self,
        url,
        params=None,
        headers=None,
        timeout=None,
        stream=False,
        json=None,
        allow_redirects=True,
    ):
        return self._answer("POST", url, params, headers, json, allow_redirects)


def _cloud(routes, base=SITE, sleeps=None):
    session = _Session(routes)
    client = c._ConfluenceClient(
        base,
        lambda: ("Basic abc", None),
        session=session,
        sleep=(sleeps.append if sleeps is not None else lambda s: None),
        clock=lambda: NOW_MS / 1000,
        media_host=c.CLOUD_MEDIA_HOST,
    )
    return c._CloudSource(client, SITE), session


class _Adapter(BaseAdapter):
    """Answers each URL from `routes` with `(status, location, body)`, or raises the exception given, recording every request's URL and Authorization header."""

    def __init__(self, routes):
        super().__init__()
        self.routes = routes
        self.seen = []

    def send(self, request, **kwargs):
        self.seen.append((request.url, request.headers.get("Authorization")))
        answer = self.routes[request.url]
        if isinstance(answer, Exception):
            raise answer
        status, location, body = answer
        response = requests.Response()
        response.request, response.url, response.status_code = (
            request,
            request.url,
            status,
        )
        if location:
            response.headers["Location"] = location
        response.raw = io.BytesIO(body)
        return response

    def close(self):
        pass


def _over_http(routes, base=SITE, media_host=c.CLOUD_MEDIA_HOST):
    """A client on a real requests session whose transport answers from `routes`, so redirects behave as in a job."""
    adapter = _Adapter(routes)
    session = requests.Session()
    session.trust_env = False
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    client = c._ConfluenceClient(
        base,
        lambda: ("Basic abc", None),
        session=session,
        sleep=lambda s: None,
        media_host=media_host,
    )
    return client, adapter


def _item(i, version=1, parent=None, space_id="100"):
    return {
        "id": str(i),
        "title": f"Page {i}",
        "spaceId": space_id,
        "parentId": parent,
        "parentType": "page" if parent else None,
        "authorId": "acc1",
        "createdAt": "2026-01-02T03:04:05.678Z",
        "version": {
            "number": version,
            "createdAt": "2026-02-02T00:00:00.000Z",
            "authorId": "acc2",
        },
        "_links": {"webui": f"/spaces/ENG/pages/{i}"},
    }


def test_cloud_listing_follows_next_links_on_its_own_base():
    eng = c._Space("100", "ENG", "Engineering")
    source, session = _cloud(
        {
            f"{SITE}/wiki/api/v2/spaces/100/pages?status=current&limit=250": [
                _Response(
                    200,
                    {
                        "results": [_item(1)],
                        "_links": {
                            "next": "/wiki/api/v2/spaces/100/pages?cursor=b",
                            "base": "https://elsewhere.example/wiki",
                        },
                    },
                )
            ],
            f"{SITE}/wiki/api/v2/spaces/100/pages?cursor=b": [
                _Response(200, {"results": [_item(2, parent="1")], "_links": {}})
            ],
        }
    )

    listed = list(source._listing(eng, "page"))

    assert [(i.id, i.parent_id, i.parent_type) for i in listed] == [
        ("1", None, None),
        ("2", "1", "page"),
    ]
    assert all(h["Authorization"] == "Basic abc" for _, _, h, _ in session.requests)


def test_cloud_listing_through_the_gateway():
    gateway = "https://api.atlassian.com/ex/confluence/c1"
    eng = c._Space("100", "ENG", "Engineering")
    source, session = _cloud(
        {
            f"{gateway}/wiki/api/v2/spaces/100/blogposts?status=current&limit=250": [
                _Response(
                    200,
                    {
                        "results": [_item(5)],
                        "_links": {
                            "next": "/wiki/api/v2/spaces/100/blogposts?cursor=z"
                        },
                    },
                )
            ],
            f"{gateway}/wiki/api/v2/spaces/100/blogposts?cursor=z": [
                _Response(200, {"results": [], "_links": {}})
            ],
        },
        base=gateway,
    )

    assert [i.id for i in source._listing(eng, "blogpost")] == ["5"]


@pytest.mark.parametrize(
    "next_link",
    [
        "https://elsewhere.example/wiki/api/v2/x",
        "/wiki/api/v2/spaces/100/pages?status=current&limit=250",
    ],
)
def test_cloud_listing_refuses_a_link_elsewhere_or_a_repeated_one(next_link):
    eng = c._Space("100", "ENG", "Engineering")
    first = f"{SITE}/wiki/api/v2/spaces/100/pages?status=current&limit=250"
    source, _ = _cloud(
        {
            first: [
                _Response(200, {"results": [_item(1)], "_links": {"next": next_link}})
            ]
        }
    )
    if next_link.startswith("/"):
        source._client._session.routes[f"{SITE}{next_link}"] = [
            _Response(200, {"results": [], "_links": {"next": next_link}})
        ]

    with pytest.raises(source_sync._SyncError, match="broken link"):
        list(source._listing(eng, "page"))


def test_cloud_listing_refuses_an_item_without_a_version():
    eng = c._Space("100", "ENG", "Engineering")
    source, _ = _cloud(
        {
            f"{SITE}/wiki/api/v2/spaces/100/pages?status=current&limit=250": [
                _Response(200, {"results": [{"id": "1"}], "_links": {}})
            ]
        }
    )
    with pytest.raises(source_sync._SyncError, match="without an id or version"):
        list(source._listing(eng, "page"))


def test_cloud_fetch_asks_for_250_ids_at_once_and_skips_the_missing():
    spaces = {"ENG": c._Space("100", "ENG", "Engineering")}
    query = "id=1,2,3&status=current&limit=250&body-format=storage"
    moved = _item(3, space_id="999")
    source, session = _cloud(
        {
            f"{SITE}/wiki/api/v2/pages?{query}": [
                _Response(
                    200,
                    {
                        "results": [
                            {**_item(1), "body": {"storage": {"value": "<p>a</p>"}}},
                            moved,
                        ]
                    },
                )
            ]
        }
    )

    pages = source._fetch([("1", "page"), ("2", "page"), ("3", "page")], spaces)

    assert [p.id for p in pages] == ["1"]
    page = pages[0]
    assert (page.body_storage, page.version, page.created_ms) == (
        "<p>a</p>",
        1,
        1767323045678,
    )
    assert page.web_url == f"{SITE}/wiki/spaces/ENG/pages/1"


CLOUD_FETCH = (
    f"{SITE}/wiki/api/v2/pages?id=1&status=current&limit=250&body-format=storage"
)


def _fetched(**overrides):
    item = {**_item(1), "body": {"storage": {"value": "<p>a</p>"}}, **overrides}
    return {k: v for k, v in item.items() if v is not None}


@pytest.mark.parametrize(
    "item",
    [
        _fetched(version=None),
        _fetched(version={"createdAt": "2026-02-02T00:00:00.000Z"}),
        _fetched(createdAt=None),
        _fetched(body=None),
        _fetched(body={"storage": {}}),
    ],
)
def test_cloud_fetch_refuses_a_page_without_its_version_creation_time_or_body(item):
    source, _ = _cloud({CLOUD_FETCH: [_Response(200, {"results": [item]})]})

    with pytest.raises(c._Incomplete, match="page 1 without"):
        source._fetch([("1", "page")], ENG)


def test_cloud_fetch_keeps_an_empty_body():
    item = _fetched(body={"storage": {"value": ""}})
    source, _ = _cloud({CLOUD_FETCH: [_Response(200, {"results": [item]})]})

    (page,) = source._fetch([("1", "page")], ENG)

    assert (page.body_storage, page.version) == ("", 1)


RECHECK = f"{SITE}/wiki/api/v2/pages?id=1,2&status=current&limit=250"
ENG = {"ENG": c._Space("100", "ENG", "Engineering")}


@pytest.mark.parametrize(
    "answer",
    [
        _Response(404),
        _Response(200, {"size": 0}),
        _Response(200, {"results": [{"id": "1"}]}),
        _Response(
            200, {"results": [_item(1)], "_links": {"next": "https://x.example/n"}}
        ),
    ],
)
def test_cloud_recheck_fails_on_an_answer_that_does_not_show_every_id(answer):
    source, _ = _cloud({RECHECK: [answer]})

    with pytest.raises(source_sync._SyncError):
        source._current([("1", "page"), ("2", "page")], ENG)


@pytest.mark.parametrize("space_id", ["100", "999"])
def test_cloud_recheck_fails_on_an_id_it_did_not_ask_for(space_id):
    answer = {"results": [_item(9, space_id=space_id)]}
    source, _ = _cloud({RECHECK: [_Response(200, answer)]})

    with pytest.raises(c._Incomplete, match="did not ask for"):
        source._current([("1", "page"), ("2", "page")], ENG)


def test_cloud_recheck_follows_the_continuation():
    next_link = "/wiki/api/v2/pages?id=1,2&status=current&limit=250&cursor=n2"
    source, _ = _cloud(
        {
            RECHECK: [
                _Response(200, {"results": [_item(1)], "_links": {"next": next_link}})
            ],
            f"{SITE}{next_link}": [_Response(200, {"results": [_item(2)]})],
        }
    )

    assert source._current([("1", "page"), ("2", "page")], ENG) == {"1", "2"}


def test_cloud_recheck_refuses_a_repeated_continuation():
    next_link = "/wiki/api/v2/pages?cursor=n2"
    page = {"results": [_item(1)], "_links": {"next": next_link}}
    source, _ = _cloud(
        {RECHECK: [_Response(200, page)], f"{SITE}{next_link}": [_Response(200, page)]}
    )

    with pytest.raises(source_sync._SyncError, match="broken link"):
        source._current([("1", "page"), ("2", "page")], ENG)


ATTACHMENTS = f"{SITE}/wiki/api/v2/pages/5/attachments"
_ATTACHMENT = {"id": "att9", "title": "a.bin", "version": {"number": 1}}


@pytest.mark.parametrize(
    "second",
    [
        _Response(200, {"results": [], "_links": {"next": "/wiki/api/v2/a?cursor=2"}}),
        _Response(200, {"_links": {}}),
        _Response(404),
        _Response(200, {"results": [{"title": "no id"}]}),
        _Response(200, {"results": [{"id": "att8", "title": "no version"}]}),
    ],
)
def test_cloud_attachments_that_cannot_be_listed_whole_are_incomplete(second):
    source, _ = _cloud(
        {
            f"{ATTACHMENTS}?limit=250": [
                _Response(
                    200,
                    {
                        "results": [_ATTACHMENT],
                        "_links": {"next": "/wiki/api/v2/a?cursor=2"},
                    },
                )
            ],
            f"{SITE}/wiki/api/v2/a?cursor=2": [second],
        }
    )
    page = c._Page("5", "page", "ENG", "Home", 1, 0, None, None, None, None, "")

    with pytest.raises(c._Incomplete):
        source._attachments(page)


@pytest.mark.parametrize("label", [{}, {"name": ""}, {"name": 7}])
def test_cloud_labels_without_a_name_are_incomplete(label):
    source, _ = _cloud(
        {
            f"{SITE}/wiki/api/v2/pages/5/labels?limit=250": [
                _Response(200, {"results": [{"name": "a"}, label]})
            ]
        }
    )
    page = c._Page("5", "page", "ENG", "Home", 1, 0, None, None, None, None, "")

    with pytest.raises(c._Incomplete, match="malformed item"):
        source._labels(page)


def test_cloud_requests_are_retried_after_429():
    sleeps = []
    spaces = {"ENG": c._Space("100", "ENG", "Engineering")}
    url = f"{SITE}/wiki/api/v2/blogposts?id=7&status=current&limit=250"
    source, _ = _cloud(
        {
            url: [
                _Response(429, headers={"Retry-After": "3"}),
                _Response(200, {"results": [_item(7)]}),
            ]
        },
        sleeps=sleeps,
    )

    assert source._current([("7", "blogpost")], spaces) == {"7"}
    assert sleeps == [3.0]


def test_cloud_names_are_asked_for_once_and_a_refusal_is_remembered():
    source, session = _cloud(
        {
            f"{SITE}/wiki/api/v2/users-bulk": [
                _Response(403, {"errors": [{"code": "FORBIDDEN"}]})
            ]
        }
    )

    assert source._names({"acc1"}) == {}
    assert source._names({"acc2"}) == {}
    assert len(session.requests) == 1


def test_cloud_names_keep_the_display_name_only():
    source, session = _cloud(
        {
            f"{SITE}/wiki/api/v2/users-bulk": [
                _Response(
                    200,
                    {
                        "results": [
                            {
                                "accountId": "acc1",
                                "displayName": "Ada",
                                "email": "ada@example.com",
                            }
                        ]
                    },
                )
            ]
        }
    )

    assert source._names({"acc1"}) == {"acc1": "Ada"}
    assert session.requests[0][3] == {"accountIds": ["acc1"]}


def test_a_folder_the_token_cannot_read_has_no_title():
    source, _ = _cloud(
        {f"{SITE}/wiki/api/v2/folders/77": [_Response(403, {"errors": []})]}
    )
    assert source._folder("77") is None


DOWNLOAD = "/wiki/rest/api/content/5/child/attachment/att9/download"
MEDIA = "https://api.media.atlassian.com/file/f1/binary?token=s3cr3t"


def _attachment(download=DOWNLOAD):
    return c._Attachment("att9", "a.bin", 1, 10, download)


def test_an_attachment_redirect_to_the_media_host_carries_no_token(tmp_path):
    client, adapter = _over_http(
        {
            f"{SITE}{DOWNLOAD}": (302, "/wiki/files/att9", b""),
            f"{SITE}/wiki/files/att9": (302, MEDIA, b""),
            MEDIA: (200, None, b"file-bytes"),
        }
    )

    assert c._CloudSource(client, SITE)._download(_attachment(), tmp_path / "a.bin")

    assert (tmp_path / "a.bin").read_bytes() == b"file-bytes"
    assert adapter.seen == [
        (f"{SITE}{DOWNLOAD}", "Basic abc"),
        (f"{SITE}/wiki/files/att9", "Basic abc"),
        (MEDIA, None),
    ]


def test_a_cloud_download_reads_the_listed_version_after_a_new_upload(tmp_path):
    listing = {
        "results": [{"id": "att9", "title": "a.bin", "version": {"number": 2}}],
        "_links": {},
    }
    client, adapter = _over_http(
        {
            f"{ATTACHMENTS}?limit=250": (200, None, json.dumps(listing).encode()),
            f"{SITE}{DOWNLOAD}?version=2": (200, None, b"version 2"),
            f"{SITE}{DOWNLOAD}": (200, None, b"version 3, uploaded since the listing"),
        }
    )
    source = c._CloudSource(client, SITE)
    page = c._Page("5", "page", "ENG", "Home", 1, 0, None, None, None, None, "")

    (attachment,) = source._attachments(page)
    assert source._download(attachment, tmp_path / "a.bin")

    assert (tmp_path / "a.bin").read_bytes() == b"version 2"
    assert adapter.seen[-1] == (f"{SITE}{DOWNLOAD}?version=2", "Basic abc")


def test_an_api_call_does_not_follow_a_redirect():
    client, adapter = _over_http(
        {
            f"{SITE}/wiki/api/v2/pages/1": (302, f"{SITE}/wiki/api/v2/pages/2", b""),
            f"{SITE}/wiki/api/v2/pages/2": (200, None, b"{}"),
        }
    )

    with pytest.raises(source_sync._SyncError, match="HTTP 302"):
        client._get("/wiki/api/v2/pages/1")

    assert [url for url, _ in adapter.seen] == [f"{SITE}/wiki/api/v2/pages/1"]


@pytest.mark.parametrize(
    ("base", "media_host", "location"),
    [
        (SITE, c.CLOUD_MEDIA_HOST, "https://files.example.com/f1?token=s3cr3t"),
        (SITE, c.CLOUD_MEDIA_HOST, "http://api.media.atlassian.com/f1?token=s3cr3t"),
        (SITE, c.CLOUD_MEDIA_HOST, "https://api.media.atlassian.com:8443/f1"),
        ("https://wiki.example.com/confluence", None, MEDIA),
        ("https://wiki.example.com/confluence", None, "/other/a.bin"),
        ("https://wiki.example.com/confluence", None, "/confluencex/a.bin"),
    ],
)
def test_a_download_redirect_off_the_api_base_is_refused(
    tmp_path, base, media_host, location
):
    target = (
        location
        if location.startswith("http")
        else "https://wiki.example.com" + location
    )
    client, adapter = _over_http(
        {f"{base}/download/a.bin": (302, location, b""), target: (200, None, b"x")},
        base=base,
        media_host=media_host,
    )

    with pytest.raises(source_sync._SyncError, match="redirected a download away"):
        client._get("/download/a.bin", to_file=tmp_path / "a.bin")

    assert [url for url, _ in adapter.seen] == [f"{base}/download/a.bin"]
    assert not (tmp_path / "a.bin").exists()


def test_a_download_stops_after_too_many_redirects(tmp_path):
    hops = {f"{SITE}/wiki/r{i}": (302, f"/wiki/r{i + 1}", b"") for i in range(10)}
    client, _ = _over_http(hops)

    with pytest.raises(source_sync._SyncError, match="more than 5 times"):
        client._get("/wiki/r0", to_file=tmp_path / "a.bin")


def test_a_failed_media_download_puts_no_url_in_its_error_or_the_log(tmp_path, caplog):
    client, _ = _over_http(
        {
            f"{SITE}{DOWNLOAD}": (302, MEDIA, b""),
            MEDIA: requests.ConnectionError(
                "HTTPSConnectionPool(host='api.media.atlassian.com', port=443): "
                "Max retries exceeded with url: /file/f1/binary?token=s3cr3t"
            ),
        }
    )

    with (
        caplog.at_level(logging.DEBUG),
        pytest.raises(source_sync._SyncError) as raised,
    ):
        c._CloudSource(client, SITE)._download(_attachment(), tmp_path / "a.bin")

    assert str(raised.value) == "Confluence unreachable: ConnectionError"
    assert raised.value.__cause__ is None and raised.value.__suppress_context__
    text = "".join(traceback.format_exception(raised.value)) + caplog.text
    for secret in ("s3cr3t", "token=", "api.media"):
        assert secret not in text


@pytest.mark.parametrize(
    ("body", "reason"),
    [
        (
            {"errors": [{"code": "INVALID_REQUEST_PARAMETER"}]},
            "INVALID_REQUEST_PARAMETER",
        ),
        ({"errors": [{"code": "see https://evil.example/?token=s3cr3t"}]}, "unknown"),
        ({"statusCode": 400, "message": "No page at /x?token=s3cr3t"}, "400"),
        ({"reason": "Bad Request at /rest/api?os_authType=s3cr3t"}, "unknown"),
        ({"reason": "x" * 65}, "unknown"),
    ],
)
def test_an_error_body_reaches_messages_and_logs_only_as_a_code(caplog, body, reason):
    source, _ = _cloud(
        {
            f"{SITE}/wiki/api/v2/pages/1": [
                _Response(429, body, headers={"Retry-After": "1"}),
                _Response(400, body),
            ]
        }
    )

    with (
        caplog.at_level(logging.INFO),
        pytest.raises(source_sync._SyncError) as raised,
    ):
        source._client._get("/wiki/api/v2/pages/1")

    assert str(raised.value) == f"Confluence returned HTTP 400: {reason}"
    assert f"(HTTP 429 {reason})" in caplog.text
    assert "s3cr3t" not in caplog.text + str(raised.value)


def test_a_download_that_outgrows_the_limit_is_deleted(tmp_path, monkeypatch):
    monkeypatch.setattr(c, "MAX_ATTACHMENT_BYTES", 3)
    path = "/wiki/rest/api/content/5/child/attachment/att9/download"
    source, _ = _cloud({f"{SITE}{path}": [_Response(200, content=b"12345")]})

    written = source._download(
        c._Attachment("att9", "a.bin", 1, None, path), tmp_path / "a.bin"
    )

    assert written is False and not (tmp_path / "a.bin").exists()


def _data_center(routes):
    base = "https://wiki.example.com/confluence"
    session = _Session(routes)
    client = c._ConfluenceClient(base, lambda: ("Bearer pat", None), session=session)
    return c._DataCenterSource(client, base), session


DC = "https://wiki.example.com/confluence"


def test_data_center_listing_pages_by_start_with_the_tree():
    eng = c._Space("1", "ENG", "Engineering")
    params = "spaceKey=ENG&type=page&status=current&expand=version,ancestors"
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content?{params}&start=0&limit=100": [
                _Response(
                    200,
                    {
                        "results": [
                            {
                                "id": "10",
                                "title": "Home",
                                "version": {"number": 3},
                                "ancestors": [],
                            },
                            {
                                "id": "11",
                                "title": "Child",
                                "version": {"number": 1},
                                "ancestors": [{"id": "10", "title": "Home"}],
                            },
                        ],
                        "_links": {"next": "/rest/api/content?start=2"},
                    },
                )
            ],
            f"{DC}/rest/api/content?{params}&start=2&limit=100": [
                _Response(200, {"results": [], "_links": {}})
            ],
        }
    )

    listed = list(source._listing(eng, "page"))

    assert [(i.id, i.version, i.ancestors) for i in listed] == [
        ("10", 3, []),
        ("11", 1, [("10", "Home")]),
    ]


def test_data_center_listing_refuses_an_empty_page_that_says_there_is_more():
    eng = c._Space("1", "ENG", "Engineering")
    params = "spaceKey=ENG&type=page&status=current&expand=version,ancestors"
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content?{params}&start=0&limit=100": [
                _Response(
                    200,
                    {"results": [], "_links": {"next": "/rest/api/content?start=0"}},
                )
            ]
        }
    )
    with pytest.raises(source_sync._SyncError, match="empty page"):
        list(source._listing(eng, "page"))


@pytest.mark.parametrize(
    "next_link", ["/rest/api/content?start=1", {"href": "/rest/api/content?start=1"}]
)
def test_data_center_listing_refuses_a_repeated_or_malformed_continuation(next_link):
    eng = c._Space("1", "ENG", "Engineering")
    params = "spaceKey=ENG&type=page&status=current&expand=version,ancestors"
    home = {"id": "10", "title": "Home", "version": {"number": 1}, "ancestors": []}
    page = {"results": [home], "_links": {"next": next_link}}
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content?{params}&start={start}&limit=100": [
                _Response(200, page)
            ]
            for start in range(3)
        }
    )

    with pytest.raises(c._Incomplete, match="broken link"):
        list(source._listing(eng, "page"))


DC_EXPAND = "body.storage,version,history,ancestors,metadata.labels,space"


def _dc_page(**overrides):
    page = {
        "id": "10",
        "type": "page",
        "status": "current",
        "title": "Home",
        "space": {"key": "ENG"},
        "version": {
            "number": 2,
            "when": "2026-02-02T00:00:00.000Z",
            "by": {"userKey": "u2", "displayName": "Bo"},
        },
        "history": {
            "createdDate": "2026-01-01T00:00:00.000Z",
            "createdBy": {"userKey": "u1", "displayName": "Al"},
        },
        "ancestors": [],
        "body": {"storage": {"value": "<p>x</p>"}},
        "metadata": {"labels": {"results": [{"name": "ops"}]}},
        "_links": {"webui": "/display/ENG/Home"},
    }
    page.update(overrides)
    return page


def test_data_center_fetch_keeps_current_pages_of_selected_spaces():
    spaces = {"ENG": c._Space("1", "ENG", "Engineering")}
    expand = DC_EXPAND
    page = _dc_page()
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content/10?expand={expand}": [_Response(200, page)],
            f"{DC}/rest/api/content/11?expand={expand}": [
                _Response(200, {**page, "id": "11", "status": "trashed"})
            ],
            f"{DC}/rest/api/content/12?expand={expand}": [
                _Response(200, {**page, "id": "12", "space": {"key": "OTHER"}})
            ],
            f"{DC}/rest/api/content/13?expand={expand}": [_Response(404)],
        }
    )

    pages = source._fetch(
        [("10", "page"), ("11", "page"), ("12", "page"), ("13", "page")], spaces
    )

    assert [p.id for p in pages] == ["10"]
    assert (pages[0].labels, pages[0].author, pages[0].last_modified_by) == (
        ["ops"],
        "Al",
        "Bo",
    )
    assert pages[0].web_url == f"{DC}/display/ENG/Home"


@pytest.mark.parametrize(
    "page",
    [
        _dc_page(version={"when": "2026-02-02T00:00:00.000Z"}),
        _dc_page(history={"createdBy": {"userKey": "u1"}}),
        _dc_page(body={}),
        _dc_page(body={"storage": {"value": None}}),
    ],
)
def test_data_center_fetch_refuses_a_page_without_its_version_creation_time_or_body(
    page,
):
    spaces = {"ENG": c._Space("1", "ENG", "Engineering")}
    source, _ = _data_center(
        {f"{DC}/rest/api/content/10?expand={DC_EXPAND}": [_Response(200, page)]}
    )

    with pytest.raises(c._Incomplete, match="content 10 without"):
        source._fetch([("10", "page")], spaces)


def test_data_center_fetch_keeps_an_empty_body():
    spaces = {"ENG": c._Space("1", "ENG", "Engineering")}
    page = _dc_page(body={"storage": {"value": ""}})
    source, _ = _data_center(
        {f"{DC}/rest/api/content/10?expand={DC_EXPAND}": [_Response(200, page)]}
    )

    (fetched,) = source._fetch([("10", "page")], spaces)

    assert (fetched.body_storage, fetched.version) == ("", 2)


def test_data_center_attachments_download_under_the_context_path(tmp_path):
    source, session = _data_center(
        {
            f"{DC}/rest/api/content/10/child/attachment?expand=version&start=0&limit=100": [
                _Response(
                    200,
                    {
                        "results": [
                            {
                                "id": "att3",
                                "title": "a.txt",
                                "version": {"number": 2},
                                "extensions": {"fileSize": 3},
                                "_links": {
                                    "download": "/download/attachments/10/a.txt?version=2"
                                },
                            }
                        ],
                        "_links": {},
                    },
                )
            ],
            f"{DC}/download/attachments/10/a.txt?version=2": [
                _Response(200, content=b"abc")
            ],
        }
    )
    page = c._Page("10", "page", "ENG", "Home", 1, 0, None, None, None, None, "")

    (attachment,) = source._attachments(page)
    assert source._download(attachment, tmp_path / "a.txt") is True
    assert (tmp_path / "a.txt").read_bytes() == b"abc"
    assert session.requests[-1][2]["Authorization"] == "Bearer pat"


@pytest.mark.parametrize(
    "answer",
    [
        _Response(200, {"_links": {}}),
        _Response(200, {"results": [], "_links": {"next": "/rest/api/x?start=0"}}),
        _Response(404),
        _Response(200, {"results": [{"id": "att3", "title": "a.txt"}], "_links": {}}),
        _Response(
            200,
            {
                "results": [
                    {
                        "id": "att3",
                        "title": "a.txt",
                        "_links": {"download": "/download/attachments/10/a.txt"},
                    }
                ],
                "_links": {},
            },
        ),
        _Response(
            200,
            {
                "results": [
                    {"id": "att3", "_links": {"download": "https://x.example/a.txt"}}
                ]
            },
        ),
    ],
)
def test_data_center_attachments_that_cannot_be_listed_whole_are_incomplete(answer):
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content/10/child/attachment?expand=version&start=0&limit=100": [
                answer
            ]
        }
    )
    page = c._Page("10", "page", "ENG", "Home", 1, 0, None, None, None, None, "")

    with pytest.raises(c._Incomplete):
        source._attachments(page)


def test_data_center_recheck_takes_a_page_the_token_may_not_read_as_gone():
    spaces = {"ENG": c._Space("1", "ENG", "Engineering")}
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content/10?expand=space": [_Response(200, _dc_page())],
            f"{DC}/rest/api/content/11?expand=space": [
                _Response(403, {"statusCode": 403})
            ],
            f"{DC}/rest/api/content/12?expand=space": [_Response(404)],
        }
    )

    assert source._current(
        [("10", "page"), ("11", "page"), ("12", "page")], spaces
    ) == {"10"}


@pytest.mark.parametrize(
    "answer",
    [
        {"id": "10", "status": "current"},
        {"id": "10", "status": "current", "space": {}},
        {"id": "10", "space": {"key": "ENG"}},
        {"id": "11", "status": "current", "space": {"key": "ENG"}},
        {"status": "current", "space": {"key": "ENG"}},
    ],
)
def test_data_center_recheck_fails_on_an_answer_without_its_id_status_or_space(
    answer,
):
    spaces = {"ENG": c._Space("1", "ENG", "Engineering")}
    source, _ = _data_center(
        {f"{DC}/rest/api/content/10?expand=space": [_Response(200, answer)]}
    )

    with pytest.raises(c._Incomplete, match="content 10"):
        source._current([("10", "page")], spaces)


def test_data_center_space_the_token_may_not_read_still_fails_the_listing():
    eng = c._Space("1", "ENG", "Engineering")
    params = "spaceKey=ENG&type=page&status=current&expand=version,ancestors"
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content?{params}&start=0&limit=100": [
                _Response(403, {"statusCode": 403})
            ]
        }
    )

    with pytest.raises(source_sync._SyncError, match="HTTP 403"):
        list(source._listing(eng, "page"))


def test_data_center_labels_past_the_first_page_are_read():
    spaces = {"ENG": c._Space("1", "ENG", "Engineering")}
    labels = {
        "results": [{"name": "a"}],
        "_links": {"next": "/rest/api/content/10/label?next=true&limit=1&start=1"},
    }
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content/10?expand={DC_EXPAND}": [
                _Response(200, _dc_page(metadata={"labels": labels}))
            ],
            f"{DC}/rest/api/content/10/label?start=0&limit=100": [
                _Response(
                    200,
                    {
                        "results": [{"name": "a"}, {"name": "b"}],
                        "_links": {"next": "/rest/api/content/10/label?start=2"},
                    },
                )
            ],
            f"{DC}/rest/api/content/10/label?start=2&limit=100": [
                _Response(200, {"results": [{"name": "c"}], "_links": {}})
            ],
        }
    )

    (page,) = source._fetch([("10", "page")], spaces)

    assert source._labels(page) == ["a", "b", "c"]


def test_data_center_labels_with_an_invalid_embedded_entry_are_read_whole():
    spaces = {"ENG": c._Space("1", "ENG", "Engineering")}
    embedded = {"results": [{"name": "a"}, {}]}
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content/10?expand={DC_EXPAND}": [
                _Response(200, _dc_page(metadata={"labels": embedded}))
            ],
            f"{DC}/rest/api/content/10/label?start=0&limit=100": [
                _Response(200, {"results": [{"name": "a"}, {"name": "b"}]})
            ],
        }
    )

    (page,) = source._fetch([("10", "page")], spaces)

    assert page.labels is None
    assert source._labels(page) == ["a", "b"]


@pytest.mark.parametrize("label", [{}, {"name": ""}, {"name": 7}])
def test_data_center_labels_without_a_name_are_incomplete(label):
    source, _ = _data_center(
        {
            f"{DC}/rest/api/content/10/label?start=0&limit=100": [
                _Response(200, {"results": [{"name": "a"}, label]})
            ]
        }
    )
    page = c._Page("10", "page", "ENG", "Home", 1, 0, None, None, None, None, "")

    with pytest.raises(c._Incomplete, match="malformed item"):
        source._labels(page)


@pytest.mark.parametrize(
    ("url", "within"),
    [
        (f"{SITE}/wiki/api/v2/pages", True),
        (SITE, True),
        ("https://example.atlassian.net.evil.com/wiki", False),
        ("https://user@example.atlassian.net/wiki", False),
        ("https://example.atlassian.net@evil.com/wiki", False),
        ("https://example.atlassian.net:8443/wiki", False),
        ("http://example.atlassian.net/wiki", False),
        (f"{SITE}/wiki/../admin", False),
        (f"{SITE}/wiki/%2e%2e/admin", False),
    ],
)
def test_requests_stay_on_the_api_base(url, within):
    assert m._within(url, SITE) is within


def test_a_link_outside_the_gateway_path_is_refused():
    gateway = "https://api.atlassian.com/ex/confluence/c1"
    assert m._within(f"{gateway}/wiki/api/v2/pages", gateway)
    assert not m._within("https://api.atlassian.com/ex/confluence/c2/wiki", gateway)
    assert not m._within("https://api.atlassian.com/ex/confluence/c1x/wiki", gateway)


def test_a_path_that_would_move_the_host_is_refused():
    client = c._ConfluenceClient(
        SITE, lambda: ("Basic abc", None), session=_Session({})
    )
    with pytest.raises(source_sync._SyncError, match="link outside"):
        client._get("@evil.example/wiki/api/v2/pages")


# endregion

# region Deferred removals


def test_turning_attachments_off_while_a_space_is_unreadable_keeps_the_files(
    tmp_path,
):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer, spaces=["ENG", "OPS"])
    site.denied.add("OPS")

    with pytest.raises(source_sync._SyncError, match="removed nothing"):
        _run(
            tmp_path,
            site,
            writer,
            now_ms=NOW_MS + 3600_000,
            spaces=["ENG", "OPS"],
            includeAttachments=False,
        )

    assert _file(tmp_path, "2", "att5", 1, "diagram.png").exists()

    site.denied.clear()
    _run(
        tmp_path,
        site,
        writer,
        now_ms=NOW_MS + 7200_000,
        spaces=["ENG", "OPS"],
        includeAttachments=False,
    )

    assert writer.rows["2"]["attachments"] == []
    assert not _file(tmp_path, "2", "att5", 1, "diagram.png").exists()


def test_a_page_left_incomplete_lets_no_other_page_be_removed(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    site.content["3"].current = False
    site.content["2"].version = 2
    site.incomplete_attachments.add("2")

    with pytest.raises(source_sync._SyncError, match="removed nothing"):
        _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000)

    assert "3" in writer.rows and writer.removes == []

    site.incomplete_attachments.clear()
    result = _run(tmp_path, site, writer, now_ms=NOW_MS + 7200_000)

    assert result.removed == 1 and "3" not in writer.rows


# endregion

# region Feature group ownership


class FakeFeatureGroup:
    def __init__(self, description, fg_id=5):
        self.id = fg_id
        self.description = description
        self.saved = None

    def save(self, features):
        self.saved = features
        self.id = 5


class FakeFeatureStore:
    def __init__(self, existing=None):
        self.existing = existing

    def get_or_create_feature_group(self, name, version, description, **kwargs):
        return self.existing or FakeFeatureGroup(description, fg_id=None)


def _description(site, connector_id=7):
    return f"Pages of Confluence spaces at {site}, copied by its Confluence sync job {m._owner_mark(connector_id)}"


def test_a_new_feature_group_records_its_site_and_data_source():
    fg = c._feature_group(FakeFeatureStore(), "wiki_pages", SITE, 7)

    assert fg.description == _description(SITE)
    assert fg.saved


def test_the_feature_group_of_the_same_site_is_written_into():
    existing = FakeFeatureGroup(_description(SITE.upper() + "/"))

    assert (
        c._feature_group(FakeFeatureStore(existing), "wiki_pages", SITE, 7) is existing
    )


def test_a_feature_group_of_another_site_is_refused_whatever_the_attachments_path():
    # The data source was pointed at another site after its sync job was deleted; a new job's new path holds no
    # state that could tell, so the feature group's own record decides.
    existing = FakeFeatureGroup(_description("https://old.atlassian.net"))

    with pytest.raises(
        source_sync._SyncError,
        match="pages of https://old.atlassian.net, but the data source now reads https://example.atlassian.net",
    ):
        c._feature_group(FakeFeatureStore(existing), "wiki_pages", SITE, 7)

    assert existing.saved is None


def test_a_feature_group_of_another_data_source_is_refused():
    existing = FakeFeatureGroup(_description(SITE, connector_id=8))

    with pytest.raises(source_sync._SyncError, match="not created by the sync"):
        c._feature_group(FakeFeatureStore(existing), "wiki_pages", SITE, 7)


# endregion

# region Attachment owners

DIAGRAM = {"diagram.png": f"{PREFIX}/2/att5/1/diagram.png"}


def test_an_attachment_of_another_page_links_to_that_page_not_to_this_pages_file():
    storage = (
        '<ac:image><ri:attachment ri:filename="diagram.png">'
        '<ri:page ri:content-title="Other page" /></ri:attachment></ac:image>'
        '<p><ac:link><ri:attachment ri:filename="diagram.png">'
        '<ri:page ri:content-title="Other page" ri:space-key="OPS" /></ri:attachment></ac:link></p>'
    )

    markdown = c._to_markdown(storage, DIAGRAM, SITE + "/wiki", "ENG", "Design")

    assert PREFIX not in markdown
    assert f"[diagram.png]({SITE}/wiki/display/ENG/Other+page)" in markdown
    assert f"[diagram.png]({SITE}/wiki/display/OPS/Other+page)" in markdown


def test_an_attachment_naming_this_page_uses_its_copied_file():
    storage = (
        '<ac:image><ri:attachment ri:filename="diagram.png">'
        '<ri:page ri:content-title="Design" /></ri:attachment></ac:image>'
    )

    markdown = c._to_markdown(storage, DIAGRAM, SITE + "/wiki", "ENG", "Design")

    assert f"![diagram.png]({PREFIX}/2/att5/1/diagram.png)" in markdown


def test_an_attachment_of_a_blog_post_keeps_its_name_and_no_link():
    storage = (
        '<ac:image><ri:attachment ri:filename="diagram.png">'
        '<ri:blog-post ri:content-title="News" ri:posting-day="2026/01/02" />'
        "</ri:attachment></ac:image>"
    )

    markdown = c._to_markdown(storage, DIAGRAM, SITE + "/wiki", "ENG", "Design")

    assert markdown == "diagram.png"


# endregion

# region Private hosts


def _addresses(*addresses):
    return lambda host, port, type: [
        (None, None, None, "", (a, port)) for a in addresses
    ]


@pytest.mark.parametrize(
    "address",
    [
        "10.1.2.3",
        "172.20.0.1",
        "192.168.1.1",
        "127.0.0.1",
        "169.254.169.254",
        "0.0.0.0",
        "::1",
        "fe80::1%eth0",
        "fd00::1",
        "fec0::1",
        "::",
        "::ffff:10.0.0.1",
    ],
)
def test_a_host_resolving_to_a_private_address_is_refused(monkeypatch, address):
    monkeypatch.setattr(c.socket, "getaddrinfo", _addresses(address))

    with pytest.raises(c._HostRefused, match="confluence_private_hosts"):
        c._vetted_address("wiki.example", 443, None)


def test_a_private_address_among_public_ones_is_refused(monkeypatch):
    monkeypatch.setattr(
        c.socket, "getaddrinfo", _addresses("93.184.216.34", "10.0.0.5")
    )

    with pytest.raises(c._HostRefused):
        c._vetted_address("wiki.example", 443, None)


def test_a_public_host_is_connected_to_at_the_checked_address(monkeypatch):
    monkeypatch.setattr(
        c.socket, "getaddrinfo", _addresses("93.184.216.34", "93.184.216.35")
    )

    assert c._vetted_address("wiki.example", 443, None) == "93.184.216.34"


def test_the_allowed_private_host_and_only_it_is_connected_to(monkeypatch):
    monkeypatch.setattr(c.socket, "getaddrinfo", _addresses("10.1.2.3"))

    assert c._vetted_address("Wiki.Example", 443, "wiki.example") == "10.1.2.3"
    with pytest.raises(c._HostRefused):
        c._vetted_address("other.example", 443, "wiki.example")


@pytest.fixture
def local_server():
    """An HTTP server on loopback recording the Host header of each request."""
    import http.server
    import threading

    hosts = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            hosts.append(self.headers["Host"])
            body = b"{}"
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server.server_address[1], hosts
    server.shutdown()
    server.server_close()


def _resolving_once(monkeypatch, name, address):
    """Resolves `name` to `address` once and to an unroutable address after, so a second lookup would not reach it."""
    import socket as real_socket

    real = real_socket.getaddrinfo
    lookups = []

    def resolve(host, port, *args, **kwargs):
        if host != name:
            return real(host, port, *args, **kwargs)
        lookups.append(host)
        resolved = address if len(lookups) == 1 else "203.0.113.1"
        return [(real_socket.AF_INET, real_socket.SOCK_STREAM, 6, "", (resolved, port))]

    monkeypatch.setattr(c.socket, "getaddrinfo", resolve)
    return lookups


def test_a_pinned_session_connects_to_the_checked_address_and_sends_the_name(
    monkeypatch, local_server
):
    port, hosts = local_server
    lookups = _resolving_once(monkeypatch, "wiki.example", "127.0.0.1")

    response = c._pinned_session("wiki.example").get(
        f"http://wiki.example:{port}/rest/api/space", timeout=10
    )

    assert response.status_code == 200
    assert hosts == [f"wiki.example:{port}"]
    assert lookups == ["wiki.example"]


def test_a_pinned_session_refuses_a_private_host_before_connecting(
    monkeypatch, local_server
):
    port, hosts = local_server
    _resolving_once(monkeypatch, "wiki.example", "127.0.0.1")

    with pytest.raises(c._HostRefused):
        c._pinned_session(None).get(f"http://wiki.example:{port}/", timeout=10)

    assert hosts == []


def test_the_tls_server_name_stays_the_host_name(monkeypatch, local_server):
    port, _ = local_server
    _resolving_once(monkeypatch, "wiki.example", "127.0.0.1")
    adapter = c._pinned_session("wiki.example").get_adapter("https://wiki.example")
    connection = adapter.poolmanager.pool_classes_by_scheme["https"].ConnectionCls(
        "wiki.example", port
    )

    sock = connection._new_conn()
    try:
        assert sock.getpeername()[0] == "127.0.0.1"
        assert connection.host == "wiki.example"
    finally:
        sock.close()


def test_a_refused_host_fails_the_run_with_its_reason(tmp_path):
    site, writer = _site(), FakeWriter()

    def refused(key):
        raise c._HostRefused("wiki.example resolves to a private address")

    site._space = refused

    with pytest.raises(c._HostRefused, match="private address"):
        _run(tmp_path, site, writer)


# endregion

# region Refresh after a failed run


def test_a_retry_after_a_failed_options_change_fetches_again_and_keeps_the_files(
    tmp_path,
):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer, spaces=["ENG", "OPS"])
    site.denied.add("OPS")
    with pytest.raises(source_sync._SyncError, match="removed nothing"):
        _run(
            tmp_path,
            site,
            writer,
            now_ms=NOW_MS + 3600_000,
            spaces=["ENG", "OPS"],
            includeAttachments=False,
        )
    site.denied.clear()

    result = _run(
        tmp_path, site, writer, now_ms=NOW_MS + 7200_000, spaces=["ENG", "OPS"]
    )

    assert result.full
    assert writer.rows["2"]["attachments"] == [f"{PREFIX}/2/att5/1/diagram.png"]
    assert _file(tmp_path, "2", "att5", 1, "diagram.png").exists()


def test_the_run_after_a_complete_refresh_is_incremental_again(tmp_path):
    site, writer = _site(), FakeWriter()
    _run(tmp_path, site, writer)
    _run(tmp_path, site, writer, now_ms=NOW_MS + 3600_000, includeAttachments=False)

    result = _run(
        tmp_path, site, writer, now_ms=NOW_MS + 7200_000, includeAttachments=False
    )

    assert not result.full and result.upserted == 0


# endregion

# region Site identity


@pytest.mark.parametrize(
    ("recorded", "now", "same"),
    [
        ("https://wiki.corp.example/Docs", "https://wiki.corp.example/Docs/", True),
        ("https://Wiki.Corp.Example/Docs", "https://wiki.corp.example/Docs", True),
        ("https://wiki.corp.example/Docs", "https://wiki.corp.example/docs", False),
        (
            "https://wiki.corp.example:8443/docs",
            "https://wiki.corp.example/docs",
            False,
        ),
    ],
)
def test_a_site_keeps_the_case_of_its_path(recorded, now, same):
    assert (c._site_key(recorded) == c._site_key(now)) is same
    assert _identity(base_url=recorded)._same_source(_identity(base_url=now)) is same


def test_a_feature_group_of_a_case_distinct_context_path_is_refused():
    existing = FakeFeatureGroup(_description("https://wiki.corp.example/Docs"))

    with pytest.raises(source_sync._SyncError, match="holds the pages of"):
        c._feature_group(
            FakeFeatureStore(existing),
            "wiki_pages",
            "https://wiki.corp.example/docs",
            7,
        )


# endregion
