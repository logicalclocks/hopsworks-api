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
"""Sync job of Confluence data sources.

A sync job runs as a PYTHON job that the backend creates for a Confluence data source, with `--config` naming the job's JSON configuration.
It mirrors the current pages and blog posts of the job's spaces into a Delta feature group, one row per page keyed by `page_id`.
The event time is `created_at`, which never changes, and the table has no partitions, so an edited or moved page merges onto its own row: Delta merges on the primary key, the event time and the partition columns.
Attachments are written as files under `<path>/<page_id>/<attachment_id>/<version>/<file name>`; a new version gets a new path, so a row never points at a file being rewritten.

Every run lists the id and version of every page of the spaces, compares the listing with the feature group, fetches what is new or changed, and asks Confluence by id about every page the feature group holds that the listing did not show.
A page still current in one of the spaces, moved there during the scan, is kept; the rest are removed.
Confluence offers a token no feed of deletions, so the listing is how deletions, archiving, lost access and moves out of the spaces are found.
A run that cannot list a space to its end upserts what it fetched, removes nothing and fails.
A page whose labels or attachments cannot be listed to their end keeps its last copy, and the run fails once it has done the rest, so the next run fetches the page again.
A change of labels or attachments alone does not move a page's version, so an incremental run fetches every page again once the last full fetch is older than the job's `fullRefreshDays`.

Confluence is read with the Authorization header the backend hands out for the data source, which is never logged, and neither is page content.
This module also runs outside a job, for tests, so the client library is imported inside `_main` only.
"""

from __future__ import annotations

import argparse
import ipaddress
import json
import logging
import os
import re
import socket
import subprocess
import sys
import time
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

from hsfs.core import mail_sync_job as m
from hsfs.core.source_sync import (
    OWNER_FILE,
    _execution_liveness,
    _latest_seq,
    _Lease,
    _LeaseHeld,
    _project_relative,
    _read_state,
    _replace,
    _safe_name,
    _SyncError,
    _write_state,
)


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


_logger = logging.getLogger(__name__)

CONFIG_SCHEMA_VERSION = 1
STATE_SCHEMA_VERSION = 1
STATE_DIR = "_confluence_sync_state"
SYNC_MODES = ("INCREMENTAL", "FULL_LOAD")
CONTENT_TYPES = ("page", "blogpost")
# Bumped when the Markdown of an unchanged page would come out differently; the next run then fetches every page again.
CONVERTER_VERSION = 1
# Cloud serves at most 250 items per listing page or bulk fetch, and 25 unless asked for more.
CLOUD_PAGE_SIZE = 250
# Data Center caps a page of results by its own configuration; 100 is within the default for listings without a body.
DATA_CENTER_PAGE_SIZE = 100
USERS_PER_REQUEST = 100
# Concurrent requests to Confluence, on top of which the client backs off when Confluence throttles it.
FETCH_WORKERS = 4
# Pages per feature group upsert.
UPSERT_BATCH = 1000
# Bytes of rows, as JSON, per upsert: a delta-rs merge holds about ten times its batch.
UPSERT_BATCH_BYTES = 16 * 1024 * 1024
# Attachments larger than this are left out and counted in `attachments_skipped`.
MAX_ATTACHMENT_BYTES = 512 * 1024 * 1024
# Cloud answers an attachment download with a redirect to this host, whose URL serves the file without the token.
CLOUD_MEDIA_HOST = "api.media.atlassian.com"
MAX_REDIRECTS = 5
_REDIRECT_STATUSES = (301, 302, 303, 307, 308)
# The table is compacted after this many runs that upserted or removed rows.
COMPACT_EVERY_RUNS = 24
COMPACTION_TARGET_BYTES = 192 * 1024 * 1024
DAY_MS = 24 * 3600_000

# The feature group's columns, in order, with their feature types.
COLUMNS = (
    ("page_id", "string"),
    ("content_type", "string"),
    ("space_key", "string"),
    ("space_name", "string"),
    ("title", "string"),
    ("parent_id", "string"),
    ("ancestor_ids", "array<string>"),
    ("ancestor_titles", "array<string>"),
    ("labels", "array<string>"),
    ("author_id", "string"),
    ("author", "string"),
    ("last_modified_by_id", "string"),
    ("last_modified_by", "string"),
    ("version", "int"),
    ("created_at", "timestamp"),
    ("updated_at", "timestamp"),
    ("web_url", "string"),
    ("body", "string"),
    ("body_storage", "string"),
    ("attachments", "array<string>"),
    ("attachments_skipped", "int"),
)
PRIMARY_KEY = ["page_id"]
EVENT_TIME = "created_at"
# Confluence ids are digits on Cloud and on Data Center, attachment ids `att` and digits on Cloud; they name directories.
_ID = re.compile(r"[A-Za-z0-9]{1,64}")
_VERSION = re.compile(r"[0-9]{1,10}")
# A download in progress, next to the file it becomes.
_PARTIAL = re.compile(r"\.[0-9a-f]{32}\.part")
_BLANK_LINES = re.compile(r"\n\s*\n\s*\n+")


class _Incomplete(_SyncError):
    """Confluence answered a collection without showing all of it: a page missing or malformed, or a continuation that repeats, leaves the API base or makes no progress."""


# region Model


@dataclass
class _Space:
    id: str
    key: str
    name: str


@dataclass
class _Listed:
    """A page or blog post as a listing shows it: enough to tell whether it changed, and where it sits in the page tree."""

    id: str
    content_type: str
    space_key: str
    version: int
    title: str
    parent_id: str | None = None
    parent_type: str | None = None
    # Root first; set by sources whose listing carries the page tree, None when it is derived from the parents.
    ancestors: list[tuple[str, str | None]] | None = None


@dataclass
class _Page:
    """A fetched page or blog post with its body; `labels`, `author` and `last_modified_by` are None when the source tells them separately."""

    id: str
    content_type: str
    space_key: str
    title: str
    version: int
    created_ms: int
    updated_ms: int | None
    author_id: str | None
    last_modified_by_id: str | None
    web_url: str | None
    body_storage: str
    parent_id: str | None = None
    parent_type: str | None = None
    ancestors: list[tuple[str, str | None]] | None = None
    labels: list[str] | None = None
    author: str | None = None
    last_modified_by: str | None = None


@dataclass
class _Attachment:
    id: str
    title: str
    version: int
    size: int | None
    # What the source downloads the file from: a path under the API base.
    download: str


@dataclass
class _Indexed:
    """What the feature group holds about a page, read before a run decides what to fetch."""

    content_type: str
    space_key: str
    space_name: str | None
    ancestor_ids: list[str]
    ancestor_titles: list[str | None]
    version: int
    created_ms: int
    attachments: list[str]


class _Source(Protocol):
    """A Confluence deployment as a sync run reads it."""

    def _space(self, key: str) -> _Space | None:
        """The space, or None when the token cannot read it."""

    def _listing(self, space: _Space, content_type: str) -> Iterator[_Listed]:
        """Every current page or blog post of the space.

        Raises:
            _SyncError: When the listing cannot be read to its end.
        """

    def _fetch(
        self, refs: list[tuple[str, str]], spaces: dict[str, _Space]
    ) -> list[_Page]:
        """The pages of `refs`, `(id, content_type)` pairs, that are current in one of `spaces`, keyed by space key; the others are left out.

        Raises:
            _Incomplete: When a page comes without its version, creation time or storage body, which a row must not be written without.
        """

    def _current(
        self, refs: list[tuple[str, str]], spaces: dict[str, _Space]
    ) -> set[str]:
        """The ids of `refs` that are current in one of `spaces`, read without their bodies.

        Raises:
            _SyncError: When an answer does not show whether every id is current, so that no row is removed on it.
        """

    def _labels(self, page: _Page) -> list[str]:
        """Every label of the page.

        Raises:
            _Incomplete: When the labels cannot be listed to their end.
        """

    def _attachments(self, page: _Page) -> list[_Attachment]:
        """Every current attachment of the page.

        Raises:
            _Incomplete: When the attachments cannot be listed to their end.
        """

    def _download(self, attachment: _Attachment, target: Path) -> bool | None:
        """Stream the attachment into `target`: False when it outgrows `MAX_ATTACHMENT_BYTES`, None when it is gone."""

    def _folder(self, folder_id: str) -> tuple[str, str | None, str | None] | None:
        """A folder's title, parent id and parent type, or None when it cannot be read."""

    def _names(self, account_ids: set[str]) -> dict[str, str]:
        """Display names by account id, as far as the token may read them."""

    def _web_base(self) -> str:
        """The URL that `/display/<space>/<title>` page links hang off."""


# endregion

# region Confluence


class _ConfluenceClient(m._RestClient):
    """Read-only Confluence REST client that sends the Authorization header the backend hands out.

    `access_provider` returns `(authorization, None)` and is asked again after a 401, since an edit of the data source can replace the token.
    No request follows a redirect except a download, which follows each hop that stays under the API base, keeping the header, or that goes to `media_host` over https, without it.
    """

    service = "Confluence"

    def __init__(
        self,
        api_base: str,
        access_provider: Callable[[], tuple[str, int | None]],
        session: Any = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.time,
        media_host: str | None = None,
    ):
        super().__init__(
            api_base.rstrip("/"),
            access_provider,
            session,
            sleep,
            clock,
            headers={"Accept": "application/json"},
        )
        self._media_host = media_host

    def _authorization(self) -> str:
        return self._access_token()

    def _send(self, method: str, url: str, stream: bool, **kwargs: Any) -> Any:
        response = getattr(self._session, method)(
            url, stream=stream, allow_redirects=False, **kwargs
        )
        if not stream:
            return response
        headers = kwargs["headers"]
        hops = 0
        while response.status_code in _REDIRECT_STATUSES:
            location = response.headers.get("Location")
            response.close()
            hops += 1
            if hops > MAX_REDIRECTS:
                raise _SyncError(
                    f"{self.service} redirected a download more than {MAX_REDIRECTS} times"
                )
            if not location:
                raise _SyncError(
                    f"{self.service} redirected a download without saying where"
                )
            # Never put the URL in a message: a media URL is itself a credential for the file.
            url = urllib.parse.urljoin(url, location)
            if not m._within(url, self._api_root):
                if self._media_host is None or not _on_host(url, self._media_host):
                    raise _SyncError(
                        f"{self.service} redirected a download away from {self._api_root}; the sync does not follow it"
                    )
                headers = {k: v for k, v in headers.items() if k != "Authorization"}
            response = self._session.get(
                url,
                headers=headers,
                timeout=kwargs["timeout"],
                stream=True,
                allow_redirects=False,
            )
        return response

    def _post(self, path: str, body: Any, absent: tuple[int, ...] = (404,)) -> Any:
        return self._request("post", path, body=body, absent=absent)

    def _optional(self, path: str, params: dict[str, Any] | None = None) -> Any:
        """GET a resource the token may not be allowed to read; None for 403 as for 404."""
        return self._request("get", path, params=params, absent=(403, 404))

    def _error_reason(self, response: Any) -> str:
        try:
            body = response.json()
        except ValueError:
            return "unknown"
        if not isinstance(body, dict):
            return "unknown"
        errors = body.get("errors")
        if isinstance(errors, list) and errors and isinstance(errors[0], dict):
            return str(errors[0].get("code") or errors[0].get("title") or "unknown")
        return str(body.get("statusCode") or body.get("reason") or "unknown")


class _HostRefused(_SyncError):
    """A connection to a host that resolves to a private address the data source may not reach."""


_SITE_LOCAL = tuple(
    ipaddress.ip_network(n) for n in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
)
_UNIQUE_LOCAL = ipaddress.ip_network("fc00::/7")


def _is_private_address(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Whether `address` is loopback, site-local, link-local, unique local or the wildcard, as the backend classifies addresses."""
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            return _is_private_address(address.ipv4_mapped)
        return (
            address.is_loopback
            or address.is_link_local
            or address.is_unspecified
            or address.is_site_local
            or address in _UNIQUE_LOCAL
        )
    return (
        address.is_loopback
        or address.is_link_local
        or address.is_unspecified
        or any(address in network for network in _SITE_LOCAL)
    )


def _vetted_address(host: str, port: int, allowed_private_host: str | None) -> str:
    """The address a connection to `host` goes to, taken from the one resolution that was checked.

    Raises:
        _HostRefused: When `host` resolves to a private, loopback or link-local address and is not `allowed_private_host`.
    """
    bare = host.strip("[]").lower()
    addresses = [
        info[4][0] for info in socket.getaddrinfo(bare, port, type=socket.SOCK_STREAM)
    ]
    if bare != allowed_private_host:
        for address in addresses:
            # A scoped IPv6 address carries its zone after %.
            if _is_private_address(ipaddress.ip_address(address.split("%", 1)[0])):
                raise _HostRefused(
                    f"{bare} resolves to a private, loopback or link-local address, which the sync does not connect to; "
                    "an administrator can allow a Data Center server by adding its host to confluence_private_hosts"
                )
    if not addresses:
        raise _HostRefused(f"{bare} resolves to no address")
    return addresses[0]


def _pinned_session(allowed_private_host: str | None):
    """A requests session whose every connection goes to an address `_vetted_address` returned for its host.

    TLS still verifies the host name, and the Host header still names it.
    A request through a proxy connects to the proxy, which resolves the host itself.
    """
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.connection import HTTPConnection, HTTPSConnection
    from urllib3.connectionpool import HTTPConnectionPool, HTTPSConnectionPool

    def pinned(base: type) -> type:
        class Pinned(base):
            def _new_conn(self):
                if self._tunnel_host is not None:
                    return super()._new_conn()
                # urllib3's host is _dns_host, which names the TLS server and the Host header once the socket is open.
                name = self._dns_host
                self._dns_host = _vetted_address(
                    name.rstrip("."), self.port, allowed_private_host
                )
                try:
                    return super()._new_conn()
                finally:
                    self._dns_host = name

        return Pinned

    class PinnedHTTPPool(HTTPConnectionPool):
        ConnectionCls = pinned(HTTPConnection)

    class PinnedHTTPSPool(HTTPSConnectionPool):
        ConnectionCls = pinned(HTTPSConnection)

    class PinnedAdapter(HTTPAdapter):
        def init_poolmanager(self, *args: Any, **kwargs: Any) -> None:
            super().init_poolmanager(*args, **kwargs)
            self.poolmanager.pool_classes_by_scheme = {
                "http": PinnedHTTPPool,
                "https": PinnedHTTPSPool,
            }

    session = requests.Session()
    session.mount("https://", PinnedAdapter())
    session.mount("http://", PinnedAdapter())
    return session


def _chunks(items: list, size: int) -> Iterator[list]:
    for start in range(0, len(items), size):
        yield items[start : start + size]


def _epoch_ms(value: str | None) -> int | None:
    """Epoch milliseconds of an ISO 8601 time as Confluence writes it."""
    if not value:
        return None
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return round(parsed.timestamp() * 1000)


def _plural(content_type: str) -> str:
    return "pages" if content_type == "page" else "blogposts"


def _results(page: Any, what: str) -> list:
    """The results of a page of a collection.

    Raises:
        _Incomplete: When the page is missing or has no list of results, so a listing never ends early on a malformed answer.
    """
    if page is None:
        raise _Incomplete(f"Confluence no longer has the {what}")
    results = page.get("results") if isinstance(page, dict) else None
    if not isinstance(results, list):
        raise _Incomplete(f"Confluence answered the {what} with no list of results")
    return results


def _on_host(url: str, host: str) -> bool:
    """Whether `url` is an https URL of `host` on the default port, without user info."""
    parts = urllib.parse.urlsplit(url)
    try:
        port = parts.port
    except ValueError:
        return False
    return (
        parts.scheme == "https"
        and "@" not in parts.netloc
        and parts.hostname == host
        and port in (None, 443)
    )


class _CloudSource:
    """Confluence Cloud through REST v2, with v1 only for attachment downloads.

    `api_base` requests go to the site or to `api.atlassian.com/ex/confluence/<cloudId>`; links to pages go to `site_url`.
    Continuation links are paths from the site root, appended to the API base; `_links.base` names the site even behind the gateway, so it is never used.
    """

    def __init__(self, client: _ConfluenceClient, site_url: str):
        self._client = client
        self._web = site_url.rstrip("/") + "/wiki"
        self._folders: dict[str, tuple[str, str | None, str | None] | None] = {}
        self._display_names: dict[str, str] = {}
        self._names_refused = False

    def _web_base(self) -> str:
        return self._web

    def _space(self, key: str) -> _Space | None:
        page = self._client._get("/wiki/api/v2/spaces", {"keys": key, "limit": 1})
        for space in (page or {}).get("results") or []:
            if str(space.get("key", "")).lower() == key.lower():
                return _Space(
                    str(space["id"]), space["key"], space.get("name") or space["key"]
                )
        return None

    def _paged(
        self, path: str, params: dict[str, Any] | None, what: str
    ) -> Iterator[Any]:
        """Every item of a collection, following its continuation links to the end.

        Raises:
            _Incomplete: When a page is missing or malformed, or a continuation repeats or is not a path under the API base.
        """
        page = self._client._get(path, params)
        followed: set[str] = set()
        while True:
            yield from _results(page, what)
            next_link = (page.get("_links") or {}).get("next")
            if not next_link:
                return
            if (
                not isinstance(next_link, str)
                or next_link in followed
                or not next_link.startswith("/")
            ):
                raise _Incomplete(f"Confluence answered the {what} with a broken link")
            followed.add(next_link)
            page = self._client._get(next_link)

    def _listing(self, space: _Space, content_type: str) -> Iterator[_Listed]:
        what = f"listing of the {_plural(content_type)} of space {space.key}"
        for item in self._paged(
            f"/wiki/api/v2/spaces/{space.id}/{_plural(content_type)}",
            {"status": "current", "limit": CLOUD_PAGE_SIZE},
            what,
        ):
            try:
                yield _Listed(
                    id=_checked_id(item["id"]),
                    content_type=content_type,
                    space_key=space.key,
                    version=int(item["version"]["number"]),
                    title=item.get("title") or "",
                    parent_id=_str_or_none(item.get("parentId")),
                    parent_type=item.get("parentType"),
                )
            except (KeyError, TypeError, ValueError, AttributeError):
                raise _Incomplete(
                    f"Confluence answered the {what} with an item without an id or version"
                ) from None

    def _bulk(
        self, refs: list[tuple[str, str]], spaces: dict[str, _Space], body: bool
    ) -> Iterator[tuple[dict, _Space, str]]:
        """The current items of `refs` in one of `spaces`, 250 ids per request, with their storage bodies when `body`.

        An id left out of a complete answer is not current, or not readable with the token.

        Raises:
            _Incomplete: When an answer is missing or malformed, holds an id that was not asked for, or its continuation cannot be followed.
        """
        by_id = {space.id: space for space in spaces.values()}
        for content_type in CONTENT_TYPES:
            ids = [_checked_id(i) for i, t in refs if t == content_type]
            for chunk in _chunks(ids, CLOUD_PAGE_SIZE):
                # Ids are digits, so the list goes in the query as is, the way Confluence documents it.
                query = f"id={','.join(chunk)}&status=current&limit={CLOUD_PAGE_SIZE}"
                if body:
                    query += "&body-format=storage"
                what = f"request for {len(chunk)} {_plural(content_type)} by id"
                wanted = set(chunk)
                for item in self._paged(
                    f"/wiki/api/v2/{_plural(content_type)}?{query}", None, what
                ):
                    item_id = item.get("id") if isinstance(item, dict) else None
                    space_id = item.get("spaceId") if isinstance(item, dict) else None
                    if item_id is None or space_id is None:
                        raise _Incomplete(
                            f"Confluence answered the {what} with an item without an id or space"
                        )
                    if str(item_id) not in wanted:
                        raise _Incomplete(
                            f"Confluence answered the {what} with an id it did not ask for"
                        )
                    space = by_id.get(str(space_id))
                    if space is not None:
                        yield item, space, content_type

    def _fetch(
        self, refs: list[tuple[str, str]], spaces: dict[str, _Space]
    ) -> list[_Page]:
        pages = []
        for item, space, content_type in self._bulk(refs, spaces, body=True):
            try:
                version = item["version"]
                pages.append(
                    _Page(
                        id=str(item["id"]),
                        content_type=content_type,
                        space_key=space.key,
                        title=item.get("title") or "",
                        version=int(version["number"]),
                        created_ms=_required_ms(item["createdAt"]),
                        updated_ms=_epoch_ms(version.get("createdAt")),
                        author_id=_str_or_none(item.get("authorId")),
                        last_modified_by_id=_str_or_none(version.get("authorId")),
                        web_url=_web_url(
                            self._web, (item.get("_links") or {}).get("webui")
                        ),
                        body_storage=_storage_body(item),
                        parent_id=_str_or_none(item.get("parentId")),
                        parent_type=item.get("parentType"),
                    )
                )
            except (KeyError, TypeError, ValueError, AttributeError):
                raise _Incomplete(
                    f"Confluence answered the request for {_plural(content_type)} by id with {content_type} {item['id']} "
                    "without its version, creation time or storage body"
                ) from None
        return pages

    def _current(
        self, refs: list[tuple[str, str]], spaces: dict[str, _Space]
    ) -> set[str]:
        return {str(item["id"]) for item, _, _ in self._bulk(refs, spaces, body=False)}

    def _labels(self, page: _Page) -> list[str]:
        what = f"labels of {page.content_type} {page.id}"
        labels = []
        for label in self._paged(
            f"/wiki/api/v2/{_plural(page.content_type)}/{page.id}/labels",
            {"limit": CLOUD_PAGE_SIZE},
            what,
        ):
            name = _label_name(label)
            if name is None:
                raise _Incomplete(
                    f"Confluence answered the {what} with a malformed item"
                )
            labels.append(name)
        return labels

    def _attachments(self, page: _Page) -> list[_Attachment]:
        what = f"attachments of {page.content_type} {page.id}"
        attachments = []
        for item in self._paged(
            f"/wiki/api/v2/{_plural(page.content_type)}/{page.id}/attachments",
            {"limit": CLOUD_PAGE_SIZE},
            what,
        ):
            try:
                if item.get("status", "current") != "current":
                    continue
                attachment_id = _checked_id(item["id"])
                version = int(item["version"]["number"])
                attachments.append(
                    _Attachment(
                        id=attachment_id,
                        title=item.get("title") or "attachment",
                        version=version,
                        size=item.get("fileSize"),
                        # Without `version` Confluence serves the latest bytes, which an upload since the listing would put under this version's path.
                        download=f"/wiki/rest/api/content/{page.id}/child/attachment/{attachment_id}/download?version={version}",
                    )
                )
            except (KeyError, TypeError, ValueError, AttributeError):
                raise _Incomplete(
                    f"Confluence answered the {what} with an item without an id or version"
                ) from None
        return attachments

    def _download(self, attachment: _Attachment, target: Path) -> bool | None:
        # Confluence answers with a redirect to the media host, which the client follows without the token.
        return self._client._get(
            attachment.download, to_file=target, max_bytes=MAX_ATTACHMENT_BYTES
        )

    def _folder(self, folder_id: str) -> tuple[str, str | None, str | None] | None:
        if folder_id not in self._folders:
            folder = self._client._optional(
                f"/wiki/api/v2/folders/{_checked_id(folder_id)}"
            )
            self._folders[folder_id] = (
                (
                    folder.get("title") or "",
                    _str_or_none(folder.get("parentId")),
                    folder.get("parentType"),
                )
                if folder
                else None
            )
        return self._folders[folder_id]

    def _names(self, account_ids: set[str]) -> dict[str, str]:
        unknown = sorted(account_ids - set(self._display_names))
        if unknown and not self._names_refused:
            for chunk in _chunks(unknown, USERS_PER_REQUEST):
                answer = self._client._post(
                    "/wiki/api/v2/users-bulk", {"accountIds": chunk}, absent=(403, 404)
                )
                if answer is None:
                    _logger.info(
                        "The token may not read user names; author columns hold account ids only"
                    )
                    self._names_refused = True
                    break
                for user in answer.get("results") or []:
                    # The answer carries the user's email too, which the copy does not keep.
                    name = user.get("displayName") or user.get("publicName")
                    if user.get("accountId") and name:
                        self._display_names[user["accountId"]] = name
        return {
            i: self._display_names[i] for i in account_ids if i in self._display_names
        }


class _DataCenterSource:
    """Confluence Data Center through REST v1; the API base includes the server's context path."""

    def __init__(self, client: _ConfluenceClient, base_url: str):
        self._client = client
        self._web = base_url.rstrip("/")

    def _web_base(self) -> str:
        return self._web

    def _space(self, key: str) -> _Space | None:
        space = self._client._get(
            f"/rest/api/space/{urllib.parse.quote(key, safe='~')}"
        )
        if not space or not space.get("key"):
            return None
        return _Space(
            str(space.get("id", space["key"])),
            space["key"],
            space.get("name") or space["key"],
        )

    def _paged(self, path: str, params: dict[str, Any], what: str) -> Iterator[Any]:
        """Every item of a collection, read page by page from offset 0 until a page has no next link.

        Raises:
            _Incomplete: When a page is missing or malformed, is empty but says there is more, or has a next link that is not a string or that an earlier page had.
        """
        start = 0
        seen: set[str] = set()
        while True:
            page = self._client._get(
                path, {**params, "start": start, "limit": DATA_CENTER_PAGE_SIZE}
            )
            results = _results(page, what)
            yield from results
            # The link is never requested, since the offset is the job's own; a repeated one means the server ignored the offset.
            next_link = (page.get("_links") or {}).get("next")
            if not next_link:
                return
            if not isinstance(next_link, str) or next_link in seen:
                raise _Incomplete(f"Confluence answered the {what} with a broken link")
            seen.add(next_link)
            if not results:
                raise _Incomplete(f"Confluence answered the {what} with an empty page")
            start += len(results)

    def _listing(self, space: _Space, content_type: str) -> Iterator[_Listed]:
        what = f"listing of the {_plural(content_type)} of space {space.key}"
        for item in self._paged(
            "/rest/api/content",
            {
                "spaceKey": space.key,
                "type": content_type,
                "status": "current",
                "expand": "version,ancestors",
            },
            what,
        ):
            try:
                ancestors = [
                    (_checked_id(a["id"]), a.get("title"))
                    for a in item.get("ancestors") or []
                ]
                yield _Listed(
                    id=_checked_id(item["id"]),
                    content_type=content_type,
                    space_key=space.key,
                    version=int(item["version"]["number"]),
                    title=item.get("title") or "",
                    parent_id=ancestors[-1][0] if ancestors else None,
                    ancestors=ancestors,
                )
            except (KeyError, TypeError, ValueError, AttributeError):
                raise _Incomplete(
                    f"Confluence answered the {what} with an item without an id or version"
                ) from None

    def _get_content(self, content_id: str, expand: str) -> dict | None:
        """The content, or None when Confluence has none of that id that the token may read; `expand` must include `space`.

        Raises:
            _Incomplete: When the answer is not that content with its status, and its space key when it is current, so that it is never taken as evidence that the page is gone.
        """
        content_id = _checked_id(content_id)
        # 403 as 404: a page restricted away from the token has left the copy's selection.
        item = self._client._optional(
            f"/rest/api/content/{content_id}", {"expand": expand}
        )
        if item is None:
            return None
        space = item.get("space") if isinstance(item, dict) else None
        if (
            not isinstance(item, dict)
            or str(item.get("id")) != content_id
            or not isinstance(item.get("status"), str)
            or (
                item["status"] == "current"
                and not (isinstance(space, dict) and isinstance(space.get("key"), str))
            )
        ):
            raise _Incomplete(
                f"Confluence answered the request for content {content_id} without its id, status or space"
            )
        return item

    def _fetch(
        self, refs: list[tuple[str, str]], spaces: dict[str, _Space]
    ) -> list[_Page]:
        expand = "body.storage,version,history,ancestors,metadata.labels,space"
        with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
            items = list(pool.map(lambda ref: self._get_content(ref[0], expand), refs))
        pages = []
        for item in items:
            if (
                item is None
                or item["status"] != "current"
                or item["space"]["key"] not in spaces
            ):
                continue
            try:
                version, history = item["version"], item["history"]
                created_by = history.get("createdBy") or {}
                modified_by = version.get("by") or {}
                ancestors = [
                    (str(a["id"]), a.get("title")) for a in item.get("ancestors") or []
                ]
                pages.append(
                    _Page(
                        id=_checked_id(item["id"]),
                        content_type=item.get("type") or "page",
                        space_key=item["space"]["key"],
                        title=item.get("title") or "",
                        version=int(version["number"]),
                        created_ms=_required_ms(history["createdDate"]),
                        updated_ms=_epoch_ms(version.get("when")),
                        author_id=_user_id(created_by),
                        last_modified_by_id=_user_id(modified_by),
                        web_url=_web_url(
                            self._web, (item.get("_links") or {}).get("webui")
                        ),
                        body_storage=_storage_body(item),
                        parent_id=ancestors[-1][0] if ancestors else None,
                        ancestors=ancestors,
                        labels=_embedded_labels(item),
                        author=created_by.get("displayName"),
                        last_modified_by=modified_by.get("displayName"),
                    )
                )
            except (KeyError, TypeError, ValueError, AttributeError):
                raise _Incomplete(
                    f"Confluence answered the request for content {item['id']} without its version, creation time or storage body"
                ) from None
        return pages

    def _current(
        self, refs: list[tuple[str, str]], spaces: dict[str, _Space]
    ) -> set[str]:
        with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
            items = list(pool.map(lambda ref: self._get_content(ref[0], "space"), refs))
        return {
            ref_id
            for (ref_id, _), item in zip(refs, items, strict=True)
            if item is not None
            and item["status"] == "current"
            and item["space"]["key"] in spaces
        }

    def _labels(self, page: _Page) -> list[str]:
        """The labels the fetch embedded, or all of them from the label collection when the fetch had only the first page or an entry without a name."""
        if page.labels is not None:
            return page.labels
        what = f"labels of {page.content_type} {page.id}"
        labels = []
        for label in self._paged(f"/rest/api/content/{page.id}/label", {}, what):
            name = _label_name(label)
            if name is None:
                raise _Incomplete(
                    f"Confluence answered the {what} with a malformed item"
                )
            labels.append(name)
        return labels

    def _attachments(self, page: _Page) -> list[_Attachment]:
        what = f"attachments of {page.content_type} {page.id}"
        attachments = []
        for item in self._paged(
            f"/rest/api/content/{page.id}/child/attachment", {"expand": "version"}, what
        ):
            try:
                download = item["_links"]["download"]
                if not download.startswith("/"):
                    raise ValueError(what)
                attachments.append(
                    _Attachment(
                        id=_checked_id(item["id"]),
                        title=item.get("title") or "attachment",
                        version=int(item["version"]["number"]),
                        size=(item.get("extensions") or {}).get("fileSize"),
                        download=download,
                    )
                )
            except (KeyError, TypeError, ValueError, AttributeError):
                raise _Incomplete(
                    f"Confluence answered the {what} with an item without an id, version or download link"
                ) from None
        return attachments

    def _download(self, attachment: _Attachment, target: Path) -> bool | None:
        return self._client._get(
            attachment.download, to_file=target, max_bytes=MAX_ATTACHMENT_BYTES
        )

    def _folder(self, folder_id: str) -> tuple[str, str | None, str | None] | None:
        return None

    def _names(self, account_ids: set[str]) -> dict[str, str]:
        return {}


def _checked_id(value: Any) -> str:
    """A Confluence id as a string, refused unless it is short and alphanumeric, since ids name directories and request paths."""
    text = str(value)
    if not _ID.fullmatch(text):
        raise ValueError(f"Not a Confluence id: {text[:80]!r}")
    return text


def _str_or_none(value: Any) -> str | None:
    return None if value is None or value == "" else str(value)


def _required_ms(value: Any) -> int:
    """`_epoch_ms` of a time the answer must carry.

    Raises:
        ValueError: When the time is missing.
    """
    ms = _epoch_ms(value)
    if ms is None:
        raise ValueError("missing time")
    return ms


def _storage_body(item: dict) -> str:
    """The storage-format body of a fetched page, which an empty page has as an empty string.

    Raises:
        KeyError: When the answer carries no body.
        TypeError: When the body is not a string.
    """
    value = item["body"]["storage"]["value"]
    if not isinstance(value, str):
        raise TypeError("storage body")
    return value


def _embedded_labels(item: dict) -> list[str] | None:
    """The labels a Data Center fetch embedded; None when it embedded only their first page, or anything but named labels."""
    labels = (item.get("metadata") or {}).get("labels")
    if not isinstance(labels, dict):
        return None
    links, results = labels.get("_links"), labels.get("results")
    if (isinstance(links, dict) and links.get("next")) or not isinstance(results, list):
        return None
    names = [_label_name(label) for label in results]
    return None if None in names else names


def _label_name(label: Any) -> str | None:
    """The name of a label entry; None for an entry that is not a label with a name."""
    name = label.get("name") if isinstance(label, dict) else None
    return name if isinstance(name, str) and name else None


def _user_id(user: dict) -> str | None:
    return _str_or_none(
        user.get("userKey") or user.get("username") or user.get("accountId")
    )


def _web_url(base: str, webui: str | None) -> str | None:
    if not webui:
        return None
    return base + webui if webui.startswith("/") else f"{base}/{webui}"


# endregion

# region Body conversion


def _require_converter() -> None:
    """Fail before any write when the job's environment cannot convert page bodies.

    Raises:
        _SyncError: When markdownify or BeautifulSoup is missing.
    """
    try:
        import bs4  # noqa: F401
        import markdownify  # noqa: F401
    except ImportError as e:
        raise _SyncError(
            "The Confluence sync converts page bodies to Markdown with the markdownify package, "
            "which the job's Python environment lacks; run the job in python-feature-pipeline or install markdownify"
        ) from e


_PANELS = ("info", "note", "warning", "tip", "panel")


def _page_url(web_base: str, space_key: str, title: str) -> str:
    return f"{web_base}/display/{urllib.parse.quote(space_key, safe='~')}/{urllib.parse.quote_plus(title)}"


def _attachment_owner(
    attachment, web_base: str, space_key: str, page_title: str | None
) -> tuple[bool, str | None]:
    """Whether an `ri:attachment` is an attachment of the page being converted, and otherwise the URL of the page that owns it, when it has one.

    Its `ri:page` or `ri:blog-post`, when present, names the owner.
    """
    owner = attachment.find(["ri:page", "ri:blog-post"])
    if owner is None:
        return True, None
    title = owner.get("ri:content-title", "")
    key = owner.get("ri:space-key") or space_key
    if title == page_title and key == space_key:
        return True, None
    if owner.name == "ri:page" and title:
        return False, _page_url(web_base, key, title)
    return False, None


def _to_markdown(
    storage: str,
    attachment_paths: dict[str, str],
    web_base: str,
    space_key: str,
    page_title: str | None = None,
) -> str:
    """The Markdown of a body in Confluence's storage format.

    Code and noformat macros become fenced code, panels block quotes, other macros their body, links and images point at Confluence or at the copied attachment files, and tasks become `[ ]` and `[x]` items.
    `attachment_paths` holds the copied files of the attachments of the page titled `page_title`; an attachment of another page links to that page.
    """
    from bs4 import BeautifulSoup
    from markdownify import markdownify

    # html.parser keeps the namespaced ac: and ri: tags, and the CDATA of code macros.
    soup = BeautifulSoup(storage, "html.parser")
    # Innermost first: a macro's body is moved out before the macro around it is replaced.
    for macro in reversed(soup.find_all("ac:structured-macro")):
        name = macro.get("ac:name", "")
        if name in ("code", "noformat"):
            language = macro.find("ac:parameter", attrs={"ac:name": "language"})
            body = macro.find("ac:plain-text-body")
            pre, code = soup.new_tag("pre"), soup.new_tag("code")
            if language is not None and language.get_text().strip():
                code["class"] = "language-" + language.get_text().strip()
            code.string = body.get_text() if body is not None else ""
            pre.append(code)
            macro.replace_with(pre)
            continue
        if name == "status":
            title = macro.find("ac:parameter", attrs={"ac:name": "title"})
            label = title.get_text().strip() if title is not None else ""
            macro.replace_with(f"[{label}]" if label else "")
            continue
        body = macro.find("ac:rich-text-body")
        if body is not None:
            wrapper = soup.new_tag("blockquote" if name in _PANELS else "div")
            wrapper.extend(list(body.contents))
            macro.replace_with(wrapper)
            continue
        text = macro.find("ac:plain-text-body")
        if text is not None:
            macro.replace_with(text.get_text())
        else:
            macro.decompose()
    for link in reversed(soup.find_all("ac:link")):
        _replace_link(soup, link, attachment_paths, web_base, space_key, page_title)
    for image in soup.find_all("ac:image"):
        attachment, url = image.find("ri:attachment"), image.find("ri:url")
        if attachment is not None:
            name = attachment.get("ri:filename", "")
            own, owner_url = _attachment_owner(
                attachment, web_base, space_key, page_title
            )
            if not own:
                # Another page's file of the same name is not this page's copy, so the image links to its page.
                if owner_url:
                    a = soup.new_tag("a", href=owner_url)
                    a.string = image.get("ac:alt") or name
                    image.replace_with(a)
                else:
                    image.replace_with(image.get("ac:alt") or name)
                continue
            src = attachment_paths.get(name, name)
        elif url is not None:
            name = src = url.get("ri:value", "")
        else:
            image.decompose()
            continue
        image.replace_with(
            soup.new_tag("img", src=src, alt=image.get("ac:alt") or name)
        )
    for task in soup.find_all("ac:task"):
        status, body = task.find("ac:task-status"), task.find("ac:task-body")
        item = soup.new_tag("li")
        done = status is not None and status.get_text().strip() == "complete"
        item.string = ("[x] " if done else "[ ] ") + (
            body.get_text(" ", strip=True) if body is not None else ""
        )
        task.replace_with(item)
    for task_list in soup.find_all("ac:task-list"):
        task_list.name = "ul"
    for emoticon in soup.find_all("ac:emoticon"):
        emoticon.replace_with(
            emoticon.get("ac:emoji-fallback") or f":{emoticon.get('ac:name', '')}:"
        )
    for moment in soup.find_all("time"):
        moment.replace_with(moment.get("datetime") or moment.get_text())
    for tag in soup.find_all(["ac:parameter", "ac:placeholder"]):
        tag.decompose()
    for tag in soup.find_all(re.compile(r"^(ac|ri):")):
        tag.unwrap()

    def language(element) -> str | None:
        code = element.find("code")
        classes = (code.get("class") or []) if code is not None else []
        return classes[0].removeprefix("language-") if classes else None

    markdown = markdownify(
        str(soup),
        heading_style="ATX",
        bullets="-",
        code_language_callback=language,
        escape_underscores=False,
        escape_asterisks=False,
    )
    return _BLANK_LINES.sub("\n\n", markdown).strip()


def _replace_link(
    soup,
    link,
    attachment_paths: dict[str, str],
    web_base: str,
    space_key: str,
    page_title: str | None = None,
) -> None:
    body = link.find(["ac:plain-text-link-body", "ac:link-body"])
    text = body.get_text() if body is not None else ""
    target = link.find(
        ["ri:page", "ri:blog-post", "ri:attachment", "ri:url", "ri:user", "ri:space"]
    )
    href = None
    if target is not None:
        if target.name == "ri:page":
            title = target.get("ri:content-title", "")
            key = target.get("ri:space-key") or space_key
            if title:
                href = _page_url(web_base, key, title)
            text = text or title
        elif target.name == "ri:blog-post":
            text = text or target.get("ri:content-title", "")
        elif target.name == "ri:attachment":
            name = target.get("ri:filename", "")
            own, owner_url = _attachment_owner(target, web_base, space_key, page_title)
            href = attachment_paths.get(name) if own else owner_url
            text = text or name
        elif target.name == "ri:url":
            href = target.get("ri:value") or None
            text = text or href or ""
        elif target.name == "ri:user":
            text = text or "@" + (
                target.get("ri:account-id") or target.get("ri:userkey") or "user"
            )
        elif target.name == "ri:space":
            key = target.get("ri:space-key", "")
            href = (
                f"{web_base}/display/{urllib.parse.quote(key, safe='~')}"
                if key
                else None
            )
            text = text or key
    anchor = link.get("ac:anchor")
    if href and anchor:
        href += "#" + urllib.parse.quote(anchor)
    if href:
        a = soup.new_tag("a", href=href)
        a.string = text or href
        link.replace_with(a)
    else:
        link.replace_with(text or anchor or "")


# endregion

# region Feature group


class _FeatureGroupWriter:
    """Upserts rows into the pages feature group, removes rows from it, and reads what it holds.

    With `isolated`, each write runs in a child process that writes `rows` from a scratch file, as the mail sync does: a delta-rs merge keeps memory that only the process's exit returns.
    """

    def __init__(
        self, feature_group, isolated: bool = False, scratch: Path | None = None
    ):
        self._fg = feature_group
        self._isolated = isolated
        self._scratch = scratch

    def _upsert(self, rows: list[dict]) -> None:
        self._write(rows, remove=False)

    def _remove(self, keys: list[dict]) -> None:
        """Remove the rows of `keys`, each a `page_id` and its `created_at` in epoch milliseconds."""
        self._write(keys, remove=True)

    def _index(self) -> dict[str, _Indexed]:
        """What the feature group holds about each page; nothing before its first upsert."""
        from deltalake.exceptions import TableNotFoundError

        try:
            table = self._delta_table()
        except TableNotFoundError:
            return {}
        columns = [
            "page_id",
            "content_type",
            "space_key",
            "space_name",
            "ancestor_ids",
            "ancestor_titles",
            "version",
            "created_at",
            "attachments",
        ]
        return {
            row["page_id"]: _Indexed(
                content_type=row["content_type"],
                space_key=row["space_key"],
                space_name=row["space_name"],
                ancestor_ids=list(row["ancestor_ids"] or []),
                ancestor_titles=list(row["ancestor_titles"] or []),
                version=int(row["version"] or 0),
                created_ms=_datetime_ms(row["created_at"]),
                attachments=list(row["attachments"] or []),
            )
            for row in table.to_pyarrow_dataset().to_table(columns=columns).to_pylist()
        }

    def _write(self, rows: list[dict], remove: bool) -> None:
        if not self._isolated:
            _write_rows(self._fg, rows, remove)
            return
        scratch = self._scratch or Path(os.environ.get("TMPDIR", "/tmp"))
        scratch.mkdir(parents=True, exist_ok=True)
        rows_path = scratch / f"confluence_upsert_{uuid.uuid4().hex}.jsonl"
        try:
            with open(rows_path, "w", encoding="utf-8") as f:
                for row in rows:
                    f.write(json.dumps(row) + "\n")
            # Not multiprocessing: its children re-import the job's launcher, which would start another sync.
            code = (
                "from hsfs.core import confluence_sync_job as c; "
                f"c._write_from_file({self._fg.name!r}, {self._fg.version!r}, {str(rows_path)!r}, {remove!r})"
            )
            returncode = subprocess.run([sys.executable, "-c", code]).returncode
        finally:
            rows_path.unlink(missing_ok=True)
        if returncode != 0:
            killed = (
                " (killed, most likely for running out of memory)"
                if returncode in (-9, 137)
                else ""
            )
            raise _SyncError(
                f"{'Removing' if remove else 'Upserting'} {len(rows)} pages failed with exit code {returncode}{killed}; the next run tries again"
            )

    def _compact(self) -> None:
        """Rewrite the table's files into as few files of up to COMPACTION_TARGET_BYTES as fit, in one commit."""
        self._delta_table().optimize.compact(
            target_size=COMPACTION_TARGET_BYTES, max_concurrent_tasks=1
        )

    def _delta_table(self):
        from deltalake import DeltaTable
        from hsfs.core import delta_engine

        engine = delta_engine.DeltaEngine(
            self._fg.feature_store_id, self._fg.feature_store_name, self._fg, None, None
        )
        return DeltaTable(
            engine._get_delta_rs_location(),
            storage_options=engine._get_delta_rs_storage_options(),
        )


def _datetime_ms(value: datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return round(value.timestamp() * 1000)


def _frame(rows: list[dict]):
    """The rows as a DataFrame typed like the feature group."""
    import pandas as pd
    import pyarrow as pa

    frame = pd.DataFrame(rows, columns=[name for name, _ in COLUMNS])
    # Typed explicitly: inferred, a batch without any labels becomes list<null>, which the feature group refuses.
    arrow_types = {"string": pa.string(), "array<string>": pa.list_(pa.string())}
    for name, offline_type in COLUMNS:
        if offline_type in arrow_types:
            frame[name] = frame[name].astype(pd.ArrowDtype(arrow_types[offline_type]))
        elif offline_type == "int":
            frame[name] = frame[name].astype("Int32")
        elif offline_type == "timestamp":
            frame[name] = pd.to_datetime(frame[name], unit="ms", utc=True)
    return frame


def _key_frame(keys: list[dict]):
    """The key columns a row removal matches on, typed like the feature group."""
    import pandas as pd

    frame = pd.DataFrame(keys, columns=["page_id", EVENT_TIME])
    frame[EVENT_TIME] = pd.to_datetime(frame[EVENT_TIME], unit="ms", utc=True)
    return frame


def _write_rows(fg, rows: list[dict], remove: bool) -> None:
    if remove:
        fg.remove_rows(_key_frame(rows), storage="offline")
    else:
        fg.insert(_frame(rows), wait=True)


def _write_from_file(name: str, version: int, rows_path: str, remove: bool) -> None:
    """Upsert or remove the rows of a JSON lines file in a feature group of the job's project; the child process of an isolated write."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    import hopsworks

    with open(rows_path, encoding="utf-8") as f:
        rows = [json.loads(line) for line in f]
    fg = hopsworks.login().get_feature_store().get_feature_group(name, version=version)
    _write_rows(fg, rows, remove)


_DESCRIBED_SITE = re.compile(
    r"^Pages of Confluence spaces at (?P<site>.+), copied by its Confluence sync job "
)


def _site_key(url: str) -> str:
    """`url` as a site is told apart: scheme and host without case, the path with it, since a Data Center server can serve `/Docs` and `/docs` as two sites."""
    parts = urllib.parse.urlsplit(url.strip())
    return f"{parts.scheme.lower()}://{parts.netloc.lower()}{parts.path.rstrip('/')}"


def _feature_group(fs, name: str, site: str, connector_id: int):
    """The pages feature group, created with its schema on the first run.

    Its description records the site and the data source, and a run writes only into a feature group whose description names both as they are now.

    Raises:
        _SyncError: When a feature group of that name exists that this data source's sync did not create, or that holds the pages of another site.
    """
    from hsfs.feature import Feature

    mark = m._owner_mark(connector_id)
    fg = fs.get_or_create_feature_group(
        name=name,
        version=1,
        description=f"Pages of Confluence spaces at {site}, copied by its Confluence sync job {mark}",
        primary_key=PRIMARY_KEY,
        event_time=EVENT_TIME,
        time_travel_format="DELTA",
        online_enabled=False,
        statistics_config=False,
    )
    if fg.id is None:
        fg.save(features=[Feature(n, type=t) for n, t in COLUMNS])
        return fg
    description = fg.description or ""
    if not description.endswith(mark):
        raise _SyncError(
            f"The feature group {name} was not created by the sync of this data source, so the sync does not write into it; "
            "sync into a new feature group, or delete that one"
        )
    described = _DESCRIBED_SITE.match(description)
    recorded = described.group("site") if described else None
    if recorded is None or _site_key(recorded) != _site_key(site):
        raise _SyncError(
            f"The feature group {name} holds the pages of {recorded or 'another site'}, but the data source now reads {site}, "
            "so the sync does not write into it; sync into a new feature group, or delete that one"
        )
    return fg


# endregion

# region State


@dataclass
class _SyncState:
    """What a run leaves for the next one: where the copy came from, the options of its last full fetch, and files to delete."""

    deployment: str
    base_url: str
    connector_id: int
    feature_group: str
    path: str
    cloud_id: str | None = None
    # The options the last complete full fetch ran with; different options force the next one.
    options: dict = field(default_factory=dict)
    last_full_ms: int | None = None
    runs_since_compaction: int = 0
    # Attachment files, relative to the path, that a row change made obsolete; deleted once no row lists them.
    cleanup: list[str] = field(default_factory=list)
    schema_version: int = STATE_SCHEMA_VERSION
    # Set before a run starts writing under new options and cleared by a complete full fetch: until then every run
    # fetches everything, since a failed run can leave rows written under options the next run no longer has.
    refresh_required: bool = False

    def _same_source(self, other: _SyncState) -> bool:
        return (
            self.deployment,
            _site_key(self.base_url),
            self.connector_id,
            self.feature_group,
            self.path,
        ) == (
            other.deployment,
            _site_key(other.base_url),
            other.connector_id,
            other.feature_group,
            other.path,
        ) and (
            self.cloud_id is None
            or other.cloud_id is None
            or self.cloud_id == other.cloud_id
        )


@dataclass
class _SyncConfig:
    """The job configuration the backend writes next to the job's program."""

    job_name: str
    connector_id: int
    connector_name: str
    feature_group_name: str
    path: str
    spaces: list[str]
    include_blog_posts: bool = True
    include_attachments: bool = True
    sync_mode: str = "INCREMENTAL"
    full_refresh_days: int = 7

    @classmethod
    def from_json(cls, config: dict) -> _SyncConfig:
        if config.get("schemaVersion") != CONFIG_SCHEMA_VERSION:
            raise _SyncError(
                f"Unsupported sync configuration version {config.get('schemaVersion')}; save the sync job again"
            )
        sync_config = cls(
            job_name=config["jobName"],
            connector_id=int(config["connectorId"]),
            connector_name=config["connectorName"],
            feature_group_name=config["featureGroupName"],
            path=config["path"].strip("/"),
            spaces=list(config.get("spaces") or []),
            include_blog_posts=config.get("includeBlogPosts", True) is not False,
            include_attachments=config.get("includeAttachments", True) is not False,
            sync_mode=config.get("syncMode") or "INCREMENTAL",
            full_refresh_days=int(config.get("fullRefreshDays") or 7),
        )
        if sync_config.sync_mode not in SYNC_MODES:
            raise _SyncError(f"Unknown sync mode {sync_config.sync_mode}")
        if not sync_config.spaces:
            raise _SyncError(
                "The sync job selects no spaces; save it with at least one"
            )
        return sync_config

    def _content_types(self) -> tuple[str, ...]:
        return CONTENT_TYPES if self.include_blog_posts else ("page",)

    def _options(self) -> dict:
        return {
            "spaces": sorted(key.lower() for key in self.spaces),
            "include_blog_posts": self.include_blog_posts,
            "include_attachments": self.include_attachments,
            "converter": CONVERTER_VERSION,
        }


# endregion

# region Run


@dataclass
class _RunResult:
    listed: int = 0
    fetched: int = 0
    upserted: int = 0
    rechecked: int = 0
    removed: int = 0
    attachments_written: int = 0
    attachments_skipped: int = 0
    unconverted: int = 0
    # Pages kept as last copied because their labels or attachments could not be listed whole.
    incomplete: int = 0
    full: bool = False
    unlisted_spaces: list[str] = field(default_factory=list)


class _SyncRun:
    """One execution of a sync job.

    `source` reads Confluence, `writer` writes the feature group, and the attachments directory is `fs_root / config.path`, listed in rows as `project_root / config.path`.
    `identity` is the state the copy's origin is recorded as: deployment, base URL, cloud id, connector id, feature group and path.
    """

    def __init__(
        self,
        config: _SyncConfig,
        identity: _SyncState,
        source: _Source,
        writer: _FeatureGroupWriter,
        fs_root: Path,
        project_root: str,
        holder: str,
        is_running: Callable[[str], bool | None],
        clock: Callable[[], float] = time.time,
    ):
        self._config = config
        self._identity = identity
        self._source = source
        self._writer = writer
        self._target = fs_root / config.path
        self._dataset = fs_root / config.path.split("/", 1)[0]
        self._prefix = f"{project_root.rstrip('/')}/{config.path}"
        self._holder = holder
        self._is_running = is_running
        self._clock = clock
        self._lease: _Lease | None = None
        self._seq = 0
        self._index: dict[str, _Indexed] = {}
        self._listing: dict[str, _Listed] = {}
        self._spaces: dict[str, _Space] = {}
        self._result = _RunResult()

    def _run(self) -> _RunResult:
        # A missing dataset means the HopsFS mount is absent or the path is wrong; directories below it are ours.
        if not self._dataset.is_dir():
            raise _SyncError(f"The dataset {self._dataset.name} does not exist")
        self._target.parent.mkdir(parents=True, exist_ok=True)
        with _Lease(
            self._target, self._holder, self._is_running, self._clock
        ) as self._lease:
            self._claim_path()
            state = self._start_state()
            self._index = self._writer._index()
            options = self._config._options()
            if state.options != options and not state.refresh_required:
                state.refresh_required = True
                self._checkpoint(state)
            now_ms = int(self._clock() * 1000)
            full = (
                self._config.sync_mode == "FULL_LOAD"
                or state.last_full_ms is None
                or now_ms - state.last_full_ms
                >= self._config.full_refresh_days * DAY_MS
                or state.options != options
                or state.refresh_required
            )
            self._result.full = full
            duplicates = self._list()
            wanted = [
                (item.id, item.content_type)
                for item in self._listing.values()
                if item.id not in duplicates and (full or self._changed(item))
            ]
            found = self._copy(wanted, state)
            if self._result.unlisted_spaces:
                self._checkpoint(state)
                raise _SyncError(
                    f"Could not list every page of {', '.join(self._result.unlisted_spaces)}; "
                    f"upserted {self._result.upserted} pages and removed nothing, so the copy of those spaces stays as it was. "
                    "Check that the token can still read them, or remove them from the sync job"
                )
            unseen = [
                (page_id, indexed.content_type)
                for page_id, indexed in self._index.items()
                if page_id not in self._listing
            ]
            unseen += [(i, self._listing[i].content_type) for i in sorted(duplicates)]
            unseen += [(i, t) for i, t in wanted if i not in found and i in self._index]
            self._reconcile(unseen, state)
            if self._result.incomplete:
                self._checkpoint(state)
                raise _SyncError(
                    f"Could not list the labels or attachments of {self._result.incomplete} pages; "
                    f"upserted {self._result.upserted} pages, kept the last copy of those and removed nothing, "
                    "so the next run fetches them again"
                )
            # Every listing and re-check succeeded, so the files no row lists any more can go.
            self._clean_up(state)
            if full:
                self._collect_garbage()
                state.last_full_ms = now_ms
                state.options = options
                state.refresh_required = False
            if self._result.upserted or self._result.removed:
                state.runs_since_compaction += 1
            self._checkpoint(state)
            if state.runs_since_compaction >= COMPACT_EVERY_RUNS:
                self._writer._compact()
                state.runs_since_compaction = 0
                self._checkpoint(state)
                _logger.info("Compacted the feature group's files")
            return self._result

    def _start_state(self) -> _SyncState:
        """The previous run's state, checked against this job's source and destination, or a fresh one.

        Raises:
            _SyncError: When the feature group was filled from another source or for another destination.
        """
        expected = _SyncState(**self._identity.__dict__)
        try:
            state, self._seq = _read_state(self._target, STATE_DIR, _SyncState)
        except _SyncError:
            _logger.warning(
                "The sync state cannot be read; this run fetches every page again"
            )
            self._seq = _latest_seq(self._target, STATE_DIR)
            return expected
        if state is None:
            return expected
        if state.schema_version != STATE_SCHEMA_VERSION or not state._same_source(
            expected
        ):
            raise _SyncError(
                f"The feature group {self._config.feature_group_name} was filled from another Confluence site, "
                "data source or path; sync into a new feature group"
            )
        state.cloud_id = state.cloud_id or expected.cloud_id
        return state

    def _claim_path(self) -> None:
        """Record this job's data source and feature group as the owner of the path, or refuse a path another one owns.

        A path with no owner file is claimed only when it holds nothing but this job's state.

        Raises:
            _SyncError: When the path belongs to another data source or feature group, or its owner cannot be told.
        """
        owner = {
            "connector_id": self._config.connector_id,
            "feature_group": self._config.feature_group_name,
        }
        owner_file = self._target / OWNER_FILE
        if owner_file.exists():
            try:
                recorded = json.loads(owner_file.read_text())
            except ValueError:
                recorded = None
            if recorded == owner:
                return
            raise _SyncError(
                f"The path {self._config.path} holds the files of another sync, which this job does not write. "
                "Choose a new path, or delete that directory."
            )
        if self._target.is_dir() and any(
            p.name != STATE_DIR for p in self._target.iterdir()
        ):
            raise _SyncError(
                f"The path {self._config.path} holds files that this job cannot tell are its own. "
                "Choose a new path, or delete that directory."
            )
        m._atomic_write(owner_file, json.dumps(owner).encode())

    def _list(self) -> set[str]:
        """List every selected space into `self._listing`, noting the spaces that could not be listed whole; the ids seen twice."""
        duplicates: set[str] = set()
        types = self._config._content_types()
        for key in self._config.spaces:
            try:
                space = self._source._space(key)
            except _HostRefused:
                raise
            except _SyncError as e:
                _logger.warning("Space %s cannot be read: %s", key, e)
                space = None
            if space is None:
                self._result.unlisted_spaces.append(key)
                continue
            self._spaces[space.key] = space
            for content_type in types:
                try:
                    for item in self._source._listing(space, content_type):
                        self._progress()
                        if item.id in self._listing:
                            duplicates.add(item.id)
                        else:
                            self._listing[item.id] = item
                except _HostRefused:
                    raise
                except _SyncError as e:
                    _logger.warning("Listing space %s stopped: %s", space.key, e)
                    if space.key not in self._result.unlisted_spaces:
                        self._result.unlisted_spaces.append(space.key)
        self._result.listed = len(self._listing)
        _logger.info(
            "Listed %d pages and blog posts in %d spaces",
            self._result.listed,
            len(self._spaces),
        )
        return duplicates

    def _changed(self, item: _Listed) -> bool:
        """Whether a listed page differs from its row in anything the listing shows: version, space, place in the page tree, or names derived from other pages."""
        indexed = self._index.get(item.id)
        if indexed is None:
            return True
        space = self._spaces.get(item.space_key)
        ancestors = self._ancestors(item.ancestors, item.parent_id, item.parent_type)
        return (
            indexed.version != item.version
            or indexed.content_type != item.content_type
            or indexed.space_key != item.space_key
            or (space is not None and indexed.space_name != space.name)
            or indexed.ancestor_ids != [i for i, _ in ancestors]
            or indexed.ancestor_titles != [title for _, title in ancestors]
        )

    def _ancestors(
        self,
        known: list[tuple[str, str | None]] | None,
        parent_id: str | None,
        parent_type: str | None,
    ) -> list[tuple[str, str | None]]:
        """The page tree above a page, root first: as the source gave it, or by walking parents through the listing and the source's folders."""
        if known is not None:
            return list(known)
        chain: list[tuple[str, str | None]] = []
        seen: set[str] = set()
        while parent_id and parent_id not in seen:
            seen.add(parent_id)
            listed = self._listing.get(parent_id)
            if parent_type in (None, "page") and listed is not None:
                chain.append((parent_id, listed.title))
                parent_id, parent_type = listed.parent_id, listed.parent_type
            elif parent_type == "folder":
                folder = self._source._folder(parent_id)
                if folder is None:
                    chain.append((parent_id, None))
                    break
                chain.append((parent_id, folder[0]))
                parent_id, parent_type = folder[1], folder[2]
            else:
                chain.append((parent_id, None))
                break
        chain.reverse()
        return chain

    def _copy(self, refs: list[tuple[str, str]], state: _SyncState) -> set[str]:
        """Fetch the pages of `refs` that are current in a selected space and upsert them; the ids of those current pages.

        Each batch's new attachment files are published before its rows are committed; the files the rows no longer list are deleted at the end of a complete run.
        A page whose labels or attachments cannot be listed whole keeps its last copy and is counted in `incomplete`.
        """
        current: set[str] = set()
        pending: list[dict] = []
        pending_bytes = 0
        chunk_size = CLOUD_PAGE_SIZE
        with ThreadPoolExecutor(max_workers=FETCH_WORKERS) as pool:
            for chunk in _chunks(refs, chunk_size):
                self._progress()
                pages = self._source._fetch(chunk, self._spaces)
                self._result.fetched += len(pages)
                names = self._source._names(
                    {
                        i
                        for page in pages
                        for i in (page.author_id, page.last_modified_by_id)
                        if i and (page.author is None or page.last_modified_by is None)
                    }
                )
                rows = pool.map(self._row, pages, [names] * len(pages))
                for page, row in zip(pages, rows, strict=True):
                    current.add(page.id)
                    if row is None:
                        self._result.incomplete += 1
                        continue
                    pending.append(row)
                    pending_bytes += len(json.dumps(row).encode())
                    if (
                        len(pending) >= UPSERT_BATCH
                        or pending_bytes >= UPSERT_BATCH_BYTES
                    ):
                        self._commit(pending, state)
                        pending, pending_bytes = [], 0
        if pending:
            self._commit(pending, state)
        return current

    def _row(self, page: _Page, names: dict[str, str]) -> dict | None:
        """The feature group row of a fetched page, writing its attachment files first; runs on the fetch workers.

        None, with nothing written, when the page's labels or attachments cannot be listed whole: a row with fewer would drop files that still exist.
        """
        try:
            labels = (
                page.labels if page.labels is not None else self._source._labels(page)
            )
            attachments = (
                self._source._attachments(page)
                if self._config.include_attachments
                else []
            )
        except _Incomplete as e:
            _logger.warning("Keeping the last copy of page %s: %s", page.id, e)
            return None
        paths, files, skipped = self._publish_attachments(page, attachments)
        ancestors = self._ancestors(page.ancestors, page.parent_id, page.parent_type)
        try:
            body = _to_markdown(
                page.body_storage,
                paths,
                self._source._web_base(),
                page.space_key,
                page.title,
            )
        except Exception as e:
            # The type only: a converter's message can quote the page.
            _logger.warning(
                "Keeping page %s without Markdown, which could not be converted (%s)",
                page.id,
                type(e).__name__,
            )
            self._result.unconverted += 1
            body = None
        indexed = self._index.get(page.id)
        space = self._spaces[page.space_key]
        return {
            "page_id": page.id,
            "content_type": page.content_type,
            "space_key": space.key,
            "space_name": space.name,
            "title": _clean(page.title),
            "parent_id": page.parent_id,
            "ancestor_ids": [i for i, _ in ancestors],
            "ancestor_titles": [
                _clean(t) if t is not None else None for _, t in ancestors
            ],
            "labels": sorted(labels),
            "author_id": page.author_id,
            "author": page.author or names.get(page.author_id or ""),
            "last_modified_by_id": page.last_modified_by_id,
            "last_modified_by": page.last_modified_by
            or names.get(page.last_modified_by_id or ""),
            "version": page.version,
            # The row's merge key: a page keeps the creation time it was first copied with.
            "created_at": indexed.created_ms
            if indexed is not None
            else page.created_ms,
            "updated_at": page.updated_ms,
            "web_url": page.web_url,
            "body": _clean(body) if body is not None else None,
            "body_storage": _clean(page.body_storage),
            "attachments": files,
            "attachments_skipped": skipped,
        }

    def _publish_attachments(
        self, page: _Page, attachments: list[_Attachment]
    ) -> tuple[dict[str, str], list[str], int]:
        """Write the page's attachments under their immutable paths; their full paths by attachment name and as a sorted list, and how many were left out."""
        paths: dict[str, str] = {}
        files: list[str] = []
        skipped = 0
        for attachment in attachments:
            relative = f"{page.id}/{attachment.id}/{attachment.version}/{_safe_name(attachment.title)}"
            target = self._target / relative
            if not target.exists():
                if (
                    attachment.size is not None
                    and attachment.size > MAX_ATTACHMENT_BYTES
                ):
                    skipped += 1
                    continue
                target.parent.mkdir(parents=True, exist_ok=True)
                partial = target.with_name(f".{uuid.uuid4().hex}.part")
                try:
                    written = self._source._download(attachment, partial)
                    if written:
                        _replace(partial, target)
                        self._result.attachments_written += 1
                finally:
                    partial.unlink(missing_ok=True)
                if written is False:
                    skipped += 1
                    continue
                if written is None:
                    continue
            paths.setdefault(attachment.title, f"{self._prefix}/{relative}")
            files.append(f"{self._prefix}/{relative}")
        # Unlocked across the fetch workers: a lost count is harmless.
        self._result.attachments_skipped += skipped
        return paths, sorted(files), skipped

    def _commit(self, rows: list[dict], state: _SyncState) -> None:
        """Upsert `rows`, recording in the state before the upsert the attachment files they no longer list, which a complete run deletes."""
        obsolete = []
        for row in rows:
            indexed = self._index.get(row["page_id"])
            if indexed is not None:
                kept = set(row["attachments"])
                obsolete += [p for p in indexed.attachments if p not in kept]
        if obsolete:
            state.cleanup = sorted(
                set(state.cleanup) | {self._relative(p) for p in obsolete}
            )
            self._checkpoint(state)
        self._writer._upsert(rows)
        self._result.upserted += len(rows)
        for row in rows:
            self._index[row["page_id"]] = _Indexed(
                content_type=row["content_type"],
                space_key=row["space_key"],
                space_name=row["space_name"],
                ancestor_ids=row["ancestor_ids"],
                ancestor_titles=row["ancestor_titles"],
                version=row["version"],
                created_ms=row["created_at"],
                attachments=row["attachments"],
            )
        _logger.info("Upserted %d pages so far", self._result.upserted)

    def _reconcile(self, unseen: list[tuple[str, str]], state: _SyncState) -> None:
        """Ask Confluence about the pages the listing did not show: upsert those current in a selected space, remove the rows of the rest.

        A page of a content type the job no longer selects is removed without asking.
        Nothing is removed once a page's labels or attachments could not be listed whole, since the run then fails.
        """
        if not unseen:
            return
        types = self._config._content_types()
        selected = [ref for ref in unseen if ref[1] in types]
        self._result.rechecked = len(selected)
        current = set()
        for chunk in _chunks(selected, CLOUD_PAGE_SIZE):
            self._progress()
            current |= self._source._current(chunk, self._spaces)
        kept = self._copy([ref for ref in selected if ref[0] in current], state)
        if self._result.incomplete:
            return
        gone = sorted(
            {
                page_id
                for page_id, _ in unseen
                if page_id not in kept and page_id in self._index
            }
        )
        if not gone:
            return
        files = {self._relative(p) for i in gone for p in self._index[i].attachments}
        if files:
            state.cleanup = sorted(set(state.cleanup) | files)
            self._checkpoint(state)
        self._writer._remove(
            [{"page_id": i, EVENT_TIME: self._index[i].created_ms} for i in gone]
        )
        for page_id in gone:
            del self._index[page_id]
        self._result.removed = len(gone)
        _logger.info(
            "Removed %d pages that are no longer in the selected spaces", len(gone)
        )

    def _relative(self, full_path: str) -> str:
        """An attachment path from a row, relative to the job's path.

        Raises:
            _SyncError: For a path outside the job's path, which the run never deletes.
        """
        prefix = self._prefix + "/"
        relative = full_path[len(prefix) :]
        if not full_path.startswith(prefix) or not _attachment_file(relative):
            raise _SyncError(
                f"Not deleting {full_path!r}: it is not a file of this sync"
            )
        return relative

    def _clean_up(self, state: _SyncState) -> None:
        """Delete the recorded obsolete files that no row lists any more, with the directories they leave empty.

        An entry that does not name an attachment file under the job's path, which a state file edited or damaged outside the job can hold, is skipped.
        """
        entries = state.cleanup if isinstance(state.cleanup, list) else [state.cleanup]
        if not entries:
            return
        listed = {p for indexed in self._index.values() for p in indexed.attachments}
        refused = 0
        for relative in entries:
            if not isinstance(relative, str) or not _attachment_file(relative):
                refused += 1
            elif f"{self._prefix}/{relative}" not in listed:
                self._delete(relative)
        if refused:
            _logger.warning(
                "Skipped %d recorded deletions that name no attachment file of this sync",
                refused,
            )
        state.cleanup = []
        self._checkpoint(state)

    def _delete(self, relative: str) -> None:
        path = self._target / relative
        path.unlink(missing_ok=True)
        directory = path.parent
        while directory != self._target:
            try:
                directory.rmdir()
            except OSError:
                break
            directory = directory.parent

    def _collect_garbage(self) -> None:
        """Delete the attachment files no row lists, such as those a run published before failing to commit its rows, and downloads a killed run left.

        Only files laid out as `<page id>/<attachment id>/<version>/<file name>` are considered; anything else under the path is left alone.
        """
        listed = {p for indexed in self._index.values() for p in indexed.attachments}
        removed = 0
        for page_dir in list(self._target.iterdir()) if self._target.is_dir() else []:
            if not page_dir.is_dir() or not _ID.fullmatch(page_dir.name):
                continue
            for path in page_dir.glob("*/*/*"):
                relative = path.relative_to(self._target).as_posix()
                if (
                    path.is_file()
                    and _attachment_file(relative, partial=True)
                    and f"{self._prefix}/{relative}" not in listed
                ):
                    self._delete(relative)
                    removed += 1
            self._progress()
        if removed:
            _logger.info("Deleted %d attachment files no page lists", removed)

    def _checkpoint(self, state: _SyncState) -> None:
        self._seq += 1
        _write_state(self._target, STATE_DIR, state, self._seq)

    def _progress(self) -> None:
        if self._lease is not None:
            self._lease._touch()


def _clean(text: str) -> str:
    """`text` without unpaired surrogates, which JSON from Confluence can carry and Parquet cannot store."""
    return text.encode("utf-8", "replace").decode("utf-8")


def _attachment_file(relative: str, partial: bool = False) -> bool:
    """Whether a path relative to the job's path is laid out as an attachment file, `<page id>/<attachment id>/<version>/<file name>`, the name as `_safe_name` writes it.

    With `partial`, the name of a download in progress counts too.
    """
    parts = relative.split("/")
    return (
        len(parts) == 4
        and all(_ID.fullmatch(p) for p in parts[:2])
        and _VERSION.fullmatch(parts[2]) is not None
        and (
            parts[3] == _safe_name(parts[3])
            or (partial and _PARTIAL.fullmatch(parts[3]) is not None)
        )
    )


# endregion

# region Job entry point


def _access_provider(connector, first: str) -> Callable[[], tuple[str, int | None]]:
    """The Authorization header for the client: `first`, then a new one from the backend each time the client asks again."""
    given = [first]

    def provide() -> tuple[str, int | None]:
        if given:
            return given.pop(), None
        return connector._access()["authorization"], None

    return provide


def _main(argv: list[str] | None = None) -> None:
    """Run the sync job named by `--config`; the scheduler's `-start_time` argument is ignored."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    parser = argparse.ArgumentParser(
        description="Mirror Confluence spaces into a feature group"
    )
    parser.add_argument("--config", required=True)
    args, _ = parser.parse_known_args(argv)

    fs_root = Path(os.environ.get("HOPSFS_MOUNT", "/hopsfs"))
    if not fs_root.is_dir():
        raise _SyncError(
            f"The HopsFS mount {fs_root} is missing; Confluence sync jobs need mount_hopsfs_in_python_job enabled"
        )
    config = _SyncConfig.from_json(
        json.loads((fs_root / _project_relative(args.config)).read_text())
    )
    _require_converter()

    import hopsworks

    project = hopsworks.login()
    fs = project.get_feature_store()
    connector = fs.get_data_source(config.connector_name).storage_connector
    if connector.id != config.connector_id or connector.type != "CONFLUENCE":
        raise _SyncError(
            f"Data source {config.connector_name} is no longer the one this job was created for; "
            "recreate the sync job"
        )
    access = connector._access()
    client = _ConfluenceClient(
        access["apiBaseUrl"],
        _access_provider(connector, access["authorization"]),
        session=_pinned_session(access.get("allowedPrivateHost")),
        media_host=CLOUD_MEDIA_HOST if connector.deployment == "CLOUD" else None,
    )
    source = (
        _CloudSource(client, connector.base_url)
        if connector.deployment == "CLOUD"
        else _DataCenterSource(client, connector.base_url)
    )
    identity = _SyncState(
        deployment=connector.deployment,
        base_url=connector.base_url,
        connector_id=connector.id,
        feature_group=config.feature_group_name,
        path=config.path,
        cloud_id=connector.cloud_id,
    )
    writer = _FeatureGroupWriter(
        _feature_group(fs, config.feature_group_name, connector.base_url, connector.id),
        isolated=True,
    )
    execution_id = (
        os.environ.get("HOPSWORKS_JOB_EXECUTION_ID") or f"local-{uuid.uuid4().hex}"
    )
    try:
        result = _SyncRun(
            config,
            identity,
            source,
            writer,
            fs_root,
            f"/Projects/{project.name}",
            f"{config.job_name}/{execution_id}",
            _execution_liveness(project, config.job_name),
        )._run()
    except _LeaseHeld as e:
        # A scheduled run that fires during a long backfill has nothing to do; it is not a failure.
        _logger.info("%s; this run does nothing", e)
        return
    _logger.info(
        "%s fetch: listed %d pages, upserted %d, re-checked %d, removed %d; %d attachment files written, "
        "%d left out as too large; %d pages kept without Markdown",
        "Full" if result.full else "Incremental",
        result.listed,
        result.upserted,
        result.rechecked,
        result.removed,
        result.attachments_written,
        result.attachments_skipped,
        result.unconverted,
    )


# endregion
