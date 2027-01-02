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
"""Calls to the app of an `ontology` factory system, through the Hopsworks app proxy.

The app serves the Auto-Ontology HTTP API under `/api` at `/hopsworks-api/pythonapp/<project>/<app>/`.
The proxy admits a client that holds an API key or a JWT when it sends a proxy token, minted for that app, as the `proxy_session` cookie; the proxy then signs the caller's username for the app, which decides what the caller's project role may do.
Only the project copy of the ontology graph is found without the app, through the dataset API, for a member who cannot mint the token, and the system's semantic project through the semantic layer, by its root.
"""

from __future__ import annotations

import json
import logging
import re
import time
import weakref
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import requests
from hopsworks_common import client, semantic_layer
from hopsworks_common.client.exceptions import RestAPIError, SemanticLayerException
from hopsworks_common.core import dataset_api, semantic_layer_api


if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator


_logger = logging.getLogger(__name__)

MAX_ROWS = 100
_PROXY_COOKIE = "proxy_session"
# Hopsworks' error code when it mints no app proxy token for the caller: `hopsable_proxy_enabled` is false, which
# stops a client with an API key, and on a backend before 5.3 a session too.
_PROXY_TOKENS_OFF = "120012"
_SSE_DATA = "data:"
_SSE_DONE = "[DONE]"
# A cached token is minted again this long before the backend's expiry.
_TOKEN_MARGIN_MS = 60_000
# The app sends an SSE comment every 0.25 s while it works, so a silence this long is a dead connection.
_READ_TIMEOUT_S = 120.0
# Minting a proxy token is one database write on the backend.
_MINT_TIMEOUT_S = 30.0

_STATUS_PATH = "api/semantic-compilation/status"
_SOURCES_PATH = "api/sources"
_DATABASES_PATH = "api/datasources/dbs"
_GRAPH_PATH = "api/graph"
_HISTORY_PATH = "api/graph/history"
_RESTORE_PATH = "api/graph/restore"
_DRAFT_PATH = "api/metric-drafts/{}"
_DOCUMENTS_PATH = "api/documents"
_ITEMS_PATH = "api/documents/items"
# What a document is read as, the app's DOCUMENT_KINDS; other stands alone: such a document is only indexed for search.
DOCUMENT_KINDS = ("glossary", "guide", "policy", "other")
# What was extracted from a document, which a deletion of its file takes or leaves.
DOCUMENT_EXTRACTED = ("passages", "statements")
# The app's MAX_REMOVE: the documents one deletion names at most.
DOCUMENTS_DELETE_LIMIT = 200
_TERMS_BULK_PATH = "api/terms/bulk"
# The most Terms the app certifies or removes in one write.
TERMS_BULK_LIMIT = 200
# One write of up to TERMS_BULK_LIMIT Terms, then a publication of the graph, which uploads and verifies a checkpoint.
_TERMS_BULK_TIMEOUT_S = 120.0
# A confirmation saves and compiles the drafted metric, then waits up to about a minute for the gateway to serve it.
_CONFIRM_TIMEOUT_S = 300.0
# The root the app gives the system's semantic project, relative to the project.
_SEMANTIC_ROOT = "Resources/ontology/{}/semantic"
# The file compile replaces at each run, and the line it starts with, which names the system; an adopted project is found by it.
_GENERATED = "models/generated.yml"
_GENERATED_HEADER = "# Generated from the ontology of system {}."
# A restore copies and verifies the checkpoint, publishes it, and then copies and verifies every other accepted generation.
_RESTORE_TIMEOUT_S = 900.0
# A checkpoint id, alone or as its directory's name.
_CHECKPOINT_ID = re.compile(r"(?:checkpoint-)?([0-9a-f]{32})")

# The project's copy of a system's graph, which every member reads; the owner's store is in the system's directory.
_COPY_DIR = "Resources/ontology/{}/graph"
# A complete copy is renamed into place under this name; an upload under way is `.tmp-<id>`.
_COPY_NAME = re.compile(r"checkpoint-(\d+)-(.+)")
# In every copy beside its relate store: the copy's name, generation and the accepted checkpoint it copies.
_COPY_MANIFEST = "publication.json"
# The dataset API answers a missing path with HTTP 400 and this code (PATH_NOT_FOUND), not 404.
_PATH_NOT_FOUND = 110018

# Per client: a login creates a new client, so a token never outlives the user or the host it was minted for.
_tokens: weakref.WeakKeyDictionary[Any, dict[tuple[Any, str], tuple[str, int]]] = (
    weakref.WeakKeyDictionary()
)


class _Unreadable:
    """A readiness probe the caller may not read, or the app does not serve."""

    __slots__ = ()


_UNVERIFIED = _Unreadable()


def _proxy_token(app_name: str) -> str:
    """A proxy token for the app, reused until shortly before it expires.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app does not exist, the caller is not a Data owner or Data scientist of the project, or the cluster has `hopsable_proxy_enabled` off and the caller holds an API key.
    """
    _client = client._get_instance()
    minted_for_client = _tokens.setdefault(_client, {})
    key = (_client._project_id, app_name)
    cached = minted_for_client.get(key)
    if cached and cached[1] - _TOKEN_MARGIN_MS > time.time() * 1000:
        return cached[0]
    minted = _client._send_request(
        "POST",
        ["project", _client._project_id, "apps", app_name, "proxy-token"],
        timeout=_MINT_TIMEOUT_S,
    )
    minted_for_client[key] = (minted["token"], int(minted.get("expiresAt") or 0))
    return minted["token"]


def _url(app_name: str, path: str) -> str:
    _client = client._get_instance()
    return "/".join(
        [
            _client._base_url.rstrip("/"),
            "hopsworks-api/pythonapp",
            quote(str(_client._project_name), safe=""),
            quote(app_name, safe=""),
            path.lstrip("/"),
        ]
    )


def _request(
    method: str,
    app_name: str,
    path: str,
    params: dict[str, Any] | None = None,
    body: dict[str, Any] | None = None,
    stream: bool = False,
    timeout: float | tuple[float, float] = 30.0,
) -> requests.Response:
    """Send one request to the app; only the proxy token goes with it, never the caller's API key or JWT.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The proxy or the app answered with a status other than 2xx.
    """
    url = _url(app_name, path)
    response = requests.request(
        method,
        url,
        params={k: v for k, v in (params or {}).items() if v is not None} or None,
        json=body,
        headers={"Accept": "text/event-stream"} if stream else None,
        cookies={_PROXY_COOKIE: _proxy_token(app_name)},
        verify=client._get_instance()._verify,
        stream=stream,
        timeout=timeout,
    )
    if response.status_code // 100 != 2:
        raise RestAPIError(url, response)
    return response


def _get(app_name: str, path: str, params: dict[str, Any] | None = None) -> Any:
    return _request("GET", app_name, path, params=params).json()


def _post(app_name: str, path: str, body: dict[str, Any] | None = None) -> Any:
    return _request("POST", app_name, path, body=body).json()


def _ask(
    app_name: str,
    question: str,
    conversation_id: str | None = None,
    evidence: str | None = None,
    timeout: float = 900.0,
) -> Iterator[dict[str, Any]]:
    """Run one text-to-SQL turn and yield its SSE events as they arrive.

    Without `conversation_id` the turn is stateless: no history, nothing saved, and no `charts` event.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused the question, for example 403 for a role without chat or 409 when the ontology is not compiled or the conversation has a turn running.
        TimeoutError: The run took longer than `timeout` seconds.
    """
    body: dict[str, Any] = {"question": question}
    if conversation_id:
        body["conversation_id"] = conversation_id
    if evidence:
        body["evidence"] = evidence
    deadline = time.monotonic() + timeout
    response = _request(
        "POST",
        app_name,
        "api/chat/completions",
        body=body,
        stream=True,
        timeout=(30.0, min(timeout, _READ_TIMEOUT_S)),
    )
    response.encoding = "utf-8"

    def lines() -> Iterator[str]:
        for line in response.iter_lines(chunk_size=None, decode_unicode=True):
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f"{app_name} did not answer within {timeout:.0f} seconds"
                )
            yield line

    with response:
        yield from _events(lines())


def _events(lines: Iterable[str]) -> Iterator[dict[str, Any]]:
    """The JSON objects on the `data:` lines of an SSE stream, up to `data: [DONE]`.

    Comments (`: ping`), blank lines and payloads that are not a JSON object are skipped: losing one progress event is better than losing the answer.
    """
    for line in lines:
        if not line.startswith(_SSE_DATA):
            continue
        payload = line[len(_SSE_DATA) :].strip()
        if payload == _SSE_DONE:
            return
        if not payload:
            continue
        try:
            event = json.loads(payload)
        except json.JSONDecodeError as err:
            # A payload can hold answer rows or document passages, so only its length goes to the log.
            _logger.warning(
                "Skipping an SSE payload of %d characters that is not JSON: %s",
                len(payload),
                err,
            )
            continue
        if isinstance(event, dict):
            yield event


def _rows(raw: Any) -> list[dict[str, Any]]:
    # The agent sends the records themselves, or a one-item list holding them as a JSON string.
    if isinstance(raw, list) and len(raw) == 1 and isinstance(raw[0], str):
        try:
            raw = json.loads(raw[0])
        except json.JSONDecodeError:
            return []
    if isinstance(raw, dict):
        raw = [raw]
    if not isinstance(raw, list):
        return []
    return [row for row in raw if isinstance(row, dict)]


def _answer(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """Fold the events of one turn into its answer.

    Returns:
        `answer`, `sql` (the SQL the semantic layer planned, which Trino ran), `rows` (at most `MAX_ROWS`), `row_count` (before the cut), `truncated`, `reasoning` (one line per step), `chart` (the `charts` event's content, or None), `sources` (where the answer came from and when: the ontology generation, the semantic query, the entity resolutions and the models used, or None from an app that does not record them), `semantic_query` (what the answer asked of the system's semantic project: its `kind`, `project`, `build` and `request`, or None), `draft` (a metric drafted for a question no metric answers, with its `id`, `hash`, `words`, `definition` and `state`, or None) and `passages` (the passages of the system's documents the answer rests on, as the app's sources record them: those the answer cites, with the `number` its text gives them, then those the query was planned with, whose `number` is None; empty for an answer that rests on no document).

    Raises:
        RuntimeError: The run reported an error, or ended without a result.
    """
    steps: list[str] = []
    sql = ""
    planned = None
    result: dict[str, Any] | None = None
    chart = None
    sources = None
    for event in events:
        kind = event.get("type")
        if kind == "step":
            steps.append(_step_line(event))
        elif kind == "sql":
            sql = str(event.get("sql") or "")
            planned = event.get("semantic_query") or planned
        elif kind == "result":
            result = event.get("answer") or {}
            sources = event.get("sources")
        elif kind == "charts":
            chart = event.get("content")
        elif kind == "error":
            raise RuntimeError(
                f"the ontology agent failed: {event.get('message') or 'unknown error'}"
            )
    if result is None:
        raise RuntimeError(
            "the run ended without an answer: it was cancelled, or the question does not map to the data"
        )
    semantic = (
        result.get("semantic_query") or (sources or {}).get("semantic_query") or planned
    )
    # The sources record gives each passage its place and link; an answer whose record could not be built carries the passages alone.
    passages = (sources or {}).get("passages") or result.get("passages") or []
    return {
        **_folded(result, sql),
        "reasoning": str(result.get("thoughts") or "\n".join(steps)),
        "chart": chart,
        "sources": sources,
        "semantic_query": semantic,
        "draft": result.get("draft") or (semantic or {}).get("draft"),
        "passages": [p for p in passages if isinstance(p, dict)],
    }


def _folded(result: dict[str, Any], sql: str = "") -> dict[str, Any]:
    """The text, SQL and rows of one answer as the app sends it, at most `MAX_ROWS` rows."""
    # A successful run puts its rows under sql_response_from_db; `result` only in the failure shape.
    rows = _rows(result.get("sql_response_from_db") or result.get("result"))
    return {
        "answer": str(result.get("response") or ""),
        "sql": str(result.get("sql_code") or sql),
        "rows": rows[:MAX_ROWS],
        "row_count": len(rows),
        "truncated": len(rows) > MAX_ROWS,
    }


def _draft_state(data: dict[str, Any]) -> dict[str, Any]:
    """A drafted metric as the app answers it, and its question's answer once it is served.

    Returns:
        `draft` (`id`, `name`, `label`, `hash`, `words`, `definition`, `state`, `message`, `build_id`) and `answer`, None until the draft is `completed`, else `answer`, `sql`, `rows`, `row_count`, `truncated`, `semantic_query` and `error` (why the question did not run).
    """
    answer = data.get("answer")
    if answer:
        answer = {
            **_folded(answer),
            "semantic_query": answer.get("semantic_query"),
            "error": answer.get("error"),
        }
    return {"draft": data["draft"], "answer": answer or None}


def _draft(app_name: str, draft_id: str) -> dict[str, Any]:
    """A metric chat drafted for the caller, and where its confirmation stands.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused: 404 for a draft that is not the caller's or does not exist.
    """
    path = _DRAFT_PATH.format(quote(draft_id, safe=""))
    return _draft_state(_get(app_name, path)["data"])


def _confirm_draft(
    app_name: str,
    draft_id: str,
    definition_hash: str,
    timeout: float = _CONFIRM_TIMEOUT_S,
) -> dict[str, Any]:
    """Add a metric chat drafted for the caller to the system's semantic project, and answer the question it was drafted for.

    `definition_hash` is the hash chat showed with the draft: what is confirmed.
    Repeating the call answers with where the first one left the draft and runs nothing again.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused: 404 for a draft that is not the caller's or does not exist, 409 for another hash or while another draft is being added.
    """
    path = _DRAFT_PATH.format(quote(draft_id, safe="")) + "/confirm"
    response = _request(
        "POST",
        app_name,
        path,
        body={"hash": definition_hash},
        timeout=(30.0, timeout),
    )
    return _draft_state(response.json()["data"])


def _term_metrics(app_name: str, term_id: str) -> dict[str, Any]:
    """The metrics of the system's served build that read a term's tables, and the fields over their columns.

    Returns:
        `metrics` (`id`, `name`, `label`, `description`, `type`, `origin`) and `dimensions` (`column_id`, `column_name`, `table_id`, `table_name`, `dimension`).

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app or its proxy refused the request.
    """
    return _get(app_name, f"api/terms/{quote(term_id, safe='')}/metrics")["data"]


def _semantic_project(app_name: str) -> Any:
    """The system's semantic project, found by the root the app gives it, which any member of the project can list, or else the existing project the system adopted, whose generated definitions name the system.

    A project whose generated definitions are missing or that the caller cannot read is not the adopted one.

    Raises:
        RuntimeError: The project has no semantic project with that root, nor one the system writes.
        hopsworks.client.exceptions.RestAPIError: The semantic layer refused the listing, for example because it is off.
        hopsworks.client.exceptions.SemanticLayerException: Reading a project's generated definitions failed with a server error.
    """
    root = _SEMANTIC_ROOT.format(app_name)
    projects = semantic_layer_api.SemanticLayerApi().get_projects()
    for found in projects:
        if _project_relative(found.root_path) == root:
            return found
    header = _GENERATED_HEADER.format(app_name)
    for found in projects:
        try:
            generated = found.read_file(_GENERATED).content or ""
        except SemanticLayerException as exc:
            if (exc.status_code or 0) >= 500:
                raise
            continue
        if generated.startswith(header):
            return found
    raise RuntimeError(
        f"the project has no semantic project rooted at {root}, nor one whose "
        f"{_GENERATED} {app_name} generated: {app_name}'s compile job generates it"
    )


def _project_relative(path: str | None) -> str:
    return re.sub(r"^(?:hdfs://[^/]*)?/*(?:Projects/[^/]+/)?", "", path or "").rstrip(
        "/"
    )


def _metrics(app_name: str) -> dict[str, Any]:
    """Every metric the system's semantic project serves, read from the semantic layer.

    Returns:
        `project`, `build` (the build that answered) and `metrics`, each with `name` (`<table>.<field>`), `table`, `field`, `label`, `description`, `datatype`, `expr`, `tags` and `group_by`.

    Raises:
        RuntimeError: The project has no semantic project of the system.
        hopsworks.client.exceptions.SemanticLayerException: The gateway refused, for example because no build is valid yet.
    """
    project = _semantic_project(app_name)
    # One gateway call: two can reach replicas that serve different builds.
    catalog = project.catalog()
    return {
        "project": project.name,
        "build": catalog.get("buildId"),
        "metrics": semantic_layer._metrics(catalog, None),
    }


def _checkpoint(app_name: str) -> dict[str, Any]:
    """The accepted checkpoint of the ontology graph the app serves, and where it is read with Cypher.

    A member who cannot mint the proxy token, an Observer or a client the cluster mints none for, gets the newest checkpoint in the project's copy instead, which catches up with the accepted one when a job ends.

    Returns:
        `checkpoint_id`, `generation` (the one the app serves), `head_generation` (the newest the history accepted, ahead of `generation` while the app installs it), `published_at`, `graph_model`, `owner_path` (the checkpoint's directory in the graph store, which only the owner, in whose home the system is, can read) and `project_copy` (the directory of the project's copies of the graph, which every member reads: the newest `checkpoint-<generation>-<id>` in it).
        For a member who cannot mint the token, `checkpoint_id` and `generation` are those of the newest copy whose manifest matches its name (`_project_copy`), `copy_path` is its directory, and `head_generation`, `published_at`, `graph_model` and `owner_path` are None.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app or its proxy refused the request, or Hopsworks refused the listing of the project's copy.
        RuntimeError: The app keeps the ontology in the layout before the relate graph store, whose system is deleted and built again, or the project has no copy of the graph yet whose manifest matches its name.
    """
    try:
        graph = _get(app_name, _GRAPH_PATH)
    except RestAPIError as exc:
        status = getattr(exc.response, "status_code", None)
        forbidden = _minting(exc) and status == RestAPIError.STATUS_CODE_FORBIDDEN
        if not (forbidden or _tokens_off(exc)):
            raise
        return _project_copy(app_name)
    if not graph.get("published") or "generation" not in graph:
        raise RuntimeError(
            f"{app_name} was built before its ontology moved to the relate graph store and has no accepted checkpoint: "
            "delete the system and build it again"
        )
    return {
        "checkpoint_id": graph["checkpoint_id"],
        "generation": graph["generation"],
        "head_generation": graph["head_generation"],
        "published_at": graph["published_at"],
        "graph_model": graph["graph_model"],
        "owner_path": f"{graph['path'].rstrip('/')}/{graph['checkpoint']}",
        "project_copy": graph["project_copy"],
    }


def _history(app_name: str) -> list[dict[str, Any]]:
    """The generations of the ontology graph that `_restore` can publish again, newest first: each accepted, retired or lost generation whose checkpoint directory is in the graph store.

    Returns:
        One dict per generation: `checkpoint_id`, `generation`, `epoch`, `state` (`accepted`, `retired` or `lost`), `accepted_at`, `origin` (what a restored generation was restored from, or None) and `head` (whether it is the generation the history accepted last).

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app or its proxy refused the request, 403 for a caller who is not a Data owner.
    """
    return _get(app_name, _HISTORY_PATH)["generations"]


def _restore(app_name: str, checkpoint_id: str) -> dict[str, Any]:
    """Publish the generation `checkpoint_id` of the ontology graph again, as the newest generation, which the app then serves.

    `checkpoint_id` may be given as its directory's name, `checkpoint-<id>`.

    Returns:
        `checkpoint_id`, `generation` and `epoch` of the new generation, and the `restored_from` id and `restored_generation`.

    Raises:
        ValueError: `checkpoint_id` is not a checkpoint id.
        hopsworks.client.exceptions.RestAPIError: The app or its proxy refused the restore: 403 for a caller who is not a Data owner, 404 when the history has no such generation or its directory is not in the graph store, 409 when the directory does not verify or the app cannot read it, 423 while a job of the system holds the lease.
    """
    found = _CHECKPOINT_ID.fullmatch(checkpoint_id.strip())
    if found is None:
        raise ValueError(
            f"{checkpoint_id!r} is not a checkpoint id: 32 hexadecimal digits, as `hops ontology history` lists them"
        )
    return _request(
        "POST",
        app_name,
        _RESTORE_PATH,
        body={"checkpoint_id": found.group(1)},
        timeout=(30.0, _RESTORE_TIMEOUT_S),
    ).json()


# region The system's documents


def _documents(app_name: str) -> list[dict[str, Any]]:
    """The documents the system reads, by path.

    Returns:
        One dict per document: `id`, `path`, `name`, `kinds` (an owner's, `kinds_set_by` names who, or its `documents` entry's), `status` (`read` or `failed` with `error`), `format`, `pages`, `pages_with_text`, `pages_scanned`, `pages_skipped`, `pages_failed`, `passages`, `read_at` (each None when the documents feature group cannot be read or the documents job has not read it), `scan_requested`, `scan_requested_by`, `scan_requested_at`, `items`, its statements counted by state, `rejected` only for a member who may certify, `state`, `extracted_at`, `extraction_version` and `link`.
        `state` is `indexed`, `pending` while a glossary, guide or policy waits for its statements to be extracted, `failed`, `removing` when the next documents run takes it out, `deleting` when the next run deletes its file, or `deleted`; None when the documents feature group cannot be read.
        A document whose file was asked to be deleted has `delete_requested_by`, `delete_requested_at`, `file_deleted_at` once the job deleted it, and `kept`, what was extracted from it that stays (`passages`, `statements`); it is listed for as long as something of it stays.
        `link` is the file's address in the Hopsworks file browser, relative to the Hopsworks host, `/p/<project id>/settings/fb/path/<folder>?file=<name>`; None when the app cannot read the project id.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app or its proxy refused the request.
    """
    return _get(app_name, _DOCUMENTS_PATH)["data"]


def _document_items(
    app_name: str,
    kinds: Iterable[str] = (),
    states: Iterable[str] = (),
    document_id: str | None = None,
) -> list[dict[str, Any]]:
    """What the system's documents state, ordered by kind, then name.

    `kinds` are labels (`Term`, `Acronym`, `Role`, `System`, `Process`, `Step`, `BusinessRule`), relationship types (`IS_A`, `PART_OF`, `RELATED_TO`, `PERFORMS`, `USES`, `ABOUT`, `SAME_AS`) or `addition`, and `states` are `extracted`, `certified` and `rejected`; empty for every one.

    Returns:
        One dict per statement: `kind`, `id`, `name`, `text`, `synonyms`, `languages`, `source` and `target` (a relationship's or an addition's ends), `state`, `decided_by`, `decided_at`, `documents`, `source_lost`, and `citations`, each with `document_id`, `path`, `quote`, `page`, `heading`, `sheet`, `cell_range`, `origin` and `link`; the quote and the place are None for a member whose role may not read the passages.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app or its proxy refused the request, 422 for an unknown kind or state.
    """
    params = {
        "kind": ",".join(kinds) or None,
        "state": ",".join(states) or None,
        "document_id": document_id,
    }
    return _get(app_name, _ITEMS_PATH, params)["data"]


def _document(
    app_name: str, name: str, listed: list[dict[str, Any]] | None = None
) -> dict[str, Any]:
    """The document `name` names: its id, its project-relative path, or its file name when one document has it, as `_documents` lists it.

    `listed` is that listing when the caller already has it, as when it names several documents.

    Raises:
        ValueError: No document, or more than one, has that name.
        hopsworks.client.exceptions.RestAPIError: The app or its proxy refused the listing.
    """
    if listed is None:
        listed = _documents(app_name)
    for key in ("id", "path"):
        found = [d for d in listed if d.get(key) == name.strip("/")]
        if found:
            return found[0]
    found = [d for d in listed if d.get("name") == name]
    if len(found) == 1:
        return found[0]
    if found:
        raise ValueError(
            f"{len(found)} documents of {app_name} are named {name}: name one by its path, "
            + ", ".join(sorted(str(d.get("path")) for d in found))
        )
    raise ValueError(
        f"{app_name} has no document {name}; `hops ontology documents list {app_name}` lists its documents"
    )


def _ask_scan(app_name: str, document_id: str) -> dict[str, Any]:
    """Ask for a scan of a document's pages without text, which the documents job does on its next run.

    Returns:
        The document, as `_documents` lists it, with `scan_requested` true.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused: 403 for a role that may not ask, 404 for an unknown document, 409 when no model that reads images can be used or the document has no page left to scan.
    """
    path = f"{_DOCUMENTS_PATH}/{quote(document_id, safe='')}/scan"
    return _post(app_name, path)["data"]


def _set_kinds(
    app_name: str, document_id: str, kinds: list[str] | None
) -> dict[str, Any]:
    """Have the documents job read a document as `kinds`, from its next run on, which extracts it again; None gives the document back its `documents` entry's kinds.

    Returns:
        The document, as `_documents` lists it.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused: 403 for a role that may not change them, 404 for an unknown document, 403 when a member who is not a Data owner makes a document a policy or a policy something else, 422 for an empty list, a kind other than `glossary`, `guide`, `policy` and `other`, or `other` with another kind.
    """
    path = f"{_DOCUMENTS_PATH}/{quote(document_id, safe='')}/kinds"
    return _request("PUT", app_name, path, body={"kinds": kinds}).json()["data"]


def _decide_item(
    app_name: str, kind: str, item_id: str, decision: str
) -> dict[str, Any]:
    """Certify or reject, as the caller, a statement of a document; `decision` is `certify` or `reject`.

    A certified statement is not replaced when its document changes, and a rejected one is kept so that the documents job does not take it from its document again.

    Returns:
        The statement, as `_document_items` lists it.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused: 403 for a role that may not decide, 404 when no statement of the kind has the id, 422 for an unknown kind.
    """
    path = f"{_ITEMS_PATH}/{quote(kind, safe='')}/{quote(item_id, safe='')}/{decision}"
    return _post(app_name, path)["data"]


def _delete_documents(
    app_name: str,
    document_ids: list[str],
    extracted: Iterable[str] = (),
    dry_run: bool = False,
) -> dict[str, Any]:
    """Ask for the files of up to `DOCUMENTS_DELETE_LIMIT` documents to be deleted from the project, which the documents job does on its next run, started now.

    `extracted` names what was extracted from them that goes with the files: `passages`, their passages in the passages feature group and the vector index with their page counts, and `statements`, what they state in the ontology graph.
    What it leaves out stays in the system without the file, and a later call can take it too.
    A certified statement stays in the graph without its source, and a statement other documents state too stays with a source fewer.
    Only the system's owner, as whom the job deletes the files, may ask, and only while a Data owner of the project.

    Returns:
        `data` and `job`.
        `data` has `dry_run`, `extracted`, `files`, each asked id with its `path`, whether it `deletes`, the `reason` when it does not and what is `kept` of it, and, with `dry_run`, `counts`: `files`, `passages`, `removed` (statements leaving the graph by kind), `statements`, `certified`, `shared` and `kept`.
        `job` is the documents job the deletion started, None with `dry_run` or when no file deletes.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused: 403 for a member other than the system's owner and for an owner who is not a Data owner, 409 while `ontology.yaml` keeps changing, 422 above the limit or for another name in `extracted`, 423 while one of the system's jobs holds the ontology and a dry run counts statements.
    """
    return _request(
        "POST",
        app_name,
        f"{_DOCUMENTS_PATH}/delete",
        body={
            "ids": document_ids,
            "extracted": list(extracted),
            "dry_run": dry_run,
        },
        timeout=_TERMS_BULK_TIMEOUT_S,
    ).json()


def _documents_refusal(exc: RestAPIError, app_name: str) -> str | None:
    """What the app's refusal of a documents request means for the caller, its own words after the status; None when Hopsworks itself refused, such as minting the proxy token, whose own error says why."""
    if "/hopsworks-api/pythonapp/" not in str(getattr(exc, "url", "")):
        return None
    status = getattr(exc.response, "status_code", None)
    detail = _detail(exc.response)
    if status == RestAPIError.STATUS_CODE_FORBIDDEN:
        return (
            f"{app_name} refused: your role in the project cannot do this. ({detail})"
        )
    if status in (RestAPIError.STATUS_CODE_NOT_FOUND, 409, 422, 423):
        return f"{app_name} refused (HTTP {status}): {detail}"
    return _refusal(exc, app_name)


# endregion

# region The system's Terms


def _bulk_terms(app_name: str, action: str, ids: list[str]) -> dict[str, Any]:
    """Certify or remove, as the caller, up to `TERMS_BULK_LIMIT` Terms in one write of the ontology, published once; `action` is `certify` or `remove`.

    `certify` certifies each Term's name and description, a Term a document made in its review too.
    `remove` rejects each Term a document made, which is kept so that its document does not propose it again, and skips a Term from data, which compile makes again.

    Returns:
        `done`, the ids changed, and `skipped`, each other id with its `reason`, both in the order asked.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The app refused: 403 for a role that may not edit the catalog, 422 above the limit or for another action, 423 while one of the system's jobs holds the ontology.
    """
    return _request(
        "POST",
        app_name,
        _TERMS_BULK_PATH,
        body={"action": action, "ids": ids},
        timeout=_TERMS_BULK_TIMEOUT_S,
    ).json()["data"]


# endregion


def _project_copy(app_name: str) -> dict[str, Any]:
    """The newest copy in the project's copy of the system's graph whose manifest matches its name, read with the caller's own permissions.

    The copies are tried from the highest generation down, and the first whose manifest reads and matches its name (`_copy_mismatch`) is taken.
    Without the system's history, which only the app reads, a copy an earlier system of the same slug left looks like any other; the system's next build of its copy removes it.
    `checkpoint_id` is the accepted checkpoint the copy copies, from its manifest.

    Raises:
        hopsworks.client.exceptions.RestAPIError: Hopsworks refused the listing.
        RuntimeError: The project has no copy of the graph yet whose manifest matches its name.
    """
    directory = _COPY_DIR.format(app_name)
    try:
        listed = dataset_api.DatasetApi().list(directory)
    except RestAPIError as exc:
        status = getattr(exc.response, "status_code", None)
        if getattr(exc, "error_code", None) != _PATH_NOT_FOUND and status != 404:
            raise
        listed = []
    copies = sorted(
        (
            (int(found.group(1)), found.group(0))
            for path in listed
            if (found := _COPY_NAME.fullmatch(path.rsplit("/", 1)[-1]))
        ),
        reverse=True,
    )
    if not copies:
        raise RuntimeError(
            f"the project has no copy of the graph of {app_name} in {directory} yet; "
            "one of the system's jobs builds it when it ends"
        )
    passed_over = []
    for generation, name in copies:
        try:
            response = dataset_api.DatasetApi().read_content(
                f"/{directory}/{name}/{_COPY_MANIFEST}"
            )
            manifest = json.loads(response.content)
        except RestAPIError as exc:
            status = getattr(exc.response, "status_code", None)
            passed_over.append(f"{name}: its {_COPY_MANIFEST} answered HTTP {status}")
            continue
        except (ValueError, AttributeError, TypeError):
            passed_over.append(f"{name}: its {_COPY_MANIFEST} is not JSON")
            continue
        mismatch = _copy_mismatch(name, generation, manifest)
        if mismatch is not None:
            passed_over.append(f"{name}: {mismatch}")
            continue
        if passed_over:
            _logger.warning(
                "Passed over newer copies in %s: %s", directory, "; ".join(passed_over)
            )
        return {
            "checkpoint_id": manifest["parent_id"],
            "generation": generation,
            "head_generation": None,
            "published_at": None,
            "graph_model": None,
            "owner_path": None,
            "project_copy": f"/hopsfs/{directory}",
            "copy_path": f"/hopsfs/{directory}/{name}",
        }
    raise RuntimeError(
        f"no copy of the graph of {app_name} in {directory} has a manifest that matches its name: "
        + "; ".join(passed_over)
    )


def _copy_mismatch(name: str, generation: int, manifest: Any) -> str | None:
    """Why the manifest of the copy `name` of `generation` does not describe it, or None when it does.

    A copy's manifest is of the store `project-copy`, names the copy as its `checkpoint_id` and has its generation, and its `parent_id`, the accepted checkpoint it copies, is one of the dash-separated parts of the copy's name.
    """
    if not isinstance(manifest, dict):
        return f"its {_COPY_MANIFEST} is not an object"
    if manifest.get("store") != "project-copy":
        return f"its {_COPY_MANIFEST} is of the store {manifest.get('store')!r}"
    own = name.removeprefix("checkpoint-")
    if manifest.get("checkpoint_id") != own:
        return f"its {_COPY_MANIFEST} names the copy {manifest.get('checkpoint_id')!r}"
    if manifest.get("generation") != generation:
        return f"its {_COPY_MANIFEST} has generation {manifest.get('generation')!r}"
    parent = manifest.get("parent_id")
    if not isinstance(parent, str) or parent not in own.split("-")[1:]:
        return f"its {_COPY_MANIFEST} copies {parent!r}, which its name does not name"
    return None


def _step_line(event: dict[str, Any]) -> str:
    label = event.get("label") or event.get("node") or "working"
    thought = event.get("thought")
    return f"{label}: {thought}" if thought else str(label)


def _refusal(exc: RestAPIError, app_name: str) -> str | None:
    """What a refusal by the app or its proxy means for the caller, or None when Hopsworks itself refused, such as minting the proxy token, whose own error says why."""
    if "/hopsworks-api/pythonapp/" not in str(getattr(exc, "url", "")):
        return None
    status = getattr(exc.response, "status_code", None)
    detail = _detail(exc.response)
    if status == RestAPIError.STATUS_CODE_FORBIDDEN:
        return (
            f"{app_name} refused: your role in the project cannot use this. "
            f"Observers and Feature store restricted members read the catalog in the app and get no chat. ({detail})"
        )
    if status == RestAPIError.STATUS_CODE_NOT_FOUND:
        return f"{app_name} has no such resource, or is not an app of this project: {detail}"
    if status == 409:
        return f"{app_name} cannot answer right now: {detail}"
    if status in (502, 503, 504):
        return f"{app_name} is not serving (HTTP {status}); start it with `hops app start {app_name}`"
    return f"{app_name} answered HTTP {status}: {detail}"


def _restore_refusal(exc: RestAPIError, app_name: str) -> str | None:
    """What the app's refusal of a history or restore request means for the caller, or None when Hopsworks itself refused, such as minting the proxy token, whose own error says why."""
    if "/hopsworks-api/pythonapp/" not in str(getattr(exc, "url", "")):
        return None
    status = getattr(exc.response, "status_code", None)
    detail = _detail(exc.response)
    if status == RestAPIError.STATUS_CODE_FORBIDDEN:
        return f"{app_name} refused: only a Data owner can list and restore the generations of its ontology graph. ({detail})"
    if status in (RestAPIError.STATUS_CODE_NOT_FOUND, 409, 423):
        return f"{app_name} refused: {detail}"
    return _refusal(exc, app_name)


def _detail(response: Any) -> str:
    try:
        body = response.json()
    except ValueError:
        return (getattr(response, "text", "") or "").strip()[:300]
    if isinstance(body, dict):
        return str(
            body.get("detail") or body.get("error") or body.get("usrMsg") or body
        )
    return str(body)


def _minting(exc: RestAPIError) -> bool:
    """Whether Hopsworks refused to mint the proxy token, before the app was asked anything."""
    return "/proxy-token" in str(getattr(exc, "url", ""))


def _tokens_off(exc: RestAPIError) -> bool:
    """Whether Hopsworks mints no proxy token for this kind of client: the cluster has them switched off (`hopsable_proxy_enabled`)."""
    return _minting(exc) and str(getattr(exc, "error_code", "")) == _PROXY_TOKENS_OFF


def _probe(app_name: str, path: str) -> Any:
    """GET `path` for a readiness check: its JSON, `_UNVERIFIED` when refused (403) or not served (404), or None when unreadable.

    Raises:
        hopsworks.client.exceptions.RestAPIError: The proxy refused the credentials (401), which every probe would hit alike, or Hopsworks refused to mint the proxy token, whose own error says why.
    """
    try:
        return _get(app_name, path)
    except RestAPIError as exc:
        status = getattr(exc.response, "status_code", None)
        if status == RestAPIError.STATUS_CODE_UNAUTHORIZED or _minting(exc):
            raise
        if status in (
            RestAPIError.STATUS_CODE_FORBIDDEN,
            RestAPIError.STATUS_CODE_NOT_FOUND,
        ):
            return _UNVERIFIED
        _logger.warning("Readiness probe %s answered HTTP %s", path, status)
        return None
    except (requests.RequestException, ValueError) as exc:
        _logger.warning("Readiness probe %s failed: %s", path, exc)
        return None


def _readiness(app_name: str) -> dict[str, Any]:
    """Whether the app can answer questions: a compiled ontology, an ingested source, and a catalog of it.

    A source is a data source's mounted tables or feature groups picked directly, so a system of feature groups alone is ready.
    A fact the caller may not read is listed under `unverified`, not as a blocker.

    Returns:
        `ready`, `ontology_compiled`, `sources_ingested`, `catalog_present` (each None when unverified), `sources`, `databases`, `blockers` and `unverified`.
    """
    return _summarise(
        _probe(app_name, _STATUS_PATH),
        _probe(app_name, _SOURCES_PATH),
        _probe(app_name, _DATABASES_PATH),
    )


def _summarise(status: Any, sources: Any, databases: Any) -> dict[str, Any]:
    blockers: list[str] = []
    unverified: list[str] = []

    compiled: bool | None
    if status is _UNVERIFIED:
        blockers.append(
            "Your role in the project cannot use chat in this app, which answers with the login of the member who runs it; "
            "only Data owners and Data scientists can ask questions."
        )
        compiled = None
    elif status is None:
        blockers.append(
            f"The compilation status ({_STATUS_PATH}) could not be read; the app may still be starting."
        )
        compiled = False
    else:
        compiled = bool(status.get("calculated"))
        if not compiled:
            blockers.append(
                "The ontology is not compiled yet: run the system's compile job, or Compile in the app."
            )

    ingested: bool | None
    source_names: list[str] = []
    if sources is _UNVERIFIED:
        unverified.append(
            f"Whether a source is ingested ({_SOURCES_PATH}) could not be checked."
        )
        ingested = None
    elif sources is None:
        blockers.append(f"The ingested sources ({_SOURCES_PATH}) could not be read.")
        ingested = False
    else:
        # Each entry is a schema an ontology.yaml source filled: a data source, or the picked feature groups.
        source_names = [
            str(entry.get("schema"))
            for entry in sources
            if isinstance(entry, dict) and entry.get("schema") and entry.get("tables")
        ]
        ingested = bool(source_names)
        if not ingested:
            blockers.append(
                "No source is ingested yet: run the system's ingest job, whose log says why a source failed."
            )

    names: list[str] = []
    catalog: bool | None
    if databases is _UNVERIFIED:
        unverified.append(
            f"Whether any database is ingested ({_DATABASES_PATH}) could not be checked."
        )
        catalog = None
    elif databases is None:
        blockers.append(f"The catalog ({_DATABASES_PATH}) could not be read.")
        catalog = False
    else:
        names = [
            str(entry.get("name"))
            for entry in (databases.get("data") or [])
            if isinstance(entry, dict) and entry.get("name")
        ]
        catalog = bool(names)
        if not catalog:
            blockers.append(
                "No database is ingested yet: run the system's ingest job and check its log."
            )

    return {
        "ready": not blockers,
        "ontology_compiled": compiled,
        "sources_ingested": ingested,
        "catalog_present": catalog,
        "sources": source_names,
        "databases": names,
        "blockers": blockers,
        "unverified": unverified,
    }
