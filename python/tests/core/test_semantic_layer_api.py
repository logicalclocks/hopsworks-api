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

import copy
import datetime
import io
import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import MagicMock
from urllib.parse import quote

import pandas as pd
import pyarrow as pa
import pytest
import requests
from hopsworks_common.client import auth, base
from hopsworks_common.client.exceptions import (
    RestAPIError,
    SemanticBuildException,
    SemanticLayerException,
)
from hopsworks_common.core import semantic_layer_api
from hopsworks_common.core.semantic_layer_api import SemanticLayerApi
from hopsworks_common.semantic_layer import SemanticExport
from hopsworks_common.tag import Tag


SP_JSON = {
    "id": 7,
    "projectId": 119,
    "name": "sales",
    "rootPath": "/Projects/demo/Jupyter/repo/semantic",
    "gitRepositoryId": 3,
    "deploymentMode": "FOLLOW",
    "currentBuildId": 12,
    "latestBuild": {"id": 12, "semanticProjectId": 7, "status": "VALID"},
    "creator": "meb10000",
    "owner": "meb10000",
    "created": "2026-11-03T18:00:00Z",
}


def _response(
    status=200,
    body=None,
    content=None,
    content_type="application/json",
    headers=None,
    reason="OK",
):
    response = requests.Response()
    response.status_code = status
    response.reason = reason
    if content is None:
        content = b"" if body is None else json.dumps(body).encode()
    response._content = content
    response._content_consumed = True
    response.headers["Content-Type"] = content_type
    response.headers.update(headers or {})
    return response


def _arrow_stream(table):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


@pytest.fixture
def http(mocker):
    """The Hopsworks client, external unless a test says otherwise; only its HTTP layer is fake."""
    instance = MagicMock()
    instance._project_id = 119
    instance._project_name = "demo"
    instance._base_url = "https://hopsworks.example.com:443"
    instance._auth = auth.ApiKeyAuth("key.secret")
    instance._verify = "/tmp/ca_chain.pem"
    instance._is_external.return_value = True
    instance._send_request.return_value = {"count": 1, "items": [SP_JSON]}
    mocker.patch("hopsworks_common.client._get_instance", return_value=instance)
    mocker.patch("hopsworks_common.client._is_external", return_value=True)
    mocker.patch(
        "hopsworks_common.core.semantic_layer_api.VariableApi._get_service_discovery_domain",
        return_value="consul",
    )
    return instance


@pytest.fixture
def sales(http):
    return SemanticLayerApi().get_project("sales")


ARROW = "application/vnd.apache.arrow.stream"
# The frame the gateway writes when a query fails after its headers: a metadata length of 2147483647.
FAILED_FRAME = b"\xff\xff\xff\xff\xff\xff\xff\x7f"


def _arrow_batches(table, rows):
    """An Arrow stream of `table` in batches of `rows` rows, and the offset each batch ends at."""
    sink = pa.BufferOutputStream()
    ends = []
    with pa.ipc.new_stream(sink, table.schema) as writer:
        for batch in table.to_batches(max_chunksize=rows):
            writer.write_batch(batch)
            ends.append(sink.tell())
    return sink.getvalue().to_pybytes(), ends


class _GatewayHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_GET(self):
        body = json.dumps(self.server.saved_queries).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.send_response(200)
        self.send_header("Content-Type", ARROW)
        self.send_header("Transfer-Encoding", "chunked")
        for name, value in self.server.headers.items():
            self.send_header(name, value)
        self.end_headers()
        for chunk in self.server.chunks:
            self.wfile.write(b"%x\r\n%b\r\n" % (len(chunk), chunk))
        if self.server.ends_body:
            self.wfile.write(b"0\r\n\r\n")
        else:
            self.close_connection = True

    def log_message(self, format, *args):
        pass


@pytest.fixture
def gateway(http, monkeypatch):
    """A local HTTP server in the gateway's place, reached through a real requests session.

    A query is answered with `chunks` as a chunked Arrow body, which `ends_body` ends with its last chunk or drops the connection instead.
    """
    server = ThreadingHTTPServer(("127.0.0.1", 0), _GatewayHandler)
    server.chunks, server.ends_body, server.headers = [], True, {}
    server.saved_queries = {"savedQueries": []}
    threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
    ).start()
    monkeypatch.setenv(
        "HOPSWORKS_SEMANTIC_LAYER_URL", f"http://127.0.0.1:{server.server_port}"
    )
    http._session = requests.Session()
    http._session.trust_env = False
    yield server
    http._session.close()
    server.shutdown()
    server.server_close()


TEN_ROWS = pa.table({"revenue": [float(i) for i in range(10)]})
# Answers that stop after two of the four batches of TEN_ROWS: (chunks, ends_body).
_STREAM, _ENDS = _arrow_batches(TEN_ROWS, 3)
CUT_ANSWERS = {
    "body_ended_between_two_batches": ([_STREAM[: _ENDS[1]]], True),
    "connection_dropped_between_two_batches": ([_STREAM[: _ENDS[1]]], False),
    "connection_dropped_inside_a_batch": ([_STREAM[: _ENDS[1] + 20]], False),
    "failed_frame_then_connection_dropped": (
        [_STREAM[: _ENDS[1]], FAILED_FRAME],
        False,
    ),
    "failed_frame_then_body_ended": ([_STREAM[: _ENDS[1]], FAILED_FRAME], True),
    "failed_frame_alone": ([FAILED_FRAME], True),
    "empty_body": ([], True),
}


def _gateway_call(http, index=-1):
    call = http._session.request.call_args_list[index]
    return call.args[0], call.args[1], call.kwargs


class TestControlPlane:
    def test_mandatory_tags_join_cluster_and_project_rules_for_semantic_projects(
        self, http
    ):
        rules = {
            "mandatorytags": {
                "items": [
                    {"name": "owner", "semanticProjectSpecific": True},
                    {"name": "pii", "featureGroupSpecific": True},
                ]
            },
            "project": {
                "items": [
                    {"name": "domain", "semanticProjectSpecific": True},
                    {"name": "owner", "semanticProjectSpecific": True},
                    {"name": "certified", "semanticMetricSpecific": True},
                ]
            },
        }
        http._send_request.side_effect = lambda method, path: rules[path[0]]

        assert SemanticLayerApi()._mandatory_tags() == {"owner", "domain"}
        assert [c.args[1] for c in http._send_request.call_args_list] == [
            ["mandatorytags"],
            ["project", 119, "mandatorytags", "project"],
        ]

    def test_no_mandatory_tags_when_no_rule_has_items(self, http):
        http._send_request.side_effect = [{"count": 0}, None]

        assert SemanticLayerApi()._mandatory_tags() == set()

    def test_get_projects_lists_the_project_scope(self, http):
        projects = SemanticLayerApi().get_projects()

        assert [sp.name for sp in projects] == ["sales"]
        call = http._send_request.call_args
        assert call.args == ("GET", ["project", 119, "semantic", "projects"])
        assert projects[0].latest_build.status == "VALID"

    def test_get_projects_without_items(self, http):
        # The REST API leaves `items` out of an empty collection.
        http._send_request.return_value = {"count": 0}

        assert SemanticLayerApi().get_projects() == []

    def test_get_projects_bounds_its_wait(self, http):
        SemanticLayerApi().get_projects()

        assert http._send_request.call_args.kwargs["timeout"] == (30, 120)

    def test_get_project_is_none_for_an_unknown_name(self, http):
        assert SemanticLayerApi().get_project("missing") is None

    def test_create_sends_an_absolute_root_path(self, http):
        http._send_request.return_value = SP_JSON

        SemanticLayerApi().create_project("sales", "Jupyter/repo/semantic")

        call = http._send_request.call_args
        assert call.args == ("POST", ["project", 119, "semantic", "projects"])
        assert json.loads(call.kwargs["data"]) == {
            "name": "sales",
            "rootPath": "/Projects/demo/Jupyter/repo/semantic",
            "deploymentMode": "FOLLOW",
        }

    def test_create_sends_tags_as_json_text_in_the_same_request(self, http):
        http._send_request.return_value = SP_JSON

        SemanticLayerApi().create_project(
            "sales",
            "Jupyter/repo/semantic",
            tags={"ownership": {"owner": "finance"}, "domain": "sales", "tier": 1},
        )

        body = json.loads(http._send_request.call_args.kwargs["data"])
        assert body["tags"] == [
            {"name": "ownership", "value": '{"owner": "finance"}'},
            {"name": "domain", "value": '"sales"'},
            {"name": "tier", "value": "1"},
        ]
        assert http._send_request.call_count == 1

    def test_create_without_tags_sends_none(self, http):
        http._send_request.return_value = SP_JSON

        SemanticLayerApi().create_project("sales", "Jupyter/repo/semantic", tags={})

        assert "tags" not in json.loads(http._send_request.call_args.kwargs["data"])

    @pytest.mark.parametrize(
        "root_path",
        [
            "/hopsfs/Jupyter/repo/semantic",
            "/Projects/demo/Jupyter/repo/semantic",
            "Jupyter/repo/semantic/",
        ],
    )
    def test_create_accepts_terminal_and_absolute_paths(self, http, root_path):
        http._send_request.return_value = SP_JSON

        SemanticLayerApi().create_project(
            "sales", root_path, git_repository_id=3, deployment_mode="pinned"
        )

        body = json.loads(http._send_request.call_args.kwargs["data"])
        assert body["rootPath"] == "/Projects/demo/Jupyter/repo/semantic"
        assert body["gitRepositoryId"] == 3
        assert body["deploymentMode"] == "PINNED"

    def test_delete_resolves_the_name_to_the_id(self, http):
        SemanticLayerApi().delete_project("sales")

        assert http._send_request.call_args.args == (
            "DELETE",
            ["project", 119, "semantic", "projects", 7],
        )

    def test_delete_of_an_unknown_name_raises(self, http):
        with pytest.raises(SemanticLayerException) as err:
            SemanticLayerApi().delete_project("missing")

        assert err.value.error_code == "SEMANTIC_LAYER_NOT_FOUND"
        assert http._send_request.call_count == 1

    def test_promote_updates_the_project_in_place(self, http, sales):
        http._send_request.return_value = {**SP_JSON, "currentBuildId": 9}

        assert sales.promote(9) is sales

        assert http._send_request.call_args.args == (
            "POST",
            ["project", 119, "semantic", "projects", 7, "builds", 9, "promote"],
        )
        assert sales.current_build_id == 9

    def test_transfer_ownership_puts_the_email_and_updates_the_project_in_place(
        self, http, sales
    ):
        http._send_request.return_value = {**SP_JSON, "owner": "meb10001"}

        assert sales.transfer_ownership("carol@example.com") is sales

        call = http._send_request.call_args
        assert call.args == (
            "PUT",
            ["project", 119, "semantic", "projects", 7, "owner"],
        )
        assert json.loads(call.kwargs["data"]) == {"email": "carol@example.com"}
        assert call.kwargs["headers"] == {"content-type": "application/json"}
        assert (sales.owner, sales.creator) == ("meb10001", "meb10000")

    def test_a_refused_transfer_leaves_the_owner(self, http, sales):
        http._send_request.side_effect = RestAPIError(
            "url",
            _response(
                status=400,
                body={"errorCode": 600020, "errorMsg": "not a Data Owner"},
                reason="Bad Request",
            ),
        )

        with pytest.raises(RestAPIError):
            sales.transfer_ownership("dave@example.com")

        assert sales.owner == "meb10000"

    def test_update_puts_only_the_given_settings_with_an_absolute_root(
        self, http, sales
    ):
        http._send_request.return_value = {**SP_JSON, "deploymentMode": "PINNED"}

        assert sales.update(root_path="Resources/v2", deployment_mode="pinned") is sales

        call = http._send_request.call_args
        assert call.args == ("PUT", ["project", 119, "semantic", "projects", 7])
        assert json.loads(call.kwargs["data"]) == {
            "rootPath": "/Projects/demo/Resources/v2",
            "deploymentMode": "PINNED",
        }
        assert sales.deployment_mode == "PINNED"

    def test_update_needs_a_setting(self, http, sales):
        with pytest.raises(ValueError):
            sales.update()

    def test_a_format_the_backend_still_sends_is_not_kept(self, http):
        http._send_request.return_value = {"items": [{**SP_JSON, "format": "DBT"}]}

        sales = SemanticLayerApi().get_project("sales")

        assert "format" not in sales.to_dict()
        assert not hasattr(sales, "format")

    def test_validate_posts_no_files_and_reads_the_status_and_issues(self, http, sales):
        http._send_request.return_value = {
            "revision": None,
            "status": "INVALID",
            "errorCount": 1,
            "warningCount": 0,
            "issues": [
                {"level": "ERROR", "rule": "METRIC", "file": "m.yml", "line": 4}
            ],
        }

        checked = SemanticLayerApi()._validate(sales)

        call = http._send_request.call_args
        assert call.args == (
            "POST",
            ["project", 119, "semantic", "projects", 7, "validate"],
        )
        assert json.loads(call.kwargs["data"]) == {"files": {}}
        assert (checked.id, checked.status, checked.error_count) == (None, "INVALID", 1)
        assert (checked.issues[0].rule, checked.issues[0].line) == ("METRIC", 4)

    def test_validate_lays_unsaved_files_over_the_stored_ones(self, http, sales):
        http._send_request.return_value = {
            "status": "INVALID",
            "errorCount": 1,
            "warningCount": 0,
            "issues": [
                {
                    "level": "ERROR",
                    "rule": "REFERENCE",
                    "message": "measure 'unitz' does not exist",
                    "file": "models/draft.yml",
                    "line": 4,
                    "column": 5,
                    "element": "metric:units_sold",
                }
            ],
        }
        files = {"models/draft.yml": "knowledge: {}\n", "models/old.yml": None}

        checked = sales.validate(files)

        call = http._send_request.call_args
        assert call.args == (
            "POST",
            ["project", 119, "semantic", "projects", 7, "validate"],
        )
        assert json.loads(call.kwargs["data"]) == {"files": files}
        assert (checked.id, checked.status, checked.error_count) == (None, "INVALID", 1)
        issue = checked.issues[0]
        assert (issue.rule, issue.message) == (
            "REFERENCE",
            "measure 'unitz' does not exist",
        )
        assert (issue.file, issue.line, issue.column, issue.element) == (
            "models/draft.yml",
            4,
            5,
            "metric:units_sold",
        )

    def test_validate_without_files_checks_the_stored_ones(self, http, sales):
        http._send_request.return_value = {"status": "VALID", "issues": []}

        assert sales.validate().status == "VALID"

        assert json.loads(http._send_request.call_args.kwargs["data"]) == {"files": {}}

    def test_get_builds_newest_first_without_issues(self, http, sales):
        http._send_request.return_value = {
            "count": 2,
            "items": [{"id": 12, "status": "INVALID"}, {"id": 11, "status": "VALID"}],
        }

        builds = sales.get_builds()

        assert [b.id for b in builds] == [12, 11]
        assert builds[0].issues is None


def _refusal(status, code, error_msg, usr_msg):
    return RestAPIError(
        "https://h/hopsworks-api/api/project/119/semantic/projects/7/files/m.yml",
        _response(
            status=status,
            body={"errorCode": code, "errorMsg": error_msg, "usrMsg": usr_msg},
        ),
    )


class TestDefinitionFiles:
    FILES = ["project", 119, "semantic", "projects", 7, "files"]
    SAVED = {"path": "models/orders.yml", "size": 14, "etag": "new"}

    def test_list_files_reads_each_path_size_and_etag(self, http, sales):
        http._send_request.return_value = {
            "files": [
                {
                    "path": "models/saved/revenue_by_country.sql",
                    "size": 30,
                    "etag": "aa",
                },
                {"path": "models/orders.yml", "size": 14, "etag": "bb"},
            ],
            "readOnly": False,
            "readOnlyReason": None,
        }

        files = sales.list_files()

        assert http._send_request.call_args.args == ("GET", self.FILES)
        assert [(f.path, f.size, f.etag, f.content) for f in files] == [
            ("models/saved/revenue_by_country.sql", 30, "aa", None),
            ("models/orders.yml", 14, "bb", None),
        ]

    def test_a_root_path_without_files_lists_none(self, http, sales):
        http._send_request.return_value = {"files": [], "readOnly": False}

        assert sales.list_files() == []

    @pytest.mark.parametrize("etag", ['"bb"', 'W/"bb"'])
    def test_read_file_returns_the_text_and_the_opaque_etag(self, http, sales, etag):
        text = (
            "knowledge:\n  datasets:\n    - name: orders\n      label: Beställningar\n"
        )
        http._send_request.return_value = _response(
            content=text.encode(),
            content_type="text/plain;charset=utf-8",
            headers={"ETag": etag},
        )

        file = sales.read_file("models/orders.yml")

        call = http._send_request.call_args
        # One segment per directory: an encoded slash would name another file.
        assert call.args == ("GET", [*self.FILES, "models", "orders.yml"])
        assert call.kwargs == {"stream": True}
        assert (file.path, file.etag, file.content) == (
            "models/orders.yml",
            "bb",
            text,
        )
        assert file.size == len(text.encode())

    def test_a_save_without_an_etag_creates_only_if_absent(self, http, sales):
        http._send_request.return_value = self.SAVED

        file = sales.save_file("models/orders.yml", "knowledge: {}\n")

        call = http._send_request.call_args
        assert call.args == ("PUT", [*self.FILES, "models", "orders.yml"])
        assert call.kwargs["headers"] == {
            "content-type": "application/yaml",
            "If-None-Match": "*",
        }
        assert call.kwargs["data"] == b"knowledge: {}\n"
        assert (file.path, file.size, file.etag, file.content) == (
            "models/orders.yml",
            14,
            "new",
            "knowledge: {}\n",
        )

    @pytest.mark.parametrize(
        ("path", "content_type"),
        [
            ("models/orders.yml", "application/yaml"),
            ("models/orders.YAML", "application/yaml"),
            ("models/saved/revenue_by_country.sql", "text/plain"),
            ("pages/revenue.md", "text/plain"),
        ],
    )
    def test_a_save_names_the_content_type_of_its_kind_of_file(
        self, http, sales, path, content_type
    ):
        http._send_request.return_value = {"path": path, "size": 1, "etag": "new"}

        sales.save_file(path, "x")

        headers = http._send_request.call_args.kwargs["headers"]
        assert headers["content-type"] == content_type

    @pytest.mark.parametrize(
        ("etag", "header"),
        [("bb", '"bb"'), ('"bb"', '"bb"'), ('W/"bb"', '"bb"'), ("*", "*")],
    )
    def test_a_save_with_an_etag_replaces_only_that_version(
        self, http, sales, etag, header
    ):
        http._send_request.return_value = self.SAVED

        sales.save_file("models/orders.yml", "knowledge: {}\n", etag=etag)

        headers = http._send_request.call_args.kwargs["headers"]
        assert headers["If-Match"] == header
        assert "If-None-Match" not in headers

    def test_delete_file_names_the_version(self, http, sales):
        http._send_request.return_value = None

        assert sales.delete_file("models/orders.yml", "bb") is None

        call = http._send_request.call_args
        assert call.args == ("DELETE", [*self.FILES, "models", "orders.yml"])
        assert call.kwargs == {"headers": {"If-Match": '"bb"'}}

    @pytest.mark.parametrize(
        ("change", "done", "usr_msg"),
        [
            (
                lambda sp: sp.save_file("models/orders.yml", "a: 1\n", etag="old"),
                "saved",
                "models/orders.yml changed since it was read; reload it.",
            ),
            (
                lambda sp: sp.save_file("models/orders.yml", "a: 1\n"),
                "saved",
                "models/orders.yml exists already; reload it.",
            ),
            (
                lambda sp: sp.delete_file("models/orders.yml", "old"),
                "deleted",
                "models/orders.yml does not exist any more.",
            ),
        ],
        ids=["changed", "exists", "gone"],
    )
    def test_a_conflict_says_that_nothing_was_written(
        self, http, sales, change, done, usr_msg
    ):
        http._send_request.side_effect = _refusal(
            412,
            600061,
            "The definition file is not the version the request names",
            usr_msg,
        )

        with pytest.raises(SemanticLayerException) as err:
            change(sales)

        assert err.value.status_code == 412
        assert err.value.error_code == 600061
        assert err.value.usr_msg == usr_msg
        assert str(err.value).startswith(
            f"File 'models/orders.yml' of semantic project 'sales' was not {done}: "
            f"{usr_msg}"
        )
        assert "Read it again" in str(err.value)
        assert isinstance(err.value.__cause__, RestAPIError)

    @pytest.mark.parametrize(
        ("status", "code", "error_msg"),
        [
            (409, 600063, "The semantic project's files cannot be edited here"),
            (404, 600060, "The definition file does not exist"),
            (400, 600004, "Illegal argument provided"),
        ],
    )
    def test_another_refusal_carries_the_backends_status_and_message(
        self, http, sales, status, code, error_msg
    ):
        http._send_request.side_effect = _refusal(status, code, error_msg, "Why.")

        with pytest.raises(SemanticLayerException) as err:
            sales.save_file("models/orders.yml", "a: 1\n")

        assert (err.value.status_code, err.value.error_code) == (status, code)
        assert f"HTTP {status}, {code}" in str(err.value)
        assert error_msg in str(err.value)
        assert "Why." in str(err.value)


class TestFilePaths:
    """The URL a file request sends, as the client prepares it, and the paths refused before any request."""

    @pytest.fixture
    def sent(self, http, sales, mocker):
        """The requests the real client prepares and sends, each answered 200 with an empty body."""
        real = base.Client()
        real._connected = True
        real._base_url = "https://hopsworks.example.com:443"
        real._auth = None
        real._verify = False
        real._session = requests.Session()
        requests_sent = []

        def send(prepared, **kwargs):
            requests_sent.append(prepared)
            return _response(content=b"a: 1\n", content_type="text/plain")

        mocker.patch.object(real._session, "send", side_effect=send)
        mocker.patch("hopsworks_common.client._get_instance", return_value=real)
        return requests_sent

    FILES_URL = "https://hopsworks.example.com/hopsworks-api/api/project/119/semantic/projects/7/files/"

    @pytest.mark.parametrize(
        "path",
        [
            "models/orders.yml",
            "shop.yaml",
            "models/ünits sold.YML",
            "models/saved/revenue_by_country.sql",
            "pages/revenue.md",
        ],
    )
    def test_a_valid_path_is_one_segment_per_component(self, sales, sent, path):
        sales.read_file(path)

        assert len(sent) == 1
        assert sent[0].url == self.FILES_URL + "/".join(
            quote(part) for part in path.split("/")
        )

    @pytest.mark.parametrize(
        "path",
        [
            "",
            "/models/orders.yml",
            "models/orders.yml/",
            "models//metrics.yml",
            "./orders.yml",
            "models/../shop.yml",
            "../other/orders.yml",
            "models/..",
            "models;draft/metrics.yml",
            "models/orders.yml;v=1",
            "models\\orders.yml",
            "models/%2e%2e/orders.yml",
            "s3://bucket/orders.yml",
            "models/metr\nics.yml",
            "models/orders.json",
            "models",
        ],
    )
    @pytest.mark.parametrize(
        "call",
        [
            lambda sp, path: sp.read_file(path),
            lambda sp, path: sp.save_file(path, "a: 1\n"),
            lambda sp, path: sp.delete_file(path, "bb"),
        ],
        ids=["read", "save", "delete"],
    )
    def test_an_invalid_path_raises_before_any_request(self, sales, sent, path, call):
        with pytest.raises(ValueError, match="File path"):
            call(sales, path)

        assert sent == []


class TestArtifact:
    # A build document as the compiler writes it (hopsworks-semantic-compiler, build.document).
    ARTIFACT = {
        "formatVersion": 3,
        "compiler": {"package": "metricflow-sql", "version": "0.7.0"},
        "fragments": {"models/orders.yml": "datasets:\n  - name: orders\n"},
        "relations": {
            "orders": {
                "catalog": "delta",
                "schema": "demo_featurestore",
                "table": "orders_1",
                "columns": {"order_id": "bigint", "paid": "decimal(10,2)"},
                "featureGroupId": 11,
                "sourceColumns": {"paid": "Paid Amount"},
            }
        },
        "queries": [
            {
                "name": "revenue_by_country",
                "sql": "SELECT customer.country, AGG(revenue) FROM orders GROUP BY 1",
                "file": "models/saved/revenue_by_country.sql",
                "columns": ["country", "revenue"],
            }
        ],
        "issues": [],
    }

    def test_the_artifact_of_the_build_that_answers_queries_now(self, http, sales):
        http._send_request.reset_mock()
        # Another client promoted build 13 since this handle was fetched with build 12.
        http._send_request.side_effect = [
            {**SP_JSON, "currentBuildId": 13},
            self.ARTIFACT,
        ]

        artifact = sales.get_artifact()

        assert [c.args for c in http._send_request.call_args_list] == [
            ("GET", ["project", 119, "semantic", "projects", 7]),
            ("GET", ["semantic", "builds", 13, "artifact"]),
        ]
        assert artifact == self.ARTIFACT
        assert artifact["relations"]["orders"]["featureGroupId"] == 11
        assert sales.current_build_id == 13

    def test_the_artifact_of_a_named_build_of_this_project(self, http, sales):
        http._send_request.reset_mock()
        http._send_request.side_effect = [
            {"id": 9, "semanticProjectId": 7, "status": "VALID"},
            self.ARTIFACT,
        ]

        sales.get_artifact(9)

        assert [c.args for c in http._send_request.call_args_list] == [
            ("GET", ["project", 119, "semantic", "projects", 7, "builds", 9]),
            ("GET", ["semantic", "builds", 9, "artifact"]),
        ]

    def test_a_build_of_another_semantic_project_is_not_read(self, http, sales):
        http._send_request.reset_mock()
        http._send_request.side_effect = _refusal(
            404, 600002, "The semantic build was not found", None
        )

        with pytest.raises(RestAPIError):
            sales.get_artifact(41)

        assert http._send_request.call_count == 1
        assert http._send_request.call_args.args[1][-1] == 41

    @pytest.mark.parametrize(
        "artifact",
        [
            {"formatVersion": 2, "format": "DBT", "files": [], "relations": {}},
            {"formatVersion": 3, "fragments": {}, "queries": [], "issues": []},
            {"formatVersion": 3, "fragments": {}, "relations": None},
            None,
        ],
        ids=["an earlier format", "no relations", "null relations", "no document"],
    )
    def test_an_artifact_that_is_not_a_version_3_document_is_refused(
        self, http, sales, artifact
    ):
        http._send_request.side_effect = [
            {"id": 9, "semanticProjectId": 7, "status": "VALID"},
            artifact,
        ]

        with pytest.raises(
            SemanticLayerException, match="Compile the semantic project"
        ):
            sales.get_artifact(9)

    def test_a_project_without_a_valid_build_has_no_artifact(self, http, sales):
        http._send_request.return_value = {**SP_JSON, "currentBuildId": None}
        http._send_request.reset_mock()

        with pytest.raises(SemanticLayerException, match="no valid build yet"):
            sales.get_artifact()

        assert [c.args for c in http._send_request.call_args_list] == [
            ("GET", ["project", 119, "semantic", "projects", 7])
        ]


def _control_plane(*builds):
    """A `_send_request` that answers the compile POST and build GETs with `builds` in order, and the project GET."""
    remaining = list(builds)

    def answer(method, path, **kwargs):
        if method == "GET" and path == ["project", 119, "semantic", "projects", 7]:
            return {**SP_JSON, "currentBuildId": 13}
        return remaining.pop(0)

    return answer


class TestTags:
    def test_add_tag_puts_the_value_as_json_under_the_project(self, http, sales):
        sales.add_tag("ownership", {"owner": "finance", "certified": True})

        call = http._send_request.call_args
        assert call.args == (
            "PUT",
            ["project", 119, "semantic", "projects", 7, "tags", "ownership"],
        )
        assert json.loads(call.kwargs["data"]) == {
            "owner": "finance",
            "certified": True,
        }

    def test_get_tags_decodes_each_value(self, http, sales):
        http._send_request.return_value = {
            "count": 2,
            "items": [
                {"name": "ownership", "value": '{"owner": "finance"}'},
                {"name": "domain", "value": '"sales"'},
            ],
        }

        assert sales.get_tags() == {
            "ownership": {"owner": "finance"},
            "domain": "sales",
        }
        assert http._send_request.call_args.args == (
            "GET",
            ["project", 119, "semantic", "projects", 7, "tags"],
        )

    def test_get_tag_reads_one_tag(self, http, sales):
        http._send_request.return_value = {"name": "domain", "value": '"sales"'}

        assert sales.get_tag("domain") == "sales"
        assert http._send_request.call_args.args[1][-2:] == ["tags", "domain"]

    def test_a_missing_tag_is_none_and_a_project_without_tags_is_empty(
        self, http, sales
    ):
        not_found = RestAPIError(
            "url", _response(404, body={"errorCode": Tag.NOT_FOUND_ERROR_CODE})
        )
        http._send_request.side_effect = not_found

        assert sales.get_tag("domain") is None
        assert sales.get_tags() == {}

    def test_delete_tag(self, http, sales):
        sales.delete_tag("domain")

        assert http._send_request.call_args.args == (
            "DELETE",
            ["project", 119, "semantic", "projects", 7, "tags", "domain"],
        )


class TestCompile:
    def test_wait_posts_with_wait_true_and_returns_the_valid_build(self, http, sales):
        http._send_request.reset_mock()  # the fixture listed the projects
        http._send_request.side_effect = _control_plane(
            {"id": 13, "status": "VALID", "errorCount": 0}
        )

        build = sales.compile()

        post = http._send_request.call_args_list[0]
        assert post.args == (
            "POST",
            ["project", 119, "semantic", "projects", 7, "builds"],
        )
        assert post.kwargs["query_params"] == {"wait": "true"}
        assert build.id == 13

    def test_a_compile_refreshes_the_build_queries_use(self, http, sales):
        http._send_request.side_effect = _control_plane(
            {"id": 13, "status": "VALID", "errorCount": 0}
        )

        sales.compile()

        assert sales.current_build_id == 13

    def test_every_request_of_a_waited_compile_is_bounded(self, http, sales, mocker):
        http._send_request.reset_mock()  # the fixture listed the projects
        mocker.patch("hopsworks_common.semantic_layer.time.sleep")
        # A clock that has not ticked, at a value where (t + 600) - t rounds above 600, as Windows' coarse clock hits.
        mocker.patch(
            "hopsworks_common.semantic_layer.time.monotonic",
            return_value=32728.185951439325,
        )
        http._send_request.side_effect = _control_plane(
            {"id": 13, "status": "COMPILING"}, {"id": 13, "status": "VALID"}
        )

        sales.compile()

        for call in http._send_request.call_args_list:
            connect, read = call.kwargs["timeout"]
            assert 0 < connect <= 30
            assert 0 < read <= 600

    def test_a_stalled_request_ends_the_wait_with_a_semantic_layer_error(
        self, http, sales
    ):
        http._send_request.side_effect = requests.Timeout("read timed out")

        with pytest.raises(SemanticLayerException, match="has not ended"):
            sales.compile()

    def test_without_wait_returns_the_compiling_build(self, http, sales):
        http._send_request.return_value = {"id": 13, "status": "COMPILING"}

        build = sales.compile(wait=False)

        assert http._send_request.call_args.kwargs["query_params"] is None
        assert build.status == "COMPILING"

    def test_invalid_build_raises_with_the_issues_of_the_single_build_get(
        self, http, sales
    ):
        # The POST response carries no issues; only the single-build GET does.
        issue = {
            "level": "ERROR",
            "rule": "UNIQUE_NAMES",
            "message": "metric bookings is defined twice",
            "file": "models/semantic.yml",
            "line": 12,
            "column": 5,
            "element": "metric:bookings",
        }
        http._send_request.side_effect = _control_plane(
            {"id": 13, "status": "INVALID", "errorCount": 1, "warningCount": 0},
            {"id": 13, "status": "INVALID", "errorCount": 1, "issues": [issue]},
        )

        with pytest.raises(SemanticBuildException) as err:
            sales.compile()

        assert http._send_request.call_args.args == (
            "GET",
            ["project", 119, "semantic", "projects", 7, "builds", 13],
        )
        assert err.value.build.id == 13
        assert [i.rule for i in err.value.issues] == ["UNIQUE_NAMES"]
        assert "is INVALID with 1 errors" in str(err.value)
        assert (
            "ERROR UNIQUE_NAMES models/semantic.yml:12:5 metric:bookings: "
            "metric bookings is defined twice"
        ) in str(err.value)

    def test_failed_build_raises_even_without_issues(self, http, sales):
        http._send_request.reset_mock()  # the fixture listed the projects
        http._send_request.side_effect = _control_plane(
            {"id": 13, "status": "FAILED", "issues": []}
        )

        with pytest.raises(SemanticBuildException) as err:
            sales.compile()

        assert err.value.issues == []
        methods = [call.args[0] for call in http._send_request.call_args_list]
        assert methods == [
            "POST",
            "GET",
        ]  # the compile and the project, no GET for issues

    def test_a_build_still_compiling_after_the_wait_is_polled(
        self, http, sales, mocker
    ):
        mocker.patch("hopsworks_common.semantic_layer.time.sleep")
        http._send_request.side_effect = _control_plane(
            {"id": 13, "status": "COMPILING"},
            {"id": 13, "status": "COMPILING"},
            {"id": 13, "status": "VALID"},
        )

        assert sales.compile().status == "VALID"


CATALOG_JSON = {
    "buildId": 12,
    "stale": False,
    "tables": [
        {
            "name": "orders",
            "type": "dataset",
            "label": "Orders",
            "fields": [
                {"name": "order_id", "kind": "column", "datatype": "bigint"},
                {
                    "name": "revenue",
                    "kind": "metric",
                    "label": "Revenue",
                    "datatype": "double",
                    "expr": "SUM(amount)",
                    "tags": {"domain": "sales", "ownership": {"team": "finance"}},
                },
                {
                    "name": "order_count",
                    "kind": "metric",
                    "datatype": "bigint",
                    "expr": "COUNT(*)",
                    "tags": {"domain": "sales"},
                },
                {"name": "customer", "kind": "relationship", "target": "customers"},
            ],
        }
    ],
}
STATEMENT = (
    "SELECT customer.country AS country, AGG(revenue) AS revenue FROM orders GROUP BY 1"
)
REVENUE = "SELECT AGG(revenue) AS revenue FROM orders"
MONTHLY = (
    "SELECT DATE_TRUNC('month', ordered_at) AS month, AGG(revenue) AS revenue "
    "FROM orders GROUP BY 1"
)


class TestGateway:
    def test_external_clients_use_the_hopsworks_host_and_credential(self, http, sales):
        http._session.request.return_value = _response(body=CATALOG_JSON)

        catalog = sales.catalog()

        method, url, kwargs = _gateway_call(http)
        assert method == "GET"
        assert (
            url
            == "https://hopsworks.example.com:443/semantic-layer/v2/projects/7/catalog"
        )
        assert kwargs["auth"] is http._auth
        assert kwargs["verify"] == "/tmp/ca_chain.pem"
        assert kwargs["params"] is None
        assert catalog == CATALOG_JSON

    def test_requests_bound_the_read_past_the_gateway_query_timeout(self, http, sales):
        http._session.request.return_value = _response(body=CATALOG_JSON)

        sales.catalog()

        connect, read = _gateway_call(http)[2]["timeout"]
        assert connect is not None
        assert read is not None and read > 300

    def test_internal_clients_use_the_gateway_service(self, http, sales, mocker):
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        http._session.request.return_value = _response(body=CATALOG_JSON)

        sales.catalog()

        assert _gateway_call(http)[1] == (
            "https://semantic-gateway.service.consul:18443/semantic-layer/v2/projects/7/catalog"
        )

    def test_external_clients_at_a_consul_host_use_the_gateway_service(
        self, http, sales
    ):
        http._base_url = "https://hopsworks.glassfish.service.consul:28181"
        http._session.request.return_value = _response(body=CATALOG_JSON)

        sales.catalog()

        assert _gateway_call(http)[1] == (
            "https://semantic-gateway.service.consul:18443/semantic-layer/v2/projects/7/catalog"
        )

    def test_the_url_can_be_overridden(self, http, sales, monkeypatch):
        monkeypatch.setenv(
            "HOPSWORKS_SEMANTIC_LAYER_URL", "https://gw.example.com:8443/"
        )
        http._session.request.return_value = _response(body={"savedQueries": []})

        sales.list_saved_queries()

        assert _gateway_call(http)[1] == (
            "https://gw.example.com:8443/semantic-layer/v2/projects/7/saved-queries"
        )

    def test_an_expired_pod_jwt_is_reread_once(self, http, sales, mocker):
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        http._is_external.return_value = False
        http._auth = auth.BearerAuth("old")
        http._read_jwt.return_value = "new"
        http._session.request.side_effect = [
            _response(status=401, body={"errorCode": "SEMANTIC_LAYER_UNAUTHENTICATED"}),
            _response(body=CATALOG_JSON),
        ]

        sales.catalog()

        assert http._session.request.call_count == 2
        assert http._auth._token == "new"

    def test_the_query_timeout_a_gateway_advertises_sizes_later_reads(
        self, http, sales
    ):
        http._session.request.return_value = _response(
            body=CATALOG_JSON,
            headers={
                "X-Semantic-Query-Timeout-Seconds": "900",
                "X-Semantic-Session-Seconds": "180",
            },
        )

        sales.catalog()
        first = _gateway_call(http)[2]["timeout"]
        serving = sales.serving()
        second = _gateway_call(http)[2]["timeout"]

        assert first[1] == semantic_layer_api._QUERY_TIMEOUT_SECONDS + 120
        assert second == (first[0], 900 + 120)
        assert serving.session_seconds == 180
        assert sales._semantic_layer_api._session_seconds() == 180

    @pytest.mark.parametrize("value", ["", "soon", "-5", "0"])
    def test_a_missing_or_malformed_advertised_setting_keeps_the_default(
        self, http, sales, value
    ):
        http._session.request.return_value = _response(
            body=CATALOG_JSON, headers={"X-Semantic-Query-Timeout-Seconds": value}
        )

        sales.catalog()
        sales.catalog()

        assert _gateway_call(http)[2]["timeout"][1] == 300 + 120

    @pytest.mark.parametrize(
        "failure",
        [
            requests.exceptions.ReadTimeout("read timed out"),
            requests.exceptions.ConnectionError("connection refused"),
        ],
        ids=["read_timeout", "connection_error"],
    )
    def test_a_request_without_an_answer_is_a_semantic_layer_error(
        self, http, sales, failure
    ):
        http._session.request.side_effect = failure

        with pytest.raises(SemanticLayerException) as err:
            sales.catalog()

        assert err.value.__cause__ is failure
        message = str(err.value)
        assert "https://hopsworks.example.com:443" in message
        assert "'sales'" in message
        assert "30 s to connect and 420 s" in message


class TestBusyGateway:
    BUSY = {"errorCode": "SEMANTIC_LAYER_BUSY", "errorMsg": "retry shortly"}

    @pytest.fixture
    def slept(self, mocker):
        """The pauses the client takes, on its own clock, which the pauses advance."""
        clock = [0.0]
        pauses = []

        def sleep(seconds):
            pauses.append(seconds)
            clock[0] += seconds

        mocker.patch.object(
            semantic_layer_api,
            "time",
            SimpleNamespace(monotonic=lambda: clock[0], sleep=sleep),
        )
        return pauses

    def test_a_busy_gateway_is_asked_again_until_it_answers(self, http, sales, slept):
        http._session.request.side_effect = [
            _response(status=503, body=self.BUSY),
            _response(status=503, body=self.BUSY),
            _response(body=CATALOG_JSON),
        ]

        assert sales.catalog() == CATALOG_JSON

        assert http._session.request.call_count == 3
        assert len(slept) == 2
        assert 0.5 <= slept[0] <= 1 and 1 <= slept[1] <= 2

    def test_a_gateway_still_busy_after_the_retry_window_raises_busy(
        self, http, sales, slept
    ):
        http._session.request.return_value = _response(status=503, body=self.BUSY)

        with pytest.raises(SemanticLayerException) as err:
            sales.query(REVENUE)

        assert err.value.error_code == "SEMANTIC_LAYER_BUSY"
        assert sum(slept) <= semantic_layer_api._BUSY_RETRY_SECONDS
        assert max(slept) <= semantic_layer_api._BUSY_MAX_PAUSE_SECONDS
        assert http._session.request.call_count == len(slept) + 1

    @pytest.mark.parametrize(
        "refusal",
        [
            _response(status=503, body={"errorCode": "SEMANTIC_LAYER_UNAVAILABLE"}),
            _response(status=503, content=b"<html>Service Unavailable</html>"),
            _response(status=500, body={"errorCode": "SEMANTIC_LAYER_BUSY"}),
        ],
        ids=["another_503", "an_ingress_page", "not_a_503"],
    )
    def test_another_refusal_is_not_asked_again(self, http, sales, slept, refusal):
        http._session.request.return_value = refusal

        with pytest.raises(SemanticLayerException):
            sales.catalog()

        assert http._session.request.call_count == 1
        assert slept == []

    def test_the_catalog_of_one_table(self, http, sales):
        http._session.request.return_value = _response(body=CATALOG_JSON)

        sales.catalog(table="orders")

        assert _gateway_call(http)[2]["params"] == {"table": "orders"}

    def test_list_metrics_reads_the_metric_fields_of_the_catalog(self, http, sales):
        http._session.request.return_value = _response(body=CATALOG_JSON)

        metrics = sales.list_metrics()

        _, url, kwargs = _gateway_call(http)
        assert url.endswith("/projects/7/catalog")
        assert kwargs["params"] is None
        assert metrics == [
            {
                "name": "orders.revenue",
                "table": "orders",
                "field": "revenue",
                "label": "Revenue",
                "description": None,
                "datatype": "double",
                "expr": "SUM(amount)",
                "tags": {"domain": "sales", "ownership": {"team": "finance"}},
                "group_by": [],
            },
            {
                "name": "orders.order_count",
                "table": "orders",
                "field": "order_count",
                "label": None,
                "description": None,
                "datatype": "bigint",
                "expr": "COUNT(*)",
                "tags": {"domain": "sales"},
                "group_by": [],
            },
        ]

    def test_list_metrics_keeps_those_that_carry_every_tag(self, http, sales):
        http._session.request.return_value = _response(body=CATALOG_JSON)

        assert [m["name"] for m in sales.list_metrics(tags="domain")] == [
            "orders.revenue",
            "orders.order_count",
        ]
        assert [
            m["name"] for m in sales.list_metrics(tags=["domain", "ownership"])
        ] == ["orders.revenue"]
        assert _gateway_call(http)[2]["params"] is None

    def test_search_sends_the_text_the_page_and_each_type(self, http, sales):
        answer = {
            "results": [
                {
                    "id": "f:orders:revenue",
                    "type": "Metric",
                    "label": "Revenue",
                    "description": None,
                    "parent": "t:orders",
                    "score": 3.2,
                }
            ],
            "total": 1,
            "next_offset": None,
        }
        http._session.request.return_value = _response(body=answer)

        found = sales.search(
            "revenue", limit=5, offset=10, types=["Metric", "Calculation"]
        )

        method, url, kwargs = _gateway_call(http)
        assert (method, url.rsplit("/", 1)[1]) == ("GET", "search")
        assert kwargs["params"] == {
            "q": "revenue",
            "limit": 5,
            "offset": 10,
            "type": ["Metric", "Calculation"],
        }
        assert found == answer

    def test_search_takes_one_type_and_sends_none_without_one(self, http, sales):
        http._session.request.return_value = _response(body={"results": []})

        sales.search("revenue", types="Metric")
        assert _gateway_call(http)[2]["params"]["type"] == ["Metric"]

        sales.search("revenue")
        assert _gateway_call(http)[2]["params"] == {
            "q": "revenue",
            "limit": 10,
            "offset": 0,
        }

    def test_get_objects_sends_each_id_and_returns_the_objects(self, http, sales):
        objects = {
            "dataset:orders": {"id": "dataset:orders", "type": "Dataset"},
            "metric:orders:nope": None,
        }
        http._session.request.return_value = _response(
            body={"objects": objects, "buildId": 12}
        )

        assert sales.get_objects(["dataset:orders", "metric:orders:nope"]) == objects

        method, url, kwargs = _gateway_call(http)
        assert (method, url.rsplit("/", 1)[1]) == ("GET", "objects")
        assert kwargs["params"] == {"id": ["dataset:orders", "metric:orders:nope"]}

        sales.get_objects("dataset:orders")
        assert _gateway_call(http)[2]["params"] == {"id": ["dataset:orders"]}

    def test_sql_posts_the_statement(self, http, sales):
        http._session.request.return_value = _response(
            body={"sql": "SELECT 1", "buildId": 12, "stale": False}
        )

        assert sales.sql(STATEMENT) == "SELECT 1"

        method, url, kwargs = _gateway_call(http)
        assert method == "POST"
        assert url.endswith("/semantic-layer/v2/projects/7/sql")
        assert kwargs["headers"]["Content-Type"] == "application/json"
        assert json.loads(kwargs["data"]) == {"sql": STATEMENT}

    def test_a_stale_answer_logs_a_warning(self, http, sales, caplog):
        http._session.request.return_value = _response(
            body={"sql": "SELECT 1", "buildId": 11, "stale": True}
        )

        with caplog.at_level(logging.WARNING):
            sales.sql(STATEMENT)

        assert "answered from build 11" in caplog.text

    def test_serving_reports_the_build_and_staleness_without_warning(
        self, http, sales, caplog
    ):
        http._session.request.return_value = _response(
            body={**CATALOG_JSON, "buildId": 11, "stale": True}
        )

        with caplog.at_level(logging.WARNING):
            serving = sales.serving()

        assert (serving.build_id, serving.stale) == (11, True)
        assert _gateway_call(http)[1].endswith("/semantic-layer/v2/projects/7/catalog")
        assert caplog.text == ""


class TestMemberToken:
    TOKEN = "eyJhbGciOiJSUzI1NiJ9.member.signature"
    ANSWER = {
        **CATALOG_JSON,
        "savedQueries": [],
        "results": [],
        "objects": {},
        "sql": "SELECT 1",
        "columns": [{"name": "revenue", "type": "double"}],
        "rows": [[1.0]],
    }

    @pytest.mark.parametrize(
        "call",
        [
            lambda sp, token: sp.catalog(as_member=token),
            lambda sp, token: sp.list_metrics(as_member=token),
            lambda sp, token: sp.list_saved_queries(as_member=token),
            lambda sp, token: sp.search("revenue", as_member=token),
            lambda sp, token: sp.get_objects("dataset:orders", as_member=token),
            lambda sp, token: sp.sql(STATEMENT, as_member=token),
            lambda sp, token: sp.query(
                STATEMENT, dataframe_type="python", as_member=token
            ),
            lambda sp, token: sp.execute(
                saved_query="revenue_by_country",
                dataframe_type="python",
                as_member=token,
            ),
        ],
        ids=[
            "catalog",
            "list_metrics",
            "list_saved_queries",
            "search",
            "get_objects",
            "sql",
            "query",
            "execute",
        ],
    )
    def test_the_request_carries_the_members_token_and_the_client_keeps_its_login(
        self, http, sales, call
    ):
        login = http._auth
        http._session.request.return_value = _response(body=self.ANSWER)

        call(sales, self.TOKEN)

        credential = _gateway_call(http)[2]["auth"]
        prepared = requests.Request("GET", "https://gw.example.com/").prepare()
        credential(prepared)
        assert prepared.headers["Authorization"] == f"Bearer {self.TOKEN}"
        assert http._auth is login

        sales.catalog()
        assert _gateway_call(http)[2]["auth"] is login

    def test_a_refused_token_is_raised_and_never_retried_as_the_process(
        self, http, sales, mocker
    ):
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        http._is_external.return_value = False
        http._auth = auth.BearerAuth("pod")
        http._session.request.return_value = _response(
            status=401,
            reason="Unauthorized",
            body={"errorCode": "SEMANTIC_LAYER_UNAUTHENTICATED", "errorMsg": "expired"},
        )

        with pytest.raises(SemanticLayerException) as err:
            sales.query(STATEMENT, as_member=self.TOKEN)

        assert err.value.status_code == 401
        assert http._session.request.call_count == 1
        http._read_jwt.assert_not_called()
        assert http._auth._token == "pod"

    @pytest.mark.parametrize(
        ("call", "sent"),
        [
            (lambda m: m.catalog(table="orders"), {"table": "orders"}),
            (lambda m: m.list_metrics(tags="domain"), None),
            (lambda m: m.list_saved_queries(), None),
            (
                lambda m: m.search("revenue", limit=5, offset=5, types="Metric"),
                {"q": "revenue", "limit": 5, "offset": 5, "type": ["Metric"]},
            ),
            (lambda m: m.get_objects("dataset:orders"), {"id": ["dataset:orders"]}),
            (lambda m: m.sql(saved_query="revenue_by_country"), None),
            (lambda m: m.query(STATEMENT, cache=False, dataframe_type="python"), None),
            (lambda m: m.execute(STATEMENT, dataframe_type="python"), None),
        ],
        ids=[
            "catalog",
            "list_metrics",
            "list_saved_queries",
            "search",
            "get_objects",
            "sql",
            "query",
            "execute",
        ],
    )
    def test_a_project_bound_to_a_member_sends_their_token_on_every_call(
        self, http, sales, call, sent
    ):
        login = http._auth
        http._session.request.return_value = _response(body=self.ANSWER)
        member = sales.for_member(self.TOKEN)

        call(member)

        _, _, kwargs = _gateway_call(http)
        prepared = requests.Request("GET", "https://gw.example.com/").prepare()
        kwargs["auth"](prepared)
        assert prepared.headers["Authorization"] == f"Bearer {self.TOKEN}"
        if sent is not None:
            assert kwargs["params"] == sent
        assert http._auth is login
        # Binding leaves the semantic project itself on the process login.
        sales.catalog()
        assert _gateway_call(http)[2]["auth"] is login

    def test_a_bound_query_passes_its_options_through(self, http, sales):
        http._session.request.return_value = _response(body=self.ANSWER)

        rows = sales.for_member(self.TOKEN).query(
            saved_query="revenue_by_country",
            cache=False,
            dataframe_type="python",
            max_rows=5,
        )

        assert json.loads(_gateway_call(http)[2]["data"]) == {
            "savedQuery": "revenue_by_country",
            "cache": False,
            "maxRows": 5,
        }
        assert rows == [{"revenue": 1.0}]

    @pytest.mark.parametrize("token", [None, ""])
    def test_binding_without_a_token_raises_and_sends_nothing(self, http, sales, token):
        with pytest.raises(ValueError, match="X-Hopsworks-User-Token"):
            sales.for_member(token)

        http._session.request.assert_not_called()

    def test_a_bound_project_does_not_show_its_token(self, sales):
        member = sales.for_member(self.TOKEN)

        assert self.TOKEN not in repr(member)
        assert "sales" in repr(member)

    @pytest.mark.parametrize("as_member", [None, TOKEN])
    def test_the_api_key_hint_is_only_on_a_refusal_of_the_process_login(
        self, http, sales, as_member
    ):
        http._session.request.return_value = _response(
            status=403,
            reason="Forbidden",
            body={"errorCode": "SEMANTIC_LAYER_FORBIDDEN", "errorMsg": "not a member"},
        )

        with pytest.raises(SemanticLayerException) as err:
            sales.catalog(as_member=as_member)

        assert err.value.status_code == 403
        assert "not a member" in str(err.value)
        assert ("API key" in str(err.value)) is (as_member is None)


class TestSavedQueries:
    SAVED_QUERY = {
        "name": "revenue_by_country",
        "label": "Revenue by country",
        "description": "Revenue of each country.",
        "sql": STATEMENT,
        "file": "models/saved/revenue_by_country.sql",
        "columns": ["country", "revenue"],
        "definition": "a" * 64,
        "tags": {"owner": {"team": "finance"}},
        "export": {
            "name": "revenue_by_country",
            "exportAs": "TABLE",
            "featureGroup": "revenue_by_country",
            "version": 1,
            "enabled": True,
            "primaryKey": ["country"],
            "schedule": "0 0 3 * * ?",
        },
    }

    def test_list_saved_queries_reads_the_gateway_answer(self, http, sales, caplog):
        http._session.request.return_value = _response(
            body={"savedQueries": [self.SAVED_QUERY], "buildId": 11, "stale": False}
        )

        saved_queries = sales.list_saved_queries()

        method, url, kwargs = _gateway_call(http)
        assert method == "GET"
        assert url.endswith("/semantic-layer/v2/projects/7/saved-queries")
        assert kwargs["data"] is None
        assert saved_queries == [self.SAVED_QUERY]
        assert caplog.text == ""

    def test_a_stale_answer_warns(self, http, sales, caplog):
        http._session.request.return_value = _response(
            body={"savedQueries": [self.SAVED_QUERY], "buildId": 11, "stale": True}
        )

        with caplog.at_level(logging.WARNING):
            saved_queries = sales.list_saved_queries()

        assert [q["name"] for q in saved_queries] == ["revenue_by_country"]
        assert "answered from build 11" in caplog.text

    def test_no_saved_queries(self, http, sales):
        http._session.request.return_value = _response(
            body={"savedQueries": [], "buildId": 11, "stale": False}
        )

        assert sales.list_saved_queries() == []

    def test_query_runs_a_saved_query_by_name(self, http, sales):
        table = pa.table({"country": ["SE"], "revenue": [10.5]})
        http._session.request.return_value = _response(
            content=_arrow_stream(table),
            content_type="application/vnd.apache.arrow.stream",
        )

        df = sales.query(saved_query="revenue_by_country")

        method, url, kwargs = _gateway_call(http)
        assert (method, url.rsplit("/", 1)[1]) == ("POST", "query")
        assert json.loads(kwargs["data"]) == {"savedQuery": "revenue_by_country"}
        assert df["revenue"].tolist() == [10.5]

    def test_sql_of_a_saved_query(self, http, sales):
        http._session.request.return_value = _response(
            body={"sql": "SELECT 1", "buildId": 12, "stale": False}
        )

        assert sales.sql(saved_query="revenue_by_country") == "SELECT 1"

        method, url, kwargs = _gateway_call(http)
        assert (method, url.rsplit("/", 1)[1]) == ("POST", "sql")
        assert json.loads(kwargs["data"]) == {"savedQuery": "revenue_by_country"}

    @pytest.mark.parametrize("method", ["sql", "query", "execute"])
    @pytest.mark.parametrize(
        "arguments",
        [
            {},
            {"sql": STATEMENT, "saved_query": "revenue_by_country"},
        ],
        ids=["neither", "both"],
    )
    def test_exactly_one_of_a_statement_and_a_saved_query_or_no_request(
        self, http, sales, method, arguments
    ):
        with pytest.raises(ValueError, match="exactly one"):
            getattr(sales, method)(**arguments)

        http._session.request.assert_not_called()

    def test_an_unknown_saved_query_raises_not_found(self, http, sales):
        http._session.request.return_value = _response(
            status=404,
            reason="Not Found",
            body={
                "errorCode": "SEMANTIC_LAYER_NOT_FOUND",
                "errorMsg": "no saved query named 'nope'",
            },
        )

        with pytest.raises(SemanticLayerException) as err:
            sales.query(saved_query="nope")

        assert err.value.status_code == 404
        assert err.value.error_code == "SEMANTIC_LAYER_NOT_FOUND"
        assert "no saved query named 'nope'" in str(err.value)


class TestErrors:
    def test_gateway_error_body_maps_to_the_exception(self, http, sales):
        http._session.request.return_value = _response(
            status=409,
            reason="Conflict",
            body={
                "errorCode": "SEMANTIC_LAYER_NO_VALID_BUILD",
                "errorMsg": "Semantic project 7 has no valid build",
                "usrMsg": "",
            },
        )

        with pytest.raises(SemanticLayerException) as err:
            sales.list_metrics()

        assert err.value.status_code == 409
        assert err.value.error_code == "SEMANTIC_LAYER_NO_VALID_BUILD"
        assert err.value.error_msg == "Semantic project 7 has no valid build"
        assert "HTTP 409, SEMANTIC_LAYER_NO_VALID_BUILD" in str(err.value)
        assert "Compile the semantic project" in str(err.value)

    def test_execution_failure_carries_the_engine_message(self, http, sales):
        http._session.request.return_value = _response(
            status=502,
            body={
                "errorCode": "SEMANTIC_LAYER_EXECUTION_FAILED",
                "errorMsg": "Query failed",
                "usrMsg": "line 1:8: Column 'x' cannot be resolved",
            },
        )

        with pytest.raises(SemanticLayerException) as err:
            sales.query(REVENUE)

        assert err.value.usr_msg == "line 1:8: Column 'x' cannot be resolved"
        assert "Column 'x' cannot be resolved" in str(err.value)

    def test_a_non_json_error_keeps_the_http_reason(self, http, sales):
        http._session.request.return_value = _response(
            status=503,
            reason="Service Unavailable",
            content=b"<html>upstream down</html>",
            content_type="text/html",
        )

        with pytest.raises(SemanticLayerException) as err:
            sales.list_metrics()

        assert err.value.error_code is None
        assert err.value.error_msg == "Service Unavailable"


class TestSuperset:
    DASHBOARD = {
        "dashboardId": 12,
        "title": "Sales overview",
        "url": "https://h/hopsworks-api/superset/superset/dashboard/12/?projectId=119",
    }

    def test_create_dashboard_posts_the_request_and_returns_id_title_and_url(
        self, http, sales
    ):
        http._send_request.return_value = self.DASHBOARD

        dashboard = sales.create_dashboard(
            "orders",
            ["revenue", "order_count"],
            group_by="status",
            time_column="ordered_at",
            title="Sales overview",
        )

        call = http._send_request.call_args
        assert call.args == (
            "POST",
            ["project", 119, "semantic", "projects", 7, "dashboards"],
        )
        assert json.loads(call.kwargs["data"]) == {
            "table": "orders",
            "metrics": ["revenue", "order_count"],
            "groupBy": ["status"],
            "timeColumn": "ordered_at",
            "title": "Sales overview",
        }
        assert dashboard == {
            "id": 12,
            "title": "Sales overview",
            "url": self.DASHBOARD["url"],
        }

    def test_create_dashboard_leaves_out_what_is_not_given(self, http, sales):
        http._send_request.return_value = self.DASHBOARD

        sales.create_dashboard("orders", "revenue")

        assert json.loads(http._send_request.call_args.kwargs["data"]) == {
            "table": "orders",
            "metrics": ["revenue"],
        }

    @pytest.mark.parametrize(
        ("title", "body"),
        [
            ("Revenue", {"savedQuery": "revenue_by_country", "title": "Revenue"}),
            (None, {"savedQuery": "revenue_by_country"}),
        ],
    )
    def test_create_dashboard_from_a_saved_query_sends_its_name_and_the_title(
        self, http, sales, title, body
    ):
        http._send_request.return_value = self.DASHBOARD

        dashboard = sales.create_dashboard(
            saved_query="revenue_by_country", title=title
        )

        call = http._send_request.call_args
        assert call.args[1][-1] == "dashboards"
        assert json.loads(call.kwargs["data"]) == body
        assert dashboard["id"] == 12

    def test_empty_metrics_and_group_bys_go_with_a_saved_query(self, http, sales):
        http._send_request.return_value = self.DASHBOARD

        sales.create_dashboard(
            metrics=[], group_by=[], saved_query="revenue_by_country"
        )

        assert json.loads(http._send_request.call_args.kwargs["data"]) == {
            "savedQuery": "revenue_by_country"
        }

    @pytest.mark.parametrize(
        ("kwargs", "message"),
        [
            ({"table": "orders", "saved_query": "q"}, "leave out table"),
            ({"metrics": "revenue", "saved_query": "q"}, "leave out table"),
            ({"group_by": "status", "saved_query": "q"}, "leave out table"),
            ({"time_column": "ordered_at", "saved_query": "q"}, "leave out table"),
            ({}, "Give table and metrics, or saved_query"),
            ({"table": "orders"}, "Give table and metrics, or saved_query"),
            ({"metrics": ["revenue"]}, "Give table and metrics, or saved_query"),
        ],
    )
    def test_create_dashboard_needs_a_table_and_metrics_or_a_saved_query_alone(
        self, http, sales, kwargs, message
    ):
        requests_before = http._send_request.call_count

        with pytest.raises(ValueError, match=message):
            sales.create_dashboard(**kwargs)

        assert http._send_request.call_count == requests_before

    def test_explore_url_names_the_metric(self, http, sales):
        http._send_request.return_value = {"url": "https://h/explore/?form_data=x"}

        assert sales.explore_url("orders.revenue") == "https://h/explore/?form_data=x"

        call = http._send_request.call_args
        assert call.args == (
            "GET",
            ["project", 119, "semantic", "projects", 7, "explore"],
        )
        assert call.kwargs["query_params"] == {"metric": "orders.revenue"}

    @pytest.mark.parametrize(
        ("call", "status", "body"),
        [
            (
                lambda sp: sp.create_dashboard("orders", ["revnue"]),
                400,
                {
                    "errorCode": 600004,
                    "errorMsg": "Illegal argument provided",
                    "usrMsg": "unknown metric 'revnue'",
                },
            ),
            (
                lambda sp: sp.explore_url("orders.revenue"),
                503,
                {
                    "errorCode": 600014,
                    "errorMsg": "Superset dashboards from the semantic layer are not enabled",
                },
            ),
            (
                lambda sp: sp.create_dashboard("orders", ["revenue"]),
                503,
                {"errorCode": 600015, "errorMsg": "Superset did not answer"},
            ),
            (
                lambda sp: sp.create_dashboard("nope", ["revenue"]),
                404,
                {
                    "errorCode": 600001,
                    "errorMsg": "Semantic project not found",
                    "usrMsg": "Semantic project sales has no table nope.",
                },
            ),
            (
                lambda sp: sp.create_dashboard(saved_query="nope"),
                404,
                {
                    "errorCode": 600001,
                    "errorMsg": "Semantic project not found",
                    "usrMsg": "Semantic project sales has no saved query nope.",
                },
            ),
        ],
    )
    def test_a_refusal_raises_a_semantic_layer_exception(
        self, http, sales, call, status, body
    ):
        http._send_request.side_effect = RestAPIError(
            "https://h/hopsworks-api/api/project/119/semantic/projects/7",
            _response(status=status, body=body),
        )

        with pytest.raises(SemanticLayerException) as err:
            call(sales)

        assert err.value.status_code == status
        assert err.value.error_code == body["errorCode"]
        assert err.value.error_msg == body["errorMsg"]
        assert f"HTTP {status}, {body['errorCode']}" in str(err.value)
        assert body.get("usrMsg", body["errorMsg"]) in str(err.value)
        assert isinstance(err.value.__cause__, RestAPIError)


class TestQuery:
    JSON_RESULT = {
        "columns": [
            {"name": "month", "type": "DATE"},
            {"name": "revenue", "type": "DOUBLE"},
        ],
        "rows": [["2026-01-01", 10.5], ["2026-02-01", None]],
        "rowCount": 2,
        "truncated": False,
        "sql": "SELECT ...",
        "buildId": 12,
        "stale": False,
    }

    def test_arrow_is_requested_when_pyarrow_is_installed(self, http, sales):
        table = pa.table({"month": ["2026-01-01"], "revenue": [10.5]})
        http._session.request.return_value = _response(
            content=_arrow_stream(table),
            content_type="application/vnd.apache.arrow.stream",
            headers={"X-Semantic-Build": "12", "X-Semantic-Stale": "false"},
        )

        df = sales.query(MONTHLY)

        assert _gateway_call(http)[2]["headers"]["Accept"] == (
            "application/vnd.apache.arrow.stream"
        )
        assert isinstance(df, pd.DataFrame)
        assert df.to_dict(orient="list") == {
            "month": ["2026-01-01"],
            "revenue": [10.5],
        }

    @pytest.mark.parametrize(
        ("dataframe_type", "kind"),
        [("pyarrow", pa.Table), ("python", list), ("pandas", pd.DataFrame)],
    )
    def test_arrow_result_conversions(self, http, sales, dataframe_type, kind):
        table = pa.table({"revenue": [1.0, 2.0]})
        http._session.request.return_value = _response(
            content=_arrow_stream(table),
            content_type="application/vnd.apache.arrow.stream",
        )

        result = sales.query(REVENUE, dataframe_type=dataframe_type)

        assert isinstance(result, kind)
        if dataframe_type == "python":
            assert result == [{"revenue": 1.0}, {"revenue": 2.0}]

    def test_json_is_requested_without_pyarrow(self, http, sales, mocker):
        mocker.patch("hopsworks_common.semantic_layer.HAS_PYARROW", False)
        http._session.request.return_value = _response(body=self.JSON_RESULT)

        df = sales.query(MONTHLY)

        assert _gateway_call(http)[2]["headers"]["Accept"] == "application/json"
        assert list(df.columns) == ["month", "revenue"]
        assert df["revenue"].iloc[0] == 10.5

    def test_json_rows_as_python_dicts(self, http, sales, mocker):
        mocker.patch("hopsworks_common.semantic_layer.HAS_PYARROW", False)
        http._session.request.return_value = _response(body=self.JSON_RESULT)

        rows = sales.query(REVENUE, dataframe_type="python")

        assert rows == [
            {"month": "2026-01-01", "revenue": 10.5},
            {"month": "2026-02-01", "revenue": None},
        ]

    def test_a_json_answer_to_an_arrow_request_is_still_read(self, http, sales):
        http._session.request.return_value = _response(body=self.JSON_RESULT)

        table = sales.query(REVENUE, dataframe_type="pyarrow")

        assert table.column_names == ["month", "revenue"]
        assert table.num_rows == 2

    def test_a_truncated_json_result_logs_a_warning(self, http, sales, mocker, caplog):
        mocker.patch("hopsworks_common.semantic_layer.HAS_PYARROW", False)
        http._session.request.return_value = _response(
            body={**self.JSON_RESULT, "truncated": True}
        )

        with caplog.at_level(logging.WARNING):
            sales.query(REVENUE)

        assert "cut at 2 rows" in caplog.text

    def test_an_arrow_result_at_the_row_cap_logs_a_warning(self, http, sales, caplog):
        http._session.request.return_value = _response(
            content=_arrow_stream(pa.table({"revenue": [1.0, 2.0]})),
            content_type="application/vnd.apache.arrow.stream",
            headers={"X-Semantic-Max-Rows": "2"},
        )

        with caplog.at_level(logging.WARNING):
            sales.query(REVENUE, dataframe_type="pyarrow")

        assert "may be cut at the gateway's row limit of 2 rows" in caplog.text

    @pytest.mark.parametrize(
        "headers",
        [{"X-Semantic-Max-Rows": "3"}, {}],
        ids=["below_the_cap", "older_gateway_without_the_header"],
    )
    def test_an_arrow_result_without_a_reached_cap_logs_nothing(
        self, http, sales, caplog, headers
    ):
        http._session.request.return_value = _response(
            content=_arrow_stream(pa.table({"revenue": [1.0, 2.0]})),
            content_type="application/vnd.apache.arrow.stream",
            headers=headers,
        )

        with caplog.at_level(logging.WARNING):
            table = sales.query(REVENUE, dataframe_type="pyarrow")

        assert table.num_rows == 2
        assert caplog.text == ""

    def test_an_unknown_dataframe_type_fails_before_any_request(self, http, sales):
        with pytest.raises(ValueError, match="dataframe_type"):
            sales.query(REVENUE, dataframe_type="spark")

        http._session.request.assert_not_called()

    def test_the_cache_is_read_unless_told_not_to(self, http, sales):
        http._session.request.return_value = _response(
            content=_arrow_stream(pa.table({"revenue": [1.0]})),
            content_type="application/vnd.apache.arrow.stream",
        )

        sales.query(REVENUE)
        sales.query(REVENUE, cache=False)

        bodies = [
            json.loads(c.kwargs["data"]) for c in http._session.request.call_args_list
        ]
        assert "cache" not in bodies[0]
        assert bodies[1] == {"sql": REVENUE, "cache": False}


class TestExecute:
    SQL = "SELECT SUM(amount) AS revenue FROM orders_1"

    def _arrow(self, rows=2, sql=None, **headers):
        table = pa.table({"revenue": [1.0] * rows})
        if sql is not None:
            table = table.replace_schema_metadata({"hopsworks.semantic.sql": sql})
        return _response(
            content=_arrow_stream(table),
            content_type=ARROW,
            headers=headers,
        )

    def test_an_arrow_answer_says_how_it_was_produced(self, http, sales):
        http._session.request.return_value = self._arrow(
            sql=self.SQL,
            **{
                "X-Semantic-Build": "12",
                "X-Semantic-Stale": "false",
                "X-Semantic-Max-Rows": "1000000",
                "X-Semantic-Cache": "hit",
            },
        )

        result = sales.execute(REVENUE, dataframe_type="python")

        assert result.rows == [{"revenue": 1.0}, {"revenue": 1.0}]
        assert (result.sql, result.build_id) == (self.SQL, 12)
        assert (result.stale, result.truncated) == (False, False)
        assert result.cache == "hit"

    def test_the_sql_of_an_arrow_answer_is_not_in_its_rows(self, http, sales):
        http._session.request.return_value = self._arrow(sql=self.SQL)

        table = sales.query(REVENUE, dataframe_type="pyarrow")

        assert table.schema.metadata is None

    @pytest.mark.parametrize(
        "headers",
        [{"X-Semantic-Truncated": "true"}, {"X-Semantic-Max-Rows": "2"}],
        ids=["flagged", "fills_the_cap"],
    )
    def test_a_cut_arrow_answer_is_truncated(self, http, sales, headers):
        http._session.request.return_value = self._arrow(**headers)

        assert sales.execute(REVENUE).truncated is True

    def test_an_older_gateway_leaves_what_it_does_not_send_as_none(self, http, sales):
        http._session.request.return_value = self._arrow()

        result = sales.execute(REVENUE)

        assert (result.sql, result.build_id, result.cache) == (None, None, None)
        assert (result.stale, result.truncated) == (None, None)

    def test_an_arrow_answer_below_the_cap_is_complete(self, http, sales):
        http._session.request.return_value = self._arrow(
            **{"X-Semantic-Max-Rows": "1000000", "X-Semantic-Stale": "true"}
        )

        result = sales.execute(REVENUE)

        assert (result.stale, result.truncated) == (True, False)

    def test_a_json_answer_without_the_flags_leaves_them_none(
        self, http, sales, mocker
    ):
        mocker.patch("hopsworks_common.semantic_layer.HAS_PYARROW", False)
        http._session.request.return_value = _response(
            body={
                "columns": [{"name": "revenue", "type": "DOUBLE"}],
                "rows": [[1.0]],
                "rowCount": 1,
            }
        )

        result = sales.execute(REVENUE)

        assert (result.stale, result.truncated, result.build_id) == (None, None, None)

    def test_malformed_headers_leave_their_values_none_and_keep_the_rows(
        self, http, sales, caplog
    ):
        http._session.request.return_value = self._arrow(
            **{"X-Semantic-Build": "twelve", "X-Semantic-Cache": "hit"}
        )

        with caplog.at_level(logging.WARNING):
            result = sales.execute(REVENUE, dataframe_type="python")
            rows = sales.query(REVENUE, dataframe_type="python")

        assert result.rows == rows == [{"revenue": 1.0}, {"revenue": 1.0}]
        assert (result.build_id, result.cache) == (None, "hit")
        assert "malformed X-Semantic-Build" in caplog.text

    def test_sql_metadata_that_is_not_utf8_leaves_the_sql_none_and_keeps_the_rows(
        self, http, sales, caplog
    ):
        http._session.request.return_value = self._arrow(sql=b"\xff")

        with caplog.at_level(logging.WARNING):
            result = sales.execute(REVENUE, dataframe_type="python")

        assert result.rows == [{"revenue": 1.0}, {"revenue": 1.0}]
        assert result.sql is None
        assert "SQL metadata that is not UTF-8" in caplog.text

    def test_a_json_answer_says_it_in_its_body_and_headers(self, http, sales, mocker):
        mocker.patch("hopsworks_common.semantic_layer.HAS_PYARROW", False)
        http._session.request.return_value = _response(
            body={
                **TestQuery.JSON_RESULT,
                "sql": self.SQL,
                "truncated": True,
                "stale": True,
            },
            headers={"X-Semantic-Cache": "bypass"},
        )

        result = sales.execute(REVENUE, cache=False)

        assert list(result.rows.columns) == ["month", "revenue"]
        assert (result.sql, result.build_id) == (self.SQL, 12)
        assert (result.stale, result.truncated) == (True, True)
        assert result.cache == "bypass"
        assert json.loads(_gateway_call(http)[2]["data"])["cache"] is False

    def test_query_returns_the_rows_of_execute(self, http, sales):
        http._session.request.return_value = self._arrow()

        df = sales.query(REVENUE)
        result = sales.execute(REVENUE)

        assert df.equals(result.rows)
        assert [
            json.loads(c.kwargs["data"]) for c in http._session.request.call_args_list
        ] == [{"sql": REVENUE}] * 2

    @pytest.mark.parametrize(
        ("rows", "truncated"),
        [(2, True), (1, False)],
        ids=["filled", "below"],
    )
    def test_max_rows_bounds_the_answer_and_filling_it_is_truncated_quietly(
        self, http, sales, caplog, rows, truncated
    ):
        http._session.request.return_value = self._arrow(
            rows=rows, **{"X-Semantic-Max-Rows": "1000000"}
        )

        with caplog.at_level(logging.WARNING):
            result = sales.execute(REVENUE, max_rows=2)

        assert json.loads(_gateway_call(http)[2]["data"]) == {
            "sql": REVENUE,
            "maxRows": 2,
        }
        assert result.truncated is truncated
        assert caplog.text == ""

    def test_a_gateway_cap_below_max_rows_still_warns(self, http, sales, caplog):
        http._session.request.return_value = self._arrow(
            rows=2, **{"X-Semantic-Max-Rows": "2"}
        )

        with caplog.at_level(logging.WARNING):
            result = sales.execute(REVENUE, max_rows=10)

        assert result.truncated is True
        assert "gateway's row limit of 2 rows" in caplog.text

    def test_a_json_answer_cut_at_max_rows_is_truncated_quietly(
        self, http, sales, mocker, caplog
    ):
        mocker.patch("hopsworks_common.semantic_layer.HAS_PYARROW", False)
        http._session.request.return_value = _response(
            body={**TestQuery.JSON_RESULT, "rowCount": 2, "truncated": True}
        )

        with caplog.at_level(logging.WARNING):
            result = sales.execute(REVENUE, max_rows=2)

        assert result.truncated is True
        assert caplog.text == ""

    @pytest.mark.parametrize("max_rows", [0, -1, 2.5, True, "10"])
    def test_max_rows_below_one_fails_before_any_request(self, http, sales, max_rows):
        with pytest.raises(ValueError, match="max_rows"):
            sales.query(REVENUE, max_rows=max_rows)

        http._session.request.assert_not_called()


class TestArrowAnswerRead:
    def test_the_body_is_read_from_the_connection_and_never_held_whole(
        self, http, sales
    ):
        response = _response(content_type=ARROW)
        response._content, response._content_consumed = False, False
        response.raw = io.BytesIO(_STREAM)
        http._session.request.return_value = response

        table = sales.query(REVENUE, dataframe_type="pyarrow")

        assert table == TEN_ROWS
        assert response._content is False, "the body was read into memory whole"

    def test_a_complete_answer_in_several_chunks_returns_every_row(
        self, gateway, sales
    ):
        gateway.chunks = [_STREAM[:100], _STREAM[100 : _ENDS[2]], _STREAM[_ENDS[2] :]]

        table = sales.query(REVENUE, dataframe_type="pyarrow")

        assert table == TEN_ROWS

    def test_a_complete_answer_without_rows_is_empty(self, gateway, sales):
        gateway.chunks = [_arrow_stream(TEN_ROWS.slice(0, 0))]

        table = sales.query(REVENUE, dataframe_type="pyarrow")

        assert (table.num_rows, table.column_names) == (0, ["revenue"])

    @pytest.mark.parametrize("answer", CUT_ANSWERS.values(), ids=CUT_ANSWERS.keys())
    def test_an_answer_that_stops_before_its_end_raises_and_returns_no_rows(
        self, gateway, sales, answer
    ):
        gateway.chunks, gateway.ends_body = answer

        with pytest.raises(SemanticLayerException, match="cut off") as err:
            sales.query(REVENUE, dataframe_type="pyarrow")

        assert "'sales'" in str(err.value)
        assert "run it again" in str(err.value)

    def test_a_batch_ending_in_the_marker_bytes_is_not_taken_for_the_end(
        self, http, sales
    ):
        # 4294967295 as a 64-bit integer is the eight bytes of the end-of-stream marker.
        batch = pa.record_batch({"orders": pa.array([1, 4294967295], pa.int64())})
        stream, ends = _arrow_batches(pa.Table.from_batches([batch, batch]), 2)
        stream = stream[: ends[0]]
        assert stream.endswith(b"\xff\xff\xff\xff\x00\x00\x00\x00")
        http._session.request.return_value = _response(
            content=stream, content_type=ARROW
        )

        with pytest.raises(SemanticLayerException, match="cut off"):
            sales.query(REVENUE)


EXPORT_JSON = {
    "name": "revenue_by_country",
    "savedQuery": "revenue_by_country",
    "featureGroup": "revenue_by_country",
    "featureGroupId": None,
    "version": 1,
    "primaryKey": ["country", "day"],
    "eventTime": "day",
    "schedule": "0 0 2 * * ?",
    "lookback": None,
    "enabled": True,
    "jobName": "semantic_export_sales_revenue_by_country",
    "lastStatus": "NEVER_RUN",
    "definition": "a" * 64,
}


HISTORY_JSON = {
    "executionId": "3f8c2a52-0000-4000-8000-000000000001",
    "user": "meb10000",
    "surface": "REST",
    "buildId": 12,
    "status": "SUCCEEDED",
    "error": None,
    "rows": 42,
    "startedAt": "2026-11-08T10:00:00.123Z",
    "finishedAt": "2026-11-08T10:00:01.456Z",
    "durationMs": 1333,
    "cache": "miss",
    "trinoQueryId": "20261108_100000_00012_abcde",
    "request": {"sql": "SELECT AGG(revenue) FROM orders"},
    "sql": "SELECT 1",
}


class TestQueryHistory:
    def test_pages_with_the_cursor_until_the_limit(self, http, sales):
        failed = {**HISTORY_JSON, "status": "FAILED", "rows": None, "error": "boom"}
        http._send_request.reset_mock()
        http._send_request.side_effect = [
            {"items": [HISTORY_JSON, failed], "nextCursor": "c1"},
            {"items": [HISTORY_JSON], "nextCursor": "c2"},
        ]

        frame = sales.query_history(limit=3, status=["failed", "SUCCEEDED"], user="bob")

        calls = http._send_request.call_args_list
        assert [c.args for c in calls] == [
            ("GET", ["project", 119, "semantic", "projects", 7, "queries"])
        ] * 2
        assert calls[0].kwargs["query_params"] == {
            "limit": 3,
            "status": "FAILED,SUCCEEDED",
            "user": "bob",
        }
        assert calls[1].kwargs["query_params"]["cursor"] == "c1"
        assert calls[1].kwargs["query_params"]["limit"] == 1
        assert list(frame.columns) == [
            "execution_id",
            "user",
            "surface",
            "build_id",
            "status",
            "error",
            "rows",
            "started_at",
            "finished_at",
            "duration_ms",
            "cache",
            "trino_query_id",
            "request",
            "sql",
        ]
        assert len(frame) == 3
        assert frame["status"].tolist() == ["SUCCEEDED", "FAILED", "SUCCEEDED"]
        assert frame["rows"].tolist()[0] == 42
        assert frame["rows"].isna().tolist() == [False, True, False]
        assert str(frame["started_at"].iloc[0]) == "2026-11-08 10:00:00.123000+00:00"
        assert frame["request"].iloc[0] == {"sql": "SELECT AGG(revenue) FROM orders"}

    def test_stops_at_the_last_page(self, http, sales):
        http._send_request.reset_mock()
        http._send_request.return_value = {"items": [], "nextCursor": None}

        frame = sales.query_history()

        assert http._send_request.call_count == 1
        assert http._send_request.call_args.kwargs["query_params"] == {"limit": 100}
        assert frame.empty
        assert "started_at" in frame.columns

    def test_parses_timestamps_with_and_without_a_fraction(self, http, sales):
        whole_second = {**HISTORY_JSON, "startedAt": "2026-11-25T13:14:00Z"}
        http._send_request.reset_mock()
        http._send_request.side_effect = [
            {"items": [HISTORY_JSON, whole_second], "nextCursor": None}
        ]

        frame = sales.query_history()

        assert [str(t) for t in frame["started_at"]] == [
            "2026-11-08 10:00:00.123000+00:00",
            "2026-11-25 13:14:00+00:00",
        ]


class TestExports:
    def test_exports_lists_the_control_plane_answer(self, http, sales):
        http._send_request.return_value = {"items": [EXPORT_JSON]}

        exports = sales.exports()

        http._send_request.assert_called_with(
            "GET",
            ["project", 119, "semantic", "projects", 7, "exports"],
            timeout=semantic_layer_api._CONTROL_PLANE_TIMEOUT,
        )
        assert exports == [SemanticExport.from_response_json(EXPORT_JSON)]
        assert (exports[0].primary_key, exports[0].event_time) == (
            ["country", "day"],
            "day",
        )

    def test_no_exports(self, http, sales):
        http._send_request.return_value = {}

        assert sales.exports() == []

    @pytest.mark.parametrize("wait", [False, True])
    def test_run_export_starts_the_job_and_returns_its_execution(
        self, http, sales, mocker, wait
    ):
        http._send_request.return_value = {
            "jobName": "semantic_export_sales_revenue_by_country",
            "executionId": 77,
        }
        get_job = mocker.patch(
            "hopsworks_common.core.job_api.JobApi.get_job", autospec=True
        )
        job = get_job.return_value

        result = sales.run_export("revenue_by_country", wait=wait)

        http._send_request.assert_called_with(
            "POST",
            [
                "project",
                119,
                "semantic",
                "projects",
                7,
                "exports",
                "revenue_by_country",
                "run",
            ],
        )
        assert get_job.call_args.args[1] == "semantic_export_sales_revenue_by_country"
        job._execution_api._get.assert_called_once_with(job, 77)
        execution = job._execution_api._get.return_value
        if wait:
            job._execution_engine._wait_until_finished.assert_called_once_with(
                job, execution
            )
            assert result is job._execution_engine._wait_until_finished.return_value
        else:
            job._execution_engine._wait_until_finished.assert_not_called()
            assert result is execution


class TestConnectionInfo:
    CONNECTION = {
        "semanticProjectId": 7,
        "catalog": "semantic_layer",
        "schema": "sales",
        "restUrl": "https://hopsworks.example.com/semantic-layer/v2/projects/7",
        "flightHost": "flight.example.com",
        "flightPort": 18446,
        "jdbcUrl": "jdbc:arrow-flight-sql://flight.example.com:18446?environmentid=7",
        "adbcUri": "grpc+tls://flight.example.com:18446",
        "caPem": "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n",
    }

    def test_the_ca_is_written_and_the_connection_named(self, http, sales, tmp_path):
        http._send_request.return_value = self.CONNECTION
        ca_path = str(tmp_path / "ca.pem")

        info = sales.connection_info(ca_path=ca_path)

        http._send_request.assert_called_with(
            "GET", ["project", 119, "semantic", "projects", 7, "connection"]
        )
        with open(ca_path) as ca_file:
            assert ca_file.read() == self.CONNECTION["caPem"]
        assert info == {
            "semantic_project_id": 7,
            "catalog": "semantic_layer",
            "schema": "sales",
            "rest_url": "https://hopsworks.example.com/semantic-layer/v2/projects/7",
            "flight_host": "flight.example.com",
            "flight_port": 18446,
            "jdbc_url": "jdbc:arrow-flight-sql://flight.example.com:18446?environmentid=7",
            "adbc_uri": "grpc+tls://flight.example.com:18446",
            "ca_path": ca_path,
        }

    def test_the_default_ca_file_is_named_after_the_project_and_semantic_project(
        self, http, sales, mocker, tmp_path
    ):
        http._send_request.return_value = self.CONNECTION
        mocker.patch(
            "hopsworks_common.semantic_layer._temp_dir", return_value=str(tmp_path)
        )

        info = sales.connection_info()

        assert info["ca_path"] == str(tmp_path / "hopsworks_semantic_119_7_ca.pem")

    def test_without_a_private_ca_nothing_is_written(self, http, sales):
        http._send_request.return_value = {**self.CONNECTION, "caPem": None}

        info = sales.connection_info()

        assert info["ca_path"] is None
        assert info["jdbc_url"] == self.CONNECTION["jdbcUrl"]


class TestExportJob:
    SAVED_QUERY = {
        "name": "revenue_by_country",
        "description": "Daily revenue per country",
        "sql": "SELECT customer.country AS country, CAST(ordered_at AS DATE) AS day, "
        "AGG(revenue) AS revenue FROM orders GROUP BY 1, 2",
        "file": "models/saved/revenue_by_country.sql",
        "columns": ["country", "day", "revenue"],
        "definition": "a" * 64,
        "export": {
            "name": "revenue_by_country",
            "exportAs": "TABLE",
            "featureGroup": "revenue_by_country",
            "version": 1,
            "enabled": True,
            "primaryKey": ["country", "day"],
            "eventTime": "day",
            "schedule": "0 0 2 * * ?",
        },
    }
    ROWS = pa.table(
        {
            "country": ["SE", "SE", "NO"],
            "day": pa.array(
                [datetime.datetime(2026, 10, d) for d in (20, 30, 31)],
                pa.timestamp("us"),
            ),
            "revenue": [1.0, 2.0, 3.0],
        }
    )

    @pytest.fixture
    def job(self, http, mocker, monkeypatch):
        """A run of export revenue_by_country of semantic project 7, against fake control plane, gateway and feature store."""
        monkeypatch.setenv("HOPSWORKS_JOB_EXECUTION_ID", "77")
        monkeypatch.setenv("HOPS_LOGICAL_DATE", "2026-11-07T02:00:00Z")
        export = dict(EXPORT_JSON)
        saved_query = copy.deepcopy(self.SAVED_QUERY)
        state = SimpleNamespace(
            export=export,
            listing={"items": [export]},
            saved_query=saved_query,
            config=saved_query["export"],
            applied={"applied": True},
            rows=self.ROWS,
            headers={
                "X-Semantic-Max-Rows": "1000000",
                "X-Semantic-Definition": "a" * 64,
            },
            reports=[],
            started=[],
            fg=MagicMock(
                name="FeatureGroup",
                id=None,
                version=1,
                description=None,
                primary_key=["day", "country"],
                event_time="day",
            ),
            settled={"applied": True},
        )
        mocker.patch.object(
            semantic_layer_api.time, "sleep", side_effect=lambda _: state.slept()
        )
        state.slept = lambda: None

        def control_plane(method, path, **kwargs):
            if path[-1] == "exports":
                return state.listing
            if path[-1] == "status":
                body = json.loads(kwargs["data"])
                if body["status"] == "RUNNING":
                    state.started.append(body)
                    if isinstance(state.applied, list):
                        return {"applied": state.applied.pop(0)}
                    return state.applied
                state.reports.append(body)
                return state.settled
            return SP_JSON

        def gateway(method, url, **kwargs):
            if url.endswith("/saved-queries"):
                return _response(
                    body={"savedQueries": [state.saved_query], "buildId": 12}
                )
            return _response(
                content=_arrow_stream(state.rows),
                content_type="application/vnd.apache.arrow.stream",
                headers=state.headers,
            )

        http._send_request.side_effect = control_plane
        http._session.request.side_effect = gateway
        connection = MagicMock(name="Connection")
        mocker.patch("hopsworks_common.client._get_connection", return_value=connection)
        state.fs = connection._get_feature_store.return_value
        state.fs.get_or_create_feature_group.return_value = state.fg

        def insert(frame, write_options):
            state.started_before_write = len(state.started)
            state.written = frame
            state.write_options = write_options
            if state.fg.id is None:
                state.fg.id = 501

        state.fg.insert.side_effect = insert
        return state

    @staticmethod
    def _queried(http):
        return [c for c in http._session.request.call_args_list if c.args[0] == "POST"]

    @staticmethod
    def _no_serving_wait(mocker):
        mocker.patch.object(semantic_layer_api, "_SESSION_SECONDS", 0)
        mocker.patch.object(semantic_layer_api, "_EXPORT_SERVING_MARGIN_SECONDS", 0)

    def test_the_feature_groups_the_query_read_are_reported_as_parents(self, http, job):
        job.headers = {**job.headers, "X-Semantic-Feature-Groups": "11,12"}

        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert job.reports[-1]["parentFeatureGroupIds"] == [11, 12]

    def test_a_run_reports_running_before_it_writes(self, http, job):
        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert job.started_before_write == 2, "before the query, and before the write"
        assert [
            (r["status"], r["generation"], r["executionId"]) for r in job.started
        ] == [("RUNNING", 3, 77)] * 2

    @pytest.mark.parametrize("fg_id", [None, 501], ids=["first_run", "later_run"])
    def test_a_run_superseded_before_its_insert_writes_nothing(self, http, job, fg_id):
        job.export["featureGroupId"] = job.fg.id = fg_id
        job.applied = [True, False]

        with pytest.raises(SemanticLayerException, match="nothing was written") as err:
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert err.value.error_code == "SUPERSEDED"
        assert len(self._queried(http)) == 1
        job.fg.insert.assert_not_called()
        assert job.reports == [], "the newer generation's status is left alone"

    def test_a_run_superseded_while_it_writes_fails(self, job):
        """The insert is the one step a promotion can supersede unnoticed: its rows land, and the run fails."""
        job.settled = {"applied": False}

        with pytest.raises(
            SemanticLayerException, match="until the export runs again"
        ) as err:
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert err.value.error_code == "SUPERSEDED"
        assert job.started_before_write == 2
        job.fg.insert.assert_called_once()

    def test_the_last_running_report_is_sent_after_everything_but_the_insert(
        self, job, mocker
    ):
        job.export["featureGroupId"] = 501
        job.config["lookback"] = "7 days"
        job.fg.id = 501
        reported = []

        def has_data():
            reported.append(("history", len(job.started)))
            return True

        job.fg._delta_has_data.side_effect = has_data
        rows_from = semantic_layer_api._rows_from

        def window(*args):
            reported.append(("window", len(job.started)))
            return rows_from(*args)

        mocker.patch.object(semantic_layer_api, "_rows_from", side_effect=window)

        semantic_layer_api._run_export(7, "revenue_by_country", 4)

        assert reported == [("history", 1), ("window", 1)]
        assert job.started_before_write == 2

    @pytest.mark.parametrize(
        "unserved",
        [
            lambda job: job.export.pop("definition"),
            lambda job: job.saved_query.pop("definition"),
            lambda job: job.saved_query.update(name="other"),
        ],
        ids=["control_plane_lists_no_hash", "gateway_lists_no_hash", "not_served"],
    )
    def test_a_definition_not_served_with_its_hash_is_never_run(
        self, http, job, mocker, unserved
    ):
        unserved(job)
        self._no_serving_wait(mocker)

        with pytest.raises(
            SemanticLayerException, match="still serves another definition"
        ):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert self._queried(http) == []
        job.fg.insert.assert_not_called()
        assert job.reports[-1]["status"] == "FAILED"

    def test_an_answer_without_the_hash_of_its_definition_is_not_written(
        self, http, job, mocker
    ):
        del job.headers["X-Semantic-Definition"]
        self._no_serving_wait(mocker)

        with pytest.raises(
            SemanticLayerException, match="still serves another definition"
        ):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert len(self._queried(http)) == 1
        job.fg.insert.assert_not_called()
        assert job.reports[-1]["status"] == "FAILED"

    def test_a_run_waits_for_the_gateway_to_serve_its_definition(self, http, job):
        job.export["definition"] = "b" * 64

        def promoted():
            job.saved_query["definition"] = "b" * 64
            job.headers = {**job.headers, "X-Semantic-Definition": "b" * 64}

        job.slept = promoted

        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert len(self._queried(http)) == 1
        assert job.reports[-1]["status"] == "SUCCEEDED"

    def test_rows_of_another_definition_are_read_again(self, http, job):
        job.headers = {**job.headers, "X-Semantic-Definition": "b" * 64}

        def served():
            job.headers = {**job.headers, "X-Semantic-Definition": "a" * 64}

        job.slept = served

        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert len(self._queried(http)) == 2
        job.fg.insert.assert_called_once()

    def test_a_definition_the_gateway_never_serves_fails_the_run(self, job, mocker):
        job.export["definition"] = "b" * 64
        self._no_serving_wait(mocker)

        with pytest.raises(
            SemanticLayerException, match="still serves another definition"
        ):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        job.fg.insert.assert_not_called()
        assert job.reports[-1]["status"] == "FAILED"

    @pytest.mark.parametrize(
        ("attribute", "created_with"),
        [("event_time", "shipped_on"), ("event_time", None), ("primary_key", ["day"])],
    )
    def test_a_target_created_with_other_keys_is_not_written(
        self, job, attribute, created_with
    ):
        job.fg.id = job.export["featureGroupId"] = 501
        setattr(job.fg, attribute, created_with)

        with pytest.raises(
            SemanticLayerException, match="Give the export another version"
        ):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        job.fg.insert.assert_not_called()
        assert job.reports[-1]["status"] == "FAILED"

    @pytest.mark.parametrize(
        ("read", "versions", "noted"),
        [
            ("11,12", None, True),
            ("11,12", '{"11":4,"12":9}', False),
            ("11", None, True),
            ("11", '{"11":4}', False),
            ("", None, False),
        ],
    )
    def test_sources_read_unpinned_are_noted(self, job, read, versions, noted):
        job.headers = {**job.headers, "X-Semantic-Feature-Groups": read}
        if versions:
            job.headers["X-Semantic-Source-Versions"] = versions

        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert ("not read at one version each" in job.reports[-1]["message"]) is noted

    @pytest.mark.parametrize(
        "answer",
        [{"applied": False}, None, {}, {"applied": "true"}],
        ids=["refused", "no_body", "no_field", "not_a_boolean"],
    )
    def test_a_running_report_not_applied_stops_the_run_before_any_query(
        self, http, job, answer
    ):
        job.applied = answer

        with pytest.raises(SemanticLayerException, match="nothing was written") as err:
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert err.value.error_code == "SUPERSEDED"
        http._session.request.assert_not_called()
        job.fs.get_or_create_feature_group.assert_not_called()
        assert len(job.started) == 1
        assert job.reports == []

    def test_sql_metadata_that_is_not_utf8_does_not_fail_the_run(self, http, job):
        job.rows = job.rows.replace_schema_metadata({"hopsworks.semantic.sql": b"\xff"})

        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert len(job.written) == 3

    def test_a_query_that_read_no_feature_group_reports_no_parents(self, http, job):
        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert job.reports[-1]["parentFeatureGroupIds"] == []

    def test_the_first_run_creates_the_feature_group_with_every_row(self, http, job):
        report = semantic_layer_api._run_export(7, "revenue_by_country", 3)

        method, url, kwargs = _gateway_call(http)
        assert (method, url) == (
            "POST",
            "https://hopsworks.example.com:443/semantic-layer/v2/projects/7/query",
        )
        assert json.loads(kwargs["data"]) == {
            "savedQuery": "revenue_by_country",
            "cache": False,
            "pinVersions": True,
        }
        assert kwargs["headers"]["Accept"] == "application/vnd.apache.arrow.stream"
        job.fs.get_or_create_feature_group.assert_called_once_with(
            name="revenue_by_country",
            version=1,
            description="Daily revenue per country",
            primary_key=["country", "day"],
            event_time="day",
            time_travel_format="DELTA",
            online_enabled=False,
            statistics_config=False,
        )
        assert job.write_options == {"replace": True}
        assert len(job.written) == 3
        assert str(job.written["country"].dtype) == "string[pyarrow]"
        assert job.reports == [report]
        assert report == {
            "generation": 3,
            "executionId": 77,
            "logicalTime": "2026-11-07T02:00:00Z",
            "featureGroupId": 501,
            "parentFeatureGroupIds": [],
            "rows": 3,
            "status": "SUCCEEDED",
            "message": "Created feature group revenue_by_country version 1.",
        }
        assert http._send_request.call_args_list[-1].args[:2] == (
            "PUT",
            [
                "project",
                119,
                "semantic",
                "projects",
                7,
                "exports",
                "revenue_by_country",
                "status",
            ],
        )

    def test_the_keys_are_those_of_the_saved_querys_export_config(self, job):
        job.export.update(primaryKey=["country"], eventTime=None)
        job.config.update(primaryKey=["day", "country"], eventTime="day")

        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        kwargs = job.fs.get_or_create_feature_group.call_args.kwargs
        assert (kwargs["primary_key"], kwargs["event_time"]) == (
            ["day", "country"],
            "day",
        )

    def test_a_feature_group_without_keys(self, job):
        job.config.update(primaryKey=[], eventTime=None)

        report = semantic_layer_api._run_export(7, "revenue_by_country", 3)

        kwargs = job.fs.get_or_create_feature_group.call_args.kwargs
        assert (kwargs["primary_key"], kwargs["event_time"]) == ([], None)
        assert report["status"] == "SUCCEEDED"

    def test_a_saved_query_served_without_its_export_fails_before_the_query(
        self, http, job
    ):
        job.saved_query.pop("export")

        with pytest.raises(
            SemanticLayerException, match="not served with an export config"
        ):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert self._queried(http) == []
        job.fs.get_or_create_feature_group.assert_not_called()
        assert job.reports[0]["status"] == "FAILED"

    def test_a_lookback_without_an_event_time_fails_before_the_query(self, http, job):
        job.config.update(lookback="7 days", eventTime=None)

        with pytest.raises(SemanticLayerException, match="needs an event_time"):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert self._queried(http) == []
        assert job.reports[0]["status"] == "FAILED"

    def test_a_key_the_saved_query_does_not_return_fails_before_writing(self, job):
        job.config["primaryKey"] = ["country", "region"]

        with pytest.raises(SemanticLayerException, match="names region"):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        job.fs.get_or_create_feature_group.assert_not_called()
        assert job.reports[0]["status"] == "FAILED"

    def test_a_later_run_with_a_lookback_replaces_the_window_only(self, job):
        job.export["featureGroupId"] = 501
        job.config["lookback"] = "7 days"
        job.fg.id = 501

        report = semantic_layer_api._run_export(7, "revenue_by_country", 4)

        # 2026-11-07T02:00 minus 7 days, truncated to the day.
        start = datetime.datetime(2026, 10, 31)
        assert job.write_options == {"replace": start}
        assert job.written["country"].tolist() == ["NO"]
        assert (report["status"], report["rows"]) == ("SUCCEEDED", 1)
        assert report["message"] == "Replaced the rows from 2026-10-31T00:00:00Z on."

    def test_the_control_planes_lookback_is_not_the_one_applied(self, job):
        job.export.update(featureGroupId=501, lookback="7 days")
        job.fg.id = 501

        report = semantic_layer_api._run_export(7, "revenue_by_country", 4)

        assert job.write_options == {"replace": True}
        assert report["message"] == "Replaced every row."

    def test_an_empty_window_replaces_the_window_with_nothing(self, job):
        job.export["featureGroupId"] = 501
        job.config["lookback"] = "1 day"
        job.fg.id = 501

        report = semantic_layer_api._run_export(7, "revenue_by_country", 4)

        assert job.write_options == {"replace": datetime.datetime(2026, 11, 6)}
        assert len(job.written) == 0
        assert list(job.written.columns) == ["country", "day", "revenue"]
        assert report["rows"] == 0

    def test_a_later_run_without_a_lookback_replaces_every_row(self, job):
        job.export["featureGroupId"] = 501
        job.fg.id = 501

        report = semantic_layer_api._run_export(7, "revenue_by_country", 4)

        assert job.write_options == {"replace": True}
        assert report["message"] == "Replaced every row."

    @pytest.mark.parametrize(
        "headers",
        [
            {"X-Semantic-Truncated": "true", "X-Semantic-Max-Rows": "4"},
            {"X-Semantic-Max-Rows": "3"},
            {"X-Semantic-Truncated": "false", "X-Semantic-Max-Rows": "3"},
        ],
        ids=["flagged", "at_the_cap", "at_the_cap_whatever_the_flag_says"],
    )
    def test_a_cut_result_writes_nothing_and_reports_truncated(self, job, headers):
        job.headers = headers

        with pytest.raises(SemanticLayerException, match="gateway's cap") as err:
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert err.value.error_code == "TRUNCATED"
        job.fs.get_or_create_feature_group.assert_not_called()
        assert [(r["status"], r["rows"]) for r in job.reports] == [("TRUNCATED", None)]

    @pytest.mark.parametrize("answer", CUT_ANSWERS.values(), ids=CUT_ANSWERS.keys())
    def test_an_answer_that_stops_before_its_end_fails_the_run_and_writes_nothing(
        self, job, gateway, answer
    ):
        gateway.saved_queries = {"savedQueries": [self.SAVED_QUERY], "buildId": 12}
        gateway.headers = job.headers
        gateway.chunks, gateway.ends_body = answer

        with pytest.raises(SemanticLayerException, match="cut off"):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        job.fs.get_or_create_feature_group.assert_not_called()
        job.fg.insert.assert_not_called()
        assert [(r["status"], r["rows"]) for r in job.reports] == [("FAILED", None)]
        assert "cut off" in job.reports[0]["message"]

    def test_a_complete_answer_from_the_gateway_is_written(self, job, gateway):
        gateway.saved_queries = {"savedQueries": [self.SAVED_QUERY], "buildId": 12}
        gateway.headers = job.headers
        stream = _arrow_stream(self.ROWS)
        gateway.chunks = [stream[:200], stream[200:]]

        report = semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert (report["status"], report["rows"]) == ("SUCCEEDED", 3)

    def test_a_result_below_the_cap_is_written(self, job):
        job.headers = {
            **job.headers,
            "X-Semantic-Truncated": "false",
            "X-Semantic-Max-Rows": "4",
        }

        report = semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert report["status"] == "SUCCEEDED"

    @pytest.mark.parametrize("recorded", [None, 499])
    def test_a_feature_group_the_export_did_not_create_is_not_written(
        self, job, recorded
    ):
        job.export["featureGroupId"] = recorded
        job.fg.id = 501

        with pytest.raises(SemanticLayerException, match="did not create it"):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        job.fg.insert.assert_not_called()
        assert job.reports[0]["status"] == "TARGET_EXISTS"
        assert job.reports[0]["featureGroupId"] == recorded

    def test_a_description_does_not_make_a_feature_group_the_exports(self, job):
        job.fg.id = 501
        job.fg.description = "[semantic export 7/revenue_by_country]"

        with pytest.raises(SemanticLayerException, match="did not create it"):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        job.fg.insert.assert_not_called()

    def test_a_lookback_run_fills_a_feature_group_that_holds_no_data(self, job):
        job.export["featureGroupId"] = 501
        job.config["lookback"] = "7 days"
        job.fg.id = 501
        job.fg._delta_has_data.return_value = False

        report = semantic_layer_api._run_export(7, "revenue_by_country", 4)

        assert job.write_options == {"replace": True}
        assert len(job.written) == 3
        assert report["message"] == "Wrote every row: the feature group held none."

    def test_a_lookback_run_fails_when_the_table_cannot_be_read(self, job):
        job.export["featureGroupId"] = 501
        job.config["lookback"] = "7 days"
        job.fg.id = 501
        job.fg._delta_has_data.side_effect = OSError("HopsFS is down")

        with pytest.raises(OSError, match="HopsFS is down"):
            semantic_layer_api._run_export(7, "revenue_by_country", 4)

        job.fg.insert.assert_not_called()
        assert job.reports[0]["status"] == "FAILED"

    def test_a_failure_is_reported_and_raised(self, job):
        job.fg.insert.side_effect = RuntimeError("HopsFS is down")

        with pytest.raises(RuntimeError, match="HopsFS is down"):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert job.reports[0]["status"] == "FAILED"
        assert job.reports[0]["message"] == "HopsFS is down"

    @staticmethod
    def _failing_reports(http, status, failures):
        """Raise each of `failures` in turn for the reports of `status`, and count those reports."""
        answer = http._send_request.side_effect
        sent = []

        def control_plane(method, path, **kwargs):
            if path[-1] == "status" and json.loads(kwargs["data"])["status"] == status:
                sent.append(kwargs)
                if failures:
                    raise failures.pop(0)
            return answer(method, path, **kwargs)

        http._send_request.side_effect = control_plane
        return sent

    def test_a_status_report_without_an_answer_is_sent_again(self, http, job):
        sent = self._failing_reports(
            http,
            "SUCCEEDED",
            [
                RestAPIError("https://h/status", _response(status=503, body={})),
                requests.exceptions.ReadTimeout("read timed out"),
            ],
        )

        report = semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert report["status"] == "SUCCEEDED"
        assert len(sent) == 3
        assert [r["status"] for r in job.reports] == ["SUCCEEDED"]
        job.fg.insert.assert_called_once()

    def test_a_status_report_the_backend_refuses_is_not_sent_again(self, http, job):
        sent = self._failing_reports(
            http,
            "RUNNING",
            [RestAPIError("https://h/status", _response(status=404, body={}))],
        )

        with pytest.raises(RestAPIError):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert len(sent) == 1
        assert self._queried(http) == []

    def test_a_status_report_that_never_gets_an_answer_gives_up(self, http, job):
        sent = self._failing_reports(
            http,
            "RUNNING",
            [requests.exceptions.ConnectionError("reset")] * 10,
        )

        with pytest.raises(requests.exceptions.ConnectionError):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert len(sent) == semantic_layer_api._CONTROL_PLANE_TRIES
        assert self._queried(http) == []

    def test_every_control_plane_request_of_the_job_is_bounded(self, http, job):
        semantic_layer_api._run_export(7, "revenue_by_country", 3)

        calls = http._send_request.call_args_list
        assert len(calls) == 5, "the project, the exports and three reports"
        assert all(
            c.kwargs.get("timeout") == semantic_layer_api._CONTROL_PLANE_TIMEOUT
            for c in calls
        )

    @pytest.fixture
    def clock(self, mocker):
        """The run's own clock, which its pauses advance, and pauses at their longest."""
        now = [0.0]

        def sleep(seconds):
            now[0] += seconds

        mocker.patch.object(
            semantic_layer_api,
            "time",
            SimpleNamespace(monotonic=lambda: now[0], sleep=sleep),
        )
        mocker.patch.object(
            semantic_layer_api,
            "random",
            SimpleNamespace(uniform=lambda low, high: high),
        )
        return now

    def test_a_busy_gateway_is_asked_again_for_up_to_its_query_timeout(
        self, http, job, clock
    ):
        gateway = http._session.request.side_effect
        busy = [8]

        def answer(method, url, **kwargs):
            if method == "POST" and busy[0]:
                busy[0] -= 1
                return _response(status=503, body={"errorCode": "SEMANTIC_LAYER_BUSY"})
            return gateway(method, url, **kwargs)

        http._session.request.side_effect = answer

        report = semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert report["status"] == "SUCCEEDED"
        assert clock[0] > semantic_layer_api._BUSY_RETRY_SECONDS
        assert len(self._queried(http)) == 9

    def test_the_serving_wait_follows_the_session_the_gateway_advertises(
        self, http, job, clock
    ):
        job.export["definition"] = "b" * 64
        gateway = http._session.request.side_effect

        def advertising(method, url, **kwargs):
            response = gateway(method, url, **kwargs)
            response.headers["X-Semantic-Session-Seconds"] = "300"
            return response

        http._session.request.side_effect = advertising

        with pytest.raises(SemanticLayerException, match="after 360 s"):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert 360 <= clock[0] < 370
        assert job.reports[-1]["status"] == "FAILED"

    def test_a_first_run_failing_after_creating_the_feature_group_reports_it(self, job):
        def insert(frame, write_options):
            job.fg.id = 501
            raise RuntimeError("the write failed")

        job.fg.insert.side_effect = insert

        with pytest.raises(RuntimeError):
            semantic_layer_api._run_export(7, "revenue_by_country", 3)

        assert (job.reports[0]["status"], job.reports[0]["featureGroupId"]) == (
            "FAILED",
            501,
        )

    def test_a_run_without_a_logical_date_uses_now(self, job, monkeypatch):
        monkeypatch.delenv("HOPS_LOGICAL_DATE")

        report = semantic_layer_api._run_export(7, "revenue_by_country", 3)

        logical = datetime.datetime.fromisoformat(report["logicalTime"][:-1])
        assert abs(
            datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) - logical
        ) < datetime.timedelta(minutes=1)

    def test_an_unknown_export_raises_before_any_query(self, http, job):
        with pytest.raises(SemanticLayerException, match="no export 'nope'"):
            semantic_layer_api._run_export(7, "nope", 3)

        http._session.request.assert_not_called()
        assert job.started == []
        assert job.reports == []


class TestExportWindow:
    @pytest.mark.parametrize(
        ("lookback", "start"),
        [
            ("7 days", datetime.datetime(2026, 10, 31)),
            ("1 day", datetime.datetime(2026, 11, 6)),
            (" 3 Hours ", datetime.datetime(2026, 11, 6, 23)),
            ("2 weeks", datetime.datetime(2026, 10, 19)),
            ("1 month", datetime.datetime(2026, 10, 1)),
        ],
    )
    def test_the_window_starts_a_lookback_before_truncated_to_its_unit(
        self, lookback, start
    ):
        logical = datetime.datetime(2026, 11, 7, 2, 30, 15)

        assert semantic_layer_api._window_start(logical, lookback) == start

    @pytest.mark.parametrize(
        "lookback",
        ["seven days", "7", "7 fortnights", "-1 day", "1 quarter", "30 minutes"],
    )
    def test_a_lookback_that_is_not_a_count_and_a_unit_is_refused(self, lookback):
        with pytest.raises(
            SemanticLayerException, match="is not a count of hours, days, weeks"
        ):
            semantic_layer_api._window_start(datetime.datetime(2026, 11, 7), lookback)

    def test_rows_from_keeps_dates_and_aware_timestamps_at_or_after_the_start(self):
        table = pa.table(
            {
                "d": pa.array(
                    [datetime.date(2026, 11, 1), datetime.date(2026, 11, 2), None]
                ),
                "t": pa.array(
                    [
                        datetime.datetime(2026, 11, 1, 23),
                        datetime.datetime(2026, 11, 2),
                        None,
                    ],
                    pa.timestamp("us", tz="UTC"),
                ),
            }
        )
        start = datetime.datetime(2026, 11, 2)

        assert semantic_layer_api._rows_from(table, "d", start).num_rows == 1
        assert semantic_layer_api._rows_from(table, "t", start).num_rows == 1
