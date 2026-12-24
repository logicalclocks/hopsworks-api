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

import json
import time
from unittest.mock import MagicMock, Mock

import pytest
from hopsworks_common.client.exceptions import RestAPIError, SemanticLayerException
from hopsworks_common.core import ontology_api


def _response(status: int, body=None, lines=None):
    response = MagicMock()
    response.status_code = status
    response.reason = "reason"
    response.content = json.dumps(body).encode() if body is not None else b""
    response.json.return_value = body
    response.iter_lines.return_value = lines or []
    response.__enter__.return_value = response
    return response


def _error(
    status: int, body=None, url="https://h/hopsworks-api/pythonapp/demo/sales/api/x"
):
    return RestAPIError(url, _response(status, body if body is not None else {}))


@pytest.fixture
def hopsworks_client(mocker):
    ontology_api._tokens.clear()
    fake = Mock()
    fake._project_id = 119
    fake._project_name = "demo project"
    fake._base_url = "https://hopsworks.example:443/"
    fake._verify = "/tmp/ca.pem"
    fake._send_request.return_value = {
        "token": "minted",
        "expiresAt": int(time.time() * 1000) + 600_000,
    }
    mocker.patch(
        "hopsworks_common.core.ontology_api.client._get_instance", return_value=fake
    )
    yield fake
    ontology_api._tokens.clear()


class TestEvents:
    def test_reads_data_lines_up_to_done(self):
        lines = [
            ": ping",
            "",
            'data: {"type": "step", "label": "Intent"}',
            "data: not json",
            "data: [1, 2]",
            'data:{"type": "result", "answer": {}}',
            "data: [DONE]",
            'data: {"type": "step", "label": "after the end"}',
        ]

        events = list(ontology_api._events(lines))

        assert events == [
            {"type": "step", "label": "Intent"},
            {"type": "result", "answer": {}},
        ]

    def test_logs_a_malformed_payloads_length_and_error_but_not_its_text(self, caplog):
        truncated = 'data: {"type": "result", "answer": {"rows": [{"customer": "Tailspin Toys (Head Office)"'
        payload = truncated[len("data: ") :]

        with caplog.at_level("WARNING", logger=ontology_api.__name__):
            assert list(ontology_api._events([truncated])) == []

        assert "Tailspin" not in caplog.text
        assert f"{len(payload)} characters" in caplog.text
        assert "Expecting" in caplog.text


class TestAnswer:
    def test_folds_a_run_into_the_answer_its_sql_and_rows(self):
        rows = [{"state": "Georgia", "customers": 7}]
        events = [
            {"type": "step", "label": "Intent", "thought": "a count"},
            {"type": "sql", "sql": "SELECT 1"},
            {
                "type": "result",
                "answer": {
                    "response": "Georgia has the most customers.",
                    "sql_code": "SELECT s.name ...",
                    "sql_response_from_db": [json.dumps(rows)],
                },
            },
            {"type": "charts", "content": "a bar chart"},
        ]

        answer = ontology_api._answer(events)

        assert answer == {
            "answer": "Georgia has the most customers.",
            "sql": "SELECT s.name ...",
            "rows": rows,
            "row_count": 1,
            "truncated": False,
            "reasoning": "Intent: a count",
            "chart": "a bar chart",
            "sources": None,
            "semantic_query": None,
            "draft": None,
            "passages": [],
        }

    def test_carries_the_passages_the_sources_record_gives_an_answer_from_documents(
        self,
    ):
        cited = {"number": 1, "name": "wwi_handbook.md", "link": "/p/119/x"}
        planned = {"number": None, "name": "wwi_codes.xlsx", "link": "/p/119/y"}
        events = [
            {
                "type": "result",
                "answer": {
                    "response": "A backorder waits for stock [1].",
                    "passages": [],
                },
                "sources": {"passages": [cited, planned]},
            }
        ]

        assert ontology_api._answer(events)["passages"] == [cited, planned]

    def test_without_a_sources_record_the_answers_own_passages_are_kept(self):
        own = {"number": 1, "name": "wwi_handbook.md"}
        events = [{"type": "result", "answer": {"response": "[1]", "passages": [own]}}]

        assert ontology_api._answer(events)["passages"] == [own]

    def test_keeps_the_semantic_query_of_the_answer(self):
        record = {
            "kind": "metric_query",
            "project": "sales_ontology",
            "build": 6145,
            "request": {"metrics": ["order_count"], "group_by": []},
            "draft": None,
        }
        events = [
            {"type": "sql", "sql": "SELECT 1", "semantic_query": {"kind": "planned"}},
            {
                "type": "result",
                "answer": {
                    "response": "14",
                    "sql_code": "SELECT 1",
                    "semantic_query": record,
                },
            },
        ]

        answer = ontology_api._answer(events)

        assert answer["semantic_query"] == record
        assert answer["draft"] is None

    def test_a_drafted_metric_is_the_answer_of_a_question_no_metric_answers(self):
        draft = {
            "id": "d1",
            "name": "delivered_order_share",
            "hash": "a" * 64,
            "words": "The share of orders delivered.",
            "definition": "metrics: []",
            "state": "pending_confirmation",
        }
        result = {
            "response": "No metric of the semantic project measures this.",
            "sql_code": "",
            "sql_response_from_db": None,
            "semantic_query": {"kind": "draft", "draft": draft},
            "draft": draft,
            "state": "pending_confirmation",
        }

        answer = ontology_api._answer([{"type": "result", "answer": result}])

        assert answer["draft"] == draft
        assert answer["rows"] == [] and answer["sql"] == ""
        # An answer stored before the draft field was copied up still carries it in its semantic query.
        del result["draft"]
        assert (
            ontology_api._answer([{"type": "result", "answer": result}])["draft"]
            == draft
        )

    def test_falls_back_to_the_semantic_query_of_the_sources_and_then_of_the_plan(self):
        planned = {"kind": "listing", "project": "p"}
        recorded = {"kind": "metric_query", "project": "p"}

        assert (
            ontology_api._answer(
                [
                    {"type": "sql", "sql": "SELECT 1", "semantic_query": planned},
                    {
                        "type": "result",
                        "answer": {"response": "x"},
                        "sources": {"semantic_query": recorded},
                    },
                ]
            )["semantic_query"]
            == recorded
        )
        assert (
            ontology_api._answer(
                [
                    {"type": "sql", "sql": "SELECT 1", "semantic_query": planned},
                    {"type": "result", "answer": {"response": "x"}},
                ]
            )["semantic_query"]
            == planned
        )

    def test_keeps_the_sources_of_the_answer(self):
        sources = {"ontology_generation": "checkpoint-1", "statements": []}
        answer = ontology_api._answer(
            [{"type": "result", "answer": {"response": "x"}, "sources": sources}]
        )

        assert answer["sources"] == sources

    def test_caps_the_rows_and_says_so(self):
        rows = [{"n": i} for i in range(ontology_api.MAX_ROWS + 5)]
        answer = ontology_api._answer(
            [{"type": "result", "answer": {"sql_response_from_db": rows}}]
        )

        assert len(answer["rows"]) == ontology_api.MAX_ROWS
        assert answer["row_count"] == ontology_api.MAX_ROWS + 5
        assert answer["truncated"] is True

    def test_falls_back_to_the_streamed_sql(self):
        answer = ontology_api._answer(
            [
                {"type": "sql", "sql": "SELECT 2"},
                {"type": "result", "answer": {"response": "two"}},
            ]
        )

        assert answer["sql"] == "SELECT 2"
        assert answer["rows"] == []

    def test_an_error_event_fails_the_run(self):
        with pytest.raises(RuntimeError, match="no source"):
            ontology_api._answer([{"type": "error", "message": "no source"}])

    def test_a_run_without_a_result_fails(self):
        with pytest.raises(RuntimeError, match="without an answer"):
            ontology_api._answer([{"type": "step", "label": "Intent"}])


class TestReadiness:
    def test_ready_with_everything_in_place(self):
        verdict = ontology_api._summarise(
            {"calculated": True},
            [{"database_name": "demo", "schema": "sales_mysql", "tables": 7}],
            {"data": [{"name": "demo"}]},
        )

        assert verdict["ready"] is True
        assert verdict["sources_ingested"] is True
        assert verdict["sources"] == ["sales_mysql"]
        assert verdict["databases"] == ["demo"]
        assert verdict["blockers"] == verdict["unverified"] == []

    def test_a_system_of_feature_groups_alone_is_ready(self):
        verdict = ontology_api._summarise(
            {"calculated": True},
            [
                {
                    "database_name": "demo_featurestore",
                    "schema": "feature_groups",
                    "tables": 3,
                    "source": {"feature_groups": "all", "exclude": []},
                }
            ],
            {"data": [{"name": "demo_featurestore"}]},
        )

        assert verdict["ready"] is True
        assert verdict["sources"] == ["feature_groups"]

    def test_a_source_that_holds_no_table_is_not_ingested(self):
        verdict = ontology_api._summarise(
            {"calculated": True},
            [{"database_name": "demo", "schema": "sales_mysql", "tables": 0}],
            {"data": [{"name": "demo"}]},
        )

        assert verdict["ready"] is False
        assert verdict["sources_ingested"] is False
        assert "No source is ingested yet" in verdict["blockers"][0]

    def test_an_unreadable_source_list_is_unverified_not_a_blocker(self):
        verdict = ontology_api._summarise(
            {"calculated": True}, ontology_api._UNVERIFIED, {"data": [{"name": "demo"}]}
        )

        assert verdict["ready"] is True
        assert verdict["sources_ingested"] is None
        assert len(verdict["unverified"]) == 1

    def test_a_role_without_chat_is_a_blocker(self):
        verdict = ontology_api._summarise(
            ontology_api._UNVERIFIED,
            [{"schema": "sales_mysql", "tables": 7}],
            {"data": [{"name": "demo"}]},
        )

        assert verdict["ready"] is False
        assert verdict["ontology_compiled"] is None
        assert "cannot use chat" in verdict["blockers"][0]

    def test_not_compiled_and_nothing_ingested(self):
        verdict = ontology_api._summarise({"calculated": False}, [], {"data": []})

        assert verdict["ready"] is False
        assert len(verdict["blockers"]) == 3

    def test_probe_tells_a_refusal_from_a_failure(self, hopsworks_client, mocker):
        get = mocker.patch("hopsworks_common.core.ontology_api._get")
        get.side_effect = _error(403)
        assert ontology_api._probe("sales", "api/sources") is ontology_api._UNVERIFIED
        get.side_effect = _error(404)
        assert ontology_api._probe("sales", "api/sources") is ontology_api._UNVERIFIED
        get.side_effect = _error(500)
        assert ontology_api._probe("sales", "api/sources") is None
        get.side_effect = _error(401)
        with pytest.raises(RestAPIError):
            ontology_api._probe("sales", "api/sources")

    @pytest.mark.parametrize("status", [403, 404])
    def test_probe_leaves_a_refused_token_to_its_own_error(
        self, hopsworks_client, mocker, status
    ):
        mocker.patch(
            "hopsworks_common.core.ontology_api._get",
            side_effect=_error(
                status,
                url="https://h/hopsworks-api/api/project/119/apps/sales/proxy-token",
            ),
        )

        with pytest.raises(RestAPIError):
            ontology_api._probe("sales", "api/sources")


class TestDrafts:
    DRAFT = {
        "id": "d 1",
        "name": "delivered_order_share",
        "label": "Delivered order share",
        "hash": "a" * 64,
        "words": "The average of CASE WHEN status = 'Delivered' ...",
        "definition": "metrics:\n  - name: delivered_order_share\n",
        "state": "completed",
        "message": None,
        "build_id": 6145,
    }

    def test_confirm_posts_the_hash_and_folds_the_answer(
        self, hopsworks_client, mocker
    ):
        rows = [{"delivered_order_share": 0.8467}]
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(
                200,
                {
                    "data": {
                        "draft": self.DRAFT,
                        "answer": {
                            "response": "delivered_order_share: 0.8467.",
                            "sql_code": "SELECT AVG(...)",
                            "sql_columns": ["delivered_order_share"],
                            "sql_response_from_db": [json.dumps(rows)],
                            "semantic_query": {"kind": "metric_query", "build": 6145},
                            "error": None,
                        },
                    }
                },
            ),
        )

        state = ontology_api._confirm_draft("sales", "d 1", "a" * 64)

        args, kwargs = request.call_args
        assert args[0] == "POST"
        assert args[1].endswith("/sales/api/metric-drafts/d%201/confirm")
        assert kwargs["json"] == {"hash": "a" * 64}
        assert kwargs["timeout"] == (30.0, ontology_api._CONFIRM_TIMEOUT_S)
        assert state == {
            "draft": self.DRAFT,
            "answer": {
                "answer": "delivered_order_share: 0.8467.",
                "sql": "SELECT AVG(...)",
                "rows": rows,
                "row_count": 1,
                "truncated": False,
                "semantic_query": {"kind": "metric_query", "build": 6145},
                "error": None,
            },
        }

    def test_a_pending_draft_has_no_answer(self, hopsworks_client, mocker):
        pending = {**self.DRAFT, "state": "pending_confirmation", "build_id": None}
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, {"data": {"draft": pending, "answer": None}}),
        )

        assert ontology_api._draft("sales", "d1") == {"draft": pending, "answer": None}
        assert request.call_args.args[1].endswith("/sales/api/metric-drafts/d1")


class TestDocuments:
    DOCUMENTS = [
        {
            "id": "a" * 32,
            "path": "Resources/docs/wwi_handbook.md",
            "name": "wwi_handbook.md",
        },
        {"id": "b" * 32, "path": "Resources/docs/old/notes.md", "name": "notes.md"},
        {"id": "c" * 32, "path": "Resources/docs/new/notes.md", "name": "notes.md"},
    ]

    def _app(self, mocker, body):
        return mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, body),
        )

    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            ("a" * 32, "a" * 32),
            ("Resources/docs/wwi_handbook.md", "a" * 32),
            ("/Resources/docs/old/notes.md", "b" * 32),
            ("wwi_handbook.md", "a" * 32),
        ],
    )
    def test_a_document_is_named_by_its_id_path_or_file_name(
        self, hopsworks_client, mocker, name, expected
    ):
        self._app(mocker, {"data": self.DOCUMENTS, "count": 3})

        assert ontology_api._document("sales", name)["id"] == expected

    def test_a_file_name_two_documents_have_is_refused_with_their_paths(
        self, hopsworks_client, mocker
    ):
        self._app(mocker, {"data": self.DOCUMENTS, "count": 3})

        with pytest.raises(
            ValueError,
            match="2 documents of sales are named notes.md: name one by its path, "
            "Resources/docs/new/notes.md, Resources/docs/old/notes.md",
        ):
            ontology_api._document("sales", "notes.md")

    def test_an_unknown_document_names_the_listing(self, hopsworks_client, mocker):
        self._app(mocker, {"data": self.DOCUMENTS, "count": 3})

        with pytest.raises(ValueError, match="hops ontology documents list sales"):
            ontology_api._document("sales", "glossary.pdf")

    def test_items_are_filtered_by_kinds_states_and_document(
        self, hopsworks_client, mocker
    ):
        request = self._app(mocker, {"data": [], "count": 0})

        ontology_api._document_items(
            "sales", ("Term", "IS_A"), ("extracted",), "a" * 32
        )
        ontology_api._document_items("sales")

        first, second = request.call_args_list
        assert first.args[1].endswith("/sales/api/documents/items")
        assert first.kwargs["params"] == {
            "kind": "Term,IS_A",
            "state": "extracted",
            "document_id": "a" * 32,
        }
        assert second.kwargs["params"] is None

    def test_a_scan_a_kinds_change_and_a_decision_go_to_their_routes(
        self, hopsworks_client, mocker
    ):
        request = self._app(mocker, {"data": {"id": "a" * 32}})

        ontology_api._ask_scan("sales", "a" * 32)
        ontology_api._set_kinds("sales", "a" * 32, ["glossary"])
        ontology_api._set_kinds("sales", "a" * 32, None)
        ontology_api._decide_item("sales", "IS_A", "r 1", "reject")

        calls = [
            (c.args[0], c.args[1].split("/sales/", 1)[1], c.kwargs["json"])
            for c in request.call_args_list
        ]
        assert calls == [
            ("POST", f"api/documents/{'a' * 32}/scan", None),
            ("PUT", f"api/documents/{'a' * 32}/kinds", {"kinds": ["glossary"]}),
            ("PUT", f"api/documents/{'a' * 32}/kinds", {"kinds": None}),
            ("POST", "api/documents/items/IS_A/r%201/reject", None),
        ]

    @pytest.mark.parametrize(
        ("status", "detail", "expected"),
        [
            (
                409,
                "wwi_glossary.pdf has no page without text left to scan",
                "sales refused (HTTP 409): wwi_glossary.pdf has no page without text left to scan",
            ),
            (
                404,
                "Statement not found",
                "sales refused (HTTP 404): Statement not found",
            ),
            (
                403,
                "missing permission catalog:edit",
                "sales refused: your role in the project cannot do this. (missing permission catalog:edit)",
            ),
            (
                423,
                "The ontology is held by sales-documents",
                "sales refused (HTTP 423): The ontology is held by sales-documents",
            ),
        ],
    )
    def test_the_apps_refusal_is_given_in_its_own_words(self, status, detail, expected):
        refusal = ontology_api._documents_refusal(
            _error(status, {"detail": detail}), "sales"
        )

        assert refusal == expected

    def test_a_refused_proxy_token_keeps_hopsworks_own_error(self):
        minted = _error(
            403, url="https://h/hopsworks-api/api/project/119/apps/x/proxy-token"
        )

        assert ontology_api._documents_refusal(minted, "sales") is None


class TestMetrics:
    def test_a_terms_metrics_come_from_the_app(self, hopsworks_client, mocker):
        data = {"metrics": [{"id": "m1", "name": "order_count"}], "dimensions": []}
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, {"data": data}),
        )

        assert ontology_api._term_metrics("sales", "t/1") == data
        assert request.call_args.args[1].endswith("/sales/api/terms/t%2F1/metrics")

    def test_the_systems_metrics_come_from_its_semantic_project_found_by_root(
        self, mocker
    ):
        catalog = {
            "buildId": 6145,
            "stale": False,
            "tables": [
                {
                    "name": "orders",
                    "type": "dataset",
                    "fields": [
                        {"name": "status", "kind": "column", "datatype": "varchar"},
                        {
                            "name": "order_count",
                            "kind": "metric",
                            "datatype": "bigint",
                            "expr": "COUNT(*)",
                        },
                    ],
                }
            ],
        }
        metric = {
            "name": "orders.order_count",
            "table": "orders",
            "field": "order_count",
            "label": None,
            "description": None,
            "datatype": "bigint",
            "expr": "COUNT(*)",
            "tags": {},
            "group_by": [],
        }

        def project(name, root):
            found = Mock()
            found.name = name
            found.root_path = root
            found.catalog.return_value = catalog
            found.read_file.side_effect = SemanticLayerException(
                "models/generated.yml", status_code=404
            )
            return found

        served = project(
            "sales_ontology",
            "hdfs:///Projects/demo/Resources/ontology/sales/semantic/",
        )
        mocker.patch(
            "hopsworks_common.core.ontology_api.semantic_layer_api.SemanticLayerApi"
        ).return_value.get_projects.return_value = [
            project("other", "/Projects/demo/Resources/ontology/sales-eu/semantic"),
            served,
        ]

        assert ontology_api._metrics("sales") == {
            "project": "sales_ontology",
            "build": 6145,
            "metrics": [metric],
        }
        # The build and the metrics are read from one answer.
        served.catalog.assert_called_once_with()
        served.serving.assert_not_called()
        served.list_metrics.assert_not_called()
        with pytest.raises(RuntimeError, match="Resources/ontology/hr/semantic"):
            ontology_api._metrics("hr")

    def test_an_adopted_semantic_project_is_found_by_its_generated_header(self, mocker):
        def project(name, generated):
            found = Mock()
            found.name = name
            found.root_path = f"hdfs:///Projects/demo/Resources/semantic/{name}"
            if isinstance(generated, Exception):
                found.read_file.side_effect = generated
            else:
                found.read_file.return_value = Mock(content=generated)
            return found

        header = (
            "# Generated from the ontology of system {}. Each publication replaces\n"
        )
        missing = SemanticLayerException("models/generated.yml", status_code=404)
        unreadable = SemanticLayerException("models/generated.yml", status_code=403)
        projects = [
            project("orders_semantic", missing),
            project("stock_semantic", unreadable),
            project("sales_eu_semantic", header.format("sales-eu")),
            project("sales_semantic", header.format("sales")),
            project("sales_copy", header.format("sales")),
        ]
        mocker.patch(
            "hopsworks_common.core.ontology_api.semantic_layer_api.SemanticLayerApi"
        ).return_value.get_projects.return_value = projects

        assert ontology_api._semantic_project("sales") is projects[3]
        projects[4].read_file.assert_not_called()
        with pytest.raises(RuntimeError, match="nor one whose models/generated.yml"):
            ontology_api._semantic_project("sales-us")

    def test_a_failing_read_of_the_generated_file_is_not_taken_for_its_absence(
        self, mocker
    ):
        failing = Mock()
        failing.name = "orders_semantic"
        failing.format = "DBT"
        failing.root_path = "hdfs:///Projects/demo/Resources/semantic/orders_semantic"
        failing.read_file.side_effect = SemanticLayerException(
            "models/generated.yml", status_code=503
        )
        mocker.patch(
            "hopsworks_common.core.ontology_api.semantic_layer_api.SemanticLayerApi"
        ).return_value.get_projects.return_value = [failing]

        with pytest.raises(SemanticLayerException) as raised:
            ontology_api._metrics("sales")
        assert raised.value.status_code == 503


class TestTerms:
    def test_a_bulk_action_is_one_post_of_the_ids_with_a_longer_timeout(
        self, hopsworks_client, mocker
    ):
        result = {
            "done": ["t1"],
            "skipped": [
                {"id": "t2", "reason": "It stands for a table; compile makes it again."}
            ],
        }
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, {"data": result}),
        )

        assert ontology_api._bulk_terms("sales", "remove", ["t1", "t2"]) == result
        assert request.call_args.args[0] == "POST"
        assert request.call_args.args[1].endswith("/sales/api/terms/bulk")
        assert request.call_args.kwargs["json"] == {
            "action": "remove",
            "ids": ["t1", "t2"],
        }
        assert request.call_args.kwargs["timeout"] > 30


class TestDocumentFiles:
    def test_a_deletion_is_one_post_of_the_ids_and_what_goes_with_the_files(
        self, hopsworks_client, mocker
    ):
        answer = {
            "data": {
                "dry_run": True,
                "extracted": ["passages"],
                "files": [{"asked": "d1", "id": "d1", "deletes": True}],
                "counts": {"files": 1, "passages": 7},
            },
            "job": None,
        }
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, answer),
        )

        found = ontology_api._delete_documents(
            "sales", ["d1"], ("passages",), dry_run=True
        )

        assert found == answer
        assert request.call_args.args[0] == "POST"
        assert request.call_args.args[1].endswith("/sales/api/documents/delete")
        assert request.call_args.kwargs["json"] == {
            "ids": ["d1"],
            "extracted": ["passages"],
            "dry_run": True,
        }
        assert request.call_args.kwargs["timeout"] > 30

    def test_a_document_is_named_from_a_listing_the_caller_already_has(
        self, hopsworks_client, mocker
    ):
        request = mocker.patch("hopsworks_common.core.ontology_api.requests.request")
        listed = [{"id": "d1", "path": "Resources/docs/guide.md", "name": "guide.md"}]

        assert ontology_api._document("sales", "guide.md", listed) == listed[0]
        request.assert_not_called()


class TestCheckpoint:
    def test_names_the_served_checkpoint_and_where_each_member_reads_it(
        self, hopsworks_client, mocker
    ):
        served = {
            "published": True,
            "path": "/hopsfs/Users/meb10000/sales-ontology/relate/graph",
            "name": "sales-ontology",
            "checkpoint": "checkpoint-6f2c",
            "checkpoint_id": "6f2c",
            "generation": 12,
            "head_generation": 13,
            "published_at": "2026-11-30T09:45:00",
            "graph_model": 2,
            "nodes": {"Term": 4},
            "relationships": {},
            "project_copy": "/hopsfs/Resources/ontology/sales-ontology/graph",
        }
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, served),
        )

        graph = ontology_api._checkpoint("sales-ontology")

        assert request.call_args.args[1].endswith("/sales-ontology/api/graph")
        assert graph == {
            "checkpoint_id": "6f2c",
            "generation": 12,
            "head_generation": 13,
            "published_at": "2026-11-30T09:45:00",
            "graph_model": 2,
            "owner_path": "/hopsfs/Users/meb10000/sales-ontology/relate/graph/checkpoint-6f2c",
            "project_copy": "/hopsfs/Resources/ontology/sales-ontology/graph",
        }

    @pytest.mark.parametrize(
        "projection",
        [
            {
                "path": "/hopsfs/Users/meb10000/sales-ontology/relate.db",
                "published": False,
            },
            {
                "path": "/hopsfs/Users/meb10000/sales-ontology/relate.db",
                "published": True,
                "checkpoint": "checkpoint-20261128T000000000000Z-a",
            },
        ],
    )
    def test_a_system_of_the_earlier_layout_is_to_be_built_again(
        self, hopsworks_client, mocker, projection
    ):
        mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, projection),
        )

        with pytest.raises(RuntimeError, match="build it again"):
            ontology_api._checkpoint("sales-ontology")


class TestRestore:
    def test_history_lists_the_generations_the_app_answers(
        self, hopsworks_client, mocker
    ):
        generations = [{"checkpoint_id": "a" * 32, "generation": 3, "head": True}]
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, {"generations": generations}),
        )

        assert ontology_api._history("sales-ontology") == generations
        args = request.call_args.args
        assert args[0] == "GET"
        assert args[1].endswith("/sales-ontology/api/graph/history")

    @pytest.mark.parametrize(
        "given", ["a" * 32, f"checkpoint-{'a' * 32}", " " + "a" * 32]
    )
    def test_restore_posts_the_id_and_waits_for_the_publish(
        self, hopsworks_client, mocker, given
    ):
        restored = {"checkpoint_id": "c" * 32, "generation": 4}
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, restored),
        )

        assert ontology_api._restore("sales-ontology", given) == restored
        args, kwargs = request.call_args
        assert args[0] == "POST"
        assert args[1].endswith("/sales-ontology/api/graph/restore")
        assert kwargs["json"] == {"checkpoint_id": "a" * 32}
        assert kwargs["timeout"] == (30.0, ontology_api._RESTORE_TIMEOUT_S)
        assert kwargs["cookies"] == {"__Host-proxy_session": "minted"}

    @pytest.mark.parametrize(
        "given", ["../" + "a" * 29, "a" * 16 + "/" + "a" * 15, "A" * 32, "a" * 31, ""]
    )
    def test_restore_sends_nothing_for_what_is_not_a_checkpoint_id(
        self, hopsworks_client, mocker, given
    ):
        request = mocker.patch("hopsworks_common.core.ontology_api.requests.request")

        with pytest.raises(ValueError, match="not a checkpoint id"):
            ontology_api._restore("sales-ontology", given)
        request.assert_not_called()
        hopsworks_client._send_request.assert_not_called()

    @pytest.mark.parametrize(
        ("status", "body", "expected"),
        [
            (403, {"detail": "Missing permission"}, "only a Data owner"),
            (409, {"detail": "graph model 3"}, "sales refused: graph model 3"),
            (423, {"detail": "being updated"}, "sales refused: being updated"),
            (503, None, "start it with `hops app start sales`"),
        ],
    )
    def test_a_refusal_of_a_restore_says_what_it_means(self, status, body, expected):
        assert expected in ontology_api._restore_refusal(_error(status, body), "sales")

    def test_hopsworks_refusing_the_token_is_left_to_its_own_message(self):
        exc = _error(
            403, url="https://h/hopsworks-api/api/project/119/apps/sales/proxy-token"
        )

        assert ontology_api._restore_refusal(exc, "sales") is None


_MINTING = "https://h/hopsworks-api/api/project/119/apps/sales-ontology/proxy-token"
_LISTING = "https://h/hopsworks-api/api/project/119/dataset/Resources/ontology/sales-ontology/graph"


def _copies(*names):
    return {
        "count": len(names),
        "items": [
            {
                "attributes": {
                    "name": name,
                    "path": f"/Projects/demo project/Resources/ontology/sales-ontology/graph/{name}",
                }
            }
            for name in names
        ],
    }


def _manifest(name: str, **changed):
    """The publication manifest of the project copy `name`, as the fork writes it, with `changed` keys replaced."""
    own = name.removeprefix("checkpoint-")
    return {
        "manifest_version": 1,
        "store": "project-copy",
        "checkpoint_id": own,
        "generation": int(own.split("-")[0]),
        "parent_id": own.split("-")[-1],
        **changed,
    }


class TestProjectCopy:
    """`_checkpoint` for a member who cannot mint the proxy token, such as an Observer."""

    def _refused_token(self, hopsworks_client, listing, manifests=None):
        """Refuse the token with 403, answer the dataset listing with `listing`, or raise it, and a copy's manifest with `manifests[name]`: an exception is raised, bytes are the file, anything else is its JSON."""
        asked = []

        def send(method, path, *args, **kwargs):
            if path[-1] == "proxy-token":
                raise _error(403, url=_MINTING)
            if path[3] == "download":
                name = path[-1].split("/")[-2]
                asked.append(("manifest", name))
                found = (manifests or {}).get(name, _manifest(name))
                if isinstance(found, Exception):
                    raise found
                response = MagicMock()
                response.content = (
                    found if isinstance(found, bytes) else json.dumps(found).encode()
                )
                return response
            asked.append((method, path, args[0]["action"]))
            if isinstance(listing, Exception):
                raise listing
            return listing

        hopsworks_client._send_request.side_effect = send
        return asked

    def test_names_the_newest_copy_and_its_generation(self, hopsworks_client, mocker):
        asked = self._refused_token(
            hopsworks_client,
            _copies(
                "checkpoint-000000000011-5e1a",
                ".tmp-9f9f",
                "checkpoint-000000000012-6f2c",
            ),
        )
        app = mocker.patch("hopsworks_common.core.ontology_api.requests.request")

        graph = ontology_api._checkpoint("sales-ontology")

        app.assert_not_called()
        assert asked == [
            (
                "GET",
                ["project", 119, "dataset", "Resources/ontology/sales-ontology/graph"],
                "listing",
            ),
            ("manifest", "checkpoint-000000000012-6f2c"),
        ]
        download = hopsworks_client._send_request.call_args
        assert download.args[1][-1] == (
            "Resources/ontology/sales-ontology/graph/checkpoint-000000000012-6f2c/publication.json"
        )
        assert graph == {
            "checkpoint_id": "6f2c",
            "generation": 12,
            "head_generation": None,
            "published_at": None,
            "graph_model": None,
            "owner_path": None,
            "project_copy": "/hopsfs/Resources/ontology/sales-ontology/graph",
            "copy_path": "/hopsfs/Resources/ontology/sales-ontology/graph/checkpoint-000000000012-6f2c",
        }

    def _tokens_off(self, hopsworks_client, code=120012):
        """Refuse the token as a cluster that mints none does, and list one copy."""

        def send(method, path, *args, **kwargs):
            if path[-1] == "proxy-token":
                raise _error(
                    400,
                    {"errorCode": code, "errorMsg": "App proxy tokens are disabled"},
                    url=_MINTING,
                )
            if path[3] == "download":
                response = MagicMock()
                response.content = json.dumps(
                    _manifest(path[-1].split("/")[-2])
                ).encode()
                return response
            return _copies("checkpoint-000000000012-6f2c")

        hopsworks_client._send_request.side_effect = send

    def test_a_cluster_that_mints_no_token_reads_the_copy_too(self, hopsworks_client):
        self._tokens_off(hopsworks_client)

        graph = ontology_api._checkpoint("sales-ontology")

        assert graph["generation"] == 12
        assert graph["owner_path"] is None
        assert graph["copy_path"].endswith("/graph/checkpoint-000000000012-6f2c")

    def test_another_refusal_to_mint_is_not_taken_for_one(self, hopsworks_client):
        self._tokens_off(hopsworks_client, code=120011)

        with pytest.raises(RestAPIError):
            ontology_api._checkpoint("sales-ontology")

    def test_a_newer_copy_whose_manifest_does_not_match_its_name_is_passed_over(
        self, hopsworks_client
    ):
        newest = "checkpoint-000000000014-8a8a"
        asked = self._refused_token(
            hopsworks_client,
            _copies(
                "checkpoint-000000000011-5e1a",
                "checkpoint-000000000012-6f2c",
                "checkpoint-000000000013-7b7b",
                newest,
            ),
            {
                newest: _error(404, url=_LISTING),
                "checkpoint-000000000013-7b7b": b"{not json",
                "checkpoint-000000000012-6f2c": _manifest(
                    "checkpoint-000000000012-6f2c", parent_id="9d9d"
                ),
            },
        )

        graph = ontology_api._checkpoint("sales-ontology")

        assert [name for kind, name, *_ in asked if kind == "manifest"] == [
            newest,
            "checkpoint-000000000013-7b7b",
            "checkpoint-000000000012-6f2c",
            "checkpoint-000000000011-5e1a",
        ]
        assert (graph["checkpoint_id"], graph["generation"]) == ("5e1a", 11)
        assert graph["copy_path"].endswith("/checkpoint-000000000011-5e1a")

    def test_no_copy_whose_manifest_matches_its_name_is_no_copy(self, hopsworks_client):
        name = "checkpoint-000000000012-6f2c"
        self._refused_token(
            hopsworks_client,
            _copies(name),
            {name: _manifest(name, store="graph")},
        )

        with pytest.raises(RuntimeError, match="is of the store 'graph'"):
            ontology_api._checkpoint("sales-ontology")

    @pytest.mark.parametrize(
        ("changed", "why"),
        [
            ({"store": "graph"}, "of the store 'graph'"),
            ({"checkpoint_id": "000000000012-7b7b"}, "names the copy"),
            ({"generation": 11}, "has generation 11"),
            ({"parent_id": "7b7b"}, "copies '7b7b'"),
            ({"parent_id": "000000000012"}, "copies '000000000012'"),
            ({"parent_id": None}, "copies None"),
        ],
    )
    def test_a_manifest_matches_the_name_generation_and_parent_of_its_copy(
        self, changed, why
    ):
        name = "checkpoint-000000000012-p2-6f2c"
        assert ontology_api._copy_mismatch(name, 12, _manifest(name)) is None
        assert why in ontology_api._copy_mismatch(name, 12, _manifest(name, **changed))
        assert "not an object" in ontology_api._copy_mismatch(name, 12, [])

    @pytest.mark.parametrize(
        "listing",
        [
            _error(400, {"errorCode": 110018, "errorMsg": "Path not found"}, _LISTING),
            _copies(".tmp-9f9f"),
        ],
    )
    def test_a_project_without_a_copy_yet(self, hopsworks_client, listing):
        self._refused_token(hopsworks_client, listing)

        with pytest.raises(
            RuntimeError, match="no copy of the graph of sales-ontology"
        ):
            ontology_api._checkpoint("sales-ontology")

    def test_a_refused_listing_is_left_to_its_own_message(self, hopsworks_client):
        self._refused_token(hopsworks_client, _error(403, url=_LISTING))

        with pytest.raises(RestAPIError) as raised:
            ontology_api._checkpoint("sales-ontology")
        assert ontology_api._refusal(raised.value, "sales-ontology") is None

    def test_only_a_refused_token_falls_back(self, hopsworks_client, mocker):
        # A cluster with the app proxy off refuses the token with 400.
        hopsworks_client._send_request.side_effect = _error(400, url=_MINTING)
        with pytest.raises(RestAPIError):
            ontology_api._checkpoint("sales-ontology")

        # The app itself refusing is the app's answer, not the token's.
        hopsworks_client._send_request.side_effect = None
        mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(403, {"detail": "graph:read"}),
        )
        with pytest.raises(RestAPIError):
            ontology_api._checkpoint("sales-ontology")


class TestRefusal:
    def test_hopsworks_refusing_the_token_is_left_to_its_own_message(self):
        exc = _error(
            403, url="https://h/hopsworks-api/api/project/119/apps/sales/proxy-token"
        )

        assert ontology_api._refusal(exc, "sales") is None

    @pytest.mark.parametrize(
        ("status", "body", "expected"),
        [
            (
                403,
                {"detail": "chat:use"},
                "Observers and Feature store restricted members",
            ),
            (
                409,
                {"detail": "Semantic layer not compiled"},
                "cannot answer right now: Semantic layer not compiled",
            ),
            (503, None, "start it with `hops app start sales`"),
            (500, {"detail": "boom"}, "answered HTTP 500: boom"),
        ],
    )
    def test_the_app_refusing_says_what_to_do(self, status, body, expected):
        assert expected in ontology_api._refusal(_error(status, body), "sales")


class TestRequests:
    def test_a_token_is_minted_once_and_sent_as_the_proxy_cookie(
        self, hopsworks_client, mocker
    ):
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, {"items": []}),
        )

        assert ontology_api._get(
            "sales", "api/terms", {"query": "cust", "limit": None}
        ) == {"items": []}
        ontology_api._get("sales", "api/terms")

        hopsworks_client._send_request.assert_called_once_with(
            "POST",
            ["project", 119, "apps", "sales", "proxy-token"],
            timeout=ontology_api._MINT_TIMEOUT_S,
        )
        args, kwargs = request.call_args_list[0]
        assert args == (
            "GET",
            "https://hopsworks.example:443/hopsworks-api/pythonapp/demo%20project/sales/api/terms",
        )
        assert kwargs["params"] == {"query": "cust"}
        assert kwargs["cookies"] == {"__Host-proxy_session": "minted"}
        assert kwargs["verify"] == "/tmp/ca.pem"
        assert "auth" not in kwargs

    def test_a_token_near_its_expiry_is_minted_again(self, hopsworks_client, mocker):
        mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, {}),
        )
        hopsworks_client._send_request.return_value = {
            "token": "short",
            "expiresAt": int(time.time() * 1000) + 30_000,
        }

        ontology_api._get("sales", "api/terms")
        ontology_api._get("sales", "api/terms")

        assert hopsworks_client._send_request.call_count == 2

    def test_a_new_login_mints_its_own_token(self, hopsworks_client, mocker):
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, {}),
        )
        ontology_api._get("sales", "api/terms")
        other = Mock()
        other._project_id = hopsworks_client._project_id
        other._project_name = hopsworks_client._project_name
        other._base_url = hopsworks_client._base_url
        other._verify = hopsworks_client._verify
        other._send_request.return_value = {
            "token": "another user's",
            "expiresAt": int(time.time() * 1000) + 600_000,
        }
        mocker.patch(
            "hopsworks_common.core.ontology_api.client._get_instance",
            return_value=other,
        )

        ontology_api._get("sales", "api/terms")

        other._send_request.assert_called_once()
        assert request.call_args_list[1].kwargs["cookies"] == {
            "__Host-proxy_session": "another user's"
        }

    def test_a_refusal_raises_with_the_response(self, hopsworks_client, mocker):
        mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(409, {"detail": "busy"}),
        )

        with pytest.raises(RestAPIError) as raised:
            ontology_api._post(
                "sales", "api/question-entity-coverage", {"question": "q"}
            )
        assert raised.value.response.status_code == 409

    def test_ask_streams_the_events_of_one_turn(self, hopsworks_client, mocker):
        lines = [
            'data: {"type": "step", "label": "Intent"}',
            ": ping",
            'data: {"type": "result", "answer": {"response": "14"}}',
            "data: [DONE]",
        ]
        request = mocker.patch(
            "hopsworks_common.core.ontology_api.requests.request",
            return_value=_response(200, lines=lines),
        )

        events = list(
            ontology_api._ask("sales", "How many orders?", conversation_id="c-1")
        )

        assert [e["type"] for e in events] == ["step", "result"]
        kwargs = request.call_args.kwargs
        assert kwargs["json"] == {
            "question": "How many orders?",
            "conversation_id": "c-1",
        }
        assert kwargs["stream"] is True
        assert kwargs["headers"] == {"Accept": "text/event-stream"}
