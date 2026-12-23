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
"""The ontology tools of the MCP server, called directly with the app's calls mocked."""

from __future__ import annotations

import asyncio
from unittest import mock

import pytest
from hopsworks_common.core import ontology_api


pytest.importorskip("fastmcp")

from fastmcp.exceptions import ToolError  # noqa: E402
from hopsworks.mcp.tools.ontology import OntologyTools  # noqa: E402


@pytest.fixture
def tools():
    return OntologyTools(mock.MagicMock(name="FastMCP"))


def test_a_terms_metrics_come_from_the_app(tools, mocker):
    data = {"metrics": [{"id": "m1", "name": "order_count"}], "dimensions": []}
    term_metrics = mocker.patch.object(ontology_api, "_term_metrics", return_value=data)

    assert asyncio.run(tools.get_term_metrics("sales", "t1")) == data
    term_metrics.assert_called_once_with("sales", "t1")


def test_the_systems_metrics_come_from_its_semantic_project(tools, mocker):
    listed = {"project": "sales_ontology", "build": 6145, "metrics": []}
    mocker.patch.object(ontology_api, "_metrics", return_value=listed)

    assert asyncio.run(tools.list_system_metrics("sales")) == listed


def test_a_system_without_a_semantic_project_is_a_tool_error(tools, mocker):
    mocker.patch.object(
        ontology_api,
        "_metrics",
        side_effect=RuntimeError("the project has no semantic project rooted at ..."),
    )

    with pytest.raises(ToolError, match="sales: the project has no semantic project"):
        asyncio.run(tools.list_system_metrics("sales"))


def test_an_answer_carries_its_semantic_query_and_a_drafted_metric(tools, mocker):
    draft = {
        "id": "d1",
        "name": "delivered_order_share",
        "state": "pending_confirmation",
    }
    semantic = {"kind": "draft", "project": "sales_ontology", "draft": draft}
    mocker.patch.object(
        ontology_api,
        "_ask",
        return_value=iter(
            [
                {
                    "type": "result",
                    "answer": {
                        "response": "I drafted a metric.",
                        "semantic_query": semantic,
                        "draft": draft,
                    },
                }
            ]
        ),
    )

    answer = asyncio.run(tools.ask_question("sales", "What share was delivered?"))

    assert answer.semantic_query == semantic
    assert answer.draft == draft
    assert answer.rows == [] and answer.sql == ""


def test_readiness_names_the_ingested_sources(tools, mocker):
    mocker.patch.object(
        ontology_api,
        "_readiness",
        return_value=ontology_api._summarise(
            {"calculated": True},
            [{"schema": "feature_groups", "tables": 2}],
            {"data": [{"name": "demo_featurestore"}]},
        ),
    )

    verdict = asyncio.run(tools.check_readiness("sales"))

    assert verdict.ready is True
    assert verdict.sources_ingested is True
    assert verdict.sources == ["feature_groups"]


PASSAGE = {
    "number": 1,
    "passage_id": "p" * 32,
    "document_id": "d" * 32,
    "name": "wwi_handbook.md",
    "path": "Resources/wwi_documents/wwi_handbook.md",
    "quote": "An order line that waits for stock.",
    "link": "/p/119/settings/fb/path/Resources/wwi_documents?file=wwi_handbook.md",
}


def test_an_answer_from_the_documents_carries_its_cited_passages(tools, mocker):
    mocker.patch.object(
        ontology_api,
        "_ask",
        return_value=iter(
            [
                {
                    "type": "result",
                    "answer": {
                        "response": "A backorder is an order line that waits for stock [1].",
                        "semantic_query": {"kind": "document"},
                    },
                    "sources": {"passages": [PASSAGE]},
                }
            ]
        ),
    )

    answer = asyncio.run(tools.ask_question("sales", "What is a backorder?"))

    assert answer.passages == [PASSAGE]


def test_the_documents_and_their_statements_are_read_from_the_app(tools, mocker):
    documents = [{"id": "d" * 32, "path": PASSAGE["path"], "kinds": ["glossary"]}]
    items = [{"kind": "Term", "id": "t1", "name": "Backorder", "citations": []}]
    listed = mocker.patch.object(ontology_api, "_documents", return_value=documents)
    stated = mocker.patch.object(ontology_api, "_document_items", return_value=items)

    assert asyncio.run(tools.list_documents("sales")) == documents
    assert (
        asyncio.run(
            tools.list_document_items("sales", kinds=["Term"], document_id="d" * 32)
        )
        == items
    )
    listed.assert_called_once_with("sales")
    stated.assert_called_once_with("sales", ["Term"], (), "d" * 32)


def test_the_app_requests_hold_the_connection_a_switch_waits_for(tools, mocker):
    from hopsworks.mcp.utils import sdk

    held = []

    def recorded(*args):
        held.append(sdk.connection_lock.locked())
        return {"project": "sales_ontology", "build": 6145, "metrics": []}

    def asked(*args):
        # The request is sent on the first step, and the rest read its stream.
        held.append(sdk.connection_lock.locked())
        yield {"type": "step", "node": "plan"}
        held.append(sdk.connection_lock.locked())
        yield {"type": "result", "answer": {"response": "42 orders."}}

    mocker.patch.object(ontology_api, "_get", side_effect=recorded)
    mocker.patch.object(ontology_api, "_metrics", side_effect=recorded)
    mocker.patch.object(ontology_api, "_ask", side_effect=asked)

    asyncio.run(tools.search_terms("sales", "order"))
    asyncio.run(tools.list_system_metrics("sales"))
    answer = asyncio.run(tools.ask_question("sales", "How many orders?"))

    assert answer.answer == "42 orders."
    assert held == [True, True, True, False]
    assert not sdk.connection_lock.locked()
