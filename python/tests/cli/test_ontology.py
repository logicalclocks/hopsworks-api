"""`hops ontology`, and the reference code the `ontology` factory build copies (HWORKS-3744)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import re
import sqlite3
import sys
import textwrap
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest
import yaml
from click.testing import CliRunner
from hopsworks.cli.main import cli
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core import ontology_api


REF = (
    Path(ontology_api.__file__).resolve().parents[2]
    / "hopsworks/skills/data/hops-ontology/references/auto_ontology"
)

EVENTS = [
    {"type": "step", "label": "Intent", "thought": "a count of orders"},
    {"type": "sql", "sql": "SELECT COUNT(*) FROM sales_orders"},
    {
        "type": "result",
        "answer": {
            "response": "14 orders were placed in March 2025.",
            "sql_code": "SELECT COUNT(*) AS orders FROM sales_orders WHERE ...",
            "sql_response_from_db": [{"orders": 14}],
        },
    },
]


def _asked(events):
    calls = []

    def ask(app_name, question, conversation_id=None, evidence=None, timeout=900.0):
        calls.append((app_name, question, conversation_id, timeout))
        yield from events

    return ask, calls


def test_ask_prints_the_steps_the_answer_its_sql_and_its_rows(
    mock_project, monkeypatch
):
    ask, calls = _asked(EVENTS)
    monkeypatch.setattr(ontology_api, "_ask", ask)

    done = CliRunner().invoke(
        cli,
        [
            "ontology",
            "ask",
            "sales-ontology",
            "How many orders in March?",
            "--conversation-id",
            "c-1",
        ],
    )

    assert done.exit_code == 0, done.output
    assert calls == [("sales-ontology", "How many orders in March?", "c-1", 900.0)]
    assert "Intent: a count of orders" in done.output
    assert "14 orders were placed in March 2025." in done.output
    assert "SELECT COUNT(*) AS orders FROM sales_orders WHERE ..." in done.output
    assert ["14"] in [line.split() for line in done.output.splitlines()]


SEMANTIC_QUERY = {
    "kind": "metric_query",
    "project": "sales_ontology",
    "build": 6145,
    "saved_query": None,
    "request": {
        "metrics": ["total_line_amount"],
        "group_by": ["order__salesperson"],
        "where": [],
        "filters": [{"group_by": "order__status", "op": "=", "value": "Delivered"}],
        "having": [],
        "order_by": ["-total_line_amount"],
        "limit": 1,
        "time_range": {"start": "2025-01-01", "end": None},
        "apply_group_by": True,
    },
    "sql": 'SELECT ... FROM "ontmount__sales_mysql"."ontmount"."sales_order_lines"',
    "draft": None,
}


def test_ask_prints_the_semantic_query_its_sql_and_its_rows(mock_project, monkeypatch):
    rows = [{"order__salesperson": "Archer Lamble", "total_line_amount": 33722.0}]
    events = [
        {"type": "sql", "sql": SEMANTIC_QUERY["sql"], "semantic_query": SEMANTIC_QUERY},
        {
            "type": "result",
            "answer": {
                "response": "Archer Lamble brought in 33,722.",
                "sql_code": SEMANTIC_QUERY["sql"],
                "sql_response_from_db": [json.dumps(rows)],
                "semantic_query": SEMANTIC_QUERY,
            },
        },
    ]
    monkeypatch.setattr(ontology_api, "_ask", _asked(events)[0])

    done = CliRunner().invoke(cli, ["ontology", "ask", "sales-ontology", "Top?"])

    assert done.exit_code == 0, done.output
    lines = done.output.splitlines()
    start = lines.index("Semantic query (metric_query) on sales_ontology, build 6145:")
    assert lines[start + 1 : start + 7] == [
        "  metrics: total_line_amount",
        "  group by: order__salesperson",
        "  filters: order__status = Delivered",
        "  time range: 2025-01-01 to the end",
        "  order by: -total_line_amount",
        "  limit: 1",
    ]
    assert SEMANTIC_QUERY["sql"] in done.output
    assert "Archer Lamble" in done.output
    assert "Drafted metric" not in done.output


def test_ask_prints_a_drafted_metric_and_how_to_confirm_it(mock_project, monkeypatch):
    draft = {
        "id": "9da815ea",
        "name": "delivered_order_share",
        "label": "Delivered Order Share",
        "hash": "a" * 64,
        "words": "Delivered Order Share: the average of CASE WHEN status = 'Delivered' ...",
        "definition": "metrics:\n  - name: delivered_order_share\n    type: simple\n",
        "state": "pending_confirmation",
        "message": None,
        "build_id": None,
    }
    semantic = {**SEMANTIC_QUERY, "kind": "draft", "sql": None, "draft": draft}
    events = [
        {
            "type": "result",
            "answer": {
                "response": "No metric of the semantic project measures this. I drafted one.",
                "sql_code": "",
                "sql_response_from_db": None,
                "semantic_query": semantic,
                "draft": draft,
                "state": "pending_confirmation",
            },
        }
    ]
    monkeypatch.setattr(ontology_api, "_ask", _asked(events)[0])

    done = CliRunner().invoke(cli, ["ontology", "ask", "sales-ontology", "Share?"])

    assert done.exit_code == 0, done.output
    assert (
        "Drafted metric Delivered Order Share (delivered_order_share): pending_confirmation"
        in done.output
    )
    assert "    metrics:" in done.output
    assert "      - name: delivered_order_share" in done.output
    assert (
        f"hops ontology draft confirm sales-ontology 9da815ea --hash {'a' * 64}"
        in done.output
    )
    assert "\nSQL:" not in done.output


def test_ask_prints_where_the_answer_came_from(mock_project, monkeypatch):
    sources = {
        "question": "How many?",
        "ontology_generation": "checkpoint-20261129T094500Z-6f2c",
        "semantic_query": SEMANTIC_QUERY,
        "models": {"reasoning_llm": "gpt-5.4-mini", "embedding": None},
        "entity_resolutions": [
            {
                "mention": "I.B.M.",
                "term_id": "t1",
                "term": "Customer",
                "entity_id": "e1",
                "canonical_name": "IBM",
                "method": "normalised",
                "score": 1.0,
                "spellings": [
                    {
                        "database": "crm",
                        "schema_name": "public",
                        "table": "accounts",
                        "column": "name",
                        "values": ["IBM", "I.B.M."],
                    }
                ],
                "omitted": 2,
            },
            {
                "mention": "Ada",
                "term_id": "t2",
                "term": "Contact",
                "entity_id": "e2",
                "canonical_name": None,
                "method": "embedding",
                "score": 0.91,
                "spellings": [],
                "omitted": 0,
            },
        ],
        "entity_resolution_skipped": "the embedder did not answer",
        "started_at": "2026-11-29T10:00:00Z",
        "finished_at": "2026-11-29T10:00:14Z",
    }
    events = [{"type": "result", "answer": {"response": "14"}, "sources": sources}]
    monkeypatch.setattr(ontology_api, "_ask", _asked(events)[0])

    done = CliRunner().invoke(cli, ["ontology", "ask", "sales-ontology", "How many?"])

    assert done.exit_code == 0, done.output
    assert "Sources:" in done.output
    assert "ontology generation: checkpoint-20261129T094500Z-6f2c" in done.output
    assert (
        "semantic project sales_ontology, saved query None, build 6145" in done.output
    )
    assert "models: reasoning_llm gpt-5.4-mini" in done.output
    assert '"I.B.M." -> Customer "IBM" (normalised)' in done.output
    assert "  crm.public.accounts.name: 'IBM', 'I.B.M.'" in done.output
    assert "  and 2 more spelling(s)" in done.output
    assert '"Ada" -> Contact entity e2 (embedding)' in done.output
    assert "entity resolution skipped: the embedder did not answer" in done.output
    assert "from 2026-11-29T10:00:00Z to 2026-11-29T10:00:14Z" in done.output


def test_ask_in_json_mode_prints_only_the_answer(mock_project, monkeypatch):
    rows = [{"n": i} for i in range(ontology_api.MAX_ROWS + 1)]
    events = [
        {"type": "result", "answer": {"response": "many", "sql_response_from_db": rows}}
    ]
    monkeypatch.setattr(ontology_api, "_ask", _asked(events)[0])

    done = CliRunner().invoke(
        cli, ["ontology", "ask", "sales-ontology", "All?", "--json"]
    )

    assert done.exit_code == 0, done.output
    answer = json.loads(done.output)
    assert answer["truncated"] is True
    assert answer["row_count"] == ontology_api.MAX_ROWS + 1
    assert len(answer["rows"]) == ontology_api.MAX_ROWS


def test_ask_says_why_the_app_refused(mock_project, monkeypatch):
    response = mock.Mock(status_code=403, reason="Forbidden", content=b"{}")
    response.json.return_value = {"detail": "missing permission chat:use"}

    def refused(*args, **kwargs):
        raise RestAPIError(
            "https://h/hopsworks-api/pythonapp/demo/sales-ontology/api/chat/completions",
            response,
        )
        yield

    monkeypatch.setattr(ontology_api, "_ask", refused)

    done = CliRunner().invoke(cli, ["ontology", "ask", "sales-ontology", "q"])

    assert done.exit_code != 0
    assert "get no chat" in done.output
    assert "Metadata operation error" not in done.output


CITED = [
    {
        "number": 2,
        "passage_id": "p2",
        "document_id": "d2",
        "name": "wwi_returns_notice.pdf",
        "path": "Resources/wwi_documents/wwi_returns_notice.pdf",
        "folder": "Resources/wwi_documents",
        "page": 2,
        "heading": None,
        "sheet": None,
        "cell_range": None,
        "quote": "Goods may be returned within 30 days of delivery.",
        "distance": 0.08,
        "origin": "scan",
        "found_by": "meaning",
        "items": [],
        "project_id": 119,
        "link": "/p/119/settings/fb/path/Resources/wwi_documents?file=wwi_returns_notice.pdf&page=2",
    },
    {
        "number": 1,
        "passage_id": "p1",
        "document_id": "d1",
        "name": "wwi_handbook.md",
        "path": "Resources/wwi_documents/wwi_handbook.md",
        "folder": "Resources/wwi_documents",
        "page": None,
        "heading": "Wide World Importers sales handbook > 1. Glossary",
        "sheet": None,
        "cell_range": None,
        "quote": "An order line that waits for stock.",
        "distance": 0.12,
        "origin": "text",
        "found_by": "meaning",
        "items": [],
        "project_id": 119,
        "link": "/p/119/settings/fb/path/Resources/wwi_documents?file=wwi_handbook.md",
    },
    {
        "number": None,
        "passage_id": "p3",
        "document_id": "d3",
        "name": "wwi_codes.xlsx",
        "path": "Resources/wwi_documents/wwi_codes.xlsx",
        "folder": "Resources/wwi_documents",
        "page": None,
        "heading": None,
        "sheet": "Order status",
        "cell_range": "A1:D4",
        "quote": "| C | Cancelled | The order was cancelled or every line was returned. | no |",
        "distance": None,
        "origin": "text",
        "found_by": "statement",
        "items": [],
        "project_id": 119,
        "link": None,
    },
]


@pytest.fixture
def ui(monkeypatch):
    """File links answered as the cluster's UI addresses."""
    from hopsworks.cli.commands import ontology as ontology_cli

    monkeypatch.setattr(
        ontology_cli.util,
        "_get_hostname_replaced_url",
        lambda link: "https://hopsworks.example" + link,
    )


def test_ask_prints_a_document_answer_with_its_numbered_citations(
    mock_project, monkeypatch, ui
):
    semantic = {"kind": "document", "project": "sales_ontology", "build": 6145}
    events = [
        {
            "type": "result",
            "answer": {
                "response": "A backorder is an order line that waits for stock [1]. "
                "Goods may be returned within 30 days [2].",
                "semantic_query": semantic,
            },
            "sources": {"semantic_query": semantic, "passages": CITED},
        }
    ]
    monkeypatch.setattr(ontology_api, "_ask", _asked(events)[0])

    done = CliRunner().invoke(
        cli, ["ontology", "ask", "sales-ontology", "What is a backorder?"]
    )

    assert done.exit_code == 0, done.output
    lines = done.output.splitlines()
    start = lines.index("Citations:")
    assert lines[start - 2].endswith("within 30 days [2].")
    assert lines[start + 1 : start + 13] == [
        "  [1] wwi_handbook.md, Wide World Importers sales handbook > 1. Glossary",
        '      "An order line that waits for stock."',
        "      https://hopsworks.example/p/119/settings/fb/path/Resources/wwi_documents?file=wwi_handbook.md",
        "  [2] wwi_returns_notice.pdf, page 2, read from a scan",
        '      "Goods may be returned within 30 days of delivery."',
        "      https://hopsworks.example/p/119/settings/fb/path/Resources/wwi_documents?file=wwi_returns_notice.pdf&page=2",
        "",
        "Documents the query was planned with:",
        "  wwi_codes.xlsx, sheet Order status, cells A1:D4",
        '  "| C | Cancelled | The order was cancelled or every line was returned. | no |"',
        "",
        "Answered from the system's documents; no semantic query ran.",
    ]


def test_ask_prints_a_merged_answer_with_its_query_and_its_citations(
    mock_project, monkeypatch, ui
):
    semantic = {
        **SEMANTIC_QUERY,
        "with_documents": True,
        "document_items": [
            {
                "kind": "BusinessRule",
                "id": "r1",
                "name": "An order with status Cancelled is left out of revenue.",
                "state": "extracted",
            }
        ],
    }
    events = [
        {
            "type": "result",
            "answer": {
                "response": "Revenue of delivered orders was 107467.00. "
                "Cancelled orders are left out of revenue [1].",
                "sql_code": SEMANTIC_QUERY["sql"],
                "sql_response_from_db": [{"total_line_amount": 107467.0}],
                "semantic_query": semantic,
            },
            "sources": {"semantic_query": semantic, "passages": CITED[1:2]},
        }
    ]
    monkeypatch.setattr(ontology_api, "_ask", _asked(events)[0])

    done = CliRunner().invoke(cli, ["ontology", "ask", "sales-ontology", "Revenue?"])

    assert done.exit_code == 0, done.output
    assert "  [1] wwi_handbook.md, Wide World Importers sales handbook" in done.output
    assert (
        "  statements of documents: BusinessRule An order with status Cancelled is "
        "left out of revenue. (extracted)" in done.output
    )
    assert "  with documents: yes" in done.output
    assert "107467.0" in done.output
    assert "Documents the query was planned with:" not in done.output


def test_ask_without_passages_prints_no_citations(mock_project, monkeypatch):
    monkeypatch.setattr(ontology_api, "_ask", _asked(EVENTS)[0])

    done = CliRunner().invoke(cli, ["ontology", "ask", "sales-ontology", "How many?"])

    assert done.exit_code == 0, done.output
    assert "Citations:" not in done.output


def test_ask_in_json_mode_carries_the_passages_as_the_app_gives_them(
    mock_project, monkeypatch
):
    events = [
        {
            "type": "result",
            "answer": {"response": "[1] [2]"},
            "sources": {"passages": CITED},
        }
    ]
    monkeypatch.setattr(ontology_api, "_ask", _asked(events)[0])

    done = CliRunner().invoke(
        cli, ["ontology", "ask", "sales-ontology", "Backorder?", "--json"]
    )

    assert done.exit_code == 0, done.output
    answer = json.loads(done.output)
    assert answer["passages"] == CITED
    assert answer["sources"]["passages"] == CITED


DOCUMENTS = [
    {
        "id": "a" * 32,
        "path": "Resources/wwi_documents/wwi_returns_notice.pdf",
        "name": "wwi_returns_notice.pdf",
        "kinds": ["guide"],
        "kinds_set_by": None,
        "status": "read",
        "error": None,
        "format": "pdf",
        "pages": 2,
        "pages_with_text": 1,
        "pages_scanned": 0,
        "pages_skipped": 1,
        "pages_failed": 0,
        "passages": 1,
        "read_at": "2026-12-01T21:27:30Z",
        "scan_requested": True,
        "scan_requested_by": "meb10000",
        "scan_requested_at": "2026-12-01T21:40:00Z",
        "items": {"extracted": 0, "certified": 0, "rejected": 0},
    },
    {
        "id": "b" * 32,
        "path": "Resources/wwi_documents/wwi_codes.xlsx",
        "name": "wwi_codes.xlsx",
        "kinds": ["glossary", "guide"],
        "kinds_set_by": "meb10000",
        "status": "failed",
        "error": "the file is over 64 MB",
        "format": "xlsx",
        "pages": None,
        "pages_with_text": None,
        "pages_scanned": None,
        "pages_skipped": None,
        "pages_failed": None,
        "passages": None,
        "read_at": None,
        "scan_requested": False,
        "scan_requested_by": None,
        "scan_requested_at": None,
        "items": {"extracted": 8, "certified": 1},
    },
]


def test_documents_list_prints_each_documents_pages_passages_and_statements(
    mock_project, monkeypatch
):
    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)

    done = CliRunner().invoke(cli, ["ontology", "documents", "list", "sales-ontology"])

    assert done.exit_code == 0, done.output
    rows = [line.split() for line in done.output.splitlines()]
    assert [
        "Resources/wwi_documents/wwi_returns_notice.pdf",
        "guide",
        "read",
        "1",
        "0",
        "1",
        "0",
        "1",
        "0",
        "0",
        "0",
        "yes",
    ] in rows
    assert [
        "Resources/wwi_documents/wwi_codes.xlsx",
        "glossary,guide",
        "failed",
        "8",
        "1",
    ] in rows
    assert "wwi_codes.xlsx: the file is over 64 MB" in done.output
    assert "is read as glossary, guide, as meb10000 set it" in done.output


ITEMS = [
    {
        "kind": "Term",
        "id": "t1",
        "name": "Backorder",
        "text": "An order line that waits for stock.",
        "synonyms": ["restorder"],
        "languages": {"restorder": "sv"},
        "source": None,
        "target": None,
        "state": "extracted",
        "documents": ["d1"],
        "citations": [
            {
                "document_id": "d1",
                "path": "Resources/wwi_documents/wwi_handbook.md",
                "quote": "An order line that waits for stock.",
                "page": None,
                "heading": "Wide World Importers sales handbook > 1. Glossary",
                "sheet": None,
                "cell_range": None,
                "origin": "text",
                "link": "/p/119/x",
            }
        ],
    },
    {
        "kind": "RELATED_TO",
        "id": "r1",
        "name": "places",
        "text": "one to many",
        "synonyms": [],
        "languages": {},
        "source": {"kind": "Term", "id": "t2", "name": "Customer"},
        "target": {"kind": "Term", "id": "t3", "name": "Sales order"},
        "state": "certified",
        "documents": ["d2"],
        # As a member who may not read the passages gets it.
        "citations": [
            {
                "document_id": "d2",
                "path": "Resources/wwi_documents/wwi_glossary.pdf",
                "quote": None,
                "page": None,
                "link": "/p/119/y",
            },
            {"document_id": "d1", "path": "Resources/wwi_documents/wwi_handbook.md"},
        ],
    },
    {
        "kind": "addition",
        "id": "x1",
        "name": None,
        "text": "One row per sales order.",
        "synonyms": [],
        "source": None,
        "target": {"kind": "Table", "id": "tb1", "name": "sales_orders"},
        "state": "extracted",
        "citations": [],
    },
]


def test_documents_items_prints_each_statement_its_state_and_citation(
    mock_project, monkeypatch
):
    asked = []
    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(
        ontology_api,
        "_document_items",
        lambda app, kinds, states, document_id: (
            asked.append((app, kinds, states, document_id)) or ITEMS
        ),
    )

    done = CliRunner().invoke(
        cli,
        [
            "ontology",
            "documents",
            "items",
            "sales-ontology",
            "--kind",
            "Term",
            "--kind",
            "RELATED_TO",
            "--state",
            "extracted",
            "--document",
            "wwi_codes.xlsx",
        ],
    )

    assert done.exit_code == 0, done.output
    assert asked == [
        ("sales-ontology", ("Term", "RELATED_TO"), ("extracted",), "b" * 32)
    ]
    # The table pads every cell, the last one too.
    lines = [line.rstrip() for line in done.output.splitlines()]
    assert any(
        line.startswith("Term")
        and "Backorder: An order line that waits for stock. (synonyms: restorder (sv))"
        in line
        and line.endswith(
            "wwi_handbook.md, Wide World Importers sales handbook > 1. Glossary: "
            '"An order line that waits for stock."'
        )
        for line in lines
    ), done.output
    assert any(
        "Customer places Sales order (one to many)" in line
        and line.endswith("wwi_glossary.pdf (and 1 more)")
        for line in lines
    ), done.output
    assert "Table sales_orders: One row per sales order." in done.output


def test_documents_scan_asks_for_the_document_named_by_its_file_name(
    mock_project, monkeypatch
):
    asked = []
    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(
        ontology_api,
        "_ask_scan",
        lambda app, document_id: asked.append((app, document_id)) or DOCUMENTS[0],
    )

    done = CliRunner().invoke(
        cli,
        ["ontology", "documents", "scan", "sales-ontology", "wwi_returns_notice.pdf"],
    )

    assert done.exit_code == 0, done.output
    assert asked == [("sales-ontology", "a" * 32)]
    assert "the next run of sales-ontology-documents reads its pages" in done.output


def test_documents_scan_shows_the_apps_refusal_as_it_comes(mock_project, monkeypatch):
    response = mock.Mock(status_code=409, reason="Conflict", content=b"{}")
    response.json.return_value = {
        "detail": "wwi_returns_notice.pdf has no page without text left to scan"
    }

    def refused(app, document_id):
        raise RestAPIError(
            f"https://h/hopsworks-api/pythonapp/demo/{app}/api/documents/{document_id}/scan",
            response,
        )

    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(ontology_api, "_ask_scan", refused)

    done = CliRunner().invoke(
        cli, ["ontology", "documents", "scan", "sales-ontology", "a" * 32]
    )

    assert done.exit_code != 0
    assert (
        "sales-ontology refused (HTTP 409): wwi_returns_notice.pdf has no page "
        "without text left to scan" in done.output
    )
    assert "Metadata operation error" not in done.output


def test_documents_scan_of_an_unknown_document_says_how_to_list_them(
    mock_project, monkeypatch
):
    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)

    done = CliRunner().invoke(
        cli, ["ontology", "documents", "scan", "sales-ontology", "nothing.pdf"]
    )

    assert done.exit_code != 0
    assert "hops ontology documents list sales-ontology" in done.output


def _deletion(app, ids, extracted, dry_run, refused=()):
    """The app's answer to a deletion of `ids`: each deletes but those in `refused`."""
    extracted = list(extracted)
    paths = {d["id"]: d["path"] for d in DOCUMENTS}
    files = [
        {
            "asked": i,
            "id": i,
            "path": paths.get(i),
            "deletes": i not in refused,
            "reason": "The app may not read another member's home"
            if i in refused
            else None,
            "kept": None
            if i in refused
            else [p for p in ("passages", "statements") if p not in extracted],
            "passages": None,
        }
        for i in ids
    ]
    counts = {
        "files": len([f for f in files if f["deletes"]]),
        "passages": 7 if "passages" in extracted else 0,
        "removed": {"Term": 2, "ABOUT": 1} if "statements" in extracted else {},
        "statements": 3 if "statements" in extracted else 0,
        "certified": 1 if "statements" in extracted else 0,
        "shared": 0,
        "kept": 0,
    }
    return {
        "data": {
            "dry_run": dry_run,
            "extracted": extracted,
            "files": files,
            "counts": counts if dry_run else None,
        },
        "job": None
        if dry_run
        else {"name": f"{app}-documents", "started": True, "running": True},
    }


def test_documents_delete_says_what_goes_then_deletes_what_was_confirmed(
    mock_project, monkeypatch
):
    sent = []

    def delete(app, ids, extracted, dry_run):
        sent.append((list(ids), list(extracted), dry_run))
        return _deletion(app, ids, extracted, dry_run)

    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(ontology_api, "_delete_documents", delete)
    command = ["ontology", "documents", "delete", "sales-ontology"]
    notice = DOCUMENTS[0]

    kept = CliRunner().invoke(cli, [*command, notice["name"]], input="n\n")

    assert kept.exit_code != 0
    assert sent == [([notice["id"]], [], True)]
    assert (
        f"{notice['path']} (stays in the system: passages, statements)" in kept.output
    )
    assert "Delete 1 of the project's files? This cannot be undone." in kept.output

    sent.clear()
    done = CliRunner().invoke(
        cli, [*command, notice["path"], notice["id"], "--all", "--yes"]
    )

    assert done.exit_code == 0, done.output
    assert sent == [
        ([notice["id"]], ["passages", "statements"], True),
        ([notice["id"]], ["passages", "statements"], False),
    ]
    assert "7 passages leave the search index" in done.output
    assert "3 statements leave the ontology (ABOUT 1, Term 2)" in done.output
    assert "1 certified statement stays, without its source" in done.output
    assert "stays in the system" not in done.output
    assert (
        "1 file of sales-ontology is to be deleted: sales-ontology-documents "
        "started and deletes it" in done.output
    )


def test_documents_list_says_which_files_are_deleted_and_what_stays(
    mock_project, monkeypatch
):
    listed = [
        {**DOCUMENTS[0], "state": "deleting", "delete_requested_by": "meb10000"},
        {
            **DOCUMENTS[1],
            "state": "deleted",
            "status": None,
            "kept": ["statements"],
            "file_deleted_at": "2026-12-13T02:44:30Z",
        },
    ]
    monkeypatch.setattr(ontology_api, "_documents", lambda app: listed)

    done = CliRunner().invoke(cli, ["ontology", "documents", "list", "sales-ontology"])

    assert done.exit_code == 0, done.output
    rows: dict[str, list[str]] = {}
    for line in done.output.splitlines():
        if line.strip():
            # The table's row comes before the notes on the same document.
            rows.setdefault(line.split()[0], line.split())
    assert rows[DOCUMENTS[0]["path"]][2] == "deleting"
    assert rows[DOCUMENTS[1]["path"]][2] == "deleted"
    assert (
        f"{DOCUMENTS[0]['path']}: the next run of sales-ontology-documents deletes "
        "its file, as meb10000 asked" in done.output
    )
    assert (
        f"{DOCUMENTS[1]['path']}: its file is deleted; what stays of it: statements"
        in done.output
    )


def test_documents_delete_dry_run_deletes_nothing_and_takes_one_option(
    mock_project, monkeypatch
):
    sent = []

    def delete(app, ids, extracted, dry_run):
        sent.append((list(extracted), dry_run))
        return _deletion(app, ids, extracted, dry_run)

    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(ontology_api, "_delete_documents", delete)

    done = CliRunner().invoke(
        cli,
        [
            "ontology",
            "documents",
            "delete",
            "sales-ontology",
            DOCUMENTS[0]["id"],
            "--statements",
            "--dry-run",
        ],
    )

    assert done.exit_code == 0, done.output
    assert sent == [(["statements"], True)]
    assert "(stays in the system: passages)" in done.output
    assert "leave the search index" not in done.output
    assert "This cannot be undone" not in done.output


def test_documents_delete_leaves_a_refused_file_and_fails_when_none_deletes(
    mock_project, monkeypatch
):
    sent = []
    refused = {DOCUMENTS[0]["id"]}

    def delete(app, ids, extracted, dry_run):
        sent.append((list(ids), dry_run))
        return _deletion(app, ids, extracted, dry_run, refused)

    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(ontology_api, "_delete_documents", delete)
    command = ["ontology", "documents", "delete", "sales-ontology", "--yes"]

    done = CliRunner().invoke(cli, [*command, DOCUMENTS[0]["id"], DOCUMENTS[1]["id"]])

    assert done.exit_code == 0, done.output
    assert sent == [
        ([DOCUMENTS[0]["id"], DOCUMENTS[1]["id"]], True),
        ([DOCUMENTS[1]["id"]], False),
    ]
    assert (
        f"Not deleted: {DOCUMENTS[0]['path']}: The app may not read another "
        "member's home" in done.output
    )

    sent.clear()
    none = CliRunner().invoke(cli, [*command, DOCUMENTS[0]["id"]])

    assert none.exit_code != 0
    assert sent == [([DOCUMENTS[0]["id"]], True)]
    assert "no file of sales-ontology to delete" in none.output


def test_documents_delete_shows_the_apps_refusal_of_a_member_who_is_not_the_owner(
    mock_project, monkeypatch
):
    response = mock.Mock(status_code=403, reason="Forbidden", content=b"{}")
    response.json.return_value = {
        "detail": "Only meb10000 deletes files through the app"
    }

    def refused(app, ids, extracted, dry_run):
        raise RestAPIError(
            f"https://h/hopsworks-api/pythonapp/demo/{app}/api/documents/delete",
            response,
        )

    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(ontology_api, "_delete_documents", refused)

    done = CliRunner().invoke(
        cli,
        ["ontology", "documents", "delete", "sales-ontology", DOCUMENTS[0]["id"]],
    )

    assert done.exit_code != 0
    assert "Only meb10000 deletes files through the app" in done.output
    assert "Metadata operation error" not in done.output


def test_documents_kinds_sets_the_kinds_and_reset_gives_back_the_entrys(
    mock_project, monkeypatch
):
    sent = []
    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(
        ontology_api,
        "_set_kinds",
        lambda app, document_id, kinds: (
            sent.append((document_id, kinds))
            or {**DOCUMENTS[1], "kinds": kinds or ["glossary"]}
        ),
    )
    runner = CliRunner()

    named = runner.invoke(
        cli,
        ["ontology", "documents", "kinds", "sales-ontology", "wwi_codes.xlsx", "guide"],
    )
    reset = runner.invoke(
        cli,
        [
            "ontology",
            "documents",
            "kinds",
            "sales-ontology",
            "wwi_codes.xlsx",
            "--reset",
        ],
    )
    both = runner.invoke(
        cli,
        [
            "ontology",
            "documents",
            "kinds",
            "sales-ontology",
            "wwi_codes.xlsx",
            "guide",
            "--reset",
        ],
    )
    unknown = runner.invoke(
        cli,
        [
            "ontology",
            "documents",
            "kinds",
            "sales-ontology",
            "wwi_codes.xlsx",
            "manual",
        ],
    )

    assert named.exit_code == 0, named.output
    assert reset.exit_code == 0, reset.output
    assert sent == [("b" * 32, ["guide"]), ("b" * 32, None)]
    assert "is read as guide from the next run of sales-ontology-documents on" in (
        named.output
    )
    assert "as its documents entry says" in reset.output
    assert both.exit_code == 2 and "or --reset" in both.output
    assert unknown.exit_code == 2


def test_documents_kinds_reads_a_document_as_other_alone(mock_project, monkeypatch):
    sent = []
    monkeypatch.setattr(ontology_api, "_documents", lambda app: DOCUMENTS)
    monkeypatch.setattr(
        ontology_api,
        "_set_kinds",
        lambda app, document_id, kinds: (
            sent.append(kinds) or {**DOCUMENTS[0], "kinds": kinds}
        ),
    )
    runner = CliRunner()
    args = ["ontology", "documents", "kinds", "sales-ontology", "a" * 32]

    other = runner.invoke(cli, [*args, "other"])
    mixed = runner.invoke(cli, [*args, "other", "guide"])

    assert other.exit_code == 0, other.output
    assert "is read as other" in other.output
    assert mixed.exit_code == 2 and "other stands alone" in mixed.output
    assert sent == [["other"]]


@pytest.mark.parametrize(
    ("action", "said"), [("certify", "Certified"), ("remove", "Removed")]
)
def test_terms_certify_and_remove_change_many_terms_in_one_call(
    mock_project, monkeypatch, action, said
):
    asked = []
    reason = "It stands for a table; compile makes it again."
    monkeypatch.setattr(
        ontology_api,
        "_bulk_terms",
        lambda app, how, ids: (
            asked.append((app, how, ids))
            or {"done": ids[:2], "skipped": [{"id": ids[2], "reason": reason}]}
        ),
    )

    done = CliRunner().invoke(
        cli, ["ontology", "terms", action, "sales-ontology", "t1", "t2", "t3"]
    )

    assert done.exit_code == 0, done.output
    assert asked == [("sales-ontology", action, ["t1", "t2", "t3"])]
    assert f"{said} 2 of 3 Terms of sales-ontology" in done.output
    assert f"Skipped t3: {reason}" in done.output


def test_terms_refuses_more_than_the_app_takes_at_once(mock_project, monkeypatch):
    monkeypatch.setattr(ontology_api, "_bulk_terms", mock.Mock())
    ids = [f"t{i}" for i in range(ontology_api.TERMS_BULK_LIMIT + 1)]

    done = CliRunner().invoke(cli, ["ontology", "terms", "certify", "sales", *ids])
    none = CliRunner().invoke(cli, ["ontology", "terms", "remove", "sales"])

    assert done.exit_code == 2 and "at most 200 Terms at a time" in done.output
    assert none.exit_code == 2
    ontology_api._bulk_terms.assert_not_called()


@pytest.mark.parametrize("decision", ["certify", "reject"])
def test_documents_certify_and_reject_decide_the_statement_by_its_kind_and_id(
    mock_project, monkeypatch, decision
):
    decided = []
    state = {"certify": "certified", "reject": "rejected"}[decision]
    monkeypatch.setattr(
        ontology_api,
        "_decide_item",
        lambda app, kind, item_id, how: (
            decided.append((app, kind, item_id, how)) or {**ITEMS[1], "state": state}
        ),
    )

    done = CliRunner().invoke(
        cli, ["ontology", "documents", decision, "sales-ontology", "RELATED_TO", "r1"]
    )

    assert done.exit_code == 0, done.output
    assert decided == [("sales-ontology", "RELATED_TO", "r1", decision)]
    assert f"{state} RELATED_TO: Customer places Sales order (one to many)" in (
        done.output
    )


CHECKPOINT = {
    "checkpoint_id": "6f2c",
    "generation": 12,
    "head_generation": 12,
    "published_at": "2026-11-30T09:45:00",
    "graph_model": 2,
    "owner_path": "/hopsfs/Users/meb10000/sales-ontology/relate/graph/checkpoint-6f2c",
    "project_copy": "/hopsfs/Resources/ontology/sales-ontology/graph",
}


def test_checkpoint_prints_the_accepted_checkpoint_and_where_to_read_it(
    mock_project, monkeypatch
):
    asked = []
    monkeypatch.setattr(
        ontology_api, "_checkpoint", lambda app: asked.append(app) or CHECKPOINT
    )

    done = CliRunner().invoke(cli, ["ontology", "checkpoint", "sales-ontology"])

    assert done.exit_code == 0, done.output
    assert asked == ["sales-ontology"]
    assert "6f2c" in done.output
    assert CHECKPOINT["owner_path"] in done.output
    assert "/hopsfs/Resources/ontology/sales-ontology/graph/checkpoint-*" in done.output
    assert "installing" not in done.output


def test_checkpoint_says_when_the_app_is_behind_the_head(mock_project, monkeypatch):
    behind = {**CHECKPOINT, "head_generation": 13}
    monkeypatch.setattr(ontology_api, "_checkpoint", lambda app: behind)

    done = CliRunner().invoke(cli, ["ontology", "checkpoint", "sales-ontology"])

    assert done.exit_code == 0, done.output
    assert "installing generation 13" in done.output


def test_checkpoint_in_json_mode(mock_project, monkeypatch):
    monkeypatch.setattr(ontology_api, "_checkpoint", lambda app: CHECKPOINT)

    done = CliRunner().invoke(
        cli, ["ontology", "checkpoint", "sales-ontology", "--json"]
    )

    assert done.exit_code == 0, done.output
    assert json.loads(done.output) == CHECKPOINT


def test_checkpoint_for_an_observer_names_the_newest_project_copy(
    mock_project, monkeypatch
):
    copy = {
        **CHECKPOINT,
        "head_generation": None,
        "published_at": None,
        "graph_model": None,
        "owner_path": None,
        "copy_path": "/hopsfs/Resources/ontology/sales-ontology/graph/checkpoint-000000000012-6f2c",
    }
    monkeypatch.setattr(ontology_api, "_checkpoint", lambda app: copy)

    done = CliRunner().invoke(cli, ["ontology", "checkpoint", "sales-ontology"])

    assert done.exit_code == 0, done.output
    assert copy["copy_path"] in done.output
    rows = [line.split("  ")[0] for line in done.output.splitlines()]
    assert "owner reads" not in rows and "head generation" not in rows
    assert "the owner's path and the head generation are not available" in done.output
    assert "or the cluster has them switched off" in done.output


def test_checkpoint_of_a_system_of_the_earlier_layout(mock_project, monkeypatch):
    def earlier(app):
        raise RuntimeError(
            f"{app} was built before ...: delete the system and build it again"
        )

    monkeypatch.setattr(ontology_api, "_checkpoint", earlier)

    done = CliRunner().invoke(cli, ["ontology", "checkpoint", "sales-ontology"])

    assert done.exit_code != 0
    assert "build it again" in done.output


GENERATIONS = [
    {
        "checkpoint_id": "b" * 32,
        "generation": 13,
        "epoch": 1,
        "state": "accepted",
        "accepted_at": "2026-11-30T10:00:00",
        "origin": f"checkpoint {'a' * 32}, generation 11",
        "head": True,
    },
    {
        "checkpoint_id": "a" * 32,
        "generation": 11,
        "epoch": 0,
        "state": "retired",
        "accepted_at": "2026-11-29T09:00:00",
        "origin": None,
        "head": False,
    },
]


def test_history_lists_the_generations_a_restore_can_publish(mock_project, monkeypatch):
    asked = []
    monkeypatch.setattr(
        ontology_api, "_history", lambda app: asked.append(app) or GENERATIONS
    )

    done = CliRunner().invoke(cli, ["ontology", "history", "sales-ontology"])

    assert done.exit_code == 0, done.output
    assert asked == ["sales-ontology"]
    rows = [line.split() for line in done.output.splitlines()]
    assert rows[2][:5] == ["b" * 32, "13", "(head)", "accepted", "2026-11-30T10:00:00"]
    assert rows[3] == ["a" * 32, "11", "retired", "2026-11-29T09:00:00"]


def test_history_in_json_mode(mock_project, monkeypatch):
    monkeypatch.setattr(ontology_api, "_history", lambda app: GENERATIONS)

    done = CliRunner().invoke(cli, ["ontology", "history", "sales-ontology", "--json"])

    assert done.exit_code == 0, done.output
    assert json.loads(done.output) == GENERATIONS


def test_restore_publishes_the_generation_again(mock_project, monkeypatch):
    asked = []

    def restore(app, checkpoint_id):
        asked.append((app, checkpoint_id))
        return {
            "checkpoint_id": "c" * 32,
            "generation": 14,
            "epoch": 2,
            "restored_from": "a" * 32,
            "restored_generation": 11,
        }

    monkeypatch.setattr(ontology_api, "_restore", restore)

    done = CliRunner().invoke(
        cli, ["ontology", "restore", "sales-ontology", f"checkpoint-{'a' * 32}"]
    )

    assert done.exit_code == 0, done.output
    assert asked == [("sales-ontology", f"checkpoint-{'a' * 32}")]
    assert (
        f"Restored generation 11 of sales-ontology as generation 14, checkpoint {'c' * 32}"
        in done.output
    )


@pytest.mark.parametrize(
    ("status", "detail", "expected"),
    [
        (403, "Missing permission: checkpoint:restore", "only a Data owner"),
        (
            423,
            "The ontology is being updated by sales-ontology-compile: try again in 80 s",
            "refused: The ontology is being updated by sales-ontology-compile",
        ),
        (404, "the history of the graph store has no checkpoint", "has no checkpoint"),
    ],
)
def test_restore_says_why_the_app_refused(
    mock_project, monkeypatch, status, detail, expected
):
    response = mock.Mock(status_code=status, reason="refused", content=b"{}")
    response.json.return_value = {"detail": detail}

    def refused(app, checkpoint_id):
        raise RestAPIError(
            "https://h/hopsworks-api/pythonapp/demo/sales-ontology/api/graph/restore",
            response,
        )

    monkeypatch.setattr(ontology_api, "_restore", refused)

    done = CliRunner().invoke(cli, ["ontology", "restore", "sales-ontology", "a" * 32])

    assert done.exit_code != 0
    assert expected in done.output
    assert "Metadata operation error" not in done.output


def test_restore_refuses_what_is_not_a_checkpoint_id(mock_project):
    done = CliRunner().invoke(cli, ["ontology", "restore", "sales-ontology", "../x"])

    assert done.exit_code != 0
    assert "is not a checkpoint id" in done.output


def test_status_of_an_app_that_is_not_serving(mock_project):
    mock_project.get_app_api.return_value.get_app.return_value = SimpleNamespace(
        state="STOPPED", serving=False, app_url=None
    )

    done = CliRunner().invoke(cli, ["ontology", "status", "sales-ontology"])

    assert done.exit_code == 1
    assert "hops app start sales-ontology" in done.output


def test_status_of_a_ready_system(mock_project, monkeypatch):
    mock_project.get_app_api.return_value.get_app.return_value = SimpleNamespace(
        state="RUNNING",
        serving=True,
        app_url="https://h/hopsworks-api/pythonapp/demo/sales-ontology/",
    )
    monkeypatch.setattr(
        ontology_api,
        "_readiness",
        lambda app: ontology_api._summarise(
            {"calculated": True},
            [{"schema": "feature_groups", "tables": 3}],
            {"data": [{"name": "demo_featurestore"}]},
        ),
    )

    done = CliRunner().invoke(cli, ["ontology", "status", "sales-ontology", "--json"])

    assert done.exit_code == 0, done.output
    facts = json.loads(done.output)
    assert facts["ready"] is True
    assert facts["sources_ingested"] is True
    assert facts["sources"] == ["feature_groups"]


DRAFT = {
    "id": "d1",
    "name": "delivered_order_share",
    "label": "Delivered Order Share",
    "hash": "b" * 64,
    "words": "Delivered Order Share: the share of orders delivered.",
    "definition": "metrics:\n  - name: delivered_order_share\n",
    "state": "completed",
    "message": None,
    "build_id": 6145,
}


def test_draft_confirm_sends_the_hash_and_prints_the_answer(mock_project, monkeypatch):
    calls = []

    def confirm(app_name, draft_id, definition_hash, timeout):
        calls.append((app_name, draft_id, definition_hash, timeout))
        return {
            "draft": DRAFT,
            "answer": {
                "answer": "delivered_order_share: 0.8467.",
                "sql": "SELECT AVG(...)",
                "rows": [{"delivered_order_share": 0.8467}],
                "row_count": 1,
                "truncated": False,
                "semantic_query": {
                    **SEMANTIC_QUERY,
                    "request": {"metrics": ["delivered_order_share"]},
                },
                "error": None,
            },
        }

    monkeypatch.setattr(ontology_api, "_confirm_draft", confirm)

    done = CliRunner().invoke(
        cli,
        ["ontology", "draft", "confirm", "sales-ontology", "d1", "--hash", "b" * 64],
    )

    assert done.exit_code == 0, done.output
    assert calls == [
        ("sales-ontology", "d1", "b" * 64, ontology_api._CONFIRM_TIMEOUT_S)
    ]
    assert (
        "Drafted metric Delivered Order Share (delivered_order_share): completed"
        in done.output
    )
    assert "delivered_order_share: 0.8467." in done.output
    assert "  metrics: delivered_order_share" in done.output
    assert "SELECT AVG(...)" in done.output


def test_a_draft_the_semantic_layer_refuses_exits_1(mock_project, monkeypatch):
    failed = {**DRAFT, "state": "failed", "message": "EXPR: unknown column 'state'"}
    monkeypatch.setattr(
        ontology_api,
        "_confirm_draft",
        lambda *args: {"draft": failed, "answer": None},
    )

    done = CliRunner().invoke(
        cli,
        [
            "ontology",
            "draft",
            "confirm",
            "sales-ontology",
            "d1",
            "--hash",
            "b" * 64,
            "--json",
        ],
    )

    assert done.exit_code == 1
    assert json.loads(done.output) == {"draft": failed, "answer": None}


def test_draft_show_says_who_promotes_a_pinned_projects_build(
    mock_project, monkeypatch
):
    pending = {**DRAFT, "state": "pending_promotion"}
    monkeypatch.setattr(
        ontology_api, "_draft", lambda app, draft_id: {"draft": pending, "answer": None}
    )

    done = CliRunner().invoke(
        cli, ["ontology", "draft", "show", "sales-ontology", "d1"]
    )

    assert done.exit_code == 0, done.output
    assert "Build 6145 holds it" in done.output
    assert "a Data owner promotes" in done.output


def test_draft_show_says_why_the_app_refused(mock_project, monkeypatch):
    response = mock.Mock(status_code=404, reason="Not Found", content=b"{}")
    response.json.return_value = {"detail": "No drafted metric of yours by that id"}

    def refused(app, draft_id):
        raise RestAPIError(
            "https://h/hopsworks-api/pythonapp/demo/sales-ontology/api/metric-drafts/d1",
            response,
        )

    monkeypatch.setattr(ontology_api, "_draft", refused)

    done = CliRunner().invoke(
        cli, ["ontology", "draft", "show", "sales-ontology", "d1"]
    )

    assert done.exit_code != 0
    assert "No drafted metric of yours by that id" in done.output


def test_status_of_a_missing_app(mock_project):
    mock_project.get_app_api.return_value.get_app.return_value = None

    done = CliRunner().invoke(cli, ["ontology", "status", "nope"])

    assert done.exit_code != 0
    assert "no app nope" in done.output


# region Reference code


def test_the_launchers_are_the_contracts_guarded_calls():
    # The guard matters: the app's chat worker is a spawned process, which re-runs
    # app.py, and an unguarded app() there starts a second server.
    def code(path):
        return [
            line
            for line in path.read_text().splitlines()
            if line and not line.startswith("#")
        ]

    guard = 'if __name__ == "__main__":'
    assert code(REF / "app.py") == [
        "from auto_ontology.hopsworks.launch import app",
        guard,
        "    app()",
    ]
    jobs = ["ingest", "compile", "embed", "reset", "resolve", "documents", "translate"]
    assert sorted(path.stem for path in (REF / "jobs").glob("*.py")) == sorted(jobs)
    for job in jobs:
        assert code(REF / "jobs" / f"{job}.py") == [
            "from auto_ontology.hopsworks.launch import job",
            guard,
            f'    job("{job}")',
        ]


def test_the_vllm_configs_leave_the_served_name_to_hopsworks():
    llm = yaml.safe_load((REF / "vllm/llm.yaml").read_text())
    embed = yaml.safe_load((REF / "vllm/embed.yaml").read_text())

    assert llm["gpu-memory-utilization"] + embed["gpu-memory-utilization"] <= 0.95
    assert "moe-backend" not in llm
    assert embed["runner"] == "pooling"
    assert json.loads(embed["pooler-config"])["pooling_type"] == "MEAN"
    assert "served-model-name" not in llm and "served-model-name" not in embed


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def embedding_predictor(monkeypatch):
    """The CPU embedding deployment's predictor over a model that records its passes."""
    import numpy

    monkeypatch.delenv("EMBEDDING_QUERY_PREFIX", raising=False)
    monkeypatch.delenv("EMBEDDING_PASSAGE_PREFIX", raising=False)
    passes = []
    first_pass = {"gate": None}

    class _Model:
        def __init__(self, path, device):
            self.path = path

        def encode(self, texts, **kwargs):
            passes.append(list(texts))
            gate = first_pass.pop("gate", None)
            if gate is not None:
                gate.wait(30)
            return numpy.array(
                [
                    [float(len(text)), float(text.startswith("query: "))]
                    for text in texts
                ]
            )

    monkeypatch.setitem(
        sys.modules, "torch", SimpleNamespace(set_num_threads=lambda threads: None)
    )
    monkeypatch.setitem(
        sys.modules,
        "sentence_transformers",
        SimpleNamespace(SentenceTransformer=_Model),
    )
    module = _load("embedding_predictor", REF / "embedding_predictor.py")
    return module, passes, first_pass


def test_the_embedding_predictor_prefixes_each_text_and_keeps_the_request_order(
    embedding_predictor,
):
    module, passes, _ = embedding_predictor
    instances = [
        {"text": "Which customer ordered most?", "input_type": "query"},
        {"text": "orders", "input_type": "passage"},
        {"text": "Term: Order. One order of a customer.", "input_type": "passage"},
    ]

    answer = asyncio.run(module.Predict().predict(instances))

    expected = [
        "query: Which customer ordered most?",
        "passage: orders",
        "passage: Term: Order. One order of a customer.",
    ]
    assert answer == {
        "predictions": [
            [float(len(text)), float(text.startswith("query: "))] for text in expected
        ]
    }
    assert passes == [sorted(expected, key=len)]


def test_the_embedding_predictor_encodes_by_length_in_passes_of_32(embedding_predictor):
    module, passes, _ = embedding_predictor
    texts = [f"t{'x' * (i % 11)}{i}" for i in range(70)]

    answer = asyncio.run(
        module.Predict().predict(
            [{"text": text, "input_type": "passage"} for text in texts]
        )
    )

    assert [vector[0] for vector in answer["predictions"]] == [
        float(len("passage: " + text)) for text in texts
    ]
    assert [len(batch) for batch in passes] == [32, 32, 6]
    lengths = [len(text) for batch in passes for text in batch]
    assert lengths == sorted(lengths)


def test_the_embedding_predictor_bounds_a_pass_by_its_padded_size(embedding_predictor):
    module, passes, _ = embedding_predictor
    texts = ["x" * 400] * 9 + ["y" * 3000] + ["short"] * 3

    answer = asyncio.run(
        module.Predict().predict(
            [{"text": text, "input_type": "passage"} for text in texts]
        )
    )

    assert [vector[0] for vector in answer["predictions"]] == [
        float(len("passage: " + text)) for text in texts
    ]
    assert [[len(text) for text in batch] for batch in passes] == [
        [14, 14, 14, 409, 409],
        [409] * 5,
        [409] * 2,
        [3009],
    ]
    assert all(
        len(batch) * len(batch[-1]) <= module.PASS_BYTES
        for batch in passes
        if len(batch) > 1
    )


@pytest.mark.parametrize(
    "instances",
    [
        [{"text": "orders"}],
        [{"text": "orders", "input_type": "document"}],
        [{"text": "orders", "input_type": []}],
        [{"text": "orders", "input_type": {"kind": "query"}}],
        [{"text": 3, "input_type": "query"}],
        ["orders"],
        {"text": "orders", "input_type": "query"},
    ],
)
def test_the_embedding_predictor_refuses_a_malformed_request(
    embedding_predictor, instances
):
    module, passes, _ = embedding_predictor

    with pytest.raises(module.InvalidInput):
        asyncio.run(module.Predict().predict(instances))
    assert passes == []


def test_a_question_goes_before_the_next_pass_of_a_build(embedding_predictor):
    module, passes, first_pass = embedding_predictor
    gate = threading.Event()
    first_pass["gate"] = gate
    build = [{"text": f"passage {i:03d}", "input_type": "passage"} for i in range(96)]
    question = [{"text": "How many orders?", "input_type": "query"}]

    async def scenario():
        predictor = module.Predict()
        building = asyncio.create_task(predictor.predict(build))
        while not passes:
            await asyncio.sleep(0.01)
        asking = asyncio.create_task(predictor.predict(question))
        await asyncio.sleep(0.05)
        gate.set()
        return await asyncio.gather(building, asking)

    built, asked = asyncio.run(scenario())

    assert [len(batch) for batch in passes] == [32, 1, 32, 32]
    assert passes[1] == ["query: How many orders?"]
    assert len(built["predictions"]) == 96
    assert asked["predictions"] == [[float(len("query: How many orders?")), 1.0]]


def test_the_embedding_predictor_takes_another_models_prefixes_from_its_environment(
    embedding_predictor, monkeypatch
):
    _, passes, _ = embedding_predictor
    monkeypatch.setenv("EMBEDDING_QUERY_PREFIX", "Represent this question: ")
    monkeypatch.setenv("EMBEDDING_PASSAGE_PREFIX", "")
    module = _load("embedding_predictor_bge", REF / "embedding_predictor.py")

    asyncio.run(
        module.Predict().predict(
            [
                {"text": "Which orders?", "input_type": "query"},
                {"text": "orders", "input_type": "passage"},
            ]
        )
    )

    assert passes == [["orders", "Represent this question: Which orders?"]]


def test_the_embedding_predictor_counts_cores_where_there_is_no_cpu_affinity(
    embedding_predictor, monkeypatch
):
    module, _, _ = embedding_predictor
    monkeypatch.delattr(module.os, "sched_getaffinity", raising=False)
    monkeypatch.setattr(module.os, "cpu_count", lambda: 3)
    no_cgroup = mock.Mock(side_effect=OSError("no cgroup file"))
    monkeypatch.setattr(module, "open", no_cgroup, raising=False)

    assert module._cores() == 3


E5_BASE = ("intfloat/multilingual-e5-base", "d128750597153bb5987e10b1c3493a34e5a4502a")


@pytest.fixture
def model_source(monkeypatch):
    """The models phase's model_source, with huggingface.co answering unless a test says otherwise."""
    module = _load("model_source", REF / "model_source.py")
    reach = mock.Mock(return_value=SimpleNamespace(status_code=200))
    monkeypatch.setattr(module.requests, "get", reach)
    return module, reach


def _registry(*versions):
    mr = mock.Mock()
    mr.get_models.return_value = [
        SimpleNamespace(name="multilingual_e5_base", version=v, description=d)
        for v, d in versions
    ]
    return mr


def test_a_model_comes_from_the_registry_at_its_pinned_revision_first(model_source):
    module, reach = model_source
    mr = _registry((1, f"{E5_BASE[0]} at revision {E5_BASE[1]}"), (2, "saved by hand"))

    model, verified = module.model_for(
        mr, "multilingual_e5_base", repo=E5_BASE[0], revision=E5_BASE[1]
    )

    assert (model.version, verified) == (1, True)
    mr.get_models.assert_called_once_with("multilingual_e5_base")
    mr.hf_download.assert_not_called()
    reach.assert_not_called()


def test_without_the_pinned_revision_the_newest_version_by_hand_is_served_unverified(
    model_source,
):
    module, reach = model_source
    mr = _registry((1, ""), (3, None), (2, "copied from a laptop"))

    model, verified = module.model_for(
        mr, "multilingual_e5_base", repo=E5_BASE[0], revision=E5_BASE[1]
    )

    assert (model.version, verified) == (3, False)
    mr.hf_download.assert_not_called()
    reach.assert_not_called()


def test_a_model_missing_from_the_registry_is_imported_when_hugging_face_answers(
    model_source,
):
    module, reach = model_source
    mr = _registry()
    mr.hf_download.return_value = imported = SimpleNamespace(version=1)

    assert module.model_for(
        mr,
        "multilingual_e5_base",
        repo=E5_BASE[0],
        revision=E5_BASE[1],
        hf_token="hf_token",
    ) == (imported, True)
    mr.hf_download.assert_called_once_with(
        E5_BASE[0], hf_token="hf_token", revision=E5_BASE[1]
    )
    assert reach.call_args.args == (
        f"https://huggingface.co/api/models/{E5_BASE[0]}/revision/{E5_BASE[1]}",
    )
    assert reach.call_args.kwargs == {"timeout": module.REACH_SECONDS}


def test_an_air_gapped_cluster_is_told_to_put_the_model_into_the_registry(
    model_source,
):
    module, reach = model_source
    reach.side_effect = module.requests.ConnectionError("no route to host")
    mr = _registry()

    with pytest.raises(module.ModelUnavailable) as raised:
        module.model_for(
            mr, "multilingual_e5_base", repo=E5_BASE[0], revision=E5_BASE[1]
        )

    mr.hf_download.assert_not_called()
    message = str(raised.value)
    for expected in [
        f"{E5_BASE[0]} at revision {E5_BASE[1]} is not in this project's Model Registry",
        "cannot download it from Hugging Face (huggingface.co could not be reached: ConnectionError)",
        "save it as a Python model named multilingual_e5_base",
        "before the app can run",
        "Or choose another embedding model in the factory.",
    ]:
        assert expected in message


def test_a_silent_hugging_face_is_reported_as_a_timeout(model_source):
    module, reach = model_source
    reach.side_effect = module.requests.ConnectTimeout("timed out")

    with pytest.raises(module.ModelUnavailable) as raised:
        module.model_for(
            _registry(), "multilingual_e5_base", repo=E5_BASE[0], revision=E5_BASE[1]
        )

    assert "(huggingface.co did not answer within 10 s)" in str(raised.value)


def test_a_failed_import_counts_as_a_cluster_that_cannot_download(model_source):
    module, _ = model_source
    mr = _registry()
    mr.hf_download.side_effect = module.HuggingFaceImportException(
        "fetch_failed", "fetch_failed: connect timed out"
    )

    with pytest.raises(module.ModelUnavailable) as raised:
        module.model_for(
            mr,
            "NVIDIA_Nemotron_3_5_Lightning_30B_A3B_FP8",
            repo="RedHatAI/NVIDIA-Nemotron-3.5-Lightning-30B-A3B-FP8",
            revision="bff279eb543e15f7c0e3f922661e66a1b78ac2e0",
            role="LLM",
        )

    assert "(the import failed: fetch_failed: connect timed out)" in str(raised.value)
    assert str(raised.value).endswith("Or choose another LLM in the factory.")


def test_a_registry_model_is_served_at_its_version_and_never_imported(model_source):
    module, reach = model_source
    mr = _registry((1, ""), (2, ""))

    assert module.model_for(mr, "all_MiniLM_L6_v2", version=1)[0].version == 1
    assert module.model_for(mr, "all_MiniLM_L6_v2")[0].version == 2
    with pytest.raises(
        module.ModelUnavailable,
        match="^Version 3 of all_MiniLM_L6_v2 is not in this project's Model Registry",
    ):
        module.model_for(mr, "all_MiniLM_L6_v2", version=3)
    mr.hf_download.assert_not_called()
    reach.assert_not_called()


@pytest.mark.parametrize(
    ("registry_name", "deployment"),
    [
        ("all_MiniLM_L6_v2", "mrallminilml6v2embed"),
        ("e5_base", "mre5baseembed"),
        ("3D-retrieval", "mr3dretrievalembed"),
        ("x" * 40, "mr" + "x" * 24 + "embed"),
    ],
)
def test_a_registry_models_deployment_name_keeps_to_the_deployment_name_rules(
    model_source, registry_name, deployment
):
    module, _ = model_source

    assert module.deployment_name(registry_name) == deployment
    assert re.fullmatch(r"[a-z][a-z0-9]*", deployment)


def test_a_deployment_serving_another_model_or_version_is_not_reused(model_source):
    module, _ = model_source
    model = SimpleNamespace(name="foobar", version=2)

    def serving(name, version):
        return SimpleNamespace(
            name=module.deployment_name(name), model_name=name, model_version=version
        )

    assert module.deployment_name("foo_bar") == module.deployment_name("foobar")
    module.check_deployment(serving("foobar", 2), model)
    for other in [serving("foo_bar", 2), serving("foobar", 1)]:
        with pytest.raises(module.DeploymentConflict) as raised:
            module.check_deployment(other, model)
        assert str(raised.value).startswith(
            f"The deployment mrfoobarembed serves {other.model_name} version "
            f"{other.model_version}, not foobar version 2,"
        )


@pytest.mark.parametrize(
    ("served", "conflict"),
    [
        (("multilingual_e5_base", 3), False),
        (("multilingual_e5_base", 2), True),
        (("multilingual_e5_small", 3), True),
    ],
)
def test_the_cpu_deployment_block_stops_before_changing_a_deployment_of_another_model(
    model_source, monkeypatch, served, conflict
):
    import hopsworks

    module, _ = model_source
    monkeypatch.setitem(sys.modules, "model_source", module)
    monkeypatch.setattr(sys, "path", list(sys.path))
    project = mock.Mock()
    project.name = "p"
    project.get_model_registry.return_value = _registry(
        (3, f"{E5_BASE[0]} at revision {E5_BASE[1]}")
    )
    deployment = project.get_model_serving.return_value.get_deployment.return_value
    deployment.name = "e5baseembed"
    deployment.model_name, deployment.model_version = served
    deployment.env_vars = {}
    deployment.predict.return_value = {"predictions": [[0.0] * 768]}
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    code = _readme_python("### The CPU embedding deployment").replace(
        '"/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"',
        repr(str(REF)),
    )

    if conflict:
        with pytest.raises(
            module.DeploymentConflict, match="^The deployment e5baseembed"
        ):
            exec(compile(code, "README.md", "exec"), {})
        deployment.save.assert_not_called()
        project.get_dataset_api.return_value.upload.assert_not_called()
    else:
        exec(compile(code, "README.md", "exec"), {})
        deployment.save.assert_called_once_with(await_update=600)


def test_the_template_has_the_contracts_keys():
    template = yaml.safe_load((REF / "ontology.yaml.template").read_text())

    assert list(template) == [
        "schema_version",
        "name",
        "app",
        "feature_store",
        "embedding",
        "llm",
        "sources",
        "documents",
        "semantic_project",
        "jobs",
        "semantic_compilation",
        "pii_detection",
        "distinct_value_probing",
        "describe_tables",
        "entity_resolution_pii",
    ]
    assert template["schema_version"] == 2
    data_source, feature_groups = template["sources"]
    assert list(data_source) == ["data_source", "tables", "exclude"]
    assert list(feature_groups) == ["feature_groups"]
    [documents] = template["documents"]
    assert list(documents) == [
        "path",
        "kinds",
        "scan",
        "include",
        "exclude",
        "language",
    ]
    assert list(template["semantic_project"]) == ["name", "mode"]
    assert list(template["jobs"]) == ["ingest", "compile", "embed", "reset", "resolve"]


def test_the_skill_follows_a_branch_of_the_app_and_names_no_commit_of_it():
    followed = re.findall(r"ontology-app@(\S+)", (REF / "requirements.txt").read_text())
    assert len(followed) == 1
    # The app's branch of this release line: a commit here would have to move with every app commit.
    assert re.fullmatch(r"main|branch-\d+\.\d+", followed[0])
    skill = REF.parents[1]
    assert not [
        (path.name, commit)
        for path in skill.rglob("*")
        if path.is_file()
        and path.suffix in {".md", ".txt", ".yaml", ".template", ".py"}
        for commit in re.findall(r"ontology-app@([0-9a-f]{7,40})\b", path.read_text())
    ]


def test_the_env_phase_takes_the_images_app_by_its_branch_and_a_clone_at_a_commit():
    readme = (REF / "README.md").read_text()
    section = readme[readme.index("## env\n") : readme.index("## models\n")]

    assert (
        "The image ships its release line's app when `ref` is a branch name, any value other than `null` and a 40-character commit."
        in section
    )
    assert (
        "2. **The image's environment.** When it ships the app, `ENV=python-agent-pipeline` and `AO_COMMIT` is the `commit` the job printed: nothing is cloned or installed."
        in section
    )
    clone = section[section.index("3. **A clone.**") :]
    # The clone is made for one commit, which the check after the install compares.
    assert (
        'AO_COMMIT=$(git ls-remote https://github.com/logicalclocks/ontology-app "refs/heads/$AO_REF" | cut -f1)'
        in clone
    )
    assert (
        'sed "s|ontology-app@$AO_REF|ontology-app@$AO_COMMIT|" $REF/requirements.txt > requirements.txt'
        in clone
    )
    assert "A cluster without internet access cannot reach GitHub" in clone
    assert (
        "AO_REF=$(grep -o 'ontology-app@[^ ]*' $REF/requirements.txt | cut -d@ -f2)"
        in readme
    )


def test_app_commit_prints_the_installed_apps_version_and_commit(monkeypatch, capsys):
    spec = importlib.util.spec_from_file_location("app_commit", REF / "app_commit.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    installed = SimpleNamespace(
        version="1.3.0",
        read_text=lambda name: json.dumps(
            {
                "url": "https://github.com/logicalclocks/ontology-app",
                "vcs_info": {
                    "vcs": "git",
                    "commit_id": "f" * 40,
                    "requested_revision": "main",
                },
            }
        ),
    )
    monkeypatch.setattr(module.metadata, "distribution", lambda name: installed)
    assert module.installed() == {
        "version": "1.3.0",
        "commit": "f" * 40,
        "ref": "main",
    }

    wheel = SimpleNamespace(version="1.4.0", read_text=lambda name: None)
    monkeypatch.setattr(module.metadata, "distribution", lambda name: wheel)
    assert module.installed() == {"version": "1.4.0", "commit": None, "ref": None}

    def missing(name):
        raise module.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(module.metadata, "distribution", missing)
    assert module.installed() == {"version": None, "commit": None, "ref": None}


def test_app_commit_says_whether_the_chat_agent_can_be_imported(monkeypatch):
    spec = importlib.util.spec_from_file_location("app_commit", REF / "app_commit.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    asked = []

    def found(name):
        asked.append(name)
        return SimpleNamespace()

    monkeypatch.setattr(module.importlib, "import_module", found)
    assert module.agent() is True
    # What the launcher the app phase deploys imports first.
    assert asked == ["auto_ontology.agent.app"]
    assert "from auto_ontology.agent.app import" in (REF / "agent.py").read_text()

    def missing(name):
        raise ModuleNotFoundError(name)

    monkeypatch.setattr(module.importlib, "import_module", missing)
    assert module.agent() is False


def test_a_cloned_environment_is_checked_for_the_pinned_commit_and_the_agent():
    readme = (REF / "README.md").read_text()
    section = readme[readme.index("## env\n") : readme.index("## models\n")]
    clone = section[section.index("3. **A clone.**") :]

    assert (
        'its line must show `commit` equal to `$AO_COMMIT` and `"agent": true`' in clone
    )


def test_app_commit_prints_the_images_relate_version(monkeypatch, capsys):
    import runpy
    import subprocess
    from importlib import metadata

    def missing(name):
        raise metadata.PackageNotFoundError(name)

    monkeypatch.setattr(metadata, "distribution", missing)
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(stdout="Relate v1.5.0\nLicense: Apache-2.0\n"),
    )
    runpy.run_path(str(REF / "app_commit.py"), run_name="__main__")
    assert json.loads(capsys.readouterr().out) == {
        "version": None,
        "commit": None,
        "ref": None,
        # No ontology app is installed where the tests run.
        "agent": False,
        "relate": "1.5.0",
    }

    def no_relate(*a, **k):
        raise FileNotFoundError("relate")

    monkeypatch.setattr(subprocess, "run", no_relate)
    runpy.run_path(str(REF / "app_commit.py"), run_name="__main__")
    assert json.loads(capsys.readouterr().out)["relate"] is None


def test_the_templates_fast_llm_block_has_the_llm_blocks_shape():
    # The build uncomments it only when the fast LLM's mode differs from the LLM's.
    lines = (REF / "ontology.yaml.template").read_text().splitlines()
    start = lines.index(next(line for line in lines if line.startswith("# llm_fast:")))
    block = [lines[start][2:]]
    block += [line[2:] for line in lines[start + 1 :] if line.startswith("#   ")]
    llm_fast = yaml.safe_load("\n".join(block))["llm_fast"]
    llm = yaml.safe_load((REF / "ontology.yaml.template").read_text())["llm"]

    # Only the strong role names a vision model.
    assert list(llm_fast) == ["mode", "deployment", "model"]
    assert list(llm) == ["mode", "deployment", "model", "vision_model"]


def test_the_templates_ui_language_has_the_shape_the_app_reads():
    # The build uncomments both lines for a UI language other than en.
    text = (REF / "ontology.yaml.template").read_text()
    ui = next(line for line in text.splitlines() if line.startswith("# ui:"))
    job = next(line for line in text.splitlines() if line.startswith("  # translate:"))
    text = text.replace(ui, ui[2:]).replace(job, job.replace("  # ", "  ", 1))
    answers = {"requirements.ui_language": "fr", "slug": "sales"}
    rendered = yaml.safe_load(
        re.sub(r"<([^>]+)>", lambda m: answers.get(m.group(1), "x"), text)
    )

    assert rendered["ui"] == {"language": "fr"}
    assert rendered["jobs"] == {
        "ingest": "sales-ingest",
        "compile": "sales-compile",
        "embed": "sales-embed",
        "reset": "sales-reset",
        "resolve": "sales-resolve",
        "translate": "sales-translate",
    }


def _render_template(answers):
    """ontology.yaml as a build writes it: each `<...>` of the template replaced by its answer, `x` when the test gives none."""
    text = (REF / "ontology.yaml.template").read_text()
    return yaml.safe_load(
        re.sub(r"<([^>]+)>", lambda m: str(answers.get(m.group(1), "x")), text)
    )


def test_the_template_renders_the_embedding_model_on_cpu_by_default():
    rendered = _render_template(
        {
            "requirements.embedding_mode": "cpu",
            "the version the models phase found": 3,
            "the size the model answers": 768,
        }
    )

    # The keys the app's cpu mode refuses to start without; a prefix keeps the
    # space after its colon only when quoted.
    assert rendered["embedding"] == {
        "mode": "cpu",
        "model": "multilingual_e5_base",
        "model_version": 3,
        "query_prefix": "query: ",
        "passage_prefix": "passage: ",
        "deployment": None,
        "dimension": 768,
        "request": "v1-prefix",
    }


# The keys and values the app's loader takes in a documents entry and in
# llm.vision_model, at the pinned commit (auto_ontology/hopsworks/config.py,
# _documents_entries and _vision_model): anything else stops the app and every job.
APP_DOCUMENTS_KEYS = {
    "path",
    "kinds",
    "include",
    "exclude",
    "language",
    "scan",
    "role_addresses",
    "recursive",
}
APP_DOCUMENT_KINDS = {"glossary", "guide", "policy", "other", "auto"}


def _app_refuses(rendered):
    """Why the app's loader refuses the rendered `documents` and `llm.vision_model`, one line each."""
    found = []
    vision = rendered["llm"].get("vision_model")
    if vision is not None and not (isinstance(vision, str) and vision.strip()):
        found.append("llm.vision_model must name a model")
    for entry in rendered.get("documents") or []:
        if not isinstance(entry.get("path"), str) or not entry["path"].strip("/ "):
            found.append(f"{entry}: a path")
        found += [
            f"unknown key {key}" for key in sorted(set(entry) - APP_DOCUMENTS_KEYS)
        ]
        kinds = entry.get("kinds")
        if (
            not isinstance(kinds, list)
            or not kinds
            or not set(kinds) <= APP_DOCUMENT_KINDS
            or any(k in kinds and len(set(kinds)) > 1 for k in ("other", "auto"))
        ):
            found.append(f"kinds {kinds!r}")
        for key in ("scan", "recursive"):
            if not isinstance(entry.get(key, False), bool):
                found.append(f"{key} must be true or false")
        for key in ("include", "exclude", "role_addresses"):
            value = entry.get(key) or []
            if not isinstance(value, list) or not all(
                isinstance(v, str) and v.strip() for v in value
            ):
                found.append(f"{key} must be a list")
        language = entry.get("language")
        if language is not None and not (
            isinstance(language, str) and language.strip()
        ):
            found.append("language must be text")
    return found


def test_the_template_renders_documents_entries_the_app_reads():
    rendered = _render_template({"documents entry path": "Resources/handbooks"})

    assert rendered["documents"] == [
        {
            "path": "Resources/handbooks",
            "kinds": ["glossary", "guide"],
            "scan": False,
            "include": [],
            "exclude": [],
            "language": None,
        }
    ]
    assert rendered["llm"]["vision_model"] is None
    assert _app_refuses(rendered) == []
    # As the README fills an entry in from its answers.
    rendered["documents"] = [
        {
            "path": "Resources/handbooks",
            "kinds": ["guide"],
            "scan": True,
            "include": ["*.pdf", "*.docx"],
            "language": "sv",
        },
        {"path": "Resources/codes.xlsx", "kinds": ["glossary"], "scan": False},
    ]
    rendered["llm"]["vision_model"] = "openai/gpt-5.4"
    assert _app_refuses(rendered) == []
    rendered["documents"][1]["kinds"] = ["glossary", "manual"]
    assert _app_refuses(rendered) == ["kinds ['glossary', 'manual']"]
    # The files field's items: a directory not read below it, and a file only indexed.
    rendered["documents"] = [
        {"path": "Resources/wwi_documents/notices", "kinds": ["other"]},
        {
            "path": "Resources/wwi_documents",
            "kinds": ["glossary", "guide"],
            "recursive": False,
            "include": ["*.pdf"],
            "scan": True,
            "language": "en",
        },
    ]
    assert _app_refuses(rendered) == []
    rendered["documents"][0]["kinds"] = ["other", "guide"]
    rendered["documents"][1]["dir"] = True
    assert _app_refuses(rendered) == ["kinds ['other', 'guide']", "unknown key dir"]
    # An item the member left without a kind, which the app classifies on its first run.
    rendered["documents"] = [
        {"path": "Resources/wwi_documents/wwi_handbook.md", "kinds": ["auto"]}
    ]
    assert _app_refuses(rendered) == []
    rendered["documents"][0]["kinds"] = ["auto", "guide"]
    assert _app_refuses(rendered) == ["kinds ['auto', 'guide']"]


def test_the_templates_adopted_semantic_project_has_the_shape_the_app_reads():
    # The app takes root and adopted: true together, with the project's name (config._semantic_project).
    lines = (REF / "ontology.yaml.template").read_text().splitlines()
    start = lines.index("semantic_project:")
    block = [lines[start]]
    for line in lines[start + 1 :]:
        if not line.startswith(("  ", "  # ")):
            break
        block.append(line.replace("  # ", "  ", 1))
    adopted = yaml.safe_load(
        re.sub(r"<([^>]+)>", "x", "\n".join(block).replace("  mode:", "  # mode:"))
    )["semantic_project"]

    assert adopted == {"name": "x", "root": "x", "adopted": True}


def test_the_readme_builds_the_documents_after_ingest_and_before_compile():
    readme = (REF / "README.md").read_text()
    phases = re.findall(r"^## (\w+)$", readme, re.M)

    assert phases[: phases.index("verify") + 1] == [
        "reqs",
        "env",
        "models",
        "app",
        "sources",
        "documents",
        "compile",
        "verify",
    ]
    section = readme[readme.index("## documents") : readme.index("## compile")]
    assert "set the phase `skipped`" in section.split("\n\n")[1]


def _readme_python(after: str) -> str:
    """The first Python block of the README after the text `after`, out of its list item's indent."""
    readme = (REF / "README.md").read_text()
    rest = readme[readme.index(after) :]
    start = rest.index("```python\n") + len("```python\n")
    return textwrap.dedent(rest[start : rest.index("```\n", start)].rstrip(" "))


def test_the_env_phase_runs_in_python_agent_pipeline_and_clones_it():
    readme = (REF / "README.md").read_text()
    section = readme[readme.index("## env\n") : readme.index("## models\n")]
    blocks = re.findall(r"```python\n(.*?)```", section, re.S)

    assert 'config["environmentName"] = "python-agent-pipeline"' in blocks[0]
    assert 'base_environment_name="python-agent-pipeline"' in blocks[1]
    assert not any("python-feature-pipeline" in block for block in blocks)
    assert "`ENV=python-agent-pipeline`" in section
    assert "never `python-agent-pipeline` or `python-feature-pipeline`" in section


def test_the_env_phase_decides_from_app_commit_not_the_library_list():
    # The environment's library list can lag a pushed image, so it decides nothing.
    readme = (REF / "README.md").read_text()
    section = readme[readme.index("## env\n") : readme.index("## models\n")]
    step = section[
        section.index("1. **What the image ships.**") : section.index("2. **")
    ]

    assert step.startswith(
        "1. **What the image ships.** Run `$REF/app_commit.py` as a Python job in `python-agent-pipeline`, every time:"
    )
    assert [
        line.strip() for line in section.splitlines() if "env libraries" in line
    ] == [
        "Decide from this job, not from `hops env libraries python-agent-pipeline`: that list is what the platform recorded for the environment, and it can lag an image pushed after it."
    ]
    assert "(step 1's `relate`, the image's `relate --version`)" in section


def test_moving_a_system_moves_its_app_and_its_own_jobs_only(monkeypatch):
    import hopsworks

    saved = {}
    jobs = {}
    for name in [
        "sales",
        "sales-ingest",
        "sales-compile",
        "sales-eu",
        "sales-eu-ingest",
    ]:
        job = mock.Mock(config={"environmentName": "python-feature-pipeline"})
        job.name = name
        job.save.side_effect = lambda job=job: saved.setdefault(
            job.name, job.config["environmentName"]
        )
        jobs[name] = job
    project = mock.Mock()
    project.get_job_api.return_value.get_jobs.return_value = list(jobs.values())
    project.get_job_api.return_value.get_job.side_effect = jobs.get
    app = project.get_app_api.return_value.get_app.return_value
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    code = _readme_python("### Moving a built system").replace(
        '"<slug>", "<ENV>"', '"sales", "python-agent-pipeline"'
    )

    exec(compile(code, "README.md", "exec"), {})

    assert saved == {
        "sales": "python-agent-pipeline",
        "sales-ingest": "python-agent-pipeline",
        "sales-compile": "python-agent-pipeline",
    }
    app.stop.assert_called_once_with()
    app.run.assert_called_once_with(await_serving=True)


def test_moving_a_system_translates_the_new_apps_text_before_it_starts(
    monkeypatch, tmp_path, capsys
):
    import hopsworks

    monkeypatch.chdir(tmp_path)
    (tmp_path / "err").write_text(
        "Traceback ...\nTimeoutError: the LLM did not answer\n"
    )
    order = []
    jobs = {}
    for name in ["sales", "sales-ingest", "sales-translate"]:
        job = mock.Mock(config={"environmentName": "ontology-1111aaaa"})
        job.name = name
        job.save.side_effect = lambda job=job: order.append(
            ("save", job.name, job.config["environmentName"])
        )
        jobs[name] = job
    outcome = {"status": "SUCCEEDED"}
    jobs["sales-translate"].run.side_effect = lambda **kwargs: (
        order.append("translate")
        or SimpleNamespace(
            final_status=outcome["status"],
            download_logs=lambda: (None, str(tmp_path / "err")),
        )
    )
    project = mock.Mock()
    project.get_job_api.return_value.get_job.side_effect = jobs.get
    app = project.get_app_api.return_value.get_app.return_value
    app.run.side_effect = lambda **kwargs: order.append("start")
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    code = _readme_python("### Moving a built system").replace(
        '"<slug>", "<ENV>"', '"sales", "ontology-2222bbbb"'
    )

    (tmp_path / "ontology.yaml").write_text("name: sales\nui: {language: it}\n")
    exec(compile(code, "README.md", "exec"), {})

    assert order == [
        ("save", "sales", "ontology-2222bbbb"),
        ("save", "sales-ingest", "ontology-2222bbbb"),
        ("save", "sales-translate", "ontology-2222bbbb"),
        "translate",
        "start",
    ]
    jobs["sales-translate"].run.assert_called_once_with(await_termination=True)

    # A failed translation is printed with its log, and the app starts anyway.
    order.clear()
    capsys.readouterr()
    outcome["status"] = "FAILED"
    exec(compile(code, "README.md", "exec"), {})

    assert order[-2:] == ["translate", "start"]
    assert "TimeoutError: the LLM did not answer" in capsys.readouterr().out

    # In English the job is moved but not run.
    order.clear()
    (tmp_path / "ontology.yaml").write_text("name: sales\n")
    exec(compile(code, "README.md", "exec"), {})

    assert "translate" not in order
    assert order[-1] == "start"


def test_the_app_phase_creates_the_app_and_starts_it_after_its_translation(
    monkeypatch,
):
    import hopsworks

    readme = (REF / "README.md").read_text()
    section = readme[readme.index("## app\n") : readme.index("## sources\n")]
    steps = [
        section.index("1. **Deploy the chat agent.**"),
        section.index("2. **Create it.**"),
        section.index("3. **Its language.**"),
        section.index("4. **Start it.**"),
        section.index("5. **The agent's chat app.**"),
    ]
    assert steps == sorted(steps)
    assert "[The UI language](#the-ui-language)" in section[steps[2] : steps[3]]
    project = mock.Mock()
    apps = project.get_app_api.return_value
    apps.get_app.return_value = None
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)

    exec(compile(_readme_python("2. **Create it.**"), "README.md", "exec"), {})

    # Created only: the translation runs before the app's first start.
    apps.create_app.assert_called_once()
    apps.create_app.return_value.run.assert_not_called()

    apps.get_app.return_value = mock.Mock()
    start = _readme_python("4. **Start it.**").replace('"<slug>"', '"sales"')
    exec(compile(start, "README.md", "exec"), {})

    apps.get_app.assert_called_with("sales")
    apps.get_app.return_value.run.assert_called_once_with(await_serving=True)


@pytest.fixture
def agent_deployment(monkeypatch, tmp_path):
    """The app phase's agent_deployment, importable as the README's blocks import it, run in a system directory with `system.yaml`."""
    module = _load("agent_deployment", REF / "agent_deployment.py")
    monkeypatch.setitem(sys.modules, "agent_deployment", module)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.chdir(tmp_path)
    (tmp_path / "system.yaml").write_text("serving:\n  deployments: []\n")
    return module


def _readme_agent_block(after: str) -> str:
    return (
        _readme_python(after)
        .replace('"<slug>"', '"sales-ontology"')
        .replace('"<ENV>"', '"python-agent-pipeline"')
        .replace(
            '"/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"',
            repr(str(REF)),
        )
    )


@pytest.mark.parametrize(
    ("slug", "name"),
    [
        ("sales", "salesagent"),
        ("salesus", "salesusagent"),
        ("sales-us", "salesusagent5"),
        ("sales-ontology", "salesontologyagent5"),
        ("my-sales-eu", "mysaleseuagent2x8"),
        ("a--b-", "abagent1x2x4"),
        ("xagent-5", "xagent5agent6"),
    ],
)
def test_the_agents_name_keeps_to_the_deployment_name_rules(
    agent_deployment, slug, name
):
    assert agent_deployment.agent_name(slug) == name
    assert re.fullmatch(r"[a-z][a-z0-9]*", name)


def test_no_two_slugs_get_one_agent_name(agent_deployment):
    import itertools

    # Every slug of up to six characters over two letters, the separator `x`, a
    # digit and the dash, and slugs that hold `agent` and digits themselves.
    slugs = {
        first + "".join(rest)
        for length in range(6)
        for first in "agx"
        for rest in itertools.product("agx1-", repeat=length)
    }
    slugs |= {"xagent-5", "xagent5agent6", "agent", "agent-1", "agent1", "a-gent"}
    # And slugs on both sides of the length where the name takes a digest.
    slugs |= {"-".join(["ab"] * n) for n in range(8, 20)}
    slugs |= {"a" * n for n in range(36, 50)}
    names = {agent_deployment.agent_name(slug) for slug in slugs}

    assert len(names) == len(slugs)
    assert all(len(name) <= agent_deployment.MAX_NAME for name in names)


def test_a_long_slugs_agent_name_fits_kubernetes(agent_deployment):
    import hashlib

    slug = "-".join(["ab"] * 15)
    name = agent_deployment.agent_name(slug)

    assert len(slug) == 44
    assert len(name) <= 63 and len(name) <= agent_deployment.MAX_NAME == 46
    assert re.fullmatch(r"[a-z][a-z0-9]*", name)
    # A readable prefix, then `agent` and the start of the slug's digest.
    digest = hashlib.sha256(slug.encode()).hexdigest()[:12]
    assert name == "ab" * 14 + "a" + "agent" + digest
    # A name that fits keeps its form up to the limit, and gives way one past it.
    assert agent_deployment.agent_name("a" * 41) == "a" * 41 + "agent"
    assert agent_deployment.agent_name("a" * 42).endswith(
        "agent" + hashlib.sha256(b"a" * 42).hexdigest()[:12]
    )
    # Two long slugs that share their first letters get different names.
    first, second = ("x" * 40 + "-a", "x" * 40 + "-b")
    assert agent_deployment.agent_name(first)[:34] == "x" * 29 + "agent"
    assert agent_deployment.agent_name(first) != agent_deployment.agent_name(second)


def test_a_recorded_agent_name_is_kept(agent_deployment):
    recorded = {
        "serving": {
            "deployments": [
                {"deployment": "nemotronllm", "role": "llm"},
                {
                    "deployment": "salesontologyagent",
                    "role": "agent",
                    "chat_app": "salesontologyagent_chat",
                },
            ]
        }
    }

    assert agent_deployment.name_for("sales-ontology", recorded) == "salesontologyagent"
    for unrecorded in [None, {}, {"serving": {"deployments": []}}]:
        assert (
            agent_deployment.name_for("sales-ontology", unrecorded)
            == "salesontologyagent5"
        )
    # A recorded name is used as it is, however long.
    slug = "-".join(["ab"] * 15)
    long_name = "ab" * 15 + "agent" + "x".join(str(3 * i + 2) for i in range(14))
    assert len(long_name) == 73
    recorded = {
        "serving": {"deployments": [{"deployment": long_name, "role": "agent"}]}
    }
    assert agent_deployment.name_for(slug, recorded) == long_name


def test_only_the_systems_own_agent_is_updated(agent_deployment):
    own = SimpleNamespace(
        name="salesusagent", description="Chat agent of the ontology system sales-us"
    )
    agent_deployment.check_agent(own, "sales-us")
    for other in [
        SimpleNamespace(
            name="salesusagent", description="Chat agent of the ontology system salesus"
        ),
        SimpleNamespace(name="salesusagent", description=None),
    ]:
        with pytest.raises(agent_deployment.AgentConflict) as raised:
            agent_deployment.check_agent(other, "sales-us")
        assert str(raised.value).startswith(
            "The deployment salesusagent is not the chat agent of the ontology system sales-us: "
            f"its description is {other.description!r},"
        )
        assert "Record another name for this system's agent in system.yaml" in str(
            raised.value
        )


def test_the_agents_name_prints_from_the_system_directory(agent_deployment, tmp_path):
    import subprocess

    script = str(REF / "agent_deployment.py")
    printed = subprocess.run(
        [sys.executable, script, "sales-ontology"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    assert printed.stdout == "salesontologyagent5\n"

    (tmp_path / "system.yaml").write_text(
        "serving:\n  deployments:\n"
        "    - {deployment: salesontologyagent, role: agent, chat_app: salesontologyagent_chat}\n"
    )
    printed = subprocess.run(
        [sys.executable, script, "sales-ontology"],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=True,
    )
    assert printed.stdout == "salesontologyagent\n"


def test_the_app_phase_deploys_the_chat_agent_before_the_app(
    monkeypatch, agent_deployment, tmp_path
):
    import hopsworks
    from hopsworks_agents.eval.sdk.agent import Agent

    project = mock.Mock()
    project.get_model_serving.return_value.get_deployment.return_value = None
    serving = project.get_agent_serving.return_value
    # Held to what an agent has: a call it lacks fails here as it would in a build.
    agent = serving.deploy_agent.return_value = mock.Mock(spec=Agent, id=7)
    agent.is_running.return_value = False
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    code = _readme_agent_block("1. **Deploy the chat agent.**")

    exec(compile(code, "README.md", "exec"), {})

    (entry,), options = serving.deploy_agent.call_args
    assert entry == "agent.py"
    assert options["name"] == "salesontologyagent5"
    assert options["description"] == "Chat agent of the ontology system sales-ontology"
    assert options["environment"] == "python-agent-pipeline"
    assert options["chat_config"] == "hopsworks"
    assert options["tracing"] == {"enabled": True}
    # The conversations only: the agent folds and searches nothing, so it names no model.
    assert "llm" not in options
    assert options["memory"].to_dict() == {
        "enabled": True,
        "long_term": False,
        "search": {"enabled": False},
    }
    # Started, not waited for: the app's start takes longer.
    agent.start.assert_called_once_with(await_running=5)
    agent.restart.assert_not_called()

    # A running agent takes the new code by a restart; one still starting is no error.
    agent.is_running.return_value = True
    agent.restart.side_effect = RuntimeError("has not started within 5 seconds")
    exec(compile(code, "README.md", "exec"), {})
    agent.restart.assert_called_once_with(await_running=5)

    # The name a build recorded is kept, and the system's own deployment of it is updated.
    (tmp_path / "system.yaml").write_text(
        "serving:\n  deployments:\n"
        "    - {deployment: salesontologyagent, role: agent, chat_app: salesontologyagent_chat}\n"
    )
    deployments = project.get_model_serving.return_value
    deployments.get_deployment.return_value = SimpleNamespace(
        name="salesontologyagent",
        description="Chat agent of the ontology system sales-ontology",
    )
    exec(compile(code, "README.md", "exec"), {})
    deployments.get_deployment.assert_called_with("salesontologyagent")
    assert serving.deploy_agent.call_args.kwargs["name"] == "salesontologyagent"

    # Another system's deployment of the name is left as it is.
    serving.deploy_agent.reset_mock()
    agent.reset_mock()
    deployments.get_deployment.return_value = SimpleNamespace(
        name="salesontologyagent",
        description="Chat agent of the ontology system salesontology",
    )
    with pytest.raises(agent_deployment.AgentConflict):
        exec(compile(code, "README.md", "exec"), {})
    serving.deploy_agent.assert_not_called()
    agent.start.assert_not_called()
    agent.restart.assert_not_called()


def test_the_agent_gets_its_chat_app_from_the_folder_holding_the_ontologys_page(
    monkeypatch, agent_deployment
):
    import time

    import hopsworks

    readme = (REF / "README.md").read_text()
    step = readme[
        readme.index("5. **The agent's chat app.**") : readme.index(
            "Serving means `/health` answered the readiness probe;"
        )
    ]
    # The page is in the folder before the chat app first starts from it.
    assert step.index("mkdir -p /hopsfs/Resources/chat-apps/${AGENT}_chat/web") < (
        step.index("```python")
    )
    assert (
        'sed "s|<app>|$SLUG|" $REF/chat/web/main.jsx > '
        "/hopsfs/Resources/chat-apps/${AGENT}_chat/web/main.jsx"
    ) in step
    assert "cp $REF/chat/web/ontology.css" in step

    from hopsworks_agents.eval.sdk.agent import Agent

    project = mock.Mock()
    agent = mock.Mock(spec=Agent, id=7)
    project.get_agent_serving.return_value.get_agent.return_value = agent
    states = iter(["Starting", "Starting", "Running"])
    agent.deployment.get_state.side_effect = lambda: SimpleNamespace(
        status=next(states)
    )
    agent.customize_chat_app.return_value.name = "salesontologyagent5_chat"
    apps = project.get_app_api.return_value
    serving = iter([False, True, True])
    apps.get_app.side_effect = lambda name: SimpleNamespace(serving=next(serving))
    waits = []
    monkeypatch.setattr(time, "sleep", waits.append)
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    # The folder's name comes from the same name the block reads.
    assert 'AGENT=$(python $REF/agent_deployment.py "$SLUG")' in step
    code = _readme_agent_block("5. **The agent's chat app.**")

    exec(compile(code, "README.md", "exec"), {})

    project.get_agent_serving.return_value.get_agent.assert_called_with(
        "salesontologyagent5"
    )
    agent.create_chat_app.assert_called_once_with("salesontologyagent5_chat")
    agent.customize_chat_app.assert_called_once_with()
    apps.get_app.assert_called_with("salesontologyagent5_chat")
    # Twice for the agent, once for the chat app.
    assert waits == [5, 5, 5]


def test_the_chat_page_names_the_app_and_finds_the_answer_the_agent_links():
    page = (REF / "chat" / "web" / "main.jsx").read_text()
    assert 'const APP = "../<app>/";' in page
    assert (REF / "chat" / "web" / "ontology.css").is_file()
    assert 'import "./ontology.css";' in page
    # The link the ontology app's agent ends a reply with (auto_ontology/agent/turn.py).
    kept = re.search(r"const KEPT = /(.+)/;", page).group(1)
    pattern = re.compile(kept.replace(r"\/", "/"))
    conversation = "11111111-2222-3333-4444-555555555555"
    message = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
    reply = (
        "Sales were 12.\n\n[Open this answer in the ontology app]"
        f"(https://host/hopsworks-api/pythonapp/shop/bank/#/chat?focus={conversation}"
        f"&message={message})"
    )
    found = pattern.search(reply)
    assert found is not None
    assert found.groups() == (conversation, message)
    assert reply[: found.start()] == "Sales were 12."
    assert pattern.search("Sales were 12. See [the docs](https://host/#/chat).") is None
    # The answer is the app's own page of it, and its steps are named by the app.
    assert "`${APP}#/answer/${conversation}/${message}`" in page
    assert "api/custom-analyses/suggestions" in page


def test_the_chat_page_sends_the_session_the_app_keeps_in_each_runs_state():
    page = (REF / "chat" / "web" / "main.jsx").read_text()
    # The app's turn route, through the app proxy, which sends it the member's token.
    assert "fetch(`${APP}api/agent-chat/turn`, {" in page
    assert 'credentials: "same-origin"' in page
    # Renewed well within the 240 s the app keeps a token for.
    renew = re.search(r"const RENEW_MS = ([\d_]+);", page).group(1)
    assert int(renew.replace("_", "")) < 240_000
    # The state key the ontology agent reads (SESSION_STATE in auto_ontology/agent/app.py).
    assert 'const SESSION_STATE = "ontology_session";' in page
    assert "agent.setState({ ...agent.state, [SESSION_STATE]: session })" in page
    assert "useAgentContext" not in page
    # The question handed over from the app's search waits for the session, or is asked
    # without one once the first request for it has ended, so the agent's refusal shows.
    assert (
        "const ready = session ? agent.state?.[SESSION_STATE] === session : settled;"
        in page
    )
    assert "setSettled(true);" in page
    assert "<HandedOver session={session} settled={settled} />" in page
    # A failed first request is sent again well before the next renewal, and one that
    # never answers fails within seconds, so a handed-over question waits that long at most.
    retry = re.search(r"const RETRY_MS = ([\d_]+);", page).group(1)
    assert int(retry.replace("_", "")) < int(renew.replace("_", ""))
    assert "signal: AbortSignal.timeout(REQUEST_MS)," in page
    request = re.search(r"const REQUEST_MS = ([\d_]+);", page).group(1)
    assert int(request.replace("_", "")) <= 15_000


def test_the_agents_launcher_names_the_system_the_app_phase_writes_into_it():
    code = [
        line
        for line in (REF / "agent.py").read_text().splitlines()
        if line and not line.startswith("#")
    ]
    body = code[code.index('"""') + 1 :] if '"""' in code else code
    assert "from auto_ontology.agent.app import build_app" in body
    assert 'SYSTEM = "/hopsfs/<SYSTEM_DIR>"' in body
    assert "agent_app = build_app(SYSTEM)" in body
    # Guarded, as the app's launcher is: an import of the module starts no server.
    assert body[-3:] == [
        'if __name__ == "__main__":',
        "    import uvicorn",
        '    uvicorn.run(agent_app, host="0.0.0.0", port=8080)',
    ]
    readme = (REF / "README.md").read_text()
    app = readme[readme.index("\n## app\n") : readme.index("\n## sources\n")]
    assert 'sed "s|<SYSTEM_DIR>|$SYSTEM_DIR|" $REF/agent.py > agent.py' in app


def test_the_readme_records_the_agent_and_asks_through_it():
    readme = (REF / "README.md").read_text()
    app = readme[readme.index("\n## app\n") : readme.index("\n## sources\n")]
    assert "`{deployment: <agent>, role: agent, chat_app: <agent>_chat}`" in app
    assert "chat: agent" in app and "`chat: app`" in app
    record = readme[readme.index("\n## system.yaml\n") : readme.index("\n## reqs\n")]
    assert (
        "- {deployment: salesontologyagent5, role: agent, chat_app: "
        "salesontologyagent5_chat}"
    ) in record
    move = readme[readme.index("### Moving a built system") : readme.index("## models")]
    assert "run steps 1 and 5 of the [app](#app) phase again" in move
    verify = readme[readme.index("\n## verify\n") :]
    assert "agent.chat(" in verify and "subject=member" in verify
    assert "conversation_id=first.conversation_id" in verify
    # Every block that names the agent reads the name step 1 recorded.
    read = 'AGENT = name_for(SLUG, yaml.safe_load(open("system.yaml")))'
    assert app.count(read) == 2 and read in verify
    assert "isalnum" not in readme


def test_the_verify_phase_asks_the_agent_with_the_session_the_app_keeps(
    monkeypatch, agent_deployment
):
    import hopsworks
    from hopsworks_agents.eval.sdk.agent import Agent

    kept = []

    def post(app_name, path, body=None):
        kept.append((app_name, path, body))
        return {"session": f"s-{len(kept)}", "seconds": 240.0}

    monkeypatch.setattr(ontology_api, "_post", post)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", "/hopsfs/Users/meb10000")
    # Held to Agent.chat's signature: a keyword it does not take fails here.
    agent = mock.create_autospec(Agent, instance=True)
    agent.chat.return_value = SimpleNamespace(text="12.", conversation_id="c-1")
    project = mock.Mock()
    project.get_agent_serving.return_value.get_agent.return_value = agent
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    code = _readme_agent_block("Then ask again through the chat agent")

    exec(compile(code, "README.md", "exec"), {})

    # A session for the first question, renewed for the follow-up.
    assert kept == [
        ("sales-ontology", "api/agent-chat/turn", {}),
        ("sales-ontology", "api/agent-chat/turn", {"session": "s-1"}),
    ]
    project.get_agent_serving.return_value.get_agent.assert_called_with(
        "salesontologyagent5"
    )
    first, again = agent.chat.call_args_list
    assert first.kwargs["state"] == {"ontology_session": "s-1"}
    assert again.kwargs["state"] == {"ontology_session": "s-2"}
    assert first.kwargs["subject"] == again.kwargs["subject"] == "meb10000"
    assert again.kwargs["conversation_id"] == "c-1"
    assert "context" not in first.kwargs and "context" not in again.kwargs


@pytest.fixture
def translate_block(monkeypatch, tmp_path, capsys):
    """Runs the block of the README's UI language section over `ontology.yaml`; the job's runs end as `status` says."""
    import hopsworks

    monkeypatch.chdir(tmp_path)
    (tmp_path / "err").write_text("Traceback ...\nValueError: a placeholder was lost\n")
    project = mock.Mock()
    project.name = "demo"
    api = project.get_job_api.return_value
    made = {}
    api.get_job.side_effect = made.get
    api.get_configuration.side_effect = lambda kind: {
        "type": "pythonJobConfiguration",
        "resourceConfig": {"cores": 1.0, "memory": 2048, "gpus": 0},
    }
    outcome = {"status": "SUCCEEDED"}

    def create_job(name, config):
        job = mock.Mock(config=config)
        job.name = name
        job.run.side_effect = lambda **kwargs: SimpleNamespace(
            final_status=outcome["status"],
            download_logs=lambda: (None, str(tmp_path / "err")),
        )
        made[name] = job
        return job

    api.create_job.side_effect = create_job
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    code = _readme_python("### The UI language").replace(
        '"<slug>", "<SYSTEM_DIR>", "<ENV>"',
        '"sales", "Users/meb10000/sales", "ontology-2222bbbb"',
    )

    def run(ontology, status="SUCCEEDED"):
        (tmp_path / "ontology.yaml").write_text(ontology)
        outcome["status"] = status
        exec(compile(code, "README.md", "exec"), {})
        return api, made, capsys.readouterr().out

    return run


def test_the_ui_language_block_creates_the_translate_job_once_and_runs_it(
    translate_block,
):
    api, made, printed = translate_block("name: sales\nui: {language: de}\n")

    api.create_job.assert_called_once()
    name, config = api.create_job.call_args.args
    assert name == "sales-translate"
    assert config == {
        "type": "pythonJobConfiguration",
        "appPath": "/Projects/demo/Users/meb10000/sales/jobs/translate.py",
        "environmentName": "ontology-2222bbbb",
        "defaultArgs": "--config Users/meb10000/sales/ontology.yaml",
        "resourceConfig": {"cores": 2.0, "memory": 4096, "gpus": 0},
    }
    made["sales-translate"].run.assert_called_once_with(await_termination=True)
    assert printed.splitlines() == ["sales-translate de SUCCEEDED"]

    # Run again, as after a change of language, it reuses the job.
    api, made, printed = translate_block("name: sales\nui: {language: fr}\n")

    api.create_job.assert_called_once()
    assert made["sales-translate"].run.call_count == 2
    assert printed.splitlines() == ["sales-translate fr SUCCEEDED"]


def test_the_ui_language_block_prints_the_log_of_a_failed_run(translate_block):
    _, _, printed = translate_block("name: sales\nui: {language: es}\n", "FAILED")

    assert printed.splitlines()[:3] == [
        "sales-translate es FAILED",
        "Traceback ...",
        "ValueError: a placeholder was lost",
    ]


def test_changing_the_language_later_copies_the_launcher_a_system_built_before_lacks():
    readme = (REF / "README.md").read_text()
    later = readme[readme.index("**Changing the language later.**") :]
    later = later[: later.index("\n## ")]
    copy = "mkdir -p jobs && cp $REF/jobs/translate.py jobs/"

    assert copy in later
    assert later.index(copy) < later.index("Run the block above")
    assert (REF / "jobs" / "translate.py").is_file()


@pytest.mark.parametrize(
    "ontology", ["name: sales\n", "name: sales\nui: {language: en}\n"]
)
def test_the_ui_language_block_makes_no_job_for_english(translate_block, ontology):
    api, made, printed = translate_block(ontology)

    api.create_job.assert_not_called()
    assert made == {}
    assert printed.splitlines() == [
        "ontology.yaml has no ui.language: the app shows English"
    ]


def test_the_documents_estimate_counts_what_the_job_reads(
    monkeypatch, tmp_path, capsys
):
    import zipfile

    import hopsworks

    handbooks = tmp_path / "Resources" / "handbooks"
    (handbooks / "drafts").mkdir(parents=True)
    # 1,500 bytes of text under four headings: three passages by size, four by heading.
    (handbooks / "guide.md").write_text(("# Part\n" + "x" * 368 + "\n") * 4)
    (handbooks / "codes.xlsx").write_bytes(b"not a workbook")
    with zipfile.ZipFile(handbooks / "order.docx", "w") as docx:
        docx.writestr("word/document.xml", "<w:p><w:t>" + "y" * 1600 + "</w:t></w:p>")
        docx.writestr("word/styles.xml", "<w:style>" + "z" * 9000 + "</w:style>")
    with zipfile.ZipFile(handbooks / "rates.xlsx", "w") as xlsx:
        xlsx.writestr("xl/sharedStrings.xml", "<si><t>Rate</t></si>")
        xlsx.writestr("xl/worksheets/sheet1.xml", "<c><v>0</v></c>")
        xlsx.writestr("xl/worksheets/sheet2.xml", "<c><v>0</v></c>")
    (handbooks / "scan.pdf").write_bytes(b"%PDF" + b"0" * 30_000)
    (handbooks / "training.pptx").write_bytes(b"PK" + b"0" * 300_000)
    (handbooks / "photo.png").write_bytes(b"png")
    (handbooks / "drafts" / "old.md").write_text("x" * 700)
    datasets = mock.Mock()
    datasets.exists.side_effect = lambda path: (tmp_path / path).exists()
    project = mock.Mock()
    project.get_dataset_api.return_value = datasets
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)
    code = (
        _readme_python("5. **The documents.**")
        .replace('Path("/hopsfs")', f"Path({str(tmp_path)!r})")
        .replace('"<requirements.embedding_mode>"', '"cpu"')
        .replace(
            '{"path": "<path>", "recursive": True, "include": [], "exclude": []},',
            '{"path": "Resources/handbooks", "recursive": True, "include": [], "exclude": ["drafts/*"]},'
            '{"path": "Resources/handbooks/guide.md", "recursive": True, "include": [], "exclude": []},'
            '{"path": "Resources/missing", "recursive": True, "include": [], "exclude": []},',
        )
    )

    exec(compile(code, "README.md", "exec"), {})

    printed = capsys.readouterr().out.splitlines()
    # guide.md 4, codes.xlsx 1 (not a zip, the job's error), order.docx 3 (its text,
    # not its styles), rates.xlsx 2 (a sheet each), scan.pdf 2 (30,004 bytes),
    # training.pptx 3 (300,002 bytes).
    assert printed == [
        "Resources/missing MISSING",
        "files: {'.xlsx': 2, '.md': 1, '.docx': 1, '.pdf': 1, '.pptx': 1} passages: 15",
        "embedding mode cpu: 1.5 passages a second, about 1 minutes",
    ]

    # Not recursive: the files directly in the directory, none of drafts/.
    exec(
        compile(
            code.replace('"exclude": ["drafts/*"]', '"exclude": []').replace(
                '"Resources/handbooks", "recursive": True',
                '"Resources/handbooks", "recursive": False',
            ),
            "README.md",
            "exec",
        ),
        {},
    )

    assert capsys.readouterr().out.splitlines()[1] == (
        "files: {'.xlsx': 2, '.md': 1, '.docx': 1, '.pdf': 1, '.pptx': 1} passages: 15"
    )


@pytest.fixture
def documents_run(monkeypatch, tmp_path):
    """Runs the documents phase's block against a job whose execution 42 ends as `status` says and writes `report`, if any."""
    import hopsworks

    monkeypatch.chdir(tmp_path)
    (tmp_path / "documents" / "runs").mkdir(parents=True)
    (tmp_path / "documents" / "runs" / "20261201T020000Z-41.json").write_text(
        json.dumps({"failures": [], "refused": None, "documents": 9, "changed": []})
    )
    (tmp_path / "err").write_text("Traceback ...\nKeyError: 'documents'\n")
    project = mock.Mock()
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)

    def run(status, report=None):
        if report is not None:
            (tmp_path / "documents" / "runs" / "20261201T030000Z-42.json").write_text(
                json.dumps({"changed": ["0" * 32], "seconds": {"embed": 2.5}, **report})
            )
        job = project.get_job_api.return_value.get_job.return_value
        job.run.return_value = SimpleNamespace(
            id=42,
            final_status=status,
            download_logs=lambda: (None, str(tmp_path / "err")),
        )
        code = _readme_python("3. **The first run.**").replace("<slug>", "sales")
        exec(compile(code, "README.md", "exec"), {})
        return project.get_job_api.return_value.get_job.call_args.args

    return run


def test_the_documents_phase_reads_the_report_of_its_own_run(documents_run, capsys):
    report = {"failures": [], "refused": None, "documents": 5, "read": 5}

    assert documents_run("SUCCEEDED", report) == ("sales-documents",)

    printed = capsys.readouterr().out
    assert "SUCCEEDED 20261201T030000Z-42.json" in printed
    assert "'documents': 5, 'read': 5" in printed
    assert "FAILED" not in printed and "REFUSED" not in printed


def test_the_documents_phase_names_each_failed_file_and_a_refused_scan(
    documents_run, capsys
):
    refused = (
        "pages without text are not scanned: this model does not read images "
        "(Error code: 400). Set llm.vision_model in ontology.yaml to a model that "
        "reads images (now openai/gpt-5.4-mini)."
    )
    documents_run(
        "FAILED",
        {
            "failures": [
                {"path": "Resources/handbooks/big.pdf", "error": "over 64 MB"}
            ],
            "refused": refused,
            "extraction": {
                "documents": 2,
                "failed": [
                    {
                        "path": "Resources/handbooks/guide.docx",
                        "error": "OSError: the file could not be read",
                    }
                ],
            },
        },
    )

    printed = capsys.readouterr().out.splitlines()
    assert printed[:3] == [
        "FAILED Resources/handbooks/big.pdf over 64 MB",
        "FAILED Resources/handbooks/guide.docx OSError: the file could not be read",
        f"REFUSED {refused}",
    ]


def test_the_documents_phase_stops_on_a_run_that_wrote_no_report(documents_run):
    # The report of the run before must not stand in for this one's.
    with pytest.raises(SystemExit, match="FAILED, no run report:\nTraceback"):
        documents_run("FAILED")


def _cpu_models_block():
    """The models phase's block for `embedding_mode: cpu`, the first Python block of its README section, filled in as the build fills it."""
    readme = (REF / "README.md").read_text()
    section = readme[readme.index("#### In the app and the jobs") :]
    code = section[section.index("```python\n") + len("```python\n") :]
    code = code[: code.index("```\n")]
    return code.replace(
        '"<slug>", "<SYSTEM_DIR>", "<ENV>"',
        '"sales", "Users/me/sales", "python-agent-pipeline"',
    ).replace(
        '"/opt/hopsworks-api/python/hopsworks/skills/data/hops-ontology/references/auto_ontology"',
        repr(str(REF)),
    )


@pytest.fixture
def cpu_models_phase(model_source, monkeypatch, tmp_path):
    """Runs the cpu block in a system directory, against a project whose dimension job prints `printed` and ends as `succeeded` says, or whose job API raises `refusal`.

    `run` returns the project, the job, and what the system directory's copy of the job script held when the job ran.
    """
    import hopsworks

    module, reach = model_source
    monkeypatch.setitem(sys.modules, "model_source", module)
    monkeypatch.setattr(sys, "path", list(sys.path))
    system_dir = tmp_path / "sales"
    system_dir.mkdir()
    monkeypatch.chdir(system_dir)
    project = mock.Mock()
    project.name = "p"
    project.get_job_api.return_value.get_job.return_value = None
    project.get_job_api.return_value.get_configuration.return_value = {
        "resourceConfig": {}
    }
    monkeypatch.setattr(hopsworks, "login", lambda *a, **k: project)

    def run(registry, printed="", errors="", succeeded=True, refusal=None):
        project.get_model_registry.return_value = registry
        (tmp_path / "out").write_text(printed)
        (tmp_path / "err").write_text(errors)
        project.get_job_api.return_value.create_job.side_effect = refusal
        job = project.get_job_api.return_value.create_job.return_value
        scripts = []

        def ran(**kwargs):
            scripts.append((system_dir / "embedding_dimension.py").read_bytes())
            return SimpleNamespace(
                success=succeeded,
                download_logs=lambda: (str(tmp_path / "out"), str(tmp_path / "err")),
            )

        job.run.side_effect = ran
        exec(compile(_cpu_models_block(), "README.md", "exec"), {})
        return project, job, scripts

    return run, reach, system_dir


def test_the_cpu_models_phase_loads_the_registry_model_in_a_job_and_deploys_nothing(
    cpu_models_phase, capsys
):
    run, reach, system_dir = cpu_models_phase
    registry = _registry((3, f"{E5_BASE[0]} at revision {E5_BASE[1]}"))

    project, job, scripts = run(
        registry, printed='{"dimension": 768, "load_seconds": 9.8, "peak_mib": 1310}\n'
    )

    project.get_model_serving.assert_not_called()
    registry.hf_download.assert_not_called()
    reach.assert_not_called()
    name, config = project.get_job_api.return_value.create_job.call_args.args
    assert name == "sales-embedding-dimension"
    assert config["appPath"] == "/Projects/p/Users/me/sales/embedding_dimension.py"
    assert config["environmentName"] == "python-agent-pipeline"
    assert job.run.call_args.kwargs["args"] == "multilingual_e5_base 3"
    job.delete.assert_called_once()
    assert scripts == [(REF / "embedding_dimension.py").read_bytes()]
    assert list(system_dir.iterdir()) == []
    printed = capsys.readouterr().out
    assert "REVISION NOT VERIFIED" not in printed
    assert "'dimension': 768" in printed


def test_the_cpu_models_phase_stops_when_the_model_cannot_be_had(
    cpu_models_phase, model_source
):
    run, reach, system_dir = cpu_models_phase
    module, _ = model_source
    reach.side_effect = module.requests.ConnectionError("no route to host")
    registry = _registry()

    with pytest.raises(module.ModelUnavailable, match="before the app can run"):
        run(registry)

    registry.hf_download.assert_not_called()
    assert list(system_dir.iterdir()) == []


def test_the_cpu_models_phase_stops_on_an_environment_without_torch(cpu_models_phase):
    run, _, system_dir = cpu_models_phase
    registry = _registry((1, f"{E5_BASE[0]} at revision {E5_BASE[1]}"))

    with pytest.raises(SystemExit, match="No module named 'torch'"):
        run(
            registry,
            errors="ModuleNotFoundError: No module named 'torch'\n",
            succeeded=False,
        )

    assert list(system_dir.iterdir()) == []


def test_the_cpu_models_phase_deletes_its_copy_of_the_script_when_the_job_cannot_run(
    cpu_models_phase,
):
    run, _, system_dir = cpu_models_phase
    registry = _registry((1, f"{E5_BASE[0]} at revision {E5_BASE[1]}"))

    with pytest.raises(RuntimeError, match="job quota reached"):
        run(registry, refusal=RuntimeError("job quota reached"))

    assert list(system_dir.iterdir()) == []


def test_embedding_dimension_loads_the_shallowest_model_directory(
    monkeypatch, tmp_path
):
    loaded = []

    class _Model:
        def __init__(self, path, device, local_files_only):
            loaded.append((Path(path), device, local_files_only))

        def encode(self, texts):
            return [[0.0] * 384 for _ in texts]

    def download(local):
        for directory in ["model/1_Pooling", "model"]:
            (Path(local) / directory).mkdir(parents=True, exist_ok=True)
            (Path(local) / directory / "modules.json").write_text("[]")
        return local

    registry = mock.Mock()
    registry.get_model.return_value = SimpleNamespace(download=download)
    monkeypatch.setitem(
        sys.modules,
        "sentence_transformers",
        SimpleNamespace(SentenceTransformer=_Model),
    )
    module = _load("embedding_dimension", REF / "embedding_dimension.py")
    monkeypatch.setattr(
        module.hopsworks,
        "login",
        lambda: SimpleNamespace(get_model_registry=lambda: registry),
    )

    measured = module.measure("all_MiniLM_L6_v2", 2)

    registry.get_model.assert_called_once_with("all_MiniLM_L6_v2", 2)
    assert measured["dimension"] == 384
    assert [(path.name, device, only) for path, device, only in loaded] == [
        ("model", "cpu", True)
    ]

    registry.get_model.return_value = None
    with pytest.raises(SystemExit, match="Version 2 of all_MiniLM_L6_v2 is not in"):
        module.measure("all_MiniLM_L6_v2", 2)


def test_embedding_dimension_reports_no_peak_memory_without_the_resource_module(
    monkeypatch,
):
    module = _load("embedding_dimension", REF / "embedding_dimension.py")
    # None in sys.modules makes the import fail, as it does on Windows.
    monkeypatch.setitem(sys.modules, "resource", None)

    assert module._peak_mib() is None


@pytest.fixture
def wwi():
    return _load("wwi_setup", REF / "examples/wwi/setup.py")


def test_the_example_data_is_seeded_and_a_few_hundred_rows(wwi):
    rows = wwi.generate()

    assert rows == wwi.generate()
    assert list(rows) == list(wwi.TABLES)
    assert 300 <= sum(len(r) for r in rows.values()) <= 1000


def test_the_example_answers_follow_from_the_data(wwi):
    db = sqlite3.connect(":memory:")
    for table, columns in wwi.TABLES.items():
        # SQLite has no inline KEY; the foreign keys and the rest carry over.
        kept = [
            c.strip() for c in columns.split(",\n") if not c.strip().startswith("KEY")
        ]
        db.execute(f"CREATE TABLE {table} ({', '.join(kept)})")
        stored = [wwi._stored(table, row) for row in wwi.generate()[table]]
        stored = [
            tuple(v.isoformat() if hasattr(v, "isoformat") else v for v in row)
            for row in stored
        ]
        db.executemany(
            f"INSERT INTO {table} VALUES ({', '.join('?' * len(stored[0]))})", stored
        )

    questions = yaml.safe_load((REF / "examples/wwi/questions.yaml").read_text())[
        "questions"
    ]
    assert len(questions) == 5
    for q in questions:
        got = [
            tuple(
                float(v)
                if isinstance(v, str) and v.replace(".", "", 1).isdigit()
                else v
                for v in row
            )
            for row in db.execute(q["sql"]).fetchall()
        ]
        expected = q["answer"]
        if isinstance(expected, list) and len(got) == 1:
            assert list(got[0]) == expected, q["question"]
        elif isinstance(expected, list):
            assert [row[0] for row in got] == expected, q["question"]
        else:
            assert got == [(expected,)], q["question"]


# endregion


# region What a build on a cluster found


def test_the_readme_keeps_the_apps_data_out_of_the_repository():
    readme = (REF / "README.md").read_text(encoding="utf-8")
    before = readme[
        readme.index("\n## Before the first phase\n") : readme.index(
            "\n## system.yaml\n"
        )
    ]
    # The graph, members' answers and the agent's key live beside the code.
    line = next(
        row for row in before.splitlines() if ".gitignore" in row and "for d in" in row
    )
    for directory in ("relate/", "chats/", "analytics/", "dashboard/", "agent/"):
        assert f" {directory}" in line


def test_the_readme_builds_on_a_cluster_that_mints_no_proxy_token():
    readme = (REF / "README.md").read_text(encoding="utf-8")
    app = readme[readme.index("\n## app\n") : readme.index("\n## sources\n")]
    # The app serves without a token; only the `hops ontology` commands need one.
    assert "`hopsable_proxy_enabled`" in app
    assert "record `proxy_tokens: disabled` in the `app` block and go on" in app
    assert "set `app` `unmet`" not in app
    assert "kubectl port-forward" in app
    compile_phase = readme[
        readme.index("\n## compile\n") : readme.index("\n## verify\n")
    ]
    # The checks read the project's copy where the owner's path is not given.
    assert "print(d['owner_path'] or d['copy_path'])" in compile_phase
    verify = readme[readme.index("\n## verify\n") :]
    # The app answers the agent as a member only with a token that came through the app proxy.
    assert "on the app's **Chat** page, which does that" in verify
    assert "left out with `proxy_tokens: disabled`" in verify
    # A drafted metric asked for again is drafted twice.
    assert "Never ask again a question that drafted a metric" in verify
    block = verify[verify.index("```python") : verify.index("The first reply is")]
    assert block.count("session = keep_token(") == block.count("= agent.chat(") == 2


def test_the_readme_accepts_a_later_build_of_the_same_files():
    readme = (REF / "README.md").read_text(encoding="utf-8")
    compile_phase = readme[
        readme.index("\n## compile\n") : readme.index("\n## verify\n")
    ]
    # A feature group created after compile makes the semantic layer build the same files again.
    assert "names that build or an earlier one of the same files" in compile_phase
    assert "no compile is run for it" in compile_phase


# endregion
