"""`hops ontology`, and the reference code the `ontology` factory build copies (HWORKS-3744)."""

from __future__ import annotations

import importlib.util
import json
import re
import sqlite3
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
    jobs = ["ingest", "compile", "embed", "reset", "resolve"]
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
    assert list(template["semantic_project"]) == ["name", "mode"]
    assert list(template["jobs"]) == ["ingest", "compile", "embed", "reset", "resolve"]


def test_every_commit_the_skill_names_is_the_pinned_one():
    pinned = re.findall(
        r"ontology-app@([0-9a-f]{40})", (REF / "requirements.txt").read_text()
    )
    assert len(pinned) == 1
    skill = REF.parents[1]
    named = {
        commit
        for path in skill.rglob("*")
        if path.is_file()
        and path.suffix in {".md", ".txt", ".yaml", ".template", ".py"}
        for commit in re.findall(r"ontology-app@([0-9a-f]{7,40})", path.read_text())
    }
    assert named == set(pinned)


def test_app_commit_prints_the_installed_apps_version_and_commit(monkeypatch, capsys):
    spec = importlib.util.spec_from_file_location("app_commit", REF / "app_commit.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    installed = SimpleNamespace(
        version="1.3.0",
        read_text=lambda name: json.dumps(
            {
                "url": "https://github.com/logicalclocks/ontology-app",
                "vcs_info": {"vcs": "git", "commit_id": "f" * 40},
            }
        ),
    )
    monkeypatch.setattr(module.metadata, "distribution", lambda name: installed)
    assert module.installed() == {"version": "1.3.0", "commit": "f" * 40}

    wheel = SimpleNamespace(version="1.4.0", read_text=lambda name: None)
    monkeypatch.setattr(module.metadata, "distribution", lambda name: wheel)
    assert module.installed() == {"version": "1.4.0", "commit": None}

    def missing(name):
        raise module.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(module.metadata, "distribution", missing)
    assert module.installed() == {"version": None, "commit": None}


@pytest.fixture
def wwi():
    spec = importlib.util.spec_from_file_location(
        "wwi_setup", REF / "examples/wwi/setup.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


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
