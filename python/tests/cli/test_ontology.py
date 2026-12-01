"""`hops ontology`, and the reference code the `ontology` factory build copies (HWORKS-3744)."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import re
import sqlite3
import sys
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


def test_ask_prints_where_the_answer_came_from(mock_project, monkeypatch):
    sources = {
        "ontology_generation": "checkpoint-20261129T094500Z-6f2c",
        "statements": [
            {
                "role": "answer",
                "database": "sales",
                "connection": "sales_mysql",
                "started_at": "2026-11-29T10:00:09Z",
                "rows": 1,
                "error": None,
                "tables": [
                    {
                        "schema_name": "sales",
                        "name": "orders",
                        "read_at": "2026-11-29T10:00:09Z",
                        "mount": "mounted",
                        "feature_group": {"name": "sales_orders", "version": 1},
                    },
                    {
                        "schema_name": None,
                        "name": "notes",
                        "read_at": "2026-11-29T10:00:09Z",
                        "mount": "not_mounted",
                        "feature_group": None,
                    },
                ],
            }
        ],
        "semantic_query": None,
        "analyses_used": [{"name": "Orders per month", "stage": "reference"}],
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
    assert "answer query on sales through sales_mysql" in done.output
    assert (
        "sales.orders: read live at 2026-11-29T10:00:09Z, feature group sales_orders v1"
        in done.output
    )
    assert "notes: read live at 2026-11-29T10:00:09Z, not mounted" in done.output
    assert "analysis Orders per month: reference" in done.output
    assert "models: reasoning_llm gpt-5.4-mini" in done.output
    assert '"I.B.M." -> Customer "IBM" (normalised)' in done.output
    assert "  crm.public.accounts.name: 'IBM', 'I.B.M.'" in done.output
    assert "  and 2 more spelling(s)" in done.output
    assert '"Ada" -> Contact entity e2 (embedding)' in done.output
    assert "entity resolution skipped: the embedder did not answer" in done.output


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
            {"calculated": True}, {"count": 1}, {"data": [{"name": "demo"}]}
        ),
    )

    done = CliRunner().invoke(cli, ["ontology", "status", "sales-ontology", "--json"])

    assert done.exit_code == 0, done.output
    assert json.loads(done.output)["ready"] is True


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
    launchers = [
        ("ingest", "ingest"),
        ("compile", "compile"),
        ("embed", "embed"),
        ("reset", "reset"),
        ("import_model", "import"),
        ("resolve", "resolve"),
    ]
    assert sorted(path.stem for path in (REF / "jobs").glob("*.py")) == sorted(
        launcher for launcher, _ in launchers
    )
    for launcher, job in launchers:
        assert code(REF / "jobs" / f"{launcher}.py") == [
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
                gate.wait(5)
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
        "jobs",
        "semantic_compilation",
        "pii_detection",
        "distinct_value_probing",
        "mount_tables",
        "describe_tables",
        "entity_resolution_pii",
    ]
    assert list(template["jobs"]) == [
        "ingest",
        "compile",
        "embed",
        "reset",
        "import",
        "resolve",
    ]


def test_the_templates_fast_llm_block_has_the_llm_blocks_shape():
    # The build uncomments it only when the fast LLM's mode differs from the LLM's.
    lines = (REF / "ontology.yaml.template").read_text().splitlines()
    start = lines.index(next(line for line in lines if line.startswith("# llm_fast:")))
    block = [lines[start][2:]]
    block += [line[2:] for line in lines[start + 1 :] if line.startswith("#   ")]
    llm_fast = yaml.safe_load("\n".join(block))["llm_fast"]
    llm = yaml.safe_load((REF / "ontology.yaml.template").read_text())["llm"]

    assert list(llm_fast) == list(llm) == ["mode", "deployment", "model"]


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
