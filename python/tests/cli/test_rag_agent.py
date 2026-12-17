"""The RAG agent reference: document chunks, the agent's steps, and its app."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from hopsworks.cli import scaffold, teardown
from hopsworks_common.client.exceptions import ModelServingException, RestAPIError


RAG = (
    Path(scaffold.__file__).resolve().parents[1]
    / "skills"
    / "ml"
    / "hops-reqs"
    / "references"
    / "rag_agent"
)


def _load(path: Path, name: str):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    # A dataclass looks its module up in sys.modules.
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


ingest = _load(RAG / "ingest_docs.py", "rag_ingest_docs")
agent = _load(RAG / "agent.py", "rag_agent_module")
bench = _load(RAG / "benchmark_agent.py", "rag_benchmark_agent")


# region Chunks


def test_a_text_document_is_cut_into_pages_and_paragraphs(tmp_path):
    doc = tmp_path / "faq.txt"
    doc.write_text("Returns take 30 days.\n\nRefunds take 5 days.\f\nPage two.\n")
    chunks = ingest.chunk_document(doc)
    assert [(c.page, c.offset) for c in chunks] == [(1, 0), (2, 0)]
    assert chunks[0].text == "Returns take 30 days.\n\nRefunds take 5 days."
    assert chunks[0].doc_name == "faq.txt"


def test_short_paragraphs_join_and_long_ones_split_at_sentences():
    short = [f"Paragraph {i} is short." for i in range(40)]
    long = " ".join(f"Sentence {i} of a long paragraph." for i in range(80))
    chunks = ingest.chunk_pages("doc.md", [short, [long]])
    first_page = [c for c in chunks if c.page == 1]
    assert all(len(c.text) >= ingest.MIN_CHARS for c in first_page[:-1])
    # Each chunk starts at the paragraph it cites.
    assert first_page[0].offset == 0 and first_page[1].offset > 0
    assert first_page[1].text.startswith(f"Paragraph {first_page[1].offset} ")
    second_page = [c for c in chunks if c.page == 2]
    assert len(second_page) > 1
    assert all(len(c.text) <= ingest.MAX_CHARS for c in second_page)
    assert all(c.offset == 0 for c in second_page)


def test_chunk_ids_are_stable_and_distinct():
    a, b = ingest.chunk_pages("x.md", [["one " * 120, "two " * 120]])
    assert a.chunk_id == ingest.Chunk("x.md", a.page, a.offset, "other").chunk_id
    assert a.chunk_id != b.chunk_id


def test_each_part_of_a_long_paragraph_is_a_chunk_of_its_own():
    # 3,000 characters with no sentence end: cut at 1,200, so three parts of one paragraph
    chunks = ingest.chunk_pages("manual.pdf", [["intro " * 70, "x" * 3000]])
    long = [c for c in chunks if c.offset == 1]
    assert [len(c.text) for c in long] == [1200, 1200, 600]
    assert len({c.chunk_id for c in chunks}) == len(chunks)
    # the first part keeps the id a chunk starting at that paragraph always had
    assert long[0].chunk_id == ingest.Chunk("manual.pdf", 1, 1, "").chunk_id


def test_the_sample_documents_are_read(tmp_path):
    samples = sorted((RAG / "sample_docs").iterdir())
    assert {p.suffix for p in samples} <= set(ingest.SUFFIXES)
    for path in samples:
        chunks = ingest.chunk_document(path)
        assert chunks and all(c.page == 1 for c in chunks), path.name


def test_embeddings_are_written_as_float32_for_an_array_of_float_column():
    """An encoder's float64 vectors, or Python floats, are read as `array<double>`, which a declared `array<float>` column refuses."""
    import numpy as np

    class Encoder:
        def encode(self, texts, **_options):
            return [[0.25, 0.5, 0.75] for _ in texts]

    chunks = ingest.chunk_pages("guide.md", [["one " * 120, "two " * 120]])

    rows = ingest.rows(
        SimpleNamespace(id=7, name="demo"), chunks, "Resources/docs", Encoder()
    )

    assert len(rows) == len(chunks) == 2
    assert all(v.dtype == np.float32 and v.shape == (3,) for v in rows["embedding"])
    assert rows["embedding"][0].tolist() == [0.25, 0.5, 0.75]


def test_an_unsupported_file_is_refused(tmp_path):
    path = tmp_path / "notes.rtf"
    path.write_text("x")
    with pytest.raises(ValueError, match="only"):
        ingest.read_pages(path)


# endregion

# region The agent's steps


class _Fg:
    def __init__(self, rows=None, hits=None):
        self.rows, self.hits = rows, hits

    def filter(self, _condition):
        return self

    def read(self, online, dataframe_type):
        assert online and dataframe_type == "pandas"
        return self.rows

    def find_neighbors(self, vector, k):
        self.asked = (vector, k)
        return self.hits[:k]


class _Column:
    def __eq__(self, other):
        return ("user_id", other)


def _predict(llm=None):
    events = pd.DataFrame(
        {
            "user_id": [7, 7],
            "event_id": [1, 2],
            "event_type": ["bought", "returned"],
            "product_name": ["headphones", "headphones"],
            "amount": [59.0, 59.0],
            "event_time": pd.to_datetime(["2026-09-01", "2026-09-10"]),
        }
    )
    columns = [
        "chunk_id",
        "doc_name",
        "path",
        "url",
        "page",
        "offset",
        "text",
        "embedding",
    ]
    hits = [
        (
            0.9,
            [
                "c1",
                "returns.md",
                "/Projects/p/r/returns.md",
                "/p/1/f",
                1,
                2,
                "Refunds take 5 days.",
                [0.1],
            ],
        ),
        (
            0.5,
            [
                "c2",
                "delivery.md",
                "/Projects/p/r/delivery.md",
                "/p/1/f",
                1,
                0,
                "Standard delivery.",
                [0.2],
            ],
        ),
    ]
    predict = agent.Agent.__new__(agent.Agent)
    predict.events = _Fg(rows=events)
    predict.events.user_id = _Column()
    predict.chunks = _Fg(hits=hits)
    predict.columns = columns
    predict.encoder = SimpleNamespace(
        encode=lambda text, normalize_embeddings: [0.3, 0.4]
    )
    predict.llm = llm
    predict.llm_problem = None
    predict.serving = SimpleNamespace(get_workload_llm_client=_no_default_model)
    # The answering loop without LangGraph: one call of the model, no memory tools.
    predict.answerer = llm and SimpleNamespace(
        invoke=lambda inputs: {"messages": [llm.invoke(inputs["messages"])]}
    )
    # The lookups as the tools would run them, without LangChain.
    predict.tools = {
        "user_events": SimpleNamespace(invoke=lambda args: predict.read_events(**args)),
        "retrieve": SimpleNamespace(invoke=lambda args: predict.search(**args)),
    }
    return predict


def _no_default_model(**kwargs):
    raise ModelServingException("the project has no default model.")


def _run(predict, **request):
    state = dict(request)
    for step in (predict.lookup_events, predict.retrieve, predict.answer):
        state.update(step(state))
    return state


def test_the_agent_reads_events_then_the_nearest_chunks_then_answers():
    captured = {}

    class Llm:
        def invoke(self, messages):
            captured["messages"] = messages
            return SimpleNamespace(
                content="Your refund takes 5 days [returns.md p.1 ¶2]."
            )

    predict = _predict(Llm())
    state = _run(predict, user_id=7, query="Where is my refund?", k=1)
    assert predict.chunks.asked == ([0.3, 0.4], 1)
    assert [e["event_type"] for e in state["events"]] == ["returned", "bought"]
    assert state["sources"] == [
        {
            "chunk_id": "c1",
            "doc_name": "returns.md",
            "path": "/Projects/p/r/returns.md",
            "url": "/p/1/f",
            "page": 1,
            "offset": 2,
            "text": "Refunds take 5 days.",
            "score": 0.9,
        }
    ]
    system, user = captured["messages"]
    assert system[0] == "system" and "Cite every document passage" in system[1]
    assert "returned headphones" in user[1] and "[returns.md p.1 ¶2]" in user[1]
    assert user[1].endswith("Question: Where is my refund?")


def test_the_answer_reads_the_conversation_and_the_memory_the_sdk_keeps():
    captured = {}

    class Llm:
        def invoke(self, messages):
            captured["messages"] = messages
            return SimpleNamespace(content="Five days.")

    _run(
        _predict(Llm()),
        user_id=7,
        query="And how long does it take?",
        k=1,
        history=[
            {"role": "user", "content": "I returned my headphones."},
            {"role": "assistant", "content": "I see the return."},
        ],
        memory="\n\nWhat you know: prefers email.",
    )
    system, *history, user = captured["messages"]
    assert system[1].endswith("What you know: prefers email.")
    assert history == [
        ("user", "I returned my headphones."),
        ("assistant", "I see the return."),
    ]
    assert user[1].endswith("Question: And how long does it take?")


def test_a_question_without_a_user_is_answered_from_the_documents_alone():
    predict = _predict()
    predict.tools["user_events"] = SimpleNamespace(
        invoke=lambda args: pytest.fail("no events are read for an anonymous question")
    )
    state = _run(predict, user_id=None, query="How long is delivery?", k=2)
    assert state["events"] == [] and len(state["sources"]) == 2
    assert "No customer is selected" in agent.context_prompt(state)


def test_events_are_found_across_customers_by_product_kind_or_customer():
    predict = _predict()
    predict.events.rows = pd.DataFrame(
        {
            "user_id": [7, 9, 9, 12],
            "event_id": [1, 2, 3, 4],
            "event_type": ["purchase", "purchase", "return", "purchase"],
            "product_name": [
                "Office Chair",
                "Standing Desk",
                "Office Chair",
                "office chair",
            ],
            "amount": [120.0, 399.0, 120.0, 120.0],
            "event_time": pd.to_datetime(
                ["2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04"]
            ),
        }
    )

    bought = predict.find_events(product="office chair", event_type="Purchase")

    assert bought["matched"] == 2 and bought["customers"] == 2
    # Newest first, without the columns the model has no use for.
    assert [e["user_id"] for e in bought["events"]] == [12, 7]
    assert set(bought["events"][0]) == set(agent.FOUND_FIELDS)
    assert predict.find_events(user_id=9)["matched"] == 2
    assert predict.find_events(product="desk")["matched"] == 1
    assert predict.find_events()["matched"] == 4
    assert predict.find_events(product="kettle") == {
        "matched": 0,
        "customers": 0,
        "events": [],
    }
    # More than the model is handed: counted in full, listed up to the cap.
    predict.events.rows = pd.concat([predict.events.rows] * 60, ignore_index=True)
    many = predict.find_events()
    assert many["matched"] == 240 and len(many["events"]) == agent.MAX_FOUND


def test_without_an_llm_the_agent_says_why_and_still_returns_the_context():
    state = _run(_predict(), user_id=7, query="Where is my refund?", k=25)
    assert state["answer"].startswith("No LLM: the project has no default model.")
    assert "LLM Gateway" in state["answer"] and "LLM_" not in state["answer"]
    assert len(state["sources"]) == 2 and len(state["events"]) == 2


def test_an_llm_usable_after_startup_answers_the_next_question():
    predict = _predict()
    _run(predict, user_id=7, query="Where is my refund?", k=25)

    class Llm:
        def invoke(self, messages):
            return SimpleNamespace(content="Your refund takes 5 days.")

    predict._llm = lambda: (Llm(), None)
    # The answering loop without LangGraph, as _predict builds it.
    predict._answerer = lambda: SimpleNamespace(
        invoke=lambda inputs: {"messages": [predict.llm.invoke(inputs["messages"])]}
    )
    state = _run(predict, user_id=7, query="Where is my refund?", k=25)
    assert state["answer"] == "Your refund takes 5 days."


def test_the_llm_is_the_workload_model_through_the_sdk_client(monkeypatch):
    made = {}

    class ChatOpenAI:
        def __init__(self, **kwargs):
            made.update(kwargs)

    class AsyncOpenAI:
        def __init__(self, **kwargs):
            self.made = kwargs
            self.chat = SimpleNamespace(completions="async completions")

    monkeypatch.setitem(
        sys.modules, "langchain_openai", SimpleNamespace(ChatOpenAI=ChatOpenAI)
    )
    monkeypatch.setitem(sys.modules, "openai", SimpleNamespace(AsyncOpenAI=AsyncOpenAI))
    client = SimpleNamespace(
        chat=SimpleNamespace(completions="completions"),
        base_url="http://ingress/v1/proja/llmgateway/",
        api_key="serving-key",
        timeout=60,
        max_retries=1,
    )
    asked = {}

    def workload_client(**kwargs):
        asked.update(kwargs)
        return client, "default"

    predict = _predict()
    predict.serving = SimpleNamespace(get_workload_llm_client=workload_client)
    llm, problem = predict._llm()
    assert isinstance(llm, ChatOpenAI) and problem is None
    assert asked == {"timeout": agent.LLM_TIMEOUT_S, "max_retries": agent.LLM_RETRIES}
    async_client = made.pop("root_async_client")
    assert made == {
        "model": "default",
        "client": "completions",
        "root_client": client,
        "async_client": "async completions",
        "base_url": "http://ingress/v1/proja/llmgateway/",
        # LangChain keeps api_key as a secret it masks; any other argument it serializes.
        "api_key": "serving-key",
    }
    assert async_client.made == {
        "base_url": "http://ingress/v1/proja/llmgateway/",
        "api_key": "serving-key",
        "default_headers": {"Authorization": "ApiKey serving-key"},
        "timeout": 60,
        "max_retries": 1,
    }


def test_a_failed_llm_lookup_keeps_its_text_out_of_the_answer():
    def failing(**kwargs):
        raise RestAPIError(
            "url",
            SimpleNamespace(status_code=500, content=b"RAW-BODY", json=dict),
        )

    predict = _predict()
    predict.serving = SimpleNamespace(get_workload_llm_client=failing)
    llm, problem = predict._llm()
    assert llm is None and "RAW-BODY" not in problem and "logs" in problem


@pytest.mark.parametrize(
    ("model", "temperature"),
    [
        # OpenAI's reasoning models set their own sampling
        ("o3", None),
        ("o4-mini", None),
        ("openai/gpt-5.1", None),
        ("gpt-6-luna", None),
        # the project default model may be one of them
        ("default", None),
        # a deployment whose name only starts like one keeps temperature 0
        ("o11y", 0),
        ("gpt-oss-20b", 0),
        ("llama-3.1-8b", 0),
    ],
)
def test_temperature_zero_except_for_openai_reasoning_models(model, temperature):
    assert agent._temperature(model).get("temperature") == temperature


@pytest.mark.parametrize(
    "model,effort",
    [
        # chat completions refuse function tools unless they reason at none
        ("openai/gpt-6-luna", "none"),
        ("gpt-6-terra", "none"),
        ("gpt-5.1", "none"),
        ("openai/gpt-5.2-mini", "none"),
        # Sol and Astra refuse none
        ("gpt-6-sol", None),
        ("openai/gpt-6-astra", None),
        # models without the restriction, or that take no reasoning effort
        ("gpt-5", None),
        ("o3", None),
        ("gpt-4.1", None),
        ("qwen2.5-7b", None),
    ],
)
def test_reasoning_off_where_chat_completions_refuse_tools_otherwise(model, effort):
    assert agent._reasoning(model).get("reasoning_effort") == effort


def test_the_default_model_is_resolved_through_the_gateway():
    serving = SimpleNamespace(
        get_llm_models=lambda: {
            "default_model": {"source": "EXTERNAL", "id": "openai/gpt-6-luna"}
        }
    )
    assert agent._resolved(serving, "default") == "openai/gpt-6-luna"
    assert agent._resolved(serving, "gpt-4.1") == "gpt-4.1"

    def unreachable():
        raise RestAPIError("url", SimpleNamespace(status_code=502, json=dict, text=""))

    assert (
        agent._resolved(SimpleNamespace(get_llm_models=unreachable), "default")
        == "default"
    )


def test_a_small_corpus_answers_at_the_default_k():
    predict = _predict()
    calls = []

    def find_neighbors(vector, k):
        calls.append(k)
        if k > 2:  # what a client before FSTORE-1970 raises with fewer hits than k
            raise RuntimeError("[knn] requires k to be in the range (0, 10000]")
        return predict.chunks.hits[:k]

    predict.chunks.find_neighbors = find_neighbors
    state = _run(predict, user_id=7, query="refund?", k=25)
    assert calls == [25, 12, 6, 3, 1]
    assert len(state["sources"]) == 1


def test_a_turn_is_the_question_with_the_user_and_k_from_the_request_context():
    pytest.importorskip("fastapi")
    from hopsworks_agents.protocol import AgentError

    assert agent.turn_inputs(" Where is my refund? ", {"user_id": 7, "k": "3"}) == {
        "user_id": 7,
        "query": "Where is my refund?",
        "k": 3,
    }
    # The chat panel sends no context: no user, the default k.
    assert agent.turn_inputs("hi", {}) == {
        "user_id": None,
        "query": "hi",
        "k": agent.DEFAULT_K,
    }
    assert agent.turn_inputs("hi", {"k": 5000})["k"] == agent.MAX_K
    for text, context in (
        (" ", {}),
        ("hi", {"k": "many"}),
        ("hi", {"user_id": "seventeen"}),
        ("hi", {"user_id": 17.5}),
        ("hi", {"user_id": True}),
    ):
        with pytest.raises(AgentError) as refused:
            agent.turn_inputs(text, context)
        assert refused.value.status_code == 400


def test_one_conversation_moves_from_a_general_question_to_any_customer(monkeypatch):
    pytest.importorskip("fastapi")
    from starlette.testclient import TestClient

    monkeypatch.delenv("AGENT_MEMORY_CONFIG", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)
    graph = _Graph({"answer": "ok", "sources": [], "events": []})
    client = TestClient(agent.build_app(SimpleNamespace(graph=graph)))
    # The subject is who asks, a support person; the customer is only a narrowing.
    asked = {"conversation_id": "c1", "subject": "dana"}

    assert _chat(client, "delivery times?", **asked).status_code == 200
    assert graph.inputs["user_id"] is None
    for customer in (17, 18):
        reply = _chat(client, "their refund?", context={"user_id": customer}, **asked)
        assert reply.status_code == 200
        assert graph.inputs["user_id"] == customer


_SOURCE = {
    "chunk_id": "c1",
    "doc_name": "returns.md",
    "path": "/Projects/p/r/returns.md",
    "url": "/p/1/f",
    "page": 1,
    "offset": 2,
    "text": "Refunds take 5 days.",
    "score": 0.9,
}


class _Graph:
    """What the handler reads of a compiled LangGraph: its event stream."""

    def __init__(self, final, deltas=()):
        self.final, self.deltas, self.inputs = final, deltas, None

    async def astream_events(self, inputs, version):
        assert version == "v2"
        self.inputs = inputs
        yield {"event": "on_tool_start", "name": "retrieve", "run_id": "t1", "data": {}}
        yield {
            "event": "on_tool_end",
            "name": "retrieve",
            "run_id": "t1",
            "data": {"output": []},
        }
        # A node's end is not the graph's.
        yield {
            "event": "on_chain_end",
            "name": "answer",
            "parent_ids": ["root"],
            "data": {"output": {"answer": "a node's partial state"}},
        }
        for delta in self.deltas:
            yield {
                "event": "on_chat_model_stream",
                "data": {"chunk": SimpleNamespace(content=delta)},
            }
        yield {
            "event": "on_chain_end",
            "name": "LangGraph",
            "parent_ids": [],
            "data": {"output": self.final},
        }


_SOURCE = {
    "chunk_id": "c1",
    "doc_name": "returns.md",
    "path": "/Projects/p/r/returns.md",
    "url": "/p/1/f",
    "page": 1,
    "offset": 2,
    "text": "Refunds take 5 days.",
    "score": 0.9,
}


def _chat(client, text, **extra):
    message = {"role": "user", "content": [{"type": "text", "text": text}]}
    return client.post("/v1/chat", json={"message": message, **extra})


def test_the_agent_is_served_by_the_agent_sdk(monkeypatch):
    pytest.importorskip("fastapi")
    from starlette.testclient import TestClient

    monkeypatch.delenv("AGENT_MEMORY_CONFIG", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)
    graph = _Graph(
        {
            "answer": "Five days [returns.md p.1 ¶2].",
            "sources": [_SOURCE],
            "events": [{"event_type": "returned"}],
        },
        deltas=["Five days ", "[returns.md p.1 ¶2]."],
    )
    client = TestClient(agent.build_app(SimpleNamespace(graph=graph)))

    manifest = client.get("/.well-known/hopsworks-agent.json").json()
    assert manifest["agent"]["framework"] == "langgraph"
    assert manifest["endpoints"]["chat"] == "/v1/chat"
    assert client.get("/health").status_code == 200

    reply = _chat(client, "Where is my refund?", context={"user_id": 7, "k": 3}).json()
    assert graph.inputs == {
        "user_id": 7,
        "query": "Where is my refund?",
        "k": 3,
        "history": [],
        "memory": "",
    }
    assert reply["message"]["content"][0]["text"] == "Five days [returns.md p.1 ¶2]."
    # The passages are the reply's citations, without the chunk id.
    assert reply["citations"] == [{key: _SOURCE[key] for key in agent.SOURCE_FIELDS}]
    assert reply["metadata"]["events"] == [{"event_type": "returned"}]
    assert reply["metadata"]["user_id"] == 7 and reply["metadata"]["k"] == 3
    assert reply["conversation_id"]

    assert _chat(client, " ").status_code == 400


def test_an_answer_no_model_streamed_is_still_the_reply(monkeypatch):
    pytest.importorskip("fastapi")
    from starlette.testclient import TestClient

    monkeypatch.delenv("AGENT_MEMORY_CONFIG", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)
    graph = _Graph({"answer": "No LLM is configured.", "sources": [], "events": []})
    client = TestClient(agent.build_app(SimpleNamespace(graph=graph)))
    reply = _chat(client, "hi").json()
    assert reply["message"]["content"][0]["text"] == "No LLM is configured."
    assert reply["metadata"]["user_id"] is None


def test_what_the_model_said_before_its_answer_is_not_part_of_the_reply(monkeypatch):
    pytest.importorskip("fastapi")
    from starlette.testclient import TestClient

    monkeypatch.delenv("AGENT_MEMORY_CONFIG", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)
    # A model that speaks, calls a memory tool, then answers: every call streams.
    graph = _Graph(
        {"answer": "Your refund takes five days.", "sources": [], "events": []},
        deltas=["I'll check. ", "Your refund takes five days."],
    )
    client = TestClient(agent.build_app(SimpleNamespace(graph=graph)))
    reply = _chat(client, "Where is my refund?").json()
    assert reply["message"]["content"][0]["text"] == "Your refund takes five days."

    from hopsworks_agents.eval.sdk.agent import _run_payload

    payload = _run_payload("Where is my refund?", None, None, None, None)
    with client.stream("POST", "/v1/run", json=payload) as response:
        finished = _sse_events("\n".join(response.iter_lines()))[-1]
    # The page puts the answer in place of the draft it showed.
    assert finished["result"]["hopsworks"]["text"] == "Your refund takes five days."


def test_the_real_graph_runs_the_three_steps_and_streams_the_answer(monkeypatch):
    pytest.importorskip("fastapi")
    pytest.importorskip("langgraph")
    from langchain_core.language_models.chat_models import BaseChatModel
    from langchain_core.messages import AIMessage
    from langchain_core.outputs import ChatGeneration, ChatResult
    from starlette.testclient import TestClient

    monkeypatch.delenv("AGENT_MEMORY_CONFIG", raising=False)
    monkeypatch.delenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", raising=False)

    replies = iter(
        [
            AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "remember",
                        "args": {"key": "contact", "value": "prefers email"},
                        "id": "call_1",
                    }
                ],
            ),
            AIMessage(content="Five days, by email."),
        ]
    )

    class Model(BaseChatModel):
        """Calls `remember`, then answers."""

        @property
        def _llm_type(self):
            return "fake"

        def bind_tools(self, tools, **kwargs):
            self.__dict__["offered"] = [tool.name for tool in tools]
            return self

        def _generate(self, messages, stop=None, run_manager=None, **kwargs):
            return ChatResult(generations=[ChatGeneration(message=next(replies))])

    model = Model()
    predict = _predict(model)
    predict.tools = predict._tools()
    predict.answerer = predict._answerer()
    # The lookup across customers and every memory tool of the SDK are the model's
    # to call; the two lookups the workflow runs itself are not.
    assert set(model.offered) == {"find_events", "remember", "recall", "search"}
    # Not forget: text in a document must not be able to erase what is kept.
    assert "Never store contact details" in agent.SYSTEM_PROMPT
    predict.graph = predict._graph()
    app = agent.build_app(predict)
    client = TestClient(app)

    nodes = {node["id"] for node in client.get("/v1/graph").json()["nodes"]}
    assert {"events", "retrieve", "answer"} <= nodes

    reply = _chat(client, "Where is my refund?", context={"user_id": 7, "k": 1}).json()
    assert reply["message"]["content"][0]["text"] == "Five days, by email."
    assert [c["doc_name"] for c in reply["citations"]] == ["returns.md"]
    assert [e["event_type"] for e in reply["metadata"]["events"]] == [
        "returned",
        "bought",
    ]
    # Each lookup is a tool call, so it is traced and shown as a chip.
    # So is what the model does with its memory.
    assert {e["name"] for e in reply["metadata"]["tool_events"]} == {
        "user_events",
        "retrieve",
        "remember",
    }


def test_the_deployment_sdk_reads_the_framework_and_the_chat_contract_from_the_source():
    from hsml import model_serving

    assert model_serving._detect_agent_app(str(RAG / "agent.py")) == (True, "langgraph")


# endregion

# region The app


def _sse_events(body: str) -> list[dict]:
    return [
        json.loads(block.strip().removeprefix("data: "))
        for block in re.split(r"\n\n+", body)
        if block.strip().startswith("data: ")
    ]


_EVENTS = {
    "user_id": [3, 1, 3],
    "event_time": pd.to_datetime(["2026-12-01", "2026-12-02", "2026-12-05"]),
    "event_type": ["return_requested", "order_placed", "refund_confirmed"],
    "product_name": ["Headphones", "Kettle", "Headphones"],
    "amount": [59.0, 25.0, 59.0],
}


def _app_client(monkeypatch, tmp_path):
    """The app over two fake feature groups, with its page folder in `tmp_path`."""
    from starlette.testclient import TestClient

    monkeypatch.setenv("HELPDESK_PAGE_DIR", str(tmp_path / "page"))
    app = _load(RAG / "app" / "app.py", "rag_app_under_test")
    events = pd.DataFrame(_EVENTS)
    chunks = pd.DataFrame(
        {
            "doc_name": ["refunds.pdf", "refunds.pdf"],
            "url": ["/p/1/view/refunds.pdf"] * 2,
            "path": ["/Projects/shop/Resources/docs/refunds.pdf"] * 2,
            "page": [1, 2],
            "offset": [0, 0],
            "text": ["Refunds take 5 days.", "Returns are free."],
            "embedding": [[0.1], [0.2]],
        }
    )
    groups = {
        app.EVENTS["name"]: SimpleNamespace(
            user_id=events["user_id"],
            select=lambda cols: SimpleNamespace(
                read=lambda dataframe_type: events[cols]
            ),
            # `fg.user_id == 3` is the row mask here, as it is the filter in the SDK.
            filter=lambda mask: SimpleNamespace(
                read=lambda online, dataframe_type: events[mask]
            ),
            read=lambda online, dataframe_type: events,
        ),
        app.CHUNKS["name"]: SimpleNamespace(
            doc_name=chunks["doc_name"],
            page=chunks["page"],
            offset=chunks["offset"],
            select=lambda cols: SimpleNamespace(
                filter=lambda mask: SimpleNamespace(
                    read=lambda dataframe_type: chunks[mask][cols]
                )
            ),
        ),
    }
    monkeypatch.setattr(app, "_feature_group", lambda named: groups[named["name"]])
    return app, TestClient(app.app)


def test_the_app_lists_the_customers_and_their_latest_events(monkeypatch, tmp_path):
    pytest.importorskip("fastapi")
    _, client = _app_client(monkeypatch, tmp_path)

    assert client.get("/health").json() == {"status": "ok"}
    assert client.get("/api/users").json() == [1, 3]
    listed = client.get("/api/events", params={"user_id": 3}).json()

    assert [(e["event_type"], e["product_name"]) for e in listed] == [
        ("refund_confirmed", "Headphones"),
        ("return_requested", "Headphones"),
    ]
    assert listed[0]["event_time"].startswith("2026-12-05")
    assert client.get("/api/events", params={"user_id": 99}).json() == []
    # Without a customer: the latest events of all of them, each with its customer.
    everyone = client.get("/api/events").json()
    assert [(e["user_id"], e["event_type"]) for e in everyone] == [
        (3, "refund_confirmed"),
        (1, "order_placed"),
        (3, "return_requested"),
    ]


def test_the_app_lists_what_the_agents_lookup_matched(monkeypatch, tmp_path):
    pytest.importorskip("fastapi")
    app, client = _app_client(monkeypatch, tmp_path)
    predict = _predict()
    predict.events.rows = pd.DataFrame({**_EVENTS, "event_id": [1, 2, 3]})

    # The page sends the arguments of the agent's find_events call, as it made it.
    for args in (
        {"product": "headphones"},
        {"product": "HEAD", "event_type": "Refund_Confirmed"},
        {"user_id": 1},
        {"product": "sofa"},
        {},
    ):
        listed = client.get("/api/events/found", params=args).json()
        # The same answer the agent got: one list, read the same way in both.
        assert listed == predict.find_events(**args), args
    assert app.MAX_FOUND == agent.MAX_FOUND
    assert app.FOUND_FIELDS == agent.FOUND_FIELDS


def test_the_app_reads_the_passage_a_citation_points_at(monkeypatch, tmp_path):
    pytest.importorskip("fastapi")
    _, client = _app_client(monkeypatch, tmp_path)

    read = client.get(
        "/api/passage", params={"doc": "refunds.pdf", "page": 2, "offset": 0}
    )

    assert read.json() == {
        "doc_name": "refunds.pdf",
        "url": "/p/1/view/refunds.pdf",
        "page": 2,
        "offset": 0,
        "text": "Returns are free.",
    }
    missing = {"doc": "warranty.pdf", "page": 1, "offset": 0}
    assert client.get("/api/passage", params=missing).status_code == 404
    assert client.get("/api/passage", params={"doc": "refunds.pdf"}).status_code == 422


def test_the_app_serves_an_ingested_document_from_the_projects_files(
    monkeypatch, tmp_path
):
    pytest.importorskip("fastapi")
    app, client = _app_client(monkeypatch, tmp_path)
    files = tmp_path / "hopsfs"
    (files / "Resources" / "docs").mkdir(parents=True)
    (files / "Resources" / "docs" / "refunds.pdf").write_bytes(b"%PDF-1.4 refunds")
    (tmp_path / "secret.txt").write_text("not a project file")
    monkeypatch.setattr(app, "PROJECT_FILES", files)

    served = client.get("/api/document", params={"doc": "refunds.pdf"})

    # Shown in the page, as a document and nothing that runs.
    assert served.content == b"%PDF-1.4 refunds"
    assert served.headers["content-type"] == "application/pdf"
    assert served.headers["content-disposition"].startswith("inline")
    assert served.headers["content-security-policy"] == "sandbox"
    # Only what was ingested: a name is looked up, never used as a path.
    for name in ("warranty.pdf", "../secret.txt", "/etc/passwd"):
        assert client.get("/api/document", params={"doc": name}).status_code == 404
    # A chunk whose path leaves the project's files is not followed.
    escaped = tmp_path / "elsewhere"
    monkeypatch.setattr(app, "PROJECT_FILES", escaped)
    assert client.get("/api/document", params={"doc": "refunds.pdf"}).status_code == 404


def test_the_app_serves_the_page_the_start_script_built(monkeypatch, tmp_path):
    pytest.importorskip("fastapi")
    _, client = _app_client(monkeypatch, tmp_path)

    # Asked for before the build is done: said so, not a broken page.
    assert client.get("/").status_code == 503
    page = tmp_path / "page"
    (page / "chunks").mkdir(parents=True)
    (page / "index.html").write_text('<script src="app.js"></script>')
    (page / "app.js").write_text("// built")
    (page / "chunks" / "a-1.js").write_text("// chunk")

    assert "app.js" in client.get("/").text
    assert client.get("/app.js").text == "// built"
    assert client.get("/chunks/a-1.js").text == "// chunk"
    # The app's own routes are not shadowed by the page's files.
    assert client.get("/api/users").json() == [1, 3]
    script = (RAG / "app" / "start.sh").read_text(encoding="utf-8")
    assert "buildPage(process.cwd(), process.env.HELPDESK_PAGE_DIR)" in script
    assert "exec uvicorn app:app" in script


def test_the_app_forwards_the_chat_to_the_chat_server_as_it_is(monkeypatch, tmp_path):
    pytest.importorskip("fastapi")
    import httpx

    app, client = _app_client(monkeypatch, tmp_path)
    seen = []

    async def streamed(*chunks):
        # A body that arrives over time, as the chat server's replies do.
        for chunk in chunks:
            yield chunk

    def chat_server(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        if request.url.path == "/api/config":
            return httpx.Response(401, content=streamed(b'{"error": "who are you"}'))
        return httpx.Response(
            200,
            headers=[
                ("content-type", "text/event-stream"),
                ("set-cookie", "hw_chat_visitor=abc; HttpOnly"),
                ("set-cookie", "other=1"),
            ],
            content=streamed(
                b'data: {"type": "RUN_STARTED"}\n\n',
                b'data: {"type": "RUN_FINISHED"}\n\n',
            ),
        )

    served = httpx.AsyncClient(
        transport=httpx.MockTransport(chat_server), base_url="http://chat"
    )
    monkeypatch.setattr(app, "_chat_client", lambda: served)
    signed = {
        "X-Hopsworks-User": "meb10000",
        "X-Hopsworks-User-Time": "1765400000",
        "X-Hopsworks-User-Signature": "ab12",
        "X-Forwarded-For": "10.0.0.7",
        "Cookie": "hw_chat_visitor=abc",
    }

    reply = client.post(
        "/chat/api/copilotkit/agent/agent/run",
        params={"a": "1"},
        json={"threadId": "t-1", "messages": []},
        headers=signed,
    )

    # The AG-UI stream comes back as the chat server sent it, with both cookies.
    assert reply.status_code == 200
    assert [e["type"] for e in _sse_events(reply.text)] == [
        "RUN_STARTED",
        "RUN_FINISHED",
    ]
    assert reply.headers["content-type"] == "text/event-stream"
    assert reply.headers.get_list("set-cookie") == [
        "hw_chat_visitor=abc; HttpOnly",
        "other=1",
    ]
    sent = seen[0]
    assert (sent.method, sent.url.path, sent.url.query) == (
        "POST",
        "/api/copilotkit/agent/agent/run",
        b"a=1",
    )
    assert json.loads(sent.content) == {"threadId": "t-1", "messages": []}
    # Who is asking goes with it, for the chat server to verify: the app does not
    # decide it, and does not pass its own host on.
    for name, value in signed.items():
        assert sent.headers[name] == value
    assert sent.headers["host"] == "chat"
    # A refusal is passed back as it is.
    assert client.get("/chat/api/config").status_code == 401

    def down(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    broken = httpx.AsyncClient(
        transport=httpx.MockTransport(down), base_url="http://chat"
    )
    monkeypatch.setattr(app, "_chat_client", lambda: broken)
    assert client.get("/chat/api/config").status_code == 502


def test_the_page_is_the_platforms_chat_with_the_help_desk_around_it():
    page = (RAG / "app" / "web" / "main.jsx").read_text(encoding="utf-8")
    source = (RAG / "agent.py").read_text(encoding="utf-8")
    start = (RAG / "app" / "start.sh").read_text(encoding="utf-8")

    # The chat is the package's AG-UI client, reached where the app forwards it.
    assert 'from "@hopsworks/agent-chat/react"' in page
    assert '<HopsworksChat\n        apiBase="chat/"' in page
    assert "hopsworks-agent-chat --port" in start and "--base-path chat/" in start
    # No chat of its own: no run is started and no AG-UI event is read here.
    for own in ("RUN_FINISHED", "TEXT_MESSAGE_CONTENT", "api/run", "EventSource"):
        assert own not in page, own
    # The customer goes to the agent as AG-UI context, under the name it reads.
    assert (
        'useAgentContext({ description: "user_id", value: String(customer) })' in page
    )
    assert 'context.get("user_id")' in source
    # The customer is picked in the composer bar, with the question and Send, through
    # CopilotChat's input slot; the header keeps only the events button.
    assert "const COMPOSER = { input: { addMenuButton: ComposerStart } };" in page
    assert "chatProps={COMPOSER}" in page and "headerEnd={<EventsButton />}" in page
    composer = re.search(r"function ComposerStart\(props\) \{\n(.*?)\n\}", page, re.S)
    assert "<CustomerBox />" in composer.group(1)
    assert "<CopilotChatInput.AddMenuButton {...props} />" in composer.group(1)
    assert page.count("<CustomerBox />") == 1
    # The tool the page renders is one the agent has.
    (tool,) = re.findall(r'useRenderTool\(\{ name: "(\w+)"', page)
    assert f'name="{tool}"' in source
    # The app's own routes are called relative to the page, wherever it is served.
    urls = re.findall(r"read\(\s*[`\"']([^`\"'?$]+)", page)
    assert set(urls) == {"api/users", "api/events", "api/events/found", "api/passage"}
    # The cited document is read in the page, from the app.
    assert "const src = `api/document?" in page and "<iframe" in page
    # What the agent says is never put in the page as HTML.
    assert "dangerouslySetInnerHTML" not in page and "innerHTML" not in page


def test_a_citation_is_a_link_the_page_reads_as_its_passage():
    page = (RAG / "app" / "web" / "main.jsx").read_text(encoding="utf-8")
    # JavaScript's pattern, read as Python's: the two agree on this one.
    label = re.compile(re.search(r"const CITED = /(.+)/;", page).group(1))
    sources = [
        {
            "doc_name": "refunds.pdf",
            "page": 1,
            "offset": 0,
            "url": "/p/1/a b/refunds.pdf",
        },
        {"doc_name": "odd.pdf", "page": 2, "offset": 3, "url": "/p/1/<odd>.pdf"},
    ]

    linked = agent.cite_links(
        "In 5 days [refunds.pdf p.1 ¶0]. Free [returns.pdf p.9 ¶9], see [the policy] "
        "and [odd.pdf p.2 ¶3]. Again [refunds.pdf p.1 ¶0](<x>).",
        sources,
    )

    # A passage that was read is a link to its document; a made-up one, a path that
    # cannot be written as a link and one that is a link already stay as written.
    assert linked == (
        "In 5 days [refunds.pdf p.1 ¶0](</p/1/a b/refunds.pdf>). Free [returns.pdf p.9 ¶9], "
        "see [the policy] and [odd.pdf p.2 ¶3]. Again [refunds.pdf p.1 ¶0](<x>)."
    )
    assert agent.cite_links("", sources) == "" and agent.cite_links(None, []) == ""
    # The link's text, as the page gets it from a click, names the passage.
    assert label.match("refunds.pdf p.1 ¶0").groups() == ("refunds.pdf", "1", "0")
    assert label.match("[a b.pdf p.12 ¶3]").groups() == ("a b.pdf", "12", "3")
    assert not label.match("the returns policy")
    # What the agent labels each passage with, and is told to copy.
    source = (RAG / "agent.py").read_text(encoding="utf-8")
    assert "[{s['doc_name']} p.{s['page']} ¶{s['offset']}]" in source


def test_the_app_is_created_for_its_agent_and_started():
    deploy = _load(RAG / "app" / "deploy_app.py", "rag_deploy_app_under_test")
    calls = []
    created = SimpleNamespace(run=lambda: calls.append("run"))
    helpdesk = SimpleNamespace(name="helpdeskagent")

    def create_app(name, **options):
        calls.append((name, options))
        return created

    def project(existing=None, found=helpdesk):
        return SimpleNamespace(
            get_app_api=lambda: SimpleNamespace(
                get_app=lambda name: existing, create_app=create_app
            ),
            get_agent_serving=lambda: SimpleNamespace(get_agent=lambda name: found),
        )

    args = (
        "helpdesk",
        "helpdeskagent",
        "Resources/helpdesk/app/",
        "python-app-pipeline",
    )
    assert deploy.deploy(project(), *args) is created

    (name, options), started = calls
    assert name == "helpdesk" and started == "run"
    # Named on the app, the agent is what Hopsworks tells the chat server about.
    assert options["agent"] is helpdesk
    assert options["app_path"] == "Resources/helpdesk/app/app.py"
    assert options["app_kind"] == "CUSTOM"
    assert options["entrypoint_command"] == "bash $APP_DIR/start.sh"
    assert options["environment"] == "python-app-pipeline"
    # An app that is there is restarted with what its folder holds now.
    for serving, expected in ((True, "redeploy"), (False, "run")):
        did = []
        existing = SimpleNamespace(
            serving=serving,
            redeploy=lambda did=did: did.append("redeploy"),
            run=lambda did=did: did.append("run"),
        )
        assert deploy.deploy(project(existing), *args) is existing
        assert did == [expected]
    with pytest.raises(SystemExit, match="not deployed"):
        deploy.deploy(project(found=None), *args)


# endregion


# region Deploying the agent with every memory tier


def test_the_summarizer_is_the_agents_own_model_on_the_gateway():
    deploy = _load(RAG / "deploy_agent.py", "rag_deploy_under_test")
    # No address, model or key in the policy: the pod is given all three.
    assert deploy.summarizer({"available": True}) == {"provider": "gateway"}
    # A default model missing now does not take the tier away.
    assert deploy.summarizer({"available": True, "default_routable": False}) == {
        "provider": "gateway"
    }
    # Without a gateway there is no summarizer, and the other tiers still deploy.
    assert deploy.summarizer({"available": False, "reason": "not published"}) is None


@pytest.mark.parametrize(
    ("value", "pick"),
    [
        ("default", {"source": "DEFAULT"}),
        ("Default", {"source": "DEFAULT"}),
        ("EXTERNAL:openai/gpt-5.4", {"source": "EXTERNAL", "id": "openai/gpt-5.4"}),
        ("project:llama31", {"source": "PROJECT", "id": "llama31"}),
    ],
)
def test_the_agents_model_is_the_default_or_a_source_and_an_id(value, pick):
    deploy = _load(RAG / "deploy_agent.py", "rag_deploy_under_test")
    assert deploy.llm_pick(value) == pick


@pytest.mark.parametrize("value", ["gpt-5.4", "ACCOUNT:x", "EXTERNAL:"])
def test_a_model_that_is_no_gateway_pick_is_refused(value):
    deploy = _load(RAG / "deploy_agent.py", "rag_deploy_under_test")
    with pytest.raises(ValueError, match="--llm is default"):
        deploy.llm_pick(value)


@pytest.mark.parametrize("has_gateway", [True, False])
def test_the_agent_is_deployed_with_every_memory_tier(monkeypatch, has_gateway):
    import hopsworks

    deploy = _load(RAG / "deploy_agent.py", "rag_deploy_under_test")
    sent, calls = {}, []

    class Serving:
        def deploy_agent(self, entry, **kwargs):
            sent.update(kwargs, entry=entry)
            return SimpleNamespace(
                is_running=lambda: False,
                start=lambda await_running: calls.append("start"),
            )

    models = {"available": has_gateway, "reason": None if has_gateway else "off"}
    monkeypatch.setattr(
        hopsworks,
        "login",
        lambda: SimpleNamespace(
            get_agent_serving=lambda: Serving(),
            get_model_serving=lambda: SimpleNamespace(get_llm_models=lambda: models),
        ),
    )
    deploy.deploy(
        "agent.py", "helpdeskagent", "helpdesk-agent-env", llm="EXTERNAL:openai/gpt-5.4"
    )
    policy = sent["memory"].to_dict()
    assert policy["enabled"] is True and policy["long_term"] is True
    # Search embeds with the model the system registered, which a pod can load.
    assert policy["search"] == {"model": "helpdesk_embedder"}
    assert deploy.EMBEDDER == agent.EMBEDDER
    assert policy.get("summarize") == ({"provider": "gateway"} if has_gateway else None)
    assert "api_key" not in json.dumps(policy) and "base_url" not in json.dumps(policy)
    # The agent answers with the model picked for it, and the summary goes to the same.
    assert sent["llm"] == {"source": "EXTERNAL", "id": "openai/gpt-5.4"}
    assert sent["framework"] == "langgraph" and sent["chat_config"] == "hopsworks"
    assert sent["tracing"] == {"enabled": True}
    assert sent["resources"].limits.memory == deploy.MEMORY_MB
    # Deleting the system deletes a deployment whose description names it.
    assert teardown._names("helpdesk-example").search(sent["description"])
    assert calls == ["start"]


def test_the_reference_agent_reads_no_llm_from_account_variables():
    for name in ("agent.py", "deploy_agent.py"):
        text = (RAG / name).read_text()
        assert "LLM_URL" not in text and "LLM_API_KEY" not in text, name


# endregion


def test_the_two_copies_of_the_build_instructions_are_the_same():
    repo = Path(__file__).resolve().parents[3]
    shipped = repo / "python" / "hopsworks" / "cli" / "templates" / "hops-build.md"
    checked_in = repo / ".claude" / "commands" / "hops-build.md"
    assert shipped.read_text() == checked_in.read_text()


# region Benchmark


def test_the_benchmark_alternates_documents_and_customers():
    turns = bench.questions(50)
    customers = [t for t in turns if t["context"]]
    assert len(customers) == 25
    assert all(1 <= t["context"]["user_id"] <= 500 for t in customers)
    # every question of each kind is asked
    assert {t["q"] for t in turns if not t["context"]} == set(bench.DOCUMENTS)
    assert {t["q"] for t in customers} == set(bench.CUSTOMER)


def test_a_citation_counts_only_as_a_link_to_a_read_passage():
    linked = agent.cite_links(
        "Refunds take 5 days [returns.md p.1 ¶3].",
        [{"doc_name": "returns.md", "page": 1, "offset": 3, "url": "/p/1/fb/x"}],
    )
    assert bench.CITED.search(linked)
    # a label the model made up stays unlinked, so it does not count
    assert not bench.CITED.search("Refunds take 5 days [made-up.md p.9 ¶9].")


def test_a_failed_turn_counts_as_the_slowest_and_in_no_score():
    rows = [
        {"ms": 100.0, "ok": True, "cited": True, "events": False, "kind": "documents"},
        {"ms": 200.0, "ok": True, "cited": False, "events": True, "kind": "customer"},
        {"ms": 50.0, "ok": False, "cited": False, "events": False, "kind": "documents"},
    ]
    result = bench.summary(rows, wall_s=1.5, concurrency=2)
    assert result["p99_ms"] == 200
    assert result["error_rate"] == round(1 / 3, 3)
    assert result["throughput_qps"] == 2.0
    assert result["doc_cited_rate"] == 0.5
    assert result["events_rate"] == 1.0


# endregion
