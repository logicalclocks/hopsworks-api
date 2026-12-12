"""What an agent publishes for Prometheus: the histogram the deployment dashboard reads."""

import asyncio
import sys
import types
import uuid

import httpx
import pytest
from a2a.client import A2ACardResolver, ClientConfig, ClientFactory
from a2a.types import (
    GetTaskRequest,
    Message,
    Part,
    Role,
    SendMessageConfiguration,
    SendMessageRequest,
)
from a2a.utils.constants import TransportProtocol
from fastapi import FastAPI
from fastapi.testclient import TestClient
from hopsworks_agents.protocol import AgentApp, AgentResponse
from hopsworks_agents.protocol import metrics as request_metrics
from hopsworks_agents.protocol.a2a import A2AConfig


# The agent image has prometheus_client; an environment without it serves no
# metrics, and has nothing here to test.
prometheus_client = pytest.importorskip("prometheus_client")
parser = pytest.importorskip("prometheus_client.parser")

BASE = "http://agent.test"


def build(name=None, a2a=False, **kwargs):
    # the series live in the process, so every test reads its own
    name = name or f"agent-{uuid.uuid4().hex}"
    app = AgentApp(name=name, a2a=a2a, **kwargs)

    @app.chat
    async def chat(request):
        if request.text == "fail":
            raise RuntimeError("the model is down")
        return AgentResponse.text("hello")

    @app.stream
    async def stream(request):
        yield "hel"
        yield "lo"

    return app, name


def message(text="hi"):
    return {"message": {"role": "user", "content": [{"type": "text", "text": text}]}}


def run_input():
    return {
        "threadId": "t1",
        "runId": "r1",
        "state": {},
        "messages": [{"id": "m1", "role": "user", "content": "hi"}],
        "tools": [],
        "context": [],
        "forwardedProps": {},
    }


def samples(client, name, histogram=request_metrics.REQUEST_SECONDS):
    """One of the agent's histograms as {sample name or (bucket, le): value}."""
    reply = client.get("/metrics")
    assert reply.status_code == 200
    found = {}
    for family in parser.text_string_to_metric_families(reply.text):
        if family.name != histogram:
            continue
        for sample in family.samples:
            if sample.labels.get("model_name") != name:
                continue
            if "le" in sample.labels:
                found[("bucket", sample.labels["le"])] = sample.value
            else:
                found[sample.name[len(histogram) :]] = sample.value
    return found


def count(client, name):
    return samples(client, name).get("_count")


def bounds(found):
    return sorted(float(key[1]) for key in found if isinstance(key, tuple))


async def a2a_client(app, binding, *, streaming=False):
    http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url=BASE)
    card = await A2ACardResolver(http, BASE).get_agent_card()
    config = ClientConfig(httpx_client=http, streaming=streaming)
    config.supported_protocol_bindings = [binding]
    return ClientFactory(config).create(card)


def a2a_message(text):
    return SendMessageRequest(
        message=Message(
            role=Role.ROLE_USER, message_id=f"m-{text}", parts=[Part(text=text)]
        ),
        configuration=SendMessageConfiguration(),
    )


class TestExposition:
    def test_an_agent_that_served_nothing_publishes_a_zero_series(self):
        app, name = build()
        found = samples(TestClient(app), name)
        assert found["_count"] == 0
        assert found["_sum"] == 0
        assert found[("bucket", "+Inf")] == 0
        agent = samples(TestClient(app), name, request_metrics.AGENT_REQUEST_SECONDS)
        assert agent["_count"] == 0

    def test_the_reply_is_the_prometheus_text_format(self):
        app, _ = build()
        reply = TestClient(app).get("/metrics")
        assert reply.headers["content-type"].startswith("text/plain")

    def test_the_route_stays_out_of_the_openapi_document(self):
        app, _ = build()
        assert "/metrics" not in TestClient(app).get("/openapi.json").json()["paths"]

    def test_a_private_agent_is_scraped_without_naming_a_caller(self):
        app, name = build(memory_routes=False)
        assert count(TestClient(app), name) == 0

    def test_the_deployment_name_labels_the_series(self, monkeypatch):
        deployment = f"deployment-{uuid.uuid4().hex}"
        monkeypatch.setenv("DEPLOYMENT_NAME", deployment)
        app, name = build()
        client = TestClient(app)
        client.post("/v1/chat", json=message())
        assert count(client, deployment) == 1
        assert count(client, name) is None

    def test_without_prometheus_client_there_is_no_route_and_turns_still_work(
        self, monkeypatch
    ):
        monkeypatch.setattr(request_metrics, "_register", lambda: False)
        app, _ = build()
        client = TestClient(app)
        assert client.get("/metrics").status_code == 404
        assert client.post("/v1/chat", json=message()).status_code == 200


class TestWhatIsTimed:
    def test_a_chat_turn_is_counted_once(self):
        app, name = build()
        client = TestClient(app)
        assert client.post("/v1/chat", json=message()).status_code == 200
        found = samples(client, name)
        assert found["_count"] == 1
        assert found["_sum"] > 0
        assert found[("bucket", "+Inf")] == 1

    def test_a_streamed_run_is_counted_once(self):
        app, name = build()
        client = TestClient(app)
        reply = client.post("/v1/run", json=run_input())
        assert reply.status_code == 200
        assert "RUN_FINISHED" in reply.text
        assert count(client, name) == 1

    def test_a_turn_that_fails_is_counted(self):
        app, name = build()
        client = TestClient(app, raise_server_exceptions=False)
        assert client.post("/v1/chat", json=message("fail")).status_code >= 500
        assert count(client, name) == 1

    def test_a_request_refused_before_its_route_is_counted(self):
        app, name = build(
            attachment_limits={
                "max_request_bytes": 4096,
                "max_total_bytes": 1024,
                "max_file_bytes": 512,
            }
        )
        client = TestClient(app)
        assert client.post("/v1/chat", json=message("x" * 8192)).status_code == 413
        assert count(client, name) == 1

    def test_probes_scrapes_and_reads_are_not_counted(self):
        app, name = build()
        client = TestClient(app)
        for path in ("/health", "/ready", "/.well-known/hopsworks-agent.json"):
            client.get(path)
        client.get("/metrics")
        assert count(client, name) == 0

    @pytest.mark.parametrize(
        "method, path, timed",
        [
            ("POST", "/v1/chat", True),
            ("POST", "/v1/run", True),
            # A2A is timed where a message is handled, not by its path
            ("POST", "/a2a", False),
            ("POST", "/a2a/rest/v1/message:send", False),
            ("POST", "/a2a/rest/v1/tasks/t1:cancel", False),
            ("GET", "/a2a/rest/v1/tasks/t1", False),
            ("POST", "/v1/feedback", False),
            ("GET", "/v1/conversations", False),
            ("OPTIONS", "/v1/chat", False),
        ],
    )
    def test_which_requests_are_turns(self, method, path, timed):
        assert request_metrics._is_turn({"method": method, "path": path}) is timed

    def test_a_mounted_agent_counts_its_turns(self):
        app, name = build()
        outer = FastAPI()
        outer.mount("/assistant", app)
        client = TestClient(outer)
        assert client.post("/assistant/v1/chat", json=message()).status_code == 200
        assert count(TestClient(app), name) == 1


class TestA2A:
    """A message is a turn over every binding; reading its task is not."""

    @pytest.mark.parametrize(
        "binding", [TransportProtocol.JSONRPC, TransportProtocol.HTTP_JSON]
    )
    def test_a_message_is_one_turn_and_reading_its_task_none(self, binding):
        app, name = build(a2a=A2AConfig(task_store="memory"))

        async def scenario():
            client = await a2a_client(app, binding)
            events = [e async for e in client.send_message(a2a_message("hi"))]
            task = events[-1].task
            for _ in range(3):
                await client.get_task(GetTaskRequest(id=task.id))

        asyncio.run(scenario())
        assert count(TestClient(app), name) == 1

    @pytest.mark.parametrize(
        "binding", [TransportProtocol.JSONRPC, TransportProtocol.HTTP_JSON]
    )
    def test_a_streamed_message_is_one_turn(self, binding):
        app, name = build(a2a=A2AConfig(task_store="memory"))

        async def scenario():
            client = await a2a_client(app, binding, streaming=True)
            assert [e async for e in client.send_message(a2a_message("hi"))]

        asyncio.run(scenario())
        assert count(TestClient(app), name) == 1

    def test_the_agent_card_is_not_a_turn(self):
        app, name = build(a2a=A2AConfig(task_store="memory"))
        client = TestClient(app)
        assert client.get("/.well-known/agent-card.json").status_code == 200
        assert count(client, name) == 0


class TestBuckets:
    def test_the_shared_histogram_has_the_bounds_kserve_publishes(self):
        # Grafana sums the buckets of predictors and agents by `le`: other
        # bounds here would make that sum an invalid distribution.
        app, name = build()
        found = samples(TestClient(app), name)
        assert bounds(found) == sorted(prometheus_client.Histogram.DEFAULT_BUCKETS)

    def test_the_agent_histogram_reaches_ten_minutes(self):
        app, name = build()
        found = samples(TestClient(app), name, request_metrics.AGENT_REQUEST_SECONDS)
        assert found["_count"] == 0
        assert max(b for b in bounds(found) if b != float("inf")) == 600

    def test_a_duration_lands_in_its_bucket_and_every_wider_one(self):
        app, name = build()
        for seconds in (0.3, 45, 4000):
            request_metrics._observe(name, seconds)
        client = TestClient(app)
        shared = samples(client, name)
        assert shared[("bucket", "0.25")] == 0
        assert shared[("bucket", "0.5")] == 1
        assert shared[("bucket", "10.0")] == 1
        assert shared[("bucket", "+Inf")] == 3
        assert shared["_sum"] == pytest.approx(4045.3)
        agent = samples(client, name, request_metrics.AGENT_REQUEST_SECONDS)
        assert agent[("bucket", "0.25")] == 0
        assert agent[("bucket", "0.5")] == 1
        assert agent[("bucket", "60.0")] == 2
        assert agent[("bucket", "600.0")] == 2
        assert agent[("bucket", "+Inf")] == 3
        assert agent["_sum"] == pytest.approx(4045.3)

    def test_a_turn_goes_into_both_histograms(self):
        app, name = build()
        client = TestClient(app)
        client.post("/v1/chat", json=message())
        assert count(client, name) == 1
        agent = samples(client, name, request_metrics.AGENT_REQUEST_SECONDS)
        assert agent["_count"] == 1


@pytest.fixture
def kserve_histogram(monkeypatch):
    """KServe's histogram as `import kserve` leaves it: in the default registry, by this name."""
    histogram = prometheus_client.Histogram(
        "request_predict_seconds", "predict request latency", ["model_name"]
    )
    module = types.ModuleType("kserve.metrics")
    module.PREDICT_HIST_TIME = histogram
    monkeypatch.setitem(sys.modules, "kserve.metrics", module)
    yield histogram
    prometheus_client.REGISTRY.unregister(histogram)


class TestWithKServeLoaded:
    """One process, two publishers of `request_predict_seconds`: the family has one owner."""

    def test_kserve_loads_after_the_agent_without_a_duplicate(self, kserve_histogram):
        # the fixture registered KServe's histogram after this module's
        # collector: a collector that claimed the name would have refused it
        app, name = build()
        assert count(TestClient(app), name) == 0

    def test_the_exposition_holds_the_family_once(self, kserve_histogram):
        app, name = build()
        client = TestClient(app)
        kserve_histogram.labels("a-model").observe(0.1)
        client.post("/v1/chat", json=message())
        client.post("/v1/chat", json=message())

        text = client.get("/metrics").text
        assert text.count("# TYPE request_predict_seconds histogram") == 1
        assert text.count("# HELP request_predict_seconds ") == 1
        lines = [
            line.rsplit(" ", 1)[0]
            for line in text.splitlines()
            if line.startswith("request_predict_seconds")
        ]
        assert len(lines) == len(set(lines)), "a sample is published twice"
        # both the model's and the agent's series, each counted where it belongs
        assert count(client, "a-model") == 1
        assert count(client, name) == 2
        # and the agent's own histogram is untouched by who owns the shared one
        agent = samples(client, name, request_metrics.AGENT_REQUEST_SECONDS)
        assert agent["_count"] == 2

    def test_without_kserve_the_agent_owns_the_family(self):
        app, name = build()
        client = TestClient(app)
        client.post("/v1/chat", json=message())
        text = client.get("/metrics").text
        assert text.count("# TYPE request_predict_seconds histogram") == 1
        assert count(client, name) == 1
