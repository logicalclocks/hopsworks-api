"""What an agent publishes for Prometheus: the histogram the deployment dashboard reads."""

import uuid

import pytest
from fastapi.testclient import TestClient
from hopsworks_agents.protocol import AgentApp, AgentResponse
from hopsworks_agents.protocol import metrics as request_metrics
from prometheus_client.parser import text_string_to_metric_families


def build(name=None, **kwargs):
    # the series live in the process, so every test reads its own
    name = name or f"agent-{uuid.uuid4().hex}"
    app = AgentApp(name=name, a2a=False, **kwargs)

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


def samples(client, name):
    """The agent's request histogram as {sample name or (bucket, le): value}."""
    reply = client.get("/metrics")
    assert reply.status_code == 200
    found = {}
    for family in text_string_to_metric_families(reply.text):
        if family.name != request_metrics.REQUEST_SECONDS:
            continue
        for sample in family.samples:
            if sample.labels.get("model_name") != name:
                continue
            if "le" in sample.labels:
                found[("bucket", sample.labels["le"])] = sample.value
            else:
                found[sample.name] = sample.value
    return found


def count(client, name):
    return samples(client, name).get("request_predict_seconds_count")


class TestExposition:
    def test_an_agent_that_served_nothing_publishes_a_zero_series(self):
        app, name = build()
        found = samples(TestClient(app), name)
        assert found["request_predict_seconds_count"] == 0
        assert found["request_predict_seconds_sum"] == 0
        assert found[("bucket", "+Inf")] == 0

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
        assert found["request_predict_seconds_count"] == 1
        assert found["request_predict_seconds_sum"] > 0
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
            ("POST", "/a2a", True),
            ("POST", "/a2a/rest/v1/message:send", True),
            ("POST", "/a2a/rest/message:stream", True),
            ("POST", "/a2a/rest/v1/tasks/t1:cancel", False),
            ("GET", "/a2a/rest/v1/tasks/t1", False),
            ("POST", "/v1/feedback", False),
            ("GET", "/v1/conversations", False),
            ("OPTIONS", "/v1/chat", False),
        ],
    )
    def test_which_requests_are_turns(self, method, path, timed):
        assert request_metrics._is_turn({"method": method, "path": path}) is timed

    def test_a_duration_lands_in_its_bucket_and_every_wider_one(self):
        name = f"agent-{uuid.uuid4().hex}"
        request_metrics._observe(name, 0.3)
        request_metrics._observe(name, 45)
        request_metrics._observe(name, 4000)
        app, _ = build()
        found = samples(TestClient(app), name)
        assert found[("bucket", "0.25")] == 0
        assert found[("bucket", "0.5")] == 1
        assert found[("bucket", "60.0")] == 2
        assert found[("bucket", "600.0")] == 2
        assert found[("bucket", "+Inf")] == 3
        assert found["request_predict_seconds_sum"] == pytest.approx(4045.3)
