"""How much one message may carry: declared in the manifest, enforced at the door."""

import pytest
from fastapi.testclient import TestClient
from hopsworks_agents.protocol import AgentApp, AgentResponse
from hopsworks_agents.protocol.limits import (
    DEFAULT_ATTACHMENT_LIMITS,
    _resolve_limits,
)


def build(**kwargs):
    app = AgentApp(name="Limited", input_modalities=["text", "file"], **kwargs)

    @app.chat
    async def chat(request):
        return AgentResponse.text(f"read {len(request.text)} characters")

    return app


def message(text):
    return {"message": {"role": "user", "content": [{"type": "text", "text": text}]}}


def declared(app):
    manifest = TestClient(app).get("/.well-known/hopsworks-agent.json").json()
    return manifest["capabilities"]["custom"]["hopsworks"]["attachment_limits"]


SMALL = {"max_request_bytes": 4096, "max_total_bytes": 1024, "max_file_bytes": 512}


class TestDeclared:
    def test_an_agent_that_says_nothing_declares_the_defaults(self):
        assert declared(build()) == DEFAULT_ATTACHMENT_LIMITS

    def test_an_agents_own_numbers_go_over_the_defaults(self):
        limits = declared(build(attachment_limits={"max_files": 20}))
        assert limits["max_files"] == 20
        assert limits["max_file_bytes"] == DEFAULT_ATTACHMENT_LIMITS["max_file_bytes"]

    def test_the_defaults_fit_inside_one_another(self):
        # a message of the most files at the most size is still a request the
        # agent takes, or the defaults would advertise what they refuse
        assert _resolve_limits(None) == DEFAULT_ATTACHMENT_LIMITS

    @pytest.mark.parametrize(
        "given, said",
        [
            ({"max_pictures": 3}, "has no 'max_pictures'"),
            ({"max_files": 0}, "positive integer"),
            ({"max_files": True}, "positive integer"),
            ({"max_file_bytes": 30 * 1024 * 1024}, "over max_total_bytes"),
            ({"max_request_bytes": 1024}, "too small"),
        ],
    )
    def test_limits_that_contradict_are_refused_where_they_are_set(self, given, said):
        with pytest.raises(ValueError, match=said):
            build(attachment_limits=given)


class TestEnforced:
    def test_a_request_within_the_limit_is_answered(self):
        client = TestClient(build(attachment_limits=SMALL))
        assert client.post("/v1/chat", json=message("hello")).status_code == 200

    def test_a_request_over_the_limit_is_refused_with_the_reason(self):
        client = TestClient(build(attachment_limits=SMALL))
        response = client.post("/v1/chat", json=message("x" * 8192))
        assert response.status_code == 413
        detail = response.json()["detail"]
        assert detail["code"] == "request_too_large"
        assert "4096" in detail["message"] and detail["retryable"] is False

    def test_a_body_sent_without_a_length_is_counted_as_it_arrives(self):
        import json

        client = TestClient(build(attachment_limits=SMALL))
        body = json.dumps(message("x" * 8192)).encode()

        def chunks():
            for start in range(0, len(body), 1024):
                yield body[start : start + 1024]

        response = client.post(
            "/v1/chat", content=chunks(), headers={"content-type": "application/json"}
        )
        assert response.status_code == 413
        assert response.json()["detail"]["code"] == "request_too_large"

    def test_the_limit_covers_the_agui_run_too(self):
        client = TestClient(build(attachment_limits=SMALL))
        run = {
            "threadId": "t",
            "runId": "r",
            "messages": [{"id": "m", "role": "user", "content": "x" * 8192}],
            "tools": [],
            "context": [],
            "state": {},
            "forwardedProps": {},
        }
        assert client.post("/v1/run", json=run).status_code == 413

    def test_a_get_is_never_measured(self):
        client = TestClient(build(attachment_limits=SMALL))
        assert client.get("/health").status_code == 200

    def test_a_browser_can_read_the_refusal(self):
        # CORS wraps the limit, so the 413 is not turned into an opaque failure
        client = TestClient(build(attachment_limits=SMALL))
        response = client.post(
            "/v1/chat",
            json=message("x" * 8192),
            headers={"origin": "https://hopsworks.example"},
        )
        assert response.status_code == 413
        assert response.headers.get("access-control-allow-origin") == "*"
