"""Claude sessions through AgentApp: saved when the turn ends, erased with the conversation."""

import json
import os
import re

import pytest
from fastapi.testclient import TestClient
from hopsworks_agents.protocol import AgentApp, AgentError
from hopsworks_agents.protocol import harness_sessions as hs
from hopsworks_agents.protocol.memory import InMemoryAgentMemory


@pytest.fixture
def remote(tmp_path, monkeypatch):
    remote = tmp_path / "hopsfs" / "agent_sessions" / "1025"
    monkeypatch.setenv(hs.SESSIONS_DIR_ENV, str(remote))
    monkeypatch.setenv("DEPLOYMENT_ID", "1025")
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
    monkeypatch.setattr(hs, "_known", {})
    monkeypatch.setattr(hs, "_private_remotes", set())
    monkeypatch.setattr(hs, "_busy", set())
    (tmp_path / "workspace").mkdir()
    monkeypatch.chdir(tmp_path / "workspace")
    return remote


def _cli(session, text):
    """The CLI's part of a turn, on the files it reads and writes: it resumes only from its working directory's project folder."""
    project = re.sub(r"[^A-Za-z0-9]", "-", os.path.realpath(os.getcwd()))
    assert len(project) <= 200, "the CLI would cut and hash this name"
    path = hs._claude_home() / "projects" / project / f"{session.session_id}.jsonl"
    if "resume" in session.options:
        assert path.exists(), "No conversation found with session ID"
    else:
        assert not path.exists()
        path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as transcript:
        transcript.write(json.dumps({"type": "user", "text": text}) + "\n")


def _app(memory="default", fail=False):
    app = AgentApp(memory=InMemoryAgentMemory() if memory == "default" else memory)

    @app.chat
    async def chat(request, ctx):
        session = ctx.claude_session()
        _cli(session, request.text)
        if fail:
            raise AgentError("model failed", code="boom", status_code=502)
        return f"resumed={session.resumed}"

    return app


def _ask(client, text, conversation_id="conv_app"):
    return client.post(
        "/v1/chat",
        json={
            "conversation_id": conversation_id,
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        },
    )


def _answer(response):
    return response.json()["message"]["content"][0]["text"]


def _stored(remote):
    commit = hs._latest(remote / _sid())
    transcript = remote / _sid() / commit.data / "transcript.jsonl"
    return [json.loads(line)["text"] for line in transcript.read_text().splitlines()]


def _sid(conversation_id="conv_app"):
    return hs._session_id("1025", conversation_id)


def _restart(tmp_path):
    import shutil

    shutil.rmtree(tmp_path / "claude", ignore_errors=True)
    hs._known.clear()


def test_each_turn_is_saved_and_survives_a_restart(remote, tmp_path):
    client = TestClient(_app())
    assert _answer(_ask(client, "one")) == "resumed=False"
    assert _stored(remote) == ["one"]

    _restart(tmp_path)

    assert _answer(_ask(client, "two")) == "resumed=True"
    assert _stored(remote) == ["one", "two"]


def test_a_failed_turn_is_saved_too(remote):
    assert _ask(TestClient(_app(fail=True)), "partial").status_code == 502
    assert _stored(remote) == ["partial"]


def test_deleting_the_conversation_deletes_its_session(remote, tmp_path):
    client = TestClient(_app())
    _ask(client, "one")

    assert client.delete("/v1/conversations/conv_app").status_code == 204

    assert hs._latest(remote / _sid()).deleted is True
    assert [p for p in (remote / _sid()).iterdir() if p.name.startswith("data-")] == []
    assert hs._local_transcripts(_sid()) == []
    _restart(tmp_path)
    assert _answer(_ask(client, "again")) == "resumed=False"


def test_a_session_that_cannot_be_erased_is_reported(remote, monkeypatch):
    client = TestClient(_app())
    _ask(client, "one")

    def stuck(path):
        raise OSError("Input/output error")

    monkeypatch.setattr(hs, "_remove", stuck)
    response = client.delete("/v1/conversations/conv_app")

    assert response.status_code == 500
    assert response.json()["detail"]["code"] == "session_erase_failed"


def test_without_memory_nothing_is_kept_or_resumed(remote):
    client = TestClient(_app(memory=None))

    assert _answer(_ask(client, "one")) == "resumed=False"
    assert _answer(_ask(client, "two")) == "resumed=False"
    assert not remote.exists()
    assert list((hs._claude_home() / "projects").glob("*/*.jsonl")) == []


def test_an_unreadable_session_is_a_retryable_503(remote, tmp_path):
    client = TestClient(_app())
    _ask(client, "one")
    commit = hs._latest(remote / _sid())
    (remote / _sid() / hs._commit_name(commit.revision)).write_text("{not json")
    _restart(tmp_path)

    response = _ask(client, "two")

    assert response.status_code == 503
    assert response.json()["detail"]["code"] == "session_unavailable"
    assert response.json()["detail"]["retryable"] is True


def test_a_turn_that_never_asked_writes_nothing(remote):
    app = AgentApp(memory=InMemoryAgentMemory())

    @app.chat
    async def chat(request):
        return "no session"

    _ask(TestClient(app), "x")

    assert not remote.exists()


def test_expired_sessions_are_erased_at_startup_without_a_turn(remote):
    import time

    client = TestClient(_app())
    _ask(client, "one")
    commit = hs._latest(remote / _sid())
    path = remote / _sid() / hs._commit_name(commit.revision)
    body = json.loads(path.read_text())
    body["created"] = time.time() - 3 * 86400
    path.write_text(json.dumps(body))
    memory = InMemoryAgentMemory()
    memory._message_retention = 2
    idle = _app(memory=memory)

    # Started, and nobody talks to it.
    with TestClient(idle):
        deadline = time.monotonic() + 30
        while not hs._latest(remote / _sid()).deleted and time.monotonic() < deadline:
            time.sleep(0.05)

    assert hs._latest(remote / _sid()).deleted is True


def test_a_run_is_saved_before_the_client_hears_it_finished(remote, monkeypatch):
    # A client that sends its next message on RUN_FINISHED must find this turn
    # in the session.
    from hopsworks_agents.protocol import agui

    order = []
    real_save, real_finished = hs._save, agui.RunStream._finished

    def save(*args, **kwargs):
        order.append("saved")
        return real_save(*args, **kwargs)

    def finished(self, *args, **kwargs):
        order.append("finished")
        return real_finished(self, *args, **kwargs)

    monkeypatch.setattr(hs, "_save", save)
    monkeypatch.setattr(agui.RunStream, "_finished", finished)
    app = _app()

    TestClient(app).post(
        "/v1/run",
        json={
            "threadId": "conv_app",
            "runId": "r",
            "messages": [{"id": "m", "role": "user", "content": "one"}],
            "tools": [],
            "context": [],
            "forwardedProps": {},
        },
    )

    assert order == ["saved", "finished"]
    assert _stored(remote) == ["one"]


def test_a_delete_tries_every_store_before_it_reports(remote, monkeypatch):
    client = TestClient(_app())
    _ask(client, "one")
    purged = []
    app_memory = client.app.memory
    monkeypatch.setattr(
        app_memory, "purge_vectors", lambda **kwargs: purged.append(kwargs)
    )

    def stuck(session_id):
        raise OSError("Input/output error")

    monkeypatch.setattr(hs, "_erase", stuck)
    response = client.delete("/v1/conversations/conv_app")

    assert response.status_code == 500
    assert response.json()["detail"]["code"] == "session_erase_failed"
    # The searchable copies went all the same.
    assert purged == [{"conversation_id": "conv_app"}]


def test_a_delete_on_an_agent_without_sessions_writes_nothing(remote):
    app = AgentApp(memory=InMemoryAgentMemory())

    @app.chat
    async def chat(request):
        return "no session"

    client = TestClient(app)
    _ask(client, "x")

    assert client.delete("/v1/conversations/conv_app").status_code == 204
    assert not remote.exists()


def test_a_blocking_handler_is_saved_once_it_returns(remote):
    import asyncio
    import threading
    import time

    from hopsworks_agents.protocol.context import HandlerContext
    from hopsworks_agents.protocol.models import ChatRequest

    app = _app()
    ctx = HandlerContext(
        ChatRequest.model_validate(
            {
                "conversation_id": "conv_app",
                "message": {"role": "user", "content": [{"type": "text", "text": "x"}]},
            }
        ),
        app.memory,
        "claude_agents",
        "resp_1",
    )
    session = ctx.claude_session()
    ctx._handler_returned.clear()  # the worker thread is still going

    def handler_goes_on():
        time.sleep(0.2)
        _cli(session, "written late")
        ctx._handler_returned.set()

    threading.Thread(target=handler_goes_on).start()
    asyncio.run(app._save_sessions(ctx))

    assert _stored(remote) == ["written late"]


def test_an_interrupted_run_is_saved_before_the_question_goes_out(remote, monkeypatch):
    # A client that answers at once must find the session free and this turn in it.
    from hopsworks_agents.protocol import agui

    order = []
    real_save, real_interrupted = hs._save, agui.RunStream._interrupted

    def save(*args, **kwargs):
        order.append("saved")
        return real_save(*args, **kwargs)

    def interrupted(self, *args, **kwargs):
        order.append("asked")
        return real_interrupted(self, *args, **kwargs)

    monkeypatch.setattr(hs, "_save", save)
    monkeypatch.setattr(agui.RunStream, "_interrupted", interrupted)
    app = AgentApp(memory=InMemoryAgentMemory())

    @app.chat
    def chat(request, ctx):
        _cli(ctx.claude_session(), request.text)
        ctx.interrupt("Go on?", key="go")
        return "done"

    TestClient(app).post(
        "/v1/run",
        json={
            "threadId": "conv_app",
            "runId": "r",
            "messages": [{"id": "m", "role": "user", "content": "one"}],
            "tools": [],
            "context": [],
            "forwardedProps": {},
        },
    )

    assert order == ["saved", "asked"]
    assert hs._busy == set()
