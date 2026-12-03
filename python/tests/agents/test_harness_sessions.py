import os
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from hopsworks_agents.protocol import AgentApp, AgentError, harness_sessions
from hopsworks_agents.protocol.context import HandlerContext
from hopsworks_agents.protocol.models import ChatRequest


@pytest.fixture
def dirs(tmp_path, monkeypatch):
    """A Claude config folder of its own and a stand-in for the HopsFS transcripts folder."""
    home = tmp_path / "claude"
    remote = tmp_path / "hopsfs" / "Resources" / "agent_sessions" / "advisor"
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
    monkeypatch.setenv(harness_sessions.SESSIONS_DIR_ENV, str(remote))
    monkeypatch.setenv("DEPLOYMENT_NAME", "advisor")
    monkeypatch.chdir(work)
    return home, remote, work


def _ctx(conversation_id="conv_1", private=False):
    request = ChatRequest.model_validate(
        {
            "conversation_id": conversation_id,
            "message": {"role": "user", "content": [{"type": "text", "text": "hi"}]},
        }
    )
    ctx = HandlerContext(request, None, "claude_agents", "resp_1")
    ctx._private = private
    return ctx


def _cli_writes(session_id, cwd, text="turn\n"):
    """What the Claude CLI does in a turn: append to the session's transcript."""
    path = harness_sessions._project_dir(str(cwd)) / f"{session_id}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as transcript:
        transcript.write(text)
    return path


def _wipe_local(home):
    """A restart: the pod's disk is gone, HopsFS is not."""
    import shutil

    shutil.rmtree(home, ignore_errors=True)


class TestSessionId:
    def test_stable_per_deployment_and_conversation(self):
        first = harness_sessions._session_id("advisor", "conv_1")
        assert first == harness_sessions._session_id("advisor", "conv_1")
        assert first != harness_sessions._session_id("advisor", "conv_2")
        assert first != harness_sessions._session_id("pricing", "conv_1")

    def test_private_callers_get_sessions_of_their_own(self, dirs, monkeypatch):
        from hopsworks_agents.protocol import scope

        token = scope._principal.set("alice")
        try:
            alice = _ctx(private=True).claude_session().session_id
        finally:
            scope._principal.reset(token)
        token = scope._principal.set("bob")
        try:
            bob = _ctx(private=True).claude_session().session_id
        finally:
            scope._principal.reset(token)

        assert alice != bob


class TestClaudeSession:
    def test_first_turn_starts_the_session(self, dirs):
        session = _ctx().claude_session()

        assert session.resumed is False
        assert session.options == {"session_id": session.session_id}

    def test_a_turn_after_a_restart_resumes_from_hopsfs(self, dirs):
        home, remote, work = dirs
        ctx = _ctx()
        session = ctx.claude_session()
        _cli_writes(session.session_id, work, "first turn\n")
        ctx._save_claude_sessions()
        _wipe_local(home)

        again = _ctx().claude_session()

        assert again.resumed is True
        assert again.options == {"resume": session.session_id}
        restored = (
            harness_sessions._project_dir(str(work)) / f"{session.session_id}.jsonl"
        )
        assert restored.read_text() == "first turn\n"

    def test_the_pods_own_transcript_wins_over_hopsfs(self, dirs):
        _, remote, work = dirs
        session_id = _ctx().claude_session().session_id
        remote.mkdir(parents=True)
        (remote / f"{session_id}.jsonl").write_text("older\n")
        local = _cli_writes(session_id, work, "newer\n")

        assert _ctx().claude_session().resumed is True
        assert local.read_text() == "newer\n"

    def test_side_files_travel_with_the_transcript(self, dirs):
        home, remote, work = dirs
        ctx = _ctx()
        session_id = ctx.claude_session().session_id
        transcript = _cli_writes(session_id, work)
        subagents = transcript.parent / session_id / "subagents"
        subagents.mkdir(parents=True)
        (subagents / "agent-1.jsonl").write_text("sidechain\n")
        ctx._save_claude_sessions()
        _wipe_local(home)

        _ctx().claude_session()

        restored = harness_sessions._project_dir(str(work)) / session_id / "subagents"
        assert (restored / "agent-1.jsonl").read_text() == "sidechain\n"

    def test_cwd_is_where_the_transcript_goes_and_is_in_the_options(
        self, dirs, tmp_path
    ):
        home, _, _ = dirs
        elsewhere = tmp_path / "elsewhere"
        ctx = _ctx()
        session = ctx.claude_session(cwd=str(elsewhere))
        _cli_writes(session.session_id, elsewhere)
        ctx._save_claude_sessions()
        _wipe_local(home)

        again = _ctx().claude_session(cwd=str(elsewhere))

        assert again.options == {"resume": session.session_id, "cwd": str(elsewhere)}
        assert (
            harness_sessions._project_dir(str(elsewhere))
            / f"{session.session_id}.jsonl"
        ).is_file()

    def test_a_lost_transcript_says_so(self, dirs):
        home, remote, work = dirs
        ctx = _ctx()
        session = ctx.claude_session()
        _cli_writes(session.session_id, work)
        ctx._save_claude_sessions()
        _wipe_local(home)
        (remote / f"{session.session_id}.jsonl").unlink()

        assert _ctx().claude_session().resumed is False

    def test_an_unreadable_hopsfs_copy_starts_over(self, dirs, monkeypatch):
        home, remote, work = dirs
        ctx = _ctx()
        session_id = ctx.claude_session().session_id
        _cli_writes(session_id, work)
        ctx._save_claude_sessions()
        _wipe_local(home)

        def broken(source, target):
            raise OSError("Input/output error")

        monkeypatch.setattr(harness_sessions.shutil, "copyfile", broken)

        assert _ctx().claude_session().resumed is False


class TestWithoutHopsfs:
    def test_transcripts_stay_local(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
        monkeypatch.delenv(harness_sessions.SESSIONS_DIR_ENV, raising=False)
        monkeypatch.setattr(harness_sessions, "HOPSFS_MOUNT", str(tmp_path / "absent"))
        monkeypatch.chdir(tmp_path)
        ctx = _ctx()
        session_id = ctx.claude_session().session_id
        _cli_writes(session_id, tmp_path)

        assert harness_sessions._remote_dir() is None
        assert harness_sessions._save(session_id) is False
        assert _ctx().claude_session().resumed is True


class TestSavedWhenTheTurnEnds:
    def _app(self, fail=False):
        app = AgentApp()

        @app.chat
        async def chat(request, ctx):
            session = ctx.claude_session()
            _cli_writes(session.session_id, os.getcwd(), f"{request.text}\n")
            if fail:
                raise AgentError("model failed", code="boom", status_code=502)
            return f"resumed={session.resumed}"

        return app

    def _ask(self, app, text):
        return TestClient(app).post(
            "/v1/chat",
            json={
                "conversation_id": "conv_app",
                "message": {
                    "role": "user",
                    "content": [{"type": "text", "text": text}],
                },
            },
        )

    def test_each_turn_is_on_hopsfs_and_survives_a_restart(self, dirs):
        home, remote, _ = dirs
        app = self._app()
        first = self._ask(app, "one").json()["message"]["content"][0]["text"]
        session_id = harness_sessions._session_id("advisor", "conv_app")
        assert first == "resumed=False"
        assert (remote / f"{session_id}.jsonl").read_text() == "one\n"

        _wipe_local(home)
        second = self._ask(self._app(), "two").json()["message"]["content"][0]["text"]

        assert second == "resumed=True"
        assert (remote / f"{session_id}.jsonl").read_text() == "one\ntwo\n"

    def test_a_failed_turn_is_saved_too(self, dirs):
        _, remote, _ = dirs
        assert self._ask(self._app(fail=True), "partial").status_code == 502
        session_id = harness_sessions._session_id("advisor", "conv_app")
        assert (remote / f"{session_id}.jsonl").read_text() == "partial\n"

    def test_a_turn_that_never_asked_writes_nothing(self, dirs):
        _, remote, _ = dirs
        app = AgentApp()

        @app.chat
        async def chat(request):
            return "no session"

        TestClient(app).post(
            "/v1/chat",
            json={
                "message": {"role": "user", "content": [{"type": "text", "text": "x"}]}
            },
        )

        assert not remote.exists()


def test_remote_dir_on_an_agent_pod(tmp_path, monkeypatch):
    monkeypatch.delenv(harness_sessions.SESSIONS_DIR_ENV, raising=False)
    monkeypatch.setenv("DEPLOYMENT_NAME", "advisor")
    monkeypatch.setattr(harness_sessions, "HOPSFS_MOUNT", str(tmp_path))

    assert harness_sessions._remote_dir() == Path(
        tmp_path, "Resources", "agent_sessions", "advisor"
    )
