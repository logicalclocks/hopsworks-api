"""Claude sessions kept on HopsFS, with the CLI simulated on the files it reads and writes.

The CLI is simulated independently of the module's own path helpers: it writes a new session under its working directory's project folder (named however it likes), and on a resume appends to the transcript wherever it finds it.
"""

import json
import os
import shutil
import stat
import threading
import time

import pytest
from hopsworks_agents.protocol import harness_sessions as hs
from hopsworks_agents.protocol.context import HandlerContext
from hopsworks_agents.protocol.memory import InMemoryAgentMemory
from hopsworks_agents.protocol.models import AgentError, ChatRequest


@pytest.fixture
def cluster(tmp_path, monkeypatch):
    """A deployment with a HopsFS transcripts folder, and a way to switch replicas."""
    remote = tmp_path / "hopsfs" / "Resources" / "agent_sessions" / "1025"
    monkeypatch.setenv(hs.SESSIONS_DIR_ENV, str(remote))
    monkeypatch.setenv("DEPLOYMENT_ID", "1025")
    monkeypatch.setenv("DEPLOYMENT_NAME", "advisor")
    monkeypatch.setattr(hs, "_known", {})

    class Cluster:
        def __init__(self):
            self.remote = remote

        def replica(self, name):
            """Run as this replica: its own disk, which is its own Claude home."""
            home = tmp_path / "replicas" / name
            monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(home))
            return home

        def restart(self, name):
            """The replica's disk is gone, HopsFS is not."""
            shutil.rmtree(tmp_path / "replicas" / name, ignore_errors=True)

        def stored(self, session_id):
            return _lines(remote / f"{session_id}.jsonl")

    cluster = Cluster()
    cluster.replica("a")
    return cluster


def _lines(path):
    return [json.loads(line)["text"] for line in path.read_text().splitlines()]


def cli_turn(session, text, project="-workspace-app"):
    """What the CLI does with these options: a new transcript, or one more line in the resumed one."""
    home = hs._claude_home() / "projects"
    if "resume" in session.options:
        found = sorted(home.glob(f"*/{session.session_id}.jsonl"))
        assert found, "No conversation found with session ID"
        path = found[0]
    else:
        path = home / project / f"{session.session_id}.jsonl"
        assert not path.exists(), "Session ID is already in use"
        path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "a") as transcript:
        transcript.write(json.dumps({"type": "user", "text": text}) + "\n")
    return path


def ctx_for(conversation_id="conv_1", memory=..., private=False):
    request = ChatRequest.model_validate(
        {
            "conversation_id": conversation_id,
            "message": {"role": "user", "content": [{"type": "text", "text": "hi"}]},
        }
    )
    store = InMemoryAgentMemory() if memory is ... else memory
    ctx = HandlerContext(request, store, "claude_agents", "resp_1")
    ctx._private = private
    return ctx


def turn(text, conversation_id="conv_1", **kwargs):
    """One turn: restore, the CLI's run, the save at the end of the turn."""
    ctx = ctx_for(conversation_id, **kwargs)
    session = ctx.claude_session()
    cli_turn(session, text)
    ctx._save_claude_sessions()
    return session


class TestSessionIdentity:
    def test_keyed_by_deployment_id_not_name(self, cluster, monkeypatch):
        first = ctx_for().claude_session().session_id
        # The deployment is deleted and recreated under the same name.
        monkeypatch.setenv("DEPLOYMENT_ID", "2048")

        assert ctx_for().claude_session().session_id != first

    def test_stored_under_the_deployment_id(self, tmp_path, monkeypatch):
        monkeypatch.delenv(hs.SESSIONS_DIR_ENV, raising=False)
        monkeypatch.setenv("DEPLOYMENT_ID", "1025")
        monkeypatch.setenv("DEPLOYMENT_NAME", "advisor")
        monkeypatch.setattr(hs, "HOPSFS_MOUNT", str(tmp_path))

        assert hs._remote_dir() == tmp_path / "Resources" / "agent_sessions" / "1025"

    def test_private_callers_get_sessions_of_their_own(self, cluster):
        from hopsworks_agents.protocol import scope

        ids = []
        for principal in ("alice", "bob"):
            token = scope._principal.set(principal)
            try:
                ids.append(ctx_for(private=True).claude_session().session_id)
            finally:
                scope._principal.reset(token)

        assert ids[0] != ids[1]


class TestResume:
    def test_first_turn_starts_the_session(self, cluster):
        session = ctx_for().claude_session()

        assert session.resumed is False
        assert session.options == {"session_id": session.session_id}

    def test_a_restart_resumes_from_hopsfs(self, cluster):
        first = turn("one")
        cluster.restart("a")

        again = turn("two")

        assert again.resumed is True
        assert again.options == {"resume": first.session_id}
        assert cluster.stored(first.session_id) == ["one", "two"]

    def test_turns_on_replicas_in_turn_are_all_kept(self, cluster):
        session = turn("one")  # on a
        cluster.replica("b")
        assert turn("two").resumed is True
        cluster.replica("a")  # a still has its copy of turn one only

        assert turn("three").resumed is True

        assert cluster.stored(session.session_id) == ["one", "two", "three"]

    def test_a_stale_save_does_not_replace_a_newer_one(self, cluster):
        session = turn("one")
        # b starts a turn on revision one, and a saves revision two meanwhile.
        cluster.replica("b")
        b = ctx_for()
        b_session = b.claude_session()
        cluster.replica("a")
        turn("two from a")
        cluster.replica("b")
        cli_turn(b_session, "two from b")

        b._save_claude_sessions()

        assert cluster.stored(session.session_id) == ["one", "two from a"]

    def test_a_long_working_directory_still_restores(self, cluster):
        # The CLI shortens a long project folder name in its own way; the restore
        # does not need to reproduce it, since the CLI finds a session in any
        # project folder.
        ctx = ctx_for()
        session = ctx.claude_session()
        cli_turn(session, "one", project="-" + "d" * 200 + "-o7taua")
        ctx._save_claude_sessions()
        cluster.restart("a")

        assert turn("two").resumed is True
        assert cluster.stored(session.session_id) == ["one", "two"]

    def test_side_files_travel_with_the_transcript(self, cluster):
        ctx = ctx_for()
        session = ctx.claude_session()
        path = cli_turn(session, "one")
        (path.parent / session.session_id / "subagents").mkdir(parents=True)
        (path.parent / session.session_id / "subagents" / "agent-1.jsonl").write_text(
            "x"
        )
        ctx._save_claude_sessions()
        cluster.restart("a")

        ctx_for().claude_session()

        restored = next(
            (hs._claude_home() / "projects").glob(f"*/{session.session_id}")
        )
        assert (restored / "subagents" / "agent-1.jsonl").read_text() == "x"


class TestNothingToResume:
    def test_a_transcript_without_a_turn_is_not_resumed(self, cluster):
        ctx = ctx_for()
        session = ctx.claude_session()
        path = (
            hs._claude_home()
            / "projects"
            / "-workspace-app"
            / f"{session.session_id}.jsonl"
        )
        path.parent.mkdir(parents=True)
        path.write_text(json.dumps({"type": "summary", "summary": "x"}) + "\n")

        again = ctx_for().claude_session()

        # Not resumed, and the id is free again for a new session.
        assert again.resumed is False
        cli_turn(again, "one")

    def test_an_empty_transcript_is_not_saved(self, cluster):
        ctx = ctx_for()
        session = ctx.claude_session()
        path = (
            hs._claude_home()
            / "projects"
            / "-workspace-app"
            / f"{session.session_id}.jsonl"
        )
        path.parent.mkdir(parents=True)
        path.write_text("")

        ctx._save_claude_sessions()

        assert not (cluster.remote / f"{session.session_id}.jsonl").exists()


class TestRestoreFailures:
    def test_an_unreadable_copy_fails_the_turn_and_keeps_the_backup(
        self, cluster, monkeypatch
    ):
        session = turn("one")
        cluster.restart("a")
        real = hs._copy_private

        def flaky(source, target):
            raise OSError("Input/output error")

        monkeypatch.setattr(hs, "_copy_private", flaky)
        with pytest.raises(AgentError) as raised:
            ctx_for().claude_session()
        assert raised.value.status_code == 503
        assert raised.value.retryable is True

        monkeypatch.setattr(hs, "_copy_private", real)
        assert turn("two").resumed is True
        assert cluster.stored(session.session_id) == ["one", "two"]

    def test_side_files_failing_leave_no_transcript_behind(self, cluster, monkeypatch):
        ctx = ctx_for()
        session = ctx.claude_session()
        path = cli_turn(session, "one")
        (path.parent / session.session_id).mkdir()
        (path.parent / session.session_id / "tool-1.txt").write_text("x")
        ctx._save_claude_sessions()
        cluster.restart("a")
        real = hs._copy_private

        def side_files_fail(source, target):
            if target.suffix != ".jsonl":
                raise OSError("Input/output error")
            real(source, target)

        monkeypatch.setattr(hs, "_copy_private", side_files_fail)
        with pytest.raises(AgentError):
            ctx_for().claude_session()

        assert hs._local_transcripts(session.session_id) == []

    def test_an_unreadable_manifest_fails_the_turn(self, cluster):
        session = turn("one")
        (cluster.remote / f"{session.session_id}.json").write_text("{not json")
        cluster.restart("a")

        with pytest.raises(AgentError):
            ctx_for().claude_session()


class TestErasure:
    def test_an_erased_conversation_is_not_resumed_anywhere(self, cluster):
        session = turn("one")
        cluster.replica("b")
        turn("two")  # b holds a copy and knows its revision
        cluster.replica("a")

        hs._erase(session.session_id)

        assert not cluster.remote.joinpath(f"{session.session_id}.jsonl").exists()
        assert not cluster.remote.joinpath(f"{session.session_id}.json").exists()
        assert hs._local_transcripts(session.session_id) == []
        cluster.replica("b")
        again = ctx_for().claude_session()
        assert again.resumed is False
        assert hs._local_transcripts(session.session_id) == []

    def test_a_turn_running_during_the_erasure_does_not_bring_it_back(self, cluster):
        session = turn("one")
        ctx = ctx_for()
        cli_turn(ctx.claude_session(), "two")
        shutil.rmtree(cluster.remote)  # deleted by another replica meanwhile

        ctx._save_claude_sessions()

        assert not cluster.remote.joinpath(f"{session.session_id}.jsonl").exists()

    def test_past_the_retention_a_session_is_erased(self, cluster):
        session = turn("one")
        manifest = cluster.remote / f"{session.session_id}.json"
        body = json.loads(manifest.read_text())
        body["created"] = time.time() - 3 * 86400
        manifest.write_text(json.dumps(body))
        memory = InMemoryAgentMemory()
        memory._message_retention = 2

        assert ctx_for(memory=memory).claude_session().resumed is False
        assert not cluster.remote.joinpath(f"{session.session_id}.jsonl").exists()

    def test_prune_erases_what_nobody_came_back_to(self, cluster):
        old = turn("one", conversation_id="old")
        fresh = turn("one", conversation_id="fresh")
        manifest = cluster.remote / f"{old.session_id}.json"
        body = json.loads(manifest.read_text())
        body["created"] = time.time() - 3 * 86400
        manifest.write_text(json.dumps(body))

        assert hs._prune(2) == 1
        assert not cluster.remote.joinpath(f"{old.session_id}.jsonl").exists()
        assert cluster.remote.joinpath(f"{fresh.session_id}.jsonl").exists()


class TestWithoutMemory:
    def test_every_turn_is_a_new_session_kept_nowhere(self, cluster):
        first = turn("one", memory=None)
        second = turn("two", memory=None)

        assert first.session_id != second.session_id
        assert second.resumed is False
        assert not cluster.remote.exists()
        assert hs._local_transcripts(first.session_id) == []


class TestStorage:
    def test_copies_are_private(self, cluster):
        previous = os.umask(0o022)
        try:
            session = turn("one")
        finally:
            os.umask(previous)

        for path in (
            cluster.remote / f"{session.session_id}.jsonl",
            cluster.remote / f"{session.session_id}.json",
        ):
            assert stat.S_IMODE(path.stat().st_mode) == 0o600
        assert stat.S_IMODE(cluster.remote.stat().st_mode) == 0o700

    def test_overlapping_saves_in_one_process_do_not_collide(self, cluster):
        ctx = ctx_for()
        session = ctx.claude_session()
        cli_turn(session, "one")
        failures = []

        def save():
            try:
                assert hs._save(session.session_id)
            except BaseException as err:  # noqa: BLE001 -- collected for the assert
                failures.append(err)

        threads = [threading.Thread(target=save) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert failures == []
        assert cluster.stored(session.session_id) == ["one"]
        leftovers = [
            p.name for p in cluster.remote.iterdir() if p.name.endswith(".partial")
        ]
        assert leftovers == []

    def test_without_hopsfs_transcripts_stay_local(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
        monkeypatch.delenv(hs.SESSIONS_DIR_ENV, raising=False)
        monkeypatch.setattr(hs, "HOPSFS_MOUNT", str(tmp_path / "absent"))
        monkeypatch.setattr(hs, "_known", {})

        session = turn("one")

        assert hs._remote_dir() is None
        assert turn("two").resumed is True
        assert hs._save(session.session_id) is False
