"""Claude sessions kept on HopsFS, with the CLI simulated on the files it reads and writes.

The CLI is simulated independently of the module's own path helpers, as the bundled CLI 2.1.215 (claude-agent-sdk 0.2.123) behaves: it writes a new session in its working directory's project folder, and resumes one only from that folder.
"""

import array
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
    monkeypatch.setattr(hs, "_private_remotes", set())
    monkeypatch.setattr(hs, "_busy", set())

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
            commit = hs._latest(remote / session_id)
            assert commit is not None and commit.data is not None, commit
            return _lines(remote / session_id / commit.data / "transcript.jsonl")

        def latest(self, session_id):
            return hs._latest(remote / session_id)

        def kept(self, session_id):
            """Everything stored for the session, by name."""
            folder = remote / session_id
            return sorted(p.name for p in folder.iterdir()) if folder.exists() else []

    workspace = tmp_path / "workspace" / "app"
    workspace.mkdir(parents=True)
    monkeypatch.chdir(workspace)
    cluster = Cluster()
    cluster.replica("a")
    return cluster


def _lines(path):
    return [json.loads(line)["text"] for line in path.read_text().splitlines()]


def cli_project(path):
    """The project folder name the CLI gives a working directory, written apart from the module's."""
    units = array.array("H", path.encode("utf-16-le"))
    name = "".join("-" if u > 127 or not chr(u).isalnum() else chr(u) for u in units)
    if len(name) <= 200:
        return name
    digest = 0
    for unit in units:
        digest = ((digest << 5) - digest + unit) % 2**32
    digest = abs(digest - 2**32 if digest >= 2**31 else digest)
    return name[:200] + "-" + base36(digest)


def base36(number):
    alphabet = "0123456789abcdefghijklmnopqrstuvwxyz"
    return (base36(number // 36) if number >= 36 else "") + alphabet[number % 36]


def cli_turn(session, text):
    """What the CLI does with these options: a new transcript, or one more line in the resumed one, in its working directory's project folder."""
    cwd = os.path.realpath(session.options.get("cwd") or os.getcwd())
    path = (
        hs._claude_home()
        / "projects"
        / cli_project(cwd)
        / f"{session.session_id}.jsonl"
    )
    if "resume" in session.options:
        assert path.exists(), "No conversation found with session ID"
    else:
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
        # And b's next turn takes a's copy rather than its own.
        assert turn("three").resumed is True
        assert cluster.stored(session.session_id) == ["one", "two from a", "three"]

    def test_a_second_turn_on_the_same_pod_is_refused_while_the_first_runs(
        self, cluster
    ):
        # Two CLI processes on one transcript would interleave their turns in
        # the copy saved, so the second turn is turned away while the first runs.
        session = turn("one")
        first = ctx_for()
        cli_turn(first.claude_session(), "two")

        with pytest.raises(AgentError) as busy:
            ctx_for().claude_session()
        assert busy.value.status_code == 409
        assert busy.value.code == "conversation_busy"
        assert busy.value.retryable is True

        first._save_claude_sessions()
        assert turn("three").resumed is True
        assert cluster.stored(session.session_id) == ["one", "two", "three"]

    def test_a_turn_that_failed_to_restore_frees_the_session(
        self, cluster, monkeypatch
    ):
        turn("one")
        cluster.restart("a")
        real = hs._copy_private
        monkeypatch.setattr(
            hs, "_copy_private", lambda s, t: (_ for _ in ()).throw(OSError("EIO"))
        )
        with pytest.raises(AgentError):
            ctx_for().claude_session()
        monkeypatch.setattr(hs, "_copy_private", real)

        assert turn("two").resumed is True

    def test_a_long_working_directory_still_restores(self, cluster, tmp_path):
        # The CLI cuts a long project folder name and appends a hash of the path.
        long = tmp_path / ("d" * 120) / ("e" * 120)
        long.mkdir(parents=True)

        def long_turn(text):
            ctx = ctx_for()
            session = ctx.claude_session(cwd=str(long))
            cli_turn(session, text)
            ctx._save_claude_sessions()
            return session

        session = long_turn("one")
        cluster.restart("a")

        assert long_turn("two").resumed is True
        assert cluster.stored(session.session_id) == ["one", "two"]

    def test_a_restored_transcript_is_where_the_cli_looks(self, cluster):
        session = turn("one")
        cluster.restart("a")
        # A copy in another project folder, as an earlier version restored it, goes.
        stray = hs._claude_home() / "projects" / "-hopsworks-agent-sessions"
        stray.mkdir(parents=True)
        (stray / f"{session.session_id}.jsonl").write_text("stale\n")

        assert turn("two").resumed is True
        assert sorted(
            p.parent.name
            for p in (hs._claude_home() / "projects").glob(
                f"*/{session.session_id}.jsonl"
            )
        ) == [cli_project(os.path.realpath(os.getcwd()))]

    @pytest.mark.parametrize(
        ("path", "name"),
        [
            # Names the bundled CLI 2.1.215 gave these working directories.
            (
                "/private/tmp/claude-501/s/321833888065/scratchpad/cli2/a",
                "-private-tmp-claude-501-s-321833888065-scratchpad-cli2-a",
            ),
            (
                "/private/tmp/claude-501/s/321833888065/scratchpad/cli2/" + "x" * 230,
                "-private-tmp-claude-501-s-321833888065-scratchpad-cli2-"
                + "x" * 145
                + "-9rqhqw",
            ),
        ],
    )
    def test_project_folder_names_match_the_cli(self, path, name):
        assert cli_project(path) == name
        assert hs._project_name(path) == name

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
        ctx._save_claude_sessions()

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

        assert cluster.kept(session.session_id) == []

    def test_a_stored_copy_without_a_turn_is_replaced_by_the_next_one(self, cluster):
        session = turn("one")
        commit = cluster.latest(session.session_id)
        (
            cluster.remote / session.session_id / commit.data / "transcript.jsonl"
        ).write_text(json.dumps({"type": "summary", "summary": "x"}) + "\n")
        cluster.restart("a")

        again = turn("two")
        after = turn("three")

        assert again.resumed is False
        assert after.resumed is True
        assert cluster.stored(session.session_id) == ["two", "three"]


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

    def test_a_side_folder_that_cannot_be_listed_fails_the_turn(
        self, cluster, monkeypatch
    ):
        ctx = ctx_for()
        session = ctx.claude_session()
        path = cli_turn(session, "one")
        (path.parent / session.session_id / "subagents").mkdir(parents=True)
        (path.parent / session.session_id / "subagents" / "agent-1.jsonl").write_text(
            "x"
        )
        ctx._save_claude_sessions()
        cluster.restart("a")
        real = os.scandir

        def scandir(path="."):
            if str(path).startswith(str(cluster.remote)) and "subagents" in str(path):
                raise PermissionError(13, "Permission denied", str(path))
            return real(path)

        monkeypatch.setattr(hs.os, "scandir", scandir)

        with pytest.raises(AgentError) as raised:
            ctx_for().claude_session()

        assert raised.value.status_code == 503
        assert hs._local_transcripts(session.session_id) == []

    def test_a_session_folder_that_cannot_be_listed_fails_the_turn(
        self, cluster, monkeypatch
    ):
        session = turn("one")
        real = os.listdir

        def listdir(path="."):
            if str(path) == str(cluster.remote / session.session_id):
                raise PermissionError(13, "Permission denied", str(path))
            return real(path)

        monkeypatch.setattr(hs.os, "listdir", listdir)

        with pytest.raises(AgentError) as raised:
            ctx_for().claude_session()

        assert raised.value.status_code == 503

    def test_an_unreadable_commit_fails_the_turn(self, cluster):
        session = turn("one")
        commit = cluster.latest(session.session_id)
        (
            cluster.remote / session.session_id / hs._commit_name(commit.revision)
        ).write_text("{not json")
        cluster.restart("a")

        with pytest.raises(AgentError):
            ctx_for().claude_session()


def _age(cluster, session_id, days):
    """Make the session's content ``days`` old."""
    folder = cluster.remote / session_id
    commit = cluster.latest(session_id)
    path = folder / hs._commit_name(commit.revision)
    body = json.loads(path.read_text())
    body["created"] = time.time() - days * 86400
    path.write_text(json.dumps(body))


class TestErasure:
    def test_an_erased_conversation_is_not_resumed_anywhere(self, cluster):
        session = turn("one")
        cluster.replica("b")
        turn("two")  # b holds a copy and knows its revision
        cluster.replica("a")

        hs._erase(session.session_id)

        assert [n for n in cluster.kept(session.session_id) if "data-" in n] == []
        assert cluster.latest(session.session_id).deleted is True
        assert hs._local_transcripts(session.session_id) == []
        cluster.replica("b")
        again = ctx_for().claude_session()
        assert again.resumed is False
        assert hs._local_transcripts(session.session_id) == []

    def test_a_first_turn_running_during_the_erasure_does_not_bring_it_back(
        self, cluster
    ):
        # Nothing was saved yet when the turn opened: the deletion still wins.
        ctx = ctx_for()
        session = ctx.claude_session()
        hs._erase(session.session_id)
        cli_turn(session, "one")

        ctx._save_claude_sessions()

        assert cluster.latest(session.session_id).deleted is True
        assert ctx_for().claude_session().resumed is False

    def test_a_later_turn_running_during_the_erasure_does_not_bring_it_back(
        self, cluster
    ):
        session = turn("one")
        ctx = ctx_for()
        cli_turn(ctx.claude_session(), "two")
        cluster.replica("b")
        hs._erase(session.session_id)  # on another replica
        cluster.replica("a")

        ctx._save_claude_sessions()

        assert cluster.latest(session.session_id).deleted is True
        assert hs._local_transcripts(session.session_id) == []

    def test_a_second_delete_fences_a_turn_opened_after_the_first(self, cluster):
        session = turn("one")
        hs._erase(session.session_id)
        ctx = ctx_for()
        running = ctx.claude_session()  # opens the first deletion marker
        hs._erase(session.session_id)
        cli_turn(running, "two")  # the turn goes on writing

        ctx._save_claude_sessions()

        assert cluster.latest(session.session_id).deleted is True
        assert ctx_for().claude_session().resumed is False

    def test_a_second_delete_fences_a_first_turn_too(self, cluster):
        # The turn opened no commit; two deletes later, revision 1 is free again.
        ctx = ctx_for()
        running = ctx.claude_session()
        hs._erase(running.session_id)
        hs._erase(running.session_id)
        cli_turn(running, "one")

        ctx._save_claude_sessions()

        assert cluster.latest(running.session_id).deleted is True
        assert [n for n in cluster.kept(running.session_id) if "data-" in n] == []
        assert ctx_for().claude_session().resumed is False

    def test_an_earlier_commit_that_cannot_be_read_is_kept_for_a_retry(self, cluster):
        session = turn("one")
        folder = cluster.remote / session.session_id
        (folder / hs._commit_name(0)).write_text("{not json")

        with pytest.raises(OSError):
            hs._erase(session.session_id)

        assert hs._commit_name(0) in cluster.kept(session.session_id)
        assert cluster.latest(session.session_id).deleted is True

    def test_a_restarted_worker_with_its_disk_does_not_resume_a_deleted_one(
        self, cluster
    ):
        session = turn("one")
        cluster.replica("b")
        hs._erase(session.session_id)
        cluster.replica("a")
        hs._known.clear()  # a's process restarted; its disk did not

        again = ctx_for().claude_session()

        assert again.resumed is False
        assert hs._local_transcripts(session.session_id) == []

    def test_a_conversation_can_start_again_after_its_erasure(self, cluster):
        session = turn("one")
        hs._erase(session.session_id)

        assert turn("two").resumed is False
        assert turn("three").resumed is True
        assert cluster.stored(session.session_id) == ["two", "three"]

    def test_past_the_retention_a_session_is_erased(self, cluster):
        session = turn("one")
        _age(cluster, session.session_id, 3)
        memory = InMemoryAgentMemory()
        memory._message_retention = 2

        assert ctx_for(memory=memory).claude_session().resumed is False
        assert cluster.latest(session.session_id).deleted is True

    def test_prune_erases_what_nobody_came_back_to(self, cluster):
        old = turn("one", conversation_id="old")
        fresh = turn("one", conversation_id="fresh")
        _age(cluster, old.session_id, 3)

        assert hs._prune(2) == 1
        assert cluster.latest(old.session_id).deleted is True
        assert cluster.stored(fresh.session_id) == ["one"]

    def test_prune_forgets_old_deletion_markers(self, cluster):
        session = turn("one")
        hs._erase(session.session_id)
        folder = cluster.remote / session.session_id
        commit = cluster.latest(session.session_id)
        path = folder / hs._commit_name(commit.revision)
        path.write_text(json.dumps({"deleted": True, "saved": time.time() - 2 * 86400}))

        hs._prune(None)

        assert not folder.exists()


class _DatedMemory(InMemoryAgentMemory):
    """A store that says when each message was written, as the managed one does."""

    def __init__(self, written):
        super().__init__()
        self._message_retention = 2
        self._written = written

    def transcript(self, conversation_id, *, include_events=False):
        return [
            {"role": "user", "content": "x", "created_at": w} for w in self._written
        ]


class TestRetentionClock:
    def test_a_new_session_is_as_old_as_the_history_it_may_be_given(self, cluster):
        from datetime import datetime, timedelta, timezone

        # Naive UTC, as the managed store writes it.
        written = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(days=1.5)
        memory = _DatedMemory([written.isoformat()])

        session = turn("one", memory=memory)

        created = cluster.latest(session.session_id).created
        assert abs(created - (time.time() - 1.5 * 86400)) < 60
        # So it goes when that message would have, not two days from now.
        _age(cluster, session.session_id, 2.1)
        assert hs._prune(2) == 1

    def test_a_resumed_session_keeps_its_first_clock(self, cluster):
        session = turn("one")
        first = cluster.latest(session.session_id).created
        turn("two")

        assert cluster.latest(session.session_id).created == first

    def test_without_dates_the_clock_starts_at_the_first_save(self, cluster):
        memory = InMemoryAgentMemory()
        memory._message_retention = 2

        session = turn("one", memory=memory)

        assert abs(cluster.latest(session.session_id).created - time.time()) < 60


class TestAfterTheTurnEnded:
    def test_a_turn_that_ended_before_its_handler_asked_opens_nothing(self, cluster):
        ctx = ctx_for()
        assert ctx._close_claude_sessions_if_none() is True

        with pytest.raises(AgentError) as raised:
            ctx.claude_session()

        assert raised.value.code == "turn_ended"
        # The conversation is free for the next turn.
        assert turn("next").resumed is False

    def test_a_turn_that_ended_during_the_restore_frees_the_session(
        self, cluster, monkeypatch
    ):
        ctx = ctx_for()
        real = hs._restore

        def restore(*args, **kwargs):
            opened = real(*args, **kwargs)
            ctx._release_claude_sessions()  # the client hung up meanwhile
            return opened

        monkeypatch.setattr(hs, "_restore", restore)

        with pytest.raises(AgentError) as raised:
            ctx.claude_session()

        assert raised.value.code == "turn_ended"
        assert hs._busy == set()

    def test_without_memory_too(self, cluster):
        ctx = ctx_for(memory=None)
        ctx._release_claude_sessions()

        with pytest.raises(AgentError):
            ctx.claude_session()


class TestWithoutMemory:
    def test_every_turn_is_a_new_session_kept_nowhere(self, cluster):
        first = turn("one", memory=None)
        second = turn("two", memory=None)

        assert first.session_id != second.session_id
        assert second.resumed is False
        assert not cluster.remote.exists()
        assert hs._local_transcripts(first.session_id) == []

    def test_stateless_turns_leave_nothing_behind_in_the_process(self, cluster):
        for n in range(50):
            turn(str(n), memory=None)

        assert hs._known == {}


class TestStorage:
    @pytest.mark.skipif(os.name != "posix", reason="POSIX modes")
    def test_the_deployment_folder_is_private_and_the_shared_one_is_not(self, cluster):
        previous = os.umask(0o007)
        try:
            turn("one")
        finally:
            os.umask(previous)

        assert stat.S_IMODE(cluster.remote.stat().st_mode) == 0o700
        # Another member's deployment has to make its own folder in here.
        assert stat.S_IMODE(cluster.remote.parent.stat().st_mode) & 0o070 == 0o070

    @pytest.mark.skipif(os.name != "posix", reason="POSIX modes")
    def test_a_folder_that_cannot_be_made_private_is_not_saved_to(
        self, cluster, monkeypatch
    ):
        # The mount gives group access whatever is asked for; a chmod it ignored
        # must not leave the transcripts readable.
        monkeypatch.setattr(hs.os, "chmod", lambda path, mode: None)
        previous = os.umask(0o007)
        try:
            ctx = ctx_for()
            session = ctx.claude_session()
            cli_turn(session, "one")
            ctx._save_claude_sessions()
        finally:
            os.umask(previous)

        assert cluster.kept(session.session_id) == []

    def test_one_of_two_racing_saves_wins(self, cluster):
        # The rename that publishes a commit refuses an existing one, in any
        # process: of writers racing for the same commit exactly one succeeds.
        folder = cluster.remote / "s"
        folder.mkdir(parents=True)
        barrier = threading.Barrier(8)
        results = []

        def publish(n):
            barrier.wait()
            results.append(hs._publish(folder, 1, {"data": f"data-{n}"}))

        threads = [threading.Thread(target=publish, args=(n,)) for n in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        assert sorted(results) == [False] * 7 + [True]
        assert [p.name for p in folder.iterdir()] == [hs._commit_name(1)]

    def test_a_failed_publish_leaves_the_previous_copy_whole(
        self, cluster, monkeypatch
    ):
        session = turn("one")
        ctx = ctx_for()
        cli_turn(ctx.claude_session(), "two")

        def fail(source, target):
            raise OSError("Input/output error")

        monkeypatch.setattr(hs, "_rename_no_replace", fail)
        ctx._save_claude_sessions()

        assert cluster.stored(session.session_id) == ["one"]
        assert len([n for n in cluster.kept(session.session_id) if "data-" in n]) == 1

    def test_older_commits_and_copies_are_collected(self, cluster):
        session = turn("one")
        turn("two")
        turn("three")

        kept = cluster.kept(session.session_id)
        assert [n for n in kept if n.startswith("commit-")] == [hs._commit_name(3)]
        assert len([n for n in kept if n.startswith("data-")]) == 1

    def test_without_hopsfs_transcripts_stay_local(self, tmp_path, monkeypatch):
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
        monkeypatch.delenv(hs.SESSIONS_DIR_ENV, raising=False)
        monkeypatch.setattr(hs, "HOPSFS_MOUNT", str(tmp_path / "absent"))
        monkeypatch.setattr(hs, "_known", {})

        turn("one")

        assert hs._remote_dir() is None
        assert turn("two").resumed is True


class TestPublishOutcomes:
    """A rename whose reply was lost: the mount retries it and the retry sees its own result."""

    def _landing_then(self, monkeypatch, outcome):
        real = hs._rename_no_replace

        def lands_then_reports(source, target):
            assert real(source, target)
            if outcome == "raise":
                raise FileNotFoundError(2, "No such file or directory", str(source))
            return False

        monkeypatch.setattr(hs, "_rename_no_replace", lands_then_reports)

    @pytest.mark.parametrize("outcome", ["raise", "refused"])
    def test_a_publish_that_landed_is_kept(self, cluster, monkeypatch, outcome):
        session = turn("one")
        with pytest.MonkeyPatch.context() as patch:
            self._landing_then(patch, outcome)
            turn("two")
        cluster.restart("a")
        hs._known.clear()

        assert turn("three").resumed is True
        assert cluster.stored(session.session_id) == ["one", "two", "three"]

    def test_a_commit_whose_copy_is_gone_starts_the_session_over(self, cluster):
        # Not a 503 on every turn: the conversation goes on from the history.
        session = turn("one")
        commit = cluster.latest(session.session_id)
        shutil.rmtree(cluster.remote / session.session_id / commit.data)
        cluster.restart("a")
        hs._known.clear()

        again = turn("two")

        assert again.resumed is False
        assert turn("three").resumed is True
        assert cluster.stored(session.session_id) == ["two", "three"]

    def test_an_erasure_leaves_a_copy_saved_over_its_marker(self, cluster, monkeypatch):
        # Between the marker and the removal another replica starts the
        # conversation again: its copy is a new conversation and stays.
        session = turn("one")
        real = hs._publish

        def publish(folder, revision, body):
            published = real(folder, revision, body)
            if published and body.get("deleted"):
                # Replica b, another process: a copy, then the next commit.
                data = folder / "data-from-b"
                data.mkdir()
                (data / "transcript.jsonl").write_text(
                    json.dumps({"type": "user", "text": "new on b"}) + "\n"
                )
                real(folder, revision + 1, {"data": data.name, "created": time.time()})
            return published

        monkeypatch.setattr(hs, "_publish", publish)
        hs._erase(session.session_id)

        assert cluster.stored(session.session_id) == ["new on b"]


class TestDeletionAfterTheMarkerIsForgotten:
    def test_a_replicas_old_copy_does_not_come_back(self, cluster):
        # The reviewer's probe: a replica's cached copy must not match a
        # session started again once the deleted one's folder is gone.
        session = turn("SECRET from before the delete")  # on a
        cluster.replica("b")
        hs._erase(session.session_id)
        shutil.rmtree(cluster.remote / session.session_id)  # as the sweep does
        turn("new start")  # on b, revision 1 again
        cluster.replica("a")

        again = turn("next")

        assert cluster.stored(session.session_id) == ["new start", "next"]
        assert again.resumed is True


class TestOnlySessionDeploymentsAreTouched:
    def test_a_delete_writes_nothing_for_an_agent_without_sessions(self, cluster):
        hs._erase(hs._session_id("1025", "never-used"))

        assert not cluster.remote.exists()

    def test_a_delete_fences_a_first_turn_of_this_process(self, cluster):
        ctx = ctx_for()
        session = ctx.claude_session()  # nothing stored anywhere yet

        hs._erase(session.session_id)

        assert cluster.latest(session.session_id).deleted is True


class TestUnreadableMount:
    @pytest.fixture
    def broken(self, tmp_path, monkeypatch):
        import errno

        monkeypatch.delenv(hs.SESSIONS_DIR_ENV, raising=False)
        monkeypatch.setenv("DEPLOYMENT_ID", "1025")
        monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path / "claude"))
        monkeypatch.setattr(hs, "_known", {})
        monkeypatch.setattr(hs, "_busy", set())
        monkeypatch.setattr(hs, "HOPSFS_MOUNT", str(tmp_path / "hopsfs"))
        real = os.stat

        def stat_(path, *args, **kwargs):
            if str(path) == str(tmp_path / "hopsfs"):
                raise OSError(errno.ENOTCONN, "Transport endpoint is not connected")
            return real(path, *args, **kwargs)

        monkeypatch.setattr(hs.os, "stat", stat_)

    def test_a_turn_is_a_retryable_503(self, broken):
        with pytest.raises(AgentError) as raised:
            ctx_for().claude_session()

        assert raised.value.status_code == 503

    def test_a_delete_fails_rather_than_pretending(self, broken):
        with pytest.raises(OSError):
            hs._erase(hs._session_id("1025", "conv_1"))


class TestSweepWithoutMemory:
    def test_the_expiry_saved_with_a_session_still_applies(self, cluster):
        memory = InMemoryAgentMemory()
        memory._message_retention = 2
        session = turn("one", memory=memory)
        commit = cluster.latest(session.session_id)
        assert abs(commit.expires - (commit.created + 2 * 86400)) < 1
        _age(cluster, session.session_id, 3)
        path = cluster.remote / session.session_id / hs._commit_name(commit.revision)
        body = json.loads(path.read_text())
        body["expires"] = time.time() - 86400
        path.write_text(json.dumps(body))

        # Redeployed without memory: no retention now.
        assert hs._prune(None) == 1
        assert cluster.latest(session.session_id).deleted is True

    def test_a_first_save_that_died_leaves_nothing_after_a_while(self, cluster):
        folder = cluster.remote / "dead-session"
        orphan = folder / "data-0123"
        orphan.mkdir(parents=True)
        (orphan / "transcript.jsonl").write_text("x")
        old = time.time() - 2 * hs._ORPHAN_SECONDS
        os.utime(orphan, (old, old))

        hs._prune(None)

        assert not folder.exists()


class TestSymbolicLinks:
    @pytest.mark.skipif(os.name != "posix", reason="POSIX links")
    def test_a_link_in_the_side_files_is_not_followed(self, cluster, tmp_path):
        secret = tmp_path / "secret.txt"
        secret.write_text("not the session's")
        ctx = ctx_for()
        session = ctx.claude_session()
        path = cli_turn(session, "one")
        side = path.parent / session.session_id
        side.mkdir()
        (side / "tool-1.txt").write_text("x")
        (side / "leak.txt").symlink_to(secret)
        ctx._save_claude_sessions()

        commit = cluster.latest(session.session_id)
        stored = cluster.remote / session.session_id / commit.data / "side"
        assert sorted(p.name for p in stored.iterdir()) == ["tool-1.txt"]


def test_latest_reads_the_commit_that_replaced_the_one_it_listed(tmp_path, monkeypatch):
    # A save or an erase publishes a newer commit and removes the older one. A
    # reader that listed the older one must find the newer, not "never saved".
    folder = tmp_path / "session"
    folder.mkdir()
    assert hs._publish(folder, 1, {"data": "data-1"})
    real = hs._read_commit
    raced = []

    def read(target, revision):
        if not raced:
            raced.append(revision)
            assert hs._publish(target, revision + 1, {"deleted": True})
            (target / hs._commit_name(revision)).unlink()
        return real(target, revision)

    monkeypatch.setattr(hs, "_read_commit", read)
    commit = hs._latest(folder)
    assert raced == [1]
    assert (commit.revision, commit.deleted) == (2, True)


def test_latest_gives_up_on_commits_that_keep_changing(tmp_path, monkeypatch):
    folder = tmp_path / "session"
    folder.mkdir()
    assert hs._publish(folder, 1, {"data": "data-1"})
    monkeypatch.setattr(hs, "_read_commit", lambda target, revision: None)
    with pytest.raises(hs.SessionUnavailable):
        hs._latest(folder)
    assert hs._latest(tmp_path / "never-saved") is None
