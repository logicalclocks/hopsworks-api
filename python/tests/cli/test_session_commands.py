"""``hops session`` commands against an in-memory HopsFS and a faked terminal REST resource.

The dataset API is an autospec of the real DatasetApi whose methods read and write a dict.
The REST client answers the terminal endpoints the way the backend does.
"""

from __future__ import annotations

import json
import os
import socket
from dataclasses import dataclass, field
from pathlib import Path
from unittest import mock

import pytest
from hopsworks.cli import config
from hopsworks.cli.commands import session
from hopsworks.project import Project
from hopsworks_common import client
from hopsworks_common.core.dataset_api import DatasetApi
from hopsworks_common.core.inode import Inode

from tests.cli.helpers import invoke, rest_error


_ROOT = "Users/lex/teleport"
_PUSHED = "2026-09-05T08:00:00+00:00"
_ME = f"laptop:{socket.gethostname()}"


class _Store:
    """HopsFS as a dict of path to text, served through a DatasetApi autospec."""

    def __init__(self):
        self.files: dict[str, str] = {}
        self.uploads: list[str] = []
        self.failing_uploads: set[str] = set()
        self.broken_downloads: dict[str, Exception] = {}
        self.land_on_manifest = False
        self.api = mock.create_autospec(DatasetApi, instance=True)
        self.api._list_all.side_effect = self._list_all
        self.api.list.side_effect = lambda path: [
            f"{path}/{entry.name}" for entry in self._list_all(path)
        ]
        self.api.download.side_effect = self._download
        self.api.upload.side_effect = self._upload
        self.api.remove.side_effect = lambda path: self.files.pop(path)

    def put(self, path: str, value) -> None:
        self.files[path] = value if isinstance(value, str) else json.dumps(value)

    def json(self, path: str):
        return json.loads(self.files[path])

    def _list_all(self, path):
        prefix = path + "/"
        children = {
            key[len(prefix) :].split("/")[0]
            for key in self.files
            if key.startswith(prefix)
        }
        if not children:
            raise rest_error(404)
        return [Inode({"name": name}) for name in sorted(children)]

    def _download(self, path, local_path=None, overwrite=False, **kwargs):
        if path in self.broken_downloads:
            raise self.broken_downloads[path]
        if path not in self.files:
            raise rest_error(404)
        Path(local_path).write_text(self.files[path])
        return local_path

    def _upload(self, local_path, upload_path, overwrite=False, **kwargs):
        name = Path(local_path).name
        if name in self.failing_uploads:
            raise rest_error(500)
        text = Path(local_path).read_text()
        self.files[f"{upload_path}/{name}"] = text
        self.uploads.append(name)
        if self.land_on_manifest and name.endswith(".teleport.json"):
            sid = name[: -len(".teleport.json")]
            self.put(
                f"{upload_path}/{sid}.landed.json",
                {"pushed_at": json.loads(text)["pushed_at"]},
            )
        return f"{upload_path}/{name}"


class _Rest:
    """The REST client: the attributes the CLI reads and the terminal endpoints."""

    _base_url = "https://hops:8182"
    _username = "lex"
    _verify = True

    def _replace_public_host(self, url):
        return url

    def __init__(self):
        self.running = False
        self.requests: list[tuple] = []
        self.failures: dict[str, Exception] = {}
        self.start_reply: dict | None = {
            "wsUrl": "/terminal/ws",
            "minutesUntilExpiration": 720,
        }
        self.extend_reply: dict | None = None

    def _send_request(self, method, path_params, query_params=None, **kwargs):
        action = path_params[3] if len(path_params) > 3 else method
        self.requests.append((method, action, query_params))
        if action in self.failures:
            raise self.failures[action]
        if action == "start":
            self.running = True
            return self.start_reply
        if action == "session":
            return {"running": self.running, "wsUrl": "/terminal/ws"}
        if action == "extend":
            return self.extend_reply
        if action == "DELETE":
            self.running = False
            return None
        raise AssertionError(f"unexpected terminal request {method} {path_params}")


@dataclass
class _Env:
    rest: _Rest
    store: _Store
    slug: str
    local: Path
    opened: list[str] = field(default_factory=list)
    git: dict | None = None

    @property
    def dest(self) -> str:
        return f"{_ROOT}/{self.slug}"

    def transcript(self, name: str, text: str, *, fresh: bool = False) -> Path:
        self.local.mkdir(parents=True, exist_ok=True)
        path = self.local / name
        path.write_text(text)
        if not fresh:
            os.utime(path, (1, 1))
        return path

    def stage(self, sid: str, text: str, *, baton: dict | None, manifest=None):
        self.store.put(f"{self.dest}/{sid}.jsonl", text)
        if baton is not None:
            self.store.put(f"{self.dest}/{sid}.baton.json", baton)
        if manifest is not None:
            self.store.put(f"{self.dest}/{sid}.teleport.json", manifest)


@pytest.fixture
def env(authed_config, tmp_path, monkeypatch) -> _Env:
    workdir = tmp_path / "proj"
    workdir.mkdir()
    monkeypatch.setattr(Path, "cwd", classmethod(lambda cls: workdir))
    claude = tmp_path / "claude"
    monkeypatch.setattr(session, "_CLAUDE_PROJECTS", claude)
    rest = _Rest()
    monkeypatch.setattr(client, "_get_instance", lambda: rest)
    store = _Store()
    project = mock.Mock(spec=Project)
    project.id = 7
    project.name = "demo"
    project.get_dataset_api.return_value = store.api
    monkeypatch.setattr(session.conn, "get_project", lambda ctx: project)
    slug = session._cwd_slug()
    e = _Env(rest=rest, store=store, slug=slug, local=claude / slug)
    monkeypatch.setattr(session.git_sync, "maybe_collect", lambda *args: e.git)
    monkeypatch.setattr(session.time, "sleep", lambda seconds: None)
    # No xdg-open and no lsof: the browser goes through webbrowser, activity through mtime.
    monkeypatch.setattr(session.shutil, "which", lambda name: None)

    def open_browser(url):
        e.opened.append(url)
        return True

    monkeypatch.setattr(session.webbrowser, "open", open_browser)
    return e


def _json(result) -> dict:
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)


# region push


def test_push_fails_loudly_when_the_transcript_upload_fails(env):
    env.transcript("sid1.jsonl", "a\n")
    env.store.failing_uploads.add("sid1.jsonl")
    result = invoke("session", "push")
    assert result.exit_code == 1
    assert "Failed to ship session" in result.output
    assert "sid1.teleport.json" not in env.store.uploads


def test_push_warns_when_the_baton_cannot_be_recorded(env):
    env.transcript("sid1.jsonl", "a\n")
    env.store.failing_uploads.add("sid1.baton.json")
    result = invoke("session", "push")
    assert result.exit_code == 0, result.output
    assert "Could not record the baton hand-off" in result.output


def test_push_leaves_the_session_you_are_in_live_locally(env):
    jsonl = env.transcript("sid1.jsonl", "a\n", fresh=True)
    result = invoke("session", "push")
    assert result.exit_code == 0, result.output
    assert "stays live on this machine" in result.output
    assert jsonl.is_file()
    assert env.store.json(f"{env.dest}/sid1.baton.json")["holder"] == "pod:demo"


@pytest.mark.parametrize("lands", [True, False])
def test_push_json_reports_the_staging_without_opening_a_browser(env, lands):
    env.transcript("sid1.jsonl", "a\nb\n")
    env.store.land_on_manifest = lands
    out = _json(invoke("--json", "session", "push"))
    assert out == {
        "session_id": "sid1",
        "slug": env.slug,
        "project": "demo",
        "shipped_to": f"{env.dest}/sid1.jsonl",
        "ws_url": "/terminal/ws",
        "terminal_url": "https://hops:8182/p/7?terminal=open",
        "landed": lands,
        "landing_steps": [
            f"mkdir -p ~/.claude/projects/{env.slug}",
            f"cp /hopsfs/{env.dest}/sid1.jsonl ~/.claude/projects/{env.slug}/",
            "claude --resume sid1",
        ],
    }
    assert env.opened == []


def test_push_without_a_terminal_still_stages_and_prints_the_manual_landing(env):
    env.transcript("sid1.jsonl", "a\n")
    env.rest.failures["start"] = rest_error(403)
    result = invoke("session", "push")
    assert result.exit_code == 0, result.output
    assert "Terminal pod not started" in result.output
    assert "No terminal pod to land it; land it manually:" in result.output
    assert "  claude --resume sid1" in result.output
    assert "sid1.teleport.json" in env.store.uploads


def test_push_says_nothing_about_time_left_when_the_terminal_does_not_say(env):
    env.transcript("sid1.jsonl", "a\n")
    env.rest.start_reply = {"wsUrl": "/terminal/ws"}
    env.store.land_on_manifest = True
    result = invoke("session", "push")
    assert result.exit_code == 0, result.output
    assert "Terminal pod ready" in result.output
    assert "Terminal session:" not in result.output
    assert "Landed on pod demo" in result.output


def test_push_carries_the_git_context_in_the_manifest(env):
    env.transcript("sid1.jsonl", "a\n")
    env.git = {"url": "git@github.com:lex/x.git", "branch": "main"}
    result = invoke("session", "push", "--model", "opus", "--prompt", "go on")
    assert result.exit_code == 0, result.output
    manifest = env.store.json(f"{env.dest}/sid1.teleport.json")
    assert manifest["git"] == env.git
    assert (manifest["mode"], manifest["model"], manifest["prompt"]) == (
        "push",
        "opus",
        "go on",
    )


def test_push_no_open_prints_the_url_without_opening_it(env):
    env.transcript("sid1.jsonl", "a\n")
    result = invoke("session", "push", "--no-open")
    assert result.exit_code == 0, result.output
    assert env.opened == []
    assert "Open the terminal in your browser: https://hops:8182/p/7" in result.output


# endregion

# region new


def _new_manifest(env) -> dict:
    (path,) = [p for p in env.store.files if p.endswith(".teleport.json")]
    return env.store.json(path)


def test_new_stages_a_fresh_session_and_reports_its_landing(env):
    env.store.land_on_manifest = True
    env.store.api.mkdir.side_effect = rest_error(400)
    result = invoke("session", "new", "--model", "opus", "--prompt", "triage")
    assert result.exit_code == 0, result.output
    assert "✓ Staged a new session for demo" in result.output
    assert "✓ Landed on pod demo" in result.output
    manifest = _new_manifest(env)
    assert (manifest["mode"], manifest["model"], manifest["prompt"]) == (
        "new",
        "opus",
        "triage",
    )
    assert env.opened == ["https://hops:8182/p/7?terminal=open"]


def test_new_says_when_the_session_has_not_landed_yet(env):
    result = invoke("session", "new", "--no-open")
    assert result.exit_code == 0, result.output
    assert "Not landed yet — a fresh Claude session opens" in result.output
    assert env.opened == []


def test_new_json_reports_the_staged_session(env):
    out = _json(invoke("--json", "session", "new"))
    assert out["session_id"] == _new_manifest(env)["session_id"]
    assert {k: v for k, v in out.items() if k != "session_id"} == {
        "slug": env.slug,
        "project": "demo",
        "mode": "new",
        "ws_url": "/terminal/ws",
        "terminal_url": "https://hops:8182/p/7?terminal=open",
        "landed": False,
    }
    assert env.opened == []


# endregion

# region pull


def _dead_pod_baton(lines: int) -> dict:
    return {"session_id": "sid1", "holder": "pod:demo", "transferred_lines": lines}


def test_pull_rejects_ours_and_theirs_together(env):
    result = invoke("session", "pull", "--ours", "--theirs")
    assert result.exit_code == 1
    assert "mutually exclusive" in result.output


@pytest.mark.parametrize(
    ("staged", "message"),
    [
        ([], "No sessions staged for this directory"),
        (
            ["s1", "s2"],
            "Multiple sessions staged for this directory; pass a session id",
        ),
    ],
)
def test_pull_without_an_id_needs_exactly_one_staged_session(env, staged, message):
    for sid in staged:
        env.stage(sid, "a\n", baton=None)
    result = invoke("session", "pull")
    assert result.exit_code == 1
    assert message in result.output


@pytest.mark.parametrize(
    ("sid", "message"),
    [("../x", "Invalid session id"), ("missing", "No staged session 'missing'")],
)
def test_pull_with_an_id_must_name_a_staged_session(env, sid, message):
    env.stage("sid1", "a\n", baton=None)
    result = invoke("session", "pull", sid)
    assert result.exit_code == 1
    assert message in result.output


@pytest.mark.parametrize(
    ("manifest", "hint"),
    [
        (
            {"cwd": "/home/lex/my proj"},
            "  cd '/home/lex/my proj' && claude --resume sid9",
        ),
        (None, "  a path whose slug is -other, then: claude --resume sid9"),
    ],
)
def test_pull_by_id_from_another_directory_points_at_its_origin(env, manifest, hint):
    env.store.put(f"{_ROOT}/-other/sid9.jsonl", "a\n")
    if manifest:
        env.store.put(f"{_ROOT}/-other/sid9.teleport.json", manifest)
    result = invoke("session", "pull", "sid9")
    assert result.exit_code == 0, result.output
    assert "This session came from another directory" in result.output
    assert hint in result.output
    pulled = env.local.parent / "-other" / "sid9.jsonl"
    assert pulled.read_text() == "a\n"


def test_pull_refuses_a_session_another_machine_holds_unless_forced(env):
    env.stage(
        "sid1",
        "a\n",
        baton={"holder": "laptop:elsewhere", "transferred_lines": 1},
    )
    result = invoke("session", "pull")
    assert result.exit_code == 1
    assert "Another machine holds this session (laptop:elsewhere)" in result.output

    result = invoke("session", "pull", "--force")
    assert result.exit_code == 0, result.output
    assert env.store.json(f"{env.dest}/sid1.baton.json")["holder"] == _ME


def test_pull_of_a_session_this_machine_holds_needs_no_force(env):
    env.stage("sid1", "a\n", baton={"holder": _ME, "transferred_lines": 1})
    env.transcript("sid1.jsonl", "a\n")
    result = invoke("session", "pull")
    assert result.exit_code == 0, result.output
    assert "Resume it here with:\n  claude --resume sid1" in result.output


def test_pull_reports_a_failed_download(env):
    env.stage("sid1", "a\n", baton=None)
    env.store.broken_downloads[f"{env.dest}/sid1.jsonl"] = rest_error(500)
    result = invoke("session", "pull")
    assert result.exit_code == 1
    assert "Failed to pull session" in result.output


def test_pull_of_a_fork_refuses_to_replace_a_different_local_copy(env):
    env.stage("sid1", "a\npod\n", baton=None)
    env.transcript("sid1.jsonl", "a\nmine\n")
    result = invoke("session", "pull")
    assert result.exit_code == 1
    assert "A different local copy of this session exists" in result.output
    assert (env.local / "sid1.jsonl").read_text() == "a\nmine\n"


def test_pull_theirs_of_a_fork_parks_the_local_copy_and_mints_no_baton(env):
    env.stage("sid1", "a\npod\n", baton=None)
    env.transcript("sid1.jsonl", "a\nmine\n")
    out = _json(invoke("--json", "session", "pull", "--theirs"))
    assert out["took"] == "remote"
    assert out["baton"] is None
    assert out["parked"].startswith("sid1.jsonl.diverged-")
    assert (env.local / out["parked"]).read_text() == "a\nmine\n"
    assert (env.local / "sid1.jsonl").read_text() == "a\npod\n"
    assert "sid1.baton.json" not in env.store.uploads


@pytest.mark.parametrize(
    ("local", "remote", "baseline", "flags", "took", "parked", "result_text"),
    [
        ("a\nb\n", "a\nb\n", 2, [], "local", None, "a\nb\n"),
        ("a\n", "a\nb\n", 1, [], "remote", None, "a\nb\n"),
        ("a\nb\n", "a\n", 1, [], "local", None, "a\nb\n"),
        ("a\nb\nx\n", "a\nb\ny\n", 2, ["--ours"], "local", "remote", "a\nb\nx\n"),
        ("a\nb\nx\n", "a\nb\ny\n", 2, ["--theirs"], "remote", "diverged", "a\nb\ny\n"),
        ("a\nX\n", "a\nb\n", 2, ["--theirs"], "remote", "diverged", "a\nb\n"),
    ],
    ids=["same", "fast_forward", "local_ahead", "ours", "theirs", "no_common_history"],
)
def test_pull_reconciles_the_two_transcripts_and_hands_the_baton_here(
    env, local, remote, baseline, flags, took, parked, result_text
):
    env.stage("sid1", remote, baton=_dead_pod_baton(baseline))
    env.transcript("sid1.jsonl", local)
    out = _json(invoke("--json", "session", "pull", *flags))
    assert out["took"] == took
    assert out["baton"] == _ME
    assert (env.local / "sid1.jsonl").read_text() == result_text
    if parked is None:
        assert out["parked"] is None
    else:
        assert out["parked"].startswith(f"sid1.jsonl.{parked}-")
        losing = remote if took == "local" else local
        assert (env.local / out["parked"]).read_text() == losing
    baton = env.store.json(f"{env.dest}/sid1.baton.json")
    assert (baton["holder"], baton["prev_holder"]) == (_ME, "pod:demo")
    assert baton["transferred_lines"] == len(result_text.splitlines())


@pytest.mark.parametrize(
    ("local", "remote", "flags", "message"),
    [
        (
            "a\nb\nx\n",
            "a\nb\ny\nz\n",
            [],
            "diverged since the hand-off (local +1, pod +2 lines)",
        ),
        ("a\nX\n", "a\nb\n", [], "share no common history"),
        ("a\nX\n", "a\nb\n", ["--ours"], "share no common history"),
    ],
)
def test_pull_refuses_to_pick_a_side_of_a_divergence_on_its_own(
    env, local, remote, flags, message
):
    env.stage("sid1", remote, baton=_dead_pod_baton(2))
    env.transcript("sid1.jsonl", local)
    result = invoke("session", "pull", *flags)
    assert result.exit_code == 1
    assert message in result.output
    assert (env.local / "sid1.jsonl").read_text() == local


def test_pull_restores_a_transcript_push_renamed_aside(env):
    env.stage("sid1", "a\n", baton=_dead_pod_baton(1))
    env.transcript("sid1.jsonl.away", "a\nb\n")
    env.transcript("sid1.away.json", '{"project": "demo"}')
    result = invoke("session", "pull")
    assert result.exit_code == 0, result.output
    assert sorted(p.name for p in env.local.iterdir()) == ["sid1.jsonl"]
    assert (env.local / "sid1.jsonl").read_text() == "a\nb\n"


def test_pull_keeps_the_transcripts_bytes(env):
    # 🔍 holds the byte 0x8d, which Windows' cp1252 cannot decode; \xff is not UTF-8 at all.
    transcript = '{"m": "Łódź 🔍 ✓"}\r\n'.encode() + b'{"m": "\xff"}\n'
    env.stage("sid1", "", baton=None)
    download = env.store.api.download.side_effect

    def download_bytes(path, local_path=None, **kwargs):
        if path != f"{env.dest}/sid1.jsonl":
            return download(path, local_path=local_path, **kwargs)
        Path(local_path).write_bytes(transcript)
        return local_path

    env.store.api.download.side_effect = download_bytes
    result = invoke("session", "pull")
    assert result.exit_code == 0, result.output
    assert (env.local / "sid1.jsonl").read_bytes() == transcript


def test_pull_text_names_the_parked_side_and_the_git_flow(env):
    env.stage(
        "sid1",
        "a\nb\ny\n",
        baton=_dead_pod_baton(2),
        manifest={"pushed_at": _PUSHED, "git": {"branch": "main"}},
    )
    env.transcript("sid1.jsonl", "a\nb\nx\n")
    result = invoke("session", "pull", "--theirs")
    assert result.exit_code == 0, result.output
    assert "Parked the other side at sid1.jsonl.diverged-" in result.output
    assert "Pod work flows back through git" in result.output
    # The reclaimed push must not land on the next pod boot.
    assert env.store.files[f"{env.dest}/sid1.teleport.json.consumed"] == _PUSHED


def test_pull_warns_when_the_baton_cannot_be_handed_over(env):
    env.stage("sid1", "a\n", baton=_dead_pod_baton(1))
    env.store.failing_uploads.add("sid1.baton.json")
    result = invoke("session", "pull")
    assert result.exit_code == 0, result.output
    assert "the baton could not be updated" in result.output
    assert (env.local / "sid1.jsonl").read_text() == "a\n"


# endregion

# region list


def test_list_shows_where_each_session_of_this_directory_lives(env):
    env.transcript("here.jsonl", "a\n")
    env.transcript("both.jsonl", "a\n")
    env.transcript("gone.away.json", '{"project": "fraud"}')
    env.stage("both", "a\n", baton=None)
    env.stage("there", "a\n", baton=None)
    expected = {
        "both": "local+remote",
        "gone": "away → fraud",
        "here": "local",
        "there": "remote",
    }

    result = invoke("session", "list")
    assert result.exit_code == 0, result.output
    assert "Sessions for this directory:" in result.output
    for sid, where in expected.items():
        assert f"  {sid:<40} {where}" in result.output

    out = _json(invoke("--json", "session", "list"))
    assert out == {
        "slug": env.slug,
        "project": "demo",
        "sessions": [{"session_id": s, "where": w} for s, w in expected.items()],
    }


def test_list_with_nothing_anywhere_says_sessions_are_per_directory(env):
    result = invoke("session", "list")
    assert result.exit_code == 0, result.output
    assert "No sessions for this directory" in result.output


def test_list_all_walks_every_directory_and_reads_the_origin_cwd(env):
    env.store.put(f"{_ROOT}/-a/s1.jsonl", "a\n")
    env.store.put(f"{_ROOT}/-a/s1.teleport.json", {"cwd": "/a", "mode": "push"})
    env.store.put(f"{_ROOT}/-b/s2.jsonl", "a\n")

    result = invoke("session", "list", "--all")
    assert result.exit_code == 0, result.output
    assert "Teleported sessions in demo:" in result.output
    assert f"  {'s1':<40} /a" in result.output
    assert f"  {'s2':<40} -b" in result.output

    out = _json(invoke("--json", "session", "list", "--all"))
    assert out == {
        "project": "demo",
        "sessions": [
            {"session_id": "s1", "slug": "-a", "cwd": "/a", "mode": "push"},
            {"session_id": "s2", "slug": "-b", "cwd": None, "mode": None},
        ],
    }


def test_list_all_with_nothing_staged_says_so(env):
    result = invoke("session", "list", "--all")
    assert result.exit_code == 0, result.output
    assert "No teleported sessions in project demo." in result.output


# endregion

# region stop and extend


def test_stop_deletes_a_running_terminal(env):
    env.rest.running = True
    result = invoke("session", "stop")
    assert result.exit_code == 0, result.output
    assert ("DELETE", "DELETE", None) in env.rest.requests
    assert "✓ Stopped the terminal for demo" in result.output


def test_stop_as_json_deletes_a_running_terminal(env):
    env.rest.running = True
    result = invoke("--json", "session", "stop")
    assert result.exit_code == 0, result.output
    assert ("DELETE", "DELETE", None) in env.rest.requests
    assert json.loads(result.stdout) == {"project": "demo", "stopped": True}


def _deletes(env) -> list:
    return [request for request in env.rest.requests if request[0] == "DELETE"]


def test_stop_with_no_terminal_running_changes_nothing(env):
    result = invoke("session", "stop")
    assert result.exit_code == 0, result.output
    assert _deletes(env) == []
    assert "No terminal running for demo." in result.output


def test_stop_as_json_with_no_terminal_running_changes_nothing(env):
    result = invoke("--json", "session", "stop")
    assert result.exit_code == 0, result.output
    assert _deletes(env) == []
    assert json.loads(result.stdout) == {"project": "demo", "stopped": False}


@pytest.mark.parametrize(
    ("failing", "message"),
    [
        ("session", "Could not check the terminal session"),
        ("DELETE", "Failed to stop the terminal"),
    ],
)
def test_stop_reports_a_failed_request(env, failing, message):
    env.rest.running = True
    env.rest.failures[failing] = rest_error(500)
    result = invoke("session", "stop")
    assert result.exit_code == 1
    assert message in result.output


@pytest.mark.parametrize(
    ("reply", "minutes"), [({"minutesUntilExpiration": 90}, 90), (None, None)]
)
def test_extend_json_reports_the_minutes_left(env, reply, minutes):
    env.rest.extend_reply = reply
    out = _json(invoke("--json", "session", "extend", "--hours", "2"))
    assert out == {"project": "demo", "minutes_left": minutes}
    assert ("POST", "extend", {"hours": 2}) in env.rest.requests


# endregion

# region reset


def _remember_git_sync_choice():
    with config.CONFIG_PATH.open("a") as f:
        f.write('\n[gitsync]\nanswer = "always"\n')


def _stage_key(env):
    env.store.put("Users/lex/.ssh/id_ed25519", "key")


def test_reset_json_with_nothing_to_forget(env):
    out = _json(invoke("--json", "session", "reset"))
    assert out == {"project": "demo", "removed": [], "forgot": False}


def test_reset_json_reports_what_it_removed_without_asking(env):
    _remember_git_sync_choice()
    _stage_key(env)
    env.rest.running = True
    out = _json(invoke("--json", "session", "reset"))
    assert out == {
        "project": "demo",
        "removed": ["id_ed25519"],
        "forgot": True,
        "pod_running": True,
    }
    assert "Users/lex/.ssh/id_ed25519" not in env.store.files


def test_reset_asks_about_only_the_remembered_choice(env):
    _remember_git_sync_choice()
    env.rest.failures["session"] = rest_error(500)
    result = invoke("session", "reset", input="y\n")
    assert result.exit_code == 0, result.output
    assert "Forget the remembered git sync choice?" in result.output
    assert "Forgot the git sync choice" in result.output
    # An unknown pod state earns no note about refreshing the pod's key.
    assert "hops session stop" not in result.output


def test_reset_asks_about_only_the_staged_keys(env):
    _stage_key(env)
    result = invoke("session", "reset", input="y\n")
    assert result.exit_code == 0, result.output
    assert "Forget 1 staged key file(s): id_ed25519?" in result.output
    assert "✓ Removed staged key id_ed25519" in result.output
    assert "Forgot the git sync choice" not in result.output
    assert "hops session stop" not in result.output


# endregion


def test_the_terminal_link_is_on_the_public_host(monkeypatch):
    # HWORKS-4199: in a terminal pod the client's own address is a service name.
    class _Internal(_Rest):
        _base_url = "https://hopsworks.glassfish.service.consul:8182"

        def _replace_public_host(self, url):
            return url._replace(netloc="hopsworks.example.com")

    monkeypatch.setattr(session.client, "_get_instance", lambda: _Internal())
    assert (
        session._terminal_ui_url(119)
        == "https://hopsworks.example.com/p/119?terminal=open"
    )
