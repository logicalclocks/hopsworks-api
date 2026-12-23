"""Tests for the agent a factory system is built with and how it is started."""

from __future__ import annotations

import os
import shlex
import subprocess
from unittest import mock

import click
import pytest
import yaml
from hopsworks.cli import agents, factory_spec, system_doc


def _system(tmp_path, agent=None):
    target = tmp_path / "churn"
    target.mkdir(parents=True)
    system = {"name": "Churn", "slug": "churn", "status": "draft"}
    if agent:
        system["agent"] = agent
    (target / "system.yaml").write_text(
        yaml.safe_dump({"schema_version": 1, "system": system}), encoding="utf-8"
    )
    return target


def test_a_system_recorded_before_agents_is_claudes(tmp_path):
    assert agents.of(_system(tmp_path)) == "claude"
    assert agents.recorded(_system(tmp_path / "x")) is None


def test_a_system_keeps_its_agent(tmp_path):
    target = _system(tmp_path, "copilot")
    assert agents.of(target) == "copilot"
    agents.refuse_other(target, None)
    agents.refuse_other(target, "copilot")
    with pytest.raises(click.ClickException, match="built with GitHub Copilot"):
        agents.refuse_other(target, "claude")


def test_a_legacy_system_refuses_copilot(tmp_path):
    with pytest.raises(click.ClickException, match="built with Claude Code"):
        agents.refuse_other(_system(tmp_path), "copilot")


def test_record_writes_the_agent(tmp_path):
    target = _system(tmp_path)
    agents.record(target, "copilot")
    doc = yaml.safe_load((target / "system.yaml").read_text(encoding="utf-8"))
    assert doc["system"]["agent"] == "copilot"
    assert doc["system"]["slug"] == "churn"


def test_check_refuses_an_unknown_agent():
    assert agents.check("copilot") == "copilot"
    with pytest.raises(click.BadParameter):
        agents.check("codex")


def test_argv():
    assert agents.argv("claude", "/hops-build churn") == ["claude", "/hops-build churn"]
    assert agents.argv("copilot", "/hops-build churn") == [
        "copilot",
        "--allow-all",
        "--no-auto-update",
        "-i",
        "/hops-build churn",
    ]
    assert agents.argv("copilot", None) == [
        "copilot",
        "--allow-all",
        "--no-auto-update",
    ]


def test_copilot_trusts_only_directories_the_platform_made(tmp_path, monkeypatch):
    home = tmp_path / "home"
    (home / "factory-drafts" / "ml-batch").mkdir(parents=True)
    built = home / "churn"
    built.mkdir()
    cloned = home / "their-repo"
    cloned.mkdir()
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    factory_spec.trust(built)
    assert agents.trusted(home / "factory-drafts" / "ml-batch")
    assert agents.trusted(built)
    assert not agents.trusted(cloned)
    assert not agents.trusted(home)
    assert agents.env("copilot", built, "t")["COPILOT_ALLOW_ALL"] == "true"
    assert "COPILOT_ALLOW_ALL" not in agents.env("copilot", cloned, "t")
    assert "COPILOT_ALLOW_ALL" not in agents.env("claude", built, "t")
    assert agents.env("claude", built, "t") == {system_doc.TOKEN_ENV: "t"}


def test_a_missing_agent_takes_no_lease(tmp_path, monkeypatch):
    target = _system(tmp_path)
    monkeypatch.setattr(agents.shutil, "which", lambda _: None)
    with pytest.raises(click.ClickException, match="not installed"):
        agents.start(target, "copilot", "/hops-build churn", lease=True, here=True)
    assert system_doc.lease(target) is None


def test_a_failed_start_gives_the_new_lease_back(tmp_path, monkeypatch):
    target = _system(tmp_path)
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    cwd = os.getcwd()

    def fail(*_, **__):
        raise OSError("exec failed")

    # A leased start runs the agent as a child.
    monkeypatch.setattr(agents.subprocess, "run", fail)
    try:
        with pytest.raises(OSError):
            agents.start(target, "claude", "/hops-build churn", lease=True, here=True)
    finally:
        os.chdir(cwd)
    assert system_doc.lease(target) is None


def test_a_leased_start_here_gives_the_lease_back_when_the_agent_exits(
    tmp_path, monkeypatch, agents_started
):
    target = _system(tmp_path)
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    cwd = os.getcwd()
    try:
        with pytest.raises(SystemExit) as exited:
            agents.start(target, "claude", "/hops-build churn", lease=True, here=True)
    finally:
        os.chdir(cwd)
    assert exited.value.code == 0
    [(argv, env, held)] = agents_started
    assert argv == ["claude", "/hops-build churn"]
    assert env[system_doc.TOKEN_ENV] == held["token"]
    assert system_doc.lease(target) is None


def test_a_leased_start_runs_an_npm_script_by_its_path(tmp_path, monkeypatch):
    # npm installs Claude Code on Windows as claude.cmd.
    target = _system(tmp_path)
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.delenv("TMUX", raising=False)
    script = "C:/npm/claude.cmd"
    monkeypatch.setattr(agents.shutil, "which", lambda name: script)
    run = mock.Mock(return_value=subprocess.CompletedProcess([], 0))
    monkeypatch.setattr(agents.subprocess, "run", run)
    cwd = os.getcwd()
    try:
        with pytest.raises(SystemExit):
            agents.start(target, "claude", "/hops-build churn", lease=True, here=True)
    finally:
        os.chdir(cwd)
    assert run.call_args.args[0] == [script, "/hops-build churn"]


def test_start_hands_the_lease_to_a_new_window(tmp_path, monkeypatch):
    target = _system(tmp_path, "copilot")
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setenv("TMUX", "/tmp/tmux-1/default,1,0")
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    ran = []
    monkeypatch.setattr(agents.subprocess, "run", lambda args, **_: ran.append(args))
    agents.start(target, "copilot", "/hops-build churn", lease=True, here=False)
    held = system_doc.lease(target)
    assert held is not None
    assert ran[0][:6] == ["tmux", "new-window", "-n", "churn", "-c", str(target)]
    assert shlex.split(ran[0][6]) == [
        "env",
        f"{system_doc.TOKEN_ENV}={held['token']}",
        "/usr/bin/hops",
        "factory",
        "launch",
        "--dir",
        str(target),
        "--",
        "/hops-build churn",
    ]


def test_another_builders_lease_refuses_before_starting(tmp_path, monkeypatch):
    target = _system(tmp_path)
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    system_doc.acquire(target)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    with pytest.raises(system_doc.LeaseHeld):
        agents.start(target, "claude", "/hops-build churn", lease=True, here=True)


def test_trust_covers_a_layer_inside_a_built_repository(tmp_path, monkeypatch):
    home = tmp_path / "home"
    layer = home / "pipeline" / "customers-silver"
    layer.mkdir(parents=True)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    (home / ".hops").mkdir()
    (home / factory_spec.TRUSTED_DIRS).write_text("/\nrelative\n", encoding="utf-8")
    assert not agents.trusted(layer)
    factory_spec.trust(home / "pipeline")
    assert agents.trusted(layer)


def test_an_inherited_allow_all_does_not_trust_a_users_repository(
    tmp_path, monkeypatch, agents_started
):
    home = tmp_path / "home"
    cloned = home / "their-repo"
    cloned.mkdir(parents=True)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    monkeypatch.setenv("COPILOT_ALLOW_ALL", "true")
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    cwd = os.getcwd()
    try:
        # With no lease the agent replaces this process.
        with pytest.raises(SystemExit):
            agents.start(cloned, "copilot", "hi", lease=False, here=True)
    finally:
        os.chdir(cwd)
    [(_, env, _)] = agents_started
    assert "COPILOT_ALLOW_ALL" not in env


# The real check, taken at import: the CLI conftest replaces it in every test.
SIGNED_IN = agents.copilot_signed_in


def _no_login(tmp_path, monkeypatch, gh_status):
    for name in ("COPILOT_GITHUB_TOKEN", "GH_TOKEN", "GITHUB_TOKEN", "COPILOT_GH_HOST"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("GH_HOST", "acme.ghe.com")
    monkeypatch.setenv("COPILOT_HOME", str(tmp_path / ".copilot"))
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    asked = []

    def gh(args, **_):
        asked.append(args)
        return subprocess.CompletedProcess(args, gh_status)

    monkeypatch.setattr(agents.subprocess, "run", gh)
    return asked


def test_copilot_is_signed_in_by_gh_on_the_cluster_host(tmp_path, monkeypatch):
    asked = _no_login(tmp_path, monkeypatch, 0)
    assert SIGNED_IN()
    assert asked == [["gh", "auth", "token", "--hostname", "acme.ghe.com"]]
    _no_login(tmp_path, monkeypatch, 1)
    assert not SIGNED_IN()


def test_copilot_is_signed_in_by_a_token_or_its_own_login(tmp_path, monkeypatch):
    asked = _no_login(tmp_path, monkeypatch, 1)
    monkeypatch.setenv("GH_TOKEN", "t")
    assert SIGNED_IN()
    monkeypatch.delenv("GH_TOKEN")
    (tmp_path / ".copilot").mkdir()
    (tmp_path / ".copilot" / "config.json").write_text(
        '// managed\n{"loggedInUsers": [{"host": "https://acme.ghe.com", "login": "u"}]}',
        encoding="utf-8",
    )
    assert SIGNED_IN()
    assert asked == []


def test_a_copilot_with_no_login_is_not_started(tmp_path, monkeypatch):
    target = _system(tmp_path, "copilot")
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents, "copilot_signed_in", lambda: False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    with pytest.raises(click.ClickException, match="not signed in"):
        agents.start(target, "copilot", "/hops-build churn", lease=True, here=True)
    assert system_doc.lease(target) is None


def test_a_leased_start_needs_no_posix_only_signal(
    tmp_path, monkeypatch, agents_started
):
    # Windows has no SIGQUIT or SIGHUP.
    import signal

    monkeypatch.delattr(signal, "SIGQUIT", raising=False)
    monkeypatch.delattr(signal, "SIGHUP", raising=False)
    target = _system(tmp_path)
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.delenv("TMUX", raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    cwd = os.getcwd()
    try:
        with pytest.raises(SystemExit) as exited:
            agents.start(target, "claude", "/hops-build churn", lease=True, here=True)
    finally:
        os.chdir(cwd)
    assert exited.value.code == 0
    assert len(agents_started) == 1
    assert system_doc.lease(target) is None


@pytest.fixture
def terminal_session(monkeypatch):
    """A Terminal whose session has `left` minutes; records the hours each extension asked for."""
    from hopsworks.cli import session, terminal_api

    state = {"left": 30, "asked": [], "refuse": None}

    def extend(project_id, hours=None):
        state["asked"].append((project_id, hours))
        if state["refuse"]:
            raise state["refuse"]
        state["left"] += hours * 60
        return {"minutesUntilExpiration": state["left"]}

    monkeypatch.setenv("TERMINAL_SHARED_SECRET", "set")
    monkeypatch.setattr(session, "get_project", lambda ctx: mock.Mock(id=119))
    monkeypatch.setattr(
        terminal_api,
        "get_session",
        lambda project_id: (
            None if state["left"] is None else {"minutesUntilExpiration": state["left"]}
        ),
    )
    monkeypatch.setattr(terminal_api, "extend_session", extend)
    return state


def _keep(capsys):
    with click.Context(click.Command("run")):
        agents.keep_terminal()
    return capsys.readouterr()


def test_a_build_extends_a_terminal_session_about_to_end(terminal_session, capsys):
    said = _keep(capsys)

    # 30 minutes left of the four hours a build gets: four more hours, rounded up.
    assert terminal_session["asked"] == [(119, 4)]
    assert "had 30 minutes left; extended to 270" in said.out


def test_a_session_with_time_enough_is_left_alone(terminal_session, capsys):
    terminal_session["left"] = agents.BUILD_HOURS * 60

    assert _keep(capsys).out == ""
    assert terminal_session["asked"] == []


def test_a_build_outside_a_terminal_extends_nothing(
    terminal_session, monkeypatch, capsys
):
    monkeypatch.delenv("TERMINAL_SHARED_SECRET")

    assert _keep(capsys).out == ""
    assert terminal_session["asked"] == []


def test_a_terminal_with_no_session_is_left_alone(terminal_session, capsys):
    terminal_session["left"] = None

    assert _keep(capsys).out == ""
    assert terminal_session["asked"] == []


def test_a_refused_extension_does_not_stop_the_build(terminal_session, capsys):
    terminal_session["refuse"] = RuntimeError("hours above the cluster's limit")

    said = _keep(capsys)

    assert "hours above the cluster's limit" in said.err
    assert "`hops session extend`" in said.err


def test_a_leased_start_keeps_the_terminal(tmp_path, monkeypatch, agents_started):
    target = _system(tmp_path)
    kept = []
    monkeypatch.setattr(agents, "keep_terminal", lambda: kept.append(True))
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")

    with pytest.raises(SystemExit):
        agents.start(target, "claude", "/hops-build churn", lease=True, here=True)
    with pytest.raises(SystemExit):
        agents.start(target, "claude", "hi", lease=False, here=True)

    # Only a build, which holds the system's lease, is worth a longer session.
    assert kept == [True]
