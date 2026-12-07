"""Tests for the agent a factory system is built with and how it is started."""

from __future__ import annotations

import os
import subprocess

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
        "-i",
        "/hops-build churn",
    ]
    assert agents.argv("copilot", None) == ["copilot", "--allow-all"]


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

    def fail(*_):
        raise OSError("exec failed")

    monkeypatch.setattr(agents.os, "execvpe", fail)
    try:
        with pytest.raises(OSError):
            agents.start(target, "claude", "/hops-build churn", lease=True, here=True)
    finally:
        os.chdir(cwd)
    assert system_doc.lease(target) is None


def test_start_runs_the_agent_with_the_lease(tmp_path, monkeypatch):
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
    line = ran[0][6]
    assert f"{system_doc.TOKEN_ENV}={held['token']}" in line
    assert "copilot --allow-all -i '/hops-build churn'" in line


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
    tmp_path, monkeypatch
):
    home = tmp_path / "home"
    cloned = home / "their-repo"
    cloned.mkdir(parents=True)
    monkeypatch.setenv("HOPSFS_USER_HOME_DIR", str(home))
    monkeypatch.setenv("COPILOT_ALLOW_ALL", "true")
    monkeypatch.delenv(system_doc.TOKEN_ENV, raising=False)
    monkeypatch.setattr(agents.shutil, "which", lambda name: f"/usr/bin/{name}")
    ran = []
    monkeypatch.setattr(agents.os, "execvpe", lambda name, argv, env: ran.append(env))
    cwd = os.getcwd()
    try:
        agents.start(cloned, "copilot", "hi", lease=False, here=True)
    finally:
        os.chdir(cwd)
    assert "COPILOT_ALLOW_ALL" not in ran[0]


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
