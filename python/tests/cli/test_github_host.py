"""Tests for the cluster's GitHub host and the token saved for it."""

from __future__ import annotations

import subprocess

import pytest
from hopsworks.cli import github_host


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, "github.com"),
        ("", "github.com"),
        ("Octo.GHE.com", "octo.ghe.com"),
        ("octo.ghe.com/api", "github.com"),
        ("https://octo.ghe.com", "github.com"),
        ("localhost", "github.com"),
    ],
)
def test_host(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("GH_HOST", raising=False)
    else:
        monkeypatch.setenv("GH_HOST", value)
    assert github_host.host() == expected


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("github.com", True),
        ("GitHub.com", True),
        ("octo.ghe.com", True),
        ("corp.example", True),
        ("github.com.evil.io", False),
        ("evilghe.com", False),
        ("ghe.com", False),
        ("gitlab.com", False),
    ],
)
def test_is_github(monkeypatch, name, expected):
    monkeypatch.setenv("GH_HOST", "corp.example")
    assert github_host.is_github(name) is expected


def test_api_base():
    assert github_host.api_base("github.com") == "https://api.github.com"
    assert github_host.api_base("octo.ghe.com") == "https://api.octo.ghe.com"
    assert github_host.api_base("git.corp.example") == "https://git.corp.example/api/v3"


def test_credential_for_takes_only_the_exact_host(tmp_path):
    credentials = tmp_path / ".git-credentials"
    credentials.write_text(
        "https://me:public-token@github.com\n"
        "https://me:tenant%2Ftoken@octo.ghe.com\n"
        "https://me:lookalike@octo.ghe.com.evil.io\n"
        "http://me:plain@corp.example\n",
        encoding="utf-8",
    )
    assert github_host.credential_for("github.com", credentials) == "public-token"
    assert github_host.credential_for("OCTO.ghe.com", credentials) == "tenant/token"
    assert github_host.credential_for("corp.example", credentials) is None
    assert github_host.credential_for("other.ghe.com", credentials) is None
    assert github_host.credential_for("github.com", tmp_path / "missing") is None


def test_account_credential_reads_the_mount_for_the_exact_host(tmp_path):
    assert github_host.account_credential("github.com", tmp_path) == (False, None)
    (tmp_path / "github").write_text(
        "https://me%40corp:to%2Fken@github.com https://t:tenant@octo.ghe.com",
        encoding="utf-8",
    )
    assert github_host.account_credential("GitHub.com", tmp_path) == (
        True,
        ("me@corp", "to/ken"),
    )
    assert github_host.account_credential("octo.ghe.com", tmp_path) == (
        True,
        ("t", "tenant"),
    )
    # Mounted, and the account has none for the host: not the same as no mount.
    assert github_host.account_credential("other.ghe.com", tmp_path) == (True, None)
    (tmp_path / "github").write_text("", encoding="utf-8")
    assert github_host.account_credential("github.com", tmp_path) == (True, None)


def _no_global_helper(monkeypatch, tmp_path):
    """Git with an empty global config of its own, so a test never touches the developer's."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    (tmp_path / "gitconfig").write_text("", encoding="utf-8")


def _helper(tmp_path):
    return subprocess.run(
        ["git", "config", "--global", "--get", "credential.helper"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()


def test_sync_replaces_the_credential_of_the_host_and_keeps_the_others(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    credentials = tmp_path / ".git-credentials"
    credentials.write_text(
        "https://old:old-token@github.com\nhttps://me:lab@gitlab.com\n",
        encoding="utf-8",
    )
    github_host.sync("github.com", ("me@corp", "to/ken"), credentials)
    text = credentials.read_text(encoding="utf-8")
    # The previous user of the host is gone: git would have pushed as it.
    assert "old-token" not in text
    assert "https://me:lab@gitlab.com" in text
    assert github_host.credential_for("github.com", credentials) == "to/ken"
    assert credentials.stat().st_mode & 0o777 == 0o600
    # git had no credential helper, so the store becomes it.
    assert _helper(tmp_path) == "store"


def test_sync_removes_a_credential_the_account_no_longer_holds(tmp_path, monkeypatch):
    _no_global_helper(monkeypatch, tmp_path)
    credentials = tmp_path / ".git-credentials"
    credentials.write_text(
        "https://old:old-token@github.com\nhttps://me:lab@gitlab.com\n",
        encoding="utf-8",
    )
    github_host.sync("github.com", None, credentials)
    assert github_host.credential_for("github.com", credentials) is None
    assert github_host.credential_for("gitlab.com", credentials) == "lab"
    assert _helper(tmp_path) == ""


def test_sync_writes_nothing_when_in_step_and_keeps_a_chosen_helper(
    tmp_path, monkeypatch
):
    _no_global_helper(monkeypatch, tmp_path)
    subprocess.run(
        ["git", "config", "--global", "credential.helper", "cache"], check=True
    )
    credentials = tmp_path / ".git-credentials"
    credentials.write_text("https://me:token@github.com\n", encoding="utf-8")
    before = credentials.stat().st_mtime_ns
    github_host.sync("github.com", ("me", "token"), credentials)
    assert credentials.stat().st_mtime_ns == before
    github_host.sync("github.com", ("me", "next"), credentials)
    assert github_host.credential_for("github.com", credentials) == "next"
    assert _helper(tmp_path) == "cache"


def test_sync_keeps_every_entry_when_hosts_are_saved_at_once(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    _no_global_helper(monkeypatch, tmp_path)
    credentials = tmp_path / ".git-credentials"
    hosts = [f"t{i}.ghe.com" for i in range(8)]
    with ThreadPoolExecutor(len(hosts)) as pool:
        list(pool.map(lambda h: github_host.sync(h, ("me", h), credentials), hosts))
    for h in hosts:
        assert github_host.credential_for(h, credentials) == h
