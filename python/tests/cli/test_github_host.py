"""Tests for the cluster's GitHub host and the token saved for it."""

from __future__ import annotations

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


def test_saved_credential_takes_only_the_github_credential_of_the_host(mocker):
    send = mocker.patch("hopsworks_common.client._get_instance")
    send.return_value._send_request.return_value = {
        "items": [
            {
                "gitProvider": "GitLab",
                "host": "github.com",
                "username": "x",
                "token": "no",
            },
            {
                "gitProvider": "GitHub",
                "host": "octo.ghe.com",
                "username": "t",
                "token": "tenant",
            },
            {"gitProvider": "GitHub", "username": "me", "token": "public"},
            {
                "gitProvider": "GitHub",
                "host": "half.ghe.com",
                "username": "me",
                "token": "",
            },
        ]
    }
    assert github_host.saved_credential("github.com") == ("me", "public")
    assert github_host.saved_credential("OCTO.ghe.com") == ("t", "tenant")
    assert github_host.saved_credential("half.ghe.com") is None
    assert github_host.saved_credential("other.ghe.com") is None
    send.return_value._send_request.return_value = None
    assert github_host.saved_credential("github.com") is None


def test_remember_records_the_credential_for_git(tmp_path, monkeypatch):
    calls = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        return github_host.subprocess.CompletedProcess(cmd, 1, b"", b"")

    monkeypatch.setattr(github_host.subprocess, "run", run)
    credentials = tmp_path / ".git-credentials"
    credentials.write_text("https://me:lab@gitlab.com", encoding="utf-8")
    github_host.remember("GitHub.com", "me@corp", "to/ken", credentials)
    assert credentials.read_text(encoding="utf-8") == (
        "https://me:lab@gitlab.com\nhttps://me%40corp:to%2Fken@github.com\n"
    )
    assert credentials.stat().st_mode & 0o777 == 0o600
    assert github_host.credential_for("github.com", credentials) == "to/ken"
    # git had no credential helper, so the store becomes it.
    assert calls[-1] == ["git", "config", "--global", "credential.helper", "store"]


def test_remember_leaves_a_credential_helper_the_user_chose(tmp_path, monkeypatch):
    calls = []

    def run(cmd, **kwargs):
        calls.append(cmd)
        return github_host.subprocess.CompletedProcess(cmd, 0, b"osxkeychain\n", b"")

    monkeypatch.setattr(github_host.subprocess, "run", run)
    github_host.remember("github.com", "me", "token", tmp_path / "new")
    assert len(calls) == 1
    assert github_host.credential_for("github.com", tmp_path / "new") == "token"
