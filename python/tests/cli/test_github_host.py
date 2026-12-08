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
