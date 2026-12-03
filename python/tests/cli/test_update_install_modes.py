"""`hops update`: each way the package can be installed, and the command it suggests."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from click.testing import CliRunner
from hopsworks.cli.commands import update
from hopsworks.cli.main import cli


@pytest.fixture
def in_venv(tmp_path, monkeypatch):
    prefix = tmp_path / "venv"
    prefix.mkdir()
    monkeypatch.setattr(sys, "prefix", str(prefix))
    monkeypatch.setattr(sys, "base_prefix", "/usr")
    monkeypatch.delenv("CONDA_PREFIX", raising=False)
    monkeypatch.setattr(update, "_is_editable", lambda: False)
    return prefix


def test_without_a_venv_a_user_install_is_suggested(monkeypatch):
    monkeypatch.setattr(sys, "prefix", "/usr")
    monkeypatch.setattr(sys, "base_prefix", "/usr")
    result = CliRunner().invoke(cli, ["update"])
    assert result.exit_code == 0, result.output
    assert "system Python (no venv active)" in result.output
    assert "pip install --user --upgrade hopsworks" in result.output


def test_a_conda_env_is_upgraded_with_pip(in_venv, monkeypatch):
    monkeypatch.setenv("CONDA_PREFIX", str(in_venv))
    assert update._describe_install() == (
        "conda env",
        "pip install --upgrade hopsworks",
    )


def test_an_editable_install_is_upgraded_from_git(in_venv, monkeypatch):
    monkeypatch.setattr(update, "_is_editable", lambda: True)
    mode, command = update._describe_install()
    assert mode == "editable install (git checkout)"
    assert command.startswith("git pull")


def test_a_venv_that_cannot_be_resolved_is_named_as_given(in_venv, monkeypatch):
    def unresolvable(self, strict=False):
        raise OSError("loop")

    monkeypatch.setattr(Path, "resolve", unresolvable)
    assert update._describe_install() == (
        f"virtualenv ({in_venv})",
        "pip install --upgrade hopsworks",
    )


class _Dist:
    def __init__(self, direct_url):
        self.direct_url = direct_url

    def read_text(self, name):
        return self.direct_url


@pytest.mark.parametrize(
    ("direct_url", "editable"),
    [
        ('{"dir_info": {"editable": true}}', True),
        ('{"dir_info":{"editable":true}}', True),
        ('{"url": "https://pypi.org"}', False),
        (None, False),
    ],
)
def test_editable_is_read_from_the_direct_url(monkeypatch, direct_url, editable):
    import importlib.metadata

    monkeypatch.setattr(
        importlib.metadata, "distribution", lambda name: _Dist(direct_url)
    )
    assert update._is_editable() is editable


def test_a_package_without_metadata_is_not_editable(monkeypatch):
    import importlib.metadata

    def missing(name):
        raise importlib.metadata.PackageNotFoundError(name)

    monkeypatch.setattr(importlib.metadata, "distribution", missing)
    assert update._is_editable() is False


def test_an_unknown_version_is_reported_as_unknown(in_venv, monkeypatch):
    monkeypatch.setitem(sys.modules, "hopsworks_common.version", None)
    result = CliRunner().invoke(cli, ["--json", "update"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["version"] == "unknown"
