"""Edge cases of the ``hops session`` helpers that the command tests do not reach."""

from __future__ import annotations

import importlib.util
import ssl
import subprocess
import sys
from pathlib import Path
from unittest import mock

import certifi
import click
import pytest
import requests
from hopsworks.cli.commands import session
from hopsworks_common import client
from hopsworks_common.client.exceptions import RestAPIError
from hopsworks_common.core.dataset_api import DatasetApi


def _rest_error(status: int) -> RestAPIError:
    response = requests.Response()
    response.status_code = status
    response.reason = "err"
    response._content = b""
    return RestAPIError("https://hops:8182/x", response)


def _serving(text: str | None = None, error: Exception | None = None):
    """A DatasetApi whose download writes ``text`` or raises ``error``."""
    api = mock.create_autospec(DatasetApi, instance=True)

    def download(path, local_path=None, overwrite=False, **kwargs):
        if error is not None:
            raise error
        Path(local_path).write_text(text)

    api.download.side_effect = download
    return api


class _Rest:
    def __init__(self, base_url="https://hops:8182", verify=True):
        self._base_url = base_url
        self._verify = verify


def test_the_module_imports_on_a_platform_without_termios(monkeypatch):
    monkeypatch.setitem(sys.modules, "termios", None)
    spec = importlib.util.spec_from_file_location(
        "_session_without_termios", session.__file__
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert module.termios is None
    assert module.tty is None


def test_resolving_a_session_in_a_directory_without_transcripts_fails(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(session, "_CLAUDE_PROJECTS", tmp_path)
    (tmp_path / "-p").mkdir()
    (tmp_path / "-p" / "notes.txt").write_text("x")
    with pytest.raises(click.ClickException, match="No .jsonl sessions"):
        session._resolve_local_session("-p", None)


def test_local_away_skips_an_unreadable_marker(tmp_path, monkeypatch):
    monkeypatch.setattr(session, "_CLAUDE_PROJECTS", tmp_path)
    (tmp_path / "-p").mkdir()
    (tmp_path / "-p" / "bad.away.json").write_text("{not json")
    (tmp_path / "-p" / "good.away.json").write_text("{}")
    assert session._local_away("-p") == {"good": "?"}


@pytest.mark.parametrize(
    "failure", [OSError("exec format error"), subprocess.TimeoutExpired("lsof", 5)]
)
def test_held_open_is_unknown_when_lsof_cannot_run(monkeypatch, failure):
    monkeypatch.setattr(session.shutil, "which", lambda name: "/usr/bin/lsof")

    def run(*args, **kwargs):
        raise failure

    monkeypatch.setattr(session.subprocess, "run", run)
    assert session._held_open(Path("/tmp/x.jsonl")) is None


def test_a_sidecar_that_is_not_an_object_reads_as_absent_or_fails_strictly():
    api = _serving("[1, 2]")
    assert session._read_remote_json(api, "d/s.landed.json") is None
    with pytest.raises(click.ClickException, match="Expected a JSON object"):
        session._read_remote_json(api, "d/s.landed.json", strict=True)


@pytest.mark.parametrize("error", [_rest_error(500), RuntimeError("disk full")])
def test_staged_lines_ahead_refuses_to_guess_on_a_failed_read(error):
    with pytest.raises(click.ClickException, match="Could not read the staged session"):
        session._staged_lines_ahead(_serving(error=error), "d", "s", ["a"])


@pytest.mark.parametrize(
    ("staged", "local", "ahead"),
    [
        ("a\nb\n", ["a", "b", "c"], 0),
        ("a\nx\ny\n", ["a", "b"], 2),
    ],
)
def test_staged_lines_ahead_counts_the_lines_past_the_common_prefix(
    staged, local, ahead
):
    assert session._staged_lines_ahead(_serving(staged), "d", "s", local) == ahead


def test_staged_lines_ahead_is_zero_when_nothing_is_staged():
    assert (
        session._staged_lines_ahead(_serving(error=_rest_error(404)), "d", "s", []) == 0
    )


def test_open_browser_reports_failure_when_xdg_open_cannot_run(monkeypatch):
    monkeypatch.setattr(session.shutil, "which", lambda name: "/usr/bin/xdg-open")

    def run(*args, **kwargs):
        raise subprocess.TimeoutExpired("xdg-open", 10)

    monkeypatch.setattr(session.subprocess, "run", run)
    assert session._open_browser("https://h") is False


@pytest.mark.parametrize("accepted", [True, False])
def test_open_browser_falls_back_to_webbrowser_without_xdg_open(monkeypatch, accepted):
    monkeypatch.setattr(session.shutil, "which", lambda name: None)
    monkeypatch.setattr(session.webbrowser, "open", lambda url: accepted)
    assert session._open_browser("https://h") is accepted


def test_open_browser_survives_a_webbrowser_error(monkeypatch):
    monkeypatch.setattr(session.shutil, "which", lambda name: None)

    def open_(url):
        raise RuntimeError("no display")

    monkeypatch.setattr(session.webbrowser, "open", open_)
    assert session._open_browser("https://h") is False


@pytest.mark.parametrize(
    ("base", "url"),
    [
        ("https://hops:8182", "wss://hops:8182/t/ws"),
        ("http://localhost:8080", "ws://localhost:8080/t/ws"),
    ],
)
def test_ws_url_uses_the_rest_host_with_the_matching_scheme(monkeypatch, base, url):
    monkeypatch.setattr(client, "_get_instance", lambda: _Rest(base))
    assert session._ws_url("/t/ws") == url


def test_plain_ws_has_no_ssl_context():
    assert session._ws_ssl_context("ws://h/t") is None


def test_ws_ssl_context_skips_verification_like_no_verify(monkeypatch):
    monkeypatch.setattr(client, "_get_instance", lambda: _Rest(verify=False))
    ctx = session._ws_ssl_context("wss://h/t")
    assert ctx.verify_mode == ssl.CERT_NONE
    assert ctx.check_hostname is False


@pytest.mark.parametrize("verify", [True, certifi.where()])
def test_ws_ssl_context_verifies_with_the_system_or_the_given_ca_bundle(
    monkeypatch, verify
):
    monkeypatch.setattr(client, "_get_instance", lambda: _Rest(verify=verify))
    ctx = session._ws_ssl_context("wss://h/t")
    assert ctx.verify_mode == ssl.CERT_REQUIRED
    assert ctx.check_hostname is True


def test_ws_ssl_context_fails_on_a_missing_ca_bundle(monkeypatch, tmp_path):
    monkeypatch.setattr(
        client, "_get_instance", lambda: _Rest(verify=str(tmp_path / "none.pem"))
    )
    with pytest.raises(FileNotFoundError):
        session._ws_ssl_context("wss://h/t")


def test_size_warning_is_printed_once_and_only_for_a_larger_session(
    monkeypatch, capsys
):
    monkeypatch.setattr(session.shutil, "get_terminal_size", lambda fallback: (80, 24))
    warned = [False]
    session._maybe_warn_size({"cols": 80, "rows": 24}, warned)
    assert capsys.readouterr().err == ""
    session._maybe_warn_size({"cols": 120, "rows": 24}, warned)
    session._maybe_warn_size({"cols": 200, "rows": 50}, warned)
    err = capsys.readouterr().err
    assert err.count("[mirror]") == 1
    assert "session is 120x24, your terminal is 80x24" in err


def test_an_empty_git_context_is_left_out_of_the_manifest():
    assert "git" not in session._build_manifest("s", "-p", "push", None, git={})
