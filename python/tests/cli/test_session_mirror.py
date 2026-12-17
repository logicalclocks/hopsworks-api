"""``hops session mirror``: the frame pump, the tty driver, the reconnect loop and the command.

The WebSocket is a fake with the websockets client surface the mirror uses (``send`` and async iteration).
The tty is a real pseudo-terminal, so raw mode and its restore run for real.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from types import SimpleNamespace
from unittest import mock

import click
import pytest
import websockets.asyncio.client
from click.testing import CliRunner
from hopsworks.cli.commands import session
from hopsworks.cli.main import cli
from hopsworks.project import Project
from hopsworks_common import client
from websockets.exceptions import ConnectionClosed


try:
    import termios
except ImportError:  # Windows has no POSIX terminals.
    termios = None


class _Socket:
    """A server end that yields ``frames``, then stays open, ends, or drops."""

    def __init__(self, frames=(), *, then="end", on_open=None, on_send=None):
        self.frames = list(frames)
        self.then = then
        self.on_open = on_open
        self.on_send = on_send
        self.sent: list[dict] = []

    async def send(self, text: str) -> None:
        frame = json.loads(text)
        self.sent.append(frame)
        if self.on_send:
            self.on_send(frame)

    def __aiter__(self):
        return self._frames()

    async def _frames(self):
        if self.on_open:
            self.on_open()
        for frame in self.frames:
            yield frame
        if self.then == "hold":
            await asyncio.Event().wait()
        elif self.then == "drop":
            raise ConnectionClosed(None, None)


# region pump


def test_pump_renders_output_and_stops_at_the_shells_exit(monkeypatch, capsysbinary):
    # This is the shutil module pytest's own reporter asks, by keyword, while the test runs.
    monkeypatch.setattr(
        session.shutil, "get_terminal_size", lambda fallback=None: (80, 24)
    )
    ws = _Socket(
        [
            "plain bytes ",
            json.dumps({"type": "output", "data": "\x1b[1mbold\x1b[0m"}).encode(),
            json.dumps({"type": "size", "cols": 200, "rows": 24}),
            json.dumps({"type": "clients", "count": 2}),
            json.dumps({"type": "exit"}),
            json.dumps({"type": "output", "data": "after exit"}),
        ]
    )
    asyncio.run(session._pump(ws, [False]))
    captured = capsysbinary.readouterr()
    assert captured.out == b"plain bytes \x1b[1mbold\x1b[0m"
    assert b"session is 200x24" in captured.err


# endregion

# region drive


@pytest.fixture
def pty_stdin(monkeypatch):
    """Make stdin a real tty; yield (master fd, slave fd)."""
    if termios is None:
        pytest.skip("Windows has no pseudo-terminal.")
    master, slave = os.openpty()
    stdin = open(slave, closefd=False)  # noqa: SIM115 - closed below
    monkeypatch.setattr(sys, "stdin", stdin)
    monkeypatch.setattr(
        session.shutil, "get_terminal_size", lambda fallback=None: (100, 30)
    )
    yield master, slave
    stdin.close()
    os.close(master)
    os.close(slave)


@pytest.fixture
def keystrokes(monkeypatch, pty_stdin):
    """Script what reading the tty returns; a None entry is a failed read."""
    master, slave = pty_stdin
    script: list[bytes | None] = []
    real_read = os.read

    def read(fd, n):
        if fd != slave:
            return real_read(fd, n)
        if not script:
            raise OSError("nothing scripted yet")
        chunk = script.pop(0)
        if chunk is None:
            raise OSError("EIO")
        return chunk

    monkeypatch.setattr(session.os, "read", read)
    # Readiness comes from a real byte on the tty, written once raw mode is on.
    return script, lambda: os.write(master, b"!")


def _settings(fd: int) -> list:
    """The terminal settings of `fd`, without the state flag PENDIN.

    macOS sets PENDIN itself when canonical mode comes back with input pending, as the readiness byte is.
    """
    settings = termios.tcgetattr(fd)
    settings[3] &= ~termios.PENDIN
    return settings


def test_drive_read_write_forwards_keystrokes_and_detaches_on_ctrl_bracket(
    pty_stdin, keystrokes
):
    _, slave = pty_stdin
    before = _settings(slave)
    script, make_readable = keystrokes
    script.append(b"ls")

    def on_send(frame):
        if frame.get("type") == "input":
            script.append(b"\x1d")

    ws = _Socket(then="hold", on_open=make_readable, on_send=on_send)
    with pytest.raises(session._Detach):
        asyncio.run(session._drive(ws, "rw"))
    assert ws.sent == [
        {"cols": 100, "rows": 30, "mode": "rw"},
        {"type": "resize", "cols": 100, "rows": 30},
        {"type": "input", "data": "ls"},
    ]
    assert _settings(slave) == before


def test_drive_read_only_discards_keystrokes_but_still_detaches(pty_stdin, keystrokes):
    _, slave = pty_stdin
    before = _settings(slave)
    script, make_readable = keystrokes
    # A failed read and a plain keystroke change nothing; end of input detaches.
    script.extend([None, b"x", b""])
    ws = _Socket(then="hold", on_open=make_readable)
    with pytest.raises(session._Detach):
        asyncio.run(session._drive(ws, "ro"))
    assert ws.sent == [{"cols": 100, "rows": 30, "mode": "ro"}]
    assert _settings(slave) == before


@pytest.fixture
def pipe_stdin(monkeypatch):
    """Make stdin a pipe: a file descriptor that is not a tty."""
    read_end, write_end = os.pipe()
    stdin = open(read_end, closefd=False)  # noqa: SIM115 - closed below
    monkeypatch.setattr(sys, "stdin", stdin)
    yield
    stdin.close()
    os.close(read_end)
    os.close(write_end)


def test_drive_without_a_tty_only_streams_until_the_socket_ends(
    pipe_stdin, capsysbinary
):
    ws = _Socket([json.dumps({"type": "output", "data": "hi"})])
    asyncio.run(session._drive(ws, "rw"))
    assert [frame.get("mode") for frame in ws.sent] == ["rw"]
    assert capsysbinary.readouterr().out == b"hi"


def test_drive_passes_a_dropped_connection_to_the_caller(pipe_stdin):
    with pytest.raises(ConnectionClosed):
        asyncio.run(session._drive(_Socket(then="drop"), "ro"))


# endregion

# region reconnect loop


class _Rest:
    _base_url = "https://hops:8182"
    _verify = True

    def __init__(self, running=True):
        self.running = running
        self.tokens = 0

    def _send_request(self, method, path_params, **kwargs):
        action = path_params[3]
        if action == "session":
            return {"running": self.running, "wsUrl": "/terminal/ws"}
        if action == "proxy-token":
            self.tokens += 1
            return {"token": f"tok{self.tokens}"}
        raise AssertionError(f"unexpected terminal request {path_params}")


@pytest.fixture
def connections(monkeypatch, pipe_stdin):
    """Serve each connect attempt from `outcomes`: a _Socket, or an error to raise.

    The namespace also holds the REST fake, each attempt's arguments and each backoff delay.
    """
    rest = _Rest()
    monkeypatch.setattr(client, "_get_instance", lambda: rest)
    attempts: list = []
    outcomes: list = []

    class _Connection:
        def __init__(self, url, **kwargs):
            attempts.append((url, kwargs))
            self.outcome = outcomes.pop(0)

        async def __aenter__(self):
            if isinstance(self.outcome, Exception):
                raise self.outcome
            return self.outcome

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(websockets.asyncio.client, "connect", _Connection)
    delays: list = []

    async def no_wait(seconds):
        delays.append(seconds)

    monkeypatch.setattr(session.asyncio, "sleep", no_wait)
    return SimpleNamespace(
        rest=rest, outcomes=outcomes, attempts=attempts, delays=delays
    )


def test_mirror_session_connects_with_a_fresh_proxy_token_cookie(connections):
    connections.outcomes.append(_Socket())
    asyncio.run(session._mirror_session(7, write=False))
    ((url, kwargs),) = connections.attempts
    assert url == "wss://hops:8182/terminal/ws"
    assert kwargs["additional_headers"] == {"Cookie": "__Host-proxy_session=tok1"}
    assert kwargs["ssl"] is not None


def test_mirror_session_needs_a_running_terminal(connections):
    connections.rest.running = False
    with pytest.raises(click.ClickException, match="No running terminal session"):
        asyncio.run(session._mirror_session(7, write=False))
    assert connections.attempts == []


def test_mirror_session_gives_up_after_bounded_backoff(connections):
    tries = session._MIRROR_MAX_RETRIES + 1
    connections.outcomes.extend(OSError("refused") for _ in range(tries))
    with pytest.raises(click.ClickException, match="Mirror connection lost: refused"):
        asyncio.run(session._mirror_session(7, write=True))
    assert connections.delays == [2, 4, 8, 8, 8]
    assert connections.rest.tokens == tries


def test_a_connection_that_lived_resets_the_retry_budget(connections, monkeypatch):
    skipped = 0.0
    real_monotonic = session.time.monotonic
    monkeypatch.setattr(session.time, "monotonic", lambda: real_monotonic() + skipped)

    def age_the_connection():
        nonlocal skipped
        skipped += session._MIRROR_HEALTHY_SECONDS + 1

    refusals = [OSError("refused")] * session._MIRROR_MAX_RETRIES
    lived = _Socket(then="drop", on_open=age_the_connection)
    connections.outcomes.extend([*refusals, lived, _Socket()])
    asyncio.run(session._mirror_session(7, write=False))
    assert len(connections.attempts) == len(refusals) + 2
    assert connections.delays == [2, 4, 8, 8, 8, 2]


def test_mirror_session_explains_the_missing_websockets_extra(monkeypatch):
    monkeypatch.setitem(sys.modules, "websockets.asyncio.client", None)
    with pytest.raises(click.ClickException, match=r"hopsworks\[terminal\]"):
        asyncio.run(session._mirror_session(7, write=False))


# endregion

# region command


@pytest.fixture
def mirrored(authed_config, monkeypatch):
    """Record the mirror sessions the command starts; each raises what is queued."""
    project = mock.Mock(spec=Project)
    project.id = 7
    project.name = "demo"
    monkeypatch.setattr(session.conn, "get_project", lambda ctx: project)
    calls: list = []
    endings: list = []

    async def mirror_session(project_id, write):
        calls.append((project_id, write))
        if endings:
            raise endings.pop(0)

    monkeypatch.setattr(session, "_mirror_session", mirror_session)
    return calls, endings


def test_mirror_refuses_json_before_logging_in(monkeypatch, authed_config):
    def no_login(ctx):
        raise AssertionError("logged in")

    monkeypatch.setattr(session.conn, "get_project", no_login)
    result = CliRunner().invoke(cli, ["--json", "session", "mirror"])
    assert result.exit_code == 1
    assert "--json is not supported" in result.output


def test_mirror_without_a_tty_attaches_read_only_even_with_write(mirrored):
    calls, _ = mirrored
    result = CliRunner().invoke(cli, ["session", "mirror", "--write"])
    assert result.exit_code == 0, result.output
    assert calls == [(7, False)]
    assert "--write falls back to read-only" in result.output
    assert "Mirroring demo terminal (read-only (no tty)). Detach with Ctrl-C." in (
        result.output
    )


@pytest.mark.parametrize("ending", [None, session._Detach(), KeyboardInterrupt()])
def test_mirror_reports_the_detach_however_the_session_ended(mirrored, ending):
    calls, endings = mirrored
    if ending is not None:
        endings.append(ending)
    result = CliRunner().invoke(cli, ["session", "mirror"])
    assert result.exit_code == 0, result.output
    assert calls == [(7, False)]
    assert "Mirroring demo terminal (read-only)." in result.output
    assert "Detached from demo terminal." in result.output


# endregion
