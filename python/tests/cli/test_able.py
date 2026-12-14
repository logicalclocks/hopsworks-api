"""Tests for ``hops able`` against real local HTTP servers standing in for Hopsworks and Hopsable."""

from __future__ import annotations

import base64
import hashlib
import http.server
import json
import os
import socket
import stat
import threading
import urllib.error
import urllib.parse
import urllib.request
import uuid
import webbrowser

import pytest
from click.testing import CliRunner
from hopsworks.cli import config
from hopsworks.cli.commands import able
from hopsworks.cli.main import cli


@pytest.fixture(autouse=True)
def _hermetic_home(tmp_home):
    """Every test keeps its config and token files in its own home, never the real one."""
    return tmp_home


VARIABLE = "/hopsworks-api/api/variables/hopsable_url"
HOPSWORKS_KEY = "test-hopsworks-key"


class Server:
    """A real HTTP server on 127.0.0.1 that records every request and answers through `route`."""

    def __init__(self, route):
        self.requests = []
        self.route = route
        server = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def _serve(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = self.rfile.read(length) if length else b""
                request = {
                    "method": self.command,
                    "path": self.path,
                    "headers": dict(self.headers),
                    "body": json.loads(body) if body else None,
                }
                server.requests.append(request)
                status, headers, payload = server.route(request)
                data = json.dumps(payload).encode() if payload is not None else b""
                self.send_response(status)
                for name, value in headers.items():
                    self.send_header(name, value)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = _serve  # noqa: N815

            def log_message(self, *args):
                return

        self.httpd = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.origin = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()


class Hopsworks(Server):
    def __init__(self):
        self.status, self.value = 404, None
        super().__init__(self._route)

    def _route(self, request):
        if request["path"] == VARIABLE and self.status == 200:
            return 200, {}, {"successMessage": self.value}
        return self.status, {}, {"errorMsg": "no"}


class Hopsable(Server):
    """Hopsable's CLI routes, with `token` the one token it accepts."""

    def __init__(self, token="tok-A"):
        self.token = token
        self.challenges = {}
        self.iss = None
        super().__init__(self._route)

    def calls(self, path):
        return [r for r in self.requests if r["path"].split("?")[0] == path]

    def _authorized(self, request):
        given = request["headers"].get("Authorization")
        return given in (f"Bearer {self.token}", f"ApiKey {HOPSWORKS_KEY}")

    def _route(self, request):
        path = request["path"].split("?")[0]
        if path == "/cli":
            query = urllib.parse.parse_qs(urllib.parse.urlsplit(request["path"]).query)
            code = f"code-{len(self.challenges)}"
            self.challenges[code] = query["challenge"][0]
            callback = "http://127.0.0.1:{}/callback?{}".format(
                int(query["redirect_port"][0]),
                urllib.parse.urlencode(
                    {
                        "code": code,
                        "state": query["state"][0],
                        "iss": self.iss or self.origin,
                    }
                ),
            )
            return 302, {"Location": callback}, None
        if path == "/api/cli/v1/token":
            body = request["body"]
            digest = hashlib.sha256(body["verifier"].encode()).digest()
            challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
            if self.challenges.pop(body["code"], None) != challenge:
                return 400, {}, {"error": "This login code is not valid."}
            return 200, {}, {"token": self.token, "expires_at": "2027-03-14T00:00:00Z"}
        if not self._authorized(request):
            return 401, {}, {"error": "Run hops able login."}
        if path == "/api/cli/v1/systems":
            return (
                200,
                {},
                {
                    "systems": [
                        {
                            "id": "sys-1",
                            "name": "churn",
                            "project_id": 7,
                            "project_name": "demo",
                            "status": "idle",
                            "updated_at": "2026-12-14T10:00:00Z",
                        }
                    ]
                },
            )
        if path.endswith("/fork"):
            return 201, {}, {"id": "sys-2"}
        if path == "/api/cli/v1/logout":
            return 200, {}, {}
        return 404, {}, {"error": "Not found."}


@pytest.fixture
def env(monkeypatch):
    for key in (
        "HOPSABLE_URL",
        "HOPSABLE_SANDBOX",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ):
        monkeypatch.delenv(key, raising=False)
    return monkeypatch


@pytest.fixture
def hopsworks(env):
    server = Hopsworks()
    env.setenv("HOPSWORKS_HOST", server.origin)
    env.setenv("HOPSWORKS_API_KEY", HOPSWORKS_KEY)
    yield server
    server.close()


@pytest.fixture
def hopsable():
    server = Hopsable()
    yield server
    server.close()


@pytest.fixture
def other():
    server = Hopsable(token="tok-B")
    yield server
    server.close()


@pytest.fixture
def browser(monkeypatch):
    """Stand in for the user's browser: `steps(url)` runs in a thread, as a real browser runs beside the CLI."""
    opened = []

    def run(steps):
        def open_url(url):
            opened.append(url)
            threading.Thread(target=steps, args=(url,), daemon=True).start()
            return True

        monkeypatch.setattr(webbrowser, "open", open_url)
        return opened

    return run


_NO_PROXY = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def get(url):
    """A browser GET that follows redirects; returns the final status and text."""
    try:
        with _NO_PROXY.open(url, timeout=10) as answer:
            return answer.status, answer.read().decode()
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode()


def callback(opened_url, pairs):
    """A GET to the login listener's callback with the query `pairs`, a list of (name, value)."""
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(opened_url).query)
    port = query["redirect_port"][0]
    return get(f"http://127.0.0.1:{port}/callback?{urllib.parse.urlencode(pairs)}")


def state_of(opened_url):
    return urllib.parse.parse_qs(urllib.parse.urlsplit(opened_url).query)["state"][0]


def hops(*args):
    return CliRunner().invoke(cli, list(args))


def tokens():
    path = config.CONFIG_PATH.with_name(".hops-able.json")
    return json.loads(path.read_text()) if path.exists() else {}


def store(origin, token):
    able._change_token(origin, {"token": token, "expires_at": "2027-01-01T00:00:00Z"})


# region Address


def test_variable_present_wins_over_env(hopsworks, hopsable, other, env):
    hopsworks.status, hopsworks.value = 200, hopsable.origin
    env.setenv("HOPSABLE_URL", other.origin)
    env.setenv("HOPSABLE_SANDBOX", "1")

    result = hops("able", "system", "list")

    assert result.exit_code == 0, result.output
    assert "churn" in result.output
    assert len(hopsable.calls("/api/cli/v1/systems")) == 1
    assert other.requests == []
    read = hopsworks.requests
    assert [r["path"] for r in read] == [VARIABLE]
    assert read[0]["headers"]["Authorization"] == f"ApiKey {HOPSWORKS_KEY}"


def test_variable_404_then_env(hopsworks, hopsable, env):
    env.setenv("HOPSABLE_URL", hopsable.origin)
    env.setenv("HOPSABLE_SANDBOX", "1")

    result = hops("able", "system", "list")

    assert result.exit_code == 0, result.output
    assert len(hopsworks.requests) == 1
    assert len(hopsable.calls("/api/cli/v1/systems")) == 1


def test_empty_variable_then_env(hopsworks, hopsable, env):
    hopsworks.status, hopsworks.value = 200, ""
    env.setenv("HOPSABLE_URL", hopsable.origin)
    env.setenv("HOPSABLE_SANDBOX", "1")

    result = hops("able", "system", "list")

    assert result.exit_code == 0, result.output
    assert len(hopsable.calls("/api/cli/v1/systems")) == 1


def test_neither_variable_nor_env(hopsworks):
    result = hops("able", "system", "list")

    assert result.exit_code == 1
    assert "This Hopsworks has no Hopsable." in result.output


def test_failed_variable_read_falls_back_to_env(hopsworks, hopsable, env):
    hopsworks.status = 500
    env.setenv("HOPSABLE_URL", hopsable.origin)
    env.setenv("HOPSABLE_SANDBOX", "1")

    result = hops("able", "system", "list")

    assert result.exit_code == 0, result.output
    assert len(hopsable.calls("/api/cli/v1/systems")) == 1


def test_failed_variable_read_without_env(hopsworks):
    hopsworks.status = 500

    result = hops("able", "system", "list")

    assert result.exit_code == 1
    assert f"Cannot read hopsable_url from {hopsworks.origin}." in result.output


def test_unreachable_hopsable(env):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env.setenv("HOPSABLE_URL", f"http://127.0.0.1:{port}")
    env.setenv("HOPSABLE_SANDBOX", "1")
    env.setenv("HOPSWORKS_API_KEY", HOPSWORKS_KEY)

    result = hops("able", "system", "list")

    assert result.exit_code == 1
    assert (
        f"Cannot reach Hopsable at http://127.0.0.1:{port} from here." in result.output
    )


@pytest.mark.parametrize(
    "value",
    [
        "http://hopsable.example.com",
        "https://user:secret@hopsable.example.com",
        "https://hopsable.example.com/?a=1",
        "https://hopsable.example.com/?",
        "https://hopsable.example.com/#x",
        "https://hopsable.example.com/app",
        "ftp://hopsable.example.com",
        "https://hopsable.example.com:notaport",
        "https://",
    ],
)
def test_refused_addresses(env, value):
    env.setenv("HOPSABLE_URL", value)

    result = hops("able", "system", "list")

    assert result.exit_code == 1
    assert "is not valid." in result.output
    assert "secret" not in result.output


@pytest.mark.parametrize(
    ("value", "origin"),
    [
        ("https://Example.COM:443/", "https://example.com"),
        ("https://example.com", "https://example.com"),
        ("https://example.com:8443/", "https://example.com:8443"),
        ("http://LOCALHOST:80", "http://localhost"),
        ("http://host.docker.internal:3000", "http://host.docker.internal:3000"),
        ("http://[::1]:3000/", "http://[::1]:3000"),
    ],
)
def test_origin_normalised(value, origin):
    assert able.origin_of(value) == origin


def test_redirect_from_hopsable_is_not_followed(hopsable, other, env):
    env.setenv("HOPSABLE_URL", hopsable.origin)
    env.setenv("HOPSABLE_SANDBOX", "1")
    env.setenv("HOPSWORKS_API_KEY", HOPSWORKS_KEY)
    original = hopsable.route

    def redirect_to_other(request):
        if request["path"] == "/api/cli/v1/systems":
            return 302, {"Location": other.origin + "/api/cli/v1/systems"}, None
        return original(request)

    hopsable.route = redirect_to_other

    result = hops("able", "system", "list")

    assert result.exit_code == 1
    assert "redirect (HTTP 302)" in result.output
    assert other.requests == []


# endregion

# region Credentials


def test_no_token_outside_a_sandbox_sends_nothing(hopsable, env):
    env.setenv("HOPSABLE_URL", hopsable.origin)
    env.setenv("HOPSWORKS_API_KEY", HOPSWORKS_KEY)

    for args in (("system", "list"), ("system", "fork", "sys-1")):
        result = hops("able", *args)
        assert result.exit_code == 1
        assert "Run hops able login." in result.output
    assert hopsable.requests == []


def test_sandbox_sends_the_api_key(hopsable, env):
    env.setenv("HOPSABLE_URL", hopsable.origin)
    env.setenv("HOPSABLE_SANDBOX", "1")
    env.setenv("HOPSWORKS_API_KEY", HOPSWORKS_KEY)

    result = hops("able", "system", "list")

    assert result.exit_code == 0, result.output
    sent = hopsable.calls("/api/cli/v1/systems")[0]["headers"]["Authorization"]
    assert sent == f"ApiKey {HOPSWORKS_KEY}"


def test_login_and_logout_refused_in_a_sandbox(hopsable, env, browser):
    env.setenv("HOPSABLE_URL", hopsable.origin)
    env.setenv("HOPSABLE_SANDBOX", "1")
    opened = browser(lambda url: None)

    for verb in ("login", "logout"):
        result = hops("able", verb)
        assert result.exit_code == 1
        assert "A sandbox needs no login." in result.output
    assert opened == []
    assert hopsable.requests == []


def test_token_of_one_origin_never_sent_to_another(hopsable, other, env):
    store(hopsable.origin, "tok-A")
    env.setenv("HOPSABLE_URL", other.origin)

    result = hops("able", "system", "list")

    assert result.exit_code == 1
    assert "Run hops able login." in result.output
    assert other.requests == []


def test_a_401_prints_the_error_and_keeps_the_token(hopsable, env):
    store(hopsable.origin, "revoked")
    env.setenv("HOPSABLE_URL", hopsable.origin)

    result = hops("able", "system", "list")

    assert result.exit_code == 1
    assert "Run hops able login." in result.output
    assert tokens()[hopsable.origin]["token"] == "revoked"


# endregion

# region Login


def test_login_happy_path(hopsable, other, env, browser):
    env.setenv("HOPSABLE_URL", hopsable.origin)
    finished = []
    opened = browser(lambda url: finished.append(get(url)))

    result = hops("able", "login")

    assert result.exit_code == 0, result.output
    assert f"Signed in to Hopsable at {hopsable.origin}." in result.output
    assert "open this link in a browser on this computer" in result.output
    assert opened[0] in result.output
    assert finished == [(200, "Hopsable answered. Return to the terminal.\n")]
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(opened[0]).query)
    assert opened[0].startswith(hopsable.origin + "/cli?")
    assert len(query["challenge"][0]) == 43
    assert len(query["state"][0]) == 43
    exchange = hopsable.calls("/api/cli/v1/token")
    assert len(exchange) == 1
    assert "Authorization" not in exchange[0]["headers"]
    assert len(exchange[0]["body"]["verifier"]) == 43
    path = config.CONFIG_PATH.with_name(".hops-able.json")
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    assert tokens() == {
        hopsable.origin: {"token": "tok-A", "expires_at": "2027-03-14T00:00:00Z"}
    }

    assert hops("able", "system", "list").exit_code == 0
    sent = hopsable.calls("/api/cli/v1/systems")[0]["headers"]["Authorization"]
    assert sent == "Bearer tok-A"
    env.setenv("HOPSABLE_URL", other.origin)
    assert hops("able", "system", "list").exit_code == 1
    assert other.requests == []


@pytest.mark.parametrize(
    "pairs",
    [
        [("code", "evil"), ("state", "{state}"), ("iss", "https://hopsable.com")],
        [("code", "evil"), ("state", "{state}")],
        [("code", "evil"), ("state", "{state}"), ("iss", "{iss}"), ("iss", "{iss}")],
        [("code", "evil"), ("code", "evil"), ("state", "{state}"), ("iss", "{iss}")],
        [("code", "evil"), ("state", "wrong"), ("iss", "{iss}")],
        [("state", "{state}"), ("iss", "{iss}")],
    ],
    ids=["other-iss", "no-iss", "iss-twice", "code-twice", "wrong-state", "no-code"],
)
def test_bad_callbacks_are_refused_and_the_listener_keeps_waiting(
    hopsable, env, browser, pairs
):
    env.setenv("HOPSABLE_URL", hopsable.origin)
    seen = {}

    def steps(url):
        filled = [
            (k, v.format(state=state_of(url), iss=hopsable.origin)) for k, v in pairs
        ]
        seen["bad"] = callback(url, filled)
        seen["exchanges_before"] = len(hopsable.calls("/api/cli/v1/token"))
        seen["good"] = get(url)

    browser(steps)

    result = hops("able", "login")

    assert result.exit_code == 0, result.output
    assert seen["bad"] == (
        400,
        "This login was not started here. Close this tab and do not copy its address anywhere.\n",
    )
    assert seen["exchanges_before"] == 0
    assert seen["good"][0] == 200
    exchanges = hopsable.calls("/api/cli/v1/token")
    assert len(exchanges) == 1
    assert exchanges[0]["body"]["code"] != "evil"


def test_callback_from_another_issuer_never_exchanges(hopsable, env, browser):
    """A Hopsable that redirects with its own iss: the CLI sends the code nowhere."""
    hopsable.iss = "https://hopsable.com"
    env.setenv("HOPSABLE_URL", hopsable.origin)
    seen = []
    browser(lambda url: seen.append(get(url)))
    env.setattr(able, "_LOGIN_SECONDS", 1)

    result = hops("able", "login")

    assert result.exit_code == 1
    assert "No login arrived in 5 minutes." in result.output
    assert seen == [
        (
            400,
            "This login was not started here. Close this tab and do not copy its address anywhere.\n",
        )
    ]
    assert hopsable.calls("/api/cli/v1/token") == []
    assert tokens() == {}


def test_failed_exchange_prints_the_error(hopsable, env, browser):
    env.setenv("HOPSABLE_URL", hopsable.origin)

    original = hopsable.route

    def wrong_challenge(request):
        answer = original(request)
        if request["path"].startswith("/cli"):
            hopsable.challenges = dict.fromkeys(hopsable.challenges, "x")
        return answer

    hopsable.route = wrong_challenge
    browser(get)

    result = hops("able", "login")

    assert result.exit_code == 1
    assert "This login code is not valid." in result.output
    assert tokens() == {}


def test_listener_does_not_reuse_addresses():
    listener = able._Listener("http://127.0.0.1:1", "s")
    try:
        assert able._Listener.allow_reuse_address is False
        reuse = listener.socket.getsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR)
        assert reuse == 0
        assert listener.server_address[0] == "127.0.0.1"
    finally:
        listener.server_close()


# endregion

# region Logout, list, fork


def test_logout_revokes_and_removes_only_its_origin(hopsable, other, env):
    store(hopsable.origin, "tok-A")
    store(other.origin, "tok-B")
    env.setenv("HOPSABLE_URL", hopsable.origin)

    result = hops("able", "logout")

    assert result.exit_code == 0, result.output
    assert f"Signed out of Hopsable at {hopsable.origin}." in result.output
    revoke = hopsable.calls("/api/cli/v1/logout")
    assert revoke[0]["headers"]["Authorization"] == "Bearer tok-A"
    assert list(tokens()) == [other.origin]
    assert other.requests == []


def test_logout_removes_a_token_hopsable_already_revoked(hopsable, env):
    store(hopsable.origin, "revoked")
    env.setenv("HOPSABLE_URL", hopsable.origin)

    result = hops("able", "logout")

    assert result.exit_code == 0, result.output
    assert tokens() == {}


def test_logout_without_a_token(hopsable, env):
    env.setenv("HOPSABLE_URL", hopsable.origin)

    result = hops("able", "logout")

    assert result.exit_code == 0, result.output
    assert f"Not signed in to Hopsable at {hopsable.origin}." in result.output
    assert hopsable.requests == []


def test_list_table_and_json(hopsable, env):
    store(hopsable.origin, "tok-A")
    env.setenv("HOPSABLE_URL", hopsable.origin)

    table = hops("able", "system", "list")
    as_json = hops("able", "system", "list", "--json")

    assert table.exit_code == 0, table.output
    for column in ("ID", "NAME", "PROJECT", "STATUS", "UPDATED"):
        assert column in table.output
    assert "sys-1" in table.output and "demo" in table.output
    assert as_json.exit_code == 0, as_json.output
    assert json.loads(as_json.stdout)[0]["id"] == "sys-1"


def test_fork_sends_one_new_id_per_invocation(hopsable, env):
    store(hopsable.origin, "tok-A")
    env.setenv("HOPSABLE_URL", hopsable.origin)

    first = hops("able", "system", "fork", "sys-1")
    second = hops("able", "system", "fork", "sys-1", "--json")

    assert first.exit_code == 0, first.output
    assert "Forked sys-1 into sys-2." in first.output
    assert json.loads(second.stdout) == {"id": "sys-2", "forked_from": "sys-1"}
    forks = hopsable.calls("/api/cli/v1/systems/sys-1/fork")
    assert len(forks) == 2
    ids = [f["body"]["fork_id"] for f in forks]
    assert ids[0] != ids[1]
    assert all(uuid.UUID(i).version == 4 for i in ids)


def test_fork_error_prints_hopsable_error(hopsable, env):
    store(hopsable.origin, "tok-A")
    env.setenv("HOPSABLE_URL", hopsable.origin)
    original = hopsable.route

    def busy(request):
        if request["path"].endswith("/fork"):
            return 409, {}, {"error": "The system is busy."}
        return original(request)

    hopsable.route = busy

    result = hops("able", "system", "fork", "sys-1")

    assert result.exit_code == 1
    assert "The system is busy." in result.output


# endregion

# region Token file


def test_concurrent_writes_of_different_origins_all_survive():
    origins = [f"https://h{i}.example" for i in range(3)]
    start = threading.Barrier(len(origins))
    errors = []

    def write(origin):
        try:
            start.wait()
            for n in range(20):
                store(origin, f"{origin}-{n}")
        except Exception as exc:  # noqa: BLE001 - reported by the assertion below
            errors.append(exc)

    threads = [threading.Thread(target=write, args=(o,)) for o in origins]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert errors == []
    saved = tokens()
    assert {o: saved[o]["token"] for o in origins} == {o: f"{o}-19" for o in origins}
    home = config.CONFIG_PATH.parent
    assert (home / ".hops-able.lock").exists()
    assert not [p for p in os.listdir(home) if p.endswith(".tmp")]


def test_token_file_mode_is_600_even_over_a_wider_file():
    path = config.CONFIG_PATH.with_name(".hops-able.json")
    path.write_text("{}")
    path.chmod(0o644)

    store("https://h.example", "t")

    assert stat.S_IMODE(path.stat().st_mode) == 0o600


# endregion
