"""``hops able``: Hopsable's own objects, its systems, from the hops CLI.

The Hopsable address comes from the Hopsworks variable ``hopsable_url``, else from the env ``HOPSABLE_URL``.
It is parsed once into an origin: that string keys the stored token, bases every request and is the ``iss`` a login callback must carry.
A laptop signs in with ``hops able login`` (a browser loopback redirect with PKCE) and sends its token only to the origin that issued it.
A Hopsable sandbox (``HOPSABLE_SANDBOX=1``) sends the CLI's Hopsworks API key instead and needs no login.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import http.server
import json
import os
import secrets
import time
import urllib.parse
import uuid
import warnings
import webbrowser
from typing import TYPE_CHECKING, Any

import click
import requests
from hopsworks.cli import auth, config, output, session


if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


_VARIABLE_PATH = "/hopsworks-api/api/variables/hopsable_url"
_LOOPBACK_HTTP_HOSTS = {"127.0.0.1", "localhost", "::1", "host.docker.internal"}
_DEFAULT_PORTS = {"https": 443, "http": 80}
_TIMEOUT_SECONDS = 30
_LOGIN_SECONDS = 300
_NOT_STARTED_HERE = "This login was not started here. Close this tab and do not copy its address anywhere."
_SIGNED_IN_PAGE = "Hopsable answered. Return to the terminal."


def _token_path() -> Path:
    """The token file, beside the CLI's config file, so a test's home holds both."""
    return config.CONFIG_PATH.with_name(".hops-able.json")


def _lock_path() -> Path:
    return config.CONFIG_PATH.with_name(".hops-able.lock")


def _in_sandbox() -> bool:
    return os.environ.get("HOPSABLE_SANDBOX") == "1"


# region Address


def _shown(value: str) -> str:
    """`value` without any userinfo, which can hold a password."""
    parts = urllib.parse.urlsplit(value)
    if "@" not in parts.netloc:
        return value
    return urllib.parse.urlunsplit(
        parts._replace(netloc="***@" + parts.netloc.rpartition("@")[2])
    )


def origin_of(value: str) -> str:
    """The origin of a Hopsable address: scheme, lowercase host, and the port when it is not the default.

    Args:
        value: The address as the variable or the env gives it.

    Returns:
        The origin, e.g. ``https://hopsable.com`` or ``http://127.0.0.1:3000``.

    Raises:
        click.ClickException: The address has userinfo, a query, a fragment, a path other than ``/``,
            no host, a bad port, or plain http to a host that is not a loopback name.
    """
    invalid = click.ClickException(
        f"The Hopsable address {_shown(value)} is not valid."
    )
    raw = value.strip()
    parts = urllib.parse.urlsplit(raw)
    if (
        parts.scheme not in _DEFAULT_PORTS
        or "@" in parts.netloc
        or "?" in raw
        or "#" in raw
        or parts.path not in ("", "/")
        or not parts.hostname
    ):
        raise invalid
    try:
        port = parts.port
    except ValueError:
        raise invalid from None
    host = parts.hostname.lower()
    if parts.scheme == "http" and host not in _LOOPBACK_HTTP_HOSTS:
        raise invalid
    netloc = f"[{host}]" if ":" in host else host
    if port is not None and port != _DEFAULT_PORTS[parts.scheme]:
        netloc += f":{port}"
    return f"{parts.scheme}://{netloc}"


def _read_variable(cfg: config.HopsConfig) -> tuple[str | None, bool]:
    """The value of the Hopsworks variable ``hopsable_url``, and whether the read failed.

    One authenticated GET with the CLI's host, credential and TLS setting; no SDK login.
    A 404 or an empty value is unset; any other answer, or no answer, is a failed read.
    """
    host = auth.connection_host(auth.normalize_host(cfg.host))
    if cfg.api_key:
        headers = {"Authorization": f"ApiKey {cfg.api_key}"}
    else:
        headers = {"Authorization": f"Bearer {cfg.jwt_token}"}
    try:
        with warnings.catch_warnings():
            # Off is the CLI's default TLS setting for Hopsworks, as for its SDK login.
            warnings.simplefilter("ignore")
            answer = requests.get(
                host + _VARIABLE_PATH,
                headers=headers,
                verify=cfg.hostname_verification,
                allow_redirects=False,
                timeout=_TIMEOUT_SECONDS,
            )
    except requests.RequestException:
        return None, True
    if answer.status_code == 404:
        return None, False
    if answer.status_code != 200:
        return None, True
    try:
        value = answer.json().get("successMessage")
    except (ValueError, AttributeError):
        return None, True
    return (value.strip() or None) if isinstance(value, str) else None, False


def _origin(ctx: click.Context) -> str:
    """The Hopsable origin for this invocation: the Hopsworks variable, else the env ``HOPSABLE_URL``."""
    cfg = session.get_config(ctx)
    env = os.environ.get("HOPSABLE_URL", "").strip() or None
    value, failed = None, False
    if cfg.host and (cfg.api_key or cfg.jwt_token):
        value, failed = _read_variable(cfg)
    if value:
        return origin_of(value)
    if env:
        return origin_of(env)
    if failed:
        raise click.ClickException(
            f"Cannot read hopsable_url from {auth.connection_host(auth.normalize_host(cfg.host))}."
        )
    raise click.ClickException("This Hopsworks has no Hopsable.")


# endregion

# region Token store


def _read_tokens() -> dict[str, Any]:
    path = _token_path()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except (OSError, ValueError):
        raise click.ClickException(
            f"Cannot read {path}. Delete it and run hops able login."
        ) from None
    return data if isinstance(data, dict) else {}


def _stored_token(origin: str) -> str | None:
    entry = _read_tokens().get(origin)
    token = entry.get("token") if isinstance(entry, dict) else None
    return token if isinstance(token, str) and token else None


@contextlib.contextmanager
def _locked(wait: float = 10.0) -> Iterator[None]:
    """Hold the token file's lock, on a file of its own, so one read-change-replace ends before the next reads."""
    lock = _lock_path()
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        deadline = time.monotonic() + wait
        while not config._try_lock(fd):
            if time.monotonic() > deadline:
                raise click.ClickException(
                    f"{lock} is held by another hops command; try again"
                )
            time.sleep(0.02)
        yield
    finally:
        # Closing the descriptor releases the lock.
        os.close(fd)


def _change_token(origin: str, entry: dict[str, str] | None) -> None:
    """Set the entry of `origin` in the token file, or remove it when `entry` is None; other origins stay."""
    path = _token_path()
    with _locked():
        tokens = _read_tokens()
        if entry is None:
            if origin not in tokens:
                return
            tokens.pop(origin)
        else:
            tokens[origin] = entry
        tmp = path.with_name(f"{path.name}.{os.getpid()}.{secrets.token_hex(8)}.tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(tokens, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(tmp)
            raise


# endregion

# region Calls to Hopsable


def _credential(ctx: click.Context, origin: str) -> str:
    """The Authorization header for `origin`: its stored token, else in a sandbox the CLI's API key."""
    token = _stored_token(origin)
    if token:
        return f"Bearer {token}"
    if _in_sandbox():
        key = session.get_config(ctx).api_key
        if not key:
            raise click.ClickException(
                "This sandbox has no Hopsworks API key to send to Hopsable."
            )
        return f"ApiKey {key}"
    raise click.ClickException("Run hops able login.")


def _call(
    origin: str,
    method: str,
    path: str,
    authorization: str | None = None,
    body: dict[str, Any] | None = None,
) -> requests.Response:
    """One request to Hopsable: TLS verified, no redirect followed."""
    headers = {"Authorization": authorization} if authorization else {}
    try:
        return requests.request(
            method,
            origin + path,
            headers=headers,
            json=body,
            verify=True,
            allow_redirects=False,
            timeout=_TIMEOUT_SECONDS,
        )
    except requests.RequestException:
        raise click.ClickException(
            f"Cannot reach Hopsable at {origin} from here."
        ) from None


def _answer(response: requests.Response, *ok: int) -> dict[str, Any]:
    """The JSON body of an answer with a status in `ok`; else the answer's `error`, exit 1."""
    try:
        body = response.json()
    except ValueError:
        body = None
    if response.status_code in ok and isinstance(body, dict):
        return body
    if 300 <= response.status_code < 400:
        raise click.ClickException(
            f"Hopsable answered with a redirect (HTTP {response.status_code}), which hops does not follow."
        )
    error = body.get("error") if isinstance(body, dict) else None
    if isinstance(error, str) and error:
        raise click.ClickException(error)
    raise click.ClickException(f"Hopsable answered HTTP {response.status_code}.")


# endregion

# region Login listener


class _Listener(http.server.HTTPServer):
    """The login's callback listener on 127.0.0.1.

    Address reuse is off, so no other process can bind the same port while it listens.
    """

    allow_reuse_address = False

    def __init__(self, origin: str, state: str) -> None:
        super().__init__(("127.0.0.1", 0), _CallbackHandler)
        self.origin = origin
        self.state = state
        self.code: str | None = None


class _CallbackHandler(http.server.BaseHTTPRequestHandler):
    server: _Listener
    # A connection that sends nothing is dropped after 5 s, so it cannot hold the login past its 5 minutes.
    timeout = 5

    def do_GET(self) -> None:  # noqa: N802 - the http.server name
        code = self._valid_code()
        if code is None or self.server.code is not None:
            self._reply(400, _NOT_STARTED_HERE)
            return
        self.server.code = code
        self._reply(200, _SIGNED_IN_PAGE)

    def _valid_code(self) -> str | None:
        """The callback's code when it has exactly one code, state and iss, our state and our origin as iss."""
        url = urllib.parse.urlsplit(self.path)
        if url.path != "/callback":
            return None
        query = urllib.parse.parse_qs(url.query, keep_blank_values=True)
        if any(len(values) != 1 for values in query.values()):
            return None
        code, state, iss = (query.get(k, [None])[0] for k in ("code", "state", "iss"))
        if not code or state is None or iss is None:
            return None
        if not hmac.compare_digest(
            state.encode("utf-8"), self.server.state.encode("utf-8")
        ):
            return None
        if iss != self.server.origin:
            return None
        return code

    def _reply(self, status: int, text: str) -> None:
        data = (text + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - the http.server signature
        # The request line holds the code: it is never printed.
        return


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _wait_for_code(listener: _Listener, seconds: float) -> str | None:
    deadline = time.monotonic() + seconds
    while listener.code is None:
        left = deadline - time.monotonic()
        if left <= 0:
            return None
        listener.timeout = left
        listener.handle_request()
    return listener.code


# endregion


@click.group("able", short_help="Hopsable systems (fork, share, budget)")
def able_group() -> None:
    """Hopsable systems (fork, share, budget).

    Hopsable's own objects: sign in to Hopsable, list its systems and fork one.

    The Hopsable address is the Hopsworks variable hopsable_url, else the env HOPSABLE_URL.
    In a Hopsable sandbox (HOPSABLE_SANDBOX=1) no login is needed.
    """


@able_group.command("login")
@click.pass_context
def able_login(ctx: click.Context) -> None:
    r"""Sign in to Hopsable in the browser on this computer.

    Opens Hopsable in the browser; after "Allow the hops CLI" the browser sends the CLI a code,
    which it exchanges for a token stored in ~/.hops-able.json for this Hopsable only.

    \f
    Args:
        ctx: Click context.
    """
    if _in_sandbox():
        raise click.ClickException("A sandbox needs no login.")
    origin = _origin(ctx)
    verifier = _b64url(secrets.token_bytes(32))
    challenge = _b64url(hashlib.sha256(verifier.encode("ascii")).digest())
    state = _b64url(secrets.token_bytes(32))
    listener = _Listener(origin, state)
    try:
        query = urllib.parse.urlencode(
            {
                "redirect_port": listener.server_address[1],
                "challenge": challenge,
                "state": state,
            }
        )
        url = f"{origin}/cli?{query}"
        click.echo(
            "If no browser opened, open this link in a browser on this computer. "
            f"It does not work from another computer.\n{url}",
            err=True,
        )
        webbrowser.open(url)
        code = _wait_for_code(listener, _LOGIN_SECONDS)
    finally:
        listener.server_close()
    if code is None:
        raise click.ClickException(
            "No login arrived in 5 minutes. Run hops able login again."
        )
    body = _answer(
        _call(
            origin,
            "POST",
            "/api/cli/v1/token",
            body={"code": code, "verifier": verifier},
        ),
        200,
    )
    token, expires_at = body.get("token"), body.get("expires_at")
    if not isinstance(token, str) or not token or not isinstance(expires_at, str):
        raise click.ClickException("Hopsable answered the login without a token.")
    _change_token(origin, {"token": token, "expires_at": expires_at})
    if output.JSON_MODE:
        output.print_json({"origin": origin, "expires_at": expires_at})
        return
    output.success("Signed in to Hopsable at %s.", origin)


@able_group.command("logout")
@click.pass_context
def able_logout(ctx: click.Context) -> None:
    r"""Revoke this computer's Hopsable token and remove it.

    \f
    Args:
        ctx: Click context.
    """
    if _in_sandbox():
        raise click.ClickException("A sandbox needs no login.")
    origin = _origin(ctx)
    token = _stored_token(origin)
    if token is None:
        output.info("Not signed in to Hopsable at %s.", origin)
        return
    # Any answer ends the token here: a 401 means Hopsable already revoked it.
    _call(origin, "POST", "/api/cli/v1/logout", authorization=f"Bearer {token}")
    _change_token(origin, None)
    if output.JSON_MODE:
        output.print_json({"origin": origin, "signed_out": True})
        return
    output.success("Signed out of Hopsable at %s.", origin)


@able_group.group("system")
def system_group() -> None:
    """Hopsable systems: list and fork."""


@system_group.command("list")
@click.pass_context
def system_list(ctx: click.Context) -> None:
    r"""List your Hopsable systems.

    \f
    Args:
        ctx: Click context.
    """
    origin = _origin(ctx)
    body = _answer(
        _call(origin, "GET", "/api/cli/v1/systems", _credential(ctx, origin)), 200
    )
    systems = body.get("systems")
    if not isinstance(systems, list):
        raise click.ClickException("Hopsable answered without a list of systems.")
    if output.JSON_MODE:
        output.print_json(systems)
        return
    output.print_table(
        ["ID", "NAME", "PROJECT", "STATUS", "UPDATED"],
        [
            [
                s.get("id", "-"),
                s.get("name") or "-",
                s.get("project_name") or s.get("project_id") or "-",
                s.get("status") or "-",
                s.get("updated_at") or "-",
            ]
            for s in systems
            if isinstance(s, dict)
        ],
    )


@system_group.command("fork")
@click.argument("system_id")
@click.pass_context
def system_fork(ctx: click.Context, system_id: str) -> None:
    r"""Fork an idle Hopsable system into a new one.

    \f
    Args:
        ctx: Click context.
        system_id: The id of the system to fork.
    """
    origin = _origin(ctx)
    authorization = _credential(ctx, origin)
    # One id per invocation, so Hopsable makes one fork when a request is sent again.
    fork_id = str(uuid.uuid4())
    body = _answer(
        _call(
            origin,
            "POST",
            f"/api/cli/v1/systems/{urllib.parse.quote(system_id, safe='')}/fork",
            authorization,
            {"fork_id": fork_id},
        ),
        200,
        201,
    )
    new_id = body.get("id")
    if not isinstance(new_id, str) or not new_id:
        raise click.ClickException("Hopsable answered the fork without an id.")
    if output.JSON_MODE:
        output.print_json({"id": new_id, "forked_from": system_id})
        return
    output.success("Forked %s into %s.", system_id, new_id)
