"""``hops setup`` — browser-based authentication flow.

Implements the Modal-style token flow backed by ``/api/token-flow/*`` in
Hopsworks. The CLI creates a flow, opens a browser to a frontend page where
the user picks a project and (optionally) edits the API key name, then
long-polls ``/wait`` until the server returns a generated API key.
The key is written to ``~/.hops.toml`` with mode ``0600``.
"""

from __future__ import annotations

import os
import platform
import re
import secrets
import socket
import ssl
import sys
import time
import urllib.parse
import webbrowser
from pathlib import Path
from typing import Any

import click
import requests
from hopsworks.cli import auth, config, output, scaffold


TOKEN_FLOW_CREATE = "/token-flow/create"
TOKEN_FLOW_WAIT = "/token-flow/wait"
POLL_TIMEOUT_SECONDS = 40
REQUEST_TIMEOUT_SECONDS = 60
KEY_NAME_REGEX = re.compile(r"^[a-zA-Z0-9_-]{1,45}$")


def _suggest_key_name() -> str:
    """Produce a default API key name like ``jim-laptop-k3x9``.

    Uses ``$USER`` and the short hostname; any character outside ``[a-z0-9_-]``
    is stripped so the result satisfies the backend's validation regex on the
    first try. The suffix makes every run's suggestion unique: a setup whose
    key was minted but whose verification failed leaves that key on the
    server, and a retry suggesting the same name is refused as a duplicate.
    Length is clipped to 45.
    """
    user = os.environ.get("USER") or os.environ.get("USERNAME") or "hops"
    host = socket.gethostname().split(".", 1)[0] or platform.node().split(".", 1)[0]
    raw = f"{user}-{host}".lower()
    sanitized = re.sub(r"[^a-z0-9_-]+", "-", raw).strip("-") or "hops-cli"
    suffix = secrets.token_hex(2)
    return f"{sanitized[:40]}-{suffix}"


def _prefer_host_scheme(web_url: str, host: str) -> str:
    """Give ``web_url`` the scheme of ``host`` when both name the same server.

    Behind the ingress the backend sees plain http and builds the flow URL
    from that, so the CLI would print an http link to a cluster the user
    reached over https (the browser then redirects, and the page's service
    worker fails on the mixed origin).
    The ingress names the server without a port, or with the one of ``host``.
    """
    web = urllib.parse.urlsplit(web_url)
    wanted = urllib.parse.urlsplit(host)
    _, _, port = auth._endpoint(host)
    if (
        web.scheme == wanted.scheme
        or web.hostname != wanted.hostname
        or web.port not in (None, port)
    ):
        return web_url
    return urllib.parse.urlunsplit((wanted.scheme, wanted.netloc) + web[2:])


def _open_browser(url: str, headless: bool) -> bool:
    """Try to open ``url`` in the user's default browser.

    Returns True when the browser was launched; False when we detected a
    headless context (no ``$DISPLAY`` on Linux, SSH session) or the launch
    raised. The caller then falls back to printing the URL.
    """
    if headless:
        return False
    if os.environ.get("SSH_CONNECTION") and not os.environ.get("DISPLAY"):
        return False
    try:
        return webbrowser.open(url, new=2, autoraise=True)
    except webbrowser.Error:
        return False


def _resolve_verify(insecure: bool, ca_bundle: str | None) -> Any:
    """Resolve the ``verify`` argument for token-flow ``requests`` calls.

    The token-flow ``/wait`` response carries a freshly minted API key, so a
    MITM on the channel can read or replace it. Defaults are conservative:

    * ``--ca-bundle <path>`` → verify against that CA.
    * Else verify against the system trust store (``True``).
    * Only ``--insecure`` opts out, with an explicit warning.

    Args:
        insecure: True when the user passed ``--insecure``.
        ca_bundle: Path to a CA cert bundle (PEM) when set.

    Returns:
        Value suitable for ``requests``' ``verify`` parameter.
    """
    if ca_bundle:
        return ca_bundle
    if insecure:
        # Disable urllib3's repeated InsecureRequestWarning so a single
        # warning is enough; the user already opted in explicitly.
        try:
            import urllib3  # noqa: PLC0415

            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        except Exception:  # noqa: BLE001
            pass
        return False
    return True


class _ClusterTooOldForTokenFlow(Exception):
    """Marker raised when /token-flow/create returns 404.

    Older Hopsworks releases do not ship the token-flow REST resource;
    rather than surface a raw "404 Not Found" we catch this case in the
    caller and fall back to a manual browser flow where the user creates
    an API key in the UI and pastes it back into the CLI.
    """


def _create_flow(api_base: str, key_name: str, verify: Any) -> dict:
    resp = requests.post(
        f"{api_base}{TOKEN_FLOW_CREATE}",
        params={"key_name": key_name, "utm_source": "hops-cli"},
        timeout=REQUEST_TIMEOUT_SECONDS,
        verify=verify,
    )
    if resp.status_code == 404:
        raise _ClusterTooOldForTokenFlow(
            "/token-flow/create returned 404 — cluster does not support browser flow"
        )
    resp.raise_for_status()
    return resp.json()


# Path the user is sent to in the Hopsworks UI to manage / create API keys.
# Kept relative so it composes cleanly with any host the user authenticated
# against; the page itself handles the "log in if not already" redirect.
_API_KEYS_UI_PATH = "/account/audit/api-keys"


def _manual_browser_flow(host: str, key_name: str) -> tuple[str, str | None]:
    """Open the API-keys UI in the user's browser and prompt for paste-back.

    Used when the cluster does not expose ``/token-flow/*``: the CLI has
    no server-side mediator, so the user logs in and creates the key in
    the browser themselves, copies it, and pastes it into the CLI.

    Hopsworks redirects unauthenticated visitors to ``/login`` and back
    on success, so the same URL handles both "already logged in" and
    "not yet logged in" cases — which is what the user-facing description
    of ``hops setup`` calls for.

    Args:
        host: Canonical ``https://<host>`` form (no trailing path).
        key_name: Suggested key name (echoed in the prompt; the user is
            free to ignore it and use whatever name they prefer in the
            UI — the value the backend records is what we save).

    Returns:
        ``(api_key, project_username)``. ``project_username`` is always
        ``None`` here — there's no server-side flow to tell us which
        project the key was minted for, so the caller falls back to
        prompting the user to pick a project on the next ``hops project
        use`` invocation.
    """
    url = f"{host.rstrip('/')}{_API_KEYS_UI_PATH}"
    opened = _open_browser(url, headless=False)

    output.info("")
    output.info("This cluster does not support the automated browser token flow.")
    output.info("Steps:")
    if opened:
        output.info("  1. A browser tab has opened at %s", url)
    else:
        output.info("  1. Open this URL in a browser: %s", url)
    output.info("  2. Log in (if not already logged in).")
    output.info("  3. Create a new API key. Suggested name: %s", key_name)
    output.info("  4. Copy the key value the UI shows you.")
    output.info("  5. Paste it below.")
    output.info("")
    api_key = click.prompt("API key", hide_input=True)
    if not api_key.strip():
        raise click.ClickException("No API key entered; nothing saved.")
    return api_key.strip(), None


def _wait_for_key(
    api_base: str,
    flow_id: str,
    wait_secret: str,
    overall_timeout: int,
    verify: Any,
) -> dict:
    """Long-poll the backend until we receive a key or exceed ``overall_timeout`` seconds.

    The server responds within ~40s with either a completed payload or
    ``{"timeout": true}``; on timeout we re-issue immediately — Modal does the
    same — so the user sees continuous progress rather than gaps.

    The wait secret travels in the JSON request body, never in the query
    string. Query parameters routinely end up in proxy access logs, browser
    history, distributed traces, and crash reporters; the body is confined
    to the TLS-encrypted payload that the standard log paths do not record.
    """
    deadline = time.monotonic() + overall_timeout
    while time.monotonic() < deadline:
        resp = requests.post(
            f"{api_base}{TOKEN_FLOW_WAIT}/{flow_id}",
            json={"waitSecret": wait_secret, "timeout": POLL_TIMEOUT_SECONDS},
            timeout=POLL_TIMEOUT_SECONDS + 10,
            verify=verify,
        )
        resp.raise_for_status()
        body = resp.json()
        if not body.get("timeout"):
            return body
    # click.ClickException isn't on ruff's known no-return allow-list, so it
    # would flag this otherwise-terminating path as a missing explicit return.
    raise click.ClickException(  # noqa: RET503
        "Timed out waiting for authentication. Re-run `hops setup` to try again."
    )


@click.command("setup")
@click.option(
    "--host",
    "host_flag",
    type=auth.normalize_host,
    metavar="HOST",
    help="Hopsworks host URL.",
)
@click.option(
    "--key-name",
    "key_name_flag",
    help="Name for the generated API key. Default suggested from $USER and hostname.",
)
@click.option(
    "--force",
    is_flag=True,
    help="Re-run the browser flow even when a valid key is already cached.",
)
@click.option(
    "--no-browser",
    is_flag=True,
    help="Do not open a browser; just print the URL.",
)
@click.option(
    "--timeout",
    type=int,
    default=15 * 60,
    show_default=True,
    help="Total seconds to wait for browser completion before giving up.",
)
@click.option(
    "--ca-bundle",
    "ca_bundle",
    type=click.Path(exists=True, dir_okay=False),
    help="Path to a custom CA bundle (PEM) for TLS verification.",
)
@click.option(
    "--insecure",
    is_flag=True,
    help=(
        "Skip TLS verification of the token-flow endpoints. "
        "ONLY for trusted private dev clusters — the /wait response carries "
        "the API key and is a MITM target."
    ),
)
@click.option(
    "--no-scaffold",
    is_flag=True,
    help=("Skip writing the agent instruction files into the current directory."),
)
@click.pass_context
def setup_cmd(
    ctx: click.Context,
    host_flag: str | None,
    key_name_flag: str | None,
    force: bool,
    no_browser: bool,
    timeout: int,
    ca_bundle: str | None,
    insecure: bool,
    no_scaffold: bool,
) -> None:
    """Authenticate with Hopsworks and cache an API key in ``~/.hops.toml``.

    On first run: opens a browser, lets the user pick a project and confirm
    the API key name, then fetches the generated key via long polling.
    On re-run: verifies the cached key still works and exits silently unless
    ``--force`` is passed, which always starts a new browser flow.

    Args:
        ctx: Click context; used to return non-zero on verification failure.
        host_flag: Value of ``--host``; prompted when absent.
        key_name_flag: Value of ``--key-name``; when absent the CLI suggests a name.
        force: When True, skip the cached-key short-circuit.
        no_browser: When True, print the URL instead of opening a browser.
        timeout: Seconds to wait for browser completion before erroring out.
        ca_bundle: Path to a CA bundle for TLS verification.
        insecure: When True, skip TLS verification entirely (with warning).
        no_scaffold: When True, do not write agent instruction files.
    """
    cfg = config.load(flag_host=host_flag)
    if host_flag and not cfg.internal:
        _forget_other_cluster(cfg, host_flag)

    # The global --verify/--no-verify flag is accepted on every command and
    # lands on the shared config via the root's eager callback. An explicit
    # --no-verify must reach the token flow too — silently ignoring it strands
    # the user on a self-signed cluster with an SSL error that contradicts the
    # flag they passed. --insecure and --ca-bundle stay the primary controls,
    # and the strict default is unchanged when no flag was given.
    shared = ctx.ensure_object(dict).get("config")
    if (
        not insecure
        and not ca_bundle
        and shared is not None
        and shared.hostname_verification_explicit
        and not shared.hostname_verification
    ):
        insecure = True
    # A key is checked through hopsworks.login(), under the setting --verify,
    # HOPSWORKS_HOSTNAME_VERIFICATION or the saved config gives, and against
    # --ca-bundle as the token flow is, unless --insecure.
    verification = (shared if shared is not None else cfg).hostname_verification
    verification = (verification or bool(ca_bundle)) and not insecure

    if cfg.internal:
        _handle_internal(cfg, verification, ca_bundle, no_scaffold)
        return None

    if (
        not force
        and cfg.is_authenticated()
        and _cached_key_works(cfg, verification, ca_bundle)
    ):
        # Still scaffold: the cached key short-circuit is the path a returning
        # user takes, so skipping it would leave a new repository with no
        # instruction file and would never refresh one after an SDK upgrade.
        _scaffold_here(internal=False, project=cfg.project, skip=no_scaffold)
        return None

    host = _resolve_host(cfg, host_flag)
    host = auth.normalize_host(host)
    api_base = auth.api_base(host)

    # Use the auto-suggested name silently (or whatever the user passed
    # via ``--key-name``). The previous interactive ``API key name``
    # prompt blocked the flow before the browser could launch — and is
    # also redundant on the manual-browser fallback, where the user is
    # the one naming the key in the UI. ``--key-name`` remains for the
    # rare case someone needs to override the default.
    key_name = key_name_flag or _suggest_key_name()
    if not KEY_NAME_REGEX.match(key_name):
        raise click.BadParameter(
            "Key name must match [a-zA-Z0-9_-]{1,45}.",
            param_hint="--key-name",
        )

    verify = _resolve_verify(insecure=insecure, ca_bundle=ca_bundle)
    if insecure:
        output.warn(
            "TLS verification disabled (--insecure). The /wait response carries "
            "your API key — only use this on a trusted network."
        )

    # Try the modern browser token flow first. On 404 we fall back to the
    # legacy email + password path so this command still works on older
    # Hopsworks clusters that predate the /token-flow/* REST resource.
    try:
        created = _create_flow(api_base, key_name, verify)
    except _ClusterTooOldForTokenFlow:
        api_key, project = _manual_browser_flow(host, key_name)
        server_key_name = key_name
        # Skip the browser-flow block below by jumping to the verify+save tail.
        return _finalize_setup(
            host,
            api_key,
            project,
            server_key_name,
            cfg,
            verification,
            no_scaffold,
            ca_bundle,
        )
    except requests.RequestException as exc:
        raise _failed(host, exc) from exc

    flow_id = created["flowId"]
    wait_secret = created["waitSecret"]
    web_url = _prefer_host_scheme(created["webUrl"], host)

    opened = _open_browser(web_url, headless=no_browser)
    if opened:
        output.info("Opening your browser: %s", web_url)
    else:
        output.info("Visit this URL in a browser to continue: %s", web_url)

    try:
        completed = _wait_for_key(api_base, flow_id, wait_secret, timeout, verify)
    except requests.RequestException as exc:
        raise _failed(host, exc) from exc

    api_key = completed.get("apiKey")
    project = completed.get("workspaceUsername")
    # Older Hopsworks releases do not return ``apiKeyName`` from
    # ``/token-flow/wait`` and ignore the ``key_name`` we sent on ``/create``;
    # in that case the server names the key ``cli-<timestamp>`` regardless of
    # the user's input. Persist only what the server actually confirms — leave
    # ``api_key_name`` unset rather than misrepresent the suggested name as
    # the real one. The ``hops project info`` line will then say "(unnamed)".
    server_key_name = completed.get("apiKeyName")

    if not api_key:
        raise _failed(host, "the server did not return an API key")

    _finalize_setup(
        host,
        api_key,
        project,
        server_key_name,
        cfg,
        verification,
        no_scaffold,
        ca_bundle,
    )
    return None


def _interactive() -> bool:
    """Whether we can prompt the user, false under scripts, CI, and piped input."""
    return sys.stdin.isatty()


def _resolve_host(cfg: config.HopsConfig, host_flag: str | None) -> str:
    """Choose the host to set up, letting an interactive user switch clusters.

    An explicit ``--host`` always wins.
    Otherwise, on a terminal, prompt with the cached host as the default so a
    user whose cluster moved or died can type the new address instead of being
    stuck re-authenticating against the dead one, the gap that made repeated
    ``hops setup`` runs hammer the same unreachable host.
    Without a terminal (scripts, CI) keep the cached host so a non-interactive
    re-run does not block on a prompt.
    """
    if host_flag:
        return host_flag
    if cfg.host and not _interactive():
        return cfg.host
    host = click.prompt("Hopsworks host", default=cfg.host or config.DEFAULT_HOST)
    _forget_other_cluster(cfg, host)
    return host


def _forget_other_cluster(cfg: config.HopsConfig, new_host: str) -> None:
    """Drop the cached key and project when ``new_host`` names another cluster.

    ``config.load`` layers the resolved host over the cached profile, so the
    cached key kept ``is_authenticated()`` true and the short-circuit verified
    the old project against the new host ("project X not found") instead of
    setting the new cluster up.
    It also leaves ``project_id`` / ``feature_store_id`` from the old cluster in
    place, which ``_finalize_setup`` never overwrites.
    The project is chosen again in the token flow.
    """
    cached_host = config.load().host
    if not cached_host:
        return
    if auth.normalize_host(cached_host) == auth.normalize_host(new_host):
        return
    output.info(
        "Host %s differs from the cached %s; setting up the new cluster from scratch.",
        auth.normalize_host(new_host),
        cached_host,
    )
    cfg.api_key = None
    cfg.api_key_name = None
    cfg.project = None
    cfg.project_id = None
    cfg.feature_store_id = None


def _finalize_setup(
    host: str,
    api_key: str,
    project: str | None,
    server_key_name: str | None,
    cfg: config.HopsConfig,
    hostname_verification: bool,
    no_scaffold: bool = False,
    ca_bundle: str | None = None,
) -> None:
    """Verify the freshly-minted API key, then persist it to ``~/.hops.toml``.

    Verification happens *before* writing to disk — if the key fails to
    authenticate we don't want a stale or unintended credential left
    behind. The user can re-run ``hops setup --force`` and the config
    remains unchanged.
    """
    try:
        auth.verify(
            host=host,
            api_key_value=api_key,
            project=project,
            hostname_verification=hostname_verification,
            ca_bundle=ca_bundle,
        )
    except Exception as exc:  # noqa: BLE001 - SDK raises a bag of types
        # Nothing is written until the key verifies, so a failure here leaves the
        # previous configuration intact and `hops setup` can simply be run again.
        raise _failed(host, exc) from exc

    cfg.host = host
    cfg.api_key = api_key
    cfg.api_key_name = server_key_name
    cfg.project = project
    config.save(cfg)

    output.success("✓ Connected to %s as %s", host, project or "(no project)")
    _scaffold_here(internal=False, project=project, skip=no_scaffold)


def _handle_internal(
    cfg: config.HopsConfig,
    hostname_verification: bool,
    ca_bundle: str | None = None,
    no_scaffold: bool = False,
) -> None:
    """Internal mode: JWT is already mounted, no browser flow needed.

    Pass ``internal=True`` so ``auth.login`` invokes ``hopsworks.login()``
    with no host/port/key — the SDK then reads ``REST_ENDPOINT`` and
    ``$SECRETS_DIR/token.jwt`` from the pod environment itself. Doing the
    same lookup at the CLI layer would be duplicative and would silently
    drift if the SDK ever changes its in-pod auth contract.

    Scaffolding runs before the login it does not depend on.
    The terminal images call this command at container start purely to lay the
    files down, and making that wait on a backend round trip would skip it
    entirely whenever the cluster is briefly unreachable.
    The login verifies as the resolved setting, which also wins over ``HOPSWORKS_HOSTNAME_VERIFICATION`` in the pod.
    """
    _scaffold_here(internal=True, project=cfg.project, skip=no_scaffold)
    try:
        project = auth.login(
            host=cfg.host or "",
            project=cfg.project,
            internal=True,
            hostname_verification=hostname_verification,
            ca_bundle=ca_bundle,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Internal login failed: {exc}") from exc
    output.success(
        "✓ Connected (internal mode) to project %s",
        getattr(project, "name", cfg.project or "?"),
    )


def _reason(exc: object) -> str:
    """The first line of ``exc``, clipped, so one failure prints as one line.

    SDK errors run to several lines and embed the whole response body; the rest
    is recoverable from the logs when someone needs it.
    """
    first = str(exc).strip().splitlines()
    text = first[0] if first else exc.__class__.__name__
    return text if len(text) <= 160 else text[:157] + "..."


def _server_reason(exc: Exception) -> str | None:
    """Why the server refused, which a REST error's text only says after its first line."""
    response = getattr(exc, "response", None)
    if response is None:
        return None
    try:
        body = response.json()
        message = body.get("usrMsg") or body.get("errorMsg")
    except Exception:  # noqa: BLE001 - not the server's JSON, such as a proxy's page
        message = None
    return message or f"HTTP {response.status_code} {response.reason}"


def _failed(host: str, exc: object) -> click.ClickException:
    """The one line every failing path of this command prints.

    A TLS failure names its remedy, since the flags that fix it are on this very
    command and the raw urllib3 message never mentions them.
    """
    hint = ""
    if isinstance(exc, BaseException) and _is_ssl_error(exc):
        hint = (
            " (self-signed certificate? re-run with --insecure, or --ca-bundle <path>)"
        )
    return click.ClickException(f"Failed to connect to {host}: {_reason(exc)}{hint}")


def _is_ssl_error(exc: BaseException) -> bool:
    """Whether ``exc`` or anything it wraps is a TLS verification failure."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        if isinstance(exc, (requests.exceptions.SSLError, ssl.SSLError)):
            return True
        seen.add(id(exc))
        exc = exc.__cause__ or exc.__context__
    return False


def _cached_key_works(
    cfg: config.HopsConfig, hostname_verification: bool, ca_bundle: str | None = None
) -> bool:
    """Report whether the cached key still authenticates, and say so in one line.

    A key that no longer works is not a failure of this command: the caller falls
    through to the browser flow, so `hops setup` ends connected whether it was run
    once or ten times, and `--force` is for replacing a key that still works.
    """
    try:
        project = auth.verify(
            host=cfg.host or "",
            api_key_value=cfg.api_key or "",
            project=cfg.project,
            hostname_verification=hostname_verification,
            ca_bundle=ca_bundle,
        )
    except Exception as exc:  # noqa: BLE001 - SDK raises a bag of types
        output.info(
            "Cached key for %s no longer works (%s); signing in again.",
            cfg.host or "?",
            _server_reason(exc) or _reason(exc),
        )
        return False
    output.success(
        "✓ Connected to %s as %s",
        cfg.host or "?",
        getattr(project, "name", cfg.project or "?"),
    )
    return True


def _scaffold_here(*, internal: bool, project: str | None, skip: bool) -> None:
    """Write the agent instruction files into the current directory.

    Never fatal.
    Authentication has already succeeded and been persisted by the time this
    runs, so a read-only directory or an unparseable settings file must not
    turn a working setup into a command that exits non-zero.
    """
    if skip:
        return
    root = Path.cwd()
    try:
        files = scaffold.build_files(internal=internal, project=project)
        result = scaffold.scaffold(root, files)
        changed = scaffold.ensure_permission(root / ".claude/settings.local.json")
    except (OSError, ValueError) as exc:
        output.warn("Could not write agent instruction files: %s", _reason(exc))
        return

    for path in result.written:
        output.success("✓ Wrote %s", path)
    for path in result.refreshed:
        output.success("✓ Updated %s", path)
    for path in result.removed:
        output.info("- Removed %s (no longer shipped)", path)
    for path in result.kept + result.orphaned:
        output.info("= Kept your %s", path)
    if changed:
        output.success(
            "✓ Allowed %s in .claude/settings.local.json", scaffold.HOPS_PERMISSION
        )
    if not internal:
        _suggest_skills_install(root)


def _suggest_skills_install(root: Path) -> None:
    """Point at ``hops skills install`` when this repository has no platform skills yet.

    Outside a cluster nothing has put them anywhere an agent looks, and the
    step is not guessable from what setup prints on its own. Suppressed once
    they are there, so a re-run of setup stays quiet.
    """
    from hopsworks.cli.commands import skills as skills_cmd

    source = skills_cmd._packaged_skills_dir()
    if source is None:
        return
    shipped = {path.parent.name for path in source.glob("*/*/SKILL.md")}
    if not shipped:
        return
    for target in skills_cmd.AGENT_SKILL_DIRS.values():
        if any((root / target / name).is_dir() for name in shipped):
            return
    output.info(
        "Run `hops skills install` to add the %d Hopsworks skills to this repository "
        "(--agent codex|copilot|hermes|opencode|pi for other agents).",
        len(shipped),
    )
