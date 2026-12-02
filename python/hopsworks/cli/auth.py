"""Thin wrapper around ``hopsworks.login()`` for the CLI.

Importing ``hopsworks`` transitively imports ``hsfs``/``hsml`` which adds ~1s
of startup cost, so every function here defers that import until the caller
actually needs a live SDK connection.
The module also exposes a ``normalize_host()`` helper shared by the token-flow
commands and ``hops login``.
"""

from __future__ import annotations

import io
import logging
import os
import sys
import threading
import urllib.parse
from typing import TYPE_CHECKING, Any

from hopsworks.cli.config import _env_truthy


if TYPE_CHECKING:  # pragma: no cover - import only for type hints
    from hopsworks.cli.config import HopsConfig
    from hopsworks.project import Project


_logger = logging.getLogger(__name__)


def normalize_host(host: str) -> str:
    """Return ``host`` as ``https://<netloc>`` with trailing API paths stripped.

    The SDK stores REST endpoints as ``https://host/hopsworks-api/api``; the
    user may paste any of the above forms. Stripping them here keeps URL
    construction in other modules a simple ``f"{host}/hopsworks-api/api/..."``.

    Args:
        host: Raw host string as typed by the user or loaded from config.

    Returns:
        A canonical ``scheme://netloc`` form with no trailing path.
    """
    if "://" not in host:
        host = "https://" + host
    parsed = urllib.parse.urlparse(host.strip())
    netloc = parsed.netloc or parsed.path
    base = f"{parsed.scheme or 'https'}://{netloc}"
    return base.rstrip("/")


def api_base(host: str) -> str:
    """Return the ``/hopsworks-api/api`` base URL for a given host.

    Args:
        host: Raw or normalized host string.

    Returns:
        A full REST base URL ready for endpoint concatenation.
    """
    return normalize_host(host) + "/hopsworks-api/api"


def login(
    host: str,
    api_key_value: str | None = None,
    project: str | None = None,
    engine: str | None = None,
    internal: bool = False,
    hostname_verification: bool = False,
) -> Project:
    """Call ``hopsworks.login()`` with a stable argument shape.

    Separated from ``hopsworks.login`` so the CLI can swap in test doubles and
    so the heavy SDK import stays lazy.

    Internal-mode behaviour: when ``internal`` is true (the CLI is running
    inside a Hopsworks pod), call ``hopsworks.login()`` with no host/port/key
    arguments so the SDK's own env-var detection (``REST_ENDPOINT`` +
    the credential in ``SECRETS_DIR``) takes the auth path. Passing ``host``/``port``
    explicitly works in current SDK versions because it ignores them when
    ``REST_ENDPOINT`` is set, but relying on that is a footgun: a future SDK
    refactor that honours the explicit args would silently break in-pod auth.

    Args:
        host: Hopsworks host; ``https://`` prefix and trailing paths tolerated.
            Defaults port to 443 for ``https://`` (or no scheme), 80 for
            ``http://``.
        api_key_value: API key; omit to let the SDK pick up its own env/cache.
        project: Default project to attach to.
        engine: SDK engine; defaults to ``python``. Left unset, the SDK picks
            ``spark`` whenever pyspark is importable and then needs a Spark
            session configured for Hopsworks, which a laptop never has.
        internal: When True, call ``hopsworks.login()`` with no args so the
            SDK reads its in-pod credentials from environment variables.
        hostname_verification: Whether to verify Hopsworks' TLS certificate;
            False skips verification (the SDK default). Passed straight through
            to ``hopsworks.login(hostname_verification=...)``.

    Returns:
        The authenticated SDK ``Project`` object.
    """
    import hopsworks  # noqa: PLC0415 - intentionally lazy

    kwargs: dict[str, Any] = {
        "engine": engine or "python",
        "hostname_verification": hostname_verification,
    }
    _check_mounted_credentials(internal, host, api_key_value)
    if not internal:
        kwargs.update(_endpoint(host))
        if api_key_value:
            kwargs["api_key_value"] = api_key_value
    if project:
        kwargs["project"] = project
    tls_env = os.environ.get("HOPSWORKS_HOSTNAME_VERIFICATION")
    if (
        not internal
        and tls_env is not None
        and _env_truthy(tls_env) != hostname_verification
    ):
        # login() rereads this environment variable after it receives our explicit
        # option.
        # Connection accepts the resolved TLS choice directly.
        connected = _external_login(
            host, api_key_value, project, kwargs["engine"], hostname_verification
        )
    else:
        connected = _quiet_login(hopsworks, kwargs)
    if project and getattr(connected, "name", None) != project:
        raise ValueError(
            f"Requested project '{project}', but the SDK connected to '{getattr(connected, 'name', None)}'."
        )
    return connected


def _endpoint(host: str) -> dict[str, Any]:
    parsed = urllib.parse.urlsplit(normalize_host(host))
    return {
        "host": parsed.hostname,
        "port": parsed.port or (80 if parsed.scheme == "http" else 443),
    }


def _check_mounted_credentials(
    internal: bool, host: str | None, api_key: str | None
) -> None:
    mounted = os.environ.get("REST_ENDPOINT")
    if mounted is None:
        return
    if not internal or api_key:
        raise ValueError(
            "This process uses mounted Hopsworks credentials. Run external API-key login outside the pod."
        )
    if host and (
        _endpoint(host) != _endpoint(mounted)
        or urllib.parse.urlsplit(normalize_host(host)).scheme
        != urllib.parse.urlsplit(normalize_host(mounted)).scheme
    ):
        raise ValueError(f"Requested host {host!r} differs from the mounted endpoint.")


def _external_options(host: str, api_key: str | None) -> dict[str, Any]:
    options = _endpoint(host)
    options["api_key_value"] = api_key
    if options["port"] == 443 and "HOPSWORKS_PORT" in os.environ:
        options["port"] = int(os.environ["HOPSWORKS_PORT"])
    options["trust_store_path"] = os.environ.get("HOPSWORKS_TRUST_STORE_PATH")
    if "HOPSWORKS_CERT_FOLDER" in os.environ:
        options["cert_folder"] = os.environ["HOPSWORKS_CERT_FOLDER"]
    return options


def _external_login(
    host: str, key: str | None, project: str | None, engine: str, verify_tls: bool
) -> Project:
    import hopsworks

    hopsworks.logout()
    hopsworks._connected_project = None
    try:
        connection = hopsworks._make_connection(
            **_external_options(host, key),
            engine=engine,
            hostname_verification=verify_tls,
        )
        hopsworks._hw_connection = connection
        if project or sys.stdin.isatty():
            connected = hopsworks._prompt_project(connection, project, False)
        else:
            projects = connection._project_api._get_projects()
            if len(projects) > 1:
                raise ValueError(
                    "Multiple projects available. Pass --project NAME. Choices: "
                    + ", ".join(p.name for p in projects)
                )
            connected = next(iter(projects), None)
        if connected is None:
            raise ValueError(
                "No accessible Hopsworks project is available for this account."
            )
        hopsworks._set_active_project(connected)
        hopsworks._connected_project = connected
        hopsworks._initialize_module_apis()
        return connected
    except BaseException:
        hopsworks.logout()
        hopsworks._connected_project = None
        raise


def project_teams(cfg: HopsConfig) -> list[dict[str, Any]]:
    """Read account memberships without selecting a project or prompting for one.

    Args:
        cfg: Connection settings for the account.

    Returns:
        Project membership records returned by the account API.
    """
    from hopsworks_common.connection import Connection

    options: dict[str, Any] = {
        "engine": "python",
        "hostname_verification": cfg.hostname_verification,
    }
    _check_mounted_credentials(cfg.internal, cfg.host, cfg.api_key)
    if not cfg.internal:
        options.update(_external_options(cfg.host or "", cfg.api_key))
    # Construction connects immediately.
    # Entering the SDK context manager
    # would try to connect the same instance a second time.
    connection = Connection(**options)
    try:
        return connection._project_api._get_project_teams() or []
    finally:
        connection._close()


class _ThreadSilencedStdout(io.TextIOBase):
    """Stdout that discards writes from threads that asked for silence.

    ``contextlib.redirect_stdout`` swaps ``sys.stdout`` for the whole process, so
    a login in a background thread (``hops factory run`` logs in while the user answers
    its first question) would swallow the main thread's prompts.
    """

    _silenced = threading.local()

    def __init__(self, real: Any) -> None:
        self.real = real

    def write(self, text: str) -> int:
        if getattr(self._silenced, "on", False):
            return len(text)
        return self.real.write(text)

    def flush(self) -> None:
        self.real.flush()

    def __getattr__(self, name: str) -> Any:
        return getattr(self.real, name)


def _quiet_login(hopsworks: Any, kwargs: dict[str, Any]) -> Project:
    """``hopsworks.login`` without its ``print`` banner.

    The SDK prints "Logged in to project, explore it here <url>" to stdout on
    every login. A CLI reports through ``output.*`` and its stdout carries the
    command payload (``--json``, pipelines), so the banner is discarded, for
    the calling thread only.
    """
    if not isinstance(sys.stdout, _ThreadSilencedStdout):
        sys.stdout = _ThreadSilencedStdout(sys.stdout)
    _ThreadSilencedStdout._silenced.on = True
    try:
        return hopsworks.login(**kwargs)
    finally:
        _ThreadSilencedStdout._silenced.on = False


def verify(
    host: str,
    api_key_value: str,
    project: str | None = None,
    hostname_verification: bool = False,
) -> Project:
    """Run a minimal login to confirm ``api_key_value`` works against ``host``.

    Raises whatever ``hopsworks.login()`` raises on failure so the caller can
    surface a specific error message to the user.

    Args:
        host: Hopsworks host.
        api_key_value: API key to validate.
        project: Optional project to attach to.
        hostname_verification: Whether to verify Hopsworks' TLS certificate.

    Returns:
        The authenticated SDK ``Project`` object.
    """
    if not project and not sys.stdin.isatty() and "REST_ENDPOINT" not in os.environ:
        return _external_login(
            host, api_key_value, None, "python", hostname_verification
        )
    return login(
        host=host,
        api_key_value=api_key_value,
        project=project,
        hostname_verification=hostname_verification,
    )
