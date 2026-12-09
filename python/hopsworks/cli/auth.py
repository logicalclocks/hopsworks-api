"""Thin wrapper around ``hopsworks.login()`` for the CLI.

Importing ``hopsworks`` transitively imports ``hsfs``/``hsml`` which adds ~1s
of startup cost, so every function here defers that import until the caller
actually needs a live SDK connection.
The module also exposes a ``normalize_host()`` helper shared by the token-flow
commands and ``hops login``.
"""

from __future__ import annotations

import atexit
import contextlib
import functools
import io
import logging
import os
import shutil
import sys
import tempfile
import threading
import urllib.parse
from typing import TYPE_CHECKING, Any

import click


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
    host = host.strip()
    if "://" not in host:
        host = "https://" + host
    parsed = urllib.parse.urlsplit(host)
    if not parsed.hostname or not parsed.hostname.strip():
        raise click.BadParameter("A hostname is required.", param_hint="--host")
    return f"{parsed.scheme}://{parsed.netloc}"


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
    ca_bundle: str | None = None,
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
        hostname_verification: Whether to verify Hopsworks' TLS certificate; False skips verification (the SDK default).
            It also wins over ``HOPSWORKS_HOSTNAME_VERIFICATION`` for this login, inside a pod too.
        ca_bundle: A CA bundle (PEM) to verify the certificate against, as ``hopsworks.login(trust_store_path=...)`` takes it.

    Returns:
        The authenticated SDK ``Project`` object.
    """
    import hopsworks  # noqa: PLC0415 - intentionally lazy
    from hopsworks_common.client.exceptions import (  # noqa: PLC0415
        HopsworksSSLClientError,
    )

    _check_mounted_credentials(internal, host, api_key_value)
    kwargs = _login_options(
        host, api_key_value, project, engine, internal, hostname_verification
    )
    if ca_bundle:
        kwargs["trust_store_path"] = ca_bundle
    try:
        with _hostname_verification_env(hostname_verification):
            connected = _quiet_login(hopsworks, kwargs)
    except HopsworksSSLClientError as exc:
        if internal:
            raise
        # The SDK's advice names its own argument and variable, which the CLI's flag overrides.
        raise ValueError(
            f"{exc.__cause__ or exc} Pass --no-verify to skip TLS certificate verification."
        ) from exc
    _check_connected_project(connected, project)
    return connected


def _login_options(
    host: str,
    api_key_value: str | None,
    project: str | None,
    engine: str | None,
    internal: bool,
    hostname_verification: bool,
) -> dict[str, Any]:
    """The arguments of ``hopsworks.login()``; inside a pod none name the endpoint, which the SDK reads itself."""
    kwargs: dict[str, Any] = {
        "engine": engine or "python",
        "hostname_verification": hostname_verification,
    }
    if not internal:
        _, hostname, port = _endpoint(host)
        kwargs.update(host=hostname, port=port, cert_folder=_cert_folder())
        if api_key_value:
            kwargs["api_key_value"] = api_key_value
    if project:
        kwargs["project"] = project
    return kwargs


def _check_connected_project(connected: Project, project: str | None) -> None:
    if not project:
        return
    name = getattr(connected, "name", None)
    if name != project:
        raise ValueError(
            f"Requested project '{project}', but the SDK connected to '{name}'."
        )


def _endpoint(host: str) -> tuple[str, str | None, int]:
    parsed = urllib.parse.urlsplit(normalize_host(host))
    port = parsed.port or (80 if parsed.scheme == "http" else 443)
    return parsed.scheme, parsed.hostname, port


def _connection_endpoint(host: str) -> tuple[str, str | None, int]:
    """The endpoint the SDK connects to for `host`: ``hopsworks.login()`` replaces port 443 with ``HOPSWORKS_PORT``."""
    scheme, hostname, port = _endpoint(host)
    if port == 443 and "HOPSWORKS_PORT" in os.environ:
        port = int(os.environ["HOPSWORKS_PORT"])
    return scheme, hostname, port


def connection_host(host: str) -> str:
    """`host` with the port the SDK connects to, when ``HOPSWORKS_PORT`` replaces its own.

    Args:
        host: Raw or normalized host string.

    Returns:
        `host`, or its scheme, hostname and the replacing port.
    """
    scheme, hostname, port = _connection_endpoint(host)
    if port == _endpoint(host)[2]:
        return host
    netloc = f"[{hostname}]" if ":" in (hostname or "") else hostname
    return f"{scheme}://{netloc}:{port}"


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
    if host and _endpoint(host) != _endpoint(mounted):
        raise ValueError(f"Requested host {host!r} differs from the mounted endpoint.")


def _external_options(
    host: str, api_key: str | None, ca_bundle: str | None = None
) -> dict[str, Any]:
    """The arguments of a ``Connection``, which reads none of the variables ``hopsworks.login()`` reads.

    ``HOPSWORKS_TRUST_STORE_PATH`` wins over ``ca_bundle``, as it does in ``hopsworks.login()``.
    """
    _, hostname, port = _connection_endpoint(host)
    return {
        "host": hostname,
        "port": port,
        "api_key_value": api_key,
        "trust_store_path": os.environ.get("HOPSWORKS_TRUST_STORE_PATH", ca_bundle),
        "cert_folder": _cert_folder(),
    }


def _cert_folder() -> str:
    """The client certificate folder: ``HOPSWORKS_CERT_FOLDER`` when set, else one of this process's own."""
    return os.environ.get("HOPSWORKS_CERT_FOLDER") or _own_cert_folder()


@functools.cache
def _own_cert_folder() -> str:
    """A client certificate folder for this process alone, removed when it exits.

    The SDK deletes the certificates in its folder when its process exits.
    Its default folder is shared by every process of one user in one project, so each `hops` call would delete the certificates a notebook of the same user is still reading.
    """
    folder = tempfile.mkdtemp(prefix="hops-certificates-")
    atexit.register(shutil.rmtree, folder, ignore_errors=True)
    return folder


@contextlib.contextmanager
def _hostname_verification_env(value: bool | None):
    """Make ``hopsworks.login()`` use the TLS setting the CLI resolved.

    The SDK lets ``HOPSWORKS_HOSTNAME_VERIFICATION`` override its argument.
    The CLI already resolved the flag, that variable and the saved config, in that order.
    The variable holds that result while the SDK reads it, so ``--no-verify`` wins over it.
    """
    if value is None:
        yield
        return
    name = "HOPSWORKS_HOSTNAME_VERIFICATION"
    previous = os.environ.get(name)
    os.environ[name] = str(value)
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = previous


def _only_project(
    host: str,
    api_key: str,
    hostname_verification: bool,
    ca_bundle: str | None = None,
) -> str | None:
    """Name the account's only project; without a terminal the SDK cannot ask which one.

    An account without projects logs in to none, so that its first project can be created from the CLI.
    """
    from hopsworks.cli.config import HopsConfig

    teams = project_teams(
        HopsConfig(
            host=host, api_key=api_key, hostname_verification=hostname_verification
        ),
        ca_bundle=ca_bundle,
    )
    names = sorted((team.get("project") or {}).get("name") or "" for team in teams)
    if not names:
        return None
    if len(names) > 1:
        raise ValueError(
            "Multiple projects available. Pass --project NAME. Choices: "
            + ", ".join(names)
        )
    return names[0]


def project_teams(
    cfg: HopsConfig, ca_bundle: str | None = None
) -> list[dict[str, Any]]:
    """Read account memberships without selecting a project or prompting for one.

    Args:
        cfg: Connection settings for the account.
        ca_bundle: A CA bundle (PEM) to verify the certificate against.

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
        options.update(_external_options(cfg.host or "", cfg.api_key, ca_bundle))
    # The constructor connects immediately, so only the matching close is needed.
    with _hostname_verification_env(cfg.hostname_verification):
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
    ca_bundle: str | None = None,
) -> Project:
    """Run a minimal login to confirm ``api_key_value`` works against ``host``.

    Raises whatever ``hopsworks.login()`` raises on failure so the caller can
    surface a specific error message to the user.

    Args:
        host: Hopsworks host.
        api_key_value: API key to validate.
        project: Optional project to attach to.
        hostname_verification: Whether to verify Hopsworks' TLS certificate.
        ca_bundle: A CA bundle (PEM) to verify the certificate against.

    Returns:
        The authenticated SDK ``Project`` object.
    """
    if not project and not sys.stdin.isatty() and "REST_ENDPOINT" not in os.environ:
        project = _only_project(host, api_key_value, hostname_verification, ca_bundle)
    return login(
        host=host,
        api_key_value=api_key_value,
        project=project,
        hostname_verification=hostname_verification,
        ca_bundle=ca_bundle,
    )
