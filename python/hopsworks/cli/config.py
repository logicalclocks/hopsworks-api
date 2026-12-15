"""Config file and environment resolution for the ``hops`` CLI.

Config is stored in ``~/.hops.toml`` (Modal-style) under a ``[default]`` table.
Resolution precedence, highest first: CLI flags, ``HOPSWORKS_*`` env vars,
legacy ``REST_ENDPOINT``/``HOPSWORKS_API_KEY``/``PROJECT_NAME`` env vars kept
for back-compat with existing Hopsworks terminal pods, the TOML file, and the
SDK's SaaS key cache at ``~/.{username}_hopsworks_app/.hw_api_key``.

Internal mode is detected when both ``REST_ENDPOINT`` and ``SECRETS_DIR`` are
set. The SDK uses the mounted ``token.jwt`` or, in a serving pod, ``api.key``.
"""

from __future__ import annotations

import contextlib
import dataclasses
import logging
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any


if sys.version_info >= (3, 11):
    import tomllib
else:  # pragma: no cover - 3.10 path
    import tomli as tomllib

import click
import tomli_w


if TYPE_CHECKING:
    from collections.abc import Iterator


_logger = logging.getLogger(__name__)

DEFAULT_HOST = "https://eu-west.cloud.hopsworks.ai"
CONFIG_PATH = Path.home() / ".hops.toml"
LEGACY_YAML_PATH = Path.home() / ".hops" / "config"
# What a saved login holds for its own cluster, never to be sent to another host.
_CLUSTER_FIELDS = (
    "api_key",
    "api_key_name",
    "project",
    "project_id",
    "feature_store_id",
)


@dataclasses.dataclass
class HopsConfig:
    """Resolved CLI configuration for a single invocation.

    Fields are populated by ``load()`` from the precedence chain documented at
    module level.
    The ``internal`` flag is set when the process is running inside a Hopsworks
    pod and the SDK reads its mounted credentials.
    The ``hostname_verification`` flag mirrors the SDK's
    ``hopsworks.login(hostname_verification=...)`` argument: ``True`` verifies
    the Hopsworks TLS certificate, ``False`` (the default) skips verification so
    a cluster serving a self-signed or IP-SAN-mismatched certificate is reachable.
    ``hostname_verification_explicit`` records whether that value came from a real
    source (CLI flag, ``HOPSWORKS_HOSTNAME_VERIFICATION``, or the saved config)
    rather than the default. ``hops sql`` reads it to verify the Trino coordinator
    by default while still honouring an explicit ``--no-verify``; the REST/login
    path always uses ``hostname_verification`` directly and stays off by default.
    ``saved_host`` is the host of the saved login, and ``saved`` holds its values of the fields no flag or environment variable set; they apply while the host in use is ``saved_host``.
    ``saved_hostname_verification`` is the setting ``save()`` writes when it is on: the saved one, or the one ``hops login`` was given.
    The environment and the root flag change ``hostname_verification`` for one run only.
    """

    host: str | None = None
    api_key: str | None = None
    api_key_name: str | None = None
    project: str | None = None
    project_id: int | None = None
    feature_store_id: int | None = None
    jwt_token: str | None = None
    internal: bool = False
    hostname_verification: bool = False
    hostname_verification_explicit: bool = False
    saved_hostname_verification: bool | None = None
    saved_host: str | None = None
    saved: dict[str, Any] = dataclasses.field(default_factory=dict)

    def use_host(self, host: str | None) -> None:
        """Point at ``host``, without the saved login's key, project and ids when the login is another cluster's.

        A key, project or id given by a flag or the environment is kept.

        Args:
            host: The host to use.
        """
        self.host = host
        another = self.on_another_host()
        for name, value in self.saved.items():
            setattr(self, name, None if another else value)

    def on_another_host(self) -> bool:
        """Whether the host in use is not the saved login's.

        Returns:
            True when both are set and name different clusters.
        """
        from hopsworks.cli import auth

        if not self.host or not self.saved_host:
            return False
        try:
            saved_endpoint = auth._endpoint(self.saved_host)
        except (click.BadParameter, ValueError):
            # Older versions could save a malformed host. Its credentials have no known destination.
            return True
        return auth._connection_endpoint(self.host) != saved_endpoint

    def override(self, name: str, value: Any) -> None:
        """Set the field ``name`` from a flag or the environment, so it is no longer the saved login's.

        Args:
            name: The field.
            value: Its value.
        """
        setattr(self, name, value)
        self.saved.pop(name, None)

    def mode(self) -> str:
        """Describe which auth mode the CLI is operating in.

        Returns:
            ``"internal"`` when running inside a Hopsworks pod, else ``"external"``.
        """
        return "internal" if self.internal else "external"

    def is_authenticated(self) -> bool:
        """Check whether enough credentials are available to call ``hopsworks.login()``.

        Internal mode counts as authenticated regardless of cached fields:
        the SDK will use ``REST_ENDPOINT`` and the mounted JWT or API key
        when invoked without external credentials. External mode
        needs both ``host`` and a non-empty API key.

        Returns:
            True when the SDK can reach a usable login configuration.
        """
        if self.internal:
            return True
        if not self.host:
            return False
        return bool(self.api_key)


def _detect_internal() -> tuple[bool, str | None]:
    """Detect the in-pod internal mode and return ``(is_internal, jwt_or_none)``.

    Mirrors the Go CLI's ``config.Load()`` detection so existing terminal pods
    keep working without change.
    """
    if not os.environ.get("REST_ENDPOINT"):
        return False, None
    secrets_dir = os.environ.get("SECRETS_DIR")
    if not secrets_dir:
        return False, None
    token_path = Path(secrets_dir) / "token.jwt"
    try:
        return True, token_path.read_text(encoding="utf-8").strip()
    except OSError:
        return True, None


def _try_lock(fd: int) -> bool:
    """Take the operating system's lock on `fd` without waiting; False when another process holds it."""
    try:
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


@contextlib.contextmanager
def _locked(wait: float = 10.0) -> Iterator[None]:
    """Hold the config file's lock, so one read-modify-replace of it ends before the next one reads it.

    The lock is the operating system's lock on a file next to the config file, so it ends with the process holding it.

    Args:
        wait: How many seconds to wait for another writer.

    Raises:
        click.ClickException: Another writer held the lock for longer than `wait`.
    """
    lock = CONFIG_PATH.with_name(CONFIG_PATH.name + ".lock")
    fd = os.open(lock, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        deadline = time.monotonic() + wait
        while not _try_lock(fd):
            if time.monotonic() > deadline:
                raise click.ClickException(
                    f"{lock} is held by another hops command; try again"
                )
            time.sleep(0.05)
        try:
            yield
        finally:
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    finally:
        os.close(fd)


def _write_toml(content: dict[str, Any]) -> None:
    """Replace the config file with ``content``, readable by its owner alone.

    The file is created aside, with mode 0o600 and a name no other writer uses, and renamed over the old one.
    So the key is never readable by others, even when the old file was.
    Hold `_locked` from reading the file until this returns, or a concurrent update is lost.
    """
    fd, tmp = tempfile.mkstemp(
        dir=CONFIG_PATH.parent, prefix=f"{CONFIG_PATH.name}.", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "wb") as f:
            tomli_w.dump(content, f)
        os.replace(tmp, CONFIG_PATH)
    except BaseException:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(tmp)
        raise


def _read_toml(path: Path) -> dict[str, Any]:
    try:
        with path.open("rb") as f:
            return tomllib.load(f)
    except FileNotFoundError:
        return {}
    except (OSError, tomllib.TOMLDecodeError) as exc:
        _logger.warning("Could not read %s: %s", path, exc)
        return {}


def _migrate_legacy_yaml() -> dict[str, Any]:
    """Convert a Go-CLI ``~/.hops/config`` YAML into TOML on first run.

    We only perform the migration once and only when the TOML file is absent so
    that users who deliberately pruned their config do not get it resurrected.
    We do not require PyYAML because the file's schema is trivially
    hand-parseable — a few top-level ``key: value`` pairs.
    """
    if CONFIG_PATH.exists() or not LEGACY_YAML_PATH.exists():
        return {}

    data: dict[str, Any] = {}
    try:
        for raw in LEGACY_YAML_PATH.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or ":" not in line:
                continue
            key, _, value = line.partition(":")
            value = value.strip().strip('"').strip("'")
            if not value:
                continue
            if value.isdigit():
                data[key.strip()] = int(value)
            else:
                data[key.strip()] = value
    except OSError as exc:
        _logger.warning("Could not migrate %s: %s", LEGACY_YAML_PATH, exc)
        return {}

    remapped = {
        "host": data.get("host"),
        "api_key": data.get("api_key"),
        "project": data.get("project"),
        "project_id": data.get("project_id"),
        "feature_store_id": data.get("feature_store_id"),
    }
    remapped = {k: v for k, v in remapped.items() if v is not None}
    if remapped:
        try:
            save(HopsConfig(**remapped))
            sys.stderr.write(
                f"Migrated {LEGACY_YAML_PATH} -> {CONFIG_PATH}. "
                "You can safely delete the old file.\n"
            )
        except OSError as exc:
            _logger.warning("Could not write migrated config: %s", exc)
    return remapped


def _env_truthy(value: str | None) -> bool:
    """Parse a ``HOPSWORKS_HOSTNAME_VERIFICATION``-style env string into a bool.

    Mirrors the parsing in ``hopsworks.login`` so the CLI and the SDK agree on
    which values count as enabled.

    Args:
        value: Raw environment-variable string, or None when unset.

    Returns:
        True when the string is one of ``true``/``1``/``y``/``yes`` (case-insensitive).
    """
    return (value or "").strip().lower() in ("true", "1", "y", "yes")


def load(
    flag_host: str | None = None,
    flag_api_key: str | None = None,
    flag_project: str | None = None,
    flag_hostname_verification: bool | None = None,
    profile: str = "default",
) -> HopsConfig:
    """Resolve configuration from flags, environment, and ``~/.hops.toml``.

    Args:
        flag_host: Value of the ``--host`` CLI flag, if set.
        flag_api_key: Value of the ``--api-key`` CLI flag, if set.
        flag_project: Value of the ``--project`` CLI flag, if set.
        flag_hostname_verification: Value of the ``--verify/--no-verify`` CLI flag, or None when neither was passed.
        profile: TOML table to read from; defaults to ``default``.

    Returns:
        A fully-resolved ``HopsConfig``. Fields may still be ``None`` when the
        user has not yet run ``hops setup`` — callers should check
        ``is_authenticated()`` before attempting SDK calls.
    """
    internal, jwt = _detect_internal()
    cfg = HopsConfig(internal=internal, jwt_token=jwt)

    if internal:
        cfg.host = os.environ.get("REST_ENDPOINT") or None
        cfg.project = os.environ.get("PROJECT_NAME") or None
        project_id = os.environ.get("HOPSWORKS_PROJECT_ID")
        if project_id and project_id.isdigit():
            cfg.project_id = int(project_id)
        return _apply_overrides(
            cfg, flag_host, flag_api_key, flag_project, flag_hostname_verification
        )

    _migrate_legacy_yaml()
    file_data = _read_toml(CONFIG_PATH).get(profile, {})
    if isinstance(file_data, dict):
        cfg.host = file_data.get("host") or None
        cfg.api_key = file_data.get("api_key") or None
        cfg.api_key_name = file_data.get("api_key_name") or None
        cfg.project = file_data.get("project") or None
        cfg.project_id = file_data.get("project_id")
        cfg.feature_store_id = file_data.get("feature_store_id")
        cfg.saved_host = cfg.host
        cfg.saved = {
            name: getattr(cfg, name)
            for name in _CLUSTER_FIELDS
            if getattr(cfg, name) is not None
        }
        if "hostname_verification" in file_data:
            cfg.hostname_verification = bool(file_data.get("hostname_verification"))
            cfg.hostname_verification_explicit = True
            cfg.saved_hostname_verification = cfg.hostname_verification

    env_host = os.environ.get("HOPSWORKS_HOST") or os.environ.get("REST_ENDPOINT")
    env_api_key = os.environ.get("HOPSWORKS_API_KEY")
    env_project = os.environ.get("HOPSWORKS_PROJECT") or os.environ.get("PROJECT_NAME")
    env_project_id = os.environ.get("HOPSWORKS_PROJECT_ID")

    if env_host:
        cfg.host = env_host
    if env_api_key:
        cfg.override("api_key", env_api_key)
    if env_project:
        cfg.override("project", env_project)
    if env_project_id and env_project_id.isdigit():
        cfg.override("project_id", int(env_project_id))

    cfg = _apply_overrides(
        cfg, flag_host, flag_api_key, flag_project, flag_hostname_verification
    )
    cfg.use_host(cfg.host)
    return cfg


def _apply_overrides(
    cfg: HopsConfig,
    flag_host: str | None,
    flag_api_key: str | None,
    flag_project: str | None,
    flag_hostname_verification: bool | None = None,
) -> HopsConfig:
    if flag_host:
        cfg.host = flag_host
    if flag_api_key:
        cfg.override("api_key", flag_api_key)
    if flag_project:
        cfg.override("project", flag_project)
    # Hostname verification precedence: CLI flag > HOPSWORKS_HOSTNAME_VERIFICATION
    # env var > saved file value > default (off).
    # The env var is applied here (not only in the external branch) so it is
    # honoured in internal mode too, matching the SDK, which reads it regardless.
    env_hv = os.environ.get("HOPSWORKS_HOSTNAME_VERIFICATION")
    if env_hv is not None:
        cfg.hostname_verification = _env_truthy(env_hv)
        cfg.hostname_verification_explicit = True
    if flag_hostname_verification is not None:
        cfg.hostname_verification = flag_hostname_verification
        cfg.hostname_verification_explicit = True
    return cfg


def save(cfg: HopsConfig, profile: str = "default") -> None:
    """Atomically write ``cfg`` into ``~/.hops.toml`` under ``[profile]``.

    The file is written with mode ``0600`` because it holds an API key.
    We preserve other profiles so that a user with multiple hosts configured
    only sees the selected one updated.

    Args:
        cfg: The config object to persist.
        profile: TOML table to write into.
    """
    from hopsworks.cli import auth

    values = {
        "host": auth.connection_host(cfg.host) if cfg.host else None,
        "api_key": cfg.api_key,
        "api_key_name": cfg.api_key_name,
        "project": cfg.project,
        "project_id": cfg.project_id,
        "feature_store_id": cfg.feature_store_id,
        # Written only when on: off is the default, and a saved false would count as an explicit choice of it.
        "hostname_verification": cfg.saved_hostname_verification or None,
    }
    with _locked():
        existing = _read_toml(CONFIG_PATH)
        existing[profile] = {
            key: value for key, value in values.items() if value is not None
        }
        _write_toml(existing)


def clear(profile: str = "default") -> None:
    """Delete ``[profile]`` from the config file; drop the file if it becomes empty.

    Args:
        profile: TOML table to remove.
    """
    with _locked():
        existing = _read_toml(CONFIG_PATH)
        if profile in existing:
            del existing[profile]
        if not existing:
            CONFIG_PATH.unlink(missing_ok=True)
            return
        _write_toml(existing)
