"""Shared session helpers: resolved config and a memoized SDK ``Project``.

Every subcommand that needs an authenticated SDK connection goes through
``get_project(ctx)`` — it calls ``hopsworks.login()`` at most once per
invocation, caches the result on ``ctx.obj``, and surfaces a clean
``ClickException`` when no credentials are available.
"""

from __future__ import annotations

import urllib.parse
from typing import TYPE_CHECKING, Any

import click
from hopsworks.cli import auth, config, output


if TYPE_CHECKING:
    from hopsworks.project import Project


# Hopsworks' error code for a request the caller's project role may not make.
_PROJECT_ROLE_FORBIDDEN = 150068


def get_config(ctx: click.Context) -> config.HopsConfig:
    """Return the ``HopsConfig`` resolved at the root command.

    Args:
        ctx: Click context.

    Returns:
        The HopsConfig stashed on ``ctx.obj`` by the root command.
    """
    obj: dict[str, Any] = ctx.ensure_object(dict)
    cfg = obj.get("config")
    if cfg is None:
        cfg = config.load()
        obj["config"] = cfg
    return cfg


def require_auth(ctx: click.Context) -> config.HopsConfig:
    """Return the resolved config or raise a clear error if unauthenticated.

    Args:
        ctx: Click context.

    Returns:
        The HopsConfig, guaranteed to have ``is_authenticated()`` true.
    """
    cfg = get_config(ctx)
    if not cfg.is_authenticated() and cfg.on_another_host():
        from hopsworks.cli import auth

        raise click.ClickException(
            f"The saved login is for {cfg.saved_host}, not {auth.connection_host(cfg.host)}. "
            f"Run `hops login --host {cfg.host}`, or give its API key with "
            "--api-key or HOPSWORKS_API_KEY."
        )
    if not cfg.is_authenticated():
        raise click.ClickException(
            "Not authenticated. Run `hops setup` to get started."
        )
    return cfg


def get_project(ctx: click.Context) -> Project:
    """Return an authenticated SDK ``Project``, creating one on first call.

    The ``Project`` is cached on ``ctx.obj`` so that nested command groups
    (for example ``hops fg preview`` calling helpers that themselves want
    the project) do not re-login.

    Args:
        ctx: Click context.

    Returns:
        The authenticated SDK ``Project``.
    """
    obj: dict[str, Any] = ctx.ensure_object(dict)
    if obj.get("project") is not None:
        return obj["project"]
    cfg = require_auth(ctx)
    # In internal mode pass ``internal=True`` so the SDK takes its own
    # endpoint and mounted credential path.
    login = {
        "host": cfg.host or "",
        "api_key_value": cfg.api_key,
        "project": cfg.project,
        "internal": cfg.internal,
        "hostname_verification": cfg.hostname_verification,
    }
    try:
        project = auth.login(**login)
    except Exception as exc:  # noqa: BLE001 - SDK raises a mix of types
        if not _certificates_refused(exc):
            raise click.ClickException(f"Login failed: {exc}") from exc
        # The python engine fetches the project's certificates at login, which
        # a server that predates Observer certificates refuses an Observer; the
        # training engine fetches none, and the REST calls an Observer may make
        # need none.
        try:
            project = auth.login(**login, engine="training")
        except Exception as again:  # noqa: BLE001 - SDK raises a mix of types
            raise click.ClickException(f"Login failed: {again}") from again
    obj["project"] = project
    return project


def no_models_dataset(exc: BaseException) -> bool:
    """Whether the SDK refused a model registry or serving handle because the project has no Models dataset.

    A project made without the Serving service has no Models dataset, and no models, deployments or
    agents either: a listing there is empty.
    """
    from hopsworks_common.client.exceptions import ModelRegistryException  # noqa: PLC0415

    return isinstance(exc, ModelRegistryException) and "No Models dataset exists" in str(exc)


def _certificates_refused(exc: Exception) -> bool:
    """Whether Hopsworks refused the login's request for the project's certificates to the caller's project role."""
    status = getattr(getattr(exc, "response", None), "status_code", None)
    path = urllib.parse.urlparse(str(getattr(exc, "url", ""))).path
    return (
        status == 403
        and getattr(exc, "error_code", None) == _PROJECT_ROLE_FORBIDDEN
        and path.rstrip("/").endswith("/credentials")
    )


def get_feature_store(ctx: click.Context) -> Any:
    """Return the project's feature store; cached alongside the project.

    Args:
        ctx: Click context.

    Returns:
        The feature store object from ``project.get_feature_store()``.
    """
    obj: dict[str, Any] = ctx.ensure_object(dict)
    if obj.get("fs") is not None:
        return obj["fs"]
    project = get_project(ctx)
    fs = project.get_feature_store()
    obj["fs"] = fs
    return fs


def get_accessible_feature_stores(ctx: click.Context) -> list[Any]:
    """Return every feature store the project can access (own + shared).

    Mirrors what the UI lists: the project's own feature store plus any shared
    with it. The own store is placed first so callers can prefer it when a
    feature group name is ambiguous. Cached on ``ctx.obj``.

    Args:
        ctx: Click context.

    Returns:
        A list of feature store objects, own store first, de-duplicated by id.
    """
    obj: dict[str, Any] = ctx.ensure_object(dict)
    if obj.get("all_fs") is not None:
        return obj["all_fs"]
    own = get_feature_store(ctx)
    from hsfs.core.feature_store_api import FeatureStoreApi

    try:
        stores = FeatureStoreApi()._get_all()
    except Exception as exc:  # noqa: BLE001 - degrade to just the project store
        output.warn(
            "Could not list the feature stores shared with this project (%s); "
            "only its own is used.",
            exc,
            always=True,
        )
        stores = [own]
    own_id = getattr(own, "id", None)
    ordered = [own] + [s for s in stores if getattr(s, "id", None) != own_id]
    obj["all_fs"] = ordered
    return ordered
