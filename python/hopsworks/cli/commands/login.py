"""``hops login`` — scripted, flag-based authentication.

Use this when you already have an API key (CI scripts, headless machines
without a browser). For an interactive first-time install, prefer
``hops setup``.
"""

from __future__ import annotations

import click
from hopsworks.cli import auth, config, output, session


@click.command("login")
@click.option("--host", "host_flag", help="Hopsworks host URL.")
@click.option(
    "--api-key",
    "api_key_flag",
    help="API key value. If omitted, you will be prompted.",
)
@click.option("--project", "project_flag", help="Default project to attach to.")
@click.option(
    "--verify/--no-verify",
    "verify_flag",
    default=None,
    help="Verify the Hopsworks TLS certificate; --no-verify skips verification "
    "for self-signed / IP-SAN-mismatched certs. Persisted with --save-key.",
)
@click.option(
    "--save-key/--no-save-key",
    default=True,
    help="Persist the API key to ~/.hops.toml. On by default; use --no-save-key to skip.",
)
@click.pass_context
def login_cmd(
    ctx: click.Context,
    host_flag: str | None,
    api_key_flag: str | None,
    project_flag: str | None,
    verify_flag: bool | None,
    save_key: bool,
) -> None:
    """Authenticate non-interactively with an existing API key.

    The key is validated against the host before it is saved. If validation
    fails, the config file is left untouched so the user can retry.

    Args:
        ctx: Click context with the root connection options.
        host_flag: Value of ``--host``; prompted if neither flag, env, nor config has it.
        api_key_flag: Value of ``--api-key``; prompted with hidden input if absent.
        project_flag: Value of ``--project``; may be None.
        verify_flag: True for ``--verify``, False for ``--no-verify``, None if neither was passed.
        save_key: When True, persist the validated key to ``~/.hops.toml``.
    """
    cfg = session.get_config(ctx)
    if host_flag is not None:
        cfg.host = host_flag
    if api_key_flag is not None:
        cfg.api_key = api_key_flag
    if project_flag is not None:
        cfg.project = project_flag
    if verify_flag is not None:
        cfg.hostname_verification = verify_flag
        cfg.hostname_verification_explicit = True

    if cfg.internal:
        # No external key can be verified here: the SDK always selects the pod
        # connection in the presence of REST_ENDPOINT.
        # A bare login can report
        # the mounted project without writing its identity into an external profile.
        connected = session.get_project(ctx)
        output.success(
            "✓ Connected to %s as %s",
            auth.normalize_host(cfg.host or ""),
            connected.name,
        )
        return

    host = cfg.host or click.prompt("Hopsworks host", default=config.DEFAULT_HOST)
    host = auth.normalize_host(host)
    api_key = cfg.api_key or click.prompt("API key", hide_input=True)
    project = cfg.project or project_flag

    try:
        project_obj = auth.verify(
            host=host,
            api_key_value=api_key,
            project=project,
            hostname_verification=cfg.hostname_verification,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Login failed: {exc}") from exc

    project_name = getattr(project_obj, "name", project or None)

    if save_key:
        cfg.host = host
        cfg.api_key = api_key
        cfg.project = project_name
        config.save(cfg)
        output.info("Saved credentials to %s", config.CONFIG_PATH)

    output.success(
        "✓ Connected to %s as %s",
        host.replace("https://", "").replace("http://", ""),
        project_name or "(no project)",
    )
