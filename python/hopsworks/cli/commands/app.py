"""``hops app`` — Python app lifecycle.

Wraps the SDK's ``project.get_app_api()``: list, info, create, start, redeploy,
stop, delete, plus a convenience ``url`` that prints the public serving URL.
App scripts can either live in HopsFS or in a Git repository. File-backed
Streamlit apps use ``--path``; git-backed Streamlit apps use ``--git-url`` and
``--entrypoint-script``; custom apps use ``--entrypoint-command``. Use
``--app-base-path`` to mount the app at ``/`` or a subpath like ``/myapp``,
and ``--readiness-probe-path`` to override the readiness probe when needed.
Apps get the project's online feature store database by default (created on
demand at start, ``MYSQL_*`` env vars injected); pass ``--no-db-access`` to opt
out. When Trino is enabled, every app also gets the ``TRINO_*`` env vars for the
offline tables, independently of that flag.
App metadata can also carry monitoring config (``enabled`` plus optional
``routes`` with ``path`` and ``matchType``), and ``hops app info`` prints the
monitoring state and route list when it is present. Legacy apps that still
depend on ``APP_BASE_URL_PATH`` should be migrated to ``Root routing`` in the
app settings UI once the app code no longer needs the legacy prefix behavior.
"""

from __future__ import annotations

import inspect
from typing import Any

import click
from hopsworks.cli import output, session
from hopsworks.cli.commands.agent import _llm_pick
from hopsworks_common.client.exceptions import JobExecutionException, RestAPIError


@click.group("app")
def app_group() -> None:
    """Python app commands."""


@app_group.command("list")
@click.pass_context
def app_list(ctx: click.Context) -> None:
    """List every app in the active project.

    Args:
        ctx: Click context.
    """
    apps = _get_app_api(ctx)
    try:
        items = apps.get_apps()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list apps: {exc}") from exc

    rows = []
    for a in items or []:
        rows.append(
            [
                _app_job_id(a),
                getattr(a, "name", "?"),
                getattr(a, "state", "-"),
                "yes" if getattr(a, "serving", False) else "no",
                getattr(a, "environment_name", None) or "-",
            ]
        )
    output.print_table(["ID", "NAME", "STATE", "SERVING", "ENVIRONMENT"], rows)


@app_group.command("info")
@click.argument("name")
@click.pass_context
def app_info(ctx: click.Context, name: str) -> None:
    """Show details for a single app.

    Args:
        ctx: Click context.
        name: App name.
    """
    a = _get_app(ctx, name)
    if output.JSON_MODE:
        output.print_json(_app_to_dict(a))
        return

    rows = [
        ["ID", _app_job_id(a)],
        ["Name", getattr(a, "name", "?")],
        ["Type", getattr(a, "app_kind", "-")],
        ["Source", _app_source(a)],
        ["State", getattr(a, "state", "-")],
        ["Serving", "yes" if getattr(a, "serving", False) else "no"],
        ["Environment", getattr(a, "environment_name", None) or "-"],
        ["Memory (MB)", getattr(a, "memory_requested", None) or "-"],
        ["Cores", getattr(a, "cpu_requested", None) or "-"],
        ["Path", getattr(a, "app_path", None) or "-"],
        ["Port", getattr(a, "app_port", None) or "-"],
        ["Git URL", getattr(a, "git_url", None) or "-"],
        ["Git provider", getattr(a, "git_provider", None) or "-"],
        [
            "Git branch",
            getattr(a, "git_branch", None) or getattr(a, "latest_branch", None) or "-",
        ],
        ["Auto-redeploy", _auto_redeploy_text(a)],
        ["Latest commit", getattr(a, "latest_commit", None) or "-"],
        ["Entrypoint script", getattr(a, "entrypoint_script", None) or "-"],
        ["Entrypoint", getattr(a, "entrypoint_command", None) or "-"],
        ["App base path", getattr(a, "app_base_path", None) or "-"],
        ["Routing", _routing_text(a)],
        ["Readiness", getattr(a, "readiness_probe_path", None) or "Default"],
        ["Database access", "Yes" if getattr(a, "db_access", True) else "No"],
        ["Agent traces", "Kept" if getattr(a, "agent_tracing", False) else "Off"],
        ["Scale to zero when idle", _idle_text(a)],
        ["Monitoring", _monitoring_state_text(a)],
        ["Monitoring routes", _monitoring_routes_text(a)],
        ["Description", getattr(a, "description", None) or "-"],
        ["URL", getattr(a, "app_url", None) or "-"],
        ["Public link", "on" if getattr(a, "public_access", False) else "off"],
    ]
    output.print_table(["FIELD", "VALUE"], rows)


@app_group.command("url")
@click.argument("name")
@click.pass_context
def app_url(ctx: click.Context, name: str) -> None:
    """Print the public serving URL of a running app.

    Exits non-zero with a clear message when the app is not serving yet,
    so this composes cleanly in shell pipelines.

    Args:
        ctx: Click context.
        name: App name.
    """
    a = _get_app(ctx, name)
    url = getattr(a, "app_url", None)
    if not url:
        raise click.ClickException(
            f"App '{name}' has no URL yet (state={getattr(a, 'state', '-')}, "
            f"serving={getattr(a, 'serving', False)})."
        )
    if output.JSON_MODE:
        output.print_json({"url": url})
    else:
        click.echo(url)


@app_group.command("logs")
@click.argument("name")
@click.option(
    "--stream",
    type=click.Choice(["stdout", "stderr", "both"]),
    default="both",
    show_default=True,
    help="Which stream to print.",
)
@click.pass_context
def app_logs(ctx: click.Context, name: str, stream: str) -> None:
    """Print the logs of the app's latest execution.

    A running app's logs are read from its pod: the last 1000 lines, stdout
    and stderr interleaved, printed as stdout. A stopped app's are the stdout
    and stderr files archived for the execution.

    Args:
        ctx: Click context.
        name: App name.
        stream: Which stream(s) to print: ``stdout``, ``stderr``, or ``both``.
    """
    a = _get_app(ctx, name)

    try:
        logs = a.get_logs()
    except JobExecutionException as exc:
        # No execution, or a running app whose pod could not be read.
        raise click.ClickException(
            f"{exc} The live logs are in the Hopsworks UI: {a.get_url()}"
        ) from exc
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(
            f"Could not read logs for app '{name}': {exc}"
        ) from exc

    if output.JSON_MODE:
        output.print_json(logs if stream == "both" else {stream: logs.get(stream, "")})
        return

    if stream in ("stdout", "both"):
        click.echo("=== stdout ===")
        click.echo(logs.get("stdout") or "(empty)")
    if stream in ("stderr", "both"):
        click.echo("=== stderr ===")
        click.echo(logs.get("stderr") or "(empty)")


@app_group.command("create")
@click.argument("name")
@click.option(
    "--path",
    "app_path",
    help=(
        "HopsFS path to the app file (required for Streamlit apps; optional "
        "for custom apps)."
    ),
)
@click.option(
    "--app-kind",
    type=click.Choice(
        ["STREAMLIT", "FLASK", "GRADIO", "NODEJS", "CUSTOM"], case_sensitive=False
    ),
    default="STREAMLIT",
    show_default=True,
    help="App type to create.",
)
@click.option(
    "--entrypoint-command",
    default=None,
    help="Startup command for custom apps.",
)
@click.option(
    "--app-port",
    type=int,
    default=None,
    help="Port the app listens on, for every kind but STREAMLIT.",
)
@click.option(
    "--git-url",
    default=None,
    help="Git repository URL to clone on every app start.",
)
@click.option(
    "--git-provider",
    type=click.Choice(["GitHub", "GitLab", "BitBucket"], case_sensitive=False),
    default=None,
    help="Git provider for git-backed apps.",
)
@click.option(
    "--git-branch",
    default=None,
    help="Optional Git branch to clone.",
)
@click.option(
    "--git-auto-redeploy",
    is_flag=True,
    default=False,
    help="Roll the app to the branch HEAD whenever a new commit is pushed.",
)
@click.option(
    "--entrypoint-script",
    default=None,
    help="App file relative to the repository root, for Git repository apps of every kind but CUSTOM.",
)
@click.option(
    "--app-base-path",
    default=None,
    help="Public mount path for the app, for example / or /myapp.",
)
@click.option(
    "--readiness-probe-path",
    default=None,
    help="Optional readiness probe path override.",
)
@click.option(
    "--db-access/--no-db-access",
    default=True,
    show_default=True,
    help=(
        "Give the app access to the project's online feature store database: "
        "create it on demand at start and inject the MYSQL_* env vars. Trino access "
        "to the offline tables (TRINO_*) does not depend on this flag."
    ),
)
@click.option(
    "--agent-tracing/--no-agent-tracing",
    default=None,
    help=(
        "Keep the spans the app's agent exports with OpenTelemetry in the project's agent "
        "trace feature groups, through the collector agent deployments get. Unset: on for a "
        "python-agent-pipeline environment, off for others."
    ),
)
@click.option(
    "--idle-scale-to-zero/--no-idle-scale-to-zero",
    default=None,
    help=(
        "Scale the app to zero when idle: the pod goes away after a quiet period and "
        "comes back on the next request. On by default wherever the cluster has KEDA; "
        "--no-idle-scale-to-zero keeps the app always on."
    ),
)
@click.option(
    "--idle-cooldown-seconds",
    type=int,
    default=None,
    help="Seconds without a request before an idle app scales to zero (cluster default: 21600, six hours). Turns the option on.",
)
@click.option(
    "--cold-start-timeout-seconds",
    type=int,
    default=None,
    help="Seconds the first request waits for an idle app to wake (backend default and ceiling: the cluster's). Turns the option on.",
)
@click.option(
    "--description",
    default=None,
    help="Optional app description.",
)
@click.option(
    "--environment",
    default="python-app-pipeline",
    show_default=True,
    help="Python environment name backing the app.",
)
@click.option(
    "--memory", type=int, default=2048, show_default=True, help="Memory in MB."
)
@click.option("--cores", type=float, default=1.0, show_default=True, help="CPU cores.")
@click.option(
    "--llm",
    metavar="default|SOURCE:ID",
    callback=lambda _ctx, _param, value: _llm_pick(value),
    help="The model of the project's LLM gateway the app's code gets in "
    "HOPSWORKS_LLM_MODEL: 'default' for the project default model, or SOURCE:ID "
    "of a model ModelServing.get_llm_models() lists (PROJECT:<deployment>, "
    "SHARED:<project>/<deployment>, EXTERNAL:<provider>/<model>). When omitted, the "
    "app follows the project default.",
)
@click.option(
    "--semantic-access",
    is_flag=True,
    help="Let the app query the semantic layer as the member who sends each request: "
    "the proxy puts a token of theirs in the X-Hopsworks-User-Token header, to which the "
    "app binds the semantic project with for_member. A public-link visitor and a "
    "Streamlit app get none. Only a Data owner of the project can turn it on.",
)
@click.option(
    "--start",
    is_flag=True,
    help="Start the app immediately after creation (blocks until serving).",
)
@click.option(
    "--overwrite",
    is_flag=True,
    help="Replace the app or job of the same name instead of refusing to create the app.",
)
@click.pass_context
def app_create(
    ctx: click.Context,
    name: str,
    app_path: str | None,
    app_kind: str,
    entrypoint_command: str | None,
    app_port: int | None,
    git_url: str | None,
    git_provider: str | None,
    git_branch: str | None,
    git_auto_redeploy: bool,
    entrypoint_script: str | None,
    app_base_path: str | None,
    readiness_probe_path: str | None,
    db_access: bool,
    agent_tracing: bool | None,
    idle_scale_to_zero: bool | None,
    idle_cooldown_seconds: int | None,
    cold_start_timeout_seconds: int | None,
    description: str | None,
    environment: str,
    memory: int,
    cores: float,
    llm: dict[str, str] | None,
    semantic_access: bool,
    start: bool,
    overwrite: bool,
) -> None:
    """Create a new app.

    Monitoring is enabled by default in the backend. Route filters are optional
    and narrow the traffic counted by Envoy.

    Args:
        ctx: Click context.
        name: App name.
        app_path: HopsFS path to the app script.
        app_kind: App type.
        entrypoint_command: Startup command for custom apps.
        app_port: Port the app listens on, for every kind but Streamlit.
        git_url: Git repository URL for git-backed apps.
        git_provider: Git provider for git-backed apps.
        git_branch: Optional Git branch.
        git_auto_redeploy: Roll the app to the branch HEAD on new commits.
        entrypoint_script: App file relative to the repository root, for git apps of every kind but custom.
        app_base_path: Public mount path for the app.
        readiness_probe_path: Optional readiness probe path override.
        db_access: Whether the app gets the project's online feature store
            database (MYSQL_*). Trino access (TRINO_*) does not depend on it.
        agent_tracing: Whether the app's agent spans are kept; None leaves it to the environment.
        idle_scale_to_zero: Scale the app to zero when idle and wake it on the next request;
            None leaves the choice to the cluster (on wherever it has KEDA).
        idle_cooldown_seconds: Quiet seconds before an idle app scales to zero.
        cold_start_timeout_seconds: Seconds the first request waits for the app to wake.
        description: Optional app description.
        environment: Python environment name.
        memory: Memory in MB.
        cores: CPU cores.
        llm: The model of the project's LLM gateway the app's code gets, or None to follow the project default.
        semantic_access: Whether the app gets each member's semantic layer token with their requests; only a Data owner can turn it on.
        start: When True, start the app and wait for serving.
        overwrite: When True, replace the app or job of the same name
            instead of refusing to create the app.
    """
    app_kind = app_kind.upper()
    git_repo_app = bool(git_url)
    # Every kind but CUSTOM is launched from its app file with a command the backend generates.
    if app_kind != "CUSTOM":
        label = app_kind.capitalize() if app_kind != "NODEJS" else "Node.js"
        if entrypoint_command:
            raise click.ClickException(
                f"{label} apps do not accept --entrypoint-command."
            )
        if git_repo_app:
            if not git_provider:
                raise click.ClickException(
                    f"{label} Git repository apps require --git-provider."
                )
            if not entrypoint_script:
                raise click.ClickException(
                    f"{label} Git repository apps require --entrypoint-script."
                )
        elif not app_path:
            raise click.ClickException(f"{label} apps require --path.")
        elif entrypoint_script:
            raise click.ClickException(
                "--entrypoint-script is only supported for Git repository apps."
            )
    else:
        if not entrypoint_command:
            raise click.ClickException("Custom apps require --entrypoint-command.")
        if git_repo_app and not git_provider:
            raise click.ClickException("Git repository apps require --git-provider.")
        if entrypoint_script:
            raise click.ClickException(
                "--entrypoint-script is only supported for Git repository apps of the other kinds."
            )

    apps = _get_app_api(ctx)
    create_kwargs: dict[str, Any] = {
        "name": name,
        "app_kind": app_kind,
        "environment": environment,
        "memory": memory,
        "cores": cores,
    }
    if description is not None:
        create_kwargs["description"] = description
    if app_path is not None:
        create_kwargs["app_path"] = app_path
    if entrypoint_command is not None:
        create_kwargs["entrypoint_command"] = entrypoint_command
    if app_port is not None:
        create_kwargs["app_port"] = app_port
    if git_url is not None:
        create_kwargs["git_url"] = git_url
    if git_provider is not None:
        create_kwargs["git_provider"] = git_provider
    if git_branch is not None:
        create_kwargs["git_branch"] = git_branch
    if git_auto_redeploy:
        create_kwargs["git_auto_redeploy"] = True
    if entrypoint_script is not None:
        create_kwargs["entrypoint_script"] = entrypoint_script
    if app_base_path is not None:
        create_kwargs["app_base_path"] = app_base_path
    if readiness_probe_path is not None:
        create_kwargs["readiness_probe_path"] = readiness_probe_path
    if not db_access:
        create_kwargs["db_access"] = False
    if agent_tracing is not None:
        create_kwargs["agent_tracing"] = agent_tracing
    has_idle_timeouts = (
        idle_cooldown_seconds is not None or cold_start_timeout_seconds is not None
    )
    if idle_scale_to_zero is False and has_idle_timeouts:
        raise click.ClickException(
            "--idle-cooldown-seconds and --cold-start-timeout-seconds cannot go with --no-idle-scale-to-zero."
        )
    if idle_scale_to_zero is not None:
        create_kwargs["idle_scale_to_zero"] = idle_scale_to_zero
    if idle_cooldown_seconds is not None:
        create_kwargs["idle_cooldown_seconds"] = idle_cooldown_seconds
    if cold_start_timeout_seconds is not None:
        create_kwargs["cold_start_timeout_seconds"] = cold_start_timeout_seconds
    # The project default is what an app follows without a pick, so only another model is sent.
    if llm is not None and llm["source"] != "DEFAULT":
        create_kwargs["llm"] = llm
    if semantic_access:
        create_kwargs["semantic_access"] = True
    if overwrite:
        create_kwargs["overwrite"] = True
    create_kwargs = _accepted_kwargs(apps.create_app, create_kwargs)
    try:
        a = apps.create_app(**create_kwargs)
    except Exception as exc:  # noqa: BLE001
        message = f"Could not create app: {exc}"
        if isinstance(exc, RestAPIError) and exc.response.status_code == 412:
            message += "\n--overwrite replaces the app or job of that name."
        raise click.ClickException(message) from exc

    output.success("✓ Created app %s", getattr(a, "name", name))
    if start:
        _start(a)


@app_group.command("start")
@click.argument("name")
@click.option(
    "--no-wait",
    is_flag=True,
    help="Return immediately after submission; do not wait for serving.",
)
@click.pass_context
def app_start(ctx: click.Context, name: str, no_wait: bool) -> None:
    """Start an app.

    Blocks until the app is ``serving`` unless ``--no-wait`` is set.

    Args:
        ctx: Click context.
        name: App name.
        no_wait: Skip the wait-for-serving loop.
    """
    a = _get_app(ctx, name)
    _start(a, await_serving=not no_wait)


@app_group.command("redeploy")
@click.argument("name")
@click.option(
    "--no-wait",
    is_flag=True,
    help="Return immediately after submission; do not wait for serving.",
)
@click.pass_context
def app_redeploy(ctx: click.Context, name: str, no_wait: bool) -> None:
    """Redeploy a running app.

    Blocks until the app is ``serving`` unless ``--no-wait`` is set.

    Args:
        ctx: Click context.
        name: App name.
        no_wait: Skip the wait-for-serving loop.
    """
    a = _get_app(ctx, name)
    _redeploy(a, await_serving=not no_wait)


@app_group.command("stop")
@click.argument("name")
@click.pass_context
def app_stop(ctx: click.Context, name: str) -> None:
    """Stop a running app.

    Args:
        ctx: Click context.
        name: App name.
    """
    a = _get_app(ctx, name)
    try:
        a.stop()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Stop failed: {exc}") from exc
    output.success("✓ Stopped app %s", name)


@app_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation prompt.")
@click.option(
    "--force", is_flag=True, help="Stop the app first if it is still running."
)
@click.pass_context
def app_delete(ctx: click.Context, name: str, yes: bool, force: bool) -> None:
    """Delete an app.

    Args:
        ctx: Click context.
        name: App name.
        yes: Skip confirmation when True.
        force: Stop the app first if still running.
    """
    a = _get_app(ctx, name)
    if not yes and not output.JSON_MODE:
        click.confirm(f"Delete app '{name}'?", abort=True)
    if force:
        import contextlib

        with contextlib.suppress(Exception):
            a.stop()
    try:
        a.delete()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Delete failed: {exc}") from exc
    output.success("✓ Deleted app %s", name)


def _accepted_kwargs(fn: Any, kwargs: dict[str, Any]) -> dict[str, Any]:
    """Drop kwargs the callable's signature rejects, warning on each.

    Guards ``hops app create`` against CLI/SDK drift: a deployed SDK older than
    this CLI may not accept newer create_app params (app_kind,
    entrypoint_command, app_port, git_*). A ``**kwargs`` signature accepts
    everything, so nothing is dropped.
    """
    try:
        params = inspect.signature(fn).parameters.values()
    except (TypeError, ValueError):
        return kwargs
    if any(p.kind == p.VAR_KEYWORD for p in params):
        return kwargs
    accepted = {p.name for p in params}
    dropped = [k for k in kwargs if k not in accepted]
    if dropped:
        output.warn(
            "Installed SDK's create_app does not accept %s; ignoring "
            "(CLI/SDK version drift).",
            ", ".join(dropped),
        )
    return {k: v for k, v in kwargs.items() if k in accepted}


def _get_app_api(ctx: click.Context) -> Any:
    project = session.get_project(ctx)
    return project.get_app_api()


def _get_app(ctx: click.Context, name: str) -> Any:
    apps = _get_app_api(ctx)
    try:
        a = apps.get_app(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"App '{name}' not found: {exc}") from exc
    if a is None:
        raise click.ClickException(f"App '{name}' not found.")
    return a


def _start(a: Any, await_serving: bool = True) -> None:
    try:
        a.run(await_serving=await_serving)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Start failed: {exc}") from exc
    url = getattr(a, "app_url", None)
    state = getattr(a, "state", "-")
    serving = getattr(a, "serving", False)
    output.success(
        "✓ Started app %s (state=%s, serving=%s)",
        getattr(a, "name", "?"),
        state,
        "yes" if serving else "no",
    )
    if url:
        click.echo(url)


def _redeploy(a: Any, await_serving: bool = True) -> None:
    try:
        a.redeploy(await_serving=await_serving)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Redeploy failed: {exc}") from exc
    url = getattr(a, "app_url", None)
    state = getattr(a, "state", "-")
    serving = getattr(a, "serving", False)
    output.success(
        "✓ Redeployed app %s (state=%s, serving=%s)",
        getattr(a, "name", "?"),
        state,
        "yes" if serving else "no",
    )
    if url:
        click.echo(url)


def _monitoring_config(a: Any) -> dict[str, Any]:
    """The app's monitoring config as the SDK decamelized it; empty from servers that send none."""
    return a._monitoring_config or {}


def _monitoring_enabled(a: Any) -> bool:
    # The backend monitors an app unless its config turns monitoring off.
    return _monitoring_config(a).get("enabled") is not False


def _monitoring_routes(a: Any) -> list[dict[str, str | None]]:
    return [
        {"path": route["path"], "matchType": route.get("match_type")}
        for route in _monitoring_config(a).get("routes") or []
        if route.get("path")
    ]


def _monitoring_state_text(a: Any) -> str:
    return "enabled" if _monitoring_enabled(a) else "disabled"


def _monitoring_routes_text(a: Any) -> str:
    if not _monitoring_enabled(a):
        return "-"
    routes = _monitoring_routes(a)
    if not routes:
        return "default ignored paths"
    parts = []
    for route in routes:
        text = route["path"]
        if route["matchType"]:
            text = f"{text} ({route['matchType']})"
        parts.append(text)
    return ", ".join(parts)


def _app_job_id(app: Any) -> int | None:
    """Return the ID of the backing job identified by the Apps API."""
    return vars(app).get("_job_id") or getattr(app, "id", None)


def _app_to_dict(a: Any) -> dict[str, Any]:
    source = _app_source(a)
    routes = _monitoring_routes(a)
    return {
        "id": _app_job_id(a),
        "name": getattr(a, "name", None),
        "app_kind": getattr(a, "app_kind", None),
        "source": source,
        "state": getattr(a, "state", None),
        "serving": bool(getattr(a, "serving", False)),
        "environment": getattr(a, "environment_name", None),
        "memory": getattr(a, "memory_requested", None),
        "cores": getattr(a, "cpu_requested", None),
        "app_path": getattr(a, "app_path", None),
        "app_port": getattr(a, "app_port", None),
        "git_url": getattr(a, "git_url", None),
        "git_provider": getattr(a, "git_provider", None),
        "git_branch": getattr(a, "git_branch", None),
        "latest_branch": getattr(a, "latest_branch", None),
        "git_auto_redeploy": bool(getattr(a, "git_auto_redeploy", False)),
        "latest_commit": getattr(a, "latest_commit", None),
        "entrypoint_script": getattr(a, "entrypoint_script", None),
        "app_base_path": getattr(a, "app_base_path", None),
        "proxy_path_mode": getattr(a, "proxy_path_mode", None),
        "readiness_probe_path": getattr(a, "readiness_probe_path", None),
        "db_access": bool(getattr(a, "db_access", True)),
        "agent_tracing": bool(getattr(a, "agent_tracing", False)),
        "idle_scale_to_zero": bool(getattr(a, "idle_scale_to_zero", False)),
        "idle_cooldown_seconds": getattr(a, "idle_cooldown_seconds", None),
        "cold_start_timeout_seconds": getattr(a, "cold_start_timeout_seconds", None),
        "entrypoint_command": getattr(a, "entrypoint_command", None),
        "monitoring": _monitoring_state_text(a),
        "monitoring_config": {
            "enabled": _monitoring_enabled(a),
            "routes": routes,
        },
        "description": getattr(a, "description", None),
        "app_url": getattr(a, "app_url", None),
        "public_access": bool(getattr(a, "public_access", False)),
    }


def _routing_text(app: Any) -> str:
    mode = getattr(app, "proxy_path_mode", None)
    if mode == "ROOT":
        return "root (the app serves at its base path)"
    if mode == "PREFIX":
        return "compatibility prefix (the app receives /hopsworks-api/pythonapp/...)"
    return "-"


def _idle_text(a: Any) -> str:
    if not getattr(a, "idle_scale_to_zero", False):
        return "No"
    cooldown = getattr(a, "idle_cooldown_seconds", None)
    cold_start = getattr(a, "cold_start_timeout_seconds", None)
    return (
        f"Yes (after {cooldown if cooldown is not None else 'default'} s idle, "
        f"wakes within {cold_start if cold_start is not None else 'default'} s)"
    )


def _auto_redeploy_text(a: Any) -> str:
    """Auto-redeploy state, or "-" for an app that is not git-backed.

    The backend rejects the flag without a git source, so "Disabled" there would
    imply a setting that could be turned on.
    """
    if not getattr(a, "git_url", None):
        return "-"
    return "Enabled" if getattr(a, "git_auto_redeploy", False) else "Disabled"


def _app_source(a: Any) -> str:
    return "Git repository" if getattr(a, "git_url", None) else "Project file"
