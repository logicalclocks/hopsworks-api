"""``hops deployment`` — model serving deployments (reads + lifecycle writes).

Create, start, stop, predict, logs, and delete are all served by the SDK's
``Deployment`` object when obtained via ``ms.create_deployment`` or
``model.deploy`` — no raw REST needed.
"""

from __future__ import annotations

import contextlib
import json
import os
from pathlib import Path
from typing import Any

import click
from hopsworks.cli import lineage, output, session, versions


@click.group("deployment")
def deployment_group() -> None:
    """Model serving deployment commands."""


@deployment_group.command("list")
@click.pass_context
def deployment_list(ctx: click.Context) -> None:
    """List every deployment in the active project.

    Args:
        ctx: Click context.
    """
    project = session.get_project(ctx)
    ms = project.get_model_serving()
    try:
        deployments = ms.get_deployments()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list deployments: {exc}") from exc

    rows = []
    for d in deployments or []:
        rows.append(
            [
                getattr(d, "id", "?"),
                getattr(d, "name", "?"),
                getattr(d, "model_name", "?"),
                getattr(d, "model_version", "?"),
                getattr(d, "serving_tool", "-"),
                _deployment_status_live(d),
            ]
        )
    output.print_table(["ID", "NAME", "MODEL", "VERSION", "TOOL", "STATUS"], rows)


@deployment_group.command("info")
@click.argument("name")
@click.pass_context
def deployment_info(ctx: click.Context, name: str) -> None:
    """Show details for a single deployment.

    Args:
        ctx: Click context.
        name: Deployment name.
    """
    project = session.get_project(ctx)
    ms = project.get_model_serving()
    try:
        deployment = ms.get_deployment(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Deployment '{name}' not found: {exc}") from exc
    if deployment is None:
        raise click.ClickException(f"Deployment '{name}' not found.")

    if output.JSON_MODE:
        output.print_json(_deployment_to_dict(deployment))
        return

    rows = [
        ["ID", getattr(deployment, "id", "?")],
        ["Name", getattr(deployment, "name", "?")],
        ["Model", getattr(deployment, "model_name", "?")],
        ["Model version", getattr(deployment, "model_version", "?")],
        ["Feature view", _feature_view_label(deployment)],
        ["Serving tool", getattr(deployment, "serving_tool", "-")],
        ["Model server", getattr(deployment, "model_server", "-")],
        ["Schema", _schema_label(deployment)],
        ["Schema id", getattr(deployment, "schema_id", None) or "-"],
        ["Status", _deployment_status_live(deployment)],
    ]
    output.print_table(["FIELD", "VALUE"], rows)


@deployment_group.command("schema")
@click.argument("name")
@click.option(
    "--json-schema",
    "as_json_schema",
    is_flag=True,
    help="Print the request and response JSON Schema instead of the field table.",
)
@click.option(
    "--openapi",
    "as_openapi",
    is_flag=True,
    help="Print an OpenAPI 3.1 document for the prediction endpoint.",
)
@click.pass_context
def deployment_schema(
    ctx: click.Context, name: str, as_json_schema: bool, as_openapi: bool
) -> None:
    """Show the request contract of a deployment.

    Args:
        ctx: Click context.
        name: Deployment name.
        as_json_schema: Print JSON Schema documents.
        as_openapi: Print an OpenAPI document.
    """
    deployment = _get_deployment(ctx, name)
    try:
        schema = deployment.schema
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read the schema: {exc}") from exc
    if schema is None:
        raise click.ClickException(
            f"Deployment '{name}' has no deployment schema. Deploy with the default "
            "predictor or set deployment.schema and save()."
        )
    if as_openapi:
        url = None
        with contextlib.suppress(Exception):  # URL needs an Istio endpoint
            url = deployment.get_inference_url()
        output.print_json(schema.to_openapi(name, url=url))
        return
    if as_json_schema or output.JSON_MODE:
        payload = schema.to_json_schema() if as_json_schema else schema.to_dict()
        output.print_json(payload)
        return

    rows = []
    for group in (
        "serving_keys",
        "passed_features",
        "request_parameters",
        "extra_logging_features",
    ):
        for field in getattr(schema, group):
            rows.append(
                [
                    group,
                    field.name,
                    field.type or "unresolved",
                    "yes" if field.nullable else "no",
                    "no" if group == "extra_logging_features" else "yes",
                ]
            )
    output.print_table(["GROUP", "NAME", "TYPE", "NULLABLE", "REQUIRED"], rows)
    click.echo(f"schema id: {schema.schema_id}")
    if schema.unresolved:
        click.echo("unresolved types (not validated): " + ", ".join(schema.unresolved))


def _feature_view_label(d: Any) -> str:
    name = getattr(d, "feature_view_name", None)
    if not name:
        return "-"
    return f"{name} v{getattr(d, 'feature_view_version', '?')}"


def _schema_label(d: Any) -> str:
    if not getattr(d, "schema_id", None):
        return "-"
    try:
        schema = d.schema
    except Exception:  # noqa: BLE001 - info must not fail on a missing file
        return "unreadable"
    if schema is None:
        return "-"
    return "inferred" if schema.inferred else "manual"


@deployment_group.command("status")
@click.argument("name")
@click.pass_context
def deployment_status(ctx: click.Context, name: str) -> None:
    """Show the current status of a deployment.

    Args:
        ctx: Click context.
        name: Deployment name.
    """
    deployment = _get_deployment(ctx, name)
    status = _deployment_status_live(deployment)
    if output.JSON_MODE:
        output.print_json({"name": name, "status": status})
        return
    click.echo(status)


def _deployment_status(d: Any) -> str:
    """Return a best-effort status string without triggering a network call.

    The no-network fallback used by ``_deployment_status_live`` when the live
    ``get_state()`` call fails. Reads whatever status attribute the SDK already
    cached on the deployment.

    Args:
        d: Deployment instance.

    Returns:
        A short human-readable status label.
    """
    for attr in ("status", "deployment_state", "_state"):
        value = getattr(d, attr, None)
        if value:
            return str(value)
    return "-"


def _deployment_status_live(d: Any) -> str:
    """Status for a deployment, fetching live state when available.

    Both ``list`` and ``info`` use this: ``get_state()`` issues a REST call so
    the Status reflects reality. The cached attributes are usually empty (which
    rendered "-"), so fall back to them only if the call fails.

    Args:
        d: Deployment instance.

    Returns:
        A short human-readable status label.
    """
    try:
        state = d.get_state()
    except Exception:  # noqa: BLE001 - degrade to the cached attributes
        state = None
    status = getattr(state, "status", None) if state is not None else None
    return str(status) if status else _deployment_status(d)


def _deployment_to_dict(d: Any) -> dict[str, Any]:
    return {
        "id": getattr(d, "id", None),
        "name": getattr(d, "name", None),
        "model_name": getattr(d, "model_name", None),
        "model_version": getattr(d, "model_version", None),
        "feature_view_name": getattr(d, "feature_view_name", None),
        "feature_view_version": getattr(d, "feature_view_version", None),
        "serving_tool": getattr(d, "serving_tool", None),
        "model_server": getattr(d, "model_server", None),
        "schema_id": getattr(d, "schema_id", None),
        "status": _deployment_status_live(d),
    }


# region Write commands

# The backend's default limits for a predictor instance.
DEFAULT_CORES = 1.0
DEFAULT_MEMORY_MB = 1024
DEFAULT_GPUS = 0


@deployment_group.command("create")
@click.argument("model_name")
@click.option("--version", type=int, help="Model version; latest when omitted.")
@click.option("--name", help="Deployment name; defaults to the model name.")
@click.option(
    "--script",
    "script_file",
    help="Predictor script: a local file (uploaded to HopsFS) or an "
    "existing HopsFS path.",
)
@click.option(
    "--env",
    "environment",
    help="Inference environment name (e.g. pandas-inference-pipeline).",
)
@click.option(
    "--serving-tool",
    type=click.Choice(["KSERVE", "DEFAULT"], case_sensitive=False),
    help="Serving backend.",
)
@click.option(
    "--knative/--standard",
    "knative_mode",
    default=None,
    help="KServe mode: Standard (the default; CPU/memory or KEDA autoscaling, or fixed replicas when min equals max) or Knative (deprecated since 5.3, removed in 5.4). "
    "Omit to let the backend decide, which is Standard for a new deployment. "
    "On an update, omitting it keeps the deployment's current mode, so an existing Knative deployment stays in Knative mode. "
    "Convert one in the SDK by setting deployment.knative_mode = False and calling deployment.save() while it is stopped; "
    "stop a running one first with deployment.stop() and start it again with deployment.start().",
)
@click.option(
    "--loading-strategy",
    type=click.Choice(["MOUNT", "RUNAI_STREAMER", "DOWNLOAD"], case_sensitive=False),
    help="How the model server reads the model files: MOUNT (read in place from HopsFS), "
    "RUNAI_STREAMER (vLLM on GPUs, see --gpus, not vLLM-Omni, safetensors weights, streamed from HopsFS, can load faster with several GPUs) or DOWNLOAD (copied to the pod's disk). "
    "The mount strategies need the HopsFS CSI driver. Omit to let Hopsworks choose.",
)
@click.option("--description", default="", help="Deployment description.")
@click.option(
    "--passed-feature",
    "passed_features",
    multiple=True,
    help="Feature whose value clients send with each request (repeatable). "
    "Only with the default predictor.",
)
@click.option(
    "--no-default-predictor",
    "no_default_predictor",
    is_flag=True,
    help="Never use the library's default predictor.",
)
@click.option(
    "--cores",
    type=click.FloatRange(min=0, min_open=True),
    help="CPU cores each instance may use; half of them are requested. "
    f"Default {DEFAULT_CORES:g}.",
)
@click.option(
    "--memory",
    type=click.IntRange(min=1),
    help=f"Memory in MB each instance may use, all of it requested. Default {DEFAULT_MEMORY_MB}.",
)
@click.option(
    "--gpus",
    type=click.IntRange(min=0),
    help=f"GPUs each instance requests and may use. Default {DEFAULT_GPUS}.",
)
@click.pass_context
def deployment_create(
    ctx: click.Context,
    model_name: str,
    version: int | None,
    name: str | None,
    script_file: str | None,
    environment: str | None,
    serving_tool: str | None,
    knative_mode: bool | None,
    loading_strategy: str | None,
    description: str,
    passed_features: tuple[str, ...],
    no_default_predictor: bool,
    cores: float | None,
    memory: int | None,
    gpus: int | None,
) -> None:
    """Deploy a model from the registry.

    A local ``--script`` is uploaded to HopsFS first (the backend needs a
    HopsFS path); an existing HopsFS path is passed through. ``--env`` selects
    the inference environment. Without a script, a Python model registered
    with a feature view gets the default predictor and a deployment schema.

    Args:
        ctx: Click context.
        model_name: Model registry name.
        version: Model version.
        name: Deployment name; defaults to the model name.
        script_file: Predictor script, local or HopsFS.
        environment: Inference environment name.
        serving_tool: ``KSERVE`` or ``DEFAULT``.
        knative_mode: KServe Knative (True) vs Standard (False) mode; None lets the backend decide.
        loading_strategy: How the model server reads the model files; None lets the backend decide.
        description: Deployment description.
        passed_features: Features clients send with each request.
        no_default_predictor: Disable the default predictor.
        cores: CPU cores per instance; None keeps the backend's default resources.
        memory: Memory per instance in MB; None keeps the backend's default resources.
        gpus: GPUs per instance; None keeps the backend's default resources.
    """
    project = session.get_project(ctx)
    mr = project.get_model_registry()
    try:
        model = versions.model(mr, model_name, version)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Model '{model_name}' not found: {exc}") from exc
    if model is None:
        raise click.ClickException(f"Model '{model_name}' not found.")

    deploy_name = name or model_name
    from hopsworks_common import util  # noqa: PLC0415 - SDK loaded on use

    # A local predictor is uploaded to HopsFS (the backend needs a HopsFS path);
    # an existing HopsFS path passes through untouched, and a file of the
    # project's HopsFS mount as that HopsFS path.
    local = bool(script_file) and Path(script_file).is_file()
    mounted = util._hopsfs_path(script_file, project.name) if local else None
    if mounted is not None:
        script_file = f"/Projects/{project.name}/{mounted}"
    elif local:
        dataset = project.get_dataset_api()
        dest_dir = f"Resources/deployments/{deploy_name}"
        with contextlib.suppress(Exception):  # directory may already exist
            dataset.mkdir(dest_dir)
        try:
            uploaded = dataset.upload(
                local_path=script_file, upload_path=dest_dir, overwrite=True
            )
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Could not upload predictor: {exc}") from exc
        script_file = uploaded or f"{dest_dir}/{Path(script_file).name}"
        # Serving needs an absolute /Projects/<project>/... path; dataset
        # upload returns one relative to the project root.
        if not script_file.startswith("/"):
            script_file = f"/Projects/{project.name}/{script_file}"
        output.success("✓ Uploaded predictor -> %s", script_file)

    if knative_mode:
        output.warn(
            "Knative mode is deprecated since 5.3 and will be removed in 5.4. "
            "A new deployment is Standard with --standard or without the flag. "
            "An existing Knative deployment keeps its mode until it is switched explicitly: "
            "in the SDK, set deployment.knative_mode = False and call deployment.save() while it is stopped, "
            "stopping a running one first with deployment.stop() and starting it again with deployment.start()."
        )
    try:
        deployment = model.deploy(
            name=deploy_name,
            description=description,
            script_file=script_file,
            environment=environment,
            serving_tool=(serving_tool or "").upper() or None,
            passed_features=list(passed_features) or None,
            default_predictor=False if no_default_predictor else None,
            knative_mode=knative_mode,
            loading_strategy=loading_strategy.upper() if loading_strategy else None,
            resources=_resources(cores, memory, gpus),
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Deployment creation failed: {exc}") from exc

    output.success(
        "✓ Deployed model %s v%s as %s",
        model_name,
        getattr(model, "version", "?"),
        getattr(deployment, "name", name or model_name),
    )
    _report_schema(deployment)


def _resources(cores: float | None, memory: int | None, gpus: int | None) -> Any:
    """One instance with `cores`, `memory` and `gpus` as its limits, or None for the backend's defaults.

    Requests follow the defaults' shape: half the cores, all the memory and all the GPUs.
    """
    if cores is None and memory is None and gpus is None:
        return None
    from hsml.resources import PredictorResources, Resources

    cores = DEFAULT_CORES if cores is None else cores
    memory = DEFAULT_MEMORY_MB if memory is None else memory
    gpus = DEFAULT_GPUS if gpus is None else gpus
    return PredictorResources(
        num_instances=1,
        requests=Resources(cores=cores / 2, memory=memory, gpus=gpus),
        limits=Resources(cores=cores, memory=memory, gpus=gpus),
    )


def _report_schema(deployment: Any) -> None:
    schema_id = getattr(deployment, "schema_id", None)
    if not schema_id:
        return
    with contextlib.suppress(Exception):  # the schema is pending in memory here
        schema = deployment.schema
        output.success(
            "✓ Deployment schema %s with %d field(s)%s",
            schema_id,
            len(schema.columns),
            f"; unresolved types: {', '.join(schema.unresolved)}"
            if schema.unresolved
            else "",
        )


@deployment_group.command("start")
@click.argument("name")
@click.option(
    "--wait",
    type=int,
    default=600,
    show_default=True,
    help="Seconds to wait for RUNNING.",
)
@click.pass_context
def deployment_start(ctx: click.Context, name: str, wait: int) -> None:
    """Start a deployment and optionally wait for the RUNNING state.

    Args:
        ctx: Click context.
        name: Deployment name.
        wait: Seconds to wait for the deployment to become RUNNING.
    """
    deployment = _get_deployment(ctx, name)
    try:
        deployment.start(await_running=wait)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Start failed: {exc}") from exc
    output.success("✓ Started deployment %s", name)


@deployment_group.command("stop")
@click.argument("name")
@click.option(
    "--wait",
    type=int,
    default=600,
    show_default=True,
    help="Seconds to wait for STOPPED.",
)
@click.pass_context
def deployment_stop(ctx: click.Context, name: str, wait: int) -> None:
    """Stop a running deployment.

    Args:
        ctx: Click context.
        name: Deployment name.
        wait: Seconds to wait for the deployment to stop.
    """
    deployment = _get_deployment(ctx, name)
    try:
        deployment.stop(await_stopped=wait)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Stop failed: {exc}") from exc
    output.success("✓ Stopped deployment %s", name)


@deployment_group.command("predict")
@click.argument("name")
@click.option(
    "--data",
    help="JSON body to POST, e.g. '{\"instances\": [[1, 2, 3]]}'.",
)
@click.option(
    "--file",
    "file_path",
    type=click.Path(exists=True),
    help="JSON file with the request body.",
)
@click.option(
    "--no-validate",
    "no_validate",
    is_flag=True,
    help="Skip client-side validation against the deployment schema.",
)
@click.pass_context
def deployment_predict(
    ctx: click.Context,
    name: str,
    data: str | None,
    file_path: str | None,
    no_validate: bool,
) -> None:
    """Send an inference request to a running deployment.

    Args:
        ctx: Click context.
        name: Deployment name.
        data: Inline JSON body.
        file_path: Alternative JSON file source.
        no_validate: Skip client-side schema validation.
    """
    if not data and not file_path:
        raise click.UsageError("Provide --data or --file.")
    payload_str = (
        Path(file_path).read_text(encoding="utf-8") if file_path else (data or "")
    )
    try:
        payload = json.loads(payload_str)
    except json.JSONDecodeError as exc:
        raise click.BadParameter(f"Invalid JSON: {exc}") from exc

    deployment = _get_deployment(ctx, name)
    try:
        response = deployment.predict(data=payload, validate=not no_validate)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Predict failed: {exc}") from exc

    if output.JSON_MODE:
        output.print_json(response)
        return
    click.echo(json.dumps(response, indent=2, default=str))


@deployment_group.command("logs")
@click.argument("name")
@click.option(
    "--component",
    default="predictor",
    show_default=True,
    help="Component to fetch logs for (predictor, transformer, ...).",
)
@click.option(
    "--tail", type=int, default=100, show_default=True, help="Number of lines."
)
@click.option(
    "--source",
    type=click.Choice(["opensearch", "kubernetes"]),
    default="kubernetes",
    show_default=True,
    help=(
        "kubernetes: live pod logs. opensearch: deprecated; new backends "
        "serve it from the Kubernetes path as well. Logs of stopped "
        "deployments are retrieved with --download."
    ),
)
@click.option("--since", help="ISO-8601 lower bound on log timestamp.")
@click.option("--until", help="ISO-8601 upper bound on log timestamp.")
@click.option(
    "-f",
    "--follow",
    is_flag=True,
    help="Stream new log lines as they are written (Ctrl-C to stop).",
)
@click.option(
    "--interval",
    type=float,
    default=2.0,
    show_default=True,
    help="Seconds between polls when --follow is set.",
)
@click.option(
    "--download",
    is_flag=True,
    help=(
        "Download the HopsFS log archives written when the deployment was "
        "stopped or deleted. Cannot be combined with --follow or --source."
    ),
)
@click.option(
    "--dir",
    "log_dir",
    type=click.Path(file_okay=False),
    help="With --download, the directory to download into, created if missing; "
    "the working directory by default. Keep logs out of a git work tree, such "
    "as an ML system's directory: in the factory, "
    "${HOPSFS_USER_HOME_DIR:-$HOME}/Logs/factory/<slug>.",
)
@click.pass_context
def deployment_logs(
    ctx: click.Context,
    name: str,
    component: str,
    tail: int,
    source: str,
    since: str | None,
    until: str | None,
    follow: bool,
    interval: float,
    download: bool,
    log_dir: str | None,
) -> None:
    """Read or follow logs from a deployment component.

    Without ``--follow``: prints the last ``--tail`` lines and exits.
    With ``--follow``: yields new chunks every ``--interval`` seconds
    until interrupted with Ctrl-C.
    With ``--download``: downloads the HopsFS log archives of a stopped
    or deleted deployment and prints the local paths.

    Args:
        ctx: Click context.
        name: Deployment name.
        component: Component to query (e.g. ``predictor``, ``transformer``).
        tail: Number of lines.
        source: ``kubernetes`` or ``opensearch`` (deprecated).
        since: ISO-8601 lower bound on log timestamp.
        until: ISO-8601 upper bound on log timestamp.
        follow: Stream new lines instead of returning a one-shot tail.
        interval: Seconds between polls when following.
        download: Download the HopsFS log archives instead of reading pods.
        log_dir: With ``--download``, the directory to download into.
    """
    deployment = _get_deployment(ctx, name)

    if download:
        source_given = (
            ctx.get_parameter_source("source") is not click.core.ParameterSource.DEFAULT
        )
        if follow or source_given:
            raise click.UsageError(
                "--download cannot be combined with --follow or --source."
            )
        try:
            path = None
            if log_dir is not None:
                path = os.path.expanduser(log_dir)
                os.makedirs(path, exist_ok=True)
            local_paths = deployment.download_logs(path=path)
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Log download failed: {exc}") from exc
        if output.JSON_MODE:
            output.print_json({"paths": local_paths})
            return
        for local_path in local_paths:
            click.echo(local_path)
        return

    if follow:
        try:
            for chunk in deployment.tail_logs(
                component=component,
                interval=interval,
                source=source,
                # When ``--since`` is provided, start there; otherwise stream
                # only brand-new lines from the moment the command starts.
                since=since or "now",
            ):
                click.echo(chunk, nl=False)
        except KeyboardInterrupt:
            # Clean exit on Ctrl-C; the generator itself drops out via
            # GeneratorExit and ``time.sleep`` is interruptible.
            return
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(f"Log follow failed: {exc}") from exc
        return

    try:
        text = deployment.read_logs(
            component=component,
            tail=tail,
            source=source,
            since=since,
            until=until,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Log fetch failed: {exc}") from exc
    if output.JSON_MODE:
        output.print_json({"component": component, "logs": text})
        return
    click.echo(text or "<no logs>")


@deployment_group.command("delete")
@click.argument("name")
@click.option("--yes", is_flag=True, help="Skip confirmation prompt.")
@click.option("--force", is_flag=True, help="Force-delete even when running.")
@click.pass_context
def deployment_delete(ctx: click.Context, name: str, yes: bool, force: bool) -> None:
    """Delete a deployment.

    Args:
        ctx: Click context.
        name: Deployment name.
        yes: Skip confirmation when True.
        force: Pass ``force=True`` to the SDK.
    """
    deployment = _get_deployment(ctx, name)
    if not yes and not output.JSON_MODE:
        click.confirm(f"Delete deployment '{name}'?", abort=True)
    try:
        deployment.delete(force=force)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Delete failed: {exc}") from exc
    output.success("✓ Deleted deployment %s", name)


@deployment_group.command("lineage")
@click.argument("name")
@click.pass_context
def deployment_lineage(ctx: click.Context, name: str) -> None:
    """Show lineage for a deployment.

    A deployment serves a model, so its upstream lineage is that model plus
    the model's own feature view and training dataset provenance.

    Args:
        ctx: Click context.
        name: Deployment name.
    """
    deployment = _get_deployment(ctx, name)
    model = lineage.fetch(deployment.get_model)
    label = f"deployment {getattr(deployment, 'name', name)}"
    sections: list[tuple[str, str, Any]] = [("upstream", "model", model)]
    if model is not None:
        sections += [
            (
                "upstream",
                "feature_view",
                lineage.fetch(model.get_feature_view_provenance),
            ),
            (
                "upstream",
                "training_dataset",
                lineage.fetch(model.get_training_dataset_provenance),
            ),
        ]
    lineage.render(label, sections)


def _get_deployment(ctx: click.Context, name: str) -> Any:
    project = session.get_project(ctx)
    ms = project.get_model_serving()
    try:
        deployment = ms.get_deployment(name)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Deployment '{name}' not found: {exc}") from exc
    if deployment is None:
        raise click.ClickException(f"Deployment '{name}' not found.")
    return deployment
