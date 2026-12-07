"""``hops context`` — dump project state as Markdown or JSON.

Designed for LLM ingestion: one call produces a concise, structured summary
of everything in the active project that Claude or a downstream agent needs
to make decisions about next steps. Port of the Go CLI's ``cmd/context.go``,
but reads go through the SDK so failures surface as Python tracebacks.
"""

from __future__ import annotations

import sys
from typing import Any

import click
from hopsworks._skill_catalogue import _render_catalogue
from hopsworks.cli import output, session
from hopsworks.cli.commands import fv as fv_cmd
from hopsworks.cli.commands import model as model_cmd
from hopsworks.cli.commands import skills as skills_cmd


@click.command("context")
@click.pass_context
def context_cmd(ctx: click.Context) -> None:
    """Emit a Markdown or JSON summary of the active project.

    Args:
        ctx: Click context.
    """
    project = session.get_project(ctx)
    fs = project.get_feature_store()

    # The plain listing leaves out the features this summary shows; one request expands them.
    fgs = _safe(
        lambda: [
            _fg_summary(item)
            for item in fs._feature_group_api._get_all_metadata(
                fs.id, with_features=True
            )
        ],
        default=[],
    )
    fvs = _safe(lambda: fv_cmd._list_feature_views(fs), default=[])
    jobs = _safe(lambda: project.get_job_api().get_jobs(), default=[])
    models = _safe(lambda: model_cmd._list_models(project), default=[])
    deployments = _safe(
        lambda: project.get_model_serving().get_deployments(), default=[]
    )

    if output.JSON_MODE:
        output.print_json(
            {
                "project": {
                    "name": getattr(project, "name", None),
                    "id": getattr(project, "id", None),
                    "feature_store_id": getattr(fs, "id", None),
                },
                "feature_groups": fgs,
                "feature_views": [
                    {
                        "id": item.get("id"),
                        "name": item.get("name"),
                        "version": item.get("version"),
                        "labels": _view_labels(item),
                        "description": item.get("description"),
                    }
                    for item in fvs
                ],
                "jobs": [
                    {
                        "name": getattr(j, "name", None),
                        "type": getattr(j, "job_type", None),
                    }
                    for j in jobs
                ],
                "models": [
                    {
                        "name": m.get("name"),
                        "version": m.get("version"),
                        "framework": m.get("framework"),
                    }
                    for m in models
                ],
                "deployments": [
                    {
                        "name": getattr(d, "name", None),
                        "model_name": getattr(d, "model_name", None),
                        "model_version": getattr(d, "model_version", None),
                    }
                    for d in deployments
                ],
            }
        )
        return

    _render_markdown(project, fs, fgs, fvs, jobs, models, deployments)


def _view_labels(view: dict[str, Any]) -> list[str]:
    return view.get("labels") or [
        feature["name"]
        for feature in view.get("features") or []
        if feature.get("label") and feature.get("name")
    ]


def _render_markdown(
    project: Any,
    fs: Any,
    fgs: list[dict[str, Any]],
    fvs: list[dict[str, Any]],
    jobs: list[Any],
    models: list[dict[str, Any]],
    deployments: list[Any],
) -> None:
    out = sys.stdout.write
    name = getattr(project, "name", "?")
    out(f"# Hopsworks Project: {name}\n")
    out(
        f"Project ID: {getattr(project, 'id', '?')} | "
        f"Feature Store ID: {getattr(fs, 'id', '?')}\n\n"
    )

    out(f"## Feature Groups ({len(fgs)})\n\n")
    for fg in fgs:
        online = " [online]" if fg["online_enabled"] else ""
        out(f"### {fg['name']} v{fg['version']}{online}\n")
        desc = fg["description"]
        if desc:
            out(f"{desc}\n")
        features = fg["features"]
        if features:
            parts = []
            for f in features:
                pk = " (PK)" if f["primary"] else ""
                parts.append(f"{f['name']}:{f['type']}{pk}")
            out("Schema: " + ", ".join(parts) + "\n")
        out("\n")

    out(f"## Feature Views ({len(fvs)})\n\n")
    for item in fvs:
        out(f"### {item.get('name', '?')} v{item.get('version', '?')}\n")
        desc = item.get("description") or ""
        if desc:
            out(f"{desc}\n")
        labels = _view_labels(item)
        if labels:
            out("Labels: " + ", ".join(labels) + "\n")
        out("\n")

    if jobs:
        out(f"## Jobs ({len(jobs)})\n\n")
        for j in jobs:
            out(f"- {getattr(j, 'name', '?')} ({getattr(j, 'job_type', '-')})\n")
        out("\n")

    if models:
        out(f"## Models ({len(models)})\n\n")
        for m in models:
            out(
                f"- {m.get('name', '?')} v{m.get('version', '?')} ({m.get('framework', '-')})\n"
            )
        out("\n")

    if deployments:
        out(f"## Deployments ({len(deployments)})\n\n")
        for d in deployments:
            out(
                f"- {getattr(d, 'name', '?')} "
                f"→ {getattr(d, 'model_name', '?')} "
                f"v{getattr(d, 'model_version', '?')}\n"
            )
        out("\n")

    _render_guidance(out)


def _render_guidance(out: Any) -> None:
    """Append a CLI-vs-skill routing guide with a dynamic skill catalogue.

    The CLI is the primary interface; the SDK is the fallback for what the CLI
    cannot do. The skill catalogue is read live from the shipped skills (via
    ``hops skills``) so it never drifts from what is actually installed.
    """
    out("## Working in this project\n\n")
    out(
        "Primary interface: the `hops` CLI — explore and operate with it. Write "
        "Python with the `hopsworks` SDK for pipeline scripts that run as jobs or "
        "deployments. Load the matching skill for SDK-heavy steps; list them with "
        "`hops skills list` or read one with `hops skills show <name>`.\n\n"
    )

    skills_dir = skills_cmd._skills_dir()
    skills = skills_cmd._collect_skills(skills_dir) if skills_dir else []
    if skills:
        out(_render_catalogue(skills))
    else:
        out("Run `hops skills list` to see available skills.\n\n")

    out(
        "The CLI sets job/deployment environments via `--env`; the SDK is the "
        "fallback for what the CLI cannot (custom job config). Imported feature "
        "groups may live in a shared store — `hops fg list` shows a STORE "
        "column, and a pipeline reads a shared FG via "
        '`get_feature_store(name="<that store>")`.\n\n'
    )


def _fg_summary(group: dict[str, Any]) -> dict[str, Any]:
    """Project the expanded REST metadata onto the fields shown by both renderers."""
    from hopsworks_common import util
    from hsfs.core.feature_group_api import FeatureGroupApi

    external = group["type"] == FeatureGroupApi.BACKEND_FG_EXTERNAL
    spine = external and group.get("spine", False)
    embedding = group.get("embeddingIndex", group.get("embedding_index"))
    online = group.get("onlineEnabled", group.get("online_enabled", spine))
    raw_features = group.get("features") or []
    features = [
        {
            "name": util._autofix_feature_name(feature["name"], warn=True),
            "type": feature.get("type"),
            "primary": feature.get("primary", False),
        }
        for feature in raw_features
    ]
    description = group.get("description", None if external else "")
    if spine:
        # A SpineGroup exposes its unique feature of this name through attribute lookup.
        from hsfs.feature import Feature

        matches = [
            raw
            for raw, feature in zip(raw_features, features, strict=True)
            if feature["name"] == "description"
        ]
        description = (
            str(Feature.from_response_json(matches[0])) if len(matches) == 1 else None
        )
    return {
        "name": group.get("name"),
        "version": group.get("version"),
        "online_enabled": bool(online or (not spine and embedding is not None)),
        "description": description,
        "features": features,
    }


def _safe(fn: Any, default: Any) -> Any:
    """Invoke ``fn`` and swallow any exception, returning ``default`` on failure.

    The context command is a best-effort snapshot — a missing model registry
    or an auth scope issue on one sub-resource should not take down the whole
    dump.

    Args:
        fn: Callable with no args.
        default: Value returned when ``fn`` raises.

    Returns:
        ``fn()`` or ``default`` on failure.
    """
    try:
        return fn()
    except Exception:  # noqa: BLE001
        return default
