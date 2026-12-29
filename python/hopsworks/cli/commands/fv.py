"""``hops fv`` — feature view read and write commands.

Listing feature views is a REST-only operation (the SDK's ``get_feature_views``
requires a name). Creation supports the ``--join`` mini-grammar shared with
``hops fg derive`` and an ``--transform fn:col`` form that attaches either
built-in or custom transformation functions by name.
"""

from __future__ import annotations

import json
import math
from typing import Any

import click
from hopsworks.cli import joinspec, lineage, output, session, versions


# How many rows `fv read` prints without `--n`.
_DISPLAY_ROWS = 100


@click.group("fv")
def fv_group() -> None:
    """Feature view commands."""


@fv_group.command("list")
@click.pass_context
def fv_list(ctx: click.Context) -> None:
    """List every feature view in the active project's feature store.

    Args:
        ctx: Click context.
    """
    fs = session.get_feature_store(ctx)
    items = _list_feature_views(fs)
    rows = []
    for item in items:
        rows.append(
            [
                item.get("id", "?"),
                item.get("name", "?"),
                item.get("version", "?"),
                ", ".join(
                    f.get("name")
                    for f in (item.get("features") or [])
                    if f.get("label")
                )
                or "-",
                output.first_line(item.get("description"), empty=""),
            ]
        )
    output.print_table(["ID", "NAME", "VERSION", "LABELS", "DESCRIPTION"], rows)


def _get_fv(
    ctx: click.Context, name: str, version: int | None, exact: bool = False
) -> Any:
    """Resolve a feature view or fail with a clean CLI error."""
    fs = session.get_feature_store(ctx)
    try:
        fv = versions.feature_view(fs, name, version, exact=exact)
    except versions.AmbiguousVersionError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Feature view '{name}' not found: {exc}") from exc
    if fv is None:
        raise click.ClickException(f"Feature view '{name}' not found.")
    return fv


@fv_group.command("info")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version; defaults to latest.")
@click.pass_context
def fv_info(ctx: click.Context, name: str, version: int | None) -> None:
    """Show metadata for a single feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Specific version to inspect.
    """
    fv = _get_fv(ctx, name, version)

    if output.JSON_MODE:
        output.print_json(_fv_to_dict(fv))
        return

    rows = [
        ["ID", getattr(fv, "id", "?")],
        ["Name", getattr(fv, "name", "?")],
        ["Version", getattr(fv, "version", "?")],
        ["Labels", ", ".join(getattr(fv, "labels", []) or []) or "-"],
        ["Description", output.first_line(getattr(fv, "description", ""))],
        ["Tags", output.format_mapping(output.read_tags(fv))],
    ]
    output.print_table(["FIELD", "VALUE"], rows)

    features = getattr(fv, "features", []) or []
    if features:
        output.info("")
        output.info("Features (source schema):")
        rows = [
            [
                getattr(f, "name", "?"),
                getattr(f, "type", "?"),
                "yes" if getattr(f, "label", False) else "",
            ]
            for f in features
        ]
        output.print_table(["NAME", "TYPE", "LABEL"], rows)

    tfs = getattr(fv, "transformation_functions", []) or []
    if tfs:
        output.info("")
        output.info(
            "Transformations (rename the schema seen by training data / serving):"
        )
        rows = []
        for tf in tfs:
            udf = getattr(tf, "hopsworks_udf", None)
            rows.append(
                [
                    getattr(udf, "function_name", "?") if udf else "?",
                    _tf_inputs(udf),
                    ", ".join(getattr(tf, "output_column_names", []) or []) or "-",
                    ", ".join(getattr(udf, "dropped_features", []) or []) or "-"
                    if udf
                    else "-",
                ]
            )
        output.print_table(["FUNCTION", "INPUT", "OUTPUT COLUMN", "DROPPED"], rows)
        output.info("")
        output.info(
            "Training data and the model see the OUTPUT columns, not the source "
            "names; DROPPED source columns are absent from the materialized TD."
        )


@fv_group.command("lineage")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version; defaults to latest.")
@click.pass_context
def fv_lineage(ctx: click.Context, name: str, version: int | None) -> None:
    """Show upstream and downstream lineage for a feature view.

    Upstream covers the parent feature groups.
    Downstream covers models generated from the feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Specific version; latest if omitted.
    """
    fv = _get_fv(ctx, name, version)
    label = f"feature view {getattr(fv, 'name', name)} v{getattr(fv, 'version', '?')}"
    sections = [
        (
            "upstream",
            "parent_feature_group",
            lineage.fetch(fv.get_parent_feature_groups),
        ),
        ("downstream", "model", lineage.fetch(fv.get_models_provenance)),
    ]
    lineage.render(label, sections)


def _list_feature_views(fs: Any) -> list[dict[str, Any]]:
    """Fetch all feature views via raw REST.

    The SDK's ``get_feature_views(name)`` requires a name, so for the
    ``fv list`` case we call the underlying endpoint directly with the same
    authenticated client the SDK already set up.

    Args:
        fs: Feature store object; used only to read the feature store ID.

    Returns:
        A list of dicts with at least ``id``/``name``/``version`` keys.
    """
    from hopsworks_common.core import rest

    fs_id = getattr(fs, "id", None)
    if fs_id is None:
        return []
    try:
        # ``expand=features`` so each item carries its feature list; the bare
        # list endpoint omits it, which is why LABELS rendered blank.
        payload = rest._send_request(
            "GET",
            rest._project_path("featurestores", fs_id, "featureview"),
            query_params={"expand": ["features"]},
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list feature views: {exc}") from exc
    items = payload.get("items") if isinstance(payload, dict) else payload
    return items or []


def _fv_to_dict(fv: Any) -> dict[str, Any]:
    return {
        "id": getattr(fv, "id", None),
        "name": getattr(fv, "name", None),
        "version": getattr(fv, "version", None),
        "labels": list(getattr(fv, "labels", []) or []),
        "description": getattr(fv, "description", None),
        "tags": output.read_tags(fv),
        "features": [
            {
                "name": getattr(f, "name", None),
                "type": getattr(f, "type", None),
                "label": getattr(f, "label", False),
            }
            for f in getattr(fv, "features", []) or []
        ],
        "transformations": [
            {
                "function": getattr(
                    getattr(tf, "hopsworks_udf", None), "function_name", None
                ),
                "input": _tf_inputs(getattr(tf, "hopsworks_udf", None)).split(", "),
                "output_columns": list(getattr(tf, "output_column_names", []) or []),
                "dropped": list(
                    getattr(getattr(tf, "hopsworks_udf", None), "dropped_features", [])
                    or []
                ),
            }
            for tf in getattr(fv, "transformation_functions", []) or []
        ],
    }


def _tf_inputs(udf: Any) -> str:
    """Comma-joined input feature names a transformation consumes."""
    feats = getattr(udf, "transformation_features", None) or []
    names = [getattr(f, "feature_name", None) or str(f) for f in feats]
    return ", ".join(names) or "-"


# region Write commands


@fv_group.command("create")
@click.argument("name")
@click.option(
    "--feature-group",
    "base_fg",
    required=True,
    help="Base feature group on the left of the join (name[:version]).",
)
@click.option(
    "--join",
    "joins",
    multiple=True,
    help='Join spec, repeatable: "<fg>[:<ver>] <INNER|LEFT|RIGHT|FULL> <on>[=<right_on>] [prefix]".',
)
@click.option(
    "--transform",
    "transforms",
    multiple=True,
    help='Attach a transformation function, repeatable: "function_name:column".',
)
@click.option("--labels", help="Comma-separated label columns.")
@click.option("--version", type=int, help="Feature view version.")
@click.option("--description", default="", help="Free-form description.")
@click.pass_context
def fv_create(
    ctx: click.Context,
    name: str,
    base_fg: str,
    joins: tuple[str, ...],
    transforms: tuple[str, ...],
    labels: str | None,
    version: int | None,
    description: str,
) -> None:
    """Create a feature view from one or more feature groups.

    Args:
        ctx: Click context.
        name: Feature view name.
        base_fg: Base feature group ``name[:version]``.
        joins: Repeatable join specs.
        transforms: Repeatable ``function_name:column`` specs.
        labels: Comma-separated label columns.
        version: Feature view version.
        description: Free-form description.
    """
    fs = session.get_feature_store(ctx)
    base_name, base_ver = _split_name_version(base_fg)
    try:
        base = versions.feature_group(fs, base_name, base_ver)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Base FG '{base_fg}' not found: {exc}") from exc
    if base is None:
        raise click.ClickException(f"Base FG '{base_fg}' not found.")

    query = base.select_all()
    for raw in joins:
        try:
            spec = joinspec.parse(raw)
        except joinspec.JoinSpecError as exc:
            raise click.BadParameter(str(exc), param_hint="--join") from exc
        try:
            other = versions.feature_group(fs, spec.fg_name, spec.version)
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(
                f"Joined FG '{spec.fg_name}' not found: {exc}"
            ) from exc
        if other is None:
            raise click.ClickException(f"Joined FG '{spec.fg_name}' not found.")
        query = query.join(
            other.select_all(),
            on=[spec.on] if not spec.right_on else None,
            left_on=[spec.on] if spec.right_on else None,
            right_on=[spec.right_on] if spec.right_on else None,
            join_type=spec.join_type.lower(),
            prefix=spec.prefix,
        )

    tf_objs = _resolve_transforms(fs, transforms)
    label_list = [lbl.strip() for lbl in (labels or "").split(",") if lbl.strip()]

    try:
        fv = fs.create_feature_view(
            name=name,
            query=query,
            version=version,
            description=description,
            labels=label_list or None,
            transformation_functions=tf_objs or None,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not create feature view: {exc}") from exc

    output.success(
        "✓ Created feature view %s v%s",
        getattr(fv, "name", name),
        getattr(fv, "version", "?"),
    )


@fv_group.command("deploy")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version; defaults to latest.")
@click.option(
    "--deployment-name",
    "deployment_name",
    help="Deployment name; defaults to the feature view name.",
)
@click.option("--description", default=None, help="Deployment description.")
@click.option(
    "--passed-feature",
    "passed_features",
    multiple=True,
    help="Feature whose value clients send with each request (repeatable).",
)
@click.option(
    "--training-dataset-version",
    "training_dataset_version",
    type=int,
    help="Training dataset whose statistics the transformations use.",
)
@click.option("--env", "environment", help="Inference environment name.")
@click.option(
    "--script",
    "script_file",
    help="Script subclassing DefaultPredict, local or HopsFS.",
)
@click.pass_context
def fv_deploy(
    ctx: click.Context,
    name: str,
    version: int | None,
    deployment_name: str | None,
    description: str | None,
    passed_features: tuple[str, ...],
    training_dataset_version: int | None,
    environment: str | None,
    script_file: str | None,
) -> None:
    """Deploy a feature view as an endpoint returning transformed feature vectors.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Feature view version.
        deployment_name: Deployment name.
        description: Deployment description.
        passed_features: Features clients send with each request.
        training_dataset_version: Training dataset version to pin.
        environment: Inference environment name.
        script_file: Custom ``DefaultPredict`` subclass script.
    """
    fv = _get_fv(ctx, name, version)
    try:
        serving = session.get_project(ctx).get_model_serving()
        predictor = serving.create_feature_view_predictor(
            fv,
            name=deployment_name,
            description=description,
            training_dataset_version=training_dataset_version,
            passed_features=list(passed_features) or None,
            script_file=script_file,
            environment=environment,
        )
        deployment = predictor.deploy()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Deployment creation failed: {exc}") from exc

    output.success(
        "✓ Deployed feature view %s v%s as %s",
        getattr(fv, "name", name),
        getattr(fv, "version", "?"),
        getattr(deployment, "name", deployment_name or name),
    )
    schema = getattr(deployment, "schema", None)
    if schema is not None:
        unresolved = ", ".join(schema.unresolved)
        output.success(
            "✓ Deployment schema %s with %d field(s)%s",
            schema.schema_id,
            len(schema.columns),
            f"; unresolved types: {unresolved}" if unresolved else "",
        )
    if output.JSON_MODE:
        output.print_json(
            {
                "name": getattr(deployment, "name", None),
                "schema_id": getattr(deployment, "schema_id", None),
                "unresolved": schema.unresolved if schema is not None else [],
            }
        )


@fv_group.command("get")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version.")
@click.option(
    "--entry",
    required=True,
    help='Primary-key bindings, e.g. "id=42,region=eu", or a JSON object for literal strings containing commas.',
)
@click.pass_context
def fv_get(ctx: click.Context, name: str, version: int | None, entry: str) -> None:
    """Look up a single feature vector from the online store.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Feature view version.
        entry: Comma-separated ``key=value`` pairs for the primary keys.
    """
    fv = _get_fv(ctx, name, version)

    try:
        entry_dict = _parse_entry(entry, fv)
        vector = fv.get_feature_vector(serving_keys=entry_dict, return_type="list")
    except click.BadParameter:
        raise
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Lookup failed: {exc}") from exc

    if output.JSON_MODE:
        output.print_json({"entry": entry_dict, "vector": list(vector or [])})
        return
    output.info("%s", vector)


@fv_group.command("read")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version.")
@click.option(
    "--n",
    type=click.IntRange(min=0),
    help="Max rows to return. Defaults to 100 for display and all rows for file export. "
    "Pandas transformations run on the full input batch before applying the row limit.",
)
@click.option(
    "--output",
    "output_file",
    type=click.Path(),
    help="Write to a file (parquet/csv/json).",
)
@click.option("--start-time", "start_time", help="ISO timestamp lower bound.")
@click.option("--end-time", "end_time", help="ISO timestamp upper bound.")
@click.pass_context
def fv_read(
    ctx: click.Context,
    name: str,
    version: int | None,
    n: int | None,
    output_file: str | None,
    start_time: str | None,
    end_time: str | None,
) -> None:
    """Batch-read from the offline feature store.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Feature view version.
        n: Optional maximum number of rows to display or export.
        output_file: Optional destination path (parquet/csv/json).
        start_time: ISO timestamp lower bound.
        end_time: ISO timestamp upper bound.
    """
    fv = _get_fv(ctx, name, version)

    if n is not None:
        limit = n
    elif output_file:
        limit = None
    else:
        limit = _DISPLAY_ROWS
    try:
        with output.parquet_read_scope(output_file):
            if limit is None:
                df = fv.get_batch_data(
                    start_time=start_time, end_time=end_time, dataframe_type="pandas"
                )
            else:
                df = _read_bounded_batch(fv, start_time, end_time, limit)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Batch read failed: {exc}") from exc

    if output_file:
        output.write_dataframe(
            df,
            output_file,
            empty=limit == 0,
            parquet_features=lambda: fv.get_training_dataset_schema(
                fv._batch_scoring_server.training_dataset_version
            ),
        )
        written = 0 if limit == 0 else len(df)
        output.success("✓ Wrote %d rows to %s", written, output_file)
        return

    if limit == 0:
        df = df.head(0)
    output.print_frame(df)


@fv_group.command("preview")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version; defaults to latest.")
@click.option(
    "--limit", "n", type=int, default=10, show_default=True, help="Rows, at most 100."
)
@click.option(
    "--td-version",
    type=int,
    help="Bound the rows to this training dataset's event time range.",
)
@click.pass_context
def fv_preview(
    ctx: click.Context,
    name: str,
    version: int | None,
    n: int,
    td_version: int | None,
) -> None:
    """Show the first rows of a feature view.

    Rows carry the view's keys and event time. They come from the Query
    Service untransformed: transformation functions do not run.

    \f
    Args:
        ctx: Click context.
        name: Feature view name.
        version: Feature view version.
        n: Number of rows.
        td_version: Training dataset version whose range bounds the rows.
    """
    from hopsworks.cli.commands.fg import _truncate_cell
    from hopsworks_common.core import rest

    fs = session.get_feature_store(ctx)
    fv = _get_fv(ctx, name, version)
    params: dict[str, Any] = {"limit": n}
    if td_version is not None:
        params["td_version"] = td_version
    try:
        payload = rest._send_request(
            "GET",
            rest._project_path(
                "featurestores",
                fs.id,
                "featureview",
                fv.name,
                "version",
                fv.version,
                "preview",
            ),
            query_params=params,
        )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(
            f"Could not preview feature view '{name}': {exc}"
        ) from exc
    rows = [
        {cell["columnName"]: cell.get("columnValue") for cell in item["row"]}
        for item in (payload or {}).get("items") or []
    ]

    if output.JSON_MODE:
        output.print_json(rows)
        return
    if not rows:
        output.info("No rows.")
        return
    columns = list(rows[0])
    output.print_table(
        columns, [[_truncate_cell(row.get(c, "")) for c in columns] for row in rows]
    )


@fv_group.command("delete")
@click.argument("name")
@click.option(
    "--version", type=int, help="Feature view version; required when multiple exist."
)
@click.option("--yes", is_flag=True, help="Skip confirmation prompt.")
@click.option("--force", is_flag=True, help="Delete even when training data exists.")
@click.pass_context
def fv_delete(
    ctx: click.Context,
    name: str,
    version: int | None,
    yes: bool,
    force: bool,
) -> None:
    """Delete a feature view and its training datasets.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Feature view version.
        yes: Skip confirmation when True.
        force: Pass ``force=True`` to the SDK.
    """
    fv = _get_fv(ctx, name, version, exact=True)

    if not yes and not output.JSON_MODE:
        click.confirm(
            f"Delete feature view '{name}' v{getattr(fv, 'version', '?')}?",
            abort=True,
        )
    try:
        fv.delete(force=force) if force else fv.delete()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Delete failed: {exc}") from exc
    output.success("✓ Deleted feature view %s", name)


@fv_group.command("tags")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version.")
@click.pass_context
def fv_tags(ctx: click.Context, name: str, version: int | None) -> None:
    """Show all tags attached to a feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Feature view version.
    """
    fv = _get_fv(ctx, name, version)
    try:
        tags = fv.get_tags_metadata()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read tags: {exc}") from exc
    output.render_tags(tags)


@fv_group.command("add-tag")
@click.argument("name")
@click.argument("tag")
@click.option("--value", required=True, help="Tag value, JSON or a plain string.")
@click.option("--version", type=int, help="Feature view version.")
@click.pass_context
def fv_add_tag(
    ctx: click.Context, name: str, tag: str, value: str, version: int | None
) -> None:
    """Attach a tag (name/value pair) to a feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        tag: Tag name (a registered tag schema).
        value: Tag value, JSON or a plain string.
        version: Feature view version.
    """
    fv = _get_fv(ctx, name, version)
    try:
        fv.add_tag(name=tag, value=output.parse_tag_value(value))
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not add tag: {exc}") from exc
    output.success("✓ Added tag '%s' to %s", tag, name)


@fv_group.command("remove-tag")
@click.argument("name")
@click.argument("tag")
@click.option(
    "--version", type=int, help="Feature view version; required when multiple exist."
)
@click.pass_context
def fv_remove_tag(ctx: click.Context, name: str, tag: str, version: int | None) -> None:
    """Remove a tag from a feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        tag: Tag name.
        version: Feature view version.
    """
    fv = _get_fv(ctx, name, version, exact=True)
    try:
        fv.delete_tag(tag)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not remove tag: {exc}") from exc
    output.success("✓ Removed tag '%s' from %s", tag, name)


@fv_group.command("keywords")
@click.argument("name")
@click.option("--version", type=int, help="Feature view version.")
@click.pass_context
def fv_keywords(ctx: click.Context, name: str, version: int | None) -> None:
    """Show all keywords attached to a feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        version: Feature view version.
    """
    fv = _get_fv(ctx, name, version)
    try:
        keywords = fv.get_keywords_metadata()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read keywords: {exc}") from exc

    if output.JSON_MODE:
        output.print_json(
            {k: output.format_ts(v, empty=None) for k, v in (keywords or {}).items()}
        )
        return
    rows = [[k, output.format_ts(v)] for k, v in (keywords or {}).items()]
    output.print_table(["KEYWORD", "ADDED"], rows)


@fv_group.command("add-keyword")
@click.argument("name")
@click.argument("keyword")
@click.option("--version", type=int, help="Feature view version.")
@click.pass_context
def fv_add_keyword(
    ctx: click.Context, name: str, keyword: str, version: int | None
) -> None:
    """Attach a keyword to a feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        keyword: The keyword.
        version: Feature view version.
    """
    fv = _get_fv(ctx, name, version)
    try:
        fv.add_keywords([keyword])
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not add keyword: {exc}") from exc
    output.success("✓ Added keyword '%s' to %s", keyword, name)


@fv_group.command("remove-keyword")
@click.argument("name")
@click.argument("keyword")
@click.option(
    "--version", type=int, help="Feature view version; required when multiple exist."
)
@click.pass_context
def fv_remove_keyword(
    ctx: click.Context, name: str, keyword: str, version: int | None
) -> None:
    """Remove a keyword from a feature view.

    Args:
        ctx: Click context.
        name: Feature view name.
        keyword: The keyword.
        version: Feature view version.
    """
    fv = _get_fv(ctx, name, version, exact=True)
    try:
        fv.delete_keyword(keyword)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not remove keyword: {exc}") from exc
    output.success("✓ Removed keyword '%s' from %s", keyword, name)


# region Helpers


def _split_name_version(spec: str) -> tuple[str, int | None]:
    if ":" not in spec:
        return spec.strip(), None
    name, _, ver = spec.partition(":")
    try:
        return name.strip(), int(ver)
    except ValueError as exc:
        raise click.BadParameter(
            f"Invalid version in '{spec}': {exc}", param_hint="--feature-group"
        ) from exc


def _only_row_wise_udfs(graph: Any) -> bool:
    """Whether every transformation in `graph` computes each row from that row alone.

    A Python UDF runs one row at a time, and an Arrow UDF must not use other rows, since the rows it gets in one call differ between runtimes.
    """
    from hsfs.hopsworks_udf import UDFExecutionMode

    if graph is None:
        return True
    return all(
        tf.hopsworks_udf.execution_mode
        in (UDFExecutionMode.PYTHON, UDFExecutionMode.ARROW)
        for tf in graph.nodes
    )


def _read_bounded_batch(
    fv: Any, start_time: str | None, end_time: str | None, limit: int
) -> Any:
    """Read at most `limit` rows of the batch data, transformed as `get_batch_data` transforms them."""
    # Use the full read's inference projection and trained transformation graph.
    # `get_batch_data` initializes batch scoring on first use, and each command fetches a new feature view.
    fv.init_batch_scoring()
    server = fv._batch_scoring_server
    engine = fv._feature_view_engine
    engine._check_feature_group_accessibility(fv)
    query = engine._get_batch_query(
        fv,
        start_time,
        end_time,
        training_dataset_version=server.training_dataset_version,
    )
    # The query service treats a zero limit as unlimited.
    # A row still supplies the schema for a zero-row export.
    source_limit = max(limit, 1)
    if query._limit is not None and query._limit > 0:
        source_limit = min(source_limit, query._limit)
    graph = server._model_dependent_transformation_functions_execution_graph
    # A pandas UDF can use other rows even when the caller requests only the schema.
    if _only_row_wise_udfs(graph):
        query = query.limit(source_limit)
    frame = query.read(dataframe_type="pandas")
    if graph is not None and graph.nodes:
        # Batch scoring initialized without `n_processes` transforms in this process.
        frame = engine._apply_transformations(graph, frame, online=False)
    return frame.head(source_limit)


def _serving_key_types(fv: Any) -> dict[str, str]:
    """Resolve the declared feature type for each key accepted by the online lookup."""
    types = {}
    if fv.query is None:
        return types
    groups = {fg.id: fg for fg in fv.query.featuregroups}
    for key in fv.serving_keys:
        fg = key.feature_group
        if fg is None:
            continue
        # The serving-key DTO can contain just the group identity.
        # The expanded query holds its columns, including unselected keys.
        group = groups.get(fg.id, fg)
        feature = group.get_feature(key.feature_name)
        if feature is None and group is not fg:
            feature = fg.get_feature(key.feature_name)
        if feature is not None and isinstance(key.required_serving_key, str):
            # An optional joined key can reference a required key of the same name.
            # The required key defines the lookup type.
            kind = (feature.type or "").lower()
            if key.required:
                types[key.required_serving_key] = kind
            else:
                types.setdefault(key.required_serving_key, kind)
    return types


# The declared feature types whose lookup values are parsed, by the value they take.
_INTEGER_TYPES = frozenset({"tinyint", "smallint", "int", "integer", "bigint", "long"})
_FLOAT_TYPES = frozenset({"float", "double", "real"})
_BOOLEAN_TYPES = frozenset({"boolean", "bool"})
_BOOLEANS = {"true": True, "false": False}


def _entry_pairs(entry: str) -> list[tuple[str, Any]]:
    """The keys and values of an `--entry`, a JSON object or `key=value` pairs, duplicates kept so they can be refused."""
    if entry.lstrip().startswith("{"):
        try:
            # Keep decimal tokens exact until the declared feature type is known.
            return json.loads(entry, parse_float=str, object_pairs_hook=list)
        except ValueError as exc:
            raise click.BadParameter(
                f"Invalid JSON object: {exc}", param_hint="--entry"
            ) from exc
    pairs = []
    for item in entry.rstrip().removesuffix(",").split(","):
        key, sep, value = item.partition("=")
        if not sep:
            raise click.BadParameter(
                f"Expected key=value, got {item!r}.", param_hint="--entry"
            )
        pairs.append((key.strip(), value.strip()))
    return pairs


def _typed_value(value: Any, kind: str | None) -> Any:
    """`value` as the declared feature type `kind` takes it; raises ValueError or KeyError when it does not fit."""
    raw = str(value)
    if kind in _INTEGER_TYPES:
        return int(raw)
    if kind in _FLOAT_TYPES:
        number = float(raw)
        if not math.isfinite(number):
            raise ValueError
        return number
    if kind in _BOOLEAN_TYPES:
        return _BOOLEANS[raw.strip().lower()]
    return raw if kind else value


def _parse_entry(entry: str, fv: Any) -> dict[str, Any]:
    """Parse numeric and boolean bindings only when their serving key declares that type."""
    types = _serving_key_types(fv)
    out = {}
    for key, value in _entry_pairs(entry):
        if not key or key in out:
            raise click.BadParameter(
                f"Empty or duplicate key {key!r}.", param_hint="--entry"
            )
        if not isinstance(value, (str, bool, int)):
            raise click.BadParameter(
                f"{key} requires a scalar key.", param_hint="--entry"
            )
        kind = types.get(key)
        try:
            out[key] = _typed_value(value, kind)
        except (ValueError, KeyError) as exc:
            raise click.BadParameter(
                f"{key} requires a {kind} value.", param_hint="--entry"
            ) from exc
    return out


def _resolve_transforms(fs: Any, transforms: tuple[str, ...]) -> list[Any]:
    if not transforms:
        return []
    resolved: list[Any] = []
    for spec in transforms:
        if ":" not in spec:
            raise click.BadParameter(
                f"Transform '{spec}' must be 'function:column'.",
                param_hint="--transform",
            )
        fn_name, _, col = spec.partition(":")
        try:
            fn = fs.get_transformation_function(name=fn_name.strip())
        except Exception as exc:  # noqa: BLE001
            raise click.ClickException(
                f"Transformation '{fn_name}' not found: {exc}"
            ) from exc
        # The SDK pattern for attaching a TF to a column is calling the
        # HopsworksUdf with the column name as input.
        try:
            resolved.append(fn(col.strip()))
        except TypeError:
            resolved.append(fn)
    return resolved
