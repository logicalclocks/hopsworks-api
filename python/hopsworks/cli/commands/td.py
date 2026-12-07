"""``hops td`` — list, materialize, and retrieve training datasets.

The underlying SDK API produces two-sided tuples for labelled views
(``features_df, labels_df``); when no labels are declared the second value is
``None`` and we render just the feature frame.
"""

from __future__ import annotations

import math
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import click
from hopsworks.cli import lineage, output, session, versions


@click.group("td")
def td_group() -> None:
    """Training dataset commands."""


@td_group.command("list")
@click.argument("feature_view")
@click.argument("fv_version", type=int, required=False)
@click.option(
    "--version",
    "version_opt",
    type=int,
    help="Feature view version; same as the positional FV_VERSION. Defaults to latest.",
)
@click.pass_context
def td_list(
    ctx: click.Context,
    feature_view: str,
    fv_version: int | None,
    version_opt: int | None,
) -> None:
    """List training dataset versions generated from a feature view.

    The FV version can be given positionally (``td list <fv> 2``, matching
    ``td compute``) or via ``--version``; the positional form wins.

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        fv_version: Feature view version (positional, optional).
        version_opt: Feature view version (``--version``, optional).
    """
    version = fv_version if fv_version is not None else version_opt
    fs = session.get_feature_store(ctx)
    try:
        fv = versions.feature_view(fs, feature_view, version)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(
            f"Feature view '{feature_view}' not found: {exc}"
        ) from exc
    if fv is None:
        raise click.ClickException(f"Feature view '{feature_view}' not found.")

    try:
        tds = fv.get_training_datasets()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not list training datasets: {exc}") from exc

    rows = []
    for td in tds or []:
        rows.append(
            [
                getattr(td, "version", "?"),
                getattr(td, "data_format", "-"),
                getattr(td, "coalesce", "-"),
                _format_splits(td),
            ]
        )
    output.print_table(["VERSION", "FORMAT", "COALESCE", "SPLITS"], rows)


@td_group.command("compute")
@click.argument("feature_view")
@click.argument("fv_version", type=int)
@click.option("--split", help='Train/test split, e.g. "train:0.8,test:0.2".')
@click.option("--start-time", "start_time", help="ISO timestamp lower bound.")
@click.option("--end-time", "end_time", help="ISO timestamp upper bound.")
@click.option("--description", default="", help="Training dataset description.")
@click.option(
    "--format",
    "data_format",
    default="parquet",
    show_default=True,
    help="Output format.",
)
@click.pass_context
def td_compute(
    ctx: click.Context,
    feature_view: str,
    fv_version: int,
    split: str | None,
    start_time: str | None,
    end_time: str | None,
    description: str,
    data_format: str,
) -> None:
    """Materialize a training dataset from a feature view.

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        fv_version: Feature view version.
        split: Comma-separated ``name:ratio`` split definitions.
        start_time: ISO timestamp lower bound.
        end_time: ISO timestamp upper bound.
        description: Free-form description.
        data_format: Output format (parquet, csv, tfrecord, ...).
    """
    splits = _parse_splits(split)
    # A random split has no time window: the split's own time bounds would turn it into a time split.
    if splits and (start_time or end_time):
        raise click.UsageError(
            "--start-time and --end-time cannot be used with --split."
        )
    fv = _get_fv(ctx, feature_view, fv_version)

    try:
        if "validation" in splits:
            td_version, _ = fv.create_train_validation_test_split(
                validation_size=splits["validation"],
                test_size=splits["test"],
                description=description,
                data_format=data_format,
            )
        elif splits:
            td_version, _ = fv.create_train_test_split(
                test_size=splits["test"],
                description=description,
                data_format=data_format,
            )
        else:
            td_version, _ = fv.create_training_data(
                description=description,
                data_format=data_format,
                start_time=start_time or "",
                end_time=end_time or "",
            )
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(
            f"Could not materialize training data: {exc}"
        ) from exc

    output.success(
        "✓ Materialized training dataset v%s for %s", td_version, feature_view
    )
    if output.JSON_MODE:
        output.print_json(
            {"feature_view": feature_view, "td_version": td_version, "splits": splits}
        )


@td_group.command("read")
@click.argument("feature_view")
@click.argument("fv_version", type=int)
@click.option(
    "--td-version",
    "td_version",
    type=int,
    required=True,
    help="Training dataset version to retrieve.",
)
@click.option(
    "--split", type=click.Choice(["train", "validation", "test"]), help="Split to read."
)
@click.option("--output", "output_file", type=click.Path(), help="Write to a file.")
@click.option(
    "--n",
    type=click.IntRange(min=0),
    default=100,
    show_default=True,
    help="Max rows to render.",
)
@click.pass_context
def td_read(
    ctx: click.Context,
    feature_view: str,
    fv_version: int,
    td_version: int,
    split: str | None,
    output_file: str | None,
    n: int,
) -> None:
    """Retrieve a previously materialized training dataset.

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        fv_version: Feature view version.
        td_version: Training dataset version.
        split: Optional split name.
        output_file: Optional file to write the dataframe to.
        n: Max rows rendered when no ``--output`` file is given.
    """
    fv = _get_fv(ctx, feature_view, fv_version)
    scope = nullcontext()
    if output_file and Path(output_file).suffix.lower() == ".parquet":
        from hsfs.engine._pandas_export import _preserve_parquet_maps

        scope = _preserve_parquet_maps()
    try:
        with scope as parquet_read:
            if split:
                features, labels = _read_split(fv, td_version, split)
            else:
                features, labels = fv.get_training_data(
                    training_dataset_version=td_version, dataframe_type="pandas"
                )
        df = features
        if labels is not None:
            import pandas as pd

            # Different indexes can reorder the first row when pandas aligns them.
            if not output_file and features.index.equals(labels.index):
                features = features.head(n)
                labels = labels.head(n)
            df = pd.concat([features, labels], axis=1)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read training data: {exc}") from exc

    if output_file:
        output.write_dataframe(
            df,
            output_file,
            parquet_features=lambda: (
                parquet_read.training_schema
                if parquet_read is not None and parquet_read.training_schema is not None
                else fv.get_training_dataset_schema(td_version)
            ),
        )
        output.success("✓ Wrote %d rows to %s", len(df), output_file)
        return

    output.print_frame(df.head(n))


@td_group.command("delete")
@click.argument("feature_view")
@click.argument("fv_version", type=int)
@click.option(
    "--td-version", "td_version", type=int, help="Specific TD version to delete."
)
@click.option("--yes", is_flag=True, help="Skip confirmation prompt.")
@click.pass_context
def td_delete(
    ctx: click.Context,
    feature_view: str,
    fv_version: int,
    td_version: int | None,
    yes: bool,
) -> None:
    """Delete a training dataset (single version or all).

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        fv_version: Feature view version.
        td_version: Specific TD version; deletes all when omitted.
        yes: Skip confirmation when True.
    """
    fv = _get_fv(ctx, feature_view, fv_version)
    if not yes and not output.JSON_MODE:
        target = f"v{td_version}" if td_version else "ALL versions"
        click.confirm(
            f"Delete training dataset {target} for {feature_view} v{fv_version}?",
            abort=True,
        )
    try:
        if td_version is not None:
            fv.delete_training_dataset(training_dataset_version=td_version)
        else:
            fv.delete_all_training_datasets()
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Delete failed: {exc}") from exc
    output.success("✓ Deleted training dataset for %s", feature_view)


@td_group.command("lineage")
@click.argument("feature_view")
@click.argument("fv_version", type=int, required=False)
@click.option(
    "--version",
    "version_opt",
    type=int,
    help="Feature view version; same as the positional FV_VERSION. Defaults to latest.",
)
@click.option(
    "--td-version",
    type=int,
    help="Training dataset version to trace downstream models for.",
)
@click.pass_context
def td_lineage(
    ctx: click.Context,
    feature_view: str,
    fv_version: int | None,
    version_opt: int | None,
    td_version: int | None,
) -> None:
    """Show lineage for training datasets of a feature view.

    Training datasets inherit their upstream lineage from the parent feature
    view (its parent feature groups).
    Downstream covers models trained on the dataset; pass ``--td-version`` to
    scope downstream models to a single training dataset version.

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        fv_version: Feature view version (positional, optional).
        version_opt: Feature view version (``--version``, optional).
        td_version: Training dataset version to scope downstream models.
    """
    version = fv_version if fv_version is not None else version_opt
    fv = _get_fv(ctx, feature_view, version)
    td_suffix = f" td v{td_version}" if td_version is not None else ""
    label = (
        f"training datasets of feature view "
        f"{getattr(fv, 'name', feature_view)} v{getattr(fv, 'version', '?')}{td_suffix}"
    )
    sections = [
        (
            "upstream",
            "parent_feature_group",
            lineage.fetch(fv.get_parent_feature_groups),
        ),
        (
            "downstream",
            "model",
            lineage.fetch(
                lambda: fv.get_models_provenance(training_dataset_version=td_version)
            ),
        ),
    ]
    lineage.render(label, sections)


@td_group.command("keywords")
@click.argument("feature_view")
@click.argument("td_version", type=int)
@click.option("--fv-version", "fv_version", type=int, help="Feature view version.")
@click.pass_context
def td_keywords(
    ctx: click.Context, feature_view: str, td_version: int, fv_version: int | None
) -> None:
    """Show all keywords attached to a training dataset.

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        td_version: Training dataset version.
        fv_version: Feature view version; latest if omitted.
    """
    fv = _get_fv(ctx, feature_view, fv_version)
    try:
        keywords = fv.get_training_dataset_keywords_metadata(td_version)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not read keywords: {exc}") from exc

    if output.JSON_MODE:
        output.print_json(
            {k: output.format_ts(v, empty=None) for k, v in (keywords or {}).items()}
        )
        return
    rows = [[k, output.format_ts(v)] for k, v in (keywords or {}).items()]
    output.print_table(["KEYWORD", "ADDED"], rows)


@td_group.command("add-keyword")
@click.argument("feature_view")
@click.argument("td_version", type=int)
@click.argument("keyword")
@click.option("--fv-version", "fv_version", type=int, help="Feature view version.")
@click.pass_context
def td_add_keyword(
    ctx: click.Context,
    feature_view: str,
    td_version: int,
    keyword: str,
    fv_version: int | None,
) -> None:
    """Attach a keyword to a training dataset.

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        td_version: Training dataset version.
        keyword: The keyword.
        fv_version: Feature view version; latest if omitted.
    """
    fv = _get_fv(ctx, feature_view, fv_version)
    try:
        fv.add_training_dataset_keywords(td_version, [keyword])
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not add keyword: {exc}") from exc
    output.success(
        "✓ Added keyword '%s' to %s td v%s", keyword, feature_view, td_version
    )


@td_group.command("remove-keyword")
@click.argument("feature_view")
@click.argument("td_version", type=int)
@click.argument("keyword")
@click.option(
    "--fv-version",
    "fv_version",
    type=int,
    help="Feature view version; required when multiple exist.",
)
@click.pass_context
def td_remove_keyword(
    ctx: click.Context,
    feature_view: str,
    td_version: int,
    keyword: str,
    fv_version: int | None,
) -> None:
    """Remove a keyword from a training dataset.

    Args:
        ctx: Click context.
        feature_view: Feature view name.
        td_version: Training dataset version.
        keyword: The keyword.
        fv_version: Feature view version; latest if omitted.
    """
    fv = _get_fv(ctx, feature_view, fv_version, exact=True)
    try:
        fv.delete_training_dataset_keyword(td_version, keyword)
    except Exception as exc:  # noqa: BLE001
        raise click.ClickException(f"Could not remove keyword: {exc}") from exc
    output.success(
        "✓ Removed keyword '%s' from %s td v%s", keyword, feature_view, td_version
    )


def _get_fv(
    ctx: click.Context, name: str, version: int | None, exact: bool = False
) -> Any:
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


def _format_splits(td: Any) -> str:
    """Render every split as ``name:pct`` for the SPLITS column.

    Distinguishes a multi-split TD from a single-split one. Metadata only (no
    data read); row counts would need materializing each split.
    """
    splits = getattr(td, "splits", None) or []
    if not splits:
        return "-"
    parts = []
    for s in splits:
        name = getattr(s, "name", "?")
        pct = getattr(s, "percentage", None)
        parts.append(f"{name}:{pct:g}" if pct is not None else str(name))
    return "/".join(parts)


def _read_split(fv: Any, version: int, split: str) -> tuple[Any, Any]:
    if split != "validation":
        try:
            train, test, y_train, y_test = fv.get_train_test_split(
                training_dataset_version=version, dataframe_type="pandas"
            )
        except ValueError as exc:
            # The SDK rejects a three-way dataset before reading any rows and identifies the appropriate reader in its diagnostic.
            if "feature_view.get_train_validation_test_split" not in str(exc):
                raise
        else:
            return (train, y_train) if split == "train" else (test, y_test)

    train, validation, test, y_train, y_validation, y_test = (
        fv.get_train_validation_test_split(
            training_dataset_version=version, dataframe_type="pandas"
        )
    )
    splits = {
        "train": (train, y_train),
        "validation": (validation, y_validation),
        "test": (test, y_test),
    }
    return splits[split]


def _valid_splits(ratios: dict[str, float]) -> bool:
    """Whether there is a test split, every ratio is between 0 and 1, and they total 1."""
    if "test" not in ratios:
        return False
    if not all(0 < ratio < 1 for ratio in ratios.values()):
        return False
    return math.isclose(sum(ratios.values()), 1)


def _parse_splits(spec: str | None) -> dict[str, float]:
    if not spec:
        return {}
    out: dict[str, float] = {}
    for item in spec.rstrip().removesuffix(",").split(","):
        item = item.strip()
        name, _, ratio = item.partition(":")
        name = name.strip()
        if name in out or name not in ("train", "validation", "test"):
            raise click.BadParameter(
                f"Invalid or duplicate split '{name}'.", param_hint="--split"
            )
        try:
            out[name] = float(ratio)
        except ValueError as exc:
            raise click.BadParameter(
                f"Invalid split ratio '{ratio}': {exc}", param_hint="--split"
            ) from exc
    if "train" in out and "test" not in out:
        out["test"] = 1 - sum(out.values())
    if "train" not in out:
        out["train"] = 1 - sum(out.values())
    if not _valid_splits(out):
        raise click.BadParameter(
            "Use train and test splits, optionally validation, with positive ratios totaling 1.",
            param_hint="--split",
        )
    return out
