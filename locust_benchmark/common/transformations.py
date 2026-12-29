"""The feature group and feature views of the transformation function benchmarks."""

import numpy as np
import pandas as pd
from common.transformation_functions import (
    CHAIN_LENGTHS,
    ON_DEMAND,
    chain_transformations,
    custom_transformations,
)
from hsfs.builtin_transformations import (
    equal_frequency_binner,
    equal_width_binner,
    impute_category,
    impute_constant,
    impute_mean,
    impute_median,
    impute_mode,
    label_encoder,
    log_transform,
    min_max_scaler,
    one_hot_encoder,
    quantile_binner,
    quantile_transformer,
    rank_normalizer,
    robust_scaler,
    standard_scaler,
    top_k_categorical_binner,
    winsorize,
)


FEATURE_GROUP = "locust_transformation_fg"
# The description of what the setup creates, and the only resources it deletes.
OWNER = "Created by the transformation benchmarks of locust_benchmark."
COUNTRIES = [f"country_{i:02d}" for i in range(30)]
CHANNELS = ["web", "app", "store", "phone"]


def _generate_df(rows):
    rng = np.random.default_rng(0)
    score = rng.normal(size=rows)
    channel = rng.choice(CHANNELS, rows).astype(object)
    # One value in ten is missing, for the imputers.
    score[rng.random(rows) < 0.1] = np.nan
    channel[rng.random(rows) < 0.1] = None
    return pd.DataFrame(
        {
            "ip": range(rows),
            "amount": rng.lognormal(3, 1.5, rows),
            "balance": rng.lognormal(7, 1, rows),
            "score": score,
            "country": rng.choice(COUNTRIES, rows),
            "channel": channel,
            "purchased_at": pd.Timestamp("2026-01-01")
            + pd.to_timedelta(rng.integers(0, 365 * 24 * 3600, rows), unit="s"),
            "budget": rng.uniform(100, 1000, rows),
        }
    )


def _builtin_transformations(kind):
    return {
        "scaling": [
            min_max_scaler("amount"),
            standard_scaler("amount"),
            robust_scaler("amount"),
            log_transform("amount"),
            quantile_transformer("amount"),
            rank_normalizer("amount"),
            winsorize("amount"),
        ],
        "encoding": [label_encoder("country"), one_hot_encoder("country")],
        "binning": [
            equal_width_binner("amount"),
            equal_frequency_binner("amount"),
            quantile_binner("amount"),
            top_k_categorical_binner("country"),
        ],
        "imputation": [
            impute_mean("score"),
            impute_median("score"),
            impute_constant("score"),
            impute_mode("channel"),
            impute_category("channel"),
        ],
    }[kind]


# The feature views by the name they have in the results: the features each selects, and its transformations.
# `untransformed` reads the same row as the custom and chain ones and transforms nothing, so the difference to it is the cost of the transformations.
_CUSTOM_FEATURES = ["ip", "amount", "balance", "country", "purchased_at"]
FEATURE_VIEWS = {
    "untransformed": (_CUSTOM_FEATURES, lambda: []),
    **{
        f"custom_{mode}": (
            [*_CUSTOM_FEATURES, f"budget_share_{mode}"],
            lambda mode=mode: custom_transformations(mode),
        )
        for mode in ON_DEMAND
    },
    **{
        f"builtin_{kind}": (
            ["ip", "amount", "score", "country", "channel"],
            lambda kind=kind: _builtin_transformations(kind),
        )
        for kind in ("scaling", "encoding", "binning", "imputation")
    },
    **{
        f"chain{length}_{mode}": (
            _CUSTOM_FEATURES,
            lambda mode=mode, length=length: chain_transformations(mode, length),
        )
        for length in CHAIN_LENGTHS
        for mode in ON_DEMAND
    },
}


def create_transformation_feature_views(client):
    """Create the feature group with its data, the feature views that are missing, and training data for the ones that need its statistics.

    With `recreate_feature_group`, drop the feature group and its feature views first.

    Raises:
        RuntimeError: If a feature group or view has the name of one of the benchmark's but was not created by it.
    """
    fs = client.fs
    fg = fs.get_feature_group(FEATURE_GROUP, 1)
    if fg is not None and fg.description != OWNER:
        raise RuntimeError(
            f"Feature group {FEATURE_GROUP} was not created by this benchmark. Rename or delete it."
        )
    existing = {}
    for name in FEATURE_VIEWS:
        found = fs.get_feature_view(f"locust_{name}", 1)
        if found is None:
            continue
        if (
            fg is None
            or found.description != OWNER
            or found.query._left_feature_group.id != fg.id
        ):
            raise RuntimeError(
                f"Feature view {found.name} was not created by this benchmark. Rename or delete it."
            )
        existing[name] = found
    if fg is not None and client.recreate_feature_group:
        for found in existing.values():
            found.delete()
        existing = {}
        fg.delete()
        fg = None

    if fg is None:
        fg = fs.create_feature_group(
            name=FEATURE_GROUP,
            version=1,
            description=OWNER,
            primary_key=["ip"],
            online_enabled=True,
            statistics_config=False,
            online_config={"table_space": client.tablespace}
            if client.tablespace
            else None,
            transformation_functions=[
                function("amount", "budget") for function in ON_DEMAND.values()
            ],
        )
        fg.insert(
            _generate_df(client.rows),
            write_options={
                "internal_kafka": not client.external,
                "wait_for_job": True,
                "wait_for_online_ingestion": True,
            },
        )
    for name, (features, transformations) in FEATURE_VIEWS.items():
        if name in existing:
            continue
        fv = fs.create_feature_view(
            name=f"locust_{name}",
            version=1,
            description=OWNER,
            query=fg.select(features),
            transformation_functions=transformations(),
        )
        if name.startswith("builtin"):
            # As a Spark job: the in-memory training data of a Python client has no histograms, without which impute_mode and top_k_categorical_binner change nothing.
            fv.create_training_data(
                data_format="parquet",
                statistics_config=False,
                write_options={"wait_for_job": True},
            )
        print(f"Created feature view {fv.name}")


def get_transformation_fv(client, name):
    """A feature view of the benchmark, ready to serve."""
    fv = client.fs.get_feature_view(f"locust_{name}", 1)
    if fv is None:
        raise RuntimeError(
            f"Feature view locust_{name} does not exist. Run create_transformation_feature_views.py first."
        )
    fv.init_serving(1 if name.startswith("builtin") else None, external=client.external)
    return fv
