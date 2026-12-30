#
#   Copyright 2024, 2025 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#

"""The built-in transformation functions as they were before Arrow, the reference for the Arrow ones."""

from __future__ import annotations

import contextlib

import numpy as np
import pandas as pd
from hopsworks_common import constants
from hsfs.hopsworks_udf import udf
from hsfs.transformation_statistics import TransformationStatistics


feature_statistics = TransformationStatistics("feature")


@udf(float, drop=["feature"])
def min_max_scaler(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    # Online, the feature is a single value: a missing one gives NaN, as it does offline.
    if feature is None:
        return float("nan")
    min_val = statistics.feature.min
    max_val = statistics.feature.max
    if pd.isna(min_val) or pd.isna(max_val) or max_val == min_val:
        return feature - (min_val if not pd.isna(min_val) else 0)
    return (feature - min_val) / (max_val - min_val)


@udf(float, drop=["feature"])
def standard_scaler(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    # Online, the feature is a single value: a missing one gives NaN, as it does offline.
    if feature is None:
        return float("nan")
    mean = statistics.feature.mean
    stddev = statistics.feature.std_dev
    if pd.isna(mean):
        return feature
    if pd.isna(stddev) or stddev == 0:
        return feature - mean
    return (feature - mean) / stddev


@udf(float, drop=["feature"], mode="pandas")
def robust_scaler(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    percentiles = statistics.feature.percentiles
    scaled_feature = feature.astype("float64")
    if not percentiles or len(percentiles) < 75:
        return scaled_feature

    q1 = percentiles[24]
    q2 = percentiles[49]
    q3 = percentiles[74]
    iqr = q3 - q1

    if pd.isna(iqr) or iqr == 0:
        # Constant feature or invalid IQR: center only
        return scaled_feature - q2

    return (scaled_feature - q2) / iqr


@udf(int, drop=["feature"], mode="pandas")
def label_encoder(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    # Missing values get no code: they cannot be sorted with the categories, and missing data stays missing.
    unique_data = sorted(
        value for value in statistics.feature.unique_values if not pd.isna(value)
    )
    value_to_index = {value: index for index, value in enumerate(unique_data)}
    # Unknown categories not present in training dataset are encoded as -1.
    return pd.Series(
        [
            value_to_index.get(data, -1) if not pd.isna(data) else pd.NA
            for data in feature
        ],
        dtype="Int64",
        index=feature.index,
    )


@udf(bool, drop=["feature"], mode="pandas")
def one_hot_encoder(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    unique_data = list(statistics.feature.unique_values)
    # Sorting by columns so as to maintain consistency in column order.
    # A missing value cannot be sorted with the categories, so its column goes last.
    # It keeps that column because the output width is the number of unique values in the statistics.
    categories = sorted(value for value in unique_data if not pd.isna(value))
    missing = [value for value in unique_data if pd.isna(value)]

    # One hot encode features. Re-indexing to set missing categories to False and drop categories not in training data statistics.
    # Hence one-hot encoded features would have all categories as False when a category not in training dataset is encountered.
    return pd.get_dummies(feature, dtype="bool").reindex(
        categories + missing, axis=1, fill_value=False
    )


@udf(float, drop=["feature"], mode="pandas")
def log_transform(feature: pd.Series) -> pd.Series:
    # Ensure float dtype and handle NaNs; values <= 0 become NaN
    numeric_feature = feature.astype("float64")
    return pd.Series(
        np.where(numeric_feature > 0, np.log(numeric_feature), np.nan),
        index=feature.index,
    )


@udf(int, drop=["feature"], mode="pandas")
def equal_width_binner(
    feature: pd.Series,
    statistics: TransformationStatistics = feature_statistics,
    context: dict | None = None,
) -> pd.Series:
    numerical_feature = feature.astype("float64")
    min_v = statistics.feature.min
    max_v = statistics.feature.max

    # Handle degenerate/constant features
    if pd.isna(min_v) or pd.isna(max_v) or min_v == max_v:
        result = pd.Series(0, index=feature.index, dtype="Int64")
        result[numerical_feature.isna()] = pd.NA
        return result

    # Get number of bins from context, default to 10
    ctx = context or {}

    bins = 10
    with contextlib.suppress(ValueError, TypeError):
        bins = max(2, int(ctx.get("n_bins", bins)))  # Ensure at least 2 bins

    edges = np.linspace(min_v, max_v, num=bins + 1)
    edges[0] = -np.inf
    edges[-1] = np.inf
    binned = pd.cut(
        numerical_feature,
        bins=edges,
        labels=False,
        include_lowest=True,
        right=True,
        duplicates="drop",
    )

    # Convert to nullable integer type
    return binned.astype("Int64")


@udf(int, drop=["feature"], mode="pandas")
def equal_frequency_binner(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    s = feature.astype("float64")
    percentiles = statistics.feature.percentiles
    if not percentiles or len(percentiles) < 75:
        result = pd.Series(0, index=feature.index, dtype="Int64")
        result[s.isna()] = pd.NA
        return result

    q1 = percentiles[24]
    q2 = percentiles[49]
    q3 = percentiles[74]

    # Check if we have valid quartiles
    if any(pd.isna([q1, q2, q3])):
        # Invalid statistics: assign all to bin 0
        result = pd.Series(0, index=feature.index, dtype="Int64")
        result[s.isna()] = pd.NA
        return result

    # Create bin edges with infinity boundaries
    edges = np.array([-np.inf, q1, q2, q3, np.inf])

    # Remove duplicate edges (handles constant features)
    edges = np.unique(edges)

    if len(edges) < 2:
        # Degenerate case: assign all to bin 0
        result = pd.Series(0, index=feature.index, dtype="Int64")
        result[s.isna()] = pd.NA
        return result

    binned = pd.cut(
        s,
        bins=edges,
        labels=False,
        include_lowest=True,
        right=True,
        duplicates="drop",  # Safety net, though we've already handled this
    )

    # Convert to nullable integer
    return binned.astype("Int64")


@udf(int, drop=["feature"], mode="pandas")
def quantile_binner(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    numerical_feature = feature.astype("float64")

    # Use quartiles: 25th, 50th, 75th percentiles
    p = statistics.feature.percentiles
    if not p or len(p) < 75:
        result = pd.Series(0, index=feature.index, dtype="Int64")
        result[numerical_feature.isna()] = pd.NA
        return result

    q25 = p[24]  # Q1
    q50 = p[49]  # Q2 (median)
    q75 = p[74]  # Q3

    # Check if we have valid quartiles
    if any(pd.isna([q25, q50, q75])):
        result = pd.Series(0, index=feature.index, dtype="Int64")
        result[numerical_feature.isna()] = pd.NA
        return result

    # Create bin edges with infinity boundaries
    edges = np.array([-np.inf, q25, q50, q75, np.inf])

    # Remove duplicate edges (handles constant features)
    edges = np.unique(edges)

    if len(edges) < 2:
        # Degenerate case: assign all to bin 0
        result = pd.Series(0, index=feature.index, dtype="Int64")
        result[numerical_feature.isna()] = pd.NA
        return result

    binned = pd.cut(
        numerical_feature,
        bins=edges,
        labels=False,
        include_lowest=True,
        right=True,
        duplicates="drop",
    )

    # Convert to nullable integer
    return binned.astype("Int64")


@udf(float, drop=["feature"], mode="pandas")
def quantile_transformer(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    numerical_feature = feature.astype("float64")
    percentiles = statistics.feature.percentiles

    if not percentiles or len(percentiles) < 2:
        return numerical_feature

    # Deduplicate percentiles to ensure strictly increasing xp for np.interp.
    # Constant/low-cardinality features can produce duplicate percentile values.
    pct_array = np.asarray(percentiles, dtype="float64")
    quantile_pos = np.linspace(0, 1, len(pct_array))
    unique_mask = np.concatenate(([True], np.diff(pct_array) > 0))
    pct_unique = pct_array[unique_mask]
    pos_unique = quantile_pos[unique_mask]

    if len(pct_unique) < 2:
        # All percentiles identical (constant feature) — map everything to 0.5
        result = np.where(numerical_feature.isna(), np.nan, 0.5)
        return pd.Series(result, index=feature.index)

    # Handle NaN values
    result = np.full(len(numerical_feature), np.nan)
    valid_mask = ~numerical_feature.isna()

    if valid_mask.any():
        valid_values = numerical_feature[valid_mask].values
        quantile_positions = np.interp(valid_values, pct_unique, pos_unique)
        result[valid_mask] = quantile_positions

    return pd.Series(result, index=feature.index)


@udf(float, drop=["feature"], mode="pandas")
def rank_normalizer(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    numerical_feature = feature.astype("float64")
    percentiles = statistics.feature.percentiles

    if not percentiles or len(percentiles) < 2:
        return numerical_feature

    # Handle NaN values
    result = np.full(len(numerical_feature), np.nan)
    valid_mask = ~numerical_feature.isna()

    if valid_mask.any():
        valid_values = numerical_feature[valid_mask].values
        # For each value, find what percentile it corresponds to
        # Using searchsorted to find the position in the sorted percentiles
        ranks = np.searchsorted(percentiles, valid_values, side="right") / len(
            percentiles
        )
        # Clip to [0, 1] range
        ranks = np.clip(ranks, 0.0, 1.0)
        result[valid_mask] = ranks

    return pd.Series(result, index=feature.index)


@udf(float, drop=["feature"], mode="pandas")
def winsorize(
    feature: pd.Series,
    statistics: TransformationStatistics = feature_statistics,
    context: dict | None = None,
) -> pd.Series:
    numerical_feature = feature.astype("float64")
    percentiles = statistics.feature.percentiles

    if not percentiles or len(percentiles) < 2:
        return numerical_feature

    # Defaults: 1 and 99 percentiles
    ctx = context or {}
    li = 1
    with contextlib.suppress(ValueError, TypeError):
        li = int(round(float(ctx.get("p_low", li))))
    ui = 99
    with contextlib.suppress(ValueError, TypeError):
        ui = int(round(float(ctx.get("p_high", ui))))

    # Bound indices
    max_idx = len(percentiles) - 1
    li = max(0, min(max_idx, li))
    ui = max(0, min(max_idx, ui))

    # Ensure li < ui
    if li >= ui:
        li, ui = 1, min(99, max_idx)

    lower = percentiles[li]
    upper = percentiles[ui]

    # Invalid bounds -> return unchanged
    if pd.isna(lower) or pd.isna(upper) or lower >= upper:
        return numerical_feature

    # Winsorize (no rows dropped), preserving NaN values
    clipped = numerical_feature.clip(lower=lower, upper=upper)

    return pd.Series(clipped, index=feature.index)


@udf(str, drop=["feature"], mode="pandas")
def top_k_categorical_binner(
    feature: pd.Series,
    statistics: TransformationStatistics = feature_statistics,
    context: dict | None = None,
) -> pd.Series:
    ctx = context or {}
    # Get parameters from context
    top_n = ctx.get("top_n", 10)
    other_label = ctx.get("other_label", "Other")

    # Get histogram from training statistics (contains value counts)
    histogram = statistics.feature.histogram

    # Determine which categories to keep based on frequency
    if histogram is not None and isinstance(histogram, list):
        # Sort categories by count (descending) and keep top N
        sorted_categories = sorted(
            histogram, key=lambda x: x.get("count", 0), reverse=True
        )
        frequent_categories = {item["value"] for item in sorted_categories[:top_n]}
    else:
        # Fallback: if no histogram available, use unique_values (keeps all)
        unique_values = statistics.feature.unique_values
        if unique_values is not None:
            frequent_categories = set(list(unique_values)[:top_n])
        else:
            # No statistics available: return feature unchanged
            return feature

    # Map rare and unseen categories to other_label
    def map_category(value):
        if pd.isna(value):
            return pd.NA
        return value if value in frequent_categories else other_label

    return feature.map(map_category)


# region Imputation


@udf(float, drop=["feature"], mode="pandas")
def impute_mean(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    fill = statistics.feature.mean
    s = feature.astype("float64")
    return s if pd.isna(fill) else s.fillna(fill)


@udf(float, drop=["feature"], mode="pandas")
def impute_median(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    percentiles = statistics.feature.percentiles
    median = percentiles[49] if percentiles and len(percentiles) > 49 else None
    s = feature.astype("float64")
    return s if median is None or pd.isna(median) else s.fillna(median)


@udf(float, drop=["feature"], mode="pandas")
def impute_constant(
    feature: pd.Series,
    context: dict | None = None,
) -> pd.Series:
    ctx = context or {}
    fill = 0.0
    with contextlib.suppress(ValueError, TypeError):
        fill = float(ctx.get("value", fill))
    return feature.astype("float64").fillna(fill)


@udf(str, drop=["feature"], mode="pandas")
def impute_mode(
    feature: pd.Series, statistics: TransformationStatistics = feature_statistics
) -> pd.Series:
    histogram = statistics.feature.histogram
    if not histogram:
        return feature.astype(str).where(feature.notna(), other=pd.NA)
    sorted_hist = sorted(histogram, key=lambda x: x["count"], reverse=True)
    mode_value = str(sorted_hist[0]["value"])
    return feature.where(feature.notna(), other=mode_value)


@udf(str, drop=["feature"], mode="pandas")
def impute_category(
    feature: pd.Series,
    context: dict | None = None,
) -> pd.Series:
    ctx = context or {}
    sentinel = str(ctx.get("value", constants.TRANSFORMATIONS.MISSING))
    return feature.where(feature.notna(), other=sentinel)
