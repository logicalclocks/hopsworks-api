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

from __future__ import annotations

import contextlib

import numpy as np
import pandas as pd
from hopsworks_apigen import public
from hopsworks_common import constants
from hsfs.hopsworks_udf import udf
from hsfs.transformation_statistics import TransformationStatistics


# Optional: the functions can be defined without it, and an Arrow UDF has `pa` and `pc` in scope when it runs.
with contextlib.suppress(ImportError):
    import pyarrow as pa
    import pyarrow.compute as pc

# The source of each function is stored with the feature view that uses it, and runs on the client version that reads it.
# A function therefore contains all it needs apart from the imports above.

feature_statistics = TransformationStatistics("feature")


@public
@udf(float, drop=["feature"], mode="arrow")
def min_max_scaler(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    values = pc.cast(feature, pa.float64(), safe=False)
    min_val = statistics.feature.min
    max_val = statistics.feature.max
    if pd.isna(min_val) or pd.isna(max_val) or max_val == min_val:
        return pc.subtract(values, 0.0 if pd.isna(min_val) else float(min_val))
    return pc.divide(pc.subtract(values, float(min_val)), float(max_val - min_val))


@public
@udf(float, drop=["feature"], mode="arrow")
def standard_scaler(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    values = pc.cast(feature, pa.float64(), safe=False)
    mean = statistics.feature.mean
    stddev = statistics.feature.std_dev
    if pd.isna(mean):
        return values
    if pd.isna(stddev) or stddev == 0:
        return pc.subtract(values, float(mean))
    return pc.divide(pc.subtract(values, float(mean)), float(stddev))


@public
@udf(float, drop=["feature"], mode="arrow")
def robust_scaler(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Robust scaling using median and IQR.

    Scales a feature by removing the median and dividing by the interquartile range (IQR = Q3 - Q1).
    This makes the transformation robust to outliers.
    If IQR is zero (constant feature), the function centers the data by the median without scaling to avoid division by zero.

    Parameters:
        feature: Numeric feature to scale.
        statistics: Training statistics providing percentile values; populated automatically.

    Returns:
        Array of doubles centered on the median and scaled by IQR.
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    percentiles = statistics.feature.percentiles
    if not percentiles or len(percentiles) < 75:
        return values

    q1 = percentiles[24]
    q2 = percentiles[49]
    q3 = percentiles[74]
    iqr = q3 - q1

    if pd.isna(iqr) or iqr == 0:
        # Constant feature or invalid IQR: center only
        return pc.subtract(values, float(q2))

    return pc.divide(pc.subtract(values, float(q2)), float(iqr))


@public
@udf(int, drop=["feature"], mode="arrow")
def label_encoder(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    # A missing value cannot be sorted with the categories
    categories = sorted(
        value for value in statistics.feature.unique_values if not pd.isna(value)
    )
    # -0.0 and 0.0 are the same category
    values = pc.add(feature, 0.0) if pa.types.is_floating(feature.type) else feature
    try:
        known = pa.array(categories)
        is_text = pa.types.is_string(values.type) or pa.types.is_large_string(
            values.type
        )
        if pa.types.is_string(known.type) != is_text:
            # Once cast, the text "1" would match the number 1
            raise pa.ArrowTypeError("text and other categories")
        if pa.types.is_boolean(known.type) != pa.types.is_boolean(values.type):
            # Once cast to booleans, every number but 0 would match True
            raise pa.ArrowTypeError("boolean and other categories")
        if pa.types.is_floating(known.type):
            known = pc.add(known, 0.0)
        if pa.types.is_date(known.type) != pa.types.is_date(values.type):
            # A date never equals a time stamp, which once cast to a date would match it
            raise pa.ArrowTypeError("dates and other categories")
        lookup = known.cast(values.type)
        if not lookup.cast(known.type).equals(known):
            # A cast that changes a category would let it match another value
            raise pa.ArrowTypeError("categories that change when cast")
        codes = pc.index_in(values, value_set=lookup)
    except pa.ArrowException:
        # The statistics hold another type than the feature, or one that Arrow cannot look up
        index = {value: code for code, value in enumerate(categories)}
        codes = pa.array(
            [index.get(value) for value in feature.to_pylist()], type=pa.int32()
        )
    # Unknown categories not present in training dataset are encoded as -1, and missing data stays missing
    return pc.if_else(
        pc.is_null(feature), pa.scalar(None, pa.int32()), pc.fill_null(codes, -1)
    )


@public
@udf(bool, drop=["feature"], mode="arrow")
def one_hot_encoder(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Encode a categorical feature as boolean one-hot columns.

    Creates one boolean column per category seen during training.
    Categories absent from training statistics are encoded as all-False.
    Output columns are sorted alphabetically for consistent ordering.
    A missing value seen during training keeps a column after the categories, which is always False.

    Parameters:
        feature: Categorical feature to encode.
        statistics: Training statistics providing the set of known categories; populated automatically.

    Returns:
        One array of booleans per category seen during training.
    """
    # Sorted, so that the column order does not depend on the order of the statistics.
    # A missing value cannot be sorted with the categories, so its column goes last.
    # It keeps that column because the output width is the number of unique values in the statistics.
    categories = sorted(
        value for value in statistics.feature.unique_values if not pd.isna(value)
    )
    # -0.0 and 0.0 are the same category
    values = pc.add(feature, 0.0) if pa.types.is_floating(feature.type) else feature
    try:
        known = pa.array(categories)
        is_text = pa.types.is_string(values.type) or pa.types.is_large_string(
            values.type
        )
        if pa.types.is_string(known.type) != is_text:
            # Once cast, the text "1" would match the number 1
            raise pa.ArrowTypeError("text and other categories")
        if pa.types.is_boolean(known.type) != pa.types.is_boolean(values.type):
            # Once cast to booleans, every number but 0 would match True
            raise pa.ArrowTypeError("boolean and other categories")
        if pa.types.is_floating(known.type):
            known = pc.add(known, 0.0)
        if pa.types.is_date(known.type) != pa.types.is_date(values.type):
            # A date never equals a time stamp, which once cast to a date would match it
            raise pa.ArrowTypeError("dates and other categories")
        lookup = known.cast(values.type)
        if not lookup.cast(known.type).equals(known):
            # A cast that changes a category would let it match another value
            raise pa.ArrowTypeError("categories that change when cast")
        codes = pc.index_in(values, value_set=lookup)
    except pa.ArrowException:
        # The statistics hold another type than the feature, or one that Arrow cannot look up.
        # pd.get_dummies of each value then decides what matches, as the former Pandas version did online.
        codes = None
    n_rows = len(feature)
    hot = np.zeros((len(statistics.feature.unique_values), n_rows), dtype=bool)
    if codes is None:
        missing = [
            value for value in statistics.feature.unique_values if pd.isna(value)
        ]
        for row, value in enumerate(feature.to_pylist()):
            hot[:, row] = (
                pd.get_dummies(pd.Series([value]), dtype="bool")
                .reindex(categories + missing, axis=1, fill_value=False)
                .iloc[0]
                .to_numpy()
            )
    else:
        codes = pc.fill_null(codes, -1).to_numpy(zero_copy_only=False)
        known = np.flatnonzero(codes >= 0)
        hot[codes[known], known] = True
    # Slices of one array: creating an array per column is slow with many categories
    flat = pa.array(hot.ravel())
    return [flat.slice(column * n_rows, n_rows) for column in range(len(hot))]


@public
@udf(float, drop=["feature"], mode="arrow")
def log_transform(feature: pa.Array) -> pa.Array:
    """Apply natural logarithm to a numeric feature.

    Only strictly positive values are transformed: `y = ln(x)` for `x > 0`, and missing otherwise.
    This is useful to reduce skewness or model exponential relationships.

    Parameters:
        feature: Numeric feature with positive values to transform.

    Returns:
        Array of doubles with natural log applied; non-positive inputs become missing.
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    return pc.ln(
        pc.if_else(pc.greater(values, 0.0), values, pa.scalar(None, pa.float64()))
    )


@public
@udf(int, drop=["feature"], mode="arrow")
def equal_width_binner(
    feature: pa.Array,
    statistics: TransformationStatistics = feature_statistics,
    context: dict | None = None,
) -> pa.Array:
    """Discretize numeric values into equal-width bins using training min/max.

    Default number of bins is 10, configurable via `context["n_bins"]`.
    Values below min are placed in the first bin; values above max in the last bin.
    Missing values remain missing.

    Parameters:
        feature: Numeric feature to discretize.
        statistics: Training statistics providing min and max; populated automatically.
        context: Optional configuration dict; supports `"n_bins"` to set the number of bins (default `10`).

    Returns:
        Array of integer bin indices starting from 0.

    Example: Using 20 bins
        ```python
        tf = equal_width_binner("feature")
        tf.transformation_context = {"n_bins": 20}
        ```
    """
    values = pc.cast(feature, pa.float64(), safe=False).to_numpy(zero_copy_only=False)
    min_v = statistics.feature.min
    max_v = statistics.feature.max

    # Without statistics, and for a constant feature, every value is in bin 0
    edges = np.array([])
    if not (pd.isna(min_v) or pd.isna(max_v) or min_v == max_v):
        # Get number of bins from context, default to 10
        ctx = context or {}
        n_bins = 10
        with contextlib.suppress(ValueError, TypeError):
            n_bins = max(2, int(ctx.get("n_bins", n_bins)))  # Ensure at least 2 bins
        # The first and the last bin are open, so only the edges between bins count
        edges = np.unique(np.linspace(min_v, max_v, num=n_bins + 1)[1:-1])

    # A value on an edge belongs to the bin below it
    bins = np.searchsorted(edges, values, side="left")
    return pa.array(bins, type=pa.int64(), mask=np.isnan(values))


@public
@udf(int, drop=["feature"], mode="arrow")
def equal_frequency_binner(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Discretize numeric values into equal-frequency bins using training quartiles.

    Uses Q1/Q2/Q3 percentiles as boundaries to form up to 4 bins.
    If quartiles have duplicates (constant regions), fewer bins are created.
    Missing values remain missing.

    Parameters:
        feature: Numeric feature to discretize.
        statistics: Training statistics providing quartile percentiles; populated automatically.

    Returns:
        Array of integer bin indices from 0 to 3.
    """
    values = pc.cast(feature, pa.float64(), safe=False).to_numpy(zero_copy_only=False)
    percentiles = statistics.feature.percentiles

    # Without valid quartiles every value is in bin 0
    edges = np.array([])
    if percentiles and len(percentiles) >= 75:
        quartiles = np.array(
            [percentiles[24], percentiles[49], percentiles[74]], dtype="float64"
        )
        if not np.isnan(quartiles).any():
            # Duplicate quartiles (constant regions) give fewer bins
            edges = np.unique(quartiles[np.isfinite(quartiles)])

    # A value on an edge belongs to the bin below it
    bins = np.searchsorted(edges, values, side="left")
    return pa.array(bins, type=pa.int64(), mask=np.isnan(values))


@public
@udf(int, drop=["feature"], mode="arrow")
def quantile_binner(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Discretize numeric values using quantile-based boundaries from training statistics.

    Default quantiles are quartiles (0%, 25%, 50%, 75%, 100%).
    Creates up to 4 bins based on Q1, Q2 (median), and Q3.
    Missing values remain missing.

    Parameters:
        feature: Numeric feature to discretize.
        statistics: Training statistics providing quartile percentiles; populated automatically.

    Returns:
        Array of integer bin indices from 0 to 3.
    """
    values = pc.cast(feature, pa.float64(), safe=False).to_numpy(zero_copy_only=False)
    percentiles = statistics.feature.percentiles

    # Without valid quartiles every value is in bin 0
    edges = np.array([])
    if percentiles and len(percentiles) >= 75:
        quartiles = np.array(
            [percentiles[24], percentiles[49], percentiles[74]], dtype="float64"
        )
        if not np.isnan(quartiles).any():
            # Duplicate quartiles (constant regions) give fewer bins
            edges = np.unique(quartiles[np.isfinite(quartiles)])

    # A value on an edge belongs to the bin below it
    bins = np.searchsorted(edges, values, side="left")
    return pa.array(bins, type=pa.int64(), mask=np.isnan(values))


@public
@udf(float, drop=["feature"], mode="arrow")
def quantile_transformer(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Transform features using quantile information to map to a uniform [0, 1] distribution.

    Maps the input feature to a uniform distribution using percentiles computed during training.
    Values are mapped to their quantile position in the training distribution.
    Useful for normalizing non-Gaussian distributions.
    Maps outliers to the edges of the [0, 1] interval.
    Output range is [0, 1] where 0 = minimum, 0.5 = median, 1 = maximum.

    Parameters:
        feature: Numeric feature to transform.
        statistics: Training statistics providing percentile values; populated automatically.

    Returns:
        Array of doubles in [0, 1] representing the quantile position of each input.
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    percentiles = statistics.feature.percentiles

    if not percentiles or len(percentiles) < 2:
        return values

    # Deduplicate percentiles to ensure strictly increasing xp for np.interp.
    # Constant/low-cardinality features can produce duplicate percentile values.
    pct_array = np.asarray(percentiles, dtype="float64")
    quantile_pos = np.linspace(0, 1, len(pct_array))
    unique_mask = np.concatenate(([True], np.diff(pct_array) > 0))
    pct_unique = pct_array[unique_mask]
    pos_unique = quantile_pos[unique_mask]

    numbers = values.to_numpy(zero_copy_only=False)
    missing = np.isnan(numbers)
    if len(pct_unique) < 2:
        # All percentiles identical (constant feature): map everything to 0.5
        return pa.array(np.full(len(numbers), 0.5), mask=missing)

    return pa.array(np.interp(numbers, pct_unique, pos_unique), mask=missing)


@public
@udf(float, drop=["feature"], mode="arrow")
def rank_normalizer(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Replace each value with its percentile rank in the training distribution.

    Assigns each value a rank between 0 and 1 based on its position in the sorted training data distribution.
    The rank represents the percentage of training values that are less than or equal to the given value.
    Robust to outliers (outliers get ranks near 0 or 1) and preserves the relative ordering of values.
    Output range is [0, 1] where 0 = at or below minimum, 1 = at or above maximum.

    Parameters:
        feature: Numeric feature to rank.
        statistics: Training statistics providing percentile values; populated automatically.

    Returns:
        Array of doubles in [0, 1] representing the percentile rank of each input.
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    percentiles = statistics.feature.percentiles

    if not percentiles or len(percentiles) < 2:
        return values

    numbers = values.to_numpy(zero_copy_only=False)
    # The share of training percentiles that are less than or equal to the value
    ranks = np.searchsorted(percentiles, numbers, side="right") / len(percentiles)
    return pa.array(ranks, mask=np.isnan(numbers))


@public
@udf(float, drop=["feature"], mode="arrow")
def winsorize(
    feature: pa.Array,
    statistics: TransformationStatistics = feature_statistics,
    context: dict | None = None,
) -> pa.Array:
    """Winsorization (clipping) to limit extreme values and reduce outlier influence.

    Outliers are replaced with percentile boundary values instead of removing rows.
    Defaults to [1st, 99th] percentiles unless overridden via `context` with `{"p_low": 5, "p_high": 95}`.

    Parameters:
        feature: Numeric feature to clip.
        statistics: Training statistics providing percentile values; populated automatically.
        context: Optional configuration dict; supports `"p_low"` and `"p_high"` as percentile indices (defaults `1` and `99`).

    Returns:
        Array of doubles with extremes clipped to the specified percentile boundaries.
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    percentiles = statistics.feature.percentiles

    if not percentiles or len(percentiles) < 2:
        return values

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
        return values

    # skip_nulls=False: by default a missing value would become the bound
    raised = pc.max_element_wise(values, float(lower), skip_nulls=False)
    return pc.min_element_wise(raised, float(upper), skip_nulls=False)


@public
@udf(str, drop=["feature"], mode="arrow")
def top_k_categorical_binner(
    feature: pa.Array,
    statistics: TransformationStatistics = feature_statistics,
    context: dict | None = None,
) -> pa.Array:
    """Bin categorical features by grouping rare categories into an `"Other"` bucket.

    Groups low-frequency categories together based on training data frequencies.
    Keeps the top N most frequent categories and maps all others (including unseen categories) to a single label.
    Useful for high-cardinality categorical features to reduce dimensionality and prevent overfitting.
    Missing values remain missing.
    Unseen categories in production data are treated as rare and grouped.
    Configure via context: `"top_n"` sets the number of categories to keep (default `10`), `"other_label"` sets the bucket label (default `"Other"`).

    Parameters:
        feature: Categorical feature to bin.
        statistics: Training statistics providing category frequencies; populated automatically.
        context: Optional configuration dict; supports `"top_n"` (default `10`) and `"other_label"` (default `"Other"`).

    Returns:
        Array of strings where rare and unseen categories are replaced by `other_label`.

    Example: Keeping top 20 countries
        ```python
        tf = top_k_categorical_binner("country")
        tf.transformation_context = {"top_n": 20, "other_label": "Rare"}
        ```
    """
    ctx = context or {}
    # Get parameters from context
    top_n = ctx.get("top_n", 10)
    other_label = str(ctx.get("other_label", "Other"))
    text = pc.cast(feature, pa.string())

    # Get histogram from training statistics (contains value counts)
    histogram = statistics.feature.histogram

    # Determine which categories to keep based on frequency
    if histogram is not None and isinstance(histogram, list):
        # Sort categories by count (descending) and keep top N
        sorted_categories = sorted(
            histogram, key=lambda x: x.get("count", 0), reverse=True
        )
        frequent = [item["value"] for item in sorted_categories[:top_n]]
    elif statistics.feature.unique_values is not None:
        # Fallback: if no histogram available, use unique_values (keeps all)
        frequent = list(statistics.feature.unique_values)[:top_n]
    else:
        # No statistics available: return feature unchanged
        return text

    # -0.0 and 0.0 are the same category
    values = pc.add(feature, 0.0) if pa.types.is_floating(feature.type) else feature
    try:
        categories = pa.array(frequent)
        is_text = pa.types.is_string(values.type) or pa.types.is_large_string(
            values.type
        )
        if pa.types.is_string(categories.type) != is_text:
            # Once cast, the text "1" would match the number 1
            raise pa.ArrowTypeError("text and other categories")
        if pa.types.is_boolean(categories.type) != pa.types.is_boolean(values.type):
            # Once cast to booleans, every number but 0 would match True
            raise pa.ArrowTypeError("boolean and other categories")
        if pa.types.is_floating(categories.type):
            categories = pc.add(categories, 0.0)
        known = pc.is_in(values, value_set=categories.cast(values.type))
    except pa.ArrowException:
        # The statistics hold another type than the feature, or one that Arrow cannot look up
        known = pa.array(
            [value in frequent for value in feature.to_pylist()], type=pa.bool_()
        )

    # Map rare and unseen categories to other_label
    return pc.if_else(
        pc.is_null(feature),
        pa.scalar(None, pa.string()),
        pc.if_else(known, text, other_label),
    )


# region Imputation


@public
@udf(float, drop=["feature"], mode="arrow")
def impute_mean(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Replace missing values with the training mean for numeric features.

    If the training mean is itself NaN (no non-null training data), missing values are left unchanged.

    Parameters:
        feature: Numeric feature with missing values to fill.
        statistics: Training statistics providing the mean; populated automatically.

    Returns:
        Array of doubles with missing values replaced by the training mean.
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    fill = statistics.feature.mean
    return values if pd.isna(fill) else pc.fill_null(values, float(fill))


@public
@udf(float, drop=["feature"], mode="arrow")
def impute_median(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Replace missing values with the training median (50th percentile) for numeric features.

    If the training median is NaN (no non-null training data), missing values are left unchanged.

    Parameters:
        feature: Numeric feature with missing values to fill.
        statistics: Training statistics providing percentiles; populated automatically.

    Returns:
        Array of doubles with missing values replaced by the training median.
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    percentiles = statistics.feature.percentiles
    median = percentiles[49] if percentiles and len(percentiles) > 49 else None
    return values if pd.isna(median) else pc.fill_null(values, float(median))


@public
@udf(float, drop=["feature"], mode="arrow")
def impute_constant(
    feature: pa.Array,
    context: dict | None = None,
) -> pa.Array:
    """Replace missing values with a constant numeric fill value for numeric features.

    The fill value is taken from `context["value"]` (default: `0.0`).

    Parameters:
        feature: Numeric feature with missing values to fill.
        context: Optional configuration dict; supports `"value"` to set the fill value (default `0.0`).

    Returns:
        Array of doubles with missing values replaced by the configured constant.

    Example: Using a custom fill value
        ```python
        tf = impute_constant("age")
        tf.transformation_context = {"value": -1.0}
        ```
    """
    values = pc.cast(feature, pa.float64(), safe=False)
    ctx = context or {}
    fill = 0.0
    with contextlib.suppress(ValueError, TypeError):
        fill = float(ctx.get("value", fill))
    return pc.fill_null(values, fill)


@public
@udf(str, drop=["feature"], mode="arrow")
def impute_mode(
    feature: pa.Array, statistics: TransformationStatistics = feature_statistics
) -> pa.Array:
    """Replace missing values with the most frequent category from the training histogram for categorical features.

    The mode is derived from the training-time histogram (the category with the highest count).
    Because the mode was seen during training, this chains safely into [`label_encoder`][hsfs.builtin_transformations.label_encoder] and [`one_hot_encoder`][hsfs.builtin_transformations.one_hot_encoder] without producing unseen-category fallback values.
    If no histogram is available (statistics not computed), missing values are left unchanged.

    Parameters:
        feature: Categorical feature with missing values to fill.
        statistics: Training statistics providing the histogram; populated automatically.

    Returns:
        Array of strings with missing values replaced by the most frequent training category.
    """
    text = pc.cast(feature, pa.string())
    histogram = statistics.feature.histogram
    if not histogram:
        return text
    mode_value = max(histogram, key=lambda x: x["count"])["value"]
    # Cast as the feature is: a boolean is "true" in Arrow and "True" in Python
    return pc.fill_null(text, pa.scalar(mode_value).cast(pa.string()))


@public
@udf(str, drop=["feature"], mode="arrow")
def impute_category(
    feature: pa.Array,
    context: dict | None = None,
) -> pa.Array:
    """Replace missing values with a sentinel category string for categorical features.

    The sentinel defaults to `"__MISSING__"` and can be overridden via `context["value"]`.

    Warning: Encoder chaining order matters
        Downstream encoders ([`label_encoder`][hsfs.builtin_transformations.label_encoder], [`one_hot_encoder`][hsfs.builtin_transformations.one_hot_encoder]) trained before imputation will treat this sentinel as an unseen category and encode it as -1 / all-False.
        To get a dedicated encoding for the missing category, compute encoder statistics on already-imputed training data.

    Parameters:
        feature: Categorical feature with missing values to fill.
        context: Optional configuration dict; supports `"value"` to override the sentinel string (default `"__MISSING__"`).

    Returns:
        Array of strings with missing values replaced by the configured sentinel value.

    Example: Using a custom sentinel
        ```python
        tf = impute_category("country")
        tf.transformation_context = {"value": "Unknown"}
        ```
    """
    ctx = context or {}
    sentinel = str(ctx.get("value", constants.TRANSFORMATIONS.MISSING))
    return pc.fill_null(pc.cast(feature, pa.string()), sentinel)
