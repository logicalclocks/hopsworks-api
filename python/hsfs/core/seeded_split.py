#
#   Copyright 2026 Hopsworks AB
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
"""Seeded random splits that put the same rows in the same split on every read.

A row's split follows from a seeded hash of its features and labels, never from the order the rows are read in or how they are partitioned.
The splits are taken in name order.
pandas and Polars rank the rows by the hash and hand each split exactly its share of them.
Spark places each row at a point in [0, 1) and gives each split an interval in proportion to its size, so its split sizes are approximate, as with randomSplit.
pandas, Polars and Spark hash rows differently, so a split is the same on every read by the same engine and dataframe type.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from hopsworks_common.core.constants import HAS_POLARS


if HAS_POLARS:
    import polars as pl

_GOLDEN = np.uint64(0x9E3779B97F4A7C15)
# A point keeps 53 bits of its hash, the precision of a float64 in [0, 1).
_POINT_BITS = 53


def _identity_names(feature_view_obj: Any) -> list[str] | None:
    """The columns that place a row: the feature view's features and labels.

    Primary keys, event time and helper columns that a read adds on request are left out, so asking for them does not move rows between splits.
    """
    features = getattr(feature_view_obj, "features", None)
    if not isinstance(features, (list, tuple)) or not features:
        return None
    return [
        f.name
        for f in features
        if not getattr(f, "inference_helper_column", False)
        and not getattr(f, "training_helper_column", False)
    ]


def _present(names: list[str] | None, columns: list[str]) -> list[str]:
    present = [name for name in names or [] if name in columns]
    return present or list(columns)


def _mix(seed: int | None) -> np.uint64:
    # splitmix64, so neighbouring seeds give unrelated points
    z = (int(seed or 0) + 0x9E3779B97F4A7C15) % 2**64
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) % 2**64
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) % 2**64
    return np.uint64(z ^ (z >> 31))


def _upper_bounds(weights: list[float]) -> list[float]:
    """Where each split's interval of [0, 1) ends, for splits of these relative sizes in this order; the last ends at 1."""
    total = sum(weights)
    bounds, cumulative = [], 0.0
    for weight in weights[:-1]:
        cumulative += weight
        bounds.append(cumulative / total)
    return [*bounds, 1.0]


def _row_hashes(df: Any, columns: list[str]) -> np.ndarray:
    if HAS_POLARS and isinstance(df, pl.DataFrame):
        return df.select(columns).hash_rows().to_numpy().astype(np.uint64)
    return pd.util.hash_pandas_object(df[columns], index=False).to_numpy(
        dtype=np.uint64
    )


def _assign(
    df: Any, names: list[str] | None, seed: int | None, weights: list[float]
) -> np.ndarray:
    """For each row of `df`, the index in `weights` of the split it falls in.

    Each split gets `int(len(df) * weight)` rows and the last one the rest.
    Rows that tie on their identity columns are ranked by all their columns, so the order they are read in never decides between them.
    """
    # pandas leaves the hash of numeric columns independent of any key, so the seed is mixed in here
    with np.errstate(over="ignore"):
        keys = (
            _row_hashes(df, _present(names, list(df.columns))) ^ _mix(seed)
        ) * _GOLDEN
    ranked = np.lexsort((_row_hashes(df, list(df.columns)), keys))
    sizes = [int(len(df) * weight) for weight in weights[:-1]]
    sizes.append(len(df) - sum(sizes))
    groups = np.empty(len(df), dtype=np.int64)
    groups[ranked] = np.repeat(np.arange(len(weights)), sizes)
    return groups


def _spark_point(dataset: Any, names: list[str] | None, seed: int | None) -> Any:
    """A column holding each row's point in [0, 1), from a seeded hash of its identity columns."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    columns = _present(names, dataset.columns)
    return F.pmod(
        F.xxhash64(F.lit(int(seed or 0)), *[F.col(f"`{c}`") for c in columns]),
        F.lit(2**_POINT_BITS),
    ) / float(2**_POINT_BITS)
