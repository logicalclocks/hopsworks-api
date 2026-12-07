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
"""Seeded random splits that put the same rows in the same split on every read, engine and library version.

A row is placed at a point in [0, 1) by the MD5 hash of the seed and a canonical encoding of its features and labels.
Each split owns an interval of that range in proportion to its size, with the splits taken in name order.
pandas, Polars and Spark SQL encode a value of a given feature type to the same text, so a split never depends on the order the rows are read in, how they are partitioned, or the dataframe library and version that holds them.
Split sizes follow the proportions approximately, as with Spark's randomSplit, and rows with the same features and labels share a split.

The encoding of one value, by the feature's offline type:
- null, NaN or NaT: `~`;
- tinyint, smallint, int, bigint: decimal digits;
- boolean: `true` or `false`;
- float, double: Java's `Double.toHexString` of the value as a double, with -0.0 as 0.0;
- decimal(p, s): the unscaled integer, decimal digits;
- string: its length in characters, `:`, the string;
- date: days since 1970-01-01; timestamp: microseconds since the epoch, a value without a zone taken as UTC;
- binary: lowercase hex;
- array<T>: `[`, the elements encoded as T joined by `,`, `]`.
Columns of any other type (struct, map) are left out.
A row is the seed and its column encodings joined by `|`; its point is the first 13 hex digits of the MD5 digest over 2**52.
"""

from __future__ import annotations

import datetime
import decimal
import hashlib
import math
import re
from typing import Any

import numpy as np
import pandas as pd
from hopsworks_common.core.constants import HAS_POLARS


if HAS_POLARS:
    import polars as pl

_NULL = "~"
_POINT_DIGITS = 13
_POINT_SCALE = float(16**_POINT_DIGITS)
_INTEGER = {"tinyint", "smallint", "int", "integer", "bigint", "long", "short", "byte"}
_FLOATING = {"float", "double"}
_DECIMAL = re.compile(r"^decimal\((\d+),(\d+)\)$")
_ARRAY = re.compile(r"^array<(.+)>$")
_EPOCH_DATE = datetime.date(1970, 1, 1)
_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
_MICROSECOND = datetime.timedelta(microseconds=1)


def _normal_type(feature_type: str | None) -> str | None:
    """The offline type in lower case without spaces, or None when it is not encoded."""
    if not feature_type:
        return None
    t = feature_type.lower().replace(" ", "")
    if (
        t in _INTEGER
        or t in _FLOATING
        or t in ("boolean", "string", "date", "timestamp", "binary")
    ):
        return t
    if _DECIMAL.match(t):
        return t
    inner = _ARRAY.match(t)
    if inner and _normal_type(inner.group(1)):
        return t
    return None


def _identity(feature_view_obj: Any) -> list[tuple[str, str]] | None:
    """The columns that place a row, with their offline types: the feature view's features and labels of an encoded type.

    Primary keys, event time and helper columns that a read adds on request are left out, so asking for them does not move rows between splits.
    """
    features = getattr(feature_view_obj, "features", None)
    if not isinstance(features, (list, tuple)) or not features:
        return None
    identity = []
    for f in features:
        if getattr(f, "inference_helper_column", False) or getattr(
            f, "training_helper_column", False
        ):
            continue
        feature_type = _normal_type(getattr(f, "type", None))
        if feature_type:
            identity.append((f.name, feature_type))
    return identity


def _present(
    identity: list[tuple[str, str]] | None, columns: list[str]
) -> list[tuple[str, str]]:
    present = [(name, t) for name, t in identity or [] if name in columns]
    # without a typed feature to go on, every column is encoded as text
    return present or [(c, "string") for c in columns]


def _upper_bounds(weights: list[float]) -> list[float]:
    """Where each split's interval of [0, 1) ends, for splits of these relative sizes in this order; the last ends at 1."""
    total = sum(weights)
    bounds, cumulative = [], 0.0
    for weight in weights[:-1]:
        cumulative += weight
        bounds.append(cumulative / total)
    return [*bounds, 1.0]


# region Python encoding


def _is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, (list, tuple, np.ndarray, bytes, bytearray, memoryview)):
        return False
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _java_hex(x: float) -> str:
    """`x` as Java's `Double.toHexString` writes it, with -0.0 as 0.0."""
    if math.isinf(x):
        return "Infinity" if x > 0 else "-Infinity"
    x = x + 0.0
    mantissa, exponent = abs(x).hex().split("p")
    lead, digits = mantissa.split(".")
    return f"{'-' if x < 0 else ''}{lead}.{digits.rstrip('0') or '0'}p{int(exponent)}"


def _date_days(value: Any) -> int:
    if isinstance(value, datetime.datetime):
        value = value.date()
    elif isinstance(value, np.datetime64):
        value = pd.Timestamp(value).date()
    return (value - _EPOCH_DATE).days


def _timestamp_micros(value: Any) -> int:
    if isinstance(value, (pd.Timestamp, np.datetime64)):
        ts = pd.Timestamp(value)
        if ts.tzinfo is None:
            ts = ts.tz_localize("UTC")
        return ts.value // 1000
    if value.tzinfo is None:
        value = value.replace(tzinfo=datetime.timezone.utc)
    return (value - _EPOCH) // _MICROSECOND


def _encode(value: Any, feature_type: str) -> str:
    if _is_null(value):
        return _NULL
    if feature_type in _INTEGER:
        return str(int(value))
    if feature_type in _FLOATING:
        return _java_hex(float(value))
    if feature_type == "boolean":
        return "true" if value else "false"
    if feature_type == "string":
        text = str(value)
        return f"{len(text)}:{text}"
    if feature_type == "date":
        return str(_date_days(value))
    if feature_type == "timestamp":
        return str(_timestamp_micros(value))
    if feature_type == "binary":
        return bytes(value).hex()
    match = _DECIMAL.match(feature_type)
    if match:
        return str(
            int(decimal.Decimal(value).scaleb(int(match.group(2))).to_integral_value())
        )
    element_type = _ARRAY.match(feature_type).group(1)
    return "[" + ",".join(_encode(v, element_type) for v in value) + "]"


def _column_values(df: Any, name: str) -> list[Any]:
    if HAS_POLARS and isinstance(df, pl.DataFrame):
        return df.get_column(name).to_list()
    return df[name].tolist()


def _assign(
    df: Any,
    identity: list[tuple[str, str]] | None,
    seed: int | None,
    weights: list[float],
) -> np.ndarray:
    """For each row of `df`, the index in `weights` of the split it falls in."""
    columns = [
        [_encode(v, feature_type) for v in _column_values(df, name)]
        for name, feature_type in _present(identity, list(df.columns))
    ]
    prefix = str(int(seed or 0))
    points = np.fromiter(
        (
            int(
                hashlib.md5("|".join((prefix, *row)).encode("utf-8")).hexdigest()[
                    :_POINT_DIGITS
                ],
                16,
            )
            / _POINT_SCALE
            for row in zip(*columns, strict=True)
        ),
        dtype=np.float64,
        count=len(df),
    )
    return np.searchsorted(
        np.asarray(_upper_bounds(weights)[:-1]), points, side="right"
    )


# endregion

# region Spark encoding


def _spark_encoding(column: str, feature_type: str) -> str:
    """A Spark SQL expression over `column` that gives the text `_encode` gives, or null for a null value."""
    if feature_type in _INTEGER or feature_type == "boolean":
        return f"cast({column} as string)"
    if feature_type in _FLOATING:
        return (
            f"case when isnan(cast({column} as double)) then null "
            f"else format_string('%a', cast({column} as double) + 0.0D) end"
        )
    if feature_type == "string":
        return f"concat(cast(char_length({column}) as string), ':', {column})"
    if feature_type == "date":
        return f"cast(unix_date({column}) as string)"
    if feature_type == "timestamp":
        return f"cast(unix_micros(cast({column} as timestamp)) as string)"
    if feature_type == "binary":
        return f"lower(hex({column}))"
    match = _DECIMAL.match(feature_type)
    if match:
        scale = int(match.group(2))
        return f"cast(cast({column} * cast('1{'0' * scale}' as decimal(38,0)) as decimal(38,0)) as string)"
    element_type = _ARRAY.match(feature_type).group(1)
    element = _spark_encoding("x", element_type)
    return f"concat('[', array_join(transform({column}, x -> coalesce({element}, '{_NULL}')), ','), ']')"


def _spark_point(
    dataset: Any, identity: list[tuple[str, str]] | None, seed: int | None
) -> Any:
    """A column holding each row's point in [0, 1), the same as `_assign` computes for the same row."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    encodings = [
        f"coalesce({_spark_encoding(f'`{name}`', feature_type)}, '{_NULL}')"
        for name, feature_type in _present(identity, dataset.columns)
    ]
    row = f"concat_ws('|', '{int(seed or 0)}', {', '.join(encodings)})"
    return F.expr(
        f"cast(conv(substr(md5({row}), 1, {_POINT_DIGITS}), 16, 10) as bigint) / {_POINT_SCALE}D"
    )


# endregion
