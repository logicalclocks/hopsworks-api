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
pandas, Polars and Spark SQL encode a value of a given feature type to the same text, so a split never depends on the order the rows are read in, how they are partitioned, or the dataframe library, its version and the dtype it holds a column in.
Split sizes follow the proportions approximately, as with Spark's randomSplit, and rows with the same features and labels share a split.

The encoding of one value, by the feature's offline type:
- null, NaN or NaT: `~`;
- tinyint, smallint, int, bigint, float, double: the IEEE-754 bits of the value as a double, as a signed decimal integer, with -0.0 as 0.0; a float is rounded to single precision first, and an integer goes through its nearest double, so a column pandas holds as float64 because it has nulls encodes the same;
- decimal(p, s): the unscaled integer, decimal digits;
- boolean: `true` or `false`;
- string: its length in characters, `:`, the string;
- date: days since 1970-01-01; timestamp: microseconds since the epoch, a value without a zone taken as UTC;
- binary: lowercase hex;
- array<T>: `[`, the elements encoded as T joined by `,`, `]`.
Columns of any other type (struct, map) are left out.
A row is the seed and its column encodings joined by `|`; its point is the first 52 bits of the MD5 digest over 2**52.
"""

from __future__ import annotations

import datetime
import decimal
import hashlib
import re
from typing import Any

import numpy as np
import pandas as pd
from hopsworks_common.core.constants import HAS_POLARS


if HAS_POLARS:
    import polars as pl

_NULL = "~"
_POINT_BITS = 52
_POINT_SCALE = float(2**_POINT_BITS)
# Rows are encoded and hashed this many at a time, so the text of a large frame is never held at once.
_CHUNK_ROWS = 16384
_INTEGER = {"tinyint", "smallint", "int", "integer", "bigint", "long", "short", "byte"}
_NUMERIC = _INTEGER | {"float", "double"}
_DECIMAL = re.compile(r"^decimal\((\d+),(\d+)\)$")
_ARRAY = re.compile(r"^array<(.+)>$")
_EPOCH_DATE = datetime.date(1970, 1, 1)
_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
_MICROSECOND = datetime.timedelta(microseconds=1)
_NS_PER_DAY = 86_400_000_000_000


def _normal_type(feature_type: str | None) -> str | None:
    """The offline type in lower case without spaces, or None when it is not encoded."""
    if not feature_type:
        return None
    t = feature_type.lower().replace(" ", "")
    if t in _NUMERIC or t in ("boolean", "string", "date", "timestamp", "binary"):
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


def _with_nulls(texts: np.ndarray, null: np.ndarray) -> list[str]:
    texts = texts.astype(object)
    texts[null] = _NULL
    return texts.tolist()


def _numeric_bits(
    values: pd.Series, feature_type: str
) -> tuple[np.ndarray, np.ndarray]:
    """The IEEE-754 bits of each value as a double, and which values are null."""
    as_double = pd.to_numeric(values, errors="coerce").to_numpy(
        dtype=np.float64, na_value=np.nan
    )
    if feature_type == "float":
        as_double = as_double.astype(np.float32).astype(np.float64)
    null = np.isnan(as_double)
    # adding 0.0 turns -0.0 into 0.0
    return (np.where(null, 0.0, as_double) + 0.0).view(np.int64), null


def _numeric(values: pd.Series, feature_type: str) -> list[str]:
    bits, null = _numeric_bits(values, feature_type)
    return _with_nulls(bits.astype(str), null)


def _boolean(values: pd.Series) -> list[str]:
    null = values.isna().to_numpy()
    truth = values.fillna(False).astype(bool).to_numpy()
    return _with_nulls(np.where(truth, "true", "false"), null)


def _string(values: pd.Series) -> list[str]:
    return [
        _NULL if _is_null(v) else f"{len(str(v))}:{v}"
        for v in values.to_numpy(dtype=object)
    ]


def _timestamp_micros(value: Any) -> int:
    if isinstance(value, (pd.Timestamp, np.datetime64)):
        ts = pd.Timestamp(value)
        if ts.tzinfo is None:
            ts = ts.tz_localize("UTC")
        return ts.value // 1000
    if value.tzinfo is None:
        value = value.replace(tzinfo=datetime.timezone.utc)
    return (value - _EPOCH) // _MICROSECOND


def _date_days(value: Any) -> int:
    if isinstance(value, datetime.datetime):
        value = value.date()
    elif isinstance(value, (pd.Timestamp, np.datetime64)):
        value = pd.Timestamp(value).date()
    return (value - _EPOCH_DATE).days


def _temporal(values: pd.Series, feature_type: str) -> list[str]:
    try:
        ns = pd.to_datetime(values, utc=True).dt.tz_convert(None)
    except (ValueError, OverflowError, TypeError, pd.errors.OutOfBoundsDatetime):
        # outside the nanosecond range of pandas: one value at a time
        convert = _timestamp_micros if feature_type == "timestamp" else _date_days
        return [
            _NULL if _is_null(v) else str(convert(v))
            for v in values.to_numpy(dtype=object)
        ]
    null = ns.isna().to_numpy()
    raw = ns.to_numpy(dtype="datetime64[ns]").view(np.int64)
    units = raw // (1000 if feature_type == "timestamp" else _NS_PER_DAY)
    return _with_nulls(units.astype(str), null)


def _unscaled(value: Any, scale: int) -> str:
    if isinstance(value, (float, np.floating)):
        # Polars before 1.0 reads decimals as floats; the shortest text of the float is the decimal it
        # came from, as far as a double holds it, where its exact binary value would not be
        value = repr(float(value))
    with decimal.localcontext(decimal.Context(prec=100)):
        return str(int(decimal.Decimal(value).scaleb(scale).to_integral_value()))


def _encode(value: Any, feature_type: str) -> str:
    """One value's encoding; the column encoders give the same text a column at a time."""
    return _encode_column(pd.Series([value], dtype=object), feature_type)[0]


def _encode_column(values: pd.Series, feature_type: str) -> list[str]:
    if feature_type in _NUMERIC:
        return _numeric(values, feature_type)
    if feature_type == "boolean":
        return _boolean(values)
    if feature_type == "string":
        return _string(values)
    if feature_type in ("timestamp", "date"):
        return _temporal(values, feature_type)
    objects = values.to_numpy(dtype=object)
    if feature_type == "binary":
        return [_NULL if _is_null(v) else bytes(v).hex() for v in objects]
    match = _DECIMAL.match(feature_type)
    if match:
        scale = int(match.group(2))
        return [_NULL if _is_null(v) else _unscaled(v, scale) for v in objects]
    element_type = _ARRAY.match(feature_type).group(1)
    return [
        _NULL
        if _is_null(v)
        else "["
        + ",".join(_encode_column(pd.Series(list(v), dtype=object), element_type))
        + "]"
        for v in objects
    ]


def _column(df: Any, name: str, start: int, stop: int) -> pd.Series:
    if HAS_POLARS and isinstance(df, pl.DataFrame):
        return pd.Series(
            df.get_column(name).slice(start, stop - start).to_list(), dtype=object
        )
    return df[name].iloc[start:stop].reset_index(drop=True)


def _rows_text(
    df: Any, present: list[tuple[str, str]], prefix: str, start: int, stop: int
) -> list[str]:
    """The text of rows `start` to `stop`: the seed and each column's encoding, joined by `|`."""
    if not HAS_POLARS:
        columns = [
            _encode_column(_column(df, name, start, stop), t) for name, t in present
        ]
        return [
            "|".join(row)
            for row in zip([prefix] * (stop - start), *columns, strict=True)
        ]
    # Polars turns numbers into text and joins the columns far faster than Python does
    columns = []
    for name, feature_type in present:
        values = _column(df, name, start, stop)
        if feature_type in _NUMERIC:
            bits, null = _numeric_bits(values, feature_type)
            text = pl.Series(bits).cast(pl.Utf8)
            if null.any():
                text = text.scatter(np.flatnonzero(null), _NULL)
        else:
            text = pl.Series(_encode_column(values, feature_type), dtype=pl.Utf8)
        columns.append(text.alias(f"c{len(columns)}"))
    return (
        pl.DataFrame(columns)
        .select(
            pl.concat_str(
                [pl.lit(prefix), *[pl.col(c.name) for c in columns]], separator="|"
            )
        )
        .to_series()
        .to_list()
    )


def _points(
    df: Any, identity: list[tuple[str, str]] | None, seed: int | None
) -> np.ndarray:
    """Each row's point in [0, 1)."""
    present = _present(identity, list(df.columns))
    prefix = str(int(seed or 0))
    points = np.empty(len(df), dtype=np.float64)
    for start in range(0, len(df), _CHUNK_ROWS):
        stop = min(start + _CHUNK_ROWS, len(df))
        points[start:stop] = [
            (int.from_bytes(hashlib.md5(text.encode("utf-8")).digest()[:7], "big") >> 4)
            / _POINT_SCALE
            for text in _rows_text(df, present, prefix, start, stop)
        ]
    return points


def _assign(
    df: Any,
    identity: list[tuple[str, str]] | None,
    seed: int | None,
    weights: list[float],
) -> np.ndarray:
    """For each row of `df`, the index in `weights` of the split it falls in."""
    return np.searchsorted(
        np.asarray(_upper_bounds(weights)[:-1]),
        _points(df, identity, seed),
        side="right",
    )


# endregion

# region Spark encoding


def _spark_encoding(column: str, feature_type: str) -> str:
    """A Spark SQL expression over `column` that gives the text `_encode` gives, or null for a null value."""
    if feature_type in _NUMERIC:
        double = (
            f"cast(cast({column} as float) as double)"
            if feature_type == "float"
            else f"cast({column} as double)"
        )
        return (
            f"case when {double} is null or isnan({double}) then null "
            f"else reflect('java.lang.Double', 'doubleToLongBits', {double} + 0.0D) end"
        )
    if feature_type == "boolean":
        return f"cast({column} as string)"
    if feature_type == "string":
        return f"concat(cast(char_length({column}) as string), ':', {column})"
    if feature_type == "date":
        return f"cast(unix_date({column}) as string)"
    if feature_type == "timestamp":
        return f"cast(unix_micros(cast({column} as timestamp)) as string)"
    if feature_type == "binary":
        return f"lower(hex({column}))"
    if _DECIMAL.match(feature_type):
        # the plain decimal string without its point is the unscaled integer; no arithmetic, so no overflow
        return f"cast(cast(regexp_replace(cast({column} as string), '[.]', '') as decimal(38,0)) as string)"
    element_type = _ARRAY.match(feature_type).group(1)
    element = _spark_encoding("x", element_type)
    return f"concat('[', array_join(transform({column}, x -> coalesce({element}, '{_NULL}')), ','), ']')"


def _spark_point(
    dataset: Any, identity: list[tuple[str, str]] | None, seed: int | None
) -> Any:
    """A column holding each row's point in [0, 1), the same as `_points` computes for the same row."""
    from pyspark.sql import functions as F  # noqa: PLC0415

    encodings = [
        f"coalesce({_spark_encoding(f'`{name}`', feature_type)}, '{_NULL}')"
        for name, feature_type in _present(identity, dataset.columns)
    ]
    row = f"concat_ws('|', '{int(seed or 0)}', {', '.join(encodings)})"
    # 13 hex digits hold 52 bits
    return F.expr(
        f"cast(conv(substr(md5({row}), 1, 13), 16, 10) as bigint) / {_POINT_SCALE}D"
    )


# endregion
