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
"""Conversions between the data of each runtime and the `pyarrow.Array`s of an Arrow UDF.

NaN and null both mean missing.
An Arrow UDF receives missing values as null, and a NaN in its floating point output is stored as null, as PySpark does for a Pandas UDF.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import numpy as np
import pandas as pd
from hopsworks_common.client.exceptions import TransformationFunctionException
from hopsworks_common.core.constants import HAS_POLARS, HAS_PYARROW
from hopsworks_common.core.type_systems import _convert_offline_type_to_pyarrow_type
from hopsworks_common.decorators import _uses_pyarrow


if HAS_PYARROW:
    import pyarrow as pa
    import pyarrow.compute as pc

if HAS_POLARS:
    import polars as pl

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence


def _error(function_name: str, message: str) -> TransformationFunctionException:
    # Not a FeatureStoreException: the default predictor answers that one as a failed lookup.
    return TransformationFunctionException(
        f"Transformation function '{function_name}' {message}",
        transformation_function_name=function_name,
    )


def _plain(array: pa.Array | pa.ChunkedArray) -> pa.Array:
    if isinstance(array, pa.ChunkedArray):
        array = array.combine_chunks()
    return array.dictionary_decode() if pa.types.is_dictionary(array.type) else array


def _nan_to_null(array: pa.Array) -> pa.Array:
    if not pa.types.is_floating(array.type):
        return array
    nan = pc.is_nan(array)
    if not nan.true_count:
        return array
    return pc.if_else(nan, pa.scalar(None, array.type), array)


@_uses_pyarrow
def _arrow_type(offline_type: str | None) -> pa.DataType | None:
    """The Arrow type of an offline type, or `None` when it has none."""
    if offline_type is None:
        return None
    try:
        return _convert_offline_type_to_pyarrow_type(offline_type)
    except Exception:  # noqa: BLE001 - an input of an unmapped type is inferred from its values
        return None


@_uses_pyarrow
def _from_pandas(series: pd.Series, function_name: str) -> pa.Array:
    try:
        return _plain(pa.Array.from_pandas(series))
    except pa.ArrowException as e:
        raise _error(
            function_name,
            f"cannot read feature '{series.name}' as an Arrow array: {e}",
        ) from e


# Python types that Arrow infers to one type each, whatever the value.
_UNIFORM_TYPES = {bool, int, float, str, type(None)}


@_uses_pyarrow
def _value_type(value: Any) -> Any:
    """What an array of this value alone has the type of: equal results mean equal Arrow types."""
    # NaN alone is a float too, see _convert, and a NumPy float is converted as a Python one.
    if isinstance(value, float):
        return float
    if value is pd.NA:
        return type(None)
    kind = type(value)
    return kind if kind in _UNIFORM_TYPES else pa.infer_type([value], from_pandas=True)


_NESTED_TYPES = (list, tuple, dict, np.ndarray)


def _convert(values: list[Any], arrow_type: pa.DataType | None) -> pa.Array:
    array = pa.array(values, from_pandas=True)
    if arrow_type is None and pa.types.is_null(array.type):
        # NaN is a missing float, so it keeps the type of one, as it does next to a number.
        if any(isinstance(value, float) for value in values):
            return array.cast(pa.float64())
        return array
    if arrow_type is None or array.type == arrow_type:
        return array
    if pa.types.is_decimal(arrow_type) and pa.types.is_integer(array.type):
        # Arrow refuses to cast an integer to a decimal that cannot hold every integer, also when it can hold these.
        array = array.cast(pa.decimal128(38, arrow_type.scale))
    return array.cast(arrow_type)


@_uses_pyarrow
def _from_values(
    values: list[Any],
    arrow_type: pa.DataType | None,
    feature: str,
    function_name: str,
) -> pa.Array:
    """An array of Python values, of type `arrow_type` when that is known.

    The type is inferred first and then cast, since building the array with the type given truncates: `pa.array([1.5], pa.int64())` is `[1]`.
    The cast also levels the online store clients, which return booleans as integers and dates as strings.

    A value is converted as it would be alone.
    Without `arrow_type`, the caller has to pass values of one [`_value_type`][].

    Raises:
        TransformationFunctionException: If a value does not fit the type, as `1.5` does not fit an integer.
    """

    def one_by_one() -> pa.Array:
        return pa.concat_arrays([_convert([value], arrow_type) for value in values])

    try:
        present = [value for value in values if value is not None]
        if arrow_type is not None and (
            len({type(value) for value in present}) > 1
            # Lists, arrays and structs can hold such a mix inside, as a date next to a time stamp.
            or (
                present
                and isinstance(present[0], _NESTED_TYPES)
                and len({_value_type(value) for value in present}) > 1
            )
        ):
            # Inferred together they get a common type, or none: an integer next to a float becomes a float, and next to a boolean an error.
            return one_by_one()
        try:
            return _convert(values, arrow_type)
        except (pa.ArrowException, TypeError, OverflowError):
            # Values that convert alone to one type can fail together, as a NumPy datetime64 next to a datetime.
            if len(values) < 2:
                raise
            return one_by_one()
    except (pa.ArrowException, TypeError, OverflowError) as e:
        expected = f" of type {arrow_type}" if arrow_type is not None else ""
        raise _error(
            function_name, f"cannot read feature '{feature}'{expected}: {e}"
        ) from e


@_uses_pyarrow
def _clean_inputs(arrays: Iterable[pa.Array | pa.ChunkedArray]) -> list[pa.Array]:
    return [_nan_to_null(_plain(array)) for array in arrays]


def _timestamp(array: pa.Array) -> pa.Array:
    """Give a timestamp result the time zone the Python and Pandas UDF wrappers give it.

    A naive result is wall-clock time in the zone of the process.
    An aware one is moved to UTC and its wall-clock time is then read in that zone, which is what those wrappers do.
    """
    import tzlocal

    zone = str(tzlocal.get_localzone())
    naive = pa.timestamp("us")
    if array.type != naive:
        array = array.cast(
            options=pc.CastOptions(target_type=naive, allow_time_truncate=True)
        )
    return pc.assume_timezone(array, zone)


@_uses_pyarrow
def _clean_outputs(
    result: Any,
    n_rows: int,
    names: Sequence[str],
    return_types: Sequence[str],
    function_name: str,
    online: bool,
) -> list[pa.Array]:
    """The arrays an Arrow UDF returned, checked and cast to its declared return types.

    Parameters:
        result: An array, or for several outputs a tuple or list of arrays or a struct array.
        n_rows: The number of rows of the input.
        names: The output column names.
        return_types: The declared offline types, in the order of `names`.
        function_name: Named in the errors.
        online: Leave NaN as it is, since a missing number is returned as NaN online.

    Raises:
        TransformationFunctionException: If the result is not arrays of `n_rows` values, or a value does not fit its declared type, as `1.5` does not fit an integer.
    """
    if len(return_types) == 1:
        outputs = (
            list(result)
            if isinstance(result, (tuple, list)) and len(result) == 1
            else [result]
        )
    elif isinstance(result, pa.StructArray):
        # Unlike field(), flatten() gives the fields of a null struct as null.
        outputs = result.flatten()
    elif isinstance(result, (tuple, list)):
        outputs = list(result)
    else:
        raise _error(
            function_name,
            f"declares {len(return_types)} outputs and must return a tuple or list of pyarrow.Array, or a pyarrow.StructArray, not {type(result).__name__}.",
        )
    if len(outputs) != len(return_types):
        raise _error(
            function_name,
            f"declares {len(return_types)} outputs but returned {len(outputs)}.",
        )

    arrays = []
    for output, name, return_type in zip(outputs, names, return_types, strict=True):
        if not isinstance(output, (pa.Array, pa.ChunkedArray)):
            raise _error(
                function_name,
                f"must return a pyarrow.Array for output '{name}', not {type(output).__name__}.",
            )
        if len(output) != n_rows:
            raise _error(
                function_name,
                f"returned {len(output)} values for output '{name}' from {n_rows} rows.",
            )
        output = _plain(output)
        try:
            if return_type == "timestamp":
                output = _timestamp(output)
            else:
                expected = _convert_offline_type_to_pyarrow_type(return_type)
                if output.type != expected:
                    output = output.cast(expected)
        except pa.ArrowException as e:
            raise _error(
                function_name,
                f"returned {output.type} for output '{name}', which does not fit the declared type '{return_type}': {e}",
            ) from e
        arrays.append(output if online else _nan_to_null(output))
    return arrays


@_uses_pyarrow
def _to_pandas(array: pa.Array) -> pd.Series:
    # Without a nullable dtype, a missing integer turns the column into float64, which loses integers above 2**53.
    nullable = {pa.int64(): pd.Int64Dtype(), pa.bool_(): pd.BooleanDtype()}
    return array.to_pandas(
        types_mapper=nullable.get if array.null_count else None,
        coerce_temporal_nanoseconds=True,
    )


@_uses_pyarrow
def _to_values(array: pa.Array) -> list[Any]:
    """Python values, with a missing number as NaN, as the other modes and model libraries have it, and anything else missing as `None`."""
    values = array.to_pylist()
    if array.null_count and pa.types.is_floating(array.type):
        return [float("nan") if value is None else value for value in values]
    return values


@_uses_pyarrow
def _call_like_inputs(
    function: Callable,
    args: Sequence[Any],
    names: Sequence[str],
    function_name: str,
) -> Any:
    """Call an Arrow UDF with pandas or polars Series, or with the values of one row, and return what it was given.

    Parameters:
        function: The wrapper of the UDF, called with arrays.
        args: Series of one kind, or values.
        names: The output column names.
        function_name: Named in the errors.

    Returns:
        A Series, or a dataframe for several outputs, of the kind of `args`.
        For values a value, or a tuple for several outputs.
    """
    if isinstance(args[0], pd.Series):
        arrays = [_from_pandas(series, function_name) for series in args]
    elif HAS_POLARS and isinstance(args[0], pl.Series):
        arrays = [_plain(series.to_arrow()) for series in args]
    else:
        arrays = [
            _from_values([value], None, str(position), function_name)
            for position, value in enumerate(args)
        ]
    outputs = function(*arrays)
    several = isinstance(outputs, dict)
    if not several:
        outputs = {names[0]: outputs}

    if isinstance(args[0], pd.Series):
        frame = pd.DataFrame(
            {
                name: _to_pandas(array).set_axis(args[0].index)
                for name, array in outputs.items()
            },
            index=args[0].index,
        )
        return frame if several else frame[names[0]]
    if HAS_POLARS and isinstance(args[0], pl.Series):
        frame = pl.DataFrame(
            {name: pl.from_arrow(array) for name, array in outputs.items()}
        )
        return frame if several else frame[names[0]]
    values = tuple(_to_values(array)[0] for array in outputs.values())
    return values if several else values[0]
