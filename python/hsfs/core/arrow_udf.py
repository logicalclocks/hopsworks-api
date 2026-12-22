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


class _DeclaredTypeError(TypeError):
    """A value that lacks the shape of its declared type, described by names and types only."""


def _reason(error: Exception) -> str:
    """Why a conversion failed, for a message that a deployment returns to its caller.

    Arrow quotes the value that failed, which can be personal data, so only the kind of its error is given; the error stays the cause of the exception.
    """
    if isinstance(error, _DeclaredTypeError):
        return str(error)
    return f"a value does not fit ({type(error).__name__})"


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


def _naive_microseconds(arrow_type: pa.DataType) -> pa.DataType:
    """The type with each time stamp in it, also in a list, struct or map, in microseconds and without a time zone."""
    if pa.types.is_timestamp(arrow_type):
        return pa.timestamp("us")
    if pa.types.is_list(arrow_type):
        return pa.list_(
            arrow_type.value_field.with_type(_naive_microseconds(arrow_type.value_type))
        )
    if pa.types.is_large_list(arrow_type):
        return pa.large_list(
            arrow_type.value_field.with_type(_naive_microseconds(arrow_type.value_type))
        )
    if pa.types.is_struct(arrow_type):
        return pa.struct(
            [field.with_type(_naive_microseconds(field.type)) for field in arrow_type]
        )
    if pa.types.is_map(arrow_type):
        return pa.map_(
            _naive_microseconds(arrow_type.key_type),
            _naive_microseconds(arrow_type.item_type),
            keys_sorted=arrow_type.keys_sorted,
        )
    return arrow_type


def _naive_time_stamps(array: pa.Array) -> pa.Array:
    """Time stamps as online inputs have them: wall-clock time in UTC, in microseconds, without a time zone.

    PySpark passes a time stamp with the time zone UTC, and pandas can pass nanoseconds.
    Left as they are, a function that compares with a time stamp without a zone, or reads the number, would work in one runtime and fail or differ in another.
    """
    naive = _naive_microseconds(array.type)
    if naive == array.type:
        return array
    return array.cast(
        options=pc.CastOptions(target_type=naive, allow_time_truncate=True)
    )


@_uses_pyarrow
def _arrow_type(offline_type: str | None) -> pa.DataType | None:
    """The Arrow type of an offline type, or `None` when it has none."""
    if offline_type is None:
        return None
    try:
        return _convert_offline_type_to_pyarrow_type(
            offline_type, keep_field_names=True
        )
    except Exception:  # noqa: BLE001 - an input of an unmapped type is inferred from its values
        return None


def _offline_input(array: pa.Array, arrow_type: pa.DataType | None) -> pa.Array:
    """A column of a dataframe as an input of the declared type, as online inputs have it.

    pandas reads a missing integer as NaN in a float column, so without the cast a UDF would divide floats in training and integers in serving.
    Time stamps are left to [`_clean_inputs`][], which also gives those from Spark the form of online inputs.
    """
    if arrow_type is not None and pa.types.is_timestamp(arrow_type):
        return array
    return _cast(array, arrow_type)


@_uses_pyarrow
def _from_pandas(
    series: pd.Series, function_name: str, arrow_type: pa.DataType | None = None
) -> pa.Array:
    try:
        if arrow_type is not None and _holds_map(arrow_type):
            return _nested(series.tolist(), arrow_type)
        return _offline_input(_plain(pa.Array.from_pandas(series)), arrow_type)
    except (pa.ArrowException, TypeError, OverflowError) as e:
        expected = f" of type {arrow_type}" if arrow_type is not None else ""
        raise _error(
            function_name,
            f"cannot read feature '{series.name}'{expected} as an Arrow array: {_reason(e)}",
        ) from e


@_uses_pyarrow
def _from_polars(
    series: pl.Series, function_name: str, arrow_type: pa.DataType | None = None
) -> pa.Array:
    try:
        return _offline_input(_plain(series.to_arrow()), arrow_type)
    except (pa.ArrowException, TypeError, OverflowError) as e:
        raise _error(
            function_name,
            f"cannot read feature '{series.name}' of type {arrow_type} as an Arrow array: {_reason(e)}",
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


def _is_list(arrow_type: pa.DataType) -> bool:
    return pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type)


def _holds_map(arrow_type: pa.DataType) -> bool:
    if pa.types.is_map(arrow_type):
        return True
    if _is_list(arrow_type):
        return _holds_map(arrow_type.value_type)
    if pa.types.is_struct(arrow_type):
        return any(_holds_map(field.type) for field in arrow_type)
    return False


def _missing(value: Any) -> bool:
    return (
        value is None
        or value is pd.NA
        or (isinstance(value, float) and np.isnan(value))
    )


def _check_fields(actual: pa.DataType, declared: pa.DataType) -> None:
    """Raise for a struct field that the declared type lacks, whose values a cast would drop without an error."""
    if pa.types.is_struct(actual) and pa.types.is_struct(declared):
        names = {field.name for field in declared}
        extra = [field.name for field in actual if field.name not in names]
        if extra:
            raise _DeclaredTypeError(f"fields {extra} are not in {declared}")
        for field in actual:
            _check_fields(field.type, declared.field(field.name).type)
    elif _is_list(actual) and _is_list(declared):
        _check_fields(actual.value_type, declared.value_type)


def _cast(array: pa.Array, arrow_type: pa.DataType | None) -> pa.Array:
    if arrow_type is None or array.type == arrow_type:
        return array
    _check_fields(array.type, arrow_type)
    if pa.types.is_decimal(arrow_type) and pa.types.is_integer(array.type):
        # Arrow refuses to cast an integer to a decimal that cannot hold every integer, also when it can hold these.
        array = array.cast(pa.decimal128(38, arrow_type.scale))
    return array.cast(arrow_type)


def _nested(values: list[Any], arrow_type: pa.DataType) -> pa.Array:
    """An array of a type that holds maps, built part by part.

    Arrow infers a dictionary as a struct, which does not cast to a map, and given a map type it truncates `1.5` to an integer.
    So the keys, items, elements and fields are converted as any other values are, and then assembled.
    A map can be a dictionary or a list of key and value pairs, which is how pandas holds one.
    """
    if pa.types.is_struct(arrow_type):
        names = {field.name for field in arrow_type}
        for value in values:
            if _missing(value):
                continue
            if not isinstance(value, dict):
                raise _DeclaredTypeError(
                    f"a {type(value).__name__} is not a {arrow_type}"
                )
            if not names.issuperset(value):
                raise _DeclaredTypeError(
                    f"fields {sorted(set(value) - names)} are not in {arrow_type}"
                )
        return pa.StructArray.from_arrays(
            [
                _convert(
                    [
                        None if _missing(value) else value.get(field.name)
                        for value in values
                    ],
                    field.type,
                )
                for field in arrow_type
            ],
            fields=list(arrow_type),
            mask=pa.array([_missing(value) for value in values], pa.bool_()),
        )
    offsets, items = [], []
    for value in values:
        if _missing(value):
            # A null offset makes its entry null; the entry before it ends at the next offset.
            offsets.append(None)
            continue
        offsets.append(len(items))
        items.extend(value.items() if isinstance(value, dict) else value)
    offsets.append(len(items))
    offsets = pa.array(offsets, pa.int32())
    if pa.types.is_map(arrow_type):
        return pa.MapArray.from_arrays(
            offsets,
            _convert([key for key, _ in items], arrow_type.key_type),
            _convert([item for _, item in items], arrow_type.item_type),
        )
    return pa.ListArray.from_arrays(offsets, _convert(items, arrow_type.value_type))


def _convert(values: list[Any], arrow_type: pa.DataType | None) -> pa.Array:
    if arrow_type is not None and _holds_map(arrow_type):
        return _nested(values, arrow_type)
    array = pa.array(values, from_pandas=True)
    if arrow_type is None and pa.types.is_null(array.type):
        # NaN is a missing float, so it keeps the type of one, as it does next to a number.
        if any(isinstance(value, float) for value in values):
            return array.cast(pa.float64())
        return array
    return _cast(array, arrow_type)


def _exact_as_floats(values: list[int | float], arrow_type: pa.DataType) -> bool:
    """Whether integers and floats converted together to the floating `arrow_type` give what each gives alone.

    Together they are inferred as doubles, while alone an integer that the type cannot hold exactly raises.
    """
    if not pa.types.is_floating(arrow_type):
        return False
    # The integers that the significand of a half, single or double precision float holds exactly.
    limit = 2 ** {16: 11, 32: 24, 64: 53}[arrow_type.bit_width]
    return all(isinstance(value, float) or -limit <= value <= limit for value in values)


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
        kinds = {type(value) for value in present}
        if arrow_type is not None and (
            (
                len(kinds) > 1
                # JSON gives a whole number of a double feature as an integer, and converting value by value is a hundred times slower.
                and not (
                    kinds <= {int, float} and _exact_as_floats(present, arrow_type)
                )
            )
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
            function_name,
            f"cannot read feature '{feature}'{expected}: {_reason(e)}",
        ) from e


@_uses_pyarrow
def _clean_inputs(arrays: Iterable[pa.Array | pa.ChunkedArray]) -> list[pa.Array]:
    return [_naive_time_stamps(_nan_to_null(_plain(array))) for array in arrays]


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
                f"returned {output.type} for output '{name}', which does not fit the declared type '{return_type}': {_reason(e)}",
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
    input_types: Sequence[pa.DataType | None] | None = None,
) -> Any:
    """Call an Arrow UDF with pandas or polars Series, or with the values of one row, and return what it was given.

    Parameters:
        function: The wrapper of the UDF, called with arrays.
        args: Series of one kind, or values.
        names: The output column names.
        function_name: Named in the errors.
        input_types: The declared type of each argument, `None` for one that is not known.

    Returns:
        A Series, or a dataframe for several outputs, of the kind of `args`.
        For values a value, or a tuple for several outputs.
    """
    types = list(input_types) if input_types is not None else [None] * len(args)
    if isinstance(args[0], pd.Series):
        arrays = [
            _from_pandas(series, function_name, arrow_type)
            for series, arrow_type in zip(args, types, strict=True)
        ]
    elif HAS_POLARS and isinstance(args[0], pl.Series):
        arrays = [
            _from_polars(series, function_name, arrow_type)
            for series, arrow_type in zip(args, types, strict=True)
        ]
    else:
        arrays = [
            _from_values([value], arrow_type, str(position), function_name)
            for position, (value, arrow_type) in enumerate(
                zip(args, types, strict=True)
            )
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
