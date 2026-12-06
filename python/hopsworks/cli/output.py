"""Output formatting for the ``hops`` CLI: human-readable tables and JSON.

The global ``--json`` / ``-o json`` flag flips a module-level ``JSON_MODE``
that causes every render helper to emit JSON instead of ANSI-decorated text.
When JSON mode is active the ``success``/``info``/``warn`` helpers are silent
so that stdout contains only the machine-readable payload.
"""

from __future__ import annotations

import builtins
import codecs
import contextlib
import functools
import io
import json
import math
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Sequence
    from typing import TextIO


JSON_MODE: bool = False

# Whether the CLI runs on Windows, where processes and shells work differently.
WINDOWS: bool = os.name == "nt"

_RESET = "\033[0m"
_BOLD = "\033[1m"
_DIM = "\033[2m"
_GREEN = "\033[32m"
_YELLOW = "\033[33m"
_RED = "\033[31m"


def use_utf8_streams() -> None:
    """Read and write the standard streams as UTF-8, whatever the platform's code page.

    On Windows a stream redirected to a pipe or a file uses the ANSI code page, such as cp1252, which has no arrows or check marks: printing one would fail after the command did its work, and JSON piped in would be misread.
    A console reads and writes Unicode already, and PYTHONIOENCODING, when set, decides.
    """
    if os.environ.get("PYTHONIOENCODING"):
        return
    # Standard input skips a byte order mark, which Windows PowerShell 5.1 writes before UTF-8.
    for stream, encoding in (
        (sys.stdin, "utf-8-sig"),
        (sys.stdout, "utf-8"),
        (sys.stderr, "utf-8"),
    ):
        if not isinstance(stream, io.TextIOWrapper):
            continue
        if codecs.lookup(stream.encoding).name == codecs.lookup(encoding).name:
            continue
        stream.reconfigure(encoding=encoding, errors=stream.errors)


def _tty() -> bool:
    return sys.stdout.isatty()


def _wrap(code: str, text: str) -> str:
    return f"{code}{text}{_RESET}" if _tty() else text


def first_line(value: str | None, empty: str = "-") -> str:
    """Return the first non-empty line of ``value``, or ``empty`` when blank.

    Helper for table rendering: Hopsworks descriptions are commonly multi-line
    Markdown and we only want the first line in a ``FIELD / VALUE`` row.

    Args:
        value: Source string; ``None`` is treated as empty.
        empty: Fallback returned for blank input.

    Returns:
        A single line or the ``empty`` placeholder.
    """
    text = (value or "").strip()
    if not text:
        return empty
    return text.splitlines()[0]


def read_tags(obj: Any) -> dict[str, Any]:
    """Read and flatten an entity's tags, returning {} when unavailable.

    Calls the entity's ``get_tags()`` and normalizes SDK ``Tag`` objects to
    their values.
    A missing accessor or a backend error yields an empty mapping so callers
    can show tags inline without risking the whole command.

    Args:
        obj: A feature group, feature view, or model exposing ``get_tags``.

    Returns:
        A mapping of tag name to value, empty when none or on error.
    """
    getter = getattr(obj, "get_tags", None)
    if getter is None:
        return {}
    try:
        raw = getter()
    except Exception:  # noqa: BLE001 - tags are best-effort metadata
        return {}
    return {name: getattr(t, "value", t) for name, t in (raw or {}).items()}


def format_ts(value: Any, empty: str = "-") -> str:
    """Render a datetime (or None) as an ISO-8601 table cell.

    Args:
        value: A datetime, or None when the timestamp is unknown.
        empty: Fallback returned for None.

    Returns:
        An ISO-8601 string, or the ``empty`` placeholder.
    """
    if value is None:
        return empty
    if hasattr(value, "isoformat"):
        return value.isoformat(sep=" ", timespec="seconds")
    return str(value)


def parse_tag_value(raw: str) -> Any:
    """Parse a ``--value`` option as JSON, falling back to the raw string.

    Tag values are arbitrary JSON; a bare word like ``prod`` is accepted as a
    plain string rather than rejected for not being valid JSON.

    Args:
        raw: The option value as typed.

    Returns:
        The decoded JSON value, or ``raw`` unchanged.
    """
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def render_tags(tags: Any) -> None:
    """Render a ``{name: Tag}`` mapping as a NAME/VALUE/ADDED table or JSON.

    Args:
        tags: Mapping of tag name to SDK ``Tag`` objects (with ``value`` and
            ``created_on``), as returned by the ``get_tags_metadata`` methods.
    """
    if JSON_MODE:
        print_json(
            {
                k: {
                    "value": getattr(t, "value", t),
                    "added": format_ts(getattr(t, "created_on", None), empty=None),
                }
                for k, t in (tags or {}).items()
            }
        )
        return
    rows = [
        [
            k,
            json.dumps(getattr(t, "value", t), default=str),
            format_ts(getattr(t, "created_on", None)),
        ]
        for k, t in (tags or {}).items()
    ]
    print_table(["NAME", "VALUE", "ADDED"], rows)


def format_mapping(values: Any, empty: str = "-") -> str:
    """Render a small mapping as ``key=value`` pairs for a one-line cell.

    Args:
        values: A mapping (or falsy value) to render.
        empty: Fallback returned when the mapping is empty.

    Returns:
        A comma-separated ``key=value`` string, or ``empty``.
    """
    if not values:
        return empty
    return ", ".join(f"{k}={v}" for k, v in values.items())


def set_json_mode(enabled: bool) -> None:
    """Toggle JSON mode for the current process.

    Args:
        enabled: When True, render helpers emit JSON and info/warn are silenced.
    """
    global JSON_MODE
    JSON_MODE = enabled


@contextlib.contextmanager
def sdk_prints_to_stderr() -> Iterator[None]:
    """Send ``print`` output to stderr whenever JSON mode is on.

    In JSON mode stdout carries the command's JSON alone.
    The SDK reports progress with ``print`` ("Feature Group created successfully, explore it at ...", query timers), from any thread.
    The CLI itself writes through ``click.echo`` and these helpers, never ``print``, so only the SDK's lines move.

    Returns:
        A context manager that moves the SDK's lines while its block runs.
    """
    real_print = builtins.print

    def _print(*args: Any, **kwargs: Any) -> None:
        if JSON_MODE and kwargs.get("file") is None:
            kwargs["file"] = sys.stderr
        real_print(*args, **kwargs)

    builtins.print = _print
    try:
        yield
    finally:
        builtins.print = real_print


def _record_columns(frame: Any) -> list[str]:
    import click

    names = [str(column) for column in frame.columns]
    if len(set(names)) != len(names):
        raise click.ClickException("JSON records require unique column names.")
    return names


def print_frame(frame: Any, *, format_cell: Callable[[Any], Any] | None = None) -> None:
    """Render a dataframe as a table or as JSON records.

    Args:
        frame: The dataframe to render.
        format_cell: Optional display formatter for cells in the text table.
    """
    rows = frame.itertuples(index=False, name=None)
    if not JSON_MODE:
        if format_cell is not None:
            rows = ([format_cell(value) for value in row] for row in rows)
        print_table(list(frame.columns), rows)
        return

    import numpy as np
    import pandas as pd

    def cell(value: Any) -> Any:
        if isinstance(value, np.ndarray):
            return cell(list(value) if value.ndim else value[()])
        if isinstance(value, (list, tuple)):
            return [cell(item) for item in value]
        if isinstance(value, dict):
            return {key: cell(item) for key, item in value.items()}
        if pd.api.types.is_scalar(value) and pd.isna(value):
            return None
        if isinstance(value, np.datetime64):
            return pd.Timestamp(value)
        if isinstance(value, np.timedelta64):
            return pd.Timedelta(value)
        if isinstance(value, np.generic):
            value = _python_scalar(value)
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return value

    names = _record_columns(frame)
    print_json(
        [
            {key: cell(value) for key, value in zip(names, row, strict=True)}
            for row in rows
        ]
    )


# The digits below a millisecond of each NumPy time unit finer than a second.
_SUB_MILLISECOND_DIGITS = {"ms": 0, "us": 3, "ns": 6}


def _epoch_millis_text(value: Any) -> str:
    """A time as milliseconds since the epoch, or a duration in milliseconds, keeping every fractional digit.

    A Python date or datetime is counted without pandas, which holds only the years 1677 to 2262 before pandas 2; a naive one is in UTC.
    """
    from datetime import date, datetime, timedelta, timezone

    import numpy as np
    import pandas as pd

    if isinstance(value, datetime) and not isinstance(value, pd.Timestamp):
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        aware = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return _millis_text((aware - epoch) // timedelta(microseconds=1), "us")
    if isinstance(value, date) and not isinstance(value, datetime):
        return _millis_text((value - date(1970, 1, 1)).days * 86_400_000, "ms")
    if isinstance(value, (timedelta, np.timedelta64)):
        native = pd.Timedelta(value).asm8
    else:
        native = pd.Timestamp(value).asm8
    return _millis_text(int(native.astype("int64")), np.datetime_data(native.dtype)[0])


def _millis_text(ticks: int, unit: str) -> str:
    """`ticks` of the NumPy time unit `unit` as milliseconds, keeping every fractional digit."""
    if unit == "s":
        return str(ticks * 1000)
    digits = _SUB_MILLISECOND_DIGITS[unit]
    whole, fraction = divmod(abs(ticks), 10**digits)
    sign = "-" if ticks < 0 else ""
    if not fraction:
        return f"{sign}{whole}"
    return f"{sign}{whole}.{fraction:0{digits}d}"


def _exact_json(
    value: Any, encode_bytes: Callable[[bytes], str | list[int]] = bytes.decode
) -> str:
    """The JSON text of one value that needs special handling: a decimal, a time, or a nested value."""
    from datetime import date, timedelta
    from decimal import Decimal

    import numpy as np
    import pandas as pd

    if isinstance(value, Decimal):
        return str(value) if value.is_finite() else "null"
    if isinstance(value, np.ndarray):
        return _exact_json(list(value) if value.ndim else value[()], encode_bytes)
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(_exact_json(item, encode_bytes) for item in value) + "]"
    if isinstance(value, dict):
        members = [
            json.dumps(str(k)) + ":" + _exact_json(v, encode_bytes)
            for k, v in value.items()
        ]
        return "{" + ",".join(members) + "}"
    if value is None or pd.isna(value):
        return "null"
    if isinstance(value, (date, np.datetime64, timedelta, np.timedelta64)):
        return _epoch_millis_text(value)
    if isinstance(value, np.generic):
        value = _python_scalar(value)
    if isinstance(value, float) and not np.isfinite(value):
        return "null"
    if isinstance(value, bytes):
        value = encode_bytes(value)
    return json.dumps(value, default=str, allow_nan=False)


# What pandas writes before the value of a one-column record named "v".
_ONE_VALUE_PREFIX = '{"v":'


def _column_json(series: Any) -> list[str]:
    """The JSON text of each value of `series`, value by value only where pandas cannot write the column exactly."""
    import numpy as np

    kind = _column_kind(series)
    if kind in _PANDAS_EXACT_KINDS:
        records = series.to_frame("v").to_json(orient="records", lines=True)
        lines = records.removesuffix("\n").split("\n")
        start = len(_ONE_VALUE_PREFIX)
        return [line[start:-1] for line in lines]
    if kind == "f":
        # Python's encoder keeps every digit of a float, where pandas keeps 15.
        values = series.to_numpy(dtype="float64", na_value=np.nan).tolist()
        finite = [value if math.isfinite(value) else None for value in values]
        return _COMPACT_JSON.encode(finite)[1:-1].split(",")
    if kind in ("M", "m"):
        ticks, missing, unit = _time_ticks(series)
        return [
            "null" if gone else _millis_text(tick, unit)
            for tick, gone in zip(ticks.tolist(), missing.tolist(), strict=True)
        ]
    return [_exact_json(value) for value in series]


def _time_ticks(series: Any) -> tuple[Any, Any, str]:
    """The ticks of a time column as int64, which of them are missing, and their NumPy unit.

    A tick is a UTC instant, or a duration, in that unit.
    """
    if hasattr(series.array, "asi8"):
        # pandas 1 has no `unit`: its times are in nanoseconds.
        unit = getattr(series.dt, "unit", "ns")
        return series.array.asi8, series.isna().to_numpy(), unit
    # An Arrow-backed column, such as `timestamp[ns][pyarrow]`.
    import pyarrow as pa

    times = series.array.__arrow_array__()
    if pa.types.is_date(times.type):
        # A date32 counts days and a date64 milliseconds, at midnight UTC.
        times = times.cast(pa.timestamp("ms"))
    missing = times.is_null().to_numpy(zero_copy_only=False)
    ticks = times.cast(pa.int64()).fill_null(0).to_numpy()
    return ticks, missing, times.type.unit


def _exact_json_records(frame: Any, names: list[str], separator: str) -> str:
    """Encode records with columns that need special handling, encoding the others as pandas does."""
    keys = [json.dumps(name) + ":" for name in names]
    columns = [
        [key + text for text in _column_json(series)]
        for key, (_, series) in zip(keys, frame.items(), strict=True)
    ]
    return separator.join(
        "{" + ",".join(members) + "}" for members in zip(*columns, strict=True)
    )


# How many rows are encoded at a time, which bounds the memory of a large export.
_CHUNK_ROWS = 8192
# The column kinds pandas writes exactly; it caps floats at 15 digits.
_PANDAS_EXACT_KINDS = frozenset({"i", "u", "b", "U", "string", "empty", "boolean"})
_COMPACT_JSON = json.JSONEncoder(separators=(",", ":"), allow_nan=False)


def _with_whole_millis(frame: Any) -> Any:
    """`frame` with each time column whose values are whole milliseconds as epoch milliseconds, which any encoder writes exactly."""
    import numpy as np
    import pandas as pd

    per_milli = {"ms": 1, "us": 1_000, "ns": 1_000_000}
    converted = {}
    for name, series in frame.items():
        if series.dtype.kind not in "mM":
            continue
        ticks, missing, unit = _time_ticks(series)
        if unit == "s":
            millis = ticks * 1000
        elif np.any(ticks[~missing] % per_milli[unit]):
            continue
        else:
            millis = ticks // per_milli[unit]
        converted[name] = pd.arrays.IntegerArray(np.where(missing, 0, millis), missing)
    if not converted:
        return frame
    whole = frame.copy(deep=False)
    for name, millis in converted.items():
        whole[name] = millis
    return whole


def _python_scalar(value: Any) -> Any:
    """A NumPy scalar as a Python one, and a float narrower than a double as the double of its shortest decimal.

    A float32 0.1 is then 0.1, as pandas writes it, rather than every digit of its double.
    """
    import numpy as np

    if isinstance(value, np.floating) and value.dtype.itemsize < 8:
        return float(str(value))
    return value.item()


def _with_shortest_floats(frame: Any) -> Any:
    """`frame` with each float column narrower than a double as `_python_scalar` reads its values."""
    import numpy as np

    converted = {}
    for name, series in frame.items():
        if series.dtype.kind != "f":
            continue
        native = np.dtype(getattr(series.dtype, "numpy_dtype", series.dtype))
        if native.itemsize < 8:
            values = series.to_numpy(dtype=native, na_value=np.nan)
            converted[name] = np.array([_python_scalar(value) for value in values])
    if not converted:
        return frame
    shortest = frame.copy(deep=False)
    for name, values in converted.items():
        shortest[name] = values
    return shortest


def _csv_binary(value: bytes) -> str | list[int]:
    """Keep UTF-8 bytes as text. Represent other binary values as JSON arrays of octets."""
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError:
        return list(value)


def _with_nested_as_json(frame: Any) -> Any:
    """`frame` with each array, map or struct as its JSON text, which a CSV cell holds, and from which `hops fg insert` reads an array back.

    Left to pandas, a NumPy array is written as NumPy prints it, which wraps and elides a long vector.
    """
    import numpy as np

    nested = (list, tuple, dict, np.ndarray)
    converted = {
        name: [
            _exact_json(value, _csv_binary) if isinstance(value, nested) else value
            for value in series
        ]
        for name, series in frame.items()
        if (series.dtype == object or _is_arrow_nested(series.dtype))
        and any(isinstance(value, nested) for value in series)
    }
    if not converted:
        return frame
    texts = frame.copy(deep=False)
    for name, values in converted.items():
        texts[name] = values
    return texts


def _is_arrow_nested(dtype: Any) -> bool:
    """Whether `dtype` is an Arrow list, map or struct, whose values pandas yields as lists and dicts."""
    arrow_type = getattr(dtype, "pyarrow_dtype", None)
    if arrow_type is None:
        return False
    import pyarrow as pa

    return pa.types.is_nested(arrow_type)


def _column_kind(series: Any) -> str:
    """The NumPy kind of a column, or for an object column the inferred type of its values."""
    import pandas as pd

    if series.dtype.kind == "O":
        return pd.api.types.infer_dtype(series, skipna=True)
    return series.dtype.kind


def _column_kinds(frame: Any) -> set[str]:
    """The kind of each column, as `_column_kind` tells it."""
    return {_column_kind(series) for _, series in frame.items()}


def _float_records_json(chunk: Any, names: list[str], lines: bool) -> str:
    """Encode records through Python's encoder, which keeps every digit of a float, with NaN and infinities as null."""
    import numpy as np

    missing = chunk.isna() | chunk.isin([np.inf, -np.inf])
    values = chunk.copy(deep=False)
    for column in chunk.columns[missing.any()]:
        values[column] = chunk[column].astype(object).mask(missing[column], None)
    values.columns = names
    records = values.to_dict("records")
    if lines:
        return "\n".join(map(_COMPACT_JSON.encode, records))
    return _COMPACT_JSON.encode(records)[1:-1]


def _encode_chunk(chunk: Any, kinds: set[str], names: list[str], lines: bool) -> str:
    """The JSON text of a chunk's records, without the brackets of the enclosing list."""
    if kinds <= _PANDAS_EXACT_KINDS:
        text = chunk.to_json(orient="records", lines=lines)
        return text.removesuffix("\n") if lines else text[1:-1]
    if kinds <= _PANDAS_EXACT_KINDS | {"f"}:
        return _float_records_json(chunk, names, lines)
    return _exact_json_records(chunk, names, "\n" if lines else ",")


def _write_frame_json(frame: Any, path: Path | TextIO, *, lines: bool) -> None:
    """Write JSON in batches, preserving exact numbers and fractional milliseconds."""
    names = _record_columns(frame)
    separator = "\n" if lines else ","
    destination = (
        path.open("w", encoding="utf-8")
        if isinstance(path, Path)
        else contextlib.nullcontext(path)
    )
    with destination as stream:
        if not lines:
            stream.write("[")
        for offset in range(0, len(frame), _CHUNK_ROWS):
            # Converted a chunk at a time, so the copies a conversion makes are of one chunk.
            chunk = frame.iloc[offset : offset + _CHUNK_ROWS]
            chunk = _with_shortest_floats(_with_whole_millis(chunk))
            text = _encode_chunk(chunk, _column_kinds(chunk), names, lines)
            if offset:
                stream.write(separator)
            stream.write(text)
        if not lines:
            stream.write("]")
        elif len(frame):
            stream.write("\n")


def _arrow_s3_destination(path: str):
    """Use Arrow's native S3 filesystem when this build supports the URI."""
    try:
        import pyarrow as pa
        import pyarrow.fs as fs
    except ImportError:
        return None

    try:
        return fs.FileSystem.from_uri(path)
    except (pa.ArrowInvalid, NotImplementedError):
        return None


@contextlib.contextmanager
def _export_destination(path: str, suffix: str):
    """Stage local replacements beside the destination, and use the URL filesystem for remote files."""
    from fsspec.core import split_protocol, url_to_fs

    protocol, _ = split_protocol(path)
    if protocol == "s3" and suffix == ".parquet":
        destination = _arrow_s3_destination(path)
        if destination is not None:
            import pyarrow.fs as arrow_fs

            filesystem, key = destination
            # Finish serialization before opening the destination object.
            with tempfile.TemporaryDirectory() as directory:
                staged = Path(directory) / "export.parquet"
                yield staged
                arrow_fs.copy_files(str(staged), key, destination_filesystem=filesystem)
            return
    if protocol is not None:
        fs, target = url_to_fs(path, skip_instance_cache=True)
        if protocol not in {"file", "local"}:
            # The filesystem discards its buffered write if serialization fails.
            with fs.transaction:
                mode = "wb" if suffix == ".parquet" else "w"
                # The writers end their own lines, as pandas does with the platform's line separator.
                kwargs = {} if mode == "wb" else {"encoding": "utf-8", "newline": ""}
                with fs.open(target, mode, **kwargs) as stream:
                    yield stream
            return
        path = target
    destination = Path(path).resolve()
    if destination.exists() and not destination.is_file():
        # A FIFO or a device such as /dev/stdout is written to as it is.
        yield destination
        return
    if destination.exists() and not os.access(destination, os.W_OK):
        raise PermissionError(f"{destination} is read-only")
    try:
        beside = tempfile.TemporaryDirectory(dir=destination.parent)
    except PermissionError:
        # A writable file in a directory that is not is staged elsewhere and copied into.
        with tempfile.TemporaryDirectory() as directory:
            staged = Path(directory) / destination.name
            yield staged
            shutil.copyfile(staged, destination)
        return
    with beside as directory:
        staged = Path(directory) / destination.name
        yield staged
        _put_in_place(staged, destination)


def _put_in_place(staged: Path, destination: Path) -> None:
    """Move a finished export to `destination`.

    An existing file is written over, so it keeps its permissions, ACL, owner and other names.
    """
    if destination.exists():
        shutil.copyfile(staged, destination)
    else:
        os.replace(staged, destination)


def _columns_to_retype(frame: Any, schema: Any, empty: bool) -> list[int]:
    """The columns whose type pandas may have lost.

    A sparse sample can lose the types of decimals, lists and structs in object columns.
    Pandas can also promote integers with missing values to floats.
    """
    if empty or frame.empty:
        return list(range(len(frame.columns)))
    indexes = []
    for index, (_, series) in enumerate(frame.items()):
        if _type_may_be_lost(series, schema.field(index)):
            indexes.append(index)
    return indexes


def _type_may_be_lost(series: Any, field: Any) -> bool:
    import pyarrow as pa

    if series.dtype.kind == "O":
        return not pa.types.is_string(field.type)
    return series.dtype.kind == "f" and series.hasnans


def _past_exact_floats(series: Any) -> bool:
    """Whether a float column holds a value past 2**53, where floats no longer hold every integer."""
    return series.dtype.kind == "f" and bool((series.abs() >= 2**53).any())


def _declared_arrow_type(offline_type: str | None) -> Any:
    """The Arrow type of a feature's declared offline type, None without one that converts."""
    from hopsworks_common.client.exceptions import FeatureStoreException
    from hopsworks_common.core.type_systems import _convert_offline_type_to_pyarrow_type

    if offline_type is None:
        return None
    try:
        return _convert_offline_type_to_pyarrow_type(offline_type)
    except FeatureStoreException:
        return None


def _restored_type(inferred: Any, declared: Any) -> Any:
    """The declared type where pandas lost the inferred one, keeping what the data holds.

    Only the null parts of a struct or a list take their declared type: the data's own field names stay, since the SDK declares struct fields in lower case.
    """
    import pyarrow as pa

    if pa.types.is_null(inferred):
        return declared
    # The SDK's "timestamp" omits the physical unit and timezone.
    if pa.types.is_timestamp(inferred) and pa.types.is_timestamp(declared):
        return inferred
    if pa.types.is_struct(inferred) and pa.types.is_struct(declared):
        by_name = {field.name.lower(): field.type for field in declared}
        return pa.struct(
            [
                field.with_type(_restored_type(field.type, by_name[field.name.lower()]))
                if field.name.lower() in by_name
                else field
                for field in inferred
            ]
        )
    if pa.types.is_list(inferred) and pa.types.is_list(declared):
        return pa.list_(_restored_type(inferred.value_type, declared.value_type))
    # Pandas holds a map as its key and value pairs, which Arrow infers as a list of lists.
    if pa.types.is_map(declared) and pa.types.is_list(inferred):
        return declared
    if pa.types.is_nested(inferred):
        return inferred
    return declared


def _schema_by_column(frame: Any, declared: Callable[[], dict[str, str]]) -> Any:
    """Arrow's schema of `frame`, inferred column by column, with the declared type of a column Arrow cannot infer.

    Arrow Flight reads a map as a list of key and value pairs, which Arrow does not infer as a map.
    """
    import pyarrow as pa

    fields = []
    for name in frame.columns:
        try:
            column = pa.Schema.from_pandas(frame[[name]], preserve_index=False)
            fields.append(column.field(0))
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            dtype = _declared_arrow_type(declared().get(name))
            if dtype is None:
                raise
            fields.append(pa.field(name, dtype))
    return pa.schema(fields)


def _check_timestamp_units(value: Any, dtype: Any, column: str) -> None:
    """Reject unitless timestamp ticks before applying a logical map schema."""
    from numbers import Number

    import pyarrow as pa

    if value is None or isinstance(value, pa.Scalar):
        return
    if pa.types.is_timestamp(dtype):
        if isinstance(value, Number):
            raise ValueError(
                f"{column}: cannot recover the unit of an integer map timestamp"
            )
        if getattr(value, "nanosecond", 0) and dtype.unit != "ns":
            raise ValueError(f"{column}: map timestamp would lose nanosecond precision")
    elif pa.types.is_map(dtype):
        pairs = value.items() if isinstance(value, dict) else value
        for key, item in pairs:
            _check_timestamp_units(key, dtype.key_type, column)
            _check_timestamp_units(item, dtype.item_type, column)
    elif pa.types.is_list(dtype):
        for item in value:
            _check_timestamp_units(item, dtype.value_type, column)
    elif pa.types.is_struct(dtype) and isinstance(value, dict):
        for field in dtype:
            _check_timestamp_units(value.get(field.name), field.type, column)


def _parquet_schema(frame: Any, parquet_features: Callable | None, empty: bool) -> Any:
    """Fill pandas' missing type information from the projected feature declarations."""
    import pyarrow as pa
    from hsfs.engine._pandas_export import _contains_type

    @functools.cache
    def declared() -> dict[str, str]:
        if parquet_features is None:
            return {}
        try:
            features = parquet_features()
        except Exception as exc:  # noqa: BLE001 - the declared types only refine the export
            warn(
                "Could not read the declared feature types, so the inferred ones are written: %s",
                exc,
            )
            return {}
        return {f.name: f.type for f in features if f.type}

    try:
        original = pa.Schema.from_pandas(frame, preserve_index=False)
    except (pa.ArrowInvalid, pa.ArrowTypeError):
        original = None
    schema = original if original is not None else _schema_by_column(frame, declared)
    if parquet_features is None:
        return schema if empty else None
    for index in _columns_to_retype(frame, schema, empty):
        field = schema.field(index)
        dtype = _declared_arrow_type(declared().get(field.name))
        if dtype is None:
            continue
        if (
            frame.iloc[:, index].dtype == object
            and _contains_type(dtype, pa.types.is_map)
            and _contains_type(dtype, pa.types.is_timestamp)
        ):
            for value in frame.iloc[:, index].dropna():
                _check_timestamp_units(value, dtype, field.name)
        if pa.types.is_integer(dtype) and _past_exact_floats(frame.iloc[:, index]):
            warn(
                "%s holds integers past 2**53, which were read as floats and may be "
                "rounded; it is written as floats.",
                field.name,
            )
            continue
        schema = schema.set(index, field.with_type(_restored_type(field.type, dtype)))
    return schema if empty or schema != original else None


def _write_parquet(frame, path, options):
    from hsfs.engine._pandas_export import _map_dtype

    map_columns = {
        name: object
        for name, dtype in frame.dtypes.items()
        if hasattr(dtype, "pyarrow_dtype")
        and _map_dtype(dtype.pyarrow_dtype) is not None
    }
    if not map_columns:
        frame.to_parquet(path, index=False, **options)
        return

    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.Table.from_pandas(
        frame, schema=options.get("schema"), preserve_index=False
    )
    # Pandas cannot read its own parameterized Arrow map dtype from Parquet metadata.
    # Describe these columns as pandas objects while retaining the complete Arrow schema.
    empty = frame.iloc[:0].astype(map_columns)
    metadata = pa.Table.from_pandas(
        empty, schema=table.schema, preserve_index=False
    ).schema.metadata
    pq.write_table(table.replace_schema_metadata(metadata), path)


def write_dataframe(
    frame: Any,
    path: str,
    *,
    empty: bool = False,
    parquet_features: Callable | None = None,
) -> None:
    """Write a dataframe to a file, keeping a previous destination on encoding errors.

    Args:
        frame: The dataframe to export or use for schema inference.
        path: Destination path or filesystem URL whose extension selects the file format.
        empty: Write zero rows while preserving the schema inferred from the frame.
        parquet_features: Provides the declared output features when pandas lost type information.
    """
    import click

    suffix = Path(path).suffix.lower()
    if suffix not in {".json", ".jsonl", ".csv", ".parquet"}:
        raise click.BadParameter(
            f"Unsupported output format: {suffix}. Use .parquet, .csv, .json, or .jsonl.",
            param_hint="--output",
        )
    try:
        parquet_options = {}
        if suffix == ".parquet" and (empty or parquet_features is not None):
            with contextlib.suppress(ImportError):
                schema = _parquet_schema(frame, parquet_features, empty)
                if schema is not None:
                    # An explicit Arrow schema requires pandas' pyarrow engine.
                    parquet_options = {"engine": "pyarrow", "schema": schema}
        if empty:
            frame = frame.head(0)
        with _export_destination(path, suffix) as staged:
            if suffix == ".csv":
                _with_nested_as_json(frame).to_csv(staged, index=False)
            elif suffix == ".parquet":
                _write_parquet(frame, staged, parquet_options)
            else:
                _write_frame_json(frame, staged, lines=suffix == ".jsonl")
    except Exception as exc:
        raise click.ClickException(f"Could not export to {path}: {exc}") from exc


def print_json(obj: Any) -> None:
    """Serialize ``obj`` as pretty-printed JSON on stdout.

    Uses ``default=str`` so SDK objects with ``datetime``/``UUID`` attributes
    serialize cleanly without the caller pre-converting them.

    Args:
        obj: The value to serialize.
    """
    sys.stdout.write(json.dumps(obj, indent=2, default=str, sort_keys=False))
    sys.stdout.write("\n")


def print_table(headers: Sequence[str], rows: Iterable[Sequence[Any]]) -> None:
    """Render ``rows`` under ``headers`` as an aligned ASCII table.

    Falls back to plain text when stdout is not a TTY so that the output is
    safe to pipe into ``grep`` or capture in files.
    When JSON mode is on, delegates to ``print_json`` with a list of dicts.

    Args:
        headers: Column titles.
        rows: Iterable of row values aligned with ``headers``.
    """
    rows_list = [list(r) for r in rows]
    if JSON_MODE:
        print_json([dict(zip(headers, r, strict=False)) for r in rows_list])
        return

    widths = [len(str(h)) for h in headers]
    for row in rows_list:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(str(cell)))

    header_line = "  ".join(
        _wrap(_BOLD, str(h).ljust(widths[i])) for i, h in enumerate(headers)
    )
    sys.stdout.write(header_line + "\n")
    sep = "  ".join("-" * widths[i] for i in range(len(headers)))
    sys.stdout.write(_wrap(_DIM, sep) + "\n")
    for row in rows_list:
        line = "  ".join(str(cell).ljust(widths[i]) for i, cell in enumerate(row))
        sys.stdout.write(line + "\n")
    # click.echo flushes and this does not: without it, piped output puts the
    # table after whatever a command echoes next.
    sys.stdout.flush()


def success(msg: str, *args: Any) -> None:
    """Print a success message; silent in JSON mode.

    Args:
        msg: Printf-style format string.
        *args: Values substituted into ``msg``.
    """
    if JSON_MODE:
        return
    sys.stderr.write(_wrap(_GREEN, msg % args if args else msg) + "\n")


def info(msg: str, *args: Any) -> None:
    """Print an informational message; silent in JSON mode.

    Args:
        msg: Printf-style format string.
        *args: Values substituted into ``msg``.
    """
    if JSON_MODE:
        return
    sys.stderr.write((msg % args if args else msg) + "\n")


def warn(msg: str, *args: Any, always: bool = False) -> None:
    """Print a warning to standard error; silent in JSON mode unless `always`.

    Args:
        msg: Printf-style format string.
        *args: Values substituted into ``msg``.
        always: Print it in JSON mode too, for a warning that the output is incomplete.
    """
    if JSON_MODE and not always:
        return
    sys.stderr.write(_wrap(_YELLOW, msg % args if args else msg) + "\n")


def error(msg: str, *args: Any) -> None:
    """Print an error; always visible, even in JSON mode.

    Args:
        msg: Printf-style format string.
        *args: Values substituted into ``msg``.
    """
    sys.stderr.write(_wrap(_RED, msg % args if args else msg) + "\n")
