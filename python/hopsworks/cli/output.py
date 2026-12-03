"""Output formatting for the ``hops`` CLI: human-readable tables and JSON.

The global ``--json`` / ``-o json`` flag flips a module-level ``JSON_MODE``
that causes every render helper to emit JSON instead of ANSI-decorated text.
When JSON mode is active the ``success``/``info``/``warn`` helpers are silent
so that stdout contains only the machine-readable payload.
"""

from __future__ import annotations

import builtins
import contextlib
import json
import math
import os
import stat
import sys
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Sequence
    from typing import TextIO


JSON_MODE: bool = False

_RESET = "\033[0m"
_BOLD = "\033[1m"
_DIM = "\033[2m"
_GREEN = "\033[32m"
_YELLOW = "\033[33m"
_RED = "\033[31m"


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
            value = value.item()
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


def _exact_json_records(frame: Any, names: list[str], separator: str) -> str:
    """Encode records whose decimals, timestamps or nested values need special handling."""
    from datetime import date, timedelta
    from decimal import Decimal

    import numpy as np
    import pandas as pd

    def encode(value: Any) -> str:
        if isinstance(value, Decimal):
            return str(value) if value.is_finite() else "null"
        if isinstance(value, np.ndarray):
            return encode(list(value) if value.ndim else value[()])
        if isinstance(value, (list, tuple)):
            return "[" + ",".join(encode(item) for item in value) + "]"
        if isinstance(value, dict):
            return (
                "{"
                + ",".join(
                    json.dumps(str(k)) + ":" + encode(v) for k, v in value.items()
                )
                + "}"
            )
        if value is None or pd.isna(value):
            return "null"
        if isinstance(value, (date, np.datetime64, timedelta, np.timedelta64)):
            instant = (
                pd.Timedelta(value)
                if isinstance(value, (timedelta, np.timedelta64))
                else pd.Timestamp(value)
            )
            native = instant.asm8
            unit = np.datetime_data(native.dtype)[0]
            ticks = int(native.astype("int64"))
            if unit == "s":
                return str(ticks * 1000)
            digits = {"ms": 0, "us": 3, "ns": 6}[unit]
            whole, fraction = divmod(abs(ticks), 10**digits)
            sign = "-" if ticks < 0 else ""
            result = f"{sign}{whole}"
            if fraction:
                result += f".{fraction:0{digits}d}"
            return result
        if isinstance(value, np.generic):
            value = value.item()
        if isinstance(value, float) and not np.isfinite(value):
            return "null"
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        return json.dumps(value, default=str, allow_nan=False)

    keys = [json.dumps(name) + ":" for name in names]
    records = (
        "{"
        + ",".join(key + encode(value) for key, value in zip(keys, row, strict=True))
        + "}"
        for row in frame.itertuples(index=False, name=None)
    )
    return separator.join(records)


def _write_frame_json(frame: Any, path: Path | TextIO, *, lines: bool) -> None:
    """Write JSON in batches, preserving exact numbers and fractional milliseconds."""
    import numpy as np
    import pandas as pd

    names = _record_columns(frame)
    kinds = {
        pd.api.types.infer_dtype(series, skipna=True)
        if series.dtype.kind == "O"
        else series.dtype.kind
        for _, series in frame.items()
    }
    # Pandas writes these types exactly but caps floats at 15 digits.
    pandas_types = {"i", "u", "b", "U", "string", "empty", "boolean"}
    separator = "\n" if lines else ","
    encoder = json.JSONEncoder(separators=(",", ":"), allow_nan=False)
    destination = (
        path.open("w", encoding="utf-8")
        if isinstance(path, Path)
        else contextlib.nullcontext(path)
    )
    with destination as stream:
        if not lines:
            stream.write("[")
        for offset in range(0, len(frame), 8192):
            chunk = frame.iloc[offset : offset + 8192]
            if kinds <= pandas_types:
                text = chunk.to_json(orient="records", lines=lines)
                text = text.removesuffix("\n") if lines else text[1:-1]
            elif kinds <= pandas_types | {"f"}:
                missing = chunk.isna() | chunk.isin([np.inf, -np.inf])
                values = chunk.copy(deep=False)
                for column in chunk.columns[missing.any()]:
                    values[column] = (
                        chunk[column].astype(object).mask(missing[column], None)
                    )
                values.columns = names
                records = values.to_dict("records")
                text = (
                    separator.join(map(encoder.encode, records))
                    if lines
                    else encoder.encode(records)[1:-1]
                )
            else:
                text = _exact_json_records(chunk, names, separator)
            if offset:
                stream.write(separator)
            stream.write(text)
        if not lines:
            stream.write("]")
        elif len(frame):
            stream.write("\n")


@contextlib.contextmanager
def _export_destination(path: str, suffix: str):
    """Stage local replacements beside the destination, and use the URL filesystem for remote files."""
    from fsspec.core import split_protocol, url_to_fs

    protocol, _ = split_protocol(path)
    if protocol is not None:
        fs, target = url_to_fs(path, skip_instance_cache=True)
        if protocol not in {"file", "local"}:
            # The filesystem discards its buffered write if serialization fails.
            with fs.transaction:
                mode = "wb" if suffix == ".parquet" else "w"
                kwargs = {} if mode == "wb" else {"encoding": "utf-8"}
                with fs.open(target, mode, **kwargs) as stream:
                    yield stream
            return
        path = target
    destination = Path(path).resolve()
    with tempfile.TemporaryDirectory(dir=destination.parent) as directory:
        staged = Path(directory) / destination.name
        yield staged
        if destination.exists():
            staged.chmod(stat.S_IMODE(destination.stat().st_mode))
        os.replace(staged, destination)


def _parquet_schema(frame: Any, parquet_features: Callable | None, empty: bool) -> Any:
    """Fill pandas' missing type information from the projected feature declarations."""
    import pyarrow as pa
    from hopsworks_common.client.exceptions import FeatureStoreException
    from hopsworks_common.core.type_systems import _convert_offline_type_to_pyarrow_type

    schema = pa.Schema.from_pandas(frame, preserve_index=False)
    if parquet_features is None:
        return schema if empty else None
    original = schema
    # A sparse sample can lose the types of decimals, lists and structs in object columns.
    # Pandas can also promote integers with missing values to floats.
    missing = {
        index
        for index, (_, series) in enumerate(frame.items())
        if empty
        or frame.empty
        or (
            series.dtype.kind == "O"
            and not pa.types.is_string(schema.field(index).type)
        )
        or (series.dtype.kind == "f" and series.hasnans)
    }
    if missing:
        types = {f.name: f.type for f in parquet_features() if f.type}
        for index in missing:
            field = schema.field(index)
            if field.name in types:
                try:
                    dtype = _convert_offline_type_to_pyarrow_type(types[field.name])
                except FeatureStoreException:
                    continue
                # The SDK's "timestamp" omits the physical unit and timezone.
                if not (
                    pa.types.is_timestamp(dtype) and pa.types.is_timestamp(field.type)
                ):
                    schema = schema.set(index, field.with_type(dtype))
    return schema if empty or schema != original else None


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
                frame.to_csv(staged, index=False)
            elif suffix == ".parquet":
                frame.to_parquet(staged, index=False, **parquet_options)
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


def warn(msg: str, *args: Any) -> None:
    """Print a warning; silent in JSON mode.

    Args:
        msg: Printf-style format string.
        *args: Values substituted into ``msg``.
    """
    if JSON_MODE:
        return
    sys.stderr.write(_wrap(_YELLOW, msg % args if args else msg) + "\n")


def error(msg: str, *args: Any) -> None:
    """Print an error; always visible, even in JSON mode.

    Args:
        msg: Printf-style format string.
        *args: Values substituted into ``msg``.
    """
    sys.stderr.write(_wrap(_RED, msg % args if args else msg) + "\n")
