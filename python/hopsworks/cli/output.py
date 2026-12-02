"""Output formatting for the ``hops`` CLI: human-readable tables and JSON.

The global ``--json`` / ``-o json`` flag flips a module-level ``JSON_MODE``
that causes every render helper to emit JSON instead of ANSI-decorated text.
When JSON mode is active the ``success``/``info``/``warn`` helpers are silent
so that stdout contains only the machine-readable payload.
"""

from __future__ import annotations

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
    from collections.abc import Iterable, Sequence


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


def sdk_progress():
    """Keep the SDK's query progress on stderr while producing machine-readable output."""
    return (
        contextlib.redirect_stdout(sys.stderr)
        if JSON_MODE
        else contextlib.nullcontext()
    )


def _record_columns(frame: Any) -> list[str]:
    import click

    names = [str(column) for column in frame.columns]
    if len(set(names)) != len(names):
        raise click.ClickException("JSON records require unique column names.")
    return names


def print_frame_json(frame: Any) -> None:
    """Render a pandas frame as JSON records, preserving arrays and missing cells.

    Args:
        frame: The dataframe to render.
    """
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
            for row in frame.itertuples(index=False, name=None)
        ]
    )


def _write_frame_json(frame: Any, path: Path, *, lines: bool) -> None:
    """Write records with exact decimal tokens and timestamps in epoch milliseconds."""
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
            power = {"s": 3, "ms": 0, "us": -3, "ns": -6}[
                np.datetime_data(native.dtype)[0]
            ]
            return format(Decimal(int(native.astype("int64"))).scaleb(power), "f")
        if isinstance(value, np.generic):
            value = value.item()
        if isinstance(value, float) and not np.isfinite(value):
            return "null"
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        return json.dumps(value, default=str, allow_nan=False)

    keys = [json.dumps(name) + ":" for name in _record_columns(frame)]
    records = (
        "{"
        + ",".join(key + encode(value) for key, value in zip(keys, row, strict=True))
        + "}"
        for row in frame.itertuples(index=False, name=None)
    )
    with path.open("w", encoding="utf-8") as stream:
        if not lines:
            stream.write("[")
        for index, record in enumerate(records):
            if index and not lines:
                stream.write(",")
            stream.write(record)
            if lines:
                stream.write("\n")
        if not lines:
            stream.write("]")


def write_dataframe(frame: Any, path: str, *, empty: bool = False) -> None:
    """Write a dataframe to a file and atomically replace the destination.

    Args:
        frame: The dataframe to export or use for schema inference.
        path: Destination path whose extension selects the file format.
        empty: Write zero rows while preserving the schema inferred from the frame.
    """
    import click

    suffix = Path(path).suffix.lower()
    if suffix not in {".json", ".jsonl", ".csv", ".parquet"}:
        raise click.BadParameter(
            f"Unsupported output format: {suffix}. Use .parquet, .csv, .json, or .jsonl.",
            param_hint="--output",
        )
    destination = Path(path).resolve()
    try:
        with tempfile.TemporaryDirectory(dir=destination.parent) as directory:
            staged = Path(directory) / destination.name
            parquet_options = {}
            if empty:
                # Empty pandas object columns lose their types. Infer them from
                # the bounded query result before dropping the sample row.
                if suffix == ".parquet" and len(frame):
                    import pandas as pd

                    if pd.get_option("io.parquet.engine") != "fastparquet":
                        with contextlib.suppress(ImportError):
                            import pyarrow as pa

                            parquet_options["schema"] = pa.Schema.from_pandas(
                                frame, preserve_index=False
                            )
                frame = frame.head(0)
            if suffix == ".csv":
                frame.to_csv(staged, index=False)
            elif suffix == ".parquet":
                frame.to_parquet(staged, index=False, **parquet_options)
            else:
                _write_frame_json(frame, staged, lines=suffix == ".jsonl")
            if destination.exists():
                staged.chmod(stat.S_IMODE(destination.stat().st_mode))
            os.replace(staged, destination)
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
