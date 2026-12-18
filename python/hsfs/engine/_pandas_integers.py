"""Keep a 64-bit integer column exact in a pandas frame where float64 would round it.

Arrow and pandas turn an integer column that holds a null into float64, which rounds every value
above 2^53: a key or an id then reads as a neighbouring value. The helpers here return the frame a
default conversion gives, except for a 64-bit integer column that holds a null and a value float64
cannot hold: that column comes back as pandas' nullable integer dtype, with a warning naming it.
Every other column, a smaller integer with a null included, stays as the default conversion gives it.
"""

from __future__ import annotations

import contextlib
import contextvars
import warnings
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence

    import pandas as pd
    import pyarrow as pa


# float64 holds every integer up to this magnitude
_EXACT_IN_FLOAT64 = 2**53


def _warn(names: list[str]) -> None:
    warnings.warn(
        f"Integer columns {names} hold a null and values above 2^53, which float64 rounds: "
        "they are returned as pandas nullable integers (Int64 or UInt64) to stay exact. "
        'Use `.astype("float64")` to get the rounded floats.',
        stacklevel=3,
    )


class _Integers:
    """The 64-bit integer columns of one converted table: frame position, Arrow column, null and size."""

    def __init__(self, table: pa.Table, frame: pd.DataFrame) -> None:
        import pandas as pd
        import pyarrow as pa
        import pyarrow.compute as pc

        self.rows = table.num_rows
        self.columns = {}
        for field, column in zip(table.schema, table.columns, strict=True):
            if pa.types.is_int64(field.type):
                dtype = pd.Int64Dtype()
            elif pa.types.is_uint64(field.type):
                dtype = pd.UInt64Dtype()
            else:
                continue
            positions = [
                i for i, name in enumerate(frame.columns) if name == field.name
            ]
            if len(positions) != 1 or field.name in self.columns:
                # moved into the index, or a name that is not unique: left as converted
                self.columns.pop(field.name, None)
                continue
            above = False
            if column.null_count < len(column):
                bounds = pc.min_max(column).as_py()
                above = max(abs(bounds["min"]), abs(bounds["max"])) > _EXACT_IN_FLOAT64
            self.columns[field.name] = (
                positions[0],
                column,
                dtype,
                column.null_count > 0,
                above,
            )

    def _keep_exact(self, frame: pd.DataFrame, name: str) -> None:
        position, column, dtype, _, _ = self.columns[name]
        frame.isetitem(
            position, column.to_pandas(types_mapper={column.type: dtype}.get).array
        )


# The tables of one read of several files, while `_one_decision` is open.
_tables: contextvars.ContextVar[list[tuple[pd.DataFrame, _Integers]] | None] = (
    contextvars.ContextVar("_tables", default=None)
)


def _table_to_pandas(
    table: pa.Table,
    types_mapper: Callable[[pa.DataType], Any] | None = None,
    **options: Any,
) -> pd.DataFrame:
    """`table.to_pandas(**options)`, exact for the columns the module names.

    A column the conversion moved into the index, or whose name is not unique, is left as converted.
    Inside `_one_decision` the frame is the plain conversion: `_concat` decides over all the tables.
    """
    frame = table.to_pandas(types_mapper=types_mapper, **options)
    integers = _Integers(table, frame)
    tables = _tables.get()
    if tables is not None:
        tables.append((frame, integers))
        return frame
    kept = [
        name
        for name, (_, _, _, null, above) in integers.columns.items()
        if null and above
    ]
    for name in kept:
        integers._keep_exact(frame, name)
    if kept:
        _warn(kept)
    return frame


@contextlib.contextmanager
def _one_decision() -> Iterator[Callable[[list[pd.DataFrame]], pd.DataFrame]]:
    """One read of a dataset of several files: yields the `pd.concat` of the frames read inside it.

    Each file is converted by `_table_to_pandas` as it is read. A column is exact or not for the
    whole dataset: file by file, a file whose values are all exact in float64 would turn the joined
    column into float64 and round the values of another file.
    """
    tables: list[tuple[pd.DataFrame, _Integers]] = []
    token = _tables.set(tables)
    try:
        yield lambda frames: _concat(frames, tables)
    finally:
        _tables.reset(token)


def _concat(
    frames: list[pd.DataFrame], tables: list[tuple[pd.DataFrame, _Integers]]
) -> pd.DataFrame:
    """`pd.concat(frames, ignore_index=True)`, exact for the columns the module names.

    A column is kept exact when every frame that has it read it as one 64-bit integer type, and
    over all the frames it holds a null (a frame without the column counts) and a value above 2^53.
    """
    import pandas as pd

    converted = {id(frame): integers for frame, integers in tables}
    names = dict.fromkeys(
        name
        for frame in frames
        if id(frame) in converted
        for name in converted[id(frame)].columns
    )
    kept = []
    for name in names:
        null = above = False
        dtypes = set()
        for frame in frames:
            integers = converted.get(id(frame))
            if integers is not None and name in integers.columns:
                _, _, dtype, column_null, column_above = integers.columns[name]
                dtypes.add(dtype)
                null = null or column_null
                above = above or column_above
            elif name in frame.columns:
                # read another way, or as another type: left as converted
                dtypes.add(None)
            elif len(frame):
                null = True
        if null and above and len(dtypes) == 1:
            kept.append(name)
    for frame in frames:
        integers = converted.get(id(frame))
        for name in kept:
            if integers is not None and name in integers.columns:
                integers._keep_exact(frame, name)
    if kept:
        _warn(kept)
    return pd.concat(frames, ignore_index=True)


def _frame_from_rows(
    rows: Sequence[Any],
    columns: Sequence[str] | None = None,
    frame: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """`pd.DataFrame(rows, columns=columns)`, exact for the columns the module names.

    Rows are Python values (an online read, feature vectors), so the integers are still exact here.
    `frame` is the default conversion of the same rows, when the caller builds it another way.
    """
    import pandas as pd

    if frame is None:
        frame = pd.DataFrame(rows, columns=columns)
    rounded = [
        position
        for position, dtype in enumerate(frame.dtypes)
        if dtype == "float64" and frame.iloc[:, position].isna().any()
    ]
    if not rounded:
        return frame
    exact = pd.DataFrame(rows, columns=columns, dtype=object)
    kept = []
    for position in rounded:
        values = exact.iloc[:, position]
        if pd.api.types.infer_dtype(values, skipna=True) != "integer":
            continue
        if not any(abs(int(v)) > _EXACT_IN_FLOAT64 for v in values.dropna()):
            continue
        try:
            frame.isetitem(position, values.astype("Int64").array)
        except (OverflowError, TypeError, ValueError):
            # wider than a signed 64 bits: left as pandas builds it
            continue
        kept.append(str(frame.columns[position]))
    if kept:
        _warn(kept)
    return frame


def _read_sql(statement: Any, connection: Any) -> pd.DataFrame:
    """`pd.read_sql(statement, connection)` on a SQLAlchemy connection, exact for the columns the module names."""
    import pandas as pd

    result = connection.execute(statement)
    names = list(result.keys())
    rows = [tuple(row) for row in result.fetchall()]
    # what pd.read_sql builds: a decimal becomes a float
    frame = pd.DataFrame.from_records(rows, columns=names, coerce_float=True)
    return _frame_from_rows(rows, names, frame)
