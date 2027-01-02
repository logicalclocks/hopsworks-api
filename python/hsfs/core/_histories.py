#
#   Copyright 2027 Hopsworks AB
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
"""One form for arrays of structs, such as collected features, in Python and pandas UDFs: a list of dictionaries."""

from __future__ import annotations

import inspect
from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    import pandas as pd
    import pyarrow as pa


# The source of these two goes into the wrappers Spark ships to its workers, where hsfs may be missing, so they use nothing from this module, not even annotations.
def _hopsworks_list_histories(column, history=False):
    """The pandas Series `column` with every array of structs as a list of dictionaries; any other Series unchanged.

    Spark passes an empty array of structs as an empty array of floats, so a column of only empty arrays is converted when `history` says that it holds structs.
    """
    dtype = str(getattr(column, "dtype", None))
    if dtype.startswith(("list<", "large_list<")) and "struct<" in dtype:
        cells = column.array.__arrow_array__().to_pylist()
    elif dtype == "object":
        # A request parameter can put a list among the arrays of a retrieved column, so one cell does not tell.
        arrays = False
        for cell in column:
            if cell is None:
                continue
            if type(cell).__name__ == "ndarray" and (
                cell.dtype == object or not len(cell)
            ):
                arrays = arrays or history or cell.dtype == object
            elif type(cell) is not list:
                # a missing value: pandas.NA, or a NaN or NaT, which differs from itself
                if type(cell).__name__ == "NAType" or (
                    not hasattr(cell, "__len__") and cell != cell
                ):
                    continue
                return column
            if len(cell) and not isinstance(cell[0], dict):
                return column
        if not arrays and any(cell is not None for cell in column):
            return column
        cells = [
            cell.tolist() if type(cell).__name__ == "ndarray" else cell
            for cell in column
        ]
    else:
        return column
    return type(column)(cells, index=column.index, name=column.name, dtype=object)


def _hopsworks_row_dicts(value):
    """`value` with the rows of a Spark array of structs as dictionaries."""
    if type(value) is list and value and hasattr(value[0], "asDict"):
        # asDict is slow, and only a row with nested values needs it
        names = value[0].__fields__
        rows = []
        for row in value:
            for cell in row:
                if isinstance(cell, (tuple, list, dict)):
                    rows.append(row.asDict(recursive=True))
                    break
            else:
                rows.append(dict(zip(names, row)))  # noqa: B905
        return rows
    return value


_LIST_HISTORIES_SOURCE = inspect.getsource(_hopsworks_list_histories)
_ROW_DICTS_SOURCE = inspect.getsource(_hopsworks_row_dicts)


def _to_pandas(table: pa.Table, **options: Any) -> pd.DataFrame:
    """`table` as pandas, keeping the integers of structs in lists.

    By default one null makes pandas read all values of such an integer field as floats, which changes those above 2**53.
    """
    import pyarrow as pa

    types_mapper = options.get("types_mapper")
    histories = [
        i
        for i, dtype in enumerate(table.schema.types)
        if (pa.types.is_list(dtype) or pa.types.is_large_list(dtype))
        and pa.types.is_struct(dtype.value_type)
        and any(pa.types.is_integer(field.type) for field in dtype.value_type)
        and (types_mapper is None or types_mapper(dtype) is None)
    ]
    # Converting a history is the expensive part, so the first conversion gets nulls in its place.
    rest = table
    for i in histories:
        rest = rest.set_column(i, table.schema.names[i], pa.nulls(table.num_rows))
    frame = rest.to_pandas(**options)
    for i in histories:
        name = table.schema.names[i]
        if name not in frame.columns:
            return table.to_pandas(**options)
        frame[name] = (
            table[i].to_pandas(integer_object_nulls=True).set_axis(frame.index)
        )
    return frame
