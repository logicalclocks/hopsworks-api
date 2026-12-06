"""Preserve Arrow map types while the CLI reads data for a Parquet export."""

from contextlib import contextmanager
from contextvars import ContextVar


_enabled = ContextVar("preserve_parquet_maps", default=False)


@contextmanager
def _preserve_parquet_maps():
    token = _enabled.set(True)
    try:
        yield
    finally:
        _enabled.reset(token)


def _contains_type(dtype, predicate):
    return predicate(dtype) or any(
        _contains_type(dtype.field(i).type, predicate) for i in range(dtype.num_fields)
    )


def _map_dtype(dtype):
    import pandas as pd
    import pyarrow as pa

    # Arrow's default conversion can turn timestamps inside a map into bare integers.
    if _contains_type(dtype, pa.types.is_map):
        return pd.ArrowDtype(dtype)
    return None
