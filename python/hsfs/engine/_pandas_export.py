"""Keep the Arrow types and training schema from the read that supplies a Parquet export."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from hsfs.training_dataset_feature import TrainingDatasetFeature


@dataclass
class _ParquetRead:
    training_schema: list[TrainingDatasetFeature] | None = None


_enabled = ContextVar("preserve_parquet_maps", default=None)


@contextmanager
def _preserve_parquet_maps():
    read = _ParquetRead()
    token = _enabled.set(read)
    try:
        yield read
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
