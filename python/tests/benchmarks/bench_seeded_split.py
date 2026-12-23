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
"""Time and peak Python allocation of the reproducible split on the Python engine.

Run from `python/`: `uv run python -m tests.benchmarks.bench_seeded_split [rows] [columns]`.
Each implementation runs in its own process, so neither inherits the other's allocations.
`previous` is the split before the canonical hash: a seeded rank of pandas' own row hash.
"""

import subprocess
import sys
import time
import tracemalloc

import numpy as np
import pandas as pd
import pyarrow


def _frame(rows: int, columns: int) -> pd.DataFrame:
    rng = np.random.default_rng(0)
    table = pyarrow.table(
        {f"c{i}": rng.normal(size=rows) for i in range(columns - 1)}
        | {"label": rng.integers(0, 2, size=rows)}
    )
    # converted as a training-data read converts it
    return table.to_pandas()


def _previous(df: pd.DataFrame, seed: int, weights: list[float]) -> np.ndarray:
    golden = np.uint64(0x9E3779B97F4A7C15)
    hashes = pd.util.hash_pandas_object(df, index=False).to_numpy(dtype=np.uint64)
    with np.errstate(over="ignore"):
        keys = (hashes ^ np.uint64(seed)) * golden
    ranked = np.lexsort(
        (pd.util.hash_pandas_object(df, index=False).to_numpy(dtype=np.uint64), keys)
    )
    sizes = [int(len(df) * w) for w in weights[:-1]]
    sizes.append(len(df) - sum(sizes))
    groups = np.empty(len(df), dtype=np.int64)
    groups[ranked] = np.repeat(np.arange(len(weights)), sizes)
    return groups


def _current(df: pd.DataFrame, seed: int, weights: list[float]) -> np.ndarray:
    from hsfs.core import seeded_split  # noqa: PLC0415

    identity = [(c, "bigint" if c == "label" else "double") for c in df.columns]
    return seeded_split._assign(df, identity, seed, weights)


def _measure(name: str, rows: int, columns: int) -> None:
    df = _frame(rows, columns)
    split = {"previous": _previous, "current": _current}[name]
    split(df.head(1000), 42, [0.8, 0.2])  # warm up imports and thread pools
    started = time.perf_counter()
    split(df, 42, [0.8, 0.2])
    elapsed = time.perf_counter() - started
    # timed without tracing, which slows allocation-heavy code several times over
    tracemalloc.start()
    split(df, 42, [0.8, 0.2])
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    frame_mib = df.memory_usage(deep=True).sum() / 2**20
    print(
        f"{name}: {rows} rows x {columns} columns ({frame_mib:.0f} MiB frame): "
        f"{elapsed:.2f} s, peak Python allocation {peak / 2**20:.0f} MiB"
    )


if __name__ == "__main__":
    if len(sys.argv) > 3:
        _measure(sys.argv[3], int(sys.argv[1]), int(sys.argv[2]))
    else:
        rows = sys.argv[1] if len(sys.argv) > 1 else "400000"
        columns = sys.argv[2] if len(sys.argv) > 2 else "20"
        for name in ("previous", "current"):
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "tests.benchmarks.bench_seeded_split",
                    rows,
                    columns,
                    name,
                ],
                check=True,
            )
