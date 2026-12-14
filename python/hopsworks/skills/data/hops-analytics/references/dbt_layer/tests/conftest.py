"""Runs the dbt models on DuckDB over sample source rows, as run_layer.py runs them on Trino.

Write the rows in tests/sample.py as ROWS = {"<feature group>_<version>": [{column: value}, ...]};
a column left out is null. The source tables are created from the schemas system.yaml records
under sources. A gold layer's sample.py also sets DBT = "marts/<mart>", the mart's dbt project.

    def test_one_row_per_click(full):
        assert full["clicks"]["click_id"].is_unique
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml


LAYER = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(LAYER), str(LAYER / "tests")]


class Models:
    def __init__(self, tmp: Path):
        import duckdb
        import sample

        self.tmp, self.db = tmp, tmp / "bronze.duckdb"
        self.project = tmp / "dbt"
        shutil.copytree(
            LAYER / getattr(sample, "DBT", "dbt"),
            self.project,
            ignore=shutil.ignore_patterns("target", "logs", "tests", "dashboards"),
        )
        spec = yaml.safe_load((LAYER / "system.yaml").read_text(encoding="utf-8"))
        with duckdb.connect(str(self.db)) as con:
            for source in spec["sources"]:
                table = f"{source['name']}_{source.get('version', 1)}"
                schema = {
                    c: "timestamp" if str(kind).startswith("timestamp") else kind
                    for c, kind in source["schema"].items()
                }
                columns = ", ".join(f'"{c}" {kind}' for c, kind in schema.items())
                con.execute(f"create table {table} ({columns})")
                rows = sample.ROWS.get(table) or []
                if unknown := {c for row in rows for c in row} - set(schema):
                    raise ValueError(f"{table} has no column {sorted(unknown)}")
                marks = ", ".join("?" * len(schema))
                for row in rows:
                    values = [row.get(c) for c in schema]
                    con.execute(f"insert into {table} values ({marks})", values)

    def dbt(self, command: str, window=None, select: str = "*") -> Path:
        import run_layer

        target = self.tmp / f"target-{command}"
        args = run_layer.dbt_args(command, self.project, target, window, select)
        done = subprocess.run(
            [sys.executable, "-m", "dbt.cli.main", *args, "--target", "test"],
            env={**os.environ, "DBT_DUCKDB_PATH": str(self.db)},
            capture_output=True,
            text=True,
        )
        assert done.returncode == 0, done.stdout[-4000:] + done.stderr[-2000:]
        return target

    def tables(self, window=None) -> dict:
        """Every model of models/silver, or a mart's models/gold, by name, as a DataFrame."""
        import duckdb
        import run_layer

        models = run_layer.compiled(self.project, self.dbt("compile", window))
        with duckdb.connect(str(self.db), read_only=True) as con:
            return {
                path.stem: con.execute(run_layer.read_sql(path)).fetch_df()
                for path in sorted(models.glob("*.sql"))
            }


@pytest.fixture(scope="session")
def models(tmp_path_factory) -> Models:
    """`models.tables((start, end))` for a window; `models.dbt("build")` runs the data tests."""
    return Models(tmp_path_factory.mktemp("layer"))


@pytest.fixture(scope="session")
def full(models) -> dict:
    """The tables of the whole sample history."""
    return models.tables()
