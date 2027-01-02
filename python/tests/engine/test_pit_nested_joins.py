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
"""Execute the SQL the backend generates for a nested join beside a plain one.

The pit_nested_joins_*.sql resources come from the backend's
TestSavedQueryReplay#testNestedJoinsBesideAPlainJoinReplay.
The labels join a sibling on `id`, and a middle feature group on `k2` that joins a leaf on `k3`.
"""

from __future__ import annotations

import os

import pytest


RESOURCES = os.path.join(os.path.dirname(__file__), "resources")

TABLES = {
    # (id, k2, seconds, label)
    "labels_1": (
        "id BIGINT, k2 BIGINT, ts TIMESTAMP, label DOUBLE",
        [
            (1, 10, 1500, 0.0),
            (1, 10, 3500, 1.0),  # the same entity later
            (2, 10, 3500, 0.0),  # another entity with the same middle row
            (3, 20, 3500, 0.0),  # a middle row without a leaf
            (4, 99, 3500, 1.0),  # no middle row
            (5, None, 3500, 1.0),
            (6, 10, 500, 0.0),  # before every event
        ],
    ),
    "sibling_1": (
        "id BIGINT, ts TIMESTAMP, s1 DOUBLE",
        [(1, 1000, 1.0), (1, 3000, 2.0), (1, 4000, 3.0), (3, 1000, 4.0)],
    ),
    "middle_1": (
        "k2 BIGINT, k3 BIGINT, ts TIMESTAMP, m1 DOUBLE",
        [(10, 100, 1000, 10.0), (10, 200, 3000, 20.0), (20, 300, 1000, 30.0)],
    ),
    "leaf_1": (
        "k3 BIGINT, ts TIMESTAMP, l1 DOUBLE",
        [
            (100, 1000, 100.0),
            (200, 1000, 200.0),
            (200, 3200, 201.0),
            (200, 3600, 202.0),
        ],
    ),
}

# (id, label, s1, m1, x_l1)
EXPECTED = [
    (1, 0.0, 1.0, 10.0, 100.0),
    (1, 1.0, 2.0, 20.0, 201.0),
    (2, 0.0, None, 20.0, 201.0),
    (3, 0.0, 4.0, 30.0, None),
    (4, 1.0, None, None, None),
    (5, 1.0, None, None, None),
    (6, 0.0, None, None, None),
]


def _golden(engine):
    with open(f"{RESOURCES}/pit_nested_joins_{engine}.sql") as f:
        return f.read().strip()


def test_duckdb():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("CREATE SCHEMA fs1")
    for table, (schema, rows) in TABLES.items():
        values = ", ".join(
            "to_timestamp(?)" if column.endswith("TIMESTAMP") else "?"
            for column in schema.split(", ")
        )
        con.execute(f"CREATE TABLE fs1.{table} ({schema})")
        con.executemany(f"INSERT INTO fs1.{table} SELECT {values}", rows)
    assert sorted(con.execute(_golden("duckdb")).fetchall()) == EXPECTED


def test_spark(golden_spark):
    for table, (schema, rows) in TABLES.items():
        golden_spark.createDataFrame(
            rows, schema.replace("TIMESTAMP", "BIGINT")
        ).selectExpr(
            *(
                "timestamp_seconds(ts) AS ts" if name == "ts" else name
                for name in (column.split()[0] for column in schema.split(", "))
            )
        ).write.mode("overwrite").saveAsTable(f"fs1.{table}")
    rows = golden_spark.sql(_golden("spark")).collect()
    assert sorted(tuple(row) for row in rows) == EXPECTED
