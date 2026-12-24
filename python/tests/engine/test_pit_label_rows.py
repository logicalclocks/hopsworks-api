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
"""Every label row survives a point-in-time query with two joins once.

The pit_two_joins_*.sql resources are the statements the backend's
TestConstructorControllerCollect (hopsworks-ee src/test/resources/x2/) generates
for labels joined with a running aggregate and with the latest row of the same
feature group, and the pit_composite_keys_*.sql resources for labels joined on
two keys.
"""

from __future__ import annotations

import pytest

from tests.engine.test_pit_windowed_timeline import (
    RESOURCES,
    _duckdb_run_golden,
    _epoch_seconds,
    _spark_run_golden,
    _spark_session,
)


SOURCE = [(1, 1000.0, 1.0), (1, 2000.0, 2.0), (2, 1000.0, 4.0)]
SPINE = [
    (1, 1500.0, 0.0),
    (1, 1500.0, 0.0),  # the same label twice
    (1, 1500.0, 1.0),  # another label at the same time
    (1, 500.0, 0.0),  # before the first event
    (2, 1500.0, 1.0),
    (None, 1500.0, 1.0),
]


def _expected(inner):
    rows = []
    for entity, at, label in SPINE:
        amounts = [v for e, sec, v in SOURCE if e == entity and sec <= at]
        if amounts or not inner:
            latest = amounts[-1] if amounts else None
            rows.append((entity, label, sum(amounts) or None, len(amounts), latest))
    return sorted(rows, key=str)


def _normalized(rows):
    return sorted(((r[0], *r[2:]) for r in rows), key=str)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    session = _spark_session(tmp_path_factory.mktemp("warehouse"), "pit-label-rows")
    yield session
    session.stop()


@pytest.mark.parametrize("join", ["left", "inner"])
class TestTwoJoins:
    def test_duckdb(self, join):
        rows = _duckdb_run_golden(f"pit_two_joins_{join}_duckdb.sql", SOURCE, SPINE)
        assert _normalized(rows) == _expected(join == "inner")

    def test_spark(self, spark, join):
        rows = _spark_run_golden(
            spark, f"pit_two_joins_{join}_spark.sql", SOURCE, SPINE
        )
        assert _normalized(rows) == _expected(join == "inner")


# (pk, k2, seconds, amount)
EVENTS = [
    (1, 1, 1000.0, 1.0),
    (1, 1, 2000.0, 2.0),
    (1, 1, 3000.0, 4.0),
    (1, 2, 1000.0, 8.0),
    (2, 1, 1000.0, 16.0),
]
# (a, b, seconds, is_fraud): `a` is joined to `pk` and `b` to `k2`
LABELS = [
    (1, 1, 2500.0, 1.0),
    (1, 1, 2500.0, 1.0),  # the same label twice
    (1, 1, 3000.0, 2.0),  # at the time of an event
    (1, 2, 2500.0, 1.0),
    (2, 1, 500.0, 1.0),  # before the first event
    (2, 2, 2500.0, 1.0),  # a key without events
    (1, None, 2500.0, 1.0),
    (1, 1, 2500.0, 0.0),  # filtered out
]


def _composite_expected(inner):
    rows = []
    for a, b, at, label in LABELS:
        events = sorted(
            (sec, v) for pk, k2, sec, v in EVENTS if (pk, k2) == (a, b) and sec <= at
        )
        if label > 0 and (events or not inner):
            rows.append(
                (
                    a,
                    b,
                    at,
                    label,
                    tuple(reversed(events[-2:])),
                    sum(v for _, v in events) or None,
                    len(events),
                )
            )
    return sorted(rows, key=str)


def _composite_normalized(rows):
    return sorted(
        (
            (
                a,
                b,
                _epoch_seconds(ts),
                label,
                # a label without events collects an empty list, never a missing value
                None
                if collected is None
                else tuple((_epoch_seconds(e["ts"]), e["amount"]) for e in collected),
                total,
                count,
            )
            for a, b, ts, label, collected, total, count in rows
        ),
        key=str,
    )


@pytest.mark.parametrize("join", ["left", "inner"])
class TestCompositeKeys:
    """Labels filtered on their own column, joined on two keys to a collect and a sum.

    The pit_composite_keys_*.sql resources come from the backend's
    TestConstructorControllerCollect#testCompositeKeysIdentifyALabel.
    """

    def test_duckdb(self, join):
        duckdb = pytest.importorskip("duckdb")
        with open(f"{RESOURCES}/pit_composite_keys_{join}_duckdb.sql") as f:
            sql = f.read().strip()
        con = duckdb.connect()
        con.execute("CREATE SCHEMA fs1")
        con.execute(
            "CREATE TABLE fs1.fg2_1 (pk BIGINT, k2 BIGINT, ts TIMESTAMP, amount DOUBLE)"
        )
        con.execute(
            "CREATE TABLE fs1.labels2_1 (a BIGINT, b BIGINT, ts TIMESTAMP, is_fraud DOUBLE)"
        )
        for table, rows in (("fg2_1", EVENTS), ("labels2_1", LABELS)):
            for k1, k2, sec, value in rows:
                con.execute(
                    f"INSERT INTO fs1.{table} SELECT ?, ?, to_timestamp(?), ?",
                    [k1, k2, sec, value],
                )
        rows = con.execute(sql).fetchall()
        assert _composite_normalized(rows) == _composite_expected(join == "inner")

    def test_spark(self, spark, join):
        with open(f"{RESOURCES}/pit_composite_keys_{join}_spark.sql") as f:
            sql = f.read().strip()
        spark.sql("CREATE DATABASE IF NOT EXISTS fs1")
        for table, rows, schema in (
            ("fg2_1", EVENTS, "pk long, k2 long, sec double, amount double"),
            ("labels2_1", LABELS, "a long, b long, sec double, is_fraud double"),
        ):
            names = [c.split()[0] for c in schema.split(", ")]
            spark.createDataFrame(rows, schema).selectExpr(
                names[0], names[1], "timestamp_seconds(sec) AS ts", names[3]
            ).write.mode("overwrite").saveAsTable(f"fs1.{table}")
        rows = [tuple(r) for r in spark.sql(sql).collect()]
        assert _composite_normalized(rows) == _composite_expected(join == "inner")
