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
"""Executable semantics of a TTL on the history of point-in-time training data.

A training row at event time t reads the events in (t - ttl, t], whenever the
training data is generated. The pit_ttl_*.sql resources are the statements the
backend test TestConstructorControllerCollect (hopsworks-ee,
src/test/resources/x2/) generates for a TTL of one hour and a collect of two
events. They run unchanged here, on fixtures from 1970, so a bound relative to
the current time would leave every history empty.
"""

from __future__ import annotations

from datetime import datetime

import pytest

from tests.engine.test_pit_windowed_timeline import (
    _duckdb_run_golden,
    _spark_run_golden,
    _spark_session,
)


TTL = 3600
COLLECT_N = 2
MICRO = 1e-6

SOURCE = [
    (1, 1000.0, 1.0),
    (1, 2000.0, 2.0),
    (1, 4000.0, 4.0),
    (1, 4600.5, 8.0),
    (3, 100.0, 16.0),
]
SPINE = [
    (1, 500.0, 0.0),  # before the first event
    (1, 1500.0, 0.0),
    (1, 4500.0, 0.0),
    (1, 4600.0, 0.0),  # the event at 1000 is exactly one TTL old
    (1, 4600.0 - MICRO, 0.0),
    (1, 5600.0, 0.0),  # the event at 2000 expires while the entity is idle
    (1, 7600.0, 0.0),
    (1, 8200.5, 0.0),  # the last event is exactly one TTL old
    (1, 8200.5 - MICRO, 0.0),
    (1, 90000.0, 1.0),
    (2, 4600.0, 1.0),  # no events
    (3, 4000.0, 1.0),
]


def _live(entity, at):
    """Return the entity's live events at a time, newest first."""
    age = [(round((at - sec) / MICRO), sec, v) for e, sec, v in SOURCE if e == entity]
    return [(sec, v) for micros, sec, v in sorted(age) if 0 <= micros < TTL * 10**6]


def _seconds(value):
    # both fixtures load, and both engines return, naive local timestamps
    if isinstance(value, datetime):
        value = value.timestamp()
    return value if value is None else round(value, 6)


def _expected_collect(inner):
    rows = []
    for entity, at, label in SPINE:
        live = _live(entity, at)[:COLLECT_N]
        if live:
            rows.append((entity, _seconds(at), label, entity, live[0][0], live))
        elif not inner:
            rows.append((entity, _seconds(at), label, None, None, None))
    return sorted(rows, key=str)


def _collected(events):
    if events is None:
        return None
    pairs = [(e["ts"], e["amount"]) for e in events]
    return [(_seconds(ts), amount) for ts, amount in pairs]


def _normalized_collect(rows):
    return sorted(
        (
            (pk, _seconds(ts), label, h_pk, _seconds(h_ts), _collected(events))
            for pk, ts, label, h_pk, h_ts, events in rows
        ),
        key=str,
    )


def _expected_aggregate():
    rows = []
    for entity, at, label in SPINE:
        amounts = [v for _, v in _live(entity, at)]
        rows.append((entity, _seconds(at), label, sum(amounts) or None, len(amounts)))
    return sorted(rows, key=str)


def _normalized_aggregate(rows):
    return sorted(((r[0], _seconds(r[1]), *r[2:]) for r in rows), key=str)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    pytest.importorskip("pyspark")
    session = _spark_session(tmp_path_factory.mktemp("warehouse"), "pit-history-ttl")
    yield session
    session.stop()


@pytest.mark.parametrize("join", ["left", "inner"])
class TestCollect:
    def test_duckdb(self, join):
        rows = _duckdb_run_golden(f"pit_ttl_collect_{join}_duckdb.sql", SOURCE, SPINE)
        assert _normalized_collect(rows) == _expected_collect(join == "inner")

    def test_spark(self, spark, join):
        rows = _spark_run_golden(
            spark, f"pit_ttl_collect_{join}_spark.sql", SOURCE, SPINE
        )
        assert _normalized_collect(rows) == _expected_collect(join == "inner")


def test_collect_on_the_root_duckdb():
    rows = _duckdb_run_golden("pit_ttl_collect_root_duckdb.sql", SOURCE, SPINE)
    got = sorted((pk, _seconds(ts), _collected(events)) for pk, ts, events, *_ in rows)
    assert got == sorted(
        (entity, sec, _live(entity, sec)[:COLLECT_N]) for entity, sec, _ in SOURCE
    )


class TestAggregateWithoutWindow:
    def test_duckdb(self):
        rows = _duckdb_run_golden("pit_ttl_aggregate_duckdb.sql", SOURCE, SPINE)
        assert _normalized_aggregate(rows) == _expected_aggregate()

    def test_spark(self, spark):
        rows = _spark_run_golden(spark, "pit_ttl_aggregate_spark.sql", SOURCE, SPINE)
        assert _normalized_aggregate(rows) == _expected_aggregate()
