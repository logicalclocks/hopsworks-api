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
feature group.
"""

from __future__ import annotations

import pytest

from tests.engine.test_pit_windowed_timeline import (
    _duckdb_run_golden,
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
