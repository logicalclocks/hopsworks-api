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

from __future__ import annotations

import pytest
from hsfs.core import online_store_sql_engine
from hsfs.core.online_store_sql_engine import OnlineStoreSqlClient


class TestConcurrencyFollowsTheConfiguredPool:
    """A caller that asked for a larger pool asked to read more at once.

    The limit was the number of prepared statements, which is the number of
    feature groups in the view. A view over one feature group therefore read one
    at a time however large a pool `options={"maxsize": N}` asked for, and the
    dispatcher's concurrency could not be reached through the public client.
    """

    def _client(self, mocker, statements=1):
        client = OnlineStoreSqlClient.__new__(OnlineStoreSqlClient)
        client._feature_store_id = 1
        client._external = False
        client._async_task_thread = None
        client._prepared_statements = {
            OnlineStoreSqlClient.SINGLE_VECTOR_KEY: dict.fromkeys(
                range(statements), "q"
            )
        }
        client._storage_connector_api = mocker.Mock()
        mocker.patch("hsfs.core.online_store_sql_engine.variable_api.VariableApi")
        started = {}
        mocker.patch.object(
            online_store_sql_engine.AsyncTaskThread,
            "start",
            autospec=True,
            side_effect=lambda self: started.update(thread=self),
        )
        return client, started

    def test_a_bigger_pool_means_more_reads_at_once(self, mocker):
        client, started = self._client(mocker, statements=1)

        client._init_async_mysql_connection(options={"maxsize": 16})

        assert started["thread"]._max_concurrent_tasks == 16

    def test_the_default_is_one_read_per_prepared_statement(self, mocker):
        client, started = self._client(mocker, statements=3)

        client._init_async_mysql_connection(options=None)

        assert started["thread"]._max_concurrent_tasks == 3

    def test_a_view_over_one_group_still_gets_a_slot(self, mocker):
        client, started = self._client(mocker, statements=1)

        client._init_async_mysql_connection(options={})

        assert started["thread"]._max_concurrent_tasks == 1


class TestAFailedStatementSettlesTheOthers:
    """A retry must not queue behind the first attempt's remaining queries."""

    def test_the_other_queries_are_cancelled_before_the_error_is_raised(self, mocker):
        import asyncio

        client = OnlineStoreSqlClient.__new__(OnlineStoreSqlClient)
        client._connection_options = None
        mocker.patch.object(
            OnlineStoreSqlClient,
            "connection_options",
            new_callable=mocker.PropertyMock,
            return_value=None,
        )
        settled = []

        async def query(stmt, _bind, _pool):
            if stmt == "fails":
                raise ConnectionError("gone")
            try:
                await asyncio.sleep(3600)
            finally:
                settled.append(stmt)

        client._query_async_sql = query

        async def run():
            with pytest.raises(ConnectionError):
                await client._execute_prep_statements(
                    {1: "fails", 2: "slow", 3: "slower"},
                    {1: {}, 2: {}, 3: {}},
                    connection_pool=None,
                )
            # Settled by the time the error reached the caller, not later.
            return sorted(settled)

        assert asyncio.run(run()) == ["slow", "slower"]


class TestBatchStitchMatchesKeysAsTheDatabaseReturnsThem:
    """A batch lookup put each group's rows back on the entries by comparing keys.

    The rows carry a timestamp key as the database returns it, a naive UTC
    datetime; an entry carries it as the caller sent it. A deployment's JSON
    sends an ISO string or epoch milliseconds, so no row matched and the whole
    vector, or a joined group's part of it, went missing (HABLE-385).
    """

    import datetime as _dt

    OBSERVED = _dt.datetime(2026, 12, 4, 13, 17, 0)
    HOUR = _dt.datetime(2026, 12, 4, 13, 0, 0)

    def _client(self):
        from hsfs.serving_key import ServingKey

        client = OnlineStoreSqlClient.__new__(OnlineStoreSqlClient)
        client._serving_key_by_serving_index = {
            0: [
                ServingKey("departure_id", 0, required=True),
                ServingKey("observed_at", 0, required=True),
            ],
            1: [ServingKey("hour", 1, required=False, join_on="hour")],
        }
        client._prefix_by_serving_index = {0: "", 1: ""}
        return client

    def _stitch(self, entry):
        client = self._client()
        rows = {
            0: [
                {
                    "departure_id": "d1",
                    "observed_at": self.OBSERVED,
                    "hour": self.HOUR,
                    "delay": 1.0,
                }
            ],
            1: [{"hour": self.HOUR, "temperature_c": 10.5}],
        }
        results, _ = client._stitch_batch_results(
            [entry], [{}], {0: "q0", 1: "q1"}, rows
        )
        return results[0]

    @pytest.mark.parametrize(
        "observed_at, hour",
        [
            ("2026-12-04T13:17:00Z", "2026-12-04T13:00:00Z"),
            ("2026-12-04T13:17:00", "2026-12-04T13:00:00"),
            ("2026-12-04T14:17:00+01:00", "2026-12-04T14:00:00+01:00"),
            (1796390220000, 1796389200000),
            (
                _dt.datetime(2026, 12, 4, 13, 17, tzinfo=_dt.timezone.utc),
                _dt.datetime(2026, 12, 4, 13, 0, tzinfo=_dt.timezone.utc),
            ),
            (OBSERVED, HOUR),
        ],
    )
    def test_every_form_a_caller_sends_finds_both_groups(self, observed_at, hour):
        vector = self._stitch(
            {"departure_id": "d1", "observed_at": observed_at, "hour": hour}
        )

        assert vector["delay"] == 1.0
        assert vector["temperature_c"] == 10.5

    def test_another_time_still_finds_nothing(self):
        vector = self._stitch(
            {
                "departure_id": "d1",
                "observed_at": "2026-12-04T13:18:00Z",
                "hour": "2026-12-04T13:00:00Z",
            }
        )

        assert "delay" not in vector
        assert vector["temperature_c"] == 10.5

    def test_a_string_key_column_is_compared_as_it_is(self):
        assert OnlineStoreSqlClient._key_as("2026-12-04", "2026-12-04") == "2026-12-04"
        assert OnlineStoreSqlClient._key_as("not a time", self.OBSERVED) == "not a time"
