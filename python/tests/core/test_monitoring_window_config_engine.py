#
#   Copyright 2024 Hopsworks AB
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
from datetime import datetime, timedelta
from unittest.mock import MagicMock, call

import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import feature_group, feature_view, util
from hsfs.constructor import filter as filter_module
from hsfs.constructor import query
from hsfs.core import monitoring_window_config as mwc
from hsfs.core import monitoring_window_config_engine as mwce
from hsfs.core.feature_descriptive_statistics import FeatureDescriptiveStatistics
from hsfs.feature import Feature


DEFAULT_FEATURE_NAME = "amount"

ENGINE_GET_TYPE = "hsfs.engine._get_type"
CLIENT_GET_INSTANCE = "hopsworks_common.client._get_instance"


class TestMonitoringWindowConfigEngine:
    def test_time_range_str_to_time_delta(self):
        # Arrange
        monitoring_window_config_engine = mwce.MonitoringWindowConfigEngine()
        all_one_expression = "1w1d1h"
        negative_expression = "-1w-1d-1h"
        disordered_expression = "2h1d1w"
        double_expression = "2h3d"
        just_days_expression = "3d"
        just_hours_expression = "4h"
        just_weeks_expression = "5w"
        just_minutes_expression = "6m"
        just_seconds_expression = "7s"
        just_months_expression = "8M"
        just_years_expression = "9y"

        # Act
        all_one = monitoring_window_config_engine._time_range_str_to_time_delta(
            all_one_expression
        )
        just_days = monitoring_window_config_engine._time_range_str_to_time_delta(
            just_days_expression
        )
        just_hours = monitoring_window_config_engine._time_range_str_to_time_delta(
            just_hours_expression
        )
        just_weeks = monitoring_window_config_engine._time_range_str_to_time_delta(
            just_weeks_expression
        )
        disordered = monitoring_window_config_engine._time_range_str_to_time_delta(
            disordered_expression
        )
        double = monitoring_window_config_engine._time_range_str_to_time_delta(
            double_expression
        )
        with pytest.raises(ValueError, match=r"window_length"):
            monitoring_window_config_engine._time_range_str_to_time_delta(
                negative_expression, "window_length"
            )
        with pytest.raises(ValueError, match=r"window_length"):
            monitoring_window_config_engine._time_range_str_to_time_delta(
                just_minutes_expression, "window_length"
            )
        with pytest.raises(ValueError, match=r"window_length"):
            monitoring_window_config_engine._time_range_str_to_time_delta(
                just_seconds_expression, "window_length"
            )
        with pytest.raises(ValueError, match=r"window_length"):
            monitoring_window_config_engine._time_range_str_to_time_delta(
                just_months_expression, "window_length"
            )
        with pytest.raises(ValueError, match=r"window_length"):
            monitoring_window_config_engine._time_range_str_to_time_delta(
                just_years_expression, "window_length"
            )

        # Assert
        assert isinstance(all_one, timedelta)
        assert all_one == timedelta(days=1, hours=1, weeks=1)
        assert isinstance(disordered, timedelta)
        assert disordered == timedelta(days=1, hours=2, weeks=1)
        assert isinstance(double, timedelta)
        assert double == timedelta(days=3, hours=2)
        assert isinstance(just_days, timedelta)
        assert just_days == timedelta(days=3)
        assert isinstance(just_hours, timedelta)
        assert just_hours == timedelta(hours=4)
        assert isinstance(just_weeks, timedelta)
        assert just_weeks == timedelta(weeks=5)

    def test_get_window_start_end_times_all_time(self):
        # Arrange
        monitoring_window_config_engine = mwce.MonitoringWindowConfigEngine()
        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ALL_TIME,
        )

        # Act
        before_time = util._convert_event_time_to_timestamp(datetime.now())
        (
            start_time,
            end_time,
        ) = monitoring_window_config_engine._get_window_start_end_times(config)
        after_time = util._convert_event_time_to_timestamp(datetime.now())

        # Assert
        assert start_time is None
        assert before_time <= end_time <= after_time

    def test_get_window_start_end_times_rolling_time_no_window_length(self):
        # Arrange
        monitoring_window_config_engine = mwce.MonitoringWindowConfigEngine()
        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1w1d1h",
        )

        # Act
        before_time = util._convert_event_time_to_timestamp(datetime.now())
        (
            start_time,
            end_time,
        ) = monitoring_window_config_engine._get_window_start_end_times(
            config,
        )
        after_time = util._convert_event_time_to_timestamp(datetime.now())

        # Assert
        assert (
            before_time
            <= (
                start_time
                + (timedelta(weeks=1, days=1, hours=1).total_seconds() * 1000)
            )
            <= after_time
        )
        assert before_time <= end_time <= after_time

    def test_get_window_start_end_times_rolling_time_short_window_length(self):
        # Arrange
        monitoring_window_config_engine = mwce.MonitoringWindowConfigEngine()
        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="2w1d",
            window_length="1d",
        )

        # Act
        before_time = util._convert_event_time_to_timestamp(
            datetime.now() - timedelta(seconds=1)
        )
        (
            start_time,
            end_time,
        ) = monitoring_window_config_engine._get_window_start_end_times(
            config,
        )
        after_time = util._convert_event_time_to_timestamp(
            datetime.now() + timedelta(seconds=1)
        )

        # Assert
        assert (
            before_time
            <= start_time + (timedelta(weeks=2, days=1).total_seconds() * 1000)
            <= after_time
        )
        assert (
            before_time
            <= end_time + (timedelta(weeks=2).total_seconds() * 1000)
            <= after_time
        )

    def test_get_window_start_end_times_rolling_time_long_window_length(self):
        # Arrange
        monitoring_window_config_engine = mwce.MonitoringWindowConfigEngine()
        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1d",
            window_length="48h",
        )

        # Act
        before_time = util._convert_event_time_to_timestamp(
            datetime.now() - timedelta(seconds=1)
        )
        (
            start_time,
            end_time,
        ) = monitoring_window_config_engine._get_window_start_end_times(
            config,
        )
        after_time = util._convert_event_time_to_timestamp(
            datetime.now() + timedelta(seconds=1)
        )

        # Assert
        assert (
            before_time
            <= start_time + (timedelta(days=1).total_seconds() * 1000)
            <= after_time
        )
        assert before_time <= end_time <= after_time

    def test_fetch_feature_group_data(self, mocker, backend_fixtures):
        # Arrange
        unit_test_fg = feature_group.FeatureGroup.from_response_json(
            backend_fixtures["feature_group"]["get"]["response"]
        )
        mocker.patch(ENGINE_GET_TYPE, return_value="spark")
        select_mock = mocker.patch(
            "hsfs.feature_group.FeatureGroup.select",
            return_value=query.Query.from_response_json(
                backend_fixtures["query"]["get"]["response"]
            ),
        )
        as_of_mock = mocker.patch(
            "hsfs.constructor.query.Query.as_of",
            return_value=query.Query.from_response_json(
                backend_fixtures["query"]["get"]["response"]
            ),
        )
        read_mock = mocker.patch("hsfs.constructor.query.Query.read")
        config_engine = mwce.MonitoringWindowConfigEngine()
        start_time = (datetime.now() - timedelta(days=1)).timestamp()
        end_time = datetime.now().timestamp()

        # Act
        _ = config_engine._fetch_feature_group_data(
            entity=unit_test_fg,
            feature_names=None,
            start_time=None,
            end_time=None,
        )
        _ = config_engine._fetch_feature_group_data(
            entity=unit_test_fg,
            feature_names=[DEFAULT_FEATURE_NAME],
            start_time=start_time,
            end_time=end_time,
        )
        _ = config_engine._fetch_feature_group_data(
            entity=unit_test_fg,
            feature_names=None,
            start_time=start_time,
            end_time=None,
        )
        _ = config_engine._fetch_feature_group_data(
            entity=unit_test_fg,
            feature_names=[DEFAULT_FEATURE_NAME],
            start_time=None,
            end_time=end_time,
        )

        # Assert
        assert select_mock.call_count == 2
        as_of_mock.assert_has_calls(
            [
                call(exclude_until=None, wallclock_time=None),
                call(exclude_until=start_time, wallclock_time=end_time),
                call(exclude_until=start_time, wallclock_time=None),
                call(exclude_until=None, wallclock_time=end_time),
            ],
            any_order=False,
        )
        assert read_mock.call_count == 4

    def test_fetch_feature_group_data_with_model_filter(self, mocker, backend_fixtures):
        # Arrange
        unit_test_fg = feature_group.FeatureGroup.from_response_json(
            backend_fixtures["feature_group"]["get"]["response"]
        )
        mocker.patch(ENGINE_GET_TYPE, return_value="spark")
        select_query = query.Query.from_response_json(
            backend_fixtures["query"]["get"]["response"]
        )
        mocker.patch(
            "hsfs.feature_group.FeatureGroup.select",
            return_value=select_query,
        )
        filter_mock = mocker.patch(
            "hsfs.constructor.query.Query.filter",
            return_value=select_query,
        )
        as_of_mock = mocker.patch(
            "hsfs.constructor.query.Query.as_of",
            return_value=select_query,
        )
        mocker.patch("hsfs.constructor.query.Query.read")
        config_engine = mwce.MonitoringWindowConfigEngine()
        # Use millis-since-epoch (the format produced by get_window_start_end_times).
        start_time = 1_700_000_000_000
        end_time = 1_700_086_400_000

        # Act — model monitoring always resolves event_time="log_time",
        # so the caller supplies the log_time Feature explicitly.
        _ = config_engine._fetch_feature_group_data(
            entity=unit_test_fg,
            feature_names=[DEFAULT_FEATURE_NAME],
            start_time=start_time,
            end_time=end_time,
            model_filter=("my_model", 3),
            event_time_feature=Feature("log_time", type="timestamp"),
        )

        # Assert: model_name + model_version + a combined log_time>= AND log_time< filter
        # (hsfs.util._build_time_filter ANDs both bounds into one Logic filter) = 3 calls.
        # The previous bug constructed Filter("name") with one arg and crashed at runtime;
        # the second bug used as_of(exclude_until=...) which triggered Delta CDF on a
        # logging FG without delta.enableChangeDataFeed. Both must stay fixed.
        assert filter_mock.call_count == 3
        applied = [c.args[0] for c in filter_mock.call_args_list]
        model_filters = applied[:2]
        assert all(isinstance(f, filter_module.Filter) for f in model_filters)
        assert [f._feature.name for f in model_filters] == [
            "model_name",
            "model_version",
        ]
        assert [f._condition for f in model_filters] == [
            filter_module.Filter.EQ,
            filter_module.Filter.EQ,
        ]
        assert model_filters[0]._value == "my_model"
        assert model_filters[1]._value == "3"

        # The event-time filter is half-open: >= start, < end, unlike the
        # previous hardcoded log_time filter which was inclusive on both ends.
        time_logic = applied[2]
        assert isinstance(time_logic, filter_module.Logic)
        assert time_logic._type == filter_module.Logic.AND
        assert time_logic._left_f._feature.name == "log_time"
        assert time_logic._left_f._condition == filter_module.Filter.GE
        assert time_logic._right_f._feature.name == "log_time"
        assert time_logic._right_f._condition == filter_module.Filter.LT
        # log_time filter values are formatted UTC strings for the timestamp column
        # (see Feature._get_filter_value when type=="timestamp").
        assert isinstance(time_logic._left_f._value, str)
        assert isinstance(time_logic._right_f._value, str)
        # And as_of() must NOT be called on the model-monitoring path — that's the CDF
        # trigger we are explicitly avoiding.
        as_of_mock.assert_not_called()

    def test_fetch_feature_group_data_with_event_time_feature(
        self, mocker, backend_fixtures
    ):
        # With an event_time_feature, the window is read as a plain
        # (latest snapshot) filtered query — no model_filter needed.
        unit_test_fg = feature_group.FeatureGroup.from_response_json(
            backend_fixtures["feature_group"]["get"]["response"]
        )
        mocker.patch(ENGINE_GET_TYPE, return_value="spark")
        select_query = query.Query.from_response_json(
            backend_fixtures["query"]["get"]["response"]
        )
        mocker.patch(
            "hsfs.feature_group.FeatureGroup.select",
            return_value=select_query,
        )
        filter_mock = mocker.patch(
            "hsfs.constructor.query.Query.filter",
            return_value=select_query,
        )
        as_of_mock = mocker.patch(
            "hsfs.constructor.query.Query.as_of",
            return_value=select_query,
        )
        mocker.patch("hsfs.constructor.query.Query.read")
        config_engine = mwce.MonitoringWindowConfigEngine()
        start_time = 1_700_000_000_000
        end_time = 1_700_086_400_000

        # Act
        _ = config_engine._fetch_feature_group_data(
            entity=unit_test_fg,
            feature_names=[DEFAULT_FEATURE_NAME],
            start_time=start_time,
            end_time=end_time,
            event_time_feature=Feature(DEFAULT_FEATURE_NAME, type="timestamp"),
        )

        # Assert: one combined half-open filter, and as_of() is NOT called.
        filter_mock.assert_called_once()
        applied = filter_mock.call_args_list[0].args[0]
        assert isinstance(applied, filter_module.Logic)
        assert applied._type == filter_module.Logic.AND
        assert applied._left_f._condition == filter_module.Filter.GE
        assert applied._right_f._condition == filter_module.Filter.LT
        as_of_mock.assert_not_called()

    def test_fetch_feature_view_data(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch(ENGINE_GET_TYPE, return_value="spark")
        mocker.patch("hsfs.engine._get_instance")
        mocker.patch(CLIENT_GET_INSTANCE)
        unit_test_fv = feature_view.FeatureView.from_response_json(
            backend_fixtures["feature_view"]["get"]["response"]
        )
        mock_vector_server = mocker.patch(
            "hsfs.core.vector_server.VectorServer",
        )
        as_of_mock = mocker.patch(
            "hsfs.constructor.query.Query.as_of",
            return_value=query.Query.from_response_json(
                backend_fixtures["query"]["get"]["response"]
            ),
        )
        read_mock = mocker.patch("hsfs.constructor.query.Query.read")

        config_engine = mwce.MonitoringWindowConfigEngine()
        start_time = datetime.now() - timedelta(days=1)
        end_time = datetime.now()

        # Act

        # use as_of
        _ = config_engine._fetch_feature_view_data(
            entity=unit_test_fv,
            feature_names=None,
            start_time=None,
            end_time=None,
        )
        _ = config_engine._fetch_feature_view_data(
            entity=unit_test_fv,
            feature_names=[DEFAULT_FEATURE_NAME],
            start_time=start_time,
            end_time=end_time,
        )

        # Assert
        assert read_mock.call_count == 2
        as_of_mock.assert_has_calls(
            [
                call(exclude_until=None, wallclock_time=None),
                call(exclude_until=start_time, wallclock_time=end_time),
            ],
            any_order=False,
        )
        assert mock_vector_server.call_count == 0

    def test_fetch_feature_view_data_with_event_time_feature(
        self, mocker, backend_fixtures
    ):
        # With an event_time_feature, the FV query is filtered instead of
        # time-travelled with as_of(), so joined feature groups contribute current state.
        mocker.patch(ENGINE_GET_TYPE, return_value="spark")
        mocker.patch("hsfs.engine._get_instance")
        mocker.patch(CLIENT_GET_INSTANCE)
        unit_test_fv = feature_view.FeatureView.from_response_json(
            backend_fixtures["feature_view"]["get"]["response"]
        )
        mocker.patch("hsfs.core.vector_server.VectorServer")
        filter_mock = mocker.patch(
            "hsfs.constructor.query.Query.filter",
            return_value=query.Query.from_response_json(
                backend_fixtures["query"]["get"]["response"]
            ),
        )
        as_of_mock = mocker.patch(
            "hsfs.constructor.query.Query.as_of",
            return_value=query.Query.from_response_json(
                backend_fixtures["query"]["get"]["response"]
            ),
        )
        read_mock = mocker.patch("hsfs.constructor.query.Query.read")

        config_engine = mwce.MonitoringWindowConfigEngine()
        start_time = datetime.now() - timedelta(days=1)
        end_time = datetime.now()

        # Act
        _ = config_engine._fetch_feature_view_data(
            entity=unit_test_fv,
            feature_names=[DEFAULT_FEATURE_NAME],
            start_time=start_time,
            end_time=end_time,
            event_time_feature=Feature(DEFAULT_FEATURE_NAME, type="timestamp"),
        )

        # Assert
        filter_mock.assert_called_once()
        applied = filter_mock.call_args_list[0].args[0]
        assert isinstance(applied, filter_module.Logic)
        assert applied._left_f._condition == filter_module.Filter.GE
        assert applied._right_f._condition == filter_module.Filter.LT
        as_of_mock.assert_not_called()
        assert read_mock.call_count == 1

    def test_fetch_feature_view_data_leaves_no_window_filter_behind(
        self, mocker, backend_fixtures
    ):
        # The feature view keeps one Query instance and Query.filter appends to it
        # in place, so the detection window's filter must not reach the reference
        # window's read: each read sees the feature view's own filter plus its window.
        mocker.patch(ENGINE_GET_TYPE, return_value="spark")
        mocker.patch("hsfs.engine._get_instance")
        mocker.patch(CLIENT_GET_INSTANCE)
        unit_test_fv = feature_view.FeatureView.from_response_json(
            backend_fixtures["feature_view"]["get"]["response"]
        )
        mocker.patch("hsfs.core.vector_server.VectorServer")
        original_filter = unit_test_fv.query._filter
        assert original_filter is not None
        seen_filters = []
        mocker.patch(
            "hsfs.constructor.query.Query.read",
            autospec=True,
            side_effect=lambda self, *args, **kwargs: seen_filters.append(self._filter),
        )
        config_engine = mwce.MonitoringWindowConfigEngine()
        event_time_feature = Feature(DEFAULT_FEATURE_NAME, type="timestamp")
        windows = [(1_000, 2_000), (500, 1_000)]

        # Act
        for start_time, end_time in windows:
            config_engine._fetch_feature_view_data(
                entity=unit_test_fv,
                feature_names=None,
                start_time=start_time,
                end_time=end_time,
                event_time_feature=event_time_feature,
            )

        # Assert
        assert unit_test_fv.query._filter is original_filter
        assert len(seen_filters) == 2
        for seen, (start_time, end_time) in zip(seen_filters, windows, strict=True):
            expected = util._build_time_filter(event_time_feature, start_time, end_time)
            assert seen._left_l is original_filter
            assert seen._right_l._left_f._value == expected._left_f._value
            assert seen._right_l._right_f._value == expected._right_f._value

    def test_fetch_entity_data_in_monitoring_window(self, backend_fixtures, mocker):
        # Arrange
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hopsworks_common.client._get_instance")

        fetch_feature_group_data_mocker = mocker.patch(
            "hsfs.core.monitoring_window_config_engine.MonitoringWindowConfigEngine._fetch_feature_group_data",
        )
        fetch_feature_view_data_mocker = mocker.patch(
            "hsfs.core.monitoring_window_config_engine.MonitoringWindowConfigEngine._fetch_feature_view_data",
        )
        unit_test_fg = feature_group.FeatureGroup.from_response_json(
            backend_fixtures["feature_group"]["get"]["response"]
        )
        unit_test_fv = feature_view.FeatureView.from_response_json(
            backend_fixtures["feature_view"]["get"]["response"],
        )

        config_engine_fg = mwce.MonitoringWindowConfigEngine()
        config_engine_fv = mwce.MonitoringWindowConfigEngine()

        # Act
        config_engine_fg._fetch_entity_data_in_monitoring_window(
            entity=unit_test_fg,
            feature_names=None,
            start_time=None,
            end_time=None,
            row_percentage=0.5,
        )
        config_engine_fv._fetch_entity_data_in_monitoring_window(
            entity=unit_test_fv,
            feature_names=None,
            start_time=None,
            end_time=None,
            row_percentage=0.25,
        )

        # Assert
        fetch_feature_group_data_mocker.assert_has_calls(
            [
                call(
                    entity=unit_test_fg,
                    feature_names=None,
                    start_time=None,
                    end_time=None,
                    model_filter=None,
                    event_time_feature=None,
                ),
                call().sample(fraction=0.5),
            ]
        )
        fetch_feature_view_data_mocker.assert_has_calls(
            [
                call(
                    entity=unit_test_fv,
                    feature_names=None,
                    start_time=None,
                    end_time=None,
                    model_filter=None,
                    event_time_feature=None,
                ),
                call().sample(fraction=0.25),
            ]
        )

    def test_run_single_window_monitoring_cache_lookup_uses_event_time_bounds(
        self, mocker
    ):
        """With event_time_feature set, the cache lookup uses event time.

        The cached-statistics lookup sends event-time bounds and the feature name
        instead of commit-time bounds.
        """
        fg = _make_hudi_fg("DELTA")
        window_config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1d",
            row_percentage=1.0,
        )
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        found_fds = [FeatureDescriptiveStatistics(feature_name="amount", count=10)]
        found_stats = MagicMock()
        found_stats.feature_descriptive_statistics = found_fds
        stats_engine_mock._get_by_time_window.return_value = found_stats
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=window_config,
            feature_names=["amount"],
            event_time_feature=Feature("event_ts", type="timestamp"),
        )

        assert result == found_fds
        stats_engine_mock._get_by_time_window.assert_called_once()
        call_kwargs = stats_engine_mock._get_by_time_window.call_args.kwargs
        assert call_kwargs["event_time"] == "event_ts"
        assert "start_event_time" in call_kwargs
        assert "end_event_time" in call_kwargs
        assert "start_commit_time" not in call_kwargs
        assert "end_commit_time" not in call_kwargs

    def test_run_single_window_monitoring_returns_only_monitored_features(self, mocker):
        """A statistics row shared with another configuration is trimmed.

        Registering on a window that already has a row appends to it and the
        backend answers with the whole row, so features monitored by another
        configuration must not leak into this one's statistics.
        """
        fg = _make_hudi_fg("DELTA")
        window_config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1d",
            row_percentage=1.0,
        )
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        mocker.patch.object(engine, "_fetch_entity_data_in_monitoring_window")
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_by_time_window.return_value = None
        shared_row = MagicMock()
        shared_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="age", count=10),
            FeatureDescriptiveStatistics(feature_name="amount", count=10),
            FeatureDescriptiveStatistics(feature_name="days", count=10),
        ]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            shared_row
        )
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=window_config,
            feature_names=["amount"],
            model_filter=("fraud_model", 1),
            event_time_feature=Feature("log_time", type="timestamp"),
        )

        assert [fds.feature_name for fds in result] == ["amount"]

    def test_run_single_window_monitoring_computes_features_missing_from_reused_row(
        self, mocker
    ):
        """A row registered by another configuration on the same window is completed.

        The lookup returns the row as soon as it holds one requested feature, so the
        features it lacks are profiled and appended instead of failing the run.
        """
        fg = _make_hudi_fg("DELTA")
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        fetch_mock = mocker.patch.object(
            engine, "_fetch_entity_data_in_monitoring_window"
        )
        stats_engine_mock = MagicMock()
        reused_row = MagicMock()
        reused_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="amount", count=10)
        ]
        stats_engine_mock._get_by_time_window.return_value = reused_row
        completed_row = MagicMock()
        completed_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="amount", count=10),
            FeatureDescriptiveStatistics(feature_name="age", count=10),
        ]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            completed_row
        )
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["amount", "age"],
        )

        assert [fds.feature_name for fds in result] == ["amount", "age"]
        assert fetch_mock.call_args.kwargs["feature_names"] == ["age"]
        compute_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert compute_kwargs["feature_name"] == ["age"]

    def test_run_single_window_monitoring_keeps_reused_features_on_empty_window(
        self, mocker
    ):
        """An empty window returns only the profiled features, so the reused ones are kept."""
        fg = _make_hudi_fg("DELTA")
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        mocker.patch.object(engine, "_fetch_entity_data_in_monitoring_window")
        stats_engine_mock = MagicMock()
        reused_row = MagicMock()
        reused_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="amount", count=10)
        ]
        stats_engine_mock._get_by_time_window.return_value = reused_row
        empty_row = MagicMock()
        empty_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="age", count=0)
        ]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            empty_row
        )
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["amount", "age"],
        )

        assert [(fds.feature_name, fds.count) for fds in result] == [
            ("amount", 10),
            ("age", 0),
        ]

    def test_run_single_window_monitoring_reuses_complete_row_without_profiling(
        self, mocker
    ):
        fg = _make_hudi_fg("DELTA")
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        fetch_mock = mocker.patch.object(
            engine, "_fetch_entity_data_in_monitoring_window"
        )
        stats_engine_mock = MagicMock()
        reused_row = MagicMock()
        reused_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="age", count=10),
            FeatureDescriptiveStatistics(feature_name="amount", count=10),
        ]
        stats_engine_mock._get_by_time_window.return_value = reused_row
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["amount"],
        )

        assert [fds.feature_name for fds in result] == ["amount"]
        fetch_mock.assert_not_called()
        stats_engine_mock._compute_and_save_monitoring_statistics.assert_not_called()

    def test_a_descriptive_lookup_without_feature_statistics_reads_them_with_their_content(
        self, mocker
    ):
        """A backend older than the descriptive read returns a row's feature statistics only with their content."""
        fg = _make_hudi_fg("DELTA")
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        fetch_mock = mocker.patch.object(
            engine, "_fetch_entity_data_in_monitoring_window"
        )
        stats_engine_mock = MagicMock()
        row_without_features = MagicMock()
        row_without_features.feature_descriptive_statistics = None
        row_with_features = MagicMock()
        row_with_features.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="amount", count=10),
        ]
        stats_engine_mock._get_by_time_window.side_effect = [
            row_without_features,
            row_with_features,
        ]
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["amount"],
        )

        assert [fds.feature_name for fds in result] == ["amount"]
        lookups = [
            call.kwargs["with_content"]
            for call in stats_engine_mock._get_by_time_window.call_args_list
        ]
        assert lookups == ["descriptive", "content"]
        fetch_mock.assert_not_called()
        stats_engine_mock._compute_and_save_monitoring_statistics.assert_not_called()

    def test_run_single_window_monitoring_skips_features_the_profiler_cannot_profile(
        self, mocker
    ):
        """Timestamp, date, binary and complex features never get statistics."""
        fg = _make_hudi_fg("DELTA")
        fg.columns = [
            Feature("amount", type="double"),
            Feature("log_time", type="timestamp"),
            Feature("day", type="date"),
            Feature("tags", type="array<string>"),
        ]
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        reused_row = MagicMock()
        reused_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="amount", count=10)
        ]
        stats_engine_mock._get_by_time_window.return_value = reused_row
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["amount", "log_time", "day", "tags"],
        )

        assert [fds.feature_name for fds in result] == ["amount"]
        lookup_kwargs = stats_engine_mock._get_by_time_window.call_args.kwargs
        assert lookup_kwargs["feature_names"] == ["amount"]
        stats_engine_mock._compute_and_save_monitoring_statistics.assert_not_called()

    def test_run_single_window_monitoring_no_feature_names_profiles_all_features(
        self, mocker
    ):
        """The built-in ingestion configuration lists no features, which means all of them."""
        fg = _make_hudi_fg("DELTA")
        fg.columns = [
            Feature("amount", type="double"),
            Feature("log_time", type="timestamp"),
        ]
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        mocker.patch.object(engine, "_fetch_entity_data_in_monitoring_window")
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_by_time_window.return_value = None
        computed_row = MagicMock()
        computed_row.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="amount", count=10)
        ]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            computed_row
        )
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=[],
        )

        assert [fds.feature_name for fds in result] == ["amount"]
        stats_engine_mock._compute_and_save_monitoring_statistics.assert_called_once()

    def test_run_single_window_monitoring_only_unprofilable_features_returns_empty(
        self, mocker
    ):
        fg = _make_hudi_fg("DELTA")
        fg.columns = [Feature("log_time", type="timestamp")]
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["log_time"],
        )

        assert result == []
        stats_engine_mock._get_by_time_window.assert_not_called()

    def test_profilable_feature_names_keeps_features_missing_from_the_schema(self):
        """A feature the entity no longer has is kept, so the run reports it."""
        fv = _make_fv_entity()
        fv.features = [
            MagicMock(type="bigint"),
            MagicMock(type="timestamp"),
        ]
        fv.features[0].name = "card_limit"
        fv.features[1].name = "card_issued_at"

        result = mwce.MonitoringWindowConfigEngine._profilable_feature_names(
            fv, ["card_issued_at", "card_limit", "dropped"]
        )

        assert result == ["card_limit", "dropped"]

    def test_select_feature_descriptive_statistics_missing_feature_raises(self):
        with pytest.raises(FeatureStoreException, match="missing.*amount"):
            mwce.MonitoringWindowConfigEngine._select_feature_descriptive_statistics(
                [FeatureDescriptiveStatistics(feature_name="age", count=10)],
                ["amount"],
            )

    @pytest.mark.parametrize(
        "window_type, expect_bounds",
        [
            (mwc.WindowConfigType.ALL_TIME, False),
            (mwc.WindowConfigType.ROLLING_TIME, True),
        ],
    )
    def test_run_single_window_monitoring_all_time_event_window_has_no_time_filter(
        self, mocker, window_type, expect_bounds
    ):
        """An ALL_TIME window on an event-time basis reads the latest snapshot.

        No time filter is applied to the read, while the registered statistics still
        carry the window's event-time end bound. A ROLLING_TIME window keeps its bounds.
        """
        fg = _make_hudi_fg("DELTA")
        window_config = mwc.MonitoringWindowConfig(
            window_config_type=window_type,
            time_offset="1d" if expect_bounds else None,
            row_percentage=1.0,
        )
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_by_time_window.return_value = None
        saved = MagicMock()
        saved.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="amount", count=10)
        ]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = saved
        engine._statistics_engine = stats_engine_mock
        fetch_mock = mocker.patch.object(
            engine, "_fetch_entity_data_in_monitoring_window", return_value=MagicMock()
        )

        engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=window_config,
            feature_names=["amount"],
            event_time_feature=Feature("event_ts", type="timestamp"),
        )

        fetch_kwargs = fetch_mock.call_args.kwargs
        assert fetch_kwargs["event_time_feature"].name == "event_ts"
        if expect_bounds:
            assert fetch_kwargs["start_time"] is not None
            assert fetch_kwargs["end_time"] is not None
        else:
            assert fetch_kwargs["start_time"] is None
            assert fetch_kwargs["end_time"] is None
        save_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert save_kwargs["event_time"] == "event_ts"
        assert save_kwargs["window_end_event_time"] is not None
        assert save_kwargs["window_start_commit_time"] is None
        assert save_kwargs["window_end_commit_time"] is None

    def test_run_single_window_monitoring_cache_lookup_uses_commit_bounds_without_event_time(
        self, mocker
    ):
        """Without event_time_feature, the cache lookup keeps using commit time.

        The cached-statistics lookup keeps sending commit-time bounds, matching
        the behaviour from before event-time windows.
        """
        fg = _make_hudi_fg("DELTA")
        window_config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1d",
            row_percentage=1.0,
        )
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        found_fds = [FeatureDescriptiveStatistics(feature_name="amount", count=10)]
        found_stats = MagicMock()
        found_stats.feature_descriptive_statistics = found_fds
        stats_engine_mock._get_by_time_window.return_value = found_stats
        engine._statistics_engine = stats_engine_mock

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=window_config,
            feature_names=["amount"],
        )

        assert result == found_fds
        stats_engine_mock._get_by_time_window.assert_called_once()
        call_kwargs = stats_engine_mock._get_by_time_window.call_args.kwargs
        assert "start_commit_time" in call_kwargs
        assert "end_commit_time" in call_kwargs
        assert "event_time" not in call_kwargs
        assert "start_event_time" not in call_kwargs


# ---------------------------------------------------------------------------
# anchor_end_ms tests — commit-anchored window start/end
# ---------------------------------------------------------------------------


class TestGetWindowStartEndTimesAnchor:
    """Tests for anchor_end_ms behaviour in get_window_start_end_times."""

    def test_rolling_time_anchor_pins_both_start_and_end(self):
        """ROLLING_TIME with anchor_end_ms produces [anchor-offset, anchor], not now-based times.

        This is the core regression guard: if the time_offset is shorter than the
        elapsed time since the anchor commit, a now()-anchored start would lie AFTER
        the anchor end, producing an empty/inverted window.
        The scenario: anchor commit was 2 hours ago; time_offset is 1 h (the minimum
        valid granularity — the parser only accepts w/d/h units).
        Before the fix: start = now() - 1 h ≈ 1 h ago > anchor (2 h ago) → inverted.
        After the fix:  start = anchor - 1 h → start < anchor = end → valid window.
        """
        engine = mwce.MonitoringWindowConfigEngine()

        # Anchor commit happened 2 hours ago; 1h offset is shorter than that lag.
        anchor_dt = datetime.now() - timedelta(hours=2)
        anchor_ms = util._convert_event_time_to_timestamp(anchor_dt)

        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1h",
        )
        offset_ms = timedelta(hours=1).total_seconds() * 1000

        start_time, end_time = engine._get_window_start_end_times(
            config, anchor_end_ms=anchor_ms
        )

        # No inversion: start must be strictly before end.
        assert start_time < end_time, (
            f"Window is inverted: start={start_time} >= end={end_time}"
        )
        # End must equal the anchor exactly (ms are passed through without a datetime round-trip).
        assert end_time == anchor_ms, (
            f"end_time {end_time} does not match anchor_ms {anchor_ms}"
        )
        # Start must equal anchor − offset exactly.
        assert start_time == anchor_ms - offset_ms, (
            f"start_time {start_time} != anchor_ms - offset {anchor_ms - offset_ms}"
        )

    def test_all_time_with_anchor_still_returns_none_start(self):
        """ALL_TIME always has start_time=None even when anchor_end_ms is set."""
        engine = mwce.MonitoringWindowConfigEngine()
        anchor_ms = util._convert_event_time_to_timestamp(
            datetime.now() - timedelta(hours=3)
        )
        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ALL_TIME,
        )

        start_time, end_time = engine._get_window_start_end_times(
            config, anchor_end_ms=anchor_ms
        )

        assert start_time is None
        assert end_time == anchor_ms

    def test_rolling_time_no_anchor_still_uses_now(self):
        """Without anchor_end_ms, existing now()-anchored behaviour is unchanged."""
        engine = mwce.MonitoringWindowConfigEngine()
        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1h",
        )
        offset_ms = timedelta(hours=1).total_seconds() * 1000

        before_ms = util._convert_event_time_to_timestamp(datetime.now())
        start_time, end_time = engine._get_window_start_end_times(config)
        after_ms = util._convert_event_time_to_timestamp(datetime.now())

        assert before_ms <= end_time <= after_ms
        # start ≈ end − offset (within 2 s of scheduling noise).
        assert abs(start_time - (end_time - offset_ms)) <= 2_000

    def test_run_single_window_monitoring_passes_anchor_to_get_times(self, mocker):
        """_run_single_window_monitoring with end_commit_time_override delegates anchor correctly.

        The override must be forwarded to get_window_start_end_times as anchor_end_ms
        so the start time is also anchored to the commit rather than now().
        """
        engine = mwce.MonitoringWindowConfigEngine()
        anchor_ms = util._convert_event_time_to_timestamp(
            datetime.now() - timedelta(hours=2)
        )
        config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ROLLING_TIME,
            time_offset="1h",
            row_percentage=1.0,
        )
        fg = MagicMock(spec=feature_group.FeatureGroup)
        fg._feature_store_id = 1
        fg.ENTITY_TYPE = "featuregroups"
        fg.time_travel_format = "DELTA"

        get_times_spy = mocker.patch.object(
            engine,
            "_get_window_start_end_times",
            wraps=engine._get_window_start_end_times,
        )
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        engine._statistics_engine = stats_engine_mock
        stats_engine_mock._get_by_time_window.return_value = None
        mock_fds = FeatureDescriptiveStatistics(
            feature_name="amount", feature_type="Fractional"
        )
        computed_stats = MagicMock()
        computed_stats.feature_descriptive_statistics = [mock_fds]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            computed_stats
        )
        mocker.patch.object(
            engine,
            "_fetch_entity_data_in_monitoring_window",
            return_value=MagicMock(),
        )

        engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=config,
            feature_names=["amount"],
            end_commit_time_override=anchor_ms,
            model_filter=("iris", 1),
        )

        get_times_spy.assert_called_once_with(
            monitoring_window_config=config,
            anchor_end_ms=anchor_ms,
        )


# ---------------------------------------------------------------------------
# KLL-merge dispatch tests
# ---------------------------------------------------------------------------


def _make_hudi_fg(time_travel_format: str | None = "HUDI"):
    """Create a minimal FeatureGroup mock with the given time travel format."""
    fg = MagicMock(spec=feature_group.FeatureGroup)
    fg._time_travel_format = time_travel_format
    fg.time_travel_format = time_travel_format
    fg._feature_store_id = 1
    fg.ENTITY_TYPE = "featuregroups"
    return fg


def _make_rolling_window_config():
    return mwc.MonitoringWindowConfig(
        window_config_type=mwc.WindowConfigType.ROLLING_TIME,
        time_offset="7d",
        row_percentage=1.0,
    )


def _make_fv_entity():
    fv = MagicMock(spec=feature_view.FeatureView)
    fv._feature_store_id = 1
    fv.ENTITY_TYPE = "featureview"
    return fv


class TestMergeDispatch:
    """Tests for _should_use_merge_path and the full dispatch in _run_single_window_monitoring."""

    def test_rolling_hudi_fg_with_pdf_flags_uses_merge_path(self, mocker):
        """Rolling-time + HUDI FG + kll=True profile_flags triggers merge path."""
        fg = _make_hudi_fg("HUDI")
        window_config = _make_rolling_window_config()
        pdf_profile_flags = {
            "histograms": True,
            "kll": True,
            "histogram_bins": 20,
            "for_distribution_comparison": True,
        }

        synthetic_fds = FeatureDescriptiveStatistics(
            feature_name="amount",
            feature_type="Fractional",
            percentiles=[float(i) for i in range(1, 100)],
        )

        engine = mwce.MonitoringWindowConfigEngine()

        # Statistics don't exist yet — triggers the merge/re-profile path.
        mocker.patch.object(
            engine,
            "_init_statistics_engine",
        )
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_by_time_window.return_value = None
        engine._statistics_engine = stats_engine_mock

        resolve_mock = mocker.patch.object(
            engine,
            "_resolve_rolling_reference_via_merge",
            return_value=[synthetic_fds],
        )

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=window_config,
            feature_names=["amount"],
            profile_flags=pdf_profile_flags,
        )

        assert resolve_mock.called
        assert result == [synthetic_fds]
        # compute_and_save must NOT have been called when merge succeeds.
        stats_engine_mock._compute_and_save_monitoring_statistics.assert_not_called()

    def test_event_time_feature_set_skips_merge_path_even_when_eligible(self, mocker):
        """An event_time_feature skips the merge path even when eligible.

        A rolling HUDI FG with PDF profile_flags is otherwise merge-eligible, but the
        merge path enumerates per-commit statistics and has no notion of an event-time
        slice.
        """
        fg = _make_hudi_fg("HUDI")
        window_config = _make_rolling_window_config()
        pdf_profile_flags = {
            "histograms": True,
            "kll": True,
            "histogram_bins": 20,
            "for_distribution_comparison": True,
        }

        engine = mwce.MonitoringWindowConfigEngine()

        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_by_time_window.return_value = None
        engine._statistics_engine = stats_engine_mock

        resolve_mock = mocker.patch.object(
            engine, "_resolve_rolling_reference_via_merge"
        )
        mocker.patch.object(
            engine,
            "_fetch_entity_data_in_monitoring_window",
            return_value=MagicMock(),
        )
        computed_fds = [
            FeatureDescriptiveStatistics(
                feature_name="amount", feature_type="Fractional"
            )
        ]
        computed_stats = MagicMock()
        computed_stats.feature_descriptive_statistics = computed_fds
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            computed_stats
        )

        result = engine._run_single_window_monitoring(
            entity=fg,
            monitoring_window_config=window_config,
            feature_names=["amount"],
            profile_flags=pdf_profile_flags,
            event_time_feature=Feature("amount", type="timestamp"),
        )

        resolve_mock.assert_not_called()
        assert result == computed_fds

    def test_rolling_iceberg_fg_with_pdf_flags_uses_merge_path(self):
        """Rolling-time + ICEBERG FG + kll=True profile_flags triggers merge path.

        ICEBERG is a commit/time-travel format like HUDI/DELTA, so it is eligible
        for the per-commit KLL-merge reference path.
        """
        fg = _make_hudi_fg("ICEBERG")
        window_config = _make_rolling_window_config()
        pdf_profile_flags = {
            "histograms": True,
            "kll": True,
            "histogram_bins": 20,
            "for_distribution_comparison": True,
        }

        engine = mwce.MonitoringWindowConfigEngine()
        result = engine._should_use_merge_path(fg, window_config, pdf_profile_flags)

        assert result

    def test_none_format_fg_never_reaches_merge_path(self):
        """NONE time-travel format FG must not trigger merge path."""
        fg = _make_hudi_fg(time_travel_format=None)
        window_config = _make_rolling_window_config()
        pdf_profile_flags = {
            "histograms": True,
            "kll": True,
            "histogram_bins": 20,
            "for_distribution_comparison": True,
        }

        engine = mwce.MonitoringWindowConfigEngine()
        result = engine._should_use_merge_path(fg, window_config, pdf_profile_flags)

        assert not result

    def test_detection_window_never_uses_merge_path(self):
        """ALL_TIME window (detection window typical type) never triggers merge path."""
        fg = _make_hudi_fg("HUDI")
        all_time_config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ALL_TIME,
            row_percentage=1.0,
        )
        pdf_profile_flags = {
            "histograms": True,
            "kll": True,
            "histogram_bins": 20,
            "for_distribution_comparison": True,
        }

        engine = mwce.MonitoringWindowConfigEngine()
        result = engine._should_use_merge_path(fg, all_time_config, pdf_profile_flags)

        assert not result

    def test_feature_view_entity_never_uses_merge_path(self):
        """FeatureView entities always bypass the merge path (scoped to FG-only)."""
        fv = _make_fv_entity()
        window_config = _make_rolling_window_config()
        pdf_profile_flags = {
            "histograms": True,
            "kll": True,
            "histogram_bins": 20,
            "for_distribution_comparison": True,
        }

        engine = mwce.MonitoringWindowConfigEngine()
        result = engine._should_use_merge_path(fv, window_config, pdf_profile_flags)

        assert not result

    def test_no_kll_profile_flags_never_uses_merge_path(self):
        """Scalar-only monitoring (no kll flag) never triggers merge path."""
        fg = _make_hudi_fg("HUDI")
        window_config = _make_rolling_window_config()
        scalar_profile_flags = None  # scalar monitoring passes None

        engine = mwce.MonitoringWindowConfigEngine()
        result = engine._should_use_merge_path(fg, window_config, scalar_profile_flags)

        assert not result

    def test_kll_without_distribution_comparison_flag_never_uses_merge_path(self):
        """KLL profile flags without for_distribution_comparison must not trigger merge path.

        kll=True alone is insufficient — PDF dispatcher must also set
        for_distribution_comparison=True so that unrelated kll profile runs
        (e.g. training-dataset statistics) cannot accidentally take the merge path.
        """
        fg = _make_hudi_fg("HUDI")
        window_config = _make_rolling_window_config()
        kll_only_flags = {
            "histograms": True,
            "kll": True,
            "histogram_bins": 20,
            # for_distribution_comparison deliberately absent
        }

        engine = mwce.MonitoringWindowConfigEngine()
        result = engine._should_use_merge_path(fg, window_config, kll_only_flags)

        assert not result

    def test_per_feature_fallback_returns_none_for_whole_window(self, mocker):
        """Per-feature fallback should trigger whole-window fallback if any feature fails to merge.

        Resolve_rolling_reference_via_merge body: if merge succeeds for feature A but
        fails for feature B, the whole window must fall back to re-profile (return None)
        rather than returning partial merged results. Tests the per-feature fallback rule
        at monitoring_window_config_engine.py:~555.
        """
        fg = _make_hudi_fg("HUDI")
        feature_names = ["feat_a", "feat_b"]

        # Two stats rows in the window, each carrying one FDS per feature.
        fds_a_row1 = FeatureDescriptiveStatistics(
            feature_name="feat_a", feature_type="Fractional", count=100
        )
        fds_b_row1 = FeatureDescriptiveStatistics(
            feature_name="feat_b", feature_type="Fractional", count=100
        )
        fds_a_row2 = FeatureDescriptiveStatistics(
            feature_name="feat_a", feature_type="Fractional", count=100
        )
        fds_b_row2 = FeatureDescriptiveStatistics(
            feature_name="feat_b", feature_type="Fractional", count=100
        )
        stats_row_1 = MagicMock()
        stats_row_1.feature_descriptive_statistics = [fds_a_row1, fds_b_row1]
        stats_row_2 = MagicMock()
        stats_row_2.feature_descriptive_statistics = [fds_a_row2, fds_b_row2]

        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_all_in_time_window.return_value = [
            stats_row_1,
            stats_row_2,
        ]
        engine._statistics_engine = stats_engine_mock

        # feat_a merges successfully; feat_b falls back (returns None from merger).
        synthetic_a = FeatureDescriptiveStatistics(
            feature_name="feat_a",
            feature_type="Fractional",
            percentiles=[float(i) for i in range(1, 100)],
        )

        def fake_resolve_merged(fds_list, histogram_bins):
            # First call (feat_a): succeed. Second call (feat_b): fall back.
            if fds_list and fds_list[0].feature_name == "feat_a":
                return synthetic_a
            return None

        mocker.patch(
            "hsfs.core.distribution_engine.DistributionEngine._resolve_merged_reference",
            side_effect=fake_resolve_merged,
        )

        result = engine._resolve_rolling_reference_via_merge(
            entity=fg,
            feature_names=feature_names,
            start_time=1000,
            end_time=2000,
            histogram_bins=20,
        )

        assert result is None, (
            "partial merge (feat_a ok, feat_b fails) must trigger whole-window fallback"
        )

    def test_merge_succeeds_when_all_features_merge(self, mocker):
        """Sanity test: when every feature merges successfully, _resolve_rolling_reference_via_merge returns the full list of synthetic FDS."""
        fg = _make_hudi_fg("HUDI")
        feature_names = ["feat_a", "feat_b"]

        fds_a = FeatureDescriptiveStatistics(
            feature_name="feat_a", feature_type="Fractional", count=100
        )
        fds_b = FeatureDescriptiveStatistics(
            feature_name="feat_b", feature_type="Fractional", count=100
        )
        stats_row = MagicMock()
        stats_row.feature_descriptive_statistics = [fds_a, fds_b]

        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_all_in_time_window.return_value = [stats_row]
        engine._statistics_engine = stats_engine_mock

        synthetic_a = FeatureDescriptiveStatistics(
            feature_name="feat_a",
            feature_type="Fractional",
            percentiles=[1.0] * 99,
        )
        synthetic_b = FeatureDescriptiveStatistics(
            feature_name="feat_b",
            feature_type="Fractional",
            percentiles=[2.0] * 99,
        )

        def fake_resolve_merged(fds_list, histogram_bins):
            return synthetic_a if fds_list[0].feature_name == "feat_a" else synthetic_b

        mocker.patch(
            "hsfs.core.distribution_engine.DistributionEngine._resolve_merged_reference",
            side_effect=fake_resolve_merged,
        )

        result = engine._resolve_rolling_reference_via_merge(
            entity=fg,
            feature_names=feature_names,
            start_time=1000,
            end_time=2000,
            histogram_bins=20,
        )

        assert result == [synthetic_a, synthetic_b]

    def test_merge_falls_back_when_commit_cap_reached(self, mocker):
        """When the fetched stats-row count hits _MAX_COMMITS_FOR_MERGE, the merge sample would be truncated. Must return None (fall back to re-profile)."""
        fg = _make_hudi_fg("HUDI")

        # Fabricate exactly _MAX_COMMITS_FOR_MERGE rows — hits the cap.
        stats_rows = []
        for _ in range(mwce._MAX_COMMITS_FOR_MERGE):
            fds = FeatureDescriptiveStatistics(
                feature_name="feat_a", feature_type="Fractional", count=100
            )
            row = MagicMock()
            row.feature_descriptive_statistics = [fds]
            stats_rows.append(row)

        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_all_in_time_window.return_value = stats_rows
        engine._statistics_engine = stats_engine_mock

        # If the fallback fires early, _resolve_merged_reference should NOT be called.
        resolve_mock = mocker.patch(
            "hsfs.core.distribution_engine.DistributionEngine._resolve_merged_reference",
        )

        result = engine._resolve_rolling_reference_via_merge(
            entity=fg,
            feature_names=["feat_a"],
            start_time=1000,
            end_time=2000,
            histogram_bins=20,
        )

        assert result is None
        assert not resolve_mock.called, (
            "cap reached — must fall back before even invoking the merger"
        )


# ---------------------------------------------------------------------------
# Entities without a commit history (external feature groups, no time travel)
# ---------------------------------------------------------------------------


def _make_external_fg(backend_fixtures):
    fg = feature_group.ExternalFeatureGroup.from_response_json(
        backend_fixtures["external_feature_group"]["get"]["response"]
    )
    fg._feature_store_id = 1
    return fg


class TestEntitiesWithoutCommitHistory:
    """Windows on entities without a commit history read the latest snapshot.

    The built-in ingestion_stats config runs on external feature groups from a
    manual trigger only, so the window engine must read their latest snapshot and
    register statistics without commit bounds.
    """

    def test_reads_by_commit_time(self, backend_fixtures):
        assert mwce.MonitoringWindowConfigEngine._reads_by_commit_time(
            _make_fv_entity()
        )
        assert mwce.MonitoringWindowConfigEngine._reads_by_commit_time(
            _make_hudi_fg("HUDI")
        )
        assert mwce.MonitoringWindowConfigEngine._reads_by_commit_time(
            _make_hudi_fg("DELTA")
        )
        assert mwce.MonitoringWindowConfigEngine._reads_by_commit_time(
            _make_hudi_fg("ICEBERG")
        )
        assert not mwce.MonitoringWindowConfigEngine._reads_by_commit_time(
            _make_hudi_fg(None)
        )
        assert not mwce.MonitoringWindowConfigEngine._reads_by_commit_time(
            _make_external_fg(backend_fixtures)
        )

    def test_external_fg_dispatches_to_feature_group_fetch(
        self, backend_fixtures, mocker
    ):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hopsworks_common.client._get_instance")
        fetch_fg = mocker.patch(
            "hsfs.core.monitoring_window_config_engine.MonitoringWindowConfigEngine._fetch_feature_group_data",
        )
        fetch_fv = mocker.patch(
            "hsfs.core.monitoring_window_config_engine.MonitoringWindowConfigEngine._fetch_feature_view_data",
        )
        external_fg = _make_external_fg(backend_fixtures)

        mwce.MonitoringWindowConfigEngine()._fetch_entity_data_in_monitoring_window(
            entity=external_fg,
            feature_names=["intt"],
            start_time=None,
            end_time=123,
            row_percentage=1.0,
        )

        fetch_fg.assert_called_once_with(
            entity=external_fg,
            feature_names=["intt"],
            start_time=None,
            end_time=123,
            model_filter=None,
            event_time_feature=None,
        )
        fetch_fv.assert_not_called()

    @pytest.mark.parametrize("entity_kind", ["external", "no_time_travel"])
    def test_fetch_feature_group_data_reads_snapshot_without_as_of(
        self, backend_fixtures, mocker, entity_kind
    ):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        if entity_kind == "external":
            entity = _make_external_fg(backend_fixtures)
        else:
            entity = _make_hudi_fg(None)
        selected = MagicMock()
        entity.select = MagicMock(return_value=selected)
        end_time = int(datetime.now().timestamp() * 1000)

        mwce.MonitoringWindowConfigEngine()._fetch_feature_group_data(
            entity=entity,
            feature_names=["intt"],
            start_time=None,
            end_time=end_time,
        )

        entity.select.assert_called_once_with(features=["intt"])
        selected.read.assert_called_once_with()
        selected.as_of.assert_not_called()

    def test_run_single_window_monitoring_skips_lookup_and_commit_bounds(
        self, backend_fixtures, mocker
    ):
        external_fg = _make_external_fg(backend_fixtures)
        window_config = mwc.MonitoringWindowConfig(
            window_config_type=mwc.WindowConfigType.ALL_TIME,
            row_percentage=1.0,
        )
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        registered = MagicMock()
        registered.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="intt", count=4)
        ]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            registered
        )
        engine._statistics_engine = stats_engine_mock
        fetch_mock = mocker.patch.object(
            engine, "_fetch_entity_data_in_monitoring_window"
        )

        result = engine._run_single_window_monitoring(
            entity=external_fg,
            monitoring_window_config=window_config,
            feature_names=["intt"],
        )

        assert result == registered.feature_descriptive_statistics
        stats_engine_mock._get_by_time_window.assert_not_called()
        fetch_mock.assert_called_once()
        assert fetch_mock.call_args.kwargs["end_time"] is not None
        save_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert save_kwargs["window_start_commit_time"] is None
        assert save_kwargs["window_end_commit_time"] is None
        assert save_kwargs["window_end_event_time"] is None
        assert save_kwargs["event_time"] is None

    def test_should_use_merge_path_false_for_external_fg(self, backend_fixtures):
        engine = mwce.MonitoringWindowConfigEngine()
        flags = {"kll": True, "for_distribution_comparison": True}

        assert not engine._should_use_merge_path(
            _make_external_fg(backend_fixtures), _make_rolling_window_config(), flags
        )


class TestIncrementalStatisticsHook:
    def _engine_with_mocked_statistics(self, mocker):
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        stats_engine_mock = MagicMock()
        registered = MagicMock()
        registered.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="intt", count=4)
        ]
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            registered
        )
        stats_engine_mock._get_by_time_window.return_value = None
        engine._statistics_engine = stats_engine_mock
        mocker.patch.object(engine, "_fetch_entity_data_in_monitoring_window")
        return engine, stats_engine_mock, registered

    def test_a_merged_snapshot_replaces_the_full_profile(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        engine, stats_engine_mock, _ = self._engine_with_mocked_statistics(mocker)
        merged = MagicMock()
        merged.feature_descriptive_statistics = [
            FeatureDescriptiveStatistics(feature_name="intt", count=40)
        ]
        incremental = MagicMock()
        incremental._applies.return_value = True
        incremental._compute.return_value = merged
        mocker.patch.object(
            engine, "_incremental_statistics_engine", return_value=incremental
        )

        result = engine._run_single_window_monitoring(
            entity=_make_hudi_fg(None),
            monitoring_window_config=mwc.MonitoringWindowConfig(
                window_config_type=mwc.WindowConfigType.ALL_TIME, row_percentage=1.0
            ),
            feature_names=["intt"],
            end_commit_time_override=1000,
        )

        assert result == merged.feature_descriptive_statistics
        stats_engine_mock._compute_and_save_monitoring_statistics.assert_not_called()
        assert incremental._compute.call_args.args[2] == 1000

    def test_the_full_profile_carries_the_mergeable_state_when_nothing_merges(
        self, mocker
    ):
        # the first snapshot, or one after a commit that changed rows
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        engine, stats_engine_mock, registered = self._engine_with_mocked_statistics(
            mocker
        )
        incremental = MagicMock()
        incremental._applies.return_value = True
        incremental._compute.return_value = None
        mocker.patch.object(
            engine, "_incremental_statistics_engine", return_value=incremental
        )

        result = engine._run_single_window_monitoring(
            entity=_make_hudi_fg(None),
            monitoring_window_config=mwc.MonitoringWindowConfig(
                window_config_type=mwc.WindowConfigType.ALL_TIME, row_percentage=1.0
            ),
            feature_names=["intt"],
            end_commit_time_override=1000,
        )

        assert result == registered.feature_descriptive_statistics
        save_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert save_kwargs["mergeable_state"] is True

    def test_the_full_profile_carries_no_state_when_the_merge_does_not_apply(
        self, mocker
    ):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        engine, stats_engine_mock, _ = self._engine_with_mocked_statistics(mocker)
        incremental = MagicMock()
        incremental._applies.return_value = False
        mocker.patch.object(
            engine, "_incremental_statistics_engine", return_value=incremental
        )

        engine._run_single_window_monitoring(
            entity=_make_hudi_fg(None),
            monitoring_window_config=mwc.MonitoringWindowConfig(
                window_config_type=mwc.WindowConfigType.ALL_TIME, row_percentage=1.0
            ),
            feature_names=["intt"],
            end_commit_time_override=1000,
        )

        save_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert "mergeable_state" not in save_kwargs
        incremental._compute.assert_not_called()

    @pytest.mark.parametrize(
        ("profile_flags", "with_content"),
        [
            (
                {"histograms": True, "kll": True, "for_distribution_comparison": True},
                "content",
            ),
            ({"histograms": True}, "content"),
            ({"correlations": True}, "content"),
            ({"kll": True}, "content"),
            ({"exact_uniqueness": True}, "content"),
            ({"histograms": False, "kll": False}, "descriptive"),
            (None, "descriptive"),
        ],
    )
    def test_only_a_run_asking_for_more_than_descriptive_statistics_reads_the_extended_ones(
        self, mocker, profile_flags, with_content
    ):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        engine, stats_engine_mock, _ = self._engine_with_mocked_statistics(mocker)
        incremental = MagicMock()
        incremental._applies.return_value = False
        mocker.patch.object(
            engine, "_incremental_statistics_engine", return_value=incremental
        )

        engine._run_single_window_monitoring(
            entity=_make_hudi_fg(),
            monitoring_window_config=mwc.MonitoringWindowConfig(
                window_config_type=mwc.WindowConfigType.ALL_TIME, row_percentage=1.0
            ),
            feature_names=["intt"],
            profile_flags=profile_flags,
            end_commit_time_override=1000,
        )

        lookup = stats_engine_mock._get_by_time_window.call_args.kwargs
        assert lookup["with_content"] == with_content


class TestStatisticsUpgrade:
    """A registered row computed without statistics the run asks for is profiled again."""

    @staticmethod
    def _engine(mocker, registered_row, computed_row=None):
        engine = mwce.MonitoringWindowConfigEngine()
        mocker.patch.object(engine, "_init_statistics_engine")
        fetch = mocker.patch.object(engine, "_fetch_entity_data_in_monitoring_window")
        incremental = MagicMock()
        incremental._applies.return_value = True
        mocker.patch.object(
            engine, "_incremental_statistics_engine", return_value=incremental
        )
        stats_engine_mock = MagicMock()
        stats_engine_mock._get_by_time_window.return_value = registered_row
        stats_engine_mock._compute_and_save_monitoring_statistics.return_value = (
            computed_row
        )
        engine._statistics_engine = stats_engine_mock
        return engine, stats_engine_mock, fetch, incremental

    @staticmethod
    def _row(*fds):
        row = MagicMock()
        row.feature_descriptive_statistics = list(fds)
        return row

    @classmethod
    def _profiled_row(cls):
        return cls._row(
            FeatureDescriptiveStatistics(feature_name="amount", count=10),
            FeatureDescriptiveStatistics(feature_name="age", count=10),
        )

    @staticmethod
    def _run(engine, entity, profile_flags):
        return engine._run_single_window_monitoring(
            entity=entity,
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["amount", "age"],
            profile_flags=profile_flags,
        )

    @pytest.mark.parametrize("entity_factory", [_make_hudi_fg, _make_fv_entity])
    def test_a_row_lacking_requested_histograms_is_profiled_again_for_every_feature(
        self, mocker, entity_factory
    ):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        registered = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount", feature_type="Integral"
            ),
            FeatureDescriptiveStatistics(
                feature_name="age",
                feature_type="Integral",
                extended_statistics={"histogram": []},
            ),
        )
        computed = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount",
                feature_type="Integral",
                count=10,
                extended_statistics={"histogram": []},
            ),
            FeatureDescriptiveStatistics(
                feature_name="age",
                feature_type="Integral",
                count=10,
                extended_statistics={"histogram": []},
            ),
        )
        engine, stats_engine_mock, fetch, incremental = self._engine(
            mocker, registered, computed
        )

        result = self._run(engine, entity_factory(), {"histograms": True})

        assert (
            stats_engine_mock._get_by_time_window.call_args.kwargs["with_content"]
            == "content"
        )
        assert fetch.call_args.kwargs["feature_names"] == ["amount", "age"]
        compute_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert compute_kwargs["feature_name"] == ["amount", "age"]
        assert compute_kwargs["histograms"] is True
        assert result == computed.feature_descriptive_statistics
        incremental._compute.assert_not_called()

    def test_the_profile_keeps_the_statistics_the_row_already_has(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        registered = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount",
                feature_type="Integral",
                uniqueness=0.5,
                extended_statistics={"correlations": []},
            ),
        )
        engine, stats_engine_mock, _, _ = self._engine(
            mocker, registered, self._profiled_row()
        )

        self._run(engine, _make_hudi_fg(), {"histograms": True, "histogram_bins": 30})

        compute_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert compute_kwargs["histograms"] is True
        assert compute_kwargs["correlations"] is True
        assert compute_kwargs["exact_uniqueness"] is True
        assert compute_kwargs["kll"] is False
        assert compute_kwargs["histogram_bins"] == 30
        assert "mergeable_state" not in compute_kwargs

    def test_the_features_correlated_with_the_requested_ones_are_profiled_with_them(
        self, mocker
    ):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        correlations = {"correlations": [{"column": "amount"}, {"column": "age"}]}
        requested = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount",
                feature_type="Integral",
                extended_statistics=correlations,
            ),
        )
        whole_row = self._row(
            requested.feature_descriptive_statistics[0],
            FeatureDescriptiveStatistics(
                feature_name="age",
                feature_type="Integral",
                extended_statistics={**correlations, "kll": {}},
            ),
            FeatureDescriptiveStatistics(feature_name="city", feature_type="String"),
        )
        engine, stats_engine_mock, fetch, _ = self._engine(
            mocker, None, self._profiled_row()
        )
        stats_engine_mock._get_by_time_window.side_effect = [requested, whole_row]

        result = engine._run_single_window_monitoring(
            entity=_make_hudi_fg(),
            monitoring_window_config=_make_rolling_window_config(),
            feature_names=["amount"],
            profile_flags={"histograms": True},
        )

        whole_row_read = stats_engine_mock._get_by_time_window.call_args_list[1].kwargs
        assert "feature_names" not in whole_row_read
        assert whole_row_read["with_content"] == "content"
        assert fetch.call_args.kwargs["feature_names"] == ["amount", "age"]
        compute_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert compute_kwargs["feature_name"] == ["amount", "age"]
        assert compute_kwargs["correlations"] is True
        assert compute_kwargs["kll"] is True
        assert [fds.feature_name for fds in result] == ["amount"]

    def test_the_histograms_keep_their_bin_count(self, mocker):
        # A distribution configuration leaves histogram_bins to the backend default.
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        registered = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount",
                feature_type="Integral",
                min=0,
                max=10,
                extended_statistics={"histogram": [{"count": 1}] * 50},
            ),
            FeatureDescriptiveStatistics(
                feature_name="age",
                feature_type="String",
                extended_statistics={"histogram": [{"value": "x", "count": 1}]},
            ),
        )
        engine, stats_engine_mock, _, _ = self._engine(
            mocker, registered, self._profiled_row()
        )

        self._run(
            engine,
            _make_hudi_fg(),
            {"histograms": True, "kll": True, "histogram_bins": None},
        )

        compute_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert compute_kwargs["kll"] is True
        assert compute_kwargs["histogram_bins"] == 50

    def test_kll_is_not_merged_into_a_row_lacking_it(self, mocker):
        # The incremental path would otherwise apply: it is on for KLL alone.
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        registered = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount", feature_type="Integral", min=0, max=10
            ),
        )
        engine, stats_engine_mock, _, incremental = self._engine(
            mocker, registered, self._profiled_row()
        )

        self._run(engine, _make_hudi_fg(), {"kll": True})

        incremental._compute.assert_not_called()
        compute_kwargs = (
            stats_engine_mock._compute_and_save_monitoring_statistics.call_args.kwargs
        )
        assert compute_kwargs["kll"] is True

    def test_a_row_with_every_requested_statistic_is_reused(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        registered = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount",
                feature_type="Integral",
                extended_statistics={"histogram": []},
            ),
            FeatureDescriptiveStatistics(
                feature_name="age",
                feature_type="String",
                extended_statistics={"histogram": []},
            ),
        )
        engine, stats_engine_mock, fetch, _ = self._engine(mocker, registered)

        result = self._run(engine, _make_hudi_fg(), {"histograms": True})

        stats_engine_mock._compute_and_save_monitoring_statistics.assert_not_called()
        fetch.assert_not_called()
        assert result == registered.feature_descriptive_statistics

    def test_kll_the_profiler_cannot_emit_does_not_profile_the_row_again(self, mocker):
        # Both features hold no finite value, so a new profile would lack KLL too.
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        registered = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount", feature_type="Integral"
            ),
            FeatureDescriptiveStatistics(
                feature_name="age", feature_type="Fractional", min=1.0
            ),
        )
        engine, stats_engine_mock, _, _ = self._engine(mocker, registered)

        self._run(engine, _make_hudi_fg(), {"kll": True})

        stats_engine_mock._compute_and_save_monitoring_statistics.assert_not_called()

    def test_the_upgraded_row_is_reused_by_the_next_run(self, mocker):
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        upgraded = self._row(
            FeatureDescriptiveStatistics(
                feature_name="amount",
                feature_type="Integral",
                extended_statistics={"histogram": []},
            ),
            FeatureDescriptiveStatistics(
                feature_name="age",
                feature_type="String",
                extended_statistics={"histogram": []},
            ),
        )
        engine, stats_engine_mock, _, _ = self._engine(
            mocker,
            self._row(
                FeatureDescriptiveStatistics(
                    feature_name="amount", feature_type="Integral"
                ),
                FeatureDescriptiveStatistics(feature_name="age", feature_type="String"),
            ),
            upgraded,
        )

        self._run(engine, _make_hudi_fg(), {"histograms": True})
        stats_engine_mock._get_by_time_window.return_value = upgraded
        self._run(engine, _make_hudi_fg(), {"histograms": True})

        assert stats_engine_mock._compute_and_save_monitoring_statistics.call_count == 1
