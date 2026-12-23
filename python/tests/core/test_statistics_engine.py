#
#   Copyright 2022 Hopsworks AB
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

import json

import hopsworks_common
import pytest
from hsfs import (
    feature,
    feature_group,
    feature_view,
    statistics_config,
    training_dataset,
)
from hsfs.client import exceptions
from hsfs.core import statistics_engine


hopsworks_common.connection._hsfs_engine_type = "python"
fg = feature_group.FeatureGroup(
    name="test",
    version=1,
    featurestore_id=99,
    primary_key=[],
    partition_key=[],
    id=10,
    stream=False,
)
query = fg.select_all()


class TestStatisticsEngine:
    def test_compute_and_save_statistics(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mocker.patch("hsfs.util._get_hudi_datestr_from_timestamp")
        mock_statistics_engine_profile_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_statistics",
            return_value=None,
        )
        mocker.patch("hsfs.statistics.Statistics")
        mocker.patch("hsfs.feature_group.FeatureGroup.select_all")
        mocker.patch("hsfs.feature_group.FeatureGroup.read")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        # Act
        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=None,
            feature_view_obj=None,
        )

        # Assert
        assert mock_statistics_engine_profile_statistics.call_count == 0
        assert mock_statistics_engine_save_statistics.call_count == 0
        assert mock_engine_get_instance.return_value._profile_by_spark.call_count == 1
        profile_by_spark = mock_engine_get_instance.return_value._profile_by_spark
        assert profile_by_spark.call_args.kwargs["end_commit_time"] is None

    def test_compute_and_save_statistics_python_job_profiles_the_given_commit(
        self, mocker
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="python")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        s_engine = statistics_engine.StatisticsEngine(99, "featuregroup")
        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=99,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=1700000000000,
        )

        mock_engine_get_instance.return_value._profile_by_spark.assert_called_once_with(
            fg, end_commit_time=1700000000000
        )

    def test_compute_and_save_statistics_get_type_spark(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hsfs.util._get_hudi_datestr_from_timestamp")
        mock_statistics_engine_profile_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_statistics",
            return_value=None,
        )
        mocker.patch("hsfs.statistics.Statistics")
        mocker.patch("hsfs.feature_group.FeatureGroup.select_all")
        mocker.patch("hsfs.feature_group.FeatureGroup.read")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        # Act
        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=None,
            feature_view_obj=None,
        )

        # Assert
        assert mock_statistics_engine_profile_statistics.call_count == 1
        assert mock_statistics_engine_save_statistics.call_count == 0
        assert mock_engine_get_instance.return_value._profile_by_spark.call_count == 0

    def test_compute_and_save_statistics_feature_view_obj(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hsfs.util._get_hudi_datestr_from_timestamp")
        mock_statistics_engine_profile_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_statistics",
            return_value=None,
        )
        mocker.patch("hsfs.statistics.Statistics")
        mocker.patch("hsfs.feature_group.FeatureGroup.select_all")
        mocker.patch("hsfs.feature_group.FeatureGroup.read")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            version=1,
            query=query,
            featurestore_id=feature_store_id,
            labels=[],
        )

        # Act
        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=None,
            feature_view_obj=fv,
        )

        # Assert
        assert mock_statistics_engine_profile_statistics.call_count == 1
        assert mock_statistics_engine_save_statistics.call_count == 0
        assert mock_engine_get_instance.return_value._profile_by_spark.call_count == 0

    def test_compute_and_save_statistics_get_type_spark_content_str(
        self, mocker, backend_fixtures
    ):
        # Arrange
        feature_store_id = 99
        statistics = json.dumps(
            backend_fixtures["feature_descriptive_statistics"][
                "get_deequ_multiple_feature_statistics"
            ]["response"]
        )

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hsfs.util._get_hudi_datestr_from_timestamp")
        mock_statistics_engine_profile_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_statistics",
            return_value=statistics,
        )
        mocker.patch("hsfs.statistics.Statistics")
        mocker.patch("hsfs.feature_group.FeatureGroup.select_all")
        mocker.patch("hsfs.feature_group.FeatureGroup.read")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        # Act
        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=None,
            feature_view_obj=None,
        )

        # Assert
        assert mock_statistics_engine_profile_statistics.call_count == 1
        assert mock_statistics_engine_save_statistics.call_count == 1
        assert mock_engine_get_instance.return_value._profile_by_spark.call_count == 0

    def test_compute_and_save_statistics_feature_view_obj_content_str(
        self, mocker, backend_fixtures
    ):
        # Arrange
        feature_store_id = 99
        statistics = json.dumps(
            backend_fixtures["feature_descriptive_statistics"][
                "get_deequ_multiple_feature_statistics"
            ]["response"]
        )

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hsfs.util._get_hudi_datestr_from_timestamp")
        mock_statistics_engine_profile_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_statistics",
            return_value=statistics,
        )
        mocker.patch("hsfs.statistics.Statistics")
        mocker.patch("hsfs.feature_group.FeatureGroup.select_all")
        mocker.patch("hsfs.feature_group.FeatureGroup.read")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            version=1,
            query=query,
            featurestore_id=feature_store_id,
            labels=[],
        )

        # Act
        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=None,
            feature_view_obj=fv,
        )

        # Assert
        assert mock_statistics_engine_profile_statistics.call_count == 1
        assert mock_statistics_engine_save_statistics.call_count == 1
        assert mock_engine_get_instance.return_value._profile_by_spark.call_count == 0

    def test_compute_and_save_statistics_get_type_spark_feature_group_commit_id(
        self, mocker
    ):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hsfs.util._get_hudi_datestr_from_timestamp")
        mock_statistics_engine_profile_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_statistics",
            return_value=None,
        )
        mocker.patch("hsfs.statistics.Statistics")
        mocker.patch("hsfs.feature_group.FeatureGroup.select_all")
        mocker.patch("hsfs.feature_group.FeatureGroup.read")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        # Act
        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=1,
            feature_view_obj=None,
        )

        # Assert
        assert mock_statistics_engine_profile_statistics.call_count == 1
        assert mock_statistics_engine_save_statistics.call_count == 0
        assert mock_engine_get_instance.return_value._profile_by_spark.call_count == 0

    def test_compute_and_save_statistics_feature_view_obj_feature_group_commit_id(
        self, mocker
    ):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mocker.patch("hsfs.util._get_hudi_datestr_from_timestamp")
        mock_statistics_engine_profile_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_statistics",
            return_value=None,
        )
        mocker.patch("hsfs.statistics.Statistics")
        mocker.patch("hsfs.feature_group.FeatureGroup.select_all")
        mocker.patch("hsfs.feature_group.FeatureGroup.read")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            version=1,
            query=query,
            featurestore_id=feature_store_id,
            labels=[],
        )

        # Act
        s_engine._compute_and_save_statistics(
            metadata_instance=fg,
            feature_dataframe=None,
            feature_group_commit_id=1,
            feature_view_obj=fv,
        )

        # Assert
        assert mock_statistics_engine_profile_statistics.call_count == 1
        assert mock_statistics_engine_save_statistics.call_count == 0
        assert mock_engine_get_instance.return_value._profile_by_spark.call_count == 0

    def test_profile_statistics_with_config(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_warning = mocker.patch("warnings.warn")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        features = [
            feature.Feature(name="pk", type="int"),
            feature.Feature(name="et", type="timestamp"),
            feature.Feature(name="feat", type="int"),
        ]

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
            features=features,
        )

        feature_dataframe = mocker.Mock()
        feature_dataframe.head.return_value = []

        # Act
        s_engine._profile_statistics_with_config(
            feature_dataframe=feature_dataframe,
            statistics_config=fg.statistics_config,
        )

        # Assert
        assert mock_engine_get_instance.return_value._profile.call_count == 0
        assert mock_warning.call_count == 1
        assert (
            mock_warning.call_args[0][0]
            == "There is no data in the entity that you are trying to compute statistics "
            "for. A possible cause might be that you inserted only data to the online "
            "storage of a feature group."
        )

    def test_profile_statistics_with_config_head(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        sc = statistics_config.StatisticsConfig(
            correlations=False, histograms=False, exact_uniqueness=False, columns=[]
        )

        fg = feature_group.FeatureGroup(
            name="test",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
            statistics_config=sc,
        )

        feature_dataframe = mocker.Mock()
        feature_dataframe.head.return_value = [1]

        # Act
        s_engine._profile_statistics_with_config(
            feature_dataframe=feature_dataframe,
            statistics_config=fg.statistics_config,
        )

        # Assert
        assert mock_engine_get_instance.return_value._profile.call_count == 1
        assert (
            mock_engine_get_instance.return_value._profile.call_args[0][1] == sc.columns
        )
        assert (
            mock_engine_get_instance.return_value._profile.call_args[0][2]
            == sc.correlations
        )
        assert (
            mock_engine_get_instance.return_value._profile.call_args[0][3]
            == sc.histograms
        )
        assert (
            mock_engine_get_instance.return_value._profile.call_args[0][4]
            == sc.exact_uniqueness
        )

    def test_profile_transformation_fn_statistics_get_type_python(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_engine_get_type = mocker.patch("hsfs.engine._get_type")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_statistics_engine_profile_unique_values = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_unique_values"
        )

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        feature_dataframe = mocker.Mock()
        feature_dataframe.head.return_value = []
        mock_engine_get_type.return_value = "python"

        # Act
        with pytest.raises(exceptions.FeatureStoreException) as e_info:
            s_engine._profile_transformation_fn_statistics(
                feature_dataframe=feature_dataframe,
                columns=[],
                label_encoder_features=None,
            )

        # Assert
        assert mock_engine_get_instance.return_value._profile.call_count == 0
        assert mock_statistics_engine_profile_unique_values.call_count == 0
        assert (
            str(e_info.value)
            == "There is no data in the entity that you are trying to compute "
            "statistics for. A possible cause might be that you inserted only data "
            "to the online storage of a feature group."
        )

    def test_profile_transformation_fn_statistics_get_type_spark(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_engine_get_type = mocker.patch("hsfs.engine._get_type")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_statistics_engine_profile_unique_values = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_unique_values"
        )

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        feature_dataframe = mocker.Mock()
        feature_dataframe.select.return_value.head.return_value = []
        mock_engine_get_type.return_value = "spark"

        # Act
        with pytest.raises(exceptions.FeatureStoreException) as e_info:
            s_engine._profile_transformation_fn_statistics(
                feature_dataframe=feature_dataframe,
                columns=[],
                label_encoder_features=None,
            )

        # Assert
        assert mock_engine_get_instance.return_value._profile.call_count == 0
        assert mock_statistics_engine_profile_unique_values.call_count == 0
        assert (
            str(e_info.value)
            == "There is no data in the entity that you are trying to compute "
            "statistics for. A possible cause might be that you inserted only data "
            "to the online storage of a feature group."
        )

    def test_compute_and_save_split_statistics(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._profile_statistics")
        mock_split_statistics = mocker.patch("hsfs.split_statistics.SplitStatistics")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_td_read = mocker.patch("hsfs.training_dataset.TrainingDataset.read")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        td = training_dataset.TrainingDataset(
            name="test",
            location="location",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"split_name": "split_value"},
        )

        # Act
        s_engine._compute_and_save_split_statistics(
            td_metadata_instance=td, feature_view_obj=None, feature_dataframes=None
        )

        # Assert
        assert mock_statistics_engine_save_statistics.call_count == 1
        assert mock_td_read.call_count == 1
        assert mock_split_statistics.call_args[1]["name"] == "split_name"

    def test_compute_and_save_split_statistics_feature_dataframes(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._profile_statistics")
        mock_split_statistics = mocker.patch("hsfs.split_statistics.SplitStatistics")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )
        mock_td_read = mocker.patch("hsfs.training_dataset.TrainingDataset.read")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        td = training_dataset.TrainingDataset(
            name="test",
            location="location",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={"split_name": "split_value"},
        )

        # Act
        s_engine._compute_and_save_split_statistics(
            td_metadata_instance=td,
            feature_view_obj=None,
            feature_dataframes={"split_name": "value"},
        )

        # Assert
        assert mock_statistics_engine_save_statistics.call_count == 1
        assert mock_td_read.call_count == 0
        assert mock_split_statistics.call_args[1]["name"] == "split_name"

    def test_compute_transformation_fn_statistics(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._profile_transformation_fn_statistics"
        )
        mocker.patch("hsfs.statistics.Statistics")
        mock_statistics_engine_save_statistics = mocker.patch(
            "hsfs.core.statistics_engine.StatisticsEngine._save_statistics"
        )

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # Act
        s_engine._compute_transformation_fn_statistics(
            td_metadata_instance=None,
            columns=None,
            label_encoder_features=None,
            feature_dataframe=None,
            feature_view_obj=None,
        )

        # Assert
        assert mock_statistics_engine_save_statistics.call_count == 1

    def test_get(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_statistics_api = mocker.patch("hsfs.core.statistics_api.StatisticsApi")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # Act
        s_engine._get(
            metadata_instance=None,
            feature_names=None,
            computation_time=None,
            before_transformation=None,
            training_dataset_version=None,
        )

        # Assert
        assert mock_statistics_api.return_value._get.call_count == 1
        assert mock_statistics_api.return_value._get_all.call_count == 0

    def test_get_all(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_statistics_api = mocker.patch("hsfs.core.statistics_api.StatisticsApi")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # Act
        s_engine._get_all(
            metadata_instance=None,
            feature_names=None,
            computation_time=None,
            training_dataset_version=None,
        )

        # Assert
        assert mock_statistics_api.return_value._get_all.call_count == 1
        assert mock_statistics_api.return_value._get.call_count == 0

    def test_get_by_time_window(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_statistics_api = mocker.patch("hsfs.core.statistics_api.StatisticsApi")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # Act
        s_engine._get_by_time_window(
            metadata_instance=None,
            start_commit_time=None,
            end_commit_time=None,
            feature_names=None,
        )

        # Assert
        assert mock_statistics_api.return_value._get.call_count == 1
        assert mock_statistics_api.return_value._get_all.call_count == 0

    def test_get_by_time_window_event_time(self, mocker):
        # Event-time bounds are forwarded to the API layer instead of
        # commit-time bounds.
        # Arrange
        feature_store_id = 99

        mock_statistics_api = mocker.patch("hsfs.core.statistics_api.StatisticsApi")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # Act — millisecond-since-epoch values (as produced by get_window_start_end_times).
        start_event_time = 1_700_000_000_000
        end_event_time = 1_700_086_400_000
        s_engine._get_by_time_window(
            metadata_instance=None,
            start_event_time=start_event_time,
            end_event_time=end_event_time,
            event_time="datetime",
            feature_names=None,
        )

        # Assert
        assert mock_statistics_api.return_value._get.call_count == 1
        call_kwargs = mock_statistics_api.return_value._get.call_args.kwargs
        assert call_kwargs["start_event_time"] == start_event_time
        assert call_kwargs["end_event_time"] == end_event_time
        assert call_kwargs["event_time"] == "datetime"
        assert call_kwargs["start_commit_time"] is None
        assert call_kwargs["end_commit_time"] is None

    def test_get_by_time_window_rejects_mixed_bounds(self, mocker):
        # Arrange
        mocker.patch("hsfs.core.statistics_api.StatisticsApi")
        s_engine = statistics_engine.StatisticsEngine(99, "featuregroup")

        # Act / Assert
        with pytest.raises(ValueError, match="cannot be combined"):
            s_engine._get_by_time_window(
                metadata_instance=None,
                start_commit_time=1,
                end_commit_time=2,
                event_time="datetime",
            )

    def test_get_by_time_window_stats_not_found(self, mocker):
        # Arrange
        feature_store_id = 99

        not_found_response = mocker.Mock()
        not_found_response.json.return_value = {
            "errorCode": exceptions.RestAPIError.FeatureStoreErrorCode.STATISTICS_NOT_FOUND
        }
        not_found_response.status_code = 404

        mocker.patch(
            "hsfs.core.statistics_api.StatisticsApi._get",
            side_effect=exceptions.RestAPIError("url", not_found_response),
        )

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # Act
        s = s_engine._get_by_time_window(
            metadata_instance=None,
            start_commit_time=None,
            end_commit_time=None,
            feature_names=None,
        )

        # Assert
        assert s is None

    def test_get_by_time_window_commit_not_found(self, mocker):
        # Arrange
        feature_store_id = 99

        bad_request_response = mocker.Mock()
        bad_request_response.json.return_value = {
            "errorCode": exceptions.RestAPIError.FeatureStoreErrorCode.FEATURE_GROUP_COMMIT_NOT_FOUND
        }
        bad_request_response.status_code = 400

        mocker.patch(
            "hsfs.core.statistics_api.StatisticsApi._get",
            side_effect=exceptions.RestAPIError("url", bad_request_response),
        )

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # Act
        s = s_engine._get_by_time_window(
            metadata_instance=None,
            start_commit_time=None,
            end_commit_time=None,
            feature_names=None,
        )

        # Assert
        assert s is None

    def test_save_statistics(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mock_statistics_api = mocker.patch("hsfs.core.statistics_api.StatisticsApi")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        td = training_dataset.TrainingDataset(
            name="test",
            location="location",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            id=1,
        )

        # Act
        s_engine._save_statistics(
            stats=None, metadata_instance=td, feature_view_obj=None
        )

        # Assert
        assert mock_statistics_api.return_value._post.call_count == 1
        assert mock_statistics_api.return_value._post.call_args[0][0] == td

    def test_save_statistics_fv(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mock_statistics_api = mocker.patch("hsfs.core.statistics_api.StatisticsApi")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        td = training_dataset.TrainingDataset(
            name="test",
            location="location",
            version=1,
            data_format="CSV",
            featurestore_id=99,
            splits={},
            id=1,
        )

        fv = feature_view.FeatureView(
            name="fv_name",
            version=1,
            query=query,
            featurestore_id=feature_store_id,
            labels=[],
        )

        # Act
        s_engine._save_statistics(stats=None, metadata_instance=td, feature_view_obj=fv)

        # Assert
        assert mock_statistics_api.return_value._post.call_count == 1
        assert mock_statistics_api.return_value._post.call_args[0][0] == fv

    def test_profile_unique_values(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        mock_engine_get_instance.return_value._get_unique_values.return_value = [
            "value_1",
            "value_2",
            "value_3",
        ]

        # Act
        result = s_engine._profile_unique_values(
            feature_dataframe=None,
            label_encoder_features=["column_1", "column_2"],
            stats_str="{}",
        )

        # Assert
        assert (
            result
            == '{"columns": [{"column": "column_1", "unique_values": ["value_1", "value_2", '
            '"value_3"]}, {"column": "column_2", "unique_values": ["value_1", "value_2", '
            '"value_3"]}]}'
        )

    def test_profile_unique_values_content_str(self, mocker):
        # Arrange
        feature_store_id = 99

        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        mock_engine_get_instance.return_value._get_unique_values.return_value = [
            "value_1",
            "value_2",
            "value_3",
        ]

        # Act
        result = s_engine._profile_unique_values(
            feature_dataframe=None,
            label_encoder_features=["column_1", "column_2"],
            stats_str='{"columns": [], "test_name": "test_value"}',
        )

        # Assert
        assert (
            result
            == '{"columns": [{"column": "column_1", "unique_values": ["value_1", "value_2", '
            '"value_3"]}, {"column": "column_2", "unique_values": ["value_1", "value_2", '
            '"value_3"]}], "test_name": "test_value"}'
        )

    def test_compute_and_save_monitoring_statistics_empty_df(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mock_statistics_api = mocker.patch("hsfs.core.statistics_api.StatisticsApi")
        mock_logger = mocker.patch("hsfs.core.statistics_engine.logger")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test_fg",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        feature_dataframe = mocker.Mock()
        feature_dataframe.head.return_value = []  # empty dataframe

        # Act
        result = s_engine._compute_and_save_monitoring_statistics(
            metadata_instance=fg,
            feature_dataframe=feature_dataframe,
            window_start_commit_time=1000,
            window_end_commit_time=2000,
            row_percentage=1.0,
            feature_name=["amount", "loc_delta"],
        )

        # Assert: no POST was made
        assert mock_statistics_api.return_value.post.call_count == 0
        # Assert: returned Statistics has no id (unregistered)
        assert not hasattr(result, "_id") or getattr(result, "_id", None) is None
        # Assert: feature_descriptive_statistics has one stub per feature with count=0
        assert result.feature_descriptive_statistics is not None
        assert len(result.feature_descriptive_statistics) == 2
        fds_by_name = {
            fds.feature_name: fds for fds in result.feature_descriptive_statistics
        }
        assert fds_by_name["amount"].count == 0
        assert fds_by_name["loc_delta"].count == 0
        # Assert: a warning was logged
        assert mock_logger.warning.call_count == 1

    @pytest.mark.parametrize(
        "kwargs, match",
        [
            (
                {
                    "window_start_commit_time": 1,
                    "window_end_commit_time": 2,
                    "event_time": "datetime",
                    "window_end_event_time": 2,
                },
                "cannot be combined",
            ),
            ({"event_time": "datetime"}, "both the event-time feature name"),
            ({"window_end_event_time": 2}, "both the event-time feature name"),
        ],
    )
    def test_compute_and_save_monitoring_statistics_rejects_inconsistent_windows(
        self, mocker, kwargs, match
    ):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hsfs.core.statistics_api.StatisticsApi")
        s_engine = statistics_engine.StatisticsEngine(99, "featuregroup")

        with pytest.raises(ValueError, match=match):
            s_engine._compute_and_save_monitoring_statistics(
                metadata_instance=mocker.Mock(),
                feature_dataframe=mocker.Mock(),
                row_percentage=1.0,
                feature_name=["amount"],
                **kwargs,
            )

    def test_compute_and_save_monitoring_statistics_event_time_bounds(self, mocker):
        # Event-time bounds and event_time are set on the resulting
        # Statistics instead of the commit-time bounds.
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mocker.patch("hsfs.core.statistics_api.StatisticsApi")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        fg = feature_group.FeatureGroup(
            name="test_fg",
            version=1,
            featurestore_id=feature_store_id,
            primary_key=[],
            partition_key=[],
            id=10,
        )

        feature_dataframe = mocker.Mock()
        feature_dataframe.head.return_value = []  # empty dataframe, skips profiling

        # Act
        result = s_engine._compute_and_save_monitoring_statistics(
            metadata_instance=fg,
            feature_dataframe=feature_dataframe,
            window_start_event_time=1_700_000_000_000,
            window_end_event_time=1_700_086_400_000,
            event_time="datetime",
            row_percentage=1.0,
            feature_name=["amount"],
        )

        # Assert: event-time fields set, commit-time bounds left None.
        assert result.window_start_event_time == 1_700_000_000_000
        assert result.window_end_event_time == 1_700_086_400_000
        assert result.event_time == "datetime"
        assert result.window_start_commit_time is None
        assert result.window_end_commit_time is None

    def test_compute_and_save_monitoring_statistics_probes_emptiness_once(self, mocker):
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hsfs.engine._get_type", return_value="spark")
        mock_engine = mocker.patch("hsfs.engine._get_instance")
        mock_engine.return_value._profile.return_value = '{"columns": []}'
        mocker.patch("hsfs.core.statistics_engine.StatisticsEngine._save_statistics")
        s_engine = statistics_engine.StatisticsEngine(99, "featuregroup")
        feature_dataframe = mocker.Mock()
        feature_dataframe.head.return_value = [mocker.Mock()]

        s_engine._compute_and_save_monitoring_statistics(
            metadata_instance=mocker.Mock(),
            feature_dataframe=feature_dataframe,
            window_start_commit_time=1000,
            window_end_commit_time=2000,
            row_percentage=1.0,
            feature_name=["amount"],
        )

        # Each head(1) is a Spark job over the monitoring window.
        assert feature_dataframe.head.call_count == 1
        mock_engine.return_value._profile.assert_called_once()

    def test_parse_deequ_statistics_exact_uniqueness(self, mocker):
        # Arrange
        feature_store_id = 99

        mocker.patch("hopsworks_common.client._get_instance")

        s_engine = statistics_engine.StatisticsEngine(feature_store_id, "featuregroup")

        # the deequ profiler emits uniqueness-family metrics (as 0.0) even when
        # the Uniqueness analyzer was not requested
        stats_str = json.dumps(
            {
                "columns": [
                    {
                        "column": "col_1",
                        "dataType": "Integral",
                        "numRecordsNull": 0,
                        "numRecordsNonNull": 4,
                        "uniqueness": 0.0,
                        "distinctness": 0.0,
                        "entropy": 0.0,
                        "exactNumDistinctValues": 0,
                    }
                ]
            }
        )

        # Act
        with_uniqueness = s_engine._parse_deequ_statistics(stats_str, True)
        without_uniqueness = s_engine._parse_deequ_statistics(stats_str, False)

        # Assert
        assert with_uniqueness[0].uniqueness == 0.0
        assert with_uniqueness[0].distinctness == 0.0
        assert with_uniqueness[0].entropy == 0.0
        assert with_uniqueness[0].exact_num_distinct_values == 0
        assert without_uniqueness[0].uniqueness is None
        assert without_uniqueness[0].distinctness is None
        assert without_uniqueness[0].entropy is None
        assert without_uniqueness[0].exact_num_distinct_values is None
        # non-uniqueness metrics are untouched
        assert without_uniqueness[0].num_non_null_values == 4
