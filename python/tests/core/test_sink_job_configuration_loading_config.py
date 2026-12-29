#
#   Copyright 2025 Hopsworks AB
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

import pytest
from hopsworks_common.core import sink_job_configuration


class TestLoadingConfig:
    def test_loading_config_incremental_with_rest_filter_param(self):
        config = sink_job_configuration.LoadingConfig(
            loading_strategy="INCREMENTAL_ID",
            source_cursor_field="id",
            initial_value=42,
            rest_filter_param="id_gt",
        )

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.INCREMENTAL_ID.value,
            "incrementalLoadingConfig": {
                "sourceCursorField": "id",
                "restFilterParam": "id_gt",
                "initialValue": 42,
            },
            "fullLoadConfig": None,
        }

        parsed = sink_job_configuration.LoadingConfig.from_response_json(
            {
                "loadingStrategy": "INCREMENTAL_ID",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "id",
                    "restFilterParam": "id_gt",
                    "initialValue": 42,
                },
            }
        )
        assert (
            parsed.to_dict()["incrementalLoadingConfig"]["restFilterParam"] == "id_gt"
        )

    def test_to_dict_full_load_defaults(self):
        config = sink_job_configuration.LoadingConfig()

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.FULL_LOAD.value,
            "incrementalLoadingConfig": None,
            "fullLoadConfig": None,
        }

    def test_to_dict_incremental_id(self):
        config = sink_job_configuration.LoadingConfig(
            loading_strategy="INCREMENTAL_ID",
            source_cursor_field="id",
            initial_value=42,
        )

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.INCREMENTAL_ID.value,
            "incrementalLoadingConfig": {
                "sourceCursorField": "id",
                "initialValue": 42,
            },
            "fullLoadConfig": None,
        }

    def test_to_dict_incremental_date(self):
        config = sink_job_configuration.LoadingConfig(
            loading_strategy=sink_job_configuration.LoadingStrategy.INCREMENTAL_DATE,
            source_cursor_field="event_date",
            initial_value="2023-01-01",
        )

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.INCREMENTAL_DATE.value,
            "incrementalLoadingConfig": {
                "sourceCursorField": "event_date",
                "initialIngestionDate": 1672531200000,
            },
            "fullLoadConfig": None,
        }

    def test_to_dict_full_load(self):
        config = sink_job_configuration.LoadingConfig(
            loading_strategy=sink_job_configuration.LoadingStrategy.FULL_LOAD,
            source_cursor_field="event_date",
            initial_value="2024-01-01T00:00:00Z",
        )

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.FULL_LOAD.value,
            "incrementalLoadingConfig": None,
            "fullLoadConfig": {
                "sourceCursorField": "event_date",
                "initialValue": "2024-01-01T00:00:00Z",
            },
        }

    def test_from_response_json_incremental_date_timestamp(self):
        config = sink_job_configuration.LoadingConfig.from_response_json(
            {
                "loadingStrategy": "INCREMENTAL_DATE",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "event_date",
                    "initialIngestionDate": 1704067200000,
                },
            }
        )

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.INCREMENTAL_DATE.value,
            "incrementalLoadingConfig": {
                "sourceCursorField": "event_date",
                "initialIngestionDate": 1704067200000,
            },
            "fullLoadConfig": None,
        }

    @pytest.mark.parametrize(
        "strategy, start",
        [
            ("INCREMENTAL_ID", {"initialValue": "100"}),
            ("INCREMENTAL_TIMESTAMP", {"initialValue": "100"}),
            ("INCREMENTAL_DATE", {"initialIngestionDate": 1704067200000}),
        ],
    )
    def test_from_response_json_reads_the_start_of_its_strategy(self, strategy, start):
        config = sink_job_configuration.LoadingConfig.from_response_json(
            {
                "loadingStrategy": strategy,
                "incrementalLoadingConfig": {
                    "sourceCursorField": "cursor",
                    "initialValue": "100",
                    "initialIngestionDate": 1704067200000,
                },
            }
        )

        assert config.to_dict()["incrementalLoadingConfig"] == {
            "sourceCursorField": "cursor",
            **start,
        }

    def test_from_response_json_keeps_a_null_start_beside_another_strategys(self):
        """A dict changed from a date cursor to an id cursor still holds the date, which is not the id to start from."""
        config = sink_job_configuration.LoadingConfig.from_response_json(
            {
                "loadingStrategy": "INCREMENTAL_ID",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "id",
                    "initialValue": None,
                    "initialIngestionDate": 1704067200000,
                },
            }
        )

        assert config.to_dict()["incrementalLoadingConfig"] == {
            "sourceCursorField": "id",
            "initialValue": None,
        }

    def test_from_response_json_incremental_date_written_as_initial_value(self):
        """The constructor names the date `initial_value`, so a dict without `initialIngestionDate` may too."""
        config = sink_job_configuration.LoadingConfig.from_response_json(
            {
                "loadingStrategy": "INCREMENTAL_DATE",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "event_date",
                    "initialValue": 1704067200000,
                },
            }
        )

        assert config.to_dict()["incrementalLoadingConfig"] == {
            "sourceCursorField": "event_date",
            "initialIngestionDate": 1704067200000,
        }

    def test_invalid_loading_strategy(self):
        with pytest.raises(ValueError, match="Invalid loading_strategy"):
            sink_job_configuration.LoadingConfig(loading_strategy="NOT_A_STRATEGY")

    def test_from_response_json_full_load(self):
        config = sink_job_configuration.LoadingConfig.from_response_json(
            {
                "loadingStrategy": "FULL_LOAD",
                "fullLoadConfig": {
                    "sourceCursorField": "id",
                    "initialValue": "100",
                },
            }
        )

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.FULL_LOAD.value,
            "incrementalLoadingConfig": None,
            "fullLoadConfig": {
                "sourceCursorField": "id",
                "initialValue": "100",
            },
        }

    def test_full_load_append_round_trip(self):
        config = sink_job_configuration.LoadingConfig(
            loading_strategy="FULL_LOAD", append=True
        )

        assert config.to_dict() == {
            "loadingStrategy": sink_job_configuration.LoadingStrategy.FULL_LOAD.value,
            "incrementalLoadingConfig": None,
            "fullLoadConfig": {
                "sourceCursorField": None,
                "initialValue": None,
                "append": True,
            },
        }
        read = sink_job_configuration.LoadingConfig.from_response_json(
            config.to_dict()
        )
        assert read.append is True

    def test_append_only_with_a_full_load(self):
        with pytest.raises(ValueError, match="FULL_LOAD loading strategy only"):
            sink_job_configuration.LoadingConfig(
                loading_strategy="INCREMENTAL_ID", append=True
            )

    def test_full_load_config_sends_append_only_when_set(self):
        assert "append" not in sink_job_configuration.FullLoadConfig().to_dict()
        assert (
            sink_job_configuration.FullLoadConfig(append=False).to_dict()["append"]
            is False
        )
