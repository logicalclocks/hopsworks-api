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

from unittest.mock import MagicMock, patch

import pytest
from hopsworks_common.core.sink_job_configuration import SinkJobConfiguration
from hsfs import storage_connector
from hsfs.core import data_source as data_source_mod
from hsfs.core import multi_table_ingestion


def _feature_group(fg_id):
    fg = MagicMock()
    fg.id = fg_id
    return fg


def _builder():
    sc = storage_connector.RedshiftConnector(9, "sc", 7)
    ds = data_source_mod.DataSource(storage_connector=sc)
    return ds.new_ingestion_job(
        "crm_ingestion", table_parallelism=3, write_mode="APPEND"
    )


class TestMultiTableIngestionJob:
    def test_new_ingestion_job_returns_empty_builder(self):
        job = _builder()
        assert isinstance(job, multi_table_ingestion.MultiTableIngestionJob)
        assert job.name == "crm_ingestion"
        assert job.targets == []
        assert job.job is None

    def test_add_target_collects_and_dedupes(self):
        job = _builder()
        job.add_target(feature_group_id=1)
        job.add_target(feature_group_id=2, write_mode="MERGE")
        # same feature group again replaces rather than duplicates
        job.add_target(feature_group_id=1, batch_size=5000)

        assert [t._feature_group_id for t in job.targets] == [1, 2]
        assert job.targets[0].to_dict()["batchSize"] == 5000

    def test_save_without_targets_raises(self):
        with pytest.raises(ValueError, match="no targets"):
            _builder().save()

    def test_save_builds_multi_table_payload_atomically(self):
        job = _builder()
        job.add_target(feature_group_id=1)
        job.add_target(feature_group_id=2, write_mode="MERGE")

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            api.create.return_value = created

            result = job.save()

            posted_name, conf = api.create.call_args[0]
            payload = conf.to_dict()

        assert result is created
        assert job.job is created
        # one create call carries every target
        api.create.assert_called_once()
        assert posted_name == "crm_ingestion"
        assert payload["tableParallelism"] == 3
        assert payload["featurestoreId"] == 7
        assert payload["storageConnectorId"] == 9
        assert payload["writeMode"] == "APPEND"
        assert [t["featuregroupId"] for t in payload["targets"]] == [1, 2]
        assert payload["targets"][1]["writeMode"] == "MERGE"

    def test_run_saves_first_when_not_saved(self):
        job = _builder()
        job.add_target(feature_group_id=1)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            api.create.return_value = created

            job.run()

            api.create.assert_called_once()
            created.run.assert_called_once_with(await_termination=False)

    def test_attach_feature_group_extracts_only_changed_overrides(self):
        job = _builder()
        # a bare config must not pin defaults as per-target overrides
        job._attach_feature_group(_feature_group(1), SinkJobConfiguration())
        # a changed field becomes an override
        job._attach_feature_group(
            _feature_group(2), SinkJobConfiguration(batch_size=999)
        )

        assert "batchSize" not in job.targets[0].to_dict()
        assert job.targets[1].to_dict()["batchSize"] == 999

    def test_a_setting_a_table_names_is_its_own_even_when_it_is_the_library_default(
        self,
    ):
        """An append-only table under a job that merges by default appends, and a table that names nothing inherits."""
        sc = storage_connector.RedshiftConnector(9, "sc", 7)
        job = data_source_mod.DataSource(storage_connector=sc).new_ingestion_job(
            "crm_ingestion", write_mode="MERGE", source_read_workers=4
        )
        job._attach_feature_group(
            _feature_group(1), SinkJobConfiguration(write_mode="APPEND")
        )
        job._attach_feature_group(
            _feature_group(2), SinkJobConfiguration(source_read_workers=1)
        )
        job._attach_feature_group(_feature_group(3), SinkJobConfiguration())
        job._attach_feature_group(
            _feature_group(4), SinkJobConfiguration(write_mode=None)
        )

        appends, one_reader, bare, unset = (t.to_dict() for t in job.targets)
        assert appends["writeMode"] == "APPEND" and "sourceReadWorkers" not in appends
        assert one_reader["sourceReadWorkers"] == 1 and "writeMode" not in one_reader
        assert bare == {"featuregroupId": 3, "enabled": True}
        assert unset == {"featuregroupId": 4, "enabled": True}

    def test_a_setting_assigned_later_counts_as_named_and_none_clears_it(self):
        sc = storage_connector.RedshiftConnector(9, "sc", 7)
        job = data_source_mod.DataSource(storage_connector=sc).new_ingestion_job(
            "crm_ingestion", write_mode="MERGE", source_read_workers=4
        )
        assigned = SinkJobConfiguration()
        assigned.write_mode = "APPEND"
        assigned.source_read_workers = 1
        cleared = SinkJobConfiguration(write_mode="MERGE", source_read_workers=8)
        cleared.write_mode = None
        cleared.source_read_workers = None
        loading = SinkJobConfiguration()
        # Filled in after it is assigned, as a single-table job allows: it is read when used.
        loading.loading_config = given = {}
        given["loadingStrategy"] = "INCREMENTAL_ID"
        given["incrementalLoadingConfig"] = {"sourceCursorField": "id"}
        # The library default, which only its being assigned tells from no choice.
        full = SinkJobConfiguration()
        full.loading_config = {"loadingStrategy": "FULL_LOAD"}
        job._attach_feature_group(_feature_group(1), assigned)
        job._attach_feature_group(_feature_group(2), cleared)
        job._attach_feature_group(_feature_group(3), loading)
        job._attach_feature_group(_feature_group(4), full)

        named, inherits, loads, reloads = (t.to_dict() for t in job.targets)
        assert reloads["loadingConfig"]["loadingStrategy"] == "FULL_LOAD"
        assert (named["writeMode"], named["sourceReadWorkers"]) == ("APPEND", 1)
        assert inherits == {"featuregroupId": 2, "enabled": True}
        assert set(loads) == {"featuregroupId", "enabled", "loadingConfig"}
        assert loads["loadingConfig"]["loadingStrategy"] == "INCREMENTAL_ID"
        assert loads["loadingConfig"]["incrementalLoadingConfig"] == {
            "sourceCursorField": "id",
            "initialValue": None,
        }
        assert loading.to_dict()["loadingConfig"] is given

    def test_a_tables_storage_is_its_own(self):
        job = _builder()
        job._attach_feature_group(
            _feature_group(1), SinkJobConfiguration(storage="ONLINE")
        )
        job._attach_feature_group(_feature_group(2), SinkJobConfiguration())
        job.add_target(feature_group_id=3, storage="ONLINE_AND_OFFLINE")

        online, unset, both = (t.to_dict() for t in job.targets)
        assert online["storage"] == "ONLINE"
        assert "storage" not in unset
        assert both["storage"] == "ONLINE_AND_OFFLINE"

    def test_add_target_takes_a_tables_settings_as_keywords(self):
        job = _builder()
        group = _feature_group(1)
        group.sink_job_conf = SinkJobConfiguration(write_mode="APPEND")

        job.add_target(group)
        assert job.targets[0].to_dict() == {"featuregroupId": 1, "enabled": True}

        job.add_target(group, write_mode="APPEND")
        assert job.targets[0].to_dict()["writeMode"] == "APPEND"

    def test_a_refused_write_mode_leaves_the_table_inheriting(self):
        job = _builder()
        conf = SinkJobConfiguration()
        with pytest.raises(ValueError, match="Invalid write_mode"):
            conf.write_mode = "UPSERT"
        with pytest.raises(TypeError):
            conf.write_mode = 7
        job._attach_feature_group(_feature_group(1), conf)

        assert job.targets[0].to_dict() == {"featuregroupId": 1, "enabled": True}

    def test_a_cleared_loading_config_reads_back_and_a_whole_dict_names_all(self):
        cleared = SinkJobConfiguration(
            loading_config={
                "loadingStrategy": "INCREMENTAL_ID",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "id",
                    "initialValue": "0",
                },
            }
        )
        job = _builder()
        job._attach_feature_group(_feature_group(1), cleared)
        loading = job.targets[0].to_dict()["loadingConfig"]
        assert loading["incrementalLoadingConfig"] == {
            "sourceCursorField": "id",
            "initialValue": "0",
        }

        cleared.loading_config = None
        read_back = SinkJobConfiguration.from_response_json(cleared.to_dict())
        job._attach_feature_group(_feature_group(2), cleared)
        assert job.targets[1].to_dict() == {"featuregroupId": 2, "enabled": True}
        # It stays cleared however often it is written out and read again.
        assert read_back.to_dict()["loadingConfig"] is None
        twice = SinkJobConfiguration.from_response_json(read_back.to_dict())
        assert twice.to_dict()["loadingConfig"] is None
        assert "loading_config" not in twice._named

        # A dict made by to_dict() states every setting, so each becomes the table's own.
        job._attach_feature_group(_feature_group(3), read_back)
        whole = job.targets[2].to_dict()
        assert whole["writeMode"] == "APPEND" and whole["sourceReadWorkers"] == 1
        assert "loadingConfig" not in whole

        with pytest.raises(AttributeError):
            SinkJobConfiguration.from_response_json({"loadingConfig": []})

    def test_an_incremental_date_given_as_a_dict_keeps_its_start(self):
        """A dict holds `initialValue` null beside the date a date strategy starts from; without the date the backend starts from 1970."""
        incremental = {
            "sourceCursorField": "updated_at",
            "initialValue": None,
            "initialIngestionDate": 1704067200000,
        }
        given = {
            "loadingStrategy": "INCREMENTAL_DATE",
            "incrementalLoadingConfig": incremental,
        }
        assigned = SinkJobConfiguration()
        assigned.loading_config = dict(given)
        created = SinkJobConfiguration(loading_config=dict(given))
        by_id = SinkJobConfiguration(
            loading_config={
                "loadingStrategy": "INCREMENTAL_ID",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "id",
                    "initialValue": "100",
                    "initialIngestionDate": None,
                },
            }
        )
        job = _builder()
        for number, conf in enumerate((assigned, created, by_id), 1):
            job._attach_feature_group(_feature_group(number), conf)

        first, second, third = (t.to_dict()["loadingConfig"] for t in job.targets)
        assert first == second
        assert first["incrementalLoadingConfig"] == {
            "sourceCursorField": "updated_at",
            "initialIngestionDate": 1704067200000,
        }
        assert third["incrementalLoadingConfig"] == {
            "sourceCursorField": "id",
            "initialValue": "100",
        }

    def test_the_start_of_another_strategy_is_not_read(self):
        """A dict changed from a date cursor to an id cursor still holds the date; read as the id's start, it would skip every row with a lower id."""
        to_id = SinkJobConfiguration(
            loading_config={
                "loadingStrategy": "INCREMENTAL_ID",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "id",
                    "initialValue": None,
                    "initialIngestionDate": 1704067200000,
                },
            }
        )
        to_date = SinkJobConfiguration(
            loading_config={
                "loadingStrategy": "INCREMENTAL_DATE",
                "incrementalLoadingConfig": {
                    "sourceCursorField": "updated_at",
                    "initialValue": "100",
                    "initialIngestionDate": None,
                },
            }
        )
        job = _builder()
        for number, conf in enumerate((to_id, to_date), 1):
            job._attach_feature_group(_feature_group(number), conf)

        by_id, by_date = (
            t.to_dict()["loadingConfig"]["incrementalLoadingConfig"]
            for t in job.targets
        )
        assert by_id == {"sourceCursorField": "id", "initialValue": None}
        assert by_date == {"sourceCursorField": "updated_at"}

    def test_a_config_given_as_a_dict_names_only_its_keys(self):
        job = _builder()
        job._attach_feature_group(
            _feature_group(1),
            SinkJobConfiguration.from_response_json({"writeMode": "APPEND"}),
        )
        job._attach_feature_group(
            _feature_group(2),
            SinkJobConfiguration.from_response_json({"batchSize": 5}),
        )

        assert job.targets[0].to_dict() == {
            "featuregroupId": 1,
            "enabled": True,
            "writeMode": "APPEND",
        }
        assert job.targets[1].to_dict() == {
            "featuregroupId": 2,
            "enabled": True,
            "batchSize": 5,
        }

    def test_attach_feature_group_keeps_file_columns(self):
        job = _builder()
        job._attach_feature_group(
            _feature_group(3),
            SinkJobConfiguration(
                file_columns=["Body"], files_directory="Resources/chosen"
            ),
        )
        files = job.targets[0].to_dict()["fileColumns"]
        assert files["directory"] == "Resources/chosen"
        assert files["columns"][0]["sourceColumn"] == "Body"

    def test_attach_feature_group_without_config(self):
        job = _builder()
        job._attach_feature_group(_feature_group(5), None)
        assert job.targets[0].to_dict() == {"featuregroupId": 5, "enabled": True}

    def test_set_table_enabled_toggles_target(self):
        job = _builder()
        job.add_target(feature_group_id=1)
        job.set_table_enabled(feature_group_id=1, enabled=False)
        assert job.targets[0].to_dict()["enabled"] is False

    def test_set_table_enabled_resaves_when_already_saved(self):
        job = _builder()
        job.add_target(feature_group_id=1)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            created.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            current = MagicMock()
            current.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            updated = MagicMock()
            updated.config = {"targets": [{"featuregroupId": 1, "enabled": False}]}
            current.save.return_value = updated
            api.create.return_value = created
            api.get.return_value = current
            job.save()
            api.create.reset_mock()

            job.set_table_enabled(feature_group_id=1, enabled=False)

            api.get.assert_called_once_with("crm_ingestion")
            current.save.assert_called_once()
            api.create.assert_not_called()
            assert current.config["targets"][0]["enabled"] is False
            assert job.job is updated

    def test_set_resource_config_keeps_target_overrides(self):
        job = _builder()
        job.add_target(feature_group_id=1, write_mode="MERGE")
        job.set_resource_config(
            feature_group_id=1, resource_config={"memory": 4096, "cores": 2}
        )
        target = job.targets[0].to_dict()
        assert target["resourceConfig"] == {"memory": 4096, "cores": 2}
        assert target["writeMode"] == "MERGE"

    def test_set_resource_config_unknown_target_raises(self):
        with pytest.raises(ValueError, match="No target"):
            _builder().set_resource_config(
                feature_group_id=9, resource_config={"memory": 2048}
            )

    def test_set_resource_config_resaves_when_already_saved(self):
        job = _builder()
        job.add_target(feature_group_id=1)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            created.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            current = MagicMock()
            current.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            updated = MagicMock()
            updated.config = {
                "targets": [
                    {
                        "featuregroupId": 1,
                        "enabled": True,
                        "resourceConfig": {"memory": 4096, "cores": 2},
                    }
                ]
            }
            current.save.return_value = updated
            api.create.return_value = created
            api.get.return_value = current
            job.save()

            job.set_resource_config(
                feature_group_id=1, resource_config={"memory": 4096, "cores": 2}
            )

            current.save.assert_called_once()
            assert current.config["targets"][0]["resourceConfig"] == {
                "memory": 4096,
                "cores": 2,
            }
            assert job.job is updated

    @pytest.mark.parametrize(
        "change",
        [
            lambda job: job.set_table_enabled(feature_group_id=2, enabled=False),
            lambda job: job.set_resource_config(
                feature_group_id=2, resource_config={"memory": 4096}
            ),
        ],
        ids=["set_table_enabled", "set_resource_config"],
    )
    def test_target_staged_after_save_is_refused_unchanged(self, change):
        job = _builder()
        job.add_target(feature_group_id=1)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            saved = MagicMock()
            saved.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            api.create.return_value = saved
            api.get.return_value = saved
            job.save()
            # staged locally, never saved: the server holds one target
            job.add_target(feature_group_id=2)

            with pytest.raises(ValueError, match="not on the server"):
                change(job)

            saved.save.assert_not_called()
            staged = job.targets[1]
            assert staged._enabled is not False
            assert staged._resource_config is None

    @pytest.mark.parametrize(
        "change",
        [
            lambda job: job.set_table_enabled(feature_group_id=1, enabled=False),
            lambda job: job.set_resource_config(
                feature_group_id=1, resource_config={"memory": 4096}
            ),
        ],
        ids=["set_table_enabled", "set_resource_config"],
    )
    def test_saved_job_without_server_targets_is_refused_unchanged(self, change):
        job = _builder()
        job.add_target(feature_group_id=1)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            created.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            current = MagicMock()
            current.config = {}
            api.create.return_value = created
            api.get.return_value = current
            job.save()

            with pytest.raises(ValueError, match="not on the server"):
                change(job)

            current.save.assert_not_called()
            assert job.targets[0]._enabled is not False
            assert job.targets[0]._resource_config is None

    def test_set_table_enabled_resolves_recreated_feature_group_ids(self):
        job = _builder()
        old_fg = _feature_group(1)
        job.add_target(feature_group_id=1)
        job.add_target(feature_group_id=2)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            created.config = {
                "targets": [
                    {"featuregroupId": 1, "enabled": True},
                    {"featuregroupId": 2, "enabled": True},
                ]
            }
            current = MagicMock()
            current.config = {
                "targets": [
                    {"featuregroupId": 11, "enabled": True},
                    {"featuregroupId": 12, "enabled": True},
                ]
            }
            updated = MagicMock()
            updated.config = {
                "targets": [
                    {"featuregroupId": 11, "enabled": False},
                    {"featuregroupId": 12, "enabled": True},
                ]
            }
            current.save.return_value = updated
            api.create.return_value = created
            api.get.return_value = current

            job.save()
            job.set_table_enabled(feature_group=old_fg, enabled=False)

        assert current.config["targets"][0]["enabled"] is False
        assert [target._feature_group_id for target in job.targets] == [11, 12]
        assert old_fg.id == 11

    def test_set_table_enabled_preserves_pending_target_additions(self):
        job = _builder()
        job.add_target(feature_group_id=1)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            created.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            current = MagicMock()
            current.config = {"targets": [{"featuregroupId": 1, "enabled": True}]}
            updated = MagicMock()
            updated.config = {"targets": [{"featuregroupId": 1, "enabled": False}]}
            current.save.return_value = updated
            api.create.return_value = created
            api.get.return_value = current

            job.save()
            job.add_target(feature_group_id=2, batch_size=777)
            job.set_table_enabled(feature_group_id=1, enabled=False)

        assert [target._feature_group_id for target in job.targets] == [1, 2]
        assert job.targets[0].to_dict()["enabled"] is False
        assert job.targets[1].to_dict()["batchSize"] == 777

    def test_set_table_enabled_preserves_pending_target_edits(self):
        job = _builder()
        job.add_target(feature_group_id=1)
        job.add_target(feature_group_id=2)

        with patch("hopsworks_common.core.job_api.JobApi") as MockJobApi:
            api = MockJobApi.return_value
            created = MagicMock()
            created.config = {
                "targets": [
                    {"featuregroupId": 1, "enabled": True},
                    {"featuregroupId": 2, "enabled": True},
                ]
            }
            current = MagicMock()
            current.config = {
                "targets": [
                    {"featuregroupId": 1, "enabled": True},
                    {"featuregroupId": 2, "enabled": True},
                ]
            }
            updated = MagicMock()
            updated.config = {
                "targets": [
                    {"featuregroupId": 1, "enabled": False},
                    {"featuregroupId": 2, "enabled": True},
                ]
            }
            current.save.return_value = updated
            api.create.return_value = created
            api.get.return_value = current

            job.save()
            job.add_target(feature_group_id=2, batch_size=777)
            job.set_table_enabled(feature_group_id=1, enabled=False)

        assert [target._feature_group_id for target in job.targets] == [1, 2]
        assert job.targets[0].to_dict()["enabled"] is False
        assert job.targets[1].to_dict()["batchSize"] == 777

    def test_set_table_enabled_preserves_column_mappings(self):
        job = _builder()
        # attach with generated column mappings, as the engine does
        conf = SinkJobConfiguration(
            column_mappings=[{"sourceColumn": "Total Amount", "featureName": "total"}]
        )
        job._attach_feature_group(_feature_group(1), conf)
        job.set_table_enabled(feature_group_id=1, enabled=False)
        target = job.targets[0].to_dict()
        assert target["enabled"] is False
        assert target["columnMappings"] == [
            {"sourceColumn": "Total Amount", "featureName": "total"}
        ]

    def test_set_table_enabled_unknown_feature_group_raises(self):
        job = _builder()
        job.add_target(feature_group_id=1)
        with pytest.raises(ValueError, match="No target"):
            job.set_table_enabled(feature_group_id=99)


class TestScheduleConfigNormalization:
    def test_create_or_update_schedule_accepts_job_schedule_object(self, mocker):
        import datetime

        from hopsworks_common.core.job_api import JobApi
        from hopsworks_common.job_schedule import JobSchedule

        client = mocker.patch(
            "hopsworks_common.core.job_api.client._get_instance"
        ).return_value
        client._project_id = 1
        client._send_request.return_value = {}
        mocker.patch(
            "hopsworks_common.core.job_api.job_schedule.JobSchedule.from_response_json"
        )

        # SinkJobConfiguration normalizes dict schedules to JobSchedule objects,
        # which used to break this endpoint (it indexed schedule_config["id"]).
        schedule = JobSchedule(
            start_date_time=datetime.datetime(2026, 1, 1),
            enabled=True,
            cron_expression="0 0 * * *",
            id=99,
        )

        JobApi().create_or_update_schedule_job("crm_ingestion", schedule)

        method, _path = client._send_request.call_args[0][:2]
        body = client._send_request.call_args.kwargs["data"]
        assert method == "PUT"  # id is set
        assert '"id": 99' in body

    def test_create_or_update_schedule_dict_without_id_posts(self, mocker):
        from hopsworks_common.core.job_api import JobApi

        client = mocker.patch(
            "hopsworks_common.core.job_api.client._get_instance"
        ).return_value
        client._project_id = 1
        client._send_request.return_value = {}
        mocker.patch(
            "hopsworks_common.core.job_api.job_schedule.JobSchedule.from_response_json"
        )

        # A "create" schedule dict has no "id" yet; it must not raise KeyError.
        JobApi().create_or_update_schedule_job(
            "crm_ingestion", {"cronExpression": "0 0 * * *", "enabled": True}
        )

        method = client._send_request.call_args[0][0]
        assert method == "POST"
