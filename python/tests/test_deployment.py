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

import copy
import datetime
import os

import humps
import pytest
from hsml import deployment, predictor, resources
from hsml import deployment_tracing_config as deployment_tracing_config
from hsml.client.exceptions import ModelServingException
from hsml.constants import MODEL, PREDICTOR, PREDICTOR_STATE
from hsml.core import serving_api
from hsml.engine import serving_engine


class TestDeployment:
    # from response json

    def test_from_response_json_list(self, mocker, backend_fixtures):
        # Arrange
        preds = [{"name": "pred_name"}]
        mock_pred_from_response_json = mocker.patch(
            "hsml.predictor.Predictor.from_response_json",
            return_value=preds,
        )
        mock_from_predictor = mocker.patch(
            "hsml.deployment.Deployment._from_predictor", return_value=preds[0]
        )

        # Act
        depl = deployment.Deployment.from_response_json(preds)

        # Assert
        assert isinstance(depl, list)
        assert depl[0] == preds[0]
        mock_pred_from_response_json.assert_called_once_with(preds)
        mock_from_predictor.assert_called_once_with(preds[0])

    def test_from_response_json_single(self, mocker, backend_fixtures):
        # Arrange
        pred = {"name": "pred_name"}
        mock_pred_from_response_json = mocker.patch(
            "hsml.predictor.Predictor.from_response_json",
            return_value=pred,
        )
        mock_from_predictor = mocker.patch(
            "hsml.deployment.Deployment._from_predictor", return_value=pred
        )

        # Act
        depl = deployment.Deployment.from_response_json(pred)

        # Assert
        assert depl == pred
        mock_pred_from_response_json.assert_called_once_with(pred)
        mock_from_predictor.assert_called_once_with(pred)

    def test_from_response_json_surfaces_missing_mandatory_tags(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=[-1],
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required", return_value=False
        )
        mocker.patch("hopsworks_common.client._is_saas_connection", return_value=False)
        mocker.patch("hopsworks_common.client._is_kserve_installed", return_value=True)
        serving_json = humps.camelize(
            copy.deepcopy(
                backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
                    "items"
                ][0]
            )
        )
        serving_json["missingMandatoryTags"] = [
            {"name": "owner", "deploymentSpecific": True}
        ]

        # Act
        d = deployment.Deployment.from_response_json(serving_json)

        # Assert
        assert isinstance(d, deployment.Deployment)
        assert d.missing_mandatory_tags == [
            {"name": "owner", "deployment_specific": True}
        ]

    def test_update_from_response_json_refreshes_missing_mandatory_tags(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=[-1],
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required", return_value=False
        )
        mocker.patch("hopsworks_common.client._is_saas_connection", return_value=False)
        mocker.patch("hopsworks_common.client._is_kserve_installed", return_value=True)
        p_json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
                "items"
            ][0]
        )
        d = deployment.Deployment.from_response_json(humps.camelize(p_json))
        assert d.missing_mandatory_tags == []

        updated_serving_json = humps.camelize(p_json)
        updated_serving_json["missingMandatoryTags"] = [
            {"name": "owner", "deploymentSpecific": True}
        ]

        # Act
        d.update_from_response_json(updated_serving_json)

        # Assert
        assert d.missing_mandatory_tags == [
            {"name": "owner", "deployment_specific": True}
        ]

    # constructor

    def test_constructor_default(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)

        # Act
        d = deployment.Deployment(predictor=p)

        # Assert
        assert d.name == p.name
        assert d.description == p.description
        assert d.predictor == p
        assert isinstance(d._serving_api, serving_api.ServingApi)
        assert isinstance(d._serving_engine, serving_engine.ServingEngine)

    def test_constructor(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)

        # Act
        d = deployment.Deployment(predictor=p, name=p.name, description=p.description)

        # Assert
        assert d.name == p.name
        assert d.description == p.description
        assert d.predictor == p
        assert isinstance(d._serving_api, serving_api.ServingApi)
        assert isinstance(d._serving_engine, serving_engine.ServingEngine)

    def test_constructor_no_predictor(self):
        # Act
        with pytest.raises(ModelServingException) as e_info:
            _ = deployment.Deployment(predictor=None)

        # Assert
        assert "A predictor is required" in str(e_info.value)

    def test_constructor_wrong_predictor(self):
        # Act
        with pytest.raises(ValueError) as e_info:
            _ = deployment.Deployment(predictor={"wrong": "type"})

        # Assert
        assert "not an instance of the Predictor class" in str(e_info.value)

    # tags at creation

    def test_to_dict_omits_tags_when_absent(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        # Assert
        assert "tags" not in d.to_dict()

    def test_to_dict_serializes_tags_at_creation(self, mocker, backend_fixtures):
        # The serving-create body is Predictor.to_dict(); tags flow through the
        # shared Tag normalizer and land as the same TagsDTO shape as feature
        # groups: count plus items with string values raw and dict values
        # json-encoded, so mandatory-tag enforcement applies at deployment
        # creation (FSTORE-2049).
        # Arrange
        from hopsworks_common.tag import Tag

        p = self._get_dummy_predictor(mocker, backend_fixtures)
        p._tags = Tag._normalize(
            [
                {"name": "owner", "value": "team-a"},
                {"name": "cost_center", "value": {"id": 42}},
            ]
        )
        d = deployment.Deployment(predictor=p)

        # Assert
        assert d.to_dict()["tags"] == {
            "count": 2,
            "items": [
                {"name": "owner", "value": "team-a"},
                {"name": "cost_center", "value": '{"id": 42}'},
            ],
        }

    def test_to_dict_serializes_tags_from_list_and_tag_forms(
        self, mocker, backend_fixtures
    ):
        # tags accepts the feature-group shapes: a single name/value dict, a list
        # of such dicts, and a Tag object. Each serializes to the identical item.
        # Arrange
        from hopsworks_common.tag import Tag

        expected = {"count": 1, "items": [{"name": "a", "value": "1"}]}

        # Act / Assert
        for tags in (
            [{"name": "a", "value": "1"}],
            {"name": "a", "value": "1"},
            Tag(name="a", value="1"),
        ):
            p = self._get_dummy_predictor(mocker, backend_fixtures)
            p._tags = Tag._normalize(tags)
            d = deployment.Deployment(predictor=p)
            assert d.to_dict()["tags"] == expected

    def test_to_dict_omits_response_tags_on_round_trip(self, mocker, backend_fixtures):
        # The serving GET response never carries create-time tags; a predictor
        # rebuilt from a response must therefore emit no tags key on re-save.
        # Arrange
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=[-1],
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required", return_value=False
        )
        mocker.patch("hopsworks_common.client._is_saas_connection", return_value=False)
        mocker.patch("hopsworks_common.client._is_kserve_installed", return_value=True)
        serving_json = humps.camelize(
            copy.deepcopy(
                backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
                    "items"
                ][0]
            )
        )

        # Act
        d = deployment.Deployment.from_response_json(serving_json)

        # Assert
        assert "tags" not in d.to_dict()

    # tags

    def test_add_tag(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_set_tag = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._set_tag"
        )

        # Act
        d.add_tag("tag_name", "tag_value")

        # Assert
        mock_serving_engine_set_tag.assert_called_once_with(d, "tag_name", "tag_value")

    def test_delete_tag(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_delete_tag = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._delete_tag"
        )

        # Act
        d.delete_tag("tag_name")

        # Assert
        mock_serving_engine_delete_tag.assert_called_once_with(d, "tag_name")

    def test_get_tag(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_get_tag = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_tag"
        )

        # Act
        d.get_tag("tag_name")

        # Assert
        mock_serving_engine_get_tag.assert_called_once_with(d, "tag_name")

    def test_get_tags(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_get_tags = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_tags"
        )

        # Act
        d.get_tags()

        # Assert
        mock_serving_engine_get_tags.assert_called_once_with(d)

    def test_tracing_property_delegates_to_predictor(self, mocker):
        # Arrange
        mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=resources.PredictorResources(0),
        )

        tracing = deployment_tracing_config.DeploymentTracingConfig(
            enabled=True,
            otel_tracing_storage=deployment_tracing_config.DeploymentTracingConfig.STORAGE_OFFLINE,
        )
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            tracing=tracing,
        )

        # Act
        d = deployment.Deployment(predictor=p)

        # Assert
        assert d.tracing is tracing
        assert d.tracing.otel_tracing_storage == "offline"

        updated_tracing = deployment_tracing_config.DeploymentTracingConfig(
            enabled=False,
            otel_tracing_storage=deployment_tracing_config.DeploymentTracingConfig.STORAGE_BOTH,
        )
        d.tracing = updated_tracing

        assert p.tracing is updated_tracing
        assert p.tracing.otel_tracing_storage == "both"

    def test_loading_strategy_property_delegates_to_predictor(self, mocker):
        # Arrange
        mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=resources.PredictorResources(0),
        )
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            loading_strategy=PREDICTOR.LOADING_STRATEGY_MOUNT,
        )

        # Act
        d = deployment.Deployment(predictor=p)

        # Assert
        assert d.loading_strategy == PREDICTOR.LOADING_STRATEGY_MOUNT

        d.loading_strategy = PREDICTOR.LOADING_STRATEGY_DOWNLOAD
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_DOWNLOAD

        with pytest.raises(ValueError, match="not supported"):
            d.loading_strategy = PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_DOWNLOAD

    # from predictor

    def test_from_predictor(self, mocker):
        # Arrange
        class MockPredictor:
            _name = "name"
            _description = "description"

        p = MockPredictor()
        mock_deployment_init = mocker.patch(
            "hsml.deployment.Deployment.__init__", return_value=None
        )

        # Act
        deployment.Deployment._from_predictor(p)

        # Assert
        mock_deployment_init.assert_called_once_with(
            predictor=p,
            name=p._name,
            description=p._description,
        )

    # save

    def test_save_default(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_save = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._save"
        )

        # Act
        d.save()

        # Assert
        mock_serving_engine_save.assert_called_once_with(d, 600, False)

    def test_save(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_save = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._save"
        )

        # Act
        await_update = 600
        d.save(await_update=await_update)

        # Assert
        mock_serving_engine_save.assert_called_once_with(d, await_update, False)

    def test_save_new_version(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_save = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._save"
        )

        # Act
        d.save(new_version=True)

        # Assert
        mock_serving_engine_save.assert_called_once_with(d, 600, True)

    # versions

    def test_get_versions(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_get_versions = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_versions", return_value=[]
        )

        # Act
        versions = d.get_versions()

        # Assert
        assert versions == []
        mock_get_versions.assert_called_once_with(d)

    def test_rollback(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_rollback = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._rollback"
        )

        # Act
        d.rollback(2, await_update=5)

        # Assert
        mock_rollback.assert_called_once_with(d, 2, 5)

    def test_rollback_accepts_a_deployment_version(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_rollback = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._rollback"
        )

        d.rollback(mocker.Mock(version=3), await_update=5)

        mock_rollback.assert_called_once_with(d, 3, 5)

    # set_tracing

    def test_set_tracing_puts_the_change_and_keeps_the_stored_config(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        # The dummy predictor stubs the JSON-to-object helper the tracing setter uses.
        mocker.stopall()
        send = mocker.patch(
            "hsml.core.serving_api.ServingApi._set_tracing",
            return_value={"enabled": True, "active": False, "samplingPercentage": 50},
        )

        d.set_tracing(active=False, sampling_percentage=50)

        send.assert_called_once_with(d, False, 50, None)
        assert d.tracing.enabled is True
        assert d.tracing.active is False
        assert d.tracing.sampling_percentage == 50

    def test_set_tracing_refuses_a_percentage_out_of_range(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        send = mocker.patch("hsml.core.serving_api.ServingApi._set_tracing")

        with pytest.raises(ValueError):
            d.set_tracing(sampling_percentage=101)
        send.assert_not_called()

    def test_set_tracing_sends_the_days_and_reads_the_period(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.stopall()
        send = mocker.patch(
            "hsml.core.serving_api.ServingApi._set_tracing",
            return_value={
                "enabled": True,
                "active": True,
                "durationDays": 30,
                "activeUntil": 1793145600000,
            },
        )

        d.set_tracing(active=True, duration_days=30)

        send.assert_called_once_with(d, True, None, 30)
        assert d.tracing.duration_days == 30
        assert d.tracing.active_until == datetime.datetime(
            2026, 10, 28, 0, 0, tzinfo=datetime.timezone.utc
        )
        assert d.tracing.expired_at is None

    def test_set_tracing_refuses_days_below_one(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        send = mocker.patch("hsml.core.serving_api.ServingApi._set_tracing")

        with pytest.raises(ValueError):
            d.set_tracing(duration_days=0)
        send.assert_not_called()

    # delete_traces

    def test_delete_traces_repeats_batches_until_none_are_left(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        send = mocker.patch(
            "hsml.core.serving_api.ServingApi._delete_traces",
            side_effect=[500, 500, 7, 0],
        )

        deleted = d.delete_traces(
            until_datetime=datetime.datetime(2026, 10, 28), batch_size=500
        )

        assert deleted == 1007
        assert send.call_count == 4
        send.assert_called_with(d, 1793145600000, 500)

    def test_delete_traces_deletes_all_without_a_date(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        send = mocker.patch(
            "hsml.core.serving_api.ServingApi._delete_traces", return_value=0
        )

        assert d.delete_traces() == 0
        send.assert_called_once_with(d, None, 1000)

    @pytest.mark.parametrize("batch_size", [0, 10001])
    def test_delete_traces_refuses_a_batch_size_out_of_range(
        self, mocker, backend_fixtures, batch_size
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        send = mocker.patch("hsml.core.serving_api.ServingApi._delete_traces")

        with pytest.raises(ValueError):
            d.delete_traces(batch_size=batch_size)
        send.assert_not_called()

    # start

    def test_start_default(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_start = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._start"
        )

        # Act
        d.start()

        # Assert
        mock_serving_engine_start.assert_called_once_with(d, await_status=600)

    def test_start(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_start = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._start"
        )

        # Act
        await_running = 600
        d.start(await_running=await_running)

        # Assert
        mock_serving_engine_start.assert_called_once_with(d, await_status=await_running)

    # stop

    def test_stop_default(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_stop = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._stop"
        )

        # Act
        d.stop()

        # Assert
        mock_serving_engine_stop.assert_called_once_with(d, await_status=600)

    def test_stop(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_start = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._stop"
        )

        # Act
        await_stopped = 600
        d.stop(await_stopped=await_stopped)

        # Assert
        mock_serving_engine_start.assert_called_once_with(d, await_status=await_stopped)

    # restart

    def test_restart_when_running(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hsml.deployment.Deployment.is_stopped", return_value=False)
        mock_stop = mocker.patch("hsml.deployment.Deployment.stop")
        mock_start = mocker.patch("hsml.deployment.Deployment.start")

        # Act
        d.restart()

        # Assert
        mock_stop.assert_called_once_with(await_stopped=600)
        mock_start.assert_called_once_with(await_running=600)

    def test_restart_when_stopped_starts_in_place(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hsml.deployment.Deployment.is_stopped", return_value=True)
        mock_stop = mocker.patch("hsml.deployment.Deployment.stop")
        mock_start = mocker.patch("hsml.deployment.Deployment.start")

        # Act
        d.restart()

        # Assert
        mock_stop.assert_not_called()
        mock_start.assert_called_once_with(await_running=600)

    def test_restart_passes_custom_awaits(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hsml.deployment.Deployment.is_stopped", return_value=False)
        mock_stop = mocker.patch("hsml.deployment.Deployment.stop")
        mock_start = mocker.patch("hsml.deployment.Deployment.start")

        # Act
        d.restart(await_stopped=42, await_running=137)

        # Assert
        mock_stop.assert_called_once_with(await_stopped=42)
        mock_start.assert_called_once_with(await_running=137)

    # delete

    def test_delete_default(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_delete = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._delete"
        )

        # Act
        d.delete()

        # Assert
        mock_serving_engine_delete.assert_called_once_with(d, False)

    def test_delete(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_delete = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._delete"
        )

        # Act
        force = True
        d.delete(force=force)

        # Assert
        mock_serving_engine_delete.assert_called_once_with(d, force)

    # get state

    def test_get_state(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_get_state = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_state"
        )

        # Act
        d.get_state()

        # Assert
        mock_serving_engine_get_state.assert_called_once_with(d)

    # status

    # - is created

    def test_is_created_false(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_state",
            return_value=MockPredictorState(PREDICTOR_STATE.STATUS_CREATING),
        )

        # Act
        is_created = d.is_created()

        # Assert
        assert not is_created

    def test_is_created_true(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            PREDICTOR_STATE.STATUS_CREATED,
            PREDICTOR_STATE.STATUS_FAILED,
            PREDICTOR_STATE.STATUS_IDLE,
            PREDICTOR_STATE.STATUS_RUNNING,
            PREDICTOR_STATE.STATUS_STARTING,
            PREDICTOR_STATE.STATUS_STOPPED,
            PREDICTOR_STATE.STATUS_STOPPING,
            PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert d.is_created()

    # is running

    def test_is_running_true(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_state",
            return_value=MockPredictorState(PREDICTOR_STATE.STATUS_RUNNING),
        )

        # Act and Assert
        assert d.is_running()

    def test_is_running_false(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            PREDICTOR_STATE.STATUS_CREATED,
            PREDICTOR_STATE.STATUS_CREATING,
            PREDICTOR_STATE.STATUS_FAILED,
            PREDICTOR_STATE.STATUS_IDLE,
            PREDICTOR_STATE.STATUS_STARTING,
            # PREDICTOR_STATE.STATUS_RUNNING,
            PREDICTOR_STATE.STATUS_STOPPED,
            PREDICTOR_STATE.STATUS_STOPPING,
            PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert not d.is_running(or_idle=False, or_updating=False)

    def test_is_running_or_idle_true(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            PREDICTOR_STATE.STATUS_IDLE,
            PREDICTOR_STATE.STATUS_RUNNING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert d.is_running(or_idle=True)

    def test_is_running_or_idle_false(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            PREDICTOR_STATE.STATUS_CREATED,
            PREDICTOR_STATE.STATUS_CREATING,
            PREDICTOR_STATE.STATUS_FAILED,
            # PREDICTOR_STATE.STATUS_IDLE,
            PREDICTOR_STATE.STATUS_STARTING,
            # PREDICTOR_STATE.STATUS_RUNNING,
            PREDICTOR_STATE.STATUS_STOPPED,
            PREDICTOR_STATE.STATUS_STOPPING,
            PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert not d.is_running(or_idle=True, or_updating=False)

    def test_is_running_or_updating_true(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            # PREDICTOR_STATE.STATUS_CREATED,
            # PREDICTOR_STATE.STATUS_CREATING,
            # PREDICTOR_STATE.STATUS_FAILED,
            # PREDICTOR_STATE.STATUS_IDLE,
            # PREDICTOR_STATE.STATUS_STARTING,
            PREDICTOR_STATE.STATUS_RUNNING,
            # PREDICTOR_STATE.STATUS_STOPPED,
            # PREDICTOR_STATE.STATUS_STOPPING,
            PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert d.is_running(or_updating=True)

    def test_is_running_or_updating_false(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            PREDICTOR_STATE.STATUS_CREATED,
            PREDICTOR_STATE.STATUS_CREATING,
            PREDICTOR_STATE.STATUS_FAILED,
            PREDICTOR_STATE.STATUS_IDLE,
            PREDICTOR_STATE.STATUS_STARTING,
            # PREDICTOR_STATE.STATUS_RUNNING,
            PREDICTOR_STATE.STATUS_STOPPED,
            PREDICTOR_STATE.STATUS_STOPPING,
            # PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert not d.is_running(or_idle=False, or_updating=True)

    # - is stopped

    def test_is_stopped_true(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_state",
            return_value=MockPredictorState(PREDICTOR_STATE.STATUS_STOPPED),
        )

        # Act and Assert
        assert d.is_stopped()

    def test_is_stopped_false(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            PREDICTOR_STATE.STATUS_CREATED,
            PREDICTOR_STATE.STATUS_CREATING,
            PREDICTOR_STATE.STATUS_FAILED,
            PREDICTOR_STATE.STATUS_IDLE,
            PREDICTOR_STATE.STATUS_STARTING,
            PREDICTOR_STATE.STATUS_RUNNING,
            # PREDICTOR_STATE.STATUS_STOPPED,
            PREDICTOR_STATE.STATUS_STOPPING,
            PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert not d.is_stopped(or_created=False)

    def test_is_stopped_or_created_true(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            PREDICTOR_STATE.STATUS_CREATED,
            PREDICTOR_STATE.STATUS_CREATING,
            # PREDICTOR_STATE.STATUS_FAILED,
            # PREDICTOR_STATE.STATUS_IDLE,
            # PREDICTOR_STATE.STATUS_STARTING,
            # PREDICTOR_STATE.STATUS_RUNNING,
            PREDICTOR_STATE.STATUS_STOPPED,
            # PREDICTOR_STATE.STATUS_STOPPING,
            # PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert d.is_stopped(or_created=True)

    def test_is_stopped_or_created_false(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockPredictorState:
            def __init__(self, status):
                self.status = status

        valid_statuses = [
            # PREDICTOR_STATE.STATUS_CREATED,
            # PREDICTOR_STATE.STATUS_CREATING,
            PREDICTOR_STATE.STATUS_FAILED,
            PREDICTOR_STATE.STATUS_IDLE,
            PREDICTOR_STATE.STATUS_STARTING,
            PREDICTOR_STATE.STATUS_RUNNING,
            # PREDICTOR_STATE.STATUS_STOPPED,
            PREDICTOR_STATE.STATUS_STOPPING,
            PREDICTOR_STATE.STATUS_UPDATING,
        ]

        for valid_status in valid_statuses:
            mocker.patch(
                "hsml.engine.serving_engine.ServingEngine._get_state",
                return_value=MockPredictorState(valid_status),
            )

            # Act and Assert
            assert not d.is_stopped(or_created=True)

    # model server

    def test_model_server_is_read_only(self, mocker, backend_fixtures):
        # Arrange: the predictor derives it from the model framework and has no setter.
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        # Act + Assert
        with pytest.raises(AttributeError):
            d.model_server = "TRITON"
        assert d.model_server == p.model_server

    # predict

    def test_predict(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_predict = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._predict"
        )

        # Act
        d.predict("data", "inputs")

        # Assert
        mock_serving_engine_predict.assert_called_once_with(
            d, "data", "inputs", validate=True, outputs=None
        )

    # download artifact

    def test_download_artifact(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_serving_engine_download_artifact_files = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._download_artifact_files"
        )

        # Act
        d.download_artifact_files()

        # Assert
        mock_serving_engine_download_artifact_files.assert_called_once_with(
            d, local_path=None
        )

    # get logs

    def test_get_logs_default(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_util_get_members = mocker.patch(
            "hopsworks_common.util._get_members", return_value=["predictor"]
        )
        mock_print = mocker.patch("builtins.print")

        class MockLogs:
            instance_name = "instance_name"
            content = "content"

        mock_logs = [MockLogs()]
        mock_serving_get_logs = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_logs",
            return_value=mock_logs,
        )

        # Act
        d.get_logs()

        # Assert
        mock_util_get_members.assert_called_once()
        mock_serving_get_logs.assert_called_once_with(d, "predictor", 10)
        assert mock_print.call_count == len(mock_logs)

    def test_get_logs_component_valid(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_util_get_members = mocker.patch(
            "hopsworks_common.util._get_members", return_value=["valid"]
        )
        mock_print = mocker.patch("builtins.print")

        class MockLogs:
            instance_name = "instance_name"
            content = "content"

        mock_logs = [MockLogs()]
        mock_serving_get_logs = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_logs",
            return_value=mock_logs,
        )

        # Act
        d.get_logs(component="valid")

        # Assert
        mock_util_get_members.assert_called_once()
        mock_serving_get_logs.assert_called_once_with(d, "valid", 10)
        assert mock_print.call_count == len(mock_logs)

    def test_get_logs_component_invalid(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        # Act
        with pytest.raises(ValueError) as e_info:
            d.get_logs(component="invalid")

        # Assert
        assert "is not valid" in str(e_info.value)

    def test_get_logs_tail(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_util_get_members = mocker.patch(
            "hopsworks_common.util._get_members", return_value=["predictor"]
        )
        mock_print = mocker.patch("builtins.print")

        class MockLogs:
            instance_name = "instance_name"
            content = "content"

        mock_logs = [MockLogs()]
        mock_serving_get_logs = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_logs",
            return_value=mock_logs,
        )

        # Act
        d.get_logs(tail=40)

        # Assert
        mock_util_get_members.assert_called_once()
        mock_serving_get_logs.assert_called_once_with(d, "predictor", 40)
        assert mock_print.call_count == len(mock_logs)

    def test_get_logs_no_logs(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_util_get_members = mocker.patch(
            "hopsworks_common.util._get_members", return_value=["predictor"]
        )
        mock_print = mocker.patch("builtins.print")

        mock_serving_get_logs = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_logs",
            return_value=None,
        )

        # Act
        d.get_logs()

        # Assert
        mock_util_get_members.assert_called_once()
        mock_serving_get_logs.assert_called_once_with(d, "predictor", 10)
        assert mock_print.call_count == 0

    # read_logs / tail_logs (programmatic, never print)

    def test_tail_logs_kubernetes_recovers_from_a_capped_cursor_second(
        self, mocker, backend_fixtures
    ):
        """A second holding more than one read's budget used to stall for ever.

        The kubelet filters ``since`` by whole seconds, so a resume re-reads the
        cursor's second. When that second exceeds the byte budget every read
        returns the same capped prefix, the cursor cannot advance, and the
        generator polled it indefinitely: the line in the next second was never
        delivered. Recovery abandons the cursor and reports the gap.
        """
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])

        capped = (
            "\n".join(f"2026-09-08T10:00:00.{i:09d}Z line-{i}" for i in range(200))
            + "\n"
        )
        # Every resume returns the same capped prefix of the same second.
        stalled = [self._make_chunk(content=capped, truncated=True)]
        # After the reseed the fresh tail finally reaches the next second.
        recovered = [
            self._make_chunk(content="2026-09-08T10:00:01.000000000Z next-second\n")
        ]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[stalled, stalled, stalled, recovered],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 2.0, 3.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        joined = "\n".join(chunks)
        assert "line-0" in joined
        # The stall was reported rather than passed off as a continuation.
        assert "lines skipped" in joined
        # And the read past the capped second was actually delivered.
        assert "next-second" in joined

    def test_tail_logs_kubernetes_stops_reseeding_after_the_budget(
        self, mocker, backend_fixtures
    ):
        """A reseed re-delivers lines already seen, which is not progress.

        Counting it as progress reset the recovery budget on every reseed, so
        the advertised cap never applied and an unrecoverable log was reseeded
        for as long as it was polled.
        """
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])

        capped = (
            "\n".join(f"2026-09-08T10:00:00.{i:09d}Z line-{i}" for i in range(200))
            + "\n"
        )
        stalled = [self._make_chunk(content=capped, truncated=True)]
        polls = 21
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[stalled] * polls,
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        # One call sets the deadline, then one per poll; the last one trips it,
        # so the generator makes exactly `polls` reads and stops.
        monot.side_effect = [0.0] + [0.1] * (polls - 1) + [99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        gaps = "\n".join(chunks).count("lines skipped")
        assert gaps <= 2, f"reseeded {gaps} times, past the budget of 2"

    def test_tail_logs_kubernetes_reseed_actually_requests_a_fresh_tail(
        self, mocker, backend_fixtures
    ):
        """Dropping the cursor is not a jump to the newest output.

        With any cursor left, or a resolved ``since``, the next read is still
        bounded by that instant and returns the same capped prefix: the gap
        notice claimed a jump that never happened and the generator stayed
        stuck. The reseed has to make the next request a tail read.
        """
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])

        capped = (
            "\n".join(f"2026-09-09T10:00:00.{i:09d}Z line-{i}" for i in range(200))
            + "\n"
        )
        since_values = []

        def respond(*args, **kwargs):
            since_values.append(kwargs.get("since"))
            if kwargs.get("since") is None:
                # The fresh tail: what the kubelet returns with no since bound.
                return [
                    self._make_chunk(
                        content="2026-09-09T10:05:00.000000000Z newest-output\n"
                    )
                ]
            return [self._make_chunk(content=capped, truncated=True)]

        mocker.patch("hsml.core.serving_api.ServingApi._get_logs", side_effect=respond)
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0] + [0.1] * 8 + [99.0]

        # The default since resolves to "now", which is exactly the case that
        # kept the reseed since-bounded.
        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0))

        joined = "\n".join(chunks)
        assert "lines skipped" in joined
        # The claim in the notice has to be true: a request with no since bound.
        assert None in since_values[1:], (
            f"no fresh-tail request was made: {since_values}"
        )
        assert "newest-output" in joined

    def test_tail_logs_kubernetes_holds_back_a_byte_cut_trailing_line(
        self, mocker, backend_fixtures
    ):
        """A response cut mid-line must not commit that line to the cursor.

        Emitting the fragment recorded its timestamp, so the complete line came
        back on the next read and was discarded as already delivered. The tail
        of the line was then lost with no marker.
        """
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])

        first = [
            self._make_chunk(
                content=(
                    "2026-09-09T10:00:00.000000001Z previous-second\n"
                    "2026-09-09T10:00:01.000000001Z message-cut-in-mi"
                ),
                truncated=True,
            )
        ]
        second = [
            self._make_chunk(
                content=(
                    "2026-09-09T10:00:01.000000001Z message-cut-in-middle\n"
                    "2026-09-09T10:00:02.000000001Z next-line\n"
                )
            )
        ]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs", side_effect=[first, second]
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 0.1, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))
        joined = "\n".join(chunks)

        assert "previous-second" in joined
        # The fragment is never delivered on its own.
        assert "message-cut-in-mi\n" not in joined
        assert not joined.endswith("message-cut-in-mi")
        # The complete line arrives instead, and the stream carries on.
        assert "message-cut-in-middle" in joined
        assert "next-line" in joined

    def _make_chunk(
        self,
        instance_name="i-0",
        content="line\n",
        timestamp=None,
        doc_id=None,
        truncated=False,
        skipped=False,
        read_failed=False,
        pod_uid=None,
        restart_count=None,
    ):
        # Pure Python stand-in for DeployableComponentLogs — only the
        # attributes the engine touches are needed.
        from types import SimpleNamespace

        return SimpleNamespace(
            instance_name=instance_name,
            content=content,
            timestamp=timestamp,
            doc_id=doc_id,
            truncated=truncated,
            skipped=skipped,
            read_failed=read_failed,
            pod_uid=pod_uid,
            restart_count=restart_count,
        )

    def test_read_logs_returns_string_no_capsys_output(
        self, mocker, backend_fixtures, capsys
    ):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        chunks = [
            self._make_chunk(content="hello\n"),
            self._make_chunk(content="world"),
        ]
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs", return_value=chunks
        )

        # Act
        out = d.read_logs(tail=50)
        captured = capsys.readouterr()

        # Assert
        assert isinstance(out, str)
        assert "hello\n" in out and "world\n" in out  # trailing \n auto-added
        assert captured.out == "" and captured.err == ""
        mock_api.assert_called_once()

    def test_read_logs_forwards_source_and_time_window_to_api(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs", return_value=[]
        )

        d.read_logs(
            tail=200,
            source="kubernetes",
            since="2026-05-08T00:00:00Z",
            until="2026-05-08T01:00:00Z",
            pod="my-pod-0",
        )

        # All optional params land in the API call as kwargs.
        kwargs = mock_api.call_args.kwargs
        assert kwargs["source"] == "kubernetes"
        assert kwargs["since"] == "2026-05-08T00:00:00Z"
        assert kwargs["until"] == "2026-05-08T01:00:00Z"
        assert kwargs["pod"] == "my-pod-0"
        # tail goes through positionally per ServingApi._get_logs signature.
        assert mock_api.call_args.args[2] == 200

    def test_read_logs_defaults_to_kubernetes_source(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs", return_value=[]
        )

        d.read_logs()

        assert mock_api.call_args.kwargs["source"] == "kubernetes"

    def test_read_logs_opensearch_source_warns_deprecation(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs", return_value=[]
        )

        with pytest.warns(DeprecationWarning, match="opensearch"):
            d.read_logs(source="opensearch")

        # The deprecated value is still forwarded for old backends.
        assert mock_api.call_args.kwargs["source"] == "opensearch"

    def test_read_logs_multiple_instances_get_block_headers(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            return_value=[
                self._make_chunk(instance_name="pod-A", content="a1\n"),
                self._make_chunk(instance_name="pod-B", content="b1\n"),
            ],
        )

        out = d.read_logs()

        # Block headers separate the two instances; single-instance reads
        # would not include any header.
        assert "==> pod-A <==" in out and "==> pod-B <==" in out

    def test_tail_logs_yields_only_new_chunks_dedup_doc_id(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # First poll: two new entries. Second poll: doc_id "x1" already
        # seen, doc_id "x3" is new → only "x3" should be yielded.
        first = [
            self._make_chunk(
                content="a\n", timestamp="2026-05-08T00:00:01Z", doc_id="x1"
            ),
            self._make_chunk(
                content="b\n", timestamp="2026-05-08T00:00:02Z", doc_id="x2"
            ),
        ]
        second = [
            self._make_chunk(
                content="a\n", timestamp="2026-05-08T00:00:01Z", doc_id="x1"
            ),
            self._make_chunk(
                content="c\n", timestamp="2026-05-08T00:00:03Z", doc_id="x3"
            ),
        ]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second, []],
        )
        # No real sleeps in the test.
        mocker.patch("time.sleep")
        # Stop after a short wall clock so the test is deterministic.
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 0.5, 1.0, 99.0, 99.0]

        gen = d.tail_logs(timeout=10.0, since=None)
        first_chunk = next(gen)
        second_chunk = next(gen)
        # third call to get_logs returns [] → generator should exit on
        # timeout (monot side_effect drives it past the deadline).
        with pytest.raises(StopIteration):
            next(gen)

        assert "a\n" in first_chunk and "b\n" in first_chunk
        # On the second poll only the new entry (x3) appears.
        assert second_chunk.strip() == "c"

    def test_tail_logs_dedup_overlap_for_kubernetes_source(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # No timestamp / doc_id → the engine dedups each pod's tail window
        # by overlapping it with the previous poll's window.
        first = [self._make_chunk(content="boot\n")]
        second = [self._make_chunk(content="boot\nready\n")]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 0.5, 99.0, 99.0]

        gen = d.tail_logs(source="kubernetes", timeout=10.0, since=None)
        first_chunk = next(gen)
        second_chunk = next(gen)

        assert first_chunk == "boot\n"
        # First poll already covered "boot"; second poll only yields "ready".
        assert second_chunk == "ready\n"

    def test_tail_logs_kubernetes_dedup_with_real_log_chunks(
        self, mocker, backend_fixtures
    ):
        from hsml.deployable_component_logs import DeployableComponentLogs

        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # Real DTO objects: ``content`` is a read-only property, so the
        # engine must build new chunks rather than mutate the fetched ones.
        first = [DeployableComponentLogs(instance_name="pod-A", content="a1\na2\n")]
        second = [DeployableComponentLogs(instance_name="pod-A", content="a2\na3\n")]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        assert chunks == ["a1\na2\n", "a3\n"]

    def test_tail_logs_kubernetes_rolling_window_emits_one_line_per_poll(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # A 200-line tail window advancing by exactly one line per poll: only
        # the single new line may be emitted, not the re-fetched window.
        window = 200

        def snapshot(start):
            lines = [f"line-{i}" for i in range(start, start + window)]
            return [self._make_chunk(content="\n".join(lines) + "\n")]

        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[snapshot(0), snapshot(1), snapshot(2)],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 2.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        assert len(chunks) == 3
        assert len(chunks[0].splitlines()) == window
        assert chunks[1] == f"line-{window}\n"
        assert chunks[2] == f"line-{window + 1}\n"

    def test_tail_logs_kubernetes_no_overlap_emits_full_snapshot(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # Fast rotation between polls: no line of the previous window
        # remains, so the whole new window is emitted.
        first = [self._make_chunk(content="a1\na2\na3\n")]
        second = [self._make_chunk(content="b1\nb2\nb3\n")]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        assert chunks == ["a1\na2\na3\n", "b1\nb2\nb3\n"]

    def test_tail_logs_kubernetes_dedups_per_pod_independently(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # pod-A advances by one line while pod-B is unchanged: only pod-A's
        # new line may be emitted on the second poll.
        first = [
            self._make_chunk(instance_name="pod-A", content="a1\na2\n"),
            self._make_chunk(instance_name="pod-B", content="b1\nb2\n"),
        ]
        second = [
            self._make_chunk(instance_name="pod-A", content="a2\na3\n"),
            self._make_chunk(instance_name="pod-B", content="b1\nb2\n"),
        ]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        assert len(chunks) == 2
        assert "==> pod-A <==" in chunks[0] and "==> pod-B <==" in chunks[0]
        # Second poll: pod-B contributed nothing, so no block headers.
        assert chunks[1] == "a3\n"

    def test_tail_logs_kubernetes_cursor_advances_and_strips_timestamps(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # A new backend honoring since + timestamps: the second poll re-sends
        # the whole second the cursor sits in (kubelet sinceTime is
        # second-granular), and the client-side cursor must drop that overlap.
        first = [
            self._make_chunk(
                content=(
                    "2026-08-07T10:00:01.100000000Z boot\n"
                    "2026-08-07T10:00:01.200000000Z ready\n"
                )
            )
        ]
        second = [
            self._make_chunk(
                content=(
                    "2026-08-07T10:00:01.200000000Z ready\n"
                    "2026-08-07T10:00:02.000000000Z serving\n"
                )
            )
        ]
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        assert chunks == ["boot\nready\n", "serving\n"]
        assert mock_api.call_args_list[0].kwargs["timestamps"] is True
        # The second poll resumes from the newest timestamp of the first, so
        # polling can never stall on a fixed prefix and never re-transfers
        # the whole history.
        assert (
            mock_api.call_args_list[1].kwargs["since"]
            == "2026-08-07T10:00:01.200000000Z"
        )

    def test_tail_logs_kubernetes_cursor_tracks_pods_independently(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        first = [
            self._make_chunk(
                instance_name="pod-A", content="2026-08-07T10:00:05.000000000Z a1\n"
            ),
            self._make_chunk(
                instance_name="pod-B", content="2026-08-07T10:00:01.000000000Z b1\n"
            ),
        ]
        second = [
            # since is the earliest cursor across pods (pod-B's), so pod-A
            # gets its own line re-sent and must trim it locally.
            self._make_chunk(
                instance_name="pod-A",
                content=(
                    "2026-08-07T10:00:05.000000000Z a1\n"
                    "2026-08-07T10:00:06.000000000Z a2\n"
                ),
            ),
            self._make_chunk(
                instance_name="pod-B", content="2026-08-07T10:00:01.000000000Z b1\n"
            ),
        ]
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        assert len(chunks) == 2
        assert "a1" in chunks[0] and "b1" in chunks[0]
        assert chunks[1] == "a2\n"
        assert (
            mock_api.call_args_list[1].kwargs["since"]
            == "2026-08-07T10:00:01.000000000Z"
        )

    def test_tail_logs_kubernetes_equal_timestamps_are_not_dropped(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # A coarse-clock runtime emits several lines per timestamp. The second
        # poll re-sends the cursor second with one more line at the SAME
        # timestamp; a timestamp-only cursor would drop it forever.
        first = [self._make_chunk(content="2026-08-07T10:00:01Z a\n")]
        second = [
            self._make_chunk(
                content=("2026-08-07T10:00:01Z a\n2026-08-07T10:00:01Z b\n")
            )
        ]
        mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 99.0]

        chunks = list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        assert chunks == ["a\n", "b\n"]

    def test_tail_logs_kubernetes_prunes_cursors_of_disappeared_pods(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        # pod-B terminates after the first poll. Its stale cursor must not keep
        # pinning since, or every later poll re-transfers pod-A's history.
        first = [
            self._make_chunk(
                instance_name="pod-A", content="2026-08-07T10:00:09Z a1\n"
            ),
            self._make_chunk(
                instance_name="pod-B", content="2026-08-07T10:00:01Z b1\n"
            ),
        ]
        second = [
            self._make_chunk(
                instance_name="pod-A", content="2026-08-07T10:00:10Z a2\n"
            ),
        ]
        third = [
            self._make_chunk(
                instance_name="pod-A", content="2026-08-07T10:00:11Z a3\n"
            ),
        ]
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs",
            side_effect=[first, second, third],
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 1.0, 2.0, 99.0]

        list(d.tail_logs(source="kubernetes", timeout=10.0, since=None))

        # Second poll still resumes from pod-B's cursor (it was present last
        # poll); by the third poll pod-B is pruned and since follows pod-A.
        assert mock_api.call_args_list[1].kwargs["since"] == "2026-08-07T10:00:01Z"
        assert mock_api.call_args_list[2].kwargs["since"] == "2026-08-07T10:00:10Z"

    def test_tail_logs_forwards_the_pod_filter(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs", return_value=[]
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 99.0]

        list(d.tail_logs(timeout=10.0, since=None, pod="pod-7"))

        assert mock_api.call_args.kwargs["pod"] == "pod-7"

    def test_tail_logs_defaults_to_kubernetes_source(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mock_api = mocker.patch(
            "hsml.core.serving_api.ServingApi._get_logs", return_value=[]
        )
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 99.0]

        assert list(d.tail_logs(timeout=10.0, since=None)) == []

        assert mock_api.call_args.kwargs["source"] == "kubernetes"

    def test_tail_logs_opensearch_source_warns_deprecation(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mocker.patch("hsml.core.serving_api.ServingApi._get_logs", return_value=[])
        mocker.patch("time.sleep")
        monot = mocker.patch("time.monotonic")
        monot.side_effect = [0.0, 99.0]

        with pytest.warns(DeprecationWarning, match="opensearch"):
            list(d.tail_logs(source="opensearch", timeout=10.0, since=None))

    def test_tail_logs_stops_on_status(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])
        mocker.patch("hsml.core.serving_api.ServingApi._get_logs", return_value=[])
        # First state probe returns Running, second returns Stopped → loop exits.
        states = [
            mocker.MagicMock(status="Running"),
            mocker.MagicMock(status="Stopped"),
        ]
        mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_state",
            side_effect=states,
        )
        mocker.patch("time.sleep")
        # No timeout: the only exit path is stop_on_status.
        chunks = list(d.tail_logs(stop_on_status="Stopped", since=None))
        assert chunks == []

    def test_get_logs_legacy_still_prints(self, mocker, backend_fixtures, capsys):
        # Belt-and-braces: confirm the legacy method is still side-effect-y so
        # users who depend on its print behaviour are not silently broken.
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch("hopsworks_common.util._get_members", return_value=["predictor"])

        class MockLog:
            def __repr__(self):
                return "[mock log line]"

        mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._get_logs",
            return_value=[MockLog()],
        )

        ret = d.get_logs()
        captured = capsys.readouterr()

        assert ret is None
        assert "[mock log line]" in captured.out

    # download logs (HopsFS archives written at deployment stop/delete)

    def _make_inode(self, path, is_dir=False):
        from types import SimpleNamespace

        return SimpleNamespace(path=path, dir=is_dir)

    def _mock_archive_listing(self, mocker, d, file_names):
        archives_dir = f"/Projects/demo/Logs/Serving/{d.name}"
        inodes = [self._make_inode(f"{archives_dir}/{f}") for f in file_names]
        mocker.patch(
            "hopsworks_common.core.dataset_api.DatasetApi.exists",
            return_value=True,
        )
        mock_list = mocker.patch(
            "hopsworks_common.core.dataset_api.DatasetApi._list_dataset_path",
            return_value=(len(inodes), inodes),
        )
        mock_download = mocker.patch(
            "hopsworks_common.core.dataset_api.DatasetApi.download",
            side_effect=lambda path, local_path, overwrite=False: os.path.join(
                local_path, os.path.basename(path)
            ),
        )
        return mock_list, mock_download

    def test_download_logs_downloads_all_archives(
        self, mocker, backend_fixtures, tmp_path
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        file_names = [
            "20260601-120000_pod-a_predictor.log",
            "20260601-120000_pod-a_predictor.previous.log",
            "20260530-080000_pod-b_predictor.log",
        ]
        mock_list, mock_download = self._mock_archive_listing(mocker, d, file_names)

        local_paths = d.download_logs(path=str(tmp_path))

        # The listing targets the deployment's archive directory in the
        # project's Logs dataset.
        assert mock_list.call_args.args[0] == f"Logs/Serving/{d.name}"
        assert mock_download.call_count == 3
        # Project-relative, not the absolute inode path: download() interpolates the path into the
        # request, so an absolute one produces a //Projects/... segment.
        downloaded = [c.args[0] for c in mock_download.call_args_list]
        assert downloaded == [f"Logs/Serving/{d.name}/{f}" for f in file_names]
        assert not any(pth.startswith("/") for pth in downloaded)
        assert [os.path.basename(lp) for lp in local_paths] == file_names
        assert all(lp.startswith(str(tmp_path)) for lp in local_paths)

    def test_download_logs_latest_only_downloads_most_recent_stop(
        self, mocker, backend_fixtures, tmp_path
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        file_names = [
            "20260601-120000_pod-a_predictor.log",
            "20260601-120000_pod-a_predictor.previous.log",
            "20260530-080000_pod-b_predictor.log",
        ]
        _, mock_download = self._mock_archive_listing(mocker, d, file_names)

        local_paths = d.download_logs(path=str(tmp_path), latest=True)

        # Only the files of the most recent stop timestamp prefix.
        assert [os.path.basename(lp) for lp in local_paths] == [
            "20260601-120000_pod-a_predictor.log",
            "20260601-120000_pod-a_predictor.previous.log",
        ]

    def test_download_logs_latest_keeps_both_streams_of_a_split_run(
        self, mocker, backend_fixtures, tmp_path
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        # Since 5.3 a run archives stdout and stderr separately under a run id; two pods stopped in
        # the same second, and an older interleaved archive of a previous run sits next to them.
        file_names = [
            "20260601-120000.a1b2c3d4_pod-a_predictor.stdout.log",
            "20260601-120000.a1b2c3d4_pod-a_predictor.stderr.log",
            "20260601-120000.0f0f0f0f_pod-b_predictor.stderr.log",
            "20260530-080000_pod-c_predictor.log",
        ]
        _, mock_download = self._mock_archive_listing(mocker, d, file_names)

        local_paths = d.download_logs(path=str(tmp_path), latest=True)

        # The most recent stop, every run of that second, each run whole.
        assert [os.path.basename(lp) for lp in local_paths] == [
            "20260601-120000.a1b2c3d4_pod-a_predictor.stdout.log",
            "20260601-120000.a1b2c3d4_pod-a_predictor.stderr.log",
            "20260601-120000.0f0f0f0f_pod-b_predictor.stderr.log",
        ]
        assert mock_download.call_count == 3

    def test_download_logs_raises_when_no_archives(
        self, mocker, backend_fixtures, tmp_path
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_list, mock_download = self._mock_archive_listing(mocker, d, [])

        with pytest.raises(ModelServingException, match="No archived logs"):
            d.download_logs(path=str(tmp_path))
        mock_download.assert_not_called()

    def test_download_logs_raises_when_archive_dir_missing(
        self, mocker, backend_fixtures, tmp_path
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch(
            "hopsworks_common.core.dataset_api.DatasetApi.exists",
            return_value=False,
        )
        mock_list = mocker.patch(
            "hopsworks_common.core.dataset_api.DatasetApi._list_dataset_path"
        )

        with pytest.raises(ModelServingException, match="No archived logs"):
            d.download_logs(path=str(tmp_path))
        mock_list.assert_not_called()

    # get url

    def test_get_url(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        class MockClient:
            _project_id = "project_id"

        mock_client = MockClient()
        path = "/p/" + str(mock_client._project_id) + "/deployments/" + str(d.id)

        mock_util_get_hostname_replaced_url = mocker.patch(
            "hopsworks_common.util._get_hostname_replaced_url", return_value="url"
        )
        mock_client_get_instance = mocker.patch(
            "hopsworks_common.client._get_instance", return_value=mock_client
        )

        # Act
        url = d.get_url()

        # Assert
        assert url == "url"
        mock_util_get_hostname_replaced_url.assert_called_once_with(path)
        mock_client_get_instance.assert_called_once()

    # get endpoint url

    def test_get_endpoint_url_delegates_to_predictor(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_predictor_get_endpoint_url = mocker.patch.object(
            p, "get_endpoint_url", return_value="https://example.com/v1/project/name"
        )

        # Act
        url = d.get_endpoint_url()

        # Assert
        assert url == "https://example.com/v1/project/name"
        mock_predictor_get_endpoint_url.assert_called_once()

    # get openai url

    def test_get_openai_url_delegates_to_predictor(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_predictor_get_openai_url = mocker.patch.object(
            p,
            "get_openai_url",
            return_value="https://example.com/v1/project/name/v1",
        )

        # Act
        url = d.get_openai_url()

        # Assert
        assert url == "https://example.com/v1/project/name/v1"
        mock_predictor_get_openai_url.assert_called_once()

    # get anthropic url

    def test_get_anthropic_url_drops_the_trailing_v1(self, mocker, backend_fixtures):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch.object(
            p, "get_openai_url", return_value="https://example.com/v1/ns/depl/v1"
        )

        assert d.get_anthropic_url() == "https://example.com/v1/ns/depl"

    def test_get_anthropic_url_is_none_when_there_is_no_openai_url(
        self, mocker, backend_fixtures
    ):
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch.object(p, "get_openai_url", return_value=None)

        assert d.get_anthropic_url() is None

    # get openai client

    def test_get_openai_client_uses_the_deployment_url(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch.object(
            p, "get_openai_url", return_value="https://example.com/v1/ns/depl/v1"
        )
        build = mocker.patch("hsml.deployment._build_openai_client")

        # Act
        result = d.get_openai_client(timeout=3)

        # Assert
        build.assert_called_once_with("https://example.com/v1/ns/depl/v1", timeout=3)
        assert result is build.return_value

    def test_get_openai_client_raises_when_there_is_no_url(
        self, mocker, backend_fixtures
    ):
        # Arrange: non-vLLM deployments have no OpenAI-compatible URL.
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mocker.patch.object(p, "get_openai_url", return_value=None)
        build = mocker.patch("hsml.deployment._build_openai_client")

        # Act / Assert
        with pytest.raises(ModelServingException, match="vLLM"):
            d.get_openai_client()
        build.assert_not_called()

    # get inference url

    def test_get_inference_url_delegates_to_predictor(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_predictor_get_inference_url = mocker.patch.object(
            p,
            "get_inference_url",
            return_value="https://example.com/v1/project/name/v1/models/name:predict",
        )

        # Act
        url = d.get_inference_url()

        # Assert
        assert url == "https://example.com/v1/project/name/v1/models/name:predict"
        mock_predictor_get_inference_url.assert_called_once()

    # env vars

    def test_env_vars_proxies_to_predictor(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        assert d.env_vars is None

        # Act
        d.env_vars = {"FOO": "bar"}

        # Assert
        assert d.env_vars == {"FOO": "bar"}
        assert p.env_vars == {"FOO": "bar"}

    def test_env_vars_reflects_predictor_value(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        p.env_vars = {"A": "1"}

        # Act
        d = deployment.Deployment(predictor=p)

        # Assert
        assert d.env_vars == {"A": "1"}

    def test_env_vars_lifecycle_add_change_remove(self, mocker, backend_fixtures):
        # Lifecycle on the Deployment proxy: every assignment must land on the
        # underlying predictor (so save() sends it) and the read-back must
        # mirror it. Mirrors the loadtest's add → override → clear (None) →
        # re-set → clear ({}) sequence.
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)

        d.env_vars = {"FOO": "bar"}
        assert d.env_vars == {"FOO": "bar"}
        assert p.env_vars == {"FOO": "bar"}

        d.env_vars = {"NEW": "1"}
        assert d.env_vars == {"NEW": "1"}
        assert p.env_vars == {"NEW": "1"}

        d.env_vars = None
        assert d.env_vars is None
        assert p.env_vars is None

        d.env_vars = {"AGAIN": "2"}
        assert d.env_vars == {"AGAIN": "2"}
        d.env_vars = {}
        assert d.env_vars == {}
        assert p.env_vars == {}

    # get_monitoring_configs

    def test_get_monitoring_configs_delegates_to_model(self, mocker, backend_fixtures):
        # Arrange
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        d = deployment.Deployment(predictor=p)
        mock_fm_configs = [mocker.Mock(), mocker.Mock()]
        mock_model = mocker.Mock()
        mock_model.get_monitoring_configs.return_value = mock_fm_configs
        mocker.patch.object(d, "get_model", return_value=mock_model)

        # Act
        result = d.get_monitoring_configs()

        # Assert
        assert result == mock_fm_configs
        d.get_model.assert_called_once()
        mock_model.get_monitoring_configs.assert_called_once()

    # inference addressing

    def test_project_namespace_from_the_wire_reaches_the_inference_path(
        self, mocker, backend_fixtures
    ):
        # Arrange: the backend reports the namespace it created the deployment
        # in, and never reports a project name. The client stamps that on
        # afterwards, which is why a deployment parsed on its own has none.
        self._mock_deployment_deserialization(mocker)
        serving_json = self._serving_json(
            backend_fixtures, "loadtest-kserve-0-main-000"
        )

        # Act
        d = deployment.Deployment.from_response_json(serving_json)

        # Assert
        assert d.project_namespace == "loadtest-kserve-0-main-000"
        assert d.project_name is None
        assert serving_api.ServingApi()._get_istio_inference_path(d) == [
            "v1",
            "loadtest-kserve-0-main-000",
            d.name,
            "v1",
            "models",
            f"{d.name}:predict",
        ]

    def test_update_from_response_json_follows_the_namespace(
        self, mocker, backend_fixtures
    ):
        # Arrange
        self._mock_deployment_deserialization(mocker)
        d = deployment.Deployment.from_response_json(
            self._serving_json(backend_fixtures, "old-ns")
        )
        d.project_name = "my_project"  # what ServingApi stamps on

        # Act
        d.update_from_response_json(self._serving_json(backend_fixtures, "new-ns"))

        # Assert
        assert d.project_namespace == "new-ns"
        assert serving_api.ServingApi()._get_istio_inference_path(d)[1] == "new-ns"
        # The refresh re-initializes the predictor, which drops the stamped
        # project name. That is why every ServingApi call that refreshes a
        # deployment stamps it again, and a reason not to address by it.
        assert d.project_name is None

    def test_project_namespace_delegates_to_the_predictor(
        self, mocker, backend_fixtures
    ):
        # Arrange: the path builders read the namespace off a Deployment, while
        # the tests covering them pass a stand-in, so the delegation to the
        # predictor that holds it needs a check of its own.
        p = self._get_dummy_predictor(mocker, backend_fixtures)
        p.project_namespace = "pre-created-ns"
        d = deployment.Deployment(predictor=p)

        # Assert
        assert d.project_namespace == "pre-created-ns"

        # Act
        d.project_namespace = "another-ns"

        # Assert
        assert p.project_namespace == "another-ns"
        assert serving_api.ServingApi()._get_istio_inference_path(
            d, base_only=True
        ) == ["v1", "another-ns", p.name]

    # auxiliary methods

    def _get_dummy_predictor(self, mocker, backend_fixtures):
        p_json = backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
            "items"
        ][0]
        mocker.patch("hsml.predictor.Predictor._validate_serving_tool")
        mocker.patch("hsml.predictor.Predictor._validate_resources")
        mocker.patch("hsml.predictor.Predictor._validate_script_file")
        mocker.patch("hopsworks_common.util._get_obj_from_json")
        return predictor.Predictor(
            id=p_json["id"],
            name=p_json["name"],
            description=p_json["description"],
            version=p_json["version"],
            model_name=p_json["model_name"],
            model_path=p_json["model_path"],
            model_version=p_json["model_version"],
            model_framework=p_json["model_framework"],
            model_server=p_json["model_server"],
        )

    def _mock_deployment_deserialization(self, mocker):
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=[-1],
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required", return_value=False
        )
        mocker.patch("hopsworks_common.client._is_saas_connection", return_value=False)
        mocker.patch("hopsworks_common.client._is_kserve_installed", return_value=True)

    def _serving_json(self, backend_fixtures, project_namespace):
        # camelCase, as the backend sends it: `projectNamespace` is the key that
        # has to survive decamelization to reach `project_namespace`.
        serving_json = humps.camelize(
            copy.deepcopy(
                backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
                    "items"
                ][0]
            )
        )
        serving_json["projectNamespace"] = project_namespace
        return serving_json


class TestDeploymentSchemaAndFeatureView:
    def _deployment(self, mocker, env_vars=None, model_name=None):
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=[-1],
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required", return_value=False
        )
        mocker.patch("hopsworks_common.client._is_saas_connection", return_value=False)
        mocker.patch("hopsworks_common.client._is_kserve_installed", return_value=True)
        p = predictor.Predictor(
            name="dep",
            model_server="PYTHON",
            model_name=model_name,
            model_version=1 if model_name else None,
            script_file="s.py",
            env_vars=env_vars,
        )
        return deployment.Deployment(predictor=p)

    def test_feature_view_identity_from_env_vars(self, mocker):
        d = self._deployment(
            mocker,
            env_vars={
                "SERVING_FEATURE_VIEW_NAME": "fv",
                "SERVING_FEATURE_VIEW_VERSION": "2",
                "SERVING_TRAINING_DATASET_VERSION": "7",
                "SERVING_SCHEMA_ID": "abc",
            },
        )

        assert d.has_feature_view and not d.has_model
        assert (
            d.feature_view_name,
            d.feature_view_version,
            d.training_dataset_version,
        ) == ("fv", 2, 7)
        assert d.schema_id == "abc"
        assert d.get_model() is None

    def test_schema_read_lazily_by_id_and_cached(self, mocker):
        from hsml.deployment_schema import DeploymentSchema

        d = self._deployment(mocker, env_vars={"SERVING_SCHEMA_ID": "abc"})
        schema = DeploymentSchema(serving_keys=["k"])
        read = mocker.patch(
            "hsml.engine.serving_engine.ServingEngine._read_schema", return_value=schema
        )

        assert d.schema is schema
        assert d.schema is schema
        read.assert_called_once()

        d.schema = None
        read.return_value = None
        assert d.schema is None
        assert d.schema is None
        assert read.call_count == 2

    def test_no_schema_without_env_var(self, mocker):
        d = self._deployment(mocker)
        read = mocker.patch("hsml.engine.serving_engine.ServingEngine._read_schema")

        assert d.schema is None
        read.assert_not_called()

    def test_model_deployment_resolves_feature_view_and_td_through_model(self, mocker):
        d = self._deployment(mocker, model_name="m")
        model = mocker.Mock(training_dataset_version=4)
        mocker.patch.object(deployment.Deployment, "get_model", return_value=model)

        assert d.training_dataset_version == 4
        assert d.get_feature_view() is model.get_feature_view.return_value
        model.get_feature_view.assert_called_with(init=False)

    def test_feature_monitoring_delegates_to_logging_feature_group(self, mocker):
        d = self._deployment(
            mocker,
            env_vars={
                "SERVING_FEATURE_VIEW_NAME": "fv",
                "SERVING_FEATURE_VIEW_VERSION": "1",
            },
        )
        fv = mocker.Mock(logging_enabled=True)
        mocker.patch.object(deployment.Deployment, "get_feature_view", return_value=fv)
        logging_fg = fv.feature_logging.get_feature_group.return_value

        assert (
            d.create_feature_monitoring("psi")
            is logging_fg.create_feature_monitoring.return_value
        )
        assert (
            d.get_monitoring_configs()
            is logging_fg.get_feature_monitoring_configs.return_value
        )
        fv.feature_logging.get_feature_group.assert_called_with(transformed=True)
        with pytest.raises(ModelServingException, match="create_feature_monitoring"):
            d.create_model_monitoring("psi")

        fv.logging_enabled = False
        assert d.get_monitoring_configs() == []
        with pytest.raises(ModelServingException, match="without logging enabled"):
            d.create_feature_monitoring("psi")

    def test_model_deployment_refuses_feature_monitoring(self, mocker):
        d = self._deployment(mocker, model_name="m")
        with pytest.raises(ModelServingException, match="create_model_monitoring"):
            d.create_feature_monitoring("psi")

    def test_reinfer_schema(self, mocker):
        from hsml.deployment_schema import DeploymentSchema

        from tests.test_deployment_schema import _fv

        d = self._deployment(
            mocker,
            env_vars={
                "SERVING_FEATURE_VIEW_NAME": "fv",
                "SERVING_FEATURE_VIEW_VERSION": "2",
                "SERVING_TRAINING_DATASET_VERSION": "1",
            },
        )
        d.schema = DeploymentSchema(
            serving_keys=["account_id", "cc_num"],
            passed_features=["amount"],
            output={"kind": "feature_vectors"},
        )
        mocker.patch.object(
            deployment.Deployment, "get_feature_view", return_value=_fv()
        )

        schema = d.reinfer_schema()

        assert [f.name for f in schema.passed_features] == ["amount"]
        assert schema.output["kind"] == "feature_vectors"
        assert schema.inferred is True
        assert d.schema is schema


class TestDeploymentLlmGateway:
    def _deployment(self, mocker):
        mocker.patch("hsml.predictor.Predictor._validate_serving_tool")
        p = predictor.Predictor(
            id=7,
            name="llm",
            model_server=PREDICTOR.MODEL_SERVER_VLLM,
            serving_tool=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        return deployment.Deployment(predictor=p, name="llm")

    def test_defaults_to_on_and_is_omitted_from_to_dict(self, mocker):
        d = self._deployment(mocker)

        assert d.llm_gateway is True
        assert "llmGateway" not in d._predictor.to_dict()

    def test_setter_is_serialized(self, mocker):
        d = self._deployment(mocker)

        d.llm_gateway = False

        assert d.llm_gateway is False
        assert d._predictor.to_dict()["llmGateway"] is False

    def test_read_from_the_backend_json(self, mocker, backend_fixtures):
        p_json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployment_vllm_kserve_vllm_variant"][
                "response"
            ]
        )
        p_json["llmGateway"] = False

        kwargs = predictor.Predictor.extract_fields_from_json(humps.decamelize(p_json))

        assert kwargs["llm_gateway"] is False

    def test_set_llm_gateway_posts_and_updates_the_local_value(self, mocker):
        d = self._deployment(mocker)
        post = mocker.patch.object(d._serving_api, "_set_deployment_llm_gateway")

        d.set_llm_gateway(False)

        post.assert_called_once_with(d, False)
        assert d.llm_gateway is False


class TestDeploymentSharing:
    def _deployment(self, mocker):
        mocker.patch("hsml.predictor.Predictor._validate_serving_tool")
        p = predictor.Predictor(
            id=7,
            name="llm",
            model_server=PREDICTOR.MODEL_SERVER_VLLM,
            serving_tool=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        return deployment.Deployment(predictor=p, name="llm")

    def _stored(self, mocker, d, all_projects=False, projects=()):
        mocker.patch.object(
            d._serving_api,
            "_get_deployment_sharing",
            return_value={"allProjects": all_projects, "projects": list(projects)},
        )

        # As the backend applies a change: to what it stores, naming no project while all are shared.
        def change(_, all_change, add, remove):
            everyone = all_projects if all_change is None else all_change
            names = [n for n in [*projects, *add] if n not in remove]
            return {
                "allProjects": everyone,
                "projects": [] if everyone else list(dict.fromkeys(names)),
            }

        return mocker.patch.object(
            d._serving_api, "_change_deployment_sharing", side_effect=change
        )

    def test_shared_with_reads_the_backend(self, mocker):
        d = self._deployment(mocker)
        self._stored(mocker, d, True, ["b"])

        assert d.shared_with == {"all_projects": True, "projects": ["b"]}

    def test_share_with_sends_only_the_added_projects(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d, False, ["a"])

        result = d.share_with(projects=["b", "a"])

        # Never what was read: the backend applies the change to what it stores.
        change.assert_called_once_with(d, None, ["b", "a"], [])
        d._serving_api._get_deployment_sharing.assert_not_called()
        assert result == {"all_projects": False, "projects": ["a", "b"]}

    def test_share_with_accepts_a_single_name(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d)

        d.share_with(projects="b")

        change.assert_called_once_with(d, None, ["b"], [])

    def test_share_with_all_projects(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d, False, ["a"])

        result = d.share_with(all_projects=True)

        change.assert_called_once_with(d, True, [], [])
        assert result == {"all_projects": True, "projects": []}

    def test_share_with_all_projects_false_restricts(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d, True, [])

        d.share_with(all_projects=False)

        change.assert_called_once_with(d, False, [], [])

    def test_share_with_needs_an_argument(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d)

        with pytest.raises(ValueError):
            d.share_with()

        change.assert_not_called()

    def test_a_change_without_a_body_reads_the_sharing_back(self, mocker):
        d = self._deployment(mocker)
        self._stored(mocker, d, False, ["a"])
        mocker.patch.object(
            d._serving_api, "_change_deployment_sharing", return_value=None
        )

        assert d.share_with(projects=["b"]) == {
            "all_projects": False,
            "projects": ["a"],
        }

    def test_unshare_sends_only_the_removed_projects(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d, False, ["a", "b"])

        result = d.unshare(projects=["a", "missing"])

        change.assert_called_once_with(d, None, [], ["a", "missing"])
        assert result == {"all_projects": False, "projects": ["b"]}

    def test_unshare_all_projects(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d, True, [])

        d.unshare(all_projects=True)

        change.assert_called_once_with(d, False, [], [])

    def test_unshare_needs_an_argument(self, mocker):
        d = self._deployment(mocker)
        change = self._stored(mocker, d)

        with pytest.raises(ValueError):
            d.unshare()

        change.assert_not_called()
