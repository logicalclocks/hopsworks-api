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

import pytest
from hopsworks_common.constants import SCALING_CONFIG
from hsml import deployment_logging_config as deployment_logging_config
from hsml import deployment_tracing_config as deployment_tracing_config
from hsml import (
    inference_batcher,
    inference_logger,
    predictor,
    resources,
    transformer,
    util,
)
from hsml.constants import INFERENCE_ENDPOINTS as IE
from hsml.constants import MODEL, PREDICTOR


SERVING_NUM_INSTANCES_NO_LIMIT = [-1]
SERVING_NUM_INSTANCES_SCALE_TO_ZERO = [0]
SERVING_NUM_INSTANCES_ONE = [0]

# The relation between a project's name and the Kubernetes namespace its
# deployments run in: coinciding, derived from the name, pre-created and
# unrelated to it, or reported before the client has stamped a name on. The URL
# these getters render is the one users paste into an external client, so it has
# to address the namespace in all four. See tests/core/test_serving_api.py.
NAMESPACE_CASES = [
    pytest.param("myproject", "myproject", id="identical"),
    pytest.param("my_project", "my-project", id="derived"),
    pytest.param(
        "model_serving_int_MhGJP", "loadtest-kserve-0-main-000", id="unrelated"
    ),
    pytest.param(None, "pre-created-ns", id="unstamped"),
]


class TestPredictor:
    # from response json

    def test_from_response_json_empty(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = backend_fixtures["predictor"]["get_deployments_empty"]["response"]

        # Act
        pred = predictor.Predictor.from_response_json(json)

        # Assert
        assert isinstance(pred, list)
        assert len(pred) == 0

    def test_from_response_json_legacy_environment_field(
        self, mocker, backend_fixtures
    ):
        # A backend that predates per-component environments sends only environment_dto.
        # The SDK must still resolve the predictor's environment from it.
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"]
        )
        environment = json["items"][0].pop("predictor_environment")
        json["items"][0]["environment_dto"] = environment

        pred = predictor.Predictor.from_response_json(json)

        assert pred[0].environment == environment["name"]

    def test_artifact_path_is_the_artifact_files_path(self, mocker):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_path="/Projects/p/Models/my_model",
            model_version=2,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            version=5,
        )

        assert p.artifact_path == p.artifact_files_path
        assert p.artifact_path.endswith("/Deployments/my_model/5")

    def test_agent_framework_and_chat_config_round_trip(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"]
        )
        json["items"][0]["agent_framework"] = "langgraph"
        # The backend sends the contract camelCase; the keys under extraBody are the agent's own.
        json["items"][0]["chatConfig"] = {
            "protocol": "simple",
            "path": "/chat",
            "messageFieldIn": "body",
            "messageFieldName": "message",
            "extraBody": {"conversationId": "$SESSION", "user_tag": "x"},
            "extraQuery": {"apiVersion": "2"},
        }

        # Act
        pred = predictor.Predictor.from_response_json(json)[0]
        d = pred.to_dict()

        # Assert
        assert pred.agent_framework == "langgraph"
        assert d["agentFramework"] == "langgraph"
        assert d["chatConfig"] == {
            "protocol": "simple",
            "path": "/chat",
            "messageFieldIn": "body",
            "messageFieldName": "message",
            "extraBody": {"conversationId": "$SESSION", "user_tag": "x"},
            "extraQuery": {"apiVersion": "2"},
        }
        assert pred.chat_config["message_field_in"] == "body"
        assert pred.chat_config["extra_body"] == {
            "conversationId": "$SESSION",
            "user_tag": "x",
        }

    @pytest.mark.parametrize("value", [True, False])
    def test_a2a_public_card_round_trip(self, mocker, backend_fixtures, value):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"]
        )
        # camelCase as the backend sends it; humps decamelizes it to a_2a_public_card
        json["items"][0]["a2aPublicCard"] = value

        # Act
        pred = predictor.Predictor.from_response_json(json)[0]
        d = pred.to_dict()

        # Assert
        assert pred.a2a_public_card is value
        assert d["a2aPublicCard"] is value

    def test_a2a_public_card_unset_is_not_sent(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"]
        )
        # a model deployment: the backend sends null
        json["items"][0]["a2aPublicCard"] = None

        # Act
        pred = predictor.Predictor.from_response_json(json)[0]

        # Assert
        assert pred.a2a_public_card is None
        assert "a2aPublicCard" not in pred.to_dict()

    def test_a2a_public_card_survives_update_from_response(
        self, mocker, backend_fixtures
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"]
        )
        item = json["items"][0]
        pred = predictor.Predictor.from_response_json(copy.deepcopy(item))
        item["a2aPublicCard"] = True

        # Act
        pred.update_from_response_json(item)

        # Assert
        assert pred.a2a_public_card is True

    def test_agent_fields_come_after_the_existing_arguments(self):
        # Callers that pass the constructor's arguments by position must keep their bindings.
        import inspect

        params = list(inspect.signature(predictor.Predictor.__init__).parameters)
        assert params.index("agent_framework") > params.index("llm_gateway")
        assert params.index("chat_config") > params.index("llm_gateway")
        assert params.index("a2a_public_card") > params.index("loading_strategy")

    def test_to_dict_omits_unset_agent_fields(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_agent",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="/Projects/p/Resources/agents/my_agent/agent.py",
        )

        # Act
        d = p.to_dict()

        # Assert
        assert "agentFramework" not in d
        assert "chatConfig" not in d

    def test_to_dict_sends_both_environment_fields(self, mocker):
        # predictorEnvironment for a current backend, environmentDTO so an older one
        # still applies it.
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            environment="my-inference-pipeline",
        )

        d = p.to_dict()

        assert d["predictorEnvironment"] == {"name": "my-inference-pipeline"}
        assert d["environmentDTO"] == {"name": "my-inference-pipeline"}

    def test_from_response_json_reports_the_default_predictor(
        self, mocker, backend_fixtures
    ):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"]
        )
        item = json["items"][0]

        item["predictor"] = (
            "/Projects/p/Deployments/d/resources/predictor/default_predictor.py"
        )
        assert predictor.Predictor.from_response_json(json)[0].default_predictor

        item["predictor"] = "/Projects/p/Resources/my_predictor.py"
        assert not predictor.Predictor.from_response_json(json)[0].default_predictor

    def test_from_response_json_singleton(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = backend_fixtures["predictor"]["get_deployments_singleton"]["response"]

        # Act
        pred = predictor.Predictor.from_response_json(json)

        # Assert
        assert isinstance(pred, list)
        assert len(pred) == 1

        p = pred[0]
        p_json = json["items"][0]

        assert isinstance(p, predictor.Predictor)
        assert p.id == p_json["id"]
        assert p.name == p_json["name"]
        assert p.description == p_json["description"]
        assert p.version == p_json["version"]
        assert p.created_at == p_json["created"]
        assert p.creator == p_json["creator"]
        assert p.model_path == p_json["model_path"]
        assert p.model_name == p_json["model_name"]
        assert p.model_version == p_json["model_version"]
        assert p.model_framework == p_json["model_framework"]
        assert p.model_server == p_json["model_server"]
        assert p.serving_tool == p_json["serving_tool"]
        assert p.api_protocol == p_json["api_protocol"]
        assert p.environment == p_json["predictor_environment"]["name"]
        assert p.script_file == p_json["predictor"]
        assert p.config_file == p_json["config_file"]
        assert isinstance(p.resources, resources.PredictorResources)
        assert isinstance(p.transformer, transformer.Transformer)
        assert p.transformer.script_file == p_json["transformer"]
        assert isinstance(p.transformer.resources, resources.TransformerResources)
        assert isinstance(p.inference_logger, inference_logger.InferenceLogger)
        assert p.inference_logger.mode == p_json["inference_logging"]
        assert isinstance(p.inference_batcher, inference_batcher.InferenceBatcher)
        assert p.inference_batcher.enabled == bool(
            p_json["batching_configuration"]["batching_enabled"]
        )
        assert p.scaling_configuration is not None
        assert isinstance(p.scaling_configuration, predictor.PredictorScalingConfig)
        assert p.scaling_configuration.min_instances == 0
        assert p.scaling_configuration.scale_metric.name == "RPS"
        assert p.scaling_configuration.target == 100
        assert p.env_vars == {"FOO": "bar", "BAZ": "qux"}
        assert p.transformer.env_vars == {"X": "y"}

    def test_from_response_json_list(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        json = backend_fixtures["predictor"]["get_deployments_list"]["response"]

        # Act
        pred = predictor.Predictor.from_response_json(json)

        # Assert
        assert isinstance(pred, list)
        assert len(pred) == 2

        for i in range(len(pred)):
            p = pred[i]
            p_json = json["items"][i]

            assert isinstance(p, predictor.Predictor)
            assert p.id == p_json["id"]
            assert p.name == p_json["name"]
            assert p.description == p_json["description"]
            assert p.version == p_json["version"]
            assert p.created_at == p_json["created"]
            assert p.creator == p_json["creator"]
            assert p.model_path == p_json["model_path"]
            assert p.model_name == p_json["model_name"]
            assert p.model_version == p_json["model_version"]
            assert p.model_framework == p_json["model_framework"]
            assert p.model_server == p_json["model_server"]
            assert p.serving_tool == p_json["serving_tool"]
            assert p.api_protocol == p_json["api_protocol"]
            assert p.environment == p_json["predictor_environment"]["name"]
            assert p.script_file == p_json["predictor"]
            assert p.config_file == p_json["config_file"]
            assert isinstance(p.resources, resources.PredictorResources)
            assert isinstance(p.transformer, transformer.Transformer)
            assert p.transformer.script_file == p_json["transformer"]
            assert isinstance(p.transformer.resources, resources.TransformerResources)
            assert isinstance(p.inference_logger, inference_logger.InferenceLogger)
            assert p.inference_logger.mode == p_json["inference_logging"]
            assert isinstance(p.inference_batcher, inference_batcher.InferenceBatcher)
            assert p.inference_batcher.enabled == bool(
                p_json["batching_configuration"]["batching_enabled"]
            )
            assert p.scaling_configuration is not None
            assert isinstance(p.scaling_configuration, predictor.PredictorScalingConfig)
            assert p.scaling_configuration.min_instances == 0
            assert p.scaling_configuration.scale_metric.name == "RPS"
            assert p.scaling_configuration.target == 100

    def test_from_response_json_single(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
            "items"
        ][0]

        # Act
        p = predictor.Predictor.from_response_json(p_json)

        # Assert
        assert isinstance(p, predictor.Predictor)
        assert p.id == p_json["id"]
        assert p.name == p_json["name"]
        assert p.description == p_json["description"]
        assert p.version == p_json["version"]
        assert p.created_at == p_json["created"]
        assert p.creator == p_json["creator"]
        assert p.model_path == p_json["model_path"]
        assert p.model_version == p_json["model_version"]
        assert p.model_name == p_json["model_name"]
        assert p.model_framework == p_json["model_framework"]
        assert p.model_server == p_json["model_server"]
        assert p.serving_tool == p_json["serving_tool"]
        assert p.api_protocol == p_json["api_protocol"]
        assert p.environment == p_json["predictor_environment"]["name"]
        assert p.script_file == p_json["predictor"]
        assert p.config_file == p_json["config_file"]
        assert isinstance(p.resources, resources.PredictorResources)
        assert isinstance(p.transformer, transformer.Transformer)
        assert p.transformer.script_file == p_json["transformer"]
        assert isinstance(p.transformer.resources, resources.TransformerResources)
        assert isinstance(p.inference_logger, inference_logger.InferenceLogger)
        assert p.inference_logger.mode == p_json["inference_logging"]
        assert isinstance(p.inference_batcher, inference_batcher.InferenceBatcher)
        assert p.inference_batcher.enabled == bool(
            p_json["batching_configuration"]["batching_enabled"]
        )
        assert p.scaling_configuration is not None
        assert isinstance(p.scaling_configuration, predictor.PredictorScalingConfig)
        assert p.scaling_configuration.min_instances == 0
        assert p.scaling_configuration.scale_metric.name == "RPS"
        assert p.scaling_configuration.target == 100

    # constructor

    def test_constructor(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
            "items"
        ][0]
        mock_validate_serving_tool = mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=p_json["serving_tool"],
        )
        mock_resources = util._get_obj_from_json(
            copy.deepcopy(p_json["predictor_resources"]), resources.PredictorResources
        )
        mock_validate_resources = mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=mock_resources,
        )
        mock_validate_script_file = mocker.patch(
            "hsml.predictor.Predictor._validate_script_file",
            return_value=p_json["predictor"],
        )

        # Act
        p = predictor.Predictor(
            id=p_json["id"],
            name=p_json["name"],
            description=p_json["description"],
            version=p_json["version"],
            created_at=p_json["created"],
            creator=p_json["creator"],
            model_path=p_json["model_path"],
            model_version=p_json["model_version"],
            model_name=p_json["model_name"],
            model_framework=p_json["model_framework"],
            model_server=p_json["model_server"],
            serving_tool=p_json["serving_tool"],
            api_protocol=p_json["api_protocol"],
            environment=p_json["predictor_environment"]["name"],
            script_file=p_json["predictor"],
            config_file=p_json["config_file"],
            resources=p_json["predictor_resources"],
            transformer={
                "script_file": p_json["transformer"],
                "resources": copy.deepcopy(p_json["transformer_resources"]),
                "scaling_configuration": copy.deepcopy(
                    p_json["transformer_scaling_config"]
                ),
            },
            inference_logger={
                "mode": p_json["inference_logging"],
                "kafka_topic": copy.deepcopy(p_json["kafka_topic_dto"]),
            },
            inference_batcher=copy.deepcopy(p_json["batching_configuration"]),
            scaling_configuration=copy.deepcopy(p_json["predictor_scaling_config"]),
        )

        # Assert
        assert p.id == p_json["id"]
        assert p.name == p_json["name"]
        assert p.description == p_json["description"]
        assert p.version == p_json["version"]
        assert p.created_at == p_json["created"]
        assert p.creator == p_json["creator"]
        assert p.model_path == p_json["model_path"]
        assert p.model_name == p_json["model_name"]
        assert p.model_version == p_json["model_version"]
        assert p.model_framework == p_json["model_framework"]
        assert p.model_server == p_json["model_server"]
        assert p.serving_tool == p_json["serving_tool"]
        assert p.api_protocol == p_json["api_protocol"]
        assert p.environment == p_json["predictor_environment"]["name"]
        assert p.script_file == p_json["predictor"]
        assert p.config_file == p_json["config_file"]
        assert isinstance(p.resources, resources.PredictorResources)
        assert isinstance(p.transformer, transformer.Transformer)
        assert p.transformer.script_file == p_json["transformer"]
        assert isinstance(p.transformer.resources, resources.TransformerResources)
        assert isinstance(p.inference_logger, inference_logger.InferenceLogger)
        assert p.inference_logger.mode == p_json["inference_logging"]
        assert isinstance(p.inference_batcher, inference_batcher.InferenceBatcher)
        assert p.inference_batcher.enabled == bool(
            p_json["batching_configuration"]["batching_enabled"]
        )
        assert p.scaling_configuration is not None
        assert isinstance(p.scaling_configuration, predictor.PredictorScalingConfig)
        assert p.scaling_configuration.min_instances == 0
        assert p.scaling_configuration.scale_metric.name == "RPS"
        assert p.scaling_configuration.target == 100

        mock_validate_serving_tool.assert_called_once_with(p_json["serving_tool"])
        assert mock_validate_resources.call_count == 1
        mock_validate_script_file.assert_called_once_with(
            p_json["model_framework"], p_json["predictor"], False
        )

    # validate serving tool

    def test_validate_serving_tool_none(self):
        # Act
        st = predictor.Predictor._validate_serving_tool(None)

        # Assert
        assert st is None

    def test_validate_serving_tool_valid(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, is_saas_connection=False
        )
        mocker.patch("hopsworks_common.client._get_instance")

        # Act
        st = predictor.Predictor._validate_serving_tool(PREDICTOR.SERVING_TOOL_DEFAULT)

        # Assert
        assert st == PREDICTOR.SERVING_TOOL_DEFAULT

    def test_validate_serving_tool_invalid(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, is_saas_connection=False
        )
        mocker.patch("hopsworks_common.client._get_instance")

        # Act
        with pytest.raises(ValueError) as e_info:
            _ = predictor.Predictor._validate_serving_tool("INVALID_NAME")

        # Assert
        assert "is not valid" in str(e_info.value)

    def test_validate_serving_tool_valid_saas_connection(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, is_saas_connection=True
        )
        mocker.patch("hopsworks_common.client._get_instance")

        # Act
        st = predictor.Predictor._validate_serving_tool(PREDICTOR.SERVING_TOOL_KSERVE)

        # Assert
        assert st == PREDICTOR.SERVING_TOOL_KSERVE

    def test_validate_serving_tool_invalid_saas_connection(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, is_saas_connection=True
        )
        mocker.patch("hopsworks_common.client._get_instance")

        # Act
        with pytest.raises(ValueError) as e_info:
            _ = predictor.Predictor._validate_serving_tool(
                PREDICTOR.SERVING_TOOL_DEFAULT
            )

        # Assert
        assert "KServe deployments are the only supported" in str(e_info.value)

    # validate script file

    def test_validate_script_file_tf_none(self):
        # Act
        predictor.Predictor._validate_script_file(MODEL.FRAMEWORK_TENSORFLOW, None)

    def test_validate_script_file_sk_none(self):
        # Act
        predictor.Predictor._validate_script_file(MODEL.FRAMEWORK_SKLEARN, None)

    def test_validate_script_file_th_none(self):
        # Act
        predictor.Predictor._validate_script_file(MODEL.FRAMEWORK_TORCH, None)

    def test_validate_script_file_py_none(self):
        # Act
        with pytest.raises(ValueError) as e_info:
            _ = predictor.Predictor._validate_script_file(MODEL.FRAMEWORK_PYTHON, None)

        # Assert
        assert "Predictor scripts are required" in str(e_info.value)

    def test_validate_script_file_tf_script_file(self):
        # Act
        predictor.Predictor._validate_script_file(
            MODEL.FRAMEWORK_TENSORFLOW, "script_file"
        )

    def test_validate_script_file_sk_script_file(self):
        # Act
        predictor.Predictor._validate_script_file(
            MODEL.FRAMEWORK_SKLEARN, "script_file"
        )

    def test_validate_script_file_th_script_file(self):
        # Act
        predictor.Predictor._validate_script_file(MODEL.FRAMEWORK_TORCH, "script_file")

    def test_validate_script_file_py_script_file(self):
        # Act
        predictor.Predictor._validate_script_file(MODEL.FRAMEWORK_PYTHON, "script_file")

    def test_validate_script_file_llm_script_file(self):
        # Act
        predictor.Predictor._validate_script_file(MODEL.FRAMEWORK_LLM, "script_file")

    # infer model server

    def test_infer_model_server_tf(self):
        # Act
        ms = predictor.Predictor._infer_model_server(MODEL.FRAMEWORK_TENSORFLOW)

        # Assert
        assert ms == PREDICTOR.MODEL_SERVER_TF_SERVING

    def test_infer_model_server_sk(self):
        # Act
        ms = predictor.Predictor._infer_model_server(MODEL.FRAMEWORK_SKLEARN)

        # Assert
        assert ms == PREDICTOR.MODEL_SERVER_PYTHON

    def test_infer_model_server_th(self):
        # Act
        ms = predictor.Predictor._infer_model_server(MODEL.FRAMEWORK_TORCH)

        # Assert
        assert ms == PREDICTOR.MODEL_SERVER_PYTHON

    def test_infer_model_server_py(self):
        # Act
        ms = predictor.Predictor._infer_model_server(MODEL.FRAMEWORK_PYTHON)

        # Assert
        assert ms == PREDICTOR.MODEL_SERVER_PYTHON

    def test_infer_model_server_llm(self):
        # Act
        ms = predictor.Predictor._infer_model_server(MODEL.FRAMEWORK_LLM)

        # Assert
        assert ms == PREDICTOR.MODEL_SERVER_VLLM

    def test_infer_model_server_triton(self):
        # Act
        ms = predictor.Predictor._infer_model_server(MODEL.FRAMEWORK_TRITON)

        # Assert
        assert ms == PREDICTOR.MODEL_SERVER_TRITON

    # default serving tool

    def test_get_default_serving_tool_kserve_installed(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, is_kserve_installed=True
        )

        # Act
        st = predictor.Predictor._get_default_serving_tool()

        # Assert
        assert st == PREDICTOR.SERVING_TOOL_KSERVE

    def test_get_default_serving_tool_kserve_not_installed(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, is_kserve_installed=False
        )

        # Act
        st = predictor.Predictor._get_default_serving_tool()

        # Assert
        assert st == PREDICTOR.SERVING_TOOL_DEFAULT

    # validate resources

    def test_validate_resources_none_non_kserve(self):
        # Act
        res = predictor.Predictor._validate_resources(
            None, PREDICTOR.SERVING_TOOL_DEFAULT
        )

        # Assert
        assert res is None

    def test_validate_resources_none_kserve(self):
        # Act
        res = predictor.Predictor._validate_resources(
            None, PREDICTOR.SERVING_TOOL_KSERVE
        )

        # Assert
        assert res is None

    def test_validate_resources_num_instances_zero_non_kserve(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=False
        )
        pr = resources.PredictorResources(num_instances=0)

        # Act
        res = predictor.Predictor._validate_resources(
            pr, PREDICTOR.SERVING_TOOL_DEFAULT
        )

        # Assert
        assert res == pr

    def test_validate_resources_num_instances_zero_kserve(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=False
        )
        pr = resources.PredictorResources(num_instances=0)

        # Act
        res = predictor.Predictor._validate_resources(pr, PREDICTOR.SERVING_TOOL_KSERVE)

        # Assert
        assert res == pr

    def test_validate_resources_num_instances_one_without_scale_to_zero_non_kserve(
        self, mocker
    ):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=False
        )
        pr = resources.PredictorResources(num_instances=1)

        # Act
        res = predictor.Predictor._validate_resources(
            pr, PREDICTOR.SERVING_TOOL_DEFAULT
        )

        # Assert
        assert res == pr

    def test_validate_resources_num_instances_one_without_scale_to_zero_kserve(
        self, mocker
    ):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=False
        )
        pr = resources.PredictorResources(num_instances=1)

        # Act
        res = predictor.Predictor._validate_resources(pr, PREDICTOR.SERVING_TOOL_KSERVE)

        # Assert
        assert res == pr

    def test_validate_resources_num_instances_one_with_scale_to_zero_non_kserve(
        self, mocker
    ):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )
        pr = resources.PredictorResources(num_instances=1)

        # Act
        res = predictor.Predictor._validate_resources(
            pr, PREDICTOR.SERVING_TOOL_DEFAULT
        )

        # Assert
        assert res == pr

    def test_validate_resources_num_instances_one_with_scale_to_zero_kserve(
        self, mocker
    ):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )
        pr = resources.PredictorResources(num_instances=1)

        # Act
        with pytest.raises(ValueError) as e_info:
            _ = predictor.Predictor._validate_resources(
                pr, PREDICTOR.SERVING_TOOL_KSERVE
            )

        # Assert
        assert "Scale-to-zero is required" in str(e_info.value)

    # default resources

    def test_get_default_resources_non_kserve_without_scale_to_zero(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=False
        )

        # Act
        res = predictor.Predictor._get_default_resources(PREDICTOR.SERVING_TOOL_DEFAULT)

        # Assert
        assert isinstance(res, resources.PredictorResources)
        assert res.num_instances == SCALING_CONFIG.MIN_NUM_INSTANCES

    def test_get_default_resources_non_kserve_with_scale_to_zero(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )

        # Act
        res = predictor.Predictor._get_default_resources(PREDICTOR.SERVING_TOOL_DEFAULT)

        # Assert
        assert isinstance(res, resources.PredictorResources)
        assert res.num_instances == SCALING_CONFIG.MIN_NUM_INSTANCES

    def test_get_default_resources_kserve_without_scale_to_zero(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=False
        )

        # Act
        res = predictor.Predictor._get_default_resources(PREDICTOR.SERVING_TOOL_KSERVE)

        # Assert
        assert isinstance(res, resources.PredictorResources)
        assert res.num_instances == SCALING_CONFIG.MIN_NUM_INSTANCES

    def test_get_default_resources_kserve_with_scale_to_zero(self, mocker):
        # Arrange
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )

        # Act
        res = predictor.Predictor._get_default_resources(PREDICTOR.SERVING_TOOL_KSERVE)

        # Assert
        assert isinstance(res, resources.PredictorResources)
        assert res.num_instances == 0

    # for model

    def test_for_model(self, mocker):
        # Arrange
        def spec(
            model,
            model_name,
            model_version,
            model_path,
            default_predictor=None,
            schema=None,
        ):
            pass

        mock_get_predictor_for_model = mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            return_value=True,
            spec=spec,
        )

        class MockModel:
            name = "model_name"
            version = "model_version"
            model_path = "model_path"

        mock_model = MockModel()

        # Act
        predictor.Predictor.for_model(mock_model)

        # Assert
        mock_get_predictor_for_model.assert_called_once_with(
            model=mock_model,
            model_name=mock_model.name,
            model_version=mock_model.version,
            model_path=mock_model.model_path,
            default_predictor=False,
            schema=None,
        )

    # extract fields from json

    def extract_fields_from_json(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
            "items"
        ][0]

        # Act
        kwargs = predictor.Predictor.extract_fields_from_json(p_json)

        # Assert
        assert kwargs["id"] == p_json["id"]
        assert kwargs["name"] == p_json["name"]
        assert kwargs["description"] == p_json["description"]
        assert kwargs["version"] == p_json["version"]
        assert kwargs["created_at"] == p_json["created"]
        assert kwargs["creator"] == p_json["creator"]
        assert kwargs["model_name"] == p_json["model_name"]
        assert kwargs["model_path"] == p_json["model_path"]
        assert kwargs["model_version"] == p_json["model_version"]
        assert kwargs["model_framework"] == p_json["model_framework"]
        assert kwargs["model_server"] == p_json["model_server"]
        assert kwargs["serving_tool"] == p_json["serving_tool"]
        assert kwargs["script_file"] == p_json["predictor"]
        assert kwargs["config_file"] == p_json["config_file"]
        assert isinstance(kwargs["resources"], resources.PredictorResources)
        assert isinstance(kwargs["inference_logger"], inference_logger.InferenceLogger)
        assert kwargs["inference_logger"].mode == p_json["inference_logging"]
        assert isinstance(
            kwargs["inference_batcher"], inference_batcher.InferenceBatcher
        )
        assert kwargs["inference_batcher"].enabled == bool(
            p_json["batching_configuration"]["batching_enabled"]
        )
        assert kwargs["api_protocol"] == p_json["api_protocol"]
        assert kwargs["environment"] == p_json["predictor_environment"]["name"]
        assert isinstance(kwargs["transformer"], transformer.Transformer)
        assert kwargs["transformer"].script_file == p_json["transformer"]
        assert isinstance(
            kwargs["transformer"].resources, resources.TransformerResources
        )
        assert kwargs["scaling_configuration"] is not None
        assert isinstance(
            kwargs["scaling_configuration"], predictor.PredictorScalingConfig
        )
        assert kwargs["scaling_configuration"].min_instances == 0
        assert kwargs["scaling_configuration"].scale_metric.name == "RPS"
        assert kwargs["scaling_configuration"].target == 100

    # deploy

    def test_deploy(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
            "items"
        ][0]
        mock_deployment_init = mocker.patch(
            "hsml.deployment.Deployment.__init__", return_value=None
        )
        mock_deployment_save = mocker.patch("hsml.deployment.Deployment.save")

        # Act

        p = predictor.Predictor.from_response_json(p_json)
        p.deploy()

        # Assert
        mock_deployment_init.assert_called_once_with(
            predictor=p,
            name=p.name,
            description=p.description,
        )
        mock_deployment_save.assert_called_once()

    # get_endpoint_url

    @pytest.mark.parametrize(("project_name", "project_namespace"), NAMESPACE_CASES)
    def test_get_endpoint_url_with_istio(self, mocker, project_name, project_namespace):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        p._project_name = project_name
        p._project_namespace = project_namespace

        # Act
        url = p.get_endpoint_url()

        # Assert
        assert url == f"https://istio.example.com/v1/{project_namespace}/my_model"

    def test_get_endpoint_url_no_istio_returns_none(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=None,
        )

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        p._project_name = "my_project"

        # Act
        url = p.get_endpoint_url()

        # Assert
        assert url is None

    # get_openai_url

    @pytest.mark.parametrize(("project_name", "project_namespace"), NAMESPACE_CASES)
    def test_get_openai_url_vllm_with_istio(
        self, mocker, project_name, project_namespace
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )

        p = predictor.Predictor(
            name="my_llm",
            model_server=PREDICTOR.MODEL_SERVER_VLLM,
            model_name="my_llm",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_LLM,
        )
        p._project_name = project_name
        p._project_namespace = project_namespace

        # Act
        url = p.get_openai_url()

        # Assert
        assert url == f"https://istio.example.com/v1/{project_namespace}/my_llm/v1"

    def test_get_openai_url_non_vllm_returns_none(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        p._project_name = "my_project"

        # Act
        url = p.get_openai_url()

        # Assert
        assert url is None

    def test_get_openai_url_non_vllm_without_model_returns_none(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )

        p = predictor.Predictor(
            name="my_server",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="script.py",
        )
        p._project_name = "my_project"

        # Act
        url = p.get_openai_url()

        # Assert
        assert url is None

    def test_get_openai_url_vllm_no_istio_returns_none(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=None,
        )

        p = predictor.Predictor(
            name="my_llm",
            model_server=PREDICTOR.MODEL_SERVER_VLLM,
            model_name="my_llm",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_LLM,
        )
        p._project_name = "my_project"

        # Act
        url = p.get_openai_url()

        # Assert
        assert url is None

    # get_inference_url

    @pytest.mark.parametrize(("project_name", "project_namespace"), NAMESPACE_CASES)
    def test_get_inference_url_standard_model_with_istio(
        self, mocker, project_name, project_namespace
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        p._project_name = project_name
        p._project_namespace = project_namespace

        # Act
        url = p.get_inference_url()

        # Assert
        assert url == (
            f"https://istio.example.com/v1/{project_namespace}"
            "/my_model/v1/models/my_model:predict"
        )

    def test_get_inference_url_standard_model_fallback_hopsworks(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=None,
        )
        mock_hopsworks_client = mocker.MagicMock()
        mock_hopsworks_client._base_url = "https://hopsworks.example.com"
        mock_hopsworks_client._project_id = 123
        mocker.patch(
            "hopsworks_common.client._get_instance",
            return_value=mock_hopsworks_client,
        )

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        p._project_name = "my_project"

        # Act
        url = p.get_inference_url()

        # Assert
        assert (
            url
            == "https://hopsworks.example.com/hopsworks-api/api/project/123/inference/models/my_model:predict"
        )

    def test_get_inference_url_vllm_returns_none(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )

        p = predictor.Predictor(
            name="my_llm",
            model_server=PREDICTOR.MODEL_SERVER_VLLM,
            model_name="my_llm",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_LLM,
        )
        p._project_name = "my_project"

        # Act
        url = p.get_inference_url()

        # Assert
        assert url is None

    @pytest.mark.parametrize(("project_name", "project_namespace"), NAMESPACE_CASES)
    def test_get_inference_url_triton_with_istio_is_v2(
        self, mocker, project_name, project_namespace
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )
        p = self._triton_predictor()
        p._project_name = project_name
        p._project_namespace = project_namespace

        # Act
        url = p.get_inference_url()

        # Assert
        assert url == (
            f"https://istio.example.com/v1/{project_namespace}"
            "/mytriton/v2/models/mytriton/infer"
        )

    def test_get_inference_url_triton_fallback_hopsworks_uses_infer_verb(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=None,
        )
        mock_hopsworks_client = mocker.MagicMock()
        mock_hopsworks_client._base_url = "https://hopsworks.example.com"
        mock_hopsworks_client._project_id = 123
        mocker.patch(
            "hopsworks_common.client._get_instance",
            return_value=mock_hopsworks_client,
        )
        p = self._triton_predictor()

        # Act
        url = p.get_inference_url()

        # Assert
        assert (
            url
            == "https://hopsworks.example.com/hopsworks-api/api/project/123/inference/serving/mytriton:infer"
        )

    def test_get_inference_url_no_model_returns_none(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mock_istio_client = mocker.MagicMock()
        mock_istio_client._base_url = "https://istio.example.com"
        mocker.patch(
            "hopsworks_common.client.istio._get_instance",
            return_value=mock_istio_client,
        )

        p = predictor.Predictor(
            name="my_server",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="script.py",
        )
        p._project_name = "my_project"

        # Act
        url = p.get_inference_url()

        # Assert
        assert url is None

    # env vars

    def test_to_dict_env_vars_serialises_to_predictor_env_vars_list(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            env_vars={"FOO": "bar", "BAZ": "qux"},
        )

        # Act
        d = p.to_dict()

        # Assert
        assert "envVars" not in d
        assert "predictorEnvVars" in d
        assert sorted(d["predictorEnvVars"]) == ["BAZ=qux", "FOO=bar"]

    def test_to_dict_env_vars_none_omits_key(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            env_vars=None,
        )

        # Act
        d = p.to_dict()

        # Assert
        assert "predictorEnvVars" not in d
        assert "envVars" not in d

    def test_to_dict_env_vars_empty_omits_key(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            env_vars={},
        )

        # Act
        d = p.to_dict()

        # Assert
        assert "predictorEnvVars" not in d

    def test_extract_fields_from_json_env_vars_roundtrip(
        self, mocker, backend_fixtures
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
                "items"
            ][0]
        )
        p_json["predictor_env_vars"] = ["FOO=bar", "K=V=with=eq"]

        # Act
        kwargs = predictor.Predictor.extract_fields_from_json(p_json)

        # Assert
        assert kwargs["env_vars"] == {"FOO": "bar", "K": "V=with=eq"}
        # Key consumed (popped) on the way out
        assert "predictor_env_vars" not in p_json

    def test_extract_fields_from_json_env_vars_absent(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
                "items"
            ][0]
        )
        p_json.pop("predictor_env_vars", None)

        # Act
        kwargs = predictor.Predictor.extract_fields_from_json(p_json)

        # Assert
        assert "env_vars" not in kwargs

    def test_env_vars_setter(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        assert p.env_vars is None

        # Act
        p.env_vars = {"A": "1"}

        # Assert
        assert p.env_vars == {"A": "1"}

    def test_env_vars_lifecycle_add_change_remove(self, mocker):
        # Mirrors the loadtest scenario: set on construct, override, clear with
        # None, re-set, clear with {}. Each transition both holds in memory and
        # round-trips through to_dict so a save() on the live backend would send
        # the right payload.
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            env_vars={"FOO": "bar", "BAZ": "qux"},
        )
        assert p.env_vars == {"FOO": "bar", "BAZ": "qux"}
        assert sorted(p.to_dict()["predictorEnvVars"]) == ["BAZ=qux", "FOO=bar"]

        # Override
        p.env_vars = {"NEW": "1"}
        assert p.env_vars == {"NEW": "1"}
        assert p.to_dict()["predictorEnvVars"] == ["NEW=1"]

        # Clear with None — to_dict must omit the field so the backend stores null.
        p.env_vars = None
        assert p.env_vars is None
        assert "predictorEnvVars" not in p.to_dict()

        # Re-set, then clear with {} — must serialise the same as None.
        p.env_vars = {"AGAIN": "2"}
        assert p.to_dict()["predictorEnvVars"] == ["AGAIN=2"]
        p.env_vars = {}
        assert p.env_vars == {}
        assert "predictorEnvVars" not in p.to_dict()

    def test_env_vars_wire_round_trip(self, mocker, backend_fixtures):
        # Set-on-SDK → to_dict → decamelize (mimics humps.decamelize on the wire)
        # → extract_fields_from_json → assert env_vars survives. Catches any drift
        # between the serialiser and parser, which is what the loadtest's
        # `fetched_deployment.env_vars == ...` ultimately checks.
        import humps

        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            env_vars={"FOO": "bar", "K": "V=with=eq"},
        )
        # Combine the to_dict output with the rest of a real fixture so the
        # extract path doesn't choke on missing required fields.
        wire = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
                "items"
            ][0]
        )
        wire["predictor_env_vars"] = humps.decamelize(p.to_dict())["predictor_env_vars"]

        kwargs = predictor.Predictor.extract_fields_from_json(wire)

        assert kwargs["env_vars"] == {"FOO": "bar", "K": "V=with=eq"}

    def test_tracing_wire_round_trip(self, mocker):
        # The tracing object must survive serialisation as a nested payload and
        # come back from the wire as a strongly typed config object.
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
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

        serialized = p.to_dict()
        restored = predictor.Predictor.from_response_json(serialized)

        assert serialized["tracing"]["otelTracingStorage"] == "offline"
        assert serialized["tracing"]["enabled"] is True
        assert restored.tracing is not None
        assert restored.tracing.enabled is True
        assert restored.tracing.otel_tracing_storage == "offline"

    def test_feature_logging_wire_round_trip(self, mocker):
        # The logging config rides the predictor as a nested payload and comes
        # back typed; an unset config puts nothing on the wire.
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=resources.PredictorResources(0),
        )

        bare = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        assert "featureLogging" not in bare.to_dict()
        assert bare.feature_logging is None

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            feature_logging={"flush_interval_seconds": 120, "batch_rows": 64},
        )
        assert isinstance(
            p.feature_logging, deployment_logging_config.DeploymentLoggingConfig
        )

        serialized = p.to_dict()
        assert serialized["featureLogging"] == {
            "flushIntervalSeconds": 120,
            "batchRows": 64,
        }
        restored = predictor.Predictor.from_response_json(serialized)
        assert restored.feature_logging.flush_interval_seconds == 120
        assert restored.feature_logging.batch_rows == 64
        assert restored.feature_logging.sidecar_cpu is None

        # Editing the attached config changes what the next save sends.
        restored.feature_logging.flush_interval_seconds = 30
        assert restored.to_dict()["featureLogging"]["flushIntervalSeconds"] == 30

    def test_git_wire_round_trip(self, mocker):
        # Git metadata should survive serialisation for git-backed agent deployments.
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=resources.PredictorResources(0),
        )

        p = predictor.Predictor(
            name="my_agent",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="src/agent.py",
            model_framework=MODEL.FRAMEWORK_PYTHON,
            git_url="https://github.com/org/repo.git",
            git_provider="GitHub",
            git_branch="main",
        )

        serialized = p.to_dict()
        restored = predictor.Predictor.from_response_json(serialized)

        assert serialized["gitUrl"] == "https://github.com/org/repo.git"
        assert serialized["gitProvider"] == "GitHub"
        assert serialized["gitBranch"] == "main"
        assert restored.git_url == "https://github.com/org/repo.git"
        assert restored.git_provider == "GitHub"
        assert restored.git_branch == "main"
        # Defaults off, but still serialised so an update can turn it back off.
        assert serialized["gitAutoRedeploy"] is False
        assert restored.git_auto_redeploy is False

    def test_git_auto_redeploy_round_trip(self, mocker):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=resources.PredictorResources(0),
        )

        p = predictor.Predictor(
            name="my_agent",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="src/agent.py",
            model_framework=MODEL.FRAMEWORK_PYTHON,
            git_url="https://github.com/org/repo.git",
            git_provider="GitHub",
            git_branch="main",
            git_auto_redeploy=True,
        )

        serialized = p.to_dict()
        restored = predictor.Predictor.from_response_json(serialized)

        assert serialized["gitAutoRedeploy"] is True
        assert restored.git_auto_redeploy is True

    def test_git_state_is_read_back_but_never_sent(self, mocker):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=resources.PredictorResources(0),
        )

        p = predictor.Predictor(
            name="my_agent",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="src/agent.py",
            model_framework=MODEL.FRAMEWORK_PYTHON,
            git_url="https://github.com/org/repo.git",
            git_provider="GitHub",
            git_current_commit="abc123",
            git_resolved_branch="main",
        )

        assert p.git_current_commit == "abc123"
        assert p.git_resolved_branch == "main"

        # Both are server-managed, and the backend does not copy them back on update. Sending
        # gitResolvedBranch in particular would risk pinning a deployment that tracks the
        # repository default onto the branch it happened to resolve to.
        serialized = p.to_dict()
        assert "gitCurrentCommit" not in serialized
        assert "gitResolvedBranch" not in serialized

    def test_git_auto_redeploy_omitted_without_git_source(self, mocker):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        mocker.patch(
            "hsml.predictor.Predictor._validate_serving_tool",
            return_value=PREDICTOR.SERVING_TOOL_KSERVE,
        )
        mocker.patch(
            "hsml.predictor.Predictor._validate_resources",
            return_value=resources.PredictorResources(0),
        )

        p = predictor.Predictor(
            name="my_agent",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="src/agent.py",
            model_framework=MODEL.FRAMEWORK_PYTHON,
        )

        # The backend rejects the flag without a git source, so it must not be sent.
        assert "gitAutoRedeploy" not in p.to_dict()
        assert p.git_auto_redeploy is False

    # vLLM variant round-trip

    def test_vllm_variant_vllm_round_trip(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_vllm_variant"
        ]["response"]

        # Act
        p = predictor.Predictor.from_response_json(p_json)
        serialized = p.to_dict()
        p2 = predictor.Predictor.from_response_json(serialized)

        # Assert
        assert p.vllm_variant == "VLLM"
        assert p.vllm_image_tag is None
        assert p2.vllm_variant == p.vllm_variant
        assert p2.vllm_image_tag == p.vllm_image_tag
        assert serialized["vllmVariant"] == "VLLM"
        assert serialized["vllmImageTag"] is None

    def test_vllm_variant_omni_round_trip(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_omni_variant"
        ]["response"]

        # Act
        p = predictor.Predictor.from_response_json(p_json)
        serialized = p.to_dict()
        p2 = predictor.Predictor.from_response_json(serialized)

        # Assert
        assert p.vllm_variant == "VLLM_OMNI"
        assert p.vllm_image_tag == "v0.14.0"
        assert p2.vllm_variant == p.vllm_variant
        assert p2.vllm_image_tag == p.vllm_image_tag
        assert serialized["vllmVariant"] == "VLLM_OMNI"
        assert serialized["vllmImageTag"] == "v0.14.0"

    def test_llm_predictor_default_variant(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        # Act
        p = LLMPredictor(name="my_llm")

        # Assert
        assert p.vllm_variant == PREDICTOR.VLLM_VARIANT_VLLM
        assert p.vllm_image_tag is None

    def test_llm_predictor_omni_variant(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        # Act
        p = LLMPredictor(
            name="my_llm",
            vllm_variant=PREDICTOR.VLLM_VARIANT_OMNI,
            vllm_image_tag="v0.14.0",
        )

        # Assert
        assert p.vllm_variant == PREDICTOR.VLLM_VARIANT_OMNI
        assert p.vllm_image_tag == "v0.14.0"

    def test_llm_predictor_invalid_variant_raises(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        # Act + Assert
        with pytest.raises(ValueError) as e_info:
            LLMPredictor(name="my_llm", vllm_variant="INVALID")

        assert "is not valid" in str(e_info.value)

    def test_llm_predictor_default_to_dict_wire_format(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        p = LLMPredictor(name="my_llm")

        # Act
        serialized = p.to_dict()

        # Assert
        assert serialized["vllmVariant"] == PREDICTOR.VLLM_VARIANT_VLLM
        assert serialized["vllmImageTag"] is None

    def test_non_vllm_to_dict_does_not_emit_vllm_keys(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )

        # Act
        serialized = p.to_dict()

        # Assert
        assert "vllmVariant" not in serialized
        assert "vllmImageTag" not in serialized

    def test_for_model_propagates_variant_and_image_tag(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        captured_kwargs = {}

        def fake_get_predictor_for_model(model, **kwargs):
            captured_kwargs.update(kwargs)
            from hsml.llm.predictor import Predictor as LLMPredictor

            return LLMPredictor(
                name=kwargs["model_name"],
                vllm_variant=kwargs.get("vllm_variant", PREDICTOR.VLLM_VARIANT_VLLM),
                vllm_image_tag=kwargs.get("vllm_image_tag"),
            )

        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=fake_get_predictor_for_model,
        )

        class MockModel:
            name = "my_llm"
            version = 1
            model_path = "llm_model_path"

        mock_model = MockModel()

        # Act
        p = predictor.Predictor.for_model(
            mock_model,
            vllm_variant=PREDICTOR.VLLM_VARIANT_OMNI,
            vllm_image_tag="v0.14.0",
        )

        # Assert
        assert captured_kwargs["vllm_variant"] == PREDICTOR.VLLM_VARIANT_OMNI
        assert captured_kwargs["vllm_image_tag"] == "v0.14.0"
        assert p.vllm_variant == PREDICTOR.VLLM_VARIANT_OMNI
        assert p.vllm_image_tag == "v0.14.0"

    def test_update_from_response_json_preserves_vllm_fields(
        self, mocker, backend_fixtures
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_omni_variant"
        ]["response"]

        p = predictor.Predictor.from_response_json(p_json)

        # Mutate in-place then refresh from the same JSON
        p.update_from_response_json(p_json)

        # Assert both fields survive the refresh
        assert p.vllm_variant == "VLLM_OMNI"
        assert p.vllm_image_tag == "v0.14.0"

    # Loading strategy

    def test_loading_strategy_round_trip_vllm(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_vllm_variant"
        ]["response"]

        # Act
        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))
        serialized = p.to_dict()
        p2 = predictor.Predictor.from_response_json(serialized)

        # Assert
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER
        assert (
            serialized["loadingStrategy"] == PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER
        )
        assert p2.loading_strategy == p.loading_strategy

    def test_loading_strategy_round_trip_triton(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"]["get_deployment_triton_kserve"][
            "response"
        ]

        # Act
        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))
        serialized = p.to_dict()
        p2 = predictor.Predictor.from_response_json(serialized)

        # Assert
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_MOUNT
        assert serialized["loadingStrategy"] == PREDICTOR.LOADING_STRATEGY_MOUNT
        assert p2.loading_strategy == p.loading_strategy

    def test_loading_strategy_absent_from_response_is_none(
        self, mocker, backend_fixtures
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_omni_variant"
        ]["response"]

        # Act
        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))

        # Assert
        assert p.loading_strategy is None

    def test_loading_strategy_this_client_does_not_know_is_read_as_it_is(
        self, mocker, backend_fixtures
    ):
        # Arrange: a newer backend's strategy
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployment_vllm_kserve_vllm_variant"][
                "response"
            ]
        )
        p_json["loadingStrategy"] = "STREAM_V2"

        # Act
        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))
        p.update_from_response_json(copy.deepcopy(p_json))

        # Assert
        assert p.loading_strategy == "STREAM_V2"

    def test_llm_this_client_does_not_know_is_read_as_it_is(
        self, mocker, backend_fixtures
    ):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployment_vllm_kserve_vllm_variant"][
                "response"
            ]
        )
        p_json["llm"] = {"source": "FUTURE", "id": "m"}

        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))
        assert p.llm == {"source": "FUTURE", "id": "m"}
        p.update_from_response_json(copy.deepcopy(p_json))
        assert p.llm == {"source": "FUTURE", "id": "m"}

    def test_stored_llm_is_sent_only_after_the_caller_sets_one(
        self, mocker, backend_fixtures
    ):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = copy.deepcopy(
            backend_fixtures["predictor"]["get_deployment_vllm_kserve_vllm_variant"][
                "response"
            ]
        )
        p_json["llm"] = {"source": "SHARED", "id": "other/qwen"}

        # A stored pick is read, and an unrelated save keeps it by not sending it.
        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))
        assert p.llm == {"source": "SHARED", "id": "other/qwen"}
        assert "llm" not in p.to_dict()

        p.llm = {"source": "PROJECT", "id": "mine"}
        assert p.to_dict()["llm"] == {"source": "PROJECT", "id": "mine"}

        # The backend's answer is the stored pick again, not sent on the next save.
        p.update_from_response_json(copy.deepcopy(p_json))
        assert "llm" not in p.to_dict()

        p.llm = {"source": "default"}
        assert p.to_dict()["llm"] == {"source": "DEFAULT"}

    def test_llm_given_on_creation_is_sent(self, mocker):
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            llm={"source": "EXTERNAL", "id": "acme/big"},
        )

        assert p.to_dict()["llm"] == {"source": "EXTERNAL", "id": "acme/big"}

    def test_loading_strategy_this_client_does_not_know_is_refused_when_set(
        self, mocker
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        # Act and assert
        with pytest.raises(
            ValueError, match="Loading strategy 'STREAM_V2' is not valid"
        ):
            predictor.Predictor(
                name="my_llm",
                model_server=PREDICTOR.MODEL_SERVER_VLLM,
                model_name="my_llm",
                model_version=1,
                model_framework=MODEL.FRAMEWORK_LLM,
                loading_strategy="STREAM_V2",
            )

    def test_loading_strategy_defaults_to_none_and_is_always_sent(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )
        llm = LLMPredictor(name="my_llm")

        # Act + Assert
        # None asks the backend to choose on create and to keep the stored value on update.
        for pred in (p, llm):
            assert pred.loading_strategy is None
            serialized = pred.to_dict()
            assert "loadingStrategy" in serialized
            assert serialized["loadingStrategy"] is None

    @pytest.mark.parametrize(
        "model_server, loading_strategy",
        [
            (PREDICTOR.MODEL_SERVER_PYTHON, PREDICTOR.LOADING_STRATEGY_MOUNT),
            (PREDICTOR.MODEL_SERVER_PYTHON, PREDICTOR.LOADING_STRATEGY_DOWNLOAD),
            (
                PREDICTOR.MODEL_SERVER_TF_SERVING,
                PREDICTOR.LOADING_STRATEGY_MOUNT,
            ),
            (PREDICTOR.MODEL_SERVER_TRITON, PREDICTOR.LOADING_STRATEGY_MOUNT),
            (PREDICTOR.MODEL_SERVER_TRITON, PREDICTOR.LOADING_STRATEGY_DOWNLOAD),
            (PREDICTOR.MODEL_SERVER_VLLM, PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER),
            (PREDICTOR.MODEL_SERVER_VLLM, PREDICTOR.LOADING_STRATEGY_MOUNT),
            (PREDICTOR.MODEL_SERVER_VLLM, PREDICTOR.LOADING_STRATEGY_DOWNLOAD),
        ],
    )
    def test_loading_strategy_accepted(self, mocker, model_server, loading_strategy):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        # Act
        p = predictor.Predictor(
            name="my_model",
            model_server=model_server,
            loading_strategy=loading_strategy,
        )

        # Assert
        assert p.loading_strategy == loading_strategy
        assert p.to_dict()["loadingStrategy"] == loading_strategy

    def test_loading_strategy_invalid_value_raises(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        # Act + Assert
        with pytest.raises(ValueError) as e_info:
            predictor.Predictor(
                name="my_model",
                model_server=PREDICTOR.MODEL_SERVER_PYTHON,
                loading_strategy="STREAM",
            )

        assert "Loading strategy 'STREAM' is not valid" in str(e_info.value)
        assert "DOWNLOAD, MOUNT, RUNAI_STREAMER" in str(e_info.value)

    @pytest.mark.parametrize(
        "model_server",
        [
            PREDICTOR.MODEL_SERVER_PYTHON,
            PREDICTOR.MODEL_SERVER_TF_SERVING,
            PREDICTOR.MODEL_SERVER_TRITON,
        ],
    )
    def test_loading_strategy_runai_streamer_on_non_vllm_raises(
        self, mocker, model_server
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        # Act + Assert
        with pytest.raises(ValueError) as e_info:
            predictor.Predictor(
                name="my_model",
                model_server=model_server,
                loading_strategy=PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER,
            )

        assert "is not supported by the" in str(e_info.value)
        assert "'DOWNLOAD, MOUNT'" in str(e_info.value)

    def test_loading_strategy_without_model_server_checks_only_the_value(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        # Act
        p = predictor.Predictor(
            name="my_model",
            model_server=None,
            loading_strategy=PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER,
        )

        # Assert
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER

    def test_loading_strategy_setter_validates(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        p = LLMPredictor(name="my_llm")

        # Act
        p.loading_strategy = PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER

        # Assert
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER
        p.loading_strategy = PREDICTOR.LOADING_STRATEGY_MOUNT
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_MOUNT
        with pytest.raises(ValueError, match="not valid"):
            p.loading_strategy = "INVALID"
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_MOUNT
        p.loading_strategy = None
        assert p.loading_strategy is None

    @pytest.mark.parametrize(
        "model_class, script_file, loading_strategy",
        [
            ("hsml.llm.model", None, PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER),
            ("hsml.triton.model", None, PREDICTOR.LOADING_STRATEGY_MOUNT),
            ("hsml.sklearn.model", "predictor.py", PREDICTOR.LOADING_STRATEGY_DOWNLOAD),
        ],
    )
    def test_for_model_propagates_loading_strategy(
        self, mocker, model_class, script_file, loading_strategy
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        import importlib

        model_module = importlib.import_module(model_class)
        model = model_module.Model(id=1, name="my_model", version=1)

        # Act
        p = predictor.Predictor.for_model(
            model,
            name="my_model",
            script_file=script_file,
            loading_strategy=loading_strategy,
        )

        # Assert
        assert p.loading_strategy == loading_strategy
        assert p.to_dict()["loadingStrategy"] == loading_strategy

    def test_for_model_rejects_loading_strategy_unsupported_by_the_model_server(
        self, mocker
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.triton.model import Model as TritonModel

        model = TritonModel(id=1, name="my_triton", version=1)

        # Act + Assert
        with pytest.raises(ValueError, match="not supported"):
            predictor.Predictor.for_model(
                model,
                name="my_triton",
                loading_strategy=PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER,
            )

    def test_update_from_response_json_preserves_loading_strategy(
        self, mocker, backend_fixtures
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_vllm_variant"
        ]["response"]

        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))
        p.loading_strategy = PREDICTOR.LOADING_STRATEGY_DOWNLOAD

        # Act
        p.update_from_response_json(copy.deepcopy(p_json))

        # Assert the refreshed object carries the backend's effective value
        assert p.loading_strategy == PREDICTOR.LOADING_STRATEGY_RUNAI_STREAMER

    # Triton

    def test_triton_image_tag_round_trip(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"]["get_deployment_triton_kserve"][
            "response"
        ]

        # Act
        p = predictor.Predictor.from_response_json(copy.deepcopy(p_json))
        serialized = p.to_dict()
        p2 = predictor.Predictor.from_response_json(serialized)

        # Assert
        assert p.model_server == PREDICTOR.MODEL_SERVER_TRITON
        assert p.model_framework == MODEL.FRAMEWORK_TRITON
        assert p.triton_image_tag == "26.09-py3"
        assert serialized["tritonImageTag"] == "26.09-py3"
        assert p2.triton_image_tag == p.triton_image_tag
        assert "vllmVariant" not in serialized
        assert "vllmImageTag" not in serialized

    def test_triton_predictor_wire_format(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.triton.predictor import Predictor as TritonPredictor

        # Act
        p = TritonPredictor(
            name="mytriton",
            inference_logger=inference_logger.InferenceLogger(kafka_topic=None),
            inference_batcher={"enabled": False},
            api_protocol=IE.API_PROTOCOL_GRPC,
        )
        serialized = p.to_dict()

        # Assert
        assert serialized["modelServer"] == PREDICTOR.MODEL_SERVER_TRITON
        assert serialized["modelFramework"] == MODEL.FRAMEWORK_TRITON
        assert serialized["apiProtocol"] == IE.API_PROTOCOL_GRPC
        assert serialized["tritonImageTag"] is None

    def test_non_triton_to_dict_does_not_emit_triton_image_tag(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            triton_image_tag="26.09-py3",
        )

        # Act
        serialized = p.to_dict()

        # Assert
        assert "tritonImageTag" not in serialized

    @pytest.mark.parametrize(
        ("option", "message"),
        [
            ({"script_file": "predictor.py"}, "Predictor scripts"),
            ({"transformer": {"script_file": "transformer.py"}}, "Transformers"),
            (
                {"inference_logger": {"mode": "ALL", "kafka_topic": {"name": "t"}}},
                "Inference logging",
            ),
            ({"inference_batcher": {"enabled": True}}, "Request batching"),
        ],
    )
    def test_triton_predictor_rejects_unsupported_options(
        self, mocker, option, message
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.triton.predictor import Predictor as TritonPredictor

        # Act + Assert
        with pytest.raises(ValueError, match=message):
            TritonPredictor(name="mytriton", **option)

    # Knative mode

    def test_knative_mode_none_omitted_from_to_dict(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)

        # Act
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
        )

        # Assert
        assert p.knative_mode is None
        assert "knativeMode" not in p.to_dict()

    def test_knative_mode_true_round_trip(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"]["get_deployments_singleton"]["response"][
            "items"
        ][0]

        # Act
        p = predictor.Predictor.from_response_json(p_json)
        p.knative_mode = True
        serialized = p.to_dict()
        p2 = predictor.Predictor.from_response_json(serialized)

        # Assert
        assert serialized["knativeMode"] is True
        assert p2.knative_mode is True

    def test_knative_mode_false_round_trip(self, mocker, backend_fixtures):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_vllm_variant"
        ]["response"]

        # Act
        p = predictor.Predictor.from_response_json(p_json)
        serialized = p.to_dict()
        p2 = predictor.Predictor.from_response_json(serialized)

        # Assert
        assert p.knative_mode is False
        assert serialized["knativeMode"] is False
        assert p2.knative_mode is False

    def test_extract_fields_from_json_reads_knative_mode(
        self, mocker, backend_fixtures
    ):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        p_json = backend_fixtures["predictor"][
            "get_deployment_vllm_kserve_vllm_variant"
        ]["response"]

        # Act
        # extract_fields_from_json expects decamelized input, as on the real
        # from_response_json path (the backend sends camelCase knativeMode).
        import humps

        kwargs = predictor.Predictor.extract_fields_from_json(humps.decamelize(p_json))

        # Assert
        assert kwargs["knative_mode"] is False

    def test_effective_knative_mode_defaults_standard_for_vllm(self, mocker):
        # Arrange: vLLM predictors default to Standard mode, so client-side scale-to-zero and KPA-only defaults must not kick in even though the cluster forces scale-to-zero.
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )

        # Act
        p = predictor.Predictor(
            name="my_llm",
            model_server=PREDICTOR.MODEL_SERVER_VLLM,
            model_framework=MODEL.FRAMEWORK_LLM,
            serving_tool=PREDICTOR.SERVING_TOOL_KSERVE,
        )

        # Assert
        assert p.knative_mode is None
        assert p.resources.num_instances == SCALING_CONFIG.MIN_NUM_INSTANCES
        assert p.scaling_configuration.min_instances == SCALING_CONFIG.MIN_NUM_INSTANCES
        assert p.scaling_configuration.scale_metric is None

    def test_effective_knative_mode_explicit_true_forces_scale_to_zero_for_vllm(
        self, mocker
    ):
        # Arrange: an explicit knative_mode=True overrides the vLLM standard default.
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )

        # Act
        p = predictor.Predictor(
            name="my_llm",
            model_server=PREDICTOR.MODEL_SERVER_VLLM,
            model_framework=MODEL.FRAMEWORK_LLM,
            serving_tool=PREDICTOR.SERVING_TOOL_KSERVE,
            knative_mode=True,
        )

        # Assert
        assert p.resources.num_instances == 0
        assert p.scaling_configuration.min_instances == 0
        assert p.scaling_configuration.scale_metric.name == "CONCURRENCY"

    def test_effective_knative_mode_false_skips_kpa_defaults_for_non_vllm(self, mocker):
        # Arrange: an explicit knative_mode=False (Standard mode) must not force
        # scale-to-zero nor fill the Knative-only scaling defaults.
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )

        # Act
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            serving_tool=PREDICTOR.SERVING_TOOL_KSERVE,
            knative_mode=False,
        )

        # Assert
        assert p.resources.num_instances == SCALING_CONFIG.MIN_NUM_INSTANCES
        assert p.scaling_configuration.min_instances == SCALING_CONFIG.MIN_NUM_INSTANCES
        assert p.scaling_configuration.scale_metric is None

    def test_to_dict_resolves_default_transformer_instances_mode_aware(self, mocker):
        # Arrange: a default-built transformer assumes Knative mode (scale-to-zero) at
        # construction; serializing under a Standard-mode predictor must lift it to one
        # instance or the backend rejects the deployment on scale-to-zero clusters.
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            serving_tool=PREDICTOR.SERVING_TOOL_KSERVE,
            knative_mode=False,
            transformer=transformer.Transformer(script_file="t.py"),
        )

        # Act
        serialized = p.to_dict()

        # Assert
        assert serialized["requestedTransformerInstances"] == 1

        # Act: the same transformer under Knative mode keeps the scale-to-zero default
        p.knative_mode = True
        serialized = p.to_dict()

        # Assert
        assert serialized["requestedTransformerInstances"] == 0

    def test_effective_knative_mode_defaults_to_standard_for_every_model_server(
        self, mocker
    ):
        # Arrange: the pre-existing behavior (knative_mode=None, non-vLLM) is preserved.
        self._mock_serving_variables(
            mocker, SERVING_NUM_INSTANCES_NO_LIMIT, force_scale_to_zero=True
        )

        # Act
        p = predictor.Predictor(
            name="my_model",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            model_name="my_model",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_SKLEARN,
            serving_tool=PREDICTOR.SERVING_TOOL_KSERVE,
        )

        # Assert: at least one instance, the metric left to the backend's Standard-mode default.
        assert p.knative_mode is None
        assert p.resources.num_instances == 1
        assert p.scaling_configuration.min_instances == 1
        assert p.scaling_configuration.scale_metric is None

    def test_llm_predictor_does_not_hardcode_knative_mode(self, mocker):
        # Arrange: the LLM predictor subclass must not force a client-side
        # default; None flows through untouched so the backend decides.
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        # Act
        p = LLMPredictor(name="my_llm")

        # Assert
        assert p.knative_mode is None

    def test_llm_predictor_propagates_explicit_knative_mode(self, mocker):
        # Arrange
        self._mock_serving_variables(mocker, SERVING_NUM_INSTANCES_NO_LIMIT)
        from hsml.llm.predictor import Predictor as LLMPredictor

        # Act
        p = LLMPredictor(name="my_llm", knative_mode=True)

        # Assert
        assert p.knative_mode is True

    # auxiliary methods

    def _triton_predictor(self):
        return predictor.Predictor(
            name="mytriton",
            model_server=PREDICTOR.MODEL_SERVER_TRITON,
            model_name="tritonmodel",
            model_version=1,
            model_framework=MODEL.FRAMEWORK_TRITON,
        )

    def _mock_serving_variables(
        self,
        mocker,
        num_instances,
        force_scale_to_zero=False,
        is_saas_connection=False,
        is_kserve_installed=True,
    ):
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=num_instances,
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required",
            return_value=force_scale_to_zero,
        )
        mocker.patch(
            "hopsworks_common.client._is_saas_connection",
            return_value=is_saas_connection,
        )
        mocker.patch(
            "hopsworks_common.client._is_kserve_installed",
            return_value=is_kserve_installed,
        )


class TestPredictorDefaultPredictor:
    """`Predictor.for_model` resolution of the default predictor and the schema, and `for_feature_view`."""

    def _mock(self, mocker, kserve=True):
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=[-1],
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required", return_value=False
        )
        mocker.patch("hopsworks_common.client._is_saas_connection", return_value=False)
        mocker.patch(
            "hopsworks_common.client._is_kserve_installed", return_value=kserve
        )

    def _model(
        self, mocker, framework=MODEL.FRAMEWORK_PYTHON, feature_view="fv", td_version=3
    ):
        from tests.test_deployment_schema import _fv

        m = mocker.Mock()
        m.name, m.version, m.model_path, m.framework = (
            "m",
            1,
            "/Projects/p/Models/m",
            framework,
        )
        m.training_dataset_version = td_version
        m.model_schema = {
            "output_schema": {"columnar_schema": [{"name": "label", "type": "int"}]}
        }
        m._feature_view = _fv() if feature_view else None
        m.get_feature_view.return_value = m._feature_view
        return m

    def test_automatic_for_python_model_with_feature_view(self, mocker):
        self._mock(mocker)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )

        predictor.Predictor.for_model(
            self._model(mocker), name="d", passed_features=["amount"]
        )

        assert captured["default_predictor"] is True
        assert [f.name for f in captured["schema"].passed_features] == ["amount"]
        assert captured["schema"].output["columns"] == [
            {"name": "label", "type": "int"}
        ]
        assert "passed_features" not in captured

    @pytest.mark.parametrize(
        "kwargs, framework, feature_view, kserve",
        [
            ({"script_file": "s.py"}, MODEL.FRAMEWORK_PYTHON, "fv", True),
            ({"transformer": "t"}, MODEL.FRAMEWORK_PYTHON, "fv", True),
            ({}, MODEL.FRAMEWORK_SKLEARN, "fv", True),
            ({}, MODEL.FRAMEWORK_PYTHON, None, True),
            ({}, MODEL.FRAMEWORK_PYTHON, "fv", False),
        ],
    )
    def test_automatic_stays_off(self, mocker, kwargs, framework, feature_view, kserve):
        self._mock(mocker, kserve=kserve)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )

        predictor.Predictor.for_model(
            self._model(mocker, framework, feature_view), name="d", **kwargs
        )

        assert captured["default_predictor"] is False
        assert captured["schema"] is None

    def test_forced_without_feature_view_serves_the_passed_features(self, mocker):
        self._mock(mocker)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )
        model = self._model(mocker, feature_view=None)
        model.model_schema = None

        predictor.Predictor.for_model(
            model, name="d", default_predictor=True, passed_features=["amount", "age"]
        )

        schema = captured["schema"]
        assert captured["default_predictor"] is True
        assert schema.serving_keys == [] and schema.feature_view is None
        assert [(f.name, f.type) for f in schema.passed_features] == [
            ("amount", None),
            ("age", None),
        ]
        assert schema.unresolved == ["amount", "age"]
        with pytest.raises(ValueError, match="passed_features"):
            predictor.Predictor.for_model(model, name="d", default_predictor=True)

    def test_forced_reports_first_unmet_condition(self, mocker):
        self._mock(mocker)
        mocker.patch("hopsworks_common.util._get_predictor_for_model", return_value="p")

        with pytest.raises(ValueError, match="framework is TENSORFLOW"):
            predictor.Predictor.for_model(
                self._model(mocker, MODEL.FRAMEWORK_TENSORFLOW),
                name="d",
                default_predictor=True,
            )
        no_fv = self._model(mocker, feature_view=None)
        no_fv.model_schema = None
        with pytest.raises(ValueError, match="no feature view"):
            predictor.Predictor.for_model(no_fv, name="d", default_predictor=True)

    @pytest.mark.parametrize(
        "kwargs, expected",
        [
            ({}, IE.API_PROTOCOL_REST),
            ({"api_protocol": IE.API_PROTOCOL_GRPC}, IE.API_PROTOCOL_GRPC),
            (
                {"default_predictor": True, "api_protocol": IE.API_PROTOCOL_GRPC},
                IE.API_PROTOCOL_GRPC,
            ),
        ],
    )
    def test_the_chosen_api_protocol_reaches_the_predictor(
        self, mocker, kwargs, expected
    ):
        """REST is the default, and the default predictor serves either protocol."""
        self._mock(mocker)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )

        deployed = predictor.Predictor.for_model(
            self._model(mocker), name="d", **kwargs
        )

        assert captured["default_predictor"] is True
        assert (captured.get("api_protocol") or IE.API_PROTOCOL_REST) == expected
        assert deployed == "predictor"

    def test_forced_sklearn_and_custom_script_keep_schema(self, mocker):
        self._mock(mocker)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )

        predictor.Predictor.for_model(
            self._model(mocker, MODEL.FRAMEWORK_SKLEARN),
            name="d",
            default_predictor=True,
            script_file="sub.py",
        )

        assert captured["default_predictor"] is True
        assert captured["script_file"] == "sub.py"
        assert captured["schema"].inferred is True

    def test_passed_features_without_default_predictor_or_schema_together(self, mocker):
        self._mock(mocker)
        mocker.patch("hopsworks_common.util._get_predictor_for_model", return_value="p")

        with pytest.raises(ValueError, match="only applies to the default predictor"):
            predictor.Predictor.for_model(
                self._model(mocker),
                name="d",
                script_file="s.py",
                passed_features=["amount"],
            )
        with pytest.raises(ValueError, match="either schema or passed_features"):
            predictor.Predictor.for_model(
                self._model(mocker),
                name="d",
                passed_features=["amount"],
                schema={"serving_keys": ["cc_num"]},
            )

    def test_training_dataset_check_on_model(self, mocker):
        from tests.test_deployment_schema import _fv, _tf

        self._mock(mocker)
        mocker.patch("hopsworks_common.util._get_predictor_for_model", return_value="p")
        model = self._model(mocker, td_version=None)
        model._feature_view = _fv(
            transformation_functions=[_tf("min_max_scaler", ["amount"], True)]
        )

        with pytest.raises(
            ValueError, match="min_max_scaler\\(amount\\).*create_model"
        ):
            predictor.Predictor.for_model(model, name="d")

    def test_manual_schema_must_refine_inferred(self, mocker):
        from hsml.deployment_schema import DeploymentSchema

        self._mock(mocker)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )
        refined = DeploymentSchema(
            serving_keys=["cc_num", "account_id"],
            request_parameters=[{"name": "transaction_time", "type": "timestamp"}],
        )

        predictor.Predictor.for_model(
            self._model(mocker), name="d", default_predictor=True, schema=refined
        )
        assert captured["schema"] is refined

        with pytest.raises(ValueError, match="serving_keys differ"):
            predictor.Predictor.for_model(
                self._model(mocker),
                name="d",
                default_predictor=True,
                schema=DeploymentSchema(serving_keys=["cc_num"]),
            )

    def test_manual_schema_carries_its_passed_features(self, mocker):
        from hsml.deployment_schema import DeploymentSchema

        self._mock(mocker)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )
        manual = DeploymentSchema(
            serving_keys=["cc_num", "account_id"],
            passed_features=[{"name": "amount", "type": "double"}],
            request_parameters=[{"name": "transaction_time", "type": "timestamp"}],
        )

        predictor.Predictor.for_model(
            self._model(mocker), name="d", default_predictor=True, schema=manual
        )
        assert captured["schema"] is manual

        # the schema's passed features go through the same checks as passed_features=
        with pytest.raises(ValueError, match="is a label"):
            predictor.Predictor.for_model(
                self._model(mocker),
                name="d",
                default_predictor=True,
                schema=DeploymentSchema(
                    serving_keys=["cc_num", "account_id"],
                    passed_features=["fraud"],
                    request_parameters=["transaction_time"],
                ),
            )

    def test_feature_view_resolved_by_name_when_provenance_has_no_link_yet(
        self, mocker
    ):
        from tests.test_deployment_schema import _fv

        self._mock(mocker)
        captured = {}
        mocker.patch(
            "hopsworks_common.util._get_predictor_for_model",
            side_effect=lambda model, **kw: captured.update(kw) or "predictor",
        )
        model = self._model(mocker)
        # right after save(): the response names the view, provenance knows nothing
        model._feature_view = {"name": "fv", "version": 2}
        model.get_feature_view.return_value = None
        fs = mocker.Mock()
        fs.get_feature_view.return_value = _fv()
        mocker.patch(
            "hopsworks._connected_project",
            mocker.Mock(get_feature_store=lambda: fs),
            create=True,
        )

        predictor.Predictor.for_model(model, name="d")

        fs.get_feature_view.assert_called_once_with("fv", 2)
        assert captured["default_predictor"] is True
        assert captured["schema"] is not None

    def test_reserved_env_vars_refused(self, mocker):
        self._mock(mocker)
        with pytest.raises(ValueError, match="SERVING_SCHEMA_ID"):
            predictor.Predictor.for_model(
                self._model(mocker), name="d", env_vars={"SERVING_SCHEMA_ID": "x"}
            )

    def test_for_feature_view(self, mocker):
        from tests.test_deployment_schema import _fv

        self._mock(mocker)
        fv = _fv()
        fv.get_last_accessed_training_dataset = lambda: 5

        p = predictor.Predictor.for_feature_view(fv, passed_features=["amount"])

        assert p.name == "fv2"
        assert p.default_predictor is True
        assert (
            p.has_feature_view
            and p.feature_view_name == "fv"
            and p.feature_view_version == 2
        )
        assert p.env_vars["SERVING_TRAINING_DATASET_VERSION"] == "5"
        assert p.env_vars["SERVING_SCRIPT_KIND"] == "predictor"
        assert p.schema.output["kind"] == "feature_vectors"
        assert [f.name for f in p.schema.passed_features] == ["amount"]
        assert p.model_name is None and "modelName" not in p.to_dict()

    def test_for_feature_view_manual_schema_with_passed_features(self, mocker):
        from hsml.deployment_schema import DeploymentSchema

        from tests.test_deployment_schema import _fv

        self._mock(mocker)
        fv = _fv()
        fv.get_last_accessed_training_dataset = lambda: 5
        manual = DeploymentSchema(
            serving_keys=["cc_num", "account_id"],
            passed_features=[{"name": "amount", "type": "double"}],
            request_parameters=[{"name": "transaction_time", "type": "timestamp"}],
            output={"kind": "feature_vectors", "columns": []},
        )

        p = predictor.Predictor.for_feature_view(fv, schema=manual)

        assert p.schema == manual
        assert [f.name for f in p.schema.passed_features] == ["amount"]

    def test_for_feature_view_requires_training_dataset_for_statistics(self, mocker):
        from tests.test_deployment_schema import _fv, _tf

        self._mock(mocker)
        fv = _fv(transformation_functions=[_tf("min_max_scaler", ["amount"], True)])
        fv.get_last_accessed_training_dataset = lambda: None

        with pytest.raises(
            ValueError, match="min_max_scaler\\(amount\\).*deploy\\(\\)"
        ):
            predictor.Predictor.for_feature_view(fv)

    def test_for_feature_view_script_needs_handover(self, mocker, tmp_path):
        from tests.test_deployment_schema import _fv

        self._mock(mocker)
        script = tmp_path / "custom.py"
        script.write_text("class Predict: pass\n")

        with pytest.raises(ValueError, match="run_kserve_wrapper"):
            predictor.Predictor.for_feature_view(
                _fv(), training_dataset_version=1, script_file=str(script)
            )

        # mentioning the hand-over is not calling it
        script.write_text(
            "from hsml.default_predictor import run_kserve_wrapper\n"
            "# call run_kserve_wrapper() at the end\n"
        )
        with pytest.raises(ValueError, match="run_kserve_wrapper"):
            predictor.Predictor.for_feature_view(
                _fv(), training_dataset_version=1, script_file=str(script)
            )

        # a call that never runs at import time does not hand over either
        script.write_text(
            "from hsml.default_predictor import run_kserve_wrapper\n"
            "def main():\n"
            "    run_kserve_wrapper()\n"
        )
        with pytest.raises(ValueError, match="run_kserve_wrapper"):
            predictor.Predictor.for_feature_view(
                _fv(), training_dataset_version=1, script_file=str(script)
            )

        script.write_text(
            "from hsml import default_predictor\n"
            'if __name__ == "__main__":\n'
            "    default_predictor.run_kserve_wrapper()\n"
        )
        p = predictor.Predictor.for_feature_view(
            _fv(), training_dataset_version=1, script_file=str(script)
        )
        assert p.script_file == str(script)


class TestPredictorLlm:
    def _predictor(self, mocker, **kwargs):
        mocker.patch(
            "hopsworks_common.client._get_serving_num_instances_limits",
            return_value=-1,
        )
        mocker.patch(
            "hopsworks_common.client._is_scale_to_zero_required", return_value=False
        )
        mocker.patch("hopsworks_common.client._is_saas_connection", return_value=False)
        mocker.patch("hopsworks_common.client._is_kserve_installed", return_value=True)
        return predictor.Predictor(
            name="my_agent",
            model_server=PREDICTOR.MODEL_SERVER_PYTHON,
            script_file="/Projects/p/Resources/agents/my_agent/agent.py",
            **kwargs,
        )

    def test_to_dict_sends_the_pick(self, mocker):
        p = self._predictor(mocker, llm={"source": "SHARED", "id": "owner/dep"})

        assert p.to_dict()["llm"] == {"source": "SHARED", "id": "owner/dep"}

    def test_to_dict_leaves_an_untouched_pick_out(self, mocker):
        assert "llm" not in self._predictor(mocker).to_dict()

    def test_to_dict_sends_the_explicit_default(self, mocker):
        p = self._predictor(mocker)

        p.llm = {"source": "DEFAULT"}

        assert p.to_dict()["llm"] == {"source": "DEFAULT"}

    def test_response_pick_is_read_and_not_resent(self, mocker):
        p = self._predictor(mocker)
        body = p.to_dict()
        body["llm"] = {"source": "PROJECT", "id": "mymodel"}

        p.update_from_response_json(body)

        assert p.llm == {"source": "PROJECT", "id": "mymodel"}
        assert "llm" not in p.to_dict()

    def test_null_response_clears_the_local_value(self, mocker):
        p = self._predictor(mocker)
        p.llm = {"source": "DEFAULT"}
        body = p.to_dict()
        body["llm"] = None

        p.update_from_response_json(body)

        assert p.llm is None
        assert "llm" not in p.to_dict()

    @pytest.mark.parametrize(
        "llm", ["gpt", {"source": "OTHER", "id": "x"}, {"source": "PROJECT"}]
    )
    def test_invalid_pick_is_refused(self, mocker, llm):
        with pytest.raises(ValueError):
            self._predictor(mocker, llm=llm)
