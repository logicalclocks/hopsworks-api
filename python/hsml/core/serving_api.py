#
#   Copyright 2022 Logical Clocks AB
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

import json
import logging
import threading
from typing import Any

import requests
from hopsworks_common import tag
from hopsworks_common.client.exceptions import ModelServingException, RestAPIError
from hopsworks_common.constants import INFERENCE_LOGGER
from hopsworks_common.util import _warn_without_failing
from hsml import (
    client,
    decorators,
    deployable_component_logs,
    deployment,
    deployment_version,
    inference_endpoint,
    predictor_state,
)
from hsml.client.istio.utils.infer_type import (
    InferInput,
    InferOutput,
    InferRequest,
)
from hsml.constants import INFERENCE_ENDPOINTS as IE
from hsml.constants import PREDICTOR


_logger = logging.getLogger(__name__)
# Guards the lazy creation of the gRPC channel of a deployment object that has no lock of its own.
# Concurrent first callers would otherwise each build one and keep only the last, leaking the rest for the lifetime of the object.
_GRPC_CHANNEL_LOCK = threading.Lock()


class ServingApi:
    def __init__(self):
        pass

    @decorators._catch_not_found("hsml.deployment.Deployment", fallback_return=None)
    def _get_by_id(self, id: int) -> deployment.Deployment | None:
        """Get the metadata of a deployment with a certain id.

        Parameters:
            id: Id of the deployment.

        Returns:
            Deployment metadata object.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            str(id),
        ]
        query_params = {"expand": ["mandatorytags"]}

        deployment_json = _client._send_request(
            "GET", path_params, query_params=query_params
        )
        deployment_instance = deployment.Deployment.from_response_json(deployment_json)
        deployment_instance.model_registry_id = _client._project_id
        deployment_instance.project_name = _client._project_name
        return deployment_instance

    @decorators._catch_not_found("hsml.deployment.Deployment", fallback_return=None)
    def _get(self, name: str) -> deployment.Deployment | None:
        """Get the metadata of a deployment with a certain name.

        Parameters:
            name: Name of the deployment.

        Returns:
            Deployment metadata object.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving"]
        query_params = {"name": name, "expand": ["mandatorytags"]}

        deployment_json = _client._send_request(
            "GET", path_params, query_params=query_params
        )
        deployment_instance = deployment.Deployment.from_response_json(deployment_json)
        deployment_instance.model_registry_id = _client._project_id
        deployment_instance.project_name = _client._project_name
        return deployment_instance

    def _get_all(
        self, model_name: str = None, status: str = None
    ) -> list[deployment.Deployment]:
        """Get the metadata of all deployments.

        Parameters:
            model_name: filter deployments by model name
            status: filter deployments by status

        Returns:
            List of deployment metadata objects.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving"]
        query_params = {
            "model": model_name,
            "status": status.capitalize() if status is not None else None,
        }
        deployments_json = _client._send_request(
            "GET", path_params, query_params=query_params
        )
        deployment_instances = deployment.Deployment.from_response_json(
            deployments_json
        )
        for deployment_instance in deployment_instances:
            deployment_instance.model_registry_id = _client._project_id
            deployment_instance.project_name = _client._project_name
        return deployment_instances

    def _set_tag(
        self, deployment_instance: deployment.Deployment, name: str, value: Any
    ) -> None:
        """Attach a name/value tag to a deployment.

        A tag consists of a name/value pair.
        Tag names are unique identifiers.
        The value of a tag can be any valid json - primitives, arrays or json objects.

        Parameters:
            deployment_instance: deployment instance to attach the tag to
            name: name of the tag to be added
            value: value of the tag to be added
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            str(deployment_instance.id),
            "tags",
            name,
        ]
        headers = {"content-type": "application/json"}
        json_value = tag.Tag._encode(value)
        _client._send_request("PUT", path_params, headers=headers, data=json_value)

    def _delete_tag(
        self, deployment_instance: deployment.Deployment, name: str
    ) -> None:
        """Delete a tag attached to a deployment.

        Tag names are unique identifiers.

        Parameters:
            deployment_instance: deployment instance to delete the tag from
            name: name of the tag to be removed
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            str(deployment_instance.id),
            "tags",
            name,
        ]
        _client._send_request("DELETE", path_params)

    @decorators._catch_not_found("hopsworks_common.tag.Tag", fallback_return={})
    def _get_tags(self, deployment_instance: deployment.Deployment) -> dict[str, Any]:
        """Get all tags attached to a deployment.

        Parameters:
            deployment_instance: deployment instance to get the tags from

        Returns:
            dict of tag name/values
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            str(deployment_instance.id),
            "tags",
        ]
        return {
            t._name: t._value
            for t in tag.Tag.from_response_json(
                _client._send_request("GET", path_params)
            )
        }

    @decorators._catch_not_found("hopsworks_common.tag.Tag", fallback_return=None)
    def _get_tag(
        self, deployment_instance: deployment.Deployment, name: str
    ) -> Any | None:
        """Get the tag with a specific name attached to a deployment.

        Parameters:
            deployment_instance: deployment instance to get the tag from
            name: tag name

        Returns:
            the tag value, or `None` if it does not exist
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            str(deployment_instance.id),
            "tags",
            name,
        ]
        tags = {
            t._name: t._value
            for t in tag.Tag.from_response_json(
                _client._send_request("GET", path_params)
            )
        }
        return tags.get(name)

    def _get_inference_endpoints(self) -> list[inference_endpoint.InferenceEndpoint]:
        """Get inference endpoints.

        Returns:
            Inference endpoints for the current project.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "inference", "endpoints"]
        endpoints_json = _client._send_request("GET", path_params)
        return inference_endpoint.InferenceEndpoint.from_response_json(endpoints_json)

    def _get_vllm_image_tags(self) -> dict[str, Any]:
        """Get the vLLM runtime image tags the cluster advertises.

        Returns:
            One entry per vLLM variant, each with its advertised tags and the default tag.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving", "vllmImageTags"]
        return _client._send_request("GET", path_params)

    def _get_triton_image_tags(self) -> dict[str, Any]:
        """Get the Triton Inference Server image tags the cluster advertises.

        Returns:
            The advertised tags and the default tag; no tags and no default when Triton is not enabled on the cluster.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving", "tritonImageTags"]
        return _client._send_request("GET", path_params)

    def _get_llm_gateway(self) -> dict[str, Any]:
        """Get the LLM gateway switch and whether the cluster publishes the endpoint.

        Returns:
            A dict with the keys `enabled`, `available` and `defaultRoutable`, among others.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving", "llmGateway"]
        return _client._send_request("GET", path_params)

    def _get_llm_models(
        self, project_id: int | None = None, timeout: float | None = None
    ) -> dict[str, Any]:
        """Get the models the project's workloads can use through its LLM gateway and the project default model.

        Parameters:
            project_id: The project to read, or `None` for the session's project.
            timeout: Seconds to wait for the connection and for the answer, or `None` for no limit.

        Returns:
            The backend's model list, with the keys `available`, `reason`, `items`, `defaultModel` and `defaultRoutable`.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            project_id if project_id is not None else _client._project_id,
            "llm",
            "models",
        ]
        return _client._send_request("GET", path_params, timeout=timeout)

    def _set_llm_default(
        self, project_id: int, pick: dict[str, str] | None
    ) -> dict[str, Any]:
        """Set or clear the project's default model.

        Parameters:
            project_id: The project whose default changes.
            pick: The normalized `{"source", "id"}` pick, or `None` to clear the default.

        Returns:
            The backend's model list, as `_get_llm_models` returns it.
        """
        _client = client._get_instance()
        path_params = ["project", project_id, "llm", "default"]
        # A missing defaultModel reads as unchanged, so clearing is sent as source NONE.
        body = {"defaultModel": pick or {"source": "NONE"}}
        return self._send_switch("PUT", path_params, body)

    def _set_llm_gateway(self, enabled: bool) -> dict[str, Any]:
        """Switch the LLM gateway on or off for the whole project.

        Parameters:
            enabled: Whether the LLM gateway serves the project's deployments.

        Returns:
            A dict with the keys `enabled`, `available` and `defaultRoutable`, among others.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving", "llmGateway"]
        return self._send_switch("PUT", path_params, {"enabled": enabled})

    def _set_deployment_llm_gateway(
        self, deployment_instance: deployment.Deployment, enabled: bool
    ):
        """Switch one deployment on or off the LLM gateway.

        Parameters:
            deployment_instance: Metadata object of the deployment.
            enabled: Whether the LLM gateway serves the deployment.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "llmGateway",
        ]
        return self._send_switch("POST", path_params, {"enabled": enabled})

    def _get_deployment_sharing(
        self, deployment_instance: deployment.Deployment
    ) -> dict[str, Any]:
        """Get the projects a deployment is shared with.

        Parameters:
            deployment_instance: Metadata object of the deployment.

        Returns:
            A dict with the keys `allProjects` and `projects` (project names).
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "sharing",
        ]
        return _client._send_request("GET", path_params)

    def _change_deployment_sharing(
        self,
        deployment_instance: deployment.Deployment,
        all_projects: bool | None,
        add: list[str],
        remove: list[str],
    ) -> dict[str, Any] | None:
        """Change the projects a deployment is shared with, applied by the backend to what it stores.

        Parameters:
            deployment_instance: Metadata object of the deployment.
            all_projects: Whether the deployment is shared with every project; `None` keeps the stored value.
            add: Names of the projects to share with.
            remove: Names of the projects to stop sharing with.

        Returns:
            A dict with the keys `allProjects` and `projects`.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "sharing",
        ]
        body: dict[str, Any] = {"add": add, "remove": remove}
        if all_projects is not None:
            body["allProjects"] = all_projects
        return self._send_switch("PATCH", path_params, body)

    def _send_switch(
        self, method: str, path_params: list, body: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Send a switch or access change and return the response body, if any.

        The backend answers 202 when it stored the change but could not apply it yet; it retries on its own.
        """
        _client = client._get_instance()
        response = _client._send_request(
            method,
            path_params,
            headers={"content-type": "application/json"},
            data=json.dumps(body),
            stream=True,
        )
        if response.status_code == 202:
            _logger.info("The change is saved; the backend applies it within a minute.")
        return response.json() if response.content else None

    def _get_schema(
        self,
        deployment_id: int,
        schema_id: str | None = None,
        format: str = "schema",
    ) -> dict[str, Any]:
        """Fetch a deployment schema document from the backend.

        Parameters:
            deployment_id: Id of the deployment.
            schema_id: A schema the deployment has published; defaults to the one its current revision serves.
            format: `schema`, `jsonschema`, or `openapi`.

        Returns:
            The document as parsed JSON.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            str(deployment_id),
            "schema",
        ]
        query_params = {"format": format, "schemaId": schema_id}
        return _client._send_request("GET", path_params, query_params=query_params)

    def _put(
        self, deployment_instance: deployment.Deployment, new_version: bool = False
    ) -> deployment.Deployment:
        """Save deployment metadata to model serving.

        Parameters:
            deployment_instance: Metadata object of deployment to be saved.
            new_version: Store the update as a new version of the deployment instead of editing the active one.

        Returns:
            Updated metadata object of the deployment.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving"]
        headers = {"content-type": "application/json"}
        query_params = {"newVersion": "true"} if new_version else None

        # Read before the call: the response re-initialises the predictor.
        requested_logging = _inference_logging_mode(deployment_instance)
        deployment_instance = deployment_instance.update_from_response_json(
            _client._send_request(
                "PUT",
                path_params,
                query_params=query_params,
                headers=headers,
                data=deployment_instance.json(),
            )
        )
        if (
            requested_logging is not None
            and _inference_logging_mode(deployment_instance) is None
        ):
            _warn_without_failing(
                f"Deployment {deployment_instance.name} was saved without the inference logging it asked for ({requested_logging}), "
                "as the backend does for a project whose Kafka is external, such as a project on a satellite cluster. "
                "Its predictions are not logged."
            )
        deployment_instance.model_registry_id = _client._project_id
        deployment_instance.project_name = _client._project_name
        return deployment_instance

    @staticmethod
    def _is_versions_endpoint_missing(e: RestAPIError) -> bool:
        """Whether a 404 means the backend predates deployment versions.

        A deleted deployment is a 404 too, but it carries the deployment-not-found code.
        """
        return (
            e.response.status_code == 404
            and getattr(e, "error_code", None)
            != deployment.Deployment.NOT_FOUND_ERROR_CODE
        )

    def _supports_versions(self, deployment_instance: deployment.Deployment) -> bool:
        """Whether the backend keeps deployment versions; one that predates them has no versions endpoint."""
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "versions",
        ]
        try:
            _client._send_request(
                "GET", path_params, query_params={"offset": 0, "limit": 1}
            )
        except RestAPIError as e:
            if self._is_versions_endpoint_missing(e):
                return False
            raise
        return True

    def _get_versions(
        self, deployment_instance: deployment.Deployment
    ) -> list[deployment_version.DeploymentVersion]:
        """Get every retained configuration version of a deployment, newest first.

        Raises:
            ModelServingException: If the deployment is not saved yet or the backend predates deployment versions.
        """
        if deployment_instance.id is None:
            raise ModelServingException(
                "The deployment has not been saved yet, so it has no versions."
            )
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "versions",
        ]
        versions = {}
        offset = 0
        limit = 100
        while True:
            try:
                response = _client._send_request(
                    "GET", path_params, query_params={"offset": offset, "limit": limit}
                )
            except RestAPIError as e:
                if self._is_versions_endpoint_missing(e):
                    raise ModelServingException(
                        "Deployment versioning requires a newer Hopsworks release."
                    ) from e
                raise
            page = deployment_version.DeploymentVersion.from_response_json(response)
            for item in page:
                versions[item.version] = item
            offset += len(page)
            count = response.get("count")
            if not page or count is None or offset >= count:
                return sorted(versions.values(), key=lambda v: v.version, reverse=True)

    def _rollback(
        self, deployment_instance: deployment.Deployment, version: int
    ) -> deployment.Deployment:
        """Make an earlier version of the deployment the active one.

        Parameters:
            deployment_instance: Metadata object of the deployment.
            version: The version to activate.

        Returns:
            The deployment metadata object, updated from the response.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "rollback",
        ]
        headers = {"content-type": "application/json"}
        deployment_instance = deployment_instance.update_from_response_json(
            _client._send_request(
                "POST",
                path_params,
                headers=headers,
                data=json.dumps({"version": version}),
            )
        )
        deployment_instance.model_registry_id = _client._project_id
        deployment_instance.project_name = _client._project_name
        return deployment_instance

    def _set_tracing(
        self,
        deployment_instance: deployment.Deployment,
        active: bool | None,
        sampling_percentage: float | None,
        duration_days: int | None = None,
    ) -> dict[str, Any]:
        """Switch a running deployment's tracing without redeploying it, returning the stored tracing config."""
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "tracing",
        ]
        body = {}
        if active is not None:
            body["active"] = active
        if sampling_percentage is not None:
            body["samplingPercentage"] = sampling_percentage
        if duration_days is not None:
            body["durationDays"] = duration_days
        return _client._send_request(
            "PUT",
            path_params,
            headers={"content-type": "application/json"},
            data=json.dumps(body),
        )

    def _delete_traces(
        self,
        deployment_instance: deployment.Deployment,
        until_ms: int | None,
        batch_size: int,
    ) -> int:
        """Delete one batch of the deployment's trace rows, returning the rows deleted."""
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "otel",
            "servings",
            deployment_instance.id,
            "traces",
        ]
        query_params = {"batchSize": batch_size}
        if until_ms is not None:
            query_params["until"] = until_ms
        return _client._send_request("DELETE", path_params, query_params)["deleted"]

    def _post(self, deployment_instance: deployment.Deployment, action: str):
        """Perform an action on the deployment.

        Parameters:
            deployment_instance: Metadata object of the deployment.
            action: Action to perform on the deployment (i.e., START or STOP).
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
        ]
        query_params = {"action": action}
        return _client._send_request("POST", path_params, query_params=query_params)

    def _delete(self, deployment_instance: deployment.Deployment):
        """Delete the deployment and metadata.

        Parameters:
            deployment_instance: Metadata object of the deployment to delete.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
        ]
        return _client._send_request("DELETE", path_params)

    def _get_state(
        self, deployment_instance: deployment.Deployment
    ) -> predictor_state.PredictorState:
        """Get the state of a given deployment.

        Parameters:
            deployment_instance: Metadata object of the deployment to get state of.

        Returns:
            Predictor state.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            str(deployment_instance.id),
        ]
        deployment_json = _client._send_request("GET", path_params)
        return predictor_state.PredictorState.from_response_json(deployment_json)

    def _reset_changes(
        self, deployment_instance: deployment.Deployment
    ) -> deployment.Deployment:
        """Reset a given deployment to the original values in the Hopsworks instance.

        Parameters:
            deployment_instance: Metadata object of the deployment to reset.

        Returns:
            Deployment with reset values.
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "serving"]
        query_params = {"name": deployment_instance.name}
        deployment_json = _client._send_request(
            "GET", path_params, query_params=query_params
        )
        deployment_aux = deployment_instance.update_from_response_json(deployment_json)
        # TODO: remove when model_registry_id is added properly to deployments in backend
        deployment_aux.model_registry_id = _client._project_id
        deployment_aux.project_name = _client._project_name
        return deployment_aux

    def _send_inference_request(
        self,
        deployment_instance: deployment.Deployment,
        data: dict | list[InferInput],
        through_hopsworks: bool = False,
    ) -> dict | list[InferOutput]:
        """Send inference requests to a deployment with a certain id.

        Parameters:
            deployment_instance: Metadata object of the deployment to be used for the prediction.
            data: Payload of the inference request.
            through_hopsworks: Whether to send the inference request through the Hopsworks REST API or not.

        Returns:
            Inference response.
        """
        if deployment_instance.api_protocol == IE.API_PROTOCOL_REST:
            # REST protocol, use hopsworks or istio client
            return self._send_inference_request_via_rest_protocol(
                deployment_instance, data, through_hopsworks
            )
        # gRPC protocol, use the deployment grpc channel
        return self._send_inference_request_via_grpc_protocol(deployment_instance, data)

    def _send_inference_request_via_rest_protocol(
        self,
        deployment_instance,
        data: dict,
        through_hopsworks: bool = False,
    ) -> dict:
        headers = {"content-type": "application/json"}
        if through_hopsworks:
            # use Hopsworks client
            _client = client._get_instance()
            path_params = self._get_hopsworks_inference_path(
                _client._project_id, deployment_instance
            )
            with_base_path_params = True
        else:
            _client = client.istio._get_instance()
            if _client is not None:
                # use istio client
                path_params = self._get_istio_inference_path(deployment_instance)
                with_base_path_params = False
            else:
                # fallback to Hopsworks client
                _client = client._get_instance()
                path_params = self._get_hopsworks_inference_path(
                    _client._project_id, deployment_instance
                )
                with_base_path_params = True

        # send inference request
        return _client._send_request(
            "POST",
            path_params,
            headers=headers,
            data=json.dumps(data),
            with_base_path_params=with_base_path_params,
        )

    def _send_inference_request_via_grpc_protocol(
        self, deployment_instance, data: list[InferInput]
    ) -> list[InferOutput]:
        channel = self._grpc_channel(deployment_instance)
        # build an infer request
        request = InferRequest(
            infer_inputs=data,
            model_name=deployment_instance.name,
        )

        # send infer request
        infer_response = channel.infer(infer_request=request, headers=None)

        # extract infer outputs
        return infer_response.outputs

    def _warm_rest_transport(
        self, deployment_instance, through_hopsworks: bool = False
    ) -> None:
        """Open the connection the first REST prediction reuses, without predicting.

        A `GET` of the model's metadata has no side effects.
        Any HTTP answer means the session now holds a connection with its TLS handshake done, so an error status is not raised.
        A DNS, connect or TLS failure opened nothing, so it is raised: the first prediction would otherwise meet it instead.
        Requests sent through Hopsworks use the client session that logging in and downloading the schema have already opened.

        Raises:
            requests.exceptions.RequestException: The model's endpoint could not be reached.
        """
        if through_hopsworks:
            return
        _client = client.istio._get_instance()
        if _client is None:
            return
        path_params = self._get_istio_model_metadata_path(deployment_instance)
        try:
            _client._send_request("GET", path_params, with_base_path_params=False)
        except RestAPIError as e:
            _logger.debug(
                "Warm-up request to %s answered %s", path_params, e.response.status_code
            )

    def _is_routed(self, deployment_instance, timeout: float | None = None) -> bool:
        """Whether the ingress gateway routes requests to the deployment.

        A `GET` of the model's metadata through the gateway, as `_warm_rest_transport` sends.
        The gateway answers a host it has no route for with a 404 and an empty body.
        Any other answer, an error status or a 404 with a body included, came from the deployment.
        A gateway that cannot be reached, or does not answer within `timeout`, does not route it yet either.
        Without an Istio client, requests go through Hopsworks, which needs no gateway route.

        Parameters:
            deployment_instance: The deployment to check.
            timeout: Seconds to wait for the connection and for the answer.
        """
        _client = client.istio._get_instance()
        if _client is None:
            return True
        try:
            _client._send_request(
                "GET",
                self._get_istio_model_metadata_path(deployment_instance),
                with_base_path_params=False,
                timeout=timeout,
            )
        except RestAPIError as e:
            return not (
                e.response is not None
                and e.response.status_code == RestAPIError.STATUS_CODE_NOT_FOUND
                and not e.response.content
            )
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
            return False
        return True

    def _get_istio_model_metadata_path(self, deployment_instance) -> list[str]:
        protocol = (
            "v2"
            if deployment_instance.model_server == PREDICTOR.MODEL_SERVER_TRITON
            else "v1"
        )
        return self._get_istio_inference_path(deployment_instance, base_only=True) + [
            protocol,
            "models",
            deployment_instance.name,
        ]

    def _grpc_channel(self, deployment_instance):
        """The deployment's gRPC channel, created once and reused by every later call.

        The channel is freed when calling `deployment.stop()`.
        """
        if deployment_instance._grpc_channel is None:
            # Per deployment, so a slow first channel for one deployment does not hold up another's.
            with getattr(deployment_instance, "_grpc_channel_lock", _GRPC_CHANNEL_LOCK):
                if deployment_instance._grpc_channel is None:
                    _logger.debug("Initializing gRPC channel")
                    deployment_instance._grpc_channel = self._create_grpc_channel(
                        deployment_instance
                    )
        return deployment_instance._grpc_channel

    def _create_grpc_channel(self, deployment_instance):
        _client = client.istio._get_instance()
        path_prefix = (
            f"/v1/{deployment_instance.project_namespace}/{deployment_instance.name}"
        )
        return _client._create_grpc_channel(path_prefix)

    def _is_kserve_installed(self) -> bool:
        """Check if kserve is installed.

        Returns:
            Whether kserve is installed.
        """
        _client = client._get_instance()
        path_params = ["variables", "kube_kserve_installed"]
        kserve_installed = _client._send_request("GET", path_params)
        return (
            "successMessage" in kserve_installed
            and kserve_installed["successMessage"] == "true"
        )

    def _get_num_instances_limits(self) -> list[int]:
        """Get number of instances limits for model serving.

        Returns:
            A list of [min_instances, max_instances].
        """
        _client = client._get_instance()

        path_params = ["variables", "kube_serving_min_num_instances"]
        min_instances = _client._send_request("GET", path_params)

        path_params = ["variables", "kube_serving_max_num_instances"]
        max_instances = _client._send_request("GET", path_params)

        return [
            int(min_instances["successMessage"]),
            int(max_instances["successMessage"]),
        ]

    def _get_knative_domain(self) -> str:
        """Get the domain used by knative.

        Returns:
            The knative domain name string.
        """
        _client = client._get_instance()

        path_params = ["variables", "kube_knative_domain_name"]
        domain = _client._send_request("GET", path_params)

        return domain["successMessage"]

    def _get_logs(
        self,
        deployment_instance: deployment.Deployment,
        component: str,
        tail: int | None,
        source: str | None = None,
        since: str | None = None,
        until: str | None = None,
        pod: str | None = None,
        timestamps: bool = False,
    ) -> list[deployable_component_logs.DeployableComponentLogs]:
        """Get the logs of a deployment.

        Parameters:
            deployment_instance: Metadata object of the deployment to get logs from.
            component: Deployment component (e.g., predictor or transformer).
            tail: Number of tailing lines to retrieve, or ``None`` to send no
                bound and let the backend apply its default. A cursor resume
                passes ``None``: a tail bound keeps the newest N lines of the
                matched range, which on a resume would discard exactly the
                lines being resumed.
            source: ``"kubernetes"`` for live pod logs, or the deprecated
                ``"opensearch"`` (served from the Kubernetes path by new
                backends). Default ``None`` lets the backend pick the
                legacy Kubernetes path.
            since: ISO-8601 lower bound on the log timestamp. New backends
                honor it on the Kubernetes path (kubelet ``sinceTime``,
                second granularity); old backends ignore it there.
            until: ISO-8601 upper bound on the log timestamp; ignored on
                the Kubernetes path.
            pod: Restrict to a single instance / container name.
            timestamps: Prefix each line with the kubelet timestamp, which
                is what a caller needs to build a resume cursor.

        Returns:
            Deployment logs.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "serving",
            deployment_instance.id,
            "logs",
        ]
        query_params: dict = {"component": component}
        if tail is not None:
            query_params["tail"] = tail
        # Only forward optional params when set so the wire format stays
        # identical to the pre-CLI release for old call sites.
        if source is not None:
            query_params["source"] = source
        if since is not None:
            query_params["since"] = since
        if until is not None:
            query_params["until"] = until
        if pod is not None:
            query_params["pod"] = pod
        if timestamps:
            query_params["timestamps"] = "true"
        return deployable_component_logs.DeployableComponentLogs.from_response_json(
            _client._send_request("GET", path_params, query_params=query_params)
        )

    def _get_hopsworks_inference_path(
        self, project_id: int, deployment_instance
    ) -> list[str]:
        """Get the Hopsworks inference path for a deployment.

        Inference requests sent to this path will be forwarded by Hopsworks to the Istio ingress endpoint.

        Parameters:
            project_id: Id of the project.
            deployment_instance: Metadata object of the deployment to get the inference path for.

        Returns:
            List of path segments.
        """
        if deployment_instance.model_server == PREDICTOR.MODEL_SERVER_TRITON:
            return [
                "project",
                project_id,
                "inference",
                "serving",
                deployment_instance.name + ":infer",
            ]
        return [
            "project",
            project_id,
            "inference",
            "models",
            deployment_instance.name + ":predict",
        ]

    def _get_istio_project_openai_path(self, project_namespace: str) -> list[str]:
        """Get the Istio path of the project-wide OpenAI-compatible endpoint.

        Parameters:
            project_namespace: Kubernetes namespace of the project.

        Returns:
            List of path segments.
        """
        return ["v1", project_namespace, "v1"]

    def _get_istio_inference_path(
        self, deployment_instance, base_only: bool = False
    ) -> list[str]:
        """Get the Istio inference path for a deployment.

        Parameters:
            deployment_instance: Metadata object of the deployment to get the inference path for.
            base_only: If `True`, return only the base path. Used for vLLM and Python deployments without a model.

        Returns:
            List of path segments.
        """
        base_path = [
            "v1",
            deployment_instance.project_namespace,
            deployment_instance.name,
        ]
        if base_only:
            return base_path
        if deployment_instance.model_server == PREDICTOR.MODEL_SERVER_TRITON:
            return base_path + ["v2", "models", deployment_instance.name, "infer"]
        return base_path + ["v1", "models", deployment_instance.name + ":predict"]


def _inference_logging_mode(deployment_instance: deployment.Deployment) -> str | None:
    """The inference logging mode of a deployment's predictor, `None` when it logs nothing."""
    predictor = deployment_instance.predictor
    inference_logger = predictor.inference_logger if predictor is not None else None
    mode = inference_logger.mode if inference_logger is not None else None
    return None if mode == INFERENCE_LOGGER.MODE_NONE else mode
