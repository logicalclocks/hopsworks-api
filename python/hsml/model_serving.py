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

import ast
import os
import posixpath
import re
import tempfile
import tokenize
import zipfile
from typing import TYPE_CHECKING, Any

from hopsworks_apigen import public
from hopsworks_common import client, tag, usage, util
from hopsworks_common.client.exceptions import ModelServingException, RestAPIError
from hopsworks_common.constants import INFERENCE_ENDPOINTS as IE
from hopsworks_common.constants import PREDICTOR, PREDICTOR_STATE
from hopsworks_common.core import dataset_api as _dataset_api
from hopsworks_common.core import environment_api as _environment_api
from hsml.core import serving_api
from hsml.core.openai_client import _build_openai_client
from hsml.deployment import Deployment
from hsml.predictor import Predictor
from hsml.transformer import Transformer


try:
    import tomllib
except ImportError:
    import tomli as tomllib


_LLM_BASE_URL_ENV = "HOPSWORKS_LLM_OPENAI_BASE_URL"
_LLM_MODEL_ENV = "HOPSWORKS_LLM_MODEL"
_LLM_DEFAULT_MODEL = "default"
_LLM_LOOKUP_TIMEOUT_SECONDS = 60
_NO_LLM_MESSAGE = "No LLM is configured for this project: ask a Data Owner of the project to set the project default model in Project settings > LLM Gateway, or a cluster admin to set the cluster default model."
_DEFAULT_UNAVAILABLE_MESSAGE = (
    "The default LLM of this project is unavailable: its deployment is not running or this project can no longer "
    "reach it. Ask the deployment owner to start it, or a Data Owner of the project or a cluster admin to change the project default model."
)
_AGENT_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_-]+$")
# What the backend accepts as a deployment's name: letters and digits with no leading digit, as a segment of the inference URL, and a lowercase DNS label, as the name of the KServe resources.
_DEPLOYMENT_NAME_RE = re.compile(r"^[a-z][a-z0-9]*$")
_GIT_PROVIDER_ALIASES = {
    "github": "GitHub",
    "gitlab": "GitLab",
    "bitbucket": "BitBucket",
}
_SAFE_GIT_RELATIVE_PATH_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
_SAFE_GIT_BRANCH_NAME_RE = re.compile(r"^[A-Za-z0-9._/-]+$")


if TYPE_CHECKING:
    import openai
    from hsml.deployment_logging_config import DeploymentLoggingConfig
    from hsml.deployment_memory_config import DeploymentMemoryConfig
    from hsml.deployment_schema import DeploymentSchema
    from hsml.deployment_tracing_config import DeploymentTracingConfig
    from hsml.inference_batcher import InferenceBatcher
    from hsml.inference_endpoint import InferenceEndpoint
    from hsml.inference_logger import InferenceLogger
    from hsml.model import Model
    from hsml.resources import PredictorResources
    from hsml.scaling_config import (
        PredictorScalingConfig,
        TransformerScalingConfig,
    )


@public
class ModelServing:
    DEFAULT_VERSION = 1

    def __init__(
        self,
        project_name: str,
        project_id: int,
        project_namespace: str | None = None,
        **kwargs,
    ):
        self._project_name = project_name
        self._project_id = project_id
        self._project_namespace = project_namespace

        self._serving_api = serving_api.ServingApi()

    @public
    @usage._method_logger
    def get_deployment_by_id(self, id: int) -> Deployment | None:
        """Get a deployment by id from Model Serving.

        Getting a deployment from Model Serving means getting its metadata handle so you can subsequently operate on it (e.g., start or stop).

        Example:
            ```python
            # login and get Hopsworks Model Serving handle using .login() and .get_model_serving()

            # get a deployment by id
            my_deployment = ms.get_deployment_by_id(1)
            ```

        Parameters:
            id: Id of the deployment to get.

        Returns:
            The deployment metadata object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If unable to retrieve deployment from model serving.
        """
        deployment_instance = self._serving_api._get_by_id(id)
        if deployment_instance is not None and deployment_instance.knative_mode:
            util._warn_knative_deployment_loaded(deployment_instance.name)
        return deployment_instance

    @public
    @usage._method_logger
    def get_deployment(self, name: str = None) -> Deployment | None:
        """Get a deployment by name from Model Serving.

        Example:
            ```python
            # login and get Hopsworks Model Serving handle using .login() and .get_model_serving()

            # get a deployment by name
            my_deployment = ms.get_deployment('deployment_name')
            ```

        Getting a deployment from Model Serving means getting its metadata handle
        so you can subsequently operate on it (e.g., start or stop).

        Parameters:
            name: Name of the deployment to get.

        Returns:
            The deployment metadata object or `None` if it does not exist.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If unable to retrieve deployment from model serving.
        """
        if name is None and ("DEPLOYMENT_NAME" in os.environ):
            name = os.environ["DEPLOYMENT_NAME"]
        deployment_instance = self._serving_api._get(name)
        if deployment_instance is not None:
            util._check_missing_mandatory_tags(
                deployment_instance.missing_mandatory_tags
            )
            if deployment_instance.knative_mode:
                util._warn_knative_deployment_loaded(deployment_instance.name)
        return deployment_instance

    @public
    @usage._method_logger
    def get_deployments(
        self, model: Model = None, status: str = None
    ) -> list[Deployment]:
        """Get all deployments from model serving.

        Example:
            ```python
            # login into Hopsworks using hopsworks.login()

            # get Hopsworks Model Registry handle
            mr = project.get_model_registry()

            # get Hopsworks Model Serving handle
            ms = project.get_model_serving()

            # retrieve the trained model you want to deploy
            my_model = mr.get_model("my_model", version=1)

            list_deployments = ms.get_deployment(my_model)

            for deployment in list_deployments:
                print(deployment.get_state())
            ```

        Parameters:
            model: Filter by model served in the deployments
            status: Filter by status of the deployments

        Returns:
            A list of deployments.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If unable to retrieve deployments from model serving.
        """
        model_name = model._get_default_serving_name() if model is not None else None
        if status is not None:
            self._validate_deployment_status(status)

        deployments = self._serving_api._get_all(model_name, status)
        for deployment_instance in deployments:
            if deployment_instance.knative_mode:
                util._warn_knative_deployment_loaded(deployment_instance.name)
        return deployments

    def _validate_deployment_status(self, status):
        statuses = list(util._get_members(PREDICTOR_STATE, prefix="STATUS"))
        status = status.upper()
        if status not in statuses:
            raise ValueError(
                "Deployment status '{}' is not valid. Possible values are '{}'".format(
                    status, ", ".join(statuses)
                )
            )
        return status

    @public
    def get_inference_endpoints(self) -> list[InferenceEndpoint]:
        """Get all inference endpoints available in the current project.

        Returns:
            Inference endpoints for model inference
        """
        return self._serving_api._get_inference_endpoints()

    @public
    def get_vllm_image_tags(
        self, variant: str = PREDICTOR.VLLM_VARIANT_VLLM
    ) -> list[str]:
        """Get the vLLM runtime image tags a cluster administrator advertises.

        Use this to pick a valid `vllm_image_tag` when creating an LLM deployment.
        Tags come back newest first, so the first one is what a deployment gets when no tag is
        given.
        A deployment keeps the tag it was created with even if that tag stops being advertised,
        so this list can be missing the tag an existing deployment uses.

        Example:
            ```python
            # login and get Hopsworks Model Serving handle using .login() and .get_model_serving()

            # list the tags this cluster advertises for standard vLLM
            image_tags = ms.get_vllm_image_tags()
            ```

        Parameters:
            variant: The vLLM variant to list tags for, `VLLM` or `VLLM_OMNI`.

        Returns:
            Advertised image tags, newest first. Empty if the variant advertises none.
        """
        variants = [PREDICTOR.VLLM_VARIANT_VLLM, PREDICTOR.VLLM_VARIANT_OMNI]
        if variant not in variants:
            raise ValueError(
                "vLLM variant '{}' is not valid. Possible values are '{}'".format(
                    variant, ", ".join(variants)
                )
            )
        image_tags = self._serving_api._get_vllm_image_tags()
        for item in image_tags["items"]:
            if item["variant"] == variant:
                return item["tags"] or []
        return []

    @public
    def get_triton_image_tags(self) -> list[str]:
        """Get the Triton Inference Server image tags a cluster administrator advertises.

        Use this to pick a valid `triton_image_tag` when creating a Triton deployment.
        Triton is opt-in per cluster and runs an image the administrator supplies, so an empty list means Triton is not enabled and creating a Triton deployment fails.
        A deployment keeps the tag it was created with even if that tag stops being advertised, so this list can be missing the tag an existing deployment uses.

        Example:
            ```python
            # login and get Hopsworks Model Serving handle using .login() and .get_model_serving()

            # list the Triton image tags this cluster advertises
            image_tags = ms.get_triton_image_tags()
            ```

        Returns:
            Advertised image tags. Empty if Triton is not enabled on this cluster.
        """
        return self._serving_api._get_triton_image_tags().get("tags") or []

    @public
    @usage._method_logger
    def create_predictor(
        self,
        model: Model,
        name: str | None = None,
        artifact_version: str
        | None = None,  # deprecated, kept for backward compatibility
        serving_tool: str | None = None,
        script_file: str | None = None,
        config_file: str | None = None,
        resources: PredictorResources | dict | None = None,
        inference_logger: InferenceLogger | dict | str | None = None,
        inference_batcher: InferenceBatcher | dict | None = None,
        transformer: Transformer | dict | None = None,
        api_protocol: str | None = IE.API_PROTOCOL_REST,
        environment: str | None = None,
        scaling_configuration: PredictorScalingConfig | dict | None = None,
        env_vars: dict | None = None,
        vllm_variant: str | None = None,
        vllm_image_tag: str | None = None,
        tracing: DeploymentTracingConfig | dict | None = None,
        feature_logging: DeploymentLoggingConfig | dict | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
        schema: DeploymentSchema | dict | None = None,
        passed_features: list[str] | None = None,
        default_predictor: bool | None = None,
        knative_mode: bool | None = None,
        triton_image_tag: str | None = None,
        loading_strategy: str | None = None,
    ) -> Predictor:
        """Create a Predictor metadata object.

        Example:
            ```python
            # login into Hopsworks using hopsworks.login()

            # get Hopsworks Model Registry handle
            mr = project.get_model_registry()

            # retrieve the trained model you want to deploy
            my_model = mr.get_model("my_model", version=1)

            # get Hopsworks Model Serving handle
            ms = project.get_model_serving()

            my_predictor = ms.create_predictor(my_model)

            my_deployment = my_predictor.deploy()
            ```

        Note: Lazy
            This method is lazy and does not persist any metadata or deploy any model on its own.
            To create a deployment using this predictor, call the `deploy()` method.

        Parameters:
            model: Model to be deployed.
            name: Name of the predictor.
            artifact_version: (**Deprecated**) Ignored.
                Deployments are versioned as a whole, see [`Deployment.save`][hsml.deployment.Deployment.save].
            serving_tool: Serving tool used to deploy the model server.
            script_file: Path to a custom predictor script implementing the Predict class, either local or already uploaded to HopsFS. The script must implement a `Predictor` class with a `predict(self, inputs)` method that takes the model inputs and returns the model predictions. The script is passed to the model deployment and can be accessed via the `SCRIPT_FILE_PATH` environment variable from within the predictor script.
            config_file: Model server configuration file to be passed to the model deployment, either local or already uploaded to HopsFS.
                It can be accessed via `CONFIG_FILE_PATH` environment variable from a predictor script.
                For LLM deployments without a predictor script, this file is used to configure the vLLM engine.
            resources: Resources to be allocated for the predictor.
            inference_logger: Inference logger configuration.
            inference_batcher: Inference batcher configuration.
            transformer: Transformer to be deployed together with the predictor.
            api_protocol: API protocol of the deployment, 'REST' or 'GRPC'. Defaults to
                'REST', which is the protocol `curl` and the published OpenAPI document
                use; a deployment serves one protocol, not both. 'GRPC' costs less per
                request under concurrency and is served by the default predictor, but a
                predictor script written for REST rows cannot read the v2 tensors a gRPC
                request carries.
            environment: The project Python environment to use
            scaling_configuration: Scaling configuration for the predictor.
            env_vars: Environment variables to set on the predictor.
            vllm_variant: vLLM image variant for vLLM deployments. One of `'VLLM'` or `'VLLM_OMNI'`. Ignored for non-vLLM model servers.
            vllm_image_tag: vLLM image tag override.
                If set, it must be one of the tags `ModelServing.get_vllm_image_tags`
                returns for the matching `vllm_variant`; the two variants advertise
                different tags, and an unqualified call lists the standard vLLM ones.
                On a new deployment, `None` selects the newest advertised tag of that
                variant. On an update, `None` means "unchanged": the deployment keeps
                its current tag, so moving it to the cluster default takes naming that
                tag explicitly. A deployment also keeps its tag after an admin stops
                advertising it. Ignored for non-vLLM model servers.
            tracing: Tracing configuration for the predictor.
            feature_logging: Feature logging configuration for the predictor and its feature-log sidecar; see [`DeploymentLoggingConfig`][hsml.deployment_logging_config.DeploymentLoggingConfig].
            tags: Optionally the tags to attach to the deployment when it is created, in the same shapes accepted by feature groups.
                A single [`Tag`][hopsworks.tag.Tag], a `{"name": "owner", "value": "team-a"}` dict, or a list of either, for example `[{"name": "owner", "value": "team-a"}]`.
                The tags ride the create request, so any mandatory deployment tags missing from them cause the backend to reject the creation.
            schema: Deployment schema describing the prediction requests; see [`Model.deploy`][hsml.model.Model.deploy].
            passed_features: Feature view features whose values clients send with each request; see [`Model.deploy`][hsml.model.Model.deploy].
            default_predictor: Whether the library's default predictor serves the model; see [`Model.deploy`][hsml.model.Model.deploy].
            knative_mode: Whether to deploy in KServe Knative mode.
                Knative mode is deprecated since 5.3 and removed in 5.4; a 5.3 cluster refuses it unless an administrator allows it, and passing `True` warns.
                `None` (default) lets the backend decide: a new deployment runs in Standard mode; on an update, `None` keeps the deployment's current mode.
                Convert an existing Knative deployment while it is stopped with `deployment.knative_mode = False; deployment.save()`.
                Stop a running one first with `deployment.stop()` and start it again with `deployment.start()`, so it restarts once; a stopped one stays stopped.
                Knative-only scaling settings are dropped and Standard defaults fill the gaps.
                Standard mode autoscales between `min_instances` and `max_instances` (default: CPU at 80% up to the cluster maximum, under KEDA wherever it is installed and KServe's HPA otherwise), and runs a fixed replica count without autoscaler when `min_instances == max_instances` (the default for LLM deployments).
                A predictor without a transformer scales to zero when idle with `min_instances=0`; the SDK sends a minimum of 1 unless you set it (the UI defaults a new deployment to 0 where KEDA is installed); see [`PredictorScalingConfig`][hsml.scaling_config.PredictorScalingConfig].
            triton_image_tag: Triton Inference Server image tag for Triton deployments.
                If set, it must be one of the tags `ModelServing.get_triton_image_tags` returns.
                On a new deployment, `None` selects the default tag of the cluster.
                On an update, `None` means "unchanged": the deployment keeps its current tag, so moving it to the cluster default takes naming that tag explicitly.
                A deployment also keeps its tag after an admin stops advertising it.
                Ignored for non-Triton model servers.
            loading_strategy: How the model server reads the model files.
                See [`Predictor.loading_strategy`][hsml.predictor.Predictor.loading_strategy] for supported values, requirements, and defaults.

        Returns:
            The predictor metadata object.
        """
        if name is None:
            name = model._get_default_serving_name()

        if knative_mode:
            util._warn_knative_mode_deprecated()

        return Predictor.for_model(
            model,
            name=name,
            serving_tool=serving_tool,
            script_file=script_file,
            config_file=config_file,
            resources=resources,
            inference_logger=inference_logger,
            inference_batcher=inference_batcher,
            transformer=transformer,
            api_protocol=api_protocol,
            environment=environment,
            scaling_configuration=scaling_configuration,
            env_vars=env_vars,
            vllm_variant=vllm_variant,
            vllm_image_tag=vllm_image_tag,
            tracing=tracing,
            feature_logging=feature_logging,
            tags=tags,
            schema=schema,
            passed_features=passed_features,
            default_predictor=default_predictor,
            knative_mode=knative_mode,
            triton_image_tag=triton_image_tag,
            loading_strategy=loading_strategy,
        )

    @public
    @usage._method_logger
    def create_feature_view_predictor(
        self,
        feature_view: Any,
        name: str | None = None,
        description: str | None = None,
        training_dataset_version: int | None = None,
        passed_features: list[str] | None = None,
        schema: DeploymentSchema | dict | None = None,
        script_file: str | None = None,
        resources: PredictorResources | dict | None = None,
        scaling_configuration: PredictorScalingConfig | dict | None = None,
        environment: str | None = None,
        env_vars: dict | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
        knative_mode: bool | None = None,
    ) -> Predictor:
        """Create the predictor of a feature view deployment, which serves transformed feature vectors without a model.

        Same contract as a model deployment with the default predictor; the
        response carries one feature vector per request row under
        `predictions` and the column names under `columns`.

        Note: Lazy
            This method is lazy and does not persist any metadata or deploy anything on its own.
            To create a deployment using this predictor, call the `deploy()` method.

        Parameters:
            feature_view: The feature view to serve.
            name: Deployment name; defaults to the view name and version without special characters.
            description: Deployment description.
            training_dataset_version: Training dataset whose statistics the transformations use; defaults to the last one accessed in this session.
            passed_features: Features of the view whose values clients send with each request.
            schema: A refinement of the inferred deployment schema, keeping its fields.
            script_file: A script subclassing `hsml.default_predictor.DefaultPredict` that ends with the `run_kserve_wrapper()` hand-over.
            resources: Resources to be allocated for the predictor.
            scaling_configuration: Scaling configuration for the predictor.
            environment: The inference environment to use.
            env_vars: Environment variables to set on the predictor.
            tags: Tags to attach to the deployment when it is created.
            knative_mode: Whether to deploy in KServe Knative mode, which is deprecated since 5.3 and removed in 5.4; see [`ModelServing.create_predictor`][hsml.model_serving.ModelServing.create_predictor].

        Example:
            ```python
            predictor = ms.create_feature_view_predictor(
                feature_view, name="transactionsfv", passed_features=["amount"]
            )
            deployment = ms.create_deployment(predictor)
            ```

        Returns:
            The predictor metadata object.
        """
        if knative_mode:
            util._warn_knative_mode_deprecated()

        return Predictor.for_feature_view(
            feature_view,
            name=name,
            description=description,
            training_dataset_version=training_dataset_version,
            passed_features=passed_features,
            schema=schema,
            script_file=script_file,
            resources=resources,
            scaling_configuration=scaling_configuration,
            environment=environment,
            env_vars=env_vars,
            tags=tags,
            knative_mode=knative_mode,
        )

    @public
    @usage._method_logger
    def create_transformer(
        self,
        script_file: str | None = None,
        resources: PredictorResources | dict | None = None,
        scaling_configuration: TransformerScalingConfig | dict | None = None,
        env_vars: dict | None = None,
        environment: str | None = None,
    ) -> Transformer:
        """Create a Transformer metadata object.

        Example:
            ```python
            # login into Hopsworks using hopsworks.login()

            # get Hopsworks Model Serving handle
            ms = project.get_model_serving()

            # create my_transformer.py Python script
            class Transformer(object):
                def __init__(self):
                    ''' Initialization code goes here '''
                    pass

                def preprocess(self, inputs):
                    ''' Transform the requests inputs here. The object returned by this method will be used as model input to make predictions. '''
                    return inputs

                def postprocess(self, outputs):
                    ''' Transform the predictions computed by the model before returning a response '''
                    return outputs

            # Local path — auto-uploaded on save.
            my_transformer = ms.create_transformer(script_file="my_transformer.py")

            # Or an already-uploaded HopsFS path:
            my_transformer = ms.create_transformer(
                script_file="/Projects/<project>/Resources/my_transformer.py"
            )

            # Or the Transformer class directly:
            from hsml.transformer import Transformer
            my_transformer = Transformer(script_file="my_transformer.py")
            ```

        Example: Create a deployment with the transformer
            ```python

            my_predictor = ms.create_predictor(transformer=my_transformer)
            my_deployment = my_predictor.deploy()

            # or
            my_deployment = ms.create_deployment(my_predictor, transformer=my_transformer)
            my_deployment.save()
            ```

        Note: Lazy
            This method is lazy and does not persist any metadata or deploy any transformer. To create a deployment using this transformer, set it in the `predictor.transformer` property.

        Parameters:
            script_file: Path to a custom predictor script implementing the Transformer class, either local or already uploaded to HopsFS.
            resources: Resources to be allocated for the transformer.
            scaling_configuration: Scaling configuration for the transformer.
            env_vars: Environment variables to set on the transformer.
            environment: The project Python environment the transformer runs in; defaults to the predictor's, or to the one the deployment names when the predictor runs a fixed runtime image and has none of its own.

        Returns:
            The transformer metadata object.
        """
        return Transformer(
            script_file=script_file,
            resources=resources,
            scaling_configuration=scaling_configuration,
            env_vars=env_vars,
            environment=environment,
        )

    @public
    @usage._method_logger
    def create_endpoint(
        self,
        name: str,
        script_file: str,
        description: str | None = None,
        resources: PredictorResources | dict | None = None,
        inference_logger: InferenceLogger | dict | str | None = None,
        inference_batcher: InferenceBatcher | dict | None = None,
        api_protocol: str | None = IE.API_PROTOCOL_REST,
        environment: str | None = None,
        scaling_configuration: PredictorScalingConfig | dict | None = None,
        env_vars: dict | None = None,
        tracing: DeploymentTracingConfig | dict | None = None,
        git_url: str | None = None,
        git_provider: str | None = None,
        git_branch: str | None = None,
        git_auto_redeploy: bool = False,
        knative_mode: bool | None = None,
        # Appended rather than inserted: everything above it shipped in 5.0, so
        # a position in the middle would move parameters callers may already be
        # passing positionally.
        memory: DeploymentMemoryConfig | dict | None = None,
    ) -> Predictor:
        """Create an Entrypoint metadata object.

        Example:
            ```python
            # login into Hopsworks using hopsworks.login()

            # get Hopsworks Model Registry handle
            ms = project.get_model_serving()

            my_endpoint = ms.create_entrypoint(name="feature_server", entrypoint_file="feature_server.py")

            my_deployment = my_endpoint.deploy()
            ```

        Note: Lazy
            This method is lazy and does not persist any metadata or deploy any endpoint on its own.
            To create a deployment using this endpoint, call the `deploy()` method.

        Parameters:
            name: Name of the endpoint.
            script_file: Path to a custom script file implementing a HTTP server, either local or already uploaded to HopsFS.
            description: Description of the endpoint.
            resources: Resources to be allocated for the predictor.
            inference_logger: Inference logger configuration.
            inference_batcher: Inference batcher configuration.
            api_protocol: API protocol to be enabled in the deployment (i.e., 'REST' or 'GRPC').
            environment: The project Python environment to use
            scaling_configuration: Scaling configuration for the predictor.
            env_vars: Environment variables to set on the predictor.
            tracing: Tracing configuration for the endpoint.
            git_url: Optional Git repository URL for a git-backed endpoint.
            git_provider: Git provider for git-backed endpoints.
            git_branch: Optional branch to clone for git-backed endpoints.
            git_auto_redeploy: Roll the endpoint to the branch HEAD whenever a new commit is pushed.
                Only valid together with `git_url`.
            knative_mode: Whether to deploy in KServe Knative mode.
                Knative mode is deprecated since 5.3 and removed in 5.4; a 5.3 cluster refuses it unless an administrator allows it, and passing `True` warns.
                `None` (default) lets the backend decide: a new deployment runs in Standard mode; on an update, `None` keeps the deployment's current mode.
                Convert an existing Knative deployment while it is stopped with `deployment.knative_mode = False; deployment.save()`.
                Stop a running one first with `deployment.stop()` and start it again with `deployment.start()`, so it restarts once; a stopped one stays stopped.
                Knative-only scaling settings are dropped and Standard defaults fill the gaps.
                Standard mode autoscales between `min_instances` and `max_instances` (default: CPU at 80% up to the cluster maximum, under KEDA wherever it is installed and KServe's HPA otherwise), and runs a fixed replica count without autoscaler when `min_instances == max_instances` (the default for LLM deployments).
                A predictor without a transformer scales to zero when idle with `min_instances=0`; the SDK sends a minimum of 1 unless you set it (the UI defaults a new deployment to 0 where KEDA is installed); see [`PredictorScalingConfig`][hsml.scaling_config.PredictorScalingConfig].
            memory: Memory given to an agent that configures none itself; see
                [`DeploymentMemoryConfig`][hsml.deployment_memory_config.DeploymentMemoryConfig].

        Returns:
            The predictor metadata object.
        """
        if knative_mode:
            util._warn_knative_mode_deprecated()

        git_url = _trim_to_none(git_url)
        git_provider = _normalize_git_provider(git_provider)
        git_branch = _trim_to_none(git_branch)

        if git_url is not None:
            _validate_git_agent_source(script_file, git_url, git_provider, git_branch)
        elif git_auto_redeploy:
            # Mirrors ServingUtil: the backend rejects the flag without a git source.
            raise ValueError("git_auto_redeploy requires git_url.")

        return Predictor.for_server(
            name=name,
            script_file=script_file,
            description=description,
            resources=resources,
            inference_logger=inference_logger,
            inference_batcher=inference_batcher,
            api_protocol=api_protocol,
            environment=environment,
            scaling_configuration=scaling_configuration,
            env_vars=env_vars,
            tracing=tracing,
            memory=memory,
            git_url=git_url,
            git_provider=git_provider,
            git_branch=git_branch,
            git_auto_redeploy=git_auto_redeploy,
            knative_mode=knative_mode,
        )

    @public
    @usage._method_logger
    def deploy_agent(
        self,
        entry: str,
        name: str | None = None,
        requirements: str | None = None,
        environment: str | None = None,
        upload_dir: str = "Resources/agents",
        description: str | None = None,
        resources: PredictorResources | dict | None = None,
        inference_logger: InferenceLogger | dict | str | None = None,
        inference_batcher: InferenceBatcher | dict | None = None,
        api_protocol: str | None = IE.API_PROTOCOL_REST,
        scaling_configuration: PredictorScalingConfig | dict | None = None,
        tracing: DeploymentTracingConfig | dict | None = None,
        git_url: str | None = None,
        git_provider: str | None = None,
        git_branch: str | None = None,
        git_auto_redeploy: bool = False,
        knative_mode: bool | None = None,
        # Appended rather than inserted, for the reason create_endpoint gives.
        memory: DeploymentMemoryConfig | dict | bool | None = None,
        framework: str | None = None,
        chat_config: dict[str, Any] | str | None = None,
        public_card: bool | None = None,
        llm: dict[str, str] | None = None,
    ) -> Deployment:
        """Deploy a Python script or package as an agent.

        The agent is created on first call and updated on subsequent calls.
        Each call uploads the latest local code, refreshes the Python environment, and rewrites the deployment's predictor metadata to reflect the arguments passed in — including any unspecified arguments, which fall back to their defaults.
        The deployment's running state is left untouched; call `start()` after the first deploy and `restart()` to roll a running agent onto the new code.
        Works the same whether invoked from outside or inside a Hopsworks cluster.

        Pass either a `.py` script or a directory containing a `pyproject.toml`.
        For a script, the file is uploaded and run directly.
        For a package, a wheel is built locally with the project's PEP 517 backend, uploaded, and installed; a small runner module invokes the package via `runpy.run_module`.
        When `git_url` is set, `entry` must be a safe relative `.py` path inside the repository and is used as-is.

        ```python
        ms = project.get_model_serving()

        agent = ms.deploy_agent(entry="my_agent.py")
        agent.start() # or agent.restart()

        # iterate: edit code locally, push, then roll the running agent onto it
        agent = ms.deploy_agent(entry="my_agent.py")
        agent.restart()
        ```

        Parameters:
            entry: Local path to a `.py` script or to a directory containing `pyproject.toml`.
            name:
                Name of the deployment, also used as the default Python environment name.
                Defaults to the basename of `entry` (without the `.py` extension for scripts).
                Lowercase letters and digits only, starting with a letter, because it is part of the deployment's inference URL and names its Kubernetes resources; an entry named `my_agent.py` or `MyAgent.py` needs a `name` such as `myagent`.
            requirements: Local path to a `requirements.txt` to install into the environment.
            environment:
                Name of the Python environment to use; defaults to `name`.
                Created if it does not exist.
                Must match `[A-Za-z0-9_-]+`.
            upload_dir: Directory in the Hopsworks Filesystem under which agent files are placed; the agent gets its own subdirectory `<upload_dir>/<name>`.
            description: Description of the deployment.
            resources: Resources to be allocated for the predictor.
            inference_logger: Inference logger configuration.
            inference_batcher: Inference batcher configuration.
            api_protocol: API protocol to be enabled in the deployment (i.e., 'REST' or 'GRPC').
            scaling_configuration: Scaling configuration for the predictor.
            tracing: Tracing configuration for the deployment.
            git_url: Optional Git repository URL. When set, `entry` is treated as
                a relative path inside the repository and is not uploaded.
            git_provider: Git provider for git-backed agent deployments.
            git_branch: Optional branch to clone for git-backed agent deployments.
            git_auto_redeploy: Roll the agent to the branch HEAD whenever a new commit is pushed.
                Only valid together with `git_url`.
                The running agent keeps serving until the new version is ready.
            knative_mode: Whether to deploy in KServe Knative mode.
                Knative mode is deprecated since 5.3 and removed in 5.4; a 5.3 cluster refuses it unless an administrator allows it, and passing `True` warns.
                `None` (default) lets the backend decide: a new deployment runs in Standard mode; on an update, `None` keeps the deployment's current mode.
                Convert an existing Knative deployment while it is stopped with `deployment.knative_mode = False; deployment.save()`.
                Stop a running one first with `deployment.stop()` and start it again with `deployment.start()`, so it restarts once; a stopped one stays stopped.
                Knative-only scaling settings are dropped and Standard defaults fill the gaps.
                Standard mode autoscales between `min_instances` and `max_instances` (default: CPU at 80% up to the cluster maximum, under KEDA wherever it is installed and KServe's HPA otherwise), and runs a fixed replica count without autoscaler when `min_instances == max_instances` (the default for LLM deployments).
                A predictor without a transformer scales to zero when idle with `min_instances=0`; the SDK sends a minimum of 1 unless you set it (the UI defaults a new deployment to 0 where KEDA is installed); see [`PredictorScalingConfig`][hsml.scaling_config.PredictorScalingConfig].
            memory:
                Memory the deployment gives the agent, for an agent that configures none in
                its own code; see [`DeploymentMemoryConfig`][hsml.deployment_memory_config.DeploymentMemoryConfig].
                The agent SDK applies it only when the agent passed no memory store of its
                own, so code always wins over it.
                When omitted, an agent that builds an `AgentApp` and has no stored policy gets one with every tier on: working memory, long-term memory with search, and short-term memory folded by the model provider its code uses.
                The provider is the framework's own for `openai_agents` and `claude_agents`, and otherwise the single one of OpenAI and Anthropic the source imports.
                An agent that runs in a Claude session kept on HopsFS (`ctx.claude_session()`) gets no summarizer, since the session carries the conversation.
                No summarizer is set when the provider is unclear or the source points a client at an endpoint of its own (`base_url`, Azure, Bedrock, Vertex), so a summary is never sent somewhere the agent's own calls do not go; name one in a [`DeploymentMemoryConfig`][hsml.deployment_memory_config.DeploymentMemoryConfig] then.
                A git source is not read: it gets the default only when `chat_config` names the `hopsworks` contract, and without a summarizer.
                A redeploy that omits it keeps the stored policy, one that switches memory off included.
                Pass `True` to replace the stored policy with the default, and `False` to deploy without memory.
                Code still wins: an agent that builds its own store keeps it whatever is passed here.
            framework:
                Framework the agent is built with: `langgraph`, `llamaindex`, `openai_agents`, `claude_agents` or `custom`.
                It picks the tracing instrumentation, the model provider of the agent's failure analysis, and whether the agent may receive the Claude login.
                When omitted, it is read from the `framework=` literal of the `AgentApp(...)` in a local entry, a name outside those five being recorded as `custom`, and otherwise kept from the existing deployment, or `custom` when it has none.
                Every agent has one: it is how the platform tells an agent from a plain Python endpoint.
            chat_config:
                Chat contract of the agent, telling the chat panel and chat clients how to talk to it.
                A protocol name (`"hopsworks"`, `"openai"`) or a dict with `protocol` and, for a custom endpoint (`simple`/`generic`), `path`, `message_field_in` and `message_field_name`.
                When omitted, a new agent whose local entry builds an `AgentApp` gets `"hopsworks"`, and an existing agent keeps its contract.
            public_card:
                Whether anyone may read the agent's A2A Agent Card at its hostname without a credential, so other agents and A2A clients can discover it; every other request still needs an API key.
                The cluster administrator must allow public cards, or the backend refuses `True`.
                When omitted, a new agent's card needs a credential and an existing agent keeps its setting.
                See [`Predictor.a2a_public_card`][hsml.predictor.Predictor.a2a_public_card].
            llm:
                Model of the project's LLM gateway that code in the agent gets by default, as `{"source": "PROJECT" | "SHARED" | "EXTERNAL", "id": ...}` taken from [`ModelServing.get_llm_models`][hsml.model_serving.ModelServing.get_llm_models].
                When omitted, a new agent follows the project default model and an existing agent keeps its choice.
                To make an existing agent follow the project default again, set `{"source": "DEFAULT"}`.

        Returns:
            The deployment metadata object.

        Raises:
            ValueError: If `entry` is neither a `.py` file nor a directory with `pyproject.toml`, or if `name` is not lowercase letters and digits starting with a letter, or `environment` contains characters outside `[A-Za-z0-9_-]`.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request.
        """
        if knative_mode:
            util._warn_knative_mode_deprecated()

        entry = _trim_to_none(entry)
        if entry is None:
            raise ValueError("entry must not be empty")
        requirements = _trim_to_none(requirements)

        git_url = _trim_to_none(git_url)
        git_provider = _normalize_git_provider(git_provider)
        git_branch = _trim_to_none(git_branch)
        git_backed = git_url is not None

        framework = _trim_to_none(framework)
        if framework is not None:
            # Aliases resolved; a name the backend does not accept is left for it to refuse,
            # since the caller asked for it by name.
            framework = _normalize_agent_framework(framework)
        if isinstance(chat_config, str):
            chat_config = {"protocol": chat_config.strip()}
        # True asks for the default policy by name, which a redeploy would
        # otherwise not apply: an omitted `memory` keeps what is stored.
        wants_default_memory = memory is True
        if isinstance(memory, bool):
            if memory:
                memory = None
            else:
                from hsml.deployment_memory_config import DeploymentMemoryConfig

                memory = DeploymentMemoryConfig(enabled=False)

        if not git_backed and git_auto_redeploy:
            # Mirrors ServingUtil: the backend rejects the flag without a git source.
            raise ValueError("git_auto_redeploy requires git_url.")

        uses_agent_app = False
        # A git source is not read, so nothing says where its model calls go.
        local_entry = None
        if git_backed:
            _validate_git_agent_source(entry, git_url, git_provider, git_branch)
            is_script = True
            is_package = False
            script_file = entry
        else:
            entry_abs = os.path.abspath(entry)
            is_script = os.path.isfile(entry_abs) and entry_abs.endswith(".py")
            is_package = os.path.isdir(entry_abs) and os.path.isfile(
                os.path.join(entry_abs, "pyproject.toml")
            )
            if not (is_script or is_package):
                raise ValueError(
                    f"entry must be a .py file or a directory containing pyproject.toml: {entry}"
                )

            script_file = None
            # The deployment records what the code says, so an agent deployed from the SDK is
            # labelled like one created in the UI without the caller repeating it.
            local_entry = entry_abs
            uses_agent_app, detected_framework = _detect_agent_app(entry_abs)
            if framework is None:
                framework = detected_framework

        name_from_entry = name is None
        if name is None:
            default_name_source = entry
            if not git_backed:
                default_name_source = os.path.basename(entry_abs)
            name = os.path.basename(default_name_source)
            if is_script:
                name = os.path.splitext(name)[0]
        _validate_agent_name(name, derived_from_entry=name_from_entry)

        env_name = environment or name
        if environment is not None:
            _validate_agent_identifier(environment, "environment")
        # Refused here, before the environment, the files or the requirements are touched.
        llm = util._normalize_llm_pick(llm, allow_default=True)

        agent_dir = f"{_normalize_upload_dir(upload_dir)}/{name}"

        ds_api = _dataset_api.DatasetApi()
        env_api = _environment_api.EnvironmentApi()

        requirements_abs = None
        if requirements is not None:
            requirements_abs = os.path.abspath(requirements)
            if not os.path.isfile(requirements_abs):
                raise ValueError(
                    "requirements must be a path to an existing file: "
                    + requirements_abs
                )

        if not git_backed or requirements_abs is not None:
            _ensure_dataset_dir(ds_api, agent_dir)

        env = env_api.get_environment(env_name) or env_api.create_environment(
            env_name, base_environment_name="python-agent-pipeline"
        )

        if not git_backed:
            if is_script:
                script_file = ds_api.upload(entry_abs, agent_dir, overwrite=True)
            else:
                script_file = _build_and_install_package(
                    ds_api, env, entry_abs, agent_dir
                )
            # The serving backend expects the script path under /Projects/<proj>/...
            script_file = util._convert_to_abs(script_file, self._project_name)

        if requirements_abs is not None:
            req_remote = ds_api.upload(requirements_abs, agent_dir, overwrite=True)
            env.install_requirements(req_remote)

        predictor = Predictor.for_server(
            name=name,
            script_file=script_file,
            description=description,
            resources=resources,
            inference_logger=inference_logger,
            inference_batcher=inference_batcher,
            api_protocol=api_protocol,
            environment=env_name,
            scaling_configuration=scaling_configuration,
            tracing=tracing,
            memory=memory,
            git_url=git_url if git_backed else None,
            git_provider=git_provider if git_backed else None,
            git_branch=git_branch if git_backed else None,
            git_auto_redeploy=git_auto_redeploy if git_backed else False,
            knative_mode=knative_mode,
            llm=llm,
        )

        existing = self.get_deployment(name)
        if chat_config is None and existing is None and uses_agent_app:
            chat_config = {"protocol": "hopsworks"}
        predictor._agent_framework = framework
        predictor._chat_config = chat_config
        predictor._a2a_public_card = public_card
        # An agent that says nothing about memory gets all of it, unless a policy
        # is already stored: that one is somebody's decision, switched off
        # included, and a redeploy keeps it. The policy is read by AgentApp. A
        # local source shows its AgentApp whatever chat contract the call names;
        # a git source is not read, so it has to name the Hopsworks contract.
        is_agent_app = uses_agent_app or (
            (chat_config or {}).get("protocol") == "hopsworks"
        )
        stored_memory = existing.predictor.memory if existing is not None else None
        applies_default_memory = wants_default_memory or (
            memory is None and stored_memory is None and is_agent_app
        )
        if applies_default_memory:
            # The framework the deployment ends up with: the call's or the
            # code's, else the one stored, which is what it is saved as below.
            effective_framework = framework or (
                existing.predictor.agent_framework if existing is not None else None
            )
            summarizer_provider = (
                _detect_summarizer_provider(local_entry, effective_framework)
                if local_entry is not None
                else None
            )
            predictor._memory = _default_agent_memory(summarizer_provider)
        if existing is not None:
            # Preserve identity and server-assigned version so save() updates the
            # existing record instead of creating a new one.
            predictor._id = existing.predictor.id
            predictor._version = existing.predictor.version
            # And carry over a memory policy this call said nothing about. The
            # documented way to roll out new code is to run deploy_agent again,
            # and the backend overwrites an agent's memory column with whatever
            # arrives -- so omitting `memory=` silently switched off memory
            # that had been configured in the UI or on the first deploy.
            if (
                memory is None
                and not applies_default_memory
                and stored_memory is not None
            ):
                predictor._memory = stored_memory
            # Same for the framework, which the backend also overwrites; a null chat contract is
            # already preserved by the backend.
            if framework is None:
                predictor._agent_framework = existing.predictor.agent_framework
        # Always set, `custom` when nothing names one: the framework is what tells the platform this
        # deployment is an agent rather than a plain Python endpoint (it leaves the inference logger
        # sidecar out of an agent's pods, and a plain endpoint needs it for fv.log()).
        if predictor._agent_framework is None:
            predictor._agent_framework = "custom"
        if existing is not None:
            existing.predictor = predictor
            existing.description = description
            existing.save()
            return existing

        return predictor.deploy()

    @public
    @usage._method_logger
    def create_deployment(
        self,
        predictor: Predictor,
        name: str | None = None,
        environment: str | None = None,
        tags: tag.Tag | dict[str, Any] | list[tag.Tag | dict[str, Any]] | None = None,
    ) -> Deployment:
        """Create a Deployment metadata object.

        Example:
            ```python
            # login into Hopsworks using hopsworks.login()

            # get Hopsworks Model Registry handle
            mr = project.get_model_registry()

            # retrieve the trained model you want to deploy
            my_model = mr.get_model("my_model", version=1)

            # get Hopsworks Model Serving handle
            ms = project.get_model_serving()

            my_predictor = ms.create_predictor(my_model)

            my_deployment = ms.create_deployment(my_predictor)
            my_deployment.save()
            ```

        Example: Using the model object
            ```python
            # login into Hopsworks using hopsworks.login()

            # get Hopsworks Model Registry handle
            mr = project.get_model_registry()

            # retrieve the trained model you want to deploy
            my_model = mr.get_model("my_model", version=1)

            my_deployment = my_model.deploy()

            my_deployment.get_state().describe()
            ```

        Example: Using the Model Serving handle
            ```python
            # login into Hopsworks using hopsworks.login()

            # get Hopsworks Model Registry handle
            mr = project.get_model_registry()

            # retrieve the trained model you want to deploy
            my_model = mr.get_model("my_model", version=1)

            # get Hopsworks Model Serving handle
            ms = project.get_model_serving()

            my_predictor = ms.create_predictor(my_model)

            my_deployment = my_predictor.deploy()

            my_deployment.get_state().describe()
            ```

        Note: Lazy
            This method is lazy and does not persist any metadata or deploy any model. To create a deployment, call the `save()` method.

        Parameters:
            predictor: predictor to be used in the deployment
            name: name of the deployment
            environment: (**Deprecated**) The project Python environment to use. This argument will be ignored, use the argument `environment` in the `create_predictor()` or `create_endpoint()` methods instead.
            tags: Optionally the tags to attach to the deployment when it is created, in the same shapes accepted by feature groups.
                A single [`Tag`][hopsworks.tag.Tag], a `{"name": "owner", "value": "team-a"}` dict, or a list of either, for example `[{"name": "owner", "value": "team-a"}]`.
                The tags ride the create request, so any mandatory deployment tags missing from them cause the backend to reject the creation.

        Returns:
            The deployment metadata object.
        """
        if tags:
            predictor._tags = tag.Tag._normalize(tags)
        return Deployment(predictor=predictor, name=name)

    @public
    def get_openai_url(self) -> str | None:
        """Get the OpenAI-compatible URL of the LLM gateway, shared by the vLLM deployments of the project.

        Requests are routed to a deployment by the `model` field of the request body, which is the deployment name.
        The URL stays the same when deployments are created, stopped or deleted.

        Note: The endpoint answers 404 until it is available
            The LLM gateway answers 404 until a vLLM deployment of the project is running and the cluster has the LLM gateway enabled.
            The per-deployment URL from [`Deployment.get_openai_url`][hsml.deployment.Deployment.get_openai_url] keeps working in the meantime.

        Note: Only some vLLM deployments are served
            The LLM gateway serves the Standard-mode vLLM deployments of the project whose LLM gateway switch is on and that do not scale to zero.
            Knative-mode deployments, deployments with a minimum of 0 instances and deployments with the switch off answer 404 here; use [`Deployment.get_openai_url`][hsml.deployment.Deployment.get_openai_url] for them.

        Returns:
            The OpenAI-compatible URL, or `None` if the Istio client is not available.

        Raises:
            hopsworks.client.exceptions.ModelServingException: If the Kubernetes namespace of the project is unknown.

        Example: Call the LLM gateway with an HTTP client
            ```python
            ms = project.get_model_serving()
            url = ms.get_openai_url()
            # url = "https://host:port/v1/namespace/v1"
            # Then use: url + "/chat/completions" with "model": "<deployment name>"
            ```
        """
        if client.istio._get_instance() is None:
            return None
        return self._llm_gateway_url(self._resolve_project_namespace())

    def _llm_gateway_url(self, namespace: str | None) -> str | None:
        """Return the OpenAI-compatible URL of the LLM gateway of the project with this namespace, or `None` without a namespace or an Istio client."""
        istio_client = client.istio._get_instance()
        if istio_client is None or not namespace:
            return None
        path_parts = self._serving_api._get_istio_project_openai_path(namespace)
        return f"{istio_client._base_url}/{'/'.join(path_parts)}"

    @public
    def get_anthropic_url(self) -> str | None:
        """Get the Anthropic-compatible base URL of the LLM gateway.

        This is the value for `ANTHROPIC_BASE_URL`, used by Claude Code and the Anthropic SDK.
        The URL is the OpenAI-compatible URL of the LLM gateway followed by `/anthropic`.
        Requests are routed to a deployment by the `model` field of the request body, which is the deployment name.
        The same availability notes as [`ModelServing.get_openai_url`][hsml.model_serving.ModelServing.get_openai_url] apply.

        Returns:
            The Anthropic-compatible base URL, or `None` if the Istio client is not available.

        Raises:
            hopsworks.client.exceptions.ModelServingException: If the Kubernetes namespace of the project is unknown.

        Example: Point Claude Code at the LLM gateway
            ```python
            ms = project.get_model_serving()
            url = ms.get_anthropic_url()
            # url = "https://host:port/v1/namespace/v1/anthropic"
            # Then set: ANTHROPIC_BASE_URL=url
            ```
        """
        openai_url = self.get_openai_url()
        if openai_url is None:
            return None
        return f"{openai_url}/anthropic"

    @public
    def get_llm_gateway(self) -> dict[str, Any]:
        """Get the state of the LLM gateway.

        Returns:
            A dict with the keys `enabled` (the project switch), `available` (whether the cluster publishes the LLM gateway) and `url` (the URL of the endpoint, or `None` if the Istio client is not available).

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.

        Example: Check the LLM gateway
            ```python
            state = project.get_model_serving().get_llm_gateway()
            if state["available"] and state["enabled"]:
                print(state["url"])
            ```
        """
        state = self._serving_api._get_llm_gateway()
        return {
            "enabled": state["enabled"],
            "available": state["available"],
            "url": self.get_openai_url(),
        }

    @public
    def get_llm_models(self) -> dict[str, Any]:
        """Get the LLMs the project's workloads can use through its LLM gateway, and the project default model.

        The list holds the project's own vLLM deployments, deployments shared with the project, the external provider models an administrator granted it, and the models of the providers the project registered itself.
        To pick a model for a job, app, agent or deployment, pass `{"source": model["source"], "id": model["id"]}` as its `llm`.
        Without a pick, a workload follows the project default model and calls it as `default`.

        Note: A shared model is served by the LLM gateway of its owner
            The project's own gateway does not serve a `SHARED` model by its name: it answers 404, or with the project's own deployment when that has the same name.
            Call the model at its `gateway_url`, or with the client of [`get_openai_client(llm=model)`][hsml.model_serving.ModelServing.get_openai_client].
            Its usage and rate limits are those of the owner project.
            The project's own gateway serves it only as `default`, when it is the project default model.

        Returns:
            The model list and the project default, as a dict with these keys.

            - `available`: whether the LLM gateway is published on the cluster and switched on for the project; the models are listed either way.
            - `reason`: why the gateway is not available, or `None`.
            - `default_model`: the project default model as `{"source", "id"}`, or `None` when the project has none. A deployment another project shares with this one can be the default, as `{"source": "SHARED", "id": "<owner project>/<deployment>"}`.
            - `default_inherited`: whether `default_model` is the cluster default model, which a project without a default of its own follows.
            - `default_routable`: whether a call to the model `default` reaches the default model now.
            - `models`: one dict per model with the keys `source` (`PROJECT`, `SHARED` or `EXTERNAL`), `id`, `name`, `gateway_name` (the `model` to send in a request to `gateway_url`), `gateway_url` (the OpenAI-compatible URL of the LLM gateway that serves the model, or `None` if the Istio client is not available or the backend does not report it), `owner` (the project sharing a `SHARED` deployment, or `None`), `provider` (the provider of an `EXTERNAL` model), `project_owned` (whether the model belongs to a provider the project registered itself), `apis` (whether `chat`, `messages` and `responses` can be called through the gateway), `context_window`, `status` (`RUNNING`, `STOPPED` or `UNAVAILABLE`) and `reason` (why it is not `RUNNING`).

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.

        Example: Pick a running chat model for a job
            ```python
            ms = project.get_model_serving()
            llms = ms.get_llm_models()
            print("project default:", llms["default_model"])
            chat = [m for m in llms["models"] if m["apis"]["chat"] and m["status"] == "RUNNING"]
            config = project.get_job_api().get_configuration("PYTHON")
            config["llm"] = {"source": chat[0]["source"], "id": chat[0]["id"]}
            ```
        """
        # The handle's project, as set_llm_default_model writes it: a later login may have moved the session elsewhere.
        return self._llm_models_from_response(
            self._serving_api._get_llm_models(self._project_id)
        )

    def _llm_models_from_response(self, llms: dict[str, Any]) -> dict[str, Any]:
        return {
            "available": llms.get("available", False),
            "reason": llms.get("reason"),
            "default_model": llms.get("defaultModel"),
            "default_inherited": llms.get("defaultInherited", False),
            "default_routable": llms.get("defaultRoutable", False),
            "models": [
                {
                    "source": item["source"],
                    "id": item["id"],
                    "name": item.get("name"),
                    "gateway_name": item.get("gatewayName"),
                    "gateway_url": self._llm_gateway_url(item.get("gatewayNamespace")),
                    "owner": item.get("owner"),
                    "provider": item.get("provider"),
                    "project_owned": item.get("projectOwned", False),
                    "apis": item.get("reachable")
                    or {"chat": False, "messages": False, "responses": False},
                    "context_window": item.get("contextWindow"),
                    "status": item.get("status"),
                    "reason": item.get("reason"),
                }
                for item in llms.get("items") or []
            ],
        }

    @public
    def set_llm_gateway(self, enabled: bool) -> dict[str, Any]:
        """Switch the LLM gateway on or off for the whole project.

        While it is off, the LLM gateway answers 404 for every deployment of the project.
        The per-deployment URLs keep working, and no deployment restarts.
        Requires the data owner role in the project.
        When the backend stores the switch but cannot apply it yet, it applies it within a minute and the call logs this at INFO level.

        Parameters:
            enabled: Whether the LLM gateway serves the deployments of the project.

        Returns:
            The state of the LLM gateway, as returned by [`get_llm_gateway`][hsml.model_serving.ModelServing.get_llm_gateway].

        Raises:
            hopsworks.client.exceptions.RestAPIError: In case the backend encounters an issue.

        Example: Turn the LLM gateway off
            ```python
            project.get_model_serving().set_llm_gateway(False)
            ```
        """
        state = self._serving_api._set_llm_gateway(enabled)
        return {
            "enabled": state["enabled"],
            "available": state["available"],
            "url": self.get_openai_url(),
        }

    @public
    def set_llm_default_model(self, llm: dict[str, str] | None) -> dict[str, Any]:
        """Set the default model of the project, which workloads without a pick of their own follow.

        Requires the data owner role in the project.

        Parameters:
            llm: The model as `{"source": "PROJECT" | "SHARED" | "EXTERNAL", "id": ...}`, taken from [`get_llm_models`][hsml.model_serving.ModelServing.get_llm_models].
                `None`, or `{"source": "DEFAULT"}`, clears the default, and the project then inherits the cluster default model.

        Returns:
            The model list and the project default, as returned by [`get_llm_models`][hsml.model_serving.ModelServing.get_llm_models].

        Raises:
            ValueError: If `llm` is not a valid pick.
            hopsworks.client.exceptions.RestAPIError: In case the backend refuses the model or encounters an issue.

        Example: Make an external model the project default
            ```python
            ms = project.get_model_serving()
            ms.set_llm_default_model({"source": "EXTERNAL", "id": "acme/big"})
            ms.set_llm_default_model(None)
            ```
        """
        pick = util._normalize_llm_pick(llm)
        # The handle's project, not the session's: a later login may have moved the session elsewhere.
        response = self._serving_api._set_llm_default(self._project_id, pick)
        if not response:
            response = self._serving_api._get_llm_models(self._project_id)
        return self._llm_models_from_response(response)

    def _resolve_project_namespace(self) -> str:
        """Return the project's Kubernetes namespace.

        The project handle passes it at construction; a handle built from a bare connection fetches it once from the backend.
        """
        if not self._project_namespace:
            self._project_namespace = (
                client._get_connection()._get_project().project_namespace
            )
        if not self._project_namespace:
            raise ModelServingException(
                "The Kubernetes namespace of the project is unknown, so the LLM gateway URL cannot be built."
            )
        return self._project_namespace

    def _get_llm_url(self, llm: dict[str, str] | None) -> str | None:
        """Return the URL of the LLM gateway that serves the pick, the project's own without one.

        The client sends the caller's API key to this URL, so it comes from the backend's list and never from `llm`.
        """
        pick = util._normalize_llm_pick(llm)
        if pick is None:
            return self.get_openai_url()
        llms = self._llm_models_from_response(
            self._serving_api._get_llm_models(
                self._project_id, timeout=_LLM_LOOKUP_TIMEOUT_SECONDS
            )
        )
        model = next(
            (
                m
                for m in llms["models"]
                if m["source"] == pick["source"] and m["id"] == pick["id"]
            ),
            None,
        )
        if model is None:
            raise ValueError(
                f"The project has no LLM {pick['source']} {pick['id']}; get_llm_models() lists the ones it can use."
            )
        if model["gateway_url"] is None and client.istio._get_instance() is not None:
            raise ModelServingException(
                f"The Hopsworks backend does not report which LLM gateway serves {pick['id']}, so it has to be upgraded to call the model with `llm`."
            )
        return model["gateway_url"]

    @public
    def get_openai_client(
        self, llm: dict[str, str] | None = None, **kwargs: Any
    ) -> openai.OpenAI:
        """Get an OpenAI client for the LLM gateway, shared by the vLLM deployments of the project.

        The client authenticates with the Hopsworks token of the current connection.
        Pass the deployment name as `model` in each request to choose the deployment.
        A deployment another project shares with this one is served by the LLM gateway of its owner, not by the project's own: pass it as `llm` to get a client of that gateway.
        Requires the `openai` package, installed with `pip install "hopsworks[openai]"`.
        Keyword arguments are passed to `openai.OpenAI`, for example `timeout`, `max_retries` or `http_client`.
        `default_headers` are merged over the authorization header set by Hopsworks.
        `base_url` and `api_key` are set by Hopsworks and cannot be passed.
        Without an `http_client`, certificates are verified as the main Hopsworks connection does.
        With `hostname_verification=True`, the certificate of the inference endpoint must cover its host; otherwise pass an `http_client` with a matching CA, or one with `verify=False`.

        Note: The endpoint answers 404 until it is available
            The LLM gateway answers 404 until a vLLM deployment of the project is running and the cluster has the LLM gateway enabled.
            The per-deployment client from [`Deployment.get_openai_client`][hsml.deployment.Deployment.get_openai_client] keeps working in the meantime.

        Note: Only some vLLM deployments are served
            The LLM gateway serves the Standard-mode vLLM deployments of the project whose LLM gateway switch is on and that do not scale to zero.
            Knative-mode deployments, deployments with a minimum of 0 instances and deployments with the switch off answer 404 here; use [`Deployment.get_openai_client`][hsml.deployment.Deployment.get_openai_client] for them.

        Parameters:
            llm: A model from [`get_llm_models`][hsml.model_serving.ModelServing.get_llm_models], or its `{"source": "PROJECT" | "SHARED" | "EXTERNAL", "id": ...}`, whose LLM gateway the client calls.
                Pass its `gateway_name` as `model` in each request.
                Without it, the client calls the project's own LLM gateway.

        Returns:
            The configured OpenAI client.

        Raises:
            hopsworks.client.exceptions.ModelServingException: If no endpoint URL is available, the Kubernetes namespace of the project is unknown, or the backend does not report which LLM gateway serves `llm`.
            ValueError: If `base_url` or `api_key` is passed, or `llm` is not a model the project can use.
            ModuleNotFoundError: If the `openai` package is not installed.
            hopsworks.client.exceptions.RestAPIError: If the backend fails to list the project's models.

        Example: Chat with a deployment through the LLM gateway
            ```python
            ms = project.get_model_serving()
            openai_client = ms.get_openai_client()
            response = openai_client.chat.completions.create(
                model="<deployment name>",
                messages=[{"role": "user", "content": "Hello"}],
            )
            ```

        Example: Chat with a deployment another project shares
            ```python
            ms = project.get_model_serving()
            shared = [m for m in ms.get_llm_models()["models"] if m["source"] == "SHARED"]
            openai_client = ms.get_openai_client(llm=shared[0])
            response = openai_client.chat.completions.create(
                model=shared[0]["gateway_name"],
                messages=[{"role": "user", "content": "Hello"}],
            )
            ```
        """
        url = self._get_llm_url(llm)
        if url is None:
            raise ModelServingException(
                "The LLM gateway is not available, because the Istio client is not set up. "
                "This happens when KServe is not installed or the Istio ingress gateway has no load balancer address."
            )
        return _build_openai_client(url, **kwargs)

    @public
    def get_workload_llm_client(self, **kwargs: Any) -> tuple[openai.OpenAI, str]:
        """Get an OpenAI client and the model name for the LLM of the current workload.

        Call it from code running in a Hopsworks job, app, notebook or deployment.
        Hopsworks gives such code the address of the project's LLM gateway in `HOPSWORKS_LLM_OPENAI_BASE_URL` and the model to use in `HOPSWORKS_LLM_MODEL`, which is the model picked for the workload or `default` for the project default.
        The client authenticates with the `SERVING_API_KEY` of the workload.
        Requires the `openai` package, which the `python` and `openai` extras install.
        Keyword arguments are passed to `openai.OpenAI`, for example `timeout` or `max_retries`.
        `base_url` and `api_key` are set by Hopsworks and cannot be passed.

        Returns:
            The OpenAI client and the model name to pass as `model` in each request.

        Raises:
            hopsworks.client.exceptions.ModelServingException: If no LLM is configured for the workload, which includes the project having no default model while the workload follows it.
            ValueError: If `base_url` or `api_key` is passed.
            ModuleNotFoundError: If the `openai` package is not installed.
            hopsworks.client.exceptions.RestAPIError: If the backend fails to list the project's models.

        Example: Chat with the LLM of the workload
            ```python
            project = hopsworks.login()
            llm_client, model = project.get_model_serving().get_workload_llm_client()
            response = llm_client.chat.completions.create(
                model=model,
                messages=[{"role": "user", "content": "Hello"}],
            )
            ```
        """
        base_url = os.environ.get(_LLM_BASE_URL_ENV)
        model = os.environ.get(_LLM_MODEL_ENV)
        api_key = os.environ.get("SERVING_API_KEY")
        if not base_url or not model:
            raise ModelServingException(
                f"{_LLM_BASE_URL_ENV} or {_LLM_MODEL_ENV} is not set: this is not a Hopsworks workload, "
                "the LLM gateway is not published on the cluster, or it is switched off for the project."
            )
        if not api_key:
            raise ModelServingException(
                "SERVING_API_KEY is not set, so the workload cannot authenticate to the LLM gateway."
            )
        if model == _LLM_DEFAULT_MODEL:
            gateway = self._serving_api._get_llm_gateway()
            if not gateway.get("defaultRoutable"):
                raise ModelServingException(_default_unusable_message(gateway))
        return _build_openai_client(base_url, token=api_key, **kwargs), model

    @public
    @property
    def project_name(self):
        """Name of the project in which Model Serving is located."""
        return self._project_name

    @public
    @property
    def project_namespace(self) -> str | None:
        """Kubernetes namespace of the project, or `None` if it was not provided."""
        return self._project_namespace

    @public
    @property
    def project_path(self):
        """Path of the project the registry is connected to."""
        return f"/Projects/{self._project_name}"

    @public
    @property
    def project_id(self):
        """Id of the project in which Model Serving is located."""
        return self._project_id

    def __repr__(self):
        return f"ModelServing(project: {self._project_name!r})"


def _default_unusable_message(gateway: dict[str, Any]) -> str:
    """Say why the model `default` cannot be called, from the state of the project's LLM gateway."""
    if gateway.get("available") is False:
        return "The LLM gateway is not published on this cluster: ask a cluster admin to turn it on."
    if gateway.get("enabled") is False:
        return (
            "The LLM gateway is switched off for this project: "
            "ask a Data Owner to turn it on in the project settings."
        )
    reserved = gateway.get("reservedDeployment")
    if reserved:
        return (
            f"The LLM gateway serves nothing in this project while the deployment {reserved} is started, "
            "because the gateway reserves that name: stop it or recreate it under another name."
        )
    default_model = gateway.get("defaultModel")
    if not default_model:
        return _NO_LLM_MESSAGE
    if default_model.get("source") == "EXTERNAL":
        return (
            f"The default LLM of this project, the external model {default_model.get('id')}, cannot be called: "
            "ask a Data Owner of the project or a cluster admin to check its provider or change the project default model."
        )
    return _DEFAULT_UNAVAILABLE_MESSAGE


def _validate_agent_identifier(value: str, field: str) -> None:
    """Reject identifiers that would be unsafe to interpolate into a dataset path.

    `name` and `environment` flow into both the upload subdirectory and predictor metadata,
    so disallowing path separators and traversal segments protects against accidental writes
    outside `<upload_dir>/<name>`.
    """
    if not _AGENT_IDENTIFIER_RE.fullmatch(value):
        raise ValueError(
            f"{field} must match {_AGENT_IDENTIFIER_RE.pattern!r}, got {value!r}"
        )


def _validate_agent_name(value: str, derived_from_entry: bool = False) -> None:
    """Reject a deployment name the backend would refuse, before anything is created or uploaded.

    A deployment's name is a segment of its inference URL and the name of its Kubernetes resources, so the backend takes lowercase letters and digits only, starting with a letter.
    Refused here because the backend says so only once the environment exists and the files are uploaded.
    """
    if _DEPLOYMENT_NAME_RE.fullmatch(value):
        return
    suggestion = re.sub(r"[^a-z0-9]", "", value.lower()).lstrip("0123456789")
    raise ValueError(
        f"name must match {_DEPLOYMENT_NAME_RE.pattern!r} (lowercase letters and digits, starting with a letter), "
        f"got {value!r}"
        + (", which was taken from the entry's file name" if derived_from_entry else "")
        + ". "
        "A deployment's name is part of its inference URL and names its Kubernetes resources, so uppercase letters, underscores and dashes are not allowed"
        + (f"; pass name={suggestion!r}, for example." if suggestion else ".")
    )


def _normalize_upload_dir(value: str) -> str:
    """Normalize `upload_dir` and ensure it stays within the project's dataset root.

    Rejects empty input, absolute paths, and any traversal that resolves to the parent of
    the project root (e.g. `Resources/../..`).
    Returns the normalized form for use in path interpolation.
    """
    if not value:
        raise ValueError("upload_dir must not be empty")
    normalized = posixpath.normpath(value)
    if normalized == ".." or normalized.startswith(("/", "../")):
        raise ValueError(
            f"upload_dir must be a relative path that stays within the project, got {value!r}"
        )
    return normalized


def _ensure_dataset_dir(ds_api, path: str) -> None:
    """Create `path` in the Hopsworks Filesystem if missing, creating parents as needed."""
    if ds_api.exists(path):
        return
    parent, _, _ = path.rpartition("/")
    if parent:
        _ensure_dataset_dir(ds_api, parent)
    ds_api.mkdir(path)


def _build_and_install_package(ds_api, env, package_dir: str, agent_dir: str) -> str:
    """Build a wheel from `package_dir`, upload it, install it into `env`, and upload a runner script.

    Returns the remote path of the runner script to use as `script_file`.
    """
    from build import ProjectBuilder  # noqa: I001
    from build.env import DefaultIsolatedEnv

    pkg_name = _read_package_name(package_dir)

    with tempfile.TemporaryDirectory() as build_dir:
        # Use an isolated env so the project's PEP 517 backend (hatchling, setuptools, …)
        # is installed on the fly rather than required up-front in the caller's env.
        with DefaultIsolatedEnv() as build_env:
            builder = ProjectBuilder.from_isolated_env(build_env, package_dir)
            build_env.install(builder.build_system_requires)
            build_env.install(builder.get_requires_for_build("wheel"))
            # `build` returns the wheel filename relative to build_dir on some versions and
            # an absolute path on others; os.path.join leaves an absolute result untouched.
            wheel_local = os.path.join(build_dir, builder.build("wheel", build_dir))

        # The distribution name (`pkg_name`) is what pip uses to install/uninstall, but it
        # may not be a valid Python identifier (e.g. "my-agent"). The runner needs the
        # importable module name, which we read from the built wheel's contents.
        module_name = _find_runnable_module(wheel_local)

        wheel_remote = ds_api.upload(wheel_local, agent_dir, overwrite=True)

        # Force a reinstall: pip skips a same-version wheel, so we uninstall first.
        # On first deploy the package is not installed yet — that 404 is expected.
        try:
            env.uninstall(pkg_name)
        except RestAPIError as e:
            if e.response.status_code != 404:
                raise

        env.install_wheel(wheel_remote)

        runner_local = os.path.join(build_dir, "runner.py")
        with open(runner_local, "w") as f:
            f.write(_runner_source(module_name))
        return ds_api.upload(runner_local, agent_dir, overwrite=True)


def _runner_source(module_name: str) -> str:
    """The script a package agent runs as: its package's `__main__.py`, as `python -m` would run it.

    `alter_sys=True` registers the running `__main__.py` as `sys.modules["__main__"]`, as `python -m` does.
    Without it the module is in no `sys.modules` entry, so a name it imported before building the `AgentApp` (Claude's `query`) is never reached when tracing rebinds early imports.
    """
    return (
        "import runpy\n"
        f"runpy.run_module({module_name!r}, run_name='__main__', alter_sys=True)\n"
    )


def _find_runnable_module(wheel_path: str) -> str:
    """Return the top-level package in the wheel that exposes a `__main__.py`.

    Used to generate the runner's `runpy.run_module(<name>, ...)` call.
    The wheel's contents are authoritative (they reflect what's actually installable and
    importable), so this works even when the distribution name differs from the importable
    name (e.g. `my-agent` distribution containing a `my_agent` package).
    """
    with zipfile.ZipFile(wheel_path) as wheel:
        candidates = sorted(
            {
                parts[0]
                for name in wheel.namelist()
                for parts in [name.split("/")]
                if len(parts) == 2 and parts[1] == "__main__.py"
            }
        )
    if len(candidates) == 1:
        return candidates[0]
    wheel_basename = os.path.basename(wheel_path)
    if not candidates:
        raise ValueError(
            f"{wheel_basename} has no top-level package with `__main__.py`; "
            "agents deployed as packages must be runnable via `python -m`."
        )
    raise ValueError(
        f"{wheel_basename} has multiple top-level packages with `__main__.py` "
        f"({', '.join(candidates)}); cannot determine the agent entry point."
    )


def _read_package_name(package_dir: str) -> str:
    """Read `[project].name` from the package's `pyproject.toml`."""
    with open(os.path.join(package_dir, "pyproject.toml"), "rb") as f:
        pyproject = tomllib.load(f)
    project = pyproject.get("project") or {}
    pkg_name = project.get("name")
    if not isinstance(pkg_name, str):
        raise ValueError(
            f"Cannot read [project].name as a static string from {package_dir}/pyproject.toml"
        )
    return pkg_name


#: The frameworks the backend accepts, and the spellings the agent SDK reads as one of them.
#: Mirrors `hopsworks_agents.protocol.tracing`, which hsml must not import.
_AGENT_FRAMEWORKS = (
    "langgraph",
    "llamaindex",
    "openai_agents",
    "claude_agents",
    "custom",
)
_AGENT_FRAMEWORK_ALIASES = {
    "openai-agents": "openai_agents",
    "openaiagents": "openai_agents",
    "claude-agents": "claude_agents",
    "claudeagents": "claude_agents",
    "claude-agent-sdk": "claude_agents",
    "claude_agent_sdk": "claude_agents",
}
#: Directories of a package whose `AgentApp(...)` calls are not the agent that is deployed.
_AGENT_SCAN_SKIPPED_DIRS = frozenset(
    {
        "build",
        "dist",
        "node_modules",
        "__pycache__",
        "venv",
        "env",
        "test",
        "tests",
        "example",
        "examples",
        "docs",
    }
)


def _normalize_agent_framework(framework: str) -> str:
    """The spelling the backend stores for a framework name, aliases resolved."""
    value = framework.strip().lower()
    return _AGENT_FRAMEWORK_ALIASES.get(value, value)


def _agent_source_files(entry_abs: str) -> list[str]:
    """The Python files of a local agent source that make up the deployed agent.

    A script is itself; a package is every module outside hidden, build, test, example and docs directories and outside virtual environments, which carry a `pyvenv.cfg` whatever they are called.
    """
    if os.path.isfile(entry_abs):
        return [entry_abs]
    paths = []
    for root, dirs, files in os.walk(entry_abs):
        dirs[:] = [
            d
            for d in dirs
            if not d.startswith(".")
            and d.lower() not in _AGENT_SCAN_SKIPPED_DIRS
            and not d.endswith(".egg-info")
            and not os.path.isfile(os.path.join(root, d, "pyvenv.cfg"))
        ]
        paths.extend(os.path.join(root, f) for f in files if f.endswith(".py"))
    return sorted(paths)


def _detect_agent_app(entry_abs: str) -> tuple[bool, str | None]:
    """Whether a local agent source builds an `AgentApp`, and the framework it names.

    Reads the source without importing it.
    `AgentApp` imported under another name (`import AgentApp as App`) counts as well.
    The framework is found only when it is a string literal in an `AgentApp(...)` call; a name the backend does not accept is recorded as `custom`, which is what the agent SDK runs it as.
    When the calls name different frameworks, none is detected rather than one picked.
    """
    uses_agent_app = False
    frameworks = set()
    for path in _agent_source_files(entry_abs):
        tree = _parse_source(path)
        if tree is None:
            continue
        names = {"AgentApp"}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom):
                names.update(
                    alias.asname
                    for alias in node.names
                    if alias.name == "AgentApp" and alias.asname
                )
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            func_name = (
                func.id
                if isinstance(func, ast.Name)
                else func.attr
                if isinstance(func, ast.Attribute)
                else None
            )
            if func_name not in names:
                continue
            uses_agent_app = True
            for keyword in node.keywords:
                if (
                    keyword.arg == "framework"
                    and isinstance(keyword.value, ast.Constant)
                    and isinstance(keyword.value.value, str)
                    and keyword.value.value.strip()
                ):
                    framework = _normalize_agent_framework(keyword.value.value)
                    if framework not in _AGENT_FRAMEWORKS:
                        framework = "custom"
                    frameworks.add(framework)
    if len(frameworks) == 1:
        return uses_agent_app, frameworks.pop()
    return uses_agent_app, None


def _parse_source(path: str) -> ast.Module | None:
    """A module's syntax tree, read with the encoding it declares; None when it cannot be read."""
    try:
        with tokenize.open(path) as f:
            return ast.parse(f.read(), filename=path)
    except (OSError, SyntaxError, ValueError):
        return None


#: The provider a framework is tied to, whatever else the agent imports.
_AGENT_FRAMEWORK_PROVIDERS = {
    "openai_agents": "openai",
    "claude_agents": "anthropic",
}
#: Top-level imports that say which provider's key the agent already holds.
_LLM_PROVIDER_IMPORTS = {
    "openai": "openai",
    "langchain_openai": "openai",
    "llama_index.llms.openai": "openai",
    "anthropic": "anthropic",
    "langchain_anthropic": "anthropic",
    "llama_index.llms.anthropic": "anthropic",
}
#: Keyword arguments, dict keys and attributes that point a model client at an endpoint of the agent's own.
_LLM_ENDPOINT_KEYWORDS = frozenset(
    {
        "base_url",
        "api_base",
        "openai_api_base",
        "azure_endpoint",
        "anthropic_api_url",
    }
)
#: Environment variables that do the same, when the source sets or reads them.
_LLM_ENDPOINT_VARIABLES = frozenset(
    {
        "OPENAI_BASE_URL",
        "OPENAI_API_BASE",
        "ANTHROPIC_BASE_URL",
        "AZURE_OPENAI_ENDPOINT",
        "CLAUDE_CODE_USE_BEDROCK",
        "CLAUDE_CODE_USE_VERTEX",
    }
)
#: Call names that build a model client, whose unpacked arguments may hold an endpoint.
_LLM_CLIENT_MARKERS = ("openai", "anthropic", "chat", "llm", "model")
#: Names that say a provider's models are reached through someone else.
_LLM_ROUTED_ELSEWHERE = ("azure", "bedrock", "vertex", "litellm")


def _routes_elsewhere(node: ast.AST) -> bool:
    """Whether one syntax node can send the agent's model calls anywhere but a provider's public API."""
    if isinstance(node, ast.keyword):
        # OpenAI(base_url=...)
        return node.arg in _LLM_ENDPOINT_KEYWORDS
    if isinstance(node, ast.Call) and any(k.arg is None for k in node.keywords):
        # OpenAI(**config): a model client's arguments that cannot be seen
        func = node.func
        name = (
            func.id
            if isinstance(func, ast.Name)
            else func.attr
            if isinstance(func, ast.Attribute)
            else ""
        ).lower()
        return any(marker in name for marker in _LLM_CLIENT_MARKERS)
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        # {"base_url": ...} and os.environ["OPENAI_BASE_URL"]
        return node.value in _LLM_ENDPOINT_KEYWORDS | _LLM_ENDPOINT_VARIABLES
    if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        # openai.base_url = ...
        return any(
            isinstance(target, ast.Attribute) and target.attr in _LLM_ENDPOINT_KEYWORDS
            for target in targets
        )
    names: list[str] = []
    if isinstance(node, ast.Import):
        names = [alias.name for alias in node.names]
    elif isinstance(node, ast.ImportFrom):
        names = [node.module or "", *(alias.name for alias in node.names)]
    elif isinstance(node, (ast.Attribute, ast.Name)):
        names = [node.attr if isinstance(node, ast.Attribute) else node.id]
    return any(
        marker in name.lower() for name in names for marker in _LLM_ROUTED_ELSEWHERE
    )


def _imported_modules(node: ast.AST) -> list[str]:
    """The modules an import names, `from a import b` counting as both `a` and `a.b`."""
    if isinstance(node, ast.Import):
        return [alias.name for alias in node.names]
    if isinstance(node, ast.ImportFrom) and node.module and not node.level:
        return [node.module, *(f"{node.module}.{alias.name}" for alias in node.names)]
    return []


def _calls_claude_session(node: ast.AST) -> bool:
    """Whether a function calls a handler context's `claude_session`.

    Called on one of the function's parameters, as `ctx.claude_session()`, or handed by it to a call, as `to_thread(ctx.claude_session)`.
    An attribute of that name read off anything else, or only read, is not the helper.
    """
    if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        return False
    arguments = node.args
    params = {
        a.arg
        for a in (
            *arguments.posonlyargs,
            *arguments.args,
            *arguments.kwonlyargs,
            *(x for x in (arguments.vararg, arguments.kwarg) if x is not None),
        )
    }

    def is_helper(value: ast.AST) -> bool:
        return (
            isinstance(value, ast.Attribute)
            and value.attr == "claude_session"
            and isinstance(value.value, ast.Name)
            and value.value.id in params
        )

    for inner in ast.walk(node):
        if isinstance(inner, ast.Call) and (
            is_helper(inner.func)
            or any(is_helper(a) for a in inner.args)
            or any(is_helper(k.value) for k in inner.keywords)
        ):
            return True
    return False


def _detect_summarizer_provider(entry_abs: str, framework: str | None) -> str | None:
    """The provider that may fold a local agent's conversation summary by default.

    Reads the source without importing it.
    The provider is the one the framework is tied to, or else the single one of OpenAI and Anthropic the source imports; two detect none rather than one picked.
    A summarizer builds a client of its own for that provider's public API, so this fails closed: a source that points a client anywhere else, unpacks a client's arguments where they cannot be read, routes through a proxy library, or has a module that cannot be read detects none.
    A missing summarizer only keeps turns verbatim; a wrong one sends the conversation to a service the agent itself does not use.
    An agent that runs in a Claude session kept on HopsFS (`ctx.claude_session()`) gets none: the session carries the conversation and the CLI compacts it itself, so a summary would be paid for and never read.
    """
    providers = set()
    reads_claude_session = imports_claude_sdk = False
    for path in _agent_source_files(entry_abs):
        tree = _parse_source(path)
        if tree is None:
            return None
        for node in ast.walk(tree):
            if _routes_elsewhere(node):
                return None
            if _calls_claude_session(node):
                reads_claude_session = True
            for module in _imported_modules(node):
                if module == "claude_agent_sdk" or module.startswith(
                    "claude_agent_sdk."
                ):
                    imports_claude_sdk = True
                for prefix, provider in _LLM_PROVIDER_IMPORTS.items():
                    if module == prefix or module.startswith(prefix + "."):
                        providers.add(provider)
    if reads_claude_session and (
        framework == "claude_agents" or (framework is None and imports_claude_sdk)
    ):
        return None
    if framework in _AGENT_FRAMEWORK_PROVIDERS:
        return _AGENT_FRAMEWORK_PROVIDERS[framework]
    return providers.pop() if len(providers) == 1 else None


def _default_agent_memory(summarizer_provider: str | None) -> DeploymentMemoryConfig:
    """The memory policy of an agent that asked for the default.

    Every tier is on: working memory is the recorded conversation and long-term memory comes with search.
    Short-term memory is folded by the given provider; without one the turns stay verbatim, since there is no model it is safe to fold with.
    """
    from hsml.deployment_memory_config import DeploymentMemoryConfig

    return DeploymentMemoryConfig(
        summarize=summarizer_provider, long_term=True, search=True
    )


def _trim_to_none(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        value = str(value)
    trimmed = value.strip()
    return trimmed or None


def _normalize_git_provider(git_provider: str | None) -> str | None:
    if hasattr(git_provider, "git_provider"):
        git_provider = git_provider.git_provider
    provider = _trim_to_none(git_provider)
    if not provider:
        return None
    normalized = _GIT_PROVIDER_ALIASES.get(provider.lower())
    return normalized or provider


def _is_valid_https_url(value: str | None) -> bool:
    if not value:
        return False
    from urllib.parse import urlparse

    try:
        parsed = urlparse(value)
    except ValueError:
        return False
    return parsed.scheme.lower() == "https" and bool(parsed.netloc)


def _is_safe_relative_path(value: str) -> bool:
    return (
        not value.startswith("/")
        and ".." not in value
        and bool(_SAFE_GIT_RELATIVE_PATH_RE.fullmatch(value))
    )


def _is_safe_branch_name(value: str) -> bool:
    return (
        not value.startswith("-")
        and ".." not in value
        and bool(_SAFE_GIT_BRANCH_NAME_RE.fullmatch(value))
    )


def _validate_git_agent_source(
    entry: str,
    git_url: str | None,
    git_provider: str | None,
    git_branch: str | None,
) -> None:
    if not _is_valid_https_url(git_url):
        raise ValueError("Git URL must be a valid https URL.")
    if not git_provider:
        raise ValueError("Git provider is required for Git-backed deployments.")
    if not _is_safe_relative_path(entry):
        raise ValueError("Predictor script must be a safe relative path.")
    if not entry.endswith(".py"):
        raise ValueError("Predictor script must be a .py file.")
    if git_branch is not None and not _is_safe_branch_name(git_branch):
        raise ValueError("Git branch must be a safe branch name.")
