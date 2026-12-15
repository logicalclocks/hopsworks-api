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

from typing import Any

from hopsworks_common import client
from hopsworks_common.client.exceptions import RestAPIError
from hsfs import decorators, feature_view, training_dataset
from hsfs.constructor import query, serving_prepared_statement
from hsfs.core import explicit_provenance, job, training_dataset_job_conf
from hsfs.core.feature_logging import FeatureLogging
from hsfs.core.job import Job


class FeatureViewApi:
    _POST = "POST"
    _GET = "GET"
    _PUT = "PUT"
    _DELETE = "DELETE"
    _VERSION = "version"
    _QUERY = "query"
    _BATCH = "batch"
    _DATA = "data"
    _PREPARED_STATEMENT = "preparedstatement"
    _TRANSFORMATION = "transformation"
    _TRAINING_DATASET = "trainingdatasets"
    _COMPUTE = "compute"
    _PROVENANCE = "provenance"
    _LINKS = "links"
    _LOGGING = "log"
    _PAUSE_LOGGING = "pause"
    _RESUME_LOGGING = "resume"
    _MATERIALIZE_LOGGING = "materialize"
    _TRANSFORMED_lOG = "transformed"
    _UNTRANSFORMED_LOG = "untransformed"

    def __init__(self, feature_store_id: int) -> None:
        self._feature_store_id = feature_store_id

    @property
    def _client(self):
        return client._get_instance()

    @property
    def _base_path(self):
        return [
            "project",
            self._client._project_id,
            "featurestores",
            self._feature_store_id,
            "featureview",
        ]

    def _post(
        self, feature_view_obj: feature_view.FeatureView
    ) -> feature_view.FeatureView:
        headers = {"content-type": "application/json"}
        return feature_view_obj.update_from_response_json(
            self._client._send_request(
                self._POST,
                self._base_path,
                headers=headers,
                data=feature_view_obj.json(),
            )
        )

    def _update(self, feature_view_obj: feature_view.FeatureView) -> None:
        headers = {"content-type": "application/json"}
        self._client._send_request(
            self._PUT,
            self._base_path
            + [feature_view_obj.name, self._VERSION, feature_view_obj.version],
            headers=headers,
            data=feature_view_obj.json(),
        )

    @decorators._catch_not_found("hsfs.feature_view.FeatureView", fallback_return=[])
    def _get_by_name(self, name: str) -> list[feature_view.FeatureView]:
        """Get a feature view from the backend using its name.

        Parameters:
            name: Name of the feature view.

        Returns:
            A list that contains all version of the feature view.

        Raises:
            ValueError: If the feature group associated with the feature view cannot be found.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request
        """
        path = self._base_path + [name]
        try:
            return [
                feature_view.FeatureView.from_response_json(fv)
                for fv in self._client._send_request(
                    self._GET,
                    path,
                    {
                        "expand": [
                            "query",
                            "features",
                            "transformationfunctions",
                            "mandatorytags",
                        ]
                    },
                )["items"]
            ]
        except RestAPIError as e:
            if e.response.json().get("errorCode", "") == 270009:
                raise ValueError(
                    "Cannot get back the feature view because the query defined is no longer valid."
                    " Some feature groups used in the query may have been deleted. You can clean up this feature view on the UI"
                    " or `FeatureView.clean`."
                ) from e
            raise e

    @decorators._catch_not_found("hsfs.feature_view.FeatureView", fallback_return=None)
    def _get_by_name_version(self, name: str, version: int) -> feature_view.FeatureView:
        """Get a feature view from the backend using both name and version.

        Parameters:
            name: Name of feature view.
            version: Version of the feature view.

        Returns:
            The feature view with the specified name and version.

        Raises:
            ValueError: If the feature group associated with the feature view cannot be found.
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request
        """
        path = self._base_path + [name, self._VERSION, version]
        try:
            return feature_view.FeatureView.from_response_json(
                self._client._send_request(
                    self._GET,
                    path,
                    {
                        "expand": [
                            "query",
                            "features",
                            "transformationfunctions",
                            "mandatorytags",
                        ]
                    },
                )
            )
        except RestAPIError as e:
            if e.response.json().get("errorCode", "") == 270009:
                raise ValueError(
                    "Cannot get back the feature view because the query defined is no longer valid."
                    " Some feature groups used in the query may have been deleted. You can clean up this feature view on the UI"
                    " or `FeatureView.clean`."
                ) from e
            raise e

    def _get_all(
        self, latest_version_only: bool = True, with_features: bool = False
    ) -> list[dict[str, Any]]:
        path = self._base_path
        query_params = {}
        if latest_version_only:
            query_params["filter_by"] = "latest_version"
        if with_features:
            query_params["expand"] = ["features"]
        return self._client._send_request(
            "GET",
            path_params=path,
            query_params={"expand": ["features"]} if with_features else None,
        )["items"]

    def _delete_by_name(self, name: str, force: bool = False) -> None:
        path = self._base_path + [name]
        query_params = {"force": force} if force else {}
        self._client._send_request(self._DELETE, path, query_params)

    def _delete_by_name_version(
        self, name: str, version: int, force: bool = False
    ) -> None:
        path = self._base_path + [name, self._VERSION, version]
        query_params = {"force": force} if force else {}
        self._client._send_request(self._DELETE, path, query_params)

    def _get_batch_query(
        self,
        name: str,
        version: int,
        start_time: int | None,
        end_time: int | None,
        training_dataset_version: int | None = None,
        with_label: bool = False,
        primary_keys: bool = False,
        event_time: bool = False,
        inference_helper_columns: bool = False,
        training_helper_columns: bool = False,
        is_python_engine: bool = False,
        extra_filter=None,
        training_data: bool = False,
    ) -> query.Query:
        path = self._base_path + [
            name,
            self._VERSION,
            version,
            self._QUERY,
            self._BATCH,
        ]
        query_params = {
            "start_time": start_time,
            "end_time": end_time,
            "with_label": with_label,
            "with_primary_keys": primary_keys,
            "with_event_time": event_time,
            "inference_helper_columns": inference_helper_columns,
            "training_helper_columns": training_helper_columns,
            "is_hive_engine": is_python_engine,
            "td_version": training_dataset_version,
        }
        if training_data:
            # Reads td_version at the feature group snapshots it recorded; without it the
            # version only adds its filters, as batch inference needs.
            query_params["training_data"] = True
        if extra_filter is not None:
            headers = {"content-type": "application/json"}
            return query.Query.from_response_json(
                self._client._send_request(
                    self._POST,
                    path,
                    query_params,
                    headers=headers,
                    data=extra_filter.json(),
                )
            )
        return query.Query.from_response_json(
            self._client._send_request(
                self._GET,
                path,
                query_params,
            )
        )

    def _get_serving_prepared_statement(
        self,
        name: str,
        version: int,
        batch: bool,
        inference_helper_columns: bool,
        logging_meta_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
    ) -> list[serving_prepared_statement.ServingPreparedStatement]:
        """Get the prepared statement for fetching feature vectors.

        Parameters:
            name: Name of the feature view.
            version: Version of the feature view.
            batch: Whether to get the prepared statement for batch feature vector retrieval.
            inference_helper_columns: Whether to include inference helper columns in the prepared statement.
            logging_meta_data: Whether to include logging meta data in the prepared statement. i.e return feature vector along with inference helper columns and event time of the root feature group.
            feature_vector_with_inference_helpers: Whether to include inference helper columns along with regular features in the prepared statement.

        Returns:
            The prepared statement for fetching feature vectors.
        """
        path = self._base_path + [
            name,
            self._VERSION,
            version,
            self._PREPARED_STATEMENT,
        ]
        headers = {"content-type": "application/json"}
        query_params = {
            "batch": batch,
            "inference_helper_columns": inference_helper_columns,
            "logging_meta_data": logging_meta_data,
            "feature_vector_with_inference_helpers": feature_vector_with_inference_helpers,
        }
        return serving_prepared_statement.ServingPreparedStatement.from_response_json(
            self._client._send_request("GET", path, query_params, headers=headers)
        )

    def _create_training_dataset(
        self,
        name: str,
        version: int,
        training_dataset_obj: training_dataset.TrainingDataset,
    ) -> training_dataset.TrainingDataset:
        path = self._get_training_data_base_path(name, version)
        headers = {"content-type": "application/json"}
        return training_dataset_obj.update_from_response_json(
            self._client._send_request(
                "POST", path, headers=headers, data=training_dataset_obj.json()
            )
        )

    def _get_training_dataset_by_version(
        self, name: str, version: int, training_dataset_version: int
    ) -> training_dataset.TrainingDataset:
        path = self._get_training_data_base_path(
            name, version, training_dataset_version
        )
        return training_dataset.TrainingDataset.from_response_json_single(
            self._client._send_request("GET", path)
        )

    def _get_training_datasets(
        self, name: str, version: int
    ) -> list[training_dataset.TrainingDataset]:
        path = self._get_training_data_base_path(name, version)
        return training_dataset.TrainingDataset.from_response_json(
            self._client._send_request("GET", path)
        )

    def _compute_training_dataset(
        self,
        name: str,
        version: int,
        training_dataset_version: int,
        td_app_conf: training_dataset_job_conf.TrainingDatasetJobConf,
    ) -> job.Job:
        path = self._get_training_data_base_path(
            name, version, training_dataset_version
        ) + [self._COMPUTE]
        headers = {"content-type": "application/json"}
        return job.Job.from_response_json(
            self._client._send_request(
                "POST", path, headers=headers, data=td_app_conf.json()
            )
        )

    def _delete_training_data(self, name: str, version: int) -> None:
        path = self._get_training_data_base_path(name, version)
        return self._client._send_request("DELETE", path)

    def _delete_training_data_version(
        self, name: str, version: int, training_dataset_version: int
    ) -> None:
        path = self._get_training_data_base_path(
            name, version, training_dataset_version
        )
        return self._client._send_request("DELETE", path)

    def _delete_training_dataset_only(self, name: str, version: int) -> None:
        path = self._get_training_data_base_path(name, version) + [self._DATA]
        return self._client._send_request("DELETE", path)

    def _delete_training_dataset_only_version(
        self, name: str, version: int, training_dataset_version: int
    ) -> None:
        path = self._get_training_data_base_path(
            name, version, training_dataset_version
        ) + [self._DATA]

        return self._client._send_request("DELETE", path)

    def _get_training_data_base_path(
        self, name: str, version: int, training_data_version: int | None = None
    ) -> list[str | int]:
        if training_data_version:
            return self._base_path + [
                name,
                self._VERSION,
                version,
                self._TRAINING_DATASET,
                self._VERSION,
                training_data_version,
            ]
        return self._base_path + [
            name,
            self._VERSION,
            version,
            self._TRAINING_DATASET,
        ]

    def _get_parent_feature_groups(
        self, name: str, version: int
    ) -> explicit_provenance.Links:
        """Get the parents of this feature view, based on explicit provenance.

        Parents are feature groups or external feature groups. These feature
        groups can be accessible, deleted or inaccessible.
        For deleted and inaccessible feature groups, only a minimal information is
        returned.

        Parameters:
            name: Name of the feature view.
            version: Version of the feature view.

        Returns:
            The feature groups used to generated this feature view.
        """
        _client = client._get_instance()
        path_params = self._base_path + [
            name,
            self._VERSION,
            version,
            self._PROVENANCE,
            self._LINKS,
        ]
        query_params = {
            "expand": "provenance_artifacts",
            "upstreamLvls": 1,
            "downstreamLvls": 0,
        }
        links_json = _client._send_request("GET", path_params, query_params)
        return explicit_provenance.Links.from_response_json(
            links_json,
            explicit_provenance.Links.Direction.UPSTREAM,
            explicit_provenance.Links.Type.FEATURE_GROUP,
        )

    def _get_models_provenance(
        self,
        feature_view_name: str,
        feature_view_version: int,
        training_dataset_version: int | None = None,
    ) -> explicit_provenance.Links:
        """Get the generated models using this feature view, based on explicit provenance.

        These models can be accessible or inaccessible. Explicit
        provenance does not track deleted generated model links, so deleted
        will always be empty.
        For inaccessible models, only a minimal information is returned.

        Parameters:
            feature_view_name: Filter generated models based on feature view name.
            feature_view_version: Filter generated models based on feature view version.
            training_dataset_version: Filter generated models based on the used training dataset version.

        Returns:
            The models generated using this feature view.
        """
        _client = client._get_instance()
        path_params = self._base_path + [
            feature_view_name,
            self._VERSION,
            feature_view_version,
            self._PROVENANCE,
            self._LINKS,
        ]
        query_params = {
            "expand": "provenance_artifacts",
            "upstreamLvls": 0,
            "downstreamLvls": 2,
        }
        links_json = _client._send_request("GET", path_params, query_params)
        return explicit_provenance.Links.from_response_json(
            links_json,
            explicit_provenance.Links.Direction.DOWNSTREAM,
            explicit_provenance.Links.Type.MODEL,
            training_dataset_version=training_dataset_version,
        )

    def _enable_feature_logging(
        self,
        feature_view_name: str,
        feature_view_version: int,
        feature_logging_object: FeatureLogging = None,
    ):
        _client = client._get_instance()
        path_params = self._base_path + [
            feature_view_name,
            self._VERSION,
            feature_view_version,
            self._LOGGING,
        ]
        headers = {"content-type": "application/json"}
        data = feature_logging_object.json() if feature_logging_object else {}
        _client._send_request("PUT", path_params, {}, headers=headers, data=data)

    def _pause_feature_logging(
        self,
        feature_view_name: str,
        feature_view_version: int,
    ):
        _client = client._get_instance()
        path_params = self._base_path + [
            feature_view_name,
            self._VERSION,
            feature_view_version,
            self._LOGGING,
            self._PAUSE_LOGGING,
        ]
        return _client._send_request("POST", path_params, {})

    def _resume_feature_logging(
        self,
        feature_view_name: str,
        feature_view_version: int,
    ):
        _client = client._get_instance()
        path_params = self._base_path + [
            feature_view_name,
            self._VERSION,
            feature_view_version,
            self._LOGGING,
            self._RESUME_LOGGING,
        ]
        return _client._send_request("POST", path_params, {})

    def _materialize_feature_logging(
        self,
        feature_view_name: str,
        feature_view_version: int,
    ):
        _client = client._get_instance()
        path_params = self._base_path + [
            feature_view_name,
            self._VERSION,
            feature_view_version,
            self._LOGGING,
            self._MATERIALIZE_LOGGING,
        ]
        jobs_json = _client._send_request("POST", path_params, {})
        jobs = []
        if jobs_json.get("count", 0) > 1:
            for item in jobs_json["items"]:
                jobs.append(Job.from_response_json(item))
        else:
            jobs.append(Job.from_response_json(jobs_json))
        return jobs

    @decorators._catch_not_found(
        "hsfs.core.feature_logging.FeatureLogging", fallback_return=None
    )
    def _get_feature_logging(
        self,
        feature_view_name: str,
        feature_view_version: int,
    ):
        _client = client._get_instance()
        path_params = self._base_path + [
            feature_view_name,
            self._VERSION,
            feature_view_version,
            self._LOGGING,
        ]
        return FeatureLogging.from_response_json(
            _client._send_request("GET", path_params, {})
        )

    def _delete_feature_logs(
        self,
        feature_view_name: str,
        feature_view_version: int,
        transformed: bool = None,
        transport: str | None = None,
    ):
        _client = client._get_instance()
        path_params = self._base_path + [
            feature_view_name,
            self._VERSION,
            feature_view_version,
            self._LOGGING,
        ]
        if transformed is not None:
            if transformed:
                path_params += [self._TRANSFORMED_lOG]
            else:
                path_params += [self._UNTRANSFORMED_LOG]
        # The emptied logging group is recreated for this transport when named.
        query_params = {"transport": transport} if transport else {}
        _client._send_request("DELETE", path_params, query_params)
