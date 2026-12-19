#
#   Copyright 2020 Logical Clocks AB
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

import hsfs.feature_store
from hopsworks_common import client


# Feature stores fetched in this process, by Hopsworks endpoint and id, since a process can log in to several.
# Only where a store's online tables are is read from them, which does not change while a client runs.
_fetched_feature_stores: dict[tuple[str, int], hsfs.feature_store.FeatureStore] = {}


class FeatureStoreApi:
    def _get(self, identifier: int | str) -> hsfs.feature_store.FeatureStore:
        """Get feature store with specific id or name.

        Parameters:
            identifier: id or name of the feature store

        Returns:
            the featurestore metadata
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "featurestores", identifier]
        feature_store = hsfs.feature_store.FeatureStore.from_response_json(
            _client._send_request("GET", path_params)
        )
        _fetched_feature_stores[(_client._base_url, feature_store.id)] = feature_store
        return feature_store

    def _get_fetched(self, feature_store_id: int) -> hsfs.feature_store.FeatureStore:
        """Get a feature store by id, from the backend only when this process has not fetched it yet.

        Read from it only what is fixed for the store's lifetime, such as where its online tables are.

        Parameters:
            feature_store_id: id of the feature store, the project's own or one shared with it.

        Returns:
            The feature store as last fetched.
        """
        feature_store = _fetched_feature_stores.get(
            (client._get_instance()._base_url, feature_store_id)
        )
        if feature_store is None:
            feature_store = self._get(feature_store_id)
        return feature_store

    def _get_all(self) -> list[hsfs.feature_store.FeatureStore]:
        """Get every feature store accessible from the current project.

        Includes the project's own feature store and any feature stores
        shared with it, mirroring what the UI lists. The backend has no
        project-wide feature-group endpoint, so callers that want to see
        feature groups across shared stores must union ``get_feature_groups``
        over this list.

        Returns:
            a list of featurestore metadata objects
        """
        _client = client._get_instance()
        path_params = ["project", _client._project_id, "featurestores"]
        return [
            hsfs.feature_store.FeatureStore.from_response_json(fs)
            for fs in _client._send_request("GET", path_params)
        ]
