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
from __future__ import annotations

import json
import re
from collections import Counter
from typing import TYPE_CHECKING, Any

from hopsworks_common import client, util
from hopsworks_common.client.exceptions import (
    FeatureStoreException,
    PlatformIntelligenceException,
    RestAPIError,
)
from hsfs.core import data_source as ds
from hsfs.core import data_source_credentials_api
from hsfs.core import data_source_data as dsd
from hsfs.core import inferred_metadata as im


if TYPE_CHECKING:
    from hsfs import storage_connector as sc


# Backend RESTCodes.PlatformIntelligenceErrorCode values in hopsworks-rest-utils.
_PI_LLM_NOT_CONFIGURED = 520012
_PI_METADATA_INFERENCE_FAILED = 520013
_PI_LLM_NOT_CONFIGURED_FOR_PROJECT = 520018
_PI_LLM_PROVIDER_UNKNOWN = 520019
_PI_LLM_ACCESS_DENIED = 520020
_PI_NOT_AVAILABLE = (
    _PI_LLM_NOT_CONFIGURED,
    _PI_LLM_NOT_CONFIGURED_FOR_PROJECT,
    _PI_LLM_ACCESS_DENIED,
)

# The inference endpoint's DataSourceInferenceController.formatPreview reads fewer rows for wider schemas.
# truncateValue folds ASCII whitespace, trims U+0000 through U+0020 and clips at 120 UTF-16 code units.
_INFERENCE_VALUE_CHARS = 120
_INFERENCE_WHITESPACE = re.compile(r"\s+", re.ASCII)
_INFERENCE_TRIM = "".join(map(chr, range(33)))


class DataSourceApi:
    def _browse(
        self,
        storage_connector: sc.StorageConnector,
        path_params: list,
        query_params: dict | None = None,
    ):
        """A GET on the data source as the caller, whose missing or incomplete provided credentials are the errors worth rephrasing."""
        _client = client._get_instance()
        try:
            return _client._send_request("GET", path_params, query_params)
        except RestAPIError as err:
            codes = RestAPIError.FeatureStoreErrorCode
            if err.error_code == codes.DATA_SOURCE_CREDENTIALS_NOT_PROVIDED:
                status = "MISSING"
            elif err.error_code == codes.DATA_SOURCE_CREDENTIALS_INCOMPLETE:
                status = "INCOMPLETE"
            else:
                raise
            raise FeatureStoreException(
                data_source_credentials_api._not_provided_message(
                    storage_connector._name, status
                )
            ) from err

    def _get_databases(self, storage_connector: sc.StorageConnector) -> list[str]:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "databases",
        ]

        return self._browse(storage_connector, path_params)

    def _get_google_sheet_names(
        self, storage_connector: sc.StorageConnector
    ) -> list[str]:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "sheets",
        ]

        return _client._send_request("GET", path_params)

    def _get_crm_resources(
        self, storage_connector: sc.StorageConnector
    ) -> dsd.DataSourceData:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "resources",
        ]
        return dsd.DataSourceData.from_response_json(
            _client._send_request("GET", path_params)
        )

    def _get_tables(
        self, storage_connector: sc.StorageConnector, database: str
    ) -> list[ds.DataSource]:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "tables",
        ]

        query_params = {"database": database}

        # ``DataSource.from_response_json`` returns a single ``DataSource`` when
        # the backend payload has no ``items`` key (some connectors do this for
        # one-row responses) and ``None`` for an empty body. Normalize both so
        # the contract matches the type hint and callers can iterate freely.
        result = ds.DataSource.from_response_json(
            self._browse(storage_connector, path_params, query_params),
            storage_connector=storage_connector,
        )
        if result is None:
            return []
        if isinstance(result, ds.DataSource):
            return [result]
        return result

    def _get_no_sql_data(
        self,
        storage_connector: sc.StorageConnector,
        data_source: ds.DataSource,
        use_cached=True,
    ) -> dsd.DataSourceData:
        if storage_connector.type == "REST":
            return self._get_rest_data(storage_connector, data_source, use_cached)
        if storage_connector.type == "CRM":
            return self._get_crm_data(storage_connector, data_source, use_cached)
        if storage_connector.type == "GOOGLE_SHEETS":
            return self._get_google_sheets_data(
                storage_connector, data_source, use_cached
            )
        raise ValueError("This connector type does not support fetching NoSQL data.")

    def _get_rest_data(
        self,
        storage_connector: sc.StorageConnector,
        data_source: ds.DataSource,
        use_cached=True,
    ) -> dsd.DataSourceData:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "resources",
            data_source.table,
        ]

        query_params = {"forceRefetch": not use_cached}
        return dsd.DataSourceData.from_response_json(
            _client._send_request(
                "POST",
                path_params,
                query_params=query_params,
                headers={"content-type": "application/json"},
                data=json.dumps(data_source.rest_endpoint.to_dict()),
            )
        )

    def _get_crm_data(
        self,
        storage_connector: sc.StorageConnector,
        data_source: ds.DataSource,
        use_cached=True,
    ) -> dsd.DataSourceData:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "resources",
            data_source.table,
        ]
        query_params = data_source.to_dict()
        if use_cached is not None:
            query_params["forceRefetch"] = not use_cached

        return dsd.DataSourceData.from_response_json(
            _client._send_request("GET", path_params, query_params=query_params)
        )

    def _get_google_sheets_data(
        self,
        storage_connector: sc.StorageConnector,
        data_source: ds.DataSource,
        use_cached=True,
    ) -> dsd.DataSourceData:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "resources",
            data_source.table,
        ]
        query_params = {"forceRefetch": not use_cached}

        return dsd.DataSourceData.from_response_json(
            _client._send_request("GET", path_params, query_params=query_params)
        )

    def _start_no_sql_schema_fetch(
        self,
        storage_connector: sc.StorageConnector,
        data_sources: list[ds.DataSource],
        use_cached=True,
    ) -> dict[str, dsd.DataSourceData]:
        """Fetch the schemas of several resources with ONE backend schema-fetch job.

        The backend job processes the resources sequentially in a single container.
        Returns one entry per requested resource, keyed by resource name.
        Re-invoking while the job runs only reports progress; it never starts duplicate jobs.
        """
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "resources",
        ]
        resources = []
        for data_source in data_sources:
            resource: dict = {"name": data_source.table}
            if data_source.rest_endpoint is not None:
                resource["endpointConfig"] = data_source.rest_endpoint.to_dict()
            if data_source.metrics:
                resource["metrics"] = data_source.metrics
            if data_source.dimensions:
                resource["dimensions"] = data_source.dimensions
            resources.append(resource)
        response = _client._send_request(
            "POST",
            path_params,
            query_params={"forceRefetch": not use_cached},
            headers={"content-type": "application/json"},
            data=json.dumps({"resources": resources}),
        )
        return {
            item["name"]: dsd.DataSourceData.from_response_json(item)
            for item in (response.get("items") or [])
        }

    def _get_data(
        self, data_source: ds.DataSource, file_columns: list[str] | None = None
    ) -> dsd.DataSourceData:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            data_source._storage_connector._featurestore_id,
            "storageconnectors",
            data_source._storage_connector._name,
            "data_source",
            "data",
        ]

        query_params = data_source.to_dict()
        if file_columns is not None:
            query_params["storeFiles"] = True
            if file_columns:
                query_params["fileColumns"] = list(file_columns)

        return dsd.DataSourceData.from_response_json(
            self._browse(data_source._storage_connector, path_params, query_params)
        )

    def _get_metadata(self, data_source: ds.DataSource) -> dict:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            data_source._storage_connector._featurestore_id,
            "storageconnectors",
            data_source._storage_connector._name,
            "data_source",
            "metadata",
        ]

        query_params = data_source.to_dict()

        return self._browse(data_source._storage_connector, path_params, query_params)

    def _infer_metadata(
        self,
        storage_connector: sc.StorageConnector,
        preview_data: dsd.DataSourceData,
    ) -> im.InferredMetadata:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "infer-metadata",
        ]

        features = preview_data.features or []
        samples = _column_samples(features, preview_data.preview or [])
        columns = []
        for feature, values in zip(features, samples, strict=True):
            # column_name, not name: Feature.__init__ runs the feature-store autofix over `name`
            # (lower-cased, spaces to underscores), and the backend echoes whatever we send back as
            # `originalName`. Sending the sanitized form means a source column called USER_ID or
            # "Order Date" comes back as user_id / order_date, matches no real column, and the caller
            # silently drops every rename, type and description it was given.
            columns.append(
                {"name": feature.column_name, "type": feature.type, "values": values}
            )

        try:
            response = _client._send_request(
                "POST",
                path_params,
                headers={"content-type": "application/json"},
                data=json.dumps({"columns": columns}),
            )
        except RestAPIError as err:
            # Translate the backend codes the inference path can raise into a
            # typed exception so callers don't have to string-match server
            # messages.
            if err.error_code in _PI_NOT_AVAILABLE:
                raise PlatformIntelligenceException(
                    PlatformIntelligenceException.NOT_CONFIGURED,
                    "Platform intelligence is not enabled for this project"
                    + (f": {err.user_message}" if err.user_message else "."),
                ) from err
            if err.error_code == _PI_METADATA_INFERENCE_FAILED:
                raise PlatformIntelligenceException(
                    PlatformIntelligenceException.INFERENCE_FAILED,
                    "Platform intelligence call failed while inferring "
                    f"metadata: {err}",
                ) from err
            if err.error_code == _PI_LLM_PROVIDER_UNKNOWN:
                raise PlatformIntelligenceException(
                    PlatformIntelligenceException.UNAVAILABLE,
                    "Platform intelligence could not use the LLM Gateway right now"
                    + (f": {err.user_message}" if err.user_message else "."),
                ) from err
            raise

        return im.InferredMetadata.from_response_json(response)

    def _estimate_ingestion_resources(
        self,
        storage_connector: sc.StorageConnector,
        payload: dict,
    ) -> dict:
        _client = client._get_instance()
        path_params = [
            "project",
            _client._project_id,
            "featurestores",
            storage_connector._featurestore_id,
            "storageconnectors",
            storage_connector._name,
            "data_source",
            "estimate-ingestion-resources",
        ]

        return _client._send_request(
            "POST",
            path_params,
            headers={"content-type": "application/json"},
            data=json.dumps(payload),
        )


def _column_samples(features: list, rows: list) -> list[list]:
    """Each feature's sample values in the preview rows.

    A row is a list of {"value0": column, "value1": value} pairs.
    A document store's row holds only its own document's fields, in its own order, so cells are matched to features by name, as `_row_values` matches them.
    """
    names = [feature.name for feature in features]
    samples: list[list] = [[] for _ in features]
    row_limit = max(3, int(100 * 1.1 ** -len(features)))
    for row in rows[:row_limit]:
        values = _row_values(_cells(row), names)
        for sample, value in zip(samples, values, strict=True):
            sample.append(_inference_value(value))
    return samples


def _inference_value(value: Any) -> Any:
    """Keep enough of a long cell for the server to produce the same prompt."""
    if not isinstance(value, str) or len(value) <= _INFERENCE_VALUE_CHARS:
        return value
    # Trimming the prefix also removes an incomplete whitespace run at its end.
    # Once more than 120 characters remain, no suffix can change the first 120.
    end = _INFERENCE_VALUE_CHARS * 2
    while True:
        normalized = _INFERENCE_WHITESPACE.sub(" ", value[:end]).strip(_INFERENCE_TRIM)
        if len(normalized) > _INFERENCE_VALUE_CHARS:
            # This many code points retain at least the 120 UTF-16 units the server uses.
            return normalized[:_INFERENCE_VALUE_CHARS] + "…"
        if end >= len(value):
            return normalized
        end *= 2


def _cells(row: Any) -> list[dict]:
    """The column and value pairs of a preview row."""
    cells = row.get("values") if isinstance(row, dict) else None
    if not isinstance(cells, list):
        return []
    return [cell if isinstance(cell, dict) else {} for cell in cells]


def _row_values(cells: list[dict], names: list[str]) -> list:
    """The value of each feature named in `names` in one row, None where the row has none.

    Feature names are autofixed, as the cells' column names are not, so columns such as `customer id` and `customer_id` have one feature name.
    Features that share a name take the cells of that name in order when the row holds one for each.
    In a row that holds fewer, which feature a cell is of is unknown, and none of them takes it.
    """
    by_name: dict[str, list] = {}
    for cell in cells:
        name = util._autofix_feature_name(str(cell.get("value0")))
        by_name.setdefault(name, []).append(cell.get("value1"))
    wanted = Counter(names)
    known = {
        name: iter(values)
        for name, values in by_name.items()
        if len(values) == wanted[name]
    }
    return [next(known[name]) if name in known else None for name in names]
