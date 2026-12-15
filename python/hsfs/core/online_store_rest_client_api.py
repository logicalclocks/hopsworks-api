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
import json
import logging
from datetime import date, datetime, timezone
from typing import Any

from hsfs.client import exceptions, online_store_rest_client
from hsfs.core.constants import HAS_NUMPY
from requests import Response


if HAS_NUMPY:
    import numpy as np

_logger = logging.getLogger(__name__)


class NpDatetimeEncoder(json.JSONEncoder):
    """Encodes the datetime and numpy values a serving key or passed feature can hold.

    The RonDB REST server parses a timestamp from a string and takes it as UTC.
    """

    def default(self, obj):
        if isinstance(obj, datetime):
            if obj.tzinfo is not None:
                obj = obj.astimezone(timezone.utc).replace(tzinfo=None)
            return obj.isoformat(sep=" ")
        if isinstance(obj, date):
            return obj.isoformat()
        if HAS_NUMPY:
            dtypes = (np.datetime64, np.complexfloating)
            if isinstance(obj, dtypes):
                return str(obj)
            if isinstance(obj, np.integer):
                return int(obj)
            if isinstance(obj, np.floating):
                return float(obj)
            if isinstance(obj, np.ndarray):
                if any(np.issubdtype(obj.dtype, i) for i in dtypes):
                    return obj.astype(str).tolist()
                return obj.tolist()
        return super().default(obj)


class OnlineStoreRestClientApi:
    SINGLE_VECTOR_ENDPOINT = "feature_store"
    BATCH_VECTOR_ENDPOINT = "batch_feature_store"
    RONSQL_ENDPOINT = "ronsql"
    SCAN_ENDPOINT = "scan"
    PING_ENDPOINT = "ping"

    def _execute_ronsql(
        self, query: str, database: str, explain_mode: str = "REMOVE"
    ) -> list[dict[str, Any]]:
        """Execute a RonSQL statement against the RonDB Rest Server /ronsql endpoint.

        RonSQL statements are read-only SELECTs (optionally with CTEs and joins) executed
        as pushdown queries on the RonDB data nodes.
        Requires RonDB >= 26.04 for CTE/join support.

        Parameters:
            query: The complete RonSQL statement, with all literal values already substituted
                (RonSQL has no parameter binding).
            database: The single online database the statement is resolved and authorized against.
            explain_mode: "REMOVE" executes the statement; "FORCE" plans it as an EXPLAIN
                without executing, which is used to conformance-check generated templates.

        Returns:
            The result set as a list of row dictionaries keyed by output column name.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the response status code is not 200.
                RonSQL errors (parse errors, unsupported constructs, missing indexes) surface
                as status 500 with a plain-text error body.
        """
        explain = explain_mode != "REMOVE"
        payload = {
            "query": query,
            "database": database,
            "explainMode": explain_mode,
            # the server refuses JSON output for EXPLAIN plans; the plan text itself
            # is not consumed, a 200 is the conformance verdict
            "outputFormat": "TEXT" if explain else "JSON",
        }
        if _logger.isEnabledFor(logging.DEBUG):
            # Entity keys and filter values are inlined in the statement and can be
            # sensitive, so log only operation metadata, never the interpolated SQL.
            _logger.debug(
                "Sending RonSQL request: database=%s, explainMode=%s, statement_length=%d",
                database,
                explain_mode,
                len(query),
            )
        response = online_store_rest_client._get_instance()._send_request(
            method="POST",
            path_params=[self.RONSQL_ENDPOINT],
            headers={"Content-Type": "application/json"},
            data=json.dumps(payload),
        )
        if explain and response.status_code == 200:
            return []
        body = self._handle_rdrs_feature_store_response(response)
        return body.get("data", [])

    def _execute_scan(
        self, database: str, table: str, body: dict[str, Any]
    ) -> list[dict[str, Any]]:
        """Execute an ordered index scan against the RonDB Rest Server /scan endpoint.

        The scan is RDRS's native row-returning LIMIT primitive: an index scan bounded by
        key ranges, ordered per the index, capped by `limit`.
        It serves collect rows on the REST client, since RonSQL has no row-returning reads.

        Parameters:
            database: The online database the table lives in.
            table: The online table name (`<feature_group>_<version>`).
            body: The scan request: `limit`, optional `readColumns`, optional `filters`,
                and `index` with `name`, `key_columns`, `ranges`, `order`.

        Returns:
            The scanned rows as a list of row dictionaries keyed by column name.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the response status code is not 200.
        """
        if _logger.isEnabledFor(logging.DEBUG):
            # key values are inlined in the ranges and can be sensitive: log metadata only
            _logger.debug(
                "Sending /scan request: database=%s, table=%s, limit=%s, order=%s",
                database,
                table,
                body.get("limit"),
                (body.get("index") or {}).get("order"),
            )
        response = online_store_rest_client._get_instance()._send_request(
            method="POST",
            path_params=[database, table, self.SCAN_ENDPOINT],
            headers={"Content-Type": "application/json"},
            data=json.dumps(body, cls=NpDatetimeEncoder),
        )
        response_body = self._handle_rdrs_feature_store_response(response)
        return response_body.get("data", [])

    def _get_single_raw_feature_vector(
        self, payload: dict[str, Any], timeout: float | None = None
    ) -> dict[str, Any]:
        """Get a single feature vector from the feature store.

        Check the RonDB Rest Server documentation for more details:
        https://docs.hopsworks.ai/latest/user_guides/fs/feature_view/feature-server

        Note that if no entry is found for the primary key, the http status will NOT be 404.
        Instead the status will be 200 and the "status" field in the response json body will be set
        to missing. The "features" field will be a list with the primary key values and None/null for the
        feature values.

        Parameters:
            payload: The payload to send to the RonDB REST Server Feature Store API.
                The payload should contains the following fields:
                    - "featureStoreName": The name of the feature store in which the feature view is registered.
                    - "featureViewName": The name of the feature view from which to retrieve the feature vector.
                    - "featureViewVersion": The version of the feature view from which to retrieve the feature vector.
                    - "entries": A dictionary with the feature names as keys and the primary key as values for the specific vector.
                    - "metadataOptions": Whether to include feature metadata in the response.
                        Keys are "featureName" and "featureType" and values are boolean.
                    - "passedFeatures": A dictionary with the feature names as keys and the values to substitute for this specific vector.

            timeout: Seconds to wait for the response. The configured REST default applies when unset.

        Returns:
            The response json containing the feature vector as well as status information
            and optionally descriptive metadata about the features. It contains the following fields:
                - "status": The status pertinent to this single feature vector. Allowed values are "COMPLETE", "MISSING" and "ERROR".
                - "features": A list of the feature values.
                - "metadata": A list of dictionaries with metadata for each feature. The order should match the order of the features.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the response status code is not 200.
                - 400: Requested Metadata does not exist
                - 401: Access denied. API key does not give access to the feature store (e.g feature store not shared with user),
                    or authorization header (x-api-key) is not properly set.
                - 500: Internal server error.
        """
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Sending request to RonDB Rest Server with payload: {json.dumps(payload, indent=2, cls=NpDatetimeEncoder)}"
            )
        return self._handle_rdrs_feature_store_response(
            online_store_rest_client._get_instance()._send_request(
                method="POST",
                path_params=[self.SINGLE_VECTOR_ENDPOINT],
                headers={"Content-Type": "application/json"},
                data=json.dumps(payload, cls=NpDatetimeEncoder),
                timeout=timeout,
            ),
        )

    def _get_batch_raw_feature_vectors(
        self, payload: dict[str, Any], timeout: float | None = None
    ) -> dict[str, Any]:
        """Get a list of feature vectors from the feature store.

        Check the RonDB Rest Server documentation for more details:
        https://docs.hopsworks.ai/latest/user_guides/fs/feature_view/feature-server

        Parameters:
            payload: The payload to send to the RonDB REST Server Feature Store API.
                The payload should contain the following fields:
                - "featureStoreName": The name of the feature store in which the feature view is registered.
                - "featureViewName": The name of the feature view from which to retrieve the feature vector.
                - "featureViewVersion": The version of the feature view from which to retrieve the feature vector.
                - "entries": A list of dictionaries with the feature names as keys and the primary key as values.
                - "passedFeatures": A list of dictionaries with the feature names as keys and the values to substitute.
                    Note that the list should be ordered in the same way as the entries list.
                - "metadataOptions": Whether to include feature metadata in the response.
                    Keys are "featureName" and "featureType" and values are boolean.

            timeout: Seconds to wait for the response. The configured REST default applies when unset.

        Returns:
            The response json containing the feature vector as well as status information
            and optionally descriptive metadata about the features. It contains the following fields:
                - "status": A list of the status for each feature vector retrieval. Allowed values are "COMPLETE", "MISSING" and "ERROR".
                - "features": A list containing list of the feature values for each feature_vector.
                - "metadata": A list of dictionaries with metadata for each feature. The order should match the order of the features.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the response status code is not 200.
                - 400: Requested Metadata does not exist
                - 401: Access denied. API key does not give access to the feature store (e.g feature store not shared with user),
                    or authorization header (x-api-key) is not properly set.
                - 500: Internal server error.
        """
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Sending request to RonDB Rest Server with payload: {json.dumps(payload, indent=2, cls=NpDatetimeEncoder)}"
            )
        return self._handle_rdrs_feature_store_response(
            online_store_rest_client._get_instance()._send_request(
                method="POST",
                path_params=[self.BATCH_VECTOR_ENDPOINT],
                headers={"Content-Type": "application/json"},
                data=json.dumps(payload, cls=NpDatetimeEncoder),
                timeout=timeout,
            ),
        )

    def _ping_rondb_rest_server(self) -> int:
        """Ping the RonDB Rest Server to check if it is alive.

        Returns:
            The HTTP response from the RonDB Rest Server ping endpoint.
        """
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Pinging RonDB Rest Server")
        ping_response = online_store_rest_client._get_instance()._send_request(
            method="GET", path_params=[self.PING_ENDPOINT]
        )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Received response from RonDB Rest Server: {ping_response}")
        return ping_response

    def _handle_rdrs_feature_store_response(self, response: Response) -> dict[str, Any]:
        """Raise RestAPIError or serialize the response from the RonDB Rest Server to json.

        Parameters:
            response: The response from the RonDB Rest Server.

        Returns:
            The response json if the status code is 200, otherwise raises an error.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the status code is not 200.
                - 400: Requested Metadata does not exist (e.g feature view/store does not exist)
                - 401: Access denied. API key does not give access to the feature store (e.g feature store not shared with user),
                    or authorization header (x-api-key) is not properly set.
                - 500: Internal server error.
        """
        if response.status_code == 200:
            # Decoded once at every log level.
            # DEBUG used to decode the body a second time and pretty-print every feature value, which made tracing cost more than the call it was tracing and put feature values in the log.
            decoded = response.json()
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Received response from RonDB Rest Server with status code 200, "
                    "%d bytes",
                    len(response.content),
                )
            return decoded
        if _logger.isEnabledFor(logging.ERROR):
            _logger.error(
                f"Received response from RonDB Rest Server with status code {response.status_code}"
            )
            _logger.error(f"Response: {response.text}")
        raise exceptions.RestAPIError(response.url, response)
