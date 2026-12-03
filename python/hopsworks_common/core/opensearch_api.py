#
#   Copyright 2023 Logical Clocks AB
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

import os
from typing import Any

import opensearchpy
from furl import furl
from hopsworks_apigen import also_available_as, public
from hopsworks_common import client, usage
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core.variable_api import VariableApi


@also_available_as(
    "hopsworks.core.opensearch_api.OPENSEARCH_CONFIG",
    "hsfs.core.opensearch_api.OPENSEARCH_CONFIG",
)
class OPENSEARCH_CONFIG:
    ELASTIC_ENDPOINT_ENV_VAR = "ELASTIC_ENDPOINT"
    SSL_CONFIG = "es.net.ssl"
    NODES_WAN_ONLY = "es.nodes.wan.only"
    NODES = "es.nodes"
    SSL_KEYSTORE_LOCATION = "es.net.ssl.keystore.location"
    SSL_KEYSTORE_PASSWORD = "es.net.ssl.keystore.pass"
    SSL_TRUSTSTORE_LOCATION = "es.net.ssl.truststore.location"
    SSL_TRUSTSTORE_PASSWORD = "es.net.ssl.truststore.pass"
    HTTP_AUTHORIZATION = "es.net.http.header.Authorization"
    INDEX = "es.resource"
    HOSTS = "hosts"
    HTTP_COMPRESS = "http_compress"
    HEADERS = "headers"
    USE_SSL = "use_ssl"
    VERIFY_CERTS = "verify_certs"
    SSL_ASSERT_HOSTNAME = "ssl_assert_hostname"
    CA_CERTS = "ca_certs"
    HTTP_AUTH = "http_auth"
    POOL_MAXSIZE = "pool_maxsize"
    POOL_MAXSIZE_ENV_VAR = "HOPSWORKS_OPENSEARCH_POOL_MAXSIZE"
    # opensearch-py's own default before 2.4.0, which dropped it to a single connection.
    DEFAULT_POOL_MAXSIZE = 10


# opensearch-py 2.4.0 renamed the pool size argument from maxsize, and each version silently ignores the other name.
_POOL_MAXSIZE_ARGUMENT = (
    OPENSEARCH_CONFIG.POOL_MAXSIZE
    if opensearchpy.__version__[0:2] >= (2, 4)
    else "maxsize"
)


def _pool_maxsize(configured: Any = None) -> int:
    """The number of connections an OpenSearch client keeps open per node, for concurrent requests to reuse.

    Connections are opened on demand, so a size above the number of concurrent requests costs nothing.
    An empty environment variable counts as unset.

    Parameters:
        configured: The size a storage connector sets, which takes precedence over the environment variable `HOPSWORKS_OPENSEARCH_POOL_MAXSIZE`.

    Returns:
        The configured size, or 10 when neither sets one.

    Raises:
        hopsworks.client.exceptions.FeatureStoreException: If the size is not a positive integer.
    """
    if configured is not None:
        value = configured
        source = f"The OpenSearch connector option opensearchpy.{OPENSEARCH_CONFIG.POOL_MAXSIZE}"
    else:
        value = os.environ.get(OPENSEARCH_CONFIG.POOL_MAXSIZE_ENV_VAR, "").strip()
        if not value:
            return OPENSEARCH_CONFIG.DEFAULT_POOL_MAXSIZE
        source = OPENSEARCH_CONFIG.POOL_MAXSIZE_ENV_VAR
    # Connector options arrive as strings, and opensearch-py ignores a size that is not an int.
    try:
        size = int(str(value).strip())
    except ValueError:
        size = 0
    if size < 1:
        raise FeatureStoreException(
            f"{source} must be a positive integer, got '{value}'."
        )
    return size


def _with_pool_maxsize(config: dict[str, Any]) -> dict[str, Any]:
    """A copy of an OpenSearch client configuration with its pool size resolved under the argument name the installed opensearch-py reads.

    Parameters:
        config: Client arguments, whose `pool_maxsize` is the size a storage connector sets, if any.

    Raises:
        hopsworks.client.exceptions.FeatureStoreException: If the size is not a positive integer.
    """
    config = dict(config)
    size = _pool_maxsize(config.pop(OPENSEARCH_CONFIG.POOL_MAXSIZE, None))
    config[_POOL_MAXSIZE_ARGUMENT] = size
    return config


@public(
    "hopsworks.core.opensearch_api.OpenSearchApi",
    "hsfs.core.opensearch_api.OpenSearchApi",
)
class OpenSearchApi:
    def __init__(self) -> None:
        self._variable_api: VariableApi = VariableApi()

    def _get_opensearch_url(self) -> str:
        if client._is_external():
            external_domain = self._variable_api._get_loadbalancer_external_domain(
                "opensearch"
            )
            return f"https://{external_domain}:9200"
        service_discovery_domain = self._variable_api._get_service_discovery_domain()
        if service_discovery_domain == "":
            raise FeatureStoreException(
                "Client could not locate service_discovery_domain "
                "in Hopsworks cluster configuration or variable is empty."
            )
        return f"https://rest.elastic.service.{service_discovery_domain}:9200"

    @public
    @usage._method_logger
    def get_project_index(self, index: str) -> str:
        """This helper method prefixes the supplied index name with the project name to avoid index name clashes.

        Parameters:
            index: The opensearch index to interact with.

        Returns:
            A valid opensearch index name.
        """
        _client = client._get_instance()
        return (_client._project_name + "_" + index).lower()

    @public
    @usage._method_logger
    def get_default_py_config(
        self, feature_store_id: int | None = None
    ) -> dict[str, Any]:
        """Get the required opensearch configuration to setup a connection using the *opensearch-py* library.

        ```python
        import hopsworks
        from opensearchpy import OpenSearch

        project = hopsworks.login()

        opensearch_api = project.get_opensearch_api()

        client = OpenSearch(**opensearch_api.get_default_py_config())
        ```

        Info: Keeps connections open for concurrent requests, ~=5.2.6
            The client keeps up to 10 connections open per node, so that concurrent requests reuse them rather than each opening its own.
            Set the environment variable `HOPSWORKS_OPENSEARCH_POOL_MAXSIZE` to change the number.
            An empty value counts as unset; any other value that is not a positive integer raises rather than falling back to the default.
            The size is returned as `pool_maxsize`, or as `maxsize` with opensearch-py before 2.4.0, which reads only that name.

        Parameters:
            feature_store_id: The id of the feature store to get the configuration for.

        Returns:
            A dictionary with required configuration.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If `HOPSWORKS_OPENSEARCH_POOL_MAXSIZE` is set but is not a positive integer.
        """
        url = furl(self._get_opensearch_url())
        return {
            OPENSEARCH_CONFIG.HOSTS: [{"host": url.host, "port": url.port}],
            OPENSEARCH_CONFIG.HTTP_COMPRESS: False,
            OPENSEARCH_CONFIG.HEADERS: {
                "Authorization": self._get_authorization_token(feature_store_id)
            },
            OPENSEARCH_CONFIG.USE_SSL: True,
            OPENSEARCH_CONFIG.VERIFY_CERTS: True,
            OPENSEARCH_CONFIG.SSL_ASSERT_HOSTNAME: False,
            OPENSEARCH_CONFIG.CA_CERTS: client._get_instance()._get_ca_chain_path(),
            _POOL_MAXSIZE_ARGUMENT: _pool_maxsize(),
        }

    def _get_authorization_token(self, feature_store_id: int | None = None) -> str:
        """Get OpenSearch JWT token.

        Returns:
            OpenSearch JWT token.

        Raises:
            hopsworks.client.exceptions.RestAPIError: If the backend encounters an error when handling the request
        """
        _client = client._get_instance()
        # Do not use feature store id for now since the backend is not yet updated to use it.
        path_params = ["elastic", "jwt", _client._project_id]

        headers = {"content-type": "application/json"}
        return _client._send_request("GET", path_params, headers=headers)["token"]
