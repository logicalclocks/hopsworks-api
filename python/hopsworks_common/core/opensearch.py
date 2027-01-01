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

import contextlib
import copy
import logging
import re
import threading
from functools import wraps

import opensearchpy
import urllib3
from hopsworks_apigen import also_available_as, public
from hopsworks_common.client.exceptions import (
    FeatureStoreException,
    VectorDatabaseException,
)
from hopsworks_common.core.opensearch_api import (
    OPENSEARCH_CONFIG,
    OpenSearchApi,
    _pool_maxsize,
    _with_pool_maxsize,
)
from opensearchpy import OpenSearch
from opensearchpy.exceptions import (
    AuthenticationException,
    AuthorizationException,
    ConnectionError,
    ConnectionTimeout,
    NotFoundError,
    RequestError,
    TransportError,
)
from retrying import retry


def _is_timeout(exception):
    return isinstance(
        exception, (urllib3.exceptions.ReadTimeoutError, ConnectionTimeout)
    )


def _request_error_exception(
    e: RequestError, client_wrapper
) -> VectorDatabaseException:
    error = e.info.get("error") or {}
    caused_by = error.get("caused_by")
    # A knn query with the filter inside reports k out of range at the top level, without caused_by.
    if not caused_by and error.get("type") == "illegal_argument_exception":
        caused_by = error
    if caused_by and caused_by["type"] == "illegal_argument_exception":
        if client_wrapper and isinstance(client_wrapper, ProjectOpenSearchClient):
            return client_wrapper._create_vector_database_exception(caused_by["reason"])
        return VectorDatabaseException(
            VectorDatabaseException.OTHERS,
            f"Error in Opensearch request: {caused_by['reason']}",
            e.info,
        )
    return VectorDatabaseException(
        VectorDatabaseException.OTHERS,
        f"Error in Opensearch request: {e}",
        e.info,
    )


def _closed_client_exception(feature_store_id) -> FeatureStoreException:
    owner = "" if feature_store_id is None else f" of feature store {feature_store_id}"
    return FeatureStoreException(
        f"The OpenSearch client{owner} was closed by a logout or after a failed request; "
        "send the request again."
    )


def _handle_opensearch_exception(func):
    """Decorate a `ProjectOpenSearchClient` request method, which takes the OpenSearch client to send the request with after `self`.

    A refresh after a failed connection or authentication then replaces exactly the client that failed, even when another thread replaced the current client meanwhile.
    """

    @wraps(func)
    def error_handler_wrapper(client_wrapper, *args, **kw):
        opensearch_client = None
        try:
            opensearch_client = client_wrapper._get_opensearch_client()
            return func(client_wrapper, opensearch_client, *args, **kw)
        except ConnectionTimeout:
            # A ConnectionError subclass, but the connection works: the retry backs off on the same client and its pool.
            raise
        except (ConnectionError, AuthenticationException):
            # OpenSearchConnectionError occurs when connection is closed.
            # OpenSearchAuthenticationException occurs when jwt is expired
            client_wrapper._refresh_opensearch_connection(opensearch_client)
            # A RequestError raised in this handler skips the sibling clause below, so the retried request converts its own.
            try:
                return func(
                    client_wrapper, client_wrapper._get_opensearch_client(), *args, **kw
                )
            except RequestError as e:
                raise _request_error_exception(e, client_wrapper) from e
        except RequestError as e:
            raise _request_error_exception(e, client_wrapper) from e
        except Exception as e:
            if _is_timeout(e):
                raise FeatureStoreException(
                    ProjectOpenSearchClient.TIMEOUT_ERROR_MSG
                ) from e
            # The server answered with an HTTP error, so the connection and its configuration work.
            # ConnectionError carries "N/A" rather than an int.
            if isinstance(e, TransportError) and isinstance(e.status_code, int):
                raise e
            # Any other error may come from a broken client, so a federated one is dropped rather than reused.
            if not client_wrapper.is_cluster_client:
                OpenSearchClientSingleton._invalidate_cache(
                    client_wrapper.feature_store_id,
                    close_opensearch_client=True,
                    wrapper=client_wrapper,
                    failed_client=opensearch_client,
                )
            raise e

    return error_handler_wrapper


@public(
    "hopsworks.core.opensearch.OpensearchRequestOption",
    "hsfs.core.opensearch.OpensearchRequestOption",
)
class OpensearchRequestOption:
    DEFAULT_OPTION_MAP = {
        "timeout": "30s",
    }

    DEFAULT_OPTION_MAP_V2_3 = {
        # starting from opensearch client v2.3, timeout should be in int/float
        # https://github.com/opensearch-project/opensearch-py/pull/394
        "timeout": 30,
    }

    @public
    @classmethod
    def get_version(cls) -> tuple[int, int]:
        """Get the major and minor version of the opensearch client.

        Returns:
            A tuple containing the major and minor version of the opensearch client.
        """
        return opensearchpy.__version__[0:2]

    @public
    @classmethod
    def get_options(cls, options: dict) -> dict:
        """Construct a map of options for the request to the vector database.

        Parameters:
            options:
                The options used for the request to the vector database.
                The keys are attribute values of the OpensearchRequestOption class.

        Returns:
            A dictionary containing the constructed options map, where keys represent attribute values of the OpensearchRequestOption class, and values are obtained either from the provided options or default values if not available.
        """
        default_option = (
            cls.DEFAULT_OPTION_MAP
            if cls.get_version() < (2, 3)
            else cls.DEFAULT_OPTION_MAP_V2_3
        )
        if options:
            # make lower case to avoid issues with cases
            options = {k.lower(): v for k, v in options.items()}
            new_options = {}
            for option, value in default_option.items():
                if option in options:
                    if (
                        option == "timeout"
                        and cls.get_version() < (2, 3)
                        and isinstance(options[option], int)
                    ):
                        new_options[option] = f"{options[option]}s"
                    else:
                        new_options[option] = options[option]
                else:
                    new_options[option] = value
            return new_options
        return default_option


class ProjectOpenSearchClient:
    """Wrapper for OpenSearch client associated with a specific project.

    Thread-safe and can be used concurrently.
    """

    TIMEOUT_ERROR_MSG = """
    Cannot fetch results from Opensearch due to timeout. It is because the server is busy right now or longer time is needed to reload a large index. Try and increase the timeout limit by providing the parameter `options={"timeout": 60}` in the method `find_neighbor` or `count`.
    """

    def __init__(
        self,
        opensearch_client: OpenSearch,
        feature_store_id: int = None,
        is_cluster_client: bool = True,
    ):
        self._opensearch_client = opensearch_client
        self._feature_store_id = feature_store_id
        self._is_cluster_client = is_cluster_client
        # Taken before OpenSearchClientSingleton._cache_lock whenever both are held.
        self._client_lock = threading.RLock()
        # Set under _client_lock when logout starts or the wrapper leaves the cache, after which it hands out no new client.
        self._evicted = False

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=5,
        retry_on_exception=_is_timeout,
    )
    @_handle_opensearch_exception
    def _search(
        self, opensearch_client, index=None, body=None, options=None, params=None
    ):
        """Search `index`; `params` adds URL parameters the request options do not cover."""
        return opensearch_client.search(
            body=body,
            index=index,
            params={**OpensearchRequestOption.get_options(options), **(params or {})},
        )

    def _search_once(self, index=None, body=None, request_timeout=None):
        """Search in one request, so that it takes no longer than `request_timeout`.

        Unlike `_search`, neither this wrapper nor the OpenSearch transport retries it or backs off, and it raises what the OpenSearch client raises.
        A failed connection or authentication is refreshed for the next request; a timeout is not, as the caller set it.

        Parameters:
            index: The indices to search.
            body: The search request.
            request_timeout: Seconds the request may take, or `None` for the client's default.

        Returns:
            The search response.
        """
        # The transport retries a failed connection or a 502, 503 or 504 itself, up to max_retries times.
        # A copy of the client over a copy of its transport, sharing its connections, retries none and leaves the
        # shared client's retries to everything else.
        used_client = self._get_opensearch_client()
        opensearch_client = copy.copy(used_client)
        opensearch_client.transport = copy.copy(opensearch_client.transport)
        opensearch_client.transport.max_retries = 0
        try:
            return opensearch_client.search(
                body=body,
                index=index,
                # The HTTP timeout in every opensearch-py version, whereas the timeout OpensearchRequestOption sets
                # is the server's search timeout before 2.3.
                params={}
                if request_timeout is None
                else {"request_timeout": request_timeout},
            )
        except ConnectionTimeout:
            raise
        except (ConnectionError, AuthenticationException):
            self._refresh_opensearch_connection(used_client)
            raise

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=5,
        retry_on_exception=_is_timeout,
    )
    @_handle_opensearch_exception
    def _get_field_mapping(
        self, opensearch_client: OpenSearch, index: str, field: str
    ) -> dict | None:
        """The mapping of `field` in `index`, or None when this client may not read it or the index does not exist."""
        # Not GET <index>/_mapping, which the read role of a shared feature group does not allow.
        # No request options: opensearch-py before 2.3 sends the timeout as a query parameter, which this endpoint rejects.
        try:
            return opensearch_client.indices.get_field_mapping(
                fields=field, index=index
            )
        except (AuthorizationException, NotFoundError):
            return None

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=5,
        retry_on_exception=_is_timeout,
    )
    @_handle_opensearch_exception
    def _multi_search_request(
        self, opensearch_client, index=None, body=None, options=None
    ):
        """Send the batch. Transport failures are the decorated concern; entries are not."""
        return opensearch_client.msearch(
            body=body, index=index, params=OpensearchRequestOption.get_options(options)
        )

    def _multi_search(self, index=None, body=None, options=None):
        """Run several searches in one request, answered in the order they were sent.

        Each search is sent verbatim, so a batch means one round trip rather
        than one per search and nothing about what any of them asks for.

        A search that fails inside a batch is reported the way the same search
        failing on its own is. OpenSearch answers a multi-search with HTTP 200
        and puts each failure in its own entry, so a permission error, a shard
        failure or an overloaded node arrives as a normal response carrying an
        error, and a caller reading hits out of it would see no results rather
        than a failure.

        The entries are read outside the transport handler on purpose. One
        search being refused says nothing about the connection, so it must not
        drop the client from the cache or be retried as if it were a timeout.
        """
        result = self._multi_search_request(index=index, body=body, options=options)
        for response in result.get("responses", []):
            self._raise_for_search_error(response)
        return result

    def _raise_for_search_error(self, response):
        """Raise for one multi-search entry that did not succeed."""
        if not isinstance(response, dict):
            raise VectorDatabaseException(
                VectorDatabaseException.OTHERS,
                f"Error in Opensearch request: unreadable response {response!r}",
                response,
            )
        error = response.get("error")
        if error is None:
            return
        reason = error.get("reason") if isinstance(error, dict) else None
        status = response.get("status")
        detail = reason or error
        raise self._create_vector_database_exception(
            f"Error in Opensearch request{f' (status {status})' if status else ''}: "
            f"{detail}"
        )

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=5,
        retry_on_exception=_is_timeout,
    )
    @_handle_opensearch_exception
    def _count(self, opensearch_client, index, body=None, options=None):
        result = opensearch_client.count(
            index=index, body=body, params=OpensearchRequestOption.get_options(options)
        )
        return result["count"]

    def _refresh_opensearch_connection(self, failed_client: OpenSearch = None):
        """Replace the OpenSearch client after a failed connection or authentication.

        Thread-safe: concurrent requests that fail on the same client close it once, and none closes the client that replaced it.

        Parameters:
            failed_client: The client the failed request used, or `None` to replace whichever client is current.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the wrapper left the cache, on logout or after a failed client.
        """
        instance = OpenSearchClientSingleton._get_instance()
        if self._evicted or instance is None:
            raise _closed_client_exception(self._feature_store_id)
        if self.is_cluster_client:
            instance._close_cluster_client(failed_client)
        else:
            instance._close_client(self._detach_client(failed_client))
        self._get_opensearch_client()

    def _detach_client(self, failed_client: OpenSearch = None) -> OpenSearch | None:
        """Remove the client from a non-cluster wrapper, so that the caller closes it and the next request creates a new one.

        Parameters:
            failed_client: Detach the client only if it is still this one, or `None` to detach whichever is current.

        Returns:
            The detached client, or `None` if there was none to detach.
        """
        with self._client_lock:
            current = self._opensearch_client
            if failed_client is not None and current is not failed_client:
                return None
            instance = OpenSearchClientSingleton._get_instance()
            if failed_client is not None and instance is not None:
                # The connector can have another host or password by now.
                # Before another thread can create the next client from what was cached.
                with instance._cache_lock:
                    instance._federated_connector_cache.pop(
                        f"fs_{self._feature_store_id}", None
                    )
            self._opensearch_client = None
            return current

    def _close(self):
        """Close the OpenSearch client of a federated connector and drop this wrapper from the cache.

        The shared cluster client stays open; `OpenSearchClientSingleton._close_all` closes it.
        """
        OpenSearchClientSingleton._invalidate_cache(
            self._feature_store_id, close_opensearch_client=not self.is_cluster_client
        )

    def _create_vector_database_exception(self, message):
        """Create appropriate VectorDatabaseException based on error message."""
        # Only an upper-bound violation means "k too large". Older OpenSearch
        # reported "[knn] requires k <= N"; newer versions (2.x) report
        # "[knn] requires k to be in the range (0, N]". The upper bound N is the
        # inclusive max in both forms. Other "[knn] requires k ..." messages
        # (e.g. "requires k > 0") are not too-large errors and fall through to
        # OTHERS.
        if (
            "[knn] requires k <=" in message
            or "[knn] requires k to be in the range" in message
        ):
            match = re.search(r"\[knn\] requires k <= (\d+)", message) or re.search(
                r"\[knn\] requires k to be in the range \(\d+, (\d+)\]", message
            )
            if match:
                k = match.group(1)
                reason = VectorDatabaseException.REQUESTED_K_TOO_LARGE
                message = (
                    f"Illegal argument in vector database request: "
                    f"Requested k is too large, it needs to be less than {k}."
                )
                info = {VectorDatabaseException.REQUESTED_K_TOO_LARGE_INFO_K: int(k)}
            else:
                reason = VectorDatabaseException.REQUESTED_K_TOO_LARGE
                message = "Illegal argument in vector database request: Requested k is too large."
                info = {}
        elif "Result window is too large" in message:
            pattern = r"or equal to: \[(\d+)\]"
            match = re.search(pattern, message)
            if match:
                n = match.group(1)
                reason = VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE
                message = (
                    f"Illegal argument in vector database request: "
                    f"Requested n is too large, it needs to be less than {n}."
                )
                info = {
                    VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE_INFO_N: int(
                        n
                    )
                }
            else:
                reason = VectorDatabaseException.REQUESTED_NUM_RESULT_TOO_LARGE
                message = (
                    "Illegal argument in vector database request: "
                    "Requested n is too large."
                )
                info = {}
        else:
            reason = VectorDatabaseException.OTHERS
            message = message
            info = {}
        return VectorDatabaseException(reason, message, info)

    def _get_opensearch_client(self):
        """Get the underlying OpenSearch client, creating it after a refresh.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the wrapper left the cache, on logout or after a failed client, before it got a client.
        """
        instance = OpenSearchClientSingleton._get_instance()
        if self.is_cluster_client:
            if self._evicted or instance is None:
                raise _closed_client_exception(self._feature_store_id)
            return instance._get_or_create_cluster_client()
        opensearch_client = self._opensearch_client
        if opensearch_client is not None:
            return opensearch_client
        with self._client_lock:
            if self._opensearch_client is None:
                if self._evicted or instance is None:
                    raise _closed_client_exception(self._feature_store_id)
                _, self._opensearch_client = instance._get_or_create_opensearch_client(
                    self._feature_store_id
                )
            return self._opensearch_client

    @property
    def feature_store_id(self):
        return self._feature_store_id

    @property
    def is_cluster_client(self):
        return self._is_cluster_client


@also_available_as(
    "hopsworks.core.opensearch.OpenSearchClientSingleton",
    "hsfs.core.opensearch.OpenSearchClientSingleton",
)
class OpenSearchClientSingleton:
    """Thread-safe singleton for OpenSearch client reuse.

    Caches:
      - ProjectOpenSearchClient wrappers keyed by feature_store_id (or "default" if no feature store id is provided)
      - Federated connector configs per feature store
      - A single default/cluster OpenSearch client

    Client selection:
      - If a feature store has a federated OpenSearch connector, a dedicated OpenSearch
        client is created with its config and cached under that feature_store_id.
      - If no connector exists (or feature_store_id is None), the shared cluster
        OpenSearch client is used
    """

    _instance = None
    _default_opensearch_client = None
    # Set under _cache_lock when logout starts; the instance then creates no wrapper or cluster client.
    _closing = False
    _wrapper_cache = {}  # Cache ProjectOpenSearchClient wrappers by feature_store_id
    _cache_lock = threading.RLock()  # Reentrant lock for thread-safe cache access
    _federated_connector_cache = {}  # Cache federated connector check results
    _opensearch_api = None

    TIMEOUT_ERROR_MSG = ProjectOpenSearchClient.TIMEOUT_ERROR_MSG
    FEDERATED_CONNECTOR_NAME = "opensearch_connector"
    DEFAULT_CLUSTER_CACHE_KEY = "default"

    def __new__(cls, feature_store_id: int = None):
        # A logout in another thread can take cls._instance away at any time.
        instance = cls._instance
        if instance is None:
            with cls._cache_lock:
                instance = cls._instance
                if instance is None:
                    instance = super().__new__(cls)
                    instance._cache_lock = threading.RLock()
                    instance._default_opensearch_client = None
                    instance._federated_connector_cache = {}
                    # Not shared, or a lookup that a logout overtakes gets the client of the next login.
                    instance._wrapper_cache = {}
                    instance._opensearch_api = OpenSearchApi()
                    # Last: other threads use it from here on without the lock.
                    cls._instance = instance

        # Return a ProjectOpenSearchClient wrapper for the requested feature_store_id
        return instance._get_client_wrapper(feature_store_id)

    def _get_client_wrapper(self, feature_store_id: int = None):
        """Get or create a ProjectOpenSearchClient wrapper for the given feature_store_id."""
        cache_key = (
            f"fs_{feature_store_id}"
            if feature_store_id is not None
            else self.DEFAULT_CLUSTER_CACHE_KEY
        )
        wrapper = self._wrapper_cache.get(cache_key)
        if wrapper is not None:
            return wrapper
        with self._cache_lock:
            if self._closing:
                raise _closed_client_exception(feature_store_id)
            if cache_key not in self._wrapper_cache:
                is_cluster_client, opensearch_client = (
                    self._get_or_create_opensearch_client(feature_store_id)
                )
                wrapper = ProjectOpenSearchClient(
                    opensearch_client,
                    feature_store_id,
                    is_cluster_client=is_cluster_client,
                )
                self._wrapper_cache[cache_key] = wrapper
        return self._wrapper_cache[cache_key]

    def _get_federated_opensearch_config(self, feature_store_id: int) -> dict | None:
        """Try to fetch the federated_opensearch storage connector and return its config.

        Returns None if connector doesn't exist or isn't an OpenSearch connector.
        """
        cache_key = f"fs_{feature_store_id}" if feature_store_id else None

        if cache_key and cache_key in self._federated_connector_cache:
            return self._federated_connector_cache[cache_key]

        # Import here to avoid circular imports
        from hsfs.core import storage_connector_api

        connector_api = storage_connector_api.StorageConnectorApi()
        connector = connector_api._get(feature_store_id, self.FEDERATED_CONNECTOR_NAME)

        if connector is None:
            # Connector doesn't exist, do not cache anything
            return self._opensearch_api.get_default_py_config()

        # Check if it's an OpenSearch connector
        from hsfs.storage_connector import OpenSearchConnector

        if not isinstance(connector, OpenSearchConnector):
            logging.debug(
                f"Storage connector '{self.FEDERATED_CONNECTOR_NAME}' exists but is not an OpenSearch connector. "
                f"Using default OpenSearch configuration."
            )
            return None

        config = connector.connector_options()
        # Validated before caching, so that the next lookup after a failure reads a corrected connector.
        if config.get(OPENSEARCH_CONFIG.POOL_MAXSIZE) is not None:
            config[OPENSEARCH_CONFIG.POOL_MAXSIZE] = _pool_maxsize(
                config[OPENSEARCH_CONFIG.POOL_MAXSIZE]
            )

        # Cache the config
        if cache_key:
            self._federated_connector_cache[cache_key] = config

        logging.debug(
            f"Using federated OpenSearch connector '{self.FEDERATED_CONNECTOR_NAME}' "
            f"with host: {connector.host}"
        )
        return config

    def _get_or_create_opensearch_client(self, feature_store_id: int = None):
        """Get cached client or create new one.

        If no federated connector config is found for a given feature store or no feature store id is provided,
        the client for that feature store reuses the default cluster client.
        """
        # query log is at INFO level
        # 2023-11-24 15:10:49,470 INFO: POST https://localhost:9200/index/_search [status:200 request:0.041s]
        logging.getLogger("opensearchpy").setLevel(logging.WARNING)
        logging.getLogger("opensearch").setLevel(logging.WARNING)

        if feature_store_id is None:
            return True, self._get_or_create_cluster_client()

        # Try to get federated connector config first
        opensearch_config = self._get_federated_opensearch_config(feature_store_id)

        if opensearch_config is None:
            return True, self._get_or_create_cluster_client()

        # A copy, so that the cached connector options keep no default pool size or token.
        opensearch_config = _with_pool_maxsize(opensearch_config)
        opensearch_config[OPENSEARCH_CONFIG.HEADERS] = {
            "Authorization": self._opensearch_api._get_authorization_token(
                feature_store_id
            )
        }

        # Dedicated client for this feature store
        return False, OpenSearch(**opensearch_config)

    def _get_or_create_cluster_client(self):
        """Get or create a cluster client.

        Thread-safe: concurrent first calls create one client.
        """
        client = self._default_opensearch_client
        if client is not None:
            return client
        with self._cache_lock:
            if self._closing:
                raise _closed_client_exception(None)
            if self._default_opensearch_client is None:
                self._default_opensearch_client = OpenSearch(
                    **OpenSearchApi().get_default_py_config()
                )
            return self._default_opensearch_client

    def _close_cluster_client(self, failed_client: OpenSearch = None):
        """Close the cluster client, so that the next request creates a new one.

        Parameters:
            failed_client: Close the cluster client only if it is still this one, or `None` to close whichever is current.
        """
        with self._cache_lock:
            client = self._default_opensearch_client
            if client is None or (
                failed_client is not None and client is not failed_client
            ):
                return
            self._default_opensearch_client = None
        with contextlib.suppress(Exception):
            client.close()

    def _close_client(self, client: OpenSearch | None):
        """Close a non-cluster wrapper's client, which is the cluster client when `opensearch_connector` is not an OpenSearch connector."""
        if client is None:
            return
        if client is self._default_opensearch_client:
            self._close_cluster_client(client)
            return
        with contextlib.suppress(Exception):
            client.close()

    @classmethod
    def _close_all(cls):
        """Close all cached OpenSearch clients. Thread-safe."""
        instance = cls._instance
        if instance is None:
            return
        # From here on the instance creates no wrapper or cluster client, so the snapshot holds every one there will be.
        with instance._cache_lock:
            instance._closing = True
            wrappers = list(instance._wrapper_cache.values())
        # Closed outside _cache_lock, since invalidating a wrapper takes its _client_lock, which comes first.
        for wrapper in wrappers:
            with wrapper._client_lock:
                wrapper._evicted = True
            with contextlib.suppress(Exception):
                wrapper._close()
        with instance._cache_lock:
            instance._wrapper_cache.clear()
            instance._federated_connector_cache.clear()
        instance._close_cluster_client()
        cls._instance = None

    @classmethod
    def _get_instance(cls) -> OpenSearchClientSingleton:
        """Get the singleton instance.

        Returns:
            The singleton instance of OpenSearchClientSingleton.
        """
        return cls._instance

    @classmethod
    def _invalidate_cache(
        cls,
        feature_store_id: int = None,
        close_opensearch_client: bool = False,
        wrapper: ProjectOpenSearchClient = None,
        failed_client: OpenSearch = None,
    ):
        """Invalidate cached ProjectOpenSearchClient and connector config.

        Thread-safe: a request still holding the dropped wrapper gets no new client from it, rather than one that nothing closes.

        Parameters:
            feature_store_id: The feature store ID to invalidate cache for.
            close_opensearch_client: Whether to close the cached OpenSearch client when invalidating.
            wrapper: Invalidate only if this wrapper is still cached and still holds `failed_client`, so that a late failure on a replaced client leaves the replacement alone.
            failed_client: The client the failed request used; read only with `wrapper`.
        """
        instance = cls._instance
        if instance is None or feature_store_id is None:
            return

        fs_cache_key = f"fs_{feature_store_id}"
        check_failed_client = wrapper is not None
        if not check_failed_client:
            with instance._cache_lock:
                wrapper = instance._wrapper_cache.get(fs_cache_key)
                if wrapper is None:
                    instance._federated_connector_cache.pop(fs_cache_key, None)
                    return
        closed_client = None
        with wrapper._client_lock, instance._cache_lock:
            if instance._wrapper_cache.get(fs_cache_key) is not wrapper:
                return
            if check_failed_client and wrapper._opensearch_client is not failed_client:
                return
            del instance._wrapper_cache[fs_cache_key]
            instance._federated_connector_cache.pop(fs_cache_key, None)
            wrapper._evicted = True
            if close_opensearch_client and not wrapper.is_cluster_client:
                closed_client = wrapper._detach_client()
        logging.debug(
            f"Invalidated OpenSearch cache for feature store {feature_store_id}"
        )
        if close_opensearch_client:
            if wrapper.is_cluster_client:
                instance._close_cluster_client()
            else:
                instance._close_client(closed_client)
