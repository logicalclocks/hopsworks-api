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

from __future__ import annotations

import contextlib
import http.client
import logging
import math
import threading
import time
from typing import TYPE_CHECKING, Any
from warnings import warn

import requests
import requests.adapters
import urllib3
from furl import furl
from hopsworks_apigen import also_available_as
from hopsworks_common import client
from hopsworks_common.client.exceptions import (
    FeatureStoreException,
    HopsworksSSLClientError,
)
from hopsworks_common.core import native, variable_api


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator


_logger = logging.getLogger(__name__)

_online_store_rest_client = None
# Initialization includes a network ping. Logout must wait for the client that owns it.
_client_lock = threading.Lock()


class _OnlineStoreTimeout(requests.exceptions.ReadTimeout, TimeoutError):
    """The online store did not answer within the call's deadline.

    It is the `requests` timeout the client raised before it sent through urllib3, and the builtin `TimeoutError` the `timeout` argument documents, so a caller that catches either keeps catching it.
    """


class _OnlineStoreConnectTimeout(requests.exceptions.ConnectTimeout, TimeoutError):
    """The connection to the online store could not be made within the call's deadline.

    Like `requests.exceptions.ConnectTimeout` it is also a `requests.exceptions.ConnectionError`, and it is a builtin `TimeoutError` too.
    """


def _as_requests_error(
    error: urllib3.exceptions.HTTPError, deadline: float
) -> Exception:
    """The exception `requests` raises for a urllib3 failure, so callers see the types they always have."""
    # A refused connection and a failed name lookup subclass urllib3's connect timeout, so they are told apart first.
    if isinstance(error, urllib3.exceptions.NewConnectionError):
        return requests.exceptions.ConnectionError(error)
    if isinstance(error, urllib3.exceptions.ConnectTimeoutError):
        return _OnlineStoreConnectTimeout(
            f"Could not connect to the online store within {deadline} seconds."
        )
    if isinstance(error, urllib3.exceptions.TimeoutError):
        return _OnlineStoreTimeout(
            f"The online store did not answer within {deadline} seconds."
        )
    if isinstance(error, urllib3.exceptions.SSLError):
        return requests.exceptions.SSLError(error)
    if isinstance(error, urllib3.exceptions.ProxyError):
        return requests.exceptions.ProxyError(error)
    return requests.exceptions.ConnectionError(error)


_UNREACHABLE_SERVER_MESSAGE = (
    "Could not connect to the online feature store REST server; it may be down. "
    "Retry later, or read feature vectors through the SQL client: init_serving(init_sql_client=True) and force_sql_client=True."
)


@contextlib.contextmanager
def _reporting_an_unreachable_server() -> Iterator[None]:
    """Raise a refused connection or a failed name lookup as a `requests.exceptions.ConnectionError` that says the server may be down and what to do instead.

    Timeouts, TLS and proxy failures keep their own error: a timeout names the deadline, which may be the caller's, and a TLS or proxy failure is a configuration problem.
    """
    try:
        yield
    except (
        requests.exceptions.ConnectTimeout,
        requests.exceptions.SSLError,
        requests.exceptions.ProxyError,
    ):
        raise
    except requests.exceptions.ConnectionError as e:
        raise requests.exceptions.ConnectionError(_UNREACHABLE_SERVER_MESSAGE) from e


@also_available_as(
    "hsfs.client.online_store_rest_client._init_or_reset_online_store_rest_client"
)
def _init_or_reset_online_store_rest_client(
    transport: requests.adapters.HTTPAdapter
    | requests.adapters.BaseAdapter
    | None = None,
    optional_config: dict[str, Any] | None = None,
    reset_client: bool = False,
):
    global _online_store_rest_client
    with _client_lock:
        if _online_store_rest_client is None:
            _online_store_rest_client = OnlineStoreRestClientSingleton(
                transport=transport, optional_config=optional_config
            )
        elif reset_client:
            _online_store_rest_client._reset_client(
                transport=transport, optional_config=optional_config
            )
        elif _logger.isEnabledFor(logging.WARNING):
            _logger.warning(
                "Online Store Rest Client is already initialised. To reset connection or/and override configuration, "
                "use reset_online_store_rest_client flag.",
                stacklevel=2,
            )


def _stop() -> None:
    global _online_store_rest_client
    with _client_lock:
        client = _online_store_rest_client
        _online_store_rest_client = None
        if client is not None:
            client._close()


@also_available_as("hsfs.client.online_store_rest_client._get_instance")
def _get_instance() -> OnlineStoreRestClientSingleton:
    global _online_store_rest_client
    with _client_lock:
        if _online_store_rest_client is None:
            if _logger.isEnabledFor(logging.WARNING):
                _logger.warning(
                    "Online Store Rest Client is not initialised. Initialising with default configuration."
                )
            _online_store_rest_client = OnlineStoreRestClientSingleton()
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Accessing global Online Store Rest Client instance.")
        return _online_store_rest_client


@also_available_as(
    "hsfs.client.online_store_rest_client.OnlineStoreRestClientSingleton"
)
class OnlineStoreRestClientSingleton:
    HOST = "host"
    PORT = "port"
    VERIFY_CERTS = "verify_certs"
    USE_SSL = "use_ssl"
    CA_CERTS = "ca_certs"
    HTTP_AUTHORIZATION = "http_authorization"
    TIMEOUT = "timeout"
    SERVER_API_VERSION = "server_api_version"
    API_KEY = "api_key"
    MAX_CONNECTIONS = "max_connections"
    _DEFAULT_ONLINE_STORE_REST_CLIENT_PORT = 4406
    _DEFAULT_ONLINE_STORE_REST_CLIENT_MAX_CONNECTIONS = 16
    # Read size for pulling a response body under the call's deadline.
    _READ_CHUNK_BYTES = 65536
    _DEFAULT_ONLINE_STORE_REST_CLIENT_TIMEOUT_SECOND = 2
    _DEFAULT_ONLINE_STORE_REST_CLIENT_VERIFY_CERTS = True
    _DEFAULT_ONLINE_STORE_REST_CLIENT_USE_SSL = True
    _DEFAULT_ONLINE_STORE_REST_CLIENT_SERVER_API_VERSION = "0.1.0"
    _DEFAULT_ONLINE_STORE_REST_CLIENT_HTTP_AUTHORIZATION = "X-API-KEY"

    def __init__(
        self,
        transport: requests.adapters.HTTPAdapter
        | requests.adapters.BaseAdapter
        | None = None,
        optional_config: dict[str, Any] | None = None,
    ):
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Initialising Online Store Rest Client {'with optional configuration' if optional_config else ''}."
            )
        if optional_config and _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Optional Config: {optional_config!r}")
        self._check_hopsworks_connection()
        self.variable_api = variable_api.VariableApi()
        self._auth: client.auth.OnlineStoreKeyAuth
        self._pool: urllib3.PoolManager | None = None
        self._native = None
        self._current_config: dict[str, Any]
        self._base_url: furl
        self._endpoint_urls: dict[tuple[str, ...], str] = {}
        self._timeout_seconds: float = (
            self._DEFAULT_ONLINE_STORE_REST_CLIENT_TIMEOUT_SECOND
        )
        self._setup_rest_client(
            transport=transport,
            optional_config=optional_config,
            use_current_config=False,
        )
        self._is_connected()

    def _close_native_client(self) -> None:
        client = self._native
        self._native = None
        if client:
            client.close()

    def _close(self) -> None:
        self._native_configuration = None
        self._close_native_client()
        if self._pool is not None:
            self._pool.clear()
            self._pool = None

    def _reset_client(
        self,
        transport: requests.adapters.HTTPAdapter
        | requests.adapters.BaseAdapter
        | None = None,
        optional_config: dict[str, Any] | None = None,
    ):
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Resetting Online Store Rest Client {'with optional configuration' if optional_config else ''}."
            )
        if optional_config and _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Optional Config: {optional_config}")
        self._check_hopsworks_connection()
        self._setup_rest_client(
            transport=transport,
            optional_config=optional_config,
            use_current_config=not optional_config,
        )

    def _setup_rest_client(
        self,
        transport: requests.adapters.HTTPAdapter
        | requests.adapters.BaseAdapter
        | None = None,
        optional_config: dict[str, Any] | None = None,
        use_current_config: bool = True,
    ):
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Setting up Online Store Rest Client.")
        if optional_config and not isinstance(optional_config, dict):
            raise ValueError(
                "optional_config must be a dictionary. See documentation for allowed keys and values."
            )
        # None while the configuration changes and a new token once it is complete, so that a native client built from a configuration half-way is not used (`_native_client`).
        self._native_configuration = None
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Optional Config: %s", optional_config)
        if not use_current_config:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Retrieving default configuration for Online Store REST Client."
                )
            self._current_config = self._get_default_client_config()
        if optional_config:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Updating default configuration with provided optional configuration."
                )
            self._current_config.update(optional_config)

        self._set_auth(optional_config)
        max_connections = int(self._current_config[self.MAX_CONNECTIONS])
        if max_connections < 1:
            raise FeatureStoreException(
                f"{self.MAX_CONNECTIONS} must be at least 1, got {max_connections}."
            )
        # The pool is sized to the number of reads allowed in flight below, so it is never the thing that overflows.
        self._max_connections = max_connections
        self._connection_slots = threading.BoundedSemaphore(max_connections)
        if transport is not None:
            # Requests mounts a transport adapter on a session; requests are sent through a urllib3 pool, which has nowhere to put one.
            # Refusing is better than accepting it and sending elsewhere.
            raise FeatureStoreException(
                "A Requests transport adapter cannot be applied: online store "
                "requests are sent through urllib3. Configure the pool with the "
                f"`{self.MAX_CONNECTIONS}`, `{self.VERIFY_CERTS}` and "
                f"`{self.CA_CERTS}` options instead."
            )

        if not self._current_config[self.VERIFY_CERTS] and _logger.isEnabledFor(
            logging.WARNING
        ):
            _logger.warning(
                "Disabling SSL certificate verification. This is not recommended for production environments."
            )

        # Set base_url
        scheme = "https" if self._current_config[self.USE_SSL] else "http"
        self._base_url = furl(
            f"{scheme}://{self._current_config[self.HOST]}:{self._current_config[self.PORT]}/{self._current_config[self.SERVER_API_VERSION]}"
        )
        # Every request used to copy the furl, extend its path and render it again.
        # The endpoints are fixed once host, port, scheme and API version are, so they are rendered here and rebuilt whenever this runs again.
        self._endpoint_urls = {}
        # Seconds, resolved once.
        # The wire value has historically been read as milliseconds when it is 500 or more, and that reading is kept for configurations that rely on it rather than changed under them.
        self._timeout_seconds = self._as_seconds(self._current_config[self.TIMEOUT])
        self._setup_pool()
        # The auth object rewrites a request's headers; urllib3 is handed the result instead, worked out once rather than per call.
        self._auth_header_cache = self._auth_headers()
        self._close_native_client()
        self._native_configuration = object()

        assert self._pool is not None, "Online Store REST Client failed to initialise."
        assert self._auth is not None, (
            "Online Store REST Client Authentication failed to initialise. Check API Key."
        )
        assert self._base_url is not None, (
            "Online Store REST Client Base URL failed to initialise. Check host and port parameters."
        )
        assert self._current_config is not None, (
            "Online Store REST Client Configuration failed to initialise."
        )

    def _get_default_client_config(self) -> dict[str, Any]:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Retrieving default configuration for Online Store REST Client."
            )
        default_config = self._get_default_static_parameters_config()
        default_config.update(self._get_default_dynamic_parameters_config())
        return default_config

    def _get_default_static_parameters_config(self) -> dict[str, Any]:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Retrieving default static configuration for Online Store REST Client."
            )
        return {
            self.TIMEOUT: self._DEFAULT_ONLINE_STORE_REST_CLIENT_TIMEOUT_SECOND,
            self.MAX_CONNECTIONS: self._DEFAULT_ONLINE_STORE_REST_CLIENT_MAX_CONNECTIONS,
            self.VERIFY_CERTS: self._DEFAULT_ONLINE_STORE_REST_CLIENT_VERIFY_CERTS,
            self.USE_SSL: self._DEFAULT_ONLINE_STORE_REST_CLIENT_USE_SSL,
            self.SERVER_API_VERSION: self._DEFAULT_ONLINE_STORE_REST_CLIENT_SERVER_API_VERSION,
            self.HTTP_AUTHORIZATION: self._DEFAULT_ONLINE_STORE_REST_CLIENT_HTTP_AUTHORIZATION,
        }

    def _get_default_dynamic_parameters_config(
        self,
    ) -> dict[str, Any]:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Retrieving default dynamic configuration for Online Store REST Client."
            )
        url = furl(self._get_rondb_rest_server_endpoint())
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Default RonDB Rest Server host and port: {url.host}:{url.port}"
            )
            _logger.debug(
                f"Using CA Certs from Hopsworks Client: {client._get_instance()._get_ca_chain_path()}"
            )
        return {
            self.HOST: url.host,
            self.PORT: url.port,
            self.CA_CERTS: client._get_instance()._get_ca_chain_path(),
        }

    def _get_rondb_rest_server_endpoint(self) -> str:
        """Retrieve RonDB Rest Server endpoint based on whether the client is running internally or externally.

        If the client is running externally, the endpoint is retrieved via the loadbalancer.
        If the client is running internally, the endpoint is retrieved via (consul) service discovery.
        The default port for the RonDB Rest Server is 4406 and always used unless specifying a different port
        in the configuration.

        Returns:
            str: RonDB Rest Server endpoint with default port.
        """
        if client._is_external():
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "External Online Store REST Client : Retrieving RonDB Rest Server endpoint via loadbalancer."
                )
            external_domain = self.variable_api._get_loadbalancer_external_domain(
                "online_store_rest_server"
            )
            default_url = f"https://{external_domain}:{self._DEFAULT_ONLINE_STORE_REST_CLIENT_PORT}"
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"External Online Store REST Client : Default RonDB Rest Server endpoint: {default_url}"
                )
            return default_url
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Internal Online Store REST Client : Retrieving RonDB Rest Server endpoint via service discovery."
            )
        service_discovery_domain = self.variable_api._get_service_discovery_domain()
        if service_discovery_domain == "":
            raise FeatureStoreException(
                "Client could not get Online Store hostname from service_discovery_domain. "
                "The variable is either not set or empty in Hopsworks cluster configuration."
            )
        default_url = f"https://rdrs.service.{service_discovery_domain}:{self._DEFAULT_ONLINE_STORE_REST_CLIENT_PORT}"
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Internal Online Store REST Client : Default RonDB Rest Server endpoint: {default_url}"
            )
        return default_url

    def _setup_pool(self) -> None:
        """Build the connection pool every request goes through, closing the one it replaces.

        urllib3 is the pool Requests is a layer over, and going to it directly costs the calling thread roughly half the CPU per request for the small responses a feature vector read returns.

        Proxies are honoured.
        Requests reads `HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` from the environment, so the same rules are applied here rather than dropped: going straight to the host on a deployment whose operator configured a proxy would be a silent change of behaviour.
        """
        previous = getattr(self, "_pool", None)
        verify = self._current_config[self.VERIFY_CERTS]
        options = {
            "maxsize": self._max_connections,
            "cert_reqs": "CERT_REQUIRED" if verify else "CERT_NONE",
            "ca_certs": self._current_config[self.CA_CERTS] if verify else None,
            # The pool is sized to the reads allowed in flight, so it never has to make a connection it will throw away.
            "block": False,
        }
        proxy = self._environment_proxy()
        self._proxied = bool(proxy)
        if proxy:
            # The URL itself is not logged: a proxy URL commonly carries user:password@host, and this would be the one place that puts it in a log file.
            _logger.debug("Sending online store requests through a proxy")
            self._pool = urllib3.ProxyManager(
                proxy, proxy_headers=self._proxy_auth_headers(proxy), **options
            )
        else:
            self._pool = urllib3.PoolManager(num_pools=2, **options)
        # Close idle connections even when an exception traceback still references its host pool.
        self._pool.pools.dispose_func = lambda pool: pool.close()
        if previous is not None:
            # Closes the idle keep-alive sockets now rather than when the pool is collected.
            # A read still using one of them finishes on it.
            previous.clear()

    def _native_client(self) -> Any | None:
        """The hopsworks-native client for this configuration, or `None` to send requests through urllib3.

        `None` when hopsworks-native is not installed or is turned off, when requests go through a proxy, which the native client does not support, when certificates are verified against the platform's trust store rather than a configured CA file, as the native client would trust its own bundled roots instead, and when the native client cannot take the CA file.
        """
        hopsworks_native = native._module("read")
        if hopsworks_native is None or self._proxied:
            return None
        # Plain HTTP verifies nothing, so a CA file left in the configuration is never read.
        verify = bool(self._current_config[self.USE_SSL]) and bool(
            self._current_config[self.VERIFY_CERTS]
        )
        ca_certs = self._current_config.get(self.CA_CERTS) if verify else None
        if verify and not ca_certs:
            return None
        if self._native is not None:
            return self._native or None
        # All of one configuration, read before the CA file, which a reset may replace meanwhile.
        configuration = self._native_configuration
        if configuration is None:
            # A reset is under way: urllib3 sends this request.
            return None
        arguments = (
            self._base_url.url,
            list(self._auth_header_cache.items()),
            verify,
        )
        timeout, max_connections = self._timeout_seconds, self._max_connections
        ca_pem = None
        if ca_certs:
            with open(ca_certs, "rb") as f:
                ca_pem = f.read()
        try:
            with native._bug_report("read"):
                client = hopsworks_native.RestClient(
                    *arguments, ca_pem, timeout, max_connections
                )
        except ValueError as e:
            # A CA file urllib3 reads and the native client does not, such as OpenSSL's TRUSTED CERTIFICATE blocks.
            _logger.debug("Reading through urllib3: %s", e)
            client = False
        with _client_lock:
            if configuration is not self._native_configuration:
                # The configuration changed while the client was built from it, perhaps half-way: urllib3 sends this request.
                return None
            if self._native is None:
                self._native = client
            return self._native or None

    @staticmethod
    def _proxy_auth_headers(proxy: str) -> dict[str, str] | None:
        """The `Proxy-Authorization` header for credentials in a proxy URL, as Requests sends it.

        urllib3 does not read credentials from the proxy URL, so without this an authenticated proxy answers 407.
        The header goes on plain requests and on the CONNECT that opens an HTTPS tunnel.
        """
        username, password = requests.utils.get_auth_from_url(proxy)
        if not username and not password:
            return None
        return urllib3.util.make_headers(proxy_basic_auth=f"{username}:{password}")

    def _environment_proxy(self) -> str | None:
        """The proxy the environment names for the online store host, if any.

        Delegated to Requests because `NO_PROXY` has more rules than reading one variable, and this client already depends on it.
        """
        url = self._base_url.url
        proxies = requests.utils.get_environ_proxies(url)
        return proxies.get(self._base_url.scheme) or proxies.get("all")

    def _auth_headers(self) -> dict[str, str]:
        """The headers the auth object would have added, resolved once.

        The auth object is a Requests callable, and all it does is write headers, so it is given something with headers to write rather than a prepared request it would otherwise need a URL to build.
        """
        if self._auth is None:
            return {}

        class _HeadersOnly:
            headers: dict[str, str] = {}

        carrier = _HeadersOnly()
        carrier.headers = {}
        self._auth(carrier)
        return dict(carrier.headers)

    @staticmethod
    def _as_seconds(timeout: float) -> float:
        """Read a configured timeout as seconds, keeping its historical interpretation.

        A configured value of 500 or more has always been taken as milliseconds.
        Resolved once at configuration time rather than on every request, and not applied to a timeout a caller passes per call, which is seconds.
        """
        return timeout if timeout < 500 else timeout / 1000

    def _endpoint_url(self, path_params: list[str]) -> str:
        """The URL for one endpoint, rendered once per client configuration."""
        key = tuple(path_params)
        url = self._endpoint_urls.get(key)
        if url is None:
            built = self._base_url.copy()
            built.path.segments.extend(path_params)
            url = built.url
            self._endpoint_urls[key] = url
        return url

    def _send_request(
        self,
        method: str,
        path_params: list[str],
        headers: dict[str, Any] | None = None,
        data: str | None = None,
        timeout: float | None = None,
    ) -> requests.Response:
        with self._admission(timeout) as (remaining, deadline, whole_call):
            url = self._endpoint_url(path_params)
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(f"Sending {method} request to {url}.")
                _logger.debug(f"Provided Data: {data}")
                _logger.debug(f"Provided Headers: {headers}")
            return self._send_through_pool(
                method, url, headers, data, remaining, deadline, whole_call
            )

    @contextlib.contextmanager
    def _admission(
        self, timeout: float | None, started: float | None = None
    ) -> Iterator[tuple[Callable[[], float], float, bool]]:
        """Hold one of the `max_connections` connection slots for a call, the urllib3 one or hopsworks-native's.

        Yields a function giving the seconds left of the call's deadline, the deadline, and whether the deadline bounds the whole call.
        A caller's timeout bounds the whole call; the configured default keeps the meaning it had under Requests, a bound on each connection attempt and each socket read, so a large batch whose reads each arrive in time still succeeds however long it takes in total.

        Raises:
            _OnlineStoreTimeout: No slot became free within the deadline.
        """
        # The clock starts before anything the call does, because all of it is time the caller is waiting: admission, preparing the request, the round trip, and reading the body off the socket.
        # A caller that prepared the request before asking for a slot passes the time it started.
        if started is None:
            started = time.monotonic()
        deadline = self._resolve_timeout(timeout)
        whole_call = timeout is not None

        def remaining() -> float:
            if not whole_call:
                return deadline
            return deadline - (time.monotonic() - started)

        # Read once and released by name.
        # A reset replaces the whole set of slots, and a call that acquired from the old one must give it back to the old one: releasing whatever the attribute names by then hands a slot to a pool this call never took one from, which raises on a bounded semaphore and leaves the waiters on the old one short.
        slots = self._connection_slots
        if not slots.acquire(timeout=max(remaining(), 0.0)):
            raise _OnlineStoreTimeout(
                f"Timed out after {deadline} seconds waiting for one of "
                f"{self._max_connections} online store connections. Raise "
                "`max_connections` in the online store REST client "
                "configuration, or lower the number of concurrent reads."
            )
        try:
            yield remaining, deadline, whole_call
        finally:
            slots.release()

    def _send_through_pool(
        self, method, url, headers, data, remaining, deadline, whole_call=True
    ):
        """Send through the pool, and answer with what callers already read.

        Callers read `.status_code`, `.json()`, `.content`, `.text` and `.url`, so the result is a `requests.Response`; building one costs a few microseconds and keeps every caller unchanged.
        """
        self._raise_if_spent(remaining(), deadline)
        sent = dict(self._auth_header_cache)
        if headers:
            sent.update(headers)
        body = data.encode() if isinstance(data, str) else data
        pool = self._pool
        if pool is None:
            raise FeatureStoreException("RonDB REST client is closed.")
        try:
            raw = pool.request(
                method,
                url,
                body=body,
                headers=sent,
                timeout=(
                    urllib3.Timeout(total=max(remaining(), 0.001))
                    if whole_call
                    else urllib3.Timeout(connect=deadline, read=deadline)
                ),
                retries=False,
                preload_content=False,
            )
        except urllib3.exceptions.HTTPError as error:
            raise _as_requests_error(error, deadline) from error
        content = self._read_body(raw, remaining, deadline)
        response = requests.Response()
        response.status_code = raw.status
        # RestAPIError formats the reason phrase, and callers read it, so an error would otherwise report no reason where the server gave one.
        response.reason = getattr(raw, "reason", None)
        response.headers.update(raw.headers)
        response.url = url
        response.encoding = "utf-8"
        response._content = content
        response._content_consumed = True
        return response

    def _native_response(
        self,
        path_params: list[str],
        status: int,
        content: bytes,
        headers: list[tuple[str, str]] = (),
        reason: str | None = None,
    ) -> requests.Response:
        """The `requests.Response` `_send_request` returns for a response hopsworks-native got, so that callers raise the same error for it.

        `reason` is the phrase of the server's status line; without it, the standard phrase of `status`.
        """
        response = requests.Response()
        response.status_code = status
        response.reason = (
            reason if reason is not None else http.client.responses.get(status)
        )
        response.headers.update(headers)
        response.url = self._endpoint_url(path_params)
        response.encoding = "utf-8"
        response._content = content
        response._content_consumed = True
        return response

    def _read_body(self, raw, remaining, deadline) -> bytes:
        """Read the body one socket read at a time, each bounded by what is left of the deadline.

        urllib3's timeout bounds each socket read rather than the body, and `read(amt)` keeps reading until it has `amt` bytes, so a server that sends steadily would hold the call past its deadline however small the chunk.
        `read1` returns after at most one read of the socket, which is what lets the deadline be checked between them.
        """
        read_once = self._read_once(raw)
        chunks = []
        try:
            while True:
                left = remaining()
                if left <= 0:
                    raise _OnlineStoreTimeout(
                        f"The online store was still answering after {deadline} seconds."
                    )
                sock = getattr(getattr(raw, "connection", None), "sock", None)
                if sock is not None:
                    sock.settimeout(left)
                chunk = read_once(self._READ_CHUNK_BYTES)
                if not chunk:
                    break
                chunks.append(chunk)
        except urllib3.exceptions.HTTPError as error:
            raw.close()
            raise _as_requests_error(error, deadline) from error
        except TimeoutError as error:
            raw.close()
            if isinstance(error, _OnlineStoreTimeout):
                raise
            # The urllib3 1.x fallback reads the socket directly, so its timeout arrives unwrapped.
            raise _OnlineStoreTimeout(
                f"The online store did not answer within {deadline} seconds."
            ) from error
        except BaseException:
            # A connection left mid-body cannot carry the next request, so it is closed rather than handed back.
            raw.close()
            raise
        finally:
            raw.release_conn()
        return b"".join(chunks)

    @staticmethod
    def _read_once(raw):
        """The reader that returns after at most one socket read."""
        read1 = getattr(raw, "read1", None)
        if read1 is not None:
            return read1
        # urllib3 1.x has no read1; the http.client response underneath does, and no request here asks for a compressed body, so there is nothing to decode.
        fp = getattr(raw, "_fp", None)
        if fp is not None and hasattr(fp, "read1"):
            return fp.read1
        return raw.read

    def _resolve_timeout(self, timeout: float | None) -> float:
        """The deadline for one call, in seconds.

        A caller's timeout is seconds and is taken as given; only the configured default carries the historical millisecond reading.
        Unset means that configured default, which bounds each connection attempt and socket read rather than the whole call.
        It has to be a real length of time: zero, negative and NaN each describe a call that cannot succeed, and passing them through would have produced a timeout whose behaviour depends on which layer looked at it first.
        """
        if timeout is None:
            return self._timeout_seconds
        try:
            seconds = float(timeout)
        except (TypeError, ValueError) as error:
            raise ValueError(f"`timeout` must be a number, got {timeout!r}.") from error
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError(
                f"`timeout` must be a finite number of seconds greater than zero, "
                f"got {timeout!r}."
            )
        return seconds

    @staticmethod
    def _raise_if_spent(remaining: float, deadline: float) -> None:
        if remaining <= 0:
            raise _OnlineStoreTimeout(
                f"The online store call ran out of its {deadline} seconds before "
                "the request was sent."
            )

    def _check_hopsworks_connection(self) -> None:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Checking Hopsworks connection.")
        assert (
            client._get_instance() is not None and client._get_instance()._connected
        ), """Hopsworks Client is not connected. Please connect to Hopsworks cluster
            via hopsworks.login before initialising the Online Store REST Client.
            """
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Hopsworks connection is active.")

    def _set_auth(self, optional_config: dict[str, Any] | None = None) -> None:
        """Set authentication object for the Online Store REST Client.

        RonDB Rest Server uses Hopsworks Api Key to authenticate requests via the X-API-KEY header by default.
        The api key determines the permissions of the user making the request for access to a given Feature Store.
        """
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Setting authentication for Online Store REST Client.")
        if client._is_external():
            assert hasattr(client._get_instance()._auth, "_token"), (
                "External client must use API Key authentication. Contact your system administrator."
            )
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "External Online Store REST Client : Setting authentication using Hopsworks Client API Key."
                )
            self._auth = client.auth.OnlineStoreKeyAuth(
                client._get_instance()._auth._token
            )
        elif isinstance(optional_config, dict) and optional_config.get(
            self.API_KEY, False
        ):
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Setting authentication using provided API Key from optional configuration."
                )
            self._auth = client.auth.OnlineStoreKeyAuth(optional_config[self.API_KEY])
        elif hasattr(self, "_auth") and self._auth is not None:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Authentication for Online Store REST Client is already set. Using existing authentication api key."
                )
        else:
            raise FeatureStoreException(
                "RonDB Rest Server uses Hopsworks Api Key to authenticate request."
                f"Provide a configuration with the {self.API_KEY} key."
            )

    def _is_connected(self):
        """If Online Store Rest Client is initialised, ping RonDB Rest Server to ensure connection is active."""
        if self._pool is None:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Checking Online Store REST Client is connected. Pool is not initialised."
                )
            raise FeatureStoreException("Online Store REST Client is not initialised.")
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Checking Online Store REST Client is connected. Pinging RonDB Rest Server."
            )
        try:
            with _reporting_an_unreachable_server():
                pinged = self._send_request("GET", ["ping"])
        except requests.exceptions.SSLError as e:
            raise HopsworksSSLClientError(
                "The certificate of the online feature store REST server could not be verified. "
                f"Pass config_rest_client={{'{self.CA_CERTS}': '<path to its CA bundle>'}} to init_serving to verify it, "
                f"or config_rest_client={{'{self.VERIFY_CERTS}': False}} to skip the check."
            ) from e
        if not pinged:
            warn("Ping failed, RonDB Rest Server is not reachable.", stacklevel=2)
            return False
        return True

    @property
    def session(self) -> requests.Session:
        """No longer available: requests to the Online Store REST API are sent through urllib3, not a Requests session.

        Raising is deliberate.
        Handing back a session that no request goes through would let headers, proxies, certificates or adapters set on it be ignored without a word.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: Always.
        """
        raise FeatureStoreException(
            "The online store REST client no longer sends requests through a "
            "Requests session. Configure it through `optional_config` "
            f"(`{self.VERIFY_CERTS}`, `{self.CA_CERTS}`, `{self.TIMEOUT}`, "
            f"`{self.MAX_CONNECTIONS}`), and set a proxy with the `HTTPS_PROXY` "
            "and `NO_PROXY` environment variables."
        )

    @property
    def base_url(self) -> furl:
        """Base URL for the Online Store REST API.

        This the url of the RonDB REST Server and should not be confused with the Opensearch Vector DB which also serves as an Online Store for features belonging to Feature Group containing embeddings.
        """
        return self._base_url

    @property
    def current_config(self) -> dict[str, Any]:
        """Current configuration of the Online Store REST Client."""
        return self._current_config

    @property
    def auth(self) -> client.auth.OnlineStoreKeyAuth:
        """Authentication object used to authenticate requests to the Online Store REST API.

        Extends the requests.auth.AuthBase class.
        """
        return self._auth
