#
#   Copyright 2023 Hopsworks AB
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

import base64
import contextlib
import inspect
import json
import logging
import random
import re
import threading
import time
import warnings
from functools import wraps
from typing import TYPE_CHECKING, Any

from hopsworks_common.core.constants import HAS_PYARROW, pyarrow_not_installed_message
from retrying import retry


if not HAS_PYARROW:
    raise ModuleNotFoundError(pyarrow_not_installed_message)

import pyarrow
import pyarrow._flight
import pyarrow.flight
from hopsworks_common import client
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core.constants import HAS_POLARS, polars_not_installed_message
from hsfs import feature_group
from hsfs.core import training_snapshot
from hsfs.core.variable_api import VariableApi
from hsfs.storage_connector import StorageConnector
from pyarrow.flight import FlightServerError


if TYPE_CHECKING:
    from collections.abc import Iterator

    from hsfs.constructor import query
    from hsfs.constructor.fs_query import FsQuery


if HAS_POLARS:
    import polars as pl

_logger = logging.getLogger(__name__)

_arrow_flight_instance = None


def _get_instance() -> ArrowFlightClient:
    global _arrow_flight_instance
    if not _arrow_flight_instance:
        _arrow_flight_instance = ArrowFlightClient()
    return _arrow_flight_instance


def _close() -> None:
    global _arrow_flight_instance
    _arrow_flight_instance = None


def _disable_feature_query_service_client():
    global _arrow_flight_instance
    _logger.debug("Disabling Hopsworks Query Service Client.")
    if _arrow_flight_instance is None:
        _arrow_flight_instance.ArrowFlightClient(disabled_for_session=True)
    else:
        _arrow_flight_instance._disable_for_session(on_purpose=True)


def _should_retry(exception):
    return isinstance(exception, pyarrow._flight.FlightUnavailableError)


def _is_feature_query_service_queue_full_error(exception):
    return isinstance(
        exception, pyarrow._flight.FlightServerError
    ) and "no free slot available for" in str(exception)


def _is_no_commits_found_error(exception):
    return isinstance(
        exception, pyarrow._flight.FlightServerError
    ) and "No commits found" in str(exception)


_ORACLE_ERROR = re.compile(r"ORA-\d{5}")
# The tail of Arrow Flight's refusal of an S3 endpoint; the host it names stays in the server's message and log.
_ENDPOINT_REFUSAL = "resolves to a loopback, link-local or unspecified address"


def _is_no_metadata_found_error(exception):
    return isinstance(exception, pyarrow._flight.FlightServerError) and any(
        msg in str(exception)
        for msg in ["No hudi properties found", "No delta logs found"]
    )


def _is_no_data_found_error(exception):
    # Error message: 'No data found for featuregroup fg_read_uvbhz.fg_polars_online_true_1. Detail: Failed....
    return isinstance(
        exception, pyarrow._flight.FlightServerError
    ) and "No data found" in str(exception)


def _data_source_error(exception) -> str | None:
    """The data source's own refusal as one line: an Oracle error such as a missing grant, or Arrow Flight's refusal of an S3 endpoint.

    A member reading through their own credentials needs the database's reason to tell a missing grant from a wrong password.
    A user whose endpoint is refused needs to know that the endpoint failed, not the store.
    """
    if not isinstance(exception, pyarrow._flight.FlightServerError):
        return None
    if _ENDPOINT_REFUSAL in str(exception):
        return f"The data source's S3 endpoint {_ENDPOINT_REFUSAL}, which Hopsworks does not connect to."
    match = _ORACLE_ERROR.search(str(exception))
    if match is None:
        return None
    return str(exception)[match.start() :].splitlines()[0].split(". Detail:")[0]


def _should_retry_healthcheck(exception):
    return isinstance(
        exception,
        (pyarrow._flight.FlightUnavailableError, pyarrow._flight.FlightTimedOutError),
    )


def _should_retry_certificate_registration(exception):
    return _should_retry_healthcheck(
        exception
    ) or _is_feature_query_service_queue_full_error(exception)


# Avoid unnecessary client init
def _is_data_format_supported(data_format: str, read_options: dict[str, Any] | None):
    if (
        data_format not in ArrowFlightClient.SUPPORTED_FORMATS
        or read_options
        and read_options.get("use_spark", False)
    ):
        return False
    return _get_instance()._should_be_used()


def _is_pinned(query: query.Query) -> bool:
    """Whether the query reads its feature group at a recorded commit, as a reproducible training read does."""
    return (
        getattr(query, "_left_feature_group_end_commit_id", None) is not None
        and not query._left_feature_group_start_time
    )


def _has_pinned_node(query: query.Query) -> bool:
    return _is_pinned(query) or any(_has_pinned_node(j._query) for j in query._joins)


def _is_query_supported_rec(query: query.Query):
    latest_or_pinned = (
        (
            query._left_feature_group_start_time is None
            or query._left_feature_group_start_time == 0
        )
        and query._left_feature_group_end_time is None
    ) or _is_pinned(query)
    hudi_no_time_travel = (
        isinstance(query._left_feature_group, feature_group.FeatureGroup)
        and query._left_feature_group.time_travel_format in ["HUDI", "DELTA", "ICEBERG"]
        and latest_or_pinned
    )
    supported_connector = (
        isinstance(query._left_feature_group, feature_group.ExternalFeatureGroup)
        and query._left_feature_group.data_source.storage_connector.type
        in ArrowFlightClient.SUPPORTED_EXTERNAL_CONNECTORS
    )
    # Without the latest_or_pinned check an as_of here reached the Query Service, which read the latest data.
    delta_data_sources = (
        isinstance(query._left_feature_group, feature_group.FeatureGroup)
        and query._left_feature_group.time_travel_format == "DELTA"
        and latest_or_pinned
        and query._left_feature_group.data_source.storage_connector
        and (
            query._left_feature_group.data_source.storage_connector.type
            == StorageConnector.S3
            or query._left_feature_group.data_source.storage_connector.type
            == StorageConnector.GCS
        )
    )

    supported = hudi_no_time_travel or supported_connector or delta_data_sources
    for j in query._joins:
        supported &= _is_query_supported_rec(j._query)
    return supported


def _is_query_supported(query: query.Query, read_options: dict[str, Any] | None):
    if (
        read_options
        and read_options.get("use_spark", False)
        or not _is_query_supported_rec(query)
    ):
        return False
    instance = _get_instance()
    if not instance._should_be_used():
        return False
    if _has_pinned_node(query) and not instance._reads_snapshots:
        raise FeatureStoreException(
            "This training dataset reads feature groups at recorded snapshots, which the"
            " Hopsworks Query Service of this cluster cannot open. Upgrade Hopsworks, or read"
            " it with the Spark engine."
        )
    return True


class ArrowFlightClient:
    SUPPORTED_FORMATS = ["parquet"]
    SUPPORTED_EXTERNAL_CONNECTORS = [
        StorageConnector.SNOWFLAKE,
        StorageConnector.BIGQUERY,
        StorageConnector.REDSHIFT,
        StorageConnector.SQL,
        StorageConnector.GCS,
        StorageConnector.UNITY_CATALOG,
        StorageConnector.SAP_HANA,
        StorageConnector.MONGODB,
        StorageConnector.ELASTICSEARCH,
        StorageConnector.HOPSWORKS,
        StorageConnector.S3,
        StorageConnector.GLUE,
    ]
    # Oracle rides on StorageConnector.SQL above — it's distinguished on the
    # backend by sqlConnector.databaseType == "ORACLE". Keep that routing in
    # sync if this list is ever refactored to key on databaseType.
    READ_ERROR = "Could not read data using Hopsworks Query Service."
    WRITE_ERROR = 'Could not write data using Hopsworks Query Service. If the issue persists, use write_options={"use_spark": True} instead.'
    DEFAULTING_TO_DIFFERENT_SERVICE_WARNING = (
        "Defaulting to Spark execution for this call."
    )
    CLIENT_WILL_STAY_ACTIVE_WARNING = 'The client will remain active for future calls. If the issue persists write_options={"use_spark": True}.'
    DEFAULT_TIMEOUT_SECONDS = 900
    DEFAULT_HEALTHCHECK_TIMEOUT_SECONDS = 5
    DEFAULT_GRPC_MIN_RECONNECT_BACKOFF_MS = 2000
    # A read after about this many seconds (0.5 to 1.5 times, drawn per connection) opens a new connection, so
    # long-lived clients spread over the Query Service replicas, including those added after they connected.
    # 0 keeps one connection.
    DEFAULT_MAX_CONNECTION_AGE_SECONDS = 60

    def __init__(self, disabled_for_session: bool = False):
        _logger.debug("Initializing Hopsworks Query Service Client.")
        self._timeout: float = ArrowFlightClient.DEFAULT_TIMEOUT_SECONDS
        self._health_check_timeout: float = (
            ArrowFlightClient.DEFAULT_HEALTHCHECK_TIMEOUT_SECONDS
        )

        self._enabled_on_cluster: bool = False
        self._reads_snapshots: bool = False
        self._host_url: str | None = None
        self._connection: pyarrow.flight.FlightClient | None = None
        self._max_connection_age: float = (
            ArrowFlightClient.DEFAULT_MAX_CONNECTION_AGE_SECONDS
        )
        self._connected_at: float | None = None
        self._age_factor: float = 1.0
        self._server_version = None
        self._connection_lock = threading.Lock()
        if disabled_for_session:
            self._disable_for_session(on_purpose=True)
            return
        self._disabled_for_session: bool = False

        self._client = client._get_instance()
        self._variable_api: VariableApi = VariableApi()
        self._service_discovery_domain = (
            self._variable_api._get_service_discovery_domain()
        )

        self._certificates_json: str | None = None

        try:
            self._check_cluster_service_enabled()
            self._host_url = self._retrieve_host_url()

            if self._enabled_on_cluster:
                _logger.debug("Hopsworks Query Service is enabled on the cluster.")
                self._initialize_flight_client()
            else:
                _logger.debug(
                    "Hopsworks Query Service Client is not enabled on the cluster or a cluster variable is misconfigured."
                )
                self._disable_for_session()
                return
        except Exception as e:
            _logger.debug("Failed to connect to Hopsworks Query Service")
            _logger.exception(e)
            self._disable_for_session(str(e))
            return

        try:
            self._health_check()
            actions = [action.type for action in self._connection.list_actions()]
            # a Query Service that can open a feature group at a recorded snapshot lists this action
            self._reads_snapshots = "read-snapshots" in actions
            if "get-version" in actions:
                self._server_version = self._get_server_version()
            else:
                self._server_version = None
            if self._server_version is None:
                self._register_certificates()
        except Exception as e:
            _logger.debug("Failed to connect to Hopsworks Query Service.")
            _logger.exception(e)
            warnings.warn(
                f"Failed to connect to Hopsworks Query Service, got {str(e)}."
                + ArrowFlightClient.DEFAULTING_TO_DIFFERENT_SERVICE_WARNING
                + ArrowFlightClient.CLIENT_WILL_STAY_ACTIVE_WARNING,
                stacklevel=1,
            )
            return

    def _check_cluster_service_enabled(self) -> None:
        try:
            _logger.debug(
                "Connecting to Hopsworks Cluster to check if Hopsworks Query Service is enabled."
            )
            self._enabled_on_cluster = self._variable_api._get_flyingduck_enabled()
        except Exception as e:
            # if feature flag cannot be retrieved, assume it is disabled
            _logger.debug(
                "Unable to fetch Hopsworks Query Service flag, disabling its client."
            )
            _logger.exception(e)
            self._enabled_on_cluster = False

    def _retrieve_host_url(self) -> str | None:
        _logger.debug("Retrieving host URL.")
        if client._is_external():
            external_domain = self._variable_api._get_loadbalancer_external_domain(
                "feature_query"
            )
            host_url = f"grpc+tls://{external_domain}:5005"
        else:
            if self._service_discovery_domain == "":
                raise FeatureStoreException(
                    "Client could not get Hopsworks Query Service hostname from service_discovery_domain. "
                    "The variable is either not set or empty in Hopsworks cluster configuration."
                )
            host_url = (
                f"grpc+tls://flyingduck.service.{self._service_discovery_domain}:5005"
            )
        _logger.debug(f"Connecting to Hopsworks Query Service on host {host_url}")
        return host_url

    def _disable_for_session(
        self, message: str | None = None, on_purpose: bool = False
    ) -> None:
        self._disabled_for_session = True
        if on_purpose:
            warnings.warn(
                "Hopsworks Query Service will be disabled for this session.",
                stacklevel=1,
            )
        if self._enabled_on_cluster:
            warnings.warn(
                "Hospworks Query Service is disabled on cluster. Contact your administrator to enable it.",
                stacklevel=1,
            )
        else:
            warnings.warn(
                f"Client initialisation failed: {message}. Hopsworks Query Service will be disabled for this session."
                "If you believe this is a transient error, you can call `(hopsworks.)hsfs.reset_offline_query_service_client()`"
                " to re-enable it.",
                stacklevel=1,
            )

    def _initialize_flight_client(self):
        (tls_root_certs, cert_chain, private_key) = self._extract_certs()
        self._connection = pyarrow.flight.FlightClient(
            location=self.host_url,
            tls_root_certs=tls_root_certs,
            cert_chain=cert_chain,
            private_key=private_key,
            override_hostname=f"flyingduck.service.{self._service_discovery_domain}",
            generic_options=[
                (
                    # https://arrow.apache.org/docs/cpp/flight.html#excessive-traffic
                    "GRPC_ARG_MIN_RECONNECT_BACKOFF_MS",
                    ArrowFlightClient.DEFAULT_GRPC_MIN_RECONNECT_BACKOFF_MS,
                ),
                # Inside the cluster the service name resolves to every replica: spread the calls over them.
                ("grpc.lb_policy_name", "round_robin"),
            ],
        )
        self._connected_at = time.monotonic()
        # Processes started together would otherwise reconnect together and land on the same replicas.
        self._age_factor = random.uniform(0.5, 1.5)

    def _connection_for_read(self) -> pyarrow.flight.FlightClient:
        """The connection a read uses for all its calls, new once the current one is older than max_connection_age.

        The service picks a replica per connection (a load balancer, or DNS with pick_first), so a client that keeps
        one connection keeps one replica. A read already running keeps the connection it started with.
        """
        if (
            self._max_connection_age
            and self._connected_at is not None
            and self._connection_is_old()
        ):
            with self._connection_lock:
                if self._connection_is_old():
                    _logger.debug("Reconnecting to Hopsworks Query Service.")
                    self._initialize_flight_client()
                    if self._server_version is None:
                        # a server without get-version keeps client certificates per replica
                        self._register_certificates()
        return self._connection

    def _connection_is_old(self) -> bool:
        age = time.monotonic() - self._connected_at
        return age >= self._max_connection_age * self._age_factor

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=5,
        retry_on_exception=_should_retry_healthcheck,
    )
    def _health_check(self):
        _logger.debug("Performing healthcheck of Hopsworks Query Service.")
        action = pyarrow.flight.Action("healthcheck", b"")
        options = pyarrow.flight.FlightCallOptions(timeout=self.health_check_timeout)
        list(self._connection.do_action(action, options=options))
        _logger.debug("Healthcheck succeeded.")

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=3,
        retry_on_exception=_should_retry,
    )
    def _get_server_version(self):
        _logger.debug("Acquiring the server version of Hopsworks Query Service.")
        action = pyarrow.flight.Action("get-version", b"")
        options = pyarrow.flight.FlightCallOptions(timeout=self.health_check_timeout)
        for res in self._connection.do_action(action, options=options):
            version = res.body.to_pybytes()
            _logger.debug(f"The HQS server is of version {version}.")
            return version
        return None

    def _should_be_used(self):
        if not self._enabled_on_cluster:
            _logger.debug(
                "Hopsworks Query Service not used as it is disabled on the cluster."
            )
            return False

        if self._disabled_for_session:
            _logger.debug(
                "Hopsworks Query Service client failed to initialise and is disabled for the session."
            )
            return False

        _logger.debug("Using Hopsworks Query Service.")
        return True

    def _extract_certs(self):
        _logger.debug("Extracting client certificates.")
        with open(self._client._get_ca_chain_path(), "rb") as f:
            tls_root_certs = f.read()
        with open(self._client._get_client_cert_path()) as f:
            cert_chain = f.read()
        with open(self._client._get_client_key_path()) as f:
            private_key = f.read()
        return tls_root_certs, cert_chain, private_key

    def _encode_certs(self, path):
        _logger.debug(f"Encoding certificates from path: {path}")
        with open(path, "rb") as f:
            content = f.read()
            return base64.b64encode(content).decode("utf-8")

    def _certificates(self):
        kstore = self._encode_certs(self._client._get_jks_key_store_path())
        tstore = self._encode_certs(self._client._get_jks_trust_store_path())
        cert_key = self._client._cert_key
        return {"kstore": kstore, "tstore": tstore, "cert_key": cert_key}

    def _make_certificates_json(self):
        if self._certificates_json is None:
            self._certificates_json = json.dumps(self._certificates()).encode("utf-8")
        return self._certificates_json

    def _certificates_headers(self):
        if self._server_version is None:
            return []
        return [(b"x-certificates-json", self._make_certificates_json())]

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=3,
        retry_on_exception=_should_retry_certificate_registration,
    )
    def _register_certificates(self):
        certificates_json = self._make_certificates_json()
        certificates_json_buf = pyarrow.py_buffer(certificates_json)
        action = pyarrow.flight.Action(
            "register-client-certificates", certificates_json_buf
        )
        # Registering certificates queue time occasionally spike.
        options = pyarrow.flight.FlightCallOptions(timeout=self.health_check_timeout)
        _logger.debug("Registering client certificates with Hopsworks Query Service.")
        self._connection.do_action(action, options=options)
        _logger.debug("Client certificates registered.")

    def _handle_afs_exception(user_message="None"):
        def _needs_certificates(instance, error) -> bool:
            return instance._server_version is None and (
                isinstance(error, FlightServerError)
                and "Please register client certificates first." in str(error)
            )

        def _translated(error, func_name):
            """The exception a caller should see, or None to re-raise as is."""
            _logger.debug("Caught exception in %s: %s", func_name, str(error))
            _logger.exception(error)
            if isinstance(error, training_snapshot.MissingSnapshotError):
                return error
            missing = training_snapshot._from_query_service(str(error))
            if missing is not None:
                return missing
            refused = training_snapshot._refused_by_query_service(str(error))
            if refused is not None:
                return refused
            if _is_feature_query_service_queue_full_error(error):
                return FeatureStoreException(
                    "Hopsworks Query Service is busy right now. Please try again later."
                )
            if (
                _is_no_commits_found_error(error)
                or _is_no_metadata_found_error(error)
                or _is_no_data_found_error(error)
            ):
                return FeatureStoreException(str(error).split("Details:")[0])
            refusal = _data_source_error(error)
            if refusal is not None:
                return FeatureStoreException(f"{user_message} {refusal}")
            return FeatureStoreException(user_message)

        def decorator(func):
            if inspect.isgeneratorfunction(func):
                # A plain wrapper returns the generator before its body runs, so
                # everything that fails while the caller iterates, which is the
                # flight info lookup, the do_get and every read_chunk, would
                # escape this handler unmapped. Iterating here is what puts them
                # inside it.
                @wraps(func)
                def afs_stream_error_handler_wrapper(instance, *args, **kw):
                    produced = False
                    try:
                        for item in func(instance, *args, **kw):
                            produced = True
                            yield item
                        return
                    except Exception as e:
                        # Certificates are registered before the first batch, so
                        # a stream that has already produced one is not retried:
                        # starting it again would repeat the rows already read.
                        if produced or not _needs_certificates(instance, e):
                            raise _translated(e, func.__name__) from e
                        instance._register_certificates()
                    # Registered, and nothing has been handed to the caller yet,
                    # so starting again repeats no rows.
                    try:
                        yield from func(instance, *args, **kw)
                    except Exception as e:
                        raise _translated(e, func.__name__) from e

                return afs_stream_error_handler_wrapper

            @wraps(func)
            def afs_error_handler_wrapper(instance, *args, **kw):
                try:
                    return func(instance, *args, **kw)
                except Exception as e:
                    if _needs_certificates(instance, e):
                        instance._register_certificates()
                        return func(instance, *args, **kw)
                    raise _translated(e, func.__name__) from e

            return afs_error_handler_wrapper

        return decorator

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=3,
        retry_on_exception=_should_retry,
    )
    def _get_flight_info(self, descriptor, connection=None):
        # The timeout needs not be as long as timeout for do_get or do_action
        _logger.debug("Getting flight info for descriptor: %s", str(descriptor))
        if connection is None:
            connection = self._connection_for_read()
        options = pyarrow.flight.FlightCallOptions(timeout=self.health_check_timeout)
        return connection.get_flight_info(
            descriptor,
            options=options,
        )

    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=3,
        retry_on_exception=_should_retry,
    )
    def _get_dataset(
        self, descriptor, timeout=None, headers=None, dataframe_type="pandas"
    ):
        if timeout is None:
            timeout = self.timeout
        connection = self._connection_for_read()
        info = self._get_flight_info(descriptor, connection)
        _logger.debug("Retrieved flight info: %s. Fetching dataset.", str(info))

        if headers is None:
            headers = self._certificates_headers()

        options = pyarrow.flight.FlightCallOptions(timeout=timeout, headers=headers)

        reader = connection.do_get(info.endpoints[0].ticket, options)
        _logger.debug("Dataset fetched. Converting to dataframe %s.", dataframe_type)
        if dataframe_type.lower() == "polars":
            if not HAS_POLARS:
                raise ModuleNotFoundError(polars_not_installed_message)
            return pl.from_arrow(reader.read_all())
        from hsfs.engine import _pandas_export

        if _pandas_export._enabled.get():
            return reader.read_pandas(types_mapper=_pandas_export._map_dtype)
        return reader.read_pandas()

    @_handle_afs_exception(user_message=READ_ERROR)
    def _stream_dataset(
        self, descriptor, timeout=None, headers=None
    ) -> Iterator[pyarrow.RecordBatch]:
        """Yield the record batches of a dataset as the server sends them.

        `_get_dataset` materialises the whole result before the caller sees any
        of it, so a read costs the memory of its result and its first row waits
        for its last. This reads the stream a batch at a time instead. Every
        endpoint the flight info names is consumed, since a partitioned result
        is not all on the first one.

        The reader is closed when the caller stops, whether it ran out of
        batches, left early or raised, so a cancelled read does not leave the
        connection consuming a result nobody will take.
        """
        if timeout is None:
            timeout = self.timeout
        connection = self._connection_for_read()
        info = self._get_flight_info(descriptor, connection)
        if headers is None:
            headers = self._certificates_headers()
        options = pyarrow.flight.FlightCallOptions(timeout=timeout, headers=headers)

        for endpoint in info.endpoints:
            reader = connection.do_get(endpoint.ticket, options)
            try:
                while True:
                    try:
                        chunk = reader.read_chunk()
                    except StopIteration:
                        break
                    if chunk.data is not None and chunk.data.num_rows:
                        yield chunk.data
            finally:
                # cancel() is what tells the server to stop producing; close()
                # alone waits for the rest of a result the caller walked away from.
                with contextlib.suppress(Exception):
                    reader.cancel()

    # retry is handled in get_dataset
    @_handle_afs_exception(user_message=READ_ERROR)
    def _read_query(self, query_object: FsQuery, arrow_flight_config, dataframe_type):
        query_encoded = query_object.hqs_payload.encode("ascii")
        descriptor = pyarrow.flight.FlightDescriptor.for_command(query_encoded)
        return self._get_dataset(
            descriptor,
            (
                arrow_flight_config.get("timeout", self.timeout)
                if arrow_flight_config
                else self.timeout
            ),
            headers=(
                [
                    (
                        b"hopsworks-signature",
                        query_object.hqs_payload_signature.encode("ascii"),
                    )
                ]
                if query_object.hqs_payload_signature
                else None
            ),
            dataframe_type=dataframe_type,
        )

    def _stream_query(
        self, query_object: FsQuery, arrow_flight_config
    ) -> Iterator[pyarrow.RecordBatch]:
        """The record batches of a query, as the server produces them."""
        query_encoded = query_object.hqs_payload.encode("ascii")
        descriptor = pyarrow.flight.FlightDescriptor.for_command(query_encoded)
        return self._stream_dataset(
            descriptor,
            (
                arrow_flight_config.get("timeout", self.timeout)
                if arrow_flight_config
                else self.timeout
            ),
            headers=(
                [
                    (
                        b"hopsworks-signature",
                        query_object.hqs_payload_signature.encode("ascii"),
                    )
                ]
                if query_object.hqs_payload_signature
                else None
            ),
        )

    # retry is handled in get_dataset
    @_handle_afs_exception(user_message=READ_ERROR)
    def _read_path(self, path, arrow_flight_config, dataframe_type):
        descriptor = pyarrow.flight.FlightDescriptor.for_path(path)
        return self._get_dataset(
            descriptor,
            timeout=(
                arrow_flight_config.get("timeout", self.timeout)
                if arrow_flight_config
                else self.timeout
            ),
            dataframe_type=dataframe_type,
        )

    @_handle_afs_exception(user_message=WRITE_ERROR)
    @retry(
        wait_exponential_multiplier=1000,
        stop_max_attempt_number=3,
        # this retry only on FlightUnavailableError, which is only raised as long as
        # do_action call did not trigger any write on the server
        # Technically same as _should_retry, used for read operations but to avoid future mistakes
        # it is better to have separate retry_on_exception function with explicit limitations
        retry_on_exception=lambda e: isinstance(
            e, pyarrow._flight.FlightUnavailableError
        ),
    )
    def _create_training_dataset(
        self, feature_view_obj, training_dataset_obj, query_obj, arrow_flight_config
    ):
        training_dataset = {}
        training_dataset["project_name"] = self._client._project_name
        training_dataset["fv_name"] = feature_view_obj.name
        training_dataset["fv_version"] = feature_view_obj.version
        training_dataset["tds_version"] = training_dataset_obj.version
        training_dataset["query"] = json.loads(query_obj.hqs_payload)
        _logger.debug(f"Creating training dataset: {training_dataset}")
        connection = self._connection_for_read()
        try:
            training_dataset_encoded = json.dumps(training_dataset).encode("ascii")
            training_dataset_buf = pyarrow.py_buffer(training_dataset_encoded)
            action = pyarrow.flight.Action(
                "create-training-dataset", training_dataset_buf
            )
            timeout = (
                arrow_flight_config.get("timeout", self.timeout)
                if arrow_flight_config
                else self.timeout
            )
            options = pyarrow.flight.FlightCallOptions(
                timeout=timeout, headers=self._certificates_headers()
            )
            for result in connection.do_action(action, options):
                return result.body.to_pybytes()
        except pyarrow.lib.ArrowIOError as e:
            _logger.debug("Caught ArrowIOError in create_training_dataset: %s", str(e))
            _logger.exception(e)
            # a failed write must not pass for a written training dataset
            missing = training_snapshot._from_query_service(str(e))
            if missing is not None:
                raise missing from e
            raise FeatureStoreException(
                f"Hopsworks Query Service could not write the training dataset: {e}"
            ) from e

    def _is_enabled(self):
        return not (self._disabled_for_session or not self._enabled_on_cluster)

    @property
    def timeout(self) -> int | float:
        """Timeout in seconds for Hopsworks Query Service do_get or do_action operations, not including the healthcheck."""
        return self._timeout

    @timeout.setter
    def timeout(self, value: float) -> None:
        self._timeout = value

    @property
    def health_check_timeout(self) -> int | float:
        """Timeout in seconds for the healthcheck operation."""
        return self._health_check_timeout

    @health_check_timeout.setter
    def health_check_timeout(self, value: float) -> None:
        self._health_check_timeout = value

    @property
    def max_connection_age(self) -> int | float:
        """Seconds after which a read opens a new connection to Hopsworks Query Service; 0 keeps one connection."""
        return self._max_connection_age

    @max_connection_age.setter
    def max_connection_age(self, value: float) -> None:
        self._max_connection_age = value

    @property
    def host_url(self) -> str | None:
        """URL of Hopsworks Query Service."""
        return self._host_url

    @host_url.setter
    def host_url(self, value: str) -> None:
        self._host_url = value

    @property
    def disabled_for_session(self) -> bool:
        """Whether the client is disabled for the current session."""
        return self._disabled_for_session

    @property
    def enabled_on_cluster(self) -> bool:
        """Whether the client is enabled on the cluster."""
        return self._enabled_on_cluster


def _supports(featuregroups):
    if len(featuregroups) > sum(
        1
        for fg in featuregroups
        if isinstance(
            fg,
            (feature_group.FeatureGroup, feature_group.ExternalFeatureGroup),
        )
    ):
        # Contains unsupported feature group types such as a spine group
        return False

    for fg in filter(
        lambda fg: isinstance(fg, feature_group.ExternalFeatureGroup), featuregroups
    ):
        if (
            not fg.data_source
            or not fg.data_source.storage_connector
            or fg.data_source.storage_connector.type
            not in ArrowFlightClient.SUPPORTED_EXTERNAL_CONNECTORS
        ):
            return False
    return True
