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

import asyncio
import concurrent.futures
import contextlib
import decimal
import itertools
import logging
import numbers
import os
import threading
import time
import warnings
import weakref
from base64 import b64decode
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from functools import partial
from io import BytesIO
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
)

import pandas as pd
from hopsworks_common import client, tracing
from hopsworks_common.core import native
from hopsworks_common.core.constants import (
    HAS_AVRO,
    HAS_FAST_AVRO,
    HAS_NUMPY,
    HAS_POLARS,
    avro_not_installed_message,
    numpy_not_installed_message,
    polars_not_installed_message,
)
from hopsworks_common.core.type_systems import _create_extended_type
from hsfs.client import exceptions, online_store_rest_client
from hsfs.core import (
    _histories,
    entity_key,
    feature_view_api,
    online_store_rest_client_api,
    online_store_rest_client_engine,
    online_store_sql_engine,
    transformation_telemetry,
)
from hsfs.core import (
    transformation_execution_dag as tf_exec_dag_mod,
)
from hsfs.core import (
    transformation_function_engine as tf_engine_mod,
)
from hsfs.core.feature_logging import LoggingMetaData
from hsfs.hopsworks_udf import UDFExecutionMode


if HAS_NUMPY:
    import numpy as np

if HAS_FAST_AVRO:
    from fastavro import schemaless_reader
if HAS_AVRO:
    import avro.io
    import avro.schema
    from avro.io import BinaryDecoder

if HAS_POLARS:
    import polars as pl

if TYPE_CHECKING:
    from collections.abc import Callable

    from hsfs import (
        feature_view,
        training_dataset,
        transformation_function,
    )
    from hsfs import (
        serving_key as sk_mod,
    )
    from hsfs import training_dataset_feature as tdf_mod
    from hsfs.feature_group import FeatureGroup

_logger = logging.getLogger(__name__)

# Spark and the online store have at most 38 digits.
_DECIMALS = decimal.Context(prec=38, rounding=decimal.ROUND_HALF_UP)


def _with_entry_values(
    request_parameters: dict[str, Any] | None,
    entry: dict[str, Any] | None,
    row: dict[str, Any],
) -> dict[str, Any]:
    """Request parameters backed by the entry's own values, in a new dictionary.

    An entry value stands in for a feature that `row`, the retrieved vector, does not carry, which happens when the serving key is not in the online store yet.
    A retrieved value and an explicitly passed parameter both win over it.

    The result is request-local.
    The caller's dictionaries are read and never written, so one request cannot leave its parameters behind in the next, and two concurrent requests through one feature view cannot see each other's.
    """
    if not request_parameters or not entry:
        return request_parameters or {}
    absent = {name: value for name, value in entry.items() if row.get(name) is None}
    return {**absent, **request_parameters}


def _resume(steps, fetched):
    """Hand a fetch back to a suspended lookup and take its result.

    The body returns through StopIteration, which is how a generator carries a value
    out; anything else means it yielded twice and the driver is out of step with it.
    """
    try:
        steps.send(fetched)
    except StopIteration as finished:
        return finished.value
    raise RuntimeError("the feature vector body suspended more than once")


_UNTIMED = contextlib.nullcontext()


def _untimed_phase(kind: str) -> contextlib.AbstractContextManager[None]:
    return _UNTIMED


def _supplies_values(supplied: Any) -> bool:
    """True when the caller supplied feature values alongside the entries.

    Both shapes the serving calls use are accepted: one mapping for a single vector, or one per entry for a batch.
    A batch commonly carries an empty mapping per entry, which supplies nothing.
    """
    if not supplied:
        return False
    if isinstance(supplied, dict):
        return True
    return any(item for item in supplied)


async def _bounded(awaitable, timeout: float | None):
    """Await a lookup within `timeout` seconds, raising the `TimeoutError` the blocking path raises."""
    try:
        return await asyncio.wait_for(awaitable, timeout)
    except TimeoutError:
        raise TimeoutError(f"Online feature read took longer than {timeout}s") from None


def _deadline(timeout: float | None) -> float | None:
    """The monotonic time by which a read given `timeout` seconds must finish."""
    return None if timeout is None else time.monotonic() + timeout


def _close_sql_client_off_thread(
    sql_client: online_store_sql_engine.OnlineStoreSqlClient,
) -> None:
    """Close the SQL client of a server that was garbage collected, without waiting for it.

    Collection can run on any thread, the client's own task thread included, and closing from there would block the event loop the close has to run on.
    """
    threading.Thread(
        target=sql_client._close, name="online-store-sql-client-close", daemon=True
    ).start()


class VectorServer:
    DEFAULT_REST_CLIENT = "rest"
    DEFAULT_SQL_CLIENT = "sql"
    _telemetry: transformation_telemetry._Telemetry | None = None
    # Compatibility with 3.7
    DEFAULT_CLIENT_KEY = "default_online_store_client"
    REST_CLIENT_CONFIG_OPTIONS_KEY = "config_online_store_rest_client"
    RESET_REST_CLIENT_OPTIONS_KEY = "reset_online_store_rest_client"
    SQL_TIMESTAMP_STRING_FORMAT = "%Y-%m-%d %H:%M:%S"

    def __init__(
        self,
        feature_store_id: int,
        features: list[tdf_mod.TrainingDatasetFeature] | None = None,
        serving_keys: list[sk_mod.ServingKey] | None = None,
        skip_fg_ids: set[int] | None = None,
        skip_feature_decoding_fg_ids: set[int] | None = None,
        feature_store_name: str | None = None,
        feature_view_name: str | None = None,
        feature_view_version: int | None = None,
    ):
        self._training_dataset_version = None
        self._feature_store_id = feature_store_id
        self._feature_store_name = feature_store_name
        self._feature_view_name = feature_view_name
        self._feature_view_version = feature_view_version

        if features is None:
            features = []
        self._features = features
        self._feature_vector_col_name = [
            feat.name
            for feat in features
            if not (
                feat.label
                or feat.inference_helper_column
                or feat.training_helper_column
            )
        ]
        # Names of untransformed features excluding on-demand features.
        self._untransformed_feature_vector_col_name = [
            feat.name
            for feat in features
            if not (
                feat.label
                or feat.training_helper_column
                or feat.on_demand_transformation_function
                or feat.inference_helper_column
            )
        ]
        # Names of untransformed features including on-demand features.
        # The untransformed feature vector will by default contain on-demand features if present in the feature view.
        self._on_demand_feature_vector_col_name = [
            feat.name
            for feat in features
            if not (
                feat.label
                or feat.training_helper_column
                or feat.inference_helper_column
            )
        ]
        self._inference_helper_col_name = [
            feat.name for feat in features if feat.inference_helper_column
        ]
        self._transformed_feature_vector_col_name: list[str] = None
        self._label_names: set[str] = set()
        self._skip_fg_ids = skip_fg_ids or set()
        self._serving_keys = serving_keys or []
        self._required_serving_keys = []

        self._model_dependent_transformation_functions: list[
            transformation_function.TransformationFunction
        ] = []
        self._on_demand_transformation_functions: list[
            transformation_function.TransformationFunction
        ] = []
        self._on_demand_transformation_functions_execution_graph: (
            tf_exec_dag_mod.TransformationExecutionDAG | None
        ) = None
        self._model_dependent_transformation_functions_execution_graph: (
            tf_exec_dag_mod.TransformationExecutionDAG | None
        ) = None
        self._sql_client = None
        # The task thread keeps the SQL client reachable, so only this server's own collection can release a pool that nobody closed.
        self._sql_client_finalizer: weakref.finalize | None = None

        self._rest_client_engine = None
        self._init_rest_client: bool | None = None
        self._init_sql_client: bool | None = None
        self._default_client: Literal["rest", "sql"] | None = None
        self._return_feature_value_handlers: dict[str, Callable] = {}
        self._feature_to_handle_if_rest: set[str] | None = None
        self._feature_to_handle_if_sql: set[str] | None = None
        self._valid_serving_keys: set[str] = set()
        self._serving_initialized: bool = False
        self._parent_feature_groups: list[FeatureGroup] = []
        self.__all_features_on_demand: bool | None = None
        self.__required_feature_names: set[str] | None = None
        # One prepared projection per output shape, which the transform and on-demand flags select between.
        self.__rest_projections: dict[tuple[bool, bool], tuple[int, ...] | None] = {}
        self.__native_reads: dict[
            tuple[bool, bool], online_store_rest_client_engine._NativeRead | None
        ] = {}
        self.__all_feature_groups_online: bool | None = None
        self._feature_view_logging_enabled: bool = False
        self._skip_feature_decoding_fg_ids = skip_feature_decoding_fg_ids or set()
        self._fetch_inference_helpers_for_transformations: bool = False

    def _init_serving(
        self,
        entity: feature_view.FeatureView,
        training_dataset_version: int,
        external: bool | None = None,
        inference_helper_columns: bool = False,
        options: dict[str, Any] | None = None,
        init_sql_client: bool | None = None,
        init_rest_client: bool = False,
        reset_rest_client: bool = False,
        config_rest_client: dict[str, Any] | None = None,
        default_client: Literal["rest", "sql"] | None = None,
    ):
        # A failed re-init must not leave the previous state marked usable, or the next read would skip the automatic re-init and find no SQL client.
        self._serving_initialized = False
        # Closed before anything else can fail, so a failed re-init leaves no pool open and connections never double while two clients exist.
        self._release_sql_client()

        self._parent_feature_groups = entity.get_parent_feature_groups().accessible

        if not (self._all_feature_groups_online or self._all_features_on_demand):
            raise exceptions.FeatureStoreException(
                "Feature vector retrieval is only available for feature view generated by online enabled feature groups or for feature views that contain only on-demand features. "
                f"Feature group(s) {[f'{fg.name} version : {fg.version}' for fg in self._parent_feature_groups if not fg.online_enabled]} are not online enabled."
            )
        if not self._all_feature_groups_online and self._all_features_on_demand:
            warnings.warn(
                "Features will be computed on-demand during vector retrieval because the feature view includes only offline feature groups.",
                stacklevel=1,
            )

        self._feature_view_logging_enabled = entity.logging_enabled
        self._root_feature_group = entity.query._left_feature_group
        self._query = entity.query
        if options is not None:
            reset_rest_client = reset_rest_client or options.get(
                self.RESET_REST_CLIENT_OPTIONS_KEY, False
            )
            if config_rest_client is None:
                config_rest_client = options.get(
                    self.REST_CLIENT_CONFIG_OPTIONS_KEY,
                    None,
                )
            if default_client is None:
                default_client = (
                    options.pop(self.DEFAULT_CLIENT_KEY, self.DEFAULT_SQL_CLIENT)
                    if isinstance(options, dict)
                    else self.DEFAULT_SQL_CLIENT
                )

        self._set_default_client(
            init_rest_client=init_rest_client,
            init_sql_client=init_sql_client,
            default_client=default_client,
        )

        if external is None:
            external = client._is_external()
        # `init_prepared_statement` should be the last because other initialisations
        # has to be done successfully before it is able to fetch feature vectors.
        self._init_transformation(entity, training_dataset_version, timed=True)
        self._set_return_feature_value_handlers(features=entity.features)

        if self._init_rest_client and self.__all_feature_groups_online:
            self._setup_rest_client_and_engine(
                entity=entity,
                config_rest_client=config_rest_client,
                reset_rest_client=reset_rest_client,
            )
            # Fetch the RonSQL statements now, so that a feature view the REST client
            # cannot serve is refused at init instead of on the first read.
            # A transient fetch failure retries lazily on the first read.
            try:
                if self._get_ronsql_statements():
                    self._get_ronsql_batch_statements()
            except exceptions.RestAPIError as err:
                status = getattr(getattr(err, "response", None), "status_code", None)
                if status in (401, 403):
                    raise
                _logger.warning(
                    "Could not fetch the RonSQL statements at init (%s); the first "
                    "read will retry.",
                    err,
                )

        if self._init_sql_client and self.__all_feature_groups_online:
            self._setup_sql_client(
                entity=entity,
                external=external,
                inference_helper_columns=inference_helper_columns,
                options=options,
            )
        self._serving_initialized = True

    def _init_batch_scoring(
        self,
        entity: feature_view.FeatureView | training_dataset.TrainingDataset,
        training_dataset_version: int,
    ):
        self._init_transformation(entity, training_dataset_version)
        self._serving_initialized = True

    def _init_transformation(
        self,
        entity: feature_view.FeatureView,
        training_dataset_version: int | None,
        timed: bool = False,
    ):
        # attach transformation functions
        model_dependent_transformations = tf_engine_mod.TransformationFunctionEngine._get_ready_to_use_transformation_fns(
            entity, training_dataset_version, update_feature_view=True
        )
        # Set only now, so that a failed initialisation leaves the version and the functions of the one before.
        self._training_dataset_version = training_dataset_version

        # Filter out the model-dependent transformation functions that use a label, or something computed from one.
        labels = tf_exec_dag_mod.TransformationExecutionDAG(
            model_dependent_transformations
        )._names_derived_from(entity.labels)
        self._label_names = labels
        self._model_dependent_transformation_functions = [
            tf
            for tf in model_dependent_transformations
            if labels.isdisjoint(tf.hopsworks_udf.transformation_features)
        ]

        # The feature view carries the complete on-demand chain, including the
        # producers of dropped intermediates.
        self._on_demand_transformation_functions = (
            entity._on_demand_transformation_functions
        )

        self._on_demand_feature_names = [
            feature.name
            for feature in entity.features
            if feature.on_demand_transformation_function
        ]
        # Built from the names and functions above, so they cannot outlive them.
        self.__required_feature_names = None
        self._transformed_feature_vector_col_name = None
        self.__rest_projections = {}
        self.__native_reads = {}

        self._fetch_inference_helpers_for_transformations = (
            self._requires_inference_helpers_for_transformations()
        )
        # Rebuild the transformation DAG for on-demand and model-dependent transformation functions.
        # This is necessary because the transformation functions will be updated with required statistics.
        feature_types = {feature.name: feature.type for feature in entity.features}
        self._on_demand_transformation_functions_execution_graph = (
            tf_exec_dag_mod.TransformationExecutionDAG(
                self._on_demand_transformation_functions,
                feature_types=feature_types,
            )
        )
        self._model_dependent_transformation_functions_execution_graph = (
            tf_exec_dag_mod.TransformationExecutionDAG(
                self._model_dependent_transformation_functions,
                feature_types=feature_types,
            )
        )
        # Built only for serving, where the model server set tracing up: a batch scoring server of the same feature view version would replace its series.
        # The hot paths also skip it while tracing is switched off.
        self._telemetry = (
            transformation_telemetry._Telemetry(
                self._feature_view_name,
                self._feature_view_version,
                {
                    transformation_telemetry.KIND_ON_DEMAND: self._on_demand_transformation_functions_execution_graph,
                    transformation_telemetry.KIND_MODEL_DEPENDENT: self._model_dependent_transformation_functions_execution_graph,
                },
            )
            if timed and tracing._is_available()
            else None
        )

    def _requires_inference_helpers_for_transformations(self) -> bool:
        """Check if any on-demand transformation requires inference helper columns.

        Returns True if on-demand transformation functions exist and any of them
        use features that are marked as inference helper columns.
        """
        if (
            not self._on_demand_transformation_functions
            or not self._inference_helper_col_name
        ):
            return False

        inference_helper_set = set(self._inference_helper_col_name)

        for tf in self._on_demand_transformation_functions:
            prefix = tf.hopsworks_udf.feature_name_prefix or ""
            for feature in tf.hopsworks_udf.unprefixed_transformation_features:
                # Check both prefixed and unprefixed names
                prefixed = prefix + feature
                if prefixed in inference_helper_set or feature in inference_helper_set:
                    return True
        return False

    def _reads_inference_helpers(self, logging_data: bool) -> bool:
        """Whether a read returns the inference helpers with the features, as the statements of the SQL client do."""
        return bool(logging_data or self._fetch_inference_helpers_for_transformations)

    def _setup_sql_client(
        self,
        entity: feature_view.FeatureView | training_dataset.TrainingDataset,
        external: bool,
        inference_helper_columns: bool,
        options: dict[str, Any] | None = None,
    ) -> None:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Initialising Online Store SQL client")
        sql_client = online_store_sql_engine.OnlineStoreSqlClient(
            feature_store_id=self._feature_store_id,
            skip_fg_ids=self._skip_fg_ids,
            serving_keys=self.serving_keys,
            external=external,
        )
        try:
            sql_client._init_prepared_statements(
                entity,
                inference_helper_columns,
                with_logging_meta_data=self._feature_view_logging_enabled,
                feature_vector_with_inference_helpers=self._fetch_inference_helpers_for_transformations,
            )
            sql_client._init_async_mysql_connection(options=options)
        except BaseException:
            # The task thread may already be running with its pool open.
            sql_client._close()
            raise
        # An overlapping init_serving would otherwise leave the first client's pool open until this server is collected.
        self._release_sql_client()
        self._sql_client = sql_client
        self._sql_client_finalizer = weakref.finalize(
            self, _close_sql_client_off_thread, sql_client
        )
        # At interpreter exit the sockets close with the process; a clean close would only delay the exit.
        self._sql_client_finalizer.atexit = False

    def _release_sql_client(self) -> None:
        """Close the SQL client now, if there is one, instead of when this server is collected."""
        if self._sql_client_finalizer is not None:
            self._sql_client_finalizer.detach()
            self._sql_client_finalizer = None
        if self._sql_client is not None:
            self._sql_client._close()
            self._sql_client = None

    def _setup_rest_client_and_engine(
        self,
        entity: feature_view.FeatureView | training_dataset.TrainingDataset,
        config_rest_client: dict[str, Any] | None = None,
        reset_rest_client: bool = False,
    ):
        # naming is off here, but it avoids confusion with the argument init_rest_client
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Initialising Online Store REST client")
        self._rest_client_engine = (
            online_store_rest_client_engine.OnlineStoreRestClientEngine(
                feature_store_name=self._feature_store_name,
                feature_view_name=entity.name,
                feature_view_version=entity.version,
                features=entity.features,
            )
        )
        # Prepared against the engine's view of the row, so it belongs to the engine that was just built.
        self.__rest_projections = {}
        self.__native_reads = {}
        for stale in (
            "_ronsql_statements",
            "_ronsql_batch_statements",
            "_point_read_is_empty",
        ):
            if hasattr(self, stale):
                delattr(self, stale)
        # This logic needs to move to the above engine init
        online_store_rest_client._init_or_reset_online_store_rest_client(
            optional_config=config_rest_client,
            reset_client=reset_rest_client,
        )

    def _check_missing_request_parameters(
        self, features: dict[str, Any], request_parameters: dict[str, Any]
    ):
        """Check if any request parameters required for computing on-demand features are missing.

        Parameters:
            features: The feature vector used to compute on-demand features.
            request_parameters: Request parameters required by on-demand transformation functions to compute on-demand features present in the feature view.
        """
        request_parameters = request_parameters if request_parameters else {}
        available_parameters = set((features | request_parameters).keys())
        missing_request_parameters_features = {}

        # Intermediate features: outputs of one TF that are inputs to another.
        # These are computed by the transformation chain and should not be
        # expected as request parameters.
        all_output_cols: set[str] = set()
        for tf in self._on_demand_transformation_functions:
            all_output_cols.update(tf.hopsworks_udf.output_column_names)

        for on_demand_transformation in self._on_demand_transformation_functions:
            feature_name_prefix = (
                on_demand_transformation.hopsworks_udf.feature_name_prefix
            )

            transformation_features = set(
                on_demand_transformation.hopsworks_udf.transformation_features
            )
            unprefixed_features = set(
                on_demand_transformation.hopsworks_udf.unprefixed_transformation_features
            )
            # Prefixed feature names for request parameters that are not available in their unprefixed form as request-parameters.
            unprefixed_missing_features = {
                feature_name_prefix + feature_name
                if feature_name_prefix
                else feature_name
                for feature_name in unprefixed_features - available_parameters
            }

            # Prefixed feature names for features that are not available in the in their prefixed form as request-parameters.
            prefixed_missing_features = transformation_features - available_parameters

            # Get Missing request parameters: These are will include request parameters that are not provided in their unprefixed or prefixed form.
            # Exclude intermediate features that are outputs of other TFs —
            # they will be computed by the transformation chain.
            missing_request_parameter = (
                prefixed_missing_features.intersection(unprefixed_missing_features)
                - all_output_cols
            )

            if missing_request_parameter:
                missing_request_parameters_features.update(
                    {
                        on_demand_feature: sorted(missing_request_parameter)
                        for on_demand_feature in on_demand_transformation.hopsworks_udf.output_column_names
                    }
                )

        if missing_request_parameters_features:
            error = "Missing Request parameters to compute the following the on-demand Features:\n"
            for (
                feature,
                missing_request_parameter,
            ) in missing_request_parameters_features.items():
                missing_request_parameter = "', '".join(missing_request_parameter)
                error += f"On-Demand Feature '{feature}' requires features '{missing_request_parameter}'\n"
            error += (
                "Possible reasons: "
                "1. There is no match in the given entry."
                " Please check if the entry exists in the online feature store"
                " or provide the feature as passed_feature. "
                f"2. Required entries [{', '.join(self.required_serving_keys)}] or "
                f"[{', '.join({sk.feature_name for sk in self._serving_keys})}] are not provided."
            )
            raise exceptions.FeatureStoreException(error)

    def _single_lookup_arguments(self, rondb_entry, online_client_choice):
        """Whether this lookup needs a fetch at all, and from which client."""
        if len(rondb_entry) == 0:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Empty entry for rondb, skipping fetching.")
            return None
        return online_client_choice == self.DEFAULT_REST_CLIENT

    def _serves_ronsql_overlay(self) -> bool:
        """Whether collect, aggregate or snowflake features complete this view's REST reads."""
        return bool(self._get_ronsql_statements())

    def _drops_missing_reads(self, allow_missing: bool) -> bool:
        """Whether the REST point read reports its reads that found no row, so that their features are dropped.

        A view whose feature groups are all collected or aggregated gives the point read no feature group to read, so it reports no read.
        The overlays supply every feature of such a view.
        """
        return not allow_missing and not getattr(self, "_point_read_is_empty", False)

    def _read_rest_vector(
        self,
        rondb_entry: dict[str, Any],
        allow_missing: bool,
        projection: tuple[int, ...] | None,
        native_read: online_store_rest_client_engine._NativeRead | None,
        timeout: float | None = None,
        logging_data: bool = False,
    ) -> Any:
        """One vector from the REST client, blocking; the async driver runs it on a worker thread.

        The /feature_store point read cannot serve a collect feature group (its full primary key includes the order column, which is not a serving key), so those features come from RonSQL overlays.
        Their fetches are submitted before the point read so they run concurrently with it.
        They are not in the response row, so such a view is never read by position.

        `timeout` is a deadline for the point read and the overlay fetches together.
        """
        deadline = _deadline(timeout)
        overlaid = self._serves_ronsql_overlay()
        if overlaid:
            projection = native_read = None
        if native_read is not None:
            vector = self.rest_client_engine._native_read(
                rondb_entry, not allow_missing, native_read, timeout=timeout
            )
            if vector is not online_store_rest_client_engine._NOT_NATIVE:
                return vector
        overlay_pairs = (
            self._begin_ronsql_overlay(rondb_entry, deadline=deadline)
            if overlaid
            else []
        )
        try:
            vector = self.rest_client_engine._get_single_feature_vector(
                rondb_entry,
                drop_missing=self._drops_missing_reads(allow_missing),
                return_type=self.rest_client_engine.RETURN_TYPE_FEATURE_VALUE_DICT,
                timeout=timeout,
                projection=projection,
                with_inference_helpers=self._reads_inference_helpers(logging_data),
            )
        except Exception:
            # the overlay results will never be applied: stop the queued work
            self._cancel_ronsql_overlay(overlay_pairs)
            raise
        if not overlaid:
            return vector
        return self._finish_ronsql_overlay(
            vector, rondb_entry, overlay_pairs, deadline=deadline
        )

    def _get_feature_vector(
        self, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        """Assemble a single serving vector, looking it up on this thread.

        `timeout` bounds the online read in seconds, as a deadline for the whole of it.
        """
        steps = self._feature_vector_steps(*args, **kwargs)
        rondb_entry, choice, allow_missing, logging_data, projection, native_read = (
            next(steps)
        )
        use_rest = self._single_lookup_arguments(rondb_entry, choice)
        if use_rest is None:
            serving_vector = {}
        elif use_rest:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("_get_feature_vector Online REST client")
            serving_vector = self._read_rest_vector(
                rondb_entry,
                allow_missing,
                projection,
                native_read,
                timeout,
                logging_data,
            )
        else:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("_get_feature_vector Online SQL client")
            serving_vector = self.sql_client._get_single_feature_vector(
                rondb_entry,
                logging_data=logging_data,
                feature_vector_with_inference_helpers=self._fetch_inference_helpers_for_transformations,
                timeout=timeout,
            )
        return _resume(steps, serving_vector)

    async def _get_feature_vector_async(
        self, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        """The same vector, with the online lookup awaited on the caller's event loop.

        `timeout` bounds the read in seconds, as for [`_get_feature_vector`][].
        """
        steps = self._feature_vector_steps(*args, **kwargs)
        rondb_entry, choice, allow_missing, logging_data, projection, native_read = (
            next(steps)
        )
        use_rest = self._single_lookup_arguments(rondb_entry, choice)
        if use_rest is None:
            serving_vector = {}
        elif use_rest:
            # The REST client blocks, for up to the whole timeout when every connection is taken, so it runs on a worker thread rather than on the caller's loop.
            serving_vector = await asyncio.to_thread(
                self._read_rest_vector,
                rondb_entry,
                allow_missing,
                projection,
                native_read,
                timeout,
                logging_data,
            )
        else:
            serving_vector = await _bounded(
                self.sql_client._get_single_feature_vector_async(
                    rondb_entry,
                    logging_data=logging_data,
                    feature_vector_with_inference_helpers=self._fetch_inference_helpers_for_transformations,
                ),
                timeout,
            )
        return _resume(steps, serving_vector)

    def _feature_vector_steps(
        self,
        entry: dict[str, Any],
        return_type: Literal["list", "numpy", "pandas", "polars"] = "list",
        passed_features: dict[str, Any] | None = None,
        vector_db_features: dict[str, Any] | None = None,
        allow_missing: bool = False,
        force_rest_client: bool = False,
        force_sql_client: bool = False,
        transform: bool = True,
        on_demand_features: bool | None = True,
        request_parameters: dict[str, Any] | None = None,
        transformation_context: dict[str, Any] = None,
        logging_data: bool = False,
        n_processes: int | None = None,
    ) -> pd.DataFrame | pl.DataFrame | np.ndarray | list[Any] | dict[str, Any]:
        """Assemble a single serving vector from the online feature store.

        Parameters:
            entry: Primary key values used to look up the feature vector.
            return_type: The format of the returned feature vector.
            passed_features: Feature values to substitute instead of fetching from the store.
            vector_db_features: Feature values fetched from a vector database.
            allow_missing: Whether to allow missing feature values in the result.
            force_rest_client: Force use of the REST client.
            force_sql_client: Force use of the SQL client.
            transform: Whether to apply model-dependent transformations.
            on_demand_features: Whether to compute on-demand features.
            request_parameters: Parameters required by on-demand transformation functions.
            transformation_context: Contextual objects passed to transformation functions.
            logging_data: Whether to include inference helper columns for logging.
            n_processes: Number of processes for parallel transformation execution.

        Returns:
            The assembled feature vector in the requested format.
        """
        online_client_choice = self._which_client_and_ensure_initialised(
            force_rest_client=force_rest_client, force_sql_client=force_sql_client
        )

        # Create logging meta data object if required and populate it during the function.
        logging_meta_data = (
            LoggingMetaData()
            if self._feature_view_logging_enabled and logging_data
            else None
        )

        # What the caller sent, for the log. Only the log reads it, and only a
        # copy is safe to keep: the log is written after this call returns.
        request_parameters_copy = (
            request_parameters.copy()
            if logging_meta_data is not None and request_parameters
            else {}
        )

        rondb_entry = self._validate_entry(
            entry=entry,
            allow_missing=allow_missing,
            passed_features=passed_features,
            vector_db_features=vector_db_features,
        )
        reads_rest = (
            len(rondb_entry) > 0 and online_client_choice == self.DEFAULT_REST_CLIENT
        )
        projection_arguments = {
            "transform": transform,
            "on_demand_features": on_demand_features,
            "passed_features": passed_features,
            "vector_db_features": vector_db_features,
            "logging_meta_data": logging_meta_data,
        }
        projection = (
            self._prepared_rest_projection(**projection_arguments)
            if reads_rest
            else None
        )
        # With allow_missing only where the projection above reads by position too: for a view whose timestamps keep it out, the general assembly fills a missing row's serving keys from the entry (`_echo_entry_keys`), and the native read by position would leave them null.
        native_read = (
            self._prepared_native_read(**projection_arguments)
            if reads_rest and (projection is not None or not allow_missing)
            else None
        )
        # The one suspension point, as for the batch: the driver fetches and hands the
        # rows back, and everything below assembles them. What goes out is everything the
        # fetch needs, which the driver would otherwise have to recover from the call.
        serving_vector = yield (
            rondb_entry,
            online_client_choice,
            allow_missing,
            logging_data,
            projection,
            native_read,
        )
        # A projection the engine could not use comes back as the usual mapping, which the general assembly below completes.
        projected = (
            projection is not None or native_read is not None
        ) and not isinstance(serving_vector, dict)

        self._raise_transformation_warnings(
            transform=transform, on_demand_features=on_demand_features
        )

        if projected:
            # The row was read by position and already is the caller's vector.
            # Nothing the general assembly does is left to do for it.
            return self._handle_feature_vector_return_type(
                serving_vector,
                batch=False,
                inference_helper=False,
                return_type=return_type,
                transform=transform,
                on_demand_feature=on_demand_features,
                logging_meta_data=None,
            )

        vector = self._assemble_feature_vector(
            result_dict=serving_vector,
            passed_values=passed_features or {},
            vector_db_result=vector_db_features or {},
            allow_missing=allow_missing,
            client=online_client_choice,
            transform=transform,
            on_demand_features=on_demand_features,
            request_parameters=request_parameters,
            transformation_context=transformation_context,
            logging_meta_data=logging_meta_data,
            n_processes=n_processes,
            entry=rondb_entry,
            caller_entry=entry,
        )
        if logging_meta_data is not None:
            logging_meta_data.serving_keys.append(entry)
            logging_meta_data.request_parameters.append(request_parameters_copy or {})
            logging_meta_data.event_time.append(
                [
                    serving_vector.get(
                        self._root_feature_group.event_time, datetime.now()
                    )
                ]  # Use current time if event_time is not present in the retrieved vector. For online inference the features will not be the feature group.
            )
            logging_meta_data.inference_helper.append(
                [
                    serving_vector.get(col, None)
                    for col in self._inference_helper_col_name
                ]
            )

        return self._handle_feature_vector_return_type(
            vector,
            batch=False,
            inference_helper=False,
            return_type=return_type,
            transform=transform,
            on_demand_feature=on_demand_features,
            logging_meta_data=logging_meta_data,
        )

    def _batch_lookup_arguments(self, rondb_entries, online_client_choice):
        """Whether this batch needs a fetch at all, and from which client."""
        if not rondb_entries:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Empty entries for rondb, skipping fetching.")
            return None
        return online_client_choice == self.DEFAULT_REST_CLIENT

    def _read_rest_vectors(
        self,
        rondb_entries: list[dict[str, Any]],
        allow_missing: bool,
        projection: tuple[int, ...] | None,
        native_read: online_store_rest_client_engine._NativeRead | None,
        arrow: bool,
        timeout: float | None = None,
        logging_data: bool = False,
    ) -> Any:
        """The batch counterpart of [`_read_rest_vector`][].

        The grouped RonSQL wave is submitted before the base read so the two overlap; the base read runs on this thread, never on the RonSQL pool.
        """
        deadline = _deadline(timeout)
        overlaid = self._serves_ronsql_overlay()
        if overlaid:
            projection = native_read = None
        if native_read is not None:
            vectors = self.rest_client_engine._native_read(
                rondb_entries,
                not allow_missing,
                native_read,
                arrow=arrow,
                timeout=timeout,
            )
            if vectors is not online_store_rest_client_engine._NOT_NATIVE:
                return vectors
        overlay_begun = (
            self._begin_overlay_ronsql_collect_batch(rondb_entries, deadline=deadline)
            if overlaid
            else None
        )
        vectors = self.rest_client_engine._get_batch_feature_vectors(
            entries=rondb_entries,
            drop_missing=self._drops_missing_reads(allow_missing),
            return_type=self.rest_client_engine.RETURN_TYPE_FEATURE_VALUE_DICT,
            timeout=timeout,
            projection=projection,
            with_inference_helpers=self._reads_inference_helpers(logging_data),
        )
        if overlay_begun is None:
            return vectors
        return self._finish_overlay_ronsql_collect_batch(
            overlay_begun, vectors, rondb_entries, deadline=deadline
        )

    def _get_feature_vectors(
        self, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        """Assemble a batch of serving vectors, looking them up on this thread.

        `timeout` bounds the online read in seconds, as a deadline for the whole of it.
        """
        steps = self._feature_vectors_steps(*args, **kwargs)
        (
            rondb_entries,
            choice,
            allow_missing,
            logging_data,
            projection,
            native_read,
            arrow,
        ) = next(steps)
        use_rest = self._batch_lookup_arguments(rondb_entries, choice)
        if use_rest is None:
            batch_results = []
        elif use_rest:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("get_batch_feature_vector Online REST client")
            batch_results = self._read_rest_vectors(
                rondb_entries,
                allow_missing,
                projection,
                native_read,
                arrow,
                timeout,
                logging_data,
            )
        else:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("_get_batch_feature_vectors through SQL client")
            batch_results, _ = self.sql_client._get_batch_feature_vectors(
                rondb_entries,
                logging_data=logging_data,
                feature_vector_with_inference_helpers=self._fetch_inference_helpers_for_transformations,
                timeout=timeout,
            )
        return _resume(steps, batch_results)

    async def _get_feature_vectors_async(
        self, *args: Any, timeout: float | None = None, **kwargs: Any
    ) -> Any:
        """The same batch, with the online lookup awaited on the caller's event loop.

        One body prepares and assembles for both drivers; only the fetch differs.
        The SQL lookup is awaited against a connection pool of this loop's own, so several are in flight at once instead of queueing on the client's task thread.
        The REST client has no awaitable path, so its blocking call runs on a worker thread and the loop keeps serving.

        `timeout` bounds the read in seconds, as for [`_get_feature_vectors`][].
        """
        steps = self._feature_vectors_steps(*args, **kwargs)
        (
            rondb_entries,
            choice,
            allow_missing,
            logging_data,
            projection,
            native_read,
            arrow,
        ) = next(steps)
        use_rest = self._batch_lookup_arguments(rondb_entries, choice)
        if use_rest is None:
            batch_results = []
        elif use_rest:
            # Off the loop, as for the single vector: the REST client blocks.
            batch_results = await asyncio.to_thread(
                self._read_rest_vectors,
                rondb_entries,
                allow_missing,
                projection,
                native_read,
                arrow,
                timeout,
                logging_data,
            )
        else:
            batch_results, _ = await _bounded(
                self.sql_client._get_batch_feature_vectors_async(
                    rondb_entries,
                    logging_data=logging_data,
                    feature_vector_with_inference_helpers=self._fetch_inference_helpers_for_transformations,
                ),
                timeout,
            )
        return _resume(steps, batch_results)

    def _feature_vectors_steps(
        self,
        entries: list[dict[str, Any]],
        return_type: Literal["list", "numpy", "pandas", "polars"] | None = None,
        passed_features: list[dict[str, Any]] | None = None,
        vector_db_features: list[dict[str, Any]] | None = None,
        request_parameters: list[dict[str, Any]] | None = None,
        allow_missing: bool = False,
        force_rest_client: bool = False,
        force_sql_client: bool = False,
        transform: bool = True,
        on_demand_features: bool | None = True,
        transformation_context: dict[str, Any] = None,
        logging_data: bool = False,
        n_processes: int | None = None,
    ) -> pd.DataFrame | pl.DataFrame | np.ndarray | list[Any] | list[dict[str, Any]]:
        """Assemble a batch of serving vectors from the online feature store.

        Parameters:
            entries: List of primary key value dicts used to look up each feature vector.
            return_type: The format of the returned feature vectors.
            passed_features: Feature values to substitute instead of fetching from the store.
            vector_db_features: Feature values fetched from a vector database.
            request_parameters: Parameters required by on-demand transformation functions.
            allow_missing: Whether to allow missing feature values in the result.
            force_rest_client: Force use of the REST client.
            force_sql_client: Force use of the SQL client.
            transform: Whether to apply model-dependent transformations.
            on_demand_features: Whether to compute on-demand features.
            transformation_context: Contextual objects passed to transformation functions.
            logging_data: Whether to include inference helper columns for logging.
            n_processes: Number of processes for parallel transformation execution.

        Returns:
            The assembled feature vectors in the requested format.
        """
        if passed_features is None:
            passed_features = []
        # Assertions on passed_features and vector_db_features
        assert (
            passed_features is None
            or len(passed_features) == 0
            or len(passed_features) == len(entries)
        ), (
            "Passed features should be None, empty or have the same length as the entries"
        )
        assert (
            vector_db_features is None
            or len(vector_db_features) == 0
            or len(vector_db_features) == len(entries)
        ), (
            "Vector DB features should be None, empty or have the same length as the entries"
        )
        assert (
            request_parameters is None
            or len(request_parameters) == 0
            or isinstance(request_parameters, dict)
            or not entries
            or len(request_parameters) == len(entries)
        ), (
            "Request Parameters should be a Dictionary, None, empty or have the same length as the entries if they are not None or empty."
        )

        # Create logging meta data object if required and populate it during the function.
        logging_meta_data = (
            LoggingMetaData()
            if self._feature_view_logging_enabled and logging_data
            else None
        )

        # Deep-copied only for the log, which is its only reader and is written
        # after this call returns. A batch that logs nothing pays nothing.
        request_parameters_copy = (
            deepcopy(request_parameters)
            if logging_meta_data is not None and request_parameters
            else None
        )
        online_client_choice = self._which_client_and_ensure_initialised(
            force_rest_client=force_rest_client, force_sql_client=force_sql_client
        )
        rondb_entries = []
        skipped_empty_entries = []

        if not entries:
            entries = (
                [[]] * len(request_parameters)
                if isinstance(request_parameters, list)
                else [[]]
            )

        self._raise_transformation_warnings(
            transform=transform, on_demand_features=on_demand_features
        )

        for (idx, entry), passed, vector_features in itertools.zip_longest(
            enumerate(entries),
            passed_features,
            vector_db_features,
        ):
            rondb_entry = self._validate_entry(
                entry=entry,
                allow_missing=allow_missing,
                passed_features=passed,
                vector_db_features=vector_features,
            )
            if len(rondb_entry) != 0:
                rondb_entries.append(rondb_entry)
            else:
                skipped_empty_entries.append(idx)

        reads_rest = (
            len(rondb_entries) > 0 and online_client_choice == self.DEFAULT_REST_CLIENT
        )
        projection_arguments = {
            "transform": transform,
            "on_demand_features": on_demand_features,
            "passed_features": passed_features,
            "vector_db_features": vector_db_features,
            "logging_meta_data": logging_meta_data,
        }
        projection = (
            self._prepared_rest_projection(**projection_arguments)
            if reads_rest
            else None
        )
        # With allow_missing only where the projection above reads by position too: for a view whose timestamps keep it out, the general assembly fills a missing row's serving keys from the entry (`_echo_entry_keys`), and the native read by position would leave them null.
        native_read = (
            self._prepared_native_read(**projection_arguments)
            if reads_rest and (projection is not None or not allow_missing)
            else None
        )
        # Arrow only when every entry is looked up, so the batch is the result as it stands.
        arrow = (
            native_read is not None
            and not skipped_empty_entries
            and (return_type or "").lower() in ("pandas", "polars")
            and (HAS_POLARS or return_type.lower() == "pandas")
        )
        # The one suspension point. Everything above prepares the lookup and everything
        # below assembles its rows; only the fetch itself differs between the blocking
        # driver and the awaiting one. What goes out with it is everything the fetch
        # needs, so a driver never has to work out from the call what the body already
        # has in hand.
        batch_results = yield (
            rondb_entries,
            online_client_choice,
            allow_missing,
            logging_data,
            projection,
            native_read,
            arrow,
        )
        if arrow and not isinstance(batch_results, list):
            return self._frame_from_arrow(batch_results, return_type.lower())
        # The engine drops the projection for the whole batch when any row could not be read by position, so one row answers for all.
        projected = (projection is not None or native_read is not None) and not (
            batch_results and isinstance(batch_results[0], dict)
        )

        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Assembling feature vectors from batch results")
        # Consumed with iterators: `pop(0)` shifts the whole list on every row,
        # which makes assembling a batch cost the square of its size.
        skipped = iter(skipped_empty_entries)
        results = iter(batch_results)
        looked_up_entries = iter(rondb_entries)
        next_skipped = next(skipped, None)
        # Transformed together at the end, so a function that takes arrays is called once for the batch.
        vectors = []
        rows = []
        row_parameters = []
        positions = []

        # If request parameter is a dictionary then copy it to list with the same length as that of entires
        request_parameters = (
            [request_parameters] * len(entries)
            if isinstance(request_parameters, dict)
            else request_parameters
        )

        if logging_meta_data is not None:
            request_parameters_copy = (
                [request_parameters_copy] * len(entries)
                if isinstance(request_parameters_copy, dict)
                else request_parameters_copy
            )
        for (
            idx,
            passed_values,
            vector_db_result,
            request_parameter,
        ) in itertools.zip_longest(
            range(len(entries)),
            passed_features or [],
            vector_db_features or [],
            request_parameters or [],
            fillvalue=None,
        ):
            if next_skipped == idx:
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug("Entry %d was skipped, setting to empty dict.", idx)
                next_skipped = next(skipped, None)
                result_dict, looked_up_entry = {}, None
            else:
                result_dict, looked_up_entry = next(results), next(looked_up_entries)
                if projected:
                    # Read by position, so the row already is the caller's vector.
                    if result_dict is not None:
                        vectors.append(result_dict)
                    continue

            row = self._prepare_row(
                result_dict=result_dict,
                passed_values=passed_values,
                vector_db_result=vector_db_result,
                allow_missing=allow_missing,
                client=online_client_choice,
                entry=looked_up_entry,
            )
            if row is None:
                continue
            positions.append(len(vectors))
            vectors.append(None)
            rows.append(row)
            row_parameters.append(
                _with_entry_values(request_parameter, entries[idx], row)
            )

            if logging_meta_data is not None:
                # These lists are parallel to the logged vectors and accumulate across calls, so a dropped entry contributes to none of them, and a view with no request parameters still contributes one empty entry per row.
                logging_meta_data.serving_keys.append(entries[idx])
                logging_meta_data.request_parameters.append(
                    request_parameters_copy[idx]
                    if request_parameters_copy is not None
                    else {}
                )
                logging_meta_data.event_time.append(
                    [
                        row.get(self._root_feature_group.event_time, datetime.now())
                    ]  # Use current time if event_time is not present in the retrieved vector. For online inference the features will not be the feature group.
                )
                logging_meta_data.inference_helper.append(
                    [row.get(col, None) for col in self._inference_helper_col_name]
                )

        for position, vector in zip(
            positions,
            self._assemble_rows(
                rows,
                row_parameters,
                transformation_context=transformation_context,
                transform=transform,
                on_demand_features=on_demand_features,
                logging_meta_data=logging_meta_data,
                n_processes=n_processes,
            ),
            strict=True,
        ):
            vectors[position] = vector

        return self._handle_feature_vector_return_type(
            vectors,
            batch=True,
            inference_helper=False,
            return_type=return_type,
            transform=transform,
            on_demand_feature=on_demand_features,
            logging_meta_data=logging_meta_data,
        )

    def _rest_row_projection(self, target_columns: list[str]) -> tuple[int, ...] | None:
        """Where each output column sits in a REST wire row, or `None` when one does not.

        The RDRS response is an ordered row, which the general path turns into a dictionary and then reads back into an ordered list.
        When every output column is a served feature the row carries, the same list can be taken straight from the row by position.
        Prepared once per output shape, because the view's schema is what decides it.

        A name that occupies more than one position resolves to its last, which is the position a dictionary built from the row would have kept.
        """
        engine = self._rest_client_engine
        if engine is None:
            return None
        positions = {}
        for index, (name, is_helper) in enumerate(
            zip(
                engine.ordered_feature_names,
                engine.is_inference_helpers_list,
                strict=False,
            )
        ):
            if is_helper is False:
                positions[name] = index
        try:
            return tuple(positions[name] for name in target_columns)
        except KeyError:
            # An output column the response does not carry: the general path knows where to find it, this one does not.
            return None

    def _prepared_rest_projection(
        self,
        transform: bool,
        on_demand_features: bool,
        passed_features: Any,
        vector_db_features: Any,
        logging_meta_data: LoggingMetaData | None,
    ) -> tuple[int, ...] | None:
        """The projection to read this request's vectors with, if it can be read that way.

        Returns `None` whenever anything between the response row and the caller's vector needs the feature name to value mapping: values merged in from elsewhere, a transformation that has something to do, a return value handler for a column being returned, or the logging of a served vector.
        Those are what the general path exists for.

        What decides it is whether there is work to do, not whether the caller left `transform` and `on_demand_features` at their defaults.
        Both default to true, so asking about the flags alone excluded every ordinary call: a view with no transformation functions has nothing to apply whatever they say, and that is the common case.
        """
        if (
            _supplies_values(passed_features)
            or _supplies_values(vector_db_features)
            or logging_meta_data is not None
            or (transform and self._model_dependent_transformation_functions)
            # `transform` computes on-demand features too, as `_assemble_feature_vector` does.
            or (
                (transform or on_demand_features)
                and self._on_demand_transformation_functions
            )
        ):
            return None
        target_columns = self._output_columns(transform, on_demand_features)
        if any(name in self._return_feature_value_handlers for name in target_columns):
            # A handler rewrites the value of the feature it is registered for.
            # One registered for a feature this call does not return changes nothing about what it returns.
            return None
        shape = (bool(transform), bool(on_demand_features))
        if shape not in self.__rest_projections:
            self.__rest_projections[shape] = self._rest_row_projection(target_columns)
        return self.__rest_projections[shape]

    def _prepared_native_read(
        self,
        transform: bool,
        on_demand_features: bool,
        passed_features: Any,
        vector_db_features: Any,
        logging_meta_data: LoggingMetaData | None,
    ) -> online_store_rest_client_engine._NativeRead | None:
        """What hopsworks-native needs to read this request's vectors by position, or `None` when they are not read through it.

        The requests `_prepared_rest_projection` takes, and also those it refuses only because a returned feature is a timestamp: hopsworks-native parses the timestamps the REST server sends, as the timestamp handler does.
        """
        if (
            native._module("read") is None
            or self._rest_client_engine is None
            or _supplies_values(passed_features)
            or _supplies_values(vector_db_features)
            or logging_meta_data is not None
            or (transform and self._model_dependent_transformation_functions)
            # `transform` computes on-demand features too, as `_assemble_feature_vector` does.
            or (
                (transform or on_demand_features)
                and self._on_demand_transformation_functions
            )
        ):
            return None
        shape = (bool(transform), bool(on_demand_features))
        if shape not in self.__native_reads:
            self.__native_reads[shape] = self._native_read_plan(
                self._output_columns(transform, on_demand_features)
            )
        return self.__native_reads[shape]

    def _native_read_plan(
        self, target_columns: list[str]
    ) -> online_store_rest_client_engine._NativeRead | None:
        """The positions, types and names of `target_columns`, or `None` when a value handler other than the timestamp one applies to one of them."""
        timestamps = {f.name for f in self._features if f.type == "timestamp"}
        handled = self.feature_to_handle_if_rest
        if any(name in handled and name not in timestamps for name in target_columns):
            return None
        positions = self._rest_row_projection(target_columns)
        if positions is None:
            return None
        types = self._rest_client_engine.response_types
        if any(types[p] is None for p in positions):
            # A feature built without its optional type, which the Python engine decodes as it comes.
            return None
        return online_store_rest_client_engine._NativeRead(
            positions=positions,
            types=tuple(types[p] for p in positions),
            names=tuple(target_columns),
        )

    @staticmethod
    def _frame_from_arrow(batch: Any, return_type: str) -> Any:
        """The DataFrame `_handle_feature_vector_return_type` builds from the same vectors, from their Arrow columns.

        Complex features stay Python lists and dicts in pandas, as they are in a frame built from rows, rather than the arrays pyarrow would make of them.
        """
        import pyarrow as pa

        if return_type == "polars":
            # Older polars (0.20) takes a table but not a record batch.
            return pl.from_arrow(pa.Table.from_batches([batch]))
        try:
            frame = batch.to_pandas(coerce_temporal_nanoseconds=True)
        except pa.ArrowInvalid:
            # A timestamp beyond the nanosecond range, which a frame built from rows keeps.
            # By position, so that columns of the same name all stay.
            columns = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
            return pd.DataFrame(
                list(zip(*columns, strict=True)), columns=batch.schema.names
            )
        for i, field in enumerate(batch.schema):
            if pa.types.is_nested(field.type):
                values = pd.Series(
                    batch.column(i).to_pylist(), dtype=object, index=frame.index
                )
                # pandas 1.5 added isetitem.
                if hasattr(frame, "isetitem"):
                    frame.isetitem(i, values)
                else:
                    frame.iloc[:, i] = values
        return frame

    def _output_columns(self, transform: bool, on_demand_features: bool) -> list[str]:
        """The columns a call with these flags returns, in order.

        The same choice `_assemble_feature_vector` makes when it reads its result back into a list, so the projection describes the same vector.
        """
        if transform:
            return self.transformed_feature_vector_col_name
        if on_demand_features:
            return self._on_demand_feature_vector_col_name
        return self._untransformed_feature_vector_col_name

    def _assemble_feature_vector(
        self,
        result_dict: dict[str, Any],
        passed_values: dict[str, Any] | None,
        vector_db_result: dict[str, Any] | None,
        allow_missing: bool,
        client: Literal["rest", "sql"],
        transform: bool,
        on_demand_features: bool,
        request_parameters: dict[str, Any] | None = None,
        transformation_context: dict[str, Any] = None,
        logging_meta_data: LoggingMetaData = None,
        n_processes: int | None = None,
        entry: dict[str, Any] | None = None,
        caller_entry: dict[str, Any] | None = None,
    ) -> list[Any] | None:
        """Assemble a single serving vector from fetched and passed feature values.

        Parameters:
            result_dict: Feature values fetched from the online store.
            passed_values: Feature values passed directly by the caller.
            vector_db_result: Feature values fetched from a vector database.
            allow_missing: Whether to allow missing feature values in the result.
            client: Which online store client was used ("rest" or "sql").
            transform: Whether to apply model-dependent transformations.
            on_demand_features: Whether to compute on-demand features.
            request_parameters: Parameters required by on-demand transformation functions.
            transformation_context: Contextual objects passed to transformation functions.
            logging_meta_data: Metadata object for logging, if logging is enabled.
            n_processes: Number of processes for parallel transformation execution.
            entry: Serving key values the lookup was made with; a key the lookup did not return is filled from it.
            caller_entry: The entry as the caller passed it, whose values back the request parameters.

        Returns:
            The assembled feature vector as a list, or None if the result was null.
        """
        row = self._prepare_row(
            result_dict=result_dict,
            passed_values=passed_values,
            vector_db_result=vector_db_result,
            allow_missing=allow_missing,
            client=client,
            entry=entry,
        )
        if row is None:
            return None
        return self._assemble_rows(
            [row],
            [_with_entry_values(request_parameters, caller_entry, row)],
            transformation_context=transformation_context,
            transform=transform,
            on_demand_features=on_demand_features,
            logging_meta_data=logging_meta_data,
            n_processes=n_processes,
        )[0]

    def _prepare_row(
        self,
        result_dict: dict[str, Any] | None,
        passed_values: dict[str, Any] | None,
        vector_db_result: dict[str, Any] | None,
        allow_missing: bool,
        client: Literal["rest", "sql"],
        entry: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """The feature values of one serving vector before its transformations, or `None` when the lookup found nothing to serve.

        The looked-up values are updated in place with the values the caller passed.
        """
        # Errors in batch requests are returned as None values
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Assembling serving vector with features: %s",
                sorted(result_dict) if result_dict else [],
            )
        if result_dict is None:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Found null result, setting to empty dict.")
            result_dict = {}
        # feature VALUES (vector-db results, passed features) are never
        # logged, even at DEBUG: names only
        if vector_db_result is not None and len(vector_db_result) > 0:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Updating with vector_db features: %s", sorted(vector_db_result)
                )
            result_dict.update(vector_db_result)
        if passed_values is not None and len(passed_values) > 0:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    "Updating with passed features: %s", sorted(passed_values)
                )
            result_dict.update(passed_values)

        # for backward compatibility, before 3.4, if result is empty,
        # instead of throwing error, it skips the result
        # Maybe we drop this behaviour for 4.0
        if (
            len(result_dict) == 0
            and not allow_missing
            and not self._all_features_on_demand
        ):
            return None

        self._echo_entry_keys(result_dict, entry, passed_values)
        if not allow_missing:
            # Only this branch reads it, and the names it is built from are fixed by the schema.
            # Building the set per row cost a batch two set constructions for every vector it assembled.
            missing_features = self._required_feature_names.difference(
                result_dict.keys()
            )
            if missing_features:
                raise exceptions.FeatureStoreException(
                    f"Feature(s) {str(missing_features)} is missing from vector."
                    "Possible reasons: "
                    "1. There is no match in the given entry."
                    " Please check if the entry exists in the online feature store"
                    " or provide the feature as passed_feature. "
                    f"2. Required entries [{', '.join(self.required_serving_keys)}] are not provided."
                )
        if len(self.return_feature_value_handlers) > 0:
            self._apply_return_value_handlers(result_dict, client=client)
        return result_dict

    def _assemble_rows(
        self,
        rows: list[dict[str, Any]],
        request_parameters: list[dict[str, Any]],
        transformation_context: dict[str, Any] | None,
        transform: bool,
        on_demand_features: bool,
        logging_meta_data: LoggingMetaData | None,
        n_processes: int | None,
    ) -> list[list[Any]]:
        """The serving vectors of prepared rows, with the transformations the caller asked for applied."""
        feature_rows, encoded_rows = rows, rows
        if (
            len(self.model_dependent_transformation_functions) > 0
            or len(self.on_demand_transformation_functions) > 0
            or logging_meta_data is not None
        ):
            feature_rows, encoded_rows = [], []
            for chunk, parameters in self._chunks(
                rows,
                request_parameters,
                self._on_demand_transformation_functions_execution_graph,
                self._model_dependent_transformation_functions_execution_graph,
            ):
                features, encoded = self._apply_transformation(
                    [row.copy() for row in chunk],
                    parameters,
                    transformation_context,
                    transform=transform,
                    on_demand_features=on_demand_features,
                    logging_meta_data=logging_meta_data,
                    n_processes=n_processes,
                )
                feature_rows.extend(features)
                encoded_rows.extend(encoded or [])
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Assembled and transformed dict feature vectors: %s", rows)
        if transform:
            return self._project(encoded_rows, self.transformed_feature_vector_col_name)
        if on_demand_features:
            return self._project(feature_rows, self._on_demand_feature_vector_col_name)
        return self._project(rows, self._untransformed_feature_vector_col_name)

    @staticmethod
    def _project(rows: list[dict[str, Any]], names: list[str]) -> list[list[Any]]:
        return [[row.get(name) for name in names] for row in rows]

    @staticmethod
    def _chunks(
        rows: list[dict[str, Any]],
        request_parameters: list[dict[str, Any]],
        *execution_graphs: tf_exec_dag_mod.TransformationExecutionDAG | None,
    ) -> list[tuple[list[dict[str, Any]], list[dict[str, Any]]]]:
        """The rows, with their request parameters, that each run of the transformations takes.

        All of them, or one at a time when a Pandas UDF is attached, which is called once for each feature vector.
        """
        if len(rows) > 1 and any(
            graph is not None and graph._has_pandas_udf for graph in execution_graphs
        ):
            return [
                ([row], [parameters])
                for row, parameters in zip(rows, request_parameters, strict=True)
            ]
        return [(rows, request_parameters)] if rows else []

    def _echo_entry_keys(
        self,
        result_dict: dict[str, Any],
        entry: dict[str, Any] | None,
        passed_values: dict[str, Any] | None,
    ) -> None:
        """Fill the vector slot of each serving key the caller supplied and the lookup did not return.

        The row that carries a key can be missing while the caller still asked about that key's value.
        A REST lookup of a missing row returns every feature as null, so a null result counts as not returned.
        A passed value is never overwritten, even with a null, and a null key value in the entry is not echoed.
        """
        passed_values = passed_values or {}
        for key, value in (entry or {}).items():
            if (
                value is not None
                and key not in passed_values
                and result_dict.get(key) is None
                and key in self._required_feature_names
            ):
                result_dict[key] = value

    def _is_batch(self, feature_vectors: list[Any], on_demand_features: bool) -> bool:
        """Whether a list holds feature vectors rather than the values of one.

        When every feature of the view is an array, as in a view of only collected features, one vector is a list of lists too.
        It is told apart by its arrays, whose elements are no lists.
        """
        if not feature_vectors or not all(
            isinstance(vector, list) for vector in feature_vectors
        ):
            return False
        columns = (
            self._on_demand_feature_vector_col_name
            if on_demand_features
            else self._untransformed_feature_vector_col_name
        )
        types = {feature.name: feature.type or "" for feature in self._features}
        if not all(types.get(name, "").startswith("array<") for name in columns):
            return True
        return len(feature_vectors) != len(columns) or all(
            len(vector) == len(columns)
            and all(value is None or isinstance(value, list) for value in vector)
            for vector in feature_vectors
        )

    def _validate_input_features(
        self,
        feature_vectors: list[Any] | list[list[Any]] | pd.DataFrame | pl.DataFrame,
        on_demand_features: bool = False,
    ) -> None:
        """Validate if an feature-vector provided contain all required features.

        Parameters:
            feature_vectors: The feature vectors to be converted.
            on_demand_features: Specify if on-demand features provided in the input feature vector.
        """
        required_features = (
            set(self._untransformed_feature_vector_col_name)
            if not on_demand_features
            else set(self._on_demand_feature_vector_col_name)
        )

        if isinstance(feature_vectors, pd.DataFrame) or (
            HAS_POLARS and isinstance(feature_vectors, pl.DataFrame)
        ):
            missing_features = required_features - set(feature_vectors.columns)
            if missing_features:
                raise exceptions.FeatureStoreException(
                    f"The input feature vector is missing the following required features: `{'`, `'.join(missing_features)}`. Please include these features in the feature vector."
                )
        else:
            if isinstance(feature_vectors, list):
                if self._is_batch(feature_vectors, on_demand_features):
                    if any(
                        len(feature_vector) != len(required_features)
                        for feature_vector in feature_vectors
                    ):
                        raise exceptions.FeatureStoreException(
                            f"Input feature vector is missing required features. Please ensure the following features are included: `{'`, `'.join(required_features)}`."
                        )
                else:
                    if len(feature_vectors) != len(required_features):
                        raise exceptions.FeatureStoreException(
                            f"Input feature vector is missing required features. Please ensure the following features are included: '{', '.join(required_features)}'."
                        )

    def _check_feature_vectors_type_and_convert_to_dict(
        self,
        feature_vectors: list[Any] | list[list[Any]] | pd.DataFrame | pl.DataFrame,
        on_demand_features: bool = False,
    ) -> tuple[dict[str, Any], Literal["pandas", "polars", "list"]]:
        """Function that converts an input feature vector into a list of dictionaries.

        Parameters:
            feature_vectors: The feature vectors to be converted.
            on_demand_features: Specify if on-demand features provided in the input feature vector.

        Returns:
            A tuple that contains the feature vector as a dictionary and a string denoting the data type of the input feature vector.

        """
        if isinstance(feature_vectors, pd.DataFrame):
            return_type = "pandas"
            feature_vectors = feature_vectors.apply(
                _histories._hopsworks_list_histories
            ).to_dict(orient="records")

        elif HAS_POLARS and isinstance(feature_vectors, pl.DataFrame):
            return_type = "polars"
            feature_vectors = feature_vectors.to_dicts()

        elif isinstance(feature_vectors, list):
            if self._is_batch(feature_vectors, on_demand_features):
                return_type = "list"
                feature_vectors = [
                    self._get_untransformed_features_map(
                        feature_vector, on_demand_features=on_demand_features
                    )
                    for feature_vector in feature_vectors
                ]

            else:
                return_type = "list"
                feature_vectors = [
                    self._get_untransformed_features_map(
                        feature_vectors, on_demand_features=on_demand_features
                    )
                ]

        else:
            raise exceptions.FeatureStoreException(
                "Unsupported input type for feature vector. Supported types are `List`, `pandas.DataFrame`, `polars.DataFrame`"
            )
        return feature_vectors, return_type

    def _transform(
        self,
        feature_vectors: list[Any] | list[list[Any]] | pd.DataFrame | pl.DataFrame,
        transformation_context: dict[str, Any] = None,
        return_type: Literal["list", "numpy", "pandas", "polars"] = None,
        n_processes: int | None = None,
    ) -> list[Any] | list[list[Any]] | pd.DataFrame | pl.DataFrame:
        """Applies model dependent transformation on the provided feature vector.

        Parameters:
            feature_vectors: The feature vectors to be transformed using attached model-dependent transformations.
            transformation_context: A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution. If no context variables are provided, this parameter defaults to `None`.
            return_type: Defaults to the same type as the input feature vector.
            n_processes: Number of worker processes for executing chained transformation functions.
                Defaults to sequential; pass `2` or more to run independent transformations concurrently.
                Ignored in the Spark engine.

        Returns:
            The transformed feature vector.
        """
        if not self._model_dependent_transformation_functions:
            warnings.warn(
                "Feature view does not have any attached model-dependent transformations. Returning input feature vectors.",
                stacklevel=0,
            )
            return feature_vectors

        feature_vectors, default_return_type = (
            self._check_feature_vectors_type_and_convert_to_dict(
                feature_vectors, on_demand_features=True
            )
        )

        return_type = return_type if return_type else default_return_type

        transformed_rows = []
        # With n_processes <= 1 (the default) this stays sequential; with
        # n_processes > 1 independent transformations in the DAG run
        # concurrently in the shared worker pool.
        for rows, parameters in self._chunks(
            feature_vectors,
            [{}] * len(feature_vectors),
            self._model_dependent_transformation_functions_execution_graph,
        ):
            transformed_rows.extend(
                self._apply_one_kind(
                    transformation_telemetry.KIND_MODEL_DEPENDENT,
                    rows,
                    parameters,
                    transformation_context,
                    n_processes,
                )
            )
        transformed_feature_vectors = self._project(
            transformed_rows, self.transformed_feature_vector_col_name
        )

        if len(transformed_feature_vectors) == 1:
            batch = False
            transformed_feature_vectors = transformed_feature_vectors[0]
        else:
            batch = True

        return self._handle_feature_vector_return_type(
            transformed_feature_vectors,
            batch=batch,
            inference_helper=False,
            return_type=return_type,
            transform=True,
        )

    def _compute_on_demand_features(
        self,
        feature_vectors: list[Any]
        | list[list[Any]]
        | pd.DataFrame
        | pl.DataFrame
        | None = None,
        request_parameters: list[dict[str, Any]] | dict[str, Any] = None,
        transformation_context: dict[str, Any] = None,
        return_type: Literal["list", "numpy", "pandas", "polars"] = None,
        n_processes: int | None = None,
    ) -> list[Any] | list[list[Any]] | pd.DataFrame | pl.DataFrame:
        """Function computes on-demand features present in the feature view.

        Parameters:
            feature_vectors: The feature vector(s) to be transformed.
            request_parameters: Request parameters required by on-demand transformation functions to compute on-demand features present in the feature view.
                These parameters take **highest priority** when resolving feature values - if a key exists in both `request_parameters` and the `feature_vector`, the value from `request_parameters` is used.
            transformation_context: A dictionary mapping variable names to objects that will be provided as contextual information to the transformation function at runtime.
                The `context` variable must be explicitly defined as parameters in the transformation function for these to be accessible during execution. If no context variables are provided, this parameter defaults to `None`.
            return_type: Defaults to the same type as the input feature vector.
            n_processes: Number of worker processes for executing chained on-demand transformation functions.
                Defaults to sequential; pass `2` or more to run independent transformations concurrently.
                Ignored in the Spark engine.

        Returns:
            The feature vector that contains all on-demand features in the feature view.
        """
        if not self._on_demand_transformation_functions:
            warnings.warn(
                "Feature view does not have any on-demand features. Returning input feature vectors.",
                stacklevel=1,
            )
            return feature_vectors

        request_parameters = request_parameters if request_parameters else {}
        if feature_vectors is None:
            # A vector for each set of parameters, when all it needs comes with the request
            feature_vectors = (
                [[] for _ in request_parameters]
                if isinstance(request_parameters, list)
                else []
            )
        # Convert feature vectors to dictionary
        feature_vectors, default_return_type = (
            self._check_feature_vectors_type_and_convert_to_dict(feature_vectors)
        )

        return_type = return_type if return_type else default_return_type

        # Check if all request parameters are provided
        # If request parameter is a dictionary then copy it to list with the same length as that of entires
        request_parameters = (
            [request_parameters] * len(feature_vectors)
            if isinstance(request_parameters, dict)
            else request_parameters
        )
        if len(request_parameters) != len(feature_vectors):
            raise exceptions.TransformationFunctionException(
                "Request Parameters should be a Dictionary, None, empty or have the same length as the feature vectors."
            )
        if feature_vectors:
            self._check_missing_request_parameters(
                features=feature_vectors[0], request_parameters=request_parameters[0]
            )
        on_demand_rows = []
        for rows, parameters in self._chunks(
            feature_vectors,
            request_parameters,
            self._on_demand_transformation_functions_execution_graph,
        ):
            on_demand_rows.extend(
                self._apply_one_kind(
                    transformation_telemetry.KIND_ON_DEMAND,
                    rows,
                    parameters,
                    transformation_context,
                    n_processes,
                )
            )
        on_demand_feature_vectors = self._project(
            on_demand_rows, self._on_demand_feature_vector_col_name
        )

        if len(on_demand_feature_vectors) == 1:
            batch = False
            on_demand_feature_vectors = on_demand_feature_vectors[0]
        else:
            batch = True

        return self._handle_feature_vector_return_type(
            on_demand_feature_vectors,
            batch=batch,
            inference_helper=False,
            return_type=return_type,
            transform=False,
            on_demand_feature=True,
        )

    def _get_untransformed_features_map(
        self, features: list[Any], on_demand_features: bool = False
    ) -> dict[str, Any]:
        """Function that accepts a feature vectors as a list and returns the untransformed features as a dict that maps feature names to their values.

        Parameters:
            features: List of feature vectors.
            on_demand_features: Specify if on-demand features provided in the input feature vector.

        Returns:
            Dictionary mapping features name to values.
        """
        if on_demand_features:
            return dict(
                zip(self._on_demand_feature_vector_col_name, features, strict=False)
            )
        return dict(
            zip(self._untransformed_feature_vector_col_name, features, strict=False)
        )

    def _handle_feature_vector_return_type(
        self,
        feature_vectorz: list[Any]
        | list[list[Any]]
        | dict[str, Any]
        | list[dict[str, Any]],
        batch: bool,
        inference_helper: bool,
        return_type: Literal["list", "dict", "numpy", "pandas", "polars"],
        transform: bool = False,
        on_demand_feature: bool = False,
        logging_meta_data: dict[str, Any] | None = None,
    ) -> (
        pd.DataFrame
        | pl.DataFrame
        | np.ndarray
        | list[Any]
        | list[list[Any]]
        | dict[str, Any]
        | list[dict[str, Any]]
    ):
        if transform:
            column_names = self.transformed_feature_vector_col_name
        else:
            if on_demand_feature:
                column_names = self._on_demand_feature_vector_col_name
            else:
                column_names = self._untransformed_feature_vector_col_name

        # Only get-feature-vector and get-feature-vectors can return list or numpy
        if return_type.lower() == "list" and not inference_helper:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Returning feature vector as value list")
            feature_vector = feature_vectorz
        elif return_type.lower() == "numpy" and not inference_helper:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Returning feature vector as numpy array")
            if not HAS_NUMPY:
                raise ModuleNotFoundError(numpy_not_installed_message)
            feature_vector = self._to_numpy(feature_vectorz, batch)
        # Only inference helper can return dict
        elif return_type.lower() == "dict" and inference_helper:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Returning feature vector as dictionary")
            feature_vector = feature_vectorz
        # Both can return pandas and polars
        elif return_type.lower() == "pandas":
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Returning feature vector as pandas dataframe")
            if batch and inference_helper:
                feature_vector = pd.DataFrame(feature_vectorz)
            elif inference_helper:
                feature_vector = pd.DataFrame([feature_vectorz])
            elif batch:
                feature_vector = pd.DataFrame(feature_vectorz, columns=column_names)
            else:
                # An empty online lookup makes _assemble_feature_vector return None
                # (the batch path filters those out before this point, the single
                # path does not). Emit a single all-missing row matching the column
                # schema instead of letting pandas raise a cryptic shape error
                # (None has width 1, the schema has width len(column_names)).
                row = (
                    [None] * len(column_names)
                    if feature_vectorz is None
                    else feature_vectorz
                )
                feature_vector = pd.DataFrame([row], columns=column_names)
        elif return_type.lower() == "polars":
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Returning feature vector as polars dataframe")
            if not HAS_POLARS:
                raise ModuleNotFoundError(polars_not_installed_message)
            # Same empty-lookup guard as the pandas single-vector path above.
            if not batch and feature_vectorz is None:
                rows = [[None] * len(column_names)]
            else:
                rows = feature_vectorz if batch else [feature_vectorz]
            # Not strict: the REST server writes a whole-number double inside an array without a fraction, so a column of doubles can hold ints.
            feature_vector = pl.DataFrame(
                rows,
                schema=column_names if not inference_helper else None,
                orient="row",
                strict=False,
            )
        else:
            raise ValueError(
                f"""Unknown return type. Supported return types are {"'list', 'numpy'" if not inference_helper else "'dict'"}, 'polars' and 'pandas''"""
            )
        if logging_meta_data:
            extended_type = _create_extended_type(type(feature_vector))
            feature_vector = extended_type(feature_vector)
            feature_vector.hopsworks_logging_metadata = logging_meta_data
        return feature_vector

    @staticmethod
    def _to_numpy(vectors: list[Any] | None, batch: bool) -> np.ndarray:
        """The vectors as an array, with a collected feature as one element of it.

        NumPy would read the list of structs as further dimensions, and refuses lists of different lengths.
        """
        rows = (vectors if batch else [vectors]) if vectors is not None else []
        if not any(
            isinstance(value, list) and (not value or isinstance(value[0], dict))
            for row in rows
            for value in row or []
        ):
            return np.array(vectors)
        array = np.empty((len(rows), len(rows[0])), dtype=object)
        for i, row in enumerate(rows):
            for j, value in enumerate(row):
                array[i, j] = value
        return array if batch else array[0]

    def _scan_vectors(
        self,
        entry: dict[str, Any],
        limit: int | None = None,
        return_type: Literal["list", "pandas", "polars"] = "pandas",
        force_rest_client: bool = False,
        force_sql_client: bool = False,
    ) -> pd.DataFrame | pl.DataFrame | list[dict[str, Any]]:
        """Return the most-recent rows of an entity.

        Unlike `get_feature_vector`, which folds the collected rows into one array-typed
        feature, `scan_vectors` returns the rows themselves (up to the feature view's collect
        N, or `limit` if smaller), newest-first.
        A feature view without history features returns a feature vector per row of its root
        feature group instead, through the REST client only.

        Parameters:
            entry: Entity-key values, e.g. {"user_id": 123}.
            limit: Cap on the number of rows returned, optional for a collect.
            return_type: "pandas", "polars", or "list" (list of row dicts).
            force_rest_client: Force the REST online client.
            force_sql_client: Force the SQL online client.

        Returns:
            The rows in the requested format.
        """
        if limit is not None and (
            isinstance(limit, bool) or not isinstance(limit, int) or limit < 1
        ):
            raise ValueError(
                f"limit must be a positive integer or None, got {limit!r}."
            )
        online_client_choice = self._which_client_and_ensure_initialised(
            force_rest_client=force_rest_client, force_sql_client=force_sql_client
        )
        if online_client_choice == self.DEFAULT_REST_CLIENT:
            # RonSQL statements serve collects, aggregations and nested joins only
            rows = (
                self._scan_rows_ronsql(entry, limit=limit)
                if self._get_ronsql_statements()
                else self._scan_rows_feature_view(entry, limit=limit)
            )
        else:
            rows = self.sql_client._get_scan_rows(entry, limit=limit)
        if return_type == "pandas":
            return pd.DataFrame(rows)
        if return_type == "polars":
            if not HAS_POLARS:
                raise exceptions.FeatureStoreException(
                    "polars is not installed; use return_type='pandas' or 'list'."
                )
            return pl.DataFrame(rows, infer_schema_length=None)
        return rows

    def _overlay_ronsql_collect(
        self,
        serving_vector: dict[str, Any],
        entry: dict[str, Any],
        skip: frozenset[int] = frozenset(),
        deadline: float | None = None,
    ) -> dict[str, Any]:
        """Overlay the collect feature group's features with folded rows fetched via RonSQL.

        For a collect feature view served by the REST client, the /feature_store point
        read returns nothing usable for the collect feature group (its full primary key
        includes the order column, which is not a serving key).
        This fetches the entity's most-recent rows through /ronsql and folds them,
        newest-first, into the single array<struct<...>> feature of the collect feature
        group (v2 Design Contract C1): a list of per-row dicts, entity-key columns
        excluded (they keep their scalar values in the vector).
        Statements from a backend predating the collapsed schema fold each column into
        its own list instead, with nulls preserved so the lists stay row-aligned.
        No-op for feature views without a collect RonSQL statement.
        All fetches run concurrently on the shared pool: the vector's overlay latency
        is the slowest single round trip, not their sum.
        Consistency contract: each request is its own committed read, so a vector
        assembled from several statements (or snowflake chains) can observe the
        stores at slightly different moments; there is no cross-request snapshot,
        unlike the SQL client's single-statement subtree reads.

        Parameters:
            serving_vector: The feature-name-to-value dict from the point read.
            entry: Entity-key values used to look up the collect rows.
            skip: The indexes of the statements already served, which are not fetched again.
            deadline: The monotonic time by which the fetches must finish, or None for no deadline.

        Returns:
            The serving vector with the collect feature filled in.
        """
        return self._finish_ronsql_overlay(
            serving_vector,
            entry,
            self._begin_ronsql_overlay(entry, skip=skip, deadline=deadline),
            deadline=deadline,
        )

    def _overlay_specs(
        self, skip: frozenset[int] = frozenset()
    ) -> list[tuple[Any, str | None]]:
        """The (statement, template) fetches serving one entry's overlays.

        A snowflake statement contributes one fetch per chain template, everything else one fetch.
        """
        specs: list[tuple[Any, str | None]] = []
        for statement in self._get_ronsql_statements():
            if statement.prepared_statement_index in skip:
                continue
            if getattr(statement, "snowflake_template", None):
                # snowflake nested subtree (FSTORE-2060): one chain template per
                # nested join (or one combined statement for all-INNER subtrees);
                # each returns at most one joined row whose columns are already
                # aliased to the prefixed feature-view names. Zero rows = a hop
                # miss, that chain's features stay missing while other chains'
                # features are unaffected (LEFT reachability).
                specs.extend(
                    (statement, template)
                    for template in self._snowflake_statement_templates(statement)
                )
            else:
                specs.append((statement, None))
        return specs

    def _begin_ronsql_overlay(
        self,
        entry: dict[str, Any],
        skip: frozenset[int] = frozenset(),
        deadline: float | None = None,
    ) -> list[tuple[tuple, concurrent.futures.Future]]:
        """Submit one entry's overlay fetches to the shared pool.

        Returns (spec, future) pairs in deterministic apply order. The caller can
        run the base point read while these are in flight and then apply them with
        `_finish_ronsql_overlay`.
        """
        specs = [
            spec
            for spec in self._overlay_specs(skip)
            if self._has_entity_keys(spec[0], entry)
        ]
        if not specs:
            return []
        now = datetime.now(timezone.utc)
        pool = self._ronsql_pool()
        return [
            (
                spec,
                pool.submit(
                    self._execute_ronsql_statement,
                    spec[0],
                    entry,
                    template=spec[1],
                    now=now,
                    deadline=deadline,
                ),
            )
            for spec in specs
        ]

    def _finish_ronsql_overlay(
        self,
        serving_vector: dict[str, Any],
        entry: dict[str, Any],
        pairs: list[tuple[tuple, concurrent.futures.Future]],
        deadline: float | None = None,
    ) -> dict[str, Any]:
        """Await the submitted overlay fetches and apply them in spec order."""
        if not pairs:
            return serving_vector
        try:
            outcomes = [
                (
                    spec,
                    future.result(timeout=online_store_sql_engine._time_left(deadline)),
                )
                for spec, future in pairs
            ]
        except concurrent.futures.TimeoutError:
            # Before Python 3.11 the futures' TimeoutError is not the builtin one.
            self._cancel_ronsql_overlay(pairs)
            raise TimeoutError(
                "Online feature read took longer than its timeout"
            ) from None
        except BaseException:
            self._cancel_ronsql_overlay(pairs)
            raise
        return self._apply_overlay_outcomes(serving_vector, entry, outcomes)

    def _apply_overlay_outcomes(
        self,
        serving_vector: dict[str, Any],
        entry: dict[str, Any],
        outcomes: list[tuple[tuple[Any, str | None], list[dict[str, Any]]]],
    ) -> dict[str, Any]:
        """Apply fetched overlay rows to the vector."""
        for (statement, _), rows in outcomes:
            if getattr(statement, "snowflake_template", None):
                if rows:
                    serving_vector.update(self._decode_features(rows[0]))
                else:
                    self._drop_unmatched_root(serving_vector, statement)
                continue
            serving_vector.update(
                self._history_keys(statement, self._history_key_names(statement), entry)
            )
            if statement.collect_n is not None:
                self._fold_collect_feature(
                    serving_vector, statement, self._sort_collect_rows(rows, statement)
                )
            elif rows:
                # pushdown aggregation: one row of scalar outputs per entity, feature
                # names carry the statement's feature-group prefix like any feature
                prefix = statement.prefix or ""
                serving_vector.update(
                    self._decode_features(
                        self._divide_averages(
                            {prefix + name: value for name, value in rows[0].items()},
                            statement,
                        )
                    )
                )
        return serving_vector

    @staticmethod
    def _drop_unmatched_root(serving_vector: dict[str, Any], statement) -> None:
        """Remove the root's own features of an all-INNER nested join that has no row for the entity.

        The point read returns them, while the joined statement of the SQL client returns nothing.
        """
        for name in getattr(statement, "snowflake_root_features", None) or []:
            serving_vector.pop(name, None)

    def _history_key_names(self, statement) -> dict[str, str]:
        """The entity keys of a history by the names the feature view can select them by.

        Without a prefix the name can be that of another feature group's feature, so only a key the view selects from this one is included.
        """
        prefix = statement.prefix or ""
        features = getattr(self, "_features", None)
        return {
            prefix + param.name: param.name
            for param in statement.prepared_statement_parameters
            if prefix
            or entity_key._selects(features, statement.feature_group_id, param.name)
        }

    def _history_keys(
        self, statement, names: dict[str, str], entry: dict[str, Any]
    ) -> dict[str, Any]:
        return {
            name: entity_key._feature_value(
                self._entry_value(entry, key, statement),
                self._ronsql_feature_type(statement, key),
            )
            for name, key in names.items()
        }

    @staticmethod
    def _divide_averages(row: dict[str, Any], statement) -> dict[str, Any]:
        """The averages of integers, which RonSQL rounds to four decimals, from the sum and the count it returns instead.

        The sum has the name of the average, and the count that of the output's position.
        """
        prefix = statement.prefix or ""
        for i, name in enumerate(
            getattr(statement, "aggregate_feature_names", None) or []
        ):
            count = row.pop(f"{prefix}hopsworks_count_{i}", None)
            if count:
                row[name] = row[name] / count
        return row

    def _decode_features(self, row: dict[str, Any]) -> dict[str, Any]:
        """The dates, binaries, floats and decimals of a RonSQL row as the point read returns them.

        Timestamps are converted with those of the point read, by the return value handlers.
        """
        types = {
            feature.name: feature.type
            for feature in getattr(self, "_features", None) or []
            if feature.name in row
            and feature.type
            and feature.type.split("(")[0]
            in ("date", "binary", "float", "double", "decimal")
        }
        return {
            name: self._decode_collect_field(value, types.get(name))
            for name, value in row.items()
        }

    @staticmethod
    def _snowflake_statement_templates(statement) -> list[str]:
        """The statement's snowflake templates, tolerating older single-field backends."""
        templates = getattr(statement, "snowflake_templates", None)
        if templates:
            return templates
        return [statement.query_ronsql] if statement.query_ronsql else []

    @staticmethod
    def _cancel_ronsql_overlay(
        pairs: list[tuple[tuple, concurrent.futures.Future]],
    ) -> None:
        """Best-effort cancellation of submitted overlay fetches.

        Queued tasks are cancelled outright; already-running ones finish on the
        pool and their results are discarded.
        """
        for _, future in pairs:
            future.cancel()

    def _fold_collect_feature(
        self, serving_vector: dict[str, Any], statement, rows: list[dict[str, Any]]
    ) -> None:
        """Fold sorted collect rows into the statement's array-of-structs feature.

        Entity-key columns are excluded from the per-row structs (they keep their scalar
        values in the vector).
        Struct field values decode per the persisted `array<struct<name:type,...>>`
        schema: the REST wire carries timestamps/dates as strings, decimals
        as JSON numbers, and binary as base64, while the SQL client and the offline
        engines return native values.
        Statements from a backend predating the collapsed schema fold each column into
        its own list instead, with nulls preserved so the lists stay row-aligned.
        """
        entity_keys = {param.name for param in statement.prepared_statement_parameters}
        if statement.collect_feature_name is not None:
            collect_name = (statement.prefix or "") + statement.collect_feature_name
            field_types = self._collect_struct_field_types(collect_name)
            serving_vector[collect_name] = [
                {
                    col: self._decode_collect_field(val, field_types.get(col))
                    for col, val in row.items()
                    if col not in entity_keys
                }
                for row in rows
            ]
        else:
            collect_feature_names = (
                self.rest_client_engine._feature_names_per_fg_id.get(
                    statement.feature_group_id, []
                )
            )
            for name in collect_feature_names:
                if name in entity_keys:
                    continue
                serving_vector[name] = [row.get(name) for row in rows]

    def _collect_struct_field_types(self, collect_name: str) -> dict[str, str]:
        """Field name -> type of a collect feature's `array<struct<...>>` schema."""
        for feature in getattr(self, "_features", None) or []:
            if feature.name != collect_name:
                continue
            type_str = (feature.type or "").strip().lower()
            if not (type_str.startswith("array<struct<") and type_str.endswith(">>")):
                return {}
            fields: dict[str, str] = {}
            body = type_str[len("array<struct<") : -2]
            depth = 0
            part = []
            parts = []
            for char in body:
                if char in "<(":
                    depth += 1
                elif char in ">)":
                    depth -= 1
                if char == "," and depth == 0:
                    parts.append("".join(part))
                    part = []
                else:
                    part.append(char)
            if part:
                parts.append("".join(part))
            for entry in parts:
                name, _, field_type = entry.partition(":")
                if name:
                    fields[name.strip()] = field_type.strip()
            return fields
        return {}

    @staticmethod
    def _decode_collect_field(value: Any, field_type: str | None) -> Any:
        """Decode one REST-wire struct field value to its schema type."""
        if value is None or not field_type:
            return value
        base = field_type.split("(")[0]
        try:
            if base in ("timestamp", "datetime") and isinstance(value, str):
                return datetime.fromisoformat(value.replace(" ", "T"))
            if base == "date" and isinstance(value, str):
                return date.fromisoformat(value[:10])
            if base == "boolean" and type(value) is int:
                return bool(value)
            if base == "decimal" and isinstance(value, (int, float, str)):
                number = decimal.Decimal(str(value))
                if "(" not in field_type:
                    return number
                # JSON drops the trailing zeros of the scale.
                scale = int(field_type.rstrip(")").partition(",")[2] or 0)
                return number.quantize(
                    decimal.Decimal(1).scaleb(-scale), context=_DECIMALS
                )
            if base == "binary" and isinstance(value, str):
                return b64decode(value)
            # RonSQL prints a whole-number float without a fraction
            if base in ("float", "double") and type(value) is int:
                return float(value)
        except (ValueError, decimal.InvalidOperation):
            return value
        return value

    def _scan_rows_ronsql(
        self, entry: dict[str, Any], limit: int | None = None
    ) -> list[dict[str, Any]]:
        """Serve a collect scan through RonSQL against the RDRS /ronsql endpoint.

        The backend generates a RonSQL statement template per collect feature view, a CTE with `ORDER BY <order_col> DESC LIMIT N`, which RonDB runs as an ordered index scan that stops at the limit.

        Parameters:
            entry: Entity-key values, e.g. {"user_id": 123}.
            limit: Optional client-side narrowing cap; never widens beyond the collect N.

        Returns:
            The most recent rows in the collect's order, as a list of row dictionaries.
        """
        statements = [
            s for s in self._get_ronsql_statements() if s.collect_n is not None
        ]
        if len(statements) > 1:
            # a flat row list over several collect sources is ambiguous, and a
            # global limit would silently drop later sources; the SQL client
            # refuses identically
            raise exceptions.FeatureStoreException(
                "scan_vectors is ambiguous for a feature view with multiple "
                "collect feature groups; read each feature group's rows "
                "directly, or use get_feature_vector for the folded features."
            )
        if not statements:
            raise exceptions.FeatureStoreException(
                "scan_vectors cannot read a feature view that has aggregations or nested "
                "joins but no collect feature group."
            )
        statement = statements[0]
        rows = self._sort_collect_rows(
            self._execute_ronsql_statement(statement, entry), statement
        )
        if limit is not None:
            # the limit keeps the most recent rows in either order
            rows = (
                rows[-limit:]
                if getattr(statement, "collect_ascending", False)
                else rows[:limit]
            )
        return self._decode_scan_rows(rows, statement)

    def _scan_rows_feature_view(
        self, entry: dict[str, Any], limit: int | None
    ) -> list[dict[str, Any]]:
        """Serve the feature vectors of an entity's most recent root feature group rows through the RDRS /feature_store_scan endpoint.

        One request reads the rows from the primary key index and joins the other feature groups to them, so no SQL statement is involved.

        Parameters:
            entry: Entity-key values, e.g. {"card_id": 123}.
            limit: Maximum number of rows.

        Returns:
            The untransformed features of each row, newest first.
        """
        if limit is None:
            raise ValueError(
                "scan_vectors needs a limit for a feature view without a collect feature group."
            )
        if self._skip_fg_ids:
            raise exceptions.FeatureStoreException(
                "scan_vectors cannot read a feature view with embedding features."
            )
        if self._is_filtered(self._query):
            raise exceptions.FeatureStoreException(
                "scan_vectors does not apply the filters of a feature view without a "
                "collect feature group, so it would return rows that they exclude."
            )
        root = self._root_feature_group
        key_columns = [feature.name for feature in root.columns if feature.primary]
        if len(key_columns) < 2 or key_columns[-1] != root.event_time:
            raise exceptions.FeatureStoreException(
                f"Feature group {root.name} keeps no history per entity in the online "
                "store: scan_vectors requires a primary key that ends in the event time, "
                f"after the entity key columns. Found ({', '.join(key_columns)})."
            )
        entity_values = []
        for name in key_columns[:-1]:
            value = self._root_entry_value(entry, name)
            if value is None:
                raise exceptions.FeatureStoreException(
                    f"Missing entity key '{name}' in the serving keys of scan_vectors."
                )
            entity_values.append(value)
        try:
            rows = self.rest_client_engine._scan_feature_vectors(
                key_columns, entity_values, limit
            )
        except exceptions.RestAPIError as err:
            body = getattr(getattr(err, "response", None), "text", "") or ""
            if "Index does not exist" not in body:
                raise
            raise exceptions.FeatureStoreException(
                f"The online table of feature group {root.name} has a hash-only primary "
                "key, which scan_vectors cannot read in order. Create the feature group "
                "with OnlineConfig(primary_key_index_type='ORDERED')."
            ) from err
        return [
            {
                name: row.get(name)
                for name in self._untransformed_feature_vector_col_name
            }
            for row in (
                self._apply_return_value_handlers(row, client=self.DEFAULT_REST_CLIENT)
                for row in rows
            )
        ]

    @classmethod
    def _is_filtered(cls, query) -> bool:
        return query._filter is not None or any(
            cls._is_filtered(join.query) for join in query._joins
        )

    def _root_entry_value(self, entry: dict[str, Any], name: str) -> Any:
        for sk in self._serving_keys:
            if (
                sk.join_index == 0
                and sk.feature_name == name
                and sk.required_serving_key in entry
            ):
                return entry[sk.required_serving_key]
        return entry.get(name)

    def _execute_ronsql_statement(
        self,
        statement,
        entry: dict[str, Any],
        template: str | None = None,
        now: datetime | None = None,
        deadline: float | None = None,
    ) -> list[dict[str, Any]]:
        """Substitute the entity keys into a RonSQL template and execute it via /ronsql.

        The template defaults to the statement's query_ronsql; snowflake statements
        pass each of their chain templates explicitly. `now` is the read's shared UTC
        reference for window bounds.
        """
        query = self._substitute_ronsql_template(
            statement, entry, template=template, now=now
        )
        return online_store_rest_client_api.OnlineStoreRestClientApi()._execute_ronsql(
            query,
            statement.ronsql_database,
            timeout=online_store_sql_engine._time_left(deadline),
        )

    def _overlay_ronsql_collect_batch(
        self, results: list[dict[str, Any]], entries: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Overlay collect/aggregate features onto a batch of point-read results.

        Two waves on the shared pool. First the grouped `IN (...) GROUP BY`
        statements (aggregations and snowflake subtrees): their chunks all run
        concurrently. Then one flat wave of per-entry fetches for whatever the
        grouped wave did not cover — every (entry, statement, template) round trip
        overlaps instead of multiplying into entries x statements sequential calls.
        """
        return self._finish_overlay_ronsql_collect_batch(
            self._begin_overlay_ronsql_collect_batch(entries), results, entries
        )

    def _begin_overlay_ronsql_collect_batch(
        self, entries: list[dict[str, Any]], deadline: float | None = None
    ) -> dict[str, Any]:
        """Prepare and SUBMIT the grouped RonSQL wave without awaiting it.

        The grouped chunks execute on the shared pool while the caller performs
        the base `/batch_feature_store` read, so the two overlap instead of
        running in series. Submission happens on the caller
        thread, never from a pool task, preserving the nested-pool safety rule.
        Returns the handle `_finish_overlay_ronsql_collect_batch` consumes.
        """
        if len(entries) <= 1:
            return {"inline": True}
        now = datetime.now(timezone.utc)
        contexts, tasks = self._build_batch_aggregate_tasks(entries)
        finish = (
            self._start_ronsql_tasks(
                lambda task: self._run_batch_chunk(task, now, deadline), tasks
            )
            if tasks
            else None
        )
        return {
            "inline": False,
            "now": now,
            "contexts": contexts,
            "tasks": tasks,
            "finish": finish,
        }

    def _finish_overlay_ronsql_collect_batch(
        self,
        begun: dict[str, Any],
        results: list[dict[str, Any]],
        entries: list[dict[str, Any]],
        deadline: float | None = None,
    ) -> list[dict[str, Any]]:
        """Await the grouped wave, then run the per-entry wave for what it missed."""
        if begun["inline"]:
            return [
                self._overlay_ronsql_collect(result, entry, deadline=deadline)
                for result, entry in zip(results, entries, strict=True)
            ]
        raw = begun["finish"](deadline) if begun["finish"] is not None else []
        covered = self._apply_batch_aggregate_results(
            begun["contexts"], begun["tasks"], raw, results, entries
        )
        # the grouped wave's clock, so every window of the batch has the same bound
        now = begun["now"]
        tasks: list[tuple[int, tuple[Any, str | None]]] = []
        for idx in range(len(entries)):
            for spec in self._overlay_specs(covered.get(idx, frozenset())):
                if self._has_entity_keys(spec[0], entries[idx]):
                    tasks.append((idx, spec))
        if not tasks:
            return results
        raw = self._run_ronsql_tasks(
            lambda task: self._execute_ronsql_statement(
                task[1][0],
                entries[task[0]],
                template=task[1][1],
                now=now,
                deadline=deadline,
            ),
            tasks,
            deadline=deadline,
        )
        outcomes_by_entry: dict[int, list] = {}
        for (idx, spec), rows in zip(tasks, raw, strict=True):
            outcomes_by_entry.setdefault(idx, []).append((spec, rows))
        for idx, outcomes in outcomes_by_entry.items():
            self._apply_overlay_outcomes(results[idx], entries[idx], outcomes)
        return results

    def _overlay_batch_aggregates(
        self, results: list[dict[str, Any]], entries: list[dict[str, Any]]
    ) -> dict[int, frozenset[int]]:
        """Serve batchable grouped statements in one step: build, run, apply.

        The batch path proper splits this into `_begin_overlay_ronsql_collect_batch`
        (submit) and `_finish_overlay_ronsql_collect_batch` (await + apply) so the
        grouped wave overlaps the base read.
        """
        now = datetime.now(timezone.utc)
        contexts, tasks = self._build_batch_aggregate_tasks(entries)
        raw = (
            self._run_ronsql_tasks(lambda task: self._run_batch_chunk(task, now), tasks)
            if tasks
            else []
        )
        return self._apply_batch_aggregate_results(
            contexts, tasks, raw, results, entries
        )

    def _build_batch_aggregate_tasks(
        self, entries: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], str, list[str]]]]:
        """Prepare the grouped-statement contexts and (context, template, chunk) tasks.

        The batch template is keyed `... WHERE key IN (...) GROUP BY key`. The IN
        list is deduplicated (one literal serves every entry sharing the key value)
        and chunked by count and by literal bytes; all (statement, template, chunk)
        round trips run concurrently on the shared pool.
        """
        contexts: list[dict[str, Any]] = []
        tasks: list[tuple[dict[str, Any], str, list[str]]] = []
        for statement in self._get_ronsql_batch_statements():
            if len(statement.prepared_statement_parameters) != 1:
                continue
            key_name = statement.prepared_statement_parameters[0].name
            feature_type = self._ronsql_feature_type(statement, key_name)
            indices_by_key: dict[Any, list[int]] = {}
            # for a key of unknown type, which a row can spell differently
            indices_by_literal: dict[str, list[int]] = {}
            # also for a key of unknown type: the entries keyed by their text, so a row
            # returned as "7" finds an entry that asked for 7, and the other way round
            indices_by_text: dict[str, list[int]] = {}
            for idx, entry in enumerate(entries):
                value = self._entry_value(entry, key_name, statement)
                if value is None:
                    continue
                indices = indices_by_key.setdefault(
                    self._entity_key(value, feature_type), []
                )
                if not indices:
                    literal = self._ronsql_literal(value, feature_type)
                    indices_by_literal[literal] = indices
                indices.append(idx)
                if not feature_type:
                    indices_by_text.setdefault(str(value), []).append(idx)
            snowflake = bool(getattr(statement, "snowflake_template", None))
            context = {
                "statement": statement,
                "key_name": key_name,
                "snowflake": snowflake,
                "prefix": "" if snowflake else (statement.prefix or ""),
                "feature_type": feature_type,
                "indices_by_key": indices_by_key,
                "indices_by_literal": indices_by_literal,
                "indices_by_text": indices_by_text,
                "rows": [],
            }
            contexts.append(context)
            templates = (
                self._snowflake_statement_templates(statement)
                if snowflake
                else [statement.query_ronsql]
            )
            for template in templates:
                for chunk in self._chunk_ronsql_literals(list(indices_by_literal)):
                    tasks.append((context, template, chunk))
        return contexts, tasks

    def _apply_batch_aggregate_results(
        self,
        contexts: list[dict[str, Any]],
        tasks: list[tuple[dict[str, Any], str, list[str]]],
        raw: list,
        results: list[dict[str, Any]],
        entries: list[dict[str, Any]],
    ) -> dict[int, frozenset[int]]:
        """Map grouped rows back to entries and compute per-entry coverage.

        Returned rows are mapped back to entries by the entity-key value, with the
        statement's prefix applied to aggregation output names (snowflake outputs
        arrive already aliased to their prefixed feature-view names).
        Returns per-entry coverage: the indexes of the statements served for
        each entry index, which the per-entry pass then skips. An aggregation entry
        missing from the grouped result has NO rows in its window (GROUP BY omits
        it): its exact empty-window row is synthesized from the statement's
        `aggregate_feature_names` (count outputs 0, every other function NULL) —
        the values the per-entry single statement would compute — so a sparse batch
        sends no per-entry retries. Only a statement from an
        old backend without `aggregate_feature_names` still reruns its misses
        through the per-entry pass. Snowflake misses are legitimate hop misses (the
        per-entry chain would miss identically), so snowflake statements cover
        every entry.
        Consistency contract: every chunk is a separate committed read; a large
        batch can observe different versions of the same tables across chunks (no
        cross-chunk snapshot), which matches online-serving expectations but
        differs from a single SQL batch statement.
        """
        if not contexts:
            return {}
        for (context, _, _), rows in zip(tasks, raw, strict=True):
            context["rows"].extend(rows)
        covered: dict[int, frozenset[int]] = {}
        covered_sets: dict[int, set[int]] = {}
        for context in contexts:
            statement = context["statement"]
            key_name = context["key_name"]
            prefix = context["prefix"]
            indices_by_key = context["indices_by_key"]
            keyed = {idx for indices in indices_by_key.values() for idx in indices}
            row_hits: set[int] = set()
            unclaimed = False
            hit_texts: set[str] = set()
            for row in context["rows"]:
                row_value = row.get(key_name)
                # A key of unknown type can be spelled several ways in one batch (7 and
                # "7", a datetime and its string): the row belongs to every entry whose
                # spelling it matches, not only the first lookup that hits.
                indices = set(
                    indices_by_key.get(
                        self._entity_key(row_value, context["feature_type"])
                    )
                    or []
                )
                indices.update(indices_by_key.get(str(row_value)) or [])
                indices.update(context["indices_by_text"].get(str(row_value), []))
                if row_value is not None:
                    indices.update(
                        context["indices_by_literal"].get(
                            self._ronsql_literal(row_value), []
                        )
                    )
                if isinstance(row_value, str):
                    unclaimed = unclaimed or not indices
                    hit_texts.add(row_value.casefold())
                if not indices:
                    continue
                features = self._decode_features(
                    self._divide_averages(
                        {
                            prefix + name: val
                            for name, val in row.items()
                            if name != key_name
                        },
                        statement,
                    )
                )
                for idx in sorted(indices):
                    row_hits.add(idx)
                    results[idx].update(features)
            key = statement.prepared_statement_index
            aggregate_names = getattr(statement, "aggregate_feature_names", None) or []
            history_keys = (
                {} if context["snowflake"] else self._history_key_names(statement)
            )
            for idx in sorted(keyed):
                if idx not in row_hits and (
                    unclaimed
                    or str(
                        self._entry_value(entries[idx], key_name, statement)
                    ).casefold()
                    in hit_texts
                ):
                    # The collation of a string key can equate spellings that differ here, such as 'abc' and 'ABC'.
                    # The per-entry pass asks for this entry alone, so its answer needs no matching.
                    continue
                if not context["snowflake"]:
                    results[idx].update(
                        self._history_keys(statement, history_keys, entries[idx])
                    )
                elif idx not in row_hits:
                    self._drop_unmatched_root(results[idx], statement)
                if context["snowflake"] or idx in row_hits:
                    covered_sets.setdefault(idx, set()).add(key)
                elif aggregate_names:
                    # no rows in this entry's window: synthesize the exact
                    # empty-window row instead of a per-entry retry
                    for name in aggregate_names:
                        default = (
                            0
                            if name == prefix + "count" or name.endswith("_count")
                            else None
                        )
                        # with allow_missing the base read already holds the name, as None
                        if results[idx].get(name) is None:
                            results[idx][name] = default
                    covered_sets.setdefault(idx, set()).add(key)
        for idx, keys in covered_sets.items():
            covered[idx] = frozenset(keys)
        return covered

    def _run_batch_chunk(
        self,
        task: tuple[dict[str, Any], str, list[str]],
        now: datetime,
        deadline: float | None = None,
    ) -> list[dict[str, Any]]:
        """Execute one grouped chunk."""
        context, template, chunk = task
        statement = context["statement"]
        query = self._substitute_ronsql_batch_literals(
            statement, template, ", ".join(chunk), now=now
        )
        return online_store_rest_client_api.OnlineStoreRestClientApi()._execute_ronsql(
            query,
            statement.ronsql_database,
            timeout=online_store_sql_engine._time_left(deadline),
        )

    @classmethod
    def _chunk_ronsql_literals(cls, literals: list[str]) -> list[list[str]]:
        """Chunk IN-list literals by count and by accumulated bytes.

        The count cap keeps result sets and data-node work bounded; the byte cap
        keeps statement size predictable when keys are long strings.
        """
        chunks: list[list[str]] = []
        current: list[str] = []
        size = 0
        for literal in literals:
            # the statement travels as UTF-8, so a non-ASCII key costs several bytes a character
            literal_bytes = len(literal.encode("utf-8"))
            if current and (
                len(current) >= cls._RONSQL_IN_CHUNK
                or size + literal_bytes > cls._RONSQL_IN_MAX_BYTES
            ):
                chunks.append(current)
                current = []
                size = 0
            current.append(literal)
            size += literal_bytes + 2
        if current:
            chunks.append(current)
        return chunks

    def _substitute_ronsql_batch_template(
        self,
        statement,
        entries: list[dict[str, Any]],
        template: str | None = None,
        now: datetime | None = None,
    ) -> str:
        """Substitute a batch's entity-key values into a grouped `IN (?)` template.

        The single `?` inside `IN (?)` expands to the batch's typed key literals; the
        optional trailing window `?` resolves client-side as now - window, matching the
        single-entity substitution.
        """
        key_name = statement.prepared_statement_parameters[0].name
        feature_type = self._ronsql_feature_type(statement, key_name)
        literals = []
        for entry in entries:
            value = self._entry_value(entry, key_name)
            if value is None:
                raise exceptions.FeatureStoreException(
                    f"Missing entity key '{key_name}' in a batch entry for RonSQL."
                )
            literals.append(self._ronsql_literal(value, feature_type))
        return self._substitute_ronsql_batch_literals(
            statement,
            template or statement.query_ronsql,
            ", ".join(literals),
            now=now,
        )

    def _substitute_ronsql_batch_literals(
        self, statement, template: str, in_literals: str, now: datetime | None = None
    ) -> str:
        """Substitute pre-rendered IN literals (and the window bound) into a template."""
        parts = self._split_ronsql_placeholders(template)
        expected = 1 + (
            1 if getattr(statement, "aggregate_window", None) is not None else 0
        )
        if len(parts) - 1 != expected:
            raise exceptions.FeatureStoreException(
                f"The batch RonSQL template for feature group "
                f"{statement.feature_group_id} carries {len(parts) - 1} placeholders "
                f"where {expected} were expected; refusing to substitute."
            )
        substitutions = [in_literals]
        if getattr(statement, "aggregate_window", None) is not None:
            substitutions.append(
                self._ronsql_literal(self._ronsql_window_bound(statement, now))
            )
        pieces = [parts[0]]
        for literal, part in zip(substitutions, parts[1:], strict=True):
            pieces.append(literal)
            pieces.append(part)
        return "".join(pieces)

    @staticmethod
    def _ronsql_window_bound(statement, now: datetime | None) -> datetime:
        """The aggregation window's lower bound from the read's shared UTC reference.

        Both the RonSQL substitution and the SQL client's MySQL bind resolve the
        window from ONE client-computed UTC now, microseconds preserved (offline
        training anchors windows at exact microsecond precision, so the online
        bound must not silently truncate), keeping the two serving paths on one clock.
        """
        reference = now or datetime.now(timezone.utc)
        return reference - timedelta(seconds=statement.aggregate_window)

    def _entry_value(self, entry: dict[str, Any], name: str, statement=None) -> Any:
        """An entity-key value from an entry, or None when the entry does not carry the key.

        Feature groups can share a primary-key name, so the name alone does not say which field of the entry holds the key.
        The serving key of the statement's join does; the name itself is the fallback, as in the SQL client.
        """
        sk = self._statement_serving_key(statement, name)
        if sk is not None and sk.required_serving_key in entry:
            return entry[sk.required_serving_key]
        return entry.get(name)

    def _statement_serving_key(self, statement, name: str) -> sk_mod.ServingKey | None:
        """The serving key that binds the statement's parameter `name`, or None when the view has none for it."""
        index = getattr(statement, "prepared_statement_index", None)
        return next(
            (
                sk
                for sk in self._serving_keys
                if sk.feature_name == name and index in (None, sk.join_index)
            ),
            None,
        )

    def _has_entity_keys(self, statement, entry: dict[str, Any]) -> bool:
        """Whether the entry carries the statement's entity key.

        `_validate_entry` has already refused an entry that lacks a key it has to carry, so a statement without its key is skipped and its features stay missing, as in the SQL client.
        """
        return all(
            self._entry_value(entry, param.name, statement) is not None
            for param in statement.prepared_statement_parameters
        )

    def _overlays_helpers(self) -> bool:
        """Whether the overlay statements also have to read inference helper columns.

        The point read returns the helpers of the feature groups it serves; logging and on-demand transformations read those of a nested feature group from its overlay.
        """
        return bool(getattr(self, "_inference_helper_col_name", None))

    def _get_ronsql_statements(self) -> list[Any]:
        """Fetch and cache the feature view's single-entity statements carrying RonSQL templates.

        A collect, an aggregation or a snowflake subtree without a template fails here with SQL-client guidance: the typed REST read cannot serve its features, and silently returning wrong vectors is worse than failing init.
        """
        if not hasattr(self, "_ronsql_statements"):
            statements = feature_view_api.FeatureViewApi(
                self._feature_store_id
            )._get_serving_prepared_statement(
                self._feature_view_name,
                self._feature_view_version,
                batch=False,
                inference_helper_columns=False,
                feature_vector_with_inference_helpers=self._overlays_helpers(),
            )
            self._raise_if_unservable_snowflake(statements)
            self._raise_if_unservable_history(statements)
            # set first: another thread skips this block once _ronsql_statements exists
            self._point_read_is_empty = bool(statements) and all(
                s.collect_n is not None or s.aggregate_feature_names for s in statements
            )
            self._ronsql_statements = [
                s
                for s in statements
                if s.query_ronsql is not None or getattr(s, "snowflake_templates", None)
            ]
        return self._ronsql_statements

    def _get_ronsql_batch_statements(self) -> list[Any]:
        """Fetch and cache the feature view's BATCH statements carrying RonSQL templates.

        Batch templates group a whole batch's entities into one `IN (...) GROUP BY` statement.
        The per-entry single statements cover the feature groups without one, such as a snowflake subtree whose root has a composite key.
        """
        if not hasattr(self, "_ronsql_batch_statements"):
            statements = feature_view_api.FeatureViewApi(
                self._feature_store_id
            )._get_serving_prepared_statement(
                self._feature_view_name,
                self._feature_view_version,
                batch=True,
                inference_helper_columns=False,
                feature_vector_with_inference_helpers=self._overlays_helpers(),
            )
            self._ronsql_batch_statements = [
                s
                for s in statements
                if s.collect_n is None
                and (
                    s.query_ronsql is not None
                    or getattr(s, "snowflake_templates", None)
                )
            ]
        return self._ronsql_batch_statements

    @staticmethod
    def _raise_if_unservable_snowflake(statements: list[Any]) -> None:
        """Fail REST init when a snowflake subtree has no servable templates.

        The backend marks every nested-subtree statement with snowflake_template; one
        without templates (mixed INNER/LEFT join types, a partial-key hop, a
        cross-feature-store join, ...) cannot be served correctly by the typed REST
        read, so continuing would silently return wrong nested features.
        """
        for statement in statements:
            if (
                getattr(statement, "snowflake_template", None)
                and not getattr(statement, "snowflake_templates", None)
                and not statement.query_ronsql
            ):
                raise exceptions.FeatureStoreException(
                    "The nested (snowflake) subtree rooted at feature group "
                    f"{statement.feature_group_id} has no servable RonSQL "
                    "templates (mixed INNER/LEFT join types, a partial-key hop, "
                    "or a cross-feature-store join), so the REST client cannot "
                    "serve this feature view's nested features. Use the SQL "
                    "client (init_serving(default_client='sql') or "
                    "force_sql_client=True)."
                )

    @staticmethod
    def _raise_if_unservable_history(statements: list[Any]) -> None:
        """Fail REST init when a collect or an aggregation has no RonSQL template.

        The point read returns nothing for its features, so continuing would silently leave them out.
        """
        for statement in statements:
            if not statement.query_ronsql and (
                statement.collect_n is not None or statement.aggregate_feature_names
            ):
                raise exceptions.FeatureStoreException(
                    "The collect or aggregation of feature group "
                    f"{statement.feature_group_id} filters on a string feature, takes the "
                    "min or max of one, reads a feature that was added with a default "
                    "value, or has a name longer than 64 characters. The REST client cannot "
                    "serve it. Use the SQL client (init_serving(default_client='sql') or "
                    "force_sql_client=True)."
                )

    def _ronsql_feature_type(self, statement, feature_name: str) -> str | None:
        """The feature-view schema type of a serving-key column, if known."""
        for param in getattr(statement, "prepared_statement_parameters", None) or []:
            if param.name == feature_name and getattr(param, "type", None):
                return param.type
        prefixed = (getattr(statement, "prefix", None) or "") + feature_name
        # The view does not have to select the key, and a feature of the same bare name can belong to another feature group.
        sk = self._statement_serving_key(statement, feature_name)
        own = getattr(getattr(sk, "feature_group", None), "features", None) or []
        for name, features in (
            (feature_name, own),
            (prefixed, getattr(self, "_features", None) or []),
        ):
            for feature in features:
                if feature.name == name and feature.type:
                    return feature.type
        return None

    @staticmethod
    def _sort_collect_rows(
        rows: list[dict[str, Any]], statement
    ) -> list[dict[str, Any]]:
        """Order collect rows deterministically by the statement's order column.

        Neither a MySQL subquery nor a RonSQL CTE scan guarantees output order, so the
        array ordering contract (newest-first, oldest-first when ascending) is
        established here before folding.
        Statements from a backend predating collect_order_by are returned unchanged.
        """
        order_by = getattr(statement, "collect_order_by", None)
        if not order_by or not rows or order_by not in rows[0]:
            return rows
        return sorted(
            rows,
            key=lambda row: row[order_by],
            reverse=not getattr(statement, "collect_ascending", False),
        )

    def _decode_scan_rows(
        self, rows: list[dict[str, Any]], statement
    ) -> list[dict[str, Any]]:
        types = self._collect_struct_field_types(
            (statement.prefix or "") + (statement.collect_feature_name or "")
        )
        for param in statement.prepared_statement_parameters:
            types[param.name] = self._ronsql_feature_type(statement, param.name)
        return [
            {
                name: self._decode_collect_field(value, types.get(name))
                for name, value in row.items()
            }
            for row in rows
        ]

    def _substitute_ronsql_template(
        self,
        statement,
        entry: dict[str, Any],
        template: str | None = None,
        now: datetime | None = None,
    ) -> str:
        """Substitute typed entity-key literals into the RonSQL template's `?` markers.

        RonSQL has no parameter binding, so values are inlined as literals.
        Placeholders are located with a quote-aware scan up front, so a `?` inside the
        template's own string literals (for example a feature-view LIKE filter) or inside
        an already-substituted value is never treated as a marker.
        Values are strictly typed: numbers inline bare, strings are escaped and
        length-capped, anything else is rejected.
        When the feature-view schema types the key, the literal follows the schema type
        rather than the Python runtime type (see `_ronsql_literal`).
        """
        parts = self._split_ronsql_placeholders(template or statement.query_ronsql)
        expected = len(statement.prepared_statement_parameters) + (
            1 if getattr(statement, "aggregate_window", None) is not None else 0
        )
        if len(parts) - 1 != expected:
            raise exceptions.FeatureStoreException(
                f"The RonSQL template for feature group {statement.feature_group_id} "
                f"carries {len(parts) - 1} placeholders where {expected} were expected; "
                "refusing to substitute into a mismatched template."
            )
        literals = []
        for param in statement.prepared_statement_parameters:
            value = self._entry_value(entry, param.name, statement)
            if value is None:
                raise exceptions.FeatureStoreException(
                    f"Missing entity key '{param.name}' in entry for RonSQL scan."
                )
            literals.append(
                self._ronsql_literal(
                    value, self._ronsql_feature_type(statement, param.name)
                )
            )
        if getattr(statement, "aggregate_window", None) is not None:
            # pushdown aggregation: the trailing ? is the trailing-window bound,
            # resolved client-side since RonSQL has no NOW()
            literals.append(
                self._ronsql_literal(self._ronsql_window_bound(statement, now))
            )
        pieces = [parts[0]]
        for literal, part in zip(literals, parts[1:], strict=True):
            pieces.append(literal)
            pieces.append(part)
        return "".join(pieces)

    @staticmethod
    def _split_ronsql_placeholders(template: str) -> list[str]:
        """Split a RonSQL template on its `?` placeholder markers.

        Tracks single-quoted string literals (with `''` escapes) and backtick-quoted
        identifiers, so only a bare `?` outside any quoting splits the template.
        """
        parts = []
        current = []
        quote = None
        i = 0
        while i < len(template):
            char = template[i]
            if quote is None and char == "?":
                parts.append("".join(current))
                current = []
            else:
                current.append(char)
                if quote is None and char in ("'", "`"):
                    quote = char
                elif quote == char:
                    if char == "'" and template[i + 1 : i + 2] == "'":
                        # '' inside a string literal is an escaped quote, not a terminator
                        current.append("'")
                        i += 1
                    else:
                        quote = None
            i += 1
        parts.append("".join(current))
        return parts

    # Entity-key string literals above this length indicate misuse (or an attempt to
    # inflate the statement towards RDRS's 4 MiB request cap) and are rejected.
    _RONSQL_MAX_STRING_LITERAL = 1024
    # grouped batch statements inline one literal per entity; chunk the IN list so
    # statement size stays bounded regardless of batch size
    _RONSQL_IN_CHUNK = 256
    # and by bytes, so long string keys cannot inflate a single statement
    _RONSQL_IN_MAX_BYTES = 65536
    # One process-wide pool serves every RonSQL fan-out (overlay statements,
    # snowflake chains, batch chunks): a bounded worker count is the
    # admission control that caps concurrent REST calls no matter how many feature
    # views or batch entries are in flight. Tasks are always submitted FLAT from
    # caller threads — a pool task never blocks on another pool task — which is what
    # makes a single bounded pool deadlock-free.
    _RONSQL_MAX_PARALLEL = 16
    _RONSQL_POOL: concurrent.futures.ThreadPoolExecutor | None = None
    _RONSQL_POOL_LOCK = threading.Lock()

    @classmethod
    def _ronsql_pool(cls) -> concurrent.futures.ThreadPoolExecutor:
        """The shared bounded executor, created on first use."""
        with cls._RONSQL_POOL_LOCK:
            if cls._RONSQL_POOL is None:
                cls._RONSQL_POOL = concurrent.futures.ThreadPoolExecutor(
                    max_workers=cls._RONSQL_MAX_PARALLEL,
                    thread_name_prefix="hsfs-ronsql",
                )
            return cls._RONSQL_POOL

    # at most this many futures per request may be outstanding on the shared pool: a
    # small multiple of the 16 workers keeps them saturated while bounding queued-task
    # memory and stopping one large batch from owning the process-wide FIFO queue
    _RONSQL_MAX_OUTSTANDING = 64

    # and at most this many queued-or-running calls may exist across the whole process.
    # The per-request window alone let `Q` concurrent batches
    # queue `64Q` calls behind 16 workers. This caps process memory and queue depth; it
    # is not a fair scheduler, so it does not by itself bound another tenant's wait.
    _RONSQL_MAX_INFLIGHT = 128
    _RONSQL_INFLIGHT_SLOTS = threading.BoundedSemaphore(_RONSQL_MAX_INFLIGHT)

    @classmethod
    def _reset_ronsql_pool(cls) -> None:
        """Forget the pool in a forked child, which has none of its threads and can hold its lock or slots taken."""
        cls._RONSQL_POOL = None
        cls._RONSQL_POOL_LOCK = threading.Lock()
        cls._RONSQL_INFLIGHT_SLOTS = threading.BoundedSemaphore(
            cls._RONSQL_MAX_INFLIGHT
        )

    def _run_ronsql_tasks(
        self, fn: Callable, items: list, deadline: float | None = None
    ) -> list:
        """Run `fn` over items on the shared pool, preserving item order.

        This caller has nothing to overlap, so a single item runs inline: no thread
        hop and no admission slot. Otherwise the wave is begun and finished at once.
        With a deadline even a single item goes to the pool, since only a wait on the
        pool can stop at the deadline.
        """
        if len(items) <= 1 and deadline is None:
            return [fn(item) for item in items]
        return self._start_ronsql_tasks(fn, items)(deadline)

    def _ronsql_admit(self, blocking: bool, timeout: float | None = None) -> bool:
        """Take a process-wide slot for one queued-or-running RonSQL call.

        The per-request window bounds one request; this bounds the process, where `Q` concurrent batches would otherwise queue `Q * _RONSQL_MAX_OUTSTANDING` calls behind the workers.
        Slots are released by the worker, never by the finisher, so a caller that never finishes cannot deadlock the pool.
        A blocking wait gives up after `timeout` seconds when one is given.
        """
        if not blocking:
            return self._RONSQL_INFLIGHT_SLOTS.acquire(blocking=False)
        return self._RONSQL_INFLIGHT_SLOTS.acquire(timeout=timeout)

    @classmethod
    def _ronsql_run_admitted(cls, fn: Callable, item: Any) -> Any:
        try:
            return fn(item)
        finally:
            cls._RONSQL_INFLIGHT_SLOTS.release()

    def _start_ronsql_tasks(
        self, fn: Callable, items: list
    ) -> Callable[[float | None], list]:
        """Begin a bounded task wave; returns a finisher yielding ordered results.

        Items are submitted immediately WITHOUT awaiting any result, so the caller can
        overlap other I/O (the batch base read) before calling the finisher. One item is submitted too: the ordinary batch shape is exactly one
        grouped task, and running it at finish time serialised it behind the base read.

        The finisher drains by COMPLETION, not submission order: one slow early call no longer idles workers while later calls
        have finished. Results still land in item order, and the raised error is the
        one belonging to the lowest failing item index so failures stay deterministic;
        submission stops as soon as any failure is observed.

        The finisher takes an optional deadline and raises `TimeoutError` when it passes.
        Calls already submitted then finish on the pool, which releases their slots.
        """
        if not items:
            return lambda deadline=None: []
        pool = self._ronsql_pool()
        inflight: dict[concurrent.futures.Future, int] = {}
        next_index = 0

        def submit_while_possible(blocking: bool, timeout: float | None = None) -> None:
            nonlocal next_index
            while (
                next_index < len(items)
                and len(inflight) < self._RONSQL_MAX_OUTSTANDING
                and self._ronsql_admit(blocking, timeout)
            ):
                try:
                    future = pool.submit(
                        self._ronsql_run_admitted, fn, items[next_index]
                    )
                except BaseException:
                    self._RONSQL_INFLIGHT_SLOTS.release()
                    raise
                inflight[future] = next_index
                next_index += 1

        # Begin: never block the caller here, or the I/O this wave is meant to overlap
        # would wait on admission. Whatever is not admitted now is submitted by the
        # finisher, where blocking is the intended backpressure.
        submit_while_possible(blocking=False)

        def finish(deadline: float | None = None) -> list:
            results: list = [None] * len(items)
            failure: tuple[int, BaseException] | None = None
            # The loop must keep driving while items remain UNSUBMITTED, not only
            # while futures are in flight: under process-wide contention the
            # non-blocking begin can admit zero items, and a finisher that only
            # drained inflight would return a list of Nones without error.
            # _time_left raises once the deadline has passed, at the top of the
            # iteration after a wait or an admission that ran out of time.
            while inflight or (failure is None and next_index < len(items)):
                if not inflight:
                    submit_while_possible(
                        blocking=True,
                        timeout=online_store_sql_engine._time_left(deadline),
                    )
                    continue
                done, _ = concurrent.futures.wait(
                    inflight,
                    timeout=online_store_sql_engine._time_left(deadline),
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )
                for future in done:
                    index = inflight.pop(future)
                    try:
                        results[index] = future.result()
                    except BaseException as error:  # noqa: BLE001 - reraised below
                        if failure is None or index < failure[0]:
                            failure = (index, error)
                if failure is None and done:
                    submit_while_possible(
                        blocking=True,
                        timeout=online_store_sql_engine._time_left(deadline),
                    )
            if failure is not None:
                raise failure[1]
            return results

        return finish

    @staticmethod
    def _ronsql_literal(value: Any, feature_type: str | None = None) -> str:
        """Render a python value as a safe RonSQL literal.

        When the feature-view schema types the target column, the value is first coerced
        to that type (a numeric column only accepts numeric values, a string column
        renders any scalar quoted), so RonSQL sees the same literal kind the MySQL
        prepared statement would bind.
        """
        value = VectorServer._coerce_for_feature_type(value, feature_type)
        # bool is an int subclass; check it first
        if isinstance(value, bool):
            return "1" if value else "0"
        if isinstance(value, decimal.Decimal):
            # exact rendering: DECIMAL keys must never round-trip through float
            if not value.is_finite():
                raise exceptions.FeatureStoreException(
                    "NaN/Inf entity-key values cannot be used in a RonSQL statement."
                )
            return format(value, "f")
        if isinstance(value, int):
            return str(value)
        if isinstance(value, float):
            if value != value or value in (float("inf"), float("-inf")):
                raise exceptions.FeatureStoreException(
                    "NaN/Inf entity-key values cannot be used in a RonSQL statement."
                )
            # float() first: numpy.float64 is a float subclass whose repr wraps the value
            return repr(float(value))
        if isinstance(value, numbers.Integral):
            # numpy integer scalars and other exact Integral types
            return str(int(value))
        if isinstance(value, numbers.Real):
            # numpy floating scalars and other Real types
            as_float = float(value)
            if as_float != as_float or as_float in (float("inf"), float("-inf")):
                raise exceptions.FeatureStoreException(
                    "NaN/Inf entity-key values cannot be used in a RonSQL statement."
                )
            return repr(as_float)
        if isinstance(value, (datetime, date)):
            if isinstance(value, datetime) and value.tzinfo is not None:
                # normalize aware datetimes to UTC before dropping the offset
                value = value.astimezone(timezone.utc).replace(tzinfo=None)
            if isinstance(value, datetime) and value.microsecond:
                # Offline training preserves microseconds, so the online
                # window bound must not silently truncate; whole-second values keep the
                # engine-verified fraction-less spelling
                return "'" + value.strftime("%Y-%m-%d %H:%M:%S.%f") + "'"
            return "'" + value.strftime("%Y-%m-%d %H:%M:%S") + "'"
        if isinstance(value, str):
            if len(value) > VectorServer._RONSQL_MAX_STRING_LITERAL:
                raise exceptions.FeatureStoreException(
                    "Entity-key strings longer than "
                    f"{VectorServer._RONSQL_MAX_STRING_LITERAL} characters are not "
                    "allowed in a RonSQL statement."
                )
            # RonSQL reads backslash escapes as MySQL does, and refuses a raw NUL
            escaped = (
                value.replace("\\", "\\\\").replace("'", "''").replace("\0", "\\0")
            )
            return f"'{escaped}'"
        raise exceptions.FeatureStoreException(
            f"Unsupported entity-key type for RonSQL: {type(value).__name__}."
        )

    _entity_key = staticmethod(entity_key._entity_key)
    _coerce_for_feature_type = staticmethod(entity_key._coerce_for_feature_type)

    def _overlay_nested_helpers(
        self, results: list[dict[str, Any]], entries: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Fill the helpers of nested feature groups, which the point read returns as null."""
        if not any(
            result is not None and result.get(name) is None
            for result in results
            for name in self._inference_helper_col_name
        ):
            return results
        tasks = [
            (idx, spec)
            for spec in self._overlay_specs()
            if getattr(spec[0], "snowflake_template", None)
            for idx, entry in enumerate(entries)
            if results[idx] is not None and self._has_entity_keys(spec[0], entry)
        ]
        if not tasks:
            return results
        now = datetime.now(timezone.utc)
        fetched = self._run_ronsql_tasks(
            lambda task: self._execute_ronsql_statement(
                task[1][0], entries[task[0]], template=task[1][1], now=now
            ),
            tasks,
        )
        outcomes: dict[int, list] = {}
        for (idx, spec), rows in zip(tasks, fetched, strict=True):
            outcomes.setdefault(idx, []).append((spec, rows))
        for idx, entry_outcomes in outcomes.items():
            vector = self._apply_overlay_outcomes({}, entries[idx], entry_outcomes)
            results[idx].update(
                {
                    name: vector[name]
                    for name in self._inference_helper_col_name
                    if name in vector
                }
            )
        return results

    def _get_inference_helper(
        self,
        entry: dict[str, Any],
        return_type: Literal["dict", "pandas", "polars"],
        force_rest_client: bool,
        force_sql_client: bool,
    ) -> pd.DataFrame | pl.DataFrame | dict[str, Any]:
        """Retrieve inference helper values for a single entry.

        Parameters:
            entry: Primary key values used to look up the inference helper vector.
            return_type: The format of the returned inference helpers.
            force_rest_client: Force use of the REST client.
            force_sql_client: Force use of the SQL client.

        Returns:
            The inference helper values in the requested format.
        """
        default_client = self._which_client_and_ensure_initialised(
            force_rest_client, force_sql_client
        )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Retrieve inference helper values for single entry via {default_client.upper()} client."
            )
            _logger.debug(
                "entry keys: %s as return type: %s", sorted(entry), return_type
            )
        if default_client == self.DEFAULT_REST_CLIENT:
            helpers = self.rest_client_engine._get_single_feature_vector(
                entry,
                return_type=self.rest_client_engine.RETURN_TYPE_FEATURE_VALUE_DICT,
                inference_helpers_only=True,
            )
            helpers = self._overlay_nested_helpers([helpers], [entry])[0]
            if helpers is not None:
                self._apply_return_value_handlers(helpers, client=default_client)
            return self._handle_feature_vector_return_type(
                helpers,
                batch=False,
                inference_helper=True,
                return_type=return_type,
                transform=False,
                on_demand_feature=False,
            )
        return self._handle_feature_vector_return_type(
            self.sql_client._get_inference_helper_vector(entry),
            batch=False,
            inference_helper=True,
            return_type=return_type,
            transform=False,
            on_demand_feature=False,
        )

    def _get_inference_helpers(
        self,
        entries: list[dict[str, Any]],
        return_type: Literal["dict", "pandas", "polars"],
        force_rest_client: bool,
        force_sql_client: bool,
    ) -> pd.DataFrame | pl.DataFrame | list[dict[str, Any]]:
        """Retrieve inference helper values for a batch of entries.

        Parameters:
            entries: List of primary key value dicts used to look up each inference helper vector.
            return_type: The format of the returned inference helpers.
            force_rest_client: Force use of the REST client.
            force_sql_client: Force use of the SQL client.

        Returns:
            The inference helper values in the requested format.
        """
        default_client = self._which_client_and_ensure_initialised(
            force_rest_client, force_sql_client
        )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Retrieve inference helper values for batch entries via {default_client.upper()} client."
            )
            _logger.debug("%d entries as return type: %s", len(entries), return_type)

        if default_client == self.DEFAULT_REST_CLIENT:
            batch_results = self.rest_client_engine._get_batch_feature_vectors(
                entries,
                return_type=self.rest_client_engine.RETURN_TYPE_FEATURE_VALUE_DICT,
                inference_helpers_only=True,
            )
            batch_results = self._overlay_nested_helpers(batch_results, entries)
            for helpers in batch_results:
                if helpers is not None:
                    self._apply_return_value_handlers(helpers, client=default_client)
        else:
            batch_results, serving_keys = (
                self.sql_client._get_batch_inference_helper_vectors(entries)
            )
            # Batch retrieval of inference helper returns primary keys as well to enable merging of vectors retrieved from different feature groups
            # Filtering out the primary keys from the results
            batch_results = [
                {col: result.get(col, None) for col in self._inference_helper_col_name}
                for result in batch_results
            ]

        return self._handle_feature_vector_return_type(
            batch_results,
            batch=True,
            inference_helper=True,
            return_type=return_type,
            transform=False,
            on_demand_feature=False,
        )

    def _which_client_and_ensure_initialised(
        self, force_rest_client: bool, force_sql_client: bool
    ) -> str:
        """Check if the requested client is initialised as well as deciding which client to use based on default.

        Parameters:
            force_rest_client: bool. user specified override to use rest_client.
            force_sql_client: bool. user specified override to use sql_client.

        Returns:
            An enum specifying the client to be used.
        """
        if force_rest_client and force_sql_client:
            raise ValueError(
                "force_rest_client and force_sql_client cannot be used at the same time."
            )

        # No override, use default client
        if not force_rest_client and not force_sql_client:
            return self.default_client

        if self._init_rest_client is False and self._init_sql_client is False:
            raise ValueError(
                "No client is initialised. Call `init_serving` with initsql_client or init_rest_client set to True before using it."
            )
        if force_sql_client and not self._init_sql_client:
            raise ValueError(
                "SQL Client is not initialised. Call `init_serving` with init_sql_client set to True before using it."
            )
        if force_sql_client:
            return self.DEFAULT_SQL_CLIENT

        if force_rest_client and (self._init_rest_client is False):
            raise ValueError(
                "RonDB Rest Client is not initialised. Call `init_serving` with init_rest_client set to True before using it."
            )
        if force_rest_client:
            return self.DEFAULT_REST_CLIENT
        return None

    def _set_default_client(
        self,
        init_rest_client: bool,
        init_sql_client: bool,
        default_client: str | None = None,
    ):
        # Naming a client as the default is asking for it to be initialised. Only
        # `default_client` carries that request: `init_rest_client` defaults to False, so
        # `init_serving(default_client="rest")` used to fall through to the sql branch
        # below and serve every read over SQL, the requested client neither honoured nor
        # refused. RDRS serves typed point reads and RonSQL alike, picking per query, so
        # nothing about a feature view rules the rest client out.
        #
        # Only the rest side needs this. A false `init_sql_client` is an explicit decline
        # (it defaults to None), while a false `init_rest_client` is just the default, so
        # there is no matching case to second-guess for "sql".
        if default_client == self.DEFAULT_REST_CLIENT:
            init_rest_client = True

        if init_rest_client is False and init_sql_client is False:
            raise ValueError(
                "At least one of the clients should be initialised. Set init_sql_client or init_rest_client to True."
            )
        self._init_rest_client = init_rest_client
        self._init_sql_client = init_sql_client

        if init_rest_client is True and init_sql_client is True:
            if default_client is None:
                raise ValueError(
                    "Both the SQL and the REST client are initialised. "
                    "Pass default_client='sql' or default_client='rest' to init_serving to choose the one used by default."
                )
            self.default_client = default_client

        elif init_rest_client is True:
            self.default_client = self.DEFAULT_REST_CLIENT
            # not requested, so force_sql_client is refused instead of finding no connection
            self._init_sql_client = False
        else:
            self.default_client = self.DEFAULT_SQL_CLIENT
            self._init_sql_client = True

    def _parse_transformed_result(self, transformed_results, transformation_function):
        rows = {}
        if (
            transformation_function.hopsworks_udf.execution_mode._get_current_execution_mode(
                online=True
            )
            == UDFExecutionMode.PANDAS
        ):
            if isinstance(transformed_results, pd.Series):
                rows[transformed_results.name] = transformed_results.values[0]
            else:
                for col in transformed_results:
                    rows[col] = transformed_results[col].values[0]
        else:
            if isinstance(transformed_results, (tuple, list)):
                for index, result in enumerate(transformed_results):
                    rows[transformation_function.output_column_names[index]] = result
            else:
                rows[transformation_function.output_column_names[0]] = (
                    transformed_results
                )
        return rows

    def _raise_transformation_warnings(self, transform: bool, on_demand_features: bool):
        """Function that raises warnings based on the values of `transform` and `on_demand_features` parameters to let users know about the behavior of the function.

        Parameters:
            transform: Specify if model-dependent transformations should be applied.
            on_demand_features: Specify if on-demand features should be computed.
        """
        warn_on_demand_features = (
            not on_demand_features and self.on_demand_transformation_functions
        )
        warn_model_dependent_features = (
            not transform and self.model_dependent_transformation_functions
        )

        if transform and not on_demand_features:
            if _logger.isEnabledFor(logging.WARNING):
                _logger.warning(
                    "On-demand features are always returned when `transform=True`, regardless of `on_demand_features`. "
                    "To fetch an untransformed feature vector without on-demand features, set both `transform=False` and `on_demand_features=False`."
                )
        elif warn_on_demand_features and warn_model_dependent_features:
            if _logger.isEnabledFor(logging.INFO):
                _logger.info(
                    "Both `transform` and `on_demand_features` are set to False. Returning feature vector without on-demand features or model-dependent transformations."
                )
        elif warn_on_demand_features:
            if _logger.isEnabledFor(logging.INFO):
                _logger.info(
                    "On-demand features are not computed when `on_demand_features=False`. Returning feature vector without on-demand features."
                )
        elif warn_model_dependent_features and _logger.isEnabledFor(logging.INFO):
            _logger.info(
                "Model-dependent transformation functions are not applied when `transform=False`. Returning feature vector without model-dependent transformations."
            )

    def _run_transformations(
        self,
        kind: str,
        rows: list[dict[str, Any]],
        request_parameters: list[dict[str, Any]],
        transformation_context: dict[str, Any] | None,
        n_processes: int | None,
        observer: transformation_telemetry._Phase | None = None,
    ) -> list[dict[str, Any]]:
        """Apply the functions of one kind to the rows, each function once for all of them."""
        expected_features = (
            self._on_demand_feature_vector_col_name
            if kind == transformation_telemetry.KIND_ON_DEMAND
            else self.transformed_feature_vector_col_name
        )
        return (
            tf_engine_mod.TransformationFunctionEngine._apply_transformation_functions(
                execution_graph=self._execution_graph(kind),
                data=rows,
                online=True,
                transformation_context=transformation_context,
                request_parameters=request_parameters,
                expected_features=set(expected_features),
                n_processes=n_processes,
                observer=observer,
            )
        )

    def _apply_one_kind(
        self,
        kind: str,
        rows: list[dict[str, Any]],
        request_parameters: list[dict[str, Any]],
        transformation_context: dict[str, Any] | None,
        n_processes: int | None,
    ) -> list[dict[str, Any]]:
        """[`_run_transformations`][] for a call that applies a single kind, timed when the vector server has telemetry."""
        arguments = (
            kind,
            rows,
            request_parameters,
            transformation_context,
            n_processes,
        )
        if self._telemetry is None or not tracing._enabled:
            return self._run_transformations(*arguments)
        with (
            self._transformation_row(self._execution_graph(kind)) as traced,
            self._transformation_phase(kind, traced, len(rows)) as observer,
        ):
            return self._run_transformations(*arguments, observer)

    def _apply_transformation(
        self,
        rows: list[dict[str, Any]],
        request_parameters: list[dict[str, Any]],
        transformation_context: dict[str, Any] = None,
        transform: bool = True,
        on_demand_features: bool = True,
        logging_meta_data: LoggingMetaData = None,
        n_processes: int | None = None,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]] | None]:
        """Apply both on-demand and model-dependent transformations to the rows.

        Parameters:
            rows: The feature values of each vector to transform, which are updated with its request parameters.
            request_parameters: Parameters required by on-demand transformation functions, for each row.
            transformation_context: Contextual objects passed to transformation functions.
            transform: Whether to apply model-dependent transformations.
            on_demand_features: Whether to compute on-demand features.
            logging_meta_data: Metadata object for logging, if logging is enabled.
            n_processes: Number of processes for parallel transformation execution.

        Returns:
            The rows with on-demand features, and the rows with model-dependent transformations or `None` when neither the caller nor the log needs them.
        """
        runs_on_demand = bool(transform or on_demand_features or logging_meta_data)
        runs_model_dependent = bool(transform or logging_meta_data)
        arguments = (
            rows,
            request_parameters,
            transformation_context,
            runs_on_demand,
            runs_model_dependent,
            logging_meta_data,
            n_processes,
        )
        if self._telemetry is None or not tracing._enabled:
            return self._apply_both_kinds(*arguments)
        with self._transformation_row(
            self._on_demand_transformation_functions_execution_graph
            if runs_on_demand
            else None,
            self._model_dependent_transformation_functions_execution_graph
            if runs_model_dependent
            else None,
        ) as traced:
            return self._apply_both_kinds(
                *arguments,
                phase=lambda kind: self._transformation_phase(kind, traced, len(rows)),
            )

    def _apply_both_kinds(
        self,
        rows,
        request_parameters,
        transformation_context,
        runs_on_demand,
        runs_model_dependent,
        logging_meta_data,
        n_processes,
        phase=_untimed_phase,
    ):
        encoded_rows = None

        if runs_on_demand:
            # Check for any missing request parameters
            for row, parameters in zip(rows, request_parameters, strict=True):
                self._check_missing_request_parameters(
                    features=row, request_parameters=parameters
                )

            with phase(transformation_telemetry.KIND_ON_DEMAND) as observer:
                rows = self._run_transformations(
                    transformation_telemetry.KIND_ON_DEMAND,
                    rows,
                    request_parameters,
                    transformation_context,
                    n_processes,
                    observer,
                )
            if logging_meta_data:
                logging_meta_data.untransformed_features.extend(
                    self._project(rows, self._on_demand_feature_vector_col_name)
                )

        if runs_model_dependent:
            with phase(transformation_telemetry.KIND_MODEL_DEPENDENT) as observer:
                encoded_rows = self._run_transformations(
                    transformation_telemetry.KIND_MODEL_DEPENDENT,
                    rows,
                    None,
                    transformation_context,
                    n_processes,
                    observer,
                )
            if logging_meta_data:
                # The lookup before this can have waited while the server was initialised again.
                logging_meta_data.training_dataset_version = (
                    self._training_dataset_version
                )
                logging_meta_data.transformed_features.extend(
                    self._project(
                        encoded_rows, self.transformed_feature_vector_col_name
                    )
                )

        return rows, encoded_rows

    def _transformation_row(self, *execution_graphs):
        return self._telemetry._row(*execution_graphs)

    def _execution_graph(self, kind: str) -> tf_exec_dag_mod.TransformationExecutionDAG:
        return (
            self._on_demand_transformation_functions_execution_graph
            if kind == transformation_telemetry.KIND_ON_DEMAND
            else self._model_dependent_transformation_functions_execution_graph
        )

    def _transformation_phase(self, kind: str, traced: bool, vectors: int):
        return self._telemetry._phase(
            kind, self._execution_graph(kind), traced, vectors
        )

    def _apply_return_value_handlers(
        self, row_dict: dict[str, Any], client: Literal["rest", "sql"]
    ):
        if client == self.DEFAULT_REST_CLIENT:
            matching_keys = self.feature_to_handle_if_rest.intersection(row_dict.keys())
        else:
            matching_keys = set(self.feature_to_handle_if_sql).intersection(
                row_dict.keys()
            )
        # A collect feature is complex but has no decoder: its value is folded here, not stored.
        matching_keys = matching_keys.intersection(self.return_feature_value_handlers)
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Applying return value handlers to : %s", matching_keys)
        for fname in matching_keys:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Applying return value handler to feature: %s", fname)
            row_dict[fname] = self.return_feature_value_handlers[fname](row_dict[fname])
        return row_dict

    def _build_complex_feature_decoders(self) -> dict[str, Callable]:
        """Build decoders for complex features.

        Decodes feature values for features marked as complex (e.g., structs, arrays, maps) that are stored in the online store as Avro-encoded payloads (bytes or base64 strings).
        Values already provided as native Python objects (e.g., via passed_features or REST) are returned unchanged.
        Embedding vectors are already deserialized, but complex features stored in OpenSearch must be deserialized here.
        Timestamp conversion is handled separately.

        Returns:
            A dictionary mapping feature names to their decoder callables.
        """
        if not HAS_AVRO:
            raise ModuleNotFoundError(avro_not_installed_message)

        complex_feature_schemas = {}
        for f in self._features:
            if (
                not f.is_complex()
                or f.feature_group.id in self._skip_feature_decoding_fg_ids
            ):
                continue
            avro_schema = f._feature_group._get_feature_avro_schema(
                f.feature_group_feature_name
            )
            if avro_schema is None:
                # A synthesized feature (the collect array<struct> fold) has no column
                # on the feature group, hence no avro schema; its value is assembled
                # client-side from result rows and never arrives avro-encoded.
                continue
            complex_feature_schemas[f.name] = avro.io.DatumReader(
                avro.schema.parse(avro_schema)
            )

        if len(complex_feature_schemas) == 0:
            return {}
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Building complex feature decoders corresponding to {complex_feature_schemas}."
            )
        if HAS_FAST_AVRO:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Using fastavro for deserialization.")
            return {
                f_name: (
                    lambda feature_value, avro_schema=schema: (
                        schemaless_reader(
                            BytesIO(
                                feature_value
                                if isinstance(feature_value, bytes)
                                else b64decode(feature_value)
                            ),
                            avro_schema.writers_schema.to_json(),
                        )
                        # embedded features are deserialized already but not complex features stored in Opensearch
                        if (isinstance(feature_value, (bytes, str)))
                        else feature_value
                    )
                )
                for (f_name, schema) in complex_feature_schemas.items()
            }
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Fast Avro not found, using avro for deserialization.")
        return {
            f_name: (
                lambda feature_value, avro_schema=schema: (
                    avro_schema.read(
                        BinaryDecoder(
                            BytesIO(
                                feature_value
                                if isinstance(feature_value, bytes)
                                else b64decode(feature_value)
                            )
                        )
                    )
                    # embedded features are deserialized already but not complex features stored in Opensearch
                    if (isinstance(feature_value, (str, bytes)))
                    else feature_value
                )
            )
            for (f_name, schema) in complex_feature_schemas.items()
        }

    def _set_return_feature_value_handlers(
        self, features: list[tdf_mod.TrainingDatasetFeature]
    ):
        """Build a dictionary of functions to _convert/deserialize/transform the feature values returned from RonDB Server.

        Re-using the current logic from the vector server means that we currently iterate over the feature vectors
        and values multiple times, as well as converting the feature values to a dictionary and then back to a list.

        Parameters:
            features: The list of training dataset features to build handlers for.
        """
        if (
            hasattr(self, "_return_feature_value_handlers")
            and len(self._return_feature_value_handlers) > 0
        ):
            return
        if len(features) == 0:
            return
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Setting return feature value handlers for Feature View {self._feature_view_name},"
                f" version: {self._feature_view_version} in Feature Store {self._feature_store_name}."
            )
        self._return_feature_value_handlers.update(
            self._build_complex_feature_decoders()
        )
        for feature in features:
            if feature.type == "timestamp":
                self._return_feature_value_handlers[feature.name] = (
                    self._handle_timestamp_based_on_dtype
                )
            elif feature.name not in self._return_feature_value_handlers:
                # A collected feature, which has no decoder: the SQL client folds the integers MySQL stores for booleans into it.
                booleans = [
                    field
                    for field, field_type in self._collect_struct_field_types(
                        feature.name
                    ).items()
                    if field_type == "boolean"
                ]
                if booleans:
                    self._return_feature_value_handlers[feature.name] = partial(
                        self._decode_booleans, names=booleans
                    )

    @staticmethod
    def _decode_booleans(rows: Any, names: list[str]) -> Any:
        # A stored feature whose decoding is skipped arrives encoded.
        for row in rows if isinstance(rows, list) else []:
            for name in names:
                if type(row.get(name)) is int:
                    row[name] = bool(row[name])
        return rows

    def _handle_timestamp_based_on_dtype(
        self, timestamp_value: str | int | datetime | None
    ) -> datetime | None:
        """Handle the timestamp based on the dtype which is returned.

        The rest client returns timestamps as strings.
        Passed features given as datetime are returned as integer timestamps.
        The sql client already returns datetime objects.
        Missing values arrive as None and are passed through.

        Parameters:
            timestamp_value: The timestamp value to be handled.
        """
        if timestamp_value is None:
            return None
        if isinstance(timestamp_value, int):
            # in case of passed features, an event time could be passed as int timestamp
            return datetime.fromtimestamp(
                timestamp_value / 1000, tz=timezone.utc
            ).replace(tzinfo=None)
        if isinstance(timestamp_value, str):
            # rest client returns timestamp as string, with fractional seconds
            # when the online type has sub-second precision, e.g. timestamp(3)
            fmt = self.SQL_TIMESTAMP_STRING_FORMAT + (
                ".%f" if "." in timestamp_value else ""
            )
            return datetime.strptime(timestamp_value, fmt)
        if isinstance(timestamp_value, datetime):
            # sql client returns already datetime object
            return timestamp_value
        raise ValueError(
            f"Timestamp value {timestamp_value} was expected to be of type int, str or datetime."
        )

    def _validate_entry(
        self,
        entry: dict[str, Any],
        allow_missing: bool,
        passed_features: dict[str, Any],
        vector_db_features: dict[str, Any],
    ) -> dict[str, Any]:
        """Validate the provided key, value pair in the entry.

        The following checks are performed:
            - Check that all keys in the entry correspond to a serving key.
            - Check that composite keys are provided together.

        If allow_missing is set to False:
            - check that for missing serving key in entry, the feature are provided
                via passed_features or vector_db_features.

        Keys relevant to vector_db are filtered out.

        Parameters:
            entry: Primary key values provided by the caller.
            allow_missing: Whether to allow missing serving keys.
            passed_features: Feature values passed directly by the caller.
            vector_db_features: Feature values fetched from a vector database.

        Returns:
            The validated entry dict with vector_db keys removed.
        """
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Checking if entry is None and all features in the feature view are on-demand."
            )
        if not entry:
            if self._all_features_on_demand:
                return {}
            raise exceptions.FeatureStoreException(
                "The required argument `entries` is missing. If the feature view includes only on-demand features, entries may be left empty or set to None."
            )
        if not self._all_feature_groups_online and self._all_features_on_demand:
            warnings.warn(
                "Ignoring passed entries as all parent feature groups of feature view are not online and all features will be computed on-demand.",
                stacklevel=1,
            )
            return {}
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Checking keys in entry are valid serving keys.")
        for key in entry:
            if key not in self.valid_serving_keys:
                raise exceptions.FeatureStoreException(
                    f"Provided key {key} is not a serving key. Required serving keys: {self.required_serving_keys}."
                )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Checking entry has either all or none of composite serving keys"
            )
        for composite_group in self.groups_of_composite_serving_keys.values():
            present_keys = [
                bool(sk_required in entry or sk_name in entry)
                for (sk_required, sk_name) in composite_group
            ]
            if not all(present_keys) and any(present_keys):
                # name the KEYS only: entry VALUES are entity identifiers and must
                # not leak into exception messages or logs
                raise exceptions.FeatureStoreException(
                    "Provide either all composite serving keys or none. "
                    f"Composite keys: {[prefix_key for (prefix_key, _) in composite_group]} "
                    f"or {[key for (_, key) in composite_group]}; "
                    f"the entry provides {sorted(entry)}."
                )

        if allow_missing is False:
            self._identify_missing_features_pre_fetch(
                entry=entry,
                passed_features=passed_features,
                vector_db_features=vector_db_features,
            )

        return {
            key: value for key, value in entry.items() if key in self.rondb_serving_keys
        }

    def _identify_missing_features_pre_fetch(
        self,
        entry: dict[str, Any],
        passed_features: dict[str, Any],
        vector_db_features: dict[str, Any],
    ):
        """Identify feature which will be missing in the fetched feature vector and which are not passed.

        Each serving key, value (or composite keys) need not be present in entry mapping. Missing key, value
        lead to only fetching a subset of the feature values in the query. The missing values can be filled
        via the `passed_feature` args. If `allow_missing` is set to false, then an exception should be thrown
        to match the behaviour of the sql client prior to 3.7.

        Limitation:
        - The method does not check whether serving keys correspond to existing rows in the online feature store.
        - The method does not check whether the passed features names and data types correspond to the query schema.

        Parameters:
            entry: Primary key values provided by the caller.
            passed_features: Feature values passed directly by the caller.
            vector_db_features: Feature values fetched from a vector database.
        """
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Checking missing serving keys in entry correspond to passed features."
            )
        missing_features_per_serving_keys = {}
        has_missing = False
        for sk_name, (
            sk_no_prefix,
            fetched_features,
        ) in self.per_serving_key_features.items():
            passed_feature_names = (
                set(passed_features.keys()) if passed_features else set()
            )
            if vector_db_features and len(vector_db_features) > 0:
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(
                        "vector_db_features for pre-fetch missing : %s",
                        vector_db_features,
                    )
                passed_feature_names = passed_feature_names.union(
                    vector_db_features.keys()
                )
            if self._on_demand_feature_names and len(self._on_demand_feature_names) > 0:
                # Remove on-demand features from validation check as they would be computed.
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(
                        "Appending on_demand_feature_names : %s, to passed_feature_names for pre-fetch missing",
                        self._on_demand_feature_names,
                    )
                passed_feature_names = passed_feature_names.union(
                    self._on_demand_feature_names
                )
            neither_fetched_nor_passed = fetched_features.difference(
                passed_feature_names
            )
            # if not present and all corresponding features are not passed via passed_features
            # or vector_db_features
            if (
                sk_name not in entry and sk_no_prefix not in entry
            ) and not fetched_features.issubset(passed_feature_names):
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(
                        f"Missing serving key {sk_name} and corresponding features {neither_fetched_nor_passed}."
                    )
                has_missing = True
                missing_features_per_serving_keys[sk_name] = neither_fetched_nor_passed

        if has_missing:
            raise exceptions.FeatureStoreException(
                f"Incomplete feature vector requests: {missing_features_per_serving_keys}."
                "To fetch or build a complete feature vector provide either (or both):\n"
                "\t- the missing features by adding corresponding serving key, value to the entry.\n"
                "\t- the missing features as key, value pair using the passed_features kwarg.\n"
                "Use `allow_missing=True` to allow missing features in the fetched feature vector."
            )

    def _build_per_serving_key_features(
        self,
        serving_keys: list[sk_mod.ServingKey],
        features: list[tdf_mod.TrainingDatasetFeature],
    ) -> dict[str, tuple[str, set[str]]]:
        """Build a dictionary of feature names which will be fetched per serving key.

        Parameters:
            serving_keys: The list of serving keys for the feature view.
            features: The list of training dataset features.

        Returns:
            A dictionary mapping each required serving key to a tuple of (feature_name, set_of_fetched_feature_names).
        """
        per_serving_key_features = {}
        for serving_key in serving_keys:
            per_serving_key_features[serving_key.required_serving_key] = (
                serving_key.feature_name,
                {
                    f.name
                    for f in features
                    if (
                        f.feature_group.name == serving_key.feature_group.name
                        and not f.label
                    )
                },
            )
        return per_serving_key_features

    def _close(self) -> None:
        """Release the online store connection pool this server holds.

        Idempotent, and safe on a server that never initialised the SQL client.
        Serving can be initialised again afterwards; a fresh client is built.
        """
        if self._sql_client is not None:
            self._release_sql_client()
            self._serving_initialized = False

    @property
    def sql_client(
        self,
    ) -> online_store_sql_engine.OnlineStoreSqlClient | None:
        return self._sql_client

    @property
    def rest_client_engine(
        self,
    ) -> online_store_rest_client_engine.OnlineStoreRestClientEngine | None:
        return self._rest_client_engine

    @property
    def serving_keys(self) -> list[sk_mod.ServingKey]:
        return self._serving_keys

    @serving_keys.setter
    def serving_keys(self, serving_vector_keys: list[sk_mod.ServingKey]):
        self._serving_keys = serving_vector_keys

    @property
    def required_serving_keys(self) -> list[str]:
        if len(self._required_serving_keys) == 0:
            self._required_serving_keys = [
                sk.required_serving_key for sk in self.serving_keys
            ]
        return self._required_serving_keys

    @property
    def groups_of_composite_serving_keys(self) -> dict[int, list[str]]:
        if not hasattr(self, "_groups_of_composite_serving_keys"):
            self._groups_of_composite_serving_keys = {
                sk.feature_group.id: (
                    [
                        (sk_match.required_serving_key, sk_match.feature_name)
                        for sk_match in self.serving_keys
                        if sk_match.feature_group.id == sk.feature_group.id
                    ]
                )
                for sk in self.serving_keys
            }
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Groups of composite serving keys: {self._groups_of_composite_serving_keys}."
                )
        return self._groups_of_composite_serving_keys

    @property
    def rondb_serving_keys(self) -> list[str]:
        if not hasattr(self, "_rondb_serving_keys"):
            self._rondb_serving_keys = [
                sk.required_serving_key
                for sk in self.serving_keys
                if sk.feature_group.id not in self._skip_fg_ids
            ]
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(f"RonDB serving keys: {self._rondb_serving_keys}.")
        return self._rondb_serving_keys

    @property
    def training_dataset_version(self) -> int | None:
        return self._training_dataset_version

    @training_dataset_version.setter
    def training_dataset_version(self, training_dataset_version: int | None):
        self._training_dataset_version = training_dataset_version

    @property
    def feature_vector_col_name(self) -> list[str]:
        return self._feature_vector_col_name

    @property
    def per_serving_key_features(self) -> dict[str, set[str]]:
        if (
            not hasattr(self, "_per_serving_key_features")
            or self._per_serving_key_features is None
            or len(self._per_serving_key_features) == 0
        ):
            self._per_serving_key_features = self._build_per_serving_key_features(
                self.serving_keys, self._features
            )
        return self._per_serving_key_features

    @property
    def model_dependent_transformation_functions(
        self,
    ) -> list[transformation_function.TransformationFunction] | None:
        return self._model_dependent_transformation_functions

    @property
    def on_demand_transformation_functions(
        self,
    ) -> list[transformation_function.TransformationFunction] | None:
        return self._on_demand_transformation_functions

    @property
    def return_feature_value_handlers(self) -> dict[str, Callable]:
        """A dictionary of functions to the feature values returned from RonDB Server."""
        return self._return_feature_value_handlers

    @property
    def feature_to_handle_if_rest(self) -> set[str]:
        # RonDB REST client already deserialize complex features
        # Only timestamp need converting to datetime obj and
        # complex features retrieved via opensearch need to be deserialized
        if self._feature_to_handle_if_rest is None:
            self._feature_to_handle_if_rest = {
                f.name
                for f in self._features
                if (
                    (
                        f.type == "timestamp"
                        or (f.feature_group.id in self._skip_fg_ids and f.is_complex())
                    )
                    and not (f.label or f.training_helper_column)
                )
            }
        return self._feature_to_handle_if_rest

    @property
    def feature_to_handle_if_sql(self) -> set[str]:
        # Unlike REST client, SQL client does not deserialize complex features
        # however, it does _convert timestamp to datetime obj
        if self._feature_to_handle_if_sql is None:
            self._feature_to_handle_if_sql = {
                f.name
                for f in self._features
                if (f.is_complex() and not (f.label or f.training_helper_column))
            }
        return self._feature_to_handle_if_sql

    @property
    def valid_serving_keys(self):
        if not self._valid_serving_keys or len(self._valid_serving_keys) == 0:
            self._valid_serving_keys = {
                sk.required_serving_key for sk in self.serving_keys
            }
        return self._valid_serving_keys

    @property
    def default_client(self) -> str:
        return self._default_client

    @default_client.setter
    def default_client(self, default_client: Literal["rest", "sql"]):
        if default_client not in [
            self.DEFAULT_REST_CLIENT,
            self.DEFAULT_SQL_CLIENT,
        ]:
            raise ValueError(
                f"Default Online Feature Store Client should be one of {self.DEFAULT_REST_CLIENT} or {self.DEFAULT_SQL_CLIENT}."
            )

        if (
            default_client == self.DEFAULT_REST_CLIENT
            and self._init_rest_client is False
        ):
            raise ValueError(
                f"Default Online Store Cient is set to {self.DEFAULT_REST_CLIENT} but REST client"
                " is not initialised. Call `_init_serving` with init_rest_client set to True before using it."
            )
        if default_client == self.DEFAULT_SQL_CLIENT and self._init_sql_client is False:
            raise ValueError(
                f"Default Online Store client is set to {self.DEFAULT_SQL_CLIENT} but Online Store SQL client"
                " is not initialised. Call `_init_serving` with init_sql_client set to True before using it."
            )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Default Online Store Client is set to {default_client}.")
        self._default_client = default_client

    @property
    def transformed_feature_vector_col_name(self):
        if self._transformed_feature_vector_col_name is None:
            dropped_features, column_order = (
                tf_engine_mod.TransformationFunctionEngine._transformed_column_layout(
                    self._model_dependent_transformation_functions_execution_graph,
                    self._feature_vector_col_name,
                    None,
                )
            )
            self._transformed_feature_vector_col_name = [
                name
                for name in column_order
                if name not in dropped_features and name not in self._label_names
            ]
        return self._transformed_feature_vector_col_name

    @property
    def _required_feature_names(self) -> set[str]:
        """The features a vector must carry for it to be complete.

        On-demand features are excluded because they are computed rather than fetched.
        The schema fixes the answer, so it is built once instead of once per assembled vector.
        """
        if self.__required_feature_names is None:
            self.__required_feature_names = set(
                self.feature_vector_col_name
            ).difference(self._on_demand_feature_names)
        return self.__required_feature_names

    @property
    def _all_features_on_demand(self) -> bool:
        """True if all features in the feature view are on-demand."""
        if self.__all_features_on_demand is None:
            self.__all_features_on_demand = all(
                feature.on_demand_transformation_function
                for feature in self._features
                if not feature.label
            )
        return self.__all_features_on_demand

    @property
    def _all_feature_groups_online(self) -> bool:
        """True if all feature groups in the feature view are online."""
        if self.__all_feature_groups_online is None:
            self.__all_feature_groups_online = all(
                fg.online_enabled
                for fg in self._parent_feature_groups
                if fg.id not in self._skip_fg_ids
            )
        return self.__all_feature_groups_online


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=VectorServer._reset_ronsql_pool)
