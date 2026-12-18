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

import asyncio
import contextlib
import datetime
import json
import logging
import re
import weakref
from typing import TYPE_CHECKING, Any

from hopsworks_common.core import variable_api
from hopsworks_common.util import AsyncTask, AsyncTaskThread
from hsfs import util
from hsfs.core import (
    feature_view_api,
    storage_connector_api,
    training_dataset_api,
)
from hsfs.core.constants import HAS_AIOMYSQL, HAS_SQLALCHEMY


if TYPE_CHECKING:
    import aiomysql
    import aiomysql.utils
    from hsfs import feature_view, storage_connector, training_dataset
    from hsfs.constructor.serving_prepared_statement import ServingPreparedStatement
    from hsfs.serving_key import ServingKey


if HAS_AIOMYSQL:
    pass

if HAS_SQLALCHEMY:
    from sqlalchemy import bindparam, exc, sql, text

if HAS_AIOMYSQL and HAS_SQLALCHEMY:
    from hsfs.core import util_sql


_logger = logging.getLogger(__name__)


def _is_connection_error(error: BaseException) -> bool:
    """Whether a failed read means its pooled connection is gone.

    aiomysql raises the pymysql errors, and `InterfaceError` and
    `OperationalError` are the two that cover a connection closed by the server,
    a dropped socket and a failed reconnect. Named by string so this stays
    usable when the driver is absent, and so a driver that wraps them in its own
    class is still recognised.
    """
    for klass in type(error).__mro__:
        if klass.__name__ in ("InterfaceError", "OperationalError"):
            return True
    return False


# Longest an explicit close waits for a loop to release its pool's connections.
_POOL_CLOSE_SECONDS = 10.0


def _terminate_pool(pool) -> None:
    """Close what can still be closed of a pool whose loop is gone.

    A pool is closed properly by `close()` and an awaited `wait_closed()` on its own
    loop, which also releases the idle connections; once that loop is closed nothing
    can be awaited on it, `terminate()` drops the connections that were in use, and the
    idle ones go with the loop when it is collected.
    """
    with contextlib.suppress(Exception):
        pool.terminate()


def _opened(opening):
    """The `(pool, lifetime)` a pool-opening task produced, `None` while it has not."""
    if not opening.done() or opening.cancelled() or opening.exception() is not None:
        return None
    return opening.result()


def _running_loop():
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


class OnlineStoreSqlClient:
    BATCH_HELPER_KEY = "batch_helper_column"
    SINGLE_HELPER_KEY = "single_helper_column"
    BATCH_VECTOR_KEY = "batch_feature_vectors"
    SINGLE_VECTOR_KEY = "single_feature_vector"
    SINGLE_LOGGING_VECTOR_KEY = "single_logging_feature_vector"
    BATCH_LOGGING_VECTOR_KEY = "batch_logging_feature_vector"
    # Combined keys for features + inference helpers in single query
    SINGLE_VECTOR_WITH_INFERENCE_HELPERS_KEY = (
        "single_feature_vector_with_inference_helpers"
    )
    BATCH_VECTOR_WITH_INFERENCE_HELPERS_KEY = (
        "batch_feature_vectors_with_inference_helpers"
    )

    def __init__(
        self,
        feature_store_id: id,
        skip_fg_ids: set[int] | None,
        external: bool,
        serving_keys: set[ServingKey] | None = None,
        connection_options: dict[str, Any] | None = None,
    ):
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Initialising Online Store Sql Client")
        self._feature_store_id = feature_store_id
        self._skip_fg_ids: set[int] = skip_fg_ids or set()
        self._external = external

        self._prefix_by_serving_index = None
        self._pkname_by_serving_index = None
        self._serving_key_by_serving_index: dict[str, ServingKey] = {}
        self._serving_keys: set[ServingKey] = set(serving_keys or [])

        self._prepared_statements: dict[str, list[ServingPreparedStatement]] = {}
        self._parametrised_prepared_statements = {}
        self._prepared_statement_engine = None

        self._feature_view_api = feature_view_api.FeatureViewApi(feature_store_id)
        self._training_dataset_api = training_dataset_api.TrainingDatasetApi(
            feature_store_id
        )
        self._storage_connector_api = storage_connector_api.StorageConnectorApi()
        self._online_connector = None
        self._hostname = None
        self._connection_options = None

        self._async_task_thread = None
        # Keyed by event loop: a pool belongs to the loop that created it.
        self._loop_connection_pools = weakref.WeakKeyDictionary()

    def _close(self) -> None:
        """Release the online store connection pool held by this client.

        Idempotent, and safe to call on a client that never initialised serving.

        Callers have to do this explicitly, because `__del__` cannot be relied on
        here: the task thread is constructed with bound methods of this object,
        so while it runs it keeps this object reachable, and a client that is
        reachable is never finalized. Each pool holds one connection per feature
        group in the view, so a process that initialises serving repeatedly can
        exhaust the online store's `max_connections`.

        Both kinds of pool go: the task thread's, and the per-loop ones the awaited
        lookups build, each closed on its own loop where that loop can still run.
        """
        self._close_loop_connection_pools()
        thread = self._async_task_thread
        if thread is not None:
            if thread._shutdown():
                self._async_task_thread = None
            else:
                # Keep the handle: the pool may still hold connections, and this
                # is the only reference left that a later _close can retry.
                _logger.warning(
                    "Online store connection pool did not close within the "
                    "shutdown timeout; keeping the task thread so a later close "
                    "can retry it."
                )

    def __del__(self):
        # Best effort only. See _close: this object is normally still reachable
        # from its own task thread, so this does not run while that thread lives.
        with contextlib.suppress(Exception):
            self._close()

    def _fetch_prepared_statements(
        self,
        entity: feature_view.FeatureView | training_dataset.TrainingDataset,
        inference_helper_columns: bool,
        with_logging_meta_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
    ) -> None:
        """Fetch prepared statement for feature vector retrival from the backend.

        Parameters:
            entity : FeatureView or TrainingDataset object to fetch prepared statements for.
            inference_helper_columns : Fetch prepared statements for inference helper columns.
            with_logging_meta_data : Fetch prepared statements to include logging meta data.
                i.e The fetched data will include the features along with inference helper columns.
            feature_vector_with_inference_helpers : Fetch prepared statements for combined
                features + inference helpers in single query for on-demand transformation support.
        """
        if hasattr(entity, "_feature_view_engine"):
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Initialising prepared statements for feature view {entity.name} version {entity.version}."
                )
            for key in self._get_prepared_statement_labels(
                inference_helper_columns,
                with_logging_meta_data,
                feature_vector_with_inference_helpers,
            ):
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(f"Fetching prepared statement for key {key}")
                self.prepared_statements[key] = (
                    self.feature_view_api._get_serving_prepared_statement(
                        entity.name,
                        entity.version,
                        batch=key.startswith("batch"),
                        inference_helper_columns=key.endswith("helper_column"),
                        logging_meta_data="logging" in key,
                        feature_vector_with_inference_helpers="_with_inference_helpers"
                        in key,
                    )
                )
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(f"{self.prepared_statements[key]}")
        elif hasattr(entity, "_training_dataset_type"):
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Initialising prepared statements for training dataset {entity.name} version {entity.version}."
                )
            for key in self._get_prepared_statement_labels(
                with_inference_helper_column=False,
                with_logging_meta_data=with_logging_meta_data,
            ):
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(f"Fetching prepared statement for key {key}")
                self.prepared_statements[key] = (
                    self.training_dataset_api._get_serving_prepared_statement(
                        entity, batch=key.startswith("batch")
                    )
                )
        else:
            raise ValueError(
                "Object type needs to be `feature_view.FeatureView` or `training_dataset.TrainingDataset`."
            )

        if len(self.skip_fg_ids) > 0:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Skip feature groups {self.skip_fg_ids} when initialising prepared statements."
                )
            self.prepared_statements[key] = {
                ps
                for ps in self.prepared_statements[key]
                if ps.feature_group_id not in self.skip_fg_ids
            }

    def _init_prepared_statements(
        self,
        entity: feature_view.FeatureView | training_dataset.TrainingDataset,
        inference_helper_columns: bool,
        with_logging_meta_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
    ) -> None:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Fetch and reset prepared statements and external as user may be re-initialising with different parameters"
            )
        self._fetch_prepared_statements(
            entity,
            inference_helper_columns,
            with_logging_meta_data=with_logging_meta_data,
            feature_vector_with_inference_helpers=feature_vector_with_inference_helpers,
        )

        self._init_parametrize_and_serving_utils(
            self.prepared_statements[self.BATCH_VECTOR_KEY]
        )

        for key in self._get_prepared_statement_labels(
            inference_helper_columns,
            with_logging_meta_data,
            feature_vector_with_inference_helpers,
        ):
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(f"Parametrize prepared statements for key {key}")
            self._parametrised_prepared_statements[key] = (
                self._parametrize_prepared_statements(
                    self.prepared_statements[key], batch=key.startswith("batch")
                )
            )

    def _init_parametrize_and_serving_utils(
        self,
        prepared_statements: list[ServingPreparedStatement],
    ) -> None:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Initializing parametrize and serving utils property using %s",
                json.dumps(prepared_statements, default=lambda x: x.__dict__, indent=2),
            )
        self.prefix_by_serving_index = {
            statement.prepared_statement_index: statement.prefix
            for statement in prepared_statements
        }
        self._feature_name_order_by_psp = {
            statement.prepared_statement_index: {
                param.name: param.index
                for param in statement.prepared_statement_parameters
            }
            for statement in prepared_statements
        }
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Build serving keys by PreparedStatementParameter.index")
        for sk in self._serving_keys:
            self.serving_key_by_serving_index[sk.join_index] = (
                self.serving_key_by_serving_index.get(sk.join_index, []) + [sk]
            )

        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Sort serving keys by PreparedStatementParameter.index")

        for join_index in self.serving_key_by_serving_index:
            # feature_name_order_by_psp do not include the join index when the joint feature only contains label only
            # But _serving_key_by_serving_index include the index when the join_index is 0 (left side)
            if join_index in self._feature_name_order_by_psp:
                self.serving_key_by_serving_index[join_index] = sorted(
                    self.serving_key_by_serving_index[join_index],
                    key=lambda _sk, join_index=join_index: (
                        self.feature_name_order_by_psp[join_index].get(
                            _sk.feature_name, 0
                        )
                    ),
                )

    def _parametrize_prepared_statements(
        self,
        prepared_statements: list[ServingPreparedStatement],
        batch: bool,
    ) -> dict[int, sql.text]:
        prepared_statements_dict = {}
        for prepared_statement in prepared_statements:
            if prepared_statement.feature_group_id in self._skip_fg_ids:
                continue
            query_online = str(prepared_statement.query_online).replace("\n", " ")

            if not batch:
                for param in prepared_statement.prepared_statement_parameters:
                    query_online = self._parametrize_query(param.name, query_online)
                query_online = sql.text(query_online)
            else:
                query_online = self._parametrize_query("batch_ids", query_online)
                query_online = sql.text(query_online)
                query_online = query_online.bindparams(
                    batch_ids=bindparam("batch_ids", expanding=True)
                )

            prepared_statements_dict[prepared_statement.prepared_statement_index] = (
                query_online
            )

        return prepared_statements_dict

    def _init_async_mysql_connection(self, options=None):
        assert self._prepared_statements.get(self.SINGLE_VECTOR_KEY) is not None, (
            "Prepared statements are not initialized. "
            "Please call `init_prepared_statement` method first."
        )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Fetching storage connector for sql connection to Online Feature Store."
            )
        self._online_connector = self._storage_connector_api._get_online_connector(
            self._feature_store_id
        )
        self._connection_options = options
        self._hostname = (
            variable_api.VariableApi()._get_loadbalancer_external_domain("mysqld")
            if self._external
            else None
        )

        if not self._async_task_thread:
            # Create the async event thread if it is not already running and start it.
            statements = len(self._prepared_statements[self.SINGLE_VECTOR_KEY])
            self._async_task_thread = AsyncTaskThread(
                connection_pool_initializer=self._get_connection_pool,
                connection_test=self._test_connection,
                connection_pool_params=(statements,),
                # One in-flight read per pooled connection: queueing more only
                # moves the wait from the loop to the pool. It is the pool's own
                # size, not the number of prepared statements, because a caller
                # that asked for a larger pool asked to read more at once. Those
                # coincide only when the pool is left at its default, and a view
                # over one feature group would otherwise read one at a time no
                # matter what the connection options said.
                max_concurrent_tasks=self._connection_pool_size(statements),
                is_connection_error=_is_connection_error,
            )
            self._async_task_thread.start()

    def _connection_pool_size(self, default_size: int) -> int:
        """How many connections the pool will hold, which is how many reads can run."""
        options = self._connection_options or {}
        return max(int(options.get("maxsize", default_size) or default_size), 1)

    def _get_single_feature_vector(
        self,
        entry: dict[str, Any],
        logging_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Retrieve single vector with parallel queries using aiomysql engine.

        If `logging_data` is True, it will use the prepared statement that includes logging metadata.
        i.e. The fetched feature vector will also include inference helper columns.
        If `feature_vector_with_inference_helpers` is True, it will use the prepared statement that includes
        inference helper columns along with regular features in a single query.

        Parameters:
            entry: Primary key values used to look up the feature vector.
            logging_data: Whether to include inference helper columns for logging.
            feature_vector_with_inference_helpers: Whether to include inference helper columns with regular features.
            timeout: Seconds to wait for the read, covering the wait for a free connection as well as the query.

        Returns:
            A dictionary mapping feature names to their values.
        """
        if logging_data:
            key = self.SINGLE_LOGGING_VECTOR_KEY
        elif feature_vector_with_inference_helpers:
            key = self.SINGLE_VECTOR_WITH_INFERENCE_HELPERS_KEY
        else:
            key = self.SINGLE_VECTOR_KEY
        return self._single_vector_result(
            entry,
            self.parametrised_prepared_statements[key],
            timeout=timeout,
        )

    async def _get_single_feature_vector_async(
        self,
        entry: dict[str, Any],
        logging_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
    ) -> dict[str, Any]:
        """[`_get_single_feature_vector`][] awaited on the caller's own event loop.

        Same arguments, same result; the statements are awaited here rather than handed
        to the task thread.
        """
        if logging_data:
            key = self.SINGLE_LOGGING_VECTOR_KEY
        elif feature_vector_with_inference_helpers:
            key = self.SINGLE_VECTOR_WITH_INFERENCE_HELPERS_KEY
        else:
            key = self.SINGLE_VECTOR_KEY
        return await self._single_vector_result_async(
            entry,
            self.parametrised_prepared_statements[key],
        )

    def _get_batch_feature_vectors(
        self,
        entries: list[dict[str, Any]],
        logging_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
        timeout: float | None = None,
    ) -> list[dict[str, Any]]:
        """Retrieve batch vector with parallel queries using aiomysql engine.

        If `logging_data` is True, it will use the prepared statement that includes logging metadata.
        i.e. The fetched feature vector will also include inference helper columns.
        If `feature_vector_with_inference_helpers` is True, it will use the prepared statement that includes
        inference helper columns along with regular features in a single query.

        Parameters:
            entries: List of primary key value dicts used to look up each feature vector.
            logging_data: Whether to include inference helper columns for logging.
            feature_vector_with_inference_helpers: Whether to include inference helper columns with regular features.
            timeout: Seconds to wait for the read, covering the wait for a free connection as well as the queries.

        Returns:
            A list of dictionaries, each mapping feature names to their values.
        """
        if logging_data:
            key = self.BATCH_LOGGING_VECTOR_KEY
        elif feature_vector_with_inference_helpers:
            key = self.BATCH_VECTOR_WITH_INFERENCE_HELPERS_KEY
        else:
            key = self.BATCH_VECTOR_KEY
        return self._batch_vector_results(
            entries,
            self.parametrised_prepared_statements[key],
            timeout=timeout,
        )

    async def _get_batch_feature_vectors_async(
        self,
        entries: list[dict[str, Any]],
        logging_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
    ) -> list[dict[str, Any]]:
        """[`_get_batch_feature_vectors`][] awaited on the caller's own event loop.

        Same arguments, same result. What differs is that the statements are awaited
        here rather than handed to the task thread, so several lookups overlap.
        """
        if logging_data:
            key = self.BATCH_LOGGING_VECTOR_KEY
        elif feature_vector_with_inference_helpers:
            key = self.BATCH_VECTOR_WITH_INFERENCE_HELPERS_KEY
        else:
            key = self.BATCH_VECTOR_KEY
        return await self._batch_vector_results_async(
            entries,
            self.parametrised_prepared_statements[key],
        )

    def _get_inference_helper_vector(self, entry: dict[str, Any]) -> dict[str, Any]:
        """Retrieve single inference helper vector with parallel queries using aiomysql engine.

        Parameters:
            entry: Primary key values used to look up the inference helper vector.

        Returns:
            A dictionary mapping inference helper feature names to their values.
        """
        return self._single_vector_result(
            entry, self.parametrised_prepared_statements[self.SINGLE_HELPER_KEY]
        )

    def _get_batch_inference_helper_vectors(
        self, entries: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """Retrieve batch inference helper vectors with parallel queries using aiomysql engine.

        Parameters:
            entries: List of primary key value dicts used to look up each inference helper vector.

        Returns:
            A list of dictionaries, each mapping inference helper feature names to their values.
        """
        return self._batch_vector_results(
            entries, self.parametrised_prepared_statements[self.BATCH_HELPER_KEY]
        )

    def _single_statements(
        self, entry: dict[str, Any], prepared_statement_objects: dict[int, sql.text]
    ):
        """Bind the entry to the prepared statements this lookup needs."""
        if all(isinstance(val, list) for val in entry.values()):
            raise ValueError(
                "Entry is expected to be single value per primary key. "
                "If you have already initialised prepared statements for single vector and now want to retrieve "
                "batch vector please reinitialise prepared statements with  "
                "`training_dataset.init_prepared_statement()` "
                "or `feature_view.init_serving()`"
            )
        # Initialize the set of values
        serving_vector = {}
        bind_entries = {}
        prepared_statement_execution = {}
        for prepared_statement_index in prepared_statement_objects:
            pk_entry = {}
            next_statement = False
            for sk in self.serving_key_by_serving_index[prepared_statement_index]:
                if sk.required_serving_key not in entry:
                    # Check if there is any entry matched with feature name.
                    if sk.feature_name in entry:
                        pk_entry[sk.feature_name] = entry[sk.feature_name]
                    else:
                        # User did not provide the necessary serving keys, we expect they have
                        # provided the necessary features as passed_features.
                        # We are going to check later if this is true
                        next_statement = True
                        break
                else:
                    pk_entry[sk.feature_name] = entry[sk.required_serving_key]
            if next_statement:
                continue
            bind_entries[prepared_statement_index] = pk_entry
            prepared_statement_execution[prepared_statement_index] = (
                prepared_statement_objects[prepared_statement_index]
            )

        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Executing prepared statements for serving vector with entries: {bind_entries}"
            )
        return serving_vector, bind_entries, prepared_statement_execution

    @staticmethod
    def _stitch_single_result(serving_vector, results_dict):
        """Fold the rows the statements returned into one serving vector."""
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Retrieved feature vectors: {results_dict}")
            _logger.debug("Constructing serving vector from results")
        for key in results_dict:
            for row in results_dict[key]:
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(f"Processing row: {row} for prepared statement {key}")
                serving_vector.update(dict(row))
        return serving_vector

    def _single_vector_result(
        self,
        entry: dict[str, Any],
        prepared_statement_objects: dict[int, sql.text],
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Retrieve single vector with parallel queries using aiomysql engine."""
        serving_vector, bind_entries, prepared = self._single_statements(
            entry, prepared_statement_objects
        )
        results_dict = self._async_task_thread._submit(
            AsyncTask(
                task_function=self._execute_prep_statements,
                task_args=(prepared, bind_entries),
                requires_connection_pool=True,
                # A feature read is a SELECT, so repeating it after a dead
                # pooled connection returns the same rows.
                retry_on_connection_error=True,
            ),
            timeout=timeout,
        )
        return self._stitch_single_result(serving_vector, results_dict)

    async def _single_vector_result_async(
        self, entry: dict[str, Any], prepared_statement_objects: dict[int, sql.text]
    ) -> dict[str, Any]:
        """The same single vector, awaited on the caller's own event loop.

        As for the batch: the statements are awaited here against a pool belonging to
        this loop, rather than queued on the task thread that serves one lookup at a
        time.
        """
        serving_vector, bind_entries, prepared = self._single_statements(
            entry, prepared_statement_objects
        )
        pool = await self._loop_connection_pool()
        results_dict = await self._execute_prep_statements(
            prepared, bind_entries, connection_pool=pool
        )
        return self._stitch_single_result(serving_vector, results_dict)

    def _batch_statements(
        self,
        entries: list[dict[str, Any]],
        prepared_statement_objects: dict[int, sql.text],
    ):
        """Bind the entries to the prepared statements this batch needs."""
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Starting batch vector retrieval for {len(entries)} entries via aiomysql engine."
            )
        # create dict object that will have of order of the vector as key and values as
        # vector itself to stitch them correctly if there are multiple feature groups involved. At this point we
        # expect that backend will return correctly ordered vectors.
        batch_results = [{} for _ in range(len(entries))]
        entry_values = {}
        prepared_stmts_to_execute = {}
        # construct the list of entry values for binding to query
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Parametrize prepared statements with entry values: {entries}"
            )
        for prepared_statement_index in prepared_statement_objects:
            # prepared_statement_index include fg with label only
            # But _serving_key_by_serving_index include the index when the join_index is 0 (left side)
            if prepared_statement_index not in self._serving_key_by_serving_index:
                continue

            prepared_stmts_to_execute[prepared_statement_index] = (
                prepared_statement_objects[prepared_statement_index]
            )
            entry_values_tuples = list(
                map(
                    lambda e, prepared_statement_index=prepared_statement_index: tuple(
                        [
                            (
                                e.get(sk.required_serving_key)
                                # Check if there is any entry matched with feature name,
                                # if the required serving key is not provided.
                                or e.get(sk.feature_name)
                            )
                            for sk in self.serving_key_by_serving_index[
                                prepared_statement_index
                            ]
                        ]
                    ),
                    entries,
                )
            )
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Prepared statement {prepared_statement_index} with entries: {entry_values_tuples}"
                )
            entry_values[prepared_statement_index] = {"batch_ids": entry_values_tuples}
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Executing prepared statements for batch vector with entries: {entry_values}"
            )
        return batch_results, entry_values, prepared_stmts_to_execute

    def _stitch_batch_results(
        self, entries, batch_results, prepared_stmts_to_execute, parallel_results
    ):
        """Assemble the rows the statements returned into one vector per entry."""
        serving_keys_all_fg = []
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Retrieved feature vectors: {parallel_results}, stitching them."
            )
        # construct the results
        for prepared_statement_index in prepared_stmts_to_execute:
            statement_results = {}
            serving_keys = self.serving_key_by_serving_index[prepared_statement_index]
            serving_keys_all_fg += serving_keys
            prefix_features = [
                (self.prefix_by_serving_index[prepared_statement_index] or "")
                + sk.feature_name
                for sk in self.serving_key_by_serving_index[prepared_statement_index]
            ]
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Use prefix from prepare statement because prefix from serving key is collision adjusted {prefix_features}."
                )
                _logger.debug("iterate over results by index of the prepared statement")
            for row in parallel_results[prepared_statement_index]:
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(f"Processing row: {row}")
                row_dict = dict(row)
                # can primary key be complex feature? No, not supported.
                result_dict = row_dict
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(
                        f"Add result to statement results: {self._get_result_key(prefix_features, row_dict)} : {result_dict}"
                    )
                statement_results[self._get_result_key(prefix_features, row_dict)] = (
                    result_dict
                )
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Add partial results to batch results: {statement_results}"
                )
            # The rows carry each key as the database returns it (a timestamp as a naive UTC datetime);
            # an entry carries it as the caller sent it (a deployment's JSON: an ISO string or epoch ms).
            like = next(iter(statement_results), None)
            for i, entry in enumerate(entries):
                key = self._get_result_key_serving_key(serving_keys, entry)
                if like is not None:
                    key = tuple(map(self._key_as, key, like))
                if _logger.isEnabledFor(logging.DEBUG):
                    _logger.debug(
                        "Processing entry %s : %s",
                        entry,
                        statement_results.get(key, {}),
                    )
                batch_results[i].update(statement_results.get(key, {}))
        return batch_results, serving_keys_all_fg

    def _batch_vector_results(
        self,
        entries: list[dict[str, Any]],
        prepared_statement_objects: dict[int, sql.text],
        timeout: float | None = None,
    ):
        """Execute prepared statements in parallel using aiomysql engine."""
        batch_results, entry_values, prepared = self._batch_statements(
            entries, prepared_statement_objects
        )
        parallel_results = self._async_task_thread._submit(
            AsyncTask(
                task_function=self._execute_prep_statements,
                task_args=(prepared, entry_values),
                requires_connection_pool=True,
                retry_on_connection_error=True,
            ),
            timeout=timeout,
        )
        return self._stitch_batch_results(
            entries, batch_results, prepared, parallel_results
        )

    async def _batch_vector_results_async(
        self,
        entries: list[dict[str, Any]],
        prepared_statement_objects: dict[int, sql.text],
    ):
        """The same batch, awaited on the caller's own event loop.

        The blocking twin hands the work to `AsyncTaskThread`, which takes one task off
        its queue, awaits it to completion and only then takes the next, so lookups
        serialise however many callers there are. A caller that already runs a loop does
        not need that bridge: it awaits the statements itself, against a pool of its own,
        and several lookups are then genuinely in flight at once.
        """
        batch_results, entry_values, prepared = self._batch_statements(
            entries, prepared_statement_objects
        )
        pool = await self._loop_connection_pool()
        parallel_results = await self._execute_prep_statements(
            prepared, entry_values, connection_pool=pool
        )
        return self._stitch_batch_results(
            entries, batch_results, prepared, parallel_results
        )

    async def _loop_connection_pool(self):
        """This event loop's own connection pool, created once and kept while the loop lives.

        aiomysql binds a pool to the loop that created it, so a pool made on the
        `AsyncTaskThread` cannot be awaited from anywhere else. Keying them by loop is
        what lets a caller await its own.

        Callers that arrive before the pool is open share one opening task rather than
        each opening a pool of their own. Each pool holds one connection per feature
        group in the view, so a cold burst of requests would otherwise open that many
        pools, keep one, and leave the others' connections to the online store's limit.
        The await is shielded: a caller cancelled while the pool opens does not cancel
        the opening for the callers behind it.

        The pool closes when its loop shuts down. asyncio has no hook for that, but
        `asyncio.run` and `asyncio.Runner` finalize the loop's async generators before
        closing it, so the pool's lifetime is one such generator, suspended on the loop
        and closing the pool from its `finally`, on the loop, while it still runs. A
        script that calls `asyncio.run` per lookup builds a loop each time, and without
        this every one of them would leave its connections open behind it.
        """
        loop = asyncio.get_running_loop()
        self._forget_closed_loops()
        opening = self._loop_connection_pools.get(loop)
        if opening is None:
            opening = loop.create_task(self._open_loop_connection_pool(loop))
            self._loop_connection_pools[loop] = opening
        try:
            pool, _lifetime = await asyncio.shield(opening)
        except BaseException:
            if opening.done() and self._loop_connection_pools.get(loop) is opening:
                # Failed or cancelled while opening: the next caller tries again.
                del self._loop_connection_pools[loop]
            raise
        return pool

    async def _open_loop_connection_pool(self, loop):
        pool = await self._get_connection_pool(
            len(self._prepared_statements[self.SINGLE_VECTOR_KEY])
        )
        lifetime = self._pool_lifetime(loop, pool, asyncio.current_task())
        # Iterated once so that it is suspended, registered with the loop, and finalized
        # by `loop.shutdown_asyncgens()`; kept in this task's result so that nothing
        # collects it, and with it the pool, before then.
        await lifetime.__anext__()
        return pool, lifetime

    async def _pool_lifetime(self, loop, pool, opening):
        """Suspended for as long as the loop runs; closing it closes the pool, on the loop."""
        try:
            yield
        finally:
            if self._loop_connection_pools.get(loop) is opening:
                del self._loop_connection_pools[loop]
            pool.close()
            await pool.wait_closed()

    def _forget_closed_loops(self) -> None:
        """Drop the pools of loops closed without finalizing their async generators.

        Nothing can be awaited on such a loop any more, so the connections still in use
        are dropped and the idle ones are collected with the loop.
        """
        for loop, opening in list(self._loop_connection_pools.items()):
            if not loop.is_closed():
                continue
            del self._loop_connection_pools[loop]
            opened = _opened(opening)
            if opened is not None:
                _terminate_pool(opened[0])

    def _close_loop_connection_pools(self) -> None:
        """Close every loop's pool now, each on its own loop where that loop can still run."""
        for loop, opening in list(self._loop_connection_pools.items()):
            del self._loop_connection_pools[loop]
            opened = _opened(opening)
            if opened is None:
                opening.cancel()
                continue
            pool, lifetime = opened
            if loop.is_closed():
                _terminate_pool(pool)
            elif not loop.is_running():
                loop.run_until_complete(lifetime.aclose())
            elif _running_loop() is loop:
                loop.create_task(lifetime.aclose())
            else:
                future = asyncio.run_coroutine_threadsafe(lifetime.aclose(), loop)
                with contextlib.suppress(Exception):
                    future.result(timeout=_POOL_CLOSE_SECONDS)

    def _refresh_mysql_connection(self):
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug("Refreshing MySQL connection.")
        try:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Checking if the connection is still alive.")
            with self._prepared_statement_engine.connect():
                # This will raise an exception if the connection is closed
                pass
        except exc.OperationalError:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Connection is closed, re-establishing connection.")
            self._set_mysql_connection()

    def _make_preview_statement(self, statement, n):
        return text(statement.text[: statement.text.find(" WHERE ")] + f" LIMIT {n}")

    def _set_mysql_connection(self, options=None):
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Retrieve MySQL connection details from the online storage connector."
            )
        online_conn = self._storage_connector_api._get_online_connector(
            self._feature_store_id
        )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Creating MySQL {'external' if self.external is True else ''}engine with options: {options}."
            )
        self._prepared_statement_engine = util_sql._create_mysql_engine(
            online_conn, self._external, options=options
        )

    @staticmethod
    def _parametrize_query(name: str, query_online: str) -> str:
        # Now we have ordered pk_names, iterate over it and replace `?` with `:feature_name` one by one.
        # Regex `"^(.*?)\?"` will identify 1st occurrence of `?` in the sql string and replace it with provided
        # feature name, e.g. `:feature_name`:. As we iteratively update `query_online` we are always aiming to
        # replace 1st occurrence of `?`. This approach can only work if primary key names are sorted properly.
        # Regex `"^(.*?)\?"`:
        # `^` - asserts position at start of a line
        # `.*?` - matches any character (except for line terminators). `*?` Quantifier —
        # Matches between zero and unlimited times, expanding until needed, i.e 1st occurrence of `\?`
        # character.
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Parametrizing name {name} in query {query_online}")
        return re.sub(
            r"^(.*?)\?",
            r"\1:" + name,
            query_online,
        )

    @staticmethod
    def _get_result_key(
        primary_keys: list[str], result_dict: dict[str, str]
    ) -> tuple[str]:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Get result key {primary_keys} from result dict {result_dict}"
            )
        result_key = []
        for pk in primary_keys:
            result_key.append(result_dict.get(pk))
        return tuple(result_key)

    @staticmethod
    def _key_as(value: Any, like: Any) -> Any:
        """A serving key value in the type the online database returns for its column (``like``).

        A timestamp column comes back as a naive UTC datetime: an ISO string, epoch milliseconds or a
        timezone-aware datetime is converted to that. A date column takes an ISO date string. Any other
        value, or one that does not parse, is returned as is.
        """
        if isinstance(like, datetime.datetime):
            if isinstance(value, str):
                try:
                    value = datetime.datetime.fromisoformat(
                        value.strip().replace("Z", "+00:00")
                    )
                except ValueError:
                    return value
            elif isinstance(value, (int, float)) and not isinstance(value, bool):
                value = datetime.datetime.fromtimestamp(
                    value / 1000, tz=datetime.timezone.utc
                )
            if isinstance(value, datetime.datetime) and value.tzinfo is not None:
                value = value.astimezone(datetime.timezone.utc).replace(tzinfo=None)
            return value
        if isinstance(like, datetime.date) and isinstance(value, str):
            try:
                return datetime.date.fromisoformat(value.strip())
            except ValueError:
                return value
        return value

    @staticmethod
    def _get_result_key_serving_key(
        serving_keys: list[ServingKey], result_dict: dict[str, dict[str, Any]]
    ) -> tuple[str]:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                f"Get result key serving key {serving_keys} from result dict {result_dict}"
            )
        result_key = []
        for sk in serving_keys:
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Get result key for serving key {sk.required_serving_key} or {sk.feature_name}"
                )
            result_key.append(
                result_dict.get(sk.required_serving_key)
                or result_dict.get(sk.feature_name)
            )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Result key: {result_key}")
        return tuple(result_key)

    @staticmethod
    def _get_prepared_statement_labels(
        with_inference_helper_column: bool = False,
        with_logging_meta_data: bool = False,
        feature_vector_with_inference_helpers: bool = False,
    ) -> list[str]:
        if with_inference_helper_column:
            prepared_statements_list = [
                OnlineStoreSqlClient.SINGLE_VECTOR_KEY,
                OnlineStoreSqlClient.BATCH_VECTOR_KEY,
                OnlineStoreSqlClient.SINGLE_HELPER_KEY,
                OnlineStoreSqlClient.BATCH_HELPER_KEY,
            ]
        else:
            prepared_statements_list = [
                OnlineStoreSqlClient.SINGLE_VECTOR_KEY,
                OnlineStoreSqlClient.BATCH_VECTOR_KEY,
            ]
        if with_logging_meta_data:
            prepared_statements_list += [
                OnlineStoreSqlClient.SINGLE_LOGGING_VECTOR_KEY,
                OnlineStoreSqlClient.BATCH_LOGGING_VECTOR_KEY,
            ]
        if feature_vector_with_inference_helpers:
            prepared_statements_list += [
                OnlineStoreSqlClient.SINGLE_VECTOR_WITH_INFERENCE_HELPERS_KEY,
                OnlineStoreSqlClient.BATCH_VECTOR_WITH_INFERENCE_HELPERS_KEY,
            ]
        return prepared_statements_list

    async def _get_connection_pool(self, default_min_size: int) -> None:
        return await util_sql._create_async_engine(
            self._online_connector,
            self._external,
            default_min_size,
            options=self._connection_options,
            hostname=self._hostname,
        )

    async def _test_connection(
        self, connection_pool: aiomysql.utils._ConnectionContextManager
    ):
        """Test the connection to the MySQL database."""
        try:
            async with connection_pool.acquire() as conn:
                await conn._connection.ping(reconnect=True)
        except Exception as e:
            _logger.error(f"Failed to connect to MySQL: {e}")
            raise e

    async def _query_async_sql(
        self,
        stmt,
        bind_params,
        connection_pool: aiomysql.utils._ConnectionContextManager,
    ):
        """Query prepared statement together with bind params using aiomysql connection pool."""
        # create connection pool
        async with connection_pool.acquire() as conn:
            # Execute the prepared statement
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(
                    f"Executing prepared statement: {stmt} with bind params: {bind_params}"
                )
            cursor = await conn.execute(stmt, bind_params)
            # Fetch the result
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug("Waiting for resultset.")
            resultset = await cursor.fetchall()
            if _logger.isEnabledFor(logging.DEBUG):
                _logger.debug(f"Retrieved resultset: {resultset}. Closing cursor.")
            await cursor.close()

        return resultset

    async def _execute_prep_statements(
        self,
        prepared_statements: dict[int, str],
        entries: list[dict[str, Any]] | dict[str, Any],
        connection_pool: aiomysql.utils._ConnectionContextManager,  # The connection pool required is passed as a parameter from the AsyncTaskThread.
    ):
        """Iterate over prepared statements to create async tasks and gather all tasks results for a given list of entries."""
        # validate if prepared_statements and entries have the same keys
        if prepared_statements.keys() != entries.keys():
            # iterate over prepared_statements and entries to find the missing key
            # remove missing keys from prepared_statements
            for key in list(prepared_statements.keys()):
                if key not in entries:
                    prepared_statements.pop(key)

        tasks = [
            asyncio.create_task(
                self._query_async_sql(
                    prepared_statements[key], entries[key], connection_pool
                ),
                name="query_prep_statement_key" + str(key),
            )
            for key in prepared_statements
        ]
        try:
            # Run the queries in parallel using asyncio.gather
            results = await asyncio.wait_for(
                asyncio.gather(*tasks),
                timeout=self.connection_options.get("query_timeout", 120)
                if self.connection_options
                else 120,
            )
        except BaseException as e:
            if isinstance(e, asyncio.TimeoutError):
                _logger.error(f"Query timed out: {e}")
            elif isinstance(e, asyncio.CancelledError):
                _logger.error(f"Failed executing prepared statements: {e}")
            # gather does not cancel the other queries when one fails, and each
            # holds a pooled connection. Settle them before the failure reaches
            # a retry, which would otherwise queue behind them for the same
            # connections.
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise

        # Create a dict of results with the prepared statement index as key
        results_dict = {}
        for i, key in enumerate(prepared_statements):
            results_dict[key] = results[i]

        return results_dict

    @property
    def feature_store_id(self) -> int:
        return self._feature_store_id

    @property
    def prepared_statement_engine(self) -> Any | None:
        """JDBC connection engine to retrieve connections to online features store from."""
        return self._prepared_statement_engine

    @prepared_statement_engine.setter
    def prepared_statement_engine(self, prepared_statement_engine: Any) -> None:
        self._prepared_statement_engine = prepared_statement_engine

    @property
    def prepared_statements(
        self,
    ) -> dict[str, list[ServingPreparedStatement]]:
        """Contains up to 4 prepared statements for single and batch vector retrieval, and single or batch inference helpers.

        The keys are the labels for the prepared statements, and the values are dictionaries of prepared statements
        with the prepared statement index as the key.
        """
        return self._prepared_statements

    @prepared_statements.setter
    def prepared_statements(
        self,
        prepared_statements: dict[str, list[ServingPreparedStatement]],
    ) -> None:
        self._prepared_statements = prepared_statements

    @property
    def parametrised_prepared_statements(
        self,
    ) -> dict[str, dict[int, sql.text]]:
        """The dict object of prepared_statements as values and keys as indices of positions in the query for selecting features from feature groups of the training dataset, used for batch retrieval."""
        return self._parametrised_prepared_statements

    @parametrised_prepared_statements.setter
    def parametrised_prepared_statements(
        self,
        parametrised_prepared_statements: dict[str, dict[int, sql.text]],
    ) -> None:
        self._parametrised_prepared_statements = parametrised_prepared_statements

    @property
    def prefix_by_serving_index(self) -> dict[int, str]:
        """The dict object of prefixes as values and keys as indices of positions in the query for selecting features from feature groups of the training dataset."""
        return self._prefix_by_serving_index

    @prefix_by_serving_index.setter
    def prefix_by_serving_index(self, prefix_by_serving_index: dict[int, str]) -> None:
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(f"Setting prefix by serving index {prefix_by_serving_index}.")
        self._prefix_by_serving_index = prefix_by_serving_index

    @property
    def serving_key_by_serving_index(
        self,
    ) -> dict[int, list[ServingKey]]:
        """The dict object of serving keys as values and keys as indices of positions in the query for selecting features from feature groups of the training dataset."""
        return self._serving_key_by_serving_index

    @property
    def feature_name_order_by_psp(self) -> dict[int, dict[str, int]]:
        """The dict object of feature names as values and keys as indices of positions in the query for selecting features from feature groups of the training dataset."""
        return self._feature_name_order_by_psp

    @property
    def skip_fg_ids(self) -> set[int]:
        """The list of feature group ids to skip when retrieving feature vectors.

        The retrieval of Feature values stored in Feature Group with embedding is handled via a separate client
        as there are not stored in RonDB.
        """
        return self._skip_fg_ids

    @property
    def serving_keys(self) -> set[ServingKey]:
        if len(self._serving_keys) > 0:
            return self._serving_keys

        if len(self.prepared_statements) == 0:
            raise ValueError(
                "Prepared statements are not initialized. Please call `init_prepared_statement` method first."
            )
        if _logger.isEnabledFor(logging.DEBUG):
            _logger.debug(
                "Build serving keys from prepared statements ignoring prefix to ensure compatibility with older version."
            )
        self._serving_keys = util._build_serving_keys_from_prepared_statements(
            self.prepared_statements[
                self.BATCH_VECTOR_KEY
            ],  # use batch to avoid issue with label_fg
            ignore_prefix=True,  # if serving_keys are not set it is because the feature view is anterior to 3.3, this ensures compatibility
        )
        return self._serving_keys

    @property
    def training_dataset_api(self) -> training_dataset_api.TrainingDatasetApi:
        return self._training_dataset_api

    @property
    def feature_view_api(self) -> feature_view_api.FeatureViewApi:
        return self._feature_view_api

    @property
    def storage_connector_api(self) -> storage_connector_api.StorageConnectorApi:
        return self._storage_connector_api

    @property
    def hostname(self) -> str:
        return self._hostname

    @property
    def connection_options(self) -> dict[str, Any]:
        return self._connection_options

    @property
    def online_connector(self) -> storage_connector.StorageConnector:
        return self._online_connector
