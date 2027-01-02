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

import contextlib
import copy
import json
import logging
import warnings
from datetime import timedelta
from typing import TYPE_CHECKING, Any, TypeVar

import humps
from hopsworks_apigen import public
from hopsworks_common import client
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core.constants import HAS_NUMPY
from hsfs import engine, storage_connector, util
from hsfs import feature_group as fg_mod
from hsfs.constructor import join as join_module
from hsfs.constructor.filter import Filter, Logic
from hsfs.constructor.lookback import Lookback
from hsfs.core import query_constructor_api, storage_connector_api
from hsfs.decorators import typechecked


if TYPE_CHECKING:
    from collections.abc import Iterator
    from datetime import date, datetime

    import numpy as np
    import pandas as pd
    import pyarrow as pa
    from hsfs.constructor.fs_query import FsQuery
    from hsfs.constructor.inference_spine import InferenceSpine
    from hsfs.feature import Feature


_logger = logging.getLogger(__name__)


if HAS_NUMPY:
    pass


def _decamelize_queries(payload: dict[str, Any]) -> dict[str, Any]:
    """`humps.decamelize`, except for the keys of an aggregate.

    They are feature names, and it would turn `amount_30d` into `amount__30d`.
    """
    decamelized = humps.decamelize(payload)
    _restore_aggregates(payload, decamelized)
    return decamelized


def _restore_aggregates(raw: Any, decamelized: Any) -> None:
    if isinstance(raw, list):
        for item, decamelized_item in zip(raw, decamelized, strict=True):
            _restore_aggregates(item, decamelized_item)
    elif isinstance(raw, dict):
        if "aggregate" in raw and (
            "leftFeatureGroup" in raw or "left_feature_group" in raw
        ):
            decamelized["aggregate"] = raw["aggregate"]
        for key in ("query", "joins"):
            if key in raw:
                _restore_aggregates(raw[key], decamelized[key])


@public
@typechecked
class Query:
    ERROR_MESSAGE_FEATURE_AMBIGUOUS = (
        "Provided feature name '{}' is ambiguous and exists in more than one feature group. "
        "Consider prepending the prefix specified in the join."
    )
    ERROR_MESSAGE_FEATURE_AMBIGUOUS_FG = (
        "Feature name '{}' is ambiguous and exists in more than one feature group. "
        "Consider accessing the feature through the feature group object when specifying the query."
    )
    ERROR_MESSAGE_FEATURE_NOT_FOUND = (
        "Feature name '{}' could not found be found in query."
    )
    ERROR_MESSAGE_FEATURE_NOT_FOUND_FG = (
        "Feature name '{}' could not be found in "
        "any of the featuregroups in this query."
    )

    def __init__(
        self,
        left_feature_group: fg_mod.FeatureGroup
        | fg_mod.ExternalFeatureGroup
        | fg_mod.SpineGroup,
        left_features: list[str | Feature | dict],
        feature_store_name: str | None = None,
        feature_store_id: int | None = None,
        left_feature_group_start_time: str | int | date | datetime | None = None,
        left_feature_group_end_time: str | int | date | datetime | None = None,
        joins: list[join_module.Join] | None = None,
        filter: Filter | Logic | dict[str, Any] | None = None,
        limit: int | None = None,
        collect: int | None = None,
        collect_order_by: str | Feature | None = None,
        collect_ascending: bool = False,
        aggregate: dict[str, list[str]] | None = None,
        aggregate_window: float | None = None,
        **kwargs,
    ) -> None:
        self._feature_store_name = feature_store_name
        self._feature_store_id = feature_store_id
        self._left_feature_group = left_feature_group
        self._left_features = util._parse_features(left_features)
        self._left_feature_group_start_time = left_feature_group_start_time
        self._left_feature_group_end_time = left_feature_group_end_time
        self._joins = joins or []
        self._filter = Logic.from_response_json(filter)
        self._limit = limit
        # Collect ("most recent N rows per entity"): set by collect(). The
        # order-by column defaults to the feature group's event_time, resolved
        # by the backend which owns the feature group metadata.
        self._collect = collect
        self._collect_order_by = collect_order_by
        self._collect_ascending = collect_ascending
        # Pushdown aggregations ("per-entity COUNT/SUM/... over a time-windowed
        # index scan"): set by aggregate(). The window is stored in seconds.
        self._aggregate = aggregate
        self._aggregate_window = aggregate_window
        # Set by the backend on a training dataset's query: the TTL in seconds of
        # the history behind collect() or aggregate(). Sent back unchanged.
        self._history_ttl: int | None = None
        # Epoch milliseconds from which a collect() or aggregate() root returns rows.
        # A filter would also remove the earlier events from the history of those rows.
        self._history_start: int | None = None
        # Lookback configuration for the feature view's joins; set only on the
        # root Query and emitted as the top-level `lookback` field on the wire.
        self._lookback: Lookback | None = None
        # Inference spine anchoring a batch-inference read, emitted as the top-level `spine` field.
        self._inference_spine: InferenceSpine | None = None
        self._python_engine: bool = engine._get_type() == "python"
        self._query_constructor_api: query_constructor_api.QueryConstructorApi = (
            query_constructor_api.QueryConstructorApi()
        )
        self._storage_connector_api: storage_connector_api.StorageConnectorApi = (
            storage_connector_api.StorageConnectorApi()
        )
        # What an online read of this query prepared: the connection and the
        # request that produced it, with its answer. The request is the key
        # because it is what the backend is asked, so anything that would change
        # the answer has already changed the key. A list of mutating methods
        # could only see mutations made through this object, and a join's
        # sub-query or a feature held by one is changed through its own.
        self._prepared_online_read: tuple[Any, str, str, Any] | None = None

    def _online_read_key(self) -> str | None:
        """The request an online read of this query would send, as a cache key.

        `None` when the query cannot be rendered, which only means this read
        prepares from scratch rather than that it cannot run.
        """
        try:
            return self.json()
        except Exception:  # noqa: BLE001 - a key is an optimisation, never a failure
            _logger.debug("Query could not be rendered for reuse", exc_info=True)
            return None

    def _prep_read(
        self, online: bool, read_options: dict[str, Any], reuse_prepared: bool = True
    ) -> tuple[str | dict[str, Any], storage_connector.StorageConnector | None]:
        """Prepare this query for reading.

        Parameters:
            online: Read from the online store.
            read_options: Engine-specific read options.
            reuse_prepared: Whether an online read may come from, and go into,
                what this query last prepared. A caller that changes the query
                for the length of one read, as `show` does with its row count,
                passes `False`: what it prepares describes its own arguments
                rather than the query, and must not become what the next
                ordinary read of this query runs.
        """
        self._check_read_supported(online)

        if online:
            # Building the query and fetching the connector are both backend
            # calls, and neither answer changes while the query does not. They
            # are kept per connection, so a re-login prepares again rather than
            # reading through credentials that are no longer the session's.
            connection = client._get_instance()
            key = self._online_read_key() if reuse_prepared else None
            prepared = self._prepared_online_read
            if (
                key is not None
                and prepared is not None
                and prepared[0] is connection
                and prepared[1] == key
            ):
                return prepared[2], prepared[3]
            fs_query = self._query_constructor_api._construct_query(self)
            sql_query = self._to_string(fs_query, online)
            online_conn = self._storage_connector_api._get_online_connector(
                self._feature_store_id
            )
            if key is not None:
                self._prepared_online_read = (connection, key, sql_query, online_conn)
        else:
            online_conn = None

            if engine._get_instance()._is_flyingduck_query_supported(
                self, read_options
            ):
                # The FlyingDuck (Hopsworks Query Service) payload is build in the backend
                sql_query = self._query_constructor_api._construct_query(self, hqs=True)
                self._check_spine_applied(sql_query)
            else:
                fs_query = self._query_constructor_api._construct_query(self)
                self._check_spine_applied(fs_query)

                if self._inference_spine is not None:
                    # Spark reads the spine from a session temporary view, not from the file the
                    # Hopsworks Query Service reads, so nothing is uploaded on this path.
                    engine._get_instance()._register_spine_temporary_view(
                        self._inference_spine,
                        self._inference_spine.table_name,
                    )

                if fs_query.pushdown_query is not None:
                    engine_instance = engine._get_instance()
                    if engine_instance._is_source_pushdown_supported():
                        return (
                            engine_instance._register_pushdown_query(fs_query),
                            online_conn,
                        )
                    _logger.debug(
                        "The query can be pushed down to its source, but the current engine "
                        "cannot execute it. Reading each feature group separately instead."
                    )

                sql_query = self._to_string(fs_query, online)
                # Register on demand feature groups as temporary tables
                if isinstance(self._left_feature_group, fg_mod.SpineGroup):
                    fs_query._register_external(self._left_feature_group.dataframe)
                else:
                    fs_query._register_external()

                # In delta cdc queries return duplicate rows for upserts with old and new values
                # as well as deleted rows. To avoid this, we set is_cdc_query to True to filter out
                # on the cdc metadata columns.
                is_cdc_query = bool(self.left_feature_group_start_time)

                # Register on hudi/delta/iceberg feature groups as temporary tables
                fs_query._register_delta_tables(
                    feature_store_id=self._feature_store_id,
                    feature_store_name=self._feature_store_name,
                    read_options=read_options,
                    is_cdc_query=is_cdc_query,
                )

                fs_query._register_hudi_tables(
                    self._feature_store_id,
                    self._feature_store_name,
                    read_options,
                )

                fs_query._register_iceberg_tables(
                    self._feature_store_id,
                    self._feature_store_name,
                    read_options,
                )

        return sql_query, online_conn

    @public
    def check_and_warn_ambiguous_features(self) -> None:
        """Function that fetches ambiguous features from a query and displays a warning."""
        self._ambiguous_features_in_query = self.get_ambiguous_features()
        if self._ambiguous_features_in_query:
            ambiguous_features_warning_str = (
                "Ambiguous features detected during query construction."
            )
            for (
                feature,
                feature_group_names,
            ) in self._ambiguous_features_in_query.items():
                ambiguous_features_warning_str += f"The feature `{feature}` is present in feature groups {sorted(feature_group_names)}. "
            ambiguous_features_warning_str += "Automatically prefixing features selected using these feature groups with the feature group name."
            _logger.warning(ambiguous_features_warning_str.strip())

    def _extract_feature_to_feature_group_mapping_joins(
        self,
        joins: list[join_module.Join],
        ambiguous_feature_feature_group_mapping: dict[str, set[str]],
    ) -> tuple[dict[str, set[str]], set[str]]:
        """Function that extracts all the features in the list of joins and maps them to the feature group they are selected from.

        The function will return a dictionary that maps the feature names to the set of feature group names and version they are selected from.

        Parameters:
            joins: List of joins in the query.
            ambiguous_feature_feature_group_mapping: Dictionary with feature name to feature group names and version.

        Returns:
            Dictionary with feature name as key and set of feature groups name and version they are selected from as value.
        """
        for query_join in joins:
            query = query_join._query
            join_prefix = query_join.prefix

            join_features = {
                feature._get_fully_qualified_feature_name(
                    feature_group=query._left_feature_group, prefix=join_prefix
                )
                for feature in query._left_features
            }

            for feature in join_features:
                ambiguous_feature_feature_group_mapping[feature] = (
                    ambiguous_feature_feature_group_mapping.get(feature, set()).union(
                        [
                            f"{query._left_feature_group.name} version {query._left_feature_group.version}"
                        ]
                    )
                )

            if query.joins:
                ambiguous_feature_feature_group_mapping = (
                    self._extract_feature_to_feature_group_mapping_joins(
                        query.joins,
                        ambiguous_feature_feature_group_mapping,
                    )
                )

        return ambiguous_feature_feature_group_mapping

    @public
    def get_ambiguous_features(self: Query) -> dict[str, set[str]]:
        """Function to check ambiguous features in the query. The function will return a dictionary with feature name of the ambiguous features as key and list feature groups they are in as value.

        Returns:
            Dictionary with ambiguous feature name as key and corresponding set of feature group names and version as value.
        """
        query_feature_feature_group_mapping: dict[str, set[str]] = {}

        query_feature_feature_group_mapping = {
            feature._get_fully_qualified_feature_name(
                feature_group=self._left_feature_group
            ): {
                f"{self._left_feature_group.name} version {self._left_feature_group.version}"
            }
            for feature in self._left_features
        }

        query_feature_feature_group_mapping = self._extract_feature_to_feature_group_mapping_joins(
            joins=self._joins,
            ambiguous_feature_feature_group_mapping=query_feature_feature_group_mapping,
        )

        ambiguous_feature_feature_group_mapping = {}

        for feature_name, feature_groups in query_feature_feature_group_mapping.items():
            if len(feature_groups) > 1:
                ambiguous_feature_feature_group_mapping[feature_name] = feature_groups

        return ambiguous_feature_feature_group_mapping

    @public
    def read(
        self,
        online: bool = False,
        dataframe_type: str = "default",
        read_options: dict[str, Any] | None = None,
        start_time: str | int | date | datetime | None = None,
        end_time: str | int | date | datetime | None = None,
    ) -> (
        pd.DataFrame
        | np.ndarray
        | list[list[Any]]
        | TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
    ):
        """Read the specified query into a DataFrame.

        It is possible to specify the storage (online/offline) to read from and the
        type of the output DataFrame (Spark, Pandas, Numpy, Python Lists).

        Warning: External Feature Group Engine Support
            **Spark only**

            Reading a Query containing an External Feature Group directly into a
            Pandas Dataframe using Python/Pandas as Engine is not supported,
            however, you can use the Query API to create Feature Views/Training
            Data containing External Feature Groups.

        Example: Reading with filters and time-based filtering:
            ```python
            fg = fs.get_feature_group(...)
            # Using strings
            fg.filter(fg.category == "A").read(start_time="2024-01-01", end_time="2024-01-31")
            # Using datetime objects
            from datetime import datetime
            fg.filter(fg.category == "A").read(start_time=datetime(2024, 1, 1), end_time=datetime(2024, 1, 31))
            # Reading data from yesterday to now
            from datetime import datetime, timedelta
            fg.filter(fg.category == "A").read(start_time=datetime.now() - timedelta(days=1), end_time=datetime.now())
            ```

        Parameters:
            online: Read from online storage.
            dataframe_type: DataFrame type to return.
            read_options:
                Dictionary of read options for Spark in spark engine.
                Only for python engine:
                * key `"arrow_flight_config"` to pass a dictionary of arrow flight configurations.
                  For example: `{"arrow_flight_config": {"timeout": 900}}`
                `None` is converted to `{}`.
            start_time:
                Filter data to only include records where the event_time column of the
                left feature group is greater than start_time.
                Can be a `datetime`, `date`, Unix timestamp (int), pandas `Timestamp`, or a string
                formatted as `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`,
                or `%Y-%m-%d %H:%M:%S.%f`.
            end_time:
                Filter data to only include records where the event_time column of the
                left feature group is less than end_time.
                Can be a `datetime`, `date`, Unix timestamp (int), pandas `Timestamp`, or a string
                formatted as `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, `%Y-%m-%d %H:%M:%S`,
                or `%Y-%m-%d %H:%M:%S.%f`.

        Returns:
            DataFrame depending on the chosen type.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If start_time or end_time
                is specified but no event_time column is defined for the left feature group.
        """
        if start_time is not None or end_time is not None:
            if self._left_feature_group.event_time is None:
                raise FeatureStoreException(
                    "Cannot filter by start_time/end_time: no event_time column is defined "
                    "for the left feature group. Set event_time when creating the feature group "
                    "to enable time-based filtering."
                )
            return self._read_with_time_filter(
                online, dataframe_type, read_options, start_time, end_time
            )

        if not isinstance(online, bool):
            warnings.warn(
                f"Passed {online} as value to online kwarg for `read` method. The `online` parameter is expected to be a boolean"
                " to specify whether to read from the Online Feature Store.",
                stacklevel=1,
            )
        self._check_read_supported(online)
        if online and self._left_feature_group.embedding_index:
            return engine._get_instance()._read_vector_db(
                self._left_feature_group,
                n=self._limit,
                dataframe_type=dataframe_type,
                filter=self._filter,
            )
        self.check_and_warn_ambiguous_features()
        if not read_options:
            read_options = {}
        # When the left FG has partitioned_by set, add grain-column
        # predicates equivalent to any event_time range filter — the grain
        # columns are real partition columns, so every engine prunes on them.
        # Apply the augmented filter only for the duration of SQL generation
        # and restore the original afterwards, so reading the same Query
        # instance repeatedly does not keep nesting AND clauses into _filter.
        original_filter = self._filter
        if not online:
            from hsfs.constructor.partitioned_by_translator import _augment_filter

            self._filter = _augment_filter(self._filter, self._left_feature_group)
        try:
            sql_query, online_conn = self._prep_read(online, read_options)
        finally:
            self._filter = original_filter

        schema = None
        if (
            read_options
            and "pandas_types" in read_options
            and read_options["pandas_types"]
        ):
            schema = self.features
            if len(self.joins) > 0 or None in [f.type for f in schema]:
                raise ValueError(
                    "Pandas types casting only supported for feature_group.read()/query.select_all()"
                )

        # Spark limits the DataFrame before it converts it to the requested type: converting first would
        # collect every row on the driver.
        limit_in_spark = self._limit is not None and engine._get_type().startswith(
            "spark"
        )
        result = engine._get_instance()._sql(
            sql_query,
            self._feature_store_name,
            online_conn,
            "default" if limit_in_spark else dataframe_type,
            read_options,
            schema,
        )
        if limit_in_spark:
            return engine._get_instance()._return_dataframe_type(
                result.limit(self._limit), dataframe_type
            )
        return self._apply_limit(result)

    def _apply_limit(self, result):
        # The query service stops at the limit itself; the Python engine, when it falls back from the query
        # service, runs the backend's SQL, which carries no limit.
        if self._limit is None or result is None:
            return result
        if hasattr(result, "head"):
            return result.head(self._limit)
        return result[: self._limit]

    @public
    @contextlib.contextmanager
    def read_batches(
        self,
        online: bool = False,
        batch_size: int = 10_000,
        read_options: dict[str, Any] | None = None,
    ) -> Iterator[Iterator[pa.RecordBatch]]:
        """Read the query as Arrow record batches, without materialising the result.

        `read()` builds the whole result before it returns, so a caller waits for
        the last row to see the first and holds the result in memory. This hands
        back batches as they arrive: what is held is a batch, not a result.

        The batches are Arrow, so a caller that wants Arrow is not made to go
        through pandas first. Rows arrive in whatever order the engine produces
        them, exactly as `read()` receives them.

        Every batch of one read shares one schema. For an online read the column
        types are this query's own feature types, so a batch that happens to be
        entirely null describes its columns the same way a full one does and a
        decimal keeps its declared precision and scale. A column whose declared
        type has no Arrow equivalent is settled by the first batch instead.

        Filters and projections are pushed down as they are for `read()`.

        Info: Requires the Python engine, ~=5.1.0
            Offline reads stream through the Hopsworks Query Service.

        Parameters:
            online: Whether to read from the online feature store.
            batch_size: Rows an online read fetches at a time.
            read_options: Additional read options, as for `read()`.

        Yields:
            An iterator of `pyarrow.RecordBatch`.

        Raises:
            hopsworks.client.exceptions.FeatureStoreException: If the engine cannot stream a read.

        Example:
            ```python
            with query.read_batches(online=True, batch_size=5000) as batches:
                for batch in batches:
                    process(batch)
            ```

            Leaving the `with` block closes the cursor or the stream, whether the
            caller read every batch or stopped early.
        """
        if batch_size < 1:
            raise ValueError("batch_size must be at least 1.")
        read_options = read_options or {}
        engine_instance = engine._get_instance()
        if not hasattr(engine_instance, "_stream_batches"):
            raise FeatureStoreException(
                "Reading in batches requires the Python engine; "
                "this connection uses a different one."
            )

        # Same augmented filter as read(), applied only while the SQL is built.
        original_filter = self._filter
        if not online:
            from hsfs.constructor.partitioned_by_translator import _augment_filter

            self._filter = _augment_filter(self._filter, self._left_feature_group)
        try:
            sql_query, online_conn = self._prep_read(online, read_options)
        finally:
            self._filter = original_filter

        batches = engine_instance._stream_batches(
            sql_query,
            online_conn,
            read_options,
            online,
            batch_size,
            read_options.get("arrow_flight_config"),
            # The query's own types, so every batch of this read describes its
            # columns the same way rather than following the values it holds.
            schema=self._output_features(),
        )
        try:
            yield batches
        finally:
            # Runs the generator's own cleanup, which releases the cursor or
            # cancels the stream, so an early exit does not leave the server
            # producing a result nobody will take. An engine that hands back a
            # plain iterator has nothing to release.
            close = getattr(batches, "close", None)
            if close is not None:
                close()

    def _output_features(self) -> list[Feature]:
        """The query's features named as the columns of its SQL output, join prefixes included."""
        features = list(self._left_features)
        for join_obj in self.joins:
            for feat in join_obj.query._left_features:
                if join_obj.prefix:
                    feat = copy.copy(feat)
                    feat.name = join_obj.prefix + feat.name
                features.append(feat)
        return features

    def _read_with_time_filter(
        self,
        online: bool,
        dataframe_type: str,
        read_options: dict[str, Any] | None,
        start_time: str | int | date | datetime | None,
        end_time: str | int | date | datetime | None,
    ) -> (
        pd.DataFrame
        | np.ndarray
        | list[list[Any]]
        | TypeVar("pyspark.sql.DataFrame")
        | TypeVar("pyspark.RDD")
    ):
        """Internal method to handle read with time-based filtering on event_time."""
        event_time_feature = self._left_feature_group.get_feature(
            self._left_feature_group.event_time
        )
        original_start = self._history_start
        if not online and (self._collect is not None or self._aggregate):
            start = util._convert_event_time_to_timestamp(start_time)
            if start is not None:
                self._history_start = start
                start_time = None
        time_filter = util._build_time_filter(event_time_feature, start_time, end_time)
        try:
            query = self if time_filter is None else self.filter(time_filter)
            return query.read(
                online=online,
                dataframe_type=dataframe_type,
                read_options=read_options,
            )
        finally:
            self._history_start = original_start

    @public
    def show(self, n: int, online: bool = False) -> list[list[Any]]:
        """Show the first N rows of the Query.

        Example: Show the first 10 rows
            ```python
            fg1 = fs.get_feature_group("...")
            fg2 = fs.get_feature_group("...")

            query = fg1.select_all().join(fg2.select_all())

            query.show(10)
            ```

        Parameters:
            n: Number of rows to show.
            online: Show from online storage.

        Returns:
            A list of rows, where each row is represented as a list of feature values.
        """
        self._check_read_supported(online)
        read_options = {}
        if online and self._left_feature_group.embedding_index:
            return engine._get_instance()._read_vector_db(
                self._left_feature_group, n, filter=self._filter
            )
        previous_limit = self._limit
        try:
            self._limit = n
            # This preparation describes `n`, not the query, so it neither comes
            # from nor becomes what an ordinary read of this query runs.
            sql_query, online_conn = self._prep_read(
                online, read_options, reuse_prepared=False
            )
        finally:
            self._limit = previous_limit
        return engine._get_instance()._show(
            sql_query, self._feature_store_name, n, online_conn, read_options
        )

    @public
    def join(
        self,
        sub_query: Query,
        on: list[str] | None = None,
        left_on: list[str] | None = None,
        right_on: list[str] | None = None,
        join_type: str | None = "left",
        prefix: str | None = None,
    ) -> Query:
        """Join Query with another Query.

        If no join keys are specified, Hopsworks will use the maximal matching subset of
        the primary keys of the feature groups you are joining.

        Example: Join two feature groups
            ```python
            fg1 = fs.get_feature_group("...")
            fg2 = fs.get_feature_group("...")

            query = fg1.select_all().join(fg2.select_all())
            ```

        Example: More complex join
            ```python
            fg1 = fs.get_feature_group("...")
            fg2 = fs.get_feature_group("...")
            fg3 = fs.get_feature_group("...")

            query = fg1.select_all()
                    .join(fg2.select_all(), on=["date", "location_id"])
                    .join(fg3.select_all(), left_on=["location_id"], right_on=["id"], join_type="left")
            ```

        Parameters:
            sub_query: Right-hand side query to join.
            on: List of feature names to join on if they are available in both
                feature groups.
                Defaults to `[]`.
            left_on: List of feature names to join on from the left feature group of the
                join.
                Defaults to `[]`.
            right_on: List of feature names to join on from the right feature group of
                the join.
                Defaults to `[]`.
            join_type:
                Type of join to perform, can be `"inner"`, `"outer"`, `"left"` or `"right"`.
            prefix: User provided prefix to avoid feature name clash. If no prefix was provided and there is feature
                name clash then prefixes will be automatically generated and applied. Generated prefix is feature group
                alias in the query (e.g. fg1, fg2). Prefix is applied to the right feature group of the query.

        Returns:
            A new Query object representing the join.
        """
        self._joins.append(
            join_module.Join(
                sub_query,
                on or [],
                left_on or [],
                right_on or [],
                join_type.upper(),
                prefix,
            )
        )

        return self

    @public
    def as_of(
        self,
        wallclock_time: str | int | datetime | date | None = None,
        exclude_until: str | int | datetime | date | None = None,
    ) -> Query:
        """Perform time travel on the given Query.

        Warning: Pyspark/Spark Only
            Apache HUDI exclusively supports Time Travel and Incremental Query via Spark Context

        This method returns a new Query object at the specified point in time. Optionally, commits before a
        specified point in time can be excluded from the query. The Query can then either be read into a Dataframe
        or used further to perform joins or construct a training dataset.

        Example: Reading features at a specific point in time
            ```python
            fs = project.get_feature_store()
            query = fs.get_feature_group("example_feature_group", 1).select_all()
            query.as_of("2020-10-20 07:34:11").read().show()
            ```

        Example: Reading commits incrementally between specified points in time
            ```python
            fs = project.get_feature_store()
            query = fs.get_feature_group("example_feature_group", 1).select_all()
            query.as_of("2020-10-20 07:34:11", exclude_until="2020-10-19 07:34:11").read().show()
            ```

        The first parameter is inclusive while the latter is exclusive.
        That means, in order to query a single commit, you need to query that commit time
        and exclude everything just before the commit.

        Example: Reading only the changes from a single commit
            ```python
            fs = project.get_feature_store()
            query = fs.get_feature_group("example_feature_group", 1).select_all()
            query.as_of("2020-10-20 07:31:38", exclude_until="2020-10-20 07:31:37").read().show()
            ```

        When no wallclock_time is given, the latest state of features is returned. Optionally, commits before
        a specified point in time can still be excluded.

        Example: Reading the latest state of features, excluding commits before a specified point in time
            ```python
            fs = project.get_feature_store()
            query = fs.get_feature_group("example_feature_group", 1).select_all()
            query.as_of(None, exclude_until="2020-10-20 07:31:38").read().show()
            ```

        Note that the interval will be applied to all joins in the query.
        If you want to query different intervals for different feature groups in
        the query, you have to apply them in a nested fashion:
        ```python
        query1.as_of(..., ...)
            .join(query2.as_of(..., ...))
        ```

        If instead you apply another `as_of` selection after the join, all
        joined feature groups will be queried with this interval:
        ```python
        query1.as_of(..., ...)  # as_of is not applied
            .join(query2.as_of(..., ...))  # as_of is not applied
            .as_of(..., ...)
        ```

        Warning:
            This function only works for queries on feature groups with time_travel_format
            'HUDI', 'DELTA' or 'ICEBERG', and only with the Spark engine.

        Warning:
            Excluding commits via exclude_until is only possible within the range of the Hudi active timeline.
            By default, Hudi keeps the last 20 to 30 commits in the active timeline.
            If you need to keep a longer active timeline, you can overwrite the options:
            `hoodie.keep.min.commits` and `hoodie.keep.max.commits`
            when calling the `insert()` method.

        Parameters:
            wallclock_time: Read data as of this point in time.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, or `%Y-%m-%d %H:%M:%S`.
            exclude_until: Exclude commits until this point in time. Strings should be formatted in one of the
                following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, or `%Y-%m-%d %H:%M:%S`.

        Returns:
            The query object with the applied time travel condition.
        """
        wallclock_timestamp = util._convert_event_time_to_timestamp(wallclock_time)

        exclude_until_timestamp = util._convert_event_time_to_timestamp(exclude_until)

        for _join in self._joins:
            _join.query.left_feature_group_end_time = wallclock_timestamp
            _join.query.left_feature_group_start_time = exclude_until_timestamp
        self.left_feature_group_end_time = wallclock_timestamp
        self.left_feature_group_start_time = exclude_until_timestamp
        return self

    @public
    def pull_changes(
        self,
        wallclock_start_time: str | int | date | datetime,
        wallclock_end_time: str | int | date | datetime,
    ) -> Query:
        """Same as `as_of` method, kept for backward compatibility.

        Warning: Deprecated
            `pull_changes` method is deprecated.
            Use `as_of(end_wallclock_time, exclude_until=start_wallclock_time) instead.

        Parameters:
            wallclock_start_time:
                Start time of the interval to pull changes for.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, or `%Y-%m-%d %H:%M:%S`.
            wallclock_end_time:
                End time of the interval to pull changes for.
                Strings should be formatted in one of the following formats `%Y-%m-%d`, `%Y-%m-%d %H`, `%Y-%m-%d %H:%M`, or `%Y-%m-%d %H:%M:%S`.

        Returns:
            The query object with the applied time travel condition.
        """
        self.left_feature_group_start_time = util._convert_event_time_to_timestamp(
            wallclock_start_time
        )
        self.left_feature_group_end_time = util._convert_event_time_to_timestamp(
            wallclock_end_time
        )
        return self

    @public
    def filter(self, f: Filter | Logic) -> Query:
        """Apply filter to the feature group.

        Selects all features and returns the resulting `Query` with the applied filter.

        Example:
            ```python

            from hsfs.feature import Feature

            query.filter(Feature("weekly_sales") > 1000)
            query.filter(Feature("name").like("max%"))

            ```

        If you are planning to join the filtered feature group later on with another
        feature group, make sure to select the filtered feature explicitly from the
        respective feature group:
        ```python
        query.filter(fg.feature1 == 1).show(10)
        ```

        Composite filters require parenthesis and symbols for logical operands (e.g. `&`, `|`, ...):
        ```python
        query.filter((fg.feature1 == 1) | (fg.feature2 >= 2))
        ```

        Example: Filters are fully compatible with joins
            ```python
            fg1 = fs.get_feature_group("...")
            fg2 = fs.get_feature_group("...")
            fg3 = fs.get_feature_group("...")

            query = fg1.select_all()
                .join(fg2.select_all(), on=["date", "location_id"])
                .join(fg3.select_all(), left_on=["location_id"], right_on=["id"], join_type="left")
                .filter((fg1.location_id == 10) | (fg1.location_id == 20))
            ```

        Example: Filters can be applied at any point of the query
            ```python
            fg1 = fs.get_feature_group("...")
            fg2 = fs.get_feature_group("...")
            fg3 = fs.get_feature_group("...")

            query = fg1.select_all()
                .join(fg2.select_all().filter(fg2.avg_temp >= 22), on=["date", "location_id"])
                .join(fg3.select_all(), left_on=["location_id"], right_on=["id"], join_type="left")
                .filter(fg1.location_id == 10)
            ```

        Parameters:
            f: Filter object.

        Returns:
            The query object with the applied filter.
        """
        if self._filter is None:
            if isinstance(f, Filter):
                self._filter = Logic._Single(left_f=f)
            elif isinstance(f, Logic):
                self._filter = f
            else:
                raise TypeError(f"Expected type `Filter` or `Logic`, got `{type(f)}`")
        elif self._filter is not None:
            self._filter = self._filter & f

        return self

    @public
    def limit(self, n: int) -> Query:
        """Limit the number of rows returned by the query.

        Example:
            ```python
            fg = fs.get_feature_group("...")
            query = fg.select_all().limit(100)
            ```

        Parameters:
            n: Maximum number of rows to return.

        Returns:
            The query object with the applied limit.
        """
        self._limit = n
        return self

    @public
    def collect(
        self,
        n: int,
        order_by: str | Feature | None = None,
        ascending: bool = False,
    ) -> Query:
        """Collect the most recent `n` rows per entity for this query.

        `collect` is the user-facing name for the "limit with order by"
        transformation: it returns up to `n` rows per entity, ordered by the
        feature group's event-time column.
        When the query is used to define a feature view, the selected features of
        this feature group fold into a single feature named `<feature_group>_collect`
        of type `array<struct<order_column, value_columns...>>`, served identically
        offline (training data) and online (`get_feature_vector(s)`).

        `collect` is not terminal: it returns the query so you can keep building,
        for example joining in features from other feature groups.

        Example:
            ```python
            fg = fs.get_feature_group("events_fg")
            query = fg.select_all().filter(fg.event_type == "x").collect(100)
            ```

        Parameters:
            n: Maximum number of rows to collect per entity.
            order_by: Column to order by, defaults to the feature group's event_time.
            ascending: Order ascending instead of descending (most recent first).

        Returns:
            The query object with the applied collect.
        """
        if isinstance(n, bool) or not isinstance(n, int):
            # the backend field is an integer; True or 2.5 would fail or coerce later
            raise TypeError(f"collect(n): n must be an int, got {type(n).__name__}")
        if n <= 0:
            raise ValueError("collect(n): n must be a positive integer")
        if self._aggregate is not None:
            raise ValueError(
                "collect() and aggregate() are mutually exclusive on the same query"
            )
        if isinstance(order_by, str):
            # feature names are lower-cased in the feature store; normalize like
            # Feature does so the backend lookup matches
            order_by = util._autofix_feature_name(order_by, warn=True)
        self._collect = n
        self._collect_order_by = order_by
        self._collect_ascending = ascending
        return self

    _AGGREGATE_FUNCTIONS = ("count", "sum", "min", "max", "avg")
    _AGGREGATE_NARY_FUNCTIONS = ("greatest", "least")

    @public
    def aggregate(
        self,
        aggregations: dict[str, list[str]],
        window: float | timedelta | None = None,
        group_by: list[str] | None = None,
    ) -> Query:
        """Aggregate features per entity as pushdown aggregations.

        Each (feature, function) pair becomes one scalar output feature computed
        over the entity's rows, optionally bounded by a trailing time window on
        the feature group's event-time column.
        Online, the aggregation is pushed down to the RonDB data nodes; offline,
        the same trailing window is applied per training-data row, keeping
        train/serve consistency.

        Three key forms are supported, covering RonSQL's full aggregation surface:
        a feature name with `count`, `sum`, `min`, `max` or `avg`; the special key
        `"*"` with `count` for a row count (`COUNT(*)`, output feature `count`);
        and a comma-separated list of two or more features with `greatest` or
        `least`, aggregating the per-row n-ary maximum/minimum over the entity's
        rows (output feature `<a>_<b>_greatest`).

        `aggregate` is not terminal: it returns the query so you can keep
        building, for example joining in features from other feature groups.
        It is mutually exclusive with [`Query.collect`][hsfs.constructor.query.Query.collect]
        on the same query.

        Example:
            ```python
            fg = fs.get_feature_group("transactions")
            query = fg.select(["amount"]).aggregate(
                {
                    "amount": ["count", "sum", "avg"],
                    "*": ["count"],                       # row count
                    "amount_in,amount_out": ["greatest"],  # max of per-row GREATEST
                },
                window=timedelta(days=30),
            )
            ```

        Parameters:
            aggregations: Mapping of feature name (or `"*"`, or a comma-separated
                feature list for `greatest`/`least`) to the aggregation functions
                to apply.
            window: Optional trailing time window over the feature group's
                event-time column, as seconds or a timedelta.
                If the feature group has a TTL, the window must not exceed it.
            group_by: Reserved for sub-entity grouping; not yet supported.

        Returns:
            The query object with the applied aggregations.
        """
        if self._collect is not None:
            raise ValueError(
                "collect() and aggregate() are mutually exclusive on the same query"
            )
        if group_by is not None:
            raise ValueError(
                "aggregate(group_by=...) is not supported yet; aggregations group "
                "by the entity key"
            )
        if not aggregations:
            raise ValueError("aggregate(): at least one aggregation is required")
        for feature_name, functions in aggregations.items():
            if not functions:
                raise ValueError(
                    f"aggregate(): no functions given for feature '{feature_name}'"
                )
            fns = [fn.lower() for fn in functions]
            if feature_name == "*":
                if any(fn != "count" for fn in fns):
                    raise ValueError(
                        "aggregate(): the '*' key supports only 'count' (COUNT(*))"
                    )
            elif "," in feature_name:
                parts = [part.strip() for part in feature_name.split(",")]
                if len(parts) < 2 or any(not part for part in parts):
                    raise ValueError(
                        "aggregate(): a greatest/least key must list two or more "
                        f"features, got '{feature_name}'"
                    )
                for fn in fns:
                    if fn not in self._AGGREGATE_NARY_FUNCTIONS:
                        raise ValueError(
                            f"aggregate(): multi-feature keys support only "
                            f"{', '.join(self._AGGREGATE_NARY_FUNCTIONS)}; got '{fn}'"
                        )
            else:
                for fn in fns:
                    if fn not in self._AGGREGATE_FUNCTIONS:
                        raise ValueError(
                            f"aggregate(): unsupported function '{fn}' for feature "
                            f"'{feature_name}'; allowed: "
                            f"{', '.join(self._AGGREGATE_FUNCTIONS)}"
                        )
        if isinstance(window, timedelta):
            window = window.total_seconds()
        if window is not None:
            if isinstance(window, bool) or not isinstance(window, (int, float)):
                raise TypeError(
                    "aggregate(): window must be seconds (int/float/timedelta), "
                    f"got {type(window).__name__}"
                )
            if window <= 0:
                raise ValueError("aggregate(): window must be positive")
            if window != int(window):
                # the backend window is whole seconds; silently truncating a
                # fractional window would change which rows the read matches
                raise ValueError(
                    "aggregate(): window must be a whole number of seconds, "
                    f"got {window}"
                )
            window = int(window)

        def normalize_key(name: str) -> str:
            # feature names are lower-cased in the feature store; normalize each
            # (comma-separated) part like Feature does so the backend lookup matches
            if name == "*":
                return name
            return ",".join(
                util._autofix_feature_name(part.strip(), warn=True)
                for part in name.split(",")
            )

        # keys that differ only in spelling ("a,b" and "a, b") name the same features,
        # so their functions merge instead of the later key replacing the earlier one
        merged: dict[str, list[str]] = {}
        for name, fns in aggregations.items():
            functions = merged.setdefault(normalize_key(name), [])
            for fn in fns:
                if fn.lower() not in functions:
                    functions.append(fn.lower())
        self._aggregate = merged
        self._aggregate_window = window
        return self

    def json(self) -> str:
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self) -> dict[str, Any]:
        # collect_order_by may be a Feature or a column-name string; the backend
        # expects a column name, so serialize a Feature to its name.
        collect_order_by = (
            self._collect_order_by.name
            if hasattr(self._collect_order_by, "name")
            else self._collect_order_by
        )
        payload: dict[str, Any] = {
            "featureStoreName": self._feature_store_name,
            "featureStoreId": self._feature_store_id,
            "leftFeatureGroup": self._left_feature_group,
            "leftFeatures": self._left_features,
            "leftFeatureGroupStartTime": self._left_feature_group_start_time,
            "leftFeatureGroupEndTime": self._left_feature_group_end_time,
            "joins": self._joins,
            "filter": self._filter,
            "limit": self._limit,
            "collect": self._collect,
            "collectOrderBy": collect_order_by,
            "collectAscending": self._collect_ascending,
            "aggregate": self._aggregate,
            "aggregateWindow": self._aggregate_window,
            "hiveEngine": self._python_engine,
        }
        # Only a backend that sent the commit id reads it, so an older one never sees the field.
        if getattr(self, "_left_feature_group_end_commit_id", None) is not None:
            payload["leftFeatureGroupEndCommitId"] = (
                self._left_feature_group_end_commit_id
            )
        if self._history_ttl is not None:
            payload["historyTtl"] = self._history_ttl
        if self._history_start is not None:
            payload["historyStart"] = self._history_start
        if self._lookback is not None:
            payload["lookback"] = self._lookback.to_dict()
        if self._inference_spine is not None:
            payload["spine"] = self._inference_spine.to_dict()
        return payload

    @classmethod
    def from_response_json(cls, json_dict: dict[str, Any]) -> Query:
        json_decamelized = _decamelize_queries(json_dict)
        feature_group_json = json_decamelized["left_feature_group"]
        if (
            feature_group_json["type"] == "onDemandFeaturegroupDTO"
            and not feature_group_json["spine"]
        ):
            feature_group_obj = fg_mod.ExternalFeatureGroup.from_response_json(
                feature_group_json
            )
        elif (
            feature_group_json["type"] == "onDemandFeaturegroupDTO"
            and feature_group_json["spine"]
        ):
            feature_group_obj = fg_mod.SpineGroup.from_response_json(feature_group_json)
        else:
            feature_group_obj = fg_mod.FeatureGroup.from_response_json(
                feature_group_json
            )
        q = cls(
            left_feature_group=feature_group_obj,
            left_features=json_decamelized["left_features"],
            feature_store_name=json_decamelized.get("feature_store_name", None),
            feature_store_id=json_decamelized.get("feature_store_id", None),
            left_feature_group_start_time=json_decamelized.get(
                "left_feature_group_start_time", None
            ),
            left_feature_group_end_time=json_decamelized.get(
                "left_feature_group_end_time", None
            ),
            joins=[
                join_module.Join.from_response_json(_join)
                for _join in json_decamelized.get("joins", [])
            ],
            filter=json_decamelized.get("filter", None),
            limit=json_decamelized.get("limit", None),
            collect=json_decamelized.get("collect", None),
            collect_order_by=json_decamelized.get("collect_order_by", None),
            # `or False` also absorbs an explicit "collectAscending": null on the wire
            collect_ascending=json_decamelized.get("collect_ascending", False) or False,
            aggregate=json_decamelized.get("aggregate", None),
            aggregate_window=json_decamelized.get("aggregate_window", None),
        )
        q._left_feature_group_end_commit_id = json_decamelized.get(
            "left_feature_group_end_commit_id", None
        )
        q._history_ttl = json_decamelized.get("history_ttl", None)
        q._history_start = json_decamelized.get("history_start", None)
        # Restore Lookback from the wire payload so cross-process consumers
        # that reconstruct a Query from JSON keep the lookback. Local-process
        # callers attach `_lookback` themselves after this method returns.
        q._lookback = Lookback.from_response_json(json_decamelized.get("lookback"))
        return q

    def _check_spine_applied(self, fs_query: FsQuery) -> None:
        """Refuse to run a spine query the backend did not resolve.

        An older backend ignores the spine and answers the ordinary batch query, which reads the
        root feature group with no time bounds and can return any number of historical rows. The
        row count is therefore no evidence either way; the acknowledgement is.
        """
        if self._inference_spine is not None and not fs_query.spine_applied:
            raise FeatureStoreException(
                "This Hopsworks cluster does not support ASOF batch inference: the backend did not"
                " apply the inference spine. Upgrade the cluster, or call get_batch_data() with"
                " start_time/end_time instead of spine_df/prediction_times."
            )

    def _check_read_supported(self, online: bool) -> None:
        if not online:
            return
        if not isinstance(online, bool):
            warnings.warn(
                f"Passed {online} as value to online kwarg for `read` method. The `online` parameter is expected to be a boolean"
                " to specify whether to read from the Online Feature Store.",
                stacklevel=1,
            )
        has_embedding = False
        for fg in self.featuregroups:
            if fg.embedding_index:
                has_embedding = True
            if fg.online_enabled is False:
                raise FeatureStoreException(
                    f"Found {fg.name} in query Feature Groups which is not `online_enabled`."
                    "If you intend to use the Online Feature Store, please enable the Feature Group"
                    " for online serving by setting `online=True` on creation. Otherwise, set online=False"
                    " when using the `read` method."
                )
        if has_embedding and len(self.featuregroups) > 1:
            raise FeatureStoreException(
                "Reading from query containing join of feature group with embedding index from online storage is not supported. "
                "Use `feature_view.get_feature_vector(s)` instead."
            )
        pushdown = self._pushdown_feature_group_names()
        if pushdown:
            raise FeatureStoreException(
                "Reading a query with collect or aggregate features from online storage via "
                f"`read(online=True)` is not supported (feature groups: {', '.join(pushdown)}): "
                "the online SQL returns the raw event rows instead of the folded or aggregated features. "
                "Create a feature view and use `get_feature_vector(s)` or `scan_vectors` for online reads, "
                "or use `read()` for offline data."
            )

    def _pushdown_feature_group_names(self) -> list[str]:
        """Names of the feature groups in this query that carry a collect or aggregate pushdown."""
        names = []
        if self._collect is not None or self._aggregate:
            names.append(self._left_feature_group.name)
        for join_obj in self._joins:
            names.extend(join_obj.query._pushdown_feature_group_names())
        return names

    @classmethod
    def _hopsworks_json(cls, json_dict: dict[str, Any]) -> Query:
        """This method is used by the Hopsworks helper job.

        It does not fully deserialize the message as the usecase is to
        send it straight back to Hopsworks to read the content of the query.

        Parameters:
            json_dict: a json string containing a query object

        Returns:
            A partially deserialize query object
        """
        json_decamelized = humps.decamelize(json_dict)
        json_decamelized.pop("hive_engine", None)
        new = cls(**json_decamelized)
        new._joins = humps.camelize(new._joins)
        return new

    @public
    def to_string(self, online: bool = False, arrow_flight: bool = False) -> str:
        """Convert the Query to its string representation.

        Example:
            ```python
            fg1 = fs.get_feature_group("...")
            fg2 = fs.get_feature_group("...").

            query = fg1.select_all().join(fg2.select_all())

            query.to_string()
            ```

        Parameters:
            online: Whether to return the query for online or offline storage.
            arrow_flight: Whether to return the query for Arrow Flight.

        Returns:
            The string representation of the Query.
        """
        fs_query = self._query_constructor_api._construct_query(self)

        return self._to_string(fs_query, online, arrow_flight)

    def _to_string(
        self, fs_query: FsQuery, online: bool = False, asof: bool = False
    ) -> str:
        if online:
            return fs_query.query_online
        if fs_query.pit_query is not None:
            if asof:
                return fs_query.pit_query_asof
            return fs_query.pit_query
        return fs_query.query

    def __str__(self) -> str:
        return self._query_constructor_api._construct_query(self)

    def _get_signature(self, fs_query: FsQuery, asof: bool = False) -> str | None:
        if fs_query.pit_query is not None:
            if asof:
                return fs_query.pit_query_asof_signature

            return fs_query.pit_query_signature

        return fs_query.query_signature

    @public
    @property
    def left_feature_group_start_time(
        self,
    ) -> str | int | date | datetime | None:
        """Start time of time travel for the left feature group."""
        return self._left_feature_group_start_time

    @public
    @property
    def left_feature_group_end_time(self) -> str | int | date | datetime | None:
        """End time of time travel for the left feature group."""
        return self._left_feature_group_end_time

    @left_feature_group_start_time.setter
    def left_feature_group_start_time(
        self, left_feature_group_start_time: str | int | datetime | date | None
    ) -> None:
        self._left_feature_group_start_time = left_feature_group_start_time

    @left_feature_group_end_time.setter
    def left_feature_group_end_time(
        self, left_feature_group_end_time: str | int | date | datetime | None
    ) -> None:
        self._left_feature_group_end_time = left_feature_group_end_time
        # a time set here names no commit, so the backend resolves it by time again
        self._left_feature_group_end_commit_id = None

    @public
    @property
    def lookback(self) -> Lookback | None:
        """Lookback configuration for the feature view's joins.

        See [`FeatureGroupLookback`][hsfs.constructor.lookback.FeatureGroupLookback] and
        [`Lookback`][hsfs.constructor.lookback.Lookback] for usage and
        per-feature-group override semantics.
        """
        return self._lookback

    @lookback.setter
    def lookback(self, lookback: Lookback | None) -> None:
        self._lookback = lookback

    @property
    def inference_spine(self) -> InferenceSpine | None:
        """Inference spine this query is anchored on, when it is a batch-inference read."""
        return self._inference_spine

    @inference_spine.setter
    def inference_spine(self, spine: InferenceSpine | None) -> None:
        self._inference_spine = spine

    @public
    def append_feature(self, feature: str | Feature) -> Query:
        """Append a feature to the query.

        Parameters:
            feature: Name of the feature to append to the query.

        Returns:
            The query object with the appended feature.
        """
        feature = util._validate_feature(feature)

        self._left_features.append(feature)

        return self

    @public
    def is_time_travel(self) -> bool:
        """Query contains time travel.

        Returns:
            Whether the query contains time travel.
        """
        return (
            self.left_feature_group_start_time
            or self.left_feature_group_end_time
            or any(_join.query.is_time_travel() for _join in self._joins)
        )

    @public
    def is_cache_feature_group_only(self) -> bool:
        """Query contains only cached feature groups.

        Returns:
            Whether the query contains only cached feature groups.
        """
        return all(isinstance(fg, fg_mod.FeatureGroup) for fg in self.featuregroups)

    def _get_featuregroup_by_feature(
        self, feature: Feature
    ) -> fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup | fg_mod.SpineGroup:
        # search for feature by id, and return the fg object
        fg_id = feature._feature_group_id
        for fg in self.featuregroups:
            if fg.id == fg_id:
                return fg

        # search for feature by name and collect fg objects
        featuregroup_features = {}
        for feat in self._left_feature_group.columns:
            featuregroup_features[feat.name] = featuregroup_features.get(
                feat.name, []
            ) + [self._left_feature_group]
        for join_obj in self.joins:
            for feat in join_obj.query._left_feature_group.columns:
                featuregroup_features[feat.name] = featuregroup_features.get(
                    feat.name, []
                ) + [join_obj.query._left_feature_group]
        featuregroups_found = featuregroup_features.get(feature.name, [])

        if len(featuregroups_found) > 1:
            raise FeatureStoreException(
                Query.ERROR_MESSAGE_FEATURE_AMBIGUOUS_FG.format(feature.name)
            )
        if len(featuregroups_found) == 1:
            return featuregroups_found[0]

        raise FeatureStoreException(
            Query.ERROR_MESSAGE_FEATURE_NOT_FOUND_FG.format(feature.name)
        )

    def _build_feature_lookup(self) -> dict[str, list[tuple]]:
        """Build a dictionary mapping feature names to (feature, prefix, fg) tuples.

        The returned dict can be reused across multiple lookups to avoid
        rebuilding it for each feature.
        """
        query_features: dict[str, list[tuple]] = {}

        for feat in self._left_features:
            feature_entry = (feat, None, self._left_feature_group)
            query_features.setdefault(feat.name, []).append(feature_entry)

        # collect joins recursively
        joins = set(self.joins)
        for q_join in self.joins:
            self._fg_rec_add_joins(q_join, joins)

        for join_obj in joins:
            for feat in join_obj.query._left_features:
                feature_entry = (
                    feat,
                    join_obj.prefix,
                    join_obj.query._left_feature_group,
                )
                query_features.setdefault(feat.name, []).append(feature_entry)
                # if the join has a prefix, add a lookup for "prefix.feature_name"
                if join_obj.prefix:
                    name_with_prefix = f"{join_obj.prefix}{feat.name}"
                    query_features.setdefault(name_with_prefix, []).append(
                        feature_entry
                    )

        return query_features

    @staticmethod
    def _resolve_feature_from_lookup(
        feature_name: str,
        feature_lookup: dict[str, list[tuple]],
    ) -> tuple[
        Feature,
        str | None,
        fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup | fg_mod.SpineGroup,
    ]:
        """Resolve a single feature from a pre-built feature lookup dictionary.

        Raises FeatureStoreException if the feature is not found or is ambiguous.
        """
        if feature_name not in feature_lookup:
            raise FeatureStoreException(
                Query.ERROR_MESSAGE_FEATURE_NOT_FOUND.format(feature_name)
            )

        # return (feature, prefix, fg) tuple, if only one match was found
        feats = feature_lookup[feature_name]
        if len(feats) == 1:
            return feats[0]

        # if multiple matches were found, return the one without prefix
        feats_without_prefix = [feat for feat in feats if feat[1] is None]
        if len(feats_without_prefix) == 1:
            return feats_without_prefix[0]

        # there were multiple ambiguous matches
        raise FeatureStoreException(
            Query.ERROR_MESSAGE_FEATURE_AMBIGUOUS.format(feature_name)
        )

    def _get_feature_by_name(
        self,
        feature_name: str,
    ) -> tuple[
        Feature,
        str | None,
        fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup | fg_mod.SpineGroup,
    ]:
        return self._resolve_feature_from_lookup(
            feature_name, self._build_feature_lookup()
        )

    @public
    @property
    def joins(self) -> list[join_module.Join]:
        """List of joins in the query."""
        return self._joins

    @public
    @property
    def featuregroups(
        self,
    ) -> list[fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup | fg_mod.SpineGroup]:
        """List of feature groups used in the query."""
        featuregroups = {self._left_feature_group}
        for join_obj in self.joins:
            self._fg_rec_add(join_obj, featuregroups)
        return list(featuregroups)

    @public
    @property
    def filters(self) -> Logic | None:
        """All filters used in the query."""
        filters = self._filter
        for join_obj in self.joins:
            if filters is None:
                filters = join_obj.query._filter
            elif join_obj.query._filter is not None:
                filters = filters & join_obj.query._filter

        return filters

    @public
    @property
    def features(self) -> list[Feature]:
        """List of all features in the query."""
        features = []
        for feat in self._left_features:
            features.append(feat)

        for join_obj in self.joins:
            for feat in join_obj.query._left_features:
                features.append(feat)

        return features

    @public
    def get_feature(self, feature_name: str) -> Feature:
        """Get a feature by name.

        Parameters:
            feature_name: Name of the feature to get.

        Returns:
            Feature object.
        """
        return self._get_feature_by_name(feature_name)[0]

    def _fg_rec_add_joins(self, join_object, joins):
        """Recursively get a query object from nested join and add to joins list.

        Parameters:
            join_object: `Join object`.
        """
        if len(join_object.query.joins) > 0:
            for nested_join in join_object.query.joins:
                self._fg_rec_add_joins(nested_join, joins)
        for q_join in join_object.query.joins:
            joins.add(q_join)

    def _fg_rec_add(self, join_object, feature_groups):
        """Recursively get a feature groups from nested join and add to feature_groups list.

        Parameters:
            join_object: `Join object`.
        """
        if len(join_object.query.joins) > 0:
            for nested_join in join_object.query.joins:
                self._fg_rec_add(nested_join, feature_groups)
        feature_groups.add(join_object.query._left_feature_group)

    def __getattr__(self, name: str) -> Any:
        try:
            return self.__getitem__(name)
        except FeatureStoreException as err:
            raise AttributeError(f"'Query' object has no attribute '{name}'. ") from err

    def __getitem__(self, name: str) -> Feature:
        if not isinstance(name, str):
            raise TypeError(
                f"Expected type `str`, got `{type(name)}`. "
                "Features are accessible by name."
            )
        return self.get_feature(name)
