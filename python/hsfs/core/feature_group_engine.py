#
#   Copyright 2020 Logical Clocks AB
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
import tempfile
import time
import warnings
from typing import TYPE_CHECKING, Any

from hopsworks_common.client import exceptions
from hopsworks_common.core.constants import HAS_PYICEBERG
from hopsworks_common.core.sink_job_configuration import (
    FeatureColumnMapping,
    SinkJobConfiguration,
)
from hsfs import engine, feature, util
from hsfs import feature_group as fg
from hsfs.core import (
    delta_engine,
    feature_group_base_engine,
    hudi_engine,
    iceberg_engine,
    job_api,
    kafka_engine,
    partition_transforms,
    spark_overwrite,
    transformation_execution_dag,
    transformation_function_engine,
)
from hsfs.core.deltastreamer_jobconf import DeltaStreamerJobConf
from hsfs.core.multi_table_ingestion import MultiTableIngestionJob
from hsfs.core.schema_validation import DataFrameValidator
from hsfs.storage_connector import StorageConnector


if TYPE_CHECKING:
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    from hsfs.feature import Feature


class FeatureGroupEngine(feature_group_base_engine.FeatureGroupBaseEngine):
    def __init__(self, feature_store_id: int):
        super().__init__(feature_store_id)

        # cache online feature store connector
        self._online_conn = None
        self._job_api = job_api.JobApi()

    def _update_feature_group_schema_on_demand_transformations(
        self, feature_group: fg.FeatureGroup, features: list[feature.Feature]
    ):
        """Function to update feature group schema based on the on demand transformation available in the feature group.

        Parameters:
            feature_group: The feature group for which the schema has to be updated.
            features: List of features currently in the feature group.

        Returns:
            Updated list of features. That has on-demand features and removes dropped features.
        """
        if not feature_group.transformation_functions:
            return features
        transformed_features = []
        dropped_features = transformation_execution_dag._dropped_feature_names(
            feature_group.transformation_functions
        )
        feature_names = [f.name for f in features]
        for tf in feature_group.transformation_functions:
            transformed_features.extend(
                [
                    feature.Feature(
                        output_column_name,
                        return_type,
                        on_demand=True,
                    )
                    for output_column_name, return_type in zip(
                        tf.hopsworks_udf.output_column_names,
                        tf.hopsworks_udf.return_types,
                        strict=False,
                    )
                    if output_column_name
                    not in feature_names  # Don't add features that are already in the feature group. Feature names can already be in the feature group if the user explicitly added them in the feature group creation or if the feature group drop
                ]
            )
        updated_schema = []

        for feat in features:
            if feat.name not in dropped_features:
                updated_schema.append(feat)
        # Also filter out transformed (intermediate) features that are dropped
        # by downstream transformation functions in the chain.
        transformed_features = [
            feat for feat in transformed_features if feat.name not in dropped_features
        ]
        return updated_schema + transformed_features

    @staticmethod
    def _widen_embedding_integer_arrays(feature_group, dataframe):
        """Widen the 8- and 16-bit integer arrays of byte and binary embedding features to 32-bit integers.

        A model emitting int8 vectors gives Spark an array<tinyint>, which Avro and the offline table formats do not keep as such.
        The values are unchanged, so OpenSearch indexes the same vectors.
        """
        embedding_index = getattr(feature_group, "embedding_index", None)
        if not embedding_index:
            return dataframe
        names = {
            embedding.name
            for embedding in embedding_index.get_embeddings()
            if embedding.data_type in ("byte", "binary")
        }
        if not names:
            return dataframe
        return engine._get_instance()._widen_integer_arrays(dataframe, names)

    def _save(
        self,
        feature_group: fg.FeatureGroup | fg.ExternalFeatureGroup,
        feature_dataframe,
        write_options,
        transformation_context: dict[str, Any] = None,
        validation_options: dict = None,
        n_processes: int | None = None,
    ):
        feature_dataframe = self._widen_embedding_integer_arrays(
            feature_group, feature_dataframe
        )
        dataframe_features = engine._get_instance()._parse_schema_feature_group(
            feature_dataframe, feature_group.time_travel_format
        )
        dataframe_features = (
            self._update_feature_group_schema_on_demand_transformations(
                feature_group=feature_group, features=dataframe_features
            )
        )

        # Currently on-demand transformation functions not supported in external feature groups.
        if feature_group.transformation_functions:
            if not isinstance(feature_group, fg.ExternalFeatureGroup):
                feature_dataframe = transformation_function_engine.TransformationFunctionEngine._apply_transformation_functions(
                    execution_graph=feature_group._transformation_function_execution_dag,
                    data=feature_dataframe,
                    online=False,
                    transformation_context=transformation_context,
                    n_processes=n_processes,
                )
            else:
                warnings.warn(
                    "On-Demand features were not created because On-Demand Transformations are not supported for External Feature Groups.",
                    stacklevel=1,
                )

        util._validate_embedding_feature_type(
            feature_group.embedding_index, dataframe_features
        )

        if not validation_options or (
            validation_options.get(
                "online_schema_validation", True
            )  # for backwards compatibility
            and validation_options.get("schema_validation", True)
        ):
            # validate df schema
            dataframe_features = DataFrameValidator()._validate_schema(
                feature_group, feature_dataframe, dataframe_features
            )

        self._save_feature_group_metadata(
            feature_group,
            dataframe_features,
            write_options,
        )

        # ge validation on python and non stream feature groups on spark
        ge_report = feature_group._great_expectation_engine._validate(
            feature_group=feature_group,
            dataframe=feature_dataframe,
            validation_options=validation_options or {},
            ingestion_result="INGESTED",
        )

        if ge_report is not None and ge_report.ingestion_result == "REJECTED":
            return None, ge_report

        offline_write_options = write_options
        online_write_options = write_options

        return (
            engine._get_instance()._save_dataframe(
                feature_group,
                feature_dataframe,
                (
                    hudi_engine.HudiEngine.HUDI_BULK_INSERT
                    if feature_group.time_travel_format in ["HUDI", "DELTA", "ICEBERG"]
                    else None
                ),
                feature_group.online_enabled,
                None,
                offline_write_options,
                online_write_options,
            ),
            ge_report,
        )

    def _apply_on_demand_transformations(
        self,
        execution_graph: transformation_execution_dag.TransformationExecutionDAG,
        data: pd.DataFrame | pl.DataFrame | list[dict[str, Any]],
        online: bool = False,
        transformation_context: dict[str, Any] | list[dict[str, Any]] = None,
        request_parameters: dict[str, Any] | list[dict[str, Any]] = None,
        n_processes: int | None = None,
    ) -> list[dict[str, Any]] | pd.DataFrame:
        """Function to apply on demand transformations to the passed dataframe or list of dictionaries.

        Parameters:
            execution_graph: The transformation DAG containing on-demand transformation functions with dependency tracking.
            data: The dataframe or list of dictionaries to apply the transformations to.
            online: Apply the transformations for online or offline usecase.
                This parameter is applicable when a transformation function is defined using the `default` execution mode.
            transformation_context: Transformation context to be used when applying the transformations.
            request_parameters: Request parameters to be used when applying the transformations.
            n_processes: Number of worker processes for applying transformation functions in parallel.
                Defaults to `1` (sequential execution); a value above the DAG's maximum parallelism is capped, with a warning.
                Ignored by the Spark engine.

        Returns:
            The updated dataframe or list of dictionaries with the transformations applied.
        """
        try:
            df = transformation_function_engine.TransformationFunctionEngine._apply_transformation_functions(
                execution_graph=execution_graph,
                data=data,
                online=online,
                transformation_context=transformation_context,
                request_parameters=request_parameters,
                n_processes=n_processes,
            )
        except exceptions.TransformationFunctionException as e:
            if not e.missing_features:
                raise
            raise exceptions.FeatureStoreException(
                f"The following feature(s): {e.missing_features}, specified in the {e.transformation_type} transformation function '{e.transformation_function_name}' are not present in the feature group. "
                " Please verify that the correct features are specified in the transformation function."
            ) from e
        return df

    def _insert(
        self,
        feature_group: fg.FeatureGroup | fg.ExternalFeatureGroup,
        feature_dataframe,
        overwrite,
        operation,
        storage,
        write_options,
        validation_options: dict = None,
        transformation_context: dict[str, Any] = None,
        transform: bool = True,
        n_processes: int | None = None,
    ):
        feature_dataframe = self._widen_embedding_integer_arrays(
            feature_group, feature_dataframe
        )
        dataframe_features = engine._get_instance()._parse_schema_feature_group(
            feature_dataframe,
            feature_group.time_travel_format,
            features=feature_group.columns,
        )

        # Currently on-demand transformation functions not supported in external feature groups.
        if (
            not isinstance(feature_group, fg.ExternalFeatureGroup)
            and feature_group.transformation_functions
            and transform
        ):
            try:
                feature_dataframe = transformation_function_engine.TransformationFunctionEngine._apply_transformation_functions(
                    execution_graph=feature_group._transformation_function_execution_dag,
                    data=feature_dataframe,
                    transformation_context=transformation_context,
                    online=False,
                    n_processes=n_processes,
                )
            except exceptions.TransformationFunctionException as e:
                if not e.missing_features:
                    raise
                raise exceptions.FeatureStoreException(
                    f"The following feature(s): {e.missing_features}, specified in the {e.transformation_type} transformation function '{e.transformation_function_name}'  are not present in the dataframe being inserted into the feature group. "
                    "Please verify that the correct feature names are used in the transformation function and that these features exist in the dataframe being inserted"
                ) from e

            dataframe_features = (
                self._update_feature_group_schema_on_demand_transformations(
                    feature_group=feature_group, features=dataframe_features
                )
            )

        util._validate_embedding_feature_type(
            feature_group.embedding_index, dataframe_features
        )

        if not validation_options or (
            validation_options.get(
                "online_schema_validation", True
            )  # for backwards compatibility
            and validation_options.get("schema_validation", True)
        ):
            # validate df schema
            dataframe_features = DataFrameValidator()._validate_schema(
                feature_group, feature_dataframe, dataframe_features
            )

        if not feature_group._id:
            # only save metadata if feature group does not exist
            self._save_feature_group_metadata(
                feature_group,
                dataframe_features,
                write_options,
            )
        else:
            # else, just verify that feature group schema matches user-provided dataframe
            self._verify_schema_compatibility(
                self._columns_for_user_schema(feature_group), dataframe_features
            )

        # ge validation on python and non stream feature groups on spark
        ge_report = feature_group._great_expectation_engine._validate(
            feature_group=feature_group,
            dataframe=feature_dataframe,
            validation_options=validation_options or {},
            ingestion_result="INGESTED",
            ge_type=False,
        )

        if ge_report is not None and ge_report.ingestion_result == "REJECTED":
            feature_group_url = util._get_feature_group_url(
                feature_store_id=feature_group.feature_store_id,
                feature_group_id=feature_group.id,
            )
            raise exceptions.DataValidationException(
                "Data validation failed while validation ingestion policy set to strict, "
                f"insertion to {feature_group.name} was aborted.\n"
                f"You can check a summary or download your report at {feature_group_url}."
            )

        offline_write_options = write_options
        online_write_options = write_options

        if not feature_group.online_enabled and storage == "online":
            raise exceptions.FeatureStoreException(
                "Online storage is not enabled for this feature group."
            )

        if overwrite and self._python_delta_write(feature_group):
            self._overwrite(
                feature_group, feature_dataframe, storage, write_options or {}
            )
            return None, ge_report
        if overwrite and self._spark_delta_write(feature_group):
            spark_overwrite._overwrite(
                feature_group, feature_dataframe, storage, write_options or {}
            )
            return None, ge_report
        if overwrite:
            if storage == "online":
                raise exceptions.FeatureStoreException(
                    'An overwrite with storage="online" would delete the offline rows of this feature group too. '
                    "Nothing was changed. Overwrite both stores by leaving storage out."
                )
            self._feature_group_api._delete_content(feature_group)

        return (
            engine._get_instance()._save_dataframe(
                feature_group,
                feature_dataframe,
                "bulk_insert" if overwrite else operation,
                feature_group.online_enabled,
                storage,
                offline_write_options,
                online_write_options,
            ),
            ge_report,
        )

    _ONLINE_KEYS_A_READ = 50_000
    _ONLINE_KEYS_A_DIGEST = 10_000
    # The most rows and bytes of one step of an online replace.
    _ONLINE_STEP = (50_000, 64 * 1024 * 1024)
    # A load of so few rows goes online in one step, if its bytes fit in one, since each step has a Kafka producer and a call to Hopsworks of its own.
    _ONLINE_SMALL = 10_000

    def _overwrite(self, feature_group, dataframe, storage, write_options) -> None:
        """Replace every row of a Delta feature group from the Python engine, with no moment in which it is empty.

        The offline table changes in one commit, and the online table key by key behind it, as in `_publish_replace`.
        With `storage="offline"` the online rows go, since the rows they stand for are gone.
        With `storage="online"` the offline table stays as it is.
        """
        # A multi-part insert keeps the producer and the headers of its first batch, and those of an overwrite are for its own rows alone.
        in_parts = feature_group._multi_part_insert
        if in_parts and feature_group._kafka_producer is not None:
            kafka_engine._flush_producer(feature_group._kafka_producer)
        feature_group._multi_part_insert = False
        try:
            self._overwrite_stores(feature_group, dataframe, storage, write_options)
        finally:
            feature_group._multi_part_insert = in_parts

    def _overwrite_stores(
        self, feature_group, dataframe, storage, write_options
    ) -> None:
        with tempfile.TemporaryDirectory() as folder:
            if feature_group.online_enabled:
                delta = delta_engine.DeltaEngine(
                    feature_group.feature_store_id,
                    feature_group.feature_store_name,
                    feature_group,
                    None,
                    None,
                )
                # Before the offline commit, so that what fails here leaves both stores as they are.
                delta._stage_batch(
                    dataframe.head(0) if storage == "offline" else dataframe, folder
                )
                chosen = self._rows_for_online(
                    feature_group, delta, folder, write_options
                )
                gone = self._online_keys_gone(feature_group, delta, folder, chosen)
            if storage != "online":
                engine._get_instance()._save_dataframe(
                    feature_group,
                    dataframe,
                    delta_engine.DeltaEngine.OVERWRITE,
                    feature_group.online_enabled,
                    "offline",
                    write_options,
                    write_options,
                )
            if feature_group.online_enabled:
                self._replace_online(
                    feature_group, delta, folder, chosen, gone, write_options
                )

    def _publish_replace(
        self,
        feature_group: fg.FeatureGroup,
        folder: str,
        rows: int,
        commit_properties: dict[str, Any],
        merge: bool = False,
        allow_empty: bool = False,
        allow_empty_columns: bool = False,
        write_options: dict[str, Any] | None = None,
    ):
        """Replace the rows of the feature group with the batches that `insert` staged in `folder`.

        `insert(df, write_options={"stage": folder})` checks and stages one batch and changes nothing a reader sees.
        The offline table changes in one commit.
        The online table is never emptied: each new row is written over its old one, and the keys that are gone are deleted in step with that.
        """
        delta = delta_engine.DeltaEngine(
            feature_group.feature_store_id,
            feature_group.feature_store_name,
            feature_group,
            None,
            None,
        )
        import pandas as pd

        # `_online_frame` needs it, behind the offline commit.
        if feature_group.online_enabled and not hasattr(pd, "ArrowDtype"):
            raise exceptions.FeatureStoreException(
                f"Replacing the rows of an online feature group needs pandas 1.5 or newer, and {pd.__version__} is installed. Nothing was changed."
            )
        # Before the offline commit, so that a read that fails or does not fit leaves both stores as they are.
        if feature_group.online_enabled:
            chosen = self._rows_for_online(
                feature_group, delta, folder, write_options or {}
            )
            gone = self._online_keys_gone(
                feature_group, delta, folder, chosen, commit_properties
            )
        commit = delta._publish_replace(
            folder, rows, commit_properties, merge, allow_empty, allow_empty_columns
        )
        if feature_group.online_enabled:
            self._replace_online(
                feature_group, delta, folder, chosen, gone, write_options or {}
            )
        return commit

    @staticmethod
    def _rows_for_online(
        feature_group, delta, folder, write_options
    ) -> pa.BooleanArray | None:
        """Which of the staged rows go online, `None` for all: the newest of its key, and none that has expired.

        They are chosen once over the whole load. A step that chose among its own rows would write an older row over the newer one of the step before.
        Each replaces its old row whatever its event time, so a caller who asks for `upsert_if_newer` gets the newest of the new rows here.
        Of two rows with one event time the later one stands, where a plain insert from pandas keeps the first.
        """
        import pandas as pd
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        # `_online_frame` needs it, behind the offline commit.
        if not hasattr(pd, "ArrowDtype"):
            raise exceptions.FeatureStoreException(
                f"Replacing the rows of an online feature group needs pandas 1.5 or newer, and {pd.__version__} is installed. Nothing was changed."
            )
        files = delta._staged_files(folder)
        keys, event_time = feature_group.primary_key, feature_group.event_time
        if not files or not keys:
            return None
        options = write_options.get("online_ingestion_options") or {}
        mark = options.get("mark_online_rows", True)
        expires = bool(feature_group.ttl_enabled and feature_group.ttl)
        chosen = None
        if options.get("upsert_if_newer") or mark:
            # The online store holds no null key.
            chosen = delta._last_of_each_key(
                files, pq.read_schema(files[0]), keys, event_time, null_keys=False
            )
        if mark and expires and event_time:
            times = pa.concat_tables(
                pq.read_table(file, columns=[event_time]) for file in files
            ).to_pandas()
            alive = engine._get_instance()._mark_online_rows(feature_group, times)
            alive = pa.array(alive, pa.bool_())
            chosen = alive if chosen is None else pc.and_(chosen, alive)
        return chosen

    @staticmethod
    def _online_keys_gone(
        feature_group, delta, folder, chosen, commit_properties=None
    ) -> pa.Table:
        """The online keys on which none of the `chosen` rows will be written, in the form in which the online store holds them."""
        import pyarrow as pa
        import pyarrow.parquet as pq
        from hsfs.core.vector_db_client import VectorDbClient

        names = feature_group.primary_key
        # The online table itself says what a run that ended early left there.
        # The version before covers rows of the last run that OnlineFS has not written yet.
        before = delta._keys_before_replace(commit_properties)
        schema = before.schema
        texts = FeatureGroupEngine._text_keys(schema)

        def stored(tables):
            return FeatureGroupEngine._keys_as_stored_online(
                feature_group, pa.concat_tables([schema.empty_table(), *tables])
            )

        # In one thread: with a thread for each core the join of a million keys took 1.2 GB in place of 0.5, and no less time.
        def distinct(table):
            return table.group_by(names, use_threads=False).aggregate([])

        def without(table, other):
            return table.join(other, names, join_type="left anti", use_threads=False)

        new = pa.concat_tables(
            [
                schema.empty_table(),
                *(
                    pq.read_table(file, columns=names).select(names).cast(schema)
                    for file in delta._staged_files(folder)
                ),
            ]
        )
        if chosen is not None:
            new = new.filter(chosen)
        if feature_group.embedding_index:
            online = stored(
                page.select(names).cast(schema)
                for page in VectorDbClient._key_pages(feature_group)
            )
            # A document's id has the key uncut, so a key of the version before is deleted as it stands there.
            # Of a key that the index alone knows there are the milliseconds of its field, which delete it if it has no more digits.
            gone = [
                without(distinct(before), new),
                without(distinct(online), stored([before, new])),
            ]
            return pa.concat_tables(gone).drop_null().combine_chunks()
        with feature_group.select(names).read_batches(
            online=True, batch_size=FeatureGroupEngine._ONLINE_KEYS_A_READ
        ) as batches:
            online = stored(
                pa.Table.from_batches([batch]).select(names).cast(schema)
                for batch in batches
            )
        new = stored([new])

        held = distinct(pa.concat_tables([stored([before]), online]))
        # A null equals nothing, so it would stay, and the online store holds no null key.
        gone = without(held, new).drop_null().select(names).combine_chunks()
        if not gone.num_rows or not texts:
            return gone
        # A key that a staged row has in another spelling is no key that is gone: its delete would meet that row.
        # Only the load says so, and not the online rows, which change while OnlineFS writes the rows of the last run.
        compared = FeatureGroupEngine._keys_as_compared_online
        place = "__place"
        kept = without(
            compared(feature_group, gone, texts).append_column(
                place, pa.array(range(gone.num_rows))
            ),
            compared(feature_group, distinct(new).select(names), texts),
        )
        return gone.take(kept[place]).combine_chunks()

    @staticmethod
    def _text_keys(schema: pa.Schema) -> list[str]:
        """The key columns that MySQL compares by a collation; any other one is equal only to itself."""
        import pyarrow as pa

        def is_one_of(field, *kinds):
            return any(getattr(pa.types, f"is_{kind}")(field.type) for kind in kinds)

        texts = [f.name for f in schema if is_one_of(f, "string", "large_string")]
        for field in schema:
            if field.name not in texts and not is_one_of(
                field,
                *("integer", "floating", "decimal", "boolean", "temporal"),
                *("binary", "large_binary", "fixed_size_binary"),
            ):
                raise exceptions.FeatureStoreException(
                    f"The primary key column {field.name} has the type {field.type}, whose online keys cannot be compared. Nothing was written."
                )
        return texts

    @staticmethod
    def _compared_online(letters: str, charset: str, collation: str) -> str:
        """The SQL for a digest of what a column with this collation compares of the text `letters`, itself SQL."""

        def as_column(value):
            return f"CONVERT({value} USING `{charset}`) COLLATE `{collation}`"

        weights = f"WEIGHT_STRING({as_column(letters)})"
        return (
            f"MD5(IF({as_column(repr(''))} = {as_column(repr(' '))}, "
            f"TRIM(TRAILING WEIGHT_STRING({as_column(repr(' '))}) FROM {weights}), {weights}))"
        )

    @staticmethod
    def _keys_as_stored_online(feature_group, keys: pa.Table) -> pa.Table:
        """The keys with each timestamp cut as the online store cuts it.

        A `timestamp` column holds whole seconds, a `timestamp(n)` one n digits more, and the field of a vector index milliseconds.
        Compared uncut, 12:00:01.250 looks like another key than the 12:00:01 that its own row has online.
        """
        import pyarrow as pa
        import pyarrow.compute as pc

        for index, field in enumerate(keys.schema):
            if not pa.types.is_timestamp(field.type):
                continue
            online_type = feature_group.get_feature(field.name).online_type or ""
            digits = re.search(r"\((\d)\)", online_type)
            kept = (
                3 if feature_group.embedding_index else int(digits[1]) if digits else 0
            )
            cut = pc.floor_temporal(
                keys.column(index), multiple=10 ** (6 - kept), unit="microsecond"
            )
            keys = keys.set_column(index, field, cut.cast(field.type))
        return keys

    @staticmethod
    def _ask_online(feature_group, texts: list[str], statement: str, **values):
        """The answer of the online store to a statement, in which `{select}` is a read of the `texts`."""
        import pyarrow as pa
        from sqlalchemy import text

        select, connector = feature_group.select(texts)._prep_read(True, {})
        return pa.Table.from_batches(
            engine._get_instance()._stream_batches(
                text(statement.replace("{select}", select)).bindparams(**values),
                connector,
                {},
                True,
                FeatureGroupEngine._ONLINE_KEYS_A_READ,
            )
        )

    @staticmethod
    def _collations_online(feature_group, texts: list[str]) -> list[tuple[str, str]]:
        """The character set and the collation of the online column of each of the `texts`."""
        # The join gives a row for an empty table too.
        columns = FeatureGroupEngine._ask_online(
            feature_group,
            texts,
            "SELECT "
            + ", ".join(
                f"CHARSET(`{name}`) AS charset_{n}, COLLATION(`{name}`) AS collation_{n}"
                for n, name in enumerate(texts)
            )
            + " FROM (SELECT 1) one LEFT JOIN (SELECT * FROM ({select}) held LIMIT 1) held ON TRUE",
        ).to_pylist()[0]
        return [
            (columns[f"charset_{n}"], columns[f"collation_{n}"])
            for n in range(len(texts))
        ]

    @staticmethod
    def _keys_as_compared_online(
        feature_group,
        keys: pa.Table,
        texts: list[str],
        collations: list[tuple[str, str]] | None = None,
    ) -> pa.Table:
        """The keys with each of the `texts` replaced by a digest of what its online column compares of it.

        A column compares strings by its collation, and the usual one takes `Rene`, `rene` and `ren\u00e9 ` for one key.
        MySQL gives what it compares of a string, the weights of its letters.
        Where the collation ignores trailing spaces their weights go, as `=` pads the shorter string with them.
        """
        import pyarrow as pa

        if collations is None:
            collations = FeatureGroupEngine._collations_online(feature_group, texts)
        for name, (charset, collation) in zip(texts, collations, strict=True):
            digest = FeatureGroupEngine._compared_online("letters", charset, collation)
            size = FeatureGroupEngine._ONLINE_KEYS_A_DIGEST
            digests = [
                FeatureGroupEngine._ask_online(
                    feature_group,
                    texts,
                    f"SELECT {digest} AS digest FROM JSON_TABLE(:keys, '$[*]' COLUMNS ("
                    "place FOR ORDINALITY, letters LONGTEXT CHARACTER SET utf8mb4 PATH '$')) texts ORDER BY place",
                    # As they are, since an escaped emoji has 12 bytes in place of 4, and MySQL bounds a statement by its bytes.
                    keys=json.dumps(
                        keys[name].slice(start, size).to_pylist(), ensure_ascii=False
                    ),
                )["digest"].cast(pa.string())
                for start in range(0, keys.num_rows, size)
            ]
            keys = keys.set_column(
                keys.schema.get_field_index(name),
                name,
                pa.chunked_array(
                    [chunk for column in digests for chunk in column.chunks],
                    pa.string(),
                ),
            )
        return keys

    @staticmethod
    def _online_frame(batches: list[pa.RecordBatch]) -> pd.DataFrame:
        """The batches as a frame whose rows can be encoded for the online store.

        The columns stay in Arrow. NumPy has a float for each whole number beside a null, which the encoder refuses, and NaN for a null.
        A map becomes a dict, where Arrow gives a list of pairs.
        """
        import pandas as pd
        import pyarrow as pa

        def with_dicts(value, kind):
            if value is None:
                return None
            if pa.types.is_map(kind):
                return {k: with_dicts(v, kind.item_type) for k, v in value}
            if pa.types.is_list(kind) or pa.types.is_large_list(kind):
                return [with_dicts(v, kind.value_type) for v in value]
            if pa.types.is_struct(kind):
                return {f.name: with_dicts(value[f.name], f.type) for f in kind}
            return value

        table = pa.Table.from_batches(batches)
        frame = table.to_pandas(types_mapper=pd.ArrowDtype)
        for field in table.schema:
            if "map<" in str(field.type):
                values = table[field.name].to_pylist()
                frame[field.name] = pd.Series(
                    [with_dicts(value, field.type) for value in values], dtype=object
                )
        return frame

    @staticmethod
    def _replace_online(
        feature_group,
        delta,
        folder,
        chosen: pa.BooleanArray | None,
        gone: pa.Table,
        write_options,
    ):
        """Write the staged rows online that are `chosen`, and delete the keys that are gone in step with them.

        Keys leave before the rows of their step come. With every key new the online table would otherwise hold the old rows and the new ones at once, which a project near its memory limit has no room for.
        Each step takes its share of them, so that the table is not empty before the last rows are written.
        A small load needs no such room. It goes in one step, its rows before the deletes.
        """
        import pyarrow.parquet as pq

        python_engine = engine._get_instance()

        # The rows are chosen, and each replaces its old one, also where that has a newer event time.
        options = {**(write_options.get("online_ingestion_options") or {})}
        options |= {"mark_online_rows": False, "upsert_if_newer": False}
        write_options = {**write_options, "online_ingestion_options": options}
        # One wait at the end for all steps, so that no step waits for OnlineFS before the next one is sent.
        step_options = {**write_options, "wait_for_online_ingestion": False}
        steps = []

        files = delta._staged_files(folder)
        staged = (
            sum(pq.read_metadata(file).num_rows for file in files)
            if chosen is None
            else chosen.true_count
        )
        written = sent = 0

        def step(rows, batches):
            nonlocal written, sent
            written += rows
            # The last step takes all that are left.
            due = (
                gone.num_rows * written // staged if written < staged else gone.num_rows
            )
            deleted = gone.slice(sent, due - sent)
            sent = due
            if small:
                write(batches)
            if deleted.num_rows:
                steps.append(
                    python_engine._delete_dataframe_kafka(
                        feature_group, deleted.to_pandas(), step_options
                    )
                )
            if not small:
                write(batches)

        def write(batches):
            if batches:
                steps.append(
                    python_engine._write_dataframe_kafka(
                        feature_group,
                        FeatureGroupEngine._online_frame(batches),
                        step_options,
                        kafka_engine._STORAGE_ONLINE,
                    )
                )

        small = staged <= FeatureGroupEngine._ONLINE_SMALL
        most, most_bytes = FeatureGroupEngine._ONLINE_STEP
        if gone.num_rows and not small:
            # Ten steps or more, so that few of the rows are away at once.
            most = min(most, max(1, staged // 10))
        batches, rows, size = [], 0, 0
        _, schema = delta._replace_target()
        for staged_batch in delta._staged_rows(files, schema, chosen):
            for start in range(0, staged_batch.num_rows, most):
                batch = staged_batch.slice(start, most)
                batches.append(batch)
                rows += batch.num_rows
                size += batch.nbytes
                if rows >= most or size >= most_bytes:
                    step(rows, batches)
                    batches, rows, size = [], 0, 0
        if batches or not staged:
            step(rows, batches)
        if not write_options.get("wait_for_online_ingestion"):
            return
        # The caller's timeout is for all steps together, and 0 waits without an end.
        timeout = options.get("timeout", 60)
        end = time.monotonic() + timeout
        for place, headers in enumerate(steps):
            left = end - time.monotonic() if timeout else 0
            if timeout and left <= 0:
                warnings.warn(
                    f"The timeout of {timeout} seconds was exceeded with {len(steps) - place} of {len(steps)} steps of the online write left to wait for. "
                    "Their rows are sent, and the online feature store may still be writing them.",
                    stacklevel=1,
                )
                return
            waiting = {"online_ingestion_options": {**options, "timeout": left}}
            kafka_engine._wait_for_online_ingestion(
                feature_group, headers, {**write_options, **waiting}
            )

    def _commit_details(self, feature_group, wallclock_time, limit):
        if (
            feature_group._time_travel_format is None
            or feature_group._time_travel_format.upper()
            not in ["HUDI", "DELTA", "ICEBERG"]
        ):
            raise exceptions.FeatureStoreException(
                "commit_details can only be used on time travel enabled feature groups"
            )

        wallclock_timestamp = util._convert_event_time_to_timestamp(wallclock_time)

        feature_group_commits = self._feature_group_api._get_commit_details(
            feature_group, wallclock_timestamp, limit
        )
        commit_details = {}
        for feature_group_commit in feature_group_commits:
            commit_details[feature_group_commit.commitid] = {
                "committedOn": util._get_hudi_datestr_from_timestamp(
                    feature_group_commit.commitid
                ),
                "rowsUpdated": feature_group_commit.rows_updated,
                "rowsInserted": feature_group_commit.rows_inserted,
                "rowsDeleted": feature_group_commit.rows_deleted,
            }
        return commit_details

    @staticmethod
    def _spark_delta_write(feature_group) -> bool:
        """Whether Spark writes the offline table with Delta, and no job of a stream does."""
        return (
            engine._get_type().startswith("spark")
            and not isinstance(feature_group, fg.ExternalFeatureGroup)
            and feature_group.time_travel_format == "DELTA"
            and not feature_group.stream
        )

    @staticmethod
    def _python_delta_write(feature_group) -> bool:
        """Whether the Python engine writes the offline table with delta-rs, and no job of a stream does."""
        return (
            engine._get_type() == "python"
            and not isinstance(feature_group, fg.ExternalFeatureGroup)
            and feature_group.time_travel_format == "DELTA"
            and not feature_group.stream
        )

    @staticmethod
    def _get_spark_session_and_context():
        if isinstance(engine._get_instance(), engine.spark.Engine):
            return (
                engine._get_instance()._spark_session,
                engine._get_instance()._spark_context,
            )
        return None, None

    @staticmethod
    def _delete_online_records(feature_group, delete_df, write_options):
        # Produce online delete tombstones to the feature group topic; OnlineFS
        # applies a RonDB delete by primary key. The offline delete is handled
        # separately by `_commit_delete`.
        online_engine = engine._get_instance()
        if isinstance(online_engine, engine.spark.Engine):
            online_engine._delete_online_dataframe(
                feature_group, delete_df, write_options
            )
        else:
            online_engine._delete_dataframe_kafka(
                feature_group, delete_df, write_options
            )

    @staticmethod
    def _commit_delete(feature_group, delete_df, write_options):
        spark_session, spark_context = (
            FeatureGroupEngine._get_spark_session_and_context()
        )
        if feature_group.time_travel_format == "DELTA":
            delta_engine_instance = delta_engine.DeltaEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            return delta_engine_instance._delete_record(delete_df)
        if feature_group.time_travel_format == "ICEBERG":
            iceberg_engine_instance = iceberg_engine.IcebergEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            return iceberg_engine_instance._delete_record(delete_df)
        if spark_context is None:
            raise exceptions.FeatureStoreException(
                "Hudi feature group deletes are not supported with Spark Connect. "
                "Use DELTA time travel format instead."
            )
        hudi_engine_instance = hudi_engine.HudiEngine(
            feature_group.feature_store_id,
            feature_group.feature_store_name,
            feature_group,
            spark_context,
            spark_session,
        )
        return hudi_engine_instance._delete_record(delete_df, write_options)

    @staticmethod
    def _optimize(
        feature_group,
        full=False,
        strategy=None,
        columns=None,
        rewrite_all=None,
        target_file_size_mb=None,
        where=None,
    ):
        if strategy not in (None, "zorder", "sort", "binpack"):
            raise exceptions.FeatureStoreException(
                f"Unknown optimize strategy {strategy!r}; expected "
                "'zorder', 'sort', or 'binpack'."
            )
        spark_session, spark_context = (
            FeatureGroupEngine._get_spark_session_and_context()
        )
        if feature_group.time_travel_format == "ICEBERG":
            if full:
                raise exceptions.FeatureStoreException(
                    "optimize(full=...) is a Delta operation (OPTIMIZE FULL "
                    "reclustering); on ICEBERG use rewrite_all=True to rewrite "
                    "every file."
                )
            iceberg_engine_instance = iceberg_engine.IcebergEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            return iceberg_engine_instance._optimize(
                strategy=strategy,
                columns=columns,
                rewrite_all=rewrite_all,
                target_file_size_mb=target_file_size_mb,
                where=where,
            )
        if feature_group.time_travel_format == "DELTA":
            if rewrite_all is not None or target_file_size_mb is not None:
                raise exceptions.FeatureStoreException(
                    "optimize(rewrite_all=...) and "
                    "optimize(target_file_size_mb=...) are Iceberg rewrite "
                    "options; on DELTA use full=True or where=..."
                )
            delta_engine_instance = delta_engine.DeltaEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            return delta_engine_instance._optimize(
                full=full, strategy=strategy, columns=columns, where=where
            )
        raise exceptions.FeatureStoreException(
            "optimize() supports ICEBERG and DELTA feature groups. HUDI "
            "layout maintenance runs through inline clustering on writes."
        )

    @staticmethod
    def _describe_layout(feature_group):
        spark_session, spark_context = (
            FeatureGroupEngine._get_spark_session_and_context()
        )
        layout = {
            "stored": {
                "partitioned_by": feature_group.partitioned_by,
                "clustered_by": feature_group.clustered_by,
                "bucket_index": feature_group.bucket_index,
                "zorder_by": feature_group.zorder_by,
                "sort_order": feature_group.sort_order,
            },
            "partition_spec": None,
            "partition_specs": None,
            "clustering_columns": None,
            "sort_order": None,
        }
        if feature_group.time_travel_format == "ICEBERG":
            iceberg_engine_instance = iceberg_engine.IcebergEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            layout.update(iceberg_engine_instance._describe_layout())
        elif feature_group.time_travel_format == "DELTA":
            delta_engine_instance = delta_engine.DeltaEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            layout.update(delta_engine_instance._describe_layout())
        return layout

    def _update_partition_spec(self, feature_group, add, remove):
        if feature_group.time_travel_format != "ICEBERG":
            raise exceptions.FeatureStoreException(
                "update_partition_spec() is Iceberg partition evolution and "
                "requires an ICEBERG feature group. HUDI partitions are "
                "physical directories and cannot evolve; DELTA clustering "
                "changes go through update_clustering()."
            )
        if feature_group.partition_key:
            # The identity partitions of a partition_key feature group live
            # as partition flags on the features themselves; an evolved
            # partitioned_by list next to them is rejected by the backend,
            # which would leave the already-committed table change orphaned.
            raise exceptions.FeatureStoreException(
                "update_partition_spec() requires a feature group created "
                "with partitioned_by; this feature group uses partition_key. "
                "Recreate it with partitioned_by=[<column>, ...] (identity "
                "transforms) to make the partition spec evolvable."
            )
        partition_transforms._require_writable(feature_group)
        add_transforms = partition_transforms._parse(add) if add else []
        remove_transforms = partition_transforms._parse(remove) if remove else []
        partition_transforms._validate_for_format(
            add_transforms,
            feature_group.time_travel_format,
            feature_group.primary_key,
            feature_group.event_time,
        )
        spark_session, spark_context = (
            FeatureGroupEngine._get_spark_session_and_context()
        )
        if spark_session is None:
            raise exceptions.FeatureStoreException(
                "update_partition_spec() requires the Spark engine (the "
                "evolution commits through the Iceberg Java API). Run it "
                "from a Spark job or notebook."
            )
        iceberg_engine_instance = iceberg_engine.IcebergEngine(
            feature_group.feature_store_id,
            feature_group.feature_store_name,
            feature_group,
            spark_session,
            spark_context,
        )
        # The committed spec is read back from the table rather than
        # recomputed from the stored metadata, so external evolutions are
        # absorbed instead of overwritten; with no add/remove this is a pure
        # metadata re-sync (reconciliation).
        new_spec = iceberg_engine_instance._update_partition_spec(
            add_transforms, remove_transforms
        )
        self._persist_layout_metadata(
            feature_group,
            partitioned_by=new_spec,
            retry_hint=(
                "run update_partition_spec() with no arguments to retry the "
                "metadata sync"
            ),
        )

    def _update_clustering(self, feature_group, columns):
        if feature_group.time_travel_format != "DELTA":
            raise exceptions.FeatureStoreException(
                "update_clustering() / disable_clustering() change Delta "
                "liquid clustering and require a DELTA feature group. On "
                "ICEBERG evolve the partition spec with "
                "update_partition_spec() instead."
            )
        if columns is not None:
            if not columns:
                raise exceptions.FeatureStoreException(
                    "update_clustering() needs a non-empty list of distinct "
                    "column names; use disable_clustering() to turn "
                    "clustering off."
                )
            # Feature names are sanitized (lower case, spaces to
            # underscores), so the clustering columns are canonicalized with
            # the same rule and deduplicated case-insensitively to match the
            # stored names and the actual Delta columns.
            canonical = [
                util._autofix_feature_name(c)
                for c in columns
                if isinstance(c, str) and c
            ]
            if len(canonical) != len(columns) or len(set(canonical)) != len(canonical):
                raise exceptions.FeatureStoreException(
                    "update_clustering() needs a non-empty list of distinct "
                    "column names; use disable_clustering() to turn "
                    "clustering off."
                )
            if len(canonical) > partition_transforms.MAX_CLUSTER_COLUMNS:
                raise exceptions.FeatureStoreException(
                    "update_clustering() supports at most "
                    f"{partition_transforms.MAX_CLUSTER_COLUMNS} columns "
                    "(the Delta liquid clustering limit)."
                )
            columns = canonical
        spark_session, spark_context = (
            FeatureGroupEngine._get_spark_session_and_context()
        )
        if spark_session is None:
            raise exceptions.FeatureStoreException(
                "update_clustering() / disable_clustering() require the "
                "Spark engine: Delta liquid clustering uses writer table "
                "features that delta-rs does not support. Run them from a "
                "Spark job or notebook."
            )
        delta_engine_instance = delta_engine.DeltaEngine(
            feature_group.feature_store_id,
            feature_group.feature_store_name,
            feature_group,
            spark_session,
            spark_context,
        )
        delta_engine_instance._update_clustering(columns)
        self._persist_layout_metadata(
            feature_group,
            clustered_by=list(columns) if columns else [],
            retry_hint=(
                "re-run the same call once the error is resolved (re-applying "
                "the same clustering is a storage-side no-op)"
            ),
        )

    def _persist_layout_metadata(
        self, feature_group, partitioned_by=None, clustered_by=None, retry_hint=""
    ):
        """Persist an evolved layout to the backend metadata.

        The storage-level change already happened; the stored expression
        list must reflect it so read-back matches the table. An empty
        `clustered_by` list clears the stored clustering. A persistence
        failure is reported explicitly (the two systems cannot commit
        atomically): the table keeps the new layout, the stored metadata is
        stale, and `retry_hint` tells the caller how to reconcile without
        blindly retrying the non-idempotent storage step.
        """
        copy_feature_group = fg.FeatureGroup.from_response_json(feature_group.to_dict())
        if partitioned_by is not None:
            copy_feature_group._partitioned_by = partitioned_by
        if clustered_by is not None:
            copy_feature_group._clustered_by = clustered_by
        try:
            self._feature_group_api._update_metadata(
                feature_group, copy_feature_group, "updateMetadata"
            )
        except Exception as e:
            applied = (
                f"partitioned_by={partitioned_by}"
                if partitioned_by is not None
                else f"clustered_by={clustered_by or None}"
            )
            hint = f"; {retry_hint}" if retry_hint else ""
            raise exceptions.FeatureStoreException(
                "The storage-level layout change was committed but "
                f"persisting it to Hopsworks failed: {e}. The table now has "
                f"{applied} while the stored Hopsworks metadata is stale"
                f"{hint}."
            ) from e
        if partitioned_by is not None:
            feature_group._partitioned_by = partitioned_by or None
        if clustered_by is not None:
            feature_group._clustered_by = clustered_by or None

    @staticmethod
    def _delta_engine_for(feature_group):
        """The Delta engine for this group, or None when it is not stored as DELTA."""
        if feature_group.time_travel_format != "DELTA":
            return None
        spark_session, spark_context = (
            FeatureGroupEngine._get_spark_session_and_context()
        )
        return delta_engine.DeltaEngine(
            feature_group.feature_store_id,
            feature_group.feature_store_name,
            feature_group,
            spark_session,
            spark_context,
        )

    @staticmethod
    def _delta_optimize(
        feature_group,
        after_ingest_date=None,
        max_concurrent_tasks=1,
        target_size=None,
    ):
        engine_instance = FeatureGroupEngine._delta_engine_for(feature_group)
        if engine_instance is None:
            return None
        return engine_instance._optimize_compact(
            after_ingest_date, max_concurrent_tasks, target_size
        )

    @staticmethod
    def _delta_maintenance_state(feature_group):
        """What a maintenance policy decides on: file count, last compaction, layout.

        The date partition column is in here because it is what says whether a
        compaction can be bounded to the partitions that have changed, and reading it
        alongside the rest keeps that a property of one look at the table.
        """
        engine_instance = FeatureGroupEngine._delta_engine_for(feature_group)
        if engine_instance is None:
            return None
        return {
            "active_files": engine_instance._active_file_count(),
            "last_optimize_at": engine_instance._last_optimize_at(),
            "date_partition": engine_instance._date_partition_column(),
        }

    @staticmethod
    def _delta_checkpoint(feature_group):
        engine_instance = FeatureGroupEngine._delta_engine_for(feature_group)
        if engine_instance is None:
            return None
        return engine_instance._checkpoint()

    @staticmethod
    def _delta_has_data(feature_group):
        engine_instance = FeatureGroupEngine._delta_engine_for(feature_group)
        return engine_instance is not None and engine_instance._has_data()

    @staticmethod
    def _delta_cleanup_metadata(feature_group):
        engine_instance = FeatureGroupEngine._delta_engine_for(feature_group)
        if engine_instance is None:
            return None
        return engine_instance._cleanup_metadata()

    @staticmethod
    def _delta_vacuum(feature_group, retention_hours):
        if feature_group.time_travel_format == "DELTA":
            spark_session, spark_context = (
                FeatureGroupEngine._get_spark_session_and_context()
            )

            delta_engine_instance = delta_engine.DeltaEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            return delta_engine_instance._vacuum(retention_hours)
        return None

    def _sql(self, query, feature_store_name, dataframe_type, online, read_options):
        if online and self._online_conn is None:
            self._online_conn = self._storage_connector_api._get_online_connector(
                self._feature_store_id
            )
        return engine._get_instance()._sql(
            query,
            feature_store_name,
            self._online_conn if online else None,
            dataframe_type,
            read_options,
        )

    def _update_features_metadata(self, feature_group: fg.FeatureGroup, features):
        # perform changes on copy in case the update fails, so we don't leave
        # the user object in corrupted state
        copy_feature_group = fg.FeatureGroup.from_response_json(feature_group.to_dict())
        copy_feature_group.columns = features
        self._feature_group_api._update_metadata(
            feature_group, copy_feature_group, "updateMetadata"
        )

    def _update_features(
        self, feature_group: fg.FeatureGroup, updated_features: list[Feature]
    ) -> None:
        """Updates features safely.

        Parameters:
            feature_group: The feature group to update.
            updated_features:
                The new list of features to set on the feature group.
                This will replace the existing list of features.
        """
        self._update_features_metadata(
            feature_group, self._new_feature_list(feature_group, updated_features)
        )

    def _append_features(
        self, feature_group: fg.FeatureGroup, new_features: list[Feature]
    ) -> None:
        """Appends features to a feature group.

        Parameters:
            feature_group: The feature group to update.
            new_features: The new list of features to append to the feature group.
        """
        self._update_features_metadata(
            feature_group,
            feature_group.columns + new_features,  # todo allows for duplicates
        )

        # write empty dataframe to update parquet schema
        engine._get_instance()._update_table_schema(feature_group)

    def _update_description(
        self, feature_group: fg.FeatureGroup, description: str
    ) -> None:
        """Updates the description of a feature group.

        Parameters:
            feature_group: The feature group to update.
            description: The new description to set on the feature group.
        """
        copy_feature_group = fg.FeatureGroup.from_response_json(feature_group.to_dict())
        copy_feature_group.description = description
        self._feature_group_api._update_metadata(
            feature_group, copy_feature_group, "updateMetadata"
        )

    def _update_topic_name(
        self, feature_group: fg.FeatureGroup, topic_name: str
    ) -> None:
        """Updates the topic_name of a feature group.

        Parameters:
            feature_group: The feature group to update.
            topic_name: The new topic name to set on the feature group.
        """
        copy_feature_group = fg.FeatureGroup.from_response_json(feature_group.to_dict())
        copy_feature_group.topic_name = topic_name
        self._feature_group_api._update_metadata(
            feature_group, copy_feature_group, "updateMetadata"
        )

    def _update_notification_topic_name(
        self, feature_group: fg.FeatureGroup, notification_topic_name: str
    ) -> None:
        """Updates the notification_topic_name of a feature group.

        Parameters:
            feature_group: The feature group to update.
            notification_topic_name: The new notification topic name to set on the feature group.
        """
        copy_feature_group = fg.FeatureGroup.from_response_json(feature_group.to_dict())
        copy_feature_group.notification_topic_name = notification_topic_name
        self._feature_group_api._update_metadata(
            feature_group, copy_feature_group, "updateMetadata"
        )

    def _update_deprecated(
        self, feature_group: fg.FeatureGroup, deprecate: bool
    ) -> None:
        """Updates the deprecation status of a feature group.

        Parameters:
            feature_group: The feature group to update.
            deprecate: The new deprecation status to set on the feature group.
        """
        copy_feature_group = fg.FeatureGroup.from_response_json(feature_group.to_dict())
        self._feature_group_api._update_metadata(
            feature_group, copy_feature_group, "deprecate", deprecate
        )

    def _insert_stream(
        self,
        feature_group: fg.FeatureGroup | fg.ExternalFeatureGroup,
        dataframe,
        query_name,
        output_mode,
        await_termination,
        timeout,
        checkpoint_dir,
        write_options,
        transformation_context: dict[str, Any] = None,
        transform: bool = True,
    ):
        if not feature_group.online_enabled and not feature_group.stream:
            raise exceptions.FeatureStoreException(
                "Online storage is not enabled for this feature group. "
                "It is currently only possible to stream to the online storage."
            )

        dataframe = self._widen_embedding_integer_arrays(feature_group, dataframe)
        dataframe_features = engine._get_instance()._parse_schema_feature_group(
            dataframe, feature_group.time_travel_format
        )
        dataframe_features = (
            self._update_feature_group_schema_on_demand_transformations(
                feature_group=feature_group, features=dataframe_features
            )
        )

        if feature_group.transformation_functions and transform:
            try:
                dataframe = transformation_function_engine.TransformationFunctionEngine._apply_transformation_functions(
                    execution_graph=feature_group._transformation_function_execution_dag,
                    data=dataframe,
                    online=False,
                    transformation_context=transformation_context,
                )
            except exceptions.TransformationFunctionException as e:
                if not e.missing_features:
                    raise
                raise exceptions.FeatureStoreException(
                    f"The following feature(s): {e.missing_features}, specified in the {e.transformation_type} transformation function '{e.transformation_function_name}' are not present in the dataframe being inserted into the feature group. "
                    "Please verify that the correct feature names are used in the transformation function and that these features exist in the dataframe being inserted"
                ) from e

        util._validate_embedding_feature_type(
            feature_group.embedding_index, dataframe_features
        )

        if not feature_group._id:
            self._save_feature_group_metadata(
                feature_group,
                dataframe_features,
                write_options,
            )

            if not feature_group.stream:
                # insert_stream method was called on non stream feature group object that has not been saved.
                # we will use save_dataframe method on empty dataframe to create directory structure
                offline_write_options = write_options
                online_write_options = write_options
                engine._get_instance()._save_dataframe(
                    feature_group,
                    engine._get_instance()._create_empty_df(dataframe),
                    (
                        hudi_engine.HudiEngine.HUDI_BULK_INSERT
                        if feature_group.time_travel_format == "HUDI"
                        else None
                    ),
                    feature_group.online_enabled,
                    None,
                    offline_write_options,
                    online_write_options,
                )
        else:
            # else, just verify that feature group schema matches user-provided dataframe
            self._verify_schema_compatibility(
                self._columns_for_user_schema(feature_group), dataframe_features
            )

        if not feature_group.stream:
            warnings.warn(
                "`insert_stream` method in the next release will be available only for feature groups created with "
                "`stream=True`.",
                stacklevel=1,
            )

        return engine._get_instance()._save_stream_dataframe(
            feature_group,
            dataframe,
            query_name,
            output_mode,
            await_termination,
            timeout,
            checkpoint_dir,
            write_options,
        )

    def _save_feature_group_metadata(
        self,
        feature_group,
        dataframe_features,
        write_options,
    ):
        feature_schema_available = (
            feature_group.columns is not None and len(feature_group.columns) > 0
        )

        # this means FG doesn't exist and should create the new one
        if len(feature_group.columns) == 0:
            # User didn't provide a schema; extract it from the dataframe
            feature_group._features = dataframe_features
        elif dataframe_features:
            # User provided a schema; check if it is compatible with dataframe.
            self._verify_schema_compatibility(
                self._columns_for_user_schema(feature_group), dataframe_features
            )

        # set primary, foreign and partition key columns
        # we should move this to the backend
        util._verify_attribute_key_names(feature_group)

        for feat in feature_group.columns:
            if feat.name in feature_group.primary_key:
                feat.primary = True
            if feat.name in feature_group.foreign_key:
                feat.foreign = True
            if feat.name in feature_group.partition_key:
                feat.partition = True
            if (
                feature_group.hudi_precombine_key is not None
                and feat.name == feature_group.hudi_precombine_key
            ):
                feat.hudi_precombine_key = True

        if feature_group.stream:
            # when creating a stream feature group, users have the possibility of passing
            # a spark_job_configuration object as part of the write_options with the key "spark"
            # filter out consumer config, not needed for delta streamer
            _spark_options = write_options.pop("spark", None)
            _client_only_options = {
                "kafka_producer_config",
                "online_ingestion_options",
            }
            _write_options = (
                [
                    {"name": k, "value": v}
                    for k, v in write_options.items()
                    if k not in _client_only_options
                ]
                if write_options
                else None
            )
            feature_group._deltastreamer_jobconf = DeltaStreamerJobConf(
                _write_options, _spark_options
            )

        if (
            feature_group.sink_enabled
            and feature_group.storage_connector.type == StorageConnector.REST
            and (
                not feature_group.data_source
                or not feature_group.data_source.rest_endpoint
            )
        ):
            raise exceptions.FeatureStoreException(
                "REST endpoint configuration is missing in the data source."
            )
        is_new_feature_group = feature_group.id is None
        requested_sink_job_conf = feature_group.sink_job_conf
        requested_sink_job = feature_group.sink_job
        pre_save_features = list(feature_group.columns) if feature_group.columns else []
        pre_save_rest_endpoint = (
            feature_group.data_source.rest_endpoint
            if feature_group.data_source
            else None
        )
        new_fg = self._feature_group_api._save(feature_group)
        if (
            pre_save_rest_endpoint
            and new_fg.data_source
            and not new_fg.data_source.rest_endpoint
        ):
            new_fg.data_source.rest_endpoint = pre_save_rest_endpoint
        if feature_group.sink_enabled and isinstance(
            requested_sink_job, MultiTableIngestionJob
        ):
            # Shared multi-table job: register this feature group as a target
            # locally; the job itself is created when the user saves the job.
            self._attach_to_shared_ingestion_job(
                new_fg,
                requested_sink_job,
                requested_sink_job_conf,
                pre_save_features,
            )
        else:
            self._create_sink_job_if_needed(
                new_fg,
                is_new_feature_group,
                sink_job_conf=requested_sink_job_conf,
                source_features=pre_save_features,
            )

        if feature_schema_available:
            # create empty table to write feature schema to table path. The
            # engines apply the feature group's partitioned_by at creation
            # (Iceberg partition spec, Delta liquid clustering, Hudi grain
            # columns).
            self._save_empty_table(feature_group, write_options=write_options)

        print(
            "Feature Group created successfully, explore it at \n"
            + util._get_feature_group_url(
                feature_store_id=feature_group.feature_store_id,
                feature_group_id=feature_group.id,
            )
        )

    @staticmethod
    def _columns_for_user_schema(feature_group):
        """Return the feature-group columns the user is expected to supply in their dataframe.

        On HUDI, `partitioned_by` temporal transforms create synthetic grain
        columns on the FG schema (appended by the backend, derived from
        event_time by the write path), so the user dataframe must not carry
        them. The other formats add no columns.
        """
        if (feature_group.time_travel_format or "").upper() != "HUDI":
            return feature_group.columns
        transforms = partition_transforms._try_parse(
            getattr(feature_group, "partitioned_by", None)
        )
        grain_set = set(partition_transforms._temporal_grains(transforms or []))
        if not grain_set:
            return feature_group.columns
        return [c for c in feature_group.columns if c.name not in grain_set]

    def _update_ttl(
        self,
        feature_group: fg.FeatureGroup,
        ttl: int | None = None,
        enabled: bool | None = None,
    ):
        """Updates the TTL configuration of a feature group.

        Parameters:
            feature_group: The feature group to update.
            ttl: The new TTL value to set on the feature group, in seconds.
            enabled: The new TTL enabled status to set on the feature group.
        """
        copy_feature_group = fg.FeatureGroup.from_response_json(feature_group.to_dict())

        if ttl is not None:
            copy_feature_group.ttl = ttl
        if enabled is not None:
            copy_feature_group.ttl_enabled = enabled

        self._feature_group_api._update_metadata(
            feature_group, copy_feature_group, "updateMetadata"
        )

    def _save_empty_table(self, feature_group, write_options=None):
        # If time travel format is DELTA or ICEBERG, an empty table is needed to be created
        # such that the feature schema is written to the table and
        # the subsequent writes in python can refer to that schema.
        time_travel_format = (
            feature_group.time_travel_format.upper()
            if feature_group.time_travel_format is not None
            else None
        )
        if time_travel_format == "DELTA":
            spark_session, spark_context = (
                FeatureGroupEngine._get_spark_session_and_context()
            )

            delta_engine_instance = delta_engine.DeltaEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            delta_engine_instance._save_empty_table(write_options=write_options)
        elif time_travel_format == "ICEBERG":
            spark_session, spark_context = (
                FeatureGroupEngine._get_spark_session_and_context()
            )
            if spark_session is None and not HAS_PYICEBERG:
                # Without Spark and without pyiceberg the table cannot be
                # created client-side; the materialization job running on the
                # cluster creates it on first write instead.
                return

            iceberg_engine_instance = iceberg_engine.IcebergEngine(
                feature_group.feature_store_id,
                feature_group.feature_store_name,
                feature_group,
                spark_session,
                spark_context,
            )
            if (
                spark_session is None
                and not iceberg_engine_instance._pyiceberg_write_supported()
            ):
                # PyIceberg cannot reach this storage from this client; the
                # materialization job creates the table on first write instead.
                return
            iceberg_engine_instance._save_empty_table(write_options=write_options)

    def _attach_to_shared_ingestion_job(
        self,
        feature_group: fg.FeatureGroup,
        shared_job: MultiTableIngestionJob,
        sink_job_conf: SinkJobConfiguration | None,
        source_features: list[feature.Feature] | None,
    ) -> None:
        """Register a feature group as a target of a shared multi-table job.

        The job is created later when the user saves it; here we only build the
        per-target config, mirroring the single-table sink job: default column
        mappings so the SDK's sanitized feature names map back to their source
        columns, and the REST endpoint from the data source for REST connectors.
        """
        target_conf = sink_job_conf or SinkJobConfiguration()
        target_conf = self._merge_default_sink_column_mappings(
            source_features or feature_group.columns,
            target_conf,
        )
        if (
            feature_group.storage_connector is not None
            and feature_group.storage_connector.type == StorageConnector.REST
            and feature_group.data_source is not None
            and feature_group.data_source.rest_endpoint is not None
        ):
            target_conf._endpoint_config = feature_group.data_source.rest_endpoint
        shared_job._attach_feature_group(feature_group, target_conf)
        feature_group._sink_job = shared_job

    def _create_sink_job_if_needed(
        self,
        feature_group: fg.FeatureGroup,
        is_new_feature_group: bool,
        sink_job_conf: SinkJobConfiguration | None = None,
        source_features: list[feature.Feature] | None = None,
    ) -> None:
        if not is_new_feature_group or not feature_group.sink_enabled:
            return
        sink_job_conf = (
            sink_job_conf or feature_group.sink_job_conf or SinkJobConfiguration()
        )
        sink_job_conf = self._merge_default_sink_column_mappings(
            source_features or feature_group.columns,
            sink_job_conf,
        )
        job_name = sink_job_conf.name
        job_name = job_name or self._get_default_ingestion_job_name(feature_group)
        kwargs: dict[str, Any] = {}
        kwargs["featuregroup_id"] = feature_group.id
        kwargs["featurestore_id"] = feature_group.feature_store_id
        kwargs["storage_connector_id"] = feature_group.storage_connector.id
        if (
            feature_group.storage_connector.type == StorageConnector.REST
            and feature_group.data_source.rest_endpoint
        ):
            kwargs["endpoint_config"] = feature_group.data_source.rest_endpoint
        sink_job_conf._set_extra_params(**kwargs)
        job = self._job_api.create(job_name, sink_job_conf)
        feature_group._sink_job = job
        feature_group._sink_job_conf = sink_job_conf
        print(f"Sink job created successfully, explore it at {job.get_url()}")
        if sink_job_conf.schedule_config:
            self._job_api.create_or_update_schedule_job(
                job_name, sink_job_conf.schedule_config
            )

    @staticmethod
    def _merge_default_sink_column_mappings(
        features: list[feature.Feature],
        sink_job_conf: SinkJobConfiguration,
    ) -> SinkJobConfiguration:
        existing_mappings = sink_job_conf.column_mappings or []
        existing_features = {mapping.feature_name for mapping in existing_mappings}

        default_mappings = [
            FeatureColumnMapping(
                source_column=getattr(feat, "original_name", feat.name),
                feature_name=feat.name,
            )
            for feat in features
            if not feat.on_demand and feat.name not in existing_features
        ]
        sink_job_conf.column_mappings = existing_mappings + default_mappings
        return sink_job_conf

    def _get_default_ingestion_job_name(self, feature_group: fg.FeatureGroup) -> str:
        return f"{feature_group.storage_connector.name}_to_{util._feature_group_name(feature_group)}"
