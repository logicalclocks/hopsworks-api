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
import datetime
import json
import logging
import os
import re
import uuid
import warnings
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote, urlparse

from hopsworks_common import client
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core import project_api
from hopsworks_common.core.constants import HAS_POLARS
from hopsworks_common.core.type_systems import _convert_offline_type_to_pyarrow_type
from hsfs import feature_group, feature_group_commit, util
from hsfs.core import (
    feature_group_api,
    partition_transforms,
    training_snapshot,
    variable_api,
)


if TYPE_CHECKING:
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    from hsfs.constructor import hudi_feature_group_alias


class _CommitFileGone(Exception):
    """A commit file listed in a Delta log was removed before it was read, as log cleanup does."""


# Note: Avoid importing optional Delta dependencies at module import time.
# They are imported on-demand inside methods to provide friendly errors only
# when the functionality is used.
_logger = logging.getLogger(__name__)


def _as_ingest_date(value: str | datetime.date | None) -> str | None:
    """`after_ingest_date` as a plain `YYYY-MM-DD` string, or None.

    The Spark path puts this straight into an OPTIMIZE predicate, so a value that is not
    a date is a value that rewrites the predicate: `2026-09-10' OR '1'='1` compacts the
    whole table instead of one partition. Parsing it here is what makes the quoting below
    safe, and it turns a malformed date into an error naming the argument rather than an
    engine error naming a partition filter.
    """
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        value = value.date()
    if isinstance(value, datetime.date):
        return value.isoformat()
    try:
        return datetime.date.fromisoformat(str(value).strip()).isoformat()
    except ValueError as error:
        raise FeatureStoreException(
            f"after_ingest_date must be a date as YYYY-MM-DD, got {value!r}."
        ) from error


def _is_delta_table_at(spark_session, path: str) -> bool:
    """Return True iff *path* contains a Delta table.

    The classic ``delta.tables.DeltaTable.isDeltaTable`` reaches
    ``spark._sc._jvm`` internally, which Spark Connect sessions don't expose.
    For Connect, probe via ``DESCRIBE DETAIL delta.<path>`` instead — it
    succeeds only when *path* is a Delta table and otherwise raises an
    AnalysisException that we treat as "not a Delta table".
    """
    from hopsworks_common.spark_connect_utils import _is_spark_connect_session

    if _is_spark_connect_session(spark_session):
        try:
            spark_session.sql(f"DESCRIBE DETAIL delta.`{path}`").take(1)
            return True
        except Exception:  # noqa: BLE001 - any failure means not a Delta table here
            return False
    try:
        from delta.tables import DeltaTable
    except ImportError as e:
        raise ImportError(
            "Delta Lake (delta-spark) is required for Spark operations. "
            "Install 'delta-spark' or include it in your environment."
        ) from e
    return DeltaTable.isDeltaTable(spark_session, path)


def _delta_table_for_path(spark_session, path: str):
    """Return a ``DeltaTable`` handle for *path*.

    On classic Spark, defers to ``delta.tables.DeltaTable.forPath``.
    On Spark Connect, requires ``delta.connect.tables`` (delta-spark 4.0+);
    older delta-spark versions do not support Connect-mode handle ops like
    merge/history, so we raise a clear error pointing at the upgrade path.
    """
    from hopsworks_common.spark_connect_utils import _is_spark_connect_session

    if _is_spark_connect_session(spark_session):
        try:
            from delta.connect.tables import DeltaTable
        except ImportError as e:
            raise ImportError(
                "Spark Connect mode requires delta-spark>=4.0 for merge / "
                "history / forPath operations (delta.connect.tables). The "
                "currently installed delta-spark does not provide it."
            ) from e
        return DeltaTable.forPath(spark_session, path)
    try:
        from delta.tables import DeltaTable
    except ImportError as e:
        raise ImportError(
            "Delta Lake (delta-spark) is required for Spark operations. "
            "Install 'delta-spark' or include it in your environment."
        ) from e
    return DeltaTable.forPath(spark_session, path)


class DeltaEngine:
    DELTA_SPARK_FORMAT = "delta"
    DELTA_QUERY_TIME_TRAVEL_AS_OF_INSTANT = "timestampAsOf"
    DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION = "versionAsOf"
    DELTA_ENABLE_CHANGE_DATA_FEED = "delta.enableChangeDataFeed"
    DELTA_DOT_PREFIX = "delta."
    DELTA_GLUE_CATALOG_IMPL = "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    APPEND = "append"
    REPLACE = "replace"
    OVERWRITE = "overwrite"
    # A publish holds one staged row group, the batches that delta-rs queues before its writer and the writer's row
    # group. Each has a bound in rows and one in bytes, since a row may be a few numbers or a document.
    STAGE_ROW_GROUP = (16 * 1024, 16 * 1024 * 1024)
    PUBLISH_BATCH = (1024, 1024 * 1024)
    PUBLISH_ROW_GROUP = (128 * 1024, 64 * 1024 * 1024)
    # What Parquet adds to a row group for each column, however few its rows: 94 bytes for a column of numbers.
    COLUMN_HEADERS_BYTES = 128
    RETENTION_CHECK_CONF = "spark.databricks.delta.retentionDurationCheck.enabled"
    OPTIMIZE_THREADS_CONF = "spark.databricks.delta.optimize.maxThreads"
    OPTIMIZE_FILE_SIZE_CONF = "spark.databricks.delta.optimize.maxFileSize"

    def __init__(
        self,
        feature_store_id: int,
        feature_store_name: str,
        feature_group: feature_group.FeatureGroup,
        spark_session,
        spark_context,
    ):
        _logger.debug(
            f"Initializing DeltaEngine {feature_group.name} v{feature_group.version}"
        )
        self._feature_group = feature_group
        self._spark_context = spark_context
        self._spark_session = spark_session
        if self._spark_session:
            if self._spark_context is not None:
                # Classic Spark: catalog config is mutable at runtime.
                self._spark_session.conf.set(
                    "spark.sql.catalog.spark_catalog",
                    self.DELTA_GLUE_CATALOG_IMPL,
                )
            else:
                # Spark Connect: static config — must be set at builder time.
                # Verify it is present and warn if not.
                try:
                    ext = str(self._spark_session.conf.get("spark.sql.extensions", ""))
                except Exception:
                    ext = ""
                if "DeltaSparkSessionExtension" not in ext:
                    _logger.warning(
                        "Delta SQL extension not configured on this SparkSession. "
                        "Delta operations such as VACUUM may fail. "
                        "Set spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
                        "on the SparkSession builder."
                    )
        self._feature_store_id = feature_store_id
        self._feature_store_name = feature_store_name

        self._feature_group_api = feature_group_api.FeatureGroupApi()
        self._variable_api = variable_api.VariableApi()
        self._project_api = project_api.ProjectApi()
        # Spark reaches HopsFS through its own Hadoop configuration; delta-rs only runs without a Spark session.
        if self._spark_session is None:
            self._setup_delta_rs()

    def _save_delta_fg(
        self,
        dataset: pd.DataFrame | pa.Table | pl.DataFrame,
        write_options: dict[str, Any] | None,
        validation_id: int | None = None,
        operation: str = "upsert",
    ) -> feature_group_commit.FeatureGroupCommit:
        operation = operation.lower() if operation else "upsert"
        if self._spark_session is not None:
            _logger.debug(
                f"Saving Delta dataset using spark to feature group {self._feature_group.name} v{self._feature_group.version}"
            )
            fg_commit = self._write_delta_dataset(dataset, write_options, operation)
        else:
            _logger.debug(
                f"Saving Delta dataset using delta-rs to feature group {self._feature_group.name} v{self._feature_group.version}"
            )
            fg_commit = self._write_delta_rs_dataset(
                dataset, write_options=write_options, operation=operation
            )
        fg_commit.validation_id = validation_id
        return self._feature_group_api._commit(self._feature_group, fg_commit)

    def _register_temporary_table(
        self,
        delta_fg_alias,
        read_options: dict[str, Any] | None = None,
        is_cdc_query: bool = False,
    ):
        location = self._feature_group.prepare_spark_location()
        _logger.debug(
            f"Registering temporary table for Delta feature group {self._feature_group.name} v{self._feature_group.version} at location {location}"
        )

        delta_options = self._setup_delta_read_opts(
            delta_fg_alias, location=location, read_options=read_options
        )
        if not is_cdc_query:
            pinned_version = getattr(
                delta_fg_alias, "left_feature_group_end_version", None
            )
            read_version, later = pinned_version, None
            # a snapshot read only: an incremental read keeps the bounds it was given
            if (
                pinned_version is not None
                and not delta_fg_alias.left_feature_group_start_timestamp
            ):
                read_version, later = self._resolve_pinned_version(
                    location, pinned_version
                )
                delta_options[self.DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION] = read_version
                if read_version != pinned_version:
                    _logger.debug(
                        "Reading Delta version %s of feature group %s v%s for its recorded version %s: only maintenance was committed in between",
                        read_version,
                        self._feature_group.name,
                        self._feature_group.version,
                        pinned_version,
                    )
            try:
                df = (
                    self._spark_session.read.format(self.DELTA_SPARK_FORMAT)
                    .options(**delta_options)
                    .load(location)
                )
                if pinned_version is not None:
                    self._check_pinned_files(
                        location,
                        read_version,
                        delta_fg_alias.left_feature_group_end_timestamp,
                        pinned_version=pinned_version,
                        later=later,
                    )
                # inside the handler too: a Spark Connect session reports a version it cannot open only here
                df.createOrReplaceTempView(delta_fg_alias.alias)
            except training_snapshot.MissingSnapshotError:
                raise
            except Exception as e:
                if pinned_version is not None and self._is_missing_version_error(e):
                    raise training_snapshot._missing(
                        self._feature_group,
                        pinned_version,
                        delta_fg_alias.left_feature_group_end_timestamp,
                    ) from e
                raise
        else:
            from pyspark.sql.functions import col

            # CDC query - remove duplicates for upserts and do not include deleted rows
            # to match behavior of other engines.
            (
                self._spark_session.read.format(self.DELTA_SPARK_FORMAT)
                .options(**delta_options)
                .load(location)
                .filter(col("_change_type").isin("update_postimage", "insert"))
                .createOrReplaceTempView(delta_fg_alias.alias)
            )

    def _setup_delta_read_opts(
        self,
        delta_fg_alias: hudi_feature_group_alias.HudiFeatureGroupAlias,
        location: str | None = None,
        read_options: dict[str, Any] | None = None,
    ):
        delta_options = {}
        # delta read options do not have the "delta." prefix
        user_options = {
            (
                key[len(self.DELTA_DOT_PREFIX) :]
                if isinstance(key, str)
                and key.lower().startswith(self.DELTA_DOT_PREFIX)
                else key
            ): value
            for key, value in (read_options or {}).items()
        }
        # Spark option names are case-insensitive
        user_names = {str(name).lower() for name in user_options}
        user_bounds = [
            bound
            for bound in self._DELTA_CDF_BOUND_OPTIONS
            if user_names & {option.lower() for option in bound}
        ]
        pinned_version = getattr(delta_fg_alias, "left_feature_group_end_version", None)
        if (
            pinned_version is not None
            and not delta_fg_alias.left_feature_group_start_timestamp
        ):
            training_snapshot._reject_time_travel_options(
                self._feature_group,
                read_options,
                self.PINNED_CONFLICTING_OPTIONS,
                prefix=self.DELTA_DOT_PREFIX,
            )
            delta_options = {self.DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION: pinned_version}
        elif delta_fg_alias.left_feature_group_end_timestamp is None and (
            delta_fg_alias.left_feature_group_start_timestamp is None
            or delta_fg_alias.left_feature_group_start_timestamp == 0
        ):
            # snapshot query latest state
            delta_options = {}
        elif (
            delta_fg_alias.left_feature_group_end_timestamp is not None
            and delta_fg_alias.left_feature_group_start_timestamp is None
        ):
            # Snapshot query with end time: the version is resolved from the Delta log instead of passing timestampAsOf.
            # The clocks involved: _delta_version_at.
            end_ts = delta_fg_alias.left_feature_group_end_timestamp
            version = (
                self._delta_resolve_version(location, end_ts) if location else None
            )
            if version is not None:
                delta_options = {
                    self.DELTA_QUERY_TIME_TRAVEL_AS_OF_VERSION: version,
                }
            else:
                _delta_commit_end_time = util._get_delta_datestr_from_timestamp(end_ts)
                delta_options = {
                    self.DELTA_QUERY_TIME_TRAVEL_AS_OF_INSTANT: _delta_commit_end_time,
                }
        elif delta_fg_alias.left_feature_group_start_timestamp is not None:
            # Change data feed query with start and optional end time.
            # The bounds are resolved to versions for the same clock reason as the snapshot query: a timestamp equal to a delta-rs commit's recorded time resolves to the version before it.
            start_ts = delta_fg_alias.left_feature_group_start_timestamp
            end_ts = delta_fg_alias.left_feature_group_end_timestamp
            start_version = (
                self._delta_starting_version(location, start_ts) if location else None
            )
            # the backend sends the end commit's table version when it recorded one
            end_version = pinned_version
            if end_version is None and end_ts is not None and location:
                end_version = self._delta_resolve_version(location, end_ts)
            if (
                start_version is not None
                and end_version is not None
                and start_version > end_version
                and self._DELTA_CDF_BOUND_OPTIONS[1] not in user_bounds
            ):
                # The backend rejects a window without commits, so the start resolves past the end only when the two clocks disagree on where it falls: a Spark commit's commitInfo timestamp can precede the start while its file time, the time recorded for it, follows it.
                # Delta rejects a start version past the end version; the end commit alone is the nearest range it accepts.
                start_version = end_version
            delta_options = {"readChangeFeed": "true"}
            if start_version is not None:
                delta_options["startingVersion"] = start_version
            else:
                delta_options["startingTimestamp"] = (
                    util._get_delta_datestr_from_timestamp(start_ts)
                )
            if end_version is not None:
                delta_options["endingVersion"] = end_version
            elif end_ts is not None:
                delta_options["endingTimestamp"] = (
                    util._get_delta_datestr_from_timestamp(end_ts)
                )

        # A bound the user sets replaces ours in either form, since Delta rejects a version and a timestamp for the same bound.
        for bound in user_bounds:
            for option in bound:
                delta_options.pop(option, None)
        delta_options.update(user_options)

        _logger.debug(
            f"Delta read options for feature group {self._feature_group.name} v{self._feature_group.version}: {delta_options}"
        )

        return delta_options

    # Read options that would open a pinned read at another version.
    PINNED_CONFLICTING_OPTIONS = {
        "versionAsOf",
        "timestampAsOf",
        "readChangeFeed",
        "startingVersion",
        "startingTimestamp",
        "endingVersion",
        "endingTimestamp",
    }

    _DELTA_CDF_BOUND_OPTIONS = (
        ("startingVersion", "startingTimestamp"),
        ("endingVersion", "endingTimestamp"),
    )

    @staticmethod
    def _is_missing_version_error(error: Exception) -> bool:
        """Whether Delta refused a time travel because the version's log is gone."""
        text = str(error)
        return (
            "VersionNotFound" in text
            or "DELTA_VERSIONS_NOT_CONTIGUOUS" in text
            or ("time travel" in text.lower() and "version" in text.lower())
        )

    def _check_pinned_files(
        self,
        location: str,
        version: int,
        commit_time: int | None,
        pinned_version: int | None = None,
        later: list[int] | None = None,
    ):
        """Fail now, with the missing-snapshot error, when a vacuum removed files of `version`, the version a read opens.

        A vacuum leaves the log alone and shows up only when its files are read, deep inside a later Spark job, and not every vacuum is recorded in the log either.
        A vacuum deletes only files that the latest version no longer reads, so a file of `version` can be gone only if a later commit removed it.
        The check therefore reads the commits after `version` and lists only the directories of the files they removed and did not add back.
        A version that is still the latest is not checked.
        The error names `pinned_version`, the version the training dataset recorded, when `version` is read in its place.
        `later` is a listing `_versions_after` already made, of `version` or of one before it.
        """
        jvm = getattr(self._spark_session, "_jvm", None)
        jsc = getattr(self._spark_session, "_jsc", None)
        if jvm is None or jsc is None:
            return
        if later is None:
            later = self._versions_after(location, version)
        later = [v for v in later if v > version]
        if not later:
            return
        conf = jsc.hadoopConfiguration()
        log_dir = location.rstrip("/") + "/_delta_log"
        by_directory = {}
        for file in self._files_removed_after(location, log_dir, later):
            path = jvm.org.apache.hadoop.fs.Path(file)
            by_directory.setdefault(path.getParent().toString(), set()).add(
                path.getName()
            )
        for directory, names in by_directory.items():
            path = jvm.org.apache.hadoop.fs.Path(directory)
            fs = path.getFileSystem(conf)
            present = (
                {status.getPath().getName() for status in fs.listStatus(path)}
                if fs.exists(path)
                else set()
            )
            if not names <= present:
                raise training_snapshot._missing(
                    self._feature_group,
                    version if pinned_version is None else pinned_version,
                    commit_time,
                )

    def _versions_after(self, location: str, version: int) -> list[int]:
        """The versions after `version` that have a commit file in the log, ascending.

        Empty for a table that is not there, which is the reader's error to report.
        """
        log_dir = location.rstrip("/") + "/_delta_log"
        jvm = getattr(self._spark_session, "_jvm", None)
        jsc = getattr(self._spark_session, "_jsc", None)
        if jvm is None or jsc is None:
            names = self._log_file_names(log_dir)
        else:
            log_path = jvm.org.apache.hadoop.fs.Path(log_dir)
            fs = log_path.getFileSystem(jsc.hadoopConfiguration())
            if not fs.exists(log_path):
                return []
            names = [status.getPath().getName() for status in fs.listStatus(log_path)]
        return sorted(
            int(match.group(1))
            for name in names
            if (match := self._DELTA_COMMIT_FILE.match(name))
            and int(match.group(1)) > version
        )

    def _log_file_names(self, log_dir: str) -> list[str]:
        """The names of the JSON files in `log_dir`, listed by Spark itself for a session without a JVM, as on Spark Connect.

        Empty when the directory is not there; any other failure to list it is raised.
        """
        from pyspark.errors import AnalysisException  # noqa: PLC0415

        try:
            rows = (
                self._spark_session.read.format("binaryFile")
                .option("pathGlobFilter", "*.json")
                .load(log_dir)
                .select("path")
                .collect()
            )
        except AnalysisException as e:
            if not self._is_path_not_found(e):
                raise
            return []
        return [row.path.rsplit("/", 1)[-1] for row in rows]

    @staticmethod
    def _is_path_not_found(error: Exception) -> bool:
        """Whether Spark failed because a path it was given is not there, by the error's condition and not its text."""
        # getCondition from Spark 4, getErrorClass before it
        condition = getattr(error, "getCondition", None) or getattr(
            error, "getErrorClass", None
        )
        return condition is not None and condition() == "PATH_NOT_FOUND"

    def _resolve_pinned_version(
        self, location: str, version: int
    ) -> tuple[int, list[int]]:
        """The version to read for a pinned `version`, and the listing of the log after `version` it was resolved against.

        Log cleanup can remove a listed commit file before it is read: the log is then listed once more, and if that happens again the pinned version itself is read.
        """
        for _ in range(2):
            later = self._versions_after(location, version)
            try:
                return self._equivalent_version(location, version, later), later
            except _CommitFileGone:
                continue
        return version, self._versions_after(location, version)

    # commit files read at a time while following the commits after a pinned version
    _DELTA_EQUIVALENT_BATCH = 32
    # The most commits followed after a pinned version, as in flyingduck's snapshot.MAX_FOLLOWED_COMMITS.
    # A feature group that is not written to gets a commit from a compaction that rewrote files and from a vacuum that deleted some, a handful in all.
    _DELTA_EQUIVALENT_MAX = 256

    def _equivalent_version(
        self, location: str, version: int, later: list[int] | None = None
    ) -> int:
        """The newest version that holds the same rows as `version`.

        A compaction and a vacuum register no feature group commit, so the version a training dataset recorded can precede them, and the vacuum then deletes its files although the table still holds its rows.
        The commits right after `version` are followed for as long as they change no rows, and the last one is returned: `version` itself when the next commit changes data or its file is gone.
        The commit file of `version` is not read, so this also holds when log cleanup removed it.
        `later` is the listing `_versions_after` made of `version`, read here when not given.

        Raises:
            _CommitFileGone: A commit file in `later` is not there any more.
        """
        if later is None:
            later = self._versions_after(location, version)
        following = [
            candidate
            for i, candidate in enumerate(later[: self._DELTA_EQUIVALENT_MAX])
            if candidate == version + 1 + i
        ]
        log_dir = location.rstrip("/") + "/_delta_log"
        for start in range(0, len(following), self._DELTA_EQUIVALENT_BATCH):
            batch = following[start : start + self._DELTA_EQUIVALENT_BATCH]
            preserving = self._data_preserving_versions(log_dir, batch)
            for candidate in batch:
                if candidate not in preserving:
                    return version
                version = candidate
        return version

    def _data_preserving_versions(self, log_dir: str, versions: list[int]) -> set[int]:
        """The commits among `versions` that leave the table's rows as they were.

        Every line of such a commit holds one action: a commitInfo, a transaction identifier, domain metadata, or a file action with `dataChange` false, which the Delta protocol reserves for files rewritten without changing data.
        OPTIMIZE writes those, and a logged VACUUM writes only a commitInfo.
        Any other action, a schema or protocol change and one this reader does not know included, makes the commit one that may change what a read returns.
        So does a file action with a deletion vector, since not every writer applies the vector when it rewrites the file, and a line that is not one well-formed action.
        Keep the rule in step with `snapshot._preserves_data` in flyingduck.

        Raises:
            _CommitFileGone: One of the commit files is not there any more.
        """
        from pyspark.errors import AnalysisException  # noqa: PLC0415
        from pyspark.sql import functions as F  # noqa: PLC0415
        from pyspark.sql import types as T  # noqa: PLC0415

        # an object reads as a map and anything else as null, whatever the object holds
        body = T.MapType(T.StringType(), T.StringType())
        file_action = T.StructType(
            [
                T.StructField("dataChange", T.BooleanType()),
                # as text: only whether it is there matters
                T.StructField("deletionVector", T.StringType()),
            ]
        )
        action = F.from_json(
            "value",
            T.StructType(
                [
                    T.StructField("commitInfo", body),
                    T.StructField("txn", body),
                    T.StructField("domainMetadata", body),
                    T.StructField("add", file_action),
                    T.StructField("remove", file_action),
                ]
            ),
        )

        def _rewrites(kind):
            return (
                action[kind].isNotNull()
                & (action[kind]["dataChange"] == F.lit(False))
                & action[kind]["deletionVector"].isNull()
            )

        # The typed read above ignores what it has no field for, so the line's own names say whether it holds one action and which.
        names = F.map_keys(F.from_json("value", body))
        # null for an empty object, where indexing would raise under ANSI SQL
        kind = F.get(names, F.lit(0))
        preserving = F.coalesce(
            (F.size(names) == 1)
            & F.when(kind == "commitInfo", action["commitInfo"].isNotNull())
            .when(kind == "txn", action["txn"].isNotNull())
            .when(kind == "domainMetadata", action["domainMetadata"].isNotNull())
            .when(kind == "add", _rewrites("add"))
            .when(kind == "remove", _rewrites("remove"))
            .otherwise(F.lit(False)),
            F.lit(False),
        )
        try:
            rows = (
                self._spark_session.read.text(
                    [f"{log_dir}/{v:020d}.json" for v in versions]
                )
                .where(F.trim("value") != "")
                .groupBy(F.input_file_name().alias("file"))
                .agg(F.min(preserving.cast("int")).alias("preserving"))
                .collect()
            )
        except AnalysisException as e:
            if not self._is_path_not_found(e):
                raise
            raise _CommitFileGone from e
        return {
            int(match.group(1))
            for row in rows
            if row.preserving == 1
            and (match := self._DELTA_COMMIT_FILE.match(row.file.rsplit("/", 1)[-1]))
        }

    def _files_removed_after(
        self, location: str, log_dir: str, versions: list[int]
    ) -> list[str]:
        """Full paths of the files that the commits `versions` remove and do not add back.

        The commit files are read by Spark and only the resulting paths reach the driver.
        """
        from pyspark.sql import functions as F  # noqa: PLC0415
        from pyspark.sql import types as T  # noqa: PLC0415

        path_struct = T.StructType([T.StructField("path", T.StringType())])
        commits = self._spark_session.read.schema(
            T.StructType(
                [
                    T.StructField("add", path_struct),
                    T.StructField("remove", path_struct),
                ]
            )
        ).json([f"{log_dir}/{v:020d}.json" for v in versions])
        removed = commits.select(F.col("remove.path").alias("path")).where(
            F.col("path").isNotNull()
        )
        added = commits.select(F.col("add.path").alias("path")).where(
            F.col("path").isNotNull()
        )
        # the log keeps paths relative to the table and URI-encoded; a shallow clone's are absolute
        return [
            unquote(row.path)
            if urlparse(row.path).scheme
            else location.rstrip("/") + "/" + unquote(row.path)
            for row in removed.subtract(added).collect()
        ]

    _DELTA_COMMIT_FILE = re.compile(r"^(\d{20})\.json$")
    # A commit file lists one action per line and its commitInfo is normally the first one.
    # A file whose commitInfo is not within this many lines is treated as having none.
    _DELTA_COMMIT_INFO_MAX_LINES = 10000
    # commit files read from the newest before the full scan takes over
    _DELTA_LOG_TAIL_MAX_VERSIONS = 256
    # The most two writers' clocks are taken to disagree by.
    # Below the newest commit at or before the bound, the search for the commit recorded at the bound goes on this far.
    _DELTA_CLOCK_SKEW_MS = 5 * 60 * 1000

    def _delta_version_at(self, location: str, end_ts: int) -> int | None:
        """The Delta version recorded at `end_ts`, or else the newest one committed before it, read from the log tail.

        The backend records a commit's time from its writer.
        delta-rs records the commitInfo timestamp, and Spark the commit file's modification time that `DeltaTable.history()` reports.
        The modification time is tens to hundreds of milliseconds later than the commitInfo timestamp.
        Delta resolves timestampAsOf against the modification times, so a commitInfo time resolves to the previous version, or is rejected before the first commit.
        A version whose commitInfo timestamp or commit file time equals `end_ts` is returned, so either recorded time of a version resolves to that version.
        Statistics runs resolve the latest commit, so the answer is almost always in the newest commit file.
        The log directory is listed once and the commit files are read one at a time from the newest, at most `_DELTA_LOG_TAIL_MAX_VERSIONS` of them.
        A commit file written more than `_DELTA_CLOCK_SKEW_MS` after `end_ts` is stamped after it too and is not read, so a bound far back in the log reads only the commits around it.
        Reading every commit file with a Spark job, as `_get_delta_commits` does, grows with the age of the table.
        On a log whose commitInfo timestamps are not monotonic (writers with skewed clocks), a newer version can be stamped before an older one.
        The walk therefore goes on past the newest version stamped before `end_ts`, down to versions stamped `_DELTA_CLOCK_SKEW_MS` before it, looking for the one recorded at `end_ts`.
        Without one, that newest version is returned.
        For a bound that is not a recorded commit time, that version can include an older commit stamped after the bound, where the full scan stops at the first version past it; this needs commits from different clocks closer together than the clocks disagree, and is accepted.
        When `end_ts` predates every commit the earliest version is returned, as the full scan does.
        Returns None when the log cannot be read this way, and the caller falls back to the full scan.
        That includes Spark Connect sessions, a bound further back than the versions read, and a commit file without a commitInfo timestamp.
        """
        jvm = getattr(self._spark_session, "_jvm", None)
        jsc = getattr(self._spark_session, "_jsc", None)
        if jvm is None or jsc is None:
            return None
        try:
            log_path = jvm.org.apache.hadoop.fs.Path(
                location.rstrip("/") + "/_delta_log"
            )
            fs = log_path.getFileSystem(jsc.hadoopConfiguration())
            # the listing carries each commit file's modification time
            file_times = {
                int(match.group(1)): int(status.getModificationTime())
                for status in fs.listStatus(log_path)
                if (match := self._DELTA_COMMIT_FILE.match(status.getPath().getName()))
            }
            if not file_times:
                return None
            versions = sorted(
                (
                    version
                    for version, file_time in file_times.items()
                    if file_time <= end_ts + self._DELTA_CLOCK_SKEW_MS
                ),
                reverse=True,
            )
            before = None
            for version in versions[: self._DELTA_LOG_TAIL_MAX_VERSIONS]:
                commit_ts = self._delta_commit_timestamp(jvm, fs, log_path, version)
                if commit_ts is None:
                    return None
                if end_ts in (commit_ts, file_times[version]):
                    return version
                if before is None and commit_ts < end_ts:
                    before = version
                if commit_ts < end_ts - self._DELTA_CLOCK_SKEW_MS:
                    return before
            if before is not None:
                return before
            if len(versions) > self._DELTA_LOG_TAIL_MAX_VERSIONS:
                return None
            return min(file_times)
        except Exception as e:
            _logger.debug("Could not read the Delta log tail at %s: %s", location, e)
            return None

    def _delta_commit_timestamp(self, jvm, fs, log_path, version: int) -> int | None:
        """The commitInfo timestamp of one commit file, or None when it has none."""
        path = jvm.org.apache.hadoop.fs.Path(log_path, f"{version:020d}.json")
        reader = jvm.java.io.BufferedReader(
            jvm.java.io.InputStreamReader(fs.open(path), "UTF-8")
        )
        try:
            for _ in range(self._DELTA_COMMIT_INFO_MAX_LINES):
                line = reader.readLine()
                if line is None:
                    return None
                if '"commitInfo"' not in line:
                    continue
                timestamp = json.loads(line).get("commitInfo", {}).get("timestamp")
                return int(timestamp) if timestamp is not None else None
            return None
        finally:
            reader.close()

    def _delta_commit_file_time(self, jvm, fs, log_path, version: int) -> int:
        """The modification time of one commit file, the clock `DeltaTable.history()` reports."""
        path = jvm.org.apache.hadoop.fs.Path(log_path, f"{version:020d}.json")
        return int(fs.getFileStatus(path).getModificationTime())

    def _get_delta_commits(self, location: str):
        """Get all commits from the Delta log.

        Return a list of (version, timestamp_ms) tuples sorted by version
        ascending, or None if the log cannot be read or is empty.

        The timestamps are the log's in-commit ``commitInfo.timestamp`` values,
        the clock `_delta_version_at` resolves recorded commit times against.
        ``DeltaTable.history()`` is deliberately NOT used here: its timestamp
        column carries the commit-file modification time, which lags the
        in-commit timestamp (tens to hundreds of milliseconds on HopsFS), so
        resolving a recorded commit time against it can silently land on the
        previous version.
        History's modtime clock diverges for tables written by classic Spark
        (only delta-rs and the Spark Connect writer record the in-commit clock),
        so reading ``commitInfo.timestamp`` from the log directly is what keeps
        resolution correct for the pyspark-driver variants too.
        """
        try:
            if self._spark_session is not None:
                from pyspark.sql import functions as F  # noqa: PLC0415
                from pyspark.sql.types import (  # noqa: PLC0415
                    LongType,
                    StructField,
                    StructType,
                )

                # explicit schema: avoids inferring/parsing the large
                # add/remove action payloads and tolerates commitInfo rows
                # without a timestamp
                log_schema = StructType(
                    [
                        StructField(
                            "commitInfo",
                            StructType([StructField("timestamp", LongType())]),
                        )
                    ]
                )
                rows = (
                    self._spark_session.read.schema(log_schema)
                    .json(location.rstrip("/") + "/_delta_log/*.json")
                    .withColumn("_file", F.input_file_name())
                    .filter(F.col("commitInfo.timestamp").isNotNull())
                    .withColumn(
                        # anchor on the 20-digit commit basename so V2 checkpoint
                        # manifests (<v>.checkpoint.<uuid>.json) and log-compaction
                        # files (<x>.<y>.compacted.json) do not match and yield a
                        # bogus version
                        "version",
                        F.regexp_extract(F.col("_file"), r"(\d{20})\.json$", 1).cast(
                            "long"
                        ),
                    )
                    .filter(F.col("version").isNotNull())
                    .select("version", F.col("commitInfo.timestamp").alias("timestamp"))
                    .collect()
                )
                commits = [(int(row["version"]), int(row["timestamp"])) for row in rows]
            else:
                # delta-rs reads the commit timestamps from the log itself, so
                # its history() is already on the in-commit clock
                from deltalake import DeltaTable as DeltaRsTable

                history = DeltaRsTable(
                    location, storage_options=self._get_delta_rs_storage_options()
                ).history()
                commits = [
                    (
                        int(commit["version"]),
                        int(util._convert_event_time_to_timestamp(commit["timestamp"])),
                    )
                    for commit in history
                ]
            if not commits:
                return None
            commits.sort(key=lambda commit: commit[0])
            return commits
        except Exception as e:
            _logger.debug(f"Could not read Delta log at {location}: {e}")
            return None

    def _delta_scan_commit_at(
        self, location: str, ts: int
    ) -> tuple[int, int, bool] | None:
        """The (version, commitInfo timestamp, whether it is the latest version) of the highest version committed at or before `ts`, from the full scan, or None when the log cannot be read.

        commitInfo timestamps are not guaranteed monotonic in version (concurrent writers, commit retries), so the scan stops at the first commit past `ts` rather than letting a later out-of-order commit select too high a version.
        When `ts` predates every commit the earliest commit is returned, as `_delta_version_at` does, so its timestamp is after `ts`.
        If a window genuinely ended before the first commit this reads post-window data instead of returning empty, indistinguishable here from clock skew, like the Iceberg earliest-snapshot fallback.
        """
        commits = self._get_delta_commits(location)
        if not commits:
            return None
        found = commits[0]
        for commit in commits:
            if commit[1] > ts:
                break
            found = commit
        return (*found, found is commits[-1])

    def _delta_resolve_version(self, location: str, ts: int) -> int | None:
        """The Delta version `_delta_version_at` resolves for `ts`, from the full scan when the log tail cannot answer, or None when the log cannot be read."""
        version = self._delta_version_at(location, ts)
        if version is not None:
            return version
        commit = self._delta_scan_commit_at(location, ts)
        return commit[0] if commit is not None else None

    def _delta_starting_version(self, location: str, start_ts: int) -> int | None:
        """The first Delta version committed after `start_ts`, or None when the log cannot be read.

        The start of a change read is exclusive, as the backend counts the commits in a window (`committedOn > start`), so a version recorded at `start_ts` is left out.
        A version is placed before or after `start_ts` by its commitInfo timestamp, the time the backend records for a delta-rs commit.
        A start at or after the latest version's commitInfo timestamp returns the latest version, since Delta rejects a starting version past it.
        """
        commit = None
        version = self._delta_version_at(location, start_ts)
        if version is not None:
            # _delta_version_at only answers when the session has a JVM
            try:
                jvm = self._spark_session._jvm
                log_path = jvm.org.apache.hadoop.fs.Path(
                    location.rstrip("/") + "/_delta_log"
                )
                fs = log_path.getFileSystem(
                    self._spark_session._jsc.hadoopConfiguration()
                )
                timestamp = self._delta_commit_timestamp(jvm, fs, log_path, version)
                if timestamp is not None:
                    is_latest = not fs.exists(
                        jvm.org.apache.hadoop.fs.Path(
                            log_path, f"{version + 1:020d}.json"
                        )
                    )
                    commit = (version, timestamp, is_latest)
            except Exception as e:
                _logger.debug(
                    "Could not read Delta commit %s at %s: %s", version, location, e
                )
        if commit is None:
            commit = self._delta_scan_commit_at(location, start_ts)
        if commit is None:
            return None
        version, timestamp, is_latest = commit
        # Only the earliest version, for a start before every commit, is stamped after the start.
        # The backend rejects a start without a commit after it, so a start past the latest version's commitInfo timestamp means the clocks disagree, as for a start past the end.
        return version if timestamp > start_ts or is_latest else version + 1

    def _delta_rs_table(self):
        """The table opened with delta-rs, or None when no commit has created it."""
        from deltalake import DeltaTable as DeltaRsTable
        from deltalake.exceptions import TableNotFoundError

        try:
            return DeltaRsTable(
                self._get_delta_rs_location(),
                storage_options=self._get_delta_rs_storage_options() or None,
            )
        except TableNotFoundError:
            return None

    def _has_data(self) -> bool:
        """Whether the table's current version holds a data file; a table created empty holds none."""
        table = self._delta_rs_table()
        return table is not None and bool(table.file_uris())

    def _delete_record(self, delete_df):
        partition_transforms._require_writable(self._feature_group)
        storage_options = None
        if self._spark_session is not None:
            location = self._feature_group.prepare_spark_location()
            is_delta_table = _is_delta_table_at(self._spark_session, location)
            fg_source_table = (
                _delta_table_for_path(self._spark_session, location)
                if is_delta_table
                else None
            )
        else:
            self._require_spark_for_clustered("delete from")
            location = self._get_delta_rs_location()
            storage_options = self._get_delta_rs_storage_options()
            try:
                from deltalake import DeltaTable as DeltaRsTable
                from deltalake.exceptions import TableNotFoundError
            except ImportError as e:
                raise ImportError(
                    "Delta Lake (deltalake) is required for non-Spark operations. "
                    "Install 'hops-deltalake' to enable Delta RS features."
                ) from e
            try:
                fg_source_table = DeltaRsTable(
                    location, storage_options=storage_options
                )
                is_delta_table = True
            except TableNotFoundError:
                is_delta_table = False

        if not is_delta_table:
            raise FeatureStoreException(
                f"Feature group {self._feature_group.name} is not DELTA enabled "
            )

        source_alias = (
            f"{self._feature_group.name}_{self._feature_group.version}_source"
        )
        updates_alias = (
            f"{self._feature_group.name}_{self._feature_group.version}_updates"
        )
        merge_query_str = self._generate_merge_query(source_alias, updates_alias)

        if self._spark_session is not None:
            fg_source_table.alias(source_alias).merge(
                delete_df.alias(updates_alias), merge_query_str
            ).whenMatchedDelete().execute()
        else:
            fg_source_table.merge(
                source=delete_df,
                predicate=merge_query_str,
                source_alias=updates_alias,
                target_alias=source_alias,
            ).when_matched_delete().execute()
        fg_commit = self._get_last_commit_metadata(
            self._spark_session, location, storage_options=storage_options
        )
        return self._feature_group_api._commit(self._feature_group, fg_commit)

    # Delta collects data-skipping statistics for the first N columns
    # (delta.dataSkippingNumIndexedCols, default 32). Liquid clustering only
    # accepts columns that have statistics, so a clustering column past that
    # position would otherwise be rejected by Delta at write time.
    DELTA_DEFAULT_INDEXED_COLS = 32
    DELTA_NUM_INDEXED_COLS_PROPERTY = "delta.dataSkippingNumIndexedCols"

    def _cluster_columns(self) -> list[str]:
        """Return the feature group's liquid clustering columns, or []."""
        return list(getattr(self._feature_group, "clustered_by", None) or [])

    # -1 means "index all columns"; Delta treats it as unbounded statistics.
    DELTA_ALL_INDEXED_COLS = -1

    @staticmethod
    def _leaf_count(data_type) -> int:
        """Number of statistics leaves a Spark data type contributes.

        Delta's `dataSkippingNumIndexedCols` counts leaf columns, descending
        into structs (each nested field is counted) but treating arrays and
        maps as a single leaf. Duck-typed on `fields` so it works with the
        real Spark `StructType` without importing pyspark at module load.
        """
        fields = getattr(data_type, "fields", None)
        if fields is None:
            return 1
        return sum(DeltaEngine._leaf_count(f.dataType) for f in fields)

    def _required_indexed_cols(self, schema, cluster_columns: list[str]) -> int:
        """Return the flattened statistics ordinal that covers the clustering columns.

        Delta counts leaf columns when applying `dataSkippingNumIndexedCols`,
        so a scalar column after a wide struct sits well past its top-level
        position. Returns the highest 1-based flattened ordinal among the
        clustering columns (0 when none resolve), which is the minimum
        statistics width that indexes them all. Case-insensitive to match the
        sanitized feature names.
        """
        targets = {c.lower() for c in cluster_columns}
        required = 0
        running = 0
        for field in schema.fields:
            if field.name.lower() in targets:
                required = max(required, running + 1)
            running += self._leaf_count(field.dataType)
        return required

    def _parse_indexed_cols_option(self, write_options: dict) -> int | None:
        """Read an explicit `dataSkippingNumIndexedCols` from write options, if any."""
        raw = (write_options or {}).get(self.DELTA_NUM_INDEXED_COLS_PROPERTY)
        if raw is None:
            return None
        try:
            return int(raw)
        except (TypeError, ValueError):
            return None

    def _reconcile_indexed_cols(
        self, required: int, existing: int | None
    ) -> int | None:
        """Reconcile the required statistics width with the existing configuration.

        Returns the value to set, or None to leave the current configuration
        untouched. Only ever widens: an existing value already covering the
        clustering columns (or the unbounded -1) is kept, and a smaller value
        (including the implicit default) is raised to `required`.
        """
        if required <= 0:
            return None
        current = self.DELTA_DEFAULT_INDEXED_COLS if existing is None else existing
        if current == self.DELTA_ALL_INDEXED_COLS or required <= current:
            return None
        return required

    def _require_spark_for_clustered(self, operation: str) -> None:
        """Reject delta-rs operations on a liquid-clustered feature group.

        Liquid clustering uses the Clustering and DomainMetadata Delta writer
        table features, which delta-rs does not implement; treating them as
        optional would corrupt the table contract.
        """
        if self._cluster_columns():
            raise FeatureStoreException(
                f"Cannot {operation} a liquid-clustered Delta feature group "
                "without Spark: clustering uses the Clustering and "
                "DomainMetadata writer table features, which delta-rs does "
                "not support. Run from a Spark environment, or use "
                "stream=True so writes go through the Spark materialization "
                "job."
            )

    def _create_clustered_delta_table(self, dataset, location, write_options):
        """Create an empty Delta table at *location* with liquid clustering.

        The DataFrameWriter cannot set clustering, so the table is created
        through the DeltaTable builder and the data is then appended by the
        caller's normal write.
        The clustering postcondition is verified after the create:
        `createIfNotExists` is a no-op on a pre-existing table, which could
        otherwise leave `clustered_by` metadata pointing at an unclustered
        table.
        """
        from delta.tables import DeltaTable

        expected = self._cluster_columns()
        builder = (
            DeltaTable.createIfNotExists(self._spark_session)
            .location(location)
            .addColumns(dataset.schema)
            .clusterBy(*expected)
        )
        # Reconcile the statistics width against any user-provided override:
        # apply the user's delta.* options first, then enforce the widened
        # value only when the override (or the default) does not already cover
        # the clustering columns, so an adequate user value is preserved and an
        # inadequate one is raised rather than silently overwritten.
        write_options = write_options or {}
        user_indexed = self._parse_indexed_cols_option(write_options)
        required = self._required_indexed_cols(dataset.schema, expected)
        target = self._reconcile_indexed_cols(required, user_indexed)
        for key, value in write_options.items():
            if key.startswith(self.DELTA_DOT_PREFIX):
                builder = builder.property(key, str(value))
        if target is not None:
            builder = builder.property(
                self.DELTA_NUM_INDEXED_COLS_PROPERTY, str(target)
            )
        builder.execute()
        actual = list(
            self._spark_session.sql(f"DESCRIBE DETAIL delta.`{location}`")
            .select("clusteringColumns")
            .collect()[0][0]
            or []
        )
        if actual != expected:
            raise FeatureStoreException(
                f"The Delta table at {location} has clustering columns "
                f"{actual or None} instead of clustered_by={expected}: a "
                "table already existed there, and createIfNotExists does "
                "not alter an existing table. Align it with "
                "update_clustering() (then optimize(full=True)) or recreate "
                "the feature group."
            )

    def _write_delta_dataset(self, dataset, write_options, operation="upsert"):
        partition_transforms._require_writable(self._feature_group)
        location = self._feature_group.prepare_spark_location()
        if write_options is None:
            write_options = {}
        if write_options.get(self.REPLACE):
            # Spark would pass the key on as a writer option and upsert instead.
            raise FeatureStoreException(
                "write_options['replace'] is supported on the Python engine only, "
                "which writes Delta feature groups with delta-rs."
            )

        if not _is_delta_table_at(self._spark_session, location):
            cluster_columns = self._cluster_columns()
            if cluster_columns:
                self._create_clustered_delta_table(dataset, location, write_options)
            (
                dataset.write.format(DeltaEngine.DELTA_SPARK_FORMAT)
                .options(**write_options)
                .partitionBy(
                    self._feature_group.partition_key
                    if self._feature_group.partition_key and not cluster_columns
                    else []
                )
                .mode("append")
                .save(location)
            )
        elif operation in ("insert", self.OVERWRITE):
            _logger.debug(
                f"{operation} operation requested for {location}. Skipping merge."
            )
            (
                dataset.write.format(DeltaEngine.DELTA_SPARK_FORMAT)
                .options(**write_options)
                .mode("append" if operation == "insert" else self.OVERWRITE)
                .save(location)
            )
        else:
            fg_source_table = _delta_table_for_path(self._spark_session, location)

            source_alias = (
                f"{self._feature_group.name}_{self._feature_group.version}_source"
            )
            updates_alias = (
                f"{self._feature_group.name}_{self._feature_group.version}_updates"
            )
            merge_query_str = self._generate_merge_query(source_alias, updates_alias)

            fg_source_table.alias(source_alias).merge(
                dataset.alias(updates_alias), merge_query_str
            ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

        self._sync_glue_catalog(location)
        return self._get_last_commit_metadata(self._spark_session, location)

    def _sync_glue_catalog(self, location: str) -> None:
        """Register the Delta table in the AWS Glue Data Catalog for discoverability.

        Delta keeps its current state in the on-path transaction log, so the
        catalog entry is only a `name -> location` registration that lets
        external engines find the table; the log stays authoritative.
        The registration is created (and its schema kept current) directly
        through the AWS Glue API rather than Spark SQL DDL, because Delta's
        `DeltaCatalog` only works as the session catalog and registering through
        a named catalog raises a null-delegate `NullPointerException`.

        Does nothing when the feature group has no Glue connector or runs under
        Spark Connect (the schema sync requires JVM bridge access for the Glue
        client credentials).
        """
        from hsfs.core.glue_catalog import GlueCatalog

        glue = GlueCatalog._for_feature_group(self._feature_group)
        if glue is None or self._spark_context is None:
            return

        glue._register_delta_table(location)

    def _setup_delta_rs(self):
        _logger.debug("Setting up delta-rs environment")
        if not self._feature_group._is_hopsfs_storage():
            _logger.debug(
                "Non-HopsFS storage connector detected, skipping HopsFS-specific delta-rs setup"
            )
            return
        _client = client._get_instance()
        if _client._is_external():
            _logger.debug("Setting up delta-rs for external client")
            os.environ["PEMS_DIR"] = _client._get_certs_folder()
            _logger.debug(f"PEMS_DIR set to {os.environ['PEMS_DIR']}")
            try:
                datanode_ip = self._variable_api._get_loadbalancer_external_domain(
                    "datanode"
                )
                if not datanode_ip:
                    raise FeatureStoreException(
                        "Client could not get datanode service hostname from "
                        "loadbalancer_external_domain_datanode. "
                        "The variable is either not set or empty in Hopsworks cluster configuration. "
                        "The datanode and namenode load balancers may not be enabled on this cluster; "
                        "contact your system administrator."
                    )
                _logger.debug(
                    f"Setting HOPSFS_CLOUD_DATANODE_HOSTNAME_OVERRIDE to {datanode_ip}"
                )
                os.environ["HOPSFS_CLOUD_DATANODE_HOSTNAME_OVERRIDE"] = datanode_ip
            except FeatureStoreException as e:
                raise FeatureStoreException(
                    "Failed to write to delta table in external cluster. Make sure datanode load balancer has been setup on the cluster."
                ) from e

            user_name = self._project_api._get_user_info().get("username", None)

            if not user_name:
                raise FeatureStoreException(
                    "Failed to write to delta table in external cluster. Cannot get user name for project."
                )
            project_username = f"{_client.project_name}__{user_name}"
            _logger.debug(f"Setting LIBHDFS_DEFAULT_USER to {project_username}")
            os.environ["LIBHDFS_DEFAULT_USER"] = project_username

    def _get_delta_rs_location(self):
        if not self._feature_group._is_hopsfs_storage():
            location = self._feature_group.location
            _logger.debug(f"Non-HopsFS storage, using location as-is: {location}")
            return location

        _client = client._get_instance()
        location = self._feature_group.location.replace(
            "hopsfs:/", "hdfs:/"
        )  # deltars requires hdfs scheme

        if _client._is_external():
            parsed_url = urlparse(location)
            try:
                namenode = self._variable_api._get_loadbalancer_external_domain(
                    "namenode"
                )
                if not namenode:
                    raise FeatureStoreException(
                        "Client could not get namenode service hostname from "
                        "loadbalancer_external_domain_namenode. "
                        "The variable is either not set or empty in Hopsworks cluster configuration. "
                        "The datanode and namenode load balancers may not be enabled on this cluster; "
                        "contact your system administrator."
                    )
                deltars_loc = f"hdfs://{namenode}:{parsed_url.port}{parsed_url.path}"
                _logger.debug(
                    f"External client, using namenode url + delta-rs location: {deltars_loc}"
                )
                return deltars_loc
            except FeatureStoreException as e:
                raise FeatureStoreException(
                    "Failed to write to delta table. Make sure namenode load balancer has been setup on the cluster."
                ) from e
        else:
            _logger.debug(f"Internal client, using delta-rs location: {location}")
            return location

    def _get_delta_rs_storage_options(self) -> dict[str, str]:
        """Build delta-rs storage_options from the feature group's storage connector.

        Returns an empty dict for HopsFS (handled separately via env vars) and for
        feature groups without a connector.
        For S3, ADLS, and GCS connectors the relevant credential keys are returned.
        """
        from hsfs import storage_connector as sc

        connector = self._feature_group.storage_connector
        if connector is None or connector.type == sc.StorageConnector.HOPSFS:
            return {}
        if connector.type == sc.StorageConnector.S3:
            opts = {}
            if connector.access_key:
                opts["AWS_ACCESS_KEY_ID"] = connector.access_key
            if connector.secret_key:
                opts["AWS_SECRET_ACCESS_KEY"] = connector.secret_key
            if connector.session_token:
                opts["AWS_SESSION_TOKEN"] = connector.session_token
            if connector.region:
                opts["AWS_REGION"] = connector.region
            if connector.endpoint:
                parts = urlparse(connector.endpoint)
                if connector.path_style_access:
                    opts["AWS_ENDPOINT_URL"] = connector.endpoint
                    opts["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] = "false"
                else:
                    # object_store uses a virtual-hosted endpoint as given, so it has to name the bucket.
                    opts["AWS_ENDPOINT_URL"] = (
                        f"{parts.scheme}://{connector.bucket}.{parts.netloc}"
                    )
                    opts["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] = "true"
                if parts.scheme == "http":
                    opts["AWS_ALLOW_HTTP"] = "true"
            return opts
        if connector.type == sc.StorageConnector.ADLS:
            opts = {}
            if connector.account_name:
                opts["AZURE_STORAGE_ACCOUNT_NAME"] = connector.account_name
            if connector.application_id:
                opts["AZURE_CLIENT_ID"] = connector.application_id
            if connector.service_credential:
                opts["AZURE_CLIENT_SECRET"] = connector.service_credential
            if connector.directory_id:
                opts["AZURE_TENANT_ID"] = connector.directory_id
            return opts
        if connector.type == sc.StorageConnector.GCS:
            opts = {}
            if connector.key_path:
                # key_path is a HopsFS path; download it locally for external clients
                from hsfs import engine

                local_key_path = engine._get_instance()._add_file(connector.key_path)
                opts["GOOGLE_SERVICE_ACCOUNT_PATH"] = local_key_path
            return opts
        return {}

    @staticmethod
    def _get_partition_values(
        dataset, partition_key: list[str]
    ) -> dict[str, list[str]]:
        """Return {col: [unique_str_values]} for each partition column.

        Reads only the partition columns from the in-memory Arrow table — no
        Parquet I/O.  Used by both _can_use_append (to query file_uris) and the
        merge path (to build DataFusion partition-pruning IN filters).
        """
        import pyarrow.compute as pc

        return {
            col: [str(v) for v in pc.unique(dataset.column(col)).to_pylist()]
            for col in partition_key
        }

    def _can_use_append(self, fg_source_table, dataset) -> bool:
        """Return True if a plain append is safe (no partition overlap with existing data).

        When the feature group has a partition key and none of the incoming
        partition values are present in the existing Delta table, a merge is
        unnecessary: every row is a new insert so appending produces the same
        result with far less memory (no existing-partition scan for the join).

        Falls back to False (i.e. use merge) on any error so correctness is
        never compromised.
        """
        partition_key = self._feature_group.partition_key
        if not partition_key:
            return False
        try:
            partition_values = self._get_partition_values(dataset, partition_key)
            filters = [(col, "in", vals) for col, vals in partition_values.items()]
            matching_files = fg_source_table.file_uris(partition_filters=filters)
            no_overlap = len(matching_files) == 0
            _logger.debug(
                f"Partition overlap check: incoming partitions={partition_values}, "
                f"existing matching files={len(matching_files)}, use_append={no_overlap}"
            )
            return no_overlap
        except Exception as e:
            _logger.debug(f"Partition overlap check failed, falling back to merge: {e}")
            return False

    @staticmethod
    def _commit_properties(write_options):
        """The Delta application transactions a writer records with its commit.

        `write_options["commit_properties"]` names either one `app_id` and `version` or a list of them under `transactions`; a reader checks `DeltaTable.transaction_version(app_id)` to see whether a retried write already landed.
        """
        properties = (write_options or {}).get("commit_properties")
        if not properties:
            return None
        from deltalake import CommitProperties, Transaction

        transactions = properties.get("transactions", [properties])
        return CommitProperties(
            app_transactions=[
                Transaction(
                    app_id=str(transaction["app_id"]),
                    version=int(transaction["version"]),
                )
                for transaction in transactions
            ]
        )

    def _replace_predicate(self, replace: Any) -> str | None:
        """The delta-rs overwrite predicate of a replace write, `None` to replace every row.

        `write_options["replace"]` is `True` to replace every row of the table, or a date or datetime to replace the rows whose event time is at or after it, a naive datetime being UTC.
        Either way the write is one Delta commit that keeps the feature group, its id and its history; a row in the data whose event time is before the bound fails the write.
        The predicate is built from the typed bound, as `_as_ingest_date` does for OPTIMIZE: a string is refused rather than put into it.
        A replace on an online-enabled feature group is refused, since it would leave the removed rows online.
        """
        if self._feature_group.online_enabled:
            raise FeatureStoreException(
                "write_options['replace'] rewrites the offline table only; feature group "
                f"{self._feature_group.name} v{self._feature_group.version} is online "
                "enabled, so the rows it removes would stay online."
            )
        if replace is True:
            return None
        if not isinstance(replace, datetime.date):
            raise FeatureStoreException(
                "write_options['replace'] must be True or a date or datetime, "
                f"got {replace!r}."
            )
        event_time = self._feature_group.event_time
        if not event_time:
            raise FeatureStoreException(
                f"Feature group {self._feature_group.name} v{self._feature_group.version} "
                "has no event time to replace from; replace every row with "
                "write_options['replace'] = True."
            )
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", event_time):
            raise FeatureStoreException(
                f"Event time column {event_time!r} cannot be used in a replace predicate."
            )
        if not isinstance(replace, datetime.datetime):
            replace = datetime.datetime.combine(replace, datetime.time())
        elif replace.tzinfo is not None:
            replace = replace.astimezone(datetime.timezone.utc)
        # delta-rs casts the literal to the column's type: date, timestamp or timestamp_ntz.
        return f"\"{event_time}\" >= '{replace.strftime('%Y-%m-%dT%H:%M:%S.%f')}'"

    def _write_delta_rs_dataset(
        self,
        dataset: pa.Table | pl.DataFrame | pd.DataFrame,
        write_options: dict[str, Any] | None = None,
        operation: str = "upsert",
    ):
        """Write a dataset to a Delta table using delta-rs.

        Parameters:
            dataset: Dataset to write to the Delta table.
        """
        try:
            from deltalake import DeltaTable as DeltaRsTable
            from deltalake import write_deltalake as deltars_write
            from deltalake.exceptions import TableNotFoundError
        except ImportError as e:
            raise ImportError(
                "Delta Lake (deltalake) and its dependencies are required for non-Spark operations. "
                "Install 'hops-deltalake' to enable Delta RS features."
            ) from e

        partition_transforms._require_writable(self._feature_group)
        self._require_spark_for_clustered("write to")
        location = self._get_delta_rs_location()
        storage_options = self._get_delta_rs_storage_options()

        if HAS_POLARS:
            import polars as pl

            if isinstance(dataset, pl.DataFrame):
                _logger.debug("Converting DataFrame to Arrow Table for Delta write")
                dataset = dataset.to_arrow()

        dataset = self._prepare_df_for_delta(dataset)

        append_requested = operation == "insert" or (
            isinstance(write_options, dict)
            and str(write_options.get("mode", "")).lower() == self.APPEND
        )
        commit_properties = self._commit_properties(write_options)
        # An overwrite of the feature group: its caller changes the online table too.
        overwrite = operation == self.OVERWRITE
        replace = overwrite or (write_options or {}).get(self.REPLACE)
        replace_predicate = (
            self._replace_predicate(replace) if replace and not overwrite else None
        )

        try:
            fg_source_table = DeltaRsTable(location, storage_options=storage_options)
            is_delta_table = True
            _logger.debug(
                f"Delta table found at {location}. Proceeding with merge operation."
            )
            dataset = self._match_table_timestamp_zones(dataset, fg_source_table)
        except TableNotFoundError:
            _logger.debug(
                f"Delta table not found at {location}. A new Delta table will be created."
            )
            is_delta_table = False

        if not is_delta_table:
            configuration = {
                self.DELTA_ENABLE_CHANGE_DATA_FEED: (write_options or {}).get(
                    self.DELTA_ENABLE_CHANGE_DATA_FEED, "true"
                )
            }
            deltars_write(
                location,
                dataset,
                partition_by=self._feature_group.partition_key,
                configuration=configuration,
                storage_options=storage_options or None,
                commit_properties=commit_properties,
            )
        else:
            if (
                isinstance(write_options, dict)
                and self.DELTA_ENABLE_CHANGE_DATA_FEED in write_options
            ):
                fg_source_table.alter.set_table_properties(
                    {
                        self.DELTA_ENABLE_CHANGE_DATA_FEED: write_options.get(
                            self.DELTA_ENABLE_CHANGE_DATA_FEED
                        )
                    }
                )
            if replace:
                # Not a delete and an append: between those two commits a reader would see the rows gone.
                deltars_write(
                    location,
                    dataset,
                    mode="overwrite",
                    predicate=replace_predicate,
                    storage_options=storage_options or None,
                    commit_properties=commit_properties,
                )
                return self._get_last_commit_metadata(
                    self._spark_session, location, storage_options=storage_options
                )
            if append_requested:
                deltars_write(
                    location,
                    dataset,
                    mode=self.APPEND,
                    storage_options=storage_options or None,
                    commit_properties=commit_properties,
                )
                _logger.debug(
                    f"Explicit append mode requested for {location}. Skipping merge operation."
                )
                return self._get_last_commit_metadata(
                    self._spark_session, location, storage_options=storage_options
                )
            # Optimisation: if the feature group is partitioned and none of the
            # incoming partition values already exist in the table, a plain append
            # is equivalent to a merge (no rows to update) but avoids loading all
            # existing partition data into memory for the join.
            use_append = self._can_use_append(fg_source_table, dataset)
            if use_append:
                deltars_write(
                    location,
                    dataset,
                    mode="append",
                    partition_by=self._feature_group.partition_key,
                    storage_options=storage_options or None,
                )
            else:
                source_alias = (
                    f"{self._feature_group.name}_{self._feature_group.version}_source"
                )
                updates_alias = (
                    f"{self._feature_group.name}_{self._feature_group.version}_updates"
                )
                # Extract partition values from the in-memory dataset so
                # _generate_merge_query can emit literal IN filters that let DataFusion
                # prune Parquet files to only the overlapping partitions.  Zero I/O —
                # the values come directly from the Arrow table already in memory.
                partition_values = (
                    self._get_partition_values(
                        dataset, self._feature_group.partition_key
                    )
                    if self._feature_group.partition_key
                    else None
                )
                merge_query_str = self._generate_merge_query(
                    source_alias, updates_alias, partition_values
                )
                (
                    fg_source_table.merge(
                        source=dataset,
                        predicate=merge_query_str,
                        source_alias=updates_alias,
                        target_alias=source_alias,
                    )
                    .when_matched_update_all()
                    .when_not_matched_insert_all()
                    .execute()
                )
        _logger.debug(
            f"Executed delta-rs write. Retrieving commit metadata for Delta table at {location}"
        )
        return self._get_last_commit_metadata(
            self._spark_session, location, storage_options=storage_options
        )

    def _replace_target(self):
        """The Delta table that a replace writes to, `None` before the first write, and its Arrow schema.

        The fields are nullable, as a staged batch may lack a feature.
        A feature group that delta-rs may not write to is refused, as in `_write_delta_rs_dataset`.
        """
        partition_transforms._require_writable(self._feature_group)
        self._require_spark_for_clustered("write to")
        import pyarrow as pa
        from deltalake import DeltaTable as DeltaRsTable
        from deltalake.exceptions import TableNotFoundError

        try:
            table = DeltaRsTable(
                self._get_delta_rs_location(),
                storage_options=self._get_delta_rs_storage_options() or None,
            )
        except TableNotFoundError:
            return None, pa.schema(
                [
                    pa.field(
                        feature.name,
                        _convert_offline_type_to_pyarrow_type(feature.type),
                    )
                    for feature in self._feature_group.columns
                ]
            )
        return table, pa.schema(
            [
                field.with_nullable(True)
                for field in pa.schema(table.schema().to_arrow())
            ]
        )

    def _stage_batch(self, dataset, folder: str) -> None:
        """Write one batch of a staged replace to `folder`, for `_publish_replace`, and leave the table alone.

        The batch gets the table's own Arrow types here, where a value that does not fit still names its batch.
        The file has its final name only once it is whole, and no two writers share a name.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq

        if HAS_POLARS:
            import polars as pl

            if isinstance(dataset, pl.DataFrame):
                dataset = dataset.to_arrow()
        dataset = self._prepare_df_for_delta(dataset)
        _, schema = self._replace_target()
        unknown = [n for n in dataset.column_names if n not in schema.names]
        if unknown:
            raise FeatureStoreException(
                f"Columns {', '.join(unknown)} are not in the table of {self._label()}."
            )
        dataset = pa.Table.from_arrays(
            [
                dataset.column(field.name).cast(field.type)
                if field.name in dataset.column_names
                else pa.nulls(dataset.num_rows, field.type)
                for field in schema
            ],
            schema=schema,
        )
        name = uuid.uuid4().hex
        part = os.path.join(folder, f".{name}")
        pq.write_table(
            dataset,
            part,
            compression="zstd",
            row_group_size=self._rows_within(
                self.STAGE_ROW_GROUP, dataset.num_rows, dataset.nbytes
            ),
        )
        os.replace(part, os.path.join(folder, f"{name}.parquet"))

    @staticmethod
    def _rows_within(bound: tuple[int, int], rows: int, size: int) -> int:
        """How many rows stay within `bound`, a number of rows and of bytes, where `rows` rows take `size` bytes."""
        most, most_bytes = bound
        return max(1, min(most, most_bytes * rows // max(size, 1)))

    def _label(self) -> str:
        return (
            f"feature group {self._feature_group.name} v{self._feature_group.version}"
        )

    def _publish_replace(
        self,
        folder: str,
        rows: int,
        commit_properties: dict[str, Any],
        merge: bool = False,
        allow_empty: bool = False,
        allow_empty_columns: bool = False,
    ) -> feature_group_commit.FeatureGroupCommit:
        """Replace every row of the table with the batches staged in `folder`, in one commit.

        A reader sees the old rows until that commit and the new rows from it on.
        `rows` is what the caller staged; a folder that holds another number is refused before the table is touched.
        So is a load without any row while the table holds some, unless `allow_empty`.
        So is a load with rows but without one value in a column that holds values now, unless `allow_empty_columns`.
        A call that is made again with the same `commit_properties` commits no second time: it finds the first commit by its transaction, counts it and registers it.
        With `merge` a key that was staged more than once, in one batch or in several, keeps its last row.
        """
        import pyarrow.parquet as pq
        from deltalake import DeltaTable as DeltaRsTable
        from deltalake import WriterProperties
        from deltalake import write_deltalake as deltars_write

        files = self._staged_files(folder)
        footers = [pq.read_metadata(file) for file in files]
        staged = sum(footer.num_rows for footer in footers)
        groups = [
            footer.row_group(group)
            for footer in footers
            for group in range(footer.num_row_groups)
        ]
        if staged != rows:
            raise FeatureStoreException(
                f"The load staged {rows} rows and {staged} are there. "
                f"The rows of {self._label()} were not changed. Run the load again."
            )
        location = self._get_delta_rs_location()
        options = self._get_delta_rs_storage_options() or None
        table, schema = self._replace_target()
        kept = (
            self._last_of_each_key(files, schema, self._upsert_keys())
            if merge and files
            else None
        )
        if kept is not None:
            rows = kept.true_count
        own = self._version_of(table, commit_properties)
        if own is None:
            if table is not None and staged:
                self._check_lost_values(table, files, allow_empty_columns)
            elif (
                table is not None
                and not allow_empty
                and table.to_pyarrow_dataset().count_rows()
            ):
                raise FeatureStoreException(
                    f"The load has no rows, and {self._label()} holds some. "
                    "Its rows were not changed. If that is right, allow an empty source on this load."
                )
            if table is None:
                layout = {
                    "partition_by": self._feature_group.partition_key or None,
                    "configuration": {self.DELTA_ENABLE_CHANGE_DATA_FEED: "true"},
                }
            else:
                layout = {"mode": "overwrite"}
            deltars_write(
                location,
                self._staged_rows(files, schema, kept)
                if files
                else schema.empty_table(),
                storage_options=options,
                commit_properties=self._commit_properties(
                    {"commit_properties": commit_properties}
                ),
                writer_properties=WriterProperties(
                    compression="SNAPPY",
                    # By the widest rows of the load, as they may all come together.
                    max_row_group_size=min(
                        (
                            self._rows_within(
                                self.PUBLISH_ROW_GROUP,
                                group.num_rows,
                                group.total_byte_size
                                - group.num_columns * self.COLUMN_HEADERS_BYTES,
                            )
                            for group in groups
                        ),
                        default=self.PUBLISH_ROW_GROUP[0],
                    ),
                ),
                **layout,
            )
            table = DeltaRsTable(location, storage_options=options)
            own = self._version_of(table, commit_properties)
        published = self._row_count(
            DeltaRsTable(location, version=own, storage_options=options)
        )
        if published != rows:
            message = f"The replace wrote {published} of {rows} rows to {self._label()}, as version {own} of its table."
            table.update_incremental()
            if own and table.version() == own:
                table.restore(own - 1)
                raise FeatureStoreException(f"{message} The earlier rows are back.")
            raise FeatureStoreException(
                f"{message} Version {own - 1 if own else 'none'} holds the earlier rows."
            )
        return self._feature_group_api._commit(
            self._feature_group,
            self._get_last_commit_metadata(
                None, location, storage_options=options, version=own
            ),
        )

    @staticmethod
    def _row_count(table) -> int:
        return sum(
            table.get_add_actions(flatten=True).column("num_records").to_pylist()
        )

    def _version_of(self, table, commit_properties: dict[str, Any]) -> int | None:
        """The version that a commit with these properties made, `None` when there is none."""
        from deltalake import DeltaTable as DeltaRsTable

        app_id = str(commit_properties["app_id"])
        wanted = int(commit_properties["version"])
        if table is None or table.transaction_version(app_id) != wanted:
            return None
        version = table.version()
        while version:
            before = DeltaRsTable(
                self._get_delta_rs_location(),
                version=version - 1,
                storage_options=self._get_delta_rs_storage_options() or None,
            )
            if before.transaction_version(app_id) != wanted:
                break
            version -= 1
        return version

    def _check_lost_values(self, table, files: list[str], allowed: bool) -> None:
        """Refuse a replace that would leave a column without the values it holds now, or name the column when that is `allowed`.

        The footers clear almost every column. The rows are read for the others alone, since a list column of empty lists has no value in its footer either.
        """
        import pyarrow.dataset as ds
        import pyarrow.parquet as pq

        filled = set()
        for file in files:
            metadata = pq.read_metadata(file)
            for group in range(metadata.num_row_groups):
                for index in range(metadata.num_columns):
                    chunk = metadata.row_group(group).column(index)
                    statistics = chunk.statistics
                    if (
                        statistics is None
                        or not statistics.has_null_count
                        or statistics.null_count < chunk.num_values
                    ):
                        filled.add(chunk.path_in_schema.split(".")[0])
        current = table.to_pyarrow_dataset()
        staged = ds.dataset(files, schema=current.schema, format="parquet")
        lost = [
            name
            for name in current.schema.names
            if name not in filled
            and current.count_rows(filter=ds.field(name).is_valid())
            and not staged.count_rows(filter=ds.field(name).is_valid())
        ]
        if not lost:
            return
        message = f"No row of the load has a value in {', '.join(lost)}, and {self._label()} holds values there."
        if not allowed:
            raise FeatureStoreException(
                f"{message} Its rows were not changed. If that is right, allow empty columns on this load."
            )
        _logger.warning(f"{message} The load allows that, so they go.")

    @staticmethod
    def _staged_files(folder: str) -> list[str]:
        """The staged batches in the order they were written."""
        return sorted(
            (e.path for e in os.scandir(folder) if e.name.endswith(".parquet")),
            key=lambda path: os.stat(path).st_mtime_ns,
        )

    def _upsert_keys(self) -> list[str]:
        """The columns by which an upsert finds a row, as `_generate_merge_query` names them."""
        group = self._feature_group
        event_time = [group.event_time] if group.event_time else []
        return list(
            dict.fromkeys(
                [*group.primary_key, *event_time, *(group.partition_key or [])]
            )
        )

    def _last_of_each_key(
        self,
        files: list[str],
        schema,
        keys: list[str],
        newest_by: str | None = None,
        null_keys: bool = True,
    ) -> pa.BooleanArray:
        """Which of the staged rows, in the order they were staged, is the last of its key.

        With `newest_by` it is the row with the highest value in that column, the last one of those that share it. A null there is the lowest.
        A null is a key like any other value here, so no key stands twice. Without `null_keys` no row with one is kept.
        """
        import numpy as np
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        names = list(dict.fromkeys([*keys, *([newest_by] if newest_by else [])]))
        columns = pa.schema([schema.field(name) for name in names])
        staged = pa.concat_tables(
            pq.ParquetFile(file, pre_buffer=False)
            .read(columns=names, use_threads=False)
            .select(names)
            .cast(columns)
            for file in files
        )
        # The staged rows from the oldest to the newest.
        rows = staged.num_rows
        by_age = np.arange(rows)
        if newest_by:
            # The sort is stable and puts nulls last, so it reads the rows backwards and its answer is turned around.
            backwards = staged[newest_by].combine_chunks().take(pa.array(by_age[::-1]))
            newest_first = pc.array_sort_indices(backwards, order="descending")
            by_age = rows - 1 - newest_first.to_numpy()[::-1].astype(np.int64)
        age = np.empty(rows, dtype=np.int64)
        age[by_age] = np.arange(rows)
        name = "__staged_age"
        last = (
            staged.select(keys)
            .append_column(name, pa.array(age))
            .group_by(keys, use_threads=False)
            .aggregate([(name, "max")])
        )
        if not null_keys:
            last = last.drop_null()
        kept = np.zeros(rows, dtype=bool)
        kept[by_age[last[f"{name}_max"].to_numpy()]] = True
        return pa.array(kept)

    def _staged_rows(self, files: list[str], schema, kept=None) -> pa.RecordBatchReader:
        """The staged rows in the order they were staged, only the `kept` ones where given.

        One file after the other in this thread: a dataset scanner reads ahead, which took 1.2 GB for 100 text columns where the job may have 2 GB in all.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq

        def staged_batches():
            for file in files:
                with pq.ParquetFile(file, pre_buffer=False) as staged:
                    for group in range(staged.num_row_groups):
                        table = staged.read_row_group(group, use_threads=False)
                        yield from table.to_batches(
                            max_chunksize=self._rows_within(
                                self.PUBLISH_BATCH, table.num_rows, table.nbytes
                            )
                        )

        def batches():
            start = 0
            for batch in staged_batches():
                rows = batch.num_rows
                if kept is not None:
                    batch = batch.filter(kept.slice(start, rows))
                start += rows
                # A batch that was staged before a column was added gets nulls for it.
                yield pa.RecordBatch.from_arrays(
                    [
                        batch.column(field.name).cast(field.type)
                        if field.name in batch.schema.names
                        else pa.nulls(batch.num_rows, field.type)
                        for field in schema
                    ],
                    schema=schema,
                )

        return pa.RecordBatchReader.from_batches(schema, batches())

    def _keys_before_replace(
        self, commit_properties: dict[str, Any] | None = None
    ) -> pa.Table:
        """The primary keys that the table held before the replace with these `commit_properties`, made or still to come, or that it holds now."""
        import pyarrow as pa
        from deltalake import QueryBuilder

        table, schema = self._replace_target()
        keys = self._feature_group.primary_key
        key_schema = pa.schema([schema.field(key) for key in keys])
        own = self._version_of(table, commit_properties) if commit_properties else None
        if table is None or own == 0:
            return key_schema.empty_table()
        if own is not None:
            table.load_as_version(own - 1)
        columns = ", ".join(f'"{key}"' for key in keys)
        # Not DeltaTable.to_pyarrow_table: a process that called it can abort when it exits, and its job then fails.
        rows = (
            QueryBuilder()
            .register("before", table)
            .execute(f"SELECT {columns} FROM before")
            .read_all()
        )
        return pa.table(rows).cast(key_schema)

    @staticmethod
    def _match_table_timestamp_zones(dataset, delta_table):
        """Give the dataset's timestamps the time zone of the table's, at any depth.

        `_prepare_df_for_delta` leaves every timestamp in UTC without a time zone.
        A table whose timestamps carry a time zone, as Spark and Hopsworks create them, does not declare the `timestampNtz` table feature, and delta-rs then refuses an append or an overwrite of zone-less timestamps.
        That holds for a timestamp inside a struct, a list or a map as well as for a top-level one.
        A merge casts its source to the table schema itself, so it never hit this.
        The values are already UTC, so only the type changes.
        """
        try:
            import pyarrow as pa
        except ImportError:
            return dataset
        if not isinstance(dataset, pa.Table) or not any(
            DeltaEngine._has_zone_less_timestamp(pa, field.type)
            for field in dataset.schema
        ):
            return dataset

        delta_schema = delta_table.schema()
        table_schema = pa.schema(
            delta_schema.to_arrow()
            if hasattr(delta_schema, "to_arrow")
            else delta_schema.to_pyarrow()
        )
        columns = []
        changed = False
        for field, column in zip(dataset.schema, dataset.columns, strict=True):
            index = table_schema.get_field_index(field.name)
            if index >= 0:
                zoned = DeltaEngine._zoned_like(
                    pa, field.type, table_schema.field(index).type
                )
                if zoned != field.type:
                    column = column.cast(zoned)
                    changed = True
            columns.append(column)
        if not changed:
            return dataset
        return pa.Table.from_arrays(columns, names=dataset.column_names)

    @staticmethod
    def _has_zone_less_timestamp(pa, data_type) -> bool:
        """Whether a zone-less timestamp sits anywhere in the type, nested ones included."""
        if pa.types.is_timestamp(data_type):
            return data_type.tz is None
        if pa.types.is_struct(data_type):
            return any(
                DeltaEngine._has_zone_less_timestamp(pa, data_type.field(i).type)
                for i in range(data_type.num_fields)
            )
        if pa.types.is_map(data_type):
            return DeltaEngine._has_zone_less_timestamp(
                pa, data_type.key_type
            ) or DeltaEngine._has_zone_less_timestamp(pa, data_type.item_type)
        if pa.types.is_list(data_type) or pa.types.is_large_list(data_type):
            return DeltaEngine._has_zone_less_timestamp(pa, data_type.value_type)
        return False

    @staticmethod
    def _zoned_like(pa, data_type, table_type):
        """The data type with each zone-less timestamp given the zone of the table's timestamp at the same place.

        Struct fields are matched by name; a field the table does not have keeps its type.
        """
        if pa.types.is_timestamp(data_type):
            if (
                data_type.tz is None
                and pa.types.is_timestamp(table_type)
                and table_type.tz is not None
            ):
                return pa.timestamp(data_type.unit, tz=table_type.tz)
            return data_type
        if pa.types.is_struct(data_type) and pa.types.is_struct(table_type):
            fields = []
            for i in range(data_type.num_fields):
                field = data_type.field(i)
                index = table_type.get_field_index(field.name)
                if index >= 0:
                    field = field.with_type(
                        DeltaEngine._zoned_like(
                            pa, field.type, table_type.field(index).type
                        )
                    )
                fields.append(field)
            return pa.struct(fields)
        if pa.types.is_map(data_type) and pa.types.is_map(table_type):
            return pa.map_(
                data_type.key_field.with_type(
                    DeltaEngine._zoned_like(pa, data_type.key_type, table_type.key_type)
                ),
                data_type.item_field.with_type(
                    DeltaEngine._zoned_like(
                        pa, data_type.item_type, table_type.item_type
                    )
                ),
                keys_sorted=data_type.keys_sorted,
            )
        if (pa.types.is_list(data_type) or pa.types.is_large_list(data_type)) and (
            pa.types.is_list(table_type) or pa.types.is_large_list(table_type)
        ):
            value_field = data_type.value_field.with_type(
                DeltaEngine._zoned_like(pa, data_type.value_type, table_type.value_type)
            )
            if pa.types.is_large_list(data_type):
                return pa.large_list(value_field)
            return pa.list_(value_field)
        return data_type

    @staticmethod
    def _prepare_df_for_delta(df, timestamp_precision="us"):
        """Normalize a pandas DataFrame or PyArrow Table for Delta Lake writes.

        Casts timestamp precision, `float16` to `float32`, and `date64` to `date32`
        — types Delta Lake either rejects outright or stores in a way that breaks
        the kernel statistics parser.
        """
        try:
            import pandas as pd
            import pyarrow as pa
        except ImportError as e:
            raise ImportError(
                "pandas and pyarrow are required to prepare data for Delta operations."
            ) from e

        if isinstance(df, pd.DataFrame):
            # `df` is already a shallow copy from convert_to_default_dataframe, so we do not
            # need a full deep copy here.  Column assignments on a shallow copy update only the
            # copy's column reference and never mutate the caller's original DataFrame.
            for col in df.select_dtypes(include=["datetime64"]).columns:
                # For timezone-aware timestamps, convert to UTC and remove timezone info
                if hasattr(df[col].dtype, "tz") and df[col].dtype.tz is not None:
                    df[col] = df[col].dt.tz_convert("UTC").dt.tz_localize(None)

            _logger.debug("Converting DataFrame to basic PyArrow Table")
            table = pa.Table.from_pandas(df, preserve_index=False)
        elif isinstance(df, pa.Table):
            table = df
        else:
            return df

        # Cast timestamp columns to the specified precision and float16 to float32
        _logger.debug("Casting timestamp and float16 columns if needed")
        new_cols = []
        for i, field in enumerate(table.schema):
            col = table.column(i)
            if pa.types.is_timestamp(field.type):
                _precision_order = {"s": 0, "ms": 1, "us": 2, "ns": 3}
                if _precision_order.get(timestamp_precision, -1) < _precision_order.get(
                    field.type.unit, -1
                ):
                    warnings.warn(
                        f"Casting timestamp column '{field.name}' from '{field.type.unit}'"
                        f" to '{timestamp_precision}' will lose precision.",
                        UserWarning,
                        stacklevel=1,
                    )
                # Cast to specified precision (safe=False to allow for loss of precision)
                new_cols.append(col.cast(pa.timestamp(timestamp_precision), safe=False))
            elif pa.types.is_float16(field.type):  # delta lake do not support float16
                # Convert float16 to float32
                warnings.warn(
                    f"Casting float16 column '{field.name}' to float32 for Delta Lake compatibility.",
                    UserWarning,
                    stacklevel=1,
                )
                new_cols.append(col.cast(pa.float32()))
            elif pa.types.is_date(field.type) and field.type != pa.date32():
                # Delta Lake statistics use Date32 (days since epoch); date64
                # (milliseconds since epoch) causes a parse error in the kernel.
                new_cols.append(col.cast(pa.date32()))
            else:
                new_cols.append(col)

        # Create new table with modified columns
        _logger.debug("Creating new PyArrow Table with modified columns")
        return pa.Table.from_arrays(new_cols, names=table.column_names)

    def _save_empty_delta_table_pyspark(self, write_options=None):
        """Create an empty Delta table with the schema from the feature group features.

        This method builds a DDL schema string from the feature group's features
        and creates an empty DataFrame with that schema, then writes it to the
        feature group location using Delta format.

        Parameters:
            write_options:
                Optional dictionary of write options for Delta.
                - key `delta.enableChangeDataFeed` set to a *string* value of true or false to enable or disable cdf operations on the feature group delta table.
                  Set to true by default on FG created after 4.6.
        """
        # Build DDL schema string from features
        ddl_fields = []
        for _feature in self._feature_group.columns:
            if _feature.type:
                ddl_fields.append(f"{_feature.name} {_feature.type}")
            else:
                raise FeatureStoreException(
                    f"Feature '{_feature.name}' does not have a type defined. "
                    "Cannot create Delta table schema."
                )

        ddl_schema = ", ".join(ddl_fields)

        # Create empty DataFrame using the DDL string
        empty_df = self._spark_session.createDataFrame([], ddl_schema)

        self._write_delta_dataset(empty_df, write_options or {})

    def _save_empty_delta_table_python(self, write_options=None):
        """Create an empty Delta table with the schema from the feature group features using delta-rs.

        This method converts feature types directly to PyArrow types without requiring Spark,
        creates an empty PyArrow table with that schema, and writes it to the feature group
        location using delta-rs write_deltalake.

        Supports simple types, array types, and struct types.

        Parameters:
            write_options:
                Optional dictionary of write options for Delta.
                - key `delta.enableChangeDataFeed` set to a *string* value of true or false to enable or disable cdf operations on the feature group delta table.
                  Set to true by default on FG created after 4.6.
        """
        try:
            import pyarrow as pa
        except ImportError as e:
            raise ImportError(
                "PyArrow is required to create empty Delta tables."
            ) from e

        # Build PyArrow schema directly from features
        pyarrow_fields = []
        for _feature in self._feature_group.columns:
            if not _feature.type:
                raise FeatureStoreException(
                    f"Feature '{_feature.name}' does not have a type defined. "
                    "Cannot create Delta table schema."
                )
            try:
                pyarrow_type = _convert_offline_type_to_pyarrow_type(_feature.type)
                pyarrow_fields.append(
                    pa.field(_feature.name, pyarrow_type, nullable=True)
                )
            except Exception as e:
                raise FeatureStoreException(
                    f"Failed to convert type '{_feature.type}' for feature '{_feature.name}': {str(e)}"
                ) from e

        pyarrow_schema = pa.schema(pyarrow_fields)
        _logger.debug(
            f"Created PyArrow schema with {len(pyarrow_fields)} fields for feature group {self._feature_group.name} v{self._feature_group.version}"
        )

        # Create empty PyArrow table from schema
        empty_arrow_table = pyarrow_schema.empty_table()

        self._write_delta_rs_dataset(empty_arrow_table, write_options=write_options)

    def _save_empty_table(self, write_options=None):
        if self._spark_session is not None:
            self._save_empty_delta_table_pyspark(write_options=write_options)
        else:
            self._save_empty_delta_table_python(write_options=write_options)

    def _optimize(self, full=False, strategy=None, columns=None, where=None):
        """Rewrite the table's data files to apply the clustering layout.

        With Spark this runs `OPTIMIZE`, which incrementally clusters a
        liquid-clustered table (and bin-packs an unclustered one); `full`
        runs `OPTIMIZE FULL`, reclustering all existing data after the
        clustering columns changed, `where` restricts the rewrite, and
        `strategy="zorder"` with `columns` runs the legacy
        `OPTIMIZE ... ZORDER BY` on unclustered tables. Without Spark, a
        clustered feature group is rejected (delta-rs does not support the
        clustering writer features) and an unclustered one is compacted.
        """
        if strategy == "sort":
            raise FeatureStoreException(
                "optimize(strategy='sort') is an Iceberg rewrite; Delta "
                "orders data through liquid clustering (clustered_by)."
            )
        if strategy not in (None, "zorder"):
            raise FeatureStoreException(
                f"optimize(strategy={strategy!r}) is not a Delta strategy; "
                "plain optimize() already compacts (and clusters a "
                "liquid-clustered table)."
            )
        clustered = bool(self._cluster_columns())
        if strategy == "zorder" and clustered:
            raise FeatureStoreException(
                "optimize(strategy='zorder') is incompatible with liquid "
                "clustering: Delta rejects ZORDER BY on a clustered table. "
                "Plain optimize() clusters incrementally; optimize(full=True) "
                "reclusters everything."
            )
        if full and not clustered:
            raise FeatureStoreException(
                "optimize(full=True) is the liquid-clustering recluster "
                "operation and requires a clustered feature group "
                "(clustered_by); this feature group is not clustered."
            )
        if columns and strategy != "zorder":
            raise FeatureStoreException(
                "optimize(columns=...) on DELTA only applies to "
                "strategy='zorder'; liquid clustering columns change through "
                "update_clustering()."
            )
        if full and where:
            raise FeatureStoreException(
                "OPTIMIZE FULL rewrites the whole table and cannot be "
                "combined with a where predicate."
            )
        if self._spark_session is not None:
            location = self._feature_group.prepare_spark_location()
            statement = f"OPTIMIZE delta.`{location}`"
            if where:
                statement += f" WHERE {where}"
            if strategy == "zorder":
                if not columns:
                    raise FeatureStoreException(
                        "optimize(strategy='zorder') on DELTA needs "
                        "columns=[...] (legacy OPTIMIZE ZORDER BY)."
                    )
                # Canonicalize to the sanitized feature names so the
                # interpolated column identifiers match the stored columns.
                zorder_columns = [util._autofix_feature_name(c) for c in columns]
                statement += f" ZORDER BY ({', '.join(zorder_columns)})"
            if full:
                statement += " FULL"
            _logger.debug(f"Running {statement}")
            rows = self._spark_session.sql(statement).collect()
            return rows[0].asDict(recursive=True) if rows else None
        self._require_spark_for_clustered("optimize")
        if full or where or strategy:
            raise FeatureStoreException(
                "optimize() options (full, where, strategy) require Spark "
                "on DELTA feature groups; delta-rs only compacts."
            )
        from deltalake import DeltaTable as DeltaRsTable

        location = self._get_delta_rs_location()
        storage_options = self._get_delta_rs_storage_options()
        table = DeltaRsTable(location, storage_options=storage_options)
        _logger.debug(f"Compacting Delta table at {location}")
        return table.optimize.compact()

    def _describe_layout(self):
        """Read the table's actual clustering columns from Delta metadata.

        Requires Spark: the clustering columns live in Delta domain
        metadata, which delta-rs does not expose.
        """
        if self._spark_session is None:
            raise FeatureStoreException(
                "Layout introspection on DELTA feature groups requires the "
                "Spark engine (clustering columns live in Delta domain "
                "metadata, which delta-rs does not expose)."
            )
        location = self._feature_group.prepare_spark_location()
        columns = (
            self._spark_session.sql(f"DESCRIBE DETAIL delta.`{location}`")
            .select("clusteringColumns")
            .collect()[0][0]
        )
        return {"clustering_columns": list(columns) if columns else None}

    def _update_clustering(self, columns):
        """Change or disable the table's liquid clustering columns.

        `ALTER TABLE ... CLUSTER BY` only affects new writes; the caller
        reclusters existing data with `OPTIMIZE FULL` when needed. Requires
        Spark: delta-rs does not support the clustering writer features.
        """
        if self._spark_session is None:
            raise FeatureStoreException(
                "update_clustering() / disable_clustering() require Spark: "
                "Delta liquid clustering uses the Clustering and "
                "DomainMetadata writer table features, which delta-rs does "
                "not support."
            )
        location = self._feature_group.prepare_spark_location()
        if columns:
            # Widen statistics collection first (never shrink it) so a
            # clustering column past the indexed range has the stats Delta
            # requires before the CLUSTER BY takes effect. The existing
            # property is read back so a user-configured or already-widened
            # value is preserved.
            schema = (
                self._spark_session.read.format(DeltaEngine.DELTA_SPARK_FORMAT)
                .load(location)
                .schema
            )
            required = self._required_indexed_cols(schema, columns)
            existing = self._read_indexed_cols_property(location)
            target = self._reconcile_indexed_cols(required, existing)
            if target is not None:
                self._spark_session.sql(
                    f"ALTER TABLE delta.`{location}` SET TBLPROPERTIES "
                    f"('{self.DELTA_NUM_INDEXED_COLS_PROPERTY}' = '{target}')"
                )
        clause = f"({', '.join(columns)})" if columns else "NONE"
        _logger.debug(f"Altering clustering at {location} to {clause}")
        self._spark_session.sql(f"ALTER TABLE delta.`{location}` CLUSTER BY {clause}")

    def _read_indexed_cols_property(self, location: str) -> int | None:
        """Return the table's current `dataSkippingNumIndexedCols`, or None if unset.

        Reads through `SHOW TBLPROPERTIES` so the reconciliation can preserve a
        user-configured or previously widened value; an unset or unreadable
        property falls back to Delta's default.
        """
        try:
            rows = self._spark_session.sql(
                f"SHOW TBLPROPERTIES delta.`{location}` "
                f"('{self.DELTA_NUM_INDEXED_COLS_PROPERTY}')"
            ).collect()
        except Exception:  # noqa: BLE001 - unset property or unreadable table
            return None
        for row in rows:
            value = row[1] if len(row) > 1 else None
            with contextlib.suppress(TypeError, ValueError):
                return int(value)
        return None

    def _checkpoint(self) -> dict:
        """Write a Delta checkpoint, so readers stop replaying the log from commit zero.

        A reader opening the table replays every commit since the last checkpoint.
        On Spark, Delta writes one itself every `delta.checkpointInterval` commits, so
        this forces one early; delta-rs writes none at all, so on that engine it is the
        only thing that bounds the replay.

        Expiring the log entries a checkpoint covers is a separate operation,
        `_cleanup_metadata`, which needs a checkpoint to already exist.

        Returns:
            The version checkpointed.
        """
        if self._spark_session is not None:
            return self._checkpoint_spark()
        return self._checkpoint_delta_rs()

    def _checkpoint_spark(self) -> dict:
        """Force a checkpoint through the DeltaLog the Spark session already has.

        Delta exposes no SQL for this, so it goes through the JVM object. The
        checkpoint argument arrived in Delta 2.0 and older builds take none, hence the
        two-call shape rather than a version test.
        """
        delta_log, snapshot = self._spark_delta_log()
        _logger.debug("Checkpointing Delta table through DeltaLog")
        try:
            delta_log.checkpoint(snapshot)
        except TypeError:
            delta_log.checkpoint()
        return {"version": int(snapshot.version())}

    def _checkpoint_delta_rs(self) -> dict:
        from deltalake import DeltaTable as DeltaRsTable

        location = self._get_delta_rs_location()
        storage_options = self._get_delta_rs_storage_options()
        table = DeltaRsTable(location, storage_options=storage_options)
        version = table.version()
        _logger.debug(f"Checkpointing Delta table at {location} at version {version}")
        table.create_checkpoint()
        return {"version": version}

    def _cleanup_metadata(self) -> dict:
        """Expire the Delta log entries an existing checkpoint already covers.

        The checkpoint is what makes this safe: it is the state a reader falls back to
        once the individual commits are gone, so this must run after one and never
        instead of one. What it may delete is bounded by the table's own
        `delta.logRetentionDuration` (30 days by default), so recent history stays
        readable and time travel inside that window keeps working.

        Returns:
            The version the log was pruned against.
        """
        if self._spark_session is not None:
            delta_log, snapshot = self._spark_delta_log()
            _logger.debug("Expiring Delta log entries through DeltaLog")
            delta_log.cleanUpExpiredLogs(snapshot)
            return {"version": int(snapshot.version())}
        from deltalake import DeltaTable as DeltaRsTable

        location = self._get_delta_rs_location()
        table = DeltaRsTable(
            location, storage_options=self._get_delta_rs_storage_options()
        )
        _logger.debug(f"Expiring Delta log entries at {location}")
        table.cleanup_metadata()
        return {"version": table.version()}

    def _spark_delta_log(self):
        """The JVM DeltaLog for this feature group, and its current snapshot."""
        location = self._feature_group.prepare_spark_location()
        jvm = self._spark_session._jvm
        delta_log = jvm.org.apache.spark.sql.delta.DeltaLog.forTable(
            self._spark_session._jsparkSession, location
        )
        return delta_log, delta_log.update()

    def _active_file_count(self) -> int:
        """Data files the table currently references.

        This is what compaction acts on, and what a reader opens. It tracks the commit
        count while every commit adds one file, which is what an append-only log does,
        but it stops growing once files are compacted, where a commit count never would.
        """
        if self._spark_session is not None:
            _, snapshot = self._spark_delta_log()
            return int(snapshot.allFiles().count())
        from deltalake import DeltaTable as DeltaRsTable

        table = DeltaRsTable(
            self._get_delta_rs_location(),
            storage_options=self._get_delta_rs_storage_options(),
        )
        return len(table.file_uris())

    def _last_optimize_at(self) -> float | None:
        """When the table was last compacted, as epoch seconds, or None if never.

        Read from the table's own history rather than kept as state, so a daily
        compaction stays correct across job executions and across writers.
        """
        if self._spark_session is not None:
            location = self._feature_group.prepare_spark_location()
            rows = self._spark_session.sql(
                f"DESCRIBE HISTORY delta.`{location}`"
            ).collect()
            stamps = [
                r["timestamp"].timestamp()
                for r in rows
                if r["operation"] == "OPTIMIZE" and r["timestamp"] is not None
            ]
            return max(stamps) if stamps else None
        from deltalake import DeltaTable as DeltaRsTable

        table = DeltaRsTable(
            self._get_delta_rs_location(),
            storage_options=self._get_delta_rs_storage_options(),
        )
        stamps = [
            entry["timestamp"]
            for entry in table.history()
            if entry.get("operation") == "OPTIMIZE" and entry.get("timestamp")
        ]
        # delta-rs reports commit timestamps in milliseconds.
        return max(stamps) / 1000.0 if stamps else None

    # Delta refuses a retention below delta.deletedFileRetentionDuration (7 days by
    # default), because a shorter one can delete files a concurrent reader is still
    # reading. Both engines are told to accept it, since the caller naming
    # retention_hours is the one choosing that trade.
    def _date_partition_column(self) -> str | None:
        """The partition column a date filter can be expressed on, if the group has one.

        Only partition columns can be filtered here: delta-rs rejects a filter on any
        other column, and on Spark a predicate over a data column turns the rewrite into
        a full scan instead of the file selection this is for.
        """
        partitions = set(self._feature_group.partition_key or [])
        if not partitions:
            return None
        for feature in self._feature_group.features or []:
            if feature.name in partitions and str(feature.type).lower() in (
                "date",
                "timestamp",
            ):
                return feature.name
        for name in partitions:
            if "date" in name.lower():
                return name
        return None

    def _optimize_compact(
        self,
        after_ingest_date: str | None = None,
        max_concurrent_tasks: int = 1,
        target_size: int | None = None,
    ) -> dict:
        """Rewrite the table's small files into larger ones.

        An append-only table gains one file per commit, and every reader then opens all
        of them. Compaction is what keeps that file count flat.

        `after_ingest_date` restricts the rewrite to partitions at or after that date,
        which is how a daily run compacts only what is new instead of rewriting the
        whole table. It needs the group to be partitioned by a date column.

        `max_concurrent_tasks` is 1 by default: this runs inside the commit job, beside
        the writes, so the rewrite is deliberately not allowed to take the pod's whole
        CPU budget. It and `target_size` reach delta-rs directly; on Spark they are set
        as session configuration for the statement, since OPTIMIZE takes neither as
        syntax, and are restored afterwards.

        Returns:
            The engine's optimize metrics.
        """
        after_ingest_date = _as_ingest_date(after_ingest_date)
        partition_column = self._date_partition_column()
        if after_ingest_date and partition_column is None:
            raise FeatureStoreException(
                "delta_optimize(after_ingest_date=...) needs the feature group to be "
                "partitioned by a date column, because only a partition column can "
                f"select files without reading them. {self._feature_group.name} is "
                f"partitioned by {self._feature_group.partition_key or []}. Compact "
                "the whole table by leaving after_ingest_date unset."
            )
        if self._spark_session is not None:
            location = self._feature_group.prepare_spark_location()
            statement = f"OPTIMIZE delta.`{location}`"
            if after_ingest_date:
                statement += f" WHERE {partition_column} >= '{after_ingest_date}'"
            _logger.debug(f"Running {statement}")
            settings = {}
            if max_concurrent_tasks:
                settings[self.OPTIMIZE_THREADS_CONF] = str(int(max_concurrent_tasks))
            if target_size:
                settings[self.OPTIMIZE_FILE_SIZE_CONF] = str(int(target_size))
            with self._spark_conf(settings):
                rows = self._spark_session.sql(statement).collect()
            return rows[0].asDict(recursive=True) if rows else {}

        from deltalake import DeltaTable as DeltaRsTable

        self._require_spark_for_clustered("compact")
        location = self._get_delta_rs_location()
        table = DeltaRsTable(
            location, storage_options=self._get_delta_rs_storage_options()
        )
        filters = (
            [(partition_column, ">=", after_ingest_date)] if after_ingest_date else None
        )
        _logger.debug(f"Compacting Delta table at {location} with filters {filters}")
        return table.optimize.compact(
            partition_filters=filters,
            max_concurrent_tasks=max_concurrent_tasks,
            target_size=target_size,
        )

    def _vacuum(self, retention_hours: int):
        if self._spark_session is not None:
            return self._vacuum_spark(retention_hours)
        return self._vacuum_delta_rs(retention_hours)

    @contextlib.contextmanager
    def _spark_conf(self, settings: dict):
        """Apply session settings for one statement, then put back what was there.

        The session is shared, so anything set here has to be restored; a setting that
        cannot be read or written is skipped rather than failing the operation it was
        only meant to tune.
        """
        previous = {}
        for key, value in settings.items():
            with contextlib.suppress(Exception):
                previous[key] = self._spark_session.conf.get(key, None)
                self._spark_session.conf.set(key, value)
        try:
            yield
        finally:
            for key, value in previous.items():
                with contextlib.suppress(Exception):
                    if value is None:
                        self._spark_session.conf.unset(key)
                    else:
                        self._spark_session.conf.set(key, value)

    def _vacuum_spark(self, retention_hours: int):
        location = self._feature_group.prepare_spark_location()
        _logger.debug(
            f"Vacuuming Delta table for feature group {self._feature_group.name} v{self._feature_group.version} at location {location} with retention {retention_hours} hours"
        )
        # Coerced, not just formatted: this goes into a VACUUM statement, so anything
        # that is not a number would be rewriting the statement rather than sizing it.
        retention = (
            f"RETAIN {int(retention_hours)} HOURS"
            if retention_hours is not None
            else ""
        )
        # Delta refuses a retention under its own seven days unless this is off, which is
        # the same allowance _vacuum_delta_rs makes with enforce_retention_duration.
        check = {} if retention_hours is None else {self.RETENTION_CHECK_CONF: "false"}
        with self._spark_conf(check):
            self._spark_session.sql(f"VACUUM '{location}' {retention}")
        return

    def _vacuum_delta_rs(self, retention_hours: int) -> list[str]:
        """Delete the files the table no longer references.

        delta-rs defaults `dry_run` to True, which returns the list and deletes
        nothing, so a vacuum that looks like it ran would silently free no space.

        Returns:
            The files deleted.
        """
        from deltalake import DeltaTable as DeltaRsTable

        self._require_spark_for_clustered("vacuum")
        location = self._get_delta_rs_location()
        storage_options = self._get_delta_rs_storage_options()
        table = DeltaRsTable(location, storage_options=storage_options)
        _logger.debug(
            f"Vacuuming Delta table at {location} with retention {retention_hours} hours"
        )
        return table.vacuum(
            retention_hours=retention_hours,
            dry_run=False,
            enforce_retention_duration=False,
        )

    def _generate_merge_query(
        self,
        source_alias,
        updates_alias,
        partition_values: dict[str, list[str]] | None = None,
    ):
        _logger.debug(
            f"Generating merge query for feature group {self._feature_group.name} v{self._feature_group.version} from source alias {source_alias} and updates alias {updates_alias}"
        )
        merge_query_list = []
        primary_key = self._feature_group.primary_key.copy()

        # add event time to primary key for upserts
        if self._feature_group.event_time is not None:
            primary_key.append(self._feature_group.event_time)

        # add partition key for upserts
        if self._feature_group.partition_key:
            primary_key = primary_key + self._feature_group.partition_key

        for pk in primary_key:
            merge_query_list.append(f"{source_alias}.{pk} == {updates_alias}.{pk}")
        merge_query_str = " AND ".join(merge_query_list)

        # Append literal partition-value IN filters so DataFusion can prune
        # which Parquet files to read — avoids scanning the entire table when
        # only a subset of partitions are being updated.
        if partition_values:
            for col, vals in partition_values.items():
                vals_sql = ", ".join(f"'{v}'" for v in vals)
                merge_query_str += f" AND {source_alias}.{col} IN ({vals_sql})"

        _logger.debug(f"Merge query: {merge_query_str}")
        return merge_query_str

    @staticmethod
    def _get_last_commit_metadata(
        spark_context,
        base_path,
        storage_options: dict | None = None,
        version: int | None = None,
    ):
        """Retrieve oldest and last data-changing commits (MERGE/WRITE) from a Delta table.

        Uses shared filtering logic for both Spark and delta-rs.
        With `version` the last commit is that one, also when another writer has committed since.
        """
        data_ops = ["MERGE", "WRITE"]
        _logger.debug(f"Retrieving last commit metadata for Delta table at {base_path}")
        table_size = None

        # --- Get commit history ---
        if spark_context is not None:
            from hopsworks_common.spark_connect_utils import (  # noqa: PLC0415
                _is_spark_connect_session,
            )

            if _is_spark_connect_session(spark_context):
                # Spark Connect path: ``DESCRIBE HISTORY`` and
                # ``DeltaTable.history()`` route through Spark's catalog, which
                # on Hopsworks is the Hive Metastore. The Spark Connect server
                # in the terminal-spark image has no Hive client provisioned,
                # so reading commit metadata that way fails with::
                #
                #   HiveException: Unable to instantiate
                #   org.apache.hadoop.hive.ql.metadata.SessionHiveMetaStoreClient
                #
                # Read ``_delta_log/*.json`` directly via ``spark.read.json``
                # — only touches the underlying filesystem (HopsFS), so no
                # Hive client is required.
                #
                # Limitation: commits older than the latest checkpoint are
                # stored in ``<n>.checkpoint.parquet`` and are not surfaced
                # here. Hopsworks calls this right after a write to summarize
                # the latest commit, so checkpoint coverage is unnecessary.
                from pyspark.sql import functions as F  # noqa: PLC0415

                log_glob = f"{base_path.rstrip('/')}/_delta_log/*.json"
                log_df = spark_context.read.json(log_glob)
                if "commitInfo" not in log_df.columns:
                    history_records = []
                else:
                    # ``recursive=True`` so the nested ``operationMetrics``
                    # struct comes back as a dict — the downstream summarizer
                    # calls ``.get(...)`` on it.
                    history_records = [
                        r.asDict(recursive=True)
                        for r in (
                            log_df.withColumn("_file", F.input_file_name())
                            .filter(F.col("commitInfo").isNotNull())
                            .withColumn(
                                "version",
                                F.regexp_extract(
                                    F.col("_file"), r"(\d+)\.json", 1
                                ).cast("long"),
                            )
                            .select(
                                "version",
                                F.col("commitInfo.timestamp").alias("timestamp"),
                                F.col("commitInfo.operation").alias("operation"),
                                F.col("commitInfo.operationMetrics").alias(
                                    "operationMetrics"
                                ),
                            )
                            .collect()
                        )
                    ]
            else:
                # Classic Spark path: original behaviour, JVM-backed
                # ``DeltaTable.forPath(...).history()``.
                try:
                    from delta.tables import DeltaTable  # noqa: PLC0415
                except ImportError as e:
                    raise ImportError(
                        "Delta Lake (delta-spark) is required to read commit "
                        "metadata. Install 'delta-spark' or include it in your "
                        "environment."
                    ) from e
                fg_source_table = DeltaTable.forPath(spark_context, base_path)
                history = fg_source_table.history()
                history_records = [r.asDict() for r in history.collect()]
                table_size = DeltaEngine._table_size(
                    lambda: fg_source_table.detail().select("sizeInBytes").first()[0]
                )
            _logger.debug(f"history_records for {base_path}: {history_records}")
        else:
            try:
                from deltalake import DeltaTable as DeltaRsTable
            except ImportError as e:
                raise ImportError(
                    "Delta Lake (deltalake) is required to read commit metadata. "
                    "Install 'hops-deltalake' to enable Delta RS features."
                ) from e
            # delta-rs DeltaTable (returns list[dict])
            fg_source_table = DeltaRsTable(
                base_path, storage_options=storage_options or {}
            )
            history_records = fg_source_table.history()
            _logger.debug(f"history_records for {base_path}: {history_records}")
            table_size = DeltaEngine._table_size(
                lambda: sum(
                    fg_source_table.get_add_actions(flatten=True)
                    .column("size_bytes")
                    .to_pylist()
                )
            )

        if not history_records:
            return None

        # --- Shared logic below ---
        filtered = [
            c
            for c in history_records
            if c.get("operation") in data_ops
            and (version is None or c["version"] <= version)
        ]
        if not filtered:
            return None

        # oldest = smallest version, latest = largest version
        oldest_commit = min(filtered, key=lambda c: c["version"])
        last_commit = max(filtered, key=lambda c: c["version"])

        _logger.debug(
            f"Oldest commit: {oldest_commit['version']} at {oldest_commit['timestamp']}"
        )
        _logger.debug(
            f"Last commit: {last_commit['version']} at {last_commit['timestamp']}"
        )

        return DeltaEngine._get_delta_feature_group_commit(
            last_commit, oldest_commit, table_size
        )

    @staticmethod
    def _table_size(read_size) -> int | None:
        """Bytes of the table's live data files, which the backend sizes the statistics job from.

        None when the size cannot be read: the commit is registered without one, as before.
        """
        try:
            size = read_size()
            return int(size) if size is not None else None
        except Exception as e:
            _logger.debug("Could not read the Delta table size: %s", e)
            return None

    @staticmethod
    def _get_delta_feature_group_commit(last_commit, oldest_commit, table_size=None):
        _logger.debug(f"Extract info about the latest commit {last_commit}")
        operation = last_commit["operation"]
        commit_timestamp = util._convert_event_time_to_timestamp(
            last_commit["timestamp"]
        )
        commit_date_string = util._get_hudi_datestr_from_timestamp(commit_timestamp)
        operation_metrics = last_commit["operationMetrics"]

        # Extract info about the oldest remaining commit
        oldest_commit_timestamp = util._convert_event_time_to_timestamp(
            oldest_commit["timestamp"]
        )

        # Default all to zero
        rows_inserted = 0
        rows_updated = 0
        rows_deleted = 0

        # Depending on operation, set the relevant metrics
        if operation == "WRITE":
            rows_inserted = (
                operation_metrics.get("numOutputRows")
                or operation_metrics.get("num_added_rows")
                or 0
            )
        elif operation == "MERGE":
            rows_inserted = (
                operation_metrics.get("numTargetRowsInserted")
                or operation_metrics.get("num_target_rows_inserted")
                or 0
            )
            rows_updated = (
                operation_metrics.get("numTargetRowsUpdated")
                or operation_metrics.get("num_target_rows_updated")
                or 0
            )
            rows_deleted = (
                operation_metrics.get("numTargetRowsDeleted")
                or operation_metrics.get("num_target_rows_deleted")
                or 0
            )

        _logger.debug(
            f"Commit metrics {commit_timestamp} - inserted: {rows_inserted}, updated: {rows_updated}, deleted: {rows_deleted}"
        )

        return feature_group_commit.FeatureGroupCommit(
            commitid=None,
            commit_date_string=commit_date_string,
            commit_time=commit_timestamp,
            rows_inserted=rows_inserted,
            rows_updated=rows_updated,
            rows_deleted=rows_deleted,
            last_active_commit_time=oldest_commit_timestamp,
            table_size=table_size,
            table_version=last_commit.get("version"),
        )
