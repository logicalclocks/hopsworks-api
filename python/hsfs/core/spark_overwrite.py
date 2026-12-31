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

import logging
import re
import time
import uuid
import warnings
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from hopsworks_common.client.exceptions import FeatureStoreException
from hsfs import engine
from hsfs.core import delta_engine


if TYPE_CHECKING:
    from collections.abc import Iterator

    import pyarrow as pa
    from hsfs.feature_group import FeatureGroup
    from pyspark.sql import DataFrame


_logger = logging.getLogger(__name__)
# The place of a row in the caller's frame, as a column of the staged rows.
_PLACE = "__hopsworks_place"
_FOLDER = "_overwrite_"
_FOLDER_KEPT_SECONDS = 7 * 86400
_KEYS_A_READ = 50_000
# So many parts when many keys are gone, so that the online table never holds the old rows and the new ones at once.
_PARTS = 10
# Two keys of these letters that one of these collations takes for one are equal in small letters and without spaces at their end.
# It does not hold for the collation of a language: a Lithuanian one takes `i` and `y` for one letter.
_PLAIN = "^[A-Za-z0-9_.: -]*$"
_PLAIN_IN = (
    *("latin1_swedish_ci", "latin1_general_ci", "ascii_general_ci"),
    *("utf8mb3_general_ci", "utf8mb3_unicode_ci", "utf8_general_ci"),
    *("utf8mb4_general_ci", "utf8mb4_unicode_ci", "utf8mb4_0900_ai_ci"),
)


def _overwrite(
    feature_group: FeatureGroup,
    dataframe: DataFrame,
    storage: str | None,
    write_options: dict[str, Any],
) -> None:
    """Replace every row of a Delta feature group from Spark, with no moment in which it is empty.

    The offline table changes in one commit, and the online table key by key behind it.
    With `storage="offline"` the online rows go, since the rows they stand for are gone.
    With `storage="online"` the offline table stays as it is.
    """
    options = _options(write_options)
    spark = engine._get_instance()
    # It names Delta's catalog in the session, without which Delta refuses to look at a table.
    delta_engine.DeltaEngine(
        feature_group.feature_store_id,
        feature_group.feature_store_name,
        feature_group,
        spark._spark_session,
        None if spark._is_connect else spark._spark_context,
    )
    if not feature_group.online_enabled:
        _commit(feature_group, dataframe, options)
        return
    if spark._is_connect:
        raise FeatureStoreException(
            "Overwriting an online feature group is not supported in Spark Connect mode. Nothing was changed. "
            "Run the overwrite in a Spark job, or insert from the Python engine."
        )
    with _staging_folder(feature_group) as folder:
        # Everything that can fail runs before the commit, so that it leaves both stores as they are.
        # Spark works a plan out anew at each use, so what is used twice is written down.
        def online_half(rows, folder):
            if storage == "offline":
                rows = rows.limit(0)
            chosen = _rows_for_online(feature_group, rows, options)
            chosen = _staged(chosen, f"{folder}/chosen").drop(_PLACE)
            return chosen, *_keys_gone(feature_group, chosen, folder)

        rows = _staged(_with_place(dataframe), f"{folder}/rows")
        online = online_half(rows, folder)
        if storage != "online" and not _commit(
            feature_group, rows.drop(_PLACE), options
        ):
            # The run that made this transaction may have ended before its online half, so that follows the table as it stands.
            online = online_half(
                _rows_of_the_table(feature_group, rows.schema), f"{folder}/again"
            )
        _replace_online(feature_group, *online, options)


def _options(write_options: dict[str, Any]) -> dict[str, Any]:
    """The caller's options without those that would make an overwrite of the whole table something else."""
    given = {str(name).lower() for name in write_options}
    for name, why in (
        ("replaceWhere", "would leave old rows"),
        ("overwriteSchema", "would change the columns under the feature group"),
    ):
        if name.lower() in given:
            raise FeatureStoreException(
                f"The write option {name} {why}, so insert with overwrite=True does not take it. Nothing was changed."
            )
    # A session in dynamic mode would replace only the partitions of the new rows.
    kept = {
        name: value
        for name, value in write_options.items()
        if str(name).lower() != "partitionoverwritemode"
    }
    return {**kept, "partitionOverwriteMode": "static"}


def _commit(feature_group, dataframe, options) -> bool:
    """Replace the offline rows in one commit. `False` when Delta left the write out, since the caller's transaction is in the table already."""
    from pyspark.sql.functions import col

    spark = engine._get_instance()._spark_session
    location = feature_group.prepare_spark_location()
    given = {str(name).lower(): value for name, value in options.items()}
    before = None
    if "txnappid" in given and delta_engine._is_delta_table_at(spark, location):
        table = delta_engine._delta_table_for_path(spark, location)
        before = table.history(1).select("version").collect()[0][0]
        mark = given.get("usermetadata") or f"hopsworks-overwrite-{uuid.uuid4().hex}"
        options = {**options, "userMetadata": mark}
    engine._get_instance()._save_dataframe(
        feature_group,
        dataframe,
        delta_engine.DeltaEngine.OVERWRITE,
        feature_group.online_enabled,
        "offline",
        options,
        options,
    )
    if before is None:
        return True
    own = (col("version") > before) & (col("userMetadata") == mark)
    return bool(table.history().filter(own).take(1))


@contextmanager
def _staging_folder(feature_group) -> Iterator[str]:
    """A folder of this overwrite alone inside the table's own, where whoever can write the table can write.

    A table that is not there yet has it beside its place, since Delta makes no clustered table where a file lies.

    Delta reads no folder whose name begins with `_`, and its vacuum leaves it.
    A program that was killed leaves its folder, and a later overwrite removes one that lies inside the table's own.
    """
    spark = engine._get_instance()
    location = feature_group.prepare_spark_location().rstrip("/")
    path = spark._jvm.org.apache.hadoop.fs.Path
    files = path(location).getFileSystem(
        spark._spark_context._jsc.hadoopConfiguration()
    )
    if files.exists(path(location)):
        for status in files.listStatus(path(location)):
            old = time.time() - status.getModificationTime() / 1000
            if (
                status.getPath().getName().startswith(_FOLDER)
                and old > _FOLDER_KEPT_SECONDS
            ):
                _remove(files, status.getPath())
    inside = delta_engine._is_delta_table_at(spark._spark_session, location)
    folder = f"{location}{'/' if inside else ''}{_FOLDER}{uuid.uuid4().hex}"
    try:
        yield folder
    finally:
        _remove(files, path(folder))


def _remove(files, folder) -> None:
    """A folder that stays, such as one of another user, costs room and no row, so it ends no overwrite."""
    try:
        files.delete(folder, True)
    except Exception as e:
        _logger.warning(f"The temporary folder {folder} could not be removed: {e}")


def _staged(dataframe: DataFrame, folder: str) -> DataFrame:
    """The frame, written to the folder and read back from it."""
    dataframe.write.mode("overwrite").parquet(folder)
    return (
        engine._get_instance()
        ._spark_session.read.schema(dataframe.schema)
        .parquet(folder)
    )


def _with_place(dataframe):
    from pyspark.sql.functions import monotonically_increasing_id

    return dataframe.withColumn(_PLACE, monotonically_increasing_id())


def _rows_of_the_table(feature_group, schema):
    """The offline rows with the types of the staged ones.

    Their order in the caller's frame is not known any more, so of two rows of a key without an event time any one stands.
    """
    from pyspark.sql.functions import col

    table = (
        engine._get_instance()
        ._spark_session.read.format(delta_engine.DeltaEngine.DELTA_SPARK_FORMAT)
        .load(feature_group.prepare_spark_location())
    )
    return _with_place(
        table.select(
            *(col(f.name).cast(f.dataType) for f in schema if f.name != _PLACE)
        )
    )


def _rows_for_online(feature_group, rows, options):
    """The newest row of each key by event time, or the last one of the frame, and none that has expired.

    They are chosen once over all rows, since each replaces its old row whatever its event time.
    """
    from pyspark.sql import Window
    from pyspark.sql.functions import col, lit, row_number

    event_time = feature_group.event_time
    online = options.get("online_ingestion_options") or {}
    # The online store holds no null key.
    rows = rows.dropna(subset=feature_group.primary_key)
    order = [col(_PLACE).desc()]
    if event_time:
        order.insert(0, col(event_time).desc_nulls_last())
    window = Window.partitionBy(*map(col, feature_group.primary_key)).orderBy(*order)
    rows = (
        rows.withColumn("__rn", row_number().over(window))
        .filter(col("__rn") == 1)
        .drop("__rn")
    )
    if (
        event_time
        and feature_group.ttl_enabled
        and feature_group.ttl
        and online.get("mark_online_rows", True)
    ):
        alive = lit(int(time.time()) - int(feature_group.ttl))
        rows = rows.filter(col(event_time).cast("timestamp").cast("long") > alive)
    return rows


def _keys_gone(feature_group, chosen, folder) -> tuple[DataFrame, int]:
    """The online keys on which none of the `chosen` rows will be written, and how many keys were held.

    The online table itself says what a program that ended early left there.
    The version before covers rows of the last insert that OnlineFS has not written yet.
    """
    spark = engine._get_instance()._spark_session
    names = feature_group.primary_key
    keys = chosen.select(*names)
    texts = _text_keys(keys.schema)
    location = feature_group.prepare_spark_location()
    before = keys.limit(0)
    if delta_engine._is_delta_table_at(spark, location):
        before = (
            spark.read.format(delta_engine.DeltaEngine.DELTA_SPARK_FORMAT)
            .load(location)
            .select(*names)
        )
    before, new = _keys_as(keys.schema, before), keys
    online = _online_keys(feature_group, keys.schema, f"{folder}/online")
    stored = lambda frame: _keys_as_stored_online(feature_group, frame)  # noqa: E731
    if feature_group.embedding_index:
        # A document's id has the key uncut, so a key of the version before is deleted as it stands there.
        gone = before.join(new, names, "left_anti").unionByName(
            stored(online).join(stored(before.unionByName(new)), names, "left_anti")
        )
        held = before.unionByName(stored(online))
    else:
        held = stored(before).unionByName(stored(online))
        gone = held.join(stored(new), names, "left_anti")
    gone = _staged(gone.dropna().distinct(), f"{folder}/gone")
    if texts and not feature_group.embedding_index and gone.take(1):
        same = _other_spellings(feature_group, gone, stored(new), texts, folder)
        gone = _staged(gone.join(same, names, "left_anti"), f"{folder}/gone_for_good")
    return gone, held.dropna().distinct().count()


def _text_keys(schema) -> list[str]:
    """The key columns that MySQL compares by a collation; any other one is equal only to itself."""
    from pyspark.sql import types

    exact = (
        types.NumericType,
        types.BooleanType,
        types.DateType,
        types.TimestampType,
        types.TimestampNTZType,
        types.BinaryType,
    )
    texts = [f.name for f in schema.fields if isinstance(f.dataType, types.StringType)]
    for field in schema.fields:
        if field.name not in texts and not isinstance(field.dataType, exact):
            raise FeatureStoreException(
                f"The primary key column {field.name} has the type {field.dataType.simpleString()}, whose online keys cannot be compared. Nothing was written."
            )
    return texts


def _keys_as(schema, frame):
    """The keys in the types of the new rows. A timestamp with a time zone and one without are the same instant in UTC, the session's time zone."""
    from pyspark.sql.functions import col

    return frame.select(*(col(f.name).cast(f.dataType).alias(f.name) for f in schema))


def _keys_as_stored_online(feature_group, keys):
    """The keys with each timestamp cut as the online store cuts it: a `timestamp` to seconds, a `timestamp(n)` to n digits more, and one of a vector index to milliseconds."""
    from pyspark.sql.functions import col, expr

    columns, times = [], _timestamps(keys.schema)
    for field in keys.schema.fields:
        column = col(field.name)
        if field.name in times:
            kind = feature_group.get_feature(field.name).online_type or ""
            digits = re.search(r"\((\d)\)", kind)
            kept = (
                3 if feature_group.embedding_index else int(digits[1]) if digits else 0
            )
            size = 10 ** (6 - kept)
            micros = f"unix_micros(CAST(`{field.name}` AS TIMESTAMP))"
            column = expr(f"timestamp_micros({micros} - pmod({micros}, {size}))").cast(
                field.dataType
            )
        columns.append(column.alias(field.name))
    return keys.select(*columns)


def _online_keys(feature_group, schema, folder):
    """The keys of the online store, read page by page on the driver and written to the folder."""
    from hsfs.core.vector_db_client import VectorDbClient

    spark = engine._get_instance()._spark_session
    names = feature_group.primary_key
    spark.createDataFrame([], schema).write.mode("overwrite").parquet(folder)
    if feature_group.embedding_index:
        for page in VectorDbClient._key_pages(feature_group):
            _append(page.select(names), schema, folder)
    else:
        with feature_group.select(names).read_batches(
            online=True, batch_size=_KEYS_A_READ
        ) as batches:
            for batch in batches:
                _append(batch.select(names), schema, folder)
    return spark.read.schema(schema).parquet(folder)


def _append(page: pa.Table | pa.RecordBatch, schema, folder) -> None:
    import pyarrow as pa
    from pyspark.sql.pandas.types import to_arrow_schema

    # The index gives a date as a timestamp, for one.
    page = pa.table(page).cast(to_arrow_schema(schema))
    for place, field in enumerate(page.schema):
        if pa.types.is_timestamp(field.type):
            page = page.set_column(
                place, field.name, page.column(place).cast(pa.int64())
            )
    _write_page([tuple(row.values()) for row in page.to_pylist()], schema, folder)


def _timestamps(schema) -> list[str]:
    from pyspark.sql.types import TimestampNTZType, TimestampType

    kinds = (TimestampType, TimestampNTZType)
    return [f.name for f in schema.fields if isinstance(f.dataType, kinds)]


def _write_page(rows: list[tuple], schema, folder) -> None:
    """Add rows that the driver holds to the folder. Their timestamps are microseconds, since Spark takes a datetime of Python for one in the driver's own time zone."""
    from pyspark.sql.functions import col, timestamp_micros
    from pyspark.sql.types import LongType, StructField, StructType

    times = _timestamps(schema)
    plain = StructType(
        [StructField(f.name, LongType()) if f.name in times else f for f in schema]
    )
    frame = engine._get_instance()._spark_session.createDataFrame(rows, plain)
    frame = frame.select(
        *(
            timestamp_micros(col(f.name)).cast(f.dataType).alias(f.name)
            if f.name in times
            else col(f.name)
            for f in schema
        )
    )
    frame.coalesce(1).write.mode("append").parquet(folder)


def _other_spellings(feature_group, gone, new, texts, folder):
    """The keys of `gone` that MySQL takes for one of the new keys. The delete of such a key would meet the new row.

    MySQL is asked what it compares of a key, for the keys that are gone and for the new ones that could match.
    """
    from hsfs.core.feature_group_engine import FeatureGroupEngine
    from pyspark.sql.functions import col, lit, lower, rtrim

    names = feature_group.primary_key
    collations = FeatureGroupEngine._collations_online(feature_group, texts)
    plain = lit(True)
    for name in texts:
        plain = plain & col(name).rlike(_PLAIN)
    asked = new
    known = all(name in _PLAIN_IN or name.endswith("_bin") for _, name in collations)
    if known and not gone.filter(~plain).take(1):
        folded = lambda frame: frame.select(  # noqa: E731
            *names,
            *(lower(rtrim(col(name))).alias(f"__{name}") for name in texts),
        )
        others = [n for n in names if n not in texts]
        forms = [*others, *(f"__{name}" for name in texts)]
        asked = new.filter(~plain).unionByName(
            folded(new.filter(plain))
            .join(folded(gone).select(*forms).distinct(), forms, "left_semi")
            .select(*names)
        )
    others = [n for n in names if n not in texts]
    digests = [*others, *(f"__{name}" for name in texts)]
    of_gone = _digests(feature_group, gone, texts, collations, f"{folder}/digests_gone")
    of_new = _digests(feature_group, asked, texts, collations, f"{folder}/digests_new")
    return of_gone.join(
        of_new.select(*digests).distinct(), digests, "left_semi"
    ).select(*names)


def _digests(feature_group, keys, texts, collations, folder):
    """The keys with a digest of what MySQL compares of each text, asked page by page on the driver."""
    import itertools

    import pyarrow as pa
    from hsfs.core.feature_group_engine import FeatureGroupEngine
    from pyspark.sql.functions import col, unix_micros
    from pyspark.sql.types import StringType, StructField, StructType

    spark = engine._get_instance()._spark_session
    compare = FeatureGroupEngine._keys_as_compared_online
    size = FeatureGroupEngine._ONLINE_KEYS_A_DIGEST
    schema = StructType(
        [*keys.schema.fields, *(StructField(f"__{n}", StringType()) for n in texts)]
    )
    spark.createDataFrame([], schema).write.mode("overwrite").parquet(folder)
    times = _timestamps(keys.schema)
    rows = (
        _staged(keys, f"{folder}_asked")
        .select(
            *(
                unix_micros(col(n).cast("timestamp")).alias(n) if n in times else col(n)
                for n in keys.columns
            )
        )
        .toLocalIterator()
    )
    while page := list(itertools.islice(rows, size)):
        asked = pa.table({n: pa.array([row[n] for row in page]) for n in texts})
        answer = compare(feature_group, asked, texts, collations).to_pydict()
        found = [
            (*row, *(answer[n][place] for n in texts)) for place, row in enumerate(page)
        ]
        _write_page(found, schema, folder)
    return spark.read.schema(schema).parquet(folder)


def _replace_online(feature_group, chosen, gone, held, options) -> None:
    """Write the chosen rows online and delete the keys that are gone, in parts when these are many.

    In a part the deletes go first, since OnlineFS holds rows back while the project is at its memory limit.
    """
    from pyspark.sql.functions import col, hash, lit, pmod

    spark = engine._get_instance()
    online = {
        **(options.get("online_ingestion_options") or {}),
        # The rows were chosen already, and each replaces its old one whatever its event time.
        "mark_online_rows": False,
        "upsert_if_newer": False,
    }
    timeout = online.get("timeout")
    timeout = 60 if timeout is None else timeout
    end = time.monotonic() + timeout
    parts = _PARTS if gone.count() * 10 > held else 1
    bucket = pmod(hash(*map(col, feature_group.primary_key)), lit(parts))
    waits, warned = bool(options.get("wait_for_online_ingestion")), False
    for part in range(parts):
        for frame, write in (
            (gone, spark._delete_online_dataframe),
            (chosen, spark._save_online_dataframe),
        ):
            frame = frame.filter(bucket == part) if parts > 1 else frame
            if not frame.take(1):
                continue
            # The caller's timeout is for all parts together, and 0 waits without an end.
            left = end - time.monotonic() if timeout else 0
            late = bool(timeout) and left <= 0
            if waits and late and not warned:
                warned = True
                warnings.warn(
                    f"The timeout of {timeout} seconds was exceeded in part {part + 1} of {parts} of the online write. "
                    "The rest is sent and not waited for, and the online feature store may still be writing it.",
                    stacklevel=1,
                )
            write(
                feature_group,
                frame,
                {
                    **options,
                    "online_ingestion_options": {**online, "timeout": left},
                    "wait_for_online_ingestion": waits and not late,
                },
            )
