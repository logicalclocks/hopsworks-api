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
import json
import keyword
import logging
import time
import warnings
from datetime import datetime, timezone
from io import BytesIO
from typing import TYPE_CHECKING, Any, Literal

from hopsworks_common import client
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core import native
from hopsworks_common.core.constants import (
    HAS_AVRO,
    HAS_CONFLUENT_KAFKA,
    HAS_FAST_AVRO,
    HAS_NUMPY,
    HAS_PANDAS,
    avro_not_installed_message,
)
from hopsworks_common.decorators import _uses_confluent_kafka, _uses_pyarrow
from hsfs.core import online_ingestion, online_ingestion_api, storage_connector_api
from tqdm import tqdm


if HAS_NUMPY:
    import numpy as np

if HAS_PANDAS:
    import pandas as pd

if HAS_CONFLUENT_KAFKA:
    from confluent_kafka import (
        Consumer,
        KafkaError,
        KafkaException,
        Producer,
        TopicPartition,
    )

if HAS_FAST_AVRO:
    from fastavro import schemaless_writer
    from fastavro.schema import parse_schema
elif HAS_AVRO:
    import avro.io
    import avro.schema


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    import polars as pl
    import pyarrow as pa
    from hopsworks_common import _native as hopsworks_native
    from hsfs.feature_group import ExternalFeatureGroup, FeatureGroup


_logger = logging.getLogger(__name__)


# region Storage header
# The `storage` header names which of the two consumers of the online topic is meant to
# ingest a record, mirroring the `storage` argument of
# [`FeatureGroup.insert`][hsfs.feature_group.FeatureGroup.insert]:
#
#   absent      both OnlineFS and the offline materialization job ingest the record
#   b"online"   OnlineFS only; the materialization job skips the record
#   b"0"        the materialization job only; OnlineFS skips the record
#
# A write for the materialization job only is "offline" in the API, but goes on the wire as b"0": OnlineFS before 2.4 (Hopsworks 5.0) skips b"0" and ingests b"offline", and the OnlineFS of a satellite cluster can be a release behind the client of its central cluster.
# OnlineFS 2.4 and later skip both values, and both materialization jobs ingest both.
# Older clients also wrote b"1", "ingest online" while the record was still materialized offline (equivalent to absent).
# Only set the header when the record has a single destination: leaving it out is both the
# default and the cheapest option on the wire, which matters per record at ingestion scale.
_STORAGE_ONLINE = "online"
_STORAGE_OFFLINE = "offline"
_STORAGE_OFFLINE_HEADER = b"0"
# endregion


@_uses_confluent_kafka
def _init_kafka_consumer(
    feature_store_id: int,
    offline_write_options: dict[str, Any],
) -> Consumer:
    # setup kafka consumer
    consumer_config = _get_kafka_config(feature_store_id, offline_write_options)
    if "group.id" not in consumer_config:
        consumer_config["group.id"] = "hsfs_consumer_group"

    return Consumer(consumer_config)


def _get_kafka_resources(
    feature_group: FeatureGroup | ExternalFeatureGroup,
    offline_write_options: dict[str, Any],
    num_entries: int | None = None,
    storage: str | None = None,
) -> tuple[
    Producer, dict[str, bytes], dict[str, Callable[..., bytes]], Callable[..., bytes] :
]:
    # this function is a caching wrapper around _init_kafka_resources
    # `is not None`: a producer with an empty queue has a length of 0.
    if feature_group._multi_part_insert and feature_group._kafka_producer is not None:
        return (
            feature_group._kafka_producer,
            feature_group._kafka_headers,
            feature_group._feature_writers,
            feature_group._writer,
        )
    producer, headers, feature_writers, writer = _init_kafka_resources(
        feature_group, offline_write_options, num_entries, storage
    )
    if feature_group._multi_part_insert:
        feature_group._kafka_producer = producer
        feature_group._kafka_headers = headers
        feature_group._feature_writers = feature_writers
        feature_group._writer = writer
    return producer, headers, feature_writers, writer


def _init_kafka_resources(
    feature_group: FeatureGroup | ExternalFeatureGroup,
    offline_write_options: dict[str, Any],
    num_entries: int | None = None,
    storage: str | None = None,
) -> tuple[
    Producer, dict[str, bytes], dict[str, Callable[..., bytes]], Callable[..., bytes] :
]:
    # setup kafka producer
    producer = _init_kafka_producer(
        feature_group.feature_store_id,
        offline_write_options,
        topic_name=feature_group._online_topic_name,
    )
    # setup headers
    headers = _get_headers(
        feature_group, num_entries, offline_write_options, storage=storage
    )
    # setup writers
    feature_writers, writer = _get_writer_function(feature_group)

    return producer, headers, feature_writers, writer


def _get_writer_function(
    feature_group: FeatureGroup | ExternalFeatureGroup,
) -> tuple[dict[str, Callable[..., bytes]], Callable[..., bytes]]:
    complex_features = feature_group.get_complex_features()
    if not complex_features:
        return {}, _get_encoder_func(feature_group._get_encoded_avro_schema())

    schema = json.loads(feature_group.avro_schema)
    field_types = {field["name"]: field["type"] for field in schema["fields"]}
    feature_writers = {
        name: _get_encoder_func(json.dumps(field_types[name]))
        for name in complex_features
    }
    writer = _get_encoder_func(feature_group._get_encoded_avro_schema(schema))
    return (feature_writers, writer)


def _online_delete_fill_values(
    feature_group: FeatureGroup | ExternalFeatureGroup,
) -> dict[str, Any]:
    """Null fill values for every non-primary-key field in the feature group schema.

    An online delete tombstone is serialized against the full feature group Avro
    schema, but the caller only needs to pass the primary key (the offline delete
    contract).
    Non-key fields are filled with null so the record serializes; OnlineFS deletes
    by primary key and discards the values.
    Online feature group schemas make every non-key field a nullable union, so null
    always serializes.
    """
    primary_key = set(feature_group.primary_key)
    fields = json.loads(feature_group.avro_schema)["fields"]
    return {field["name"]: None for field in fields if field["name"] not in primary_key}


def _get_headers(
    feature_group: FeatureGroup | ExternalFeatureGroup,
    num_entries: int | None = None,
    options: dict[str, Any] | None = None,
    operation: str | None = None,
    storage: str | None = None,
) -> dict[str, bytes]:
    """Kafka headers for the records of one write to the online topic.

    `storage` is the destination of this write: `"online"` for records only OnlineFS
    should ingest, `"offline"` for records only the offline materialization job should
    ingest, `None` when both consume them.
    See the storage header contract at the top of this module.
    """
    # custom headers for hopsworks onlineFS
    headers = {
        "projectId": str(feature_group.feature_store.project_id).encode("utf8"),
        "featureGroupId": str(feature_group._id).encode("utf8"),
        "subjectId": str(feature_group.subject["id"]).encode("utf8"),
    }

    # operation header tells OnlineFS whether the message is an upsert (absent) or a
    # delete tombstone ("delete"); OnlineFS deletes the row by primary key on "delete".
    if operation is not None:
        headers["operation"] = operation.encode("utf8")

    if storage == _STORAGE_OFFLINE:
        headers["storage"] = _STORAGE_OFFLINE_HEADER
    elif storage is not None:
        headers["storage"] = storage.encode("utf8")

    online_ingestion_options = (
        options.get("online_ingestion_options") if options else None
    )
    if online_ingestion_options and online_ingestion_options.get("upsert_if_newer"):
        headers["upsertIfNewer"] = b"1"

    # An offline-only write reaches no online store, so it gets no online ingestion to
    # report progress against: creating one would leave it forever short of its entries.
    if feature_group.online_enabled and storage != _STORAGE_OFFLINE:
        # setup online ingestion id
        online_ingestion_instance = (
            online_ingestion_api.OnlineIngestionApi()._create_online_ingestion(
                feature_group, online_ingestion.OnlineIngestion(num_entries=num_entries)
            )
        )
        headers["onlineIngestionId"] = str(online_ingestion_instance.id).encode("utf8")

    return headers


def _wait_for_online_ingestion(
    feature_group: FeatureGroup | ExternalFeatureGroup,
    headers: dict[str, bytes],
    options: dict[str, Any],
) -> None:
    """Block until OnlineFS has ingested the records written with `headers`, if `options` asks to wait.

    Returns at once for records that carry no online ingestion id, such as those of an offline-only write.
    Warns and returns when the ingestion no longer exists, as the backend prunes the oldest ingestions of a feature group.
    """
    if not options.get("wait_for_online_ingestion", False):
        return
    online_ingestion_id = headers.get("onlineIngestionId")
    if online_ingestion_id is None:
        return
    online_ingestion_id = int(online_ingestion_id)
    # Not get_latest_online_ingestion: the backend picks the latest by id, and NDB hands out
    # auto-increment ids in per-mysqld blocks, so with several mysqlds the latest by id can be
    # an older ingestion that has already completed.
    online_ingestion_instance = feature_group.get_online_ingestion(online_ingestion_id)
    if online_ingestion_instance is None:
        warnings.warn(
            f"Online ingestion {online_ingestion_id} of feature group '{feature_group.name}' "
            "was pruned by the backend before the write could wait for it, so the write returns "
            "without knowing whether its rows have reached the online feature store.",
            stacklevel=1,
        )
        return
    online_ingestion_instance.wait_for_completion(
        options=options.get("online_ingestion_options", {})
    )


@_uses_confluent_kafka
def _init_kafka_producer(
    feature_store_id: int,
    offline_write_options: dict[str, Any],
    topic_name: str | None = None,
) -> Producer | hopsworks_native.KafkaProducer:
    """The producer of a write to `topic_name`: hopsworks-native's where it can produce, else confluent-kafka's."""
    config = _producer_queue_bounds(
        _get_kafka_config(feature_store_id, offline_write_options)
    )
    if topic_name is not None:
        producer = _native_producer(config, topic_name)
        if producer is not None:
            return producer
    return Producer(config)


def _get_watermark_offsets(
    consumer: Consumer, partition: TopicPartition, timeout: float
) -> tuple[int, int]:
    """Read a partition's watermarks, waiting out a partition whose leader is not serving yet.

    A topic is listed as soon as it is created, but each broker answers for its partitions
    only once it has loaded them, a fraction of a second later; a partition whose leader
    just moved is the same. Until then the broker refuses the read with one of the errors
    below, so the read is retried with a short backoff for up to `timeout` seconds rather
    than failing the insert that asked for the offsets.
    """
    deadline = time.monotonic() + timeout
    delay = 0.1
    while True:
        try:
            return consumer.get_watermark_offsets(partition)
        except KafkaException as e:
            error = e.args[0] if e.args else None
            transient = isinstance(error, KafkaError) and error.code() in (
                KafkaError.NOT_LEADER_FOR_PARTITION,
                KafkaError.LEADER_NOT_AVAILABLE,
                KafkaError.UNKNOWN_TOPIC_OR_PART,
            )
            if not transient or time.monotonic() + delay > deadline:
                raise
        time.sleep(delay)
        delay = min(delay * 2, 1.0)


@_uses_confluent_kafka
def _kafka_get_offsets(
    topic_name: str,
    feature_store_id: int,
    offline_write_options: dict[str, Any],
    high: bool,
) -> str:
    consumer = _init_kafka_consumer(feature_store_id, offline_write_options)
    try:
        timeout = offline_write_options.get("kafka_timeout", 6)
        topics = consumer.list_topics(timeout=timeout).topics
        if topic_name not in topics:
            return ""
        offsets = ""
        tuple_value = int(high)
        for partition_metadata in topics.get(topic_name).partitions.values():
            partition = TopicPartition(
                topic=topic_name, partition=partition_metadata.id
            )
            watermarks = _get_watermark_offsets(consumer, partition, timeout)
            offsets += f",{partition_metadata.id}:{watermarks[tuple_value]}"
        return f"{topic_name + offsets}"
    finally:
        consumer.close()


@_uses_confluent_kafka
def _kafka_get_offsets_for_times(
    topic_name: str,
    feature_store_id: int,
    offline_write_options: dict[str, Any],
    timestamp: int,
) -> str:
    """Look up the offsets a topic has to be read from to skip everything older than a timestamp.

    Returns the `topic,partition:offset,...` string
    [`_kafka_get_offsets`][hsfs.core.kafka_engine._kafka_get_offsets] returns, holding for
    each partition the earliest offset whose record is at or after `timestamp`.
    A partition whose records all predate `timestamp` contributes the high watermark it had
    before the lookup, since it held nothing worth reading then; a record appended after the
    lookup lands at or past that watermark and is still read.
    A partition Kafka could not answer for contributes
    its low watermark, so an unanswered lookup reads too much rather than too little.
    The empty string is returned when the topic does not exist.

    Parameters:
        topic_name: Name of the topic to look the offsets up in.
        feature_store_id: Id of the feature store the topic belongs to.
        offline_write_options: Options the consumer is built from, honouring `kafka_timeout`.
        timestamp: Unix timestamp in milliseconds to look the offsets up at.

    Returns:
        The offsets, in the same format as `_kafka_get_offsets`.
    """
    consumer = _init_kafka_consumer(feature_store_id, offline_write_options)
    try:
        timeout = offline_write_options.get("kafka_timeout", 6)
        topics = consumer.list_topics(timeout=timeout).topics
        if topic_name not in topics:
            return ""

        partitions = [
            partition_metadata.id
            for partition_metadata in topics.get(topic_name).partitions.values()
        ]
        # Captured before the lookup: a high watermark read after it could already be past
        # a record appended in between, which the lookup did not see and the read would
        # then skip.
        highs = {
            partition: _get_watermark_offsets(
                consumer, TopicPartition(topic=topic_name, partition=partition), timeout
            )[1]
            for partition in partitions
        }
        lookups = [
            TopicPartition(topic=topic_name, partition=partition, offset=timestamp)
            for partition in partitions
        ]
        offsets = ""
        for result in consumer.offsets_for_times(lookups, timeout=timeout):
            # Read after the lookup, since retention can drop the record any offset below
            # points at.
            low, _ = _get_watermark_offsets(
                consumer,
                TopicPartition(topic=topic_name, partition=result.partition),
                timeout,
            )
            if result.error is not None:
                # Reading from the low watermark is what this function is meant to avoid,
                # but a partition Kafka would not answer for has no offset to trust, and
                # re-reading records is recoverable where skipping them is not.
                offset = low
            elif result.offset < 0:
                # Kafka answers a timestamp past the last record with a negative offset:
                # every record the partition holds is older than the timestamp, so the
                # reader belongs at the end of it.
                offset = max(highs[result.partition], low)
            else:
                offset = max(result.offset, low)
            offsets += f",{result.partition}:{offset}"

        return f"{topic_name + offsets}"
    finally:
        consumer.close()


# librdkafka's message.max.bytes default, used to size the queue when the config does not set it.
_LIBRDKAFKA_MESSAGE_MAX_BYTES = 1000000
# The producer's message.timeout.ms unless the caller sets it.
_MESSAGE_TIMEOUT_MS = 600000
# librdkafka reads both names as one setting, the one set last winning.
_MESSAGE_TIMEOUT_KEYS = ("message.timeout.ms", "delivery.timeout.ms")


def _producer_queue_bounds(config: dict[str, Any]) -> dict[str, Any]:
    """Bound the producer's queue so that it drains well inside the message timeout under a throttle.

    `message.timeout.ms` runs from `produce()`, so a row that waits in the queue longer than it is lost.
    A queue of at most 10,000 messages and 4 MiB (or one largest accepted row plus 64 KiB) holds at most
    about 6.2 MB on the wire, which drains in half of the 600 s timeout at 20.6 KB/s (HABLE-445).
    Values the caller set in `kafka_producer_config` stay as they are, the timeout under either of its
    names. A caller that sets `transactional.id` also sets a timeout within `transaction.timeout.ms`:
    hsfs produces without transactions.
    """
    message_max_bytes = int(
        config.get("message.max.bytes", _LIBRDKAFKA_MESSAGE_MAX_BYTES)
    )
    if not any(key in config for key in _MESSAGE_TIMEOUT_KEYS):
        config["message.timeout.ms"] = _MESSAGE_TIMEOUT_MS
    config.setdefault(
        "queue.buffering.max.kbytes",
        max(4096, -(-(message_max_bytes + 65536) // 1024)),
    )
    config.setdefault("queue.buffering.max.messages", 10000)
    return config


def _queue_stall_s(producer_config: dict[str, Any] | None) -> float | None:
    """How long a full queue may take no row: the producer's message timeout, `None` for none (0)."""
    keys = [key for key in (producer_config or {}) if key in _MESSAGE_TIMEOUT_KEYS]
    timeout_ms = int(producer_config[keys[-1]]) if keys else _MESSAGE_TIMEOUT_MS
    return timeout_ms / 1000 if timeout_ms > 0 else None


def _kafka_produce(
    producer: Producer | hopsworks_native.KafkaProducer,
    key: str,
    encoded_row: bytes,
    topic_name: str,
    headers: dict[str, bytes],
    acked: callable,
    debug_kafka: bool = False,
    producer_config: dict[str, Any] | None = None,
) -> None:
    """Produce one row, waiting while the queue is full.

    `producer_config` is the caller's `kafka_producer_config`: its message timeout bounds that wait.
    """
    if _is_native_producer(producer):
        # It produces to the topic it was created for, `topic_name`, and counts deliveries itself.
        with _native_delivery_errors(), native._bug_report("produce"):
            producer.produce(key, encoded_row, headers)
        return
    waiting_since = None
    while True:
        # if BufferError is thrown, we can be sure, message hasn't been send so we retry
        try:
            # produce
            producer.produce(
                topic=topic_name,
                key=key,
                value=encoded_row,
                callback=acked,
                headers=headers,
            )

            # Trigger internal callbacks to empty op queue
            producer.poll(0)
            break
        except BufferError as e:
            if debug_kafka:
                print(f"Caught: {e}")
            # A full queue drains as rows are delivered. One that is empty, or that has not taken this
            # row within the message timeout, never will: the queue is bounded to drain in half of it.
            if len(producer) == 0:
                raise _queue_refused(encoded_row, "the queue is empty") from e
            if waiting_since is None:
                waiting_since = time.monotonic()
                stall_s = _queue_stall_s(producer_config)
            elif stall_s is not None and time.monotonic() - waiting_since > stall_s:
                raise _queue_refused(
                    encoded_row, f"the queue did not drain for {stall_s:g} s"
                ) from e
            # backoff for 1 second
            producer.poll(1)


def _queue_refused(encoded_row: bytes | None, reason: str) -> FeatureStoreException:
    size = len(encoded_row) if encoded_row is not None else 0
    return FeatureStoreException(
        f"The producer queue did not take a row of {size} bytes: {reason}."
        " The insert is incomplete - this row was not written to the online feature store."
        " The queue is bounded by 'queue.buffering.max.kbytes' and 'queue.buffering.max.messages'"
        " (via the 'kafka_producer_config' write option)."
    )


def _encode_complex_features(
    feature_writers: dict[str, callable], row: dict[str, Any]
) -> dict[str, Any]:
    for feature_name, writer in feature_writers.items():
        with BytesIO() as outf:
            writer(row[feature_name], outf)
            row[feature_name] = outf.getvalue()
    return row


def _get_encoder_func(writer_schema: str) -> callable:
    if HAS_FAST_AVRO:
        schema = json.loads(writer_schema)
        parsed_schema = parse_schema(schema)
        return lambda record, outf: schemaless_writer(outf, parsed_schema, record)

    if not HAS_AVRO:
        raise ModuleNotFoundError(avro_not_installed_message)

    parsed_schema = avro.schema.parse(writer_schema)
    writer = avro.io.DatumWriter(parsed_schema)
    return lambda record, outf: writer.write(record, avro.io.BinaryEncoder(outf))


def _encode_row(complex_feature_writers, writer, row):
    if isinstance(row, dict):
        for key, value in row.items():
            if value is None or type(value) in (int, float, str, bool, bytes):
                continue
            if HAS_NUMPY and isinstance(value, np.ndarray):
                value = value.tolist()
            # NaT is a datetime subclass. Avro needs a null for missing values.
            if HAS_PANDAS and (value is pd.NaT or value is pd.NA):
                value = None
            elif HAS_PANDAS and isinstance(value, pd.Timestamp):
                value = value.to_pydatetime()
            if isinstance(value, datetime) and value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            # A nullable boolean column (pandas' "boolean") yields numpy.bool_ from itertuples,
            # which is not a bool, so avro matches it to no branch of ["null", "boolean"].
            elif HAS_NUMPY and isinstance(value, np.bool_):
                value = bool(value)
            row[key] = value
    # encode complex features
    row = _encode_complex_features(complex_feature_writers, row)
    # encode feature row
    with BytesIO() as outf:
        writer(row, outf)
        return outf.getvalue()


# region Native encoding and producer
# hopsworks-native encodes the rows of a write in Rust, byte for byte as `_encode_row` does, and
# keys them as `_produce_row_kafka` does. Its producer sends them with the headers of the write,
# through the librdkafka it carries, configured as confluent-kafka's producer would be.


def _prepare_native_rows(
    feature_group: FeatureGroup | ExternalFeatureGroup,
    dataframe: pd.DataFrame | pl.DataFrame,
    primary_key_only: bool = False,
) -> hopsworks_native.EncodedRows | None:
    """Every row of `dataframe`, validated by hopsworks-native and encoded as its producer or `_encoded_row_pairs` takes them.

    With `primary_key_only`, every field but the primary key is null, as in an online delete tombstone.
    Returns `None` when the rows have to go through `_encode_row` instead: hopsworks-native is not installed, `HOPSWORKS_DISABLE_NATIVE` is set, or the data is outside what it reproduces exactly.
    Every row is validated before this returns, so a caller can fall back without producing a row twice.
    """
    hopsworks_native = native._module("encode")
    if hopsworks_native is None:
        return None
    table = _dataframe_to_arrow(feature_group, dataframe, primary_key_only)
    if table is None:
        return None
    try:
        with native._bug_report("encode"):
            return hopsworks_native.encode_rows(
                table,
                feature_group.avro_schema,
                feature_group.primary_key,
                feature_group.get_complex_features(),
            )
    except hopsworks_native.UnsupportedByRust as e:
        _logger.debug("Encoding the rows with fastavro: %s", e)
        return None


def _encoded_row_pairs(
    rows: hopsworks_native.EncodedRows,
) -> Iterator[tuple[bytes, str]]:
    """The Avro payload and the Kafka key of every row of `rows`, which are encoded as they are taken."""
    with native._bug_report("encode"):
        for payloads, keys in rows:
            yield from zip(payloads, keys, strict=True)


def _native_rows(
    feature_group: FeatureGroup | ExternalFeatureGroup,
    dataframe: pd.DataFrame | pl.DataFrame,
    primary_key_only: bool = False,
) -> Iterator[tuple[bytes, str]] | None:
    """The Avro payload and the Kafka key of every row of `dataframe`, encoded by hopsworks-native, or `None` as `_prepare_native_rows` returns it."""
    rows = _prepare_native_rows(feature_group, dataframe, primary_key_only)
    return None if rows is None else _encoded_row_pairs(rows)


def _native_producer(
    config: dict[str, Any], topic_name: str
) -> hopsworks_native.KafkaProducer | None:
    """hopsworks-native's producer for `topic_name` with `config`.

    Returns `None` when confluent-kafka has to produce instead: hopsworks-native is not installed, `HOPSWORKS_DISABLE_NATIVE` turns its producer off, it has no producer on this platform (Windows), or `config` is one it cannot apply, such as a Python callback.
    """
    hopsworks_native = native._module("produce")
    if hopsworks_native is None or not hasattr(hopsworks_native, "KafkaProducer"):
        return None
    try:
        with native._bug_report("produce"):
            return hopsworks_native.KafkaProducer(config, topic_name)
    except hopsworks_native.UnsupportedByRust as e:
        _logger.debug("Producing with confluent-kafka: %s", e)
        return None


def _is_native_producer(producer: Any) -> bool:
    # By the type's module: `HOPSWORKS_DISABLE_NATIVE` can be set after the producer of a multi-part insert was made.
    return type(producer).__module__ == "hopsworks_common._native"


@contextlib.contextmanager
def _native_delivery_errors(progress_bar: tqdm | None = None):
    """Raise a row hopsworks-native's producer did not deliver as `_delivery_error` reports one of confluent-kafka's, and a row it refused as confluent-kafka's `produce` raises it."""
    from hopsworks_common import _native as hopsworks_native

    try:
        yield
    except (
        hopsworks_native.KafkaDeliveryError,
        hopsworks_native.KafkaRefusedError,
    ) as e:
        if progress_bar is not None:
            progress_bar.colour = "RED"
        message, code = e.args
        if code is None or not HAS_CONFLUENT_KAFKA:
            raise FeatureStoreException(message) from e
        if isinstance(e, hopsworks_native.KafkaRefusedError):
            # confluent-kafka's `produce` raises a row it refuses itself, not through `_delivery_error`.
            raise KafkaException(KafkaError(code, message)) from e
        # As `_delivery_error`, so that a caller branching on the error code still can.
        raise FeatureStoreException(message) from KafkaException(KafkaError(code))


def _progress_callback(progress_bar: tqdm | None) -> Callable[[int], None] | None:
    if progress_bar is None:
        return None
    return lambda delivered: progress_bar.update(delivered - progress_bar.n)


def _produce_native_rows(
    producer: hopsworks_native.KafkaProducer,
    rows: hopsworks_native.EncodedRows,
    headers: dict[str, bytes],
    offline_row_headers: dict[str, bytes] | None,
    online_flags: list[bool] | None,
    progress_bar: tqdm | None,
) -> None:
    """Produce `rows` with hopsworks-native's producer, as the row loop of `_write_dataframe_kafka` does.

    A row `online_flags` marks false gets `offline_row_headers`, or is left out when they are `None`.
    Returns once the rows are queued; `_flush_producer` waits for their delivery.
    """
    online_rows = (
        None if online_flags is None else np.asarray(online_flags, dtype=bool).tobytes()
    )
    # The rows are encoded as they are produced, so a panic can come from either part.
    with _native_delivery_errors(progress_bar), native._bug_report("encode", "produce"):
        producer.produce_rows(
            rows,
            headers,
            offline_row_headers,
            online_rows,
            _progress_callback(progress_bar),
        )


def _flush_producer(
    producer: Producer | hopsworks_native.KafkaProducer,
    progress_bar: tqdm | None = None,
) -> None:
    """Wait until every row `producer` was given is delivered."""
    if not _is_native_producer(producer):
        producer.flush()
        return
    with _native_delivery_errors(progress_bar), native._bug_report("produce"):
        producer.flush(progress=_progress_callback(progress_bar))


@_uses_pyarrow
def _dataframe_to_arrow(
    feature_group: FeatureGroup | ExternalFeatureGroup,
    dataframe: pd.DataFrame | pl.DataFrame,
    primary_key_only: bool,
) -> pa.Table | None:
    """The columns of `dataframe` that `_encode_row` reads, as Arrow holding the values it is handed.

    Returns `None` when pyarrow cannot convert a column, or when `PythonEngine._iter_dataframe_rows` would hand the rows over under other column names.
    """
    import pyarrow as pa

    fields = {
        field["name"]: field["type"]
        for field in json.loads(feature_group.avro_schema)["fields"]
    }
    if any(name not in dataframe.columns for name in feature_group.primary_key):
        # The row loop raises KeyError for it.
        return None
    names = feature_group.primary_key if primary_key_only else list(fields)
    names = [name for name in names if name in dataframe.columns]
    is_pandas = HAS_PANDAS and isinstance(dataframe, pd.DataFrame)
    # itertuples renames columns that are not valid namedtuple fields, so `_encode_row` misses them.
    if is_pandas and (
        dataframe.columns.has_duplicates
        or any(
            not name.isidentifier() or keyword.iskeyword(name) or name.startswith("_")
            for name in names
        )
    ):
        return None
    if is_pandas and any(
        dataframe[name].dtype == object
        and _is_avro_bytes(fields[name])
        and not all(
            isinstance(v, (bytes, bytearray)) or v is None for v in dataframe[name]
        )
        for name in names
    ):
        # fastavro refuses a str for bytes, where pyarrow would encode it.
        return None
    complex_features = set(feature_group.get_complex_features())
    if is_pandas and any(
        dataframe[name].dtype == object
        and any(isinstance(v, np.ma.MaskedArray) for v in dataframe[name])
        for name in names
        if name in complex_features
    ):
        # pyarrow reads the data of a masked array and drops its mask, where the row loop's tolist() writes a masked element as null.
        return None
    try:
        if is_pandas:
            table = pa.Table.from_arrays(
                [
                    _pandas_column_to_arrow(dataframe[name], fields[name])
                    for name in names
                ],
                names=names,
            )
        else:
            table = dataframe.select(names).to_arrow()
    except (pa.ArrowException, TypeError, ValueError, OverflowError) as e:
        _logger.debug("Encoding the rows with fastavro: %s", e)
        return None
    if is_pandas and any(
        dataframe[name].dtype == object
        and not (
            pa.types.is_null(table.column(name).type)
            or (
                pa.types.is_string(table.column(name).type)
                and all(type(v) is str or v is None for v in dataframe[name])
            )
        )
        for name in feature_group.primary_key
        if name in table.column_names
    ):
        # The row loop keys a row with str() of the objects in the column, which pyarrow's values do not always spell back: datetimes with offsets, a date written to a date feature, or a str enum, whose str() is its name.
        return None
    if is_pandas and any(
        isinstance(dataframe[name].dtype, pd.CategoricalDtype)
        and not all(
            type(c) in (str, int, float, bool) for c in dataframe[name].dtype.categories
        )
        for name in feature_group.primary_key
    ):
        # The same for the categories of a categorical key, such as str enums.
        return None
    if any(
        pa.types.is_timestamp(_value_type(table.column(name).type))
        and _value_type(table.column(name).type).tz is not None
        for name in feature_group.primary_key
        if name in table.column_names
    ):
        # The row loop keys a row with str() of each timestamp, whose offset is what the column's own timezone implementation computes: pytz rounds historical offsets to the minute and knows no transitions after 2037.
        return None
    if is_pandas and any(
        dataframe[name].dtype == object and _arrow_map_type(fields[name]) is not None
        for name in table.column_names
        if name in complex_features
    ):
        # The map conversion takes the schema's types, so pyarrow coerces values fastavro refuses, such as bytes for a string or True for a double, and reads a list of pairs as a map.
        return None
    if is_pandas and any(
        dataframe[name].dtype == object
        and _has_exact_leaves(fields[name])
        and not _round_trips(dataframe[name], table.column(name))
        for name in table.column_names
        if name in complex_features
    ):
        # pyarrow coerces some values inside lists, structs and maps that fastavro refuses, such as a str in a nested bytes field or 1.9 in a map of longs.
        return None
    if any(_has_naive_nested_timestamp(field.type) for field in table.schema):
        # fastavro writes a datetime without a timezone in the client's local time, and the row loop leaves one inside an array or a struct as it is.
        return None
    if primary_key_only:
        # An absent complex feature is an error, as it is for `_encode_complex_features`, but a delete fills it with None.
        for name in feature_group.get_complex_features():
            if name not in table.column_names:
                table = table.append_column(name, pa.nulls(table.num_rows))
    return table


def _pandas_column_to_arrow(series: pd.Series, avro_type: Any) -> pa.Array:
    import pyarrow as pa

    # pandas 1.5 added ArrowDtype.
    arrow_dtype = getattr(pd, "ArrowDtype", None)
    if arrow_dtype is not None and isinstance(series.dtype, arrow_dtype):
        # Already Arrow. Taken through Python objects, its nulls become pd.NA, which pyarrow refuses for a list or a map.
        return pa.array(series.array)
    map_type = _arrow_map_type(avro_type)
    if map_type is not None:
        return pa.array(series.tolist(), type=map_type)
    if isinstance(series.dtype, pd.CategoricalDtype):
        # The row loop hands over a missing category as NaN, not as None.
        return pa.array(series.to_numpy(dtype=object), from_pandas=False)
    if series.dtype == object and _is_avro_date(avro_type):
        # fastavro writes the calendar date a datetime has in its own timezone, while pyarrow would
        # convert datetimes with different offsets to UTC first. A NaN fails the conversion, and the
        # row loop raises for it as before.
        return pa.array(
            [v.date() if isinstance(v, datetime) else v for v in series],
            type=pa.date32(),
            from_pandas=False,
        )
    if isinstance(series.dtype, np.dtype) and series.dtype.kind in "fO":
        # pyarrow reads NaN as null when converting from pandas, but the row loop hands fastavro a NaN, which it writes as one.
        return pa.array(series.to_numpy(), from_pandas=False)
    return pa.Array.from_pandas(series)


def _value_type(arrow_type: pa.DataType) -> pa.DataType:
    """The type of the values, through a dictionary encoding."""
    import pyarrow as pa

    return arrow_type.value_type if pa.types.is_dictionary(arrow_type) else arrow_type


def _has_exact_leaves(avro_type: Any) -> bool:
    """Whether a complex feature holds ints, longs or bytes somewhere, values pyarrow may coerce on the way in."""
    if isinstance(avro_type, list):
        return any(_has_exact_leaves(branch) for branch in avro_type)
    if isinstance(avro_type, str):
        return avro_type in ("int", "long", "bytes")
    if not isinstance(avro_type, dict):
        return False
    kind = avro_type.get("type")
    if kind == "record":
        return any(_has_exact_leaves(field["type"]) for field in avro_type["fields"])
    if kind == "array":
        return _has_exact_leaves(avro_type["items"])
    if kind == "map":
        return _has_exact_leaves(avro_type["values"])
    return _has_exact_leaves(kind)


def _round_trips(series: pd.Series, column: pa.ChunkedArray) -> bool:
    """Whether pyarrow kept every value of `series` as it was."""
    try:
        return bool(column.to_pylist() == series.tolist())
    except (TypeError, ValueError):
        # A numpy array among the values, whose comparison has no single truth value.
        return False


def _is_avro_bytes(avro_type: Any) -> bool:
    branches = avro_type if isinstance(avro_type, list) else [avro_type]
    return any(
        branch == "bytes"
        or (
            isinstance(branch, dict)
            and branch.get("type") == "bytes"
            and "logicalType" not in branch
        )
        for branch in branches
    )


def _has_naive_nested_timestamp(arrow_type: pa.DataType, nested: bool = False) -> bool:
    import pyarrow as pa

    if pa.types.is_timestamp(arrow_type):
        return nested and arrow_type.tz is None
    if pa.types.is_map(arrow_type):
        return _has_naive_nested_timestamp(
            arrow_type.key_type, True
        ) or _has_naive_nested_timestamp(arrow_type.item_type, True)
    if (
        pa.types.is_list(arrow_type)
        or pa.types.is_large_list(arrow_type)
        or pa.types.is_fixed_size_list(arrow_type)
    ):
        return _has_naive_nested_timestamp(arrow_type.value_type, True)
    if pa.types.is_struct(arrow_type):
        return any(
            _has_naive_nested_timestamp(field.type, True) for field in arrow_type
        )
    return False


def _is_avro_date(avro_type: Any) -> bool:
    branches = avro_type if isinstance(avro_type, list) else [avro_type]
    return any(
        isinstance(branch, dict) and branch.get("logicalType") == "date"
        for branch in branches
    )


def _arrow_map_type(avro_type: Any) -> pa.DataType | None:
    """The Arrow type of a map feature with primitive values, which pyarrow would infer from Python dicts as a struct."""
    import pyarrow as pa

    def non_null(branches):
        if isinstance(branches, list) and len(branches) == 2 and "null" in branches:
            return branches[1 - branches.index("null")]
        return branches

    map_schema = non_null(avro_type)
    if not isinstance(map_schema, dict) or map_schema.get("type") != "map":
        return None
    values = non_null(map_schema["values"])
    value_type = {
        "boolean": pa.bool_(),
        "int": pa.int32(),
        "long": pa.int64(),
        "float": pa.float32(),
        "double": pa.float64(),
        "string": pa.string(),
        "bytes": pa.binary(),
    }.get(values if isinstance(values, str) else None)
    return None if value_type is None else pa.map_(pa.string(), value_type)


# endregion


def _get_kafka_config(
    feature_store_id: int,
    write_options: dict[str, Any] | None = None,
    engine: Literal["spark", "confluent"] = "confluent",
) -> dict[str, Any]:
    if write_options is None:
        write_options = {}
    external = client._is_external() and not write_options.get("internal_kafka", False)

    storage_connector = (
        storage_connector_api.StorageConnectorApi()._get_kafka_connector(
            feature_store_id, external
        )
    )

    if engine == "spark":
        config = storage_connector.spark_options()
        # A 4 MiB buffer drains well inside a 600 s delivery timeout under a throttle, so a throttled
        # task waits instead of failing its batch (HABLE-445). Write options still override both.
        set_ = {**config, **write_options}
        # The Java producer refuses a record larger than buffer.memory, so the buffer holds the
        # largest request and the largest batch the options allow.
        config["kafka.buffer.memory"] = str(
            max(
                4194304,
                int(set_.get("kafka.max.request.size", 1048576)) + 65536,
                int(set_.get("kafka.batch.size", 16384)),
            )
        )
        # delivery.timeout.ms must be at least linger.ms plus request.timeout.ms: a caller who sets
        # either keeps the Java producer's own default, which it raises to their sum when it is less.
        if not any(k in set_ for k in ("kafka.request.timeout.ms", "kafka.linger.ms")):
            config["kafka.delivery.timeout.ms"] = "600000"
        config.update(write_options)
    elif engine == "confluent":
        config = storage_connector.confluent_options()
        config.update(write_options.get("kafka_producer_config", {}))
    return config


@_uses_confluent_kafka
def _build_ack_callback_and_optional_progress_bar(
    n_rows: int, is_multi_part_insert: bool, offline_write_options: dict[str, Any]
) -> tuple[Callable, tqdm | None]:
    if not is_multi_part_insert:
        if n_rows is None:
            bar_format = "{desc}: {n_fmt} Rows | Elapsed Time: {elapsed}"
        else:
            bar_format = (
                "{desc}: {percentage:.2f}% |{bar}| Rows {n_fmt}/{total_fmt} | "
                "Elapsed Time: {elapsed} | Remaining Time: {remaining}"
            )
        progress_bar = tqdm(
            total=n_rows,
            bar_format=bar_format,
            desc="Uploading Dataframe",
            mininterval=1,
        )
    else:
        progress_bar = None

    def acked(err: KafkaError | None, msg: Any) -> None:
        if err is not None:
            if offline_write_options.get("debug_kafka", False):
                print(f"Failed to deliver message: {str(msg)}: {str(err)}")
            if progress_bar is not None:
                progress_bar.colour = "RED"
            raise _delivery_error(err, msg)
        # update progress bar for each msg
        if not is_multi_part_insert:
            progress_bar.update()

    return acked, progress_bar


def _delivery_error(err: KafkaError, msg: Any) -> FeatureStoreException:
    """Build the exception raised when Kafka fails to deliver a produced row.

    Any delivery error means the row never reached the topic, so the online feature store will
    never ingest it.
    Reporting it is what keeps a partially delivered insert from looking like a successful one.

    `confluent_kafka.KafkaError` is an odd type to raise: CPython accepts it as the operand of
    `raise`, yet it does not subclass `BaseException`, so `except Exception` never matches it and
    only an explicit `except KafkaError` would.
    Raising it directly would therefore slip past a caller's error handling, so it is wrapped in a
    `KafkaException` cause, which is an ordinary exception and keeps the original error code
    reachable for callers that need to branch on it.
    """
    location = ""
    # The message handle may be unusable; the error itself is still worth reporting.
    with contextlib.suppress(AttributeError, TypeError):
        location = f" to topic '{msg.topic()}' partition {msg.partition()}"

    hint = ""
    if err.code() in (KafkaError.MSG_SIZE_TOO_LARGE, KafkaError.RECORD_LIST_TOO_LARGE):
        hint = (
            " The row exceeds the maximum message size accepted by the broker."
            " Reduce the size of the row's values, or raise the topic's 'max.message.bytes'"
            " together with the producer's 'message.max.bytes'"
            " (via the 'kafka_producer_config' write option)."
        )

    exception = FeatureStoreException(
        f"Failed to deliver row{location}: {err!s}.{hint}"
        " The insert is incomplete - this row was not written to the online feature store."
    )
    exception.__cause__ = KafkaException(err)
    return exception
