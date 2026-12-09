r"""Time `PythonEngine._write_dataframe_kafka` with and without hopsworks-native against a Kafka broker.

Only the REST lookups of the write (Kafka config, headers, online ingestion) are stubbed; the
producer is the real confluent-kafka one. Start a broker, then from the repository root:

    docker run -d --name bench-kafka -p 39092:9092 -e KAFKA_NODE_ID=1 \
      -e KAFKA_PROCESS_ROLES=broker,controller -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
      -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
      -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:39092 \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
      -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
      apache/kafka:4.1.0
    python/.venv/bin/python rust/bench_kafka_insert.py --bootstrap 127.0.0.1:39092 --verify

With `--verify`, the records of both writes are read back and compared.
"""

from __future__ import annotations

import argparse
import collections
import json
import os
import statistics
import time
import uuid

import hopsworks_common
import numpy as np
import pandas as pd
import polars as pl
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from hsfs import feature, feature_group
from hsfs.core import kafka_engine
from hsfs.engine import python


TIMESTAMP = {"type": "long", "logicalType": "timestamp-micros"}
HEADERS = {"projectId": b"119", "featureGroupId": b"1", "subjectId": b"7"}


def make_feature_group(fields, primary_key, complex_types=None):
    complex_types = complex_types or {}
    fg = feature_group.FeatureGroup(
        name="bench",
        version=1,
        featurestore_id=1,
        primary_key=primary_key,
        partition_key=[],
        event_time="ts",
        features=[feature.Feature(n, complex_types.get(n, "string")) for n in fields],
        online_enabled=True,
    )
    fg._subject = {
        "id": 7,
        "schema": json.dumps(
            {
                "type": "record",
                "name": "bench_1",
                "namespace": "bench_featurestore.db",
                "fields": [{"name": n, "type": ["null", t]} for n, t in fields.items()],
            }
        ),
    }
    return fg


def transactions(rows, polars=False):
    rng = np.random.default_rng(7)
    data = {
        # One row in ten repeats a primary key, so the offline-row headers are exercised too.
        "id": np.arange(rows, dtype="int64") % max(1, rows - rows // 10),
        "ts": pd.Timestamp("2026-01-01")
        + pd.to_timedelta(rng.integers(0, 10**9, rows), unit="s"),
        "category": rng.choice(["food", "travel", "fuel", "rent", "games"], rows),
        "cc_num": [f"4{n:015d}" for n in rng.integers(0, 10**15, rows)],
        "fraud": rng.random(rows) < 0.01,
        "count": rng.integers(0, 1000, rows).astype("int32"),
    }
    for i in range(10):
        data[f"amount_{i}"] = rng.normal(100, 30, rows)
    fields = {
        "id": "long",
        "ts": TIMESTAMP,
        "category": "string",
        "cc_num": "string",
        "fraud": "boolean",
        "count": "int",
        **{f"amount_{i}": "double" for i in range(10)},
    }
    df = pd.DataFrame(data)
    return (pl.from_pandas(df) if polars else df), make_feature_group(fields, ["id"])


def embeddings(rows, dim=32):
    rng = np.random.default_rng(11)
    df = pd.DataFrame(
        {
            "id": np.arange(rows, dtype="int64"),
            "ts": pd.Timestamp("2026-01-01")
            + pd.to_timedelta(np.arange(rows), unit="s"),
            "embedding": list(rng.random((rows, dim))),
        }
    )
    fields = {
        "id": "long",
        "ts": TIMESTAMP,
        "embedding": {"type": "array", "items": ["null", "double"]},
    }
    return df, make_feature_group(fields, ["id"], {"embedding": "array<double>"})


def create_topic(bootstrap, topic):
    # Hopsworks creates a feature group's topic with the feature group, long before an insert.
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for future in admin.create_topics(
        [NewTopic(topic, num_partitions=3, replication_factor=1)]
    ).values():
        future.result()
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        partitions = admin.list_topics(topic, timeout=5).topics[topic].partitions
        if len(partitions) == 3 and all(p.leader >= 0 for p in partitions.values()):
            time.sleep(1)
            return
        time.sleep(0.1)
    raise TimeoutError(f"partitions of {topic} have no leader")


def write(fg, df, bootstrap, native):
    if native:
        os.environ.pop("HOPSWORKS_DISABLE_NATIVE", None)
    else:
        os.environ["HOPSWORKS_DISABLE_NATIVE"] = "1"
    kafka_engine._get_kafka_config = lambda *args, **kwargs: {
        "bootstrap.servers": bootstrap
    }
    kafka_engine._get_headers = lambda *args, **kwargs: dict(HEADERS)
    kafka_engine._wait_for_online_ingestion = lambda *args, **kwargs: None
    start = time.perf_counter()
    python.Engine()._write_dataframe_kafka(fg, df, {}, None)
    return time.perf_counter() - start


def consume_all(bootstrap, topic):
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"verify-{uuid.uuid4()}",
            "enable.auto.commit": False,
        }
    )
    metadata = consumer.list_topics(topic, timeout=10).topics[topic]
    partitions = [TopicPartition(topic, p, 0) for p in metadata.partitions]
    expected = sum(consumer.get_watermark_offsets(p)[1] for p in partitions)
    consumer.assign(partitions)
    records = collections.Counter()
    seen = 0
    while seen < expected:
        for message in consumer.consume(10_000, timeout=5):
            if message.error():
                raise RuntimeError(message.error())
            headers = tuple(sorted((k, bytes(v)) for k, v in message.headers() or []))
            records[(message.partition(), message.key(), message.value(), headers)] += 1
            seen += 1
    consumer.close()
    return records


def run(name, make, rows, bootstrap, repeats, verify):
    timings = {"fastavro": [], "native": []}
    topics = {}
    for attempt in range(repeats):
        for side in timings:
            df, fg = make(rows)
            fg._online_topic_name = f"bench_{side}_{attempt}_{uuid.uuid4().hex[:8]}"
            topics[side] = fg._online_topic_name
            create_topic(bootstrap, fg._online_topic_name)
            timings[side].append(write(fg, df, bootstrap, native=side == "native"))
    fastavro, native = (statistics.median(timings[s]) for s in ("fastavro", "native"))
    print(
        f"{name:<28} rows={rows:>9,}  fastavro={fastavro:6.2f}s ({rows / fastavro:>8,.0f}/s)  "
        f"native={native:6.2f}s ({rows / native:>9,.0f}/s)  speedup={fastavro / native:4.1f}x",
        flush=True,
    )
    if verify:
        same = consume_all(bootstrap, topics["fastavro"]) == consume_all(
            bootstrap, topics["native"]
        )
        print(f"{name:<28} identical records (partition, key, value, headers): {same}")
        if not same:
            raise SystemExit(f"{name}: records differ")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="127.0.0.1:39092")
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    hopsworks_common.connection._hsfs_engine_type = "python"
    run(
        "transactions (pandas)",
        transactions,
        args.rows,
        args.bootstrap,
        args.repeats,
        args.verify,
    )
    run(
        "transactions (polars)",
        lambda rows: transactions(rows, polars=True),
        args.rows,
        args.bootstrap,
        args.repeats,
        args.verify,
    )
    run(
        "embedding dim 32 (pandas)",
        embeddings,
        args.rows // 5,
        args.bootstrap,
        args.repeats,
        args.verify,
    )


if __name__ == "__main__":
    main()
