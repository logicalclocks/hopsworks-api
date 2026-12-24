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
import importlib
import io
import json
import time
from datetime import datetime, timezone

import pytest
from hopsworks_common.client.exceptions import FeatureStoreException
from hopsworks_common.core import constants
from hsfs import feature_group, storage_connector
from hsfs.core import kafka_engine, online_ingestion


if constants.HAS_CONFLUENT_KAFKA:
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import PartitionMetadata, TopicMetadata


@pytest.fixture
def _restore_avro_flags():
    """Put back the avro flags a test changes and the kafka_engine it reloads with them."""
    saved = constants.HAS_AVRO, constants.HAS_FAST_AVRO
    yield
    constants.HAS_AVRO, constants.HAS_FAST_AVRO = saved
    importlib.reload(kafka_engine)


class TestKafkaEngine:
    def test_kafka_produce(self, mocker):
        # Arrange
        producer = mocker.Mock()

        # Act
        kafka_engine._kafka_produce(
            producer=producer,
            topic_name="test_topic",
            headers={},
            key=None,
            encoded_row=None,
            acked=None,
            debug_kafka=False,
        )

        # Assert
        assert producer.produce.call_count == 1
        assert producer.poll.call_count == 1

    def test_kafka_produce_buffer_error(self, mocker):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_print = mocker.patch("builtins.print")

        producer = mocker.MagicMock()
        producer.__len__.return_value = 1
        producer.poll.return_value = 1
        producer.produce.side_effect = [BufferError("test_error"), None]
        # Act
        kafka_engine._kafka_produce(
            producer=producer,
            topic_name="test_topic",
            headers={},
            key=None,
            encoded_row=None,
            acked=None,
            debug_kafka=True,
        )

        # Assert
        assert producer.produce.call_count == 2
        assert producer.poll.call_count == 2
        assert mock_print.call_count == 1
        assert mock_print.call_args[0][0] == "Caught: test_error"

    def test_kafka_produce_buffer_error_empty_queue(self, mocker):
        # Arrange: the queue refuses the row while nothing is queued, so it never takes it
        producer = mocker.MagicMock()
        producer.__len__.return_value = 0
        producer.produce.side_effect = BufferError("Local: Queue full")

        # Act, Assert
        with pytest.raises(
            FeatureStoreException, match="a row of 3 bytes: the queue is empty"
        ):
            kafka_engine._kafka_produce(
                producer=producer,
                topic_name="test_topic",
                headers={},
                key=None,
                encoded_row=b"abc",
                acked=None,
            )
        assert producer.produce.call_count == 1

    @pytest.mark.parametrize("name", ["message.timeout.ms", "delivery.timeout.ms"])
    def test_kafka_produce_buffer_error_stalled(self, mocker, name):
        # Arrange: rows are queued and none is delivered; the caller's timeout, under either name,
        # bounds the wait
        producer = mocker.MagicMock()
        producer.__len__.return_value = 5
        producer.produce.side_effect = BufferError("Local: Queue full")
        producer.poll.side_effect = lambda timeout: time.sleep(0.01)

        # Act, Assert
        with pytest.raises(
            FeatureStoreException, match="the queue did not drain for 0.005 s"
        ):
            kafka_engine._kafka_produce(
                producer=producer,
                topic_name="test_topic",
                headers={},
                key=None,
                encoded_row=b"abc",
                acked=None,
                producer_config={name: 5},
            )

    def test_kafka_produce_buffer_error_no_timeout_waits(self, mocker):
        # Arrange: a caller's message timeout of 0 (none) never gives up on a full queue; the clock
        # jumps a day between the two tries
        mocker.patch.object(kafka_engine.time, "monotonic", side_effect=[0.0, 86400.0])
        producer = mocker.MagicMock()
        producer.__len__.return_value = 5
        producer.produce.side_effect = [
            BufferError("Local: Queue full"),
            BufferError("Local: Queue full"),
            None,
        ]

        # Act
        kafka_engine._kafka_produce(
            producer=producer,
            topic_name="test_topic",
            headers={},
            key=None,
            encoded_row=b"abc",
            acked=None,
            producer_config={"message.timeout.ms": 0},
        )

        # Assert
        assert producer.produce.call_count == 3

    @pytest.mark.parametrize(
        ("producer_config", "expected"),
        [
            (None, 600),
            ({}, 600),
            ({"message.timeout.ms": 1000}, 1),
            ({"delivery.timeout.ms": "2000"}, 2),
            # librdkafka reads the two names as one setting, the one set last winning
            ({"delivery.timeout.ms": 2000, "message.timeout.ms": 3000}, 3),
            ({"message.timeout.ms": 3000, "delivery.timeout.ms": 2000}, 2),
            ({"message.timeout.ms": 0}, None),
        ],
    )
    def test_queue_stall_s(self, producer_config, expected):
        assert kafka_engine._queue_stall_s(producer_config) == expected

    def test_producer_queue_bounds_defaults(self):
        # Act
        config = kafka_engine._producer_queue_bounds({"bootstrap.servers": "b:9092"})

        # Assert
        assert config == {
            "bootstrap.servers": "b:9092",
            "message.timeout.ms": 600000,
            "queue.buffering.max.kbytes": 4096,
            "queue.buffering.max.messages": 10000,
        }

    def test_producer_queue_bounds_keep_caller_values(self):
        # Act
        config = kafka_engine._producer_queue_bounds(
            {
                "message.timeout.ms": 1000,
                "queue.buffering.max.kbytes": 10,
                "queue.buffering.max.messages": 5,
            }
        )

        # Assert
        assert config["message.timeout.ms"] == 1000
        assert config["queue.buffering.max.kbytes"] == 10
        assert config["queue.buffering.max.messages"] == 5

    def test_producer_queue_bounds_keep_caller_delivery_timeout(self):
        # Act: librdkafka's alias of message.timeout.ms is the caller's timeout too
        config = kafka_engine._producer_queue_bounds({"delivery.timeout.ms": 2000})

        # Assert: no second name, which would win over the caller's
        assert config["delivery.timeout.ms"] == 2000
        assert "message.timeout.ms" not in config

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="needs confluent-kafka"
    )
    @pytest.mark.parametrize("native", [False, True])
    def test_init_kafka_producer_applies_queue_bounds(self, mocker, native):
        # Arrange: the producer built by the write, native or confluent-kafka's, gets the bounds
        mocker.patch.object(
            kafka_engine,
            "_get_kafka_config",
            return_value={"bootstrap.servers": "b:9092"},
        )
        made = {}
        mocker.patch.object(
            kafka_engine,
            "_native_producer",
            side_effect=lambda config, topic: (
                made.setdefault("native", config) if native else None
            ),
        )
        mocker.patch.object(
            kafka_engine,
            "Producer",
            side_effect=lambda config: made.setdefault("confluent", config),
        )

        # Act
        kafka_engine._init_kafka_producer(1, {}, topic_name="t")

        # Assert
        assert made == {
            ("native" if native else "confluent"): {
                "bootstrap.servers": "b:9092",
                "message.timeout.ms": 600000,
                "queue.buffering.max.kbytes": 4096,
                "queue.buffering.max.messages": 10000,
            }
        }

    def test_producer_queue_bounds_fit_the_largest_row(self):
        # Act: a raised message.max.bytes grows the queue, so its largest row fits an empty queue
        config = kafka_engine._producer_queue_bounds({"message.max.bytes": 10485760})

        # Assert: (10485760 + 65536) / 1024
        assert config["queue.buffering.max.kbytes"] == 10304

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="needs confluent-kafka"
    )
    def test_producer_queue_bounds_real_producer(self):
        # A real producer whose broker is a closed local port: nothing is ever delivered.
        from confluent_kafka import Producer

        # Above 4 MiB, so the queue's size comes from message.max.bytes, not the 4096 KiB floor.
        max_bytes = 8 * 1024 * 1024
        config = kafka_engine._producer_queue_bounds(
            {"bootstrap.servers": "127.0.0.1:1", "message.max.bytes": max_bytes}
        )
        assert config["queue.buffering.max.kbytes"] > 4096
        producer = Producer(config)
        try:
            # The largest row librdkafka accepts fits an empty queue: produce() raises no BufferError.
            producer.produce("t", value=b"x" * (max_bytes - 1024))
            # A row above message.max.bytes is refused at once with its size error, not BufferError.
            with pytest.raises(KafkaException) as e:
                producer.produce("t", value=b"x" * (max_bytes + 1))
            assert e.value.args[0].code() == KafkaError.MSG_SIZE_TOO_LARGE
        finally:
            producer.purge()

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="needs confluent-kafka"
    )
    def test_kafka_produce_real_producer_stalled(self, mocker):
        # A real producer with no broker: its queue fills, nothing is delivered, and the row is
        # refused with the bound instead of the loop running forever. The bound given (2 s) is
        # shorter than the producer's own timeout, so the queued rows are still there.
        from confluent_kafka import Producer

        producer = Producer(
            kafka_engine._producer_queue_bounds(
                {"bootstrap.servers": "127.0.0.1:1", "queue.buffering.max.messages": 3}
            )
        )
        try:
            for _ in range(3):
                producer.produce("t", value=b"row")
            start = time.monotonic()
            with pytest.raises(FeatureStoreException, match="the queue did not drain"):
                kafka_engine._kafka_produce(
                    producer=producer,
                    topic_name="t",
                    headers={},
                    key=None,
                    encoded_row=b"row",
                    acked=None,
                    producer_config={"message.timeout.ms": 2000},
                )
            assert time.monotonic() - start < 30
        finally:
            producer.purge()

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="needs confluent-kafka"
    )
    def test_kafka_produce_real_producer_row_larger_than_empty_queue(self):
        # A real producer whose whole queue (1 KiB) is smaller than the row, within message.max.bytes:
        # the empty queue never takes it, and the write fails at once.
        from confluent_kafka import Producer

        producer = Producer(
            kafka_engine._producer_queue_bounds(
                {"bootstrap.servers": "127.0.0.1:1", "queue.buffering.max.kbytes": 1}
            )
        )
        try:
            with pytest.raises(
                FeatureStoreException, match="a row of 4096 bytes: the queue is empty"
            ):
                kafka_engine._kafka_produce(
                    producer=producer,
                    topic_name="t",
                    headers={},
                    key=None,
                    encoded_row=b"x" * 4096,
                    acked=None,
                )
        finally:
            producer.purge()

    def test_get_kafka_config_consumer_has_no_producer_bounds(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hsfs.engine._get_instance")
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json = backend_fixtures["storage_connector"]["get_kafka"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc
        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._write_pem.return_value = ("ca", "cert", "key")

        # Act
        config = kafka_engine._get_kafka_config(1, {})

        # Assert: the bounds belong to the producer only (`_init_kafka_producer`). A guard: the
        # consumer config never had them, and this keeps a later change from adding them there.
        assert "queue.buffering.max.kbytes" not in config
        assert "message.timeout.ms" not in config

    def test_spark_get_kafka_config_user_overrides_bounds(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = "f"
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mocker.patch("hopsworks_common.client._is_external", return_value=False)

        # Act
        config = kafka_engine._get_kafka_config(
            1,
            write_options={
                "kafka.buffer.memory": "1",
                "kafka.delivery.timeout.ms": "2",
            },
            engine="spark",
        )

        # Assert
        assert config["kafka.buffer.memory"] == "1"
        assert config["kafka.delivery.timeout.ms"] == "2"

    @pytest.mark.parametrize(
        ("write_options", "buffer", "delivery"),
        [
            ({}, "4194304", "600000"),
            # The Java producer refuses a record larger than buffer.memory: the buffer holds the largest
            # request and the largest batch the options allow.
            ({"kafka.max.request.size": "8388608"}, str(8388608 + 65536), "600000"),
            ({"kafka.batch.size": "10485760"}, "10485760", "600000"),
            # delivery.timeout.ms below linger.ms plus request.timeout.ms is a ConfigException, so a
            # caller who sets either keeps the producer's own default.
            ({"kafka.request.timeout.ms": "900000"}, "4194304", None),
            ({"kafka.linger.ms": "5"}, "4194304", None),
        ],
    )
    def test_spark_get_kafka_config_bounds_follow_options(
        self, mocker, backend_fixtures, write_options, buffer, delivery
    ):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = "f"
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"
        mocker.patch("hopsworks_common.client._is_external", return_value=False)

        # Act
        config = kafka_engine._get_kafka_config(
            1, write_options=dict(write_options), engine="spark"
        )

        # Assert
        assert config["kafka.buffer.memory"] == buffer
        assert config.get("kafka.delivery.timeout.ms") == delivery

    def test_encode_complex_features(self):
        # Arrange
        def test_utf(value, bytes_io):
            bytes_io.write(bytes(value, "utf-8"))

        # Act
        result = kafka_engine._encode_complex_features(
            feature_writers={"one": test_utf, "two": test_utf},
            row={"one": "1", "two": "2"},
        )

        # Assert
        assert len(result) == 2
        assert result == {"one": b"1", "two": b"2"}

    @pytest.mark.usefixtures("_restore_avro_flags")
    def test_get_encoder_func(self, mocker):
        # Arrange
        mock_json_loads = mocker.patch("json.loads")
        mock_avro_schema_parse = mocker.patch("avro.schema.parse")
        constants.HAS_AVRO = True
        constants.HAS_FAST_AVRO = False
        importlib.reload(kafka_engine)

        # Act
        result = kafka_engine._get_encoder_func(
            writer_schema='{"type" : "record",'
            '"namespace" : "Tutorialspoint",'
            '"name" : "Employee",'
            '"fields" : [{ "name" : "Name" , "type" : "string" },'
            '{ "name" : "Age" , "type" : "int" }]}'
        )

        # Assert
        assert result is not None
        assert mock_json_loads.call_count == 0
        assert mock_avro_schema_parse.call_count == 1

    @pytest.mark.usefixtures("_restore_avro_flags")
    def test_get_encoder_func_fast(self, mocker):
        # Arrange
        mock_avro_schema_parse = mocker.patch("avro.schema.parse")
        mock_json_loads = mocker.patch(
            "json.loads",
            return_value={
                "type": "record",
                "namespace": "Tutorialspoint",
                "name": "Employee",
                "fields": [
                    {"name": "Name", "type": "string"},
                    {"name": "Age", "type": "int"},
                ],
            },
        )
        constants.HAS_AVRO = False
        constants.HAS_FAST_AVRO = True
        importlib.reload(kafka_engine)

        # Act
        result = kafka_engine._get_encoder_func(
            writer_schema='{"type" : "record",'
            '"namespace" : "Tutorialspoint",'
            '"name" : "Employee",'
            '"fields" : [{ "name" : "Name" , "type" : "string" },'
            '{ "name" : "Age" , "type" : "int" }]}'
        )

        # Assert
        assert result is not None
        assert mock_json_loads.call_count == 1
        assert mock_avro_schema_parse.call_count == 0

    def test_get_kafka_config(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_instance")
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )

        json = backend_fixtures["storage_connector"]["get_kafka"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._write_pem.return_value = (
            "test_ssl_ca_location",
            "test_ssl_certificate_location",
            "test_ssl_key_location",
        )

        # Act
        result = kafka_engine._get_kafka_config(
            1,
            write_options={
                "kafka_producer_config": {"test_name_1": "test_value_1"},
            },
        )

        # Assert
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_args[0][1]
            is False
        )
        assert result == {
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.ca.location": "test_ssl_ca_location",
            "ssl.certificate.location": "test_ssl_certificate_location",
            "ssl.key.location": "test_ssl_key_location",
            "test_name_1": "test_value_1",
        }

    def test_get_kafka_config_external_client(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_instance")
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )

        json = backend_fixtures["storage_connector"]["get_kafka"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        mocker.patch("hopsworks_common.client._is_external", return_value=True)
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._write_pem.return_value = (
            "test_ssl_ca_location",
            "test_ssl_certificate_location",
            "test_ssl_key_location",
        )

        # Act
        result = kafka_engine._get_kafka_config(
            1,
            write_options={
                "kafka_producer_config": {"test_name_1": "test_value_1"},
            },
        )

        # Assert
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_args[0][1]
            is True
        )
        assert result == {
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.ca.location": "test_ssl_ca_location",
            "ssl.certificate.location": "test_ssl_certificate_location",
            "ssl.key.location": "test_ssl_key_location",
            "test_name_1": "test_value_1",
        }

    def test_get_kafka_config_internal_kafka(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hsfs.engine._get_instance")
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )

        json = backend_fixtures["storage_connector"]["get_kafka"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._write_pem.return_value = (
            "test_ssl_ca_location",
            "test_ssl_certificate_location",
            "test_ssl_key_location",
        )

        # Act
        result = kafka_engine._get_kafka_config(
            1,
            write_options={
                "kafka_producer_config": {"test_name_1": "test_value_1"},
                "internal_kafka": True,
            },
        )

        # Assert
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_args[0][1]
            is False
        )
        assert result == {
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.ca.location": "test_ssl_ca_location",
            "ssl.certificate.location": "test_ssl_certificate_location",
            "ssl.key.location": "test_ssl_key_location",
            "test_name_1": "test_value_1",
        }

    def test_get_kafka_config_external_client_internal_kafka(
        self, mocker, backend_fixtures
    ):
        # Arrange
        mocker.patch("hsfs.engine._get_instance")
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )

        json = backend_fixtures["storage_connector"]["get_kafka"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc

        mocker.patch("hopsworks_common.client._is_external", return_value=True)

        mock_client = mocker.patch("hopsworks_common.client._get_instance")
        mock_client.return_value._write_pem.return_value = (
            "test_ssl_ca_location",
            "test_ssl_certificate_location",
            "test_ssl_key_location",
        )

        # Act
        result = kafka_engine._get_kafka_config(
            1,
            write_options={
                "kafka_producer_config": {"test_name_1": "test_value_1"},
                "internal_kafka": True,
            },
        )

        # Assert
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_args[0][1]
            is False
        )
        assert result == {
            "bootstrap.servers": "test_bootstrap_servers",
            "security.protocol": "test_security_protocol",
            "ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "ssl.ca.location": "test_ssl_ca_location",
            "ssl.certificate.location": "test_ssl_certificate_location",
            "ssl.key.location": "test_ssl_key_location",
            "test_name_1": "test_value_1",
        }

    def test_kafka_get_offsets_high(self, mocker):
        # Arrange
        feature_store_id = 99
        topic_name = "test_topic"
        partition_metadata = PartitionMetadata()
        partition_metadata.id = 0
        topic_metadata = TopicMetadata()
        topic_metadata.partitions = {partition_metadata.id: partition_metadata}
        topic_mock = mocker.MagicMock()

        # return no topics and one commit, so it should start the job with the extra arg
        topic_mock.topics = {topic_name: topic_metadata}

        consumer = mocker.MagicMock()
        consumer.list_topics = mocker.MagicMock(return_value=topic_mock)
        consumer.get_watermark_offsets = mocker.MagicMock(return_value=(0, 11))
        mocker.patch(
            "hsfs.core.kafka_engine._init_kafka_consumer",
            return_value=consumer,
        )

        # Act
        result = kafka_engine._kafka_get_offsets(
            topic_name=topic_name,
            feature_store_id=feature_store_id,
            offline_write_options={},
            high=True,
        )

        # Assert
        assert result == f"{topic_name},0:11"

    def test_kafka_get_offsets_low(self, mocker):
        # Arrange
        feature_store_id = 99
        topic_name = "test_topic"
        partition_metadata = PartitionMetadata()
        partition_metadata.id = 0
        topic_metadata = TopicMetadata()
        topic_metadata.partitions = {partition_metadata.id: partition_metadata}
        topic_mock = mocker.MagicMock()

        # return no topics and one commit, so it should start the job with the extra arg
        topic_mock.topics = {topic_name: topic_metadata}

        consumer = mocker.MagicMock()
        consumer.list_topics = mocker.MagicMock(return_value=topic_mock)
        consumer.get_watermark_offsets = mocker.MagicMock(return_value=(0, 11))
        mocker.patch(
            "hsfs.core.kafka_engine._init_kafka_consumer",
            return_value=consumer,
        )

        # Act
        result = kafka_engine._kafka_get_offsets(
            feature_store_id=feature_store_id,
            topic_name=topic_name,
            offline_write_options={},
            high=False,
        )

        # Assert
        assert result == f"{topic_name},0:0"

    @staticmethod
    def _patch_time(mocker, monotonic=time.monotonic):
        # kafka_engine's own name for time: patching time.sleep or time.monotonic would replace them for
        # every thread in the process, and a thread that calls them meanwhile skews these counts and clocks.
        mock_time = mocker.patch("hsfs.core.kafka_engine.time")
        mock_time.monotonic.side_effect = monotonic
        return mock_time

    def _single_partition_consumer(self, mocker, get_watermark_offsets):
        partition_metadata = PartitionMetadata()
        partition_metadata.id = 0
        topic_metadata = TopicMetadata()
        topic_metadata.partitions = {partition_metadata.id: partition_metadata}
        topic_mock = mocker.MagicMock()
        topic_mock.topics = {"test_topic": topic_metadata}

        consumer = mocker.MagicMock()
        consumer.list_topics = mocker.MagicMock(return_value=topic_mock)
        consumer.get_watermark_offsets = get_watermark_offsets
        mocker.patch(
            "hsfs.core.kafka_engine._init_kafka_consumer",
            return_value=consumer,
        )
        return consumer

    def test_kafka_get_offsets_retries_a_partition_whose_leader_is_not_serving_yet(
        self, mocker
    ):
        # Arrange: a topic created a moment ago, whose broker has not loaded partition 0 yet
        sleep = self._patch_time(mocker).sleep
        get_watermark_offsets = mocker.MagicMock(
            side_effect=[
                KafkaException(KafkaError(KafkaError.NOT_LEADER_FOR_PARTITION)),
                KafkaException(KafkaError(KafkaError.LEADER_NOT_AVAILABLE)),
                (0, 11),
            ]
        )
        consumer = self._single_partition_consumer(mocker, get_watermark_offsets)

        # Act
        result = kafka_engine._kafka_get_offsets(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            high=True,
        )

        # Assert
        assert result == "test_topic,0:11"
        assert get_watermark_offsets.call_count == 3
        assert sleep.call_count == 2
        consumer.close.assert_called_once()

    def test_kafka_get_offsets_does_not_retry_other_errors(self, mocker):
        # Arrange
        sleep = self._patch_time(mocker).sleep
        get_watermark_offsets = mocker.MagicMock(
            side_effect=KafkaException(
                KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED)
            )
        )
        consumer = self._single_partition_consumer(mocker, get_watermark_offsets)

        # Act
        with pytest.raises(KafkaException):
            kafka_engine._kafka_get_offsets(
                topic_name="test_topic",
                feature_store_id=99,
                offline_write_options={},
                high=True,
            )

        # Assert
        assert get_watermark_offsets.call_count == 1
        sleep.assert_not_called()
        consumer.close.assert_called_once()

    def test_kafka_get_offsets_gives_up_on_a_leader_that_never_serves(self, mocker):
        # Arrange: a clock that moves a second per reading, against a two second timeout
        clock = iter(range(100))
        self._patch_time(mocker, monotonic=lambda: next(clock))
        get_watermark_offsets = mocker.MagicMock(
            side_effect=KafkaException(KafkaError(KafkaError.NOT_LEADER_FOR_PARTITION))
        )
        consumer = self._single_partition_consumer(mocker, get_watermark_offsets)

        # Act
        with pytest.raises(KafkaException):
            kafka_engine._kafka_get_offsets(
                topic_name="test_topic",
                feature_store_id=99,
                offline_write_options={"kafka_timeout": 2},
                high=True,
            )

        # Assert
        assert get_watermark_offsets.call_count == 2
        consumer.close.assert_called_once()

    def test_kafka_get_offsets_for_times_retries_a_partition_whose_leader_is_not_serving_yet(
        self, mocker
    ):
        # Arrange
        self._patch_time(mocker)
        consumer = self._offsets_for_times_consumer(
            mocker, partitions={0: (0, 11)}, results={0: (5, None)}
        )
        consumer.get_watermark_offsets.side_effect = [
            KafkaException(KafkaError(KafkaError.NOT_LEADER_FOR_PARTITION)),
            (0, 11),
            (0, 11),
        ]

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1000,
        )

        # Assert
        assert result == "test_topic,0:5"
        assert consumer.get_watermark_offsets.call_count == 3

    def _offsets_for_times_consumer(self, mocker, partitions, results):
        """A consumer over `partitions` whose offsets_for_times answers with `results`.

        `results` maps a partition id to the (offset, error) pair the lookup returns, and
        `partitions` maps it to its (low, high) watermarks.
        """
        topic_metadata = TopicMetadata()
        topic_metadata.partitions = {}
        for partition_id in partitions:
            partition_metadata = PartitionMetadata()
            partition_metadata.id = partition_id
            topic_metadata.partitions[partition_id] = partition_metadata
        topic_mock = mocker.MagicMock()
        topic_mock.topics = {"test_topic": topic_metadata}

        consumer = mocker.MagicMock()
        consumer.list_topics = mocker.MagicMock(return_value=topic_mock)
        consumer.get_watermark_offsets = mocker.MagicMock(
            side_effect=lambda partition: partitions[partition.partition]
        )

        def offsets_for_times(lookups, timeout=None):
            answers = []
            for lookup in lookups:
                offset, error = results[lookup.partition]
                answer = mocker.MagicMock()
                answer.partition = lookup.partition
                answer.offset = offset
                answer.error = error
                answers.append(answer)
            return answers

        consumer.offsets_for_times = mocker.MagicMock(side_effect=offsets_for_times)
        mocker.patch(
            "hsfs.core.kafka_engine._init_kafka_consumer",
            return_value=consumer,
        )
        return consumer

    def test_kafka_get_offsets_for_times(self, mocker):
        # Arrange - the timestamp lands mid-partition, which is the whole point: the
        # offsets returned skip the records written before it.
        consumer = self._offsets_for_times_consumer(
            mocker,
            partitions={0: (0, 100), 1: (0, 100)},
            results={0: (37, None), 1: (61, None)},
        )

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1789984800000,
        )

        # Assert - and the timestamp is what was looked up, in the offset field
        assert result == "test_topic,0:37,1:61"
        lookups = consumer.offsets_for_times.call_args[0][0]
        assert [lookup.offset for lookup in lookups] == [1789984800000, 1789984800000]
        consumer.close.assert_called_once()

    def test_kafka_get_offsets_for_times_past_the_last_record(self, mocker):
        # Arrange - Kafka answers a timestamp newer than every record with a negative
        # offset. The partition holds nothing worth reading, so the reader belongs at its
        # end rather than at its start.
        self._offsets_for_times_consumer(
            mocker, partitions={0: (5, 100)}, results={0: (-1, None)}
        )

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1789984800000,
        )

        # Assert
        assert result == "test_topic,0:100"

    def test_kafka_get_offsets_for_times_record_appended_during_lookup(self, mocker):
        # Arrange - the lookup finds nothing past the timestamp at end offset 10, and a
        # producer appends offset 10 right after it answers.
        consumer = self._offsets_for_times_consumer(
            mocker, partitions={0: (0, 10)}, results={0: (-1, None)}
        )
        answer = consumer.offsets_for_times.side_effect

        def offsets_for_times_then_append(lookups, timeout=None):
            answers = answer(lookups, timeout=timeout)
            consumer.get_watermark_offsets.side_effect = lambda partition: (0, 11)
            return answers

        consumer.offsets_for_times.side_effect = offsets_for_times_then_append

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1789984800000,
        )

        # Assert - reading starts at the appended record rather than past it
        assert result == "test_topic,0:10"

    def test_kafka_get_offsets_for_times_floors_at_the_low_watermark(self, mocker):
        # Arrange - retention dropped the record the lookup landed on, leaving an offset
        # that is no longer readable.
        self._offsets_for_times_consumer(
            mocker, partitions={0: (40, 100)}, results={0: (12, None)}
        )

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1789984800000,
        )

        # Assert
        assert result == "test_topic,0:40"

    def test_kafka_get_offsets_for_times_past_the_last_record_floors_at_the_low_watermark(
        self, mocker
    ):
        # Arrange - the lookup finds nothing past the timestamp at end offset 10, and by
        # the time the low watermark is read retention has dropped everything below 15.
        consumer = self._offsets_for_times_consumer(
            mocker, partitions={0: (0, 10)}, results={0: (-1, None)}
        )
        answer = consumer.offsets_for_times.side_effect

        def offsets_for_times_then_retain(lookups, timeout=None):
            answers = answer(lookups, timeout=timeout)
            consumer.get_watermark_offsets.side_effect = lambda partition: (15, 20)
            return answers

        consumer.offsets_for_times.side_effect = offsets_for_times_then_retain

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1789984800000,
        )

        # Assert - reading starts at the first offset still readable
        assert result == "test_topic,0:15"

    def test_kafka_get_offsets_for_times_falls_back_on_partition_error(self, mocker):
        # Arrange - one partition could not be answered for. Reading it from the start is
        # wasteful, which is what this lookup exists to avoid, but re-reading records is
        # recoverable where skipping them is not.
        self._offsets_for_times_consumer(
            mocker,
            partitions={0: (7, 100), 1: (3, 100)},
            results={0: (-1, mocker.Mock()), 1: (61, None)},
        )

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1789984800000,
        )

        # Assert - the unanswered partition reads from its low watermark, not from its end
        assert result == "test_topic,0:7,1:61"

    def test_kafka_get_offsets_for_times_no_topic(self, mocker):
        # Arrange
        topic_mock = mocker.MagicMock()
        topic_mock.topics = {}
        consumer = mocker.MagicMock()
        consumer.list_topics = mocker.MagicMock(return_value=topic_mock)
        mocker.patch(
            "hsfs.core.kafka_engine._init_kafka_consumer",
            return_value=consumer,
        )

        # Act
        result = kafka_engine._kafka_get_offsets_for_times(
            topic_name="test_topic",
            feature_store_id=99,
            offline_write_options={},
            timestamp=1789984800000,
        )

        # Assert - and the consumer is still closed on the way out
        assert result == ""
        consumer.offsets_for_times.assert_not_called()
        consumer.close.assert_called_once()

    def test_kafka_get_offsets_no_topic(self, mocker):
        # Arrange
        topic_name = "test_topic"
        topic_mock = mocker.MagicMock()

        # return no topics and one commit, so it should start the job with the extra arg
        topic_mock.topics = {}

        consumer = mocker.MagicMock()
        consumer.list_topics = mocker.MagicMock(return_value=topic_mock)
        consumer.get_watermark_offsets = mocker.MagicMock(return_value=(0, 11))
        mocker.patch(
            "hsfs.core.kafka_engine._init_kafka_consumer",
            return_value=consumer,
        )
        # Act
        result = kafka_engine._kafka_get_offsets(
            topic_name=topic_name,
            feature_store_id=99,
            offline_write_options={},
            high=True,
        )

        # Assert
        assert result == ""

    def test_spark_get_kafka_config(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"

        mocker.patch("hopsworks_common.client._is_external", return_value=False)
        # Act
        results = kafka_engine._get_kafka_config(
            1, write_options={"user_opt": "ABC"}, engine="spark"
        )

        # Assert
        assert results == {
            "kafka.bootstrap.servers": "test_bootstrap_servers",
            "kafka.security.protocol": "test_security_protocol",
            "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "kafka.ssl.key.password": "test_ssl_key_password",
            "kafka.ssl.keystore.location": "result_from_add_file",
            "kafka.ssl.keystore.password": "test_ssl_keystore_password",
            "kafka.ssl.truststore.location": "result_from_add_file",
            "kafka.ssl.truststore.password": "test_ssl_truststore_password",
            "kafka.test_option_name": "test_option_value",
            "kafka.buffer.memory": "4194304",
            "kafka.delivery.timeout.ms": "600000",
            "user_opt": "ABC",
        }
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_count == 1
        )
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_args[0][1]
            is False
        )

    def test_spark_get_kafka_config_external_client(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.client._is_external", return_value=True)
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"

        # Act
        results = kafka_engine._get_kafka_config(
            1, write_options={"user_opt": "ABC"}, engine="spark"
        )

        # Assert
        assert results == {
            "kafka.bootstrap.servers": "test_bootstrap_servers",
            "kafka.security.protocol": "test_security_protocol",
            "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "kafka.ssl.key.password": "test_ssl_key_password",
            "kafka.ssl.keystore.location": "result_from_add_file",
            "kafka.ssl.keystore.password": "test_ssl_keystore_password",
            "kafka.ssl.truststore.location": "result_from_add_file",
            "kafka.ssl.truststore.password": "test_ssl_truststore_password",
            "kafka.test_option_name": "test_option_value",
            "kafka.buffer.memory": "4194304",
            "kafka.delivery.timeout.ms": "600000",
            "user_opt": "ABC",
        }
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_count == 1
        )
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_args[0][1]
            is True
        )

    def test_spark_get_kafka_config_internal_kafka(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mocker.patch("hopsworks_common.client._is_external", return_value=True)
        mock_engine_get_instance = mocker.patch("hsfs.engine._get_instance")
        mock_engine_get_instance.return_value._add_file.return_value = (
            "result_from_add_file"
        )
        mock_storage_connector_api = mocker.patch(
            "hsfs.core.storage_connector_api.StorageConnectorApi"
        )
        json = backend_fixtures["storage_connector"]["get_kafka_external"]["response"]
        sc = storage_connector.StorageConnector.from_response_json(json)
        mock_storage_connector_api.return_value._get_kafka_connector.return_value = sc
        mock_engine_get_instance.return_value._get_spark_version.return_value = "3.1.0"

        # Act
        results = kafka_engine._get_kafka_config(
            1, write_options={"user_opt": "ABC", "internal_kafka": True}, engine="spark"
        )

        # Assert
        assert results == {
            "kafka.bootstrap.servers": "test_bootstrap_servers",
            "kafka.security.protocol": "test_security_protocol",
            "kafka.ssl.endpoint.identification.algorithm": "test_ssl_endpoint_identification_algorithm",
            "kafka.ssl.key.password": "test_ssl_key_password",
            "kafka.ssl.keystore.location": "result_from_add_file",
            "kafka.ssl.keystore.password": "test_ssl_keystore_password",
            "kafka.ssl.truststore.location": "result_from_add_file",
            "kafka.ssl.truststore.password": "test_ssl_truststore_password",
            "kafka.test_option_name": "test_option_value",
            "kafka.buffer.memory": "4194304",
            "kafka.delivery.timeout.ms": "600000",
            "user_opt": "ABC",
            "internal_kafka": True,
        }
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_count == 1
        )
        assert (
            mock_storage_connector_api.return_value._get_kafka_connector.call_args[0][1]
            is False
        )

    def test_get_headers(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")

        fg = feature_group.FeatureGroup(
            id=111,
            name="test",
            version=1,
            featurestore_id=99,
        )
        fg.feature_store = mocker.Mock()
        fg.feature_store.project_id = 234

        fg._subject = {"id": 823}

        # Act
        results = kafka_engine._get_headers(fg, num_entries=10)

        # Assert
        assert results == {
            "featureGroupId": b"111",
            "projectId": b"234",
            "subjectId": b"823",
        }

    def test_get_headers_online_ingestion(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_online_ingestion_api = mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi"
        )
        json = backend_fixtures["online_ingestion"]["get"]["response"]
        oi = online_ingestion.OnlineIngestion.from_response_json(json)
        mock_online_ingestion_api.return_value._create_online_ingestion.return_value = (
            oi
        )

        fg = feature_group.FeatureGroup(
            id=111,
            name="test",
            version=1,
            featurestore_id=99,
            online_enabled=True,
        )
        fg.feature_store = mocker.Mock()
        fg.feature_store.project_id = 234

        fg._subject = {"id": 823}

        # Act
        results = kafka_engine._get_headers(fg, num_entries=10)

        # Assert
        assert results == {
            "featureGroupId": b"111",
            "onlineIngestionId": b"1",
            "projectId": b"234",
            "subjectId": b"823",
        }

    def test_get_headers_storage_online(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_online_ingestion_api = mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi"
        )
        json = backend_fixtures["online_ingestion"]["get"]["response"]
        oi = online_ingestion.OnlineIngestion.from_response_json(json)
        mock_online_ingestion_api.return_value._create_online_ingestion.return_value = (
            oi
        )

        fg = feature_group.FeatureGroup(
            id=111,
            name="test",
            version=1,
            featurestore_id=99,
            online_enabled=True,
        )
        fg.feature_store = mocker.Mock()
        fg.feature_store.project_id = 234

        fg._subject = {"id": 823}

        # Act
        results = kafka_engine._get_headers(fg, num_entries=10, storage="online")

        # Assert
        assert results == {
            "featureGroupId": b"111",
            "onlineIngestionId": b"1",
            "projectId": b"234",
            "storage": b"online",
            "subjectId": b"823",
        }

    def test_get_headers_storage_offline(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_online_ingestion_api = mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi"
        )
        json = backend_fixtures["online_ingestion"]["get"]["response"]
        oi = online_ingestion.OnlineIngestion.from_response_json(json)
        mock_online_ingestion_api.return_value._create_online_ingestion.return_value = (
            oi
        )

        fg = feature_group.FeatureGroup(
            id=111,
            name="test",
            version=1,
            featurestore_id=99,
            online_enabled=True,
        )
        fg.feature_store = mocker.Mock()
        fg.feature_store.project_id = 234

        fg._subject = {"id": 823}

        # Act
        results = kafka_engine._get_headers(fg, num_entries=10, storage="offline")

        # Assert: an offline-only write reaches no online store, so it gets no online ingestion to report progress against.
        # b"0" is what OnlineFS 2.3 skips too.
        assert results == {
            "featureGroupId": b"111",
            "projectId": b"234",
            "storage": b"0",
            "subjectId": b"823",
        }
        mock_online_ingestion_api.return_value._create_online_ingestion.assert_not_called()

    def test_get_headers_upsert_if_newer_true(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_online_ingestion_api = mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi"
        )
        json = backend_fixtures["online_ingestion"]["get"]["response"]
        oi = online_ingestion.OnlineIngestion.from_response_json(json)
        mock_online_ingestion_api.return_value._create_online_ingestion.return_value = (
            oi
        )

        fg = feature_group.FeatureGroup(
            id=111,
            name="test",
            version=1,
            featurestore_id=99,
            online_enabled=True,
        )
        fg.feature_store = mocker.Mock()
        fg.feature_store.project_id = 234

        fg._subject = {"id": 823}

        # Act
        results = kafka_engine._get_headers(
            fg,
            num_entries=10,
            options={"online_ingestion_options": {"upsert_if_newer": True}},
        )

        # Assert
        assert results == {
            "featureGroupId": b"111",
            "onlineIngestionId": b"1",
            "projectId": b"234",
            "subjectId": b"823",
            "upsertIfNewer": b"1",
        }

    def test_get_headers_upsert_if_newer_false(self, mocker, backend_fixtures):
        # Arrange
        mocker.patch("hopsworks_common.client._get_instance")
        mock_online_ingestion_api = mocker.patch(
            "hsfs.core.online_ingestion_api.OnlineIngestionApi"
        )
        json = backend_fixtures["online_ingestion"]["get"]["response"]
        oi = online_ingestion.OnlineIngestion.from_response_json(json)
        mock_online_ingestion_api.return_value._create_online_ingestion.return_value = (
            oi
        )

        fg = feature_group.FeatureGroup(
            id=111,
            name="test",
            version=1,
            featurestore_id=99,
            online_enabled=True,
        )
        fg.feature_store = mocker.Mock()
        fg.feature_store.project_id = 234

        fg._subject = {"id": 823}

        # Act
        results = kafka_engine._get_headers(
            fg,
            num_entries=10,
            options={"online_ingestion_options": {"upsert_if_newer": False}},
        )

        # Assert
        assert results == {
            "featureGroupId": b"111",
            "onlineIngestionId": b"1",
            "projectId": b"234",
            "subjectId": b"823",
        }

    def test_wait_for_online_ingestion_waits_on_the_header_ingestion(self, mocker):
        # Arrange
        fg = mocker.Mock()

        # Act
        kafka_engine._wait_for_online_ingestion(
            fg,
            {"subjectId": b"823", "onlineIngestionId": b"42"},
            {
                "wait_for_online_ingestion": True,
                "online_ingestion_options": {"timeout": 5},
            },
        )

        # Assert: the latest ingestion is picked by id on the backend, which with several
        # mysqlds can be an older one, so the wait has to follow the id the records carry.
        fg.get_online_ingestion.assert_called_once_with(42)
        fg.get_online_ingestion.return_value.wait_for_completion.assert_called_once_with(
            options={"timeout": 5}
        )
        fg.get_latest_online_ingestion.assert_not_called()

    def test_wait_for_online_ingestion_pruned_ingestion_warns(self, mocker):
        # Arrange
        fg = mocker.Mock()
        fg.name = "test"
        fg.get_online_ingestion.return_value = None

        # Act
        with pytest.warns(UserWarning, match="Online ingestion 42 .* was pruned"):
            kafka_engine._wait_for_online_ingestion(
                fg, {"onlineIngestionId": b"42"}, {"wait_for_online_ingestion": True}
            )

        # Assert
        fg.get_online_ingestion.assert_called_once_with(42)

    def test_wait_for_online_ingestion_not_requested(self, mocker):
        # Arrange
        fg = mocker.Mock()

        # Act
        kafka_engine._wait_for_online_ingestion(fg, {"onlineIngestionId": b"42"}, {})

        # Assert
        fg.get_online_ingestion.assert_not_called()

    def test_wait_for_online_ingestion_without_ingestion_id(self, mocker):
        # Arrange
        fg = mocker.Mock()

        # Act
        kafka_engine._wait_for_online_ingestion(
            fg, {"storage": b"0"}, {"wait_for_online_ingestion": True}
        )

        # Assert: an offline-only write has no online ingestion, and waiting on any other
        # would block on whichever ingestion happened to run before it.
        fg.get_online_ingestion.assert_not_called()
        fg.get_latest_online_ingestion.assert_not_called()

    def _acked_error(self, mocker, code, is_multi_part_insert=False):
        msg = mocker.Mock()
        msg.topic.return_value = "test_topic"
        msg.partition.return_value = 3
        acked, _ = kafka_engine._build_ack_callback_and_optional_progress_bar(
            n_rows=10,
            is_multi_part_insert=is_multi_part_insert,
            offline_write_options={},
        )
        with pytest.raises(FeatureStoreException) as error:
            acked(KafkaError(code), msg)
        return error.value

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="confluent-kafka not installed"
    )
    def test_acked_raises_on_size_error(self, mocker):
        # Act
        error = self._acked_error(mocker, KafkaError.MSG_SIZE_TOO_LARGE)

        # Assert
        assert "test_topic" in str(error)
        assert "partition 3" in str(error)
        assert "max.message.bytes" in str(error)
        # KafkaError is not a BaseException subclass, so it is wrapped to stay catchable
        assert isinstance(error.__cause__, KafkaException)
        assert error.__cause__.args[0].code() == KafkaError.MSG_SIZE_TOO_LARGE

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="confluent-kafka not installed"
    )
    def test_acked_raises_on_any_delivery_error(self, mocker):
        # Act
        error = self._acked_error(mocker, KafkaError.BROKER_NOT_AVAILABLE)

        # Assert
        # errors other than the two previously special cased codes must not be swallowed
        assert "BROKER_NOT_AVAILABLE" in str(error)
        assert "max.message.bytes" not in str(error)

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="confluent-kafka not installed"
    )
    def test_acked_raises_without_progress_bar(self, mocker):
        # Act
        # a multi part insert has no progress bar to colour; reporting the error must still work
        error = self._acked_error(
            mocker, KafkaError.MSG_SIZE_TOO_LARGE, is_multi_part_insert=True
        )

        # Assert
        assert "MSG_SIZE_TOO_LARGE" in str(error)

    @pytest.mark.skipif(
        not constants.HAS_CONFLUENT_KAFKA, reason="confluent-kafka not installed"
    )
    def test_acked_updates_progress_bar_on_success(self, mocker):
        # Arrange
        acked, progress_bar = (
            kafka_engine._build_ack_callback_and_optional_progress_bar(
                n_rows=2, is_multi_part_insert=False, offline_write_options={}
            )
        )

        # Act
        acked(None, mocker.Mock())

        # Assert
        assert progress_bar.n == 1

    @pytest.mark.parametrize(
        "value, expected",
        [
            (None, None),
            ("nat", None),
            ("naive", datetime(2026, 9, 10, 4, 0, 0, 123456, tzinfo=timezone.utc)),
        ],
    )
    def test_encode_row_nullable_timestamp(self, value, expected):
        pd = pytest.importorskip("pandas")
        fastavro = pytest.importorskip("fastavro")
        schema = {
            "type": "record",
            "name": "row",
            "fields": [
                {
                    "name": "observed_at",
                    "type": [
                        "null",
                        {"type": "long", "logicalType": "timestamp-micros"},
                    ],
                }
            ],
        }
        writer = kafka_engine._get_encoder_func(json.dumps(schema))
        if value == "nat":
            value = pd.NaT
        elif value == "naive":
            value = pd.Timestamp("2026-09-10T04:00:00.123456")

        encoded = kafka_engine._encode_row({}, writer, {"observed_at": value})

        decoded = fastavro.schemaless_reader(
            io.BytesIO(encoded), fastavro.parse_schema(schema)
        )
        assert decoded["observed_at"] == expected

    def test_encode_row_nullable_boolean_column(self):
        # A "boolean" column with a hole in it yields numpy.bool_ from itertuples, which
        # avro matched to no branch of ["null", "boolean"], so the whole insert failed.
        pd = pytest.importorskip("pandas")
        fastavro = pytest.importorskip("fastavro")
        schema = {
            "type": "record",
            "name": "row",
            "fields": [{"name": "passed", "type": ["null", "boolean"]}],
        }
        writer = kafka_engine._get_encoder_func(json.dumps(schema))
        frame = pd.DataFrame(
            {"passed": pd.Series([True, None, False]).astype("boolean")}
        )

        decoded = [
            fastavro.schemaless_reader(
                io.BytesIO(kafka_engine._encode_row({}, writer, row._asdict())),
                fastavro.parse_schema(schema),
            )["passed"]
            for row in frame.itertuples(index=False)
        ]

        assert decoded == [True, None, False]
