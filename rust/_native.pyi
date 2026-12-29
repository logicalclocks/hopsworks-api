import sys
from collections.abc import Callable, Iterator
from typing import Any

class UnsupportedByRust(NotImplementedError):
    """The data or schema is outside what the native encoder reproduces byte for byte."""

class ConnectTimeout(TimeoutError):
    """The connection to the online store could not be made in time."""

class TlsError(ConnectionError):
    """The TLS handshake with the online store failed, the server's certificate among the causes."""

class EncodedRows(Iterator[tuple[list[bytes], list[str]]]):
    """The encoded rows of one write, in chunks of `(payloads, keys)`."""

    def __next__(self) -> tuple[list[bytes], list[str]]: ...

# The Kafka producer is not built for Windows.
if sys.platform != "win32":
    class KafkaDeliveryError(Exception):
        """A row was not delivered to Kafka: the write is incomplete."""

    class KafkaRefusedError(Exception):
        """librdkafka refused to produce a row, as confluent-kafka's produce raises: the write is incomplete."""

    class KafkaProducer:
        """A producer for the online topic of one feature group, through the librdkafka this extension carries (not on Windows)."""

        def __init__(
            self,
            config: dict[str, str | int | float | bool],
            topic: str,
            metadata_timeout: float = 10.0,
        ) -> None:
            """`config` is the configuration confluent-kafka would get; raises `UnsupportedByRust` when librdkafka refuses it or it holds a Python callback."""

        def produce_rows(
            self,
            rows: EncodedRows,
            headers: dict[str, bytes],
            offline_row_headers: dict[str, bytes] | None = None,
            online_rows: bytes | None = None,
            progress: Callable[[int], object] | None = None,
        ) -> int:
            """Produce every row of `rows` and return how many were produced, once they are queued.

            `online_rows`, one byte per row, marks with 0 the rows the online store has no use for: they get `offline_row_headers`, or are left out when it is `None`.
            `progress` is called with the number of rows delivered so far.
            Raises `KafkaDeliveryError` at the first row that was not delivered, and `KafkaRefusedError` at a row librdkafka refuses to produce.
            """

        def produce(self, key: str, value: bytes, headers: dict[str, bytes]) -> None:
            """Produce one row, encoded elsewhere; raises `KafkaRefusedError` when librdkafka refuses it."""

        def flush(
            self,
            timeout: float | None = None,
            progress: Callable[[int], object] | None = None,
        ) -> None:
            """Wait until every produced row is delivered; raises `KafkaDeliveryError`, or `TimeoutError` at `timeout` seconds."""

        @property
        def delivered(self) -> int:
            """The number of rows delivered so far."""

        def __len__(self) -> int: ...

    class _MockCluster:
        """librdkafka's mock Kafka cluster, inside this process, for tests."""

        def __init__(self, brokers: int = 1) -> None: ...
        @property
        def bootstrap_servers(self) -> str: ...
        def create_topic(self, topic: str, partitions: int = 1) -> None: ...

class RestClient:
    """A RonDB REST server connection pool, reading feature vectors in Rust."""

    def __init__(
        self,
        base_url: str,
        headers: list[tuple[str, str]],
        verify: bool,
        ca_pem: bytes | None,
        timeout: float,
        max_idle: int,
    ) -> None:
        """`base_url` ends with the API version; `timeout` bounds each connection attempt and read of a call that sets none."""

    def close(self) -> None: ...

    def read(
        self,
        feature_store: str,
        feature_view: str,
        version: int,
        entries: dict[str, Any] | list[dict[str, Any]],
        drop_missing: bool,
        row_width: int,
        positions: list[int],
        types: list[str],
        names: list[str],
        arrow: bool = False,
        timeout: float | None = None,
    ) -> Any:
        """Read the feature vectors of `entries`, a list of key dictionaries or one for a single vector.

        Returns the vectors read by position (a row is `None` where `drop_missing` drops it), a pyarrow RecordBatch of them with `arrow`, the response body as `bytes` when its rows cannot be read by position, or `(status, body, headers, reason)` for a response other than 200, `reason` the phrase of its status line or `None`.
        A batch whose number of rows is not the number of `entries` comes back as `bytes`.
        Raises `UnsupportedByRust` for a key value it does not encode as the Python client would and for a response it cannot parse, `ConnectTimeout` when it could not connect in time, `TimeoutError` when the call ran out of time after, `TlsError` when the TLS handshake failed, and `ConnectionError`.
        While it waits for the response it runs Python's signal handlers every 100 ms, and raises what one of them raises.
        """

def encode_rows(
    data: Any,
    avro_schema: str,
    primary_key: list[str],
    complex_features: list[str],
    chunk_rows: int = 65536,
) -> EncodedRows:
    """Validate every row of `data` and return an iterator over their Avro payloads and Kafka keys, `chunk_rows` rows at a time.

    `data` is anything with `__arrow_c_stream__`, such as a pyarrow Table.
    Raises `UnsupportedByRust`, before any row is encoded, when a row cannot be encoded as hopsworks-api's fastavro loop would encode it.
    """
