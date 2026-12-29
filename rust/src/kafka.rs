//   Copyright 2026 Hopsworks AB
//
//   Licensed under the Apache License, Version 2.0 (the "License");
//   you may not use this file except in compliance with the License.
//   You may obtain a copy of the License at
//
//       http://www.apache.org/licenses/LICENSE-2.0
//
//   Unless required by applicable law or agreed to in writing, software
//   distributed under the License is distributed on an "AS IS" BASIS,
//   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//   See the License for the specific language governing permissions and
//   limitations under the License.

//! Producing the encoded rows of a feature group write to its online topic, as
//! `PythonEngine._write_dataframe_kafka` does with confluent-kafka: one record per row, keyed by
//! the primary key, with the headers of the write, through librdkafka with the producer
//! configuration hopsworks-api builds for confluent-kafka.

use std::ops::ControlFlow;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rdkafka::ClientContext;
use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Message, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext};
use rdkafka::util::Timeout;

use crate::PreparedRows;

#[derive(Debug)]
pub enum ProduceError {
    /// librdkafka refused the configuration; hopsworks-api produces with confluent-kafka instead.
    Config(String),
    /// A row was not delivered: the write is incomplete. Carries librdkafka's error code, which
    /// confluent-kafka's `KafkaError.code()` gives.
    Delivery(String, Option<i32>),
    /// librdkafka refused to produce a row, which confluent-kafka's `produce` raises itself
    /// rather than through the delivery callback. The rows before it were produced.
    Refused(String, Option<i32>),
    /// Rows were still undelivered when the flush timed out.
    Timeout(String),
    /// The progress callback asked to stop.
    Stopped,
}

impl std::fmt::Display for ProduceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProduceError::Config(message)
            | ProduceError::Delivery(message, _)
            | ProduceError::Refused(message, _)
            | ProduceError::Timeout(message) => f.write_str(message),
            ProduceError::Stopped => f.write_str("stopped"),
        }
    }
}

impl std::error::Error for ProduceError {}

/// Counts the deliveries librdkafka reports, keeping the first failure.
#[derive(Default)]
pub struct Deliveries {
    delivered: AtomicU64,
    failed: AtomicU64,
    first_error: Mutex<Option<(String, Option<i32>)>>,
}

impl ClientContext for Deliveries {
    // confluent-kafka leaves librdkafka's own log callback in place, which writes to stderr; the
    // rdkafka crate hands the lines to the `log` crate, which nothing here reads. librdkafka calls
    // this only for lines within `log_level` (see `log_level`).
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        eprintln!(
            "%{}|{}|hopsworks-native| {}",
            level as i32, fac, log_message
        );
    }

    // librdkafka also logs what it reports as an error event, so this would print it twice.
    fn error(&self, _: KafkaError, _: &str) {}
}

impl ProducerContext for Deliveries {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        match result {
            Ok(_) => {
                self.delivered.fetch_add(1, Ordering::Relaxed);
            }
            Err((error, message)) => {
                self.failed.fetch_add(1, Ordering::Relaxed);
                let mut first_error = self.first_error.lock().unwrap();
                if first_error.is_none() {
                    *first_error = Some((
                        delivery_error(error, message.topic(), Some(message.partition())),
                        error_code(error),
                    ));
                }
            }
        }
    }
}

/// The message of `kafka_engine._delivery_error`.
fn delivery_error(error: &KafkaError, topic: &str, partition: Option<i32>) -> String {
    let location = match partition {
        Some(partition) => format!(" to topic '{topic}' partition {partition}"),
        None => format!(" to topic '{topic}'"),
    };
    let hint = match error.rdkafka_error_code() {
        Some(RDKafkaErrorCode::MessageSizeTooLarge | RDKafkaErrorCode::MessageBatchTooLarge) => {
            " The row exceeds the maximum message size accepted by the broker. Reduce the size of \
             the row's values, or raise the topic's 'max.message.bytes' together with the \
             producer's 'message.max.bytes' (via the 'kafka_producer_config' write option)."
        }
        _ => "",
    };
    format!(
        "Failed to deliver row{location}: {error}.{hint} The insert is incomplete - this row was \
         not written to the online feature store."
    )
}

fn error_code(error: &KafkaError) -> Option<i32> {
    error.rdkafka_error_code().map(|code| code as i32)
}

/// librdkafka 2.16's configuration aliases (`_RK_C_ALIAS` in rdkafka_conf.c) and the property each
/// names.
const ALIASES: &[(&str, &str)] = &[
    ("bootstrap.servers", "metadata.broker.list"),
    ("max.in.flight", "max.in.flight.requests.per.connection"),
    ("sasl.mechanism", "sasl.mechanisms"),
    (
        "sasl.oauthbearer.client.credentials.client.id",
        "sasl.oauthbearer.client.id",
    ),
    (
        "sasl.oauthbearer.client.credentials.client.secret",
        "sasl.oauthbearer.client.secret",
    ),
    ("max.partition.fetch.bytes", "fetch.message.max.bytes"),
    ("linger.ms", "queue.buffering.max.ms"),
    ("retries", "message.send.max.retries"),
    ("compression.type", "compression.codec"),
    ("acks", "request.required.acks"),
    ("delivery.timeout.ms", "message.timeout.ms"),
    ("enable.auto.commit", "auto.commit.enable"),
];

fn canonical(key: &str) -> &str {
    ALIASES
        .iter()
        .find(|(alias, _)| *alias == key)
        .map_or(key, |(_, property)| property)
}

/// `config` as librdkafka applies it, one entry per property, the later of an alias and its
/// property winning as with confluent-kafka. rdkafka's `ClientConfig` keeps a HashMap, so of two
/// names for one property it would apply them in no particular order.
fn client_config(config: &[(String, String)]) -> ClientConfig {
    let mut client_config = ClientConfig::new();
    for (key, value) in config {
        client_config.set(canonical(key), value);
    }
    // rdkafka sets the client's log level after creating it, from the `log` crate's level, which
    // nothing here enables: librdkafka would then drop what `log_level` and `debug` ask for.
    let log_level = if client_config.get("debug").is_some() {
        RDKafkaLogLevel::Debug
    } else {
        match client_config
            .get("log_level")
            .and_then(|v| v.parse::<i32>().ok())
        {
            Some(i32::MIN..=0) => RDKafkaLogLevel::Emerg,
            Some(1) => RDKafkaLogLevel::Alert,
            Some(2) => RDKafkaLogLevel::Critical,
            Some(3) => RDKafkaLogLevel::Error,
            Some(4) => RDKafkaLogLevel::Warning,
            Some(5) => RDKafkaLogLevel::Notice,
            // librdkafka's default.
            None | Some(6) => RDKafkaLogLevel::Info,
            Some(_) => RDKafkaLogLevel::Debug,
        }
    };
    client_config.set_log_level(log_level);
    client_config
}

/// The headers of the records of one write.
pub struct WriteHeaders {
    pub write: OwnedHeaders,
    /// The headers of a row the online store has no use for; `None` leaves such a row out.
    pub offline_row: Option<OwnedHeaders>,
}

pub fn owned_headers(headers: &[(String, Vec<u8>)]) -> OwnedHeaders {
    headers.iter().fold(
        OwnedHeaders::new_with_capacity(headers.len()),
        |owned, (key, value)| {
            owned.insert(Header {
                key,
                value: Some(value),
            })
        },
    )
}

// rdkafka's BaseProducer::poll(t) serves events until all of t has passed, even once the queue is
// empty, so every wait here is kept short.
const POLL_INTERVAL: Duration = Duration::from_millis(1);
const PROGRESS_INTERVAL: Duration = Duration::from_millis(200);
const METADATA_SLICE: Duration = Duration::from_millis(100);

/// A producer for the online topic of one feature group.
pub struct RowProducer {
    producer: BaseProducer<Deliveries>,
    topic: String,
}

impl RowProducer {
    /// Create a producer for `topic` with `config`, the properties confluent-kafka would get.
    ///
    /// The topic's metadata is fetched up front, for at most `metadata_timeout`: librdkafka drops
    /// its bootstrap connection once it has learnt the brokers, and a record produced to a topic it
    /// has not looked up yet waits for the next topic scan, a second later. A cluster that does not
    /// answer in time is left to fail the write as it would with confluent-kafka; the wait is no
    /// longer than `message.timeout.ms`, which bounds the write with confluent-kafka. `progress`
    /// is called during the wait and stops it by breaking.
    pub fn new(
        config: &[(String, String)],
        topic: &str,
        metadata_timeout: Duration,
        progress: &mut dyn FnMut(u64) -> ControlFlow<()>,
    ) -> Result<Self, ProduceError> {
        let client_config = client_config(config);
        let producer: BaseProducer<Deliveries> = client_config
            .create_with_context(Deliveries::default())
            .map_err(|error| ProduceError::Config(error.to_string()))?;
        let message_timeout = client_config
            .get("message.timeout.ms")
            .and_then(|ms| ms.parse::<u64>().ok())
            .filter(|ms| *ms > 0)
            .map(Duration::from_millis);
        let deadline = Instant::now()
            + message_timeout.map_or(metadata_timeout, |timeout| timeout.min(metadata_timeout));
        // fetch_metadata cannot be interrupted, so it waits in slices short enough for a Ctrl-C.
        loop {
            let slice_start = Instant::now();
            let slice = deadline
                .saturating_duration_since(slice_start)
                .min(METADATA_SLICE);
            let fetched = producer.client().fetch_metadata(Some(topic), slice).is_ok();
            if fetched || Instant::now() >= deadline {
                break;
            }
            // An error librdkafka returns before the slice is up would otherwise spin.
            std::thread::sleep(slice.saturating_sub(slice_start.elapsed()));
            if progress(0).is_break() {
                return Err(ProduceError::Stopped);
            }
        }
        Ok(Self {
            producer,
            topic: topic.to_string(),
        })
    }

    /// The number of rows delivered so far.
    pub fn delivered(&self) -> u64 {
        self.producer.context().delivered.load(Ordering::Relaxed)
    }

    /// The number of rows produced and not yet delivered or failed.
    pub fn in_flight(&self) -> i32 {
        self.producer.in_flight_count()
    }

    /// Produce every row of `rows`.
    ///
    /// `online_rows`, one byte per row, marks with 0 the rows the online store has no use for,
    /// which get `headers.offline_row` or are left out. Returns the number of rows produced once
    /// they are queued; [`RowProducer::flush`] waits for their delivery. Fails at the first
    /// delivery failure librdkafka reports, without producing the rows after it. `progress` gets
    /// the number of rows delivered at most every 200 ms, and stops the write by breaking.
    pub fn produce_rows(
        &self,
        rows: &mut PreparedRows,
        headers: &WriteHeaders,
        online_rows: Option<&[u8]>,
        progress: &mut dyn FnMut(u64) -> ControlFlow<()>,
    ) -> Result<u64, ProduceError> {
        self.check_deliveries()?;
        let mut payload = Vec::with_capacity(1024);
        let mut key = String::with_capacity(64);
        let mut produced = 0;
        let mut index = 0;
        let mut last_report = Instant::now();
        while rows.next_row(&mut payload, &mut key) {
            let online = online_rows.is_none_or(|flags| flags.get(index) != Some(&0));
            index += 1;
            let row_headers = match (online, &headers.offline_row) {
                (true, _) => &headers.write,
                (false, Some(offline_row)) => offline_row,
                (false, None) => continue,
            };
            self.send(&key, &payload, row_headers.clone(), progress)?;
            produced += 1;
            if produced % 1024 == 0 {
                self.producer.poll(Duration::ZERO);
                self.check_deliveries()?;
                if last_report.elapsed() >= PROGRESS_INTERVAL {
                    if progress(self.delivered()).is_break() {
                        return Err(ProduceError::Stopped);
                    }
                    last_report = Instant::now();
                }
            }
        }
        self.producer.poll(Duration::ZERO);
        self.check_deliveries()?;
        Ok(produced)
    }

    /// Produce one row, encoded elsewhere; `progress` is called while the local queue is full.
    pub fn produce(
        &self,
        key: &str,
        payload: &[u8],
        headers: OwnedHeaders,
        progress: &mut dyn FnMut(u64) -> ControlFlow<()>,
    ) -> Result<(), ProduceError> {
        self.check_deliveries()?;
        self.send(key, payload, headers, progress)?;
        self.producer.poll(Duration::ZERO);
        self.check_deliveries()
    }

    fn send(
        &self,
        key: &str,
        payload: &[u8],
        headers: OwnedHeaders,
        progress: &mut dyn FnMut(u64) -> ControlFlow<()>,
    ) -> Result<(), ProduceError> {
        let mut record = BaseRecord::to(&self.topic)
            .key(key)
            .payload(payload)
            .headers(headers);
        let mut last_report = Instant::now();
        loop {
            match self.producer.send(record) {
                Ok(()) => return Ok(()),
                // The local queue is full until librdkafka delivers some of it; serving delivery
                // reports is what frees it. With no broker that can last until the delivery
                // timeout, so progress, which watches for Ctrl-C, keeps being called.
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                    // An empty queue that refuses the row never takes it: the row is larger than
                    // queue.buffering.max.kbytes. hsfs sizes the queue above message.max.bytes, so
                    // this needs a caller's own smaller queue setting (HABLE-445).
                    if self.in_flight() == 0 {
                        return Err(ProduceError::Refused(
                            format!(
                                "The producer queue did not take a row of {} bytes: the queue is \
                                 empty. The insert is incomplete - this row was not written to the \
                                 online feature store. The queue is bounded by \
                                 'queue.buffering.max.kbytes' and 'queue.buffering.max.messages' \
                                 (via the 'kafka_producer_config' write option).",
                                returned.payload.map_or(0, <[u8]>::len)
                            ),
                            // No code: hsfs raises it as confluent-kafka's path raises the same
                            // refusal, a FeatureStoreException.
                            None,
                        ));
                    }
                    record = returned;
                    self.producer.poll(POLL_INTERVAL);
                    self.check_deliveries()?;
                    if last_report.elapsed() >= PROGRESS_INTERVAL {
                        if progress(self.delivered()).is_break() {
                            return Err(ProduceError::Stopped);
                        }
                        last_report = Instant::now();
                    }
                }
                Err((error, _)) => {
                    return Err(ProduceError::Refused(
                        delivery_error(&error, &self.topic, None),
                        error_code(&error),
                    ));
                }
            }
        }
    }

    /// Wait until every produced row is delivered, for at most `timeout`, failing if one was not.
    pub fn flush(
        &self,
        timeout: Option<Duration>,
        progress: &mut dyn FnMut(u64) -> ControlFlow<()>,
    ) -> Result<(), ProduceError> {
        // Not Producer::flush: it waits in 100 ms polls, which adds up to 100 ms to every write.
        let deadline = timeout.map(|timeout| Instant::now() + timeout);
        let mut last_report = Instant::now();
        loop {
            // A zero timeout still sends any lingering batch at once.
            match self.producer.flush(Timeout::After(Duration::ZERO)) {
                Ok(()) => {
                    self.check_deliveries()?;
                    // The last report is where a Ctrl-C during the write reaches the caller.
                    if progress(self.delivered()).is_break() {
                        return Err(ProduceError::Stopped);
                    }
                    return Ok(());
                }
                Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) => {}
                Err(error) => {
                    return Err(ProduceError::Delivery(
                        error.to_string(),
                        error_code(&error),
                    ));
                }
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                self.check_deliveries()?;
                return Err(ProduceError::Timeout(format!(
                    "Timed out with {} rows not yet delivered to topic '{}'",
                    self.in_flight(),
                    self.topic
                )));
            }
            self.producer.poll(POLL_INTERVAL);
            self.check_deliveries()?;
            if last_report.elapsed() >= PROGRESS_INTERVAL {
                if progress(self.delivered()).is_break() {
                    return Err(ProduceError::Stopped);
                }
                last_report = Instant::now();
            }
        }
    }

    /// Raise the delivery failures reported since the last check, once, as confluent-kafka's delivery
    /// callback raises each failed row once: a later write or flush of the producer goes on, so that
    /// finalizing a multi-part insert after a failure can end it.
    fn check_deliveries(&self) -> Result<(), ProduceError> {
        let context = self.producer.context();
        let mut first_error = context.first_error.lock().unwrap();
        if context.failed.swap(0, Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let (message, code) = first_error.take().unwrap_or_else(|| {
            (
                format!("Failed to deliver a row to topic '{}'", self.topic),
                None,
            )
        });
        Err(ProduceError::Delivery(message, code))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{Field, Schema};
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::message::Headers;
    use rdkafka::mocking::MockCluster;

    const SCHEMA: &str = r#"{"type": "record", "name": "fg_1", "fields": [
        {"name": "id", "type": ["null", "long"]},
        {"name": "name", "type": ["null", "string"]}
    ]}"#;

    fn rows(ids: Vec<i64>) -> PreparedRows {
        let names: Vec<String> = ids.iter().map(|id| format!("n{id}")).collect();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ];
        let schema = Schema::new(vec![
            Field::new("id", columns[0].data_type().clone(), true),
            Field::new("name", columns[1].data_type().clone(), true),
        ]);
        let batch = RecordBatch::try_new(Arc::new(schema), columns).unwrap();
        PreparedRows::new(&[batch], SCHEMA, &["id".to_string()], &[]).unwrap()
    }

    fn producer(cluster: &MockCluster<'_, impl ProducerContext>, topic: &str) -> RowProducer {
        let config = [("bootstrap.servers".to_string(), cluster.bootstrap_servers())];
        RowProducer::new(&config, topic, Duration::from_secs(5), &mut no_progress).unwrap()
    }

    /// A consumed record: its key, payload and headers.
    type Record = (String, Vec<u8>, Vec<(String, Vec<u8>)>);

    /// Every record of `topic`.
    fn consume(
        cluster: &MockCluster<'_, impl ProducerContext>,
        topic: &str,
        expected: usize,
    ) -> Vec<Record> {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "test")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[topic]).unwrap();
        let mut records = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(30);
        while records.len() < expected && Instant::now() < deadline {
            if let Some(message) = consumer.poll(Duration::from_millis(100)) {
                let message = message.unwrap();
                let headers = message
                    .headers()
                    .map(|headers| {
                        headers
                            .iter()
                            .map(|header| {
                                (header.key.to_string(), header.value.unwrap_or(&[]).to_vec())
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                records.push((
                    String::from_utf8(message.key().unwrap().to_vec()).unwrap(),
                    message.payload().unwrap().to_vec(),
                    headers,
                ));
            }
        }
        records
    }

    fn no_progress(_: u64) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    #[test]
    fn produces_every_row_with_the_headers_of_its_kind() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("fg", 1, 1).unwrap();
        let producer = producer(&cluster, "fg");
        let headers = WriteHeaders {
            write: owned_headers(&[("projectId".to_string(), b"1".to_vec())]),
            offline_row: Some(owned_headers(&[("storage".to_string(), b"0".to_vec())])),
        };
        let produced = producer
            .produce_rows(
                &mut rows(vec![1, 2, 3]),
                &headers,
                Some(&[1, 0, 1]),
                &mut no_progress,
            )
            .unwrap();
        producer.flush(None, &mut no_progress).unwrap();
        assert_eq!(produced, 3);
        assert_eq!(producer.delivered(), 3);

        let records = consume(&cluster, "fg", 3);
        let keys: Vec<&str> = records.iter().map(|(key, _, _)| key.as_str()).collect();
        assert_eq!(keys, ["1", "2", "3"]);
        // The payload is the Avro row: the union branch, then the value, for each field.
        assert_eq!(records[0].1, [2, 2, 2, 4, b'n', b'1']);
        assert_eq!(records[0].2, [("projectId".to_string(), b"1".to_vec())]);
        assert_eq!(records[1].2, [("storage".to_string(), b"0".to_vec())]);
    }

    #[test]
    fn leaves_out_the_rows_the_online_store_has_no_use_for() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("fg", 1, 1).unwrap();
        let producer = producer(&cluster, "fg");
        let headers = WriteHeaders {
            write: OwnedHeaders::new(),
            offline_row: None,
        };
        let produced = producer
            .produce_rows(
                &mut rows(vec![1, 2, 3]),
                &headers,
                Some(&[0, 1, 0]),
                &mut no_progress,
            )
            .unwrap();
        producer.flush(None, &mut no_progress).unwrap();
        assert_eq!(produced, 1);
        let keys: Vec<String> = consume(&cluster, "fg", 1)
            .into_iter()
            .map(|(key, _, _)| key)
            .collect();
        assert_eq!(keys, ["2"]);
    }

    #[test]
    fn a_row_over_the_message_size_fails_the_write() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("fg", 1, 1).unwrap();
        let config = [
            ("bootstrap.servers".to_string(), cluster.bootstrap_servers()),
            ("message.max.bytes".to_string(), "1000".to_string()),
        ];
        let producer =
            RowProducer::new(&config, "fg", Duration::from_secs(5), &mut no_progress).unwrap();
        let error = producer
            .produce("1", &[0; 2000], OwnedHeaders::new(), &mut no_progress)
            .unwrap_err();
        let ProduceError::Refused(message, code) = error else {
            panic!("{error:?}");
        };
        assert!(
            message.contains("maximum message size accepted by the broker"),
            "{message}"
        );
        assert_eq!(code, Some(RDKafkaErrorCode::MessageSizeTooLarge as i32));
    }

    #[test]
    fn a_full_queue_keeps_reporting_progress_and_stops_when_it_breaks() {
        // No broker answers, so the second row waits for room in a queue of one.
        let config = [
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("queue.buffering.max.messages".to_string(), "1".to_string()),
        ];
        let producer = RowProducer::new(&config, "fg", Duration::ZERO, &mut no_progress).unwrap();
        producer
            .produce("1", b"a", OwnedHeaders::new(), &mut no_progress)
            .unwrap();
        let error = producer
            .produce("2", b"b", OwnedHeaders::new(), &mut |_| {
                ControlFlow::Break(())
            })
            .unwrap_err();
        assert!(matches!(error, ProduceError::Stopped), "{error:?}");
    }

    #[test]
    fn a_row_larger_than_an_empty_queue_fails_the_write() {
        // The row is within message.max.bytes and larger than the whole queue, so it never fits.
        let config = [
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("queue.buffering.max.kbytes".to_string(), "1".to_string()),
        ];
        let producer = RowProducer::new(&config, "fg", Duration::ZERO, &mut no_progress).unwrap();
        let error = producer
            .produce("1", &[0; 4096], OwnedHeaders::new(), &mut no_progress)
            .unwrap_err();
        let ProduceError::Refused(message, code) = error else {
            panic!("{error:?}");
        };
        assert!(
            message.contains("a row of 4096 bytes: the queue is empty"),
            "{message}"
        );
        assert_eq!(code, None);
    }

    #[test]
    fn refuses_a_configuration_librdkafka_refuses() {
        let config = [("compression.type".to_string(), "brotli".to_string())];
        let error = RowProducer::new(&config, "fg", Duration::ZERO, &mut no_progress)
            .err()
            .unwrap();
        assert!(matches!(error, ProduceError::Config(_)), "{error:?}");
    }

    #[test]
    fn stops_when_progress_breaks() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("fg", 1, 1).unwrap();
        let producer = producer(&cluster, "fg");
        let headers = WriteHeaders {
            write: OwnedHeaders::new(),
            offline_row: None,
        };
        producer
            .produce_rows(&mut rows(vec![1]), &headers, None, &mut no_progress)
            .unwrap();
        // confluent-kafka's flush raises what its last delivery report raised, a KeyboardInterrupt
        // included, even though every row was delivered.
        let error = producer
            .flush(None, &mut |_| ControlFlow::Break(()))
            .unwrap_err();
        assert!(matches!(error, ProduceError::Stopped), "{error:?}");
    }

    #[test]
    fn the_later_of_an_alias_and_its_property_wins() {
        let pairs = |list: &[(&str, &str)]| -> Vec<(String, String)> {
            list.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let config = client_config(&pairs(&[
            ("bootstrap.servers", "first:9092"),
            ("metadata.broker.list", "second:9092"),
            ("linger.ms", "5"),
        ]));
        assert_eq!(config.get("metadata.broker.list"), Some("second:9092"));
        assert_eq!(config.get("bootstrap.servers"), None);
        assert_eq!(config.get("queue.buffering.max.ms"), Some("5"));
        let config = client_config(&pairs(&[
            ("metadata.broker.list", "first:9092"),
            ("bootstrap.servers", "second:9092"),
        ]));
        assert_eq!(config.get("metadata.broker.list"), Some("second:9092"));
    }

    #[test]
    fn the_log_level_is_the_configured_one() {
        let config = |list: &[(&str, &str)]| {
            client_config(
                &list
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect::<Vec<_>>(),
            )
            .log_level as i32
        };
        assert_eq!(config(&[]), RDKafkaLogLevel::Info as i32);
        assert_eq!(config(&[("log_level", "3")]), RDKafkaLogLevel::Error as i32);
        assert_eq!(config(&[("log_level", "7")]), RDKafkaLogLevel::Debug as i32);
        assert_eq!(
            config(&[("debug", "broker")]),
            RDKafkaLogLevel::Debug as i32
        );
    }

    #[test]
    fn a_delivery_failure_is_raised_once() {
        let config = [
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("message.timeout.ms".to_string(), "100".to_string()),
        ];
        let producer = RowProducer::new(&config, "fg", Duration::ZERO, &mut no_progress).unwrap();
        producer
            .produce("1", b"row", OwnedHeaders::new(), &mut no_progress)
            .unwrap();
        let error = producer.flush(None, &mut no_progress).unwrap_err();
        let ProduceError::Delivery(_, code) = error else {
            panic!("{error:?}");
        };
        assert_eq!(code, Some(RDKafkaErrorCode::MessageTimedOut as i32));
        producer.flush(None, &mut no_progress).unwrap();
    }

    #[test]
    fn the_metadata_wait_is_no_longer_than_the_message_timeout() {
        let config = [
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("message.timeout.ms".to_string(), "200".to_string()),
        ];
        let started = Instant::now();
        RowProducer::new(&config, "fg", Duration::from_secs(10), &mut no_progress).unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
    }

    #[test]
    fn the_metadata_wait_stops_when_progress_breaks() {
        let config = [("bootstrap.servers".to_string(), "127.0.0.1:1".to_string())];
        let started = Instant::now();
        let error = RowProducer::new(&config, "fg", Duration::from_secs(10), &mut |_| {
            ControlFlow::Break(())
        })
        .err()
        .unwrap();
        assert!(matches!(error, ProduceError::Stopped), "{error:?}");
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
    }
}
