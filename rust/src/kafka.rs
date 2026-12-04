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
    /// A row was not delivered, or librdkafka refused to produce it: the write is incomplete.
    Delivery(String),
    /// Rows were still undelivered when the flush timed out.
    Timeout(String),
    /// The progress callback asked to stop.
    Stopped,
}

impl std::fmt::Display for ProduceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProduceError::Config(message)
            | ProduceError::Delivery(message)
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
    first_error: Mutex<Option<String>>,
}

impl ClientContext for Deliveries {
    // confluent-kafka leaves librdkafka's own log callback in place, which writes to stderr; the
    // rdkafka crate hands the lines to the `log` crate, which nothing here reads.
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        if (level as i32) <= RDKafkaLogLevel::Warning as i32 {
            eprintln!(
                "%{}|{}|hopsworks-native| {}",
                level as i32, fac, log_message
            );
        }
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
                    *first_error = Some(delivery_error(
                        error,
                        message.topic(),
                        Some(message.partition()),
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
    /// answer in time is left to fail the write as it would with confluent-kafka.
    pub fn new(
        config: &[(String, String)],
        topic: &str,
        metadata_timeout: Duration,
    ) -> Result<Self, ProduceError> {
        let mut client_config = ClientConfig::new();
        for (key, value) in config {
            client_config.set(key, value);
        }
        let producer: BaseProducer<Deliveries> = client_config
            .create_with_context(Deliveries::default())
            .map_err(|error| ProduceError::Config(error.to_string()))?;
        let _ = producer
            .client()
            .fetch_metadata(Some(topic), metadata_timeout);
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
                    return Err(ProduceError::Delivery(delivery_error(
                        &error,
                        &self.topic,
                        None,
                    )));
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
                    let _ = progress(self.delivered());
                    return Ok(());
                }
                Err(KafkaError::Flush(RDKafkaErrorCode::OperationTimedOut)) => {}
                Err(error) => return Err(ProduceError::Delivery(error.to_string())),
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

    fn check_deliveries(&self) -> Result<(), ProduceError> {
        let context = self.producer.context();
        if context.failed.load(Ordering::Relaxed) == 0 {
            return Ok(());
        }
        let message = context
            .first_error
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| format!("Failed to deliver a row to topic '{}'", self.topic));
        Err(ProduceError::Delivery(message))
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
        RowProducer::new(&config, topic, Duration::from_secs(5)).unwrap()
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
        let producer = RowProducer::new(&config, "fg", Duration::from_secs(5)).unwrap();
        let error = producer
            .produce("1", &[0; 2000], OwnedHeaders::new(), &mut no_progress)
            .unwrap_err();
        let ProduceError::Delivery(message) = error else {
            panic!("{error:?}");
        };
        assert!(
            message.contains("maximum message size accepted by the broker"),
            "{message}"
        );
    }

    #[test]
    fn a_full_queue_keeps_reporting_progress_and_stops_when_it_breaks() {
        // No broker answers, so the second row waits for room in a queue of one.
        let config = [
            ("bootstrap.servers".to_string(), "127.0.0.1:1".to_string()),
            ("queue.buffering.max.messages".to_string(), "1".to_string()),
        ];
        let producer = RowProducer::new(&config, "fg", Duration::ZERO).unwrap();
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
    fn refuses_a_configuration_librdkafka_refuses() {
        let config = [("compression.type".to_string(), "brotli".to_string())];
        let error = RowProducer::new(&config, "fg", Duration::ZERO)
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
        // The flush reports once it is done, and a break there is too late to stop anything.
        producer
            .flush(None, &mut |_| ControlFlow::Break(()))
            .unwrap();
    }
}
