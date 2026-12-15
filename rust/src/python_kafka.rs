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

use std::ops::ControlFlow;
use std::time::Duration;

use pyo3::exceptions::{PyException, PyTimeoutError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyString};
use rdkafka::message::OwnedHeaders;
use rdkafka::mocking::MockCluster;
use rdkafka::producer::DefaultProducerContext;

use crate::kafka::{ProduceError, RowProducer, WriteHeaders, owned_headers};
use crate::python::{EncodedRows, UnsupportedByRust};

pyo3::create_exception!(
    hopsworks_common._native,
    KafkaDeliveryError,
    PyException,
    "A row was not delivered to Kafka: the write is incomplete."
);

pyo3::create_exception!(
    hopsworks_common._native,
    KafkaRefusedError,
    PyException,
    "librdkafka refused to produce a row, as confluent-kafka's produce raises: the write is incomplete."
);

/// The configuration confluent-kafka would get, as librdkafka properties.
///
/// confluent-kafka writes a bool as true or false and a number as its decimal text. Anything else
/// is a Python callback, such as `error_cb` or `oauth_cb`, which only confluent-kafka can call.
fn librdkafka_config(config: &Bound<'_, PyDict>) -> PyResult<Vec<(String, String)>> {
    config
        .iter()
        .map(|(key, value)| {
            let key: String = key.extract()?;
            let value = if value.is_instance_of::<PyBool>() {
                value.extract::<bool>()?.to_string()
            } else if value.is_instance_of::<PyString>()
                || value.is_instance_of::<PyInt>()
                || value.is_instance_of::<PyFloat>()
            {
                value.str()?.to_string()
            } else {
                return Err(UnsupportedByRust::new_err(format!(
                    "the Kafka producer property '{key}' is a {}",
                    value.get_type().name()?
                )));
            };
            Ok((key, value))
        })
        .collect()
}

/// Kafka headers as confluent-kafka takes them, a dict of names to bytes.
fn dict_headers(headers: &Bound<'_, PyDict>) -> PyResult<OwnedHeaders> {
    let pairs = headers
        .iter()
        .map(|(key, value)| Ok((key.extract::<String>()?, value.extract::<Vec<u8>>()?)))
        .collect::<PyResult<Vec<_>>>()?;
    Ok(owned_headers(&pairs))
}

/// A producer for the online topic of one feature group.
#[pyclass(module = "hopsworks_common._native", frozen)]
pub(crate) struct KafkaProducer {
    producer: RowProducer,
}

/// Runs `operation` without the GIL, taking it back for `progress` and to see a Ctrl-C.
fn with_progress<T: Send>(
    py: Python<'_>,
    progress: Option<&Py<PyAny>>,
    operation: impl FnOnce(&mut dyn FnMut(u64) -> ControlFlow<()>) -> Result<T, ProduceError> + Send,
) -> PyResult<T> {
    let mut stop: Option<PyErr> = None;
    let result = py.detach(|| {
        operation(&mut |delivered| {
            Python::attach(|py| {
                let outcome = py.check_signals().and_then(|()| match progress {
                    Some(progress) => progress.call1(py, (delivered,)).map(drop),
                    None => Ok(()),
                });
                match outcome {
                    Ok(()) => ControlFlow::Continue(()),
                    Err(error) => {
                        stop = Some(error);
                        ControlFlow::Break(())
                    }
                }
            })
        })
    });
    result.map_err(|error| match error {
        ProduceError::Config(message) => UnsupportedByRust::new_err(message),
        ProduceError::Delivery(message, code) => KafkaDeliveryError::new_err((message, code)),
        ProduceError::Refused(message, code) => KafkaRefusedError::new_err((message, code)),
        ProduceError::Timeout(message) => PyTimeoutError::new_err(message),
        ProduceError::Stopped => stop.take().expect("a stop carries its Python error"),
    })
}

#[pymethods]
impl KafkaProducer {
    /// Create a producer for `topic` with `config`, the configuration confluent-kafka would get.
    ///
    /// Raises `UnsupportedByRust` when librdkafka refuses the configuration, or it holds a Python
    /// callback.
    #[new]
    #[pyo3(signature = (config, topic, metadata_timeout=10.0))]
    fn new(
        py: Python<'_>,
        config: &Bound<'_, PyDict>,
        topic: String,
        metadata_timeout: f64,
    ) -> PyResult<Self> {
        let config = librdkafka_config(config)?;
        let timeout = Duration::from_secs_f64(metadata_timeout.max(0.0));
        let producer = with_progress(py, None, |progress| {
            RowProducer::new(&config, &topic, timeout, progress)
        })?;
        Ok(Self { producer })
    }

    /// Produce every row of `rows` with `headers`, and return how many were produced.
    ///
    /// `online_rows`, one byte per row, marks with 0 the rows the online store has no use for:
    /// they get `offline_row_headers`, or are left out when it is `None`. Returns once the rows
    /// are queued; `flush` waits for their delivery. `progress` is called with the number of rows
    /// delivered so far. Raises `KafkaDeliveryError` at the first row that was not delivered, and
    /// `KafkaRefusedError` at a row librdkafka refuses to produce.
    #[pyo3(signature = (rows, headers, offline_row_headers=None, online_rows=None, progress=None))]
    fn produce_rows(
        &self,
        py: Python<'_>,
        mut rows: PyRefMut<'_, EncodedRows>,
        headers: &Bound<'_, PyDict>,
        offline_row_headers: Option<&Bound<'_, PyDict>>,
        online_rows: Option<Vec<u8>>,
        progress: Option<Py<PyAny>>,
    ) -> PyResult<u64> {
        let headers = WriteHeaders {
            write: dict_headers(headers)?,
            offline_row: offline_row_headers.map(dict_headers).transpose()?,
        };
        let rows = &mut rows.rows;
        with_progress(py, progress.as_ref(), |progress| {
            self.producer
                .produce_rows(rows, &headers, online_rows.as_deref(), progress)
        })
    }

    /// Produce one row, encoded elsewhere, with `headers`; raises `KafkaRefusedError` when
    /// librdkafka refuses it.
    fn produce(
        &self,
        py: Python<'_>,
        key: &str,
        value: &[u8],
        headers: &Bound<'_, PyDict>,
    ) -> PyResult<()> {
        let headers = dict_headers(headers)?;
        with_progress(py, None, |progress| {
            self.producer.produce(key, value, headers, progress)
        })
    }

    /// Wait until every produced row is delivered, for at most `timeout` seconds.
    ///
    /// Raises `KafkaDeliveryError` when a row was not delivered, and `TimeoutError` when rows are
    /// still in flight at the timeout.
    #[pyo3(signature = (timeout=None, progress=None))]
    fn flush(
        &self,
        py: Python<'_>,
        timeout: Option<f64>,
        progress: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        let timeout = timeout.map(|timeout| Duration::from_secs_f64(timeout.max(0.0)));
        with_progress(py, progress.as_ref(), |progress| {
            self.producer.flush(timeout, progress)
        })
    }

    /// The number of rows delivered so far.
    #[getter]
    fn delivered(&self) -> u64 {
        self.producer.delivered()
    }

    /// The number of rows produced and not yet delivered or failed, as `len()` of a confluent-kafka
    /// producer gives.
    fn __len__(&self) -> usize {
        self.producer.in_flight().max(0) as usize
    }
}

/// A Kafka cluster inside this process, librdkafka's mock cluster, for tests.
#[pyclass(module = "hopsworks_common._native", name = "_MockCluster", frozen)]
pub(crate) struct MockKafkaCluster {
    cluster: SharedMockCluster,
}

struct SharedMockCluster(MockCluster<'static, DefaultProducerContext>);

// librdkafka hands every call on a mock cluster, its destruction included, to the cluster's own
// thread, so the handle can be used and dropped from any thread. Python's garbage collector can
// drop it on a thread other than the one that made it.
unsafe impl Send for SharedMockCluster {}
unsafe impl Sync for SharedMockCluster {}

#[pymethods]
impl MockKafkaCluster {
    #[new]
    #[pyo3(signature = (brokers=1))]
    fn new(brokers: i32) -> PyResult<Self> {
        let cluster =
            MockCluster::new(brokers).map_err(|error| PyException::new_err(error.to_string()))?;
        Ok(Self {
            cluster: SharedMockCluster(cluster),
        })
    }

    #[getter]
    fn bootstrap_servers(&self) -> String {
        self.cluster.0.bootstrap_servers()
    }

    #[pyo3(signature = (topic, partitions=1))]
    fn create_topic(&self, topic: &str, partitions: i32) -> PyResult<()> {
        self.cluster
            .0
            .create_topic(topic, partitions, 1)
            .map_err(|error| PyException::new_err(error.to_string()))
    }
}
