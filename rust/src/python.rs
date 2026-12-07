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

use arrow::pyarrow::{FromPyArrow, Table};
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::PreparedRows;

pyo3::create_exception!(
    hopsworks_common._native,
    UnsupportedByRust,
    PyNotImplementedError,
    "The data or schema is outside what the native encoder reproduces byte for byte."
);

pyo3::create_exception!(
    hopsworks_common._native,
    TlsError,
    pyo3::exceptions::PyConnectionError,
    "The TLS handshake with the online store failed, the server's certificate among the causes."
);

pyo3::create_exception!(
    hopsworks_common._native,
    ConnectTimeout,
    pyo3::exceptions::PyTimeoutError,
    "The connection to the online store could not be made in time."
);

/// The encoded rows of one write, in chunks of `(payloads, keys)`.
#[pyclass(module = "hopsworks_common._native")]
pub(crate) struct EncodedRows {
    pub(crate) rows: PreparedRows,
    chunk_rows: usize,
}

#[pymethods]
impl EncodedRows {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__<'py>(
        &mut self,
        py: Python<'py>,
    ) -> Option<(Vec<Bound<'py, PyBytes>>, Vec<String>)> {
        let chunk_rows = self.chunk_rows;
        let rows = &mut self.rows;
        let encoded = py.detach(|| rows.encode_next(chunk_rows));
        if encoded.ends.is_empty() {
            return None;
        }
        let mut start = 0;
        let payloads = encoded
            .ends
            .iter()
            .map(|&end| {
                let payload = PyBytes::new(py, &encoded.buffer[start..end]);
                start = end;
                payload
            })
            .collect();
        Some((payloads, encoded.keys))
    }
}

/// Validate every row of `data`, anything with `__arrow_c_stream__` such as a pyarrow Table,
/// and return an iterator over their Avro payloads and Kafka keys, `chunk_rows` rows at a time.
///
/// Raises `UnsupportedByRust`, before any row is encoded, when a row cannot be encoded as
/// hopsworks-api's fastavro loop would encode it.
#[pyfunction]
#[pyo3(signature = (data, avro_schema, primary_key, complex_features, chunk_rows=65536))]
fn encode_rows(
    py: Python<'_>,
    data: &Bound<'_, PyAny>,
    avro_schema: &str,
    primary_key: Vec<String>,
    complex_features: Vec<String>,
    chunk_rows: usize,
) -> PyResult<EncodedRows> {
    if chunk_rows == 0 {
        return Err(PyValueError::new_err("chunk_rows must be positive"));
    }
    let (batches, _) = Table::from_pyarrow_bound(data)?.into_inner();
    let rows = py
        .detach(|| PreparedRows::new(&batches, avro_schema, &primary_key, &complex_features))
        .map_err(|error| UnsupportedByRust::new_err(error.to_string()))?;
    Ok(EncodedRows { rows, chunk_rows })
}

// Private to the hopsworks package: packaging/bundle.py places it at hopsworks_common/_native.
#[pymodule]
#[pyo3(name = "_native")]
fn hopsworks_native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_function(wrap_pyfunction!(encode_rows, module)?)?;
    module.add_class::<EncodedRows>()?;
    module.add_class::<crate::python_rest::RestClient>()?;
    module.add("ConnectTimeout", module.py().get_type::<ConnectTimeout>())?;
    module.add("TlsError", module.py().get_type::<TlsError>())?;
    module.add(
        "UnsupportedByRust",
        module.py().get_type::<UnsupportedByRust>(),
    )?;
    #[cfg(not(windows))]
    {
        use crate::python_kafka::{
            KafkaDeliveryError, KafkaProducer, KafkaRefusedError, MockKafkaCluster,
        };
        module.add_class::<KafkaProducer>()?;
        module.add_class::<MockKafkaCluster>()?;
        module.add(
            "KafkaDeliveryError",
            module.py().get_type::<KafkaDeliveryError>(),
        )?;
        module.add(
            "KafkaRefusedError",
            module.py().get_type::<KafkaRefusedError>(),
        )?;
    }
    Ok(())
}
