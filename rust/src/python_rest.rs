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
//
//! `hopsworks_native.RestClient`: feature vectors read through the RonDB REST server and handed
//! back as the Python values, or the Arrow columns, the Python engine would build from them.

use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow::array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array, ListArray,
    NullArray, RecordBatch, RecordBatchOptions, StringArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
use arrow::pyarrow::ToPyArrow;
use base64::Engine as _;
use chrono::{Datelike, Timelike};
use pyo3::exceptions::{PyConnectionError, PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyDate, PyDateTime, PyDict, PyFloat, PyInt, PyList, PyString};
use serde_json::{Map, Value};

use crate::python::{ConnectTimeout, TlsError, UnsupportedByRust};
use crate::rest::{
    self, BatchResponse, Client, FeatureType, RestError, SingleResponse, parse_date,
    parse_timestamp,
};

static NULL: Value = Value::Null;

/// A RonDB REST server connection pool.
#[pyclass(module = "hopsworks_native", frozen)]
pub struct RestClient {
    client: Client,
}

/// What a read gives back once the GIL is released and the body parsed.
enum Read {
    /// The server's body as it came: the rows cannot be read by position, or one of their values is not in a shape this reads.
    Raw(Vec<u8>),
    /// A non-200 response, with its headers and reason phrase.
    Status(u16, Vec<u8>, Vec<(String, String)>, Option<String>),
    /// The rows, with the body they came in for a value that turns out not to be readable.
    Rows(Vec<Option<Vec<Value>>>, Vec<u8>),
    Single(Option<Vec<Value>>, Vec<u8>),
    Arrow(RecordBatch),
}

#[pymethods]
impl RestClient {
    /// `base_url` ends with the API version, as `https://host:4406/0.1.0`.
    /// `timeout` bounds each connection attempt and each read of a call that sets no timeout of its own.
    #[new]
    #[pyo3(signature = (base_url, headers, verify, ca_pem, timeout, max_idle))]
    fn new(
        base_url: &str,
        headers: Vec<(String, String)>,
        verify: bool,
        ca_pem: Option<Vec<u8>>,
        timeout: f64,
        max_idle: usize,
    ) -> PyResult<Self> {
        let timeout = Duration::try_from_secs_f64(timeout).map_err(|_| {
            PyValueError::new_err(format!(
                "the online store timeout is {timeout} seconds, which is not a duration"
            ))
        })?;
        let client = Client::new(
            base_url,
            headers,
            verify,
            ca_pem.as_deref(),
            timeout,
            max_idle,
        )
        .map_err(PyValueError::new_err)?;
        Ok(RestClient { client })
    }

    /// Read the feature vectors of `entries`, a list of key dictionaries, or one key dictionary for a single vector.
    ///
    /// `positions` are where the returned columns sit in a response row of `row_width` values,
    /// `types` their Hopsworks types and `names` their names. Returns:
    ///
    /// - the rows, as lists or `None` where `drop_missing` drops a row, or the one row of a single read;
    /// - with `arrow`, a pyarrow RecordBatch of the rows kept, unless a column cannot be one, then the rows;
    /// - `bytes`, the response body, when its rows cannot be read by position;
    /// - `(status, body, headers, reason)` for a response other than 200, `reason` the phrase of its
    ///   status line, or `None` when it was not seen.
    ///
    /// Raises `UnsupportedByRust` for a key value it does not encode as the Python client would,
    /// `TimeoutError` when the call runs out of time and `ConnectionError` when it cannot reach the server.
    #[pyo3(signature = (feature_store, feature_view, version, entries, drop_missing, row_width, positions, types, names, arrow=false, timeout=None))]
    #[allow(clippy::too_many_arguments)]
    fn read<'py>(
        &self,
        py: Python<'py>,
        feature_store: &str,
        feature_view: &str,
        version: i64,
        entries: &Bound<'py, PyAny>,
        drop_missing: bool,
        row_width: usize,
        positions: Vec<usize>,
        types: Vec<String>,
        names: Vec<String>,
        arrow: bool,
        timeout: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        // A caller's timeout counts from here, so building the request is part of it.
        let started = Instant::now();
        if positions.len() != types.len() || positions.len() != names.len() {
            return Err(PyValueError::new_err(
                "positions, types and names differ in length",
            ));
        }
        if positions.iter().any(|&p| p >= row_width) {
            return Err(PyValueError::new_err("a position lies outside the row"));
        }
        let single = entries.is_instance_of::<PyDict>();
        let mut keys = 1;
        let entries_json = if single {
            entry_json(entries.cast::<PyDict>()?)?
        } else {
            let list = entries
                .try_iter()?
                .map(|e| entry_json(e?.cast::<PyDict>()?))
                .collect::<PyResult<Vec<_>>>()?;
            keys = list.len();
            Value::Array(list)
        };
        let mut payload = Map::new();
        payload.insert("featureStoreName".into(), feature_store.into());
        payload.insert("featureViewName".into(), feature_view.into());
        payload.insert("featureViewVersion".into(), version.into());
        payload.insert(
            "options".into(),
            serde_json::json!({"validatePassedFeatures": false, "includeDetailedStatus": drop_missing}),
        );
        payload.insert("entries".into(), entries_json);
        payload.insert(
            "passedFeatures".into(),
            if single {
                Value::Null
            } else {
                Value::Array(vec![])
            },
        );
        let body = serde_json::to_vec(&Value::Object(payload))
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let types: Vec<FeatureType> = types
            .iter()
            .map(|t| rest::parse_feature_type(t, false))
            .collect();
        // A negative or NaN timeout is spent already.
        let deadline = timeout.map(|t| Duration::try_from_secs_f64(t).unwrap_or(Duration::ZERO));

        let client = &self.client;
        let read = py.detach(|| -> Result<Read, RestError> {
            let remaining = match deadline {
                Some(d) => {
                    let left = d.saturating_sub(started.elapsed());
                    if left.is_zero() {
                        return Err(RestError::Timeout(
                            "the online store call ran out of its time before the request was sent"
                                .to_string(),
                        ));
                    }
                    Some(left)
                }
                None => None,
            };
            let body = match client.post(!single, &body, remaining) {
                Ok(body) => body,
                Err(RestError::Status(status, body, headers, reason)) => {
                    return Ok(Read::Status(status, body, headers, reason));
                }
                Err(other) => return Err(other),
            };
            Ok(if single {
                match serde_json::from_slice::<SingleResponse>(&body) {
                    Ok(r) if rest::single_is_projectable(&r, row_width, drop_missing) => {
                        Read::Single(r.features, body)
                    }
                    _ => Read::Raw(body),
                }
            } else {
                match serde_json::from_slice::<BatchResponse>(&body) {
                    Ok(r) if rest::batch_is_projectable(&r, keys, row_width, drop_missing) => {
                        let rows = r.features;
                        match arrow
                            .then(|| arrow_batch(&rows, drop_missing, &positions, &types, &names))
                            .flatten()
                        {
                            Some(batch) => Read::Arrow(batch),
                            None => Read::Rows(rows, body),
                        }
                    }
                    _ => Read::Raw(body),
                }
            })
        });

        match read {
            Err(RestError::ConnectTimeout(message)) => Err(ConnectTimeout::new_err(message)),
            Err(RestError::Timeout(message)) => Err(PyTimeoutError::new_err(message)),
            Err(RestError::Tls(message)) => Err(TlsError::new_err(message)),
            Err(RestError::Transport(message)) => Err(PyConnectionError::new_err(message)),
            Err(RestError::Status(..)) => unreachable!("a status is read, not raised"),
            Ok(Read::Status(status, body, headers, reason)) => {
                Ok((status, PyBytes::new(py, &body), headers, reason)
                    .into_pyobject(py)?
                    .into_any())
            }
            Ok(Read::Raw(body)) => Ok(PyBytes::new(py, &body).into_any()),
            Ok(Read::Arrow(batch)) => batch.to_pyarrow(py),
            Ok(Read::Single(row, body)) => {
                match project(py, row.as_deref(), drop_missing, &positions, &types)? {
                    Projected::Row(row) => Ok(row),
                    Projected::Dropped => Ok(py.None().into_bound(py)),
                    Projected::Unreadable => Ok(PyBytes::new(py, &body).into_any()),
                }
            }
            Ok(Read::Rows(rows, body)) => {
                let out = PyList::empty(py);
                for row in &rows {
                    match project(py, row.as_deref(), drop_missing, &positions, &types)? {
                        Projected::Row(row) => out.append(row)?,
                        Projected::Dropped => out.append(py.None())?,
                        Projected::Unreadable => return Ok(PyBytes::new(py, &body).into_any()),
                    }
                }
                Ok(out.into_any())
            }
        }
    }
}

/// A key dictionary as the JSON the Python client sends, keys with a null value left out.
fn entry_json(entry: &Bound<'_, PyDict>) -> PyResult<Value> {
    let mut map = Map::new();
    for (key, value) in entry.iter() {
        if value.is_none() {
            continue;
        }
        let key: String = key.extract()?;
        map.insert(key, key_value_json(&value)?);
    }
    Ok(Value::Object(map))
}

fn key_value_json(value: &Bound<'_, PyAny>) -> PyResult<Value> {
    if value.is_instance_of::<PyBool>() {
        return Ok(Value::Bool(value.extract()?));
    }
    if value.is_instance_of::<PyString>() {
        return Ok(Value::String(value.extract()?));
    }
    if value.is_instance_of::<PyFloat>() {
        let f: f64 = value.extract()?;
        if let Some(n) = serde_json::Number::from_f64(f) {
            return Ok(Value::Number(n));
        }
    } else if value.is_instance_of::<PyInt>() {
        if let Ok(i) = value.extract::<i64>() {
            return Ok(i.into());
        }
        if let Ok(u) = value.extract::<u64>() {
            return Ok(u.into());
        }
    }
    // A numpy integer, a datetime or a NaN: the Python client's encoder has rules of its own for them.
    Err(UnsupportedByRust::new_err(format!(
        "serving key value of type {}",
        value.get_type().name()?
    )))
}

enum Projected<'py> {
    Row(Bound<'py, PyAny>),
    Dropped,
    Unreadable,
}

/// The caller's vector out of one response row, as `_convert_rdrs_response_to_feature_value_row` reads it by position.
fn project<'py>(
    py: Python<'py>,
    row: Option<&[Value]>,
    drop_missing: bool,
    positions: &[usize],
    types: &[FeatureType],
) -> PyResult<Projected<'py>> {
    let Some(row) = row else {
        if drop_missing {
            return Ok(Projected::Dropped);
        }
        let nones: Vec<Py<PyAny>> = positions.iter().map(|_| py.None()).collect();
        return Ok(Projected::Row(PyList::new(py, nones)?.into_any()));
    };
    let out = PyList::empty(py);
    for (&position, ty) in positions.iter().zip(types) {
        match top_level(py, &row[position], ty)? {
            Some(value) => out.append(value)?,
            None => return Ok(Projected::Unreadable),
        }
    }
    Ok(Projected::Row(out.into_any()))
}

/// A feature's value as the Python engine hands it back: dates, timestamps and binary decoded,
/// numbers of a float column as floats, everything else as `json` would give it.
/// `None` when a value is not in the shape the server writes for its type.
fn top_level<'py>(
    py: Python<'py>,
    value: &Value,
    ty: &FeatureType,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    let decoded = match (ty, value) {
        (_, Value::Null) => py.None().into_bound(py),
        (FeatureType::Date, Value::String(s)) => match parse_date(s) {
            Some(d) => PyDate::new(py, d.year(), d.month() as u8, d.day() as u8)?.into_any(),
            None => return Ok(None),
        },
        (FeatureType::Timestamp, Value::String(s)) => match parse_timestamp(s) {
            Some(t) => PyDateTime::new(
                py,
                t.year(),
                t.month() as u8,
                t.day() as u8,
                t.hour() as u8,
                t.minute() as u8,
                t.second() as u8,
                t.nanosecond() / 1000,
                None,
            )?
            .into_any(),
            None => return Ok(None),
        },
        (FeatureType::Binary, Value::String(s)) => {
            match base64::engine::general_purpose::STANDARD.decode(s) {
                Ok(bytes) => PyBytes::new(py, &bytes).into_any(),
                Err(_) => return Ok(None),
            }
        }
        (FeatureType::Date | FeatureType::Timestamp | FeatureType::Binary, _) => return Ok(None),
        _ => nested(py, value, ty)?,
    };
    Ok(Some(decoded))
}

/// A value inside a complex feature, or a top-level one with no decoding of its own.
fn nested<'py>(py: Python<'py>, value: &Value, ty: &FeatureType) -> PyResult<Bound<'py, PyAny>> {
    Ok(match (ty, value) {
        (_, Value::Null) => py.None().into_bound(py),
        (FeatureType::Floating, Value::Number(n)) => {
            PyFloat::new(py, n.as_f64().unwrap_or(f64::NAN)).into_any()
        }
        (FeatureType::List(item), Value::Array(items)) => {
            let out = PyList::empty(py);
            for v in items {
                out.append(nested(py, v, item)?)?;
            }
            out.into_any()
        }
        (FeatureType::Struct(fields), Value::Object(map)) => {
            let out = PyDict::new(py);
            for (k, v) in map {
                let field = fields.iter().find(|(name, _)| name == k).map(|(_, t)| t);
                out.set_item(k, nested(py, v, field.unwrap_or(&FeatureType::Other))?)?;
            }
            out.into_any()
        }
        (FeatureType::Map(_, item), Value::Object(map)) => {
            let out = PyDict::new(py);
            for (k, v) in map {
                out.set_item(k, nested(py, v, item)?)?;
            }
            out.into_any()
        }
        _ => json_value(py, value)?,
    })
}

/// A value as Python's `json` decodes it.
fn json_value<'py>(py: Python<'py>, value: &Value) -> PyResult<Bound<'py, PyAny>> {
    Ok(match value {
        Value::Null => py.None().into_bound(py),
        Value::Bool(b) => PyBool::new(py, *b).to_owned().into_any(),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into_pyobject(py)?.into_any()
            } else if let Some(u) = n.as_u64() {
                u.into_pyobject(py)?.into_any()
            } else if !n.as_str().contains(['.', 'e', 'E']) {
                // An integer beyond 64 bits, a decimal(38, 0) for one, which json reads exactly.
                py.get_type::<PyInt>().call1((n.as_str(),))?
            } else {
                PyFloat::new(py, n.as_f64().unwrap_or(f64::NAN)).into_any()
            }
        }
        Value::String(s) => PyString::new(py, s).into_any(),
        Value::Array(items) => {
            let out = PyList::empty(py);
            for v in items {
                out.append(json_value(py, v)?)?;
            }
            out.into_any()
        }
        Value::Object(map) => {
            let out = PyDict::new(py);
            for (k, v) in map {
                out.set_item(k, json_value(py, v)?)?;
            }
            out.into_any()
        }
    })
}

// region Arrow

/// The Arrow type a column of `ty` is built as, or `None` when its values go through Python objects.
///
/// Every integer type is Int64 and every float type Float64, the types pandas and polars infer
/// from the Python values. A date, timestamp or binary value inside a complex feature is passed
/// through as the server writes it, which has no fixed Arrow type.
fn arrow_type(ty: &FeatureType, top: bool) -> Option<DataType> {
    Some(match ty {
        FeatureType::Integer => DataType::Int64,
        FeatureType::Floating => DataType::Float64,
        FeatureType::Text => DataType::Utf8,
        FeatureType::Boolean => DataType::Boolean,
        FeatureType::Binary if top => DataType::Binary,
        FeatureType::Date if top => DataType::Date32,
        FeatureType::Timestamp if top => DataType::Timestamp(TimeUnit::Microsecond, None),
        FeatureType::List(item) => DataType::List(Arc::new(Field::new_list_field(
            arrow_type(item, false)?,
            true,
        ))),
        FeatureType::Struct(fields) => DataType::Struct(Fields::from(
            fields
                .iter()
                .map(|(name, t)| Some(Field::new(name, arrow_type(t, false)?, true)))
                .collect::<Option<Vec<_>>>()?,
        )),
        _ => return None,
    })
}

/// The kept rows as a RecordBatch, or `None` when a column cannot be built as Arrow.
///
/// A column with no value in the batch is of the null type, which is what pandas and polars
/// infer from a column of Nones.
fn arrow_batch(
    rows: &[Option<Vec<Value>>],
    drop_missing: bool,
    positions: &[usize],
    types: &[FeatureType],
    names: &[String],
) -> Option<RecordBatch> {
    let kept: Vec<Option<&Vec<Value>>> = rows
        .iter()
        .filter(|row| !(drop_missing && row.is_none()))
        .map(Option::as_ref)
        .collect();
    let mut fields = Vec::with_capacity(positions.len());
    let mut columns = Vec::with_capacity(positions.len());
    for ((&position, ty), name) in positions.iter().zip(types).zip(names) {
        let values: Vec<&Value> = kept
            .iter()
            .map(|row| row.map_or(&NULL, |r| &r[position]))
            .collect();
        let data_type = if values.iter().all(|v| v.is_null()) {
            DataType::Null
        } else {
            arrow_type(ty, true)?
        };
        columns.push(build(&values, &data_type)?);
        fields.push(Field::new(name, data_type, true));
    }
    let options = RecordBatchOptions::new().with_row_count(Some(kept.len()));
    RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), columns, &options).ok()
}

fn build(values: &[&Value], data_type: &DataType) -> Option<ArrayRef> {
    Some(match data_type {
        DataType::Null => Arc::new(NullArray::new(values.len())),
        DataType::Int64 => Arc::new(Int64Array::from(
            values
                .iter()
                .map(|v| match v {
                    Value::Null => Some(None),
                    Value::Number(n) => n.as_i64().map(Some),
                    Value::Bool(b) => Some(Some(i64::from(*b))),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?,
        )),
        DataType::Float64 => Arc::new(Float64Array::from(
            values
                .iter()
                .map(|v| match v {
                    Value::Null => Some(None),
                    Value::Number(n) => n.as_f64().map(Some),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?,
        )),
        DataType::Boolean => Arc::new(BooleanArray::from(
            values
                .iter()
                .map(|v| match v {
                    Value::Null => Some(None),
                    Value::Bool(b) => Some(Some(*b)),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?,
        )),
        DataType::Utf8 => Arc::new(StringArray::from(
            values
                .iter()
                .map(|v| match v {
                    Value::Null => Some(None),
                    Value::String(s) => Some(Some(s.as_str())),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?,
        )),
        DataType::Binary => {
            let decoded = values
                .iter()
                .map(|v| match v {
                    Value::Null => Some(None),
                    Value::String(s) => base64::engine::general_purpose::STANDARD
                        .decode(s)
                        .ok()
                        .map(Some),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()?;
            Arc::new(BinaryArray::from_opt_vec(
                decoded.iter().map(Option::as_deref).collect(),
            ))
        }
        DataType::Date32 => {
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?;
            Arc::new(Date32Array::from(
                values
                    .iter()
                    .map(|v| match v {
                        Value::Null => Some(None),
                        Value::String(s) => Some(Some((parse_date(s)? - epoch).num_days() as i32)),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?,
            ))
        }
        DataType::Timestamp(TimeUnit::Microsecond, None) => {
            Arc::new(TimestampMicrosecondArray::from(
                values
                    .iter()
                    .map(|v| match v {
                        Value::Null => Some(None),
                        Value::String(s) => {
                            Some(Some(parse_timestamp(s)?.and_utc().timestamp_micros()))
                        }
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()?,
            ))
        }
        DataType::List(field) => {
            let mut offsets = Vec::with_capacity(values.len() + 1);
            let mut valid = Vec::with_capacity(values.len());
            let mut children: Vec<&Value> = Vec::new();
            offsets.push(0i32);
            for v in values {
                match v {
                    Value::Null => valid.push(false),
                    Value::Array(items) => {
                        children.extend(items.iter());
                        valid.push(true);
                    }
                    _ => return None,
                }
                offsets.push(i32::try_from(children.len()).ok()?);
            }
            let child = build(&children, field.data_type())?;
            Arc::new(
                ListArray::try_new(
                    field.clone(),
                    OffsetBuffer::new(offsets.into()),
                    child,
                    Some(NullBuffer::from(valid)),
                )
                .ok()?,
            )
        }
        DataType::Struct(fields) => {
            let mut valid = Vec::with_capacity(values.len());
            let mut children: Vec<Vec<&Value>> =
                vec![Vec::with_capacity(values.len()); fields.len()];
            for v in values {
                match v {
                    Value::Null => {
                        valid.push(false);
                        children.iter_mut().for_each(|c| c.push(&NULL));
                    }
                    // A struct whose fields differ from the declared ones is read as rows,
                    // which keep the fields the server sent.
                    Value::Object(map)
                        if map.len() == fields.len()
                            && fields.iter().all(|f| map.contains_key(f.name())) =>
                    {
                        valid.push(true);
                        for (child, field) in children.iter_mut().zip(fields.iter()) {
                            child.push(map.get(field.name()).unwrap_or(&NULL));
                        }
                    }
                    _ => return None,
                }
            }
            let arrays = children
                .iter()
                .zip(fields.iter())
                .map(|(c, f)| build(c, f.data_type()))
                .collect::<Option<Vec<_>>>()?;
            Arc::new(
                StructArray::try_new(fields.clone(), arrays, Some(NullBuffer::from(valid))).ok()?,
            )
        }
        _ => return None,
    })
}

// endregion
