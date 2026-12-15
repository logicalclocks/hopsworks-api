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

//! Native code for hopsworks-api: the Avro encoding of the Kafka insert and, outside Windows, its
//! producer, and feature vector reads through the RonDB REST server.
//!
//! The Avro payloads and message keys are those `hsfs.core.kafka_engine` builds row by row with
//! fastavro; hopsworks-api keeps the headers and everything else about the write.

pub mod avro;
pub mod encoder;
#[cfg(not(windows))]
pub mod kafka;
pub mod key;
pub mod rest;

#[cfg(feature = "python")]
mod python;
#[cfg(all(feature = "python", not(windows)))]
mod python_kafka;
#[cfg(feature = "python")]
mod python_rest;

use std::ops::RangeInclusive;

use arrow::array::{Int64Array, RecordBatch};

use crate::encoder::RowEncoder;
use crate::key::KeyBuilder;

/// A schema or value the encoder does not reproduce byte for byte.
///
/// hopsworks-api falls back to its fastavro row loop on this error.
#[derive(Debug)]
pub struct Unsupported(pub String);

impl std::fmt::Display for Unsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "not supported by the native Avro encoder: {}", self.0)
    }
}

impl std::error::Error for Unsupported {}

impl From<arrow::error::ArrowError> for Unsupported {
    fn from(error: arrow::error::ArrowError) -> Self {
        Unsupported(error.to_string())
    }
}

impl From<serde_json::Error> for Unsupported {
    fn from(error: serde_json::Error) -> Self {
        Unsupported(format!("schema JSON: {error}"))
    }
}

pub type Result<T> = std::result::Result<T, Unsupported>;

pub(crate) fn unsupported(message: impl Into<String>) -> Unsupported {
    Unsupported(message.into())
}

/// Days since the epoch from 0001-01-01 to 9999-12-31, the range of Python's `date`.
pub(crate) const PYTHON_DAYS: RangeInclusive<i64> = -719_162..=2_932_896;
/// Microseconds since the epoch from 0001-01-01 to the end of 9999-12-31, the range of Python's
/// `datetime`.
pub(crate) const PYTHON_MICROS: RangeInclusive<i64> =
    -62_135_596_800_000_000..=253_402_300_799_999_999;

/// Fails unless every valid value of `values` is in `range`: pandas and polars raise for a date or
/// datetime Python cannot hold before the row loop sees it, and Spark, Hive and RonDB stop at
/// 9999-12-31 too.
pub(crate) fn check_python_range(
    values: &Int64Array,
    range: &RangeInclusive<i64>,
    what: &str,
) -> Result<()> {
    match values.iter().flatten().find(|value| !range.contains(value)) {
        Some(value) => Err(unsupported(format!(
            "{what} {value} outside the range of Python's date and datetime"
        ))),
        None => Ok(()),
    }
}

/// Encoded rows: their payloads back to back, the end offset of each, and their keys.
#[derive(Debug, Default)]
pub struct EncodedRows {
    pub buffer: Vec<u8>,
    pub ends: Vec<usize>,
    pub keys: Vec<String>,
}

/// The rows of a write, validated against the subject schema and encoded on demand.
pub struct PreparedRows {
    batches: Vec<(RowEncoder, KeyBuilder, usize)>,
    batch: usize,
    row: usize,
}

impl PreparedRows {
    /// Validate every row of `batches` against the subject schema `avro_schema`, so that an
    /// error comes before the first row is encoded.
    ///
    /// `complex_features` are the features hopsworks-api encodes on their own
    /// (`FeatureGroup.get_complex_features`).
    pub fn new(
        batches: &[RecordBatch],
        avro_schema: &str,
        primary_key: &[String],
        complex_features: &[String],
    ) -> Result<Self> {
        let schema = avro::parse_schema(avro_schema)?;
        let batches = batches
            .iter()
            .map(|batch| {
                Ok((
                    RowEncoder::new(&schema, complex_features, batch)?,
                    KeyBuilder::new(batch, primary_key)?,
                    batch.num_rows(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            batches,
            batch: 0,
            row: 0,
        })
    }

    /// Encode the next `max_rows` rows, fewer at the end; empty once every row is encoded.
    pub fn encode_next(&mut self, max_rows: usize) -> EncodedRows {
        let mut encoded = EncodedRows::default();
        let mut key = String::new();
        while encoded.ends.len() < max_rows
            && let Some((batch, row)) = self.advance()
        {
            let (encoder, key_builder, _) = &mut self.batches[batch];
            encoder.encode_row(row, &mut encoded.buffer);
            encoded.ends.push(encoded.buffer.len());
            key_builder.write_key(row, &mut key);
            encoded.keys.push(key.clone());
        }
        encoded
    }

    /// Encode the next row into `payload` and its key into `key`, replacing what they held;
    /// `false` once every row is encoded.
    pub fn next_row(&mut self, payload: &mut Vec<u8>, key: &mut String) -> bool {
        let Some((batch, row)) = self.advance() else {
            return false;
        };
        let (encoder, key_builder, _) = &mut self.batches[batch];
        payload.clear();
        encoder.encode_row(row, payload);
        key_builder.write_key(row, key);
        true
    }

    /// The batch and row index of the next row, moving past it.
    fn advance(&mut self) -> Option<(usize, usize)> {
        while self.batch < self.batches.len() {
            if self.row == self.batches[self.batch].2 {
                self.batch += 1;
                self.row = 0;
                continue;
            }
            self.row += 1;
            return Some((self.batch, self.row - 1));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Float64Array, Int64Array, NullArray, StringArray};
    use arrow::datatypes::{Field, Schema};

    const SCHEMA: &str = r#"{"type": "record", "name": "fg_1", "fields": [
        {"name": "id", "type": ["null", "long"]},
        {"name": "name", "type": ["null", "string"]},
        {"name": "tags", "type": ["null", "bytes"]}
    ]}"#;

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let schema = Schema::new(
            columns
                .iter()
                .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
                .collect::<Vec<_>>(),
        );
        RecordBatch::try_new(
            Arc::new(schema),
            columns.into_iter().map(|(_, column)| column).collect(),
        )
        .unwrap()
    }

    #[test]
    fn encodes_rows_and_keys_across_batches() {
        let first = batch(vec![
            ("id", Arc::new(Int64Array::from(vec![1, -1]))),
            ("name", Arc::new(StringArray::from(vec![Some("a"), None]))),
        ]);
        let second = batch(vec![
            ("id", Arc::new(Int64Array::from(vec![64]))),
            ("name", Arc::new(StringArray::from(vec!["bc"]))),
        ]);
        let mut rows =
            PreparedRows::new(&[first, second], SCHEMA, &["id".to_string()], &[]).unwrap();
        let encoded = rows.encode_next(10);
        // Each field is the union branch, then the value; the absent `tags` is null (branch 0).
        assert_eq!(
            encoded.buffer,
            [
                &[2, 2, 2, 2, b'a', 0][..],
                &[2, 1, 0, 0],
                &[2, 128, 1, 2, 4, b'b', b'c', 0]
            ]
            .concat()
        );
        assert_eq!(encoded.ends, [6, 10, 18]);
        assert_eq!(encoded.keys, ["1", "-1", "64"]);
        assert!(rows.encode_next(10).ends.is_empty());
    }

    #[test]
    fn encodes_in_chunks_across_batch_boundaries() {
        let batches: Vec<RecordBatch> = [vec![1, 2, 3], vec![], vec![4, 5]]
            .into_iter()
            .map(|ids| batch(vec![("id", Arc::new(Int64Array::from(ids)))]))
            .collect();
        let mut rows = PreparedRows::new(&batches, SCHEMA, &["id".to_string()], &[]).unwrap();
        let chunks: Vec<Vec<String>> = std::iter::from_fn(|| {
            let encoded = rows.encode_next(2);
            (!encoded.keys.is_empty()).then_some(encoded.keys)
        })
        .collect();
        assert_eq!(chunks, [vec!["1", "2"], vec!["3", "4"], vec!["5"]]);
    }

    #[test]
    fn a_column_of_nulls_encodes_as_null() {
        let rows = batch(vec![
            ("id", Arc::new(Int64Array::from(vec![7]))),
            ("name", Arc::new(NullArray::new(1))),
        ]);
        let encoded = PreparedRows::new(&[rows], SCHEMA, &["id".to_string()], &[])
            .unwrap()
            .encode_next(10);
        assert_eq!(encoded.buffer, [2, 14, 0, 0]);
    }

    #[test]
    fn a_null_complex_feature_still_takes_the_bytes_branch() {
        // fastavro encodes the None of a complex feature with the feature's own schema, one
        // byte, and embeds those bytes, so the outer field is never null.
        let schema = r#"{"type": "record", "name": "fg_1", "fields": [
            {"name": "id", "type": ["null", "long"]},
            {"name": "tags", "type": ["null", {"type": "array", "items": ["null", "string"]}]}
        ]}"#;
        let rows = batch(vec![
            ("id", Arc::new(Int64Array::from(vec![7]))),
            ("tags", Arc::new(NullArray::new(1))),
        ]);
        let encoded =
            PreparedRows::new(&[rows], schema, &["id".to_string()], &["tags".to_string()])
                .unwrap()
                .encode_next(10);
        assert_eq!(encoded.buffer, [2, 14, 2, 2, 0]);
    }

    #[test]
    fn rejects_a_value_beyond_an_avro_int() {
        let schema = r#"{"type": "record", "name": "fg_1", "fields": [
            {"name": "id", "type": ["null", "long"]},
            {"name": "count", "type": ["null", "int"]}
        ]}"#;
        let rows = batch(vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2]))),
            ("count", Arc::new(Int64Array::from(vec![7, 1 << 40]))),
        ]);
        assert!(PreparedRows::new(&[rows], schema, &["id".to_string()], &[]).is_err());
    }

    #[test]
    fn rejects_before_encoding_anything() {
        let good = batch(vec![("id", Arc::new(Int64Array::from(vec![1])))]);
        let bad = batch(vec![("id", Arc::new(StringArray::from(vec!["x"])))]);
        assert!(PreparedRows::new(&[good, bad], SCHEMA, &["id".to_string()], &[]).is_err());
        let wrong_type = batch(vec![("id", Arc::new(Float64Array::from(vec![1.5])))]);
        let error = PreparedRows::new(&[wrong_type], SCHEMA, &["id".to_string()], &[])
            .err()
            .unwrap();
        assert!(error.0.contains("Long"), "{error}");
    }
}
