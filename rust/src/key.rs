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

//! Kafka message keys as hopsworks-api writes them.
//!
//! hopsworks-api keys a record with `"".join(str(row[pk]) for pk in sorted(primary_key))`, after
//! `kafka_engine._encode_row` has turned timestamps into timezone-aware datetimes, naive ones as
//! UTC. The key picks the partition, so a primary key written by both clients only keeps its
//! order if both build the same key.

use std::fmt::Write;
use std::str::FromStr;

use arrow::array::timezone::Tz;
use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, LargeStringArray, RecordBatch, StringArray,
    StringViewArray, UInt64Array,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Int64Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt64Type,
};
use chrono::{DateTime, NaiveDate, Offset, TimeZone, Utc};

use crate::{PYTHON_DAYS, PYTHON_MICROS, Result, check_python_range, unsupported};

/// Builds the key of each row of one record batch.
pub struct KeyBuilder {
    columns: Vec<KeyColumn>,
}

enum KeyColumn {
    Int(Int64Array),
    UInt(UInt64Array),
    Bool(BooleanArray),
    Utf8(StringArray),
    LargeUtf8(LargeStringArray),
    Utf8View(StringViewArray),
    Date(Int64Array),
    Timestamp {
        micros: Int64Array,
        timezone: Option<Tz>,
    },
}

impl KeyBuilder {
    /// Fails with [`Unsupported`](crate::Unsupported) for a primary key column missing from
    /// `batch` or of a type whose Python `str()` this does not reproduce (decimal, binary, ...).
    pub fn new(batch: &RecordBatch, primary_key: &[String]) -> Result<Self> {
        let mut names: Vec<&String> = primary_key.iter().collect();
        names.sort();
        let columns = names
            .into_iter()
            .map(|name| {
                let column = batch.column_by_name(name).ok_or_else(|| {
                    unsupported(format!("primary key {name} missing from the data"))
                })?;
                KeyColumn::new(name, column)
            })
            .collect::<Result<_>>()?;
        Ok(Self { columns })
    }

    /// Replace the contents of `key` with the key of `row`.
    pub fn write_key(&self, row: usize, key: &mut String) {
        key.clear();
        for column in &self.columns {
            column.write(row, key);
        }
    }
}

fn floored_micros(array: &ArrayRef, unit: &TimeUnit) -> Int64Array {
    match unit {
        TimeUnit::Second => array
            .as_primitive::<TimestampSecondType>()
            .unary(|s| s.saturating_mul(1_000_000)),
        TimeUnit::Millisecond => array
            .as_primitive::<TimestampMillisecondType>()
            .unary(|ms| ms.saturating_mul(1_000)),
        TimeUnit::Microsecond => array
            .as_primitive::<TimestampMicrosecondType>()
            .unary(|us| us),
        TimeUnit::Nanosecond => array
            .as_primitive::<TimestampNanosecondType>()
            .unary(|ns| ns.div_euclid(1_000)),
    }
}

impl KeyColumn {
    fn new(name: &str, column: &ArrayRef) -> Result<Self> {
        let column = match column.data_type() {
            DataType::Dictionary(_, value_type) => arrow::compute::cast(column, value_type)?,
            _ => column.clone(),
        };
        let data_type = column.data_type();
        Ok(match data_type {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => KeyColumn::Int(
                arrow::compute::cast(&column, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone(),
            ),
            DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => {
                KeyColumn::UInt(
                    arrow::compute::cast(&column, &DataType::UInt64)?
                        .as_primitive::<UInt64Type>()
                        .clone(),
                )
            }
            // Rust and Python print a float halfway between two shortest spellings differently
            // (2**50 + 0.25 is 1125899906842624.3 against Python's .2), and the key decides the
            // partition. A pandas object column of ints and floats arrives here as floats too.
            DataType::Float16 | DataType::Float32 | DataType::Float64 => {
                return Err(unsupported(format!("floating-point primary key {name}")));
            }
            DataType::Boolean => KeyColumn::Bool(column.as_boolean().clone()),
            DataType::Utf8 => KeyColumn::Utf8(column.as_string::<i32>().clone()),
            DataType::LargeUtf8 => KeyColumn::LargeUtf8(column.as_string::<i64>().clone()),
            DataType::Utf8View => KeyColumn::Utf8View(column.as_string_view().clone()),
            DataType::Date32 | DataType::Date64 => {
                let days = match data_type {
                    DataType::Date32 => column
                        .as_primitive::<Date32Type>()
                        .unary(|days| days as i64),
                    _ => column
                        .as_primitive::<Date64Type>()
                        .unary(|ms| ms.div_euclid(86_400_000)),
                };
                check_python_range(&days, &PYTHON_DAYS, &format!("primary key {name}"))?;
                KeyColumn::Date(days)
            }
            DataType::Timestamp(unit, timezone) => KeyColumn::Timestamp {
                micros: {
                    let micros = floored_micros(&column, unit);
                    check_python_range(&micros, &PYTHON_MICROS, &format!("primary key {name}"))?;
                    micros
                },
                timezone: timezone
                    .as_deref()
                    .map(Tz::from_str)
                    .transpose()
                    .map_err(|e| unsupported(format!("timezone of {name}: {e}")))?,
            },
            other => {
                return Err(unsupported(format!("primary key {name} of type {other}")));
            }
        })
    }

    fn write(&self, row: usize, key: &mut String) {
        macro_rules! valid_or_none {
            ($array:expr) => {
                if $array.is_null(row) {
                    key.push_str("None");
                    return;
                }
            };
        }
        match self {
            KeyColumn::Int(values) => {
                valid_or_none!(values);
                let _ = write!(key, "{}", values.value(row));
            }
            KeyColumn::UInt(values) => {
                valid_or_none!(values);
                let _ = write!(key, "{}", values.value(row));
            }
            KeyColumn::Bool(values) => {
                valid_or_none!(values);
                key.push_str(if values.value(row) { "True" } else { "False" });
            }
            KeyColumn::Utf8(values) => {
                valid_or_none!(values);
                key.push_str(values.value(row));
            }
            KeyColumn::LargeUtf8(values) => {
                valid_or_none!(values);
                key.push_str(values.value(row));
            }
            KeyColumn::Utf8View(values) => {
                valid_or_none!(values);
                key.push_str(values.value(row));
            }
            KeyColumn::Date(days) => {
                valid_or_none!(days);
                let date = NaiveDate::from_ymd_opt(1970, 1, 1)
                    .and_then(|epoch| {
                        epoch.checked_add_signed(chrono::TimeDelta::days(days.value(row)))
                    })
                    .unwrap_or(NaiveDate::MIN);
                let _ = write!(key, "{}", date.format("%Y-%m-%d"));
            }
            KeyColumn::Timestamp { micros, timezone } => {
                valid_or_none!(micros);
                let instant = DateTime::<Utc>::from_timestamp_micros(micros.value(row))
                    .unwrap_or(DateTime::<Utc>::MIN_UTC);
                match timezone {
                    Some(tz) => push_python_datetime(&instant.with_timezone(tz), key),
                    None => push_python_datetime(&instant, key),
                }
            }
        }
    }
}

// datetime.__str__: "YYYY-MM-DD HH:MM:SS[.ffffff]+HH:MM[:SS]", the seconds of the offset only when
// it has some, as historical local mean times do.
fn push_python_datetime<T: TimeZone>(datetime: &DateTime<T>, key: &mut String)
where
    T::Offset: std::fmt::Display,
{
    let _ = write!(key, "{}", datetime.format("%Y-%m-%d %H:%M:%S"));
    let micros = datetime.timestamp_subsec_micros();
    if micros != 0 {
        let _ = write!(key, ".{micros:06}");
    }
    let offset = datetime.offset().fix().local_minus_utc();
    let sign = if offset < 0 { '-' } else { '+' };
    let offset = offset.unsigned_abs();
    let _ = write!(key, "{sign}{:02}:{:02}", offset / 3600, offset / 60 % 60);
    if !offset.is_multiple_of(60) {
        let _ = write!(key, ":{:02}", offset % 60);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::{Date32Array, Float64Array, Int32Array, TimestampMicrosecondArray};
    use arrow::datatypes::{Field, Schema};

    fn key_of(batch: &RecordBatch, primary_key: &[&str], row: usize) -> String {
        let primary_key: Vec<String> = primary_key.iter().map(|s| s.to_string()).collect();
        let builder = KeyBuilder::new(batch, &primary_key).unwrap();
        let mut key = String::new();
        builder.write_key(row, &mut key);
        key
    }

    #[test]
    fn composite_keys_sort_primary_key_names() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", DataType::Utf8, true),
            Field::new("a", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("x"), None])),
                Arc::new(Int32Array::from(vec![Some(7), None])),
            ],
        )
        .unwrap();
        assert_eq!(key_of(&batch, &["b", "a"], 0), "7x");
        assert_eq!(key_of(&batch, &["b", "a"], 1), "NoneNone");
    }

    #[test]
    fn refuses_a_floating_point_key() {
        let schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Float64, true)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Float64Array::from(vec![2.0]))]).unwrap();
        assert!(KeyBuilder::new(&batch, &["c".to_string()]).is_err());
    }

    #[test]
    fn refuses_dates_and_timestamps_python_cannot_hold() {
        let key = |array: ArrayRef| {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "k",
                array.data_type().clone(),
                true,
            )]));
            let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
            KeyBuilder::new(&batch, &["k".to_string()]).map(|builder| {
                let mut key = String::new();
                builder.write_key(0, &mut key);
                key
            })
        };
        let day = |days: i64| Arc::new(Date32Array::from(vec![days as i32])) as ArrayRef;
        let micros = |us| Arc::new(TimestampMicrosecondArray::from(vec![us])) as ArrayRef;
        assert_eq!(key(day(*PYTHON_DAYS.end())).unwrap(), "9999-12-31");
        assert_eq!(key(day(*PYTHON_DAYS.start())).unwrap(), "0001-01-01");
        assert!(key(day(*PYTHON_DAYS.end() + 1)).is_err());
        assert!(key(day(*PYTHON_DAYS.start() - 1)).is_err());
        assert_eq!(
            key(micros(*PYTHON_MICROS.end())).unwrap(),
            "9999-12-31 23:59:59.999999+00:00"
        );
        assert_eq!(
            key(micros(*PYTHON_MICROS.start())).unwrap(),
            "0001-01-01 00:00:00+00:00"
        );
        assert!(key(micros(*PYTHON_MICROS.end() + 1)).is_err());
        assert!(key(micros(*PYTHON_MICROS.start() - 1)).is_err());
        // A null slot holds no value to check.
        let null = Arc::new(Date32Array::from(vec![None::<i32>])) as ArrayRef;
        assert_eq!(key(null).unwrap(), "None");
    }

    #[test]
    fn timestamps_and_dates_print_like_python() {
        let schema = Arc::new(Schema::new(vec![
            Field::new(
                "naive",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
            Field::new(
                "zoned",
                DataType::Timestamp(TimeUnit::Microsecond, Some("Europe/Stockholm".into())),
                false,
            ),
            Field::new("day", DataType::Date32, false),
        ]));
        // 2024-01-02 03:04:05.000006 UTC
        let micros = 1_704_164_645_000_006;
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![micros])),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![micros - 6])
                        .with_timezone("Europe/Stockholm"),
                ),
                Arc::new(Date32Array::from(vec![19_724])),
            ],
        )
        .unwrap();
        assert_eq!(
            key_of(&batch, &["naive"], 0),
            "2024-01-02 03:04:05.000006+00:00"
        );
        assert_eq!(key_of(&batch, &["zoned"], 0), "2024-01-02 04:04:05+01:00");
        assert_eq!(key_of(&batch, &["day"], 0), "2024-01-02");
    }

    #[test]
    fn an_offset_with_seconds_keeps_them() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "zoned",
            DataType::Timestamp(TimeUnit::Microsecond, Some("Africa/Monrovia".into())),
            false,
        )]));
        // 1971-06-01 00:00:00 UTC, when Monrovia's offset was -00:44:30.
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(
                TimestampMicrosecondArray::from(vec![44_582_400_000_000])
                    .with_timezone("Africa/Monrovia"),
            )],
        )
        .unwrap();
        assert_eq!(
            key_of(&batch, &["zoned"], 0),
            "1971-05-31 23:15:30-00:44:30"
        );
    }
}
