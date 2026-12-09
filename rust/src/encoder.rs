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

//! Avro binary encoding of Arrow rows against a feature group's subject schema.
//!
//! The bytes are those hopsworks-api writes with fastavro (`kafka_engine._encode_row`), including
//! its encoding of complex features: an array, map or struct feature is encoded on its own with
//! the feature's `["null", T]` schema, and the result is embedded as a `["null", "bytes"]` field.
//!
//! Every input the encoder cannot reproduce exactly is rejected with
//! [`Unsupported`](crate::Unsupported) when the encoder is built, never while encoding, so a
//! caller can fall back to fastavro before any record of the write has been produced.

use crate::avro::AvroType;
use std::ops::RangeInclusive;

use crate::{PYTHON_DAYS, PYTHON_MICROS, Result, check_python_range, unsupported};
use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BooleanArray, Decimal128Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int64Array, LargeBinaryArray,
    LargeStringArray, PrimitiveArray, RecordBatch, StringArray, StringViewArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Date64Type, Decimal128Type, Float64Type, Int64Type,
    TimeUnit, TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
    TimestampSecondType,
};

const MICROS_PER_DAY: i64 = 86_400_000_000;
const MILLIS_PER_DAY: i64 = 86_400_000;

/// Encodes the rows of one record batch.
pub struct RowEncoder {
    fields: Vec<FieldEncoder>,
    scratch: Vec<u8>,
}

enum FieldEncoder {
    Plain(ValueEncoder),
    /// A complex feature: its value encoded with its own schema, written as `["null", "bytes"]`.
    Complex(ValueEncoder),
}

impl RowEncoder {
    /// Validate `batch` against `schema` and prepare its columns for encoding.
    ///
    /// `complex_features` are the features hopsworks-api encodes separately
    /// (`FeatureGroup.get_complex_features`).
    /// A schema field the batch has no column for is written as null, as fastavro writes a key
    /// missing from the row dict; a missing complex feature is rejected, as hopsworks-api raises
    /// a `KeyError` for it.
    pub fn new(
        schema: &AvroType,
        complex_features: &[String],
        batch: &RecordBatch,
    ) -> Result<Self> {
        let fields = schema
            .record_fields()
            .ok_or_else(|| unsupported("a subject schema that is not a record"))?;
        let fields = fields
            .iter()
            .map(|field| {
                let column = batch.column_by_name(&field.name);
                if complex_features.contains(&field.name) {
                    let column = column.ok_or_else(|| {
                        unsupported(format!(
                            "complex feature {} missing from the data",
                            field.name
                        ))
                    })?;
                    Ok(FieldEncoder::Complex(ValueEncoder::new(&field.ty, column)?))
                } else {
                    match column {
                        Some(column) => {
                            Ok(FieldEncoder::Plain(ValueEncoder::new(&field.ty, column)?))
                        }
                        None => Ok(FieldEncoder::Plain(ValueEncoder::absent(
                            &field.ty,
                            &field.name,
                        )?)),
                    }
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            fields,
            scratch: Vec::new(),
        })
    }

    /// Append the Avro encoding of `row` to `out`.
    pub fn encode_row(&mut self, row: usize, out: &mut Vec<u8>) {
        let Self { fields, scratch } = self;
        for field in fields.iter() {
            match field {
                FieldEncoder::Plain(encoder) => encoder.encode(row, out),
                FieldEncoder::Complex(encoder) => {
                    scratch.clear();
                    encoder.encode(row, scratch);
                    // Branch 1 of ["null", "bytes"]: a null complex value still encodes to the
                    // one byte of its own null branch, so the outer field is never null.
                    write_long(out, 1);
                    write_bytes(out, scratch);
                }
            }
        }
    }
}

enum ValueEncoder {
    Nullable {
        nulls: Option<NullBuffer>,
        null_index: i64,
        inner: Box<ValueEncoder>,
    },
    AlwaysNull {
        null_index: i64,
    },
    Boolean(BooleanArray),
    /// Avro int, long, date and timestamp-micros share the zigzag varint encoding.
    Long(Int64Array),
    Float(Float32Array),
    Double(Float64Array),
    Utf8(StringArray),
    LargeUtf8(LargeStringArray),
    Utf8View(StringViewArray),
    Binary(BinaryArray),
    LargeBinary(LargeBinaryArray),
    BinaryView(BinaryViewArray),
    FixedSizeBinary(FixedSizeBinaryArray),
    Decimal {
        values: Decimal128Array,
        multiplier: i128,
    },
    List {
        offsets: ListOffsets,
        items: Box<ValueEncoder>,
    },
    Map {
        offsets: OffsetBuffer<i32>,
        keys: StringArray,
        values: Box<ValueEncoder>,
    },
    Record(Vec<ValueEncoder>),
}

enum ListOffsets {
    Small(OffsetBuffer<i32>),
    Large(OffsetBuffer<i64>),
    Fixed(usize),
}

impl ListOffsets {
    fn range(&self, row: usize) -> (usize, usize) {
        match self {
            ListOffsets::Small(offsets) => (offsets[row] as usize, offsets[row + 1] as usize),
            ListOffsets::Large(offsets) => (offsets[row] as usize, offsets[row + 1] as usize),
            ListOffsets::Fixed(size) => (row * size, (row + 1) * size),
        }
    }
}

fn strict_cast(array: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(array, to, &options)
        .map_err(|e| unsupported(format!("Arrow {} as {to}: {e}", array.data_type())))
}

fn without_dictionary(array: &ArrayRef) -> Result<ArrayRef> {
    match array.data_type() {
        DataType::Dictionary(_, value_type) => strict_cast(array, value_type),
        _ => Ok(array.clone()),
    }
}

fn is_utc(timezone: &Option<std::sync::Arc<str>>) -> bool {
    matches!(
        timezone.as_deref(),
        None | Some("UTC" | "+00:00" | "Z" | "Etc/UTC")
    )
}

fn map_to_long<T: ArrowPrimitiveType>(
    array: &ArrayRef,
    convert: impl Fn(T::Native) -> Option<i64>,
) -> Result<ValueEncoder> {
    let converted: Int64Array = array
        .as_primitive::<T>()
        .try_unary(|value| {
            convert(value).ok_or_else(|| {
                arrow::error::ArrowError::ComputeError("value out of the int64 range".into())
            })
        })
        .map_err(|e| unsupported(e.to_string()))?;
    Ok(ValueEncoder::Long(converted))
}

fn timestamp_micros(array: &ArrayRef, unit: &TimeUnit) -> Result<ValueEncoder> {
    let micros = match unit {
        TimeUnit::Second => map_to_long::<TimestampSecondType>(array, |s| s.checked_mul(1_000_000)),
        TimeUnit::Millisecond => {
            map_to_long::<TimestampMillisecondType>(array, |ms| ms.checked_mul(1_000))
        }
        TimeUnit::Microsecond => map_to_long::<TimestampMicrosecondType>(array, Some),
        // pandas drops the nanoseconds of a Timestamp it converts to datetime, flooring.
        TimeUnit::Nanosecond => {
            map_to_long::<TimestampNanosecondType>(array, |ns| Some(ns.div_euclid(1_000)))
        }
    }?;
    in_python_range(micros, &PYTHON_MICROS, "timestamp")
}

fn in_python_range(
    encoder: ValueEncoder,
    range: &RangeInclusive<i64>,
    what: &str,
) -> Result<ValueEncoder> {
    let ValueEncoder::Long(values) = &encoder else {
        unreachable!("map_to_long makes a Long")
    };
    check_python_range(values, range, what)?;
    Ok(encoder)
}

fn decimal_digits(value: i128) -> u32 {
    value
        .unsigned_abs()
        .checked_ilog10()
        .map_or(1, |log| log + 1)
}

impl ValueEncoder {
    fn absent(ty: &AvroType, name: &str) -> Result<Self> {
        match ty {
            AvroType::Nullable { null_index, .. } => Ok(ValueEncoder::AlwaysNull {
                null_index: *null_index,
            }),
            _ => Err(unsupported(format!(
                "non-nullable field {name} missing from the data"
            ))),
        }
    }

    fn new(ty: &AvroType, array: &ArrayRef) -> Result<Self> {
        let array = without_dictionary(array)?;
        match ty {
            // pyarrow types a column of nothing but None as null.
            AvroType::Nullable { null_index, .. } if array.data_type() == &DataType::Null => {
                Ok(ValueEncoder::AlwaysNull {
                    null_index: *null_index,
                })
            }
            AvroType::Nullable { inner, null_index } => Ok(ValueEncoder::Nullable {
                nulls: array.logical_nulls().filter(|nulls| nulls.null_count() > 0),
                null_index: *null_index,
                inner: Box::new(Self::non_null(inner, &array)?),
            }),
            _ if array.logical_null_count() > 0 => {
                Err(unsupported(format!("null values for non-nullable {ty:?}")))
            }
            _ => Self::non_null(ty, &array),
        }
    }

    // Valid slots of `array` only: the caller writes the null branch for the others.
    fn non_null(ty: &AvroType, array: &ArrayRef) -> Result<Self> {
        let data_type = array.data_type();
        Ok(match (ty, data_type) {
            (AvroType::Boolean, DataType::Boolean) => {
                ValueEncoder::Boolean(array.as_boolean().clone())
            }
            (AvroType::Int | AvroType::Long, dt) if dt.is_integer() => {
                let longs = strict_cast(array, &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone();
                // fastavro refuses a value of an int field outside 32 bits, so the row loop raises.
                if matches!(ty, AvroType::Int)
                    && longs.iter().flatten().any(|v| i32::try_from(v).is_err())
                {
                    return Err(unsupported("a value beyond the range of an Avro int"));
                }
                ValueEncoder::Long(longs)
            }
            (AvroType::Float, dt) if dt.is_floating() || dt.is_integer() => {
                // Through float64, as Python converts the value to a float before packing it.
                let doubles = strict_cast(array, &DataType::Float64)?;
                let doubles = doubles.as_primitive::<Float64Type>();
                // struct.pack("<f") raises for a finite double beyond the float range.
                if doubles
                    .iter()
                    .flatten()
                    .any(|v| v.is_finite() && (v as f32).is_infinite())
                {
                    return Err(unsupported("a double beyond the float range"));
                }
                ValueEncoder::Float(doubles.unary(|v| v as f32))
            }
            (AvroType::Double, dt) if dt.is_floating() || dt.is_integer() => ValueEncoder::Double(
                strict_cast(array, &DataType::Float64)?
                    .as_primitive::<Float64Type>()
                    .clone(),
            ),
            (AvroType::String, DataType::Utf8) => {
                ValueEncoder::Utf8(array.as_string::<i32>().clone())
            }
            (AvroType::String, DataType::LargeUtf8) => {
                ValueEncoder::LargeUtf8(array.as_string::<i64>().clone())
            }
            (AvroType::String, DataType::Utf8View) => {
                ValueEncoder::Utf8View(array.as_string_view().clone())
            }
            (AvroType::Bytes, DataType::Binary) => {
                ValueEncoder::Binary(array.as_binary::<i32>().clone())
            }
            (AvroType::Bytes, DataType::LargeBinary) => {
                ValueEncoder::LargeBinary(array.as_binary::<i64>().clone())
            }
            (AvroType::Bytes, DataType::BinaryView) => {
                ValueEncoder::BinaryView(array.as_binary_view().clone())
            }
            (AvroType::Bytes, DataType::FixedSizeBinary(_)) => {
                ValueEncoder::FixedSizeBinary(array.as_fixed_size_binary().clone())
            }
            (AvroType::Date, DataType::Date32) => in_python_range(
                map_to_long::<Date32Type>(array, |d| Some(d as i64))?,
                &PYTHON_DAYS,
                "date",
            )?,
            (AvroType::Date, DataType::Date64) => in_python_range(
                map_to_long::<Date64Type>(array, |ms| Some(ms.div_euclid(MILLIS_PER_DAY)))?,
                &PYTHON_DAYS,
                "date",
            )?,
            // fastavro takes the date of a datetime in its own timezone, which only the UTC
            // and naive cases reproduce without a timezone database.
            (AvroType::Date, DataType::Timestamp(unit, timezone)) if is_utc(timezone) => {
                let ValueEncoder::Long(micros) = timestamp_micros(array, unit)? else {
                    unreachable!()
                };
                ValueEncoder::Long(micros.unary(|us| us.div_euclid(MICROS_PER_DAY)))
            }
            // A naive timestamp is read as UTC (hopsworks-api sets tzinfo=UTC), which is its
            // raw Arrow value, as is the instant of a zoned one.
            (AvroType::TimestampMicros, DataType::Timestamp(unit, _)) => {
                timestamp_micros(array, unit)?
            }
            (AvroType::Decimal { precision, scale }, DataType::Decimal128(_, source_scale)) => {
                Self::decimal(
                    array.as_primitive::<Decimal128Type>(),
                    *precision,
                    *scale,
                    *source_scale,
                )?
            }
            (AvroType::Decimal { .. }, DataType::Decimal256(source_precision, source_scale))
                if *source_precision <= 38 =>
            {
                let narrowed = strict_cast(
                    array,
                    &DataType::Decimal128(*source_precision, *source_scale),
                )?;
                Self::non_null(ty, &narrowed)?
            }
            (AvroType::Array(item), DataType::List(_)) => {
                let list = array.as_list::<i32>();
                ValueEncoder::List {
                    offsets: ListOffsets::Small(list.offsets().clone()),
                    items: Box::new(Self::new(item, list.values())?),
                }
            }
            (AvroType::Array(item), DataType::LargeList(_)) => {
                let list = array.as_list::<i64>();
                ValueEncoder::List {
                    offsets: ListOffsets::Large(list.offsets().clone()),
                    items: Box::new(Self::new(item, list.values())?),
                }
            }
            (AvroType::Array(item), DataType::FixedSizeList(_, size)) => {
                let list = array.as_fixed_size_list();
                ValueEncoder::List {
                    offsets: ListOffsets::Fixed(*size as usize),
                    items: Box::new(Self::new(item, list.values())?),
                }
            }
            (AvroType::Map(values), DataType::Map(_, _)) => {
                let map = array.as_map();
                let keys = strict_cast(&without_dictionary(map.keys())?, &DataType::Utf8)?;
                ValueEncoder::Map {
                    offsets: map.offsets().clone(),
                    keys: keys.as_string::<i32>().clone(),
                    values: Box::new(Self::new(values, map.values())?),
                }
            }
            (AvroType::Record(fields), DataType::Struct(_)) => {
                let record = array.as_struct();
                ValueEncoder::Record(
                    fields
                        .iter()
                        .map(|field| match record.column_by_name(&field.name) {
                            Some(child) => Self::new(&field.ty, child),
                            None => Self::absent(&field.ty, &field.name),
                        })
                        .collect::<Result<_>>()?,
                )
            }
            (ty, data_type) => {
                return Err(unsupported(format!("Avro {ty:?} from Arrow {data_type}")));
            }
        })
    }

    // fastavro raises when a value has more digits than the precision or more fractional digits
    // than the scale. Arrow can hold a value with more trailing zeros than the Python Decimal it
    // came from, so this rejects a superset of what fastavro rejects, never a subset.
    fn decimal(
        array: &PrimitiveArray<Decimal128Type>,
        precision: u32,
        scale: u32,
        source_scale: i8,
    ) -> Result<Self> {
        if source_scale < 0 || source_scale as u32 > scale {
            return Err(unsupported(format!(
                "decimal of scale {source_scale} into scale {scale}"
            )));
        }
        let multiplier = 10i128.pow(scale - source_scale as u32);
        for value in array.iter().flatten() {
            if decimal_digits(value) > precision || value.checked_mul(multiplier).is_none() {
                return Err(unsupported(format!(
                    "decimal {value} (scale {source_scale}) beyond precision {precision}"
                )));
            }
        }
        Ok(ValueEncoder::Decimal {
            values: array.clone(),
            multiplier,
        })
    }

    fn encode(&self, row: usize, out: &mut Vec<u8>) {
        match self {
            ValueEncoder::Nullable {
                nulls,
                null_index,
                inner,
            } => {
                if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
                    write_long(out, *null_index);
                } else {
                    write_long(out, 1 - *null_index);
                    inner.encode(row, out);
                }
            }
            ValueEncoder::AlwaysNull { null_index } => write_long(out, *null_index),
            ValueEncoder::Boolean(values) => out.push(values.value(row) as u8),
            ValueEncoder::Long(values) => write_long(out, values.value(row)),
            ValueEncoder::Float(values) => out.extend_from_slice(&values.value(row).to_le_bytes()),
            ValueEncoder::Double(values) => out.extend_from_slice(&values.value(row).to_le_bytes()),
            ValueEncoder::Utf8(values) => write_bytes(out, values.value(row).as_bytes()),
            ValueEncoder::LargeUtf8(values) => write_bytes(out, values.value(row).as_bytes()),
            ValueEncoder::Utf8View(values) => write_bytes(out, values.value(row).as_bytes()),
            ValueEncoder::Binary(values) => write_bytes(out, values.value(row)),
            ValueEncoder::LargeBinary(values) => write_bytes(out, values.value(row)),
            ValueEncoder::BinaryView(values) => write_bytes(out, values.value(row)),
            ValueEncoder::FixedSizeBinary(values) => write_bytes(out, values.value(row)),
            ValueEncoder::Decimal { values, multiplier } => {
                write_decimal(out, values.value(row) * multiplier)
            }
            ValueEncoder::List { offsets, items } => {
                let (start, end) = offsets.range(row);
                if end > start {
                    write_long(out, (end - start) as i64);
                    for item in start..end {
                        items.encode(item, out);
                    }
                }
                write_long(out, 0);
            }
            ValueEncoder::Map {
                offsets,
                keys,
                values,
            } => {
                let (start, end) = (offsets[row] as usize, offsets[row + 1] as usize);
                if end > start {
                    write_long(out, (end - start) as i64);
                    for entry in start..end {
                        write_bytes(out, keys.value(entry).as_bytes());
                        values.encode(entry, out);
                    }
                }
                write_long(out, 0);
            }
            ValueEncoder::Record(fields) => {
                for field in fields {
                    field.encode(row, out);
                }
            }
        }
    }
}

#[inline]
pub(crate) fn write_long(out: &mut Vec<u8>, value: i64) {
    let mut zigzag = ((value << 1) ^ (value >> 63)) as u64;
    while zigzag >= 0x80 {
        out.push((zigzag as u8) | 0x80);
        zigzag >>= 7;
    }
    out.push(zigzag as u8);
}

#[inline]
fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    write_long(out, bytes.len() as i64);
    out.extend_from_slice(bytes);
}

// fastavro's prepare_bytes_decimal sizes the value as (bit_length(|v|) + 8) // 8 bytes, which is
// one byte more than two's complement needs for some negative values (-128 is ff 80).
fn write_decimal(out: &mut Vec<u8>, unscaled: i128) {
    let bit_length = 128 - unscaled.unsigned_abs().leading_zeros() as usize;
    let size = (bit_length + 8) / 8;
    let bytes = unscaled.to_be_bytes();
    write_bytes(out, &bytes[16 - size..]);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zigzag_varints() {
        for (value, expected) in [
            (0i64, vec![0x00]),
            (-1, vec![0x01]),
            (1, vec![0x02]),
            (-64, vec![0x7f]),
            (64, vec![0x80, 0x01]),
            (
                i64::MAX,
                vec![0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01],
            ),
        ] {
            let mut out = Vec::new();
            write_long(&mut out, value);
            assert_eq!(out, expected, "{value}");
        }
    }

    #[test]
    fn decimals_size_like_fastavro() {
        for (value, expected) in [
            (0i128, vec![0x00]),
            (127, vec![0x7f]),
            (128, vec![0x00, 0x80]),
            (-128, vec![0xff, 0x80]),
            (-129, vec![0xff, 0x7f]),
            (12345, vec![0x30, 0x39]),
        ] {
            let mut out = Vec::new();
            write_decimal(&mut out, value);
            assert_eq!(out[0] as usize, expected.len() * 2, "{value}");
            assert_eq!(&out[1..], expected.as_slice(), "{value}");
        }
    }

    #[test]
    fn refuses_dates_and_timestamps_python_cannot_hold() {
        use arrow::array::{Date32Array, Date64Array, TimestampSecondArray};
        use std::sync::Arc;

        let encodes = |ty: &AvroType, array: ArrayRef| ValueEncoder::non_null(ty, &array).is_ok();
        let days = |days: i64| Arc::new(Date32Array::from(vec![days as i32])) as ArrayRef;
        let millis =
            |days: i64| Arc::new(Date64Array::from(vec![days * MILLIS_PER_DAY])) as ArrayRef;
        let seconds = |seconds| Arc::new(TimestampSecondArray::from(vec![seconds])) as ArrayRef;
        for day in [days, millis] {
            assert!(encodes(&AvroType::Date, day(*PYTHON_DAYS.end())));
            assert!(encodes(&AvroType::Date, day(*PYTHON_DAYS.start())));
            assert!(!encodes(&AvroType::Date, day(*PYTHON_DAYS.end() + 1)));
            assert!(!encodes(&AvroType::Date, day(*PYTHON_DAYS.start() - 1)));
        }
        let last_second = PYTHON_MICROS.end().div_euclid(1_000_000);
        let first_second = PYTHON_MICROS.start() / 1_000_000;
        for ty in [AvroType::TimestampMicros, AvroType::Date] {
            assert!(encodes(&ty, seconds(last_second)));
            assert!(encodes(&ty, seconds(first_second)));
            assert!(!encodes(&ty, seconds(last_second + 1)));
            assert!(!encodes(&ty, seconds(first_second - 1)));
        }
    }

    #[test]
    fn decimal_digit_count() {
        assert_eq!(decimal_digits(0), 1);
        assert_eq!(decimal_digits(9), 1);
        assert_eq!(decimal_digits(-10), 2);
        assert_eq!(decimal_digits(i128::MIN), 39);
    }
}
