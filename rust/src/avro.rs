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

//! The subset of Avro schemas a feature group subject uses, parsed from its JSON.
//!
//! The backend builds every field, array item, map value and struct field as a
//! `["null", T]` union (`AvroSchemaConstructorController.toAvro` in hopsworks-ee), with
//! `date`, `timestamp-micros` and `decimal` as the only logical types.
//! Anything outside that subset is reported as [`Unsupported`](crate::Unsupported), so a caller
//! can fall back to another encoder instead of writing records the consumers would read
//! differently.

use serde_json::{Map, Value};
use std::collections::HashMap;

use crate::{Result, unsupported};

#[derive(Debug, Clone, PartialEq)]
pub enum AvroType {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    /// `int` with logical type `date`: days since the epoch.
    Date,
    /// `long` with logical type `timestamp-micros`: microseconds since the epoch, UTC.
    TimestampMicros,
    /// `bytes` with logical type `decimal`: the unscaled value, big-endian two's complement.
    Decimal {
        precision: u32,
        scale: u32,
    },
    Array(Box<AvroType>),
    Map(Box<AvroType>),
    Record(Vec<AvroField>),
    /// A two-branch union of `null` and one other type.
    Nullable {
        inner: Box<AvroType>,
        null_index: i64,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct AvroField {
    pub name: String,
    pub ty: AvroType,
}

impl AvroType {
    pub fn record_fields(&self) -> Option<&[AvroField]> {
        match self {
            AvroType::Record(fields) => Some(fields),
            _ => None,
        }
    }
}

/// Parse an Avro schema from its JSON text.
pub fn parse_schema(json: &str) -> Result<AvroType> {
    let value: Value = serde_json::from_str(json)?;
    Parser::default().parse(&value, None)
}

#[derive(Default)]
struct Parser {
    named: HashMap<String, AvroType>,
}

impl Parser {
    fn parse(&mut self, value: &Value, namespace: Option<&str>) -> Result<AvroType> {
        match value {
            Value::String(name) => self.parse_name(name, namespace),
            Value::Array(branches) => self.parse_union(branches, namespace),
            Value::Object(object) => self.parse_object(object, namespace),
            other => Err(unsupported(format!("schema node {other}"))),
        }
    }

    fn parse_name(&self, name: &str, namespace: Option<&str>) -> Result<AvroType> {
        Ok(match name {
            "null" => AvroType::Null,
            "boolean" => AvroType::Boolean,
            "int" => AvroType::Int,
            "long" => AvroType::Long,
            "float" => AvroType::Float,
            "double" => AvroType::Double,
            "bytes" => AvroType::Bytes,
            "string" => AvroType::String,
            reference => {
                let full_name = match namespace {
                    Some(ns) if !reference.contains('.') => format!("{ns}.{reference}"),
                    _ => reference.to_string(),
                };
                self.named
                    .get(&full_name)
                    .or_else(|| self.named.get(reference))
                    .cloned()
                    .ok_or_else(|| unsupported(format!("type {reference}")))?
            }
        })
    }

    fn parse_union(&mut self, branches: &[Value], namespace: Option<&str>) -> Result<AvroType> {
        let null_index = branches
            .iter()
            .position(|branch| branch.as_str() == Some("null"));
        match (branches.len(), null_index) {
            (2, Some(null_index)) => {
                let inner = self.parse(&branches[1 - null_index], namespace)?;
                Ok(AvroType::Nullable {
                    inner: Box::new(inner),
                    null_index: null_index as i64,
                })
            }
            _ => Err(unsupported(format!(
                "union {}",
                Value::Array(branches.to_vec())
            ))),
        }
    }

    fn parse_object(
        &mut self,
        object: &Map<String, Value>,
        namespace: Option<&str>,
    ) -> Result<AvroType> {
        let type_name = match object.get("type") {
            Some(Value::String(type_name)) => type_name.as_str(),
            Some(nested) => return self.parse(nested, namespace),
            None => return Err(unsupported("schema object without a type")),
        };
        let logical_type = object.get("logicalType").and_then(Value::as_str);
        match (type_name, logical_type) {
            ("int", Some("date")) => Ok(AvroType::Date),
            ("long", Some("timestamp-micros")) => Ok(AvroType::TimestampMicros),
            ("bytes", Some("decimal")) => {
                let precision = object
                    .get("precision")
                    .and_then(Value::as_u64)
                    .ok_or_else(|| unsupported("decimal without a precision"))?;
                let scale = object.get("scale").and_then(Value::as_u64).unwrap_or(0);
                Ok(AvroType::Decimal {
                    precision: precision as u32,
                    scale: scale as u32,
                })
            }
            (_, Some(other)) => Err(unsupported(format!("logical type {other}"))),
            ("array", None) => {
                let items = object
                    .get("items")
                    .ok_or_else(|| unsupported("array without items"))?;
                Ok(AvroType::Array(Box::new(self.parse(items, namespace)?)))
            }
            ("map", None) => {
                let values = object
                    .get("values")
                    .ok_or_else(|| unsupported("map without values"))?;
                Ok(AvroType::Map(Box::new(self.parse(values, namespace)?)))
            }
            ("record", None) => self.parse_record(object, namespace),
            (primitive, None) => self.parse_name(primitive, namespace),
        }
    }

    fn parse_record(
        &mut self,
        object: &Map<String, Value>,
        namespace: Option<&str>,
    ) -> Result<AvroType> {
        let name = object
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| unsupported("record without a name"))?;
        let (full_name, record_namespace) = match name.rsplit_once('.') {
            Some((ns, _)) => (name.to_string(), Some(ns.to_string())),
            None => {
                let ns = object
                    .get("namespace")
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .or_else(|| namespace.map(str::to_string));
                let full_name = match &ns {
                    Some(ns) => format!("{ns}.{name}"),
                    None => name.to_string(),
                };
                (full_name, ns)
            }
        };
        let fields = object
            .get("fields")
            .and_then(Value::as_array)
            .ok_or_else(|| unsupported(format!("record {name} without fields")))?;
        let mut parsed = Vec::with_capacity(fields.len());
        for field in fields {
            let field_name = field
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| unsupported(format!("field without a name in {name}")))?;
            let field_type = field
                .get("type")
                .ok_or_else(|| unsupported(format!("field {field_name} without a type")))?;
            parsed.push(AvroField {
                name: field_name.to_string(),
                ty: self.parse(field_type, record_namespace.as_deref())?,
            });
        }
        let record = AvroType::Record(parsed);
        self.named.insert(full_name, record.clone());
        Ok(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Shape of a subject schema as AvroSchemaConstructorController.constructSchema writes it.
    const SCHEMA: &str = r#"{
      "type": "record", "name": "fg_1", "namespace": "proj_featurestore.db",
      "fields": [
        {"name": "id", "type": ["null", "long"]},
        {"name": "ts", "type": ["null", {"type": "long", "logicalType": "timestamp-micros"}]},
        {"name": "d", "type": ["null", {"type": "int", "logicalType": "date"}]},
        {"name": "amount", "type": ["null", {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}]},
        {"name": "tags", "type": ["null", {"type": "array", "items": ["null", "string"]}]},
        {"name": "attrs", "type": ["null", {"type": "map", "values": ["null", "double"]}]},
        {"name": "s", "type": ["null", {"type": "record", "name": "S_s", "namespace": "proj_featurestore.db",
          "fields": [{"name": "a", "type": ["null", "int"]}]}]}
      ]
    }"#;

    #[test]
    fn parses_the_feature_group_subset() {
        let schema = parse_schema(SCHEMA).unwrap();
        let fields = schema.record_fields().unwrap();
        assert_eq!(fields.len(), 7);
        let nullable = |inner| AvroType::Nullable {
            inner: Box::new(inner),
            null_index: 0,
        };
        assert_eq!(fields[0].ty, nullable(AvroType::Long));
        assert_eq!(fields[1].ty, nullable(AvroType::TimestampMicros));
        assert_eq!(fields[2].ty, nullable(AvroType::Date));
        assert_eq!(
            fields[3].ty,
            nullable(AvroType::Decimal {
                precision: 10,
                scale: 2
            })
        );
        assert_eq!(
            fields[4].ty,
            nullable(AvroType::Array(Box::new(nullable(AvroType::String))))
        );
        assert_eq!(
            fields[6].ty,
            nullable(AvroType::Record(vec![AvroField {
                name: "a".into(),
                ty: nullable(AvroType::Int)
            }]))
        );
    }

    #[test]
    fn rejects_what_it_cannot_encode() {
        for schema in [
            r#"["null", "int", "string"]"#,
            r#"{"type": "long", "logicalType": "timestamp-millis"}"#,
            r#"{"type": "enum", "name": "e", "symbols": ["a"]}"#,
            "not json",
        ] {
            assert!(parse_schema(schema).is_err(), "{schema}");
        }
    }
}
