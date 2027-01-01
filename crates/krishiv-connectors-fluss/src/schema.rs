// SPDX-License-Identifier: Apache-2.0
//! The columns and settings of a Fluss table, from the JSON the server describes it with.

use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, Field, Fields, Schema, SchemaRef, TimeUnit};
use krishiv_types::DataType;
use serde_json::Value;

use crate::error::FlussError;

/// The most levels of ARRAY, MAP and ROW in one column: as many as a Krishiv type has.
const MAX_DEPTH: usize = DataType::MAX_NESTING_DEPTH;

/// One column of one version of a table's schema.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Column {
    /// Stays the same when the table's schema changes.
    pub(crate) id: i32,
    pub(crate) name: String,
    pub(crate) nullable: bool,
    /// How the log stores it.
    pub(crate) stored: ArrowType,
    /// How Krishiv shows it.
    pub(crate) shown: DataType,
}

/// One version of a table's schema.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Columns {
    pub(crate) columns: Vec<Column>,
    primary_key: Vec<String>,
}

/// How the batches of a table's log are compressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Compression {
    Nothing,
    Lz4,
    Zstd,
}

/// What the connector needs to know of a log table.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Description {
    pub(crate) columns: Columns,
    /// The columns whose values choose the partition.
    pub(crate) partition_key: Vec<String>,
    /// The columns whose values choose the bucket; with none, any bucket is right.
    pub(crate) bucket_key: Vec<String>,
    pub(crate) buckets: i32,
    /// The table belongs to a data lake whose own rule, not Fluss's, chooses the bucket of a key.
    pub(crate) lake_buckets: bool,
    pub(crate) compression: Compression,
}

impl Columns {
    /// Reads `schema_json`.
    pub(crate) fn parse(json: &[u8]) -> Result<Self, FlussError> {
        Self::read(&serde_json::from_slice(json).map_err(|_| BAD_JSON)?)
    }

    fn read(node: &Value) -> Result<Self, FlussError> {
        let nodes = node
            .get("columns")
            .and_then(Value::as_array)
            .ok_or(NO_FIELD)?;
        let mut columns = Vec::with_capacity(nodes.len());
        for (at, node) in nodes.iter().enumerate() {
            let name = text(node, "name")?.to_owned();
            let kind = node.get("data_type").ok_or(NO_FIELD)?;
            let stored = stored(kind, &name, 0)?;
            let id = match node.get("id") {
                Some(id) => id.as_i64().and_then(|id| i32::try_from(id).ok()),
                // A server that knows no ids counts the columns.
                None => i32::try_from(at).ok(),
            };
            columns.push(Column {
                id: id.ok_or(BAD_NUMBER)?,
                nullable: nullable(kind),
                shown: DataType::from_arrow(&shown(&stored))
                    .map_err(|_| refused(&name, "has a type Krishiv does not have"))?,
                stored,
                name,
            });
        }
        if columns.is_empty() {
            return Err(FlussError::Protocol(
                "the server described a table without columns",
            ));
        }
        Ok(Self {
            columns,
            primary_key: names(node, "primary_key")?,
        })
    }

    /// The schema of the batches in the log.
    pub(crate) fn stored(&self) -> SchemaRef {
        let fields: Vec<_> = self
            .columns
            .iter()
            .map(|c| Field::new(&c.name, c.stored.clone(), c.nullable))
            .collect();
        Arc::new(Schema::new(fields))
    }
}

impl Description {
    /// Reads `table_json`. A table the connector cannot work with is refused.
    pub(crate) fn parse(json: &[u8]) -> Result<Self, FlussError> {
        let node: Value = serde_json::from_slice(json).map_err(|_| BAD_JSON)?;
        let columns = Columns::read(node.get("schema").ok_or(NO_FIELD)?)?;
        if !columns.primary_key.is_empty() {
            return Err(FlussError::Unsupported(
                "the table has a primary key, and only log tables are supported".to_owned(),
            ));
        }
        let property = |name: &str| {
            node.get("properties")
                .and_then(|p| p.get(name))
                .and_then(Value::as_str)
        };
        if property("table.log.format").is_some_and(|f| !f.eq_ignore_ascii_case("arrow")) {
            return Err(FlussError::Unsupported(
                "the table's property `table.log.format` is not ARROW, the only format supported"
                    .to_owned(),
            ));
        }
        let compression = property("table.log.arrow.compression.type").unwrap_or("ZSTD");
        let compression = match compression.to_ascii_uppercase().as_str() {
            "NONE" => Compression::Nothing,
            "LZ4_FRAME" => Compression::Lz4,
            "ZSTD" => Compression::Zstd,
            _ => {
                return Err(FlussError::Unsupported(
                    "the table's property `table.log.arrow.compression.type` is not NONE, LZ4_FRAME or ZSTD".to_owned(),
                ));
            }
        };
        let partition_key = names(&node, "partition_key")?;
        let bucket_key = names(&node, "bucket_key")?;
        let known = |name: &String| columns.columns.iter().any(|c| c.name == *name);
        if !partition_key.iter().chain(&bucket_key).all(known) {
            return Err(FlussError::Protocol(
                "a key of the table is not one of its columns",
            ));
        }
        let lake = property("table.datalake.format");
        Ok(Self {
            // Lance has no buckets of its own, so its tables keep Fluss's rule.
            lake_buckets: lake.is_some_and(|lake| !lake.eq_ignore_ascii_case("lance")),
            partition_key,
            bucket_key,
            buckets: node
                .get("bucket_count")
                .and_then(Value::as_i64)
                .and_then(|n| i32::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or(BAD_NUMBER)?,
            columns,
            compression,
        })
    }
}

const BAD_JSON: FlussError =
    FlussError::Protocol("the server's description of the table is not JSON");
const NO_FIELD: FlussError =
    FlussError::Protocol("the server's description of the table lacks a field");
const BAD_NUMBER: FlussError =
    FlussError::Protocol("a number in the server's description of the table is wrong");

fn refused(column: &str, reason: &str) -> FlussError {
    FlussError::Unsupported(format!("the column `{column}` {reason}"))
}

fn text<'a>(node: &'a Value, field: &str) -> Result<&'a str, FlussError> {
    node.get(field).and_then(Value::as_str).ok_or(NO_FIELD)
}

fn names(node: &Value, field: &str) -> Result<Vec<String>, FlussError> {
    match node.get(field) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(list) => list
            .as_array()
            .ok_or(NO_FIELD)?
            .iter()
            .map(|n| n.as_str().map(str::to_owned).ok_or(NO_FIELD))
            .collect(),
    }
}

fn nullable(kind: &Value) -> bool {
    kind.get("nullable")
        .and_then(Value::as_bool)
        .unwrap_or(true)
}

/// The Arrow type the log has for a Fluss type.
fn stored(kind: &Value, column: &str, depth: usize) -> Result<ArrowType, FlussError> {
    if depth > MAX_DEPTH {
        return Err(refused(column, "has a type with too many levels"));
    }
    let number = |field: &str, default: Option<u64>| match kind.get(field) {
        Some(n) => n.as_u64().ok_or(BAD_NUMBER),
        None => default.ok_or(NO_FIELD),
    };
    let inner = |field: &str, name: &str| {
        let kind = kind.get(field).ok_or(NO_FIELD)?;
        Ok::<_, FlussError>(Field::new(
            name,
            stored(kind, column, depth + 1)?,
            nullable(kind),
        ))
    };
    let unit = |default| {
        Ok::<_, FlussError>(match number("precision", Some(default))? {
            0 => TimeUnit::Second,
            1..=3 => TimeUnit::Millisecond,
            4..=6 => TimeUnit::Microsecond,
            7..=9 => TimeUnit::Nanosecond,
            _ => return Err(BAD_NUMBER),
        })
    };
    Ok(match text(kind, "type")? {
        "BOOLEAN" => ArrowType::Boolean,
        "TINYINT" => ArrowType::Int8,
        "SMALLINT" => ArrowType::Int16,
        "INTEGER" => ArrowType::Int32,
        "BIGINT" => ArrowType::Int64,
        "FLOAT" => ArrowType::Float32,
        "DOUBLE" => ArrowType::Float64,
        "CHAR" | "STRING" => ArrowType::Utf8,
        "BYTES" => ArrowType::Binary,
        "BINARY" => ArrowType::FixedSizeBinary(
            i32::try_from(number("length", Some(1))?).map_err(|_| BAD_NUMBER)?,
        ),
        "DECIMAL" => {
            let precision = number("precision", None)?;
            let scale = number("scale", Some(0))?;
            match (u8::try_from(precision), i8::try_from(scale)) {
                (Ok(p @ 1..=38), Ok(s)) if scale <= precision => ArrowType::Decimal128(p, s),
                _ => return Err(BAD_NUMBER),
            }
        }
        "DATE" => ArrowType::Date32,
        "TIME_WITHOUT_TIME_ZONE" => match unit(0)? {
            unit @ (TimeUnit::Second | TimeUnit::Millisecond) => ArrowType::Time32(unit),
            unit => ArrowType::Time64(unit),
        },
        "TIMESTAMP_WITHOUT_TIME_ZONE" => ArrowType::Timestamp(unit(6)?, None),
        "TIMESTAMP_WITH_LOCAL_TIME_ZONE" => ArrowType::Timestamp(unit(6)?, Some("UTC".into())),
        "ARRAY" => ArrowType::List(Arc::new(inner(
            "element_type",
            Field::LIST_FIELD_DEFAULT_NAME,
        )?)),
        "MAP" => {
            // A key is never NULL, whatever the description says.
            let key = inner("key_type", "key")?.with_nullable(false);
            let entries = ArrowType::Struct(Fields::from(vec![key, inner("value_type", "value")?]));
            ArrowType::Map(Arc::new(Field::new("entries", entries, false)), false)
        }
        "ROW" => {
            let fields = kind
                .get("fields")
                .and_then(Value::as_array)
                .ok_or(NO_FIELD)?;
            let mut row = Vec::with_capacity(fields.len());
            for field in fields {
                let kind = field.get("field_type").ok_or(NO_FIELD)?;
                let stored = stored(kind, column, depth + 1)?;
                row.push(Field::new(text(field, "name")?, stored, nullable(kind)));
            }
            ArrowType::Struct(row.into())
        }
        "VARIANT" => return Err(refused(column, "is a VARIANT, which is not supported")),
        _ => return Err(refused(column, "has a type this connector does not know")),
    })
}

/// The Arrow type Krishiv has for a type of the log. No value loses anything on the way.
fn shown(stored: &ArrowType) -> ArrowType {
    let field = |f: &Field| f.clone().with_data_type(shown(f.data_type()));
    match stored {
        ArrowType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, zone) => {
            ArrowType::Timestamp(TimeUnit::Microsecond, zone.clone())
        }
        ArrowType::Time32(_) | ArrowType::Time64(_) => ArrowType::Time64(TimeUnit::Nanosecond),
        ArrowType::FixedSizeBinary(_) => ArrowType::Binary,
        ArrowType::List(f) => ArrowType::List(Arc::new(field(f))),
        ArrowType::Map(f, sorted) => ArrowType::Map(Arc::new(field(f)), *sorted),
        ArrowType::Struct(fields) => ArrowType::Struct(fields.iter().map(|f| field(f)).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use serde_json::json;

    use super::*;

    /// A table with the columns `id BIGINT NOT NULL` and `name STRING`.
    pub(crate) fn table(partition_key: &[&str], buckets: i32) -> Value {
        json!({"version": 1, "partition_key": partition_key, "bucket_key": [], "bucket_count": buckets,
            "properties": {}, "schema": {"version": 1, "columns": [
                {"name": "id", "data_type": {"type": "BIGINT", "nullable": false}, "id": 0},
                {"name": "name", "data_type": {"type": "STRING"}, "id": 1}]}})
    }

    fn parse(value: &Value) -> Result<Description, FlussError> {
        Description::parse(value.to_string().as_bytes())
    }

    fn one(kind: &Value) -> Result<Column, FlussError> {
        let json = json!({"columns": [{"name": "c", "data_type": kind}]});
        let mut columns = Columns::parse(json.to_string().as_bytes())?.columns;
        Ok(columns.remove(0))
    }

    #[test]
    fn a_table_is_described() {
        let mut node = table(&["name"], 3);
        node["properties"] = json!({"table.log.arrow.compression.type": "lz4_frame"});
        let table = parse(&node).unwrap();
        assert_eq!((table.buckets, table.compression), (3, Compression::Lz4));
        assert_eq!(table.partition_key, ["name"]);
        let [id, name] = &table.columns.columns[..] else {
            panic!("two columns")
        };
        assert_eq!((id.id, id.nullable, &id.shown), (0, false, &DataType::Long));
        assert_eq!(
            (name.id, name.nullable, &name.shown),
            (1, true, &DataType::String)
        );
    }

    #[test]
    fn tables_out_of_reach_are_refused() {
        for (pointer, value, part) in [
            ("/schema/primary_key", json!(["id"]), "primary key"),
            (
                "/properties/table.log.format",
                json!("INDEXED"),
                "table.log.format",
            ),
            (
                "/properties/table.log.arrow.compression.type",
                json!("SNAPPY"),
                "compression",
            ),
            ("/bucket_key", json!(["gone"]), "not one of its columns"),
            ("/bucket_count", json!(0), "number"),
        ] {
            let mut node = table(&[], 1);
            let (parent, key) = pointer.rsplit_once('/').unwrap();
            node.pointer_mut(parent).unwrap()[key] = value;
            let error = parse(&node).unwrap_err().to_string();
            assert!(error.contains(part), "{pointer}: {error}");
        }
        assert!(Description::parse(b"{").is_err());
        assert!(Description::parse(b"{}").is_err());
        let error = one(&json!({"type": "VARIANT"})).unwrap_err().to_string();
        assert!(error.contains("`c` is a VARIANT"), "{error}");
        let mut deep = json!({"type": "INTEGER"});
        for _ in 0..MAX_DEPTH {
            deep = json!({"type": "ARRAY", "element_type": deep});
        }
        assert!(one(&deep).is_ok());
        deep = json!({"type": "ARRAY", "element_type": deep});
        let error = one(&deep).unwrap_err().to_string();
        assert!(error.contains("too many levels"), "{error}");
    }

    #[test]
    fn types_have_the_layout_of_the_log() {
        let utc = || Some("UTC".into());
        for (kind, stored, shown) in [
            (
                json!({"type": "TIME_WITHOUT_TIME_ZONE"}),
                ArrowType::Time32(TimeUnit::Second),
                None,
            ),
            (
                json!({"type": "BINARY", "length": 4}),
                ArrowType::FixedSizeBinary(4),
                Some(ArrowType::BinaryView),
            ),
            (
                json!({"type": "DECIMAL", "precision": 9, "scale": 2}),
                ArrowType::Decimal128(9, 2),
                None,
            ),
            (
                json!({"type": "TIMESTAMP_WITH_LOCAL_TIME_ZONE", "precision": 3}),
                ArrowType::Timestamp(TimeUnit::Millisecond, utc()),
                Some(ArrowType::Timestamp(TimeUnit::Microsecond, utc())),
            ),
            (
                json!({"type": "TIMESTAMP_WITHOUT_TIME_ZONE", "precision": 9}),
                ArrowType::Timestamp(TimeUnit::Nanosecond, None),
                Some(ArrowType::Timestamp(TimeUnit::Nanosecond, None)),
            ),
        ] {
            let column = one(&kind).unwrap();
            assert_eq!(column.stored, stored, "{kind}");
            if let Some(shown) = shown {
                assert_eq!(column.shown.to_arrow(), shown, "{kind}");
            }
        }
        for bad in [
            json!({"type": "DECIMAL", "precision": 39}),
            json!({"type": "DECIMAL", "precision": 3, "scale": 4}),
            json!({"type": "TIMESTAMP_WITHOUT_TIME_ZONE", "precision": 10}),
            json!({"type": "MAP", "key_type": {"type": "STRING"}}),
            json!({"type": "SOMETHING"}),
        ] {
            assert!(one(&bad).is_err(), "{bad}");
        }
    }
}
