// SPDX-License-Identifier: Apache-2.0
//! Writes Avro files as Iceberg's `Avro.WriteBuilder` does: the schema of
//! `TypeToSchema` (record names, `fixed` decimals, the ids as properties; see
//! [`super::iceberg`] for the reading side) and its codecs.
//!
//! The schema comes from the Arrow schema of the table's files, whose fields
//! carry their ids. Two spellings of it exist: the header's, where a second
//! `fixed` of a shape is the bare name of the first, and the encoder's, which
//! has every type written out and the columns' own names.

use std::collections::HashSet;

use apache_avro::Schema as AvroSchema;
use arrow_schema::{DataType, Field, FieldRef, SchemaRef, TimeUnit};
use serde_json::{Map, Value as J, json};

use super::encode::{AvroEncoder, BlockCodec};
use super::iceberg::normalised;
use crate::error::{FormatError, FormatResult, internal, unsupported};
use crate::format::Encoder;
use crate::schema_map::FIELD_ID_KEY;

/// The property holding a column's name when Avro cannot spell it.
const FIELD_NAME: &str = "iceberg-field-name";

/// The comments of the columns of a position delete file, by their reserved
/// ids (Java's `MetadataColumns`).
const DELETE_DOCS: [(i32, &str); 2] = [
    (
        2_147_483_546,
        "Path of a file in which a deleted row is stored",
    ),
    (
        2_147_483_545,
        "Ordinal position of a deleted row in the data file",
    ),
];

/// Java's `Avro.WriteBuilder` codec of `write.avro.compression-codec` and
/// `write.avro.compression-level`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IcebergAvroCodec {
    /// `uncompressed`.
    Uncompressed,
    /// `snappy`.
    Snappy,
    /// `gzip`, Avro's `deflate`, at a level from 0 to 9.
    Gzip(u8),
    /// `zstd` at a level.
    Zstd(i32),
}

/// An encoder of rows of `schema`, the schema of an Iceberg table's files
/// (every field with its id), into one Avro file. `properties` go into the
/// header after the schema and the codec; `seed` makes the file's sync marker
/// ([`crate::FormatOptions::with_write_seed`]).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a column type Krishiv does not write as
/// Avro; `INTERNAL_ERROR` for a field without an id.
pub fn iceberg_avro_encoder(
    schema: &SchemaRef,
    codec: IcebergAvroCodec,
    properties: &[(&str, &str)],
    seed: &str,
) -> crate::error::Result<Box<dyn Encoder>> {
    let build = || -> FormatResult<AvroEncoder> {
        let header = schema_json(schema)?.to_string();
        let parsed = encoder_schema(&header)?;
        let codec = match codec {
            IcebergAvroCodec::Uncompressed => BlockCodec::Avro(apache_avro::Codec::Null),
            IcebergAvroCodec::Snappy => BlockCodec::Avro(apache_avro::Codec::Snappy),
            IcebergAvroCodec::Gzip(level) => BlockCodec::Deflate(level),
            IcebergAvroCodec::Zstd(level) => BlockCodec::Zstandard(level),
        };
        Ok(AvroEncoder::with_schema(
            parsed,
            &header,
            codec,
            properties,
            Some(seed),
        ))
    };
    Ok(Box::new(build().map_err(|e| e.into_error("an Avro file"))?))
}

/// The schema the encoder walks: `header` with its named types written out
/// and the columns' own names.
fn encoder_schema(header: &str) -> FormatResult<AvroSchema> {
    let json = normalised(header)?;
    let parsed = AvroSchema::parse(&json).map_err(|e| {
        FormatError::Other(unsupported(format!(
            "writing these columns as an Iceberg Avro file: {e}"
        )))
    })?;
    own_names(parsed)
}

/// `schema` with each record field named as its column.
fn own_names(schema: AvroSchema) -> FormatResult<AvroSchema> {
    Ok(match schema {
        AvroSchema::Record(mut r) => {
            for f in &mut r.fields {
                if let Some(J::String(name)) = f.custom_attributes.get(FIELD_NAME) {
                    name.clone_into(&mut f.name);
                }
                f.schema = own_names(std::mem::replace(&mut f.schema, AvroSchema::Null))?;
            }
            AvroSchema::Record(r)
        }
        AvroSchema::Array(mut a) => {
            *a.items = own_names(std::mem::replace(&mut *a.items, AvroSchema::Null))?;
            AvroSchema::Array(a)
        }
        AvroSchema::Map(mut m) => {
            *m.types = own_names(std::mem::replace(&mut *m.types, AvroSchema::Null))?;
            AvroSchema::Map(m)
        }
        AvroSchema::Union(u) => {
            let branches = u
                .variants()
                .iter()
                .map(|b| own_names(b.clone()))
                .collect::<FormatResult<Vec<_>>>()?;
            AvroSchema::Union(
                apache_avro::schema::UnionSchema::new(branches)
                    .map_err(|e| bug(format!("a union of an Iceberg Avro schema: {e}")))?,
            )
        }
        other => other,
    })
}

/// The Avro schema JSON of a file of `schema`.
fn schema_json(schema: &SchemaRef) -> FormatResult<J> {
    let mut named = HashSet::new();
    let fields = record_fields(schema.fields(), &mut named)?;
    Ok(json!({"type": "record", "name": "table", "fields": fields}))
}

fn record_fields(fields: &[FieldRef], named: &mut HashSet<String>) -> FormatResult<Vec<J>> {
    fields
        .iter()
        .map(|f| {
            let name = avro_name(f.name());
            let id = id_of(f)?;
            let mut out = Map::new();
            out.insert("name".to_owned(), J::from(name.as_str()));
            out.insert("type".to_owned(), optional(f, named)?);
            let doc = f.metadata().get(crate::COLUMN_DOC_KEY).map(String::as_str);
            let reserved = || DELETE_DOCS.iter().find(|(of, _)| *of == id).map(|d| d.1);
            if let Some(doc) = doc.or_else(reserved) {
                out.insert("doc".to_owned(), doc.into());
            }
            if f.is_nullable() {
                out.insert("default".to_owned(), J::Null);
            }
            if name != *f.name() {
                out.insert(FIELD_NAME.to_owned(), J::from(f.name().as_str()));
            }
            out.insert("field-id".to_owned(), id.into());
            Ok(J::Object(out))
        })
        .collect()
}

/// The schema of `field`'s values, a union with null when it is optional.
fn optional(field: &Field, named: &mut HashSet<String>) -> FormatResult<J> {
    let value = value_type(field, named)?;
    // An `unknown` column is a plain `null`: a union holds a type once.
    Ok(
        if field.is_nullable() && *field.data_type() != DataType::Null {
            json!(["null", value])
        } else {
            value
        },
    )
}

fn value_type(field: &Field, named: &mut HashSet<String>) -> FormatResult<J> {
    let is_uuid = field
        .metadata()
        .get(crate::ARROW_EXTENSION_KEY)
        .is_some_and(|n| n == crate::UUID_EXTENSION);
    Ok(match field.data_type() {
        DataType::Null => json!("null"),
        DataType::Boolean => json!("boolean"),
        DataType::Int32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Float32 => json!("float"),
        DataType::Float64 => json!("double"),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => json!("string"),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => json!("bytes"),
        DataType::Date32 => json!({"type": "int", "logicalType": "date"}),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => json!({
            "type": "long",
            "logicalType": "timestamp-micros",
            "adjust-to-utc": zone.is_some(),
        }),
        DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => fixed(
            named,
            format!("decimal_{p}_{s}"),
            decimal_bytes(*p),
            &[
                ("logicalType", "decimal".into()),
                ("precision", (*p).into()),
                ("scale", (*s).into()),
            ],
        ),
        DataType::FixedSizeBinary(16) if is_uuid => fixed(
            named,
            "uuid_fixed".to_owned(),
            16,
            &[("logicalType", "uuid".into())],
        ),
        DataType::FixedSizeBinary(n) => fixed(named, format!("fixed_{n}"), *n, &[]),
        // Java names the record of a struct `r<id of its field>`.
        DataType::Struct(children) => {
            // A variant is a struct of two marked binaries here, without field ids inside.
            let marked = |c: &FieldRef| {
                c.metadata()
                    .contains_key(krishiv_types::arrow::VARIANT_CHILD_METADATA_KEY)
            };
            if children.iter().any(marked) {
                return Err(refused(field));
            }
            let fields = record_fields(children, named)?;
            json!({"type": "record", "name": format!("r{}", id_of(field)?), "fields": fields})
        }
        DataType::List(item) | DataType::LargeList(item) => {
            let items = optional(item, named)?;
            json!({"type": "array", "items": items, "element-id": id_of(item)?})
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(refused(field));
            };
            let [key, value] = kv.as_ref() else {
                return Err(refused(field));
            };
            let (k, v) = (id_of(key)?, id_of(value)?);
            if value_type(key, &mut HashSet::new())? == json!("string") {
                let values = optional(value, named)?;
                json!({"type": "map", "values": values, "key-id": k, "value-id": v})
            } else {
                let renamed = [("key", key), ("value", value)]
                    .map(|(name, f)| FieldRef::new(f.as_ref().clone().with_name(name)));
                let fields = record_fields(&renamed, named)?;
                json!({
                    "type": "array",
                    "items": {"type": "record", "name": format!("k{k}_v{v}"), "fields": fields},
                    "logicalType": "map",
                })
            }
        }
        _ => return Err(refused(field)),
    })
}

/// The `fixed` type `name`: its definition once, then its name.
fn fixed(named: &mut HashSet<String>, name: String, size: i32, more: &[(&str, J)]) -> J {
    if !named.insert(name.clone()) {
        return J::String(name);
    }
    let mut out = Map::new();
    out.insert("type".to_owned(), "fixed".into());
    out.insert("name".to_owned(), name.into());
    out.insert("size".to_owned(), size.into());
    for (k, v) in more {
        out.insert((*k).to_owned(), v.clone());
    }
    J::Object(out)
}

/// The fewest bytes that hold every decimal of `precision` digits (Java's
/// `TypeUtil.decimalRequiredBytes`).
fn decimal_bytes(precision: u8) -> i32 {
    let largest = 10_i128
        .checked_pow(u32::from(precision))
        .map_or(i128::MAX, |n| n - 1);
    // One bit for the sign.
    let bits = i128::BITS - largest.leading_zeros() + 1;
    i32::try_from(bits.div_ceil(8)).unwrap_or(16)
}

/// `name` as an Avro name (Java's `AvroSchemaUtil.makeCompatibleName`): a
/// first digit gets a `_` before it, any other character Avro does not allow
/// is `_x` and its UTF-16 units in hex.
fn avro_name(name: &str) -> String {
    let mut out = String::with_capacity(name.len());
    let mut units = [0_u16; 2];
    for (i, c) in name.chars().enumerate() {
        // Java's `Character.isLetter` lets letters beyond ASCII stand; Avro's
        // own name check, and so `apache_avro`, does not.
        if c == '_' || c.is_ascii_alphabetic() || (i > 0 && c.is_ascii_digit()) {
            out.push(c);
        } else if c.is_ascii_digit() {
            out.push('_');
            out.push(c);
        } else {
            for unit in c.encode_utf16(&mut units) {
                out.push_str(&format!("_x{unit:X}"));
            }
        }
    }
    out
}

fn id_of(field: &Field) -> FormatResult<i32> {
    field
        .metadata()
        .get(FIELD_ID_KEY)
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| bug(format!("the Iceberg column {} without an id", field.name())))
}

fn refused(field: &Field) -> FormatError {
    FormatError::Other(unsupported(format!(
        "writing the column {} of type {} to an Iceberg Avro file",
        field.name(),
        field.data_type()
    )))
}

fn bug(message: String) -> FormatError {
    FormatError::Other(internal(message))
}

#[cfg(test)]
#[path = "iceberg_write_tests.rs"]
mod tests;
