// SPDX-License-Identifier: Apache-2.0
//! Iceberg types as Spark sees them: the mapping of Iceberg's `TypeToSparkType` at
//! apache-iceberg 1.12.0, Spark 4.1 module, checked against a real Spark 4.1.0 + Iceberg 1.12.0
//! run (`type_golden_tests.rs`, `tests/fixtures/iceberg-1.12.0/types.json`). Field nullability is the field's
//! `optional`, a list's `containsNull` its element's, a map's `valueContainsNull`
//! its value's; a doc becomes the `comment` metadata; field ids are not carried by the Spark
//! schema, only by the Arrow table schema a scan maps files onto ([`arrow_schema`]).
//! This is the Spark 4.x mapping (Spark 3.5 has no `variant`). Column default values
//! (format v3) are refused until Spark's `EXISTS_DEFAULT` / `CURRENT_DEFAULT` metadata
//! and the fill of missing columns exist.

use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_types::{ArrayType, DataType, DecimalType, MapType, Metadata, StructField, StructType};

fn unsupported(message: String) -> KrishivError {
    KrishivUnsupportedFeature { feature: message }.into()
}

/// The Spark type of `t`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for the types Spark's Iceberg integration refuses,
/// with its message: `time` ("Spark does not support time fields") and the
/// nanosecond timestamps ("Cannot convert unsupported type to Spark: ..."); a
/// decimal Spark cannot represent fails with Spark's decimal class.
pub(crate) fn spark_type(t: &Type) -> Result<DataType, KrishivError> {
    Ok(match t {
        Type::Primitive(p) => match p {
            PrimitiveType::Boolean => DataType::Boolean,
            PrimitiveType::Int => DataType::Integer,
            PrimitiveType::Long => DataType::Long,
            PrimitiveType::Float => DataType::Float,
            PrimitiveType::Double => DataType::Double,
            PrimitiveType::Decimal { precision, scale } => {
                DataType::Decimal(DecimalType::try_new(*precision, *scale)?)
            }
            PrimitiveType::Date => DataType::Date,
            PrimitiveType::Time => {
                return Err(unsupported("Spark does not support time fields".to_owned()));
            }
            PrimitiveType::Timestamp => DataType::TimestampNtz,
            PrimitiveType::Timestamptz => DataType::Timestamp,
            PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs => {
                return Err(unsupported(format!(
                    "Cannot convert unsupported type to Spark: {p}"
                )));
            }
            PrimitiveType::String | PrimitiveType::Uuid => DataType::String,
            PrimitiveType::Fixed(_) | PrimitiveType::Binary => DataType::Binary,
        },
        Type::Struct(s) => DataType::Struct(StructType::new(
            s.fields()
                .iter()
                .map(|f| spark_field(f))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        Type::List(l) => DataType::Array(std::sync::Arc::new(ArrayType::new(
            spark_type(&l.element_field.field_type)?,
            !l.element_field.required,
        ))),
        Type::Map(m) => DataType::Map(std::sync::Arc::new(MapType::new(
            spark_type(&m.key_field.field_type)?,
            spark_type(&m.value_field.field_type)?,
            !m.value_field.required,
        ))),
        Type::Variant(_) => DataType::Variant,
    })
}

/// The Spark field of `f`.
///
/// # Errors
/// As [`spark_type`].
pub(crate) fn spark_field(f: &NestedField) -> Result<StructField, KrishivError> {
    if f.initial_default.is_some() || f.write_default.is_some() {
        // Spark shows them as `EXISTS_DEFAULT`/`CURRENT_DEFAULT` SQL text and fills
        // missing columns with them; neither is built yet, so refuse rather than read
        // the column as NULL.
        return Err(unsupported(format!(
            "Iceberg column default values (column {})",
            f.name
        )));
    }
    let field = StructField::new(f.name.clone(), spark_type(&f.field_type)?, !f.required);
    Ok(match &f.doc {
        Some(doc) => field.with_metadata(Metadata::with_comment(doc.clone())),
        None => field,
    })
}

/// The Spark schema of `schema`.
///
/// # Errors
/// As [`spark_type`].
pub(crate) fn spark_schema(schema: &Schema) -> Result<StructType, KrishivError> {
    Ok(StructType::new(
        schema
            .as_struct()
            .fields()
            .iter()
            .map(|f| spark_field(f))
            .collect::<Result<Vec<_>, _>>()?,
    ))
}

/// The Arrow form of [`spark_schema`] (the table schema a scan maps files
/// onto), with every field's Iceberg id in its [`krishiv_io::FIELD_ID_KEY`]
/// metadata, nested fields included, so files are read by id.
///
/// # Errors
/// As [`spark_type`].
pub(crate) fn arrow_schema(schema: &Schema) -> Result<arrow_schema::SchemaRef, KrishivError> {
    let spark = spark_schema(schema)?;
    let fields: Vec<arrow_schema::Field> = spark
        .fields()
        .iter()
        .zip(schema.as_struct().fields())
        .map(|(s, f)| {
            with_ids(
                s.data_type().to_arrow_field(s.name(), s.nullable()),
                f.id,
                &f.field_type,
            )
        })
        .collect();
    Ok(std::sync::Arc::new(arrow_schema::Schema::new(fields)))
}

/// `field` (the Arrow form of an Iceberg field of type `ty`) with `id` and
/// the ids of its nested fields.
fn with_ids(field: arrow_schema::Field, id: i32, ty: &Type) -> arrow_schema::Field {
    use arrow_schema::DataType as A;
    use std::sync::Arc;
    let child = |f: &arrow_schema::FieldRef, n: &NestedField| {
        Arc::new(with_ids(f.as_ref().clone(), n.id, &n.field_type))
    };
    let data_type = match (field.data_type(), ty) {
        (A::Struct(children), Type::Struct(s)) if children.len() == s.fields().len() => A::Struct(
            children
                .iter()
                .zip(s.fields())
                .map(|(c, n)| child(c, n))
                .collect(),
        ),
        (A::List(e), Type::List(l)) => A::List(child(e, &l.element_field)),
        (A::Map(entries, sorted), Type::Map(m)) => match entries.data_type() {
            A::Struct(kv) if kv.len() == 2 => A::Map(
                Arc::new(entries.as_ref().clone().with_data_type(A::Struct(
                    vec![child(&kv[0], &m.key_field), child(&kv[1], &m.value_field)].into(),
                ))),
                *sorted,
            ),
            _ => field.data_type().clone(),
        },
        _ => field.data_type().clone(),
    };
    let mut metadata = field.metadata().clone();
    metadata.insert(krishiv_io::FIELD_ID_KEY.to_owned(), id.to_string());
    field.with_data_type(data_type).with_metadata(metadata)
}

/// One field of an Iceberg name mapping as serialised (table spec "Column
/// Projection": `field-id` optional, `names`, nested `fields`).
#[derive(serde::Deserialize)]
struct MappedFieldJson {
    #[serde(rename = "field-id")]
    field_id: Option<i32>,
    names: Vec<String>,
    #[serde(default)]
    fields: Vec<MappedFieldJson>,
}

impl From<MappedFieldJson> for krishiv_io::MappedField {
    fn from(f: MappedFieldJson) -> Self {
        Self {
            id: f.field_id,
            names: f.names,
            fields: f.fields.into_iter().map(Into::into).collect(),
        }
    }
}

/// The name mapping `text` (the table property
/// `schema.name-mapping.default`, Java's `NameMappingParser.fromJson`).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` naming the parse error for text that is not
/// a name mapping (a field without `names`, as Java requires them) or that
/// gives one name twice at a level (Java's `MappedFields` refuses it): files
/// without ids are then never read by a guess.
pub(crate) fn parse_name_mapping(text: &str) -> Result<krishiv_io::NameMapping, KrishivError> {
    let bad = |e: String| {
        unsupported(format!(
            "reading the Iceberg name mapping schema.name-mapping.default: {e}"
        ))
    };
    let fields: Vec<MappedFieldJson> =
        serde_json::from_str(text).map_err(|e| bad(e.to_string()))?;
    fn unique(level: &[MappedFieldJson]) -> Result<(), String> {
        let mut seen = std::collections::BTreeSet::new();
        for f in level {
            for n in &f.names {
                if !seen.insert(n.as_str()) {
                    return Err(format!("the name {n} is mapped twice"));
                }
            }
            unique(&f.fields)?;
        }
        Ok(())
    }
    unique(&fields).map_err(bad)?;
    Ok(krishiv_io::NameMapping::new(
        fields.into_iter().map(Into::into).collect(),
    ))
}

/// The Iceberg schema an MV overwrite writes for Q's Arrow schema `q` (design
/// `0.4-M3-lake-mvs.md` §2.5, §2.4): Spark types as Iceberg's `SparkTypeToType` maps them
/// (apache-iceberg 1.12.0: `byte` and `short` are `int`, `timestamp` is `timestamptz`,
/// `timestamp_ntz` is `timestamp`), every field optional at every level (a map key required,
/// as the format makes it; Q's own nullability is never carried, r11 F1). A field keeps the id
/// of `head`'s field at the same name path when their types are of one kind (equal
/// primitives, or both structs, lists or maps), so a column that stays keeps its id; any
/// other field takes a fresh id after `last_column_id`. A head field's doc is carried over
/// when its name and type stay (r11 nit 3). Ids and docs are not part of §2.5's equality
/// ([`same_columns`]).
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a type Iceberg cannot hold (Java's "Cannot convert
/// unknown type to Iceberg" types, plus Krishiv's collated strings, nanosecond timestamps
/// and variants, which the MV table refuses until its writer takes them); an internal error
/// when the ids run out.
pub(crate) fn mv_schema(
    q: &arrow_schema::Schema,
    head: &Schema,
    last_column_id: i32,
) -> Result<Schema, KrishivError> {
    let fields = q
        .fields()
        .iter()
        .map(|f| DataType::from_arrow_field(f).map(|t| StructField::new(f.name().clone(), t, true)))
        .collect::<Result<Vec<_>, _>>()?;
    let mut ids = FreshIds {
        next: last_column_id,
    };
    let s = mv_struct(&fields, Some(head.as_struct()), &mut ids)?;
    Schema::builder()
        .with_fields(s.fields().iter().cloned())
        .build()
        .map_err(|e| unsupported(format!("the MV's schema as an Iceberg schema: {e}")))
}

/// The schema of a new table with these columns, in their order, with field ids from 1.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a type that [`mv_schema`] refuses.
pub(crate) fn new_schema(columns: &StructType) -> Result<Schema, KrishivError> {
    let s = mv_struct(columns.fields(), None, &mut FreshIds { next: 0 })?;
    Schema::builder()
        .with_fields(s.fields().iter().cloned())
        .build()
        .map_err(|e| unsupported(format!("the new table's schema as an Iceberg schema: {e}")))
}

/// §2.5's schema equality (r10 F1): the same column names, case-sensitive, in the same order,
/// with the same types, nested fields alike. Field ids, docs and `required` are not compared.
pub(crate) fn same_columns(a: &Schema, b: &Schema) -> bool {
    same_struct(a.as_struct(), b.as_struct())
}

/// The path of the first field of `schema` that is `required`, at any nesting level, but a map
/// key (which the format makes `required`): §2.5's constraint row (r12 nit 1), a field the MV
/// table never writes `required` and so a user's `SET NOT NULL`.
pub(crate) fn required_field(schema: &Schema) -> Option<String> {
    required_in_struct(schema.as_struct(), "")
}

fn required_in_struct(s: &iceberg::spec::StructType, prefix: &str) -> Option<String> {
    s.fields().iter().find_map(|f| {
        let path = if prefix.is_empty() {
            f.name.clone()
        } else {
            format!("{prefix}.{}", f.name)
        };
        if f.required {
            return Some(path);
        }
        required_in_type(&f.field_type, &path)
    })
}

fn required_in_type(t: &Type, path: &str) -> Option<String> {
    match t {
        Type::Struct(s) => required_in_struct(s, path),
        Type::List(l) => {
            let e = &l.element_field;
            let at = format!("{path}.element");
            if e.required {
                return Some(at);
            }
            required_in_type(&e.field_type, &at)
        }
        Type::Map(m) => {
            let v = &m.value_field;
            let at = format!("{path}.value");
            required_in_type(&m.key_field.field_type, &format!("{path}.key")).or_else(|| {
                if v.required {
                    Some(at.clone())
                } else {
                    required_in_type(&v.field_type, &at)
                }
            })
        }
        Type::Primitive(_) | Type::Variant(_) => None,
    }
}

fn same_struct(a: &iceberg::spec::StructType, b: &iceberg::spec::StructType) -> bool {
    a.fields().len() == b.fields().len()
        && a.fields()
            .iter()
            .zip(b.fields())
            .all(|(x, y)| x.name == y.name && same_type(&x.field_type, &y.field_type))
}

fn same_type(a: &Type, b: &Type) -> bool {
    match (a, b) {
        (Type::Primitive(x), Type::Primitive(y)) => x == y,
        (Type::Struct(x), Type::Struct(y)) => same_struct(x, y),
        (Type::List(x), Type::List(y)) => {
            same_type(&x.element_field.field_type, &y.element_field.field_type)
        }
        (Type::Map(x), Type::Map(y)) => {
            same_type(&x.key_field.field_type, &y.key_field.field_type)
                && same_type(&x.value_field.field_type, &y.value_field.field_type)
        }
        (Type::Variant(_), Type::Variant(_)) => true,
        _ => false,
    }
}

/// Whether a field of type `b` keeps the id of a field of type `a` ([`mv_schema`]).
fn same_kind(a: &Type, b: &Type) -> bool {
    match (a, b) {
        (Type::Primitive(x), Type::Primitive(y)) => x == y,
        (Type::Struct(_), Type::Struct(_))
        | (Type::List(_), Type::List(_))
        | (Type::Map(_), Type::Map(_)) => true,
        _ => false,
    }
}

/// The ids after a table's `last-column-id`.
struct FreshIds {
    next: i32,
}

impl FreshIds {
    fn take(&mut self) -> Result<i32, KrishivError> {
        self.next = self.next.checked_add(1).ok_or_else(|| {
            KrishivError::from(krishiv_common::error::InternalError {
                message: "the table's column ids are exhausted".to_owned(),
            })
        })?;
        Ok(self.next)
    }

    /// `head`'s id when it keeps one for `ty`, else a fresh one.
    fn id_for(&mut self, head: Option<&NestedField>, ty: &Type) -> Result<i32, KrishivError> {
        match head {
            Some(h) if same_kind(&h.field_type, ty) => Ok(h.id),
            _ => self.take(),
        }
    }
}

fn mv_struct(
    fields: &[StructField],
    head: Option<&iceberg::spec::StructType>,
    ids: &mut FreshIds,
) -> Result<iceberg::spec::StructType, KrishivError> {
    let mut out = Vec::with_capacity(fields.len());
    for f in fields {
        let h = head.and_then(|s| s.fields().iter().find(|h| h.name == f.name()));
        let ty = mv_type(f.data_type(), h.map(|h| h.field_type.as_ref()), ids)?;
        let id = ids.id_for(h.map(AsRef::as_ref), &ty)?;
        let doc = h
            .filter(|h| same_type(&h.field_type, &ty))
            .and_then(|h| h.doc.clone());
        let mut field = NestedField::optional(id, f.name(), ty);
        if let Some(doc) = doc {
            field = field.with_doc(doc);
        }
        out.push(std::sync::Arc::new(field));
    }
    Ok(iceberg::spec::StructType::new(out))
}

/// `field` with the head child's doc when the child keeps its type (as `mv_struct` does).
fn with_kept_doc(field: NestedField, head: Option<&std::sync::Arc<NestedField>>) -> NestedField {
    match head.filter(|h| same_type(&h.field_type, &field.field_type)) {
        Some(h) => match h.doc.clone() {
            Some(doc) => field.with_doc(doc),
            None => field,
        },
        None => field,
    }
}

fn mv_type(t: &DataType, head: Option<&Type>, ids: &mut FreshIds) -> Result<Type, KrishivError> {
    let p = |p: PrimitiveType| Ok(Type::Primitive(p));
    match t {
        DataType::Boolean => p(PrimitiveType::Boolean),
        DataType::Byte | DataType::Short | DataType::Integer => p(PrimitiveType::Int),
        DataType::Long => p(PrimitiveType::Long),
        DataType::Float => p(PrimitiveType::Float),
        DataType::Double => p(PrimitiveType::Double),
        DataType::Decimal(d) => p(PrimitiveType::Decimal {
            precision: u32::from(d.precision()),
            scale: u32::from(d.scale()),
        }),
        DataType::Date => p(PrimitiveType::Date),
        DataType::Timestamp => p(PrimitiveType::Timestamptz),
        DataType::TimestampNtz => p(PrimitiveType::Timestamp),
        DataType::String => p(PrimitiveType::String),
        DataType::Binary => p(PrimitiveType::Binary),
        DataType::Struct(s) => {
            let h = match head {
                Some(Type::Struct(h)) => Some(h),
                _ => None,
            };
            Ok(Type::Struct(mv_struct(s.fields(), h, ids)?))
        }
        DataType::Array(a) => {
            let h = match head {
                Some(Type::List(l)) => Some(&l.element_field),
                _ => None,
            };
            let ty = mv_type(a.element_type(), h.map(|h| h.field_type.as_ref()), ids)?;
            let id = ids.id_for(h.map(AsRef::as_ref), &ty)?;
            let element = with_kept_doc(NestedField::list_element(id, ty, false), h);
            Ok(Type::List(iceberg::spec::ListType::new(element.into())))
        }
        DataType::Map(m) => {
            let (hk, hv) = match head {
                Some(Type::Map(h)) => (Some(&h.key_field), Some(&h.value_field)),
                _ => (None, None),
            };
            let key = mv_type(m.key_type(), hk.map(|h| h.field_type.as_ref()), ids)?;
            let key_id = ids.id_for(hk.map(AsRef::as_ref), &key)?;
            let value = mv_type(m.value_type(), hv.map(|h| h.field_type.as_ref()), ids)?;
            let value_id = ids.id_for(hv.map(AsRef::as_ref), &value)?;
            let key_field = with_kept_doc(NestedField::map_key_element(key_id, key), hk);
            let value_field =
                with_kept_doc(NestedField::map_value_element(value_id, value, false), hv);
            Ok(Type::Map(iceberg::spec::MapType::new(
                key_field.into(),
                value_field.into(),
            )))
        }
        other => Err(unsupported(format!(
            "an MV column of type {} in an Iceberg table",
            other.sql()
        ))),
    }
}
