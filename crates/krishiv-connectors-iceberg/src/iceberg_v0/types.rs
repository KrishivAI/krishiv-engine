// SPDX-License-Identifier: Apache-2.0
//! Iceberg types as Spark sees them: the mapping of Iceberg's `TypeToSparkType` at
//! apache-iceberg 1.12.0, Spark 4.1 module, checked against a real Spark 4.1.0 + Iceberg 1.12.0
//! run (`type_golden_tests.rs`, `tests/fixtures/iceberg-1.12.0/types.json`). Field nullability is the field's
//! `optional`, a list's `containsNull` its element's, a map's `valueContainsNull`
//! its value's; a doc becomes the `comment` metadata; field ids are not carried by the Spark
//! schema, only by the Arrow table schema a scan maps files onto ([`arrow_schema`]).
//! This is the Spark 4.x mapping (Spark 3.5 has no `variant`). Column default values
//! (format v3) become Spark's `EXISTS_DEFAULT` / `CURRENT_DEFAULT` metadata (`defaults.rs`),
//! and in a scan's schema ([`scan_schema`]) what files without the column read as.

use super::defaults;
use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_types::geo::srid_of_crs;
use krishiv_types::{
    ArrayType, DataType, DecimalType, MapType, Metadata, Srid, StructField, StructType,
};

fn unsupported(message: String) -> KrishivError {
    KrishivUnsupportedFeature { feature: message }.into()
}

/// The format v3 primitive types that iceberg-rust 0.11.0 has no variants for. Krishiv builds
/// with a fork that has them, but code built from crates.io does not (a `[patch]` stops at the
/// workspace), so nothing here names those variants: the types are read from their text
/// ([`later_type`]) and made from it ([`parsed_type`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LaterType {
    /// `unknown`: every value is null.
    Unknown,
    /// `geometry(crs)`.
    Geometry {
        /// The coordinate reference system's name.
        crs: String,
    },
    /// `geography(crs, edges)`.
    Geography {
        /// The coordinate reference system's name.
        crs: String,
        /// The edge interpolation algorithm.
        edges: String,
    },
}

/// The [`LaterType`] that `text`, a primitive type's `Display`, names.
pub(crate) fn later_type(text: &str) -> Option<LaterType> {
    if text == "unknown" {
        return Some(LaterType::Unknown);
    }
    let of = |name: &str| text.strip_prefix(name)?.strip_suffix(')');
    if let Some(crs) = of("geometry(") {
        return Some(LaterType::Geometry {
            crs: crs.to_owned(),
        });
    }
    // The algorithm comes last and holds no comma; a CRS name may.
    let (crs, edges) = of("geography(")?.rsplit_once(", ")?;
    Some(LaterType::Geography {
        crs: crs.to_owned(),
        edges: edges.to_owned(),
    })
}

/// The Iceberg primitive type that `text`, its form in a table's metadata, names.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` when the iceberg-rust of this build does not know the type.
fn parsed_type(text: &str) -> Result<PrimitiveType, KrishivError> {
    serde_json::from_value(serde_json::Value::String(text.to_owned()))
        .map_err(|e| unsupported(format!("the Iceberg type {text}: {e}")))
}

/// Iceberg's type for Spark's `void`, geometry and geography (its `SparkTypeToType`), `None` for
/// any other type.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` with Java's text for a type of mixed SRIDs (`GEOMETRY(ANY)`),
/// and as [`parsed_type`].
pub(crate) fn later_primitive(t: &DataType) -> Result<Option<PrimitiveType>, KrishivError> {
    let (srid, geography) = match t {
        DataType::Null => return parsed_type("unknown").map(Some),
        DataType::Geometry { srid } => (*srid, false),
        DataType::Geography { srid } => (*srid, true),
        _ => return Ok(None),
    };
    let name = if geography { "geography" } else { "geometry" };
    let Srid::Fixed(srid) = srid else {
        return Err(unsupported(format!(
            "Cannot convert Spark {name} with mixed SRID to Iceberg"
        )));
    };
    let crs = Srid::crs(srid, geography)
        .ok_or_else(|| unsupported(format!("a {name} of SRID {srid} in an Iceberg table")))?;
    let text = if geography {
        format!("geography({crs}, spherical)")
    } else {
        format!("geometry({crs})")
    };
    parsed_type(&text).map(Some)
}

/// The Spark type of `t`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for the types Spark's Iceberg integration refuses,
/// with its message: `time` ("Spark does not support time fields") and the
/// nanosecond timestamps ("Cannot convert unsupported type to Spark: ..."); a
/// decimal Spark cannot represent fails with Spark's decimal class, and a geometry or
/// geography of a CRS Spark does not know with `ST_INVALID_CRS_VALUE`.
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
            // `unknown`, `geometry` and `geography`: read by their text, as iceberg-rust
            // 0.11.0 from crates.io has no variants for them (`later_type`).
            other => match later_type(&other.to_string()) {
                Some(LaterType::Unknown) => DataType::Null,
                Some(LaterType::Geometry { crs }) => DataType::Geometry {
                    srid: Srid::Fixed(srid_of_crs(Some(&crs), false)?),
                },
                Some(LaterType::Geography { crs, edges }) => {
                    if !edges.eq_ignore_ascii_case("spherical") {
                        return Err(unsupported(format!(
                            "Spark does not support geography edge algorithm: {edges}"
                        )));
                    }
                    DataType::Geography {
                        srid: Srid::Fixed(srid_of_crs(Some(&crs), true)?),
                    }
                }
                None => {
                    return Err(unsupported(format!(
                        "Cannot convert unsupported type to Spark: {other}"
                    )));
                }
            },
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
/// As [`spark_type`]; `KRISHIV_UNSUPPORTED_FEATURE` for a default value that is not a primitive.
pub(crate) fn spark_field(f: &NestedField) -> Result<StructField, KrishivError> {
    let mut metadata = serde_json::Map::new();
    if let Some(doc) = &f.doc {
        metadata.insert(Metadata::COMMENT.to_owned(), doc.clone().into());
    }
    defaults::spark_metadata(f, &mut metadata)?;
    let field = StructField::new(f.name.clone(), spark_type(&f.field_type)?, !f.required);
    Ok(field.with_metadata(Metadata::from_map(metadata)))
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

/// The Arrow form of [`spark_schema`] without field ids, for rows no file is read for. A plan's types have no ids, and a
/// nested struct's are part of its Arrow type.
///
/// # Errors
/// As [`spark_field`].
pub(crate) fn plain_schema(schema: &Schema) -> Result<arrow_schema::SchemaRef, KrishivError> {
    let spark = spark_schema(schema)?;
    let fields = spark
        .fields()
        .iter()
        .map(|f| f.data_type().to_arrow_field(f.name(), f.nullable()));
    Ok(std::sync::Arc::new(arrow_schema::Schema::new(
        fields.collect::<Vec<_>>(),
    )))
}

/// The Arrow form of [`spark_schema`], with every field's Iceberg id in its
/// [`krishiv_io::FIELD_ID_KEY`] metadata, nested fields included, so files are read by id.
///
/// # Errors
/// As [`spark_field`].
pub(crate) fn arrow_schema(schema: &Schema) -> Result<arrow_schema::SchemaRef, KrishivError> {
    arrow_schema_with(schema, |_, field| Ok(field))
}

/// [`arrow_schema`] as the table schema a scan maps files onto: fields with an initial default
/// carry it, nested ones included, and columns their write default too (`defaults.rs`). Writers use
/// [`arrow_schema`] and [`file_schema`], so that defaults do not reach the files they write.
///
/// # Errors
/// As [`spark_field`].
pub(crate) fn scan_schema(schema: &Schema) -> Result<arrow_schema::SchemaRef, KrishivError> {
    let arrow = arrow_schema_with(schema, |of, field| {
        let mut metadata = field.metadata().clone();
        defaults::scan_metadata(of, &mut metadata)?;
        Ok(field.with_metadata(metadata))
    })?;
    let fields = arrow
        .fields()
        .iter()
        .zip(schema.as_struct().fields())
        .map(|(a, f)| {
            let mut metadata = a.metadata().clone();
            defaults::write_metadata(f, &mut metadata)?;
            Ok(a.as_ref().clone().with_metadata(metadata))
        })
        .collect::<Result<Vec<_>, KrishivError>>()?;
    Ok(std::sync::Arc::new(arrow_schema::Schema::new(fields)))
}

/// [`arrow_schema`] as the data files hold it: `uuid` and `fixed` values, which Spark reads as
/// strings and binaries, are fixed-size binaries, `uuid` with its Arrow extension name (the Parquet
/// `UUID` annotation). A column's comment goes along, for the formats that keep it.
///
/// # Errors
/// As [`spark_field`]; `KRISHIV_UNSUPPORTED_FEATURE` for a `fixed` too long for Arrow.
pub(crate) fn file_schema(schema: &Schema) -> Result<arrow_schema::SchemaRef, KrishivError> {
    arrow_schema_with(schema, |of, field| {
        let mut field = as_stored(of, field)?;
        if let Some(doc) = &of.doc {
            let mut metadata = std::mem::take(field.metadata_mut());
            metadata.insert(krishiv_io::COLUMN_DOC_KEY.to_owned(), doc.clone());
            field.set_metadata(metadata);
        }
        Ok(field)
    })
}

/// `field` with the type the data files hold for `of`.
fn as_stored(
    of: &NestedField,
    field: arrow_schema::Field,
) -> Result<arrow_schema::Field, KrishivError> {
    match of.field_type.as_ref() {
        Type::Primitive(PrimitiveType::Uuid) => {
            let mut metadata = field.metadata().clone();
            metadata.insert(
                krishiv_io::ARROW_EXTENSION_KEY.to_owned(),
                krishiv_io::UUID_EXTENSION.to_owned(),
            );
            Ok(field
                .with_data_type(arrow_schema::DataType::FixedSizeBinary(16))
                .with_metadata(metadata))
        }
        Type::Primitive(PrimitiveType::Fixed(length)) => {
            let length = i32::try_from(*length).map_err(|_| {
                KrishivError::from(KrishivUnsupportedFeature {
                    feature: format!("writing the Iceberg column {} of fixed({length})", of.name),
                })
            })?;
            Ok(field.with_data_type(arrow_schema::DataType::FixedSizeBinary(length)))
        }
        // Spark names a map's repeated group `key_value` in the file.
        Type::Map(_) => Ok(match field.data_type() {
            arrow_schema::DataType::Map(entries, sorted) => {
                let entries = entries.as_ref().clone().with_name("key_value");
                let map = arrow_schema::DataType::Map(std::sync::Arc::new(entries), *sorted);
                field.with_data_type(map)
            }
            _ => field,
        }),
        _ => Ok(field),
    }
}

/// What [`with_ids`] makes of the Arrow form of each Iceberg field, which has its id.
type Annotate = fn(&NestedField, arrow_schema::Field) -> Result<arrow_schema::Field, KrishivError>;

fn arrow_schema_with(
    schema: &Schema,
    annotate: Annotate,
) -> Result<arrow_schema::SchemaRef, KrishivError> {
    let spark = spark_schema(schema)?;
    let fields: Vec<arrow_schema::Field> = spark
        .fields()
        .iter()
        .zip(schema.as_struct().fields())
        .map(|(s, f)| {
            with_ids(
                s.data_type().to_arrow_field(s.name(), s.nullable()),
                f,
                annotate,
            )
        })
        .collect::<Result<_, _>>()?;
    Ok(std::sync::Arc::new(arrow_schema::Schema::new(fields)))
}

/// `field` (the Arrow form of the Iceberg field `of`) with its id, as `annotate` makes it, and so
/// its nested fields.
fn with_ids(
    field: arrow_schema::Field,
    of: &NestedField,
    annotate: Annotate,
) -> Result<arrow_schema::Field, KrishivError> {
    use arrow_schema::DataType as A;
    use std::sync::Arc;
    let child = |f: &arrow_schema::FieldRef, n: &NestedField| {
        with_ids(f.as_ref().clone(), n, annotate).map(Arc::new)
    };
    let data_type = match (field.data_type(), of.field_type.as_ref()) {
        (A::Struct(children), Type::Struct(s)) if children.len() == s.fields().len() => A::Struct(
            children
                .iter()
                .zip(s.fields())
                .map(|(c, n)| child(c, n))
                .collect::<Result<_, _>>()?,
        ),
        (A::List(e), Type::List(l)) => A::List(child(e, &l.element_field)?),
        (A::Map(entries, sorted), Type::Map(m)) => match entries.data_type() {
            A::Struct(kv) if kv.len() == 2 => A::Map(
                Arc::new(entries.as_ref().clone().with_data_type(A::Struct(
                    vec![child(&kv[0], &m.key_field)?, child(&kv[1], &m.value_field)?].into(),
                ))),
                *sorted,
            ),
            _ => field.data_type().clone(),
        },
        _ => field.data_type().clone(),
    };
    let mut metadata = field.metadata().clone();
    metadata.insert(krishiv_io::FIELD_ID_KEY.to_owned(), of.id.to_string());
    annotate(of, field.with_data_type(data_type).with_metadata(metadata))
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
/// and variants, which the MV table does not take yet); an internal error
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
        other => match later_primitive(other)? {
            Some(primitive) => p(primitive),
            None => Err(unsupported(format!(
                "an MV column of type {} in an Iceberg table",
                other.sql()
            ))),
        },
    }
}
