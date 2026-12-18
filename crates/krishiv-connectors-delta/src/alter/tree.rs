// SPDX-License-Identifier: Apache-2.0
//! An editable copy of a table's schema, the resolution of a column path in it as Spark's
//! analyzer resolves one, and the type texts Spark's errors print.
//!
//! The kernel's `StructType` is immutable, so a schema change edits this tree and builds the
//! kernel schema again.

use std::collections::HashMap;

use delta_kernel::KernelResult;
use delta_kernel::schema::{ArrayType, DataType, MapType, MetadataValue, PrimitiveType};
use delta_kernel::schema::{StructField, StructType};

/// The metadata key of a field's comment.
pub(super) const COMMENT: &str = "comment";

/// The metadata key of the `CHAR(n)` / `VARCHAR(n)` type a string column was declared with.
pub(super) const CHAR_VARCHAR: &str = "__CHAR_VARCHAR_TYPE_STRING";

/// A column type: the leaves are kept as the kernel has them.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum Ty {
    /// A primitive or Variant type.
    Leaf(DataType),
    /// A struct and its fields, in order.
    Struct(Vec<Fld>),
    /// An array of the element type, and whether it may hold NULL.
    Array(Box<Ty>, bool),
    /// A map of the key and value types, and whether a value may be NULL.
    Map(Box<Ty>, Box<Ty>, bool),
}

/// A struct field.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct Fld {
    pub(super) name: String,
    pub(super) ty: Ty,
    pub(super) nullable: bool,
    pub(super) metadata: HashMap<String, MetadataValue>,
}

impl Fld {
    /// The text of the comment, if the field has one.
    pub(super) fn comment(&self) -> Option<&str> {
        match self.metadata.get(COMMENT) {
            Some(MetadataValue::String(s)) => Some(s),
            _ => None,
        }
    }
}

/// The tree of `schema`.
pub(super) fn of_struct(schema: &StructType) -> Vec<Fld> {
    schema.fields().map(of_field).collect()
}

pub(super) fn of_field(f: &StructField) -> Fld {
    Fld {
        name: f.name().clone(),
        ty: of_type(f.data_type()),
        nullable: f.is_nullable(),
        metadata: f.metadata.clone(),
    }
}

fn of_type(t: &DataType) -> Ty {
    match t {
        DataType::Struct(s) => Ty::Struct(of_struct(s)),
        DataType::Array(a) => Ty::Array(Box::new(of_type(&a.element_type)), a.contains_null),
        DataType::Map(m) => Ty::Map(
            Box::new(of_type(&m.key_type)),
            Box::new(of_type(&m.value_type)),
            m.value_contains_null,
        ),
        other => Ty::Leaf(other.clone()),
    }
}

/// The kernel schema of `fields`.
///
/// # Errors
/// The kernel's schema validation (a repeated field name).
pub(super) fn to_struct(fields: &[Fld]) -> KernelResult<StructType> {
    StructType::try_new(
        fields
            .iter()
            .map(to_field)
            .collect::<KernelResult<Vec<_>>>()?,
    )
}

fn to_field(f: &Fld) -> KernelResult<StructField> {
    let mut field = StructField::new(f.name.clone(), to_type(&f.ty)?, f.nullable);
    field.metadata.clone_from(&f.metadata);
    Ok(field)
}

fn to_type(t: &Ty) -> KernelResult<DataType> {
    Ok(match t {
        Ty::Leaf(t) => t.clone(),
        Ty::Struct(fields) => DataType::Struct(Box::new(to_struct(fields)?)),
        Ty::Array(e, contains_null) => {
            DataType::Array(Box::new(ArrayType::new(to_type(e)?, *contains_null)))
        }
        Ty::Map(k, v, value_contains_null) => DataType::Map(Box::new(MapType::new(
            to_type(k)?,
            to_type(v)?,
            *value_contains_null,
        ))),
    })
}

/// The type name Delta's `operationParameters` print for a column's type: the primitive's
/// log name (`long`, `decimal(10,2)`), `struct`, `array` or `map`.
pub(super) fn type_name(t: &Ty) -> String {
    match t {
        Ty::Struct(_) => "struct".to_owned(),
        Ty::Array(..) => "array".to_owned(),
        Ty::Map(..) => "map".to_owned(),
        Ty::Leaf(t) => match serde_json::to_value(t) {
            Ok(serde_json::Value::String(s)) => s,
            _ => "variant".to_owned(),
        },
    }
}

/// How one part of a path was reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Hop {
    /// The field at this index of the struct.
    Field(usize),
    /// The element of an array.
    Element,
    /// The key of a map.
    Key,
    /// The value of a map.
    Value,
}

/// Why a path does not resolve.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Failure {
    /// The part at this index names nothing in the struct before it.
    Missing(usize),
    /// The part at this index follows a type that has no fields.
    NotStruct(usize),
}

/// A path resolved in a schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Located {
    /// How each part was reached.
    pub(super) hops: Vec<Hop>,
    /// Each part spelled as the schema spells it.
    pub(super) names: Vec<String>,
}

/// Whether the names `a` and `b` are the same under the session's resolver.
pub(super) fn same(a: &str, b: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        a == b
    } else {
        a.eq_ignore_ascii_case(b) || a.to_lowercase() == b.to_lowercase()
    }
}

/// The index of the field called `name` among `fields`.
pub(super) fn find(fields: &[Fld], name: &str, case_sensitive: bool) -> Option<usize> {
    fields
        .iter()
        .position(|f| same(&f.name, name, case_sensitive))
}

/// Resolves `parts` from the root `fields`: a struct's part is a field, an array's is
/// `element`, a map's is `key` or `value`.
///
/// # Errors
/// The [`Failure`] at the first part that does not resolve.
pub(super) fn locate(
    fields: &[Fld],
    parts: &[String],
    case_sensitive: bool,
) -> Result<Located, Failure> {
    let mut out = Located {
        hops: Vec::with_capacity(parts.len()),
        names: Vec::with_capacity(parts.len()),
    };
    let mut current = Cursor::Fields(fields);
    for (i, part) in parts.iter().enumerate() {
        let (hop, name, next) = match current {
            Cursor::Fields(fs) => {
                let at = find(fs, part, case_sensitive).ok_or(Failure::Missing(i))?;
                (Hop::Field(at), fs[at].name.clone(), cursor(&fs[at].ty))
            }
            Cursor::Ty(Ty::Array(e, _)) if same(part, "element", case_sensitive) => {
                (Hop::Element, "element".to_owned(), cursor(e))
            }
            Cursor::Ty(Ty::Map(k, _, _)) if same(part, "key", case_sensitive) => {
                (Hop::Key, "key".to_owned(), cursor(k))
            }
            Cursor::Ty(Ty::Map(_, v, _)) if same(part, "value", case_sensitive) => {
                (Hop::Value, "value".to_owned(), cursor(v))
            }
            Cursor::Ty(Ty::Array(..) | Ty::Map(..)) => return Err(Failure::Missing(i)),
            Cursor::Ty(_) => return Err(Failure::NotStruct(i)),
        };
        out.hops.push(hop);
        out.names.push(name);
        current = next;
    }
    Ok(out)
}

#[derive(Clone, Copy)]
enum Cursor<'a> {
    Fields(&'a [Fld]),
    Ty(&'a Ty),
}

fn cursor(t: &Ty) -> Cursor<'_> {
    match t {
        Ty::Struct(fs) => Cursor::Fields(fs),
        other => Cursor::Ty(other),
    }
}

/// The fields of the struct `hops` leads to from `fields` (the root when `hops` is empty), or
/// `None` when it leads to a type that is no struct.
pub(super) fn struct_at<'a>(fields: &'a mut Vec<Fld>, hops: &[Hop]) -> Option<&'a mut Vec<Fld>> {
    let Some((first, rest)) = hops.split_first() else {
        return Some(fields);
    };
    match first {
        Hop::Field(i) => ty_struct(&mut fields.get_mut(*i)?.ty, rest),
        _ => None,
    }
}

fn ty_struct<'a>(ty: &'a mut Ty, hops: &[Hop]) -> Option<&'a mut Vec<Fld>> {
    let Some((first, rest)) = hops.split_first() else {
        return match ty {
            Ty::Struct(fs) => Some(fs),
            _ => None,
        };
    };
    match (first, ty) {
        (Hop::Field(i), Ty::Struct(fs)) => ty_struct(&mut fs.get_mut(*i)?.ty, rest),
        (Hop::Element, Ty::Array(e, _)) => ty_struct(e, rest),
        (Hop::Key, Ty::Map(k, _, _)) => ty_struct(k, rest),
        (Hop::Value, Ty::Map(_, v, _)) => ty_struct(v, rest),
        _ => None,
    }
}

/// The type `hops` lead to, and for a path that ends in an array or map part, whether that
/// part's type may hold NULL (an element, a value; a key never).
pub(super) fn ty_at<'a>(fields: &'a [Fld], hops: &[Hop]) -> Option<(&'a Ty, bool)> {
    let (first, rest) = hops.split_first()?;
    let Hop::Field(i) = first else {
        return None;
    };
    let field = fields.get(*i)?;
    let mut ty = &field.ty;
    let mut nullable = field.nullable;
    for hop in rest {
        match (hop, ty) {
            (Hop::Field(i), Ty::Struct(fs)) => {
                let f = fs.get(*i)?;
                ty = &f.ty;
                nullable = f.nullable;
            }
            (Hop::Element, Ty::Array(e, contains_null)) => {
                ty = e;
                nullable = *contains_null;
            }
            (Hop::Key, Ty::Map(k, _, _)) => {
                ty = k;
                nullable = false;
            }
            (Hop::Value, Ty::Map(_, v, contains_null)) => {
                ty = v;
                nullable = *contains_null;
            }
            _ => return None,
        }
    }
    Some((ty, nullable))
}

/// The field `hops` lead to, mutably: `None` when the path ends at an array element or a map
/// key or value, which are no fields.
pub(super) fn field_at<'a>(fields: &'a mut Vec<Fld>, hops: &[Hop]) -> Option<&'a mut Fld> {
    let (last, parent) = hops.split_last()?;
    let Hop::Field(i) = last else {
        return None;
    };
    struct_at(fields, parent)?.get_mut(*i)
}

/// Spark's `DataType.sql` of `t`, as the `<struct>` of its errors prints it.
pub(super) fn sql_type(t: &Ty) -> String {
    match t {
        Ty::Struct(fields) => format!("STRUCT<{}>", sql_fields(fields)),
        Ty::Array(e, _) => format!("ARRAY<{}>", sql_type(e)),
        Ty::Map(k, v, _) => format!("MAP<{}, {}>", sql_type(k), sql_type(v)),
        Ty::Leaf(DataType::Primitive(p)) => match p {
            PrimitiveType::String => "STRING".to_owned(),
            PrimitiveType::Long => "BIGINT".to_owned(),
            PrimitiveType::Integer => "INT".to_owned(),
            PrimitiveType::Short => "SMALLINT".to_owned(),
            PrimitiveType::Byte => "TINYINT".to_owned(),
            PrimitiveType::Float => "FLOAT".to_owned(),
            PrimitiveType::Double => "DOUBLE".to_owned(),
            PrimitiveType::Boolean => "BOOLEAN".to_owned(),
            PrimitiveType::Binary => "BINARY".to_owned(),
            PrimitiveType::Date => "DATE".to_owned(),
            PrimitiveType::Timestamp => "TIMESTAMP".to_owned(),
            PrimitiveType::TimestampNtz => "TIMESTAMP_NTZ".to_owned(),
            PrimitiveType::Decimal(d) => format!("DECIMAL({},{})", d.precision(), d.scale()),
            other => format!("{other:?}").to_uppercase(),
        },
        Ty::Leaf(DataType::Variant(_)) => "VARIANT".to_owned(),
        Ty::Leaf(other) => format!("{other:?}").to_uppercase(),
    }
}

/// The fields of a struct as Spark's `StructField.sql` prints them, comma separated.
pub(super) fn sql_fields(fields: &[Fld]) -> String {
    fields
        .iter()
        .map(|f| {
            let mut text = format!("{}: {}", quote_if_needed(&f.name), sql_type(&f.ty));
            if !f.nullable {
                text.push_str(" NOT NULL");
            }
            if let Some(comment) = f.comment() {
                text.push_str(&format!(
                    " COMMENT '{}'",
                    comment.replace('\\', "\\\\").replace('\'', "\\'")
                ));
            }
            text
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// A name as Spark's `QuotingUtils.quoteIfNeeded` writes it: in backquotes unless it is
/// made of letters, digits and underscores and does not start with a digit.
fn quote_if_needed(name: &str) -> String {
    let plain = !name.is_empty()
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.starts_with(|c: char| c.is_ascii_digit());
    if plain {
        name.to_owned()
    } else {
        format!("`{}`", name.replace('`', "``"))
    }
}
