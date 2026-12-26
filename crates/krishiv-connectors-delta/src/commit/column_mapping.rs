// SPDX-License-Identifier: Apache-2.0
//! Column-mapping and type-change bookkeeping for the `metaData` Krishiv writes itself (design
//! note `0.4-delta-actions` §3.2, "Column mapping").
//!
//! The helpers build the schema of an injected `metaData` the way delta-spark does:
//! - [`assign_new_fields`]: each field without a mapping, nested ones included, gets
//!   `delta.columnMapping.id` = `maxColumnId + 1, ...` and a fresh
//!   `delta.columnMapping.physicalName` (`col-<uuid>`), and `delta.columnMapping.maxColumnId` is
//!   raised;
//! - [`rename`]: keeps the field's id and physical name;
//! - [`drop`]: removes the field, and its id is never used again (`maxColumnId` stays);
//! - [`widen`]: keeps id and physical name and appends `{fromType, toType}` to the field's
//!   `delta.typeChanges`.
//!
//! [`walk`] lists every field of a schema with its path, which the shape checks of
//! [`super::actions`] compare between the read schema and the new one.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};

use delta_kernel::schema::{DataType, MetadataValue, PrimitiveType, StructField, StructType};
use serde_json::{Value, json};

/// The table property naming the column mapping mode.
pub const MODE_KEY: &str = "delta.columnMapping.mode";
/// The table property holding the largest column id ever assigned.
pub const MAX_ID_KEY: &str = "delta.columnMapping.maxColumnId";
/// The field metadata key of a column's id.
pub const ID_KEY: &str = "delta.columnMapping.id";
/// The field metadata key of a column's physical name.
pub const PHYSICAL_NAME_KEY: &str = "delta.columnMapping.physicalName";
/// The field metadata key of a column's recorded type changes.
pub const TYPE_CHANGES_KEY: &str = "delta.typeChanges";

/// A table's column mapping mode (`delta.columnMapping.mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// No column mapping: physical names are the logical ones.
    None,
    /// `name`.
    Name,
    /// `id`.
    Id,
}

impl Mode {
    /// The mode `configuration` sets (an unknown value counts as none).
    #[must_use]
    pub fn of(configuration: &HashMap<String, String>) -> Self {
        match configuration.get(MODE_KEY).map(String::as_str) {
            Some("name") => Self::Name,
            Some("id") => Self::Id,
            _ => Self::None,
        }
    }

    /// Whether columns carry ids and physical names.
    #[must_use]
    pub fn is_mapped(self) -> bool {
        self != Self::None
    }
}

/// Why a column-mapping helper refused a change (the caller turns it into its error).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MappingError {
    /// Rename or drop on a table without column mapping `name`/`id`.
    NotMapped,
    /// No field at the path.
    NoSuchField(String),
    /// The type change is not a Delta type widening.
    NotAWidening {
        /// The column.
        column: String,
        /// Its type.
        from: String,
        /// The requested type.
        to: String,
    },
    /// The schema is malformed (a duplicate name, a bad `maxColumnId`, ...).
    Invalid(String),
}

impl std::fmt::Display for MappingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotMapped => f.write_str("the table has no column mapping (`name` or `id`)"),
            Self::NoSuchField(c) => write!(f, "no column `{c}`"),
            Self::NotAWidening { column, from, to } => {
                write!(
                    f,
                    "changing `{column}` from {from} to {to} is not a Delta type widening"
                )
            }
            Self::Invalid(m) => f.write_str(m),
        }
    }
}

/// One field of a schema, at any depth.
#[derive(Debug, Clone)]
pub struct FieldInfo<'a> {
    /// The logical names from the top-level column down (`element`, `key`, `value` for the
    /// struct inside an array or map).
    pub path: Vec<String>,
    /// The field.
    pub field: &'a StructField,
}

impl FieldInfo<'_> {
    /// `delta.columnMapping.id`.
    pub fn id(&self) -> Option<i64> {
        self.field.column_mapping_id()
    }

    /// `delta.columnMapping.physicalName`.
    pub fn physical_name(&self) -> Option<&str> {
        match self.field.metadata.get(PHYSICAL_NAME_KEY) {
            Some(MetadataValue::String(s)) => Some(s),
            _ => None,
        }
    }

    /// The path joined with dots, for messages.
    pub fn dotted(&self) -> String {
        self.path.join(".")
    }
}

/// Every field of `schema`, depth first, parents before children.
pub fn walk(schema: &StructType) -> Vec<FieldInfo<'_>> {
    fn in_type<'a>(t: &'a DataType, path: &[String], out: &mut Vec<FieldInfo<'a>>) {
        match t {
            DataType::Struct(s) => in_struct(s, path, out),
            DataType::Array(a) => {
                let mut p = path.to_vec();
                p.push("element".to_owned());
                in_type(&a.element_type, &p, out);
            }
            DataType::Map(m) => {
                let mut p = path.to_vec();
                p.push("key".to_owned());
                in_type(&m.key_type, &p, out);
                let mut p = path.to_vec();
                p.push("value".to_owned());
                in_type(&m.value_type, &p, out);
            }
            _ => {}
        }
    }
    fn in_struct<'a>(s: &'a StructType, path: &[String], out: &mut Vec<FieldInfo<'a>>) {
        for f in s.fields() {
            let mut p = path.to_vec();
            p.push(f.name.clone());
            out.push(FieldInfo {
                path: p.clone(),
                field: f,
            });
            in_type(&f.data_type, &p, out);
        }
    }
    let mut out = Vec::new();
    in_struct(schema, &[], &mut out);
    out
}

/// The type of a field with every nested struct's fields removed: what a type change is judged
/// on (the children are compared on their own).
pub fn shallow_type(t: &DataType) -> Value {
    match t {
        DataType::Struct(_) => json!("struct"),
        DataType::Array(a) => {
            json!({"array": shallow_type(&a.element_type), "containsNull": a.contains_null})
        }
        DataType::Map(m) => json!({
            "map": [shallow_type(&m.key_type), shallow_type(&m.value_type)],
            "valueContainsNull": m.value_contains_null,
        }),
        other => serde_json::to_value(other).unwrap_or(Value::Null),
    }
}

/// The type name Delta records in `delta.typeChanges` (`integer`, `decimal(10,2)`, ...).
fn type_name(t: &PrimitiveType) -> String {
    match serde_json::to_value(t) {
        Ok(Value::String(s)) => s,
        _ => format!("{t:?}"),
    }
}

/// Whether changing a column from `from` to `to` is a Delta type widening (`PROTOCOL.md`, "Type
/// Widening": integer types to wider integers and to `double`; `byte`, `short` and `int` to
/// `decimal(10 + k1, k2)` and `long` to `decimal(20 + k1, k2)`, `k1 >= k2 >= 0`; `float` to
/// `double`; a decimal to one with no fewer integer and fraction digits; `date` to
/// `timestamp_ntz`).
#[must_use]
pub fn is_widening(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    use PrimitiveType as P;
    let int_digits = |t: &P| match t {
        P::Byte | P::Short | P::Integer => Some(10),
        P::Long => Some(20),
        _ => None,
    };
    match (from, to) {
        (P::Byte, P::Short | P::Integer | P::Long | P::Double)
        | (P::Short, P::Integer | P::Long | P::Double)
        | (P::Integer, P::Long | P::Double)
        | (P::Float, P::Double)
        | (P::Date, P::TimestampNtz) => true,
        (P::Byte | P::Short | P::Integer | P::Long, P::Decimal(d)) => {
            int_digits(from).is_some_and(|n| i32::from(d.precision()) - i32::from(d.scale()) >= n)
        }
        (P::Decimal(a), P::Decimal(b)) => {
            a != b
                && b.scale() >= a.scale()
                && i32::from(b.precision()) - i32::from(b.scale())
                    >= i32::from(a.precision()) - i32::from(a.scale())
        }
        _ => false,
    }
}

/// The type changes recorded on `field` (`delta.typeChanges`), as JSON objects.
pub fn type_changes(field: &StructField) -> Vec<Value> {
    match field.metadata.get(TYPE_CHANGES_KEY) {
        Some(MetadataValue::Other(Value::Array(a))) => a.clone(),
        Some(MetadataValue::String(s)) => match serde_json::from_str::<Value>(s) {
            Ok(Value::Array(a)) => a,
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

/// Whether `field`'s last recorded type change is `from` to `to`.
pub fn records_change(field: &StructField, from: &PrimitiveType, to: &PrimitiveType) -> bool {
    type_changes(field).last().is_some_and(|c| {
        c.get("fromType") == Some(&json!(type_name(from)))
            && c.get("toType") == Some(&json!(type_name(to)))
    })
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A random version-4 UUID string (std's randomly keyed hasher; the crate has no `uuid`
/// dependency): only the uniqueness of physical names and staged commit files rests on it.
pub(super) fn uuid4() -> String {
    let state = std::collections::hash_map::RandomState::new();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let word = |salt: u64| {
        let mut h = state.build_hasher();
        h.write_u64(salt);
        h.write_u64(n);
        h.write_u128(nanos);
        h.finish()
    };
    let (hi, lo) = (word(1), word(2));
    let hi = (hi & 0xffff_ffff_ffff_0fff) | 0x0000_0000_0000_4000;
    let lo = (lo & 0x3fff_ffff_ffff_ffff) | 0x8000_0000_0000_0000;
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        hi >> 32,
        (hi >> 16) & 0xffff,
        hi & 0xffff,
        lo >> 48,
        lo & 0xffff_ffff_ffff
    )
}

/// `delta.columnMapping.maxColumnId` of `configuration` (0 when unset).
///
/// # Errors
/// A value that is not a non-negative integer.
pub fn max_column_id(configuration: &HashMap<String, String>) -> Result<i64, MappingError> {
    match configuration.get(MAX_ID_KEY) {
        None => Ok(0),
        Some(v) => v
            .parse::<i64>()
            .ok()
            .filter(|n| *n >= 0)
            .ok_or_else(|| MappingError::Invalid(format!("{MAX_ID_KEY} is `{v}`"))),
    }
}

/// `schema` with every field that has no `delta.columnMapping.id` given the next id and a fresh
/// physical name, depth first; `configuration`'s `maxColumnId` is raised to the last id given.
///
/// # Errors
/// A malformed `maxColumnId`, or a field with an id but no physical name.
pub fn assign_new_fields(
    schema: StructType,
    configuration: &mut HashMap<String, String>,
) -> Result<StructType, MappingError> {
    assign(schema, configuration, false)
}

/// `schema` of a table that has no column mapping yet, ready for turning mapping mode `name` on
/// (delta-spark's `ALTER TABLE .. SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name')`):
/// every field gets the next id and **its own name as physical name**, so the existing files,
/// written with logical names, keep reading; `configuration`'s `maxColumnId` is raised to the
/// last id given. Mode and protocol are the caller's to set.
///
/// # Errors
/// A malformed `maxColumnId`, or a field that already carries an id or a physical name.
pub fn enable_on_existing(
    schema: StructType,
    configuration: &mut HashMap<String, String>,
) -> Result<StructType, MappingError> {
    if let Some(f) = walk(&schema)
        .iter()
        .find(|f| f.id().is_some() || f.physical_name().is_some())
    {
        return Err(MappingError::Invalid(format!(
            "column `{}` already carries column mapping metadata",
            f.dotted()
        )));
    }
    assign(schema, configuration, true)
}

/// [`assign_new_fields`] and [`enable_on_existing`]: physical names are fresh `col-<uuid>`
/// names, or the fields' own names when `own_names`.
fn assign(
    schema: StructType,
    configuration: &mut HashMap<String, String>,
    own_names: bool,
) -> Result<StructType, MappingError> {
    fn in_type(t: DataType, next: &mut i64, own: bool) -> Result<DataType, MappingError> {
        Ok(match t {
            DataType::Struct(s) => DataType::Struct(Box::new(in_struct(*s, next, own)?)),
            DataType::Array(mut a) => {
                a.element_type = in_type(a.element_type, next, own)?;
                DataType::Array(a)
            }
            DataType::Map(mut m) => {
                m.key_type = in_type(m.key_type, next, own)?;
                m.value_type = in_type(m.value_type, next, own)?;
                DataType::Map(m)
            }
            other => other,
        })
    }
    fn in_struct(s: StructType, next: &mut i64, own: bool) -> Result<StructType, MappingError> {
        let fields = s
            .into_fields()
            .map(|mut f| {
                match (
                    f.column_mapping_id(),
                    f.metadata.contains_key(PHYSICAL_NAME_KEY),
                ) {
                    (Some(_), true) => {}
                    (None, false) => {
                        *next += 1;
                        f.metadata
                            .insert(ID_KEY.to_owned(), MetadataValue::Number(*next));
                        let physical = if own {
                            f.name.clone()
                        } else {
                            format!("col-{}", uuid4())
                        };
                        f.metadata.insert(
                            PHYSICAL_NAME_KEY.to_owned(),
                            MetadataValue::String(physical),
                        );
                    }
                    _ => {
                        return Err(MappingError::Invalid(format!(
                            "column `{}` has only one of {ID_KEY} and {PHYSICAL_NAME_KEY}",
                            f.name
                        )));
                    }
                }
                f.data_type = in_type(f.data_type, next, own)?;
                Ok(f)
            })
            .collect::<Result<Vec<_>, _>>()?;
        StructType::try_new(fields).map_err(|e| MappingError::Invalid(e.to_string()))
    }
    let mut next = max_column_id(configuration)?;
    let start = next;
    let schema = in_struct(schema, &mut next, own_names)?;
    if next != start || !configuration.contains_key(MAX_ID_KEY) {
        configuration.insert(MAX_ID_KEY.to_owned(), next.to_string());
    }
    Ok(schema)
}

/// `schema` with `f` applied to the field at `path` (logical names; `element`, `key`, `value`
/// step into arrays and maps); `f` returns the replacement, or `None` to remove the field.
fn edit(
    schema: StructType,
    path: &[String],
    f: &mut dyn FnMut(StructField) -> Result<Option<StructField>, MappingError>,
) -> Result<StructType, MappingError> {
    fn in_type(
        t: DataType,
        path: &[String],
        f: &mut dyn FnMut(StructField) -> Result<Option<StructField>, MappingError>,
        whole: &str,
    ) -> Result<DataType, MappingError> {
        let missing = || MappingError::NoSuchField(whole.to_owned());
        Ok(match (t, path.first().map(String::as_str)) {
            (DataType::Struct(s), Some(_)) => {
                DataType::Struct(Box::new(in_struct(*s, path, f, whole)?))
            }
            (DataType::Array(mut a), Some("element")) => {
                a.element_type = in_type(a.element_type, &path[1..], f, whole)?;
                DataType::Array(a)
            }
            (DataType::Map(mut m), Some("key")) => {
                m.key_type = in_type(m.key_type, &path[1..], f, whole)?;
                DataType::Map(m)
            }
            (DataType::Map(mut m), Some("value")) => {
                m.value_type = in_type(m.value_type, &path[1..], f, whole)?;
                DataType::Map(m)
            }
            _ => return Err(missing()),
        })
    }
    fn in_struct(
        s: StructType,
        path: &[String],
        f: &mut dyn FnMut(StructField) -> Result<Option<StructField>, MappingError>,
        whole: &str,
    ) -> Result<StructType, MappingError> {
        let Some((name, rest)) = path.split_first() else {
            return Err(MappingError::NoSuchField(whole.to_owned()));
        };
        if !s.contains(name) {
            return Err(MappingError::NoSuchField(whole.to_owned()));
        }
        let mut fields = Vec::with_capacity(s.num_fields());
        for mut field in s.into_fields() {
            if &field.name != name {
                fields.push(field);
            } else if rest.is_empty() {
                if let Some(new) = f(field)? {
                    fields.push(new);
                }
            } else {
                field.data_type = in_type(field.data_type, rest, f, whole)?;
                fields.push(field);
            }
        }
        StructType::try_new(fields).map_err(|e| MappingError::Invalid(e.to_string()))
    }
    let whole = path.join(".");
    in_struct(schema, path, f, &whole)
}

/// `schema` with the field at `path` renamed to `new_name`, keeping its id and physical name.
///
/// # Errors
/// [`MappingError::NotMapped`] on a table without column mapping; no field at `path`; a name
/// already used beside it.
pub fn rename(
    schema: StructType,
    mode: Mode,
    path: &[String],
    new_name: &str,
) -> Result<StructType, MappingError> {
    if !mode.is_mapped() {
        return Err(MappingError::NotMapped);
    }
    edit(schema, path, &mut |f| Ok(Some(f.with_name(new_name))))
}

/// `schema` without the field at `path`; its id is not reused (`maxColumnId` is unchanged).
///
/// # Errors
/// [`MappingError::NotMapped`] on a table without column mapping; no field at `path`.
pub fn drop(schema: StructType, mode: Mode, path: &[String]) -> Result<StructType, MappingError> {
    if !mode.is_mapped() {
        return Err(MappingError::NotMapped);
    }
    edit(schema, path, &mut |_| Ok(None))
}

/// `schema` with the primitive field at `path` widened to `to`, keeping its id and physical
/// name, and `{"fromType", "toType"}` appended to its `delta.typeChanges`.
///
/// # Errors
/// No primitive field at `path`, or a change that is not a widening ([`is_widening`]).
pub fn widen(
    schema: StructType,
    path: &[String],
    to: &PrimitiveType,
) -> Result<StructType, MappingError> {
    let column = path.join(".");
    edit(schema, path, &mut |mut f| {
        let DataType::Primitive(from) = &f.data_type else {
            return Err(MappingError::NotAWidening {
                column: column.clone(),
                from: shallow_type(&f.data_type).to_string(),
                to: type_name(to),
            });
        };
        if !is_widening(from, to) {
            return Err(MappingError::NotAWidening {
                column: column.clone(),
                from: type_name(from),
                to: type_name(to),
            });
        }
        let mut changes = type_changes(&f);
        changes.push(json!({"fromType": type_name(from), "toType": type_name(to)}));
        f.metadata.insert(
            TYPE_CHANGES_KEY.to_owned(),
            MetadataValue::Other(Value::Array(changes)),
        );
        f.data_type = DataType::Primitive(to.clone());
        Ok(Some(f))
    })
}

#[cfg(test)]
mod tests {
    use delta_kernel::schema::DecimalType;

    use super::*;

    fn schema() -> StructType {
        StructType::try_new([
            StructField::nullable("a", DataType::INTEGER),
            StructField::nullable(
                "s",
                DataType::try_struct_type([StructField::nullable("x", DataType::FLOAT)]).unwrap(),
            ),
        ])
        .unwrap()
    }

    fn p(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn new_fields_get_the_next_ids_and_fresh_physical_names() {
        let mut config = HashMap::from([(MAX_ID_KEY.to_owned(), "4".to_owned())]);
        let s = assign_new_fields(schema(), &mut config).unwrap();
        let ids: Vec<_> = walk(&s).iter().map(FieldInfo::id).collect();
        assert_eq!(ids, vec![Some(5), Some(6), Some(7)]);
        assert_eq!(config[MAX_ID_KEY], "7");
        let names: Vec<_> = walk(&s)
            .iter()
            .map(|f| f.physical_name().unwrap().to_owned())
            .collect();
        assert!(
            names.iter().all(|n| n.starts_with("col-") && n.len() == 40),
            "{names:?}"
        );
        let unique: std::collections::BTreeSet<_> = names.iter().collect();
        assert_eq!(unique.len(), 3);
        // Assigning again changes nothing.
        let again = assign_new_fields(s.clone(), &mut config).unwrap();
        assert_eq!(again, s);
        assert_eq!(config[MAX_ID_KEY], "7");
    }

    #[test]
    fn rename_and_drop_need_column_mapping_and_keep_ids() {
        assert_eq!(
            rename(schema(), Mode::None, &p(&["a"]), "b").unwrap_err(),
            MappingError::NotMapped
        );
        assert_eq!(
            drop(schema(), Mode::None, &p(&["a"])).unwrap_err(),
            MappingError::NotMapped
        );
        let mut config = HashMap::new();
        let s = assign_new_fields(schema(), &mut config).unwrap();
        let r = rename(s.clone(), Mode::Name, &p(&["s", "x"]), "y").unwrap();
        let before = walk(&s);
        let after = walk(&r);
        assert_eq!(after[2].dotted(), "s.y");
        assert_eq!(after[2].id(), before[2].id());
        assert_eq!(after[2].physical_name(), before[2].physical_name());
        let d = drop(s, Mode::Id, &p(&["a"])).unwrap();
        assert_eq!(walk(&d).len(), 2);
        assert_eq!(config[MAX_ID_KEY], "3");
        assert_eq!(
            drop(d, Mode::Id, &p(&["nope"])).unwrap_err(),
            MappingError::NoSuchField("nope".to_owned())
        );
    }

    #[test]
    fn widen_records_the_type_change() {
        let w = widen(schema(), &p(&["a"]), &PrimitiveType::Long).unwrap();
        let w = widen(
            w,
            &p(&["a"]),
            &PrimitiveType::Decimal(DecimalType::try_new(21, 2).unwrap()),
        )
        .unwrap_err();
        assert!(matches!(w, MappingError::NotAWidening { .. }), "{w:?}");
        let w = widen(schema(), &p(&["a"]), &PrimitiveType::Long).unwrap();
        let a = w.field("a").unwrap();
        assert_eq!(a.data_type, DataType::LONG);
        assert_eq!(
            type_changes(a),
            vec![json!({"fromType": "integer", "toType": "long"})]
        );
        assert!(records_change(
            a,
            &PrimitiveType::Integer,
            &PrimitiveType::Long
        ));
        let e = widen(schema(), &p(&["s", "x"]), &PrimitiveType::Integer).unwrap_err();
        assert!(matches!(e, MappingError::NotAWidening { .. }));
    }

    #[test]
    fn the_delta_widening_table() {
        use PrimitiveType as P;
        let dec = |p, s| P::Decimal(DecimalType::try_new(p, s).unwrap());
        assert!(is_widening(&P::Byte, &P::Long));
        assert!(is_widening(&P::Integer, &P::Double));
        assert!(is_widening(&P::Integer, &dec(10, 0)));
        assert!(!is_widening(&P::Integer, &dec(10, 1)));
        assert!(!is_widening(&P::Byte, &dec(3, 0)));
        assert!(!is_widening(&P::Short, &dec(5, 0)));
        assert!(!is_widening(&P::Short, &dec(9, 0)));
        assert!(is_widening(&P::Byte, &dec(10, 0)));
        assert!(is_widening(&P::Short, &dec(12, 2)));
        assert!(!is_widening(&P::Short, &dec(11, 2)));
        assert!(is_widening(&P::Long, &dec(20, 0)));
        assert!(!is_widening(&P::Long, &P::Double));
        assert!(is_widening(&dec(10, 2), &dec(12, 4)));
        assert!(!is_widening(&dec(10, 2), &dec(12, 1)));
        assert!(!is_widening(&dec(10, 2), &dec(11, 4)));
        assert!(is_widening(&P::Date, &P::TimestampNtz));
        assert!(!is_widening(&P::Long, &P::Integer));
        assert!(!is_widening(&P::String, &P::Binary));
    }
}
