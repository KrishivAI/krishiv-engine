// SPDX-License-Identifier: Apache-2.0
//! The read check of `VARIANT`-annotated groups (Spark 4.1 and later,
//! `ParquetToSparkSchemaConverter.convertGroupField`): a group annotated
//! `VARIANT(1)` reads only as a `variant`. A read schema that asks for
//! anything else there (a `struct<value: binary, metadata: binary>`, a
//! `string`) fails with `FAILED_READ_FILE.NO_HINT` caused by
//! `_LEGACY_ERROR_TEMP_3071`, whose text names the group as parquet-java
//! prints it, clipped to the read type (Spark's `ParquetReadSupport`), and
//! the read type's SQL. `spark.sql.parquet.ignoreVariantAnnotation` (session
//! only) turns the check off: the group then reads as the struct asked for.
//!
//! Only by-name reads are checked (Spark's file sources); table formats that
//! match by field id read through their own readers in Spark.

use arrow_schema::{DataType, Schema, TimeUnit as ArrowUnit};
use krishiv_common::error::LegacyErrorTemp3071;
use krishiv_types::DataType as SparkType;
use parquet::basic::{ConvertedType, LogicalType, Repetition, TimeUnit, Type as PhysicalType};
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};

use super::variant::{group_fields, is_variant_group, list_element};
use crate::error::{FormatError, FormatResult};

/// One step from a top-level column down to a nested type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    /// A struct field (or the top-level column) of this name.
    Field(String),
    /// A list's element.
    Element,
    /// A map's value.
    Value,
}

/// A group annotated `VARIANT` and where it is.
#[derive(Debug, Clone)]
pub(crate) struct Annotated {
    /// The steps from the top level to the group.
    pub(crate) path: Vec<Step>,
    /// The group as the file declares it.
    pub(crate) group: TypePtr,
}

/// Every group of `descr` annotated `VARIANT`, at any depth (inside
/// structs, list elements and map values), in schema order.
pub(super) fn annotated_groups(descr: &SchemaDescriptor) -> Vec<Annotated> {
    let mut out = Vec::new();
    let mut path = Vec::new();
    for t in descr.root_schema().get_fields() {
        path.push(Step::Field(t.name().to_owned()));
        collect(t, &mut path, &mut out);
        path.pop();
    }
    out
}

fn collect(t: &TypePtr, path: &mut Vec<Step>, out: &mut Vec<Annotated>) {
    if is_variant_group(t) {
        out.push(Annotated {
            path: path.clone(),
            group: std::sync::Arc::clone(t),
        });
        return;
    }
    if !t.is_group() {
        return;
    }
    let info = t.get_basic_info();
    let is_list = matches!(info.logical_type_ref(), Some(LogicalType::List))
        || info.converted_type() == ConvertedType::LIST;
    let is_map = matches!(info.logical_type_ref(), Some(LogicalType::Map))
        || matches!(
            info.converted_type(),
            ConvertedType::MAP | ConvertedType::MAP_KEY_VALUE
        );
    if is_list {
        if let Some(e) = list_element(t) {
            path.push(Step::Element);
            collect(e, path, out);
            path.pop();
        }
    } else if is_map {
        if let Some(v) = group_fields(t)
            .first()
            .and_then(|kv| group_fields(kv).get(1))
        {
            path.push(Step::Value);
            collect(v, path, out);
            path.pop();
        }
    } else {
        for c in group_fields(t) {
            path.push(Step::Field(c.name().to_owned()));
            collect(c, path, out);
            path.pop();
        }
    }
}

fn same_name(a: &str, b: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        a == b
    } else {
        // As `SchemaMapper` folds names.
        a.to_lowercase() == b.to_lowercase()
    }
}

/// The type `requested` (the pruned read schema) asks for at `path`, or
/// `None` when the read does not reach it.
fn requested_at<'a>(
    requested: &'a Schema,
    path: &[Step],
    case_sensitive: bool,
) -> Option<&'a DataType> {
    let (Step::Field(root), rest) = path.split_first()? else {
        return None;
    };
    let mut dt = requested
        .fields()
        .iter()
        .find(|f| same_name(f.name(), root, case_sensitive))?
        .data_type();
    for step in rest {
        dt = match (step, dt) {
            (Step::Field(name), DataType::Struct(children)) => children
                .iter()
                .find(|c| same_name(c.name(), name, case_sensitive))?
                .data_type(),
            (
                Step::Element,
                DataType::List(e) | DataType::LargeList(e) | DataType::FixedSizeList(e, _),
            ) => e.data_type(),
            (Step::Value, DataType::Map(entries, _)) => match entries.data_type() {
                DataType::Struct(kv) if kv.len() == 2 => kv[1].data_type(),
                _ => return None,
            },
            _ => return None,
        };
    }
    Some(dt)
}

/// Refuses a read of `annotated` groups as anything but a variant, as
/// Spark 4.1 and later refuse it, the first in schema order.
pub(super) fn check(
    annotated: &[Annotated],
    requested: &Schema,
    case_sensitive: bool,
) -> FormatResult<()> {
    for a in annotated {
        let Some(dt) = requested_at(requested, &a.path, case_sensitive) else {
            continue;
        };
        if krishiv_types::arrow::is_variant_struct(dt) {
            continue;
        }
        let found = SparkType::from_arrow(dt).map_or_else(|_| dt.to_string(), |t| t.sql());
        let mut group = String::new();
        render(&a.group, Some(dt), case_sensitive, "", &mut group);
        let msg = format!(
            "Invalid Spark read type: expected {group} to be variant type but found {found}"
        );
        return Err(FormatError::Failed(LegacyErrorTemp3071 { msg }.into()));
    }
    Ok(())
}

/// `t` as parquet-java's `Type.toString` prints it, clipped to `read` as
/// Spark's `ParquetReadSupport.clipParquetType` clips it: a group read as a
/// struct keeps the struct's fields in its order (a field the file lacks
/// is printed as Spark converts it, [`converted`]); anything else is printed
/// whole.
fn render(t: &Type, read: Option<&DataType>, case_sensitive: bool, indent: &str, out: &mut String) {
    let info = t.get_basic_info();
    out.push_str(indent);
    out.push_str(repetition(info.repetition()));
    if t.is_group() {
        out.push_str(" group ");
        out.push_str(t.name());
    } else {
        out.push(' ');
        out.push_str(physical(t.get_physical_type()));
        if t.get_physical_type() == PhysicalType::FIXED_LEN_BYTE_ARRAY
            && let Type::PrimitiveType { type_length, .. } = t
        {
            out.push_str(&format!("({type_length})"));
        }
        out.push(' ');
        out.push_str(t.name());
    }
    if let Some(a) = annotation(t) {
        out.push_str(&format!(" ({a})"));
    }
    if info.has_id() {
        out.push_str(&format!(" = {}", info.id()));
    }
    if !t.is_group() {
        return;
    }
    out.push_str(" {\n");
    let inner = format!("{indent}  ");
    match read {
        Some(DataType::Struct(fields)) => {
            for f in fields {
                match group_fields(t)
                    .iter()
                    .find(|c| same_name(c.name(), f.name(), case_sensitive))
                {
                    Some(c) => member(c, Some(f.data_type()), case_sensitive, &inner, out),
                    None => converted(f.data_type(), f.name(), "optional", &inner, out),
                }
            }
        }
        _ => {
            for c in group_fields(t) {
                member(c, None, case_sensitive, &inner, out);
            }
        }
    }
    out.push_str(indent);
    out.push('}');
}

fn member(c: &Type, read: Option<&DataType>, case_sensitive: bool, indent: &str, out: &mut String) {
    render(c, read, case_sensitive, indent, out);
    if !c.is_group() {
        out.push(';');
    }
    out.push('\n');
}

/// Spark's `SparkToParquetSchemaConverter` for a field `name` missing from
/// the file, as parquet-java prints it. A `timestamp` is `int96`, the
/// default of `spark.sql.parquet.outputTimestampType`; a type with no
/// Parquet form here (a nested variant, an interval) is left out.
fn converted(dt: &DataType, name: &str, rep: &str, indent: &str, out: &mut String) {
    let leaf = |out: &mut String, physical: &str, annotation: &str| {
        out.push_str(&format!("{indent}{rep} {physical} {name}{annotation};\n"));
    };
    let inner = format!("{indent}  ");
    let opt = |nullable: bool| if nullable { "optional" } else { "required" };
    match dt {
        DataType::Boolean => leaf(out, "boolean", ""),
        DataType::Int8 => leaf(out, "int32", " (INTEGER(8,true))"),
        DataType::Int16 => leaf(out, "int32", " (INTEGER(16,true))"),
        DataType::Int32 => leaf(out, "int32", ""),
        DataType::Int64 => leaf(out, "int64", ""),
        DataType::Float32 => leaf(out, "float", ""),
        DataType::Float64 => leaf(out, "double", ""),
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => leaf(out, "binary", ""),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            leaf(out, "binary", " (STRING)");
        }
        DataType::Date32 => leaf(out, "int32", " (DATE)"),
        DataType::Timestamp(ArrowUnit::Microsecond, Some(_)) => leaf(out, "int96", ""),
        DataType::Timestamp(ArrowUnit::Microsecond, None) => {
            leaf(out, "int64", " (TIMESTAMP(MICROS,false))");
        }
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            let physical = match p {
                0..=9 => "int32".to_owned(),
                10..=18 => "int64".to_owned(),
                _ => format!("fixed_len_byte_array({})", decimal_bytes(*p)),
            };
            leaf(out, &physical, &format!(" (DECIMAL({p},{s}))"));
        }
        DataType::List(e) | DataType::LargeList(e) => {
            out.push_str(&format!("{indent}{rep} group {name} (LIST) {{\n"));
            out.push_str(&format!("{inner}repeated group list {{\n"));
            let deep = format!("{inner}  ");
            converted(e.data_type(), "element", opt(e.is_nullable()), &deep, out);
            out.push_str(&format!("{inner}}}\n{indent}}}\n"));
        }
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return;
            };
            let [k, v] = &kv[..] else {
                return;
            };
            out.push_str(&format!("{indent}{rep} group {name} (MAP) {{\n"));
            out.push_str(&format!("{inner}repeated group key_value {{\n"));
            let deep = format!("{inner}  ");
            converted(k.data_type(), "key", "required", &deep, out);
            converted(v.data_type(), "value", opt(v.is_nullable()), &deep, out);
            out.push_str(&format!("{inner}}}\n{indent}}}\n"));
        }
        DataType::Struct(fields) if !krishiv_types::arrow::is_variant_struct(dt) => {
            out.push_str(&format!("{indent}{rep} group {name} {{\n"));
            for f in fields {
                converted(f.data_type(), f.name(), opt(f.is_nullable()), &inner, out);
            }
            out.push_str(&format!("{indent}}}\n"));
        }
        _ => {}
    }
}

/// Spark's `Decimal.minBytesForPrecision`: the fewest bytes that hold every
/// signed value of `precision` digits.
fn decimal_bytes(precision: u8) -> usize {
    let max = 10_u128.pow(u32::from(precision.min(38))) - 1;
    let bits = usize::try_from(128 - max.leading_zeros()).unwrap_or(128);
    bits / 8 + 1
}

fn repetition(r: Repetition) -> &'static str {
    match r {
        Repetition::REQUIRED => "required",
        Repetition::OPTIONAL => "optional",
        Repetition::REPEATED => "repeated",
    }
}

/// parquet-java's `PrimitiveTypeName`, as `Type.toString` prints it.
fn physical(t: PhysicalType) -> &'static str {
    match t {
        PhysicalType::BOOLEAN => "boolean",
        PhysicalType::INT32 => "int32",
        PhysicalType::INT64 => "int64",
        PhysicalType::INT96 => "int96",
        PhysicalType::FLOAT => "float",
        PhysicalType::DOUBLE => "double",
        PhysicalType::BYTE_ARRAY => "binary",
        PhysicalType::FIXED_LEN_BYTE_ARRAY => "fixed_len_byte_array",
    }
}

fn unit(u: &TimeUnit) -> &'static str {
    match u {
        TimeUnit::MILLIS => "MILLIS",
        TimeUnit::MICROS => "MICROS",
        TimeUnit::NANOS => "NANOS",
    }
}

/// parquet-java's `LogicalTypeAnnotation.toString`; for a file that has only
/// converted types, of the logical type parquet-java reads each as.
fn annotation(t: &Type) -> Option<String> {
    let info = t.get_basic_info();
    Some(match info.logical_type_ref() {
        Some(LogicalType::String) => "STRING".to_owned(),
        Some(LogicalType::Map) => "MAP".to_owned(),
        Some(LogicalType::List) => "LIST".to_owned(),
        Some(LogicalType::Enum) => "ENUM".to_owned(),
        Some(LogicalType::Decimal(d)) => format!("DECIMAL({},{})", d.precision, d.scale),
        Some(LogicalType::Date) => "DATE".to_owned(),
        Some(LogicalType::Time(t)) => format!("TIME({},{})", unit(&t.unit), t.is_adjusted_to_u_t_c),
        Some(LogicalType::Timestamp(t)) => {
            format!("TIMESTAMP({},{})", unit(&t.unit), t.is_adjusted_to_u_t_c)
        }
        Some(LogicalType::Integer(i)) => format!("INTEGER({},{})", i.bit_width, i.is_signed),
        Some(LogicalType::Json) => "JSON".to_owned(),
        Some(LogicalType::Bson) => "BSON".to_owned(),
        Some(LogicalType::Uuid) => "UUID".to_owned(),
        Some(LogicalType::Float16) => "FLOAT16".to_owned(),
        Some(LogicalType::Variant(v)) => {
            format!("VARIANT({})", v.specification_version.unwrap_or(1))
        }
        Some(LogicalType::Unknown) => "UNKNOWN".to_owned(),
        Some(other) => format!("{other:?}").to_ascii_uppercase(),
        None => match info.converted_type() {
            ConvertedType::NONE => return None,
            ConvertedType::UTF8 => "STRING".to_owned(),
            ConvertedType::INT_8 => "INTEGER(8,true)".to_owned(),
            ConvertedType::INT_16 => "INTEGER(16,true)".to_owned(),
            ConvertedType::INT_32 => "INTEGER(32,true)".to_owned(),
            ConvertedType::INT_64 => "INTEGER(64,true)".to_owned(),
            ConvertedType::UINT_8 => "INTEGER(8,false)".to_owned(),
            ConvertedType::UINT_16 => "INTEGER(16,false)".to_owned(),
            ConvertedType::UINT_32 => "INTEGER(32,false)".to_owned(),
            ConvertedType::UINT_64 => "INTEGER(64,false)".to_owned(),
            ConvertedType::TIME_MILLIS => "TIME(MILLIS,true)".to_owned(),
            ConvertedType::TIME_MICROS => "TIME(MICROS,true)".to_owned(),
            ConvertedType::TIMESTAMP_MILLIS => "TIMESTAMP(MILLIS,true)".to_owned(),
            ConvertedType::TIMESTAMP_MICROS => "TIMESTAMP(MICROS,true)".to_owned(),
            ConvertedType::DECIMAL => match t {
                Type::PrimitiveType {
                    precision, scale, ..
                } => format!("DECIMAL({precision},{scale})"),
                Type::GroupType { .. } => "DECIMAL".to_owned(),
            },
            other => other.to_string(),
        },
    })
}

#[cfg(test)]
mod tests;
