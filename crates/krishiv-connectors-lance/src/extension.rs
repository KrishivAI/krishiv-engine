// SPDX-License-Identifier: Apache-2.0
//! Arrow extension types of Lance columns: JSON as `STRING`, WKB as `GEOMETRY` or `GEOGRAPHY`.
//!
//! `lance.json` is JSONB and reads as its text, `arrow.json` is text already, and `geoarrow.wkb`
//! has its coordinate system and edges in the column's metadata. [`decode`] turns such values, at
//! any depth, into the engine's; [`encode`] is the way back, and checks what it stores.

use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, FixedSizeListArray, GenericListArray, Int32Array, MapArray,
    OffsetSizeTrait, StructArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{ArrowError, DataType as ArrowType, Field, FieldRef};
use krishiv_common::error::{KrishivError, KrishivInvalidArrowData};
use krishiv_types::DataType as SparkType;
use krishiv_types::Srid;
use krishiv_types::geo::{ByteOrder, SpatialKind, rewrite, srid_of_crs};
use serde_json::Value;

use crate::error::internal;
use crate::jsonb;
use crate::stored::{ends, items};

pub(crate) const EXTENSION_NAME: &str = "ARROW:extension:name";
pub(crate) const EXTENSION_METADATA: &str = "ARROW:extension:metadata";

/// How a column's stored values relate to the ones the engine sees.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// JSON in Lance's binary form.
    Jsonb,
    /// JSON as text.
    JsonText,
    /// Well-known binary, in the coordinate system `srid`.
    Wkb { geography: bool, srid: i32 },
}

impl Kind {
    /// The extension type of `field` itself, if it is one that is not read as its plain storage.
    ///
    /// # Errors
    /// What to call the type, when it has no mapping.
    pub(crate) fn of(field: &Field) -> Result<Option<Self>, String> {
        let Some(name) = field.metadata().get(EXTENSION_NAME) else {
            return Ok(None);
        };
        let binary = matches!(
            field.data_type(),
            ArrowType::Binary | ArrowType::LargeBinary | ArrowType::BinaryView
        );
        let text = matches!(
            field.data_type(),
            ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View
        );
        match name.as_str() {
            "lance.json" if binary => Ok(Some(Self::Jsonb)),
            "arrow.json" if text => Ok(Some(Self::JsonText)),
            "geoarrow.wkb" if binary => {
                let metadata = field.metadata().get(EXTENSION_METADATA);
                wkb(metadata.map_or("", String::as_str))
                    .map(Some)
                    .ok_or_else(|| format!("{name} in a coordinate system Spark does not have"))
            }
            "lance.json" | "arrow.json" | "geoarrow.wkb" => {
                Err(format!("{name} stored as {}", field.data_type()))
            }
            "lance.bfloat16" => Err(name.clone()),
            _ => Ok(None),
        }
    }

    /// The type the engine sees.
    pub(crate) fn spark(self) -> SparkType {
        match self {
            Self::Jsonb | Self::JsonText => SparkType::String,
            Self::Wkb { geography, srid } => {
                let srid = Srid::Fixed(srid);
                if geography {
                    SparkType::Geography { srid }
                } else {
                    SparkType::Geometry { srid }
                }
            }
        }
    }
}

/// The kind of a `geoarrow.wkb` column with this extension metadata.
fn wkb(metadata: &str) -> Option<Kind> {
    let metadata: Value = match metadata {
        "" => Value::Null,
        json => serde_json::from_str(json).ok()?,
    };
    let geography = match metadata.get("edges") {
        None | Some(Value::Null) => false,
        Some(Value::String(edges)) if edges == "planar" => false,
        Some(Value::String(edges)) if edges == "spherical" => true,
        // Spark's geography knows no other line between two points.
        Some(_) => return None,
    };
    let crs = match metadata.get("crs") {
        None | Some(Value::Null) => None,
        Some(Value::String(crs)) => Some(crs.clone()),
        Some(projjson) => {
            let id = projjson.get("id")?;
            let code = match id.get("code")? {
                Value::String(code) => code.clone(),
                code => code.as_i64()?.to_string(),
            };
            Some(format!("{}:{code}", id.get("authority")?.as_str()?))
        }
    };
    let srid = match crs {
        // Without a system the coordinates are only numbers, which is Spark's SRID 0.
        None if !geography => 0,
        crs => srid_of_crs(crs.as_deref(), geography).ok()?,
    };
    Some(Kind::Wkb { geography, srid })
}

/// Whether `field` is of an extension type of [`Kind`] or has one inside.
pub(crate) fn holds(field: &Field) -> bool {
    if !matches!(Kind::of(field), Ok(None)) {
        return true;
    }
    match field.data_type() {
        ArrowType::Struct(fields) => fields.iter().any(|f| holds(f)),
        ArrowType::List(f)
        | ArrowType::LargeList(f)
        | ArrowType::FixedSizeList(f, _)
        | ArrowType::Map(f, _) => holds(f),
        _ => false,
    }
}

/// `column`, as the table's `field` stores it, with its extension values as the engine's.
pub(crate) fn decode(column: &ArrayRef, field: &Field) -> Result<ArrayRef, KrishivError> {
    walk(column, field, None, &|array, kind, live| {
        let broken = |what: &str| {
            let name = field.name();
            internal(&format!("reading the Lance column {name}: {what}"))
        };
        match kind {
            Kind::JsonText => Ok(Arc::clone(array)),
            Kind::Jsonb => {
                let stored = arrow_cast::cast(array, &ArrowType::BinaryView)
                    .map_err(|e| broken(&e.to_string()))?;
                let stored = stored.as_binary_view();
                let mut text = StringViewBuilder::with_capacity(stored.len());
                for row in 0..stored.len() {
                    if stored.is_null(row) {
                        text.append_null();
                    } else if live(row) {
                        let json = jsonb::decode(stored.value(row))
                            .map_err(|e| broken(&format!("a value is not JSONB: {e}")))?;
                        text.try_append_value(json)
                            .map_err(|e| broken(&e.to_string()))?;
                    } else {
                        text.append_value("");
                    }
                }
                Ok(Arc::new(text.finish()))
            }
            Kind::Wkb { geography, srid } => {
                let stored = arrow_cast::cast(array, &ArrowType::BinaryView)
                    .map_err(|e| broken(&e.to_string()))?;
                let stored = stored.as_binary_view();
                let kind = if geography {
                    SpatialKind::Geography
                } else {
                    SpatialKind::Geometry
                };
                let mut values = BinaryViewBuilder::with_capacity(stored.len());
                for row in 0..stored.len() {
                    if live(row) {
                        let value = rewrite(stored.value(row), kind, ByteOrder::Ndr)?;
                        values
                            .try_append_value(value)
                            .map_err(|e| broken(&e.to_string()))?;
                    } else {
                        // The struct is null here; its fields never are.
                        values.append_value([]);
                    }
                }
                let ArrowType::Struct(fields) = kind_storage(geography, srid) else {
                    return Err(internal("a spatial type is not an Arrow struct"));
                };
                let srids = Int32Array::from(vec![srid; stored.len()]);
                let columns: Vec<ArrayRef> = vec![Arc::new(srids), Arc::new(values.finish())];
                StructArray::try_new(fields, columns, stored.nulls().cloned())
                    .map(|a| Arc::new(a) as ArrayRef)
                    .map_err(|e| broken(&e.to_string()))
            }
        }
    })
}

fn kind_storage(geography: bool, srid: i32) -> ArrowType {
    Kind::Wkb { geography, srid }.spark().to_arrow()
}

/// `column` of the engine with the values that the table's `field` stores as an extension type in
/// that type's form.
///
/// # Errors
/// `KRISHIV_INVALID_ARROW_DATA` for text that is not JSON, or a geometry of another SRID.
pub(crate) fn encode(column: &ArrayRef, field: &Field) -> Result<ArrayRef, KrishivError> {
    walk(column, field, None, &|array, kind, live| {
        // The value itself stays out of the message: it is the user's data.
        let invalid = |what: &str| -> KrishivError {
            let name = field.name();
            KrishivInvalidArrowData {
                reason: format!("the column `{name}` {what}"),
            }
            .into()
        };
        let failed = |e: ArrowError| internal(&format!("writing an extension column: {e}"));
        match kind {
            Kind::Jsonb | Kind::JsonText => {
                if !matches!(
                    array.data_type(),
                    ArrowType::Utf8 | ArrowType::LargeUtf8 | ArrowType::Utf8View | ArrowType::Null
                ) {
                    return Err(internal("the rows of a JSON column are not text"));
                }
                let bad = |e: &str| invalid(&format!("holds JSON, and a row's text {e}"));
                let text = arrow_cast::cast(array, &ArrowType::Utf8View).map_err(failed)?;
                let rows = text.as_string_view();
                if kind == Kind::JsonText {
                    for row in (0..rows.len()).filter(|row| live(*row)) {
                        jsonb::validate(rows.value(row)).map_err(bad)?;
                    }
                    return Ok(text);
                }
                let mut stored = BinaryViewBuilder::with_capacity(rows.len());
                for row in 0..rows.len() {
                    if rows.is_null(row) {
                        stored.append_null();
                    } else if live(row) {
                        let value = jsonb::encode(rows.value(row)).map_err(bad)?;
                        stored.try_append_value(value).map_err(failed)?;
                    } else {
                        stored.append_value([]);
                    }
                }
                Ok(Arc::new(stored.finish()))
            }
            Kind::Wkb { srid, .. } => {
                let parts = array.as_struct_opt().and_then(|s| {
                    let [srids, values] = s.columns() else {
                        return None;
                    };
                    let srids = srids.as_primitive_opt::<Int32Type>()?;
                    Some((s, srids, values.as_binary_view_opt()?))
                });
                let Some((spatial, srids, values)) = parts else {
                    return Err(internal("the rows of a WKB column are not spatial"));
                };
                if (0..spatial.len()).any(|row| live(row) && srids.value(row) != srid) {
                    return Err(invalid(&format!(
                        "holds values of SRID {srid}, and a row has another"
                    )));
                }
                let nulls = NullBuffer::union(spatial.nulls(), values.nulls());
                let (views, buffers, _) = values.clone().into_parts();
                BinaryViewArray::try_new(views, buffers, nulls)
                    .map(|a| Arc::new(a) as ArrayRef)
                    .map_err(failed)
            }
        }
    })
}

/// Checks that the rows of `column` marked in `rewritten` can be stored again as `field` unchanged.
///
/// Another program may have stored a JSON number as a decimal, and [`encode`] makes it a float.
///
/// # Errors
/// `KRISHIV_INVALID_ARROW_DATA` for a JSON number that would lose digits.
pub(crate) fn check_rewritten(
    column: &ArrayRef,
    field: &Field,
    rewritten: &[bool],
) -> Result<(), KrishivError> {
    walk(column, field, Some(rewritten), &|array, kind, live| {
        if kind == Kind::Jsonb {
            let text = arrow_cast::cast(array, &ArrowType::Utf8View)
                .map_err(|e| internal(&format!("checking a JSON column: {e}")))?;
            let rows = text.as_string_view();
            if (0..rows.len()).any(|row| live(row) && !jsonb::keeps_numbers(rows.value(row))) {
                return Err(KrishivInvalidArrowData {
                    reason: format!(
                        "the JSON column `{}` has a number with more digits than a 64-bit float \
                         keeps in a row to be changed, and writing the row again would lose them",
                        field.name()
                    ),
                }
                .into());
            }
        }
        Ok(Arc::clone(array))
    })
    .map(|_| ())
}

/// Turns the values of one extension column: the array, its kind, and which rows hold a value
/// that counts (not null, and not below a null).
type Leaf<'a> =
    &'a dyn Fn(&ArrayRef, Kind, &dyn Fn(usize) -> bool) -> Result<ArrayRef, KrishivError>;

/// `array` with every extension column of `field` replaced by what `leaf` makes of it, among the
/// rows that `reach` marks (`None`: all).
///
/// `array` may use another list type than `field`, and keeps it.
fn walk(
    array: &ArrayRef,
    field: &Field,
    reach: Option<&[bool]>,
    leaf: Leaf<'_>,
) -> Result<ArrayRef, KrishivError> {
    if !holds(field) {
        return Ok(Arc::clone(array));
    }
    let nulls = array.logical_nulls();
    let live = |row: usize| {
        reach.is_none_or(|r| r.get(row).copied().unwrap_or(false))
            && nulls.as_ref().is_none_or(|n| n.is_valid(row))
    };
    if let Some(kind) =
        Kind::of(field).map_err(|what| internal(&format!("a column of type {what}")))?
    {
        return leaf(array, kind, &live);
    }
    let unlike = || internal("a batch does not have the shape of its Lance column");
    let built = match field.data_type() {
        ArrowType::Struct(fields) => {
            let rows = array.as_struct_opt().ok_or_else(unlike)?;
            let reach: Vec<bool> = (0..rows.len()).map(live).collect();
            rebuilt(rows, fields, &reach, leaf)?.map(|a| Arc::new(a) as ArrayRef)
        }
        ArrowType::List(f) | ArrowType::LargeList(f) | ArrowType::FixedSizeList(f, _) => {
            if let Some(list) = array.as_list_opt::<i32>() {
                list_of(list, f, live, leaf)?
            } else if let Some(list) = array.as_list_opt::<i64>() {
                list_of(list, f, live, leaf)?
            } else {
                let list = array.as_fixed_size_list_opt().ok_or_else(unlike)?;
                let size = usize::try_from(list.value_length()).unwrap_or(0);
                if size == 0 {
                    // No values to turn, and Arrow cannot tell the row count of such a list.
                    return Ok(Arc::clone(array));
                }
                let reach = items(list.len(), list.values().len(), live, |row| {
                    (row * size, (row + 1) * size)
                });
                let values = walk(list.values(), f, Some(&reach), leaf)?;
                let ArrowType::FixedSizeList(own, length) = list.data_type() else {
                    return Err(unlike());
                };
                FixedSizeListArray::try_new(
                    retyped(own, &values),
                    *length,
                    values,
                    list.nulls().cloned(),
                )
                .map(|a| Arc::new(a) as ArrayRef)
            }
        }
        ArrowType::Map(entries, _) => {
            let map = array.as_map_opt().ok_or_else(unlike)?;
            let (ArrowType::Struct(fields), ArrowType::Map(own, sorted)) =
                (entries.data_type(), map.data_type())
            else {
                return Err(unlike());
            };
            let reach = items(map.len(), map.entries().len(), live, |row| {
                ends(map.value_offsets(), row)
            });
            rebuilt(map.entries(), fields, &reach, leaf)?.and_then(|entries| {
                let own = Arc::new(
                    own.as_ref()
                        .clone()
                        .with_data_type(entries.data_type().clone()),
                );
                let (offsets, nulls) = (map.offsets().clone(), map.nulls().cloned());
                MapArray::try_new(own, offsets, entries, nulls, *sorted)
                    .map(|a| Arc::new(a) as ArrayRef)
            })
        }
        _ => return Err(unlike()),
    };
    built.map_err(|e| internal(&format!("rebuilding a Lance column: {e}")))
}

fn list_of<O: OffsetSizeTrait + TryInto<usize>>(
    list: &GenericListArray<O>,
    item: &Field,
    live: impl Fn(usize) -> bool,
    leaf: Leaf<'_>,
) -> Result<Result<ArrayRef, ArrowError>, KrishivError> {
    let reach = items(list.len(), list.values().len(), live, |row| {
        ends(list.value_offsets(), row)
    });
    let values = walk(list.values(), item, Some(&reach), leaf)?;
    let (ArrowType::List(own) | ArrowType::LargeList(own)) = list.data_type() else {
        return Err(internal("a list array is not of a list type"));
    };
    let (offsets, nulls) = (list.offsets().clone(), list.nulls().cloned());
    Ok(
        GenericListArray::<O>::try_new(retyped(own, &values), offsets, values, nulls)
            .map(|a| Arc::new(a) as ArrayRef),
    )
}

/// `rows` with its columns walked, by position. `reach` marks the rows that hold a value.
fn rebuilt(
    rows: &StructArray,
    fields: &[FieldRef],
    reach: &[bool],
    leaf: Leaf<'_>,
) -> Result<Result<StructArray, ArrowError>, KrishivError> {
    if rows.num_columns() != fields.len() {
        return Err(internal("a batch does not have the fields of its column"));
    }
    let columns = rows
        .columns()
        .iter()
        .zip(fields)
        .map(|(column, f)| walk(column, f, Some(reach), leaf))
        .collect::<Result<Vec<_>, _>>()?;
    let own = rows
        .fields()
        .iter()
        .zip(&columns)
        .map(|(own, column)| retyped(own, column))
        .collect();
    Ok(StructArray::try_new(own, columns, rows.nulls().cloned()))
}

fn retyped(field: &FieldRef, values: &ArrayRef) -> FieldRef {
    if field.data_type() == values.data_type() {
        return Arc::clone(field);
    }
    let own = field.as_ref().clone();
    Arc::new(own.with_data_type(values.data_type().clone()))
}

#[cfg(test)]
mod tests;
