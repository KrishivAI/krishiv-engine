// SPDX-License-Identifier: Apache-2.0
//! The Arrow side of the `approx_top_k` family's items: which Arrow types the sketch counts ([`ItemKind`]), how an
//! item is read from a column and written to one ([`ArrowItem`]), Spark's item DDL, and the
//! `array<struct<item, count>>` result columns. Shared by the aggregates (krishiv-exec) and the scalar
//! `approx_top_k_estimate`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Decimal32Type, Decimal64Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type,
    Int32Type, Int64Type,
};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal32Array, Decimal64Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray, ListArray,
    StringArray, StringViewArray, StructArray, make_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Fields};
use krishiv_common::error::{InternalError, KrishivError};

use super::approx_top_k::{ItemSerDe, JavaDouble, JavaFloat, JavaItem, SparkDecimal};

type Result<T> = std::result::Result<T, KrishivError>;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// An item type the sketch counts, from the Arrow type of the items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemKind {
    /// `boolean`.
    Bool,
    /// `tinyint`.
    Byte,
    /// `smallint`.
    Short,
    /// `int` and `date`.
    Int,
    /// `bigint`, `timestamp` and `timestamp_ntz`.
    Long,
    /// `float`.
    Float,
    /// `double`.
    Double,
    /// Every string type, collated ones included.
    Str,
    /// `decimal(p, s)`, on any decimal carrier.
    Decimal(u8, u8),
}

impl ItemKind {
    /// The kind of items of Arrow type `t`, if the sketch counts them.
    #[must_use]
    pub fn of(t: &DataType) -> Option<Self> {
        Some(match t {
            DataType::Boolean => Self::Bool,
            DataType::Int8 => Self::Byte,
            DataType::Int16 => Self::Short,
            DataType::Int32 | DataType::Date32 => Self::Int,
            DataType::Int64 | DataType::Timestamp(..) => Self::Long,
            DataType::Float32 => Self::Float,
            DataType::Float64 => Self::Double,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Self::Str,
            DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
                Self::Decimal(*p, u8::try_from(*s).ok()?)
            }
            _ => return None,
        })
    }
}

/// Spark's `dataTypeToDDL` of the item type: `StructField("item", t, nullable = false).toDDL`, and for every string
/// type `item string not null`.
#[must_use]
pub fn item_ddl(t: &DataType) -> Option<String> {
    let sql = match t {
        DataType::Boolean => "BOOLEAN".to_owned(),
        DataType::Int8 => "TINYINT".to_owned(),
        DataType::Int16 => "SMALLINT".to_owned(),
        DataType::Int32 => "INT".to_owned(),
        DataType::Date32 => "DATE".to_owned(),
        DataType::Int64 => "BIGINT".to_owned(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".to_owned(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_owned(),
        DataType::Float32 => "FLOAT".to_owned(),
        DataType::Float64 => "DOUBLE".to_owned(),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            return Some("item string not null".to_owned());
        }
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) | DataType::Decimal128(p, s) => {
            format!("DECIMAL({p},{s})")
        }
        _ => return None,
    };
    Some(format!("item {sql} NOT NULL"))
}

/// `toSQLType` of the type a DDL of [`item_ddl`]'s form names (`"INT"`, `"STRING"`), for the mismatch errors.
#[must_use]
pub fn ddl_sql_type(ddl: &str) -> String {
    let t = ddl.strip_prefix("item ").unwrap_or(ddl);
    let t = t
        .strip_suffix(" NOT NULL")
        .or_else(|| t.strip_suffix(" not null"))
        .unwrap_or(t);
    format!("\"{}\"", t.to_uppercase())
}

/// An item as the family reads it from a column and writes it to one.
pub trait ArrowItem: ItemSerDe + JavaItem + Sized {
    /// The serde context of a column of `kind`.
    fn ctx(kind: ItemKind) -> Self::Context;
    /// The value of non-NULL row `i` of `a`, a column of the item type.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `a` is no column of this item type.
    fn read(a: &dyn Array, i: usize) -> Result<Self>;
    /// Extra bytes an item holds outside the sketch's map.
    fn heap(&self) -> usize {
        0
    }
    /// A column of type `t` of these items.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when `t` is no type of this item.
    fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef>;
}

fn bad_column(t: &DataType) -> KrishivError {
    internal(format!("an approx_top_k item column of type {t:?}"))
}

/// The column `a` reinterpreted as the primitive type `to` of the same layout (`date` as `int`, a timestamp as `bigint`).
fn retype(a: &dyn Array, to: &DataType) -> Result<ArrayRef> {
    let data = a
        .to_data()
        .into_builder()
        .data_type(to.clone())
        .build()
        .map_err(|e| internal(format!("an approx_top_k item column: {e}")))?;
    Ok(make_array(data))
}

/// `a` as a column of type `t`.
fn retyped(a: ArrayRef, t: &DataType) -> Result<ArrayRef> {
    if a.data_type() == t {
        Ok(a)
    } else {
        retype(&a, t)
    }
}

macro_rules! primitive_item {
    ($t:ty, $arrow:ty, $array:ty, $wrap:expr, $unwrap:expr) => {
        impl ArrowItem for $t {
            fn ctx(_: ItemKind) -> Self::Context {}
            fn read(a: &dyn Array, i: usize) -> Result<Self> {
                let v = if let Some(p) = a.as_primitive_opt::<$arrow>() {
                    p.value(i)
                } else {
                    let r = retype(
                        a,
                        &<$arrow as arrow_array::types::ArrowPrimitiveType>::DATA_TYPE,
                    )?;
                    r.as_primitive::<$arrow>().value(i)
                };
                Ok(($wrap)(v))
            }
            fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef> {
                let a: $array = items.into_iter().map(|v| v.map($unwrap)).collect();
                retyped(Arc::new(a), t)
            }
        }
    };
}

primitive_item!(i8, Int8Type, Int8Array, |v: i8| v, |v: i8| v);
primitive_item!(i16, Int16Type, Int16Array, |v: i16| v, |v: i16| v);
primitive_item!(i32, Int32Type, Int32Array, |v: i32| v, |v: i32| v);
primitive_item!(i64, Int64Type, Int64Array, |v: i64| v, |v: i64| v);
primitive_item!(
    JavaFloat,
    Float32Type,
    Float32Array,
    JavaFloat,
    |v: JavaFloat| v.0
);
primitive_item!(
    JavaDouble,
    Float64Type,
    Float64Array,
    JavaDouble,
    |v: JavaDouble| v.0
);

impl ArrowItem for bool {
    fn ctx(_: ItemKind) -> Self::Context {}
    fn read(a: &dyn Array, i: usize) -> Result<Self> {
        Ok(a.as_boolean_opt()
            .ok_or_else(|| bad_column(a.data_type()))?
            .value(i))
    }
    fn column(items: Vec<Option<Self>>, _: &DataType) -> Result<ArrayRef> {
        Ok(Arc::new(BooleanArray::from(items)))
    }
}

impl ArrowItem for String {
    fn ctx(_: ItemKind) -> Self::Context {}
    fn read(a: &dyn Array, i: usize) -> Result<Self> {
        let s = match a.data_type() {
            DataType::Utf8 => a.as_string::<i32>().value(i),
            DataType::LargeUtf8 => a.as_string::<i64>().value(i),
            DataType::Utf8View => a.as_string_view().value(i),
            t => return Err(bad_column(t)),
        };
        Ok(s.to_owned())
    }
    fn heap(&self) -> usize {
        self.len()
    }
    fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef> {
        Ok(match t {
            DataType::Utf8View => Arc::new(StringViewArray::from_iter(items)),
            DataType::LargeUtf8 => Arc::new(LargeStringArray::from_iter(items)),
            _ => Arc::new(StringArray::from_iter(items)),
        })
    }
}

impl ArrowItem for SparkDecimal {
    fn ctx(kind: ItemKind) -> Self::Context {
        match kind {
            ItemKind::Decimal(p, s) => (p, s),
            _ => (38, 0),
        }
    }
    fn read(a: &dyn Array, i: usize) -> Result<Self> {
        let (unscaled, p, s) = match a.data_type() {
            DataType::Decimal128(p, s) => (a.as_primitive::<Decimal128Type>().value(i), *p, *s),
            DataType::Decimal64(p, s) => (
                i128::from(a.as_primitive::<Decimal64Type>().value(i)),
                *p,
                *s,
            ),
            DataType::Decimal32(p, s) => (
                i128::from(a.as_primitive::<Decimal32Type>().value(i)),
                *p,
                *s,
            ),
            t => return Err(bad_column(t)),
        };
        Ok(Self {
            unscaled,
            precision: p,
            scale: u8::try_from(s).map_err(|_| bad_column(a.data_type()))?,
        })
    }
    fn column(items: Vec<Option<Self>>, t: &DataType) -> Result<ArrayRef> {
        let narrow = |e| internal(format!("an approx_top_k decimal column: {e}"));
        let unscaled = items.into_iter().map(|v| v.map(|d| d.unscaled));
        Ok(match t {
            DataType::Decimal128(p, s) => Arc::new(
                unscaled
                    .collect::<Decimal128Array>()
                    .with_precision_and_scale(*p, *s)
                    .map_err(narrow)?,
            ),
            DataType::Decimal64(p, s) => Arc::new(
                unscaled
                    .map(|v| v.map(i64::try_from).transpose())
                    .collect::<std::result::Result<Decimal64Array, _>>()
                    .map_err(|_| bad_column(t))?
                    .with_precision_and_scale(*p, *s)
                    .map_err(narrow)?,
            ),
            DataType::Decimal32(p, s) => Arc::new(
                unscaled
                    .map(|v| v.map(i32::try_from).transpose())
                    .collect::<std::result::Result<Decimal32Array, _>>()
                    .map_err(|_| bad_column(t))?
                    .with_precision_and_scale(*p, *s)
                    .map_err(narrow)?,
            ),
            _ => return Err(bad_column(t)),
        })
    }
}

/// One result row's `(item, count)` pairs, `None` the NULL item.
pub type TopKRow<T> = Vec<(Option<T>, i64)>;

/// An `array<struct<item, count>>` column of type `t`, a row per entry of `rows`: `None` is a NULL row, else the
/// row's `(item, count)` pairs in order.
///
/// # Errors
/// `INTERNAL_ERROR` when `t` is no list of `struct<item, count>` of this item type, or the column would pass
/// `i32::MAX` entries.
pub fn result_column<T: ArrowItem>(
    rows: Vec<Option<TopKRow<T>>>,
    t: &DataType,
) -> Result<ArrayRef> {
    let bad = || {
        internal(
            "an approx_top_k result of a type other than array<struct<item, count>>".to_owned(),
        )
    };
    let DataType::List(field) = t else {
        return Err(bad());
    };
    let DataType::Struct(fields) = field.data_type() else {
        return Err(bad());
    };
    let [item_field, _] = fields.iter().collect::<Vec<_>>()[..] else {
        return Err(bad());
    };
    let mut offsets = Vec::with_capacity(rows.len() + 1);
    offsets.push(0_i32);
    let mut present = Vec::with_capacity(rows.len());
    let mut items = Vec::new();
    let mut counts = Vec::new();
    for row in rows {
        present.push(row.is_some());
        for (item, count) in row.into_iter().flatten() {
            items.push(item);
            counts.push(count);
        }
        offsets.push(
            i32::try_from(items.len())
                .map_err(|_| internal("an approx_top_k result of too many items".to_owned()))?,
        );
    }
    let items = T::column(items, item_field.data_type())?;
    let counts = Arc::new(Int64Array::from(counts)) as ArrayRef;
    let structs = StructArray::try_new(Fields::clone(fields), vec![items, counts], None)
        .map_err(|e| internal(format!("an approx_top_k struct: {e}")))?;
    let nulls = present
        .iter()
        .any(|p| !p)
        .then(|| NullBuffer::from(present));
    ListArray::try_new(
        Arc::clone(field),
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(structs),
        nulls,
    )
    .map(|a| Arc::new(a) as ArrayRef)
    .map_err(|e| internal(format!("an approx_top_k result: {e}")))
}

/// Runs `$body` with `$t` bound to the item type of `$kind` (an [`ItemKind`]).
#[macro_export]
macro_rules! with_top_k_item {
    ($kind:expr, $t:ident => $body:expr) => {{
        use $crate::sketch::approx_top_k::{JavaDouble, JavaFloat, SparkDecimal};
        use $crate::sketch::top_k_arrow::ItemKind;
        match $kind {
            ItemKind::Bool => {
                type $t = bool;
                $body
            }
            ItemKind::Byte => {
                type $t = i8;
                $body
            }
            ItemKind::Short => {
                type $t = i16;
                $body
            }
            ItemKind::Int => {
                type $t = i32;
                $body
            }
            ItemKind::Long => {
                type $t = i64;
                $body
            }
            ItemKind::Float => {
                type $t = JavaFloat;
                $body
            }
            ItemKind::Double => {
                type $t = JavaDouble;
                $body
            }
            ItemKind::Str => {
                type $t = String;
                $body
            }
            ItemKind::Decimal(..) => {
                type $t = SparkDecimal;
                $body
            }
        }
    }};
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Field;

    type R = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn decimal64_items_round_trip() -> R {
        let a: ArrayRef = Arc::new(
            Decimal64Array::from(vec![Some(1234_i64), None]).with_precision_and_scale(10, 2)?,
        );
        assert_eq!(ItemKind::of(a.data_type()), Some(ItemKind::Decimal(10, 2)));
        let d = SparkDecimal::read(a.as_ref(), 0)?;
        assert_eq!(d.unscaled, 1234);
        let col = SparkDecimal::column(vec![Some(d), None], a.data_type())?;
        assert_eq!(col.data_type(), a.data_type());
        assert_eq!(col.null_count(), 1);
        assert_eq!(
            item_ddl(a.data_type()).as_deref(),
            Some("item DECIMAL(10,2) NOT NULL")
        );
        Ok(())
    }

    #[test]
    fn result_column_keeps_null_rows() -> R {
        let t = DataType::List(Arc::new(Field::new(
            "element",
            DataType::Struct(Fields::from(vec![
                Field::new("item", DataType::Int32, true),
                Field::new("count", DataType::Int64, false),
            ])),
            false,
        )));
        let c = result_column::<i32>(vec![Some(vec![(Some(4), 2), (None, 1)]), None], &t)?;
        assert_eq!(c.len(), 2);
        assert!(c.is_null(1));
        assert_eq!(c.as_list::<i32>().value_length(0), 2);
        assert_eq!(ddl_sql_type("item string not null"), "\"STRING\"");
        Ok(())
    }
}
