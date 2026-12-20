// SPDX-License-Identifier: Apache-2.0
//! Splitting variant values into shredded columns: Spark's
//! `VariantShreddingWriter.castShredded`, with numeric scale changes allowed
//! as Spark's Parquet writer has them.
//!
//! A value that fits its node's type goes to `typed_value` and any other to
//! `value`, whole. An object's fields that are not in the schema stay
//! together in `value`, encoded against the row's original metadata. A
//! schema field the object does not have is null in both columns.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StructArray,
    TimestampMicrosecondArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, FieldRef, Fields};
use krishiv_common::error::KrishivError;
use krishiv_types::arrow::{VARIANT_METADATA_FIELD, VARIANT_VALUE_FIELD};
use krishiv_types::variant::{VariantKind, VariantRef, digits};

use super::{ShreddedType, VariantColumn, internal};

/// The name of a shredded node's typed column.
pub const TYPED_VALUE_FIELD: &str = "typed_value";

/// `column` split as `schema` says: the struct `{metadata, value,
/// typed_value?}` of Parquet's `VariantShredding.md`, NULL where `column` is.
/// `value` is required when `schema` is [`ShreddedType::Variant`].
///
/// # Errors
/// `MALFORMED_VARIANT` for a value that cannot be read.
pub fn shred(column: &VariantColumn, schema: &ShreddedType) -> Result<ArrayRef, KrishivError> {
    let mut root = Node::new(schema, false);
    let mut metadata = BinaryViewBuilder::with_capacity(column.len());
    let mut valid = Vec::with_capacity(column.len());
    for i in 0..column.len() {
        let value = column.get(i)?;
        match &value {
            Some(v) => metadata.append_value(v.metadata()),
            None => metadata.append_value([]),
        }
        valid.push(value.is_some());
        root.append(value.as_ref())?;
    }
    let (mut fields, mut children) = root.finish()?;
    fields.insert(
        0,
        Arc::new(Field::new(
            VARIANT_METADATA_FIELD,
            DataType::BinaryView,
            false,
        )),
    );
    children.insert(0, Arc::new(metadata.finish()));
    structure(fields, children, Some(NullBuffer::from(valid)))
}

fn structure(
    fields: Vec<FieldRef>,
    children: Vec<ArrayRef>,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef, KrishivError> {
    let array = StructArray::try_new(Fields::from(fields), children, nulls)
        .map_err(|e| internal(&format!("a shredded struct: {e}")))?;
    Ok(Arc::new(array))
}

/// One node of the schema, collecting its `value` and `typed_value`.
struct Node {
    value: BinaryViewBuilder,
    /// Whether `value` is a required column: a node with no `typed_value`
    /// that is not an object field.
    required: bool,
    typed: Typed,
}

enum Typed {
    None,
    Boolean(Vec<Option<bool>>),
    Byte(Vec<Option<i8>>),
    Short(Vec<Option<i16>>),
    Int(Vec<Option<i32>>),
    Long(Vec<Option<i64>>),
    Float(Vec<Option<f32>>),
    Double(Vec<Option<f64>>),
    Decimal {
        precision: u8,
        scale: u8,
        values: Vec<Option<i128>>,
    },
    String(StringViewBuilder),
    Binary(BinaryViewBuilder),
    Date(Vec<Option<i32>>),
    Timestamp(Vec<Option<i64>>),
    TimestampNtz(Vec<Option<i64>>),
    Object {
        fields: Vec<(String, Node)>,
        /// The position of each field of `fields` by name (Spark's
        /// `objectSchemaMap`), so a row's key is found without a scan.
        index: HashMap<String, usize>,
        valid: Vec<bool>,
    },
    Array {
        element: Box<Node>,
        lengths: Vec<usize>,
        valid: Vec<bool>,
    },
}

impl Node {
    fn new(schema: &ShreddedType, object_field: bool) -> Self {
        let typed = match schema {
            ShreddedType::Variant => Typed::None,
            ShreddedType::Boolean => Typed::Boolean(Vec::new()),
            ShreddedType::Byte => Typed::Byte(Vec::new()),
            ShreddedType::Short => Typed::Short(Vec::new()),
            ShreddedType::Int => Typed::Int(Vec::new()),
            ShreddedType::Long => Typed::Long(Vec::new()),
            ShreddedType::Float => Typed::Float(Vec::new()),
            ShreddedType::Double => Typed::Double(Vec::new()),
            ShreddedType::Decimal { precision, scale } => Typed::Decimal {
                precision: *precision,
                scale: *scale,
                values: Vec::new(),
            },
            ShreddedType::String => Typed::String(StringViewBuilder::new()),
            ShreddedType::Binary => Typed::Binary(BinaryViewBuilder::new()),
            ShreddedType::Date => Typed::Date(Vec::new()),
            ShreddedType::Timestamp => Typed::Timestamp(Vec::new()),
            ShreddedType::TimestampNtz => Typed::TimestampNtz(Vec::new()),
            ShreddedType::Object(fields) => {
                let mut index = HashMap::with_capacity(fields.len());
                for (at, (name, _)) in fields.iter().enumerate() {
                    // The first of two equal names, as a scan would find it.
                    index.entry(name.clone()).or_insert(at);
                }
                Typed::Object {
                    fields: fields
                        .iter()
                        .map(|(name, t)| (name.clone(), Self::new(t, true)))
                        .collect(),
                    index,
                    valid: Vec::new(),
                }
            }
            ShreddedType::Array(element) => Typed::Array {
                element: Box::new(Self::new(element, false)),
                lengths: Vec::new(),
                valid: Vec::new(),
            },
        };
        Self {
            value: BinaryViewBuilder::new(),
            required: matches!(typed, Typed::None) && !object_field,
            typed,
        }
    }

    /// Appends one row: `None` is a row without a value here (a missing
    /// field, or a NULL parent).
    fn append(&mut self, v: Option<&VariantRef<'_>>) -> Result<(), KrishivError> {
        let stored = self.typed.append(v)?;
        match stored {
            Stored::Value(bytes) => self.value.append_value(bytes),
            Stored::Nothing if self.required => self.value.append_value([]),
            Stored::Typed | Stored::Nothing => self.value.append_null(),
        }
        Ok(())
    }

    fn finish(mut self) -> Result<(Vec<FieldRef>, Vec<ArrayRef>), KrishivError> {
        let mut fields: Vec<FieldRef> = vec![Arc::new(Field::new(
            VARIANT_VALUE_FIELD,
            DataType::BinaryView,
            !self.required,
        ))];
        let mut children: Vec<ArrayRef> = vec![Arc::new(self.value.finish())];
        if let Some(typed) = self.typed.finish()? {
            fields.push(Arc::new(Field::new(
                TYPED_VALUE_FIELD,
                typed.data_type().clone(),
                true,
            )));
            children.push(typed);
        }
        Ok((fields, children))
    }
}

/// Where one row of a node went.
enum Stored {
    /// All of it is in `typed_value`.
    Typed,
    /// These bytes go to `value` (the whole value, or an object's fields
    /// that are not shredded).
    Value(Vec<u8>),
    /// There was no value.
    Nothing,
}

impl Typed {
    fn append(&mut self, v: Option<&VariantRef<'_>>) -> Result<Stored, KrishivError> {
        let kind = v.map(VariantRef::kind);
        let mut stored = false;
        macro_rules! scalar {
            ($values:expr, $typed:expr) => {{
                let typed = match v {
                    Some(v) => $typed(v)?,
                    None => None,
                };
                stored = typed.is_some();
                $values.push(typed);
            }};
        }
        let exact = |wanted: VariantKind| kind == Some(wanted);
        match self {
            Self::None => {}
            Self::Boolean(values) => scalar!(values, |v: &VariantRef<'_>| {
                exact(VariantKind::Bool).then(|| v.as_bool()).transpose()
            }),
            Self::Byte(values) => scalar!(values, |v| integer(v)
                .map(|n| n.and_then(|n| i8::try_from(n).ok()))),
            Self::Short(values) => scalar!(values, |v| integer(v)
                .map(|n| n.and_then(|n| i16::try_from(n).ok()))),
            Self::Int(values) => scalar!(values, |v| integer(v)
                .map(|n| n.and_then(|n| i32::try_from(n).ok()))),
            Self::Long(values) => scalar!(values, integer),
            Self::Float(values) => scalar!(values, |v: &VariantRef<'_>| {
                exact(VariantKind::Float).then(|| v.as_f32()).transpose()
            }),
            Self::Double(values) => scalar!(values, |v: &VariantRef<'_>| {
                exact(VariantKind::Double).then(|| v.as_f64()).transpose()
            }),
            Self::Decimal {
                precision,
                scale,
                values,
            } => scalar!(values, |v| decimal(v, *precision, *scale)),
            Self::Date(values) => scalar!(values, |v: &VariantRef<'_>| {
                exact(VariantKind::Date).then(|| v.as_date()).transpose()
            }),
            Self::Timestamp(values) => scalar!(values, |v: &VariantRef<'_>| {
                exact(VariantKind::Timestamp)
                    .then(|| v.as_timestamp_micros())
                    .transpose()
            }),
            Self::TimestampNtz(values) => scalar!(values, |v: &VariantRef<'_>| {
                exact(VariantKind::TimestampNtz)
                    .then(|| v.as_timestamp_micros())
                    .transpose()
            }),
            Self::String(values) => match v {
                Some(v) if exact(VariantKind::String) => {
                    values.append_value(v.as_str()?);
                    stored = true;
                }
                _ => values.append_null(),
            },
            Self::Binary(values) => match v {
                Some(v) if exact(VariantKind::Binary) => {
                    values.append_value(v.as_bytes()?);
                    stored = true;
                }
                _ => values.append_null(),
            },
            Self::Object {
                fields,
                index,
                valid,
            } => return append_object(fields, index, valid, v),
            Self::Array {
                element,
                lengths,
                valid,
            } => {
                let array = v.filter(|_| exact(VariantKind::Array));
                let len = match array {
                    Some(a) => a.len()?,
                    None => 0,
                };
                if let Some(a) = array {
                    for i in 0..len {
                        element.append(Some(&a.get_index(i)?))?;
                    }
                }
                lengths.push(len);
                valid.push(array.is_some());
                stored = array.is_some();
            }
        }
        Ok(match v {
            _ if stored => Stored::Typed,
            Some(v) => Stored::Value(v.value_bytes().to_vec()),
            None => Stored::Nothing,
        })
    }

    fn finish(self) -> Result<Option<ArrayRef>, KrishivError> {
        let array: ArrayRef = match self {
            Self::None => return Ok(None),
            Self::Boolean(v) => Arc::new(BooleanArray::from(v)),
            Self::Byte(v) => Arc::new(Int8Array::from(v)),
            Self::Short(v) => Arc::new(Int16Array::from(v)),
            Self::Int(v) => Arc::new(Int32Array::from(v)),
            Self::Long(v) => Arc::new(Int64Array::from(v)),
            Self::Float(v) => Arc::new(Float32Array::from(v)),
            Self::Double(v) => Arc::new(Float64Array::from(v)),
            Self::Decimal {
                precision,
                scale,
                values,
            } => Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(precision, i8::try_from(scale).unwrap_or(i8::MAX))
                    .map_err(|e| internal(&format!("a shredded decimal: {e}")))?,
            ),
            Self::String(mut v) => Arc::new(v.finish()),
            Self::Binary(mut v) => Arc::new(v.finish()),
            Self::Date(v) => Arc::new(Date32Array::from(v)),
            Self::Timestamp(v) => Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC")),
            Self::TimestampNtz(v) => Arc::new(TimestampMicrosecondArray::from(v)),
            Self::Object { fields, valid, .. } => {
                let mut schema = Vec::with_capacity(fields.len());
                let mut children = Vec::with_capacity(fields.len());
                for (name, node) in fields {
                    let (f, c) = node.finish()?;
                    let group = structure(f, c, None)?;
                    schema.push(Arc::new(Field::new(name, group.data_type().clone(), false)));
                    children.push(group);
                }
                structure(schema, children, Some(NullBuffer::from(valid)))?
            }
            Self::Array {
                element,
                lengths,
                valid,
            } => {
                let (f, c) = element.finish()?;
                let elements = structure(f, c, None)?;
                if i32::try_from(elements.len()).is_err() {
                    return Err(internal("a shredded array column with too many elements"));
                }
                let field = Arc::new(Field::new("element", elements.data_type().clone(), false));
                let list = ListArray::try_new(
                    field,
                    OffsetBuffer::from_lengths(lengths),
                    elements,
                    Some(NullBuffer::from(valid)),
                )
                .map_err(|e| internal(&format!("a shredded array: {e}")))?;
                Arc::new(list)
            }
        };
        Ok(Some(array))
    }
}

fn append_object(
    fields: &mut [(String, Node)],
    index: &HashMap<String, usize>,
    valid: &mut Vec<bool>,
    v: Option<&VariantRef<'_>>,
) -> Result<Stored, KrishivError> {
    let Some(object) = v.filter(|v| v.kind() == VariantKind::Object) else {
        valid.push(false);
        for (_, node) in fields {
            node.append(None)?;
        }
        return Ok(match v {
            Some(v) => Stored::Value(v.value_bytes().to_vec()),
            None => Stored::Nothing,
        });
    };
    valid.push(true);
    let mut found: Vec<Option<VariantRef<'_>>> = vec![None; fields.len()];
    let mut residual = Vec::new();
    for i in 0..object.len()? {
        let key = object.field_key_at(i)?;
        let value = object.field_at(i)?;
        match index.get(key).copied() {
            Some(at) => {
                if let Some(slot) = found.get_mut(at) {
                    *slot = Some(value);
                }
            }
            None => residual.push((object.field_id_at(i)?, value.value_bytes())),
        }
    }
    for ((_, node), value) in fields.iter_mut().zip(&found) {
        node.append(value.as_ref())?;
    }
    if residual.is_empty() {
        Ok(Stored::Typed)
    } else {
        Ok(Stored::Value(encode_object(&residual)?))
    }
}

/// An object value holding `fields` (dictionary id, value bytes), which are
/// already in key order: the layout of Spark's `finishWritingObject`.
fn encode_object(fields: &[(u32, &[u8])]) -> Result<Vec<u8>, KrishivError> {
    let width = |max: usize| -> u8 {
        match max {
            0..=0xFF => 1,
            0x100..=0xFFFF => 2,
            0x1_0000..=0xFF_FFFF => 3,
            _ => 4,
        }
    };
    let data: usize = fields.iter().map(|(_, b)| b.len()).sum();
    if u32::try_from(data).is_err() {
        return Err(internal("a shredded residual object over 4 GiB"));
    }
    let max_id = fields.iter().map(|(id, _)| *id).max().unwrap_or(0);
    let id_size = width(usize::try_from(max_id).unwrap_or(usize::MAX));
    let offset_size = width(data);
    let large = fields.len() > 0xFF;
    let mut out = Vec::new();
    let header =
        (u8::from(large) << 4) | (id_size.saturating_sub(1) << 2) | offset_size.saturating_sub(1);
    out.push((header << 2) | 0b10);
    let mut push = |n: usize, size: u8| {
        out.extend(n.to_le_bytes().into_iter().take(usize::from(size)));
    };
    push(fields.len(), if large { 4 } else { 1 });
    for (id, _) in fields {
        push(usize::try_from(*id).unwrap_or(usize::MAX), id_size);
    }
    let mut offset = 0usize;
    for (_, bytes) in fields {
        push(offset, offset_size);
        offset = offset.saturating_add(bytes.len());
    }
    push(offset, offset_size);
    for (_, bytes) in fields {
        out.extend_from_slice(bytes);
    }
    Ok(out)
}

/// `v` as an integer, when it is one or is a decimal equal to one.
fn integer(v: &VariantRef<'_>) -> Result<Option<i64>, KrishivError> {
    Ok(match v.kind() {
        VariantKind::Int8 | VariantKind::Int16 | VariantKind::Int32 | VariantKind::Int64 => {
            Some(v.as_i64()?)
        }
        VariantKind::Decimal { .. } => {
            let (unscaled, scale) = v.as_decimal()?;
            rescale(unscaled, scale, 0).and_then(|n| i64::try_from(n).ok())
        }
        _ => None,
    })
}

/// `v` as the unscaled value of a `decimal(precision, scale)`, when it is a
/// number that fits without rounding.
fn decimal(v: &VariantRef<'_>, precision: u8, scale: u8) -> Result<Option<i128>, KrishivError> {
    let (unscaled, from) = match v.kind() {
        VariantKind::Int8 | VariantKind::Int16 | VariantKind::Int32 | VariantKind::Int64 => {
            (i128::from(v.as_i64()?), 0)
        }
        VariantKind::Decimal { .. } => v.as_decimal()?,
        _ => return Ok(None),
    };
    Ok(rescale(unscaled, from, scale).filter(|n| digits(*n) <= precision))
}

/// `unscaled` at scale `from` as an unscaled value at scale `to`, `None`
/// when that needs rounding or more than 128 bits.
fn rescale(unscaled: i128, from: u8, to: u8) -> Option<i128> {
    let factor = 10i128.checked_pow(u32::from(from.abs_diff(to)))?;
    if to >= from {
        unscaled.checked_mul(factor)
    } else {
        (unscaled.checked_rem(factor)? == 0)
            .then(|| unscaled.checked_div(factor))
            .flatten()
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::cast::AsArray as _;
    use arrow_array::types::{Decimal128Type, Int8Type, Int16Type, Int32Type, Int64Type};
    use arrow_array::{ArrowPrimitiveType, PrimitiveArray};
    use krishiv_types::variant::VariantWriter;

    use super::*;
    use crate::variant::VariantColumnBuilder;

    fn typed(schema: &ShreddedType, write: impl FnOnce(&mut VariantWriter)) -> ArrayRef {
        let mut w = VariantWriter::new();
        write(&mut w);
        let (metadata, value) = w.finish().unwrap();
        let mut b = VariantColumnBuilder::with_capacity(1);
        b.append(&metadata, &value);
        let column = VariantColumn::new(b.finish().unwrap().as_ref()).unwrap();
        let out = shred(&column, schema).unwrap();
        let out = out.as_struct();
        let typed = out.column_by_name(TYPED_VALUE_FIELD).unwrap();
        // A value is in exactly one of the two columns.
        assert_ne!(
            typed.is_null(0),
            out.column_by_name(VARIANT_VALUE_FIELD).unwrap().is_null(0)
        );
        Arc::clone(typed)
    }

    fn get<T: ArrowPrimitiveType>(a: &ArrayRef) -> Option<T::Native> {
        let a: &PrimitiveArray<T> = a.as_primitive();
        a.is_valid(0).then(|| a.value(0))
    }

    #[test]
    fn integers_fit_a_narrower_type_only_when_they_round_trip() {
        let t = ShreddedType::Byte;
        assert_eq!(get::<Int8Type>(&typed(&t, |w| w.long(127))), Some(127));
        assert_eq!(get::<Int8Type>(&typed(&t, |w| w.long(128))), None);
        let t = ShreddedType::Short;
        assert_eq!(
            get::<Int16Type>(&typed(&t, |w| w.long(-32768))),
            Some(-32768)
        );
        assert_eq!(get::<Int16Type>(&typed(&t, |w| w.long(32768))), None);
        let t = ShreddedType::Int;
        assert_eq!(
            get::<Int32Type>(&typed(&t, |w| w.long(1 << 30))),
            Some(1 << 30)
        );
        assert_eq!(get::<Int32Type>(&typed(&t, |w| w.long(1 << 31))), None);
    }

    #[test]
    fn a_decimal_is_an_integer_when_it_equals_one() {
        let t = ShreddedType::Long;
        assert_eq!(
            get::<Int64Type>(&typed(&t, |w| w.decimal(1200, 2))),
            Some(12)
        );
        assert_eq!(get::<Int64Type>(&typed(&t, |w| w.decimal(1250, 2))), None);
        let big = i128::from(i64::MAX) + 1;
        assert_eq!(get::<Int64Type>(&typed(&t, |w| w.decimal(big, 0))), None);
    }

    #[test]
    fn numbers_change_scale_only_without_rounding() {
        let t = ShreddedType::Decimal {
            precision: 5,
            scale: 2,
        };
        let decimal = |a: ArrayRef| get::<Decimal128Type>(&a);
        assert_eq!(decimal(typed(&t, |w| w.long(123))), Some(12300));
        assert_eq!(decimal(typed(&t, |w| w.long(1234))), None);
        assert_eq!(decimal(typed(&t, |w| w.decimal(15, 1))), Some(150));
        assert_eq!(decimal(typed(&t, |w| w.decimal(1500, 3))), Some(150));
        assert_eq!(decimal(typed(&t, |w| w.decimal(1505, 3))), None);
        assert_eq!(decimal(typed(&t, |w| w.double(1.5))), None);
    }

    #[test]
    fn a_residual_object_past_255_fields_reads_back() {
        let values: Vec<Vec<u8>> = (0..300).map(|_| vec![0]).collect();
        let fields: Vec<(u32, &[u8])> = (0u32..)
            .zip(&values)
            .map(|(id, v)| (id, v.as_slice()))
            .collect();
        let value = encode_object(&fields).unwrap();
        let mut w = VariantWriter::new();
        for i in 0..300 {
            w.add_key(&format!("k{i:03}")).unwrap();
        }
        w.null();
        let (metadata, _) = w.finish().unwrap();
        let object = VariantRef::new(&metadata, &value).unwrap();
        assert_eq!(object.len().unwrap(), 300);
        assert_eq!(object.field_key_at(299).unwrap(), "k299");
    }
}
