// SPDX-License-Identifier: Apache-2.0
//! Casts of one leaf column: integers, decimals and their binary forms.

use super::*;

/// Bytes as a binary column of the table's width.
pub(super) fn binary_of(values: Vec<Option<&[u8]>>, target: &DataType) -> Result<ArrayRef> {
    Ok(match target {
        DataType::Binary => Arc::new(BinaryArray::from(values)),
        DataType::LargeBinary => Arc::new(LargeBinaryArray::from(values)),
        DataType::BinaryView => Arc::new(BinaryViewArray::from(values)),
        other => return Err(internal(format!("cannot read bytes as {other}"))),
    })
}

/// The unscaled values of a decimal array of any carrier.
pub(super) fn unscaled(array: &ArrayRef) -> Result<Box<dyn Iterator<Item = Option<i128>> + '_>> {
    Ok(match array.data_type() {
        DataType::Decimal32(..) => Box::new(
            array
                .as_primitive::<Decimal32Type>()
                .iter()
                .map(|v| v.map(i128::from)),
        ),
        DataType::Decimal64(..) => Box::new(
            array
                .as_primitive::<Decimal64Type>()
                .iter()
                .map(|v| v.map(i128::from)),
        ),
        DataType::Decimal128(..) => Box::new(array.as_primitive::<Decimal128Type>().iter()),
        other => return Err(internal(format!("{other} is not a decimal"))),
    })
}

/// A byte-stored decimal as `binary`: the big-endian two's complement of the
/// unscaled value, `width` bytes wide (a `FIXED_LEN_BYTE_ARRAY` column) or
/// in the fewest bytes (a `BYTE_ARRAY` column as writers encode it).
pub(super) fn decimal_binary(
    array: &ArrayRef,
    width: Option<usize>,
    target: &DataType,
) -> Result<ArrayRef> {
    let values: Vec<Option<[u8; 32]>> = unscaled(array)?
        .map(|v| {
            v.map(|v| {
                let mut bytes = [if v < 0 { u8::MAX } else { 0 }; 32];
                bytes[16..].copy_from_slice(&v.to_be_bytes());
                bytes
            })
        })
        .collect();
    let slices = values.iter().map(|v| {
        v.as_ref().map(|b| {
            let start = match width {
                Some(w) => b.len().saturating_sub(w),
                // Drop each byte that only repeats the next one's sign bit.
                None => b
                    .windows(2)
                    .take_while(|p| matches!((p[0], p[1] >> 7), (0, 0) | (u8::MAX, 1)))
                    .count(),
            };
            b.get(start..).unwrap_or(b)
        })
    });
    binary_of(slices.collect(), target)
}

/// A physical integer read as the table's integer or `double`: narrower
/// integers keep the low bits, as Spark's vectorized reader does.
pub(super) fn physical(
    values: impl Iterator<Item = Option<i64>>,
    target: &DataType,
) -> Result<ArrayRef> {
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_precision_loss,
        reason = "the physical value read at the table's width, as Spark does"
    )]
    Ok(match target {
        DataType::Int8 => Arc::new(PrimitiveArray::<Int8Type>::from_iter(
            values.map(|v| v.map(|v| v as i8)),
        )),
        DataType::Int16 => Arc::new(PrimitiveArray::<Int16Type>::from_iter(
            values.map(|v| v.map(|v| v as i16)),
        )),
        DataType::Int32 => Arc::new(PrimitiveArray::<Int32Type>::from_iter(
            values.map(|v| v.map(|v| v as i32)),
        )),
        DataType::Int64 => Arc::new(PrimitiveArray::<Int64Type>::from_iter(values)),
        DataType::Float64 => Arc::new(
            PrimitiveArray::<arrow_array::types::Float64Type>::from_iter(
                values.map(|v| v.map(|v| v as f64)),
            ),
        ),
        other => return Err(internal(format!("cannot read an integer as {other}"))),
    })
}

/// Integer sources: widening to a wider integer, `double` or decimal, and
/// checked narrowing.
pub(super) fn cast_int(array: &ArrayRef, target: &DataType) -> Result<ArrayRef> {
    let values: Vec<Option<i64>> = match array.data_type() {
        DataType::Int8 => array
            .as_primitive::<Int8Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int16 => array
            .as_primitive::<Int16Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int32 => array
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int64 => array.as_primitive::<Int64Type>().iter().collect(),
        other => return Err(internal(format!("cannot cast {other} to {target}"))),
    };
    let source = spark_name(array.data_type());
    let overflow = |v: i64| -> KrishivError {
        CastOverflow {
            value: v.to_string(),
            source_type: format!("\"{}\"", source.to_ascii_uppercase()),
            target_type: format!("\"{}\"", spark_name(target).to_ascii_uppercase()),
        }
        .into()
    };
    macro_rules! narrow {
        ($t:ty, $arrow:ty) => {{
            let mut out: Vec<Option<$t>> = Vec::with_capacity(values.len());
            for v in &values {
                out.push(match v {
                    None => None,
                    Some(v) => Some(<$t>::try_from(*v).map_err(|_| overflow(*v))?),
                });
            }
            Arc::new(PrimitiveArray::<$arrow>::from(out)) as ArrayRef
        }};
    }
    Ok(match target {
        DataType::Int8 => narrow!(i8, Int8Type),
        DataType::Int16 => narrow!(i16, Int16Type),
        DataType::Int32 => narrow!(i32, Int32Type),
        DataType::Int64 => Arc::new(PrimitiveArray::<Int64Type>::from(values)),
        DataType::Float64 => {
            #[expect(
                clippy::cast_precision_loss,
                reason = "only int8/16/32 sources are legal, exact in f64"
            )]
            let out: Vec<Option<f64>> = values.iter().map(|v| v.map(|v| v as f64)).collect();
            Arc::new(PrimitiveArray::<arrow_array::types::Float64Type>::from(out))
        }
        DataType::Decimal64(p, s) => {
            let m = pow10(*s);
            let out: Vec<Option<i64>> = values
                .iter()
                .map(|v| v.and_then(|v| i64::try_from(i128::from(v) * m).ok()))
                .collect();
            Arc::new(
                PrimitiveArray::<Decimal64Type>::from(out)
                    .with_precision_and_scale(*p, *s)
                    .map_err(arrow_internal)?,
            )
        }
        DataType::Decimal128(p, s) => {
            let m = pow10(*s);
            let out: Vec<Option<i128>> = values
                .iter()
                .map(|v| v.map(|v| i128::from(v) * m))
                .collect();
            Arc::new(
                PrimitiveArray::<Decimal128Type>::from(out)
                    .with_precision_and_scale(*p, *s)
                    .map_err(arrow_internal)?,
            )
        }
        other => return Err(internal(format!("cannot cast an integer to {other}"))),
    })
}
