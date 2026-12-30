// SPDX-License-Identifier: Apache-2.0
//! Fill values: the element a missing chunk is made of, from its JSON form to
//! the little-endian bytes of one decoded element.

use half::f16;
use krishiv_io::FormatResult;
use serde_json::Value;

use crate::dtype::ElementType;
use crate::error::bad_metadata;

/// One element of type `ty` as `value` writes it. `null` (V2: undefined) is
/// zero, or empty for a variable-length type, as zarr-python reads it.
pub(crate) fn fill_bytes(ty: &ElementType, value: &Value) -> FormatResult<Vec<u8>> {
    let bad = || bad_metadata(format!("the Zarr `fill_value` does not fit {ty:?}"));
    if value.is_null() {
        return Ok(vec![0; ty.size().unwrap_or(0)]);
    }
    let out = match ty {
        ElementType::Bool => match value {
            Value::Bool(b) => Some(vec![u8::from(*b)]),
            other => match integer(other) {
                Some(n @ (0 | 1)) => Some(vec![u8::from(n == 1)]),
                _ => None,
            },
        },
        ElementType::Int8 => int(value, i8::to_le_bytes),
        ElementType::Int16 => int(value, i16::to_le_bytes),
        ElementType::Int32 => int(value, i32::to_le_bytes),
        ElementType::Int64 => int(value, i64::to_le_bytes),
        ElementType::UInt8 => int(value, u8::to_le_bytes),
        ElementType::UInt16 => int(value, u16::to_le_bytes),
        ElementType::UInt32 => int(value, u32::to_le_bytes),
        ElementType::UInt64 => int(value, u64::to_le_bytes),
        ElementType::Float16 | ElementType::Float32 | ElementType::Float64 => {
            float(value, ty.size().unwrap_or(0))
        }
        ElementType::Complex64 => complex(value, 4),
        ElementType::Complex128 => complex(value, 8),
        ElementType::DateTime { .. } | ElementType::TimeDelta { .. } => match value.as_str() {
            Some("NaT") => Some(i64::MIN.to_le_bytes().to_vec()),
            _ => int(value, i64::to_le_bytes),
        },
        ElementType::Raw(n) => raw(value).filter(|bytes| bytes.len() == *n),
        ElementType::FixedBytes(n) => raw(value).and_then(|bytes| padded(bytes, *n)),
        ElementType::FixedUtf32(chars) => value
            .as_str()
            .filter(|s| s.chars().nth(*chars).is_none())
            .map(|s| s.chars().flat_map(|c| u32::from(c).to_le_bytes()).collect())
            .and_then(|bytes| padded(bytes, ty.size().unwrap_or(0))),
        // zarr-python 2 writes 0, its default, for object arrays too.
        ElementType::String => match value {
            Value::String(s) => Some(s.as_bytes().to_vec()),
            other => (integer(other) == Some(0)).then(Vec::new),
        },
        ElementType::Bytes => raw(value).or_else(|| (integer(value) == Some(0)).then(Vec::new)),
    };
    out.ok_or_else(bad)
}

/// `bytes` with NUL bytes up to `len`; `None` when longer.
fn padded(mut bytes: Vec<u8>, len: usize) -> Option<Vec<u8>> {
    if bytes.len() > len {
        return None;
    }
    bytes.resize(len, 0);
    Some(bytes)
}

/// A JSON number without a fraction; `0.0` counts.
#[expect(
    clippy::cast_possible_truncation,
    reason = "a float without a fraction below 2^53 is exact"
)]
fn integer(value: &Value) -> Option<i128> {
    if let Some(n) = value.as_i64() {
        return Some(n.into());
    }
    if let Some(n) = value.as_u64() {
        return Some(n.into());
    }
    let f = value.as_f64()?;
    (f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0).then_some(f as i128)
}

fn int<T: TryFrom<i128>, const N: usize>(value: &Value, le: fn(T) -> [u8; N]) -> Option<Vec<u8>> {
    let n = T::try_from(integer(value)?).ok()?;
    Some(le(n).to_vec())
}

/// A number, `"NaN"`, `"Infinity"`, `"-Infinity"`, or the bits as
/// `"0x7fc00000"`, in `width` bytes.
#[expect(
    clippy::cast_possible_truncation,
    reason = "the fill value is rounded to the element type"
)]
fn float(value: &Value, width: usize) -> Option<Vec<u8>> {
    let v = match value.as_str() {
        None => value.as_f64()?,
        Some("NaN") => f64::NAN,
        Some("Infinity") => f64::INFINITY,
        Some("-Infinity") => f64::NEG_INFINITY,
        Some(text) => {
            let digits = text.strip_prefix("0x")?;
            if digits.len() != width * 2 || !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            let bits = u64::from_str_radix(digits, 16).ok()?.to_le_bytes();
            return bits.get(..width).map(<[u8]>::to_vec);
        }
    };
    Some(match width {
        2 => f16::from_f64(v).to_le_bytes().to_vec(),
        4 => (v as f32).to_le_bytes().to_vec(),
        _ => v.to_le_bytes().to_vec(),
    })
}

/// `[re, im]`, each part `width` bytes; a lone number is the real part.
fn complex(value: &Value, width: usize) -> Option<Vec<u8>> {
    let zero = Value::from(0);
    let (re, im) = match value.as_array().map(Vec::as_slice) {
        Some([re, im]) => (re, im),
        Some(_) => return None,
        None => (value, &zero),
    };
    let mut out = float(re, width)?;
    out.extend(float(im, width)?);
    Some(out)
}

/// Bytes: a list of byte values, or base64 text.
fn raw(value: &Value) -> Option<Vec<u8>> {
    match value {
        Value::Array(items) => items
            .iter()
            .map(|v| v.as_u64().and_then(|n| u8::try_from(n).ok()))
            .collect(),
        Value::String(text) => base64(text),
        _ => None,
    }
}

/// Decodes padded standard base64.
fn base64(text: &str) -> Option<Vec<u8>> {
    let body = text.trim_end_matches('=');
    if !text.len().is_multiple_of(4) || text.len() - body.len() > 2 {
        return None;
    }
    let mut out = Vec::with_capacity(body.len() * 3 / 4);
    let (mut bits, mut count) = (0_u32, 0_u32);
    for b in body.bytes() {
        let v = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        bits = (bits << 6 | u32::from(v)) & 0xffff;
        count += 6;
        if count >= 8 {
            count -= 8;
            let [low, ..] = (bits >> count).to_le_bytes();
            out.push(low);
        }
    }
    // The bits after the last byte are zero in the one spelling of a value.
    (bits & ((1 << count) - 1) == 0).then_some(out)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{base64, fill_bytes};
    use crate::dtype::{ElementType as T, TimeUnit};

    fn ok(ty: &T, v: &Value) -> Vec<u8> {
        fill_bytes(ty, v).unwrap()
    }

    #[test]
    fn numbers() {
        assert_eq!(ok(&T::Int16, &json!(-2)), (-2_i16).to_le_bytes());
        assert_eq!(ok(&T::Int32, &json!(7.0)), 7_i32.to_le_bytes());
        assert_eq!(ok(&T::UInt64, &json!(u64::MAX)), u64::MAX.to_le_bytes());
        assert_eq!(
            ok(&T::Float32, &json!("-Infinity")),
            f32::NEG_INFINITY.to_le_bytes()
        );
        assert_eq!(
            ok(&T::Float32, &json!("0x7fc00001")),
            0x7fc0_0001_u32.to_le_bytes()
        );
        assert_eq!(ok(&T::Float16, &json!(1.5)), 0x3e00_u16.to_le_bytes());
        assert_eq!(ok(&T::Complex64, &json!([1, "NaN"])).len(), 8);
        assert_eq!(ok(&T::Float64, &Value::Null), [0; 8]);
    }

    #[test]
    fn text_bytes_and_times() {
        assert_eq!(
            ok(&T::FixedUtf32(2), &json!("a")),
            [97, 0, 0, 0, 0, 0, 0, 0]
        );
        assert_eq!(ok(&T::FixedBytes(4), &json!("YWI=")), b"ab\0\0");
        assert_eq!(ok(&T::Raw(2), &json!([1, 255])), [1, 255]);
        assert_eq!(ok(&T::String, &json!("x")), b"x");
        let (unit, scale) = (TimeUnit::Day, 1);
        assert_eq!(
            ok(&T::DateTime { unit, scale }, &json!("NaT")),
            i64::MIN.to_le_bytes()
        );
    }

    #[test]
    fn values_that_do_not_fit_are_errors() {
        for (ty, v) in [
            (T::Int8, json!(128)),
            (T::Int8, json!(1.5)),
            (T::UInt8, json!(-1)),
            (T::Bool, json!(2)),
            (T::Float32, json!("0x7f")),
            (T::Float32, json!("0x+fc00000")),
            (T::FixedBytes(1), json!("YWI=")),
            (T::Raw(3), json!([1, 2])),
            (T::FixedUtf32(1), json!("ab")),
            (T::String, json!(3)),
            (T::Complex64, json!([1])),
        ] {
            assert!(fill_bytes(&ty, &v).is_err(), "{ty:?} {v}");
        }
    }

    #[test]
    fn base64_lengths() {
        assert_eq!(base64("").unwrap(), b"");
        assert_eq!(base64("AP8Q").unwrap(), [0, 255, 16]);
        assert_eq!(base64("AA==").unwrap(), [0]);
        assert!(base64("AAA").is_none());
        assert!(base64("A===").is_none());
        assert!(base64("AB==").is_none());
    }
}
