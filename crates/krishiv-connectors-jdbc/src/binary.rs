// SPDX-License-Identifier: Apache-2.0
//! The binary forms of the Postgres values that are not copied as they are (design 4.1). The bytes
//! are the server's and are not trusted.

/// What is wrong with one field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ValueError {
    /// The bytes are not the binary form of the column's type.
    #[error("the server sent a value this type cannot hold")]
    Malformed,
    /// A `numeric` that is `NaN`, infinite, or too large for the column's decimal type.
    #[error("a numeric value does not fit the column's decimal type")]
    OutOfRange,
    /// An array with other dimensions or elements than its column can hold.
    #[error("an array does not match the element type of its column")]
    Mismatch,
}

const POSITIVE: u16 = 0;
const NEGATIVE: u16 = 0x4000;
const NOT_A_NUMBER: u16 = 0xc000;
const INFINITY: u16 = 0xd000;
const MINUS_INFINITY: u16 = 0xf000;

/// A field of exactly `N` bytes.
pub fn fixed<const N: usize>(field: &[u8]) -> Result<[u8; N], ValueError> {
    field.try_into().map_err(|_| ValueError::Malformed)
}

/// A `bool`.
pub fn boolean(field: &[u8]) -> Result<bool, ValueError> {
    match field {
        [0] => Ok(false),
        [1] => Ok(true),
        _ => Err(ValueError::Malformed),
    }
}

/// A `numeric` as the unscaled value of `DECIMAL(precision, scale)`, rounded half up. `precision`
/// is at most 38 and `scale` at most `precision`.
pub fn numeric(field: &[u8], precision: u8, scale: u8) -> Result<i128, ValueError> {
    let (header, digits) = field.split_at_checked(8).ok_or(ValueError::Malformed)?;
    let mut words = header
        .as_chunks::<2>()
        .0
        .iter()
        .map(|w| u16::from_be_bytes(*w));
    let (Some(count), Some(weight), Some(sign), Some(_display_scale)) =
        (words.next(), words.next(), words.next(), words.next())
    else {
        return Err(ValueError::Malformed);
    };
    match sign {
        POSITIVE | NEGATIVE => {}
        NOT_A_NUMBER | INFINITY | MINUS_INFINITY => return Err(ValueError::OutOfRange),
        _ => return Err(ValueError::Malformed),
    }
    if digits.len() != usize::from(count) * 2 {
        return Err(ValueError::Malformed);
    }
    // The power of ten, at the target scale, of the last decimal place of the first group.
    let mut exponent = i64::from(weight.cast_signed()) * 4 + i64::from(scale);
    let mut value: i128 = 0;
    let mut round_up = false;
    for &pair in digits.as_chunks::<2>().0 {
        let group = u16::from_be_bytes(pair);
        if group > 9999 {
            return Err(ValueError::Malformed);
        }
        let group = i128::from(group);
        if group != 0 && exponent >= 0 {
            let part = u32::try_from(exponent)
                .ok()
                .and_then(|exponent| 10_i128.checked_pow(exponent))
                .and_then(|unit| group.checked_mul(unit))
                .ok_or(ValueError::OutOfRange)?;
            value = value.checked_add(part).ok_or(ValueError::OutOfRange)?;
        } else if let -4..=-1 = exponent {
            // The group straddles or ends just below the last place kept.
            let dropped = u32::try_from(-exponent).map_err(|_| ValueError::Malformed)?;
            value = value
                .checked_add(group / 10_i128.pow(dropped))
                .ok_or(ValueError::OutOfRange)?;
            round_up = group / 10_i128.pow(dropped - 1) % 10 >= 5;
        }
        exponent -= 4;
    }
    if round_up {
        value = value.checked_add(1).ok_or(ValueError::OutOfRange)?;
    }
    let limit = 10_i128
        .checked_pow(u32::from(precision))
        .ok_or(ValueError::OutOfRange)?;
    if value >= limit {
        return Err(ValueError::OutOfRange);
    }
    Ok(if sign == NEGATIVE { -value } else { value })
}

/// A `uuid` as the server prints it.
pub fn uuid(field: &[u8]) -> Result<String, ValueError> {
    let bytes: [u8; 16] = fixed(field)?;
    let value = u128::from_be_bytes(bytes);
    let hex = format!("{value:032x}");
    let part = |range| hex.get(range).ok_or(ValueError::Malformed);
    Ok(format!(
        "{}-{}-{}-{}-{}",
        part(0..8)?,
        part(8..12)?,
        part(12..16)?,
        part(16..20)?,
        part(20..32)?
    ))
}

/// The text of a `jsonb`, which is sent after a version byte.
pub fn jsonb(field: &[u8]) -> Result<&str, ValueError> {
    match field.split_first() {
        Some((1, text)) => std::str::from_utf8(text).map_err(|_| ValueError::Malformed),
        _ => Err(ValueError::Malformed),
    }
}

/// A `bit(n)` as its digits in ASCII, which is what Spark's BINARY holds for n over 1.
pub fn bit_digits(field: &[u8]) -> Result<Vec<u8>, ValueError> {
    let (count, bits) = field.split_at_checked(4).ok_or(ValueError::Malformed)?;
    let count =
        usize::try_from(u32::from_be_bytes(fixed(count)?)).map_err(|_| ValueError::Malformed)?;
    if bits.len() != count.div_ceil(8) {
        return Err(ValueError::Malformed);
    }
    Ok(bits
        .iter()
        .flat_map(|byte| (0..8).map(move |i| b'0' + ((byte >> (7 - i)) & 1)))
        .take(count)
        .collect())
}

#[cfg(test)]
#[path = "binary_tests.rs"]
mod tests;
