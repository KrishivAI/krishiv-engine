// SPDX-License-Identifier: Apache-2.0
//! The bytes of `uuid` and `fixed` values, which Spark's schema carries as strings and binaries
//! (`design/0.4-W2-iceberg-v3.md` §5.2). Java writes a string through `UUID.fromString`
//! (`SparkParquetWriters.UUIDWriter`), which takes more than the canonical form: groups may be
//! short, and a long group keeps its low bits. Spark's answers are in
//! `tests/fixtures/iceberg-1.12.0/type_writes.json`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray};
use arrow_buffer::{Buffer, MutableBuffer};
use arrow_schema::DataType;

/// The 16 bytes of `text` as Java's `UUID.fromString`, or the message of the exception it throws.
pub(crate) fn from_string(text: &str) -> Result<[u8; 16], String> {
    if text.encode_utf16().count() > 36 {
        return Err("UUID string too large".to_owned());
    }
    let mut groups = text.split('-');
    let (Some(a), Some(b), Some(c), Some(d), Some(e), None) = (
        groups.next(),
        groups.next(),
        groups.next(),
        groups.next(),
        groups.next(),
        groups.next(),
    ) else {
        return Err(format!("Invalid UUID string: {text}"));
    };
    let mut bits = 0u128;
    for (group, width) in [(a, 32), (b, 16), (c, 16), (d, 16), (e, 48)] {
        bits = (bits << width) | (u128::from(hex(group)?) & ((1 << width) - 1));
    }
    Ok(bits.to_be_bytes())
}

/// `group` as Java's `Long.parseLong(group, 16)`; it holds no `-`.
fn hex(group: &str) -> Result<u64, String> {
    let bad = |at: usize| format!("Error at index {at} in: \"{group}\"");
    let digits = group.strip_prefix('+').unwrap_or(group);
    let mut at = group.len() - digits.len();
    if digits.is_empty() {
        // A lone `+` is an error at the index after it, no text at all an exception without words.
        return Err(if at == 0 { String::new() } else { bad(at) });
    }
    let mut value = 0u64;
    for c in digits.chars() {
        value = c
            .to_digit(16)
            .and_then(|d| value.checked_mul(16)?.checked_add(u64::from(d)))
            .filter(|v| i64::try_from(*v).is_ok())
            .ok_or_else(|| bad(at))?;
        at += c.len_utf16();
    }
    Ok(value)
}

/// The strings of `array` as `uuid` bytes, or why one is refused; `None` when it holds no strings.
pub(super) fn uuids(array: &ArrayRef) -> Option<Result<ArrayRef, String>> {
    let texts: Box<dyn Iterator<Item = Option<&str>>> = match array.data_type() {
        DataType::Utf8 => Box::new(array.as_string::<i32>().iter()),
        DataType::LargeUtf8 => Box::new(array.as_string::<i64>().iter()),
        DataType::Utf8View => Box::new(array.as_string_view().iter()),
        _ => return None,
    };
    Some(fixed_size(array, 16, texts, |text, out| {
        out.extend_from_slice(&from_string(text)?);
        Ok(())
    }))
}

/// The binaries of `array` as `fixed(length)` values, or why one is refused (Java's message);
/// `None` when it holds no binaries.
pub(super) fn fixed(array: &ArrayRef, length: i32) -> Option<Result<ArrayRef, String>> {
    let values: Box<dyn Iterator<Item = Option<&[u8]>>> = match array.data_type() {
        DataType::Binary => Box::new(array.as_binary::<i32>().iter()),
        DataType::LargeBinary => Box::new(array.as_binary::<i64>().iter()),
        DataType::BinaryView => Box::new(array.as_binary_view().iter()),
        _ => return None,
    };
    Some(fixed_size(array, length, values, |value, out| {
        if i32::try_from(value.len()) != Ok(length) {
            return Err(format!(
                "Fixed Binary size {} does not match field type length {length}",
                value.len()
            ));
        }
        out.extend_from_slice(value);
        Ok(())
    }))
}

/// `values` (those of `array`) as `length` bytes each, `put` appending a value's; nulls are zeros.
fn fixed_size<V>(
    array: &ArrayRef,
    length: i32,
    values: impl Iterator<Item = Option<V>>,
    put: impl Fn(V, &mut MutableBuffer) -> Result<(), String>,
) -> Result<ArrayRef, String> {
    let width = usize::try_from(length).map_err(|e| e.to_string())?;
    let mut out = MutableBuffer::new(array.len().saturating_mul(width));
    for value in values {
        match value {
            Some(v) => put(v, &mut out)?,
            None => out.extend_zeros(width),
        }
    }
    FixedSizeBinaryArray::try_new(length, Buffer::from(out), array.nulls().cloned())
        .map(|a| Arc::new(a) as ArrayRef)
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::from_string;
    use crate::plan::bounds::uuid_string;

    #[test]
    fn strings_are_read_as_java_reads_them() {
        let text = |s: &str| from_string(s).map(uuid_string);
        let ok = |s: &str| Ok(s.to_owned());
        let canonical = "f79c3e09-677c-4bbd-a479-3f349cb785e7";
        assert_eq!(text(canonical), ok(canonical));
        assert_eq!(text(&canonical.to_uppercase()), ok(canonical));
        assert_eq!(
            text("1-2-3-4-5"),
            ok("00000001-0002-0003-0004-000000000005")
        );
        assert_eq!(
            text("123456789-2-3-4-+5"),
            ok("23456789-0002-0003-0004-000000000005")
        );
        for (bad, message) in [
            ("", "Invalid UUID string: "),
            ("1-2-3-4", "Invalid UUID string: 1-2-3-4"),
            ("1-2-3-4-5-6", "Invalid UUID string: 1-2-3-4-5-6"),
            ("1-2-3-4-", ""),
            ("1-2-3-4-5x", "Error at index 1 in: \"5x\""),
            ("1-2-3-4-+", "Error at index 1 in: \"+\""),
            (
                "8000000000000000-2-3-4-5",
                "Error at index 15 in: \"8000000000000000\"",
            ),
            (
                "f79c3e09-677c-4bbd-a479-3f349cb785e7 ",
                "UUID string too large",
            ),
        ] {
            assert_eq!(text(bad), Err(message.to_owned()), "{bad:?}");
        }
    }
}
