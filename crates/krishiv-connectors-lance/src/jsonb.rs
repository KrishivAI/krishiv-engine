// SPDX-License-Identifier: Apache-2.0
//! Lance's JSONB, the bytes of a `lance.json` column, to and from JSON text.
//!
//! The decoder is this crate's own: `lance-jsonb` trusts its input (it slices without checking
//! lengths and takes strings as UTF-8 unchecked) and prints decimals through a 64-bit float. This
//! one checks every length, and a stored decimal keeps its digits. Text is encoded by `lance-jsonb`,
//! once a strict JSON parser has accepted it. As in every Lance writer, a number that is not a whole
//! one of 64 bits is then stored as a 64-bit float.
//! `lance-jsonb` also sorts the keys of an object, so text can come back with them in another order.
//!
//! A value is a header (its kind and item count) and one entry (kind and length) per item, both
//! big-endian 32-bit words, and then the items' bytes. An object has the entries of all its keys,
//! those of all its values, the bytes of the keys and the bytes of the values.

use std::io::Write as _;

use arrow_buffer::i256;

const ARRAY: u32 = 0x8000_0000;
const OBJECT: u32 = 0x4000_0000;
const SCALAR: u32 = 0x2000_0000;
const HEADER_KIND: u32 = 0xE000_0000;
const HEADER_COUNT: u32 = 0x1FFF_FFFF;

const NULL: u32 = 0;
const STRING: u32 = 0x1000_0000;
const NUMBER: u32 = 0x2000_0000;
const FALSE: u32 = 0x3000_0000;
const TRUE: u32 = 0x4000_0000;
const CONTAINER: u32 = 0x5000_0000;
const EXTENSION: u32 = 0x6000_0000;
const ENTRY_KIND: u32 = 0x7000_0000;
const ENTRY_LENGTH: u32 = 0x0FFF_FFFF;

/// The deepest nesting read: what Spark's JSON parser takes.
const MAX_DEPTH: usize = 1000;

/// What is wrong with a value.
type Reason = &'static str;

const TRUNCATED: Reason = "it is cut short";
const BAD_NUMBER: Reason = "it holds a number of an unknown form";

/// The JSON text of `bytes`, without spaces.
pub(crate) fn decode(bytes: &[u8]) -> Result<String, Reason> {
    let mut out = Vec::with_capacity(bytes.len());
    value(bytes, &mut out, 1)?;
    String::from_utf8(out).map_err(|_| "its text is not UTF-8")
}

/// The JSONB of the JSON `text`.
pub(crate) fn encode(text: &str) -> Result<Vec<u8>, Reason> {
    const INVALID: Reason = "is not valid JSON";
    validate(text)?;
    let bytes = lance_jsonb::parse_value(text.as_bytes())
        .map_err(|e| {
            // Its error codes are private, so the message tells them apart.
            if e.to_string().contains("duplicate") {
                "has an object with a duplicate key"
            } else {
                INVALID
            }
        })?
        .to_vec();
    // An entry has 28 bits for a length, and a longer one would be cut.
    if bytes.len() > ENTRY_LENGTH as usize {
        return Err("is too long for JSONB");
    }
    Ok(bytes)
}

/// Whether `text` is one JSON value, by the standard's grammar, nested no deeper than is read.
pub(crate) fn validate(text: &str) -> Result<(), Reason> {
    // `IgnoredAny` is skipped without recursion, so serde_json's limit of 127 levels does not apply.
    serde_json::from_str::<serde::de::IgnoredAny>(text).map_err(|_| "is not valid JSON")?;
    let bytes = text.as_bytes();
    let (mut at, mut depth) = (0, 0_usize);
    while let Some(&byte) = bytes.get(at) {
        at += match byte {
            b'"' => string_length(bytes.get(at..).unwrap_or_default()),
            b'[' | b'{' => {
                depth += 1;
                if depth > MAX_DEPTH {
                    return Err("is nested more than 1000 levels deep");
                }
                1
            }
            b']' | b'}' => {
                depth = depth.saturating_sub(1);
                1
            }
            _ => 1,
        };
    }
    Ok(())
}

/// Whether [`encode`] keeps the value of every number in the valid JSON `text`.
pub(crate) fn keeps_numbers(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut at = 0;
    while let Some(&byte) = bytes.get(at) {
        let rest = bytes.get(at..).unwrap_or_default();
        at += match byte {
            b'"' => string_length(rest),
            b'-' | b'0'..=b'9' => {
                let length = rest
                    .iter()
                    .take_while(|b| matches!(b, b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E'))
                    .count();
                if !text.get(at..at + length).is_some_and(keeps_number) {
                    return false;
                }
                length
            }
            _ => 1,
        };
    }
    true
}

/// The length of the JSON string that `bytes` start with, quotes included.
fn string_length(bytes: &[u8]) -> usize {
    let mut escaped = false;
    let inner = bytes.iter().skip(1).take_while(|&&b| {
        let ends = b == b'"' && !escaped;
        escaped = b == b'\\' && !escaped;
        !ends
    });
    inner.count() + 2
}

fn keeps_number(number: &str) -> bool {
    if number.parse::<i64>().is_ok() || number.parse::<u64>().is_ok() {
        return true;
    }
    // A float prints with the fewest digits that name it, so other digits are another value.
    number.parse::<f64>().is_ok_and(|float| {
        float.is_finite() && significant(number) == significant(&format!("{float:e}"))
    })
}

/// The digits of `number` without outer zeros, and the power of ten of the last one.
fn significant(number: &str) -> Option<(String, i64)> {
    let number = number.trim_start_matches('-');
    let (mantissa, exponent) = number.split_once(['e', 'E']).unwrap_or((number, "0"));
    let (whole, part) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{part}");
    let kept = digits.trim_end_matches('0');
    let value = kept.trim_start_matches('0');
    if value.is_empty() {
        return Some((String::new(), 0));
    }
    let zeros = i64::try_from(digits.len() - kept.len()).ok()?;
    let scale = i64::try_from(part.len()).ok()?;
    let power = exponent.parse::<i64>().ok()?.checked_add(zeros - scale)?;
    Some((value.to_owned(), power))
}

fn value(bytes: &[u8], out: &mut Vec<u8>, depth: usize) -> Result<(), Reason> {
    if depth > MAX_DEPTH {
        return Err("it is nested more than 1000 levels deep");
    }
    let header = word(bytes, 0)?;
    let count = (header & HEADER_COUNT) as usize;
    match header & HEADER_KIND {
        SCALAR => {
            let entry = word(bytes, 4)?;
            scalar(entry, part(bytes, 8, length(entry))?, out)
        }
        ARRAY => {
            let mut at = 4 + 4 * count;
            // Before the loop, so that a false count costs nothing.
            part(bytes, 0, at)?;
            out.push(b'[');
            for i in 0..count {
                if i > 0 {
                    out.push(b',');
                }
                let entry = word(bytes, 4 + 4 * i)?;
                at = item(bytes, entry, at, out, depth)?;
            }
            out.push(b']');
            Ok(())
        }
        OBJECT => {
            let mut key_at = 4 + 8 * count;
            part(bytes, 0, key_at)?;
            let mut at = key_at;
            for i in 0..count {
                at += length(word(bytes, 4 + 4 * i)?);
            }
            out.push(b'{');
            for i in 0..count {
                if i > 0 {
                    out.push(b',');
                }
                let key = word(bytes, 4 + 4 * i)?;
                if key & ENTRY_KIND != STRING {
                    return Err("an object's key is not a string");
                }
                string(part(bytes, key_at, length(key))?, out)?;
                key_at += length(key);
                out.push(b':');
                let entry = word(bytes, 4 + 4 * (count + i))?;
                at = item(bytes, entry, at, out, depth)?;
            }
            out.push(b'}');
            Ok(())
        }
        _ => Err("it does not start as JSONB"),
    }
}

/// Writes the item of `entry`, whose bytes start at `at`, and returns where they end.
fn item(
    bytes: &[u8],
    entry: u32,
    at: usize,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<usize, Reason> {
    let payload = part(bytes, at, length(entry))?;
    if entry & ENTRY_KIND == CONTAINER {
        value(payload, out, depth + 1)?;
    } else {
        scalar(entry, payload, out)?;
    }
    Ok(at + length(entry))
}

fn scalar(entry: u32, payload: &[u8], out: &mut Vec<u8>) -> Result<(), Reason> {
    match entry & ENTRY_KIND {
        NULL => out.extend_from_slice(b"null"),
        TRUE => out.extend_from_slice(b"true"),
        FALSE => out.extend_from_slice(b"false"),
        STRING => string(payload, out)?,
        NUMBER => number(payload, out)?,
        EXTENSION => return Err("it holds a binary, date, time or interval, which JSON has not"),
        _ => return Err("it holds a value of an unknown kind"),
    }
    Ok(())
}

fn string(payload: &[u8], out: &mut Vec<u8>) -> Result<(), Reason> {
    let text = std::str::from_utf8(payload).map_err(|_| "its text is not UTF-8")?;
    serde_json::to_writer(out, text).map_err(|_| "its text cannot be written")
}

fn number(payload: &[u8], out: &mut Vec<u8>) -> Result<(), Reason> {
    let (tag, rest) = payload.split_first().ok_or(BAD_NUMBER)?;
    let written = match (*tag, rest.len()) {
        (0x00, 0) => write!(out, "0"),
        // JSON has no NaN or infinity; Lance prints them as null too.
        (0x10 | 0x20 | 0x30, 0) => write!(out, "null"),
        (0x40, 1) => write!(out, "{}", i8::from_be_bytes(fixed(rest)?)),
        (0x40, 2) => write!(out, "{}", i16::from_be_bytes(fixed(rest)?)),
        (0x40, 4) => write!(out, "{}", i32::from_be_bytes(fixed(rest)?)),
        (0x40, 8) => write!(out, "{}", i64::from_be_bytes(fixed(rest)?)),
        (0x50, 1) => write!(out, "{}", u8::from_be_bytes(fixed(rest)?)),
        (0x50, 2) => write!(out, "{}", u16::from_be_bytes(fixed(rest)?)),
        (0x50, 4) => write!(out, "{}", u32::from_be_bytes(fixed(rest)?)),
        (0x50, 8) => write!(out, "{}", u64::from_be_bytes(fixed(rest)?)),
        (0x60, 8) => {
            let float = f64::from_be_bytes(fixed(rest)?);
            return serde_json::to_writer(out, &float).map_err(|_| BAD_NUMBER);
        }
        // The unscaled digits, then the scale; older writers put a precision byte between them.
        (0x70, size @ (9 | 17 | 18 | 33 | 34)) => {
            let (_, scale) = rest.split_at_checked(size - 1).ok_or(BAD_NUMBER)?;
            let [scale] = fixed::<1>(scale)?;
            let digits = match size {
                9 => i64::from_be_bytes(first(rest)?).to_string(),
                17 | 18 => i128::from_be_bytes(first(rest)?).to_string(),
                _ => i256::from_be_bytes(first(rest)?).to_string(),
            };
            return decimal(&digits, usize::from(scale), out);
        }
        _ => return Err(BAD_NUMBER),
    };
    written.map_err(|_| BAD_NUMBER)
}

/// Writes the whole number `digits` with its last `scale` digits after the point.
fn decimal(digits: &str, scale: usize, out: &mut Vec<u8>) -> Result<(), Reason> {
    let digits = match digits.strip_prefix('-') {
        Some(rest) => {
            out.push(b'-');
            rest
        }
        None => digits,
    };
    let padded = format!("{digits:0>width$}", width = scale + 1);
    let point = padded.len().saturating_sub(scale);
    let (whole, fraction) = padded.split_at_checked(point).ok_or(BAD_NUMBER)?;
    out.extend_from_slice(whole.as_bytes());
    if !fraction.is_empty() {
        out.push(b'.');
        out.extend_from_slice(fraction.as_bytes());
    }
    Ok(())
}

fn length(entry: u32) -> usize {
    (entry & ENTRY_LENGTH) as usize
}

fn part(bytes: &[u8], start: usize, length: usize) -> Result<&[u8], Reason> {
    start
        .checked_add(length)
        .and_then(|end| bytes.get(start..end))
        .ok_or(TRUNCATED)
}

fn word(bytes: &[u8], at: usize) -> Result<u32, Reason> {
    fixed(part(bytes, at, 4)?).map(u32::from_be_bytes)
}

fn fixed<const N: usize>(bytes: &[u8]) -> Result<[u8; N], Reason> {
    bytes.try_into().map_err(|_| TRUNCATED)
}

fn first<const N: usize>(bytes: &[u8]) -> Result<[u8; N], Reason> {
    bytes.first_chunk().copied().ok_or(TRUNCATED)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A scalar value of `kind` with `payload`.
    fn scalar_of(kind: u32, payload: &[u8]) -> Vec<u8> {
        let entry = kind | u32::try_from(payload.len()).unwrap();
        [&SCALAR.to_be_bytes(), &entry.to_be_bytes(), payload].concat()
    }

    fn number_of(tag: u8, rest: &[u8]) -> Result<String, Reason> {
        decode(&scalar_of(NUMBER, &[&[tag], rest].concat()))
    }

    /// `depth` arrays, one in the other.
    fn nested(depth: usize) -> Vec<u8> {
        let mut bytes = ARRAY.to_be_bytes().to_vec();
        for _ in 1..depth {
            let entry = CONTAINER | u32::try_from(bytes.len()).unwrap();
            bytes = [&(ARRAY | 1).to_be_bytes()[..], &entry.to_be_bytes(), &bytes].concat();
        }
        bytes
    }

    #[test]
    fn json_comes_back_as_it_was_written() {
        for text in [
            "null",
            "true",
            "false",
            "0",
            "-1",
            "300",
            "-70000",
            "18446744073709551615",
            "1.5",
            r#""""#,
            r#""a \"quoted\" \\ line\nü""#,
            "[]",
            "{}",
            r#"[1,[],{},[null,"x"]]"#,
            r#"{"a":1,"b":{"c":[true,false],"d":""},"e":-2.25}"#,
        ] {
            assert_eq!(decode(&encode(text).unwrap()).as_deref(), Ok(text));
        }
        let spaced = encode(" { \"a\" : [ 1 , 2 ] } ").unwrap();
        assert_eq!(decode(&spaced).as_deref(), Ok(r#"{"a":[1,2]}"#));
    }

    #[test]
    fn numbers_past_64_bits_are_stored_as_floats() {
        for (text, read) in [
            ("1.50", "1.5"),
            ("0.1234567890123456789012345", "0.12345678901234568"),
            ("1e3", "1000.0"),
        ] {
            assert_eq!(decode(&encode(text).unwrap()).as_deref(), Ok(read));
        }
    }

    #[test]
    fn numbers_a_float_does_not_hold_are_found() {
        for kept in [
            "0",
            "-0.0",
            "1.50",
            "0.1",
            "-0.005",
            "1e3",
            "1.0E+2",
            "100000000000000000000",
            "0.12345678901234568",
            "18446744073709551615",
            "-9223372036854775808",
            r#"{"0.1234567890123456789":"a\\\"0.1234567890123456789","b":[1,2.5,null]}"#,
            r#"["\\",1]"#,
        ] {
            assert!(keeps_numbers(kept), "{kept}");
        }
        for lost in [
            "0.1234567890123456789",
            "18446744073709551617",
            "1e400",
            "1e-400",
            r#"["\\",0.1234567890123456789]"#,
            r#"{"a":{"b":[1,12345678901234567.89]}}"#,
        ] {
            assert!(!keeps_numbers(lost), "{lost}");
        }
    }

    #[test]
    fn a_stored_decimal_keeps_its_digits() {
        let i64_scale = |v: i64, scale: u8| [&v.to_be_bytes()[..], &[scale]].concat();
        for (value, scale, expected) in [
            (-5, 3, "-0.005"),
            (12345, 2, "123.45"),
            (7, 0, "7"),
            (0, 1, "0.0"),
        ] {
            let read = number_of(0x70, &i64_scale(value, scale));
            assert_eq!(read.as_deref(), Ok(expected));
        }
        let wide = (-12345_i128).to_be_bytes();
        for rest in [
            [&wide[..], &[2]].concat(),
            // The older form, with a precision byte.
            [&wide[..], &[38, 2]].concat(),
        ] {
            assert_eq!(number_of(0x70, &rest).as_deref(), Ok("-123.45"));
        }
        let widest = i256::from_i128(-12345).to_be_bytes();
        for rest in [
            [&widest[..], &[2]].concat(),
            [&widest[..], &[76, 2]].concat(),
        ] {
            assert_eq!(number_of(0x70, &rest).as_deref(), Ok("-123.45"));
        }
    }

    #[test]
    fn numbers_json_does_not_have_are_null() {
        for tag in [0x10, 0x20, 0x30] {
            assert_eq!(number_of(tag, &[]).as_deref(), Ok("null"));
        }
        let nan = number_of(0x60, &f64::NAN.to_be_bytes());
        assert_eq!(nan.as_deref(), Ok("null"));
    }

    #[test]
    fn broken_bytes_are_an_error() {
        let good = encode(r#"{"a":[1,"x",2.5],"b":{"c":null}}"#).unwrap();
        for end in 0..good.len() {
            assert!(decode(&good[..end]).is_err(), "cut at {end}");
        }
        // No flipped bit may panic, whatever it reads as.
        for bit in 0..good.len() * 8 {
            let mut bad = good.clone();
            bad[bit / 8] ^= 1 << (bit % 8);
            let _ = decode(&bad);
        }
        for bad in [
            scalar_of(STRING, &[0xFF]),
            scalar_of(CONTAINER, &nested(1)),
            scalar_of(EXTENSION, &[0x10, 0, 0, 0, 1]),
            scalar_of(0x7000_0000, &[]),
            scalar_of(NUMBER, &[]),
            scalar_of(NUMBER, &[0x40, 0, 0, 0]),
            scalar_of(NUMBER, &[0x90]),
            0_u32.to_be_bytes().to_vec(),
            // A count without its entries.
            (ARRAY | HEADER_COUNT).to_be_bytes().to_vec(),
            (OBJECT | HEADER_COUNT).to_be_bytes().to_vec(),
        ] {
            assert!(decode(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn nesting_has_a_limit() {
        let deepest = decode(&nested(MAX_DEPTH)).unwrap();
        assert_eq!(deepest.len(), 2 * MAX_DEPTH);
        assert!(decode(&nested(MAX_DEPTH + 1)).is_err());
        let text = |levels| format!("{}{}", "[".repeat(levels), "]".repeat(levels));
        for levels in [200, MAX_DEPTH] {
            let stored = encode(&text(levels)).unwrap();
            assert_eq!(decode(&stored).unwrap(), text(levels));
        }
        assert!(encode(&text(MAX_DEPTH + 1)).is_err());
    }

    #[test]
    fn a_duplicate_key_is_named() {
        let reason = encode(r#"{"a":1,"a":2}"#).unwrap_err();
        assert_eq!(reason, "has an object with a duplicate key");
    }

    #[test]
    fn text_that_is_not_json_is_refused() {
        for text in ["", " ", "{", "{a:1}", "'a'", "NaN", "01", "1 2", "[1,]"] {
            assert!(encode(text).is_err(), "{text:?}");
        }
    }
}
