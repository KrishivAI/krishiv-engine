// SPDX-License-Identifier: Apache-2.0
//! Which partition and which bucket a row belongs to, by the rules of Fluss's own clients.
//!
//! The server does not check the bucket of a row, so a mistake here would not fail: rows of one key would be in two
//! buckets, and a reader that looks for a key would miss them. The tests hold the values of Fluss's Java client.

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, Decimal128Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, Time32MillisecondType, Time32SecondType, Time64MicrosecondType,
    Time64NanosecondType, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use arrow_schema::{DataType, TimeUnit};

use crate::error::FlussError;

/// The largest precision of a decimal that Fluss keeps in 64 bits.
const COMPACT_DECIMAL: u8 = 18;
const DAY_SECONDS: i64 = 86_400;

fn unsupported(text: &str) -> FlussError {
    FlussError::Unsupported(text.to_owned())
}

fn out_of_range() -> FlussError {
    unsupported("a time in a key column is out of range")
}

/// The bucket of a row whose bucket key has the bytes `key`; `buckets` is more than 0.
pub(crate) fn bucket(key: &[u8], buckets: i32) -> i32 {
    spread(hash(key)) % buckets.max(1)
}

fn mix_key(key: u32) -> u32 {
    key.wrapping_mul(0xCC9E_2D51)
        .rotate_left(15)
        .wrapping_mul(0x1B87_3593)
}

fn mix(hash: u32, key: u32) -> u32 {
    (hash ^ mix_key(key))
        .rotate_left(13)
        .wrapping_mul(5)
        .wrapping_add(0xE654_6B64)
}

fn finish(mut hash: u32) -> u32 {
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85EB_CA6B);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xC2B2_AE35);
    hash ^ (hash >> 16)
}

/// Murmur3 as Flink and Spark have it: each byte after the last whole word is mixed as a word of its own.
fn hash(bytes: &[u8]) -> u32 {
    let (words, rest) = bytes.as_chunks::<4>();
    let hash = words
        .iter()
        .fold(42, |hash, word| mix(hash, u32::from_le_bytes(*word)));
    let hash = rest.iter().fold(hash, |hash, byte| {
        mix(hash, i32::from(byte.cast_signed()).cast_unsigned())
    });
    // A key is never as long as 4 GiB; Fluss's lengths have 32 bits too.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Fluss takes the length of a key in 32 bits"
    )]
    let length = bytes.len() as u32;
    finish(hash ^ length)
}

/// The second hash, never negative.
fn spread(hash: u32) -> i32 {
    match finish(mix(0, hash) ^ 4).cast_signed() {
        i32::MIN => 0,
        hash => hash.abs(),
    }
}

fn put_varint(mut value: u64, out: &mut Vec<u8>) {
    while value > 0x7f {
        out.push(value.to_le_bytes()[0] | 0x80);
        value >>= 7;
    }
    out.push(value.to_le_bytes()[0]);
}

fn put_int(value: i32, out: &mut Vec<u8>) {
    put_varint(u64::from(value.cast_unsigned()), out);
}

fn put_long(value: i64, out: &mut Vec<u8>) {
    put_varint(value.cast_unsigned(), out);
}

fn put_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    put_varint(bytes.len() as u64, out);
    out.extend_from_slice(bytes);
}

/// The fewest bytes that hold `value` with its sign, the highest first, as `BigInteger.toByteArray` has them.
fn signed_bytes(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let sign = if value < 0 { 0xff } else { 0 };
    let mut from = 0;
    while from < bytes.len() - 1 && bytes[from] == sign && (bytes[from + 1] ^ sign) & 0x80 == 0 {
        from += 1;
    }
    bytes[from..].to_vec()
}

/// The milliseconds since midnight of a TIME.
fn time(array: &dyn Array, unit: TimeUnit, row: usize) -> Result<i32, FlussError> {
    let millis = match unit {
        TimeUnit::Second => i64::from(array.as_primitive::<Time32SecondType>().value(row)) * 1_000,
        TimeUnit::Millisecond => {
            i64::from(array.as_primitive::<Time32MillisecondType>().value(row))
        }
        TimeUnit::Microsecond => array.as_primitive::<Time64MicrosecondType>().value(row) / 1_000,
        TimeUnit::Nanosecond => array.as_primitive::<Time64NanosecondType>().value(row) / 1_000_000,
    };
    i32::try_from(millis)
        .ok()
        .filter(|millis| (0..86_400_000).contains(millis))
        .ok_or_else(out_of_range)
}

/// The milliseconds since 1970 of a TIMESTAMP, and the nanoseconds after them.
fn instant(array: &dyn Array, unit: TimeUnit, row: usize) -> Result<(i64, i32), FlussError> {
    let split = |value: i64, per_milli: i64, nanos: i64| {
        let rest = value.rem_euclid(per_milli) * nanos;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "the nanoseconds of one millisecond are under 1,000,000"
        )]
        let nanos = rest as i32;
        (value.div_euclid(per_milli), nanos)
    };
    Ok(match unit {
        TimeUnit::Second => {
            let value = array.as_primitive::<TimestampSecondType>().value(row);
            (value.checked_mul(1_000).ok_or_else(out_of_range)?, 0)
        }
        TimeUnit::Millisecond => (
            array.as_primitive::<TimestampMillisecondType>().value(row),
            0,
        ),
        TimeUnit::Microsecond => split(
            array.as_primitive::<TimestampMicrosecondType>().value(row),
            1_000,
            1_000,
        ),
        TimeUnit::Nanosecond => split(
            array.as_primitive::<TimestampNanosecondType>().value(row),
            1_000_000,
            1,
        ),
    })
}

/// Adds the value of a bucket key's column, which has the type of the log, to the bytes of the key.
pub(crate) fn put_key(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<(), FlussError> {
    if array.is_null(row) {
        return Err(unsupported(
            "a column of the table's bucket key is NULL in a row",
        ));
    }
    match array.data_type() {
        DataType::Boolean => out.push(u8::from(array.as_boolean().value(row))),
        DataType::Int8 => out.push(array.as_primitive::<Int8Type>().value(row).cast_unsigned()),
        DataType::Int16 => {
            out.extend_from_slice(&array.as_primitive::<Int16Type>().value(row).to_le_bytes());
        }
        DataType::Int32 => put_int(array.as_primitive::<Int32Type>().value(row), out),
        DataType::Date32 => put_int(array.as_primitive::<Date32Type>().value(row), out),
        DataType::Int64 => put_long(array.as_primitive::<Int64Type>().value(row), out),
        DataType::Float32 => {
            out.extend_from_slice(&array.as_primitive::<Float32Type>().value(row).to_le_bytes());
        }
        DataType::Float64 => {
            out.extend_from_slice(&array.as_primitive::<Float64Type>().value(row).to_le_bytes());
        }
        DataType::Utf8 => put_bytes(array.as_string::<i32>().value(row).as_bytes(), out),
        DataType::Binary => put_bytes(array.as_binary::<i32>().value(row), out),
        DataType::FixedSizeBinary(_) => put_bytes(array.as_fixed_size_binary().value(row), out),
        DataType::Decimal128(precision, _) => {
            let value = array.as_primitive::<Decimal128Type>().value(row);
            if *precision <= COMPACT_DECIMAL {
                let value = i64::try_from(value)
                    .map_err(|_| unsupported("a decimal in a key column is out of range"))?;
                put_long(value, out);
            } else {
                put_bytes(&signed_bytes(value), out);
            }
        }
        DataType::Time32(unit) | DataType::Time64(unit) => put_int(time(array, *unit, row)?, out),
        DataType::Timestamp(unit, _) => {
            let (millis, nanos) = instant(array, *unit, row)?;
            put_long(millis, out);
            // Fluss leaves the rest out up to precision 3, which the log keeps in these units.
            if matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond) {
                put_int(nanos, out);
            }
        }
        _ => {
            return Err(unsupported(
                "a column of the table's bucket key has a nested type",
            ));
        }
    }
    Ok(())
}

/// The year, month and day that is `days` after 1970-01-01.
fn civil(days: i64) -> (i64, i64, i64) {
    // Years start in March here, so that a leap day is the last day of one; an era is 400 years.
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day = days.rem_euclid(146_097);
    let year = (day - day / 1_460 + day / 36_524 - day / 146_096) / 365;
    let of_year = day - (365 * year + year / 4 - year / 100);
    let month = (5 * of_year + 2) / 153;
    let of_month = of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    (year + era * 400 + i64::from(month <= 2), month, of_month)
}

fn date(days: i64) -> Result<String, FlussError> {
    match civil(days) {
        (year @ 0..=9999, month, day) => Ok(format!("{year:04}-{month:02}-{day:02}")),
        _ => Err(out_of_range()),
    }
}

fn clock(seconds: i64) -> String {
    let (hours, minutes) = (seconds / 3_600, seconds / 60 % 60);
    format!("{hours:02}-{minutes:02}-{:02}", seconds % 60)
}

/// The text that the value of a partition key's column, which has the type of the log, has in a partition's name.
pub(crate) fn partition_text(array: &dyn Array, row: usize) -> Result<String, FlussError> {
    if array.is_null(row) {
        return Err(unsupported(
            "a column of the table's partition key is NULL in a row",
        ));
    }
    let hex = |bytes: &[u8]| bytes.iter().map(|b| format!("{b:02x}")).collect::<String>();
    Ok(match array.data_type() {
        DataType::Boolean => array.as_boolean().value(row).to_string(),
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).to_string(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).to_string(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Utf8 => array.as_string::<i32>().value(row).to_owned(),
        DataType::Binary => hex(array.as_binary::<i32>().value(row)),
        DataType::FixedSizeBinary(_) => hex(array.as_fixed_size_binary().value(row)),
        DataType::Date32 => date(array.as_primitive::<Date32Type>().value(row).into())?,
        DataType::Time32(unit) | DataType::Time64(unit) => {
            let millis = i64::from(time(array, *unit, row)?);
            format!("{}_{:03}", clock(millis / 1_000), millis % 1_000)
        }
        DataType::Timestamp(unit, _) => {
            let (millis, nanos) = instant(array, *unit, row)?;
            let seconds = millis.div_euclid(1_000);
            let nanos = millis.rem_euclid(1_000) * 1_000_000 + i64::from(nanos);
            let day = date(seconds.div_euclid(DAY_SECONDS))?;
            let clock = clock(seconds.rem_euclid(DAY_SECONDS));
            let nanos = format!("{nanos:09}");
            // The mark stays when nothing follows it.
            format!("{day}-{clock}_{}", nanos.trim_end_matches('0'))
        }
        _ => {
            return Err(unsupported(
                "the table is partitioned by a column of a type that this connector cannot write",
            ));
        }
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray,
        Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, StringArray,
        Time32MillisecondArray, Time32SecondArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray,
    };

    use super::*;

    #[expect(clippy::needless_pass_by_value, reason = "tests pass a new array")]
    fn key(array: ArrayRef) -> Vec<u8> {
        let mut out = Vec::new();
        put_key(&array, 0, &mut out).unwrap();
        out
    }

    #[expect(clippy::needless_pass_by_value, reason = "tests pass a new array")]
    fn name(array: ArrayRef) -> String {
        partition_text(&array, 0).unwrap()
    }

    #[test]
    fn hashes_are_those_of_fluss() {
        for (bytes, expected) in [
            (&[][..], 0x087F_CD5C),
            (b"The quick brown fox jumps over the lazy dog", 0x1BC6_F880),
            (&[0x80, 0x01], 0x660F_C139),
            (&[0xBF, 0x84, 0x3D], 0x5D80_2AB2),
            (&[0, 0x0A, 0x0A, 0x0A, 0xFF], 0x5229_8139),
            ("café".as_bytes(), 0xAEE2_A634),
            (&[0xFF; 4], 0xA059_0E3D),
        ] {
            assert_eq!(hash(bytes), expected, "{bytes:?}");
        }
        assert_eq!(spread(0), 0x2362_F9DE);
        assert_eq!(spread(42), 0x43A4_6E1D);
        assert_eq!(spread((-77_i32).cast_unsigned()), 0x2EEB_27DE);
    }

    #[test]
    fn buckets_are_those_of_fluss() {
        assert_eq!(bucket(&[0, 10], 7), 1);
        assert_eq!(bucket(&[0, 10, 10, 10], 12), 0);
        assert_eq!(bucket(b"2bb87d68-baf9-4e64-90f9-f80910419fa6", 16), 6);
        assert_eq!(bucket(b"The quick brown fox jumps over the lazy dog", 8), 6);
    }

    #[test]
    fn keys_have_the_bytes_of_flusss_key_encoder() {
        assert_eq!(key(Arc::new(BooleanArray::from(vec![true]))), [1]);
        assert_eq!(key(Arc::new(Int8Array::from(vec![2]))), [2]);
        assert_eq!(key(Arc::new(Int16Array::from(vec![10]))), [10, 0]);
        assert_eq!(key(Arc::new(Int32Array::from(vec![100]))), [100]);
        assert_eq!(
            key(Arc::new(Int32Array::from(vec![-1]))),
            [255, 255, 255, 255, 15]
        );
        assert_eq!(key(Arc::new(Int64Array::from(vec![300]))), [0xAC, 2]);
        assert_eq!(key(Arc::new(Int64Array::from(vec![-1]))).len(), 10);
        assert_eq!(
            key(Arc::new(Float32Array::from(vec![13.2]))),
            13.2_f32.to_le_bytes()
        );
        assert_eq!(
            key(Arc::new(Float64Array::from(vec![15.21]))),
            15.21_f64.to_le_bytes()
        );
        assert_eq!(
            key(Arc::new(Date32Array::from(vec![19_655]))),
            [0xC7, 0x99, 1]
        );
        assert_eq!(
            key(Arc::new(StringArray::from(vec!["hello"]))),
            b"\x05hello"
        );
        assert_eq!(
            key(Arc::new(BinaryArray::from(vec![&b"20"[..]]))),
            b"\x0220"
        );
        let fixed = FixedSizeBinaryArray::try_from_iter([b"ab"].into_iter()).unwrap();
        assert_eq!(key(Arc::new(fixed)), b"\x02ab");
        // 09:30:00 in both units.
        let millis = key(Arc::new(Time32MillisecondArray::from(vec![34_200_000])));
        assert_eq!(key(Arc::new(Time32SecondArray::from(vec![34_200]))), millis);
        let mut expected = Vec::new();
        put_varint(34_200_000, &mut expected);
        assert_eq!(millis, expected);
    }

    #[test]
    fn a_decimal_key_depends_on_its_precision() {
        let decimal = |value, precision, scale| {
            let array = Decimal128Array::from(vec![value]);
            key(Arc::new(
                array.with_precision_and_scale(precision, scale).unwrap(),
            ))
        };
        assert_eq!(decimal(9, 5, 2), [9]);
        assert_eq!(decimal(10, 20, 0), [1, 10]);
        assert_eq!(decimal(0, 20, 0), [1, 0]);
        assert_eq!(decimal(128, 20, 0), [2, 0, 128]);
        assert_eq!(decimal(-128, 20, 0), [1, 128]);
        assert_eq!(decimal(-129, 20, 0), [2, 0xFF, 0x7F]);
    }

    #[test]
    fn a_timestamp_key_has_its_fraction_from_precision_4_on() {
        let millis = 1_698_235_273_182;
        let short = key(Arc::new(TimestampMillisecondArray::from(vec![millis])));
        let mut expected = Vec::new();
        put_varint(millis.cast_unsigned(), &mut expected);
        assert_eq!(short, expected);
        let long = key(Arc::new(TimestampMicrosecondArray::from(vec![
            millis * 1_000,
        ])));
        expected.push(0);
        assert_eq!(long, expected);
        // Half a microsecond before 1970: the last millisecond before it, and what is after that.
        let before = key(Arc::new(TimestampNanosecondArray::from(vec![-500])));
        let mut expected = Vec::new();
        put_long(-1, &mut expected);
        put_int(999_500, &mut expected);
        assert_eq!(before, expected);
    }

    #[test]
    fn null_is_not_a_key() {
        let array = Int32Array::from(vec![None]);
        assert!(put_key(&array, 0, &mut Vec::new()).is_err());
        assert!(partition_text(&array, 0).is_err());
    }

    #[test]
    fn partition_names_are_those_of_fluss() {
        assert_eq!(
            name(Arc::new(StringArray::from(vec!["eu west"]))),
            "eu west"
        );
        assert_eq!(name(Arc::new(BooleanArray::from(vec![true]))), "true");
        assert_eq!(name(Arc::new(Int64Array::from(vec![-7]))), "-7");
        let bytes: &[u8] = &[0x10, 0x20, 0x30, 0x40, 0x50, 0xFF];
        assert_eq!(
            name(Arc::new(BinaryArray::from(vec![bytes]))),
            "1020304050ff"
        );
        assert_eq!(
            name(Arc::new(Date32Array::from(vec![20_235]))),
            "2025-05-27"
        );
        let time = Time32MillisecondArray::from(vec![5_402_199]);
        assert_eq!(name(Arc::new(time)), "01-30-02_199");
        let whole = TimestampSecondArray::from(vec![0]);
        assert_eq!(name(Arc::new(whole)), "1970-01-01-00-00-00_");
        for (nanos, expected) in [
            (0, "1970-01-01-00-00-00_"),
            (120_000_000, "1970-01-01-00-00-00_12"),
            (123_456_000, "1970-01-01-00-00-00_123456"),
            (1_000, "1970-01-01-00-00-00_000001"),
            (1, "1970-01-01-00-00-00_000000001"),
            (-100_000_000, "1969-12-31-23-59-59_9"),
            (-1_000, "1969-12-31-23-59-59_999999"),
            (1_748_662_955_428_099_988, "2025-05-31-03-42-35_428099988"),
            (1_748_662_955_000_099_988, "2025-05-31-03-42-35_000099988"),
        ] {
            let array = TimestampNanosecondArray::from(vec![nanos]);
            assert_eq!(name(Arc::new(array)), expected);
        }
    }

    #[test]
    fn dates_of_every_kind_of_year() {
        assert_eq!(date(0).unwrap(), "1970-01-01");
        assert_eq!(date(11_016).unwrap(), "2000-02-29");
        assert_eq!(date(11_017).unwrap(), "2000-03-01");
        assert_eq!(date(-25_509).unwrap(), "1900-02-28");
        assert_eq!(date(-25_508).unwrap(), "1900-03-01");
        assert_eq!(date(2_932_896).unwrap(), "9999-12-31");
        assert!(date(2_932_897).is_err());
    }

    #[test]
    fn a_partition_by_a_float_is_refused() {
        assert!(partition_text(&Float32Array::from(vec![5.73]), 0).is_err());
    }
}
