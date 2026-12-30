// SPDX-License-Identifier: Apache-2.0
//! Tests of the type mapping.

use super::*;
use crate::clock::SparkLine;

/// The type modifier the server stores for `numeric(precision, scale)`.
fn modifier(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | (scale & 0x7ff)) + HEADER
}

#[test]
fn numeric_precision_and_scale_follow_spark() {
    let numeric = |m, in_array| Decoder::of(oid::NUMERIC, m, in_array).arrow_type(false);
    let is = DataType::Decimal128;
    assert_eq!(numeric(-1, false), is(38, 18));
    assert_eq!(numeric(modifier(10, 2), false), is(10, 2));
    assert_eq!(numeric(modifier(50, 10), false), is(38, 0));
    assert_eq!(numeric(modifier(50, 10), true), is(38, 10));
    assert_eq!(numeric(modifier(40, 30), false), is(38, 28));
    assert_eq!(numeric(modifier(3, 5), false), is(5, 5));
}

#[test]
fn bit_is_a_boolean_only_for_one_bit() {
    assert_eq!(Decoder::of(oid::BIT, 1, false), Decoder::OneBit);
    assert_eq!(Decoder::of(oid::BIT, 4, false), Decoder::Bits);
}

#[test]
fn unknown_types_are_read_as_the_servers_text() {
    // `interval` and `money`.
    for type_oid in [1186, 790, 1_000_000] {
        let decoder = Decoder::of(type_oid, -1, false);
        assert_eq!(decoder, Decoder::ServerText);
        assert_eq!(decoder.arrow_type(false), DataType::Utf8View);
    }
}

#[test]
fn which_types_each_line_reads_as_timestamp_ntz() {
    use SparkLine::{V3, V4};
    for (type_oid, on_v3, on_v4) in [
        (oid::TIMESTAMP, true, true),
        (oid::TIMESTAMPTZ, true, false),
        (oid::TIME, false, true),
        (oid::TIMETZ, false, false),
    ] {
        let decoder = Decoder::of(type_oid, -1, false);
        assert_eq!(decoder.is_ntz(true, V3, false), on_v3, "{type_oid}");
        assert_eq!(decoder.is_ntz(true, V4, false), on_v4, "{type_oid}");
        assert!(!decoder.is_ntz(true, V3, true), "{type_oid}");
        assert!(!decoder.is_ntz(false, V3, false), "{type_oid}");
        assert!(!decoder.is_ntz(false, V4, false), "{type_oid}");
    }
}

#[test]
fn a_bit_without_a_length_is_bytes() {
    assert_eq!(Decoder::of(oid::BIT, -1, false), Decoder::Bits);
}

#[test]
fn a_char_is_read_as_the_server_writes_it() {
    assert_eq!(Decoder::of(18, -1, false), Decoder::ServerText);
}
