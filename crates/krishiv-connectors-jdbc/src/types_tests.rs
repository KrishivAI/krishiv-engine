// SPDX-License-Identifier: Apache-2.0
//! Tests of the type mapping.

use super::*;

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
        assert_eq!(decoder.arrow_type(false), DataType::Utf8);
    }
}

#[test]
fn only_zoneless_types_can_be_timestamp_ntz() {
    let utc = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let ntz = DataType::Timestamp(TimeUnit::Microsecond, None);
    for type_oid in [oid::TIMESTAMP, oid::TIME] {
        let decoder = Decoder::of(type_oid, -1, false);
        assert_eq!(decoder.arrow_type(false), utc);
        assert_eq!(decoder.arrow_type(true), ntz);
    }
    for type_oid in [oid::TIMESTAMPTZ, oid::TIMETZ] {
        assert_eq!(Decoder::of(type_oid, -1, false).arrow_type(true), utc);
    }
}
