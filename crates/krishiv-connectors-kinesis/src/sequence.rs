// SPDX-License-Identifier: Apache-2.0
//! Sequence numbers: decimal numbers of up to 129 digits, larger than any integer type, that order the records of a
//! shard.

use std::cmp::Ordering;
use std::fmt;

/// The longest sequence number the Kinesis API allows.
const MAX_DIGITS: usize = 129;

/// A sequence number, ordered by its numeric value.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SequenceNumber(Box<str>);

/// The text is not a decimal number the Kinesis API allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid Kinesis sequence number")]
pub struct InvalidSequenceNumber;

impl SequenceNumber {
    /// Parses what the service returned.
    ///
    /// # Errors
    /// When `text` is not `0` or a decimal number of up to 129 digits without a leading zero.
    pub fn parse(text: &str) -> Result<Self, InvalidSequenceNumber> {
        let valid = !text.is_empty()
            && text.len() <= MAX_DIGITS
            && text.bytes().all(|b| b.is_ascii_digit())
            && (text == "0" || !text.starts_with('0'));
        if valid {
            Ok(Self(text.into()))
        } else {
            Err(InvalidSequenceNumber)
        }
    }

    /// The decimal text, as the API takes it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Ord for SequenceNumber {
    fn cmp(&self, other: &Self) -> Ordering {
        // Without leading zeros the longer number is the larger one.
        (self.0.len(), &self.0).cmp(&(other.0.len(), &other.0))
    }
}

impl PartialOrd for SequenceNumber {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for SequenceNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A place in a shard: a record and, inside a Kinesis Producer Library aggregate, one of its user records.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    /// The Kinesis record.
    pub sequence_number: SequenceNumber,
    /// The user record in the aggregate, from 0; 0 for a record that is not aggregated.
    pub sub_sequence_number: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(s: &str) -> SequenceNumber {
        SequenceNumber::parse(s).unwrap()
    }

    #[test]
    fn order_is_numeric_not_textual() {
        assert!(n("9") < n("10"));
        assert!(n("0") < n("1"));
        let a = n("49590338271490256608559692538361571095921575989136588898");
        let b = n("49590338271490256608559692538361571095921575989136588899");
        assert!(a < b);
        assert_eq!(a.to_string(), a.as_str());
    }

    #[test]
    fn a_position_orders_by_record_then_user_record() {
        let p = |s: &str, sub| Position {
            sequence_number: n(s),
            sub_sequence_number: sub,
        };
        assert!(p("9", 7) < p("10", 0));
        assert!(p("10", 0) < p("10", 1));
    }

    #[test]
    fn only_api_numbers_parse() {
        assert!(SequenceNumber::parse(&"1".repeat(129)).is_ok());
        for bad in [
            "",
            "01",
            "00",
            "-1",
            "+1",
            "1a",
            "LATEST",
            "\u{0661}",
            &"1".repeat(130),
        ] {
            assert_eq!(
                SequenceNumber::parse(bad),
                Err(InvalidSequenceNumber),
                "{bad}"
            );
        }
    }
}
