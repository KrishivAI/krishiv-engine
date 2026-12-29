// SPDX-License-Identifier: Apache-2.0
//! A position in the server's write-ahead log.

use std::fmt;
use std::str::FromStr;

/// A log sequence number. Its text form, also in files, is Postgres's own: `16/B374D848`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    serde::Serialize,
    serde::Deserialize,
)]
#[serde(into = "String", try_from = "String")]
pub struct Lsn(pub u64);

/// The text is not an LSN.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a Postgres log position: {0:?}")]
pub struct ParseLsnError(String);

impl fmt::Display for Lsn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:X}/{:X}", self.0 >> 32, self.0 & 0xFFFF_FFFF)
    }
}

impl From<Lsn> for String {
    fn from(lsn: Lsn) -> Self {
        lsn.to_string()
    }
}

impl TryFrom<String> for Lsn {
    type Error = ParseLsnError;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        s.parse()
    }
}

impl FromStr for Lsn {
    type Err = ParseLsnError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // `from_str_radix` takes a leading `+`, which Postgres refuses.
        let half = |h: &str| {
            let hex = (1..=8).contains(&h.len()) && h.bytes().all(|b| b.is_ascii_hexdigit());
            hex.then(|| u64::from_str_radix(h, 16).ok()).flatten()
        };
        s.split_once('/')
            .and_then(|(hi, lo)| Some(Self(half(hi)? << 32 | half(lo)?)))
            .ok_or_else(|| ParseLsnError(s.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_form_round_trips() {
        for (text, value) in [
            ("0/0", 0),
            ("0/153F498", 0x0153_F498),
            ("16/B374D848", 0x16_B374_D848),
            ("FFFFFFFF/FFFFFFFF", u64::MAX),
        ] {
            assert_eq!(text.parse(), Ok(Lsn(value)));
            assert_eq!(Lsn(value).to_string(), text);
        }
    }

    #[test]
    fn refuses_what_postgres_refuses() {
        for text in [
            "",
            "/",
            "0",
            "0/",
            "/0",
            "+1/0",
            "0/123456789",
            "g/0",
            "0/0/0",
            " 0/0",
        ] {
            assert!(text.parse::<Lsn>().is_err(), "{text:?}");
        }
    }
}
