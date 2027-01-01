// SPDX-License-Identifier: Apache-2.0
//! The mark of a push-ingest stream in the commit that holds its rows
//! (design `0.4-push-ingest` §4, §5): the stream's id, the offset the writer
//! expects the table to hold and the offset this commit moves it to. A commit
//! shared by several streams holds one mark of each ([`IngestMarks`]). They
//! travel as one write option, on the route of the idempotency key; a table
//! writes them only when it declares
//! [`TableCapabilities::ingest_marks`](super::TableCapabilities::ingest_marks).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use krishiv_common::error::{
    InternalError, KrishivError, KrishivIngestFenced, KrishivIngestStreamId,
};

/// The write option that carries the [`IngestMarks`] of a write.
pub const INGEST_MARK_OPTION: &str = "krishiv.write.ingestMark";

/// The longest stream id, in characters.
pub const MAX_STREAM_ID: usize = 64;

/// The mark one commit moves: written only when the table still holds
/// `expected` for the stream.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct IngestMark {
    stream: String,
    expected: Option<i64>,
    offset: i64,
}

impl IngestMark {
    /// The mark that moves `stream` from `expected` (`None`: the table holds
    /// none yet) to `offset`.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_STREAM_ID` for an id [`check_stream_id`] refuses;
    /// `INTERNAL_ERROR` for a negative offset or one that does not move
    /// forward: callers check the client's offsets first.
    pub fn new(
        stream: impl Into<String>,
        expected: Option<i64>,
        offset: i64,
    ) -> Result<Self, KrishivError> {
        let stream = stream.into();
        check_stream_id(&stream)?;
        if offset < 0 || expected.is_some_and(|e| e < 0 || e >= offset) {
            return Err(malformed(&format!(
                "offset {offset} does not follow {expected:?}"
            )));
        }
        Ok(Self {
            stream,
            expected,
            offset,
        })
    }

    /// The stream's id.
    #[must_use]
    pub fn stream(&self) -> &str {
        &self.stream
    }

    /// The offset the table must hold for the commit to go in.
    #[must_use]
    pub fn expected(&self) -> Option<i64> {
        self.expected
    }

    /// The offset the commit writes.
    #[must_use]
    pub fn offset(&self) -> i64 {
        self.offset
    }

    /// Reads what [`fmt::Display`] writes.
    fn parse(value: &str) -> Result<Self, KrishivError> {
        let mut parts = value.split(':');
        let (Some(stream), Some(expected), Some(offset), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(malformed("it is not <stream>:<expected>:<offset>"));
        };
        let number = |text: &str| {
            text.parse::<i64>()
                .map_err(|_| malformed("an offset is not a 64-bit integer"))
        };
        let expected = if expected.is_empty() {
            None
        } else {
            Some(number(expected)?)
        };
        Self::new(stream, expected, number(offset)?)
    }

    /// Passes when `held`, the mark `table` holds for the stream at the
    /// commit's base, is the expected one.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_FENCED` when another call moved it. The caller first
    /// looks for its own write id: its own late commit moves the mark too.
    pub fn check(&self, held: Option<i64>, table: &str) -> Result<(), KrishivError> {
        if held == self.expected {
            return Ok(());
        }
        Err(KrishivIngestFenced {
            stream_id: self.stream.clone(),
            table_name: table.to_owned(),
            expected: shown(self.expected),
            found: shown(held),
        }
        .into())
    }
}

/// `<stream>:<expected, empty for none>:<offset>`; an id holds no colon.
impl fmt::Display for IngestMark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:", self.stream)?;
        if let Some(expected) = self.expected {
            write!(f, "{expected}")?;
        }
        write!(f, ":{}", self.offset)
    }
}

/// The marks one commit moves, at most one of each stream; empty for every
/// write that is no push ingest.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IngestMarks(Vec<IngestMark>);

impl IngestMarks {
    /// The `marks` of one commit, in the order given.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for two marks of one stream: only one of them could
    /// be the stream's offset after the commit.
    pub fn new(marks: Vec<IngestMark>) -> Result<Self, KrishivError> {
        let mut streams = BTreeSet::new();
        if !marks.iter().all(|m| streams.insert(m.stream())) {
            return Err(malformed("it names a stream twice"));
        }
        Ok(Self(marks))
    }

    /// The marks among write `options` (key matched ASCII
    /// case-insensitively); none without the option.
    ///
    /// # Errors
    /// `KRISHIV_INGEST_STREAM_ID` or `INTERNAL_ERROR` for a value that is no
    /// list of marks: a mark is never ignored, or rows would be committed
    /// without it.
    pub fn from_options(options: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        let mut given = options
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(INGEST_MARK_OPTION));
        let Some((_, value)) = given.next() else {
            return Ok(Self::default());
        };
        if given.next().is_some() {
            return Err(malformed("the option is given twice"));
        }
        Self::new(
            value
                .split(',')
                .map(IngestMark::parse)
                .collect::<Result<_, _>>()?,
        )
    }

    /// Whether the write moves no mark.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The marks.
    pub fn iter(&self) -> std::slice::Iter<'_, IngestMark> {
        self.0.iter()
    }
}

impl<'a> IntoIterator for &'a IngestMarks {
    type Item = &'a IngestMark;
    type IntoIter = std::slice::Iter<'a, IngestMark>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// The marks with a comma between them; an id holds no comma.
impl fmt::Display for IngestMarks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, mark) in self.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            mark.fmt(f)?;
        }
        Ok(())
    }
}

/// Passes for a stream id: 1 to [`MAX_STREAM_ID`] of `A-Z a-z 0-9 _ -`.
///
/// # Errors
/// `KRISHIV_INGEST_STREAM_ID`. The id itself is not repeated in the message:
/// it is unchecked text of the client.
pub fn check_stream_id(id: &str) -> Result<(), KrishivError> {
    let allowed = |b: u8| b.is_ascii_alphanumeric() || b == b'_' || b == b'-';
    if id.is_empty() || id.len() > MAX_STREAM_ID || !id.bytes().all(allowed) {
        return Err(KrishivIngestStreamId {
            max_length: MAX_STREAM_ID.to_string(),
        }
        .into());
    }
    Ok(())
}

/// An offset as the ingest errors print it.
#[must_use]
pub fn shown(offset: Option<i64>) -> String {
    offset.map_or_else(|| "none".to_owned(), |o| o.to_string())
}

fn malformed(why: &str) -> KrishivError {
    InternalError {
        message: format!("The ingest mark of a write is malformed: {why}."),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn options(value: &str) -> BTreeMap<String, String> {
        BTreeMap::from([(INGEST_MARK_OPTION.to_ascii_lowercase(), value.to_owned())])
    }

    #[test]
    fn a_mark_survives_the_option_round_trip() {
        for expected in [None, Some(0), Some(41)] {
            let mark = IngestMark::new("orders-3_a", expected, 42).unwrap();
            let marks = IngestMarks::new(vec![mark]).unwrap();
            let read = IngestMarks::from_options(&options(&marks.to_string())).unwrap();
            assert_eq!(read, marks);
        }
        assert!(
            IngestMarks::from_options(&BTreeMap::new())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_shared_commit_carries_one_mark_of_each_stream() {
        let mark = |stream, expected| IngestMark::new(stream, expected, 42).unwrap();
        let marks = IngestMarks::new(vec![mark("b", Some(3)), mark("a", None)]).unwrap();
        assert_eq!(marks.to_string(), "b:3:42,a::42");
        let read = IngestMarks::from_options(&options("b:3:42,a::42")).unwrap();
        assert_eq!(read, marks);
        assert!(IngestMarks::new(vec![mark("a", Some(3)), mark("a", None)]).is_err());
    }

    #[test]
    fn a_malformed_mark_is_an_error_not_a_missing_one() {
        let twice = [INGEST_MARK_OPTION, &INGEST_MARK_OPTION.to_uppercase()]
            .map(|k| (k.to_owned(), "a::1".to_owned()));
        assert!(IngestMarks::from_options(&BTreeMap::from(twice)).is_err());
        for bad in [
            "",
            "a",
            "a:1",
            "a:1:2:3",
            "a:x:2",
            "a::",
            "a:5:5",
            "a:5:4",
            "a::-1",
            "a:-2:1",
            "a::1,",
            ",a::1",
            "a::1,a:1:2",
        ] {
            assert!(IngestMarks::from_options(&options(bad)).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn stream_ids_are_short_and_plain() {
        assert!(check_stream_id(&"a".repeat(MAX_STREAM_ID)).is_ok());
        for bad in ["", "a b", "a:b", "a/b", "é", &"a".repeat(MAX_STREAM_ID + 1)] {
            let error = check_stream_id(bad).unwrap_err();
            assert_eq!(
                error.error_class(),
                ErrorClass::KrishivIngestStreamId,
                "{bad:?}"
            );
        }
    }

    #[test]
    fn only_the_expected_mark_passes() {
        let mark = IngestMark::new("s", Some(7), 9).unwrap();
        assert!(mark.check(Some(7), "t").is_ok());
        for held in [None, Some(6), Some(9)] {
            let error = mark.check(held, "t").unwrap_err();
            assert_eq!(error.error_class(), ErrorClass::KrishivIngestFenced);
        }
        let first = IngestMark::new("s", None, 0).unwrap();
        assert!(first.check(None, "t").is_ok());
        assert!(first.check(Some(0), "t").is_err());
    }
}
