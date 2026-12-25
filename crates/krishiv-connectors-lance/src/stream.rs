// SPDX-License-Identifier: Apache-2.0
//! Lance tables as sources and sinks of streaming queries.
//!
//! The source reads a table version by version and emits the rows each version appended. The sink
//! commits each epoch as one append that carries the query, the sink and the epoch, so an epoch
//! that is committed again after a failure changes nothing.

mod sink;
mod source;

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivError, UnsupportedFeatureTableOperation};
use krishiv_common::secret::OptionValue;
use lance_file::version::ConcreteFileVersion;
use lance_table_runtime::Table;

pub use sink::LanceStreamSink;
pub use source::LanceStreamSource;

use crate::table::{LanceLocation, LanceRef, invalid, positive};

const STARTING_VERSION: &str = "startingVersion";
const SKIP_CHANGE_COMMITS: &str = "skipChangeCommits";

/// Where a stream over a Lance table starts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LanceStreamStart {
    /// With every row of the table, then what later versions append.
    #[default]
    Snapshot,
    /// With what this version appended. The rows before it are not read.
    Version(u64),
    /// With what is appended after the query starts.
    Latest,
}

/// The options of a stream over a Lance table.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LanceStreamOptions {
    /// `startingVersion`: a version number or `latest`; without it the stream starts with the
    /// rows the table has.
    pub start: LanceStreamStart,
    /// `skipChangeCommits`: versions that delete, update or overwrite rows are skipped whole, also
    /// the rows they insert. Without it such a version fails the query.
    pub skip_change_commits: bool,
}

impl LanceStreamOptions {
    /// The options among `options`, whose keys match in any case. Others are left to the caller.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not valid or comes from a secret.
    pub fn parse(options: &BTreeMap<String, OptionValue>) -> Result<Self, KrishivError> {
        let mut parsed = Self::default();
        for (key, value) in options {
            let start = key.eq_ignore_ascii_case(STARTING_VERSION);
            if !start && !key.eq_ignore_ascii_case(SKIP_CHANGE_COMMITS) {
                continue;
            }
            let Some(text) = value.as_plain() else {
                return Err(invalid(key, "<redacted>", "it may not come from a secret"));
            };
            let word = text.trim();
            if start {
                parsed.start = if word.eq_ignore_ascii_case("latest") {
                    LanceStreamStart::Latest
                } else {
                    LanceStreamStart::Version(positive(STARTING_VERSION, text)?)
                };
            } else {
                parsed.skip_change_commits = if word.eq_ignore_ascii_case("true") {
                    true
                } else if word.eq_ignore_ascii_case("false") {
                    false
                } else {
                    return Err(invalid(SKIP_CHANGE_COMMITS, text, "expected true or false"));
                };
            }
        }
        Ok(parsed)
    }
}

/// The table at `at`, in a file format this crate reads and writes.
async fn open(location: &LanceLocation, at: &LanceRef) -> Result<Table, KrishivError> {
    let table = location.open_ref(at).await?;
    let format = table.manifest().data_storage_format.lance_file_format();
    if format == ConcreteFileVersion::V1 {
        return Err(unsupported(
            &location.name,
            "reading Lance file format 0.1".to_owned(),
        ));
    }
    Ok(table)
}

fn unsupported(table: &str, operation: String) -> KrishivError {
    UnsupportedFeatureTableOperation {
        table_name: table.to_owned(),
        operation,
    }
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(options: &[(&str, &str)]) -> Result<LanceStreamOptions, KrishivError> {
        let plain = |v: &str| OptionValue::Plain(v.to_owned());
        let options = options.iter().map(|(k, v)| ((*k).to_owned(), plain(v)));
        LanceStreamOptions::parse(&options.collect())
    }

    #[test]
    fn options_match_in_any_case_and_leave_others_alone() {
        assert_eq!(
            parse(&[("path", "x")]).unwrap(),
            LanceStreamOptions::default()
        );
        let both = parse(&[("STARTINGVERSION", "7"), ("skipchangecommits", "TRUE")]).unwrap();
        assert_eq!(both.start, LanceStreamStart::Version(7));
        assert!(both.skip_change_commits);
        let latest = parse(&[("startingVersion", "Latest")]).unwrap();
        assert_eq!(latest.start, LanceStreamStart::Latest);
    }

    #[test]
    fn wrong_values_are_refused() {
        for (key, value) in [
            ("startingVersion", "0"),
            ("startingVersion", "-1"),
            ("startingVersion", "earliest"),
            ("skipChangeCommits", "yes"),
        ] {
            let e = parse(&[(key, value)]).unwrap_err();
            assert!(e.to_string().contains(key), "{e}");
        }
    }
}
