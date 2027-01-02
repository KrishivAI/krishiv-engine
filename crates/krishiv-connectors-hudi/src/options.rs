// SPDX-License-Identifier: Apache-2.0
//! The read options of a Hudi table, by the names Hudi's Spark data source gives them.

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivError, KrishivInvalidFormatOptionValue};
use krishiv_common::secret::OptionValue;

use crate::error::unsupported;

const QUERY_TYPE: &str = "hoodie.datasource.query.type";
const AS_OF: &str = "as.of.instant";
const BEGIN: &str = "hoodie.datasource.read.begin.instanttime";
const END: &str = "hoodie.datasource.read.end.instanttime";
const INCREMENTAL_FORMAT: &str = "hoodie.datasource.query.incremental.format";

/// The option by which the planner names one of the two reads of a table with log files. No user may set it.
pub(crate) const PART: &str = "krishiv.hudi.part";

/// Settings of Hudi's readers that change how Spark finds files and not what it returns.
const NO_EFFECT: [&str; 4] = [
    "hoodie.metadata.",
    "hoodie.file.index.",
    "hoodie.enable.data.skipping",
    "hoodie.datasource.read.file.index.",
];

/// Which rows of a table to read.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum HudiQuery {
    /// The table as it is now.
    #[default]
    Snapshot,
    /// The table as it was at an instant.
    AsOf(String),
    /// The base files only: a merge-on-read table without the changes its log files hold.
    ReadOptimized,
    /// The rows written after `begin` and up to `end` (now when `None`).
    Incremental {
        /// The instant after which the rows were written.
        begin: String,
        /// The last instant.
        end: Option<String>,
    },
}

/// The read options of a Hudi table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HudiReadOptions {
    /// Which rows to read.
    pub query: HudiQuery,
}

impl HudiReadOptions {
    /// The options among `options`, whose keys match in any case. Keys that are not Hudi's are left to the
    /// caller.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value that is not valid or comes from a secret,
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a Hudi option that would change the result and is not supported.
    pub fn parse(options: &BTreeMap<String, OptionValue>) -> Result<Self, KrishivError> {
        let mut kind = None;
        let (mut as_of, mut begin, mut end) = (None, None, None);
        for (key, value) in options {
            let key = key.to_ascii_lowercase();
            if key == PART {
                return Err(invalid(&key, "...", "it is reserved"));
            }
            if key != AS_OF && !key.starts_with("hoodie.") {
                continue;
            }
            let Some(text) = value.as_plain() else {
                return Err(invalid(&key, "<redacted>", "it may not come from a secret"));
            };
            let text = text.trim().to_owned();
            match key.as_str() {
                QUERY_TYPE => kind = Some(text),
                AS_OF => as_of = Some(instant(&key, text)?),
                BEGIN => begin = Some(window_bound(&key, text)?),
                END => end = Some(window_bound(&key, text)?),
                INCREMENTAL_FORMAT if text.eq_ignore_ascii_case("latest_state") => {}
                INCREMENTAL_FORMAT => {
                    return Err(unsupported(format!(
                        "a Hudi incremental read in the {text} format"
                    )));
                }
                _ if no_effect(&key) => {}
                _ => return Err(unsupported(format!("the Hudi read option {key}"))),
            }
        }
        let query = match kind.as_deref().unwrap_or("snapshot") {
            "snapshot" => match as_of {
                Some(at) => HudiQuery::AsOf(at),
                None => HudiQuery::Snapshot,
            },
            "read_optimized" if as_of.is_some() => {
                return Err(unsupported(format!(
                    "{AS_OF} on a read_optimized Hudi read"
                )));
            }
            "read_optimized" => HudiQuery::ReadOptimized,
            "incremental" => HudiQuery::Incremental {
                begin: begin.ok_or_else(|| {
                    invalid(QUERY_TYPE, "incremental", &format!("it needs {BEGIN}"))
                })?,
                end,
            },
            other => {
                return Err(invalid(
                    QUERY_TYPE,
                    other,
                    "expected snapshot, read_optimized or incremental",
                ));
            }
        };
        Ok(Self { query })
    }
}

/// `text` when it looks like an instant or a date: what the timeline then compares it with is the library's
/// to parse.
fn instant(key: &str, text: String) -> Result<String, KrishivError> {
    if text.len() >= 8 && text.starts_with(|c: char| c.is_ascii_digit()) {
        Ok(text)
    } else {
        Err(invalid(
            key,
            &text,
            "expected an instant (yyyyMMddHHmmssSSS), a timestamp or a date",
        ))
    }
}

/// A bound of an incremental window. It is compared as text with instant times (those of archived commits
/// among them), which holds for a time written as Hudi writes it and for zero, before every commit.
fn window_bound(key: &str, text: String) -> Result<String, KrishivError> {
    let digits = !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit());
    if digits && (matches!(text.len(), 14 | 17) || text.bytes().all(|b| b == b'0')) {
        Ok(text)
    } else {
        Err(invalid(
            key,
            &text,
            "expected an instant time (yyyyMMddHHmmss or yyyyMMddHHmmssSSS) or 0",
        ))
    }
}

/// Whether `key` changes nothing here: a name of [`NO_EFFECT`], or one under a namespace of it (ending in a
/// dot).
fn no_effect(key: &str) -> bool {
    NO_EFFECT
        .iter()
        .any(|p| key == *p || (p.ends_with('.') && key.starts_with(p)))
}

pub(crate) fn invalid(key: &str, value: &str, reason: &str) -> KrishivError {
    KrishivInvalidFormatOptionValue {
        value: format!("'{value}'"),
        option: format!("\"{key}\""),
        format: "\"hudi\"".to_owned(),
        reason: reason.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;

    use super::*;

    fn parse(options: &[(&str, &str)]) -> Result<HudiQuery, KrishivError> {
        let options = options
            .iter()
            .map(|(k, v)| ((*k).to_owned(), OptionValue::Plain((*v).to_owned())))
            .collect();
        HudiReadOptions::parse(&options).map(|o| o.query)
    }

    #[test]
    fn the_query_type_picks_the_rows() {
        assert_eq!(parse(&[]).unwrap(), HudiQuery::Snapshot);
        assert_eq!(
            parse(&[("As.Of.Instant", "2026-12-01")]).unwrap(),
            HudiQuery::AsOf("2026-12-01".into())
        );
        assert_eq!(
            parse(&[(QUERY_TYPE, "read_optimized"), ("mergeSchema", "true")]).unwrap(),
            HudiQuery::ReadOptimized
        );
        assert_eq!(
            parse(&[
                (QUERY_TYPE, "incremental"),
                (BEGIN, "0"),
                (END, "20261201000000000")
            ])
            .unwrap(),
            HudiQuery::Incremental {
                begin: "0".into(),
                end: Some("20261201000000000".into())
            }
        );
        assert_eq!(
            parse(&[("hoodie.metadata.enable", "false")]).unwrap(),
            HudiQuery::Snapshot
        );
    }

    #[test]
    fn what_would_change_the_result_is_refused() {
        for options in [
            &[("hoodie.schema.on.read.enable", "true")][..],
            &[(INCREMENTAL_FORMAT, "cdc")],
            &[(QUERY_TYPE, "read_optimized"), (AS_OF, "20261201")],
        ] {
            let e = parse(options).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivUnsupportedFeature,
                "{e}"
            );
        }
        for options in [
            &[(QUERY_TYPE, "incremental")][..],
            &[(QUERY_TYPE, "all")],
            &[(AS_OF, "yesterday")],
            &[(PART, "versions")],
        ] {
            let e = parse(options).unwrap_err();
            assert_eq!(
                e.error_class(),
                ErrorClass::KrishivInvalidFormatOptionValue,
                "{e}"
            );
        }
    }
}
