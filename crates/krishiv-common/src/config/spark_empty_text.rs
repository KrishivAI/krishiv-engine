// SPDX-License-Identifier: Apache-2.0
//! What `${key}` raises in SQL text when `key` is unset and Spark registers a SQL entry for it (ADR 0008).
//!
//! Spark's `VariableSubstitution` reads a key through `SQLConf.getConfString(key, "")`, which, for an unset key
//! with a registered entry, runs the entry's converter on the empty text (v4.3.0 `SQLConf.scala:9842-9857`): a
//! typed entry refuses it (`${spark.sql.shuffle.partitions}` is `INVALID_CONF_VALUE.TYPE_MISMATCH`, Spark 3.5.7
//! and 4.3.0 runs), a text entry takes it and `${key}` reads nothing. A fallback entry reads its parent first
//! ([`super::SparkDefault::Fallback`]); this table holds the refusal of the entry itself. It is generated, with
//! the defaults table, by `tests/scripts/gen_spark_sql_defaults.py` (`spark_empty_text_table.rs`).
//!
//! Spark 3.5 raises a classless `IllegalArgumentException` where 4.x raises `INVALID_CONF_VALUE`; Krishiv raises
//! the 4.x class under every profile where the default profile's release refuses the key too (a known difference).

use crate::error::{
    InternalError, InvalidConfValueOutOfRangeOfOptions, InvalidConfValueRequirement,
    InvalidConfValueTimeZone, InvalidConfValueTypeMismatch, KrishivError,
};

mod table {
    use super::EmptyRefusal;
    include!("spark_empty_text_table.rs");
}
use table::{SPARK_EMPTY_TEXT, SPARK_EMPTY_TEXT_BEFORE};

/// How a Spark SQL entry's converter refuses the empty text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyRefusal {
    /// `INVALID_CONF_VALUE.TYPE_MISMATCH`, with Spark's type name (`int`, `boolean`, ...).
    TypeMismatch(&'static str),
    /// `INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS`, with Spark's option list as it prints it.
    OutOfRangeOfOptions(&'static str),
    /// `INVALID_CONF_VALUE.REQUIREMENT`, with the entry's requirement text.
    Requirement(&'static str),
    /// `INVALID_CONF_VALUE.TIME_ZONE`.
    TimeZone,
    /// A JVM exception without an error class (a `NumberFormatException` of a proto-backed entry): its message.
    Unclassed(&'static str),
}

impl EmptyRefusal {
    /// Spark's error for `${key}` with `key` unset. A classless one is `INTERNAL_ERROR` with Spark's text, as
    /// for Krishiv's other classless Spark errors.
    #[must_use]
    pub fn error(self, key: &str) -> KrishivError {
        let conf_name = key.to_owned();
        let conf_value = String::new();
        match self {
            Self::TypeMismatch(conf_type) => InvalidConfValueTypeMismatch {
                conf_value,
                conf_name,
                conf_type: conf_type.to_owned(),
            }
            .into(),
            Self::OutOfRangeOfOptions(options) => InvalidConfValueOutOfRangeOfOptions {
                conf_value,
                conf_name,
                conf_options: options.to_owned(),
            }
            .into(),
            Self::Requirement(requirement) => InvalidConfValueRequirement {
                conf_value,
                conf_name,
                conf_requirement: requirement.to_owned(),
            }
            .into(),
            Self::TimeZone => InvalidConfValueTimeZone {
                conf_name,
                conf_value,
            }
            .into(),
            Self::Unclassed(message) => InternalError {
                message: message.to_owned(),
            }
            .into(),
        }
    }
}

/// How the SQL entry `key` of the Spark release line `line` (`"3.5"` to `"4.3"`; any other line reads 4.3's)
/// refuses the empty text, or `None` when it takes it or no entry of that release has the key.
///
/// ```
/// use krishiv_common::config::{EmptyRefusal, spark_empty_text};
/// assert_eq!(
///     spark_empty_text("4.3", "spark.sql.shuffle.partitions"),
///     Some(EmptyRefusal::TypeMismatch("int"))
/// );
/// assert_eq!(spark_empty_text("4.3", "spark.sql.no.such.key"), None);
/// ```
#[must_use]
pub fn spark_empty_text(line: &str, key: &str) -> Option<EmptyRefusal> {
    if let Ok(i) = SPARK_EMPTY_TEXT_BEFORE.binary_search_by(|(l, k, _)| (*l, *k).cmp(&(line, key)))
    {
        return SPARK_EMPTY_TEXT_BEFORE[i].2;
    }
    super::spark_default(line, key)?;
    let i = SPARK_EMPTY_TEXT
        .binary_search_by(|(k, _)| (*k).cmp(key))
        .ok()?;
    Some(SPARK_EMPTY_TEXT[i].1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tables_are_sorted_and_unique() {
        assert!(SPARK_EMPTY_TEXT.len() > 500);
        assert!(SPARK_EMPTY_TEXT.windows(2).all(|w| w[0].0 < w[1].0));
        assert!(
            SPARK_EMPTY_TEXT_BEFORE
                .windows(2)
                .all(|w| (w[0].0, w[0].1) < (w[1].0, w[1].1))
        );
    }

    /// Spark 4.3.0 and 3.5.7 runs (2026-12-07): `SELECT '${key}'` of these keys unset.
    #[test]
    fn the_refusals_of_the_oracle_run() {
        for line in ["3.5", "4.3"] {
            assert_eq!(
                spark_empty_text(line, "spark.sql.ansi.enabled"),
                Some(EmptyRefusal::TypeMismatch("boolean"))
            );
            assert_eq!(
                spark_empty_text(line, "spark.sql.session.timeZone"),
                Some(EmptyRefusal::TimeZone)
            );
        }
        assert_eq!(
            spark_empty_text("4.3", "spark.sql.parquet.compression.codec"),
            Some(EmptyRefusal::OutOfRangeOfOptions(
                "brotli, uncompressed, lzo, snappy, lz4_raw, none, zstd, lz4, gzip"
            ))
        );
        let e = EmptyRefusal::TypeMismatch("int").error("spark.sql.shuffle.partitions");
        assert_eq!(
            e.to_string(),
            "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '' in the config \"spark.sql.shuffle.partitions\" is \
             invalid. It should be a/an 'int' value. SQLSTATE: 22022"
        );
    }

    #[test]
    fn each_refusal_is_its_own_spark_error() {
        for (refusal, class) in [
            (
                EmptyRefusal::OutOfRangeOfOptions("a, b"),
                "INVALID_CONF_VALUE.OUT_OF_RANGE_OF_OPTIONS",
            ),
            (
                EmptyRefusal::Requirement("must be positive"),
                "INVALID_CONF_VALUE.REQUIREMENT",
            ),
            (EmptyRefusal::TimeZone, "INVALID_CONF_VALUE.TIME_ZONE"),
            (
                EmptyRefusal::Unclassed("For input string"),
                "INTERNAL_ERROR",
            ),
        ] {
            let text = refusal.error("spark.sql.x").to_string();
            assert!(text.starts_with(&format!("[{class}]")), "{text}");
        }
    }
}
