// SPDX-License-Identifier: Apache-2.0
//! The options of a write, as Spark's `JdbcOptionsInWrite`.

use std::collections::BTreeMap;

use crate::options::{OptionError, Options, Release, Source, boolean, int};

/// The isolation level of the transactions rows are written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Isolation {
    /// No transaction: each insert stands on its own.
    None,
    /// The default.
    #[default]
    ReadUncommitted,
    /// `READ_COMMITTED`.
    ReadCommitted,
    /// `REPEATABLE_READ`.
    RepeatableRead,
    /// `SERIALIZABLE`.
    Serializable,
}

impl Isolation {
    fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "NONE" => Self::None,
            "READ_UNCOMMITTED" => Self::ReadUncommitted,
            "READ_COMMITTED" => Self::ReadCommitted,
            "REPEATABLE_READ" => Self::RepeatableRead,
            "SERIALIZABLE" => Self::Serializable,
            _ => return None,
        })
    }

    /// The statement that opens a transaction, or nothing when none is wanted.
    #[must_use]
    pub fn begin_text(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::ReadUncommitted => Some("BEGIN ISOLATION LEVEL READ UNCOMMITTED"),
            Self::ReadCommitted => Some("BEGIN ISOLATION LEVEL READ COMMITTED"),
            Self::RepeatableRead => Some("BEGIN ISOLATION LEVEL REPEATABLE READ"),
            Self::Serializable => Some("BEGIN ISOLATION LEVEL SERIALIZABLE"),
        }
    }
}

/// Why the options of a write are refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WriteOptionError {
    /// An option that a read refuses too.
    #[error(transparent)]
    Option(#[from] OptionError),
    /// `query` in place of `dbtable`.
    #[error(
        "requirement failed: Option 'dbtable' is required. Option 'query' is not applicable while writing."
    )]
    Query,
    /// A `numPartitions` below one. Spark finds it only after it has emptied or made the table.
    #[error(
        "Invalid value `{0}` for parameter `numPartitions` in table writing via JDBC. The minimum value is 1."
    )]
    NumPartitions(i32),
}

/// The checked options of one write.
#[derive(Debug)]
pub struct WriteOptions {
    /// What a read checks as well: the URL, the session's settings.
    pub common: Options,
    /// `dbtable`, trimmed.
    pub table: String,
    /// `truncate`: empty an overwritten table instead of dropping it.
    pub truncate: bool,
    /// `cascadeTruncate`, when given.
    pub cascade_truncate: Option<bool>,
    /// `batchsize`: the most rows of one insert.
    pub batch_size: usize,
    /// `isolationLevel`.
    pub isolation: Isolation,
    /// `createTableOptions`, the text after the column list.
    pub create_table_options: String,
    /// `createTableColumnTypes`, as written.
    pub create_table_column_types: Option<String>,
    /// `tableComment`; empty for none.
    pub table_comment: String,
}

impl WriteOptions {
    /// Checks the options of a write.
    ///
    /// # Errors
    /// [`WriteOptionError`]: what a read refuses comes first, in Spark's order.
    pub fn parse<'a>(
        given: impl IntoIterator<Item = (&'a str, &'a str)>,
        release: Release,
    ) -> Result<Self, WriteOptionError> {
        let given: BTreeMap<String, &str> = given
            .into_iter()
            .map(|(name, value)| (name.to_lowercase(), value))
            .collect();
        let common = Options::parse(given.iter().map(|(k, v)| (k.as_str(), *v)), release)?;
        let Source::Table(table) = &common.source else {
            return Err(WriteOptionError::Query);
        };
        let table = table.clone();
        if let Some(count) = common.num_partitions.filter(|count| *count < 1) {
            return Err(WriteOptionError::NumPartitions(count));
        }
        let get = |name: &str| given.get(name).copied();
        let batch_size = get("batchsize").map_or(Ok(1000), int)?;
        let isolation = match get("isolationlevel") {
            Some(level) => {
                Isolation::parse(level).ok_or_else(|| OptionError::Isolation(level.to_owned()))?
            }
            None => Isolation::default(),
        };
        Ok(Self {
            table,
            truncate: get("truncate").map_or(Ok(false), boolean)?,
            cascade_truncate: get("cascadetruncate").map(boolean).transpose()?,
            batch_size: usize::try_from(batch_size)
                .map_err(|_| OptionError::BatchSize(batch_size))?,
            isolation,
            create_table_options: get("createtableoptions").unwrap_or_default().to_owned(),
            create_table_column_types: get("createtablecolumntypes").map(str::to_owned),
            table_comment: get("tablecomment").unwrap_or_default().to_owned(),
            common,
        })
    }
}

#[cfg(test)]
#[path = "options_tests.rs"]
mod tests;
