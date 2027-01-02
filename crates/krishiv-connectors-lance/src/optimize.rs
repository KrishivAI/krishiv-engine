// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE`: small fragments, and fragments with many deleted rows, are written again as fewer
//! larger ones, in one new version.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{KrishivConcurrentCommit, KrishivError};
use lance_table_runtime::Table;
use lance_table_runtime::optimize::{CompactionMetrics, CompactionOptions, compact_files};

use crate::error::{from_lance, internal};
use crate::sink::lost;
use crate::table::{invalid, positive};
use crate::target::WritableLanceTable;

/// The options of `OPTIMIZE`, by lance-spark's names. One that is not given comes from the table's
/// `lance.compaction.*` configuration, then from Lance's default.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LanceOptimizeOptions {
    target_rows_per_fragment: Option<usize>,
    max_rows_per_group: Option<usize>,
    max_bytes_per_file: Option<usize>,
    materialize_deletions: Option<bool>,
    materialize_deletions_threshold: Option<f32>,
    num_threads: Option<usize>,
    batch_size: Option<usize>,
}

impl LanceOptimizeOptions {
    /// Reads `options`, whose names match in any case.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` for a value out of range, and for a name that is not
    /// an option: lance-spark ignores those, so a misspelt limit would go unnoticed.
    pub fn parse(options: &BTreeMap<String, String>) -> Result<Self, KrishivError> {
        let mut read = Self::default();
        for (key, text) in options {
            let key = key.to_ascii_lowercase();
            match key.as_str() {
                "target_rows_per_fragment" => {
                    read.target_rows_per_fragment = Some(positive(&key, text)?);
                }
                "max_rows_per_group" => read.max_rows_per_group = Some(positive(&key, text)?),
                "max_bytes_per_file" => read.max_bytes_per_file = Some(positive(&key, text)?),
                "materialize_deletions" => read.materialize_deletions = Some(flag(&key, text)?),
                "materialize_deletions_threshold" => {
                    let share = text.trim().parse().ok().filter(|t| (0.0..=1.0).contains(t));
                    read.materialize_deletions_threshold = Some(
                        share
                            .ok_or_else(|| invalid(&key, text, "expected a number from 0 to 1"))?,
                    );
                }
                "num_threads" => read.num_threads = Some(positive(&key, text)?),
                "batch_size" => read.batch_size = Some(positive(&key, text)?),
                _ => return Err(invalid(&key, text, "OPTIMIZE has no such option")),
            }
        }
        Ok(read)
    }

    fn over(&self, table: &Table) -> lance_core::Result<CompactionOptions> {
        let mut to = CompactionOptions::from_dataset_config(&table.manifest().config)?;
        if let Some(rows) = self.target_rows_per_fragment {
            to.target_rows_per_fragment = rows;
        }
        if let Some(rows) = self.max_rows_per_group {
            to.max_rows_per_group = rows;
        }
        if let Some(materialize) = self.materialize_deletions {
            to.materialize_deletions = materialize;
        }
        if let Some(share) = self.materialize_deletions_threshold {
            to.materialize_deletions_threshold = share;
        }
        to.max_bytes_per_file = self.max_bytes_per_file.or(to.max_bytes_per_file);
        to.num_threads = self.num_threads.or(to.num_threads);
        to.batch_size = self.batch_size.or(to.batch_size);
        Ok(to)
    }
}

/// `text` as a boolean.
pub(crate) fn flag(key: &str, text: &str) -> Result<bool, KrishivError> {
    match text.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(invalid(key, text, "expected true or false")),
    }
}

/// What `OPTIMIZE` did: its result row, in lance-spark's column order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LanceOptimizeMetrics {
    /// Fragments written again.
    pub fragments_removed: u64,
    /// Fragments that replace them.
    pub fragments_added: u64,
    /// Data and deletion files the new version no longer has. `VACUUM` deletes them later.
    pub files_removed: u64,
    /// Data files written.
    pub files_added: u64,
}

impl From<CompactionMetrics> for LanceOptimizeMetrics {
    fn from(from: CompactionMetrics) -> Self {
        Self {
            fragments_removed: from.fragments_removed as u64,
            fragments_added: from.fragments_added as u64,
            files_removed: from.files_removed as u64,
            files_added: from.files_added as u64,
        }
    }
}

impl WritableLanceTable {
    /// Writes small fragments again as larger ones. A table with nothing to do keeps its version.
    ///
    /// A fragment that an index covers is left as it is: moving its rows needs the index rewritten,
    /// and Lance's index code is not in this build.
    ///
    /// # Errors
    /// `KRISHIV_CONCURRENT_COMMIT` when another commit took the same rows first,
    /// `INTERNAL_ERROR` for a table opened at a version, tag or branch (the caller refuses those),
    /// and the errors of reading and writing the table.
    pub async fn optimize(
        &self,
        options: &LanceOptimizeOptions,
    ) -> Result<LanceOptimizeMetrics, KrishivError> {
        let (table, name) = self.newest()?;
        let options = options.over(&table).map_err(|e| from_lance(&e, name))?;
        let read_version = table.manifest().version;
        let mut table = Table::clone(&table);
        let done = self
            .handle
            .spawn(async move { compact_files(&mut table, options).await })
            .await
            .map_err(|e| internal(&format!("the Lance OPTIMIZE task stopped: {e}")))?;
        match done {
            Ok(metrics) => Ok(metrics.into()),
            Err(error) => Err(match lost(&error, read_version) {
                Some(version) => KrishivConcurrentCommit {
                    root: name.to_owned(),
                    version: version.to_string(),
                }
                .into(),
                None => from_lance(&error, name),
            }),
        }
    }

    /// The newest version of the main branch, and the table's name for messages.
    pub(crate) fn newest(&self) -> Result<(Arc<Table>, &str), KrishivError> {
        let inner = &self.table.inner;
        match &inner.latest {
            Some(table) => Ok((Arc::clone(table), inner.opener.name.as_str())),
            None => Err(internal("a Lance version takes no maintenance")),
        }
    }
}
