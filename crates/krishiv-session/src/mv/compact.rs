// SPDX-License-Identifier: Apache-2.0
//! The compaction step after a refresh that wrote a view's table (design `0.4-M3-lake-mvs.md` §2.3).
//!
//! It runs once the refresh is recorded and its lock is free, so that it never holds up the next one. The connector
//! chooses the files ([`next_compaction`]): one bounded merge. Its commit changes no row of the table, so the view's
//! entry still holds; a refresh that changes one of the files first wins, and the merge fails. The entry then records
//! the merged version: the drift check reads the table at the recorded one, whose files `VACUUM` may delete.

use krishiv_common::config::{ConfigValue, MV_COMPACT_AFTER_FILES};
use krishiv_common::error::KrishivError;
use krishiv_connectors_delta::mv::compact::next_compaction;
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;

use crate::mv::refresh::{SinkState, quoted, sink_state_at};
use crate::mv::store::{MvEntry, MvName};
use crate::session::Session;

/// The most columns a merged file is sorted by: later ones hardly narrow the bounds of its row groups.
const MAX_SORT_COLUMNS: usize = 4;

impl Session {
    /// Runs one compaction step on the table of the view `mv` when one is due and none runs in this process. The
    /// refresh before it stands, so a failure is only logged; a later refresh tries again.
    pub(super) async fn compact_view_after_refresh(&self, mv: &MvName) {
        let lock = self.runtime().mvs.compaction_lock_of(mv);
        let Ok(_held) = lock.try_lock() else {
            return;
        };
        if let Err(e) = self.compact_view(mv).await {
            tracing::warn!(
                target: "krishiv::mv",
                view = %quoted(mv),
                error = %e,
                "the files of a materialized view's table were not merged"
            );
        }
    }

    /// Runs the step, and returns whether one was due.
    async fn compact_view(&self, mv: &MvName) -> Result<bool, KrishivError> {
        let env = self.query_env();
        let after_files = env
            .config
            .get(&MV_COMPACT_AFTER_FILES)
            .and_then(ConfigValue::as_int)
            .and_then(|n| u64::try_from(n).ok())
            .unwrap_or(0);
        if after_files == 0 {
            return Ok(false);
        }
        // Gone, or another owner's, since the refresh: nothing to do.
        let stored = self.runtime().mvs.store.get(mv)?;
        let Some(entry) = stored.map(|s| s.entry).filter(|e| self.owns(e)) else {
            return Ok(false);
        };
        let location = self.check_refresh(&entry).await?;
        let source = crate::table_commands::delta_source(&location);
        let label = quoted(mv);
        let table = env.catalog.delta.open(&source, Some(label.clone())).await?;
        // Another table took its place at this path: its files are not the view's to merge.
        let found = table.snapshot().table_configuration().metadata().id();
        if entry.table_id.as_deref() != Some(found) {
            return Ok(false);
        }
        let Some(mut run) = next_compaction((*table).clone(), after_files, &env.config).await?
        else {
            return Ok(false);
        };
        let columns: Vec<TableColumn> = env
            .catalog
            .delta
            .columns(&source, Some(label.clone()))
            .await?
            .into_iter()
            // The stored bytes are copied: no `CHAR` padding on read.
            .map(|c| TableColumn {
                char_varchar: None,
                ..c
            })
            .collect();
        let sort = self.compaction_order(&entry, &columns).await?;
        while let Some(batch) = run.next_batch()? {
            for bin in &batch.bins {
                if let Err(e) = self.copy_bin(bin, &columns, &label, &sort).await {
                    run.abort(batch).await;
                    return Err(e);
                }
            }
            run.commit(batch).await?;
        }
        self.refresh_files();
        if let Err(e) = self.record_compaction(mv, &entry.id).await {
            tracing::warn!(
                target: "krishiv::mv",
                view = %label,
                error = %e,
                "the merge of a materialized view's files was not recorded"
            );
        }
        Ok(true)
    }

    /// Records the version the table of the view `mv` with the id `id` is at, when only compactions and accepted
    /// metadata commits came after the recorded one. Otherwise the next refresh finds out what happened.
    async fn record_compaction(&self, mv: &MvName, id: &str) -> Result<(), KrishivError> {
        let mvs = &self.runtime().mvs;
        // No refresh of this process is between its commit and its record.
        let lock = mvs.lock_of(mv);
        let _held = lock.lock().await;
        let Some(stored) = mvs.store.get(mv)? else {
            return Ok(());
        };
        let mut entry = stored.entry;
        if entry.id != id || !self.owns(&entry) {
            return Ok(());
        }
        let location = self.check_refresh(&entry).await?;
        let env = self.query_env();
        let sink = sink_state_at(&entry, &env.catalog.delta, &location).await?;
        let (SinkState::AsRecorded, Some(version)) = sink else {
            return Ok(());
        };
        let version = i64::try_from(version).ok();
        if version.is_none() || entry.state.table_version == version {
            return Ok(());
        }
        entry.state.table_version = version;
        // `None` when the entry changed meanwhile, in another process: that change stands.
        mvs.store.replace(entry, stored.revision)?;
        Ok(())
    }

    /// The columns to sort the merged rows by: the view's key, so that a later refresh finds the rows it changes in
    /// few row groups, or every column of a view without one.
    async fn compaction_order(
        &self,
        entry: &MvEntry,
        columns: &[TableColumn],
    ) -> Result<Vec<String>, KrishivError> {
        let declared = &entry.definition.primary_key;
        let key = if declared.is_empty() {
            self.derived_key(entry).await?
        } else {
            let position = |name: &String| {
                let exact = columns.iter().position(|c| c.name == *name);
                let folded = name.to_lowercase();
                exact.or_else(|| columns.iter().position(|c| c.name.to_lowercase() == folded))
            };
            Some(declared.iter().filter_map(position).collect())
        };
        Ok(sort_columns(columns, key))
    }

    /// The positions of the key the view's query gives its rows, when it gives one.
    #[cfg(feature = "streaming-state")]
    async fn derived_key(&self, entry: &MvEntry) -> Result<Option<Vec<usize>>, KrishivError> {
        let view = quoted(&entry.name);
        let (_, analysis) = self.mv_query(&entry.definition.query, Some(&view)).await?;
        let plan = self.plan_reasons(&analysis, &[])?;
        Ok(plan.delta.and_then(|delta| delta.written().output_key()))
    }

    /// The key is part of the plan of a refresh from changes, which this build has not.
    #[cfg(not(feature = "streaming-state"))]
    #[expect(
        clippy::unused_async,
        reason = "the same signature as with durable state"
    )]
    async fn derived_key(&self, _entry: &MvEntry) -> Result<Option<Vec<usize>>, KrishivError> {
        Ok(None)
    }
}

/// The names of the first columns of `key`, or of all `columns` without one, whose bounds can narrow a read.
fn sort_columns(columns: &[TableColumn], key: Option<Vec<usize>>) -> Vec<String> {
    let key = key.unwrap_or_else(|| (0..columns.len()).collect());
    key.into_iter()
        .filter_map(|at| columns.get(at))
        .filter(|c| has_bounds(&c.data_type))
        .take(MAX_SORT_COLUMNS)
        .map(|c| c.name.clone())
        .collect()
}

/// Whether the files' statistics hold useful bounds of a column of `data_type`.
fn has_bounds(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::String
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
    )
}

#[cfg(test)]
mod tests;
