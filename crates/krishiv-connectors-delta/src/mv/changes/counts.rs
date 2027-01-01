// SPDX-License-Identifier: Apache-2.0
//! How many rows the commits of a range changed, from the log only: the operation metrics of a commit that has
//! them, else the record counts and deletion vectors of its files. What the log does not say is `None`, never
//! a guess.

use std::collections::HashMap;

use krishiv_common::error::KrishivError;
use krishiv_exec::change_source::ChangeCounts;
use krishiv_exec::planner::TableProvider as _;
use serde_json::Value;

use super::DeltaChanges;
use crate::commit::winner::{FileRows, WinningCommit};

impl DeltaChanges {
    /// The rows changed after `from` up to and including `to`; nothing changed when `to` is not later.
    pub(super) async fn counts(
        &self,
        from: u64,
        to: u64,
    ) -> Result<Option<ChangeCounts>, KrishivError> {
        let mut counts = ChangeCounts::default();
        for version in from.saturating_add(1)..=to {
            let Some((added, removed)) = rows_changed(&self.commit(version).await?) else {
                return Ok(None);
            };
            counts.added = counts.added.saturating_add(added);
            counts.removed = counts.removed.saturating_add(removed);
        }
        let Some(stats) = self.table_at(to).await?.statistics() else {
            return Ok(None);
        };
        counts.rows_after = stats.rows;
        Ok(Some(counts))
    }
}

/// The rows `commit` added and removed, an updated row in both.
pub(super) fn rows_changed(commit: &WinningCommit) -> Option<(u64, u64)> {
    if !commit.data_change {
        return Some((0, 0));
    }
    let operation = commit.operation();
    if let Some(counts) = from_metrics(commit, &operation) {
        return Some(counts);
    }
    let removes: HashMap<_, _> = commit
        .removes
        .iter()
        .zip(&commit.remove_rows)
        .filter(|(f, _)| f.data_change)
        .map(|(f, rows)| (f.path.as_str(), *rows))
        .collect();
    let adds: HashMap<_, _> = commit
        .adds
        .iter()
        .zip(&commit.add_rows)
        .filter(|(f, _)| f.data_change)
        .map(|(f, rows)| (f.path.as_str(), *rows))
        .collect();
    if adds.is_empty() && removes.is_empty() {
        // Only change files, which carry no row count.
        return None;
    }
    let whole_adds = adds.keys().any(|path| !removes.contains_key(path));
    let whole_removes = removes.keys().any(|path| !adds.contains_key(path));
    if whole_adds && whole_removes && matches!(operation.as_str(), "DELETE" | "UPDATE" | "MERGE") {
        // The rewritten files also hold rows that did not change.
        return None;
    }
    let mut added = 0_u64;
    let mut removed = 0_u64;
    for (path, rows) in &adds {
        match removes.get(path) {
            // The same file with another deletion vector. The log gives only their sizes: which rows both delete is
            // known when one deletes none, and a DELETE only adds to the vector.
            Some(FileRows { deleted, .. }) => {
                let grows = operation == "DELETE" && *deleted <= rows.deleted;
                if *deleted != 0 && rows.deleted != 0 && !grows {
                    return None;
                }
                removed = removed.saturating_add(rows.deleted.saturating_sub(*deleted));
                added = added.saturating_add(deleted.saturating_sub(rows.deleted));
            }
            None => added = added.saturating_add(rows.live()?),
        }
    }
    for (path, rows) in &removes {
        if !adds.contains_key(path) {
            removed = removed.saturating_add(rows.live()?);
        }
    }
    Some((added, removed))
}

/// The counts in the `operationMetrics` of a row-level command, which the log writes as strings.
fn from_metrics(commit: &WinningCommit, operation: &str) -> Option<(u64, u64)> {
    let metrics = commit.commit_info.as_ref()?.get("operationMetrics")?;
    let metric = |name: &str| match metrics.get(name)? {
        Value::String(text) => text.parse().ok(),
        other => other.as_u64(),
    };
    match operation {
        "DELETE" => Some((0, metric("numDeletedRows")?)),
        "UPDATE" => metric("numUpdatedRows").map(|rows| (rows, rows)),
        "MERGE" => {
            let updated: u64 = metric("numTargetRowsUpdated")?;
            Some((
                updated.saturating_add(metric("numTargetRowsInserted")?),
                updated.saturating_add(metric("numTargetRowsDeleted")?),
            ))
        }
        _ => None,
    }
}
