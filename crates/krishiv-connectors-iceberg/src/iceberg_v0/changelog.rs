// SPDX-License-Identifier: Apache-2.0
//! File-level changes between two snapshots of one branch (P4-T025, ADR 0017): for every
//! snapshot after `from` up to `to`, oldest first, the data files it added, the ones it removed
//! and the ones whose applying deletes it changed, found by diffing the snapshot's plan against
//! its parent's. `replace` snapshots move rows without changing them and are left out, as Java's
//! incremental changelog scan leaves them out. The rows of the changes are read by [`rows`].

#[cfg(test)]
#[cfg(unix)]
mod history_tests;
pub(super) mod range;
pub(super) mod rows;
#[cfg(test)]
#[cfg(unix)]
mod spark_tests;
pub(crate) mod table;
#[cfg(test)]
#[cfg(unix)]
mod table_tests;

use std::collections::BTreeMap;
use std::sync::Arc;

#[cfg(test)]
use iceberg::spec::Operation;
use krishiv_common::error::KrishivError;

use super::table::IcebergTable;
#[cfg(test)]
use crate::plan::snapshot::time_travel_error;
use crate::plan::{DataFileEntry, TaskDeletes, VersionSpec};

/// What one snapshot did to one data file.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum FileChange {
    /// Every row the file holds under `deletes` is inserted.
    Added {
        file: Arc<DataFileEntry>,
        deletes: TaskDeletes,
    },
    /// Every row the file held under `deletes` is retracted.
    Removed {
        file: Arc<DataFileEntry>,
        deletes: TaskDeletes,
    },
    /// The file stayed and its deletes changed: the rows live under `before` and not under
    /// `after` are retracted, the rows live under `after` and not under `before` inserted.
    DeletesChanged {
        file: Arc<DataFileEntry>,
        before: TaskDeletes,
        after: TaskDeletes,
    },
}

impl FileChange {
    fn path(&self) -> &str {
        match self {
            Self::Added { file, .. }
            | Self::Removed { file, .. }
            | Self::DeletesChanged { file, .. } => &file.file.path,
        }
    }
}

/// The changes of one snapshot.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct SnapshotChanges {
    pub(super) snapshot_id: i64,
    /// Position among the snapshots reported, from 0 (Spark's `_change_ordinal`).
    pub(super) ordinal: usize,
    /// In file path order.
    pub(super) changes: Vec<FileChange>,
}

type Files = BTreeMap<String, (Arc<DataFileEntry>, TaskDeletes)>;

/// The changes of the snapshots in `(from, to]`; `from` `None` starts at the oldest ancestor of
/// `to`, its own files included.
///
/// # Errors
/// An unknown `to`; a `from` that is not `to` or one of its ancestors, or a history with an
/// expired snapshot inside the range; the errors of planning a snapshot.
#[cfg(test)]
pub(super) async fn file_changes(
    table: &IcebergTable,
    from: Option<i64>,
    to: i64,
) -> Result<Vec<SnapshotChanges>, KrishivError> {
    let metadata = table.table.metadata();
    let unknown = || match from {
        Some(from) => time_travel_error(format!(
            "Starting snapshot (exclusive) {from} is not a parent ancestor of end snapshot {to}"
        )),
        None => time_travel_error(format!(
            "Cannot determine the history of snapshot {to}: an ancestor has expired"
        )),
    };
    if metadata.snapshot_by_id(to).is_none() {
        return Err(time_travel_error(format!(
            "Cannot find snapshot with ID {to}"
        )));
    }
    // Newest first. The walk is bounded by the snapshot count, so a parent cycle ends.
    let mut range = Vec::new();
    let mut at = Some(to);
    while at != from {
        let snapshot = at
            .and_then(|id| metadata.snapshot_by_id(id))
            .filter(|_| range.len() < metadata.snapshots().len())
            .ok_or_else(unknown)?;
        range.push(Arc::clone(snapshot));
        at = snapshot.parent_snapshot_id();
    }
    range.reverse();

    let mut before = match from {
        Some(id) => files_at(table, id).await?,
        None => Files::new(),
    };
    let mut out = Vec::new();
    for snapshot in range {
        let after = files_at(table, snapshot.snapshot_id()).await?;
        if snapshot.summary().operation != Operation::Replace {
            out.push(SnapshotChanges {
                snapshot_id: snapshot.snapshot_id(),
                ordinal: out.len(),
                changes: diff(&before, &after),
            });
        }
        before = after;
    }
    Ok(out)
}

async fn files_at(table: &IcebergTable, id: i64) -> Result<Files, KrishivError> {
    let snapshot = table.snapshot(&VersionSpec::Id(id))?;
    let (plan, index) = table.plan_files(&snapshot).await?;
    plan.tasks
        .into_iter()
        .map(|task| {
            let deletes = index.for_data_file(&task.file)?;
            Ok((task.file.file.path.clone(), (task.file, deletes)))
        })
        .collect()
}

fn diff(before: &Files, after: &Files) -> Vec<FileChange> {
    let mut out = BTreeMap::new();
    for (path, (file, deletes)) in before {
        match after.get(path) {
            None => {
                out.insert(
                    path,
                    FileChange::Removed {
                        file: Arc::clone(file),
                        deletes: deletes.clone(),
                    },
                );
            }
            Some((kept, now)) if now != deletes => {
                out.insert(
                    path,
                    FileChange::DeletesChanged {
                        file: Arc::clone(kept),
                        before: deletes.clone(),
                        after: now.clone(),
                    },
                );
            }
            Some(_) => {}
        }
    }
    for (path, (file, deletes)) in after {
        if !before.contains_key(path) {
            out.insert(
                path,
                FileChange::Added {
                    file: Arc::clone(file),
                    deletes: deletes.clone(),
                },
            );
        }
    }
    out.into_values().collect()
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::{FileChange, SnapshotChanges, file_changes};
    use crate::iceberg_v0::oracle_tests::{expected, open_table};

    fn ids(name: &str) -> Vec<i64> {
        let exp = expected();
        let ids = exp[name]["snapshots"].as_array().expect("snapshot ids");
        ids.iter()
            .map(|id| id.as_i64().expect("a snapshot id"))
            .collect()
    }

    fn changes(name: &str, from: Option<i64>, to: i64) -> Vec<SnapshotChanges> {
        let o = open_table(name, &expected());
        o.rt.block_on(file_changes(&o.table, from, to))
            .expect("changes")
    }

    #[test]
    fn appends_are_added_files_in_commit_order() {
        let ids = ids("basic");
        let out = changes("basic", None, ids[1]);
        assert_eq!(out.iter().map(|s| s.snapshot_id).collect::<Vec<_>>(), ids);
        assert_eq!(out.iter().map(|s| s.ordinal).collect::<Vec<_>>(), [0, 1]);
        for s in &out {
            assert!(!s.changes.is_empty());
            let added = |c: &FileChange| matches!(c, FileChange::Added { .. });
            assert!(s.changes.iter().all(added), "{s:?}");
        }
    }

    #[test]
    fn the_start_is_exclusive() {
        let ids = ids("basic");
        let out = changes("basic", Some(ids[0]), ids[1]);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].snapshot_id, ids[1]);
        assert!(changes("basic", Some(ids[1]), ids[1]).is_empty());
    }

    #[test]
    fn position_deletes_change_the_deletes_of_kept_files() {
        let ids = ids("pos_deletes");
        let out = changes("pos_deletes", Some(ids[0]), ids[2]);
        assert_eq!(out.len(), 2);
        for s in &out {
            assert!(
                s.changes.iter().any(
                    |c| matches!(c, FileChange::DeletesChanged { after, .. } if !after.is_empty())
                ),
                "{s:?}"
            );
        }
    }

    #[test]
    fn deletion_vectors_change_the_deletes_of_kept_files() {
        let ids = ids("dvs");
        let out = changes("dvs", Some(ids[0]), ids[2]);
        assert_eq!(out.len(), 2);
        for s in &out {
            assert!(
                s.changes.iter().any(|c| matches!(
                    c,
                    FileChange::DeletesChanged { after, .. } if after.deletion_vector.is_some()
                )),
                "{s:?}"
            );
        }
    }

    #[test]
    fn a_start_that_is_not_an_ancestor_is_refused() {
        let ids = ids("basic");
        let o = open_table("basic", &expected());
        let e =
            o.rt.block_on(file_changes(&o.table, Some(ids[1]), ids[0]))
                .unwrap_err();
        assert!(e.to_string().contains("is not a parent ancestor"), "{e}");
        let e = o.rt.block_on(file_changes(&o.table, None, 1)).unwrap_err();
        assert!(
            e.to_string().contains("Cannot find snapshot with ID 1"),
            "{e}"
        );
    }
}
