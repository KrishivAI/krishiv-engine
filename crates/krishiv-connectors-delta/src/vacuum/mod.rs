// SPDX-License-Identifier: Apache-2.0
//! `VACUUM`'s core (design `0.4-delta-D1.md` §3.1 items 6-8, §3.2): the valid set from the
//! snapshot's log ([`valid_set`]), delta-spark's hidden-name rule ([`HiddenNames`]) and the
//! delete set of a listing of the table root ([`delete_set`]).
//!
//! Paths on both sides are decoded object paths relative to the table root (§3.2 "Canonical path
//! form"). The comparison builds the valid set first and looks every listed entry up in hash
//! maps, so the delete set does not depend on the order the store lists in.
//!
//! The delete set is delta-spark's `gc` aggregation
//! (`VacuumCommand.includeRespectiveDirectoriesWithFilesAndSafetyCheck` and the grouping after
//! it): every listed directory gives one row for itself; every listed file older than the cut
//! gives one row for itself and one for each of its parent directories; rows are grouped by
//! path, the valid set is removed, and the paths with exactly one row are deleted. So a
//! directory goes only when no old file lies below it and nothing valid lies below it.
//!
//! An inventory's files give no rows for their parents ([`Origin::Inventory`]): delta-spark's
//! `getAllSubDirectories` drops as many leading names as the table root has, and an inventory's
//! paths are relative to the root already.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use object_store::path::Path;

mod commits;
mod compare;
mod delete;
mod floor;
mod inventory;
pub(crate) mod last_info;
mod listing;
pub(crate) mod lite;
mod own_spelling;
pub mod retention;
mod run;
mod valid;

pub use commits::{StartInfo, end, logs_vacuum, start};
pub use compare::Sorter;
#[cfg(unix)]
pub use delete::remove_local;
pub use delete::{remove_object, run_deletes, under};
pub use floor::{HistoryFloor, Horizon, horizon};
pub use inventory::{Inventory, InventoryRows};
pub use last_info::{LAST_VACUUM_INFO, read as read_last_info, write as write_last_info};
#[cfg(unix)]
pub use listing::{LocalListing, anchor_local, from_tree, list_local};
pub use listing::{below, from_objects, list_objects};
pub(crate) use lite::commit_version;
pub use lite::{LiteScan, lite_range, lite_scan, newest_before};
pub use run::{VacuumOutcome, VacuumRequest, vacuum};
pub use valid::{ValidSet, relative_path, valid_set};

#[cfg(test)]
mod commits_tests;
#[cfg(test)]
mod compare_tests;
#[cfg(test)]
mod delete_tests;
#[cfg(test)]
#[cfg(unix)]
mod floor_tests;
#[cfg(test)]
#[cfg(unix)]
mod inventory_oracle_tests;
#[cfg(test)]
#[cfg(unix)]
mod inventory_tests;
#[cfg(test)]
mod last_info_tests;
#[cfg(test)]
mod listing_tests;
#[cfg(test)]
mod lite_tests;
#[cfg(test)]
#[cfg(unix)]
mod own_spelling_tests;
#[cfg(test)]
mod retention_tests;
#[cfg(test)]
#[cfg(unix)]
mod run_tests;
#[cfg(test)]
mod tests;

/// One entry of the listing of the table root.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedEntry {
    /// The decoded path relative to the table root.
    pub path: Path,
    /// A directory (on an object store: a prefix the listing adapter reports as one).
    pub is_dir: bool,
    /// Modification time, milliseconds since the epoch.
    pub modified_ms: i64,
    /// Length in bytes (`0` for a directory).
    pub size: u64,
}

/// delta-spark's hidden names (`DeltaTableUtils.isHiddenDirectory`), applied to every directory
/// and file name of the listing: an entry with a hidden name, or below a hidden directory, is
/// not a candidate.
#[derive(Debug, Clone, Default)]
pub struct HiddenNames {
    /// `<column>=` for each partition column of the table's metadata.
    partition_prefixes: Vec<String>,
    /// `metadata` is hidden when UniForm Iceberg is on.
    iceberg_metadata: bool,
    /// No name is hidden: a LITE run's candidates come from the log, unfiltered.
    none: bool,
}

impl HiddenNames {
    /// The rule for a table with these partition columns (the metadata's names) and, when
    /// `iceberg` is set, UniForm Iceberg enabled.
    #[must_use]
    pub fn new(partition_columns: &[String], iceberg: bool) -> Self {
        Self {
            partition_prefixes: partition_columns.iter().map(|c| format!("{c}=")).collect(),
            iceberg_metadata: iceberg,
            none: false,
        }
    }

    /// The rule of a LITE run (`getFilesFromDeltaLog` applies no hidden filter): nothing is
    /// hidden.
    #[must_use]
    pub fn none() -> Self {
        Self {
            none: true,
            ..Self::default()
        }
    }

    /// Whether one name is hidden: `metadata` under UniForm Iceberg, or a name starting with
    /// `.` or `_` that is not `_delta_index*`, `_change_data*` or `<partitionColumn>=*`.
    #[must_use]
    pub fn is_hidden(&self, name: &str) -> bool {
        if self.none {
            return false;
        }
        (self.iceberg_metadata && name == "metadata")
            || ((name.starts_with('.') || name.starts_with('_'))
                && !name.starts_with("_delta_index")
                && !name.starts_with("_change_data")
                && !self.partition_prefixes.iter().any(|p| name.starts_with(p)))
    }

    /// Whether `path` is a candidate: none of its names is hidden (the recursive listing does
    /// not descend into a hidden directory).
    #[must_use]
    pub fn admits(&self, path: &Path) -> bool {
        path.parts().all(|part| !self.is_hidden(part.as_ref()))
    }
}

/// One path of the delete set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Doomed {
    /// The decoded path relative to the table root.
    pub path: Path,
    /// A directory (removed only when empty).
    pub is_dir: bool,
    /// Its length (`0` for a directory).
    pub size: u64,
    /// A directory row modified within retention. An inventory's `isDir` may be wrong, so such a
    /// row is only ever removed as an empty directory, never as a file.
    pub young: bool,
}

/// Where the candidates of a delete set come from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Origin {
    /// A listing of the table root, or the log: an old file keeps its parent directories.
    #[default]
    Listing,
    /// The caller's rows (`USING INVENTORY`): a file says nothing of its parents, directories are
    /// tried before files (so one that this run empties stays), and a row's `isDir` may be wrong.
    Inventory,
}

/// What a listing leaves to delete, with the figures delta-spark reports.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeleteSet {
    /// Files first, then directories deepest first (§3.2 "Order where it matters"); paths in
    /// order within each. [`run_deletes`] takes an inventory's directories first.
    pub entries: Vec<Doomed>,
    /// `sizeOfDataToDelete`: the sum of the entries' lengths.
    pub size: u64,
    /// `numVacuumedDirectories`: the directories listed, plus one for the table root.
    pub directories: u64,
    /// Candidates listed, after the hidden filter and with duplicates merged.
    pub listed: u64,
    /// Where the candidates came from.
    pub origin: Origin,
}

/// The delete set of `listing` (in any order) against `valid`, keeping files modified at or after
/// `cut_ms` (delta-spark's `modificationTime < deleteBeforeTimestamp`, strict).
///
/// Hidden entries are dropped; a path listed twice keeps its newest entry (§3.1 item 7).
#[must_use]
pub fn delete_set(
    listing: impl IntoIterator<Item = ListedEntry>,
    hidden: &HiddenNames,
    cut_ms: i64,
    valid: &ValidSet,
) -> DeleteSet {
    delete_set_of(Origin::Listing, listing, hidden, cut_ms, valid)
}

/// [`delete_set`] for candidates of `origin`.
pub(crate) fn delete_set_of(
    origin: Origin,
    listing: impl IntoIterator<Item = ListedEntry>,
    hidden: &HiddenNames,
    cut_ms: i64,
    valid: &ValidSet,
) -> DeleteSet {
    let mut newest: HashMap<Path, ListedEntry> = HashMap::new();
    for entry in listing {
        if !hidden.admits(&entry.path) {
            continue;
        }
        match newest.entry(entry.path.clone()) {
            Entry::Vacant(v) => {
                v.insert(entry);
            }
            Entry::Occupied(mut o) => {
                if rank(&entry) > rank(o.get()) {
                    o.insert(entry);
                }
            }
        }
    }

    let mut rows: HashMap<Path, Row> = HashMap::new();
    let mut directories = 1u64;
    for entry in newest.values() {
        if entry.is_dir {
            directories += 1;
            let young = entry.modified_ms >= cut_ms;
            bump(&mut rows, entry.path.clone(), 0, true, young);
        } else if entry.modified_ms < cut_ms {
            if origin == Origin::Listing {
                for parent in parents(&entry.path) {
                    bump(&mut rows, parent, 0, true, false);
                }
            }
            bump(&mut rows, entry.path.clone(), entry.size, false, false);
        }
    }

    let mut entries: Vec<Doomed> = rows
        .into_iter()
        .filter(|(path, row)| row.count == 1 && !valid.contains(path))
        .map(|(path, row)| Doomed {
            path,
            is_dir: row.is_dir,
            size: row.size,
            young: row.young,
        })
        .collect();
    order_entries(&mut entries);
    DeleteSet {
        size: total_size(&entries),
        entries,
        directories,
        listed: newest.len() as u64,
        origin,
    }
}

/// The bytes a set removes. An inventory's lengths are the user's, so the sum saturates.
pub(crate) fn total_size(entries: &[Doomed]) -> u64 {
    entries.iter().fold(0, |sum, e| sum.saturating_add(e.size))
}

/// The delete order: files first, then directories deepest first; paths in order within each.
pub(crate) fn order_entries(entries: &mut [Doomed]) {
    entries.sort_by(|a, b| {
        a.is_dir
            .cmp(&b.is_dir)
            .then_with(|| {
                if a.is_dir {
                    depth(&b.path).cmp(&depth(&a.path))
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .then_with(|| a.path.as_ref().cmp(b.path.as_ref()))
    });
}

/// Rows of one path in the grouping.
struct Row {
    count: u64,
    size: u64,
    is_dir: bool,
    young: bool,
}

fn bump(rows: &mut HashMap<Path, Row>, path: Path, size: u64, is_dir: bool, young: bool) {
    let row = rows.entry(path).or_insert(Row {
        count: 0,
        size: 0,
        is_dir,
        young,
    });
    row.count += 1;
    // An inventory's lengths are the user's.
    row.size = row.size.saturating_add(size);
}

/// The order that picks one of two listings of the same path: the newest, then (for a tie, so
/// the choice never depends on the listing order) a directory, then the longer.
pub(crate) fn rank(e: &ListedEntry) -> (i64, bool, u64) {
    (e.modified_ms, e.is_dir, e.size)
}

fn depth(path: &Path) -> usize {
    path.parts().count()
}

/// The parent directories of `path` below the root, outermost first (`a/b/c` gives `a`, `a/b`):
/// delta-spark's `DeltaFileOperations.getAllSubDirectories`.
pub(crate) fn parents(path: &Path) -> impl Iterator<Item = Path> + '_ {
    let parts: Vec<_> = path.parts().collect();
    let n = parts.len();
    (1..n).map(move |i| Path::from_iter(parts[..i].iter().cloned()))
}
