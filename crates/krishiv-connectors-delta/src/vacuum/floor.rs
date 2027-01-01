// SPDX-License-Identifier: Apache-2.0
//! The history a `VACUUM` keeps for a table's readers (design `0.4-M3-lake-mvs.md` §7): an
//! incremental view reads the changes since the version it recorded, so what the commits after
//! that version removed, replaced or wrote as change data stays, whatever its age.
//!
//! Each reader gives a [`HistoryFloor`]. The lowest one whose later commits are all still in the
//! log decides; a reader below it has lost its history already (it refreshes in full), keeps
//! nothing, and is named in a warning. Without readers the run is delta-spark's.

use std::sync::Arc;

use delta_kernel::{FileMeta, Snapshot};
use krishiv_common::error::KrishivError;

use super::lite::{commit_version, commits, log_root};
use crate::engine::DeltaEngine;
use crate::error::from_kernel;

/// A reader of the table's history: it needs the table at `version` and every change after it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryFloor {
    /// The version it reads changes from.
    pub version: u64,
    /// Who it is, for the warning that its history is gone: a view's name.
    pub reader: String,
}

/// What a run keeps beside the live files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Horizon {
    /// A tombstone at or after this time is kept (`deletionTimestamp`, milliseconds).
    pub cut_ms: i64,
    /// The version the readers' history starts at; `None` when no reader needs any.
    pub floor: Option<u64>,
    /// The commit files after `floor`, in order.
    pub(super) commits: Arc<[FileMeta]>,
}

impl Horizon {
    /// The tombstone cut alone: no reader needs history.
    #[must_use]
    pub fn at(cut_ms: i64) -> Self {
        Self {
            cut_ms,
            ..Self::default()
        }
    }

    /// The version a LITE run that read up to `end` records, with `last` the one recorded before:
    /// never past the floor, or the next LITE run would start after the commits whose files this
    /// one kept, and never delete them. Never below `last` either: the runs up to it had no such
    /// reader, and a log cleaned up to `last` could not be read from an older version.
    #[must_use]
    pub fn lite_end(&self, end: Option<u64>, last: Option<u64>) -> Option<u64> {
        match (end, self.floor) {
            (Some(end), Some(floor)) => Some(end.min(floor.max(last.unwrap_or(0)))),
            _ => end,
        }
    }
}

/// The [`Horizon`] of a run on `snapshot` at the cut `cut_ms` for the readers `floors`. A kernel
/// call: run it inside [`DeltaEngine::delta_blocking`].
///
/// # Errors
/// The kernel's and the handlers' errors for the table `table`: a log that cannot be listed stops
/// the run before anything is deleted.
pub fn horizon(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    cut_ms: i64,
    floors: &[HistoryFloor],
    table: &str,
) -> Result<Horizon, KrishivError> {
    let latest = snapshot.version();
    // A reader at the latest version needs live files only.
    let behind = || floors.iter().filter(|f| f.version < latest);
    let Some(lowest) = behind().map(|f| f.version).min() else {
        return Ok(Horizon::at(cut_ms));
    };
    let root = log_root(engine.table_root())?;
    let mut later = commits(engine, &root, lowest.saturating_add(1), latest)
        .map_err(|e| from_kernel(&e, table))?;
    let versions: Vec<u64> = later
        .iter()
        .filter_map(|meta| commit_version(&meta.location))
        .collect();
    let first = first_unbroken(&versions, latest);
    for lost in behind().filter(|f| f.version.saturating_add(1) < first) {
        tracing::warn!(
            table,
            reader = lost.reader,
            version = lost.version,
            "VACUUM keeps no history for a reader: the commits after its version are gone from \
             the log, so its next refresh is a full one"
        );
    }
    let Some(floor) = behind()
        .map(|f| f.version)
        .filter(|v| v.saturating_add(1) >= first)
        .min()
    else {
        return Ok(Horizon::at(cut_ms));
    };
    later.retain(|meta| commit_version(&meta.location).is_some_and(|v| v > floor));
    Ok(Horizon {
        cut_ms,
        floor: Some(floor),
        commits: later.into(),
    })
}

/// The first of the unbroken run of `versions` (ascending) that ends at `latest`; the version after
/// `latest` when `latest` itself is missing.
pub(super) fn first_unbroken(versions: &[u64], latest: u64) -> u64 {
    let mut first = latest.saturating_add(1);
    for version in versions.iter().rev() {
        if version.saturating_add(1) != first {
            break;
        }
        first = *version;
    }
    first
}
