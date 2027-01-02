// SPDX-License-Identifier: Apache-2.0
//! The compaction of a view's table after a refresh (design `0.4-M3-lake-mvs.md` §2.3), in bounded steps.
//!
//! Each refresh adds small files and deletion vectors. Files are put in size tiers by the bytes of their live rows,
//! each tier [`GROWTH`] times the one below. A file at the top, of at least [`SETTLED`] bytes, is left alone, and so is
//! one too large on disk to be merged with another ([`MAX_MERGED`]), which has few live rows. Once the
//! files below that number `krishiv.mv.compactAfterFiles`, one step merges the files of the fullest tier into one, at
//! most [`MAX_INPUT`] bytes of them. A row is therefore rewritten about once per tier it climbs, and no step reads
//! the whole of a large table. When no merge is due, a step rewrites one settled file most of whose rows are deleted.
//!
//! The step is a [`Optimize`] of ready bins: its commit has `dataChange = false` and removes the files it read, so
//! a refresh that changed one of them first wins, and the step fails.

use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;

use crate::error::from_kernel;
use crate::optimize::Optimize;
use crate::optimize::files::candidates;
use crate::optimize::plan::{Bin, Candidate};
use crate::table::DeltaTable;

/// The bytes the files of the lowest tier stay under.
const LOWEST: u64 = 128 * 1024;
/// How many times larger than the last each tier's bound is.
const GROWTH: u64 = 8;
/// The bytes of live rows from which a file is not merged again: the bound of the last tier.
const SETTLED: u64 = 64 * 1024 * 1024;
/// The most bytes of files one merge reads.
const MAX_INPUT: u64 = 512 * 1024 * 1024;
/// The most bytes on disk of a file that is merged with others: any two such files fit into [`MAX_INPUT`].
const MAX_MERGED: u64 = MAX_INPUT / 2;
/// The share of deleted rows above which a settled file is rewritten on its own.
const MAX_DELETED: f64 = 0.5;

/// The next step of the compaction of `table`, a view's table, or `None` when none is due. Merging starts at
/// `after_files` small files; 0 turns compaction off.
///
/// # Errors
/// `DELTA_UNSUPPORTED_FEATURES_FOR_WRITE` for a table Krishiv does not write, `INVALID_CONF_VALUE` for a conf of
/// `OPTIMIZE`, or a failed read of the log.
pub async fn next_compaction(
    table: DeltaTable,
    after_files: u64,
    config: &Config,
) -> Result<Option<Optimize>, KrishivError> {
    if after_files == 0 {
        return Ok(None);
    }
    let inner = Arc::clone(table.inner());
    let files = table
        .engine()
        .delta_blocking(move |e| {
            candidates(
                e,
                &inner.snapshot,
                &inner.partitions,
                &inner.units,
                false,
                |_| true,
            )
        })
        .await?
        .map_err(|e| from_kernel(&e, table.name()))?;
    let considered = files.len() as u64;
    let Some(files) = step(files, after_files) else {
        return Ok(None);
    };
    // A view's table has no partition columns.
    let bin = Bin {
        partition: files.first().map_or(0, |f| f.partition),
        files,
    };
    Optimize::of_bin(table, bin, considered, config).map(Some)
}

/// The files the next step writes as one, if a step is due.
fn step(files: Vec<Candidate>, after_files: u64) -> Option<Vec<Candidate>> {
    let (settled, small): (Vec<_>, Vec<_>) = files
        .into_iter()
        .partition(|f| f.logical_size() >= SETTLED || f.size > MAX_MERGED);
    if small.len() as u64 >= after_files
        && let Some(merge) = fullest_tier(small)
    {
        return Some(merge);
    }
    settled
        .into_iter()
        .filter_map(|f| Some((f.deleted_ratio()?, f)))
        .filter(|(ratio, _)| *ratio > MAX_DELETED)
        .max_by(|(a, _), (b, _)| a.total_cmp(b))
        .map(|(_, f)| vec![f])
}

/// The smallest files of the tier that holds the most, up to [`MAX_INPUT`] bytes; of equal tiers the lowest. A file
/// that does not fit any more is passed over, as a later one can be smaller on disk. `None` when that is not two files.
fn fullest_tier(mut files: Vec<Candidate>) -> Option<Vec<Candidate>> {
    files.sort_by_key(|f| (f.logical_size(), f.unit));
    // `max_by_key` keeps the last of equals, so the tiers go by from the highest.
    let tier = files
        .chunk_by(|a, b| tier(a.logical_size()) == tier(b.logical_size()))
        .rev()
        .max_by_key(|files| files.len())?;
    let mut bytes = 0u64;
    let merge: Vec<Candidate> = tier
        .iter()
        .filter(|f| {
            let with = bytes.saturating_add(f.size);
            let fits = with <= MAX_INPUT;
            if fits {
                bytes = with;
            }
            fits
        })
        .cloned()
        .collect();
    (merge.len() > 1).then_some(merge)
}

/// The number of the tier a file of `size` bytes of live rows is in, from 0.
fn tier(size: u64) -> u32 {
    let mut bound = LOWEST;
    let mut tier = 0;
    while size >= bound && bound < SETTLED {
        bound = bound.saturating_mul(GROWTH);
        tier += 1;
    }
    tier
}

#[cfg(test)]
mod tests;
