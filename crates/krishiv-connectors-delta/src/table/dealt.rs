// SPDX-License-Identifier: Apache-2.0
//! A [`DeltaScan`] shared by the tasks of a stage: the driver deals the table's live files
//! ([`deal`]) and each task selects its own from the listing of the version it opened
//! ([`select`]).
//!
//! A split chooses among the files of the table, it never names one: a file that is not live in
//! the task's own listing is refused, and the path, the partition values and the deletion vector
//! that are read come from that listing. Files are dealt whole.
//!
//! [`DeltaScan`]: super::scan::DeltaScan

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use krishiv_common::error::{FailedReadFileNoHint, InternalError, KrishivError};
use krishiv_exec::physical::{ScanDeal, SplitFileRef};
use krishiv_io::split::{FilePartition, FileSplit};
use krishiv_io::{ByteRange, FileRef, VersionToken};

use super::{Inner, ScanUnit};
use crate::engine::DeltaEngine;

/// The file of `unit`, which must lie under the table's root.
///
/// # Errors
/// `FAILED_READ_FILE.NO_HINT` for a path the log names that does not resolve;
/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` for one outside the root.
pub(super) fn file_of(engine: &DeltaEngine, unit: &ScanUnit) -> Result<FileRef, KrishivError> {
    let url = engine.table_root().join(&unit.path).map_err(|e| {
        KrishivError::from(FailedReadFileNoHint {
            path: unit.path.clone(),
        })
        .with_cause(internal(format!(
            "the Delta log names an unresolvable path: {e}"
        )))
    })?;
    Ok(FileRef {
        store: engine.store().clone(),
        path: engine.root().confine(&url)?,
        size: unit.size,
        // Delta data files are never rewritten in place.
        version: VersionToken::Immutable,
        modified_micros: unit.modification_time.checked_mul(1000),
    })
}

/// The live files of `inner`, one whole-file partition each, in the listing's order. `None`,
/// so that one task reads the table, when a file cannot be named (that read then reports the
/// file's own error) or two entries of the listing name one file.
pub(super) fn deal(inner: &Inner) -> Option<ScanDeal> {
    let mut files = Vec::with_capacity(inner.units.len());
    let mut partitions = Vec::with_capacity(inner.units.len());
    let mut seen = HashSet::with_capacity(inner.units.len());
    for (index, unit) in inner.units.iter().enumerate() {
        let file = file_of(&inner.engine, unit).ok()?;
        if !seen.insert(file.path.clone()) {
            return None;
        }
        files.push(SplitFileRef::from_file_ref(&file));
        partitions.push(FilePartition {
            index,
            splits: vec![FileSplit {
                file: index,
                range: ByteRange::whole(unit.size),
            }],
        });
    }
    Some(ScanDeal::Files { files, partitions })
}

/// The units of `inner` that `partitions` read, in their order; the splits index `files`.
///
/// # Errors
/// `INTERNAL_ERROR` for a split that is not one whole live file of the table, or a file dealt
/// twice.
pub(super) fn select(
    inner: &Inner,
    files: &[FileRef],
    partitions: &[FilePartition],
) -> Result<Arc<[ScanUnit]>, KrishivError> {
    let splits = || partitions.iter().flat_map(|p| &p.splits);
    if splits().next().is_none() {
        return Ok(Arc::from([]));
    }
    let mut live = HashMap::with_capacity(inner.units.len());
    for unit in inner.units.iter() {
        let file = file_of(&inner.engine, unit)?;
        live.insert(file.path.clone(), (file, unit));
    }
    splits()
        .map(|split| {
            let file = files
                .get(split.file)
                .ok_or_else(|| internal(format!("a split of file {} of none", split.file)))?;
            // Removed: a second split of the file would read its rows twice.
            let (own, unit) = live.remove(&file.path).ok_or_else(|| {
                internal(format!(
                    "a split of {}, which is not a live file of the Delta table or was dealt twice",
                    file.path
                ))
            })?;
            if own.store != file.store || own.size != file.size {
                return Err(internal(format!(
                    "a split of {} that differs from the Delta table's file",
                    file.path
                )));
            }
            if split.range != ByteRange::whole(unit.size) {
                return Err(internal(format!(
                    "a split of a part of the Delta file {}",
                    file.path
                )));
            }
            Ok(unit.clone())
        })
        .collect()
}

/// The units of `dealt` that are also in `pruned` (the same version's listing under a filter),
/// in the order of `dealt`.
pub(super) fn keep(dealt: &[ScanUnit], pruned: &[ScanUnit]) -> Arc<[ScanUnit]> {
    let kept: HashSet<&str> = pruned.iter().map(|u| u.path.as_str()).collect();
    dealt
        .iter()
        .filter(|u| kept.contains(u.path.as_str()))
        .cloned()
        .collect()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}
