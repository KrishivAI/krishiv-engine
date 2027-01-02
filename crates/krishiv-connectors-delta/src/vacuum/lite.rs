// SPDX-License-Identifier: Apache-2.0
//! A LITE `VACUUM`'s candidates (design `0.4-delta-D1.md` §3.1 items 7 and 13; delta-spark 4.4.1
//! `VacuumCommand.gc` and both `getFilesFromDeltaLog`s): instead of a listing of the root, the
//! paths of the `remove` actions (with their relative deletion-vector files) and of the `cdc`
//! actions in the commits `[start, end]`.
//!
//! - `end` is the newest commit at or before the cut (`getActiveCommitAtTime` with
//!   `canReturnLastCommit`, not `mustBeRecreatable`; the kernel's [`latest_version_as_of`] over
//!   published commits, in-commit timestamps or monotonized file times); none (every commit is
//!   newer than the cut) leaves nothing to vacuum and records no version.
//! - `start` is the last LITE run's recorded version + 1, else the earliest commit, at most the
//!   snapshot's version; a log that no longer starts at 0 with no recorded version, or one older
//!   than the earliest commit, is `DELTA_CANNOT_VACUUM_LITE` ([`lite_range`]).
//! - A `remove` and its deletion vector carry the remove's `deletionTimestamp` (missing = 0) as
//!   their time, a `cdc` time 0; the delete set then applies the cut, the valid set and the
//!   directory rule as for FULL, with no hidden-name filter.
//!
//! One divergence, for a crafted log only: a candidate under the root's `_delta_log/` is
//! dropped (delta-spark would delete it, so a `remove` naming a commit file could break the
//! table).

use std::sync::{Arc, LazyLock};

use delta_kernel::engine_data::{GetData, RowVisitor, TypedGetData};
use delta_kernel::expressions::ColumnName;
use delta_kernel::history_manager::error::LogHistoryError;
use delta_kernel::history_manager::{HistoryCommitType, get_earliest_commit, latest_version_as_of};
use delta_kernel::schema::{DataType, StructField, StructType};
use delta_kernel::{Engine, FileMeta, KernelError, KernelResult, Snapshot, StorageHandler};
use krishiv_common::error::{DeltaCannotVacuumLite, InternalError, KrishivError};
use object_store::path::Path;
use url::Url;

use super::ListedEntry;
use super::valid::{dv, dv_file, relative_path};
use crate::engine::DeltaEngine;
use crate::engine::paths::TableRoot;
use crate::error::{from_kernel, to_kernel};

/// What a LITE run takes from the log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LiteScan {
    /// The newest commit at or before the cut: what `_last_vacuum_info` records after the run.
    pub end: Option<u64>,
    /// The commits read, `[start, end]`; `None` when there was nothing to read.
    pub range: Option<(u64, u64)>,
    /// The candidates, files only, relative to the root.
    pub entries: Vec<ListedEntry>,
}

/// delta-spark's commit range of a LITE run: `end` the newest commit at or before the cut,
/// `earliest` the log's first commit, `last` the version the last LITE run recorded, `latest`
/// the snapshot's version. `None`: nothing to read.
///
/// # Errors
/// `DELTA_CANNOT_VACUUM_LITE` when the log does not start at 0 and `last` is absent or older
/// than `earliest` (commits the last run did not see are gone).
pub fn lite_range(
    end: Option<u64>,
    earliest: u64,
    last: Option<u64>,
    latest: u64,
) -> Result<Option<(u64, u64)>, KrishivError> {
    let Some(end) = end else {
        return Ok(None);
    };
    if earliest != 0 && last.is_none_or(|v| v < earliest) {
        return Err(DeltaCannotVacuumLite {}.into());
    }
    let start = latest.min(last.map_or(earliest, |v| v.saturating_add(1)));
    Ok((start <= end).then_some((start, end)))
}

/// The newest commit at or before the cut `cut_ms`, which a LITE run records in
/// `_last_vacuum_info`; `None` when every commit of the log is younger. A kernel call: run it
/// inside [`DeltaEngine::delta_blocking`].
///
/// # Errors
/// The kernel's and the handlers' errors for the table `table`.
pub fn newest_before(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    cut_ms: i64,
    table: &str,
) -> Result<Option<u64>, KrishivError> {
    match latest_version_as_of(snapshot, engine, cut_ms, HistoryCommitType::Published) {
        Ok(commit) => Ok(Some(commit.version)),
        Err(KernelError::LogHistory(e))
            if matches!(*e, LogHistoryError::TimestampOutOfRange { .. }) =>
        {
            Ok(None)
        }
        Err(e) => Err(from_kernel(&e, table)),
    }
}

/// The LITE candidates of `snapshot` at the cut `cut_ms`, with `last` the version
/// `_last_vacuum_info` holds. A kernel call: run it inside [`DeltaEngine::delta_blocking`].
///
/// # Errors
/// `DELTA_CANNOT_VACUUM_LITE` ([`lite_range`]); the kernel's and the handlers' errors for the
/// table `table`; `INTERNAL_ERROR` for a log path that cannot be read.
pub fn lite_scan(
    engine: &DeltaEngine,
    snapshot: &Snapshot,
    cut_ms: i64,
    last: Option<u64>,
    table: &str,
) -> Result<LiteScan, KrishivError> {
    let kernel = |err: &KernelError| from_kernel(err, table);
    let end = newest_before(engine, snapshot, cut_ms, table)?;
    let log_root = log_root(engine.table_root())?;
    let earliest = get_earliest_commit(engine, &log_root, None, HistoryCommitType::Published)
        .map_err(|e| kernel(&e))?;
    let Some((start, stop)) = lite_range(end, earliest, last, snapshot.version())? else {
        return Ok(LiteScan {
            end,
            ..LiteScan::default()
        });
    };
    let commits = commits(engine, &log_root, start, stop).map_err(|e| kernel(&e))?;
    let mut visitor = Candidates {
        root: engine.root().clone(),
        entries: Vec::new(),
    };
    if !commits.is_empty() {
        let batches = engine
            .json_handler()
            .read_json_files(&commits, Arc::clone(&READ_SCHEMA), None)
            .map_err(|e| kernel(&e))?;
        for batch in batches {
            let batch = batch.map_err(|e| kernel(&e))?;
            visitor
                .visit_rows_of(batch.as_ref())
                .map_err(|e| kernel(&e))?;
        }
    }
    Ok(LiteScan {
        end,
        range: Some((start, stop)),
        entries: visitor.entries,
    })
}

/// The URL of the table's `_delta_log/`.
pub(super) fn log_root(table_root: &Url) -> Result<Url, KrishivError> {
    table_root.join("_delta_log/").map_err(|e| {
        InternalError {
            message: format!("VACUUM cannot name `_delta_log/` under its table root: {e}"),
        }
        .into()
    })
}

/// The commit files (`<20 digits>.json`) of versions `[start, end]` in the log, in order:
/// delta-spark's `listFrom(start)` with `takeWhile(version <= end)`. A version missing from the
/// listing is skipped.
pub(super) fn commits(
    engine: &DeltaEngine,
    log_root: &Url,
    start: u64,
    end: u64,
) -> KernelResult<Vec<FileMeta>> {
    let from = log_root
        .join(&format!("{start:020}"))
        .map_err(|e| KernelError::generic(format!("VACUUM LITE log listing: {e}")))?;
    let mut out = Vec::new();
    for meta in engine.storage().list_from(&from)? {
        let meta = meta?;
        let Some(version) = commit_version(&meta.location) else {
            continue;
        };
        if version > end {
            break;
        }
        if version >= start {
            out.push(meta);
        }
    }
    Ok(out)
}

/// The version of a commit file's URL (`.../<20 digits>.json`), `None` for any other log file.
pub(crate) fn commit_version(url: &Url) -> Option<u64> {
    let mut segments = url.path_segments()?.rev();
    let name = segments.next()?;
    // Only a direct child of the log: a file of the same name deeper down is no commit.
    if segments.next() != Some("_delta_log") {
        return None;
    }
    let digits = name.strip_suffix(".json")?;
    if digits.len() != 20 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The `remove`/`cdc` fields a LITE run reads.
pub(super) static READ_SCHEMA: LazyLock<Arc<StructType>> = LazyLock::new(|| {
    Arc::new(StructType::new_unchecked([
        StructField::nullable(
            "remove",
            DataType::Struct(Box::new(StructType::new_unchecked([
                StructField::nullable("path", DataType::STRING),
                StructField::nullable("deletionTimestamp", DataType::LONG),
                StructField::nullable("size", DataType::LONG),
                StructField::nullable(
                    "deletionVector",
                    DataType::Struct(Box::new(StructType::new_unchecked([
                        StructField::nullable("storageType", DataType::STRING),
                        StructField::nullable("pathOrInlineDv", DataType::STRING),
                        StructField::nullable("offset", DataType::INTEGER),
                        StructField::nullable("sizeInBytes", DataType::INTEGER),
                    ]))),
                ),
            ]))),
        ),
        StructField::nullable(
            "cdc",
            DataType::Struct(Box::new(StructType::new_unchecked([
                StructField::nullable("path", DataType::STRING),
                StructField::nullable("size", DataType::LONG),
            ]))),
        ),
    ]))
});

/// [`READ_SCHEMA`]'s leaves, in the order a visitor's getters come.
pub(super) static COLUMNS: LazyLock<(Vec<ColumnName>, Vec<DataType>)> = LazyLock::new(|| {
    let s = DataType::STRING;
    let i = DataType::INTEGER;
    let l = DataType::LONG;
    let cols: [(&[&str], DataType); 9] = [
        (&["remove", "path"], s.clone()),
        (&["remove", "deletionTimestamp"], l.clone()),
        (&["remove", "size"], l.clone()),
        (&["remove", "deletionVector", "storageType"], s.clone()),
        (&["remove", "deletionVector", "pathOrInlineDv"], s.clone()),
        (&["remove", "deletionVector", "offset"], i.clone()),
        (&["remove", "deletionVector", "sizeInBytes"], i),
        (&["cdc", "path"], s),
        (&["cdc", "size"], l),
    ];
    cols.into_iter()
        .map(|(name, t)| (ColumnName::new(name.iter().copied()), t))
        .unzip()
});

/// The visitor's state: the root paths are made relative to, and the candidates so far.
struct Candidates {
    root: TableRoot,
    entries: Vec<ListedEntry>,
}

impl Candidates {
    /// Adds a file candidate when it lies below the root and outside `_delta_log/`.
    fn push(&mut self, path: Option<Path>, modified_ms: i64, size: i64) {
        let Some(path) = path else { return };
        if path
            .parts()
            .next()
            .is_some_and(|p| p.as_ref() == "_delta_log")
        {
            return;
        }
        self.entries.push(ListedEntry {
            path,
            is_dir: false,
            modified_ms,
            size: u64::try_from(size).unwrap_or(0),
        });
    }
}

impl RowVisitor for Candidates {
    fn selected_column_names_and_types(&self) -> (&'static [ColumnName], &'static [DataType]) {
        (&COLUMNS.0, &COLUMNS.1)
    }

    fn visit<'a>(&mut self, row_count: usize, getters: &[&'a dyn GetData<'a>]) -> KernelResult<()> {
        if getters.len() != COLUMNS.0.len() {
            return Err(KernelError::internal_error(format!(
                "VACUUM LITE's log read expected {} columns, got {}",
                COLUMNS.0.len(),
                getters.len()
            )));
        }
        for row in 0..row_count {
            if let Some(path) = getters[0].get_opt(row, "remove.path")? {
                let path: &str = path;
                let at: i64 = getters[1]
                    .get_opt(row, "remove.deletionTimestamp")?
                    .unwrap_or(0);
                let size: i64 = getters[2].get_opt(row, "remove.size")?.unwrap_or(0);
                if let Some(dv) = dv(getters, 3, row)? {
                    let dv_size: i32 = getters[6]
                        .get_opt(row, "remove.deletionVector.sizeInBytes")?
                        .unwrap_or(0);
                    let file = dv_file(&self.root, &dv)?;
                    self.push(file, at, i64::from(dv_size));
                }
                let rel = relative_path(&self.root, path).map_err(to_kernel)?;
                self.push(rel, at, size);
            } else if let Some(path) = getters[7].get_opt(row, "cdc.path")? {
                let path: &str = path;
                let size: i64 = getters[8].get_opt(row, "cdc.size")?.unwrap_or(0);
                let rel = relative_path(&self.root, path).map_err(to_kernel)?;
                self.push(rel, 0, size);
            }
        }
        Ok(())
    }
}
