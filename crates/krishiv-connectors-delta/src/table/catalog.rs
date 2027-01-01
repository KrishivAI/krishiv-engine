// SPDX-License-Identifier: Apache-2.0
//! The snapshot of a table whose commits a catalog arbitrates (Delta's `catalogManaged` feature):
//! the catalog names the latest version and the commits not yet published to `_delta_log`; the
//! version read is the catalog's, whatever the log holds.

use std::collections::BTreeMap;

use delta_kernel::{FileMeta, KernelError, LogPath, Snapshot, SnapshotRef, StorageHandler as _};
use krishiv_common::error::KrishivError;

use super::missing_table_error;
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::{snapshot_error, table_operation};

/// One commit a catalog holds: a file of `_delta_log/_staged_commits/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogCommit {
    /// The version the commit made.
    pub version: u64,
    /// The file's bare name in `_delta_log/_staged_commits/`.
    pub file_name: String,
    /// The file's modification time, in milliseconds since the epoch.
    pub last_modified: i64,
    /// The file's size in bytes.
    pub size: u64,
}

/// What a catalog says of one table's commits. It must be asked before the table is opened: the
/// catalog drops a commit only once `_delta_log` holds it, so a log read afterwards has every
/// commit the answer leaves out.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogTail {
    /// The commits the catalog holds, oldest first.
    pub commits: Vec<CatalogCommit>,
    /// The latest version the catalog has accepted; `None` or 0 without commits when it has
    /// accepted none (the table's first commit is written to the log directly).
    pub latest_version: Option<u64>,
}

/// The snapshot of the table `label` at `version`, or at the catalog's latest version. The flag is
/// true when the table is catalog-managed.
///
/// # Errors
/// `UNSUPPORTED_FEATURE.TABLE_OPERATION` when the commits of the catalog and the log together do
/// not reach the catalog's latest version without a gap; the errors of opening a table otherwise.
pub(super) fn catalog_snapshot(
    e: &DeltaEngine,
    root: &str,
    tail: &CatalogTail,
    version: Option<u64>,
    label: &str,
) -> Result<(SnapshotRef, bool), KrishivError> {
    let failed = |err: &KernelError| {
        missing_table_error(e, root, false, label).unwrap_or_else(|| snapshot_error(err, label))
    };
    let latest = match tail.latest_version {
        Some(latest) if latest > 0 => latest,
        _ if !tail.commits.is_empty() => return Err(incomplete(label)),
        // The catalog has accepted no commit. The table may not be catalog-managed at all: the
        // kernel opens it plainly then, and refuses a catalog-managed one without a version.
        _ => {
            let mut builder =
                Snapshot::builder_for(root).with_cancellation_token(e.kernel_cancellation());
            if let Some(v) = version {
                builder = builder.at_version(v);
            }
            match builder.build(e) {
                Ok(snapshot) => return Ok((snapshot, false)),
                Err(err)
                    if matches!(err.without_backtrace(), KernelError::MaxCatalogVersion(_)) => {}
                Err(err) => return Err(failed(&err)),
            }
            // Every commit is in the log, so the log's latest is the table's.
            let log = LogFiles::list(e, 0, label)?;
            match log.commits.last_key_value() {
                Some((latest, _)) => *latest,
                None => return Err(incomplete(label)),
            }
        }
    };
    let log_tail = log_tail(e, tail, latest, label)?;
    let target = version.unwrap_or(latest);
    // The version is pinned: a commit published since the catalog answered is not read.
    let snapshot = Snapshot::builder_for(root)
        .with_cancellation_token(e.kernel_cancellation())
        .with_log_tail(log_tail)
        .with_max_catalog_version(latest)
        .at_version(target)
        .build(e);
    let snapshot = match snapshot {
        Ok(snapshot) => snapshot,
        // A version from before the table became catalog-managed: the kernel takes no catalog
        // version for it, and the published log alone holds it. `false` has the caller check it
        // as any other table, so a catalog-managed one read this way is still refused.
        Err(err)
            if target < latest
                && matches!(err.without_backtrace(), KernelError::MaxCatalogVersion(_)) =>
        {
            let snapshot = Snapshot::builder_for(root)
                .with_cancellation_token(e.kernel_cancellation())
                .at_version(target)
                .build(e)
                .map_err(|err| failed(&err))?;
            return Ok((snapshot, false));
        }
        Err(err) => return Err(failed(&err)),
    };
    if snapshot.version() != target {
        return Err(incomplete(label));
    }
    Ok((snapshot, true))
}

/// The catalog's commits as the kernel's log tail, once the log is known to join them: the tail
/// ends at `latest`, has no gap, and starts at version 0 or on a log that holds the version below
/// (as a commit or under a checkpoint). A commit that is also published is read from the log,
/// where it stays; its staged file may be deleted at any time.
fn log_tail(
    e: &DeltaEngine,
    tail: &CatalogTail,
    latest: u64,
    label: &str,
) -> Result<Vec<LogPath>, KrishivError> {
    let contiguous = tail
        .commits
        .windows(2)
        .all(|w| matches!(w, [a, b] if a.version.checked_add(1) == Some(b.version)));
    let ends = tail.commits.last().is_none_or(|c| c.version == latest);
    if !contiguous || !ends {
        return Err(incomplete(label));
    }
    // The version the log must supply; none when the catalog holds the whole table.
    let below = match tail.commits.first() {
        Some(first) => first.version.checked_sub(1),
        None => Some(latest),
    };
    let log = LogFiles::list(e, below.unwrap_or(0), label)?;
    if let Some(below) = below
        && !log.commits.contains_key(&below)
        && !log.checkpoints.iter().any(|c| (below..=latest).contains(c))
    {
        return Err(incomplete(label));
    }
    tail.commits
        .iter()
        .map(|c| match log.commits.get(&c.version) {
            Some(published) => LogPath::try_new(published.clone()),
            None => LogPath::staged_commit(
                e.table_root().clone(),
                &c.file_name,
                c.last_modified,
                c.size,
            ),
        })
        .collect::<Result<_, _>>()
        .map_err(|err| from_kernel(&err, label))
}

/// The refusal of a catalog-managed table whose commits are not all found.
fn incomplete(label: &str) -> KrishivError {
    table_operation(
        label,
        "reading a catalog-managed Delta table whose catalog and `_delta_log` do not hold every commit up to the catalog's latest version",
    )
}

/// The published commits and checkpoints of `_delta_log` from one version on.
struct LogFiles {
    commits: BTreeMap<u64, FileMeta>,
    checkpoints: Vec<u64>,
}

impl LogFiles {
    fn list(e: &DeltaEngine, from: u64, label: &str) -> Result<Self, KrishivError> {
        let failed = |err: KernelError| from_kernel(&err, label);
        let log = e
            .table_root()
            .join("_delta_log/")
            .map_err(|err| failed(KernelError::generic(err.to_string())))?;
        let start = log
            .join(&format!("{from:020}"))
            .map_err(|err| failed(KernelError::generic(err.to_string())))?;
        let mut files = Self {
            commits: BTreeMap::new(),
            checkpoints: Vec::new(),
        };
        for meta in e.storage().list_from(&start).map_err(failed)? {
            let meta = meta.map_err(failed)?;
            // Files of the log itself only: not those of its folders.
            let Some(name) = meta.location.path().strip_prefix(log.path()) else {
                continue;
            };
            let Some((version, rest)) = name.split_once('.') else {
                continue;
            };
            if version.len() != 20 || !version.bytes().all(|b| b.is_ascii_digit()) {
                continue;
            }
            let Ok(version) = version.parse::<u64>() else {
                continue;
            };
            if rest == "json" {
                files.commits.insert(version, meta);
            } else if rest.starts_with("checkpoint.") {
                files.checkpoints.push(version);
            }
        }
        Ok(files)
    }
}
