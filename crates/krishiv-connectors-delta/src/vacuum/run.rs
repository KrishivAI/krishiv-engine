// SPDX-License-Identifier: Apache-2.0
//! One `VACUUM` run (design `0.4-delta-D1.md` §3.2, delta-spark `VacuumCommand.gc`): the write
//! check on the opened snapshot, one clock reading for both cuts, the retention check, the valid
//! set, a listing of the root, the delete set, then either the DRY RUN rows or `VACUUM START`,
//! the deletes, `VACUUM END` and `_last_vacuum_info`.

use std::sync::Arc;
use std::time::Duration;

use delta_kernel::Snapshot;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivUnsupportedFeature, OperationCanceled,
};
use object_store::path::Path;

use super::compare::{Sorter, delete_set_sorted};
use super::retention::{self, DEFAULT_RETENTION_MS, RetentionConf};
use super::valid::{valid_paths_to, valid_set_within};
use super::{DeleteSet, HiddenNames, ListedEntry, StartInfo, delete_set, valid_set};
use crate::commit::{RetryLimits, commit};
use crate::engine::DeltaEngine;
use crate::features::{WriteProtocol, check_write};
use crate::table::{DeltaTable, hadoop_path};

/// What a `VACUUM` statement asks for, with the session's settings.
#[derive(Debug, Clone, Default)]
pub struct VacuumRequest {
    /// `RETAIN h HOURS`, when given.
    pub retain_hours: Option<f64>,
    /// `DRY RUN`.
    pub dry_run: bool,
    /// A LITE run (`LITE`, or `spark.databricks.delta.vacuum.lite.enabled` without `FULL`):
    /// candidates from the log's `remove`/`cdc` actions instead of a listing.
    pub lite: bool,
    /// The two retention settings.
    pub retention: RetentionConf,
    /// `spark.databricks.delta.vacuum.logging.enabled` (unset: by the store, [`super::logs_vacuum`]).
    pub logging: Option<bool>,
    /// Removals in flight at once (at least one).
    pub delete_concurrency: usize,
    /// The clock reading to use instead of the system clock (tests).
    pub now_ms: Option<i64>,
    /// The statement's runner, query context and spill scope: the valid set is charged to the
    /// query's pool, and over it both sides are compared in the spill mode. `None`: the hash mode,
    /// uncharged (tests and callers without a query).
    pub sorter: Option<Sorter>,
}

/// What a run gives back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VacuumOutcome {
    /// `DRY RUN`: the delete set, each path absolute and decoded (directories included), in the
    /// order the deletes would take.
    DryRun(Vec<String>),
    /// A run that deleted: the table's base path and its metrics.
    Done {
        /// The table root in its Hadoop form.
        path: String,
        /// `numFilesToDelete`.
        files_to_delete: u64,
        /// `numDeletedFiles`.
        deleted: u64,
        /// `numVacuumedDirectories` (directories listed, plus the root).
        directories: u64,
    },
}

/// Runs `VACUUM` on `table` (opened at its latest version) as `request` says.
///
/// # Errors
/// The writer allow-list's refusals; `KRISHIV_UNSUPPORTED_FEATURE` on a read-only store;
/// `DELTA_VACUUM_RETENTION_PERIOD_NEGATIVE` / `_TOO_SHORT`; the valid set's and the listing's
/// failures; a commit's failure; the first failed removal (after `VACUUM END FAILED` when the run
/// logs); `OPERATION_CANCELED`.
pub async fn vacuum(
    table: &DeltaTable,
    request: &VacuumRequest,
) -> Result<VacuumOutcome, KrishivError> {
    let engine = table.engine();
    let name = table.name().to_owned();
    let snapshot = Arc::clone(table.snapshot());
    check_write(&name, &WriteProtocol::of(&snapshot))?;
    let root_url = engine.table_root().clone();
    if matches!(root_url.scheme(), "http" | "https" | "hf") {
        return Err(KrishivUnsupportedFeature {
            feature: format!("VACUUM on the read-only store `{}`", root_url.scheme()),
        }
        .into());
    }
    let now_ms = request.now_ms.unwrap_or_else(now_ms);

    let props = snapshot.table_properties();
    let table_ms = props
        .deleted_file_retention_duration
        .map_or(DEFAULT_RETENTION_MS, millis);
    let specified = retention::specified_ms(request.retain_hours, request.retention);
    retention::check(specified, table_ms, request.retention)?;
    let cut = retention::cut_ms(now_ms, specified, table_ms);
    let iceberg = props
        .unknown_properties
        .get("delta.universalFormat.enabledFormats")
        .is_some_and(|f| f.split(',').any(|x| x.trim() == "iceberg"));
    let hidden = HiddenNames::new(&table.partition_columns(), iceberg);

    let listing = Listing::of(engine, !request.lite).await?;
    let sorter = request.sorter.as_ref();
    let (set, recorded) = if request.lite {
        let last = super::read_last_info(engine).await?;
        let scan = {
            let snapshot = Arc::clone(&snapshot);
            let name = name.clone();
            engine
                .delta_blocking(move |e| super::lite_scan(e, &snapshot, cut, last, &name))
                .await??
        };
        let set = compare(
            engine,
            &snapshot,
            cut,
            &name,
            sorter,
            scan.entries,
            &HiddenNames::none(),
        )
        .await?;
        (set, scan.end)
    } else {
        let set = compare(
            engine,
            &snapshot,
            cut,
            &name,
            sorter,
            listing.entries(),
            &hidden,
        )
        .await?;
        (set, None)
    };
    let base = hadoop_path(&root_url);

    if request.dry_run {
        let rows = set
            .entries
            .iter()
            .map(|d| format!("{base}/{}", d.path))
            .collect();
        return Ok(VacuumOutcome::DryRun(rows));
    }

    let run_id = crate::write::files::file_uuid();
    let logs = super::logs_vacuum(request.logging, &root_url);
    if logs {
        let info = StartInfo {
            retention_check: request.retention.check,
            default_retention_ms: table_ms,
            specified_retention_ms: specified,
            files_to_delete: set.entries.len() as u64,
            size_to_delete: set.size,
        };
        commit(
            engine,
            Arc::clone(&snapshot),
            super::start(&name, &run_id, &info),
            RetryLimits::default(),
        )
        .await?;
    }

    let deleted = listing
        .delete(engine, &set, request.delete_concurrency)
        .await;
    if logs {
        let done = deleted.as_ref().ok().map(|n| (*n, set.directories));
        let ended = commit(
            engine,
            Arc::clone(&snapshot),
            super::end(&name, &run_id, done),
            RetryLimits::default(),
        )
        .await;
        // A failed delete is the error reported; END's own failure only when the deletes ran.
        if deleted.is_ok() {
            ended?;
        }
    }
    let deleted = deleted?;
    super::write_last_info(engine, recorded).await?;
    Ok(VacuumOutcome::Done {
        path: base,
        files_to_delete: set.entries.len() as u64,
        deleted,
        directories: set.directories,
    })
}

/// The delete set of `entries` (§3.2 "Comparison"): in the hash mode when there is no sorter, or
/// when the valid set fits the sorter's budget; else in the spill mode (both sides sorted by
/// krishiv-exec, never an error for the size).
async fn compare(
    engine: &DeltaEngine,
    snapshot: &Arc<Snapshot>,
    cut: i64,
    name: &str,
    sorter: Option<&Sorter>,
    entries: Vec<ListedEntry>,
    hidden: &HiddenNames,
) -> Result<DeleteSet, KrishivError> {
    let hashed = {
        let snapshot = Arc::clone(snapshot);
        let name = name.to_owned();
        match sorter {
            None => Some(
                engine
                    .delta_blocking(move |e| valid_set(e, &snapshot, cut, &name))
                    .await??,
            )
            .map(|v| (v, None)),
            Some(sorter) => {
                let budget = sorter.budget();
                engine
                    .delta_blocking(move |e| valid_set_within(e, &snapshot, cut, &name, budget))
                    .await??
                    .map(|(v, r)| (v, Some(r)))
            }
        }
    };
    if let Some((valid, _held)) = hashed {
        return Ok(delete_set(entries, hidden, cut, &valid));
    }
    let Some(sorter) = sorter else {
        return Err(InternalError {
            message: "VACUUM's hash mode refused without a budget".to_owned(),
        }
        .into());
    };
    let feed_engine = engine.clone();
    let snapshot = Arc::clone(snapshot);
    let name = name.to_owned();
    delete_set_sorted(sorter, entries, hidden, cut, move |tx, abort| {
        Box::pin(async move {
            feed_engine
                .delta_blocking(move |e| valid_paths_to(e, &snapshot, cut, &name, tx, abort))
                .await?
        })
    })
    .await
}

/// The system clock in Unix milliseconds (0 before the epoch, saturating far after it).
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn millis(d: Duration) -> i64 {
    i64::try_from(d.as_millis()).unwrap_or(i64::MAX)
}

/// The listing of the root and how its entries are removed: below a local directory through an
/// anchored store, or on an object store through the engine's I/O.
enum Listing {
    #[cfg(unix)]
    Local(super::LocalListing),
    Objects {
        root: Path,
        entries: Vec<ListedEntry>,
    },
}

impl Listing {
    /// The root's store, listed when `list` is set (a LITE run lists nothing).
    async fn of(engine: &DeltaEngine, list: bool) -> Result<Self, KrishivError> {
        if let Some(dir) = engine.root().local_dir() {
            #[cfg(unix)]
            return Ok(Self::Local(if list {
                super::list_local(dir).await?
            } else {
                super::anchor_local(dir)?
            }));
            #[cfg(not(unix))]
            return Err(KrishivUnsupportedFeature {
                feature: format!("VACUUM on the local directory `{}`", dir.display()),
            }
            .into());
        }
        let root = engine.root().confine(engine.table_root())?;
        let entries = if list {
            super::list_objects(engine.io(), engine.store(), &root).await?
        } else {
            Vec::new()
        };
        Ok(Self::Objects { root, entries })
    }

    fn entries(&self) -> Vec<ListedEntry> {
        match self {
            #[cfg(unix)]
            Self::Local(l) => l.entries.clone(),
            Self::Objects { entries, .. } => entries.clone(),
        }
    }

    async fn delete(
        &self,
        engine: &DeltaEngine,
        set: &DeleteSet,
        concurrency: usize,
    ) -> Result<u64, KrishivError> {
        let cancel = engine.kernel_cancellation();
        let check = move || {
            if cancel.is_cancelled() {
                Err(OperationCanceled {}.into())
            } else {
                Ok(())
            }
        };
        match self {
            #[cfg(unix)]
            Self::Local(l) => {
                super::run_deletes(set, concurrency, check, |d| super::remove_local(l, d)).await
            }
            Self::Objects { root, .. } => {
                let io = engine.io();
                let store = io.pin(engine.store())?;
                let store = &store;
                super::run_deletes(set, concurrency, check, |d| {
                    super::remove_object(io, store, root, d)
                })
                .await
            }
        }
    }
}
