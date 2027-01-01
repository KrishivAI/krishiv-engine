// SPDX-License-Identifier: Apache-2.0
//! One `VACUUM` run (design `0.4-delta-D1.md` §3.2, delta-spark `VacuumCommand.gc`): the write
//! check on the opened snapshot, one clock reading for both cuts, the retention check, the valid
//! set, a listing of the root, the delete set, then either the DRY RUN rows or `VACUUM START`,
//! the deletes, `VACUUM END` and `_last_vacuum_info`.
//!
//! Each of the two commits starts from the table's latest snapshot, as delta-spark's two
//! transactions do: a metadata change committed while the run lists or deletes is not a conflict.
//! What follows the deletes runs apart from the statement's cancellation, within a time bound, so a
//! `VACUUM START` is not left without its `VACUUM END`.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use delta_kernel::Snapshot;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivObjectStoreRequestFailed, KrishivUnsupportedFeature,
    OperationCanceled,
};
use krishiv_exec::CancellationToken;
use object_store::path::Path;

use super::compare::{Sorter, delete_set_sorted};
use super::own_spelling::keep_own_spelling;
use super::retention::{self, RETENTION_PROPERTY, RetentionConf};
use super::valid::{valid_rows_to, valid_set_within};
use super::{
    DeleteSet, Doomed, HiddenNames, HistoryFloor, Horizon, Inventory, ListedEntry, Origin,
    StartInfo, delete_set_of, valid_set,
};
use crate::commit::{RetryLimits, commit, latest_snapshot};
use crate::engine::DeltaEngine;
use crate::features::{WriteProtocol, check_write};
use crate::table::{DeltaTable, hadoop_path, inventory_base};
use crate::write::sink::CancelOnDrop;

/// The time `VACUUM END` `FAILED` may take: the statement already has its error, and may have been
/// cancelled.
const FAILED_END_BUDGET: Duration = Duration::from_secs(30);
/// The time `VACUUM END` `COMPLETED` may take.
const END_BUDGET: Duration = Duration::from_secs(300);
/// The time `_last_vacuum_info` may take: the run is complete and the user waits for it only.
const LAST_INFO_BUDGET: Duration = Duration::from_secs(30);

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
    /// `USING INVENTORY`: the candidates, instead of a listing or a LITE run's log actions.
    pub inventory: Option<Inventory>,
    /// The readers whose history stays, each at its own version ([`super::floor`]); no `RETAIN`
    /// value overrides them. Empty: delta-spark's run.
    pub floors: Vec<HistoryFloor>,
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
    /// Runs before each removal; its error stops the run as a removal's would.
    #[cfg(test)]
    pub(crate) before_delete: Option<BeforeDelete>,
    /// The write of `_last_vacuum_info` never ends, under a budget of a few milliseconds.
    #[cfg(test)]
    pub(crate) last_info_stalls: bool,
}

/// A test's step before each removal.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct BeforeDelete(pub(crate) Arc<RemovalStep>);

#[cfg(test)]
type RemovalStep = dyn Fn(&super::Doomed) -> Result<(), KrishivError> + Send + Sync;

#[cfg(test)]
impl std::fmt::Debug for BeforeDelete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BeforeDelete")
    }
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
/// `DELTA_VACUUM_RETENTION_PERIOD_NEGATIVE` / `_TOO_SHORT`; a retention property that does not parse
/// ([`retention::table_ms`]); the inventory's (`DELTA_INVALID_INVENTORY_SCHEMA`, a NULL field, its
/// query's own failure); the valid set's and the listing's failures, the query's memory error when
/// its pool cannot hold the listing; a commit's failure; what stopped the deletes (after
/// `VACUUM END` `FAILED` when the run logs), `OPERATION_CANCELED` included. A single path that
/// cannot be removed is logged and not counted, and so is a `_last_vacuum_info` that cannot be
/// written.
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
    let table_ms = retention::table_ms(
        snapshot
            .table_configuration()
            .metadata()
            .configuration()
            .get(RETENTION_PROPERTY)
            .map(String::as_str),
    )?;
    let specified = retention::specified_ms(request.retain_hours, request.retention);
    retention::check(specified, table_ms, request.retention)?;
    let cut = retention::cut_ms(now_ms, specified, table_ms);
    let iceberg = props
        .unknown_properties
        .get("delta.universalFormat.enabledFormats")
        .is_some_and(|f| f.split(',').any(|x| x.trim() == "iceberg"));
    let hidden = HiddenNames::new(&table.partition_columns(), iceberg);

    let keep = if request.floors.is_empty() {
        Horizon::at(cut)
    } else {
        let snapshot = Arc::clone(&snapshot);
        let floors = request.floors.clone();
        let name = name.clone();
        engine
            .delta_blocking(move |e| super::horizon(e, &snapshot, cut, &floors, &name))
            .await??
    };

    let mut listing = Listing::of(engine, !request.lite && request.inventory.is_none()).await?;
    let sorter = request.sorter.as_ref();
    let (set, recorded) = if let Some(inventory) = &request.inventory {
        inventory.check()?;
        // delta-spark records it for an inventory run too (golden `lite_conf`; `all` records `{}`).
        let recorded = if request.lite {
            let last = super::read_last_info(engine).await?;
            let snapshot = Arc::clone(&snapshot);
            let name = name.clone();
            let end = engine
                .delta_blocking(move |e| super::newest_before(e, &snapshot, cut, &name))
                .await??;
            keep.lite_end(end, last)
        } else {
            None
        };
        let entries = inventory
            .entries(&inventory_base(&root_url), &hidden, sorter)
            .await?;
        // The hidden names are dropped already, by the inventory's own rule.
        let none = HiddenNames::none();
        let set = compare(
            engine,
            &snapshot,
            &keep,
            &name,
            sorter,
            (Origin::Inventory, entries),
            &none,
        )
        .await?;
        (set, recorded)
    } else if request.lite {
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
            &keep,
            &name,
            sorter,
            (Origin::Listing, scan.entries),
            &HiddenNames::none(),
        )
        .await?;
        (set, keep.lite_end(scan.end, last))
    } else {
        let set = compare(
            engine,
            &snapshot,
            &keep,
            &name,
            sorter,
            (Origin::Listing, listing.take_entries()),
            &hidden,
        )
        .await?;
        (set, None)
    };
    // The log and an inventory may write a path in another way than the directory does.
    let set = if request.lite || request.inventory.is_some() {
        keep_own_spelling(engine, set).await?
    } else {
        set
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
            latest_snapshot(engine, &name).await?,
            super::start(&name, &run_id, &info),
            RetryLimits::default(),
        )
        .await?;
    }

    #[cfg(test)]
    let before = request.before_delete.clone();
    let before_delete = move |doomed: &Doomed| -> Result<(), KrishivError> {
        #[cfg(test)]
        if let Some(step) = &before {
            (step.0)(doomed)?;
        }
        let _ = doomed;
        Ok(())
    };
    let deleted = listing
        .delete(
            engine,
            sorter,
            &set,
            request.delete_concurrency,
            before_delete,
        )
        .await;
    if logs {
        let done = deleted.as_ref().ok().map(|n| (*n, set.directories));
        let budget = if done.is_some() {
            END_BUDGET
        } else {
            FAILED_END_BUDGET
        };
        let staged = super::end(&name, &run_id, done);
        let table = name.clone();
        let ended = detached(engine, "VACUUM END", budget, move |engine| async move {
            let latest = latest_snapshot(&engine, &table).await?;
            commit(&engine, latest, staged, RetryLimits::default())
                .await
                .map(drop)
        })
        .await;
        // What stopped the deletes is the error reported; END's own only when they ended.
        match ended {
            Err(e) if deleted.is_ok() => return Err(e),
            Err(e) => {
                tracing::warn!(error = %e, table = name, "could not commit VACUUM END FAILED");
            }
            Ok(()) => {}
        }
    }
    let deleted = deleted?;
    #[cfg(test)]
    let (budget, stalls) = if request.last_info_stalls {
        (Duration::from_millis(5), true)
    } else {
        (LAST_INFO_BUDGET, false)
    };
    #[cfg(not(test))]
    let budget = LAST_INFO_BUDGET;
    let written = detached(
        engine,
        "_last_vacuum_info",
        budget,
        move |engine| async move {
            #[cfg(test)]
            if stalls {
                std::future::pending::<()>().await;
            }
            super::write_last_info(&engine, recorded).await
        },
    )
    .await;
    // The files are gone and END is committed: the run is complete whatever becomes of this file.
    if let Err(e) = written {
        tracing::warn!(error = %e, table = name, "could not write _last_vacuum_info");
    }
    Ok(VacuumOutcome::Done {
        path: base,
        files_to_delete: set.entries.len() as u64,
        deleted,
        directories: set.directories,
    })
}

/// Runs `work` on an engine of its own, which the statement's cancellation does not reach, on a task
/// that goes on when the statement's future is dropped, for at most `budget`.
///
/// # Errors
/// `work`'s; `KRISHIV_OBJECT_STORE_REQUEST_FAILED` naming the table root and `what` past `budget`.
async fn detached<F, Fut>(
    engine: &DeltaEngine,
    what: &'static str,
    budget: Duration,
    work: F,
) -> Result<(), KrishivError>
where
    F: FnOnce(DeltaEngine) -> Fut,
    Fut: Future<Output = Result<(), KrishivError>> + Send + 'static,
{
    let token = Arc::new(CancellationToken::new());
    let work = work(engine.detached(Arc::clone(&token)));
    let failed = |reason: String| -> KrishivError {
        KrishivObjectStoreRequestFailed {
            path: hadoop_path(engine.table_root()),
            attempts: "1".to_owned(),
            reason,
        }
        .into()
    };
    // The task outlives a dropped statement until the cancel reaches it, so the statement stays
    // not ended for that long: the counts go with it, and with the pool work it starts.
    let in_flight = engine.in_flight();
    let kept = krishiv_exec::kept();
    let task = engine.handle().spawn(async move {
        let _in_flight = in_flight;
        let _cancel = CancelOnDrop(token);
        let run = tokio::time::timeout(budget, work);
        match kept {
            Some(kept) => krishiv_exec::keeping(kept, run).await,
            None => run.await,
        }
    });
    match task.await {
        Ok(Ok(done)) => done,
        Ok(Err(_)) => Err(failed(format!("{what} did not finish within {budget:?}"))),
        Err(e) => Err(failed(format!("{what} did not finish: {e}"))),
    }
}

/// The delete set of `entries` (§3.2 "Comparison"): in the hash mode when there is no sorter, or
/// when the valid set, the replay's keys and the grouping fit the sorter's budget; else in the spill
/// mode (both sides sorted by krishiv-exec). `entries` are charged to the query's pool in both: only
/// a listing the pool cannot hold is an error for the size.
async fn compare(
    engine: &DeltaEngine,
    snapshot: &Arc<Snapshot>,
    keep: &Horizon,
    name: &str,
    sorter: Option<&Sorter>,
    (origin, entries): (Origin, Vec<ListedEntry>),
    hidden: &HiddenNames,
) -> Result<DeleteSet, KrishivError> {
    let listing_bytes: usize = entries.iter().map(entry_bytes).sum();
    let mut listing_held = sorter.map(|s| s.budget("VacuumListing"));
    if let Some(held) = &mut listing_held {
        held.try_grow(listing_bytes).map_err(KrishivError::from)?;
    }
    let hashed = {
        let snapshot = Arc::clone(snapshot);
        let name = name.to_owned();
        let keep = keep.clone();
        match sorter {
            None => Some(
                engine
                    .delta_blocking(move |e| valid_set(e, &snapshot, &keep, &name))
                    .await??,
            )
            .map(|v| (v, None)),
            Some(sorter) => {
                let budget = sorter.budget("VacuumValidSet");
                engine
                    .delta_blocking(move |e| valid_set_within(e, &snapshot, &keep, &name, budget))
                    .await??
                    .map(|(v, r)| (v, Some(r)))
            }
        }
    };
    if let Some((valid, mut held)) = hashed {
        // `delete_set` keeps each path twice more while it groups (the newest entries, the rows).
        let fits = held
            .as_mut()
            .is_none_or(|r| r.try_grow(listing_bytes.saturating_mul(2)).is_ok());
        if fits {
            return Ok(delete_set_of(origin, entries, hidden, keep.cut_ms, &valid));
        }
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
    let cut = keep.cut_ms;
    let keep = keep.clone();
    delete_set_sorted(sorter, origin, entries, hidden, cut, move |tx, stop| {
        Box::pin(async move {
            feed_engine
                .delta_blocking(move |e| valid_rows_to(e, &snapshot, &keep, &name, tx, &stop))
                .await?
        })
    })
    .await
}

/// What a listed entry is charged as.
pub(super) fn entry_bytes(entry: &ListedEntry) -> usize {
    entry.path.as_ref().len() + size_of::<ListedEntry>()
}

/// The system clock in Unix milliseconds (0 before the epoch, saturating far after it).
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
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

    /// Moves the entries out: the deletes need only the store and the root.
    fn take_entries(&mut self) -> Vec<ListedEntry> {
        match self {
            #[cfg(unix)]
            Self::Local(l) => std::mem::take(&mut l.entries),
            Self::Objects { entries, .. } => std::mem::take(entries),
        }
    }

    async fn delete(
        &self,
        engine: &DeltaEngine,
        sorter: Option<&Sorter>,
        set: &DeleteSet,
        concurrency: usize,
        before: impl Fn(&Doomed) -> Result<(), KrishivError>,
    ) -> Result<u64, KrishivError> {
        let before = &before;
        let cancel = engine.kernel_cancellation();
        // A statement deadline cancels only the query's context, not the engine's token.
        let query = sorter.map(Sorter::query);
        let check = move || {
            if let Some(query) = query {
                query.check_cancelled()?;
            }
            if cancel.is_cancelled() {
                Err(OperationCanceled {}.into())
            } else {
                Ok(())
            }
        };
        match self {
            #[cfg(unix)]
            Self::Local(l) => {
                super::run_deletes(set, concurrency, check, |d| async move {
                    before(&d)?;
                    super::remove_local(l, set.origin, d).await
                })
                .await
            }
            Self::Objects { root, .. } => {
                let io = engine.io();
                let store = io.pin(engine.store())?;
                let store = &store;
                super::run_deletes(set, concurrency, check, |d| async move {
                    before(&d)?;
                    super::remove_object(io, store, root, d).await
                })
                .await
            }
        }
    }
}
