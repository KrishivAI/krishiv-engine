// SPDX-License-Identifier: Apache-2.0
//! Automatic compaction of Iceberg tables (design `0.4-ice-auto-compact.md` §4), off by default
//! (`krishiv.iceberg.autoCompact.enabled`).
//!
//! A finished write query counts the small files its commit added ([`count`]). At the end of the
//! statement, its commit durable, [`Session::compact_after_write`] asks whether the table is due
//! and runs one compaction in the statement: the partitions this process wrote since the last
//! run, packed by the table's own plan ([`RowLevelTable::plan_auto_rewrite`]), one group at a time
//! in one task and one commit. Its queries are listed as their own, naming the write's query.
//!
//! The write is done whatever becomes of the compaction: a failure or a cancellation is a warning
//! in the log. It gives way to row-level statements of this process on the table: it does not
//! start while one runs and drops its staged files when one started before its commit. One that
//! comes during the commit waits for its end and then opens the table again ([`Gated`]).
//!
//! A table whose catalog compacts it, or turns that off, is left alone whatever the settings say
//! (design §1, `CompactionOwner` of the connector); the log says so once per table.
//!
//! A streaming query that appends to such a table counts and runs the same way, in the background
//! ([`stream`]).

mod state;
#[cfg(feature = "streaming")]
pub(crate) mod stream;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::future::BoxFuture;
use krishiv_common::config::{
    Config, ConfigEntry, ConfigValue, ICEBERG_AUTO_COMPACT_ENABLED,
    ICEBERG_AUTO_COMPACT_MAX_BYTES_PER_RUN, ICEBERG_AUTO_COMPACT_MIN_FILES,
    ICEBERG_AUTO_COMPACT_TARGET_FILE_BYTES,
};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::Sink;
use krishiv_exec::planner::{
    AutoRewrite, AutoRewritePlan, RewriteBatch, RewriteCadence, RewriteCommit, RewriteOrder,
    RewriteStrategy, RowLevelWrite, TableIdentity, TableProvider, TableVersion, TableWriteOutcome,
};

pub(crate) use self::state::{AutoCompactState, ChangeGuard};
use self::state::{CommitGate, RunEnd, RunGuard};
use super::row_level::rewrite_files::PlannedRewrite;
use crate::session::{Session, internal};

/// The branch whose commits are compacted.
const MAIN: &str = "main";
/// The statement class the queries of a run are listed under.
const CLASS: &str = krishiv_sql::StatementClass::Write.name();

/// The limits of a run, from the settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    /// Small files that make a run due.
    pub(crate) min_files: u64,
    /// The size files are packed to.
    pub(crate) target_file_size: u64,
    /// The most input bytes of a run.
    pub(crate) max_bytes: u64,
}

impl Limits {
    /// The settings of `config` for batch writes; `None` when automatic compaction is off.
    pub(crate) fn of(config: &Config) -> Option<Self> {
        let on = value(config, &ICEBERG_AUTO_COMPACT_ENABLED).and_then(ConfigValue::as_bool);
        if on != Some(true) {
            return None;
        }
        Self::read(config)
    }

    /// The limits `config` sets, whether automatic compaction is on or not.
    fn read(config: &Config) -> Option<Self> {
        let value = |entry| value(config, entry);
        Some(Self {
            min_files: value(&ICEBERG_AUTO_COMPACT_MIN_FILES)
                .and_then(ConfigValue::as_int)
                .and_then(|n| u64::try_from(n).ok())?,
            target_file_size: value(&ICEBERG_AUTO_COMPACT_TARGET_FILE_BYTES)
                .and_then(ConfigValue::as_size)?,
            max_bytes: value(&ICEBERG_AUTO_COMPACT_MAX_BYTES_PER_RUN)
                .and_then(ConfigValue::as_size)?,
        })
    }

    /// The size below which a file is small: 75% of the target, as `rewrite_data_files` has it.
    fn small_below(&self) -> u64 {
        self.target_file_size / 4 * 3
    }
}

/// The value of `entry` in `config`, or its default.
fn value<'c>(config: &'c Config, entry: &'static ConfigEntry) -> Option<&'c ConfigValue> {
    config.get(entry).or(entry.default.as_ref())
}

/// [`Limits::small_below`] for batch writes; `None` when automatic compaction is off.
pub(crate) fn small_below(config: &Config) -> Option<u64> {
    Limits::of(config).map(|l| l.small_below())
}

/// What became of a run, for the one that started it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ran {
    /// It committed, and replaced files of this many bytes.
    Compacted(u64),
    /// Nothing was worth it, or the table is left alone.
    Nothing,
    /// Another writer came first: a commit conflict, or a row-level statement it gave way to.
    Lost,
    /// The action it ran in was cancelled.
    Cancelled,
    /// It failed.
    Failed,
}

/// Counts what a write query did: the files a commit on the main branch of an Iceberg table
/// added, when they are below `small_below` bytes on average.
pub(crate) fn count(state: &AutoCompactState, outcome: &TableWriteOutcome, small_below: u64) {
    if let TableWriteOutcome::Committed {
        version:
            TableVersion::Iceberg {
                table_uuid,
                ref_name,
                snapshot_id: Some(snapshot),
            },
        files_added,
        bytes_added: Some(bytes),
        ..
    } = outcome
        && ref_name == MAIN
    {
        let small = bytes
            .checked_div(*files_added)
            .is_some_and(|mean| mean < small_below);
        state.committed(table_uuid, *snapshot, if small { *files_added } else { 0 });
    }
}

/// The batch of a run, which commits only while no row-level statement of this process is listed
/// on the table.
#[derive(Debug)]
struct Gated {
    inner: Arc<dyn RewriteBatch>,
    gate: CommitGate,
    /// Set when the run gave way to a statement.
    overtaken: Arc<AtomicBool>,
}

impl Gated {
    fn begin_commit(&self) -> Result<(), KrishivError> {
        if self.gate.begin_commit() {
            Ok(())
        } else {
            Err(give_way(&self.overtaken))
        }
    }
}

/// Notes in `overtaken` that the run gives way, and the error that ends it.
fn give_way(overtaken: &AtomicBool) -> KrishivError {
    overtaken.store(true, Ordering::Relaxed);
    internal("a statement that changes the table started".to_owned())
}

impl RewriteBatch for Gated {
    fn cadence(&self) -> RewriteCadence {
        self.inner.cadence()
    }

    fn group_sink(
        &self,
        group: usize,
        request: &RowLevelWrite,
    ) -> Result<Arc<dyn Sink>, KrishivError> {
        self.inner.group_sink(group, request)
    }

    fn commit<'a>(
        &'a self,
        groups: &'a [usize],
    ) -> BoxFuture<'a, Result<RewriteCommit, KrishivError>> {
        Box::pin(async move {
            if let Err(e) = self.begin_commit() {
                // After a commit, whatever its end, the caller counts nothing as staged.
                self.inner.abort(groups).await;
                return Err(e);
            }
            self.inner.commit(groups).await
        })
    }

    fn abort<'a>(&'a self, groups: &'a [usize]) -> BoxFuture<'a, ()> {
        self.inner.abort(groups)
    }

    fn remove_dangling_deletes(&self) -> BoxFuture<'_, Result<usize, KrishivError>> {
        Box::pin(async move {
            self.begin_commit()?;
            self.inner.remove_dangling_deletes().await
        })
    }

    fn committed_outcome(&self) -> Option<TableWriteOutcome> {
        self.inner.committed_outcome()
    }
}

impl Session {
    /// Lists a row-level statement on `target` until the guard is dropped, so that no automatic
    /// compaction commits under it, and waits for one that commits now. Whether one did since the
    /// process's count of them was `seen`, so that the statement has to open the table again.
    /// `None` for a table without a UUID.
    pub(super) async fn changing_guard(
        &self,
        target: &dyn TableProvider,
        seen: u64,
    ) -> Option<(ChangeGuard, bool)> {
        let uuid = target.identity()?.table_uuid?;
        Some(self.state.runtime.auto_compact.changing(&uuid, seen).await)
    }

    /// [`Self::compact_after_write`] for a row-level statement, whose table is the one it noted.
    pub(super) async fn compact_after_change(&self, quoted: &str) {
        let target = crate::session::command_uses().and_then(|used| used.target());
        self.compact_after_write(quoted, target).await;
    }

    /// Compacts the table `quoted`, which a statement just wrote and `table` identifies, when it
    /// is on and due. Never fails: the write is done.
    pub(super) async fn compact_after_write(&self, quoted: &str, table: Option<TableIdentity>) {
        let (config, _) = self.state.conf.query_snapshot();
        let Some(limits) = Limits::of(&config) else {
            return;
        };
        let Some(TableIdentity {
            table_uuid: Some(uuid),
            reference,
            ..
        }) = table
        else {
            return;
        };
        // The write went to a branch, whose files are not the main branch's. With
        // `spark.wap.branch` set the table tells too: it may ignore the setting.
        if reference.is_some_and(|r| r != MAIN) {
            return;
        }
        let state = &self.state.runtime.auto_compact;
        if !state.is_due(&uuid, limits.min_files) {
            return;
        }
        let Some(run) = state.start(&uuid) else {
            return;
        };
        let text = match crate::session::command_row() {
            Some(cause) => format!("automatic compaction of {quoted} after query {cause}"),
            None => format!("automatic compaction of {quoted}"),
        };
        let ran = Box::pin(crate::session::as_script_statement(
            &text,
            CLASS,
            self.auto_compact(quoted, limits, run),
        ))
        .await;
        if ran == Ran::Cancelled {
            tracing::warn!(
                target: "krishiv::session",
                table = quoted,
                "the statement was cancelled during automatic compaction; its write is committed"
            );
        }
    }

    /// One run, and its end told to `run`.
    async fn auto_compact(&self, quoted: &str, limits: Limits, run: RunGuard) -> Ran {
        let overtaken = Arc::new(AtomicBool::new(false));
        match self
            .auto_compact_groups(quoted, limits, &run, &overtaken)
            .await
        {
            Ok((end, bytes)) => {
                run.finish(end);
                bytes.map_or(Ran::Nothing, Ran::Compacted)
            }
            // No failure of the table's: the next run takes the same partitions.
            Err(_) if overtaken.load(Ordering::Relaxed) => {
                tracing::debug!(
                    target: "krishiv::session",
                    table = quoted,
                    "automatic compaction gave way to a statement that changes the table"
                );
                Ran::Lost
            }
            Err(_) if crate::action::current_error().is_some() => Ran::Cancelled,
            // The user may append to the table but not read it.
            Err(error) if error.error_class() == ErrorClass::KrishivInsufficientPermissions => {
                left_alone(&run, quoted, "the user may not read it", false);
                run.finish(RunEnd::Done);
                Ran::Nothing
            }
            Err(error) => {
                run.finish(RunEnd::Failed);
                tracing::warn!(
                    target: "krishiv::session",
                    table = quoted,
                    %error,
                    "automatic compaction failed; the write before it is committed"
                );
                if error.error_class() == ErrorClass::KrishivIcebergCommitConflict {
                    Ran::Lost
                } else {
                    Ran::Failed
                }
            }
        }
    }

    /// Whether the user may still change the table `quoted`: a run commits to it, maybe long after
    /// the statement or the streaming query that asked for it was allowed to.
    async fn may_compact(&self, quoted: &str) -> Result<bool, KrishivError> {
        let env = self.query_env();
        // Asked as the write was, so that the same names count: as written, folded, and the table
        // itself when the name selects a branch.
        let text = format!("INSERT INTO {quoted} SELECT 1");
        let write = krishiv_sql::parse_statement(&text, &env.parser).map_err(|e| e.error)?;
        let class = krishiv_sql::classify(&write);
        match self.authorize_statement(&write, class, &env).await {
            Ok(()) => Ok(true),
            Err(e) if e.error_class() == ErrorClass::KrishivInsufficientPermissions => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// How the run ended, and the bytes of the files it replaced when it committed.
    async fn auto_compact_groups(
        &self,
        quoted: &str,
        limits: Limits,
        run: &RunGuard,
        overtaken: &Arc<AtomicBool>,
    ) -> Result<(RunEnd, Option<u64>), KrishivError> {
        if !self.may_compact(quoted).await? {
            left_alone(run, quoted, "the user may not change it", false);
            return Ok((RunEnd::Done, None));
        }
        let (table, columns) = self.rewrite_target(quoted, "automatic compaction").await?;
        // Another table has the name now: what the run knows is of the one that was written.
        if table.identity().and_then(|i| i.table_uuid).as_deref() != Some(run.table()) {
            left_alone(run, quoted, "another table has its name now", false);
            return Ok((RunEnd::Done, None));
        }
        let bytes = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
        let plan = table.plan_auto_rewrite(&AutoRewrite {
            target_file_size: bytes(limits.target_file_size),
            max_input_bytes: bytes(limits.max_bytes),
            snapshots: run.snapshots(),
            first: run.first(),
            stopped: crate::action::current_error,
        })?;
        let (groups, rest, batch) = match plan {
            AutoRewritePlan::Planned {
                groups,
                rest,
                batch,
            } => (groups, rest, batch),
            AutoRewritePlan::Skipped { reason, unexpected } => {
                left_alone(run, quoted, reason, unexpected);
                return Ok((RunEnd::Done, None));
            }
        };
        let mut replaced = None;
        if !groups.is_empty() {
            let check = || {
                if let Some(e) = crate::action::current_error() {
                    return Err(e);
                }
                if run.overtaken() {
                    return Err(give_way(overtaken));
                }
                Ok(())
            };
            let outcome = self
                .run_planned(
                    quoted,
                    &PlannedRewrite {
                        table: Arc::clone(&table),
                        batch: Arc::new(Gated {
                            inner: batch,
                            gate: run.gate(),
                            overtaken: Arc::clone(overtaken),
                        }),
                        groups: &groups,
                        columns: &columns,
                        order: &RewriteOrder {
                            strategy: RewriteStrategy::BinPack,
                            sort_order_id: 0,
                            keys: Vec::new(),
                        },
                        options: &BTreeMap::new(),
                        one_task: true,
                    },
                    check,
                )
                .await?;
            replaced = Some(u64::try_from(outcome.rewritten_bytes).unwrap_or(0));
        }
        let end = if rest.is_empty() {
            RunEnd::Done
        } else {
            RunEnd::More(rest)
        };
        Ok((end, replaced))
    }
}

/// Says in the log, once per table, why it is not compacted.
fn left_alone(run: &RunGuard, quoted: &str, reason: &'static str, unexpected: bool) {
    const TEXT: &str = "the table is not compacted automatically";
    if !run.is_news(reason) {
        return;
    }
    if unexpected {
        tracing::warn!(target: "krishiv::session", table = quoted, reason, "{TEXT}");
    } else {
        tracing::info!(target: "krishiv::session", table = quoted, reason, "{TEXT}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outcome(ref_name: &str, files: u64, bytes: Option<u64>) -> TableWriteOutcome {
        TableWriteOutcome::Committed {
            version: TableVersion::Iceberg {
                table_uuid: "u".to_owned(),
                ref_name: ref_name.to_owned(),
                snapshot_id: Some(7),
            },
            rows: None,
            files_added: files,
            files_removed: 0,
            bytes_added: bytes,
        }
    }

    #[test]
    fn small_files_of_the_main_branch_are_counted() {
        let due = |o: TableWriteOutcome| {
            let state = AutoCompactState::default();
            count(&state, &o, 100);
            state.is_due("u", 5)
        };
        assert!(due(outcome("main", 5, Some(499))));
        assert!(!due(outcome("main", 4, Some(4))));
        assert!(!due(outcome("main", 5, Some(500))));
        assert!(!due(outcome("audit", 5, Some(5))));
        assert!(!due(outcome("main", 5, None)));
        assert!(!due(outcome("main", 0, Some(0))));
    }

    #[test]
    fn the_settings_are_read_only_when_it_is_on() {
        let mut config = Config::new();
        assert_eq!(Limits::of(&config), None);
        assert_eq!(small_below(&config), None);
        config
            .set("krishiv.iceberg.autoCompact.enabled", "true")
            .unwrap();
        assert_eq!(
            Limits::of(&config),
            Some(Limits {
                min_files: 50,
                target_file_size: 128 << 20,
                max_bytes: 2 << 30,
            })
        );
        assert_eq!(small_below(&config), Some(96 << 20));
    }
}
