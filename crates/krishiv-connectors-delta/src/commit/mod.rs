// SPDX-License-Identifier: Apache-2.0
//! Commits, conflicts and retry (design note P3-T021 section 5, PR-37a's named deliverable).
//!
//! [`commit`] takes what a write or DML statement staged (the add rows of the files it wrote,
//! the scan rows of the files it removes, what it read) and commits it on the snapshot it read:
//!
//! 1. Krishiv's writer allow-list ([`crate::features::check_write`]) first.
//! 2. One kernel transaction per attempt, built on the log pool with the `FileSystemCommitter`
//!    (a `put_if_absent` of the next commit file), carrying `commitInfo.tags."krishiv.writeId"`
//!    (the write's id, fixed for all attempts), `isolationLevel` (`Serializable`;
//!    `SnapshotIsolation` for `OPTIMIZE` and `REORG`, as Delta) and `readVersion`. A table the
//!    kernel refuses to write although it uses none of the features in
//!    the way (writer versions 3 to 6, or 7 listing one), and every commit with
//!    `krishiv.experimental.delta.ownCommit`, takes Krishiv's own path (`own`) instead: the same
//!    actions, built without a kernel transaction; an unclear put is sent again, not raised.
//! 3. A lost race (`Conflicted`) reads every newer commit ([`winner`]): one carrying this write's
//!    id means the commit landed; otherwise each is checked in order ([`conflict`]), and the
//!    transaction is built again on the snapshot **at the last checked version**, never at the
//!    latest one, so a commit that lands meanwhile is checked on the next round.
//! 4. Any other failure of an attempt (a store failure, or an error from the kernel's commit,
//!    which can come after the commit file was written) first runs the **landed check**: the
//!    commits from the read version on are searched for this write's id. Found means success;
//!    not found raises the failure, as Delta raises a store failure (a kernel error before the
//!    put is deterministic, so retrying it would only spin). The landed check runs on the log
//!    pool, so a query cancelled by then raises `OPERATION_CANCELED` without it: the commit's
//!    outcome is then unknown (a put that started always ran to its end).
//!
//! Attempts are bounded by Delta's `spark.databricks.delta.maxCommitAttempts` (attempts = max +
//! 1, as Delta counts) and a total time ([`RetryLimits`]), checked after each lost race before
//! its winners are checked; exhausting either is `DELTA_MAX_COMMIT_RETRIES_EXCEEDED` with
//! Delta's parameters (the failed version is the one last attempted). Between conflicted attempts the
//! loop waits 100 ms to 60 s, doubling, with jitter; the wait ends early when the query is
//! cancelled.
//!
//! # Known differences
//! - Delta retries with no wait between attempts and no time bound; Krishiv has both.
//! - Delta's idempotency key is `commitInfo.txnId`; the kernel owns that field and regenerates it
//!   per attempt, so Krishiv's is the `krishiv.writeId` tag (ADR 0014 update 2026-11-13).
//! - Every commit that changes data is checked at Serializable, also on a table whose stored level is
//!   `WriteSerializable` (stricter, never looser).

pub mod actions;
pub mod column_mapping;
mod committer;
pub mod conflict;
pub mod fence;
pub(crate) mod metadata;
mod own;
pub(crate) use own::{check_writable, in_use, kernel_refuses, plannable};
pub(crate) mod prepared;
pub(crate) mod protocol;
pub(crate) mod replace;
mod run;
pub mod winner;
pub mod writer;

use std::collections::HashMap;
use std::time::Duration;

use arrow_array::RecordBatch;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::expressions::PredicateRef;
use krishiv_exec::planner::IngestMarks;

pub use self::run::commit;
pub(crate) use self::run::{
    CommitFailure, WINNERS_PER_READ, commit_info, commit_info_schema, commit_known,
    held_ingest_mark, latest_snapshot, map_row, replace_lost, with_record_counts, write_id_row,
    write_id_schema,
};
use self::winner::FileAction;

/// The commitInfo tag holding a write's id.
pub const WRITE_ID_TAG: &str = "krishiv.writeId";

/// What a statement read of the table it commits to, for every scan of it (section 5.1).
#[derive(Debug, Clone, Default)]
pub struct ReadSet {
    /// It read the whole table (some scan had no partition conjunct).
    pub whole_table: bool,
    /// The partition-column conjuncts pushed to the kernel scans, one predicate per scan, over
    /// the partition columns' names.
    pub predicates: Vec<PredicateRef>,
    /// The files the scans' metadata returned, with their partition values.
    pub files: Vec<FileAction>,
    /// The app ids of `txn` lookups.
    pub app_ids: Vec<String>,
}

impl ReadSet {
    /// Whether the statement read the table at all.
    #[must_use]
    pub fn reads_table(&self) -> bool {
        self.whole_table || !self.predicates.is_empty() || !self.files.is_empty()
    }
}

/// The isolation level of every commit that changes data.
const SERIALIZABLE: &str = "Serializable";

/// The operation a commit records (`commitInfo.operation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOperation {
    /// `WRITE`: append, overwrite, `replaceWhere`.
    Write,
    /// `DELETE`.
    Delete,
    /// `UPDATE`.
    Update,
    /// `MERGE`.
    Merge,
    /// `ALTER TABLE`: a metadata-only commit of kernel schema operations
    /// ([`actions::SchemaOp`]); committed with `dataChange = false`.
    AlterTable,
    /// Another operation name, recorded verbatim (`SET TBLPROPERTIES`, `CHANGE COLUMN`,
    /// `UPGRADE PROTOCOL`, …): for commits of injected actions ([`actions`]). Never one of the
    /// names above or a create/replace name (the kernel refuses those).
    Custom(&'static str),
    /// `OPTIMIZE`: files rewritten into other files with the same rows
    /// ([`CommitOperation::rearranges`]).
    Optimize,
    /// `REORG`: as [`CommitOperation::Optimize`], for `REORG TABLE … APPLY (PURGE)`.
    Reorg,
    /// `VACUUM START`: no actions, before a VACUUM's deletes.
    VacuumStart,
    /// `VACUUM END`: no actions, after a VACUUM's deletes (`status` `COMPLETED` or `FAILED`).
    VacuumEnd,
}

impl CommitOperation {
    fn kernel(self) -> delta_kernel::transaction::UpdateTableOperation {
        use delta_kernel::transaction::UpdateTableOperation as K;
        match self {
            Self::Write => K::Write,
            Self::Delete => K::Delete,
            Self::Update => K::Update,
            Self::Merge => K::Merge,
            Self::AlterTable => K::AlterTable,
            Self::Custom(name) => K::Custom(name.to_owned()),
            Self::Optimize => K::Optimize,
            Self::Reorg => K::Custom("REORG".to_owned()),
            Self::VacuumStart => K::Custom("VACUUM START".to_owned()),
            Self::VacuumEnd => K::Custom("VACUUM END".to_owned()),
        }
    }

    /// The kernel's `data_change` flag for the operation.
    fn data_change(self) -> bool {
        !matches!(self, Self::AlterTable) && !self.rearranges()
    }

    /// Whether the commit only moves rows between files (`dataChange = false`). Delta commits
    /// it at `SnapshotIsolation`: files a winner added never conflict with it, only the removal
    /// of a file it read.
    #[must_use]
    pub fn rearranges(self) -> bool {
        matches!(self, Self::Optimize | Self::Reorg)
    }

    /// `commitInfo.isolationLevel` of the operation.
    fn isolation_level(self) -> &'static str {
        if self.rearranges() {
            "SnapshotIsolation"
        } else {
            SERIALIZABLE
        }
    }
}

/// Files a commit removes: rows of the kernel's scan metadata, as its scan returned them, and
/// which of them are removed.
#[derive(Debug, Clone, PartialEq)]
pub struct StagedRemoves {
    /// The scan metadata rows (`path`, `fileConstantValues.partitionValues`, …).
    pub scan_rows: RecordBatch,
    /// One flag per row: removed or not.
    pub selection: Vec<bool>,
}

/// What a statement commits.
#[derive(Debug, Clone)]
pub struct StagedCommit {
    /// The table's name or path, for messages.
    pub table: String,
    /// The write's id (a UUID), fixed for all attempts.
    pub write_id: String,
    /// The caller's idempotency key (`krishiv.write.idempotencyKey`, E34): recorded as a `txn`
    /// action (app id [`idempotency_app_id`], version 1); a table whose snapshot has it already
    /// gets no commit ([`Committed::deduplicated`]).
    pub idempotency_key: Option<String>,
    /// The push-ingest marks this commit moves (design `0.4-push-ingest` §4): a `txn` action
    /// each (app id [`ingest_app_id`], the offset as its version), written only on a snapshot that
    /// still holds every expected offset.
    pub ingest_marks: IngestMarks,
    /// The operation.
    pub operation: CommitOperation,
    /// `commitInfo.operationParameters`, already stringified.
    pub operation_parameters: Vec<(String, Option<String>)>,
    /// `commitInfo.operationMetrics`, already stringified.
    pub operation_metrics: Vec<(String, Option<String>)>,
    /// Rows of the files written, in the kernel's `add_files_schema`.
    pub adds: Vec<RecordBatch>,
    /// The files removed.
    pub removes: Vec<StagedRemoves>,
    /// The scan metadata rows of the files whose deletion vector is replaced (selected: those
    /// files), committed through the kernel's `update_deletion_vectors`: a remove of each with
    /// its old vector and an add with the new one.
    pub dv_updates: Vec<StagedRemoves>,
    /// The new deletion vector of each file of `dv_updates`, by the path the log names.
    pub dv_descriptors: HashMap<String, DeletionVectorDescriptor>,
    /// What the statement read of the table.
    pub read_set: ReadSet,
    /// `commitInfo.userMetadata`: Delta's `userMetadata` write option.
    pub user_metadata: Option<String>,
    /// A streaming sink's commit (an MV sink's, design `0.4-M3-lake-mvs.md` §3.2): its `txn`
    /// and tags, and the sink's conflict rule in place of the read set's.
    pub sink: Option<SinkTxn>,
    /// The actions beyond files the commit writes: kernel schema operations and the actions
    /// Krishiv writes itself ([`actions`]).
    pub actions: actions::TableActions,
}

/// A streaming sink's commit (commit protocol D-8): a `txn` action `(app_id, version)` and
/// extra `commitInfo.tags`. With one, the commit is not a blind append and its winners are
/// checked by the sink's rule (see [`conflict`]): a winner carrying `app_id` at `version` or
/// above means the group already landed (the commit is [`Committed::deduplicated`]), a
/// winner carrying `app_id` below it is the sink's own and passes, a winner that changes no
/// data (a compaction) passes, and any other data-changing winner conflicts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkTxn {
    /// The `txn` app id (`<query id>/<sink id>`).
    pub app_id: String,
    /// The `txn` version: the epoch.
    pub version: i64,
    /// Extra `commitInfo.tags`, after the write id's.
    pub tags: Vec<(String, String)>,
    /// The writer's `txn` ([`writer`]). Every attempt is refused when the sink's newest commit
    /// is of a run outside its lineage, before the epoch is compared. Its tag is in `tags`.
    pub writer: Option<writer::WriterTxn>,
    /// The writer token's `txn`s ([`fence`]), checked on every attempt beside `writer`. Its tag
    /// is in `tags`.
    pub fence: Option<fence::FenceTxn>,
}

/// The bounds of the commit loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryLimits {
    /// Delta's `spark.databricks.delta.maxCommitAttempts`: up to this many retries, so one more
    /// attempt in all.
    pub max_attempts: u64,
    /// The total time of all attempts (`krishiv.write.commitRetryTimeout`).
    pub timeout: Duration,
    /// The first wait after a conflicted attempt.
    pub backoff_min: Duration,
    /// The longest wait.
    pub backoff_max: Duration,
    /// Commit with Krishiv's own commit path also where the kernel's transaction could
    /// (`krishiv.experimental.delta.ownCommit`). A commit that changes the table's columns
    /// still goes through the kernel.
    pub own_commit: bool,
}

/// Delta's default `maxCommitAttempts`.
pub const DEFAULT_MAX_COMMIT_ATTEMPTS: u64 = 10_000_000;

impl Default for RetryLimits {
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_MAX_COMMIT_ATTEMPTS,
            timeout: Duration::from_secs(30 * 60),
            backoff_min: Duration::from_millis(100),
            backoff_max: Duration::from_secs(60),
            own_commit: false,
        }
    }
}

impl RetryLimits {
    /// The limits `config` sets: `krishiv.delta.maxCommitAttempts` (Spark's
    /// `spark.databricks.delta.maxCommitAttempts`) and `krishiv.write.commitRetryTimeout`, and
    /// the commit path (`krishiv.experimental.delta.ownCommit`); the backoff keeps its defaults.
    #[must_use]
    pub fn from_config(config: &krishiv_common::config::Config) -> Self {
        use krishiv_common::config::{
            DELTA_MAX_COMMIT_ATTEMPTS, DELTA_OWN_COMMIT, WRITE_COMMIT_RETRY_TIMEOUT,
        };
        let d = Self::default();
        Self {
            max_attempts: config
                .get(&DELTA_MAX_COMMIT_ATTEMPTS)
                .and_then(krishiv_common::config::ConfigValue::as_int)
                .and_then(|n| u64::try_from(n).ok())
                .unwrap_or(d.max_attempts),
            timeout: config
                .get(&WRITE_COMMIT_RETRY_TIMEOUT)
                .and_then(krishiv_common::config::ConfigValue::as_duration)
                .unwrap_or(d.timeout),
            own_commit: config
                .get(&DELTA_OWN_COMMIT)
                .and_then(krishiv_common::config::ConfigValue::as_bool)
                .unwrap_or(d.own_commit),
            ..d
        }
    }
}

/// A commit that landed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Committed {
    /// Its version.
    pub version: u64,
    /// Attempts made.
    pub attempts: u64,
    /// It was found by the landed check after a lost answer, not reported by the commit.
    pub found_by_landed_check: bool,
    /// Commits since the last checkpoint, when the commit reported it (section 4.3).
    pub commits_since_checkpoint: Option<u64>,
    /// The idempotency key, or a sink's `txn` at this epoch or above, was already committed:
    /// nothing was written, `version` is the table version the lookup saw, and the
    /// statement's data files are orphans.
    pub deduplicated: bool,
}

/// The `txn` application id that carries an idempotency key.
#[must_use]
pub fn idempotency_app_id(key: &str) -> String {
    format!("krishiv.idempotency:{key}")
}

/// The `txn` application id that carries the mark of the push-ingest stream `stream`.
#[must_use]
pub fn ingest_app_id(stream: &str) -> String {
    format!("krishiv.ingest/{stream}")
}

/// Partition values by physical name.
pub type PartitionValues = HashMap<String, Option<String>>;

#[cfg(test)]
mod hook_store;
#[cfg(test)]
mod tests;
