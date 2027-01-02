// SPDX-License-Identifier: Apache-2.0
//! The commit loop (design note P3-T021 section 5.2; see the parent module).

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, MapArray, RecordBatch, StructArray};
use arrow_schema::DataType as ArrowType;
use delta_kernel::committer::{Committer, FileSystemCommitter};
use delta_kernel::expressions::{MapData, Scalar};
use delta_kernel::schema::{DataType, MapType, StructField, StructType};
use delta_kernel::transaction::{CommitResult, Transaction};
use delta_kernel::{FilteredEngineData, Snapshot, SnapshotRef};
use krishiv_common::error::{
    DeltaLogFileNotFound, DeltaMaxCommitRetriesExceeded, ErrorClass, InternalError,
    KrishivDeltaCommitStateUnknown, KrishivError, KrishivIngestMarkExpires, OperationCanceled,
};

use super::actions;
use super::committer::{KrishivCommitter, Marked};
use super::conflict::{Checker, CurrentTxn, PartitionColumn, concurrent_transaction};
use super::fence::FenceTxn;
use super::own::{
    End, OnConflict, OwnPut, Path, Puts, Sent, Stamp, TableLog, build, commit_bytes, kernel_refuses,
};
use super::winner::{self, FileAction, Walk, WinningCommit};
use super::writer::WriterTxn;
use super::{
    Committed, ReadSet, RetryLimits, SERIALIZABLE, StagedCommit, StagedRemoves, WRITE_ID_TAG,
};
use crate::engine::eval::create_many;
use crate::engine::{DeltaEngine, KrishivEngineData};
use crate::error::from_kernel;
use crate::features::{WriteProtocol, check_write, table_operation};
use crate::mv::RETENTION as TXN_RETENTION;
use crate::write::write_checksum;

/// Winners read per log-pool call; more are read on the next round (small under test, so the
/// tests cross a chunk boundary). Each full chunk costs one more attempt (a put sure to lose and
/// a backoff), where Delta checks every winner in one round: a writer far behind with a small
/// `maxCommitAttempts` can run out of attempts sooner. No winner goes unchecked.
#[cfg(not(test))]
pub(crate) const WINNERS_PER_READ: usize = 1000;
#[cfg(test)]
pub(crate) const WINNERS_PER_READ: usize = 4;

/// What one attempt came to.
enum Outcome {
    Committed {
        version: u64,
        since_checkpoint: u64,
        /// The commit file was read to learn that it is this write's, by this call or an earlier.
        read_back: bool,
    },
    Conflicted(u64),
    /// A retryable I/O failure or an error from the kernel's commit, once its committer was
    /// called, or an own put whose version log cleanup has passed; the commit file may have been
    /// written.
    Failed(KrishivError),
}

/// What the winners of a lost race came to.
enum Round {
    /// One of them is this write's commit.
    Landed(u64),
    /// One of them carries this write's idempotency key: a retry of the same statement committed.
    Keyed(u64),
    /// None up to the version is this write's, and one conflicts with it.
    Conflict(KrishivError, u64),
    /// None conflicts; the last checked version.
    Clear(u64),
    /// Log cleanup removed the commit of this version before it was read, and no commit still in
    /// the log is this write's: whether this write landed cannot be known.
    Gap(u64),
}

/// What a search of the log for this write's commit came to.
enum Search {
    /// The version of its commit.
    Found(u64),
    /// Every version was read, and none is it.
    Absent,
    /// None still in the log is it, and the commit of this version was cleaned up.
    Gap(u64),
}

/// A commit that returned no version.
#[derive(Debug)]
pub(crate) struct CommitFailure {
    /// The failure.
    pub(crate) error: KrishivError,
    /// No attempt of this call wrote a commit, and none still can. When false a commit may be in
    /// the log, now or later: the files it would reference must stay.
    pub(crate) not_landed: bool,
}

/// What every attempt shares.
pub(super) struct Prepared {
    pub(super) staged: StagedCommit,
    pub(super) engine_info: String,
    pub(super) blind_append: bool,
    pub(super) read_version: u64,
}

/// Commits `staged` on `snapshot`, the snapshot its statement read (see the parent module).
///
/// The attempt and time bounds are checked after each lost race, before its winners are
/// checked: the time bound can be overshot by one attempt and its winner reads. Dropping the
/// returned future leaves an attempt that started running on the log pool to its end, and its
/// outcome is then not reported.
///
/// # Errors
/// The writer allow-list's refusals; a conflict's class; `DELTA_MAX_COMMIT_RETRIES_EXCEEDED`;
/// `OPERATION_CANCELED`; a store failure. `KRISHIV_DELTA_COMMIT_STATE_UNKNOWN`, with the failure as
/// its reason, when a commit file was sent and it is not known whether it is in the log.
pub async fn commit(
    engine: &DeltaEngine,
    snapshot: SnapshotRef,
    staged: StagedCommit,
    limits: RetryLimits,
) -> Result<Committed, KrishivError> {
    commit_known(engine, snapshot, staged, limits)
        .await
        .map_err(|f| f.error)
}

/// [`commit`], whose failure says whether a commit may be in the log.
///
/// # Errors
/// As [`commit`].
pub(crate) async fn commit_known(
    engine: &DeltaEngine,
    snapshot: SnapshotRef,
    staged: StagedCommit,
    limits: RetryLimits,
) -> Result<Committed, CommitFailure> {
    let mut puts = Puts::new(snapshot.version());
    let (table, write_id) = (staged.table.clone(), staged.write_id.clone());
    let error = match run(engine, snapshot, staged, limits, &mut puts).await {
        Ok(committed) => return Ok(committed),
        Err(error) => error,
    };
    // Another run of a sink may commit the same files from its checkpoint, so its refusal keeps
    // them, and keeps its own class.
    if matches!(
        error.error_class(),
        ErrorClass::KrishivDeltaCommitStateUnknown
            | ErrorClass::KrishivSinkWriterConflict
            | ErrorClass::KrishivSinkWriterFencedLowerToken
            | ErrorClass::KrishivSinkWriterFencedReplaced
            | ErrorClass::KrishivSinkWriterFencedTokenRequired
            | ErrorClass::KrishivSinkWriterFencedUnreadable
    ) {
        return Err(CommitFailure {
            error,
            not_landed: false,
        });
    }
    let failed = puts.fail(error, &table, &write_id, OnConflict::Keep);
    Err(CommitFailure {
        not_landed: matches!(failed.end, End::NotLanded { .. }),
        error: failed.error,
    })
}

/// The commit loop. It tells `puts` of every put and what became of it, so that a failure knows
/// whether a commit may be in the log unseen.
async fn run(
    engine: &DeltaEngine,
    snapshot: SnapshotRef,
    staged: StagedCommit,
    limits: RetryLimits,
    puts: &mut Puts,
) -> Result<Committed, KrishivError> {
    let started = Instant::now();
    let read_protocol = WriteProtocol::of(&snapshot);
    check_write(&staged.table, &read_protocol)?;
    // Krishiv's own actions are checked once here, so a refusal leaves no commit, and again on
    // each attempt's snapshot (see `attempt`).
    let path = commit_path(&snapshot, &staged, limits.own_commit)?;
    let injected = actions::prepare(&snapshot, &staged, path.on_ict())?;
    let partition_columns = partition_columns(&snapshot, &staged.table)?;
    // A file whose deletion vector is replaced is removed (and added again) as delta-spark's
    // `RemoveFile`/`AddFile` pair: the conflict checker sees it as a removed file.
    let removes = staged
        .removes
        .iter()
        .chain(&staged.dv_updates)
        .map(remove_actions)
        .collect::<Result<Vec<_>, _>>()?
        .concat();
    let read_version = snapshot.version();
    // A sink's commit is conditional on the table it read (§3.2), never blind.
    let blind_append = removes.is_empty()
        && !staged.read_set.reads_table()
        && staged.sink.is_none()
        && staged.actions.is_empty();
    let mut read_set = staged.read_set.clone();
    // Files read with no partition predicate and no whole-table read: as a whole-table read
    // (wider is safe; Delta's scans always register a predicate). Not for OPTIMIZE and REORG:
    // they read exactly the files they rewrite, and a removal elsewhere is no conflict.
    if !staged.operation.rearranges()
        && !read_set.files.is_empty()
        && read_set.predicates.is_empty()
    {
        read_set.whole_table = true;
    }
    let checker = Arc::new(Checker::new(CurrentTxn {
        table: staged.table.clone(),
        read_protocol,
        partition_columns,
        read_set,
        removes,
        changes_metadata: injected.changes_metadata,
        changes_protocol: injected.changes_protocol,
        read_metadata: read_metadata(&snapshot, &staged.table)?,
        domains: Vec::new(),
        blind_append,
        snapshot_isolation: staged.operation.rearranges(),
        limits: *engine.limits(),
        sink_app_id: staged.sink.as_ref().map(|t| t.app_id.clone()),
    }));
    let prepared = Arc::new(Prepared {
        engine_info: format!("krishiv {}", env!("CARGO_PKG_VERSION")),
        // The kernel's blind append needs adds; a commit with no actions (VACUUM START/END) is
        // blind for the conflict checker but not marked so in the kernel (`isBlindAppend` false).
        blind_append: blind_append && !staged.adds.is_empty(),
        read_version,
        staged,
    });
    let start_version = read_version.saturating_add(1);
    if let Some(version) = keyed_version(engine, &snapshot, &prepared).await? {
        return Ok(deduplicated(version));
    }
    check_ingest_mark(engine, &snapshot, &prepared).await?;
    let mut snapshot = snapshot;
    let mut attempts: u64 = 0;
    let mut conflicts: u32 = 0;
    // The log's newest version, once a round read the log to its end.
    let mut listed_tip = None;
    loop {
        attempts += 1;
        // Before each attempt: cleanup may have passed the version this one would write.
        let (base, table) = (snapshot.version(), prepared.staged.table.clone());
        engine
            .delta_blocking(move |e| check_base(e, base, &table))
            .await??;
        let path = commit_path(&snapshot, &prepared.staged, limits.own_commit)?;
        let sending = snapshot.version() + 1;
        puts.sending(sending, listed_tip, path);
        let outcome = match path {
            Path::Kernel => {
                let (p, s) = (Arc::clone(&prepared), Arc::clone(&snapshot));
                let sent = engine.delta_blocking(move |e| attempt(e, s, &p)).await;
                first_send(puts, sending, sent)?
            }
            Path::Own => {
                let bounds = (&limits, started);
                own_attempts(engine, &snapshot, &prepared, bounds, &mut attempts, puts).await?
            }
        };
        match outcome {
            Outcome::Committed {
                version,
                since_checkpoint,
                read_back,
            } => {
                write_checksum(engine, Some(&snapshot), version, &prepared.staged.table).await;
                return Ok(Committed {
                    version,
                    attempts,
                    found_by_landed_check: read_back,
                    commits_since_checkpoint: Some(since_checkpoint),
                    deduplicated: false,
                });
            }
            Outcome::Conflicted(version) => {
                let out_of_attempts =
                    attempts > limits.max_attempts || started.elapsed() > limits.timeout;
                let (c, p) = (Arc::clone(&checker), Arc::clone(&prepared));
                let round = engine
                    .delta_blocking(move |e| check_winners(e, version, &c, &p, out_of_attempts))
                    .await??;
                if let Round::Conflict(_, last) | Round::Clear(last) = &round {
                    puts.answered(version, Ok(&Sent::Lost));
                    puts.searched(*last);
                }
                let last = match round {
                    Round::Landed(v) => {
                        write_checksum(engine, Some(&snapshot), v, &prepared.staged.table).await;
                        return Ok(landed(v, attempts));
                    }
                    Round::Keyed(v) => return Ok(deduplicated(v)),
                    Round::Conflict(error, _) => return Err(error),
                    Round::Clear(_) if out_of_attempts => {
                        return Err(retries_exceeded(
                            attempts,
                            start_version,
                            version,
                            &prepared,
                            checker.txn().removes.len(),
                            started,
                        ));
                    }
                    Round::Clear(last) => last,
                    Round::Gap(missing) => {
                        return Err(state_unknown(
                            &prepared.staged.write_id,
                            &prepared.staged.table,
                            version,
                            missing,
                            None,
                        ));
                    }
                };
                let read = last.saturating_sub(version).saturating_add(1);
                listed_tip = (read < WINNERS_PER_READ as u64).then_some(last);
                snapshot = snapshot_at(engine, last, &prepared.staged.table).await?;
                // The race may have been lost to the same statement (a retry that overlapped it).
                if let Some(version) = keyed_version(engine, &snapshot, &prepared).await? {
                    return Ok(deduplicated(version));
                }
                // This write's own late commit was found above, by its write id.
                check_ingest_mark(engine, &snapshot, &prepared).await?;
                conflicts = conflicts.saturating_add(1);
                backoff(engine, &limits, &prepared.staged.write_id, conflicts).await?;
            }
            Outcome::Failed(error) => {
                puts.unclear(sending);
                // Delta raises a store failure too; only a commit that landed is a success.
                // The winners up to this attempt's snapshot were read before.
                let from = snapshot.version() + 1;
                let p = Arc::clone(&prepared);
                let found = engine
                    .delta_blocking(move |e| search(e, from, &p.staged.table, &p.staged.write_id))
                    .await??;
                return match found {
                    Search::Found(v) => {
                        write_checksum(engine, Some(&snapshot), v, &prepared.staged.table).await;
                        Ok(landed(v, attempts))
                    }
                    Search::Absent => Err(error),
                    Search::Gap(missing) => Err(state_unknown(
                        &prepared.staged.write_id,
                        &prepared.staged.table,
                        from,
                        missing,
                        Some(&error),
                    )),
                };
            }
        }
    }
}

/// The winners of the race lost at `version`, on the log pool: this write's commit among any
/// of them is a landing, and one carrying this write's idempotency key a deduplicated write
/// (both before any conflict check and whatever `skip_checks`, so neither a conflict with the
/// same statement's commit nor running out of attempts hides it). A version that log cleanup
/// removed may have been this write's commit: then the rest of the log is searched for it, and
/// without it the round is a gap, whatever the readable winners say. Otherwise, unless
/// `skip_checks`, each is checked in order.
fn check_winners(
    e: &DeltaEngine,
    version: u64,
    checker: &Checker,
    p: &Prepared,
    skip_checks: bool,
) -> Result<Round, KrishivError> {
    let Walk {
        commits: winners,
        missing,
    } = winner::walk(e, version, WINNERS_PER_READ, &p.staged.table)?;
    // With a commit missing, the winners read may be none at all.
    let next = winners
        .last()
        .map_or(version, |w| w.version.saturating_add(1));
    if winners.is_empty() && missing.is_none() {
        return Err(internal(&format!(
            "the commit at version {version} conflicted but no commit file is there"
        )));
    }
    if let Some(w) = winners
        .iter()
        .find(|w| w.tag(WRITE_ID_TAG) == Some(p.staged.write_id.as_str()))
    {
        return Ok(Round::Landed(w.version));
    }
    // Before the epoch: another run's commit of this group is no deduplicated write.
    let refused = p
        .sink_writer()
        .and_then(|writer| writer.check_winners(&winners, &p.staged.table).err())
        .or_else(|| {
            p.sink_fence()
                .and_then(|fence| fence.check_winners(&winners, &p.staged.table).err())
        });
    if refused.is_none()
        && let Some(w) = winners.iter().find(|w| p.keyed_by(w))
    {
        return Ok(Round::Keyed(w.version));
    }
    if let Some(missing) = missing {
        return Ok(
            match search(e, next, &p.staged.table, &p.staged.write_id)? {
                Search::Found(v) => Round::Landed(v),
                Search::Absent | Search::Gap(_) => Round::Gap(missing),
            },
        );
    }
    // After the gap: a refusal would hide that this write's commit may be in the log.
    if let Some(error) = refused {
        return Err(error);
    }
    // The files a restore takes away and puts back are the difference to the head it read.
    if p.staged.actions.restore.is_some()
        && let Some(w) = winners.first()
    {
        return Ok(Round::Conflict(
            concurrent_transaction(w),
            next.saturating_sub(1),
        ));
    }
    if !skip_checks {
        for w in &winners {
            if let Err(e) = checker.check(w) {
                return Ok(Round::Conflict(e, next.saturating_sub(1)));
            }
        }
    }
    Ok(Round::Clear(next.saturating_sub(1)))
}

fn landed(version: u64, attempts: u64) -> Committed {
    Committed {
        version,
        attempts,
        found_by_landed_check: true,
        commits_since_checkpoint: None,
        deduplicated: false,
    }
}

fn deduplicated(version: u64) -> Committed {
    Committed {
        version,
        attempts: 0,
        found_by_landed_check: false,
        commits_since_checkpoint: None,
        deduplicated: true,
    }
}

/// The version of `snapshot` when it already has this statement's idempotency key, or its
/// sink's `txn` at the sink's version or above. A sink's writer is checked first
/// ([`WriterTxn::check_snapshot`]).
async fn keyed_version(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
    p: &Arc<Prepared>,
) -> Result<Option<u64>, KrishivError> {
    let keys = p.dedup_keys();
    if keys.is_empty() {
        return Ok(None);
    }
    let (s, table) = (Arc::clone(snapshot), p.staged.table.clone());
    let writer = p.sink_writer().cloned();
    let fence = p.sink_fence().cloned();
    let found = engine
        .delta_blocking(move |e| -> Result<Option<u64>, KrishivError> {
            if let Some(writer) = &writer {
                writer.check_snapshot(e, &s, &table)?;
            }
            if let Some(fence) = &fence {
                fence.check_snapshot(e, &s, &table)?;
            }
            for (app, min) in &keys {
                let v = s
                    .get_app_id_version(app, e)
                    .map_err(|err| from_kernel(&err, &table))?;
                if v.is_some_and(|v| v >= *min) {
                    return Ok(Some(s.version()));
                }
            }
            Ok(None)
        })
        .await??;
    Ok(found)
}

/// Passes when the write has no push-ingest marks or `snapshot` holds the offset each expects.
/// Every attempt runs on a snapshot this passed for, and a commit that lands on it is the next
/// version, so no other commit can move a mark in between.
///
/// # Errors
/// `KRISHIV_INGEST_FENCED`; a store failure.
async fn check_ingest_mark(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
    p: &Arc<Prepared>,
) -> Result<(), KrishivError> {
    for mark in &p.staged.ingest_marks {
        let held = held_ingest_mark(engine, snapshot, mark.stream(), &p.staged.table).await?;
        mark.check(held, &p.staged.table)?;
    }
    Ok(())
}

/// The offset `snapshot` holds for the push-ingest stream `stream`; `None` when it holds none.
///
/// # Errors
/// `KRISHIV_INGEST_MARK_EXPIRES` when the table's transactions expire. A checkpoint of any engine
/// may then have dropped the mark and kept its rows, so `None` would not mean that the stream has
/// written nothing. Both an open and every commit attempt read the mark here.
pub(crate) async fn held_ingest_mark(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
    stream: &str,
    table: &str,
) -> Result<Option<i64>, KrishivError> {
    let metadata = snapshot.table_configuration().metadata();
    if metadata.configuration().contains_key(TXN_RETENTION) {
        return Err(KrishivIngestMarkExpires {
            table_name: table.to_owned(),
            property: TXN_RETENTION.to_owned(),
        }
        .into());
    }
    let (s, app, table) = (
        Arc::clone(snapshot),
        super::ingest_app_id(stream),
        table.to_owned(),
    );
    engine
        .delta_blocking(move |e| {
            s.get_app_id_version(&app, e)
                .map_err(|err| from_kernel(&err, &table))
        })
        .await?
}

impl Prepared {
    /// The `txn`s that make this commit a duplicate: app id and the least version that counts
    /// (the idempotency key's is recorded at version 1).
    fn dedup_keys(&self) -> Vec<(String, i64)> {
        let mut keys = Vec::new();
        if let Some(key) = &self.staged.idempotency_key {
            keys.push((super::idempotency_app_id(key), 1));
        }
        // A restore's mark is lower than the table's, which would answer for it.
        if let Some(sink) = &self.staged.sink
            && self.staged.actions.restore.is_none()
        {
            keys.push((sink.app_id.clone(), sink.version));
        }
        keys
    }

    fn sink_writer(&self) -> Option<&WriterTxn> {
        self.staged.sink.as_ref()?.writer.as_ref()
    }

    fn sink_fence(&self) -> Option<&FenceTxn> {
        self.staged.sink.as_ref()?.fence.as_ref()
    }

    /// Whether winner `w` already committed this statement's key or sink group.
    fn keyed_by(&self, w: &WinningCommit) -> bool {
        self.dedup_keys().iter().any(|(app, min)| {
            w.txns
                .iter()
                .any(|(id, v)| id == app && v.is_none_or(|v| v >= *min))
        })
    }
}

/// One attempt of the kernel's path, on the log pool ([`own_attempts`] is the other path).
///
/// Krishiv's own actions ([`actions`]) are prepared again on the attempt's snapshot: a retry
/// runs only after the conflict checker cleared every winner (a winner's `metaData` or
/// `protocol` conflicts with ours, §3.4), so this changes nothing but keeps the closure and
/// feature checks honest against the protocol the commit lands on. When anything is injected
/// or the commit only rearranges files, the commit goes through [`KrishivCommitter`]; the kernel's post-commit snapshot is then stale
/// for metadata and protocol (design note §2.3), so only `commits_since_checkpoint` is read
/// from it. Never read a post-commit snapshot after an injected commit.
///
/// # Errors
/// Only a failure before the put; one from then on is [`Outcome::Failed`].
fn attempt(e: &DeltaEngine, snapshot: SnapshotRef, p: &Prepared) -> Result<Outcome, KrishivError> {
    let table = p.staged.table.as_str();
    let injected = actions::prepare(&snapshot, &p.staged, Path::Kernel.on_ict())?;
    let rearranges = p.staged.operation.rearranges();
    let committer: Box<dyn Committer> = if injected.writes_nothing() && !rearranges {
        Box::new(FileSystemCommitter::new())
    } else {
        Box::new(KrishivCommitter::new(injected, rearranges))
    };
    let called = Arc::new(AtomicBool::new(false));
    let marked = Box::new(Marked::new(committer, Arc::clone(&called)));
    let txn = transaction(e, snapshot, p, marked)?;
    let failed = |err: &delta_kernel::KernelError| {
        let error = from_kernel(err, table);
        // Raised only before the file is sent, never after: the storage handler checks the first
        // two, and the JSON writer checks the file's size.
        let unsent = matches!(
            error.error_class(),
            ErrorClass::OperationCanceled
                | ErrorClass::KrishivUnsupportedFeature
                | ErrorClass::KrishivCatalogLimitExceeded
        );
        if unsent || !called.load(Ordering::Acquire) {
            Err(error)
        } else {
            Ok(Outcome::Failed(error))
        }
    };
    Ok(match txn.commit(e) {
        Ok(CommitResult::Committed(c)) => Outcome::Committed {
            read_back: false,
            version: c.commit_version(),
            since_checkpoint: c.post_commit_stats().commits_since_checkpoint,
        },
        Ok(CommitResult::Conflicted(c)) => Outcome::Conflicted(c.conflict_version()),
        Ok(CommitResult::Retryable(r)) => failed(&r.error)?,
        Err(err) => failed(&err)?,
    })
}

/// Who writes the commit that goes on `snapshot`: the kernel, or the own path for a table the
/// kernel refuses (every table when `own_commit`). Asked again on every rebased snapshot, whose
/// protocol a winner may have changed.
///
/// # Errors
/// The writer allow-list's refusals; a change of columns on a table the kernel refuses.
fn commit_path(
    snapshot: &Snapshot,
    staged: &StagedCommit,
    own_commit: bool,
) -> Result<Path, KrishivError> {
    let protocol = WriteProtocol::of(snapshot);
    check_write(&staged.table, &protocol)?;
    let refuses = kernel_refuses(&protocol.read, protocol.min_writer_version);
    if staged.actions.schema_ops.is_empty() {
        Ok(
            if refuses || own_commit || staged.actions.restore.is_some() {
                Path::Own
            } else {
                Path::Kernel
            },
        )
    } else if refuses {
        Err(table_operation(&staged.table, "adding or changing columns"))
    } else {
        Ok(Path::Kernel)
    }
}

/// What the first send of `version` came to. Its own error, and a call the pool never started,
/// come before the put; after a panic the put may have been sent.
fn first_send<T>(
    puts: &mut Puts,
    version: u64,
    sent: Result<Result<T, KrishivError>, KrishivError>,
) -> Result<T, KrishivError> {
    let (error, unsent) = match sent {
        Ok(Ok(sent)) => return Ok(sent),
        Ok(Err(error)) => (error, true),
        Err(error) => {
            let canceled = error.error_class() == ErrorClass::OperationCanceled;
            (error, canceled)
        }
    };
    if unsent {
        puts.answered(version, Err(&error));
    }
    Err(error)
}

/// One attempt on the own path, sent again with the same bytes until it is known whose commit
/// has the version. Each resend counts as an attempt; `bounds` are the limits and the call's
/// start.
///
/// Before each resend the log is looked at: once later versions exist and this one's file does
/// not, log cleanup removed it. A put there would succeed below the table's head, where no reader
/// sees it, so the attempt ends as `Failed` and the caller searches the rest of the log. A file
/// that is there is read and not put again: cleanup may remove it before the put arrives.
///
/// # Errors
/// A failure before the first send; past the bounds, or when cancelled between sends, the last
/// failure, with the put still open.
async fn own_attempts(
    engine: &DeltaEngine,
    snapshot: &SnapshotRef,
    prepared: &Arc<Prepared>,
    bounds: (&RetryLimits, Instant),
    attempts: &mut u64,
    puts: &mut Puts,
) -> Result<Outcome, KrishivError> {
    let (limits, started) = bounds;
    let version = snapshot.version() + 1;
    let (s, p, attempt) = (Arc::clone(snapshot), Arc::clone(prepared), *attempts);
    let sent = engine
        .delta_blocking(move |e| own_attempt(e, &s, &p, attempt))
        .await;
    let (mut put, mut sent) = first_send(puts, version, sent)?;
    let mut resends: u32 = 0;
    loop {
        puts.answered(version, Ok(&sent));
        let error = match sent {
            Sent::Landed { read_back } => {
                return Ok(Outcome::Committed {
                    version,
                    read_back,
                    // As the kernel counts: from version 0 when there is no checkpoint.
                    since_checkpoint: version
                        .saturating_sub(snapshot.log_segment().checkpoint_version.unwrap_or(0)),
                });
            }
            Sent::Lost => return Ok(Outcome::Conflicted(version)),
            Sent::Unresolved(error) => error,
        };
        if *attempts > limits.max_attempts || started.elapsed() > limits.timeout {
            return Err(error);
        }
        *attempts += 1;
        resends = resends.saturating_add(1);
        backoff(engine, limits, &prepared.staged.write_id, resends).await?;
        let p = Arc::clone(prepared);
        let next;
        (put, next) = engine
            .delta_blocking(move |e| -> Result<_, KrishivError> {
                let table = p.staged.table.as_str();
                let log = TableLog::new(e, table);
                let next = match look(e, version, table) {
                    Ok(Seen::Passed) => None,
                    Ok(Seen::There) => Some(put.settle(&log)),
                    Ok(Seen::Free) => Some(put.send(&log)?),
                    // Not sent without the look; the earlier send is as open as before.
                    Err(error) => Some(Sent::Unresolved(error)),
                };
                Ok((put, next))
            })
            .await??;
        sent = match next {
            Some(sent) => sent,
            None => return Ok(Outcome::Failed(error)),
        };
    }
}

/// What the log holds at a version that is about to be sent again.
enum Seen {
    /// Its commit file.
    There,
    /// Neither its file nor a later one.
    Free,
    /// Later files without its own: log cleanup removed it.
    Passed,
}

/// Looks at the log before `version` is sent again. On the log pool.
fn look(e: &DeltaEngine, version: u64, table: &str) -> Result<Seen, KrishivError> {
    if winner::exists(e, version, table)? {
        return Ok(Seen::There);
    }
    if winner::next_commit(e, version, table)?.is_none() {
        return Ok(Seen::Free);
    }
    // The file may have appeared, with later ones, between the look and the listing.
    Ok(if winner::exists(e, version, table)? {
        Seen::There
    } else {
        Seen::Passed
    })
}

/// Builds the commit file on `snapshot` and sends it once, on the log pool.
///
/// # Errors
/// Only a failure before the put.
fn own_attempt(
    e: &DeltaEngine,
    snapshot: &Snapshot,
    p: &Prepared,
    attempt: u64,
) -> Result<(OwnPut, Sent), KrishivError> {
    let table = p.staged.table.as_str();
    let injected = actions::prepare(snapshot, &p.staged, Path::Own.on_ict())?;
    let previous_file_ms = if injected.enables_ict {
        winner::modified_ms(e, snapshot.version(), table)?
    } else {
        None
    };
    let now_ms = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .ok_or_else(|| internal("the system clock is out of range"))?;
    let stamp = Stamp {
        now_ms,
        previous_ict: snapshot
            .get_in_commit_timestamp(e)
            .map_err(|err| from_kernel(&err, table))?,
        previous_file_ms,
        txn_id: format!("{}-{attempt}-{now_ms}", p.staged.write_id),
    };
    let bytes = commit_bytes(build(e, snapshot, p, &stamp)?, table)?;
    let mut put = OwnPut::new(snapshot.version() + 1, &p.staged.write_id, bytes);
    let sent = put.send(&TableLog::new(e, table))?;
    Ok((put, sent))
}

/// One attempt's kernel transaction on `snapshot`, committed through `committer`.
pub(super) fn transaction(
    e: &DeltaEngine,
    snapshot: SnapshotRef,
    p: &Prepared,
    committer: Box<dyn Committer>,
) -> Result<Transaction, KrishivError> {
    let table = p.staged.table.as_str();
    let kernel = |err: &delta_kernel::KernelError| from_kernel(err, table);
    let mut builder = snapshot
        .update_table(
            p.staged.operation.kernel(),
            p.engine_info.clone(),
            p.staged.operation.data_change(),
        )
        .with_commit_info(
            Box::new(KrishivEngineData::new(commit_info_row(p)?)),
            commit_info_schema(p.staged.user_metadata.is_some()),
        );
    if !p.staged.operation_parameters.is_empty() {
        builder = builder.with_operation_parameters(p.staged.operation_parameters.clone());
    }
    if !p.staged.operation_metrics.is_empty() {
        builder = builder.with_operation_metrics(p.staged.operation_metrics.clone());
    }
    if p.blind_append {
        builder = builder.with_blind_append();
    }
    builder = crate::write::evolve::apply_ops(builder, &p.staged.actions.schema_ops);
    let mut txn = builder.build(e, committer).map_err(|err| kernel(&err))?;
    if let Some(key) = &p.staged.idempotency_key {
        txn = txn.with_transaction_id(super::idempotency_app_id(key), 1);
    }
    for mark in &p.staged.ingest_marks {
        txn = txn.with_transaction_id(super::ingest_app_id(mark.stream()), mark.offset());
    }
    if let Some(sink) = &p.staged.sink {
        txn = txn.with_transaction_id(sink.app_id.clone(), sink.version);
        if let Some(writer) = &sink.writer {
            txn = txn.with_transaction_id(writer.app_id(), writer.stamp());
        }
        for (app, version) in sink.fence.iter().flat_map(FenceTxn::txns) {
            txn = txn.with_transaction_id(app.clone(), *version);
        }
    }
    for add in &p.staged.adds {
        txn.add_files(Box::new(KrishivEngineData::new(add.clone())));
    }
    for r in &p.staged.removes {
        let rows = FilteredEngineData::try_new(
            Box::new(KrishivEngineData::new(with_record_counts(&r.scan_rows)?)),
            r.selection.clone(),
        )
        .map_err(|err| kernel(&err))?;
        txn.remove_files(rows);
    }
    if !p.staged.dv_descriptors.is_empty() {
        let batches: Vec<_> = p
            .staged
            .dv_updates
            .iter()
            .map(|r| {
                FilteredEngineData::try_new(
                    Box::new(KrishivEngineData::new(r.scan_rows.clone())),
                    r.selection.clone(),
                )
            })
            .collect();
        txn.update_deletion_vectors(p.staged.dv_descriptors.clone(), batches.into_iter())
            .map_err(|err| kernel(&err))?;
    }
    Ok(txn)
}

/// The commit that carries `write_id`, among those from version `from` to the end of the log. On
/// the log pool.
fn search(e: &DeltaEngine, from: u64, table: &str, write_id: &str) -> Result<Search, KrishivError> {
    let mut from = from;
    let mut gap = None;
    loop {
        let Walk { commits, missing } = winner::walk(e, from, WINNERS_PER_READ, table)?;
        if let Some(w) = commits
            .iter()
            .find(|w| w.tag(WRITE_ID_TAG) == Some(write_id))
        {
            return Ok(Search::Found(w.version));
        }
        gap = gap.or(missing);
        match commits.last() {
            Some(last) if commits.len() == WINNERS_PER_READ => {
                from = last.version.saturating_add(1);
            }
            _ => return Ok(gap.map_or(Search::Absent, Search::Gap)),
        }
    }
}

/// Refuses a base so old that log cleanup removed the version after it: a put there would
/// succeed at a version number below the table's head, and no reader would ever see it. One HEAD
/// when the base's commit file is still there (cleanup removes the oldest first).
///
/// # Errors
/// `DELTA_LOG_FILE_NOT_FOUND`; a store failure. Nothing was written.
fn check_base(e: &DeltaEngine, base: u64, table: &str) -> Result<(), KrishivError> {
    if winner::exists(e, base, table)? {
        return Ok(());
    }
    match winner::next_commit(e, base, table)? {
        Some(next)
            if next > base.saturating_add(1)
                && !winner::exists(e, base.saturating_add(1), table)? =>
        {
            Err(DeltaLogFileNotFound {
                version: base.saturating_add(1).to_string(),
                checkpoint_version: "-1".to_owned(),
                log_path: format!("{}/_delta_log", crate::table::hadoop_path(e.table_root())),
            }
            .into())
        }
        _ => Ok(()),
    }
}

/// `KRISHIV_DELTA_COMMIT_STATE_UNKNOWN` for a write whose commit at `version` lost its race or
/// its answer (`cause`), when the commit of version `missing` is no longer in the log.
fn state_unknown(
    write_id: &str,
    table: &str,
    version: u64,
    missing: u64,
    cause: Option<&KrishivError>,
) -> KrishivError {
    let cause = cause.map_or_else(String::new, |c| format!("; the commit failed with: {c}"));
    KrishivDeltaCommitStateUnknown {
        write_id: write_id.to_owned(),
        table: table.to_owned(),
        version: version.to_string(),
        reason: format!("log cleanup removed the commit file of version {missing}{cause}"),
    }
    .into()
}

/// The table's latest snapshot, on the log pool.
pub(crate) async fn latest_snapshot(
    engine: &DeltaEngine,
    table: &str,
) -> Result<SnapshotRef, KrishivError> {
    let root = engine.table_root().as_str().to_owned();
    let table = table.to_owned();
    engine
        .delta_blocking(move |e| {
            Snapshot::builder_for(&root)
                .with_cancellation_token(e.kernel_cancellation())
                .build(e)
                .map_err(|err| from_kernel(&err, &table))
        })
        .await?
}

/// The table's snapshot at `version`, on the log pool.
async fn snapshot_at(
    engine: &DeltaEngine,
    version: u64,
    table: &str,
) -> Result<SnapshotRef, KrishivError> {
    let root = engine.table_root().as_str().to_owned();
    let table = table.to_owned();
    engine
        .delta_blocking(move |e| {
            Snapshot::builder_for(&root)
                .with_cancellation_token(e.kernel_cancellation())
                .at_version(version)
                .build(e)
                .map_err(|err| from_kernel(&err, &table))
        })
        .await?
}

/// Waits before the next attempt after the `n`th conflict: `backoff_min` doubled per conflict up
/// to `backoff_max`, less a jitter of up to half derived from the write id; ends early with
/// `OPERATION_CANCELED` when the query is cancelled.
pub(super) async fn backoff(
    engine: &DeltaEngine,
    limits: &RetryLimits,
    write_id: &str,
    n: u32,
) -> Result<(), KrishivError> {
    let wait = delay(limits, write_id, n);
    tokio::select! {
        biased;
        () = engine.cancelled() => Err(OperationCanceled {}.into()),
        () = tokio::time::sleep(wait) => Ok(()),
    }
}

/// The wait after the `n`th conflict (see [`backoff`]).
pub(super) fn delay(limits: &RetryLimits, write_id: &str, n: u32) -> Duration {
    let doubled = limits
        .backoff_min
        .saturating_mul(1u32 << n.saturating_sub(1).min(20));
    let full = doubled.min(limits.backoff_max);
    let mut h = std::collections::hash_map::DefaultHasher::new();
    (write_id, n).hash(&mut h);
    // A fraction in [0, 1/2) of the wait, the same for one writer's nth wait.
    let jitter = full.mul_f64((h.finish() % 1000) as f64 / 2000.0);
    full.saturating_sub(jitter)
}

fn retries_exceeded(
    attempts: u64,
    start_version: u64,
    fail_version: u64,
    p: &Prepared,
    removes: usize,
    started: Instant,
) -> KrishivError {
    let adds: usize = p.staged.adds.iter().map(RecordBatch::num_rows).sum();
    // The adds, the removes (a replaced deletion vector's file among them), the add of each
    // file with a new vector and the commitInfo.
    let again = |r: &super::actions::Restore| {
        let selected = |b: &super::StagedRemoves| b.selection.iter().filter(|s| **s).count();
        r.adds.iter().map(selected).sum()
    };
    let again: usize = (p.staged.actions.restore.as_ref()).map_or(0, again);
    let actions = adds + again + removes + p.staged.dv_descriptors.len() + 1;
    DeltaMaxCommitRetriesExceeded {
        num_attempts: attempts.to_string(),
        start_version: start_version.to_string(),
        fail_version: fail_version.to_string(),
        num_actions: actions.to_string(),
        time_spent: started.elapsed().as_millis().to_string(),
    }
    .into()
}

/// The schema of Krishiv's commitInfo row; with `userMetadata` when the write sets it (the
/// field is absent otherwise, as delta-spark leaves it out).
pub(crate) fn commit_info_schema(user_metadata: bool) -> Arc<StructType> {
    let mut fields = vec![
        StructField::nullable("isolationLevel", DataType::STRING),
        StructField::nullable("readVersion", DataType::LONG),
        StructField::nullable(
            "tags",
            MapType::new(DataType::STRING, DataType::STRING, true),
        ),
    ];
    if user_metadata {
        fields.push(StructField::nullable("userMetadata", DataType::STRING));
    }
    Arc::new(StructType::new_unchecked(fields))
}

/// Krishiv's commitInfo row: `isolationLevel`, `readVersion` and the write id's tag.
fn commit_info_row(p: &Prepared) -> Result<RecordBatch, KrishivError> {
    let extra = p
        .staged
        .sink
        .as_ref()
        .map_or(&[][..], |t| t.tags.as_slice());
    commit_info_tagged(
        &p.staged.table,
        &p.staged.write_id,
        p.staged.operation.isolation_level(),
        extra,
        p.read_version,
        p.staged.user_metadata.as_deref(),
    )
}

/// The commitInfo row of a commit on the snapshot at `read_version` (`isolationLevel`,
/// `readVersion`, the write id's tag, `userMetadata` when set) and its schema.
pub(crate) fn commit_info(
    table: &str,
    write_id: &str,
    read_version: u64,
    user_metadata: Option<&str>,
) -> Result<RecordBatch, KrishivError> {
    commit_info_tagged(
        table,
        write_id,
        SERIALIZABLE,
        &[],
        read_version,
        user_metadata,
    )
}

/// [`commit_info`] with `extra` tags after the write id's.
fn commit_info_tagged(
    table: &str,
    write_id: &str,
    isolation_level: &str,
    extra: &[(String, String)],
    read_version: u64,
    user_metadata: Option<&str>,
) -> Result<RecordBatch, KrishivError> {
    let tags = MapData::try_new(
        MapType::new(DataType::STRING, DataType::STRING, true),
        std::iter::once((WRITE_ID_TAG.to_owned(), write_id.to_owned()))
            .chain(extra.iter().cloned())
            .map(|(k, v)| (Scalar::String(k), Scalar::String(v))),
    )
    .map_err(|e| from_kernel(&e, table))?;
    let read_version = i64::try_from(read_version)
        .map_err(|_| internal("the read version does not fit a long"))?;
    let mut row = vec![
        Scalar::String(isolation_level.to_owned()),
        Scalar::Long(read_version),
        Scalar::Map(tags),
    ];
    if let Some(m) = user_metadata {
        row.push(Scalar::String(m.to_owned()));
    }
    create_many(&commit_info_schema(user_metadata.is_some()), &[row])
        .map_err(|e| from_kernel(&e, table))
}

/// A replace (one attempt: its removes and metaData are of `snapshot`) whose commit at
/// `version` lost the race: `Ok(None)` when a commit from `version` on carries `write_id` (it
/// landed), else `Ok(Some(..))` with the error delta-spark's checker raises for the first conflicting winner (a
/// replace reads the whole table and changes its metadata), or `DELTA_CONCURRENT_TRANSACTION`
/// when none conflicts (a replace is not retried at a later version).
///
/// # Errors
/// Reading the winners, or `KRISHIV_DELTA_COMMIT_STATE_UNKNOWN` when log cleanup removed one (the
/// outcome is unknown).
pub(crate) fn replace_lost(
    e: &DeltaEngine,
    snapshot: &Snapshot,
    table: &str,
    write_id: &str,
    removes: &[StagedRemoves],
    version: u64,
) -> Result<Option<KrishivError>, KrishivError> {
    let Walk {
        commits: winners,
        missing,
    } = winner::walk(e, version, WINNERS_PER_READ, table)?;
    if winners
        .iter()
        .any(|w| w.tag(WRITE_ID_TAG) == Some(write_id))
    {
        return Ok(None);
    }
    if let Some(missing) = missing {
        let next = winners
            .last()
            .map_or(version, |w| w.version.saturating_add(1));
        return match search(e, next, table, write_id)? {
            Search::Found(_) => Ok(None),
            Search::Absent | Search::Gap(_) => {
                Err(state_unknown(write_id, table, version, missing, None))
            }
        };
    }
    let Some(first) = winners.first() else {
        return Err(internal(&format!(
            "the replace at version {version} conflicted but no commit file is there"
        )));
    };
    let checker = Checker::new(CurrentTxn {
        table: table.to_owned(),
        read_protocol: WriteProtocol::of(snapshot),
        read_metadata: read_metadata(snapshot, table)?,
        partition_columns: partition_columns(snapshot, table)?,
        read_set: ReadSet {
            whole_table: true,
            ..ReadSet::default()
        },
        removes: removes
            .iter()
            .map(remove_actions)
            .collect::<Result<Vec<_>, _>>()?
            .concat(),
        changes_metadata: true,
        changes_protocol: false,
        domains: Vec::new(),
        blind_append: false,
        snapshot_isolation: false,
        limits: *e.limits(),
        sink_app_id: None,
    });
    for w in &winners {
        if let Err(conflict) = checker.check(w) {
            return Ok(Some(conflict));
        }
    }
    Ok(Some(concurrent_transaction(first)))
}

/// The schema of the commitInfo row of a create: `isolationLevel`, the write id's tag and,
/// when the write sets it, `userMetadata`.
pub(crate) fn write_id_schema(user_metadata: bool) -> Arc<StructType> {
    let mut fields = vec![
        StructField::nullable("isolationLevel", DataType::STRING),
        StructField::nullable(
            "tags",
            MapType::new(DataType::STRING, DataType::STRING, true),
        ),
    ];
    if user_metadata {
        fields.push(StructField::nullable("userMetadata", DataType::STRING));
    }
    Arc::new(StructType::new_unchecked(fields))
}

/// The commitInfo row of a create (version 0 has no `readVersion`).
pub(crate) fn write_id_row(
    write_id: &str,
    user_metadata: Option<&str>,
    table: &str,
) -> Result<RecordBatch, KrishivError> {
    let tags = MapData::try_new(
        MapType::new(DataType::STRING, DataType::STRING, true),
        [(
            Scalar::String(WRITE_ID_TAG.to_owned()),
            Scalar::String(write_id.to_owned()),
        )],
    )
    .map_err(|e| from_kernel(&e, table))?;
    let mut row = vec![Scalar::String("Serializable".to_owned()), Scalar::Map(tags)];
    if let Some(m) = user_metadata {
        row.push(Scalar::String(m.to_owned()));
    }
    create_many(&write_id_schema(user_metadata.is_some()), &[row])
        .map_err(|e| from_kernel(&e, table))
}

/// The `metaData` action of `snapshot`, as the conflict checker compares it with a winner's.
pub(super) fn read_metadata(
    snapshot: &Snapshot,
    table: &str,
) -> Result<serde_json::Value, KrishivError> {
    serde_json::to_value(snapshot.table_configuration().metadata())
        .map_err(|e| internal(&format!("the metadata of the Delta table {table}: {e}")))
}

/// The partition columns of `snapshot`, in schema order.
pub(super) fn partition_columns(
    snapshot: &Snapshot,
    table: &str,
) -> Result<Vec<PartitionColumn>, KrishivError> {
    let tc = snapshot.table_configuration();
    let mode = tc.column_mapping_mode();
    let schema = snapshot.schema();
    let names = tc.metadata().partition_columns();
    // In the table's `partitionColumns` order, as Delta's `partitionSchema`.
    names
        .iter()
        .map(|n| {
            let f = schema.field(n).ok_or_else(|| {
                internal(&format!(
                    "the partition column {n} of {table} is not in its schema"
                ))
            })?;
            Ok(PartitionColumn {
                name: f.name().clone(),
                physical: f.physical_name(mode).to_owned(),
                data_type: f.data_type().clone(),
            })
        })
        .collect()
}

/// `rows` (scan rows of files to remove) with each file's statistics cut to its record count,
/// which is all delta-spark writes in a `remove` action.
pub(crate) fn with_record_counts(rows: &RecordBatch) -> Result<RecordBatch, KrishivError> {
    let Ok(at) = rows.schema_ref().index_of("stats") else {
        return Ok(rows.clone());
    };
    let kind = rows.column(at).data_type().clone();
    let counts: arrow_array::StringArray = strings(rows.column(at))?
        .into_iter()
        .map(|stats| {
            let stats: serde_json::Value = serde_json::from_str(&stats?).ok()?;
            let n = stats.get("numRecords")?.as_u64()?;
            Some(format!("{{\"numRecords\":{n}}}"))
        })
        .collect();
    let mut columns = rows.columns().to_vec();
    columns[at] = arrow_cast::cast(&counts, &kind)
        .map_err(|e| internal(&format!("a remove's statistics: {e}")))?;
    RecordBatch::try_new(rows.schema(), columns)
        .map_err(|e| internal(&format!("a remove's scan rows: {e}")))
}

/// The removed files of `r`: their paths and partition values.
pub(super) fn remove_actions(r: &StagedRemoves) -> Result<Vec<FileAction>, KrishivError> {
    let rows = &r.scan_rows;
    if r.selection.len() > rows.num_rows() {
        return Err(internal("a remove selection is longer than its scan rows"));
    }
    let paths = strings(
        rows.column_by_name("path")
            .ok_or_else(|| internal("scan rows without a path column"))?,
    )?;
    let values = rows
        .column_by_name("fileConstantValues")
        .and_then(|c| c.as_any().downcast_ref::<StructArray>())
        .and_then(|s| s.column_by_name("partitionValues"))
        .and_then(|c| c.as_any().downcast_ref::<MapArray>());
    let mut out = Vec::new();
    for (i, selected) in r.selection.iter().enumerate() {
        if !*selected {
            continue;
        }
        let path = paths
            .get(i)
            .cloned()
            .flatten()
            .ok_or_else(|| internal("a removed scan row has no path"))?;
        let partition_values = match values {
            Some(m) if m.is_valid(i) => map_row(m, i)?,
            _ => HashMap::new(),
        };
        out.push(FileAction {
            path,
            partition_values,
            data_change: true,
        });
    }
    Ok(out)
}

pub(crate) fn map_row(
    m: &MapArray,
    row: usize,
) -> Result<HashMap<String, Option<String>>, KrishivError> {
    let entry = m.value(row);
    let keys = strings(entry.column(0))?;
    let values = strings(entry.column(1))?;
    Ok(keys
        .into_iter()
        .zip(values)
        .filter_map(|(k, v)| Some((k?, v)))
        .collect())
}

pub(super) fn strings(a: &ArrayRef) -> Result<Vec<Option<String>>, KrishivError> {
    let a = arrow_cast::cast(a, &ArrowType::Utf8)
        .map_err(|e| internal(&format!("a scan row string column: {e}")))?;
    let a = a.as_string::<i32>();
    Ok((0..a.len())
        .map(|i| a.is_valid(i).then(|| a.value(i).to_owned()))
        .collect())
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}
