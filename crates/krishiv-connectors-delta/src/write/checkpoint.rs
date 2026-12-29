// SPDX-License-Identifier: Apache-2.0
//! What follows a Delta commit: the version checksum (`<version>.crc`), written before the
//! statement ends, and the detached checkpoint (design section 4.3): at most one per table root,
//! within a time budget, a failure logged and counted, never raised.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use delta_kernel::{KernelError, Snapshot, SnapshotRef};
use krishiv_common::error::KrishivError;
use krishiv_exec::CancellationToken;

use super::own_checkpoint;
use crate::commit::kernel_refuses;
use crate::engine::DeltaEngine;
use crate::error::from_kernel;
use crate::features::ReadProtocol;

/// Post-commit checkpoints that failed or were cut short (design section 4.3).
static CHECKPOINT_FAILURES: AtomicU64 = AtomicU64::new(0);

/// How many post-commit checkpoints failed in this process: a checkpoint after a landed commit
/// never fails its statement, it is logged and counted here.
#[must_use]
pub fn checkpoint_failures() -> u64 {
    CHECKPOINT_FAILURES.load(Ordering::Relaxed)
}

/// The time budget of a post-commit checkpoint: past it the checkpoint is cancelled (its
/// kernel calls end at their next handler call, giving back the log-pool slot) and counted as
/// failed. A `krishiv.delta.checkpointTimeout` key is a follow-up.
const CHECKPOINT_BUDGET: std::time::Duration = std::time::Duration::from_secs(600);

/// The time budget of a commit's checksum: the statement waits for it.
const CHECKSUM_BUDGET: std::time::Duration = std::time::Duration::from_secs(60);

/// The table roots with a post-commit checkpoint running in this process.
static CHECKPOINTING: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Post-commit checkpoints skipped because one of the same table was running.
static CHECKPOINTS_SKIPPED: AtomicU64 = AtomicU64::new(0);

/// How many post-commit checkpoints this process skipped because one of the same table root
/// was still running (at most one runs per root).
#[must_use]
pub fn checkpoints_skipped() -> u64 {
    CHECKPOINTS_SKIPPED.load(Ordering::Relaxed)
}

/// The one running checkpoint of a table root; dropping it lets the next one start.
#[derive(Debug)]
pub(super) struct CheckpointSlot(String);

impl CheckpointSlot {
    /// The slot of `root`, unless a checkpoint of `root` holds it.
    pub(super) fn begin(root: &str) -> Option<Self> {
        CHECKPOINTING
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(root.to_owned())
            .then(|| Self(root.to_owned()))
    }
}

impl Drop for CheckpointSlot {
    fn drop(&mut self) {
        CHECKPOINTING
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.0);
        #[cfg(test)]
        CHECKPOINT_DONE.notify_all();
    }
}

#[cfg(test)]
static CHECKPOINT_DONE: std::sync::Condvar = std::sync::Condvar::new();

/// Blocks until no checkpoint holds a root containing `part`; false after 30 s.
#[cfg(test)]
pub(super) fn wait_for_checkpoint(part: &str) -> bool {
    let slots = CHECKPOINTING.lock().unwrap_or_else(PoisonError::into_inner);
    let budget = std::time::Duration::from_secs(30);
    let (_slots, waited) = CHECKPOINT_DONE
        .wait_timeout_while(slots, budget, |slots| {
            slots.iter().any(|root| root.contains(part))
        })
        .unwrap_or_else(PoisonError::into_inner);
    !waited.timed_out()
}

/// Cancels its token when dropped: a detached task's (the checkpoint's) end, its time budget, or
/// the runtime shutting down (which drops the task) all end the kernel calls it started.
pub(crate) struct CancelOnDrop(pub(crate) Arc<CancellationToken>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Starts the checkpoint of `version` in the background (section 4.3): at most one per table
/// root at a time (another is skipped and counted), within [`CHECKPOINT_BUDGET`], cancelled
/// when the runtime drops it.
pub(super) fn spawn_checkpoint(engine: &DeltaEngine, version: u64, name: String) {
    let Some(slot) = CheckpointSlot::begin(engine.table_root().as_str()) else {
        CHECKPOINTS_SKIPPED.fetch_add(1, Ordering::Relaxed);
        return;
    };
    let token = Arc::new(CancellationToken::new());
    let detached = engine.detached(Arc::clone(&token));
    drop(engine.handle().spawn(async move {
        let _slot = slot;
        let _cancel = CancelOnDrop(token);
        let run = checkpoint(&detached, version, &name);
        if tokio::time::timeout(CHECKPOINT_BUDGET, run).await.is_err() {
            CHECKPOINT_FAILURES.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                table = name,
                version,
                "a Delta checkpoint after a commit ran past its time budget and was cancelled"
            );
        }
    }));
}

/// Writes the checksum of the commit at `version` and waits for it, within
/// [`CHECKSUM_BUDGET`]; `read` is the snapshot the commit was made on, none for a create. The statement's
/// cancellation does not reach it: the commit has landed.
pub(crate) async fn write_checksum(
    engine: &DeltaEngine,
    read: Option<&SnapshotRef>,
    version: u64,
    name: &str,
) {
    let token = Arc::new(CancellationToken::new());
    let detached = engine.detached(Arc::clone(&token));
    let _cancel = CancelOnDrop(token);
    let (read, table) = (read.map(Arc::clone), name.to_owned());
    let run = detached.delta_blocking(move |e| checksum_now(e, read.as_ref(), version, &table));
    match tokio::time::timeout(CHECKSUM_BUDGET, run).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::warn!(error = %e, table = name, version, "a Delta checksum was not written");
        }
        Err(_) => tracing::warn!(
            table = name,
            version,
            "a Delta checksum ran past its time budget and was cancelled"
        ),
    }
}

/// [`write_checksum`] on the log pool. The snapshot is read again from the log (from `read`, when
/// given): the kernel's post-commit snapshot does not see the actions Krishiv injects. A failure
/// is logged, never raised. The kernel writes none where it cannot keep the file counts: after
/// an `ALTER TABLE`, a `VACUUM` or another operation it does not know, until a checkpoint covers
/// that commit.
fn checksum_now(e: &DeltaEngine, read: Option<&SnapshotRef>, version: u64, name: &str) {
    let cancel = e.kernel_cancellation();
    let snapshot = match read {
        Some(s) => Snapshot::builder_from(Arc::clone(s))
            .with_cancellation_token(cancel)
            .at_version(version)
            .build(e),
        None => Snapshot::builder_for(e.table_root().as_str())
            .with_cancellation_token(cancel)
            .at_version(version)
            .build(e),
    };
    let written = snapshot.and_then(|s| s.write_checksum(e).map(drop));
    let Err(err) = written else { return };
    if matches!(
        err.without_backtrace(),
        KernelError::ChecksumWriteUnsupported(_) | KernelError::Unsupported(_)
    ) {
        tracing::debug!(error = %err, table = name, version, "no Delta checksum for this commit");
    } else {
        tracing::warn!(error = %err, table = name, version, "a Delta checksum was not written");
    }
}

/// The checkpoint format of `snapshot`: V2 with sidecars under `delta.checkpointPolicy=v2`, as
/// delta-spark writes them; otherwise the kernel's choice from the table features.
fn checkpoint_spec(snapshot: &Snapshot) -> Option<CheckpointSpec> {
    let protocol = ReadProtocol::of(snapshot);
    let v2 = protocol.has("v2Checkpoint")
        && protocol
            .configuration
            .get("delta.checkpointPolicy")
            .is_some_and(|p| p.eq_ignore_ascii_case("v2"));
    v2.then_some(CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
        file_actions_per_sidecar_hint: None,
    }))
}

/// Writes a checkpoint of `version` (section 4.3) on `engine` (detached from the statement);
/// a failure is logged and counted, never raised: the commit has landed.
pub(super) async fn checkpoint(engine: &DeltaEngine, version: u64, name: &str) {
    let root = engine.table_root().as_str().to_owned();
    let table = name.to_owned();
    let done = engine
        .delta_blocking(move |e| -> Result<(), KrishivError> {
            let snapshot = Snapshot::builder_for(&root)
                .with_cancellation_token(e.kernel_cancellation())
                .at_version(version)
                .build(e)
                .map_err(|err| from_kernel(&err, &table))?;
            let writer = snapshot
                .table_configuration()
                .protocol()
                .min_writer_version();
            // The kernel refuses these tables, whether or not they use the feature it lacks.
            let done = if kernel_refuses(&ReadProtocol::of(&snapshot), writer) {
                own_checkpoint::write(e, &snapshot).map(|_| ())
            } else {
                snapshot
                    .checkpoint(e, checkpoint_spec(&snapshot).as_ref())
                    .map(|_| ())
            };
            done.map_err(|err| from_kernel(&err, &table))
        })
        .await
        .and_then(|r| r);
    if let Err(e) = done {
        CHECKPOINT_FAILURES.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(error = %e, table = name, version, "a Delta checkpoint after a commit failed");
    }
}
