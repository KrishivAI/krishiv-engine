// SPDX-License-Identifier: Apache-2.0
//! Whether the checkpoint a saved state names is still in storage and not an older one, and which state it names that
//! storage no longer has. A start fails the same way when state files are gone and when they are damaged; a view is always
//! recomputed after the first, and after the second only when `krishiv.stream.recovery.onCorruptCheckpoint` allows it.

use std::collections::BTreeSet;

use krishiv_common::error::KrishivError;
use krishiv_state::{StateOperatorId, StateSnapshot, VerifyDepth, VerifyError};

use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;
use crate::manifest::Manifest;
use crate::recovery::QueryState;

#[cfg(test)]
mod tests;

/// The operators whose state in the newest checkpoint of `root` has files that are gone, as the manifest names them.
/// Empty when all state is there, when any of it is damaged, and when the checkpoint itself cannot be read: the error of
/// the start then stands. Reads as much as `depth` says, and writes nothing.
///
/// # Errors
/// The store's error.
pub async fn lost_operators(
    root: &CheckpointRoot,
    state: &QueryState,
    depth: VerifyDepth,
) -> Result<BTreeSet<StateOperatorId>, KrishivError> {
    let Some(backend) = state.backend() else {
        return Ok(BTreeSet::new());
    };
    let view = (CheckpointLog::new(root.clone(), WriterId::random()).view()).await?;
    match view.candidates().next().map(|newest| newest.manifest) {
        Some(Ok(manifest)) => lost(manifest, |snapshot| backend.verify(snapshot, depth)).await,
        _ => Ok(BTreeSet::new()),
    }
}

/// Whether `root` has a checkpoint of `epoch` or a later one, a damaged one included. A run on a checkpoint folder
/// without one, or with an older copy put back, gives its new epochs numbers the view's table has seen, and the marks
/// there make it leave out their commits. A log whose newest entry cannot be read counts as one that has it: the run
/// reports what is wrong with it.
///
/// # Errors
/// The store's error, and that of a log that cannot be listed.
pub async fn has_checkpoint_of(root: &CheckpointRoot, epoch: u64) -> Result<bool, KrishivError> {
    let view = (CheckpointLog::new(root.clone(), WriterId::random()).view()).await?;
    if view.candidates().next().is_none() {
        return Ok(false);
    }
    Ok(match view.highest_epoch() {
        Ok(newest) => newest.is_none_or(|e| e.0 >= epoch),
        Err(_) => true,
    })
}

async fn lost<'m, F>(
    manifest: &'m Manifest,
    verify: impl Fn(&'m StateSnapshot) -> F,
) -> Result<BTreeSet<StateOperatorId>, KrishivError>
where
    F: Future<Output = Result<(), VerifyError>>,
{
    let mut lost = BTreeSet::new();
    for (operator, snapshots) in &manifest.state {
        for snapshot in snapshots {
            match verify(snapshot).await {
                Ok(()) => {}
                Err(VerifyError::Missing { .. }) => {
                    lost.insert(*operator);
                }
                Err(VerifyError::Damaged { .. }) => return Ok(BTreeSet::new()),
                Err(VerifyError::Store(e)) => return Err(e),
            }
        }
    }
    Ok(lost)
}
