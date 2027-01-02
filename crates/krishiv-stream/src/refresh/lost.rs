// SPDX-License-Identifier: Apache-2.0
//! Whether the checkpoint a saved state names is still in storage, and not an older one.

use krishiv_common::error::KrishivError;

use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;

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
