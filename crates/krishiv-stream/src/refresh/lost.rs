// SPDX-License-Identifier: Apache-2.0
//! Whether the checkpoint a saved state names is still in storage.

use krishiv_common::error::KrishivError;

use crate::checkpoint_file::WriterId;
use crate::checkpoint_log::CheckpointLog;
use crate::checkpoint_root::CheckpointRoot;

/// Whether `root` has a checkpoint, a damaged one included. A run on a checkpoint folder without one starts a new query,
/// and the marks of the old one in the view's table then make it leave out its commits.
///
/// # Errors
/// The store's error, and that of a log that cannot be read.
pub async fn has_checkpoint(root: &CheckpointRoot) -> Result<bool, KrishivError> {
    let view = (CheckpointLog::new(root.clone(), WriterId::random()).view()).await?;
    Ok(view.candidates().next().is_some())
}
