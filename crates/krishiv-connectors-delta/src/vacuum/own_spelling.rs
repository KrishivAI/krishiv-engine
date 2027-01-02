// SPDX-License-Identifier: Apache-2.0
//! On a local root, a delete set taken from an inventory or from the log names each path as the
//! directories hold it. A listing of the root does so by itself.

use std::io::ErrorKind;
use std::path::Path as FsPath;

use krishiv_common::error::{KrishivError, OperationCanceled};
use object_store::path::Path;

use super::{DeleteSet, total_size};
use crate::engine::DeltaEngine;

/// `set` without the paths that a local root holds under another name (a path through a link
/// included). A path that does not exist stays, as does every path on an object store.
///
/// # Errors
/// `OPERATION_CANCELED` when the query is cancelled.
pub(super) async fn keep_own_spelling(
    engine: &DeltaEngine,
    mut set: DeleteSet,
) -> Result<DeleteSet, KrishivError> {
    if engine.root().local_dir().is_none() {
        return Ok(set);
    }
    engine
        .delta_blocking(move |engine| {
            let Some(dir) = engine.root().local_dir() else {
                return Ok(set);
            };
            let cancel = engine.kernel_cancellation();
            let mut entries = Vec::with_capacity(set.entries.len());
            for doomed in set.entries {
                if cancel.is_cancelled() {
                    return Err(OperationCanceled {}.into());
                }
                if is_own_spelling(dir, &doomed.path) {
                    entries.push(doomed);
                } else {
                    tracing::warn!(
                        path = doomed.path.as_ref(),
                        "VACUUM skips a path that the table directory holds under another name"
                    );
                }
            }
            set.size = total_size(&entries);
            set.entries = entries;
            Ok(set)
        })
        .await?
}

/// Whether `path`, below the canonical directory `dir`, is written as the directories hold it, or
/// does not exist. `false` when that cannot be told.
pub(super) fn is_own_spelling(dir: &FsPath, path: &Path) -> bool {
    // Name by name: a Windows canonical path takes no `/`.
    let mut at = dir.to_path_buf();
    at.extend(path.as_ref().split('/'));
    own_spelling(&at)
        .unwrap_or_else(|e| matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory))
}

fn own_spelling(at: &FsPath) -> std::io::Result<bool> {
    if !at.symlink_metadata()?.file_type().is_symlink() {
        return Ok(at.canonicalize()? == at);
    }
    // A link's canonical path is its target's, so its own name is read from its directory.
    let (Some(parent), Some(name)) = (at.parent(), at.file_name()) else {
        return Ok(false);
    };
    if parent.canonicalize()? != parent {
        return Ok(false);
    }
    for entry in parent.read_dir()? {
        if entry?.file_name() == name {
            return Ok(true);
        }
    }
    Ok(false)
}
