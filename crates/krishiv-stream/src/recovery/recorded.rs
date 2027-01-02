// SPDX-License-Identifier: Apache-2.0
//! [`recorded_store`]: the state store a checkpoint location already uses. A query takes its store
//! at the first start; from the first checkpoint with state on, the checkpoint decides and the
//! setting is only compared with it ([`QueryState::choose`](super::QueryState::choose)).

use std::sync::Arc;

use krishiv_common::error::{InternalError, KrishivError};

use crate::checkpoint_log::{CheckpointLog, MAX_LISTS, outrun};
use crate::log_entry::entry_path;
use crate::manifest::Manifest;

/// The state store of a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedStore {
    /// The store's name, as its snapshots carry it.
    pub store: Arc<str>,
    /// The file of the checkpoint it was read from, for errors.
    pub checkpoint: String,
}

/// What one manifest says about the store.
#[derive(Debug, PartialEq, Eq)]
enum Named {
    Store(Arc<str>),
    /// The query kept no state.
    NoState,
    /// Every snapshot's own checksum fails, so no name can be trusted.
    Damaged,
}

/// The store of the newest checkpoint of `log` that says it; `None` when there is no checkpoint
/// that reads, or it keeps no state. Writes nothing.
///
/// Damage is no error here: the start that follows judges the same checkpoints and refuses or
/// falls back.
///
/// # Errors
/// `INTERNAL_ERROR` when one checkpoint names two stores; `CONCURRENT_STREAM_LOG_UPDATE` when a live run
/// adds entries faster than they can be read; the store's error.
pub async fn recorded_store(log: &CheckpointLog) -> Result<Option<RecordedStore>, KrishivError> {
    'view: for _ in 0..MAX_LISTS {
        let mut view = log.view().await?;
        let mut index = 0;
        loop {
            while view.candidates().nth(index).is_none() && log.read_next(&mut view).await? {}
            let Some(candidate) = view.candidates().nth(index) else {
                return Ok(None);
            };
            index += 1;
            if let Ok(manifest) = candidate.manifest {
                let checkpoint = entry_path(candidate.slot);
                match named(manifest, &checkpoint)? {
                    Named::Store(store) => return Ok(Some(RecordedStore { store, checkpoint })),
                    Named::NoState => return Ok(None),
                    Named::Damaged => {}
                }
            }
            // An older checkpoint counts only after a listing of the whole log.
            if !log.extend(&mut view).await? {
                continue 'view;
            }
        }
    }
    Err(outrun(None))
}

fn named(manifest: &Manifest, checkpoint: &str) -> Result<Named, KrishivError> {
    let mut snapshots = manifest.state.values().flatten().peekable();
    if snapshots.peek().is_none() {
        return Ok(Named::NoState);
    }
    let mut store: Option<&Arc<str>> = None;
    for snapshot in snapshots.filter(|s| s.checksum_ok()) {
        match store {
            Some(first) if *first != snapshot.backend => {
                return Err(InternalError {
                    message: format!(
                        "checkpoint `{checkpoint}` has state of two state stores, `{first}` and \
                         `{}`: a query keeps all its state in one",
                        snapshot.backend
                    ),
                }
                .into());
            }
            _ => store = Some(&snapshot.backend),
        }
    }
    Ok(store.map_or(Named::Damaged, |s| Named::Store(Arc::clone(s))))
}

#[cfg(test)]
mod tests;
