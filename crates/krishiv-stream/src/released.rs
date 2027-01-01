// SPDX-License-Identifier: Apache-2.0
//! The epoch through which a query's checkpoints are gone, shared by its coordinator and its
//! stateful tasks (0.4 durable-state note, D3).
//!
//! Stateful tasks sit behind an exchange and get no control message, so `SourceControl::Release`
//! does not reach them. The coordinator raises this cell where it sends `Release`; every stateful
//! operator commits its state through [`ReleasedThrough::commit`], which then lets go of the
//! departed epochs' snapshots.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_common::error::KrishivError;
use krishiv_state::{StateHandle, StateSnapshot};
use krishiv_types::stream::EpochId;

/// The newest epoch no usable manifest is at or below, one per query and run; clones share it. It
/// only rises.
#[derive(Debug, Clone, Default)]
pub struct ReleasedThrough {
    /// The epoch plus one: epochs start at 0, and 0 here means nothing was released.
    next: Arc<AtomicU64>,
}

impl ReleasedThrough {
    /// Notes that no usable manifest is at or below `through`; an older epoch than the one already
    /// noted changes nothing.
    pub fn raise(&self, through: EpochId) {
        self.next
            .fetch_max(through.0.saturating_add(1), Ordering::AcqRel);
    }

    /// The newest released epoch; `None` before the first.
    #[must_use]
    pub fn get(&self) -> Option<EpochId> {
        self.next
            .load(Ordering::Acquire)
            .checked_sub(1)
            .map(EpochId)
    }

    /// Commits `epoch` in `handle`, then releases the handle's snapshots of the departed epochs. A
    /// snapshot that could not be removed does not fail the epoch: the next commit tries it again.
    ///
    /// Call it once in every epoch, also one without state changes, and report the snapshot it returns:
    /// that of an idle epoch is the last one stored, which [`StateHandle::release`] keeps as long as a
    /// checkpoint that is not released can name it.
    ///
    /// # Errors
    /// Those of [`StateHandle::commit_epoch`]; nothing is released then.
    pub async fn commit(
        &self,
        handle: &mut dyn StateHandle,
        epoch: EpochId,
    ) -> Result<StateSnapshot, KrishivError> {
        let snapshot = handle.commit_epoch(epoch).await?;
        if let Some(through) = self.get() {
            handle.release(through).await;
        }
        Ok(snapshot)
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::ReleasedThrough;
}

#[cfg(test)]
mod tests;
